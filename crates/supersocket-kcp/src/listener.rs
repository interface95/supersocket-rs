use std::{
    collections::{HashMap, VecDeque},
    io,
    net::{IpAddr, SocketAddr},
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use kcp_core::random_conv_id;
use supersocket_server::{
    BoxStream, ConnectionInfo, ListenAddr, Listener, ListenerFactory, ServerBuilder, SessionState,
};
use tokio::{
    net::UdpSocket,
    sync::{Notify, mpsc},
    task::JoinHandle,
    time::{Instant, sleep_until},
};

use crate::{
    KcpConfig, KcpHandshake,
    cookie::Cookies,
    packet::{self, Segments},
    stream::KcpStream,
};

/// Binds a KCP listener when the server starts.
#[derive(Debug, Clone)]
pub struct KcpListenerFactory {
    address: String,
    config: KcpConfig,
}

impl KcpListenerFactory {
    /// A UDP address or host and port, resolved on each startup attempt.
    pub fn new(address: impl ToString, config: KcpConfig) -> Self {
        Self {
            address: address.to_string(),
            config,
        }
    }
}

impl ListenerFactory for KcpListenerFactory {
    type Listener = KcpListener;

    fn bind(&self) -> io::Result<KcpListener> {
        KcpListener::bind_address(&self.address, self.config.clone())
    }
}

/// Adds KCP listeners to a server.
pub trait KcpServerBuilderExt {
    /// Register a [`KcpListenerFactory`] without binding the UDP port yet.
    fn listen_kcp(self, address: impl ToString, config: KcpConfig) -> Self;
}

impl<P: Send + 'static, S: SessionState> KcpServerBuilderExt for ServerBuilder<P, S> {
    fn listen_kcp(self, address: impl ToString, config: KcpConfig) -> Self {
        self.listener_factory(KcpListenerFactory::new(address, config))
    }
}

/// A shared UDP socket serving KCP streams. After the listener is dropped, existing
/// streams keep the receive task alive, but no new conversations are admitted.
///
/// With [`KcpHandshake::SuperSocket`], hellos wait in a queue bounded by
/// [`max_pending_connections`](KcpConfig::max_pending_connections) until
/// [`accept`](Listener::accept) answers them with a conversation ID derived from the client's
/// address and a key of this listener. Each reply is followed by a KCP window probe with the
/// ID, which is repeated after a quarter, a half and three quarters of the handshake timeout
/// while `accept` is polled and the ID is unused, so a hello gets at most five 24-byte
/// datagrams. A session opens only when a datagram with the ID arrives from the same address
/// and carries the first data or a window size, which a KCP engine sends in answer to the
/// probe. A window probe opens nothing, so neither a forged hello nor an echo service at its
/// source address opens a session, short of guessing the 32-bit ID: an address has 8 valid IDs
/// at a time, so a blind guess succeeds with a probability of 8 in 2^32 per datagram. The ID of
/// a closed session is neither accepted nor assigned again while it would still be valid.
/// [`KcpHandshake::SuperSocket`] describes what this does not rule out.
///
/// At most `max_pending_connections` replies have their probes repeated at a time, each for up
/// to three quarters of the handshake timeout. Hellos whose clients never use their IDs, as
/// forged ones do not, fill that limit at `max_pending_connections` per three quarters of the
/// handshake timeout, which is about 17 per second with the defaults (64 in 3.75 s). Past that
/// rate, replies get only their first probe. `KcpConnector` confirms its ID on its own, but a
/// client that relies on the probes to confirm it, such as one whose protocol waits for the
/// server or a .NET client, then loses its tolerance of lost datagrams.
///
/// `accept` returns a session at once if it opened during the call, or less than 100 ms before the
/// call started, however late the task that polls it wakes up. A session that waited longer, for
/// example while the server was at its
/// [connection limit](supersocket_server::ServerOptions::max_connections), may belong to a client
/// that has given up, so `accept` sends it a window probe and returns it only once a datagram other
/// than a window probe arrives for it, which a waiting `KcpConnector` sends every 250 ms and any
/// KCP engine sends in answer to the probe. A datagram from before that, which arrived between
/// `accept` calls, may be from a client that has given up since, so the check starts over. The
/// probe is repeated halfway, and the session is dropped if its client stays silent for half the
/// handshake timeout after the repeat, which is the handshake timeout unless `accept` was not
/// polled when the repeat came due. `accept` keeps answering hellos meanwhile. At most
/// `max_pending_connections` sessions are checked at a time, and a session that waited while all
/// are taken is dropped and its ID retired: its client's `connect` fails with `TimedOut`, and a
/// client that reconnects from a fixed local port may have to wait for the next period of the
/// handshake timeout to get another ID. This happens in particular after a long pause in calling
/// `accept`, as while a server at its connection limit waits for long sessions to end, because the
/// checks of clients that stayed silent through the pause then keep their places for half the
/// handshake timeout after `accept` resumes.
///
/// This covers the sessions that wait in the listener. The server calls `accept` before it
/// waits for a connection slot, so the one session that it holds while it waits is not checked
/// again. If its client gives up meanwhile, it still runs `on_connected` and holds the slot
/// until its keep-alive expires.
pub struct KcpListener {
    socket: Arc<UdpSocket>,
    local: SocketAddr,
    config: KcpConfig,
    backlog: Option<Backlog>,
    receiving: Option<Arc<ReceiverTask>>,
}

impl KcpListener {
    /// Bind immediately in a Tokio runtime. Use [`KcpListenerFactory`] to bind at startup.
    pub fn bind(address: SocketAddr, config: KcpConfig) -> io::Result<Self> {
        Self::bind_address(address, config)
    }

    fn bind_address(address: impl std::net::ToSocketAddrs, config: KcpConfig) -> io::Result<Self> {
        config.validate()?;
        let socket = std::net::UdpSocket::bind(address)?;
        socket.set_nonblocking(true)?;
        Self::from_socket(UdpSocket::from_std(socket)?, config)
    }

    /// Serve an already bound, unconnected UDP socket.
    pub fn from_socket(socket: UdpSocket, config: KcpConfig) -> io::Result<Self> {
        config.validate()?;
        Ok(Self {
            local: socket.local_addr()?,
            socket: Arc::new(socket),
            config,
            backlog: None,
            receiving: None,
        })
    }

    /// The bound UDP address, including the assigned port when binding port zero.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    fn start_receiving(&mut self) -> &mut Backlog {
        self.backlog.get_or_insert_with(|| {
            let (router, backlog) = Router::new(self.socket.clone(), &self.config);
            self.receiving = Some(Arc::new(ReceiverTask(tokio::spawn(
                router.run(UdpSocket::recv_from),
            ))));
            backlog
        })
    }
}

impl Listener for KcpListener {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other(format!("kcp://{}", self.local))
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        let Some(mut route) = self.start_receiving().next().await else {
            return Ok(None);
        };

        // Only accepted routes keep the router alive. Its own backlog never owns it.
        route.receiving = self.receiving.clone();
        let info = ConnectionInfo::new(route.peer, self.local);
        let stream = KcpStream::server(route, &self.config);
        Ok(Some((Box::new(stream), info)))
    }
}

struct ReceiverTask(JoinHandle<()>);

impl Drop for ReceiverTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type Routes = Arc<Mutex<RouteTable>>;

/// The routes of a listener and, in SuperSocket mode, the IDs of its closed sessions.
struct RouteTable {
    live: HashMap<(SocketAddr, u32), Entry>,
    retired: Retired,
}

impl RouteTable {
    fn new(config: &KcpConfig) -> Self {
        // A cookie stays valid for at most two epochs of one handshake timeout each.
        let retired = Retired {
            period: (config.handshake == KcpHandshake::SuperSocket)
                .then(|| config.handshake_timeout * 2),
            until: HashMap::new(),
            expiry: VecDeque::new(),
        };
        Self {
            live: HashMap::new(),
            retired,
        }
    }

    /// Whether a live route or a recently closed session uses `conv` for `peer`.
    fn used(&self, peer: SocketAddr, conv: u32) -> bool {
        self.live.contains_key(&(peer, conv)) || self.retired.contains(peer, conv)
    }
}

/// The IDs of closed SuperSocket sessions while their cookies may still be valid. Otherwise a
/// late segment would open a closed session again, and a client that reconnects from the same
/// address would get the same ID and stale segments of its previous session.
///
/// Only routes that were opened leave an ID here, so forged hellos cannot fill it. IDs stay for
/// the same period, so they expire in the order they were retired, and each retirement first
/// forgets the expired ones.
struct Retired {
    /// `None` in standard mode, where the clients choose their IDs.
    period: Option<Duration>,
    until: HashMap<(SocketAddr, u32), Instant>,
    expiry: VecDeque<((SocketAddr, u32), Instant)>,
}

impl Retired {
    fn insert(&mut self, peer: SocketAddr, conv: u32) {
        let Some(period) = self.period else {
            return;
        };

        let now = Instant::now();
        while let Some(&(id, until)) = self.expiry.front() {
            if until > now {
                break;
            }

            self.expiry.pop_front();
            self.until.remove(&id);
        }

        let until = now + period;
        self.until.insert((peer, conv), until);
        self.expiry.push_back(((peer, conv), until));
    }

    fn contains(&self, peer: SocketAddr, conv: u32) -> bool {
        self.until
            .get(&(peer, conv))
            .is_some_and(|&until| until > Instant::now())
    }
}

#[derive(Clone)]
struct Entry {
    conv: u32,
    packets: mpsc::Sender<Bytes>,
    watch: Watch,
}

/// Whether the backlog checks that the client of a route is still there, and what the router
/// has seen of the client since the backlog started to wait for it.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Watch {
    Off,
    Waiting,
    /// When the router last received a datagram from the client, including one that it dropped
    /// because the route was busy.
    Heard(Instant),
}

impl Entry {
    fn deliver(&self, data: &mut [u8], wire_conv: u32) {
        // Drop before copying if the route is busy. KCP will retransmit missing segments.
        if let Ok(slot) = self.packets.try_reserve() {
            if wire_conv == 0 {
                packet::assign_conv(data, self.conv);
            }

            slot.send(Bytes::copy_from_slice(data));
        }
    }
}

/// One route per peer and conversation. The receiver is the sole owner of the
/// registration, both while waiting in the backlog and after acceptance.
pub(crate) struct Route {
    pub(crate) conv: u32,
    pub(crate) socket: Arc<UdpSocket>,
    pub(crate) peer: SocketAddr,
    pub(crate) incoming: mpsc::Receiver<Bytes>,
    opened: Instant,
    routes: Routes,
    receiving: Option<Arc<ReceiverTask>>,
}

impl Drop for Route {
    fn drop(&mut self) {
        let mut routes = self.routes.lock().unwrap();
        routes.live.remove(&(self.peer, self.conv));
        if routes
            .live
            .get(&(self.peer, 0))
            .is_some_and(|e| e.conv == self.conv)
        {
            routes.live.remove(&(self.peer, 0));
        }

        routes.retired.insert(self.peer, self.conv);
    }
}

/// A hello that waits for [`KcpListener::accept`] to answer it.
struct Hello {
    peer: SocketAddr,
    received: Instant,
}

/// How many times the window probe that follows a hello reply is repeated: after a quarter, a
/// half and three quarters of the handshake timeout.
const REPEATS: usize = 3;

/// A route that opened at most this long before `accept` started has not waited in the backlog,
/// and a client heard from at most this long before is still there. A client that waited longer
/// may have given up since.
const RECENT: Duration = Duration::from_millis(100);

/// Whether something that happened at `at` happened during the `accept` call that started at
/// `resumed`, or at most [`RECENT`] before the call started. How late the task that runs `accept`
/// wakes up does not matter.
fn recent(at: Instant, resumed: Instant) -> bool {
    resumed.saturating_duration_since(at) < RECENT
}

/// A hello reply whose window probe is repeated while its ID is unused.
struct Probe {
    replied: Instant,
    peer: SocketAddr,
    conv: u32,
}

/// When a probe in `repeats[repeat]` is due: `repeat + 1` quarters of the handshake timeout
/// after its reply.
fn repeat_due(replied: Instant, repeat: usize, handshake_timeout: Duration) -> Instant {
    replied + handshake_timeout * (repeat as u32 + 1) / 4
}

/// A route that waited in the backlog, while the backlog waits to hear from its client again.
struct Check {
    route: Route,
    /// When the check started or, after an answer that `accept` could not take in time, started
    /// over.
    started: Instant,
    /// When the window probe of the check was repeated.
    repeated: Option<Instant>,
}

impl Check {
    fn id(&self) -> (SocketAddr, u32) {
        (self.route.peer, self.route.conv)
    }

    /// When the check needs attention next: its window probe is repeated halfway, and it ends
    /// half the handshake timeout after the repeat. That is the end of the handshake timeout
    /// unless the repeat went out late, because `accept` was not polled when it came due.
    fn due(&self, handshake_timeout: Duration) -> Instant {
        self.repeated.unwrap_or(self.started) + handshake_timeout / 2
    }
}

/// What waits for [`KcpListener::accept`]: opened routes and, in SuperSocket mode, unanswered
/// hellos, the window probes to repeat and the routes being checked. Only `accept` answers
/// hellos, so no client gets an ID while nobody accepts. Everything lives here, so dropping an
/// `accept` future loses nothing.
struct Backlog {
    opened: mpsc::Receiver<Route>,
    hellos: mpsc::Receiver<Hello>,
    /// `repeats[n]` holds, in the order of their replies, the probes to repeat `n + 1` quarters
    /// of the handshake timeout after their replies, so the next probe due is at the front of one
    /// of them. Once `accept` takes the route of an ID, the ID leaves `probing`, while its probe
    /// stays in its queue until it comes due.
    repeats: [VecDeque<Probe>; REPEATS],
    /// The reply time of each ID whose probe is repeated, one per address and ID.
    probing: HashMap<(SocketAddr, u32), Instant>,
    /// In the order in which `accept` took their routes.
    checks: VecDeque<Check>,
    /// When the first check needs attention.
    check_due: Option<Instant>,
    /// Signalled when the router hears from the client of a route being checked.
    heard: Arc<Notify>,
    socket: Arc<UdpSocket>,
    routes: Routes,
    cookies: Cookies,
    config: KcpConfig,
}

impl Backlog {
    async fn next(&mut self) -> Option<Route> {
        match self.config.handshake {
            KcpHandshake::Standard => self.next_opened().await,
            KcpHandshake::SuperSocket => self.next_confirmed().await,
        }
    }

    async fn next_opened(&mut self) -> Option<Route> {
        while let Some(route) = self.opened.recv().await {
            // Its client has probably given up.
            if route.opened.elapsed() >= self.config.handshake_timeout {
                continue;
            }

            return Some(route);
        }

        None
    }

    /// Answers hellos, repeats window probes until each client uses its ID, and returns the
    /// routes whose clients are still there. A route that waited, for example while the server
    /// was at its connection limit, may belong to a client that has given up, so it is checked
    /// first: it is returned once the client is heard from again and dropped, which retires its
    /// ID, if the client stays silent for half the handshake timeout after the probe is repeated
    /// halfway.
    async fn next_confirmed(&mut self) -> Option<Route> {
        // Whatever happens while this future lives happens during the `accept` call, however late
        // the task that polls it runs.
        let resumed = Instant::now();

        // Clients may have been heard from, or have given up, between `accept` calls.
        let mut review = true;
        loop {
            if review {
                if let Some(route) = self.review(resumed) {
                    return Some(route);
                }
            }

            review = false;
            let due = self.next_repeat().into_iter().chain(self.check_due).min();
            tokio::select! {
                biased;
                route = self.opened.recv() => {
                    let route = route?;
                    // Its client has used the ID, so the probes for it are done.
                    self.probing.remove(&(route.peer, route.conv));
                    if recent(route.opened, resumed) {
                        return Some(route);
                    }

                    self.check(route);
                }
                () = self.heard.notified() => review = true,
                () = sleep_until_due(due) => {
                    self.repeat_probes();
                    review = true;
                }
                Some(hello) = self.hellos.recv() => self.answer(hello),
            }
        }
    }

    fn answer(&mut self, hello: Hello) {
        // The client has retried or given up by now.
        if hello.received.elapsed() >= self.config.handshake_timeout {
            return;
        }

        let Some(conv) = self.assign(hello.peer) else {
            tracing::debug!(peer = %hello.peer, "no free KCP conversation for a hello");
            return;
        };

        if !self.send(&packet::hello(conv), hello.peer) {
            return;
        }

        // A KCP engine answers the probe with its window size, even while its application
        // waits for the server.
        let id = (hello.peer, conv);
        self.probe(id);

        // A retried hello keeps the repeats of the first reply. A full queue takes no more, so
        // forged hellos cannot push out the probes of others.
        if self.probing.contains_key(&id)
            || self.probing.len() >= self.config.max_pending_connections
        {
            return;
        }

        let replied = Instant::now();
        self.probing.insert(id, replied);
        self.repeats[0].push_back(Probe {
            replied,
            peer: hello.peer,
            conv,
        });
    }

    /// The first ID for `peer` that neither a live route nor a recently closed session uses, so
    /// that a client can reconnect from the same address while its previous session is still
    /// alive, and does not get the ID of a closed one.
    fn assign(&self, peer: SocketAddr) -> Option<u32> {
        let routes = self.routes.lock().unwrap();
        self.cookies
            .offers(peer)
            .find(|&conv| !routes.used(peer, conv))
    }

    fn next_repeat(&self) -> Option<Instant> {
        let handshake_timeout = self.config.handshake_timeout;
        (0..REPEATS)
            .filter_map(|repeat| {
                let replied = self.repeats[repeat].front()?.replied;
                Some(repeat_due(replied, repeat, handshake_timeout))
            })
            .min()
    }

    /// Only `accept` repeats probes, so a repeat can come due long after its time. Then the
    /// repeats that are past are sent as one, and none is sent once the reply is older than the
    /// handshake timeout.
    fn repeat_probes(&mut self) {
        let now = Instant::now();
        let handshake_timeout = self.config.handshake_timeout;
        // Later queues hold older replies, so handling them first keeps each queue in the order
        // of the replies.
        for repeat in (0..REPEATS).rev() {
            while let Some(probe) = self.repeats[repeat].front() {
                if repeat_due(probe.replied, repeat, handshake_timeout) > now {
                    break;
                }

                let probe = self.repeats[repeat].pop_front().unwrap();
                let id = (probe.peer, probe.conv);
                if self.probing.get(&id) != Some(&probe.replied) {
                    continue;
                }

                // The ID may have expired by now. A live or closed route means that the peer has
                // used it.
                if now.duration_since(probe.replied) >= handshake_timeout
                    || self.routes.lock().unwrap().used(probe.peer, probe.conv)
                {
                    self.probing.remove(&id);
                    continue;
                }

                self.probe(id);
                let next = (repeat + 1..REPEATS)
                    .find(|&next| repeat_due(probe.replied, next, handshake_timeout) > now);
                match next {
                    Some(next) => self.repeats[next].push_back(probe),
                    None => {
                        self.probing.remove(&id);
                    }
                }
            }
        }
    }

    /// Starts to wait for the client of a route that waited in the backlog. At most
    /// `max_pending_connections` routes are checked at a time, and a route that finds the checks
    /// full is dropped, which retires its ID. Letting it replace the check that has waited
    /// longest for an answer served no more clients when overload runs measured it.
    fn check(&mut self, route: Route) {
        if self.checks.len() >= self.config.max_pending_connections {
            tracing::debug!(peer = %route.peer, "no room to check a waiting KCP session");
            return;
        }

        let id = (route.peer, route.conv);
        let watched = {
            let mut routes = self.routes.lock().unwrap();
            if let Some(entry) = routes.live.get_mut(&id) {
                entry.watch = Watch::Waiting;
                true
            } else {
                false
            }
        };

        // The receive task has stopped, and dropping the route retires its ID.
        if !watched {
            return;
        }

        self.probe(id);
        let started = Instant::now();
        let check = Check {
            route,
            started,
            repeated: None,
        };
        let due = check.due(self.config.handshake_timeout);
        self.check_due = Some(self.check_due.map_or(due, |first| first.min(due)));
        self.checks.push_back(check);
    }

    /// Returns the first checked route whose client was heard from during the current `accept`
    /// call, or shortly before it started. A client heard from longer ago, between `accept` calls,
    /// may have given up since, so its check starts over. Repeats the probes due halfway and drops
    /// the routes of clients that stayed silent for half the handshake timeout after the repeat.
    fn review(&mut self, resumed: Instant) -> Option<Route> {
        if self.checks.is_empty() {
            return None;
        }

        let now = Instant::now();
        let handshake_timeout = self.config.handshake_timeout;
        let mut returned = None;
        let mut kept = VecDeque::with_capacity(self.checks.len());
        let mut ended = Vec::new();
        let mut probes = Vec::new();
        let mut routes = self.routes.lock().unwrap();
        for mut check in self.checks.drain(..) {
            // Without an entry the receive task has stopped.
            let Some(entry) = routes.live.get_mut(&check.id()) else {
                ended.push(check);
                continue;
            };

            if let Watch::Heard(heard) = entry.watch {
                if recent(heard, resumed) {
                    // The others are returned by the next calls.
                    if returned.is_some() {
                        kept.push_back(check);
                    } else {
                        entry.watch = Watch::Off;
                        returned = Some(check.route);
                    }

                    continue;
                }

                // The client answered, but `accept` could not take its route then, maybe for
                // longer than the handshake timeout. It may have given up since, so the check
                // starts over.
                entry.watch = Watch::Waiting;
                check.started = now;
                check.repeated = None;
                probes.push(check.id());
                kept.push_back(check);
                continue;
            }

            if now < check.due(handshake_timeout) {
                kept.push_back(check);
                continue;
            }

            // The repeat may go out late, and its client still gets half the handshake timeout
            // to answer it.
            if check.repeated.is_some() {
                ended.push(check);
                continue;
            }

            check.repeated = Some(now);
            probes.push(check.id());
            kept.push_back(check);
        }

        // Dropping a route takes the lock to retire its ID.
        drop(routes);
        drop(ended);
        self.checks = kept;
        let due = self.checks.iter().map(|check| check.due(handshake_timeout));
        self.check_due = due.min();
        for id in probes {
            self.probe(id);
        }

        returned
    }

    /// Sends a KCP window probe, which a KCP engine answers with its window size.
    fn probe(&self, (peer, conv): (SocketAddr, u32)) {
        let probe = packet::window_probe(conv, self.config.core.rcv_wnd);
        self.send(&probe, peer);
    }

    /// Replies are best effort: a peer that the socket cannot reach must not hold up others.
    fn send(&self, data: &[u8], peer: SocketAddr) -> bool {
        match self.socket.try_send_to(data, peer) {
            Ok(_) => true,
            Err(error) => {
                tracing::debug!(%peer, %error, "KCP handshake reply failed");
                false
            }
        }
    }
}

async fn sleep_until_due(due: Option<Instant>) {
    match due {
        Some(due) => sleep_until(due).await,
        None => std::future::pending().await,
    }
}

struct Router {
    socket: Arc<UdpSocket>,
    routes: Routes,
    opened: mpsc::Sender<Route>,
    hellos: mpsc::Sender<Hello>,
    heard: Arc<Notify>,
    cookies: Cookies,
    config: KcpConfig,
}

impl Drop for Router {
    fn drop(&mut self) {
        // Release the per-stream senders if the socket fails. Each driver observes EOF.
        self.routes.lock().unwrap().live.clear();
    }
}

/// Replies to these sources would fail or reach other hosts, so their datagrams are dropped.
fn answerable(peer: SocketAddr) -> bool {
    let unanswerable = match peer.ip().to_canonical() {
        IpAddr::V4(ip) => ip.is_unspecified() || ip.is_multicast() || ip.is_broadcast(),
        IpAddr::V6(ip) => ip.is_unspecified() || ip.is_multicast(),
    };
    peer.port() != 0 && !unanswerable
}

/// How many reports of ICMP errors in a row, with no datagram in between, the receive task takes
/// without backing off. A burst of probes to clients that are gone can leave many reports to
/// receive, but each receive consumes one, so a run this long means that the socket keeps
/// failing: from then on reports back off like any other retryable error.
const REPORT_BURST: u32 = 1_024;

/// Whether a failed receive reports an ICMP error for an earlier send to one peer, not a problem
/// of the socket. On Windows, `recvfrom` on an unconnected UDP socket returns one
/// `WSAECONNRESET` for each earlier send that drew an ICMP port unreachable message. Neither
/// the standard library, mio nor tokio disables that with `SIO_UDP_CONNRESET`, which would need
/// `unsafe`. Window probes to clients that are gone draw many of them, and a receive that
/// reports one has consumed it, so the next receive goes on at once. On Linux an unconnected
/// socket reports none, and a connected one reports an error once.
fn icmp_report(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

// A late ICMP error for one peer must not close all conversations on the shared socket.
fn retryable_receive_error(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

impl Router {
    fn new(socket: Arc<UdpSocket>, config: &KcpConfig) -> (Self, Backlog) {
        let (opened, waiting) = mpsc::channel(config.max_pending_connections);
        let (hellos, unanswered) = mpsc::channel(config.max_pending_connections);
        let routes = Arc::new(Mutex::new(RouteTable::new(config)));
        let heard = Arc::new(Notify::new());
        let cookies = Cookies::new(config.handshake_timeout);
        let backlog = Backlog {
            opened: waiting,
            hellos: unanswered,
            repeats: Default::default(),
            probing: HashMap::new(),
            checks: VecDeque::new(),
            check_due: None,
            heard: heard.clone(),
            socket: socket.clone(),
            routes: routes.clone(),
            cookies: cookies.clone(),
            config: config.clone(),
        };
        let router = Self {
            socket,
            routes,
            opened,
            hellos,
            heard,
            cookies,
            config: config.clone(),
        };
        (router, backlog)
    }

    async fn run(
        self,
        mut recv_from: impl AsyncFnMut(&UdpSocket, &mut [u8]) -> io::Result<(usize, SocketAddr)>,
    ) {
        let mut buffer = vec![0; 65_536];
        let mut retry_ms = 0;
        let mut reports = 0;
        loop {
            match recv_from(&self.socket, &mut buffer).await {
                Ok((len, peer)) => {
                    retry_ms = 0;
                    reports = 0;
                    self.route(peer, &mut buffer[..len]);
                }
                // The report of an earlier send does not slow down the next receive, up to a
                // burst: a socket that keeps returning reports without receiving anything is
                // broken like one that keeps failing in any other retryable way.
                Err(error) if icmp_report(error.kind()) && reports < REPORT_BURST => {
                    reports += 1;
                }
                Err(error) if retryable_receive_error(error.kind()) => {
                    // Retry once immediately, then avoid spinning if the socket stays ready.
                    if retry_ms == 0 {
                        tracing::debug!(%error, "retrying KCP receive");
                        retry_ms = 1;
                    } else {
                        tokio::time::sleep(Duration::from_millis(retry_ms)).await;
                        retry_ms = (retry_ms * 2).min(100);
                    }
                }
                Err(error) => {
                    tracing::error!(%error, "receiving KCP datagrams failed");
                    return;
                }
            }
        }
    }

    fn route(&self, peer: SocketAddr, data: &mut [u8]) {
        if data.len() > self.config.receive_limit() || !answerable(peer) {
            return;
        }

        let negotiate = self.config.handshake == KcpHandshake::SuperSocket;
        if negotiate && packet::parse_hello(data) == Some(0) {
            // Only accept answers. A full queue drops the hello like the network would, and
            // the client retries.
            let _ = self.hellos.try_send(Hello {
                peer,
                received: Instant::now(),
            });
            return;
        }

        let Some(segments) = packet::inspect(data, self.config.core.rcv_wnd) else {
            return;
        };

        let wire_conv = segments.conv;
        if negotiate && wire_conv == 0 {
            return;
        }

        let mut routes = self.routes.lock().unwrap();
        let entry = match routes.live.get(&(peer, wire_conv)) {
            Some(entry) => entry.clone(),
            None if !self.opens(&routes, peer, &segments) => return,
            None => {
                // Never await space in the backlog: active peers still need their ACKs.
                let Ok(slot) = self.opened.try_reserve() else {
                    return;
                };

                let mut conv = wire_conv;
                while conv == 0 || routes.live.contains_key(&(peer, conv)) {
                    conv = random_conv_id();
                }

                let (packets, incoming) = mpsc::channel(64);
                let entry = Entry {
                    conv,
                    packets,
                    watch: Watch::Off,
                };
                routes.live.insert((peer, conv), entry.clone());
                if wire_conv == 0 {
                    routes.live.insert((peer, 0), entry.clone());
                }

                let route = Route {
                    conv,
                    peer,
                    incoming,
                    routes: self.routes.clone(),
                    socket: self.socket.clone(),
                    opened: Instant::now(),
                    receiving: None,
                };
                drop(routes);
                slot.send(route);
                return entry.deliver(data, wire_conv);
            }
        };

        // Echoes of the listener's own window probes show nothing about the client. A datagram
        // that the route drops because it is busy still shows that the client is there.
        if entry.watch != Watch::Off && !segments.only_probes {
            if entry.watch == Watch::Waiting {
                self.heard.notify_one();
            }

            if let Some(watched) = routes.live.get_mut(&(peer, wire_conv)) {
                watched.watch = Watch::Heard(Instant::now());
            }
        }

        // Once a standard client uses the conversation assigned to its conv=0 packets,
        // a later conv=0 PUSH from the same address starts a new conversation.
        if wire_conv != 0
            && routes
                .live
                .get(&(peer, 0))
                .is_some_and(|e| e.conv == wire_conv)
        {
            routes.live.remove(&(peer, 0));
        }
        drop(routes);
        entry.deliver(data, wire_conv);
    }

    /// Whether a datagram for a conversation without a route opens one. In SuperSocket mode
    /// only the owner of the address received the ID, and only its KCP engine sends the first
    /// data or a window size with it. A window probe opens nothing: the listener sends those
    /// before the session exists, and an echo service at a forged address would return them.
    /// No segment of a closed session reopens it.
    fn opens(&self, routes: &RouteTable, peer: SocketAddr, segments: &Segments) -> bool {
        match self.config.handshake {
            KcpHandshake::Standard => segments.first_push,
            KcpHandshake::SuperSocket => {
                (segments.first_push || segments.window_size)
                    && !routes.retired.contains(peer, segments.conv)
                    && self.cookies.verify(peer, segments.conv)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::ErrorKind,
        net::{Ipv4Addr, Ipv6Addr},
        pin::{Pin, pin},
        task::{Context, Poll, Waker},
    };

    use kcp_core::constants::{IKCP_CMD_ACK, IKCP_CMD_PUSH, IKCP_CMD_WASK, IKCP_CMD_WINS};
    use tokio::time::{advance, timeout};

    use super::*;

    const PEER: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 9001);

    async fn router(config: KcpConfig) -> (Router, Backlog) {
        let socket = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        Router::new(socket, &config)
    }

    fn supersocket() -> KcpConfig {
        KcpConfig::default().handshake(KcpHandshake::SuperSocket)
    }

    fn push(conv: u32, sn: u8) -> Vec<u8> {
        let mut push = vec![0; 25];
        push[..4].copy_from_slice(&conv.to_le_bytes());
        push[4] = IKCP_CMD_PUSH;
        push[12] = sn;
        push[20] = 1;
        push
    }

    fn control(conv: u32, cmd: u8) -> Vec<u8> {
        let mut packet = packet::window_probe(conv, 128).to_vec();
        packet[4] = cmd;
        packet
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_preserve_a_route_until_a_fatal_receive_error() {
        let (router, mut backlog) = router(KcpConfig::default()).await;
        let mut push = push(7, 0);
        router.route(PEER, &mut push);
        let mut route = backlog.opened.try_recv().unwrap();
        assert_eq!(route.incoming.try_recv().unwrap(), push);

        push[12] = 1;
        let mut input = [
            Err(ErrorKind::HostUnreachable),
            Err(ErrorKind::NetworkUnreachable),
            Err(ErrorKind::ConnectionAborted),
            Err(ErrorKind::ConnectionReset),
            Err(ErrorKind::ConnectionRefused),
            Err(ErrorKind::Interrupted),
            Err(ErrorKind::WouldBlock),
            Err(ErrorKind::TimedOut),
            Ok(push.clone()),
            Err(ErrorKind::InvalidInput),
        ]
        .into_iter();

        router
            .run(async |_, buf| {
                let packet = input.next().expect("retried a fatal receive error")?;
                buf[..packet.len()].copy_from_slice(&packet);
                Ok((packet.len(), PEER))
            })
            .await;

        assert_eq!(route.incoming.try_recv().unwrap(), push);
        assert!(route.incoming.is_closed());
        assert!(backlog.opened.is_closed());
        assert!(backlog.opened.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn consecutive_errors_back_off_to_a_limit_and_reset_after_success() {
        let (router, _backlog) = router(KcpConfig::default()).await;
        let mut attempts = Vec::new();

        router
            .run(async |_, _| {
                attempts.push(Instant::now());
                match attempts.len() {
                    1..=10 | 12 => Err(ErrorKind::TimedOut.into()),
                    11 => Ok((0, PEER)),
                    13 => Err(ErrorKind::InvalidInput.into()),
                    _ => panic!("retried a fatal receive error"),
                }
            })
            .await;

        let delays: Vec<_> = attempts
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).as_millis())
            .collect();
        assert_eq!(delays, [0, 1, 2, 4, 8, 16, 32, 64, 100, 100, 0, 0]);
    }

    const REPORTS: [ErrorKind; 4] = [
        ErrorKind::ConnectionReset,
        ErrorKind::ConnectionRefused,
        ErrorKind::HostUnreachable,
        ErrorKind::NetworkUnreachable,
    ];

    /// Runs the receive task on the given results, then a fatal error, and returns the time in
    /// milliseconds between each receive and the next.
    async fn delays_between_receives(results: Vec<io::Result<()>>) -> Vec<u128> {
        let (router, _backlog) = router(KcpConfig::default()).await;
        let mut results = results.into_iter();
        let mut attempts = Vec::new();

        router
            .run(async |_, _| {
                attempts.push(Instant::now());
                match results.next() {
                    Some(Ok(())) => Ok((0, PEER)),
                    Some(Err(error)) => Err(error),
                    None => Err(ErrorKind::InvalidInput.into()),
                }
            })
            .await;

        attempts
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).as_millis())
            .collect()
    }

    fn reports(count: usize) -> impl Iterator<Item = io::Result<()>> {
        (0..count).map(|index| Err(REPORTS[index % REPORTS.len()].into()))
    }

    #[tokio::test(start_paused = true)]
    async fn reports_of_icmp_errors_for_earlier_sends_are_received_at_once() {
        // As on Windows, where each probe to a client that is gone draws one report. Reports do
        // not count toward the back-off of other errors either.
        let results = reports(100)
            .chain([Err(ErrorKind::TimedOut.into())])
            .chain(reports(100))
            .chain([Err(ErrorKind::TimedOut.into())])
            .collect();

        let delays = delays_between_receives(results).await;

        // Only the second timeout waits, as the second error after a success would.
        let mut expected = vec![0; 100];
        expected.extend([0]);
        expected.extend(vec![0; 100]);
        expected.extend([1]);
        assert_eq!(delays, expected);
    }

    #[tokio::test(start_paused = true)]
    async fn reports_that_keep_coming_without_a_datagram_back_off_after_a_burst() {
        let burst = REPORT_BURST as usize;
        let results = reports(burst + 3)
            .chain([Ok(())])
            .chain(reports(5))
            .collect();

        let delays = delays_between_receives(results).await;

        // The first report after the burst is retried at once like any retryable error, then
        // the delay doubles. A datagram ends the burst.
        let mut expected = vec![0; burst + 1];
        expected.extend([1, 2, 0]);
        expected.extend(vec![0; 5]);
        assert_eq!(delays, expected);
    }

    #[tokio::test]
    async fn datagrams_from_addresses_that_cannot_be_answered_open_nothing() {
        for config in [KcpConfig::default(), supersocket()] {
            let (router, mut backlog) = router(config.clone()).await;
            for peer in [
                "127.0.0.1:0",
                "[::1]:0",
                "0.0.0.0:9",
                "[::]:9",
                "224.0.0.1:9",
                "[ff02::1]:9",
                "255.255.255.255:9",
                "[::ffff:255.255.255.255]:9",
                "[::ffff:224.0.0.1]:9",
            ] {
                let peer = peer.parse().unwrap();
                router.route(peer, &mut packet::hello(0));
                router.route(peer, &mut push(7, 0));
            }

            assert!(router.routes.lock().unwrap().live.is_empty());
            assert!(backlog.opened.try_recv().is_err());
            assert!(backlog.hellos.try_recv().is_err());

            // The same datagrams from an ordinary address do get through.
            router.route(PEER, &mut packet::hello(0));
            router.route(PEER, &mut push(7, 0));
            let standard = config.handshake == KcpHandshake::Standard;
            assert_eq!(backlog.opened.try_recv().is_ok(), standard);
            assert_eq!(backlog.hellos.try_recv().is_ok(), !standard);
        }
    }

    #[tokio::test]
    async fn a_hello_that_cannot_be_answered_neither_fails_nor_holds_up_accept() {
        let mut listener =
            KcpListener::bind("127.0.0.1:0".parse().unwrap(), supersocket()).unwrap();
        let (router, backlog) = Router::new(listener.socket.clone(), &listener.config);
        listener.backlog = Some(backlog);

        // An IPv4 socket cannot send to an IPv6 address on any platform.
        let mut unanswerable = Some(SocketAddr::from((Ipv6Addr::LOCALHOST, 9)));
        let receiving = router.run(async |socket, buf| {
            let Some(peer) = unanswerable.take() else {
                return socket.recv_from(buf).await;
            };

            let hello = packet::hello(0);
            buf[..hello.len()].copy_from_slice(&hello);
            Ok((hello.len(), peer))
        });
        let client = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        client.connect(listener.local).await.unwrap();
        client.send(&packet::hello(0)).await.unwrap();

        let confirming = async {
            let mut reply = [0; 64];
            let len = client.recv(&mut reply).await.unwrap();
            let conv = packet::parse_hello(&reply[..len]).unwrap();
            client.send(&control(conv, IKCP_CMD_WINS)).await.unwrap();
        };
        let accepting = async { tokio::join!(listener.accept(), confirming).0 };
        let accepted = tokio::select! {
            () = receiving => panic!("the receive task stopped"),
            accepted = timeout(Duration::from_secs(1), accepting) => accepted,
        };

        let (_, info) = accepted.expect("accept was held up").unwrap().unwrap();
        assert_eq!(info.remote_addr(), client.local_addr().unwrap());

        // Nothing is repeated to the unreachable address, nor to the accepted client.
        assert!(listener.backlog.unwrap().probing.is_empty());
    }

    #[tokio::test]
    async fn only_a_first_push_or_a_window_size_with_the_offered_id_opens_a_route() {
        let (router, mut backlog) = router(supersocket()).await;
        let conv = backlog.cookies.offers(PEER).next().unwrap();
        let other = SocketAddr::from(([127, 0, 0, 1], 9002));
        let mut later = push(conv, 1);
        later.extend_from_slice(&control(conv, IKCP_CMD_ACK));
        // The listener itself sends window probes before a route exists, and an echo service
        // at a forged address would return them.
        let ignored = [
            (PEER, control(conv, IKCP_CMD_ACK)),
            (PEER, packet::window_probe(conv, 128).to_vec()),
            (PEER, later),
            (PEER, push(conv ^ 1, 0)),
            (PEER, control(conv ^ 1, IKCP_CMD_WINS)),
            (other, push(conv, 0)),
            (other, control(conv, IKCP_CMD_WINS)),
        ];
        let opening: [fn(u32) -> Vec<u8>; 3] = [
            |conv| push(conv, 0),
            |conv| control(conv, IKCP_CMD_WINS),
            // What `KcpConnector` sends to confirm its ID.
            |conv| [control(conv, IKCP_CMD_WINS), control(conv, IKCP_CMD_WASK)].concat(),
        ];

        for (peer, mut datagram) in ignored {
            router.route(peer, &mut datagram);
        }

        assert!(router.routes.lock().unwrap().live.is_empty());
        assert!(backlog.opened.try_recv().is_err());
        for (port, opening) in (9003..).zip(opening) {
            let peer = SocketAddr::from(([127, 0, 0, 1], port));
            let conv = backlog.cookies.offers(peer).next().unwrap();
            let mut datagram = opening(conv);
            router.route(peer, &mut datagram);
            let mut route = backlog.opened.try_recv().unwrap();

            assert_eq!((route.peer, route.conv), (peer, conv));
            assert_eq!(route.incoming.try_recv().unwrap(), datagram);
            assert_eq!(router.routes.lock().unwrap().live.len(), 1);
        }
    }

    #[tokio::test]
    async fn a_hello_forged_with_the_listeners_own_address_opens_nothing() {
        // Leaves a slow runner room to send the last probe before the reply expires.
        let handshake_timeout = Duration::from_millis(600);
        let config = supersocket().handshake_timeout(handshake_timeout);
        let mut listener = KcpListener::bind("127.0.0.1:0".parse().unwrap(), config).unwrap();
        let own = listener.local;
        let (router, backlog) = Router::new(listener.socket.clone(), &listener.config);
        let routes = router.routes.clone();
        listener.backlog = Some(backlog);

        let mut forged = Some(own);
        let mut returned = 0;
        let receiving = router.run(async |socket, buf| {
            if let Some(peer) = forged.take() {
                // Replies use `try_send_to`, which needs the driver to have seen the socket.
                socket.writable().await?;
                let hello = packet::hello(0);
                buf[..hello.len()].copy_from_slice(&hello);
                return Ok((hello.len(), peer));
            }

            let (len, peer) = socket.recv_from(buf).await?;
            returned += usize::from(peer == own);
            Ok((len, peer))
        });
        let accepting = timeout(handshake_timeout * 2, listener.accept());
        tokio::select! {
            () = receiving => panic!("the receive task stopped"),
            accepted = accepting => assert!(accepted.is_err(), "a session opened"),
        }

        // The reply and all four probes came back to the listener without opening anything.
        assert_eq!(returned, 5);
        assert!(routes.lock().unwrap().live.is_empty());
    }

    #[tokio::test]
    async fn a_closed_session_is_not_reopened_and_its_address_gets_another_id() {
        let (router, mut backlog) = router(supersocket()).await;
        let conv = backlog.assign(PEER).unwrap();
        router.route(PEER, &mut push(conv, 0));
        drop(backlog.opened.try_recv().unwrap());

        // A retransmitted first segment and a window size of the closed session.
        for mut late in [push(conv, 0), control(conv, IKCP_CMD_WINS)] {
            router.route(PEER, &mut late);
        }

        assert!(backlog.cookies.verify(PEER, conv));
        assert!(router.routes.lock().unwrap().live.is_empty());
        assert!(backlog.opened.try_recv().is_err());
        let next = backlog.assign(PEER).unwrap();
        assert_ne!(next, conv);
        router.route(PEER, &mut control(next, IKCP_CMD_WINS));
        assert_eq!(backlog.opened.try_recv().unwrap().conv, next);
    }

    #[tokio::test(start_paused = true)]
    async fn closed_sessions_retire_their_ids_for_two_handshake_timeouts() {
        let config = supersocket();
        let period = config.handshake_timeout * 2;
        let (router, mut backlog) = router(config).await;
        let other = SocketAddr::from(([127, 0, 0, 1], 9002));
        let mut close = |peer| {
            let conv = backlog.assign(peer).unwrap();
            router.route(peer, &mut push(conv, 0));
            drop(backlog.opened.try_recv().unwrap());
            conv
        };
        let retired = |peer, conv| router.routes.lock().unwrap().retired.contains(peer, conv);

        let first = close(PEER);
        advance(MS).await;
        let second = close(other);
        advance(period - MS).await;

        assert!(!retired(PEER, first));
        assert!(retired(other, second));
        advance(MS).await;
        assert!(!retired(other, second));

        // Retiring an ID forgets the expired ones.
        let third = close(PEER);
        let routes = router.routes.lock().unwrap();
        assert!(routes.retired.contains(PEER, third));
        assert_eq!(routes.retired.until.len(), 1);
        assert_eq!(routes.retired.expiry.len(), 1);
    }

    #[tokio::test]
    async fn standard_ids_are_not_retired() {
        let (router, mut backlog) = router(KcpConfig::default()).await;
        router.route(PEER, &mut push(7, 0));
        drop(backlog.opened.try_recv().unwrap());

        router.route(PEER, &mut push(7, 0));

        assert_eq!(backlog.opened.try_recv().unwrap().conv, 7);
        assert!(router.routes.lock().unwrap().retired.until.is_empty());
    }

    #[tokio::test]
    async fn a_hello_gets_an_id_that_no_live_or_recently_closed_route_of_its_address_uses() {
        let (router, mut backlog) = router(supersocket()).await;
        let offers: Vec<_> = backlog.cookies.offers(PEER).collect();
        let other = SocketAddr::from(([127, 0, 0, 1], 9002));
        let mut routes = Vec::new();

        for &conv in &offers[..3] {
            assert_eq!(backlog.assign(PEER), Some(conv));
            router.route(PEER, &mut push(conv, 0));
            routes.push(backlog.opened.try_recv().unwrap());
        }

        routes.swap_remove(1);
        assert_eq!(backlog.assign(PEER), Some(offers[3]));
        router.route(PEER, &mut push(offers[3], 0));
        routes.push(backlog.opened.try_recv().unwrap());
        assert_eq!(backlog.assign(PEER), None);
        assert_eq!(backlog.assign(other), backlog.cookies.offers(other).next());
    }

    #[tokio::test(start_paused = true)]
    async fn a_probe_is_not_repeated_once_its_reply_is_older_than_the_handshake_timeout() {
        let config = supersocket();
        let handshake_timeout = config.handshake_timeout;
        let (_router, mut backlog) = router(config).await;
        let (late, first) = client().await;
        let (timely, second) = client().await;
        // Replies use `try_send_to`, which needs the driver to have seen the new socket.
        backlog.socket.writable().await.unwrap();

        // `accept` answers two hellos, then is not polled until the first reply is too old.
        backlog.answer(hello_from(first));
        advance(handshake_timeout * 3 / 5).await;
        backlog.answer(hello_from(second));
        advance(handshake_timeout * 2 / 5).await;
        backlog.repeat_probes();
        advance(handshake_timeout / 2).await;
        backlog.repeat_probes();
        advance(handshake_timeout).await;
        backlog.repeat_probes();

        let [late, timely] = sent(&backlog, [&late, &timely]).await;
        let conv = packet::parse_hello(&late[0]).unwrap();
        assert_eq!(late[1..], [probe(conv)]);
        let conv = packet::parse_hello(&timely[0]).unwrap();
        // The second and the third repeat were both past, so they went out as one.
        assert_eq!(timely[1..], [probe(conv), probe(conv), probe(conv)]);
        assert!(backlog.probing.is_empty());
    }

    const MS: Duration = Duration::from_millis(1);

    /// A client socket, so that a test can read what the listener sends to it.
    async fn client() -> (UdpSocket, SocketAddr) {
        let socket = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let address = socket.local_addr().unwrap();
        (socket, address)
    }

    fn hello_from(peer: SocketAddr) -> Hello {
        Hello {
            peer,
            received: Instant::now(),
        }
    }

    /// Confirms the first ID offered to `peer` the way `KcpConnector` does, which opens a route.
    fn confirm(router: &Router, backlog: &Backlog, peer: SocketAddr) -> u32 {
        let conv = backlog.cookies.offers(peer).next().unwrap();
        router.route(peer, &mut confirmation(conv));
        conv
    }

    /// What `KcpConnector` sends to confirm its ID.
    fn confirmation(conv: u32) -> Vec<u8> {
        [control(conv, IKCP_CMD_WINS), control(conv, IKCP_CMD_WASK)].concat()
    }

    /// Polls `future` once, as the task that runs `accept` does each time it wakes.
    fn poll_once<F: Future>(future: Pin<&mut F>) -> Poll<F::Output> {
        future.poll(&mut Context::from_waker(Waker::noop()))
    }

    /// What the listener sent to each client since the last call.
    async fn sent<const N: usize>(
        backlog: &Backlog,
        clients: [&UdpSocket; N],
    ) -> [Vec<Vec<u8>>; N] {
        for client in clients {
            let end = client.local_addr().unwrap();
            backlog.socket.send_to(b"end", end).await.unwrap();
        }

        let mut all = Vec::new();
        for client in clients {
            let mut datagrams = received(client, backlog.socket.local_addr().unwrap()).await;
            datagrams.pop();
            all.push(datagrams);
        }

        all.try_into().unwrap()
    }

    fn probe(conv: u32) -> Vec<u8> {
        packet::window_probe(conv, 128).to_vec()
    }

    #[tokio::test(start_paused = true)]
    async fn a_route_that_did_not_wait_is_returned_at_once() {
        let (router, mut backlog) = router(supersocket()).await;
        let (client, peer) = client().await;
        backlog.socket.writable().await.unwrap();

        let conv = confirm(&router, &backlog, peer);
        let route = timeout(MS, backlog.next())
            .await
            .expect("the route was checked");

        assert_eq!(
            route.map(|route| (route.peer, route.conv)),
            Some((peer, conv))
        );
        assert_eq!(sent(&backlog, [&client]).await, [Vec::<Vec<u8>>::new()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_route_that_waited_is_returned_once_its_client_is_heard_from_again() {
        let (router, mut backlog) = router(supersocket()).await;
        let (client, peer) = client().await;
        backlog.socket.writable().await.unwrap();
        let conv = confirm(&router, &backlog, peer);

        // As while the server is at its connection limit.
        advance(RECENT * 2).await;

        // A window probe, such as an echo of the listener's own, shows nothing.
        let checking = timeout(MS, backlog.next()).await;
        assert!(checking.is_err(), "the route was returned without a check");
        router.route(peer, &mut control(conv, IKCP_CMD_WASK));
        assert!(timeout(MS, backlog.next()).await.is_err());
        router.route(peer, &mut control(conv, IKCP_CMD_WINS));
        let route = timeout(MS, backlog.next())
            .await
            .expect("the route was not returned");

        assert_eq!(route.map(|route| route.conv), Some(conv));
        assert_eq!(sent(&backlog, [&client]).await, [[probe(conv)]]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_route_that_waited_and_stays_silent_is_dropped_and_its_id_retired() {
        let config = supersocket();
        let handshake_timeout = config.handshake_timeout;
        let (router, mut backlog) = router(config).await;
        let (client, peer) = client().await;
        backlog.socket.writable().await.unwrap();
        let conv = confirm(&router, &backlog, peer);
        advance(RECENT * 2).await;

        let accepted = timeout(handshake_timeout * 2, backlog.next()).await;

        assert!(accepted.is_err(), "a silent route was returned");
        let retired = {
            let routes = router.routes.lock().unwrap();
            !routes.live.contains_key(&(peer, conv)) && routes.retired.contains(peer, conv)
        };
        assert!(retired, "the route was not dropped or its ID not retired");

        // Probed when the check started and again halfway.
        assert_eq!(
            sent(&backlog, [&client]).await,
            [[probe(conv), probe(conv)]]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_heard_from_while_accept_was_not_polled_is_checked_again() {
        let config = supersocket();
        let handshake_timeout = config.handshake_timeout;
        let (router, mut backlog) = router(config).await;
        let (client, peer) = client().await;
        backlog.socket.writable().await.unwrap();
        let conv = confirm(&router, &backlog, peer);
        advance(RECENT * 2).await;
        let checking = timeout(MS, backlog.next()).await;
        assert!(checking.is_err(), "the route was returned without a check");

        // Its client answered while the server waited for a connection slot, for longer than a
        // check lasts. It may have given up since, but its route is not dropped unasked.
        router.route(peer, &mut control(conv, IKCP_CMD_WINS));
        advance(handshake_timeout * 2).await;

        assert!(timeout(MS, backlog.next()).await.is_err());
        router.route(peer, &mut control(conv, IKCP_CMD_WINS));
        let route = timeout(MS, backlog.next())
            .await
            .expect("the route was not returned");
        assert_eq!(route.map(|route| route.conv), Some(conv));
        assert_eq!(
            sent(&backlog, [&client]).await,
            [[probe(conv), probe(conv)]]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn a_route_that_opens_while_accept_waits_is_returned_however_late_accept_wakes() {
        let (router, mut backlog) = router(supersocket()).await;
        let (client, peer) = client().await;
        backlog.socket.writable().await.unwrap();
        let conv = backlog.cookies.offers(peer).next().unwrap();

        // The task that runs `accept` wakes up long after the client confirms its ID, as on a
        // busy runtime.
        let returned = {
            let mut next = pin!(backlog.next());
            assert!(poll_once(next.as_mut()).is_pending());
            router.route(peer, &mut confirmation(conv));
            advance(RECENT * 3).await;
            poll_once(next.as_mut())
        };

        let Poll::Ready(route) = returned else {
            panic!("the route was checked");
        };
        assert_eq!(
            route.map(|route| (route.peer, route.conv)),
            Some((peer, conv))
        );
        assert_eq!(sent(&backlog, [&client]).await, [Vec::<Vec<u8>>::new()]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_client_heard_from_while_accept_waits_is_accepted_however_late_accept_wakes() {
        let (router, mut backlog) = router(supersocket()).await;
        let (client, peer) = client().await;
        backlog.socket.writable().await.unwrap();
        let conv = confirm(&router, &backlog, peer);
        advance(RECENT * 2).await;

        // The client answers the check, and the task that runs `accept` wakes up long after.
        let returned = {
            let mut next = pin!(backlog.next());
            let checking = poll_once(next.as_mut());
            assert!(
                checking.is_pending(),
                "the route was returned without a check"
            );
            router.route(peer, &mut control(conv, IKCP_CMD_WINS));
            advance(RECENT * 3).await;
            poll_once(next.as_mut())
        };

        let Poll::Ready(route) = returned else {
            panic!("the answer was taken for an old one");
        };
        assert_eq!(route.map(|route| route.conv), Some(conv));
        assert_eq!(sent(&backlog, [&client]).await, [[probe(conv)]]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_fresh_route_is_returned_at_once_however_many_routes_are_checked() {
        let (router, mut backlog) = router(supersocket().max_pending_connections(2)).await;
        let clients = [client().await, client().await, client().await];
        backlog.socket.writable().await.unwrap();
        for (_, peer) in &clients[..2] {
            confirm(&router, &backlog, *peer);
        }

        advance(RECENT * 2).await;
        let checking = timeout(MS, backlog.next()).await;
        assert!(checking.is_err(), "a route was returned without a check");

        let conv = confirm(&router, &backlog, clients[2].1);
        let route = timeout(MS, backlog.next())
            .await
            .expect("the route waited behind the checks");

        assert_eq!(route.map(|route| route.conv), Some(conv));
    }

    #[tokio::test(start_paused = true)]
    async fn a_check_ends_only_half_the_handshake_timeout_after_its_repeated_probe() {
        let config = supersocket();
        let handshake_timeout = config.handshake_timeout;
        let (router, mut backlog) = router(config).await;
        let (client, peer) = client().await;
        backlog.socket.writable().await.unwrap();
        let conv = confirm(&router, &backlog, peer);
        advance(RECENT * 2).await;
        let checking = timeout(MS, backlog.next()).await;
        assert!(checking.is_err(), "the route was returned without a check");

        // `accept` is not polled for longer than a check lasts, as while the server waits for a
        // connection slot, and the first probe was lost.
        advance(handshake_timeout * 6 / 5).await;
        assert!(timeout(MS, backlog.next()).await.is_err());
        let live = router
            .routes
            .lock()
            .unwrap()
            .live
            .contains_key(&(peer, conv));
        assert!(live, "the check ended before its probe was repeated");
        assert_eq!(
            sent(&backlog, [&client]).await,
            [[probe(conv), probe(conv)]]
        );

        // The client answers the repeated probe just in time.
        advance(handshake_timeout / 2 - MS * 2).await;
        router.route(peer, &mut control(conv, IKCP_CMD_WINS));
        let route = timeout(MS, backlog.next())
            .await
            .expect("the route was not returned");
        assert_eq!(route.map(|route| route.conv), Some(conv));
    }

    #[tokio::test(start_paused = true)]
    async fn accept_answers_hellos_while_it_checks_routes() {
        let (router, mut backlog) = router(supersocket()).await;
        let (checked, waited) = client().await;
        let (greeted, new) = client().await;
        backlog.socket.writable().await.unwrap();
        let conv = confirm(&router, &backlog, waited);
        advance(RECENT * 2).await;
        router.route(new, &mut packet::hello(0));

        let accepted = timeout(MS, backlog.next()).await;

        assert!(accepted.is_err(), "the route was returned without a check");
        let [checked, greeted] = sent(&backlog, [&checked, &greeted]).await;
        assert_eq!(checked, [probe(conv)]);
        let assigned = packet::parse_hello(&greeted[0]).unwrap();
        assert_eq!(greeted, [packet::hello(assigned).to_vec(), probe(assigned)]);
    }

    /// Whether the route of `conv` is live and its ID retired.
    fn state(router: &Router, peer: SocketAddr, conv: u32) -> (bool, bool) {
        let routes = router.routes.lock().unwrap();
        (
            routes.live.contains_key(&(peer, conv)),
            routes.retired.contains(peer, conv),
        )
    }

    #[tokio::test(start_paused = true)]
    async fn accept_checks_no_more_routes_than_may_wait_in_the_backlog() {
        let (router, mut backlog) = router(supersocket().max_pending_connections(2)).await;
        let clients = [
            client().await,
            client().await,
            client().await,
            client().await,
        ];
        backlog.socket.writable().await.unwrap();
        let first: Vec<_> = clients[..2]
            .iter()
            .map(|(_, peer)| confirm(&router, &backlog, *peer))
            .collect();
        advance(RECENT * 2).await;
        let checking = timeout(MS, backlog.next()).await;
        assert!(checking.is_err(), "a route was returned without a check");

        // These waited too, and there is no room to check them.
        let second: Vec<_> = clients[2..]
            .iter()
            .map(|(_, peer)| confirm(&router, &backlog, *peer))
            .collect();
        advance(RECENT * 2).await;
        assert!(timeout(MS, backlog.next()).await.is_err());
        assert_eq!(state(&router, clients[2].1, second[0]), (false, true));
        assert_eq!(state(&router, clients[3].1, second[1]), (false, true));
        router.route(clients[0].1, &mut control(first[0], IKCP_CMD_WINS));
        let route = timeout(MS, backlog.next())
            .await
            .expect("the route was not returned");
        assert_eq!(route.map(|route| route.conv), Some(first[0]));
        assert!(timeout(MS, backlog.next()).await.is_err());

        let sockets = clients.each_ref().map(|(socket, _)| socket);
        let [a, b, c, d] = sent(&backlog, sockets).await;
        assert_eq!(a, [probe(first[0])]);
        assert_eq!(b, [probe(first[1])]);
        assert!(c.is_empty(), "{c:?}");
        assert!(d.is_empty(), "{d:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn hello_probes_are_repeated_each_quarter_of_the_handshake_timeout_until_the_id_is_used()
    {
        let config = supersocket();
        let quarter = config.handshake_timeout / 4;
        let (router, mut backlog) = router(config).await;
        let (silent, peer) = client().await;
        let (confirming, confirmer) = client().await;
        backlog.socket.writable().await.unwrap();

        backlog.answer(hello_from(peer));
        backlog.answer(hello_from(confirmer));
        let [silent_reply, confirming_reply] = sent(&backlog, [&silent, &confirming]).await;
        let conv = packet::parse_hello(&silent_reply[0]).unwrap();
        let used = packet::parse_hello(&confirming_reply[0]).unwrap();
        assert_eq!(silent_reply[1..], [probe(conv)]);
        assert_eq!(confirming_reply[1..], [probe(used)]);
        for repeat in 1..=3 {
            advance(quarter - MS).await;
            backlog.repeat_probes();
            let early = sent(&backlog, [&silent, &confirming]).await;
            assert!(
                early.iter().all(Vec::is_empty),
                "repeat {repeat}: {early:?}"
            );
            advance(MS).await;
            backlog.repeat_probes();

            let [silent_repeat, confirming_repeat] = sent(&backlog, [&silent, &confirming]).await;
            assert_eq!(silent_repeat, [probe(conv)], "repeat {repeat}");
            let expected = if repeat == 1 {
                vec![probe(used)]
            } else {
                vec![]
            };
            assert_eq!(confirming_repeat, expected, "repeat {repeat}");
            if repeat == 1 {
                router.route(confirmer, &mut control(used, IKCP_CMD_WINS));
            }
        }

        advance(quarter * 8).await;
        backlog.repeat_probes();
        let after = sent(&backlog, [&silent, &confirming]).await;
        assert!(after.iter().all(Vec::is_empty), "{after:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_retried_hello_is_answered_but_does_not_repeat_its_probes_twice() {
        let config = supersocket();
        let handshake_timeout = config.handshake_timeout;
        let (_router, mut backlog) = router(config).await;
        let (client, peer) = client().await;
        backlog.socket.writable().await.unwrap();

        backlog.answer(hello_from(peer));
        backlog.answer(hello_from(peer));
        let [replies] = sent(&backlog, [&client]).await;
        let conv = packet::parse_hello(&replies[0]).unwrap();
        let reply = packet::hello(conv).to_vec();
        assert_eq!(replies, [reply.clone(), probe(conv), reply, probe(conv)]);

        // The first repeat came due while accept was not polled, so it and the second are one.
        advance(handshake_timeout / 2).await;
        backlog.repeat_probes();

        assert_eq!(sent(&backlog, [&client]).await, [[probe(conv)]]);
    }

    #[tokio::test(start_paused = true)]
    async fn a_full_probe_queue_keeps_its_probes_and_takes_no_new_ones() {
        let config = supersocket().max_pending_connections(1);
        let handshake_timeout = config.handshake_timeout;
        let (_router, mut backlog) = router(config).await;
        let (first, early) = client().await;
        let (second, late) = client().await;
        backlog.socket.writable().await.unwrap();

        backlog.answer(hello_from(early));
        backlog.answer(hello_from(late));
        let [first_reply, second_reply] = sent(&backlog, [&first, &second]).await;
        let kept = packet::parse_hello(&first_reply[0]).unwrap();
        let refused = packet::parse_hello(&second_reply[0]).unwrap();

        // Both are answered, with the probe that follows each reply.
        assert_eq!(first_reply[1..], [probe(kept)]);
        assert_eq!(second_reply[1..], [probe(refused)]);
        advance(handshake_timeout / 2).await;
        backlog.repeat_probes();

        assert_eq!(
            sent(&backlog, [&first, &second]).await,
            [vec![probe(kept)], vec![]]
        );
    }

    /// The datagrams that `socket` received from `from` up to `end`. Others are ignored: tests
    /// of other processes may send to a port that this one has just got.
    async fn received(socket: &UdpSocket, from: SocketAddr) -> Vec<Vec<u8>> {
        let mut datagrams = Vec::new();
        let mut packet = [0; 64];
        while datagrams.last().is_none_or(|last: &Vec<u8>| last != b"end") {
            let (len, source) = socket.recv_from(&mut packet).await.unwrap();
            if source == from {
                datagrams.push(packet[..len].to_vec());
            }
        }

        datagrams
    }
}
