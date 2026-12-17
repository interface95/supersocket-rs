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
    sync::mpsc,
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
/// With [`KcpHandshake::SuperSocket`], [`accept`](Listener::accept) answers each hello with a
/// conversation ID derived from the client's address and a key of this listener, followed by
/// a KCP window probe that uses it. It returns the session only after a packet with that ID
/// arrives from the same address, so a hello from a forged address opens nothing, and
/// unanswered hellos hold no state.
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

type Routes = Arc<Mutex<HashMap<(SocketAddr, u32), Entry>>>;

#[derive(Clone)]
struct Entry {
    conv: u32,
    packets: mpsc::Sender<Bytes>,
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
        routes.remove(&(self.peer, self.conv));
        if routes
            .get(&(self.peer, 0))
            .is_some_and(|e| e.conv == self.conv)
        {
            routes.remove(&(self.peer, 0));
        }
    }
}

/// A hello that waits for [`KcpListener::accept`] to answer it.
struct Hello {
    peer: SocketAddr,
    received: Instant,
}

/// A window probe to repeat once if its peer has not used the conversation ID by then.
struct Probe {
    due: Instant,
    peer: SocketAddr,
    conv: u32,
}

/// What waits for [`KcpListener::accept`]: opened routes and, in SuperSocket mode, unanswered
/// hellos and the window probes to repeat. Only `accept` answers hellos, so no client gets an
/// ID while nobody accepts. Everything lives here, so dropping an `accept` future loses nothing.
struct Backlog {
    opened: mpsc::Receiver<Route>,
    hellos: mpsc::Receiver<Hello>,
    probes: VecDeque<Probe>,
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

    /// Answers hellos and repeats window probes until a client uses its ID. Its route then
    /// holds an ID that the client relies on, so it does not expire in the backlog.
    async fn next_confirmed(&mut self) -> Option<Route> {
        loop {
            let due = self.probes.front().map(|probe| probe.due);
            tokio::select! {
                biased;
                route = self.opened.recv() => {
                    if let Some(route) = &route {
                        // After the session closes, a repeated probe would reopen it.
                        self.probes
                            .retain(|probe| probe.peer != route.peer || probe.conv != route.conv);
                    }

                    return route;
                }
                () = sleep_until_due(due) => self.repeat_probes(),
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

        // A KCP engine answers the probe, even while its application waits for the server.
        let probe = packet::window_probe(conv, self.config.core.rcv_wnd);
        self.send(&probe, hello.peer);
        if self.probes.len() >= self.config.max_pending_connections {
            self.probes.pop_front();
        }

        self.probes.push_back(Probe {
            due: Instant::now() + self.config.handshake_timeout / 2,
            peer: hello.peer,
            conv,
        });
    }

    /// The first ID for `peer` that no live route uses, so that a client can reconnect from
    /// the same address while its previous session is still alive.
    fn assign(&self, peer: SocketAddr) -> Option<u32> {
        let routes = self.routes.lock().unwrap();
        self.cookies
            .offers(peer)
            .find(|&conv| !routes.contains_key(&(peer, conv)))
    }

    fn repeat_probes(&mut self) {
        let now = Instant::now();
        while self.probes.front().is_some_and(|probe| probe.due <= now) {
            let probe = self.probes.pop_front().unwrap();

            // A route means that the peer has used its ID.
            if !self
                .routes
                .lock()
                .unwrap()
                .contains_key(&(probe.peer, probe.conv))
            {
                let packet = packet::window_probe(probe.conv, self.config.core.rcv_wnd);
                self.send(&packet, probe.peer);
            }
        }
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
    cookies: Cookies,
    config: KcpConfig,
}

impl Drop for Router {
    fn drop(&mut self) {
        // Release the per-stream senders if the socket fails. Each driver observes EOF.
        self.routes.lock().unwrap().clear();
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
        let routes = Routes::default();
        let cookies = Cookies::new(config.handshake_timeout);
        let backlog = Backlog {
            opened: waiting,
            hellos: unanswered,
            probes: VecDeque::new(),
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
        loop {
            match recv_from(&self.socket, &mut buffer).await {
                Ok((len, peer)) => {
                    retry_ms = 0;
                    self.route(peer, &mut buffer[..len]);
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
        let entry = match routes.get(&(peer, wire_conv)) {
            Some(entry) => entry.clone(),
            None if !self.opens(peer, &segments) => return,
            None => {
                // Never await space in the backlog: active peers still need their ACKs.
                let Ok(slot) = self.opened.try_reserve() else {
                    return;
                };

                let mut conv = wire_conv;
                while conv == 0 || routes.contains_key(&(peer, conv)) {
                    conv = random_conv_id();
                }

                let (packets, incoming) = mpsc::channel(64);
                let entry = Entry { conv, packets };
                routes.insert((peer, conv), entry.clone());
                if wire_conv == 0 {
                    routes.insert((peer, 0), entry.clone());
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

        // Once a standard client uses the conversation assigned to its conv=0 packets,
        // a later conv=0 PUSH from the same address starts a new conversation.
        if wire_conv != 0 && routes.get(&(peer, 0)).is_some_and(|e| e.conv == wire_conv) {
            routes.remove(&(peer, 0));
        }
        drop(routes);
        entry.deliver(data, wire_conv);
    }

    /// Whether a datagram for a conversation without a route opens one. In SuperSocket mode
    /// only the owner of the address received the ID, and ACKs or later data of a closed
    /// session do not reopen it.
    fn opens(&self, peer: SocketAddr, segments: &Segments) -> bool {
        match self.config.handshake {
            KcpHandshake::Standard => segments.first_push,
            KcpHandshake::SuperSocket => {
                (segments.first_push || segments.window) && self.cookies.verify(peer, segments.conv)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::ErrorKind,
        net::{Ipv4Addr, Ipv6Addr},
    };

    use kcp_core::constants::{IKCP_CMD_ACK, IKCP_CMD_PUSH, IKCP_CMD_WINS};
    use tokio::time::timeout;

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
                    1..=10 | 12 => Err(ErrorKind::ConnectionReset.into()),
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

            assert!(router.routes.lock().unwrap().is_empty());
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
        assert!(listener.backlog.unwrap().probes.is_empty());
    }

    #[tokio::test]
    async fn only_a_first_push_or_a_window_segment_with_the_offered_id_opens_a_route() {
        let (router, mut backlog) = router(supersocket()).await;
        let conv = backlog.cookies.offers(PEER).next().unwrap();
        let other = SocketAddr::from(([127, 0, 0, 1], 9002));
        let mut later = push(conv, 1);
        later.extend_from_slice(&control(conv, IKCP_CMD_ACK));
        let ignored = [
            (PEER, control(conv, IKCP_CMD_ACK)),
            (PEER, later),
            (PEER, push(conv ^ 1, 0)),
            (PEER, packet::window_probe(conv ^ 1, 128).to_vec()),
            (other, push(conv, 0)),
            (other, control(conv, IKCP_CMD_WINS)),
        ];
        let opening = [
            push(conv, 0),
            packet::window_probe(conv, 128).to_vec(),
            control(conv, IKCP_CMD_WINS),
        ];

        for (peer, mut datagram) in ignored {
            router.route(peer, &mut datagram);
        }

        assert!(router.routes.lock().unwrap().is_empty());
        assert!(backlog.opened.try_recv().is_err());
        for mut datagram in opening {
            router.route(PEER, &mut datagram);
            let mut route = backlog.opened.try_recv().unwrap();

            assert_eq!(route.conv, conv);
            assert_eq!(route.incoming.try_recv().unwrap(), datagram);
            assert_eq!(router.routes.lock().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn a_hello_gets_an_id_that_no_live_route_of_its_address_uses() {
        let (router, mut backlog) = router(supersocket()).await;
        let offers: Vec<_> = backlog.cookies.offers(PEER).collect();
        let other = SocketAddr::from(([127, 0, 0, 1], 9002));
        let mut routes = Vec::new();

        for &conv in &offers {
            assert_eq!(backlog.assign(PEER), Some(conv));
            router.route(PEER, &mut push(conv, 0));
            routes.push(backlog.opened.try_recv().unwrap());
        }

        assert_eq!(backlog.assign(PEER), None);
        assert_eq!(backlog.assign(other), backlog.cookies.offers(other).next());
        routes.swap_remove(1);
        assert_eq!(backlog.assign(PEER), Some(offers[1]));
    }
}
