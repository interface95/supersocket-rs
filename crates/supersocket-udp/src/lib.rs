//! UDP for supersocket-rs, like SuperSocket's `UseUdp()`.
//!
//! A [`UdpListener`] receives datagrams on one socket and turns them into sessions, so that the
//! server's pipeline filters, handlers, commands and middleware work on UDP as they do on TCP.
//! The first datagram from a peer opens a session on a virtual connection, later datagrams from
//! that peer are delivered to it, and what the session sends goes back to the peer as datagrams.
//! Which datagrams belong to one session is decided by a [`SessionKey`]: by default the peer's
//! address, like SuperSocket's `IPAddressUdpSessionIdentifierProvider`.
//!
//! A peer never says goodbye on UDP, so set
//! [`idle_session_timeout`](supersocket_server::ServerOptions::idle_session_timeout) to close
//! sessions whose peer went silent; without it they live until the server shuts down.
//!
//! ```no_run
//! use supersocket_proto::LineFilter;
//! use supersocket_server::Server;
//! use supersocket_udp::UdpListener;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! Server::builder(LineFilter::default)
//!     .on_package(async |session, package| {
//!         session.send(format!("{}\r\n", package.text)).await?;
//!         Ok(())
//!     })
//!     .configure(|options| options.idle_session_timeout = Some(std::time::Duration::from_secs(60)))
//!     .listener(UdpListener::bind("0.0.0.0:4040".parse()?)?)
//!     .build()?
//!     .run()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! What a session sends goes out as datagrams of what was queued together, as a connection
//! batches writes: the peer must cut the stream into packages with the same framing. A batch
//! larger than [`max_send_size`](UdpListener::max_send_size) is sent as several datagrams. Enable
//! [`preserve_datagram_boundaries`](UdpListener::preserve_datagram_boundaries) when each send call
//! must go out as its own UDP datagram and oversize writes should fail instead of being split. A
//! [`RouteResolver`] can also inspect or redirect candidate session keys asynchronously before
//! internal routing. A datagram that does not fit in the peer's buffers or exceeds the path's
//! limits is lost, as on any UDP socket. Empty datagrams are ignored.

use std::{
    collections::{HashMap, VecDeque},
    fmt,
    future::{Future, poll_fn},
    hash::Hash,
    io,
    net::SocketAddr,
    ops::ControlFlow,
    pin::{Pin, pin},
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
    time::Duration,
};

pub use bytes;
use bytes::{Buf, Bytes};
use supersocket_connection::{BoxStream, catch_panic, catch_panic_sync};
use supersocket_server::{
    ConnectionInfo, ListenAddr, Listener, ListenerFactory, ServerBuilder, SessionState,
};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::UdpSocket,
    sync::{
        mpsc::{self, error::TrySendError},
        watch,
    },
    task::JoinSet,
    time::Instant,
};

/// Decides which session a datagram belongs to, like SuperSocket's
/// `IUdpSessionIdentifierProvider`. The default, [`ByAddress`], keys sessions by the peer's
/// address; a protocol that carries a session id in every datagram can key them by that instead,
/// so a client whose address changes keeps its session: replies go to the address its latest
/// datagram came from, while [`remote_addr`](supersocket_server::Session::remote_addr) stays the
/// address of the first one.
pub trait SessionKey: Send + 'static {
    /// The key of a session. If cloning, hashing or comparing it panics while routing a
    /// datagram, the listener drops that datagram and continues receiving.
    type Key: Eq + Hash + Clone + Send + 'static;

    /// The key of the session `datagram` from `remote` belongs to. If the callback panics,
    /// that datagram is dropped and the listener continues receiving.
    fn key(&self, remote: SocketAddr, datagram: &[u8]) -> Self::Key;
}

/// Keys sessions by the address of the peer.
#[derive(Debug, Clone, Copy, Default)]
pub struct ByAddress;

impl SessionKey for ByAddress {
    type Key = SocketAddr;

    fn key(&self, remote: SocketAddr, _datagram: &[u8]) -> SocketAddr {
        remote
    }
}

/// Asynchronously resolves which session key a datagram belongs to before the listener looks up
/// or opens a session.
///
/// Install a resolver with [`UdpListener::route_resolver`]. For each non-empty datagram,
/// [`SessionKey::key`] first computes a candidate key synchronously; the resolver can then keep
/// that key (`Some(key)`), redirect the datagram to another canonical key (`Some(canonical)`), or
/// dismiss it (`None`) before internal routing. Two peers that resolve to the same canonical key
/// share one session, whose replies follow the newest delivered datagram by original arrival order
/// rather than lookup completion order, so a slow older lookup cannot revert replies to a stale
/// peer address.
///
/// Resolution runs without holding internal routing locks, is bounded by
/// [`route_resolve_timeout`](UdpListener::route_resolve_timeout) and
/// [`route_resolve_concurrency`](UdpListener::route_resolve_concurrency), and is cancelled when
/// the listener shuts down or changes keys. At most one lookup runs at a time per source
/// [`SocketAddr`], preserving per-peer receive order and stream framing while distinct sources
/// make progress concurrently. Later datagrams from a source with an in-flight lookup wait in a
/// bounded reused FIFO queue (up to [`queue_capacity`](UdpListener::queue_capacity), capped
/// internally per source and overall); excess bursts from that source and datagrams whose lookup
/// times out or panics are dropped without blocking other peers.
///
/// ```no_run
/// use std::net::SocketAddr;
/// use supersocket_udp::{RouteResolver, SessionKey, UdpListener, bytes::Bytes};
///
/// struct ByToken;
///
/// impl SessionKey for ByToken {
///     type Key = u8;
///
///     fn key(&self, _remote: SocketAddr, datagram: &[u8]) -> u8 {
///         datagram[0]
///     }
/// }
///
/// struct Directory;
///
/// impl RouteResolver<u8> for Directory {
///     async fn resolve(&self, _remote: SocketAddr, key: u8, _datagram: Bytes) -> Option<u8> {
///         match key {
///             b'1' | b'2' => Some(b'A'),
///             b'x' => None,
///             other => Some(other),
///         }
///     }
/// }
///
/// # fn bind() -> std::io::Result<UdpListener<ByToken>> {
/// UdpListener::bind("127.0.0.1:0".parse().unwrap())
///     .map(|listener| listener.keyed_by(ByToken).route_resolver(Directory))
/// # }
/// ```
pub trait RouteResolver<Key>: Send + Sync + 'static {
    /// Resolves the canonical session key for `datagram` from `remote`, starting from the
    /// candidate `key` computed by [`SessionKey`]. Returning `None` drops the datagram without
    /// opening or waking a session.
    fn resolve(
        &self,
        remote: SocketAddr,
        key: Key,
        datagram: Bytes,
    ) -> impl Future<Output = Option<Key>> + Send;
}

impl<Key, F, Fut> RouteResolver<Key> for F
where
    Key: Send + 'static,
    F: Fn(SocketAddr, Key, Bytes) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Option<Key>> + Send,
{
    fn resolve(
        &self,
        remote: SocketAddr,
        key: Key,
        datagram: Bytes,
    ) -> impl Future<Output = Option<Key>> + Send {
        self(remote, key, datagram)
    }
}

impl<Key, R> RouteResolver<Key> for Arc<R>
where
    Key: Send + 'static,
    R: RouteResolver<Key>,
{
    fn resolve(
        &self,
        remote: SocketAddr,
        key: Key,
        datagram: Bytes,
    ) -> impl Future<Output = Option<Key>> + Send {
        (**self).resolve(remote, key, datagram)
    }
}

type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

trait DynRouteResolver<Key>: Send + Sync {
    fn resolve<'a>(
        &'a self,
        remote: SocketAddr,
        key: Key,
        datagram: Bytes,
    ) -> BoxFuture<'a, Option<Key>>;
}

impl<Key: Send + 'static, R: RouteResolver<Key>> DynRouteResolver<Key> for R {
    fn resolve<'a>(
        &'a self,
        remote: SocketAddr,
        key: Key,
        datagram: Bytes,
    ) -> BoxFuture<'a, Option<Key>> {
        Box::pin(RouteResolver::resolve(self, remote, key, datagram))
    }
}

/// The largest datagram the listener receives; longer ones are cut off.
const MAX_DATAGRAM_SIZE: usize = 64 * 1024;

/// The largest datagram sent; a larger batch is sent as several. Within what every platform
/// sends without special settings: macOS refuses datagrams over 9 KiB by default.
const DEFAULT_SEND_SIZE: usize = 8 * 1024;

/// How many datagrams may wait for a session that is busy; further ones are dropped.
const QUEUE_CAPACITY: usize = 64;

/// Default time limit for one asynchronous route resolution.
const DEFAULT_ROUTE_RESOLVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Default number of datagrams that may resolve routes concurrently.
const DEFAULT_ROUTE_RESOLVE_CONCURRENCY: usize = 64;

/// Maximum datagrams buffered for one source address while its current lookup is in flight.
const MAX_SOURCE_RESOLVE_QUEUE: usize = 256;

/// Maximum datagrams buffered across all active sources waiting for their turn to resolve.
const MAX_QUEUED_RESOLUTIONS: usize = DEFAULT_ROUTE_RESOLVE_CONCURRENCY * QUEUE_CAPACITY;

/// Binds a UDP listener when the server starts. For custom session keys or queue settings,
/// pass a closure to [`ServerBuilder::listener_factory`] instead.
#[derive(Debug, Clone)]
pub struct UdpListenerFactory {
    address: String,
}

impl UdpListenerFactory {
    /// A socket address or host and port, resolved at startup.
    pub fn new(address: impl ToString) -> Self {
        Self {
            address: address.to_string(),
        }
    }
}

impl ListenerFactory for UdpListenerFactory {
    type Listener = UdpListener;

    fn bind(&self) -> io::Result<UdpListener> {
        UdpListener::from_std(std::net::UdpSocket::bind(&self.address)?)
    }
}

/// Adds UDP listeners to a server.
pub trait UdpServerBuilderExt {
    /// Binds a UDP socket at server startup, with one session per peer address.
    fn listen_udp(self, address: impl ToString) -> Self;
}

impl<P: Send + 'static, S: SessionState> UdpServerBuilderExt for ServerBuilder<P, S> {
    fn listen_udp(self, address: impl ToString) -> Self {
        self.listener_factory(UdpListenerFactory::new(address))
    }
}

/// A UDP socket that serves datagrams as sessions; see the [crate] documentation. Add it
/// to a server with [`ServerBuilder::listener`](supersocket_server::ServerBuilder::listener).
///
/// Once the server accepts from it, a task of its own receives the datagrams and delivers them
/// to their sessions, so that the sessions go on while the server waits for a connection slot
/// for a new one. A new session that finds the server busy loses its first datagram, as a
/// network would lose it. After [`stop_accepting`](supersocket_server::Server::stop_accepting),
/// the socket stays open for existing sessions until the last one ends.
pub struct UdpListener<K: SessionKey = ByAddress> {
    socket: Arc<UdpSocket>,
    local_addr: SocketAddr,
    /// Taken by the receive task when it starts.
    keying: Option<K>,
    expose_key: Option<fn(ConnectionInfo, &K::Key) -> ConnectionInfo>,
    route_resolver: Option<Arc<dyn DynRouteResolver<K::Key>>>,
    route_resolve_timeout: Duration,
    route_resolve_concurrency: usize,
    /// Custom keys and route resolvers can associate more than one address with a session.
    moving_peers: bool,
    sessions: Arc<Sessions<K::Key>>,
    max_datagram_size: usize,
    queue_capacity: usize,
    send_size: usize,
    preserve_datagram_boundaries: bool,
    /// The sessions the receive task opened, once it runs.
    opened: Option<mpsc::Receiver<Opened<K::Key>>>,
    receiving: Option<Arc<ReceiveTask>>,
}

type Opened<Key> = (Box<UdpStream<Key>>, ConnectionInfo);

/// Owned only by the listener and accepted streams. Queued streams must never keep their
/// own receive task alive when the listener goes away.
struct ReceiveTask {
    shutdown: watch::Sender<bool>,
    handle: tokio::task::JoinHandle<()>,
}

impl ReceiveTask {
    fn stop(&self) {
        let _ = self.shutdown.send(true);
        self.handle.abort();
    }
}

impl Drop for ReceiveTask {
    fn drop(&mut self) {
        self.stop();
    }
}

/// How many new sessions may wait for the server to accept them.
const OPENED_CAPACITY: usize = 64;

/// The sessions by key, shared with their streams so that a stream can remove its own session.
struct Sessions<K> {
    map: Mutex<HashMap<K, Entry>>,
}

impl<K> Sessions<K> {
    /// Drop the senders outside the lock. Live streams drain their queues and then see EOF.
    fn close_all(&self) {
        let mut sessions = self.map.lock().unwrap_or_else(|error| error.into_inner());
        let entries = std::mem::take(&mut *sessions);
        drop(sessions);
        drop(entries);
    }
}

#[derive(Debug)]
enum Datagram<'a> {
    Slice(&'a [u8]),
    Owned(Bytes),
}

impl Datagram<'_> {
    fn into_bytes(self) -> Bytes {
        match self {
            Self::Slice(slice) => Bytes::copy_from_slice(slice),
            Self::Owned(bytes) => bytes,
        }
    }
}

struct Entry {
    incoming: mpsc::Sender<Bytes>,
    /// Shared with the stream only when a peer can change its address.
    remote: Option<Arc<Mutex<SocketAddr>>>,
    /// Original arrival order of the newest routed datagram that set `remote`.
    latest_arrival: u64,
    generation: u64,
}

impl Entry {
    fn try_send<'a>(
        &mut self,
        remote: SocketAddr,
        arrival: u64,
        datagram: Datagram<'a>,
    ) -> Result<(), (TrySendError<()>, Datagram<'a>)> {
        // Even when the queue is full, replies follow the peer with the newest arrival.
        if let Some(reply_to) = &self.remote {
            if arrival >= self.latest_arrival {
                self.latest_arrival = arrival;
                *reply_to.lock().unwrap() = remote;
            }
        }

        // Copy only datagrams that have a slot in the session's queue.
        let slot = match self.incoming.try_reserve() {
            Ok(slot) => slot,
            Err(error) => return Err((error, datagram)),
        };
        slot.send(datagram.into_bytes());
        Ok(())
    }
}

impl UdpListener {
    /// Binds a UDP socket at `address`. Must be called from within a Tokio runtime.
    pub fn bind(address: SocketAddr) -> io::Result<Self> {
        Self::from_std(std::net::UdpSocket::bind(address)?)
    }

    fn from_std(socket: std::net::UdpSocket) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        Self::from_socket(UdpSocket::from_std(socket)?)
    }

    /// Serves the datagrams of `socket`, which is already bound.
    pub fn from_socket(socket: UdpSocket) -> io::Result<Self> {
        let local_addr = socket.local_addr()?;
        Ok(Self {
            socket: Arc::new(socket),
            local_addr,
            keying: Some(ByAddress),
            expose_key: None,
            route_resolver: None,
            route_resolve_timeout: DEFAULT_ROUTE_RESOLVE_TIMEOUT,
            route_resolve_concurrency: DEFAULT_ROUTE_RESOLVE_CONCURRENCY,
            moving_peers: false,
            sessions: Arc::new(Sessions {
                map: Mutex::new(HashMap::new()),
            }),
            max_datagram_size: MAX_DATAGRAM_SIZE,
            queue_capacity: QUEUE_CAPACITY,
            send_size: DEFAULT_SEND_SIZE,
            preserve_datagram_boundaries: false,
            opened: None,
            receiving: None,
        })
    }
}

impl<K: SessionKey> UdpListener<K> {
    /// Decides which session a datagram belongs to with `keying` instead of the peer's address.
    /// Resets key-typed options ([`expose_key`](Self::expose_key) and
    /// [`route_resolver`](Self::route_resolver)) while preserving datagram, queue, timeout and
    /// boundary settings. Previously accepted streams can finish reading their queued datagrams.
    pub fn keyed_by<N: SessionKey>(self, keying: N) -> UdpListener<N> {
        // Unlike stopping acceptance, changing keys reuses the socket for a new receiver.
        // A live stream must not keep the old receiver competing for its datagrams.
        if let Some(receiving) = self.receiving {
            receiving.stop();
            drop(self.opened);
            self.sessions.close_all();
        }

        UdpListener {
            socket: self.socket,
            local_addr: self.local_addr,
            keying: Some(keying),
            expose_key: None,
            route_resolver: None,
            route_resolve_timeout: self.route_resolve_timeout,
            route_resolve_concurrency: self.route_resolve_concurrency,
            moving_peers: true,
            sessions: Arc::new(Sessions {
                map: Mutex::new(HashMap::new()),
            }),
            max_datagram_size: self.max_datagram_size,
            queue_capacity: self.queue_capacity,
            send_size: self.send_size,
            preserve_datagram_boundaries: self.preserve_datagram_boundaries,
            opened: None,
            receiving: None,
        }
    }

    /// Exposes a copy of the session routing key through [`ConnectionInfo::transport_key`].
    /// Call this after [`keyed_by`](Self::keyed_by), which resets this option. When a
    /// [`route_resolver`](Self::route_resolver) redirects a datagram, the resolved canonical key
    /// is exposed. A routing key may be supplied by a peer; authenticate it before binding an
    /// application identity.
    pub fn expose_key(mut self) -> Self
    where
        K::Key: Sync,
    {
        self.expose_key = Some(|info, key| info.with_transport_key(key.clone()));
        self
    }

    /// Resolves canonical session keys asynchronously with `resolver` before internal routing.
    /// Call this after [`keyed_by`](Self::keyed_by), which resets any resolver typed for the
    /// previous key. Without a resolver, routing uses the synchronous zero-allocation fast path.
    pub fn route_resolver(mut self, resolver: impl RouteResolver<K::Key>) -> Self {
        self.route_resolver = Some(Arc::new(resolver));
        self
    }

    /// How long [`RouteResolver::resolve`] may take for one datagram before it is cancelled and
    /// the datagram is dropped. Default: 5 seconds.
    pub fn route_resolve_timeout(mut self, timeout: Duration) -> Self {
        self.route_resolve_timeout = timeout;
        self
    }

    /// How many distinct remote endpoints may run [`RouteResolver::resolve`] concurrently before
    /// receiving pauses until an in-flight lookup finishes. Clamped to the range from 1 to
    /// [Tokio's semaphore limit](tokio::sync::Semaphore::MAX_PERMITS). Default: 64.
    ///
    /// Each source [`SocketAddr`] runs at most one lookup at a time so datagrams from one peer
    /// preserve receive order and stream framing. Later datagrams from a busy source wait in a
    /// bounded reused FIFO queue (up to [`queue_capacity`](Self::queue_capacity), capped at 256
    /// per source and 4096 total) and further bursts from that source are dropped without
    /// occupying other peers' lookup slots. Lookups from distinct endpoints may finish out of
    /// order; use a limit of `1` for total receive order across all endpoints.
    pub fn route_resolve_concurrency(mut self, limit: usize) -> Self {
        self.route_resolve_concurrency = limit.clamp(1, tokio::sync::Semaphore::MAX_PERMITS);
        self
    }

    /// The largest datagram to receive; longer ones are cut off. Clamped to the range from
    /// 1 byte to 64 KiB. Default: 64 KiB.
    pub fn max_datagram_size(mut self, size: usize) -> Self {
        self.max_datagram_size = size.clamp(1, MAX_DATAGRAM_SIZE);
        self
    }

    /// How many datagrams may wait for a session whose packages are still being handled; further
    /// ones are dropped, as a network would drop them. Clamped to the range from 1 to
    /// [Tokio's channel limit](tokio::sync::Semaphore::MAX_PERMITS). Default: 64.
    pub fn queue_capacity(mut self, datagrams: usize) -> Self {
        self.queue_capacity = datagrams.clamp(1, tokio::sync::Semaphore::MAX_PERMITS);
        self
    }

    /// The largest datagram to send. By default, a batch of queued data larger than this is sent
    /// as several datagrams; with [`preserve_datagram_boundaries`](Self::preserve_datagram_boundaries),
    /// writes larger than this fail with [`io::ErrorKind::InvalidInput`] instead. Default: 8 KiB,
    /// which every platform sends without special settings. Ethernet carries about 1472 bytes
    /// without IP fragmentation, and 65507 is the most IPv4 allows.
    pub fn max_send_size(mut self, size: usize) -> Self {
        self.send_size = size.max(1);
        self
    }

    /// Sends each non-empty write on a session as a single UDP datagram instead of coalescing
    /// queued writes, and rejects writes larger than [`max_send_size`](Self::max_send_size) with
    /// [`io::ErrorKind::InvalidInput`]. Default: `false`.
    pub fn preserve_datagram_boundaries(mut self, preserve: bool) -> Self {
        self.preserve_datagram_boundaries = preserve;
        self
    }

    /// The address the socket is bound to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Number of sessions with a datagram queue.
    pub fn session_count(&self) -> usize {
        self.sessions.map.lock().unwrap().len()
    }

    /// Starts the task that receives the datagrams, the first time the server accepts.
    fn start_receiving(&mut self) -> &mut mpsc::Receiver<Opened<K::Key>> {
        if self.opened.is_none() {
            let (shutdown, receiver) = watch::channel(false);
            let receiving = self
                .take_receiver_inner(Some(receiver))
                .run(UdpSocket::recv_from);
            self.receiving = Some(Arc::new(ReceiveTask {
                shutdown,
                handle: tokio::spawn(receiving),
            }));
        }

        self.opened.as_mut().expect("just started")
    }

    #[cfg(test)]
    fn take_receiver(&mut self) -> Receiving<K> {
        self.take_receiver_inner(None)
    }

    fn take_receiver_inner(&mut self, shutdown: Option<watch::Receiver<bool>>) -> Receiving<K> {
        let (opened, receiver) = mpsc::channel(OPENED_CAPACITY);
        self.opened = Some(receiver);

        // Winsock reports WSAEMSGSIZE instead of returning a truncated datagram.
        // Keep the sender address by receiving the whole packet, then limit it below.
        let buffer_size = if cfg!(windows) {
            self.max_datagram_size.max(MAX_DATAGRAM_SIZE)
        } else {
            self.max_datagram_size
        };
        let resolver = self.route_resolver.take();
        let moving_peers = self.moving_peers || resolver.is_some();

        Receiving {
            keying: self.keying.take().expect("the receive task starts once"),
            resolver,
            resolve_timeout: self.route_resolve_timeout,
            resolve_concurrency: self.route_resolve_concurrency,
            shutdown,
            buf: vec![0; buffer_size],
            max_datagram_size: self.max_datagram_size,
            router: Router {
                socket: self.socket.clone(),
                local_addr: self.local_addr,
                moving_peers,
                sessions: self.sessions.clone(),
                queue_capacity: self.queue_capacity,
                send_size: self.send_size,
                next_generation: 0,
                opened,
            },
        }
    }
}

impl<K: SessionKey> Listener for UdpListener<K> {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other(format!("udp://{}", self.local_addr))
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        // Receiving from a channel is cancel safe; `None` means the receive task ended.
        let Some((mut stream, connection)) = self.start_receiving().recv().await else {
            return Ok(None);
        };

        let connection = if self.preserve_datagram_boundaries {
            connection.with_datagram_limit(stream.send_size)
        } else {
            connection
        };
        let connection = match self.expose_key {
            Some(expose) => catch_panic_sync(|| expose(connection, &stream.key))
                .map_err(|_| io::Error::other("copying the UDP session key panicked"))?,
            None => connection,
        };
        stream.receiving = self.receiving.clone();
        Ok(Some((stream, connection)))
    }
}

impl<K: SessionKey> fmt::Debug for UdpListener<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdpListener")
            .field("local_addr", &self.local_addr)
            .field("sessions", &self.session_count())
            .field(
                "preserve_datagram_boundaries",
                &self.preserve_datagram_boundaries,
            )
            .finish_non_exhaustive()
    }
}

/// The task that receives every datagram: it delivers them to their sessions and opens sessions
/// for new peers.
struct Receiving<K: SessionKey> {
    keying: K,
    resolver: Option<Arc<dyn DynRouteResolver<K::Key>>>,
    resolve_timeout: Duration,
    resolve_concurrency: usize,
    shutdown: Option<watch::Receiver<bool>>,
    buf: Vec<u8>,
    max_datagram_size: usize,
    router: Router<K::Key>,
}

struct Router<Key: Eq + Hash + Clone + Send + 'static> {
    socket: Arc<UdpSocket>,
    local_addr: SocketAddr,
    moving_peers: bool,
    sessions: Arc<Sessions<Key>>,
    queue_capacity: usize,
    send_size: usize,
    /// Tells sessions with the same key apart, so that a session that ends removes only its own
    /// entry.
    next_generation: u64,
    opened: mpsc::Sender<Opened<Key>>,
}

impl<K: SessionKey> Drop for Receiving<K> {
    fn drop(&mut self) {
        // Streams share the session map and can outlive the sole producer of datagrams.
        self.router.sessions.close_all();
    }
}

#[cfg(windows)]
const WSAEMSGSIZE: i32 = 10040;

// A UDP receive can report a failure of an earlier send to a single peer. It does
// not mean the shared socket or any of the other sessions have failed.
fn retryable_receive_error(error: &io::Error) -> bool {
    // If Winsock still drops a datagram, no sender address is available to route it.
    #[cfg(windows)]
    if error.raw_os_error() == Some(WSAEMSGSIZE) {
        return true;
    }

    matches!(
        error.kind(),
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

fn checked_deadline(now: Instant, duration: Duration) -> Option<Instant> {
    let deadline = now.checked_add(duration)?;
    deadline.checked_add(Duration::from_nanos(999_999))?;
    Some(deadline)
}

async fn wait_shutdown(shutdown: &mut Option<watch::Receiver<bool>>) {
    match shutdown {
        Some(receiver) => {
            let _ = receiver.wait_for(|&stopped| stopped).await;
        }
        None => std::future::pending().await,
    }
}

struct QueuedResolution<Key> {
    arrival: u64,
    key: Key,
    payload: Bytes,
}

enum EnqueueAction<Key> {
    Start(QueuedResolution<Key>),
    Queued,
}

struct PendingResolutions<Key> {
    sources: HashMap<SocketAddr, VecDeque<QueuedResolution<Key>>>,
    free_queues: Vec<VecDeque<QueuedResolution<Key>>>,
    per_source_limit: usize,
    total_limit: usize,
    free_pool_limit: usize,
    queued_total: usize,
}

impl<Key> PendingResolutions<Key> {
    fn new(queue_capacity: usize, concurrency: usize) -> Self {
        let per_source_limit = queue_capacity.min(MAX_SOURCE_RESOLVE_QUEUE);
        let free_pool_limit = concurrency.min(DEFAULT_ROUTE_RESOLVE_CONCURRENCY);
        let total_limit = per_source_limit
            .saturating_mul(free_pool_limit)
            .clamp(per_source_limit, MAX_QUEUED_RESOLUTIONS);

        Self {
            sources: HashMap::new(),
            free_queues: Vec::new(),
            per_source_limit,
            total_limit,
            free_pool_limit,
            queued_total: 0,
        }
    }

    fn active_sources(&self) -> usize {
        self.sources.len()
    }

    fn has_room_for(&self, remote: SocketAddr) -> bool {
        let Some(queue) = self.sources.get(&remote) else {
            return true;
        };

        queue.len() < self.per_source_limit && self.queued_total < self.total_limit
    }

    fn enqueue(&mut self, remote: SocketAddr, item: QueuedResolution<Key>) -> EnqueueAction<Key> {
        if let Some(queue) = self.sources.get_mut(&remote) {
            queue.push_back(item);
            self.queued_total += 1;
            return EnqueueAction::Queued;
        }

        let queue = self.free_queues.pop().unwrap_or_default();
        self.sources.insert(remote, queue);
        EnqueueAction::Start(item)
    }

    fn finish_and_next(&mut self, remote: SocketAddr) -> Option<QueuedResolution<Key>> {
        let queue = self
            .sources
            .get_mut(&remote)
            .expect("completed route resolution belongs to an active source");
        if let Some(next) = queue.pop_front() {
            self.queued_total -= 1;
            return Some(next);
        }

        let mut queue = self.sources.remove(&remote).expect("checked active source");
        if queue.capacity() > 0 && self.free_queues.len() < self.free_pool_limit {
            queue.clear();
            if queue.capacity() > MAX_SOURCE_RESOLVE_QUEUE {
                queue.shrink_to(MAX_SOURCE_RESOLVE_QUEUE);
            }
            self.free_queues.push(queue);
        }
        if self.sources.is_empty()
            && self.sources.capacity() > DEFAULT_ROUTE_RESOLVE_CONCURRENCY * 4
        {
            self.sources.shrink_to(DEFAULT_ROUTE_RESOLVE_CONCURRENCY);
        }

        None
    }
}

type ResolutionOutcome<Key> = (SocketAddr, Option<QueuedResolution<Key>>);

async fn resolve_datagram<Key: Send + 'static>(
    resolver: Arc<dyn DynRouteResolver<Key>>,
    remote: SocketAddr,
    item: QueuedResolution<Key>,
    limit: Duration,
    mut shutdown: Option<watch::Receiver<bool>>,
) -> ResolutionOutcome<Key> {
    let QueuedResolution {
        arrival,
        key,
        payload,
    } = item;
    let datagram = payload.clone();
    let work = async move {
        let started = Instant::now();
        let mut future = pin!(resolver.resolve(remote, key, datagram));
        let first = poll_fn(|cx| Poll::Ready(future.as_mut().poll(cx))).await;
        if let Poll::Ready(resolved) = first {
            return Ok(resolved);
        }

        let Some(deadline) = checked_deadline(started, limit) else {
            return Ok(future.await);
        };
        if Instant::now() >= deadline {
            return Err(());
        }

        tokio::time::timeout_at(deadline, future)
            .await
            .map_err(|_| ())
    };

    let outcome = catch_panic(async move {
        tokio::select! {
            biased;
            () = wait_shutdown(&mut shutdown) => None,
            outcome = work => Some(outcome),
        }
    })
    .await;

    match outcome {
        Ok(None) => (remote, None),
        Ok(Some(Ok(Some(canonical)))) => (
            remote,
            Some(QueuedResolution {
                arrival,
                key: canonical,
                payload,
            }),
        ),
        Ok(Some(Ok(None))) => {
            tracing::debug!(%remote, "UDP route resolver dismissed datagram");
            (remote, None)
        }
        Ok(Some(Err(()))) => {
            tracing::debug!(
                %remote,
                timeout = ?limit,
                "UDP route resolution timed out, dropping datagram"
            );
            (remote, None)
        }
        Err(panic) => {
            tracing::error!(%remote, %panic, "UDP route resolver panicked, dropping datagram");
            (remote, None)
        }
    }
}

fn spawn_resolution<Key: Send + 'static>(
    resolutions: &mut JoinSet<ResolutionOutcome<Key>>,
    resolver: &Arc<dyn DynRouteResolver<Key>>,
    remote: SocketAddr,
    item: QueuedResolution<Key>,
    timeout: Duration,
    shutdown: &Option<watch::Receiver<bool>>,
) {
    let resolver = resolver.clone();
    let shutdown = shutdown.clone();
    resolutions
        .spawn(async move { resolve_datagram(resolver, remote, item, timeout, shutdown).await });
}

impl<K: SessionKey> Receiving<K> {
    async fn run(
        self,
        recv_from: impl AsyncFnMut(&UdpSocket, &mut [u8]) -> io::Result<(usize, SocketAddr)>,
    ) {
        if self.resolver.is_none() {
            self.run_sync(recv_from).await;
            return;
        }

        self.run_async(recv_from).await;
    }

    /// Default synchronous fast path with no per-packet task, timer or buffer allocation.
    async fn run_sync(
        mut self,
        mut recv_from: impl AsyncFnMut(&UdpSocket, &mut [u8]) -> io::Result<(usize, SocketAddr)>,
    ) {
        let mut retry_ms = 0;
        let mut next_arrival = 0u64;
        loop {
            let (length, remote) = match recv_from(&self.router.socket, &mut self.buf).await {
                Ok(received) => received,
                Err(error) if retryable_receive_error(&error) => {
                    // Retry a single error immediately. A persistent failure must not
                    // spin or log on every attempt, even when the socket stays ready.
                    if retry_ms == 0 {
                        tracing::debug!(
                            local = %self.router.local_addr,
                            %error,
                            "retrying UDP receive"
                        );
                        retry_ms = 1;
                    } else {
                        tokio::time::sleep(Duration::from_millis(retry_ms)).await;
                        retry_ms = (retry_ms * 2).min(100);
                    }

                    continue;
                }
                Err(error) => {
                    tracing::error!(
                        local = %self.router.local_addr,
                        %error,
                        "receiving datagrams failed"
                    );
                    return;
                }
            };
            retry_ms = 0;

            // An empty datagram carries nothing and opens nothing.
            if length == 0 {
                continue;
            }

            let limit = length.min(self.max_datagram_size);
            let Some(key) = self.extract_key(remote, limit) else {
                if self.is_retired() {
                    return;
                }
                continue;
            };

            let arrival = next_arrival;
            next_arrival += 1;
            if self
                .router
                .route(remote, arrival, key, Datagram::Slice(&self.buf[..limit]))
                .is_break()
            {
                return;
            }
        }
    }

    async fn run_async(
        mut self,
        mut recv_from: impl AsyncFnMut(&UdpSocket, &mut [u8]) -> io::Result<(usize, SocketAddr)>,
    ) {
        let resolver = self.resolver.take().expect("checked by caller");
        let mut resolutions = JoinSet::<ResolutionOutcome<K::Key>>::new();
        let mut pending =
            PendingResolutions::new(self.router.queue_capacity, self.resolve_concurrency);
        let mut next_arrival = 0u64;
        let mut retry_ms = 0;
        let mut retry_at: Option<Instant> = None;

        loop {
            if self.shutdown_requested() {
                return;
            }
            debug_assert_eq!(pending.active_sources(), resolutions.len());

            tokio::select! {
                biased;

                () = wait_shutdown(&mut self.shutdown) => return,

                Some(joined) = resolutions.join_next(), if !resolutions.is_empty() => {
                    match joined {
                        Ok((remote, resolved)) => {
                            if let Some(resolved) = resolved {
                                if self
                                    .router
                                    .route(
                                        remote,
                                        resolved.arrival,
                                        resolved.key,
                                        Datagram::Owned(resolved.payload),
                                    )
                                    .is_break()
                                {
                                    return;
                                }
                            }

                            if let Some(next) = pending.finish_and_next(remote) {
                                if self.is_retired() {
                                    return;
                                }

                                spawn_resolution(
                                    &mut resolutions,
                                    &resolver,
                                    remote,
                                    next,
                                    self.resolve_timeout,
                                    &self.shutdown,
                                );
                            } else if self.is_retired() {
                                return;
                            }
                        }
                        Err(error) if error.is_cancelled() => {}
                        Err(error) => {
                            tracing::error!(
                                local = %self.router.local_addr,
                                %error,
                                "UDP route resolution task failed"
                            );
                        }
                    }
                }

                () = async {
                    match retry_at {
                        Some(until) => tokio::time::sleep_until(until).await,
                        None => std::future::pending().await,
                    }
                } => {
                    retry_at = None;
                }

                received = recv_from(&self.router.socket, &mut self.buf),
                    if retry_at.is_none() && resolutions.len() < self.resolve_concurrency =>
                {
                    let (length, remote) = match received {
                        Ok(received) => received,
                        Err(error) if retryable_receive_error(&error) => {
                            if retry_ms == 0 {
                                tracing::debug!(
                                    local = %self.router.local_addr,
                                    %error,
                                    "retrying UDP receive"
                                );
                                retry_ms = 1;
                            } else {
                                retry_at = checked_deadline(
                                    Instant::now(),
                                    Duration::from_millis(retry_ms),
                                );
                                retry_ms = (retry_ms * 2).min(100);
                            }

                            continue;
                        }
                        Err(error) => {
                            tracing::error!(
                                local = %self.router.local_addr,
                                %error,
                                "receiving datagrams failed"
                            );
                            return;
                        }
                    };
                    retry_ms = 0;

                    if length == 0 {
                        continue;
                    }

                    if !pending.has_room_for(remote) {
                        tracing::debug!(
                            %remote,
                            "dropping a datagram, the peer's route resolution queue is full"
                        );
                        continue;
                    }

                    let limit = length.min(self.max_datagram_size);
                    let Some(key) = self.extract_key(remote, limit) else {
                        if self.is_retired() {
                            return;
                        }
                        continue;
                    };
                    if self.is_retired() {
                        return;
                    }

                    let arrival = next_arrival;
                    next_arrival += 1;
                    let item = QueuedResolution {
                        arrival,
                        key,
                        payload: Bytes::copy_from_slice(&self.buf[..limit]),
                    };
                    if let EnqueueAction::Start(item) = pending.enqueue(remote, item) {
                        spawn_resolution(
                            &mut resolutions,
                            &resolver,
                            remote,
                            item,
                            self.resolve_timeout,
                            &self.shutdown,
                        );
                    }
                }
            }
        }
    }

    fn shutdown_requested(&self) -> bool {
        self.shutdown
            .as_ref()
            .is_some_and(|receiver| *receiver.borrow())
    }

    fn is_retired(&self) -> bool {
        self.shutdown_requested() || self.router.is_retired()
    }

    fn extract_key(&self, remote: SocketAddr, limit: usize) -> Option<K::Key> {
        let datagram = &self.buf[..limit];
        match catch_panic_sync(|| self.keying.key(remote, datagram)) {
            Ok(key) => Some(key),
            Err(_) => {
                tracing::error!(%remote, "session key callback panicked, dropping datagram");
                None
            }
        }
    }
}

impl<Key: Eq + Hash + Clone + Send + 'static> Router<Key> {
    fn is_retired(&self) -> bool {
        self.opened.is_closed() && self.sessions.map.lock().unwrap().is_empty()
    }

    fn route(
        &mut self,
        remote: SocketAddr,
        arrival: u64,
        key: Key,
        mut datagram: Datagram<'_>,
    ) -> ControlFlow<()> {
        // Keep the lock outside the unwind boundary: a custom key can panic in Hash,
        // Eq or Clone without poisoning the other sessions' routes.
        let mut sessions = self.sessions.map.lock().unwrap();
        let Ok(entry) = catch_panic_sync(|| sessions.get_mut(&key)) else {
            drop(sessions);
            tracing::error!(%remote, "UDP session key lookup panicked, dropping datagram");
            return ControlFlow::Continue(());
        };
        if let Some(entry) = entry {
            match entry.try_send(remote, arrival, datagram) {
                Ok(()) => return ControlFlow::Continue(()),
                Err((TrySendError::Full(()), _)) => {
                    drop(sessions);
                    tracing::debug!(%remote, "dropping a datagram, the session is busy");
                    return ControlFlow::Continue(());
                }

                // The session ended but is not removed yet; it is replaced.
                Err((TrySendError::Closed(()), returned)) => {
                    datagram = returned;
                }
            }
        }

        // A busy server needs neither a new session nor its datagram queue.
        let slot = match self.opened.try_reserve() {
            Ok(slot) => slot,
            Err(TrySendError::Full(())) => {
                drop(sessions);
                tracing::debug!(%remote, "dropping a datagram, the server is not accepting");
                return ControlFlow::Continue(());
            }

            // A cancelled task may still be inside the key callback. After rekeying it
            // must exit before reading another ready datagram from the shared socket.
            Err(TrySendError::Closed(())) if sessions.is_empty() => return ControlFlow::Break(()),

            // The listener stopped accepting. Unknown peers cannot interrupt live sessions.
            Err(TrySendError::Closed(())) => return ControlFlow::Continue(()),
        };
        let (sender, receiver) = mpsc::channel(self.queue_capacity);

        // The first datagram of a session always fits: its queue is new.
        let _ = sender.try_send(datagram.into_bytes());
        let generation = self.next_generation;
        self.next_generation += 1;
        let reply_to = self.moving_peers.then(|| Arc::new(Mutex::new(remote)));
        let entry = Entry {
            incoming: sender,
            remote: reply_to.clone(),
            latest_arrival: arrival,
            generation,
        };
        let inserted = catch_panic_sync(|| sessions.insert(key.clone(), entry));
        drop(sessions);
        if inserted.is_err() {
            tracing::error!(%remote, "UDP session key insertion panicked, dropping datagram");
            return ControlFlow::Continue(());
        }

        let stream = UdpStream {
            incoming: receiver,
            current: Bytes::new(),
            socket: self.socket.clone(),
            receiving: None,
            remote: reply_to.map_or(ReplyTo::Fixed(remote), ReplyTo::Latest),
            writable: None,
            send_size: self.send_size,
            sessions: self.sessions.clone(),
            key,
            generation,
        };
        let connection = ConnectionInfo::new(remote, self.local_addr);
        slot.send((Box::new(stream), connection));
        ControlFlow::Continue(())
    }
}

/// Address-keyed sessions always reply to the same peer and never need an address lock.
enum ReplyTo {
    Fixed(SocketAddr),
    Latest(Arc<Mutex<SocketAddr>>),
}

type Writable = Pin<Box<dyn Future<Output = io::Result<()>> + Send>>;

/// The virtual connection of one session: reads the datagrams queued for it, writes datagrams to
/// its peer.
struct UdpStream<Key: Eq + Hash> {
    incoming: mpsc::Receiver<Bytes>,
    /// The rest of the datagram being read.
    current: Bytes,
    socket: Arc<UdpSocket>,
    /// Set on acceptance, so draining can outlive the listener.
    receiving: Option<Arc<ReceiveTask>>,
    remote: ReplyTo,
    /// Only a blocked writer needs its own readiness subscription on the shared socket.
    writable: Option<Writable>,
    send_size: usize,
    sessions: Arc<Sessions<Key>>,
    key: Key,
    generation: u64,
}

// Nothing in the stream is pinned: the key is plain data, whatever its type.
impl<Key: Eq + Hash> Unpin for UdpStream<Key> {}

impl<Key: Eq + Hash> AsyncRead for UdpStream<Key> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        // An empty datagram carries nothing, and an empty read would mean the end of the stream.
        while this.current.is_empty() {
            match ready!(this.incoming.poll_recv(cx)) {
                Some(datagram) => this.current = datagram,
                // The listener replaced the session: the stream has ended.
                None => return Poll::Ready(Ok(())),
            }
        }
        // One read never spans two datagrams, so a filter without framing sees their bounds.
        let length = this.current.len().min(buf.remaining());
        buf.put_slice(&this.current[..length]);
        if length == this.current.len() {
            // An idle peer must not pin the allocation of its last datagram.
            this.current = Bytes::new();
        } else {
            this.current.advance(length);
        }

        Poll::Ready(Ok(()))
    }
}

impl<Key: Eq + Hash> AsyncWrite for UdpStream<Key> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let this = self.get_mut();

        // A batch larger than a datagram should carry goes out as several datagrams.
        let chunk = &buf[..buf.len().min(this.send_size)];
        loop {
            if let Some(waiting) = &mut this.writable {
                let result = ready!(waiting.as_mut().poll(cx));
                this.writable = None;
                result?;
            }

            let budget = ready!(tokio::task::coop::poll_proceed(cx));
            let remote = match &this.remote {
                ReplyTo::Fixed(remote) => *remote,
                ReplyTo::Latest(remote) => *remote.lock().unwrap(),
            };
            match this.socket.try_send_to(chunk, remote) {
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    // poll_send_to only remembers the most recent writer's waker. Each
                    // session waits independently and retries with the latest peer address.
                    let socket = this.socket.clone();
                    this.writable = Some(Box::pin(async move { socket.writable().await }));
                }
                result => {
                    budget.made_progress();
                    return Poll::Ready(result);
                }
            }
        }
    }

    fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

impl<Key: Eq + Hash> Drop for UdpStream<Key> {
    /// The session is over: later datagrams from the peer open a new one.
    fn drop(&mut self) {
        let mut sessions = self.sessions.map.lock().unwrap();
        let removed = catch_panic_sync(|| {
            if sessions
                .get(&self.key)
                .is_some_and(|entry| entry.generation == self.generation)
            {
                sessions.remove(&self.key);
            }
        });
        if removed.is_err() {
            // Generations are unique within this receiver. Retain needs no Hash or Eq.
            sessions.retain(|_, entry| entry.generation != self.generation);
            drop(sessions);
            tracing::error!("removing the UDP session key panicked");
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        time::timeout,
    };

    use super::*;

    #[test]
    fn a_full_queue_keeps_its_data_but_tracks_the_latest_sender() {
        let first = SocketAddr::from(([127, 0, 0, 1], 9001));
        let second = SocketAddr::from(([127, 0, 0, 1], 9002));
        let stale = SocketAddr::from(([127, 0, 0, 1], 9000));
        let remote = Arc::new(Mutex::new(first));
        let (incoming, mut receiver) = mpsc::channel(1);
        let mut entry = Entry {
            incoming,
            remote: Some(remote.clone()),
            latest_arrival: 0,
            generation: 0,
        };

        entry.try_send(first, 1, Datagram::Slice(b"first")).unwrap();
        let dropped = entry
            .try_send(second, 2, Datagram::Slice(b"second"))
            .map_err(|(error, _)| error);

        assert_eq!(dropped, Err(TrySendError::Full(())));
        assert_eq!(*remote.lock().unwrap(), second);
        assert_eq!(&receiver.try_recv().unwrap()[..], b"first");

        // An older lookup completing late delivers its payload without reverting the reply target.
        entry.try_send(stale, 0, Datagram::Slice(b"stale")).unwrap();
        assert_eq!(*remote.lock().unwrap(), second);
        assert_eq!(&receiver.try_recv().unwrap()[..], b"stale");

        drop(receiver);
        assert_eq!(
            entry
                .try_send(first, 3, Datagram::Slice(b"new"))
                .map_err(|(error, _)| error),
            Err(TrySendError::Closed(()))
        );
    }

    #[test]
    fn pending_resolutions_reuses_bounded_fifos_and_evicts_finished_sources() {
        let peer_a = SocketAddr::from(([127, 0, 0, 1], 9101));
        let peer_b = SocketAddr::from(([127, 0, 0, 1], 9102));
        let mut pending = PendingResolutions::<u8>::new(2, 2);

        let item = |arrival, key| QueuedResolution {
            arrival,
            key,
            payload: Bytes::from_static(b"x"),
        };

        assert!(matches!(
            pending.enqueue(peer_a, item(0, b'0')),
            EnqueueAction::Start(_)
        ));
        assert!(pending.has_room_for(peer_a));
        assert!(matches!(
            pending.enqueue(peer_a, item(1, b'1')),
            EnqueueAction::Queued
        ));
        assert!(matches!(
            pending.enqueue(peer_a, item(2, b'2')),
            EnqueueAction::Queued
        ));
        assert!(!pending.has_room_for(peer_a));

        // Another source still starts immediately while `peer_a`'s FIFO is full.
        assert!(pending.has_room_for(peer_b));
        assert!(matches!(
            pending.enqueue(peer_b, item(3, b'b')),
            EnqueueAction::Start(_)
        ));
        assert_eq!(pending.active_sources(), 2);

        assert_eq!(pending.finish_and_next(peer_a).unwrap().key, b'1');
        assert_eq!(pending.finish_and_next(peer_a).unwrap().key, b'2');
        assert!(pending.finish_and_next(peer_a).is_none());
        assert_eq!(pending.free_queues.len(), 1);

        // Next bursty peer reuses the pooled FIFO buffer, and many single-packet peers stay bounded.
        assert!(pending.finish_and_next(peer_b).is_none());
        for port in 10_000..10_200u16 {
            let peer = SocketAddr::from(([127, 0, 0, 1], port));
            assert!(matches!(
                pending.enqueue(peer, item(u64::from(port), b's')),
                EnqueueAction::Start(_)
            ));
            assert!(pending.finish_and_next(peer).is_none());
        }

        assert_eq!(pending.active_sources(), 0);
        assert_eq!(pending.queued_total, 0);
        assert!(pending.free_queues.len() <= 2);
    }

    fn stream(listener: &UdpListener, incoming: mpsc::Receiver<Bytes>) -> UdpStream<SocketAddr> {
        UdpStream {
            incoming,
            current: Bytes::new(),
            socket: listener.socket.clone(),
            receiving: None,
            remote: ReplyTo::Fixed(listener.local_addr()),
            writable: None,
            send_size: DEFAULT_SEND_SIZE,
            sessions: listener.sessions.clone(),
            key: listener.local_addr(),
            generation: 0,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn changing_keys_retires_the_previous_receiver_even_with_a_live_stream() {
        check_rekey(false).await;
        check_rekey(true).await;
    }

    async fn check_rekey(panic_on_resume: bool) {
        struct PausedKey {
            entered: mpsc::UnboundedSender<()>,
            resume: std::sync::mpsc::Receiver<()>,
            panic_on_resume: bool,
        }

        impl SessionKey for PausedKey {
            type Key = SocketAddr;

            fn key(&self, peer: SocketAddr, datagram: &[u8]) -> SocketAddr {
                if datagram == b"pause" {
                    tokio::task::block_in_place(|| {
                        self.entered.send(()).unwrap();
                        self.resume.recv_timeout(Duration::from_secs(5)).unwrap();
                    });
                    assert!(!self.panic_on_resume, "retired key callback failed");
                }

                peer
            }
        }

        let (entered, mut paused) = mpsc::unbounded_channel();
        let (resume, wait) = std::sync::mpsc::channel();
        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .keyed_by(PausedKey {
                entered,
                resume: wait,
                panic_on_resume,
            });
        let address = listener.local_addr();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        peer.send_to(b"old", address).await.unwrap();
        let (mut old, _) = listener.accept().await.unwrap().unwrap();
        peer.send_to(b"pause", address).await.unwrap();
        timeout(Duration::from_secs(2), paused.recv())
            .await
            .unwrap()
            .unwrap();

        let mut listener = listener.keyed_by(ByAddress);
        peer.send_to(b"new", address).await.unwrap();
        let mut buf = [0; 3];

        // Make sure the new packet is ready before the old callback gets to return.
        timeout(Duration::from_secs(2), listener.socket.peek_from(&mut buf))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&buf, b"new");
        resume.send(()).unwrap();

        assert_eq!(
            timeout(Duration::from_secs(2), paused.recv())
                .await
                .unwrap(),
            None
        );
        let (mut new, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .expect("the old receiver consumed the new datagram")
            .unwrap()
            .unwrap();

        timeout(Duration::from_secs(2), async {
            old.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"old");
            assert_eq!(old.read(&mut buf).await.unwrap(), 0);
            new.read_exact(&mut buf).await.unwrap();
            assert_eq!(&buf, b"new");
        })
        .await
        .expect("timed out draining the old stream or reading the new datagram");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn dropping_the_last_accepted_stream_releases_the_socket_despite_queued_peers() {
        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let socket = Arc::downgrade(&listener.socket);
        let address = listener.local_addr();
        let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let queued = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        first.send_to(b"first", address).await.unwrap();
        let accepted = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        queued.send_to(b"queued", address).await.unwrap();
        timeout(Duration::from_secs(2), async {
            while listener.start_receiving().is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();

        drop(listener);
        drop(accepted);

        timeout(Duration::from_secs(2), async {
            while socket.strong_count() != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("a queued peer kept the receive task alive");
    }

    #[tokio::test]
    async fn datagram_and_queue_limits_are_bounded_before_receiving() {
        let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .max_datagram_size(0)
            .queue_capacity(0)
            .route_resolve_concurrency(0)
            .route_resolve_timeout(Duration::from_millis(123))
            .preserve_datagram_boundaries(true);
        assert_eq!(listener.max_datagram_size, 1);
        assert_eq!(listener.queue_capacity, 1);
        assert_eq!(listener.route_resolve_concurrency, 1);

        let mut listener = listener
            .max_datagram_size(usize::MAX)
            .queue_capacity(usize::MAX)
            .route_resolve_concurrency(usize::MAX)
            .route_resolver(async |_remote, key, _datagram| Some(key))
            .keyed_by(ByAddress);
        assert_eq!(listener.max_datagram_size, MAX_DATAGRAM_SIZE);
        assert_eq!(listener.queue_capacity, tokio::sync::Semaphore::MAX_PERMITS);
        assert_eq!(
            listener.route_resolve_concurrency,
            tokio::sync::Semaphore::MAX_PERMITS
        );
        assert_eq!(listener.route_resolve_timeout, Duration::from_millis(123));
        assert!(listener.preserve_datagram_boundaries);
        assert!(listener.route_resolver.is_none());

        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        peer.send_to(b"ok", listener.local_addr()).await.unwrap();
        let (mut stream, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let mut bytes = [0; 2];
        stream.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"ok");
    }

    #[tokio::test]
    async fn a_larger_socket_buffer_does_not_change_the_session_key_or_payload() {
        struct BySize;

        impl SessionKey for BySize {
            type Key = usize;

            fn key(&self, _remote: SocketAddr, datagram: &[u8]) -> usize {
                datagram.len()
            }
        }

        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .max_datagram_size(4)
            .keyed_by(BySize)
            .expose_key();
        let peer = listener.local_addr();
        let mut receiver = listener.take_receiver();
        receiver.buf.resize(8, 0);
        let mut input = [b"abcdefgh".as_slice(), b"ijkl"].into_iter();

        receiver
            .run(async |_, buf| {
                let bytes = input.next().ok_or(io::ErrorKind::InvalidInput)?;
                buf[..bytes.len()].copy_from_slice(bytes);
                Ok((bytes.len(), peer))
            })
            .await;

        let (mut stream, info) = listener.accept().await.unwrap().unwrap();
        assert_eq!(info.transport_key::<usize>(), Some(&4));
        let mut received = Vec::new();
        stream.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, b"abcdijkl");
        assert!(listener.accept().await.unwrap().is_none());
    }

    #[tokio::test]
    async fn oversized_datagrams_keep_the_listener_and_existing_streams_alive() {
        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .max_datagram_size(4);
        let addr = listener.local_addr();
        let first = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let other = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        timeout(Duration::from_secs(5), async {
            first.send_to(b"one", addr).await.unwrap();
            let (mut old, _) = listener.accept().await.unwrap().unwrap();
            first.send_to(b"abcdefgh", addr).await.unwrap();
            first.send_to(b"two", addr).await.unwrap();
            let mut bytes = [0; 10];
            old.read_exact(&mut bytes).await.unwrap();
            assert_eq!(&bytes, b"oneabcdtwo");

            other.send_to(b"new peer", addr).await.unwrap();
            let (mut new, _) = listener.accept().await.unwrap().unwrap();
            new.read_exact(&mut bytes[..4]).await.unwrap();
            assert_eq!(&bytes[..4], b"new ");
            assert_eq!(listener.session_count(), 2);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn transient_receive_errors_keep_existing_routes_and_accept_new_peers() {
        use io::ErrorKind;

        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let first = SocketAddr::from(([127, 0, 0, 1], 9001));
        let second = SocketAddr::from(([127, 0, 0, 1], 9002));
        let mut input = [
            Ok((first, b'a')),
            Err(io::Error::from(ErrorKind::Interrupted)),
            Err(ErrorKind::ConnectionReset.into()),
            Err(ErrorKind::ConnectionRefused.into()),
            #[cfg(windows)]
            Err(io::Error::from_raw_os_error(10040)),
            Ok((first, b'b')),
            Ok((second, b'c')),
            Err(ErrorKind::InvalidInput.into()),
        ]
        .into_iter();

        // Simulate asynchronous socket errors independently of OS-specific ICMP handling.
        listener
            .take_receiver()
            .run(async |_, buf| {
                let (peer, byte) = input.next().expect("retried a terminal error")?;
                buf[0] = byte;
                Ok((1, peer))
            })
            .await;

        let (mut old, _) = listener.accept().await.unwrap().unwrap();
        let mut bytes = Vec::new();
        old.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, b"ab");

        let (mut new, _) = listener.accept().await.unwrap().unwrap();
        bytes.clear();
        new.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, b"c");
        assert!(listener.accept().await.unwrap().is_none());
        assert_eq!(listener.session_count(), 0);
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_receive_errors_back_off_to_a_limit_then_reset_on_success() {
        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let peer = SocketAddr::from(([127, 0, 0, 1], 9001));
        let mut attempts = Vec::new();

        listener
            .take_receiver()
            .run(async |_, _| {
                attempts.push(tokio::time::Instant::now());
                match attempts.len() {
                    1..=10 | 12 => Err(io::ErrorKind::ConnectionReset.into()),
                    // Even an empty datagram means the socket is receiving again.
                    11 => Ok((0, peer)),
                    13 => Err(io::ErrorKind::InvalidInput.into()),
                    _ => panic!("retried a terminal error"),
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
    async fn an_exited_receive_task_drains_then_ends_live_streams() {
        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        peer.send_to(b"queued", listener.local_addr())
            .await
            .unwrap();
        let (mut stream, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        listener.receiving.as_ref().unwrap().stop();
        assert!(
            timeout(Duration::from_secs(2), listener.accept())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        let mut received = Vec::new();
        timeout(Duration::from_secs(2), stream.read_to_end(&mut received))
            .await
            .expect("session still waiting after the receive task exited")
            .unwrap();

        assert_eq!(received, b"queued");
        assert_eq!(listener.session_count(), 0);
    }

    #[tokio::test]
    async fn panicking_key_operations_do_not_interrupt_other_routes() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct ByTag;

        struct Tag {
            id: u8,
            copied: AtomicBool,
        }

        impl Tag {
            fn new(id: u8) -> Self {
                Self {
                    id,
                    copied: AtomicBool::new(false),
                }
            }
        }

        impl SessionKey for ByTag {
            type Key = Tag;

            fn key(&self, _: SocketAddr, datagram: &[u8]) -> Tag {
                Tag::new(datagram[0])
            }
        }

        impl Clone for Tag {
            fn clone(&self) -> Self {
                assert_ne!(self.id, b'C', "clone failed");
                if self.copied.swap(true, Ordering::Relaxed) {
                    assert_ne!(self.id, b'X', "exposure failed");
                }

                Self::new(self.id)
            }
        }

        impl Hash for Tag {
            fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
                assert_ne!(self.id, b'H', "hash failed");

                // The stream retains the original key, the map owns a fresh copy.
                if self.copied.load(Ordering::Relaxed) {
                    assert_ne!(self.id, b'D', "cleanup failed");
                }

                // Force a collision to exercise equality even for new keys.
                state.write_u8(0);
            }
        }

        impl PartialEq for Tag {
            fn eq(&self, other: &Self) -> bool {
                assert!(self.id != b'E' && other.id != b'E', "comparison failed");
                self.id == other.id
            }
        }

        impl Eq for Tag {}

        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .keyed_by(ByTag)
            .expose_key();
        let address = listener.local_addr();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();

        timeout(Duration::from_secs(5), async {
            peer.send_to(b"a", address).await.unwrap();
            let (mut old, _) = listener.accept().await.unwrap().unwrap();

            // Clone, Hash and Eq each fail on one new key. Send to the old session
            // before the extra copy made by expose_key fails on acceptance.
            for tag in b"CHEaX" {
                peer.send_to(&[*tag], address).await.unwrap();
            }

            let exposed = listener.accept().await;
            if !matches!(exposed, Err(error) if error.kind() == io::ErrorKind::Other) {
                // On a broken receiver the old route may also panic in Drop.
                let dropped = catch_panic_sync(|| drop(old));
                panic!("expected the exposure error, dropping old route returned {dropped:?}");
            }

            peer.send_to(b"D", address).await.unwrap();
            let (discarded, _) = listener.accept().await.unwrap().unwrap();
            drop(discarded);
            assert_eq!(listener.session_count(), 1);

            peer.send_to(b"b", address).await.unwrap();
            let (mut new, _) = listener.accept().await.unwrap().unwrap();
            let mut bytes = [0; 2];
            old.read_exact(&mut bytes).await.unwrap();

            assert_eq!(&bytes, b"aa");
            assert_eq!(new.read_u8().await.unwrap(), b'b');
            assert_eq!(listener.session_count(), 2);
            drop((old, new));
            assert_eq!(listener.session_count(), 0);
        })
        .await
        .expect("a key operation interrupted the receiver");
    }

    #[tokio::test]
    async fn a_panicking_key_drops_only_the_current_datagram() {
        struct Key(mpsc::UnboundedSender<()>);

        impl SessionKey for Key {
            type Key = SocketAddr;

            fn key(&self, peer: SocketAddr, datagram: &[u8]) -> SocketAddr {
                if datagram == b"bad" {
                    self.0.send(()).unwrap();
                    panic!("key rejected this datagram");
                }

                peer
            }
        }

        let (entered, mut rejected) = mpsc::unbounded_channel();
        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .keyed_by(Key(entered));
        let address = listener.local_addr();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        peer.send_to(b"a", address).await.unwrap();
        let (mut stream, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap()
            .unwrap();

        peer.send_to(b"bad", address).await.unwrap();
        timeout(Duration::from_secs(2), rejected.recv())
            .await
            .unwrap()
            .unwrap();
        peer.send_to(b"b", address).await.unwrap();
        let mut received = [0; 2];
        timeout(Duration::from_secs(2), stream.read_exact(&mut received))
            .await
            .expect("a key callback stopped the receive task")
            .unwrap();

        assert_eq!(&received, b"ab");
        assert_eq!(listener.session_count(), 1);
    }

    #[tokio::test]
    async fn concurrent_session_writers_resume_when_the_socket_becomes_writable() {
        // On one runtime thread both writers can register before the first readiness event.
        let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let mut first = stream(&listener, mpsc::channel(1).1);
        let mut second = stream(&listener, mpsc::channel(1).1);

        let a = tokio::spawn(async move { first.write_all(b"one").await });
        let b = tokio::spawn(async move { second.write_all(b"two").await });

        timeout(Duration::from_secs(2), async {
            a.await.unwrap().unwrap();
            b.await.unwrap().unwrap();
        })
        .await
        .expect("a blocked UDP writer was not woken");
    }

    #[tokio::test]
    async fn an_idle_stream_releases_the_last_datagram_after_the_final_read() {
        let listener = UdpListener::bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let (sender, incoming) = mpsc::channel(2);
        let payload = Bytes::from(vec![42; 8192]);
        sender.try_send(payload.clone()).unwrap();
        sender.try_send(Bytes::from_static(b"next")).unwrap();
        let mut stream = stream(&listener, incoming);
        let mut buf = [0; 8192];

        assert_eq!(stream.read(&mut buf[..2048]).await.unwrap(), 2048);
        assert!(!payload.is_unique());
        assert_eq!(stream.read(&mut buf).await.unwrap(), 6144);

        assert_eq!(&buf[..6144], &payload[2048..]);
        assert!(
            payload.is_unique(),
            "the stream retained a consumed datagram"
        );
        assert_eq!(stream.read(&mut buf).await.unwrap(), 4);
        assert_eq!(&buf[..4], b"next");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn route_resolve_concurrency_bounds_in_flight_lookups_without_holding_locks() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Semaphore;

        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new(Semaphore::new(0));
        let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();

        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .route_resolve_concurrency(2)
            .route_resolver({
                let active = active.clone();
                let peak = peak.clone();
                let gate = gate.clone();
                move |_remote, key, _datagram| {
                    let active = active.clone();
                    let peak = peak.clone();
                    let gate = gate.clone();
                    let entered_tx = entered_tx.clone();
                    async move {
                        let current = active.fetch_add(1, Ordering::SeqCst) + 1;
                        peak.fetch_max(current, Ordering::SeqCst);
                        entered_tx.send(()).unwrap();
                        let _permit = gate.acquire().await.unwrap();
                        active.fetch_sub(1, Ordering::SeqCst);
                        Some(key)
                    }
                }
            });
        let address = listener.local_addr();

        // Trigger the receive task to start before sending the burst.
        let p1 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let p2 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let p3 = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        p1.send_to(b"one", address).await.unwrap();
        p2.send_to(b"two", address).await.unwrap();
        p3.send_to(b"three", address).await.unwrap();

        let accepting = tokio::spawn(async move {
            let mut streams = Vec::new();
            while streams.len() < 3 {
                streams.push(listener.accept().await.unwrap().unwrap());
            }
            (listener, streams)
        });

        timeout(Duration::from_secs(2), entered_rx.recv())
            .await
            .unwrap()
            .unwrap();
        timeout(Duration::from_secs(2), entered_rx.recv())
            .await
            .unwrap()
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(entered_rx.try_recv().is_err(), "exceeded concurrency limit");
        assert_eq!(peak.load(Ordering::SeqCst), 2);

        gate.add_permits(1);
        timeout(Duration::from_secs(2), entered_rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(peak.load(Ordering::SeqCst), 2);

        gate.add_permits(2);
        let (listener, _streams) = timeout(Duration::from_secs(2), accepting)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(listener.session_count(), 3);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rekeying_cancels_in_flight_route_resolutions_from_retired_receiver() {
        struct OnDrop(mpsc::UnboundedSender<()>);

        impl Drop for OnDrop {
            fn drop(&mut self) {
                let _ = self.0.send(());
            }
        }

        let (entered_tx, mut entered_rx) = mpsc::unbounded_channel();
        let (dropped_tx, mut dropped_rx) = mpsc::unbounded_channel();
        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .route_resolve_timeout(Duration::from_secs(60))
            .route_resolver(move |_remote, key, _datagram| {
                let entered_tx = entered_tx.clone();
                let dropped_tx = dropped_tx.clone();
                async move {
                    let _guard = OnDrop(dropped_tx);
                    let _ = entered_tx.send(());
                    std::future::pending::<()>().await;
                    Some(key)
                }
            });
        let address = listener.local_addr();
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        peer.send_to(b"hang", address).await.unwrap();

        assert!(
            timeout(Duration::from_millis(50), listener.accept())
                .await
                .is_err()
        );
        timeout(Duration::from_secs(2), entered_rx.recv())
            .await
            .unwrap()
            .unwrap();

        let mut listener = listener.keyed_by(ByAddress);
        timeout(Duration::from_secs(2), dropped_rx.recv())
            .await
            .expect("retired route resolution was not cancelled on rekey")
            .unwrap();

        peer.send_to(b"fresh", address).await.unwrap();
        let (mut stream, _) = timeout(Duration::from_secs(2), listener.accept())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let mut buf = [0; 5];
        stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"fresh");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn per_source_route_resolution_serializes_same_peer_and_bounds_many_peers() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Semaphore;

        let burst_peer = SocketAddr::from(([127, 0, 0, 1], 9100));
        let burst_gate = Arc::new(Semaphore::new(0));
        let (burst_entered_tx, mut burst_entered_rx) = mpsc::unbounded_channel();

        let global_active = Arc::new(AtomicUsize::new(0));
        let global_peak = Arc::new(AtomicUsize::new(0));
        let per_source_active: Arc<Mutex<HashMap<SocketAddr, usize>>> =
            Arc::new(Mutex::new(HashMap::new()));
        let per_source_peak = Arc::new(AtomicUsize::new(0));

        let mut listener = UdpListener::bind("127.0.0.1:0".parse().unwrap())
            .unwrap()
            .route_resolve_concurrency(4)
            .queue_capacity(2)
            .route_resolver({
                let burst_gate = burst_gate.clone();
                let global_active = global_active.clone();
                let global_peak = global_peak.clone();
                let per_source_active = per_source_active.clone();
                let per_source_peak = per_source_peak.clone();
                move |remote, key, datagram: Bytes| {
                    let burst_gate = burst_gate.clone();
                    let burst_entered_tx = burst_entered_tx.clone();
                    let global_active = global_active.clone();
                    let global_peak = global_peak.clone();
                    let per_source_active = per_source_active.clone();
                    let per_source_peak = per_source_peak.clone();
                    async move {
                        let active_now = global_active.fetch_add(1, Ordering::SeqCst) + 1;
                        global_peak.fetch_max(active_now, Ordering::SeqCst);
                        {
                            let mut counts = per_source_active.lock().unwrap();
                            let source_now = counts.entry(remote).or_insert(0);
                            *source_now += 1;
                            per_source_peak.fetch_max(*source_now, Ordering::SeqCst);
                        }

                        if remote == burst_peer && datagram.as_ref() == b"0" {
                            let _ = burst_entered_tx.send(());
                            burst_gate.acquire().await.unwrap().forget();
                        } else {
                            tokio::task::yield_now().await;
                        }

                        {
                            let mut counts = per_source_active.lock().unwrap();
                            if let Some(count) = counts.get_mut(&remote) {
                                *count -= 1;
                                if *count == 0 {
                                    counts.remove(&remote);
                                }
                            }
                        }
                        global_active.fetch_sub(1, Ordering::SeqCst);
                        Some(key)
                    }
                }
            });

        let mut packets = Vec::new();
        for byte in *b"01234" {
            packets.push((burst_peer, byte));
        }
        for index in 0..128u16 {
            let peer = SocketAddr::from(([127, 0, 0, 1], 10_000 + index));
            packets.push((peer, b'x'));
        }

        let (stop_tx, mut stop_rx) = mpsc::channel::<()>(1);
        let receiver = listener.take_receiver();
        let mut iter = packets.into_iter();
        let drive = receiver.run(async |_, buf| match iter.next() {
            Some((peer, byte)) => {
                buf[0] = byte;
                Ok((1, peer))
            }
            None => {
                let _ = stop_rx.recv().await;
                Err(io::ErrorKind::InvalidInput.into())
            }
        });

        let consume = async {
            timeout(Duration::from_secs(2), burst_entered_rx.recv())
                .await
                .unwrap()
                .unwrap();

            let mut distinct_seen = 0usize;
            let mut burst_stream = None;
            while distinct_seen < 128 {
                let (mut stream, info) = timeout(Duration::from_secs(2), listener.accept())
                    .await
                    .expect("distinct peers stalled behind one peer's burst")
                    .unwrap()
                    .unwrap();
                if info.remote_addr() == burst_peer {
                    burst_stream = Some(stream);
                } else {
                    assert_eq!(stream.read_u8().await.unwrap(), b'x');
                    distinct_seen += 1;
                }
            }

            burst_gate.add_permits(1);
            let mut burst_stream = match burst_stream {
                Some(stream) => stream,
                None => {
                    let (stream, info) = timeout(Duration::from_secs(2), listener.accept())
                        .await
                        .unwrap()
                        .unwrap()
                        .unwrap();
                    assert_eq!(info.remote_addr(), burst_peer);
                    stream
                }
            };

            let mut accepted_burst = [0u8; 3];
            timeout(
                Duration::from_secs(2),
                burst_stream.read_exact(&mut accepted_burst),
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(&accepted_burst, b"012");

            drop(stop_tx);
            burst_stream
        };

        let ((), mut burst_stream) = tokio::join!(drive, consume);

        let mut remaining = Vec::new();
        burst_stream.read_to_end(&mut remaining).await.unwrap();
        drop(burst_stream);

        assert_eq!(per_source_peak.load(Ordering::SeqCst), 1);
        assert!(global_peak.load(Ordering::SeqCst) <= 4);
        assert!(global_peak.load(Ordering::SeqCst) >= 2);
        assert!(remaining.is_empty());
        assert_eq!(listener.session_count(), 0);
    }
}
