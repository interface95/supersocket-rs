use std::{
    any::Any,
    cell::Cell,
    fmt,
    future::Future,
    io,
    net::SocketAddr,
    ops::Deref,
    pin::Pin,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::{Context, Poll},
    time::{Duration, Instant, SystemTime},
};

use bytes::BytesMut;
use supersocket_connection::{BoxStream, Rewind, SendQueue};
use supersocket_proto::PackageEncoder;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    sync::oneshot,
};
use tokio_util::sync::CancellationToken;

use crate::{BoxError, extensions::Extensions, proxy_protocol::ProxyInfo, server::ServerInfo};

#[path = "session_store.rs"]
mod session_store;
pub use session_store::{SessionContainer, SessionStore};

thread_local! {
    static RECENT_NOW: Cell<Option<(usize, Instant)>> = const { Cell::new(None) };
}

pub(crate) struct RecentNowGuard(Option<(usize, Instant)>);

impl RecentNowGuard {
    #[inline]
    pub(crate) fn enter(session_key: usize, now: Option<Instant>) -> Self {
        let scoped = now.filter(|_| session_key != 0).map(|t| (session_key, t));
        Self(RECENT_NOW.replace(scoped))
    }
}

impl Drop for RecentNowGuard {
    #[inline]
    fn drop(&mut self) {
        RECENT_NOW.set(self.0);
    }
}

/// Why a session was closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CloseReason {
    /// The reason is not known.
    Unknown,
    /// The server is shutting down.
    ServerShutdown,
    /// The peer closed the connection.
    RemoteClosed,
    /// The application closed the session with [`Session::close`].
    LocalClosed,
    /// A package handler failed and the error handler chose to close the session.
    ApplicationError,
    /// Reading from or writing to the connection failed.
    SocketError,
    /// The session was idle for too long, did not complete its handshake in time, or the peer
    /// stopped accepting data.
    Timeout,
    /// The data broke the protocol, or a package exceeded the size limit.
    ProtocolError,
    /// A middleware or the handshake rejected the session.
    Rejected,
    /// Application code panicked where the session cannot continue, such as in the pipeline
    /// filter.
    InternalError,
    /// The application took the connection over with [`Session::detach`].
    Detached,
}

impl fmt::Display for CloseReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Unknown => "unknown",
            Self::ServerShutdown => "server shutdown",
            Self::RemoteClosed => "remote closed",
            Self::LocalClosed => "local closed",
            Self::ApplicationError => "application error",
            Self::SocketError => "socket error",
            Self::Timeout => "timeout",
            Self::ProtocolError => "protocol error",
            Self::Rejected => "rejected",
            Self::InternalError => "internal error",
            Self::Detached => "detached",
        })
    }
}

/// Where a session is in its life, like SuperSocket's `SessionState`; see [`Session::status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SessionStatus {
    /// The connection is being set up: middleware is registering the session, or it has not
    /// completed its handshake yet. Only middleware and the package handler of a server that
    /// requires a handshake see sessions in this state.
    Connecting,
    /// The session is in the session container and its packages are handled.
    Connected,
    /// The session is closing: data still queued is sent, and the closed handlers have not run
    /// yet.
    Closing,
    /// The connection is gone and the closed handlers have run.
    Closed,
}

impl fmt::Display for SessionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Connecting => "connecting",
            Self::Connected => "connected",
            Self::Closing => "closing",
            Self::Closed => "closed",
        })
    }
}

/// Per-session state, created for every new session: with `Default` by
/// [`ServerBuilder::session`](crate::ServerBuilder::session), or from the connection by
/// [`ServerBuilder::session_with`](crate::ServerBuilder::session_with).
///
/// Its fields are reachable directly on [`Session`], which dereferences to it. Fields are shared
/// between tasks, so use interior mutability such as `Mutex` or atomics. The hooks run when the
/// session connects and after it has been closed.
///
/// ```
/// use std::sync::Mutex;
/// use supersocket_server::{CloseReason, Session, SessionState};
///
/// #[derive(Default)]
/// struct Player {
///     name: Mutex<String>,
/// }
///
/// impl SessionState for Player {
///     async fn on_closed(session: &Session<Self>, reason: CloseReason) {
///         println!("{} left: {reason}", session.name.lock().unwrap());
///     }
/// }
/// ```
pub trait SessionState: Sized + Send + Sync + 'static {
    /// Called after the session is registered, before its first package is handled. On a server
    /// that requires a handshake, called once the handshake is complete instead.
    /// This hook is skipped or cancelled if the session starts closing, including during server
    /// shutdown. Use guards to release resources held across an await.
    fn on_connected(_session: &Session<Self>) -> impl Future<Output = ()> + Send {
        async {}
    }

    /// Called after the session was closed and removed from the session container.
    fn on_closed(
        _session: &Session<Self>,
        _reason: CloseReason,
    ) -> impl Future<Output = ()> + Send {
        async {}
    }
}

impl SessionState for () {}

/// Where the connection of a session comes from: its addresses and whether it is encrypted. The
/// server fills it in for the connections it accepts; describe other connections with it for
/// [`Server::serve_connection`](crate::Server::serve_connection).
#[derive(Debug, Clone)]
pub struct ConnectionInfo {
    pub(crate) remote_addr: SocketAddr,
    pub(crate) local_addr: SocketAddr,
    pub(crate) secure: bool,
    pub(crate) proxy: Option<Box<ProxyInfo>>,
    // Fits beside the secure flag in the existing padding of a 64-bit connection.
    datagram_limit: Option<std::num::NonZeroU32>,
    transport_key: Option<Arc<dyn Any + Send + Sync>>,
    #[cfg(feature = "tls")]
    pub(crate) tls: Option<Box<crate::TlsInfo>>,
}

impl ConnectionInfo {
    /// A connection between `remote_addr` and `local_addr`. For transports without IP addresses,
    /// such as Unix sockets, use [`default`](Self::default).
    pub fn new(remote_addr: SocketAddr, local_addr: SocketAddr) -> Self {
        Self {
            remote_addr,
            local_addr,
            secure: false,
            proxy: None,
            transport_key: None,
            datagram_limit: None,
            #[cfg(feature = "tls")]
            tls: None,
        }
    }

    /// Marks the connection as encrypted, which [`Session::is_secure`] reports.
    pub fn secure(mut self, secure: bool) -> Self {
        self.secure = secure;
        self
    }

    /// Requests one atomic transport write per nonempty send, rejecting packets
    /// larger than `limit` bytes. For packet-oriented writers only. The limit is
    /// clamped to 1 through `u32::MAX`, well above the largest UDP datagram.
    pub fn with_datagram_limit(mut self, limit: usize) -> Self {
        let limit = u32::try_from(limit).unwrap_or(u32::MAX);
        self.datagram_limit = std::num::NonZeroU32::new(limit.max(1));
        self
    }

    /// Attaches or replaces the transport's routing key, available to session and filter
    /// factories. A routing key is untrusted input and never binds an application identity.
    pub fn with_transport_key<T: Any + Send + Sync>(mut self, key: T) -> Self {
        self.transport_key = Some(Arc::new(key));
        self
    }

    /// The transport's routing key, if present and of type `T`.
    pub fn transport_key<T: Any>(&self) -> Option<&T> {
        self.transport_key.as_deref()?.downcast_ref()
    }

    /// Address of the peer.
    pub fn remote_addr(&self) -> SocketAddr {
        self.remote_addr
    }

    /// Local address the peer connected to.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Whether the connection is encrypted.
    pub fn is_secure(&self) -> bool {
        self.secure
    }

    /// What the PROXY protocol header of the connection said.
    pub fn proxy_info(&self) -> Option<&ProxyInfo> {
        self.proxy.as_deref()
    }

    /// What the TLS handshake established.
    #[cfg(feature = "tls")]
    pub fn tls_info(&self) -> Option<&crate::TlsInfo> {
        self.tls.as_deref()
    }

    /// Records what a PROXY protocol header said: the client's address replaces the proxy's.
    pub(crate) fn set_proxy(&mut self, info: ProxyInfo) {
        if let Some(source) = info.source() {
            self.remote_addr = source;
        }
        self.proxy = Some(Box::new(info));
    }
}

impl Default for ConnectionInfo {
    /// A connection whose addresses are unknown: both are `0.0.0.0:0`.
    fn default() -> Self {
        let unknown = SocketAddr::from(([0, 0, 0, 0], 0));
        Self::new(unknown, unknown)
    }
}

/// A connected client. Cloning is cheap; clones refer to the same session, so a session can be
/// handed to other tasks that send to it.
pub struct Session<S = ()> {
    inner: Arc<SessionInner<S>>,
}

struct SessionInner<S> {
    id: u64,
    connection: ConnectionInfo,
    start_time: SystemTime,
    started_at: Instant,
    /// Milliseconds after `started_at` when data was last received and last sent.
    last_received_ms: AtomicU64,
    last_sent_ms: AtomicU64,
    handshake_complete: AtomicBool,
    dispatch_stopped: AtomicBool,
    connected: AtomicBool,
    closing: AtomicBool,
    closed: AtomicBool,
    /// Set by [`Session::detach`]: where to hand the connection over once the session is done.
    detaching: Mutex<Option<oneshot::Sender<Detached>>>,
    send_queue: SendQueue<Arc<crate::ServerOptions>>,
    close_token: CancellationToken,
    close_reason: OnceLock<CloseReason>,
    extensions: Extensions,
    server: Arc<ServerInfo<S>>,
    state: S,
}

impl<S> Clone for Session<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<S> Deref for Session<S> {
    type Target = S;

    fn deref(&self) -> &S {
        &self.inner.state
    }
}

/// Sessions are equal when they are the same session. To keep sessions in a set or a map, such
/// as the members of a room, key them by [`id`](Session::id).
impl<S> PartialEq for Session<S> {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.inner, &other.inner)
    }
}

impl<S> Eq for Session<S> {}

impl<S> fmt::Debug for Session<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Session")
            .field("id", &self.inner.id)
            .field("remote_addr", &self.inner.connection.remote_addr)
            .field("secure", &self.inner.connection.secure)
            .finish_non_exhaustive()
    }
}

impl<S: SessionState> Session<S> {
    pub(crate) fn new(
        id: u64,
        connection: ConnectionInfo,
        state: S,
        handshake_complete: bool,
        close_token: CancellationToken,
        server: Arc<ServerInfo<S>>,
    ) -> Self {
        let limit = server.options().send_buffer_limit;
        let send_queue = match connection.datagram_limit {
            Some(size) => SendQueue::datagrams(limit, size.get() as usize),
            None => SendQueue::new(limit),
        }
        .with_limits(server.watch_options(), |options| {
            (options.send_buffer_limit, options.send_timeout)
        });
        let closing = close_token.is_cancelled() || server.is_shutting_down();
        Self {
            inner: Arc::new(SessionInner {
                id,
                connection,
                start_time: SystemTime::now(),
                started_at: Instant::now(),
                last_received_ms: AtomicU64::new(0),
                last_sent_ms: AtomicU64::new(0),
                handshake_complete: AtomicBool::new(handshake_complete),
                dispatch_stopped: AtomicBool::new(false),
                connected: AtomicBool::new(false),
                closing: AtomicBool::new(closing),
                closed: AtomicBool::new(false),
                detaching: Mutex::new(None),
                send_queue,
                close_token,
                close_reason: OnceLock::new(),
                extensions: Extensions::default(),
                server,
                state,
            }),
        }
    }
}

impl<S> Session<S> {
    /// Unique id of the session within its server.
    pub fn id(&self) -> u64 {
        self.inner.id
    }

    /// The per-session state, which the session also dereferences to.
    pub fn state(&self) -> &S {
        &self.inner.state
    }

    /// Address of the peer. On a listener that reads PROXY protocol headers it is the client's
    /// address from the header, not the proxy's.
    pub fn remote_addr(&self) -> SocketAddr {
        self.inner.connection.remote_addr
    }

    /// Local address the peer connected to.
    pub fn local_addr(&self) -> SocketAddr {
        self.inner.connection.local_addr
    }

    /// Whether the connection uses TLS.
    pub fn is_secure(&self) -> bool {
        self.inner.connection.secure
    }

    /// What the PROXY protocol header of the connection said, on a listener with
    /// [`proxy_protocol`](crate::ListenOptions::proxy_protocol).
    pub fn proxy_info(&self) -> Option<&ProxyInfo> {
        self.inner.connection.proxy_info()
    }

    /// What the TLS handshake established, such as the certificate the client sent, on a TLS
    /// listener.
    #[cfg(feature = "tls")]
    pub fn tls_info(&self) -> Option<&crate::TlsInfo> {
        self.inner.connection.tls_info()
    }

    /// Everything known about where the connection comes from.
    pub fn connection_info(&self) -> &ConnectionInfo {
        &self.inner.connection
    }

    /// When the session connected.
    pub fn start_time(&self) -> SystemTime {
        self.inner.start_time
    }

    /// When data was last received from or sent to the peer, whichever is later. The idle
    /// session timeout counts from here, so a session that only pushes data is not idle.
    pub fn last_active_time(&self) -> Instant {
        self.last_received_time().max(self.last_sent_time())
    }

    /// When data was last received from the peer.
    pub fn last_received_time(&self) -> Instant {
        self.inner.started_at
            + Duration::from_millis(self.inner.last_received_ms.load(Ordering::Relaxed))
    }

    /// When data was last queued to be sent to the peer. Empty sends do not count as activity.
    pub fn last_sent_time(&self) -> Instant {
        self.inner.started_at
            + Duration::from_millis(self.inner.last_sent_ms.load(Ordering::Relaxed))
    }

    /// The server this session belongs to.
    pub fn server(&self) -> &ServerInfo<S> {
        &self.inner.server
    }

    /// Data attached to this session.
    pub fn extensions(&self) -> &Extensions {
        &self.inner.extensions
    }

    /// Whether the session has been closed or is closing.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.inner.closing.load(Ordering::Acquire) || self.inner.server.is_shutting_down()
    }

    /// Where the session is in its life.
    pub fn status(&self) -> SessionStatus {
        if self.inner.closed.load(Ordering::Acquire) {
            SessionStatus::Closed
        } else if self.is_closed() {
            SessionStatus::Closing
        } else if self.inner.connected.load(Ordering::Acquire) {
            SessionStatus::Connected
        } else {
            SessionStatus::Connecting
        }
    }

    /// Records that the session joined the session container.
    fn mark_connected(&self) {
        self.inner.connected.store(true, Ordering::Release);
    }

    #[inline]
    pub(crate) fn mark_closing(&self) {
        self.inner.closing.store(true, Ordering::SeqCst);
    }

    #[inline]
    pub(crate) fn send_queue(&self) -> &SendQueue<Arc<crate::ServerOptions>> {
        &self.inner.send_queue
    }

    /// Records that the session is over: its connection is gone and its closed handlers ran.
    pub(crate) fn mark_closed(&self) {
        self.inner.closed.store(true, Ordering::Release);
    }

    /// Queues `data` to be sent. Data from concurrent calls is never interleaved. When more than
    /// [`send_buffer_limit`](crate::ServerOptions::send_buffer_limit) bytes are already waiting,
    /// this waits until the writer has taken them. Fails once the session has stopped sending,
    /// which happens after it closed and its last data was queued.
    pub async fn send(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        self.send_vectored(&[data.as_ref()]).await
    }

    /// Queues `data` without waiting: fails with [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock)
    /// while the send buffer limit is reached. For broadcasts, where a session that reads slowly
    /// should be skipped rather than hold up the others.
    pub fn try_send(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        self.try_send_vectored(&[data.as_ref()])
    }

    /// Queues `parts` back to back as one piece without waiting, like [`try_send`](Self::try_send).
    pub fn try_send_vectored(&self, parts: &[&[u8]]) -> io::Result<()> {
        self.inner.send_queue.try_send_vectored(parts)?;
        if parts.iter().any(|part| !part.is_empty()) {
            self.touch_sent();
        }

        Ok(())
    }

    /// Queues `parts` back to back as one piece, like [`send`](Self::send) with the parts joined,
    /// but without copying them together first. Protocol layers use it to send a header and a
    /// payload.
    pub async fn send_vectored(&self, parts: &[&[u8]]) -> io::Result<()> {
        self.inner.send_queue.send_vectored(parts).await?;
        if parts.iter().any(|part| !part.is_empty()) {
            self.touch_sent();
        }

        Ok(())
    }

    /// Queues `data` as the last data of the session, without waiting for room: later sends
    /// fail, while what is queued is still sent and the session keeps reading. For a goodbye
    /// message that nothing may follow, such as a WebSocket close frame.
    pub fn send_last(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        let data = data.as_ref();
        self.inner.send_queue.send_last(data)?;
        if !data.is_empty() {
            self.touch_sent();
        }

        Ok(())
    }

    /// Encodes `package` with `encoder` straight into the send buffer and queues it like
    /// [`send`](Self::send).
    pub async fn send_package<T: ?Sized>(
        &self,
        encoder: &impl PackageEncoder<T>,
        package: &T,
    ) -> Result<(), BoxError> {
        self.send_with(|buf| encoder.encode(package, buf).map_err(BoxError::from))
            .await
    }

    /// Queues what `write` appends to the send buffer, like [`send`](Self::send) without a buffer
    /// in between, like SuperSocket's `SendAsync` with a `PipeWriter` action: for encoding a
    /// package or formatting a reply straight into the queue. `write` runs while the send queue
    /// is locked, so it must be quick and must not wait. Nothing is queued when it fails, and its
    /// error is returned; the session's own errors are I/O errors.
    ///
    /// ```
    /// use supersocket_server::Session;
    ///
    /// # async fn run(session: Session) -> std::io::Result<()> {
    /// let items: Vec<u8> = vec![1, 2, 3];
    /// session
    ///     .send_with(|buf| {
    ///         buf.extend_from_slice(&(items.len() as u16).to_be_bytes());
    ///         buf.extend_from_slice(&items);
    ///         Ok(())
    ///     })
    ///     .await
    /// # }
    /// ```
    pub async fn send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.inner
            .send_queue
            .send_with(self.track_write(write))
            .await
    }

    /// Formats `args` straight into the send buffer and queues it like [`send`](Self::send).
    /// Only while the send buffer limit is reached is the text formatted into a `String` first,
    /// to wait for room. Call it through the [`send_fmt!`](supersocket_connection::send_fmt)
    /// macro, `send_fmt!(session, "OK {sum}\r\n").await?`: `format_args!` cannot be kept across
    /// an `await` in a `Send` future, and the macro lets go of it in time.
    pub fn send_fmt<'a>(
        &'a self,
        args: fmt::Arguments<'_>,
    ) -> impl Future<Output = io::Result<()>> + Send + use<'a, S>
    where
        S: Send + Sync,
    {
        use std::fmt::Write as _;
        // The arguments cannot be kept across an await, so they are used before the first one.
        let queued = self.try_send_with(|buf| {
            buf.write_fmt(args)
                .map_err(|_| io::Error::other("formatting the data failed"))
        });
        let fallback = match queued {
            Ok(()) => Ok(None),
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => Ok(Some(args.to_string())),
            Err(error) => Err(error),
        };
        async move {
            match fallback? {
                Some(text) => self.send(text).await,
                None => Ok(()),
            }
        }
    }

    /// Like [`send_with`](Self::send_with) without waiting: fails with
    /// [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock) while the send buffer limit is
    /// reached, in which case `write` is not called.
    pub fn try_send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.inner.send_queue.try_send_with(self.track_write(write))
    }

    /// The first recorded reason for closing this session, including registration rollback.
    /// Returns `None` until a reason is recorded. Server cancellation can wake
    /// [`closed`](Self::closed) before the connection task records its reason.
    pub fn close_reason(&self) -> Option<CloseReason> {
        self.inner.close_reason.get().copied()
    }

    /// Completes once the session is closed or closing, for tasks that should stop with it.
    pub async fn closed(&self) {
        self.inner.close_token.cancelled().await;
        self.inner.closing.store(true, Ordering::Release);
    }

    /// Permanently stops dispatching incoming packages while keeping the writer open, for
    /// one-way streams such as Server-Sent Events. The reader discards further input until
    /// the peer disconnects. Returns true on the first successful call. Cannot be used
    /// until the protocol handshake is complete.
    ///
    /// Use serial handling for an exact package boundary. Handlers already running in
    /// concurrent mode are not cancelled.
    pub fn stop_dispatching(&self) -> bool {
        self.is_handshake_complete() && !self.inner.dispatch_stopped.swap(true, Ordering::AcqRel)
    }

    /// Whether [`stop_dispatching`](Self::stop_dispatching) has been called.
    pub fn dispatch_stopped(&self) -> bool {
        self.inner.dispatch_stopped.load(Ordering::Acquire)
    }

    /// Marks the handshake of the session as complete, on a server that requires one; see
    /// [`ServerBuilder::require_handshake`](crate::ServerBuilder::require_handshake). Call it while
    /// handling one of the session's packages: the session then joins the session container and
    /// its connected handlers run, before its next package is handled.
    pub fn complete_handshake(&self) {
        self.inner.handshake_complete.store(true, Ordering::Release);
    }

    /// Whether the session has completed its handshake. Always `true` on a server that does not
    /// require one.
    pub fn is_handshake_complete(&self) -> bool {
        self.inner.handshake_complete.load(Ordering::Acquire)
    }

    /// Closes the session. Queued data is still sent. The first reason given wins.
    pub fn close(&self, reason: CloseReason) {
        let _ = self.inner.close_reason.set(reason);
        self.inner.closing.store(true, Ordering::SeqCst);
        self.inner.close_token.cancel();
    }

    /// Takes the connection away from the session, like SuperSocket's
    /// `IConnection.DetachAsync`: to hand it to another server or protocol that the session
    /// negotiated, such as [`Server::serve_connection`](crate::Server::serve_connection) of a
    /// WebSocket server after an HTTP exchange. The session closes with
    /// [`CloseReason::Detached`], without a goodbye from the package handler. New sends and sends
    /// still waiting for room immediately fail with
    /// [`ErrorKind::BrokenPipe`](io::ErrorKind::BrokenPipe). An encoder already running may
    /// finish. Queued data is sent first, within the close timeout. The returned future
    /// completes with the connection once the session's tasks have let go of it, or with
    /// `None` if middleware registration failed, writing failed or the close timeout elapsed.
    ///
    /// Call it from a package handler and return; await the future from another task. The
    /// connection is handed over only once the handler has returned, so awaiting the future
    /// inside the handler would wait forever. Fails when the session is already closing or
    /// detaching.
    ///
    /// For a protocol switch at an exact package boundary, use serial handling or
    /// [concurrent handling](crate::PackageHandling::Concurrent) with `max_in_flight` set to one.
    /// With a higher limit the filter may already have consumed later bytes. Handlers already
    /// dispatched finish before handover, and only unconsumed bytes are handed over.
    ///
    /// ```
    /// use supersocket_server::{HandlerResult, Session};
    /// use tokio::io::AsyncWriteExt;
    ///
    /// # async fn handle(session: Session) -> HandlerResult {
    /// let detaching = session.detach()?;
    /// tokio::spawn(async move {
    ///     if let Some(connection) = detaching.await {
    ///         let mut stream = connection.into_stream();
    ///         let _ = stream.write_all(b"the raw connection is yours\r\n").await;
    ///     }
    /// });
    /// Ok(())
    /// # }
    /// ```
    pub fn detach(&self) -> io::Result<Detaching> {
        let inner = &self.inner;
        let mut slot = inner.detaching.lock().unwrap();

        // Claim the close reason before sealing the queue. A racing close may have won
        // before cancelling the token, in which case its goodbye must still be allowed.
        if self.is_closed() || inner.close_reason.set(CloseReason::Detached).is_err() {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "the session is closing or already detaching",
            ));
        }

        let (sender, receiver) = oneshot::channel();
        *slot = Some(sender);
        drop(slot);

        inner.send_queue.seal();
        inner.closing.store(true, Ordering::SeqCst);
        inner.close_token.cancel();
        Ok(Detaching(receiver))
    }

    /// Hands the connection over to whoever called [`detach`](Self::detach), or tells them that
    /// it is gone.
    pub(crate) fn hand_over(&self, detached: Option<Detached>) {
        if let Some(sender) = self
            .inner
            .detaching
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            if let Some(detached) = detached {
                let _ = sender.send(detached);
            }
        }
    }

    pub(crate) fn close_token(&self) -> &CancellationToken {
        &self.inner.close_token
    }

    #[inline]
    pub(crate) fn recent_key(&self) -> usize {
        Arc::as_ptr(&self.inner) as usize
    }

    /// Records that data was received, and returns when.
    pub(crate) fn touch(&self) -> Instant {
        let now = Instant::now();
        let elapsed = now.duration_since(self.inner.started_at).as_millis() as u64;
        self.inner
            .last_received_ms
            .store(elapsed, Ordering::Relaxed);
        now
    }

    /// Publish activity under the queue lock so an idle check in the next encoder sees it.
    /// A datagram is encoded in isolation and the queue rejects it if it exceeds the limit.
    fn track_write<E>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> impl FnOnce(&mut BytesMut) -> Result<(), E> {
        move |buf| {
            let before = buf.len();
            write(buf)?;
            let appended = buf.len().saturating_sub(before);
            if appended > 0
                && self
                    .inner
                    .connection
                    .datagram_limit
                    .is_none_or(|limit| appended <= limit.get() as usize)
            {
                self.touch_sent();
            }

            Ok(())
        }
    }

    /// Records that data was queued to be sent.
    #[inline]
    fn touch_sent(&self) {
        let key = self.recent_key();
        if let Some((active_key, now)) = RECENT_NOW.get() {
            if active_key == key {
                let elapsed = now
                    .saturating_duration_since(self.inner.started_at)
                    .as_millis() as u64;
                if elapsed > self.inner.last_sent_ms.load(Ordering::Relaxed) {
                    self.inner
                        .last_sent_ms
                        .fetch_max(elapsed, Ordering::Relaxed);
                }
                return;
            }
        }

        let elapsed = self.inner.started_at.elapsed().as_millis() as u64;
        self.inner.last_sent_ms.store(elapsed, Ordering::Relaxed);
    }

    /// Stops accepting data to send; the writer sends what is queued and shuts down.
    pub(crate) fn close_send_queue(&self) {
        self.inner.send_queue.close();
    }

    /// Like [`close_send_queue`](Self::close_send_queue), but the writer leaves the connection
    /// open for whoever takes it over.
    pub(crate) fn detach_send_queue(&self) {
        self.inner.send_queue.detach();
    }
}

/// Wraps a detached half so its worker pool stays alive until after the I/O handle has dropped.
struct LeasedIo<T> {
    // Field order matters: `io` drops first while `_lease` still keeps the worker reactor alive.
    io: T,
    _lease: crate::worker_pool::Lease,
}

impl<T: AsyncRead + Unpin> AsyncRead for LeasedIo<T> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for LeasedIo<T> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

/// The connection of a session that the application took over with [`Session::detach`]: the
/// two halves of the stream and the bytes read ahead of the last package.
pub struct Detached {
    /// The reading half of the connection, positioned after `buffered`.
    pub reader: Box<dyn AsyncRead + Send + Unpin>,
    /// The writing half of the connection; everything the session had queued has been written.
    pub writer: Box<dyn AsyncWrite + Send + Unpin>,
    /// Bytes that were received after the last package and not consumed by the pipeline filter.
    pub buffered: BytesMut,
}

impl Detached {
    pub(crate) fn with_lease<R, W>(
        reader: R,
        writer: W,
        buffered: BytesMut,
        lease: crate::worker_pool::Lease,
    ) -> Self
    where
        R: AsyncRead + Send + Unpin + 'static,
        W: AsyncWrite + Send + Unpin + 'static,
    {
        let reader_lease = lease.clone();
        Self {
            reader: Box::new(LeasedIo {
                io: reader,
                _lease: reader_lease,
            }),
            writer: Box::new(LeasedIo {
                io: writer,
                _lease: lease,
            }),
            buffered,
        }
    }

    /// Joins the halves into one stream, which first yields the buffered bytes.
    pub fn into_stream(self) -> BoxStream {
        Box::new(tokio::io::join(
            Rewind::new(self.buffered.freeze(), self.reader),
            self.writer,
        ))
    }
}

impl fmt::Debug for Detached {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Detached")
            .field("buffered", &self.buffered.len())
            .finish_non_exhaustive()
    }
}

/// The connection of a detaching session, once its tasks have let go of it; see
/// [`Session::detach`]. `None` when the session could not hand it over.
pub struct Detaching(oneshot::Receiver<Detached>);

impl Future for Detaching {
    type Output = Option<Detached>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        Pin::new(&mut self.0).poll(cx).map(Result::ok)
    }
}

impl fmt::Debug for Detaching {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Detaching")
    }
}

#[cfg(test)]
mod tests {
    use std::panic::{AssertUnwindSafe, catch_unwind};

    use supersocket_proto::LineFilter;

    use super::*;
    use crate::Server;

    #[cfg(feature = "config")]
    #[tokio::test]
    async fn an_existing_writer_observes_live_backpressure_and_timeout() {
        use std::fs;

        use supersocket_proto::TextPackage;
        use tokio::{io::AsyncReadExt, time::timeout};

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("servers.json");
        fs::write(
            &path,
            r#"{"servers":[{"name":"first","server_type":"echo","send_buffer_limit":1}]}"#,
        )
        .unwrap();
        let (connected, mut sessions) = tokio::sync::mpsc::unbounded_channel();
        let host = crate::Bootstrap::load_with_env(&path, "APP", [])
            .unwrap()
            .reload_interval(Duration::ZERO)
            .register("echo", move || {
                let connected = connected.clone();
                Server::builder(LineFilter::default).on_connected(move |session| {
                    connected.send(session).unwrap();
                    std::future::ready(())
                })
            })
            .start()
            .await
            .unwrap();
        let (mut peer, stream) = tokio::io::duplex(1);
        host.get("first")
            .unwrap()
            .as_server::<TextPackage, ()>()
            .unwrap()
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        let wait = Duration::from_secs(2);
        let session = timeout(wait, sessions.recv()).await.unwrap().unwrap();
        session.send(b"blocked").await.unwrap();
        assert_eq!(timeout(wait, peer.read_u8()).await.unwrap().unwrap(), b'b');
        let mut sending = std::pin::pin!(session.send(b"also pending"));
        assert!(
            timeout(Duration::from_millis(10), &mut sending)
                .await
                .is_err()
        );

        host.update("first", |config| config.options.send_buffer_limit = 64)
            .await
            .unwrap();
        session.try_send(b"more").unwrap();
        timeout(wait, sending).await.unwrap().unwrap();

        host.update("first", |config| config.options.send_buffer_limit = 0)
            .await
            .unwrap();
        assert_eq!(
            session.try_send(b"x").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        host.update("first", |config| {
            config.options.send_timeout = Some(Duration::from_millis(100));
        })
        .await
        .unwrap();
        timeout(wait, session.closed()).await.unwrap();
        assert_eq!(session.close_reason(), Some(CloseReason::Timeout));
        host.shutdown().await;
    }

    #[test]
    #[cfg(target_pointer_width = "64")]
    fn datagram_limit_fits_in_the_existing_connection_metadata_padding() {
        let connection = ConnectionInfo::default().with_datagram_limit(65_536);
        // Two addresses, the transport key, the proxy and the status word,
        // plus the optional TLS pointer. This is stored inline in every session.
        let words = 4 + usize::from(cfg!(feature = "tls"));
        let budget = 2 * size_of::<SocketAddr>() + words * size_of::<usize>();
        assert!(
            size_of_val(&connection) <= budget,
            "connection metadata grew beyond {budget} bytes"
        );
        assert_eq!(connection.datagram_limit.unwrap().get(), 65_536);

        let min = connection.clone().with_datagram_limit(0);
        let max = connection.with_datagram_limit(usize::MAX);
        assert_eq!(min.datagram_limit.unwrap().get(), 1);
        assert_eq!(max.datagram_limit.unwrap().get(), u32::MAX);
    }

    #[tokio::test]
    async fn empty_sends_do_not_advance_the_idle_clock() {
        let (connected, mut sessions) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(LineFilter::default)
            .on_connected(move |session| {
                connected.send(session).unwrap();
                std::future::ready(())
            })
            .build()
            .unwrap();
        server.start().unwrap();
        let (_peer, stream) = tokio::io::duplex(32);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        let session = tokio::time::timeout(Duration::from_secs(2), sessions.recv())
            .await
            .unwrap()
            .unwrap();

        // The session clock has millisecond precision.
        tokio::time::sleep(Duration::from_millis(5)).await;
        session
            .send_with::<io::Error>(|buf| {
                buf.extend_from_slice(b"sent");
                Ok(())
            })
            .await
            .unwrap();
        let sent = session.last_sent_time();
        assert!(sent > session.last_received_time());
        tokio::time::sleep(Duration::from_millis(5)).await;

        session.send([]).await.unwrap();
        session.try_send([]).unwrap();
        session.send_vectored(&[b"", b""]).await.unwrap();
        session.try_send_vectored(&[]).unwrap();
        session.send_with::<io::Error>(|_| Ok(())).await.unwrap();
        session.try_send_with::<io::Error>(|_| Ok(())).unwrap();
        let failed = session.try_send_with(|buf| {
            buf.extend_from_slice(b"discarded");
            Err(io::Error::other("encoding failed"))
        });
        assert!(failed.is_err());
        session.send_last([]).unwrap();

        assert_eq!(session.last_sent_time(), sent);
        assert_eq!(session.last_active_time(), sent);
        assert_eq!(
            session.try_send([]).unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        server.shutdown().await;
    }

    #[tokio::test]
    async fn the_container_refuses_a_session_cancelled_before_publication() {
        let (sender, mut receiver) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(LineFilter::default)
            .require_handshake()
            .on_package(move |session, _| {
                session.close(CloseReason::Rejected);
                sender.send(session).unwrap();
                std::future::ready(Ok(()))
            })
            .build()
            .unwrap();
        server.start().unwrap();
        let stream = tokio::io::join(&b"deny\r\n"[..], tokio::io::sink());
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        let session = tokio::time::timeout(Duration::from_secs(1), receiver.recv())
            .await
            .unwrap()
            .unwrap();
        server.shutdown().await;

        let container = SessionContainer::default();
        let added = container.try_add(&session);

        assert!(!added);
        assert_eq!(container.count(), 0);
        assert!(!session.inner.connected.load(Ordering::Acquire));
    }

    #[tokio::test]
    async fn encoded_activity_is_visible_before_the_queue_unlocks() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(LineFilter::default)
            .on_started(move |info| {
                tx.send(info).unwrap();
                std::future::ready(())
            })
            .build()
            .unwrap();
        server.start_async().await.unwrap();
        let info = rx.recv().await.unwrap();

        for connection in [
            ConnectionInfo::default(),
            ConnectionInfo::default().with_datagram_limit(3),
        ] {
            let datagram = connection.datagram_limit.is_some();
            let session = Session::new(
                1,
                connection,
                (),
                true,
                CancellationToken::new(),
                info.clone(),
            );
            let clock = &session.inner.last_sent_ms;
            // A sentinel distinguishes a write in the first millisecond from no write.
            clock.store(u64::MAX, Ordering::Relaxed);
            let mut batch = BytesMut::new();
            session.track_write::<io::Error>(|buf| {
                buf.extend_from_slice(b"one");
                Ok(())
            })(&mut batch)
            .unwrap();
            assert_ne!(clock.load(Ordering::Relaxed), u64::MAX);

            session.try_send(b"ok").unwrap();
            clock.store(u64::MAX, Ordering::Relaxed);
            session.try_send_with::<io::Error>(|_| Ok(())).unwrap();
            let failed = session
                .send_with(|buf| {
                    buf.extend_from_slice(b"x");
                    Err(io::Error::other("encoding failed"))
                })
                .await;
            assert!(failed.is_err());
            let panicked = catch_unwind(AssertUnwindSafe(|| {
                session.try_send_with::<io::Error>(|buf| {
                    buf.extend_from_slice(b"x");
                    panic!("encoding panicked");
                })
            }));
            assert!(panicked.is_err());
            if datagram {
                let oversized = |buf: &mut BytesMut| {
                    buf.extend_from_slice(b"over");
                    Ok::<_, io::Error>(())
                };
                let error = session.try_send_with(oversized).unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
                let error = session.send_with(oversized).await.unwrap_err();
                assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
            }
            assert_eq!(clock.load(Ordering::Relaxed), u64::MAX);

            let encode = |buf: &mut BytesMut| {
                buf.extend_from_slice(b"abc");
                Ok::<_, io::Error>(())
            };
            session.try_send_with(encode).unwrap();
            assert_ne!(clock.load(Ordering::Relaxed), u64::MAX);
            clock.store(u64::MAX, Ordering::Relaxed);
            session.send_with(encode).await.unwrap();
            assert_ne!(clock.load(Ordering::Relaxed), u64::MAX);
            session.close_send_queue();
            let mut written = Vec::new();
            session
                .inner
                .send_queue
                .run_writer(&mut written, None)
                .await
                .unwrap();
            assert_eq!(written, b"okabcabc");
        }
        server.shutdown().await;
    }

    #[tokio::test]
    async fn recent_now_is_reused_only_during_the_first_synchronous_poll() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(LineFilter::default)
            .on_started(move |info| {
                tx.send(info).unwrap();
                std::future::ready(())
            })
            .build()
            .unwrap();
        server.start_async().await.unwrap();
        let info = rx.recv().await.unwrap();

        let session = Session::new(
            1,
            ConnectionInfo::default(),
            (),
            true,
            CancellationToken::new(),
            info.clone(),
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
        let received = session.inner.started_at + Duration::from_millis(7);
        let key = session.recent_key();

        // Cross-session broadcast during Session 1's first poll must use real wall-clock time
        // for Session 2 (even when Session 2 connected after Session 1's `received` instant).
        let newer = Session::new(
            2,
            ConnectionInfo::default(),
            (),
            true,
            CancellationToken::new(),
            info,
        );
        tokio::time::sleep(Duration::from_millis(10)).await;

        crate::server::handle_with_limit(Duration::from_secs(1), Some(received), key, || async {
            session.send(b"sync").await?;
            newer.try_send(b"broadcast")?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(session.inner.last_sent_ms.load(Ordering::Relaxed), 7);
        assert!(newer.inner.last_sent_ms.load(Ordering::Relaxed) >= 5);
        assert!(RECENT_NOW.get().is_none());

        // An off-task send at a later timestamp must never be regressed by a first-poll reuse.
        session.inner.last_sent_ms.store(30, Ordering::Relaxed);
        crate::server::handle_with_limit(Duration::from_secs(1), Some(received), key, || async {
            session.try_send(b"monotonic")?;
            Ok(())
        })
        .await
        .unwrap();
        assert_eq!(session.inner.last_sent_ms.load(Ordering::Relaxed), 30);

        crate::server::handle_with_limit(Duration::from_secs(1), Some(received), key, || async {
            tokio::task::yield_now().await;
            session.send(b"after_yield").await?;
            Ok(())
        })
        .await
        .unwrap();
        assert!(session.inner.last_sent_ms.load(Ordering::Relaxed) >= 35);
        assert!(RECENT_NOW.get().is_none());

        let panicked = crate::server::handle_with_limit(
            Duration::from_secs(1),
            Some(received),
            key,
            || async {
                panic!("boom");
            },
        )
        .await;
        assert!(panicked.is_err());
        assert!(RECENT_NOW.get().is_none());

        server.shutdown().await;
    }

    #[tokio::test]
    async fn lock_free_is_closed_tracks_close_detach_and_server_shutdown() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(LineFilter::default)
            .on_started(move |info| {
                tx.send(info).unwrap();
                std::future::ready(())
            })
            .build()
            .unwrap();
        server.start_async().await.unwrap();
        let info = rx.recv().await.unwrap();

        let local = Session::new(
            1,
            ConnectionInfo::default(),
            (),
            true,
            CancellationToken::new(),
            info.clone(),
        );
        assert!(!local.is_closed());
        assert_eq!(local.status(), SessionStatus::Connecting);
        local.close(CloseReason::LocalClosed);
        assert!(local.is_closed());
        assert_eq!(local.status(), SessionStatus::Closing);

        let detached = Session::new(
            2,
            ConnectionInfo::default(),
            (),
            true,
            CancellationToken::new(),
            info.clone(),
        );
        let _handover = detached.detach().unwrap();
        assert!(detached.is_closed());
        assert_eq!(detached.status(), SessionStatus::Closing);

        let server_bound = Session::new(
            3,
            ConnectionInfo::default(),
            (),
            true,
            CancellationToken::new(),
            info,
        );
        assert!(!server_bound.is_closed());
        server.shutdown().await;
        assert!(server_bound.is_closed());
        assert_eq!(server_bound.status(), SessionStatus::Closing);
    }
}
