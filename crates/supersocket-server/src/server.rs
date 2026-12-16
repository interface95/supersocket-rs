use std::{
    any::{Any, TypeId},
    borrow::Borrow,
    collections::HashMap,
    fmt,
    future::{Future, poll_fn},
    io,
    net::SocketAddr,
    pin::pin,
    sync::{
        Arc, Mutex, OnceLock, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    task::Poll,
    time::{Duration, Instant},
};

use supersocket_connection::{Stream, catch_panic, catch_panic_sync};
use supersocket_proto::PipelineFilter;
use tokio::{
    net::{TcpListener, TcpSocket, TcpStream},
    runtime::Handle,
    sync::{Semaphore, watch},
};
use tokio_util::{
    sync::{CancellationToken, DropGuard},
    task::{TaskTracker, task_tracker::TrackedFuture},
};

use crate::{
    BoxError, BoxFuture, Error, HandlerResult, connection,
    connection_factory::{ConnectionFactory, ListenerSetup},
    filter_factory::{FilterContext, FilterFactory},
    handoff::{self, WorkerHandoff},
    layer::{DynStreamLayer, StreamLayer},
    listener::{DynListener, ListenAddr, Listener, ListenerFactory},
    middleware::{DynMiddleware, Middleware},
    options::{ListenOptions, ServerOptions, checked_deadline},
    scheduler::{DynPackageHandlingScheduler, PackageHandlingScheduler},
    session::{CloseReason, ConnectionInfo, Session, SessionContainer, SessionState, SessionStore},
    worker_pool::{Lease, WorkerPool},
};

mod admission;
#[cfg(feature = "config")]
pub(crate) use admission::Admission;
pub(crate) use admission::Permit;

#[cfg(feature = "config")]
mod hosted;
#[cfg(feature = "config")]
pub(crate) use hosted::SharedListeners;

/// Information about a server, available to every session through [`Session::server`].
pub struct ServerInfo<S = ()> {
    lifecycle: Mutex<Lifecycle>,
    accepting: CancellationToken,
    shutting_down: AtomicBool,
    options: Arc<ServerOptions>,
    #[cfg(feature = "config")]
    live: Option<watch::Sender<Arc<ServerOptions>>>,
    sessions: SessionContainer<S>,
    services: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
}

impl<S> ServerInfo<S> {
    /// Where the server is in its life.
    pub fn status(&self) -> ServerStatus {
        match *self.lifecycle.lock().unwrap() {
            Lifecycle::Idle(_) => ServerStatus::Idle,
            Lifecycle::Starting => ServerStatus::Starting,
            Lifecycle::Running if self.accepting.is_cancelled() => ServerStatus::Draining,
            Lifecycle::Running => ServerStatus::Running,
            Lifecycle::Stopping { .. } | Lifecycle::Finalizing => ServerStatus::Stopping,
            Lifecycle::Stopped => ServerStatus::Stopped,
        }
    }

    /// Name of the server.
    pub fn name(&self) -> &str {
        &self.options.name
    }

    /// Options this instance was built with, including its original listener settings.
    /// Use [`current_options`](Self::current_options) for updated runtime settings.
    pub fn options(&self) -> &ServerOptions {
        &self.options
    }

    /// A snapshot of the latest committed options for this service. A retained snapshot
    /// does not change. Call again to see later updates, including on an existing session.
    /// Listener and handshake settings describe new connections and cannot change a
    /// transport or protocol already negotiated. Standalone servers keep their initial options.
    pub fn current_options(&self) -> Arc<ServerOptions> {
        #[cfg(feature = "config")]
        if let Some(live) = &self.live {
            return live.borrow().clone();
        }

        self.options.clone()
    }

    pub(crate) fn watch_options(&self) -> Option<watch::Receiver<Arc<ServerOptions>>> {
        #[cfg(feature = "config")]
        if let Some(live) = &self.live {
            return Some(live.subscribe());
        }

        None
    }

    /// The connected sessions.
    pub fn sessions(&self) -> &SessionContainer<S> {
        &self.sessions
    }

    /// Number of connected sessions.
    pub fn session_count(&self) -> usize {
        self.sessions.count()
    }

    /// The service of type `T` registered with [`ServerBuilder::service`].
    pub fn service<T: Any>(&self) -> Option<&T> {
        self.services
            .get(&TypeId::of::<T>())
            .and_then(|service| service.downcast_ref())
    }

    #[inline]
    pub(crate) fn is_shutting_down(&self) -> bool {
        self.shutting_down.load(Ordering::Acquire)
    }
}

impl<S> fmt::Debug for ServerInfo<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerInfo")
            .field("name", &self.options.name)
            .field("sessions", &self.sessions.count())
            .finish_non_exhaustive()
    }
}

/// Why handling a package failed, passed to the handler set with [`ServerBuilder::on_error`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum PackageError {
    /// The handler returned an error.
    #[error("package handler failed: {0}")]
    Handler(#[source] BoxError),
    /// The handler did not finish within the package handling timeout.
    #[error("package handling timed out after {0:?}")]
    Timeout(Duration),
    /// The handler panicked; the value is the panic message.
    #[error("package handler panicked: {0}")]
    Panicked(String),
}

/// What to do with a session after handling one of its packages failed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ErrorAction {
    /// Keep the session and go on with its next package.
    Continue,
    /// Close the session with [`CloseReason::ApplicationError`].
    Close,
}

/// Handles the packages of every session, like SuperSocket's `IPackageHandler`. Closures passed to
/// [`ServerBuilder::on_package`] cover most needs; implement this for a handler that is a type,
/// such as a protocol layer, and register it with [`ServerBuilder::package_handler`].
///
/// ```
/// use supersocket_proto::{LineFilter, TextPackage};
/// use supersocket_server::{CloseReason, HandlerResult, PackageHandler, Server, Session};
///
/// struct Echo;
///
/// impl PackageHandler<TextPackage> for Echo {
///     async fn handle(&self, session: &Session, package: TextPackage) -> HandlerResult {
///         session.send(format!("{}\r\n", package.text)).await?;
///         Ok(())
///     }
///
///     async fn closing(&self, session: &Session, _reason: CloseReason) {
///         let _ = session.send("bye\r\n").await;
///     }
/// }
///
/// let builder = Server::builder(LineFilter::default).package_handler(Echo);
/// ```
pub trait PackageHandler<P, S = ()>: Send + Sync + 'static {
    /// Handles one package of `session`. Errors and panics go to the handler set with
    /// [`ServerBuilder::on_error`], and the call is cut off after the package handling timeout.
    fn handle(
        &self,
        session: &Session<S>,
        package: P,
    ) -> impl Future<Output = HandlerResult> + Send;

    /// Runs when a connected session is closing, after its last package was handled and before
    /// the data still queued is sent, so a protocol can queue a goodbye message such as a
    /// WebSocket close frame. Limited by the close timeout.
    fn closing(
        &self,
        _session: &Session<S>,
        _reason: CloseReason,
    ) -> impl Future<Output = ()> + Send {
        async {}
    }
}

/// The dispatcher can return a command's future directly. The caller owns the time limit and
/// panic boundary, including synchronous work done while constructing the future.
pub(crate) trait DynPackageHandler<P, S>: Send + Sync {
    fn handle<'a>(&'a self, session: &'a Session<S>, package: P) -> BoxFuture<'a, HandlerResult>;

    /// The [`PackageHandler::closing`] hook, if the handler has one.
    fn closing<'a>(
        &'a self,
        _session: &'a Session<S>,
        _reason: CloseReason,
    ) -> Option<BoxFuture<'a, ()>> {
        None
    }
}

/// Runs the future `start` creates, with a time limit, turning panics into errors. The limit
/// counts from `received`, when the package's data was read, if the caller knows it.
pub(crate) async fn handle_with_limit<Fut>(
    limit: Duration,
    received: Option<Instant>,
    session_key: usize,
    start: impl FnOnce() -> Fut,
) -> Result<(), PackageError>
where
    Fut: Future<Output = HandlerResult>,
{
    // Keep one copy of the handler future in each connection task. The panic
    // boundary only needs a pinned borrow while the handler is being polled.
    let handling = std::pin::pin!(async {
        // Synchronous work counts toward the limit, from `received` or from before the
        // handler's future is constructed. Most handlers finish on their first poll and,
        // given `received`, never read the clock.
        let started = received.unwrap_or_else(Instant::now);
        let mut future = std::pin::pin!({
            let _recent = crate::session::RecentNowGuard::enter(session_key, received);
            start()
        });
        let first = std::future::poll_fn(|cx| {
            let _recent = crate::session::RecentNowGuard::enter(session_key, received);
            std::task::Poll::Ready(future.as_mut().poll(cx))
        })
        .await;
        if let std::task::Poll::Ready(result) = first {
            return Ok(result);
        }

        // timeout_at polls the handler first. An expired handler must not get another poll.
        let remaining = limit.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            return Err(());
        }

        // `received` is a std instant, but the wait uses Tokio's clock, which a paused test
        // clock controls. Converting one into the other would mix real and paused time. Under a
        // paused clock, synchronous work before the first yield is thus measured in real time,
        // and only the wait after it in paused time.
        let deadline = checked_deadline(tokio::time::Instant::now(), remaining).ok_or(())?;
        tokio::time::timeout_at(deadline, future)
            .await
            .map_err(|_| ())
    });
    let handled = catch_panic(handling).await;
    match handled {
        Ok(Ok(Ok(()))) => Ok(()),
        Ok(Ok(Err(error))) => Err(PackageError::Handler(error)),
        // Dropping the handler's future cancels it at its current await point.
        Ok(Err(_)) => Err(PackageError::Timeout(limit)),
        Err(panic) => Err(PackageError::Panicked(panic)),
    }
}

/// Runs a [`PackageHandler`] registered with [`ServerBuilder::package_handler`].
struct TypedHandler<H>(H);

impl<P, S, H> DynPackageHandler<P, S> for TypedHandler<H>
where
    P: Send + 'static,
    S: SessionState,
    H: PackageHandler<P, S>,
{
    fn handle<'a>(&'a self, session: &'a Session<S>, package: P) -> BoxFuture<'a, HandlerResult> {
        Box::pin(self.0.handle(session, package))
    }

    fn closing<'a>(
        &'a self,
        session: &'a Session<S>,
        reason: CloseReason,
    ) -> Option<BoxFuture<'a, ()>> {
        // Construct the user's future inside the caller's panic boundary as well.
        Some(Box::pin(
            async move { self.0.closing(session, reason).await },
        ))
    }
}

struct FnHandler<F>(F);

impl<P, S, F, Fut> DynPackageHandler<P, S> for FnHandler<F>
where
    P: Send + 'static,
    S: SessionState,
    F: Fn(Session<S>, P) -> Fut + Send + Sync,
    Fut: Future<Output = HandlerResult> + Send + 'static,
{
    fn handle<'a>(&'a self, session: &'a Session<S>, package: P) -> BoxFuture<'a, HandlerResult> {
        Box::pin((self.0)(session.clone(), package))
    }
}

type ConnectedHandler<S> = Arc<dyn Fn(Session<S>) -> BoxFuture<'static, ()> + Send + Sync>;
type ClosedHandler<S> =
    Arc<dyn Fn(Session<S>, CloseReason) -> BoxFuture<'static, ()> + Send + Sync>;
pub(crate) type RequestErrorHandler<S> =
    Box<dyn FnOnce(Session<S>, PackageError) -> BoxFuture<'static, ErrorAction> + Send>;

type CaptureErrorContext<P, S> = Box<dyn Fn(&P) -> RequestErrorHandler<S> + Send + Sync>;

pub(crate) enum ErrorHandler<P, S> {
    Plain(Box<dyn Fn(Session<S>, PackageError) -> BoxFuture<'static, ErrorAction> + Send + Sync>),
    WithContext(CaptureErrorContext<P, S>),
}

type LifecycleHook<S> = Box<dyn Fn(Arc<ServerInfo<S>>) -> BoxFuture<'static, ()> + Send + Sync>;

async fn run_hooks<'a, S: SessionState>(
    hooks: impl Iterator<Item = &'a LifecycleHook<S>>,
    info: &Arc<ServerInfo<S>>,
) {
    for hook in hooks {
        if let Err(panic) = catch_panic(async { hook(info.clone()).await }).await {
            tracing::error!(%panic, "server lifecycle callback panicked");
        }
    }
}

type SocketConfigurator = Box<dyn Fn(&TcpStream) + Send + Sync>;
type AcceptHook = Box<dyn Fn(&ConnectionInfo) -> bool + Send + Sync>;
type SessionFactory<S> = Arc<dyn Fn(&ConnectionInfo) -> S + Send + Sync>;

/// Builds a [`Server`]. Created by [`Server::builder`].
pub struct ServerBuilder<P, S = ()> {
    filter_factory: Box<dyn FilterFactory<P>>,
    options: ServerOptions,
    services: HashMap<TypeId, Box<dyn Any + Send + Sync>>,
    package_handler: Option<Box<dyn DynPackageHandler<P, S>>>,
    on_connected: Option<ConnectedHandler<S>>,
    on_closed: Option<ClosedHandler<S>>,
    on_error: Option<ErrorHandler<P, S>>,
    on_started: Vec<LifecycleHook<S>>,
    on_shutdown: Vec<LifecycleHook<S>>,
    middlewares: Vec<Box<dyn DynMiddleware<S>>>,
    handshake_required: bool,
    configure_socket: Option<SocketConfigurator>,
    on_accept: Option<AcceptHook>,
    setup: ListenerSetup,
    listener_setups: HashMap<usize, (ListenOptions, ListenerSetup)>,
    session_factory: SessionFactory<S>,
    sessions: Option<SessionContainer<S>>,
    scheduler: Option<Box<dyn DynPackageHandlingScheduler<P, S>>>,
    /// Listeners of other transports, besides those in the options.
    listeners: Vec<ListenerRegistration>,
    worker_pool: Option<WorkerPool>,
    worker_handoff: WorkerHandoff,
}

impl<P: Send + 'static> ServerBuilder<P> {
    /// Uses `S` as the per-session state, created with `Default` for each session.
    ///
    /// # Panics
    ///
    /// Handlers, commands, middleware, session stores and schedulers depend on the session
    /// type. Call this before registering any of them.
    pub fn session<S: SessionState + Default>(self) -> ServerBuilder<P, S> {
        self.session_with(|_| S::default())
    }

    /// Uses `S` as the per-session state, created by `factory` for each session from where its
    /// connection comes from: the addresses, the PROXY protocol header or the TLS client
    /// certificate. Like [`session`](Self::session), this must be called before handlers,
    /// commands or middleware are registered.
    ///
    /// # Panics
    ///
    /// Panics if a handler, commands, middleware, session store or scheduler was registered already.
    pub fn session_with<S: SessionState>(
        self,
        factory: impl Fn(&ConnectionInfo) -> S + Send + Sync + 'static,
    ) -> ServerBuilder<P, S> {
        assert!(
            self.package_handler.is_none()
                && self.on_connected.is_none()
                && self.on_closed.is_none()
                && self.on_error.is_none()
                && self.on_started.is_empty()
                && self.on_shutdown.is_empty()
                && self.middlewares.is_empty()
                && self.sessions.is_none()
                && self.scheduler.is_none(),
            "choose the session state before registering handlers, commands, middleware, stores or schedulers"
        );
        ServerBuilder {
            filter_factory: self.filter_factory,
            options: self.options,
            services: self.services,
            package_handler: None,
            on_connected: None,
            on_closed: None,
            on_error: None,
            on_started: Vec::new(),
            on_shutdown: Vec::new(),
            middlewares: Vec::new(),
            handshake_required: self.handshake_required,
            configure_socket: self.configure_socket,
            on_accept: self.on_accept,
            setup: self.setup,
            listener_setups: self.listener_setups,
            session_factory: Arc::new(factory),
            sessions: None,
            scheduler: None,
            listeners: self.listeners,
            worker_pool: self.worker_pool,
            worker_handoff: self.worker_handoff,
        }
    }
}

impl<P: Send + 'static, S: SessionState> ServerBuilder<P, S> {
    /// Replaces the in-memory store behind [`ServerInfo::sessions`]. Register this after
    /// choosing the session state. The server retains ownership of the session lifecycle.
    pub fn session_store(mut self, store: impl SessionStore<S> + 'static) -> Self {
        self.sessions = Some(SessionContainer::with_store(store));
        self
    }

    /// Schedules application packages across sessions. Handshake packets are always
    /// processed serially, outside the scheduler. The per-session concurrency limit
    /// and package handling timeout still apply.
    pub fn package_handling_scheduler(
        mut self,
        scheduler: impl PackageHandlingScheduler<P, S>,
    ) -> Self {
        self.scheduler = Some(Box::new(scheduler));
        self
    }

    /// Handles every package. Packages of a session are handled one at a time unless
    /// [`PackageHandling::Concurrent`](crate::PackageHandling::Concurrent) is configured.
    pub fn on_package<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(Session<S>, P) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.set_package_handler(Box::new(FnHandler(handler)))
    }

    /// Handles every package with `handler`, for handlers that are types rather than closures.
    pub fn package_handler(self, handler: impl PackageHandler<P, S>) -> Self {
        self.set_package_handler(Box::new(TypedHandler(handler)))
    }

    pub(crate) fn set_package_handler(mut self, handler: Box<dyn DynPackageHandler<P, S>>) -> Self {
        self.package_handler = Some(handler);
        self
    }

    /// Requires every session to complete a handshake before it counts as connected, like
    /// SuperSocket's `IHandshakeRequiredSession`. Protocols such as WebSocket use it.
    ///
    /// Until the package handler calls [`Session::complete_handshake`], the session is not in the
    /// session container, so broadcasts skip it, its connected handlers have not run and its
    /// packages are handled one at a time. A session that does not complete the handshake within
    /// [`handshake_timeout`](ServerOptions::handshake_timeout) is closed with
    /// [`CloseReason::Timeout`]. The closed handlers run only for sessions that completed it;
    /// middleware sees every session.
    pub fn require_handshake(mut self) -> Self {
        self.handshake_required = true;
        self
    }

    /// Runs when a session connects, after [`SessionState::on_connected`].
    /// The callback is skipped or cancelled if the session starts closing.
    pub fn on_connected<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Session<S>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.on_connected = Some(Arc::new(move |session| Box::pin(handler(session))));
        self
    }

    /// Runs after a session closed, after [`SessionState::on_closed`].
    pub fn on_closed<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Session<S>, CloseReason) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.on_closed = Some(Arc::new(move |session, reason| {
            Box::pin(handler(session, reason))
        }));
        self
    }

    /// Decides what happens when handling a package fails or times out. Without it the error is
    /// logged and the session continues.
    /// Closing skips or cancels the callback. Once reads end, concurrent error callbacks
    /// can still send an immediate reply but cannot hold up the drain. A pending callback
    /// has its own [package handling timeout](ServerOptions::package_handling_timeout).
    /// Exceeding it closes the session with [`CloseReason::Timeout`].
    pub fn on_error<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Session<S>, PackageError) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ErrorAction> + Send + 'static,
    {
        self.on_error = Some(ErrorHandler::Plain(Box::new(move |session, error| {
            Box::pin(handler(session, error))
        })));
        self
    }

    /// Captures just the metadata needed by an error handler before the request is
    /// moved into its scheduler or handler. Each invocation owns its own context,
    /// including on timeout and panic. The package does not have to implement Clone.
    ///
    /// Replaces any previous error handler. The extractor must be quick. A panic
    /// while extracting metadata closes that session with an internal error.
    pub fn on_error_with_context<C, F, Fut>(
        mut self,
        extract: impl Fn(&P) -> C + Send + Sync + 'static,
        handler: F,
    ) -> Self
    where
        C: Send + 'static,
        F: Fn(Session<S>, PackageError, C) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ErrorAction> + Send + 'static,
    {
        let handler = Arc::new(handler);
        self.on_error = Some(ErrorHandler::WithContext(Box::new(move |package| {
            let context = extract(package);
            let handler = handler.clone();
            Box::new(move |session, error| Box::pin(handler(session, error, context)))
        })));
        self
    }

    /// Runs in registration order after binding. Use [`Server::start_async`] to wait for these
    /// callbacks. During initial startup the listeners already accept connections. When a host
    /// adds or replaces instances, their listeners wait for all startup callbacks in that
    /// update to complete. Avoid waiting for a response from those listeners in a callback.
    /// Shutdown cancels a pending startup callback. Panics are logged and isolated.
    pub fn on_started<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(Arc<ServerInfo<S>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.on_started
            .push(Box::new(move |info| Box::pin(callback(info))));
        self
    }

    /// Registers asynchronous cleanup after connections and middleware stop.
    /// Hooks run once, in reverse order, only if startup succeeded. All callers
    /// of [`Server::shutdown`] wait for them. A hook can join background work;
    /// bound its duration as needed and do not await shutdown of the same server.
    pub fn on_shutdown<F, Fut>(mut self, callback: F) -> Self
    where
        F: Fn(Arc<ServerInfo<S>>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.on_shutdown
            .push(Box::new(move |info| Box::pin(callback(info))));
        self
    }

    /// Adds a middleware.
    pub fn middleware(mut self, middleware: impl Middleware<S>) -> Self {
        self.middlewares.push(Box::new(middleware));
        self
    }

    /// Runs `configure` on every accepted TCP connection, after the listener's own settings, for
    /// socket options that [`ListenOptions`] does not cover, for example through
    /// `socket2::SockRef::from(stream)`. Errors are the closure's to handle.
    pub fn configure_socket(
        mut self,
        configure: impl Fn(&TcpStream) + Send + Sync + 'static,
    ) -> Self {
        self.configure_socket = Some(Box::new(configure));
        self
    }

    /// Wraps the stream of every connection with `layer`, after any TLS handshake. Layers wrap in
    /// the order they were added, so the first one added is closest to the socket.
    pub fn stream_layer(mut self, layer: impl StreamLayer) -> Self {
        self.setup = self.setup.stream_layer(layer);
        self
    }

    /// Creates the reader and writer after all stream layers, including for custom
    /// listeners and [`Server::serve_connection`]. A listener-specific factory takes precedence.
    pub fn connection_factory(mut self, factory: impl ConnectionFactory) -> Self {
        self.setup = self.setup.connection_factory(factory);
        self
    }

    /// Runs the connections this server accepts on the workers of `pool` instead of the runtime
    /// that called [`Server::start`]: each TCP or Unix connection is assigned to one worker in
    /// turn and stays there. The sessions of all workers share this server's session container,
    /// connection limit and shutdown. Connections from custom listeners and
    /// [`Server::serve_connection`] run on the runtime that called [`Server::start`]; a stream
    /// that is handed over keeps the I/O driver of the runtime it was created on. See
    /// [`WorkerPool`] for what running on a worker means for handlers. Several servers may share
    /// a pool; a server never shuts it down.
    ///
    /// [`Server::start`] fails with [`Error::WorkerPool`] and starts nothing if the pool is
    /// closed or has failed. A started server keeps the pool's threads alive until its shutdown
    /// has finished. So does each half of a connection on a worker that was taken over with
    /// [`Session::detach`], until it is dropped.
    ///
    /// If a worker thread dies, the server shuts down. The sessions that ran on that worker are
    /// removed from the container, but their tasks are dropped rather than finished, so
    /// [`Middleware::unregister_session`], [`SessionState::on_closed`] and
    /// [`on_closed`](Self::on_closed) do not run for them.
    ///
    /// The runtime that calls [`Server::start`] runs the accept loops and finishes the shutdown,
    /// so it must outlive the server. If it is dropped while the server runs, the server closes
    /// its sessions, and [`Middleware::shutdown`] and [`on_shutdown`](Self::on_shutdown) may not
    /// run.
    ///
    /// Do not pause Tokio's clock on that runtime (`tokio::time::pause` in tests): the workers
    /// keep the real clock, so the deadlines computed for their connections no longer match.
    pub fn worker_pool(mut self, pool: WorkerPool) -> Self {
        self.worker_pool = Some(pool);
        self
    }

    /// Chooses how accepted sockets reach a worker. Unstable: for benchmarks and tests.
    #[doc(hidden)]
    pub fn worker_handoff(mut self, handoff: WorkerHandoff) -> Self {
        self.worker_handoff = handoff;
        self
    }

    /// Decides whether to serve a connection, before any TLS handshake and before it costs
    /// anything else: for bans and limits by address. It runs after the PROXY protocol header,
    /// so `remote_addr` is the client's. Returning `false` drops the connection. It must not
    /// block; for decisions that take time, use a [`Middleware`].
    pub fn on_accept(
        mut self,
        accept: impl Fn(&ConnectionInfo) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.on_accept = Some(Box::new(accept));
        self
    }

    /// Listens on `address` with plain TCP: a socket address such as `"0.0.0.0:4040"`, or a host
    /// name such as `"localhost:4040"`, which is resolved when the server is built. Use
    /// [`configure`](Self::configure) for TLS or other listener settings.
    pub fn listen(mut self, address: impl ToString) -> Self {
        self.options
            .listeners
            .push(ListenOptions::new(address.to_string()));
        self
    }

    /// Adds a TCP listener with its own stream layers and optional connection factory.
    /// Layers run after TLS and all server-wide layers. Two port-zero registrations
    /// have independent settings even when their address strings are identical.
    ///
    /// The setup belongs to this position in the listener list. [`configure`](Self::configure)
    /// may change other options such as TLS. Removing the position or changing the address
    /// at that position makes [`build`](Self::build) fail.
    pub fn listen_with(
        mut self,
        address: impl ToString,
        setup: impl FnOnce(ListenerSetup) -> ListenerSetup,
    ) -> Self {
        let options = ListenOptions::new(address.to_string());
        self.listener_setups.insert(
            self.options.listeners.len(),
            (options.clone(), setup(ListenerSetup::default())),
        );
        self.options.listeners.push(options);
        self
    }

    /// Configures the connection setup of each TCP or Unix listener already in the
    /// options, in order. This also works for options loaded from a configuration file.
    /// The closure receives any layers and factory already added by [`listen_with`](Self::listen_with).
    pub fn configure_listeners(
        mut self,
        mut configure: impl FnMut(&ListenOptions, ListenerSetup) -> ListenerSetup,
    ) -> Self {
        for (index, options) in self.options.listeners.iter().enumerate() {
            let (original, setup) = self
                .listener_setups
                .remove(&index)
                .unwrap_or_else(|| (options.clone(), ListenerSetup::default()));
            let setup = configure(options, setup);
            if !setup.is_empty() {
                self.listener_setups.insert(index, (original, setup));
            }
        }

        self
    }

    /// Listens on the Unix domain socket at `path`, on Unix; see [`ListenOptions::unix`].
    pub fn listen_unix(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.options.listeners.push(ListenOptions::unix(path));
        self
    }

    /// Accepts connections from a listener of your own, for transports that the TCP and Unix
    /// socket listeners of the options do not cover; see [`Listener`]. Its connections are served
    /// like the others, and [`Server::stop_accepting`] stops it.
    pub fn listener(mut self, listener: impl Listener) -> Self {
        self.listeners
            .push(ListenerRegistration::Bound(Box::new(listener)));
        self
    }

    /// Binds a custom listener when [`Server::start`] runs, before middleware starts. Accepts
    /// a [`ListenerFactory`] or a closure returning an [`io::Result`] of a listener.
    ///
    /// If startup fails, the server drops listeners created by factories and keeps those
    /// registered with [`Self::listener`]. A retry calls the factories again.
    pub fn listener_factory(self, factory: impl ListenerFactory) -> Self {
        self.listener_factory_with(move |_| factory.bind(), |setup| setup)
    }

    /// Binds a custom listener using the final validated options at each start attempt.
    /// The local layers run after global layers. A local connection factory overrides
    /// the global factory for this listener only. This is separate from the TCP and
    /// Unix endpoints in [`ServerOptions::listeners`].
    pub fn listener_factory_with<L: Listener>(
        mut self,
        bind: impl Fn(&ServerOptions) -> io::Result<L> + Send + Sync + 'static,
        configure: impl FnOnce(ListenerSetup) -> ListenerSetup,
    ) -> Self {
        let setup = configure(ListenerSetup::default());
        self.listeners.push(ListenerRegistration::Factory {
            bind: Box::new(move |options| Ok(Box::new(bind(options)?))),
            setup: (!setup.is_empty()).then(|| Arc::new(setup)),
        });
        self
    }

    /// Changes the options in place.
    pub fn configure(mut self, configure: impl FnOnce(&mut ServerOptions)) -> Self {
        configure(&mut self.options);
        self
    }

    /// Replaces the options, including any previous [`listen_with`](Self::listen_with)
    /// registrations, for example with ones loaded from a config file.
    pub fn options(mut self, options: ServerOptions) -> Self {
        self.listener_setups.clear();
        self.options = options;
        self
    }

    /// Registers a shared service that handlers reach through [`ServerInfo::service`].
    pub fn service<T: Any + Send + Sync>(mut self, service: T) -> Self {
        self.services.insert(TypeId::of::<T>(), Box::new(service));
        self
    }

    /// Checks the options and loads TLS certificates. A server without listeners only serves the
    /// connections handed to [`Server::serve_connection`] once it is started.
    pub fn build(mut self) -> Result<Server<P, S>, Error> {
        self.options.validate()?;
        for (&index, (original, _)) in &self.listener_setups {
            if self.options.listeners.get(index).is_none_or(|listener| {
                listener.path != original.path || listener.address != original.address
            }) {
                return Err(Error::InvalidOptions(format!(
                    "configured listener {index} was moved, removed or replaced"
                )));
            }
        }

        let endpoints = self
            .options
            .listeners
            .iter()
            .enumerate()
            .map(|(index, options)| {
                let setup = self
                    .listener_setups
                    .remove(&index)
                    .map(|(_, setup)| setup)
                    .unwrap_or_default();
                Endpoint::prepare(options, setup)
            })
            .collect::<Result<Vec<_>, _>>()?;
        let mut middlewares = self.middlewares;
        middlewares.sort_by_key(|middleware| middleware.order());
        let connection_limit = self
            .options
            .max_connections
            .map(|limit| Arc::new(Semaphore::new(limit)));
        Ok(Server {
            inner: Arc::new(ServerInner {
                info: Arc::new(ServerInfo {
                    lifecycle: Mutex::new(Lifecycle::Idle(self.listeners)),
                    accepting: CancellationToken::new(),
                    shutting_down: AtomicBool::new(false),
                    options: Arc::new(self.options),
                    #[cfg(feature = "config")]
                    live: None,
                    sessions: self.sessions.unwrap_or_default(),
                    services: self.services,
                }),
                filter_factory: self.filter_factory,
                package_handler: self.package_handler,
                on_connected: self.on_connected,
                on_closed: self.on_closed,
                on_error: self.on_error,
                on_started: self.on_started,
                on_shutdown: self.on_shutdown,
                ready: CancellationToken::new(),
                middlewares,
                handshake_required: self.handshake_required,
                configure_socket: self.configure_socket,
                on_accept: self.on_accept,
                setup: self.setup,
                scheduler: self.scheduler,
                session_factory: self.session_factory,
                endpoints,
                connection_limit: ConnectionLimit::Standalone(connection_limit),
                next_session_id: AtomicU64::new(1),
                stopped: CancellationToken::new(),
                shutdown: CancellationToken::new(),
                tracker: TaskTracker::new(),
                idle_scan: OnceLock::new(),
                uses_worker_pool: self.worker_pool.is_some(),
                worker_pool: Mutex::new(self.worker_pool),
                worker_handoff: self.worker_handoff,
                active_runtime: Mutex::new(None),
            }),
        })
    }
}

/// Where a server is in its life, like SuperSocket's `ServerState`; see [`Server::status`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ServerStatus {
    /// Built, not started.
    Idle,
    /// Binding listeners or starting middleware. Connections cannot be served yet.
    Starting,
    /// Accepting connections and serving sessions.
    Running,
    /// The listeners are closed after [`Server::stop_accepting`]; the sessions go on.
    Draining,
    /// Shutting down: the sessions are being closed.
    Stopping,
    /// Shut down.
    Stopped,
}

impl fmt::Display for ServerStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Idle => "idle",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Draining => "draining",
            Self::Stopping => "stopping",
            Self::Stopped => "stopped",
        })
    }
}

/// A socket server. Build one with [`Server::builder`].
pub struct Server<P, S = ()> {
    inner: Arc<ServerInner<P, S>>,
}

type BindListener = Box<dyn Fn(&ServerOptions) -> io::Result<Box<dyn DynListener>> + Send + Sync>;

enum ListenerRegistration {
    Bound(Box<dyn DynListener>),
    Factory {
        bind: BindListener,
        setup: Option<Arc<ListenerSetup>>,
    },
}

/// Admission and task registration must agree with shutdown about which work to wait for.
enum Lifecycle {
    Idle(Vec<ListenerRegistration>),
    Starting,
    Running,
    Stopping { started: bool },
    Finalizing,
    Stopped,
}

enum ConnectionLimit {
    Standalone(Option<Arc<Semaphore>>),
    #[cfg(feature = "config")]
    Hosted(Arc<Admission>),
}

struct ActiveRuntime {
    handle: Option<Handle>,
    lease: Option<Lease>,
    _supervisor_stop: Option<DropGuard>,
}

pub(crate) enum ConnectionTarget<'a> {
    Caller,
    Worker { pool: &'a WorkerPool, worker: usize },
}

pub(crate) struct ServerInner<P, S> {
    pub(crate) info: Arc<ServerInfo<S>>,
    pub(crate) filter_factory: Box<dyn FilterFactory<P>>,
    pub(crate) package_handler: Option<Box<dyn DynPackageHandler<P, S>>>,
    pub(crate) on_connected: Option<ConnectedHandler<S>>,
    pub(crate) on_closed: Option<ClosedHandler<S>>,
    pub(crate) on_error: Option<ErrorHandler<P, S>>,
    on_started: Vec<LifecycleHook<S>>,
    on_shutdown: Vec<LifecycleHook<S>>,
    pub(crate) middlewares: Vec<Box<dyn DynMiddleware<S>>>,
    pub(crate) handshake_required: bool,
    pub(crate) configure_socket: Option<SocketConfigurator>,
    pub(crate) on_accept: Option<AcceptHook>,
    pub(crate) setup: ListenerSetup,
    pub(crate) scheduler: Option<Box<dyn DynPackageHandlingScheduler<P, S>>>,
    pub(crate) session_factory: SessionFactory<S>,
    /// The listeners of the options: TCP and Unix sockets.
    endpoints: Vec<Arc<Endpoint>>,
    connection_limit: ConnectionLimit,
    next_session_id: AtomicU64,
    stopped: CancellationToken,
    ready: CancellationToken,
    pub(crate) shutdown: CancellationToken,
    pub(crate) tracker: TaskTracker,
    // The idle scanner must run while a replaced server drains, but cannot itself keep
    // the drain open. Shutdown waits for it separately before finalizing middleware.
    idle_scan: OnceLock<TaskTracker>,
    uses_worker_pool: bool,
    worker_pool: Mutex<Option<WorkerPool>>,
    worker_handoff: WorkerHandoff,
    active_runtime: Mutex<Option<ActiveRuntime>>,
}

impl<P, S> ServerInner<P, S> {
    pub(crate) fn cancel_shutdown(&self) {
        self.info.shutting_down.store(true, Ordering::SeqCst);
        self.shutdown.cancel();
    }

    pub(crate) fn clone_pool_lease(&self) -> Option<Lease> {
        self.active_runtime
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|active| active.lease.clone())
    }

    /// Keeps the workers alive for a `shutdown` caller while it is polled on one of them, and
    /// stops doing so once it is polled anywhere else. Returns `true` if the server has
    /// stopped, in which case nothing is left to wait for.
    ///
    /// Finishing a shutdown releases the server's own lease, which may stop the workers before
    /// a task on one of them that awaits the shutdown is polled again, so such a caller holds a
    /// lease of its own in `held`. A caller anywhere else must hold none: it does not depend on
    /// the workers, and a future that is kept but no longer polled must not keep them alive.
    ///
    /// The lease comes from the pool, not from the server's own lease, so it does not depend on
    /// what the server is doing: an idle server has no lease to share, a starting one keeps its
    /// own inside `start`, and either may be running by the time this caller shuts it down.
    /// `finish_shutdown` takes the pool handle and publishes `Stopped` under the lifecycle lock
    /// held here, so a caller on a worker either asks the pool or learns that the server has
    /// stopped. A start takes its lease under the same lock, before its startup token exists,
    /// and one that rolls back releases it under that lock after the token. So while a shutdown
    /// waits for the server's own work (a start, its tasks, finalization), the server holds a
    /// lease and a caller here gets one. The pool refuses once the workers have been told to
    /// stop, which takes a server without a lease: idle, or with a start that has failed. The
    /// one wait left there is for another caller that is finishing the shutdown, dropping the
    /// listeners of an idle server for instance, and nothing keeps this caller's task for it.
    /// This runs before every poll, because a future can be handed from one task to another
    /// between two polls.
    fn follow_shutdown_caller(&self, held: &mut Option<Lease>) -> bool {
        let released = {
            let lifecycle = self.info.lifecycle.lock().unwrap();
            if matches!(*lifecycle, Lifecycle::Stopped) {
                return true;
            }

            let pool = self.worker_pool.lock().unwrap();
            match pool.as_ref().filter(|pool| pool.current_worker().is_some()) {
                Some(pool) if held.is_none() => {
                    *held = pool.lease_on_worker();
                    None
                }
                Some(_) => None,
                None => held.take(),
            }
        };

        // Outside the locks: releasing a lease may stop the workers.
        drop(released);
        false
    }

    fn caller_runtime(&self) -> Option<Handle> {
        self.active_runtime
            .lock()
            .unwrap()
            .as_ref()
            .and_then(|active| active.handle.clone())
    }

    /// Dispatches an already tracked connection task. Callers that must register with
    /// `self.tracker` under the lifecycle lock track the future before releasing it and
    /// hand the tracked future here afterwards.
    pub(crate) fn spawn_connection<F>(&self, target: ConnectionTarget<'_>, task: TrackedFuture<F>)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        match target {
            ConnectionTarget::Caller => {
                if self.uses_worker_pool {
                    if let Some(runtime) = self.caller_runtime() {
                        runtime.spawn(task);
                        return;
                    }
                }

                tokio::spawn(task);
            }
            ConnectionTarget::Worker { pool, worker } => {
                if let Err(error) = pool.spawn_on(worker, task) {
                    tracing::warn!(
                        server = self.info.name(),
                        worker,
                        %error,
                        "dropping accepted connection because worker pool is unavailable"
                    );
                }
            }
        }
    }

    /// The first registered global layer is closest to the underlying transport.
    pub(crate) fn layers<'a>(
        &'a self,
        local: Option<&'a ListenerSetup>,
    ) -> impl Iterator<Item = &'a dyn DynStreamLayer> {
        std::iter::once(&self.setup)
            .chain(local)
            .flat_map(|setup| setup.layers.iter().map(Box::as_ref))
    }

    fn shutdown_middleware(&self, middleware: &dyn DynMiddleware<S>) {
        if let Err(panic) = catch_panic_sync(|| middleware.shutdown(&self.info)) {
            tracing::error!(%panic, "middleware shutdown panicked");
        }
    }
}

/// A listener of the options, prepared when the server is built and bound when it starts.
pub(crate) struct Endpoint {
    kind: EndpointKind,
    pub(crate) setup: ListenerSetup,
    pub(crate) options: ListenOptions,
    #[cfg(feature = "tls")]
    pub(crate) tls: Option<crate::tls::TlsListener>,
}

enum EndpointKind {
    Tcp(SocketAddr),
    #[cfg(unix)]
    Unix(std::path::PathBuf),
}

/// A bound listener of the options.
enum Bound {
    Tcp(TcpListener),
    /// The pathname may be reused by another listener before this one is dropped.
    #[cfg(unix)]
    Unix {
        listener: tokio::net::UnixListener,
        path: std::path::PathBuf,
        file_id: (u64, u64),
    },
}

#[cfg(unix)]
fn unix_socket_id(path: &std::path::Path) -> io::Result<(u64, u64)> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt};

    let metadata = std::fs::symlink_metadata(path)?;
    if !metadata.file_type().is_socket() {
        return Err(io::Error::new(
            io::ErrorKind::AlreadyExists,
            "the path exists and is not a socket",
        ));
    }

    Ok((metadata.dev(), metadata.ino()))
}

#[cfg(unix)]
fn remove_unix_socket(path: &std::path::Path, file_id: (u64, u64)) -> io::Result<()> {
    if unix_socket_id(path)? == file_id {
        std::fs::remove_file(path)?;
    }

    Ok(())
}

#[cfg(unix)]
impl Drop for Bound {
    fn drop(&mut self) {
        if let Self::Unix { path, file_id, .. } = self {
            if let Err(error) = remove_unix_socket(path, *file_id) {
                if error.kind() != io::ErrorKind::NotFound {
                    tracing::debug!(path = %path.display(), %error, "removing the socket file failed");
                }
            }
        }
    }
}

/// A connection accepted by a [`Bound`] listener.
enum Accepted {
    Tcp(TcpStream),
    #[cfg(unix)]
    Unix(tokio::net::UnixStream),
}

impl Bound {
    /// Accepts a connection. With `enter`, the accepted stream registers with the next worker
    /// of that pool instead of the runtime that polls this future, and that worker is returned.
    async fn accept(&self, enter: Option<&WorkerPool>) -> io::Result<(Accepted, Option<usize>)> {
        match (self, enter) {
            (Self::Tcp(listener), None) => listener
                .accept()
                .await
                .map(|(stream, _)| (Accepted::Tcp(stream), None)),
            (Self::Tcp(listener), Some(pool)) => handoff::accept_tcp_on_pool(listener, pool)
                .await
                .map(|(stream, _, worker)| (Accepted::Tcp(stream), Some(worker))),
            #[cfg(unix)]
            (Self::Unix { listener, .. }, None) => listener
                .accept()
                .await
                .map(|(stream, _)| (Accepted::Unix(stream), None)),
            #[cfg(unix)]
            (Self::Unix { listener, .. }, Some(pool)) => {
                handoff::accept_unix_on_pool(listener, pool)
                    .await
                    .map(|(stream, _, worker)| (Accepted::Unix(stream), Some(worker)))
            }
        }
    }

    fn local_addr(&self) -> io::Result<ListenAddr> {
        match self {
            Self::Tcp(listener) => listener.local_addr().map(ListenAddr::Tcp),
            #[cfg(unix)]
            Self::Unix { path, .. } => Ok(ListenAddr::Unix(path.clone())),
        }
    }
}

impl Endpoint {
    fn prepare(options: &ListenOptions, setup: ListenerSetup) -> Result<Arc<Self>, Error> {
        let kind = match &options.path {
            #[cfg(unix)]
            Some(path) => EndpointKind::Unix(path.clone()),
            #[cfg(not(unix))]
            Some(path) => {
                return Err(Error::InvalidOptions(format!(
                    "listener {}: Unix socket listeners need a Unix platform",
                    path.display()
                )));
            }
            None => {
                let invalid = |source| Error::InvalidAddress {
                    address: options.address.clone(),
                    source,
                };
                // Host names are resolved once, here; a socket address resolves to itself.
                let address = std::net::ToSocketAddrs::to_socket_addrs(options.address.as_str())
                    .map_err(invalid)?
                    .next()
                    .ok_or_else(|| {
                        invalid(io::Error::new(
                            io::ErrorKind::NotFound,
                            "the host name did not resolve to any address",
                        ))
                    })?;
                EndpointKind::Tcp(address)
            }
        };
        #[cfg(not(feature = "tls"))]
        if options.tls.is_some() {
            return Err(Error::TlsDisabled(options.label()));
        }
        Ok(Arc::new(Self {
            kind,
            setup,
            options: options.clone(),
            #[cfg(feature = "tls")]
            tls: options
                .tls
                .as_ref()
                .map(|tls| crate::tls::TlsListener::new(&options.label(), tls))
                .transpose()?,
        }))
    }

    fn is_secure(&self) -> bool {
        self.options.tls.is_some()
    }

    fn addr(&self) -> ListenAddr {
        match &self.kind {
            EndpointKind::Tcp(address) => ListenAddr::Tcp(*address),
            #[cfg(unix)]
            EndpointKind::Unix(path) => ListenAddr::Unix(path.clone()),
        }
    }

    fn bind(&self) -> Result<Bound, Error> {
        let bound = match &self.kind {
            EndpointKind::Tcp(address) => self.bind_tcp(*address).map(Bound::Tcp),
            #[cfg(unix)]
            EndpointKind::Unix(path) => self.bind_unix(path),
        };
        bound.map_err(|source| Error::Bind {
            address: self.addr(),
            source,
        })
    }

    fn bind_tcp(&self, address: SocketAddr) -> io::Result<TcpListener> {
        let socket = if address.is_ipv4() {
            TcpSocket::new_v4()?
        } else {
            TcpSocket::new_v6()?
        };
        // On Windows SO_REUSEADDR would let another socket bind a port that is in use.
        #[cfg(not(windows))]
        socket.set_reuseaddr(true)?;

        // The platforms where Tokio offers SO_REUSEPORT.
        #[cfg(all(
            unix,
            not(target_os = "solaris"),
            not(target_os = "illumos"),
            not(target_os = "cygwin"),
            not(target_os = "nuttx"),
        ))]
        if self.options.reuse_port {
            socket.set_reuseport(true)?;
        }

        // The receive buffer must be set before listening to count for the window scaling
        // of new connections. Each accepted connection gets the sizes again in `configure`.
        if let Some(size) = self.options.socket_receive_buffer_size {
            socket.set_recv_buffer_size(size)?;
        }
        if let Some(size) = self.options.socket_send_buffer_size {
            socket.set_send_buffer_size(size)?;
        }
        socket.bind(address)?;
        socket.listen(self.options.backlog)
    }

    #[cfg(unix)]
    fn bind_unix(&self, path: &std::path::Path) -> io::Result<Bound> {
        // A socket file left behind by an earlier run would make binding fail; one that a
        // process still serves, or anything else at the path, is not ours to remove.
        match unix_socket_id(path) {
            Ok(file_id) => match std::os::unix::net::UnixStream::connect(path) {
                Ok(_) => {
                    return Err(io::Error::new(
                        io::ErrorKind::AddrInUse,
                        "another process is listening on the socket",
                    ));
                }
                Err(error) if error.kind() == io::ErrorKind::ConnectionRefused => {
                    remove_unix_socket(path, file_id)?;
                }
                Err(error) => return Err(error),
            },
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }

        let socket = socket2::Socket::new(socket2::Domain::UNIX, socket2::Type::STREAM, None)?;
        socket.bind(&socket2::SockAddr::unix(path)?)?;
        let file_id = unix_socket_id(path)?;
        socket.listen(i32::try_from(self.options.backlog).unwrap_or(i32::MAX))?;
        socket.set_nonblocking(true)?;
        Ok(Bound::Unix {
            listener: tokio::net::UnixListener::from_std(socket.into())?,
            path: path.to_owned(),
            file_id,
        })
    }

    /// Applies the listener's settings to a connection it accepted.
    pub(crate) fn configure(&self, stream: &TcpStream) {
        let _ = stream.set_nodelay(self.options.no_delay);
        let socket = socket2::SockRef::from(stream);
        // Linux passes the listener's buffer sizes on to accepted connections, but macOS does not.
        if let Some(size) = self.options.socket_receive_buffer_size {
            if let Err(error) = socket.set_recv_buffer_size(size as usize) {
                tracing::debug!(%error, "setting the receive buffer size failed");
            }
        }
        if let Some(size) = self.options.socket_send_buffer_size {
            if let Err(error) = socket.set_send_buffer_size(size as usize) {
                tracing::debug!(%error, "setting the send buffer size failed");
            }
        }
        if let Some(time) = self.options.keepalive {
            let keepalive = socket2::TcpKeepalive::new().with_time(time);
            if let Err(error) = socket.set_tcp_keepalive(&keepalive) {
                tracing::debug!(%error, "enabling TCP keepalive failed");
            }
        }
    }
}

impl<P: Send + 'static> Server<P> {
    /// Starts building a server. `make_filter` creates the pipeline filter of each connection,
    /// and the package type of the server is the filter's package type.
    ///
    /// ```
    /// use supersocket_proto::{LineFilter, TerminatorFilter, TextPackage};
    /// use supersocket_server::Server;
    ///
    /// let lines = Server::builder(LineFilter::default);
    /// let custom = Server::builder(|| TerminatorFilter::new(&b"##"[..], TextPackage::decode));
    /// ```
    pub fn builder<F, M>(make_filter: M) -> ServerBuilder<P>
    where
        M: Fn() -> F + Send + Sync + 'static,
        F: PipelineFilter<Package = P>,
    {
        Self::builder_with_context(move |_| make_filter())
    }

    /// Creates a filter per connection with access to its metadata and session state.
    ///
    /// ```
    /// use supersocket_proto::{TerminatorFilter, TextPackage};
    /// use supersocket_server::Server;
    ///
    /// let server = Server::builder_with_context(|ctx| {
    ///     let end = if ctx.connection().is_secure() { "##" } else { "\r\n" };
    ///     TerminatorFilter::new(end, TextPackage::decode)
    /// });
    /// ```
    pub fn builder_with_context<F, M>(make_filter: M) -> ServerBuilder<P>
    where
        M: Fn(FilterContext<'_>) -> F + Send + Sync + 'static,
        F: PipelineFilter<Package = P>,
    {
        Self::builder_with_factory(make_filter)
    }

    /// Creates a builder with a custom [`FilterFactory`].
    pub fn builder_with_factory(factory: impl FilterFactory<P>) -> ServerBuilder<P> {
        ServerBuilder {
            filter_factory: Box::new(factory),
            options: ServerOptions::default(),
            services: HashMap::new(),
            package_handler: None,
            on_connected: None,
            on_closed: None,
            on_error: None,
            on_started: Vec::new(),
            on_shutdown: Vec::new(),
            middlewares: Vec::new(),
            handshake_required: false,
            configure_socket: None,
            on_accept: None,
            setup: ListenerSetup::default(),
            listener_setups: HashMap::new(),
            sessions: None,
            scheduler: None,
            session_factory: Arc::new(|_| ()),
            listeners: Vec::new(),
            worker_pool: None,
            worker_handoff: WorkerHandoff::default(),
        }
    }
}

impl<P: Send + 'static, S: SessionState> Server<P, S> {
    /// Information about the server, including its sessions.
    pub fn info(&self) -> &ServerInfo<S> {
        &self.inner.info
    }

    /// Where the server is in its life.
    pub fn status(&self) -> ServerStatus {
        self.inner.info.status()
    }

    /// Starts accepting connections and waits for all [startup hooks](ServerBuilder::on_started).
    /// Returns [`Error::NotRunning`] if shutdown interrupts those hooks. Dropping the
    /// wait does not detach the hooks from the server's task tracker.
    pub async fn start_async(&self) -> Result<Vec<ListenAddr>, Error> {
        let addresses = self.start()?;
        self.wait_for_startup().await?;
        Ok(addresses)
    }

    async fn wait_for_startup(&self) -> Result<(), Error> {
        if !self.inner.on_started.is_empty() {
            tokio::select! {
                biased;
                () = self.inner.ready.cancelled() => {}
                () = self.inner.shutdown.cancelled() => return Err(Error::NotRunning),
            }
        }

        Ok(())
    }

    /// Binds all listeners and starts accepting connections. Returns where they listen, in the
    /// order of the options followed by custom listeners and factories in registration order.
    /// A TCP listener bound to port 0 reports the port it got.
    /// If shutdown interrupts startup, started middleware is shut down in reverse order and
    /// the server cannot be restarted.
    pub fn start(&self) -> Result<Vec<ListenAddr>, Error> {
        self.start_with(|endpoint| endpoint.bind(), None)
    }

    fn start_with<B: Borrow<Bound> + Send + 'static>(
        &self,
        mut bind: impl FnMut(&Arc<Endpoint>) -> Result<B, Error>,
        activate: Option<&CancellationToken>,
    ) -> Result<Vec<ListenAddr>, Error> {
        let server = &self.inner;
        // Only a server with a worker pool needs to find its way back to this runtime.
        let caller_runtime = server.uses_worker_pool.then(Handle::current);

        // Shutdown must wait for synchronous startup, including rollback and the registration
        // of listener tasks. Never hold the lifecycle lock while calling application code.
        let (startup, listeners, pool, mut lease) = {
            let mut lifecycle = server.info.lifecycle.lock().unwrap();
            let Lifecycle::Idle(listeners) = &mut *lifecycle else {
                return Err(Error::AlreadyStarted);
            };

            // The lease comes first, under the lock: from the moment the startup token exists
            // a `shutdown` may wait for it, and a caller on a worker takes its own lease only
            // while the workers have not been told to stop. Without a lease the server stays
            // idle. A start that fails gives the lease up at the end of its rollback.
            let pool = server.worker_pool.lock().unwrap().clone();
            let lease = pool.as_ref().map(WorkerPool::lease).transpose()?;
            let listeners = std::mem::take(listeners);
            *lifecycle = Lifecycle::Starting;
            (server.tracker.token(), listeners, pool, lease)
        };

        let mut started = 0;
        let mut prepare = || {
            let bound = server
                .endpoints
                .iter()
                .map(|endpoint| Ok((bind(endpoint)?, endpoint.clone())))
                .collect::<Result<Vec<_>, Error>>()?;
            let mut addresses = bound
                .iter()
                .map(|(bound, _)| bound.borrow().local_addr())
                .collect::<io::Result<Vec<_>>>()?;

            // Keep factory results local to this attempt, so rollback only retains registrations.
            let mut created = Vec::new();
            for registration in &listeners {
                if let ListenerRegistration::Factory { bind, .. } = registration {
                    if self.status() != ServerStatus::Starting {
                        return Err(Error::NotRunning);
                    }

                    created.push(
                        catch_panic_sync(|| bind(server.info.options()))
                            .map_err(io::Error::other)??,
                    );
                }
            }

            for middleware in &server.middlewares {
                if self.status() != ServerStatus::Starting {
                    return Err(Error::NotRunning);
                }

                catch_panic_sync(|| middleware.start(&server.info))
                    .map_err(|panic| Error::Middleware(panic.into()))?
                    .map_err(Error::Middleware)?;
                started += 1;
            }

            let mut fresh = created.iter();
            for registration in &listeners {
                if self.status() != ServerStatus::Starting {
                    return Err(Error::NotRunning);
                }

                let listener = match registration {
                    ListenerRegistration::Bound(listener) => listener,
                    ListenerRegistration::Factory { .. } => {
                        fresh.next().expect("one listener per factory")
                    }
                };
                let address =
                    catch_panic_sync(|| listener.local_addr()).map_err(io::Error::other)?;
                addresses.push(address);
            }

            // A callback above may have closed the pool, and a worker may have failed since the
            // lease was taken.
            if let Some(pool) = &pool {
                pool.check_usable()?;
            }

            // The supervisor must outlive the start of a shutdown, so that a worker failing
            // while the server drains still finishes it. Only `finish_shutdown`, or dropping
            // the server, stops the supervisor.
            let supervisor_stop = pool.as_ref().map(|_| CancellationToken::new());
            let mut lifecycle = server.info.lifecycle.lock().unwrap();
            if !matches!(*lifecycle, Lifecycle::Starting) {
                return Err(Error::NotRunning);
            }

            if pool.is_some() {
                *server.active_runtime.lock().unwrap() = Some(ActiveRuntime {
                    handle: caller_runtime.clone(),
                    lease: lease.take(),
                    _supervisor_stop: supervisor_stop
                        .as_ref()
                        .map(|token| token.clone().drop_guard()),
                });
            }

            *lifecycle = Lifecycle::Running;
            Ok((bound, created, addresses, supervisor_stop))
        };
        let (bound, created, addresses, supervisor_stop) = match prepare() {
            Ok(result) => result,
            Err(error) => {
                for middleware in server.middlewares[..started].iter().rev() {
                    server.shutdown_middleware(middleware.as_ref());
                }

                let interrupted = {
                    let mut lifecycle = server.info.lifecycle.lock().unwrap();
                    if matches!(*lifecycle, Lifecycle::Starting) {
                        *lifecycle = Lifecycle::Idle(listeners);
                        None
                    } else {
                        Some(listeners)
                    }
                };

                // A shutdown that interrupted this start waits for the startup token, and with
                // it for everything this start still holds, as it would at the end of this
                // function.
                drop(pool);
                drop(interrupted);
                drop(startup);

                // A task on a worker that awaits the shutdown of this server takes a lease of
                // its own, and until it has one this lease may be all that keeps the workers
                // running. So it goes last: after the startup token, for which such a task
                // waits, and under the lifecycle lock, which a caller holds while it takes its
                // lease.
                let lifecycle = server.info.lifecycle.lock().unwrap();
                drop(lease);
                drop(lifecycle);
                return Err(error);
            }
        };

        if let (Some(pool), Some(stop), Some(runtime)) = (&pool, supervisor_stop, caller_runtime) {
            // The guard exists before the task does: a supervisor that is dropped before its
            // first poll, or that the runtime refuses, must still close the sessions.
            let orphaned = Orphaned {
                server: Some(Arc::downgrade(server)),
                stop,
            };
            runtime.spawn(supervise_worker_pool(orphaned, pool.failed_token()));
        }

        if server.package_handler.is_none() {
            tracing::warn!(
                server = server.info.name(),
                "no package handler or commands configured, packages are dropped"
            );
        }

        if addresses.is_empty() {
            tracing::warn!(
                server = server.info.name(),
                "no listeners configured, only connections passed to serve_connection are served"
            );
        }

        for ((bound, endpoint), address) in bound.into_iter().zip(&addresses) {
            tracing::info!(server = server.info.name(), %address, tls = endpoint.is_secure(), "listening");
            self.spawn_listener(
                activate,
                accept_loop(server.clone(), bound, endpoint, pool.clone()),
            );
        }

        let mut fresh = created.into_iter();
        for (registration, address) in listeners
            .into_iter()
            .zip(&addresses[server.endpoints.len()..])
        {
            let (listener, setup) = match registration {
                ListenerRegistration::Bound(listener) => (listener, None),
                ListenerRegistration::Factory { setup, .. } => {
                    (fresh.next().expect("one listener per factory"), setup)
                }
            };
            tracing::info!(server = server.info.name(), %address, "listening");
            self.spawn_listener(
                activate,
                custom_accept_loop(server.clone(), listener, setup),
            );
        }

        // An initially disabled timeout may be enabled after a hosted instance has drained
        // its listeners. Its existing sessions must still be checked.
        let updates = server.info.watch_options();
        if updates.is_some() || server.info.options.idle_session_timeout.is_some() {
            server
                .idle_scan
                .get_or_init(TaskTracker::new)
                .spawn(clear_idle_sessions(server.clone(), updates));
        }

        if !server.on_started.is_empty() {
            let owner = server.clone();
            server.tracker.spawn(async move {
                tokio::select! {
                    biased;
                    () = owner.shutdown.cancelled() => {}
                    () = run_hooks(owner.on_started.iter(), &owner.info) => owner.ready.cancel(),
                }
            });
        }
        Ok(addresses)
    }

    fn spawn_listener(
        &self,
        activate: Option<&CancellationToken>,
        task: impl Future<Output = ()> + Send + 'static,
    ) {
        let server = &self.inner;
        let Some(activate) = activate.filter(|gate| !gate.is_cancelled()) else {
            server.tracker.spawn(task);
            return;
        };

        // A replacement must not accept until every server has started and the old owners
        // have stopped accepting. A failed reload shuts down the staged tasks instead.
        let activate = activate.clone();
        let shutdown = server.shutdown.clone();
        let accepting = server.info.accepting.clone();
        server.tracker.spawn(async move {
            tokio::select! {
                biased;
                () = shutdown.cancelled() => return,
                () = accepting.cancelled() => return,
                () = activate.cancelled() => {}
            }

            task.await;
        });
    }

    /// Runs a session on a connection that did not come through the server's listeners, such as
    /// a Unix socket, stdin and stdout joined with `tokio::io::join`, a connection an HTTP server
    /// upgraded, or an in-memory pipe in a test. The session is like any other: the accept hook
    /// and middleware see it, stream layers wrap it, it joins the session container, and shutting
    /// down closes it. `connection` tells its addresses. Must be called from a Tokio runtime.
    /// Returns [`Error::NotRunning`] before [`start`](Self::start) succeeds, after a host replaces
    /// this instance, or once [`shutdown`](Self::shutdown) begins. At the
    /// [`max_connections`](ServerOptions::max_connections) limit, returns [`Error::ConnectionLimit`].
    pub fn serve_connection(
        &self,
        stream: impl Stream,
        connection: ConnectionInfo,
    ) -> Result<(), Error> {
        self.serve_stream(stream, connection, connection::InitialInput::default())
    }

    /// Accepts a stream whose handshake was decoded upstream. The normal admission and
    /// registration hooks run before `handshake` reaches the package handler, even when
    /// the peer sends no further data. The supplied `filter` replaces the initial filter
    /// factory for this session and processes `buffered` before reading the transport.
    /// Requires [`ServerBuilder::require_handshake`]. The handler must still call
    /// [`Session::complete_handshake`]. Other constraints match [`Self::serve_connection`].
    pub fn serve_connection_with_handshake(
        &self,
        stream: impl Stream,
        connection: ConnectionInfo,
        handshake: P,
        filter: impl PipelineFilter<Package = P>,
        buffered: bytes::BytesMut,
    ) -> Result<(), Error> {
        if !self.inner.handshake_required {
            return Err(Error::InvalidOptions(
                "a supplied handshake requires require_handshake()".into(),
            ));
        }
        self.serve_stream(
            stream,
            connection,
            connection::InitialInput::Negotiated {
                handshake: Box::new(handshake),
                filter: Box::new(filter),
                buffered,
            },
        )
    }

    fn serve_stream(
        &self,
        stream: impl Stream,
        connection: ConnectionInfo,
        initial: connection::InitialInput<P>,
    ) -> Result<(), Error> {
        let server = &self.inner;
        let lifecycle = server.info.lifecycle.lock().unwrap();
        if !matches!(*lifecycle, Lifecycle::Running) || server.tracker.is_closed() {
            return Err(Error::NotRunning);
        }

        let permit = match &server.connection_limit {
            ConnectionLimit::Standalone(None) => None,
            ConnectionLimit::Standalone(Some(limit)) => Some(Permit::standalone(
                limit
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Error::ConnectionLimit)?,
            )),
            #[cfg(feature = "config")]
            ConnectionLimit::Hosted(admission) => {
                Some(admission.try_acquire().ok_or(Error::ConnectionLimit)?)
            }
        };

        let Some(deadline) = connection::handshake_deadline(server) else {
            return Ok(());
        };

        // Register before shutdown can close the tracker. Spawn outside the lock.
        let task = server.tracker.track_future(connection::serve_stream(
            server.clone(),
            Box::new(stream),
            connection,
            None,
            initial,
            permit,
            deadline,
        ));
        drop(lifecycle);
        server.spawn_connection(ConnectionTarget::Caller, task);
        Ok(())
    }

    /// Closes the listeners but keeps serving the sessions, to drain before a shutdown: a load
    /// balancer stops sending new connections while the existing ones finish. Connections handed
    /// to [`serve_connection`](Self::serve_connection) are still served.
    pub fn stop_accepting(&self) {
        tracing::info!(
            server = self.inner.info.name(),
            "no longer accepting connections"
        );
        self.inner.info.accepting.cancel();
    }

    /// Stops accepting connections, closes every session with [`CloseReason::ServerShutdown`] and
    /// waits for them to finish. During startup this waits for the current synchronous
    /// callback and rolls back middleware that already started.
    ///
    /// The shutdown waits for handlers that are running, so a handler or another session
    /// callback of this server must not await it: it would wait for itself. Start a task for it
    /// instead, with `tokio::spawn`. Such a task may run anywhere, a worker of the server's
    /// [`WorkerPool`] included: while it waits there it keeps the pool's threads running, so it
    /// is resumed before they stop. Two things are beyond it. A pool that is closed or dropped
    /// while nothing uses it, neither a starting or running server nor a detached connection,
    /// stops its threads at once: the server still stops, but a task on those threads may not
    /// get to see it. And the thread the task is on may die. A future that was last polled on a
    /// worker keeps the pool's threads alive until it completes or is dropped.
    pub async fn shutdown(&self) {
        let server = &self.inner;
        if !server.uses_worker_pool {
            return self.run_shutdown().await;
        }

        let mut shutdown = pin!(self.run_shutdown());
        let mut lease = None;
        poll_fn(|cx| {
            if server.follow_shutdown_caller(&mut lease) {
                return Poll::Ready(());
            }

            shutdown.as_mut().poll(cx)
        })
        .await;
    }

    async fn run_shutdown(&self) {
        let server = &self.inner;
        tracing::info!(server = server.info.name(), "shutting down");
        let previous = {
            let mut lifecycle = server.info.lifecycle.lock().unwrap();
            match *lifecycle {
                Lifecycle::Stopped => return,
                Lifecycle::Stopping { .. } | Lifecycle::Finalizing => None,
                _ => {
                    let started = matches!(*lifecycle, Lifecycle::Running);
                    let state = std::mem::replace(&mut *lifecycle, Lifecycle::Stopping { started });
                    Some((state, server.tracker.token()))
                }
            }
        };

        server.cancel_shutdown();
        server.tracker.close();

        // Drop any listeners of an idle server outside the lock, before other waiters finish.
        drop(previous);
        server.tracker.wait().await;
        if let Some(scan) = server.idle_scan.get() {
            scan.close();
            scan.wait().await;
        }

        // Any waiter can finish shutdown if an earlier waiter was cancelled.
        let finalize = {
            let mut lifecycle = server.info.lifecycle.lock().unwrap();
            if let Lifecycle::Stopping { started } = *lifecycle {
                *lifecycle = Lifecycle::Finalizing;
                Some(started)
            } else {
                None
            }
        };
        let Some(started) = finalize else {
            server.stopped.cancelled().await;
            return;
        };

        if started && server.uses_worker_pool {
            if let Some(runtime) = server.caller_runtime() {
                // With a worker pool, finalization runs on the runtime that started the server,
                // wherever the waiters are, and must outlive any one of them.
                // Constructing the guard before spawning guarantees `finish_shutdown` runs even
                // if the runtime rejects the task.
                let guard = FinalizeGuard {
                    owner: Some(self.clone()),
                };
                runtime.spawn(async move {
                    let guard = guard;
                    let server = &guard.owner.as_ref().expect("guard owns server").inner;
                    for middleware in &server.middlewares {
                        server.shutdown_middleware(middleware.as_ref());
                    }

                    if !server.on_shutdown.is_empty() {
                        server.run_shutdown_hooks().await;
                    }
                });
                server.stopped.cancelled().await;
                return;
            }
        }

        if started {
            for middleware in &server.middlewares {
                server.shutdown_middleware(middleware.as_ref());
            }
        }

        if started && !server.on_shutdown.is_empty() {
            // Finalization must outlive any one waiter. The tracker is already drained.
            let guard = FinalizeGuard {
                owner: Some(self.clone()),
            };
            tokio::spawn(async move {
                let guard = guard;
                let server = &guard.owner.as_ref().expect("guard owns server").inner;
                server.run_shutdown_hooks().await;
            });
            server.stopped.cancelled().await;
        } else {
            self.finish_shutdown();
        }
    }

    fn finish_shutdown(&self) {
        let server = &self.inner;
        let (active, pool) = {
            let mut lifecycle = server.info.lifecycle.lock().unwrap();
            let active = server.active_runtime.lock().unwrap().take();
            let pool = server.worker_pool.lock().unwrap().take();
            *lifecycle = Lifecycle::Stopped;
            (active, pool)
        };

        // Outside the lock: releasing the lease may stop the workers.
        drop(active);
        drop(pool);
        server.stopped.cancel();
        tracing::info!(server = server.info.name(), "stopped");
    }

    /// Starts the server, waits for Ctrl+C or SIGTERM, then shuts down gracefully.
    pub async fn run(self) -> Result<(), Error> {
        self.run_until(shutdown_signal()).await
    }

    /// Starts the server, waits for `signal` to complete, then shuts down gracefully; for
    /// servers that stop on something other than a signal, such as a message from an
    /// administration endpoint.
    pub async fn run_until<T>(self, signal: impl Future<Output = T>) -> Result<(), Error> {
        self.start()?;
        signal.await;
        self.shutdown().await;
        Ok(())
    }
}

impl<P, S> Clone for Server<P, S> {
    /// A handle to the same server, for tasks that serve connections or shut it down.
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<P, S> fmt::Debug for Server<P, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Server")
            .field("info", &self.inner.info)
            .finish_non_exhaustive()
    }
}

struct FinalizeGuard<P: Send + 'static, S: SessionState> {
    owner: Option<Server<P, S>>,
}

impl<P: Send + 'static, S: SessionState> Drop for FinalizeGuard<P, S> {
    fn drop(&mut self) {
        if let Some(owner) = self.owner.take() {
            owner.finish_shutdown();
        }
    }
}

/// Closes the sessions of a server whose supervisor is dropped while the server still runs:
/// the runtime that started the server is gone, and with it every task that could shut the
/// server down. Sessions on the workers would otherwise keep the server and its pool alive.
struct Orphaned<P, S> {
    server: Option<Weak<ServerInner<P, S>>>,
    stop: CancellationToken,
}

impl<P, S> Drop for Orphaned<P, S> {
    fn drop(&mut self) {
        if self.stop.is_cancelled() {
            return;
        }

        let Some(server) = self.server.take().and_then(|server| server.upgrade()) else {
            return;
        };

        tracing::warn!(
            server = server.info.name(),
            "the runtime that started the server is gone, closing its sessions"
        );
        server.cancel_shutdown();
    }
}

/// Watches a server's worker pool for unexpected worker exits without holding the pool, any
/// lease or a strong server reference alive, and triggers a normal server shutdown on failure.
/// It runs until the server has stopped, so a worker that fails during a shutdown whose
/// callers gave up still finishes that shutdown.
async fn supervise_worker_pool<P: Send + 'static, S: SessionState>(
    mut orphaned: Orphaned<P, S>,
    failed: CancellationToken,
) {
    tokio::select! {
        biased;
        () = orphaned.stop.cancelled() => return,
        () = failed.cancelled() => {}
    }

    // From here on `shutdown` itself closes the sessions, in its first poll.
    let Some(inner) = orphaned.server.take().and_then(|server| server.upgrade()) else {
        return;
    };

    tracing::error!(
        server = inner.info.name(),
        "worker pool thread exited unexpectedly, shutting down server"
    );
    Server { inner }.shutdown().await;
}

/// Accepts connections on a listener of the options until the server stops accepting.
async fn accept_loop<P: Send + 'static, S: SessionState>(
    server: Arc<ServerInner<P, S>>,
    bound: impl Borrow<Bound>,
    endpoint: Arc<Endpoint>,
    pool: Option<WorkerPool>,
) {
    // With `Enter` the socket registers with its worker while it is accepted.
    let enter = pool
        .as_ref()
        .filter(|_| server.worker_handoff == WorkerHandoff::Enter);
    let mut listener = Some(bound);
    while let Some(bound) = listener.as_ref() {
        let accepted = tokio::select! {
            biased;
            _ = server.shutdown.cancelled() => break,
            _ = server.info.accepting.cancelled() => break,
            accepted = bound.borrow().accept(enter) => accepted,
        };
        let (accepted, enter_worker) = match accepted {
            Ok(accepted) => accepted,
            Err(error) => {
                // Typically running out of file descriptors; back off instead of spinning.
                tracing::error!(server = server.info.name(), %error, "accept failed");
                tokio::select! {
                    biased;
                    _ = server.shutdown.cancelled() => break,
                    _ = server.info.accepting.cancelled() => break,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                }
                continue;
            }
        };

        let Some(permit) = acquire_permit(&server, &mut listener).await else {
            break;
        };
        let Some(deadline) = connection::handshake_deadline(&server) else {
            continue;
        };

        // The TLS handshake and session setup run in the connection's own task, so a slow
        // client never holds up the accept loop.
        match (&pool, enter_worker) {
            (None, _) => {
                dispatch_ready(
                    &server,
                    accepted,
                    &endpoint,
                    permit,
                    deadline,
                    ConnectionTarget::Caller,
                    false,
                );
            }
            (Some(pool), Some(worker)) => {
                dispatch_ready(
                    &server,
                    accepted,
                    &endpoint,
                    permit,
                    deadline,
                    ConnectionTarget::Worker { pool, worker },
                    true,
                );
            }
            (Some(pool), None) => {
                dispatch_reregister(&server, accepted, &endpoint, permit, deadline, pool);
            }
        }
    }
}

fn dispatch_ready<P: Send + 'static, S: SessionState>(
    server: &Arc<ServerInner<P, S>>,
    accepted: Accepted,
    endpoint: &Arc<Endpoint>,
    permit: Option<Permit>,
    deadline: tokio::time::Instant,
    target: ConnectionTarget<'_>,
    on_worker: bool,
) {
    match accepted {
        Accepted::Tcp(stream) => {
            if !server.setup.is_empty() || !endpoint.setup.is_empty() {
                server.spawn_connection(
                    target,
                    server.tracker.track_future(connection::serve_layered_tcp(
                        server.clone(),
                        stream,
                        endpoint.clone(),
                        permit,
                        deadline,
                        on_worker,
                    )),
                );
                return;
            }

            #[cfg(feature = "tls")]
            if endpoint.tls.is_some() {
                server.spawn_connection(
                    target,
                    server.tracker.track_future(connection::serve_tls(
                        server.clone(),
                        stream,
                        endpoint.clone(),
                        permit,
                        deadline,
                        on_worker,
                    )),
                );
                return;
            }

            server.spawn_connection(
                target,
                server.tracker.track_future(connection::serve(
                    server.clone(),
                    stream,
                    endpoint.clone(),
                    permit,
                    deadline,
                    on_worker,
                )),
            );
        }
        #[cfg(unix)]
        Accepted::Unix(stream) => {
            server.spawn_connection(
                target,
                server.tracker.track_future(connection::serve_unix(
                    server.clone(),
                    stream,
                    endpoint.clone(),
                    permit,
                    deadline,
                    on_worker,
                )),
            );
        }
    }
}

fn dispatch_reregister<P: Send + 'static, S: SessionState>(
    server: &Arc<ServerInner<P, S>>,
    accepted: Accepted,
    endpoint: &Arc<Endpoint>,
    permit: Option<Permit>,
    deadline: tokio::time::Instant,
    pool: &WorkerPool,
) {
    match accepted {
        Accepted::Tcp(stream) => {
            let stream = match handoff::detach_tcp(stream) {
                Ok(stream) => stream,
                Err(error) => {
                    tracing::debug!(
                        server = server.info.name(),
                        %error,
                        "detaching accepted TCP stream failed"
                    );
                    return;
                }
            };
            let worker = pool.next_worker();
            let target = ConnectionTarget::Worker { pool, worker };
            let owner = server.clone();
            let endpoint = endpoint.clone();

            if !server.setup.is_empty() || !endpoint.setup.is_empty() {
                server.spawn_connection(
                    target,
                    server.tracker.track_future(async move {
                        let stream = match handoff::attach_tcp(stream) {
                            Ok(stream) => stream,
                            Err(error) => {
                                tracing::debug!(
                                    server = owner.info.name(),
                                    %error,
                                    "attaching TCP stream on worker failed"
                                );
                                return;
                            }
                        };
                        connection::serve_layered_tcp(
                            owner, stream, endpoint, permit, deadline, true,
                        )
                        .await;
                    }),
                );
                return;
            }

            #[cfg(feature = "tls")]
            if endpoint.tls.is_some() {
                server.spawn_connection(
                    target,
                    server.tracker.track_future(async move {
                        let stream = match handoff::attach_tcp(stream) {
                            Ok(stream) => stream,
                            Err(error) => {
                                tracing::debug!(
                                    server = owner.info.name(),
                                    %error,
                                    "attaching TCP stream on worker failed"
                                );
                                return;
                            }
                        };
                        connection::serve_tls(owner, stream, endpoint, permit, deadline, true)
                            .await;
                    }),
                );
                return;
            }

            server.spawn_connection(
                target,
                server.tracker.track_future(async move {
                    let stream = match handoff::attach_tcp(stream) {
                        Ok(stream) => stream,
                        Err(error) => {
                            tracing::debug!(
                                server = owner.info.name(),
                                %error,
                                "attaching TCP stream on worker failed"
                            );
                            return;
                        }
                    };
                    connection::serve(owner, stream, endpoint, permit, deadline, true).await;
                }),
            );
        }
        #[cfg(unix)]
        Accepted::Unix(stream) => {
            let stream = match handoff::detach_unix(stream) {
                Ok(stream) => stream,
                Err(error) => {
                    tracing::debug!(
                        server = server.info.name(),
                        %error,
                        "detaching accepted Unix stream failed"
                    );
                    return;
                }
            };
            let worker = pool.next_worker();
            let target = ConnectionTarget::Worker { pool, worker };
            let owner = server.clone();
            let endpoint = endpoint.clone();
            server.spawn_connection(
                target,
                server.tracker.track_future(async move {
                    let stream = match handoff::attach_unix(stream) {
                        Ok(stream) => stream,
                        Err(error) => {
                            tracing::debug!(
                                server = owner.info.name(),
                                %error,
                                "attaching Unix stream on worker failed"
                            );
                            return;
                        }
                    };
                    connection::serve_unix(owner, stream, endpoint, permit, deadline, true).await;
                }),
            );
        }
    }
}

/// Accepts connections from a listener of another transport until it ends or the server stops
/// accepting.
async fn custom_accept_loop<P: Send + 'static, S: SessionState>(
    server: Arc<ServerInner<P, S>>,
    listener: Box<dyn DynListener>,
    setup: Option<Arc<ListenerSetup>>,
) {
    let mut incoming = Some(listener);
    while let Some(listener) = incoming.as_mut() {
        let accepted = tokio::select! {
            biased;
            _ = server.shutdown.cancelled() => return,
            _ = server.info.accepting.cancelled() => return,
            accepted = listener.accept() => accepted,
        };
        let (stream, connection) = match accepted {
            Ok(Some(accepted)) => accepted,
            Ok(None) => {
                tracing::info!(server = server.info.name(), address = %listener.local_addr(), "listener closed");
                return;
            }
            Err(error) => {
                tracing::error!(server = server.info.name(), address = %listener.local_addr(), %error, "accept failed");
                tokio::select! {
                    biased;
                    _ = server.shutdown.cancelled() => return,
                    _ = server.info.accepting.cancelled() => return,
                    _ = tokio::time::sleep(Duration::from_millis(100)) => {}
                }
                continue;
            }
        };
        let Some(permit) = acquire_permit(&server, &mut incoming).await else {
            return;
        };
        let Some(deadline) = connection::handshake_deadline(&server) else {
            continue;
        };

        server.spawn_connection(
            ConnectionTarget::Caller,
            server.tracker.track_future(connection::serve_stream(
                server.clone(),
                stream,
                connection,
                setup.clone(),
                connection::InitialInput::default(),
                permit,
                deadline,
            )),
        );
    }
}

/// Waits for a connection slot when there is a connection limit. Idle listeners must not reserve
/// capacity: each one holds at most one accepted connection while waiting, and accepts no more
/// until a session ends. A replaced server gives up the listener but keeps an accepted stream.
async fn acquire_permit<P, S, L>(
    server: &ServerInner<P, S>,
    listener: &mut Option<L>,
) -> Option<Option<Permit>> {
    let permit = match &server.connection_limit {
        ConnectionLimit::Standalone(None) => {
            // The listener can finish an accept while cancellation is already in progress.
            return (!server.info.accepting.is_cancelled() && !server.info.is_shutting_down())
                .then_some(None);
        }
        ConnectionLimit::Standalone(Some(limit)) => {
            wait_for_permit(server, listener, async {
                let permit = limit.clone().acquire_owned().await;
                Permit::standalone(permit.expect("the connection limit is never closed"))
            })
            .await
        }
        #[cfg(feature = "config")]
        ConnectionLimit::Hosted(admission) => {
            wait_for_permit(server, listener, admission.acquire()).await
        }
    };

    permit.map(Some)
}

async fn wait_for_permit<P, S, L>(
    server: &ServerInner<P, S>,
    listener: &mut Option<L>,
    acquire: impl Future<Output = Permit>,
) -> Option<Permit> {
    tokio::pin!(acquire);
    tokio::select! {
        biased;
        _ = server.shutdown.cancelled() => return None,
        _ = server.info.accepting.cancelled() => {}
        permit = &mut acquire => return Some(permit),
    }

    // Ordinary stop_accepting leaves the tracker open. A replacement retires the old
    // tracker first, so its accepted connection can still take a shared slot later.
    if !server.tracker.is_closed() {
        return None;
    }

    drop(listener.take());
    tokio::select! {
        biased;
        _ = server.shutdown.cancelled() => None,
        permit = acquire => Some(permit),
    }
}

async fn clear_idle_sessions<P: Send + 'static, S: SessionState>(
    server: Arc<ServerInner<P, S>>,
    mut updates: Option<watch::Receiver<Arc<ServerOptions>>>,
) {
    fn policy(options: &ServerOptions) -> Option<(Duration, Duration)> {
        options
            .idle_session_timeout
            .map(|timeout| (timeout, options.clear_idle_session_interval))
    }

    let mut tick = tokio::time::Instant::now();
    loop {
        let current = policy(&server.info.current_options());
        let changed = async {
            let Some(updates) = &mut updates else {
                return std::future::pending().await;
            };

            updates
                .wait_for(|options| policy(options) != current)
                .await
                .is_ok()
        };

        // Only a change in idle policy resets the cadence. When disabled, wait solely
        // for a new policy or shutdown. Never hold a watch borrow during a scan.
        let next_scan = async {
            let Some((timeout, next)) = current.and_then(|(timeout, interval)| {
                checked_deadline(tick, interval).map(|next| (timeout, next))
            }) else {
                return std::future::pending().await;
            };

            tokio::time::sleep_until(next).await;
            (timeout, next)
        };
        let (timeout, next) = tokio::select! {
            biased;
            () = server.shutdown.cancelled() => return,
            open = changed => {
                if !open {
                    return;
                }

                tick = tokio::time::Instant::now();
                continue;
            }
            next = next_scan => next,
        };
        tick = next;

        let now = Instant::now();
        for session in server
            .info
            .sessions
            .find_locked(|session| now.duration_since(session.last_active_time()) >= timeout)
        {
            // A scan can outlive its policy, and a candidate can wake up while the store
            // is being visited. Recheck both before acting on the collected snapshot.
            if updates
                .as_ref()
                .is_some_and(|rx| policy(&rx.borrow()) != current)
            {
                tick = tokio::time::Instant::now();
                break;
            }

            if now.duration_since(session.last_active_time()) < timeout {
                continue;
            }

            tracing::debug!(session = session.id(), "closing idle session");
            session.close(CloseReason::Timeout);
        }
    }
}

/// Completes when the process is asked to stop: on Ctrl+C, or on Unix also on SIGTERM. This is
/// what [`Server::run`] waits for, for servers with a run loop of their own.
#[cfg(unix)]
pub async fn shutdown_signal() -> io::Result<()> {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result,
        _ = terminate.recv() => Ok(()),
    }
}

/// Completes when the process is asked to stop: on Ctrl+C, or on Unix also on SIGTERM. This is
/// what [`Server::run`] waits for, for servers with a run loop of their own.
#[cfg(not(unix))]
pub async fn shutdown_signal() -> io::Result<()> {
    tokio::signal::ctrl_c().await
}

#[cfg(test)]
#[path = "server_worker_pool_tests.rs"]
mod worker_pool_tests;

#[cfg(test)]
mod tests {
    use super::*;

    /// The time `duration` ago, as when a package was received.
    fn ago(duration: Duration) -> Instant {
        Instant::now()
            .checked_sub(duration)
            .expect("the clock is past its origin")
    }

    #[tokio::test]
    async fn extractor_panic_records_internal_error_even_when_shutdown_cancels_callbacks() {
        use tokio::io::AsyncWriteExt;

        let stop = Arc::new(std::sync::OnceLock::<
            std::sync::Weak<ServerInner<supersocket_proto::TextPackage, ()>>,
        >::new());
        let request_stop = stop.clone();
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(supersocket_proto::LineFilter::default)
            .on_package(async |_, _| Ok(()))
            .on_error_with_context(
                move |_| {
                    request_stop
                        .get()
                        .unwrap()
                        .upgrade()
                        .unwrap()
                        .cancel_shutdown();
                    panic!("extractor failed");
                },
                async |_, _, ()| ErrorAction::Continue,
            )
            .on_closed(move |_, reason| {
                tx.send(reason).unwrap();
                async {}
            })
            .build()
            .unwrap();
        stop.set(Arc::downgrade(&server.inner)).unwrap();
        server.start().unwrap();
        let (mut peer, stream) = tokio::io::duplex(32);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();

        peer.write_all(b"one\r\n").await.unwrap();
        let reason = tokio::time::timeout(Duration::from_secs(3), rx.recv())
            .await
            .unwrap();
        server.shutdown().await;
        assert_eq!(reason, Some(CloseReason::InternalError));
    }

    #[tokio::test]
    async fn unrepresentable_handler_deadlines_time_out_before_a_second_poll() {
        for received in [None, Some(Instant::now())] {
            let mut polls = 0;
            let handler = std::future::poll_fn(|_| {
                polls += 1;
                assert_eq!(polls, 1, "handler polled after deadline overflow");
                std::task::Poll::Pending
            });

            let result = handle_with_limit(Duration::MAX, received, 0, || handler).await;

            assert_eq!(polls, 1);
            assert!(matches!(result, Err(PackageError::Timeout(Duration::MAX))));
        }
    }

    #[tokio::test]
    async fn an_expired_handler_times_out_before_a_second_poll() {
        let limit = Duration::from_millis(20);

        // The limit passed before the handler started, or during its synchronous work.
        for received in [Some(ago(limit * 2)), None] {
            let mut polls = 0;
            let handler = std::future::poll_fn(|_| {
                polls += 1;
                assert_eq!(polls, 1, "handler polled after its deadline");
                if received.is_none() {
                    std::thread::sleep(limit * 2);
                }

                std::task::Poll::Pending
            });

            let result = handle_with_limit(limit, received, 0, || handler).await;

            assert_eq!(polls, 1);
            assert!(
                matches!(result, Err(PackageError::Timeout(_))),
                "{result:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_handler_ready_on_its_first_poll_is_never_cut_off() {
        let limit = Duration::from_millis(20);
        for received in [Some(ago(limit * 2)), None] {
            let result = handle_with_limit(limit, received, 0, || async move {
                if received.is_none() {
                    std::thread::sleep(limit * 2);
                }

                Ok(())
            })
            .await;

            assert!(result.is_ok(), "{result:?}");
        }
    }

    #[tokio::test]
    async fn a_handler_that_yields_within_the_limit_succeeds() {
        for received in [Some(Instant::now()), None] {
            let result = handle_with_limit(Duration::from_secs(5), received, 0, || async {
                tokio::task::yield_now().await;
                Ok(())
            })
            .await;

            assert!(result.is_ok(), "{result:?}");
        }
    }

    #[tokio::test]
    async fn a_waiting_handler_gets_only_what_is_left_of_the_limit() {
        let received = ago(Duration::from_millis(900));

        let result = handle_with_limit(Duration::from_secs(1), Some(received), 0, || async {
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(())
        })
        .await;

        assert!(
            matches!(result, Err(PackageError::Timeout(_))),
            "{result:?}"
        );
    }
}
