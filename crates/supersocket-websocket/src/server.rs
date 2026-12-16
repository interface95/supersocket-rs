use std::{
    any::Any,
    fmt,
    future::Future,
    io,
    pin::Pin,
    sync::{Arc, OnceLock},
    time::Duration,
};

use supersocket_proto::{CommandPackage, ProtocolError};
use supersocket_server::{
    CloseReason, ConnectionFactory, ConnectionInfo, Error, ErrorAction, HandlerResult,
    KeyedPackage, ListenAddr, ListenOptions, Listener, ListenerFactory, ListenerSetup, Middleware,
    PackageError, PackageHandler, PackageHandlingScheduler, PackageTask, Server, ServerBuilder,
    ServerInfo, ServerOptions, ServerStatus, Session, SessionState, SessionStore, StreamLayer,
};
use tokio_util::sync::CancellationToken;

use crate::{
    Accept, CloseCode, CloseFrame, HandshakeRequest, Message, Rejection, WebSocketExtensionFactory,
    WebSocketSession, WebSocketUpgrade,
    codec::UpgradedSession,
    commands::{MessageHandler, SubprotocolBuilder, WebSocketCommands, text_command},
    deflate::{Encoder, Setup},
    extension::{OutboundPipeline, is_token},
    filter::{Handshake, HeadFilter, Package, Role, WebSocketPackage},
    fragments::{Sending, closing},
    frame::{FIN, MAX_CLOSE_FRAME, MAX_HEADER_SIZE, OP_PING, OP_PONG, close_frame, encode_header},
    handshake::{HeadError, accept_response, read_request},
};

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
type CoreBuilder<S> = ServerBuilder<WebSocketPackage, WebSocketState<S>>;
type Deferred<S> = Box<dyn FnOnce(CoreBuilder<S>) -> CoreBuilder<S> + Send>;
type InstallHandler<S> = Box<dyn FnOnce(CoreBuilder<S>, Settings<S>) -> CoreBuilder<S> + Send>;
type HandshakeHandler<S> =
    Box<dyn Fn(WebSocketSession<S>) -> BoxFuture<Result<Accept, Rejection>> + Send + Sync>;
type StateFactory<S> = Arc<dyn Fn(&ConnectionInfo) -> S + Send + Sync>;

/// The session state of a WebSocket server: the state of the WebSocket connection and your own,
/// `S`, which [`WebSocketSession`] dereferences to.
pub struct WebSocketState<S = ()> {
    pub(crate) request: OnceLock<HandshakeRequest>,
    pub(crate) protocol: OnceLock<String>,
    pub(crate) negotiated_extensions: OnceLock<String>,
    /// The handler of the chosen subprotocol, when it has one of its own.
    pub(crate) handler: OnceLock<MessageHandler<S>>,
    /// Compresses outgoing messages on the lock-free path when no custom extension is active.
    pub(crate) compression: OnceLock<Encoder>,
    /// Ordered outbound pipeline when custom extensions are active on this connection.
    pub(crate) outbound: OnceLock<OutboundPipeline>,
    pub(crate) close_frame: OnceLock<CloseFrame>,
    pub(crate) sending: Sending,
    pub(crate) user: S,
}

impl<S> WebSocketState<S> {
    fn new(user: S) -> Self {
        Self {
            request: OnceLock::new(),
            protocol: OnceLock::new(),
            negotiated_extensions: OnceLock::new(),
            handler: OnceLock::new(),
            compression: OnceLock::new(),
            outbound: OnceLock::new(),
            close_frame: OnceLock::new(),
            sending: Sending::default(),
            user,
        }
    }
}

impl<S: Default> Default for WebSocketState<S> {
    fn default() -> Self {
        Self::new(S::default())
    }
}

impl<S: Send + Sync + 'static> SessionState for WebSocketState<S> {}

impl<S> fmt::Debug for WebSocketState<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketState")
            .field("path", &self.request.get().map(HandshakeRequest::path))
            .field("protocol", &self.protocol.get())
            .field("close_sent", &self.sending.is_closing())
            .finish_non_exhaustive()
    }
}

/// A WebSocket server, like SuperSocket's WebSocket server. Build one with
/// [`WebSocketServer::builder`].
pub struct WebSocketServer<S = ()> {
    server: Server<WebSocketPackage, WebSocketState<S>>,
    keepalive: Option<Keepalive>,
    /// Stops the keepalive task.
    stop: CancellationToken,
    /// The running keepalive task, awaited on shutdown.
    watchdog: std::sync::Mutex<Option<tokio::task::JoinHandle<()>>>,
}

/// How often to ping, and how long without data from a client is too long.
#[derive(Debug, Clone, Copy)]
struct Keepalive {
    ping_interval: Duration,
    pong_timeout: Option<Duration>,
}

impl Keepalive {
    fn from_options(
        interval: Option<Duration>,
        pong_timeout: Option<Duration>,
    ) -> Result<Option<Self>, Error> {
        if pong_timeout == Some(Duration::ZERO) {
            return Err(Error::InvalidOptions(
                "pong_timeout must be greater than zero".into(),
            ));
        }

        // Only the final pong timeout sets the default. An explicit interval always wins.
        let Some(ping_interval) = interval.or_else(|| pong_timeout.map(|timeout| timeout / 2))
        else {
            return Ok(None);
        };
        if ping_interval.is_zero() {
            return Err(Error::InvalidOptions(
                "ping_interval must be greater than zero".into(),
            ));
        }

        // Allow for the timer rounding the first deadline up to the next millisecond.
        if tokio::time::Instant::now()
            .checked_add(ping_interval)
            .and_then(|tick| tick.checked_add(Duration::from_nanos(999_999)))
            .is_none()
        {
            return Err(Error::InvalidOptions(
                "ping_interval exceeds the clock's range".into(),
            ));
        }

        Ok(Some(Self {
            ping_interval,
            pong_timeout,
        }))
    }
}

impl WebSocketServer {
    /// Starts building a WebSocket server.
    pub fn builder() -> WebSocketBuilder {
        WebSocketBuilder {
            options: ServerOptions::default(),
            protocols: Vec::new(),
            deflate: None,
            extensions: Vec::new(),
            on_handshake: None,
            install: None,
            deferred: Vec::new(),
            state_factory: Arc::new(|_| ()),
            ping_interval: None,
            pong_timeout: None,
        }
    }
}

impl<S: Send + Sync + 'static> WebSocketServer<S> {
    /// Information about the server, including its sessions.
    pub fn info(&self) -> &ServerInfo<WebSocketState<S>> {
        self.server.info()
    }

    /// Where the server is in its life; see [`Server::status`].
    pub fn status(&self) -> ServerStatus {
        self.server.status()
    }

    /// The connected sessions, those that completed the handshake.
    pub fn sessions(&self) -> Vec<WebSocketSession<S>> {
        sessions(self.info())
    }

    /// Binds all listeners and starts accepting connections; see [`Server::start`].
    pub fn start(&self) -> Result<Vec<ListenAddr>, Error> {
        let addresses = self.server.start()?;
        if let Some(keepalive) = self.keepalive {
            let task = tokio::spawn(run_keepalive(
                self.server.clone(),
                keepalive,
                self.stop.clone(),
            ));
            *self.watchdog.lock().unwrap() = Some(task);
        }
        Ok(addresses)
    }

    /// Closes the listeners but keeps serving the sessions; see [`Server::stop_accepting`].
    pub fn stop_accepting(&self) {
        self.server.stop_accepting();
    }

    /// Stops accepting connections and closes every session, sending close code 1001 (going
    /// away); see [`Server::shutdown`].
    pub async fn shutdown(&self) {
        self.stop.cancel();
        // Wait for the keepalive task to see the cancellation and stop, so that shutting down
        // truly waits for everything, like the server's own tasks.
        let watchdog = self.watchdog.lock().unwrap().take();
        if let Some(watchdog) = watchdog {
            if let Err(error) = watchdog.await {
                tracing::error!(%error, "WebSocket keepalive task failed");
            }
        }
        self.server.shutdown().await;
    }

    /// Starts the server, waits for Ctrl+C or SIGTERM, then shuts down gracefully.
    pub async fn run(self) -> Result<(), Error> {
        self.run_until(supersocket_server::shutdown_signal()).await
    }

    /// Starts the server, waits for `signal` to complete, then shuts down gracefully.
    pub async fn run_until<T>(self, signal: impl Future<Output = T>) -> Result<(), Error> {
        self.start()?;
        signal.await;
        self.shutdown().await;
        Ok(())
    }

    /// Runs a session on a connection from another transport; see [`Server::serve_connection`].
    pub fn serve_connection(
        &self,
        stream: impl supersocket_server::Stream,
        connection: ConnectionInfo,
    ) -> Result<(), Error> {
        self.server.serve_connection(stream, connection)
    }

    /// Runs a session on a connection whose HTTP `101 Switching Protocols` upgrade has already
    /// been completed by an external HTTP server.
    ///
    /// The session connects without waiting for a frame. Pre-read frame bytes passed
    /// to [`WebSocketUpgrade::buffered`] are decoded before reading `stream`. No HTTP
    /// reply is sent and the caller's transport key is preserved.
    pub fn serve_upgraded(
        &self,
        stream: impl supersocket_server::Stream,
        connection: ConnectionInfo,
        upgrade: WebSocketUpgrade,
    ) -> Result<(), Error> {
        let max_size = self.server.info().options().max_package_length;
        let (buffered, session, filter) = upgrade.into_server_upgraded(max_size)?;
        self.server.serve_connection_with_handshake(
            stream,
            connection,
            WebSocketPackage(Package::Upgraded(Box::new(session))),
            filter,
            buffered.into(),
        )
    }
}

impl<S> fmt::Debug for WebSocketServer<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketServer")
            .field("server", &self.server)
            .finish()
    }
}

pub(crate) fn sessions<S>(info: &ServerInfo<WebSocketState<S>>) -> Vec<WebSocketSession<S>> {
    info.sessions()
        .all()
        .into_iter()
        .map(WebSocketSession::from)
        .collect()
}

/// Builds a [`WebSocketServer`]. Created by [`WebSocketServer::builder`].
///
/// The options are the server's options. `max_package_length` limits both a frame, header
/// included, and a message joined from fragments.
pub struct WebSocketBuilder<S = ()> {
    options: ServerOptions,
    /// The subprotocols in order of preference, each with its own handler or none.
    protocols: Vec<(String, Option<MessageHandler<S>>)>,
    deflate: Option<Setup>,
    extensions: Vec<Arc<dyn WebSocketExtensionFactory>>,
    on_handshake: Option<HandshakeHandler<S>>,
    install: Option<InstallHandler<S>>,
    // Applied to the server builder at the end, once the options, which the filter needs, are
    // final.
    deferred: Vec<Deferred<S>>,
    state_factory: StateFactory<S>,
    ping_interval: Option<Duration>,
    pong_timeout: Option<Duration>,
}

impl WebSocketBuilder {
    /// Uses `S` as your per-session state, created with `Default` for each session and reachable
    /// through [`WebSocketSession`].
    ///
    /// # Panics
    ///
    /// Choose the session type before registering handlers, middleware or other extensions
    /// delegated to the underlying server builder.
    pub fn session<S: Default + Send + Sync + 'static>(self) -> WebSocketBuilder<S> {
        self.session_with(|_| S::default())
    }

    /// Uses `S` as your per-session state, created by `factory` for each connection from its
    /// addresses, PROXY protocol header or TLS client certificate; see
    /// [`ServerBuilder::session_with`].
    ///
    /// # Panics
    ///
    /// Panics if handlers, middleware or other extensions delegated to the underlying
    /// server builder have already been registered.
    pub fn session_with<S: Send + Sync + 'static>(
        self,
        factory: impl Fn(&ConnectionInfo) -> S + Send + Sync + 'static,
    ) -> WebSocketBuilder<S> {
        assert!(
            self.on_handshake.is_none()
                && self.install.is_none()
                && self.deferred.is_empty()
                && self.protocols.iter().all(|(_, handler)| handler.is_none()),
            "the session state must be chosen before registering handlers or server extensions"
        );
        WebSocketBuilder {
            options: self.options,
            protocols: self
                .protocols
                .into_iter()
                .map(|(name, _)| (name, None))
                .collect(),
            deflate: self.deflate,
            extensions: self.extensions,
            on_handshake: None,
            install: None,
            deferred: Vec::new(),
            state_factory: Arc::new(factory),
            ping_interval: self.ping_interval,
            pong_timeout: self.pong_timeout,
        }
    }
}

impl<S: Send + Sync + 'static> WebSocketBuilder<S> {
    /// Stores connected sessions after their WebSocket upgrade. See [`ServerBuilder::session_store`].
    pub fn session_store(self, store: impl SessionStore<WebSocketState<S>> + 'static) -> Self {
        self.defer(move |builder| builder.session_store(store))
    }

    /// Schedules complete messages before dispatch to handlers or commands.
    /// Inspect the message with [`WebSocketPackage::message`]. Handshakes, partial messages,
    /// control frames and protocol errors bypass the application scheduler.
    pub fn package_handling_scheduler(
        self,
        scheduler: impl PackageHandlingScheduler<WebSocketPackage, WebSocketState<S>>,
    ) -> Self {
        self.defer(move |builder| builder.package_handling_scheduler(MessageScheduler(scheduler)))
    }

    /// Handles every text and binary message. Messages of a session are handled one at a time
    /// unless concurrent package handling is configured.
    pub fn on_message<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(WebSocketSession<S>, Message) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = HandlerResult> + Send + 'static,
    {
        self.install = Some(Box::new(move |builder, settings| {
            builder.package_handler(Handler {
                settings,
                on_message: handler,
            })
        }));
        self
    }

    /// Decides whether to accept a handshake, for example by checking a token in
    /// [`request`](WebSocketSession::request). Returning a [`Rejection`] answers with that HTTP
    /// error and closes the connection; an [`Accept`] may add header fields to the response,
    /// such as a cookie. The session can be given data here, such as the user it belongs to.
    /// WebSocket frames cannot be sent until the handshake is accepted. Send a welcome
    /// message from [`on_connected`](Self::on_connected).
    pub fn on_handshake<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(WebSocketSession<S>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Accept, Rejection>> + Send + 'static,
    {
        self.on_handshake = Some(Box::new(move |session| Box::pin(handler(session))));
        self
    }

    /// Pings every connected client this often. Browsers answer with a pong, which counts as
    /// activity, so with [`pong_timeout`](Self::pong_timeout) connections whose peer vanished are
    /// noticed and closed. The interval must be positive. Default: no pings.
    pub fn ping_interval(mut self, interval: Duration) -> Self {
        self.ping_interval = Some(interval);
        self
    }

    /// Closes connections from which nothing, not even a pong, arrived for this long, with close
    /// code 1001. Checked on every ping, so it takes effect with
    /// [`ping_interval`](Self::ping_interval), and should be at least twice the interval.
    /// Without an explicit ping interval, half this timeout is used. Both durations must be
    /// positive. Default: never.
    pub fn pong_timeout(mut self, timeout: Duration) -> Self {
        self.pong_timeout = Some(timeout);
        self
    }

    /// Dispatches text messages to commands like command lines: the first word of a message is
    /// the key, the rest the arguments, as [`CommandPackage::decode`] reads them; see
    /// [`WebSocketCommands`] and [`WebSocketCommand`](crate::WebSocketCommand). Binary messages
    /// are ignored. This replaces [`on_message`](Self::on_message) as the default handler.
    pub fn commands(
        self,
        configure: impl FnOnce(&mut WebSocketCommands<CommandPackage, S>),
    ) -> Self {
        self.commands_with(text_command, configure)
    }

    /// Dispatches messages to commands, with `mapper` turning each message into a package of
    /// your own type, such as one decoded from JSON. `Ok(None)` skips a message; an error is
    /// handled like one from a handler. This replaces [`on_message`](Self::on_message).
    pub fn commands_with<P, M>(
        self,
        mapper: M,
        configure: impl FnOnce(&mut WebSocketCommands<P, S>),
    ) -> Self
    where
        P: KeyedPackage,
        M: Fn(Message) -> Result<Option<P>, ProtocolError> + Send + Sync + 'static,
    {
        let mut commands = WebSocketCommands::new();
        configure(&mut commands);
        let handler = commands.into_handler(mapper);
        self.on_message(move |session, message| handler(session, message))
    }

    /// Speaks the subprotocol `name`, with handlers of its own: `configure` sets up how its
    /// messages are handled, like SuperSocket's `UseWebSocketMessageHandler(protocol, ..)` and
    /// `UseCommand(protocol, ..)`. Subprotocols are preferred in the order they are added, with
    /// those from [`subprotocols`](Self::subprotocols); the first one a client also offers is
    /// chosen for its connection. A subprotocol without a handler of its own uses the default one.
    ///
    /// ```
    /// use supersocket_websocket::WebSocketServer;
    ///
    /// let builder = WebSocketServer::builder()
    ///     .subprotocol("chat", |chat| {
    ///         chat.on_message(async |session, message| {
    ///             session.send(&message).await?;
    ///             Ok(())
    ///         })
    ///     })
    ///     .subprotocol("calc", |calc| calc.commands(|_commands| {}));
    /// ```
    pub fn subprotocol(
        mut self,
        name: impl Into<String>,
        configure: impl FnOnce(SubprotocolBuilder<S>) -> SubprotocolBuilder<S>,
    ) -> Self {
        let name = name.into();
        let handler = configure(SubprotocolBuilder::new()).handler;
        match self.protocols.iter_mut().find(|(ours, _)| *ours == name) {
            Some((_, existing)) => *existing = handler,
            None => self.protocols.push((name, handler)),
        }
        self
    }

    /// Speaks these subprotocols, in order of preference after those added before, handling
    /// their messages with the default handler. The first subprotocol a client also offers is
    /// chosen; see [`WebSocketSession::protocol`].
    pub fn subprotocols(mut self, protocols: impl IntoIterator<Item = impl Into<String>>) -> Self {
        for protocol in protocols {
            let name = protocol.into();
            if !self.protocols.iter().any(|(ours, _)| *ours == name) {
                self.protocols.push((name, None));
            }
        }
        self
    }

    /// Offers per-message compression (RFC 7692 `permessage-deflate`) to clients, which browsers
    /// and most libraries accept; see [`CompressionOptions`](crate::CompressionOptions) for what
    /// is negotiated and what it costs. Default: no compression.
    #[cfg(feature = "deflate")]
    pub fn compression(mut self, options: crate::CompressionOptions) -> Self {
        self.deflate = Some(options);
        self
    }

    /// Registers a server-side WebSocket extension factory negotiated against matching client
    /// `Sec-WebSocket-Extensions` offers during the opening handshake; see
    /// [`WebSocketExtensionFactory`].
    pub fn extension(mut self, factory: impl WebSocketExtensionFactory) -> Self {
        self.extensions.push(Arc::new(factory));
        self
    }

    /// Runs when a session has completed its handshake.
    pub fn on_connected<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(WebSocketSession<S>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.defer(move |builder| {
            builder.on_connected(move |session| handler(WebSocketSession::from(session)))
        })
    }

    /// Runs after a connected session closed. [`close_frame`](WebSocketSession::close_frame)
    /// tells what the client said when it closed.
    pub fn on_closed<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(WebSocketSession<S>, CloseReason) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        self.defer(move |builder| {
            builder
                .on_closed(move |session, reason| handler(WebSocketSession::from(session), reason))
        })
    }

    /// Decides what happens when handling a message fails or times out; see
    /// [`ServerBuilder::on_error`].
    pub fn on_error<F, Fut>(self, handler: F) -> Self
    where
        F: Fn(WebSocketSession<S>, PackageError) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ErrorAction> + Send + 'static,
    {
        self.defer(move |builder| {
            builder.on_error(move |session, error| handler(WebSocketSession::from(session), error))
        })
    }

    /// Adds a middleware. It sees sessions when they connect, before their handshake.
    pub fn middleware(self, middleware: impl Middleware<WebSocketState<S>>) -> Self {
        self.defer(move |builder| builder.middleware(middleware))
    }

    /// Decides whether to serve a connection before anything is read from it; see
    /// [`ServerBuilder::on_accept`].
    pub fn on_accept(
        self,
        accept: impl Fn(&ConnectionInfo) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.defer(move |builder| builder.on_accept(accept))
    }

    /// Runs `configure` on every accepted TCP connection; see
    /// [`ServerBuilder::configure_socket`].
    pub fn configure_socket(
        self,
        configure: impl Fn(&tokio::net::TcpStream) + Send + Sync + 'static,
    ) -> Self {
        self.defer(move |builder| builder.configure_socket(configure))
    }

    /// Wraps the stream of every connection; see [`ServerBuilder::stream_layer`].
    pub fn stream_layer(self, layer: impl StreamLayer) -> Self {
        self.defer(move |builder| builder.stream_layer(layer))
    }

    /// Creates the reader and writer before the WebSocket upgrade.
    /// See [`ServerBuilder::connection_factory`].
    pub fn connection_factory(self, factory: impl ConnectionFactory) -> Self {
        self.defer(move |builder| builder.connection_factory(factory))
    }

    /// Customizes TCP and Unix listeners using [`ServerBuilder::configure_listeners`].
    /// The closure runs at [`build`](Self::build) on the final listener options, including
    /// listeners added after this call.
    pub fn configure_listeners(
        self,
        configure: impl FnMut(&ListenOptions, ListenerSetup) -> ListenerSetup + Send + 'static,
    ) -> Self {
        self.defer(move |builder| builder.configure_listeners(configure))
    }

    /// Registers a shared service that handlers reach through [`ServerInfo::service`].
    pub fn service<T: Any + Send + Sync>(self, service: T) -> Self {
        self.defer(move |builder| builder.service(service))
    }

    /// Listens on `address` with plain TCP, such as `"0.0.0.0:4040"`. A listener with TLS gives
    /// `wss://`; set it up with [`configure`](Self::configure).
    pub fn listen(mut self, address: impl Into<String>) -> Self {
        self.options.listeners.push(ListenOptions::new(address));
        self
    }

    /// Listens on the Unix domain socket at `path`, on Unix; see [`ListenOptions::unix`].
    pub fn listen_unix(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.options.listeners.push(ListenOptions::unix(path));
        self
    }

    /// Accepts connections from a listener of your own; see [`ServerBuilder::listener`].
    pub fn listener(self, listener: impl Listener) -> Self {
        self.defer(move |builder| builder.listener(listener))
    }

    /// Binds a custom listener when [`WebSocketServer::start`] runs; see
    /// [`ServerBuilder::listener_factory`].
    pub fn listener_factory(self, factory: impl ListenerFactory) -> Self {
        self.defer(move |builder| builder.listener_factory(factory))
    }

    /// Changes the options in place.
    pub fn configure(mut self, configure: impl FnOnce(&mut ServerOptions)) -> Self {
        configure(&mut self.options);
        self
    }

    /// Replaces the options, for example with ones loaded from a config file.
    pub fn options(mut self, options: ServerOptions) -> Self {
        self.options = options;
        self
    }

    /// Checks the options and builds the server.
    pub fn build(self) -> Result<WebSocketServer<S>, Error> {
        let keepalive = Keepalive::from_options(self.ping_interval, self.pong_timeout)?;
        for factory in &self.extensions {
            let name = factory.name();
            if !is_token(name) {
                return Err(Error::InvalidOptions(format!(
                    "invalid WebSocket extension token {name:?}"
                )));
            }
            if self.deflate.is_some() && name.eq_ignore_ascii_case("permessage-deflate") {
                return Err(Error::InvalidOptions(
                    "permessage-deflate is already configured via compression()".into(),
                ));
            }
        }

        let max_size = self.options.max_package_length;
        let deflate = self.deflate;
        let extensions: Arc<[Arc<dyn WebSocketExtensionFactory>]> = self.extensions.into();
        let settings = Settings {
            protocols: self.protocols,
            on_handshake: self.on_handshake,
        };
        let state_factory = self.state_factory;
        let builder = Server::builder(move || {
            HeadFilter::with_extensions(Role::Server, max_size, deflate, extensions.clone())
        })
        .session_with(move |connection| WebSocketState::new(state_factory(connection)))
        .options(self.options)
        .require_handshake();
        let mut builder = match self.install {
            Some(install) => install(builder, settings),
            None => builder.package_handler(Handler {
                settings,
                on_message: ignore_message::<S>,
            }),
        };
        for deferred in self.deferred {
            builder = deferred(builder);
        }
        Ok(WebSocketServer {
            server: builder.build()?,
            keepalive,
            stop: CancellationToken::new(),
            watchdog: std::sync::Mutex::new(None),
        })
    }

    fn defer(
        mut self,
        apply: impl FnOnce(CoreBuilder<S>) -> CoreBuilder<S> + Send + 'static,
    ) -> Self {
        self.deferred.push(Box::new(apply));
        self
    }
}

impl<S> fmt::Debug for WebSocketBuilder<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WebSocketBuilder")
            .field("options", &self.options)
            .field(
                "subprotocols",
                &self
                    .protocols
                    .iter()
                    .map(|(name, _)| name.as_str())
                    .collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

fn ignore_message<S>(_: WebSocketSession<S>, _: Message) -> std::future::Ready<HandlerResult> {
    std::future::ready(Ok(()))
}

struct Settings<S> {
    protocols: Vec<(String, Option<MessageHandler<S>>)>,
    on_handshake: Option<HandshakeHandler<S>>,
}

struct MessageScheduler<T>(T);

impl<S, T> PackageHandlingScheduler<WebSocketPackage, WebSocketState<S>> for MessageScheduler<T>
where
    S: Send + Sync + 'static,
    T: PackageHandlingScheduler<WebSocketPackage, WebSocketState<S>>,
{
    async fn schedule(
        &self,
        task: PackageTask<'_, WebSocketPackage, WebSocketState<S>>,
    ) -> HandlerResult {
        if task.package().message().is_none() {
            return task.run().await;
        }

        self.0.schedule(task).await
    }
}

/// Speaks the WebSocket protocol on every session: answers the handshake, pings and the closing
/// handshake, and hands messages to the application.
struct Handler<S, F> {
    settings: Settings<S>,
    on_message: F,
}

impl<S, F, Fut> PackageHandler<WebSocketPackage, WebSocketState<S>> for Handler<S, F>
where
    S: Send + Sync + 'static,
    F: Fn(WebSocketSession<S>, Message) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = HandlerResult> + Send + 'static,
{
    async fn handle(
        &self,
        session: &Session<WebSocketState<S>>,
        package: WebSocketPackage,
    ) -> HandlerResult {
        let package = package.0;
        if !session.is_handshake_complete() {
            // Frames sent before the handshake was answered are ignored.
            match package {
                Package::Handshake(head) => self.handshake(session, head).await,
                Package::Upgraded(upgraded) => self.upgraded(session, *upgraded),
                _ => {}
            }
            return Ok(());
        }
        match package {
            Package::Message(message) => {
                let websocket = WebSocketSession::from(session.clone());
                return match session.handler.get() {
                    Some(handler) => handler(websocket, message).await,
                    None => (self.on_message)(websocket, message).await,
                };
            }
            Package::Ping(payload) => {
                if !session.sending.is_closing() {
                    let _ = send_frame(session, FIN | OP_PONG, &payload).await;
                }
            }
            Package::Close(frame) => {
                let code = frame.as_ref().map(|frame| frame.code);
                if let Some(frame) = frame {
                    let _ = session.close_frame.set(frame);
                }
                if !session.sending.start_close() {
                    // The client answered our close frame: the closing handshake is complete.
                    session.close(CloseReason::LocalClosed);
                } else {
                    // The client started closing: answer with its code, then close.
                    let _ = send_close(session, code, "");
                    session.close(CloseReason::RemoteClosed);
                }
            }
            Package::Violation(code, why) => {
                tracing::debug!(%code, %why, "WebSocket protocol violation");
                if session.sending.start_close() {
                    let _ = send_close(session, Some(code), &why);
                }
                session.close(CloseReason::ProtocolError);
            }
            Package::Fragment | Package::Pong(_) | Package::Handshake(_) | Package::Upgraded(_) => {
            }
        }
        Ok(())
    }

    async fn closing(&self, session: &Session<WebSocketState<S>>, reason: CloseReason) {
        let code = match reason {
            // The client is gone or cannot be written to.
            CloseReason::RemoteClosed | CloseReason::SocketError => return,
            CloseReason::ServerShutdown | CloseReason::Timeout => CloseCode::GOING_AWAY,
            CloseReason::ProtocolError => CloseCode::PROTOCOL_ERROR,
            CloseReason::ApplicationError | CloseReason::InternalError => CloseCode::INTERNAL_ERROR,
            _ => CloseCode::NORMAL,
        };
        if session.sending.start_close() {
            let _ = send_close(session, Some(code), "");
        }
    }
}

impl<S: Send + Sync + 'static, F> Handler<S, F> {
    async fn handshake(
        &self,
        session: &Session<WebSocketState<S>>,
        handshake: Result<Box<Handshake>, HeadError>,
    ) {
        let read = handshake.map_err(Rejection::from).and_then(|handshake| {
            let handshake = *handshake;
            let (request, key) = read_request(handshake.head)?;
            Ok((
                request,
                key,
                handshake.deflate,
                handshake.extension_response,
                handshake.outbound,
            ))
        });
        let (request, key, deflate, extension_response, outbound) = match read {
            Ok(accepted) => accepted,
            Err(rejection) => return reject(session, &rejection).await,
        };
        let chosen = self.settings.protocols.iter().find(|(ours, _)| {
            request
                .subprotocols()
                .any(|offered| offered == ours.as_str())
        });
        if let Some((protocol, handler)) = chosen {
            let _ = session.protocol.set(protocol.clone());
            if let Some(handler) = handler {
                let _ = session.handler.set(handler.clone());
            }
        }
        if let Some(accepted) = &deflate {
            let _ = session.compression.set(accepted.encoder());
        }
        if let Some(outbound) = outbound {
            let _ = session.outbound.set(outbound);
        }
        if let Some(response) = &extension_response {
            let _ = session.negotiated_extensions.set(response.clone());
        }
        let _ = session.request.set(request);
        let accept = match &self.settings.on_handshake {
            Some(validate) => match validate(WebSocketSession::from(session.clone())).await {
                Ok(accept) => accept,
                Err(rejection) => return reject(session, &rejection).await,
            },
            None => Accept::new(),
        };
        let response = accept_response(
            &key,
            chosen.map(|(protocol, _)| protocol.as_str()),
            extension_response.as_deref(),
            &accept,
        );
        if session.send(response).await.is_ok() {
            session.complete_handshake();
        }
    }

    fn upgraded(&self, session: &Session<WebSocketState<S>>, upgraded: UpgradedSession) {
        if let Some(protocol) = upgraded.protocol {
            if let Some((_, Some(handler))) = self
                .settings
                .protocols
                .iter()
                .find(|(ours, _)| *ours == protocol)
            {
                let _ = session.handler.set(handler.clone());
            }
            let _ = session.protocol.set(protocol);
        }
        if let Some(request) = upgraded.request {
            let _ = session.request.set(request);
        }
        if let Some(encoder) = upgraded
            .deflate
            .as_ref()
            .map(crate::deflate::Accepted::encoder)
        {
            let _ = session.compression.set(encoder);
        }
        if let Some(outbound) = upgraded.outbound {
            let _ = session.outbound.set(outbound);
        }
        session.complete_handshake();
    }
}

async fn reject<S>(session: &Session<S>, rejection: &Rejection) {
    tracing::debug!(
        status = rejection.status(),
        message = rejection.message(),
        "WebSocket handshake rejected"
    );
    let _ = session.send(rejection.response()).await;
    session.close(CloseReason::Rejected);
}

/// Pings the connected sessions every interval, and closes those that have been silent for the
/// pong timeout, until `stop` is cancelled.
async fn run_keepalive<S: Send + Sync + 'static>(
    server: Server<WebSocketPackage, WebSocketState<S>>,
    keepalive: Keepalive,
    stop: CancellationToken,
) {
    let mut ticks = tokio::time::interval(keepalive.ping_interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    ticks.tick().await;
    loop {
        tokio::select! {
            () = stop.cancelled() => return,
            _ = ticks.tick() => {}
        }
        let now = std::time::Instant::now();
        server.info().sessions().for_each(|session| {
            if session.sending.is_closing() || session.is_closed() {
                return;
            }
            let silent = now.saturating_duration_since(session.last_received_time());
            if keepalive
                .pong_timeout
                .is_some_and(|timeout| silent > timeout)
            {
                tracing::debug!(session = session.id(), ?silent, "no pong, closing");
                let _ = WebSocketSession::from(session.clone()).close(CloseCode::GOING_AWAY, "");
                session.close(CloseReason::Timeout);
                return;
            }
            // A session whose send buffer is full is busy anyway; skip it this time.
            let _ = try_send_frame(session, FIN | OP_PING, b"");
        });
    }
}

/// Queues a frame with the first byte `first` without waiting; see
/// [`Session::try_send_vectored`].
pub(crate) fn try_send_frame<S>(session: &Session<S>, first: u8, payload: &[u8]) -> io::Result<()> {
    let mut header = [0; MAX_HEADER_SIZE];
    let size = encode_header(first, payload.len(), None, &mut header);
    session.try_send_vectored(&[&header[..size], payload])
}

/// Sends a frame with the first byte `first` without copying the payload into a buffer first.
pub(crate) async fn send_frame<S>(
    session: &Session<WebSocketState<S>>,
    first: u8,
    payload: &[u8],
) -> io::Result<()> {
    // The transport can start closing while a send waits for fragments or compression.
    // The shutdown hook uses send_close directly, before the queue is sealed.
    if session.sending.is_closing() || session.is_closed() {
        return Err(closing());
    }

    let mut header = [0; MAX_HEADER_SIZE];
    let size = encode_header(first, payload.len(), None, &mut header);
    session.send_vectored(&[&header[..size], payload]).await
}

/// Queues a close frame as the last data of the session, so that no frame can follow it, not
/// even one that another task is sending at the same moment.
pub(crate) fn send_close<S>(
    session: &Session<S>,
    code: Option<CloseCode>,
    reason: &str,
) -> io::Result<()> {
    let mut frame = [0; MAX_CLOSE_FRAME];
    let length = close_frame(code, reason, None, &mut frame);
    session.send_last(&frame[..length])
}
