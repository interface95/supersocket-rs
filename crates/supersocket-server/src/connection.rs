use std::{
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::{
        Arc,
        atomic::{Ordering, fence},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use bytes::BytesMut;
use supersocket_connection::{
    BoxStream, InlineSendGuard, PackageReader, QueueWriter, ReadError, ReadOptions, Rewind,
    catch_panic, catch_panic_sync,
};
use supersocket_proto::BoxFilter;
use tokio::{
    io::{AsyncRead, AsyncWrite},
    net::TcpStream,
    task::JoinSet,
    time::Instant,
};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

use crate::{
    FilterContext, ListenerSetup, ServerOptions,
    options::{PackageHandling, checked_deadline},
    proxy_protocol,
    scheduler::DynPackageHandlingScheduler,
    server::{
        Endpoint, ErrorAction, ErrorHandler, PackageError, Permit, ServerInner, handle_with_limit,
    },
    session::{CloseReason, ConnectionInfo, Session, SessionState},
};

/// Bytes carried over from the previous protocol, with an optional decoded handshake.
/// Boxing the first package keeps its size out of every ordinary connection task.
pub(crate) enum InitialInput<P> {
    Buffered(BytesMut),
    Negotiated {
        handshake: Box<P>,
        filter: BoxFilter<P>,
        buffered: BytesMut,
    },
}

impl<P> Default for InitialInput<P> {
    fn default() -> Self {
        Self::Buffered(BytesMut::new())
    }
}

/// Serves a TCP connection accepted on a plain listener.
pub(crate) async fn serve<P: Send + 'static, S: SessionState>(
    server: Arc<ServerInner<P, S>>,
    stream: TcpStream,
    listener: Arc<Endpoint>,
    permit: Option<Permit>,
    deadline: Instant,
    on_worker: bool,
) {
    let Some((id, span, connection)) = accept(&server, &stream, &listener, deadline) else {
        return;
    };
    async move {
        // Counts against the connection limit until the session is over.
        let _permit = permit;
        // Set up in a block of its own, so that nothing of it is kept while the session runs.
        let Some(session) = ({
            let (mut stream, mut connection) = (stream, connection);
            let Some(buffered) = read_proxy_header(
                &listener,
                &mut stream,
                &mut connection,
                &server.shutdown,
                deadline,
            )
            .await
            else {
                return;
            };
            if !admit(&server, &connection) {
                return;
            }
            let (reader, writer) = stream.into_split();
            start(
                &server,
                id,
                connection,
                reader,
                writer,
                InitialInput::Buffered(buffered),
                deadline,
                on_worker,
            )
        }) else {
            return;
        };
        session.await;
    }
    .instrument(span)
    .await
}

/// Serves a TCP connection accepted on a TLS listener. Each kind of connection runs in a task of
/// its own type, so that plain connections do not carry the handshake's state, nor these the
/// state of stream layers.
#[cfg(feature = "tls")]
pub(crate) async fn serve_tls<P: Send + 'static, S: SessionState>(
    server: Arc<ServerInner<P, S>>,
    stream: TcpStream,
    listener: Arc<Endpoint>,
    permit: Option<Permit>,
    deadline: Instant,
    on_worker: bool,
) {
    let Some((id, span, connection)) = accept(&server, &stream, &listener, deadline) else {
        return;
    };
    async move {
        let _permit = permit;
        let Some(session) = ({
            let (mut stream, mut connection) = (stream, connection);
            let Some(buffered) = read_proxy_header(
                &listener,
                &mut stream,
                &mut connection,
                &server.shutdown,
                deadline,
            )
            .await
            else {
                return;
            };
            if !admit(&server, &connection) {
                return;
            }
            let tls = listener.tls.as_ref().expect("a TLS listener");
            // Bytes that arrived with a PROXY protocol header are the start of the handshake.
            // Boxed, so that the session does not keep the handshake's state.
            let stream = Rewind::new(buffered.freeze(), stream);
            let Some(stream) = Box::pin(setup_io(
                &server.shutdown,
                deadline,
                "TLS handshake",
                tls.accept(stream),
            ))
            .await
            else {
                return;
            };

            connection.secure = true;
            connection.tls = Some(Box::new(crate::TlsInfo::new(stream.get_ref().1)));
            let (reader, writer) = tokio::io::split(stream);
            start(
                &server,
                id,
                connection,
                reader,
                writer,
                InitialInput::default(),
                deadline,
                on_worker,
            )
        }) else {
            return;
        };
        session.await;
    }
    .instrument(span)
    .await
}

/// Serves a TCP connection on a server with stream layers, after the PROXY protocol header and
/// the TLS handshake where the listener asks for them.
pub(crate) async fn serve_layered_tcp<P: Send + 'static, S: SessionState>(
    server: Arc<ServerInner<P, S>>,
    stream: TcpStream,
    listener: Arc<Endpoint>,
    permit: Option<Permit>,
    deadline: Instant,
    on_worker: bool,
) {
    let Some((id, span, connection)) = accept(&server, &stream, &listener, deadline) else {
        return;
    };
    async move {
        let _permit = permit;
        serve_endpoint(
            &server, id, stream, connection, &listener, deadline, on_worker,
        )
        .await;
    }
    .instrument(span)
    .await
}

/// Serves a connection accepted on a Unix socket listener: like a TCP connection with stream
/// layers, without addresses or socket settings.
#[cfg(unix)]
pub(crate) async fn serve_unix<P: Send + 'static, S: SessionState>(
    server: Arc<ServerInner<P, S>>,
    stream: tokio::net::UnixStream,
    listener: Arc<Endpoint>,
    permit: Option<Permit>,
    deadline: Instant,
    on_worker: bool,
) {
    if deadline_expired(deadline) {
        tracing::debug!("connection setup timed out");
        return;
    }

    let id = server.next_session_id();
    let span = tracing::debug_span!("session", id, remote = tracing::field::Empty);

    async move {
        let _permit = permit;
        serve_endpoint(
            &server,
            id,
            stream,
            ConnectionInfo::default(),
            &listener,
            deadline,
            on_worker,
        )
        .await;
    }
    .instrument(span)
    .await
}

/// Sets up a connection accepted on a listener of the options, where the stream is not a plain
/// TCP one: the PROXY protocol header and the TLS handshake where the listener asks for them,
/// then the stream layers and the session.
async fn serve_endpoint<P: Send + 'static, S: SessionState, IO>(
    server: &Arc<ServerInner<P, S>>,
    id: u64,
    stream: IO,
    connection: ConnectionInfo,
    listener: &Endpoint,
    deadline: Instant,
    on_worker: bool,
) where
    IO: AsyncRead + AsyncWrite + Send + Unpin + 'static,
{
    let (mut stream, mut connection) = (stream, connection);
    let Some(buffered) = read_proxy_header(
        listener,
        &mut stream,
        &mut connection,
        &server.shutdown,
        deadline,
    )
    .await
    else {
        return;
    };
    if !admit(server, &connection) {
        return;
    }
    let stream = Rewind::new(buffered.freeze(), stream);
    #[cfg(feature = "tls")]
    let stream: BoxStream = if let Some(tls) = &listener.tls {
        let Some(stream) = Box::pin(setup_io(
            &server.shutdown,
            deadline,
            "TLS handshake",
            tls.accept(stream),
        ))
        .await
        else {
            return;
        };

        connection.secure = true;
        connection.tls = Some(Box::new(crate::TlsInfo::new(stream.get_ref().1)));
        Box::new(stream)
    } else {
        Box::new(stream)
    };
    #[cfg(not(feature = "tls"))]
    let stream = Box::new(stream);

    serve_layered(
        server,
        id,
        stream,
        connection,
        Some(&listener.setup),
        InitialInput::default(),
        deadline,
        on_worker,
    )
    .await;
}

/// Serves a connection handed over with [`Server::serve_connection`](crate::Server::serve_connection).
pub(crate) async fn serve_stream<P: Send + 'static, S: SessionState>(
    server: Arc<ServerInner<P, S>>,
    stream: BoxStream,
    connection: ConnectionInfo,
    setup: Option<Arc<ListenerSetup>>,
    initial: InitialInput<P>,
    permit: Option<Permit>,
    deadline: Instant,
) {
    if deadline_expired(deadline) {
        tracing::debug!("connection setup timed out");
        return;
    }

    let id = server.next_session_id();
    let span = tracing::debug_span!("session", id, remote = %connection.remote_addr);

    async {
        let _permit = permit;
        if !admit(&server, &connection) {
            return;
        }
        serve_layered(
            &server,
            id,
            stream,
            connection,
            setup.as_deref(),
            initial,
            deadline,
            false,
        )
        .await;
    }
    .instrument(span)
    .await
}

/// Runs the accept hook; `false` means the connection is dropped.
fn admit<P, S>(server: &ServerInner<P, S>, connection: &ConnectionInfo) -> bool {
    let Some(on_accept) = &server.on_accept else {
        return true;
    };
    match catch_panic_sync(|| on_accept(connection)) {
        Ok(true) => true,
        Ok(false) => {
            tracing::debug!("connection refused by the accept hook");
            false
        }
        Err(panic) => {
            tracing::error!(%panic, "accept hook panicked");
            false
        }
    }
}

/// Wraps `stream` with the stream layers, in the order they were added, then runs the session.
#[allow(clippy::too_many_arguments)]
async fn serve_layered<P: Send + 'static, S: SessionState>(
    server: &Arc<ServerInner<P, S>>,
    id: u64,
    stream: BoxStream,
    connection: ConnectionInfo,
    local: Option<&ListenerSetup>,
    initial: InitialInput<P>,
    deadline: Instant,
    on_worker: bool,
) {
    let wrapping = async {
        let mut stream = stream;
        for layer in server.layers(local) {
            stream = layer.wrap(stream, &connection).await?;
        }

        Ok::<_, std::io::Error>(stream)
    };

    let factory = local
        .and_then(|setup| setup.factory.as_deref())
        .or(server.setup.factory.as_deref());
    if let Some(factory) = factory {
        let create = async { factory.create(wrapping.await?, &connection).await };
        let Some(parts) = setup_io(&server.shutdown, deadline, "connection factory", create).await
        else {
            return;
        };

        if let Some(session) = start(
            server,
            id,
            connection,
            parts.reader,
            parts.writer,
            initial,
            deadline,
            on_worker,
        ) {
            session.await;
        }
        return;
    }

    // Preserve the concrete halves on transports that do not need custom I/O halves.
    let Some(stream) = setup_io(&server.shutdown, deadline, "stream layers", wrapping).await else {
        return;
    };
    let (reader, writer) = tokio::io::split(stream);
    if let Some(session) = start(
        server, id, connection, reader, writer, initial, deadline, on_worker,
    ) {
        session.await;
    }
}

/// All setup stages share the original connection deadline and stop on server shutdown.
async fn setup_io<T>(
    shutdown: &tokio_util::sync::CancellationToken,
    deadline: Instant,
    stage: &'static str,
    setup: impl Future<Output = std::io::Result<T>>,
) -> Option<T> {
    if shutdown.is_cancelled() {
        return None;
    }

    if deadline_expired(deadline) {
        tracing::debug!(stage, "connection setup timed out");
        return None;
    }

    let result = tokio::select! {
        biased;
        () = shutdown.cancelled() => return None,
        () = tokio::time::sleep_until(deadline) => {
            tracing::debug!(stage, "connection setup timed out");
            return None;
        }
        result = catch_panic(setup) => result,
    };
    match result {
        Ok(Ok(io)) => Some(io),
        Ok(Err(error)) => {
            tracing::debug!(stage, %error, "connection setup failed");
            None
        }
        Err(panic) => {
            tracing::error!(stage, %panic, "connection setup panicked");
            None
        }
    }
}

/// Applies the socket settings to an accepted connection and gives it an id and a span.
/// `None` when the connection is already gone or its handshake deadline has passed.
fn accept<P, S>(
    server: &ServerInner<P, S>,
    stream: &TcpStream,
    listener: &Endpoint,
    deadline: Instant,
) -> Option<(u64, tracing::Span, ConnectionInfo)> {
    if deadline_expired(deadline) {
        tracing::debug!("connection setup timed out");
        return None;
    }

    let (Ok(remote_addr), Ok(local_addr)) = (stream.peer_addr(), stream.local_addr()) else {
        return None;
    };
    listener.configure(stream);
    if let Some(configure) = &server.configure_socket {
        if let Err(panic) = catch_panic_sync(|| configure(stream)) {
            tracing::error!(%panic, "socket configuration panicked");
            return None;
        }
    }
    let id = server.next_session_id();
    let span = tracing::debug_span!("session", id, remote = %remote_addr);
    Some((id, span, ConnectionInfo::new(remote_addr, local_addr)))
}

// The clock may have advanced since the options were validated. Reject a new connection if
// its deadline is no longer representable, and never let an overflow prevent cleanup.
pub(crate) fn handshake_deadline<P, S>(server: &ServerInner<P, S>) -> Option<Instant> {
    let deadline = checked_deadline(
        Instant::now(),
        server.info.current_options().handshake_timeout,
    );
    if deadline.is_none() {
        tracing::error!("handshake deadline out of range");
    }

    deadline
}

#[inline]
fn deadline_expired(deadline: Instant) -> bool {
    Instant::now() >= deadline
}

fn close_deadline<P, S>(server: &ServerInner<P, S>) -> Instant {
    let now = Instant::now();
    checked_deadline(now, server.info.current_options().close_timeout).unwrap_or(now)
}

/// Reads the PROXY protocol header where the listener expects one, and records what it says.
/// Returns the bytes read past it, or `None` when the connection must be dropped.
async fn read_proxy_header(
    listener: &Endpoint,
    stream: &mut (impl AsyncRead + Unpin),
    connection: &mut ConnectionInfo,
    shutdown: &tokio_util::sync::CancellationToken,
    deadline: Instant,
) -> Option<BytesMut> {
    if !listener.options.proxy_protocol {
        return Some(BytesMut::new());
    }

    let header = proxy_protocol::read_header(stream, connection.remote_addr);
    let (info, rest) = setup_io(shutdown, deadline, "PROXY header", header).await?;
    connection.set_proxy(info);
    tracing::Span::current().record("remote", tracing::field::display(connection.remote_addr));
    Some(rest)
}

fn read_options(options: &ServerOptions) -> ReadOptions {
    ReadOptions {
        max_package_length: options.max_package_length,
        receive_buffer_size: options.receive_buffer_size,
    }
}

/// Creates the session and the reader of its packages, which starts with `initial`, and returns
/// the task that runs the session; `None` when the pipeline filter cannot be created.
#[allow(clippy::too_many_arguments)]
fn start<P, S, R, W>(
    server: &Arc<ServerInner<P, S>>,
    id: u64,
    connection: ConnectionInfo,
    reader: R,
    writer: W,
    initial: InitialInput<P>,
    deadline: Instant,
    on_worker: bool,
) -> Option<impl Future<Output = ()> + use<P, S, R, W>>
where
    P: Send + 'static,
    S: SessionState,
    R: AsyncRead + Send + Unpin + 'static,
    W: AsyncWrite + Send + Unpin + 'static,
{
    if deadline_expired(deadline) {
        tracing::debug!("connection setup timed out");
        return None;
    }

    let state = match catch_panic_sync(|| (server.session_factory)(&connection)) {
        Ok(state) => state,
        Err(panic) => {
            tracing::error!(%panic, "creating the session state panicked");
            return None;
        }
    };
    let (handshake, filter, buffered) = match initial {
        InitialInput::Buffered(bytes) => (None, None, bytes),
        InitialInput::Negotiated {
            handshake,
            filter,
            buffered,
        } => (Some(handshake), Some(filter), buffered),
    };
    let filter = match catch_panic_sync(|| {
        let mut filter = filter.unwrap_or_else(|| {
            server.filter_factory.create(FilterContext {
                session_id: id,
                connection: &connection,
                state: &state,
            })
        });
        filter.set_context(&state);
        filter
    }) {
        Ok(filter) => filter,
        Err(panic) => {
            tracing::error!(%panic, "creating the pipeline filter panicked");
            return None;
        }
    };

    if deadline_expired(deadline) {
        tracing::debug!("connection setup timed out");
        return None;
    }

    let limits = read_options(&server.info.current_options());
    let packages = PackageReader::with_buffered(reader, filter, limits, buffered);
    let session = Session::new(
        id,
        connection,
        state,
        !server.handshake_required,
        server.shutdown.child_token(),
        server.info.clone(),
    );
    Some(run_session(
        server.clone(),
        session,
        packages,
        writer,
        handshake,
        deadline,
        on_worker,
    ))
}

/// Makes sure a session never outlives its connection task, even if the task unwinds: the send
/// queue closes, any pending detach handover is cancelled, and the session leaves the container.
/// On the normal path these already happened and repeating them has no effect.
struct Cleanup<S> {
    session: Session<S>,
}

impl<S> Drop for Cleanup<S> {
    fn drop(&mut self) {
        self.session.close(CloseReason::InternalError);
        self.session.close_send_queue();
        self.session.hand_over(None);
        self.session.server().sessions().remove(&self.session);
        self.session.mark_closed();
    }
}

/// Drives a session's outbound [`QueueWriter`] inline on the connection's own task.
struct SessionWriter<'a, S, W> {
    session: &'a Session<S>,
    writer: Option<QueueWriter<'a, W, Arc<ServerOptions>>>,
    registered_waker: Option<Waker>,
}

impl<'a, S, W> SessionWriter<'a, S, W>
where
    W: AsyncWrite + Unpin,
{
    fn new(session: &'a Session<S>, writer: W, send_timeout: Option<Duration>) -> Self {
        Self {
            session,
            writer: Some(session.send_queue().writer(writer, send_timeout)),
            registered_waker: None,
        }
    }

    #[inline]
    fn inline_guard(&mut self) -> Option<InlineSendGuard<'_>> {
        self.writer.as_mut().map(QueueWriter::enter_inline)
    }

    #[inline]
    fn needs_poll(&self, cx: &Context<'_>) -> bool {
        let Some(qw) = &self.writer else {
            return false;
        };

        qw.has_work()
            || !self
                .registered_waker
                .as_ref()
                .is_some_and(|waker| waker.will_wake(cx.waker()))
    }

    fn poll_step(&mut self, cx: &mut Context<'_>) -> (Poll<()>, bool) {
        let Some(qw) = &self.writer else {
            return (Poll::Ready(()), false);
        };
        if qw.is_finished() {
            return (Poll::Ready(()), false);
        }

        if !self.needs_poll(cx) {
            return (Poll::Pending, false);
        }

        let outcome = catch_panic_sync(|| {
            self.writer
                .as_mut()
                .expect("writer is present")
                .poll_drain(cx)
        });
        match outcome {
            Ok(Poll::Pending) => {
                if self.writer.as_ref().is_some_and(|qw| !qw.has_work())
                    && !self
                        .registered_waker
                        .as_ref()
                        .is_some_and(|waker| waker.will_wake(cx.waker()))
                {
                    self.registered_waker = Some(cx.waker().clone());
                }

                (Poll::Pending, false)
            }
            Ok(Poll::Ready(Ok(()))) => (Poll::Ready(()), false),
            Ok(Poll::Ready(Err(error))) => {
                self.writer = None;
                tracing::debug!(session = self.session.id(), %error, "send failed");
                let reason = if error.kind() == io::ErrorKind::TimedOut {
                    CloseReason::Timeout
                } else {
                    CloseReason::SocketError
                };
                self.session.close(reason);
                (Poll::Ready(()), true)
            }
            Err(panic) => {
                self.writer = None;
                self.session.close_send_queue();
                tracing::error!(session = self.session.id(), %panic, "session writer panicked");
                self.session.close(CloseReason::InternalError);
                (Poll::Ready(()), true)
            }
        }
    }

    async fn drive<F: Future>(&mut self, future: F) -> F::Output {
        let mut future = pin!(future);
        poll_fn(|cx| {
            loop {
                // If a previous batch is still in flight or pending on entry, give the writer
                // fresh coop budget first so a busy reader/handler loop cannot starve writes.
                // Falling through on failure lets `future` observe `is_closed()` at once.
                if self.writer.as_ref().is_some_and(QueueWriter::has_work) {
                    let _ = self.poll_step(cx);
                }

                let output = {
                    let _inline = self.inline_guard();
                    future.as_mut().poll(cx)
                };
                if let Poll::Ready(output) = output {
                    // Best-effort non-blocking flush of anything queued right before returning.
                    if self.writer.as_ref().is_some_and(QueueWriter::has_work) {
                        let _ = self.poll_step(cx);
                    }

                    return Poll::Ready(output);
                }

                // `_inline` has been dropped, resetting `inline_active = false` with `SeqCst`
                // before `poll_step` checks `has_pending`. Drain any newly queued bytes inline
                // and keep `cx.waker()` registered for off-task senders.
                let (_, closed) = self.poll_step(cx);
                if closed {
                    // Re-poll `future` immediately so `read_loop` / `register` exits in this poll.
                    continue;
                }

                return Poll::Pending;
            }
        })
        .await
    }

    async fn finish(mut self) -> Option<W> {
        poll_fn(|cx| self.poll_step(cx).0).await;
        self.writer.and_then(QueueWriter::into_inner)
    }
}

async fn run_session<P, S, R, W>(
    server: Arc<ServerInner<P, S>>,
    session: Session<S>,
    mut packages: PackageReader<R, P>,
    writer: W,
    initial_handshake: Option<Box<P>>,
    deadline: Instant,
    on_worker: bool,
) where
    P: Send + 'static,
    S: SessionState,
    R: AsyncRead + Send + Unpin + 'static,
    W: AsyncWrite + Send + Unpin + 'static,
{
    let mut writer = SessionWriter::new(&session, writer, server.info.options().send_timeout);
    let _cleanup = Cleanup {
        session: session.clone(),
    };

    if let Err(reason) = writer.drive(register(&server, &session, deadline)).await {
        tracing::debug!(%reason, "session registration failed");
        let _ = tokio::time::timeout_at(close_deadline(&server), writer.finish()).await;
        return;
    }

    let mut connected = false;
    let reason = writer
        .drive(read_loop(
            &server,
            &session,
            &mut packages,
            &mut connected,
            initial_handshake,
            deadline,
        ))
        .await;
    session.close(reason);
    let reason = session.close_reason().unwrap_or(CloseReason::Unknown);

    // Let the protocol queue a goodbye, send what is still queued (unless the peer stops
    // reading), and close the connection before the closed events run. A connection that is
    // taken over gets no goodbye and stays open.
    let deadline = close_deadline(&server);
    let detaching = reason == CloseReason::Detached;
    if connected && !detaching {
        if let Some(closing) = server
            .package_handler
            .as_ref()
            .and_then(|handler| handler.closing(&session, reason))
        {
            if let Err(panic) =
                catch_panic(tokio::time::timeout_at(deadline, writer.drive(closing))).await
            {
                tracing::error!(%panic, "PackageHandler::closing panicked");
            }
        }
    }
    if detaching {
        session.detach_send_queue();
    } else {
        session.close_send_queue();
    }
    let transport = tokio::time::timeout_at(deadline, writer.finish())
        .await
        .ok()
        .flatten();
    if detaching {
        let (reader, buffered) = packages.into_parts();
        let lease = on_worker.then(|| server.clone_pool_lease()).flatten();
        session.hand_over(transport.map(|writer| match lease {
            Some(lease) => crate::Detached::with_lease(reader, writer, buffered, lease),
            None => crate::Detached {
                reader: Box::new(reader),
                writer: Box::new(writer),
                buffered,
            },
        }));
    } else {
        drop(packages);
        session.hand_over(None);
    }
    server.info.sessions().remove(&session);
    for middleware in server.middlewares.iter().rev() {
        if let Err(panic) =
            catch_panic(async { middleware.unregister_session(&session).await }).await
        {
            tracing::error!(%panic, "Middleware::unregister_session panicked");
        }
    }
    tracing::debug!(%reason, "session closed");
    if !connected {
        return;
    }
    if let Err(panic) = catch_panic(async { S::on_closed(&session, reason).await }).await {
        tracing::error!(%panic, "SessionState::on_closed panicked");
    }
    if let Some(handler) = &server.on_closed {
        if let Err(panic) = catch_panic(async { handler(session.clone(), reason).await }).await {
            tracing::error!(%panic, "closed handler panicked");
        }
    }
}

/// Publish only if the session is still open. Once a hook starts, its closed event is due
/// even if the hook is cancelled while waiting for room in the send queue.
async fn connect<P, S: SessionState>(
    server: &ServerInner<P, S>,
    session: &Session<S>,
    connected: &mut bool,
) {
    let callbacks = async {
        if !server.info.sessions().try_add(session) {
            return;
        }

        *connected = true;
        tracing::debug!("session connected");

        if let Err(panic) = catch_panic(async { S::on_connected(session).await }).await {
            tracing::error!(%panic, "SessionState::on_connected panicked");
        }

        if session.is_closed() {
            return;
        }

        if let Some(handler) = &server.on_connected {
            if let Err(panic) = catch_panic(async { handler(session.clone()).await }).await {
                tracing::error!(%panic, "connected handler panicked");
            }
        }
    };
    tokio::select! {
        biased;
        () = session.closed() => {}
        () = callbacks => {}
    }
}

/// Registers within the connection's handshake deadline. Rejection, panic, timeout or closure
/// rolls back only the middleware that already accepted the session, in reverse order.
async fn register<P, S: SessionState>(
    server: &ServerInner<P, S>,
    session: &Session<S>,
    deadline: Instant,
) -> Result<(), CloseReason> {
    for (index, middleware) in server.middlewares.iter().enumerate() {
        let result = if session.is_closed() {
            Err(cancelled_reason(server))
        } else if deadline_expired(deadline) {
            Err(CloseReason::Timeout)
        } else {
            tokio::select! {
                biased;
                () = session.closed() => Err(cancelled_reason(server)),
                () = tokio::time::sleep_until(deadline) => Err(CloseReason::Timeout),
                accepted = catch_panic(async { middleware.register_session(session).await }) => {
                    match accepted {
                        Ok(true) => Ok(()),
                        Ok(false) => Err(CloseReason::Rejected),
                        Err(panic) => {
                            tracing::error!(%panic, "Middleware::register_session panicked");
                            Err(CloseReason::Rejected)
                        }
                    }
                }
            }
        };
        if let Err(reason) = result {
            rollback_registration(server, session, index, reason).await;
            return Err(reason);
        }
    }

    if deadline_expired(deadline) {
        rollback_registration(
            server,
            session,
            server.middlewares.len(),
            CloseReason::Timeout,
        )
        .await;
        return Err(CloseReason::Timeout);
    }

    Ok(())
}

async fn rollback_registration<P, S: SessionState>(
    server: &ServerInner<P, S>,
    session: &Session<S>,
    registered: usize,
    reason: CloseReason,
) {
    session.close(reason);

    // Rollback may try to send into a full queue or await a pending handover.
    // Reject new sends while the writer drains any reply already accepted.
    session.close_send_queue();
    session.hand_over(None);
    for middleware in server.middlewares[..registered].iter().rev() {
        if let Err(panic) =
            catch_panic(async { middleware.unregister_session(session).await }).await
        {
            tracing::error!(%panic, "Middleware::unregister_session panicked");
        }
    }
}

/// Reads packages and hands them to the package handler until the session ends. Returns why it
/// ended. A session that must complete a handshake does that first; once it has, it connects and
/// `connected` is set.
async fn read_loop<P, S, R>(
    server: &Arc<ServerInner<P, S>>,
    session: &Session<S>,
    packages: &mut PackageReader<R, P>,
    connected: &mut bool,
    initial_handshake: Option<Box<P>>,
    deadline: Instant,
) -> CloseReason
where
    P: Send + 'static,
    S: SessionState,
    R: AsyncRead + Unpin,
{
    let close_token = session.close_token().clone();
    if !session.is_handshake_complete() {
        // Boxed, so that the read loop of every session does not carry the handshake's state.
        if let Err(reason) = Box::pin(handshake(
            server,
            session,
            packages,
            initial_handshake,
            deadline,
        ))
        .await
        {
            return reason;
        }
    }

    connect(server, session, connected).await;
    let mut in_flight = JoinSet::new();
    let mut handling = server.info.options().package_handling;
    let mut handler_timeout = server.info.options().package_handling_timeout;
    let mut updates = server.info.watch_options();
    if let Some(updates) = &mut updates {
        // Options may have changed while the handshake or connected callback was running.
        updates.mark_changed();
    }

    // A remote EOF must wake blocked error replies before we can join their tasks. Keep
    // ordinary handlers alive to finish work already accepted, including a final response.
    let read_done = (server.on_error.is_some()
        && (updates.is_some() || matches!(handling, PackageHandling::Concurrent { .. })))
    .then(|| close_token.child_token());
    let mut closing = pin!(close_token.cancelled());
    let mut closing_waker: Option<Waker> = None;

    // Only the package decoded right after a read counts its handling time from that read:
    // a package that was already buffered waited for earlier handlers.
    let mut read_at = None;
    let reason = loop {
        // Recheck before decoding, including after an idle read and between buffered packages.
        // A handler keeps the deadline and scheduling mode it was dispatched with.
        if let Some(rx) = updates
            .as_mut()
            .filter(|rx| rx.has_changed().unwrap_or(false))
        {
            let options = rx.borrow_and_update();
            packages.set_options(read_options(&options));
            handling = options.package_handling;
            handler_timeout = options.package_handling_timeout;
        }

        // Wait before decoding: a handler may detach, in which case the next package must
        // still be in the reader. Switching to serial drains all previous concurrent work.
        if !in_flight.is_empty() {
            while in_flight.try_join_next().is_some() {}

            let capacity = match handling {
                PackageHandling::Serial => 1,
                PackageHandling::Concurrent { max_in_flight } => max_in_flight,
            };
            if in_flight.len() >= capacity {
                // Waiting on an earlier handler must not charge the buffered bytes.
                read_at = None;

                // Raising the limit must free a buffered package even if no handler finishes.
                let changed = async {
                    if let Some(rx) = &mut updates {
                        if rx.changed().await.is_ok() {
                            // changed() marked it seen. Refresh the snapshot at the loop head.
                            rx.mark_changed();
                            return;
                        }
                    }

                    std::future::pending().await
                };
                tokio::select! {
                    biased;
                    () = close_token.cancelled() => break cancelled_reason(server),
                    () = changed => {}
                    _ = in_flight.join_next() => {}
                }

                continue;
            }
        }

        if session.is_closed() {
            break cancelled_reason(server);
        }

        // A stream can become one-way while fill() is pending. In that case even the
        // bytes it just read must not be offered to the next request decoder.
        if session.dispatch_stopped() {
            break tokio::select! {
                biased;
                () = close_token.cancelled() => cancelled_reason(server),
                read = catch_panic(packages.discard_until_eof()) => match read {
                    Ok(Ok(())) => CloseReason::RemoteClosed,
                    Ok(Err(error)) => undecodable(ReadError::Io(error)),
                    Err(panic) => reader_panicked(panic),
                }
            };
        }

        let package = match packages.try_next_with_context(Some(session.state())) {
            Ok(Some(package)) => package,
            Ok(None) if packages.is_eof() => break CloseReason::RemoteClosed,
            Err(error) => break undecodable(error),
            Ok(None) => {
                let read = {
                    let mut filling = pin!(catch_panic(packages.fill()));
                    let polled = poll_fn(|cx| {
                        if session.is_closed() {
                            return Poll::Ready(None);
                        }

                        if let Poll::Ready(read) = filling.as_mut().poll(cx) {
                            return Poll::Ready(Some(read));
                        }

                        if !closing_waker
                            .as_ref()
                            .is_some_and(|waker| waker.will_wake(cx.waker()))
                        {
                            if closing.as_mut().poll(cx).is_ready() {
                                session.mark_closing();
                                return Poll::Ready(None);
                            }

                            closing_waker = Some(cx.waker().clone());
                        }

                        fence(Ordering::SeqCst);
                        if session.is_closed() {
                            return Poll::Ready(None);
                        }

                        Poll::Pending
                    })
                    .await;
                    let Some(read) = polled else {
                        break cancelled_reason(server);
                    };

                    read
                };
                read_at = match received(session, read) {
                    Ok(time) => time,
                    Err(reason) => break reason,
                };

                // EOF decoders can still produce a package that fills the last concurrent
                // slot. Wake pending error replies before waiting for that slot again.
                if packages.is_eof() {
                    if let Some(done) = &read_done {
                        done.cancel();
                    }
                }

                continue;
            }
        };

        let package_read_at = read_at.take();
        match handling {
            PackageHandling::Serial => {
                handle_package(
                    server,
                    session,
                    package,
                    package_read_at,
                    server.scheduler.as_deref(),
                    None,
                    handler_timeout,
                )
                .await
            }
            PackageHandling::Concurrent { .. } => {
                if session.is_closed() {
                    break cancelled_reason(server);
                }

                // A spawned handler can start long after the read, and must not be charged for
                // that wait.
                let (server, session) = (server.clone(), session.clone());
                let read_done = read_done.clone();
                in_flight.spawn(async move {
                    if session.dispatch_stopped() {
                        return;
                    }

                    handle_package(
                        &server,
                        &session,
                        package,
                        None,
                        server.scheduler.as_deref(),
                        read_done.as_ref(),
                        handler_timeout,
                    )
                    .await
                });
            }
        }
    };

    if let Some(read_done) = read_done {
        read_done.cancel();
    }

    // Let packages still being handled finish; each one is bounded by the handling timeout.
    while in_flight.join_next().await.is_some() {}
    reason
}

/// Handles packages one at a time until the session completes its handshake. Fails with the
/// reason to close the session when it ends first or `deadline` passes.
async fn handshake<P, S, R>(
    server: &ServerInner<P, S>,
    session: &Session<S>,
    packages: &mut PackageReader<R, P>,
    mut initial: Option<Box<P>>,
    deadline: Instant,
) -> Result<(), CloseReason>
where
    P: Send + 'static,
    S: SessionState,
    R: AsyncRead + Unpin,
{
    let close_token = session.close_token();
    let mut timeout = pin!(tokio::time::sleep_until(deadline));
    loop {
        if session.is_closed() {
            return Err(cancelled_reason(server));
        }

        if session.is_handshake_complete() {
            return Ok(());
        }

        if deadline_expired(deadline) {
            return timed_out(session);
        }

        // A multi-package handshake keeps its original deadline. The next package uses
        // the same live limits as application data, including after a pending read.
        let handler_timeout = {
            let options = server.info.current_options();
            packages.set_options(read_options(&options));
            options.package_handling_timeout
        };
        let decoded = match initial.take() {
            Some(package) => Ok(Some(*package)),
            None => packages.try_next_with_context(Some(session.state())),
        };
        let package = match decoded {
            Ok(Some(package)) => package,
            Ok(None) if packages.is_eof() => return Err(CloseReason::RemoteClosed),
            Ok(None) => {
                let filling = pin!(packages.fill());
                let read = tokio::select! {
                    biased;
                    _ = close_token.cancelled() => return Err(cancelled_reason(server)),
                    () = &mut timeout => return timed_out(session),
                    read = catch_panic(filling) => read,
                };
                received(session, read)?;
                continue;
            }
            Err(error) => return Err(undecodable(error)),
        };

        // The deadline also limits handling the handshake, such as a slow validation.
        tokio::select! {
            biased;
            () = close_token.cancelled() => return Err(cancelled_reason(server)),
            () = handle_package(server, session, package, None, None, None, handler_timeout) => {}
            () = &mut timeout => return timed_out(session),
        }
    }
}

/// The handshake deadline passed: unless something completed the handshake meanwhile, the
/// session must close.
fn timed_out<S>(session: &Session<S>) -> Result<(), CloseReason> {
    if session.is_handshake_complete() {
        return Ok(());
    }
    tracing::debug!("handshake timed out");
    Err(CloseReason::Timeout)
}

/// What a read means for the session: when data arrived, `None` at the end of the stream, or
/// the reason to close it.
fn received<S>(
    session: &Session<S>,
    read: Result<Result<usize, ReadError>, String>,
) -> Result<Option<std::time::Instant>, CloseReason> {
    // A custom transport can panic in poll_read, including when a failed writer poisoned
    // the mutex shared by tokio::io::split. Still run the normal session cleanup.
    match read.map_err(reader_panicked)? {
        // The filter gets a chance to decode final packages before the session closes.
        Ok(0) => Ok(None),
        Ok(_) => Ok(Some(session.touch())),
        Err(error) => {
            tracing::debug!(%error, "read failed");
            Err(CloseReason::SocketError)
        }
    }
}

fn reader_panicked(panic: String) -> CloseReason {
    tracing::error!(%panic, "session reader panicked");
    CloseReason::InternalError
}

/// The reason to close a session whose data could not be decoded.
fn undecodable(error: ReadError) -> CloseReason {
    match error {
        ReadError::Io(error) => {
            tracing::debug!(%error, "read failed");
            CloseReason::SocketError
        }
        ReadError::FilterPanicked(panic) => {
            tracing::error!(%panic, "pipeline filter panicked");
            CloseReason::InternalError
        }
        error => {
            tracing::debug!(%error, "closing session");
            CloseReason::ProtocolError
        }
    }
}

// When the session closed itself its reason is already recorded, so this only matters when the
// whole server is shutting down.
fn cancelled_reason<P, S>(server: &ServerInner<P, S>) -> CloseReason {
    if server.info.is_shutting_down() || server.shutdown.is_cancelled() {
        CloseReason::ServerShutdown
    } else {
        CloseReason::LocalClosed
    }
}

/// Handles `package` within the package handling timeout, which counts from `received` if
/// given, and runs the error handler if that fails.
async fn handle_package<P: Send + 'static, S: SessionState>(
    server: &ServerInner<P, S>,
    session: &Session<S>,
    package: P,
    received: Option<std::time::Instant>,
    scheduler: Option<&dyn DynPackageHandlingScheduler<P, S>>,
    read_done: Option<&CancellationToken>,
    limit: Duration,
) {
    let Some(handler) = &server.package_handler else {
        return;
    };
    let key = session.recent_key();

    let mut request_error = None;
    let handled = match (scheduler, &server.on_error) {
        // Direct dispatch keeps the common path independent of context storage.
        (None, None | Some(ErrorHandler::Plain(_))) => {
            handle_with_limit(limit, received, key, || handler.handle(session, package)).await
        }
        (Some(scheduler), on_error) => {
            handle_with_limit(limit, received, key, || {
                if let Some(ErrorHandler::WithContext(capture)) = on_error {
                    request_error = Some(capture(&package));
                }
                crate::scheduler::dispatch(scheduler, session, package, handler.as_ref())
            })
            .await
        }
        (None, Some(ErrorHandler::WithContext(capture))) => {
            handle_with_limit(limit, received, key, || {
                request_error = Some(capture(&package));
                handler.handle(session, package)
            })
            .await
        }
    };
    let Err(error) = handled else {
        return;
    };

    let Some(on_error) = &server.on_error else {
        tracing::warn!(%error, "package handling failed");
        return;
    };

    // Extraction failed before the handler ran. Record it even if shutdown
    // concurrently cancelled the session and no error callback can run.
    if matches!(on_error, ErrorHandler::WithContext(_)) && request_error.is_none() {
        if let PackageError::Panicked(panic) = error {
            tracing::error!(%panic, "error context extractor panicked");
        }
        session.close(CloseReason::InternalError);
        return;
    }

    // Closing takes priority. After EOF, still allow an immediately ready error reply.
    let mut callback = pin!(catch_panic(async {
        match on_error {
            ErrorHandler::Plain(callback) => callback(session.clone(), error),
            ErrorHandler::WithContext(_) => {
                let callback = request_error.expect("context was captured before handling");
                callback(session.clone(), error)
            }
        }
        .await
    }));
    let end = read_done.unwrap_or_else(|| session.close_token());
    let mut closed = pin!(end.cancelled());

    // The reply has a limit of its own, from now: the handler's limit may already have counted
    // from the read. With no std read time to start from, it uses Tokio's clock alone, so under a
    // paused test clock even the reply's synchronous work takes no time.
    let started = Instant::now();
    let mut timer: Option<std::pin::Pin<Box<tokio::time::Sleep>>> = None;
    let action = poll_fn(|cx| {
        if session.is_closed() {
            return Poll::Ready(Some(Ok(ErrorAction::Continue)));
        }

        if let Some(timer) = timer.as_mut() {
            if timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(None);
            }
        }

        match callback.as_mut().poll(cx) {
            Poll::Ready(action) => Poll::Ready(Some(action)),
            Poll::Pending if closed.as_mut().poll(cx).is_ready() => {
                Poll::Ready(Some(Ok(ErrorAction::Continue)))
            }
            Poll::Pending if timer.is_some() => Poll::Pending,
            Poll::Pending => {
                // Serial or saturated readers cannot observe EOF while waiting here.
                // Start the timer lazily but include synchronous work on the first poll.
                let deadline = checked_deadline(started, limit).unwrap_or(started);
                if Instant::now() >= deadline {
                    return Poll::Ready(None);
                }
                let mut sleep = Box::pin(tokio::time::sleep_until(deadline));
                let elapsed = sleep.as_mut().poll(cx);
                timer = Some(sleep);
                elapsed.map(|()| None)
            }
        }
    })
    .await;

    match action {
        None => session.close(CloseReason::Timeout),
        Some(Ok(ErrorAction::Close)) => session.close(CloseReason::ApplicationError),
        Some(Ok(ErrorAction::Continue)) => {}
        Some(Err(panic)) => tracing::error!(%panic, "error handler panicked"),
    }
}
