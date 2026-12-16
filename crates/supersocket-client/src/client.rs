use std::{
    fmt,
    future::{Future, poll_fn},
    io,
    net::SocketAddr,
    pin::{Pin, pin},
    sync::{
        Arc, OnceLock, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

use bytes::BytesMut;
use supersocket_connection::{
    PackageReader, ReadError, ReadOptions, SendQueue, catch_panic, catch_panic_sync,
};
use supersocket_proto::{BoxFilter, PackageEncoder, PipelineFilter, ProtocolError};
use tokio::io::{AsyncWrite, ReadHalf, WriteHalf};
use tokio_util::sync::CancellationToken;

use crate::{
    BoxStream, Connection, Connector, TcpConnector, ToEndpoint,
    connector::{DynConnector, connect_through},
};

/// Why an [`EasyClient`] connection ended.
///
/// Two I/O reasons compare equal when their [`ErrorKind`](io::ErrorKind), raw OS error code and
/// formatted message match.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub enum ClientCloseReason {
    /// Closed locally through [`EasyClient::close`], [`ClientSender::close`],
    /// [`ClientSender::start_close`], or by dropping the client and every sender.
    LocalClosed,
    /// The peer closed its side of the connection cleanly.
    Eof,
    /// Reading from the connection failed.
    ReadError(Arc<io::Error>),
    /// Writing queued data or shutting down the writer failed.
    WriteError(Arc<io::Error>),
    /// The peer did not accept sent data within [`ClientOptions::send_timeout`].
    SendTimeout,
    /// Queued data or transport shutdown did not finish within [`ClientOptions::close_timeout`].
    CloseTimeout,
    /// The pipeline filter rejected incoming data.
    ProtocolError(ProtocolError),
    /// An incoming package exceeded [`ClientOptions::max_package_length`].
    PackageTooLarge {
        /// The configured maximum package length in bytes.
        limit: usize,
    },
    /// A transport stream or pipeline filter panicked; the value is the panic message.
    Panicked(String),
}

impl ClientCloseReason {
    /// Whether the connection ended because of a failure or timeout rather than
    /// [`LocalClosed`](Self::LocalClosed) or [`Eof`](Self::Eof).
    pub fn is_error(&self) -> bool {
        !matches!(self, Self::LocalClosed | Self::Eof)
    }

    fn from_read_error(error: ReadError) -> Self {
        match error {
            ReadError::Io(io_error) => Self::ReadError(Arc::new(io_error)),
            ReadError::Protocol(protocol) => Self::ProtocolError(protocol),
            ReadError::TooLarge { limit } => Self::PackageTooLarge { limit },
            ReadError::FilterPanicked(message) => Self::Panicked(message),
            other => Self::ProtocolError(ProtocolError::new(other.to_string())),
        }
    }

    fn from_borrowed_read_error(error: &ReadError) -> Self {
        match error {
            ReadError::Io(io_error) => {
                let cloned = match io_error.raw_os_error() {
                    Some(code) => io::Error::from_raw_os_error(code),
                    None => io::Error::new(io_error.kind(), io_error.to_string()),
                };
                Self::ReadError(Arc::new(cloned))
            }
            ReadError::Protocol(protocol) => Self::ProtocolError(protocol.clone()),
            ReadError::TooLarge { limit } => Self::PackageTooLarge { limit: *limit },
            ReadError::FilterPanicked(message) => Self::Panicked(message.clone()),
            other => Self::ProtocolError(ProtocolError::new(other.to_string())),
        }
    }
}

impl PartialEq for ClientCloseReason {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::LocalClosed, Self::LocalClosed) => true,
            (Self::Eof, Self::Eof) => true,
            (Self::ReadError(left), Self::ReadError(right))
            | (Self::WriteError(left), Self::WriteError(right)) => {
                left.kind() == right.kind()
                    && left.raw_os_error() == right.raw_os_error()
                    && left.to_string() == right.to_string()
            }
            (Self::SendTimeout, Self::SendTimeout) => true,
            (Self::CloseTimeout, Self::CloseTimeout) => true,
            (Self::ProtocolError(left), Self::ProtocolError(right)) => left == right,
            (Self::PackageTooLarge { limit: left }, Self::PackageTooLarge { limit: right }) => {
                left == right
            }
            (Self::Panicked(left), Self::Panicked(right)) => left == right,
            _ => false,
        }
    }
}

impl Eq for ClientCloseReason {}

impl fmt::Display for ClientCloseReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::LocalClosed => f.write_str("local closed"),
            Self::Eof => f.write_str("eof"),
            Self::ReadError(error) => write!(f, "read error: {error}"),
            Self::WriteError(error) => write!(f, "write error: {error}"),
            Self::SendTimeout => f.write_str("send timeout"),
            Self::CloseTimeout => f.write_str("close timeout"),
            Self::ProtocolError(error) => fmt::Display::fmt(error, f),
            Self::PackageTooLarge { limit } => {
                write!(f, "package exceeds the maximum length of {limit} bytes")
            }
            Self::Panicked(message) => write!(f, "panicked: {message}"),
        }
    }
}

/// Options of an [`EasyClient`].
#[derive(Debug, Clone, PartialEq)]
pub struct ClientOptions {
    /// Largest package the filter may buffer before it is an error. Default: 1 MiB.
    pub max_package_length: usize,
    /// How much to read at a time while a package is incomplete. Zero selects the default of 4 KiB.
    pub receive_buffer_size: usize,
    /// Once this much data is waiting to be sent, `send` waits for it to drain. Default: 64 KiB.
    pub send_buffer_limit: usize,
    /// Close the connection when the server does not accept sent data for this long.
    /// Default: never.
    pub send_timeout: Option<Duration>,
    /// How long connecting, including proxy and TLS handshakes, may take. Default: 10 seconds.
    pub connect_timeout: Duration,
    /// How long a closing connection may take to send data that is still queued. Default:
    /// 5 seconds.
    pub close_timeout: Duration,
}

impl Default for ClientOptions {
    fn default() -> Self {
        Self {
            max_package_length: 1024 * 1024,
            receive_buffer_size: 4 * 1024,
            send_buffer_limit: 64 * 1024,
            send_timeout: None,
            connect_timeout: Duration::from_secs(10),
            close_timeout: Duration::from_secs(5),
        }
    }
}

type FilterFactory<P> = Arc<dyn Fn() -> BoxFilter<P> + Send + Sync>;

/// Builds an [`EasyClient`]. Created by [`EasyClient::builder`]. A builder can be kept and used
/// again, for example to reconnect, and cloned.
pub struct ClientBuilder<P> {
    filter: FilterFactory<P>,
    tcp: TcpConnector,
    transport: Option<Arc<dyn DynConnector>>,
    proxy: Option<Arc<dyn DynConnector>>,
    layers: Vec<Arc<dyn DynConnector>>,
    options: ClientOptions,
}

impl<P> Clone for ClientBuilder<P> {
    fn clone(&self) -> Self {
        Self {
            filter: self.filter.clone(),
            tcp: self.tcp.clone(),
            transport: self.transport.clone(),
            proxy: self.proxy.clone(),
            layers: self.layers.clone(),
            options: self.options.clone(),
        }
    }
}

impl<P: Send + 'static> ClientBuilder<P> {
    /// Opens each connection with `transport` instead of the default TCP connector.
    /// It receives `None` as its previous connection and runs before all layers added with
    /// [`connector`](Self::connector). Configure socket options on the transport itself.
    ///
    /// Setting both a transport and a [`proxy`](Self::proxy) makes [`connect`](Self::connect)
    /// return [`io::ErrorKind::InvalidInput`] before either connector runs.
    pub fn transport(mut self, transport: impl Connector) -> Self {
        self.transport = Some(Arc::new(transport));
        self
    }

    /// Connects through `proxy` instead of directly, like setting `EasyClient.Proxy`.
    /// Cannot be combined with [`transport`](Self::transport).
    pub fn proxy(mut self, proxy: impl Connector) -> Self {
        self.proxy = Some(Arc::new(proxy));
        self
    }

    /// Wraps the connection in TLS, like setting `EasyClient.Security`.
    #[cfg(feature = "tls")]
    pub fn tls(self, tls: crate::TlsConnector) -> Self {
        self.connector(tls)
    }

    /// Adds a connector that wraps the connection. Connectors added this way, including
    /// [`tls`](Self::tls), run in the order they were added, after the connection is opened.
    pub fn connector(mut self, connector: impl Connector) -> Self {
        self.layers.push(Arc::new(connector));
        self
    }

    /// Binds the default TCP socket to `address`. Ignored with a custom transport or proxy.
    pub fn local_addr(mut self, address: SocketAddr) -> Self {
        self.tcp = self.tcp.local_addr(address);
        self
    }

    /// Whether to disable Nagle's algorithm on the default TCP socket. Default: `true`.
    /// Ignored with a custom transport or proxy.
    pub fn no_delay(mut self, no_delay: bool) -> Self {
        self.tcp = self.tcp.no_delay(no_delay);
        self
    }

    /// Changes the options in place.
    pub fn configure(mut self, configure: impl FnOnce(&mut ClientOptions)) -> Self {
        configure(&mut self.options);
        self
    }

    /// Replaces the options.
    pub fn options(mut self, options: ClientOptions) -> Self {
        self.options = options;
        self
    }

    /// Connects to `target`, which is a `"host:port"` string, a socket address or an
    /// [`Endpoint`](crate::Endpoint).
    pub async fn connect(&self, target: impl ToEndpoint) -> io::Result<EasyClient<P>> {
        let target = target.to_endpoint()?;
        let first: &dyn DynConnector = match (self.transport.as_deref(), self.proxy.as_deref()) {
            (Some(_), Some(_)) => {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "a custom transport and a proxy cannot both open the connection",
                ));
            }
            (Some(first), None) | (None, Some(first)) => first,
            (None, None) => &self.tcp,
        };

        let layers = self.layers.iter().map(|layer| &**layer);
        let connecting = connect_through(std::iter::once(first).chain(layers), &target, None);
        let connection = tokio::time::timeout(self.options.connect_timeout, connecting)
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("connecting to {target} timed out"),
                )
            })??;
        Ok(EasyClient::from_connection(
            connection,
            (self.filter)(),
            &self.options,
        ))
    }
}

/// A connection to a server, like SuperSocket's `EasyClient`.
///
/// Receive packages with [`receive`](Self::receive), or hand them to a handler with
/// [`start_receive`](Self::start_receive). Send from any task through a [`ClientSender`]. When the
/// client and all its senders are dropped, queued data is sent and the connection is closed.
pub struct EasyClient<P> {
    receiver: Receiver<P>,
    sender: ClientSender,
}

impl<P: Send + 'static> EasyClient<P> {
    /// Starts building a client. `make_filter` creates the pipeline filter that cuts what the
    /// server sends into packages, once per connection, so a builder can connect many times.
    pub fn builder<F, M>(make_filter: M) -> ClientBuilder<P>
    where
        M: Fn() -> F + Send + Sync + 'static,
        F: PipelineFilter<Package = P>,
    {
        ClientBuilder {
            filter: Arc::new(move || Box::new(make_filter())),
            tcp: TcpConnector::new(),
            transport: None,
            proxy: None,
            layers: Vec::new(),
            options: ClientOptions::default(),
        }
    }

    fn from_connection(
        connection: Connection,
        filter: BoxFilter<P>,
        options: &ClientOptions,
    ) -> Self {
        let (stream, local_addr, peer_addr) = connection.into_parts();
        let (reader, writer) = tokio::io::split(stream);
        let shared = Arc::new(Shared {
            queue: SendQueue::new(options.send_buffer_limit),
            closing: CancellationToken::new(),
            closed: CancellationToken::new(),
            local_close: AtomicBool::new(false),
            reason: OnceLock::new(),
        });
        tokio::spawn(run_writer(
            WriterGuard(shared.clone()),
            writer,
            options.send_timeout,
            options.close_timeout,
        ));
        let read_options = ReadOptions {
            max_package_length: options.max_package_length,
            receive_buffer_size: options.receive_buffer_size,
        };
        Self {
            receiver: Receiver {
                reader: PackageReader::new(reader, filter, read_options),
                shared: shared.clone(),
                finished: false,
            },
            sender: ClientSender {
                inner: Arc::new(SenderInner {
                    shared,
                    local_addr,
                    peer_addr,
                }),
            },
        }
    }

    /// Waits for the next package. Returns `Ok(None)` once the connection is closed, by either
    /// side. A read or protocol error also closes the connection. After `Ok(None)` or an error,
    /// every call returns `Ok(None)`.
    ///
    /// This is cancel safe: if the future is dropped before it completes, no data is lost.
    pub async fn receive(&mut self) -> Result<Option<P>, ReadError> {
        self.receiver.receive().await
    }

    /// Hands every package to `handler` in a background task, like SuperSocket's
    /// `PackageHandler` event with `StartReceive`. Packages are handled one at a time. Returns a
    /// sender for sending and closing; the task ends when the connection closes. Packages that
    /// arrive while the connection is closing, such as a goodbye from the server, are still
    /// handled; a handler that is still pending once the connection is closed is dropped.
    ///
    /// The task does not keep the connection open: once the returned sender and every clone of it
    /// are dropped, the connection is closed as if the client had been dropped.
    pub fn start_receive<F, Fut>(self, handler: F) -> ClientSender
    where
        F: Fn(ClientSender, P) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        let Self {
            mut receiver,
            sender,
        } = self;
        let connection: Weak<SenderInner> = Arc::downgrade(&sender.inner);
        let shared = receiver.shared.clone();
        tokio::spawn(async move {
            let receiving = async move {
                loop {
                    match receiver.receive_for_handler().await {
                        Ok(Some(package)) => {
                            let Some(inner) = connection.upgrade() else {
                                break;
                            };
                            let handled =
                                match catch_panic_sync(|| handler(ClientSender { inner }, package))
                                {
                                    Ok(handling) => catch_panic(handling).await,
                                    Err(panic) => Err(panic),
                                };
                            if let Err(panic) = handled {
                                tracing::error!(%panic, "client package handler panicked");
                            }
                        }
                        Ok(None) => break,
                        Err(error) => {
                            tracing::debug!(%error, "receive failed");
                            break;
                        }
                    }
                }
            };
            tokio::select! {
                biased;
                () = shared.closed.cancelled() => {},
                result = catch_panic(receiving) => {
                    if let Err(panic) = result {
                        tracing::error!(%panic, "client receive task panicked");
                        shared.record_reason(ClientCloseReason::Panicked(panic));
                    }
                }
            }
            shared.close_transport();
        });
        sender
    }

    /// A handle for sending from other tasks.
    pub fn sender(&self) -> ClientSender {
        self.sender.clone()
    }

    /// Binds `encoder` to a cloneable [`TypedClientSender`] for outbound packages of type `T`.
    pub fn typed_sender<T: ?Sized>(
        &self,
        encoder: impl PackageEncoder<T> + 'static,
    ) -> TypedClientSender<T> {
        self.sender.typed_sender(encoder)
    }

    /// Binds a shared `encoder` to a cloneable [`TypedClientSender`].
    pub fn typed_sender_shared<T: ?Sized>(
        &self,
        encoder: Arc<dyn PackageEncoder<T>>,
    ) -> TypedClientSender<T> {
        self.sender.typed_sender_shared(encoder)
    }

    /// Queues `data` to be sent; see [`ClientSender::send`].
    pub async fn send(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        self.sender.send(data).await
    }

    /// Encodes `package` with `encoder` and queues it; see [`ClientSender::send_package`].
    pub async fn send_package<T: ?Sized>(
        &self,
        encoder: &impl PackageEncoder<T>,
        package: &T,
    ) -> io::Result<()> {
        self.sender.send_package(encoder, package).await
    }

    /// Queues what `write` appends to the send buffer; see [`ClientSender::send_with`].
    pub async fn send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.sender.send_with(write).await
    }

    /// Local address of the socket.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.sender.local_addr()
    }

    /// Address the socket is connected to: the proxy when connecting through one.
    pub fn peer_addr(&self) -> Option<SocketAddr> {
        self.sender.peer_addr()
    }

    /// Whether the connection is closed or closing.
    pub fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    /// Completes once the send queue is closed and the writer has finished.
    pub async fn closed(&self) {
        self.sender.closed().await;
    }

    /// Why the connection ended, once recorded; see [`ClientSender::close_reason`].
    pub fn close_reason(&self) -> Option<ClientCloseReason> {
        self.sender.close_reason()
    }

    /// Stops accepting sends and starts draining the queue without waiting; see
    /// [`ClientSender::start_close`].
    pub fn start_close(&self) {
        self.sender.start_close();
    }

    /// Sends what is queued, then closes the connection; see [`ClientSender::close`].
    pub async fn close(self) {
        self.sender.close().await;
    }
}

impl<P> fmt::Debug for EasyClient<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EasyClient")
            .field("sender", &self.sender)
            .finish_non_exhaustive()
    }
}

/// State of a connection shared by the client, its senders and its writer task.
struct Shared {
    queue: SendQueue,
    /// Cancelled once either side starts closing the connection.
    closing: CancellationToken,
    /// Cancelled once the queue is closed and the writer is done.
    closed: CancellationToken,
    /// Set once local application code requests closing.
    local_close: AtomicBool,
    /// First terminal reason recorded for this connection.
    reason: OnceLock<ClientCloseReason>,
}

impl Shared {
    fn close_transport(&self) {
        self.queue.close();
        self.closing.cancel();
    }

    fn start_local_close(&self) {
        self.local_close.store(true, Ordering::Release);
        self.close_transport();
    }

    fn is_local_close_requested(&self) -> bool {
        self.local_close.load(Ordering::Acquire)
    }

    fn record_reason(&self, reason: ClientCloseReason) {
        let _ = self.reason.set(reason);
    }

    fn close_reason(&self) -> Option<ClientCloseReason> {
        self.reason.get().cloned()
    }
}

/// Created before spawning so cancellation before the first poll also closes the queue.
struct WriterGuard(Arc<Shared>);

impl Drop for WriterGuard {
    fn drop(&mut self) {
        self.0.record_reason(ClientCloseReason::LocalClosed);
        // Reject new sends and wake blocked senders before publishing completion.
        self.0.close_transport();
        self.0.closed.cancel();
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WriterState {
    Idle,
    Writing,
    WriteOrFlush,
    Shutdown,
}

struct TrackedWriter {
    inner: WriteHalf<BoxStream>,
    state: WriterState,
}

impl AsyncWrite for TrackedWriter {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.state = match polled {
            Poll::Ready(Err(_)) => WriterState::WriteOrFlush,
            _ => WriterState::Writing,
        };
        polled
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.inner).poll_flush(cx);
        self.state = match polled {
            Poll::Ready(Ok(())) => WriterState::Idle,
            Poll::Ready(Err(_)) => WriterState::WriteOrFlush,
            Poll::Pending => WriterState::Writing,
        };
        polled
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        // After a failed batch this is best-effort cleanup. Preserve the first failure.
        let polled = Pin::new(&mut self.inner).poll_shutdown(cx);
        if matches!(polled, Poll::Ready(Err(_))) && self.state == WriterState::Idle {
            self.state = WriterState::Shutdown;
        }

        polled
    }
}

/// Writes what is queued until the connection starts closing, then gives the rest
/// `close_timeout` to go out.
async fn run_writer(
    guard: WriterGuard,
    writer: WriteHalf<BoxStream>,
    send_timeout: Option<Duration>,
    close_timeout: Duration,
) {
    let shared = &guard.0;
    let mut writer = TrackedWriter {
        inner: writer,
        state: WriterState::Idle,
    };
    let outcome = catch_panic(async {
        let mut writing = pin!(shared.queue.run_writer(&mut writer, send_timeout));
        tokio::select! {
            biased;
            written = &mut writing => Ok(written),
            () = shared.closing.cancelled() => tokio::time::timeout(close_timeout, writing).await,
        }
    })
    .await;

    match outcome {
        Ok(Ok(Ok(()))) => {
            shared.record_reason(ClientCloseReason::LocalClosed);
        }
        Ok(Ok(Err(error))) => {
            tracing::debug!(%error, "send failed");
            let reason = if writer.state == WriterState::Writing
                && send_timeout.is_some()
                && error.kind() == io::ErrorKind::TimedOut
            {
                ClientCloseReason::SendTimeout
            } else if writer.state == WriterState::Shutdown
                && shared.is_local_close_requested()
                && error.kind() == io::ErrorKind::NotConnected
            {
                ClientCloseReason::LocalClosed
            } else {
                ClientCloseReason::WriteError(Arc::new(error))
            };
            shared.record_reason(reason);
        }
        Ok(Err(_)) => {
            // Dropping just the write half can leave the transport open while the
            // client holds the read half. Attempt shutdown once without waiting.
            let _ = poll_fn(|cx| Poll::Ready(Pin::new(&mut writer.inner).poll_shutdown(cx))).await;
            tracing::debug!("closing timed out");
            shared.record_reason(ClientCloseReason::CloseTimeout);
        }
        Err(panic) => {
            tracing::error!(%panic, "client writer task panicked");
            shared.record_reason(ClientCloseReason::Panicked(panic));
        }
    }
}

enum NextPackage<P> {
    Package(P),
    Eof,
    Closed,
}

/// The receiving side of a connection.
struct Receiver<P> {
    reader: PackageReader<ReadHalf<BoxStream>, P>,
    shared: Arc<Shared>,
    finished: bool,
}

impl<P: Send + 'static> Receiver<P> {
    async fn receive(&mut self) -> Result<Option<P>, ReadError> {
        if self.finished {
            return Ok(None);
        }

        match self.next().await {
            Ok(NextPackage::Package(package)) => Ok(Some(package)),
            Ok(NextPackage::Eof) => {
                self.finished = true;
                if !self.shared.is_local_close_requested() {
                    self.shared.record_reason(ClientCloseReason::Eof);
                }

                self.shared.close_transport();
                Ok(None)
            }
            Ok(NextPackage::Closed) => {
                self.finished = true;
                self.shared.close_transport();
                Ok(None)
            }
            Err(error) => {
                self.finished = true;
                self.shared
                    .record_reason(ClientCloseReason::from_borrowed_read_error(&error));
                self.shared.close_transport();
                Err(error)
            }
        }
    }

    async fn receive_for_handler(&mut self) -> Result<Option<P>, ReadError> {
        if self.finished {
            return Ok(None);
        }

        match self.next().await {
            Ok(NextPackage::Package(package)) => Ok(Some(package)),
            Ok(NextPackage::Eof) => {
                self.finished = true;
                if !self.shared.is_local_close_requested() {
                    self.shared.record_reason(ClientCloseReason::Eof);
                }

                self.shared.close_transport();
                Ok(None)
            }
            Ok(NextPackage::Closed) => {
                self.finished = true;
                self.shared.close_transport();
                Ok(None)
            }
            Err(error) => {
                self.finished = true;
                let debug_copy = ClientCloseReason::from_borrowed_read_error(&error);
                self.shared
                    .record_reason(ClientCloseReason::from_read_error(error));
                self.shared.close_transport();
                Err(match debug_copy {
                    ClientCloseReason::ReadError(io_error) => {
                        ReadError::Io(io::Error::new(io_error.kind(), io_error.to_string()))
                    }
                    ClientCloseReason::ProtocolError(protocol) => ReadError::Protocol(protocol),
                    ClientCloseReason::PackageTooLarge { limit } => ReadError::TooLarge { limit },
                    ClientCloseReason::Panicked(message) => ReadError::FilterPanicked(message),
                    _ => ReadError::Protocol(ProtocolError::new("receive ended")),
                })
            }
        }
    }

    async fn next(&mut self) -> Result<NextPackage<P>, ReadError> {
        loop {
            if let Some(package) = self.reader.try_next()? {
                return Ok(NextPackage::Package(package));
            }
            if self.reader.is_eof() {
                return Ok(NextPackage::Eof);
            }
            tokio::select! {
                biased;
                () = self.shared.closed.cancelled() => return Ok(NextPackage::Closed),
                read = self.reader.fill() => {
                    read?;
                }
            };
        }
    }
}

/// Sends to the server and closes the connection. Cheap to clone; clones refer to the same
/// connection.
#[derive(Clone)]
pub struct ClientSender {
    inner: Arc<SenderInner>,
}

struct SenderInner {
    shared: Arc<Shared>,
    local_addr: Option<SocketAddr>,
    peer_addr: Option<SocketAddr>,
}

impl Drop for SenderInner {
    // The last handle is gone: send what is queued and close.
    fn drop(&mut self) {
        self.shared.start_local_close();
    }
}

impl ClientSender {
    /// Queues `data` to be sent. Data from concurrent calls is never interleaved. Waits while the
    /// send buffer limit is reached, and fails once the connection is closing.
    pub async fn send(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        self.inner.shared.queue.send(data.as_ref()).await
    }

    /// Queues `data` without waiting: fails with [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock)
    /// while the send buffer limit is reached.
    pub fn try_send(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        self.inner.shared.queue.try_send(data.as_ref())
    }

    /// Queues `data` as the last data to send, without waiting for room: later sends fail, while
    /// what is queued is still sent and the client keeps receiving. For a goodbye message that
    /// nothing may follow, such as a WebSocket close frame.
    pub fn send_last(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        self.inner.shared.queue.send_last(data.as_ref())
    }

    /// Encodes `package` with `encoder` straight into the send buffer and queues it like
    /// [`send`](Self::send). An encoding error is reported as
    /// [`ErrorKind::InvalidInput`](io::ErrorKind::InvalidInput).
    pub async fn send_package<T: ?Sized>(
        &self,
        encoder: &impl PackageEncoder<T>,
        package: &T,
    ) -> io::Result<()> {
        self.send_with(|buf| {
            encoder
                .encode(package, buf)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
        })
        .await
    }

    /// Like [`send_package`](Self::send_package) without waiting: fails with
    /// [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock) while the send buffer limit is
    /// reached, in which case `encoder` is not called.
    pub fn try_send_package<T: ?Sized>(
        &self,
        encoder: &impl PackageEncoder<T>,
        package: &T,
    ) -> io::Result<()> {
        self.try_send_with(|buf| {
            encoder
                .encode(package, buf)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
        })
    }

    /// Binds `encoder` to a cloneable [`TypedClientSender`] for outbound packages of type `T`.
    pub fn typed_sender<T: ?Sized>(
        &self,
        encoder: impl PackageEncoder<T> + 'static,
    ) -> TypedClientSender<T> {
        TypedClientSender::new(self.clone(), encoder)
    }

    /// Binds a shared `encoder` to a cloneable [`TypedClientSender`].
    pub fn typed_sender_shared<T: ?Sized>(
        &self,
        encoder: Arc<dyn PackageEncoder<T>>,
    ) -> TypedClientSender<T> {
        TypedClientSender::from_shared(self.clone(), encoder)
    }

    /// Queues what `write` appends to the send buffer, like [`send`](Self::send) without a buffer
    /// in between. `write` runs while the send queue is locked, so it must be quick and must not
    /// wait. It can check [`is_closed`](Self::is_closed) or call [`start_close`](Self::start_close).
    /// Nothing is queued when it fails, and its error is returned; the connection's own errors
    /// are I/O errors.
    pub async fn send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.inner.shared.queue.send_with(write).await
    }

    /// Like [`send_with`](Self::send_with) without waiting: fails with
    /// [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock) while the send buffer limit is
    /// reached, in which case `write` is not called.
    pub fn try_send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.inner.shared.queue.try_send_with(write)
    }

    /// Formats `args` straight into the send buffer and queues it like [`send`](Self::send).
    /// Only while the send buffer limit is reached is the text formatted into a `String` first,
    /// to wait for room. Call it through the [`send_fmt!`](supersocket_connection::send_fmt)
    /// macro, `send_fmt!(sender, "ADD {a} {b}\r\n").await?`: `format_args!` cannot be kept
    /// across an `await` in a `Send` future, and the macro lets go of it in time.
    pub fn send_fmt<'a>(
        &'a self,
        args: fmt::Arguments<'_>,
    ) -> impl Future<Output = io::Result<()>> + Send + use<'a> {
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

    /// Whether the connection is closed or closing.
    pub fn is_closed(&self) -> bool {
        self.inner.shared.queue.is_closed()
    }

    /// Completes once the send queue is closed and the writer has finished.
    /// If transport shutdown is still pending after the close timeout, the transport
    /// may stay open until the client releases its read half.
    pub async fn closed(&self) {
        self.inner.shared.closed.cancelled().await;
    }

    /// Why the connection ended, or `None` while it is still open or still draining after
    /// [`start_close`](Self::start_close). Guaranteed to return `Some` once
    /// [`closed`](Self::closed) completes, and immediately `Some` after [`EasyClient::receive`]
    /// observes peer EOF or a read/protocol error.
    pub fn close_reason(&self) -> Option<ClientCloseReason> {
        self.inner.shared.close_reason()
    }

    /// Stops accepting sends and starts draining the queue without waiting. The writer
    /// gets up to [`close_timeout`](ClientOptions::close_timeout) to finish. Wait for
    /// [`closed`](Self::closed) to observe completion.
    pub fn start_close(&self) {
        self.inner.shared.start_local_close();
    }

    /// Stops accepting sends and waits for [`closed`](Self::closed). Concurrent callers
    /// share the same [`close_timeout`](ClientOptions::close_timeout). At timeout the
    /// writer discards unsent data and attempts shutdown once without waiting.
    pub async fn close(&self) {
        self.start_close();
        self.closed().await;
    }

    /// Local address of the socket.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.inner.local_addr
    }

    /// Address the socket is connected to: the proxy when connecting through one.
    pub fn peer_addr(&self) -> Option<SocketAddr> {
        self.inner.peer_addr
    }
}

impl fmt::Debug for ClientSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ClientSender")
            .field("local_addr", &self.inner.local_addr)
            .field("peer_addr", &self.inner.peer_addr)
            .field("closed", &self.is_closed())
            .finish()
    }
}

/// A [`ClientSender`] bound to a reusable [`PackageEncoder`] for outbound packages of type `T`.
///
/// Cloning is cheap and shares both the underlying connection queue and the encoder instance.
pub struct TypedClientSender<T: ?Sized> {
    sender: ClientSender,
    encoder: Arc<dyn PackageEncoder<T>>,
}

impl<T: ?Sized> Clone for TypedClientSender<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            encoder: self.encoder.clone(),
        }
    }
}

impl<T: ?Sized> fmt::Debug for TypedClientSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedClientSender")
            .field("sender", &self.sender)
            .finish_non_exhaustive()
    }
}

impl<T: ?Sized> TypedClientSender<T> {
    /// Binds `encoder` to `sender`.
    pub fn new(sender: ClientSender, encoder: impl PackageEncoder<T> + 'static) -> Self {
        Self::from_shared(sender, Arc::new(encoder))
    }

    /// Binds a shared `encoder` to `sender`.
    pub fn from_shared(sender: ClientSender, encoder: Arc<dyn PackageEncoder<T>>) -> Self {
        Self { sender, encoder }
    }

    /// Encodes `package` straight into the send buffer and queues it like [`ClientSender::send`].
    pub async fn send(&self, package: &T) -> io::Result<()> {
        self.sender
            .send_with(|buf| {
                self.encoder
                    .encode(package, buf)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
            })
            .await
    }

    /// Encodes `package` without waiting; fails with [`io::ErrorKind::WouldBlock`] while the send
    /// buffer limit is reached, without invoking the encoder.
    pub fn try_send(&self, package: &T) -> io::Result<()> {
        self.sender.try_send_with(|buf| {
            self.encoder
                .encode(package, buf)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
        })
    }

    /// Encodes `package` and queues it as the final data on the connection; see
    /// [`ClientSender::send_last`]. If encoding fails, nothing is queued and the connection is
    /// not sealed.
    pub fn send_last(&self, package: &T) -> io::Result<()> {
        self.sender.inner.shared.queue.send_last_with(|buf| {
            self.encoder
                .encode(package, buf)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
        })
    }

    /// The underlying untyped [`ClientSender`].
    pub fn untyped(&self) -> &ClientSender {
        &self.sender
    }

    /// Consumes this handle and returns the underlying [`ClientSender`].
    pub fn into_untyped(self) -> ClientSender {
        self.sender
    }

    /// Clones the shared [`PackageEncoder`] handle, for example to reuse across reconnects.
    pub fn shared_encoder(&self) -> Arc<dyn PackageEncoder<T>> {
        self.encoder.clone()
    }

    /// Whether the connection is closed or closing.
    pub fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    /// Completes once the send queue is closed and the writer has finished.
    pub async fn closed(&self) {
        self.sender.closed().await;
    }

    /// Why the connection ended, once recorded; see [`ClientSender::close_reason`].
    pub fn close_reason(&self) -> Option<ClientCloseReason> {
        self.sender.close_reason()
    }

    /// Stops accepting sends and starts draining the queue without waiting.
    pub fn start_close(&self) {
        self.sender.start_close();
    }

    /// Stops accepting sends and waits for [`closed`](Self::closed).
    pub async fn close(&self) {
        self.sender.close().await;
    }

    /// Local address of the socket.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.sender.local_addr()
    }

    /// Address the socket is connected to: the proxy when connecting through one.
    pub fn peer_addr(&self) -> Option<SocketAddr> {
        self.sender.peer_addr()
    }
}

#[cfg(test)]
mod tests {
    use supersocket_proto::LineFilter;
    use tokio::io::AsyncReadExt;

    use super::*;

    #[test]
    fn an_encoder_can_inspect_and_start_closing_its_connection() {
        // A reentrant lock would also block the runtime timer.
        let (done, outcome) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            runtime.block_on(async {
                let (stream, mut peer) = tokio::io::duplex(32);
                let client = EasyClient::from_connection(
                    Connection::new(stream),
                    Box::new(LineFilter::default()),
                    &ClientOptions::default(),
                );
                let sender = client.sender();

                sender
                    .try_send_with::<io::Error>(|buf| {
                        assert!(!sender.is_closed());
                        buf.extend_from_slice(b"first");
                        Ok(())
                    })
                    .unwrap();
                sender
                    .send_with::<io::Error>(|buf| {
                        sender.start_close();
                        assert!(sender.is_closed());
                        buf.extend_from_slice(b"last");
                        Ok(())
                    })
                    .await
                    .unwrap();

                assert_eq!(
                    sender.try_send(b"late").unwrap_err().kind(),
                    io::ErrorKind::BrokenPipe
                );
                sender.closed().await;
                let mut bytes = Vec::new();
                peer.read_to_end(&mut bytes).await.unwrap();
                done.send(bytes).unwrap();
            });
        });

        let received = outcome.recv_timeout(Duration::from_secs(3)).unwrap();
        worker.join().unwrap();
        assert_eq!(received, b"firstlast");
    }

    #[tokio::test]
    async fn typed_sender_reuses_one_encoder_and_records_local_close() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        struct NumberedLineEncoder(AtomicUsize);

        impl PackageEncoder<str> for NumberedLineEncoder {
            fn encode(&self, text: &str, buf: &mut BytesMut) -> Result<(), ProtocolError> {
                if text == "reject" {
                    return Err(ProtocolError::new("rejected"));
                }

                let seq = self.0.fetch_add(1, Ordering::SeqCst);
                buf.extend_from_slice(format!("{seq}:{text}\r\n").as_bytes());
                Ok(())
            }
        }

        let (stream, mut peer) = tokio::io::duplex(128);
        let client = EasyClient::from_connection(
            Connection::new(stream),
            Box::new(LineFilter::default()),
            &ClientOptions::default(),
        );
        let first = client.typed_sender(NumberedLineEncoder(AtomicUsize::new(1)));
        let second = first.clone();

        assert_eq!(client.close_reason(), None);
        first.send("alpha").await.unwrap();
        assert_eq!(
            second.try_send("reject").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        second.send_last("omega").unwrap();
        assert_eq!(
            first.try_send("late").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );

        first.close().await;
        assert_eq!(first.close_reason(), Some(ClientCloseReason::LocalClosed));

        let mut bytes = Vec::new();
        peer.read_to_end(&mut bytes).await.unwrap();
        assert_eq!(bytes, b"1:alpha\r\n2:omega\r\n");
    }
}
