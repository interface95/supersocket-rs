use std::{fmt, io, net::SocketAddr, sync::Arc, time::Duration};

use bytes::{BufMut, Bytes, BytesMut};
use supersocket_connection::{ReadError, catch_panic_sync};
use supersocket_proto::{BoxFilter, PackageEncoder, PipelineFilter, ProtocolError};
use tokio::net::UdpSocket;
use tokio_util::sync::CancellationToken;

use crate::{Endpoint, ToEndpoint};

/// Maximum payload bytes a single IPv4/IPv6 UDP packet can carry.
const MAX_UDP_PAYLOAD: usize = 65_535;

/// Passes each received datagram through as a [`Bytes`] package, including empty datagrams.
///
/// Unlike [`TransparentFilter`](supersocket_proto::TransparentFilter), which waits for more bytes
/// when given an empty buffer on a byte stream, `DatagramFilter` yields an empty [`Bytes`] for a
/// zero-byte UDP datagram on [`UdpClient`].
#[derive(Debug, Clone, Copy, Default)]
pub struct DatagramFilter;

impl PipelineFilter for DatagramFilter {
    type Package = Bytes;

    fn filter(&mut self, buf: &mut BytesMut) -> Result<Option<Bytes>, ProtocolError> {
        Ok(Some(buf.split().freeze()))
    }
}

/// Options of a [`UdpClient`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UdpClientOptions {
    /// Largest datagram [`UdpClient::receive`] accepts. A larger datagram is discarded and
    /// reported as [`ReadError::TooLarge`] instead of being truncated into a partial package.
    /// Default: 65,535 bytes.
    pub max_datagram_size: usize,
    /// Largest datagram [`UdpClient::send`] and its package helpers will transmit. Payloads
    /// above this size fail with [`io::ErrorKind::InvalidInput`] before touching the socket,
    /// rather than being split across datagrams. Default: 65,535 bytes.
    pub max_send_size: usize,
    /// How long resolving and connecting the UDP socket may take. Default: 10 seconds.
    pub connect_timeout: Duration,
    /// Optional deadline for a single datagram send when the OS send buffer is full.
    /// Default: never.
    pub send_timeout: Option<Duration>,
}

impl Default for UdpClientOptions {
    fn default() -> Self {
        Self {
            max_datagram_size: MAX_UDP_PAYLOAD,
            max_send_size: MAX_UDP_PAYLOAD,
            connect_timeout: Duration::from_secs(10),
            send_timeout: None,
        }
    }
}

type FilterFactory<P> = Arc<dyn Fn() -> BoxFilter<P> + Send + Sync>;

/// Builds a connected [`UdpClient`]. Created by [`UdpClient::builder`].
///
/// A builder can be cloned and reused across multiple [`connect`](Self::connect) or
/// [`from_socket`](Self::from_socket) calls.
pub struct UdpClientBuilder<P> {
    filter: FilterFactory<P>,
    local_addr: Option<SocketAddr>,
    options: UdpClientOptions,
}

impl<P> Clone for UdpClientBuilder<P> {
    fn clone(&self) -> Self {
        Self {
            filter: self.filter.clone(),
            local_addr: self.local_addr,
            options: self.options.clone(),
        }
    }
}

impl<P> fmt::Debug for UdpClientBuilder<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdpClientBuilder")
            .field("local_addr", &self.local_addr)
            .field("options", &self.options)
            .finish_non_exhaustive()
    }
}

impl<P: Send + 'static> UdpClientBuilder<P> {
    /// Binds the local UDP socket to `address` before connecting.
    ///
    /// When set, candidate remote addresses of a different IP family are skipped during
    /// [`connect`](Self::connect).
    pub fn local_addr(mut self, address: SocketAddr) -> Self {
        self.local_addr = Some(address);
        self
    }

    /// Changes the options in place.
    pub fn configure(mut self, configure: impl FnOnce(&mut UdpClientOptions)) -> Self {
        configure(&mut self.options);
        self
    }

    /// Replaces the options.
    pub fn options(mut self, options: UdpClientOptions) -> Self {
        self.options = options;
        self
    }

    /// Resolves `target`, binds a local UDP socket and connects it to the first compatible
    /// resolved address.
    ///
    /// Note that connecting a UDP socket only associates the default remote peer in the operating
    /// system without sending packets on the wire; when `target` is a hostname that may resolve to
    /// both IPv6 and IPv4, set [`local_addr`](Self::local_addr) if a specific address family is
    /// required.
    pub async fn connect(&self, target: impl ToEndpoint) -> io::Result<UdpClient<P>> {
        let endpoint = target.to_endpoint()?;
        let connecting = async {
            let mut last_error = None;
            for address in endpoint.resolve().await? {
                if self
                    .local_addr
                    .is_some_and(|local| local.is_ipv4() != address.is_ipv4())
                {
                    continue;
                }

                match self.open_address(address).await {
                    Ok(socket) => return Ok(socket),
                    Err(error) => last_error = Some(error),
                }
            }

            Err(last_error.unwrap_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("{endpoint} did not resolve to a usable address"),
                )
            }))
        };

        let socket = tokio::time::timeout(self.options.connect_timeout, connecting)
            .await
            .map_err(|_| {
                io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("connecting to {endpoint} timed out"),
                )
            })??;
        self.build_client(socket, Some(endpoint))
    }

    /// Wraps an already bound and connected [`UdpSocket`].
    ///
    /// Fails with [`io::ErrorKind::NotConnected`] when `socket` has not been connected to a
    /// remote peer.
    pub fn from_socket(&self, socket: UdpSocket) -> io::Result<UdpClient<P>> {
        self.build_client(socket, None)
    }

    async fn open_address(&self, remote: SocketAddr) -> io::Result<UdpSocket> {
        let bind_addr = self.local_addr.unwrap_or_else(|| {
            if remote.is_ipv4() {
                SocketAddr::from(([0, 0, 0, 0], 0))
            } else {
                SocketAddr::from(([0u16; 8], 0))
            }
        });
        let socket = UdpSocket::bind(bind_addr).await?;
        socket.connect(remote).await?;
        Ok(socket)
    }

    fn build_client(
        &self,
        socket: UdpSocket,
        endpoint: Option<Endpoint>,
    ) -> io::Result<UdpClient<P>> {
        let local_addr = socket.local_addr()?;
        let peer_addr = socket.peer_addr()?;
        let remote_endpoint = endpoint.unwrap_or_else(|| Endpoint::from(peer_addr));
        let shared = Arc::new(UdpShared {
            socket,
            local_addr,
            peer_addr,
            remote_endpoint,
            max_send_size: self.options.max_send_size,
            send_timeout: self.options.send_timeout,
            closed: CancellationToken::new(),
        });

        Ok(UdpClient {
            filter: (self.filter)(),
            max_datagram_size: self.options.max_datagram_size,
            pending_datagram: BytesMut::new(),
            sender: UdpClientSender {
                inner: Arc::new(UdpSenderInner(shared)),
            },
        })
    }
}

/// A connected UDP client that transmits one datagram per send without coalescing and decodes
/// incoming datagrams with a [`PipelineFilter`].
///
/// # Datagram and size semantics
///
/// - **No outbound coalescing or splitting**: each [`send`](Self::send) or
///   [`send_package`](Self::send_package) call transmits one UDP datagram. Payloads larger than
///   [`UdpClientOptions::max_send_size`] fail with [`io::ErrorKind::InvalidInput`] before
///   touching the socket.
/// - **Explicit inbound truncation detection**: [`receive`](Self::receive) reads into a probe
///   buffer one byte larger than [`UdpClientOptions::max_datagram_size`] (up to 65,536 bytes).
///   Any datagram exceeding `max_datagram_size` is discarded and reported as
///   [`ReadError::TooLarge`] instead of being truncated into a partial package.
/// - **No cross-datagram coalescing**: if one datagram carries several complete framed packages,
///   subsequent `receive` calls drain them in order; if a datagram ends with incomplete trailing
///   bytes, the leftover bytes are discarded, the filter is reset, and [`ReadError::Protocol`] is
///   returned so the next datagram starts cleanly.
/// - **Cancel safety**: dropping a pending `receive` future before completion never drops an
///   unread datagram or already-buffered packages from the current datagram.
pub struct UdpClient<P> {
    filter: BoxFilter<P>,
    max_datagram_size: usize,
    pending_datagram: BytesMut,
    sender: UdpClientSender,
}

impl<P: Send + 'static> UdpClient<P> {
    /// Starts building a connected UDP client using `make_filter` to decode incoming datagrams.
    pub fn builder<F, M>(make_filter: M) -> UdpClientBuilder<P>
    where
        M: Fn() -> F + Send + Sync + 'static,
        F: PipelineFilter<Package = P>,
    {
        UdpClientBuilder {
            filter: Arc::new(move || Box::new(make_filter())),
            local_addr: None,
            options: UdpClientOptions::default(),
        }
    }

    /// Waits for and decodes the next package.
    ///
    /// Returns `Ok(None)` only after [`close`](Self::close) (or [`UdpClientSender::close`]) has
    /// been called locally; zero-byte UDP datagrams are passed to the [`PipelineFilter`] (use
    /// [`DatagramFilter`] to receive empty datagrams as empty [`Bytes`]).
    ///
    /// This method is cancel safe.
    pub async fn receive(&mut self) -> Result<Option<P>, ReadError> {
        if self.is_closed() {
            self.clear_pending();
            return Ok(None);
        }

        if !self.pending_datagram.is_empty() {
            return self.decode_current_datagram().map(Some);
        }

        let probe_len = self.max_datagram_size.min(MAX_UDP_PAYLOAD) + 1;
        let shared = self.sender.shared();
        loop {
            // Wait without pinning a full-sized packet buffer on each idle client.
            tokio::select! {
                biased;
                () = shared.closed.cancelled() => return Ok(None),
                ready = shared.socket.readable() => ready?,
            }
            let mut datagram = BytesMut::with_capacity(probe_len);
            match shared
                .socket
                .try_recv_buf(&mut (&mut datagram).limit(probe_len))
            {
                Ok(len) if len <= self.max_datagram_size => {
                    self.pending_datagram = datagram;
                    break;
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => continue,
                Err(error) if !is_datagram_oversized(&error) => return Err(ReadError::Io(error)),
                _ => {
                    return Err(ReadError::TooLarge {
                        limit: self.max_datagram_size,
                    });
                }
            }
        }
        self.decode_current_datagram().map(Some)
    }

    fn decode_current_datagram(&mut self) -> Result<P, ReadError> {
        const MAX_SWITCHES: usize = 16;
        let mut switches = 0;

        loop {
            let before = self.pending_datagram.len();
            let step = catch_panic_sync(|| {
                let package = self.filter.filter(&mut self.pending_datagram)?;
                let remaining = self.pending_datagram.len();
                if remaining > before {
                    return Err(ProtocolError::new(
                        "pipeline filter grew its input datagram",
                    ));
                }
                if package.is_some() && remaining != 0 && remaining == before {
                    return Err(ProtocolError::new(
                        "pipeline filter returned a package without consuming datagram bytes",
                    ));
                }
                let next = self.filter.next_filter();
                if package.is_some() || next.is_some() {
                    self.filter.reset();
                }
                Ok::<_, ProtocolError>((package, next))
            });

            let (package, next) = match step {
                Ok(Ok(pair)) => pair,
                Ok(Err(protocol)) => {
                    self.reset_after_bad_datagram();
                    return Err(ReadError::Protocol(protocol));
                }
                Err(panic) => {
                    self.clear_pending();
                    let _ = catch_panic_sync(|| self.filter.reset());
                    return Err(ReadError::FilterPanicked(panic));
                }
            };

            let switched = next.is_some();
            if let Some(next) = next {
                self.filter = next;
            }
            if let Some(package) = package {
                if self.pending_datagram.is_empty() {
                    self.clear_pending();
                }
                return Ok(package);
            }

            if switched {
                switches += 1;
                if switches <= MAX_SWITCHES {
                    continue;
                }
            }

            self.reset_after_bad_datagram();
            return Err(ReadError::Protocol(ProtocolError::new(
                "datagram ended with an incomplete package",
            )));
        }
    }

    fn clear_pending(&mut self) {
        self.pending_datagram = BytesMut::new();
    }

    fn reset_after_bad_datagram(&mut self) {
        self.clear_pending();
        let _ = catch_panic_sync(|| self.filter.reset());
    }

    /// Sends `datagram` as a single UDP datagram; see [`UdpClientSender::send`].
    pub async fn send(&self, datagram: impl AsRef<[u8]>) -> io::Result<()> {
        self.sender.send(datagram).await
    }

    /// Sends `datagram` as a single UDP datagram without waiting; see
    /// [`UdpClientSender::try_send`].
    pub fn try_send(&self, datagram: impl AsRef<[u8]>) -> io::Result<()> {
        self.sender.try_send(datagram)
    }

    /// Encodes `package` with `encoder` and sends it as a single UDP datagram; see
    /// [`UdpClientSender::send_package`].
    pub async fn send_package<T: ?Sized>(
        &self,
        encoder: &impl PackageEncoder<T>,
        package: &T,
    ) -> io::Result<()> {
        self.sender.send_package(encoder, package).await
    }

    /// Encodes `package` with `encoder` and sends it as a single UDP datagram without waiting;
    /// see [`UdpClientSender::try_send_package`].
    pub fn try_send_package<T: ?Sized>(
        &self,
        encoder: &impl PackageEncoder<T>,
        package: &T,
    ) -> io::Result<()> {
        self.sender.try_send_package(encoder, package)
    }

    /// Sends what `write` appends to a fresh buffer as a single UDP datagram; see
    /// [`UdpClientSender::send_with`].
    pub async fn send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.sender.send_with(write).await
    }

    /// Sends what `write` appends to a fresh buffer as a single UDP datagram without waiting; see
    /// [`UdpClientSender::try_send_with`].
    pub fn try_send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.sender.try_send_with(write)
    }

    /// Returns a cloneable sender handle for this UDP socket.
    pub fn sender(&self) -> UdpClientSender {
        self.sender.clone()
    }

    /// Binds `encoder` to a cloneable [`TypedUdpClientSender`] for outbound packages of type `T`.
    pub fn typed_sender<T: ?Sized>(
        &self,
        encoder: impl PackageEncoder<T> + 'static,
    ) -> TypedUdpClientSender<T> {
        self.sender.typed_sender(encoder)
    }

    /// Binds a shared `encoder` to a cloneable [`TypedUdpClientSender`].
    pub fn typed_sender_shared<T: ?Sized>(
        &self,
        encoder: Arc<dyn PackageEncoder<T>>,
    ) -> TypedUdpClientSender<T> {
        self.sender.typed_sender_shared(encoder)
    }

    /// Local address of the bound UDP socket.
    pub fn local_addr(&self) -> SocketAddr {
        self.sender.local_addr()
    }

    /// Remote address the UDP socket is connected to.
    pub fn peer_addr(&self) -> SocketAddr {
        self.sender.peer_addr()
    }

    /// Remote endpoint used when connecting.
    pub fn remote_endpoint(&self) -> &Endpoint {
        self.sender.remote_endpoint()
    }

    /// Whether [`close`](Self::close) has been called.
    pub fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    /// Completes once the client is closed or dropped.
    pub async fn closed(&self) {
        self.sender.closed().await;
    }

    /// Closes the client, waking any pending [`receive`](Self::receive) with `Ok(None)` and
    /// rejecting later sends with [`io::ErrorKind::BrokenPipe`].
    pub fn close(&self) {
        self.sender.close();
    }
}

impl<P> fmt::Debug for UdpClient<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdpClient")
            .field("sender", &self.sender)
            .field("max_datagram_size", &self.max_datagram_size)
            .finish_non_exhaustive()
    }
}

#[cfg(windows)]
fn is_datagram_oversized(error: &io::Error) -> bool {
    const WSAEMSGSIZE: i32 = 10040;
    error.raw_os_error() == Some(WSAEMSGSIZE)
}

#[cfg(not(windows))]
fn is_datagram_oversized(_error: &io::Error) -> bool {
    false
}

struct UdpShared {
    socket: UdpSocket,
    local_addr: SocketAddr,
    peer_addr: SocketAddr,
    remote_endpoint: Endpoint,
    max_send_size: usize,
    send_timeout: Option<Duration>,
    closed: CancellationToken,
}

struct UdpSenderInner(Arc<UdpShared>);

impl Drop for UdpSenderInner {
    fn drop(&mut self) {
        self.0.closed.cancel();
    }
}

/// Cloneable datagram sender for a connected [`UdpClient`].
///
/// Concurrent sends never interleave or coalesce: each call transmits its own UDP datagram.
#[derive(Clone)]
pub struct UdpClientSender {
    inner: Arc<UdpSenderInner>,
}

impl UdpClientSender {
    fn shared(&self) -> &UdpShared {
        &self.inner.0
    }

    fn check_send_size(&self, len: usize) -> io::Result<()> {
        if self.is_closed() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }

        let limit = self.shared().max_send_size;
        if len > limit {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("datagram of {len} bytes exceeds the maximum send size of {limit} bytes"),
            ));
        }

        Ok(())
    }

    /// Sends `datagram` as a single UDP datagram.
    ///
    /// Fails with [`io::ErrorKind::InvalidInput`] if `datagram` exceeds
    /// [`UdpClientOptions::max_send_size`], [`io::ErrorKind::TimedOut`] if
    /// [`UdpClientOptions::send_timeout`] elapses, or [`io::ErrorKind::BrokenPipe`] once closed.
    pub async fn send(&self, datagram: impl AsRef<[u8]>) -> io::Result<()> {
        let bytes = datagram.as_ref();
        self.check_send_size(bytes.len())?;

        let shared = self.shared();
        let sending = async {
            tokio::select! {
                biased;
                () = shared.closed.cancelled() => Err(io::ErrorKind::BrokenPipe.into()),
                result = shared.socket.send(bytes) => result,
            }
        };

        let sent = match shared.send_timeout {
            Some(limit) => tokio::time::timeout(limit, sending)
                .await
                .map_err(|_| io::Error::from(io::ErrorKind::TimedOut))??,
            None => sending.await?,
        };
        if sent != bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("sent {sent} of {} datagram bytes", bytes.len()),
            ));
        }

        Ok(())
    }

    /// Sends `datagram` as a single UDP datagram without waiting: fails with
    /// [`io::ErrorKind::WouldBlock`] if the socket cannot accept the datagram immediately.
    pub fn try_send(&self, datagram: impl AsRef<[u8]>) -> io::Result<()> {
        let bytes = datagram.as_ref();
        self.check_send_size(bytes.len())?;

        let sent = self.shared().socket.try_send(bytes)?;
        if sent != bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::WriteZero,
                format!("sent {sent} of {} datagram bytes", bytes.len()),
            ));
        }

        Ok(())
    }

    /// Encodes `package` with `encoder` and sends it as a single UDP datagram.
    ///
    /// Encoding errors and payloads exceeding [`UdpClientOptions::max_send_size`] are reported as
    /// [`io::ErrorKind::InvalidInput`].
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

    /// Encodes `package` with `encoder` and sends it as a single UDP datagram without waiting.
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

    /// Sends what `write` appends to a dedicated per-call buffer as a single UDP datagram.
    pub async fn send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        if self.is_closed() {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }

        let mut buf = BytesMut::new();
        write(&mut buf)?;
        self.send(&buf).await?;
        Ok(())
    }

    /// Sends what `write` appends to a dedicated per-call buffer as a single UDP datagram without
    /// waiting.
    pub fn try_send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        if self.is_closed() {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }

        let mut buf = BytesMut::new();
        write(&mut buf)?;
        self.try_send(&buf)?;
        Ok(())
    }

    /// Binds `encoder` to a cloneable [`TypedUdpClientSender`].
    pub fn typed_sender<T: ?Sized>(
        &self,
        encoder: impl PackageEncoder<T> + 'static,
    ) -> TypedUdpClientSender<T> {
        TypedUdpClientSender::new(self.clone(), encoder)
    }

    /// Binds a shared `encoder` to a cloneable [`TypedUdpClientSender`].
    pub fn typed_sender_shared<T: ?Sized>(
        &self,
        encoder: Arc<dyn PackageEncoder<T>>,
    ) -> TypedUdpClientSender<T> {
        TypedUdpClientSender::from_shared(self.clone(), encoder)
    }

    /// Local address of the bound UDP socket.
    pub fn local_addr(&self) -> SocketAddr {
        self.shared().local_addr
    }

    /// Remote address the UDP socket is connected to.
    pub fn peer_addr(&self) -> SocketAddr {
        self.shared().peer_addr
    }

    /// Remote endpoint used when connecting.
    pub fn remote_endpoint(&self) -> &Endpoint {
        &self.shared().remote_endpoint
    }

    /// Whether [`close`](Self::close) has been called.
    pub fn is_closed(&self) -> bool {
        self.shared().closed.is_cancelled()
    }

    /// Completes once the client is closed or all handles are dropped.
    pub async fn closed(&self) {
        self.shared().closed.cancelled().await;
    }

    /// Closes the client, waking any pending [`UdpClient::receive`] with `Ok(None)` and rejecting
    /// later sends with [`io::ErrorKind::BrokenPipe`].
    pub fn close(&self) {
        self.shared().closed.cancel();
    }
}

impl fmt::Debug for UdpClientSender {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UdpClientSender")
            .field("local_addr", &self.local_addr())
            .field("peer_addr", &self.peer_addr())
            .field("closed", &self.is_closed())
            .finish()
    }
}

/// A [`UdpClientSender`] bound to a reusable [`PackageEncoder`] for outbound packages of type `T`.
pub struct TypedUdpClientSender<T: ?Sized> {
    sender: UdpClientSender,
    encoder: Arc<dyn PackageEncoder<T>>,
}

impl<T: ?Sized> Clone for TypedUdpClientSender<T> {
    fn clone(&self) -> Self {
        Self {
            sender: self.sender.clone(),
            encoder: self.encoder.clone(),
        }
    }
}

impl<T: ?Sized> fmt::Debug for TypedUdpClientSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TypedUdpClientSender")
            .field("sender", &self.sender)
            .finish_non_exhaustive()
    }
}

impl<T: ?Sized> TypedUdpClientSender<T> {
    /// Binds `encoder` to `sender`.
    pub fn new(sender: UdpClientSender, encoder: impl PackageEncoder<T> + 'static) -> Self {
        Self::from_shared(sender, Arc::new(encoder))
    }

    /// Binds a shared `encoder` to `sender`.
    pub fn from_shared(sender: UdpClientSender, encoder: Arc<dyn PackageEncoder<T>>) -> Self {
        Self { sender, encoder }
    }

    /// Encodes `package` and sends it as a single UDP datagram.
    pub async fn send(&self, package: &T) -> io::Result<()> {
        self.sender
            .send_with(|buf| {
                self.encoder
                    .encode(package, buf)
                    .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
            })
            .await
    }

    /// Encodes `package` and sends it as a single UDP datagram without waiting.
    pub fn try_send(&self, package: &T) -> io::Result<()> {
        self.sender.try_send_with(|buf| {
            self.encoder
                .encode(package, buf)
                .map_err(|error| io::Error::new(io::ErrorKind::InvalidInput, error))
        })
    }

    /// The underlying untyped [`UdpClientSender`].
    pub fn untyped(&self) -> &UdpClientSender {
        &self.sender
    }

    /// Consumes this handle and returns the underlying [`UdpClientSender`].
    pub fn into_untyped(self) -> UdpClientSender {
        self.sender
    }

    /// Clones the shared [`PackageEncoder`] handle, for example to reuse across reconnects.
    pub fn shared_encoder(&self) -> Arc<dyn PackageEncoder<T>> {
        self.encoder.clone()
    }

    /// Local address of the bound UDP socket.
    pub fn local_addr(&self) -> SocketAddr {
        self.sender.local_addr()
    }

    /// Remote address the UDP socket is connected to.
    pub fn peer_addr(&self) -> SocketAddr {
        self.sender.peer_addr()
    }

    /// Remote endpoint used when connecting.
    pub fn remote_endpoint(&self) -> &Endpoint {
        self.sender.remote_endpoint()
    }

    /// Whether [`close`](Self::close) has been called.
    pub fn is_closed(&self) -> bool {
        self.sender.is_closed()
    }

    /// Completes once the client is closed or all handles are dropped.
    pub async fn closed(&self) {
        self.sender.closed().await;
    }

    /// Closes the client.
    pub fn close(&self) {
        self.sender.close();
    }
}

#[cfg(test)]
mod tests {
    use supersocket_proto::LineFilter;

    use super::*;

    struct LineEncoder;

    impl PackageEncoder<str> for LineEncoder {
        fn encode(&self, line: &str, buf: &mut BytesMut) -> Result<(), ProtocolError> {
            buf.extend_from_slice(line.as_bytes());
            buf.extend_from_slice(b"\r\n");
            Ok(())
        }
    }

    #[tokio::test]
    async fn from_socket_rejects_unconnected_udp_socket_and_accepts_connected_one() {
        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let unconnected = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let builder = UdpClient::builder(LineFilter::default);

        let err = builder.from_socket(unconnected).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotConnected);

        let connected = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let expected_local = connected.local_addr().unwrap();
        let expected_peer = peer.local_addr().unwrap();
        connected.connect(expected_peer).await.unwrap();

        let mut client = builder.from_socket(connected).unwrap();
        assert_eq!(client.local_addr(), expected_local);
        assert_eq!(client.peer_addr(), expected_peer);

        let typed = client.typed_sender(LineEncoder);
        typed.send("ping").await.unwrap();

        let mut buf = [0u8; 64];
        let (n, from) = peer.recv_from(&mut buf).await.unwrap();
        assert_eq!(from, expected_local);
        assert_eq!(&buf[..n], b"ping\r\n");

        peer.send_to(b"pong\r\n", expected_local).await.unwrap();
        assert_eq!(client.receive().await.unwrap().unwrap().text, "pong");
    }

    #[tokio::test]
    async fn filter_panic_and_zero_consumption_do_not_poison_udp_client() {
        struct BadFilter {
            step: usize,
        }

        impl PipelineFilter for BadFilter {
            type Package = &'static str;

            fn filter(
                &mut self,
                buf: &mut BytesMut,
            ) -> Result<Option<&'static str>, ProtocolError> {
                self.step += 1;
                match self.step {
                    1 => panic!("boom in udp filter"),
                    2 => Ok(Some("stalled")),
                    _ => {
                        buf.clear();
                        Ok(Some("recovered"))
                    }
                }
            }
        }

        let peer = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let mut client = UdpClient::builder(|| BadFilter { step: 0 })
            .connect(peer.local_addr().unwrap())
            .await
            .unwrap();
        let local = client.local_addr();

        peer.send_to(b"first", local).await.unwrap();
        assert!(matches!(
            client.receive().await,
            Err(ReadError::FilterPanicked(ref msg)) if msg == "boom in udp filter"
        ));

        peer.send_to(b"second", local).await.unwrap();
        assert!(matches!(
            client.receive().await,
            Err(ReadError::Protocol(_))
        ));

        peer.send_to(b"third", local).await.unwrap();
        assert_eq!(client.receive().await.unwrap(), Some("recovered"));
    }
}
