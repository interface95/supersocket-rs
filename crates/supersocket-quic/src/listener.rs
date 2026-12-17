use std::{
    fmt,
    future::Future,
    io,
    net::{SocketAddr, ToSocketAddrs},
    pin::{Pin, pin},
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use supersocket_server::{
    BoxStream, ConnectionInfo, ListenAddr, Listener, ListenerFactory, ServerBuilder, SessionState,
};
use tokio::{
    sync::{
        OwnedSemaphorePermit, Semaphore, TryAcquireError,
        mpsc::{self, error::TrySendError},
        watch,
    },
    task::{JoinHandle, JoinSet},
    time::{Sleep, sleep, timeout},
};

use crate::{QuicServerConfig, info::ConnectionMeta, stream::QuicStream};

/// Binds a [`QuicListener`] when the server starts.
#[derive(Debug, Clone)]
pub struct QuicListenerFactory {
    address: String,
    config: QuicServerConfig,
}

impl QuicListenerFactory {
    /// Creates a factory for a UDP socket address or `host:port`, resolved on each server startup.
    pub fn new(address: impl ToString, config: QuicServerConfig) -> Self {
        Self {
            address: address.to_string(),
            config,
        }
    }
}

impl ListenerFactory for QuicListenerFactory {
    type Listener = QuicListener;

    fn bind(&self) -> io::Result<QuicListener> {
        QuicListener::bind_address(&self.address, self.config.clone())
    }
}

/// Extension trait for adding QUIC listeners to [`ServerBuilder`].
pub trait QuicServerBuilderExt {
    /// Registers a [`QuicListenerFactory`] without binding the UDP port until startup.
    fn listen_quic(self, address: impl ToString, config: QuicServerConfig) -> Self;
}

impl<P: Send + 'static, S: SessionState> QuicServerBuilderExt for ServerBuilder<P, S> {
    fn listen_quic(self, address: impl ToString, config: QuicServerConfig) -> Self {
        self.listener_factory(QuicListenerFactory::new(address, config))
    }
}

/// Serves multiplexed bidirectional QUIC streams over a shared UDP socket.
///
/// Each peer-initiated bidirectional stream becomes an independent SuperSocket session with
/// [`ConnectionInfo::is_secure`] set to `true` and [`QuicInfo`](crate::QuicInfo) attached via
/// [`QuicInfoExt::quic_info`](crate::QuicInfoExt::quic_info). Dropping the listener stops
/// accepting new QUIC handshakes and further streams while already-accepted streams continue
/// running until their sessions close.
pub struct QuicListener {
    endpoint: quinn::Endpoint,
    local: SocketAddr,
    config: QuicServerConfig,
    accepting: Option<AcceptState>,
}

struct AcceptState {
    streams: mpsc::Receiver<(QuicStream, ConnectionInfo)>,
    stop: watch::Sender<bool>,
    coordinator: JoinHandle<()>,
}

impl fmt::Debug for QuicListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuicListener")
            .field("local", &self.local)
            .finish_non_exhaustive()
    }
}

impl QuicListener {
    /// Binds a UDP socket at `address` inside an active Tokio runtime.
    ///
    /// To defer binding until [`Server::start`](supersocket_server::Server::start), use
    /// [`QuicListenerFactory`] or [`QuicServerBuilderExt::listen_quic`].
    pub fn bind(address: SocketAddr, config: QuicServerConfig) -> io::Result<Self> {
        Self::bind_address(address, config)
    }

    fn bind_address(address: impl ToSocketAddrs, config: QuicServerConfig) -> io::Result<Self> {
        let quinn_config = config.build_quinn()?;
        let runtime = tokio_runtime()?;
        let socket = std::net::UdpSocket::bind(address)?;
        Self::from_parts(socket, config, quinn_config, runtime)
    }

    /// Wraps an already bound standard library [`std::net::UdpSocket`] inside an active Tokio
    /// runtime.
    pub fn from_std_socket(
        socket: std::net::UdpSocket,
        config: QuicServerConfig,
    ) -> io::Result<Self> {
        let quinn_config = config.build_quinn()?;
        let runtime = tokio_runtime()?;
        Self::from_parts(socket, config, quinn_config, runtime)
    }

    /// Wraps an already bound [`tokio::net::UdpSocket`] inside an active Tokio runtime.
    pub fn from_socket(
        socket: tokio::net::UdpSocket,
        config: QuicServerConfig,
    ) -> io::Result<Self> {
        let quinn_config = config.build_quinn()?;
        let runtime = tokio_runtime()?;
        let socket = socket.into_std()?;
        Self::from_parts(socket, config, quinn_config, runtime)
    }

    fn from_parts(
        socket: std::net::UdpSocket,
        config: QuicServerConfig,
        quinn_config: quinn::ServerConfig,
        runtime: Arc<dyn quinn::Runtime>,
    ) -> io::Result<Self> {
        socket.set_nonblocking(true)?;
        let endpoint = quinn::Endpoint::new(
            quinn::EndpointConfig::default(),
            Some(quinn_config),
            socket,
            runtime,
        )?;
        let local = endpoint.local_addr()?;

        Ok(Self {
            endpoint,
            local,
            config,
            accepting: None,
        })
    }

    /// Returns the bound local UDP address, including the assigned port when bound to port `0`.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    fn start_accepting(&mut self) -> &mut mpsc::Receiver<(QuicStream, ConnectionInfo)> {
        let state = self.accepting.get_or_insert_with(|| {
            let (streams_tx, streams_rx) = mpsc::channel(self.config.max_pending_streams);
            let (stop_tx, stop_rx) = watch::channel(false);
            let admission = Admission::new(
                self.config.max_concurrent_handshakes,
                self.config.max_concurrent_connections,
            );
            let coordinator = tokio::spawn(run_coordinator(
                self.endpoint.clone(),
                self.local,
                admission,
                self.config.handshake_timeout,
                streams_tx,
                stop_rx,
            ));

            AcceptState {
                streams: streams_rx,
                stop: stop_tx,
                coordinator,
            }
        });

        &mut state.streams
    }
}

impl Listener for QuicListener {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other(format!("quic://{}", self.local))
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        let Some((stream, info)) = self.start_accepting().recv().await else {
            return Ok(None);
        };

        Ok(Some((Box::new(stream), info)))
    }
}

impl Drop for QuicListener {
    fn drop(&mut self) {
        self.endpoint.set_server_config(None);
        if let Some(state) = self.accepting.take() {
            let _ = state.stop.send(true);
            state.coordinator.abort();
        }

        // Refuse any Initial handshakes that EndpointDriver had already queued before
        // server_config was cleared, so waiting clients fail immediately during a drain.
        let mut cx = Context::from_waker(Waker::noop());
        loop {
            let mut accepting = pin!(self.endpoint.accept());
            let Poll::Ready(Some(incoming)) = accepting.as_mut().poll(&mut cx) else {
                break;
            };
            incoming.refuse();
        }
    }
}

async fn wait_stopped(stop: &mut watch::Receiver<bool>) {
    let _ = stop.wait_for(|&stopped| stopped).await;
}

/// Decides which incoming QUIC connections the listener serves.
struct Admission {
    handshakes: Permits,
    connections: Option<Permits>,
}

/// The permits of one listener limit.
struct Permits {
    semaphore: Arc<Semaphore>,
    /// Unvalidated Initial packets get a Retry once no more permits than this are left.
    retry_threshold: usize,
}

/// An accepted connection and the permits it holds while [`serve_connection`] runs.
struct Admitted {
    connecting: quinn::Connecting,
    handshake_permit: OwnedSemaphorePermit,
    connection_permit: Option<OwnedSemaphorePermit>,
}

impl Permits {
    fn new(limit: usize) -> Self {
        Self {
            semaphore: Arc::new(Semaphore::new(limit)),
            retry_threshold: limit / 2,
        }
    }

    /// Whether at least half of the permits, rounded up, are taken.
    fn half_taken(&self) -> bool {
        self.semaphore.available_permits() <= self.retry_threshold
    }

    fn try_acquire(&self) -> Result<OwnedSemaphorePermit, TryAcquireError> {
        self.semaphore.clone().try_acquire_owned()
    }
}

impl Admission {
    fn new(max_concurrent_handshakes: usize, max_concurrent_connections: Option<usize>) -> Self {
        Self {
            handshakes: Permits::new(max_concurrent_handshakes),
            connections: max_concurrent_connections.map(Permits::new),
        }
    }

    /// Answers `incoming` with a Retry, refuses it or accepts it.
    fn admit(&self, incoming: quinn::Incoming) -> Option<Admitted> {
        // Under load, make the client prove that it receives packets at its source address: a
        // forged source never sees the Retry, so it never returns with the token that would let
        // it take a handshake or connection permit.
        if !incoming.remote_address_validated()
            && incoming.may_retry()
            && (self.handshakes.half_taken()
                || self.connections.as_ref().is_some_and(Permits::half_taken))
        {
            if let Err(error) = incoming.retry() {
                error.into_incoming().refuse();
            }

            return None;
        }

        let Ok(connection_permit) = self
            .connections
            .as_ref()
            .map(Permits::try_acquire)
            .transpose()
        else {
            incoming.refuse();
            return None;
        };
        let Ok(handshake_permit) = self.handshakes.try_acquire() else {
            incoming.refuse();
            return None;
        };
        let Ok(connecting) = incoming.accept() else {
            return None;
        };

        Some(Admitted {
            connecting,
            handshake_permit,
            connection_permit,
        })
    }
}

async fn run_coordinator(
    endpoint: quinn::Endpoint,
    local_addr: SocketAddr,
    admission: Admission,
    handshake_timeout: Duration,
    streams_tx: mpsc::Sender<(QuicStream, ConnectionInfo)>,
    mut stop: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();

    loop {
        while tasks.try_join_next().is_some() {}

        tokio::select! {
            biased;
            () = wait_stopped(&mut stop) => break,
            () = streams_tx.closed() => break,
            incoming = endpoint.accept() => {
                let Some(incoming) = incoming else {
                    break;
                };
                let Some(admitted) = admission.admit(incoming) else {
                    continue;
                };

                tasks.spawn(serve_connection(
                    admitted,
                    local_addr,
                    handshake_timeout,
                    streams_tx.clone(),
                    stop.clone(),
                ));
            }
            Some(_) = tasks.join_next(), if !tasks.is_empty() => {}
        }
    }
}

async fn serve_connection(
    admitted: Admitted,
    local_addr: SocketAddr,
    handshake_timeout: Duration,
    streams_tx: mpsc::Sender<(QuicStream, ConnectionInfo)>,
    mut stop: watch::Receiver<bool>,
) {
    let Admitted {
        connecting,
        handshake_permit,
        // Held until this function returns: the connection has closed or the listener stopped.
        connection_permit: _connection_permit,
    } = admitted;

    let connection = tokio::select! {
        biased;
        () = wait_stopped(&mut stop) => return,
        outcome = timeout(handshake_timeout, connecting) => {
            match outcome {
                Ok(Ok(connection)) => connection,
                Ok(Err(error)) => {
                    tracing::debug!(%error, "QUIC handshake failed");
                    return;
                }
                Err(_) => {
                    tracing::debug!("QUIC handshake timed out");
                    return;
                }
            }
        }
    };
    drop(handshake_permit);

    let meta = ConnectionMeta::from_connection(&connection);
    let mut handover = Handover {
        streams_tx: &streams_tx,
        connection: &connection,
        grace: handshake_timeout,
        closing: None,
    };

    loop {
        let (send, recv) = tokio::select! {
            biased;
            () = wait_stopped(&mut stop) => break,
            accepted = connection.accept_bi() => {
                match accepted {
                    Ok(streams) => streams,
                    Err(_) => break,
                }
            }
        };

        let quic_info = meta.stream_info(send.id());
        let info = ConnectionInfo::new(connection.remote_address(), local_addr)
            .secure(true)
            .with_transport_key(quic_info);
        let stream = QuicStream::new(send, recv);
        if !handover.run((stream, info), &mut stop).await {
            break;
        }
    }
}

/// Queues the accepted streams of one connection for [`Listener::accept`].
struct Handover<'a> {
    streams_tx: &'a mpsc::Sender<(QuicStream, ConnectionInfo)>,
    connection: &'a quinn::Connection,
    /// How long streams of a closed connection may still wait for room in the backlog.
    grace: Duration,
    /// Started when the connection is first seen closed while a stream waits for room.
    closing: Option<Pin<Box<Sleep>>>,
}

impl Handover<'_> {
    /// Returns `false` once the connection should serve no more streams.
    async fn run(
        &mut self,
        accepted: (QuicStream, ConnectionInfo),
        stop: &mut watch::Receiver<bool>,
    ) -> bool {
        // A stream that the peer finished before it closed the connection still carries data
        // for a session, so while the backlog has room it is handed over whether or not the
        // connection is still open.
        let accepted = match self.streams_tx.try_send(accepted) {
            Ok(()) => return true,
            Err(TrySendError::Full(accepted)) => accepted,
            Err(TrySendError::Closed(_)) => return false,
        };

        // Kept across both waits, so the stream keeps its place in the queue for room.
        let mut sending = pin!(self.streams_tx.send(accepted));
        if self.closing.is_none() {
            tokio::select! {
                biased;
                () = wait_stopped(stop) => return false,
                sent = &mut sending => return sent.is_ok(),
                _ = self.connection.closed() => {}
            }

            // Unlike adding to `Instant::now()`, `sleep` copes with any `handshake_timeout`.
            self.closing = Some(Box::pin(sleep(self.grace)));
        }

        // A server that accepts slowly still gets the streams of a closed connection, but one
        // that accepts nothing must not keep the connection and its permit forever.
        let closing = self.closing.as_mut().expect("started above");
        tokio::select! {
            biased;
            () = wait_stopped(stop) => false,
            sent = &mut sending => sent.is_ok(),
            () = closing.as_mut() => false,
        }
    }
}

pub(crate) fn tokio_runtime() -> io::Result<Arc<dyn quinn::Runtime>> {
    tokio::runtime::Handle::try_current().map_err(io::Error::other)?;
    quinn::default_runtime().ok_or_else(|| io::Error::other("no Tokio runtime found"))
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::UdpSocket,
        time::Instant,
    };

    use super::*;
    use crate::{QuicInfoExt, config::test_support::TestIdentity};

    const WAIT: Duration = Duration::from_secs(5);

    fn client_endpoint(config: quinn::ClientConfig) -> quinn::Endpoint {
        let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        endpoint.set_default_client_config(config);
        endpoint
    }

    /// Accepts every stream from `listener` and keeps it open without reading from it.
    fn hold_unread_streams(mut listener: QuicListener) -> JoinHandle<()> {
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok(Some(accepted)) = listener.accept().await {
                held.push(accepted);
            }
        })
    }

    /// Returns the first datagram of a fresh quinn connection attempt: a client Initial that
    /// carries no address validation token.
    async fn capture_initial(id: &TestIdentity) -> Vec<u8> {
        let capture = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let capture_addr = capture.local_addr().unwrap();
        let client = client_endpoint(id.quinn_client_config(&[]));
        let _attempt = client.connect(capture_addr, "localhost").unwrap();

        let packet = timeout(WAIT, receive_from(&capture, client.local_addr().unwrap()))
            .await
            .expect("the client must send its Initial");
        client.close(0u32.into(), b"");
        packet
    }

    async fn receive_datagram(socket: &UdpSocket, server: SocketAddr) -> Vec<u8> {
        timeout(WAIT, receive_from(socket, server))
            .await
            .expect("the server must answer the forged Initial")
    }

    /// Receives the next datagram that `peer` sends to `socket`. Datagrams from anywhere else are
    /// skipped: a new socket may get a port that the peer of an earlier connection still sends to.
    async fn receive_from(socket: &UdpSocket, peer: SocketAddr) -> Vec<u8> {
        let mut datagram = vec![0u8; 2048];
        loop {
            let (len, source) = socket.recv_from(&mut datagram).await.unwrap();
            if source == peer {
                datagram.truncate(len);
                return datagram;
            }
        }
    }

    /// Whether `datagram` starts with a QUIC version 1 Retry packet (RFC 9000, section 17.2.5).
    fn is_retry(datagram: &[u8]) -> bool {
        datagram.len() > 5 && datagram[0] & 0xf0 == 0xf0 && datagram[1..5] == [0, 0, 0, 1]
    }

    /// Connects to `addr` again and again until the listener admits a connection.
    async fn connect_when_admitted(
        client: &quinn::Endpoint,
        addr: SocketAddr,
    ) -> quinn::Connection {
        let deadline = Instant::now() + WAIT;
        loop {
            let attempt = timeout(WAIT, client.connect(addr, "localhost").unwrap())
                .await
                .expect("a connection attempt must end promptly");
            let error = match attempt {
                Ok(connection) => return connection,
                Err(error) => error,
            };
            assert!(
                Instant::now() < deadline,
                "no connection was admitted: {error}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    /// Sends two forged Initials to a listener whose limit `server_cfg` sets to two permits. The
    /// first one takes a permit; the second one finds half of them taken and gets a Retry, and a
    /// real client still connects by answering it.
    async fn assert_second_forged_initial_gets_retry(
        id: &TestIdentity,
        server_cfg: QuicServerConfig,
    ) {
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();
        let echo_task = tokio::spawn(async move {
            let (mut stream, _info) = listener.accept().await.unwrap().unwrap();
            let mut request = [0u8; 5];
            stream.read_exact(&mut request).await.unwrap();
            stream.write_all(&request).await.unwrap();
            stream.shutdown().await.unwrap();
            listener
        });

        // Forged Initials from addresses that never answer: each would hold its permits until
        // `handshake_timeout`.
        let first_initial = capture_initial(id).await;
        let second_initial = capture_initial(id).await;

        // With both permits free, the first forged Initial is accepted and holds one permit.
        let first_blackhole = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        first_blackhole.send_to(&first_initial, addr).await.unwrap();
        let first_response = receive_datagram(&first_blackhole, addr).await;
        assert!(!is_retry(&first_response));

        // With half of the permits taken, the second forged Initial gets a Retry instead.
        let second_blackhole = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        second_blackhole
            .send_to(&second_initial, addr)
            .await
            .unwrap();
        let second_response = receive_datagram(&second_blackhole, addr).await;
        assert!(
            is_retry(&second_response),
            "expected a Retry packet, got first byte {:#04x}",
            second_response[0]
        );

        // A real client answers the Retry and takes the permit the second forged Initial left.
        let client = client_endpoint(id.quinn_client_config(&[]));
        let exchange = async {
            let connection = client.connect(addr, "localhost").unwrap().await.unwrap();
            let (mut send, mut recv) = connection.open_bi().await.unwrap();
            send.write_all(b"hello").await.unwrap();
            send.finish().unwrap();
            let reply = recv.read_to_end(16).await.unwrap();
            (connection, reply)
        };
        let (connection, reply) = timeout(WAIT, exchange)
            .await
            .expect("a client that answers the Retry must connect");
        assert_eq!(reply, b"hello");

        // The echo waits for the client to acknowledge its FIN, so close only afterwards.
        drop(timeout(WAIT, echo_task).await.unwrap().unwrap());
        connection.close(0u32.into(), b"done");
    }

    /// Opens `streams` bidirectional streams on `connection` and writes to all of them until the
    /// peer's connection-level flow control blocks the client, failing as soon as the bytes that
    /// `write` accepted exceed `window`. Then waits until the peer has acknowledged every byte
    /// without granting more credit, and returns the bytes accepted across all streams.
    async fn write_until_connection_blocked(
        connection: &quinn::Connection,
        streams: usize,
        window: u64,
    ) -> u64 {
        let written = Arc::new(AtomicU64::new(0));
        let (stop_tx, stop_rx) = watch::channel(false);
        let mut writers = JoinSet::new();
        for _ in 0..streams {
            let (mut send, recv) = connection.open_bi().await.unwrap();
            let written = written.clone();
            let mut stop = stop_rx.clone();
            writers.spawn(async move {
                let chunk = vec![0x5a; 16 * 1024];
                loop {
                    // `SendStream::write` is cancel-safe: a cancelled write wrote nothing.
                    tokio::select! {
                        biased;
                        () = wait_stopped(&mut stop) => break,
                        accepted = send.write(&chunk) => {
                            written.fetch_add(accepted.unwrap() as u64, Ordering::Relaxed);
                        }
                    }
                }

                (send, recv)
            });
        }

        // quinn reports DATA_BLOCKED only once the bytes written reach the peer's MAX_DATA.
        let deadline = Instant::now() + WAIT;
        while connection.stats().frame_tx.data_blocked == 0 {
            let total = written.load(Ordering::Relaxed);
            assert!(
                total <= window,
                "the server buffered {total} unread bytes, more than its {window}-byte window"
            );
            assert!(
                Instant::now() < deadline,
                "the client was never blocked by connection-level flow control ({total} bytes)"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }

        stop_tx.send_replace(true);
        let mut opened = Vec::new();
        while let Some(joined) = writers.join_next().await {
            opened.push(joined.unwrap());
        }

        // Once the peer acknowledges every byte and FIN it holds all of them unread.
        for (send, _recv) in &mut opened {
            send.finish().unwrap();
            let stopped = timeout(WAIT, send.stopped()).await.unwrap().unwrap();
            assert_eq!(stopped, None);
        }

        assert_eq!(
            connection.stats().frame_rx.max_data,
            0,
            "the server granted more connection credit without reading"
        );
        written.load(Ordering::Relaxed)
    }

    /// A client whose own send buffer never limits how much it writes before flow control does.
    fn unthrottled_client(id: &TestIdentity) -> quinn::Endpoint {
        let mut transport = quinn::TransportConfig::default();
        transport.send_window(64 << 20);
        let mut config = id.quinn_client_config(&[]);
        config.transport_config(Arc::new(transport));
        client_endpoint(config)
    }

    #[test]
    fn bind_outside_tokio_runtime_returns_error_without_panicking() {
        let id = TestIdentity::generate();
        let config = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());

        assert!(QuicListener::bind("127.0.0.1:0".parse().unwrap(), config.clone()).is_err());

        let std_socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        assert!(QuicListener::from_std_socket(std_socket, config).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn listener_populates_quic_info_and_supports_socket_constructors() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .alpn_protocols(["ss-quic"]);

        let from_std = QuicListener::from_std_socket(
            std::net::UdpSocket::bind("127.0.0.1:0").unwrap(),
            server_cfg.clone(),
        )
        .unwrap();
        assert_ne!(from_std.local_addr().port(), 0);
        drop(from_std);

        let from_tokio = QuicListener::from_socket(
            tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap(),
            server_cfg.clone(),
        )
        .unwrap();
        assert_ne!(from_tokio.local_addr().port(), 0);
        drop(from_tokio);

        let factory = QuicListenerFactory::new("127.0.0.1:0", server_cfg);
        let mut listener = factory.bind().unwrap();
        let addr = listener.local_addr();
        assert_eq!(
            Listener::local_addr(&listener),
            ListenAddr::Other(format!("quic://{addr}"))
        );

        let client_task = tokio::spawn(async move {
            let mut client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
            client.set_default_client_config(id.quinn_client_config(&[b"ss-quic"]));
            let conn = client.connect(addr, "localhost").unwrap().await.unwrap();

            let (mut s1, _r1) = conn.open_bi().await.unwrap();
            s1.write_all(b"first").await.unwrap();
            let (mut s2, _r2) = conn.open_bi().await.unwrap();
            s2.write_all(b"second").await.unwrap();
            (client, conn, s1, s2)
        });

        let (_accepted1, info1) = listener.accept().await.unwrap().unwrap();
        let (_accepted2, info2) = listener.accept().await.unwrap().unwrap();
        let _client_handles = client_task.await.unwrap();

        assert!(info1.is_secure());
        assert!(info2.is_secure());

        let q1 = info1.quic_info().unwrap();
        let q2 = info2.quic_info().unwrap();
        assert_eq!(q1.connection_id(), q2.connection_id());
        assert_ne!(q1.stream_id(), q2.stream_id());
        assert_eq!(q1.alpn_protocol(), Some(&b"ss-quic"[..]));
        assert_eq!(q1.server_name(), Some("localhost"));
        assert!(q1.peer_certificates().is_empty());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_listener_refuses_new_connections_while_accepted_stream_continues() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        let client1_cfg = id.quinn_client_config(&[]);
        let client1_task = tokio::spawn(async move {
            let mut client1 = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
            client1.set_default_client_config(client1_cfg);
            let conn1 = client1.connect(addr, "localhost").unwrap().await.unwrap();
            let (mut c_send, c_recv) = conn1.open_bi().await.unwrap();
            c_send.write_all(b"ping").await.unwrap();
            (client1, conn1, c_send, c_recv)
        });

        let (mut accepted_stream, _info) = listener.accept().await.unwrap().unwrap();
        let (_client1, _conn1, mut c_send, mut c_recv) = client1_task.await.unwrap();

        // Drop the listener: new handshakes are no longer admitted, while `accepted_stream` stays alive.
        drop(listener);

        let mut short_client_cfg = id.quinn_client_config(&[]);
        let mut short_transport = quinn::TransportConfig::default();
        short_transport.max_idle_timeout(Some(Duration::from_millis(120).try_into().unwrap()));
        short_client_cfg.transport_config(Arc::new(short_transport));

        let mut client2 = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client2.set_default_client_config(short_client_cfg);
        let second_attempt = client2.connect(addr, "localhost").unwrap().await;
        assert!(second_attempt.is_err());

        let mut buf = [0u8; 4];
        accepted_stream.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"ping");

        accepted_stream.write_all(b"pong").await.unwrap();
        accepted_stream.shutdown().await.unwrap();

        let reply = c_recv.read_to_end(16).await.unwrap();
        assert_eq!(reply, b"pong");

        c_send.finish().unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn excess_concurrent_handshakes_are_refused_until_permit_frees() {
        let id = TestIdentity::generate();

        // Long enough for a real handshake to finish, and for the refusal below to arrive while
        // the forged handshake still holds the permit, on a busy machine.
        let handshake_timeout = Duration::from_secs(3);
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .max_concurrent_handshakes(1)
            .handshake_timeout(handshake_timeout);
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        let accept_task = tokio::spawn(async move { listener.accept().await });
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Forward only the first packet of a real attempt from `blackhole`, leaving the server
        // handshake in flight until `handshake_timeout`.
        let initial_packet = capture_initial(&id).await;
        let blackhole = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        blackhole.send_to(&initial_packet, addr).await.unwrap();
        receive_datagram(&blackhole, addr).await;

        // With the single permit occupied, a second client is refused after its Retry.
        let client2 = client_endpoint(id.quinn_client_config(&[]));
        let refused = timeout(
            Duration::from_secs(2),
            client2.connect(addr, "localhost").unwrap(),
        )
        .await
        .expect("refused connection must fail promptly")
        .unwrap_err();
        assert!(matches!(
            refused,
            quinn::ConnectionError::ConnectionClosed(_)
        ));

        // After `handshake_timeout` elapses, the permit is released and a new client succeeds.
        tokio::time::sleep(handshake_timeout).await;
        let conn3 = connect_when_admitted(&client2, addr).await;
        let (mut send3, _recv3) = conn3.open_bi().await.unwrap();
        send3.write_all(b"ok").await.unwrap();

        let (_accepted, info) = timeout(WAIT, accept_task)
            .await
            .expect("the listener must accept the stream of the admitted client")
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(info.is_secure());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_listener_refuses_already_queued_incoming_handshakes() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());
        let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        // Keep an active connection on a clone or start a handshake while `listener.accept()` has
        // never been polled so `EndpointDriver` queues `Incoming` inside `recv_state.incoming`.
        let mut client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(id.quinn_client_config(&[]));
        let connecting = client.connect(addr, "localhost").unwrap();

        tokio::time::sleep(Duration::from_millis(25)).await;
        drop(listener);

        let refused = timeout(Duration::from_secs(1), connecting)
            .await
            .expect("queued incoming handshake must be refused promptly on listener drop")
            .unwrap_err();
        assert!(matches!(
            refused,
            quinn::ConnectionError::ConnectionClosed(_)
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unvalidated_initials_get_retry_once_half_of_handshake_permits_are_taken() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .max_concurrent_handshakes(2)
            .handshake_timeout(Duration::from_secs(5));

        assert_second_forged_initial_gets_retry(&id, server_cfg).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unvalidated_initials_get_retry_once_half_of_connection_permits_are_taken() {
        let id = TestIdentity::generate();

        // The default 256 handshake permits alone would not ask for a Retry yet.
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .max_concurrent_connections(2)
            .handshake_timeout(Duration::from_secs(5));

        assert_second_forged_initial_gets_retry(&id, server_cfg).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn listener_does_not_advertise_datagram_support() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());
        let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();
        let server = hold_unread_streams(listener);

        let client = client_endpoint(id.quinn_client_config(&[]));
        let connection = timeout(WAIT, client.connect(addr, "localhost").unwrap())
            .await
            .unwrap()
            .unwrap();

        assert_eq!(connection.max_datagram_size(), None);

        connection.close(0u32.into(), b"done");
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unread_streams_stay_within_default_connection_receive_window() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());
        let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();
        let server = hold_unread_streams(listener);

        let client = unthrottled_client(&id);
        let connection = timeout(WAIT, client.connect(addr, "localhost").unwrap())
            .await
            .unwrap()
            .unwrap();

        // Ten streams could hold 12.5 MB with quinn's 1.25 MB stream window alone.
        let written = write_until_connection_blocked(&connection, 10, 10_000_000).await;
        assert_eq!(written, 10_000_000);

        connection.close(0u32.into(), b"done");
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unread_streams_stay_within_configured_connection_receive_window() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .receive_window(64 * 1024);
        let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();
        let server = hold_unread_streams(listener);

        let client = unthrottled_client(&id);
        let connection = timeout(WAIT, client.connect(addr, "localhost").unwrap())
            .await
            .unwrap()
            .unwrap();

        let written = write_until_connection_blocked(&connection, 4, 64 * 1024).await;
        assert_eq!(written, 64 * 1024);

        connection.close(0u32.into(), b"done");
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn max_concurrent_connections_refuses_new_connections_until_one_closes() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .max_concurrent_connections(1);
        let listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();
        let server = hold_unread_streams(listener);
        let client = client_endpoint(id.quinn_client_config(&[]));
        let assert_refused = async || {
            let attempt = timeout(
                Duration::from_secs(1),
                client.connect(addr, "localhost").unwrap(),
            )
            .await
            .expect("a connection over the limit must be refused promptly");
            let close = match attempt {
                Err(quinn::ConnectionError::ConnectionClosed(close)) => close,
                Err(error) => panic!("expected CONNECTION_REFUSED, got {error}"),
                Ok(_) => panic!("a connection over the limit was admitted"),
            };
            assert_eq!(
                close.error_code,
                quinn::TransportErrorCode::CONNECTION_REFUSED
            );
        };

        // The first connection holds the only permit although it never opens a stream.
        let first = timeout(WAIT, client.connect(addr, "localhost").unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_refused().await;

        // Once the server notices the close, a new connection takes the freed permit.
        first.close(0u32.into(), b"done");
        let second = connect_when_admitted(&client, addr).await;
        assert_refused().await;

        second.close(0u32.into(), b"done");
        server.abort();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn closed_connection_gives_its_permit_back_while_the_backlog_is_full() {
        let id = TestIdentity::generate();

        // Streams of a closed connection wait this long for room before it gives its permit back.
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .max_concurrent_connections(1)
            .max_pending_streams(1)
            .handshake_timeout(Duration::from_secs(2));
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        // The server accepts one stream and then no more, like a server at `max_connections`.
        let accept_task = tokio::spawn(async move {
            let accepted = listener.accept().await.unwrap().unwrap();
            (listener, accepted)
        });
        let client = client_endpoint(id.quinn_client_config(&[]));
        let first = timeout(WAIT, client.connect(addr, "localhost").unwrap())
            .await
            .unwrap()
            .unwrap();

        // The second stream fills the backlog, and the third waits for space in it.
        let mut streams = Vec::new();
        for _ in 0..3 {
            let (mut send, recv) = first.open_bi().await.unwrap();
            send.write_all(b"x").await.unwrap();
            send.finish().unwrap();

            // The server holds the stream once it has acknowledged its data and FIN.
            let stopped = timeout(WAIT, send.stopped()).await.unwrap().unwrap();
            assert_eq!(stopped, None);
            streams.push((send, recv));
        }

        let (_listener, _accepted) = timeout(WAIT, accept_task).await.unwrap().unwrap();

        // Lets the listener pick up the third stream before the close. Without the pause the
        // test still passes, but no longer covers a listener that waits for backlog space.
        tokio::time::sleep(Duration::from_millis(100)).await;
        first.close(0u32.into(), b"done");

        let second = connect_when_admitted(&client, addr).await;

        second.close(0u32.into(), b"done");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn streams_of_a_closed_connection_still_wait_for_room() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .max_pending_streams(1);
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        // The server accepts one stream and then pauses, like a server that accepts slowly.
        let accept_task = tokio::spawn(async move {
            let accepted = listener.accept().await.unwrap().unwrap();
            (listener, accepted)
        });
        let client = client_endpoint(id.quinn_client_config(&[]));
        let connection = timeout(WAIT, client.connect(addr, "localhost").unwrap())
            .await
            .unwrap()
            .unwrap();

        // The second stream fills the backlog, and the third waits for room in it.
        let mut streams = Vec::new();
        for data in [b"a", b"b", b"c"] {
            let (mut send, recv) = connection.open_bi().await.unwrap();
            send.write_all(data).await.unwrap();
            send.finish().unwrap();

            // Like `EasyClient::close`, the client closes only once the server has acknowledged
            // every byte.
            let stopped = timeout(WAIT, send.stopped()).await.unwrap().unwrap();
            assert_eq!(stopped, None);
            streams.push((send, recv));
        }

        let (mut listener, _first) = timeout(WAIT, accept_task).await.unwrap().unwrap();

        // Lets the listener pick up the third stream and then see the close while the backlog
        // is still full. Without the pauses the test may pass without covering that case.
        tokio::time::sleep(Duration::from_millis(100)).await;
        connection.close(0u32.into(), b"done");
        tokio::time::sleep(Duration::from_millis(100)).await;

        let mut received = Vec::new();
        for _ in 0..2 {
            let (mut stream, _) = timeout(WAIT, listener.accept())
                .await
                .expect("a stream that the server acknowledged must reach a session")
                .unwrap()
                .unwrap();
            let mut data = Vec::new();
            timeout(WAIT, stream.read_to_end(&mut data))
                .await
                .unwrap()
                .unwrap();
            received.push(data);
        }

        assert_eq!(received, [b"b".to_vec(), b"c".to_vec()]);
    }

    /// Streams that a client finished, and that the server acknowledged, before the client
    /// closed the connection, as the listener accepts them after the close. The server endpoint
    /// is returned to keep it alive.
    async fn streams_finished_before_close(
        data: &[&str],
    ) -> (
        quinn::Endpoint,
        quinn::Connection,
        Vec<(QuicStream, ConnectionInfo)>,
    ) {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());
        let server = quinn::Endpoint::server(
            server_cfg.build_quinn().unwrap(),
            "127.0.0.1:0".parse().unwrap(),
        )
        .unwrap();
        let local = server.local_addr().unwrap();
        let client = client_endpoint(id.quinn_client_config(&[]));
        let connecting = client.connect(local, "localhost").unwrap();
        let accepting = async {
            let incoming = server.accept().await.unwrap();
            incoming.accept().unwrap().await.unwrap()
        };
        let (client_conn, server_conn) = timeout(WAIT, async {
            tokio::join!(async { connecting.await.unwrap() }, accepting)
        })
        .await
        .unwrap();

        // Like `EasyClient::close` on a connection of its own, the client closes the connection
        // as soon as the server has acknowledged every byte of its streams.
        let mut client_streams = Vec::new();
        for data in data {
            let (mut send, recv) = client_conn.open_bi().await.unwrap();
            send.write_all(data.as_bytes()).await.unwrap();
            send.finish().unwrap();
            let stopped = timeout(WAIT, send.stopped()).await.unwrap().unwrap();
            assert_eq!(stopped, None);
            client_streams.push((send, recv));
        }

        client_conn.close(0u32.into(), b"done");
        timeout(WAIT, server_conn.closed()).await.unwrap();

        let mut accepted = Vec::new();
        for _ in data {
            let (send, recv) = timeout(WAIT, server_conn.accept_bi())
                .await
                .unwrap()
                .unwrap();
            let info = ConnectionInfo::new(server_conn.remote_address(), local);
            accepted.push((QuicStream::new(send, recv), info));
        }

        (server, server_conn, accepted)
    }

    #[tokio::test]
    async fn stream_finished_before_the_peer_closed_is_handed_over_while_the_backlog_has_room() {
        let (_server, connection, mut accepted) = streams_finished_before_close(&["final"]).await;
        let (streams_tx, mut streams_rx) = mpsc::channel(1);
        let (_stop_tx, mut stop) = watch::channel(false);
        let mut handover = Handover {
            streams_tx: &streams_tx,
            connection: &connection,
            grace: WAIT,
            closing: None,
        };

        let handed_over = handover.run(accepted.remove(0), &mut stop).await;

        assert!(handed_over);
        let (mut stream, _) = streams_rx
            .try_recv()
            .expect("a stream finished before the close must reach a session");
        let mut received = Vec::new();
        timeout(WAIT, stream.read_to_end(&mut received))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(received, b"final");
    }

    #[tokio::test]
    async fn streams_of_a_closed_connection_wait_for_room_with_any_handshake_timeout() {
        let (_server, connection, mut accepted) = streams_finished_before_close(&["a", "b"]).await;
        let (streams_tx, _streams_rx) = mpsc::channel(1);
        streams_tx.try_send(accepted.remove(0)).unwrap();
        let (_stop_tx, mut stop) = watch::channel(false);
        let mut handover = Handover {
            streams_tx: &streams_tx,
            connection: &connection,
            grace: Duration::MAX,
            closing: None,
        };

        let waiting = timeout(
            Duration::from_millis(100),
            handover.run(accepted.remove(0), &mut stop),
        )
        .await;

        assert!(waiting.is_err(), "the stream must keep waiting for room");
    }

    #[tokio::test]
    async fn streams_of_a_closed_connection_wait_one_handshake_timeout_in_total() {
        let (_server, connection, mut accepted) =
            streams_finished_before_close(&["a", "b", "c"]).await;
        let (streams_tx, mut streams_rx) = mpsc::channel(1);
        streams_tx.try_send(accepted.remove(0)).unwrap();
        let (_stop_tx, mut stop) = watch::channel(false);
        let mut handover = Handover {
            streams_tx: &streams_tx,
            connection: &connection,
            grace: Duration::from_millis(300),
            closing: None,
        };

        // The server makes room after 200 ms and again after 400 ms: in time for the second
        // stream, but not for the third, although it waits less than 300 ms itself.
        tokio::time::pause();
        let receiver = tokio::spawn(async move {
            for _ in 0..2 {
                tokio::time::sleep(Duration::from_millis(200)).await;
                streams_rx.recv().await.unwrap();
            }

            // Returned rather than dropped: a closed channel would also end the wait.
            streams_rx
        });

        let second = handover.run(accepted.remove(0), &mut stop).await;
        let third = handover.run(accepted.remove(0), &mut stop).await;

        assert!(second);
        assert!(
            !third,
            "the wait must be bounded per connection, not per stream"
        );
        receiver.abort();
    }
}
