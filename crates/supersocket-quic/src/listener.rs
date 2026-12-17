use std::{
    fmt,
    future::Future,
    io,
    net::{SocketAddr, ToSocketAddrs},
    pin::pin,
    sync::Arc,
    task::{Context, Poll, Waker},
    time::Duration,
};

use supersocket_server::{
    BoxStream, ConnectionInfo, ListenAddr, Listener, ListenerFactory, ServerBuilder, SessionState,
};
use tokio::{
    sync::{OwnedSemaphorePermit, Semaphore, mpsc, watch},
    task::{JoinHandle, JoinSet},
    time::timeout,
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
    handshakes: Arc<Semaphore>,
    /// Unvalidated Initial packets get a Retry once no more permits than this are left.
    retry_threshold: usize,
    connections: Option<Arc<Semaphore>>,
}

/// An accepted connection and the permits it holds while [`serve_connection`] runs.
struct Admitted {
    connecting: quinn::Connecting,
    handshake_permit: OwnedSemaphorePermit,
    connection_permit: Option<OwnedSemaphorePermit>,
}

impl Admission {
    fn new(max_concurrent_handshakes: usize, max_concurrent_connections: Option<usize>) -> Self {
        Self {
            handshakes: Arc::new(Semaphore::new(max_concurrent_handshakes)),
            retry_threshold: max_concurrent_handshakes / 2,
            connections: max_concurrent_connections.map(|limit| Arc::new(Semaphore::new(limit))),
        }
    }

    /// Answers `incoming` with a Retry, refuses it or accepts it.
    fn admit(&self, incoming: quinn::Incoming) -> Option<Admitted> {
        // Under handshake load, make the client prove that it receives packets at its source
        // address: a forged source never sees the Retry, so it never returns with the token that
        // would let it take a handshake permit.
        if !incoming.remote_address_validated()
            && incoming.may_retry()
            && self.handshakes.available_permits() <= self.retry_threshold
        {
            if let Err(error) = incoming.retry() {
                error.into_incoming().refuse();
            }

            return None;
        }

        let Ok(connection_permit) = self
            .connections
            .clone()
            .map(Semaphore::try_acquire_owned)
            .transpose()
        else {
            incoming.refuse();
            return None;
        };
        let Ok(handshake_permit) = self.handshakes.clone().try_acquire_owned() else {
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

        tokio::select! {
            biased;
            () = wait_stopped(&mut stop) => break,
            sent = streams_tx.send((stream, info)) => {
                if sent.is_err() {
                    break;
                }
            }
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

        let mut packet = vec![0u8; 2048];
        let (len, _) = timeout(WAIT, capture.recv_from(&mut packet))
            .await
            .unwrap()
            .unwrap();
        client.close(0u32.into(), b"");
        packet.truncate(len);
        packet
    }

    async fn receive_datagram(socket: &UdpSocket) -> Vec<u8> {
        let mut datagram = vec![0u8; 2048];
        let (len, _) = timeout(WAIT, socket.recv_from(&mut datagram))
            .await
            .expect("the server must answer the forged Initial")
            .unwrap();
        datagram.truncate(len);
        datagram
    }

    /// Whether `datagram` starts with a QUIC version 1 Retry packet (RFC 9000, section 17.2.5).
    fn is_retry(datagram: &[u8]) -> bool {
        datagram.len() > 5 && datagram[0] & 0xf0 == 0xf0 && datagram[1..5] == [0, 0, 0, 1]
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
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .max_concurrent_handshakes(1)
            .handshake_timeout(Duration::from_millis(200));
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        let accept_task = tokio::spawn(async move { listener.accept().await });
        tokio::time::sleep(Duration::from_millis(10)).await;

        // Capture one valid QUIC Initial datagram and forward only that first packet to `addr`
        // from `blackhole`, leaving the server handshake in-flight until `handshake_timeout`.
        let capture = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let capture_addr = capture.local_addr().unwrap();
        let mut temp_client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        temp_client.set_default_client_config(id.quinn_client_config(&[]));
        let _attempt = temp_client.connect(capture_addr, "localhost").unwrap();

        let mut initial_packet = [0u8; 2048];
        let (len, _) = capture.recv_from(&mut initial_packet).await.unwrap();
        temp_client.close(0u32.into(), b"");

        let blackhole = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        blackhole
            .send_to(&initial_packet[..len], addr)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;

        // With the single permit occupied, a second client is refused immediately.
        let mut client2 = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client2.set_default_client_config(id.quinn_client_config(&[]));
        let refused = timeout(
            Duration::from_secs(1),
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
        tokio::time::sleep(Duration::from_millis(250)).await;
        let conn3 = client2.connect(addr, "localhost").unwrap().await.unwrap();
        let (mut send3, _recv3) = conn3.open_bi().await.unwrap();
        send3.write_all(b"ok").await.unwrap();

        let (_accepted, info) = accept_task.await.unwrap().unwrap().unwrap();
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

        // Forged Initials from addresses that never answer: each would hold a handshake permit
        // until `handshake_timeout`.
        let first_initial = capture_initial(&id).await;
        let second_initial = capture_initial(&id).await;

        // With both permits free, the first forged Initial is accepted and holds one permit.
        let first_blackhole = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        first_blackhole.send_to(&first_initial, addr).await.unwrap();
        let first_response = receive_datagram(&first_blackhole).await;
        assert!(!is_retry(&first_response));

        // With half of the permits taken, the second forged Initial gets a Retry instead.
        let second_blackhole = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        second_blackhole
            .send_to(&second_initial, addr)
            .await
            .unwrap();
        let second_response = receive_datagram(&second_blackhole).await;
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
        let (connection, reply) = timeout(Duration::from_secs(1), exchange)
            .await
            .expect("a client that answers the Retry must connect promptly");
        assert_eq!(reply, b"hello");

        // The echo waits for the client to acknowledge its FIN, so close only afterwards.
        drop(timeout(WAIT, echo_task).await.unwrap().unwrap());
        connection.close(0u32.into(), b"done");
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
        let deadline = Instant::now() + WAIT;
        let second = loop {
            match client.connect(addr, "localhost").unwrap().await {
                Ok(connection) => break connection,
                Err(error) => {
                    assert!(
                        Instant::now() < deadline,
                        "no connection was admitted after the first one closed: {error}"
                    );
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        };
        assert_refused().await;

        second.close(0u32.into(), b"done");
        server.abort();
    }
}
