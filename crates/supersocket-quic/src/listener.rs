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
    sync::{Semaphore, mpsc, watch},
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
            let coordinator = tokio::spawn(run_coordinator(
                self.endpoint.clone(),
                self.local,
                self.config.handshake_timeout,
                self.config.max_concurrent_handshakes,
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

async fn run_coordinator(
    endpoint: quinn::Endpoint,
    local_addr: SocketAddr,
    handshake_timeout: Duration,
    max_concurrent_handshakes: usize,
    streams_tx: mpsc::Sender<(QuicStream, ConnectionInfo)>,
    mut stop: watch::Receiver<bool>,
) {
    let mut tasks = JoinSet::new();
    let permits = Arc::new(Semaphore::new(max_concurrent_handshakes));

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
                let Ok(permit) = permits.clone().try_acquire_owned() else {
                    incoming.refuse();
                    continue;
                };
                let Ok(connecting) = incoming.accept() else {
                    continue;
                };

                tasks.spawn(serve_connection(
                    connecting,
                    permit,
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
    connecting: quinn::Connecting,
    permit: tokio::sync::OwnedSemaphorePermit,
    local_addr: SocketAddr,
    handshake_timeout: Duration,
    streams_tx: mpsc::Sender<(QuicStream, ConnectionInfo)>,
    mut stop: watch::Receiver<bool>,
) {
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
    drop(permit);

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
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::{QuicInfoExt, config::test_support::TestIdentity};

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
}
