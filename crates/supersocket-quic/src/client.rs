use std::{
    fmt, io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::{Arc, OnceLock},
    time::Duration,
};

use rustls::pki_types::CertificateDer;
use supersocket_client::{Connection, Connector, Endpoint, ToEndpoint};
use tokio::time::{Instant, timeout};

use crate::{
    QuicClientConfig,
    info::{handshake_data, peer_certificates},
    listener::tokio_runtime,
    stream::QuicStream,
};

/// Dials QUIC connections and opens bidirectional streams for
/// [`ClientBuilder::transport`](supersocket_client::ClientBuilder::transport).
///
/// When used directly as a [`Connector`], each `connect` call establishes a fresh QUIC connection
/// and opens one bidirectional stream on it. To multiplex several `EasyClient` streams over one
/// QUIC connection, call [`connect_connection`](Self::connect_connection) and pass clones of the
/// returned [`QuicConnection`] to `ClientBuilder::transport`.
#[derive(Clone, Default)]
pub struct QuicConnector {
    config: QuicClientConfig,
    cached_config: Arc<OnceLock<quinn::ClientConfig>>,
    local_addr: Option<SocketAddr>,
    server_name: Option<String>,
}

impl fmt::Debug for QuicConnector {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QuicConnector")
            .field("config", &self.config)
            .field("local_addr", &self.local_addr)
            .field("server_name", &self.server_name)
            .finish()
    }
}

impl QuicConnector {
    /// Creates a connector using `config` and an ephemeral local UDP port matched to each target
    /// address family.
    pub fn new(config: QuicClientConfig) -> Self {
        Self {
            config,
            cached_config: Arc::new(OnceLock::new()),
            local_addr: None,
            server_name: None,
        }
    }

    /// Binds outgoing UDP sockets to `address` and skips resolved target addresses of the other
    /// IP family.
    pub fn local_addr(mut self, address: SocketAddr) -> Self {
        self.local_addr = Some(address);
        self
    }

    /// Overrides the TLS SNI and certificate verification name instead of using the target
    /// endpoint's host, which is useful when connecting to a server by IP address.
    pub fn server_name(mut self, name: impl Into<String>) -> Self {
        self.server_name = Some(name.into());
        self
    }

    /// Establishes a multiplexed [`QuicConnection`] to `target` without opening a stream yet.
    pub async fn connect_connection(&self, target: impl ToEndpoint) -> io::Result<QuicConnection> {
        let target = target.to_endpoint()?;
        self.connect_endpoint(&target).await
    }

    async fn connect_endpoint(&self, target: &Endpoint) -> io::Result<QuicConnection> {
        let addresses = target.resolve().await?;
        let server_name = self.server_name.as_deref().unwrap_or_else(|| target.host());
        self.connect_addresses(target, server_name, addresses).await
    }

    fn client_config(&self) -> io::Result<quinn::ClientConfig> {
        if let Some(config) = self.cached_config.get() {
            return Ok(config.clone());
        }

        let config = self.config.build_quinn()?;
        let _ = self.cached_config.set(config.clone());
        Ok(config)
    }

    async fn connect_addresses(
        &self,
        target: impl std::fmt::Display,
        server_name: &str,
        mut addresses: Vec<SocketAddr>,
    ) -> io::Result<QuicConnection> {
        let client_config = self.client_config()?;
        let runtime = tokio_runtime()?;
        if let Some(local) = self.local_addr {
            addresses.retain(|peer| peer.is_ipv4() == local.is_ipv4());
        }

        if addresses.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("{target} did not resolve to a usable address"),
            ));
        }

        // Reuse one bound endpoint across fallback addresses when `local_addr` is fixed so a
        // non-zero local port does not fail with `AddrInUse` while an earlier attempt drains.
        let shared_endpoint = match self.local_addr {
            Some(local) => Some(bind_client_endpoint(local, &runtime)?),
            None => None,
        };

        let started = Instant::now();
        let mut last_error = None;
        for (index, &peer) in addresses.iter().enumerate() {
            let remaining = self
                .config
                .handshake_timeout
                .saturating_sub(started.elapsed());
            if remaining.is_zero() {
                if last_error.is_none() {
                    last_error = Some(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "QUIC handshake timed out",
                    ));
                }
                break;
            }

            let budget =
                (remaining / (addresses.len() - index) as u32).max(Duration::from_nanos(1));

            let attempt = match &shared_endpoint {
                Some((endpoint, local_addr)) => {
                    dial_on_endpoint(
                        endpoint.clone(),
                        *local_addr,
                        false,
                        &client_config,
                        peer,
                        server_name,
                        budget,
                    )
                    .await
                }
                None => {
                    let bind_addr = if peer.is_ipv4() {
                        (Ipv4Addr::UNSPECIFIED, 0).into()
                    } else {
                        (Ipv6Addr::UNSPECIFIED, 0).into()
                    };
                    match bind_client_endpoint(bind_addr, &runtime) {
                        Ok((endpoint, local_addr)) => {
                            dial_on_endpoint(
                                endpoint,
                                local_addr,
                                true,
                                &client_config,
                                peer,
                                server_name,
                                budget,
                            )
                            .await
                        }
                        Err(error) => Err(error),
                    }
                }
            };

            match attempt {
                Ok(connection) => return Ok(connection),
                Err(error) => last_error = Some(error),
            }
        }

        if let Some((endpoint, _)) = shared_endpoint {
            endpoint.close(0u32.into(), b"");
        }

        Err(last_error
            .unwrap_or_else(|| io::Error::new(io::ErrorKind::TimedOut, "QUIC handshake timed out")))
    }
}

fn bind_client_endpoint(
    bind_addr: SocketAddr,
    runtime: &Arc<dyn quinn::Runtime>,
) -> io::Result<(quinn::Endpoint, SocketAddr)> {
    let socket = std::net::UdpSocket::bind(bind_addr)?;
    socket.set_nonblocking(true)?;
    let local_addr = socket.local_addr()?;
    let endpoint = quinn::Endpoint::new(
        quinn::EndpointConfig::default(),
        None,
        socket,
        runtime.clone(),
    )?;
    Ok((endpoint, local_addr))
}

async fn dial_on_endpoint(
    endpoint: quinn::Endpoint,
    local_addr: SocketAddr,
    close_on_failure: bool,
    client_config: &quinn::ClientConfig,
    peer: SocketAddr,
    server_name: &str,
    budget: Duration,
) -> io::Result<QuicConnection> {
    let connecting = match endpoint.connect_with(client_config.clone(), peer, server_name) {
        Ok(connecting) => connecting,
        Err(error) => {
            if close_on_failure {
                endpoint.close(0u32.into(), b"");
            }
            return Err(map_connect_error(error));
        }
    };

    match timeout(budget, connecting).await {
        Ok(Ok(connection)) => Ok(QuicConnection {
            endpoint,
            connection,
            local_addr,
        }),
        Ok(Err(error)) => {
            if close_on_failure {
                endpoint.close(0u32.into(), b"");
            }
            Err(io::Error::from(error))
        }
        Err(_) => {
            if close_on_failure {
                endpoint.close(0u32.into(), b"");
            }
            Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "QUIC handshake timed out",
            ))
        }
    }
}

impl Connector for QuicConnector {
    async fn connect(
        &self,
        target: &Endpoint,
        previous: Option<Connection>,
    ) -> io::Result<Connection> {
        if previous.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "QuicConnector must be the first connector",
            ));
        }

        let connection = self.connect_endpoint(target).await?;
        connection.open_stream().await
    }
}

/// An established client QUIC connection capable of opening multiple concurrent bidirectional
/// streams.
///
/// Cloning is cheap and shares the same underlying QUIC connection. Passing a `QuicConnection`
/// to [`ClientBuilder::transport`](supersocket_client::ClientBuilder::transport) opens a new
/// bidirectional stream on this existing connection for each `EasyClient::connect` call (ignoring
/// the `connect` target because the QUIC connection is already established to [`peer_addr`](Self::peer_addr)).
#[derive(Debug, Clone)]
pub struct QuicConnection {
    #[expect(
        dead_code,
        reason = "keeps the client UDP endpoint alive while the handle exists"
    )]
    endpoint: quinn::Endpoint,
    connection: quinn::Connection,
    local_addr: SocketAddr,
}

impl QuicConnection {
    /// Local UDP socket address used by this QUIC connection.
    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Remote UDP socket address of the peer.
    pub fn peer_addr(&self) -> SocketAddr {
        self.connection.remote_address()
    }

    /// Stable identifier of this QUIC connection within the local process.
    pub fn connection_id(&self) -> usize {
        self.connection.stable_id()
    }

    /// Application protocol negotiated via ALPN during the TLS 1.3 handshake, if any.
    pub fn alpn_protocol(&self) -> Option<Vec<u8>> {
        handshake_data(&self.connection).and_then(|data| data.protocol)
    }

    /// Certificate chain presented by the server, leaf first.
    pub fn peer_certificates(&self) -> Vec<CertificateDer<'static>> {
        peer_certificates(&self.connection)
    }

    /// Closes the entire QUIC connection immediately with an application `error_code` and
    /// `reason`.
    pub fn close(&self, error_code: u32, reason: &[u8]) {
        self.connection.close(error_code.into(), reason);
    }

    /// Opens a fresh bidirectional stream on this QUIC connection wrapped as a client
    /// [`Connection`].
    pub async fn open_stream(&self) -> io::Result<Connection> {
        let (send, recv) = self.connection.open_bi().await.map_err(io::Error::from)?;
        Ok(Connection::from_parts(
            Box::new(QuicStream::new(send, recv)),
            Some(self.local_addr),
            Some(self.peer_addr()),
        ))
    }
}

impl Connector for QuicConnection {
    /// Opens a new bidirectional stream on this already-established QUIC connection.
    ///
    /// Note that `target` is ignored because the QUIC connection is already connected to
    /// [`peer_addr`](Self::peer_addr).
    async fn connect(
        &self,
        _target: &Endpoint,
        previous: Option<Connection>,
    ) -> io::Result<Connection> {
        if previous.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "QuicConnection must be the first connector",
            ));
        }

        self.open_stream().await
    }
}

fn map_connect_error(error: quinn::ConnectError) -> io::Error {
    match error {
        quinn::ConnectError::InvalidServerName(_)
        | quinn::ConnectError::InvalidRemoteAddress(_) => {
            io::Error::new(io::ErrorKind::InvalidInput, error)
        }
        other => io::Error::other(other),
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;

    use supersocket_server::Listener;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::{QuicInfoExt, QuicListener, QuicServerConfig, config::test_support::TestIdentity};

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connectors_reject_non_empty_previous_connection() {
        let id = TestIdentity::generate();
        let client_cfg = QuicClientConfig::from_der_ca([id.cert_der.clone()]).unwrap();
        let connector = QuicConnector::new(client_cfg);
        let target: Endpoint = "127.0.0.1:4433".parse().unwrap();

        let (ours, _theirs) = tokio::io::duplex(16);
        let err = Connector::connect(&connector, &target, Some(Connection::new(ours)))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);

        let mut listener = QuicListener::bind(
            "127.0.0.1:0".parse().unwrap(),
            QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key()),
        )
        .unwrap();
        let addr = listener.local_addr();
        let accept_task = tokio::spawn(async move {
            let _ = listener.accept().await;
        });

        let quic_conn = connector
            .server_name("localhost")
            .connect_connection(addr)
            .await
            .unwrap();

        let (ours, _theirs) = tokio::io::duplex(16);
        let err = Connector::connect(&quic_conn, &target, Some(Connection::new(ours)))
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::InvalidInput);

        accept_task.abort();
    }

    #[tokio::test]
    async fn fixed_local_addr_skips_mismatched_address_family() {
        let id = TestIdentity::generate();
        let client_cfg = QuicClientConfig::from_der_ca([id.cert_der]).unwrap();
        let connector = QuicConnector::new(client_cfg)
            .local_addr("127.0.0.1:0".parse().unwrap())
            .server_name("localhost");

        let err = connector
            .connect_connection("[::1]:4433")
            .await
            .unwrap_err();
        assert_eq!(err.kind(), ErrorKind::NotFound);
    }

    #[tokio::test]
    async fn handshake_times_out_against_silent_udp_socket() {
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let silent_addr = silent.local_addr().unwrap();

        let id = TestIdentity::generate();
        let client_cfg = QuicClientConfig::from_der_ca([id.cert_der])
            .unwrap()
            .handshake_timeout(Duration::from_millis(80));
        let connector = QuicConnector::new(client_cfg).server_name("localhost");

        let err = connector.connect_connection(silent_addr).await.unwrap_err();
        assert_eq!(err.kind(), ErrorKind::TimedOut);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn multiplexes_two_streams_on_one_quic_connection() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .alpn_protocols(["ss-mux"]);
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        let server_task = tokio::spawn(async move {
            let (mut s1, info1) = listener.accept().await.unwrap().unwrap();
            let (mut s2, info2) = listener.accept().await.unwrap().unwrap();

            let mut buf1 = Vec::new();
            s1.read_to_end(&mut buf1).await.unwrap();
            s1.write_all(&buf1).await.unwrap();
            s1.shutdown().await.unwrap();

            let mut buf2 = Vec::new();
            s2.read_to_end(&mut buf2).await.unwrap();
            s2.write_all(&buf2).await.unwrap();
            s2.shutdown().await.unwrap();

            (info1, info2)
        });

        let client_cfg = QuicClientConfig::from_der_ca([id.cert_der.clone()])
            .unwrap()
            .alpn_protocols(["ss-mux"]);
        let quic_conn = QuicConnector::new(client_cfg)
            .server_name("localhost")
            .connect_connection(addr)
            .await
            .unwrap();

        assert_eq!(quic_conn.peer_addr(), addr);
        assert!(quic_conn.local_addr().is_ipv4());
        assert_ne!(quic_conn.connection_id(), 0);
        assert_eq!(quic_conn.alpn_protocol().as_deref(), Some(&b"ss-mux"[..]));
        assert_eq!(quic_conn.peer_certificates(), vec![id.cert_der]);

        let conn_a = quic_conn.open_stream().await.unwrap();
        let ignored_target: Endpoint = "example.invalid:1".parse().unwrap();
        let conn_b = Connector::connect(&quic_conn, &ignored_target, None)
            .await
            .unwrap();
        assert_eq!(conn_a.peer_addr(), Some(addr));
        assert_eq!(conn_b.peer_addr(), Some(addr));

        let (mut stream_a, _, _) = conn_a.into_parts();
        let (mut stream_b, _, _) = conn_b.into_parts();

        stream_a.write_all(b"alpha").await.unwrap();
        stream_a.shutdown().await.unwrap();
        stream_b.write_all(b"beta").await.unwrap();
        stream_b.shutdown().await.unwrap();

        let mut reply_a = Vec::new();
        stream_a.read_to_end(&mut reply_a).await.unwrap();
        let mut reply_b = Vec::new();
        stream_b.read_to_end(&mut reply_b).await.unwrap();
        assert_eq!(reply_a, b"alpha");
        assert_eq!(reply_b, b"beta");

        let (info1, info2) = server_task.await.unwrap();
        let q1 = info1.quic_info().unwrap();
        let q2 = info2.quic_info().unwrap();
        assert_eq!(q1.connection_id(), q2.connection_id());
        assert_ne!(q1.stream_id(), q2.stream_id());
        assert_eq!(q1.alpn_protocol(), Some(&b"ss-mux"[..]));

        quic_conn.close(0, b"done");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connector_opens_single_stream_and_delivers_tail_bytes() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        let server_task = tokio::spawn(async move {
            let (mut stream, info) = listener.accept().await.unwrap().unwrap();
            let mut received = Vec::new();
            stream.read_to_end(&mut received).await.unwrap();
            (received, info)
        });

        let client_cfg = QuicClientConfig::from_der_ca([id.cert_der]).unwrap();
        let connector = QuicConnector::new(client_cfg).server_name("localhost");
        let target = Endpoint::from(addr);
        let connection = Connector::connect(&connector, &target, None).await.unwrap();
        let (mut stream, local, peer) = connection.into_parts();
        assert!(local.is_some());
        assert_eq!(peer, Some(addr));

        stream.write_all(b"single-stream-payload").await.unwrap();
        stream.shutdown().await.unwrap();
        drop(stream);

        let (received, info) = server_task.await.unwrap();
        assert_eq!(received, b"single-stream-payload");
        assert!(info.is_secure());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn fixed_nonzero_local_port_falls_back_across_multiple_addresses_without_addr_in_use() {
        let silent = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let silent_addr = silent.local_addr().unwrap();

        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let live_addr = listener.local_addr();
        let accept_task = tokio::spawn(async move {
            let _ = listener.accept().await;
        });

        let probe = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let fixed_local = probe.local_addr().unwrap();
        drop(probe);

        // Each address gets half of the budget, which must also cover a real handshake on a busy
        // machine.
        let client_cfg = QuicClientConfig::from_der_ca([id.cert_der])
            .unwrap()
            .handshake_timeout(Duration::from_secs(2));
        let connector = QuicConnector::new(client_cfg)
            .local_addr(fixed_local)
            .server_name("localhost");

        let quic_conn = connector
            .connect_addresses("localhost:4433", "localhost", vec![silent_addr, live_addr])
            .await
            .expect("second address must succeed from the same fixed local port");
        assert_eq!(quic_conn.local_addr(), fixed_local);
        assert_eq!(quic_conn.peer_addr(), live_addr);

        quic_conn.close(0, b"done");
        accept_task.abort();
    }

    /// Connects a [`QuicConnection`] to a plain quinn server that keeps quinn's default
    /// transport settings, and returns both ends.
    async fn connect_to_plain_quinn_server() -> (quinn::Endpoint, quinn::Connection, QuicConnection)
    {
        let id = TestIdentity::generate();
        let server_cfg =
            quinn::ServerConfig::with_single_cert(vec![id.cert_der.clone()], id.private_key())
                .unwrap();
        let server = quinn::Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = server.local_addr().unwrap();
        let connector = QuicConnector::new(QuicClientConfig::from_der_ca([id.cert_der]).unwrap())
            .server_name("localhost");

        let accepting = async {
            let incoming = server.accept().await.unwrap();
            incoming.await.unwrap()
        };
        let (accepted, client) = timeout(Duration::from_secs(5), async {
            tokio::join!(accepting, connector.connect_connection(addr))
        })
        .await
        .unwrap();
        (server, accepted, client.unwrap())
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connection_does_not_advertise_datagram_support() {
        let (_server, accepted, client) = connect_to_plain_quinn_server().await;

        assert_eq!(accepted.max_datagram_size(), None);

        client.close(0, b"done");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn server_cannot_open_streams_toward_the_client() {
        let (_server, accepted, client) = connect_to_plain_quinn_server().await;

        let opened = timeout(Duration::from_millis(200), accepted.open_bi()).await;

        assert!(
            opened.is_err(),
            "the client must not grant the server any bidirectional streams"
        );
        client.close(0, b"done");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn connector_caches_client_config_and_reuses_address_validation_token() {
        let id = TestIdentity::generate();
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .max_concurrent_connections(2);
        let mut listener = QuicListener::bind("127.0.0.1:0".parse().unwrap(), server_cfg).unwrap();
        let addr = listener.local_addr();

        let server_task = tokio::spawn(async move {
            let mut held = Vec::new();
            for _ in 0..3 {
                let (mut stream, _info) = listener.accept().await.unwrap().unwrap();
                let mut byte = [0u8; 1];
                stream.read_exact(&mut byte).await.unwrap();
                stream.write_all(&byte).await.unwrap();
                held.push(stream);
            }
            (listener, held)
        });

        let connector = QuicConnector::new(QuicClientConfig::from_der_ca([id.cert_der]).unwrap())
            .server_name("localhost");
        assert!(connector.cached_config.get().is_none());

        // First connection: receives a NEW_TOKEN from the server after exchanging 1 byte.
        let mut conn1 = Connector::connect(&connector, &addr.into(), None)
            .await
            .unwrap()
            .into_parts()
            .0;
        assert!(connector.cached_config.get().is_some());
        conn1.write_all(b"a").await.unwrap();
        let mut reply = [0u8; 1];
        conn1.read_exact(&mut reply).await.unwrap();
        conn1.shutdown().await.unwrap();
        drop(conn1);

        // Second connection via a clone shares the cached `quinn::ClientConfig` and its token store.
        let cloned = connector.clone();
        assert!(Arc::ptr_eq(&connector.cached_config, &cloned.cached_config));
        let mut conn2 = Connector::connect(&cloned, &addr.into(), None)
            .await
            .unwrap()
            .into_parts()
            .0;
        conn2.write_all(b"b").await.unwrap();
        conn2.read_exact(&mut reply).await.unwrap();
        conn2.shutdown().await.unwrap();
        drop(conn2);

        // Third connection via the original connector also reuses the cached config.
        let mut conn3 = Connector::connect(&connector, &addr.into(), None)
            .await
            .unwrap()
            .into_parts()
            .0;
        conn3.write_all(b"c").await.unwrap();
        conn3.read_exact(&mut reply).await.unwrap();
        conn3.shutdown().await.unwrap();
        drop(conn3);

        drop(
            timeout(Duration::from_secs(5), server_task)
                .await
                .unwrap()
                .unwrap(),
        );
    }
}
