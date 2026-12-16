//! QUIC listener integration tests without the optional `client` feature.

mod common;

use std::{
    io,
    net::SocketAddr,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use common::{Client, WAIT, next_reason, track_close_reasons};
use supersocket::{
    BoxStream, ConnectionInfo, ListenAddr, Listener,
    prelude::*,
    quic::{
        QuicInfo, QuicInfoExt, QuicListener, QuicServerConfig, quinn,
        rustls::{
            self, RootCertStore,
            pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
        },
    },
};
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UdpSocket,
    sync::{mpsc, oneshot},
    time::timeout,
};

const LOCAL: &str = "127.0.0.1:0";

static NEXT_TEMP_ID: AtomicUsize = AtomicUsize::new(0);

struct ServerIdentity {
    cert_der: CertificateDer<'static>,
    key_der: Vec<u8>,
}

impl ServerIdentity {
    fn generate() -> Self {
        let certified =
            rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
                .unwrap();

        Self {
            cert_der: certified.cert.der().clone(),
            key_der: certified.signing_key.serialize_der(),
        }
    }

    fn private_key(&self) -> PrivateKeyDer<'static> {
        PrivateKeyDer::from(PrivatePkcs8KeyDer::from(self.key_der.clone()))
    }

    fn server_config(&self) -> QuicServerConfig {
        QuicServerConfig::from_der(vec![self.cert_der.clone()], self.private_key())
    }

    fn roots(&self) -> RootCertStore {
        let mut roots = RootCertStore::empty();
        roots.add(self.cert_der.clone()).unwrap();
        roots
    }

    fn quinn_client_config(
        &self,
        client_identity: Option<(CertificateDer<'static>, PrivateKeyDer<'static>)>,
        alpn: &[&[u8]],
    ) -> quinn::ClientConfig {
        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_root_certificates(self.roots());

        let mut tls = match client_identity {
            Some((cert, key)) => builder.with_client_auth_cert(vec![cert], key).unwrap(),
            None => builder.with_no_client_auth(),
        };
        tls.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();

        let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap();
        quinn::ClientConfig::new(Arc::new(crypto))
    }
}

struct TestAuthority {
    pem: PathBuf,
    issuer: rcgen::Issuer<'static, rcgen::KeyPair>,
}

impl TestAuthority {
    fn new(label: &str) -> Self {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, format!("{label} ca"));
        params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::DigitalSignature,
        ];
        let cert = params.self_signed(&key).unwrap();

        let id = NEXT_TEMP_ID.fetch_add(1, Ordering::Relaxed);
        let directory = std::env::temp_dir().join(format!(
            "supersocket-quic-ca-{}-{label}-{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&directory).unwrap();
        let pem = directory.join("ca.pem");
        std::fs::write(&pem, cert.pem()).unwrap();

        Self {
            pem,
            issuer: rcgen::Issuer::new(params, key),
        }
    }

    fn issue(&self, common_name: &str) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
        let key = rcgen::KeyPair::generate().unwrap();
        let mut params = rcgen::CertificateParams::new(Vec::<String>::new()).unwrap();
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, common_name);
        params.extended_key_usages = vec![rcgen::ExtendedKeyUsagePurpose::ClientAuth];
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        let key = PrivatePkcs8KeyDer::from(key.serialize_der()).into();
        (cert.der().clone(), key)
    }
}

impl Drop for TestAuthority {
    fn drop(&mut self) {
        if let Some(directory) = self.pem.parent() {
            let _ = std::fs::remove_dir_all(directory);
        }
    }
}

fn parse_quic_listen_addr(addresses: &[ListenAddr]) -> SocketAddr {
    let [ListenAddr::Other(uri)] = addresses else {
        panic!("expected a single ListenAddr::Other, got {addresses:?}");
    };
    let socket_text = uri
        .strip_prefix("quic://")
        .unwrap_or_else(|| panic!("expected quic:// prefix, got {uri}"));
    socket_text.parse().unwrap()
}

fn client_endpoint(config: quinn::ClientConfig) -> quinn::Endpoint {
    let mut endpoint = quinn::Endpoint::client(LOCAL.parse().unwrap()).unwrap();
    endpoint.set_default_client_config(config);
    endpoint
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multiplexed_streams_create_distinct_sessions_with_shared_quic_metadata() {
    let id = ServerIdentity::generate();
    let config = id.server_config().alpn_protocols(["echo"]);
    let (reports_tx, mut reports_rx) = mpsc::unbounded_channel::<(u64, bool, QuicInfo, String)>();

    let server = Server::builder(LineFilter::default)
        .listen_quic(LOCAL, config)
        .on_package(move |session, package| {
            let reports_tx = reports_tx.clone();
            async move {
                let info = session.quic_info().expect("QUIC session metadata").clone();
                reports_tx
                    .send((
                        session.id(),
                        session.is_secure(),
                        info,
                        package.text.clone(),
                    ))
                    .unwrap();
                session.send(format!("{}\r\n", package.text)).await?;
                Ok(())
            }
        })
        .build()
        .unwrap();

    let addresses = server.start().unwrap();
    let address = parse_quic_listen_addr(&addresses);

    let endpoint = client_endpoint(id.quinn_client_config(None, &[b"echo"]));
    let connection = timeout(WAIT, endpoint.connect(address, "localhost").unwrap())
        .await
        .unwrap()
        .unwrap();

    let mut clients = Vec::new();
    for index in 0..3 {
        let (send, recv) = timeout(WAIT, connection.open_bi()).await.unwrap().unwrap();
        let mut client = Client::new(recv, send);
        let payload = format!("stream-{index}\r\n");
        client.send(payload.as_bytes()).await;
        clients.push((index, client));
    }

    for (index, client) in &mut clients {
        assert_eq!(client.line().await, format!("stream-{index}"));
    }

    assert_eq!(server.info().session_count(), 3);

    let mut session_ids = Vec::new();
    let mut connection_ids = Vec::new();
    let mut stream_ids = Vec::new();
    for _ in 0..3 {
        let (session_id, is_secure, quic_info, _text) =
            timeout(WAIT, reports_rx.recv()).await.unwrap().unwrap();
        assert!(is_secure);
        assert_eq!(quic_info.server_name(), Some("localhost"));
        assert_eq!(quic_info.alpn_protocol(), Some(&b"echo"[..]));
        assert!(quic_info.peer_certificates().is_empty());

        session_ids.push(session_id);
        connection_ids.push(quic_info.connection_id());
        stream_ids.push(quic_info.stream_id());
    }

    assert_eq!(connection_ids[0], connection_ids[1]);
    assert_eq!(connection_ids[1], connection_ids[2]);

    assert_ne!(session_ids[0], session_ids[1]);
    assert_ne!(session_ids[0], session_ids[2]);
    assert_ne!(session_ids[1], session_ids[2]);

    assert_ne!(stream_ids[0], stream_ids[1]);
    assert_ne!(stream_ids[0], stream_ids[2]);
    assert_ne!(stream_ids[1], stream_ids[2]);

    drop(clients);
    connection.close(0u32.into(), b"done");
    endpoint.close(0u32.into(), b"done");
    timeout(WAIT, server.shutdown()).await.unwrap();
}

async fn try_quic_roundtrip(config: quinn::ClientConfig, address: SocketAddr) -> bool {
    let endpoint = client_endpoint(config);
    let outcome = async {
        let connection = endpoint.connect(address, "localhost").ok()?.await.ok()?;
        let (mut send, recv) = connection.open_bi().await.ok()?;
        send.write_all(b"ping\r\n").await.ok()?;
        send.flush().await.ok()?;

        let mut line = String::new();
        let bytes = BufReader::new(recv).read_line(&mut line).await.ok()?;
        let _ = send.finish();
        connection.close(0u32.into(), b"");
        (bytes > 0 && line == "ok\r\n").then_some(())
    };

    let succeeded = timeout(WAIT, outcome).await.ok().flatten().is_some();
    endpoint.close(0u32.into(), b"");
    succeeded
}

fn start_mtls_reporter(
    config: QuicServerConfig,
) -> (
    Server<TextPackage>,
    SocketAddr,
    mpsc::UnboundedReceiver<Vec<CertificateDer<'static>>>,
) {
    let (certs_tx, certs_rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .listen_quic(LOCAL, config)
        .on_package(move |session, _package| {
            let certs_tx = certs_tx.clone();
            async move {
                let certs = session
                    .quic_info()
                    .expect("QUIC session metadata")
                    .peer_certificates()
                    .to_vec();
                let _ = certs_tx.send(certs);
                session.send("ok\r\n").await?;
                Ok(())
            }
        })
        .build()
        .unwrap();

    let address = parse_quic_listen_addr(&server.start().unwrap());
    (server, address, certs_rx)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn mutual_tls_enforces_required_and_optional_client_authentication() {
    let server_id = ServerIdentity::generate();
    let authority = TestAuthority::new("trusted");
    let stranger = TestAuthority::new("stranger");

    // 1. Required client certificate authentication.
    let required_cfg = server_id.server_config().client_ca(&authority.pem);
    let (server, address, mut certs_rx) = start_mtls_reporter(required_cfg);

    let (alice_cert, alice_key) = authority.issue("alice");
    assert!(
        try_quic_roundtrip(
            server_id.quinn_client_config(Some((alice_cert.clone(), alice_key)), &[]),
            address,
        )
        .await
    );
    let presented = timeout(WAIT, certs_rx.recv()).await.unwrap().unwrap();
    assert_eq!(presented, vec![alice_cert]);

    assert!(!try_quic_roundtrip(server_id.quinn_client_config(None, &[]), address).await);
    assert!(
        !try_quic_roundtrip(
            server_id.quinn_client_config(Some(stranger.issue("mallory")), &[]),
            address,
        )
        .await
    );
    assert!(certs_rx.try_recv().is_err());
    timeout(WAIT, server.shutdown()).await.unwrap();

    // 2. Optional client certificate authentication (`client_auth_optional(true)`).
    let optional_cfg = server_id
        .server_config()
        .client_ca(&authority.pem)
        .client_auth_optional(true);
    let (server, address, mut certs_rx) = start_mtls_reporter(optional_cfg);

    assert!(try_quic_roundtrip(server_id.quinn_client_config(None, &[]), address).await);
    let anonymous = timeout(WAIT, certs_rx.recv()).await.unwrap().unwrap();
    assert!(anonymous.is_empty());

    let (bob_cert, bob_key) = authority.issue("bob");
    assert!(
        try_quic_roundtrip(
            server_id.quinn_client_config(Some((bob_cert.clone(), bob_key)), &[]),
            address,
        )
        .await
    );
    let authenticated = timeout(WAIT, certs_rx.recv()).await.unwrap().unwrap();
    assert_eq!(authenticated, vec![bob_cert]);

    assert!(
        !try_quic_roundtrip(
            server_id.quinn_client_config(Some(stranger.issue("mallory")), &[]),
            address,
        )
        .await
    );
    assert!(certs_rx.try_recv().is_err());
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_random_and_oversized_datagrams_do_not_disrupt_quic_sessions() {
    let id = ServerIdentity::generate();
    let listener = QuicListener::bind(LOCAL.parse().unwrap(), id.server_config()).unwrap();
    let address = listener.local_addr();

    let server = Server::builder(LineFilter::default)
        .listener(listener)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()
        .unwrap();
    server.start().unwrap();

    let attacker = UdpSocket::bind(LOCAL).await.unwrap();
    let pseudo_random: Vec<u8> = (0..1350u32)
        .map(|i| (i.wrapping_mul(1103515245).wrapping_add(12345) >> 16) as u8)
        .collect();
    let oversized_8k = vec![0xd7; 8192];

    for datagram in [
        &[0x00][..],
        &[0xff; 7],
        &[0x40; 23],
        &[0x80; 64],
        &[0xc0; 1200],
        &pseudo_random,
        &vec![0x5a; 4096],
        &oversized_8k,
    ] {
        attacker.send_to(datagram, address).await.unwrap();
    }

    // Best-effort jumbo UDP datagram on platforms whose `maxdgram` allows > 9 KiB.
    let _ = attacker.send_to(&vec![0xee; 24_000], address).await;

    tokio::time::sleep(Duration::from_millis(20)).await;
    assert_eq!(server.info().session_count(), 0);

    let endpoint = client_endpoint(id.quinn_client_config(None, &[]));
    let connection = timeout(WAIT, endpoint.connect(address, "localhost").unwrap())
        .await
        .unwrap()
        .unwrap();

    let (send1, recv1) = timeout(WAIT, connection.open_bi()).await.unwrap().unwrap();
    let (send2, recv2) = timeout(WAIT, connection.open_bi()).await.unwrap().unwrap();
    let mut stream1 = Client::new(recv1, send1);
    let mut stream2 = Client::new(recv2, send2);

    stream1.send(b"alpha\r\n").await;
    stream2.send(b"beta\r\n").await;
    assert_eq!(stream1.line().await, "alpha");
    assert_eq!(stream2.line().await, "beta");

    // Inject more garbage datagrams while streams are active.
    attacker.send_to(&pseudo_random, address).await.unwrap();
    attacker.send_to(&oversized_8k, address).await.unwrap();

    stream1.send(b"still-alive-1\r\n").await;
    stream2.send(b"still-alive-2\r\n").await;
    assert_eq!(stream1.line().await, "still-alive-1");
    assert_eq!(stream2.line().await, "still-alive-2");

    drop(stream1);
    drop(stream2);
    connection.close(0u32.into(), b"");
    endpoint.close(0u32.into(), b"");
    timeout(WAIT, server.shutdown()).await.unwrap();
}

struct DropSignalListener {
    inner: QuicListener,
    dropped: Option<oneshot::Sender<()>>,
}

impl Listener for DropSignalListener {
    fn local_addr(&self) -> ListenAddr {
        Listener::local_addr(&self.inner)
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        self.inner.accept().await
    }
}

impl Drop for DropSignalListener {
    fn drop(&mut self) {
        if let Some(tx) = self.dropped.take() {
            let _ = tx.send(());
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stop_accepting_blocks_new_connections_while_active_stream_continues() {
    let id = ServerIdentity::generate();
    let inner = QuicListener::bind(LOCAL.parse().unwrap(), id.server_config()).unwrap();
    let address = inner.local_addr();
    let (dropped_tx, dropped_rx) = oneshot::channel();

    let server = Server::builder(LineFilter::default)
        .listener(DropSignalListener {
            inner,
            dropped: Some(dropped_tx),
        })
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()
        .unwrap();
    server.start().unwrap();

    let endpoint1 = client_endpoint(id.quinn_client_config(None, &[]));
    let conn1 = timeout(WAIT, endpoint1.connect(address, "localhost").unwrap())
        .await
        .unwrap()
        .unwrap();
    let (send1, recv1) = timeout(WAIT, conn1.open_bi()).await.unwrap().unwrap();
    let mut active = Client::new(recv1, send1);

    active.send(b"before-stop\r\n").await;
    assert_eq!(active.line().await, "before-stop");
    assert_eq!(server.info().session_count(), 1);

    server.stop_accepting();
    timeout(WAIT, dropped_rx).await.unwrap().unwrap();

    // New QUIC handshakes to the listener's port are no longer admitted.
    let mut short_cfg = id.quinn_client_config(None, &[]);
    let mut short_transport = quinn::TransportConfig::default();
    short_transport.initial_rtt(Duration::from_millis(15));
    short_transport.max_idle_timeout(Some(Duration::from_millis(150).try_into().unwrap()));
    short_cfg.transport_config(Arc::new(short_transport));

    let endpoint2 = client_endpoint(short_cfg);
    let rejected = timeout(WAIT, endpoint2.connect(address, "localhost").unwrap())
        .await
        .unwrap();
    assert!(rejected.is_err());
    endpoint2.close(0u32.into(), b"");

    // A new stream opened on the already-established QUIC connection is not admitted either.
    let (mut late_send, mut late_recv) = timeout(WAIT, conn1.open_bi()).await.unwrap().unwrap();
    late_send.write_all(b"unaccepted\r\n").await.unwrap();
    late_send.flush().await.unwrap();
    let mut late_buf = [0u8; 16];
    assert!(
        timeout(Duration::from_millis(80), late_recv.read(&mut late_buf))
            .await
            .is_err()
    );
    assert_eq!(server.info().session_count(), 1);

    // The already-accepted stream session keeps exchanging packages normally.
    for round in 1..=3 {
        let msg = format!("round-{round}\r\n");
        active.send(msg.as_bytes()).await;
        assert_eq!(active.line().await, format!("round-{round}"));
    }
    assert_eq!(server.info().session_count(), 1);

    drop(active);
    conn1.close(0u32.into(), b"");
    endpoint1.close(0u32.into(), b"");
    timeout(WAIT, server.shutdown()).await.unwrap();
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_detach_hands_over_quic_reader_writer_and_buffered_bytes() {
    let id = ServerIdentity::generate();
    let (buffered_tx, buffered_rx) = oneshot::channel::<Vec<u8>>();
    let buffered_tx = Arc::new(std::sync::Mutex::new(Some(buffered_tx)));

    let (builder, mut reasons) = track_close_reasons(
        Server::builder(LineFilter::default).listen_quic(LOCAL, id.server_config()),
    );
    let server = builder
        .on_package(move |session, package| {
            let buffered_tx = buffered_tx.clone();
            async move {
                if package.text != "RAW" {
                    session.send(format!("{}\r\n", package.text)).await?;
                    return Ok(());
                }

                session.send("switching\r\n").await?;
                let detaching = session.detach()?;
                tokio::spawn(async move {
                    let mut detached = timeout(WAIT, detaching)
                        .await
                        .unwrap()
                        .expect("QUIC stream handed over");

                    let read_ahead = detached.buffered.to_vec();
                    if let Some(tx) = buffered_tx.lock().unwrap().take() {
                        let _ = tx.send(read_ahead.clone());
                    }

                    let mut tail = Vec::new();
                    timeout(WAIT, detached.reader.read_to_end(&mut tail))
                        .await
                        .unwrap()
                        .unwrap();

                    let mut combined = read_ahead;
                    combined.extend_from_slice(&tail);
                    detached.writer.write_all(&combined).await.unwrap();
                    detached.writer.shutdown().await.unwrap();
                });

                Ok(())
            }
        })
        .build()
        .unwrap();

    let address = parse_quic_listen_addr(&server.start().unwrap());
    let endpoint = client_endpoint(id.quinn_client_config(None, &[]));
    let connection = timeout(WAIT, endpoint.connect(address, "localhost").unwrap())
        .await
        .unwrap()
        .unwrap();

    let (mut c_send, c_recv) = timeout(WAIT, connection.open_bi()).await.unwrap().unwrap();
    let mut c_reader = BufReader::new(c_recv);

    c_send.write_all(b"warmup\r\n").await.unwrap();
    c_send.flush().await.unwrap();
    let mut line = String::new();
    timeout(WAIT, c_reader.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(line, "warmup\r\n");

    // Send the detach trigger and read-ahead bytes in a single STREAM frame.
    c_send.write_all(b"RAW\r\nahead").await.unwrap();
    c_send.flush().await.unwrap();

    line.clear();
    timeout(WAIT, c_reader.read_line(&mut line))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(line, "switching\r\n");

    assert_eq!(next_reason(&mut reasons).await, CloseReason::Detached);
    let read_ahead = timeout(WAIT, buffered_rx).await.unwrap().unwrap();
    assert_eq!(read_ahead, b"ahead");

    // Stream additional raw bytes after detach and finish the client write half.
    c_send.write_all(b"-tail").await.unwrap();
    c_send.finish().unwrap();

    let mut raw_reply = Vec::new();
    timeout(WAIT, c_reader.read_to_end(&mut raw_reply))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(raw_reply, b"ahead-tail");

    connection.close(0u32.into(), b"");
    endpoint.close(0u32.into(), b"");
    timeout(WAIT, server.shutdown()).await.unwrap();
}
