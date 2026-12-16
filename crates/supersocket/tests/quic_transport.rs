//! End-to-end QUIC client transport, stream multiplexing and layer composition tests.

mod common;

use std::{net::SocketAddr, sync::Arc};

use common::{WAIT, next_reason, track_close_reasons};
use supersocket::{
    PackageHandler,
    prelude::*,
    quic::{
        QuicClientConfig, QuicConnector, QuicInfoExt, QuicListener, QuicServerConfig,
        rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
    },
};
use tokio::{
    sync::{Notify, mpsc},
    time::timeout,
};

const LOCAL: &str = "127.0.0.1:0";

struct TestIdentity {
    cert_der: CertificateDer<'static>,
    key_der: Vec<u8>,
}

impl TestIdentity {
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
            .alpn_protocols(["echo"])
    }

    fn client_config(&self) -> QuicClientConfig {
        QuicClientConfig::from_der_ca([self.cert_der.clone()])
            .unwrap()
            .alpn_protocols(["echo"])
    }

    fn connector(&self) -> QuicConnector {
        QuicConnector::new(self.client_config()).server_name("localhost")
    }
}

fn start_echo(config: QuicServerConfig) -> (Server<TextPackage>, SocketAddr) {
    let listener = QuicListener::bind(LOCAL.parse().unwrap(), config).unwrap();
    let addr = listener.local_addr();
    let server = Server::builder(LineFilter::default)
        .listener(listener)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()
        .unwrap();
    server.start().unwrap();
    (server, addr)
}

async fn receive_line(client: &mut EasyClient<TextPackage>, expected: &str) {
    let reply = timeout(WAIT, client.receive())
        .await
        .expect("timed out waiting for QUIC reply")
        .unwrap()
        .expect("QUIC stream closed unexpectedly");
    assert_eq!(reply.text.len(), expected.len());
    assert_eq!(reply.text, expected);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn preserves_framing_handles_large_packages_and_reuses_client_builder() {
    let id = TestIdentity::generate();
    let (server, addr) = start_echo(id.server_config());

    let clients = EasyClient::builder(LineFilter::default).transport(id.connector());
    let mut a = timeout(WAIT, clients.connect(addr)).await.unwrap().unwrap();
    let mut b = timeout(WAIT, clients.connect(addr)).await.unwrap().unwrap();

    assert_eq!(a.peer_addr(), Some(addr));
    assert_eq!(b.peer_addr(), Some(addr));
    assert!(a.local_addr().is_some());
    assert!(b.local_addr().is_some());
    assert_ne!(a.local_addr(), b.local_addr());

    a.send("first\r\nse").await.unwrap();
    b.send("other\r\n").await.unwrap();
    receive_line(&mut a, "first").await;
    receive_line(&mut b, "other").await;

    let large = "x".repeat(70_000);
    a.send(format!("cond\r\n{large}\r\n")).await.unwrap();
    receive_line(&mut a, "second").await;
    receive_line(&mut a, &large).await;

    assert_eq!(server.info().session_count(), 2);

    timeout(WAIT, a.close()).await.unwrap();
    timeout(WAIT, b.close()).await.unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn multiplexed_clients_share_one_quic_connection_without_cross_stream_blocking() {
    let id = TestIdentity::generate();
    let entered_hold = Arc::new(Notify::new());
    let release_hold = Arc::new(Notify::new());
    let (meta_tx, mut meta_rx) = mpsc::unbounded_channel();

    let listener = QuicListener::bind(LOCAL.parse().unwrap(), id.server_config()).unwrap();
    let addr = listener.local_addr();
    let entered_for_server = entered_hold.clone();
    let release_for_server = release_hold.clone();

    let server = Server::builder(LineFilter::default)
        .listener(listener)
        .on_package(move |session, package| {
            let entered = entered_for_server.clone();
            let release = release_for_server.clone();
            let meta_tx = meta_tx.clone();
            async move {
                let info = session.quic_info().expect("QUIC session metadata");
                let _ =
                    meta_tx.send((package.text.clone(), info.connection_id(), info.stream_id()));

                if package.text == "HOLD" {
                    entered.notify_one();
                    release.notified().await;
                    session.send("released\r\n").await?;
                    return Ok(());
                }

                session.send(format!("fast:{}\r\n", package.text)).await?;
                Ok(())
            }
        })
        .build()
        .unwrap();
    server.start().unwrap();

    let quic_conn = timeout(WAIT, id.connector().connect_connection(addr))
        .await
        .unwrap()
        .unwrap();
    let quic_conn_clone = quic_conn.clone();
    assert_ne!(quic_conn.connection_id(), 0);
    assert_eq!(quic_conn.connection_id(), quic_conn_clone.connection_id());

    let mut stream_a = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(quic_conn.clone())
            .connect(addr),
    )
    .await
    .unwrap()
    .unwrap();
    let mut stream_b = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(quic_conn_clone)
            .connect(addr),
    )
    .await
    .unwrap()
    .unwrap();

    assert_eq!(stream_a.local_addr(), Some(quic_conn.local_addr()));
    assert_eq!(stream_a.local_addr(), stream_b.local_addr());
    assert_eq!(stream_a.peer_addr(), Some(addr));
    assert_eq!(stream_b.peer_addr(), Some(addr));

    // Block stream A inside its server handler.
    stream_a.send("HOLD\r\n").await.unwrap();
    timeout(WAIT, entered_hold.notified()).await.unwrap();

    // Stream B shares the same QUIC connection and completes round-trips immediately
    // while stream A is still waiting on `release_hold`.
    stream_b.send("one\r\n").await.unwrap();
    receive_line(&mut stream_b, "fast:one").await;
    stream_b.send("two\r\n").await.unwrap();
    receive_line(&mut stream_b, "fast:two").await;

    // Now release stream A and verify it finishes cleanly.
    release_hold.notify_one();
    receive_line(&mut stream_a, "released").await;

    let mut hold_meta = None;
    let mut fast_meta = None;
    for _ in 0..3 {
        let (tag, conn_id, stream_id) = timeout(WAIT, meta_rx.recv()).await.unwrap().unwrap();
        if tag == "HOLD" {
            hold_meta = Some((conn_id, stream_id));
        } else if tag == "one" {
            fast_meta = Some((conn_id, stream_id));
        }
    }

    let (conn_a, sid_a) = hold_meta.expect("HOLD stream metadata");
    let (conn_b, sid_b) = fast_meta.expect("fast stream metadata");
    assert_eq!(conn_a, conn_b);
    assert_ne!(sid_a, sid_b);

    timeout(WAIT, stream_a.close()).await.unwrap();
    timeout(WAIT, stream_b.close()).await.unwrap();
    quic_conn.close(0, b"done");
    timeout(WAIT, server.shutdown()).await.unwrap();
}

struct GoodbyeHandler {
    received: mpsc::UnboundedSender<String>,
}

impl PackageHandler<TextPackage> for GoodbyeHandler {
    async fn handle(&self, session: &Session, package: TextPackage) -> HandlerResult {
        let _ = self.received.send(package.text.clone());
        if package.text == "QUIT" {
            session.close(CloseReason::LocalClosed);
            return Ok(());
        }

        if package.text != "final" {
            session.send(format!("{}\r\n", package.text)).await?;
        }

        Ok(())
    }

    async fn closing(&self, session: &Session, _reason: CloseReason) {
        let _ = session.send_last("BYE\r\n");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn delivers_tail_messages_and_server_closing_goodbye_before_eof() {
    let id = TestIdentity::generate();
    let (received_tx, mut received_rx) = mpsc::unbounded_channel();
    let listener = QuicListener::bind(LOCAL.parse().unwrap(), id.server_config()).unwrap();
    let addr = listener.local_addr();

    let (builder, mut reasons) =
        track_close_reasons(Server::builder(LineFilter::default).listener(listener));
    let server = builder
        .package_handler(GoodbyeHandler {
            received: received_tx,
        })
        .build()
        .unwrap();
    server.start().unwrap();

    // 1. Client tail send followed immediately by `close()` arrives before `RemoteClosed`.
    let client1 = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(id.connector())
            .connect(addr),
    )
    .await
    .unwrap()
    .unwrap();
    client1.send("final\r\n").await.unwrap();
    timeout(WAIT, client1.close()).await.unwrap();

    let delivered = timeout(WAIT, received_rx.recv()).await.unwrap().unwrap();
    assert_eq!(delivered, "final");
    assert_eq!(next_reason(&mut reasons).await, CloseReason::RemoteClosed);

    // 2. Server `PackageHandler::closing` (`session.send_last("BYE\r\n")`) arrives before `Ok(None)`.
    let mut client2 = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(id.connector())
            .connect(addr),
    )
    .await
    .unwrap()
    .unwrap();
    client2.send("hello\r\n").await.unwrap();
    assert_eq!(
        timeout(WAIT, received_rx.recv()).await.unwrap().unwrap(),
        "hello"
    );
    receive_line(&mut client2, "hello").await;

    client2.send("QUIT\r\n").await.unwrap();
    assert_eq!(
        timeout(WAIT, received_rx.recv()).await.unwrap().unwrap(),
        "QUIT"
    );
    receive_line(&mut client2, "BYE").await;

    let eof = timeout(WAIT, client2.receive()).await.unwrap().unwrap();
    assert!(eof.is_none());
    assert_eq!(next_reason(&mut reasons).await, CloseReason::LocalClosed);

    timeout(WAIT, client2.close()).await.unwrap();

    // 3. On a multiplexed QUIC connection where the server closes one stream after replying
    // (`STOP_SENDING(0)` on `RecvStream::drop`), `client.close()` without a second `receive()`
    // still records `ClientCloseReason::LocalClosed` instead of a spurious `WriteError`.
    let quic_conn = timeout(WAIT, id.connector().connect_connection(addr))
        .await
        .unwrap()
        .unwrap();
    let mut client3 = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(quic_conn.clone())
            .connect(addr),
    )
    .await
    .unwrap()
    .unwrap();
    let sender3 = client3.sender();
    client3.send("QUIT\r\n").await.unwrap();
    assert_eq!(
        timeout(WAIT, received_rx.recv()).await.unwrap().unwrap(),
        "QUIT"
    );
    receive_line(&mut client3, "BYE").await;
    assert_eq!(next_reason(&mut reasons).await, CloseReason::LocalClosed);

    timeout(WAIT, client3.close()).await.unwrap();
    assert_eq!(
        sender3.close_reason(),
        Some(supersocket::client::ClientCloseReason::LocalClosed)
    );

    quic_conn.close(0, b"done");
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn reconnects_cleanly_and_fails_on_untrusted_certificate_or_mismatched_alpn() {
    let server_id = TestIdentity::generate();
    let (server, addr) = start_echo(server_id.server_config());

    let builder = EasyClient::builder(LineFilter::default).transport(server_id.connector());

    let mut first = timeout(WAIT, builder.connect(addr)).await.unwrap().unwrap();
    first.send("one\r\n").await.unwrap();
    receive_line(&mut first, "one").await;
    timeout(WAIT, first.close()).await.unwrap();

    // Untrusted server certificate fails during `connect()`.
    let other_id = TestIdentity::generate();
    let untrusted_connector = QuicConnector::new(other_id.client_config()).server_name("localhost");
    let untrusted_result = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(untrusted_connector)
            .connect(addr),
    )
    .await
    .unwrap();
    assert!(untrusted_result.is_err());

    // Mismatched ALPN fails during `connect()`.
    let wrong_alpn_cfg = QuicClientConfig::from_der_ca([server_id.cert_der.clone()])
        .unwrap()
        .alpn_protocols(["wrong-protocol"]);
    let wrong_alpn_connector = QuicConnector::new(wrong_alpn_cfg).server_name("localhost");
    let wrong_alpn_result = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(wrong_alpn_connector)
            .connect(addr),
    )
    .await
    .unwrap();
    assert!(wrong_alpn_result.is_err());

    // Reconnecting with the valid builder still works cleanly.
    let mut second = timeout(WAIT, builder.connect(addr)).await.unwrap().unwrap();
    second.send("two\r\n").await.unwrap();
    receive_line(&mut second, "two").await;
    timeout(WAIT, second.close()).await.unwrap();

    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[cfg(feature = "gzip")]
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn composes_gzip_layer_and_gzip_connector_over_quic() {
    use supersocket::{GzipLayer, client::GzipConnector};

    let id = TestIdentity::generate();
    let listener = QuicListener::bind(LOCAL.parse().unwrap(), id.server_config()).unwrap();
    let addr = listener.local_addr();

    let server = Server::builder(LineFilter::default)
        .stream_layer(GzipLayer)
        .listener(listener)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()
        .unwrap();
    server.start().unwrap();

    let quic_conn = timeout(WAIT, id.connector().connect_connection(addr))
        .await
        .unwrap()
        .unwrap();

    let mut client1 = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(quic_conn.clone())
            .connector(GzipConnector)
            .connect(addr),
    )
    .await
    .unwrap()
    .unwrap();
    let mut client2 = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(id.connector())
            .connector(GzipConnector)
            .connect(addr),
    )
    .await
    .unwrap()
    .unwrap();

    for payload in ["hello over compressed QUIC".to_owned(), "z".repeat(100_000)] {
        client1.send(format!("{payload}\r\n")).await.unwrap();
        client2.send(format!("{payload}\r\n")).await.unwrap();
        receive_line(&mut client1, &payload).await;
        receive_line(&mut client2, &payload).await;
    }

    timeout(WAIT, client1.close()).await.unwrap();
    timeout(WAIT, client2.close()).await.unwrap();
    quic_conn.close(0, b"done");
    timeout(WAIT, server.shutdown()).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn send_timeout_resets_truncated_stream_as_socket_error_while_client_stays_alive() {
    use std::time::Duration;
    use supersocket::quic::{quinn, rustls};

    let id = TestIdentity::generate();
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![id.cert_der.clone()], id.private_key())
        .unwrap();
    let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls).unwrap();
    let mut quinn_server = quinn::ServerConfig::with_crypto(Arc::new(crypto));
    let mut transport = quinn::TransportConfig::default();
    transport.stream_receive_window(1024u32.into());
    quinn_server.transport_config(Arc::new(transport));

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let entered_handler = entered.clone();
    let release_handler = release.clone();

    let listener = QuicListener::bind(
        LOCAL.parse().unwrap(),
        QuicServerConfig::with_quinn(quinn_server),
    )
    .unwrap();
    let addr = listener.local_addr();

    let (builder, mut reasons) =
        track_close_reasons(Server::builder(LineFilter::default).listener(listener));
    let server = builder
        .on_package(move |_session, _package| {
            let entered = entered_handler.clone();
            let release = release_handler.clone();
            async move {
                entered.notify_one();
                release.notified().await;
                Ok(())
            }
        })
        .build()
        .unwrap();
    server.start().unwrap();

    let quic_conn = timeout(
        WAIT,
        QuicConnector::new(QuicClientConfig::from_der_ca([id.cert_der.clone()]).unwrap())
            .server_name("localhost")
            .connect_connection(addr),
    )
    .await
    .unwrap()
    .unwrap();

    let client = timeout(
        WAIT,
        EasyClient::builder(LineFilter::default)
            .transport(quic_conn.clone())
            .configure(|options| {
                options.send_timeout = Some(Duration::from_millis(60));
            })
            .connect(addr),
    )
    .await
    .unwrap()
    .unwrap();

    // Stall the server session after its first line so it stops draining `RecvStream`.
    client.send("stall\r\n").await.unwrap();
    timeout(WAIT, entered.notified()).await.unwrap();

    // Queue a 32 KiB line exceeding the 1 KiB QUIC stream receive window so the client writer
    // hits `send_timeout` mid-batch while `client` (owning `ReadHalf`) remains in scope.
    let huge = format!("{}\r\n", "x".repeat(32 * 1024));
    client.send(huge).await.unwrap();
    timeout(WAIT, client.closed()).await.unwrap();
    assert_eq!(
        client.close_reason(),
        Some(supersocket::client::ClientCloseReason::SendTimeout)
    );

    // Now let the server resume reading: it must observe `SocketError` (`RESET_STREAM`),
    // never a clean `RemoteClosed` at the truncated offset, even while `client` is still alive.
    release.notify_one();
    assert_eq!(next_reason(&mut reasons).await, CloseReason::SocketError);

    drop(client);
    quic_conn.close(0, b"done");
    timeout(WAIT, server.shutdown()).await.unwrap();
}
