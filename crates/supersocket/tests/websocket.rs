//! Tests of the WebSocket server, against tungstenite and against frames written by hand.

mod common;

use std::{
    io::ErrorKind,
    net::SocketAddr,
    pin::pin,
    sync::atomic::{AtomicUsize, Ordering},
    time::{Duration, Instant},
};

use common::WAIT;
use futures_util::{SinkExt, StreamExt};
use supersocket::{
    BoxStream, CloseReason, CommandPackage, ConnectionInfo, ConnectionParts, HandlerResult,
    PackageHandlingScheduler, PackageTask, Session, SessionStore,
    websocket::{
        Accept, CloseCode, CloseFrame, Message, MessageKind, Rejection, WebSocketBuilder,
        WebSocketCommand, WebSocketPackage, WebSocketServer, WebSocketSession, WebSocketState,
    },
};
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async,
    tungstenite::{
        self,
        client::IntoClientRequest,
        protocol::{CloseFrame as TungsteniteCloseFrame, frame::coding::CloseCode as Code},
    },
};

type Tungstenite = WebSocketStream<MaybeTlsStream<TcpStream>>;

fn start<S: Send + Sync + 'static>(
    builder: WebSocketBuilder<S>,
) -> (WebSocketServer<S>, SocketAddr) {
    let server = builder.listen("127.0.0.1:0").build().unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();
    (server, address)
}

fn echo() -> WebSocketBuilder {
    WebSocketServer::builder().on_message(async |session, message| {
        session.send(&message).await?;
        Ok(())
    })
}

async fn connect(address: SocketAddr) -> Tungstenite {
    connect_async(format!("ws://{address}/")).await.unwrap().0
}

async fn next(ws: &mut Tungstenite) -> tungstenite::Message {
    timeout(WAIT, ws.next())
        .await
        .expect("timed out waiting for a message")
        .expect("the connection ended")
        .unwrap()
}

/// Reads until the server closes the connection.
async fn expect_end(ws: &mut Tungstenite) {
    loop {
        match timeout(WAIT, ws.next())
            .await
            .expect("the connection stayed open")
        {
            None | Some(Err(_)) => return,
            Some(Ok(_)) => {}
        }
    }
}

fn close_code(message: tungstenite::Message) -> (u16, String) {
    match message {
        tungstenite::Message::Close(Some(frame)) => (frame.code.into(), frame.reason.to_string()),
        other => panic!("expected a close frame, got {other:?}"),
    }
}

/// Reports the close reason and the client's close frame of every session.
fn track_closes<S: Default + Send + Sync + 'static>(
    builder: WebSocketBuilder<S>,
) -> (
    WebSocketBuilder<S>,
    mpsc::UnboundedReceiver<(CloseReason, Option<CloseFrame>)>,
) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let builder = builder.on_closed(move |session, reason| {
        let sender = sender.clone();
        async move {
            let _ = sender.send((reason, session.close_frame().cloned()));
        }
    });
    (builder, receiver)
}

async fn next_close(
    closes: &mut mpsc::UnboundedReceiver<(CloseReason, Option<CloseFrame>)>,
) -> (CloseReason, Option<CloseFrame>) {
    timeout(WAIT, closes.recv())
        .await
        .expect("no session was closed")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn echoes_text_and_binary_to_tungstenite() {
    let (server, address) = start(echo());
    let (mut ws, response) = connect_async(format!("ws://{address}/echo")).await.unwrap();
    assert_eq!(response.status(), 101);

    ws.send(tungstenite::Message::text("hello")).await.unwrap();
    assert_eq!(next(&mut ws).await, tungstenite::Message::text("hello"));
    // Large enough for the 64-bit length form.
    let large = (0..300 * 1024).map(|index| index as u8).collect::<Vec<_>>();
    ws.send(tungstenite::Message::binary(large.clone()))
        .await
        .unwrap();
    assert_eq!(next(&mut ws).await, tungstenite::Message::binary(large));
    ws.send(tungstenite::Message::Ping("are you there".into()))
        .await
        .unwrap();
    assert_eq!(
        next(&mut ws).await,
        tungstenite::Message::Pong("are you there".into())
    );

    ws.close(None).await.unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn client_initiated_close_is_answered_and_reported() {
    let (builder, mut closes) = track_closes(echo());
    let (server, address) = start(builder);
    let mut ws = connect(address).await;

    ws.close(Some(TungsteniteCloseFrame {
        code: Code::Normal,
        reason: "bye".into(),
    }))
    .await
    .unwrap();
    assert_eq!(close_code(next(&mut ws).await), (1000, String::new()));
    let (reason, frame) = next_close(&mut closes).await;
    assert_eq!(reason, CloseReason::RemoteClosed);
    assert_eq!(
        frame,
        Some(CloseFrame {
            code: CloseCode::NORMAL,
            reason: "bye".into()
        })
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_initiated_close_waits_for_the_answer() {
    let (builder, mut closes) = track_closes(WebSocketServer::builder().on_message(
        async |session, message| {
            if message.as_text() == Some("close") {
                session.close(CloseCode::new(4000), "done")?;
                // Nothing may follow the close frame.
                assert!(session.send_text("late").await.is_err());
            }
            Ok(())
        },
    ));
    let (server, address) = start(builder);
    let mut ws = connect(address).await;

    ws.send(tungstenite::Message::text("close")).await.unwrap();
    assert_eq!(close_code(next(&mut ws).await), (4000, "done".into()));
    // Reading on sends tungstenite's answer; the server then closes the connection.
    expect_end(&mut ws).await;
    let (reason, frame) = next_close(&mut closes).await;
    assert_eq!(reason, CloseReason::LocalClosed);
    assert_eq!(frame.map(|frame| frame.code), Some(CloseCode::new(4000)));
    server.shutdown().await;
}

async fn open_session() -> (WebSocketServer, WebSocketSession, Tungstenite) {
    let (sender, mut sessions) = mpsc::unbounded_channel();
    let (server, address) = start(echo().on_connected(move |session| {
        sender.send(session).unwrap();
        std::future::ready(())
    }));
    let ws = connect(address).await;
    let session = timeout(WAIT, sessions.recv()).await.unwrap().unwrap();

    (server, session, ws)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_notifies_waiters_before_the_peer_answers() {
    let (server, session, mut ws) = open_session().await;
    let mut waiting = pin!(session.closed());
    assert!(futures_util::poll!(&mut waiting).is_pending());

    session.close(CloseCode::NORMAL, "done").unwrap();

    assert!(session.is_closed());
    timeout(Duration::from_secs(1), waiting).await.unwrap();
    assert!(futures_util::poll!(pin!(session.closed())).is_ready());
    assert!(!session.session().is_closed());
    assert_eq!(close_code(next(&mut ws).await), (1000, "done".into()));
    expect_end(&mut ws).await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_wakes_sends_waiting_for_a_fragment_writer() {
    let (server, session, mut ws) = open_session().await;
    let mut writer = session.send_fragmented(MessageKind::Text).await.unwrap();
    writer.write(b"part").await.unwrap();
    let mut waiting = pin!(session.send_fragmented(MessageKind::Binary));
    let mut text = pin!(session.send_text("late"));
    assert!(futures_util::poll!(&mut waiting).is_pending());
    assert!(futures_util::poll!(&mut text).is_pending());

    session.close(CloseCode::NORMAL, "").unwrap();

    let error = timeout(Duration::from_secs(1), waiting)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.kind(), ErrorKind::BrokenPipe);
    assert_eq!(
        timeout(WAIT, text).await.unwrap().unwrap_err().kind(),
        ErrorKind::BrokenPipe
    );
    drop(writer);

    // The close frame sealed the queue. Abandoning the fragment must still let the peer reply.
    assert!(!session.session().is_closed());
    assert_eq!(close_code(next(&mut ws).await).0, 1000);
    expect_end(&mut ws).await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn transport_eof_prevents_starting_a_fragmented_message() {
    let (server, session, ws) = open_session().await;
    drop(ws);
    timeout(WAIT, session.closed()).await.unwrap();

    let error = session
        .send_fragmented(MessageKind::Binary)
        .await
        .unwrap_err();

    assert_eq!(error.kind(), ErrorKind::BrokenPipe);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closing_the_transport_rejects_public_frames_but_keeps_the_close_reply() {
    let (report, mut reports) = mpsc::unbounded_channel();
    let (server, address) = start(WebSocketServer::builder().on_message(move |session, _| {
        let report = report.clone();
        async move {
            let mut writer = session.send_fragmented(MessageKind::Text).await?;
            let mut waiting = pin!(session.send_text("waiting"));
            assert!(futures_util::poll!(&mut waiting).is_pending());

            // The handler still owns the session and the close hook has not sealed its queue.
            session.session().close(CloseReason::LocalClosed);
            let results = [
                writer.write(b"part").await,
                writer.finish(b"end").await,
                waiting.await,
                session.send_text("late").await,
                session.try_send(&"late".into()),
                session.ping(b"late").await,
                session.send_fragmented(MessageKind::Binary).await.map(drop),
                session.close(CloseCode::NORMAL, "late"),
            ];
            report
                .send(results.map(|r| r.err().map(|e| e.kind())))
                .unwrap();

            Ok(())
        }
    }));
    let mut ws = connect(address).await;

    ws.send(tungstenite::Message::text("close")).await.unwrap();
    let results = timeout(WAIT, reports.recv()).await.unwrap().unwrap();

    assert_eq!(results, [Some(ErrorKind::BrokenPipe); 8]);
    assert_eq!(close_code(next(&mut ws).await), (1000, String::new()));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_tells_clients_the_server_is_going_away() {
    let (server, address) = start(echo());
    let mut ws = connect(address).await;
    ws.send(tungstenite::Message::text("ready")).await.unwrap();
    next(&mut ws).await;

    let shutdown = tokio::spawn(async move { server.shutdown().await });
    assert_eq!(close_code(next(&mut ws).await).0, 1001);
    timeout(WAIT, shutdown).await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handshakes_can_be_rejected_and_connected_sessions_greeted() {
    let (paths, mut connected) = mpsc::unbounded_channel();
    let (server, address) = start(
        echo()
            .on_handshake(async |session| match session.request().query() {
                Some("token=secret") => Ok(Accept::new()),
                _ => Err(Rejection::new(403, "wrong token")),
            })
            .on_connected(move |session| {
                let paths = paths.clone();
                async move {
                    let _ = paths.send(session.request().path().to_owned());
                    let _ = session.send_text("welcome").await;
                }
            }),
    );

    let error = connect_async(format!("ws://{address}/chat?token=wrong"))
        .await
        .unwrap_err();
    match error {
        tungstenite::Error::Http(response) => assert_eq!(response.status(), 403),
        other => panic!("expected an HTTP error, got {other:?}"),
    }

    let (mut ws, _) = connect_async(format!("ws://{address}/chat?token=secret"))
        .await
        .unwrap();
    assert_eq!(next(&mut ws).await, tungstenite::Message::text("welcome"));
    assert_eq!(
        timeout(WAIT, connected.recv()).await.unwrap().as_deref(),
        Some("/chat")
    );
    // Only the accepted session connected.
    assert_eq!(server.info().session_count(), 1);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn frames_cannot_precede_the_http_upgrade_response() {
    let (sender, mut results) = mpsc::unbounded_channel();
    let (server, address) = start(
        echo()
            .on_handshake(move |session| {
                let sender = sender.clone();
                async move {
                    let results = [
                        session.send_text("early").await,
                        session.try_send(&"early".into()),
                        session.ping(b"early").await,
                        session.send_fragmented(MessageKind::Binary).await.map(drop),
                        session.close(CloseCode::NORMAL, ""),
                    ];
                    sender.send(results).unwrap();

                    Ok(Accept::new())
                }
            })
            .on_connected(async |session| session.send_text("welcome").await.unwrap()),
    );

    let connection = connect_async(format!("ws://{address}/")).await;
    let results = timeout(WAIT, results.recv()).await.unwrap().unwrap();

    for result in results {
        assert_eq!(result.unwrap_err().kind(), ErrorKind::NotConnected);
    }

    let (mut ws, _) = connection.unwrap();
    assert_eq!(next(&mut ws).await, tungstenite::Message::text("welcome"));
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn negotiates_the_preferred_subprotocol() {
    let (server, address) = start(
        WebSocketServer::builder()
            .subprotocols(["chat.v2", "chat.v1"])
            .on_message(async |session, _message| {
                let protocol = session.protocol().unwrap_or("none").to_owned();
                session.send_text(&protocol).await?;
                Ok(())
            }),
    );
    let mut request = format!("ws://{address}/").into_client_request().unwrap();
    request.headers_mut().insert(
        "Sec-WebSocket-Protocol",
        "chat.v1, chat.v2".parse().unwrap(),
    );
    let (mut ws, response) = connect_async(request).await.unwrap();
    assert_eq!(response.headers()["Sec-WebSocket-Protocol"], "chat.v2");
    ws.send(tungstenite::Message::text("which")).await.unwrap();
    assert_eq!(next(&mut ws).await, tungstenite::Message::text("chat.v2"));
    server.shutdown().await;
}

#[derive(Default)]
struct Counter {
    messages: AtomicUsize,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sessions_carry_their_own_state() {
    let (server, address) = start(WebSocketServer::builder().session::<Counter>().on_message(
        async |session: WebSocketSession<Counter>, _message| {
            let count = session.messages.fetch_add(1, Ordering::SeqCst) + 1;
            session.send_text(&count.to_string()).await?;
            Ok(())
        },
    ));
    let mut ws = connect(address).await;
    for expected in ["1", "2", "3"] {
        ws.send(tungstenite::Message::text("count")).await.unwrap();
        assert_eq!(next(&mut ws).await, tungstenite::Message::text(expected));
    }
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn broadcasts_skip_connections_still_upgrading() {
    let (server, address) = start(WebSocketServer::builder().on_message(
        async |session, message| {
            // Non-blocking: a client that reads slowly does not hold up the others.
            for other in session.sessions() {
                let _ = other.try_send(&message);
            }
            Ok(())
        },
    ));
    let mut first = connect(address).await;
    let mut second = connect(address).await;
    // Connected, but the handshake request has not been sent yet.
    let mut upgrading = TcpStream::connect(address).await.unwrap();
    // Make sure the server has seen the raw connection before the broadcast.
    tokio::time::sleep(Duration::from_millis(50)).await;

    first
        .send(tungstenite::Message::text("hi all"))
        .await
        .unwrap();
    assert_eq!(next(&mut first).await, tungstenite::Message::text("hi all"));
    assert_eq!(
        next(&mut second).await,
        tungstenite::Message::text("hi all")
    );

    // The first bytes the late client receives are the handshake response.
    let response = RawClient::handshake(&mut upgrading).await;
    assert!(response.starts_with("HTTP/1.1 101 "), "{response}");
    server.shutdown().await;
}

/// A client that writes frames by hand.
struct RawClient {
    stream: TcpStream,
}

const MASK: [u8; 4] = [0xa1, 0xb2, 0xc3, 0xd4];

impl RawClient {
    async fn connect(address: SocketAddr) -> Self {
        Self::connect_with(address, "").await.0
    }

    /// Connects with `extra` header lines in the handshake request, and returns the response
    /// head as well.
    async fn connect_with(address: SocketAddr, extra: &str) -> (Self, String) {
        let mut stream = TcpStream::connect(address).await.unwrap();
        let response = Self::handshake_with(&mut stream, extra).await;
        assert!(response.starts_with("HTTP/1.1 101 "), "{response}");
        (Self { stream }, response)
    }

    /// Sends a handshake request and returns the response head.
    async fn handshake(stream: &mut TcpStream) -> String {
        Self::handshake_with(stream, "").await
    }

    fn request(extra: &str) -> String {
        format!(
            "GET / HTTP/1.1\r\nHost: localhost\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n\
             Sec-WebSocket-Version: 13\r\n{extra}\r\n"
        )
    }

    async fn handshake_with(stream: &mut TcpStream, extra: &str) -> String {
        stream
            .write_all(Self::request(extra).as_bytes())
            .await
            .unwrap();
        read_head(stream).await
    }

    /// Sends a frame whose first byte is `first`, masked unless `masked` is false.
    async fn send(&mut self, first: u8, payload: &[u8], masked: bool) {
        self.stream
            .write_all(&Self::frame(first, payload, masked))
            .await
            .unwrap();
    }

    fn frame(first: u8, payload: &[u8], masked: bool) -> Vec<u8> {
        let mut frame = vec![first];
        let mask_bit = if masked {
            0x80
        } else {
            0
        };
        match payload.len() {
            length @ 0..=125 => frame.push(mask_bit | length as u8),
            length => {
                frame.push(mask_bit | 126);
                frame.extend((length as u16).to_be_bytes());
            }
        }
        if masked {
            frame.extend(MASK);
            frame.extend(
                payload
                    .iter()
                    .zip(MASK.iter().cycle())
                    .map(|(byte, key)| byte ^ key),
            );
        } else {
            frame.extend(payload);
        }
        frame
    }

    /// Reads a frame from the server: its first byte and payload.
    async fn receive(&mut self) -> (u8, Vec<u8>) {
        timeout(WAIT, async {
            let mut header = [0; 2];
            self.stream.read_exact(&mut header).await.unwrap();
            assert_eq!(header[1] & 0x80, 0, "server frames are not masked");
            let length = match header[1] & 0x7F {
                126 => usize::from(self.stream.read_u16().await.unwrap()),
                127 => self.stream.read_u64().await.unwrap() as usize,
                length => usize::from(length),
            };
            let mut payload = vec![0; length];
            self.stream.read_exact(&mut payload).await.unwrap();
            (header[0], payload)
        })
        .await
        .expect("timed out waiting for a frame")
    }

    /// Expects a close frame with `code`, then the end of the connection.
    async fn expect_close(&mut self, code: CloseCode) {
        let (first, payload) = self.receive().await;
        assert_eq!(first, 0x88);
        assert_eq!(u16::from_be_bytes([payload[0], payload[1]]), code.code());
        let mut rest = Vec::new();
        let _ = timeout(WAIT, self.stream.read_to_end(&mut rest))
            .await
            .expect("the server did not close the connection");
    }
}

async fn read_head(stream: &mut (impl AsyncRead + Unpin)) -> String {
    let mut head = Vec::new();
    timeout(WAIT, async {
        while !head.ends_with(b"\r\n\r\n") {
            head.push(stream.read_u8().await.unwrap());
        }
    })
    .await
    .expect("timed out waiting for the response");
    String::from_utf8(head).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn joins_fragments_and_answers_pings_in_between() {
    let (server, address) = start(echo());
    let mut client = RawClient::connect(address).await;

    client.send(0x01, b"Hel", true).await;
    client.send(0x89, b"ping", true).await;
    client.send(0x80, b"lo", true).await;
    assert_eq!(client.receive().await, (0x8A, b"ping".to_vec()));
    assert_eq!(client.receive().await, (0x81, b"Hello".to_vec()));

    client.send(0x88, &[0x03, 0xE8], true).await;
    client.expect_close(CloseCode::NORMAL).await;
    server.shutdown().await;
}

#[tokio::test]
async fn scheduler_sees_only_complete_messages_and_can_skip_one() {
    struct Select(mpsc::UnboundedSender<Option<Message>>);

    impl PackageHandlingScheduler<WebSocketPackage, WebSocketState> for Select {
        async fn schedule(
            &self,
            task: PackageTask<'_, WebSocketPackage, WebSocketState>,
        ) -> HandlerResult {
            let message = task.package().message();
            self.0.send(message.cloned())?;
            if message.and_then(Message::as_text) == Some("skip") {
                return Ok(());
            }

            task.run().await
        }
    }

    let (sender, mut received) = mpsc::unbounded_channel();
    let (server, address) = start(echo().package_handling_scheduler(Select(sender)));
    let mut client = RawClient::connect(address).await;

    client.send(0x01, b"sk", true).await;
    client.send(0x89, b"ping", true).await;
    client.send(0x8A, b"pong", true).await;
    client.send(0x80, b"ip", true).await;
    client.send(0x82, b"binary", true).await;

    assert_eq!(client.receive().await, (0x8A, b"ping".to_vec()));
    assert_eq!(client.receive().await, (0x82, b"binary".to_vec()));
    client.send(0x88, &[0x03, 0xE8], true).await;
    client.expect_close(CloseCode::NORMAL).await;

    // Protocol violations must close the connection without visiting the scheduler.
    let mut invalid = RawClient::connect(address).await;
    invalid.send(0x81, b"unmasked", false).await;
    invalid.expect_close(CloseCode::PROTOCOL_ERROR).await;
    server.shutdown().await;

    assert_eq!(received.try_recv().unwrap(), Some(Message::from("skip")));
    assert_eq!(
        received.try_recv().unwrap(),
        Some(Message::from(&b"binary"[..]))
    );
    assert!(received.try_recv().is_err());
}

#[tokio::test]
async fn websocket_listener_setup_uses_final_options_and_overrides_the_server_factory() {
    let (sender, mut calls) = mpsc::unbounded_channel();
    let factory = move |label: &'static str| {
        let sender = sender.clone();
        move |stream: BoxStream, _: &ConnectionInfo| {
            sender.send(label).unwrap();
            std::future::ready(Ok(ConnectionParts::from_stream(stream)))
        }
    };
    let server = echo()
        .connection_factory(factory("server"))
        .configure_listeners(move |options, setup| {
            if options.no_delay {
                setup
            } else {
                setup.connection_factory(factory("local"))
            }
        })
        .listen("127.0.0.1:0")
        .listen("127.0.0.1:0")
        .configure(|options| options.listeners[0].no_delay = false)
        .build()
        .unwrap();
    let addresses = server.start().unwrap();

    let first = RawClient::connect(addresses[0].tcp().unwrap()).await;
    let second = RawClient::connect(addresses[1].tcp().unwrap()).await;

    assert_eq!(calls.try_recv().unwrap(), "local");
    assert_eq!(calls.try_recv().unwrap(), "server");
    drop((first, second));
    server.shutdown().await;
}

#[tokio::test]
async fn websocket_store_registers_upgraded_sessions_and_releases_bound_keys() {
    use std::sync::{Arc, Mutex};

    type CoreSession = Session<WebSocketState<Counter>>;

    #[derive(Clone, Default)]
    struct Store(Arc<Mutex<Option<CoreSession>>>);

    impl SessionStore<WebSocketState<Counter>> for Store {
        fn insert(&self, session: CoreSession) -> bool {
            if !session.is_handshake_complete() {
                return false;
            }

            *self.0.lock().unwrap() = Some(session);
            true
        }

        fn remove(&self, _: &CoreSession) {
            self.0.lock().unwrap().take();
        }

        fn get(&self, id: u64) -> Option<CoreSession> {
            self.0
                .lock()
                .unwrap()
                .as_ref()
                .filter(|s| s.id() == id)
                .cloned()
        }

        fn for_each(&self, visit: &mut dyn FnMut(&CoreSession)) {
            if let Some(session) = self.0.lock().unwrap().as_ref() {
                visit(session);
            }
        }
    }

    let store = Store::default();
    let (server, address) = start(
        WebSocketServer::builder()
            .session::<Counter>()
            .session_store(store.clone())
            .on_connected(async |session| {
                if session.session().bind_key("visitor") {
                    session.send_text("ready").await.unwrap();
                }
            }),
    );
    let mut client = RawClient::connect(address).await;
    assert_eq!(client.receive().await, (0x81, b"ready".to_vec()));
    let sessions = server.info().sessions();
    let session = sessions.get_by_key("visitor").unwrap();
    assert_eq!(store.get(session.id()).unwrap(), session);
    assert_eq!(server.sessions()[0].id(), session.id());

    client.send(0x88, &[0x03, 0xE8], true).await;
    client.expect_close(CloseCode::NORMAL).await;
    server.shutdown().await;

    assert!(sessions.get_by_key("visitor").is_none());
    assert!(store.get(session.id()).is_none());
}

#[tokio::test]
async fn rejected_websocket_registration_does_not_dispatch_a_buffered_message() {
    struct Reject(mpsc::UnboundedSender<bool>);

    impl SessionStore<WebSocketState> for Reject {
        fn insert(&self, session: Session<WebSocketState>) -> bool {
            self.0.send(session.is_handshake_complete()).unwrap();
            false
        }

        fn remove(&self, _: &Session<WebSocketState>) {}

        fn get(&self, _: u64) -> Option<Session<WebSocketState>> {
            None
        }

        fn for_each(&self, _: &mut dyn FnMut(&Session<WebSocketState>)) {}
    }

    let (inserted, mut upgrades) = mpsc::unbounded_channel();
    let (handled, mut messages) = mpsc::unbounded_channel();
    let server = WebSocketServer::builder()
        .session_store(Reject(inserted))
        .on_message(move |_, message| {
            handled.send(message).unwrap();
            std::future::ready(Ok(()))
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut client, stream) = tokio::io::duplex(1024);
    let mut request = RawClient::request("").into_bytes();
    request.extend(RawClient::frame(0x81, b"early", true));
    client.write_all(&request).await.unwrap();

    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    let response = read_head(&mut client).await;
    let after_upgrade = timeout(WAIT, client.read(&mut [0; 1]))
        .await
        .unwrap()
        .unwrap();
    server.shutdown().await;

    // The upgrade was queued before registration. The peer sees 101, then EOF without a frame.
    assert!(response.starts_with("HTTP/1.1 101 "));
    assert_eq!(after_upgrade, 0);
    assert!(upgrades.try_recv().unwrap());
    assert!(messages.try_recv().is_err());
    assert_eq!(server.info().session_count(), 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn protocol_violations_close_with_the_matching_code() {
    let (server, address) = start(echo().configure(|options| options.max_package_length = 1024));

    let mut unmasked = RawClient::connect(address).await;
    unmasked.send(0x81, b"plain", false).await;
    unmasked.expect_close(CloseCode::PROTOCOL_ERROR).await;

    let mut not_text = RawClient::connect(address).await;
    not_text.send(0x81, &[0xFF, 0xFE], true).await;
    not_text.expect_close(CloseCode::INVALID_PAYLOAD).await;

    let mut too_big = RawClient::connect(address).await;
    too_big.send(0x82, &[0; 2000], true).await;
    too_big.expect_close(CloseCode::MESSAGE_TOO_BIG).await;

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_that_are_not_handshakes_get_an_http_error() {
    let (server, address) = start(echo());
    let mut stream = TcpStream::connect(address).await.unwrap();
    stream
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let response = read_head(&mut stream).await;
    assert!(response.starts_with("HTTP/1.1 400 "), "{response}");
    let mut rest = Vec::new();
    timeout(WAIT, stream.read_to_end(&mut rest))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rest, b"not a WebSocket upgrade request");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connections_that_never_upgrade_time_out() {
    let limit = Duration::from_millis(200);
    let (server, address) = start(echo().configure(|options| options.handshake_timeout = limit));
    // The server can accept before the client task resumes from connect().
    let started = tokio::time::Instant::now();
    let mut stream = TcpStream::connect(address).await.unwrap();
    let mut rest = Vec::new();
    timeout(WAIT, stream.read_to_end(&mut rest))
        .await
        .expect("the server did not close the connection")
        .unwrap();
    assert!(started.elapsed() >= limit);
    assert!(rest.is_empty());
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handshakes_beyond_the_maximum_size_get_an_http_error() {
    let (server, address) = start(echo().configure(|options| options.max_package_length = 1024));
    let mut stream = TcpStream::connect(address).await.unwrap();
    // A head that is still incomplete when it passes the maximum size.
    let request = format!(
        "GET / HTTP/1.1\r\nHost: localhost\r\nCookie: {}",
        "x".repeat(2000)
    );
    stream.write_all(request.as_bytes()).await.unwrap();
    let response = read_head(&mut stream).await;
    assert!(response.starts_with("HTTP/1.1 431 "), "{response}");
    server.shutdown().await;
}

#[test]
fn keepalive_rejects_a_zero_ping_period_before_starting() {
    for builder in [
        WebSocketServer::builder().ping_interval(Duration::ZERO),
        WebSocketServer::builder().pong_timeout(Duration::ZERO),
        WebSocketServer::builder().pong_timeout(Duration::from_nanos(1)),
        WebSocketServer::builder()
            .ping_interval(Duration::from_secs(1))
            .pong_timeout(Duration::ZERO),
    ] {
        assert!(matches!(
            builder.build(),
            Err(supersocket::Error::InvalidOptions(_))
        ));
    }

    assert!(
        WebSocketServer::builder()
            .ping_interval(Duration::ZERO)
            .ping_interval(Duration::from_secs(1))
            .build()
            .is_ok()
    );
}

#[test]
fn keepalive_uses_the_final_timeout_only_for_an_implicit_period() {
    let tiny = Duration::from_nanos(1);
    let normal = Duration::from_secs(10);
    let builder = WebSocketServer::builder;

    for options in [
        builder().pong_timeout(tiny).pong_timeout(normal),
        builder().ping_interval(normal).pong_timeout(tiny),
        builder().pong_timeout(tiny).ping_interval(normal),
    ] {
        assert!(options.build().is_ok());
    }

    assert!(matches!(
        builder().pong_timeout(normal).pong_timeout(tiny).build(),
        Err(supersocket::Error::InvalidOptions(_))
    ));
}

#[test]
fn keepalive_rejects_an_interval_beyond_the_clock_range() {
    assert!(matches!(
        WebSocketServer::builder()
            .ping_interval(Duration::MAX)
            .build(),
        Err(supersocket::Error::InvalidOptions(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn silent_clients_are_pinged_then_closed() {
    let (server, address) = start(
        echo()
            .ping_interval(Duration::from_millis(100))
            .pong_timeout(Duration::from_millis(400)),
    );

    // A client that never answers is pinged and then closed with 1001. Reading until the close
    // frame tolerates however the pings and the close interleave under load.
    let mut silent = RawClient::connect(address).await;
    let mut pinged = false;
    let code = timeout(WAIT, async {
        loop {
            let (first, payload) = silent.receive().await;
            match first {
                0x89 => pinged = true,
                0x88 => return u16::from_be_bytes([payload[0], payload[1]]),
                other => panic!("unexpected frame 0x{other:02x}"),
            }
        }
    })
    .await
    .expect("the silent client was not closed");
    assert!(pinged, "the server never pinged the client");
    assert_eq!(code, 1001);
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_that_answer_pings_stay_connected() {
    let pong_timeout = Duration::from_millis(300);
    let (server, address) = start(
        echo()
            .ping_interval(Duration::from_millis(50))
            .pong_timeout(pong_timeout),
    );
    let mut client = RawClient::connect(address).await;

    // Answer every ping with a pong for well over the pong timeout.
    let until = Instant::now() + pong_timeout * 3;
    while Instant::now() < until {
        let (first, payload) = client.receive().await;
        if first == 0x89 {
            client.send(0x8a, &payload, true).await; // a masked pong
        }
    }

    // Still connected: a message is echoed.
    client.send(0x81, b"alive", true).await; // a masked text frame
    let (first, payload) = client.receive().await;
    assert_eq!(first, 0x81, "a text frame");
    assert_eq!(payload, b"alive");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn accepted_handshakes_can_add_response_headers() {
    let (server, address) =
        start(echo().on_handshake(async |_session| {
            Ok(Accept::new().header("Set-Cookie", "sid=1; HttpOnly"))
        }));
    let (mut ws, response) = connect_async(format!("ws://{address}/")).await.unwrap();
    assert_eq!(response.headers()["set-cookie"], "sid=1; HttpOnly");
    ws.close(None).await.unwrap();
    server.shutdown().await;
}

struct Origin {
    from: SocketAddr,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn session_state_can_come_from_the_connection() {
    let (server, address) = start(
        WebSocketServer::builder()
            .session_with(|connection| Origin {
                from: connection.remote_addr(),
            })
            .on_message(async |session: WebSocketSession<Origin>, _message| {
                session.send_text(&session.from.to_string()).await?;
                Ok(())
            }),
    );
    let mut ws = connect(address).await;
    ws.send(tungstenite::Message::text("who am I"))
        .await
        .unwrap();
    let reply = next(&mut ws).await;
    assert!(
        reply.to_text().unwrap().starts_with("127.0.0.1:"),
        "{reply}"
    );
    server.shutdown().await;
}

struct Add;

impl WebSocketCommand<CommandPackage> for Add {
    fn key(&self) -> String {
        "ADD".into()
    }

    async fn execute(&self, session: &WebSocketSession, package: CommandPackage) -> HandlerResult {
        let mut sum = 0i64;
        for arg in package.args() {
            sum += arg.parse::<i64>()?;
        }
        session.send_text(&sum.to_string()).await?;
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn text_messages_are_dispatched_to_commands() {
    let (server, address) = start(WebSocketServer::builder().commands(|commands| {
        commands
            .add(Add)
            .on_unknown(async |session, package: CommandPackage| {
                session
                    .send_text(&format!("unknown {}", package.key))
                    .await?;
                Ok(())
            });
    }));
    let mut ws = connect(address).await;
    ws.send(tungstenite::Message::text("ADD 1 2 3"))
        .await
        .unwrap();
    assert_eq!(next(&mut ws).await.to_text().unwrap(), "6");
    ws.send(tungstenite::Message::text("MUL 2 3"))
        .await
        .unwrap();
    assert_eq!(next(&mut ws).await.to_text().unwrap(), "unknown MUL");
    // Binary messages are not commands.
    ws.send(tungstenite::Message::binary(vec![1, 2, 3]))
        .await
        .unwrap();
    ws.send(tungstenite::Message::text("ADD 4 5"))
        .await
        .unwrap();
    assert_eq!(next(&mut ws).await.to_text().unwrap(), "9");
    server.shutdown().await;
}

/// Connects offering `protocols` and returns the connection and the subprotocol the server chose.
async fn connect_offering(address: SocketAddr, protocols: &str) -> (Tungstenite, Option<String>) {
    let mut request = format!("ws://{address}/").into_client_request().unwrap();
    request
        .headers_mut()
        .insert("Sec-WebSocket-Protocol", protocols.parse().unwrap());
    let (ws, response) = connect_async(request).await.unwrap();
    let chosen = response
        .headers()
        .get("sec-websocket-protocol")
        .map(|value| value.to_str().unwrap().to_owned());
    (ws, chosen)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn subprotocols_can_have_handlers_of_their_own() {
    let (server, address) = start(
        WebSocketServer::builder()
            .subprotocol("upper", |upper| {
                upper.on_message(async |session, message| {
                    let text = message.as_text().unwrap_or_default().to_uppercase();
                    session.send_text(&text).await?;
                    Ok(())
                })
            })
            .subprotocol("calc", |calc| {
                calc.commands(|commands| {
                    commands.add(Add);
                })
            })
            .subprotocols(["plain"])
            .on_message(async |session, message| {
                session.send(&message).await?;
                Ok(())
            }),
    );
    for (offered, chosen, sent, expected) in [
        ("calc", Some("calc"), "ADD 2 2", "4"),
        ("upper", Some("upper"), "hi", "HI"),
        // The server's order of preference decides.
        ("plain, upper", Some("upper"), "hi", "HI"),
        // A subprotocol without a handler of its own uses the default one.
        ("plain", Some("plain"), "hi", "hi"),
    ] {
        let (mut ws, protocol) = connect_offering(address, offered).await;
        assert_eq!(protocol.as_deref(), chosen, "{offered}");
        ws.send(tungstenite::Message::text(sent)).await.unwrap();
        assert_eq!(
            next(&mut ws).await.to_text().unwrap(),
            expected,
            "{offered}"
        );
        ws.close(None).await.unwrap();
    }
    // A client whose subprotocols are all unknown gets none, and the default handler; tungstenite
    // refuses such a response, so the frames are written by hand.
    let (mut client, response) =
        RawClient::connect_with(address, "Sec-WebSocket-Protocol: unknown\r\n").await;
    assert!(!response.contains("Sec-WebSocket-Protocol"), "{response}");
    client.send(0x81, b"hi", true).await;
    assert_eq!(client.receive().await, (0x81, b"hi".to_vec()));
    server.shutdown().await;
}

#[cfg(feature = "deflate")]
mod compression {
    use super::*;
    use supersocket::websocket::CompressionOptions;

    /// "Hello", compressed as in RFC 7692 section 7.2.3.1.
    const HELLO: [u8; 7] = [0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00];
    /// 4096 zero bytes, compressed.
    const ZEROS_4096: [u8; 21] = [
        0xec, 0xc1, 0x01, 0x0d, 0x00, 0x00, 0x00, 0xc2, 0xa0, 0xf7, 0x4f, 0x6d, 0x0f, 0x07, 0x14,
        0x00, 0x00, 0x00, 0xf0, 0x6e, 0x00,
    ];
    /// What browsers offer.
    const OFFER: &str = "Sec-WebSocket-Extensions: permessage-deflate; client_max_window_bits\r\n";

    fn compressing(options: CompressionOptions) -> WebSocketBuilder {
        echo().compression(options)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn compression_is_negotiated_and_long_replies_are_compressed() {
        let (server, address) = start(compressing(CompressionOptions {
            threshold: 64,
            ..CompressionOptions::default()
        }));
        let (mut client, response) = RawClient::connect_with(address, OFFER).await;
        assert!(
            response.contains(
                "Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; \
                 client_no_context_takeover\r\n"
            ),
            "{response}"
        );
        // A compressed message from the client is decompressed; the short reply is sent as it is.
        client.send(0xC1, &HELLO, true).await;
        assert_eq!(client.receive().await, (0x81, b"Hello".to_vec()));
        // A long reply is compressed, whether or not the request was.
        let long = "a".repeat(2000);
        client.send(0x81, long.as_bytes(), true).await;
        let (first, payload) = client.receive().await;
        assert_eq!(first, 0xC1, "a compressed text frame");
        assert!(payload.len() < 100, "{} bytes", payload.len());
        // A fragmented compressed message is decompressed once it is complete.
        client.send(0x41, &HELLO[..3], true).await;
        client.send(0x80, &HELLO[3..], true).await;
        assert_eq!(client.receive().await, (0x81, b"Hello".to_vec()));
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn offers_the_server_cannot_honor_are_declined() {
        let (server, address) = start(compressing(CompressionOptions::default()));
        let (mut client, response) = RawClient::connect_with(
            address,
            "Sec-WebSocket-Extensions: permessage-deflate; server_max_window_bits=10\r\n",
        )
        .await;
        assert!(!response.contains("Sec-WebSocket-Extensions"), "{response}");
        // Without the extension, RSV1 is a protocol error.
        client.send(0xC1, &HELLO, true).await;
        client.expect_close(CloseCode::PROTOCOL_ERROR).await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn final_deflate_blocks_do_not_truncate_messages() {
        let (server, address) = start(compressing(CompressionOptions::default()));
        let (mut client, _) = RawClient::connect_with(address, OFFER).await;
        let blocks = b"\x01\x05\x00\xfa\xffHello\x00\x05\x00\xfa\xffWorld\x00";
        client.send(0xC1, blocks, true).await;
        assert_eq!(client.receive().await, (0x81, b"HelloWorld".to_vec()));
        // Both the WebSocket and DEFLATE block boundaries may split this message.
        client.send(0x41, &blocks[..12], true).await;
        client.send(0x80, &blocks[12..], true).await;
        assert_eq!(client.receive().await, (0x81, b"HelloWorld".to_vec()));
        client
            .send(0xC1, b"\x01\x05\x00\xfa\xffHello\xff", true)
            .await;
        client.expect_close(CloseCode::INVALID_PAYLOAD).await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn truncated_nonfinal_deflate_messages_close_without_delivery() {
        for reset in [true, false] {
            let (server, address) = start(compressing(CompressionOptions {
                server_no_context_takeover: reset,
                client_no_context_takeover: reset,
                ..CompressionOptions::default()
            }));
            for payload in [
                &b""[..],
                &b"\x00\x05\x00\xfa\xffw"[..],
                &b"\x00\x0a\x00\xf5\xffw"[..],
                &b"\x00\x01\x00\xfe\xffw"[..],
            ] {
                let (mut client, _) = RawClient::connect_with(address, OFFER).await;
                client.send(0xC1, &HELLO, true).await;
                assert_eq!(client.receive().await, (0x81, b"Hello".to_vec()));
                client.send(0xC2, payload, true).await;
                client.expect_close(CloseCode::INVALID_PAYLOAD).await;
            }
            server.shutdown().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn messages_that_decompress_beyond_the_limit_are_refused() {
        let (server, address) = start(
            compressing(CompressionOptions::default())
                .configure(|options| options.max_package_length = 1024),
        );
        let (mut client, _) = RawClient::connect_with(address, OFFER).await;
        client.send(0xC2, &ZEROS_4096, true).await;
        client.expect_close(CloseCode::MESSAGE_TOO_BIG).await;
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn broadcasts_with_try_send_are_compressed_too() {
        let (server, address) = start(
            WebSocketServer::builder()
                .compression(CompressionOptions {
                    threshold: 0,
                    ..CompressionOptions::default()
                })
                .on_message(async |session, message| {
                    session.try_send(&message)?;
                    Ok(())
                }),
        );
        let (mut client, _) = RawClient::connect_with(address, OFFER).await;
        let long = "b".repeat(2000);
        client.send(0x81, long.as_bytes(), true).await;
        let (first, payload) = client.receive().await;
        assert_eq!(first, 0xC1, "a compressed text frame");
        assert!(payload.len() < 100, "{} bytes", payload.len());
        server.shutdown().await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn messages_can_be_sent_in_fragments() {
    let (server, address) = start(WebSocketServer::builder().on_message(
        async |session, message| {
            match message.as_text() {
                Some("stream") => {
                    let mut writer = session.send_fragmented(MessageKind::Text).await?;
                    // A message sent meanwhile waits until the fragmented one is finished.
                    let other = session.clone();
                    let waiting = tokio::spawn(async move { other.send_text("after").await });
                    writer.write(b"part1").await?;
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    // A broadcast does not wait: it is skipped.
                    assert_eq!(
                        session.try_send(&"skipped".into()).unwrap_err().kind(),
                        std::io::ErrorKind::WouldBlock
                    );
                    writer.write(b"part2").await?;
                    writer.finish(b"part3").await?;
                    waiting.await.unwrap()?;
                }
                Some("abandon") => {
                    let mut writer = session.send_fragmented(MessageKind::Binary).await?;
                    writer.write(b"half").await?;
                    drop(writer);
                    session.send_text("still usable").await?;
                }
                _ => session.send(&message).await?,
            }
            Ok(())
        },
    ));
    let mut ws = connect(address).await;
    ws.send(tungstenite::Message::text("stream")).await.unwrap();
    assert_eq!(next(&mut ws).await.to_text().unwrap(), "part1part2part3");
    assert_eq!(next(&mut ws).await.to_text().unwrap(), "after");
    ws.send(tungstenite::Message::text("abandon"))
        .await
        .unwrap();
    assert_eq!(&next(&mut ws).await.into_data()[..], b"half");
    assert_eq!(next(&mut ws).await.to_text().unwrap(), "still usable");
    server.shutdown().await;
}

mod parity_audit {
    use std::{
        io,
        net::UdpSocket,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };

    use supersocket::{
        CommandFilter, Error, ListenAddr, Listener, ListenerFactory, ServerStatus,
        bytes::{Buf, Bytes, BytesMut},
        websocket::{
            ExtensionError, ExtensionOffer, HandshakeRequest, NegotiatedExtension, RsvBits,
            WebSocketExtension, WebSocketExtensionFactory, WebSocketRole, WebSocketUpgrade,
        },
    };
    #[cfg(feature = "json")]
    use supersocket::{Json, websocket::JsonWebSocketCommand};
    use tokio::net::TcpListener;

    use super::*;

    struct DummyUdpListener(UdpSocket);

    impl Listener for DummyUdpListener {
        fn local_addr(&self) -> ListenAddr {
            ListenAddr::Other(format!("udp://{}", self.0.local_addr().unwrap()))
        }

        async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
            std::future::pending().await
        }
    }

    struct AddressFactory(SocketAddr);

    impl ListenerFactory for AddressFactory {
        type Listener = DummyUdpListener;

        fn bind(&self) -> io::Result<Self::Listener> {
            UdpSocket::bind(self.0).map(DummyUdpListener)
        }
    }

    struct DuplexChannelListener(mpsc::Receiver<(BoxStream, ConnectionInfo)>);

    impl Listener for DuplexChannelListener {
        fn local_addr(&self) -> ListenAddr {
            ListenAddr::Other("memory://ws-factory".into())
        }

        async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
            Ok(self.0.recv().await)
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn listener_factory_rolls_back_failed_starts_retries_and_serves_upgrades() {
        let reserved = UdpSocket::bind("127.0.0.1:0").unwrap();
        let reserved_addr = reserved.local_addr().unwrap();
        let prebound = DummyUdpListener(UdpSocket::bind("127.0.0.1:0").unwrap());
        let prebound_addr = prebound.0.local_addr().unwrap();
        let fail_once = AtomicBool::new(true);
        let (tx, rx) = mpsc::channel(4);
        let rx_slot = Mutex::new(Some(rx));

        let server = echo()
            .listener_factory(AddressFactory(reserved_addr))
            .listener(prebound)
            .listener_factory(move || {
                if fail_once.swap(false, Ordering::SeqCst) {
                    return Err(io::ErrorKind::PermissionDenied.into());
                }

                let rx = rx_slot
                    .lock()
                    .unwrap()
                    .take()
                    .expect("factory bound once on successful retry");
                Ok(DuplexChannelListener(rx))
            })
            .listen("127.0.0.1:0")
            .build()
            .unwrap();

        assert_eq!(server.status(), ServerStatus::Idle);

        let first_err = server.start().unwrap_err();
        assert!(matches!(first_err, Error::Io(e) if e.kind() == io::ErrorKind::AddrInUse));
        assert_eq!(server.status(), ServerStatus::Idle);

        drop(reserved);
        let second_err = server.start().unwrap_err();
        assert!(matches!(second_err, Error::Io(e) if e.kind() == io::ErrorKind::PermissionDenied));
        assert_eq!(server.status(), ServerStatus::Idle);
        // The first factory's socket was dropped on rollback, while the prebound listener stayed.
        assert!(UdpSocket::bind(reserved_addr).is_ok());
        assert!(UdpSocket::bind(prebound_addr).is_err());

        let addresses = server.start().unwrap();
        assert_eq!(server.status(), ServerStatus::Running);
        assert_eq!(addresses.len(), 4);
        assert!(addresses[0].tcp().is_some());
        assert_eq!(addresses[1].to_string(), format!("udp://{reserved_addr}"));
        assert_eq!(addresses[2].to_string(), format!("udp://{prebound_addr}"));
        assert_eq!(addresses[3].to_string(), "memory://ws-factory");

        // Serve a real WebSocket upgrade over the custom factory-created listener.
        let (mut client_io, server_io) = tokio::io::duplex(4096);
        tx.send((Box::new(server_io), ConnectionInfo::default()))
            .await
            .unwrap();
        client_io
            .write_all(RawClient::request("").as_bytes())
            .await
            .unwrap();
        let response = read_head(&mut client_io).await;
        assert!(response.starts_with("HTTP/1.1 101 "), "{response}");
        client_io
            .write_all(&RawClient::frame(0x81, b"via-factory", true))
            .await
            .unwrap();
        let mut reply = [0u8; 13];
        timeout(WAIT, client_io.read_exact(&mut reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&reply[..2], &[0x81, 11]);
        assert_eq!(&reply[2..], b"via-factory");

        server.stop_accepting();
        assert_eq!(server.status(), ServerStatus::Draining);

        // Existing session keeps working while draining.
        client_io
            .write_all(&RawClient::frame(0x81, b"still-open", true))
            .await
            .unwrap();
        let mut second_reply = [0u8; 12];
        timeout(WAIT, client_io.read_exact(&mut second_reply))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&second_reply[2..], b"still-open");

        drop(client_io);
        drop(tx);
        server.shutdown().await;
        assert_eq!(server.status(), ServerStatus::Stopped);
        assert!(UdpSocket::bind(reserved_addr).is_ok());
        assert!(UdpSocket::bind(prebound_addr).is_ok());
    }

    struct SecretCommand;

    impl WebSocketCommand<CommandPackage> for SecretCommand {
        fn key(&self) -> String {
            "SECRET".into()
        }

        async fn execute(
            &self,
            session: &WebSocketSession,
            package: CommandPackage,
        ) -> HandlerResult {
            session
                .send_text(&format!("secret:{}", package.body))
                .await?;
            Ok(())
        }
    }

    struct PublicCommand;

    impl WebSocketCommand<CommandPackage> for PublicCommand {
        fn key(&self) -> String {
            "PUBLIC".into()
        }

        async fn execute(
            &self,
            session: &WebSocketSession,
            package: CommandPackage,
        ) -> HandlerResult {
            session
                .send_text(&format!("public:{}", package.body))
                .await?;
            Ok(())
        }
    }

    #[cfg(feature = "json")]
    #[derive(serde::Deserialize)]
    struct EchoPayload {
        msg: String,
    }

    #[cfg(feature = "json")]
    struct JsonSecret;

    #[cfg(feature = "json")]
    impl JsonWebSocketCommand for JsonSecret {
        type Value = EchoPayload;

        fn key(&self) -> String {
            "JSECRET".into()
        }

        async fn execute(&self, session: &WebSocketSession, value: EchoPayload) -> HandlerResult {
            session.send_text(&format!("json:{}", value.msg)).await?;
            Ok(())
        }
    }

    struct TraceFilter {
        label: &'static str,
        allow_prefix: Option<&'static str>,
        events: Arc<Mutex<Vec<String>>>,
    }

    impl CommandFilter<CommandPackage, WebSocketState> for TraceFilter {
        async fn on_executing(
            &self,
            session: &Session<WebSocketState>,
            package: &CommandPackage,
        ) -> bool {
            let ws = WebSocketSession::from(session.clone());
            self.events.lock().unwrap().push(format!(
                "before:{}:{}:{}",
                self.label,
                package.key,
                ws.request().path()
            ));
            match self.allow_prefix {
                Some(prefix) => package.body.starts_with(prefix),
                None => true,
            }
        }

        async fn on_executed(
            &self,
            _session: &Session<WebSocketState>,
            key: &String,
            result: &HandlerResult,
        ) {
            self.events.lock().unwrap().push(format!(
                "after:{}:{}:{}",
                self.label,
                key,
                result.is_ok()
            ));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn per_command_filters_wrap_individual_commands_on_default_and_subprotocol_dispatchers() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let sub_events = Arc::new(Mutex::new(Vec::new()));
        let trace_default = events.clone();
        let trace_sub = sub_events.clone();

        let (server, address) = start(
            WebSocketServer::builder()
                .commands(move |commands| {
                    commands
                        .filter(TraceFilter {
                            label: "global",
                            allow_prefix: None,
                            events: trace_default.clone(),
                        })
                        .add_filtered(
                            SecretCommand,
                            TraceFilter {
                                label: "secret",
                                allow_prefix: Some("ok:"),
                                events: trace_default.clone(),
                            },
                        )
                        .add(PublicCommand);
                    #[cfg(feature = "json")]
                    commands.add_filtered(
                        Json(JsonSecret),
                        TraceFilter {
                            label: "jsecret",
                            allow_prefix: Some("{\"msg\":\"allow"),
                            events: trace_default,
                        },
                    );
                })
                .subprotocol("admin", move |sub| {
                    sub.commands(move |commands| {
                        commands
                            .filter(TraceFilter {
                                label: "sub-global",
                                allow_prefix: None,
                                events: trace_sub.clone(),
                            })
                            .add_filtered(
                                SecretCommand,
                                TraceFilter {
                                    label: "sub-secret",
                                    allow_prefix: Some("admin:"),
                                    events: trace_sub,
                                },
                            )
                            .add(PublicCommand);
                    })
                }),
        );

        let (mut ws, _) = connect_async(format!("ws://{address}/api")).await.unwrap();
        // Rejected by per-command filter: command does not run, global filter still wraps it.
        ws.send(tungstenite::Message::text("SECRET denied"))
            .await
            .unwrap();
        // Public command skips SecretCommand's per-command filter completely.
        ws.send(tungstenite::Message::text("PUBLIC hello"))
            .await
            .unwrap();
        assert_eq!(next(&mut ws).await.to_text().unwrap(), "public:hello");

        ws.send(tungstenite::Message::text("SECRET ok:42"))
            .await
            .unwrap();
        assert_eq!(next(&mut ws).await.to_text().unwrap(), "secret:ok:42");

        #[cfg(feature = "json")]
        {
            ws.send(tungstenite::Message::text("JSECRET {\"msg\":\"deny\"}"))
                .await
                .unwrap();
            ws.send(tungstenite::Message::text("JSECRET {\"msg\":\"allowed\"}"))
                .await
                .unwrap();
            assert_eq!(next(&mut ws).await.to_text().unwrap(), "json:allowed");
        }
        ws.close(None).await.unwrap();

        let expected = vec![
            "before:global:SECRET:/api",
            "before:secret:SECRET:/api",
            "after:global:SECRET:true",
            "before:global:PUBLIC:/api",
            "after:global:PUBLIC:true",
            "before:global:SECRET:/api",
            "before:secret:SECRET:/api",
            "after:secret:SECRET:true",
            "after:global:SECRET:true",
        ];
        #[cfg(feature = "json")]
        let expected = {
            let mut expected = expected;
            expected.extend([
                "before:global:JSECRET:/api",
                "before:jsecret:JSECRET:/api",
                "after:global:JSECRET:true",
                "before:global:JSECRET:/api",
                "before:jsecret:JSECRET:/api",
                "after:jsecret:JSECRET:true",
                "after:global:JSECRET:true",
            ]);
            expected
        };
        assert_eq!(*events.lock().unwrap(), expected);

        let (mut admin, chosen) = connect_offering(address, "admin").await;
        assert_eq!(chosen.as_deref(), Some("admin"));
        admin
            .send(tungstenite::Message::text("SECRET nope"))
            .await
            .unwrap();
        admin
            .send(tungstenite::Message::text("SECRET admin:yes"))
            .await
            .unwrap();
        assert_eq!(
            next(&mut admin).await.to_text().unwrap(),
            "secret:admin:yes"
        );
        admin.close(None).await.unwrap();

        assert_eq!(
            *sub_events.lock().unwrap(),
            vec![
                "before:sub-global:SECRET:/",
                "before:sub-secret:SECRET:/",
                "after:sub-global:SECRET:true",
                "before:sub-global:SECRET:/",
                "before:sub-secret:SECRET:/",
                "after:sub-secret:SECRET:true",
                "after:sub-global:SECRET:true",
            ]
        );

        server.shutdown().await;
    }

    /// An external extension owning `RSV2` that XORs non-empty payloads with a negotiated byte key
    /// and optionally inflates a `0x00 <count>` marker to test decoded size enforcement.
    struct XorExtension {
        key: u8,
        rsv: RsvBits,
        bad_outbound_rsv: bool,
    }

    impl WebSocketExtension for XorExtension {
        fn rsv(&self) -> RsvBits {
            self.rsv
        }

        fn decode(
            &mut self,
            _kind: MessageKind,
            rsv: RsvBits,
            payload: &mut BytesMut,
            max_size: usize,
        ) -> Result<(), ExtensionError> {
            if rsv.is_empty() {
                return Ok(());
            }
            for byte in payload.iter_mut() {
                *byte ^= self.key;
            }
            if payload.first() == Some(&0xFF) {
                return Err(ExtensionError::invalid_payload("corrupt x-xor payload"));
            }
            if let [0xFE, high, low] = payload[..] {
                let len = usize::from(u16::from_be_bytes([high, low]));
                if len > max_size {
                    return Err(ExtensionError::too_big());
                }
                payload.clear();
                payload.resize(len, b'x');
            }
            Ok(())
        }

        fn encode(
            &mut self,
            _kind: MessageKind,
            payload: &mut BytesMut,
        ) -> Result<RsvBits, ExtensionError> {
            if self.bad_outbound_rsv {
                return Ok(RsvBits::RSV3);
            }
            if payload.is_empty() {
                return Ok(RsvBits::NONE);
            }
            for byte in payload.iter_mut() {
                *byte ^= self.key;
            }
            Ok(self.rsv)
        }
    }

    struct XorFactory {
        name: &'static str,
        rsv: RsvBits,
        calls: Arc<AtomicUsize>,
    }

    impl WebSocketExtensionFactory for XorFactory {
        fn name(&self) -> &str {
            self.name
        }

        fn negotiate(&self, offer: &ExtensionOffer<'_>) -> Option<NegotiatedExtension> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let bad_outbound_rsv = offer.param("bug") == Some(None);
            let key = match offer.param("key") {
                Some(Some(value)) => value.parse::<u8>().ok().filter(|&k| k != 0)?,
                None => 0x5A,
                _ => return None,
            };
            Some(
                NegotiatedExtension::new(XorExtension {
                    key,
                    rsv: self.rsv,
                    bad_outbound_rsv,
                })
                .param("key", key.to_string())
                .flag("active"),
            )
        }
    }

    struct PrefixExtension {
        decoded: Arc<AtomicUsize>,
        encoded: Arc<AtomicUsize>,
    }

    impl WebSocketExtension for PrefixExtension {
        fn decode(
            &mut self,
            _kind: MessageKind,
            _rsv: RsvBits,
            payload: &mut BytesMut,
            _max_size: usize,
        ) -> Result<(), ExtensionError> {
            self.decoded.fetch_add(1, Ordering::SeqCst);
            if payload.starts_with(b"in:") {
                payload.advance(3);
            }
            Ok(())
        }

        fn encode(
            &mut self,
            _kind: MessageKind,
            payload: &mut BytesMut,
        ) -> Result<RsvBits, ExtensionError> {
            self.encoded.fetch_add(1, Ordering::SeqCst);
            let mut framed = BytesMut::with_capacity(4 + payload.len());
            framed.extend_from_slice(b"out:");
            framed.extend_from_slice(payload);
            *payload = framed;
            Ok(RsvBits::NONE)
        }
    }

    struct PrefixFactory {
        decoded: Arc<AtomicUsize>,
        encoded: Arc<AtomicUsize>,
    }

    impl WebSocketExtensionFactory for PrefixFactory {
        fn name(&self) -> &str {
            "x-prefix"
        }

        fn negotiate(&self, _offer: &ExtensionOffer<'_>) -> Option<NegotiatedExtension> {
            Some(NegotiatedExtension::new(PrefixExtension {
                decoded: self.decoded.clone(),
                encoded: self.encoded.clone(),
            }))
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn negotiated_custom_extension_transforms_messages_fragments_and_enforces_rsv_rules() {
        let xor_calls = Arc::new(AtomicUsize::new(0));
        let prefix_decoded = Arc::new(AtomicUsize::new(0));
        let prefix_encoded = Arc::new(AtomicUsize::new(0));

        let (server, address) = start(
            WebSocketServer::builder()
                .configure(|options| options.max_package_length = 256)
                .extension(XorFactory {
                    name: "x-xor",
                    rsv: RsvBits::RSV2,
                    calls: xor_calls.clone(),
                })
                .extension(PrefixFactory {
                    decoded: prefix_decoded.clone(),
                    encoded: prefix_encoded.clone(),
                })
                .on_message(async |session, message| {
                    if message.as_text() == Some("fragment-stream") {
                        let err = session
                            .send_fragmented(MessageKind::Text)
                            .await
                            .unwrap_err();
                        assert_eq!(err.kind(), io::ErrorKind::Unsupported);
                        session.send_text("unsupported-ok").await?;
                        return Ok(());
                    }
                    if message.as_text() == Some("ext-header") {
                        session
                            .send_text(session.negotiated_extensions().unwrap_or("none"))
                            .await?;
                        return Ok(());
                    }
                    if message.as_text() == Some("trigger") {
                        let err = session.send(&message).await.unwrap_err();
                        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
                        session.close(CloseCode::INTERNAL_ERROR, "bad rsv")?;
                        return Ok(());
                    }
                    session.send(&message).await?;
                    Ok(())
                }),
        );

        // 1. Unsolicited check: client offers no extensions or an unknown extension.
        let (mut plain, plain_resp) =
            RawClient::connect_with(address, "Sec-WebSocket-Extensions: x-unknown\r\n").await;
        assert!(
            !plain_resp.contains("Sec-WebSocket-Extensions"),
            "{plain_resp}"
        );
        assert_eq!(xor_calls.load(Ordering::SeqCst), 0);
        plain.send(0x81, b"plain", true).await;
        assert_eq!(plain.receive().await, (0x81, b"plain".to_vec()));
        // Sending RSV2 when x-xor was not negotiated is a protocol violation (1002).
        plain.send(0xA1, b"illegal", true).await;
        plain.expect_close(CloseCode::PROTOCOL_ERROR).await;

        // 2. Fallback negotiation + fragmented UTF-8 payload whose wire bytes are non-UTF-8 + ping.
        let (mut client, resp) = RawClient::connect_with(
            address,
            "Sec-WebSocket-Extensions: x-xor; key=0, x-xor; key=255\r\n",
        )
        .await;
        assert_eq!(xor_calls.load(Ordering::SeqCst), 2);
        assert!(
            resp.contains("Sec-WebSocket-Extensions: x-xor; key=255; active\r\n"),
            "{resp}"
        );

        let xor_255 = |bytes: &[u8]| bytes.iter().map(|b| b ^ 0xFF).collect::<Vec<u8>>();

        // Multi-byte UTF-8 "héllo🌍" XORed with 0xFF (invalid UTF-8 on the wire!) across 2 fragments.
        let wire = xor_255("héllo🌍".as_bytes());
        client.send(0x21, &wire[..4], true).await; // FIN=0, RSV2=1, OP_TEXT
        client.send(0x89, b"hb", true).await; // Interleaved Ping (RSV=0)
        client.send(0x80, &wire[4..], true).await; // FIN=1, RSV=0, OP_CONTINUATION

        assert_eq!(client.receive().await, (0x8A, b"hb".to_vec()));
        let (first, echoed) = client.receive().await;
        assert_eq!(first, 0xA1); // FIN | RSV2 | OP_TEXT
        assert_eq!(xor_255(&echoed), "héllo🌍".as_bytes());

        // Inspect negotiated_extensions() on WebSocketSession.
        client.send(0xA1, &xor_255(b"ext-header"), true).await;
        let (first, header_echo) = client.receive().await;
        assert_eq!(first, 0xA1);
        assert_eq!(xor_255(&header_echo), b"x-xor; key=255; active");

        // Streaming FragmentWriter fails explicitly with Unsupported when custom extension is active.
        client.send(0xA1, &xor_255(b"fragment-stream"), true).await;
        let (first, fallback_echo) = client.receive().await;
        assert_eq!(first, 0xA1);
        assert_eq!(xor_255(&fallback_echo), b"unsupported-ok");

        // 3. Zero-RSV extension transforms messages even with RSV=0.
        let (mut traced, traced_resp) =
            RawClient::connect_with(address, "Sec-WebSocket-Extensions: x-prefix\r\n").await;
        assert!(
            traced_resp.contains("Sec-WebSocket-Extensions: x-prefix\r\n"),
            "{traced_resp}"
        );
        traced.send(0x81, b"in:world", true).await;
        assert_eq!(traced.receive().await, (0x81, b"out:world".to_vec()));
        assert_eq!(prefix_decoded.load(Ordering::SeqCst), 1);
        assert_eq!(prefix_encoded.load(Ordering::SeqCst), 1);

        // 4. RSV violations: unowned RSV3, RSV2 on Ping, RSV2 on Continuation.
        for bad_frames in [
            vec![(0x91u8, b"rsv3".to_vec())],
            vec![(0xA9u8, b"ping-rsv2".to_vec())],
            vec![(0x21u8, xor_255(b"ab")), (0xA0u8, xor_255(b"cd"))],
        ] {
            let (mut bad, _) =
                RawClient::connect_with(address, "Sec-WebSocket-Extensions: x-xor; key=255\r\n")
                    .await;
            for (first, data) in bad_frames {
                bad.send(first, &data, true).await;
            }
            bad.expect_close(CloseCode::PROTOCOL_ERROR).await;
        }

        // 5. Extension decode errors map to their CloseCode (1007 and 1009).
        let (mut corrupt, _) =
            RawClient::connect_with(address, "Sec-WebSocket-Extensions: x-xor; key=255\r\n").await;
        corrupt.send(0xA2, &xor_255(&[0xFF, 1, 2]), true).await;
        corrupt.expect_close(CloseCode::INVALID_PAYLOAD).await;

        let (mut bomb, _) =
            RawClient::connect_with(address, "Sec-WebSocket-Extensions: x-xor; key=255\r\n").await;
        bomb.send(0xA2, &xor_255(&[0xFE, 0x02, 0x00]), true).await; // expands to 512 > 256
        bomb.expect_close(CloseCode::MESSAGE_TOO_BIG).await;

        // 6. Outbound extension attempting to set unowned RSV3 fails explicitly.
        let (mut buggy, _) =
            RawClient::connect_with(address, "Sec-WebSocket-Extensions: x-xor; key=1; bug\r\n")
                .await;
        buggy.send(0x81, b"trigger", true).await;
        let (first, close_payload) = buggy.receive().await;
        assert_eq!(first, 0x88);
        assert_eq!(
            u16::from_be_bytes([close_payload[0], close_payload[1]]),
            CloseCode::INTERNAL_ERROR.code()
        );
        assert_eq!(&close_payload[2..], b"bad rsv");
        buggy.send(0x88, &close_payload[..2], true).await;

        server.shutdown().await;
    }

    #[cfg(feature = "deflate")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn custom_extension_composes_with_compression_and_rejects_rsv_conflicts() {
        use supersocket::websocket::CompressionOptions;

        let calls_rsv2 = Arc::new(AtomicUsize::new(0));
        let calls_rsv1 = Arc::new(AtomicUsize::new(0));
        let calls_rsv2_dup = Arc::new(AtomicUsize::new(0));

        let (server, address) = start(
            WebSocketServer::builder()
                .compression(CompressionOptions {
                    threshold: 0,
                    ..CompressionOptions::default()
                })
                .extension(XorFactory {
                    name: "x-xor",
                    rsv: RsvBits::RSV2,
                    calls: calls_rsv2,
                })
                .extension(XorFactory {
                    name: "x-rsv1-conflict",
                    rsv: RsvBits::RSV1,
                    calls: calls_rsv1,
                })
                .extension(XorFactory {
                    name: "x-rsv2-conflict",
                    rsv: RsvBits::RSV2,
                    calls: calls_rsv2_dup,
                })
                .on_message(async |session, message| {
                    if message
                        .as_text()
                        .is_some_and(|t| t.starts_with("broadcast:"))
                    {
                        session.try_send(&message)?;
                        return Ok(());
                    }
                    session.send(&message).await?;
                    Ok(())
                }),
        );

        // 1. RSV conflicts during negotiation:
        //    - permessage-deflate claims RSV1, so x-rsv1-conflict is declined.
        //    - x-xor claims RSV2, so x-rsv2-conflict is declined.
        let (mut client, resp) = RawClient::connect_with(
            address,
            "Sec-WebSocket-Extensions: permessage-deflate, x-rsv1-conflict; key=7, x-xor; key=9, x-rsv2-conflict; key=3\r\n",
        )
        .await;
        assert!(
            resp.contains(
                "Sec-WebSocket-Extensions: permessage-deflate; server_no_context_takeover; \
                 client_no_context_takeover, x-xor; key=9; active\r\n"
            ),
            "{resp}"
        );

        // RFC 7692 compressed "Hello" = [0xf2, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00], then XORed with 9.
        let compressed_hello = [0xf2u8, 0x48, 0xcd, 0xc9, 0xc9, 0x07, 0x00];
        let xored_hello: Vec<u8> = compressed_hello.iter().map(|b| b ^ 9).collect();
        // Send fragmented with RSV1 | RSV2 (0x61 = RSV1 | RSV2 | OP_TEXT).
        client.send(0x61, &xored_hello[..3], true).await;
        client.send(0x80, &xored_hello[3..], true).await;

        // Short 5-byte "Hello" does not shrink under DEFLATE, so outbound skips RSV1 and sets RSV2.
        let (first, short_reply) = client.receive().await;
        assert_eq!(first, 0xA1); // FIN | RSV2 | OP_TEXT
        let unxored_short: Vec<u8> = short_reply.iter().map(|b| b ^ 9).collect();
        assert_eq!(unxored_short, b"Hello");

        // A compressible message shrinks under DEFLATE, so outbound sets RSV1 | RSV2 (0xE1).
        let repeated = "Hello ".repeat(32);
        let raw_repeated_xored: Vec<u8> = repeated.bytes().map(|b| b ^ 9).collect();
        client.send(0xA1, &raw_repeated_xored, true).await;
        let (first, reply) = client.receive().await;
        assert_eq!(first, 0xE1); // FIN | RSV1 | RSV2 | OP_TEXT
        let unxored: Vec<u8> = reply.iter().map(|b| b ^ 9).collect();
        let mut verify_codec = WebSocketUpgrade::client()
            .compression(CompressionOptions::default())
            .build_codec()
            .unwrap();
        let mut frame_buf = BytesMut::new();
        frame_buf.extend_from_slice(&[0xC1, unxored.len() as u8]);
        frame_buf.extend_from_slice(&unxored);
        let decoded = verify_codec.decode(&mut frame_buf).unwrap().unwrap();
        assert_eq!(
            decoded,
            supersocket::websocket::WebSocketEvent::Message(Message::from(repeated.as_str()))
        );

        // try_send also applies both compression and custom extension!
        let long = format!("broadcast:{}", "z".repeat(200));
        let raw_xored: Vec<u8> = long.bytes().map(|b| b ^ 9).collect();
        client.send(0xA1, &raw_xored, true).await; // RSV2 only (uncompressed inbound, XORed)
        let (first, bcast_reply) = client.receive().await;
        assert_eq!(first, 0xE1); // FIN | RSV1 | RSV2 | OP_TEXT
        assert!(bcast_reply.len() < long.len());

        // 2. Reverse negotiation order: x-rsv1-conflict offered BEFORE permessage-deflate claims RSV1,
        //    so permessage-deflate is declined!
        let (_, rev_conflict_resp) = RawClient::connect_with(
            address,
            "Sec-WebSocket-Extensions: x-rsv1-conflict; key=5, permessage-deflate\r\n",
        )
        .await;
        assert!(
            rev_conflict_resp
                .contains("Sec-WebSocket-Extensions: x-rsv1-conflict; key=5; active\r\n"),
            "{rev_conflict_resp}"
        );
        assert!(!rev_conflict_resp.contains("permessage-deflate"));

        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn serve_upgraded_attaches_post_handshake_stream_with_buffered_tail_and_extensions() {
        let server = WebSocketServer::builder()
            .subprotocol("chat", |chat| {
                chat.on_message(async |session, message| {
                    let reply = format!(
                        "{}:{}:{}",
                        session.request().path(),
                        session.protocol().unwrap_or(""),
                        message.as_text().unwrap_or("")
                    );
                    session.send_text(&reply).await?;
                    Ok(())
                })
            })
            .build()
            .unwrap();
        server.start().unwrap();

        // Client role upgrade cannot be passed to serve_upgraded.
        let (a, _b) = tokio::io::duplex(64);
        assert!(matches!(
            server.serve_upgraded(a, ConnectionInfo::default(), WebSocketUpgrade::client()),
            Err(Error::InvalidOptions(_))
        ));

        // Conflicting RSV extensions on serve_upgraded are rejected explicitly.
        let (a, _b) = tokio::io::duplex(64);
        let conflicting = WebSocketUpgrade::server()
            .extension(XorExtension {
                key: 1,
                rsv: RsvBits::RSV2,
                bad_outbound_rsv: false,
            })
            .extension(XorExtension {
                key: 2,
                rsv: RsvBits::RSV2,
                bad_outbound_rsv: false,
            });
        assert!(matches!(
            server.serve_upgraded(a, ConnectionInfo::default(), conflicting),
            Err(Error::InvalidOptions(_))
        ));

        // Simulate an external HTTP server upgrading a TCP connection where the client already
        // pipelined a fragmented XORed message and a Ping right after `\r\n\r\n`.
        let ext_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let ext_addr = ext_listener.local_addr().unwrap();

        let client_task = tokio::spawn(async move {
            let mut tcp = TcpStream::connect(ext_addr).await.unwrap();
            let mut initial = RawClient::request("Sec-WebSocket-Protocol: chat\r\n").into_bytes();
            let xored: Vec<u8> = b"pipelined".iter().map(|b| b ^ 0x33).collect();
            initial.extend(RawClient::frame(0x21, &xored[..4], true));
            initial.extend(RawClient::frame(0x89, b"tail-ping", true));
            initial.extend(RawClient::frame(0x80, &xored[4..], true));
            tcp.write_all(&initial).await.unwrap();

            let resp = read_head(&mut tcp).await;
            assert!(resp.starts_with("HTTP/1.1 101 "), "{resp}");

            let mut ws = WebSocketUpgrade::client()
                .extension(XorExtension {
                    key: 0x33,
                    rsv: RsvBits::RSV2,
                    bad_outbound_rsv: false,
                })
                .into_stream(tcp)
                .unwrap();

            let first_event = timeout(WAIT, ws.next_event())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let second_event = timeout(WAIT, ws.next_event())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            let mut events = vec![first_event, second_event];

            ws.send_text("live").await.unwrap();
            let third_event = timeout(WAIT, ws.next_event())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            events.push(third_event);

            ws.close(CloseCode::NORMAL, "done").await.unwrap();
            events
        });

        let (mut accepted, remote_addr) = ext_listener.accept().await.unwrap();
        let local_addr = accepted.local_addr().unwrap();
        let mut buf = vec![0u8; 2048];
        let mut filled = 0;
        let head_end = loop {
            let n = accepted.read(&mut buf[filled..]).await.unwrap();
            filled += n;
            if let Some(pos) = buf[..filled].windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        // Wait briefly if the pipelined tail has not arrived in the same read yet.
        while filled == head_end {
            let n = accepted.read(&mut buf[filled..]).await.unwrap();
            filled += n;
        }
        let tail = Bytes::copy_from_slice(&buf[head_end..filled]);
        accepted
            .write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\
                  Connection: Upgrade\r\nSec-WebSocket-Protocol: chat\r\n\r\n",
            )
            .await
            .unwrap();

        let upgrade = WebSocketUpgrade::server()
            .buffered(tail)
            .request(HandshakeRequest::new("/upgraded?room=7").with_header("Host", "localhost"))
            .protocol("chat")
            .extension(XorExtension {
                key: 0x33,
                rsv: RsvBits::RSV2,
                bad_outbound_rsv: false,
            });
        server
            .serve_upgraded(
                accepted,
                ConnectionInfo::new(remote_addr, local_addr),
                upgrade,
            )
            .unwrap();

        let events = client_task.await.unwrap();
        assert!(
            events.contains(&supersocket::websocket::WebSocketEvent::Pong(
                Bytes::from_static(b"tail-ping")
            )),
            "{events:?}"
        );
        assert!(
            events.contains(&supersocket::websocket::WebSocketEvent::Message(
                Message::from("/upgraded:chat:pipelined")
            )),
            "{events:?}"
        );
        assert!(
            events.contains(&supersocket::websocket::WebSocketEvent::Message(
                Message::from("/upgraded:chat:live")
            )),
            "{events:?}"
        );
        assert_eq!(WebSocketUpgrade::server().role(), WebSocketRole::Server);

        server.shutdown().await;
    }
}
