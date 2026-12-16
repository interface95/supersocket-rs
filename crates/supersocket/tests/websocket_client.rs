//! Tests of the WebSocket client, against the WebSocket server and against tungstenite.

mod common;

use std::{io, net::SocketAddr};

use common::{WAIT, tls::TestCertificate};
use futures_util::{SinkExt, StreamExt};
use supersocket::{
    CloseReason,
    client::{ReadError, TlsConnector},
    websocket::{
        CloseCode, CloseFrame, Message, MessageKind, Rejection, WebSocketBuilder, WebSocketClient,
        WebSocketServer,
    },
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::mpsc,
    time::timeout,
};
use tokio_tungstenite::{
    accept_hdr_async,
    tungstenite::{
        self,
        handshake::{
            derive_accept_key,
            server::{Request, Response},
        },
    },
};

fn start(builder: WebSocketBuilder) -> (WebSocketServer, SocketAddr) {
    let server = builder.listen("127.0.0.1:0").build().unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();
    (server, address)
}

async fn receive(client: &mut WebSocketClient) -> Option<Message> {
    timeout(WAIT, client.receive())
        .await
        .expect("timed out waiting for a message")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn talks_to_the_websocket_server() {
    let (closes, mut closed) = mpsc::unbounded_channel();
    let (server, address) = start(
        WebSocketServer::builder()
            .subprotocols(["echo"])
            .on_message(async |session, message| {
                session.send(&message).await?;
                Ok(())
            })
            .on_closed(move |session, reason| {
                let closes = closes.clone();
                async move {
                    let _ = closes.send((reason, session.close_frame().cloned()));
                }
            }),
    );
    let mut client = WebSocketClient::builder(format!("ws://{address}/echo"))
        .subprotocols(["other", "echo"])
        .connect()
        .await
        .unwrap();
    assert_eq!(client.protocol(), Some("echo"));

    client.send_text("hello").await.unwrap();
    assert_eq!(receive(&mut client).await, Some(Message::from("hello")));
    let large = vec![42; 100_000];
    client.send_binary(&large).await.unwrap();
    assert_eq!(receive(&mut client).await, Some(Message::from(large)));

    client.close(CloseCode::NORMAL, "done").await.unwrap();
    let (reason, frame) = timeout(WAIT, closed.recv()).await.unwrap().unwrap();
    assert_eq!(reason, CloseReason::RemoteClosed);
    assert_eq!(
        frame,
        Some(CloseFrame {
            code: CloseCode::NORMAL,
            reason: "done".into()
        })
    );
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn receive_ends_when_the_server_closes() {
    let (server, address) = start(WebSocketServer::builder().on_message(
        async |session, _message| {
            session.close(CloseCode::new(4001), "bye")?;
            Ok(())
        },
    ));
    let mut client = WebSocketClient::connect(format!("ws://{address}/"))
        .await
        .unwrap();
    client.send_text("close me").await.unwrap();
    assert_eq!(receive(&mut client).await, None);
    assert_eq!(
        client.close_frame(),
        Some(&CloseFrame {
            code: CloseCode::new(4001),
            reason: "bye".into()
        })
    );
    assert!(client.send_text("late").await.is_err());
    assert_eq!(receive(&mut client).await, None);
    server.shutdown().await;
}

/// A tungstenite echo server that chooses the `echo` subprotocol, pings every client first and
/// reports the pongs it receives.
async fn start_tungstenite(pongs: mpsc::UnboundedSender<Vec<u8>>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let pongs = pongs.clone();
            tokio::spawn(async move {
                // tungstenite decides the type of the error.
                #[allow(clippy::result_large_err)]
                let choose_protocol = |request: &Request, mut response: Response| {
                    let offered = request
                        .headers()
                        .get("Sec-WebSocket-Protocol")
                        .and_then(|value| value.to_str().ok())
                        .unwrap_or_default();
                    if offered.split(',').any(|protocol| protocol.trim() == "echo") {
                        response
                            .headers_mut()
                            .insert("Sec-WebSocket-Protocol", "echo".parse().unwrap());
                    }
                    Ok(response)
                };
                let mut ws = accept_hdr_async(stream, choose_protocol).await.unwrap();
                ws.send(tungstenite::Message::Ping("hi".into()))
                    .await
                    .unwrap();
                while let Some(Ok(message)) = ws.next().await {
                    match message {
                        tungstenite::Message::Pong(payload) => {
                            let _ = pongs.send(payload.to_vec());
                        }
                        tungstenite::Message::Text(_) | tungstenite::Message::Binary(_) => {
                            ws.send(message).await.unwrap();
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    address
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn talks_to_tungstenite() {
    let (pongs, mut received_pongs) = mpsc::unbounded_channel();
    let address = start_tungstenite(pongs).await;
    let mut client = WebSocketClient::builder(format!("ws://{address}/"))
        .subprotocols(["echo"])
        .connect()
        .await
        .unwrap();
    assert_eq!(client.protocol(), Some("echo"));

    client.send_text("hello").await.unwrap();
    // The server's ping is answered while the client waits for the echo.
    assert_eq!(receive(&mut client).await, Some(Message::from("hello")));
    assert_eq!(
        timeout(WAIT, received_pongs.recv()).await.unwrap().unwrap(),
        b"hi"
    );
    let large = (0..200_000).map(|index| index as u8).collect::<Vec<_>>();
    client.send_binary(&large).await.unwrap();
    assert_eq!(receive(&mut client).await, Some(Message::from(large)));
    client.close(CloseCode::NORMAL, "").await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn connects_over_tls() {
    let certificate = TestCertificate::new("websocket");
    let server = WebSocketServer::builder()
        .on_message(async |session, _message| {
            let text = format!("secure={}", session.is_secure());
            session.send_text(&text).await?;
            Ok(())
        })
        .configure(|options| options.listeners.push(certificate.listener()))
        .build()
        .unwrap();
    let address = server.start().unwrap()[0].tcp().unwrap();

    let mut client = WebSocketClient::builder(format!("wss://{address}/"))
        .tls(TlsConnector::with_root_certificates(certificate.roots()).server_name("localhost"))
        .connect()
        .await
        .unwrap();
    client.send_text("hi").await.unwrap();
    assert_eq!(
        receive(&mut client).await,
        Some(Message::from("secure=true"))
    );
    client.close(CloseCode::NORMAL, "").await.unwrap();
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn refused_handshakes_are_errors() {
    let (server, address) = start(
        WebSocketServer::builder()
            .on_handshake(async |_session| Err(Rejection::new(403, "go away"))),
    );
    let error = WebSocketClient::connect(format!("ws://{address}/"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::ConnectionRefused);
    assert!(error.to_string().contains("403"), "{error}");
    server.shutdown().await;
}

/// Runs `serve` for the first connection on a free port, after reading its handshake request
/// and passing it the request's `Sec-WebSocket-Key`.
async fn fake_server<F, Fut>(serve: F) -> SocketAddr
where
    F: FnOnce(TcpStream, String) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        while !request.ends_with(b"\r\n\r\n") {
            request.push(stream.read_u8().await.unwrap());
        }
        let request = String::from_utf8(request).unwrap();
        let key = request
            .lines()
            .find_map(|line| line.strip_prefix("Sec-WebSocket-Key: "))
            .unwrap()
            .to_owned();
        serve(stream, key).await;
    });
    address
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn wrong_accept_keys_are_rejected() {
    let address = fake_server(async |mut stream: TcpStream, _key| {
        stream
            .write_all(
                b"HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\
                  Connection: Upgrade\r\nSec-WebSocket-Accept: bm90IHRoZSByaWdodCBrZXk=\r\n\r\n",
            )
            .await
            .unwrap();
        let _ = stream.read(&mut [0; 16]).await;
    })
    .await;
    let error = WebSocketClient::connect(format!("ws://{address}/"))
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn masked_frames_from_the_server_break_the_protocol() {
    let (codes, mut received_codes) = mpsc::unbounded_channel();
    let address = fake_server(move |mut stream: TcpStream, key: String| async move {
        let response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
             Sec-WebSocket-Accept: {}\r\n\r\n",
            derive_accept_key(key.as_bytes())
        );
        stream.write_all(response.as_bytes()).await.unwrap();
        // A masked text frame holding "a"; servers must not mask.
        stream
            .write_all(&[0x81, 0x81, 1, 2, 3, 4, b'a' ^ 1])
            .await
            .unwrap();
        // The client answers with a close frame, masked as client frames are.
        let mut header = [0; 6];
        stream.read_exact(&mut header).await.unwrap();
        assert_eq!(header[0], 0x88);
        assert_ne!(header[1] & 0x80, 0, "client frames are masked");
        let mut payload = vec![0; usize::from(header[1] & 0x7F)];
        stream.read_exact(&mut payload).await.unwrap();
        for (byte, key) in payload.iter_mut().zip(header[2..].iter().cycle()) {
            *byte ^= key;
        }
        let _ = codes.send(u16::from_be_bytes([payload[0], payload[1]]));
    })
    .await;
    let mut client = WebSocketClient::connect(format!("ws://{address}/"))
        .await
        .unwrap();
    let error = timeout(WAIT, client.receive()).await.unwrap().unwrap_err();
    assert!(matches!(error, ReadError::Protocol(_)), "{error}");
    assert_eq!(
        timeout(WAIT, received_codes.recv()).await.unwrap(),
        Some(1002)
    );
    assert_eq!(receive(&mut client).await, None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn close_and_protocol_errors_close_the_transport_while_handles_live() {
    for protocol_error in [false, true] {
        let (ended, mut closed) = mpsc::unbounded_channel();
        let address = fake_server(move |mut stream: TcpStream, key: String| async move {
            let response = format!(
                "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\n\
                 Sec-WebSocket-Accept: {}\r\n\r\n",
                derive_accept_key(key.as_bytes())
            );
            stream.write_all(response.as_bytes()).await.unwrap();
            let frame: &[u8] = if protocol_error {
                &[0x81, 0x81, 1, 2, 3, 4, b'a' ^ 1]
            } else {
                &[0x88, 0x02, 0x03, 0xe8]
            };
            stream.write_all(frame).await.unwrap();
            let mut header = [0; 6];
            stream.read_exact(&mut header).await.unwrap();
            assert_eq!(header[0], 0x88);
            assert_ne!(header[1] & 0x80, 0);
            let mut payload = vec![0; usize::from(header[1] & 0x7f)];
            stream.read_exact(&mut payload).await.unwrap();
            // Keep the server's socket open: the client must finish closing its side itself.
            let read = stream.read(&mut [0; 1]).await.unwrap();
            ended.send(read).unwrap();
        })
        .await;
        let mut client = WebSocketClient::connect(format!("ws://{address}/"))
            .await
            .unwrap();
        let sender = client.sender();
        let received = timeout(WAIT, client.receive()).await.unwrap();
        if protocol_error {
            assert!(matches!(received, Err(ReadError::Protocol(_))));
        } else {
            assert!(matches!(received, Ok(None)));
        }
        assert_eq!(timeout(WAIT, closed.recv()).await.unwrap(), Some(0));
        assert!(sender.is_closed());
        assert_eq!(receive(&mut client).await, None);
    }
}

#[cfg(feature = "deflate")]
mod compression {
    use super::*;
    use supersocket::websocket::CompressionOptions;

    fn options(shared_windows: bool) -> CompressionOptions {
        CompressionOptions {
            threshold: 0,
            server_no_context_takeover: !shared_windows,
            client_no_context_takeover: !shared_windows,
            ..CompressionOptions::default()
        }
    }

    fn echo() -> WebSocketBuilder {
        WebSocketServer::builder().on_message(async |session, message| {
            session.send(&message).await?;
            Ok(())
        })
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn messages_are_compressed_both_ways_with_or_without_shared_windows() {
        let long_text = "lorem ipsum ".repeat(20_000);
        let pattern: Vec<u8> = (0..150_000u32).map(|i| (i % 97) as u8).collect();
        let messages = [
            Message::from("hello"),
            Message::from(long_text.as_str()),
            Message::from(pattern),
            Message::from(""),
            Message::from("hello"),
            Message::from(vec![0u8; 100_000]),
        ];
        for (server_shares, client_shares) in
            [(false, false), (true, true), (true, false), (false, true)]
        {
            let (server, address) = start(echo().compression(options(server_shares)));
            let mut client = WebSocketClient::builder(format!("ws://{address}/"))
                .compression(options(client_shares))
                .connect()
                .await
                .unwrap();
            for message in &messages {
                client.send(message).await.unwrap();
                assert_eq!(
                    receive(&mut client).await.as_ref(),
                    Some(message),
                    "server shares windows: {server_shares}, client: {client_shares}"
                );
            }
            client.close(CloseCode::NORMAL, "").await.unwrap();
            server.shutdown().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_client_without_compression_talks_to_a_compressing_server() {
        let (server, address) = start(echo().compression(options(false)));
        let mut client = WebSocketClient::connect(format!("ws://{address}/"))
            .await
            .unwrap();
        let text = "x".repeat(5000);
        client.send_text(&text).await.unwrap();
        assert_eq!(
            receive(&mut client).await,
            Some(Message::from(text.as_str()))
        );
        server.shutdown().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn servers_that_answer_with_an_invalid_extension_are_refused() {
        for (offered, answer) in [
            (true, "permessage-deflate"),
            (true, "permessage-deflate; client_max_window_bits=10"),
            (true, "x-custom"),
            (false, "permessage-deflate"),
        ] {
            let address = fake_server(move |mut stream: TcpStream, key: String| async move {
                let response = format!(
                    "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\n\
                     Connection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n\
                     Sec-WebSocket-Extensions: {answer}\r\n\r\n",
                    derive_accept_key(key.as_bytes())
                );
                stream.write_all(response.as_bytes()).await.unwrap();
                let _ = stream.read(&mut [0; 64]).await;
            })
            .await;
            let mut builder = WebSocketClient::builder(format!("ws://{address}/"));
            if offered {
                builder = builder.compression(CompressionOptions::default());
            }
            let error = builder.connect().await.unwrap_err();
            assert_eq!(
                error.kind(),
                io::ErrorKind::InvalidData,
                "offered: {offered}, answer: {answer}: {error}"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_client_can_send_in_fragments() {
    let (server, address) = start(WebSocketServer::builder().on_message(
        async |session, message| {
            session.send(&message).await?;
            Ok(())
        },
    ));
    let mut client = WebSocketClient::connect(format!("ws://{address}/"))
        .await
        .unwrap();
    let mut writer = client.send_fragmented(MessageKind::Text).await.unwrap();
    writer.write(b"one ").await.unwrap();
    writer.write(b"two ").await.unwrap();
    writer.finish(b"three").await.unwrap();
    assert_eq!(
        receive(&mut client).await,
        Some(Message::Text("one two three".into()))
    );
    // A writer dropped half way ends its message, and the connection goes on.
    let mut writer = client.send_fragmented(MessageKind::Binary).await.unwrap();
    writer.write(b"part").await.unwrap();
    drop(writer);
    assert_eq!(
        receive(&mut client).await,
        Some(Message::Binary(supersocket::bytes::Bytes::from_static(
            b"part"
        )))
    );
    client.send_text("done").await.unwrap();
    assert_eq!(
        receive(&mut client).await,
        Some(Message::Text("done".into()))
    );
    client.close(CloseCode::NORMAL, "").await.unwrap();
    server.shutdown().await;
}

mod post_upgrade_codec {
    use supersocket::{
        Error,
        bytes::{Bytes, BytesMut},
        websocket::{
            CompressionOptions, ExtensionError, RsvBits, WebSocketEvent, WebSocketExtension,
            WebSocketRole, WebSocketUpgrade,
        },
    };

    use super::*;

    struct XorRsv2(u8);

    impl WebSocketExtension for XorRsv2 {
        fn rsv(&self) -> RsvBits {
            RsvBits::RSV2
        }

        fn decode(
            &mut self,
            _kind: MessageKind,
            rsv: RsvBits,
            payload: &mut BytesMut,
            _max_size: usize,
        ) -> Result<(), ExtensionError> {
            if rsv == RsvBits::RSV2 {
                for byte in payload.iter_mut() {
                    *byte ^= self.0;
                }
            }
            Ok(())
        }

        fn encode(
            &mut self,
            _kind: MessageKind,
            payload: &mut BytesMut,
        ) -> Result<RsvBits, ExtensionError> {
            if payload.is_empty() {
                return Ok(RsvBits::NONE);
            }
            for byte in payload.iter_mut() {
                *byte ^= self.0;
            }
            Ok(RsvBits::RSV2)
        }
    }

    struct BadRsv1;

    impl WebSocketExtension for BadRsv1 {
        fn rsv(&self) -> RsvBits {
            RsvBits::RSV1
        }

        fn decode(
            &mut self,
            _kind: MessageKind,
            _rsv: RsvBits,
            _payload: &mut BytesMut,
            _max_size: usize,
        ) -> Result<(), ExtensionError> {
            Ok(())
        }

        fn encode(
            &mut self,
            _kind: MessageKind,
            _payload: &mut BytesMut,
        ) -> Result<RsvBits, ExtensionError> {
            Ok(RsvBits::RSV1)
        }
    }

    #[test]
    fn paired_codec_enforces_roles_masking_limits_buffered_tails_fragments_and_extensions() {
        // 1. Validation: zero max_message_size and RSV conflicts fail explicitly.
        assert!(matches!(
            WebSocketUpgrade::server().max_message_size(0).build_codec(),
            Err(Error::InvalidOptions(_))
        ));
        assert!(matches!(
            WebSocketUpgrade::server()
                .compression(CompressionOptions::default())
                .extension(BadRsv1)
                .build_codec(),
            Err(Error::InvalidOptions(_))
        ));

        // 2. Paired Client <-> Server codecs with compression + custom RSV2 extension + buffered tail.
        let mut client_writer = WebSocketUpgrade::client()
            .max_message_size(128)
            .compression(CompressionOptions {
                threshold: 0,
                ..CompressionOptions::default()
            })
            .extension(XorRsv2(0xAA))
            .build_codec()
            .unwrap();
        assert_eq!(client_writer.role(), WebSocketRole::Client);
        assert_eq!(client_writer.max_message_size(), 128);

        let mut initial_wire = BytesMut::new();
        client_writer
            .encode_text("first-in-tail", &mut initial_wire)
            .unwrap();
        // Verify client frames have the MASK bit (0x80) set in byte 1.
        assert_ne!(initial_wire[1] & 0x80, 0);

        let mut fragmented_wire = BytesMut::new();
        client_writer
            .encode_fragmented(
                &Message::from("fragmented-compressed-xor"),
                6,
                &mut fragmented_wire,
            )
            .unwrap();
        // Split fragmented_wire across the HTTP upgrade's buffered tail and later live bytes,
        // and inject a masked Ping right before the remaining fragments!
        let split_at = 11;
        initial_wire.extend_from_slice(&fragmented_wire[..split_at]);

        let (mut server_decoder, mut server_encoder) = WebSocketUpgrade::server()
            .max_message_size(128)
            .buffered(initial_wire.freeze())
            .compression(CompressionOptions {
                threshold: 0,
                ..CompressionOptions::default()
            })
            .extension(XorRsv2(0xAA))
            .build_codec()
            .unwrap()
            .split();

        let mut empty = BytesMut::new();
        assert_eq!(
            server_decoder.decode(&mut empty).unwrap(),
            Some(WebSocketEvent::Message(Message::from("first-in-tail")))
        );
        // Incomplete second message in buffered tail waits for the rest.
        assert_eq!(server_decoder.decode(&mut empty).unwrap(), None);

        let mut live = BytesMut::new();
        live.extend_from_slice(&fragmented_wire[split_at..]);
        client_writer.encode_ping(b"ping!", &mut live).unwrap();

        assert_eq!(
            server_decoder.decode(&mut live).unwrap(),
            Some(WebSocketEvent::Message(Message::from(
                "fragmented-compressed-xor"
            )))
        );
        assert_eq!(
            server_decoder.decode(&mut live).unwrap(),
            Some(WebSocketEvent::Ping(Bytes::from_static(b"ping!")))
        );

        // Server -> Client direction: server frames are UNMASKED.
        let mut server_wire = BytesMut::new();
        server_encoder
            .encode_pong(b"ping!", &mut server_wire)
            .unwrap();
        assert_eq!(server_wire[1] & 0x80, 0);
        server_encoder
            .encode_fragmented(
                &Message::from(&b"\x01\x02\x03\x04\x05\x06\x07"[..]),
                3,
                &mut server_wire,
            )
            .unwrap();
        server_encoder
            .encode_close(Some(CloseCode::NORMAL), "goodbye", &mut server_wire)
            .unwrap();
        // Encoding after close fails.
        assert!(
            server_encoder
                .encode_text("late", &mut server_wire)
                .is_err()
        );

        assert_eq!(
            client_writer.decode(&mut server_wire).unwrap(),
            Some(WebSocketEvent::Pong(Bytes::from_static(b"ping!")))
        );
        assert_eq!(
            client_writer.decode(&mut server_wire).unwrap(),
            Some(WebSocketEvent::Message(Message::from(
                &b"\x01\x02\x03\x04\x05\x06\x07"[..]
            )))
        );
        assert_eq!(
            client_writer.decode(&mut server_wire).unwrap(),
            Some(WebSocketEvent::Close(Some(CloseFrame {
                code: CloseCode::NORMAL,
                reason: "goodbye".into(),
            })))
        );

        // 3. Role masking violations:
        //    - Server rejects unmasked frame.
        //    - Client rejects masked frame.
        let mut raw_server = WebSocketUpgrade::server().build_codec().unwrap();
        let mut unmasked = BytesMut::from(&[0x81, 0x02, b'h', b'i'][..]);
        assert_eq!(
            raw_server.decode(&mut unmasked).unwrap_err().code(),
            CloseCode::PROTOCOL_ERROR
        );

        let mut raw_client = WebSocketUpgrade::client().build_codec().unwrap();
        let mut masked = BytesMut::new();
        let mut tmp_client = WebSocketUpgrade::client().build_codec().unwrap();
        tmp_client.encode_text("hi", &mut masked).unwrap();
        assert_eq!(
            raw_client.decode(&mut masked).unwrap_err().code(),
            CloseCode::PROTOCOL_ERROR
        );

        // 4. Size limit enforced on decompressed bomb (compressed bytes < 64, inflated > 64).
        let mut sender = WebSocketUpgrade::client()
            .compression(CompressionOptions {
                threshold: 0,
                ..CompressionOptions::default()
            })
            .build_codec()
            .unwrap();
        let mut receiver = WebSocketUpgrade::server()
            .max_message_size(64)
            .compression(CompressionOptions::default())
            .build_codec()
            .unwrap();
        let mut bomb = BytesMut::new();
        sender.encode_text(&"A".repeat(256), &mut bomb).unwrap();
        assert!(bomb.len() < 64);
        assert_eq!(
            receiver.decode(&mut bomb).unwrap_err().code(),
            CloseCode::MESSAGE_TOO_BIG
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn post_upgrade_client_stream_communicates_with_server_after_manual_http_upgrade() {
        let (server, address) = start(WebSocketServer::builder().on_message(
            async |session, message| {
                session.ping(b"srv-ping").await?;
                session.send(&message).await?;
                Ok(())
            },
        ));

        let mut tcp = TcpStream::connect(address).await.unwrap();
        let key = "dGhlIHNhbXBsZSBub25jZQ==";
        let req = format!(
            "GET / HTTP/1.1\r\nHost: {address}\r\nUpgrade: websocket\r\n\
             Connection: Upgrade\r\nSec-WebSocket-Key: {key}\r\nSec-WebSocket-Version: 13\r\n\r\n"
        );
        tcp.write_all(req.as_bytes()).await.unwrap();

        let mut buf = vec![0u8; 1024];
        let mut filled = 0;
        let head_end = loop {
            let n = tcp.read(&mut buf[filled..]).await.unwrap();
            filled += n;
            if let Some(pos) = buf[..filled].windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let head = std::str::from_utf8(&buf[..head_end]).unwrap();
        assert!(head.starts_with("HTTP/1.1 101 "), "{head}");
        assert!(head.contains(&derive_accept_key(key.as_bytes())), "{head}");

        let tail = Bytes::copy_from_slice(&buf[head_end..filled]);
        let mut stream = WebSocketUpgrade::client()
            .buffered(tail)
            .into_stream(tcp)
            .unwrap();

        stream
            .send_fragmented(&Message::from("post-upgrade-hello"), 5)
            .await
            .unwrap();
        // receive() automatically answers the server's Ping with Pong and returns the message!
        let reply = timeout(WAIT, stream.receive()).await.unwrap().unwrap();
        assert_eq!(reply, Some(Message::from("post-upgrade-hello")));

        stream.close(CloseCode::NORMAL, "bye").await.unwrap();
        assert_eq!(
            timeout(WAIT, stream.receive()).await.unwrap().unwrap(),
            None
        );
        assert_eq!(
            stream.close_frame().map(|f| f.code),
            Some(CloseCode::NORMAL)
        );

        server.shutdown().await;
    }
}
