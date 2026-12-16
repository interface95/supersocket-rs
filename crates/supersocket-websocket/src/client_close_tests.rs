use super::*;
use std::{
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll},
};
use supersocket_client::{Connection, Endpoint, Stream};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

struct InMemory(Mutex<Option<Connection>>);

impl Connector for InMemory {
    async fn connect(
        &self,
        _target: &Endpoint,
        _previous: Option<Connection>,
    ) -> io::Result<Connection> {
        Ok(self.0.lock().unwrap().take().unwrap())
    }
}

async fn client_on(stream: impl Stream) -> WebSocketClient {
    let client = EasyClient::builder(|| crate::filter::FrameFilter::new(Role::Client, 1024, None))
        .proxy(InMemory(Mutex::new(Some(Connection::new(stream)))))
        .configure(|options| options.close_timeout = Duration::from_millis(25))
        .connect(("localhost", 80))
        .await
        .unwrap();
    let sender = WebSocketSender {
        sender: client.sender(),
        compression: None,
        sending: Arc::new(Sending::default()),
    };
    WebSocketClient {
        client: Some(client),
        sender,
        protocol: None,
        close_frame: None,
        pending_pong: None,
        close_timeout: Duration::from_millis(25),
    }
}

#[tokio::test]
async fn masked_frames_keep_their_order_across_the_large_payload_boundary() {
    use tokio::io::AsyncReadExt;

    let (transport, mut peer) = tokio::io::duplex(128 * 1024);
    let client = client_on(transport).await;
    let frames = [
        (4096, &b"\x82\xfe\x10\x00"[..]),
        (4095, &b"\x82\xfe\x0f\xff"[..]),
        (65536, &b"\x82\xff\x00\x00\x00\x00\x00\x01\x00\x00"[..]),
    ];
    let total = frames.iter().map(|(len, head)| len + head.len() + 4).sum();
    let mut wire = vec![0; total];

    // The first large frame starts the batch. The second large frame must append to it.
    for (len, _) in frames {
        client.send_binary(&vec![b'x'; len]).await.unwrap();
    }

    tokio::time::timeout(Duration::from_secs(1), peer.read_exact(&mut wire))
        .await
        .unwrap()
        .unwrap();

    let mut remaining = wire.as_slice();
    for (len, head) in frames {
        let (header, rest) = remaining.split_at(head.len());
        assert_eq!(header, head);
        let (mask, rest) = rest.split_at(4);
        let (payload, rest) = rest.split_at(len);
        for (index, byte) in payload.iter().enumerate() {
            assert_eq!(*byte ^ mask[index % 4], b'x');
        }

        remaining = rest;
    }

    assert!(remaining.is_empty());
}

#[tokio::test]
async fn abandoning_a_fragment_when_full_closes_the_transport() {
    use tokio::io::AsyncReadExt;

    for capacity in [128 * 1024, 128] {
        let (transport, mut peer) = tokio::io::duplex(capacity);
        let mut client = client_on(transport).await;
        let sender = client.sender();
        let mut writer = sender.send_fragmented(MessageKind::Binary).await.unwrap();

        // On the single-threaded runtime, drop runs before the writer can drain the
        // first fragment. The empty final continuation cannot enter the full queue.
        writer.write(&vec![b'a'; 65536]).await.unwrap();
        drop(writer);

        assert!(sender.is_closed());
        assert_eq!(
            sender.send_text("late").await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        tokio::time::timeout(Duration::from_secs(1), sender.sender.closed())
            .await
            .expect("the writer must finish even when the peer stops reading");
        let mut wire = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), peer.read_to_end(&mut wire))
            .await
            .expect("the peer must see EOF while the client is still alive")
            .unwrap();
        assert_eq!(wire.len(), capacity.min(65536 + 14));
        assert_eq!(wire[0], OP_BINARY);
        assert!(client.receive().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn dropping_a_fragment_during_a_close_handshake_still_allows_the_reply() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (transport, mut peer) = tokio::io::duplex(128);
    let mut client = client_on(transport).await;
    let sender = client.sender();
    let mut writer = sender.send_fragmented(MessageKind::Binary).await.unwrap();
    writer.write(b"a").await.unwrap();

    sender.close(CloseCode::NORMAL, "").unwrap();
    drop(writer);

    // The queue was sealed by the close frame. Read both frames before replying.
    tokio::time::timeout(Duration::from_secs(1), peer.read_exact(&mut [0; 7 + 8]))
        .await
        .unwrap()
        .unwrap();
    peer.write_all(b"\x88\x02\x03\xe8").await.unwrap();
    assert!(client.receive().await.unwrap().is_none());
    assert_eq!(
        client.close_frame().map(|frame| frame.code),
        Some(CloseCode::NORMAL)
    );
}

#[tokio::test]
async fn transport_eof_prevents_starting_a_fragmented_message() {
    let (stream, peer) = tokio::io::duplex(64);
    let mut client = client_on(stream).await;
    let sender = client.sender();
    drop(peer);
    assert!(client.receive().await.unwrap().is_none());
    assert!(sender.is_closed());

    let error = sender.send_fragmented(MessageKind::Text).await.unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
}

#[tokio::test]
async fn eof_wakes_fragment_waiters_before_the_writer_finishes() {
    use std::{future::poll_fn, pin::pin};
    use tokio::io::AsyncWriteExt;

    let (stream, mut peer) = tokio::io::duplex(64);
    let mut client = client_on(stream).await;
    let sender = client.sender();
    let writer = sender.send_fragmented(MessageKind::Binary).await.unwrap();
    let mut waiting = pin!(sender.send_fragmented(MessageKind::Text));
    peer.shutdown().await.unwrap();
    let mut receive = pin!(client.receive());

    // On the single-threaded runtime the writer cannot run between these polls.
    poll_fn(|cx| {
        assert!(waiting.as_mut().poll(cx).is_pending());
        assert!(receive.as_mut().poll(cx).is_pending());
        assert!(sender.is_closed());
        let Poll::Ready(Err(error)) = waiting.as_mut().poll(cx) else {
            panic!("a sender is still waiting for the previous message");
        };

        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        Poll::Ready(())
    })
    .await;

    drop(writer);
    assert!(receive.await.unwrap().is_none());
}

#[tokio::test]
async fn closing_wakes_sends_waiting_for_a_fragment_writer() {
    use std::pin::pin;

    let (stream, _peer) = tokio::io::duplex(64);
    let client = client_on(stream).await;
    let sender = client.sender();
    let writer = sender.send_fragmented(MessageKind::Binary).await.unwrap();
    let mut data = pin!(sender.send_text("late"));
    let mut fragments = pin!(sender.send_fragmented(MessageKind::Text));
    tokio::select! {
        biased;
        result = &mut data => panic!("unexpected send: {result:?}"),
        result = &mut fragments => panic!("unexpected writer: {result:?}"),
        () = std::future::ready(()) => {}
    }

    sender.close(CloseCode::NORMAL, "").unwrap();

    tokio::time::timeout(Duration::from_secs(1), async {
        assert_eq!(
            fragments.await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(data.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    })
    .await
    .unwrap();
    drop(writer);
}

#[tokio::test]
async fn sends_waiting_for_a_fragment_recheck_close_before_starting_a_message() {
    use std::pin::pin;
    use tokio::io::AsyncReadExt;

    let (transport, mut peer) = tokio::io::duplex(128 * 1024);
    let client = client_on(transport).await;
    let sender = client.sender();
    let mut writer = sender.send_fragmented(MessageKind::Binary).await.unwrap();
    writer.write(&vec![b'a'; 65536]).await.unwrap();

    // Both sends pass their initial check and wait for the fragment writer.
    let mut data = pin!(sender.send_text("late"));
    let mut fragments = pin!(sender.send_fragmented(MessageKind::Text));
    tokio::select! {
        biased;
        result = &mut data => panic!("unexpected send: {result:?}"),
        result = &mut fragments => panic!("unexpected writer: {result:?}"),
        () = std::future::ready(()) => {}
    }

    // Pause close() after it claims the handshake but before it seals the queue.
    // Dropping the writer while full cannot queue a final continuation.
    assert!(sender.sending.start_close());
    drop(writer);
    tokio::time::timeout(
        Duration::from_secs(1),
        peer.read_exact(&mut vec![0; 65536 + 14]),
    )
    .await
    .unwrap()
    .unwrap();

    let sent = data.await.err().map(|error| error.kind());
    let started = fragments.await.err().map(|error| error.kind());
    assert_eq!([sent, started], [Some(io::ErrorKind::BrokenPipe); 2]);
    sender.send_close(Some(CloseCode::NORMAL), "").unwrap();
}

#[tokio::test]
async fn cancelling_receive_retries_a_blocked_pong_exactly_once() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (transport, mut peer) = tokio::io::duplex(128 * 1024);
    let mut client = client_on(transport).await;
    client.send_binary(&vec![b'a'; 65536]).await.unwrap();
    peer.write_all(b"\x89\x01p").await.unwrap();

    // Cancel while the Pong is waiting for room, then again after it has been
    // queued but before a message arrives. Neither cancellation may lose or replay it.
    for drain in [false, true] {
        if drain {
            tokio::time::timeout(
                Duration::from_secs(1),
                peer.read_exact(&mut vec![0; 65536 + 14]),
            )
            .await
            .unwrap()
            .unwrap();
        }

        tokio::select! {
            biased;
            result = client.receive() => panic!("unexpected receive: {result:?}"),
            () = std::future::ready(()) => {}
        }
    }

    peer.write_all(b"\x81\x01x").await.unwrap();
    assert_eq!(
        client.receive().await.unwrap(),
        Some(Message::Text("x".into()))
    );
    client.close_transport().await;

    let mut wire = Vec::new();
    peer.read_to_end(&mut wire).await.unwrap();
    assert_eq!(wire.len(), 7);
    assert_eq!(&wire[..2], &[0x8a, 0x81]);
    assert_eq!(wire[6] ^ wire[2], b'p');
}

#[tokio::test]
async fn closing_after_a_cancelled_receive_skips_the_pending_pong() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    let (transport, mut peer) = tokio::io::duplex(128 * 1024);
    let mut client = client_on(transport).await;
    let sender = client.sender();
    client.send_binary(&vec![b'a'; 65536]).await.unwrap();
    peer.write_all(b"\x89\x01p").await.unwrap();

    tokio::select! {
        biased;
        result = client.receive() => panic!("unexpected receive: {result:?}"),
        () = std::future::ready(()) => {}
    }

    assert_eq!(client.pending_pong.as_deref(), Some(&b"p"[..]));
    tokio::time::timeout(Duration::from_secs(1), async {
        peer.read_exact(&mut vec![0; 65536 + 14]).await.unwrap();
        sender.close(CloseCode::NORMAL, "").unwrap();

        // Only the masked Close may appear between the data frame and EOF.
        let mut close = [0; 8];
        peer.read_exact(&mut close).await.unwrap();
        assert_eq!(&close[..2], &[0x88, 0x82]);
        assert_eq!(&[close[6] ^ close[2], close[7] ^ close[3]], b"\x03\xe8");
        peer.write_all(b"\x88\x02\x03\xe8").await.unwrap();
        assert!(client.receive().await.unwrap().is_none());
        assert_eq!(peer.read(&mut [0]).await.unwrap(), 0);
    })
    .await
    .expect("the pending Pong delayed the close handshake");

    assert_eq!(client.close_frame().unwrap().code, CloseCode::NORMAL);
    assert!(client.pending_pong.is_none());
}

#[tokio::test]
async fn cancelling_receive_does_not_cancel_transport_closure() {
    use std::{future::poll_fn, pin::pin};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    for frame in [&b"\x88\x02\x03\xe8"[..], &b"\x81\x81\x01\x02\x03\x04`"[..]] {
        let (transport, mut peer) = tokio::io::duplex(128);
        let mut client = client_on(transport).await;
        peer.write_all(frame).await.unwrap();
        {
            // On this single-threaded runtime, receive handles the already buffered frame
            // and yields waiting for its writer. Cancel it before the writer can run.
            let mut receiving = pin!(client.receive());
            poll_fn(|cx| {
                assert!(receiving.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;
        }
        let mut response = Vec::new();
        tokio::time::timeout(Duration::from_secs(1), peer.read_to_end(&mut response))
            .await
            .expect("the transport still closes after receive is cancelled")
            .unwrap();
        assert_eq!(response[0], 0x88);
        assert!(client.receive().await.unwrap().is_none());
    }
}

#[tokio::test]
async fn terminal_receives_release_a_stalled_transport_after_the_close_timeout() {
    use std::{future::poll_fn, pin::pin};

    struct StalledWriter {
        input: Option<&'static [u8]>,
        dropped: Arc<AtomicBool>,
    }

    impl AsyncRead for StalledWriter {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let Some(input) = self.input else {
                return Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()));
            };
            let length = input.len().min(buf.remaining());
            buf.put_slice(&input[..length]);
            self.input = Some(&input[length..]);
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncWrite for StalledWriter {
        fn poll_write(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
            _: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Pending
        }
        fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
        fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Pending
        }
    }

    impl Drop for StalledWriter {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::Release);
        }
    }

    // Close, protocol violation, EOF and read errors must all release both stream halves.
    for input in [
        Some(&b"\x88\x02\x03\xe8"[..]),
        Some(&b"\x81\x81\x01\x02\x03\x04`"[..]),
        Some(&b""[..]),
        None,
    ] {
        for cancel_receive in [false, true] {
            let dropped = Arc::new(AtomicBool::new(false));
            let mut client = client_on(StalledWriter {
                input,
                dropped: dropped.clone(),
            })
            .await;
            let sender = client.sender();
            client.send_binary(&[42; 64]).await.unwrap();
            if cancel_receive {
                {
                    // Cancel after receive takes ownership of the connection and begins
                    // waiting for the writer, before that background task can run.
                    let mut receiving = pin!(client.receive());
                    poll_fn(|cx| {
                        assert!(receiving.as_mut().poll(cx).is_pending());
                        Poll::Ready(())
                    })
                    .await;
                }
                let result = tokio::time::timeout(
                    Duration::from_secs(1),
                    client.close(CloseCode::NORMAL, ""),
                )
                .await
                .expect("explicit close still waits for the stalled writer");
                assert_eq!(result.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
            } else {
                let result = tokio::time::timeout(Duration::from_secs(1), client.receive())
                    .await
                    .expect("the close timeout bounds the stalled writer");
                assert!(!matches!(result, Ok(Some(_))));
                assert!(client.receive().await.unwrap().is_none());
            }
            assert!(
                dropped.load(Ordering::Acquire),
                "retained handles must not retain the stream (cancelled receive: {cancel_receive})"
            );
            assert!(sender.is_closed());
        }
    }
}
