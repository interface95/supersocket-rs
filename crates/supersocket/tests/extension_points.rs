//! Extension points used from an external crate, including rollback and cancellation.
use std::{
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use supersocket::{
    BoxStream, ConnectionInfo, ConnectionParts, ListenAddr, Listener, ServerOptions, ServerStatus,
    prelude::*,
};
use tokio::{
    io::{AsyncWriteExt, duplex},
    sync::{Notify, mpsc},
    time::timeout,
};

const WAIT: Duration = Duration::from_secs(3);

#[tokio::test]
async fn reason_and_server_state_are_visible_during_registration_rollback() {
    struct Observe(mpsc::UnboundedSender<Session>);
    impl Middleware for Observe {
        async fn register_session(&self, s: &Session) -> bool {
            assert_eq!(s.close_reason(), None);
            true
        }
        async fn unregister_session(&self, s: &Session) {
            self.0.send(s.clone()).unwrap();
        }
    }
    struct Reject;
    impl Middleware for Reject {
        async fn register_session(&self, _: &Session) -> bool {
            false
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .middleware(Observe(tx))
        .middleware(Reject)
        .build()
        .unwrap();
    assert_eq!(server.info().status(), ServerStatus::Idle);
    server.start().unwrap();
    let (_peer, stream) = duplex(32);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    let s = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
    assert_eq!(s.close_reason(), Some(CloseReason::Rejected));
    s.close(CloseReason::LocalClosed);
    assert_eq!(s.close_reason(), Some(CloseReason::Rejected));
    assert_eq!(s.server().status(), ServerStatus::Running);
    server.stop_accepting();
    assert_eq!(s.server().status(), ServerStatus::Draining);
    server.shutdown().await;
    assert_eq!(s.server().status(), ServerStatus::Stopped);
}

#[tokio::test]
async fn error_metadata_belongs_to_the_specific_request() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let server = Server::builder(CommandLineFilter::default)
        .configure(|opts| {
            opts.package_handling_timeout = Duration::from_millis(75);
        })
        .on_error_with_context(
            |p| p.body.clone(),
            move |s, err, id| {
                let tx = tx.clone();
                async move {
                    tx.send((s.id(), id, err)).unwrap();
                    ErrorAction::Continue
                }
            },
        )
        .on_package(async |_, p| match p.body.as_str() {
            "timeout" => std::future::pending().await,
            "panic" => panic!("handler"),
            _ => Err(io::Error::other("same").into()),
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, stream) = duplex(512);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    peer.write_all(b"KEY first\r\nKEY second\r\nKEY panic\r\nKEY timeout\r\n")
        .await
        .unwrap();
    let mut results = Vec::new();
    for _ in 0..4 {
        results.push(timeout(WAIT, rx.recv()).await.unwrap().unwrap());
    }
    assert!(results.iter().all(|v| v.0 == results[0].0));
    assert_eq!(
        results.iter().map(|v| v.1.as_str()).collect::<Vec<_>>(),
        ["first", "second", "panic", "timeout"]
    );
    assert!(matches!(results[0].2, PackageError::Handler(_)));
    assert!(matches!(results[2].2, PackageError::Panicked(_)));
    assert!(matches!(results[3].2, PackageError::Timeout(_)));
    server.shutdown().await;
}

#[tokio::test]
async fn startup_is_awaitable_and_cancelled_shutdown_waiters_do_not_cancel_cleanup() {
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let calls = Arc::new(AtomicUsize::new(0));
    let shutdown_calls = calls.clone();
    let signal = entered.clone();
    let gate = release.clone();
    let server = Server::builder(LineFilter::default)
        .on_started(move |info| {
            let calls = calls.clone();
            async move {
                tokio::task::yield_now().await;
                assert_eq!(info.status(), ServerStatus::Running);
                calls.fetch_add(1, Ordering::SeqCst);
            }
        })
        .on_shutdown(move |info| {
            let signal = signal.clone();
            let gate = gate.clone();
            async move {
                assert_eq!(info.status(), ServerStatus::Stopping);
                signal.notify_one();
                gate.notified().await;
            }
        })
        .on_shutdown({
            let calls = shutdown_calls.clone();
            move |_| {
                let calls = calls.clone();
                async move {
                    calls.fetch_add(1, Ordering::SeqCst);
                }
            }
        })
        .build()
        .unwrap();
    timeout(WAIT, server.start_async()).await.unwrap().unwrap();
    assert_eq!(shutdown_calls.load(Ordering::SeqCst), 1);
    let copy = server.clone();
    let waiter = tokio::spawn(async move { copy.shutdown().await });
    timeout(WAIT, entered.notified()).await.unwrap();
    assert!(!waiter.is_finished());
    waiter.abort();
    let err = waiter.await.unwrap_err();
    assert!(err.is_cancelled());
    release.notify_one();
    timeout(WAIT, server.shutdown()).await.unwrap();
    server.shutdown().await;
    assert_eq!(shutdown_calls.load(Ordering::SeqCst), 2);
    assert_eq!(server.info().status(), ServerStatus::Stopped);
}

struct Single(Option<tokio::io::DuplexStream>);
impl Listener for Single {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other("memory".into())
    }
    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        Ok(self
            .0
            .take()
            .map(|s| (Box::new(s) as BoxStream, ConnectionInfo::default())))
    }
}
#[tokio::test]
async fn custom_factory_observes_final_options_and_applies_its_own_io_setup() {
    let (mut peer, stream) = duplex(256);
    let stream = Mutex::new(Some(stream));
    let (tx, mut rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .listener_factory_with(
            move |options: &ServerOptions| {
                assert_eq!(options.name, "renamed");
                Ok(Single(stream.lock().unwrap().take()))
            },
            |setup| {
                setup.connection_factory(|s: BoxStream, _: &ConnectionInfo| async move {
                    Ok(ConnectionParts::from_stream(s))
                })
            },
        )
        .configure(|options| options.name = "renamed".into())
        .connection_factory(|_: BoxStream, _: &ConnectionInfo| async {
            Err(io::Error::other("global"))
        })
        .on_package(move |_, line| {
            let tx = tx.clone();
            async move {
                tx.send(line.text).unwrap();
                Ok(())
            }
        })
        .build()
        .unwrap();
    assert_eq!(server.start().unwrap()[0].to_string(), "memory");
    peer.write_all(b"from local setup\r\n").await.unwrap();
    assert_eq!(
        timeout(WAIT, rx.recv()).await.unwrap().unwrap(),
        "from local setup"
    );
    server.shutdown().await;
}

#[tokio::test]
async fn contextual_errors_remain_paired_when_requests_complete_out_of_order() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let allow_first = Arc::new(Notify::new());
    let trigger = allow_first.clone();
    let server = Server::builder(CommandLineFilter::default)
        .configure(|opts| {
            opts.package_handling = supersocket::PackageHandling::Concurrent { max_in_flight: 3 }
        })
        .on_package(move |_, p| {
            let gate = allow_first.clone();
            async move {
                if p.body == "A" {
                    gate.notified().await;
                }
                Err(io::Error::other(p.body).into())
            }
        })
        .on_error_with_context(
            |p| p.body.clone(),
            move |_, err, id| {
                let tx = tx.clone();
                async move {
                    let PackageError::Handler(cause) = err else {
                        panic!("not a handler error")
                    };
                    tx.send((id, cause.to_string())).unwrap();
                    ErrorAction::Continue
                }
            },
        )
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, stream) = duplex(256);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    peer.write_all(b"SAME A\r\nSAME B\r\n").await.unwrap();
    assert_eq!(
        timeout(WAIT, rx.recv()).await.unwrap().unwrap(),
        ("B".into(), "B".into())
    );
    trigger.notify_one();
    assert_eq!(
        timeout(WAIT, rx.recv()).await.unwrap().unwrap(),
        ("A".into(), "A".into())
    );
    server.shutdown().await;
}

#[tokio::test]
async fn a_panicking_extractor_closes_the_affected_session_only() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .on_error_with_context(
            |p| assert_ne!(p.text, "panic"),
            |_, _, ()| async { ErrorAction::Continue },
        )
        .on_package(async |s, _| {
            s.close(CloseReason::LocalClosed);
            Ok(())
        })
        .on_closed(move |_, r| {
            tx.send(r).unwrap();
            async {}
        })
        .build()
        .unwrap();
    server.start().unwrap();
    for (line, reason) in [
        ("panic", CloseReason::InternalError),
        ("ok", CloseReason::LocalClosed),
    ] {
        let (mut peer, stream) = duplex(128);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        peer.write_all(format!("{line}\r\n").as_bytes())
            .await
            .unwrap();
        assert_eq!(timeout(WAIT, rx.recv()).await.unwrap().unwrap(), reason);
    }
    server.shutdown().await;
}

#[tokio::test]
async fn completed_startup_stays_successful_if_shutdown_wins_the_next_poll() {
    let done = Arc::new(Notify::new());
    let signal = done.clone();
    let server = Server::builder(LineFilter::default)
        .on_started(move |_| {
            let signal = signal.clone();
            async move { signal.notify_one() }
        })
        .build()
        .unwrap();
    let mut starting = std::pin::pin!(server.start_async());
    tokio::select! {
        biased;
        result = &mut starting => panic!("unexpected immediate startup {result:?}"),
        () = std::future::ready(()) => {}
    }
    timeout(WAIT, done.notified()).await.unwrap();
    server.shutdown().await;
    starting.await.unwrap();
}

#[tokio::test]
async fn stop_cancels_pending_startup_and_still_runs_cleanup_once() {
    let entered = Arc::new(Notify::new());
    let signal = entered.clone();
    let count = Arc::new(AtomicUsize::new(0));
    let observed = count.clone();
    let server = Server::builder(LineFilter::default)
        .on_started(move |_| {
            let signal = signal.clone();
            async move {
                signal.notify_one();
                std::future::pending::<()>().await;
            }
        })
        .on_shutdown(move |_| {
            count.fetch_add(1, Ordering::SeqCst);
            async {}
        })
        .on_shutdown(|_| async { panic!("isolated") })
        .build()
        .unwrap();
    let copy = server.clone();
    let starting = tokio::spawn(async move { copy.start_async().await });
    timeout(WAIT, entered.notified()).await.unwrap();
    timeout(WAIT, server.shutdown()).await.unwrap();
    assert!(matches!(
        starting.await.unwrap(),
        Err(supersocket::Error::NotRunning)
    ));
    assert_eq!(observed.load(Ordering::SeqCst), 1);
    assert_eq!(server.info().status(), ServerStatus::Stopped);
}

#[tokio::test]
async fn failed_factory_retries_with_the_same_options_and_hooks_only_on_success() {
    let count = Arc::new(AtomicUsize::new(0));
    let calls = count.clone();
    let attempts = AtomicUsize::new(0);
    let server = Server::builder(LineFilter::default)
        .listener_factory_with(
            move |options| {
                assert_eq!(options.name, "retry");
                if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                    return Err(io::ErrorKind::AddrInUse.into());
                }
                Ok(Single(None))
            },
            |setup| setup,
        )
        .on_started(move |_| {
            calls.fetch_add(1, Ordering::SeqCst);
            async {}
        })
        .configure(|o| o.name = "retry".into())
        .build()
        .unwrap();
    assert!(server.start_async().await.is_err());
    assert_eq!(server.info().status(), ServerStatus::Idle);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    server.start_async().await.unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
    server.shutdown().await;
}

#[tokio::test]
async fn a_rejected_datagram_does_not_refresh_the_idle_clock() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .on_connected(move |s| {
            tx.send(s).unwrap();
            async {}
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (_peer, stream) = duplex(128);
    server
        .serve_connection(stream, ConnectionInfo::default().with_datagram_limit(2))
        .unwrap();
    let session = timeout(WAIT, rx.recv()).await.unwrap().unwrap();
    let before = session.last_sent_time();
    tokio::time::sleep(Duration::from_millis(10)).await;
    let error = session
        .try_send_with::<io::Error>(|b| {
            b.extend_from_slice(b"abc");
            Ok(())
        })
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    assert_eq!(session.last_sent_time(), before);
    session
        .send_with::<io::Error>(|b| {
            b.extend_from_slice(b"xy");
            Ok(())
        })
        .await
        .unwrap();
    assert!(session.last_sent_time() > before);
    server.shutdown().await;
}

#[tokio::test]
async fn projection_time_counts_toward_the_handler_deadline() {
    let (tx, mut rx) = mpsc::unbounded_channel();
    let server = Server::builder(LineFilter::default)
        .configure(|opts| opts.package_handling_timeout = Duration::from_millis(20))
        .on_error_with_context(
            |p| {
                // Time spent extracting a correlation ID before the handler first suspends.
                std::thread::sleep(Duration::from_millis(35));
                p.text.clone()
            },
            move |_, err, id| {
                tx.send((id, matches!(err, PackageError::Timeout(_))))
                    .unwrap();
                async { ErrorAction::Continue }
            },
        )
        .on_package(async |_, _| {
            tokio::task::yield_now().await;
            Err(io::Error::other("should time out at the first suspension").into())
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, stream) = duplex(128);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    peer.write_all(b"one\r\n").await.unwrap();
    assert_eq!(
        timeout(WAIT, rx.recv()).await.unwrap().unwrap(),
        ("one".into(), true)
    );
    server.shutdown().await;
}

#[test]
fn staged_decoding_rejects_a_whole_package_that_consumed_no_input() {
    use supersocket::{
        PackagePartsFilter, PackagePartsOptions, PackagePartsProtocol, PartContext, PartStep,
        bytes::{Buf, BytesMut},
    };

    #[derive(Default)]
    struct Parser {
        consume: bool,
    }

    impl PackagePartsProtocol for Parser {
        type Stage = ();
        type Partial = ();
        type Package = ();

        fn start(&mut self) -> ((), ()) {
            ((), ())
        }

        fn process(
            &mut self,
            _: &mut (),
            _: &mut (),
            buf: &mut BytesMut,
            context: &PartContext,
        ) -> Result<PartStep<()>, ProtocolError> {
            if !self.consume {
                return Ok(PartStep::Complete);
            }
            if context.consumed() == 0 {
                assert_eq!(context.max_package_length(), Some(1));
                buf.advance(1);
                return Ok(PartStep::Next(()));
            }
            assert_eq!(context.remaining_budget(), Some(0));
            Ok(PartStep::Complete)
        }

        fn finish(&mut self, _: ()) -> Result<(), ProtocolError> {
            Ok(())
        }
    }

    let options = PackagePartsOptions::default()
        .max_package_length(1)
        .max_transitions(1);
    let mut filter = PackagePartsFilter::with_options(Parser::default(), options);
    let mut input = BytesMut::from(&b"body"[..]);
    assert!(filter.filter(&mut input).is_err());
    assert_eq!(&input[..], b"body");

    // A final step that consumes nothing is valid after a consuming step.
    filter.protocol_mut().consume = true;
    assert_eq!(filter.filter(&mut input).unwrap(), Some(()));
    assert_eq!(&input[..], b"ody");
    assert_eq!(filter.options().max_transitions, 1);
}

#[cfg(feature = "websocket")]
mod upgraded_transport {
    use super::*;
    use supersocket::{
        bytes::BytesMut,
        websocket::{
            CloseCode, Message, WebSocketCodec, WebSocketEvent, WebSocketRole, WebSocketUpgrade,
        },
    };

    #[tokio::test]
    async fn peer_close_ends_dispatch_without_eating_the_buffered_tail() {
        let mut codec = WebSocketCodec::builder(WebSocketRole::Server)
            .build_codec()
            .unwrap();
        let mut frames = BytesMut::new();
        codec
            .encode_close(Some(CloseCode::NORMAL), "done", &mut frames)
            .unwrap();
        let tail = b"\x81\x01x";
        frames.extend_from_slice(tail);
        let (stream, _peer) = duplex(64);
        let mut client = WebSocketUpgrade::client()
            .buffered(frames.freeze())
            .into_stream(stream)
            .unwrap();
        assert!(
            timeout(WAIT, client.receive())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        assert_eq!(client.close_frame().unwrap().code, CloseCode::NORMAL);
        assert!(
            timeout(WAIT, client.next_event())
                .await
                .unwrap()
                .unwrap()
                .is_none()
        );
        let (_, remaining) = client.into_parts();
        assert_eq!(&remaining[..], tail);
    }

    #[tokio::test]
    async fn post_upgrade_stream_handles_control_frames_and_both_data_kinds() {
        let (a, b) = duplex(2048);
        let mut server = WebSocketUpgrade::server()
            .protocol("events")
            .into_stream(a)
            .unwrap();
        let mut client = WebSocketUpgrade::client()
            .protocol("events")
            .into_stream(b)
            .unwrap();
        assert_eq!(server.role(), WebSocketRole::Server);
        assert_eq!(client.protocol(), Some("events"));
        timeout(WAIT,async {
            client.ping(b"alive").await.unwrap();
            client.send_binary(b"\x01\x02").await.unwrap();
            assert_eq!(server.receive().await.unwrap(),Some(Message::from(&b"\x01\x02"[..])));
            assert!(matches!(client.next_event().await.unwrap(),Some(WebSocketEvent::Pong(v)) if v == b"alive"[..]));
            let msg = Message::from("ç∆");
            server.send_fragmented(&msg, 1).await.unwrap();
            assert_eq!(client.receive().await.unwrap(),Some(msg));
            server.send(&Message::from("bye")).await.unwrap();
            assert_eq!(client.receive().await.unwrap(),Some(Message::from("bye")));
            client.close(CloseCode::NORMAL, "done").await.unwrap();
            assert!(server.receive().await.unwrap().is_none());
            assert!(client.receive().await.unwrap().is_none());
            assert_eq!(server.send_text("late").await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        }).await.unwrap();
    }
}

#[tokio::test]
async fn contextual_filters_finish_in_reverse_order_and_preserve_a_command_panic() {
    struct Fails;
    impl AsyncCommand<CommandPackage> for Fails {
        fn key(&self) -> String {
            "FAIL".into()
        }
        async fn execute(&self, _: &Session, _: CommandPackage) -> HandlerResult {
            panic!("failed in command")
        }
    }
    let (tx, mut rx) = mpsc::unbounded_channel();
    let events = tx.clone();
    let server = Server::builder(CommandLineFilter::default)
        .commands(move |cmd| {
            let outer = events.clone();
            cmd.filter_with(
                |_, p| Some(p.body.clone()),
                move |_, id, res| {
                    outer.send(("global", id, res.is_err())).unwrap();
                },
            );
            cmd.add(Fails.with_projected_filter(
                |_, p| Some(p.body.clone()),
                move |_, id, res| {
                    events.send(("local", id, res.is_err())).unwrap();
                },
            ));
        })
        .on_error(move |_, err| {
            tx.send((
                "error",
                String::new(),
                matches!(err,PackageError::Panicked(ref msg) if msg == "failed in command"),
            ))
            .unwrap();
            async { ErrorAction::Continue }
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (mut peer, stream) = duplex(128);
    server
        .serve_connection(stream, ConnectionInfo::default())
        .unwrap();
    peer.write_all(b"FAIL r1\r\nFAIL r2\r\n").await.unwrap();
    for id in ["r1", "r2"] {
        for (hook, req) in [("local", id), ("global", id), ("error", "")] {
            assert_eq!(
                timeout(WAIT, rx.recv()).await.unwrap().unwrap(),
                (hook, req.into(), true)
            );
        }
    }
    server.shutdown().await;
}

#[cfg(feature = "websocket")]
#[tokio::test]
async fn upgraded_connection_can_greet_a_silent_peer_and_keeps_its_transport_key() {
    use supersocket::websocket::{Message, WebSocketServer, WebSocketUpgrade};
    let server = WebSocketServer::builder()
        .session_with(|info| info.transport_key::<u64>().copied())
        .on_connected(async |s| {
            let greeting = format!("key={:?}", *s);
            s.send_text(&greeting).await.unwrap();
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (server_side, peer) = duplex(256);
    server
        .serve_upgraded(
            server_side,
            ConnectionInfo::default().with_transport_key(42u64),
            WebSocketUpgrade::server(),
        )
        .unwrap();
    let mut client = WebSocketUpgrade::client().into_stream(peer).unwrap();

    let greeting = timeout(WAIT, client.receive()).await.unwrap().unwrap();
    assert_eq!(greeting, Some(Message::from("key=Some(42)")));
    drop(client);
    server.shutdown().await;
}

#[tokio::test]
async fn decoded_handshake_is_rejected_if_the_server_does_not_use_one() {
    let server = Server::builder(LineFilter::default).build().unwrap();
    server.start().unwrap();
    let (stream, _peer) = duplex(64);
    let outcome = server.serve_connection_with_handshake(
        stream,
        ConnectionInfo::default(),
        TextPackage {
            text: String::from("HELLO"),
        },
        LineFilter::default(),
        supersocket::bytes::BytesMut::new(),
    );
    assert!(matches!(
        outcome,
        Err(supersocket::Error::InvalidOptions(_))
    ));
    server.shutdown().await;
}
