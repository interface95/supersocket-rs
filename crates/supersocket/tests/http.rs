//! Tests of the HTTP filter, responses, keep-alive and Server-Sent Events.

mod common;

use std::time::Duration;

use common::{Client, start};
use supersocket::{
    ServerBuilder,
    http::{HttpFilter, HttpRequest, HttpResponse, HttpSessionExt, SseEvent, SseOptions},
    prelude::*,
};
use tokio::io::AsyncReadExt;

fn service() -> ServerBuilder<HttpRequest> {
    Server::builder(HttpFilter::default).on_package(async |session, request| {
        match (request.method(), request.path()) {
            ("GET", "/") => {
                session
                    .respond(&request, HttpResponse::ok().text("home"))
                    .await?;
            }
            ("GET", "/empty") => {
                session
                    .respond(&request, HttpResponse::new(204).body("ignored"))
                    .await?;
            }
            ("POST", "/echo") => {
                let response = HttpResponse::ok()
                    .content_type(request.content_type().unwrap_or("text/plain"))
                    .body(request.body().clone());
                session.respond(&request, response).await?;
            }
            ("GET", "/bye") => {
                session
                    .respond(&request, HttpResponse::ok().text("bye").keep_alive(false))
                    .await?;
            }
            ("GET", "/events") => {
                let since = request.last_event_id().map(str::to_owned);
                let events = session
                    .start_sse(
                        SseOptions::default()
                            .retry(Duration::from_secs(2))
                            .keep_alive(Duration::from_millis(50)),
                    )
                    .await?;
                tokio::spawn(async move {
                    let first = since.map_or(1, |id| id.parse::<u32>().unwrap() + 1);
                    for tick in first..first + 2 {
                        let event = SseEvent::new(format!("tick {tick}"))
                            .event("tick")
                            .id(tick.to_string());
                        events.send(&event).await.unwrap();
                    }
                    tokio::time::sleep(Duration::from_millis(120)).await;
                    events.data("done").await.unwrap();
                    events.close();
                });
            }
            _ => {
                session
                    .respond(&request, HttpResponse::new(404).text("not found"))
                    .await?;
            }
        }
        Ok(())
    })
}

/// Reads a response: the head as lines and the body of the announced length.
async fn read_response<R, W>(client: &mut Client<R, W>) -> (String, Vec<String>, String)
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    let status = client.line().await;
    let mut headers = Vec::new();
    let mut length = 0;
    loop {
        let line = client.line().await;
        if line.is_empty() {
            break;
        }
        if let Some(value) = line.strip_prefix("Content-Length: ") {
            length = value.parse().unwrap();
        }
        headers.push(line);
    }
    let body = String::from_utf8(client.bytes(length).await).unwrap();
    (status, headers, body)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn requests_are_answered_on_a_kept_alive_connection() {
    let (server, address) = start(service());
    let mut client = Client::connect(address).await;

    client.send(b"GET / HTTP/1.1\r\nHost: test\r\n\r\n").await;
    let (status, headers, body) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert!(headers.contains(&"Content-Type: text/plain; charset=utf-8".to_owned()));
    assert_eq!(body, "home");

    // The connection is still open: a pipelined pair of requests on it, one chunked.
    client
        .send(
            b"POST /echo HTTP/1.1\r\nContent-Type: application/json\r\nContent-Length: 7\r\n\r\n{\"a\":1}\
              POST /echo HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3\r\nabc\r\n0\r\n\r\n",
        )
        .await;
    let (status, headers, body) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert!(headers.contains(&"Content-Type: application/json".to_owned()));
    assert_eq!(body, "{\"a\":1}");
    let (_, _, body) = read_response(&mut client).await;
    assert_eq!(body, "abc");

    client.send(b"GET /missing HTTP/1.1\r\n\r\n").await;
    let (status, _, body) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 404 Not Found");
    assert_eq!(body, "not found");
    assert_eq!(server.info().session_count(), 1);

    // A response that does not keep the connection alive ends it.
    client.send(b"GET /bye HTTP/1.1\r\n\r\n").await;
    let (_, headers, body) = read_response(&mut client).await;
    assert!(headers.contains(&"Connection: close".to_owned()));
    assert_eq!(body, "bye");
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_content_ends_at_the_blank_line_before_the_next_response() {
    let (server, address) = start(service());
    let mut client = Client::connect(address).await;

    client
        .send(b"GET /empty HTTP/1.1\r\n\r\nGET / HTTP/1.1\r\n\r\n")
        .await;

    assert_eq!(client.line().await, "HTTP/1.1 204 No Content");
    assert_eq!(client.line().await, "");
    let (status, _, body) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(body, "home");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_request_decides_about_keep_alive_too() {
    let (server, address) = start(service());

    let mut client = Client::connect(address).await;
    client
        .send(b"GET / HTTP/1.1\r\nConnection: close\r\n\r\n")
        .await;
    let (_, headers, body) = read_response(&mut client).await;
    assert_eq!(body, "home");
    assert!(headers.contains(&"Connection: close".to_owned()));
    client.expect_closed().await;

    // HTTP/1.0 closes unless the client asks to keep the connection.
    let mut client = Client::connect(address).await;
    client.send(b"GET / HTTP/1.0\r\n\r\n").await;
    let (_, _, body) = read_response(&mut client).await;
    assert_eq!(body, "home");
    client.expect_closed().await;

    let mut client = Client::connect(address).await;
    client
        .send(b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\nGET / HTTP/1.0\r\n\r\n")
        .await;
    // An HTTP/1.0 client is told that the connection stays open.
    let (_, headers, body) = read_response(&mut client).await;
    assert_eq!(body, "home");
    assert!(
        headers.contains(&"Connection: keep-alive".to_owned()),
        "{headers:?}"
    );
    let (_, headers, body) = read_response(&mut client).await;
    assert_eq!(body, "home");
    assert!(
        headers.contains(&"Connection: close".to_owned()),
        "{headers:?}"
    );
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn server_sent_events_stream_until_the_session_closes() {
    let (server, address) = start(service());
    let mut client = Client::connect(address).await;
    client
        .send(b"GET /events HTTP/1.1\r\nAccept: text/event-stream\r\nLast-Event-ID: 4\r\n\r\n")
        .await;
    assert_eq!(client.line().await, "HTTP/1.1 200 OK");
    let mut headers = Vec::new();
    loop {
        let line = client.line().await;
        if line.is_empty() {
            break;
        }
        headers.push(line);
    }
    assert!(headers.contains(&"Content-Type: text/event-stream".to_owned()));
    assert!(headers.contains(&"Connection: close".to_owned()));
    assert!(
        !headers
            .iter()
            .any(|header| header.starts_with("Content-Length"))
    );

    // The rest of the stream, until the server closes it.
    let mut rest = Vec::new();
    tokio::time::timeout(common::WAIT, client.reader().read_to_end(&mut rest))
        .await
        .expect("the stream did not end")
        .unwrap();
    let text = String::from_utf8(rest).unwrap();
    assert!(text.starts_with("retry: 2000\n"), "{text}");
    assert!(
        text.contains("event: tick\nid: 5\ndata: tick 5\n\n"),
        "{text}"
    );
    assert!(
        text.contains("event: tick\nid: 6\ndata: tick 6\n\n"),
        "{text}"
    );
    assert!(text.contains(": keep-alive\n\n"), "{text}");
    assert!(text.ends_with("data: done\n\n"), "{text}");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn explicit_headers_follow_the_body_and_the_connection_lifecycle() {
    let (server, address) = start(Server::builder(HttpFilter::default).on_package(
        async |session, request| {
            let response = HttpResponse::ok()
                .header("Content-Length", "1")
                .header("Connection", "close")
                .header("coNNection", "keep-alive")
                .body("你好");
            session.respond(&request, response).await?;
            Ok(())
        },
    ));
    let mut client = Client::connect(address).await;

    client
        .send(b"GET / HTTP/1.1\r\n\r\nGET / HTTP/1.1\r\nConnection: close\r\n\r\n")
        .await;

    for connection in ["keep-alive", "close"] {
        let (status, headers, body) = read_response(&mut client).await;
        assert_eq!(status, "HTTP/1.1 200 OK");
        assert_eq!(
            headers,
            [
                "Content-Length: 6".to_owned(),
                format!("Connection: {connection}")
            ]
        );
        assert_eq!(body, "你好");
    }

    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn head_keeps_the_representation_length_without_sending_content() {
    let (server, address) = start(Server::builder(HttpFilter::default).on_package(
        async |session, request| {
            let response = if request.path() == "/metadata" {
                HttpResponse::ok().header("Content-Length", "42")
            } else {
                HttpResponse::ok().body("hello")
            };
            session.respond(&request, response).await?;
            Ok(())
        },
    ));
    let mut client = Client::connect(address).await;

    client
        .send(b"HEAD /metadata HTTP/1.1\r\n\r\nHEAD / HTTP/1.1\r\n\r\nGET / HTTP/1.1\r\n\r\n")
        .await;

    for length in [42, 5] {
        assert_eq!(client.line().await, "HTTP/1.1 200 OK");
        assert_eq!(client.line().await, format!("Content-Length: {length}"));
        assert_eq!(client.line().await, "");
    }

    let (status, _, body) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(body, "hello");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn zero_sse_interval_disables_heartbeats() {
    let (server, address) = start(Server::builder(HttpFilter::default).on_package(
        async |session, _| {
            session
                .start_sse(SseOptions {
                    keep_alive: Some(Duration::ZERO),
                    ..SseOptions::default()
                })
                .await?;
            Ok(())
        },
    ));
    let mut client = Client::connect(address).await;
    client.send(b"GET /events HTTP/1.1\r\n\r\n").await;
    let (status, _, _) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 200 OK");

    let result = tokio::time::timeout(Duration::from_millis(50), client.reader().read_u8()).await;

    assert!(result.is_err(), "unexpected SSE output: {result:?}");
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn malformed_requests_close_the_connection() {
    let (builder, mut reasons) = common::track_close_reasons(service());
    let (server, address) = start(builder);
    let mut client = Client::connect(address).await;
    client.send(b"NOT HTTP\r\n\r\n").await;
    assert_eq!(
        common::next_reason(&mut reasons).await,
        CloseReason::ProtocolError
    );
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test]
async fn sse_stops_pipelined_and_later_requests_but_observes_eof() {
    use tokio::io::{AsyncWriteExt, duplex};
    use tokio::sync::mpsc;
    use tokio::time::timeout;

    for pipelined in [true, false] {
        let (tx, mut requests) = mpsc::unbounded_channel();
        let server = Server::builder(HttpFilter::default)
            .on_package(move |session, request| {
                let tx = tx.clone();
                async move {
                    tx.send(request.path().to_owned()).unwrap();
                    if request.path() == "/events" {
                        let events = session.start_sse(SseOptions::default()).await?;
                        events.data("first").await?;
                    } else {
                        session
                            .respond(&request, HttpResponse::ok().text("second"))
                            .await?;
                    }
                    Ok(())
                }
            })
            .build()
            .unwrap();
        server.start().unwrap();
        let (mut peer, stream) = duplex(1024);
        server
            .serve_connection(stream, supersocket::ConnectionInfo::default())
            .unwrap();

        let head = b"GET /events HTTP/1.1\r\nHost: test\r\n\r\n";
        let next = b"GET /next HTTP/1.1\r\nHost: test\r\n\r\n";
        peer.write_all(head).await.unwrap();
        if pipelined {
            peer.write_all(next).await.unwrap();
        }
        assert_eq!(
            timeout(common::WAIT, requests.recv())
                .await
                .unwrap()
                .unwrap(),
            "/events"
        );
        if !pipelined {
            peer.write_all(next).await.unwrap();
        }
        peer.shutdown().await.unwrap();
        let mut wire = String::new();
        timeout(common::WAIT, peer.read_to_string(&mut wire))
            .await
            .unwrap()
            .unwrap();
        server.shutdown().await;

        assert!(requests.try_recv().is_err(), "{wire}");
        assert_eq!(wire.matches("HTTP/1.1").count(), 1);
        assert!(wire.ends_with("data: first\n\n"), "{wire}");
    }
}

#[tokio::test]
async fn sse_requires_a_completed_handshake_and_owns_the_response() {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (server, address) = start(
        Server::builder(HttpFilter::default)
            .require_handshake()
            .on_package(move |s, _| {
                let tx = tx.clone();
                async move {
                    let early = s
                        .start_sse(SseOptions::default())
                        .await
                        .err()
                        .map(|e| e.kind());
                    s.complete_handshake();
                    let events = s
                        .start_sse(SseOptions::default().header("content-TYPE", "text/plain"))
                        .await?;
                    let duplicate = s
                        .start_sse(SseOptions::default())
                        .await
                        .err()
                        .map(|e| e.kind());
                    let ordinary = s
                        .send_response(HttpResponse::ok())
                        .await
                        .err()
                        .map(|e| e.kind());
                    tx.send((early, duplicate, ordinary)).unwrap();
                    events.data("last").await?;
                    Ok(())
                }
            }),
    );
    let mut client = Client::connect(address).await;
    client.send("GET /events HTTP/1.1\r\n\r\n").await;
    let errors = tokio::time::timeout(common::WAIT, rx.recv())
        .await
        .unwrap()
        .unwrap();
    let (_, headers, _) = read_response(&mut client).await;
    assert!(
        headers
            .iter()
            .any(|h| h == "Content-Type: text/event-stream"),
        "{headers:?}"
    );
    assert_eq!(errors.0, Some(std::io::ErrorKind::NotConnected));
    assert_eq!(errors.1, Some(std::io::ErrorKind::BrokenPipe));
    assert_eq!(errors.2, Some(std::io::ErrorKind::BrokenPipe));
    assert_eq!(client.bytes(12).await, b"data: last\n\n");
    tokio::time::timeout(common::WAIT, server.shutdown())
        .await
        .unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streaming_response_writer_streams_across_tasks_blocks_pipelined_dispatch_and_ends_explicitly()
 {
    use std::sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::Notify;

    let dispatched = Arc::new(AtomicUsize::new(0));
    let gate = Arc::new(Notify::new());
    let post_end_err = Arc::new(tokio::sync::Mutex::new(None));

    let count = dispatched.clone();
    let step = gate.clone();
    let post_err = post_end_err.clone();
    let (server, address) = start(
        Server::builder(HttpFilter::default)
            .require_handshake()
            .on_package(move |session, request| {
                let count = count.clone();
                let step = step.clone();
                let post_err = post_err.clone();
                async move {
                    count.fetch_add(1, Ordering::SeqCst);
                    if request.path() == "/stream" {
                        assert_eq!(
                            session
                                .start_stream(HttpResponse::ok())
                                .await
                                .unwrap_err()
                                .kind(),
                            std::io::ErrorKind::NotConnected
                        );
                    }
                    session.complete_handshake();

                    let stream = session
                        .respond_stream(
                            &request,
                            HttpResponse::ok()
                                .content_type("application/x-ndjson")
                                .header("X-Stream", "live")
                                .body("{\"seq\":0}\n"),
                        )
                        .await?;

                    // Competing response / stream starts are rejected immediately.
                    assert_eq!(
                        session
                            .send_response(HttpResponse::ok())
                            .await
                            .unwrap_err()
                            .kind(),
                        std::io::ErrorKind::BrokenPipe
                    );
                    assert_eq!(
                        session
                            .start_stream(HttpResponse::ok())
                            .await
                            .unwrap_err()
                            .kind(),
                        std::io::ErrorKind::BrokenPipe
                    );

                    assert_eq!(stream.session().id(), session.id());
                    assert!(!stream.is_closed());
                    tokio::spawn(async move {
                        step.notified().await;
                        stream.write(b"{\"seq\":1}\n").await.unwrap();
                        stream
                            .write_with(|buf| {
                                buf.extend_from_slice(b"{\"seq\":2}\n");
                                Ok::<_, std::io::Error>(())
                            })
                            .await
                            .unwrap();
                        stream.try_write(b"done").unwrap();
                        let clone = stream.clone();
                        assert!(stream.end());
                        clone.close();
                        assert!(clone.is_closed());
                        assert!(!stream.end());
                        assert_eq!(
                            clone.try_write(b"late").unwrap_err().kind(),
                            std::io::ErrorKind::BrokenPipe
                        );
                        *post_err.lock().await =
                            clone.write(b"{\"seq\":3}\n").await.err().map(|e| e.kind());
                    });
                    Ok(())
                }
            }),
    );

    let mut client = Client::connect(address).await;
    // Pipeline a second request right behind /stream; it must never be dispatched.
    client
        .send(
            b"GET /stream HTTP/1.1\r\nHost: test\r\n\r\nGET /second HTTP/1.1\r\nHost: test\r\n\r\n",
        )
        .await;

    assert_eq!(client.line().await, "HTTP/1.1 200 OK");
    let mut headers = Vec::new();
    loop {
        let line = client.line().await;
        if line.is_empty() {
            break;
        }
        headers.push(line);
    }
    assert!(
        headers.contains(&"Content-Type: application/x-ndjson".to_owned()),
        "{headers:?}"
    );
    assert!(
        headers.contains(&"X-Stream: live".to_owned()),
        "{headers:?}"
    );
    assert!(
        headers.contains(&"Connection: close".to_owned()),
        "{headers:?}"
    );
    assert!(!headers.iter().any(|h| h.starts_with("Content-Length")));

    // Initial body arrived, and the session stayed open after on_package returned.
    assert_eq!(client.bytes(10).await, b"{\"seq\":0}\n");
    gate.notify_one();

    let mut rest = String::new();
    tokio::time::timeout(common::WAIT, client.reader().read_to_string(&mut rest))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(rest, "{\"seq\":1}\n{\"seq\":2}\ndone");
    assert_eq!(dispatched.load(Ordering::SeqCst), 1);
    assert_eq!(
        *post_end_err.lock().await,
        Some(std::io::ErrorKind::BrokenPipe)
    );

    // HEAD on respond_stream sends headers without body chunks and ends cleanly.
    let mut head_client = Client::connect(address).await;
    let gate_head = gate.clone();
    let head_task = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(30)).await;
        gate_head.notify_one();
    });
    head_client
        .send(b"HEAD /head-stream HTTP/1.1\r\nHost: test\r\n\r\n")
        .await;
    assert_eq!(head_client.line().await, "HTTP/1.1 200 OK");
    loop {
        if head_client.line().await.is_empty() {
            break;
        }
    }
    head_task.await.unwrap();
    head_client.expect_closed().await;

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn decoupled_sse_writer_supports_custom_initial_headers_and_prevents_order_and_split_start_races()
 {
    let (outcomes_tx, mut outcomes_rx) = tokio::sync::mpsc::unbounded_channel();
    let (server, address) = start(Server::builder(HttpFilter::default).on_package(
        move |session, request| {
            let outcomes_tx = outcomes_tx.clone();
            async move {
                if request.path() == "/abort-before-start" {
                    let aborted = session.sse_writer(SseOptions::default());
                    let pre_start_send = aborted.data("premature").await.err().map(|e| e.kind());
                    // Closing an unstarted writer disables it without closing the HTTP session.
                    aborted.close();
                    let start_after_close = aborted.start().await.err().map(|e| e.kind());
                    outcomes_tx
                        .send((pre_start_send, start_after_close))
                        .unwrap();
                    session
                        .respond(&request, HttpResponse::new(401).text("unauthorized"))
                        .await?;
                    return Ok(());
                }

                let writer = session.sse_writer(
                    SseOptions::default()
                        .retry(Duration::from_millis(750))
                        .header("X-Option", "from-options"),
                );
                let rival = session.sse_writer(SseOptions::default());
                let pre_send = writer.data("before-head").await.err().map(|e| e.kind());

                writer
                    .start_with(
                        HttpResponse::new(200)
                            .header("X-First", "1")
                            .header("Cache-Control", "no-store")
                            .header("X-Last", "2"),
                    )
                    .await?;

                let duplicate_same = writer.start().await.err().map(|e| e.kind());
                let duplicate_rival = rival.start().await.err().map(|e| e.kind());
                let rival_send = rival.data("rival").await.err().map(|e| e.kind());

                writer
                    .send(&SseEvent::new("ready").event("open").id("1"))
                    .await?;
                let clone = writer.clone();
                writer.close();
                let post_close_send = clone.data("after-close").await.err().map(|e| e.kind());

                outcomes_tx.send((pre_send, duplicate_same)).unwrap();
                outcomes_tx.send((duplicate_rival, rival_send)).unwrap();
                outcomes_tx.send((post_close_send, None)).unwrap();
                Ok(())
            }
        },
    ));

    let mut client = Client::connect(address).await;
    // 1. Aborted unstarted SSE writer leaves keep-alive connection intact for /events!
    client
        .send(b"GET /abort-before-start HTTP/1.1\r\n\r\nGET /events HTTP/1.1\r\n\r\n")
        .await;

    let (status, _, body) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 401 Unauthorized");
    assert_eq!(body, "unauthorized");
    assert_eq!(
        outcomes_rx.recv().await.unwrap(),
        (
            Some(std::io::ErrorKind::NotConnected),
            Some(std::io::ErrorKind::BrokenPipe)
        )
    );

    // 2. Second request on the same connection upgrades to decoupled SSE with custom header order.
    assert_eq!(client.line().await, "HTTP/1.1 200 OK");
    let mut headers = Vec::new();
    loop {
        let line = client.line().await;
        if line.is_empty() {
            break;
        }
        headers.push(line);
    }
    assert_eq!(
        headers,
        [
            "X-First: 1",
            "Cache-Control: no-store",
            "X-Last: 2",
            "X-Option: from-options",
            "Content-Type: text/event-stream",
            "Connection: close",
        ]
    );

    let mut sse_body = String::new();
    tokio::time::timeout(common::WAIT, client.reader().read_to_string(&mut sse_body))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(sse_body, "retry: 750\nevent: open\nid: 1\ndata: ready\n\n");

    assert_eq!(
        outcomes_rx.recv().await.unwrap(),
        (
            Some(std::io::ErrorKind::NotConnected),
            Some(std::io::ErrorKind::AlreadyExists)
        )
    );
    assert_eq!(
        outcomes_rx.recv().await.unwrap(),
        (
            Some(std::io::ErrorKind::BrokenPipe),
            Some(std::io::ErrorKind::NotConnected)
        )
    );
    assert_eq!(
        outcomes_rx.recv().await.unwrap(),
        (Some(std::io::ErrorKind::BrokenPipe), None)
    );

    server.shutdown().await;
}

#[tokio::test]
async fn existing_http_wrappers_need_only_the_original_three_methods() {
    use std::io;
    use supersocket::http::SseWriter;
    struct Wrapper(Session);

    impl HttpSessionExt for Wrapper {
        type State = ();

        async fn send_response(&self, response: HttpResponse) -> io::Result<()> {
            self.0.send_response(response).await
        }

        async fn respond(&self, request: &HttpRequest, response: HttpResponse) -> io::Result<()> {
            self.0.respond(request, response).await
        }

        async fn start_sse(&self, options: SseOptions) -> io::Result<SseWriter> {
            self.0.start_sse(options).await
        }
    }

    let builder = Server::builder(HttpFilter::default).on_package(async |session, req| {
        Wrapper(session)
            .respond(&req, HttpResponse::ok().text("original"))
            .await?;
        Ok(())
    });
    let (server, addr) = start(builder);
    let mut client = Client::connect(addr).await;
    client
        .send("GET / HTTP/1.1\r\nHost: t\r\nConnection: close\r\n\r\n")
        .await;
    let (_, _, body) = read_response(&mut client).await;
    assert_eq!(body, "original");
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test]
async fn custom_sse_head_preserves_the_event_media_type_and_validates_before_claiming() {
    use std::io::ErrorKind;
    let (server, addr) = start(
        Server::builder(HttpFilter::default).on_package(async |s, _| {
            for invalid in [HttpResponse::new(204), HttpResponse::ok().text("body")] {
                let err = s
                    .start_sse_with(invalid, SseOptions::default())
                    .await
                    .unwrap_err();
                assert_eq!(err.kind(), ErrorKind::InvalidInput);
            }
            let events = s
                .start_sse_with(
                    HttpResponse::ok().content_type("text/event-stream; charset=utf-8"),
                    SseOptions::default().header("X-Trace", "1"),
                )
                .await?;
            events.data("hello").await?;
            events.close();
            Ok(())
        }),
    );
    let mut client = Client::connect(addr).await;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await;
    assert_eq!(client.line().await, "HTTP/1.1 200 OK");
    let mut headers = Vec::new();
    loop {
        let line = client.line().await;
        if line.is_empty() {
            break;
        }
        headers.push(line);
    }
    assert!(headers.contains(&"X-Trace: 1".to_owned()));
    assert!(headers.contains(&"Content-Type: text/event-stream; charset=utf-8".to_owned()));
    assert_eq!(client.bytes(13).await, b"data: hello\n\n");
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn dropping_the_last_stream_writer_closes_the_stream_across_clones_errors_and_aborted_tasks()
{
    let (server, addr) = start(Server::builder(HttpFilter::default).on_package(
        async |session, request| {
            match request.path() {
                "/drop-clones" => {
                    let stream = session.start_stream(HttpResponse::ok().text("0\n")).await?;
                    let clone = stream.clone();
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        clone.write(b"1\n").await.unwrap();
                    });
                }
                "/handler-error" => {
                    let stream = session.start_stream(HttpResponse::ok()).await?;
                    stream.write(b"partial").await?;
                    return Err("boom".into());
                }
                "/aborted-task" => {
                    let stream = session.start_stream(HttpResponse::ok()).await?;
                    stream.write(b"head").await?;
                    let holder = tokio::spawn(async move {
                        let _keep = stream;
                        std::future::pending::<()>().await;
                    });
                    tokio::spawn(async move {
                        tokio::time::sleep(Duration::from_millis(20)).await;
                        holder.abort();
                    });
                }
                "/sse-explicit" => {
                    let events = session.start_sse(SseOptions::default()).await?;
                    assert_eq!(
                        session
                            .start_stream(HttpResponse::ok())
                            .await
                            .unwrap_err()
                            .kind(),
                        std::io::ErrorKind::BrokenPipe
                    );
                    events.data("open").await?;
                }
                _ => unreachable!(),
            }
            Ok(())
        },
    ));

    for (path, expected) in [
        ("/drop-clones", "0\n1\n"),
        ("/handler-error", "partial"),
        ("/aborted-task", "head"),
    ] {
        let mut client = Client::connect(addr).await;
        client
            .send(format!("GET {path} HTTP/1.1\r\nHost: t\r\n\r\n"))
            .await;
        assert_eq!(client.line().await, "HTTP/1.1 200 OK");
        while !client.line().await.is_empty() {}
        let mut body = String::new();
        tokio::time::timeout(
            Duration::from_millis(300),
            client.reader().read_to_string(&mut body),
        )
        .await
        .unwrap_or_else(|_| panic!("{path} stayed open after last writer dropped"))
        .unwrap();
        assert_eq!(body, expected);
    }

    let mut sse_client = Client::connect(addr).await;
    sse_client
        .send(b"GET /sse-explicit HTTP/1.1\r\nHost: t\r\n\r\n")
        .await;
    assert_eq!(sse_client.line().await, "HTTP/1.1 200 OK");
    while !sse_client.line().await.is_empty() {}
    assert_eq!(sse_client.bytes(12).await, b"data: open\n\n");
    let still_open =
        tokio::time::timeout(Duration::from_millis(60), sse_client.reader().read_u8()).await;
    assert!(
        still_open.is_err(),
        "SSE writer closed on drop instead of keeping explicit lifetime: {still_open:?}"
    );

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sse_writer_start_and_close_are_linearizable_and_leave_aborted_sessions_and_competitors_intact()
 {
    use std::io::ErrorKind;
    use tokio::io::{AsyncWriteExt, duplex};

    // 1. Closing while start() is pending on backpressure aborts only that writer and keeps dispatch usable.
    let (ready_tx, mut ready_rx) = tokio::sync::mpsc::unbounded_channel();
    let server = Server::builder(HttpFilter::default)
        .configure(|options| {
            options.send_buffer_limit = 16;
        })
        .on_package(move |session, request| {
            let ready_tx = ready_tx.clone();
            async move {
                if request.path() == "/pending" {
                    session
                        .respond(&request, HttpResponse::ok().text("0123456789abcdef"))
                        .await?;
                    let sse = session.sse_writer(SseOptions::default());
                    let mut starting = std::pin::pin!(sse.start());
                    assert!(futures_util::poll!(&mut starting).is_pending());
                    sse.close();
                    let err = tokio::time::timeout(Duration::from_millis(200), starting)
                        .await
                        .expect("pending start() hung after close()")
                        .unwrap_err();
                    assert_eq!(err.kind(), ErrorKind::BrokenPipe);
                    assert!(!sse.is_started());
                    assert!(sse.is_closed());
                    assert!(!session.dispatch_stopped());
                    assert!(!session.is_closed());
                    ready_tx.send(()).unwrap();
                } else {
                    session
                        .respond(&request, HttpResponse::ok().text("after-abort"))
                        .await?;
                }
                Ok(())
            }
        })
        .build()
        .unwrap();
    server.start().unwrap();
    let (peer, stream) = duplex(8);
    server
        .serve_connection(stream, supersocket::ConnectionInfo::default())
        .unwrap();
    let (peer_read, peer_write) = tokio::io::split(peer);
    let mut client = Client::new(peer_read, peer_write);
    client.send(b"GET /pending HTTP/1.1\r\n\r\n").await;
    tokio::time::timeout(Duration::from_millis(400), ready_rx.recv())
        .await
        .expect("handler did not complete pending abort")
        .unwrap();
    let (_, _, first_body) = read_response(&mut client).await;
    assert_eq!(first_body, "0123456789abcdef");
    client.send(b"GET /after HTTP/1.1\r\n\r\n").await;
    let (status, _, second_body) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 200 OK");
    assert_eq!(second_body, "after-abort");
    server.shutdown().await;

    // 2. Concurrent start() vs close() races linearize cleanly and never corrupt competitors.
    for round in 0..32usize {
        let (outcome_tx, mut outcome_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(HttpFilter::default)
            .on_package(move |session, request| {
                let outcome_tx = outcome_tx.clone();
                async move {
                    if request.path() == "/race" {
                        let writer = session.sse_writer(SseOptions::default());
                        let closer = writer.clone();
                        let close_task = tokio::spawn(async move {
                            if round % 2 == 0 {
                                tokio::task::yield_now().await;
                            }
                            closer.close();
                        });
                        if round % 3 == 0 {
                            tokio::task::yield_now().await;
                        }
                        let res = writer.start().await;
                        close_task.await.unwrap();
                        match res {
                            Ok(()) => {
                                assert!(writer.is_started());
                                assert!(writer.is_closed());
                                assert!(session.is_closed());
                                outcome_tx.send(true).unwrap();
                            }
                            Err(err) => {
                                assert_eq!(err.kind(), ErrorKind::BrokenPipe);
                                assert!(!writer.is_started());
                                assert!(writer.is_closed());
                                assert!(!session.dispatch_stopped());
                                assert!(!session.is_closed());
                                session
                                    .respond(&request, HttpResponse::ok().text("usable"))
                                    .await?;
                                outcome_tx.send(false).unwrap();
                            }
                        }
                    } else {
                        session
                            .respond(&request, HttpResponse::ok().text("second"))
                            .await?;
                    }
                    Ok(())
                }
            })
            .build()
            .unwrap();
        server.start().unwrap();
        let (mut peer, stream) = duplex(1024);
        server
            .serve_connection(stream, supersocket::ConnectionInfo::default())
            .unwrap();
        peer.write_all(b"GET /race HTTP/1.1\r\n\r\n").await.unwrap();
        let started = tokio::time::timeout(common::WAIT, outcome_rx.recv())
            .await
            .unwrap()
            .unwrap();
        let (peer_read, peer_write) = tokio::io::split(peer);
        let mut race_client = Client::new(peer_read, peer_write);
        if started {
            assert_eq!(race_client.line().await, "HTTP/1.1 200 OK");
            while !race_client.line().await.is_empty() {}
            race_client.expect_closed().await;
        } else {
            let (_, _, body) = read_response(&mut race_client).await;
            assert_eq!(body, "usable");
            race_client.send(b"GET /second HTTP/1.1\r\n\r\n").await;
            let (_, _, body2) = read_response(&mut race_client).await;
            assert_eq!(body2, "second");
        }
        server.shutdown().await;
    }

    // 3. Competitor start()/close() races never close an active stream's session.
    let (server, addr) = start(Server::builder(HttpFilter::default).on_package(
        async |session, _| {
            let active = session.start_sse(SseOptions::default()).await?;
            for _ in 0..32 {
                let rival = session.sse_writer(SseOptions::default());
                let rival_closer = rival.clone();
                let (res, closed) = tokio::join!(
                    rival.start(),
                    tokio::spawn(async move { rival_closer.close() })
                );
                closed.unwrap();
                assert_eq!(res.unwrap_err().kind(), ErrorKind::BrokenPipe);
                assert!(!rival.is_started());
                assert!(rival.is_closed());
                assert!(!active.is_closed());
            }
            active.data("survived").await?;
            active.close();
            Ok(())
        },
    ));
    let mut client = Client::connect(addr).await;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await;
    assert_eq!(client.line().await, "HTTP/1.1 200 OK");
    while !client.line().await.is_empty() {}
    assert_eq!(client.bytes(16).await, b"data: survived\n\n");
    client.expect_closed().await;
    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn streaming_and_custom_sse_responses_strip_conflicting_framing_headers() {
    let (server, addr) = start(Server::builder(HttpFilter::default).on_package(
        async |session, request| {
            let conflicting = HttpResponse::ok()
                .header("Transfer-Encoding", "chunked")
                .header("Content-Length", "123")
                .header("Connection", "keep-alive")
                .header("Content-Type", "text/plain");
            let sse_opts = SseOptions::default()
                .header("transfer-encoding", "gzip, chunked")
                .header("content-length", "0")
                .header("connection", "keep-alive")
                .header("content-type", "application/json");

            match request.path() {
                "/stream" => {
                    let s = session.start_stream(conflicting.body("hi")).await?;
                    s.end();
                }
                "/head-stream" => {
                    let s = session
                        .respond_stream(&request, conflicting.body("ignored"))
                        .await?;
                    s.write(b"ignored").await?;
                    s.end();
                }
                "/sse" => {
                    let s = session.start_sse(sse_opts).await?;
                    s.data("ok").await?;
                    s.close();
                }
                "/sse-with" => {
                    let s = session.start_sse_with(conflicting, sse_opts).await?;
                    s.data("ok").await?;
                    s.close();
                }
                _ => unreachable!(),
            }
            Ok(())
        },
    ));

    for (method, path, expected_body, expect_event_stream) in [
        ("GET", "/stream", "hi", false),
        ("HEAD", "/head-stream", "", false),
        ("GET", "/sse", "data: ok\n\n", true),
        ("GET", "/sse-with", "data: ok\n\n", true),
    ] {
        let mut client = Client::connect(addr).await;
        client
            .send(format!("{method} {path} HTTP/1.1\r\nHost: t\r\n\r\n"))
            .await;
        assert_eq!(client.line().await, "HTTP/1.1 200 OK");
        let mut headers = Vec::new();
        loop {
            let line = client.line().await;
            if line.is_empty() {
                break;
            }
            headers.push(line);
        }
        assert!(
            !headers
                .iter()
                .any(|h| h.to_ascii_lowercase().starts_with("transfer-encoding:")),
            "{path}: {headers:?}"
        );
        assert!(
            !headers
                .iter()
                .any(|h| h.to_ascii_lowercase().starts_with("content-length:")),
            "{path}: {headers:?}"
        );
        assert!(
            headers.contains(&"Connection: close".to_owned()),
            "{path}: {headers:?}"
        );
        if expect_event_stream {
            assert_eq!(
                headers
                    .iter()
                    .filter(|h| h.to_ascii_lowercase().starts_with("content-type:"))
                    .collect::<Vec<_>>(),
                vec![&"Content-Type: text/event-stream".to_owned()],
                "{path}: {headers:?}"
            );
        }
        let mut body = String::new();
        tokio::time::timeout(common::WAIT, client.reader().read_to_string(&mut body))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(body, expected_body);
    }

    server.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn closed_sessions_and_non_persistent_responses_block_further_writes_and_starts_while_eof_drains()
 {
    use std::io::ErrorKind;
    use tokio::io::{AsyncWriteExt, duplex};

    // 1. A fixed keep_alive(false) response blocks subsequent and concurrent responses/starts,
    //    including before complete_handshake().
    let (pre_tx, mut pre_rx) = tokio::sync::mpsc::unbounded_channel();
    let (pre_server, pre_addr) = start(
        Server::builder(HttpFilter::default)
            .require_handshake()
            .on_package(move |session, _| {
                let pre_tx = pre_tx.clone();
                async move {
                    session
                        .send_response(HttpResponse::new(401).text("denied").keep_alive(false))
                        .await?;
                    let second = session
                        .send_response(HttpResponse::ok().text("extra"))
                        .await
                        .err()
                        .map(|e| e.kind());
                    session.complete_handshake();
                    let stream = session
                        .start_stream(HttpResponse::ok())
                        .await
                        .err()
                        .map(|e| e.kind());
                    let sse = session
                        .start_sse(SseOptions::default())
                        .await
                        .err()
                        .map(|e| e.kind());
                    let sse_with = session
                        .start_sse_with(HttpResponse::ok(), SseOptions::default())
                        .await
                        .err()
                        .map(|e| e.kind());
                    pre_tx.send([second, stream, sse, sse_with]).unwrap();
                    Ok(())
                }
            }),
    );
    let mut client = Client::connect(pre_addr).await;
    client.send(b"GET / HTTP/1.1\r\n\r\n").await;
    let (status, _, body) = read_response(&mut client).await;
    assert_eq!(status, "HTTP/1.1 401 Unauthorized");
    assert_eq!(body, "denied");
    client.expect_closed().await;
    assert_eq!(
        pre_rx.recv().await.unwrap(),
        [Some(ErrorKind::BrokenPipe); 4]
    );
    pre_server.shutdown().await;

    // 2. Concurrent keep_alive(false) responses never both succeed.
    for _ in 0..24 {
        let (race_tx, mut race_rx) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(HttpFilter::default)
            .on_package(move |session, _| {
                let race_tx = race_tx.clone();
                async move {
                    let s1 = session.clone();
                    let s2 = session.clone();
                    let (r1, r2) = tokio::join!(
                        tokio::spawn(async move {
                            s1.send_response(HttpResponse::ok().text("one").keep_alive(false))
                                .await
                        }),
                        tokio::spawn(async move {
                            s2.send_response(HttpResponse::ok().text("two").keep_alive(false))
                                .await
                        })
                    );
                    race_tx.send((r1.unwrap(), r2.unwrap())).unwrap();
                    Ok(())
                }
            })
            .build()
            .unwrap();
        server.start().unwrap();
        let (mut peer, stream) = duplex(1024);
        server
            .serve_connection(stream, supersocket::ConnectionInfo::default())
            .unwrap();
        peer.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let (r1, r2) = race_rx.recv().await.unwrap();
        let errs: Vec<_> = [r1, r2].into_iter().filter_map(Result::err).collect();
        assert_eq!(errs.len(), 1);
        assert_eq!(errs[0].kind(), ErrorKind::BrokenPipe);
        let mut wire = String::new();
        peer.read_to_string(&mut wire).await.unwrap();
        assert_eq!(wire.matches("HTTP/1.1 200 OK").count(), 1, "{wire}");
        server.shutdown().await;
    }

    // 3. Explicit session.close() blocks pending and new writes/try_writes/starts across HTTP stream & SSE.
    let (closed_tx, mut closed_rx) = tokio::sync::mpsc::unbounded_channel();
    let stall_server = Server::builder(HttpFilter::default)
        .configure(|options| {
            options.send_buffer_limit = 16;
            options.close_timeout = Duration::from_millis(20);
        })
        .on_package(move |session, request| {
            let closed_tx = closed_tx.clone();
            async move {
                if request.path() == "/stream" {
                    let stream = session.start_stream(HttpResponse::ok()).await?;
                    let mut waiting = std::pin::pin!(stream.write(b"blocked"));
                    assert!(futures_util::poll!(&mut waiting).is_pending());
                    session.close(CloseReason::LocalClosed);
                    let results = [
                        tokio::time::timeout(Duration::from_millis(200), waiting)
                            .await
                            .expect("blocked stream write hung after session close")
                            .err()
                            .map(|e| e.kind()),
                        stream.try_write(b"late").err().map(|e| e.kind()),
                        stream.write(b"late").await.err().map(|e| e.kind()),
                        session
                            .send_response(HttpResponse::ok())
                            .await
                            .err()
                            .map(|e| e.kind()),
                        session
                            .start_stream(HttpResponse::ok())
                            .await
                            .err()
                            .map(|e| e.kind()),
                        session
                            .start_sse(SseOptions::default())
                            .await
                            .err()
                            .map(|e| e.kind()),
                    ];
                    closed_tx.send(results.to_vec()).unwrap();
                } else {
                    let sse = session.start_sse(SseOptions::default()).await?;
                    let unstarted = session.sse_writer(SseOptions::default());
                    let mut waiting = std::pin::pin!(sse.data("blocked"));
                    assert!(futures_util::poll!(&mut waiting).is_pending());
                    session.close(CloseReason::LocalClosed);
                    let results = [
                        tokio::time::timeout(Duration::from_millis(200), waiting)
                            .await
                            .expect("blocked sse write hung after session close")
                            .err()
                            .map(|e| e.kind()),
                        sse.send(&SseEvent::new("late"))
                            .await
                            .err()
                            .map(|e| e.kind()),
                        sse.data("late").await.err().map(|e| e.kind()),
                        sse.comment("late").await.err().map(|e| e.kind()),
                        sse.start().await.err().map(|e| e.kind()),
                        unstarted.start().await.err().map(|e| e.kind()),
                    ];
                    closed_tx.send(results.to_vec()).unwrap();
                }
                Ok(())
            }
        })
        .build()
        .unwrap();
    stall_server.start().unwrap();
    for path in ["/stream", "/sse"] {
        let (mut peer, server_read) = duplex(256);
        stall_server
            .serve_connection(
                tokio::io::join(server_read, common::Stall),
                supersocket::ConnectionInfo::default(),
            )
            .unwrap();
        peer.write_all(format!("GET {path} HTTP/1.1\r\n\r\n").as_bytes())
            .await
            .unwrap();
        let results = tokio::time::timeout(Duration::from_millis(500), closed_rx.recv())
            .await
            .unwrap_or_else(|_| panic!("{path} hung on closed session"))
            .unwrap();
        assert_eq!(results, vec![Some(ErrorKind::BrokenPipe); 6], "{path}");
    }
    stall_server.shutdown().await;

    // 4. Transport half-close (EOF) still flushes queued ordinary responses in full.
    let eof_server = Server::builder(HttpFilter::default)
        .configure(|options| {
            options.package_handling =
                supersocket::PackageHandling::Concurrent { max_in_flight: 1 };
        })
        .on_package(async |session, request| {
            tokio::time::sleep(Duration::from_millis(15)).await;
            session
                .respond(&request, HttpResponse::ok().text(request.path().to_owned()))
                .await?;
            Ok(())
        })
        .build()
        .unwrap();
    eof_server.start().unwrap();
    let (mut peer, stream) = duplex(1024);
    eof_server
        .serve_connection(stream, supersocket::ConnectionInfo::default())
        .unwrap();
    peer.write_all(b"GET /one HTTP/1.1\r\n\r\nGET /two HTTP/1.1\r\nConnection: close\r\n\r\n")
        .await
        .unwrap();
    peer.shutdown().await.unwrap();
    let (peer_read, peer_write) = tokio::io::split(peer);
    let mut eof_client = Client::new(peer_read, peer_write);
    let (_, _, b1) = read_response(&mut eof_client).await;
    let (_, _, b2) = read_response(&mut eof_client).await;
    assert_eq!((b1.as_str(), b2.as_str()), ("/one", "/two"));
    eof_client.expect_closed().await;
    eof_server.shutdown().await;
}
