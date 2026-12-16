use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

type StoppingFuture =
    Pin<Box<dyn Future<Output = Result<Option<quinn::VarInt>, quinn::StoppedError>> + Send>>;

/// Adapts a bidirectional QUIC stream (`SendStream` + `RecvStream`) into a single Tokio byte
/// stream whose [`AsyncWrite::poll_shutdown`] waits for the peer to acknowledge `FIN`.
pub(crate) struct QuicStream {
    send: quinn::SendStream,
    recv: quinn::RecvStream,
    wrote_data: bool,
    write_incomplete: bool,
    shutdown_complete: bool,
    stopping: Option<StoppingFuture>,
}

impl QuicStream {
    pub(crate) fn new(send: quinn::SendStream, recv: quinn::RecvStream) -> Self {
        Self {
            send,
            recv,
            wrote_data: false,
            write_incomplete: false,
            shutdown_complete: false,
            stopping: None,
        }
    }
}

impl Drop for QuicStream {
    fn drop(&mut self) {
        // Abandon buffered bytes with RESET_STREAM if the stream is dropped without completing
        // a graceful shutdown (for example on send/close timeout, accept rejection, or listener
        // backlog drop), rather than letting quinn's SendStream::drop emit a truncated clean FIN
        // and hold connection-level send window.
        if !self.shutdown_complete {
            let _ = self.send.reset(0u32.into());
        }
    }
}

impl AsyncRead for QuicStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.recv).poll_read(cx, buf)
    }
}

impl AsyncWrite for QuicStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let poll = AsyncWrite::poll_write(Pin::new(&mut self.send), cx, buf);
        match &poll {
            Poll::Ready(Ok(written)) => {
                if *written > 0 {
                    self.wrote_data = true;
                }
                self.write_incomplete = false;
            }
            Poll::Ready(Err(_)) => {
                self.write_incomplete = true;
            }
            Poll::Pending if !buf.is_empty() => {
                self.write_incomplete = true;
            }
            Poll::Pending => {}
        }

        poll
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        AsyncWrite::poll_flush(Pin::new(&mut self.send), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = &mut *self;
        if this.shutdown_complete {
            return Poll::Ready(Ok(()));
        }

        if this.write_incomplete {
            let _ = this.send.reset(0u32.into());
            this.shutdown_complete = true;
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionAborted,
                "QUIC stream shut down after an incomplete write",
            )));
        }

        if this.stopping.is_none() {
            let _ = this.send.finish();
            this.stopping = Some(Box::pin(this.send.stopped()));
        }

        let outcome = match this
            .stopping
            .as_mut()
            .expect("stopping future initialized above")
            .as_mut()
            .poll(cx)
        {
            Poll::Pending => return Poll::Pending,
            Poll::Ready(outcome) => {
                this.stopping = None;
                this.shutdown_complete = true;
                outcome
            }
        };

        match outcome {
            Ok(None) => Poll::Ready(Ok(())),
            Ok(Some(code)) if !this.wrote_data && code == 0u32.into() => Poll::Ready(Ok(())),
            Ok(Some(code)) if code == 0u32.into() => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::NotConnected,
                quinn::WriteError::Stopped(code),
            ))),
            Ok(Some(code)) => Poll::Ready(Err(quinn::WriteError::Stopped(code).into())),
            Err(quinn::StoppedError::ConnectionLost(
                quinn::ConnectionError::ApplicationClosed(ref close),
            )) if !this.wrote_data && close.error_code == 0u32.into() => Poll::Ready(Ok(())),
            Err(quinn::StoppedError::ConnectionLost(
                quinn::ConnectionError::ApplicationClosed(close),
            )) if close.error_code != 0u32.into() => Poll::Ready(Err(io::Error::new(
                io::ErrorKind::ConnectionReset,
                quinn::StoppedError::ConnectionLost(quinn::ConnectionError::ApplicationClosed(
                    close,
                )),
            ))),
            Err(error) => Poll::Ready(Err(error.into())),
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{io::ErrorKind, net::SocketAddr, time::Duration};

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;
    use crate::{QuicServerConfig, config::test_support::TestIdentity};

    fn endpoints(id: &TestIdentity) -> (quinn::Endpoint, SocketAddr, quinn::Endpoint) {
        let server_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .build_quinn()
            .unwrap();
        let server = quinn::Endpoint::server(server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = server.local_addr().unwrap();

        let mut client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(id.quinn_client_config(&[]));
        (server, addr, client)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_waits_for_peer_ack_before_connection_drops() {
        let id = TestIdentity::generate();
        let (server, addr, client) = endpoints(&id);
        let payload = vec![0x5a; 64 * 1024];
        let expected = payload.clone();

        let reader = tokio::spawn(async move {
            let incoming = server.accept().await.unwrap();
            let connection = incoming.await.unwrap();
            let (_send, mut recv) = connection.accept_bi().await.unwrap();
            tokio::time::sleep(Duration::from_millis(20)).await;
            recv.read_to_end(128 * 1024).await.unwrap()
        });

        let connection = client.connect(addr, "localhost").unwrap().await.unwrap();
        let (send, recv) = connection.open_bi().await.unwrap();
        let mut stream = QuicStream::new(send, recv);

        // Drop all external handles so only `QuicStream` keeps the QUIC connection alive.
        drop(connection);
        drop(client);

        stream.write_all(&payload).await.unwrap();
        stream.shutdown().await.unwrap();
        drop(stream);

        let received = reader.await.unwrap();
        assert_eq!(received, expected);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn receive_only_stream_shuts_down_cleanly_after_peer_closes() {
        let id = TestIdentity::generate();
        let (server, addr, client) = endpoints(&id);

        let client_task = tokio::spawn(async move {
            let connection = client.connect(addr, "localhost").unwrap().await.unwrap();
            let (send, recv) = connection.open_bi().await.unwrap();
            let mut stream = QuicStream::new(send, recv);
            drop(connection);
            drop(client);

            stream.write_all(b"one-way").await.unwrap();
            stream.shutdown().await.unwrap();
        });

        let server_conn = server.accept().await.unwrap().await.unwrap();
        let (send, recv) = server_conn.accept_bi().await.unwrap();
        let mut server_stream = QuicStream::new(send, recv);

        let mut received = Vec::new();
        server_stream.read_to_end(&mut received).await.unwrap();
        assert_eq!(received, b"one-way");

        client_task.await.unwrap();
        let _ = server_conn.closed().await;

        server_stream.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_surfaces_peer_stop_sending_error() {
        let id = TestIdentity::generate();
        let (server, addr, client) = endpoints(&id);

        let client_task = tokio::spawn(async move {
            let client_conn = client.connect(addr, "localhost").unwrap().await.unwrap();
            let (mut client_send, mut client_recv) = client_conn.open_bi().await.unwrap();
            client_send.write_all(b"!").await.unwrap();
            client_recv.stop(42u32.into()).unwrap();
            client_conn
        });

        let server_conn = server.accept().await.unwrap().await.unwrap();
        let (send, recv) = server_conn.accept_bi().await.unwrap();
        let mut server_stream = QuicStream::new(send, recv);
        let _keep_client_alive = client_task.await.unwrap();

        let error = server_stream.shutdown().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConnectionReset);
        // Repeated shutdown calls after completion are idempotent.
        server_stream.shutdown().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn dropping_unshutdown_stream_resets_instead_of_sending_clean_eof() {
        let id = TestIdentity::generate();
        let (server, addr, client) = endpoints(&id);

        let reader = tokio::spawn(async move {
            let server_conn = server.accept().await.unwrap().await.unwrap();
            let (_send, mut recv) = server_conn.accept_bi().await.unwrap();
            let result = recv.read_to_end(64 * 1024).await;
            (server_conn, result)
        });

        let client_conn = client.connect(addr, "localhost").unwrap().await.unwrap();
        let (send, recv) = client_conn.open_bi().await.unwrap();
        let mut stream = QuicStream::new(send, recv);
        stream.write_all(b"partial-frame").await.unwrap();
        // Drop without completing shutdown while `client_conn` keeps the QUIC connection open.
        drop(stream);

        let (_server_conn, result) = reader.await.unwrap();
        assert!(matches!(
            result,
            Err(quinn::ReadToEndError::Read(quinn::ReadError::Reset(code))) if code == 0u32.into()
        ));
        client_conn.close(0u32.into(), b"");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn zero_code_stop_sending_after_write_maps_to_not_connected() {
        let id = TestIdentity::generate();
        let (server, addr, client) = endpoints(&id);

        let (client_res, server_res) =
            tokio::join!(client.connect(addr, "localhost").unwrap(), async {
                server.accept().await.unwrap().await
            });
        let client_conn = client_res.unwrap();
        let server_conn = server_res.unwrap();

        let (c_send, c_recv) = client_conn.open_bi().await.unwrap();
        let mut client_stream = QuicStream::new(c_send, c_recv);
        client_stream.write_all(b"request").await.unwrap();

        let (mut s_send, mut s_recv) = server_conn.accept_bi().await.unwrap();
        let mut buf = [0u8; 7];
        s_recv.read_exact(&mut buf).await.unwrap();
        assert_eq!(&buf, b"request");
        // Dropping `s_recv` sends `STOP_SENDING(0)` while the QUIC connection stays open.
        drop(s_recv);
        s_send.finish().unwrap();

        tokio::time::sleep(Duration::from_millis(20)).await;
        let error = client_stream.shutdown().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::NotConnected);

        client_conn.close(0u32.into(), b"");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shutdown_after_cancelled_blocked_write_resets_while_stream_remains_alive() {
        let id = TestIdentity::generate();
        let mut quinn_server_cfg =
            QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
                .build_quinn()
                .unwrap();
        let mut tiny_window = quinn::TransportConfig::default();
        tiny_window.stream_receive_window(1024u32.into());
        quinn_server_cfg.transport_config(std::sync::Arc::new(tiny_window));

        let server =
            quinn::Endpoint::server(quinn_server_cfg, "127.0.0.1:0".parse().unwrap()).unwrap();
        let addr = server.local_addr().unwrap();
        let mut client = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
        client.set_default_client_config(id.quinn_client_config(&[]));

        let (client_res, server_res) =
            tokio::join!(client.connect(addr, "localhost").unwrap(), async {
                server.accept().await.unwrap().await
            });
        let client_conn = client_res.unwrap();
        let server_conn = server_res.unwrap();

        let (c_send, c_recv) = client_conn.open_bi().await.unwrap();
        let mut client_stream = QuicStream::new(c_send, c_recv);

        // Fill the 1 KiB stream receive window and then cancel a blocked write, mimicking
        // `SendQueue::run_writer` hitting `send_timeout` while `ReadHalf` keeps `QuicStream` alive.
        let large = vec![0x77; 16 * 1024];
        let timed_out =
            tokio::time::timeout(Duration::from_millis(40), client_stream.write_all(&large)).await;
        assert!(timed_out.is_err());

        let (_s_send, mut s_recv) = server_conn.accept_bi().await.unwrap();
        let Poll::Ready(Err(shutdown_err)) =
            std::future::poll_fn(|cx| Poll::Ready(Pin::new(&mut client_stream).poll_shutdown(cx)))
                .await
        else {
            panic!("incomplete write shutdown must fail immediately");
        };
        assert_eq!(shutdown_err.kind(), ErrorKind::ConnectionAborted);

        // Keep `client_stream` alive (do NOT drop it yet) and verify the server sees RESET_STREAM
        // rather than a truncated clean EOF.
        let read_outcome = s_recv.read_to_end(32 * 1024).await;
        assert!(matches!(
            read_outcome,
            Err(quinn::ReadToEndError::Read(quinn::ReadError::Reset(code))) if code == 0u32.into()
        ));

        drop(client_stream);
        client_conn.close(0u32.into(), b"");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn nonzero_application_close_during_shutdown_maps_to_connection_reset() {
        let id = TestIdentity::generate();
        let (server, addr, client) = endpoints(&id);

        let (client_res, server_res) =
            tokio::join!(client.connect(addr, "localhost").unwrap(), async {
                server.accept().await.unwrap().await
            });
        let client_conn = client_res.unwrap();
        let server_conn = server_res.unwrap();

        let (c_send, c_recv) = client_conn.open_bi().await.unwrap();
        let mut client_stream = QuicStream::new(c_send, c_recv);
        client_stream.write_all(b"data").await.unwrap();

        let (_s_send, _s_recv) = server_conn.accept_bi().await.unwrap();
        server_conn.close(99u32.into(), b"abort");
        let _ = client_conn.closed().await;

        let error = client_stream.shutdown().await.unwrap_err();
        assert_eq!(error.kind(), ErrorKind::ConnectionReset);
    }
}
