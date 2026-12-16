//! Primitives for placing an accepted socket onto another Tokio runtime's I/O driver.

use std::{
    future::poll_fn,
    io,
    net::SocketAddr,
    task::{Context, Poll},
};
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream, unix::SocketAddr as UnixSocketAddr};
use tokio::{
    net::{TcpListener, TcpStream},
    runtime::Handle,
};

use crate::worker_pool::WorkerPool;

/// How a connection accepted on the caller's runtime reaches a worker's I/O driver. Unstable:
/// both ways exist so that they can be compared, and one of them will be removed.
#[doc(hidden)]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum WorkerHandoff {
    /// Registers the accepted socket with the worker while accepting.
    #[default]
    Enter,
    /// Registers the socket with the accepting runtime first, then moves it to the worker.
    Reregister,
}

fn poll_accept_tcp_on(
    listener: &TcpListener,
    worker: &Handle,
    cx: &mut Context<'_>,
) -> Poll<io::Result<(TcpStream, SocketAddr)>> {
    // Enter `worker` only inside this synchronous poll step so the `EnterGuard` is always
    // dropped before returning to the caller's executor and can never be held across an `.await`.
    let _guard = worker.enter();
    listener.poll_accept(cx)
}

/// Accepts one connection on `listener`, which stays registered with the runtime polling this
/// future, and registers the accepted stream with the next worker's I/O driver in `pool`.
///
/// The worker index is read before each poll and the round-robin position advances only when a
/// connection is accepted. The [`Handle::enter`] guard lives strictly inside the synchronous
/// [`poll_fn`] closure and can never be held across an `.await`.
pub(crate) async fn accept_tcp_on_pool(
    listener: &TcpListener,
    pool: &WorkerPool,
) -> io::Result<(TcpStream, SocketAddr, usize)> {
    poll_fn(|cx| {
        let worker = pool.peek_worker();
        match poll_accept_tcp_on(listener, pool.handle(worker), cx) {
            Poll::Ready(Ok((stream, addr))) => {
                pool.advance_worker();
                Poll::Ready(Ok((stream, addr, worker)))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

/// Accepts one connection on `listener`, which stays registered with the runtime polling this
/// future, and registers the accepted stream with `worker`'s I/O driver.
///
/// # Runtime requirements
///
/// - Poll this future on the runtime whose I/O driver owns `listener` (the accepting runtime), and
///   pass the [`Handle`] of the target worker runtime (which must have its I/O driver enabled).
/// - If polled on a different runtime than `listener`'s, `listener` still relies on its original
///   runtime's I/O driver for wakeups and returns an I/O error if that runtime has shut down.
/// - If `worker` was built without an I/O driver enabled, registering the accepted stream inside
///   `poll_accept` panics.
/// - If `worker` has already been shut down, `poll_accept` returns a runtime-shutdown `io::Error`
///   and drops the accepted socket.
/// - Calling [`Handle::enter`] inside a task running on another runtime is supported in Tokio 1.54
///   so long as the returned guard is dropped before yielding. Here the guard lives strictly
///   inside the synchronous [`poll_fn`] closure and can never be held across an `.await`.
#[cfg(test)]
pub(crate) async fn accept_tcp_on(
    listener: &TcpListener,
    worker: &Handle,
) -> io::Result<(TcpStream, SocketAddr)> {
    poll_fn(|cx| poll_accept_tcp_on(listener, worker, cx)).await
}

/// Takes a stream off the current runtime's I/O driver. [`attach_tcp`] must then be called on the
/// target runtime.
///
/// # Runtime requirements
///
/// - Intended to be called on the runtime that accepted `stream`, while that runtime is still
///   running, before transferring the standard socket to the target worker runtime.
/// - Because Tokio's `Registration` stores its own runtime handle, calling this function from
///   another thread or outside any runtime context does not panic; it still deregisters `stream`
///   from the runtime that created it.
/// - The returned [`std::net::TcpStream`] stays in non-blocking mode and receives no async
///   readiness notifications until [`attach_tcp`] registers it on a Tokio runtime.
pub(crate) fn detach_tcp(stream: TcpStream) -> io::Result<std::net::TcpStream> {
    stream.into_std()
}

/// Registers a detached non-blocking [`std::net::TcpStream`] with the current runtime's I/O driver.
///
/// # Runtime requirements
///
/// - Must be called from the target worker runtime (or inside an active [`Handle::enter`] guard
///   for that runtime) with its I/O driver enabled, on a non-blocking socket such as one returned
///   by [`detach_tcp`].
/// - Panics if called outside a Tokio runtime context or on a runtime without an I/O driver
///   enabled.
/// - If called on the wrong runtime, the stream registers with that runtime's I/O driver instead
///   of the intended worker's.
/// - Returns an `io::Error` if the target runtime has already been shut down.
/// - In debug builds on Unix, passing a blocking socket panics inside Tokio's blocking check; in
///   release builds it would block the worker thread.
pub(crate) fn attach_tcp(stream: std::net::TcpStream) -> io::Result<TcpStream> {
    TcpStream::from_std(stream)
}

#[cfg(unix)]
fn poll_accept_unix_on(
    listener: &UnixListener,
    worker: &Handle,
    cx: &mut Context<'_>,
) -> Poll<io::Result<(UnixStream, UnixSocketAddr)>> {
    // Enter `worker` only inside this synchronous poll step so the `EnterGuard` is always
    // dropped before returning to the caller's executor and can never be held across an `.await`.
    let _guard = worker.enter();
    listener.poll_accept(cx)
}

/// Accepts one Unix domain socket connection on `listener`, which stays registered with the
/// runtime polling this future, and registers the accepted stream with the next worker's I/O
/// driver in `pool`.
///
/// The worker index is read before each poll and the round-robin position advances only when a
/// connection is accepted. The [`Handle::enter`] guard lives strictly inside the synchronous
/// [`poll_fn`] closure and can never be held across an `.await`.
#[cfg(unix)]
pub(crate) async fn accept_unix_on_pool(
    listener: &UnixListener,
    pool: &WorkerPool,
) -> io::Result<(UnixStream, UnixSocketAddr, usize)> {
    poll_fn(|cx| {
        let worker = pool.peek_worker();
        match poll_accept_unix_on(listener, pool.handle(worker), cx) {
            Poll::Ready(Ok((stream, addr))) => {
                pool.advance_worker();
                Poll::Ready(Ok((stream, addr, worker)))
            }
            Poll::Ready(Err(err)) => Poll::Ready(Err(err)),
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

/// Accepts one Unix domain socket connection on `listener`, which stays registered with the
/// runtime polling this future, and registers the accepted stream with `worker`'s I/O driver.
///
/// # Runtime requirements
///
/// - Poll this future on the runtime whose I/O driver owns `listener` (the accepting runtime), and
///   pass the [`Handle`] of the target worker runtime (which must have its I/O driver enabled).
/// - If polled on a different runtime than `listener`'s, `listener` still relies on its original
///   runtime's I/O driver for wakeups and returns an I/O error if that runtime has shut down.
/// - If `worker` was built without an I/O driver enabled, registering the accepted stream inside
///   `poll_accept` panics.
/// - If `worker` has already been shut down, `poll_accept` returns a runtime-shutdown `io::Error`
///   and drops the accepted socket.
/// - The [`Handle::enter`] guard lives strictly inside the synchronous [`poll_fn`] closure and can
///   never be held across an `.await`.
#[cfg(all(test, unix))]
pub(crate) async fn accept_unix_on(
    listener: &UnixListener,
    worker: &Handle,
) -> io::Result<(UnixStream, UnixSocketAddr)> {
    poll_fn(|cx| poll_accept_unix_on(listener, worker, cx)).await
}

/// Takes a Unix stream off the current runtime's I/O driver. [`attach_unix`] must then be called
/// on the target runtime.
///
/// # Runtime requirements
///
/// - Intended to be called on the runtime that accepted `stream`, while that runtime is still
///   running, before transferring the standard socket to the target worker runtime.
/// - Because Tokio's `Registration` stores its own runtime handle, calling this function from
///   another thread or outside any runtime context does not panic; it still deregisters `stream`
///   from the runtime that created it.
/// - The returned [`std::os::unix::net::UnixStream`] stays in non-blocking mode and receives no
///   async readiness notifications until [`attach_unix`] registers it on a Tokio runtime.
#[cfg(unix)]
pub(crate) fn detach_unix(stream: UnixStream) -> io::Result<std::os::unix::net::UnixStream> {
    stream.into_std()
}

/// Registers a detached non-blocking [`std::os::unix::net::UnixStream`] with the current runtime's
/// I/O driver.
///
/// # Runtime requirements
///
/// - Must be called from the target worker runtime (or inside an active [`Handle::enter`] guard
///   for that runtime) with its I/O driver enabled, on a non-blocking socket such as one returned
///   by [`detach_unix`].
/// - Panics if called outside a Tokio runtime context or on a runtime without an I/O driver
///   enabled.
/// - If called on the wrong runtime, the stream registers with that runtime's I/O driver instead
///   of the intended worker's.
/// - Returns an `io::Error` if the target runtime has already been shut down.
/// - In debug builds, passing a blocking socket panics inside Tokio's blocking check; in release
///   builds it would block the worker thread.
#[cfg(unix)]
pub(crate) fn attach_unix(stream: std::os::unix::net::UnixStream) -> io::Result<UnixStream> {
    UnixStream::from_std(stream)
}

#[cfg(test)]
mod tests {
    use std::{
        future::Future,
        io::{self, Read, Write},
        net::SocketAddr,
        pin::Pin,
        sync::mpsc,
        task::{Context, Poll},
        thread,
        time::Duration,
    };
    #[cfg(unix)]
    use std::{
        path::PathBuf,
        sync::atomic::{AtomicU64, Ordering},
    };

    #[cfg(unix)]
    use tokio::net::{UnixListener, UnixStream};
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
        runtime::{Builder, Handle},
        sync::oneshot,
    };

    use super::{accept_tcp_on, attach_tcp, detach_tcp};
    #[cfg(unix)]
    use super::{accept_unix_on, attach_unix, detach_unix};

    const TIMEOUT: Duration = Duration::from_secs(5);
    const CONTROL_TIMEOUT: Duration = Duration::from_secs(2);
    const ROUND_TRIP_PAUSE: Duration = Duration::from_millis(50);

    #[derive(Clone, Copy, Debug)]
    enum Method {
        ScopedEnter,
        ReRegister,
    }

    #[derive(Clone, Copy, Debug)]
    enum Transport {
        Tcp,
        #[cfg(unix)]
        Unix,
    }

    #[derive(Clone, Copy, Debug)]
    enum Case {
        Echo,
        SurvivesAcceptShutdown,
        ClientWritesBeforeAccept,
        ServerSpeaksFirst,
        ClientClosesImmediately,
        PendingThenConnect,
        Sequential200,
    }

    struct RuntimeThread {
        handle: Handle,
        thread_id: thread::ThreadId,
        stop: Option<oneshot::Sender<()>>,
        thread: Option<thread::JoinHandle<()>>,
    }

    impl RuntimeThread {
        fn spawn(name: &str) -> Self {
            let (ready_tx, ready_rx) = mpsc::channel();
            let (stop_tx, stop_rx) = oneshot::channel();

            let thread = thread::Builder::new()
                .name(name.to_owned())
                .spawn(move || {
                    let rt = Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .expect("build current_thread runtime");
                    let handle = rt.handle().clone();
                    let thread_id = thread::current().id();

                    rt.block_on(async move {
                        let _ = ready_tx.send((handle, thread_id));
                        let _ = stop_rx.await;
                    });

                    // Dropping `rt` shuts down its I/O driver before this thread exits.
                    drop(rt);
                })
                .expect("spawn runtime thread");

            let (handle, thread_id) = ready_rx
                .recv_timeout(TIMEOUT)
                .expect("runtime thread did not become ready");

            Self {
                handle,
                thread_id,
                stop: Some(stop_tx),
                thread: Some(thread),
            }
        }

        fn handle(&self) -> &Handle {
            &self.handle
        }

        fn thread_id(&self) -> thread::ThreadId {
            self.thread_id
        }

        fn shutdown(mut self) {
            if let Some(stop) = self.stop.take() {
                let _ = stop.send(());
            }

            if let Some(thread) = self.thread.take() {
                thread.join().expect("runtime thread panicked");
            }
        }
    }

    impl Drop for RuntimeThread {
        fn drop(&mut self) {
            if let Some(stop) = self.stop.take() {
                let _ = stop.send(());
            }

            if let Some(thread) = self.thread.take() {
                if thread::panicking() {
                    let _ = thread.join();
                } else {
                    thread.join().expect("runtime thread panicked");
                }
            }
        }
    }

    #[cfg(unix)]
    struct TempSocketPath(PathBuf);

    #[cfg(unix)]
    impl TempSocketPath {
        fn new() -> Self {
            static NEXT_ID: AtomicU64 = AtomicU64::new(0);
            let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("ss-h-{}-{id}.sock", std::process::id()));
            let _ = std::fs::remove_file(&path);
            Self(path)
        }
    }

    #[cfg(unix)]
    impl Drop for TempSocketPath {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }

    #[derive(Clone)]
    enum TestAddr {
        Tcp(SocketAddr),
        #[cfg(unix)]
        Unix(PathBuf),
    }

    impl TestAddr {
        fn connect(&self) -> io::Result<ClientStream> {
            match self {
                Self::Tcp(addr) => Ok(ClientStream::Tcp(std::net::TcpStream::connect(addr)?)),
                #[cfg(unix)]
                Self::Unix(path) => Ok(ClientStream::Unix(
                    std::os::unix::net::UnixStream::connect(path)?,
                )),
            }
        }
    }

    enum ClientStream {
        Tcp(std::net::TcpStream),
        #[cfg(unix)]
        Unix(std::os::unix::net::UnixStream),
    }

    impl ClientStream {
        fn set_timeouts(&self, timeout: Duration) -> io::Result<()> {
            match self {
                Self::Tcp(stream) => {
                    stream.set_read_timeout(Some(timeout))?;
                    stream.set_write_timeout(Some(timeout))
                }
                #[cfg(unix)]
                Self::Unix(stream) => {
                    stream.set_read_timeout(Some(timeout))?;
                    stream.set_write_timeout(Some(timeout))
                }
            }
        }
    }

    impl Read for ClientStream {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self {
                Self::Tcp(stream) => stream.read(buf),
                #[cfg(unix)]
                Self::Unix(stream) => stream.read(buf),
            }
        }
    }

    impl Write for ClientStream {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            match self {
                Self::Tcp(stream) => stream.write(buf),
                #[cfg(unix)]
                Self::Unix(stream) => stream.write(buf),
            }
        }

        fn flush(&mut self) -> io::Result<()> {
            match self {
                Self::Tcp(stream) => stream.flush(),
                #[cfg(unix)]
                Self::Unix(stream) => stream.flush(),
            }
        }
    }

    enum TestStream {
        Tcp(TcpStream),
        #[cfg(unix)]
        Unix(UnixStream),
    }

    impl TestStream {
        async fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self {
                Self::Tcp(stream) => stream.read(buf).await,
                #[cfg(unix)]
                Self::Unix(stream) => stream.read(buf).await,
            }
        }

        async fn read_exact(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            match self {
                Self::Tcp(stream) => stream.read_exact(buf).await,
                #[cfg(unix)]
                Self::Unix(stream) => stream.read_exact(buf).await,
            }
        }

        async fn write_all(&mut self, buf: &[u8]) -> io::Result<()> {
            match self {
                Self::Tcp(stream) => stream.write_all(buf).await,
                #[cfg(unix)]
                Self::Unix(stream) => stream.write_all(buf).await,
            }
        }

        async fn flush(&mut self) -> io::Result<()> {
            match self {
                Self::Tcp(stream) => stream.flush().await,
                #[cfg(unix)]
                Self::Unix(stream) => stream.flush().await,
            }
        }
    }

    enum DetachedStream {
        Tcp(std::net::TcpStream),
        #[cfg(unix)]
        Unix(std::os::unix::net::UnixStream),
    }

    impl DetachedStream {
        fn attach(self) -> io::Result<TestStream> {
            match self {
                Self::Tcp(stream) => Ok(TestStream::Tcp(attach_tcp(stream)?)),
                #[cfg(unix)]
                Self::Unix(stream) => Ok(TestStream::Unix(attach_unix(stream)?)),
            }
        }
    }

    enum HandoffStream {
        Ready(TestStream),
        Detached(DetachedStream),
    }

    impl HandoffStream {
        fn into_worker_stream(self) -> io::Result<TestStream> {
            match self {
                Self::Ready(stream) => Ok(stream),
                Self::Detached(stream) => stream.attach(),
            }
        }
    }

    struct NotifyOnPending<F> {
        future: Pin<Box<F>>,
        on_pending: Option<mpsc::Sender<()>>,
    }

    impl<F> NotifyOnPending<F> {
        fn new(future: F, on_pending: mpsc::Sender<()>) -> Self {
            Self {
                future: Box::pin(future),
                on_pending: Some(on_pending),
            }
        }
    }

    impl<F: Future> Future for NotifyOnPending<F> {
        type Output = F::Output;

        fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
            match self.future.as_mut().poll(cx) {
                Poll::Pending => {
                    if let Some(tx) = self.on_pending.take() {
                        let _ = tx.send(());
                    }

                    Poll::Pending
                }
                Poll::Ready(output) => Poll::Ready(output),
            }
        }
    }

    async fn await_maybe_pending<F: Future>(
        future: F,
        on_pending: Option<mpsc::Sender<()>>,
    ) -> F::Output {
        match on_pending {
            Some(tx) => NotifyOnPending::new(future, tx).await,
            None => future.await,
        }
    }

    enum TestListener {
        Tcp(TcpListener),
        #[cfg(unix)]
        Unix {
            listener: UnixListener,
            _guard: TempSocketPath,
        },
    }

    impl TestListener {
        async fn bind(transport: Transport) -> io::Result<(Self, TestAddr)> {
            match transport {
                Transport::Tcp => {
                    let listener = TcpListener::bind("127.0.0.1:0").await?;
                    let addr = listener.local_addr()?;
                    Ok((Self::Tcp(listener), TestAddr::Tcp(addr)))
                }
                #[cfg(unix)]
                Transport::Unix => {
                    let guard = TempSocketPath::new();
                    let path = guard.0.clone();
                    let listener = UnixListener::bind(&path)?;
                    Ok((
                        Self::Unix {
                            listener,
                            _guard: guard,
                        },
                        TestAddr::Unix(path),
                    ))
                }
            }
        }

        async fn accept_plain(&self) -> io::Result<TestStream> {
            match self {
                Self::Tcp(listener) => {
                    let (stream, _) = listener.accept().await?;
                    Ok(TestStream::Tcp(stream))
                }
                #[cfg(unix)]
                Self::Unix { listener, .. } => {
                    let (stream, _) = listener.accept().await?;
                    Ok(TestStream::Unix(stream))
                }
            }
        }

        async fn accept_handoff(
            &self,
            method: Method,
            worker: &Handle,
            on_pending: Option<mpsc::Sender<()>>,
        ) -> io::Result<HandoffStream> {
            match method {
                Method::ScopedEnter => {
                    let stream = match self {
                        Self::Tcp(listener) => {
                            let (stream, _) =
                                await_maybe_pending(accept_tcp_on(listener, worker), on_pending)
                                    .await?;
                            TestStream::Tcp(stream)
                        }
                        #[cfg(unix)]
                        Self::Unix { listener, .. } => {
                            let (stream, _) =
                                await_maybe_pending(accept_unix_on(listener, worker), on_pending)
                                    .await?;
                            TestStream::Unix(stream)
                        }
                    };

                    Ok(HandoffStream::Ready(stream))
                }
                Method::ReRegister => {
                    let detached = match self {
                        Self::Tcp(listener) => {
                            let (stream, _) =
                                await_maybe_pending(listener.accept(), on_pending).await?;
                            DetachedStream::Tcp(detach_tcp(stream)?)
                        }
                        #[cfg(unix)]
                        Self::Unix { listener, .. } => {
                            let (stream, _) =
                                await_maybe_pending(listener.accept(), on_pending).await?;
                            DetachedStream::Unix(detach_unix(stream)?)
                        }
                    };

                    Ok(HandoffStream::Detached(detached))
                }
            }
        }
    }

    async fn echo_loop(mut stream: TestStream) -> io::Result<()> {
        let mut buf = [0u8; 1024];

        loop {
            let n = stream.read(&mut buf).await?;
            if n == 0 {
                return Ok(());
            }

            stream.write_all(&buf[..n]).await?;
            stream.flush().await?;
        }
    }

    fn try_echo(client: &mut ClientStream, payload: &[u8]) -> io::Result<Vec<u8>> {
        client.write_all(payload)?;
        client.flush()?;

        let mut reply = vec![0u8; payload.len()];
        client.read_exact(&mut reply)?;
        Ok(reply)
    }

    fn echo_once(client: &mut ClientStream, payload: &[u8]) {
        let reply = try_echo(client, payload).expect("echo round trip failed");
        assert_eq!(reply, payload);
    }

    fn bind_on(rt: &RuntimeThread, transport: Transport) -> (TestListener, TestAddr) {
        let (tx, rx) = mpsc::channel();
        rt.handle().spawn(async move {
            let _ = tx.send(TestListener::bind(transport).await);
        });

        rx.recv_timeout(TIMEOUT)
            .expect("timed out binding listener")
            .expect("bind listener failed")
    }

    fn run_case(transport: Transport, method: Method, case: Case) {
        match case {
            Case::Echo => case_echo(transport, method),
            Case::SurvivesAcceptShutdown => case_survives_accept_shutdown(transport, method),
            Case::ClientWritesBeforeAccept => case_client_writes_before_accept(transport, method),
            Case::ServerSpeaksFirst => case_server_speaks_first(transport, method),
            Case::ClientClosesImmediately => case_client_closes_immediately(transport, method),
            Case::PendingThenConnect => case_pending_then_connect(transport, method),
            Case::Sequential200 => case_sequential_200(transport, method),
        }
    }

    fn case_echo(transport: Transport, method: Method) {
        let rt_a = RuntimeThread::spawn("handoff-a");
        let rt_b = RuntimeThread::spawn("handoff-b");
        let (listener, addr) = bind_on(&rt_a, transport);
        let worker = rt_b.handle().clone();
        let (done_tx, done_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            let handoff = listener
                .accept_handoff(method, &worker, None)
                .await
                .expect("accept failed");

            worker.spawn(async move {
                let res = match handoff.into_worker_stream() {
                    Ok(stream) => echo_loop(stream).await,
                    Err(err) => Err(err),
                };

                let _ = done_tx.send(res);
            });
        });

        let mut client = addr.connect().expect("client connect failed");
        client.set_timeouts(TIMEOUT).expect("set client timeouts");

        echo_once(&mut client, b"hello-handoff");
        drop(client);

        done_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for echo task")
            .expect("echo task failed");

        rt_a.shutdown();
        rt_b.shutdown();
    }

    fn case_survives_accept_shutdown(transport: Transport, method: Method) {
        let rt_a = RuntimeThread::spawn("handoff-a");
        let rt_b = RuntimeThread::spawn("handoff-b");
        let (listener, addr) = bind_on(&rt_a, transport);
        let worker = rt_b.handle().clone();
        let (accept_done_tx, accept_done_rx) = mpsc::channel();
        let (worker_ready_tx, worker_ready_rx) = mpsc::channel();
        let (worker_done_tx, worker_done_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            let handoff = listener
                .accept_handoff(method, &worker, None)
                .await
                .expect("accept failed");
            drop(listener);

            worker.spawn(async move {
                let stream = match handoff.into_worker_stream() {
                    Ok(stream) => {
                        let _ = worker_ready_tx.send(Ok(()));
                        stream
                    }
                    Err(err) => {
                        let _ = worker_ready_tx.send(Err(err));
                        return;
                    }
                };

                let _ = worker_done_tx.send(echo_loop(stream).await);
            });

            let _ = accept_done_tx.send(());
        });

        let mut client = addr.connect().expect("client connect failed");
        client.set_timeouts(TIMEOUT).expect("set client timeouts");

        accept_done_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for accept task");
        worker_ready_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for worker task")
            .expect("worker failed to attach stream");

        // Shut down runtime A and wait for its thread to exit before any echo traffic.
        rt_a.shutdown();

        thread::sleep(ROUND_TRIP_PAUSE);

        for round in 0..5 {
            let payload = format!("after-shutdown-round-{round}");
            echo_once(&mut client, payload.as_bytes());

            if round + 1 < 5 {
                thread::sleep(ROUND_TRIP_PAUSE);
            }
        }

        drop(client);

        worker_done_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for worker echo loop")
            .expect("worker echo loop failed");

        rt_b.shutdown();
    }

    fn run_control_without_handoff(transport: Transport) {
        let rt_a = RuntimeThread::spawn("control-a");
        let rt_b = RuntimeThread::spawn("control-b");
        let (listener, addr) = bind_on(&rt_a, transport);
        let worker = rt_b.handle().clone();
        let (accept_done_tx, accept_done_rx) = mpsc::channel();
        let (worker_started_tx, worker_started_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            let stream = listener.accept_plain().await.expect("plain accept failed");
            drop(listener);

            worker.spawn(async move {
                let _ = worker_started_tx.send(());
                let _ = echo_loop(stream).await;
            });

            let _ = accept_done_tx.send(());
        });

        let mut client = addr.connect().expect("client connect failed");
        client
            .set_timeouts(CONTROL_TIMEOUT)
            .expect("set control timeouts");

        accept_done_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for plain accept");
        worker_started_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for worker task to start");

        rt_a.shutdown();

        let echo_result = try_echo(&mut client, b"must-not-echo");

        assert!(
            echo_result.is_err(),
            "control without handoff unexpectedly echoed after runtime A shut down ({transport:?})"
        );

        drop(client);
        rt_b.shutdown();
    }

    fn case_client_writes_before_accept(transport: Transport, method: Method) {
        let rt_a = RuntimeThread::spawn("handoff-a");
        let rt_b = RuntimeThread::spawn("handoff-b");
        let (listener, addr) = bind_on(&rt_a, transport);
        let worker = rt_b.handle().clone();
        let payload = b"client-wrote-before-accept";
        let (go_accept_tx, go_accept_rx) = oneshot::channel();
        let (received_tx, received_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            let _ = go_accept_rx.await;
            let handoff = listener
                .accept_handoff(method, &worker, None)
                .await
                .expect("accept failed");

            worker.spawn(async move {
                let res: io::Result<Vec<u8>> = async {
                    let mut stream = handoff.into_worker_stream()?;
                    let mut buf = vec![0u8; payload.len()];
                    stream.read_exact(&mut buf).await?;
                    Ok(buf)
                }
                .await;

                let _ = received_tx.send(res);
            });
        });

        let mut client = addr.connect().expect("client connect failed");
        client.set_timeouts(TIMEOUT).expect("set client timeouts");
        client
            .write_all(payload)
            .expect("early client write failed");
        client.flush().expect("early client flush failed");

        go_accept_tx.send(()).expect("release accept task");

        let received = received_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for server read")
            .expect("server read failed");

        assert_eq!(received, payload);

        drop(client);
        rt_a.shutdown();
        rt_b.shutdown();
    }

    fn case_server_speaks_first(transport: Transport, method: Method) {
        let rt_a = RuntimeThread::spawn("handoff-a");
        let rt_b = RuntimeThread::spawn("handoff-b");
        let (listener, addr) = bind_on(&rt_a, transport);
        let worker = rt_b.handle().clone();
        let banner = b"worker-speaks-first";
        let (client_done_tx, client_done_rx) = oneshot::channel();
        let (write_done_tx, write_done_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            let handoff = listener
                .accept_handoff(method, &worker, None)
                .await
                .expect("accept failed");

            worker.spawn(async move {
                let res: io::Result<()> = async {
                    let mut stream = handoff.into_worker_stream()?;
                    stream.write_all(banner).await?;
                    stream.flush().await?;
                    let _ = client_done_rx.await;
                    Ok(())
                }
                .await;

                let _ = write_done_tx.send(res);
            });
        });

        let mut client = addr.connect().expect("client connect failed");
        client.set_timeouts(TIMEOUT).expect("set client timeouts");

        let mut buf = vec![0u8; banner.len()];
        client.read_exact(&mut buf).expect("client read failed");
        assert_eq!(buf, banner);

        let _ = client_done_tx.send(());
        drop(client);

        write_done_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for server write task")
            .expect("server write task failed");

        rt_a.shutdown();
        rt_b.shutdown();
    }

    fn case_client_closes_immediately(transport: Transport, method: Method) {
        let rt_a = RuntimeThread::spawn("handoff-a");
        let rt_b = RuntimeThread::spawn("handoff-b");
        let (listener, addr) = bind_on(&rt_a, transport);
        let worker = rt_b.handle().clone();
        let (eof_tx, eof_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            let handoff = listener
                .accept_handoff(method, &worker, None)
                .await
                .expect("accept failed");

            worker.spawn(async move {
                let res: io::Result<usize> = async {
                    let mut stream = handoff.into_worker_stream()?;
                    let mut buf = [0u8; 64];
                    stream.read(&mut buf).await
                }
                .await;

                let _ = eof_tx.send(res);
            });
        });

        let client = addr.connect().expect("client connect failed");
        drop(client);

        let bytes_read = eof_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for EOF on server")
            .expect("server read failed");

        assert_eq!(bytes_read, 0);

        rt_a.shutdown();
        rt_b.shutdown();
    }

    fn case_pending_then_connect(transport: Transport, method: Method) {
        let rt_a = RuntimeThread::spawn("handoff-a");
        let rt_b = RuntimeThread::spawn("handoff-b");
        let (listener, addr) = bind_on(&rt_a, transport);
        let worker = rt_b.handle().clone();
        let (pending_tx, pending_rx) = mpsc::channel();
        let (accepted_tx, accepted_rx) = mpsc::channel();
        let (worker_ready_tx, worker_ready_rx) = mpsc::channel();
        let (worker_done_tx, worker_done_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            let handoff = listener
                .accept_handoff(method, &worker, Some(pending_tx))
                .await
                .expect("accept failed");
            drop(listener);

            worker.spawn(async move {
                let stream = match handoff.into_worker_stream() {
                    Ok(stream) => {
                        let _ = worker_ready_tx.send(Ok(()));
                        stream
                    }
                    Err(err) => {
                        let _ = worker_ready_tx.send(Err(err));
                        return;
                    }
                };

                let _ = worker_done_tx.send(echo_loop(stream).await);
            });

            let _ = accepted_tx.send(());
        });

        // Prove the accept future actually returned `Poll::Pending` while nothing was queued.
        pending_rx
            .recv_timeout(TIMEOUT)
            .expect("accept future did not return Pending");
        assert!(matches!(
            accepted_rx.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));

        let mut client = addr.connect().expect("client connect failed");
        client.set_timeouts(TIMEOUT).expect("set client timeouts");

        accepted_rx
            .recv_timeout(TIMEOUT)
            .expect("accept future did not wake up after client connected");
        worker_ready_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for worker task")
            .expect("worker failed to attach stream");

        // Also shut down runtime A to confirm the post-wakeup accept registered on B.
        rt_a.shutdown();

        echo_once(&mut client, b"after-pending");
        drop(client);

        worker_done_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for worker echo loop")
            .expect("worker echo loop failed");

        rt_b.shutdown();
    }

    fn case_sequential_200(transport: Transport, method: Method) {
        const COUNT: usize = 200;

        let rt_a = RuntimeThread::spawn("handoff-a");
        let rt_b = RuntimeThread::spawn("handoff-b");
        let (listener, addr) = bind_on(&rt_a, transport);
        let worker = rt_b.handle().clone();
        let (server_done_tx, server_done_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            let mut tasks = Vec::with_capacity(COUNT);

            for _ in 0..COUNT {
                let handoff = match listener.accept_handoff(method, &worker, None).await {
                    Ok(handoff) => handoff,
                    Err(err) => {
                        let _ = server_done_tx.send(Err(err));
                        return;
                    }
                };

                tasks.push(worker.spawn(async move {
                    let stream = handoff.into_worker_stream()?;
                    echo_loop(stream).await
                }));
            }

            let mut res = Ok(());

            for task in tasks {
                match task.await {
                    Ok(Ok(())) => {}
                    Ok(Err(err)) => {
                        res = Err(err);
                        break;
                    }
                    Err(err) => {
                        res = Err(io::Error::other(format!("worker task join error: {err}")));
                        break;
                    }
                }
            }

            let _ = server_done_tx.send(res);
        });

        for i in 0..COUNT {
            let mut client = addr
                .connect()
                .unwrap_or_else(|err| panic!("connect {i} failed: {err}"));
            client.set_timeouts(TIMEOUT).expect("set client timeouts");

            let payload = format!("conn-{i:03}");
            echo_once(&mut client, payload.as_bytes());
        }

        server_done_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for 200 worker tasks")
            .expect("one or more of the 200 connections failed on worker");

        rt_a.shutdown();
        rt_b.shutdown();
    }

    macro_rules! handoff_case_tests {
        ($name:ident, $case:expr) => {
            mod $name {
                use super::{Case, Method, Transport, run_case};

                #[test]
                fn tcp_scoped_enter() {
                    run_case(Transport::Tcp, Method::ScopedEnter, $case);
                }

                #[test]
                fn tcp_re_register() {
                    run_case(Transport::Tcp, Method::ReRegister, $case);
                }

                #[cfg(unix)]
                #[test]
                fn unix_scoped_enter() {
                    run_case(Transport::Unix, Method::ScopedEnter, $case);
                }

                #[cfg(unix)]
                #[test]
                fn unix_re_register() {
                    run_case(Transport::Unix, Method::ReRegister, $case);
                }
            }
        };
    }

    handoff_case_tests!(echo, Case::Echo);
    handoff_case_tests!(survives_accept_shutdown, Case::SurvivesAcceptShutdown);
    handoff_case_tests!(client_writes_before_accept, Case::ClientWritesBeforeAccept);
    handoff_case_tests!(server_speaks_first, Case::ServerSpeaksFirst);
    handoff_case_tests!(client_closes_immediately, Case::ClientClosesImmediately);
    handoff_case_tests!(pending_then_connect, Case::PendingThenConnect);
    handoff_case_tests!(sequential_200, Case::Sequential200);

    #[test]
    fn control_without_handoff_tcp() {
        run_control_without_handoff(Transport::Tcp);
    }

    #[cfg(unix)]
    #[test]
    fn control_without_handoff_unix() {
        run_control_without_handoff(Transport::Unix);
    }

    /// Confirms experimentally that calling `Handle::enter()` for runtime B from inside a task
    /// running on runtime A neither panics nor corrupts A's context once the guard is dropped.
    #[test]
    fn enter_other_runtime_from_running_task() {
        let rt_a = RuntimeThread::spawn("enter-a");
        let rt_b = RuntimeThread::spawn("enter-b");
        let handle_a = rt_a.handle().clone();
        let handle_b = rt_b.handle().clone();
        let id_a = rt_a.handle().id();
        let id_b = rt_b.handle().id();
        let thread_a = rt_a.thread_id();
        let thread_b = rt_b.thread_id();
        let (done_tx, done_rx) = mpsc::channel();

        rt_a.handle().spawn(async move {
            assert_eq!(Handle::current().id(), id_a);
            assert_eq!(thread::current().id(), thread_a);

            let spawned_on_b = {
                let _guard_b = handle_b.enter();
                assert_eq!(Handle::current().id(), id_b);

                {
                    let _guard_a = handle_a.enter();
                    assert_eq!(Handle::current().id(), id_a);
                }

                assert_eq!(Handle::current().id(), id_b);
                tokio::spawn(async { thread::current().id() })
            };

            // Context must be restored to runtime A immediately after `_guard_b` drops.
            assert_eq!(Handle::current().id(), id_a);

            let ran_on_b = spawned_on_b.await.expect("task spawned onto B panicked");
            assert_eq!(ran_on_b, thread_b);

            // Runtime A must continue scheduling tasks normally on its own thread.
            let ran_on_a = tokio::spawn(async { thread::current().id() })
                .await
                .expect("task spawned onto A panicked");
            assert_eq!(ran_on_a, thread_a);

            let _ = done_tx.send(());
        });

        done_rx
            .recv_timeout(TIMEOUT)
            .expect("timed out waiting for enter experiment");

        rt_a.shutdown();
        rt_b.shutdown();
    }
}
