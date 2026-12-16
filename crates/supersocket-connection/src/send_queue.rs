use std::{
    fmt,
    future::poll_fn,
    io,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicU8, Ordering},
    },
    task::Poll,
    time::Duration,
};

use bytes::BytesMut;
use tokio::{
    io::{AsyncWrite, AsyncWriteExt},
    sync::Notify,
};

/// Data waiting to be sent on a connection.
///
/// Any number of tasks call [`send`](Self::send), and one writer task runs
/// [`run_writer`](Self::run_writer), which writes everything that piled up in one go. Data queued
/// back to back therefore goes out in one system call, and data from concurrent sends is never
/// interleaved.
///
/// ```
/// use std::sync::Arc;
/// use supersocket_connection::SendQueue;
///
/// # async fn run(stream: tokio::net::TcpStream) -> std::io::Result<()> {
/// let queue = Arc::new(SendQueue::new(64 * 1024));
/// let writer = tokio::spawn({
///     let queue = queue.clone();
///     async move { queue.run_writer(stream, None).await }
/// });
/// queue.send(b"hello\r\n").await?;
/// queue.close();
/// writer.await??;
/// # Ok(())
/// # }
/// ```
pub struct SendQueue {
    state: Mutex<State>,
    /// Closing or handing over from inside an encoder must not lock the queue again.
    status: AtomicU8,
    data_available: Notify,
    drained: Notify,
    limit: usize,
}

#[derive(Default)]
struct State {
    pending: BytesMut,
    /// Bytes the writer took and is still writing.
    in_flight: usize,
}

// Status only advances. Sealing rejects new sends but keeps the writer running.
// Closing also drains and finishes the writer. Detaching leaves the transport open.
const OPEN: u8 = 0;
const SEALED: u8 = 1;
const CLOSED: u8 = 2;
const DETACHED: u8 = 3;

/// The initial capacity of a new batch in the send buffer: room for a batch of small messages,
/// within the size the allocator serves from its thread cache.
const BATCH_CAPACITY: usize = 1024;

impl SendQueue {
    /// A queue whose [`send`](Self::send) waits once `limit` bytes are waiting to be written or
    /// being written. A send is accepted whenever nothing is, so a limit of zero sends one piece
    /// at a time.
    pub fn new(limit: usize) -> Self {
        Self {
            state: Mutex::default(),
            status: AtomicU8::new(OPEN),
            data_available: Notify::new(),
            drained: Notify::new(),
            limit,
        }
    }

    /// Queues `data`. Waits while the limit is reached, and fails with
    /// [`ErrorKind::BrokenPipe`](io::ErrorKind::BrokenPipe) once the queue is closed.
    pub async fn send(&self, data: &[u8]) -> io::Result<()> {
        self.send_vectored(&[data]).await
    }

    /// Queues `parts` back to back as one piece, so data from concurrent sends never lands
    /// between them, without copying them together first. Otherwise like [`send`](Self::send).
    pub async fn send_vectored(&self, parts: &[&[u8]]) -> io::Result<()> {
        loop {
            let drained = self.drained.notified();
            if self.enqueue(parts)? {
                break;
            }
            drained.await;
        }
        Ok(())
    }

    /// Queues `data` without waiting: fails with [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock)
    /// while the limit is reached, and with [`ErrorKind::BrokenPipe`](io::ErrorKind::BrokenPipe)
    /// once the queue is closed. For broadcasts, where a peer that reads slowly should be skipped
    /// rather than waited for.
    pub fn try_send(&self, data: &[u8]) -> io::Result<()> {
        self.try_send_vectored(&[data])
    }

    /// Queues `parts` back to back as one piece without waiting, like [`try_send`](Self::try_send).
    pub fn try_send_vectored(&self, parts: &[&[u8]]) -> io::Result<()> {
        if !self.enqueue(parts)? {
            return Err(io::ErrorKind::WouldBlock.into());
        }
        Ok(())
    }

    /// Queues what `write` appends to the send buffer, like [`send`](Self::send) without a buffer
    /// in between: a package is encoded straight into the queue, like SuperSocket's `SendAsync`
    /// with a `PipeWriter` action. `write` runs while the queue is locked, so it must be quick and
    /// must not wait. It is called once at most, once there is room. Nothing is queued when it
    /// fails, and its error is returned, as is the queue's own error once the queue is closed.
    pub async fn send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut write = Some(write);
        loop {
            let drained = self.drained.notified();
            if self.enqueue_with(&mut write)? {
                break;
            }
            drained.await;
        }
        Ok(())
    }

    /// Like [`send_with`](Self::send_with) without waiting: fails with
    /// [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock) while the limit is reached, in which
    /// case `write` is not called.
    pub fn try_send_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        let mut write = Some(write);
        if !self.enqueue_with(&mut write)? {
            return Err(io::Error::from(io::ErrorKind::WouldBlock).into());
        }
        Ok(())
    }

    /// Whether more data may be queued: an error once the queue is closed, `false` while the
    /// limit is reached.
    fn has_room(&self, state: &State) -> io::Result<bool> {
        if self.status.load(Ordering::Acquire) != OPEN {
            return Err(io::ErrorKind::BrokenPipe.into());
        }

        Ok(!self.is_full(state))
    }

    fn is_full(&self, state: &State) -> bool {
        // A peer that stopped reading leaves a batch in flight for good.
        let waiting = state.pending.len() + state.in_flight;
        waiting != 0 && waiting >= self.limit
    }

    /// Runs `write` on the send buffer when there is room, taking it out of `write`; `Ok(false)`
    /// means the limit is reached and `write` was left untouched. What `write` appended before
    /// failing or panicking is removed again, and a panic continues unwinding once the queue is
    /// unlocked, so that it cannot poison the lock.
    fn enqueue_with<E: From<io::Error>>(
        &self,
        write: &mut Option<impl FnOnce(&mut BytesMut) -> Result<(), E>>,
    ) -> Result<bool, E> {
        let mut state = self.state.lock().unwrap();
        if !self.has_room(&state)? {
            return Ok(false);
        }
        if state.pending.capacity() == 0 {
            state.pending.reserve(BATCH_CAPACITY.min(self.limit));
        }
        let before = state.pending.len();
        let write = write.take().expect("the writer is used once");
        let result = catch_unwind(AssertUnwindSafe(|| write(&mut state.pending)));
        if !matches!(result, Ok(Ok(()))) {
            state.pending.truncate(before);
        }

        let first = before == 0 && !state.pending.is_empty();
        if state.pending.is_empty() {
            state.pending = BytesMut::new();
        }

        drop(state);
        if first {
            self.data_available.notify_one();
        }

        match result {
            Ok(result) => result.map(|()| true),
            Err(panic) => resume_unwind(panic),
        }
    }

    /// Queues `parts` when there is room; `Ok(false)` means the limit is reached.
    fn enqueue(&self, parts: &[&[u8]]) -> io::Result<bool> {
        let mut state = self.state.lock().unwrap();
        if !self.has_room(&state)? {
            return Ok(false);
        }
        let size: usize = parts.iter().map(|part| part.len()).sum();
        if size == 0 {
            return Ok(true);
        }

        let first = state.pending.is_empty();
        if state.pending.capacity() == 0 {
            // The writer took the previous batch, so this starts a new one. Give it room for a
            // batch of small messages at once instead of growing a few bytes at a time; the
            // buffer is freed again once written.
            state
                .pending
                .reserve(size.max(BATCH_CAPACITY.min(self.limit)));
        } else {
            state.pending.reserve(size);
        }
        for part in parts {
            state.pending.extend_from_slice(part);
        }

        // Only the transition from empty to nonempty needs to wake the single writer.
        if first {
            drop(state);
            self.data_available.notify_one();
        }

        Ok(true)
    }

    /// Queues `data` as the last data to send, without waiting for room: every later send fails,
    /// while the writer still writes what is queued and runs until the queue is closed. For a
    /// goodbye message that nothing may follow, such as a WebSocket close frame. Fails with
    /// [`ErrorKind::BrokenPipe`](io::ErrorKind::BrokenPipe) once the queue is closed or the last
    /// data was already queued.
    pub fn send_last(&self, data: &[u8]) -> io::Result<()> {
        {
            let mut state = self.state.lock().unwrap();
            if self
                .status
                .compare_exchange(OPEN, SEALED, Ordering::AcqRel, Ordering::Acquire)
                .is_err()
            {
                return Err(io::ErrorKind::BrokenPipe.into());
            }

            state.pending.extend_from_slice(data);
        }

        self.data_available.notify_one();

        // Senders waiting for room fail now instead of waiting.
        self.drained.notify_waiters();
        Ok(())
    }

    /// Rejects new sends and wakes senders waiting for room. An encoder already admitted
    /// may finish, even when it calls this method itself. The writer keeps running until
    /// [`close`](Self::close) or [`detach`](Self::detach).
    pub fn seal(&self) {
        self.status.fetch_max(SEALED, Ordering::Release);
        self.drained.notify_waiters();
    }

    /// Stops accepting data. The writer drains queued data, including the output of an
    /// encoder already running, then finishes.
    pub fn close(&self) {
        self.status.fetch_max(CLOSED, Ordering::Release);
        self.data_available.notify_one();
        self.drained.notify_waiters();
    }

    /// Stops accepting data like [`close`](Self::close), but the writer leaves the transport
    /// open once it has written what is queued, for a connection that is taken over.
    pub fn detach(&self) {
        self.status.store(DETACHED, Ordering::Release);
        self.data_available.notify_one();
        self.drained.notify_waiters();
    }

    /// Whether the queue has been closed.
    pub fn is_closed(&self) -> bool {
        self.status.load(Ordering::Acquire) >= CLOSED
    }

    /// Writes queued data to `writer` until the queue is closed and empty, then shuts `writer`
    /// down, unless the queue was [detached](Self::detach). A write that does not finish within
    /// `send_timeout` fails with [`ErrorKind::TimedOut`](io::ErrorKind::TimedOut). The queue is
    /// closed when this returns, whether it succeeded or not.
    ///
    /// Each written batch is freed, so an idle connection holds no send buffer.
    pub async fn run_writer<W: AsyncWrite + Unpin>(
        &self,
        mut writer: W,
        send_timeout: Option<Duration>,
    ) -> io::Result<()> {
        loop {
            let (chunk, wake_senders) = {
                let mut state = self.state.lock().unwrap();
                let was_full = self.is_full(&state);
                state.in_flight = 0;
                let wake_senders = was_full && !self.is_full(&state);
                if state.pending.is_empty() {
                    if self.is_closed() {
                        break;
                    }

                    (None, wake_senders)
                } else {
                    let chunk = std::mem::take(&mut state.pending);
                    state.in_flight = chunk.len();
                    (Some(chunk), wake_senders)
                }
            };

            // Moving pending bytes into the writer does not free space. Only completing a
            // batch can take a full queue back below the limit.
            if wake_senders {
                self.drained.notify_waiters();
            }

            let Some(chunk) = chunk else {
                self.data_available.notified().await;
                continue;
            };
            let write = async {
                writer.write_all(&chunk).await?;
                writer.flush().await
            };
            let written = match send_timeout {
                Some(limit) => tokio::time::timeout(limit, write)
                    .await
                    .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into())),
                None => write.await,
            };
            if let Err(error) = written {
                self.close();
                // Make one best-effort shutdown attempt, without delaying the error that tells
                // the owner to close the connection. A failed transport may never finish it.
                let _ = poll_fn(|cx| Poll::Ready(Pin::new(&mut writer).poll_shutdown(cx))).await;
                return Err(error);
            }
        }
        if self.status.load(Ordering::Acquire) == DETACHED {
            return Ok(());
        }
        writer.shutdown().await
    }
}

impl fmt::Debug for SendQueue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // An encoder may log this queue while it holds the lock.
        let mut queue = f.debug_struct("SendQueue");
        if let Ok(state) = self.state.try_lock() {
            let (pending, in_flight) = (state.pending.len(), state.in_flight);
            drop(state);
            queue
                .field("pending", &pending)
                .field("in_flight", &in_flight);
        }

        queue
            .field("closed", &self.is_closed())
            .field("limit", &self.limit)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[test]
    fn debug_does_not_wait_for_the_encoder_lock() {
        let queue = SendQueue::new(128);
        let (send, receive) = std::sync::mpsc::channel();
        let mut output = None;

        // Use a second thread so a regression releases the lock after the timeout.
        std::thread::scope(|scope| {
            queue
                .try_send_with::<io::Error>(|buf| {
                    scope.spawn(|| send.send(format!("{queue:?}")).unwrap());
                    output = receive.recv_timeout(Duration::from_secs(2)).ok();
                    buf.extend_from_slice(b"ok");
                    Ok(())
                })
                .unwrap();
        });

        let output = output.expect("formatting waited for the queue lock");
        assert!(output.contains("closed: false"));
        assert!(output.contains("limit: 128"));
        assert!(format!("{queue:?}").contains("pending: 2"));
    }

    #[tokio::test]
    async fn a_batch_only_needs_one_writer_notification() {
        let queue = SendQueue::new(1024);
        queue.send(b"one").await.unwrap();
        queue.data_available.notified().await;

        queue.try_send(b"two").unwrap();
        queue
            .send_with(|buf| {
                buf.extend_from_slice(b"three");
                Ok::<_, io::Error>(())
            })
            .await
            .unwrap();

        tokio::select! {
            biased;
            () = queue.data_available.notified() => panic!("redundant writer notification"),
            () = std::future::ready(()) => {}
        }

        assert_eq!(&queue.state.lock().unwrap().pending[..], b"onetwothree");
    }

    #[test]
    fn empty_and_failed_sends_do_not_retain_a_buffer() {
        let queue = SendQueue::new(1024);
        queue.try_send(&[]).unwrap();
        assert_eq!(queue.state.lock().unwrap().pending.capacity(), 0);

        queue.try_send_with(|_| Ok::<_, io::Error>(())).unwrap();
        assert_eq!(queue.state.lock().unwrap().pending.capacity(), 0);

        let error = queue
            .try_send_with(|buf| {
                buf.reserve(65536);
                buf.extend_from_slice(b"invalid");
                Err(io::Error::other("encoding failed"))
            })
            .unwrap_err();

        assert_eq!(error.to_string(), "encoding failed");
        assert_eq!(queue.state.lock().unwrap().pending.capacity(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_senders_resume_after_each_full_batch() {
        for limit in [0, 1, 32] {
            let queue = Arc::new(SendQueue::new(limit));
            let (stream, mut peer) = tokio::io::duplex(8);
            let mut senders = Vec::new();
            for id in 0..64u8 {
                let queue = queue.clone();
                senders.push(tokio::spawn(async move {
                    queue.send_vectored(&[&[id], &[id]]).await.unwrap();
                }));
            }

            let writer = tokio::spawn({
                let queue = queue.clone();
                async move { queue.run_writer(stream, None).await }
            });
            let mut received = [0; 128];
            tokio::time::timeout(Duration::from_secs(5), peer.read_exact(&mut received))
                .await
                .expect("a sender missed the drain notification")
                .unwrap();
            for sender in senders {
                sender.await.unwrap();
            }

            queue.close();
            writer.await.unwrap().unwrap();
            let mut messages: Vec<_> = received.chunks_exact(2).collect();
            messages.sort_unstable();
            for (id, message) in messages.into_iter().enumerate() {
                assert_eq!(message, [id as u8; 2]);
            }
        }
    }

    #[tokio::test]
    async fn writes_everything_then_shuts_down() {
        let (writer, mut reader) = tokio::io::duplex(1024);
        let queue = Arc::new(SendQueue::new(0));
        let task = tokio::spawn({
            let queue = queue.clone();
            async move { queue.run_writer(writer, None).await }
        });
        for piece in [&b"one "[..], b"two "] {
            queue.send(piece).await.unwrap();
        }
        queue.send_vectored(&[b"th", b"r", b"ee"]).await.unwrap();
        queue.close();
        assert_eq!(
            queue.send(b"late").await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        task.await.unwrap().unwrap();
        let mut received = String::new();
        reader.read_to_string(&mut received).await.unwrap();
        assert_eq!(received, "one two three");
    }

    #[tokio::test]
    async fn a_detached_queue_leaves_the_transport_open() {
        let (writer, mut reader) = tokio::io::duplex(1024);
        let queue = Arc::new(SendQueue::new(1024));
        let mut writer = Some(writer);
        let task = tokio::spawn({
            let queue = queue.clone();
            let mut writer = writer.take().unwrap();
            async move { queue.run_writer(&mut writer, None).await.map(|()| writer) }
        });
        queue.send(b"last words").await.unwrap();
        queue.detach();

        // Redundant cleanup must not change the writer's handover into a shutdown.
        queue.close();
        queue.seal();

        assert!(queue.is_closed());
        assert_eq!(
            queue.send(b"late").await.unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        let mut writer = task.await.unwrap().unwrap();
        // The writer is still usable: it was not shut down.
        writer.write_all(b" and more").await.unwrap();
        drop(writer);
        let mut received = String::new();
        reader.read_to_string(&mut received).await.unwrap();
        assert_eq!(received, "last words and more");
    }

    #[tokio::test]
    async fn send_with_encodes_into_the_queue() {
        let (writer, mut reader) = tokio::io::duplex(1024);
        let queue = Arc::new(SendQueue::new(1024));
        let task = tokio::spawn({
            let queue = queue.clone();
            async move { queue.run_writer(writer, None).await }
        });
        queue
            .send_with(|buf| {
                buf.extend_from_slice(b"one ");
                Ok::<_, io::Error>(())
            })
            .await
            .unwrap();
        // A failing writer leaves nothing behind.
        let error = queue
            .send_with(|buf| {
                buf.extend_from_slice(b"garbage");
                Err(io::Error::other("encoding failed"))
            })
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "encoding failed");
        queue
            .try_send_with(|buf| {
                buf.extend_from_slice(b"two");
                Ok::<_, io::Error>(())
            })
            .unwrap();
        queue.close();
        task.await.unwrap().unwrap();
        let mut received = String::new();
        reader.read_to_string(&mut received).await.unwrap();
        assert_eq!(received, "one two");
        assert_eq!(
            queue
                .send_with(|_| Ok::<_, io::Error>(()))
                .await
                .unwrap_err()
                .kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[test]
    fn a_panicking_writer_leaves_the_queue_usable() {
        let queue = SendQueue::new(1024);
        queue.try_send(b"kept ").unwrap();
        let panicked = std::panic::catch_unwind(AssertUnwindSafe(|| {
            queue.try_send_with(|buf| {
                buf.extend_from_slice(b"partial");
                panic!("boom");
                #[allow(unreachable_code)]
                Ok::<_, io::Error>(())
            })
        }));
        assert!(panicked.is_err());
        // The lock is not poisoned and the partial data is gone.
        queue.try_send(b"after").unwrap();
        let state = queue.state.lock().unwrap();
        assert_eq!(&state.pending[..], b"kept after");
    }

    #[test]
    fn try_send_with_does_not_call_the_writer_without_room() {
        let queue = SendQueue::new(8);
        queue.try_send(b"12345678").unwrap();
        let mut called = false;
        let error = queue
            .try_send_with(|_| {
                called = true;
                Ok::<_, io::Error>(())
            })
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WouldBlock);
        assert!(!called);
    }

    #[test]
    fn try_send_never_waits() {
        let queue = SendQueue::new(8);
        queue.try_send(b"12345678").unwrap();
        assert_eq!(
            queue.try_send(b"x").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        queue.close();
        assert_eq!(
            queue.try_send(b"x").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[tokio::test]
    async fn nothing_follows_the_last_data() {
        let (writer, mut reader) = tokio::io::duplex(1024);
        let queue = Arc::new(SendQueue::new(1024));
        let task = tokio::spawn({
            let queue = queue.clone();
            async move { queue.run_writer(writer, None).await }
        });
        queue.send(b"data ").await.unwrap();
        queue.send_last(b"bye").unwrap();
        for late in [queue.send(b"late").await, queue.send_last(b"again")] {
            assert_eq!(late.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        }
        // The writer keeps running until the queue is closed.
        let mut received = [0; 8];
        reader.read_exact(&mut received).await.unwrap();
        assert_eq!(&received, b"data bye");
        assert!(!task.is_finished());
        queue.close();
        task.await.unwrap().unwrap();
    }

    #[test]
    fn sealing_wakes_all_senders_waiting_for_room() {
        use std::{
            sync::atomic::AtomicUsize,
            task::{Context, Wake, Waker},
        };

        struct Wakes(AtomicUsize);

        impl Wake for Wakes {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let queue = SendQueue::new(1);
        queue.try_send(b"full").unwrap();
        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        let first = std::pin::pin!(queue.send(b"one"));
        let second = std::pin::pin!(queue.send(b"two"));
        assert!(first.poll(&mut cx).is_pending());
        assert!(second.poll(&mut cx).is_pending());

        queue.seal();

        assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
        assert!(!queue.is_closed());
        assert_eq!(
            queue.send_last(b"late").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    /// Fails every write and records whether it was shut down.
    struct Broken(Arc<std::sync::atomic::AtomicBool>, bool);

    impl AsyncWrite for Broken {
        fn poll_write(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
            _buf: &[u8],
        ) -> std::task::Poll<io::Result<usize>> {
            std::task::Poll::Ready(Err(io::ErrorKind::ConnectionReset.into()))
        }

        fn poll_flush(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            std::task::Poll::Ready(Ok(()))
        }

        fn poll_shutdown(
            self: std::pin::Pin<&mut Self>,
            _cx: &mut std::task::Context<'_>,
        ) -> std::task::Poll<io::Result<()>> {
            self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            if self.1 {
                std::task::Poll::Pending
            } else {
                std::task::Poll::Ready(Ok(()))
            }
        }
    }

    #[tokio::test]
    async fn a_failed_write_still_shuts_the_writer_down() {
        let shut_down = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let queue = SendQueue::new(1024);
        queue.send(b"data").await.unwrap();
        let error = queue
            .run_writer(Broken(shut_down.clone(), false), None)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
        assert!(shut_down.load(std::sync::atomic::Ordering::SeqCst));
        assert!(queue.is_closed());
    }

    #[tokio::test]
    async fn a_failed_write_does_not_wait_for_transport_shutdown() {
        for send_timeout in [None, Some(Duration::from_secs(60))] {
            let attempted = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let queue = SendQueue::new(1024);
            queue.send(b"data").await.unwrap();
            let error = tokio::time::timeout(
                Duration::from_millis(100),
                queue.run_writer(Broken(attempted.clone(), true), send_timeout),
            )
            .await
            .expect("transport shutdown must not delay a write error")
            .unwrap_err();
            assert_eq!(error.kind(), io::ErrorKind::ConnectionReset);
            assert!(attempted.load(std::sync::atomic::Ordering::SeqCst));
            assert!(queue.is_closed());
        }
    }

    #[tokio::test]
    async fn times_out_when_the_peer_stops_reading() {
        let (writer, _reader) = tokio::io::duplex(16);
        let queue = Arc::new(SendQueue::new(1024));
        let task = tokio::spawn({
            let queue = queue.clone();
            async move {
                queue
                    .run_writer(writer, Some(Duration::from_millis(100)))
                    .await
            }
        });
        queue.send(&[b'x'; 256]).await.unwrap();
        let error = task.await.unwrap().unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        assert!(queue.is_closed());
    }
}
