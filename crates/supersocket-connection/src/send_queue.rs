use std::{
    cell::{Cell, RefCell},
    fmt,
    future::{Future, poll_fn},
    io,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::Pin,
    sync::{
        Mutex,
        atomic::{AtomicBool, AtomicU8, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

use bytes::{Buf, BufMut, BytesMut};
use tokio::{
    io::AsyncWrite,
    sync::{Notify, watch},
    task::coop::{Unconstrained, unconstrained},
    time::{Instant, Sleep},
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
pub struct SendQueue<T = ()> {
    state: Mutex<State>,
    /// Closing or handing over from inside an encoder must not lock the queue again.
    status: AtomicU8,
    has_pending: AtomicBool,
    inline_active: AtomicBool,
    drained: Notify,
    limit: usize,
    live: Option<Box<LiveLimits<T>>>,
}

struct LiveLimits<T> {
    options: watch::Receiver<T>,
    limits: fn(&T) -> (usize, Option<Duration>),
}

#[derive(Default)]
struct State {
    pending: BytesMut,
    /// Bytes the writer took and is still writing.
    in_flight: usize,
    /// Whether an external encoder callback touched `pending` in the current batch.
    used_encoder: bool,
    // Only packet transports need boundary metadata. Keep the stream queue compact.
    packets: Option<Box<Packets>>,
    writer_waker: Option<Waker>,
}

struct Packets {
    max: usize,
    // The end of the final packet is the batch length. A single packet needs no index.
    ends: Vec<usize>,
}

impl Packets {
    fn record_boundary(&mut self, before: usize) {
        if before != 0 {
            self.ends.push(before);
        }
    }

    fn check(&self, size: usize) -> io::Result<()> {
        if size > self.max {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "datagram exceeds the send limit",
            ));
        }
        Ok(())
    }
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

thread_local! {
    static BATCH_POOL: Cell<Option<BytesMut>> = const { Cell::new(None) };
    static ENCODING_QUEUE: RefCell<EncodingStack> = const { RefCell::new(EncodingStack::new()) };
}

struct EncodingStack {
    inline: [usize; 4],
    len: usize,
    overflow: Vec<usize>,
}

impl EncodingStack {
    const fn new() -> Self {
        Self {
            inline: [0; 4],
            len: 0,
            overflow: Vec::new(),
        }
    }

    fn push(&mut self, addr: usize) {
        if self.len < self.inline.len() {
            self.inline[self.len] = addr;
        } else {
            self.overflow.push(addr);
        }

        self.len += 1;
    }

    fn pop(&mut self) {
        self.len -= 1;
        if self.len >= self.inline.len() {
            self.overflow.pop();
        }
    }

    fn contains(&self, addr: usize) -> bool {
        let inline_len = self.len.min(self.inline.len());
        self.inline[..inline_len].contains(&addr) || self.overflow.contains(&addr)
    }
}

struct EncodingGuard;

impl EncodingGuard {
    fn enter<T>(queue: &SendQueue<T>) -> Self {
        let addr = std::ptr::from_ref(queue) as usize;
        ENCODING_QUEUE.with(|stack| stack.borrow_mut().push(addr));
        Self
    }
}

impl Drop for EncodingGuard {
    fn drop(&mut self) {
        ENCODING_QUEUE.with(|stack| stack.borrow_mut().pop());
    }
}

fn take_batch_buf(target: usize) -> BytesMut {
    if target == 0 {
        return BytesMut::new();
    }

    if target <= BATCH_CAPACITY {
        if let Some(pooled) = BATCH_POOL.take() {
            if pooled.capacity() >= target {
                return pooled;
            }
        }
    }

    BytesMut::with_capacity(target)
}

#[inline]
fn return_clean_batch_buf(mut buf: BytesMut) {
    buf.clear();
    if buf.capacity() == BATCH_CAPACITY {
        BATCH_POOL.set(Some(buf));
    }
}

fn put_batch_buf(mut buf: BytesMut, used_encoder: bool) {
    if !used_encoder {
        return_clean_batch_buf(buf);
        return;
    }

    buf.clear();
    if buf.capacity() > BATCH_CAPACITY {
        return;
    }

    if buf.capacity() > 0 {
        buf.put_u8(0);
        buf.advance(1);
    }

    if !buf.try_reclaim(BATCH_CAPACITY + 1)
        && buf.try_reclaim(BATCH_CAPACITY)
        && buf.capacity() == BATCH_CAPACITY
    {
        BATCH_POOL.set(Some(buf));
    }
}

impl SendQueue {
    /// A queue whose [`send`](Self::send) waits once `limit` bytes are waiting to be written or
    /// being written. A send is accepted whenever nothing is, so a limit of zero sends one piece
    /// at a time.
    pub fn new(limit: usize) -> Self {
        Self {
            state: Mutex::default(),
            status: AtomicU8::new(OPEN),
            has_pending: AtomicBool::new(false),
            inline_active: AtomicBool::new(false),
            drained: Notify::new(),
            limit,
            live: None,
        }
    }

    /// A queue that writes every nonempty send in a single transport write.
    /// Applies the byte backpressure limit across all packets. Oversized packets fail
    /// with [`InvalidInput`](io::ErrorKind::InvalidInput) before being queued. The
    /// transport must accept the entire packet or fail, never a partial write.
    pub fn datagrams(limit: usize, max_size: usize) -> Self {
        let mut queue = Self::new(limit);
        queue.state.get_mut().unwrap().packets = Some(Box::new(Packets {
            max: max_size,
            ends: Vec::new(),
        }));
        queue
    }

    /// Uses the latest watched buffer limit for each enqueue and timeout for each batch,
    /// including partially written batches. A changed timeout is relative to the original
    /// write start. If the channel closes, the last settings remain in effect.
    /// Without a receiver the original limit and the writer's timeout apply.
    pub fn with_limits<T: Clone + Send + Sync>(
        self,
        options: Option<watch::Receiver<T>>,
        limits: fn(&T) -> (usize, Option<Duration>),
    ) -> SendQueue<T> {
        SendQueue {
            state: self.state,
            status: self.status,
            has_pending: self.has_pending,
            inline_active: self.inline_active,
            drained: self.drained,
            limit: self.limit,
            live: options.map(|options| Box::new(LiveLimits { options, limits })),
        }
    }
}

impl<T> SendQueue<T> {
    #[inline]
    fn check_open(&self) -> io::Result<()> {
        if self.status.load(Ordering::Acquire) != OPEN {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }

    #[inline]
    fn is_full(state: &State, limit: usize) -> bool {
        // A peer that stopped reading leaves a batch in flight for good.
        let waiting = state.pending.len() + state.in_flight;
        waiting != 0 && waiting >= limit
    }

    #[inline]
    fn buffer_limit(&self) -> usize {
        let Some(live) = &self.live else {
            return self.limit;
        };

        (live.limits)(&live.options.borrow()).0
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

    /// Runs `write` on the send buffer when there is room, taking it out of `write`; `Ok(false)`
    /// means the limit is reached and `write` was left untouched. What `write` appended before
    /// failing or panicking is removed again, and a panic continues unwinding once the queue is
    /// unlocked, so that it cannot poison the lock.
    fn enqueue_with<E: From<io::Error>>(
        &self,
        write: &mut Option<impl FnOnce(&mut BytesMut) -> Result<(), E>>,
    ) -> Result<bool, E> {
        let limit = self.buffer_limit();
        let mut state = self.state.lock().unwrap();
        self.check_open()?;
        if Self::is_full(&state, limit) {
            return Ok(false);
        }

        let target = BATCH_CAPACITY.min(limit);
        if state.pending.capacity() == 0 && target > 0 {
            state.pending = take_batch_buf(target);
        }

        state.used_encoder = true;
        let before = state.pending.len();
        let write = write.take().expect("the writer is used once");
        let result = if state.packets.is_some() {
            // Isolate the encoder so it cannot alter earlier packets even on failure.
            if before != 0 && before == state.pending.capacity() {
                state.pending.reserve(target);
            }

            let mut packet = state.pending.split_off(before);
            let result = {
                let _guard = EncodingGuard::enter(self);
                catch_unwind(AssertUnwindSafe(|| write(&mut packet)))
            };

            match result {
                Ok(Ok(())) => {
                    let check = if packet.is_empty() {
                        Ok(())
                    } else {
                        state.packets.as_ref().unwrap().check(packet.len())
                    };

                    match check {
                        Ok(()) => {
                            if !packet.is_empty() {
                                state.packets.as_mut().unwrap().record_boundary(before);
                            }

                            // Rejoin spare capacity even when the encoder wrote nothing.
                            state.pending.unsplit(packet);
                            Ok(Ok(()))
                        }
                        Err(err) => Ok(Err(err.into())),
                    }
                }
                other => other,
            }
        } else {
            let _guard = EncodingGuard::enter(self);
            catch_unwind(AssertUnwindSafe(|| write(&mut state.pending)))
        };

        if !matches!(result, Ok(Ok(()))) {
            state.pending.truncate(before);
        }

        let first = before == 0 && !state.pending.is_empty();
        if state.pending.is_empty() {
            state.used_encoder = false;
            let empty = std::mem::take(&mut state.pending);
            put_batch_buf(empty, true);
        } else if first {
            self.has_pending.store(true, Ordering::SeqCst);
        }

        let should_wake = self.is_closed() || (first && !self.inline_active.load(Ordering::SeqCst));
        let waker = if should_wake {
            state.writer_waker.take()
        } else {
            None
        };
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }

        match result {
            Ok(result) => result.map(|()| true),
            Err(panic) => resume_unwind(panic),
        }
    }

    /// Queues `parts` when there is room; `Ok(false)` means the limit is reached.
    fn enqueue(&self, parts: &[&[u8]]) -> io::Result<bool> {
        let limit = self.buffer_limit();
        let mut state = self.state.lock().unwrap();
        self.check_open()?;
        let size: usize = parts.iter().map(|part| part.len()).sum();
        if let Some(packets) = &state.packets {
            packets.check(size)?;
        }
        if Self::is_full(&state, limit) {
            return Ok(false);
        }
        if size == 0 {
            return Ok(true);
        }

        let before = state.pending.len();
        if let Some(packets) = &mut state.packets {
            packets.record_boundary(before);
        }
        let first = before == 0;
        if state.pending.capacity() == 0 {
            // The writer took the previous batch, so this starts a new one. Give it room for a
            // batch of small messages at once instead of growing a few bytes at a time; the
            // buffer is recycled once written.
            state.pending = take_batch_buf(size.max(BATCH_CAPACITY.min(limit)));
        } else {
            state.pending.reserve(size);
        }

        for part in parts {
            state.pending.extend_from_slice(part);
        }

        if first {
            self.has_pending.store(true, Ordering::SeqCst);
        }

        // Only the transition from empty to nonempty needs to wake the single writer, and an
        // inline task polling its own handler drains the queue before yielding.
        let should_wake = self.is_closed() || (first && !self.inline_active.load(Ordering::SeqCst));
        let waker = if should_wake {
            state.writer_waker.take()
        } else {
            None
        };
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }

        Ok(true)
    }

    /// Queues `data` as the last data to send, without waiting for room: every later send fails,
    /// while the writer still writes what is queued and runs until the queue is closed. For a
    /// goodbye message that nothing may follow, such as a WebSocket close frame. Fails with
    /// [`ErrorKind::BrokenPipe`](io::ErrorKind::BrokenPipe) once the queue is closed or the last
    /// data was already queued.
    pub fn send_last(&self, data: &[u8]) -> io::Result<()> {
        self.enqueue_last(Some(data.len()), |buf| {
            buf.extend_from_slice(data);
            Ok(())
        })
    }

    /// Like [`send_last`](Self::send_last), encoding the last message in queue order.
    /// Only calls `write` on an open queue, under the same lock as [`send_with`](Self::send_with).
    /// An error or panic in the encoder leaves earlier messages and the open state intact.
    pub fn send_last_with(
        &self,
        write: impl FnOnce(&mut BytesMut) -> io::Result<()>,
    ) -> io::Result<()> {
        self.enqueue_last(None, write)
    }

    fn enqueue_last(
        &self,
        size: Option<usize>,
        write: impl FnOnce(&mut BytesMut) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut state = self.state.lock().unwrap();
        self.check_open()?;
        if let (Some(packets), Some(size)) = (&state.packets, size) {
            packets.check(size)?;
        }

        state.used_encoder = true;
        let before = state.pending.len();
        let mut packet = state.pending.split_off(before);
        let outcome = {
            let _guard = EncodingGuard::enter(self);
            catch_unwind(AssertUnwindSafe(|| write(&mut packet)))
        };

        let check = match outcome {
            Ok(Ok(())) => match (&state.packets, size) {
                (Some(packets), None) => packets.check(packet.len()),
                _ => Ok(()),
            },
            Ok(Err(err)) => Err(err),
            Err(panic) => {
                let waker = if self.is_closed() {
                    state.writer_waker.take()
                } else {
                    None
                };
                drop(state);
                if let Some(waker) = waker {
                    waker.wake();
                }

                resume_unwind(panic);
            }
        };
        if let Err(err) = check {
            let waker = if self.is_closed() {
                state.writer_waker.take()
            } else {
                None
            };
            drop(state);
            if let Some(waker) = waker {
                waker.wake();
            }

            return Err(err);
        }

        // Admission under the queue lock already excluded other encoders.
        // A concurrent close may advance the status, but must still drain this write.
        self.status.fetch_max(SEALED, Ordering::AcqRel);

        if !packet.is_empty() {
            if let Some(packets) = &mut state.packets {
                packets.record_boundary(before);
            }

            state.pending.unsplit(packet);
            self.has_pending.store(true, Ordering::SeqCst);
        } else {
            drop(packet);
            if state.pending.is_empty() {
                state.used_encoder = false;
                let empty = std::mem::take(&mut state.pending);
                put_batch_buf(empty, true);
            }
        }

        let waker = if !state.pending.is_empty() || self.is_closed() {
            state.writer_waker.take()
        } else {
            None
        };
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }

        self.drained.notify_waiters();
        Ok(())
    }

    fn is_encoding(&self) -> bool {
        let addr = std::ptr::from_ref(self) as usize;
        ENCODING_QUEUE.with(|stack| stack.borrow().contains(addr))
    }

    fn wake_writer(&self) {
        if !self.is_encoding() {
            let waker = self.state.lock().unwrap().writer_waker.take();
            if let Some(waker) = waker {
                waker.wake();
            }
        }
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
        self.status.fetch_max(CLOSED, Ordering::AcqRel);
        self.wake_writer();
        self.drained.notify_waiters();
    }

    /// Stops accepting data like [`close`](Self::close), but the writer leaves the transport
    /// open once it has written what is queued, for a connection that is taken over.
    pub fn detach(&self) {
        self.status.store(DETACHED, Ordering::Release);
        self.wake_writer();
        self.drained.notify_waiters();
    }

    /// Whether the queue has been closed.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.status.load(Ordering::Acquire) >= CLOSED
    }

    /// Whether data is currently queued and waiting for the writer to take it.
    #[inline]
    pub fn has_pending(&self) -> bool {
        self.has_pending.load(Ordering::SeqCst)
    }

    /// Creates a [`QueueWriter`] that drives this queue's writes to `writer`.
    ///
    /// Unlike [`run_writer`](Self::run_writer), `QueueWriter` is [`Unpin`] whenever `W` is
    /// [`Unpin`] and can be polled inline from the connection's own task with
    /// [`QueueWriter::poll_drain`].
    pub fn writer<W: AsyncWrite + Unpin>(
        &self,
        writer: W,
        send_timeout: Option<Duration>,
    ) -> QueueWriter<'_, W, T> {
        QueueWriter {
            queue: self,
            writer: Some(writer),
            send_timeout,
            batch: None,
            timer: None,
            shutting_down: false,
            finished: false,
        }
    }

    /// Writes queued data to `writer` until the queue is closed and empty, then shuts `writer`
    /// down, unless the queue was [detached](Self::detach). A batch that cannot be written at
    /// once must finish within `send_timeout` of that first attempt, or the writer fails with
    /// [`ErrorKind::TimedOut`](io::ErrorKind::TimedOut). The queue is closed when this returns,
    /// whether it succeeded or not.
    ///
    /// Each written batch is recycled or freed, so an idle connection holds no send buffer.
    pub async fn run_writer<W: AsyncWrite + Unpin>(
        &self,
        writer: W,
        send_timeout: Option<Duration>,
    ) -> io::Result<()>
    where
        T: Clone + Send + Sync,
    {
        let mut writer = self.writer(writer, send_timeout);
        writer.finish().await
    }
}

/// State machine that drains batches from a [`SendQueue`] into an [`AsyncWrite`] transport.
///
/// Created by [`SendQueue::writer`]. It is [`Unpin`] whenever `W` is [`Unpin`], so a connection
/// task can keep one alongside its [`PackageReader`](crate::PackageReader) and drain outbound
/// responses inline with [`poll_drain`](Self::poll_drain) instead of spawning a dedicated writer
/// task.
pub struct QueueWriter<'a, W, T = ()> {
    queue: &'a SendQueue<T>,
    writer: Option<W>,
    send_timeout: Option<Duration>,
    batch: Option<InFlight>,
    timer: Option<BatchTimer<'a>>,
    shutting_down: bool,
    finished: bool,
}

enum BatchTimer<'a> {
    Fixed(Pin<Box<Unconstrained<Sleep>>>),
    Live(Pin<Box<dyn Future<Output = ()> + Send + 'a>>),
}

struct InFlight {
    chunk: BytesMut,
    ends: Option<Vec<usize>>,
    position: usize,
    index: usize,
    used_encoder: bool,
}

impl<W, T> QueueWriter<'_, W, T> {
    /// Whether this writer has an in-flight batch, pending queued bytes, or a close/shutdown
    /// transition left to drive via [`poll_drain`](Self::poll_drain).
    #[inline]
    pub fn has_work(&self) -> bool {
        !self.finished
            && (self.batch.is_some()
                || self.shutting_down
                || self.queue.has_pending()
                || self.queue.is_closed())
    }

    /// Whether this writer has completed (after draining and shutting down, detaching, or failing
    /// on an I/O error).
    #[inline]
    pub fn is_finished(&self) -> bool {
        self.finished
    }

    /// Marks the task driving this writer as actively polling its read or handler phase until the
    /// returned guard is dropped, after which it must call [`poll_drain`](Self::poll_drain) before
    /// yielding.
    ///
    /// While the guard is alive, [`SendQueue::send`] and [`SendQueue::try_send`] skip waking the
    /// registered writer [`Waker`], avoiding redundant self-wakes on inline request-response
    /// paths. [`SendQueue::send_last`] (when non-empty), [`SendQueue::close`] and
    /// [`SendQueue::detach`] always wake the writer regardless of this guard.
    #[inline]
    pub fn enter_inline(&mut self) -> InlineSendGuard<'_> {
        self.queue.inline_active.store(true, Ordering::Release);
        InlineSendGuard {
            has_pending: &self.queue.has_pending,
            inline_active: &self.queue.inline_active,
        }
    }

    /// Consumes this writer and returns the underlying transport, or `None` if a write, flush,
    /// timeout or shutdown error already dropped it.
    pub fn into_inner(mut self) -> Option<W> {
        self.writer.take()
    }
}

/// RAII guard returned by [`QueueWriter::enter_inline`] that suppresses self-wakeups while an
/// inline connection task polls its reader or package handler and restores wakeups on drop.
pub struct InlineSendGuard<'a> {
    has_pending: &'a AtomicBool,
    inline_active: &'a AtomicBool,
}

impl Drop for InlineSendGuard<'_> {
    #[inline]
    fn drop(&mut self) {
        if self.has_pending.load(Ordering::Relaxed) {
            self.inline_active.store(false, Ordering::Release);
        } else {
            self.inline_active.store(false, Ordering::SeqCst);
        }
    }
}

impl<W: AsyncWrite + Unpin, T: Clone + Send + Sync> QueueWriter<'_, W, T> {
    /// Polls writing and flushing all currently queued batches to the underlying transport.
    ///
    /// Returns `Poll::Pending` either when the transport blocks on I/O (arming `send_timeout` if
    /// configured) or when the queue is still open and empty (after registering `cx.waker()` so
    /// off-task senders wake the task). Once the queue is closed and all batches are flushed,
    /// shuts down the transport (unless [detached](SendQueue::detach)) and returns
    /// `Poll::Ready(Ok(()))`.
    pub fn poll_drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.finished {
            return Poll::Ready(Ok(()));
        }

        loop {
            if self.shutting_down {
                let writer = self
                    .writer
                    .as_mut()
                    .expect("writer is present until finished");
                return match Pin::new(writer).poll_shutdown(cx) {
                    Poll::Pending => Poll::Pending,
                    Poll::Ready(Ok(())) => {
                        self.finished = true;
                        Poll::Ready(Ok(()))
                    }
                    Poll::Ready(Err(err)) => {
                        self.writer = None;
                        self.finished = true;
                        Poll::Ready(Err(err))
                    }
                };
            }

            if self.batch.is_none() {
                let limit = self.queue.buffer_limit();
                let mut state = self.queue.state.lock().unwrap();

                // A limit change can race a batch finishing, so live queues also wake
                // senders that observed a different limit while the batch was in flight.
                let completed = state.in_flight != 0;
                let was_full = SendQueue::<T>::is_full(&state, limit);
                state.in_flight = 0;
                let wake_senders = (completed && self.queue.live.is_some())
                    || (was_full && !SendQueue::<T>::is_full(&state, limit));
                if !state.pending.is_empty() {
                    let ends = state
                        .packets
                        .as_mut()
                        .map(|packets| std::mem::take(&mut packets.ends));
                    let chunk = std::mem::take(&mut state.pending);
                    let used_encoder = std::mem::replace(&mut state.used_encoder, false);
                    state.in_flight = chunk.len();
                    // Both clearing `has_pending` here and setting it (`SeqCst`) in `enqueue*`
                    // hold `self.queue.state`, fixing its modification order for `InlineSendGuard`.
                    self.queue.has_pending.store(false, Ordering::Release);
                    drop(state);
                    if wake_senders {
                        self.queue.drained.notify_waiters();
                    }

                    self.batch = Some(InFlight {
                        chunk,
                        ends,
                        position: 0,
                        index: 0,
                        used_encoder,
                    });
                } else if self.queue.is_closed() {
                    drop(state);
                    if wake_senders {
                        self.queue.drained.notify_waiters();
                    }

                    if self.queue.status.load(Ordering::Acquire) == DETACHED {
                        self.finished = true;
                        return Poll::Ready(Ok(()));
                    }

                    self.shutting_down = true;
                    continue;
                } else {
                    if !state
                        .writer_waker
                        .as_ref()
                        .is_some_and(|w| w.will_wake(cx.waker()))
                    {
                        state.writer_waker = Some(cx.waker().clone());
                    }

                    drop(state);
                    if wake_senders {
                        self.queue.drained.notify_waiters();
                    }

                    return Poll::Pending;
                }
            }

            let batch = self.batch.as_mut().expect("batch is in flight");
            let writer = self
                .writer
                .as_mut()
                .expect("writer is present until finished");
            while batch.position < batch.chunk.len() {
                let end = batch
                    .ends
                    .as_ref()
                    .and_then(|ends| ends.get(batch.index))
                    .copied()
                    .unwrap_or(batch.chunk.len());
                match Pin::new(&mut *writer).poll_write(cx, &batch.chunk[batch.position..end]) {
                    Poll::Ready(Ok(size)) => {
                        if size == 0 || (batch.ends.is_some() && size != end - batch.position) {
                            return self.fail_write(cx, io::ErrorKind::WriteZero.into());
                        }

                        batch.position += size;
                        batch.index += 1;
                    }
                    Poll::Ready(Err(err)) => return self.fail_write(cx, err),
                    Poll::Pending => return self.poll_timeout(cx),
                }
            }

            match Pin::new(writer).poll_flush(cx) {
                Poll::Ready(Ok(())) => {
                    self.timer = None;
                    if let Some(done) = self.batch.take() {
                        put_batch_buf(done.chunk, done.used_encoder);
                    }
                }
                Poll::Ready(Err(err)) => return self.fail_write(cx, err),
                Poll::Pending => return self.poll_timeout(cx),
            }
        }
    }

    /// Drives [`poll_drain`](Self::poll_drain) until the queue is closed and completely drained
    /// (or an I/O error occurs).
    pub async fn finish(&mut self) -> io::Result<()> {
        poll_fn(|cx| self.poll_drain(cx)).await
    }

    /// Arms the lazy per-batch timer only once a write or flush has to wait, and polls it outside
    /// Tokio's coop budget so a write that consumes the budget on every poll still times out.
    fn poll_timeout(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if let Some(live) = &self.queue.live {
            let timer = self.timer.get_or_insert_with(|| {
                BatchTimer::Live(Box::pin(unconstrained(wait_live_timeout(
                    &self.queue.drained,
                    Instant::now(),
                    live.options.clone(),
                    live.limits,
                ))))
            });
            let BatchTimer::Live(timer) = timer else {
                unreachable!("live queue always uses live timer");
            };
            if timer.as_mut().poll(cx).is_ready() {
                return self.fail_write(cx, io::ErrorKind::TimedOut.into());
            }

            return Poll::Pending;
        }

        if let Some(limit) = self.send_timeout {
            let timer = self.timer.get_or_insert_with(|| {
                BatchTimer::Fixed(Box::pin(unconstrained(tokio::time::sleep(limit))))
            });
            let BatchTimer::Fixed(timer) = timer else {
                unreachable!("static queue always uses fixed timer");
            };
            if timer.as_mut().poll(cx).is_ready() {
                return self.fail_write(cx, io::ErrorKind::TimedOut.into());
            }
        }

        Poll::Pending
    }

    fn fail_write(&mut self, cx: &mut Context<'_>, err: io::Error) -> Poll<io::Result<()>> {
        self.timer = None;
        if let Some(done) = self.batch.take() {
            put_batch_buf(done.chunk, done.used_encoder);
        }

        self.queue.state.lock().unwrap().in_flight = 0;
        self.queue.close();
        if let Some(mut writer) = self.writer.take() {
            // Make one best-effort shutdown attempt, without delaying the error that tells
            // the owner to close the connection. A failed transport may never finish it.
            let _ = Pin::new(&mut writer).poll_shutdown(cx);
        }

        self.finished = true;
        Poll::Ready(Err(err))
    }
}

// Poll only while the current write is stalled. The write future and its partial
// progress survive every policy change. No watch guard crosses an await or wake.
async fn wait_live_timeout<T: Clone>(
    drained: &Notify,
    started: Instant,
    mut options: watch::Receiver<T>,
    limits: fn(&T) -> (usize, Option<Duration>),
) {
    loop {
        let snapshot = options.borrow_and_update().clone();
        let deadline = limits(&snapshot)
            .1
            .and_then(|limit| started.checked_add(limit));
        drained.notify_waiters();

        let changed = match deadline {
            Some(end) if end <= Instant::now() => return,
            Some(end) => {
                let Ok(result) = tokio::time::timeout_at(end, options.changed()).await else {
                    return;
                };
                result
            }
            None => options.changed().await,
        };
        if changed.is_err() {
            return match deadline {
                Some(end) => tokio::time::sleep_until(end).await,
                None => std::future::pending().await,
            };
        }
    }
}

impl<W, T> Drop for QueueWriter<'_, W, T> {
    fn drop(&mut self) {
        self.queue.inline_active.store(false, Ordering::SeqCst);
        if let Some(done) = self.batch.take() {
            put_batch_buf(done.chunk, done.used_encoder);
            if let Ok(mut state) = self.queue.state.lock() {
                let wake_senders = state.in_flight != 0;
                state.in_flight = 0;
                drop(state);
                if wake_senders {
                    self.queue.drained.notify_waiters();
                }
            }
        }
    }
}

impl<W, T: Clone> fmt::Debug for QueueWriter<'_, W, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("QueueWriter")
            .field("queue", &self.queue)
            .field(
                "in_flight",
                &self.batch.as_ref().map(|b| b.chunk.len() - b.position),
            )
            .field("shutting_down", &self.shutting_down)
            .field("finished", &self.finished)
            .finish_non_exhaustive()
    }
}

impl<T: Clone> fmt::Debug for SendQueue<T> {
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
            .field("limit", &self.buffer_limit())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    use super::*;

    #[tokio::test]
    async fn changing_send_limits_preserves_partial_writes_and_wakes_senders() {
        let (updates, limits) = watch::channel((1, Some(Duration::from_secs(2))));
        let queue = Arc::new(SendQueue::new(1).with_limits(Some(limits), |limits| *limits));
        let (writer, mut reader) = tokio::io::duplex(1);
        let task = tokio::spawn({
            let queue = queue.clone();
            async move { queue.run_writer(writer, None).await }
        });
        queue.send(b"abc").await.unwrap();
        assert_eq!(reader.read_u8().await.unwrap(), b'a');
        let (blocked, waiting) = tokio::sync::oneshot::channel();
        let sending = tokio::spawn({
            let queue = queue.clone();
            async move {
                let mut send = std::pin::pin!(queue.send_with::<io::Error>(|buf| {
                    buf.extend_from_slice(b"d");
                    Ok(())
                }));
                tokio::select! {
                    biased;
                    result = &mut send => panic!("send should be blocked: {result:?}"),
                    () = std::future::ready(()) => blocked.send(()).unwrap(),
                }

                send.await.unwrap();
            }
        });
        waiting.await.unwrap();

        updates.send_replace((32, None));
        tokio::time::timeout(Duration::from_secs(1), sending)
            .await
            .unwrap()
            .unwrap();
        updates.send_replace((0, None));
        assert_eq!(
            queue.try_send(b"x").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        queue.close();

        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes).await.unwrap();
        task.await.unwrap().unwrap();
        assert_eq!(bytes, b"bcd");
    }

    #[tokio::test]
    async fn a_dropped_watch_keeps_its_last_timeout_even_when_disabled() {
        for disable in [false, true] {
            let (updates, limits) = watch::channel(Some(Duration::from_millis(25)));
            let queue = SendQueue::new(1).with_limits(Some(limits), |timeout| (1, *timeout));
            let (writer, mut reader) = tokio::io::duplex(1);
            queue.send(b"ab").await.unwrap();
            queue.close();
            let mut writing = std::pin::pin!(queue.run_writer(writer, None));
            tokio::select! {
                biased;
                result = &mut writing => panic!("write should be stalled: {result:?}"),
                () = std::future::ready(()) => {}
            }

            if disable {
                updates.send_replace(None);
            }

            drop(updates);
            let result = tokio::time::timeout(Duration::from_millis(100), &mut writing).await;
            if !disable {
                assert_eq!(result.unwrap().unwrap_err().kind(), io::ErrorKind::TimedOut);
                continue;
            }

            assert!(result.is_err());
            assert_eq!(reader.read_u8().await.unwrap(), b'a');
            writing.await.unwrap();
            assert_eq!(reader.read_u8().await.unwrap(), b'b');
        }
    }

    #[tokio::test]
    async fn admitted_final_encoder_can_close_the_queue_and_still_drain_its_message() {
        let queue = SendQueue::new(8);
        queue.try_send(b"hello").unwrap();
        queue
            .send_last_with(|buf| {
                buf.extend_from_slice(b"bye");
                queue.seal();
                queue.close();
                Ok(())
            })
            .unwrap();
        assert!(queue.is_closed());
        let mut bytes = Vec::new();
        queue.run_writer(&mut bytes, None).await.unwrap();
        assert_eq!(bytes, b"hellobye");
    }

    #[test]
    fn failed_final_encoders_leave_the_previous_batch_open_and_intact() {
        let queue = SendQueue::datagrams(1, 2);
        queue.try_send(b"A").unwrap();
        let rejected = queue.send_last_with(|buf| {
            buf.extend_from_slice(b"bad");
            Ok(())
        });
        assert_eq!(rejected.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert!(
            queue
                .send_last_with(|_| Err(io::ErrorKind::InvalidData.into()))
                .is_err()
        );
        let panicked = catch_unwind(AssertUnwindSafe(|| {
            queue.send_last_with(|_| panic!("bad encoder"))
        }));
        assert!(panicked.is_err());
        queue
            .send_last_with(|buf| {
                buf.extend_from_slice(b"B");
                Ok(())
            })
            .unwrap();
        let state = queue.state.lock().unwrap();
        assert_eq!(&state.pending[..], b"AB");
        assert_eq!(state.packets.as_ref().unwrap().ends, [1]);
    }

    #[tokio::test]
    async fn datagrams_check_state_then_size_before_waiting_for_room() {
        let queue = SendQueue::datagrams(1, 2);
        queue.try_send(b"a").unwrap();
        assert_eq!(
            queue.try_send(b"bad").unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        let rejected =
            tokio::time::timeout(Duration::from_secs(1), queue.send_vectored(&[b"ab", b"c"]))
                .await
                .unwrap();
        assert_eq!(rejected.unwrap_err().kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            queue.try_send(b"b").unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );
        queue.send_last(b"x").unwrap();
        assert_eq!(
            queue.send_last(b"bad").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
        assert_eq!(
            queue.try_send(b"bad").unwrap_err().kind(),
            io::ErrorKind::BrokenPipe
        );
    }

    #[test]
    fn datagrams_keep_batch_space_across_empty_encoders() {
        let queue = SendQueue::datagrams(256, 128);
        queue.try_send(b"a").unwrap();
        let capacity = queue.state.lock().unwrap().pending.capacity();
        assert!(capacity > 1);
        queue.try_send_with::<io::Error>(|_| Ok(())).unwrap();
        let guard = queue.state.lock().unwrap();
        assert_eq!(guard.pending.capacity(), capacity);
        assert!(guard.packets.as_ref().unwrap().ends.is_empty());
    }

    #[tokio::test]
    async fn datagrams_preserve_boundaries_and_rollback_oversized_writes() {
        let queue = SendQueue::datagrams(1024, 3);
        queue.try_send(b"A").unwrap();
        queue.send_vectored(&[b"B", b"C"]).await.unwrap();
        queue.try_send(b"").unwrap();
        let error = queue
            .try_send_with::<io::Error>(|buf| {
                assert!(buf.is_empty());
                buf.extend_from_slice(b"long");
                Ok(())
            })
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert!(queue.send_last(b"long").is_err());
        assert!(queue.try_send(b"long").is_err());
        queue
            .send_with::<io::Error>(|buf| {
                buf.extend_from_slice(b"123");
                Ok(())
            })
            .await
            .unwrap();
        queue.send_last(b"Z").unwrap();
        queue.close();

        let mut frames = Vec::new();
        struct Capture<'a>(&'a mut Vec<Vec<u8>>);
        impl AsyncWrite for Capture<'_> {
            fn poll_write(
                self: Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.get_mut().0.push(buf.to_vec());
                Poll::Ready(Ok(buf.len()))
            }

            fn poll_flush(
                self: Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }
        queue.run_writer(Capture(&mut frames), None).await.unwrap();
        assert_eq!(frames, [b"A".as_slice(), b"BC", b"123", b"Z"]);
    }

    #[tokio::test]
    async fn a_single_datagram_needs_no_index_and_a_rejected_encoder_keeps_the_previous_one() {
        let queue = SendQueue::datagrams(64, 4);
        queue.send(b"one").await.unwrap();
        let failed = catch_unwind(AssertUnwindSafe(|| {
            queue.try_send_with::<io::Error>(|buf| {
                buf.extend_from_slice(b"two");
                panic!("encoder");
            })
        }));
        assert!(failed.is_err());
        let state = queue.state.lock().unwrap();
        assert_eq!(&state.pending[..], b"one");
        assert_eq!(state.packets.as_ref().unwrap().ends.capacity(), 0);
    }

    #[tokio::test]
    async fn partial_stream_writes_and_a_pending_flush_never_replay_bytes() {
        struct ShortWriter {
            bytes: Vec<u8>,
            waiting: bool,
            flushed: bool,
        }

        impl AsyncWrite for ShortWriter {
            fn poll_write(
                mut self: Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
                buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                self.waiting = !self.waiting;
                if self.waiting {
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                self.bytes.push(buf[0]);
                Poll::Ready(Ok(1))
            }

            fn poll_flush(
                mut self: Pin<&mut Self>,
                cx: &mut std::task::Context<'_>,
            ) -> Poll<io::Result<()>> {
                if !self.flushed {
                    self.flushed = true;
                    cx.waker().wake_by_ref();
                    return Poll::Pending;
                }
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(
                self: Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> Poll<io::Result<()>> {
                assert!(self.flushed);
                Poll::Ready(Ok(()))
            }
        }

        let queue = SendQueue::new(8);
        queue.try_send_vectored(&[b"first", b"second"]).unwrap();
        queue.close();
        let mut writer = ShortWriter {
            bytes: Vec::new(),
            waiting: false,
            flushed: false,
        };
        queue
            .run_writer(&mut writer, Some(Duration::from_secs(1)))
            .await
            .unwrap();
        assert_eq!(writer.bytes, b"firstsecond");
    }

    #[tokio::test]
    async fn a_short_datagram_write_does_not_retry_the_tail() {
        let queue = SendQueue::datagrams(10, 8);
        queue.send(b"abcd").await.unwrap();
        queue.close();
        let (writer, mut peer) = tokio::io::duplex(2);
        let error = queue.run_writer(writer, None).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::WriteZero);
        let mut two = Vec::new();
        peer.read_to_end(&mut two).await.unwrap();
        assert_eq!(two, b"ab");
    }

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
        use std::{
            sync::atomic::AtomicUsize,
            task::{Wake, Waker},
        };

        struct Wakes(AtomicUsize);

        impl Wake for Wakes {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let queue = SendQueue::new(1024);
        let mut out = Vec::new();
        let mut writer = queue.writer(&mut out, None);
        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(writer.poll_drain(&mut cx).is_pending());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);

        queue.send(b"one").await.unwrap();
        queue.try_send(b"two").unwrap();
        queue
            .send_with(|buf| {
                buf.extend_from_slice(b"three");
                Ok::<_, io::Error>(())
            })
            .await
            .unwrap();

        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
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

    #[tokio::test]
    async fn a_write_that_has_to_wait_finishes_within_the_limit() {
        let (writer, mut reader) = tokio::io::duplex(16);
        let queue = Arc::new(SendQueue::new(1024));
        let task = tokio::spawn({
            let queue = queue.clone();
            async move { queue.run_writer(writer, Some(Duration::from_secs(5))).await }
        });

        // The pipe takes 16 bytes at a time, so the write waits for the reader repeatedly.
        queue.send(&[b'x'; 256]).await.unwrap();
        queue.close();
        let mut received = Vec::new();
        reader.read_to_end(&mut received).await.unwrap();

        task.await.unwrap().unwrap();
        assert_eq!(received, [b'x'; 256]);
    }

    #[tokio::test]
    async fn a_write_that_uses_up_the_coop_budget_still_times_out() {
        /// Consumes the task's entire coop budget on every poll without finishing the write.
        struct BudgetBurner;

        impl AsyncWrite for BudgetBurner {
            fn poll_write(
                self: Pin<&mut Self>,
                cx: &mut Context<'_>,
                _buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                loop {
                    let mut budget = std::pin::pin!(tokio::task::coop::consume_budget());
                    if budget.as_mut().poll(cx).is_pending() {
                        return Poll::Pending;
                    }
                }
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let queue = SendQueue::new(1024);
        queue.send(b"burn").await.unwrap();

        // Real time: the timer must fire although the write never leaves it any budget.
        let written = tokio::time::timeout(
            Duration::from_secs(5),
            queue.run_writer(BudgetBurner, Some(Duration::from_millis(50))),
        )
        .await
        .expect("a write that uses up the coop budget must still time out");

        assert_eq!(written.unwrap_err().kind(), io::ErrorKind::TimedOut);
    }

    #[test]
    fn writes_that_finish_at_once_start_no_timer() {
        // Creating a timer panics on a runtime without a time driver.
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        runtime.block_on(async {
            let (writer, mut reader) = tokio::io::duplex(1024);
            let queue = SendQueue::new(1024);
            queue.send(b"at once").await.unwrap();
            queue.close();

            queue
                .run_writer(writer, Some(Duration::from_secs(5)))
                .await
                .unwrap();

            let mut received = Vec::new();
            reader.read_to_end(&mut received).await.unwrap();
            assert_eq!(received, b"at once");
        });
    }

    #[tokio::test]
    async fn inline_queue_writer_drains_batches_and_suppresses_self_wakes() {
        use std::{
            sync::atomic::AtomicUsize,
            task::{Wake, Waker},
        };

        fn assert_send_unpin<T: Send + Unpin>() {}
        assert_send_unpin::<QueueWriter<'_, tokio::io::DuplexStream>>();

        struct Wakes(AtomicUsize);

        impl Wake for Wakes {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let (transport, mut peer) = tokio::io::duplex(1024);
        let queue = SendQueue::new(64 * 1024);
        let mut writer = queue.writer(transport, None);
        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);

        assert!(!writer.has_work());
        assert!(!writer.is_finished());
        assert!(writer.poll_drain(&mut cx).is_pending());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);

        {
            let _inline = writer.enter_inline();
            queue.try_send(b"ping ").unwrap();
            queue
                .try_send_with::<io::Error>(|buf| {
                    buf.extend_from_slice(b"pong ");
                    Ok(())
                })
                .unwrap();

            assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
            assert!(queue.has_pending());
        }
        assert!(writer.has_work());
        assert!(writer.poll_drain(&mut cx).is_pending());
        assert!(!queue.has_pending());
        assert!(!writer.has_work());

        // Final messages and close transitions still wake the writer even while inline_active is set.
        {
            let _inline = writer.enter_inline();
            queue.send_last(b"bye").unwrap();
            assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        }
        assert!(writer.has_work());
        assert!(writer.poll_drain(&mut cx).is_pending());

        {
            let _inline = writer.enter_inline();
            queue.close();
            assert_eq!(wakes.0.load(Ordering::Relaxed), 2);
        }
        assert!(writer.has_work());
        assert!(matches!(writer.poll_drain(&mut cx), Poll::Ready(Ok(()))));
        assert!(writer.is_finished());
        assert!(!writer.has_work());

        let mut received = String::new();
        peer.read_to_string(&mut received).await.unwrap();
        assert_eq!(received, "ping pong bye");
    }

    #[tokio::test]
    async fn queue_writer_into_inner_returns_transport_on_detach_and_none_on_write_error() {
        let (transport, mut peer) = tokio::io::duplex(1024);
        let queue = SendQueue::new(1024);
        let mut writer = queue.writer(transport, None);
        queue.try_send(b"before").unwrap();
        queue.detach();
        writer.finish().await.unwrap();
        assert!(writer.is_finished());

        let mut transport = writer.into_inner().expect("detached transport preserved");
        transport.write_all(b" after").await.unwrap();
        drop(transport);

        let mut received = String::new();
        peer.read_to_string(&mut received).await.unwrap();
        assert_eq!(received, "before after");

        let shut_down = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let failing_queue = SendQueue::new(1024);
        failing_queue.try_send(b"boom").unwrap();
        let mut failing_writer = failing_queue.writer(Broken(shut_down.clone(), false), None);
        let err = failing_writer.finish().await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::ConnectionReset);
        assert!(shut_down.load(Ordering::SeqCst));
        assert!(failing_writer.is_finished());
        assert!(failing_writer.into_inner().is_none());
    }

    #[test]
    fn batch_pool_recycles_standard_buffers_and_leaves_idle_queue_empty() {
        BATCH_POOL.set(None);
        let queue = SendQueue::new(64 * 1024);
        let mut writer = queue.writer(Vec::new(), None);
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);

        assert_eq!(queue.state.lock().unwrap().pending.capacity(), 0);

        queue.try_send(b"first ").unwrap();
        let ptr = queue.state.lock().unwrap().pending.as_ptr();
        assert_eq!(
            queue.state.lock().unwrap().pending.capacity(),
            BATCH_CAPACITY
        );

        assert!(writer.poll_drain(&mut cx).is_pending());
        assert_eq!(queue.state.lock().unwrap().pending.capacity(), 0);

        queue.try_send(b"second").unwrap();
        assert_eq!(queue.state.lock().unwrap().pending.as_ptr(), ptr);
        assert_eq!(
            queue.state.lock().unwrap().pending.capacity(),
            BATCH_CAPACITY
        );
        assert!(writer.poll_drain(&mut cx).is_pending());
        assert_eq!(queue.state.lock().unwrap().pending.capacity(), 0);

        // Oversized batches are freed once written instead of polluting BATCH_POOL.
        BATCH_POOL.set(None);
        queue.try_send(&[b'x'; BATCH_CAPACITY * 4]).unwrap();
        assert!(writer.poll_drain(&mut cx).is_pending());
        assert_eq!(queue.state.lock().unwrap().pending.capacity(), 0);
        assert!(BATCH_POOL.take().is_none());

        let out = writer.into_inner().expect("writer succeeded");
        assert_eq!(&out[..12], b"first second");
        assert_eq!(out.len(), 12 + BATCH_CAPACITY * 4);
    }

    #[test]
    fn empty_send_last_preserves_writer_waker_for_later_close() {
        use std::{
            sync::atomic::AtomicUsize,
            task::{Wake, Waker},
        };

        struct Wakes(AtomicUsize);

        impl Wake for Wakes {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        let queue = SendQueue::new(1024);
        let mut writer = queue.writer(Vec::new(), None);
        let wakes = Arc::new(Wakes(AtomicUsize::new(0)));
        let waker = Waker::from(wakes.clone());
        let mut cx = Context::from_waker(&waker);

        assert!(writer.poll_drain(&mut cx).is_pending());
        queue.send_last(b"").unwrap();
        assert!(!writer.has_work());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 0);
        assert_eq!(queue.state.lock().unwrap().pending.capacity(), 0);

        queue.close();
        assert!(writer.has_work());
        assert_eq!(wakes.0.load(Ordering::Relaxed), 1);
        assert!(matches!(writer.poll_drain(&mut cx), Poll::Ready(Ok(()))));
    }

    #[tokio::test]
    async fn dropping_queue_writer_mid_batch_releases_in_flight_backpressure() {
        struct PendingWrite;

        impl AsyncWrite for PendingWrite {
            fn poll_write(
                self: Pin<&mut Self>,
                _cx: &mut Context<'_>,
                _buf: &[u8],
            ) -> Poll<io::Result<usize>> {
                Poll::Pending
            }

            fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }

            fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
                Poll::Ready(Ok(()))
            }
        }

        let queue = SendQueue::new(1);
        queue.try_send(b"first").unwrap();
        {
            let mut stalled = queue.writer(PendingWrite, None);
            let waker = Waker::noop();
            let mut cx = Context::from_waker(waker);
            assert!(stalled.poll_drain(&mut cx).is_pending());
            assert_eq!(
                queue.try_send(b"blocked").unwrap_err().kind(),
                io::ErrorKind::WouldBlock
            );
        }

        assert_eq!(queue.state.lock().unwrap().in_flight, 0);
        queue.send(b"resumed").await.unwrap();
    }

    #[test]
    fn deeply_nested_encoders_can_close_outermost_queue_without_deadlocking() {
        let queues: Vec<_> = (0..6).map(|_| SendQueue::new(64)).collect();
        queues[0]
            .try_send_with::<io::Error>(|b0| {
                b0.extend_from_slice(b"0");
                queues[1].try_send_with::<io::Error>(|b1| {
                    b1.extend_from_slice(b"1");
                    queues[2].try_send_with::<io::Error>(|b2| {
                        b2.extend_from_slice(b"2");
                        queues[3].try_send_with::<io::Error>(|b3| {
                            b3.extend_from_slice(b"3");
                            queues[4].try_send_with::<io::Error>(|b4| {
                                b4.extend_from_slice(b"4");
                                queues[5].try_send_with::<io::Error>(|b5| {
                                    b5.extend_from_slice(b"5");
                                    queues[0].close();
                                    Ok(())
                                })
                            })
                        })
                    })
                })
            })
            .unwrap();

        assert!(queues[0].is_closed());
    }
}
