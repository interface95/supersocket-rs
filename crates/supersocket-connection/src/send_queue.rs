use std::{
    fmt,
    future::{Future, poll_fn},
    io,
    panic::{AssertUnwindSafe, catch_unwind, resume_unwind},
    pin::{Pin, pin},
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
    data_available: Notify,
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
    // Only packet transports need boundary metadata. Keep the stream queue compact.
    packets: Option<Box<Packets>>,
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
    pub fn with_limits<T: Clone>(
        self,
        options: Option<watch::Receiver<T>>,
        limits: fn(&T) -> (usize, Option<Duration>),
    ) -> SendQueue<T> {
        SendQueue {
            state: self.state,
            status: self.status,
            data_available: self.data_available,
            drained: self.drained,
            limit: self.limit,
            live: options.map(|options| Box::new(LiveLimits { options, limits })),
        }
    }
}

impl<T: Clone> SendQueue<T> {
    fn buffer_limit(&self) -> usize {
        let Some(live) = &self.live else {
            return self.limit;
        };

        let snapshot = live.options.borrow().clone();
        (live.limits)(&snapshot).0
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

    fn check_open(&self) -> io::Result<()> {
        if self.status.load(Ordering::Acquire) != OPEN {
            return Err(io::ErrorKind::BrokenPipe.into());
        }
        Ok(())
    }

    fn is_full(state: &State, limit: usize) -> bool {
        // A peer that stopped reading leaves a batch in flight for good.
        let waiting = state.pending.len() + state.in_flight;
        waiting != 0 && waiting >= limit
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
        if state.pending.capacity() == 0 {
            state.pending.reserve(BATCH_CAPACITY.min(limit));
        }
        let before = state.pending.len();
        let write = write.take().expect("the writer is used once");
        let result = if state.packets.is_some() {
            // Isolate the encoder so it cannot alter earlier packets even on failure.
            if before != 0 && before == state.pending.capacity() {
                state.pending.reserve(BATCH_CAPACITY.min(limit));
            }
            let mut packet = state.pending.split_off(before);
            let result = catch_unwind(AssertUnwindSafe(|| write(&mut packet)));
            if matches!(result, Ok(Ok(()))) {
                if !packet.is_empty() {
                    let packets = state.packets.as_mut().unwrap();
                    packets.check(packet.len())?;
                    packets.record_boundary(before);
                }
                // Rejoin spare capacity even when the encoder wrote nothing.
                state.pending.unsplit(packet);
            }
            result
        } else {
            catch_unwind(AssertUnwindSafe(|| write(&mut state.pending)))
        };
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
            // buffer is freed again once written.
            state.pending.reserve(size.max(BATCH_CAPACITY.min(limit)));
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

        let before = state.pending.len();
        let mut packet = state.pending.split_off(before);
        match catch_unwind(AssertUnwindSafe(|| write(&mut packet))) {
            Ok(result) => result?,
            Err(panic) => {
                drop(state);
                resume_unwind(panic);
            }
        }
        if let (Some(packets), None) = (&state.packets, size) {
            packets.check(packet.len())?;
        }
        // Admission under the queue lock already excluded other encoders.
        // A concurrent close may advance the status, but must still drain this write.
        self.status.fetch_max(SEALED, Ordering::AcqRel);

        if !packet.is_empty() {
            if let Some(packets) = &mut state.packets {
                packets.record_boundary(before);
            }
            state.pending.unsplit(packet);
        }
        drop(state);
        self.data_available.notify_one();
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
    /// down, unless the queue was [detached](Self::detach). A batch that cannot be written at
    /// once must finish within `send_timeout` of that first attempt, or the writer fails with
    /// [`ErrorKind::TimedOut`](io::ErrorKind::TimedOut). The queue is closed when this returns,
    /// whether it succeeded or not.
    ///
    /// Each written batch is freed, so an idle connection holds no send buffer.
    pub async fn run_writer<W: AsyncWrite + Unpin>(
        &self,
        mut writer: W,
        send_timeout: Option<Duration>,
    ) -> io::Result<()> {
        let mut options = self.live.as_ref().map(|live| live.options.clone());
        loop {
            let (chunk, wake_senders) = {
                let mut state = self.state.lock().unwrap();

                // A limit change can race a batch finishing, so live queues also wake
                // senders that observed a different limit while the batch was in flight.
                let completed = state.in_flight != 0;
                let was_full = Self::is_full(&state, self.limit);
                state.in_flight = 0;
                let wake_senders = (completed && options.is_some())
                    || (was_full && !Self::is_full(&state, self.limit));
                if state.pending.is_empty() {
                    if self.is_closed() {
                        break;
                    }

                    (None, wake_senders)
                } else {
                    let ends = state
                        .packets
                        .as_mut()
                        .map(|packets| std::mem::take(&mut packets.ends));
                    let chunk = std::mem::take(&mut state.pending);
                    state.in_flight = chunk.len();
                    (Some((chunk, ends)), wake_senders)
                }
            };

            // Moving pending bytes into the writer does not free space. Only completing a
            // batch can take a full queue back below the limit.
            if wake_senders {
                self.drained.notify_waiters();
            }

            // Borrow the batch across polls so an idle writer needs only one set of
            // buffer metadata. Only stream writes may resume partway through a packet.
            let Some((chunk, ends)) = &chunk else {
                self.data_available.notified().await;
                continue;
            };
            let mut position = 0;
            let mut index = 0;
            let write = poll_fn(|cx| {
                while position < chunk.len() {
                    let end = ends
                        .as_ref()
                        .and_then(|ends| ends.get(index))
                        .copied()
                        .unwrap_or(chunk.len());
                    let size = std::task::ready!(
                        Pin::new(&mut writer).poll_write(cx, &chunk[position..end])
                    )?;
                    if size == 0 || (ends.is_some() && size != end - position) {
                        return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                    }
                    position += size;
                    index += 1;
                }
                Pin::new(&mut writer).poll_flush(cx)
            });
            let written = if let (Some(live), Some(options)) = (&self.live, &mut options) {
                let mut write = pin!(write);
                let mut options = Some(&mut *options);
                let mut timeout = pin!(None);
                poll_fn(|cx| {
                    if let Poll::Ready(output) = write.as_mut().poll(cx) {
                        return Poll::Ready(output);
                    }

                    if timeout.is_none() {
                        let rx = options.take().expect("armed once");
                        timeout.set(Some(unconstrained(self.wait_timeout(
                            Instant::now(),
                            rx,
                            live.limits,
                        ))));
                    }

                    timeout
                        .as_mut()
                        .as_pin_mut()
                        .expect("the timer is armed")
                        .poll(cx)
                        .map(|()| Err(io::ErrorKind::TimedOut.into()))
                })
                .await
            } else {
                match send_timeout {
                    Some(limit) => write_within(limit, write).await,
                    None => write.await,
                }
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

    // Poll only while the current write is stalled. The write future and its partial
    // progress survive every policy change. No watch guard crosses an await or wake.
    async fn wait_timeout(
        &self,
        started: Instant,
        options: &mut watch::Receiver<T>,
        limits: fn(&T) -> (usize, Option<Duration>),
    ) {
        loop {
            let snapshot = options.borrow_and_update().clone();
            let deadline = limits(&snapshot)
                .1
                .and_then(|limit| started.checked_add(limit));
            self.drained.notify_waiters();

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
}

/// Like `tokio::time::timeout`, but the timer starts only once `write` has to wait, so a write
/// that finishes on its first poll never reads the clock. The timer is always polled outside the
/// coop budget, so it fires even while the write uses up the budget on every poll.
async fn write_within(
    limit: Duration,
    write: impl Future<Output = io::Result<()>>,
) -> io::Result<()> {
    let mut write = pin!(write);
    let mut timer = pin!(None::<Unconstrained<Sleep>>);
    poll_fn(|cx| {
        // Poll the write before the timer, as tokio::time::timeout does.
        if let Poll::Ready(written) = write.as_mut().poll(cx) {
            return Poll::Ready(written);
        }

        // A write that keeps making progress can use up the coop budget on every poll, and a
        // timer polled without budget never fires. tokio::time::timeout polls its timer outside
        // the budget only when the inner future used it up during that poll; this one always
        // does, so a passed deadline wins even when the task starts without budget.
        if timer.is_none() {
            timer.set(Some(unconstrained(tokio::time::sleep(limit))));
        }

        let sleep = timer.as_mut().as_pin_mut().expect("the timer is armed");
        sleep.poll(cx).map(|()| Err(io::ErrorKind::TimedOut.into()))
    })
    .await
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
        // Never finishes, and waits only because the task ran out of budget on each poll.
        let write = async {
            loop {
                tokio::task::coop::consume_budget().await;
            }
        };

        // Real time: the timer must fire although the write never leaves it any budget.
        let written = tokio::time::timeout(
            Duration::from_secs(5),
            write_within(Duration::from_millis(50), write),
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
}
