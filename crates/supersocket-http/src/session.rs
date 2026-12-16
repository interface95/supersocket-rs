use std::{
    borrow::Borrow,
    fmt,
    future::{Future, poll_fn},
    io,
    pin::pin,
    sync::{
        Arc,
        atomic::{AtomicU8, Ordering},
    },
    task::Poll,
    time::Duration,
};

use bytes::BytesMut;
use supersocket_server::{CloseReason, Session, SessionState};
use tokio::sync::Notify;

use crate::{HttpRequest, HttpResponse};

const STREAM_UNSTARTED: u8 = 0;
const STREAM_OPEN: u8 = 1;
const STREAM_CLOSED: u8 = 2;

const SSE_UNSTARTED: u8 = 0;
const SSE_STARTING: u8 = 1;
const SSE_CLOSING: u8 = 2;
const SSE_ABORTED: u8 = 3;
const SSE_OPEN: u8 = 4;
const SSE_CLOSED: u8 = 5;

/// Sending HTTP responses on a [`Session`].
pub trait HttpSessionExt {
    /// The session type.
    type State;

    /// Sends `response`. When it does not keep the connection alive, the session closes once
    /// the response is sent.
    fn send_response(&self, response: HttpResponse) -> impl Future<Output = io::Result<()>> + Send;

    /// Answers `request` with `response`, keeping the connection alive for the next request only
    /// when both allow it; see [`HttpRequest::keep_alive`] and [`HttpResponse::keep_alive`].
    /// For `HEAD`, sends the headers without the body.
    fn respond(
        &self,
        request: &HttpRequest,
        response: HttpResponse,
    ) -> impl Future<Output = io::Result<()>> + Send;

    /// Starts a close-delimited streaming HTTP response with `response` as the initial head (and
    /// any initial body on `response`), returning an [`HttpStreamWriter`] that stays open across
    /// tasks until explicitly ended with [`HttpStreamWriter::end`] or all clones are dropped.
    /// Requires a completed handshake and permanently stops further HTTP request dispatch on this
    /// connection.
    fn start_stream(
        &self,
        response: HttpResponse,
    ) -> impl Future<Output = io::Result<HttpStreamWriter<Self::State>>> + Send
    where
        Self: Borrow<Session<Self::State>>,
        Self::State: SessionState,
    {
        start_http_stream(self.borrow(), response)
    }

    /// Like [`start_stream`](Self::start_stream), adapting `response` to `request` (such as
    /// omitting body writes for `HEAD`).
    fn respond_stream(
        &self,
        request: &HttpRequest,
        response: HttpResponse,
    ) -> impl Future<Output = io::Result<HttpStreamWriter<Self::State>>> + Send
    where
        Self: Borrow<Session<Self::State>>,
        Self::State: SessionState,
    {
        start_http_stream(self.borrow(), response.for_request(request))
    }

    /// Creates an unstarted [`SseWriter`] without performing I/O or stopping HTTP dispatch yet,
    /// like SuperSocket's `CreateSSEWriter`. Call [`SseWriter::start`] or
    /// [`SseWriter::start_with`] to send the initial response head before sending events.
    fn sse_writer(&self, options: SseOptions) -> SseWriter<Self::State>
    where
        Self: Borrow<Session<Self::State>>,
        Self::State: SessionState,
    {
        SseWriter {
            session: self.borrow().clone(),
            inner: Arc::new(SseInner {
                state: AtomicU8::new(SSE_UNSTARTED),
                aborted: Notify::new(),
                options,
            }),
        }
    }

    /// Starts a Server-Sent Events stream: sends a `200` response head with
    /// `Content-Type: text/event-stream` and the header fields of `options`, and returns the
    /// writer for the events. Requires a completed handshake. Stops further HTTP request
    /// dispatch on this connection. The event stream always has type `text/event-stream`.
    /// The stream goes on until the session closes, from either side. Use serial package
    /// handling so a pipelined request cannot already be running when the stream starts.
    ///
    /// ```
    /// use supersocket_http::{HttpSessionExt, SseEvent, SseOptions};
    /// use supersocket_server::Session;
    ///
    /// # async fn run(session: Session) -> std::io::Result<()> {
    /// let events = session.start_sse(SseOptions::default()).await?;
    /// tokio::spawn(async move {
    ///     for tick in 0..10 {
    ///         if events.send(&SseEvent::new(tick.to_string()).event("tick")).await.is_err() {
    ///             break; // the client is gone
    ///         }
    ///         tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    ///     }
    /// });
    /// # Ok(())
    /// # }
    /// ```
    fn start_sse(
        &self,
        options: SseOptions,
    ) -> impl Future<Output = io::Result<SseWriter<Self::State>>> + Send;

    /// Starts a Server-Sent Events stream using a custom initial `response` head merged with
    /// `options`.
    fn start_sse_with(
        &self,
        response: HttpResponse,
        options: SseOptions,
    ) -> impl Future<Output = io::Result<SseWriter<Self::State>>> + Send
    where
        Self: Borrow<Session<Self::State>>,
        Self::State: SessionState,
    {
        let writer = self.sse_writer(options);
        async move {
            writer.start_with(response).await?;
            Ok(writer)
        }
    }
}

impl<S: SessionState> HttpSessionExt for Session<S> {
    type State = S;

    async fn send_response(&self, response: HttpResponse) -> io::Result<()> {
        let keep_alive = response.is_keep_alive();
        send_on_open_session(self, |buf| {
            if self.dispatch_stopped() {
                return Err(io::ErrorKind::BrokenPipe.into());
            }

            response.write_to(buf);
            if !keep_alive {
                let _ = self.stop_dispatching();

                // What is queued, the response included, is still sent.
                self.close(CloseReason::LocalClosed);
            }

            Ok::<_, io::Error>(())
        })
        .await
    }

    async fn respond(&self, request: &HttpRequest, response: HttpResponse) -> io::Result<()> {
        self.send_response(response.for_request(request)).await
    }

    async fn start_sse(&self, options: SseOptions) -> io::Result<SseWriter<S>> {
        let writer = self.sse_writer(options);
        writer.start().await?;
        Ok(writer)
    }
}

async fn send_on_open_session<S, E>(
    session: &Session<S>,
    write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
) -> Result<(), E>
where
    E: From<io::Error>,
{
    if session.is_closed() {
        return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
    }

    let sending = session.send_with(|buf| {
        if session.is_closed() {
            return Err(io::Error::from(io::ErrorKind::BrokenPipe).into());
        }

        write(buf)
    });
    let mut sending = pin!(sending);
    let mut closed = pin!(None);
    poll_fn(|cx| {
        if session.is_closed() {
            return Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe).into()));
        }

        if let Poll::Ready(result) = sending.as_mut().poll(cx) {
            return Poll::Ready(result);
        }

        if closed.is_none() {
            closed.set(Some(session.closed()));
        }

        if closed.as_mut().as_pin_mut().unwrap().poll(cx).is_ready() {
            return Poll::Ready(Err(io::Error::from(io::ErrorKind::BrokenPipe).into()));
        }

        Poll::Pending
    })
    .await
}

fn validate_streaming_status(status: u16) -> io::Result<()> {
    if matches!(status, 100..=199 | 204 | 304) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "status code cannot carry a streaming body",
        ));
    }

    Ok(())
}

async fn start_http_stream<S: SessionState>(
    session: &Session<S>,
    response: HttpResponse,
) -> io::Result<HttpStreamWriter<S>> {
    if !session.is_handshake_complete() {
        return Err(io::ErrorKind::NotConnected.into());
    }

    validate_streaming_status(response.status())?;
    let inner = Arc::new(HttpStreamInner {
        session: session.clone(),
        state: AtomicU8::new(STREAM_UNSTARTED),
        head_only: response.is_head_only(),
    });
    let response = response.streaming();
    send_on_open_session(session, |buf| {
        // Claim the stream under the same queue lock as ordinary responses, only once there
        // is room. Cancelling a pending start leaves HTTP usable.
        if !session.stop_dispatching() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }

        response.write_to(buf);
        inner.state.store(STREAM_OPEN, Ordering::Release);
        Ok::<_, io::Error>(())
    })
    .await?;

    Ok(HttpStreamWriter { inner })
}

struct HttpStreamInner<S> {
    session: Session<S>,
    state: AtomicU8,
    head_only: bool,
}

impl<S> HttpStreamInner<S> {
    fn ensure_open(&self) -> io::Result<()> {
        if self.state.load(Ordering::Acquire) != STREAM_OPEN || self.session.is_closed() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }

        Ok(())
    }

    fn close_if_open(&self) -> bool {
        if self
            .state
            .compare_exchange(
                STREAM_OPEN,
                STREAM_CLOSED,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok()
        {
            self.session.close(CloseReason::LocalClosed);
            true
        } else {
            false
        }
    }
}

impl<S> Drop for HttpStreamInner<S> {
    fn drop(&mut self) {
        let _ = self.close_if_open();
    }
}

/// Writes chunks of a non-SSE streaming HTTP response started by [`HttpSessionExt::start_stream`]
/// or [`HttpSessionExt::respond_stream`].
///
/// Cheap to clone for writing from background tasks. The connection remains open until
/// [`end`](Self::end) (or [`close`](Self::close)) is called, all clones are dropped, or the
/// session disconnects.
pub struct HttpStreamWriter<S = ()> {
    inner: Arc<HttpStreamInner<S>>,
}

impl<S: SessionState> HttpStreamWriter<S> {
    /// Queues `data` onto the response body stream. Fails with
    /// [`ErrorKind::BrokenPipe`](io::ErrorKind::BrokenPipe) once the stream has been ended or the
    /// session is closed.
    pub async fn write(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        let bytes = data.as_ref();
        self.write_with(|buf| {
            buf.extend_from_slice(bytes);
            Ok(())
        })
        .await
    }

    /// Non-waiting counterpart to [`write`](Self::write); fails with
    /// [`ErrorKind::WouldBlock`](io::ErrorKind::WouldBlock) while the send buffer limit is
    /// reached.
    pub fn try_write(&self, data: impl AsRef<[u8]>) -> io::Result<()> {
        let bytes = data.as_ref();
        self.try_write_with(|buf| {
            buf.extend_from_slice(bytes);
            Ok(())
        })
    }

    /// Encodes body bytes directly into the session's send buffer while verifying that the stream
    /// has not ended yet.
    pub async fn write_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.inner.ensure_open()?;
        let head_only = self.inner.head_only;
        send_on_open_session(&self.inner.session, |buf| {
            self.inner.ensure_open()?;

            let before = buf.len();
            write(buf)?;
            if head_only {
                buf.truncate(before);
            }

            Ok(())
        })
        .await
    }

    /// Non-waiting counterpart to [`write_with`](Self::write_with).
    pub fn try_write_with<E: From<io::Error>>(
        &self,
        write: impl FnOnce(&mut BytesMut) -> Result<(), E>,
    ) -> Result<(), E> {
        self.inner.ensure_open()?;
        let head_only = self.inner.head_only;
        self.inner.session.try_send_with(|buf| {
            self.inner.ensure_open()?;

            let before = buf.len();
            write(buf)?;
            if head_only {
                buf.truncate(before);
            }

            Ok(())
        })
    }

    /// Explicitly ends the streaming response: immediately rejects further writes on all clones of
    /// this writer and closes the session once already-queued data is flushed. Returns `true` on
    /// the first call.
    pub fn end(&self) -> bool {
        self.inner.close_if_open()
    }

    /// Ends the streaming response; equivalent to `let _ = writer.end();`.
    pub fn close(&self) {
        let _ = self.end();
    }

    /// Whether [`end`](Self::end) has been called or the underlying session is closed.
    pub fn is_closed(&self) -> bool {
        self.inner.state.load(Ordering::Acquire) == STREAM_CLOSED || self.inner.session.is_closed()
    }

    /// The session receiving the stream.
    pub fn session(&self) -> &Session<S> {
        &self.inner.session
    }
}

impl<S> Clone for HttpStreamWriter<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<S> fmt::Debug for HttpStreamWriter<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HttpStreamWriter")
            .field("session", &self.inner.session.id())
            .field(
                "closed",
                &(self.inner.state.load(Ordering::Acquire) == STREAM_CLOSED
                    || self.inner.session.is_closed()),
            )
            .finish()
    }
}

/// How to start a Server-Sent Events stream; see [`HttpSessionExt::start_sse`].
#[derive(Debug, Clone, Default)]
pub struct SseOptions {
    /// Header fields to add to the response, such as `Access-Control-Allow-Origin` for browsers
    /// on another origin.
    pub headers: Vec<(String, String)>,
    /// How long the client should wait before reconnecting, sent as the stream opens. Default:
    /// the client's own.
    pub retry: Option<Duration>,
    /// Send a comment line this often while nothing else is sent, so that proxies and clients
    /// do not take the stream for dead. Zero disables heartbeats. Nonzero intervals below
    /// the session clock's millisecond resolution use one millisecond. Default: none.
    pub keep_alive: Option<Duration>,
}

impl SseOptions {
    /// Adds a header field to the response.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<String>) -> Self {
        self.headers.push((name.into(), value.into()));
        self
    }

    /// Tells the client how long to wait before reconnecting.
    pub fn retry(mut self, retry: Duration) -> Self {
        self.retry = Some(retry);
        self
    }

    /// Sends a comment line every `interval` while nothing else is sent. Zero disables heartbeats.
    /// The shortest nonzero interval is one millisecond.
    pub fn keep_alive(mut self, interval: Duration) -> Self {
        self.keep_alive = Some(interval);
        self
    }

    fn heartbeat_interval(&self) -> Option<Duration> {
        self.keep_alive
            .filter(|interval| !interval.is_zero())
            .map(|interval| interval.max(Duration::from_millis(1)))
    }
}

/// One Server-Sent Event; see [`SseWriter::send`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SseEvent {
    /// The `data` field; every line becomes a `data:` line.
    pub data: String,
    /// The `event` field, the event type a client listens for. Default: `message`.
    pub event: Option<String>,
    /// The `id` field, which a client sends back as `Last-Event-ID` when it reconnects.
    pub id: Option<String>,
    /// The `retry` field: how long the client waits before reconnecting.
    pub retry: Option<Duration>,
}

impl SseEvent {
    /// An event carrying `data`.
    pub fn new(data: impl Into<String>) -> Self {
        Self {
            data: data.into(),
            ..Self::default()
        }
    }

    /// Sets the event type.
    pub fn event(mut self, event: impl Into<String>) -> Self {
        self.event = Some(event.into());
        self
    }

    /// Sets the event id.
    pub fn id(mut self, id: impl Into<String>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Sets the reconnection time.
    pub fn retry(mut self, retry: Duration) -> Self {
        self.retry = Some(retry);
        self
    }

    /// Writes the event in its wire form, ending with the empty line.
    pub fn write_to(&self, buf: &mut BytesMut) {
        if let Some(event) = &self.event {
            Self::write_field("event", event, buf);
        }
        if let Some(id) = &self.id {
            Self::write_field("id", id, buf);
        }
        if let Some(retry) = self.retry {
            Self::write_retry(retry, buf);
        }

        Self::write_data(&self.data, buf);
    }

    fn write_data(data: &str, buf: &mut BytesMut) {
        for line in data.split('\n') {
            Self::write_field("data", line.strip_suffix('\r').unwrap_or(line), buf);
        }

        buf.extend_from_slice(b"\n");
    }

    fn write_retry(retry: Duration, buf: &mut BytesMut) {
        use std::fmt::Write as _;
        let _ = writeln!(buf, "retry: {}", retry.as_millis());
    }

    /// Writes one field line. A line break in the value would end the field early, so it is
    /// replaced.
    fn write_field(name: &str, value: &str, buf: &mut BytesMut) {
        buf.extend_from_slice(name.as_bytes());
        buf.extend_from_slice(b": ");
        let start = buf.len();
        buf.extend_from_slice(value.as_bytes());
        for index in memchr::memchr2_iter(b'\n', b'\r', value.as_bytes()) {
            buf[start + index] = b' ';
        }

        buf.extend_from_slice(b"\n");
    }
}

struct SseInner {
    state: AtomicU8,
    aborted: Notify,
    options: SseOptions,
}

/// Sends Server-Sent Events on a session; created by [`HttpSessionExt::start_sse`] or
/// [`HttpSessionExt::sse_writer`]. Cheap to clone, for sending from other tasks. Sending fails
/// before the initial response head is sent and once the writer or session is closed.
pub struct SseWriter<S = ()> {
    session: Session<S>,
    inner: Arc<SseInner>,
}

impl<S: SessionState> SseWriter<S> {
    /// Sends the default `200 OK` Server-Sent Events initial response head (`Content-Type:
    /// text/event-stream`, `Cache-Control: no-cache`, and configured option headers) and claims
    /// the connection for SSE streaming.
    pub async fn start(&self) -> io::Result<()> {
        let mut response = HttpResponse::ok()
            .content_type("text/event-stream")
            .header("Cache-Control", "no-cache");
        for (name, value) in &self.inner.options.headers {
            if !name.eq_ignore_ascii_case("Content-Type") {
                response = response.header(name.clone(), value.clone());
            }
        }

        self.start_inner(response.streaming()).await
    }

    /// Sends a custom initial `response` head (preserving its custom header order, appending any
    /// non-`Content-Type` headers from [`SseOptions`], and ensuring `Content-Type:
    /// text/event-stream` and close-delimited streaming) and claims the connection for SSE.
    pub async fn start_with(&self, mut response: HttpResponse) -> io::Result<()> {
        validate_streaming_status(response.status())?;
        if response.has_body() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "initial SSE response head cannot carry a raw body",
            ));
        }

        for (name, value) in &self.inner.options.headers {
            if !name.eq_ignore_ascii_case("Content-Type") {
                response = response.header(name.clone(), value.clone());
            }
        }

        if !response.has_event_stream_content_type() {
            response = response.content_type("text/event-stream");
        }

        self.start_inner(response.streaming()).await
    }

    async fn start_inner(&self, response: HttpResponse) -> io::Result<()> {
        if !self.session.is_handshake_complete() {
            return Err(io::ErrorKind::NotConnected.into());
        }

        if self.session.is_closed() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }

        match self.inner.state.load(Ordering::Acquire) {
            SSE_UNSTARTED => {}
            SSE_STARTING | SSE_OPEN => {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    "SSE stream already started",
                ));
            }
            SSE_CLOSING | SSE_ABORTED | SSE_CLOSED => {
                return Err(io::ErrorKind::BrokenPipe.into());
            }
            _ => unreachable!(),
        }

        let retry = self.inner.options.retry;
        let mut spawn_keep_alive = false;
        {
            let sending = self.session.send_with(|buf| {
                if self.session.is_closed() {
                    return Err(io::ErrorKind::BrokenPipe.into());
                }

                match self.inner.state.compare_exchange(
                    SSE_UNSTARTED,
                    SSE_STARTING,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {}
                    Err(SSE_STARTING | SSE_OPEN) => {
                        return Err(io::Error::new(
                            io::ErrorKind::AlreadyExists,
                            "SSE stream already started",
                        ));
                    }
                    Err(SSE_CLOSING | SSE_ABORTED | SSE_CLOSED) => {
                        return Err(io::ErrorKind::BrokenPipe.into());
                    }
                    Err(_) => unreachable!(),
                }

                if self.inner.state.load(Ordering::Acquire) == SSE_CLOSING {
                    self.inner.state.store(SSE_ABORTED, Ordering::Release);
                    return Err(io::ErrorKind::BrokenPipe.into());
                }

                // Claim the stream under the same queue lock as ordinary responses, only once
                // there is room. Cancelling a pending start leaves HTTP usable.
                if !self.session.stop_dispatching() {
                    if self
                        .inner
                        .state
                        .compare_exchange(
                            SSE_STARTING,
                            SSE_UNSTARTED,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_err()
                    {
                        self.inner.state.store(SSE_ABORTED, Ordering::Release);
                    }

                    return Err(io::ErrorKind::BrokenPipe.into());
                }

                response.write_to(buf);
                if let Some(retry) = retry {
                    SseEvent::write_retry(retry, buf);
                }

                match self.inner.state.compare_exchange(
                    SSE_STARTING,
                    SSE_OPEN,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                ) {
                    Ok(_) => {
                        spawn_keep_alive = true;
                    }
                    Err(SSE_CLOSING) => {
                        self.inner.state.store(SSE_CLOSED, Ordering::Release);
                        self.session.close(CloseReason::LocalClosed);
                    }
                    Err(_) => unreachable!(),
                }

                Ok::<_, io::Error>(())
            });
            let mut sending = pin!(sending);
            let mut closed = pin!(None);
            let mut aborted = pin!(None);
            poll_fn(|cx| {
                if self.session.is_closed()
                    || matches!(
                        self.inner.state.load(Ordering::Acquire),
                        SSE_CLOSING | SSE_ABORTED | SSE_CLOSED
                    )
                {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }

                if let Poll::Ready(result) = sending.as_mut().poll(cx) {
                    return Poll::Ready(result);
                }

                if closed.is_none() {
                    closed.set(Some(self.session.closed()));
                }

                if closed.as_mut().as_pin_mut().unwrap().poll(cx).is_ready() {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }

                if aborted.is_none() {
                    aborted.set(Some(self.inner.aborted.notified()));
                }

                if aborted.as_mut().as_pin_mut().unwrap().poll(cx).is_ready()
                    || matches!(
                        self.inner.state.load(Ordering::Acquire),
                        SSE_CLOSING | SSE_ABORTED | SSE_CLOSED
                    )
                {
                    return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
                }

                Poll::Pending
            })
            .await?;
        }

        if spawn_keep_alive {
            if let Some(interval) = self.inner.options.heartbeat_interval() {
                let writer = self.clone();
                tokio::spawn(async move {
                    loop {
                        // A comment is due once nothing was sent for a whole interval.
                        let Some(due) = writer.session.last_sent_time().checked_add(interval)
                        else {
                            return;
                        };

                        tokio::select! {
                            () = writer.session.closed() => return,
                            () = tokio::time::sleep_until(due.into()) => {}
                        }
                        if writer.is_closed() {
                            return;
                        }
                        if writer.session.last_sent_time().elapsed() < interval {
                            continue;
                        }
                        if writer.send_keep_alive(interval).await.is_err() {
                            return;
                        }
                    }
                });
            }
        }

        Ok(())
    }

    fn ensure_open(&self) -> io::Result<()> {
        if self.session.is_closed() {
            return Err(io::ErrorKind::BrokenPipe.into());
        }

        match self.inner.state.load(Ordering::Acquire) {
            SSE_OPEN => Ok(()),
            SSE_UNSTARTED | SSE_STARTING => Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "SSE stream has not been started",
            )),
            SSE_CLOSING | SSE_ABORTED | SSE_CLOSED => Err(io::ErrorKind::BrokenPipe.into()),
            _ => unreachable!(),
        }
    }

    /// Sends `event`.
    pub async fn send(&self, event: &SseEvent) -> io::Result<()> {
        self.ensure_open()?;
        send_on_open_session(&self.session, |buf| {
            self.ensure_open()?;
            event.write_to(buf);
            Ok::<_, io::Error>(())
        })
        .await
    }

    /// Sends an event of the default type carrying `data`.
    pub async fn data(&self, data: &str) -> io::Result<()> {
        self.ensure_open()?;
        send_on_open_session(&self.session, |buf| {
            self.ensure_open()?;
            SseEvent::write_data(data, buf);
            Ok::<_, io::Error>(())
        })
        .await
    }

    async fn send_keep_alive(&self, interval: Duration) -> io::Result<()> {
        self.ensure_open()?;
        send_on_open_session(&self.session, |buf| {
            self.ensure_open()?;

            // A newer event may have won the queue lock while the timer waited for room.
            if self.session.last_sent_time().elapsed() >= interval {
                buf.extend_from_slice(b": keep-alive\n\n");
            }

            Ok::<_, io::Error>(())
        })
        .await
    }

    /// Sends a comment line, which clients ignore: a heartbeat.
    pub async fn comment(&self, text: &str) -> io::Result<()> {
        self.ensure_open()?;
        send_on_open_session(&self.session, |buf| {
            self.ensure_open()?;
            SseEvent::write_field("", text, buf);
            buf.extend_from_slice(b"\n");
            Ok::<_, io::Error>(())
        })
        .await
    }
}

impl<S> SseWriter<S> {
    /// Whether the initial SSE response head has been queued.
    pub fn is_started(&self) -> bool {
        matches!(
            self.inner.state.load(Ordering::Acquire),
            SSE_OPEN | SSE_CLOSED
        )
    }

    /// Whether this writer has been closed or its underlying session has closed.
    pub fn is_closed(&self) -> bool {
        matches!(
            self.inner.state.load(Ordering::Acquire),
            SSE_CLOSING | SSE_ABORTED | SSE_CLOSED
        ) || self.session.is_closed()
    }

    /// Ends the stream. If the writer was started, closes the session after flushing queued
    /// events; if not started yet, disables this writer without closing the HTTP session.
    pub fn close(&self) {
        let mut current = self.inner.state.load(Ordering::Acquire);
        loop {
            let next = match current {
                SSE_UNSTARTED => SSE_ABORTED,
                SSE_STARTING => SSE_CLOSING,
                SSE_OPEN => SSE_CLOSED,
                SSE_CLOSING | SSE_ABORTED | SSE_CLOSED => return,
                _ => unreachable!(),
            };
            match self.inner.state.compare_exchange_weak(
                current,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => {
                    if current == SSE_OPEN {
                        self.session.close(CloseReason::LocalClosed);
                    } else {
                        self.inner.aborted.notify_waiters();
                    }
                    return;
                }
                Err(actual) => current = actual,
            }
        }
    }

    /// The session the events go to.
    pub fn session(&self) -> &Session<S> {
        &self.session
    }
}

impl<S> Clone for SseWriter<S> {
    fn clone(&self) -> Self {
        Self {
            session: self.session.clone(),
            inner: self.inner.clone(),
        }
    }
}

impl<S> fmt::Debug for SseWriter<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SseWriter")
            .field("session", &self.session.id())
            .field("started", &self.is_started())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sse_preserves_utf8_and_replaces_embedded_line_breaks() {
        let mut buf = BytesMut::from("prefix\n");
        let event = SseEvent::new("首行\r\n内\r嵌\n\n")
            .event("\r\n")
            .id("a\nb\rc");

        event.write_to(&mut buf);

        assert_eq!(
            &buf[..],
            "prefix\nevent:   \nid: a b c\ndata: 首行\ndata: 内 嵌\ndata: \ndata: \n\n".as_bytes()
        );
    }

    #[test]
    fn events_are_written_field_by_field() {
        let mut buf = BytesMut::new();
        SseEvent::new("line one\nline two")
            .event("tick")
            .id("7")
            .retry(Duration::from_millis(1500))
            .write_to(&mut buf);
        assert_eq!(
            &buf[..],
            &b"event: tick\nid: 7\nretry: 1500\ndata: line one\ndata: line two\n\n"[..]
        );
        let mut buf = BytesMut::new();
        SseEvent::new("").id("a\nb").write_to(&mut buf);
        assert_eq!(&buf[..], &b"id: a b\ndata: \n\n"[..]);
    }

    #[test]
    fn sse_heartbeats_respect_the_session_clock_resolution() {
        let interval = |value| SseOptions::default().keep_alive(value).heartbeat_interval();
        assert_eq!(SseOptions::default().heartbeat_interval(), None);
        assert_eq!(interval(Duration::ZERO), None);
        assert_eq!(
            interval(Duration::from_nanos(1)),
            Some(Duration::from_millis(1))
        );
        assert_eq!(
            interval(Duration::from_secs(5)),
            Some(Duration::from_secs(5))
        );
    }

    #[tokio::test]
    async fn sse_activity_supersedes_a_heartbeat_that_was_already_due() {
        use supersocket_server::{ConnectionInfo, Server};
        use tokio::io::{AsyncReadExt, AsyncWriteExt, duplex};

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(crate::HttpFilter::default)
            .configure(|options| options.send_buffer_limit = 32)
            .on_package(move |session, _| {
                let tx = tx.clone();
                async move {
                    // Drive the heartbeat manually so the test controls the order of admission.
                    tx.send(session.start_sse(SseOptions::default()).await?)
                        .unwrap();
                    Ok(())
                }
            })
            .build()
            .unwrap();
        server.start().unwrap();
        let (mut peer, stream) = duplex(256);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        peer.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();

        tokio::time::timeout(Duration::from_secs(5), async {
            let events = rx.recv().await.unwrap();
            let interval = Duration::from_millis(80);
            tokio::time::sleep(interval).await;
            events.send_keep_alive(interval).await.unwrap();

            // The unread manual comment exceeds both the pipe capacity and the queue limit.
            let manual = "x".repeat(512);
            events.comment(&manual).await.unwrap();
            tokio::time::sleep(interval).await;
            assert!(events.session().last_sent_time().elapsed() >= interval);

            let mut heartbeat = pin!(events.send_keep_alive(interval));
            let mut event = pin!(events.data("done"));
            poll_fn(|cx| {
                assert!(heartbeat.as_mut().poll(cx).is_pending());
                assert!(event.as_mut().poll(cx).is_pending());
                Poll::Ready(())
            })
            .await;

            // Drain the pipe, letting the event enter the queue before the overdue heartbeat.
            let finish = async {
                event.await.unwrap();
                heartbeat.await.unwrap();
                events.close();
            };
            let mut response = String::new();
            let ((), read) = tokio::join!(finish, peer.read_to_string(&mut response));
            read.unwrap();
            assert_eq!(
                response.split_once("\r\n\r\n").unwrap().1,
                format!(": keep-alive\n\n: {manual}\n\ndata: done\n\n")
            );
        })
        .await
        .unwrap();
        server.shutdown().await;
    }

    #[tokio::test]
    async fn stream_and_decoupled_sse_reject_invalid_initial_responses() {
        use supersocket_server::{ConnectionInfo, Server};
        use tokio::io::{AsyncWriteExt, duplex};

        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let server = Server::builder(crate::HttpFilter::default)
            .on_package(move |session, _| {
                let tx = tx.clone();
                async move {
                    let bad_stream = session
                        .start_stream(HttpResponse::new(204))
                        .await
                        .err()
                        .map(|e| e.kind());
                    let sse = session.sse_writer(SseOptions::default());
                    let early_send = sse.data("early").await.err().map(|e| e.kind());
                    let bad_sse_status = sse
                        .start_with(HttpResponse::new(304))
                        .await
                        .err()
                        .map(|e| e.kind());
                    let bad_sse_body = sse
                        .start_with(HttpResponse::ok().text("not sse"))
                        .await
                        .err()
                        .map(|e| e.kind());
                    let _: Option<crate::HttpStreamWriter> = None;
                    tx.send((
                        bad_stream,
                        early_send,
                        bad_sse_status,
                        bad_sse_body,
                        sse.is_started(),
                    ))
                    .unwrap();
                    Ok(())
                }
            })
            .build()
            .unwrap();
        server.start().unwrap();
        let (mut peer, stream) = duplex(512);
        server
            .serve_connection(stream, ConnectionInfo::default())
            .unwrap();
        peer.write_all(b"GET / HTTP/1.1\r\n\r\n").await.unwrap();
        let got = rx.recv().await.unwrap();
        assert_eq!(got.0, Some(io::ErrorKind::InvalidInput));
        assert_eq!(got.1, Some(io::ErrorKind::NotConnected));
        assert_eq!(got.2, Some(io::ErrorKind::InvalidInput));
        assert_eq!(got.3, Some(io::ErrorKind::InvalidInput));
        assert!(!got.4);
        drop(peer);
        server.shutdown().await;
    }
}
