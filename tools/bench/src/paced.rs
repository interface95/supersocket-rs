//! The `paced` mode: an open loop that sends requests at a fixed total rate and measures every
//! reply from the time its request was due.
//!
//! In a closed loop such as `pingpong`, a server that stalls also keeps the client from sending,
//! so all the requests that would have waited are missing from the percentiles (coordinated
//! omission). Here the times of all requests are fixed in advance: request `n` of the run is due
//! `n / rate` after the start, on connection `n % connections`. It is sent then whether or not
//! earlier replies arrived, and whatever delays it or its reply counts as latency.
//!
//! Every client thread serves its share of the connections on a current-thread runtime. One loop
//! per thread, the pacer, sends the requests, and one task per connection reads the replies.
//! Tokio's timers are only precise to a millisecond, so the pacer never sleeps: while it waits,
//! it yields, and the runtime then polls the sockets.

use std::{
    cell::{Cell, RefCell},
    io,
    net::SocketAddr,
    process,
    rc::Rc,
    sync::{
        Arc, Barrier, OnceLock,
        mpsc::{self, Receiver, RecvTimeoutError},
    },
    thread,
    time::{Duration, Instant},
};

use tokio::{
    io::AsyncReadExt,
    net::tcp::{OwnedReadHalf, OwnedWriteHalf},
    runtime::{Builder, LocalOptions},
    task::{spawn_local, yield_now},
};

use crate::{
    Connection, client_threads, connect_all, connect_concurrency, percentile, server_cpu_secs,
    server_rss_mb,
};

/// How long to wait for outstanding replies after the measured window.
const REPLY_TIMEOUT: Duration = Duration::from_secs(5);

/// The time between the last connection and the first request, for all threads to get ready.
const LEAD_IN: Duration = Duration::from_millis(100);

/// How many replies a thread handles before the pacer gets its turn again. Tokio's default of 61
/// would let a burst of replies delay the next request by a few dozen microseconds.
const REPLIES_PER_TURN: u32 = 8;

/// How many requests a pacer that is behind sends before the replies get their turn. It is less
/// than [`REPLIES_PER_TURN`], so that catching up does not leave replies unread for long.
const REQUESTS_PER_TURN: u32 = 4;

/// The size of each connection's receive buffer.
const READ_BUFFER: usize = 4096;

/// What a run sends.
pub(crate) struct Load {
    pub(crate) addr: SocketAddr,
    pub(crate) connections: usize,
    /// Seconds of the same load before the measured window.
    pub(crate) warmup: u64,
    /// Seconds of the measured window.
    pub(crate) seconds: u64,
    /// Bytes per request, without the CRLF.
    pub(crate) payload: usize,
    /// Requests per second, over all connections.
    pub(crate) rate: u64,
}

/// Runs `load` and prints the `PACED` line.
pub(crate) fn run(load: Load, pid: u32, label: &str) -> Result<(), String> {
    let (connections, seconds, rate) = (load.connections, load.seconds as f64, load.rate);

    // The first reading starts a process to ask for the length of a clock tick. That would take
    // a CPU from a pacer if it happened in the measured window.
    server_cpu_secs(pid);

    let mut client = Client::start(load);
    client.wait_until(client.schedule.window_start())?;
    let cpu_before = server_cpu_secs(pid);
    client.wait_until(client.schedule.window_end())?;
    let cpu_cores = (server_cpu_secs(pid) - cpu_before) / seconds;
    let rss = server_rss_mb(pid);
    let due = client.schedule.measured();
    let mut samples = client.finish()?;

    samples.latencies.sort_unstable();
    samples.send_lags.sort_unstable();
    let latency = |p| percentile(&samples.latencies, p);
    let send_lag = |p| percentile(&samples.send_lags, p);
    let answered = samples.latencies.len() as u64;
    println!(
        "PACED,{label},{connections},{rate},{:.0},{:.1},{:.1},{:.1},{:.1},{:.1},{:.1},{cpu_cores:.2},{rss:.1},{:.1},{:.1},{:.1}",
        answered as f64 / seconds,
        latency(0.50),
        latency(0.90),
        latency(0.99),
        latency(0.999),
        latency(0.9999),
        latency(1.0),
        send_lag(0.50),
        send_lag(0.99),
        send_lag(1.0),
    );

    // The achieved rate also counts replies that came after the window, so on its own it would
    // hide that the server fell behind by less than the timeout.
    if samples.after_window * 100 > due {
        eprintln!(
            "PACED_LATE,{label},{},{:.0}",
            samples.after_window,
            samples.in_window as f64 / seconds
        );
    }

    if answered < due {
        let mut error = format!(
            "{} of {due} requests got no reply within {} s after the window",
            due - answered,
            REPLY_TIMEOUT.as_secs()
        );
        let unsent = due - samples.send_lags.len() as u64;
        if unsent > 0 {
            error += &format!("; the client was too far behind to send {unsent} of them");
        }

        return Err(error);
    }

    Ok(())
}

/// When each request is due and on which connection it goes out.
#[derive(Clone, Copy)]
struct Schedule {
    start: Instant,
    rate: u64,
    connections: u64,
    /// The first request of the measured window. Those before it are the warmup.
    first_measured: u64,
    /// The number of requests in the whole run.
    end: u64,
}

impl Schedule {
    fn new(load: &Load, start: Instant) -> Self {
        let requests = |seconds: u64| load.rate.checked_mul(seconds).expect("too many requests");
        Self {
            start,
            rate: load.rate,
            connections: load.connections as u64,
            first_measured: requests(load.warmup),
            end: requests(load.warmup + load.seconds),
        }
    }

    fn due(&self, request: u64) -> Instant {
        let nanos = u128::from(request) * 1_000_000_000 / u128::from(self.rate);
        self.start + Duration::from_nanos(nanos as u64)
    }

    /// The number of the `turn`-th request of a connection, counted from 0.
    fn request(&self, connection: u64, turn: u64) -> u64 {
        turn * self.connections + connection
    }

    fn is_measured(&self, request: u64) -> bool {
        request >= self.first_measured
    }

    /// The number of requests in the measured window.
    fn measured(&self) -> u64 {
        self.end - self.first_measured
    }

    fn window_start(&self) -> Instant {
        self.due(self.first_measured)
    }

    fn window_end(&self) -> Instant {
        self.due(self.end)
    }
}

/// The bytes that every connection sends, and expects back: lines that are filled with `a`, then
/// with `b` and so on up to `z`, over and over. Since neighbouring lines differ, a reply that is
/// lost, repeated or out of order shows up as a wrong one.
///
/// Because the bytes of a connection are known in advance, its progress is a mere position in
/// this stream. Requests that wait for a full socket take no memory.
struct Pattern {
    /// All the letters, a whole number of times.
    bytes: Vec<u8>,
    /// Bytes per request, with the CRLF.
    request_len: u64,
}

impl Pattern {
    fn new(payload: usize) -> Self {
        let mut letters = Vec::new();
        for letter in b'a'..=b'z' {
            letters.resize(letters.len() + payload, letter);
            letters.extend_from_slice(b"\r\n");
        }

        // Long enough for waiting requests to go out in large writes.
        let repeats = (16 * 1024_usize).div_ceil(letters.len());
        Self {
            bytes: letters.repeat(repeats),
            request_len: payload as u64 + 2,
        }
    }

    /// The stream from `position` on, up to where `bytes` starts over.
    fn at(&self, position: u64) -> &[u8] {
        &self.bytes[(position % self.bytes.len() as u64) as usize..]
    }

    /// Whether `received` is what the stream has at `position`.
    fn matches(&self, mut position: u64, mut received: &[u8]) -> bool {
        while !received.is_empty() {
            let expected = self.at(position);
            let len = expected.len().min(received.len());
            if received[..len] != expected[..len] {
                return false;
            }

            position += len as u64;
            received = &received[len..];
        }

        true
    }
}

/// What the threads measured. All times are in nanoseconds.
#[derive(Default)]
struct Samples {
    /// From the time a request was due until its reply arrived.
    latencies: Vec<u64>,
    /// From the time a request was due until the pacer sent it.
    send_lags: Vec<u64>,
    /// Replies to measured requests that arrived after the window.
    after_window: u64,
    /// Replies that arrived within the window, whenever their request was due.
    in_window: u64,
}

impl Samples {
    fn add(&mut self, other: Samples) {
        self.latencies.extend(other.latencies);
        self.send_lags.extend(other.send_lags);
        self.after_window += other.after_window;
        self.in_window += other.in_window;
    }

    fn reply(&mut self, schedule: &Schedule, request: u64, received_at: Instant) {
        let after_window = received_at > schedule.window_end();
        if !after_window && received_at >= schedule.window_start() {
            self.in_window += 1;
        }

        if !schedule.is_measured(request) {
            return;
        }

        self.after_window += u64::from(after_window);
        self.latencies
            .push(nanos_between(schedule.due(request), received_at));
    }
}

fn nanos_between(earlier: Instant, later: Instant) -> u64 {
    later.saturating_duration_since(earlier).as_nanos() as u64
}

/// The running client threads.
struct Client {
    schedule: Schedule,
    threads: usize,
    /// Every thread sends one result: what it measured, or why the run failed.
    results: Receiver<Result<Samples, String>>,
    samples: Samples,
    finished: usize,
}

impl Client {
    /// Starts the threads and returns once all connections are open.
    fn start(load: Load) -> Self {
        let threads = client_threads(load.connections);
        let load = Arc::new(load);
        let gate = Arc::new(Gate {
            connected: Barrier::new(threads + 1),
            schedule: OnceLock::new(),
        });
        let (sender, results) = mpsc::channel();
        for thread in 0..threads {
            let (load, gate, sender) = (load.clone(), gate.clone(), sender.clone());
            thread::Builder::new()
                .name(format!("client-{thread}"))
                .spawn(move || {
                    let _ = sender.send(run_thread(&load, &gate, thread, threads));
                })
                .expect("start a client thread");
        }

        Self {
            schedule: gate.pass(&load),
            threads,
            results,
            samples: Samples::default(),
            finished: 0,
        }
    }

    /// Waits until `deadline`, or returns early with the reason if the run fails.
    fn wait_until(&mut self, deadline: Instant) -> Result<(), String> {
        // The threads only finish after the window, so a result before `deadline` is a failure.
        let left = deadline.saturating_duration_since(Instant::now());
        match self.results.recv_timeout(left) {
            Ok(result) => self.take(result),
            Err(RecvTimeoutError::Timeout) => Ok(()),
            Err(RecvTimeoutError::Disconnected) => Err("the client threads panicked".into()),
        }
    }

    /// Waits for all threads and returns what they measured.
    fn finish(mut self) -> Result<Samples, String> {
        while self.finished < self.threads {
            let result = self
                .results
                .recv()
                .map_err(|_| "a client thread panicked".to_owned())?;
            self.take(result)?;
        }

        Ok(self.samples)
    }

    fn take(&mut self, result: Result<Samples, String>) -> Result<(), String> {
        self.samples.add(result?);
        self.finished += 1;
        Ok(())
    }
}

/// Lets all threads start together.
struct Gate {
    connected: Barrier,
    schedule: OnceLock<Schedule>,
}

impl Gate {
    /// Waits until all connections are open and returns the common schedule.
    fn pass(&self, load: &Load) -> Schedule {
        self.connected.wait();
        *self
            .schedule
            .get_or_init(|| Schedule::new(load, Instant::now() + LEAD_IN))
    }
}

/// What the pacer and the tasks of one thread share.
struct Lane {
    schedule: Schedule,
    pattern: Pattern,
    samples: RefCell<Samples>,
    /// The first failure of a task, for the pacer to stop the thread.
    failure: RefCell<Option<String>>,
}

impl Lane {
    /// Runs `work` on a task of its own. If it fails, so does the thread.
    fn spawn(self: &Rc<Self>, work: impl Future<Output = Result<(), String>> + 'static) {
        let lane = self.clone();
        spawn_local(async move {
            if let Err(message) = work.await {
                lane.failure.borrow_mut().get_or_insert(message);
            }
        });
    }

    /// Lets the runtime poll the sockets and run the tasks that became ready. Fails if one of the
    /// tasks failed.
    async fn turn(&self) -> Result<(), String> {
        yield_now().await;
        match self.failure.take() {
            Some(message) => Err(message),
            None => Ok(()),
        }
    }

    /// Whether requests of the measured window still wait for their reply.
    fn is_waiting(&self) -> bool {
        let samples = self.samples.borrow();
        samples.latencies.len() < samples.send_lags.len()
    }
}

/// The sending side of a connection.
struct Link {
    lane: Rc<Lane>,
    index: u64,
    writer: OwnedWriteHalf,
    /// Bytes of all requests that were sent so far, including those waiting for the socket.
    queued: Cell<u64>,
    /// Bytes that the socket has taken.
    written: Cell<u64>,
    /// Whether a [`flush`](Self::flush) task writes the waiting requests.
    flushing: Cell<bool>,
}

impl Link {
    /// Sends the next request. If the socket is full, a task writes it later, so the other
    /// connections of the thread do not have to wait.
    fn send(self: &Rc<Self>) -> Result<(), String> {
        self.queued
            .set(self.queued.get() + self.lane.pattern.request_len);
        if self.flushing.get() || self.write()? {
            return Ok(());
        }

        self.flushing.set(true);
        self.lane.spawn(self.clone().flush());
        Ok(())
    }

    /// Writes waiting requests as soon as the socket takes more, until none is left.
    async fn flush(self: Rc<Self>) -> Result<(), String> {
        while !self.write()? {
            self.writer
                .writable()
                .await
                .map_err(|error| self.failed("write", &error))?;
        }

        self.flushing.set(false);
        Ok(())
    }

    /// Writes what the socket takes at once. Returns whether that was everything.
    fn write(&self) -> Result<bool, String> {
        while self.written.get() < self.queued.get() {
            let waiting = self.queued.get() - self.written.get();
            let bytes = self.lane.pattern.at(self.written.get());
            let len = waiting.min(bytes.len() as u64) as usize;
            match self.writer.try_write(&bytes[..len]) {
                Ok(written) => self.written.set(self.written.get() + written as u64),
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => return Ok(false),
                Err(error) => return Err(self.failed("write", &error)),
            }
        }

        Ok(true)
    }

    /// Reads the replies, compares them with the requests and records their latencies.
    async fn receive(self: Rc<Self>, mut reader: OwnedReadHalf) -> Result<(), String> {
        let Lane {
            schedule, pattern, ..
        } = &*self.lane;
        let mut buffer = vec![0; READ_BUFFER];
        let mut received = 0;
        loop {
            let read = reader
                .read(&mut buffer)
                .await
                .map_err(|error| self.failed("read", &error))?;
            let received_at = Instant::now();
            let replies = received / pattern.request_len;
            if read == 0 {
                return Err(format!(
                    "the server closed connection {} after {replies} replies",
                    self.index
                ));
            }

            let bytes = &buffer[..read];
            if !pattern.matches(received, bytes) {
                return Err(format!(
                    "connection {} got a wrong reply after {replies} right ones, in {:?}",
                    self.index,
                    String::from_utf8_lossy(&bytes[..read.min(200)])
                ));
            }

            received += read as u64;
            if received > self.written.get() {
                return Err(format!(
                    "connection {} got more replies than it sent requests",
                    self.index
                ));
            }

            let mut samples = self.lane.samples.borrow_mut();
            for turn in replies..received / pattern.request_len {
                samples.reply(schedule, schedule.request(self.index, turn), received_at);
            }
        }
    }

    fn failed(&self, action: &str, error: &io::Error) -> String {
        format!("connection {}: {action} failed: {error}", self.index)
    }
}

/// Runs one client thread: opens its connections, waits for the other threads and then sends
/// its part of the schedule.
fn run_thread(load: &Load, gate: &Gate, thread: usize, threads: usize) -> Result<Samples, String> {
    let runtime = Builder::new_current_thread()
        .enable_all()
        .event_interval(REPLIES_PER_TURN)
        .build_local(LocalOptions::default())
        .unwrap_or_else(|error| {
            // The other threads would wait at the gate forever.
            eprintln!("cannot start the runtime of a client thread: {error}");
            process::exit(1);
        });

    let (result, links) = runtime.block_on(async {
        // Neighbouring requests go to different threads, which offsets the pacers against each
        // other.
        let indexes = (thread..load.connections).step_by(threads);
        let concurrency = (connect_concurrency() / threads).max(1);
        let connections = connect_all(load.addr, indexes.len(), concurrency).await;

        let schedule = gate.pass(load);
        let share = schedule.measured() / threads as u64 + 1;
        let lane = Rc::new(Lane {
            schedule,
            pattern: Pattern::new(load.payload),
            samples: RefCell::new(Samples {
                // Growing would copy all samples in the middle of the measurement. The limit
                // only matters for absurd rates.
                latencies: Vec::with_capacity(share.min(1 << 26) as usize),
                send_lags: Vec::with_capacity(share.min(1 << 26) as usize),
                ..Samples::default()
            }),
            failure: RefCell::default(),
        });
        let links: Vec<_> = indexes
            .zip(connections)
            .map(|(index, connection)| link(&lane, index as u64, connection))
            .collect();

        let result = pace(&lane, &links).await.map(|()| lane.samples.take());
        (result, links)
    });

    // The reading tasks share the connections, so they have to go first.
    drop(runtime);
    for link in links {
        reset(link);
    }

    result
}

/// Starts the reading task of a connection and returns the sending side.
fn link(lane: &Rc<Lane>, index: u64, connection: Connection) -> Rc<Link> {
    let Connection { reader, writer } = connection;
    let link = Rc::new(Link {
        lane: lane.clone(),
        index,
        writer,
        queued: Cell::new(0),
        written: Cell::new(0),
        flushing: Cell::new(false),
    });

    // The buffer is empty: `open` has read the only reply so far.
    lane.spawn(link.clone().receive(reader.into_inner()));
    link
}

/// Resets a connection instead of closing it, so that no TIME_WAIT socket is left to use up the
/// local ports before the next run.
fn reset(link: Rc<Link>) {
    let Some(link) = Rc::into_inner(link) else {
        return;
    };

    let _ = socket2::SockRef::from(link.writer.as_ref()).set_linger(Some(Duration::ZERO));

    // Dropping the writer would shut the connection down first, and the server may complete that
    // before the reset.
    link.writer.forget();
}

/// Sends every request of the thread's connections when it is due, then waits for the
/// outstanding replies.
async fn pace(lane: &Lane, links: &[Rc<Link>]) -> Result<(), String> {
    let schedule = &lane.schedule;
    let window_end = schedule.window_end();
    let give_up_at = window_end + REPLY_TIMEOUT;
    let requests = (0..)
        .flat_map(|turn| {
            links
                .iter()
                .map(move |link| (schedule.request(link.index, turn), link))
        })
        .take_while(|(request, _)| *request < schedule.end);

    let mut sent_in_turn = 0;
    for (request, link) in requests {
        let due = schedule.due(request);
        let mut now = Instant::now();
        while now < due || sent_in_turn == REQUESTS_PER_TURN {
            lane.turn().await?;
            sent_in_turn = 0;
            now = Instant::now();
        }

        // A client that cannot send this fast must still come to an end.
        if now >= give_up_at {
            return Ok(());
        }

        link.send()?;
        sent_in_turn += 1;
        if schedule.is_measured(request) {
            let lag = nanos_between(due, now);
            lane.samples.borrow_mut().send_lags.push(lag);
        }
    }

    loop {
        let now = Instant::now();
        if now >= give_up_at || (now >= window_end && !lane.is_waiting()) {
            return Ok(());
        }

        lane.turn().await?;
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{Read, Write},
        net::{TcpListener, TcpStream},
    };

    use super::*;

    /// How a test server treats a connection.
    type Serve = fn(TcpStream) -> io::Result<()>;

    /// Serves every connection on a thread with `serve`, after the line that `open` exchanges.
    fn server(serve: Serve) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            for stream in listener.incoming() {
                let mut stream = stream.unwrap();
                stream.set_nodelay(true).unwrap();
                thread::spawn(move || {
                    let mut hello = [0; 7];
                    stream.read_exact(&mut hello)?;
                    stream.write_all(&hello)?;
                    serve(stream)
                });
            }
        });
        addr
    }

    /// Sends back the bytes as they come, which is all that an echo of lines amounts to.
    fn echo(mut stream: TcpStream) -> io::Result<()> {
        let mut writer = stream.try_clone()?;
        io::copy(&mut stream, &mut writer)?;
        Ok(())
    }

    fn load(addr: SocketAddr, connections: usize, payload: usize, rate: u64) -> Load {
        Load {
            addr,
            connections,
            warmup: 0,
            seconds: 1,
            payload,
            rate,
        }
    }

    #[test]
    fn requests_are_evenly_spaced_over_all_connections() {
        let start = Instant::now();
        let addr = SocketAddr::from(([127, 0, 0, 1], 1));
        let schedule = Schedule::new(
            &Load {
                warmup: 2,
                seconds: 3,
                ..load(addr, 10, 32, 3000)
            },
            start,
        );

        assert_eq!(schedule.due(0), start);
        assert_eq!(schedule.due(3), start + Duration::from_millis(1));
        assert_eq!(
            schedule.due(3_000_000_000_000),
            start + Duration::from_secs(1_000_000_000)
        );
        assert_eq!(schedule.request(7, 0), 7);
        assert_eq!(schedule.request(7, 3), 37);

        assert_eq!(schedule.window_start(), start + Duration::from_secs(2));
        assert_eq!(schedule.window_end(), start + Duration::from_secs(5));
        assert!(!schedule.is_measured(5999));
        assert!(schedule.is_measured(6000));
        assert_eq!(schedule.measured(), 9000);
    }

    #[test]
    fn the_pattern_finds_lost_repeated_and_changed_replies() {
        let pattern = Pattern::new(3);
        let stream = pattern.bytes.repeat(2);
        assert!(stream.starts_with(b"aaa\r\nbbb\r\n"));

        // Any part of the stream, also across the end of the stored bytes.
        let end = pattern.bytes.len();
        assert!(pattern.matches(0, &stream));
        assert!(pattern.matches(end as u64 - 7, &stream[end - 7..end + 9]));
        assert!(pattern.matches(3 * end as u64 + 2, &stream[2..20]));

        assert!(!pattern.matches(0, b"bbb\r\n"));
        assert!(!pattern.matches(0, b"aaa\r\naaa\r\n"));
        assert!(!pattern.matches(0, b"aaaa\r\n"));
        assert!(!pattern.matches(0, b"aaa\n\r"));
    }

    #[test]
    fn an_empty_payload_still_has_lines() {
        let pattern = Pattern::new(0);

        assert_eq!(pattern.request_len, 2);
        assert!(pattern.matches(4, b"\r\n\r"));
    }

    #[test]
    fn every_measured_request_is_recorded_once() {
        let client = Client::start(Load {
            warmup: 1,
            ..load(server(echo), 7, 32, 2000)
        });

        let samples = client.finish().unwrap();

        assert_eq!(samples.latencies.len(), 2000);
        assert_eq!(samples.send_lags.len(), 2000);
    }

    #[test]
    fn a_full_socket_neither_loses_nor_reorders_requests() {
        // 256 MB in a second for a server that does not read for the first 500 ms: more than
        // the socket buffers hold.
        let slow = |stream: TcpStream| {
            thread::sleep(Duration::from_millis(500));
            echo(stream)
        };
        let client = Client::start(load(server(slow), 2, 256 * 1024, 1000));

        let samples = client.finish().unwrap();

        assert_eq!(samples.latencies.len(), 1000);

        // The server starts to read about 400 ms after the first request. The requests that were
        // due in the first 50 ms waited for all of that time.
        let waited = |latency: &&u64| **latency >= 100_000_000;
        assert!(samples.latencies.iter().filter(waited).count() >= 50);
    }

    #[test]
    fn wrong_replies_and_lost_connections_fail_the_run() {
        let wrong = |mut stream: TcpStream| {
            let mut request = [0; 34];
            stream.read_exact(&mut request)?;
            request[5] = b'?';
            stream.write_all(&request)?;
            echo(stream)
        };
        let twice = |mut stream: TcpStream| {
            let mut request = [0; 34];
            stream.read_exact(&mut request)?;
            stream.write_all(&request.repeat(2))?;
            echo(stream)
        };
        let closing = |mut stream: TcpStream| stream.read_exact(&mut [0; 34]);
        let cases: [(Serve, &str); 3] = [
            (wrong, "got a wrong reply after 0 right ones"),
            (twice, "connection 0 got"),
            (closing, "connection 0"),
        ];

        for (serve, expected) in cases {
            let mut client = Client::start(load(server(serve), 1, 32, 100));

            // The failure ends the wait early.
            let window_end = client.schedule.window_end();
            let error = client.wait_until(window_end).unwrap_err();

            assert!(error.contains(expected), "{error}");
            assert!(Instant::now() < window_end);
        }
    }
}
