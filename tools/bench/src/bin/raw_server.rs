//! A server for the protocol of `examples/bench_pipeline`, written directly on Tokio without
//! supersocket, as a baseline: it shows how close the framework comes to what the runtime and
//! the kernel allow. One task per connection reads, answers every complete line of the read and
//! writes the replies of one read together. Sessions keep their name and ECHO count, but there
//! is no middleware, session limit, timeout or graceful shutdown; stop it with Ctrl+C. Like
//! `bench_pipeline`, it listens on 127.0.0.1 with backlog 1024, 4096-byte socket buffers and
//! `TCP_NODELAY`, and closes a connection without a reply when a line is not UTF-8 or grows past
//! 4096 bytes.
//!
//! ```sh
//! cargo build --release -p supersocket-bench --bin raw_server
//! BENCH_THREADS=6 BENCH_RUNTIME=percore target/release/raw_server
//! ```
//!
//! Environment variables:
//!
//! - `BENCH_PORT` (default 4040) and `BENCH_THREADS` (default 8), as in `bench_pipeline`.
//! - `BENCH_RUNTIME`: `multithread`, the default, accepts and serves on one multi-thread runtime.
//!   `percore` runs `BENCH_THREADS` threads, each with a current-thread runtime and a listener
//!   of its own bound to the port with `SO_REUSEPORT` (Unix except Solaris, illumos, Cygwin and
//!   NuttX). If one of them cannot listen or stops accepting, the process exits.
//! - `RAW_WRITER_TASK=1`: instead of writing replies itself, the reading task queues them for a
//!   writer task of the connection, as the framework's send queue does. This measures the cost of
//!   that hand-over.
//! - `RT_EVENT_INTERVAL`, `RT_GLOBAL_QUEUE_INTERVAL`, `RT_MAX_IO_EVENTS` and
//!   `RT_MAX_IO_EVENTS_BUSY`: Tokio runtime settings, as in `bench_pipeline`. The other `RT_*`
//!   variables of `bench_pipeline`, `RT_DISABLE_LIFO` and `RT_METRICS`, have no effect here.

use std::{
    env, io,
    str::FromStr,
    sync::{Arc, Mutex, mpsc},
    thread,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpListener, TcpSocket, TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    runtime::{Builder, Runtime},
    sync::Notify,
};

type BenchResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// The longest line, like `max_package_length` in `bench_pipeline`.
const MAX_LINE: usize = 4096;

#[derive(Default)]
struct State {
    name: Option<String>,
    count: u64,
}

fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= 32
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || byte == b'_')
}

/// Appends the reply to one line; `false` once the connection must close. A line that is not
/// UTF-8 closes it without a reply, as it fails the framework's command line filter.
fn reply(state: &mut State, line: &[u8], out: &mut Vec<u8>) -> bool {
    let Ok(line) = std::str::from_utf8(line) else {
        return false;
    };
    let (key, body) = line.split_once(' ').unwrap_or((line, ""));
    match key {
        "ECHO" => {
            if state.name.is_none() {
                out.extend_from_slice(b"ERR set NAME first\r\n");
            } else if body.trim().is_empty() || body.chars().any(char::is_control) {
                out.extend_from_slice(b"ERR invalid echo\r\n");
            } else {
                out.extend_from_slice(b"OK echo=");
                out.extend_from_slice(body.as_bytes());
                out.extend_from_slice(b"\r\n");
                state.count += 1;
            }
        }
        "NAME" => {
            let name = body.trim();
            if valid_name(name) {
                out.extend_from_slice(format!("OK name={name}\r\n").as_bytes());
                state.name = Some(name.to_owned());
            } else {
                out.extend_from_slice(b"ERR invalid name\r\n");
            }
        }
        "STATS" if body.trim().is_empty() => {
            out.extend_from_slice(format!("OK count={}\r\n", state.count).as_bytes());
        }
        "WHOAMI" if body.trim().is_empty() => {
            let name = state.name.as_deref().unwrap_or("anonymous");
            out.extend_from_slice(format!("OK name={name}\r\n").as_bytes());
        }
        "QUIT" if body.trim().is_empty() => {
            out.extend_from_slice(b"BYE\r\n");
            return false;
        }
        "STATS" | "WHOAMI" | "QUIT" => {
            out.extend_from_slice(format!("ERR usage: {key}\r\n").as_bytes());
        }
        _ => out.extend_from_slice(b"ERR unknown command\r\n"),
    }

    true
}

/// Appends the replies to the complete lines in `buf` to `out` and removes those lines;
/// `false` once the connection must close.
fn answer(state: &mut State, buf: &mut Vec<u8>, out: &mut Vec<u8>) -> bool {
    let mut start = 0;
    let mut open = true;
    while let Some(end) = buf[start..].windows(2).position(|pair| pair == b"\r\n") {
        open = reply(state, &buf[start..start + end], out);
        start += end + 2;
        if !open {
            break;
        }
    }

    buf.drain(..start);
    open
}

/// Serves a connection, writing the replies of each read with one call.
async fn serve(mut stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    stream.write_all(b"READY\r\n").await?;
    let mut state = State::default();
    let mut buf = Vec::with_capacity(MAX_LINE);
    let mut out = Vec::with_capacity(1024);
    loop {
        if buf.len() >= MAX_LINE || stream.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }

        let open = answer(&mut state, &mut buf, &mut out);
        stream.write_all(&out).await?;
        out.clear();
        if !open {
            return stream.shutdown().await;
        }
    }
}

/// Serves a connection like [`serve`], but hands the replies to a writer task of the
/// connection through a [`ReplyQueue`].
async fn serve_with_writer(stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let (mut reader, writer) = stream.into_split();
    let queue = Arc::new(ReplyQueue::default());
    let writing = tokio::spawn({
        let queue = queue.clone();
        async move { queue.write_to(writer).await }
    });

    queue.push(b"READY\r\n");
    let read = read_requests(&mut reader, &queue).await;

    // However reading ended, the writer sends what is queued and then shuts the socket down.
    queue.close();
    let written = writing.await.map_err(io::Error::other)?;
    read.and(written)
}

/// Reads requests and queues their replies until the connection ends or must close.
async fn read_requests(reader: &mut OwnedReadHalf, queue: &ReplyQueue) -> io::Result<()> {
    let mut state = State::default();
    let mut buf = Vec::with_capacity(MAX_LINE);
    let mut out = Vec::with_capacity(1024);
    loop {
        if buf.len() >= MAX_LINE || reader.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }

        let open = answer(&mut state, &mut buf, &mut out);
        queue.push(&out);
        out.clear();
        if !open {
            return Ok(());
        }
    }
}

/// Replies that wait for the writer task of a connection.
#[derive(Default)]
struct ReplyQueue {
    pending: Mutex<Pending>,
    ready: Notify,
}

/// The queued bytes, and whether the reader has finished. Both share one lock, so a writer that
/// finds the queue closed has already taken every reply.
#[derive(Default)]
struct Pending {
    data: Vec<u8>,
    closed: bool,
}

impl ReplyQueue {
    fn push(&self, data: &[u8]) {
        let mut pending = self.pending.lock().unwrap();
        let first = pending.data.is_empty();
        pending.data.extend_from_slice(data);
        drop(pending);
        if first {
            self.ready.notify_one();
        }
    }

    fn close(&self) {
        self.pending.lock().unwrap().closed = true;
        self.ready.notify_one();
    }

    /// Writes the queued replies until the queue is closed and empty, then shuts the socket down.
    async fn write_to(&self, mut writer: OwnedWriteHalf) -> io::Result<()> {
        loop {
            let (data, closed) = {
                let mut pending = self.pending.lock().unwrap();
                (std::mem::take(&mut pending.data), pending.closed)
            };
            if !data.is_empty() {
                writer.write_all(&data).await?;
                continue;
            }

            if closed {
                return writer.shutdown().await;
            }

            self.ready.notified().await;
        }
    }
}

/// How replies reach the socket.
#[derive(Clone, Copy)]
enum Writes {
    /// The task of the connection writes them, see [`serve`].
    Inline,
    /// A writer task of the connection writes them, see [`serve_with_writer`].
    Task,
}

/// Listens on 127.0.0.1:`port` and serves every connection on a task of its own until
/// accepting fails.
async fn listen_and_serve(port: u16, reuse_port: bool, writes: Writes) -> io::Result<()> {
    let listener = listen(port, reuse_port)?;
    loop {
        let (stream, _) = listener.accept().await?;
        match writes {
            Writes::Inline => tokio::spawn(async move {
                let _ = serve(stream).await;
            }),
            Writes::Task => tokio::spawn(async move {
                let _ = serve_with_writer(stream).await;
            }),
        };
    }
}

/// A listener on 127.0.0.1:`port` with the socket options of `bench_pipeline`.
fn listen(port: u16, reuse_port: bool) -> io::Result<TcpListener> {
    let socket = TcpSocket::new_v4()?;

    // As in the framework: on Windows SO_REUSEADDR would let a socket take a port in use.
    #[cfg(not(windows))]
    socket.set_reuseaddr(true)?;
    if reuse_port {
        set_reuse_port(&socket)?;
    }

    socket.set_recv_buffer_size(4096)?;
    socket.set_send_buffer_size(4096)?;
    socket.bind(([127, 0, 0, 1], port).into())?;
    socket.listen(1024)
}

fn set_reuse_port(socket: &TcpSocket) -> io::Result<()> {
    // The platforms where Tokio offers SO_REUSEPORT.
    #[cfg(all(
        unix,
        not(target_os = "solaris"),
        not(target_os = "illumos"),
        not(target_os = "cygwin"),
        not(target_os = "nuttx"),
    ))]
    {
        socket.set_reuseport(true)
    }

    #[cfg(not(all(
        unix,
        not(target_os = "solaris"),
        not(target_os = "illumos"),
        not(target_os = "cygwin"),
        not(target_os = "nuttx"),
    )))]
    {
        let _ = socket;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "BENCH_RUNTIME=percore needs SO_REUSEPORT, which this system does not offer",
        ))
    }
}

/// The positive integer in the variable `name`, or `None` if it is not set.
fn env_positive<T: FromStr + PartialEq + From<u8>>(name: &str) -> BenchResult<Option<T>> {
    let value = match env::var(name) {
        Ok(value) => value,
        Err(env::VarError::NotPresent) => return Ok(None),
        Err(error) => return Err(format!("{name}: {error}").into()),
    };
    match value.parse::<T>() {
        Ok(number) if number != T::from(0) => Ok(Some(number)),
        _ => Err(format!("{name} must be a positive integer").into()),
    }
}

/// Builds a runtime with I/O, timers and the `RT_*` settings.
fn build_runtime(builder: &mut Builder) -> BenchResult<Runtime> {
    builder.enable_all();
    if let Some(interval) = env_positive("RT_EVENT_INTERVAL")? {
        builder.event_interval(interval);
    }

    if let Some(interval) = env_positive("RT_GLOBAL_QUEUE_INTERVAL")? {
        builder.global_queue_interval(interval);
    }

    if let Some(events) = env_positive("RT_MAX_IO_EVENTS")? {
        builder.max_io_events_per_tick(events);
    }

    if let Some(events) = env_positive("RT_MAX_IO_EVENTS_BUSY")? {
        builder.max_io_events_per_busy_tick(events);
    }

    Ok(builder.build()?)
}

/// Runs a current-thread runtime with a listener of its own on each of `threads` threads, until
/// one of them fails.
fn run_per_core(port: u16, threads: usize, writes: Writes) -> BenchResult<()> {
    let (stopped, first_stopped) = mpsc::channel();
    for index in 0..threads {
        let runtime = build_runtime(&mut Builder::new_current_thread())?;
        let stopped = stopped.clone();
        thread::Builder::new()
            .name(format!("server-{index}"))
            .spawn(move || {
                let _ = stopped.send(runtime.block_on(listen_and_serve(port, true, writes)));
            })?;
    }

    // Only the threads hold senders now, so `recv` fails rather than waits if they all end.
    drop(stopped);
    first_stopped.recv()??;
    Ok(())
}

fn main() -> BenchResult<()> {
    let port = env_positive("BENCH_PORT")?.unwrap_or(4040);
    let threads = env_positive("BENCH_THREADS")?.unwrap_or(8);
    let writes = if env::var("RAW_WRITER_TASK").is_ok_and(|value| value == "1") {
        Writes::Task
    } else {
        Writes::Inline
    };

    match env::var("BENCH_RUNTIME").as_deref() {
        Err(env::VarError::NotPresent) | Ok("multithread") => {
            let runtime = build_runtime(Builder::new_multi_thread().worker_threads(threads))?;
            runtime.block_on(listen_and_serve(port, false, writes))?;
            Ok(())
        }
        Ok("percore") => run_per_core(port, threads, writes),
        _ => Err("BENCH_RUNTIME must be multithread or percore".into()),
    }
}
