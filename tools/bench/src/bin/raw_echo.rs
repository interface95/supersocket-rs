//! Echo servers without a framework, as the baselines for `examples/bench_echo`: they show what
//! Tokio and the kernel allow for the same line protocol. (`raw_server` is the baseline for the
//! protocol of `examples/bench_pipeline`.)
//!
//! ```sh
//! cargo build --release -p supersocket-bench --bin raw_echo
//! BENCH_RUNTIME=threads target/release/raw_echo
//! ```
//!
//! Every line ends in CRLF and is sent back as it came. The server decodes each line into a
//! `String` of its own before the application sees it, because every server in the comparison
//! does, and answers all the lines of one read with one write. A line that is not UTF-8 or grows
//! past 1 MiB closes the connection.
//!
//! Environment variables:
//!
//! - `BENCH_PORT` (default 4040): the port on 127.0.0.1. The backlog is 1024.
//! - `BENCH_RUNTIME`: `tokio`, the default, runs one task per connection on a multi-thread
//!   runtime with the settings of `#[tokio::main]`. `threads` uses blocking sockets of `std::net`
//!   and one OS thread per connection. Their stacks have 128 KiB instead of the usual 2 MiB:
//!   serving a line needs little stack, and 10,000 connections then reserve 1.2 GiB of address
//!   space instead of 20 GiB. Only the pages that a thread touches use memory.
//!
//! Once it accepts connections, it prints `LISTENING 127.0.0.1:<port> runtime=<runtime>`.

use std::{
    env,
    hint::black_box,
    io::{self, BufRead, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    thread,
};

use socket2::{Domain, Socket, Type};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// The receive buffer that every connection starts with.
const BUFFER: usize = 4096;

/// The longest line, like the default `max_package_length` of the framework. A buffer never
/// grows past it.
const MAX_LINE: usize = 1024 * 1024;

/// The stack of a connection's thread with `BENCH_RUNTIME=threads`.
const STACK: usize = 128 * 1024;

/// The application: answers a line with the same text.
fn echo(text: String, replies: &mut Vec<u8>) {
    // Without this the compiler could copy straight from the receive buffer and drop the
    // `String`, which is part of the workload.
    let text = black_box(text);
    replies.extend_from_slice(text.as_bytes());
    replies.extend_from_slice(b"\r\n");
}

/// The receive buffer of a connection, which cuts the received bytes into lines.
struct Lines {
    /// The first `filled` bytes hold a line that has not arrived completely, the rest is free.
    buffer: Vec<u8>,
    filled: usize,
}

impl Lines {
    fn new() -> Self {
        Self {
            buffer: vec![0; BUFFER],
            filled: 0,
        }
    }

    /// The free part of the buffer, for the next read. The buffer only grows when a single line
    /// fills it.
    fn free(&mut self) -> io::Result<&mut [u8]> {
        if self.filled == self.buffer.len() {
            if self.filled >= MAX_LINE {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "the line is too long",
                ));
            }

            self.buffer.resize(self.buffer.len() * 2, 0);
        }

        Ok(&mut self.buffer[self.filled..])
    }

    /// Takes in the `read` bytes that a read put into [`free`](Self::free) and appends the
    /// replies to all complete lines to `replies`. Returns `false` once the connection must
    /// close, because a line is not UTF-8.
    fn answer(&mut self, read: usize, replies: &mut Vec<u8>) -> bool {
        // The bytes of earlier reads hold no complete line, so only the new ones are searched. A
        // CR that arrived earlier is found by looking back from the LF.
        let mut searched = self.filled;
        self.filled += read;
        let mut start = 0;
        while let Some(offset) = find_line_feed(&self.buffer[searched..self.filled]) {
            let line_feed = searched + offset;
            searched = line_feed + 1;

            // An LF without a CR before it belongs to the text.
            let Some(text) = self.buffer[start..line_feed].strip_suffix(b"\r") else {
                continue;
            };
            let Ok(text) = std::str::from_utf8(text) else {
                return false;
            };
            echo(text.to_owned(), replies);
            start = searched;
        }

        self.buffer.copy_within(start..self.filled, 0);
        self.filled -= start;
        true
    }
}

/// The position of the first LF.
fn find_line_feed(mut bytes: &[u8]) -> Option<usize> {
    let all = bytes;

    // The standard library offers its fast `memchr` for byte slices only through `BufRead`. It
    // returns how many bytes it skipped, with the LF if there is one. Reading from a slice
    // cannot fail.
    let skipped = bytes.skip_until(b'\n').ok()?;
    all[..skipped].ends_with(b"\n").then(|| skipped - 1)
}

/// Serves a connection on a Tokio task.
async fn serve_task(mut stream: tokio::net::TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut lines = Lines::new();
    let mut replies = Vec::new();
    loop {
        let read = stream.read(lines.free()?).await?;
        if read == 0 {
            return Ok(());
        }

        let open = lines.answer(read, &mut replies);
        stream.write_all(&replies).await?;
        replies.clear();
        if !open {
            return Ok(());
        }
    }
}

/// Serves a connection on a thread of its own.
fn serve_thread(mut stream: TcpStream) -> io::Result<()> {
    stream.set_nodelay(true)?;
    let mut lines = Lines::new();
    let mut replies = Vec::new();
    loop {
        let read = stream.read(lines.free()?)?;
        if read == 0 {
            return Ok(());
        }

        let open = lines.answer(read, &mut replies);
        stream.write_all(&replies)?;
        replies.clear();
        if !open {
            return Ok(());
        }
    }
}

/// A listener on 127.0.0.1:`port`. `TcpListener::bind` would not let us choose the backlog.
fn listen(port: u16) -> io::Result<TcpListener> {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None)?;

    // On Windows SO_REUSEADDR would let the socket take a port in use.
    #[cfg(not(windows))]
    socket.set_reuse_address(true)?;
    socket.bind(&SocketAddr::from(([127, 0, 0, 1], port)).into())?;
    socket.listen(1024)?;
    Ok(socket.into())
}

/// A client that gave up before it was accepted is no reason to stop the server.
fn given_up(error: &io::Error) -> bool {
    error.kind() == io::ErrorKind::ConnectionAborted
}

fn run_tokio(listener: TcpListener) -> io::Result<()> {
    listener.set_nonblocking(true)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let listener = tokio::net::TcpListener::from_std(listener)?;
        loop {
            let stream = match listener.accept().await {
                Ok((stream, _)) => stream,
                Err(error) if given_up(&error) => continue,
                Err(error) => return Err(error),
            };

            // A connection that fails has only ended early.
            tokio::spawn(async move {
                let _ = serve_task(stream).await;
            });
        }
    })
}

fn run_threads(listener: TcpListener) -> io::Result<()> {
    loop {
        let stream = match listener.accept() {
            Ok((stream, _)) => stream,
            Err(error) if given_up(&error) => continue,
            Err(error) => return Err(error),
        };

        // A connection that fails has only ended early. Without a thread for a connection the
        // server stops, since a measurement with fewer connections would be misleading.
        thread::Builder::new().stack_size(STACK).spawn(move || {
            let _ = serve_thread(stream);
        })?;
    }
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let port = match env::var("BENCH_PORT") {
        Ok(port) => port
            .parse()
            .map_err(|_| "BENCH_PORT must be a port number")?,
        Err(_) => 4040,
    };
    let runtime = env::var("BENCH_RUNTIME").unwrap_or_else(|_| "tokio".into());
    let run = match runtime.as_str() {
        "tokio" => run_tokio,
        "threads" => run_threads,
        _ => return Err("BENCH_RUNTIME must be tokio or threads".into()),
    };

    let listener = listen(port)?;
    println!("LISTENING {} runtime={runtime}", listener.local_addr()?);
    run(listener)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Receives `bytes` in one read, or several if the buffer has less space.
    fn receive(lines: &mut Lines, mut bytes: &[u8], replies: &mut Vec<u8>) -> bool {
        while !bytes.is_empty() {
            let free = lines.free().unwrap();
            let read = free.len().min(bytes.len());
            free[..read].copy_from_slice(&bytes[..read]);
            bytes = &bytes[read..];
            if !lines.answer(read, replies) {
                return false;
            }
        }

        true
    }

    #[test]
    fn a_line_may_be_split_anywhere() {
        let request = "hé\r\n\r\nnext\r\n".as_bytes();
        for split in 0..=request.len() {
            let mut lines = Lines::new();
            let mut replies = Vec::new();

            assert!(receive(&mut lines, &request[..split], &mut replies));
            assert!(receive(&mut lines, &request[split..], &mut replies));

            assert_eq!(replies, request, "split at {split}");
            assert_eq!(lines.filled, 0);
        }
    }

    #[test]
    fn a_line_may_arrive_byte_by_byte() {
        let mut lines = Lines::new();
        let mut replies = Vec::new();

        for byte in b"hello\r" {
            assert!(receive(&mut lines, &[*byte], &mut replies));
            assert!(replies.is_empty());
        }
        assert!(receive(&mut lines, b"\n", &mut replies));

        assert_eq!(replies, b"hello\r\n");
    }

    #[test]
    fn all_lines_of_a_read_are_answered_in_order() {
        let mut lines = Lines::new();
        let mut replies = Vec::new();
        let request: String = (0..500).map(|line| format!("{line}\r\n")).collect();
        assert!(request.len() < BUFFER);

        let mut received = request.clone().into_bytes();
        received.extend_from_slice(b"rest");
        assert!(receive(&mut lines, &received, &mut replies));

        assert_eq!(replies, request.as_bytes());
        assert_eq!(&lines.buffer[..lines.filled], b"rest");
        assert_eq!(lines.buffer.len(), BUFFER);

        replies.clear();
        assert!(receive(&mut lines, b" of it\r\n", &mut replies));
        assert_eq!(replies, b"rest of it\r\n");
    }

    #[test]
    fn a_lone_line_feed_or_carriage_return_belongs_to_the_text() {
        let mut lines = Lines::new();
        let mut replies = Vec::new();

        assert!(receive(&mut lines, b"\na\nb\rc\r\r\n", &mut replies));

        assert_eq!(replies, b"\na\nb\rc\r\r\n");
        assert_eq!(lines.filled, 0);
    }

    #[test]
    fn the_buffer_grows_only_for_a_line_that_needs_it() {
        let mut lines = Lines::new();
        let mut replies = Vec::new();

        // Many times the buffer, but in short lines.
        let short = b"0123456789abcdef0123456789abcdef\r\n".repeat(1000);
        assert!(receive(&mut lines, &short, &mut replies));
        assert_eq!(replies, short);
        assert_eq!(lines.buffer.len(), BUFFER);

        replies.clear();
        let mut long = vec![b'x'; 3 * BUFFER];
        long.extend_from_slice(b"\r\nshort\r\n");
        assert!(receive(&mut lines, &long, &mut replies));
        assert_eq!(replies, long);
        assert_eq!(lines.buffer.len(), 4 * BUFFER);
    }

    #[test]
    fn an_endless_line_is_an_error() {
        let mut lines = Lines::new();
        let mut replies = Vec::new();

        assert!(receive(&mut lines, &vec![b'x'; MAX_LINE], &mut replies));

        assert!(lines.free().is_err());
        assert_eq!(lines.buffer.len(), MAX_LINE);
        assert!(replies.is_empty());
    }

    #[test]
    fn invalid_utf8_closes_after_the_lines_before_it() {
        let mut lines = Lines::new();
        let mut replies = Vec::new();

        assert!(!receive(
            &mut lines,
            b"good\r\n\xff\xfe\r\nlater\r\n",
            &mut replies
        ));

        assert_eq!(replies, b"good\r\n");
    }

    #[test]
    fn both_runtimes_serve_the_same_protocol() {
        for run in [run_tokio, run_threads] {
            let listener = listen(0).unwrap();
            let address = listener.local_addr().unwrap();
            thread::spawn(move || run(listener));
            let mut client = TcpStream::connect(address).unwrap();
            let mut request = b"one\r\ntwo\r\n".to_vec();
            request.resize(request.len() + 2 * BUFFER, b'x');
            request.extend_from_slice(b"\r\n");

            client.write_all(&request).unwrap();
            let mut reply = vec![0; request.len()];
            client.read_exact(&mut reply).unwrap();
            assert_eq!(reply, request);

            client.write_all(b"last\r\n\xff\r\n").unwrap();
            let mut rest = Vec::new();
            client.read_to_end(&mut rest).unwrap();
            assert_eq!(rest, b"last\r\n");
        }
    }
}
