//! One task owns each KCP engine. The application can be blocked in a handler or
//! waiting for send capacity while the task continues to process ACKs and timeouts.

use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
    time::Duration,
};

use bytes::{Buf, Bytes};
use kcp_core::{KcpEngine, KcpHeader};
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    sync::{mpsc, oneshot},
    task::JoinHandle,
    time::{Instant, sleep_until},
};
use tokio_util::sync::PollSender;

use crate::{KcpConfig, listener::Route};

enum Link {
    Server(Route),
    #[cfg(feature = "client")]
    Client {
        socket: tokio::net::UdpSocket,
        /// The datagram that completed the handshake, received before the engine existed.
        pending: Option<Bytes>,
        buffer: Vec<u8>,
        conv: u32,
        window: u32,
        limit: usize,
    },
}

impl Link {
    async fn recv(&mut self) -> io::Result<Bytes> {
        match self {
            Self::Server(route) => route
                .incoming
                .recv()
                .await
                .ok_or(io::ErrorKind::ConnectionAborted.into()),
            #[cfg(feature = "client")]
            Self::Client {
                socket,
                pending,
                buffer,
                conv,
                window,
                limit,
            } => {
                if let Some(packet) = pending.take() {
                    return Ok(packet);
                }

                loop {
                    let n = socket.recv(buffer).await?;
                    let packet = &buffer[..n];
                    if crate::packet::inspect_received(packet, *conv, *window, *limit).is_some() {
                        return Ok(Bytes::copy_from_slice(packet));
                    }
                }
            }
        }
    }

    async fn send(&self, data: &[u8]) -> io::Result<()> {
        match self {
            Self::Server(route) => route.socket.send_to(data, route.peer).await?,
            #[cfg(feature = "client")]
            Self::Client { socket, .. } => socket.send(data).await?,
        };
        Ok(())
    }
}

// Flush markers share the data queue so they cannot overtake a preceding write.
enum Write {
    Data(Bytes),
    Flush(oneshot::Sender<()>),
}

pub(crate) struct KcpStream {
    task: Option<JoinHandle<io::Result<()>>>,
    reads: mpsc::Receiver<Bytes>,
    tail: Arc<Mutex<VecDeque<io::Result<Bytes>>>>,
    current: Bytes,
    writes: PollSender<Write>,
    flushing: Option<oneshot::Receiver<()>>,
    mss: usize,
}

#[cfg(feature = "client")]
pub(crate) fn client_buffer_len(limit: usize) -> usize {
    if cfg!(windows) {
        65_536
    } else {
        limit + 1
    }
}

impl KcpStream {
    pub(crate) fn server(route: Route, config: &KcpConfig) -> Self {
        let conv = route.conv;
        Self::start(Link::Server(route), conv, config)
    }

    /// The engine receives `pending` before any other datagram: it may hold the server's first
    /// data.
    #[cfg(feature = "client")]
    pub(crate) fn client(
        socket: tokio::net::UdpSocket,
        conv: u32,
        pending: Option<Bytes>,
        config: &KcpConfig,
    ) -> Self {
        let limit = config.receive_limit();
        let link = Link::Client {
            socket,
            pending,
            buffer: vec![0; client_buffer_len(limit)],
            conv,
            window: config.core.rcv_wnd,
            limit,
        };
        Self::start(link, conv, config)
    }

    fn start(link: Link, conv: u32, config: &KcpConfig) -> Self {
        let (writes, outgoing) = mpsc::channel(16);
        let (incoming, reads) = mpsc::channel(16);
        let mut engine = KcpEngine::new(conv, config.core.clone());
        let window = config.core.snd_wnd as usize;
        let keep_alive = config.keep_alive;

        let tail = Arc::new(Mutex::new(VecDeque::new()));
        let remaining = tail.clone();
        let task = tokio::spawn(async move {
            let mut delivery = None;
            let result = run(
                link,
                &mut engine,
                window,
                keep_alive,
                outgoing,
                &incoming,
                &mut delivery,
            )
            .await;

            // The socket has been released. Save complete, already acknowledged messages
            // before closing the channel, even if its reader is stalled. The receive window
            // bounds this tail and only the terminal path takes the lock.
            let mut tail = remaining.lock().unwrap();
            if let Some(data) = delivery {
                tail.push_back(Ok(data));
            }
            while let Ok(Some(data)) = engine.recv() {
                tail.push_back(Ok(data));
            }
            if let Err(error) = &result {
                tail.push_back(Err(error.kind().into()));
            }
            result
        });
        Self {
            task: Some(task),
            reads,
            tail,
            current: Bytes::new(),
            writes: PollSender::new(writes),
            flushing: None,
            mss: config.core.mtu as usize - KcpHeader::SIZE,
        }
    }
}

impl Drop for KcpStream {
    fn drop(&mut self) {
        // The framework can cancel shutdown at its close deadline.
        if let Some(task) = self.task.take() {
            task.abort();
        }
    }
}

impl AsyncRead for KcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.current.is_empty() {
            let data = match ready!(self.reads.poll_recv(cx)) {
                Some(bytes) => bytes,
                None => match self.tail.lock().unwrap().pop_front() {
                    Some(item) => item?,
                    None => return Poll::Ready(Ok(())),
                },
            };
            self.current = data;
        }

        let len = self.current.len().min(buf.remaining());
        buf.put_slice(&self.current[..len]);
        if len == self.current.len() {
            self.current = Bytes::new();
        } else {
            self.current.advance(len);
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for KcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        if data.is_empty() {
            return Poll::Ready(Ok(0));
        }
        if self.flushing.is_some() {
            ready!(self.as_mut().poll_flush(cx))?;
        }

        ready!(self.writes.poll_reserve(cx)).map_err(|_| io::ErrorKind::BrokenPipe)?;
        let len = data.len().min(self.mss);
        self.writes
            .send_item(Write::Data(Bytes::copy_from_slice(&data[..len])))
            .map_err(|_| io::ErrorKind::BrokenPipe)?;
        Poll::Ready(Ok(len))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        if self.flushing.is_none() {
            ready!(self.writes.poll_reserve(cx)).map_err(|_| io::ErrorKind::BrokenPipe)?;
            let (sent, received) = oneshot::channel();
            self.writes
                .send_item(Write::Flush(sent))
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            self.flushing = Some(received);
        }

        let flushed = ready!(Pin::new(self.flushing.as_mut().unwrap()).poll(cx));
        self.flushing = None;
        Poll::Ready(flushed.map_err(|_| io::ErrorKind::BrokenPipe.into()))
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        self.writes.close();
        let Some(task) = self.task.as_mut() else {
            return Poll::Ready(Ok(()));
        };

        let result = ready!(Pin::new(task).poll(cx));
        self.task = None;
        Poll::Ready(result.map_err(io::Error::other)?)
    }
}

async fn run(
    mut link: Link,
    engine: &mut KcpEngine,
    window: usize,
    keep_alive: Duration,
    mut outgoing: mpsc::Receiver<Write>,
    incoming: &mpsc::Sender<Bytes>,
    delivery: &mut Option<Bytes>,
) -> io::Result<()> {
    let mut closing = false;
    let mut probe = Instant::now() + keep_alive;
    let mut silent = 0;
    loop {
        let next = Duration::from_millis(u64::from(engine.check().max(1)));
        let deadline = probe.min(Instant::now() + next);
        tokio::select! {
            packet = link.recv() => {
                engine.input(packet?).map_err(io::Error::other)?;
                probe = Instant::now() + keep_alive;
                silent = 0;
            }
            command = outgoing.recv(), if !closing && engine.send_queue_len() < window => {
                match command {
                    Some(Write::Data(data)) => engine.send(data).map_err(io::Error::other)?,
                    Some(Write::Flush(done)) => {
                        // The previous iteration flushed all writes up to this marker.
                        let _ = done.send(());
                        continue;
                    }
                    None => closing = true,
                }
            }
            slot = incoming.reserve(), if delivery.is_some() => {
                let Ok(slot) = slot else {
                    return Ok(());
                };
                slot.send(delivery.take().unwrap());
            }
            () = sleep_until(deadline) => {}
        }

        // Never discard acknowledged data. When the application is slow, leave further
        // segments in KCP's receive window while still servicing the network.
        if delivery.is_none() {
            *delivery = engine.recv().map_err(io::Error::other)?;
        }

        if Instant::now() >= probe {
            silent += 1;
            if silent >= 3 {
                return Err(io::ErrorKind::TimedOut.into());
            }
            probe = Instant::now() + keep_alive;
            engine.keep_alive_probe().map_err(io::Error::other)?;
        } else {
            engine.flush().map_err(io::Error::other)?;
        }

        for packet in engine.drain_output() {
            link.send(&packet).await?;
        }
        if closing && !engine.has_unsent_data() {
            return Ok(());
        }
    }
}
