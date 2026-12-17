use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use bytes::Bytes;
use supersocket_client::{Connection, Connector, Endpoint};
use tokio::{
    net::UdpSocket,
    time::{Instant, sleep, timeout_at},
};

use crate::{
    KcpConfig, KcpHandshake,
    packet::{confirmation, hello, inspect_received, parse_hello},
    stream::KcpStream,
};

/// How often a hello or a confirmation is repeated until the server answers it.
const RETRY: Duration = Duration::from_millis(250);

/// Opens a KCP stream for [`ClientBuilder::transport`](supersocket_client::ClientBuilder::transport).
///
/// In standard mode, connecting creates a local UDP socket without waiting for the peer.
/// The server first sees the connection when the client sends data. In SuperSocket mode,
/// connecting waits for the peer to assign a conversation ID, then repeats a KCP window size
/// and window probe with it every 250 ms until the server's KCP engine answers, which takes one
/// round trip more than the hello. A Rust listener starts that engine when `accept` returns the
/// session, so `connect` returns once the server has accepted the session, before either side
/// sends data. A server at its
/// [connection limit](supersocket_server::ServerOptions::max_connections) can hold one accepted
/// session until a slot frees, so its `on_connected` may run later. `connect` fails with
/// [`TimedOut`](io::ErrorKind::TimedOut) if this takes longer than the handshake timeout, which
/// includes a server that closes the session before its engine answers.
#[derive(Debug, Clone, Default)]
pub struct KcpConnector {
    config: KcpConfig,
    local_addr: Option<SocketAddr>,
    conv: Option<u32>,
}

impl KcpConnector {
    /// Creates a connector that opens a fresh UDP socket for every connection.
    pub fn new(config: KcpConfig) -> Self {
        Self {
            config,
            local_addr: None,
            conv: None,
        }
    }

    /// Binds the UDP socket to this address and skips targets of the other IP family.
    pub fn local_addr(mut self, address: SocketAddr) -> Self {
        self.local_addr = Some(address);
        self
    }

    /// Sets a fixed nonzero conversation ID for standard KCP instead of generating one
    /// per connection. SuperSocket mode always gets the ID from the server.
    pub fn conv(mut self, conv: u32) -> Self {
        self.conv = Some(conv);
        self
    }

    async fn open(&self, peer: SocketAddr, budget: Duration) -> io::Result<Connection> {
        let local = self.local_addr.unwrap_or_else(|| {
            if peer.is_ipv4() {
                (Ipv4Addr::UNSPECIFIED, 0).into()
            } else {
                (Ipv6Addr::UNSPECIFIED, 0).into()
            }
        });
        let socket = UdpSocket::bind(local).await?;
        socket.connect(peer).await?;
        let local = socket.local_addr()?;
        let (conv, answer) = match self.config.handshake {
            KcpHandshake::Standard => (self.conv.unwrap_or_else(kcp_core::random_conv_id), None),
            KcpHandshake::SuperSocket => {
                let (conv, answer) = handshake(&socket, &self.config, budget).await?;
                (conv, Some(answer))
            }
        };

        let stream = KcpStream::client(socket, conv, answer, &self.config);
        Ok(Connection::from_parts(
            Box::new(stream),
            Some(local),
            Some(peer),
        ))
    }
}

impl Connector for KcpConnector {
    async fn connect(
        &self,
        target: &Endpoint,
        previous: Option<Connection>,
    ) -> io::Result<Connection> {
        if previous.is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "KcpConnector must be the first connector",
            ));
        }

        self.config.validate()?;
        if self
            .conv
            .is_some_and(|conv| conv == 0 || self.config.handshake == KcpHandshake::SuperSocket)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "a fixed conversation ID must be nonzero and requires standard KCP",
            ));
        }

        let mut addresses = target.resolve().await?;
        if let Some(local) = self.local_addr {
            addresses.retain(|peer| peer.is_ipv4() == local.is_ipv4());
        }

        // A silent address must leave time to try the other addresses for this host.
        let started = Instant::now();
        let mut last_error = None;
        for (index, &peer) in addresses.iter().enumerate() {
            let remaining = self
                .config
                .handshake_timeout
                .saturating_sub(started.elapsed());
            let budget = remaining / (addresses.len() - index) as u32;
            match self.open(peer, budget).await {
                Ok(connection) => return Ok(connection),
                Err(error) => last_error = Some(error),
            }
        }

        Err(last_error.unwrap_or_else(|| {
            io::Error::new(
                io::ErrorKind::NotFound,
                format!("{target} did not resolve to a usable address"),
            )
        }))
    }
}

/// Gets a conversation ID from a SuperSocket listener and confirms it until the server has
/// accepted the session, all within `budget`.
async fn handshake(
    socket: &UdpSocket,
    config: &KcpConfig,
    budget: Duration,
) -> io::Result<(u32, Bytes)> {
    let deadline = Instant::now() + budget;
    let timed_out = |message| io::Error::new(io::ErrorKind::TimedOut, message);
    let conv = timeout_at(deadline, negotiate(socket))
        .await
        .map_err(|_| timed_out("KCP Hello timed out"))??;
    let answer = timeout_at(deadline, confirm(socket, conv, config))
        .await
        .map_err(|_| timed_out("the KCP server did not accept the session"))??;
    Ok((conv, answer))
}

async fn negotiate(socket: &UdpSocket) -> io::Result<u32> {
    exchange(socket, &hello(0), |packet| {
        parse_hello(packet).filter(|&conv| conv != 0)
    })
    .await
}

/// Confirms the ID until the server's KCP engine answers, which it does only once the server
/// has accepted the session. Returns the answer: it may carry the server's first data, so the
/// stream must receive it.
async fn confirm(socket: &UdpSocket, conv: u32, config: &KcpConfig) -> io::Result<Bytes> {
    let window = config.core.rcv_wnd;
    let limit = config.receive_limit();
    exchange(socket, &confirmation(conv, window), |packet| {
        // Before it opens the session, a SuperSocket listener sends only window probes.
        inspect_received(packet, conv, window, limit)
            .filter(|segments| !segments.only_probes)
            .map(|_| Bytes::copy_from_slice(packet))
    })
    .await
}

/// Sends `request` every 250 ms until `answer` accepts a datagram. The connected UDP socket
/// admits datagrams only from the peer. Read whole datagrams so a longer message with a valid
/// prefix cannot be mistaken for an answer after truncation.
async fn exchange<T>(
    socket: &UdpSocket,
    request: &[u8],
    mut answer: impl FnMut(&[u8]) -> Option<T>,
) -> io::Result<T> {
    let mut buffer = vec![0; 65_536];
    loop {
        socket.send(request).await?;
        let retry = sleep(RETRY);
        tokio::pin!(retry);
        loop {
            tokio::select! {
                biased;
                () = &mut retry => break,
                received = socket.recv(&mut buffer) => {
                    if let Some(answer) = answer(&buffer[..received?]) {
                        return Ok(answer);
                    }
                }
            }
        }
    }
}
