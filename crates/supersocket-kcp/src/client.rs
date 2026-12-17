use std::{
    io,
    net::{Ipv4Addr, Ipv6Addr, SocketAddr},
    time::Duration,
};

use supersocket_client::{Connection, Connector, Endpoint};
use tokio::{
    net::UdpSocket,
    time::{Instant, sleep, timeout},
};

use crate::{
    KcpConfig, KcpHandshake,
    packet::{hello, parse_hello, window_probe},
    stream::KcpStream,
};

/// Opens a KCP stream for [`ClientBuilder::transport`](supersocket_client::ClientBuilder::transport).
///
/// In standard mode, connecting creates a local UDP socket without waiting for the peer.
/// The server first sees the connection when the client sends data. In SuperSocket mode,
/// connecting waits for the peer to assign a conversation ID, then sends a KCP window probe
/// with it, so that the server opens the session before either side sends data.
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
        let conv = match self.config.handshake {
            KcpHandshake::Standard => self.conv.unwrap_or_else(kcp_core::random_conv_id),
            KcpHandshake::SuperSocket => {
                let conv = timeout(budget, negotiate(&socket)).await.map_err(|_| {
                    io::Error::new(io::ErrorKind::TimedOut, "KCP Hello timed out")
                })??;
                // The server opens the session only when the ID comes back from this address.
                socket
                    .send(&window_probe(conv, self.config.core.rcv_wnd))
                    .await?;
                conv
            }
        };

        let stream = KcpStream::client(socket, conv, &self.config);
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

/// The connected UDP socket admits replies only from the peer. Read whole datagrams so a
/// longer message with a Hello prefix cannot be mistaken for a valid reply after truncation.
async fn negotiate(socket: &UdpSocket) -> io::Result<u32> {
    let request = hello(0);
    let mut packet = vec![0; 65_535];
    loop {
        socket.send(&request).await?;
        let retry = sleep(Duration::from_millis(250));
        tokio::pin!(retry);
        loop {
            tokio::select! {
                biased;
                () = &mut retry => break,
                received = socket.recv(&mut packet) => {
                    let length = received?;
                    if let Some(conv) = parse_hello(&packet[..length]).filter(|&conv| conv != 0) {
                        return Ok(conv);
                    }
                }
            }
        }
    }
}
