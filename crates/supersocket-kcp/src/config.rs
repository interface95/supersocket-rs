use std::{io, time::Duration};

use kcp_core::{KcpCoreConfig, NodeDelayConfig};

/// How the peers agree on the KCP conversation identifier (`conv`).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum KcpHandshake {
    /// The client chooses a nonzero identifier. The first KCP data segment opens the
    /// server session. Connecting locally does not establish that the peer is reachable.
    #[default]
    Standard,
    /// Exchange a 24-byte hello (command 0x80) with the .NET SuperSocket.Kcp transport.
    /// The server assigns the identifier before either side sends application data.
    SuperSocket,
}

/// Settings shared by a KCP listener and its clients. Validated on bind and connect.
#[derive(Debug, Clone)]
pub struct KcpConfig {
    pub(crate) core: KcpCoreConfig,
    pub(crate) handshake: KcpHandshake,
    pub(crate) handshake_timeout: Duration,
    pub(crate) keep_alive: Duration,
    pub(crate) max_pending_connections: usize,
}

impl Default for KcpConfig {
    fn default() -> Self {
        Self {
            core: KcpCoreConfig {
                stream_mode: true,
                ..KcpCoreConfig::default()
            },
            handshake: KcpHandshake::Standard,
            handshake_timeout: Duration::from_secs(5),
            keep_alive: Duration::from_secs(30),
            max_pending_connections: 64,
        }
    }
}

impl KcpConfig {
    /// Choose the handshake. Default: [`KcpHandshake::Standard`].
    pub fn handshake(mut self, handshake: KcpHandshake) -> Self {
        self.handshake = handshake;
        self
    }

    /// Maximum UDP payload to send, including the 24-byte KCP header. Default: 1400 bytes.
    /// Incoming datagrams are limited to the larger of this value and 1400, so peers using
    /// the standard MTU can still reply when the local send MTU is smaller.
    pub fn mtu(mut self, bytes: u32) -> Self {
        self.core.mtu = bytes;
        self
    }

    /// Allow KCP to combine adjacent writes. Defaults to true. Application framing is
    /// still required when disabled, as SuperSocket batches writes before KCP sees them.
    pub fn stream_mode(mut self, enabled: bool) -> Self {
        self.core.stream_mode = enabled;
        self
    }

    /// Set the send and receive windows in segments. Defaults: 32 and 128.
    pub fn window_size(mut self, send: u16, receive: u16) -> Self {
        self.core.snd_wnd = send.into();
        self.core.rcv_wnd = receive.into();
        self
    }

    /// Use KCP's fast retransmission settings, keeping congestion control enabled.
    pub fn fast_mode(mut self) -> Self {
        self.core.nodelay = NodeDelayConfig::fast();
        self
    }

    /// Limit the time to negotiate a hello or wait in the listener backlog. Default: 5 seconds.
    pub fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Probe a silent peer every `interval` and close after three silent intervals.
    /// Defaults to 30 seconds. Only received KCP packets count as peer activity.
    pub fn keep_alive(mut self, interval: Duration) -> Self {
        self.keep_alive = interval;
        self
    }

    /// Bound the number of sessions waiting for the server to accept. Default: 64.
    pub fn max_pending_connections(mut self, limit: usize) -> Self {
        self.max_pending_connections = limit;
        self
    }

    pub(crate) fn receive_limit(&self) -> usize {
        self.core.mtu.max(kcp_core::constants::IKCP_MTU_DEF) as usize
    }

    /// Check the wire limits, queue capacity and timer ranges before acquiring a socket.
    pub fn validate(&self) -> io::Result<()> {
        let invalid = |message| io::Error::new(io::ErrorKind::InvalidInput, message);
        if !(64..=65_507).contains(&self.core.mtu) {
            return Err(invalid("KCP MTU must be between 64 and 65507 bytes"));
        }
        if self.core.snd_wnd == 0 || self.core.rcv_wnd == 0 {
            return Err(invalid("KCP windows must be nonzero"));
        }
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&self.max_pending_connections) {
            return Err(invalid("invalid KCP listener queue capacity"));
        }
        for duration in [self.handshake_timeout, self.keep_alive] {
            if duration < Duration::from_millis(1)
                || duration > Duration::from_millis(u32::MAX.into())
            {
                return Err(invalid("KCP timers must fit in 1..=u32::MAX milliseconds"));
            }
        }

        Ok(())
    }
}
