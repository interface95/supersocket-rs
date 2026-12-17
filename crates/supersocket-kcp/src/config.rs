use std::{io, time::Duration};

use kcp_core::{KcpCoreConfig, NodeDelayConfig};

/// How the peers agree on the KCP conversation identifier (`conv`).
///
/// Neither handshake authenticates peers or encrypts data.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub enum KcpHandshake {
    /// The client chooses a nonzero identifier. The first KCP data segment opens the
    /// server session. Connecting locally does not establish that the peer is reachable.
    /// The server cannot verify source addresses: a single datagram with a forged source
    /// opens a session, which lasts until three keep-alive intervals pass in silence.
    #[default]
    Standard,
    /// Exchange a 24-byte hello (command 0x80) with the .NET SuperSocket.Kcp transport.
    /// The server assigns the identifier before either side sends application data. It
    /// derives the identifier from the client's address, follows the hello reply with a KCP
    /// window probe, and opens the session only when the first data or a window size with that
    /// identifier arrives from the same address, so a forged source address cannot open one,
    /// short of guessing the 32-bit identifier: an address has 8 valid identifiers at a time, so
    /// a blind guess succeeds with a probability of 8 in 2^32 per datagram. A hello gets at most
    /// five 24-byte datagrams in reply: the reply and up to four probes.
    ///
    /// The probes let a client whose application waits for the server confirm the identifier,
    /// as its KCP engine answers them with its window size. Such a client counts itself
    /// connected once it has the reply, so if its engine misses every probe, its session never
    /// opens: protocols where the server speaks first should let the client send first or give
    /// it an application timeout. For the same reason, a KCP endpoint at a forged address that
    /// opens a session for any first packet can still open one. Applications that must rule
    /// this out should authenticate clients or set an
    /// [idle session timeout](supersocket_server::ServerOptions::idle_session_timeout).
    ///
    /// A session that waited in the listener for the server to accept it, for example at the
    /// [connection limit](supersocket_server::ServerOptions::max_connections), is accepted only
    /// once its client is heard from again, which [`KcpListener`](crate::KcpListener) details.
    /// The one session that the server holds while it waits for a connection slot is not checked
    /// again, so its `on_connected` runs even if its client has given up meanwhile.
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

    /// Limit the time to negotiate a hello and, in standard mode, to wait in the listener
    /// backlog: an older session is dropped. Default: 5 seconds.
    ///
    /// In SuperSocket mode the listener answers a hello only within this time and repeats its
    /// window probe after a quarter, a half and three quarters of it while `accept` is polled.
    /// It accepts the assigned identifier for one to two timeouts, but not after its session
    /// closed: that identifier is neither accepted nor assigned again for two timeouts. A
    /// session that waited in the backlog is checked instead of expiring by age: it is dropped
    /// if its client stays silent for half this time after `accept` repeated the probe halfway,
    /// which is this time after the check started unless `accept` was not polled when the repeat
    /// came due. A client gets this time to receive its identifier and to see the listener
    /// accept the session.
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

    /// Bound the number of sessions waiting for the server to accept. Default: 64. In SuperSocket
    /// mode the same limit applies to unanswered hellos, to hello replies whose window probe is
    /// repeated, and to waiting sessions that `accept` checks. Past the limit, new sessions and
    /// hellos are dropped like lost datagrams and clients retry, and the probes of new replies are
    /// not repeated. A session that waited while all checks are taken is dropped and its ID
    /// retired, so its client's `connect` fails with `TimedOut`;
    /// [`KcpListener`](crate::KcpListener) describes when this happens. Replies keep their probe
    /// slots for three quarters of the [handshake timeout](Self::handshake_timeout) unless their
    /// clients use the IDs, so `limit` per three quarters of it, about 17 per second with the
    /// defaults, is the rate of hellos that never confirm their IDs, as forged ones do not, at
    /// which new replies get only their first probe.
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
