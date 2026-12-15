use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{Arc, Mutex},
    time::Duration,
};

use bytes::Bytes;
use kcp_core::random_conv_id;
use supersocket_server::{
    BoxStream, ConnectionInfo, ListenAddr, Listener, ListenerFactory, ServerBuilder, SessionState,
};
use tokio::{net::UdpSocket, sync::mpsc, task::JoinHandle, time::Instant};

use crate::{KcpConfig, KcpHandshake, packet, stream::KcpStream};

/// Binds a KCP listener when the server starts.
#[derive(Debug, Clone)]
pub struct KcpListenerFactory {
    address: String,
    config: KcpConfig,
}

impl KcpListenerFactory {
    /// A UDP address or host and port, resolved on each startup attempt.
    pub fn new(address: impl ToString, config: KcpConfig) -> Self {
        Self {
            address: address.to_string(),
            config,
        }
    }
}

impl ListenerFactory for KcpListenerFactory {
    type Listener = KcpListener;

    fn bind(&self) -> io::Result<KcpListener> {
        KcpListener::bind_address(&self.address, self.config.clone())
    }
}

/// Adds KCP listeners to a server.
pub trait KcpServerBuilderExt {
    /// Register a [`KcpListenerFactory`] without binding the UDP port yet.
    fn listen_kcp(self, address: impl ToString, config: KcpConfig) -> Self;
}

impl<P: Send + 'static, S: SessionState> KcpServerBuilderExt for ServerBuilder<P, S> {
    fn listen_kcp(self, address: impl ToString, config: KcpConfig) -> Self {
        self.listener_factory(KcpListenerFactory::new(address, config))
    }
}

/// A shared UDP socket serving KCP streams. After the listener is dropped, existing
/// streams keep the receive task alive, but no new conversations are admitted.
pub struct KcpListener {
    socket: Arc<UdpSocket>,
    local: SocketAddr,
    config: KcpConfig,
    opened: Option<mpsc::Receiver<Route>>,
    receiving: Option<Arc<ReceiverTask>>,
}

impl KcpListener {
    /// Bind immediately in a Tokio runtime. Use [`KcpListenerFactory`] to bind at startup.
    pub fn bind(address: SocketAddr, config: KcpConfig) -> io::Result<Self> {
        Self::bind_address(address, config)
    }

    fn bind_address(address: impl std::net::ToSocketAddrs, config: KcpConfig) -> io::Result<Self> {
        config.validate()?;
        let socket = std::net::UdpSocket::bind(address)?;
        socket.set_nonblocking(true)?;
        Self::from_socket(UdpSocket::from_std(socket)?, config)
    }

    /// Serve an already bound, unconnected UDP socket.
    pub fn from_socket(socket: UdpSocket, config: KcpConfig) -> io::Result<Self> {
        config.validate()?;
        Ok(Self {
            local: socket.local_addr()?,
            socket: Arc::new(socket),
            config,
            opened: None,
            receiving: None,
        })
    }

    /// The bound UDP address, including the assigned port when binding port zero.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    fn start_receiving(&mut self) -> &mut mpsc::Receiver<Route> {
        self.opened.get_or_insert_with(|| {
            let (opened, waiting) = mpsc::channel(self.config.max_pending_connections);
            let router = Router {
                socket: self.socket.clone(),
                routes: Arc::default(),
                opened,
                config: self.config.clone(),
            };
            self.receiving = Some(Arc::new(ReceiverTask(tokio::spawn(
                router.run(UdpSocket::recv_from),
            ))));
            waiting
        })
    }
}

impl Listener for KcpListener {
    fn local_addr(&self) -> ListenAddr {
        ListenAddr::Other(format!("kcp://{}", self.local))
    }

    async fn accept(&mut self) -> io::Result<Option<(BoxStream, ConnectionInfo)>> {
        while let Some(mut route) = self.start_receiving().recv().await {
            if route.opened.elapsed() >= self.config.handshake_timeout {
                continue;
            }

            if self.config.handshake == KcpHandshake::SuperSocket {
                // Never promise an ID while the route can still expire in the backlog.
                self.socket
                    .send_to(&packet::hello(route.conv), route.peer)
                    .await?;
                let mut routes = route.routes.lock().unwrap();
                if let Some(alias) = routes.get_mut(&(route.peer, 0)) {
                    if alias.conv == route.conv {
                        alias.accepted = true;
                    }
                }
            }

            // Only accepted routes keep the router alive. Its own backlog never owns it.
            route.receiving = self.receiving.clone();
            let info = ConnectionInfo::new(route.peer, self.local);
            let stream = KcpStream::server(route, &self.config);
            return Ok(Some((Box::new(stream), info)));
        }

        Ok(None)
    }
}

struct ReceiverTask(JoinHandle<()>);

impl Drop for ReceiverTask {
    fn drop(&mut self) {
        self.0.abort();
    }
}

type Routes = Arc<Mutex<HashMap<(SocketAddr, u32), Entry>>>;

#[derive(Clone)]
struct Entry {
    conv: u32,
    packets: mpsc::Sender<Bytes>,
    accepted: bool,
}

/// One route per peer and conversation. The receiver is the sole owner of the
/// registration, both while waiting in the backlog and after acceptance.
pub(crate) struct Route {
    pub(crate) conv: u32,
    pub(crate) socket: Arc<UdpSocket>,
    pub(crate) peer: SocketAddr,
    pub(crate) incoming: mpsc::Receiver<Bytes>,
    opened: Instant,
    routes: Routes,
    receiving: Option<Arc<ReceiverTask>>,
}

impl Drop for Route {
    fn drop(&mut self) {
        let mut routes = self.routes.lock().unwrap();
        routes.remove(&(self.peer, self.conv));
        if routes
            .get(&(self.peer, 0))
            .is_some_and(|e| e.conv == self.conv)
        {
            routes.remove(&(self.peer, 0));
        }
    }
}

struct Router {
    socket: Arc<UdpSocket>,
    routes: Routes,
    opened: mpsc::Sender<Route>,
    config: KcpConfig,
}

impl Drop for Router {
    fn drop(&mut self) {
        // Release the per-stream senders if the socket fails. Each driver observes EOF.
        self.routes.lock().unwrap().clear();
    }
}

// A late ICMP error for one peer must not close all conversations on the shared socket.
fn retryable_receive_error(kind: io::ErrorKind) -> bool {
    matches!(
        kind,
        io::ErrorKind::Interrupted
            | io::ErrorKind::WouldBlock
            | io::ErrorKind::TimedOut
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionRefused
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::HostUnreachable
            | io::ErrorKind::NetworkUnreachable
    )
}

impl Router {
    async fn run(
        self,
        mut recv_from: impl AsyncFnMut(&UdpSocket, &mut [u8]) -> io::Result<(usize, SocketAddr)>,
    ) {
        let mut buffer = vec![0; 65_536];
        let mut retry_ms = 0;
        loop {
            match recv_from(&self.socket, &mut buffer).await {
                Ok((len, peer)) => {
                    retry_ms = 0;
                    self.route(peer, &mut buffer[..len]);
                }
                Err(error) if retryable_receive_error(error.kind()) => {
                    // Retry once immediately, then avoid spinning if the socket stays ready.
                    if retry_ms == 0 {
                        tracing::debug!(%error, "retrying KCP receive");
                        retry_ms = 1;
                    } else {
                        tokio::time::sleep(Duration::from_millis(retry_ms)).await;
                        retry_ms = (retry_ms * 2).min(100);
                    }
                }
                Err(error) => {
                    tracing::error!(%error, "receiving KCP datagrams failed");
                    return;
                }
            }
        }
    }

    fn route(&self, peer: SocketAddr, data: &mut [u8]) {
        if data.len() > self.config.receive_limit() {
            return;
        }

        let negotiate = self.config.handshake == KcpHandshake::SuperSocket;
        let hello = negotiate && packet::parse_hello(data) == Some(0);
        let (wire_conv, opens) = if hello {
            (0, true)
        } else {
            let Some((conv, initial)) = packet::inspect(data, self.config.core.rcv_wnd) else {
                return;
            };
            if negotiate && conv == 0 {
                return;
            }

            (conv, !negotiate && initial)
        };

        let mut routes = self.routes.lock().unwrap();
        let entry = match routes.get(&(peer, wire_conv)) {
            Some(entry) => entry.clone(),
            None if !opens => return,
            None => {
                // Never await space in the backlog: active peers still need their ACKs.
                let Ok(slot) = self.opened.try_reserve() else {
                    return;
                };

                let mut conv = wire_conv;
                while conv == 0 || routes.contains_key(&(peer, conv)) {
                    conv = random_conv_id();
                }

                let (packets, incoming) = mpsc::channel(64);
                let entry = Entry {
                    conv,
                    packets,
                    accepted: false,
                };
                routes.insert((peer, conv), entry.clone());
                if wire_conv == 0 {
                    routes.insert((peer, 0), entry.clone());
                }

                let route = Route {
                    conv,
                    peer,
                    incoming,
                    routes: self.routes.clone(),
                    socket: self.socket.clone(),
                    opened: Instant::now(),
                    receiving: None,
                };
                drop(routes);
                slot.send(route);
                return self.deliver(peer, data, hello, wire_conv, &entry);
            }
        };

        // A confirmed conversation must not be reused when a client reconnects
        // from the same source address with a new hello or a conv=0 PUSH.
        if wire_conv != 0 && routes.get(&(peer, 0)).is_some_and(|e| e.conv == wire_conv) {
            routes.remove(&(peer, 0));
        }
        drop(routes);
        self.deliver(peer, data, hello, wire_conv, &entry);
    }

    fn deliver(
        &self,
        peer: SocketAddr,
        data: &mut [u8],
        hello: bool,
        wire_conv: u32,
        entry: &Entry,
    ) {
        if hello {
            if !entry.accepted {
                return;
            }

            // A lost hello response is retried by the client with the same conversation.
            if let Err(error) = self.socket.try_send_to(&packet::hello(entry.conv), peer) {
                tracing::debug!(%peer, %error, "KCP hello reply failed");
            }
            return;
        }

        // Drop before copying if the route is busy. KCP will retransmit missing segments.
        if let Ok(slot) = entry.packets.try_reserve() {
            if wire_conv == 0 {
                packet::assign_conv(data, entry.conv);
            }
            slot.send(Bytes::copy_from_slice(data));
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;

    use super::*;

    async fn router() -> (Router, mpsc::Receiver<Route>) {
        let (opened, waiting) = mpsc::channel(4);
        let router = Router {
            socket: Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap()),
            routes: Arc::default(),
            opened,
            config: KcpConfig::default(),
        };

        (router, waiting)
    }

    #[tokio::test(start_paused = true)]
    async fn transient_errors_preserve_a_route_until_a_fatal_receive_error() {
        let (router, mut waiting) = router().await;
        let peer = SocketAddr::from(([127, 0, 0, 1], 9001));
        let mut push = [0; 25];
        push[0] = 7;
        push[4] = kcp_core::constants::IKCP_CMD_PUSH;
        push[20] = 1;
        router.route(peer, &mut push);
        let mut route = waiting.try_recv().unwrap();
        assert_eq!(route.incoming.try_recv().unwrap().as_ref(), &push);

        push[12] = 1;
        let mut input = [
            Err(ErrorKind::HostUnreachable),
            Err(ErrorKind::NetworkUnreachable),
            Err(ErrorKind::ConnectionAborted),
            Err(ErrorKind::ConnectionReset),
            Err(ErrorKind::ConnectionRefused),
            Err(ErrorKind::Interrupted),
            Err(ErrorKind::WouldBlock),
            Err(ErrorKind::TimedOut),
            Ok(push),
            Err(ErrorKind::InvalidInput),
        ]
        .into_iter();

        router
            .run(async |_, buf| {
                let packet = input.next().expect("retried a fatal receive error")?;
                buf[..packet.len()].copy_from_slice(&packet);
                Ok((packet.len(), peer))
            })
            .await;

        assert_eq!(route.incoming.try_recv().unwrap().as_ref(), &push);
        assert!(route.incoming.is_closed());
        assert!(waiting.is_closed());
        assert!(waiting.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn consecutive_errors_back_off_to_a_limit_and_reset_after_success() {
        let (router, _waiting) = router().await;
        let peer = SocketAddr::from(([127, 0, 0, 1], 9001));
        let mut attempts = Vec::new();

        router
            .run(async |_, _| {
                attempts.push(Instant::now());
                match attempts.len() {
                    1..=10 | 12 => Err(ErrorKind::ConnectionReset.into()),
                    11 => Ok((0, peer)),
                    13 => Err(ErrorKind::InvalidInput.into()),
                    _ => panic!("retried a fatal receive error"),
                }
            })
            .await;

        let delays: Vec<_> = attempts
            .windows(2)
            .map(|pair| (pair[1] - pair[0]).as_millis())
            .collect();
        assert_eq!(delays, [0, 1, 2, 4, 8, 16, 32, 64, 100, 100, 0, 0]);
    }
}
