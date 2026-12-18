use std::{
    fmt, io,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

use rustls::{
    RootCertStore,
    pki_types::{
        CertificateDer, PrivateKeyDer,
        pem::{self, PemObject},
    },
    server::WebPkiClientVerifier,
};

const DEFAULT_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
const DEFAULT_MAX_CONCURRENT_BIDI_STREAMS: u32 = 100;
#[cfg(feature = "client")]
const DEFAULT_CLIENT_MAX_CONCURRENT_BIDI_STREAMS: u32 = 0;
const DEFAULT_MAX_CONCURRENT_HANDSHAKES: usize = 256;
const DEFAULT_MAX_PENDING_STREAMS: usize = 128;
/// Connection-level receive window, equal to quinn's default send window.
const DEFAULT_RECEIVE_WINDOW: u64 = 10_000_000;

#[derive(Clone)]
struct RedactedKey(Arc<PrivateKeyDer<'static>>);

impl fmt::Debug for RedactedKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("\"<redacted>\"")
    }
}

#[derive(Debug, Clone)]
enum ServerSource {
    Pem {
        cert: PathBuf,
        key: PathBuf,
    },
    Der {
        certs: Vec<CertificateDer<'static>>,
        key: RedactedKey,
    },
    Rustls(Arc<rustls::ServerConfig>),
    Quinn(quinn::ServerConfig),
}

/// Server-side TLS 1.3 and transport settings for [`QuicListener`](crate::QuicListener).
///
/// Validated before binding a UDP socket or accepting connections.
#[derive(Debug, Clone)]
pub struct QuicServerConfig {
    source: ServerSource,
    alpn_protocols: Vec<Vec<u8>>,
    client_ca: Option<PathBuf>,
    client_auth_optional: bool,
    transport_configured: bool,
    max_idle_timeout: Option<Duration>,
    keep_alive_interval: Option<Duration>,
    max_concurrent_bidi_streams: u32,
    receive_window: u64,
    pub(crate) handshake_timeout: Duration,
    pub(crate) max_concurrent_handshakes: usize,
    pub(crate) max_concurrent_connections: Option<usize>,
    pub(crate) max_pending_streams: usize,
}

impl QuicServerConfig {
    /// Loads the server certificate chain and private key from PEM files when validated or bound.
    pub fn new(cert: impl Into<PathBuf>, key: impl Into<PathBuf>) -> Self {
        Self::from_source(ServerSource::Pem {
            cert: cert.into(),
            key: key.into(),
        })
    }

    /// Uses an in-memory DER certificate chain (leaf first) and private key.
    pub fn from_der(certs: Vec<CertificateDer<'static>>, key: PrivateKeyDer<'static>) -> Self {
        Self::from_source(ServerSource::Der {
            certs,
            key: RedactedKey(Arc::new(key)),
        })
    }

    /// Uses a pre-built [`rustls::ServerConfig`].
    ///
    /// The configuration must support TLS 1.3 and a QUIC initial cipher suite. Client
    /// authentication must already be configured on `config`, so [`client_ca`](Self::client_ca)
    /// and [`client_auth_optional`](Self::client_auth_optional) are rejected when combined with
    /// this constructor.
    pub fn with_rustls(config: Arc<rustls::ServerConfig>) -> Self {
        Self::from_source(ServerSource::Rustls(config))
    }

    /// Uses a complete [`quinn::ServerConfig`] directly.
    ///
    /// Because `config` already owns TLS and QUIC transport settings, setting
    /// [`alpn_protocols`](Self::alpn_protocols), [`client_ca`](Self::client_ca),
    /// [`client_auth_optional`](Self::client_auth_optional),
    /// [`max_idle_timeout`](Self::max_idle_timeout),
    /// [`keep_alive_interval`](Self::keep_alive_interval),
    /// [`max_concurrent_bidi_streams`](Self::max_concurrent_bidi_streams) or
    /// [`receive_window`](Self::receive_window) is rejected during validation.
    ///
    /// The transport defaults of the other constructors do not apply either: `config` keeps its
    /// own [`quinn::TransportConfig`]. quinn's defaults accept QUIC DATAGRAM frames and
    /// unidirectional streams that the listener never reads, and leave the connection-level
    /// receive window unbounded, so limit them there when peers are untrusted. The listener
    /// limits still apply: [`handshake_timeout`](Self::handshake_timeout),
    /// [`max_concurrent_handshakes`](Self::max_concurrent_handshakes) and
    /// [`max_concurrent_connections`](Self::max_concurrent_connections) with their Retry
    /// packets, and [`max_pending_streams`](Self::max_pending_streams).
    pub fn with_quinn(config: quinn::ServerConfig) -> Self {
        Self::from_source(ServerSource::Quinn(config))
    }

    fn from_source(source: ServerSource) -> Self {
        Self {
            source,
            alpn_protocols: Vec::new(),
            client_ca: None,
            client_auth_optional: false,
            transport_configured: false,
            max_idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            keep_alive_interval: None,
            max_concurrent_bidi_streams: DEFAULT_MAX_CONCURRENT_BIDI_STREAMS,
            receive_window: DEFAULT_RECEIVE_WINDOW,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            max_concurrent_handshakes: DEFAULT_MAX_CONCURRENT_HANDSHAKES,
            max_concurrent_connections: None,
            max_pending_streams: DEFAULT_MAX_PENDING_STREAMS,
        }
    }

    /// Sets the application protocols advertised for ALPN, in preference order.
    pub fn alpn_protocols<I, P>(mut self, protocols: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<Vec<u8>>,
    {
        self.alpn_protocols = protocols.into_iter().map(Into::into).collect();
        self
    }

    /// Requires client certificates signed by the PEM certificate authorities at `path`, unless
    /// [`client_auth_optional`](Self::client_auth_optional) makes presentation optional.
    pub fn client_ca(mut self, path: impl Into<PathBuf>) -> Self {
        self.client_ca = Some(path.into());
        self
    }

    /// Allows clients to connect without presenting a certificate while still verifying any
    /// certificate they present against [`client_ca`](Self::client_ca).
    pub fn client_auth_optional(mut self, optional: bool) -> Self {
        self.client_auth_optional = optional;
        self
    }

    /// Maximum time a QUIC connection may remain idle before closing. Default: 30 seconds.
    pub fn max_idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.max_idle_timeout = timeout;
        self.transport_configured = true;
        self
    }

    /// Interval after which keep-alive packets are sent on an otherwise idle connection.
    /// Default: `None`. When both this and [`max_idle_timeout`](Self::max_idle_timeout) are set,
    /// the keep-alive interval must be strictly shorter than the idle timeout.
    pub fn keep_alive_interval(mut self, interval: Option<Duration>) -> Self {
        self.keep_alive_interval = interval;
        self.transport_configured = true;
        self
    }

    /// Maximum number of concurrent peer-initiated bidirectional streams per QUIC connection.
    /// Default: 100.
    pub fn max_concurrent_bidi_streams(mut self, limit: u32) -> Self {
        self.max_concurrent_bidi_streams = limit;
        self.transport_configured = true;
        self
    }

    /// Maximum number of bytes a client may send across all streams of one QUIC connection
    /// beyond what the server has read. Default: 10 000 000 bytes.
    ///
    /// Each stream is also limited to quinn's stream receive window of 1.25 MB. Bytes count
    /// against both windows from the moment they arrive, including bytes of streams that wait in
    /// the [`max_pending_streams`](Self::max_pending_streams) backlog or that the listener has
    /// not accepted yet, and stop counting once a session reads them. Once the window is full,
    /// every stream of that connection waits until one of them is read. So while the server
    /// accepts no new sessions, for example at
    /// [`ServerOptions::max_connections`](supersocket_server::ServerOptions::max_connections),
    /// streams that wait to be accepted can stall the sessions of the same connection. Must be
    /// between 1 and 2^62 - 1.
    pub fn receive_window(mut self, bytes: u64) -> Self {
        self.receive_window = bytes;
        self.transport_configured = true;
        self
    }

    /// Time allowed for an incoming QUIC connection to complete its TLS 1.3 handshake.
    /// Default: 10 seconds.
    ///
    /// It also bounds how long streams of a closed connection wait for room in a full
    /// [`max_pending_streams`](Self::max_pending_streams) backlog, so lowering it to drop slow
    /// handshakes sooner also drops those streams sooner.
    pub fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Maximum number of incoming QUIC handshakes in flight at once. Default: 256.
    ///
    /// Once at least half of them, rounded up, are in flight, an Initial packet that carries no
    /// address validation token is answered with a QUIC Retry packet instead of a handshake. Only
    /// a client that receives packets at its source address can answer it, so Initial packets
    /// with forged source addresses occupy at most half of the handshakes, rounded up. quinn
    /// clients answer Retry packets automatically. An attempt that finds no handshake free is
    /// refused, after the Retry if it carried no token.
    pub fn max_concurrent_handshakes(mut self, limit: usize) -> Self {
        self.max_concurrent_handshakes = limit;
        self
    }

    /// Maximum number of QUIC connections served at once, counted from the start of their
    /// handshake until they close. Default: unlimited.
    ///
    /// A closed connection still counts while its streams wait for room in a full
    /// [`max_pending_streams`](Self::max_pending_streams) backlog, for up to
    /// [`handshake_timeout`](Self::handshake_timeout) after the close.
    ///
    /// Like with [`max_concurrent_handshakes`](Self::max_concurrent_handshakes), once at least
    /// half of these connections, rounded up, are in use, an Initial packet without an address
    /// validation token gets a Retry packet. So Initial packets with forged source addresses
    /// occupy at most half of the connections, rounded up, each for up to
    /// [`handshake_timeout`](Self::handshake_timeout). While that many are in use, a new
    /// connection takes one more round trip, unless its client presents a token that the server
    /// gave it on an earlier connection. `QuicConnector` (and its clones) reuses one
    /// `quinn::ClientConfig`, so it keeps such tokens across its connections; separate
    /// `QuicConnector` instances share them only with a `QuicClientConfig::with_quinn`
    /// configuration, whose quinn configuration shares one token store across them. An attempt that finds no connection free is refused, after
    /// the Retry if it carried no token.
    ///
    /// [`ServerOptions::max_connections`](supersocket_server::ServerOptions::max_connections)
    /// counts sessions, one per stream, so it does not limit connections that open no stream.
    /// Must be between 1 and [`Semaphore::MAX_PERMITS`](tokio::sync::Semaphore::MAX_PERMITS).
    pub fn max_concurrent_connections(mut self, limit: usize) -> Self {
        self.max_concurrent_connections = Some(limit);
        self
    }

    /// Capacity of the accepted bidirectional stream backlog waiting for the server to poll
    /// [`Listener::accept`](supersocket_server::Listener::accept). Default: 128.
    ///
    /// While the backlog is full, further streams wait for room in it. Once their connection has
    /// closed, they wait at most [`handshake_timeout`](Self::handshake_timeout) longer. Then they
    /// are dropped together with the data the peer sent on them, and the connection gives back
    /// its [`max_concurrent_connections`](Self::max_concurrent_connections) permit.
    pub fn max_pending_streams(mut self, limit: usize) -> Self {
        self.max_pending_streams = limit;
        self
    }

    /// Validates all limits, certificate inputs and TLS 1.3 compatibility.
    pub fn validate(&self) -> io::Result<()> {
        self.build_quinn().map(|_| ())
    }

    pub(crate) fn build_quinn(&self) -> io::Result<quinn::ServerConfig> {
        if self.handshake_timeout < Duration::from_millis(1) {
            return Err(invalid("QUIC handshake_timeout must be at least 1ms"));
        }
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&self.max_concurrent_handshakes) {
            return Err(invalid("invalid QUIC max_concurrent_handshakes limit"));
        }
        if self
            .max_concurrent_connections
            .is_some_and(|limit| !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&limit))
        {
            return Err(invalid("invalid QUIC max_concurrent_connections limit"));
        }
        if !(1..=tokio::sync::Semaphore::MAX_PERMITS).contains(&self.max_pending_streams) {
            return Err(invalid("invalid QUIC max_pending_streams capacity"));
        }
        if self.max_concurrent_bidi_streams < 1 {
            return Err(invalid(
                "QUIC max_concurrent_bidi_streams must be at least 1",
            ));
        }

        let transport = build_transport(
            self.max_idle_timeout,
            self.keep_alive_interval,
            self.max_concurrent_bidi_streams,
            self.receive_window,
        )?;

        match &self.source {
            ServerSource::Quinn(config) => {
                if !self.alpn_protocols.is_empty()
                    || self.client_ca.is_some()
                    || self.client_auth_optional
                    || self.transport_configured
                {
                    return Err(invalid(
                        "TLS and transport settings cannot be combined with QuicServerConfig::with_quinn",
                    ));
                }

                Ok(config.clone())
            }
            ServerSource::Rustls(config) => {
                if self.client_ca.is_some() || self.client_auth_optional {
                    return Err(invalid(
                        "client_ca and client_auth_optional cannot be combined with QuicServerConfig::with_rustls",
                    ));
                }

                let tls = if self.alpn_protocols.is_empty() {
                    config.clone()
                } else {
                    let mut cloned = (**config).clone();
                    cloned.alpn_protocols.clone_from(&self.alpn_protocols);
                    Arc::new(cloned)
                };

                rustls::quic::ServerConnection::new(
                    tls.clone(),
                    rustls::quic::Version::V1,
                    Vec::new(),
                )
                .map_err(|error| invalid(error.to_string()))?;

                let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
                    .map_err(|error| invalid(error.to_string()))?;
                let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
                server_config.transport_config(Arc::new(transport));
                Ok(server_config)
            }
            ServerSource::Pem { cert, key } => {
                let certs = read_pem_certs(cert)?;
                let key = read_pem_key(key)?;
                self.build_from_cert_and_key(certs, key, transport)
            }
            ServerSource::Der { certs, key } => {
                if certs.is_empty() {
                    return Err(invalid("no server certificate provided"));
                }

                self.build_from_cert_and_key(certs.clone(), key.0.clone_key(), transport)
            }
        }
    }

    fn build_from_cert_and_key(
        &self,
        certs: Vec<CertificateDer<'static>>,
        key: PrivateKeyDer<'static>,
        transport: quinn::TransportConfig,
    ) -> io::Result<quinn::ServerConfig> {
        if self.client_auth_optional && self.client_ca.is_none() {
            return Err(invalid("client_auth_optional requires client_ca"));
        }

        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let builder = rustls::ServerConfig::builder_with_provider(provider.clone())
            .with_protocol_versions(&[&rustls::version::TLS13])
            .map_err(|error| invalid(error.to_string()))?;

        let builder = match &self.client_ca {
            None => builder.with_no_client_auth(),
            Some(path) => {
                let mut roots = RootCertStore::empty();
                for cert in read_pem_certs(path)? {
                    roots.add(cert).map_err(|error| {
                        invalid(format!(
                            "invalid certificate authority in {}: {error}",
                            path.display()
                        ))
                    })?;
                }

                let verifier =
                    WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider);
                let verifier = if self.client_auth_optional {
                    verifier.allow_unauthenticated()
                } else {
                    verifier
                };
                let verifier = verifier
                    .build()
                    .map_err(|error| invalid(error.to_string()))?;
                builder.with_client_cert_verifier(verifier)
            }
        };

        let mut tls = builder
            .with_single_cert(certs, key)
            .map_err(|error| invalid(error.to_string()))?;
        tls.alpn_protocols.clone_from(&self.alpn_protocols);

        let crypto = quinn::crypto::rustls::QuicServerConfig::try_from(tls)
            .map_err(|error| invalid(error.to_string()))?;
        let mut server_config = quinn::ServerConfig::with_crypto(Arc::new(crypto));
        server_config.transport_config(Arc::new(transport));
        Ok(server_config)
    }
}

#[cfg(feature = "client")]
#[derive(Debug, Clone)]
enum ClientSource {
    Roots(Arc<RootCertStore>),
    Rustls(Arc<rustls::ClientConfig>),
    Quinn(quinn::ClientConfig),
}

/// Client-side TLS 1.3 and transport settings for [`QuicConnector`](crate::QuicConnector).
///
/// Defaults to verifying server certificates against the Mozilla root store
/// (`webpki_roots::TLS_SERVER_ROOTS`).
#[cfg(feature = "client")]
#[derive(Debug, Clone)]
pub struct QuicClientConfig {
    source: ClientSource,
    alpn_protocols: Vec<Vec<u8>>,
    transport_configured: bool,
    max_idle_timeout: Option<Duration>,
    keep_alive_interval: Option<Duration>,
    max_concurrent_bidi_streams: u32,
    receive_window: u64,
    pub(crate) handshake_timeout: Duration,
}

#[cfg(feature = "client")]
impl Default for QuicClientConfig {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(feature = "client")]
impl QuicClientConfig {
    /// Verifies server certificates against the Mozilla root certificate authorities.
    pub fn new() -> Self {
        Self::with_root_certificates(RootCertStore {
            roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
        })
    }

    /// Verifies server certificates against `roots`.
    pub fn with_root_certificates(roots: RootCertStore) -> Self {
        Self::from_source(ClientSource::Roots(Arc::new(roots)))
    }

    /// Loads trusted root certificate authorities from a PEM file at `path`.
    ///
    /// Fails with [`io::ErrorKind::InvalidInput`] if `path` contains no certificates or malformed
    /// PEM/DER data.
    pub fn from_pem_ca(path: impl AsRef<Path>) -> io::Result<Self> {
        let path = path.as_ref();
        let certs = read_pem_certs(path)?;
        let mut roots = RootCertStore::empty();
        for cert in certs {
            roots.add(cert).map_err(|error| {
                invalid(format!(
                    "invalid certificate authority in {}: {error}",
                    path.display()
                ))
            })?;
        }

        Ok(Self::with_root_certificates(roots))
    }

    /// Loads trusted root certificate authorities from DER certificates.
    ///
    /// Fails with [`io::ErrorKind::InvalidInput`] if `certs` is empty or any certificate is
    /// malformed.
    pub fn from_der_ca<'a>(
        certs: impl IntoIterator<Item = CertificateDer<'a>>,
    ) -> io::Result<Self> {
        let mut roots = RootCertStore::empty();
        let mut count = 0usize;
        for cert in certs {
            roots
                .add(cert)
                .map_err(|error| invalid(format!("invalid DER certificate authority: {error}")))?;
            count += 1;
        }

        if count == 0 {
            return Err(invalid("no CA certificates provided"));
        }

        Ok(Self::with_root_certificates(roots))
    }

    /// Uses a pre-built [`rustls::ClientConfig`], such as for client certificate authentication
    /// or custom server verification.
    pub fn with_rustls(config: Arc<rustls::ClientConfig>) -> Self {
        Self::from_source(ClientSource::Rustls(config))
    }

    /// Uses a complete [`quinn::ClientConfig`] directly.
    ///
    /// Because `config` already owns TLS and QUIC transport settings, setting
    /// [`alpn_protocols`](Self::alpn_protocols),
    /// [`max_idle_timeout`](Self::max_idle_timeout),
    /// [`keep_alive_interval`](Self::keep_alive_interval),
    /// [`max_concurrent_bidi_streams`](Self::max_concurrent_bidi_streams) or
    /// [`receive_window`](Self::receive_window) is rejected during validation.
    ///
    /// The transport defaults of the other constructors do not apply either: `config` keeps its
    /// own [`quinn::TransportConfig`]. quinn's defaults accept QUIC DATAGRAM frames and let the
    /// server open bidirectional and unidirectional streams that nobody reads, and leave the
    /// connection-level receive window unbounded, so limit them there when servers are untrusted.
    pub fn with_quinn(config: quinn::ClientConfig) -> Self {
        Self::from_source(ClientSource::Quinn(config))
    }

    fn from_source(source: ClientSource) -> Self {
        Self {
            source,
            alpn_protocols: Vec::new(),
            transport_configured: false,
            max_idle_timeout: Some(DEFAULT_IDLE_TIMEOUT),
            keep_alive_interval: None,
            max_concurrent_bidi_streams: DEFAULT_CLIENT_MAX_CONCURRENT_BIDI_STREAMS,
            receive_window: DEFAULT_RECEIVE_WINDOW,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
        }
    }

    /// Sets the application protocols advertised for ALPN, in preference order.
    pub fn alpn_protocols<I, P>(mut self, protocols: I) -> Self
    where
        I: IntoIterator<Item = P>,
        P: Into<Vec<u8>>,
    {
        self.alpn_protocols = protocols.into_iter().map(Into::into).collect();
        self
    }

    /// Maximum time a QUIC connection may remain idle before closing. Default: 30 seconds.
    pub fn max_idle_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.max_idle_timeout = timeout;
        self.transport_configured = true;
        self
    }

    /// Interval after which keep-alive packets are sent on an otherwise idle connection.
    /// Default: `None`. When both this and [`max_idle_timeout`](Self::max_idle_timeout) are set,
    /// the keep-alive interval must be strictly shorter than the idle timeout.
    pub fn keep_alive_interval(mut self, interval: Option<Duration>) -> Self {
        self.keep_alive_interval = interval;
        self.transport_configured = true;
        self
    }

    /// Maximum number of concurrent bidirectional streams the server may open on a QUIC
    /// connection. Default: 0.
    ///
    /// A client never accepts streams that the server opens, so a nonzero value only lets the
    /// server open streams that nobody reads, whose data the client still buffers and
    /// acknowledges up to the receive windows.
    pub fn max_concurrent_bidi_streams(mut self, limit: u32) -> Self {
        self.max_concurrent_bidi_streams = limit;
        self.transport_configured = true;
        self
    }

    /// Maximum number of bytes the server may send across all streams of one QUIC connection
    /// beyond what the client has read. Default: 10 000 000 bytes.
    ///
    /// Each stream is also limited to quinn's stream receive window of 1.25 MB. Once the window
    /// is full, every stream of that connection waits until one of them is read. Must be between
    /// 1 and 2^62 - 1.
    pub fn receive_window(mut self, bytes: u64) -> Self {
        self.receive_window = bytes;
        self.transport_configured = true;
        self
    }

    /// Total time allowed to establish a QUIC handshake across resolved addresses.
    /// Default: 10 seconds.
    pub fn handshake_timeout(mut self, timeout: Duration) -> Self {
        self.handshake_timeout = timeout;
        self
    }

    /// Validates all limits, certificate inputs and TLS 1.3 compatibility.
    pub fn validate(&self) -> io::Result<()> {
        self.build_quinn().map(|_| ())
    }

    pub(crate) fn build_quinn(&self) -> io::Result<quinn::ClientConfig> {
        if self.handshake_timeout < Duration::from_millis(1) {
            return Err(invalid("QUIC handshake_timeout must be at least 1ms"));
        }

        let transport = build_transport(
            self.max_idle_timeout,
            self.keep_alive_interval,
            self.max_concurrent_bidi_streams,
            self.receive_window,
        )?;

        match &self.source {
            ClientSource::Quinn(config) => {
                if !self.alpn_protocols.is_empty() || self.transport_configured {
                    return Err(invalid(
                        "TLS and transport settings cannot be combined with QuicClientConfig::with_quinn",
                    ));
                }

                Ok(config.clone())
            }
            ClientSource::Rustls(config) => {
                let tls = if self.alpn_protocols.is_empty() {
                    config.clone()
                } else {
                    let mut cloned = (**config).clone();
                    cloned.alpn_protocols.clone_from(&self.alpn_protocols);
                    Arc::new(cloned)
                };

                let probe_name = "quic-config-check.invalid"
                    .try_into()
                    .expect("valid static DNS name");
                rustls::quic::ClientConnection::new(
                    tls.clone(),
                    rustls::quic::Version::V1,
                    probe_name,
                    Vec::new(),
                )
                .map_err(|error| invalid(error.to_string()))?;

                let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
                    .map_err(|error| invalid(error.to_string()))?;
                let mut client_config = quinn::ClientConfig::new(Arc::new(crypto));
                client_config.transport_config(Arc::new(transport));
                Ok(client_config)
            }
            ClientSource::Roots(roots) => {
                let provider = Arc::new(rustls::crypto::ring::default_provider());
                let mut tls = rustls::ClientConfig::builder_with_provider(provider)
                    .with_protocol_versions(&[&rustls::version::TLS13])
                    .map_err(|error| invalid(error.to_string()))?
                    .with_root_certificates(roots.clone())
                    .with_no_client_auth();
                tls.alpn_protocols.clone_from(&self.alpn_protocols);

                let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls)
                    .map_err(|error| invalid(error.to_string()))?;
                let mut client_config = quinn::ClientConfig::new(Arc::new(crypto));
                client_config.transport_config(Arc::new(transport));
                Ok(client_config)
            }
        }
    }
}

fn build_transport(
    max_idle_timeout: Option<Duration>,
    keep_alive_interval: Option<Duration>,
    max_concurrent_bidi_streams: u32,
    receive_window: u64,
) -> io::Result<quinn::TransportConfig> {
    let idle_timeout = match max_idle_timeout {
        Some(idle) => {
            if idle < Duration::from_millis(1) {
                return Err(invalid("QUIC max_idle_timeout must be at least 1ms"));
            }
            Some(
                quinn::IdleTimeout::try_from(idle)
                    .map_err(|error| invalid(format!("invalid QUIC max_idle_timeout: {error}")))?,
            )
        }
        None => None,
    };

    if let Some(keep_alive) = keep_alive_interval {
        if keep_alive < Duration::from_millis(1) {
            return Err(invalid("QUIC keep_alive_interval must be at least 1ms"));
        }
        if let Some(idle) = max_idle_timeout {
            if keep_alive >= idle {
                return Err(invalid(
                    "QUIC keep_alive_interval must be shorter than max_idle_timeout",
                ));
            }
        }
    }

    let receive_window = match quinn::VarInt::from_u64(receive_window) {
        Ok(window) if window.into_inner() > 0 => window,
        _ => {
            return Err(invalid(
                "QUIC receive_window must be between 1 and 2^62 - 1 bytes",
            ));
        }
    };

    let mut transport = quinn::TransportConfig::default();
    transport.max_idle_timeout(idle_timeout);
    transport.keep_alive_interval(keep_alive_interval);
    transport.max_concurrent_bidi_streams(max_concurrent_bidi_streams.into());
    transport.max_concurrent_uni_streams(0u32.into());
    transport.receive_window(receive_window);
    // Neither end reads QUIC DATAGRAM frames, so do not offer to buffer them.
    transport.datagram_receive_buffer_size(None);
    Ok(transport)
}

fn read_pem_certs(path: &Path) -> io::Result<Vec<CertificateDer<'static>>> {
    let iter = CertificateDer::pem_file_iter(path)
        .map_err(|error| map_pem_error(path, "certificates", error))?;
    let mut certs = Vec::new();
    for item in iter {
        certs.push(item.map_err(|error| map_pem_error(path, "certificates", error))?);
    }

    if certs.is_empty() {
        return Err(invalid(format!(
            "no certificate found in {}",
            path.display()
        )));
    }

    Ok(certs)
}

fn read_pem_key(path: &Path) -> io::Result<PrivateKeyDer<'static>> {
    PrivateKeyDer::from_pem_file(path).map_err(|error| map_pem_error(path, "private key", error))
}

fn map_pem_error(path: &Path, kind: &str, error: pem::Error) -> io::Error {
    match error {
        pem::Error::Io(io_error) => io::Error::new(
            io_error.kind(),
            format!("cannot read {kind} from {}: {io_error}", path.display()),
        ),
        other => invalid(format!("invalid {kind} in {}: {other}", path.display())),
    }
}

fn invalid(message: impl Into<Box<dyn std::error::Error + Send + Sync>>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::{
        path::PathBuf,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    use rustls::{
        RootCertStore,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
    };

    static NEXT_DIR: AtomicUsize = AtomicUsize::new(0);

    pub(crate) struct TempDir(pub(crate) PathBuf);

    impl TempDir {
        pub(crate) fn new(label: &str) -> Self {
            let id = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
            let dir = std::env::temp_dir().join(format!(
                "supersocket-quic-{}-{label}-{id}",
                std::process::id()
            ));
            std::fs::create_dir_all(&dir).unwrap();
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    pub(crate) struct TestIdentity {
        pub(crate) cert_der: CertificateDer<'static>,
        pub(crate) key_der: Vec<u8>,
        pub(crate) cert_pem: String,
        pub(crate) key_pem: String,
    }

    impl TestIdentity {
        pub(crate) fn generate() -> Self {
            let certified =
                rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])
                    .unwrap();
            Self {
                cert_der: certified.cert.der().clone(),
                key_der: certified.signing_key.serialize_der(),
                cert_pem: certified.cert.pem(),
                key_pem: certified.signing_key.serialize_pem(),
            }
        }

        pub(crate) fn private_key(&self) -> PrivateKeyDer<'static> {
            PrivateKeyDer::from(PrivatePkcs8KeyDer::from(self.key_der.clone()))
        }

        pub(crate) fn roots(&self) -> RootCertStore {
            let mut roots = RootCertStore::empty();
            roots.add(self.cert_der.clone()).unwrap();
            roots
        }

        pub(crate) fn quinn_client_config(&self, alpn: &[&[u8]]) -> quinn::ClientConfig {
            let provider = Arc::new(rustls::crypto::ring::default_provider());
            let mut tls = rustls::ClientConfig::builder_with_provider(provider)
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_root_certificates(self.roots())
                .with_no_client_auth();
            tls.alpn_protocols = alpn.iter().map(|protocol| protocol.to_vec()).collect();
            let crypto = quinn::crypto::rustls::QuicClientConfig::try_from(tls).unwrap();
            quinn::ClientConfig::new(Arc::new(crypto))
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::ErrorKind;

    use super::{
        test_support::{TempDir, TestIdentity},
        *,
    };

    fn assert_invalid(result: io::Result<impl fmt::Debug>) {
        assert_eq!(result.unwrap_err().kind(), ErrorKind::InvalidInput);
    }

    #[test]
    fn server_config_validates_bounds_and_redacts_private_key() {
        let id = TestIdentity::generate();
        let base = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key());
        base.validate().unwrap();

        let debug_text = format!("{base:?}");
        assert!(debug_text.contains("<redacted>"));
        assert!(!debug_text.contains(&format!("{:?}", id.key_der)));

        base.clone()
            .max_idle_timeout(Some(Duration::from_secs(20)))
            .keep_alive_interval(Some(Duration::from_secs(5)))
            .alpn_protocols(["hq-interop"])
            .validate()
            .unwrap();

        base.clone()
            .max_idle_timeout(None)
            .keep_alive_interval(Some(Duration::from_secs(5)))
            .validate()
            .unwrap();

        base.clone()
            .receive_window(1)
            .max_concurrent_connections(1)
            .validate()
            .unwrap();

        base.clone()
            .receive_window(quinn::VarInt::MAX.into_inner())
            .max_concurrent_connections(tokio::sync::Semaphore::MAX_PERMITS)
            .validate()
            .unwrap();

        assert_invalid(base.clone().handshake_timeout(Duration::ZERO).validate());
        assert_invalid(base.clone().max_concurrent_handshakes(0).validate());
        assert_invalid(
            base.clone()
                .max_concurrent_handshakes(tokio::sync::Semaphore::MAX_PERMITS + 1)
                .validate(),
        );
        assert_invalid(base.clone().max_concurrent_connections(0).validate());
        assert_invalid(
            base.clone()
                .max_concurrent_connections(tokio::sync::Semaphore::MAX_PERMITS + 1)
                .validate(),
        );
        assert_invalid(base.clone().max_pending_streams(0).validate());
        assert_invalid(
            base.clone()
                .max_pending_streams(tokio::sync::Semaphore::MAX_PERMITS + 1)
                .validate(),
        );
        assert_invalid(base.clone().max_concurrent_bidi_streams(0).validate());
        assert_invalid(base.clone().receive_window(0).validate());
        assert_invalid(
            base.clone()
                .receive_window(quinn::VarInt::MAX.into_inner() + 1)
                .validate(),
        );
        assert_invalid(
            base.clone()
                .max_idle_timeout(Some(Duration::ZERO))
                .validate(),
        );
        assert_invalid(
            base.clone()
                .max_idle_timeout(Some(Duration::MAX))
                .validate(),
        );
        assert_invalid(
            base.clone()
                .keep_alive_interval(Some(Duration::ZERO))
                .validate(),
        );
        assert_invalid(
            base.clone()
                .max_idle_timeout(Some(Duration::from_secs(10)))
                .keep_alive_interval(Some(Duration::from_secs(10)))
                .validate(),
        );
        assert_invalid(
            base.clone()
                .max_idle_timeout(Some(Duration::from_secs(10)))
                .keep_alive_interval(Some(Duration::from_secs(15)))
                .validate(),
        );
        assert_invalid(base.client_auth_optional(true).validate());
    }

    #[test]
    fn server_config_rejects_empty_or_malformed_pem_and_der() {
        let id = TestIdentity::generate();
        assert_invalid(QuicServerConfig::from_der(Vec::new(), id.private_key()).validate());

        let dir = TempDir::new("server-pem");
        let cert_path = dir.0.join("cert.pem");
        let key_path = dir.0.join("key.pem");
        let empty_path = dir.0.join("empty.pem");
        let bad_path = dir.0.join("bad.pem");

        std::fs::write(&cert_path, &id.cert_pem).unwrap();
        std::fs::write(&key_path, &id.key_pem).unwrap();
        std::fs::write(&empty_path, "").unwrap();
        std::fs::write(&bad_path, "-----BEGIN CERTIFICATE-----\nnot-base64\n").unwrap();

        QuicServerConfig::new(&cert_path, &key_path)
            .client_ca(&cert_path)
            .client_auth_optional(true)
            .validate()
            .unwrap();

        assert_invalid(QuicServerConfig::new(&empty_path, &key_path).validate());
        assert_invalid(QuicServerConfig::new(&bad_path, &key_path).validate());
        assert_invalid(QuicServerConfig::new(&cert_path, &empty_path).validate());
    }

    #[test]
    fn server_config_rejects_conflicting_options_and_tls12_only_rustls() {
        let id = TestIdentity::generate();
        let quinn_cfg = QuicServerConfig::from_der(vec![id.cert_der.clone()], id.private_key())
            .build_quinn()
            .unwrap();

        let from_quinn = QuicServerConfig::with_quinn(quinn_cfg);
        from_quinn.validate().unwrap();

        // Listener limits are not transport settings, so they combine with a quinn config.
        from_quinn
            .clone()
            .handshake_timeout(Duration::from_secs(2))
            .max_concurrent_handshakes(8)
            .max_concurrent_connections(8)
            .max_pending_streams(8)
            .validate()
            .unwrap();

        assert_invalid(from_quinn.clone().alpn_protocols(["h3"]).validate());
        assert_invalid(from_quinn.clone().client_ca("ca.pem").validate());
        assert_invalid(from_quinn.clone().client_auth_optional(true).validate());
        assert_invalid(
            from_quinn
                .clone()
                .max_idle_timeout(Some(Duration::from_secs(10)))
                .validate(),
        );
        assert_invalid(
            from_quinn
                .clone()
                .keep_alive_interval(Some(Duration::from_secs(2)))
                .validate(),
        );
        assert_invalid(from_quinn.clone().receive_window(64 * 1024).validate());
        assert_invalid(from_quinn.max_concurrent_bidi_streams(16).validate());

        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls13 = Arc::new(
            rustls::ServerConfig::builder_with_provider(provider.clone())
                .with_protocol_versions(&[&rustls::version::TLS13])
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![id.cert_der.clone()], id.private_key())
                .unwrap(),
        );
        let from_rustls = QuicServerConfig::with_rustls(tls13);
        from_rustls
            .clone()
            .alpn_protocols(["supersocket"])
            .validate()
            .unwrap();
        assert_invalid(from_rustls.clone().client_ca("ca.pem").validate());
        assert_invalid(from_rustls.client_auth_optional(true).validate());

        let tls12_only = Arc::new(
            rustls::ServerConfig::builder_with_provider(provider)
                .with_protocol_versions(&[&rustls::version::TLS12])
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(vec![id.cert_der.clone()], id.private_key())
                .unwrap(),
        );
        assert_invalid(QuicServerConfig::with_rustls(tls12_only).validate());
    }

    #[cfg(feature = "client")]
    #[test]
    fn client_config_validates_bounds_sources_and_tls13_requirement() {
        QuicClientConfig::default().validate().unwrap();

        let id = TestIdentity::generate();
        let dir = TempDir::new("client-pem");
        let ca_path = dir.0.join("ca.pem");
        let empty_path = dir.0.join("empty.pem");
        let bad_path = dir.0.join("bad.pem");
        std::fs::write(&ca_path, &id.cert_pem).unwrap();
        std::fs::write(&empty_path, "").unwrap();
        std::fs::write(&bad_path, "-----BEGIN CERTIFICATE-----\n@@@\n").unwrap();

        let base = QuicClientConfig::from_pem_ca(&ca_path).unwrap();
        base.validate().unwrap();
        QuicClientConfig::from_der_ca([id.cert_der.clone()])
            .unwrap()
            .alpn_protocols(["supersocket"])
            .validate()
            .unwrap();

        assert_invalid(QuicClientConfig::from_pem_ca(&empty_path));
        assert_invalid(QuicClientConfig::from_pem_ca(&bad_path));
        assert_invalid(QuicClientConfig::from_der_ca(std::iter::empty()));
        assert_invalid(QuicClientConfig::from_der_ca([CertificateDer::from(vec![
            0xde, 0xad, 0xbe, 0xef,
        ])]));

        // Unlike a server, a client may refuse every peer-initiated stream.
        base.clone()
            .max_concurrent_bidi_streams(0)
            .validate()
            .unwrap();

        base.clone()
            .max_concurrent_bidi_streams(8)
            .receive_window(1)
            .validate()
            .unwrap();

        base.clone()
            .receive_window(quinn::VarInt::MAX.into_inner())
            .validate()
            .unwrap();

        assert_invalid(base.clone().handshake_timeout(Duration::ZERO).validate());
        assert_invalid(base.clone().receive_window(0).validate());
        assert_invalid(
            base.clone()
                .receive_window(quinn::VarInt::MAX.into_inner() + 1)
                .validate(),
        );
        assert_invalid(
            base.clone()
                .max_idle_timeout(Some(Duration::ZERO))
                .validate(),
        );
        assert_invalid(
            base.clone()
                .max_idle_timeout(Some(Duration::MAX))
                .validate(),
        );
        assert_invalid(
            base.clone()
                .keep_alive_interval(Some(Duration::ZERO))
                .validate(),
        );
        assert_invalid(
            base.clone()
                .max_idle_timeout(Some(Duration::from_secs(5)))
                .keep_alive_interval(Some(Duration::from_secs(5)))
                .validate(),
        );

        let quinn_cfg = base.build_quinn().unwrap();
        let from_quinn = QuicClientConfig::with_quinn(quinn_cfg);
        from_quinn.validate().unwrap();
        assert_invalid(from_quinn.clone().alpn_protocols(["h3"]).validate());
        assert_invalid(
            from_quinn
                .clone()
                .max_idle_timeout(Some(Duration::from_secs(10)))
                .validate(),
        );
        assert_invalid(
            from_quinn
                .clone()
                .keep_alive_interval(Some(Duration::from_secs(2)))
                .validate(),
        );
        assert_invalid(from_quinn.clone().receive_window(64 * 1024).validate());
        assert_invalid(from_quinn.max_concurrent_bidi_streams(16).validate());

        let provider = Arc::new(rustls::crypto::ring::default_provider());
        let tls12_only = Arc::new(
            rustls::ClientConfig::builder_with_provider(provider)
                .with_protocol_versions(&[&rustls::version::TLS12])
                .unwrap()
                .with_root_certificates(id.roots())
                .with_no_client_auth(),
        );
        assert_invalid(QuicClientConfig::with_rustls(tls12_only).validate());
    }
}
