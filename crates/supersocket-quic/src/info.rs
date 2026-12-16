use std::sync::Arc;

use rustls::pki_types::CertificateDer;
use supersocket_server::{ConnectionInfo, Session};

/// QUIC connection and stream metadata attached to each accepted session.
///
/// Multiple bidirectional streams opened over the same QUIC connection share one
/// [`connection_id`](Self::connection_id) and TLS handshake metadata while carrying distinct
/// [`stream_id`](Self::stream_id) values. Retrieve it from a session or its connection info
/// through [`QuicInfoExt::quic_info`].
#[derive(Debug, Clone)]
pub struct QuicInfo {
    connection_id: usize,
    stream_id: quinn::StreamId,
    alpn_protocol: Option<Arc<[u8]>>,
    server_name: Option<Arc<str>>,
    peer_certificates: Arc<[CertificateDer<'static>]>,
}

impl QuicInfo {
    /// Stable identifier of the underlying QUIC connection, shared across all streams
    /// multiplexed over that connection.
    pub fn connection_id(&self) -> usize {
        self.connection_id
    }

    /// QUIC stream identifier of this bidirectional stream within its connection.
    pub fn stream_id(&self) -> quinn::StreamId {
        self.stream_id
    }

    /// Application protocol negotiated via ALPN during the QUIC TLS 1.3 handshake, if any.
    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.alpn_protocol.as_deref()
    }

    /// Host name requested by the client via SNI during the QUIC handshake, if any.
    pub fn server_name(&self) -> Option<&str> {
        self.server_name.as_deref()
    }

    /// Certificate chain presented by the client, leaf first; empty when no client certificate
    /// was sent.
    pub fn peer_certificates(&self) -> &[CertificateDer<'static>] {
        &self.peer_certificates
    }
}

/// Per-connection handshake metadata shared cheaply across streams of one QUIC connection.
#[derive(Clone)]
pub(crate) struct ConnectionMeta {
    connection_id: usize,
    alpn_protocol: Option<Arc<[u8]>>,
    server_name: Option<Arc<str>>,
    peer_certificates: Arc<[CertificateDer<'static>]>,
}

impl ConnectionMeta {
    pub(crate) fn from_connection(connection: &quinn::Connection) -> Self {
        let (alpn_protocol, server_name) = match handshake_data(connection) {
            Some(data) => (
                data.protocol.map(Arc::<[u8]>::from),
                data.server_name.map(Arc::<str>::from),
            ),
            None => (None, None),
        };

        let peer_certificates =
            Arc::<[CertificateDer<'static>]>::from(peer_certificates(connection));

        Self {
            connection_id: connection.stable_id(),
            alpn_protocol,
            server_name,
            peer_certificates,
        }
    }

    pub(crate) fn stream_info(&self, stream_id: quinn::StreamId) -> QuicInfo {
        QuicInfo {
            connection_id: self.connection_id,
            stream_id,
            alpn_protocol: self.alpn_protocol.clone(),
            server_name: self.server_name.clone(),
            peer_certificates: self.peer_certificates.clone(),
        }
    }
}

pub(crate) fn handshake_data(
    connection: &quinn::Connection,
) -> Option<quinn::crypto::rustls::HandshakeData> {
    connection
        .handshake_data()
        .and_then(|data| data.downcast::<quinn::crypto::rustls::HandshakeData>().ok())
        .map(|data| *data)
}

pub(crate) fn peer_certificates(connection: &quinn::Connection) -> Vec<CertificateDer<'static>> {
    connection
        .peer_identity()
        .and_then(|identity| identity.downcast::<Vec<CertificateDer<'static>>>().ok())
        .map(|certs| *certs)
        .unwrap_or_default()
}

/// Extension trait for reading [`QuicInfo`] from server connection metadata and sessions.
pub trait QuicInfoExt {
    /// Returns the QUIC connection and stream metadata when this session was accepted by a
    /// [`QuicListener`](crate::QuicListener).
    fn quic_info(&self) -> Option<&QuicInfo>;
}

impl QuicInfoExt for ConnectionInfo {
    fn quic_info(&self) -> Option<&QuicInfo> {
        self.transport_key::<QuicInfo>()
    }
}

impl<S> QuicInfoExt for Session<S> {
    fn quic_info(&self) -> Option<&QuicInfo> {
        self.connection_info().quic_info()
    }
}
