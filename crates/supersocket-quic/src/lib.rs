//! Multiplexed, TLS 1.3-encrypted QUIC byte streams over UDP for SuperSocket.
//!
//! Register a listener at server startup with [`QuicServerBuilderExt::listen_quic`] or pass a
//! pre-bound [`QuicListener`] to [`ServerBuilder::listener`](supersocket_server::ServerBuilder::listener).
//! Each peer-initiated bidirectional QUIC stream is accepted as an independent SuperSocket
//! session with [`QuicInfo`] accessible through [`QuicInfoExt::quic_info`].
//!
//! Enabling the `client` feature also provides `QuicClientConfig`, `QuicConnector` and
//! `QuicConnection` for `ClientBuilder::transport`.

#[cfg(feature = "client")]
mod client;
mod config;
mod info;
mod listener;
mod stream;

pub use quinn;
pub use rustls;

#[cfg(feature = "client")]
pub use client::{QuicConnection, QuicConnector};
#[cfg(feature = "client")]
pub use config::QuicClientConfig;
pub use config::QuicServerConfig;
pub use info::{QuicInfo, QuicInfoExt};
pub use listener::{QuicListener, QuicListenerFactory, QuicServerBuilderExt};
