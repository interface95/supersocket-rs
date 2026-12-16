//! Echoes lines over multiplexed QUIC streams. Pass a PEM certificate and key, or run without
//! arguments to generate a self-signed certificate for `localhost` and `127.0.0.1` in the
//! temporary directory so `quic_echo_client` can trust it out of the box.
//!
//! ```sh
//! cargo run --example quic_echo_server --features quic [-- cert.pem key.pem]
//! cargo run --example quic_echo_client --features quic,client [-- cert.pem]
//! ```

use std::path::PathBuf;

use supersocket::{prelude::*, quic::QuicServerConfig};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let args: Vec<String> = std::env::args().skip(1).collect();
    let (cert, key) = match args.as_slice() {
        [] => self_signed()?,
        [cert, key] => (PathBuf::from(cert), PathBuf::from(key)),
        _ => return Err("usage: quic_echo_server [cert.pem key.pem]".into()),
    };

    let config = QuicServerConfig::new(cert, key).alpn_protocols(["supersocket-echo"]);
    let server = Server::builder(LineFilter::default)
        .listen_quic("127.0.0.1:4433", config)
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()?;

    for address in server.start()? {
        tracing::info!(%address, "listening");
    }

    supersocket::shutdown_signal().await?;
    server.shutdown().await;
    Ok(())
}

fn self_signed() -> Result<(PathBuf, PathBuf), Box<dyn std::error::Error>> {
    let certified =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])?;
    let directory = std::env::temp_dir().join("supersocket-quic-example");
    std::fs::create_dir_all(&directory)?;
    let (cert, key) = (directory.join("cert.pem"), directory.join("key.pem"));
    std::fs::write(&cert, certified.cert.pem())?;
    std::fs::write(&key, certified.signing_key.serialize_pem())?;
    tracing::info!(cert = %cert.display(), "using a self-signed certificate");
    Ok((cert, key))
}
