//! Run with `cargo run --example kcp_echo_server --features kcp`.
//! Append `-- supersocket` on both examples to negotiate a conversation with a hello.

use supersocket::{
    kcp::{KcpConfig, KcpHandshake},
    prelude::*,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let handshake = match std::env::args().nth(1).as_deref() {
        None => KcpHandshake::Standard,
        Some("supersocket") => KcpHandshake::SuperSocket,
        _ => return Err("usage: kcp_echo_server [supersocket]".into()),
    };

    let server = Server::builder(LineFilter::default)
        .listen_kcp("127.0.0.1:4040", KcpConfig::default().handshake(handshake))
        .on_package(async |session, package| {
            session.send(format!("{}\r\n", package.text)).await?;
            Ok(())
        })
        .build()?;

    for address in server.start()? {
        println!("Listening on {address} ({handshake:?})");
    }
    supersocket::shutdown_signal().await?;
    server.shutdown().await;
    Ok(())
}
