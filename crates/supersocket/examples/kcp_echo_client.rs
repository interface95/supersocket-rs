//! Run with `cargo run --example kcp_echo_client --features kcp,client` after kcp_echo_server.
//! Append `-- supersocket` to use the .NET SuperSocket.Kcp handshake.

use std::time::Duration;

use supersocket::{
    kcp::{KcpConfig, KcpConnector, KcpHandshake},
    prelude::*,
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let handshake = match std::env::args().nth(1).as_deref() {
        None => KcpHandshake::Standard,
        Some("supersocket") => KcpHandshake::SuperSocket,
        _ => return Err("usage: kcp_echo_client [supersocket]".into()),
    };
    let config = KcpConfig::default().handshake(handshake);
    let mut client = EasyClient::builder(LineFilter::default)
        .transport(KcpConnector::new(config))
        .connect("127.0.0.1:4040")
        .await?;

    client.send("hello over KCP\r\n").await?;
    let reply = tokio::time::timeout(Duration::from_secs(5), client.receive())
        .await??
        .ok_or("server closed before replying")?;
    println!("{}", reply.text);
    client.close().await;
    Ok(())
}
