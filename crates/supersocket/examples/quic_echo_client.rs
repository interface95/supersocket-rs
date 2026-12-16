//! Connects to `quic_echo_server` over QUIC and prints one echoed line.
//!
//! ```sh
//! cargo run --example quic_echo_server --features quic
//! cargo run --example quic_echo_client --features quic,client [-- cert.pem]
//! ```

use std::{path::PathBuf, time::Duration};

use supersocket::{
    prelude::*,
    quic::{QuicClientConfig, QuicConnector},
};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let cert = match args.as_slice() {
        [] => std::env::temp_dir().join("supersocket-quic-example/cert.pem"),
        [cert] => PathBuf::from(cert),
        _ => return Err("usage: quic_echo_client [cert.pem]".into()),
    };

    let config = QuicClientConfig::from_pem_ca(cert)?.alpn_protocols(["supersocket-echo"]);
    let connector = QuicConnector::new(config).server_name("localhost");
    let mut client = EasyClient::builder(LineFilter::default)
        .transport(connector)
        .connect("127.0.0.1:4433")
        .await?;

    client.send("hello over QUIC\r\n").await?;
    let reply = tokio::time::timeout(Duration::from_secs(5), client.receive())
        .await??
        .ok_or("server closed before replying")?;
    println!("{}", reply.text);
    client.close().await;
    Ok(())
}
