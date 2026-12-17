//! KCP client interoperability with a UDP peer independent of the Rust listener.

mod common;

use std::{io, net::SocketAddr, time::Duration};

use common::WAIT;
use supersocket::{
    client::{Connection, Connector, Endpoint},
    kcp::{KcpConfig, KcpConnector, KcpHandshake},
    prelude::*,
};
use tokio::{net::UdpSocket, time::timeout};

const LOCAL: &str = "127.0.0.1:0";
const CONV: u32 = 0x1234_5678;

fn supersocket(timeout: Duration) -> KcpConnector {
    KcpConnector::new(
        KcpConfig::default()
            .handshake(KcpHandshake::SuperSocket)
            .handshake_timeout(timeout),
    )
}

async fn receive_hello(socket: &UdpSocket) -> SocketAddr {
    let mut packet = [0; 64];
    let (length, sender) = socket.recv_from(&mut packet).await.unwrap();
    let mut hello = [0; 24];
    hello[4] = 0x80;
    assert_eq!(&packet[..length], hello);
    sender
}

/// In SuperSocket mode the client confirms the assigned conversation with a window probe.
async fn receive_window_probe(socket: &UdpSocket, client: &EasyClient<TextPackage>) {
    let mut packet = [0; 64];
    let (length, sender) = timeout(WAIT, socket.recv_from(&mut packet))
        .await
        .unwrap()
        .unwrap();
    let mut probe = [0; 24];
    probe[..4].copy_from_slice(&CONV.to_le_bytes());
    probe[4] = 83; // WASK
    probe[6..8].copy_from_slice(&128u16.to_le_bytes());

    assert_eq!(Some(sender), client.local_addr());
    assert_eq!(&packet[..length], probe);
}

async fn check_first_packet(socket: &UdpSocket, client: EasyClient<TextPackage>) {
    client.send("hello\r\n").await.unwrap();

    let mut packet = [0; 2048];
    let (length, sender) = timeout(WAIT, socket.recv_from(&mut packet))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Some(sender), client.local_addr());
    assert_eq!(Some(socket.local_addr().unwrap()), client.peer_addr());
    assert!(length >= 24);
    assert_eq!(packet[..4], CONV.to_le_bytes());
    assert_eq!(packet[4], 81); // PUSH
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn standard_mode_sends_the_fixed_conversation_without_a_hello() {
    let socket = UdpSocket::bind(LOCAL).await.unwrap();
    let connector = KcpConnector::default()
        .local_addr(LOCAL.parse().unwrap())
        .conv(CONV);

    let client = EasyClient::builder(LineFilter::default)
        .transport(connector)
        .connect(socket.local_addr().unwrap())
        .await
        .unwrap();

    check_first_packet(&socket, client).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hello_retries_and_uses_only_the_peers_valid_response() {
    let socket = UdpSocket::bind(LOCAL).await.unwrap();
    let other = UdpSocket::bind(LOCAL).await.unwrap();
    let builder = EasyClient::builder(LineFilter::default).transport(supersocket(WAIT));
    let peer = async {
        let sender = receive_hello(&socket).await;
        let mut response = [0; 24];
        response[4] = 0x80;
        socket.send_to(&response, sender).await.unwrap();
        response[..4].copy_from_slice(&1u32.to_le_bytes());
        other.send_to(&response, sender).await.unwrap();
        socket.send_to(&response[..23], sender).await.unwrap();
        let mut oversized = [0; 25];
        oversized[..24].copy_from_slice(&response);
        socket.send_to(&oversized, sender).await.unwrap();
        response[4] = 81;
        socket.send_to(&response, sender).await.unwrap();

        assert_eq!(receive_hello(&socket).await, sender);
        response[4] = 0x80;
        response[..4].copy_from_slice(&CONV.to_le_bytes());
        socket.send_to(&response, sender).await.unwrap();
    };

    let client = timeout(WAIT, async {
        let dialing = builder.connect(socket.local_addr().unwrap());
        let (connected, ()) = tokio::join!(dialing, peer);
        connected.unwrap()
    })
    .await
    .expect("missing Hello retry");

    receive_window_probe(&socket, &client).await;
    check_first_packet(&socket, client).await;
}

#[tokio::test]
async fn silent_peer_times_out_during_hello() {
    let socket = UdpSocket::bind(LOCAL).await.unwrap();
    let builder =
        EasyClient::builder(LineFilter::default).transport(supersocket(Duration::from_millis(100)));

    let error = timeout(WAIT, builder.connect(socket.local_addr().unwrap()))
        .await
        .unwrap()
        .unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    timeout(WAIT, receive_hello(&socket)).await.unwrap();
}

#[tokio::test]
async fn rejects_invalid_conversations_and_wrapping_a_connection() {
    let target = Endpoint::new("127.0.0.1", 1);
    for connector in [
        KcpConnector::default().conv(0),
        supersocket(WAIT).conv(CONV),
    ] {
        let error = connector.connect(&target, None).await.unwrap_err();

        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
    }

    let previous = Connection::new(common::Stall);
    let error = KcpConnector::default()
        .connect(&target, Some(previous))
        .await
        .unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
}

#[tokio::test]
async fn excludes_targets_of_the_wrong_address_family() {
    let connector = KcpConnector::default().local_addr(LOCAL.parse().unwrap());

    let error = connector
        .connect(&Endpoint::new("::1", 1), None)
        .await
        .unwrap_err();

    assert_eq!(error.kind(), io::ErrorKind::NotFound);
}
