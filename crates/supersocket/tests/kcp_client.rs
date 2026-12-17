//! KCP client interoperability with a UDP peer independent of the Rust listener.

mod common;

use std::{io, net::SocketAddr, time::Duration};

use common::WAIT;
use supersocket::{
    client::{Connection, Connector, Endpoint},
    kcp::{KcpConfig, KcpConnector, KcpHandshake},
    prelude::*,
};
use tokio::{
    net::UdpSocket,
    time::{Instant, timeout},
};

const LOCAL: &str = "127.0.0.1:0";
const CONV: u32 = 0x1234_5678;

fn supersocket(timeout: Duration) -> KcpConnector {
    KcpConnector::new(
        KcpConfig::default()
            .handshake(KcpHandshake::SuperSocket)
            .handshake_timeout(timeout),
    )
}

fn hello(conv: u32) -> [u8; 24] {
    let mut packet = [0; 24];
    packet[..4].copy_from_slice(&conv.to_le_bytes());
    packet[4] = 0x80;
    packet
}

/// A segment without data, such as a window probe (83) or a window size (84).
fn control(conv: u32, cmd: u8) -> [u8; 24] {
    let mut packet = [0; 24];
    packet[..4].copy_from_slice(&conv.to_le_bytes());
    packet[4] = cmd;
    packet[6..8].copy_from_slice(&128u16.to_le_bytes());
    packet
}

fn push(conv: u32, sn: u32, data: &[u8]) -> Vec<u8> {
    let mut packet = control(conv, 81).to_vec();
    packet[12..16].copy_from_slice(&sn.to_le_bytes());
    packet[20..24].copy_from_slice(&(data.len() as u32).to_le_bytes());
    packet.extend_from_slice(data);
    packet
}

/// In SuperSocket mode the client confirms the assigned conversation with one datagram: a
/// window size, which opens the session, and a window probe, which the session answers.
fn confirmation(conv: u32) -> Vec<u8> {
    [control(conv, 84), control(conv, 83)].concat()
}

async fn receive_hello(socket: &UdpSocket) -> SocketAddr {
    let mut packet = [0; 64];
    let (length, sender) = socket.recv_from(&mut packet).await.unwrap();
    assert_eq!(&packet[..length], hello(0));
    sender
}

async fn receive_confirmation(socket: &UdpSocket, client: SocketAddr) {
    let mut packet = [0; 64];
    let (length, sender) = timeout(WAIT, socket.recv_from(&mut packet))
        .await
        .unwrap()
        .unwrap();

    assert_eq!(sender, client);
    assert_eq!(&packet[..length], confirmation(CONV));
}

/// Answers a hello the way a SuperSocket listener does: the reply, then a window probe.
async fn assign(socket: &UdpSocket, client: SocketAddr) {
    socket.send_to(&hello(CONV), client).await.unwrap();
    socket.send_to(&control(CONV, 83), client).await.unwrap();
}

async fn check_first_packet(socket: &UdpSocket, client: EasyClient<TextPackage>) {
    client.send("hello\r\n").await.unwrap();

    let mut packet = [0; 2048];
    let (length, sender) = loop {
        let (length, sender) = timeout(WAIT, socket.recv_from(&mut packet))
            .await
            .unwrap()
            .unwrap();
        // The client may have repeated its confirmation before it received the answer.
        if packet[..length] != confirmation(CONV) {
            break (length, sender);
        }
    };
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
        assign(&socket, sender).await;

        // The client connects only once the peer's KCP engine answers its confirmation.
        receive_confirmation(&socket, sender).await;
        socket.send_to(&control(CONV, 84), sender).await.unwrap();
    };

    let client = timeout(WAIT, async {
        let dialing = builder.connect(socket.local_addr().unwrap());
        let (connected, ()) = tokio::join!(dialing, peer);
        connected.unwrap()
    })
    .await
    .expect("missing Hello retry");

    check_first_packet(&socket, client).await;
}

#[tokio::test]
async fn connecting_fails_unless_the_server_opens_the_session() {
    let socket = UdpSocket::bind(LOCAL).await.unwrap();
    let budget = Duration::from_millis(600);
    let builder = EasyClient::builder(LineFilter::default).transport(supersocket(budget));
    let mut confirmations = 0;
    // Assigns an ID but never opens the session, like a listener whose backlog is full.
    let peer = async {
        let sender = receive_hello(&socket).await;
        assign(&socket, sender).await;
        loop {
            receive_confirmation(&socket, sender).await;
            confirmations += 1;
        }
    };

    let started = Instant::now();
    let error = tokio::select! {
        () = peer => unreachable!(),
        connected = builder.connect(socket.local_addr().unwrap()) => connected.unwrap_err(),
    };
    let elapsed = started.elapsed();

    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(elapsed >= budget && elapsed < WAIT, "{elapsed:?}");
    // Sent right after the reply and repeated every 250 ms.
    assert!(confirmations >= 2, "{confirmations} confirmations");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn data_sent_before_or_with_the_servers_answer_reaches_the_client() {
    for packed in [false, true] {
        let socket = UdpSocket::bind(LOCAL).await.unwrap();
        let builder = EasyClient::builder(LineFilter::default).transport(supersocket(WAIT));
        let peer = async {
            let sender = receive_hello(&socket).await;
            assign(&socket, sender).await;
            receive_confirmation(&socket, sender).await;

            // A server that greets its clients sends data as soon as it opens the session,
            // so its first data can come with or ahead of the answer to the window probe.
            let window = control(CONV, 84);
            let first = push(CONV, 0, b"first\r\n");
            let second = push(CONV, 1, b"second\r\n");
            if packed {
                let answer = [&window[..], &first, &second].concat();
                socket.send_to(&answer, sender).await.unwrap();
            } else {
                socket.send_to(&first, sender).await.unwrap();
                let answer = [&window[..], &second].concat();
                socket.send_to(&answer, sender).await.unwrap();
            }
        };

        let mut client = timeout(WAIT, async {
            let dialing = builder.connect(socket.local_addr().unwrap());
            let (connected, ()) = tokio::join!(dialing, peer);
            connected.unwrap()
        })
        .await
        .unwrap();

        // The peer never retransmits, so a datagram that the handshake dropped is lost.
        for expected in ["first", "second"] {
            let line = timeout(WAIT, client.receive())
                .await
                .unwrap()
                .unwrap()
                .unwrap();
            assert_eq!(line.text, expected, "packed: {packed}");
        }
    }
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
