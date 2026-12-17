use kcp_core::{KcpHeader, constants::*};

const HELLO: u8 = 0x80;

pub(crate) fn hello(conv: u32) -> [u8; KcpHeader::SIZE] {
    let mut packet = [0; KcpHeader::SIZE];
    packet[..4].copy_from_slice(&conv.to_le_bytes());
    packet[4] = HELLO;
    packet
}

pub(crate) fn parse_hello(packet: &[u8]) -> Option<u32> {
    if packet.len() != KcpHeader::SIZE || packet[4] != HELLO || packet[5..].iter().any(|&b| b != 0)
    {
        return None;
    }

    Some(u32::from_le_bytes(packet[..4].try_into().unwrap()))
}

/// A segment without data that announces the sender's receive window.
fn window_segment(conv: u32, command: u8, receive_window: u32) -> [u8; KcpHeader::SIZE] {
    let mut packet = [0; KcpHeader::SIZE];
    packet[..4].copy_from_slice(&conv.to_le_bytes());
    packet[4] = command;
    let window = u16::try_from(receive_window).unwrap_or(u16::MAX);
    packet[6..8].copy_from_slice(&window.to_le_bytes());
    packet
}

/// A KCP window probe (WASK). Every KCP engine answers it with its window size (WINS), even
/// before its application has sent anything.
pub(crate) fn window_probe(conv: u32, receive_window: u32) -> [u8; KcpHeader::SIZE] {
    window_segment(conv, IKCP_CMD_WASK, receive_window)
}

/// How a client confirms the ID that a SuperSocket listener assigned: a window size (WINS),
/// which opens the session, then a window probe, which the session's KCP engine answers.
#[cfg(feature = "client")]
pub(crate) fn confirmation(conv: u32, receive_window: u32) -> [u8; 2 * KcpHeader::SIZE] {
    let mut packet = [0; 2 * KcpHeader::SIZE];
    let (size, probe) = packet.split_at_mut(KcpHeader::SIZE);
    size.copy_from_slice(&window_segment(conv, IKCP_CMD_WINS, receive_window));
    probe.copy_from_slice(&window_probe(conv, receive_window));
    packet
}

/// The conversation of a datagram that [`inspect`] accepted, and what its segments show.
pub(crate) struct Segments {
    pub(crate) conv: u32,
    /// A PUSH with sequence number 0: the first data of a conversation.
    pub(crate) first_push: bool,
    /// A window size (WINS), which a KCP engine sends in answer to a window probe.
    pub(crate) window_size: bool,
    /// Nothing but window probes. A SuperSocket listener sends these to a client before the
    /// session exists or while it checks that the client is still there, and an echo service at
    /// the client's address would return them.
    pub(crate) only_probes: bool,
}

/// Check the complete datagram before allocating a route or giving any part of it to KCP.
/// A datagram may pack multiple segments, all of which must belong to the same conversation.
pub(crate) fn inspect(mut packet: &[u8], receive_window: u32) -> Option<Segments> {
    let conv = u32::from_le_bytes(packet.get(..4)?.try_into().ok()?);
    let mut segments = Segments {
        conv,
        first_push: false,
        window_size: false,
        only_probes: true,
    };
    while !packet.is_empty() {
        let (header, data) = packet.split_at_checked(KcpHeader::SIZE)?;
        if header[..4] != conv.to_le_bytes() {
            return None;
        }

        let len = u32::from_le_bytes(header[20..24].try_into().unwrap()) as usize;
        match header[4] {
            IKCP_CMD_PUSH if len != 0 && u32::from(header[5]) < receive_window => {
                segments.first_push |= header[12..16] == [0; 4];
            }
            IKCP_CMD_WINS if len == 0 && header[5] == 0 => segments.window_size = true,
            IKCP_CMD_WASK | IKCP_CMD_ACK if len == 0 && header[5] == 0 => {}
            _ => return None,
        }

        segments.only_probes &= header[4] == IKCP_CMD_WASK;
        packet = data.get(len..)?;
    }

    Some(segments)
}

/// [`inspect`] a datagram that a client received: it must fit the receive limit and belong to
/// the client's conversation.
#[cfg(feature = "client")]
pub(crate) fn inspect_received(
    packet: &[u8],
    conv: u32,
    receive_window: u32,
    limit: usize,
) -> Option<Segments> {
    if packet.len() > limit {
        return None;
    }

    inspect(packet, receive_window).filter(|segments| segments.conv == conv)
}

/// Rewrite a validated conv=0 datagram, including any packed segments.
pub(crate) fn assign_conv(mut packet: &mut [u8], conv: u32) {
    while !packet.is_empty() {
        let (header, data) = packet.split_at_mut(KcpHeader::SIZE);
        header[..4].copy_from_slice(&conv.to_le_bytes());
        let len = u32::from_le_bytes(header[20..24].try_into().unwrap()) as usize;
        packet = &mut data[len..];
    }
}
