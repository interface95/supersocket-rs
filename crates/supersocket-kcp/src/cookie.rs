//! Conversation IDs for the SuperSocket hello that need no state per hello.

use std::{
    hash::{BuildHasher, RandomState},
    net::SocketAddr,
    time::Duration,
};

use tokio::time::Instant;

/// IDs an address can get per epoch, so that a client can reconnect from the same address
/// while its previous session is still alive.
const ATTEMPTS: u8 = 4;

/// Derives the conversation ID for a hello from the client's address, the current epoch and a
/// random key of the listener, like a TCP SYN cookie. Only a client that received the reply at
/// that address knows the ID, and checking an ID needs no record of the hello it answered.
#[derive(Clone)]
pub(crate) struct Cookies {
    /// Used as a keyed pseudorandom function, which is more than std promises: it promises only
    /// resistance to HashDoS, and its SipHash-1-3 with a random 128-bit key is an implementation
    /// detail. `RandomState::new` also derives the keys it makes on one thread from one random
    /// key by incrementing one half, so the listeners of a thread have related keys. Guessing an
    /// ID still needs an attack on SipHash that works with related keys. No dependency of this
    /// crate provides an explicit keyed PRF.
    key: RandomState,
    started: Instant,
    epoch: Duration,
}

impl Cookies {
    /// IDs change every `epoch` and stay valid for one more, so an ID expires between one and
    /// two epochs after it was offered.
    pub(crate) fn new(epoch: Duration) -> Self {
        Self {
            key: RandomState::new(),
            started: Instant::now(),
            epoch,
        }
    }

    /// The IDs for `peer` in the current epoch, in the order they are offered.
    pub(crate) fn offers(&self, peer: SocketAddr) -> impl Iterator<Item = u32> + '_ {
        let epoch = self.current();
        (0..ATTEMPTS).map(move |attempt| self.conv(peer, epoch, attempt))
    }

    /// Whether `conv` was offered to `peer` in the current or the previous epoch.
    pub(crate) fn verify(&self, peer: SocketAddr, conv: u32) -> bool {
        let current = self.current();
        [Some(current), current.checked_sub(1)]
            .into_iter()
            .flatten()
            .any(|epoch| (0..ATTEMPTS).any(|attempt| self.conv(peer, epoch, attempt) == conv))
    }

    fn current(&self) -> u64 {
        let epochs = self.started.elapsed().as_nanos() / self.epoch.as_nanos();
        u64::try_from(epochs).unwrap_or(u64::MAX)
    }

    fn conv(&self, peer: SocketAddr, epoch: u64, attempt: u8) -> u32 {
        // Not the whole address: the flow label and scope ID of an IPv6 peer do not matter.
        nonzero(self.key.hash_one((peer.ip(), peer.port(), epoch, attempt)))
    }
}

/// A hello with conversation 0 asks for an ID, so 0 is never assigned.
fn nonzero(hash: u64) -> u32 {
    (hash as u32).max(1)
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv6Addr, SocketAddrV6};

    use tokio::time::advance;

    use super::*;

    const EPOCH: Duration = Duration::from_secs(5);
    const MS: Duration = Duration::from_millis(1);

    fn peer() -> SocketAddr {
        "192.0.2.1:4000".parse().unwrap()
    }

    #[tokio::test(start_paused = true)]
    async fn an_id_offered_early_in_an_epoch_expires_two_epochs_later() {
        let cookies = Cookies::new(EPOCH);

        let conv = cookies.offers(peer()).next().unwrap();
        advance(EPOCH * 2 - MS).await;

        assert!(cookies.verify(peer(), conv));
        advance(MS).await;
        assert!(!cookies.verify(peer(), conv));
    }

    #[tokio::test(start_paused = true)]
    async fn an_id_offered_late_in_an_epoch_expires_after_the_next_one() {
        let cookies = Cookies::new(EPOCH);
        advance(EPOCH - MS).await;

        let conv = cookies.offers(peer()).next().unwrap();
        advance(MS).await;

        assert!(cookies.verify(peer(), conv));
        assert_ne!(cookies.offers(peer()).next(), Some(conv));
        advance(EPOCH - MS).await;
        assert!(cookies.verify(peer(), conv));
        advance(MS).await;
        assert!(!cookies.verify(peer(), conv));
    }

    #[tokio::test(start_paused = true)]
    async fn every_offer_is_valid_for_its_ip_and_port_only() {
        let cookies = Cookies::new(EPOCH);
        let address = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 4000, 0, 0);
        let labelled = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 4000, 7, 3);
        let other_port = SocketAddrV6::new(Ipv6Addr::LOCALHOST, 4001, 0, 0);

        let offers: Vec<_> = cookies.offers(address.into()).collect();

        assert_eq!(offers.len(), usize::from(ATTEMPTS));
        assert_eq!(offers, cookies.offers(labelled.into()).collect::<Vec<_>>());
        for &conv in &offers {
            assert!(cookies.verify(labelled.into(), conv));
            assert!(!cookies.verify(other_port.into(), conv));
            assert!(!cookies.verify(peer(), conv));
        }
    }

    #[test]
    fn an_id_is_never_zero() {
        assert_eq!(nonzero(0), 1);
        assert_eq!(nonzero(0xffff_ffff_0000_0000), 1);
        assert_eq!(nonzero(0xffff_ffff_0000_0007), 7);
        assert_eq!(nonzero(u64::MAX), u32::MAX);
    }
}
