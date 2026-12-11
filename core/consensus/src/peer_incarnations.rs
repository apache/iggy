// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

/// The boot incarnation registered for each voter, so a `DoViewChange` an
/// earlier life sent before losing its storage never counts. Memory only.
#[derive(Debug)]
pub struct PeerIncarnations {
    peers: Box<[PeerIncarnation]>,
    minted: u64,
}

impl PeerIncarnations {
    pub fn new(voters: u8) -> Self {
        Self {
            peers: vec![PeerIncarnation::default(); usize::from(voters)].into_boxed_slice(),
            minted: 0,
        }
    }

    /// Whether a vote that `member` stamped with `incarnation` may count.
    pub fn admits(&self, member: u8, incarnation: u128) -> bool {
        incarnation != 0
            && self
                .peers
                .get(usize::from(member))
                .is_some_and(|peer| peer.known == incarnation)
    }

    pub(crate) fn confirmed(&self, member: u8) -> Option<u128> {
        let peer = self.peers.get(usize::from(member))?;
        (peer.known != 0 && peer.challenge == 0).then_some(peer.known)
    }

    /// Resent while outstanding, so an answer slower than a retransmit lands.
    pub fn challenge(&mut self, member: u8, own_incarnation: u128) -> Option<u128> {
        let minted = self.minted.wrapping_add(1);
        let peer = self.peers.get_mut(usize::from(member))?;
        if peer.challenge == 0 {
            peer.challenge = mint_challenge(own_incarnation, minted, member);
            self.minted = minted;
        }
        Some(peer.challenge)
    }

    /// `None` unless the answer echoed the outstanding challenge, else whether
    /// it registered another incarnation than the one known.
    pub fn answer(&mut self, member: u8, challenge: u128, incarnation: u128) -> Option<bool> {
        let peer = self.peers.get_mut(usize::from(member))?;
        if challenge == 0 || incarnation == 0 || peer.challenge != challenge {
            return None;
        }
        let changed = peer.known != incarnation;
        peer.known = incarnation;
        peer.challenge = 0;
        Some(changed)
    }

    /// From an answer to this boot's own probe. Never replaces an entry.
    pub fn fill(&mut self, member: u8, incarnation: u128) {
        if let Some(peer) = self.peers.get_mut(usize::from(member))
            && peer.known == 0
            && incarnation != 0
        {
            peer.known = incarnation;
            // A challenge minted before this write could be answered by the life it replaces.
            peer.challenge = 0;
        }
    }
}

#[derive(Debug, Clone, Copy, Default)]
struct PeerIncarnation {
    known: u128,
    challenge: u128,
}

/// Unique across lives whatever scheme picks incarnations, and never zero.
fn mint_challenge(own_incarnation: u128, minted: u64, member: u8) -> u128 {
    let mut hasher = blake3::Hasher::new_derive_key("apache.iggy recovery challenge v1");
    let _: &mut blake3::Hasher = hasher.update(&own_incarnation.to_le_bytes());
    let _: &mut blake3::Hasher = hasher.update(&minted.to_le_bytes());
    let _: &mut blake3::Hasher = hasher.update(&[member]);
    let mut challenge = [0; 16];
    challenge.copy_from_slice(&hasher.finalize().as_bytes()[..16]);
    u128::from_le_bytes(challenge) | 1
}

#[cfg(test)]
mod tests {
    use super::PeerIncarnations;
    use std::collections::HashSet;

    const PEER: u8 = 2;
    const OWN: u128 = 7;
    const DEAD: u128 = 40;
    const LIVE: u128 = 41;

    #[test]
    fn given_one_challenge_when_two_lives_answer_in_either_order_should_register_only_the_first() {
        for (first, second) in [(DEAD, LIVE), (LIVE, DEAD)] {
            let mut registry = PeerIncarnations::new(3);
            let challenge = registry.challenge(PEER, OWN).expect("voter");

            assert!(registry.answer(PEER, challenge, first).is_some());
            assert!(registry.answer(PEER, challenge, second).is_none());
            assert!(registry.admits(PEER, first));
            assert!(!registry.admits(PEER, second));
        }
    }

    #[test]
    fn given_a_registered_boot_when_challenged_again_should_wait_for_confirmation() {
        let mut registry = PeerIncarnations::new(3);
        registry.fill(PEER, LIVE);
        assert_eq!(registry.confirmed(PEER), Some(LIVE));
        let challenge = registry.challenge(PEER, OWN).expect("voter");
        assert_eq!(registry.confirmed(PEER), None);
        assert_eq!(registry.answer(PEER, challenge, LIVE), Some(false));
        assert_eq!(registry.confirmed(PEER), Some(LIVE));
    }

    #[test]
    fn given_an_outstanding_challenge_when_a_trigger_repeats_should_resend_the_same_challenge() {
        let mut registry = PeerIncarnations::new(3);
        let first = registry.challenge(PEER, OWN).expect("voter");

        assert_eq!(registry.challenge(PEER, OWN), Some(first));
        assert!(registry.answer(PEER, first, LIVE).is_some());
        let next = registry.challenge(PEER, OWN).expect("voter");
        assert_ne!(next, first, "an answered challenge is never reissued");
    }

    #[test]
    fn given_a_registered_entry_when_a_boot_answer_fills_should_keep_the_registration() {
        let mut registry = PeerIncarnations::new(3);
        let challenge = registry.challenge(PEER, OWN).expect("voter");
        assert!(registry.answer(PEER, challenge, LIVE).is_some());

        registry.fill(PEER, DEAD);
        assert!(registry.admits(PEER, LIVE));
        assert!(!registry.admits(PEER, DEAD));
    }

    #[test]
    fn given_sequential_incarnations_when_minting_should_never_repeat_or_reach_zero() {
        let mut seen = HashSet::new();
        for own in 1..=64_u128 {
            let mut registry = PeerIncarnations::new(3);
            for member in 0..3 {
                for _ in 0..4 {
                    let challenge = registry.challenge(member, own).expect("voter");
                    assert_ne!(challenge, 0);
                    assert!(seen.insert(challenge), "challenge repeated");
                    assert!(
                        !(1..=64).contains(&challenge),
                        "challenge equals an incarnation"
                    );
                    assert!(registry.answer(member, challenge, own + 100).is_some());
                }
            }
        }
    }

    #[test]
    fn given_an_unregistered_or_zero_incarnation_should_admit_nothing() {
        let registry = PeerIncarnations::new(3);
        assert!(!registry.admits(PEER, LIVE));
        assert!(!registry.admits(PEER, 0));
        assert!(!registry.admits(5, LIVE));
    }
}
