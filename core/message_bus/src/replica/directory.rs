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

//! Peers outside the static roster that joined through a join operation,
//! and this node's storage incarnation, shared by every shard.

use iggy_common::ReplicaEndpoint;
use iggy_common::StorageIncarnation;
use std::sync::{Arc, PoisonError, RwLock};

/// A node outside the static roster that this node links to.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DirectoryPeer {
    /// Replica id of the peer, at or above the roster size.
    pub slot: u8,
    /// Replica address of the peer that the lower id of a pair dials.
    pub endpoint: ReplicaEndpoint,
    /// SHA-256 fingerprint pinned to this replica slot when TLS pinning is enabled.
    pub certificate: Option<[u8; 32]>,
    /// Storage incarnation that every link with the peer binds.
    pub storage_incarnation: StorageIncarnation,
}

/// Directory peers and this node's storage incarnation. Shard 0 writes it and
/// every shard reads it in its handshakes, so all bind the same incarnations.
#[derive(Debug, Default)]
pub struct PeerDirectory {
    state: RwLock<DirectoryState>,
}

#[derive(Debug, Default)]
struct DirectoryState {
    released_slots: u32,
    self_incarnation: StorageIncarnation,
    peers: Arc<[DirectoryPeer]>,
}

pub(crate) const fn roster_slot_available(released: u32, slot: u8) -> bool {
    (slot as u32) < u32::BITS && released & (1 << slot) == 0
}

impl PeerDirectory {
    /// Replace every directory peer with `peers`, the last entry of a slot
    /// winning. Returns the removed slots and those with another endpoint or incarnation.
    pub fn replace(&self, peers: impl IntoIterator<Item = DirectoryPeer>) -> Vec<u8> {
        self.replace_with_releases(peers, 0)
    }

    pub(crate) fn contains(&self, slot: u8) -> bool {
        self.read(|state| state.peers.iter().any(|peer| peer.slot == slot))
    }

    pub(crate) fn replace_with_releases(
        &self,
        peers: impl IntoIterator<Item = DirectoryPeer>,
        releases: u32,
    ) -> Vec<u8> {
        let mut next: Vec<DirectoryPeer> = peers.into_iter().collect();
        next.reverse();
        next.sort_by_key(|peer| peer.slot);
        next.dedup_by_key(|peer| peer.slot);
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        let mut changed: Vec<_> = state
            .peers
            .iter()
            .filter(|previous| !next.contains(previous))
            .map(|previous| previous.slot)
            .collect();
        let revoked = releases & !state.released_slots;
        changed.extend((0..32_u8).filter(|slot| revoked & (1 << slot) != 0));
        changed.sort_unstable();
        changed.dedup();
        state.released_slots = releases;
        state.peers = next.into();
        changed
    }

    pub(crate) fn peer_count(&self) -> usize {
        self.read(|state| state.peers.len())
    }

    /// Every directory peer, sorted by slot.
    #[must_use]
    pub fn peers(&self) -> Vec<DirectoryPeer> {
        self.read(|state| state.peers.to_vec())
    }

    pub(crate) fn snapshot(&self) -> (Arc<[DirectoryPeer]>, u32) {
        self.read(|state| (Arc::clone(&state.peers), state.released_slots))
    }

    /// The directory peer in `slot`, if there is one.
    #[must_use]
    pub fn peer(&self, slot: u8) -> Option<DirectoryPeer> {
        self.read(|state| state.peers.iter().find(|peer| peer.slot == slot).cloned())
    }

    /// The storage incarnation of this node's disk, `UNBOUND` until set.
    #[must_use]
    pub fn self_incarnation(&self) -> StorageIncarnation {
        self.read(|state| state.self_incarnation)
    }

    /// Set the storage incarnation of this node's disk; shard 0 calls it at
    /// boot, after the admission of the node.
    pub fn set_self_incarnation(&self, incarnation: StorageIncarnation) {
        self.state
            .write()
            .unwrap_or_else(PoisonError::into_inner)
            .self_incarnation = incarnation;
    }

    fn read<T>(&self, read: impl FnOnce(&DirectoryState) -> T) -> T {
        read(&self.state.read().unwrap_or_else(PoisonError::into_inner))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_roster_slot_must_be_in_range_and_unreleased() {
        assert!(roster_slot_available(0, 31));
        assert!(!roster_slot_available(1 << 31, 31));
        assert!(!roster_slot_available(0, 32));
        assert!(!roster_slot_available(0, u8::MAX));
    }

    fn peer(slot: u8, port: u16, incarnation: u128) -> DirectoryPeer {
        DirectoryPeer {
            slot,
            endpoint: std::net::SocketAddr::from(([127, 0, 0, 1], port))
                .try_into()
                .unwrap(),
            storage_incarnation: StorageIncarnation::from(incarnation),
            certificate: None,
        }
    }

    #[test]
    fn given_directory_when_replacing_should_report_removed_and_changed_slots_only() {
        let directory = PeerDirectory::default();
        assert_eq!(
            directory.replace([peer(5, 1, 7), peer(4, 1, 8), peer(6, 1, 9)]),
            Vec::<u8>::new()
        );
        assert_eq!(
            directory.peers(),
            vec![peer(4, 1, 8), peer(5, 1, 7), peer(6, 1, 9)]
        );
        let changed = directory.replace([peer(4, 1, 8), peer(5, 2, 7), peer(6, 1, 10)]);
        assert_eq!(changed, vec![5, 6], "endpoint and incarnation changes");
        assert_eq!(directory.replace([peer(5, 2, 7)]), vec![4, 6], "removals");
        assert_eq!(
            directory.replace([peer(5, 2, 7), peer(5, 2, 7)]),
            Vec::<u8>::new(),
            "an identical set changes nothing"
        );
    }
}
