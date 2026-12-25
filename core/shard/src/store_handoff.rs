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

use crate::shards_table::ShardsTable;
use crate::{IggyShard, RestorableMetadataStm};
use consensus::MetadataHandle;
use iggy_binary_protocol::PrepareHeader;
use iggy_common::StorageIncarnation;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::stm::cluster::ClusterState;
pub use metadata::stm::store_duties::FencedOwnerRefusal;
use metadata::stm::stream::StreamsInner;
use server_common::Message;
use tracing::debug;

/// A release of the store duty of an absent `owner` to `successor`, as the
/// metadata primary `reporter` would propose it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FencedOwnerRelease {
    pub owner: u8,
    pub owner_disk: StorageIncarnation,
    pub successor: Option<u8>,
    pub reporter: u8,
    /// The reporter is the caught-up metadata primary and verified the store
    /// root of this cluster.
    pub reporter_verified: bool,
    /// The owner missed the probe rounds that make it sustained unreachable.
    pub owner_unreachable: bool,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    MJ: JournalHandle,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
{
    /// Whether this metadata primary may take over the store duty of the
    /// absent leaving `owner` running `owner_disk` as `successor`.
    pub(crate) fn fenced_store_owner_ready(
        &self,
        owner: u8,
        owner_disk: StorageIncarnation,
        successor: Option<u8>,
    ) -> bool {
        let metadata = self.plane.metadata();
        let Some(group) = metadata.consensus.as_ref() else {
            return false;
        };
        let release = FencedOwnerRelease {
            owner,
            owner_disk,
            successor,
            reporter: group.node_id(),
            reporter_verified: metadata.is_caught_up_primary()
                && metadata.applied_frontier().tiered_storage_ready(),
            owner_unreachable: self.sustained_unreachable_nodes_mask() & node_bit(owner) != 0,
        };
        let refusal = metadata
            .mux_stm
            .streams()
            .read(|inner| fenced_owner_refusal(&inner.cluster, inner, release));
        if let Some(refusal) = refusal {
            debug!(
                owner,
                "Store duty of node {owner} stays with it: {refusal}."
            );
        }
        refusal.is_none()
    }

    /// Whether this caught-up verified metadata primary may replace an existing
    /// claim successor because the leaving claim owner is sustained unreachable.
    pub(crate) fn claim_successor_replacement_ready(&self, successor: u8) -> bool {
        let metadata = self.plane.metadata();
        let Some(group) = metadata.consensus.as_ref() else {
            return false;
        };
        if successor != group.node_id()
            || !metadata.is_caught_up_primary()
            || !metadata.applied_frontier().tiered_storage_ready()
        {
            return false;
        }
        let unreachable = self.sustained_unreachable_nodes_mask();
        metadata.mux_stm.streams().read(|inner| {
            let cluster = &inner.cluster;
            let Some(claim) = cluster.store.claim else {
                return false;
            };
            let owner_bit = node_bit(claim.node);
            claim.node != successor
                && claim.successor.is_some()
                && cluster.leaving_nodes() & owner_bit != 0
                && unreachable & owner_bit != 0
                && cluster.leaving_nodes() & node_bit(successor) == 0
                && cluster.is_metadata_voter(successor)
        })
    }
}

/// `None` when `release` may commit. Every refusal names what is missing.
///
/// The probe mask alone proves only silence. The committed fence is the
/// placement that retires the owner disk with no copy left on it, so every
/// manifest it may still write carries an older configuration epoch that the
/// conditional manifest puts depose, and a duty still owed by that disk.
#[must_use]
pub fn fenced_owner_refusal(
    cluster: &ClusterState,
    streams: &StreamsInner,
    release: FencedOwnerRelease,
) -> Option<FencedOwnerRefusal> {
    let FencedOwnerRelease {
        owner,
        owner_disk,
        successor,
        reporter,
        reporter_verified,
        owner_unreachable,
    } = release;
    if successor != Some(reporter) || owner == reporter {
        return Some(FencedOwnerRefusal::NotTheSuccessor);
    }
    if !reporter_verified {
        return Some(FencedOwnerRefusal::SuccessorUnverified);
    }
    if let Err(refusal) = cluster.fenced_owner_release(streams, owner, owner_disk, successor) {
        return Some(refusal);
    }
    if !owner_unreachable {
        return Some(FencedOwnerRefusal::OwnerReachable);
    }
    None
}

fn node_bit(node: u8) -> u32 {
    1u32.checked_shl(u32::from(node)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::StorageIncarnation;
    use metadata::stm::cluster::{MovePhase, MoveRecord, StoredConfiguration};
    use metadata::stm::placement_operation::{PlacementKind, PlacementPhase, PlacementRecord};
    use metadata::stm::store_duties::{StoreClaim, StoreDuties, StoreRelease};
    use metadata::stm::stream::Streams;
    use server_common::sharding::IggyNamespace;
    use std::collections::{BTreeMap, BTreeSet};

    const ROSTER: u32 = 0b111;
    const SUCCESSOR: u8 = 0;
    const OWNER: u8 = 2;
    const PLACEMENT: u64 = 20;
    const TRANSFER: u64 = 21;

    #[test]
    fn given_only_an_unreachable_owner_when_no_committed_fence_exists_should_refuse() {
        let unfenced = [
            (ClusterState::default(), FencedOwnerRefusal::OwnerNotLeaving),
            (
                ClusterState {
                    placements: BTreeMap::new(),
                    ..fenced_cluster()
                },
                FencedOwnerRefusal::OwnerNotLeaving,
            ),
            (
                ClusterState {
                    moves: BTreeMap::from([(PLACEMENT + 2, move_off(OWNER))]),
                    ..fenced_cluster()
                },
                FencedOwnerRefusal::OwnerHoldsCopies,
            ),
            (
                ClusterState {
                    store: claim(OWNER, disk(OWNER), None),
                    ..fenced_cluster()
                },
                FencedOwnerRefusal::ClaimNotTransferred,
            ),
        ];

        for (cluster, expected) in unfenced {
            assert_eq!(
                fenced_owner_refusal(&cluster, &StreamsInner::default(), release()),
                Some(expected)
            );
        }
        assert_eq!(
            fenced_owner_refusal(&fenced_cluster(), &StreamsInner::default(), release()),
            None
        );
    }

    #[test]
    fn given_a_committed_copy_on_the_owner_when_releasing_should_refuse_until_it_moved_off() {
        let streams = Streams::default();
        let namespace = IggyNamespace::new(1, 1, 0);
        streams.seed_namespace_on(
            namespace,
            namespace.inner(),
            0,
            iggy_common::Durability::Persisted,
            &[SUCCESSOR, 1, OWNER],
        );

        assert_eq!(
            streams.read(|inner| fenced_owner_refusal(&fenced_cluster(), inner, release())),
            Some(FencedOwnerRefusal::OwnerHoldsCopies)
        );
    }

    #[test]
    fn given_a_release_whose_reply_was_lost_when_the_transfer_is_retried_should_refuse_it_and_never_release_the_next_disk()
     {
        let before = fenced_cluster();
        assert_eq!(
            fenced_owner_refusal(&before, &StreamsInner::default(), release()),
            None,
            "the first transfer passes"
        );
        let committed = ClusterState {
            store: StoreDuties {
                claim: Some(StoreClaim {
                    node: SUCCESSOR,
                    incarnation: disk(SUCCESSOR),
                    successor: None,
                    revision: TRANSFER + 1,
                }),
                releases: BTreeMap::from([(
                    OWNER,
                    StoreRelease {
                        incarnation: disk(OWNER),
                        successor: Some(SUCCESSOR),
                    },
                )]),
            },
            ..before
        };
        let rebound = ClusterState {
            static_bindings: BTreeMap::from([
                (SUCCESSOR, disk(SUCCESSOR)),
                (1, disk(1)),
                (OWNER, StorageIncarnation::from(0x99)),
            ]),
            ..committed.clone()
        };
        let retries = [
            (committed, FencedOwnerRefusal::NoDuty),
            (rebound, FencedOwnerRefusal::OwnerDiskChanged),
        ];

        for (cluster, expected) in retries {
            assert_eq!(
                fenced_owner_refusal(&cluster, &StreamsInner::default(), release()),
                Some(expected)
            );
        }
    }

    #[test]
    fn given_a_restored_or_replaced_owner_disk_when_a_stale_release_arrives_should_refuse() {
        let replaced = StorageIncarnation::from(0x99);
        let restored = ClusterState {
            static_bindings: BTreeMap::from([
                (SUCCESSOR, disk(SUCCESSOR)),
                (1, disk(1)),
                (OWNER, replaced),
            ]),
            ..fenced_cluster()
        };
        let stale_claim = ClusterState {
            store: claim(OWNER, replaced, Some(SUCCESSOR)),
            ..fenced_cluster()
        };

        for cluster in [restored, stale_claim] {
            assert_eq!(
                fenced_owner_refusal(&cluster, &StreamsInner::default(), release()),
                Some(FencedOwnerRefusal::OwnerDiskChanged)
            );
        }
        assert_eq!(
            fenced_owner_refusal(
                &fenced_cluster(),
                &StreamsInner::default(),
                FencedOwnerRelease {
                    owner_disk: replaced,
                    ..release()
                }
            ),
            Some(FencedOwnerRefusal::OwnerDiskChanged)
        );
    }

    #[test]
    fn given_a_fenced_owner_when_the_successor_or_its_evidence_is_wrong_should_name_the_blocker() {
        let cases = [
            (
                FencedOwnerRelease {
                    successor: Some(1),
                    ..release()
                },
                FencedOwnerRefusal::NotTheSuccessor,
            ),
            (
                FencedOwnerRelease {
                    reporter_verified: false,
                    ..release()
                },
                FencedOwnerRefusal::SuccessorUnverified,
            ),
            (
                FencedOwnerRelease {
                    owner_unreachable: false,
                    ..release()
                },
                FencedOwnerRefusal::OwnerReachable,
            ),
        ];

        for (release, expected) in cases {
            assert_eq!(
                fenced_owner_refusal(&fenced_cluster(), &StreamsInner::default(), release),
                Some(expected)
            );
        }
        let successor_left = ClusterState {
            metadata_configuration: Some(StoredConfiguration {
                epoch: 1,
                members: vec![1, OWNER],
                incarnations: vec![disk(1), disk(OWNER)],
            }),
            ..fenced_cluster()
        };
        assert_eq!(
            fenced_owner_refusal(&successor_left, &StreamsInner::default(), release()),
            Some(FencedOwnerRefusal::SuccessorLeaving)
        );
    }

    #[test]
    fn given_an_owner_that_sweeps_for_another_node_when_fenced_should_accept_other_successor_and_refuse_donor()
     {
        let sweeps_for_peer = ClusterState {
            store: StoreDuties {
                claim: Some(StoreClaim {
                    node: 1,
                    incarnation: disk(1),
                    successor: None,
                    revision: TRANSFER,
                }),
                releases: BTreeMap::from([(
                    1,
                    StoreRelease {
                        incarnation: disk(1),
                        successor: Some(OWNER),
                    },
                )]),
            },
            ..fenced_cluster()
        };
        assert_eq!(
            fenced_owner_refusal(&sweeps_for_peer, &StreamsInner::default(), release()),
            None
        );

        let sweeps_for_successor = ClusterState {
            store: StoreDuties {
                claim: Some(StoreClaim {
                    node: 1,
                    incarnation: disk(1),
                    successor: None,
                    revision: TRANSFER,
                }),
                releases: BTreeMap::from([(
                    SUCCESSOR,
                    StoreRelease {
                        incarnation: disk(SUCCESSOR),
                        successor: Some(OWNER),
                    },
                )]),
            },
            ..fenced_cluster()
        };
        assert_eq!(
            fenced_owner_refusal(&sweeps_for_successor, &StreamsInner::default(), release()),
            Some(FencedOwnerRefusal::SuccessorReleased)
        );

        let claim_owner_sweeps_for_successor = ClusterState {
            store: StoreDuties {
                releases: BTreeMap::from([(
                    SUCCESSOR,
                    StoreRelease {
                        incarnation: disk(SUCCESSOR),
                        successor: Some(OWNER),
                    },
                )]),
                ..claim(OWNER, disk(OWNER), Some(SUCCESSOR))
            },
            ..fenced_cluster()
        };
        assert_eq!(
            fenced_owner_refusal(
                &claim_owner_sweeps_for_successor,
                &StreamsInner::default(),
                release()
            ),
            Some(FencedOwnerRefusal::SuccessorReleased)
        );
    }

    fn release() -> FencedOwnerRelease {
        FencedOwnerRelease {
            owner: OWNER,
            owner_disk: disk(OWNER),
            successor: Some(SUCCESSOR),
            reporter: SUCCESSOR,
            reporter_verified: true,
            owner_unreachable: true,
        }
    }

    /// Node 2 leaves under an evacuation, holds no copy, and the committed
    /// claim names this primary as its successor.
    fn fenced_cluster() -> ClusterState {
        ClusterState {
            revision: TRANSFER,
            static_bindings: BTreeMap::from([
                (SUCCESSOR, disk(SUCCESSOR)),
                (1, disk(1)),
                (OWNER, disk(OWNER)),
            ]),
            placements: BTreeMap::from([(
                PLACEMENT,
                PlacementRecord {
                    operation_id: PLACEMENT,
                    request_id: 1,
                    static_roster: ROSTER,
                    kind: PlacementKind::Evacuate {
                        node: OWNER,
                        incarnation: disk(OWNER),
                    },
                    phase: PlacementPhase::Moving,
                    revision: PLACEMENT,
                    inflight: BTreeSet::new(),
                    moves_started: 0,
                    moves_completed: 0,
                    moves_abandoned: 0,
                    created_at_us: 0,
                },
            )]),
            store: claim(OWNER, disk(OWNER), Some(SUCCESSOR)),
            ..ClusterState::default()
        }
    }

    fn claim(node: u8, incarnation: StorageIncarnation, successor: Option<u8>) -> StoreDuties {
        StoreDuties {
            claim: Some(StoreClaim {
                node,
                incarnation,
                successor,
                revision: TRANSFER,
            }),
            releases: BTreeMap::new(),
        }
    }

    /// A move of one partition off `node` that may still run.
    fn move_off(node: u8) -> MoveRecord {
        MoveRecord {
            operation_id: PLACEMENT + 2,
            request_id: 9,
            namespace: IggyNamespace::new(1, 1, 0).inner(),
            partition_incarnation: 3,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![SUCCESSOR, 1, node],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![SUCCESSOR, 1, 3],
                incarnations: [SUCCESSOR, 1, 3].map(disk).to_vec(),
            },
            primary_node: SUCCESSOR,
            phase: MovePhase::Staging,
            acked_nodes: 0,
            released_nodes: 0,
            store_checks: BTreeMap::new(),
            waived_nodes: 0,
            abandonment: None,
            retained_donors: BTreeMap::new(),
            superseded_by: None,
            created_at_us: 0,
            updated_op: PLACEMENT + 2,
            staged_nodes: 0,
        }
    }

    fn disk(node: u8) -> StorageIncarnation {
        StorageIncarnation::from(0x10 + u128::from(node))
    }
}
