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

//! The replicated store duties: which node claims the store root of the
//! cluster, and which nodes settled the objects they wrote there. A node
//! with a duty keeps its metadata vote.

use crate::applied_frontier::AppliedFrontier;
use crate::stm::cluster::{ClusterState, node_mask};
use crate::stm::result::{ManageClusterResult, ReportClusterTransitionResult};
use crate::stm::stream::StreamsInner;
use iggy_binary_protocol::requests::cluster::WireStoreDuty;
use iggy_common::StorageIncarnation;
use serde::{Deserialize, Serialize};
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;

/// A store duty that keeps a node's metadata vote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum StoreDuty {
    /// The node claims the store root.
    Claim,
    /// Objects the node wrote or keeps in the store are not settled.
    Objects,
}

/// Who claims the store root, and which nodes settled their objects.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreDuties {
    /// `None` until the claimer reports the root it verified.
    pub claim: Option<StoreClaim>,
    /// The disk whose objects each node settled.
    pub releases: BTreeMap<u8, StoreRelease>,
}

/// The claim of one node on the store root.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreClaim {
    /// The node that holds the claim.
    pub node: u8,
    /// The disk `node` ran on when the claim passed to it.
    pub incarnation: StorageIncarnation,
    /// The node a planned transfer hands the claim to, until it commits.
    pub successor: Option<u8>,
    /// The metadata op that last changed the claim.
    pub revision: u64,
}

/// The record that a node settled the store objects it wrote.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoreRelease {
    /// The disk the node ran on when it settled them.
    pub incarnation: StorageIncarnation,
    /// The node that took over the objects left behind, `None` when none were.
    pub successor: Option<u8>,
}

impl ClusterState {
    /// The store duty `node` still holds. Before the claimer reports, the
    /// lowest static node claims, as at boot. While no topic keeps data in the
    /// store, only the holder of a verified claim owes one.
    #[must_use]
    pub fn store_duty(
        &self,
        node: u8,
        static_roster: u32,
        streams: &StreamsInner,
    ) -> Option<StoreDuty> {
        let keeps_data = streams.keeps_store_data();
        let Some(claim) = self.store.claim else {
            if !keeps_data {
                return None;
            }
            return Some(if static_roster.trailing_zeros() == u32::from(node) {
                StoreDuty::Claim
            } else {
                StoreDuty::Objects
            });
        };
        if claim.node == node || claim.successor == Some(node) {
            return Some(StoreDuty::Claim);
        }
        if !keeps_data {
            return None;
        }
        let settled = self.store.releases.get(&node).is_some_and(|release| {
            Some(release.incarnation) == self.storage_incarnation(node, static_roster)
        });
        (!settled).then_some(StoreDuty::Objects)
    }

    /// Record that store duty `duty` of `node` changed, at `metadata_op`.
    pub(crate) fn record_store_duty(
        &mut self,
        node: u8,
        duty: WireStoreDuty,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let incarnation = self
            .node_disk(node)
            .ok_or(ReportClusterTransitionResult::TransitionMismatch)?;
        let claim = self.store.claim;
        match (duty, claim) {
            (WireStoreDuty::Claimed, None) => {
                self.store.claim = Some(StoreClaim {
                    node,
                    incarnation,
                    successor: None,
                    revision: metadata_op,
                });
            }
            (WireStoreDuty::Claimed, Some(claim))
                if claim.node == node && claim.incarnation == incarnation => {}
            (WireStoreDuty::TransferClaim, Some(claim))
                if claim.node != node && claim.successor.is_none_or(|next| next == node) =>
            {
                self.store.claim = Some(StoreClaim {
                    successor: Some(node),
                    revision: metadata_op,
                    ..claim
                });
            }
            (WireStoreDuty::ClaimReleased, Some(claim)) if claim.node == node => {
                let successor = claim
                    .successor
                    .ok_or(ReportClusterTransitionResult::TransitionOutOfOrder)?;
                self.store.claim = Some(StoreClaim {
                    node: successor,
                    incarnation: self
                        .node_disk(successor)
                        .ok_or(ReportClusterTransitionResult::TransitionMismatch)?,
                    successor: None,
                    revision: metadata_op,
                });
            }
            (WireStoreDuty::ObjectsSettled { successor }, _) => {
                let _: Option<StoreRelease> = self.store.releases.insert(
                    node,
                    StoreRelease {
                        incarnation,
                        successor,
                    },
                );
            }
            (WireStoreDuty::NamespaceSwept { replica }, _)
                if self.inherits_objects(node, replica) =>
            {
                self.end_namespace_duty(replica);
            }
            (WireStoreDuty::NamespaceSwept { replica }, _)
                if self
                    .store
                    .releases
                    .get(&replica)
                    .is_some_and(|release| release.successor.is_none()) => {}
            (WireStoreDuty::FencedOwnerReleased { successor }, _) => {
                self.release_fenced_owner(node, incarnation, successor, metadata_op)?;
            }
            (WireStoreDuty::TransferClaim | WireStoreDuty::ClaimReleased, None) => {
                return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
            }
            _ => return Err(ReportClusterTransitionResult::TransitionMismatch),
        }
        Ok(())
    }

    fn release_fenced_owner(
        &mut self,
        node: u8,
        incarnation: StorageIncarnation,
        successor: Option<u8>,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let refused = ReportClusterTransitionResult::TransitionMismatch;
        let next = successor.filter(|&next| next != node).ok_or(refused)?;
        if self.leaving_nodes() & node_mask(&[node]) == 0
            || !self.is_metadata_voter(next)
            || self.leaving_nodes() & node_mask(&[next]) != 0
        {
            return Err(refused);
        }
        let next_disk = self.node_disk(next).ok_or(refused)?;
        match self.store.claim {
            Some(claim) if claim.successor == Some(node) => return Err(refused),
            Some(claim) if claim.node != node => {}
            Some(claim) if claim.successor != Some(next) || claim.incarnation != incarnation => {
                return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
            }
            _ => {
                self.store.claim = Some(StoreClaim {
                    node: next,
                    incarnation: next_disk,
                    successor: None,
                    revision: metadata_op,
                });
            }
        }
        let _previous = self.store.releases.insert(
            node,
            StoreRelease {
                incarnation,
                successor,
            },
        );
        Ok(())
    }

    #[must_use]
    fn fences_store_writes(&self, node: u8, static_roster: u32, streams: &StreamsInner) -> bool {
        self.removed_metadata_voter(node).is_some()
            || (self.leaving_nodes() & node_mask(&[node]) != 0
                && !self.stores_copies(node, static_roster, streams))
    }

    /// The store duty report `reporter` owes now: its claim once its check
    /// `verified` the root, the claim's release once a successor is named, the
    /// transfer to itself of a leaving owner's claim as the caught-up metadata
    /// `primary`, or, leaving with no copy, its settled objects.
    #[must_use]
    pub fn store_duty_report(
        &self,
        reporter: u8,
        static_roster: u32,
        streams: &StreamsInner,
        verified: bool,
        primary: bool,
        frontier: &AppliedFrontier,
    ) -> Option<WireStoreDuty> {
        let fenced = self.fences_store_writes(reporter, static_roster, streams);
        let idle = frontier.fence_store_mutations(fenced);
        let leaving = |node| self.leaving_nodes() & node_mask(&[node]) != 0;
        match self.store.claim {
            None if verified && self.store_claimer(static_roster) == Some(reporter) => {
                Some(WireStoreDuty::Claimed)
            }
            Some(claim) if claim.node == reporter => claim
                .successor
                .filter(|_| verified)
                .map(|_| WireStoreDuty::ClaimReleased),
            Some(claim)
                if claim.successor.is_none()
                    && verified
                    && primary
                    && leaving(claim.node)
                    && !leaving(reporter) =>
            {
                Some(WireStoreDuty::TransferClaim)
            }
            _ if fenced
                && idle
                && leaving(reporter)
                && self.store_duty(reporter, static_roster, streams)
                    == Some(StoreDuty::Objects) =>
            {
                let heirs = self.metadata_voters(static_roster)
                    & !self.leaving_nodes()
                    & !node_mask(&[reporter]);
                Some(WireStoreDuty::ObjectsSettled {
                    successor: u8::try_from(heirs.trailing_zeros())
                        .ok()
                        .filter(|_| heirs != 0),
                })
            }
            _ => None,
        }
    }

    /// When a leaving node holds a store duty (`Claim` or `Objects`), stores no
    /// partition copy, and is proven sustained unreachable, the caught-up
    /// verified metadata primary may release that fenced owner's duty and take
    /// over as the authoritative successor.
    #[must_use]
    pub fn fenced_store_owner_report(
        &self,
        reporter: u8,
        static_roster: u32,
        streams: &StreamsInner,
        verified: bool,
        primary: bool,
        sustained_unreachable: u32,
    ) -> Option<(u8, WireStoreDuty)> {
        if !verified || !primary || self.leaving_nodes() & node_mask(&[reporter]) != 0 {
            return None;
        }
        let fenced_leaving = self.leaving_nodes() & sustained_unreachable & !node_mask(&[reporter]);
        for node in 0..iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS {
            if fenced_leaving & node_mask(&[node]) == 0 {
                continue;
            }
            if self.stores_copies(node, static_roster, streams) {
                continue;
            }
            match self.store_duty(node, static_roster, streams) {
                Some(StoreDuty::Claim) => {
                    if let Some(claim) = self.store.claim {
                        if claim.node == node && claim.successor == Some(reporter) {
                            return Some((
                                node,
                                WireStoreDuty::FencedOwnerReleased {
                                    successor: Some(reporter),
                                },
                            ));
                        }
                    } else if self.store_claimer(static_roster) == Some(node) {
                        return Some((
                            node,
                            WireStoreDuty::FencedOwnerReleased {
                                successor: Some(reporter),
                            },
                        ));
                    }
                }
                Some(StoreDuty::Objects) => {
                    return Some((
                        node,
                        WireStoreDuty::FencedOwnerReleased {
                            successor: Some(reporter),
                        },
                    ));
                }
                None => {}
            }
        }
        None
    }

    /// The nodes whose fresh objects `node` sweeps: its own, and each retired
    /// node whose settled objects passed to it, directly or through another
    /// retired node.
    #[must_use]
    pub fn swept_replicas(&self, node: u8, static_roster: u32) -> Vec<u8> {
        let voters = self.metadata_voters(static_roster);
        let retired = |slot: u8| {
            self.store.releases.get(&slot).filter(|release| {
                voters & node_mask(&[slot]) == 0
                    && self
                        .node_disk(slot)
                        .is_none_or(|disk| disk == release.incarnation)
            })
        };
        let mut swept = vec![node];
        for slot in self.store.releases.keys().copied() {
            let mut heir = retired(slot).and_then(|release| release.successor);
            // Bounded, so a cycle of releases names no heir.
            for _ in 0..self.store.releases.len() {
                match heir {
                    Some(next) if next == node => {
                        swept.push(slot);
                        break;
                    }
                    Some(next) => heir = retired(next).and_then(|release| release.successor),
                    None => break,
                }
            }
        }
        swept
    }

    /// Whether `node` took over the objects `replica` left, directly or
    /// through other nodes that settled theirs.
    fn inherits_objects(&self, node: u8, replica: u8) -> bool {
        let releases = &self.store.releases;
        let mut heir = releases.get(&replica).and_then(|release| release.successor);
        // Bounded, so a cycle of releases names no heir.
        for _ in 0..releases.len() {
            match heir {
                Some(next) if next == node => return true,
                Some(next) => heir = releases.get(&next).and_then(|release| release.successor),
                None => return false,
            }
        }
        false
    }

    /// No object of `replica` is left, so its heir is done with them and the
    /// nodes that handed theirs to `replica` hand them to that heir.
    fn end_namespace_duty(&mut self, replica: u8) {
        let Some(replica_release) = self.store.releases.get_mut(&replica) else {
            return;
        };
        let heir = replica_release.successor.take();
        for release in self.store.releases.values_mut() {
            if release.successor == Some(replica) {
                release.successor = heir;
            }
        }
    }

    /// The node whose check may claim the store root: the committed owner
    /// unless a transfer is pending, the lowest static node before any record.
    #[must_use]
    pub fn store_claimer(&self, static_roster: u32) -> Option<u8> {
        self.store.claim.map_or_else(
            || u8::try_from(static_roster.trailing_zeros()).ok(),
            |claim| claim.successor.is_none().then_some(claim.node),
        )
    }

    /// Disk incarnation recorded for a node slot.
    #[must_use]
    pub fn node_disk(&self, node: u8) -> Option<StorageIncarnation> {
        self.storage_incarnation(node, u32::MAX)
    }
}

impl StreamsInner {
    /// Whether a topic keeps data in the store: it tiers, or it is a geo topic
    /// in the `geo` or the `geo_tiered` mode, which keeps its long-term
    /// segments there whichever mode it writes in now.
    #[must_use]
    pub fn keeps_store_data(&self) -> bool {
        self.items
            .iter()
            .flat_map(|(_, stream)| stream.topics.iter())
            .any(|(_, topic)| {
                topic.resolved.tiered_storage || topic.resolved.runtime.keeps_long_term_log()
            })
    }

    /// The placing partitions that `node` stores no copy of in a cluster of
    /// `static_nodes` static nodes, by namespace and incarnation. Their groups
    /// may still place batches in objects `node` wrote.
    #[must_use]
    pub fn placing_partitions_without(
        &self,
        node: u8,
        static_nodes: u8,
    ) -> Vec<(IggyNamespace, u64)> {
        let mut lacking = Vec::new();
        for (_, stream) in &self.items {
            for (topic_id, topic) in &stream.topics {
                if !topic.resolved.runtime.places_batches {
                    continue;
                }
                for partition in &topic.partitions {
                    if partition.replica_set(static_nodes).member(node).is_none() {
                        lacking.push((
                            IggyNamespace::new(stream.id, topic_id, partition.id),
                            partition.created_revision,
                        ));
                    }
                }
            }
        }
        lacking
    }
}

impl From<StoreDuty> for ManageClusterResult {
    fn from(duty: StoreDuty) -> Self {
        match duty {
            StoreDuty::Claim => Self::StoreClaimHeld,
            StoreDuty::Objects => Self::StoreObjectsHeld,
        }
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]
mod tests {
    use super::{AppliedFrontier, StoreClaim, StoreDuty, StoreRelease};
    use crate::stm::cluster::tests::{
        STATIC_ROSTER as MOVABLE_ROSTER, movable, partition, partition_mut, report,
    };
    use crate::stm::cluster::{ClusterState, node_mask};
    use crate::stm::placement_operation::{PlacementKind, PlacementPhase, PlacementRecord};
    use crate::stm::result::ReportClusterTransitionResult;
    use crate::stm::stream::StreamsInner;
    use consensus::ReplicaSet;
    use iggy_binary_protocol::requests::cluster::{ReportClusterTransitionRequest, WireStoreDuty};
    use iggy_common::StorageIncarnation;
    use server_common::sharding::IggyNamespace;
    use std::collections::{BTreeMap, BTreeSet};

    const STATIC_ROSTER: u32 = 0b0111;

    #[test]
    fn given_store_records_when_asking_a_node_for_its_duty_should_name_what_keeps_its_vote() {
        type Case<'a> = (
            &'a StreamsInner,
            Option<StoreClaim>,
            Option<StoreRelease>,
            [Option<StoreDuty>; 4],
        );
        let disk = |value: u128| StorageIncarnation::from(value);
        let mut cluster = ClusterState::default();
        for node in 0..3 {
            cluster
                .static_bindings
                .insert(node, disk(0x10 + u128::from(node)));
        }
        let plain = StreamsInner::new();
        let mut tiered = movable();
        tiered
            .items
            .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
            .unwrap()
            .topics[0]
            .resolved
            .tiered_storage = true;
        let claim = |successor| StoreClaim {
            node: 0,
            incarnation: disk(0x10),
            successor,
            revision: 1,
        };
        let release = |incarnation| StoreRelease {
            incarnation: disk(incarnation),
            successor: Some(2),
        };
        let (claimed, objects) = (Some(StoreDuty::Claim), Some(StoreDuty::Objects));
        let cases: [Case; 5] = [
            (&plain, None, None, [None; 4]),
            (&tiered, None, None, [claimed, objects, objects, objects]),
            (&plain, Some(claim(None)), None, [claimed, None, None, None]),
            (
                &plain,
                Some(claim(Some(1))),
                Some(release(0x11)),
                [claimed, claimed, None, None],
            ),
            (
                &tiered,
                Some(claim(None)),
                Some(release(0x11)),
                [claimed, None, objects, objects],
            ),
        ];
        for (streams, claim, release, expected) in cases {
            cluster.store.claim = claim;
            cluster.store.releases.clear();
            if let Some(release) = release {
                cluster.store.releases.insert(1, release);
            }
            let duties = [0, 1, 2, 3].map(|node| cluster.store_duty(node, STATIC_ROSTER, streams));
            assert_eq!(
                duties, expected,
                "claim {claim:?}, release of node 1 {release:?}"
            );
        }
    }

    #[test]
    fn given_a_claim_transfer_when_reported_should_fence_the_old_owner_and_refuse_its_stale_claim()
    {
        let mut inner = movable();
        inner
            .items
            .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
            .unwrap()
            .topics[0]
            .resolved
            .tiered_storage = true;
        let mut op = 100;
        let mut step = |inner: &mut StreamsInner, node, duty| {
            op += 1;
            report(
                inner,
                ReportClusterTransitionRequest::StoreDuty { node, duty },
                op,
            )
            .code
        };
        let mismatch = u32::from(ReportClusterTransitionResult::TransitionMismatch);
        assert_eq!(inner.cluster.store_claimer(MOVABLE_ROSTER), Some(0));
        assert_eq!(step(&mut inner, 0, WireStoreDuty::Claimed), 0);
        assert_eq!(step(&mut inner, 1, WireStoreDuty::TransferClaim), 0);
        assert_eq!(inner.cluster.store_claimer(MOVABLE_ROSTER), None);
        let duty =
            |inner: &StreamsInner, node| inner.cluster.store_duty(node, MOVABLE_ROSTER, inner);
        assert_eq!(duty(&inner, 1), Some(StoreDuty::Claim));
        assert_eq!(step(&mut inner, 1, WireStoreDuty::ClaimReleased), mismatch);
        assert_eq!(step(&mut inner, 0, WireStoreDuty::ClaimReleased), 0);
        assert_eq!(inner.cluster.store_claimer(MOVABLE_ROSTER), Some(1));
        assert_eq!(
            inner.cluster.store.claim.map(|claim| claim.revision),
            Some(104)
        );
        assert_eq!(step(&mut inner, 0, WireStoreDuty::Claimed), mismatch);
        assert_eq!(duty(&inner, 0), Some(StoreDuty::Objects));
        let delayed_return = inner.cluster.store_duty_report(
            0,
            MOVABLE_ROSTER,
            &inner,
            true,
            true,
            &AppliedFrontier::default(),
        );
        assert_eq!(delayed_return, None, "node 0 back as a verified primary");
        let settled = WireStoreDuty::ObjectsSettled { successor: Some(1) };
        assert_eq!(step(&mut inner, 0, settled), 0);
        assert_eq!(duty(&inner, 0), None);
        assert_eq!(duty(&inner, 1), Some(StoreDuty::Claim));
    }

    #[test]
    fn given_committed_store_duties_when_a_node_checks_should_owe_the_next_report() {
        // (claim, leaving node, store data, node, verified, caught-up primary, report)
        type Case = (
            Option<StoreClaim>,
            Option<u8>,
            bool,
            u8,
            bool,
            bool,
            Option<WireStoreDuty>,
        );
        use WireStoreDuty::{ClaimReleased, Claimed, ObjectsSettled, TransferClaim};
        let claim = |node, successor| StoreClaim {
            node,
            incarnation: StorageIncarnation::from(0x10 + u128::from(node)),
            successor,
            revision: 1,
        };
        let settled = Some(ObjectsSettled { successor: Some(0) });
        let cases: [Case; 14] = [
            (None, None, true, 0, true, false, Some(Claimed)),
            (None, None, false, 0, true, false, Some(Claimed)),
            (None, None, true, 0, false, true, None),
            (None, None, true, 1, true, true, None),
            (Some(claim(0, None)), None, true, 1, true, true, None),
            (
                Some(claim(0, None)),
                Some(0),
                true,
                1,
                true,
                true,
                Some(TransferClaim),
            ),
            (Some(claim(0, None)), Some(0), true, 1, true, false, None),
            (Some(claim(0, None)), Some(0), true, 1, false, true, None),
            (Some(claim(0, None)), Some(0), true, 0, true, true, None),
            (
                Some(claim(0, Some(1))),
                Some(0),
                true,
                0,
                true,
                false,
                Some(ClaimReleased),
            ),
            (
                Some(claim(1, None)),
                Some(3),
                true,
                3,
                false,
                false,
                settled,
            ),
            (
                Some(claim(0, Some(1))),
                Some(0),
                true,
                0,
                false,
                false,
                None,
            ),
            (Some(claim(1, None)), Some(3), false, 3, true, false, None),
            (Some(claim(1, None)), Some(2), true, 2, true, false, None),
        ];
        for (claim, leaving, store_data, node, verified, primary, expected) in cases {
            let inner = with_store_duty(claim, leaving, store_data);
            assert_eq!(
                inner.cluster.store_duty_report(
                    node,
                    MOVABLE_ROSTER,
                    &inner,
                    verified,
                    primary,
                    &AppliedFrontier::default()
                ),
                expected,
                "claim {claim:?}, leaving {leaving:?}, node {node}"
            );
        }
    }

    #[test]
    fn given_a_fenced_absent_store_owner_when_verified_successor_reports_should_transfer_claim_and_sweep()
     {
        let mut inner = with_store_duty(
            Some(StoreClaim {
                node: 0,
                incarnation: StorageIncarnation::from(0x10),
                successor: Some(1),
                revision: 1,
            }),
            Some(0),
            true,
        );
        // Move partition copies off node 0 so node 0 holds no copies.
        let target = crate::stm::cluster::StoredConfiguration {
            epoch: 1,
            members: vec![1, 2, 3],
            incarnations: [0x11_u128, 0x12, 0x13]
                .into_iter()
                .map(StorageIncarnation::from)
                .collect(),
        };
        for partition_id in 0..2 {
            let incarnation = partition(&inner, partition_id).created_revision;
            inner.reconfigure_partition(
                IggyNamespace::new(0, 0, partition_id),
                incarnation,
                &target,
                1,
                None,
            );
        }

        assert_eq!(
            inner
                .cluster
                .fenced_store_owner_report(1, MOVABLE_ROSTER, &inner, true, true, 0),
            None
        );

        let report = inner.cluster.fenced_store_owner_report(
            1,
            MOVABLE_ROSTER,
            &inner,
            true,
            true,
            node_mask(&[0]),
        );
        assert_eq!(
            report,
            Some((0, WireStoreDuty::FencedOwnerReleased { successor: Some(1) }))
        );

        // Applying transfers claim to successor 1 and hands node 0's objects to successor 1.
        inner
            .cluster
            .record_store_duty(
                0,
                WireStoreDuty::FencedOwnerReleased { successor: Some(1) },
                40,
            )
            .expect("fenced owner release commits");
        assert_eq!(inner.cluster.store_duty(0, MOVABLE_ROSTER, &inner), None);
        assert_eq!(
            inner.cluster.store.claim.map(|c| (c.node, c.successor)),
            Some((1, None))
        );
        // Once node 0 leaves the metadata voters, successor 1 sweeps node 0's objects.
        inner.cluster.metadata_configuration = Some(target);
        assert_eq!(inner.cluster.swept_replicas(1, MOVABLE_ROSTER), vec![1, 0]);
    }

    fn with_store_duty(
        claim: Option<StoreClaim>,
        leaving: Option<u8>,
        store_data: bool,
    ) -> StreamsInner {
        let mut inner = movable();
        inner
            .items
            .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
            .unwrap()
            .topics[0]
            .resolved
            .tiered_storage = store_data;
        inner.cluster.store.claim = claim;
        if let Some(node) = leaving {
            inner.cluster.placements.insert(
                1,
                PlacementRecord {
                    operation_id: 1,
                    request_id: 1,
                    static_roster: MOVABLE_ROSTER,
                    kind: PlacementKind::Evacuate {
                        node,
                        incarnation: StorageIncarnation::from(0x10 + u128::from(node)),
                    },
                    phase: PlacementPhase::AwaitingMetadataMembership {
                        include: 0,
                        exclude: node_mask(&[node]),
                    },
                    revision: 1,
                    inflight: BTreeSet::default(),
                    moves_started: 0,
                    moves_completed: 0,
                    moves_abandoned: 0,
                    created_at_us: 0,
                },
            );
        }
        inner
    }

    #[test]
    fn given_a_moved_placing_partition_when_listing_what_a_node_lacks_should_name_it() {
        let mut inner = movable();
        partition_mut(&mut inner, 0).members =
            Some(ReplicaSet::new(&[0, 1, 3]).expect("replica set"));
        let lacks = |inner: &StreamsInner, node| inner.placing_partitions_without(node, 3);
        assert_eq!(lacks(&inner, 2), [], "the topic places no batches");

        inner
            .items
            .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
            .unwrap()
            .topics[0]
            .resolved
            .runtime
            .places_batches = true;
        let held = |partition_id: usize| {
            (
                IggyNamespace::new(0, 0, partition_id),
                partition(&inner, partition_id).created_revision,
            )
        };
        let (first, second) = (held(0), held(1));
        assert_eq!(lacks(&inner, 0), []);
        assert_eq!(lacks(&inner, 2), [first]);
        assert_eq!(lacks(&inner, 3), [second]);
    }

    #[test]
    fn given_settled_objects_of_retired_nodes_when_asking_who_sweeps_should_follow_each_heir() {
        type Case = (&'static [u8], Vec<(u8, StoreRelease)>, u8, Vec<u8>);
        let release = |disk: u128, successor| StoreRelease {
            incarnation: StorageIncarnation::from(disk),
            successor: Some(successor),
        };
        // (metadata voters, releases, sweeping node, swept replicas)
        let cases: [Case; 5] = [
            (&[0, 1, 2], vec![(3, release(0x13, 1))], 1, vec![1, 3]),
            (&[0, 1, 2], vec![(3, release(0x13, 1))], 0, vec![0]),
            (
                &[0, 1],
                vec![(2, release(0x12, 3)), (3, release(0x13, 1))],
                1,
                vec![1, 2, 3],
            ),
            (&[0, 1, 2, 3], vec![(3, release(0x13, 1))], 1, vec![1]),
            (&[0, 1, 2], vec![(3, release(0x99, 1))], 1, vec![1]),
        ];
        for (voters, releases, node, expected) in cases {
            let mut inner = movable();
            inner
                .cluster
                .metadata_configuration
                .as_mut()
                .expect("a metadata configuration")
                .members = voters.to_vec();
            inner.cluster.store.releases = releases.into_iter().collect();
            assert_eq!(
                inner.cluster.swept_replicas(node, MOVABLE_ROSTER),
                expected,
                "voters {voters:?}, node {node}"
            );
        }
    }

    #[test]
    fn given_an_heir_that_swept_a_retired_namespace_empty_when_reported_should_end_its_duty_and_pass_on_the_chain()
     {
        let release = |disk: u128, successor| StoreRelease {
            incarnation: StorageIncarnation::from(disk),
            successor,
        };
        let mut inner = movable();
        inner
            .cluster
            .metadata_configuration
            .as_mut()
            .expect("a metadata configuration")
            .members = vec![0, 1];
        inner.cluster.store.releases =
            BTreeMap::from([(2, release(0x12, Some(1))), (3, release(0x13, Some(2)))]);
        let mut op = 100;
        let mut swept = |inner: &mut StreamsInner, node, replica| {
            op += 1;
            report(
                inner,
                ReportClusterTransitionRequest::StoreDuty {
                    node,
                    duty: WireStoreDuty::NamespaceSwept { replica },
                },
                op,
            )
            .code
        };
        let mismatch = u32::from(ReportClusterTransitionResult::TransitionMismatch);
        assert_eq!(swept(&mut inner, 0, 2), mismatch, "not an heir of node 2");
        assert_eq!(swept(&mut inner, 1, 0), mismatch, "node 0 released nothing");

        assert_eq!(swept(&mut inner, 1, 2), 0);
        let passed_on = BTreeMap::from([(2, release(0x12, None)), (3, release(0x13, Some(1)))]);
        assert_eq!(inner.cluster.store.releases, passed_on);
        assert_eq!(inner.cluster.swept_replicas(1, MOVABLE_ROSTER), [1, 3]);
        assert_eq!(swept(&mut inner, 1, 2), 0, "a retried report");
        assert_eq!(inner.cluster.store.releases, passed_on);

        assert_eq!(swept(&mut inner, 1, 3), 0);
        assert_eq!(
            inner.cluster.store.releases,
            BTreeMap::from([(2, release(0x12, None)), (3, release(0x13, None))])
        );
        assert_eq!(inner.cluster.swept_replicas(1, MOVABLE_ROSTER), [1]);
    }
}
