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
use iggy_binary_protocol::primitives::cluster::CLUSTER_NODE_SLOTS;
use iggy_binary_protocol::requests::cluster::{
    ReportClusterTransitionRequest, WireClusterAction, WireStoreDuty,
};
use iggy_common::{IggyError, StorageIncarnation};
use serde::{Deserialize, Serialize};
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;
use std::fmt;

/// Why the metadata primary or replicated apply refuses to release the store
/// duty of an absent owner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FencedOwnerRefusal {
    /// The release names another successor than the reporting metadata primary
    /// or names the owner itself.
    NotTheSuccessor,
    /// The reporting node is not the caught-up metadata primary with a verified
    /// store.
    SuccessorUnverified,
    /// The owner answered a recent probe.
    OwnerReachable,
    /// No active evacuation or replacement retires the owner.
    OwnerNotLeaving,
    /// The owner runs another disk than the one its placement, claim or report
    /// names.
    OwnerDiskChanged,
    /// The owner still stores a copy or belongs to an active move.
    OwnerHoldsCopies,
    /// The owner holds no store duty, so its release already committed.
    NoDuty,
    /// No committed transfer names this successor for the claim.
    ClaimNotTransferred,
    /// The successor is not a metadata voter that stays.
    SuccessorLeaving,
    /// The successor handed its own objects over, and they reached the owner.
    SuccessorReleased,
}

impl fmt::Display for FencedOwnerRefusal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let reason = match self {
            Self::NotTheSuccessor => {
                "the release names another successor than this metadata primary"
            }
            Self::SuccessorUnverified => {
                "this node is not the caught-up metadata primary with a verified store"
            }
            Self::OwnerReachable => "the owner answered a recent probe",
            Self::OwnerNotLeaving => "no active evacuation or replacement retires the owner",
            Self::OwnerDiskChanged => {
                "the owner runs another disk than the one its placement and claim retire"
            }
            Self::OwnerHoldsCopies => {
                "the owner still stores a copy or belongs to a move that may run"
            }
            Self::NoDuty => "the owner holds no store duty, so its release already committed",
            Self::ClaimNotTransferred => {
                "no committed transfer names this primary the successor of the claim"
            }
            Self::SuccessorLeaving => "the successor is not a metadata voter that stays",
            Self::SuccessorReleased => "the successor handed its own objects over to the owner",
        };
        f.write_str(reason)
    }
}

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
    /// The store duty `node` still holds. Until a claim commits, the lowest
    /// static node owes it, also while [`Self::store_claimer`] names another
    /// voter. Replicated apply reads this rule, so it stays as older logs
    /// applied it. While no topic keeps data in the store, only the holder of
    /// a verified claim owes one.
    #[must_use]
    pub fn store_duty(
        &self,
        node: u8,
        static_roster: u32,
        streams: &StreamsInner,
    ) -> Option<StoreDuty> {
        let keeps_data = streams.keeps_store_data();
        match self.store.claim {
            None => {
                if !keeps_data {
                    return None;
                }
                if static_roster.trailing_zeros() == u32::from(node) {
                    return Some(StoreDuty::Claim);
                }
            }
            Some(claim) => {
                if claim.node == node || claim.successor == Some(node) {
                    return Some(StoreDuty::Claim);
                }
                if !keeps_data {
                    return None;
                }
            }
        }
        let settled = self.store.releases.get(&node).is_some_and(|release| {
            Some(release.incarnation) == self.storage_incarnation(node, static_roster)
        });
        (!settled).then_some(StoreDuty::Objects)
    }

    /// What keeps `node` a metadata voter: its store duty, or the settled
    /// objects of another node that only it sweeps.
    #[must_use]
    pub fn retained_store_duty(
        &self,
        node: u8,
        static_roster: u32,
        streams: &StreamsInner,
    ) -> Option<StoreDuty> {
        self.store_duty(node, static_roster, streams).or_else(|| {
            self.sweeps_for_another(node, static_roster)
                .then_some(StoreDuty::Objects)
        })
    }

    /// Whether `node` is the heir of settled objects that it has not passed on.
    pub(crate) fn sweeps_for_another(&self, node: u8, static_roster: u32) -> bool {
        let releases = &self.store.releases;
        let passed_on = releases.get(&node).is_some_and(|release| {
            Some(release.incarnation) == self.storage_incarnation(node, static_roster)
        });
        !passed_on
            && releases
                .values()
                .any(|release| release.successor == Some(node))
    }

    /// The voter that the open metadata transition removes while `report`
    /// gives it a store duty, or while it still holds one at the cut.
    #[must_use]
    pub fn departing_duty_holder(
        &self,
        report: &ReportClusterTransitionRequest,
        static_roster: u32,
        streams: &StreamsInner,
    ) -> Option<u8> {
        if matches!(report, ReportClusterTransitionRequest::MetadataCut { .. }) {
            let departing = self.departing_voters();
            return (0..CLUSTER_NODE_SLOTS)
                .filter(|node| departing & node_mask(&[*node]) != 0)
                .find(|node| {
                    self.retained_store_duty(*node, static_roster, streams)
                        .is_some()
                });
        }
        new_duty_holder(report).filter(|node| self.departing_voters() & node_mask(&[*node]) != 0)
    }

    /// Whether `report` settles the objects of its node on a successor whose
    /// own objects already reached that node. Nobody would sweep either's.
    #[must_use]
    pub fn closes_release_cycle(&self, report: &ReportClusterTransitionRequest) -> bool {
        let ReportClusterTransitionRequest::StoreDuty {
            node,
            duty:
                WireStoreDuty::ObjectsSettled {
                    successor: Some(successor),
                },
        } = *report
        else {
            return false;
        };
        successor == node || self.inherits_objects(node, successor)
    }

    /// The release of a voter that stays, by node and the disk it names. An
    /// evacuation that was cancelled after the voter settled leaves it behind,
    /// although the voter writes to the store again.
    pub(crate) fn stale_store_release(&self) -> Option<(u8, StorageIncarnation)> {
        self.store
            .releases
            .iter()
            .find(|(node, _)| self.stays_metadata_voter(**node))
            .map(|(node, release)| (*node, release.incarnation))
    }

    /// Drop the release of `node`, which has to settle its objects again
    /// before it leaves.
    pub(super) fn drop_stale_store_release(
        &mut self,
        node: u8,
        disk: StorageIncarnation,
    ) -> Result<(), ReportClusterTransitionResult> {
        let Some(release) = self.store.releases.get(&node) else {
            return Ok(());
        };
        if release.incarnation != disk {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        if !self.stays_metadata_voter(node) {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        let _: Option<StoreRelease> = self.store.releases.remove(&node);
        Ok(())
    }

    /// Refuse to retire `node` until its stale release is dropped. The release
    /// would pass for a settlement of the objects written after it.
    pub(super) fn admit_store_writer(&self, node: u8) -> Result<(), IggyError> {
        if self.store.releases.contains_key(&node) && self.stays_metadata_voter(node) {
            return Err(IggyError::TransientNotAccepted);
        }
        Ok(())
    }

    fn stays_metadata_voter(&self, node: u8) -> bool {
        self.is_metadata_voter(node) && self.outgoing_nodes() & node_mask(&[node]) == 0
    }

    /// Deterministic fence for releasing the store duty of an absent `owner`
    /// running `owner_disk` to `successor`. Shared by the shard gate, report
    /// selection and replicated apply, so an unreported claim belongs to the
    /// lowest static node here, as in [`Self::store_duty`].
    ///
    /// # Errors
    /// Returns [`FencedOwnerRefusal`] naming the first violated precondition.
    pub fn fenced_owner_duty(
        &self,
        streams: &StreamsInner,
        owner: u8,
        owner_disk: StorageIncarnation,
        successor: Option<u8>,
    ) -> Result<StoreDuty, FencedOwnerRefusal> {
        let Some(next) = successor.filter(|&next| next != owner) else {
            return Err(FencedOwnerRefusal::NotTheSuccessor);
        };
        let leaving = self.leaving_nodes();
        if !self.is_metadata_voter(next) || leaving & node_mask(&[next]) != 0 {
            return Err(FencedOwnerRefusal::SuccessorLeaving);
        }
        let mut has_retirement = false;
        let mut static_roster = None;
        for record in self.active_placements() {
            if let Some((node, disk)) = record.kind.leaving_disk()
                && node == owner
            {
                has_retirement = true;
                if Some(disk) == self.node_disk(owner) && disk == owner_disk {
                    static_roster = Some(record.static_roster);
                    break;
                }
            }
        }
        if !has_retirement {
            return Err(FencedOwnerRefusal::OwnerNotLeaving);
        }
        let Some(static_roster) = static_roster else {
            return Err(FencedOwnerRefusal::OwnerDiskChanged);
        };
        if self.stores_copies(owner, static_roster, streams) {
            return Err(FencedOwnerRefusal::OwnerHoldsCopies);
        }
        match self.store_duty(owner, static_roster, streams) {
            None => Err(FencedOwnerRefusal::NoDuty),
            Some(StoreDuty::Objects) => Ok(StoreDuty::Objects),
            Some(StoreDuty::Claim) => match self.store.claim {
                Some(claim) if claim.node == owner && claim.successor == Some(next) => {
                    if claim.incarnation != owner_disk {
                        return Err(FencedOwnerRefusal::OwnerDiskChanged);
                    }
                    Ok(StoreDuty::Claim)
                }
                None if static_roster.trailing_zeros() == u32::from(owner) => Ok(StoreDuty::Claim),
                Some(_) | None => Err(FencedOwnerRefusal::ClaimNotTransferred),
            },
        }
    }

    /// Select the replicated release after verifying the retiring disk. A node
    /// that only inherited objects owes a settlement. Older fenced releases
    /// refused that case and must keep refusing it on replay. They also applied
    /// with a successor that closes a cycle, so only this selection refuses it.
    ///
    /// # Errors
    /// Returns the fence that still blocks the handoff.
    pub fn fenced_owner_release(
        &self,
        streams: &StreamsInner,
        owner: u8,
        disk: StorageIncarnation,
        successor: Option<u8>,
    ) -> Result<WireStoreDuty, FencedOwnerRefusal> {
        if successor.is_some_and(|next| self.inherits_objects(owner, next)) {
            return Err(FencedOwnerRefusal::SuccessorReleased);
        }
        match self.fenced_owner_duty(streams, owner, disk, successor) {
            Ok(_) => Ok(WireStoreDuty::FencedOwnerReleased {
                successor,
                incarnation: disk.into(),
            }),
            Err(FencedOwnerRefusal::NoDuty) if self.sweeps_for_another(owner, u32::MAX) => {
                Ok(WireStoreDuty::ObjectsSettled { successor })
            }
            Err(reason) => Err(reason),
        }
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
    /// `primary`, or, leaving with no copy, its settled objects. A voter that
    /// an open metadata transition removes takes over nothing, and neither does
    /// one whose own objects `reporter` took over: its stale release goes first.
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
        let outgoing = |node| self.outgoing_nodes() & node_mask(&[node]) != 0;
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
                    && outgoing(claim.node)
                    && !outgoing(reporter) =>
            {
                Some(WireStoreDuty::TransferClaim)
            }
            _ if fenced
                && idle
                && leaving(reporter)
                && self.retained_store_duty(reporter, static_roster, streams)
                    == Some(StoreDuty::Objects) =>
            {
                let staying = self.metadata_voters(static_roster)
                    & !self.outgoing_nodes()
                    & !node_mask(&[reporter]);
                let heir = (0..CLUSTER_NODE_SLOTS)
                    .filter(|node| staying & node_mask(&[*node]) != 0)
                    .find(|node| !self.inherits_objects(reporter, *node));
                (heir.is_some() || staying == 0)
                    .then_some(WireStoreDuty::ObjectsSettled { successor: heir })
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
        streams: &StreamsInner,
        verified: bool,
        primary: bool,
        sustained_unreachable: u32,
    ) -> Option<(u8, WireStoreDuty)> {
        if !verified || !primary || self.outgoing_nodes() & node_mask(&[reporter]) != 0 {
            return None;
        }
        let fenced_leaving = self.leaving_nodes() & sustained_unreachable & !node_mask(&[reporter]);
        if let Some(claim) = self.store.claim
            && fenced_leaving & node_mask(&[claim.node]) != 0
            && claim.successor.is_some_and(|next| next != reporter)
            && self.is_metadata_voter(reporter)
        {
            return Some((reporter, WireStoreDuty::ReplaceClaimSuccessor));
        }
        for node in 0..CLUSTER_NODE_SLOTS {
            if fenced_leaving & node_mask(&[node]) == 0 {
                continue;
            }
            let Some(disk) = self.node_disk(node) else {
                continue;
            };
            if self
                .fenced_owner_release(streams, node, disk, Some(reporter))
                .is_ok()
            {
                return Some((
                    node,
                    WireStoreDuty::FencedOwnerReleased {
                        successor: Some(reporter),
                        incarnation: u128::from(disk),
                    },
                ));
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
    /// unless a transfer is pending, before any record the lowest voter that no
    /// open metadata transition removes. No apply reads it, so it may differ
    /// from the holder that [`Self::store_duty`] assumes until a claim commits.
    #[must_use]
    pub fn store_claimer(&self, static_roster: u32) -> Option<u8> {
        self.store.claim.map_or_else(
            || {
                let staying = self.metadata_voters(static_roster) & !self.departing_voters();
                u8::try_from(staying.trailing_zeros()).ok()
            },
            |claim| claim.successor.is_none().then_some(claim.node),
        )
    }

    /// Whether node `own`, as the metadata primary, admits `action` while
    /// the geo topics of a lost cluster wait for their recovery, which only
    /// the store claimer runs. A primary that is not the claimer admits a
    /// maintenance window of its own, which hands its lead on toward the
    /// claimer. It also admits the removal of the claimer while the claimer
    /// owes no claim, before the first restore, so that the next voter can
    /// claim and recover in place of a lost one. Once the claimer owes the
    /// claim, its removal waits for a claim that only the recovery makes.
    #[must_use]
    pub fn admits_during_origin_recovery(
        &self,
        action: &WireClusterAction,
        own: u8,
        static_roster: u32,
        streams: &StreamsInner,
    ) -> bool {
        let Some(claimer) = self
            .store_claimer(static_roster)
            .filter(|claimer| *claimer != own)
        else {
            return false;
        };
        match *action {
            WireClusterAction::EvacuateNode { node }
            | WireClusterAction::ReplaceNode { node, .. }
            | WireClusterAction::RemoveMetadataVoter { node, .. } => {
                node == claimer && self.store.claim.is_none() && !streams.keeps_store_data()
            }
            WireClusterAction::MaintainNode { node } => node == own,
            WireClusterAction::AdmitNode(_)
            | WireClusterAction::CancelAdmission { .. }
            | WireClusterAction::CancelOperation { .. }
            | WireClusterAction::MovePartition(_)
            | WireClusterAction::RedistributeNodes { .. }
            | WireClusterAction::PromoteMetadataVoters(_)
            | WireClusterAction::ActivateRelease { .. }
            | WireClusterAction::BeginMigration { .. }
            | WireClusterAction::BeginUntrimmedMigration { .. }
            | WireClusterAction::SealMigration { .. }
            | WireClusterAction::DecideMigration { .. }
            | WireClusterAction::DecideSignedMigration { .. }
            | WireClusterAction::BeginImport { .. }
            | WireClusterAction::PrepareImport { .. }
            | WireClusterAction::OpenImport { .. }
            | WireClusterAction::ImportCatalog(_) => false,
        }
    }

    /// Disk incarnation recorded for a node slot.
    #[must_use]
    pub fn node_disk(&self, node: u8) -> Option<StorageIncarnation> {
        self.storage_incarnation(node, u32::MAX)
    }
}

/// The node that `report` gives a store duty.
pub(crate) const fn new_duty_holder(report: &ReportClusterTransitionRequest) -> Option<u8> {
    let ReportClusterTransitionRequest::StoreDuty { node, duty } = report else {
        return None;
    };
    match duty {
        WireStoreDuty::Claimed
        | WireStoreDuty::TransferClaim
        | WireStoreDuty::ReplaceClaimSuccessor => Some(*node),
        WireStoreDuty::ObjectsSettled { successor }
        | WireStoreDuty::FencedOwnerReleased { successor, .. } => *successor,
        WireStoreDuty::ClaimReleased | WireStoreDuty::NamespaceSwept { .. } => None,
    }
}

impl StreamsInner {
    /// Record that store duty `duty` of `node` changed, at `metadata_op`.
    pub(crate) fn record_store_duty(
        &mut self,
        node: u8,
        duty: WireStoreDuty,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let incarnation = self
            .cluster
            .node_disk(node)
            .ok_or(ReportClusterTransitionResult::TransitionMismatch)?;
        let claim = self.cluster.store.claim;
        match (duty, claim) {
            (WireStoreDuty::Claimed, None) => {
                self.cluster.store.claim = Some(StoreClaim {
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
                self.cluster.store.claim = Some(StoreClaim {
                    successor: Some(node),
                    revision: metadata_op,
                    ..claim
                });
            }
            (WireStoreDuty::ReplaceClaimSuccessor, Some(claim))
                if claim.node != node
                    && claim.successor.is_some()
                    && self.cluster.leaving_nodes() & node_mask(&[claim.node]) != 0
                    && self.cluster.leaving_nodes() & node_mask(&[node]) == 0
                    && self.cluster.is_metadata_voter(node) =>
            {
                self.cluster.store.claim = Some(StoreClaim {
                    successor: Some(node),
                    revision: metadata_op,
                    ..claim
                });
            }
            (WireStoreDuty::ClaimReleased, Some(claim)) if claim.node == node => {
                let successor = claim
                    .successor
                    .ok_or(ReportClusterTransitionResult::TransitionOutOfOrder)?;
                self.cluster.store.claim = Some(StoreClaim {
                    node: successor,
                    incarnation: self
                        .cluster
                        .node_disk(successor)
                        .ok_or(ReportClusterTransitionResult::TransitionMismatch)?,
                    successor: None,
                    revision: metadata_op,
                });
            }
            (WireStoreDuty::ObjectsSettled { successor }, _) => {
                let _: Option<StoreRelease> = self.cluster.store.releases.insert(
                    node,
                    StoreRelease {
                        incarnation,
                        successor,
                    },
                );
            }
            (WireStoreDuty::NamespaceSwept { replica }, _)
                if self.cluster.inherits_objects(node, replica) =>
            {
                self.cluster.end_namespace_duty(replica);
            }
            (WireStoreDuty::NamespaceSwept { replica }, _)
                if self
                    .cluster
                    .store
                    .releases
                    .get(&replica)
                    .is_some_and(|release| release.successor.is_none()) => {}
            (
                WireStoreDuty::FencedOwnerReleased {
                    successor,
                    incarnation: reported_disk,
                },
                _,
            ) => {
                self.release_fenced_owner(
                    node,
                    StorageIncarnation::from(reported_disk),
                    successor,
                    metadata_op,
                )?;
            }
            (
                WireStoreDuty::TransferClaim
                | WireStoreDuty::ReplaceClaimSuccessor
                | WireStoreDuty::ClaimReleased,
                None,
            ) => {
                return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
            }
            _ => return Err(ReportClusterTransitionResult::TransitionMismatch),
        }
        Ok(())
    }

    fn release_fenced_owner(
        &mut self,
        node: u8,
        owner_disk: StorageIncarnation,
        successor: Option<u8>,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let duty = self
            .cluster
            .fenced_owner_duty(self, node, owner_disk, successor)
            .map_err(|refusal| match refusal {
                FencedOwnerRefusal::ClaimNotTransferred => {
                    ReportClusterTransitionResult::TransitionOutOfOrder
                }
                FencedOwnerRefusal::NotTheSuccessor
                | FencedOwnerRefusal::SuccessorUnverified
                | FencedOwnerRefusal::OwnerReachable
                | FencedOwnerRefusal::OwnerNotLeaving
                | FencedOwnerRefusal::OwnerDiskChanged
                | FencedOwnerRefusal::OwnerHoldsCopies
                | FencedOwnerRefusal::NoDuty
                | FencedOwnerRefusal::SuccessorLeaving
                | FencedOwnerRefusal::SuccessorReleased => {
                    ReportClusterTransitionResult::TransitionMismatch
                }
            })?;
        let next = successor.ok_or(ReportClusterTransitionResult::TransitionMismatch)?;
        let next_disk = self
            .cluster
            .node_disk(next)
            .ok_or(ReportClusterTransitionResult::TransitionMismatch)?;
        if duty == StoreDuty::Claim {
            self.cluster.store.claim = Some(StoreClaim {
                node: next,
                incarnation: next_disk,
                successor: None,
                revision: metadata_op,
            });
        }
        let _previous = self.cluster.store.releases.insert(
            node,
            StoreRelease {
                incarnation: owner_disk,
                successor: Some(next),
            },
        );
        Ok(())
    }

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

    /// The partitions with a long-term log (`geo` or `geo_tiered`) that `node`
    /// does not host in a cluster of `static_nodes` static nodes, by namespace
    /// and incarnation. Objects `node` wrote before a move or mode switch may
    /// still hold batches or proofs for them.
    #[must_use]
    pub fn placing_partitions_without(
        &self,
        node: u8,
        static_nodes: u8,
    ) -> Vec<(IggyNamespace, u64)> {
        let mut lacking = Vec::new();
        for (_, stream) in &self.items {
            for (topic_id, topic) in &stream.topics {
                if !topic.resolved.runtime.keeps_long_term_log() {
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
pub(crate) mod tests {
    use super::{AppliedFrontier, FencedOwnerRefusal, StoreClaim, StoreDuty, StoreRelease};
    use crate::placement_plan::{PlacementContext, PlacementPlan, PlacementWalk, plan_slice};
    use crate::stm::cluster::tests::{
        STATIC_ROSTER as MOVABLE_ROSTER, movable, partition, partition_mut, remove_voter, reply,
        report, resolved_request,
    };
    use crate::stm::cluster::{ClusterState, StoredConfiguration, node_mask};
    use crate::stm::placement_operation::{PlacementKind, PlacementPhase, PlacementRecord};
    use crate::stm::result::ReportClusterTransitionResult;
    use crate::stm::stream::StreamsInner;
    use consensus::ReplicaSet;
    use iggy_binary_protocol::requests::cluster::{
        ReportClusterTransitionRequest, WireClusterAction, WireStoreDuty,
    };
    use iggy_common::{IggyError, StorageIncarnation};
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
                .fenced_store_owner_report(1, &inner, true, true, 0),
            None
        );

        let report =
            inner
                .cluster
                .fenced_store_owner_report(1, &inner, true, true, node_mask(&[0]));
        assert_eq!(
            report,
            Some((
                0,
                WireStoreDuty::FencedOwnerReleased {
                    successor: Some(1),
                    incarnation: 0x10,
                }
            ))
        );

        // Applying transfers claim to successor 1 and hands node 0's objects to successor 1.
        inner
            .record_store_duty(
                0,
                WireStoreDuty::FencedOwnerReleased {
                    successor: Some(1),
                    incarnation: 0x10,
                },
                40,
            )
            .expect("fenced owner release commits");
        assert_eq!(inner.cluster.store_duty(0, MOVABLE_ROSTER, &inner), None);
        assert_eq!(
            inner.cluster.store.claim.map(|c| (c.node, c.successor)),
            Some((1, None))
        );
        // A second apply for the already-released owner is refused with NoDuty -> TransitionMismatch.
        assert_eq!(
            inner.record_store_duty(
                0,
                WireStoreDuty::FencedOwnerReleased {
                    successor: Some(1),
                    incarnation: 0x10,
                },
                41,
            ),
            Err(ReportClusterTransitionResult::TransitionMismatch)
        );
        // Once node 0 leaves the metadata voters, successor 1 sweeps node 0's objects.
        inner.cluster.metadata_configuration = Some(target);
        assert_eq!(inner.cluster.swept_replicas(1, MOVABLE_ROSTER), vec![1, 0]);
    }

    #[test]
    fn given_unfenced_or_stale_store_owner_when_applying_release_should_refuse_and_preserve_claim()
    {
        let move_all_off = |inner: &mut StreamsInner, members: Vec<u8>, disks: [u128; 3]| {
            let target = crate::stm::cluster::StoredConfiguration {
                epoch: 1,
                members,
                incarnations: disks.into_iter().map(StorageIncarnation::from).collect(),
            };
            for partition_id in 0..2 {
                let incarnation = partition(inner, partition_id).created_revision;
                inner.reconfigure_partition(
                    IggyNamespace::new(0, 0, partition_id),
                    incarnation,
                    &target,
                    1,
                    None,
                );
            }
        };
        let release_duty = |incarnation| WireStoreDuty::FencedOwnerReleased {
            successor: Some(1),
            incarnation,
        };
        let claim = |successor| {
            Some(StoreClaim {
                node: 0,
                incarnation: StorageIncarnation::from(0x10),
                successor,
                revision: 1,
            })
        };

        // Case 1: owner still holds partition copies -> TransitionMismatch.
        let mut holds_copies = with_store_duty(claim(Some(1)), Some(0), true);
        assert_eq!(
            holds_copies.record_store_duty(0, release_duty(0x10), 40),
            Err(ReportClusterTransitionResult::TransitionMismatch)
        );

        // Case 2: wrong owner disk incarnation on the wire -> TransitionMismatch.
        let mut wrong_disk = holds_copies.clone();
        move_all_off(&mut wrong_disk, vec![1, 2, 3], [0x11, 0x12, 0x13]);
        assert_eq!(
            wrong_disk.record_store_duty(0, release_duty(0x99), 40),
            Err(ReportClusterTransitionResult::TransitionMismatch)
        );

        // Case 3: claim not yet transferred to successor -> TransitionOutOfOrder.
        let mut untransferred = with_store_duty(claim(None), Some(0), true);
        move_all_off(&mut untransferred, vec![1, 2, 3], [0x11, 0x12, 0x13]);
        assert_eq!(
            untransferred.record_store_duty(0, release_duty(0x10), 40),
            Err(ReportClusterTransitionResult::TransitionOutOfOrder)
        );

        // Case 4: objects-only duty with absent claim must not synthesize a claim for successor.
        let mut objects_only = with_store_duty(None, Some(2), true);
        move_all_off(&mut objects_only, vec![0, 1, 3], [0x10, 0x11, 0x13]);
        objects_only
            .record_store_duty(2, release_duty(0x12), 40)
            .expect("objects-only release commits");
        assert_eq!(
            objects_only.cluster.store.claim, None,
            "an objects-only release must not transfer an absent claim"
        );
        assert_eq!(
            objects_only
                .cluster
                .store_duty(2, MOVABLE_ROSTER, &objects_only),
            None
        );
    }

    #[test]
    fn given_an_open_voter_removal_when_the_claim_needs_an_owner_should_name_a_voter_that_stays() {
        let frontier = AppliedFrontier::default();
        let duty_of = |inner: &StreamsInner, node| {
            inner
                .cluster
                .store_duty_report(node, MOVABLE_ROSTER, inner, true, true, &frontier)
        };
        let mut unclaimed = with_store_duty(None, None, false);
        store_on(&mut unclaimed, &[1, 2, 3]);
        assert_eq!(duty_of(&unclaimed, 0), Some(WireStoreDuty::Claimed));
        reply(&remove_voter(&mut unclaimed, 20, 0, 1));
        assert_eq!(duty_of(&unclaimed, 0), None, "node 0 is about to leave");
        assert_eq!(duty_of(&unclaimed, 1), Some(WireStoreDuty::Claimed));

        let claimed = |node| StoreClaim {
            node,
            incarnation: StorageIncarnation::from(0x10 + u128::from(node)),
            successor: None,
            revision: 1,
        };
        let mut evacuating = with_store_duty(Some(claimed(0)), Some(0), false);
        reply(&remove_voter(&mut evacuating, 20, 3, 1));
        assert_eq!(duty_of(&evacuating, 3), None, "node 3 is about to leave");
        assert_eq!(duty_of(&evacuating, 1), Some(WireStoreDuty::TransferClaim));

        // A claim that reached the departing voter anyway passes on.
        evacuating.cluster.store.claim = Some(claimed(3));
        assert_eq!(duty_of(&evacuating, 1), Some(WireStoreDuty::TransferClaim));
    }

    #[test]
    fn given_an_open_voter_removal_when_settling_objects_should_name_an_heir_that_stays() {
        let claim = StoreClaim {
            node: 3,
            incarnation: StorageIncarnation::from(0x13),
            successor: None,
            revision: 1,
        };
        let mut inner = with_store_duty(Some(claim), Some(0), false);
        store_on(&mut inner, &[2, 3]);
        reply(&remove_voter(&mut inner, 20, 1, 2));
        keep_store_data(&mut inner, true);
        assert_eq!(
            inner.cluster.store_duty_report(
                0,
                MOVABLE_ROSTER,
                &inner,
                false,
                false,
                &AppliedFrontier::default()
            ),
            Some(WireStoreDuty::ObjectsSettled { successor: Some(2) })
        );
    }

    #[test]
    fn given_a_cancelled_evacuation_when_its_heir_leaves_should_not_hand_the_objects_back() {
        let release = |disk: u128, successor| StoreRelease {
            incarnation: StorageIncarnation::from(disk),
            successor: Some(successor),
        };
        let claim = StoreClaim {
            node: 3,
            incarnation: StorageIncarnation::from(0x13),
            successor: None,
            revision: 1,
        };
        let mut inner = with_store_duty(Some(claim), Some(1), false);
        store_on(&mut inner, &[2, 3]);
        keep_store_data(&mut inner, true);
        inner.cluster.store.releases.insert(0, release(0x10, 1));
        let settled = |inner: &StreamsInner| {
            inner.cluster.store_duty_report(
                1,
                MOVABLE_ROSTER,
                inner,
                false,
                false,
                &AppliedFrontier::default(),
            )
        };
        let handed_to = |successor| ReportClusterTransitionRequest::StoreDuty {
            node: 1,
            duty: WireStoreDuty::ObjectsSettled { successor },
        };
        assert_eq!(
            settled(&inner),
            Some(WireStoreDuty::ObjectsSettled { successor: Some(2) })
        );
        assert!(inner.cluster.closes_release_cycle(&handed_to(Some(0))));
        assert!(!inner.cluster.closes_release_cycle(&handed_to(Some(2))));
        assert_eq!(
            inner
                .cluster
                .fenced_owner_release(&inner, 1, StorageIncarnation::from(0x11), Some(0)),
            Err(FencedOwnerRefusal::SuccessorReleased)
        );

        let mut pair = inner.clone();
        let voters = pair.cluster.metadata_configuration.as_mut();
        let voters = voters.expect("metadata configuration");
        voters.members = vec![0, 1];
        voters.incarnations.truncate(2);
        assert_eq!(settled(&pair), None, "the only other voter closes a cycle");
        let dropped = ReportClusterTransitionRequest::StoreReleaseDropped {
            node: 0,
            incarnation: 0x10,
        };
        assert_eq!(pair.cluster_cleanup(), Some(dropped));
        assert_eq!(report(&mut pair, dropped, 20).code, 0);
        assert_eq!(
            pair.cluster.store_duty(0, MOVABLE_ROSTER, &pair),
            Some(StoreDuty::Objects),
            "the voter writes again, so it settles again"
        );
        assert_eq!(
            settled(&pair),
            Some(WireStoreDuty::ObjectsSettled { successor: Some(0) })
        );
        assert_eq!(report(&mut pair, dropped, 21).code, 0, "a repeated step");
        assert_eq!(pair.cluster_cleanup(), None);
    }

    #[test]
    fn given_a_release_of_a_retired_or_leaving_node_when_dropping_it_should_refuse() {
        let mut inner = with_store_duty(None, Some(1), false);
        inherit_objects(&mut inner);
        inner.cluster.store.releases.insert(
            1,
            StoreRelease {
                incarnation: StorageIncarnation::from(0x11),
                successor: Some(2),
            },
        );
        let releases = inner.cluster.store.releases.clone();
        assert_eq!(inner.cluster_cleanup(), None);
        for (node, incarnation) in [(0, 0x10), (1, 0x11), (1, 0x99)] {
            let step = ReportClusterTransitionRequest::StoreReleaseDropped { node, incarnation };
            assert_ne!(report(&mut inner, step, 20).code, 0, "node {node}");
        }
        assert_eq!(inner.cluster.store.releases, releases);
    }

    #[test]
    fn given_a_stale_release_when_retiring_its_voter_again_should_wait_for_the_cleanup() {
        for action in [
            WireClusterAction::EvacuateNode { node: 1 },
            WireClusterAction::RemoveMetadataVoter {
                node: 1,
                primary_node: 2,
            },
        ] {
            let mut inner = with_store_duty(None, None, false);
            inner.cluster.store.releases.insert(
                1,
                StoreRelease {
                    incarnation: StorageIncarnation::from(0x11),
                    successor: None,
                },
            );
            let admitted = |inner: &StreamsInner| {
                let request = resolved_request(20, inner.cluster.revision, action.clone());
                inner.cluster.admit_placement(&request, inner)
            };
            assert_eq!(
                admitted(&inner),
                Err(IggyError::TransientNotAccepted),
                "{action:?}"
            );
            let cleanup = inner.cluster_cleanup().expect("the stale release");
            assert_eq!(report(&mut inner, cleanup, 21).code, 0);
            assert_eq!(admitted(&inner), Ok(()), "{action:?}");
        }
    }

    #[test]
    fn given_an_heir_of_settled_objects_when_removing_its_vote_should_first_pass_them_on() {
        let mut inner = with_store_duty(None, None, false);
        inherit_objects(&mut inner);
        let removal = |inner: &StreamsInner| {
            resolved_request(
                20,
                inner.cluster.revision,
                WireClusterAction::RemoveMetadataVoter {
                    node: 1,
                    primary_node: 2,
                },
            )
        };
        let admitted = |inner: &StreamsInner| inner.cluster.admit_placement(&removal(inner), inner);
        assert!(matches!(
            admitted(&inner),
            Err(IggyError::ClusterStoreObjectsHeld)
        ));

        let evacuated = with_store_duty(None, Some(1), false);
        inner.cluster.placements = evacuated.cluster.placements;
        let context = PlacementContext {
            available: 0b1111,
            reachable: 0b1111,
            unreachable: 0,
            sustained_unreachable: 0,
            racks: Vec::new(),
            primaries: [0; 32],
            metadata_primary: Some(2),
            revisions: (inner.revision, inner.cluster.revision),
            report_cutoff: None,
        };
        let plan = |inner: &StreamsInner| {
            let record = inner.cluster.placement(1).expect("evacuation");
            plan_slice(inner, record, &context, &mut PlacementWalk::default(), 8)
        };
        assert!(
            matches!(plan(&inner), PlacementPlan::Blocked(_)),
            "the heir keeps its vote until it passed the objects on"
        );
        let settled = inner.cluster.store_duty_report(
            1,
            MOVABLE_ROSTER,
            &inner,
            false,
            false,
            &AppliedFrontier::default(),
        );
        assert_eq!(
            settled,
            Some(WireStoreDuty::ObjectsSettled { successor: Some(2) })
        );

        inner.cluster.store.releases.insert(
            1,
            StoreRelease {
                incarnation: StorageIncarnation::from(0x11),
                successor: Some(2),
            },
        );
        assert!(admitted(&inner).is_ok());
        assert!(matches!(plan(&inner), PlacementPlan::Step(_)));
    }

    #[test]
    fn given_a_dead_heir_when_no_store_topics_remain_should_pass_inherited_objects_on() {
        let mut inner = dead_heir();
        let unreachable = node_mask(&[1]);
        assert_eq!(inner.cluster.store_duty(1, MOVABLE_ROSTER, &inner), None);
        assert!(inner.cluster.sweeps_for_another(1, MOVABLE_ROSTER));
        assert_eq!(
            inner
                .cluster
                .fenced_store_owner_report(2, &inner, true, true, 0),
            None
        );
        assert_eq!(
            inner
                .cluster
                .fenced_store_owner_report(2, &inner, false, true, unreachable),
            None
        );
        let legacy = WireStoreDuty::FencedOwnerReleased {
            successor: Some(2),
            incarnation: 0x11,
        };
        assert_eq!(
            inner.record_store_duty(1, legacy, 40),
            Err(ReportClusterTransitionResult::TransitionMismatch)
        );
        let (owner, duty) = inner
            .cluster
            .fenced_store_owner_report(2, &inner, true, true, unreachable)
            .expect("the verified primary can take the dead heir's inherited objects");
        assert_eq!(owner, 1);
        assert_eq!(duty, legacy);
        let release = inner
            .cluster
            .fenced_owner_release(&inner, owner, StorageIncarnation::from(0x11), Some(2))
            .unwrap();
        assert_eq!(
            release,
            WireStoreDuty::ObjectsSettled { successor: Some(2) }
        );
        inner.record_store_duty(owner, release, 41).unwrap();
        assert_eq!(inner.cluster.store.releases[&1].successor, Some(2));
        assert_eq!(
            inner.cluster.retained_store_duty(1, MOVABLE_ROSTER, &inner),
            None
        );
        assert_eq!(inner.cluster.store.claim.unwrap().node, 2);
    }

    /// Node 1 leaves while it sweeps the objects of node 0, and node 2 owns
    /// the store claim.
    pub fn dead_heir() -> StreamsInner {
        let claim = StoreClaim {
            node: 2,
            incarnation: StorageIncarnation::from(0x12),
            successor: None,
            revision: 1,
        };
        let mut inner = with_store_duty(Some(claim), Some(1), false);
        inherit_objects(&mut inner);
        inner
    }

    /// Node 0 left the voters and settled its objects on node 1.
    pub fn inherit_objects(inner: &mut StreamsInner) {
        store_on(inner, &[2, 3]);
        inner.cluster.store.releases.insert(
            0,
            StoreRelease {
                incarnation: StorageIncarnation::from(0x10),
                successor: Some(1),
            },
        );
        let voters = inner.cluster.metadata_configuration.as_mut();
        let voters = voters.expect("metadata configuration");
        voters.members.remove(0);
        voters.incarnations.remove(0);
    }

    #[test]
    fn given_a_pending_origin_recovery_when_a_primary_admits_changes_should_let_through_only_what_frees_the_claimer()
     {
        let unclaimed = movable();
        let mut removing_zero = movable();
        store_on(&mut removing_zero, &[1, 2, 3]);
        reply(&remove_voter(&mut removing_zero, 20, 0, 1));
        let mut restored = movable();
        keep_store_data(&mut restored, true);
        let admits = |inner: &StreamsInner, action: &WireClusterAction, own: u8| {
            inner
                .cluster
                .admits_during_origin_recovery(action, own, MOVABLE_ROSTER, inner)
        };
        let evacuate = |node| WireClusterAction::EvacuateNode { node };
        let maintain = |node| WireClusterAction::MaintainNode { node };
        let remove = |node| WireClusterAction::RemoveMetadataVoter {
            node,
            primary_node: 2,
        };
        let replace = |node| WireClusterAction::ReplaceNode { node, spare: 3 };

        assert_eq!(unclaimed.cluster.store_claimer(MOVABLE_ROSTER), Some(0));
        for action in [evacuate(0), remove(0), replace(0)] {
            assert!(admits(&unclaimed, &action, 1), "{action:?}");
            assert!(!admits(&unclaimed, &action, 0), "the claimer: {action:?}");
            assert!(
                !admits(&restored, &action, 1),
                "the claimer owes the claim: {action:?}"
            );
        }
        assert!(admits(&unclaimed, &maintain(1), 1));
        assert!(admits(&restored, &maintain(1), 1));
        for (action, own) in [
            (maintain(0), 0),
            (maintain(2), 1),
            (evacuate(2), 1),
            (remove(2), 1),
            (WireClusterAction::RedistributeNodes { nodes: vec![2] }, 1),
        ] {
            assert!(!admits(&unclaimed, &action, own), "{action:?} on {own}");
        }
        assert_eq!(removing_zero.cluster.store_claimer(MOVABLE_ROSTER), Some(1));
        assert!(admits(&removing_zero, &evacuate(1), 0));
        assert!(admits(&removing_zero, &maintain(0), 0));
        assert!(!admits(&removing_zero, &evacuate(0), 2));

        let mut removing_zero_restored = removing_zero.clone();
        keep_store_data(&mut removing_zero_restored, true);
        for action in [evacuate(1), remove(1), replace(1)] {
            assert!(
                !admits(&removing_zero_restored, &action, 0),
                "successor claimer already restored topics: {action:?}"
            );
        }
    }

    fn keep_store_data(inner: &mut StreamsInner, tiered: bool) {
        inner
            .items
            .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
            .unwrap()
            .topics[0]
            .resolved
            .tiered_storage = tiered;
    }

    /// Store both partitions of [`movable`] on `nodes`.
    fn store_on(inner: &mut StreamsInner, nodes: &[u8]) {
        let target = StoredConfiguration {
            epoch: 1,
            members: nodes.to_vec(),
            incarnations: nodes
                .iter()
                .map(|node| StorageIncarnation::from(0x10 + u128::from(*node)))
                .collect(),
        };
        for partition_id in 0..2 {
            let incarnation = partition(inner, partition_id).created_revision;
            let namespace = IggyNamespace::new(0, 0, partition_id);
            inner.reconfigure_partition(namespace, incarnation, &target, 1, None);
        }
    }

    fn with_store_duty(
        claim: Option<StoreClaim>,
        leaving: Option<u8>,
        store_data: bool,
    ) -> StreamsInner {
        let mut inner = movable();
        keep_store_data(&mut inner, store_data);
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
        let runtime = &mut inner
            .items
            .make_mut(0, crate::stm::stamped_slab::WITHOUT_OP)
            .unwrap()
            .topics[0]
            .resolved
            .runtime;
        runtime.places_batches = false;
        runtime.long_term_log = true;
        assert_eq!(lacks(&inner, 2), [first]);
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

    #[test]
    fn given_a_primary_change_while_leaving_claim_owner_is_unreachable_should_replace_successor_and_release_claim()
     {
        let mut inner = StreamsInner {
            cluster: movable().cluster,
            ..StreamsInner::default()
        };
        // Node 2 claims the store root and is being evacuated; primary 0 named itself successor.
        inner.cluster.store.claim = Some(StoreClaim {
            node: 2,
            incarnation: StorageIncarnation::from(0x12),
            successor: Some(0),
            revision: 10,
        });
        inner.cluster.placements.insert(
            20,
            PlacementRecord {
                operation_id: 20,
                request_id: 20,
                kind: PlacementKind::Evacuate {
                    node: 2,
                    incarnation: StorageIncarnation::from(0x12),
                },
                static_roster: MOVABLE_ROSTER,
                phase: PlacementPhase::AwaitingMetadataMembership {
                    include: 0,
                    exclude: node_mask(&[2]),
                },
                revision: 20,
                created_at_us: 0,
                inflight: BTreeSet::new(),
                moves_started: 0,
                moves_completed: 0,
                moves_abandoned: 0,
            },
        );

        // Primary moves to node 1 while node 2 is sustained unreachable.
        let unreachable = node_mask(&[2]);
        assert_eq!(
            inner
                .cluster
                .fenced_store_owner_report(1, &inner, true, true, unreachable),
            Some((1, WireStoreDuty::ReplaceClaimSuccessor)),
            "new primary must replace the old successor before releasing the fenced owner"
        );
        assert_eq!(
            report(
                &mut inner,
                ReportClusterTransitionRequest::StoreDuty {
                    node: 1,
                    duty: WireStoreDuty::ReplaceClaimSuccessor,
                },
                21,
            )
            .code,
            0
        );
        assert_eq!(inner.cluster.store.claim.expect("claim").successor, Some(1));
        assert_eq!(
            inner
                .cluster
                .fenced_store_owner_report(1, &inner, true, true, unreachable),
            Some((
                2,
                WireStoreDuty::FencedOwnerReleased {
                    successor: Some(1),
                    incarnation: 0x12,
                }
            ))
        );
        assert_eq!(
            report(
                &mut inner,
                ReportClusterTransitionRequest::StoreDuty {
                    node: 2,
                    duty: WireStoreDuty::FencedOwnerReleased {
                        successor: Some(1),
                        incarnation: 0x12,
                    },
                },
                22,
            )
            .code,
            0
        );
        let claim = inner.cluster.store.claim.expect("transferred claim");
        assert_eq!((claim.node, claim.successor), (1, None));
        assert_eq!(inner.cluster.store_duty(2, MOVABLE_ROSTER, &inner), None);
    }
}
