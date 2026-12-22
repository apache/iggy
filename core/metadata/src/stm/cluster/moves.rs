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

use super::{ClusterState, MovePhase, MoveRecord, is_quorum, node_mask, target_view_after};
use crate::stm::result::ReportClusterTransitionResult;
use crate::stm::stream::StreamsInner;
use consensus::GroupConfiguration;
use iggy_binary_protocol::primitives::cluster::{CLUSTER_NODE_SLOTS, WireClusterTransitionKind};
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_common::StorageIncarnation;
use server_common::sharding::IggyNamespace;

impl StreamsInner {
    /// Settle a cancelling move once the source partition log committed an
    /// explicit abandonment before any cut.
    pub(super) fn report_move_abandoned(
        &mut self,
        operation_id: u64,
        namespace: u64,
        partition_incarnation: u64,
        source_epoch: u64,
        abandonment: (u64, u128),
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let movement = self
            .cluster
            .moves
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if movement.namespace != namespace
            || movement.partition_incarnation != partition_incarnation
            || movement.source.epoch != source_epoch
            || abandonment.0 == 0
            || abandonment.1 == 0
        {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        match movement.phase {
            MovePhase::Abandoned if movement.abandonment == Some(abandonment) => return Ok(()),
            MovePhase::Abandoned => return Err(ReportClusterTransitionResult::TransitionMismatch),
            MovePhase::Cancelling => {}
            MovePhase::Staging
            | MovePhase::CutCommitted { .. }
            | MovePhase::Confirmed { .. }
            | MovePhase::Completed => {
                return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
            }
        }
        let partition = (
            IggyNamespace::from_raw(movement.namespace),
            movement.partition_incarnation,
        );
        let clear_transition = movement.retained_donors.is_empty();
        if let Some(record) = self.cluster.moves.get_mut(&operation_id) {
            record.abandonment = Some(abandonment);
            record.phase = MovePhase::Abandoned;
            record.updated_op = metadata_op;
        }
        self.cluster.revision = metadata_op;
        if clear_transition {
            self.set_partition_transition(partition.0, partition.1, None);
        }
        Ok(())
    }

    /// The abandoned move whose retained donors nothing can take over any more,
    /// because its partition is gone.
    pub(super) fn abandoned_donor_holder(&self) -> Option<u64> {
        self.cluster
            .moves
            .values()
            .find(|movement| self.strands_donors(movement))
            .map(|movement| movement.operation_id)
    }

    fn strands_donors(&self, movement: &MoveRecord) -> bool {
        movement.phase == MovePhase::Abandoned
            && movement.holds_retained_donors()
            && self
                .committed_partition(IggyNamespace::from_raw(movement.namespace))
                .is_none_or(|partition| {
                    partition.created_revision != movement.partition_incarnation
                })
    }

    /// Let go of the donors that abandoned move `operation_id` retains for a
    /// partition that is gone.
    pub(super) fn release_abandoned_donors(
        &mut self,
        operation_id: u64,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let movement = self
            .cluster
            .moves
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if !self.strands_donors(movement) {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        if let Some(record) = self.cluster.moves.get_mut(&operation_id) {
            record.retained_donors.clear();
            // A donor that released or was waived is no member any more.
            let members = node_mask(&record.source.members) | node_mask(&record.target.members);
            record.released_nodes &= members;
            record.waived_nodes &= members;
            record.updated_op = metadata_op;
        }
        self.cluster.revision = metadata_op;
        Ok(())
    }

    /// Legacy pre-revision-20 waiver rule kept strictly for deterministic WAL
    /// replay of already committed `WirePlacementStep::WaiveLeavingNode` entries.
    pub(crate) fn waive_leaving_node_legacy(
        &mut self,
        operation_id: u64,
        node: u8,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let record = self
            .cluster
            .moves
            .get_mut(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if !record.waits_for(node) {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        let bit = node_mask(&[node]);
        if record.target.members.contains(&node) {
            record.acked_nodes |= bit;
        } else {
            record.released_nodes |= bit;
        }
        let completed = record.released_nodes == record.source_only_nodes();
        if completed {
            record.phase = MovePhase::Completed;
        }
        record.updated_op = metadata_op;
        let partition = (
            IggyNamespace::from_raw(record.namespace),
            record.partition_incarnation,
        );
        self.cluster.revision = metadata_op;
        if completed {
            self.set_partition_transition(partition.0, partition.1, None);
        }
        Ok(())
    }

    /// Record that leaving node `node`, which is sustained unreachable, is
    /// waived from the wait on confirmed move `operation_id`. Never fabricates
    /// durable target witnesses (`acked_nodes`) or disk release proofs
    /// (`released_nodes`).
    pub(crate) fn waive_leaving_node(
        &mut self,
        operation_id: u64,
        node: u8,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let record = self
            .cluster
            .moves
            .get_mut(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        if !record.waits_for(node) {
            return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
        }
        let bit = node_mask(&[node]);
        let clear_unseal = record.source_only_nodes() & bit != 0;
        record.waived_nodes |= bit;
        let completed = record.targets_settled() && record.sources_settled();
        if completed {
            record.phase = MovePhase::Completed;
        }
        record.updated_op = metadata_op;
        let partition = (
            IggyNamespace::from_raw(record.namespace),
            record.partition_incarnation,
        );
        if clear_unseal {
            self.cluster
                .migration
                .release_partition_copy(partition.0.inner(), partition.1, node);
        }
        self.cluster.revision = metadata_op;
        if completed {
            self.set_partition_transition(partition.0, partition.1, None);
        }
        Ok(())
    }

    /// Record that source-only node `node` dropped its copy of the moved
    /// partition. The last release completes the move. The same release again
    /// changes nothing.
    pub(super) fn release_source_node(
        &mut self,
        operation_id: u64,
        node: u8,
        incarnation: u128,
        kind: WireClusterTransitionKind,
        metadata_op: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let movement = self
            .cluster
            .moves
            .get(&operation_id)
            .ok_or(ReportClusterTransitionResult::OperationNotFound)?;
        let source_only = movement.source_only_nodes();
        let released = node_mask(&[node]);
        let expected = if kind == WireClusterTransitionKind::Released && movement.source.epoch == 0
        {
            self.cluster.static_binding(node)
        } else {
            movement.source_incarnation(node, &self.cluster)
        };
        if source_only & released == 0 || expected != Some(StorageIncarnation::from(incarnation)) {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        match movement.phase {
            MovePhase::Confirmed { .. } | MovePhase::Completed
                if movement.released_nodes & released != 0 =>
            {
                return Ok(());
            }
            // A dropped source copy is gone for good, so every non-waived
            // target node (and a real target write quorum) must store the
            // target configuration first.
            MovePhase::Confirmed { .. } if movement.targets_settled() => {}
            MovePhase::Staging
            | MovePhase::Cancelling
            | MovePhase::CutCommitted { .. }
            | MovePhase::Confirmed { .. }
            | MovePhase::Completed
            | MovePhase::Abandoned => {
                return Err(ReportClusterTransitionResult::TransitionOutOfOrder);
            }
        }
        let released_nodes = movement.released_nodes | released;
        let waived_nodes = movement.waived_nodes & !released_nodes;
        let completed = (released_nodes | waived_nodes) & source_only == source_only;
        let partition = (
            IggyNamespace::from_raw(movement.namespace),
            movement.partition_incarnation,
        );
        if let Some(record) = self.cluster.moves.get_mut(&operation_id) {
            record.released_nodes = released_nodes;
            record.waived_nodes = waived_nodes;
            if completed {
                record.phase = MovePhase::Completed;
            }
            record.updated_op = metadata_op;
        }
        self.cluster
            .migration
            .release_partition_copy(partition.0.inner(), partition.1, node);
        self.cluster.revision = metadata_op;
        if completed {
            self.set_partition_transition(partition.0, partition.1, None);
        }
        Ok(())
    }
}

impl MoveRecord {
    /// Whether the move still changes its partition.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        matches!(
            self.phase,
            MovePhase::Staging
                | MovePhase::Cancelling
                | MovePhase::CutCommitted { .. }
                | MovePhase::Confirmed { .. }
        )
    }

    /// Bit `n` for each node the source configuration (or a superseded move's
    /// retained donors) holds and the target does not.
    #[must_use]
    pub fn source_only_nodes(&self) -> u32 {
        let donors = self
            .retained_donors
            .keys()
            .copied()
            .fold(0u32, |mask, node| mask | node_mask(&[node]));
        (node_mask(&self.source.members) | donors) & !node_mask(&self.target.members)
    }

    /// Whether no voter of the source stays in the target.
    #[must_use]
    pub fn replaces_every_voter(&self) -> bool {
        self.leaving_voters() == self.source.members.len()
    }

    /// Whether the voters that leave can commit the cut while every voter
    /// that stays misses it.
    #[must_use]
    pub fn cut_can_miss_retained_voters(&self) -> bool {
        !self.replaces_every_voter()
            && u8::try_from(self.source.members.len())
                .is_ok_and(|count| self.leaving_voters() >= consensus::quorum_replication(count))
    }

    /// Older donors have no vote in this source.
    fn leaving_voters(&self) -> usize {
        (node_mask(&self.source.members) & !node_mask(&self.target.members)).count_ones() as usize
    }

    /// Whether this move still owns retained donor copies from an earlier
    /// superseded move until a later move supersedes it or targets settle.
    #[must_use]
    pub fn holds_retained_donors(&self) -> bool {
        !self.retained_donors.is_empty()
            && self.superseded_by.is_none()
            && (self.is_active() || self.phase == MovePhase::Abandoned)
    }

    /// Whether this move was abandoned while holding retained donors and still
    /// waits for a replacement move to supersede it.
    #[must_use]
    pub fn abandoned_replacement(&self, leaving: u8) -> bool {
        self.phase == MovePhase::Abandoned
            && !self.retained_donors.is_empty()
            && self.superseded_by.is_none()
            && self.source.members.contains(&leaving)
    }

    /// Bit `n` for each donor that still holds its old copy for this move.
    #[must_use]
    pub fn unreleased_donors(&self) -> u32 {
        if self.phase == MovePhase::Abandoned {
            return self
                .retained_donors
                .keys()
                .copied()
                .fold(0u32, |mask, node| mask | node_mask(&[node]));
        }
        self.source_only_nodes() & !(self.released_nodes | self.waived_nodes)
    }

    /// Whether `node` is a waived target of this confirmed move that still
    /// needs replacement before the move's unreleased source donors can drop.
    #[must_use]
    pub fn waived_target(&self, node: u8) -> bool {
        matches!(self.phase, MovePhase::Confirmed { .. })
            && !self.targets_settled()
            && self.target.members.contains(&node)
            && self.waived_nodes & node_mask(&[node]) != 0
    }

    /// Each target disk must witness its copy before the last source donor goes.
    #[must_use]
    pub fn targets_settled(&self) -> bool {
        let target_nodes = node_mask(&self.target.members);
        target_nodes != 0 && self.acked_nodes & target_nodes == target_nodes
    }

    /// Whether every source-only node either released its copy or was waived.
    #[must_use]
    pub fn sources_settled(&self) -> bool {
        let source_only = self.source_only_nodes();
        (self.released_nodes | self.waived_nodes) & source_only == source_only
    }

    /// Whether this confirmed move still waits for `node`: its target ack,
    /// or, once every other target node settled, its source release.
    #[must_use]
    pub fn waits_for(&self, node: u8) -> bool {
        if !matches!(self.phase, MovePhase::Confirmed { .. }) {
            return false;
        }
        let bit = node_mask(&[node]);
        if self.waived_nodes & bit != 0 {
            return false;
        }
        let target_nodes = node_mask(&self.target.members);
        if target_nodes & bit != 0 {
            return self.acked_nodes & bit == 0;
        }
        self.source_only_nodes() & !self.released_nodes & bit != 0 && self.targets_settled()
    }

    /// Bit `n` for each node the target adds.
    #[must_use]
    pub fn incoming_nodes(&self) -> u32 {
        node_mask(&self.target.members) & !node_mask(&self.source.members)
    }

    /// Report a release using the source's disk lookup rule.
    #[must_use]
    pub const fn release_report(
        &self,
        node: u8,
        incarnation: u128,
    ) -> ReportClusterTransitionRequest {
        if self.source.epoch == 0 {
            ReportClusterTransitionRequest::BoundSourceReleased {
                operation_id: self.operation_id,
                node,
                incarnation,
            }
        } else {
            ReportClusterTransitionRequest::Released {
                operation_id: self.operation_id,
                node,
                incarnation,
            }
        }
    }

    /// Epoch zero carries no disks. An admission can bind a slot outside the original roster or replace a static disk.
    pub(crate) fn source_incarnation(
        &self,
        node: u8,
        cluster: &ClusterState,
    ) -> Option<StorageIncarnation> {
        if let Some(incarnation) = self.retained_donors.get(&node).copied() {
            return Some(incarnation);
        }
        if self.source.epoch == 0 {
            return cluster.storage_incarnation(node, node_mask(&self.source.members));
        }
        let member = self
            .source
            .members
            .iter()
            .position(|member| *member == node)?;
        self.source.incarnations.get(member).copied()
    }

    pub(super) fn is_consistent(&self) -> bool {
        let (Ok(source), Ok(target)) = (
            GroupConfiguration::try_from(&self.source),
            GroupConfiguration::try_from(&self.target),
        ) else {
            return false;
        };
        let target_nodes = node_mask(&self.target.members);
        let source_only = self.source_only_nodes();
        let all_members = target_nodes | source_only;
        let configured = self.source.epoch.checked_add(1) == Some(self.target.epoch)
            && source.members().len() == target.members().len()
            && self.source.members != self.target.members
            && target.members().member(self.primary_node).is_some()
            && self.acked_nodes & !target_nodes == 0
            && self.released_nodes & !source_only == 0
            && self.abandonment.is_none_or(|(op, checksum)| {
                self.phase == MovePhase::Abandoned && op > 0 && checksum != 0
            })
            && self.waived_nodes & !all_members == 0
            && self.waived_nodes & self.acked_nodes == 0
            && self.waived_nodes & self.released_nodes == 0
            && self.retained_donors.iter().all(|(&node, incarnation)| {
                node < CLUSTER_NODE_SLOTS
                    && incarnation.is_bound()
                    && !self.source.members.contains(&node)
                    && !self.target.members.contains(&node)
            })
            && self.superseded_by.is_none_or(|by| {
                by > self.operation_id
                    && ((self.phase == MovePhase::Completed
                        && self.waived_nodes & target_nodes != 0)
                        || (self.phase == MovePhase::Abandoned && !self.retained_donors.is_empty()))
            })
            && self.store_checks.keys().all(|node| {
                self.target.members.contains(node) || self.source.members.contains(node)
            });
        configured
            && match self.phase {
                MovePhase::Staging | MovePhase::Cancelling => {
                    self.acked_nodes == 0 && self.released_nodes == 0 && self.waived_nodes == 0
                }
                MovePhase::CutCommitted {
                    cut_op,
                    cut_view,
                    target_view,
                    ..
                } => {
                    !is_quorum(self.acked_nodes, &self.target.members)
                        && self.released_nodes == 0
                        && self.waived_nodes == 0
                        && cut_op.checked_add(1).is_some()
                        && target_view_after(cut_view, &self.target.members, self.primary_node)
                            == Some(target_view)
                }
                MovePhase::Confirmed {
                    cut_op, confirm_op, ..
                } => {
                    cut_op.checked_add(1) == Some(confirm_op)
                        && is_quorum(self.acked_nodes, &self.target.members)
                        && source_only != 0
                        && !self.sources_settled()
                        && ((self.released_nodes == 0 && (self.waived_nodes & source_only) == 0)
                            || self.targets_settled())
                }
                MovePhase::Completed => {
                    is_quorum(self.acked_nodes, &self.target.members)
                        && (self.superseded_by.is_some()
                            || (self.sources_settled()
                                && (source_only == 0 || self.targets_settled())))
                }
                MovePhase::Abandoned => true,
            }
    }
}
