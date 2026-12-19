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

use super::{MovePhase, node_mask};
use crate::stm::result::ReportClusterTransitionResult;
use crate::stm::stream::StreamsInner;
use iggy_binary_protocol::primitives::cluster::WireClusterTransitionKind;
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
        if let Some(record) = self.cluster.moves.get_mut(&operation_id) {
            record.abandonment = Some(abandonment);
            record.phase = MovePhase::Abandoned;
            record.updated_op = metadata_op;
        }
        self.cluster.revision = metadata_op;
        self.set_partition_transition(partition.0, partition.1, None);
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
        self.cluster.revision = metadata_op;
        if completed {
            self.set_partition_transition(partition.0, partition.1, None);
        }
        Ok(())
    }
}
