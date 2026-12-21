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

use metadata::stm::cluster::{MovePhase, MoveRecord, node_mask};

/// What a node that the committed assignment no longer names still owes a
/// partition move.
#[derive(Debug, PartialEq, Eq)]
pub enum SourceCopyDuty {
    /// The node owes the move nothing: the move is not confirmed, the node
    /// is no source-only node of it, or it reported its release already.
    None,
    /// A target node has not witnessed its copy yet, so this copy may be the
    /// one that still holds the history.
    Hold,
    /// Every target node holds the history, so the copy goes and its release
    /// is reported until metadata records it.
    Release(Box<MoveRecord>),
}

/// The duty of node `self_node` for its copy of the partition `record` moves.
#[must_use]
pub fn copy_duty(record: MoveRecord, self_node: u8) -> SourceCopyDuty {
    let node = node_mask(&[self_node]);
    if record.source_only_nodes() & node == 0 || record.released_nodes & node != 0 {
        return SourceCopyDuty::None;
    }
    match record.phase {
        MovePhase::Confirmed { .. } => {
            if record.targets_settled() {
                SourceCopyDuty::Release(Box::new(record))
            } else {
                SourceCopyDuty::Hold
            }
        }
        MovePhase::Staging
        | MovePhase::Cancelling
        | MovePhase::CutCommitted { .. }
        | MovePhase::Abandoned
            if record.holds_retained_donors()
                && record.retained_donors.contains_key(&self_node) =>
        {
            SourceCopyDuty::Hold
        }
        MovePhase::Staging
        | MovePhase::Cancelling
        | MovePhase::CutCommitted { .. }
        | MovePhase::Completed
        | MovePhase::Abandoned => SourceCopyDuty::None,
    }
}

/// Whether `node` holds a copy for `record` before the target configuration
/// is committed: it stages the source as a learner, then joins the target.
#[must_use]
pub fn incoming_copy(record: &MoveRecord, node: u8) -> bool {
    matches!(
        record.phase,
        MovePhase::Staging | MovePhase::Cancelling | MovePhase::CutCommitted { .. }
    ) && record.target.members.contains(&node)
}

/// Whether a move left this copy behind: a learner past its staging, or a
/// voter of the committed configuration at an epoch below it, with or
/// without the move that passed it.
///
/// Keep a source-epoch learner through the committed cut when every target
/// node is incoming. No target voter holds the history to rebuild it from
/// until the learners carry it across, and the sealed source still serves
/// them.
#[must_use]
pub fn left_behind_copy(
    record: Option<&MoveRecord>,
    learner: bool,
    epoch: u64,
    committed_voter_epoch: Option<u64>,
) -> bool {
    if learner {
        return record.is_none_or(|record| {
            record.phase != MovePhase::Staging
                && record.phase != MovePhase::Cancelling
                && !(matches!(record.phase, MovePhase::CutCommitted { .. })
                    && record.all_targets_incoming()
                    && epoch == record.source.epoch)
        });
    }
    committed_voter_epoch.is_some_and(|committed| epoch < committed)
}
