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

use consensus::{Consensus, Pipeline, PipelineEntry, VsrConsensus};
use message_bus::MessageBus;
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

/// Whether node `self_node` still owes a copy for the move `record`: it is a
/// source-only node that has not released, and the phase keeps the copy on it.
/// Borrows the record so a reconciler pass can filter the active moves without
/// cloning each one.
#[must_use]
pub fn owes_source_copy(record: &MoveRecord, self_node: u8) -> bool {
    let node = node_mask(&[self_node]);
    if record.source_only_nodes() & node == 0 || record.released_nodes & node != 0 {
        return false;
    }
    match record.phase {
        MovePhase::Confirmed { .. } => true,
        MovePhase::Staging
        | MovePhase::Cancelling
        | MovePhase::CutCommitted { .. }
        | MovePhase::Abandoned => {
            record.holds_retained_donors() && record.retained_donors.contains_key(&self_node)
        }
        MovePhase::Completed => false,
    }
}

/// The duty of node `self_node` for its copy of the partition `record` moves.
#[must_use]
pub fn copy_duty(record: MoveRecord, self_node: u8) -> SourceCopyDuty {
    if !owes_source_copy(&record, self_node) {
        return SourceCopyDuty::None;
    }
    if matches!(record.phase, MovePhase::Confirmed { .. }) && record.targets_settled() {
        SourceCopyDuty::Release(Box::new(record))
    } else {
        SourceCopyDuty::Hold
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

/// A mounted copy, as [`left_behind_copy`] judges it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MountedCopy {
    /// The node that mounts it.
    pub node: u8,
    /// The epoch of the configuration it runs.
    pub epoch: u64,
    /// Its part in that configuration.
    pub role: MountedRole,
}

/// How a mounted copy takes part in its configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MountedRole {
    /// Copies the group without a vote.
    Learner,
    /// A voter that is the primary of its view, or hears it.
    Voter,
    /// A voter that recovers, changes its view or votes to leave it. A backup
    /// that lost its primary stays normal while its vote finds no quorum.
    VoterWithoutPrimary,
}

impl<B, P> From<&VsrConsensus<B, P>> for MountedCopy
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    fn from(consensus: &VsrConsensus<B, P>) -> Self {
        let role = if consensus.is_learner() {
            MountedRole::Learner
        } else if consensus.is_normal() && !consensus.votes_to_leave_view() {
            MountedRole::Voter
        } else {
            MountedRole::VoterWithoutPrimary
        };
        Self {
            node: consensus.node_id(),
            epoch: consensus.configuration_epoch(),
            role,
        }
    }
}

/// Whether a move left this copy behind, so it can only go on in the target.
///
/// That is a learner past its staging, a voter of the committed configuration
/// at an epoch below it, with or without the move that passed it, or a voter
/// that stays, missed the recorded cut and has no primary left in the source.
///
/// A source that keeps no voter may be the only group with the cut, so its
/// learners wait for it. Otherwise a target copy holds the cut.
#[must_use]
pub fn left_behind_copy(
    record: Option<&MoveRecord>,
    copy: MountedCopy,
    committed_voter_epoch: Option<u64>,
) -> bool {
    let below_committed = committed_voter_epoch.is_some_and(|committed| copy.epoch < committed);
    let recorded_cut = record.filter(|open| {
        matches!(open.phase, MovePhase::CutCommitted { .. }) && open.source.epoch == copy.epoch
    });
    match copy.role {
        MountedRole::Learner => {
            let staging = record.is_some_and(|open| {
                matches!(open.phase, MovePhase::Staging | MovePhase::Cancelling)
            });
            let waits_for_source = recorded_cut.is_some_and(MoveRecord::replaces_every_voter);
            !staging && !waits_for_source
        }
        MountedRole::Voter => below_committed,
        MountedRole::VoterWithoutPrimary => {
            below_committed
                || recorded_cut.is_some_and(|open| open.target.members.contains(&copy.node))
        }
    }
}
