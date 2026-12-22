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

//! Placement resolution and durable view filtering for partition copies.

use crate::server_error::ServerError;
use consensus::{
    AuthorizedTransition, ConfigurationEpoch, ConfigurationError, ConfigurationMismatch,
    GroupAuthority, GroupConfiguration, LearnerSet, RecordedConfiguration, ReplicaSet,
    RestoredRole, VsrState,
};
use iggy_common::StorageIncarnation;
use metadata::impls::recovery::IdentityMismatch;
use metadata::stm::cluster::{MovePhase, MoveRecord};
use metadata::stm::stream::Partition;
use partitions::PartitionPersistence;
use partitions::handover::Handover;
use server_common::sharding::IggyNamespace;
use std::path::PathBuf;

/// What committed metadata tells a partition copy about its group: its
/// committed configuration and, during a move, the move's target.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupPlacement {
    /// The configuration of the committed assignment.
    pub committed: GroupConfiguration,
    /// The first view of `committed` past epoch 0. `None` at epoch 0, where
    /// the creation view seeds the group.
    pub committed_view: Option<u32>,
    /// The open move, with the first view of its target once its cut committed.
    pub transition: Option<(AuthorizedTransition, Option<u32>)>,
    pub(super) staged_cut: Option<StagedCut>,
}

/// A cut that may have committed without any target voter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct StagedCut {
    pub(super) operation: u64,
    pub(super) op: u64,
    pub(super) checksum: u128,
    pub(super) source_can_elect: bool,
}

impl StagedCut {
    pub(super) fn confirmed_by(self, handover: &Handover, target: &GroupConfiguration) -> bool {
        handover.epoch() == target.epoch()
            && handover.confirmed_cut().is_some_and(|confirmed| {
                confirmed.op == self.op
                    && confirmed.cut.authorized_op == self.operation
                    && confirmed.cut.target == *target
            })
    }
}

impl From<ReplicaSet> for GroupPlacement {
    fn from(members: ReplicaSet) -> Self {
        Self {
            committed: GroupConfiguration::derived(members),
            committed_view: None,
            transition: None,
            staged_cut: None,
        }
    }
}

impl GroupPlacement {
    /// The placement metadata holds for `partition` in a cluster of `nodes`
    /// static nodes, with `transition` its move in progress.
    ///
    /// # Errors
    /// A stored configuration no group can run.
    pub fn committed(
        partition: &Partition,
        transition: Option<&MoveRecord>,
        nodes: u8,
    ) -> Result<Self, ConfigurationError> {
        let committed = if partition.configuration_epoch == 0 {
            GroupConfiguration::derived(partition.replica_set(nodes))
        } else {
            partition.configuration(nodes)?
        };
        let (staged_cut, transition) = match transition.map(|record| (record, record.phase)) {
            // A cut can still win the race against a cancel in the source
            // log, so a cancelling move keeps staging its incoming nodes.
            Some((record, MovePhase::Staging | MovePhase::Cancelling)) => (
                None,
                Some((
                    AuthorizedTransition {
                        target: GroupConfiguration::try_from(&record.target)?,
                        cut_committed: false,
                    },
                    None,
                )),
            ),
            Some((
                record,
                MovePhase::CutCommitted {
                    target_view,
                    cut_op,
                    cut_checksum,
                    ..
                },
            )) => (
                (record.source_only_voter_count()
                    >= consensus::quorum_replication(committed.members().len()))
                .then_some(StagedCut {
                    operation: record.operation_id,
                    op: cut_op,
                    checksum: cut_checksum,
                    source_can_elect: record.source_can_elect_after_cut(),
                }),
                Some((
                    AuthorizedTransition {
                        target: GroupConfiguration::try_from(&record.target)?,
                        cut_committed: true,
                    },
                    Some(target_view),
                )),
            ),
            Some((
                _,
                MovePhase::Confirmed { .. } | MovePhase::Completed | MovePhase::Abandoned,
            ))
            | None => (None, None),
        };
        Ok(Self {
            committed,
            staged_cut,
            committed_view: (partition.configuration_epoch != 0).then_some(partition.epoch_view),
            transition,
        })
    }

    /// Whether `node` copies the group as a learner of its open move, which
    /// adds `node` to a committed configuration that does not hold it.
    /// An incoming node needs history even when it must rejoin as a
    /// target voter because the sealed source can no longer elect.
    #[must_use]
    pub fn stages(&self, node: u8) -> bool {
        self.committed.members().member(node).is_none()
            && self
                .transition
                .is_some_and(|(transition, _)| transition.target.members().member(node).is_some())
    }

    /// The number of voters of the committed configuration.
    #[must_use]
    pub const fn replica_count(&self) -> u8 {
        self.committed.members().len()
    }

    /// The configuration this node runs, the first view it starts from,
    /// `None` for the creation view, and the learners of the group when this
    /// node stages it, judged against the record it holds.
    ///
    /// A static group's record must hold exactly the derived configuration.
    /// Past epoch 0 or during a move, the record is judged against committed
    /// metadata only, see [`GroupAuthority::restore`].
    ///
    /// # Errors
    /// A record that committed metadata does not name for this node.
    pub fn resolve(
        &self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
        node: u8,
        storage: StorageIncarnation,
        recorded: Option<&RecordedConfiguration>,
    ) -> Result<ResolvedGroup, ConfigurationMismatch> {
        if self.committed.epoch() == ConfigurationEpoch::STATIC && self.transition.is_none() {
            RecordedConfiguration {
                group: namespace.inner(),
                partition_incarnation,
                configuration: self.committed,
            }
            .check_restored(node, recorded)?;
            return Ok(ResolvedGroup::voter(&self.committed, None));
        }
        let authority = GroupAuthority {
            group: namespace.inner(),
            partition_incarnation,
            committed: self.committed,
            transition: self.transition.map(|(transition, _)| transition),
        };
        let restored = authority.restore(node, storage, recorded)?;
        // A replication quorum can be smaller than an election quorum.
        // When the source cannot elect alone, it needs retained voters
        // that missed the cut. Never roll back a recorded target vote.
        let role = if let Some(cut) = self.staged_cut
            && let RestoredRole::Voter(configuration) = restored
            && configuration != self.committed
            && recorded.is_none_or(|record| record.configuration.epoch() <= self.committed.epoch())
        {
            match (cut.source_can_elect, self.stages(node)) {
                (true, true) => RestoredRole::Learner(self.committed),
                (false, false) => {
                    self.committed.binds(node, storage)?;
                    return Ok(ResolvedGroup {
                        awaiting_cut: true,
                        ..ResolvedGroup::voter(&self.committed, self.committed_view)
                    });
                }
                _ => restored,
            }
        } else {
            restored
        };
        match role {
            RestoredRole::Voter(configuration) if configuration == self.committed => {
                Ok(ResolvedGroup::voter(&configuration, self.committed_view))
            }
            RestoredRole::Voter(configuration) => Ok(ResolvedGroup::voter(
                &configuration,
                self.transition.and_then(|(_, target_view)| target_view),
            )),
            RestoredRole::Learner(configuration) => {
                let learners = self
                    .transition
                    .and_then(|(transition, _)| {
                        LearnerSet::incoming(&configuration.members(), &transition.target).ok()
                    })
                    .ok_or(ConfigurationMismatch::LocalNodeMissing { node })?;
                Ok(ResolvedGroup {
                    configuration,
                    view_floor: self.committed_view,
                    learners: Some(learners),
                    awaiting_cut: true,
                })
            }
            RestoredRole::Retiring => Err(ConfigurationMismatch::LocalNodeMissing { node }),
        }
    }

    /// Once the local WAL reopens, a learner or retained source voter
    /// that already holds the cut can enter the target.
    #[must_use]
    pub fn recover_group(
        &self,
        resolved: ResolvedGroup,
        persistence: &PartitionPersistence,
    ) -> ResolvedGroup {
        if let Some(cut) = self.staged_cut
            && let Some((transition, view)) = self.transition
            && resolved.awaiting_cut
            && (persistence.checksum(cut.op) == Some(cut.checksum)
                || persistence.checkpoint_op() > cut.op)
        {
            ResolvedGroup::voter(&transition.target, view)
        } else {
            resolved
        }
    }

    pub(crate) fn requires_singleton_frontier(&self, node: u8, first_initialization: bool) -> bool {
        self.replica_count() == 1
            && !self.stages(node)
            && (!first_initialization
                || self.committed.epoch() != ConfigurationEpoch::STATIC
                || self
                    .transition
                    .is_some_and(|(transition, _)| transition.cut_committed))
    }

    pub(super) fn singleton_checkpoint_missing_cut(
        &self,
        node: u8,
        checkpoint_op: u64,
        handover: Option<&Handover>,
    ) -> bool {
        let Some(cut) = self.staged_cut else {
            return false;
        };
        let Some((transition, _)) = self.transition else {
            return false;
        };
        transition.target.members().len() == 1
            && transition.target.members().member(node).is_some()
            && checkpoint_op > cut.op
            && !handover.is_some_and(|handover| cut.confirmed_by(handover, &transition.target))
    }
}

/// What a partition copy runs as, resolved from committed metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedGroup {
    /// The configuration that this copy votes in, or copies without a vote
    /// when `learners` is set: the committed one, or the target of the open
    /// move.
    pub configuration: GroupConfiguration,
    /// The first view of `configuration`, `None` for the creation view.
    pub view_floor: Option<u32>,
    /// The learners of the group when this copy stages it as one of them.
    pub learners: Option<LearnerSet>,
    awaiting_cut: bool,
}

impl ResolvedGroup {
    pub(super) const fn voter(configuration: &GroupConfiguration, view_floor: Option<u32>) -> Self {
        Self {
            configuration: *configuration,
            view_floor,
            learners: None,
            awaiting_cut: false,
        }
    }
}

/// Refuse a durable record of another group, or of a configuration the
/// committed assignment does not name, before consensus is built from it.
/// The committed assignment is the independent source: the record cannot
/// vouch for its own member order. Returns the configuration this node runs
/// and the first view it starts from, `None` for the creation view.
pub fn validate_recorded_group(
    partition_dir: &str,
    state: Option<&VsrState>,
    namespace: IggyNamespace,
    created_revision: u64,
    self_replica_id: u8,
    storage: Option<StorageIncarnation>,
    placement: &GroupPlacement,
) -> Result<ResolvedGroup, ServerError> {
    if let Some(state) = state {
        state
            .validate_group(namespace.inner(), created_revision)
            .map_err(|source| ServerError::PartitionSuperblockUndecodable {
                dir: PathBuf::from(partition_dir),
                source,
            })?;
    }
    placement
        .resolve(
            namespace,
            created_revision,
            self_replica_id,
            storage.unwrap_or_default(),
            state.and_then(|state| state.configuration.as_deref()),
        )
        .map_err(|mismatch| {
            let IdentityMismatch {
                field,
                expected,
                found,
            } = mismatch.into();
            ServerError::PartitionSuperblockIdentityMismatch {
                dir: PathBuf::from(partition_dir),
                field,
                expected,
                found,
            }
        })
}

/// Views are ordered only within the configuration epoch that recorded them.
pub(super) fn durable_view_for_epoch(
    recovered_state: Option<&VsrState>,
    resolved_epoch: ConfigurationEpoch,
) -> Option<(u32, u32)> {
    recovered_state
        .filter(|state| {
            state
                .configuration
                .as_deref()
                .map_or(ConfigurationEpoch::STATIC, |recorded| {
                    recorded.configuration.epoch()
                })
                == resolved_epoch
        })
        .map(|state| (state.view, state.log_view))
}
