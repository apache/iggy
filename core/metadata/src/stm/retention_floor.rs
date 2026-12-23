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

//! Cross-voter retention starts used to raise a partition's deletion floor.
//!
//! Local retention trims leading segments on each replica by itself and never
//! commits a truncation, so the metadata floor stays at zero while the
//! physical segments start later. A migration export then promises its voters
//! more history than they hold and refuses a source that retention trimmed
//! equally on all of them.
//!
//! Each voter reports the first offset it still retains. Once every current
//! member has reported under the committed configuration, the metadata primary
//! raises the floor to the offset below the lowest reported start, the prefix
//! every voter has already dropped. When only some voters trimmed, a member is
//! missing and the floor stays put, so a source whose copies diverge is still
//! refused. This state is never snapshotted: voters repeat their report on
//! each retention pass, so a metadata failover or a restore rebuilds it.

use ahash::AHashMap;
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use server_common::sharding::IggyNamespace;

use crate::stm::result::ReportClusterTransitionResult;
use crate::stm::stream::StreamsInner;

/// First-retained offsets reported by the voters of each partition
/// incarnation, keyed by `(namespace, incarnation)`.
#[derive(Debug, Clone, Default)]
pub struct RetentionStarts {
    groups: AHashMap<(u64, u64), ReportedStarts>,
}

/// A deletion floor the metadata primary can commit as a retention
/// truncation of one partition incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionFloor {
    /// The partition.
    pub namespace: IggyNamespace,
    /// The incarnation every voter reported for.
    pub created_revision: u64,
    /// The offset below the lowest reported start.
    pub up_to_offset: u64,
}

/// The reports of one partition incarnation under its configuration epoch.
#[derive(Debug, Clone)]
struct ReportedStarts {
    configuration_epoch: u64,
    starts: AHashMap<u8, u64>,
}

impl RetentionStarts {
    /// Record `node`'s first retained `start_offset` for an incarnation. A
    /// report under a newer configuration epoch replaces the earlier set,
    /// because a reconfigured group's members no longer share the old starts.
    /// A report from an older epoch is ignored.
    pub fn record(
        &mut self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
        start_offset: u64,
    ) {
        let reported = self
            .groups
            .entry((namespace, incarnation))
            .or_insert_with(|| ReportedStarts {
                configuration_epoch,
                starts: AHashMap::new(),
            });
        if configuration_epoch > reported.configuration_epoch {
            reported.configuration_epoch = configuration_epoch;
            reported.starts.clear();
        } else if configuration_epoch < reported.configuration_epoch {
            return;
        }
        let _: Option<u64> = reported.starts.insert(node, start_offset);
    }

    /// Whether `node`'s recorded start for an incarnation under
    /// `configuration_epoch` is `start_offset` already.
    #[must_use]
    pub fn holds(
        &self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
        start_offset: u64,
    ) -> bool {
        self.groups
            .get(&(namespace, incarnation))
            .is_some_and(|reported| {
                reported.configuration_epoch == configuration_epoch
                    && reported.starts.get(&node) == Some(&start_offset)
            })
    }

    /// The delete watermark to commit for an incarnation whose every `members`
    /// voter has reported a retained start under `configuration_epoch`, or
    /// `None` when a member has not reported, the reports are of another
    /// epoch, nothing was trimmed, or the watermark does not raise the
    /// committed `delete_watermark`.
    ///
    /// The watermark is one below the lowest reported start, the offset every
    /// voter has already dropped, so enforcing it trims nothing new on any
    /// replica. A start of 1 gives watermark 0, which raises a floor that
    /// trimmed nothing yet.
    #[must_use]
    pub fn ready_watermark(
        &self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        members: &[u8],
        delete_watermark: Option<u64>,
    ) -> Option<u64> {
        if members.is_empty() {
            return None;
        }
        let reported = self
            .groups
            .get(&(namespace, incarnation))
            .filter(|reported| reported.configuration_epoch == configuration_epoch)?;
        let mut lowest_start = u64::MAX;
        for &node in members {
            lowest_start = lowest_start.min(*reported.starts.get(&node)?);
        }
        let watermark = lowest_start.checked_sub(1)?;
        (Some(watermark) > delete_watermark).then_some(watermark)
    }

    /// Drop the reports of an incarnation, after its floor moved, its
    /// configuration changed or its partition was removed.
    pub fn forget(&mut self, namespace: u64, incarnation: u64) {
        let _: Option<ReportedStarts> = self.groups.remove(&(namespace, incarnation));
    }

    /// The `(namespace, incarnation)` keys with at least one report, so the
    /// metadata primary visits only partitions a voter named.
    pub fn reported_incarnations(&self) -> impl Iterator<Item = (u64, u64)> + '_ {
        self.groups.keys().copied()
    }
}

impl StreamsInner {
    /// Record the retention start `node` reported for `incarnation` of
    /// `namespace`, the apply of [`ReportClusterTransitionRequest::RetentionStart`].
    ///
    /// # Errors
    /// `TransitionMismatch` when [`Self::takes_retention_start`] refuses it.
    pub(crate) fn record_retention_start(
        &mut self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
        start_offset: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        if !self.takes_retention_start(namespace, incarnation, configuration_epoch, node) {
            return Err(ReportClusterTransitionResult::TransitionMismatch);
        }
        self.retention_starts.record(
            namespace,
            incarnation,
            configuration_epoch,
            node,
            start_offset,
        );
        Ok(())
    }

    /// Whether the apply records a retention start that `node` reported for
    /// `incarnation` of `namespace` under `configuration_epoch`: the
    /// incarnation is committed, the epoch is its committed one and `node`
    /// stores a copy. A report relayed after a delete or a move would
    /// otherwise recreate an entry nothing forgets.
    fn takes_retention_start(
        &self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
    ) -> bool {
        self.committed_partition(IggyNamespace::from_raw(namespace))
            .is_some_and(|partition| {
                partition.created_revision == incarnation
                    && partition.configuration_epoch == configuration_epoch
                    && partition
                        .members
                        .is_none_or(|members| members.member(node).is_some())
            })
    }

    /// Whether committing `report` changes this state. A retention start the
    /// apply would refuse, or one equal to the start recorded for its node,
    /// takes no prepare. Every other report passes.
    ///
    /// The metadata primary decides this against its own record. Voters
    /// repeat their start on every retention pass, and that repeat rebuilds
    /// the record after a restore from a snapshot, which never holds it.
    #[must_use]
    pub fn retention_start_is_news(&self, report: &ReportClusterTransitionRequest) -> bool {
        let ReportClusterTransitionRequest::RetentionStart {
            namespace,
            incarnation,
            configuration_epoch,
            node,
            start_offset,
        } = *report
        else {
            return true;
        };
        self.cluster.activation.active().is_none()
            && !self.cluster.metadata_sealed()
            && self.takes_retention_start(namespace, incarnation, configuration_epoch, node)
            && !self.retention_starts.holds(
                namespace,
                incarnation,
                configuration_epoch,
                node,
                start_offset,
            )
    }

    /// The deletion floors to commit in a cluster of `nodes` nodes: each
    /// committed incarnation whose current voters all reported a start above
    /// its floor under its committed configuration.
    ///
    /// Empty while the migration gate refuses a truncation, since the export
    /// checks coverage against the floor it captured. A partition with a
    /// pending delete is skipped, since its truncation commits as
    /// `LifecycleBusy`.
    #[must_use]
    pub fn ready_retention_floors(&self, nodes: u8) -> Vec<RetentionFloor> {
        if self.cluster.migration.refuses(Operation::TruncatePartition) {
            return Vec::new();
        }
        self.retention_starts
            .reported_incarnations()
            .filter_map(|(namespace_raw, incarnation)| {
                let namespace = IggyNamespace::from_raw(namespace_raw);
                let partition = self
                    .committed_partition(namespace)
                    .filter(|partition| partition.created_revision == incarnation)?;
                if self.lifecycle_blocks(namespace.stream_id(), Some(namespace.topic_id())) {
                    return None;
                }
                let up_to_offset = self.retention_starts.ready_watermark(
                    namespace_raw,
                    incarnation,
                    partition.configuration_epoch,
                    partition.replica_set(nodes).nodes(),
                    partition.delete_watermark(),
                )?;
                Some(RetentionFloor {
                    namespace,
                    created_revision: incarnation,
                    up_to_offset,
                })
            })
            .collect()
    }
}

#[cfg(test)]
mod tests;
