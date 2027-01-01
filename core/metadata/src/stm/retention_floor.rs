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
//! refused. A start at or below the first offset that the committed floor
//! keeps retracts the voter's report: its copy holds the prefix again, as
//! after a state transfer installed earlier segments. This state is never
//! snapshotted: voters repeat their report on each retention pass, so a
//! metadata failover or a restore rebuilds it. A replica restored from a
//! snapshot can therefore lack a record that others hold, so the metadata
//! primary proposes a floor only after every voter repeated its start.
//!
//! Each record keeps the metadata op at which its start appeared or fell, so
//! the metadata primary counts only repeats that a voter sent after it had
//! applied that op. A report sent before a voter's history changed can
//! arrive after the retraction that followed and record its old start again,
//! and it must confirm no floor.

use ahash::AHashMap;
use consensus::ReplicaSet;
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;

use crate::stm::result::ReportClusterTransitionResult;
use crate::stm::stream::{Partition, StreamsInner};

/// First-retained offsets reported by the voters of each partition
/// incarnation, keyed by `(namespace, incarnation)` in order, so a walk over
/// them can stop and go on later where it stopped.
#[derive(Debug, Clone, Default)]
pub struct RetentionStarts {
    groups: BTreeMap<(u64, u64), ReportedStarts>,
}

/// A deletion floor the metadata primary can commit as a retention
/// truncation of one partition incarnation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetentionFloor {
    /// The partition.
    pub namespace: IggyNamespace,
    /// The incarnation every voter reported for.
    pub created_revision: u64,
    /// The committed configuration the voters reported under.
    pub configuration_epoch: u64,
    /// The voters that reported, the current members of the partition.
    pub members: ReplicaSet,
    /// The offset below the lowest reported start.
    pub up_to_offset: u64,
    /// The latest metadata op at which the start of one of `members`
    /// appeared or fell. A repeat confirms the floor only when its voter
    /// sent it after it had applied this op.
    pub starts_since: u64,
}

/// One bounded part of a walk over the reported incarnations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RetentionFloorWalk {
    /// The ready floors among the visited incarnations, in key order.
    pub floors: Vec<RetentionFloor>,
    /// The first `(namespace, incarnation)` the walk did not visit, where
    /// the next part starts. `None` when this part reached the end.
    pub next: Option<(u64, u64)>,
    /// The migration gate refuses a truncation, so the walk visited nothing
    /// and stays where it was.
    pub frozen: bool,
}

/// The reports of one partition incarnation under its configuration epoch.
#[derive(Debug, Clone)]
struct ReportedStarts {
    configuration_epoch: u64,
    starts: AHashMap<u8, ReportedStart>,
}

/// One voter's recorded start, and the metadata op at which it appeared or
/// last fell. A start that only rises keeps its op, so a floor of a topic
/// that goes on trimming still finds every voter's repeat.
#[derive(Debug, Clone, Copy)]
struct ReportedStart {
    start_offset: u64,
    since: u64,
}

impl RetentionStarts {
    /// Record `node`'s first retained `start_offset` for an incarnation,
    /// applied at `metadata_op`. A report under a newer configuration epoch
    /// replaces the earlier set, because a reconfigured group's members no
    /// longer share the old starts. A report from an older epoch is ignored.
    pub fn record(
        &mut self,
        key: (u64, u64),
        configuration_epoch: u64,
        node: u8,
        start_offset: u64,
        metadata_op: u64,
    ) {
        let reported = self.groups.entry(key).or_insert_with(|| ReportedStarts {
            configuration_epoch,
            starts: AHashMap::new(),
        });
        if configuration_epoch > reported.configuration_epoch {
            reported.configuration_epoch = configuration_epoch;
            reported.starts.clear();
        } else if configuration_epoch < reported.configuration_epoch {
            return;
        }
        let since = reported
            .starts
            .get(&node)
            .filter(|recorded| recorded.start_offset <= start_offset)
            .map_or(metadata_op, |recorded| recorded.since);
        let _: Option<ReportedStart> = reported.starts.insert(
            node,
            ReportedStart {
                start_offset,
                since,
            },
        );
    }

    /// Drop `node`'s start for an incarnation, whose copy no longer shows the
    /// prefix trimmed. A retraction under a newer configuration epoch drops the
    /// earlier set, as a report under it would. One from an older epoch is
    /// ignored.
    pub fn retract(
        &mut self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
    ) {
        let key = (namespace, incarnation);
        let Some(reported) = self.groups.get_mut(&key) else {
            return;
        };
        if configuration_epoch > reported.configuration_epoch {
            reported.starts.clear();
        } else if configuration_epoch == reported.configuration_epoch {
            let _: Option<ReportedStart> = reported.starts.remove(&node);
        }
        if reported.starts.is_empty() {
            let _: Option<ReportedStarts> = self.groups.remove(&key);
        }
    }

    /// `node`'s recorded start for an incarnation under `configuration_epoch`.
    #[must_use]
    pub fn recorded(
        &self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
    ) -> Option<u64> {
        self.groups
            .get(&(namespace, incarnation))
            .filter(|reported| reported.configuration_epoch == configuration_epoch)
            .and_then(|reported| reported.starts.get(&node))
            .map(|recorded| recorded.start_offset)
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
            lowest_start = lowest_start.min(reported.starts.get(&node)?.start_offset);
        }
        let watermark = lowest_start.checked_sub(1)?;
        (Some(watermark) > delete_watermark).then_some(watermark)
    }

    /// The latest metadata op at which the recorded start of one of
    /// `members` appeared or fell, for an incarnation under
    /// `configuration_epoch`.
    fn starts_since(&self, key: (u64, u64), configuration_epoch: u64, members: &[u8]) -> u64 {
        self.groups
            .get(&key)
            .filter(|reported| reported.configuration_epoch == configuration_epoch)
            .and_then(|reported| {
                members
                    .iter()
                    .filter_map(|node| reported.starts.get(node))
                    .map(|recorded| recorded.since)
                    .max()
            })
            .unwrap_or_default()
    }

    /// Drop the reports of an incarnation, after its floor moved, its
    /// configuration changed or its partition was removed.
    pub fn forget(&mut self, namespace: u64, incarnation: u64) {
        let _: Option<ReportedStarts> = self.groups.remove(&(namespace, incarnation));
    }
}

impl StreamsInner {
    /// Record the retention start `node` reported for `incarnation` of
    /// `namespace`, the apply of [`ReportClusterTransitionRequest::RetentionStart`].
    /// A start at or below the first offset that the committed floor keeps
    /// retracts the start recorded for `node`.
    ///
    /// # Errors
    /// `TransitionMismatch` when [`Self::retention_start_floor`] refuses it.
    pub(crate) fn record_retention_start(
        &mut self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
        start_offset: u64,
    ) -> Result<(), ReportClusterTransitionResult> {
        let floor_start = self
            .retention_start_floor(namespace, incarnation, configuration_epoch, node)
            .ok_or(ReportClusterTransitionResult::TransitionMismatch)?;
        if start_offset > floor_start {
            self.retention_starts.record(
                (namespace, incarnation),
                configuration_epoch,
                node,
                start_offset,
                self.apply_context.metadata_op,
            );
        } else {
            self.retention_starts
                .retract(namespace, incarnation, configuration_epoch, node);
        }
        Ok(())
    }

    /// The first offset that the committed floor of `incarnation` of
    /// `namespace` keeps, when the apply takes a retention start that `node`
    /// reported under `configuration_epoch`: the incarnation is committed,
    /// the epoch is its committed one and `node` stores a copy. A report
    /// relayed after a delete or a move would otherwise recreate an entry
    /// nothing forgets.
    fn retention_start_floor(
        &self,
        namespace: u64,
        incarnation: u64,
        configuration_epoch: u64,
        node: u8,
    ) -> Option<u64> {
        self.committed_partition(IggyNamespace::from_raw(namespace))
            .filter(|partition| {
                partition.created_revision == incarnation
                    && partition.configuration_epoch == configuration_epoch
                    && partition
                        .members
                        .is_none_or(|members| members.member(node).is_some())
            })
            .map(Partition::migration_start_offset)
    }

    /// Whether committing `report` changes this state. A retention start the
    /// apply would refuse, one equal to the start recorded for its node, or a
    /// retraction for a node with no recorded start takes no prepare. Every
    /// other report passes.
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
            ..
        } = *report
        else {
            return true;
        };
        if self.cluster.activation.active().is_some() || self.cluster.metadata_sealed() {
            return false;
        }
        let Some(floor_start) =
            self.retention_start_floor(namespace, incarnation, configuration_epoch, node)
        else {
            return false;
        };
        let recorded =
            self.retention_starts
                .recorded(namespace, incarnation, configuration_epoch, node);
        if start_offset > floor_start {
            recorded != Some(start_offset)
        } else {
            recorded.is_some()
        }
    }

    /// The deletion floors to commit in a cluster of `nodes` nodes among at
    /// most `limit` reported incarnations from `from` on, in key order: each
    /// committed incarnation whose current voters all reported a start above
    /// its floor under its committed configuration. The walk stops at
    /// `limit`, so the metadata primary goes on from
    /// [`RetentionFloorWalk::next`] on its next tick instead of reading every
    /// reported partition at once.
    ///
    /// Empty and [`RetentionFloorWalk::frozen`] while the migration gate
    /// refuses a truncation, since the export checks coverage against the
    /// floor it captured. A partition with a
    /// pending delete is skipped, since its truncation commits as
    /// `LifecycleBusy`.
    #[must_use]
    pub fn ready_retention_floors(
        &self,
        nodes: u8,
        from: (u64, u64),
        limit: usize,
    ) -> RetentionFloorWalk {
        if self.cluster.migration.refuses(Operation::TruncatePartition) {
            return RetentionFloorWalk {
                floors: Vec::new(),
                next: Some(from),
                frozen: true,
            };
        }
        let mut keys = self
            .retention_starts
            .groups
            .range(from..)
            .map(|(&key, _)| key);
        let floors = keys
            .by_ref()
            .take(limit)
            .filter_map(|(namespace, incarnation)| {
                self.ready_floor(IggyNamespace::from_raw(namespace), incarnation, nodes)
            })
            .collect();
        RetentionFloorWalk {
            floors,
            next: keys.next(),
            frozen: false,
        }
    }

    /// The deletion floor to commit for `incarnation` of `namespace` in a
    /// cluster of `nodes` nodes, read again from the applied state just
    /// before the metadata primary proposes it, so a report or a membership
    /// change that applied after the walk is not overtaken. `None` when
    /// [`Self::ready_retention_floors`] would skip it.
    #[must_use]
    pub fn ready_retention_floor(
        &self,
        namespace: IggyNamespace,
        incarnation: u64,
        nodes: u8,
    ) -> Option<RetentionFloor> {
        if self.cluster.migration.refuses(Operation::TruncatePartition) {
            return None;
        }
        self.ready_floor(namespace, incarnation, nodes)
    }

    fn ready_floor(
        &self,
        namespace: IggyNamespace,
        incarnation: u64,
        nodes: u8,
    ) -> Option<RetentionFloor> {
        let partition = self
            .committed_partition(namespace)
            .filter(|partition| partition.created_revision == incarnation)?;
        if self.lifecycle_blocks(namespace.stream_id(), Some(namespace.topic_id())) {
            return None;
        }
        let members = partition.replica_set(nodes);
        let up_to_offset = self.retention_starts.ready_watermark(
            namespace.inner(),
            incarnation,
            partition.configuration_epoch,
            members.nodes(),
            partition.delete_watermark(),
        )?;
        let starts_since = self.retention_starts.starts_since(
            (namespace.inner(), incarnation),
            partition.configuration_epoch,
            members.nodes(),
        );
        Some(RetentionFloor {
            namespace,
            created_revision: incarnation,
            configuration_epoch: partition.configuration_epoch,
            members,
            up_to_offset,
            starts_since,
        })
    }
}

#[cfg(test)]
mod tests;
