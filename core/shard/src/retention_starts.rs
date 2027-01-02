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

//! The retained starts that voters report to the metadata primary.
//!
//! A voter reports the first offset it still retains after its own retention.
//! Shard 0 of the primary commits those reports through a queue, and waits for
//! every voter to repeat its start before it proposes a deletion floor.

use crate::{IggyShard, MetadataSubmit, RestorableMetadataStm, ShardsTable};
use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::stm::migration::MigrationGate;
use metadata::stm::retention_floor::{RetentionFloor, RetentionFloorWalk};
use partitions::IggyPartition;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::Bound;

/// How many drains of the retention start queue commit at once.
///
/// Each drain waits for the commit of its report before it takes the next,
/// so the retention starts hold at most this many slots of the metadata
/// pipeline.
pub const RETENTION_START_DRAINS: usize = 8;

/// A voter's report of one partition incarnation:
/// `(namespace, incarnation, node)`.
type StartKey = (u64, u64, u8);

/// The retention starts that shard 0 of the metadata primary has still to
/// commit, the latest per voter of each partition incarnation, and how many
/// drains commit them. Every voter reports each partition it trimmed in the
/// same cleaner pass, more at once than the metadata pipeline holds. A drain
/// submits one report per voter and partition at a time, so a later report,
/// such as a retraction, applies after the one it replaces.
///
/// The floors of the partitions whose voters all reported wait here too,
/// for the repeats that confirm them.
#[derive(Debug, Default)]
pub(crate) struct RetentionStartQueue {
    pending: BTreeMap<StartKey, ReportClusterTransitionRequest>,
    submitted: BTreeSet<StartKey>,
    drains: usize,
    /// The metadata view that opened the candidates.
    view: Option<u32>,
    /// Per `(namespace, incarnation)`, the floor that waits for repeats.
    candidates: BTreeMap<(u64, u64), FloorCandidate>,
    /// The applied metadata op at which the migration gate last froze the
    /// floors. A candidate opened at or before it confirms nothing, so the
    /// freeze drops every confirmation at once, and each walk after it
    /// replaces or removes only the candidates it visits.
    frozen_at: Option<u64>,
}

/// The starts each voter of a ready floor reported since the floor became
/// ready. The applied record is no proof: it is never snapshotted, so a voter
/// that restarted from a snapshot no longer sees the start it reported, and
/// never repeats the retraction of one whose report was lost. Only a report
/// that reaches this primary after every voter reported shows what each voter
/// holds now.
#[derive(Debug)]
struct FloorCandidate {
    configuration_epoch: u64,
    /// The lowest floor read since the candidate opened, the highest one its
    /// repeats confirm. A repeat that arrived before the voters reported the
    /// starts of a higher floor proves nothing about that floor: its voter can
    /// have installed the history between the two from a peer since, and its
    /// retraction can be lost. A higher floor waits for a new candidate.
    up_to_offset: u64,
    /// The applied metadata op at which the candidate opened. Only a report
    /// that its voter sent after it had applied this op is a repeat.
    opened_at: u64,
    repeated: BTreeMap<u8, u64>,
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
    /// Report the retained start of the partition of `namespace` on this
    /// shard, whose topic has no retention policy left. An earlier policy can
    /// have trimmed it, and a migration needs retention off. The cleaner calls
    /// this on each pass in place of a pass that removes nothing. Returns
    /// `false` when shard 0's inbox refused the report, so the cleaner starts
    /// its next pass there.
    pub fn report_unretained_start(&self, namespace: IggyNamespace) -> bool {
        let report = self
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                self.retention_start_report(namespace, partition)
            })
            .flatten();
        report.is_none_or(|report| {
            self.try_forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report))
        })
    }

    /// Queue `report`, a retention start that this node commits as the
    /// metadata primary, in place of the one its voter queued before.
    /// Returns whether the caller drains the queue, which it does while fewer
    /// than [`RETENTION_START_DRAINS`] drains run.
    pub fn queue_retention_start(&self, report: ReportClusterTransitionRequest) -> bool {
        self.retention_starts.borrow_mut().queue(report)
    }

    /// The next retention start for a drain to commit, of a voter whose
    /// earlier report is not still being submitted. The drain settles it with
    /// [`Self::finish_retention_start`] or [`Self::requeue_retention_start`].
    /// `None` ends the drain.
    pub fn next_queued_retention_start(&self) -> Option<ReportClusterTransitionRequest> {
        self.retention_starts.borrow_mut().next()
    }

    /// The submit of `report` that a drain took is over.
    pub fn finish_retention_start(&self, report: &ReportClusterTransitionRequest) {
        self.retention_starts.borrow_mut().finish(report);
    }

    /// The metadata pipeline refused `report` for now. It goes back to the
    /// queue unless its voter reported again meanwhile.
    pub fn requeue_retention_start(&self, report: ReportClusterTransitionRequest) {
        self.retention_starts.borrow_mut().requeue(report);
    }

    /// Whether an earlier report of the voter of `report` is still queued or
    /// being submitted. A retraction then commits after it, even when the
    /// applied record does not hold the start it retracts yet.
    pub fn retention_start_waits(&self, report: &ReportClusterTransitionRequest) -> bool {
        self.retention_starts.borrow().waits(report)
    }

    /// Drop the queued retention starts and the floors that wait for repeats
    /// once this node commits none. Voters report again to the next metadata
    /// primary on their next pass.
    pub fn clear_queued_retention_starts(&self) {
        let mut queue = self.retention_starts.borrow_mut();
        queue.pending.clear();
        queue.candidates.clear();
    }

    /// Count `report`, which reached this metadata primary, as the repeat of
    /// its voter for the floor that waits for one. A repeat that changes
    /// nothing takes no prepare, so this is where it counts.
    pub fn note_retention_start(&self, report: &ReportClusterTransitionRequest) {
        self.retention_starts.borrow_mut().note(report);
    }

    /// The deletion floor of `created_revision` of `namespace` to propose
    /// now, read again from the applied state. The caller prepares it in the
    /// same step, so every report or membership change that applies before it
    /// is in the applied state already. `None` while this node does not lead
    /// the metadata view that opened the floor, while a report of the
    /// partition is queued or being submitted, while the metadata pipeline
    /// may hold a cluster transition report or a membership change, and until
    /// every voter repeated a start above the floor read now. The floor goes
    /// no higher than the lowest one read since its candidate opened. Takes
    /// the floor, so a later one waits for new repeats.
    pub fn take_retention_floor(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
    ) -> Option<u64> {
        let metadata = self.plane.metadata();
        let consensus = metadata.consensus.as_ref()?;
        if !consensus.is_primary() || metadata.placement_change_pending() {
            return None;
        }
        let nodes = self.partition_consensus.replica_count;
        let floor = metadata
            .mux_stm
            .streams()
            .read(|inner| inner.ready_retention_floor(namespace, created_revision, nodes))?;
        let mut queue = self.retention_starts.borrow_mut();
        let key = (namespace.inner(), created_revision);
        if queue.view != Some(consensus.view()) || queue.waits_on(key) {
            return None;
        }
        let floor = queue.capped(&floor)?;
        if !queue.confirms(&floor) {
            return None;
        }
        let _: Option<FloorCandidate> = queue.candidates.remove(&key);
        Some(floor.up_to_offset)
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    SB: SuperblockStore,
    M: metadata::impls::metadata::StreamsFrontend,
    T: ShardsTable,
{
    /// Report this voter's first retained offset to the metadata primary when
    /// local retention has trimmed past the committed deletion floor, so the
    /// primary can raise the floor to the prefix every voter already dropped.
    /// A migration source that retention trimmed equally on all voters then
    /// covers its promised range. Nothing is reported until the physical start
    /// passes the committed floor, and the floor rises only once every voter
    /// has reported and repeated its start, so a source whose copies diverge
    /// is still refused.
    ///
    /// The report repeats on every pass while the start stays above the
    /// floor, once no removal of the partition is in progress. A repeat the
    /// metadata primary already recorded takes no prepare, but it confirms
    /// the floor that waits for it, and it rebuilds the record after a
    /// restore. A start that differs from the one recorded for this voter is
    /// reported even at or below the first offset that the floor keeps,
    /// which retracts the record.
    pub(crate) fn report_retention_start(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) {
        if let Some(report) = self.retention_start_report(namespace, partition) {
            self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
        }
    }

    /// The retention start to report for `partition`, when its first retained
    /// offset passed the committed floor or differs from the start recorded
    /// for this voter. A fenced partition still belongs to a closed import
    /// until this replica applies the opening for the whole catalog.
    fn retention_start_report(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) -> Option<ReportClusterTransitionRequest> {
        let start_offset = partition.reportable_retention_start()?;
        let consensus = partition.consensus();
        let incarnation = partition.created_revision();
        let configuration_epoch = consensus.configuration_epoch();
        let node = consensus.node_id();
        let metadata = self.plane.metadata();
        let metadata_op = metadata.applied_frontier().get();
        let reports = metadata.mux_stm.streams().read(|inner| {
            if inner.cluster.migration.gate() == MigrationGate::ImportClosed {
                return false;
            }
            let Some(committed) = inner
                .committed_partition(namespace)
                .filter(|committed| committed.created_revision == incarnation)
            else {
                return false;
            };
            start_offset > committed.migration_start_offset()
                || inner
                    .retention_starts
                    .recorded(namespace.inner(), incarnation, configuration_epoch, node)
                    .is_some_and(|recorded| recorded != start_offset)
        });
        reports.then_some(ReportClusterTransitionRequest::RetentionStart {
            namespace: namespace.inner(),
            incarnation,
            configuration_epoch,
            node,
            start_offset,
            metadata_op,
        })
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Retract the retention start this voter reported for `namespace`, whose
    /// history a state transfer is about to install. The installed segments
    /// can start below that start, and peers that report later would
    /// otherwise raise the floor over messages this copy holds. The voter
    /// reports nothing while it transfers, and the retraction goes before the
    /// install, so no floor waits for a repeat of the start it withdrew. The
    /// start of 0 is at or below every floor, and the metadata primary drops
    /// it when it recorded no start for this voter.
    pub(crate) fn retract_retention_start(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) {
        let consensus = partition.consensus();
        if consensus.is_learner() {
            return;
        }
        self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(
            ReportClusterTransitionRequest::RetentionStart {
                namespace: namespace.inner(),
                incarnation: partition.created_revision(),
                configuration_epoch: consensus.configuration_epoch(),
                node: consensus.node_id(),
                start_offset: 0,
                metadata_op: self.plane.metadata().applied_frontier().get(),
            },
        ));
    }
}

impl RetentionStartQueue {
    /// The floors of `walk`, a part of the walk from `from` on, whose every
    /// voter repeated a start above the floor since it became ready, and
    /// whose partition has no report queued or being submitted. Each floor
    /// goes no higher than the lowest one read since its candidate opened.
    /// Opens a candidate at `applied_op` for each other ready floor, and
    /// drops the candidates of the walked keys whose floor is no longer
    /// ready. Only the walked range is visited, so the work stays bounded by
    /// the walk. A new metadata `view` drops every candidate: a repeat that an
    /// earlier view counted can predate a voter's restart. A frozen walk
    /// confirms nothing and visits no candidate.
    pub(crate) fn confirmed_floors(
        &mut self,
        (view, applied_op): (u32, u64),
        from: (u64, u64),
        walk: RetentionFloorWalk,
    ) -> Vec<RetentionFloor> {
        if self.view != Some(view) {
            self.view = Some(view);
            self.candidates.clear();
        }
        if walk.frozen {
            self.frozen_at = Some(applied_op);
            return Vec::new();
        }
        let ready: BTreeSet<(u64, u64)> = walk.floors.iter().map(floor_key).collect();
        let dropped: Vec<(u64, u64)> = self
            .candidates
            .range(walked_keys(from, walk.next))
            .map(|(key, _)| *key)
            .filter(|key| !ready.contains(key))
            .collect();
        for key in dropped {
            let _: Option<FloorCandidate> = self.candidates.remove(&key);
        }
        walk.floors
            .into_iter()
            .filter_map(|floor| {
                let floor = self.open(&floor, applied_op);
                (self.confirms(&floor) && !self.waits_on(floor_key(&floor))).then_some(floor)
            })
            .collect()
    }

    /// Keep `report` as the latest start of its voter. Returns whether the
    /// caller starts a drain.
    fn queue(&mut self, report: ReportClusterTransitionRequest) -> bool {
        let Some(key) = start_key(&report) else {
            return false;
        };
        let _: Option<ReportClusterTransitionRequest> = self.pending.insert(key, report);
        if self.drains >= RETENTION_START_DRAINS {
            return false;
        }
        self.drains += 1;
        true
    }

    /// The next start of a drain, of a voter with no report being submitted.
    /// `None` ends that drain. A drain that submits a voter's report takes
    /// the voter's next one after it, so none waits without a drain.
    fn next(&mut self) -> Option<ReportClusterTransitionRequest> {
        let key = self
            .pending
            .keys()
            .find(|key| !self.submitted.contains(key))
            .copied();
        let Some(key) = key else {
            self.drains = self.drains.saturating_sub(1);
            return None;
        };
        let _: bool = self.submitted.insert(key);
        self.pending.remove(&key)
    }

    fn finish(&mut self, report: &ReportClusterTransitionRequest) {
        if let Some(key) = start_key(report) {
            let _: bool = self.submitted.remove(&key);
        }
    }

    fn requeue(&mut self, report: ReportClusterTransitionRequest) {
        let Some(key) = start_key(&report) else {
            return;
        };
        let _: bool = self.submitted.remove(&key);
        let _: &mut ReportClusterTransitionRequest = self.pending.entry(key).or_insert(report);
    }

    fn waits(&self, report: &ReportClusterTransitionRequest) -> bool {
        start_key(report)
            .is_some_and(|key| self.pending.contains_key(&key) || self.submitted.contains(&key))
    }

    /// Whether a report of any voter of the partition incarnation `key` is
    /// queued or being submitted.
    fn waits_on(&self, (namespace, incarnation): (u64, u64)) -> bool {
        let voters = (namespace, incarnation, 0)..=(namespace, incarnation, u8::MAX);
        self.pending.range(voters.clone()).next().is_some()
            || self.submitted.range(voters).next().is_some()
    }

    /// Count `report` as its voter's repeat for the candidate of its
    /// partition, when its voter sent it after it had applied the op that
    /// opened the candidate. A report sent earlier can predate a change of
    /// the voter's history, even when it arrives after the candidate opened.
    fn note(&mut self, report: &ReportClusterTransitionRequest) {
        let ReportClusterTransitionRequest::RetentionStart {
            namespace,
            incarnation,
            configuration_epoch,
            node,
            start_offset,
            metadata_op,
        } = *report
        else {
            return;
        };
        if let Some(candidate) = self.candidates.get_mut(&(namespace, incarnation))
            && candidate.configuration_epoch == configuration_epoch
            && metadata_op >= candidate.opened_at
        {
            let _: Option<u64> = candidate.repeated.insert(node, start_offset);
        }
    }

    /// Open the candidate of `floor` at `applied_op`, or open it again when
    /// it no longer serves the floor. Returns `floor` lowered to the lowest
    /// floor read since the candidate opened, which the candidate keeps.
    fn open(&mut self, floor: &RetentionFloor, applied_op: u64) -> RetentionFloor {
        let frozen_at = self.frozen_at;
        let candidate = self
            .candidates
            .entry(floor_key(floor))
            .or_insert_with(|| FloorCandidate {
                configuration_epoch: floor.configuration_epoch,
                up_to_offset: floor.up_to_offset,
                opened_at: applied_op,
                repeated: BTreeMap::new(),
            });
        if !candidate.serves(floor, frozen_at) {
            candidate.configuration_epoch = floor.configuration_epoch;
            candidate.up_to_offset = floor.up_to_offset;
            candidate.opened_at = applied_op;
            candidate.repeated.clear();
        }
        candidate.up_to_offset = candidate.up_to_offset.min(floor.up_to_offset);
        RetentionFloor {
            up_to_offset: candidate.up_to_offset,
            ..*floor
        }
    }

    /// `floor` lowered to the lowest floor read since its candidate opened,
    /// or `None` when no candidate of its configuration is open.
    fn capped(&self, floor: &RetentionFloor) -> Option<RetentionFloor> {
        self.candidates
            .get(&floor_key(floor))
            .filter(|candidate| candidate.serves(floor, self.frozen_at))
            .map(|candidate| RetentionFloor {
                up_to_offset: candidate.up_to_offset.min(floor.up_to_offset),
                ..*floor
            })
    }

    /// Whether every voter of `floor` repeated a start above it since its
    /// candidate opened.
    fn confirms(&self, floor: &RetentionFloor) -> bool {
        self.candidates
            .get(&floor_key(floor))
            .filter(|candidate| candidate.serves(floor, self.frozen_at))
            .is_some_and(|candidate| {
                floor.members.nodes().iter().all(|node| {
                    candidate
                        .repeated
                        .get(node)
                        .is_some_and(|&start| start > floor.up_to_offset)
                })
            })
    }
}

impl FloorCandidate {
    /// Whether the repeats of this candidate can confirm `floor`: it opened
    /// under the floor's configuration, after the latest op at which a start
    /// of the floor appeared or fell, and after the migration gate last froze
    /// the floors at `frozen_at`.
    fn serves(&self, floor: &RetentionFloor, frozen_at: Option<u64>) -> bool {
        let opened_after_starts = self.opened_at >= floor.starts_since;
        self.configuration_epoch == floor.configuration_epoch
            && opened_after_starts
            && frozen_at.is_none_or(|frozen_at| self.opened_at > frozen_at)
    }
}

const fn start_key(report: &ReportClusterTransitionRequest) -> Option<StartKey> {
    if let ReportClusterTransitionRequest::RetentionStart {
        namespace,
        incarnation,
        node,
        ..
    } = *report
    {
        Some((namespace, incarnation, node))
    } else {
        None
    }
}

pub(crate) const fn floor_key(floor: &RetentionFloor) -> (u64, u64) {
    (floor.namespace.inner(), floor.created_revision)
}

/// A range of `(namespace, incarnation)` keys.
pub(crate) type KeyRange = (Bound<(u64, u64)>, Bound<(u64, u64)>);

/// The `(namespace, incarnation)` keys that a walk from `from` to `next`
/// visited, as a range of the maps keyed by them.
pub(crate) const fn walked_keys(from: (u64, u64), next: Option<(u64, u64)>) -> KeyRange {
    match next {
        Some(next) => (Bound::Included(from), Bound::Excluded(next)),
        None => (Bound::Included(from), Bound::Unbounded),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use consensus::ReplicaSet;

    const VIEW: u32 = 3;

    fn start(namespace: u64, node: u8, start_offset: u64) -> ReportClusterTransitionRequest {
        sent_at(namespace, node, start_offset, 0)
    }

    /// [`start`] from a voter that had applied `metadata_op`.
    fn sent_at(
        namespace: u64,
        node: u8,
        start_offset: u64,
        metadata_op: u64,
    ) -> ReportClusterTransitionRequest {
        ReportClusterTransitionRequest::RetentionStart {
            namespace,
            incarnation: 7,
            configuration_epoch: 0,
            node,
            start_offset,
            metadata_op,
        }
    }

    /// The floor 19 of the incarnation that [`start`] names, which all three
    /// nodes store.
    fn floor(namespace: u64) -> RetentionFloor {
        RetentionFloor {
            namespace: IggyNamespace::from_raw(namespace),
            created_revision: 7,
            configuration_epoch: 0,
            members: ReplicaSet::all(3),
            up_to_offset: 19,
            starts_since: 0,
        }
    }

    /// [`floor`] at `up_to_offset`.
    fn floor_at(namespace: u64, up_to_offset: u64) -> RetentionFloor {
        RetentionFloor {
            up_to_offset,
            ..floor(namespace)
        }
    }

    /// A walk over every reported incarnation that found `floors` ready.
    fn walk(floors: Vec<RetentionFloor>) -> RetentionFloorWalk {
        RetentionFloorWalk {
            floors,
            next: None,
            frozen: false,
        }
    }

    #[test]
    fn given_more_reports_than_drains_when_queueing_should_start_only_the_bounded_drains() {
        let mut queue = RetentionStartQueue::default();
        let namespaces = u64::try_from(RETENTION_START_DRAINS).unwrap() + 4;
        let started = (0..namespaces)
            .filter(|&namespace| queue.queue(start(namespace, 0, 20)))
            .count();
        assert_eq!(started, RETENTION_START_DRAINS);

        let mut drained = Vec::new();
        while let Some(report) = queue.next() {
            queue.finish(&report);
            drained.push(report);
        }
        assert_eq!(drained.len(), usize::try_from(namespaces).unwrap());
        assert_eq!(queue.drains, RETENTION_START_DRAINS - 1);
        for _ in 1..RETENTION_START_DRAINS {
            assert_eq!(queue.next(), None);
        }
        assert_eq!(queue.drains, 0);
        assert!(queue.queue(start(1, 0, 20)), "an idle queue starts a drain");
    }

    #[test]
    fn given_a_queued_start_when_its_voter_reports_again_should_keep_only_the_latest() {
        let mut queue = RetentionStartQueue::default();
        for report in [start(1, 0, 20), start(1, 1, 20), start(1, 0, 30)] {
            let _: bool = queue.queue(report);
        }

        assert_eq!(queue.next(), Some(start(1, 0, 30)));
        assert_eq!(queue.next(), Some(start(1, 1, 20)));
        assert_eq!(queue.next(), None);
    }

    /// A retraction that a drain took while the start it retracts was still
    /// being submitted could commit first, and the start would stay.
    #[test]
    fn given_a_submitted_start_when_its_voter_retracts_it_should_hold_the_retraction_until_the_start_settles()
     {
        let mut queue = RetentionStartQueue::default();
        assert!(queue.queue(start(1, 0, 20)));
        assert_eq!(queue.next(), Some(start(1, 0, 20)));
        assert!(queue.waits(&start(1, 0, 0)));
        assert!(queue.queue(start(1, 0, 0)));

        assert_eq!(queue.next(), None, "one report per voter at a time");
        queue.finish(&start(1, 0, 20));
        assert!(queue.queue(start(1, 1, 20)));
        assert_eq!(queue.next(), Some(start(1, 0, 0)));
        assert_eq!(queue.next(), Some(start(1, 1, 20)));
    }

    #[test]
    fn given_a_refused_start_when_requeuing_should_keep_a_newer_report_of_its_voter() {
        let mut queue = RetentionStartQueue::default();
        let _: bool = queue.queue(start(1, 0, 20));
        let refused = queue.next().unwrap();
        queue.requeue(refused);
        assert_eq!(queue.next(), Some(start(1, 0, 20)));

        let _: bool = queue.queue(start(1, 0, 30));
        queue.requeue(start(1, 0, 20));
        assert_eq!(queue.next(), Some(start(1, 0, 30)));
        assert_eq!(queue.next(), None);
    }

    #[test]
    fn given_a_ready_floor_when_every_voter_repeats_after_it_opened_should_confirm_it() {
        let mut queue = RetentionStartQueue::default();
        for node in 0..3 {
            queue.note(&start(1, node, 20));
        }
        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1)])),
            [],
            "a start noted before the floor opened is no repeat"
        );

        for node in 0..2 {
            queue.note(&start(1, node, 20));
        }
        queue.note(&start(1, 2, 19));
        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1)])),
            [],
            "a repeat at the floor does not confirm it"
        );

        queue.note(&start(1, 2, 25));
        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1)])),
            [floor(1)]
        );
        let _: bool = queue.queue(start(1, 0, 0));
        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1)])),
            [],
            "a queued report of the partition holds its floor"
        );
    }

    #[test]
    fn given_a_new_view_when_walking_should_drop_the_repeats_counted_before() {
        let mut queue = RetentionStartQueue::default();
        let _: Vec<RetentionFloor> =
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1)]));
        for node in 0..3 {
            queue.note(&start(1, node, 20));
        }

        assert_eq!(
            queue.confirmed_floors((VIEW + 1, 0), (0, 0), walk(vec![floor(1)])),
            []
        );
    }

    #[test]
    fn given_a_floor_no_longer_ready_when_its_key_is_walked_should_drop_its_repeats() {
        let mut queue = RetentionStartQueue::default();
        let _: Vec<RetentionFloor> =
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1), floor(5)]));
        for namespace in [1, 5] {
            for node in 0..3 {
                queue.note(&start(namespace, node, 20));
            }
        }

        let part = RetentionFloorWalk {
            floors: Vec::new(),
            next: Some((4, 0)),
            frozen: false,
        };
        assert_eq!(queue.confirmed_floors((VIEW, 0), (0, 0), part), []);

        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1), floor(5)])),
            [floor(5)],
            "only the walked key lost its repeats"
        );
    }

    #[test]
    fn given_a_walk_that_resumes_past_a_candidate_when_its_floors_are_no_longer_ready_should_keep_the_candidate_before_it()
     {
        let mut queue = RetentionStartQueue::default();
        let _: Vec<RetentionFloor> =
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1), floor(5)]));
        for namespace in [1, 5] {
            for node in 0..3 {
                queue.note(&start(namespace, node, 20));
            }
        }

        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (4, 0), walk(Vec::new())),
            []
        );

        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1), floor(5)])),
            [floor(1)],
            "only the keys from where the walk resumed lost their repeats"
        );
    }

    /// A voter can repeat its start, install the history below it from a
    /// peer that still holds it, and lose its retraction. The peers' later
    /// reports then raise the floor over that history, which the repeat
    /// never saw.
    #[test]
    fn given_a_floor_that_rose_after_its_candidate_opened_when_walking_should_confirm_only_the_floor_it_opened_at()
     {
        let mut queue = RetentionStartQueue::default();
        let _: Vec<RetentionFloor> =
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor(1)]));
        for node in 0..3 {
            queue.note(&start(1, node, 50));
        }

        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor_at(1, 49)])),
            [floor(1)]
        );
    }

    #[test]
    fn given_a_floor_that_fell_after_its_candidate_opened_when_it_rises_again_should_stay_at_the_lowest()
     {
        let mut queue = RetentionStartQueue::default();
        let _: Vec<RetentionFloor> =
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor_at(1, 49)]));
        for node in 0..3 {
            queue.note(&start(1, node, 50));
        }
        queue.note(&start(1, 0, 30));
        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor_at(1, 29)])),
            [floor_at(1, 29)]
        );

        queue.note(&start(1, 0, 50));
        assert_eq!(
            queue.confirmed_floors((VIEW, 0), (0, 0), walk(vec![floor_at(1, 49)])),
            [floor_at(1, 29)],
            "a higher floor waits for a new candidate"
        );
    }

    /// A voter can send a start, install earlier history and retract the
    /// start, and its first report can still arrive after the retraction and
    /// after a candidate opened. Only a report sent once its voter applied the
    /// op that opened the candidate counts as a repeat.
    #[test]
    fn given_a_report_sent_before_the_candidate_opened_when_it_arrives_after_should_not_confirm_the_floor()
     {
        const OPENED_AT: u64 = 10;
        let mut queue = RetentionStartQueue::default();
        let _: Vec<RetentionFloor> =
            queue.confirmed_floors((VIEW, OPENED_AT), (0, 0), walk(vec![floor(1)]));
        for node in 0..2 {
            queue.note(&sent_at(1, node, 20, OPENED_AT));
        }

        queue.note(&sent_at(1, 2, 20, OPENED_AT - 1));
        assert_eq!(
            queue.confirmed_floors((VIEW, OPENED_AT), (0, 0), walk(vec![floor(1)])),
            []
        );

        queue.note(&sent_at(1, 2, 20, OPENED_AT));
        assert_eq!(
            queue.confirmed_floors((VIEW, OPENED_AT), (0, 0), walk(vec![floor(1)])),
            [floor(1)]
        );
    }

    /// A start that appeared or fell after the candidate opened, such as the
    /// old start of a voter that a late report recorded again after its
    /// retraction, makes the candidate open again. The repeats counted before
    /// prove nothing about it.
    #[test]
    fn given_a_start_that_appeared_after_the_candidate_opened_when_walking_should_wait_for_new_repeats()
     {
        let mut queue = RetentionStartQueue::default();
        let _: Vec<RetentionFloor> =
            queue.confirmed_floors((VIEW, 10), (0, 0), walk(vec![floor(1)]));
        for node in 0..3 {
            queue.note(&sent_at(1, node, 20, 10));
        }
        let recorded_again = RetentionFloor {
            starts_since: 12,
            ..floor(1)
        };

        assert_eq!(
            queue.confirmed_floors((VIEW, 12), (0, 0), walk(vec![recorded_again])),
            []
        );

        for node in 0..3 {
            queue.note(&sent_at(1, node, 20, 12));
        }
        assert_eq!(
            queue.confirmed_floors((VIEW, 12), (0, 0), walk(vec![recorded_again])),
            [recorded_again]
        );
    }

    /// The export freezes the floors. The freeze drops every confirmation at
    /// once without visiting the candidates, and a floor confirmed before it
    /// waits for new repeats once the gate opens.
    #[test]
    fn given_a_frozen_walk_when_the_gate_opens_again_should_wait_for_new_repeats_without_visiting_the_candidates()
     {
        let mut queue = RetentionStartQueue::default();
        let _: Vec<RetentionFloor> =
            queue.confirmed_floors((VIEW, 10), (0, 0), walk(vec![floor(1), floor(5)]));
        for namespace in [1, 5] {
            for node in 0..3 {
                queue.note(&sent_at(namespace, node, 20, 10));
            }
        }
        let frozen = RetentionFloorWalk {
            floors: Vec::new(),
            next: Some((0, 0)),
            frozen: true,
        };

        assert_eq!(queue.confirmed_floors((VIEW, 11), (0, 0), frozen), []);
        assert_eq!(queue.candidates.len(), 2, "the freeze visits no candidate");

        assert_eq!(
            queue.confirmed_floors((VIEW, 13), (0, 0), walk(vec![floor(1), floor(5)])),
            []
        );
        for node in 0..3 {
            queue.note(&sent_at(1, node, 20, 13));
        }
        assert_eq!(
            queue.confirmed_floors((VIEW, 13), (0, 0), walk(vec![floor(1), floor(5)])),
            [floor(1)]
        );
    }
}
