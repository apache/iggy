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

use crate::shards_table::ShardsTable;
use crate::{IggyShard, MetadataSubmit, RestorableMetadataStm};
use consensus::{
    ConfigurationEpoch, Consensus, GroupConfiguration, LearnerSet, MetadataHandle,
    PartitionsHandle, quorum_replication, quorum_view_change,
};
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::{
    Command, ConsensusHeader, HEADER_SIZE, PrepareHeader, PrepareProgressHeader,
    RoutedRequestHeader,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::stm::cluster::{MovePhase, MoveRecord, node_mask};
use partitions::handover::{AppliedCut, GroupAbandon, GroupCut, HANDOVER_DRAIN_DEADLINE, Handover};
use partitions::{IggyPartition, PartitionIncarnation};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::time::{Duration, Instant};
use tracing::{debug, info, trace, warn};

const HANDOVER_PASS_INTERVAL: Duration = Duration::from_millis(50);
const DRAIN_RETRY_BACKOFF: Duration = Duration::from_millis(500);
const STEP_RESEND_INTERVAL: Duration = Duration::from_millis(500);
/// How far a learner or a retained target may trail the commit point for the
/// drain to begin. The drain stops new writes while they catch up the rest.
const STAGED_LAG_OPS: u64 = 64;
/// On a busy source they may instead trail by what these last passes committed.
/// That is 200 ms of writes, so they catch up well before the drain expires.
const STAGED_LAG_PASSES: usize = 4;
/// Freshness window for checking retained target voters before a cut.
const TARGET_READY_LAG_MAX: Duration = Duration::from_secs(5);
/// A learner that misses the cut can repair from a retained source.
const LEARNER_CUT_WAIT: Duration = Duration::from_secs(10);

/// Each pass rechecks committed state so lost replies and restarts can repeat a step.
#[derive(Debug, Default)]
pub struct Handovers {
    next_pass: Option<Instant>,
    requests: u64,
    store_checks: HashMap<u64, StoreCheck>,
    drain_retry_at: HashMap<IggyNamespace, Instant>,
    sent: HashMap<(u64, Step), Instant>,
    blocked: HashSet<u64>,
    staging: HashSet<IggyNamespace>,
    cut_waits: HashMap<u64, Instant>,
    /// When to warn of a committed cut that no target node holds, `None` once
    /// that is done.
    unheld_cuts: HashMap<u64, Option<Instant>>,
    progress: HashMap<u64, (LearnerProgress, Instant)>,
    /// Commit points of each moving source at its last passes, oldest first.
    commits: HashMap<IggyNamespace, [u64; STAGED_LAG_PASSES + 1]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LearnerProgress {
    copy: PartitionIncarnation,
    epoch: u64,
    view: u32,
    primary: u8,
    applied: u64,
}

type StoreCheckResult = Result<(), PartitionStoreBlocker>;

#[derive(Debug)]
struct StoreCheck {
    copy: PartitionIncarnation,
    epoch: u64,
    last: Option<StoreCheckResult>,
    result: Rc<Cell<Option<(Instant, StoreCheckResult)>>>,
}

impl Handovers {
    fn step_due(&mut self, operation_id: u64, step: Step, now: Instant) -> bool {
        let elapsed = self
            .sent
            .get(&(operation_id, step))
            .map(|sent| now.saturating_duration_since(*sent));
        let due = elapsed.is_none_or(|elapsed| elapsed >= STEP_RESEND_INTERVAL);
        trace!(
            target: "iggy.placement",
            operation_id,
            ?step,
            due,
            since_last_attempt_ms = ?elapsed.map(|duration| duration.as_millis()),
            "Partition handover step"
        );
        if due {
            let _: Option<Instant> = self.sent.insert((operation_id, step), now);
        }
        due
    }

    fn poll_store_check(
        &mut self,
        operation: u64,
        copy: PartitionIncarnation,
        epoch: u64,
        now: Instant,
        start_probe: impl FnOnce(Rc<Cell<Option<(Instant, StoreCheckResult)>>>),
    ) -> Option<StoreCheckResult> {
        let mut last = None;
        if let Some(check) = self.store_checks.get(&operation)
            && check.copy == copy
            && check.epoch == epoch
        {
            match check.result.get() {
                None => return check.last,
                Some((ended, ready))
                    if now.saturating_duration_since(ended) < STEP_RESEND_INTERVAL =>
                {
                    return Some(ready);
                }
                Some((_, ready)) => {
                    last = Some(ready);
                }
            }
        }
        let result = Rc::new(Cell::new(None));
        let _: Option<StoreCheck> = self.store_checks.insert(
            operation,
            StoreCheck {
                copy,
                epoch,
                last,
                result: Rc::clone(&result),
            },
        );
        start_probe(result);
        last
    }

    fn store_check<B: MessageBus + Clone + 'static, SB: SuperblockStore>(
        &mut self,
        operation: u64,
        partition: &IggyPartition<B, SB>,
        now: Instant,
    ) -> Option<StoreCheckResult> {
        let copy = partition.incarnation();
        let epoch = partition.consensus().configuration_epoch();
        self.poll_store_check(operation, copy, epoch, now, |result| {
            let probe = partition.handover_store_check();
            let bus = partition.consensus().message_bus().clone();
            partition.consensus().message_bus().spawn(async move {
                let ready = probe.await;
                result.set(Some((bus.monotonic_now(), ready)));
            });
        })
    }

    fn check_move_store<B: MessageBus + Clone + 'static, SB: SuperblockStore>(
        &mut self,
        record: &MoveRecord,
        partition: &IggyPartition<B, SB>,
        verified: bool,
        now: Instant,
    ) -> Option<HandoverAction> {
        let node = partition.consensus().node_id();
        let status = if verified {
            self.store_check(record.operation_id, partition, now)
        } else {
            Some(Err(PartitionStoreBlocker::UnverifiedRoot))
        };
        let Some(status) = status else {
            return Some(HandoverAction::Idle);
        };
        let blocker = status.err();
        if record.store_checks.get(&node) != Some(&blocker) {
            let report = ReportClusterTransitionRequest::PartitionStoreChecked {
                operation_id: record.operation_id,
                expected_revision: record.updated_op,
                node,
                blocker,
            };
            return Some(report_once(self, record, Step::StoreCheck, now, report));
        }
        let targets_ready = record
            .target
            .members
            .iter()
            .all(|member| record.store_checks.get(member) == Some(&None));
        (blocker.is_some() || !targets_ready).then_some(HandoverAction::Idle)
    }

    const fn next_request(&mut self) -> u64 {
        self.requests = self.requests.wrapping_add(1);
        self.requests
    }

    fn retain(&mut self, moves: &[MoveRecord]) {
        let active = |operation_id: u64| {
            moves
                .iter()
                .any(|record| record.operation_id == operation_id)
        };
        let namespaces: HashSet<u64> = moves.iter().map(|record| record.namespace).collect();
        self.sent
            .retain(|(operation_id, _), _| active(*operation_id));
        self.store_checks
            .retain(|operation_id, _| active(*operation_id));
        self.blocked.retain(|operation_id| active(*operation_id));
        self.cut_waits
            .retain(|operation_id, _| active(*operation_id));
        self.unheld_cuts
            .retain(|operation_id, _| active(*operation_id));
        self.progress.retain(|group, _| namespaces.contains(group));
        self.drain_retry_at
            .retain(|namespace, _| namespaces.contains(&namespace.inner()));
        self.commits
            .retain(|namespace, _| namespaces.contains(&namespace.inner()));
    }

    fn note_commit(&mut self, namespace: IggyNamespace, commit: u64) {
        let commits = self
            .commits
            .entry(namespace)
            .or_insert([commit; STAGED_LAG_PASSES + 1]);
        commits.rotate_left(1);
        commits[STAGED_LAG_PASSES] = commit;
    }

    /// The lag at which a drain may begin. A busy source commits more than
    /// [`STAGED_LAG_OPS`] before any confirmation arrives, so a fixed number of
    /// ops would keep its move staging for as long as the writes last.
    fn drain_lag(&self, namespace: IggyNamespace) -> u64 {
        self.commits
            .get(&namespace)
            .map_or(STAGED_LAG_OPS, |commits| {
                STAGED_LAG_OPS.max(commits[STAGED_LAG_PASSES].saturating_sub(commits[0]))
            })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Step {
    StoreCheck,
    Staged,
    Cut,
    CutReport,
    Abandon,
    AbandonReport,
    Confirm,
    Witness,
}

/// Partition borrows end before dispatch can wake another task.
enum HandoverAction {
    Idle,
    Repair(IggyNamespace),
    Submit(Message<RoutedRequestHeader>),
    Report(ReportClusterTransitionRequest),
}

impl<B: MessageBus, MJ, S, M, T, SB: SuperblockStore> IggyShard<B, MJ, S, M, T, SB> {
    pub(super) async fn confirm_staged_history(&self, partition: &IggyPartition<B, SB>) {
        let Some(applied) = partition.durable_applied_op() else {
            return;
        };
        let consensus = partition.consensus();
        let progress = LearnerProgress {
            copy: partition.incarnation(),
            epoch: consensus.configuration_epoch(),
            view: consensus.view(),
            primary: consensus.primary_node(consensus.view()),
            applied,
        };
        self.send_learner_progress(partition, progress).await;
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "a progress header is 256 bytes"
    )]
    async fn send_learner_progress(
        &self,
        partition: &IggyPartition<B, SB>,
        progress: LearnerProgress,
    ) {
        let consensus = partition.consensus();
        let group = consensus.group();
        let now = self.bus.monotonic_now();
        if self
            .handovers
            .borrow()
            .progress
            .get(&group)
            .is_some_and(|(last, at)| {
                *last == progress && now.saturating_duration_since(*at) < STEP_RESEND_INTERVAL
            })
        {
            return;
        }
        let reply = Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
            |_, reply: &mut PrepareProgressHeader| {
                reply.command = Command::PrepareProgress;
                reply.size = HEADER_SIZE as u32;
                reply.cluster = consensus.cluster();
                reply.group = group;
                reply.view = progress.view;
                reply.replica = u8::MAX;
                reply.partition_incarnation = consensus.partition_incarnation();
                reply.configuration_epoch = progress.epoch;
                reply.kind = PrepareProgressHeader::REPLY;
                reply.ready = 1;
                reply.held_op = progress.applied;
                reply.received_op = progress.applied;
                reply.seal();
            },
        );
        // The source primary's member index can name a different node after entry.
        if self
            .bus
            .send_to_replica(progress.primary, reply.into_generic().into_frozen())
            .await
            .is_ok()
        {
            let _previous = self
                .handovers
                .borrow_mut()
                .progress
                .insert(group, (progress, now));
        }
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + Clone + 'static,
    MJ: JournalHandle,
    <MJ as JournalHandle>::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    M: RestorableMetadataStm,
    T: ShardsTable,
    SB: SuperblockStore,
{
    pub(crate) async fn drive_handovers(&self) {
        let now = self.bus.monotonic_now();
        if self.handovers.borrow().next_pass.is_some_and(|at| now < at) {
            return;
        }
        self.handovers.borrow_mut().next_pass = Some(now + HANDOVER_PASS_INTERVAL);
        let moves = self.plane.metadata().mux_stm.streams().active_moves();
        self.handovers.borrow_mut().retain(&moves);
        self.release_finished_learners(&moves);
        for record in moves {
            self.stage_learners(&record).await;
            let action = self.handover_action(&record, now);
            match action {
                HandoverAction::Idle => {}
                HandoverAction::Repair(namespace) => {
                    if let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) {
                        let consensus = partition.consensus();
                        let primary = consensus.primary_index(consensus.view());
                        let _: bool = self
                            .maybe_request_partition_repair(partition, primary)
                            .await;
                    }
                }
                HandoverAction::Report(report) => {
                    self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
                }
                HandoverAction::Submit(request) => {
                    let (reply, _unread) = crate::channel(1);
                    self.dispatch_partition_submit(request, reply, None, None)
                        .await;
                }
            }
        }
    }

    async fn stage_learners(&self, record: &MoveRecord) {
        let namespace = IggyNamespace::from_raw(record.namespace);
        let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
            return;
        };
        let consensus = partition.consensus();
        if partition.created_revision() != record.partition_incarnation {
            return;
        }
        if consensus.configuration_epoch() == record.target.epoch {
            // A successful send can still be lost. Retry the last source
            // confirmation until metadata reports target confirmation.
            if let MovePhase::CutCommitted { cut_op, .. } = record.phase {
                let last = self
                    .handovers
                    .borrow()
                    .progress
                    .get(&record.namespace)
                    .copied();
                if let Some((progress, _)) = last
                    && progress.copy == partition.incarnation()
                    && progress.epoch == record.source.epoch
                    && progress.applied == cut_op
                {
                    self.send_learner_progress(partition, progress).await;
                }
            }
            return;
        }
        if consensus.configuration_epoch() != record.source.epoch {
            return;
        }
        if consensus.is_learner() {
            self.confirm_staged_history(partition).await;
            return;
        }
        let Some(learners) = GroupConfiguration::try_from(&record.target)
            .ok()
            .and_then(|target| LearnerSet::incoming(&consensus.members(), &target).ok())
        else {
            return;
        };
        {
            let mut handovers = self.handovers.borrow_mut();
            let _: bool = handovers.staging.insert(namespace);
            handovers.note_commit(namespace, consensus.commit_min());
        }
        if *consensus.learners() == learners {
            return;
        }
        partition.retain_staged(|node| learners.learner(node).is_some());
        let staged = learners.learners().len();
        if staged > 0 {
            partition.log.journal().inner.set_repair_retention(true);
        }
        match consensus.register_learners(learners) {
            Ok(()) => info!(
                operation_id = record.operation_id,
                namespace_raw = namespace.inner(),
                "Partition {} stages {staged} incoming nodes for move {}.",
                namespace.inner(),
                record.operation_id
            ),
            Err(error) => warn!(
                operation_id = record.operation_id,
                namespace_raw = namespace.inner(),
                %error,
                "Partition {} cannot stage the incoming nodes of move {}.",
                namespace.inner(),
                record.operation_id
            ),
        }
    }

    fn release_finished_learners(&self, moves: &[MoveRecord]) {
        let finished: Vec<IggyNamespace> = {
            let mut handovers = self.handovers.borrow_mut();
            let finished = handovers
                .staging
                .iter()
                .filter(|namespace| {
                    !moves
                        .iter()
                        .any(|record| record.namespace == namespace.inner())
                })
                .copied()
                .collect();
            handovers.staging.retain(|namespace| {
                moves
                    .iter()
                    .any(|record| record.namespace == namespace.inner())
            });
            finished
        };
        for namespace in finished {
            let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
                continue;
            };
            let consensus = partition.consensus();
            if consensus.is_learner() || consensus.learners().is_empty() {
                continue;
            }
            partition.retain_staged(|_| false);
            if consensus.replica_count() == 1 && partition.has_partition_dir() {
                partition.log.journal().inner.set_repair_retention(false);
            }
            if let Err(error) = consensus.register_learners(LearnerSet::default()) {
                warn!(
                    namespace_raw = namespace.inner(),
                    %error,
                    "Partition {} cannot drop the learners of its finished move.",
                    namespace.inner()
                );
            }
        }
    }

    fn handover_action(&self, record: &MoveRecord, now: Instant) -> HandoverAction {
        let namespace = IggyNamespace::from_raw(record.namespace);
        let Some(partition) = self.plane.partitions().get_mut_by_ns(&namespace) else {
            return HandoverAction::Idle;
        };
        if partition.created_revision() != record.partition_incarnation {
            return HandoverAction::Idle;
        }
        let mut handovers = self.handovers.borrow_mut();
        let installed = partition.consensus().configuration_epoch();
        trace_handover(record, partition);
        // A committed or already-journaled cut takes precedence over store,
        // membership, staging, and cancellation checks so committed decisions
        // always report and prepared cuts resolve before reopening.
        if resolves_cut_first(
            &record.phase,
            installed == record.source.epoch,
            partition.consensus().is_learner(),
        ) {
            if let Some(report) = cut_report(record, partition) {
                partition.end_handover_drain();
                if !target_keeps_cut(record, partition) {
                    // Writes wait for the report, so the voters that stay must
                    // not wait for a heartbeat to learn that the cut committed.
                    partition.consensus().request_eager_commit();
                    warn_of_unheld_cut(&mut handovers, record, partition, now);
                    return HandoverAction::Idle;
                }
                return report_once(&mut handovers, record, Step::CutReport, now, report);
            }
            if partition.open_cut().is_some() {
                return HandoverAction::Idle;
            }
        }
        if record.phase == MovePhase::Cancelling {
            return drive_cancellation(&mut handovers, record, partition, now);
        }
        if store_gates(&record.phase) && (partition.is_tiered() || partition.keeps_long_term_log())
        {
            let verified = self
                .plane
                .metadata()
                .applied_frontier()
                .store_identity_verified();
            if let Some(action) = handovers.check_move_store(record, partition, verified, now) {
                if partition.handover_drain_deadline().is_some() {
                    partition.end_handover_drain();
                    let _: Option<Instant> = handovers
                        .drain_retry_at
                        .insert(namespace, now + DRAIN_RETRY_BACKOFF);
                }
                return action;
            }
        }
        match record.phase {
            // A learner copies the source and takes no step until the cut.
            MovePhase::Staging if partition.consensus().is_learner() => HandoverAction::Idle,
            MovePhase::Staging if installed == record.source.epoch => {
                let target_eligibility = self
                    .plane
                    .metadata()
                    .mux_stm
                    .streams()
                    .read(|streams| target_membership_blocker(&streams.cluster, record));
                drive_cut(
                    &mut handovers,
                    record,
                    namespace,
                    partition,
                    target_eligibility,
                    now,
                )
            }
            MovePhase::CutCommitted {
                cut_op,
                cut_checksum,
                target_view,
                ..
            }
            | MovePhase::Confirmed {
                cut_op,
                cut_checksum,
                target_view,
                ..
            } => {
                let action = drive_post_cut(
                    &mut handovers,
                    record,
                    namespace,
                    partition,
                    installed,
                    (cut_op, cut_checksum, target_view),
                    now,
                );
                if partition.consensus().configuration_epoch() != installed {
                    self.drop_transfers_for(namespace.inner());
                }
                action
            }
            MovePhase::Staging
            | MovePhase::Cancelling
            | MovePhase::Completed
            | MovePhase::Abandoned => {
                partition.end_handover_drain();
                HandoverAction::Idle
            }
        }
    }
}

fn drive_post_cut<B: MessageBus + Clone, SB: SuperblockStore>(
    handovers: &mut Handovers,
    record: &MoveRecord,
    namespace: IggyNamespace,
    partition: &mut IggyPartition<B, SB>,
    installed: u64,
    (cut_op, cut_checksum, target_view): (u64, u128, u32),
    now: Instant,
) -> HandoverAction {
    if (installed != record.source.epoch && installed != record.target.epoch)
        || !record
            .target
            .members
            .contains(&partition.consensus().node_id())
    {
        return HandoverAction::Idle;
    }
    // A restarted target can replay the cut prepare without the heartbeat
    // that committed it. Metadata proves the same cut in either epoch.
    if partition.consensus().commit_min() < cut_op {
        return if partition.commit_through_cut(cut_op, cut_checksum) {
            HandoverAction::Repair(namespace)
        } else {
            HandoverAction::Idle
        };
    }
    if installed == record.source.epoch {
        if partition.consensus().is_learner() && partition.durable_applied_op() != Some(cut_op) {
            return HandoverAction::Idle;
        }
        if matches!(record.phase, MovePhase::Confirmed { .. })
            || learners_hold_cut(handovers, record, partition, now)
        {
            enter_target(
                record,
                namespace,
                partition,
                cut_op,
                cut_checksum,
                target_view,
            );
        }
        return HandoverAction::Idle;
    }
    if let Some(witness) = witness_report(record, partition) {
        return report_once(handovers, record, Step::Witness, now, witness);
    }
    if matches!(record.phase, MovePhase::CutCommitted { .. }) {
        return confirm(handovers, record, partition, now);
    }
    HandoverAction::Idle
}

fn drive_cancellation<B: MessageBus, SB: SuperblockStore>(
    handovers: &mut Handovers,
    record: &MoveRecord,
    partition: &mut IggyPartition<B, SB>,
    now: Instant,
) -> HandoverAction {
    partition.end_handover_drain();
    if partition.consensus().configuration_epoch() != record.source.epoch
        || partition.consensus().is_learner()
    {
        return HandoverAction::Idle;
    }
    let abandon = GroupAbandon {
        authorized_op: record.operation_id,
        source_epoch: ConfigurationEpoch::from(record.source.epoch),
        namespace: record.namespace,
        incarnation: record.partition_incarnation,
        target_digest: consensus::metadata_target_digest(
            record.target.epoch,
            &record.target.members,
            &record.target.incarnations,
            record.primary_node,
        ),
    };
    if let Some(applied) = partition
        .handover()
        .and_then(|state| state.abandoned_move(record.operation_id))
    {
        if applied.abandon != abandon || applied.checksum == 0 {
            return HandoverAction::Idle;
        }
        let report = ReportClusterTransitionRequest::MoveAbandoned {
            operation_id: record.operation_id,
            namespace: record.namespace,
            partition_incarnation: record.partition_incarnation,
            source_epoch: record.source.epoch,
            abandon_op: applied.op,
            abandon_checksum: applied.checksum,
        };
        return report_once(handovers, record, Step::AbandonReport, now, report);
    }
    let consensus = partition.consensus();
    if !consensus.is_primary() || !consensus.is_normal() {
        return HandoverAction::Idle;
    }
    if !handovers.step_due(record.operation_id, Step::Abandon, now) {
        return HandoverAction::Idle;
    }
    let request_id = handovers.next_request();
    match partition.abandon_request(&abandon, request_id) {
        Ok(request) => HandoverAction::Submit(request),
        Err(error) => {
            warn!(
                operation_id = record.operation_id,
                namespace_raw = record.namespace,
                %error,
                "Partition {} cannot encode the abandonment of move {}.",
                record.namespace,
                record.operation_id
            );
            HandoverAction::Idle
        }
    }
}

fn trace_handover<B: MessageBus, SB: SuperblockStore>(
    record: &MoveRecord,
    partition: &IggyPartition<B, SB>,
) {
    let consensus = partition.consensus();
    trace!(
        target: "iggy.placement",
        operation_id = record.operation_id,
        namespace_raw = record.namespace,
        updated_op = record.updated_op,
        node = consensus.node_id(),
        epoch = consensus.configuration_epoch(),
        view = consensus.view(),
        primary = consensus.is_primary(),
        learner = consensus.is_learner(),
        status = ?consensus.status(),
        transfer = ?consensus.state_transfer_stage(),
        commit_min = consensus.commit_min(),
        commit_max = consensus.commit_max(),
        draining = partition.handover_drain_deadline().is_some(),
        drained = partition.handover_drained(),
        "Partition handover state"
    );
}

fn drive_cut<B, SB>(
    handovers: &mut Handovers,
    record: &MoveRecord,
    namespace: IggyNamespace,
    partition: &mut IggyPartition<B, SB>,
    membership_blocker: Option<&'static str>,
    now: Instant,
) -> HandoverAction
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    if !consensus.is_primary() || !consensus.is_normal() {
        partition.end_handover_drain();
        return HandoverAction::Idle;
    }
    let Some(cut) = group_cut(record) else {
        if handovers.blocked.insert(record.operation_id) {
            warn!(
                operation_id = record.operation_id,
                namespace_raw = namespace.inner(),
                "Move {} names a target configuration no group can run.",
                record.operation_id
            );
        }
        return HandoverAction::Idle;
    };
    let drain_lag = handovers.drain_lag(namespace);
    let staged = |node, lag| {
        partition.learner_staged(node, lag) && consensus.message_bus().replica_is_up(node)
    };
    if let Some(report) = staged_report(record, |node| staged(node, drain_lag)) {
        if partition
            .handover_drain_deadline()
            .is_some_and(|deadline| now >= deadline)
        {
            expire_handover_drain(handovers, record, namespace, partition, now);
        }
        return report_once(handovers, record, Step::Staged, now, report);
    }
    let (blocker, drained) =
        retained_cut_readiness(record, partition, membership_blocker, drain_lag, staged);
    if blocker.is_none() {
        let _: bool = handovers.blocked.remove(&record.operation_id);
    } else if membership_blocker.is_some() && partition.handover_drain_deadline().is_some() {
        // Structural membership blockers cannot clear by holding writes; reopen
        // admission with retry backoff while lag blockers keep draining until expiry.
        partition.end_handover_drain();
        let _: Option<Instant> = handovers
            .drain_retry_at
            .insert(namespace, now + DRAIN_RETRY_BACKOFF);
    }
    let deadline = partition.handover_drain_deadline();
    match drain_step(blocker.is_none(), deadline, drained, now) {
        DrainStep::Wait => {
            if let Some(blocker) = blocker
                && handovers.blocked.insert(record.operation_id)
            {
                warn!(
                    operation_id = record.operation_id,
                    namespace_raw = namespace.inner(),
                    "Move {} of partition {} waits: {blocker}.",
                    record.operation_id,
                    namespace.inner()
                );
            }
            return HandoverAction::Idle;
        }
        DrainStep::Begin => {
            if handovers
                .drain_retry_at
                .get(&namespace)
                .is_some_and(|retry_at| now < *retry_at)
            {
                return HandoverAction::Idle;
            }
            partition.begin_handover_drain(now + HANDOVER_DRAIN_DEADLINE);
            info!(
                operation_id = record.operation_id,
                namespace_raw = namespace.inner(),
                "Partition {} drains for move {}.",
                namespace.inner(),
                record.operation_id
            );
            return HandoverAction::Idle;
        }
        DrainStep::Expire => {
            expire_handover_drain(handovers, record, namespace, partition, now);
            return HandoverAction::Idle;
        }
        DrainStep::Hold => return HandoverAction::Idle,
        DrainStep::Cut => {}
    }
    propose_cut(handovers, record, partition, &cut, now)
}

fn expire_handover_drain<B: MessageBus, SB: SuperblockStore>(
    handovers: &mut Handovers,
    record: &MoveRecord,
    namespace: IggyNamespace,
    partition: &mut IggyPartition<B, SB>,
    now: Instant,
) {
    partition.end_handover_drain();
    let _: Option<Instant> = handovers
        .drain_retry_at
        .insert(namespace, now + DRAIN_RETRY_BACKOFF);
    debug!(
        operation_id = record.operation_id,
        namespace_raw = namespace.inner(),
        "Partition {} did not drain in time for move {}, admission reopens.",
        namespace.inner(),
        record.operation_id
    );
}

fn retained_cut_readiness<B: MessageBus, SB: SuperblockStore>(
    record: &MoveRecord,
    partition: &IggyPartition<B, SB>,
    membership_blocker: Option<&'static str>,
    drain_lag: u64,
    staged: impl Fn(u8, u64) -> bool,
) -> (Option<&'static str>, bool) {
    let consensus = partition.consensus();
    let blocker = membership_blocker.or_else(|| {
        let ready_retained = consensus
            .confirmed_nodes_holding(
                consensus.commit_min().saturating_sub(drain_lag),
                TARGET_READY_LAG_MAX,
            )
            .unwrap_or(0);
        cut_blocker_with_readiness(
            record,
            |node| staged(node, drain_lag),
            |node| ready_retained & node_mask(&[node]) != 0,
        )
    });
    // The cut follows the drained commit point, so the designated target
    // primary and a target quorum must be ready (retained members holding
    // `commit_min` in this view and incoming members staged); any trailing
    // retained member catches up or rebuilds in the target.
    let drained = partition.handover_drained() && {
        let holding = consensus
            .confirmed_nodes_holding(consensus.commit_min(), TARGET_READY_LAG_MAX)
            .unwrap_or(0);
        cut_blocker_with_readiness(
            record,
            |node| staged(node, STAGED_LAG_OPS),
            |node| holding & node_mask(&[node]) != 0,
        )
        .is_none()
    };
    (blocker, drained)
}

fn propose_cut<B: MessageBus, SB: SuperblockStore>(
    handovers: &mut Handovers,
    record: &MoveRecord,
    partition: &IggyPartition<B, SB>,
    cut: &GroupCut,
    now: Instant,
) -> HandoverAction {
    if !handovers.step_due(record.operation_id, Step::Cut, now) {
        return HandoverAction::Idle;
    }
    let request = handovers.next_request();
    match partition.cut_request(cut, request) {
        Ok(request) => HandoverAction::Submit(request),
        Err(error) => {
            warn!(
                operation_id = record.operation_id,
                namespace_raw = record.namespace,
                %error,
                "The cut of move {} cannot be encoded.",
                record.operation_id
            );
            HandoverAction::Idle
        }
    }
}

/// The metadata commitment must match the cut in this copy's history.
fn enter_target<B, SB>(
    record: &MoveRecord,
    namespace: IggyNamespace,
    partition: &mut IggyPartition<B, SB>,
    cut_op: u64,
    cut_checksum: u128,
    target_view: u32,
) where
    B: MessageBus + Clone,
    SB: SuperblockStore,
{
    let node = partition.consensus().node_id();
    let Some((applied, checksum, _)) = partition.committed_cut() else {
        return;
    };
    if applied.cut.authorized_op != record.operation_id
        || applied.op != cut_op
        || checksum != cut_checksum
        || Some(applied.cut) != group_cut(record)
    {
        return;
    }
    match partition.enter_cut_target(target_view) {
        Ok(cut) => info!(
            operation_id = record.operation_id,
            namespace_raw = namespace.inner(),
            node,
            "Node {node} entered epoch {} of partition {} at view {target_view}.",
            cut.target.epoch(),
            namespace.inner()
        ),
        Err(error) => debug!(
            operation_id = record.operation_id,
            namespace_raw = namespace.inner(),
            %error,
            "Node {node} cannot enter the target of move {} yet.",
            record.operation_id
        ),
    }
}

/// Any later target primary can confirm if the designated primary loses its view.
fn confirm<B, SB>(
    handovers: &mut Handovers,
    record: &MoveRecord,
    partition: &IggyPartition<B, SB>,
    now: Instant,
) -> HandoverAction
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    if !consensus.is_primary() || !consensus.is_normal() || !partition.handover_drained() {
        return HandoverAction::Idle;
    }
    let Some(open) = partition.handover().and_then(Handover::open_cut) else {
        return HandoverAction::Idle;
    };
    if open.cut.authorized_op != record.operation_id
        || !handovers.step_due(record.operation_id, Step::Confirm, now)
    {
        return HandoverAction::Idle;
    }
    let request = handovers.next_request();
    partition
        .confirm_request(&open.cut, request)
        .map_or(HandoverAction::Idle, HandoverAction::Submit)
}

fn cut_report<B, SB>(
    record: &MoveRecord,
    partition: &IggyPartition<B, SB>,
) -> Option<ReportClusterTransitionRequest>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let _: AppliedCut = partition.handover().and_then(Handover::open_cut)?;
    let (applied, checksum, view) = partition.committed_cut()?;
    (Some(applied.cut) == group_cut(record)).then_some(
        ReportClusterTransitionRequest::CutCommitted {
            operation_id: record.operation_id,
            namespace: record.namespace,
            partition_incarnation: record.partition_incarnation,
            source_epoch: record.source.epoch,
            cut_op: applied.op,
            cut_checksum: checksum,
            cut_view: view,
        },
    )
}

/// A recorded cut starts the target, so a target copy must keep it across a
/// restart. An ack from a voter that stays proves that. When the voters that
/// leave can commit the cut alone, the report waits until a voter that stays
/// holds the cut on disk or a learner confirms it to the source primary.
fn target_keeps_cut<B, SB>(record: &MoveRecord, partition: &IggyPartition<B, SB>) -> bool
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    !record.cut_can_miss_retained_voters()
        || (record.target.members.contains(&consensus.node_id())
            && partition.cut_survives_restart())
        || consensus
            .learners()
            .learners()
            .iter()
            .any(|learner| partition.learner_staged(learner.node, 0))
}

/// The source serves nothing during this wait, and metadata shows the move in
/// staging without a cut. Only this log names the nodes that can end it.
fn warn_of_unheld_cut<B: MessageBus, SB: SuperblockStore>(
    handovers: &mut Handovers,
    record: &MoveRecord,
    partition: &IggyPartition<B, SB>,
    now: Instant,
) {
    // Only a primary hears which target nodes hold the cut.
    let consensus = partition.consensus();
    if !consensus.is_primary() || !consensus.is_normal() {
        return;
    }
    let warn_at = handovers
        .unheld_cuts
        .entry(record.operation_id)
        .or_insert(Some(now + LEARNER_CUT_WAIT));
    if warn_at.take_if(|warn_at| now >= *warn_at).is_some() {
        warn!(
            operation_id = record.operation_id,
            namespace_raw = record.namespace,
            target_nodes = ?record.target.members,
            "Partition {} serves no reads or writes, because no target node of move {} holds its \
             cut. Restore one of the nodes {:?}.",
            record.namespace,
            record.operation_id,
            record.target.members
        );
    }
}

/// Each member witnesses only its own copy.
fn witness_report<B, SB>(
    record: &MoveRecord,
    partition: &IggyPartition<B, SB>,
) -> Option<ReportClusterTransitionRequest>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let confirmed = partition.witnessed_cut()?;
    let node = partition.consensus().node_id();
    let witness = node_mask(&[node]);
    if confirmed.cut.authorized_op != record.operation_id || record.acked_nodes & witness != 0 {
        return None;
    }
    Some(ReportClusterTransitionRequest::Confirmed {
        operation_id: record.operation_id,
        namespace: record.namespace,
        partition_incarnation: record.partition_incarnation,
        target_epoch: record.target.epoch,
        confirm_op: confirmed.op.checked_add(1)?,
        acked_nodes: witness,
    })
}

/// Whether a source copy settles its committed or prepared cut before any
/// store, membership or cancellation check can hold the pass.
const fn resolves_cut_first(phase: &MovePhase, source_epoch: bool, learner: bool) -> bool {
    matches!(phase, MovePhase::Staging | MovePhase::Cancelling) && source_epoch && !learner
}

/// Only the cut needs the store. After it the source is sealed, so entry never waits on it.
const fn store_gates(phase: &MovePhase) -> bool {
    matches!(phase, MovePhase::Staging)
}

fn report_once(
    handovers: &mut Handovers,
    record: &MoveRecord,
    step: Step,
    now: Instant,
    report: ReportClusterTransitionRequest,
) -> HandoverAction {
    if handovers.step_due(record.operation_id, step, now) {
        HandoverAction::Report(report)
    } else {
        HandoverAction::Idle
    }
}

pub fn group_cut(record: &MoveRecord) -> Option<GroupCut> {
    let target = GroupConfiguration::try_from(&record.target).ok()?;
    let designated = record
        .target
        .members
        .iter()
        .position(|member| *member == record.primary_node)?;
    Some(GroupCut {
        authorized_op: record.operation_id,
        source_epoch: ConfigurationEpoch::from(record.source.epoch),
        target,
        designated: u8::try_from(designated).ok()?,
    })
}

/// What a pass does about the source's drain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DrainStep {
    /// The learners lag, so writes stay open.
    Wait,
    Begin,
    /// The drain outlived its deadline, so writes reopen.
    Expire,
    /// The drain waits for the pipeline and the learners until its deadline.
    Hold,
    Cut,
}

/// A begun drain ends only at its deadline: a learner the drained pipeline
/// passed catches up while writes stay stopped.
fn drain_step(staged: bool, deadline: Option<Instant>, drained: bool, now: Instant) -> DrainStep {
    match deadline {
        None if staged => DrainStep::Begin,
        None => DrainStep::Wait,
        Some(deadline) if now >= deadline => DrainStep::Expire,
        Some(_) if staged && drained => DrainStep::Cut,
        Some(_) => DrainStep::Hold,
    }
}

/// Check committed metadata membership and disk identity for every target node.
fn target_membership_blocker(
    cluster: &metadata::stm::cluster::ClusterState,
    record: &MoveRecord,
) -> Option<&'static str> {
    if record.target.members.len() != record.target.incarnations.len() {
        return Some("the target configuration is missing disk identities");
    }
    for (&node, &expected) in record
        .target
        .members
        .iter()
        .zip(&record.target.incarnations)
    {
        if let Err(reason) = cluster.target_voter_eligible(node, expected) {
            return Some(reason);
        }
    }
    None
}

/// The designated primary must stage before the target can start, and enough
/// target members must be freshly ready to commit and elect in the target.
fn cut_blocker_with_readiness(
    record: &MoveRecord,
    staged: impl Fn(u8) -> bool,
    retained_ready: impl Fn(u8) -> bool,
) -> Option<&'static str> {
    let holds_history = |node: u8| record.source.members.contains(&node) || staged(node);
    if !holds_history(record.primary_node) {
        return Some("the first target primary has not staged the history yet");
    }
    if !record
        .target
        .members
        .iter()
        .all(|member| holds_history(*member))
    {
        return Some("an incoming target member has not staged the history yet");
    }
    let target_ready = |node: u8| {
        if record.source.members.contains(&node) {
            retained_ready(node)
        } else {
            staged(node)
        }
    };
    if !target_ready(record.primary_node) {
        return Some("the first target primary is not freshly ready in the current view");
    }
    let Ok(target_len) = u8::try_from(record.target.members.len()) else {
        return Some("the target configuration exceeds maximum group size");
    };
    let required = quorum_replication(target_len).max(quorum_view_change(target_len));
    let ready_count = record
        .target
        .members
        .iter()
        .filter(|member| target_ready(**member))
        .count();
    if ready_count < required {
        return Some("fewer target members are freshly ready than required to commit and elect");
    }
    None
}

#[cfg(test)]
fn cut_blocker(record: &MoveRecord, staged: impl Fn(u8) -> bool) -> Option<&'static str> {
    cut_blocker_with_readiness(record, staged, |_| true)
}

fn staged_report(
    record: &MoveRecord,
    staged: impl Fn(u8) -> bool,
) -> Option<ReportClusterTransitionRequest> {
    let incoming = record.incoming_nodes();
    let staged_nodes = (0..32u8)
        .filter(|node| incoming & (1 << node) != 0 && staged(*node))
        .fold(0, |mask, node| mask | 1 << node);
    (staged_nodes != record.staged_nodes).then_some(ReportClusterTransitionRequest::Staged {
        operation_id: record.operation_id,
        namespace: record.namespace,
        partition_incarnation: record.partition_incarnation,
        source_epoch: record.source.epoch,
        staged_nodes,
    })
}

/// Learners that miss the primary's cut may still repair from a retained source.
fn learners_hold_cut<B, SB>(
    handovers: &mut Handovers,
    record: &MoveRecord,
    partition: &IggyPartition<B, SB>,
    now: Instant,
) -> bool
where
    B: MessageBus,
    SB: SuperblockStore,
{
    let consensus = partition.consensus();
    let held = if consensus.is_learner() {
        handovers
            .progress
            .get(&record.namespace)
            .is_some_and(|(progress, _)| {
                progress.copy == partition.incarnation()
                    && progress.epoch == record.source.epoch
                    && progress.view == consensus.view()
                    && progress.applied == consensus.commit_min()
            })
    } else {
        !consensus.is_primary()
            || consensus
                .learners()
                .learners()
                .iter()
                .all(|learner| partition.learner_staged(learner.node, 0))
    };
    if held {
        return true;
    }
    let deadline = *handovers
        .cut_waits
        .entry(record.operation_id)
        .or_insert(now + LEARNER_CUT_WAIT);
    if now < deadline {
        trace!(
            target: "iggy.placement",
            operation_id = record.operation_id,
            namespace_raw = record.namespace,
            node = consensus.node_id(),
            remaining_ms = deadline.saturating_duration_since(now).as_millis(),
            "Waiting for learner confirmation of the committed cut"
        );
        return false;
    }
    if handovers.blocked.insert(record.operation_id) {
        warn!(
            operation_id = record.operation_id,
            namespace_raw = record.namespace,
            "Move {} enters the target before all learner confirmations arrive.",
            record.operation_id
        );
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::StorageIncarnation;
    use metadata::stm::cluster::{
        BootstrapPhase, ClusterState, MetadataTransitionRecord, StoredConfiguration,
    };
    use std::collections::BTreeMap;

    const OPERATION: u64 = 41;

    #[test]
    fn given_a_kept_primary_when_cutting_should_wait_until_every_incoming_member_staged() {
        let record = move_record(&[0, 1, 2], &[0, 1, 3], 0);

        assert_eq!(
            cut_blocker(&record, |_| false),
            Some("an incoming target member has not staged the history yet")
        );
        assert_eq!(cut_blocker(&record, |node| node == 3), None);
    }

    #[test]
    fn given_a_staging_move_when_its_learners_stage_should_report_only_a_changed_mask() {
        let mut record = move_record(&[0, 1, 2], &[0, 1, 3], 0);
        let report = |staged_nodes| {
            Some(ReportClusterTransitionRequest::Staged {
                operation_id: OPERATION,
                namespace: record.namespace,
                partition_incarnation: record.partition_incarnation,
                source_epoch: 0,
                staged_nodes,
            })
        };

        assert_eq!(staged_report(&record, |_| false), None);
        assert_eq!(staged_report(&record, |_| true), report(0b1000));
        record.staged_nodes = 0b1000;
        assert_eq!(staged_report(&record, |_| true), None);
        assert_eq!(staged_report(&record, |_| false), report(0));
    }

    #[test]
    fn given_a_disjoint_move_when_cutting_should_wait_for_the_incoming_primary_first() {
        let record = move_record(&[0, 1, 2], &[3, 4, 5], 4);

        assert_eq!(
            cut_blocker(&record, |node| node != 4),
            Some("the first target primary has not staged the history yet")
        );
        assert_eq!(
            cut_blocker(&record, |node| node == 4),
            Some("an incoming target member has not staged the history yet")
        );
        assert_eq!(cut_blocker(&record, |node| node >= 3), None);
    }

    #[test]
    fn given_a_move_when_building_its_cut_should_designate_the_primary_by_target_member_index() {
        let record = move_record(&[0, 1, 2], &[3, 1, 4], 4);

        let cut = group_cut(&record).expect("cut");

        assert_eq!(cut.authorized_op, OPERATION);
        assert_eq!(cut.source_epoch, ConfigurationEpoch::STATIC);
        assert_eq!(cut.target.epoch(), ConfigurationEpoch::from(1));
        assert_eq!(cut.target.members().nodes(), &[3, 1, 4]);
        assert_eq!(cut.designated, 2);
    }

    #[test]
    fn given_a_begun_drain_when_a_learner_falls_behind_should_hold_it_until_its_deadline() {
        let now = Instant::now();
        let deadline = now + HANDOVER_DRAIN_DEADLINE;

        assert_eq!(drain_step(false, None, true, now), DrainStep::Wait);
        assert_eq!(drain_step(true, None, true, now), DrainStep::Begin);
        assert_eq!(
            drain_step(false, Some(deadline), true, now),
            DrainStep::Hold
        );
        assert_eq!(
            drain_step(true, Some(deadline), false, now),
            DrainStep::Hold
        );
        assert_eq!(drain_step(true, Some(deadline), true, now), DrainStep::Cut);
        assert_eq!(
            drain_step(false, Some(deadline), true, deadline),
            DrainStep::Expire
        );
    }

    #[test]
    fn given_a_move_past_its_cut_when_the_store_is_unreadable_should_not_gate_its_entry() {
        let cut_committed = MovePhase::CutCommitted {
            cut_op: 7,
            cut_checksum: 9,
            cut_view: 0,
            target_view: 3,
        };
        let confirmed = MovePhase::Confirmed {
            cut_op: 7,
            cut_checksum: 9,
            target_view: 3,
            confirm_op: 8,
        };

        assert!(store_gates(&MovePhase::Staging));
        assert!(!store_gates(&cut_committed));
        assert!(!store_gates(&confirmed));
    }

    #[test]
    fn given_a_primary_outside_the_target_when_building_its_cut_should_refuse() {
        let record = move_record(&[0, 1, 2], &[0, 1, 3], 2);

        assert_eq!(group_cut(&record), None);
    }

    #[test]
    fn given_a_retained_target_primary_not_ready_when_checking_cut_should_block() {
        let record = move_record(&[0, 1, 2], &[0, 1, 3], 1);

        assert_eq!(
            cut_blocker_with_readiness(&record, |node| node == 3, |node| node == 0),
            Some("the first target primary is not freshly ready in the current view")
        );
        assert_eq!(
            cut_blocker_with_readiness(&record, |node| node == 3, |node| node == 0 || node == 1),
            None
        );
    }

    #[test]
    fn given_four_targets_with_too_few_ready_members_when_checking_cut_should_block() {
        let record = move_record(&[0, 1, 2, 3], &[0, 1, 2, 4], 4);

        assert_eq!(
            cut_blocker_with_readiness(&record, |node| node == 4, |node| node == 0),
            Some("fewer target members are freshly ready than required to commit and elect")
        );
        assert_eq!(
            cut_blocker_with_readiness(&record, |node| node == 4, |node| node == 0 || node == 1),
            None
        );
    }

    #[test]
    fn given_a_cut_committed_while_the_store_is_lost_when_staging_should_report_the_cut_before_the_store_gate()
     {
        assert!(store_gates(&MovePhase::Staging));
        assert!(resolves_cut_first(&MovePhase::Staging, true, false));
        assert!(resolves_cut_first(&MovePhase::Cancelling, true, false));
        assert!(!resolves_cut_first(&MovePhase::Staging, false, false));
        assert!(!resolves_cut_first(&MovePhase::Staging, true, true));
    }

    #[test]
    fn given_a_target_member_removed_or_replaced_concurrently_when_checking_the_cut_should_refuse_it()
     {
        let record = move_record(&[0, 1, 2], &[0, 1, 3], 0);
        let mut cluster = ClusterState {
            static_bindings: [0, 1, 2, 3]
                .into_iter()
                .map(|node| (node, StorageIncarnation::from(u128::from(node) + 100)))
                .collect(),
            ..ClusterState::default()
        };
        assert_eq!(target_membership_blocker(&cluster, &record), None);

        let mut departing = cluster.clone();
        let _: Option<MetadataTransitionRecord> = departing.metadata_transitions.insert(
            OPERATION + 1,
            MetadataTransitionRecord {
                operation_id: OPERATION + 1,
                request_id: 9,
                source: configuration(0, &[0, 1, 2, 3]),
                target: configuration(1, &[0, 1, 2]),
                primary_node: 0,
                staged_nodes: 0,
                phase: BootstrapPhase::Authorized,
                created_at_us: 0,
                updated_op: OPERATION + 1,
            },
        );
        assert_eq!(
            target_membership_blocker(&departing, &record),
            Some("a target member is departing in an active metadata transition")
        );

        let mut removed = departing;
        removed.metadata_configuration = Some(configuration(1, &[0, 1, 2]));
        assert_eq!(
            target_membership_blocker(&removed, &record),
            Some("a target member is not a metadata voter yet")
        );

        let _: Option<StorageIncarnation> = cluster
            .static_bindings
            .insert(3, StorageIncarnation::from(999));
        assert_eq!(
            target_membership_blocker(&cluster, &record),
            Some("a target member's bound disk identity changed")
        );
    }

    #[test]
    fn given_a_replaced_target_primary_when_checking_the_cut_should_follow_the_new_primary() {
        let original = move_record(&[0, 1, 2], &[0, 1, 3], 1);
        let replaced = move_record(&[0, 1, 2], &[0, 1, 3], 0);
        let staged = |node| node == 3;
        let only_original_primary_ready = |node| node == 1;

        assert_ne!(group_cut(&original), group_cut(&replaced));
        assert_eq!(
            cut_blocker_with_readiness(&original, staged, |node| node == 1 || node == 0),
            None
        );
        assert_eq!(
            cut_blocker_with_readiness(&replaced, staged, only_original_primary_ready),
            Some("the first target primary is not freshly ready in the current view")
        );
        assert_eq!(
            cut_blocker_with_readiness(&replaced, staged, |node| node == 0),
            None
        );
    }

    #[test]
    fn given_some_voters_leaving_when_they_can_commit_a_cut_alone_should_wait_for_a_target_copy() {
        let mut waiting = Vec::new();
        for copies in 1..=5 {
            for leaving in 0..=copies {
                let source: Vec<u8> = (0..copies).collect();
                let target: Vec<u8> = (leaving..leaving + copies).collect();
                if move_record(&source, &target, leaving).cut_can_miss_retained_voters() {
                    waiting.push((copies, leaving));
                }
            }
        }
        assert_eq!(
            waiting,
            [(3, 2), (4, 2), (4, 3), (5, 3), (5, 4)],
            "(copies, copies that leave)"
        );
    }

    fn configuration(epoch: u64, members: &[u8]) -> StoredConfiguration {
        StoredConfiguration {
            epoch,
            members: members.to_vec(),
            incarnations: members
                .iter()
                .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
                .collect(),
        }
    }

    fn move_record(source: &[u8], target: &[u8], primary_node: u8) -> MoveRecord {
        MoveRecord {
            operation_id: OPERATION,
            request_id: 7,
            namespace: 9,
            partition_incarnation: 3,
            source: StoredConfiguration {
                epoch: 0,
                members: source.to_vec(),
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: target.to_vec(),
                incarnations: target
                    .iter()
                    .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
                    .collect(),
            },
            primary_node,
            phase: MovePhase::Staging,
            acked_nodes: 0,
            released_nodes: 0,
            store_checks: BTreeMap::new(),
            waived_nodes: 0,
            abandonment: None,
            retained_donors: BTreeMap::new(),
            superseded_by: None,
            created_at_us: 0,
            updated_op: 0,
            staged_nodes: 0,
        }
    }

    #[test]
    fn given_an_expired_store_probe_when_refresh_is_inflight_should_keep_last_result() {
        let now = Instant::now();
        let copy = PartitionIncarnation::default();
        let mut handovers = Handovers::default();
        let mut probes = Vec::new();

        // First probe starts with no prior result.
        assert_eq!(
            handovers.poll_store_check(OPERATION, copy, 0, now, |cell| probes.push(cell)),
            None
        );
        assert_eq!(probes.len(), 1);
        // While first probe is in flight, no second probe starts.
        assert_eq!(
            handovers.poll_store_check(OPERATION, copy, 0, now, |cell| probes.push(cell)),
            None
        );
        assert_eq!(probes.len(), 1);

        // First probe finishes healthy.
        probes[0].set(Some((now, Ok(()))));
        assert_eq!(
            handovers.poll_store_check(OPERATION, copy, 0, now, |cell| probes.push(cell)),
            Some(Ok(()))
        );
        assert_eq!(probes.len(), 1);

        // Once the first probe expires, a refresh starts while keeping the last Ok(()).
        let later = now + STEP_RESEND_INTERVAL;
        assert_eq!(
            handovers.poll_store_check(OPERATION, copy, 0, later, |cell| probes.push(cell)),
            Some(Ok(()))
        );
        assert_eq!(probes.len(), 2);
        // Subsequent ticks while the refresh is still in flight keep returning Ok(()).
        assert_eq!(
            handovers.poll_store_check(OPERATION, copy, 0, later, |cell| probes.push(cell)),
            Some(Ok(()))
        );
        assert_eq!(probes.len(), 2);

        // When the refreshed probe fails, the new error replaces the last result.
        probes[1].set(Some((later, Err(PartitionStoreBlocker::UnverifiedRoot))));
        assert_eq!(
            handovers.poll_store_check(OPERATION, copy, 0, later, |cell| probes.push(cell)),
            Some(Err(PartitionStoreBlocker::UnverifiedRoot))
        );
        // Changing epoch drops the cached result.
        assert_eq!(
            handovers.poll_store_check(OPERATION, copy, 1, later, |cell| probes.push(cell)),
            None
        );
        assert_eq!(probes.len(), 3);
    }
}
