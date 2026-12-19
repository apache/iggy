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

use crate::commit_batch;
use crate::shards_table::ShardsTable;
use crate::{IggyShard, MetadataSubmit, RestorableMetadataStm};
use consensus::{
    ConfigurationEpoch, Consensus, GroupConfiguration, LearnerSet, MetadataHandle, PartitionsHandle,
};
use iggy_binary_protocol::primitives::cluster::PartitionStoreBlocker;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::{PrepareHeader, RoutedRequestHeader};
use iggy_object_store::TierScope;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::stm::cluster::{MovePhase, MoveRecord, node_mask};
use partitions::handover::{AppliedCut, GroupCut, HANDOVER_DRAIN_DEADLINE, Handover};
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
/// How far a learner may trail the commit point for the drain to begin. The
/// drain stops new writes while the learners catch up the rest.
const STAGED_LAG_OPS: u64 = 64;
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
}

type StoreCheckResult = Result<(), PartitionStoreBlocker>;

#[derive(Debug)]
struct StoreCheck {
    copy: PartitionIncarnation,
    epoch: u64,
    result: Rc<Cell<Option<(Instant, StoreCheckResult)>>>,
    _scope: TierScope,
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

    fn store_check<B: MessageBus + Clone + 'static, SB: SuperblockStore>(
        &mut self,
        operation: u64,
        partition: &IggyPartition<B, SB>,
        now: Instant,
    ) -> Option<StoreCheckResult> {
        let copy = partition.incarnation();
        let epoch = partition.consensus().configuration_epoch();
        if let Some(check) = self.store_checks.get(&operation)
            && check.copy == copy
            && check.epoch == epoch
        {
            match check.result.get() {
                None => return None,
                Some((ended, ready))
                    if now.saturating_duration_since(ended) < STEP_RESEND_INTERVAL =>
                {
                    return Some(ready);
                }
                _ => {}
            }
        }
        let result = Rc::new(Cell::new(None));
        let scope = TierScope::new();
        let token = scope.token();
        let _: Option<StoreCheck> = self.store_checks.insert(
            operation,
            StoreCheck {
                copy,
                epoch,
                result: Rc::clone(&result),
                _scope: scope,
            },
        );
        let probe = partition.handover_store_check();
        let bus = partition.consensus().message_bus().clone();
        partition.consensus().message_bus().spawn(async move {
            if let Ok(ready) = token.run_until_cancelled(probe).await {
                result.set(Some((bus.monotonic_now(), ready)));
            }
        });
        None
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
        self.store_checks.retain(|operation_id, _| {
            moves
                .iter()
                .any(|record| record.operation_id == *operation_id && store_gates(&record.phase))
        });
        self.blocked.retain(|operation_id| active(*operation_id));
        self.cut_waits
            .retain(|operation_id, _| active(*operation_id));
        self.drain_retry_at
            .retain(|namespace, _| namespaces.contains(&namespace.inner()));
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum Step {
    StoreCheck,
    Staged,
    Cut,
    CutReport,
    Confirm,
    Witness,
}

/// Partition borrows end before dispatch can wake another task.
enum HandoverAction {
    Idle,
    Submit(Message<RoutedRequestHeader>),
    Report(ReportClusterTransitionRequest),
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
    pub(crate) fn handover_submissions(
        &self,
    ) -> impl Iterator<Item = Message<RoutedRequestHeader>> + '_ {
        let now = self.bus.monotonic_now();
        let due = self.handovers.borrow().next_pass.is_none_or(|at| now >= at);
        let moves = if due {
            self.handovers.borrow_mut().next_pass = Some(now + HANDOVER_PASS_INTERVAL);
            let moves = self.plane.metadata().mux_stm.streams().active_moves();
            self.handovers.borrow_mut().retain(&moves);
            self.release_finished_learners(&moves);
            moves
        } else {
            Vec::new()
        };
        moves.into_iter().filter_map(move |record| {
            self.stage_learners(&record);
            let action = self.handover_action(&record, now);
            self.push_learner_commit(&record);
            match action {
                HandoverAction::Idle => None,
                HandoverAction::Report(report) => {
                    self.forward_metadata_submit(MetadataSubmit::ReportClusterTransition(report));
                    None
                }
                HandoverAction::Submit(request) => Some(request),
            }
        })
    }

    /// While the source drains, its learners learn each commit at once
    /// instead of a heartbeat later, so the lag that holds the cut closes.
    fn push_learner_commit(&self, record: &MoveRecord) {
        let namespace = IggyNamespace::from_raw(record.namespace);
        let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
            return;
        };
        if partition.handover_drain_deadline().is_some() {
            commit_batch::queue_learner_commit(&self.commit_outbox, partition.consensus());
        }
    }

    fn stage_learners(&self, record: &MoveRecord) {
        let namespace = IggyNamespace::from_raw(record.namespace);
        let Some(partition) = self.plane.partitions().get_by_ns(&namespace) else {
            return;
        };
        let consensus = partition.consensus();
        if partition.created_revision() != record.partition_incarnation
            || consensus.is_learner()
            || consensus.configuration_epoch() != record.source.epoch
        {
            return;
        }
        let Some(learners) = GroupConfiguration::try_from(&record.target)
            .ok()
            .and_then(|target| LearnerSet::incoming(&consensus.members(), &target).ok())
        else {
            return;
        };
        let _: bool = self.handovers.borrow_mut().staging.insert(namespace);
        if *consensus.learners() == learners {
            return;
        }
        partition.retain_staged(|node| learners.learner(node).is_some());
        let staged = learners.learners().len();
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
        if store_gates(&record.phase) && (partition.is_tiered() || partition.places_batches()) {
            let verified = self
                .plane
                .metadata()
                .applied_frontier()
                .store_identity_verified();
            if let Some(action) = handovers.check_move_store(record, partition, verified, now) {
                partition.end_handover_drain();
                return action;
            }
        }
        match record.phase {
            // A learner copies the source and takes no step until the cut.
            MovePhase::Staging if partition.consensus().is_learner() => HandoverAction::Idle,
            MovePhase::Staging if installed == record.source.epoch => {
                if let Some(report) = cut_report(record, partition) {
                    partition.end_handover_drain();
                    return report_once(&mut handovers, record, Step::CutReport, now, report);
                }
                drive_cut(&mut handovers, record, namespace, partition, now)
            }
            MovePhase::CutCommitted {
                cut_op,
                cut_checksum,
                target_view,
                ..
            } => {
                if installed == record.source.epoch {
                    if !learners_hold_cut(&mut handovers, record, partition, now) {
                        return HandoverAction::Idle;
                    }
                    enter_target(
                        record,
                        namespace,
                        partition,
                        cut_op,
                        cut_checksum,
                        target_view,
                    );
                    return HandoverAction::Idle;
                }
                if installed != record.target.epoch {
                    return HandoverAction::Idle;
                }
                if let Some(witness) = witness_report(record, partition) {
                    return report_once(&mut handovers, record, Step::Witness, now, witness);
                }
                confirm(&mut handovers, record, partition, now)
            }
            MovePhase::Confirmed { .. } if installed == record.target.epoch => {
                witness_report(record, partition).map_or(HandoverAction::Idle, |witness| {
                    report_once(&mut handovers, record, Step::Witness, now, witness)
                })
            }
            // A target member that missed the entry before the target
            // confirmed enters late from the same recorded cut.
            MovePhase::Confirmed {
                cut_op,
                cut_checksum,
                target_view,
                ..
            } if installed == record.source.epoch => {
                enter_target(
                    record,
                    namespace,
                    partition,
                    cut_op,
                    cut_checksum,
                    target_view,
                );
                HandoverAction::Idle
            }
            MovePhase::Staging
            | MovePhase::Confirmed { .. }
            | MovePhase::Completed
            | MovePhase::Abandoned => {
                partition.end_handover_drain();
                HandoverAction::Idle
            }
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
    // A cut in the journal seals the group already and waits for its commit.
    if partition.open_cut().is_some() {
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
    let staged = |node| partition.learner_staged(node, STAGED_LAG_OPS);
    if let Some(report) = staged_report(record, staged) {
        return report_once(handovers, record, Step::Staged, now, report);
    }
    let blocker = cut_blocker(record, staged);
    if blocker.is_none() {
        let _: bool = handovers.blocked.remove(&record.operation_id);
    }
    let deadline = partition.handover_drain_deadline();
    match drain_step(
        blocker.is_none(),
        deadline,
        partition.handover_drained(),
        now,
    ) {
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
            return HandoverAction::Idle;
        }
        DrainStep::Hold => return HandoverAction::Idle,
        DrainStep::Cut => {}
    }
    if !handovers.step_due(record.operation_id, Step::Cut, now) {
        return HandoverAction::Idle;
    }
    let request = handovers.next_request();
    match partition.cut_request(&cut, request) {
        Ok(request) => HandoverAction::Submit(request),
        Err(error) => {
            warn!(
                operation_id = record.operation_id,
                namespace_raw = namespace.inner(),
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
    if !record.target.members.contains(&node) {
        return;
    }
    // Metadata proves the committed frontier even after the learner loses its source primary,
    // but a suffix it journaled must chain to the recorded cut, so a divergent one never applies.
    if partition.consensus().is_learner() && !partition.commit_through_cut(cut_op, cut_checksum) {
        return;
    }
    let Some((applied, header)) = partition.committed_cut() else {
        return;
    };
    if applied.cut.authorized_op != record.operation_id
        || applied.op != cut_op
        || header.checksum != cut_checksum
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
    let (applied, header) = partition.committed_cut()?;
    (applied.cut.authorized_op == record.operation_id).then_some(
        ReportClusterTransitionRequest::CutCommitted {
            operation_id: record.operation_id,
            namespace: record.namespace,
            partition_incarnation: record.partition_incarnation,
            source_epoch: record.source.epoch,
            cut_op: applied.op,
            cut_checksum: header.checksum,
            cut_view: header.view,
        },
    )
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

fn group_cut(record: &MoveRecord) -> Option<GroupCut> {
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

/// The designated primary must stage before the target can start.
fn cut_blocker(record: &MoveRecord, staged: impl Fn(u8) -> bool) -> Option<&'static str> {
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
    None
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
    if !consensus.is_primary() {
        return true;
    }
    let held = consensus
        .learners()
        .learners()
        .iter()
        .all(|learner| partition.learner_staged(learner.node, 0));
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
            "Source primary waits for learners to hold the committed cut"
        );
        return false;
    }
    if handovers.blocked.insert(record.operation_id) {
        warn!(
            operation_id = record.operation_id,
            namespace_raw = record.namespace,
            "The source primary of move {} enters the target before every learner holds the cut.",
            record.operation_id
        );
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::StorageIncarnation;
    use metadata::stm::cluster::StoredConfiguration;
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
    fn given_a_store_check_when_the_move_commits_its_cut_should_cancel_it() {
        let mut record = move_record(&[0, 1, 2], &[0, 1, 3], 0);
        let mut handovers = Handovers::default();
        let scope = TierScope::new();
        let token = scope.token();
        let _: Option<StoreCheck> = handovers.store_checks.insert(
            record.operation_id,
            StoreCheck {
                copy: PartitionIncarnation::default(),
                epoch: 0,
                result: Rc::new(Cell::new(None)),
                _scope: scope,
            },
        );
        handovers.retain(std::slice::from_ref(&record));
        assert!(!token.is_cancelled());
        record.phase = MovePhase::CutCommitted {
            cut_op: 7,
            cut_checksum: 9,
            cut_view: 0,
            target_view: 3,
        };
        handovers.retain(&[record]);
        assert!(token.is_cancelled());
    }

    #[test]
    fn given_a_primary_outside_the_target_when_building_its_cut_should_refuse() {
        let record = move_record(&[0, 1, 2], &[0, 1, 3], 2);

        assert_eq!(group_cut(&record), None);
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
            created_at_us: 0,
            updated_op: 0,
            staged_nodes: 0,
        }
    }
}
