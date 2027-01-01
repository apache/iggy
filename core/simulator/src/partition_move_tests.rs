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

use crate::bus::SharedSimOutbox;
use crate::client::SimClient;
use crate::deps::SimSuperblock;
use crate::metadata_read_frontier_tests::commit_write;
use crate::moved_copies::STRANDED_COPY_GRACE_MICROS;
use crate::packet::{Packet, PacketSimulatorOptions, ProcessId};
use crate::partition_repair_driver_tests::{prepare_for, sized_cluster};
use crate::stale_prepare_commit_tests::polled;
use crate::unservable_op_view_change_tests::set_link_drops;
use crate::{PartitionConsensusState, Simulator, setup_reply_is_transient};
use bytes::Bytes;
use consensus::{MetadataHandle, PartitionsHandle, Sequencer, Status, VsrState};
use futures::FutureExt;
use iggy_binary_protocol::responses::messages::SendMessagesResponse;
use iggy_binary_protocol::{
    AckLevel, Command, HEADER_SIZE, KIND_CONSUMER, PrepareHeader, PrepareOkHeader,
    PrepareProgressHeader, ReplyHeader, WireDecode, WireIdentifier, result_code,
};
use iggy_common::{ClusterNodeId, ClusterRequestId, IggyByteSize, IggyError, MoveClusterPartition};
use metadata::impls::metadata::StreamsFrontend;
use metadata::placement_plan::group_movement;
use metadata::stm::cluster::{MovePhase, MoveRecord};
use partitions::handover::{CUT_GROUP, Handover};
use partitions::state_machine::MachineCommand;
use partitions::{IggyPartition, Partition, PollingConsumer};
use server_common::sharding::IggyNamespace;
use server_common::{MemoryPool, MemoryPoolSettings, Message, MessageBag};
use shard::transfer_history::InstallResult;
use std::cell::Cell;
use std::collections::HashMap;
use std::time::{Duration, Instant};
use strum::{EnumIter, IntoEnumIterator};

mod cancellation;
mod cut_proof;
mod cut_report;
mod epoch_entry;
mod replacement;
mod scaling;

const STREAM: &str = "moves";
const TOPIC: &str = "moved";
const COPIES: u32 = 3;
const RACKS: [u8; 6] = [0, 1, 2, 2, 3, 4];
const SHARED_SEED: u64 = 0x5EED_B010;
const DISJOINT_SEED: u64 = 0x5EED_B020;
const REORDER_SEED: u64 = 0x5EED_B030;
const MOVE_STEPS: usize = 60_000;
const REPLY_STEPS: usize = 300;
const SETUP_STEPS: usize = 5_000;
const DOWN_STEPS: usize = 1_500;
const REBUILD_STEPS: usize = 200_000;
const SENDS_BEFORE: usize = 3;
const SENDS_AFTER: usize = 3;
/// How long cut-off learners stay cut off past the stranded-copy grace.
const STRANDED_MARGIN: Duration = Duration::from_secs(10);
/// A stream created only to journal a metadata prepare after the move's
/// last phase change.
const FOLLOW_UP_STREAM: &str = "follow-up";

thread_local! {
    static MOVED_GROUP: Cell<u64> = const { Cell::new(0) };
    static DONATED_CUT: Cell<bool> = const { Cell::new(false) };
    static DROPPED_PROGRESS: Cell<bool> = const { Cell::new(false) };
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, EnumIter)]
enum Fault {
    None,
    WithheldSegment,
    SourcePrimaryDuringDrain,
    SourcePrimaryAfterCut,
    TargetPrimaryBeforeConfirm,
    EveryTargetAfterConfirm,
    DelayedWitness,
    CutPrepareLost,
    CutCommitUnknown,
    TargetBeforeSuperblock,
    DrainDeadline,
    HeldTarget,
    WithheldBody,
    RackPair,
    RetainedDonor,
}

fn one_copy_replaced(source: &[u8], idle: &[u8]) -> Vec<u8> {
    let mut target = source.to_vec();
    *target.last_mut().expect("three source copies") = idle[0];
    target.sort_unstable();
    target
}

#[derive(Debug)]
struct Ack {
    payload: String,
    offset: u64,
    op: u64,
    epoch: u64,
}

impl Ack {
    fn from_reply(payload: String, reply: &Message<ReplyHeader>, epoch: u64) -> Self {
        let sent = SendMessagesResponse::decode_from(reply.body()).expect("send receipt");
        Self {
            payload,
            offset: sent.confirmations[0].base_offset,
            op: reply.header().commit,
            epoch,
        }
    }
}

#[derive(Default)]
struct Held {
    crashed: Vec<u8>,
    later: Option<u8>,
    drops: Vec<(u8, u8)>,
    isolated: Option<u8>,
    unwitnessed: Option<u8>,
    staged: Vec<u8>,
}

struct Moving {
    sim: Simulator,
    client: SimClient,
    namespace: IggyNamespace,
    source: Vec<u8>,
    target: Vec<u8>,
    primary_node: u8,
    acks: Vec<Ack>,
    sends: usize,
    drain_deadline: Option<Instant>,
}

/// Which target member the move asks to lead the target first.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Requested {
    Incoming,
    /// The source member at this index, which the target keeps.
    Retained(usize),
}

/// The configurations of one run and the source primary it stopped.
struct Outage {
    source: Vec<u8>,
    target: Vec<u8>,
    stopped: u8,
}

#[test]
fn given_a_partition_moving_one_copy_when_each_fault_hits_should_complete_and_keep_every_acknowledged_send()
 {
    for fault in Fault::iter() {
        run_move(SHARED_SEED, 4, fault, |source, idle| {
            let mut target = source.to_vec();
            *target.last_mut().expect("three source copies") = idle[0];
            target.sort_unstable();
            target
        });
    }
}

#[test]
fn given_a_partition_moving_to_disjoint_nodes_when_each_fault_hits_should_complete_and_keep_every_acknowledged_send()
 {
    for fault in Fault::iter() {
        run_move(DISJOINT_SEED, 6, fault, |_, idle| {
            idle.iter().copied().take(3).collect()
        });
    }
}

#[test]
fn given_a_reorder_when_a_member_misses_the_cut_should_rebuild_its_copy_in_the_target() {
    let mut moving = placed(REORDER_SEED, 3, &|source, _| {
        let mut target = source.to_vec();
        target.swap(0, 1);
        target
    });
    moving.send_until_acked();
    let operation_id = moving.admit();
    let mut isolated = None;
    let mut record = moving.record(operation_id);
    for step in 0..MOVE_STEPS {
        record = moving.record(operation_id);
        if record.phase == MovePhase::Completed {
            break;
        }
        if isolated.is_none()
            && let Some(primary) = moving.source_primary(&record)
        {
            let node = *moving
                .source
                .iter()
                .find(|node| **node != primary && **node != moving.primary_node)
                .expect("a third member");
            moving.isolate(node, true);
            isolated = Some(node);
        }
        if step % 200 == 0 {
            moving.try_send();
        }
        moving.sim.step();
    }
    assert_eq!(
        record.phase,
        MovePhase::Completed,
        "the reorder completes on its target quorum: {:?}",
        moving.states()
    );
    let node = isolated.expect("a member was cut off before the cut");
    assert_eq!(
        moving.state(node).map(|(_, _, epoch)| epoch),
        Some(record.source.epoch),
        "the cut off member missed the cut"
    );
    moving.isolate(node, false);
    let rebuilt = (0..REBUILD_STEPS).any(|_| {
        moving.sim.step();
        moving.state(node).is_some_and(|(status, _, epoch)| {
            status == Status::Normal && epoch == record.target.epoch
        })
    });
    assert!(
        rebuilt,
        "node {node} stays at epoch {:?} below the committed epoch {}: {:?}",
        moving.state(node),
        record.target.epoch,
        moving.states()
    );
    moving.send_until_acked();
    moving.settle(Fault::None);
    moving.assert_serves_acks(node, Fault::None);
}

#[test]
fn given_a_move_to_only_incoming_nodes_when_its_learners_miss_the_cut_past_the_grace_should_keep_their_copies()
 {
    keep_learners_past_grace(placed(DISJOINT_SEED, 6, &|_, idle| {
        idle.iter().copied().take(3).collect()
    }));
}

#[test]
fn given_a_retained_voter_that_missed_the_cut_when_it_restarts_should_keep_learners_past_the_grace()
{
    keep_learners_past_grace(placed(SHARED_SEED, 5, &|source, idle| {
        vec![source[2], idle[0], idle[1]]
    }));
}

#[test]
fn given_a_busy_source_when_a_learner_stages_should_move_under_continuous_writes() {
    const WRITERS: u8 = 32;
    const SEND_INTERVAL_STEPS: usize = 2;
    const STAGING_STEPS: usize = 1_000;
    let (mut moving, writers) = placed_with_writers(WRITERS);
    moving.send_stored_prefix();
    let operation = moving.admit();
    let record = moving.record(operation);
    let primary = moving.source_primary(&record).expect("a source primary");
    let mut payloads = HashMap::new();
    let cut = (0..STAGING_STEPS)
        .find_map(|step| {
            for writer in writers
                .iter()
                .skip(step % SEND_INTERVAL_STEPS)
                .step_by(SEND_INTERVAL_STEPS)
            {
                let client = writer.client_id();
                let payload = format!("send-{client}-{step}");
                let request =
                    writer.send_messages(moving.namespace, &[Bytes::from(payload.clone())]);
                payloads.insert((client, request.header().request), payload);
                moving
                    .sim
                    .submit_request(client, primary, request.into_generic());
            }
            for reply in moving.sim.step() {
                let header = reply.header();
                if header.status == 0
                    && !setup_reply_is_transient(&reply)
                    && let Some(payload) = payloads.remove(&(header.client, header.request))
                {
                    moving
                        .acks
                        .push(Ack::from_reply(payload, &reply, record.source.epoch));
                }
            }
            match moving.record(operation).phase {
                MovePhase::CutCommitted { cut_op, .. } | MovePhase::Confirmed { cut_op, .. } => {
                    Some(cut_op)
                }
                MovePhase::Staging
                | MovePhase::Cancelling
                | MovePhase::Completed
                | MovePhase::Abandoned => None,
            }
        })
        .unwrap_or_else(|| {
            panic!(
                "move under load stalled: {:?} {:?}",
                moving.record(operation),
                moving.states()
            )
        });
    assert!(
        (0..MOVE_STEPS).any(|_| {
            moving.sim.step();
            moving.record(operation).phase == MovePhase::Completed
        }),
        "the move did not finish"
    );
    // Replies that arrive in one step come in no order.
    moving.acks.sort_unstable_by_key(|ack| ack.op);
    moving.send_until_acked();
    moving.settle(Fault::None);
    moving.check(Fault::None, cut, moving.record(operation).target.epoch);
}

#[test]
fn given_two_copies_when_the_learner_is_down_across_the_cut_should_confirm_from_the_retained_voter()
{
    let mut moving =
        placed_with_copies(SHARED_SEED, 3, 2, &|source, idle| vec![source[0], idle[0]]);
    let retained = moving.target[0];
    let incoming = moving.target[1];
    moving.primary_node = retained;
    moving.send_until_acked();
    let operation = moving.admit();
    let mut isolated = false;
    let mut stopped = false;
    let mut restarted = false;
    for _ in 0..REBUILD_STEPS {
        let record = moving.record(operation);
        if !isolated {
            isolated = moving.cut_off_learners_at_drain(&record);
        }
        if isolated
            && !stopped
            && moving.with_copy(retained, IggyPartition::sealed_source) == Some(true)
        {
            assert_eq!(
                moving.with_copy(incoming, IggyPartition::committed_cut),
                Some(None)
            );
            moving.sim.replica_crash(incoming);
            stopped = true;
        }
        if stopped && !restarted && moving.recorded_epoch(retained) == Some(record.target.epoch) {
            assert!(matches!(record.phase, MovePhase::CutCommitted { .. }));
            moving.set_learner_drops(None);
            moving.sim.replica_restart(incoming);
            restarted = true;
        }
        if matches!(
            record.phase,
            MovePhase::Confirmed { .. } | MovePhase::Completed
        ) {
            assert!(restarted);
            moving.send_until_acked();
            moving.settle(Fault::None);
            return;
        }
        moving.sim.step();
    }
    panic!(
        "move stalled with stopped={stopped}, restarted={restarted}: {:?} {:?}",
        moving.record(operation),
        moving.states()
    );
}

fn keep_learners_past_grace(mut moving: Moving) {
    moving.send_until_acked();
    let operation_id = moving.admit();
    let incoming = moving.incoming();
    let retained = moving
        .target
        .iter()
        .copied()
        .find(|node| moving.source.contains(node));
    let mut cut_off = false;
    let mut staged = Vec::new();
    let mut keep_until = None;
    for step in 0..MOVE_STEPS {
        let record = moving.record(operation_id);
        if !cut_off {
            cut_off = moving.cut_off_learners_at_drain(&record);
            if cut_off && let Some(node) = retained {
                moving.set_source_drops(node, Some(is_moved_group));
            }
        }
        let now = moving.sim.executor.timer().monotonic_now();
        if cut_off
            && keep_until.is_none()
            && let Some(cut_op) = moving
                .source_primary(&record)
                .and_then(|primary| moving.committed_cut(primary))
        {
            staged = incoming
                .iter()
                .map(|node| {
                    moving
                        .with_copy(*node, |copy| copy.consensus().commit_min())
                        .expect("staged learner")
                })
                .collect();
            if let Some(node) = retained {
                moving.persist_applied_metadata(&[node]);
                assert!(
                    moving
                        .with_copy(node, |copy| copy.consensus().commit_min())
                        .is_some_and(|op| op < cut_op)
                );
                moving.sim.replica_crash(node);
                moving.sim.replica_restart(node);
            }
            keep_until =
                Some(now + Duration::from_micros(STRANDED_COPY_GRACE_MICROS) + STRANDED_MARGIN);
        }
        if keep_until.is_some_and(|at| now >= at) {
            for (&node, &staged) in incoming.iter().zip(&staged) {
                assert_eq!(
                    moving.with_copy(node, |copy| (
                        copy.consensus().is_learner(),
                        copy.consensus().configuration_epoch(),
                        copy.consensus().commit_min()
                    )),
                    Some((true, record.source.epoch, staged)),
                    "node {node} must keep its staged learner copy while no target voter holds \
                     the history: {:?}",
                    moving.states()
                );
            }
            return;
        }
        if step % 200 == 0 {
            moving.try_send();
        }
        moving.sim.step();
    }
    panic!(
        "the learners were never cut off past the grace: {:?}",
        moving.record(operation_id)
    );
}

#[test]
fn given_a_move_to_only_incoming_nodes_when_its_learners_restart_after_the_cut_should_remount_their_learner_copies()
 {
    let mut moving = placed(DISJOINT_SEED, 6, &|_, idle| {
        idle.iter().copied().take(3).collect()
    });
    moving.send_until_acked();
    let operation_id = moving.admit();
    let incoming = moving.incoming();
    let mut cut_off = false;
    let record = (0..MOVE_STEPS)
        .find_map(|step| {
            let record = moving.record(operation_id);
            if !cut_off {
                cut_off = moving.cut_off_learners_at_drain(&record);
            }
            if cut_off
                && incoming.iter().all(|node| {
                    moving
                        .applied_record(*node, operation_id)
                        .is_some_and(|record| {
                            matches!(record.phase, MovePhase::CutCommitted { .. })
                        })
                })
            {
                return Some(record);
            }
            if step % 200 == 0 {
                moving.try_send();
            }
            moving.sim.step();
            None
        })
        .expect("each learner applies the cut while it is cut off");
    moving.persist_applied_metadata(&incoming);
    for &node in &incoming {
        moving.sim.replica_crash(node);
        moving.sim.replica_restart(node);
        assert!(
            moving
                .applied_record(node, operation_id)
                .is_some_and(|record| matches!(record.phase, MovePhase::CutCommitted { .. })),
            "node {node} remounts from metadata that holds the cut"
        );
    }
    let mut remounted = vec![None; incoming.len()];
    for _ in 0..SETUP_STEPS {
        if remounted.iter().all(Option::is_some) {
            break;
        }
        moving.sim.step();
        for (role, &node) in remounted.iter_mut().zip(&incoming) {
            if role.is_none() {
                *role = moving.with_copy(node, |copy| {
                    (
                        copy.consensus().is_learner(),
                        copy.consensus().configuration_epoch(),
                    )
                });
            }
        }
    }
    for (role, &node) in remounted.iter().zip(&incoming) {
        assert_eq!(
            *role,
            Some((true, record.source.epoch)),
            "node {node} must restage from the source, which alone holds the cut: {:?}",
            moving.states()
        );
    }
}

fn run_move(seed: u64, nodes: u8, fault: Fault, choose: impl Fn(&[u8], &[u8]) -> Vec<u8>) {
    let mut moving = placed(seed, nodes, &choose);
    moving.send_stored_prefix();
    let operation_id = moving.admit();
    let mut cut_op = None;
    let mut armed = false;
    let mut injected = false;
    let mut held = Held::default();
    let mut heal_at = 0;
    let mut step = 0;
    let completed = loop {
        let record = moving.record(operation_id);
        if let MovePhase::CutCommitted { cut_op: op, .. }
        | MovePhase::Confirmed { cut_op: op, .. } = record.phase
        {
            cut_op = Some(op);
        }
        let holding = !held.crashed.is_empty()
            || held.later.is_some()
            || !held.drops.is_empty()
            || held.isolated.is_some();
        if record.phase == MovePhase::Completed && !holding && injected {
            break true;
        }
        if !armed {
            armed = moving.arm(fault, &record);
        }
        if armed
            && !injected
            && let Some(fired) = moving.trigger(fault, &record)
        {
            injected = true;
            heal_at = step + DOWN_STEPS;
            for victim in fired.crashed.iter().chain(&fired.later) {
                moving.sim.replica_crash(*victim);
            }
            if let Some(node) = fired.isolated {
                moving.isolate(node, true);
            }
            held = fired;
        }
        if holding && step >= heal_at {
            held.heal(&mut moving, &record, fault);
            heal_at = step + DOWN_STEPS;
        }
        if held.later.is_some() && held.crashed.is_empty() {
            assert!(
                moving.target.iter().all(|node| moving
                    .state(*node)
                    .is_none_or(|(status, _, _)| status != Status::Normal)),
                "{fault:?}: restarted copies served while voter {:?} was offline",
                held.later
            );
        }
        // Keeps the source draining real traffic while the move runs.
        if step % 200 == 0 {
            moving.try_send();
        }
        moving.sim.step();
        step += 1;
        if step >= MOVE_STEPS {
            break false;
        }
    };
    assert!(
        completed,
        "{fault:?}: the move from {:?} to {:?} never completed: {:?} {:?}",
        moving.source,
        moving.target,
        moving.record(operation_id),
        moving.states()
    );
    let cut_op = cut_op.expect("a completed move committed its cut");
    if fault == Fault::RackPair {
        let rack = moving.rack_nodes(2);
        for &node in &rack {
            moving.sim.replica_crash(node);
        }
        moving.send_until_acked();
        for node in rack {
            moving.sim.replica_restart(node);
        }
    }
    for _ in 0..SENDS_AFTER {
        moving.send_until_acked();
    }
    moving.settle(fault);
    moving.check(fault, cut_op, moving.record(operation_id).target.epoch);
}

fn placed(seed: u64, nodes: u8, choose: &impl Fn(&[u8], &[u8]) -> Vec<u8>) -> Moving {
    placed_with_copies(seed, nodes, COPIES, choose)
}

impl Held {
    fn heal(&mut self, moving: &mut Moving, record: &MoveRecord, fault: Fault) {
        if fault == Fault::WithheldSegment {
            assert_eq!(record.phase, MovePhase::Staging);
            assert_eq!(
                record.staged_nodes, 0,
                "an offer alone cannot stage a learner"
            );
            for node in moving.incoming() {
                moving.assert_blocked_transfer(node);
            }
        }
        for node in self.staged.drain(..) {
            assert!(
                DONATED_CUT.get(),
                "the retained donor never sent the cut as a repair"
            );
            assert!(
                moving.with_copy(node, |copy| copy
                    .handover()
                    .and_then(Handover::last_cut)
                    .is_some())
                    == Some(true),
                "{fault:?}: node {node} did not stage the cut with the source primary down"
            );
        }
        if let Some(node) = self.unwitnessed.take() {
            assert_ne!(
                group_movement(record).missing_nodes & (1 << node),
                0,
                "{fault:?}: missing witness {node} absent from {record:?}"
            );
            assert_ne!(record.phase, MovePhase::Completed);
        }
        if let Some(node) = self.isolated.take() {
            moving.isolate(node, false);
        }
        for (from, to) in self.drops.drain(..) {
            set_link_drops(&mut moving.sim, from, to, None);
        }
        if self.crashed.is_empty()
            && let Some(node) = self.later.take()
        {
            assert!(moving.sim.is_crashed(node));
            for &other in moving.target.iter().filter(|other| **other != node) {
                let missing = moving.with_copy(other, |copy| {
                    let group = copy.consensus();
                    group
                        .members()
                        .member(node)
                        .is_some_and(|member| group.recovery_view_awaited() & (1 << member) != 0)
                });
                assert_eq!(missing, Some(true), "node {other} must await voter {node}");
            }
            moving.sim.replica_restart(node);
        }
        for node in self.crashed.drain(..) {
            moving.sim.replica_restart(node);
        }
    }
}

impl Moving {
    /// Leave the commit point available to authenticate the offer, but remove
    /// the first send from every donor's repair ring before admitting the move.
    fn send_stored_prefix(&mut self) {
        for _ in 0..SENDS_BEFORE {
            self.send_until_acked();
        }
        let last = self.acks.last().expect("sent the prefix").op;
        let capacity = self.sim.file_backed.partition.evicted_ring_capacity;
        let bytes = self
            .sim
            .file_backed
            .partition
            .evicted_ring_bytes_max
            .as_bytes_u64();
        for &node in &self.source {
            let flushed = (0..SETUP_STEPS).any(|_| {
                self.sim.step();
                let partitions = self.sim.replicas[usize::from(node)]
                    .partition_shard(self.namespace)
                    .plane
                    .partitions();
                let Some(copy) = partitions.get_mut_by_ns(&self.namespace) else {
                    return false;
                };
                if copy.consensus().commit_min() < last {
                    return false;
                }
                copy.log.journal().inner.set_ring_caps(1, bytes);
                copy.flush_committed_messages(partitions.config())
                    .now_or_never()
                    .expect("mounted partition queues flush through its dispatcher")
                    .expect("flush the committed prefix")
            });
            assert!(flushed, "node {node} did not flush through op {last}");
            self.with_copy(node, |copy| {
                let journal = &copy.log.journal().inner;
                journal.set_ring_caps(capacity, bytes);
                assert!(
                    journal.repair_header(1).is_none() && journal.evicted_header(1).is_none(),
                    "node {node} retained op 1"
                );
            })
            .expect("each source member holds the prefix");
        }
    }

    fn assert_learner_installed(&self, node: u8, source_epoch: u64) {
        let sessions = self.sim.transfer_history.partition(self.namespace, node);
        assert!(
            sessions.iter().any(|session| {
                session.configuration_epoch == source_epoch
                    && self.source.contains(&session.donor)
                    && session.install == Some(InstallResult::Installed)
                    && session.applied_op == session.accepted_target
                    && session.applied_op.is_some_and(|op| op > 0)
                    && session.fetched_bytes > 0
                    && (session.spills > 0 || session.reused_bytes > 0)
            }),
            "learner {node} never installed the source segments at epoch {source_epoch}: {sessions:?}"
        );
    }

    fn assert_blocked_transfer(&self, node: u8) {
        let sessions = self.sim.transfer_history.partition(self.namespace, node);
        assert!(
            sessions
                .iter()
                .any(|session| !session.requested_ranges.is_empty()),
            "learner {node} never requested a chunk: {sessions:?}"
        );
        assert_eq!(
            self.sim
                .transfer_history
                .partition_counts(self.namespace, node)
                .nonempty_completions,
            0,
            "learner {node} installed while chunks were withheld"
        );
    }

    fn admit(&mut self) -> u64 {
        for _ in 0..SETUP_STEPS {
            let movement = MoveClusterPartition {
                request_id: ClusterRequestId::try_from(
                    (u128::from(self.namespace.inner()) << 64)
                        | (u128::from(self.streams().cluster_revision()) + 1),
                )
                .expect("request id"),
                expected_revision: self.streams().cluster_revision(),
                stream_id: u32::try_from(self.namespace.stream_id()).expect("stream id"),
                topic_id: u32::try_from(self.namespace.topic_id()).expect("topic id"),
                partition_id: u32::try_from(self.namespace.partition_id()).expect("partition id"),
                target_nodes: self
                    .target
                    .iter()
                    .map(|node| ClusterNodeId::try_from(*node).expect("node id"))
                    .collect(),
                primary_node: ClusterNodeId::try_from(self.primary_node).expect("node id"),
            };
            let reply = self.request(0, self.client.move_partition(&movement));
            let code = reply.as_ref().and_then(|reply| result_code(reply.body()));
            if code == Some(0) {
                return self
                    .streams()
                    .partition_move(self.namespace)
                    .expect("an admitted move names the partition")
                    .operation_id;
            }
            let retried = [
                IggyError::ClusterNodeStorageUnknown,
                IggyError::ClusterRevisionChanged,
                IggyError::TransientNotAccepted,
            ];
            assert!(
                code.is_none_or(|code| retried.iter().any(|error| error.as_code() == code)),
                "metadata refused the move to {:?}: {code:?}",
                self.target
            );
            for _ in 0..50 {
                self.sim.step();
            }
        }
        panic!("metadata never admitted the move to {:?}", self.target);
    }

    fn arm(&mut self, fault: Fault, record: &MoveRecord) -> bool {
        let Some(primary) = self.source_primary(record) else {
            return false;
        };
        let draining = self
            .with_copy(primary, |copy| copy.handover_drain_deadline().is_some())
            .unwrap_or(false);
        let mut backups = self.source.iter().copied().filter(|node| *node != primary);
        match fault {
            Fault::CutPrepareLost if draining => {
                for node in backups {
                    set_link_drops(&mut self.sim, primary, node, Some(is_moved_cut));
                }
            }
            Fault::CutCommitUnknown if draining => {
                for node in backups {
                    set_link_drops(&mut self.sim, node, primary, Some(is_moved_prepare_ok));
                }
            }
            Fault::DrainDeadline if record.phase == MovePhase::Staging => {
                for node in backups {
                    set_link_drops(&mut self.sim, node, primary, Some(is_moved_prepare_ok));
                }
                self.try_send();
            }
            Fault::RetainedDonor if draining => {
                let donor = backups
                    .find(|node| !self.target.contains(node))
                    .expect("a retained source copy");
                for node in self.incoming() {
                    for &peer in &self.source {
                        let drop = if peer == donor {
                            observe_donated_cut
                        } else {
                            is_moved_group
                        };
                        set_link_drops(&mut self.sim, peer, node, Some(drop));
                    }
                }
            }
            Fault::CutPrepareLost
            | Fault::CutCommitUnknown
            | Fault::DrainDeadline
            | Fault::RetainedDonor => return false,
            Fault::None
            | Fault::WithheldSegment
            | Fault::SourcePrimaryDuringDrain
            | Fault::SourcePrimaryAfterCut
            | Fault::TargetPrimaryBeforeConfirm
            | Fault::EveryTargetAfterConfirm
            | Fault::DelayedWitness
            | Fault::TargetBeforeSuperblock
            | Fault::HeldTarget
            | Fault::WithheldBody
            | Fault::RackPair => {}
        }
        true
    }

    fn trigger(&mut self, fault: Fault, record: &MoveRecord) -> Option<Held> {
        let staging = record.phase == MovePhase::Staging;
        let cut = matches!(record.phase, MovePhase::CutCommitted { .. });
        let confirmed = matches!(record.phase, MovePhase::Confirmed { .. });
        let crash = |nodes: Vec<u8>| Held {
            crashed: nodes,
            ..Held::default()
        };
        match fault {
            Fault::None => Some(Held::default()),
            Fault::WithheldSegment => Some(self.withhold_segments(&self.incoming())),
            Fault::SourcePrimaryDuringDrain => {
                let primary = self.source_primary(record)?;
                let draining = self.with_copy(primary, |copy| {
                    copy.handover_drain_deadline().is_some() && copy.open_cut().is_none()
                })?;
                (staging && draining).then(|| crash(vec![primary]))
            }
            Fault::SourcePrimaryAfterCut => {
                let entered = self.target.iter().any(|node| {
                    self.state(*node)
                        .is_some_and(|(_, _, epoch)| epoch == record.target.epoch)
                });
                let primary = self.source_primary(record)?;
                (cut && !entered).then(|| crash(vec![primary]))
            }
            Fault::TargetPrimaryBeforeConfirm => {
                let MovePhase::CutCommitted { cut_op, .. } = record.phase else {
                    return None;
                };
                let head = self.with_copy(self.primary_node, |copy| {
                    copy.consensus().sequencer().current_sequence()
                })?;
                (head <= cut_op).then(|| crash(vec![self.primary_node]))
            }
            Fault::EveryTargetAfterConfirm => confirmed.then(|| crash(self.target.clone())),
            Fault::DelayedWitness => cut.then(|| Held {
                isolated: Some(self.witness_node()),
                unwitnessed: Some(self.witness_node()),
                ..Held::default()
            }),
            Fault::CutPrepareLost | Fault::CutCommitUnknown | Fault::DrainDeadline => {
                self.interrupt_drain(fault, record)
            }
            Fault::TargetBeforeSuperblock => self
                .target
                .iter()
                .copied()
                .find(|node| {
                    self.state(*node)
                        .is_some_and(|(_, _, epoch)| epoch == record.target.epoch)
                        && self.recorded_epoch(*node) != Some(record.target.epoch)
                })
                .map(|node| crash(vec![node])),
            Fault::HeldTarget => ((confirmed || record.phase == MovePhase::Completed)
                && self
                    .target
                    .iter()
                    .all(|node| self.recorded_epoch(*node) == Some(record.target.epoch)))
            .then(|| Held {
                crashed: self
                    .target
                    .iter()
                    .copied()
                    .filter(|node| *node != self.primary_node)
                    .collect(),
                later: Some(self.primary_node),
                ..Held::default()
            }),
            Fault::WithheldBody => cut
                .then(|| {
                    let node = self.witness_node();
                    Held {
                        drops: (0..self.sim.replica_count)
                            .filter(|peer| *peer != node)
                            .map(|peer| (peer, node))
                            .collect(),
                        unwitnessed: Some(node),
                        ..Held::default()
                    }
                })
                .inspect(|held| {
                    for (from, to) in &held.drops {
                        set_link_drops(&mut self.sim, *from, *to, Some(is_moved_body));
                    }
                }),
            Fault::RackPair => cut.then(|| crash(self.rack_nodes(2))),
            Fault::RetainedDonor => {
                let primary = self.source_primary(record)?;
                let incoming = self.incoming();
                cut.then(|| Held {
                    crashed: vec![primary],
                    drops: incoming
                        .iter()
                        .flat_map(|node| self.source.iter().map(move |peer| (*peer, *node)))
                        .collect(),
                    staged: incoming,
                    ..Held::default()
                })
            }
        }
    }

    fn withhold_segments(&mut self, learners: &[u8]) -> Held {
        let mut held = Held::default();
        for &node in learners {
            for &peer in &self.source {
                set_link_drops(&mut self.sim, peer, node, Some(is_moved_chunk));
                held.drops.push((peer, node));
            }
        }
        held
    }

    fn interrupt_drain(&mut self, fault: Fault, record: &MoveRecord) -> Option<Held> {
        if record.phase != MovePhase::Staging {
            return None;
        }
        let primary = self.source_primary(record)?;
        let mut held = Held::default();
        if fault == Fault::DrainDeadline {
            if let Some(deadline) =
                self.with_copy(primary, IggyPartition::handover_drain_deadline)?
            {
                self.drain_deadline = Some(deadline);
                return None;
            }
            let deadline = self.drain_deadline?;
            assert!(
                self.sim.executor.timer().monotonic_now() >= deadline,
                "the drain reopened early"
            );
        } else {
            for &node in &self.source {
                let required = fault == Fault::CutCommitUnknown || node == primary;
                if self.with_copy(node, |copy| copy.open_cut().is_some())? != required {
                    return None;
                }
            }
            held.crashed.push(primary);
        }
        held.drops = self
            .source
            .iter()
            .filter(|node| **node != primary)
            .flat_map(|node| [(primary, *node), (*node, primary)])
            .collect();
        Some(held)
    }

    fn rack_nodes(&self, rack: u8) -> Vec<u8> {
        (0..self.sim.replica_count)
            .filter(|node| RACKS[usize::from(*node)] == rack)
            .collect()
    }

    fn source_primary(&self, record: &MoveRecord) -> Option<u8> {
        self.source.iter().copied().find(|node| {
            self.state(*node).is_some_and(|(status, primary, epoch)| {
                status == Status::Normal && primary && epoch == record.source.epoch
            })
        })
    }

    fn recorded_epoch(&self, node: u8) -> Option<u64> {
        let stores = self.sim.replicas[usize::from(node)]
            .partition_superblocks
            .borrow();
        let bytes = stores.get(&self.namespace)?.1.read_latest_sync()?;
        let state = VsrState::try_from(bytes.as_slice()).ok()?;
        Some(u64::from(state.configuration_epoch()))
    }

    fn incoming(&self) -> Vec<u8> {
        self.target
            .iter()
            .copied()
            .filter(|node| !self.source.contains(node))
            .collect()
    }

    /// Once the source drains, drop each frame of the moved group from the
    /// source to the incoming nodes, so the cut commits while no learner holds
    /// it. `true` once the drops are in place.
    fn cut_off_learners_at_drain(&mut self, record: &MoveRecord) -> bool {
        let drains = self.drains(record);
        if drains {
            self.set_learner_drops(Some(is_moved_group));
        }
        drains
    }

    fn committed_cut(&self, node: u8) -> Option<u64> {
        self.with_copy(node, |copy| copy.committed_cut().map(|(cut, ..)| cut.op))
            .flatten()
    }

    fn drains(&self, record: &MoveRecord) -> bool {
        self.source_primary(record).is_some_and(|primary| {
            self.with_copy(primary, |copy| copy.handover_drain_deadline().is_some()) == Some(true)
        })
    }

    fn set_learner_drops(&mut self, drops: Option<fn(&Packet) -> bool>) {
        for node in self.incoming() {
            self.set_source_drops(node, drops);
        }
    }

    fn set_source_drops(&mut self, node: u8, drops: Option<fn(&Packet) -> bool>) {
        for &peer in &self.source {
            if peer != node {
                set_link_drops(&mut self.sim, peer, node, drops);
            }
        }
    }

    fn witness_node(&self) -> u8 {
        *self
            .target
            .iter()
            .find(|node| **node != self.primary_node)
            .expect("a target backup")
    }

    fn check(&mut self, fault: Fault, cut_op: u64, target_epoch: u64) {
        assert_eq!(
            self.acks.last().map(|ack| ack.epoch),
            Some(target_epoch),
            "the new voters must acknowledge a write"
        );
        for ack in &self.acks {
            assert!(
                ack.epoch <= target_epoch,
                "unexpected epoch {} above {target_epoch}",
                ack.epoch
            );
            if ack.epoch < target_epoch {
                assert!(
                    ack.op <= cut_op,
                    "{fault:?}: the source acknowledged {} at op {} past its cut at {cut_op}",
                    ack.payload,
                    ack.op
                );
            } else {
                assert!(
                    ack.op > cut_op,
                    "{fault:?}: the target acknowledged {} at op {} at or below the cut at {cut_op}",
                    ack.payload,
                    ack.op
                );
            }
        }
        for node in self.incoming() {
            self.assert_learner_installed(node, target_epoch - 1);
        }
        for index in 0..self.target.len() {
            let node = self.target[index];
            assert_eq!(
                self.with_copy(node, |copy| copy
                    .handover()
                    .and_then(Handover::last_cut)
                    .map(|cut| cut.op)),
                Some(Some(cut_op)),
                "{fault:?}: node {node} holds another cut than the one metadata recorded"
            );
            self.assert_serves_acks(node, fault);
        }
        for node in self
            .source
            .iter()
            .filter(|node| !self.target.contains(node))
        {
            assert!(
                self.state(*node).is_none(),
                "{fault:?}: source-only node {node} still hosts the partition"
            );
        }
    }

    /// A request whose reply was lost may also have committed.
    fn assert_serves_acks(&mut self, node: u8, fault: Fault) {
        let expected: Vec<_> = self
            .acks
            .iter()
            .map(|ack| (ack.offset, ack.payload.as_str()))
            .collect();
        let served = polled(&mut self.sim, node, self.namespace);
        let actual: Vec<_> = served
            .iter()
            .filter(|(_, payload)| self.acks.iter().any(|ack| ack.payload == *payload))
            .map(|(offset, payload)| (*offset, payload.as_str()))
            .collect();
        assert_eq!(
            actual, expected,
            "{fault:?}: node {node} lost, reordered, duplicated or moved an acknowledged send"
        );
    }

    fn settle(&mut self, fault: Fault) {
        let last = self.acks.iter().map(|ack| ack.op).max().unwrap_or_default();
        for _ in 0..SETUP_STEPS {
            if self.target.iter().all(|node| {
                self.sim
                    .partition_consensus_state(usize::from(*node), self.namespace)
                    .is_some_and(|state| state.commit_min >= last)
            }) {
                return;
            }
            self.sim.step();
        }
        panic!(
            "{fault:?}: a target node never committed op {last}: {:?}",
            self.states()
        );
    }

    fn send_until_acked(&mut self) {
        for _ in 0..SETUP_STEPS / REPLY_STEPS {
            if self.try_send() {
                return;
            }
            for _ in 0..50 {
                self.sim.step();
            }
        }
        panic!("no configuration acknowledged a send: {:?}", self.states());
    }

    fn try_send(&mut self) -> bool {
        let Some(primary) = (0..self.sim.replica_count).find(|node| {
            !self.sim.is_crashed(*node)
                && self
                    .state(*node)
                    .is_some_and(|(status, primary, _)| status == Status::Normal && primary)
        }) else {
            return false;
        };
        let payload = format!("send-{}", self.sends);
        self.sends += 1;
        self.sim.discover_partition_contexts(&self.client);
        let request = self
            .client
            .send_messages(self.namespace, &[Bytes::from(payload.clone())]);
        let Some(reply) = self.request(primary, request) else {
            return false;
        };
        if reply.header().status != 0 || setup_reply_is_transient(&reply) {
            return false;
        }
        let epoch = self.state(primary).map_or(u64::MAX, |(_, _, epoch)| epoch);
        self.acks.push(Ack::from_reply(payload, &reply, epoch));
        true
    }

    fn request(
        &mut self,
        replica: u8,
        request: Message<iggy_binary_protocol::RoutedRequestHeader>,
    ) -> Option<Message<ReplyHeader>> {
        let request_id = request.header().request;
        self.sim
            .submit_request(self.client.client_id(), replica, request.into_generic());
        (0..REPLY_STEPS).find_map(|_| {
            self.sim
                .step()
                .into_iter()
                .find(|reply| reply.header().request == request_id)
        })
    }

    fn record(&self, operation_id: u64) -> MoveRecord {
        self.streams()
            .move_record(operation_id)
            .expect("metadata keeps the record of an admitted move")
    }

    /// The record as `node` applied it. A restarted node remounts its copies
    /// from the metadata it replays, not from the cluster's newest view.
    fn applied_record(&self, node: u8, operation_id: u64) -> Option<MoveRecord> {
        self.sim.replicas[usize::from(node)].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .move_record(operation_id)
    }

    /// Journal one more metadata prepare on `nodes`. A restarted node replays
    /// only through the commit point that its last journaled prepare carries.
    fn persist_applied_metadata(&mut self, nodes: &[u8]) {
        let request = self.client.create_stream(FOLLOW_UP_STREAM);
        let write = commit_write(&mut self.sim, self.client.client_id(), 0, request);
        let journaled = (0..SETUP_STEPS).any(|_| {
            self.sim.step();
            nodes.iter().all(|node| {
                self.sim
                    .metadata_consensus(usize::from(*node))
                    .is_some_and(|consensus| consensus.commit_min() >= write)
            })
        });
        assert!(journaled, "{nodes:?} never committed metadata op {write}");
    }

    fn streams(&self) -> &metadata::stm::stream::Streams {
        let replica = (0..self.sim.replica_count)
            .filter(|node| !self.sim.is_crashed(*node))
            .max_by_key(|node| {
                self.sim.replicas[usize::from(*node)].shards[0]
                    .plane
                    .metadata()
                    .applied_frontier()
                    .get()
            })
            .expect("a replica is up");
        self.sim.replicas[usize::from(replica)].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
    }

    fn with_copy<T>(
        &self,
        node: u8,
        read: impl FnOnce(&IggyPartition<SharedSimOutbox, SimSuperblock>) -> T,
    ) -> Option<T> {
        if self.sim.is_crashed(node) {
            return None;
        }
        self.sim.replicas[usize::from(node)]
            .partition_shard(self.namespace)
            .plane
            .partitions()
            .peek_by_ns(&self.namespace)
            .map(read)
    }

    fn state(&self, node: u8) -> Option<(Status, bool, u64)> {
        self.with_copy(node, |copy| {
            let consensus = copy.consensus();
            (!consensus.is_learner()).then(|| {
                (
                    consensus.status(),
                    consensus.is_primary(),
                    consensus.configuration_epoch(),
                )
            })
        })
        .flatten()
    }

    fn states(&self) -> Vec<Option<PartitionConsensusState>> {
        (0..self.sim.replica_count)
            .map(|node| {
                self.sim
                    .partition_consensus_state(usize::from(node), self.namespace)
            })
            .collect()
    }

    fn isolate(&mut self, node: u8, isolated: bool) {
        for peer in (0..self.sim.replica_count).filter(|peer| *peer != node) {
            for (from, to) in [(node, peer), (peer, node)] {
                self.sim.network.set_link_filter(
                    ProcessId::Replica(from),
                    ProcessId::Replica(to),
                    !isolated,
                );
            }
        }
    }
}

fn observe_donated_cut(packet: &Packet) -> bool {
    if packet.message.header().command == Command::RepairPrepare
        && is_moved_body(packet)
        && is_cut_body(packet)
    {
        DONATED_CUT.set(true);
    }
    prepare_for(packet, MOVED_GROUP.get()).is_some()
}

fn is_moved_group(packet: &Packet) -> bool {
    MessageBag::try_from(packet.message.clone())
        .is_ok_and(|message| message.routing().1 == MOVED_GROUP.get())
}

fn learner_progress(packet: &Packet) -> Option<u64> {
    let MessageBag::PrepareProgress(report) = MessageBag::try_from(packet.message.clone()).ok()?
    else {
        return None;
    };
    let header = report.header();
    (header.group == MOVED_GROUP.get()
        && header.replica == u8::MAX
        && header.kind == PrepareProgressHeader::REPLY
        && header.ready == 1)
        .then_some(header.received_op)
}

fn is_moved_chunk(packet: &Packet) -> bool {
    packet.message.header().command == Command::StateChunk && is_moved_group(packet)
}

fn is_moved_cut(packet: &Packet) -> bool {
    prepare_for(packet, MOVED_GROUP.get()).is_some() && is_cut_body(packet)
}

fn is_cut_body(packet: &Packet) -> bool {
    packet
        .message
        .as_slice()
        .get(HEADER_SIZE..)
        .and_then(|body| MachineCommand::decode(body).ok())
        .is_some_and(|command| command.kind == CUT_GROUP)
}

fn is_moved_body(packet: &Packet) -> bool {
    let command = packet.message.header().command;
    (command == Command::Prepare || command == Command::RepairPrepare)
        && bytemuck::checked::from_bytes::<PrepareHeader>(
            &packet.message.as_slice()[..size_of::<PrepareHeader>()],
        )
        .group
            == MOVED_GROUP.get()
}

fn is_moved_prepare_ok(packet: &Packet) -> bool {
    packet.message.header().command == Command::PrepareOk
        && bytemuck::checked::from_bytes::<PrepareOkHeader>(
            &packet.message.as_slice()[..size_of::<PrepareOkHeader>()],
        )
        .group
            == MOVED_GROUP.get()
}

fn placed_with_copies(
    seed: u64,
    nodes: u8,
    copies: u32,
    choose: &impl Fn(&[u8], &[u8]) -> Vec<u8>,
) -> Moving {
    let (mut sim, client) = sized_cluster(seed, nodes, 1);
    sim.bind_static_disks();
    sim.register_client_with_primary(&client);
    placed_in(sim, client, copies, choose)
}

/// Three copies that move one copy to a farther node, and `count` clients that
/// write next to the one that moves it. Links deliver in one step, so the source
/// commits more ops than any fixed lag before the learner can confirm them.
fn placed_with_writers(count: u8) -> (Moving, Vec<SimClient>) {
    const NODES: u8 = 4;
    const LEARNER_DELAY_STEPS: u64 = 1;
    MemoryPool::init_pool(&MemoryPoolSettings {
        enabled: false,
        size: IggyByteSize::default(),
        bucket_capacity: 1,
    });
    let mut clients: Vec<SimClient> = (0..=u128::from(count))
        .map(|id| SimClient::new(id + 1))
        .collect();
    let mut sim = Simulator::new(
        usize::from(NODES),
        clients.iter().map(SimClient::client_id),
        PacketSimulatorOptions {
            node_count: NODES,
            client_count: count + 1,
            seed: SHARED_SEED,
            ordered: true,
            ..PacketSimulatorOptions::default()
        },
    );
    sim.bind_static_disks();
    for client in &clients {
        sim.register_client_with_primary(client);
    }
    let mover = clients.pop().expect("one client more than writers");
    let mut moving = placed_in(sim, mover, COPIES, &|source, idle| {
        vec![source[0], source[1], idle[0]]
    });
    for writer in &clients {
        moving.sim.discover_partition_contexts(writer);
    }
    let learner = ProcessId::Replica(moving.target[2]);
    for &node in &moving.source {
        *moving
            .sim
            .network
            .link_extra_delay(ProcessId::Replica(node), learner) = LEARNER_DELAY_STEPS;
    }
    (moving, clients)
}

fn placed_in(
    mut sim: Simulator,
    client: SimClient,
    copies: u32,
    choose: &impl Fn(&[u8], &[u8]) -> Vec<u8>,
) -> Moving {
    let nodes = sim.replica_count;
    for request in [
        client.create_stream(STREAM),
        client.create_topic_with_factor(STREAM, TOPIC, 1, Some(copies)),
    ] {
        commit_write(&mut sim, client.client_id(), 0, request);
    }
    let namespace = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .namespace_from_partition(
            &WireIdentifier::named(STREAM).expect("stream name"),
            &WireIdentifier::named(TOPIC).expect("topic name"),
            0,
        )
        .expect("the topic has one partition");
    let created = |sim: &Simulator| {
        sim.replicas.iter().all(|replica| {
            let streams = replica.shards[0].plane.metadata().mux_stm.streams();
            streams.created_revision_for_namespace(namespace).is_some()
        })
    };
    for _ in 0..SETUP_STEPS {
        if created(&sim) {
            break;
        }
        sim.step();
    }
    assert!(created(&sim), "every replica applies the topic create");
    let streams = sim.replicas[0].shards[0].plane.metadata().mux_stm.streams();
    let source: Vec<u8> = streams
        .members_for_namespace(namespace)
        .flatten()
        .expect("a placed partition lists its members")
        .nodes()
        .to_vec();
    let idle: Vec<u8> = (0..nodes).filter(|node| !source.contains(node)).collect();
    let target = choose(&source, &idle);
    let primary_node = *target
        .iter()
        .find(|node| !source.contains(node))
        .or_else(|| target.first())
        .expect("the target names a node");
    MOVED_GROUP.set(namespace.inner());
    DONATED_CUT.set(false);
    sim.init_partition(namespace);
    Moving {
        sim,
        client,
        namespace,
        source,
        target,
        primary_node,
        acks: Vec::new(),
        sends: 0,
        drain_deadline: None,
    }
}

fn verify_retained_primary_down_across_rotations(fault: Fault) {
    for rotation in 0..3 {
        let _: Outage =
            serve_with_source_primary_down(fault, Requested::Incoming, &|source, idle| {
                let mut target = source.to_vec();
                target[2] = idle[0];
                target.rotate_left(rotation);
                target
            });
    }
}

/// Every departing slot, every target order and an incoming or retained
/// first target primary, with the source primary stopped at `fault`. The
/// stopped node is the departing one in some runs and a retained one in
/// others.
fn verify_every_departing_slot(fault: Fault) {
    let (mut departing_down, mut retained_down) = (0, 0);
    for departing in 0..3 {
        let retained = [(departing + 1) % 3, (departing + 2) % 3];
        for requested in [
            Requested::Incoming,
            Requested::Retained(retained[0]),
            Requested::Retained(retained[1]),
        ] {
            for rotation in 0..3 {
                let outage = serve_with_source_primary_down(fault, requested, &|source, idle| {
                    let mut target = source.to_vec();
                    target[departing] = idle[0];
                    target.rotate_left(rotation);
                    target
                });
                if outage.target.contains(&outage.stopped) {
                    retained_down += 1;
                } else {
                    departing_down += 1;
                }
            }
        }
    }
    assert!(
        departing_down > 0 && retained_down > 0,
        "{fault:?}: {departing_down} runs stopped a departing primary, {retained_down} a retained one"
    );
}

/// Stop the source primary at `fault` and require the surviving target
/// quorum to acknowledge a write while it stays down, then restart it and
/// require the move to complete with every acknowledged send in place.
fn serve_with_source_primary_down(
    fault: Fault,
    requested: Requested,
    choose: &impl Fn(&[u8], &[u8]) -> Vec<u8>,
) -> Outage {
    let mut moving = placed(SHARED_SEED, 4, choose);
    if let Requested::Retained(index) = requested {
        moving.primary_node = moving.source[index];
    }
    assert!(
        moving.target.contains(&moving.primary_node),
        "{requested:?} names node {} outside the target {:?}",
        moving.primary_node,
        moving.target
    );
    moving.send_stored_prefix();
    let operation_id = moving.admit();
    let mut armed = false;
    let mut stopped = None;
    let mut served = false;
    let mut cut_op = None;
    for step in 0..MOVE_STEPS {
        let record = moving.record(operation_id);
        if let MovePhase::CutCommitted { cut_op: op, .. }
        | MovePhase::Confirmed { cut_op: op, .. } = record.phase
        {
            cut_op = Some(op);
        }
        if !armed {
            armed = moving.arm(fault, &record);
        }
        if armed
            && stopped.is_none()
            && let Some(fired) = moving.trigger(fault, &record)
        {
            let victim = fired.crashed[0];
            moving.sim.replica_crash(victim);
            stopped = Some(victim);
            for from in 0..moving.sim.replica_count {
                for to in 0..moving.sim.replica_count {
                    set_link_drops(&mut moving.sim, from, to, None);
                }
            }
        }
        if step % 200 == 0
            && moving.try_send()
            && stopped.is_some()
            && moving
                .acks
                .last()
                .is_some_and(|ack| ack.epoch == record.target.epoch)
        {
            served = true;
            break;
        }
        moving.sim.step();
    }
    let victim = stopped.expect("fault fired and crashed the source primary");
    assert!(
        served,
        "{fault:?} {requested:?} source {:?} target {:?} primary {}: surviving target quorum never served while node {victim} stayed down; record={:?}, states={:?}",
        moving.source,
        moving.target,
        moving.primary_node,
        moving.record(operation_id),
        moving.states()
    );
    moving.sim.replica_restart(victim);
    let finished = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(operation_id).phase == MovePhase::Completed
    });
    assert!(
        finished,
        "{fault:?} {requested:?} target {:?}: move did not finish after restarting node {victim}; record={:?}, states={:?}",
        moving.target,
        moving.record(operation_id),
        moving.states()
    );
    moving.send_until_acked();
    moving.settle(Fault::None);
    moving.check(
        Fault::None,
        cut_op.expect("cut committed"),
        moving.record(operation_id).target.epoch,
    );
    Outage {
        source: moving.source,
        target: moving.target,
        stopped: victim,
    }
}

#[test]
fn given_a_retained_primary_when_stopped_after_journaling_should_serve_on_survivors() {
    verify_retained_primary_down_across_rotations(Fault::CutCommitUnknown);
}

#[test]
fn given_a_retained_primary_when_stopped_after_cut_report_should_serve_on_survivors() {
    verify_retained_primary_down_across_rotations(Fault::SourcePrimaryAfterCut);
}

#[test]
fn given_any_departing_slot_when_the_source_primary_stops_after_journaling_should_serve_on_survivors()
 {
    verify_every_departing_slot(Fault::CutCommitUnknown);
}

#[test]
fn given_any_departing_slot_when_the_source_primary_stops_after_cut_report_should_serve_on_survivors()
 {
    verify_every_departing_slot(Fault::SourcePrimaryAfterCut);
}

/// The schedule the review reported: [0, 1, 2] to [1, 3, 0] led first by 3,
/// with retained node 0 down, and [0, 1, 3] as the control.
#[test]
fn given_the_reported_order_when_retained_node_zero_stays_down_should_serve_on_survivors() {
    for fault in [Fault::CutCommitUnknown, Fault::SourcePrimaryAfterCut] {
        for order in [[1, 3, 0], [0, 1, 3]] {
            let outage =
                serve_with_source_primary_down(fault, Requested::Incoming, &|_, _| order.to_vec());
            assert_eq!(
                (outage.source.as_slice(), outage.stopped),
                (&[0, 1, 2][..], 0),
                "{fault:?} {order:?}: the run must reproduce the reported source and stopped node"
            );
        }
    }
}

#[test]
fn given_one_copy_when_moving_quiet_and_under_load_should_complete_and_keep_messages() {
    for send_every in [None, Some(5usize)] {
        let mut moving = placed_with_copies(SHARED_SEED, 3, 1, &|_, idle| vec![idle[0]]);
        moving.send_stored_prefix();
        let offset = moving.acks[1].offset;
        let bookmark = moving.client.store_consumer_offset(
            moving.namespace,
            KIND_CONSUMER,
            0,
            offset,
            AckLevel::Quorum,
        );
        let reply = moving
            .request(moving.source[0], bookmark)
            .expect("offset reply");
        assert_eq!(reply.header().status, 0, "offset write must commit");
        let op = moving.admit();
        complete_single_copy(&mut moving, op, send_every);
        assert_eq!(
            moving.with_copy(moving.target[0], |copy| copy
                .get_consumer_offset(PollingConsumer::Consumer(0, 0))),
            Some(Some(offset))
        );
    }
}

#[test]
fn given_one_copy_without_repair_retention_when_moving_should_stage_from_stored_segments() {
    let mut moving = placed_with_copies(SHARED_SEED, 3, 1, &|_, idle| vec![idle[0]]);
    moving.send_stored_prefix();
    let source = moving.source[0];
    moving
        .with_copy(source, |copy| {
            let journal = &copy.log.journal().inner;
            for ack in &moving.acks {
                assert!(
                    journal.repair_header(ack.op).is_none()
                        && journal.evicted_header(ack.op).is_none(),
                    "retained op {}",
                    ack.op
                );
            }
        })
        .expect("singleton holds the stored prefix");
    let target = moving.target[0];
    DROPPED_PROGRESS.set(false);
    set_link_drops(
        &mut moving.sim,
        target,
        source,
        Some(|packet| {
            learner_progress(packet).is_some_and(|applied| applied > 0)
                && !DROPPED_PROGRESS.replace(true)
        }),
    );
    let op = moving.admit();
    assert!(
        (0..SETUP_STEPS).any(|_| {
            moving.sim.step();
            DROPPED_PROGRESS.get()
        }),
        "the first post-install confirmation was not dropped"
    );
    let record = moving.record(op);
    moving.assert_learner_installed(target, record.source.epoch);
    assert_eq!((record.phase, record.staged_nodes), (MovePhase::Staging, 0));
    complete_single_copy(&mut moving, op, None);
    assert_eq!(
        moving
            .sim
            .transfer_history
            .partition_counts(moving.namespace, target)
            .nonempty_completions,
        1,
        "a lost progress report must not restart the transfer"
    );
}

fn complete_single_copy(moving: &mut Moving, op: u64, send_every: Option<usize>) {
    let mut cut = None;
    for step in 0..MOVE_STEPS {
        let record = moving.record(op);
        match record.phase {
            MovePhase::CutCommitted { cut_op, .. } | MovePhase::Confirmed { cut_op, .. } => {
                cut = Some(cut_op);
            }
            MovePhase::Completed => break,
            MovePhase::Staging => {}
            MovePhase::Cancelling | MovePhase::Abandoned => {
                panic!("a single copy move was cancelled")
            }
        }
        if let Some(interval) = send_every
            && step % interval == 0
        {
            moving.try_send();
        }
        moving.sim.step();
    }
    assert_eq!(
        moving.record(op).phase,
        MovePhase::Completed,
        "single-copy move (send_every={send_every:?}) did not complete: {:?}, states={:?}",
        moving.record(op),
        moving.states()
    );
    moving.send_until_acked();
    moving.settle(Fault::None);
    moving.check(
        Fault::None,
        cut.expect("cut committed"),
        moving.record(op).target.epoch,
    );
}
