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

use super::journal_store::{CrashableDisk, StoreCall, StoreFault};
use super::{
    COPIES, Cluster, Guards, NODES, ORDERS, Patience, REPLICATED_STREAM, REPLICATED_TOPIC,
    REPLY_STEPS, ROLLING_SEEDS, SENDS_PER_STOP, SETTLE_STEPS, Topology, metadata_primary,
    step_until,
};
use crate::storage::{Crash, SimStorage, StorageOperation};
use iggy_common::Durability;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::Duration;
use tempfile::TempDir;
use tokio::task::unconstrained;
use upgrade::assessment::{AssessmentRequest, ControlProof, Supervision, assess};
use upgrade::catalog::{candidate_identity, compiled_matrix};
use upgrade::cluster_control::fake::{
    Call, Event, FakeWorld, Fault, GraceExpiry, Twist, WorldState,
};
use upgrade::ids::{Digest, NodeSlot};
use upgrade::journal::{
    ControlJournal, IntendedEffect, JournalEntry, JournalState, RecoveryCause, RecoveryChoice,
    StepIntent, StepOutcome,
};
use upgrade::matrix::{DeploymentProfile, StepMode};
use upgrade::release::ActivationLevel;
use upgrade::rolling::{
    RollProgress, RollingController, RollingPlan, RollingPolicy, deployment_observation,
    rolling_plan, survey,
};
use upgrade::supervisor::SelectedExecutable;

const IMAGE: Digest = Digest([7; 32]);
type Controller = RollingController<FakeWorld, FakeWorld>;

fn controller(world: &FakeWorld, journal: ControlJournal<RollingPlan>) -> Controller {
    RollingController::new(
        journal,
        world.clone(),
        world.clone(),
        RollingPolicy {
            poll_interval: Duration::from_millis(10),
            stop_budget: Duration::from_secs(2),
            rejoin_budget: Duration::from_secs(2),
            request_budget: Duration::from_secs(2),
        },
        Supervision::ExclusiveLocal,
    )
}

async fn accepted(
    directory: &Path,
    order: [u8; 3],
    journal: ControlJournal<RollingPlan>,
) -> (FakeWorld, Controller) {
    let identity = candidate_identity().expect("candidate");
    let world = FakeWorld::new(3, IMAGE, BTreeMap::from([(IMAGE, identity.clone())]));
    let survey = survey(&world, &mut world.clone())
        .await
        .expect("fresh survey");
    let request = AssessmentRequest {
        target: identity.key.clone(),
        profile: DeploymentProfile {
            replica_auth: false,
            activation_level: ActivationLevel(1),
            installed_client_protocols: BTreeSet::new(),
            accepted_modes: BTreeSet::from([StepMode::Rolling]),
        },
    };
    let control = ControlProof {
        supervision: Supervision::ExclusiveLocal,
        restart_policies_disabled: true,
    };
    let assessment = assess(
        &compiled_matrix().expect("catalog"),
        &request,
        &deployment_observation(&survey),
        &control,
    )
    .expect("assessment");
    let target = SelectedExecutable {
        path: directory.join("iggy-server"),
        digest: IMAGE,
        identity,
    };
    let slots = order.into_iter().map(|node| NodeSlot(node + 1)).collect();
    let plan = rolling_plan(&survey, target, Some(slots)).expect("roll");
    let mut driver = controller(&world, journal);
    let _generation = driver.accept(plan, &assessment).expect("accept");
    (world, driver)
}

struct Recovery {
    directory: TempDir,
    world: FakeWorld,
    controller: Controller,
}

impl Recovery {
    async fn new(order: [u8; 3]) -> Self {
        let directory = TempDir::new().expect("journal directory");
        let (journal, _) = ControlJournal::open(directory.path()).expect("journal");
        let (world, controller) = accepted(directory.path(), order, journal).await;
        Self {
            directory,
            world,
            controller,
        }
    }

    async fn interrupt(&mut self, resume: bool) -> StepIntent {
        tokio::select! {
            result = self.controller.drive(resume) => panic!("missing interruption: {result:?}"),
            () = self.world.crashed() => {}
        }
        let plan = self
            .controller
            .journal()
            .state()
            .open_plan()
            .expect("open plan");
        plan.outstanding().expect("interrupted intent").clone()
    }

    fn reopen(self) -> Self {
        let Self {
            directory,
            world,
            controller: old,
        } = self;
        let term = old.journal().term();
        let state = old.journal().state().open_plan().expect("open").clone();
        drop(old);
        let (mut journal, _) =
            ControlJournal::open(directory.path()).expect("recover the interrupted journal");
        assert!(journal.term().0 > term.0);
        let expired_claim = journal.append_as(
            term,
            JournalEntry::CancelRequested {
                generation: state.generation,
            },
        );
        assert!(
            matches!(
                expired_claim,
                Err(upgrade::journal::JournalError::Conflict(
                    upgrade::journal::Conflict::StaleTerm { .. }
                ))
            ),
            "{expired_claim:?}"
        );
        assert_eq!(journal.state().open_plan(), Some(&state));
        let next = controller(&world, journal);
        Self {
            directory,
            world,
            controller: next,
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_supervisor_crash_after_each_effect_when_replaying_should_match_the_checkpointed_cluster()
 {
    for (seed, order) in ROLLING_SEEDS.into_iter().zip(ORDERS) {
        let mut recovery = Recovery::new(order).await;
        let mut cluster = Cluster::build(seed, Patience::Settle, Topology::Checkpointing);
        cluster.force_checkpoint();
        let mut donors = BTreeSet::new();
        for (index, node) in order.into_iter().enumerate() {
            let slot = NodeSlot(node + 1);
            for call in [Call::Open, Call::Stop, Call::Start, Call::Cancel] {
                recovery.world.fault(call, index + 1, Fault::CrashAfter);
            }
            let opening = recovery.interrupt(false).await;
            assert_eq!(opening.target.slot, slot);
            assert_eq!(opening.effect, IntendedEffect::OpenMaintenance);
            let budget = cluster.patience.steps(SETTLE_STEPS);
            cluster
                .await_caught_up(&[], budget)
                .unwrap_or_else(|error| cluster.fail(&error));
            if donors.contains(&node) {
                cluster.counts.donor_handoffs += 1;
            }
            let primary = metadata_primary(&cluster.sim);
            let partitions = cluster.partition_primaries();
            let window = cluster
                .open_window(node)
                .unwrap_or_else(|error| cluster.fail(&error));
            cluster
                .await_safe_stop(node, window)
                .unwrap_or_else(|error| cluster.fail(&error));
            cluster.note_handoffs(node, primary, &partitions);
            recovery = recovery.reopen();
            let stop = recovery.interrupt(false).await;
            assert_eq!(stop.target.slot, slot);
            assert_eq!(stop.effect, IntendedEffect::StopProcess);
            cluster
                .stop(node)
                .unwrap_or_else(|error| cluster.fail(&error));
            cluster
                .work_while_down(node)
                .unwrap_or_else(|error| cluster.fail(&error));
            recovery = recovery.reopen();
            let progress = recovery
                .controller
                .drive(false)
                .await
                .expect("resolve stop");
            let RollProgress::Halted(reason) = progress else {
                panic!("stop outcome must remain unknown at {slot} seed {seed}")
            };
            assert_eq!(reason.cause, RecoveryCause::StopOutcomeUnknown);
            assert_eq!(recovery.world.snapshot().events.len(), 2 * index + 1);
            let start = recovery.interrupt(true).await;
            assert_eq!(start.target.slot, slot);
            assert!(matches!(
                start.effect,
                IntendedEffect::StartProcess { executable: IMAGE }
            ));
            cluster
                .restart(node)
                .unwrap_or_else(|error| cluster.fail(&error));
            donors = cluster
                .await_rejoined(node)
                .unwrap_or_else(|error| cluster.fail(&error));
            recovery = recovery.reopen();
            let close = recovery.interrupt(false).await;
            assert_eq!(close.target.slot, slot);
            assert_eq!(close.effect, IntendedEffect::CloseMaintenance);
            cluster
                .close_window(window)
                .unwrap_or_else(|error| cluster.fail(&error));
            cluster
                .replay_receipts()
                .unwrap_or_else(|error| cluster.fail(&error));
            cluster
                .check_every_node()
                .unwrap_or_else(|error| cluster.fail(&error));
            recovery = recovery.reopen();
        }
        assert_eq!(
            recovery.controller.drive(false).await.expect("complete"),
            RollProgress::Completed
        );
        let state = recovery.world.snapshot();
        assert_eq!(state.most_down, 1);
        assert!(state.active.is_none());
        assert_eq!(state.events.len(), 6);
        for (pair, node) in state.events.as_chunks::<2>().0.iter().zip(order) {
            assert!(
                matches!(pair,[Event::Stopped(slot,_),Event::Started(other,IMAGE)] if *slot==NodeSlot(node+1) && slot==other),
                "{pair:?}"
            );
        }
        super::assert_rolled(&cluster.counts, &cluster.describe());
    }
}

#[tokio::test(start_paused = true)]
async fn given_an_interrupted_owner_claim_when_reopening_should_resolve_the_same_window_before_dispatch()
 {
    for retained in [0, 2, 35, usize::MAX] {
        let mut recovery = Recovery::new(ORDERS[2]).await;
        recovery.world.fault(Call::Open, 1, Fault::CrashAfter);
        let intent = recovery.interrupt(false).await;
        let Recovery {
            directory,
            controller: old,
            world,
        } = recovery;
        let original = old.journal().term();
        drop(old);
        let records = directory.path().join("records.0");
        let synced = fs::read(&records).expect("committed frames");
        let (claimed, _) =
            ControlJournal::<RollingPlan>::open(directory.path()).expect("owner claim");
        let claimed_term = claimed.term();
        drop(claimed);
        let bytes = fs::read(&records).expect("owner frame");
        assert!(bytes.starts_with(&synced));
        let suffix = &bytes[synced.len()..];
        let count = retained.min(suffix.len());
        let mut file = OpenOptions::new()
            .truncate(true)
            .write(true)
            .open(&records)
            .unwrap();
        file.write_all(&synced).unwrap();
        file.write_all(&suffix[..count]).unwrap();
        file.sync_all().unwrap();
        drop(file);
        let intact = count == suffix.len();
        let recovered =
            ControlJournal::<RollingPlan>::inspect(directory.path()).expect("valid prefix");
        assert_eq!(recovered.term, if intact { claimed_term } else { original });
        assert_eq!(recovered.open_plan().unwrap().outstanding(), Some(&intent));
        let (journal, report) = ControlJournal::open(directory.path()).expect("reclaim");
        assert_eq!(journal.term().0, recovered.term.0 + 1);
        assert_eq!(
            report.discarded_torn_bytes,
            if intact { 0 } else { count as u64 }
        );
        assert_eq!(world.snapshot().events, Vec::<Event>::new());
        let mut driver = controller(&world, journal);
        assert_eq!(
            driver.drive(false).await.expect("finish"),
            RollProgress::Completed
        );
        assert_eq!(world.snapshot().operations.len(), 3);
        assert_eq!(world.snapshot().events.len(), 6);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_pending_stop_when_pid_is_reused_or_window_is_revoked_should_keep_the_remaining_voters_up()
 {
    for replace in [true, false] {
        let mut recovery = Recovery::new([1, 2, 0]).await;
        recovery.world.fault(Call::Stop, 1, Fault::CrashBefore);
        let stop = recovery.interrupt(false).await;
        let slot = stop.target.slot;
        if replace {
            let previous = recovery.world.snapshot().nodes[&slot]
                .process
                .expect("initial process");
            recovery.world.apply(Twist::ExternalRestart(slot));
            let mut state = recovery.world.state();
            let process = state
                .nodes
                .get_mut(&slot)
                .unwrap()
                .process
                .as_mut()
                .unwrap();
            process.pid = previous.pid;
            process.boot =
                upgrade::supervisor::boot_identity(process.kernel_boot, process.pid, process.start);
            let actual = process.boot;
            drop(state);
            assert_ne!(actual, previous.boot);
        } else {
            let mut state = recovery.world.state();
            let operation = state.active.expect("active window");
            state.operations.get_mut(&operation).unwrap().state =
                iggy_common::ClusterOperationState::Cancelled;
        }
        let mut resumed = recovery.reopen();
        assert!(matches!(
            resumed.controller.drive(false).await.expect("check"),
            RollProgress::Halted(_)
        ));
        assert_eq!(resumed.world.snapshot().events, Vec::<Event>::new());
        assert_eq!(resumed.world.snapshot().most_down, 0);
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Writeback {
    Unsynced,
    Dropped,
    Cached,
    Synced,
}

async fn lose_writeback(prefix: &[u8], records: &[u8], writeback: Writeback) -> Vec<u8> {
    let path = Path::new("/records.0");
    let storage = SimStorage::default();
    let mut file = storage.open(path, OpenMode::Create).await.unwrap();
    file.write(0, prefix.to_vec()).await.unwrap();
    file.sync().await.unwrap();
    storage.sync_directory(Path::new("/")).await.unwrap();
    let tail = records.strip_prefix(prefix).expect("append-only journal");
    assert!(
        records.len() > prefix.len(),
        "the interrupted result must append at least one frame"
    );
    file.write(prefix.len() as u64, tail.to_vec())
        .await
        .unwrap();
    match writeback {
        Writeback::Unsynced => {}
        Writeback::Dropped => {
            storage.fail_writeback(path).unwrap();
            assert!(file.sync().await.is_err());
        }
        Writeback::Cached => {
            storage.fail_writeback_keeping_cache();
            assert!(file.sync().await.is_err());
        }
        Writeback::Synced => file.sync().await.unwrap(),
    }
    storage.crash(Crash::Process);
    let reopened = storage.open(path, OpenMode::Read).await.unwrap();
    let visible = if writeback == Writeback::Dropped {
        prefix
    } else {
        records
    };
    assert_eq!(reopened.length().await.unwrap(), visible.len() as u64);
    assert_eq!(reopened.read(0, visible.len()).await.unwrap(), visible);
    storage.crash(Crash::PowerLoss);
    assert!(reopened.length().await.is_err());
    let disk = storage.open(path, OpenMode::Read).await.unwrap();
    let length = usize::try_from(disk.length().await.unwrap()).unwrap();
    let bytes = disk.read(0, length).await.unwrap();
    assert_eq!(
        bytes,
        if writeback == Writeback::Synced {
            records
        } else {
            prefix
        }
    );
    bytes
}

#[tokio::test(start_paused = true)]
async fn given_a_completed_stop_when_writeback_loses_the_owner_or_outcome_should_reconcile_once() {
    for mode in [
        Writeback::Unsynced,
        Writeback::Dropped,
        Writeback::Cached,
        Writeback::Synced,
    ] {
        for owner_synced in [false, true] {
            let mut recovery = Recovery::new([1, 2, 0]).await;
            recovery.world.fault(Call::Stop, 1, Fault::CrashAfter);
            let stop = recovery.interrupt(false).await;
            assert_eq!(stop.effect, IntendedEffect::StopProcess);
            let records = recovery.directory.path().join("records.0");
            let before = fs::read(&records).unwrap();
            let original = recovery.controller.journal().term();
            recovery = recovery.reopen();
            let claimed = recovery.controller.journal().term();
            let owner = fs::read(&records).unwrap();
            let expected = recovery.controller.drive(false).await.unwrap();
            assert!(
                matches!(&expected,RollProgress::Halted(reason) if reason.cause==RecoveryCause::StopOutcomeUnknown)
            );
            let Recovery {
                world,
                controller: old,
                directory,
            } = recovery;
            let resolved = fs::read(&records).unwrap();
            drop(old);
            let prefix = if owner_synced { &owner } else { &before };
            let survives = lose_writeback(prefix, &resolved, mode).await;
            fs::write(&records, survives).unwrap();
            let observed = ControlJournal::<RollingPlan>::inspect(directory.path()).unwrap();
            let outcome_synced = mode == Writeback::Synced;
            assert_eq!(
                observed.term,
                if owner_synced || outcome_synced {
                    claimed
                } else {
                    original
                }
            );
            let plan = observed.open_plan().unwrap();
            assert_eq!(plan.outstanding(), (!outcome_synced).then_some(&stop));
            assert_eq!(plan.recovery.is_some(), outcome_synced);
            let (journal, _) = ControlJournal::open(directory.path()).unwrap();
            assert_eq!(journal.term().0, observed.term.0 + 1);
            let mut resumed = controller(&world, journal);
            assert_eq!(resumed.drive(false).await.unwrap(), expected);
            assert_eq!(world.snapshot().events.len(), 1);
            assert_eq!(resumed.drive(true).await.unwrap(), RollProgress::Completed);
            let state = world.snapshot();
            assert_eq!(state.most_down, 1);
            assert_eq!(state.events.len(), 6);
            assert_eq!(state.operations.len(), 3);
            assert!(state.active.is_none());
            assert_eq!(
                state
                    .events
                    .iter()
                    .filter(
                        |event| matches!(event,Event::Stopped(slot,_) if *slot==stop.target.slot)
                    )
                    .count(),
                1
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_failed_journal_call_at_every_boundary_when_the_supervisor_dies_should_resume_without_repeating_an_effect()
 {
    let order = ORDERS[3];
    let mut clean = CrashableRoll::new(order).await;
    let first = clean.disk.calls().len();
    assert_eq!(
        clean.controller.drive(false).await.expect("clean roll"),
        RollProgress::Completed
    );
    let calls = clean.disk.calls();
    let stamps = clean.disk.stamps();
    let reference = clean.world.snapshot();
    assert_eq!(reference.events.len(), 6);
    let (mut intents, mut results) = (0, 0);
    for call in first..calls.len() {
        let appended = matches!(calls[call], StoreCall::Append(_));
        if appended
            && stamps
                .get(call + 1)
                .is_some_and(|next| *next > stamps[call])
        {
            intents += 1;
        }
        if appended && stamps[call] > stamps[call - 1] {
            results += 1;
        }
        for fault in StoreFault::ALL {
            for crash in [Crash::Process, Crash::PowerLoss] {
                let context = format!("call {call} {:?} {fault:?} {crash:?}", calls[call]);
                let mut roll = CrashableRoll::new(order).await;
                roll.disk.fail(call, fault);
                let failed = roll.controller.drive(false).await;
                assert!(failed.is_err(), "{context}: {failed:?}");
                assert!(!roll.disk.armed(), "{context}");
                assert_eq!(roll.disk.calls()[..=call], calls[..=call], "{context}");
                assert_eq!(
                    effects(&roll.world),
                    stamps[call],
                    "{context}: an effect followed a failed journal call"
                );
                let durable = roll.controller.journal().state().next_sequence.0;
                let (mut resumed, recovered) = roll.reopen(crash);
                if appended {
                    let kept = matches!(
                        (fault, crash),
                        (StoreFault::After, _)
                            | (StoreFault::SyncFailedKeepingCache, Crash::Process)
                    );
                    assert_eq!(
                        recovered.next_sequence.0,
                        durable + u64::from(kept),
                        "{context}"
                    );
                }
                let progress = finish(&mut resumed.controller, &resumed.world).await;
                assert_eq!(progress.last(), Some(&RollProgress::Completed), "{context}");
                assert_same_roll(&resumed.world, &reference, &context);
            }
        }
    }
    assert_eq!((intents, results), (12, 12));
}

#[tokio::test(start_paused = true)]
async fn given_a_supervisor_death_between_intent_effect_and_result_when_reopening_should_decide_as_the_file_journal()
 {
    for call in [Call::Open, Call::Stop, Call::Start, Call::Cancel] {
        for fault in [Fault::CrashBefore, Fault::CrashAfter] {
            for nth in 1..=3 {
                let context = format!("{call:?} {nth} {fault:?}");
                let mut production = Recovery::new(ORDERS[1]).await;
                production.world.fault(call, nth, fault);
                let interrupted = production.interrupt(false).await;
                let mut production = production.reopen();
                let expected = finish(&mut production.controller, &production.world).await;
                let reference = production.world.snapshot();
                for crash in [Crash::Process, Crash::PowerLoss] {
                    let mut roll = CrashableRoll::new(ORDERS[1]).await;
                    roll.world.fault(call, nth, fault);
                    tokio::select! {
                        result = roll.controller.drive(false) => panic!("{context}: missing interruption {result:?}"),
                        () = roll.world.crashed() => {}
                    }
                    let (mut resumed, recovered) = roll.reopen(crash);
                    let outstanding = recovered
                        .open_plan()
                        .and_then(|plan| plan.outstanding())
                        .expect("the death leaves the step outstanding");
                    assert_eq!(
                        (outstanding.step, outstanding.target, outstanding.effect),
                        (interrupted.step, interrupted.target, interrupted.effect),
                        "{context} {crash:?}"
                    );
                    let decided = finish(&mut resumed.controller, &resumed.world).await;
                    assert_eq!(decided, expected, "{context} {crash:?}");
                    assert_same_roll(&resumed.world, &reference, &context);
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_wal_delay_and_a_forced_stop_when_rolling_both_policies_should_hold_recovery_and_keep_every_acknowledged_send()
 {
    // A simulator tick must drain all runnable tasks. Tokio can otherwise
    // defer ready partition mutex wakes until the outer test yields.
    unconstrained(stop_with_unknown_outcome(StopDisposition::Forced)).await;
}

#[tokio::test(start_paused = true)]
async fn given_wal_delay_and_a_lost_stop_reply_when_rolling_both_policies_should_hold_recovery_and_keep_every_acknowledged_send()
 {
    unconstrained(stop_with_unknown_outcome(StopDisposition::LostReply)).await;
}

#[tokio::test(start_paused = true)]
async fn given_a_crash_before_stop_dispatch_authorization_when_cancelled_should_withhold_and_keep_source()
 {
    for crash in [Crash::Process, Crash::PowerLoss] {
        let mut roll = CrashableRoll::new(ORDERS[3]).await;
        let slot = NodeSlot(ORDERS[3][0] + 1);
        let original_boot = roll.world.snapshot().nodes[&slot]
            .process
            .expect("planned voter running")
            .boot;
        // Call::Members #1 is survey, #2 is open_gate, #3 is stop's stop_gate;
        // #4 runs inside settle_stop after StopPrepared and before StopDispatchAuthorized.
        roll.world.fault(Call::Members, 4, Fault::CrashBefore);
        tokio::select! {
            result = roll.controller.drive(false) => panic!("{crash:?}: missing crash: {result:?}"),
            () = roll.world.crashed() => {}
        }
        let (mut resumed, recovered) = roll.reopen(crash);
        let prepared = recovered
            .open_plan()
            .and_then(|plan| plan.steps.last())
            .is_some_and(|step| step.stop_prepared);
        assert!(
            prepared,
            "{crash:?}: stop must remain prepared before dispatch authorization"
        );
        resumed.controller.request_cancel().expect("cancel");
        let progress = resumed.controller.drive(true).await.expect("resume cancel");
        assert_eq!(progress, RollProgress::Cancelled, "{crash:?}");
        let state = resumed.world.snapshot();
        assert_eq!(state.active, None, "{crash:?}");
        assert!(state.events.is_empty(), "{crash:?}: {:?}", state.events);
        assert_eq!(
            state.nodes[&slot].process.map(|process| process.boot),
            Some(original_boot),
            "{crash:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_restarted_slot_not_ready_when_another_voter_is_lost_should_halt_on_the_lost_voter()
{
    let mut roll = CrashableRoll::new(ORDERS[3]).await;
    roll.world.state().rejoin_reads = u32::MAX;
    roll.world.twist(Call::Start, 1, Twist::Lose(NodeSlot(3)));

    let progress = roll.controller.drive(false).await.expect("drive");

    let RollProgress::Halted(halt) = progress else {
        panic!("expected halt on lost voter, got {progress:?}");
    };
    assert_eq!(halt.cause, RecoveryCause::AnotherNodeLost);
    assert_eq!(halt.slot, Some(NodeSlot(3)));
    assert_eq!(halt.choice, RecoveryChoice::RestoreNodeThenResume);
}

#[tokio::test(start_paused = true)]
async fn given_no_primary_during_final_checks_when_driving_should_retry_and_complete() {
    let mut roll = CrashableRoll::new(ORDERS[3]).await;
    roll.world.fault(Call::Cancel, 3, Fault::CrashAfter);
    tokio::select! {
        result = roll.controller.drive(false) => panic!("missing crash after close: {result:?}"),
        () = roll.world.crashed() => {}
    }
    let (mut resumed, _) = roll.reopen(Crash::Process);
    resumed.world.fault_next(Call::Members, Fault::Refuse);

    let progress = resumed
        .controller
        .drive(false)
        .await
        .expect("final checks must retry transient NoPrimary");

    assert_eq!(progress, RollProgress::Completed);
}

/// How the supervisor learns that the first stop of a roll ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StopDisposition {
    /// The grace period expired and the supervisor escalated.
    Forced,
    /// The stop happened and its reply was lost.
    LostReply,
}

/// A roll whose supervisor journal lives on a crashable disk.
struct CrashableRoll {
    _deployment: TempDir,
    disk: CrashableDisk,
    world: FakeWorld,
    controller: Controller,
}

impl CrashableRoll {
    async fn new(order: [u8; 3]) -> Self {
        let deployment = TempDir::new().expect("deployment directory");
        let disk = CrashableDisk::new(&deployment.path().join("journal"));
        let (journal, _) = ControlJournal::open_store(disk.store()).expect("journal");
        let (world, controller) = accepted(deployment.path(), order, journal).await;
        let observed = world.clone();
        disk.observe(move || effects(&observed));
        Self {
            _deployment: deployment,
            disk,
            world,
            controller,
        }
    }

    /// The supervisor dies, then a new one reads and reopens the same disk.
    fn reopen(self, crash: Crash) -> (Self, JournalState<RollingPlan>) {
        let Self {
            _deployment: deployment,
            disk,
            world,
            controller: old,
        } = self;
        drop(old);
        disk.crash(crash);
        let recovered = ControlJournal::<RollingPlan>::inspect_store(&*disk.store())
            .expect("the durable prefix");
        let (journal, _) = ControlJournal::open_store(disk.store()).expect("reopen the journal");
        assert_eq!(journal.term().0, recovered.term.0 + 1);
        let next = controller(&world, journal);
        (
            Self {
                _deployment: deployment,
                disk,
                world,
                controller: next,
            },
            recovered,
        )
    }
}

/// Every effect the world shows: stops, starts, opened and closed windows.
fn effects(world: &FakeWorld) -> usize {
    let state = world.snapshot();
    state.events.len()
        + state.operations.len()
        + state
            .operations
            .values()
            .filter(|operation| operation.cancel_request.is_some())
            .count()
}

/// Drive to the end, taking the explicit recovery each unknown stop requires.
async fn finish(controller: &mut Controller, world: &FakeWorld) -> Vec<RollProgress> {
    let mut seen = Vec::new();
    let mut progress = controller.drive(false).await.expect("resume");
    while let RollProgress::Halted(halt) = &progress {
        assert_eq!(halt.cause, RecoveryCause::StopOutcomeUnknown, "{halt:?}");
        assert!(seen.len() < 3, "{seen:?}");
        let before = world.snapshot().events;
        assert_eq!(controller.drive(false).await.expect("held"), progress);
        assert_eq!(
            world.snapshot().events,
            before,
            "a disruption before explicit recovery"
        );
        seen.push(progress);
        progress = controller.drive(true).await.expect("explicit recovery");
    }
    seen.push(progress);
    seen
}

fn assert_same_roll(world: &FakeWorld, reference: &WorldState, context: &str) {
    let state = world.snapshot();
    assert_eq!(state.events, reference.events, "{context}");
    assert_eq!(
        state.operations.len(),
        reference.operations.len(),
        "{context}"
    );
    assert!(state.active.is_none(), "{context}");
    assert_eq!(state.most_down, 1, "{context}");
}

async fn stop_with_unknown_outcome(disposition: StopDisposition) {
    let order = ORDERS[0];
    let node = order[0];
    let slot = NodeSlot(node + 1);
    let mut recovery = Recovery::new(order).await;
    match disposition {
        StopDisposition::Forced => recovery.world.state().grace = Some(GraceExpiry::Authorized),
        StopDisposition::LostReply => recovery.world.fault(Call::Stop, 1, Fault::LoseReply),
    }
    let mut cluster = Cluster::build(ROLLING_SEEDS[0], Patience::Settle, Topology::Checkpointing);
    let replicated = cluster.create_topic(
        REPLICATED_STREAM,
        REPLICATED_TOPIC,
        1,
        Durability::Replicated,
    );
    let persisted = cluster.namespaces[0];
    cluster.force_checkpoint();

    let halted = recovery.controller.drive(false).await.expect("first stop");
    let RollProgress::Halted(halt) = &halted else {
        panic!("an unknown stop outcome must halt: {halted:?}")
    };
    assert_eq!(halt.cause, RecoveryCause::StopOutcomeUnknown);
    assert_eq!(halt.slot, Some(slot));
    let plan = recovery
        .controller
        .journal()
        .state()
        .open_plan()
        .expect("open plan")
        .clone();
    assert_eq!(plan.recovery.as_ref(), Some(halt));
    let stop = plan
        .steps
        .iter()
        .rev()
        .find(|step| step.intent.effect == IntendedEffect::StopProcess)
        .and_then(|step| step.outcome.clone())
        .expect("a recorded stop disposition");
    let (expected, description, detail) = match disposition {
        StopDisposition::Forced => (
            StepOutcome::Stopped {
                forced: Some(true),
                reconciled: false,
            },
            "forced stop",
            "forced outcome",
        ),
        StopDisposition::LostReply => (
            StepOutcome::Stopped {
                forced: None,
                reconciled: true,
            },
            "exit observed, stop disposition unknown",
            "uncertain outcome",
        ),
    };
    assert_eq!(stop, expected);
    assert_eq!(stop.description(), description);
    assert!(halt.detail.contains(detail), "{}", halt.detail);
    let stopped = recovery.world.snapshot().events;
    assert!(
        matches!(stopped.as_slice(), [Event::Stopped(stopped, _)] if *stopped == slot),
        "{stopped:?}"
    );

    let window =
        stop_cluster_with_paused_wal(&mut cluster, node, persisted, replicated, disposition);

    assert_eq!(
        recovery.controller.drive(false).await.expect("held"),
        halted
    );
    assert_eq!(
        recovery.world.snapshot().events,
        stopped,
        "no stop or start before explicit recovery"
    );
    finish_unknown_stop_recovery(
        &mut recovery,
        &mut cluster,
        node,
        slot,
        window,
        (persisted, replicated),
    )
    .await;
}

fn stop_cluster_with_paused_wal(
    cluster: &mut Cluster,
    node: u8,
    persisted: IggyNamespace,
    replicated: IggyNamespace,
    disposition: StopDisposition,
) -> u64 {
    cluster
        .await_caught_up(&[], SETTLE_STEPS)
        .unwrap_or_else(|error| cluster.fail(&error));
    let primary = metadata_primary(&cluster.sim);
    let partitions = cluster.partition_primaries();
    let window = cluster
        .open_window(node)
        .unwrap_or_else(|error| cluster.fail(&error));
    cluster
        .await_safe_stop(node, window)
        .unwrap_or_else(|error| cluster.fail(&error));
    cluster.note_handoffs(node, primary, &partitions);
    let wal = cluster.sim.replicas[usize::from(node)]
        .partition_storage
        .clone();
    wal.clear_trace();
    wal.pause_file_syncs();
    for namespace in [persisted, replicated] {
        cluster
            .send(namespace)
            .unwrap_or_else(|error| cluster.fail(&error));
    }
    let (op, checksum) = cluster.committed_positions()[&persisted];
    // A persisted backup can wait for file sync before applying the commit.
    // Stop only after the acknowledged prepare reached its local journal.
    assert!(
        step_until(&mut cluster.sim, REPLY_STEPS, |sim| sim
            .partition_journaled_header(usize::from(node), persisted, op)
            .is_some_and(|header| header.checksum == checksum)),
        "node {node} did not journal op {op} before the stop"
    );
    assert!(
        cluster
            .replicas_covering(persisted, op, checksum)
            .contains(&node)
    );
    let trace = wal.trace();
    assert!(
        trace.contains(&StorageOperation::Write),
        "no delayed WAL write: {trace:?}"
    );
    assert!(!trace.contains(&StorageOperation::FileSync), "{trace:?}");
    match disposition {
        StopDisposition::Forced => cluster.force_stop(node),
        StopDisposition::LostReply => cluster.stop(node),
    }
    .unwrap_or_else(|error| cluster.fail(&error));
    wal.resume();
    let expected: Vec<_> = (0..NODES)
        .filter(|&member| member != node || disposition == StopDisposition::LostReply)
        .collect();
    assert_eq!(cluster.replicas_covering(persisted, op, checksum), expected);
    let copies = cluster.persisted_copies(persisted);
    match disposition {
        StopDisposition::Forced => assert_eq!(copies, COPIES / 2 + 1),
        StopDisposition::LostReply => assert_eq!(copies, COPIES),
    }
    window
}

async fn finish_unknown_stop_recovery(
    recovery: &mut Recovery,
    cluster: &mut Cluster,
    node: u8,
    slot: NodeSlot,
    window: u64,
    (persisted, replicated): (IggyNamespace, IggyNamespace),
) {
    cluster
        .work_while_down(node)
        .unwrap_or_else(|error| cluster.fail(&error));
    for _ in 0..SENDS_PER_STOP {
        cluster
            .send(replicated)
            .unwrap_or_else(|error| cluster.fail(&error));
    }
    cluster
        .check_live_nodes()
        .unwrap_or_else(|error| cluster.fail(&error));

    assert_eq!(
        recovery
            .controller
            .drive(true)
            .await
            .expect("explicit recovery"),
        RollProgress::Completed
    );
    cluster
        .restart(node)
        .unwrap_or_else(|error| cluster.fail(&error));
    cluster
        .await_rejoined(node)
        .unwrap_or_else(|error| cluster.fail(&error));
    cluster
        .close_window(window)
        .unwrap_or_else(|error| cluster.fail(&error));
    cluster
        .replay_receipts()
        .unwrap_or_else(|error| cluster.fail(&error));
    cluster
        .check_every_node()
        .unwrap_or_else(|error| cluster.fail(&error));
    cluster
        .roll(&ORDERS[0][1..], Guards::ALL)
        .unwrap_or_else(|error| cluster.fail(&error));
    assert_eq!(cluster.persisted_copies(persisted), COPIES);
    cluster.assert_all_committed_disks();
    let state = recovery.world.snapshot();
    assert_eq!(state.events.len(), 6);
    assert_eq!(state.most_down, 1);
    assert_eq!(
        state
            .events
            .iter()
            .filter(|event| matches!(event, Event::Stopped(stopped, _) if *stopped == slot))
            .count(),
        1
    );
}
