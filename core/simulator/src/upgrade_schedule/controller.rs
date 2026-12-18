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

use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, OpenOptions};
use std::io::Write;
use std::path::Path;
use std::time::Duration;

use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use tempfile::TempDir;
use upgrade::assessment::{AssessmentRequest, ControlProof, Supervision, assess};
use upgrade::catalog::{candidate_identity, compiled_matrix};
use upgrade::cluster_control::fake::{Call, Event, FakeWorld, Fault, Twist};
use upgrade::ids::{Digest, NodeSlot};
use upgrade::journal::{ControlJournal, IntendedEffect, JournalEntry, RecoveryCause, StepIntent};
use upgrade::matrix::{DeploymentProfile, StepMode};
use upgrade::release::ActivationLevel;
use upgrade::rolling::{
    RollProgress, RollingController, RollingPlan, RollingPolicy, deployment_observation,
    rolling_plan, survey,
};
use upgrade::supervisor::SelectedExecutable;

use super::{Cluster, ORDERS, Patience, ROLLING_SEEDS, SETTLE_STEPS, Topology, metadata_primary};
use crate::storage::{Crash, SimStorage};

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

async fn accepted(directory: &Path, order: [u8; 3]) -> (FakeWorld, Controller) {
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
    let (journal, _) = ControlJournal::open(directory).expect("journal");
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
        let (world, controller) = accepted(directory.path(), order).await;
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
