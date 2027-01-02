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

use iggy_binary_protocol::Operation;
use partitions::FatalCommit;

use super::*;
use crate::storage::{FaultMode, StoragePhase};

const SEED: u64 = 0x5EED_0240;

#[test]
fn given_an_unfinished_spill_when_the_receiver_crashes_should_transfer_again() {
    let (mut sim, namespace, sent) = at_first_write();
    let interrupted = partition_copy(&sim, LAGGING, namespace)
        .transfer()
        .unwrap()
        .nonce;
    sim.replica_crash(LAGGING);
    sim.replica_restart(LAGGING);
    let installed = wait_for_install(&mut sim, namespace);
    assert_ne!(
        installed.session, interrupted,
        "restart reused the wire nonce"
    );
    assert_eq!(installed.applied_op, Some(sent.op));
    assert_receiver_messages(&mut sim, namespace, &[sent]);
}

#[test]
fn given_an_install_fault_when_the_process_dies_should_recover_or_stay_fenced() {
    sweep(Crash::Process);
}

#[test]
fn given_an_install_fault_when_power_is_lost_should_recover_or_stay_fenced() {
    sweep(Crash::PowerLoss);
}

#[test]
#[should_panic(expected = "fenced pump")]
fn given_an_unexpected_install_fault_when_the_pump_fences_should_fail_the_run() {
    let (mut sim, _, _) = at_first_write();
    // The backup links the old log after the retryable spill completes.
    sim.storage_faults(LAGGING)
        .fail_next(StorageOperation::Link, FaultMode::Before)
        .unwrap();
    sim.storage_faults(LAGGING).resume();
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| sim.is_crashed(LAGGING)));
}

#[test]
fn given_an_interrupted_install_when_rollback_itself_crashes_should_resume_the_rollback() {
    let trace = install_trace();
    // The last rename retires the backup. Stop after the previous operation,
    // while the install has replaced the files but the backup still wins.
    let retire = trace
        .iter()
        .rposition(|op| *op == StorageOperation::Rename)
        .unwrap();
    let (mut sim, namespace, sent) = at_first_write();
    sim.storage_faults(LAGGING)
        .cut_after(retire, Crash::PowerLoss);
    sim.storage_faults(LAGGING).resume();
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| sim.is_crashed(LAGGING)));
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, LAGGING),
        TransferCounts::default()
    );
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::Link, StoragePhase::BeforeCompletion);
    sim.replica_restart(LAGGING);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| sim
        .storage_faults(LAGGING)
        .is_paused()));
    assert!(sim.offsets(usize::from(LAGGING), namespace).is_none());
    sim.replica_kill(LAGGING);
    assert_reboot(&mut sim, namespace, sent);
}

fn sweep(crash: Crash) {
    let trace = install_trace();
    // The spill's directory barrier publishes both staged files. Every
    // subsequent storage operation through marker clearance belongs to install.
    let start = trace
        .iter()
        .position(|op| *op == StorageOperation::DirectorySync)
        .unwrap()
        + 1;
    // The original index writer is drained before the swap. Its failure is
    // reported by the WAL worker at the receiver's old head, still zero here.
    assert_eq!(trace[start], StorageOperation::FileSync);
    let mut fenced = 0;
    for (cut, operation) in trace.iter().enumerate().skip(start) {
        for mode in [FaultMode::Before, FaultMode::After, FaultMode::TornWrite] {
            if mode == FaultMode::TornWrite && *operation != StorageOperation::Write {
                continue;
            }
            let (mut sim, namespace, sent) = at_first_write();
            sim.expect_partition_fault(
                LAGGING,
                FatalCommit {
                    namespace_raw: namespace.inner(),
                    op: if cut == start { 0 } else { sent.op },
                    operation: Some(Operation::SendMessages),
                },
                crash,
            );
            sim.storage_faults(LAGGING)
                .fail_at(cut, mode.clone())
                .unwrap();
            sim.storage_faults(LAGGING).resume();
            assert!(
                step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
                    sim.is_crashed(LAGGING)
                        || sim
                            .transfer_history
                            .partition(namespace, LAGGING)
                            .iter()
                            .any(|session| {
                                matches!(
                                    session.install,
                                    Some(InstallResult::Installed | InstallResult::Failed)
                                )
                            })
                }),
                "install stalled at {cut} {operation:?} {mode:?} {crash:?}"
            );
            if sim.is_crashed(LAGGING) {
                fenced += 1;
            } else {
                // A failed cleanup, for example, leaves a committed generation.
                let observed = sim.replicas[usize::from(LAGGING)].partition_storage.trace();
                assert_eq!(observed.get(..=cut), Some(&trace[..=cut]));
                match crash {
                    Crash::Process => sim.replica_kill(LAGGING),
                    Crash::PowerLoss => sim.replica_crash(LAGGING),
                }
            }
            assert_reboot(&mut sim, namespace, sent);
        }
    }
    assert!(
        fenced > 0,
        "no install failure reached the expected commit fence"
    );
}

fn install_trace() -> Vec<StorageOperation> {
    let (mut sim, namespace, _) = at_first_write();
    sim.storage_faults(LAGGING).resume();
    wait_for_install(&mut sim, namespace);
    let trace = sim.replicas[usize::from(LAGGING)].partition_storage.trace();
    assert!(trace.contains(&StorageOperation::Link));
    assert!(trace.contains(&StorageOperation::Rename));
    assert!(trace.contains(&StorageOperation::Unlink));
    trace
}

fn assert_reboot(sim: &mut Simulator, namespace: IggyNamespace, sent: Acknowledged) {
    let installed = sim
        .transfer_history
        .partition_counts(namespace, LAGGING)
        .nonempty_completions;
    sim.replica_restart(LAGGING);
    // Inspect the boot result before any frame from a healthy peer can repair it.
    sim.network.process_disable(ProcessId::Replica(LAGGING));
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            sim.offsets(usize::from(LAGGING), namespace).is_some()
        }),
        "interrupted copy could not reopen"
    );
    let copy = partition_copy(sim, LAGGING, namespace);
    let missing = copy.requires_state_transfer();
    if missing {
        assert!(!copy.consensus().recovery_election_allowed());
    } else {
        assert_eq!(copy.consensus().commit_min(), sent.op);
    }
    sim.network.process_enable(ProcessId::Replica(LAGGING));
    if missing {
        assert!(
            step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
                sim.transfer_history
                    .partition_counts(namespace, LAGGING)
                    .nonempty_completions
                    > installed
            }),
            "fenced copy never recovered, sessions {:?}",
            sim.transfer_history.partition(namespace, LAGGING)
        );
    }
    let counts = sim.transfer_history.partition_counts(namespace, LAGGING);
    assert_eq!(counts.nonempty_completions, installed + u64::from(missing));
    assert_eq!(counts.empty_offers, 0);
    assert!(!partition_copy(sim, LAGGING, namespace).requires_state_transfer());
    assert_receiver_messages(sim, namespace, &[sent]);
}

fn at_first_write() -> (Simulator, IggyNamespace, Acknowledged) {
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = file_cluster(
        SEED,
        CLUSTER_REPLICAS,
        namespace,
        false,
        FileBackedConfig {
            messages_required_to_save: 1,
            ..FileBackedConfig::default()
        },
    );
    let sent = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from_static(b"before-crash"),
        None,
    );
    lose_copy_with_transfers_blocked(&mut sim, namespace);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        !partition_copy(sim, LAGGING, namespace)
            .consensus()
            .awaits_recovery_view()
    }));
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::Write, StoragePhase::BeforeEffect);
    sim.network.heal();
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| sim
        .storage_faults(LAGGING)
        .is_paused()));
    let sessions = sim.transfer_history.partition(namespace, LAGGING);
    assert!(
        sessions
            .iter()
            .any(|session| session.accepted_target == Some(sent.op) && session.spills == 0),
        "no accepted transfer before the first write, got {sessions:?}"
    );
    sim.replicas[usize::from(LAGGING)]
        .partition_storage
        .clear_trace();
    (sim, namespace, sent)
}

#[test]
fn given_partition_install_when_superblock_write_fails_transiently_should_retry_without_stopping_node()
 {
    const HICCUP_STEPS: usize = 500;
    let lagging = IggyNamespace::new(1, 1, 0);
    let other = IggyNamespace::new(1, 1, 1);
    let (mut sim, client) = file_cluster(
        SEED,
        CLUSTER_REPLICAS,
        lagging,
        false,
        FileBackedConfig {
            messages_required_to_save: 1,
            ..FileBackedConfig::default()
        },
    );
    sim.init_partition(other);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|node| sim.offsets(usize::from(node), other).is_some())
    }));
    sim.discover_partition_contexts(&client);

    let sent = send_one(
        &mut sim,
        &client,
        lagging,
        Bytes::from_static(b"before-sb-fault"),
        None,
    );
    let _: Acknowledged = send_one(
        &mut sim,
        &client,
        other,
        Bytes::from_static(b"other-before"),
        None,
    );

    lose_copy_with_transfers_blocked(&mut sim, lagging);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        !partition_copy(sim, LAGGING, lagging)
            .consensus()
            .awaits_recovery_view()
    }));
    // Pause at the backup link so the install reaches `Frontier` with a durable backup.
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::Link, StoragePhase::BeforeEffect);
    sim.network.heal();
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.storage_faults(LAGGING).is_paused()
        }),
        "install never reached its backup link"
    );

    let superblock = {
        let stores = sim.replicas[usize::from(LAGGING)]
            .partition_superblocks
            .borrow();
        Rc::clone(&stores.get(&lagging).expect("partition superblock").1)
    };
    superblock.set_fail_writes();
    sim.storage_faults(LAGGING).resume();

    for _ in 0..HICCUP_STEPS {
        sim.step();
    }
    assert!(
        !sim.is_crashed(LAGGING),
        "transient superblock error during install must not stop the node"
    );
    assert!(
        partition_copy(&sim, LAGGING, lagging).superblock_write_failures() >= 1,
        "install frontier write never observed the superblock failure"
    );

    superblock.clear_fail_writes();
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.transfer_history
                .partition_counts(lagging, LAGGING)
                .nonempty_completions
                >= 1
                && !partition_copy(sim, LAGGING, lagging).requires_state_transfer()
        }),
        "install did not recover after superblock writes resumed"
    );
    assert_receiver_messages(&mut sim, lagging, &[sent]);

    // With replica 1 gone, replica 2 must still be up to commit on the healthy partition.
    sim.replica_kill(1);
    let mut committed = false;
    for _ in 0..10 {
        let target = sim.primary_index(other).unwrap_or(0);
        sim.discover_partition_contexts(&client);
        let request = client.send_messages(other, &[Bytes::from_static(b"other-after")]);
        let request_id = request.header().request;
        sim.submit_request(CLIENT_ID, target, request.into_generic());
        if (0..300).any(|_| {
            sim.step()
                .into_iter()
                .any(|reply| reply.header().request == request_id && reply.header().status == 0)
        }) {
            committed = true;
            break;
        }
    }
    assert!(
        committed,
        "healthy partition could not commit with replica 1 down after replica 2 survived the fault"
    );
}
