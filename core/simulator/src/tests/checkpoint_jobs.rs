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

use std::hash::{DefaultHasher, Hash, Hasher};
use std::path::{Path, PathBuf};

use futures::executor::block_on;
use journal::durable_storage::DurableStorage;
use metadata::impls::metadata::IggySnapshot;
use shard::transfer_history::TransferCounts;

use super::*;
use crate::partition_repair_driver_tests::step_until_true;
use crate::storage::{FaultMode, StorageOperation, StoragePhase};

fn metadata_dir(sim: &Simulator, replica: usize) -> PathBuf {
    sim.replicas[replica]
        .data_dir
        .as_ref()
        .expect("a checkpointing replica has a data directory")
        .join(metadata::impls::METADATA_DIR)
}

fn metadata_files(storage: &SimStorage, directory: &Path) -> BTreeMap<String, Vec<u8>> {
    block_on(storage.entries(directory))
        .expect("the metadata directory reads")
        .into_iter()
        .map(|entry| {
            let name = entry.name.into_string().expect("a UTF-8 file name");
            let bytes = storage
                .file_bytes(&directory.join(&name))
                .expect("a metadata file reads");
            (name, bytes)
        })
        .collect()
}

/// The schedule hash, the journal floors, the committed stream names and the
/// metadata files of each replica, see [`job_checkpoint_run`].
type JobCheckpointRun = (
    u64,
    Vec<Vec<u64>>,
    Vec<BTreeSet<String>>,
    Vec<BTreeMap<String, Vec<u8>>>,
);

/// Slots for the checkpoint job tests. Their half, where a job starts, sits
/// far above the forced-checkpoint margin, so the margin path never runs.
const JOB_JOURNAL_SLOTS: usize = 256;

/// The op whose commit starts the first job: half the WAL above checkpoint 0.
const FIRST_JOB_OP: u64 = (JOB_JOURNAL_SLOTS / 2) as u64;

/// Creates after the register: three jobs per replica, at ops 128, 256 and 384.
const JOB_STREAMS: u32 = 400;

const JOB_STEPS_PER_STREAM: usize = 40;

/// Checkpoints that start at half the WAL end before appends reach the
/// forced-checkpoint margin, so the background job does every trim.
///
/// The margin path does nothing while more than the margin is free. A floor
/// that moves while every replica keeps more than that free was moved by a job.
/// Each job merges segment files after its checkpoint, so one seed must also
/// leave the same metadata files with the same bytes.
#[test]
fn given_half_the_wal_committed_when_checkpoints_run_should_trim_through_the_job() {
    const SEED: u64 = 0xC4E0_0007;

    let first = job_checkpoint_run(SEED);
    let second = job_checkpoint_run(SEED);

    assert_eq!(first, second, "one seed ran two different schedules");
}

/// Each replica's journal floors in order, its committed stream names and the
/// schedule hash of one job-checkpointing run, with the name and the bytes of
/// each file in each replica's metadata directory.
fn job_checkpoint_run(seed: u64) -> JobCheckpointRun {
    const REPLICAS: u8 = 3;
    let (mut sim, client, _root) = checkpointing_sim(REPLICAS, seed);
    // Before any op nears the 80-slot margin the helper sets.
    sim.set_metadata_journal_slots(JOB_JOURNAL_SLOTS);
    let mut checker = StateChecker::new();
    let mut floors = vec![Vec::new(); usize::from(REPLICAS)];
    for sequence in 0..JOB_STREAMS {
        let msg = client.create_stream(&format!("wl-job-{sequence}"));
        sim.submit_request(client.client_id(), 0, msg.into_generic());
        for _ in 0..JOB_STEPS_PER_STREAM {
            sim.step();
            checker.check(&sim, seed);
            for (replica, replica_floors) in floors.iter_mut().enumerate() {
                let journal = &sim.replicas[replica].metadata_journal;
                let remaining = journal
                    .remaining_capacity()
                    .expect("the journal is bounded");
                assert!(
                    remaining > SnapshotCoordinator::<()>::CHECKPOINT_MARGIN,
                    "replica {replica} has {remaining} free slots, at the forced-checkpoint \
                     margin, so its next trim need not come from a job"
                );
                let floor = journal.snapshot_op();
                if floor > replica_floors.last().copied().unwrap_or(0) {
                    replica_floors.push(floor);
                }
            }
        }
    }
    for (replica, replica_floors) in floors.iter().enumerate() {
        assert!(
            replica_floors.len() >= 3,
            "replica {replica} trimmed its WAL at {replica_floors:?}, not at three jobs"
        );
    }
    let names = (0..usize::from(REPLICAS))
        .map(|replica| committed_stream_names(&sim, replica))
        .collect();
    let files = floors
        .iter()
        .enumerate()
        .map(|(replica, replica_floors)| {
            let storage = sim.replicas[replica].metadata_storage.for_lifecycle();
            let directory = metadata_dir(&sim, replica);
            let root = directory.join(metadata::impls::SNAPSHOT_FILE_NAME);
            let (checkpoint, _) = block_on(IggySnapshot::load_with_storage(&root, &storage))
                .expect("each replica checkpointed");
            let runs = checkpoint
                .segments()
                .chunk_by(|older, newer| older.run == newer.run)
                .count();
            assert!(
                runs < replica_floors.len(),
                "replica {replica} lists {runs} runs after {} checkpoints, so it adopted \
                 no merge",
                replica_floors.len()
            );
            metadata_files(&storage, &directory)
        })
        .collect();
    (sim.schedule_hash(), floors, names, files)
}

/// A backup that crashes after its job made the checkpoint durable, but before
/// the job trimmed the WAL, recovers from that checkpoint and rejoins.
///
/// The job parks on `journal_gate`, which the test holds, with the snapshot and
/// the superblock pairing written and the WAL whole. The crash drops the job.
#[test]
fn given_a_job_waiting_to_trim_when_the_backup_crashes_should_recover_and_rejoin() {
    const SEED: u64 = 0xC4E0_0008;
    const BACKUP: u8 = 1;
    const DURABLE_STEPS: usize = 200;
    const REJOIN_STEPS: usize = 8_000;
    let backup = usize::from(BACKUP);
    let (mut sim, client, _root) = checkpointing_sim(3, SEED);
    sim.set_metadata_journal_slots(JOB_JOURNAL_SLOTS);
    let mut checker = StateChecker::new();
    let run = |sim: &mut Simulator, checker: &mut StateChecker, steps: usize| {
        for _ in 0..steps {
            sim.step();
            checker.check(sim, SEED);
        }
    };
    let backup_shard = Rc::clone(&sim.replicas[backup].shards[0]);
    let backup_metadata = backup_shard.plane.metadata();
    let backup_journal = backup_metadata
        .journal
        .as_ref()
        .expect("shard 0 owns the WAL");
    let backup_consensus = backup_metadata
        .consensus
        .as_ref()
        .expect("shard 0 owns metadata consensus");

    // Held from the step where the backup journaled the trigger op and has not
    // committed it, so the job starts under the hold. The backup appends no
    // more ops, and the commit needs no gate.
    let mut gate = None;
    let mut next_sequence = 0;
    'submit: for sequence in 0..JOB_STREAMS {
        let msg = client.create_stream(&format!("wl-job-crash-{sequence}"));
        sim.submit_request(client.client_id(), 0, msg.into_generic());
        next_sequence = sequence + 1;
        for _ in 0..JOB_STEPS_PER_STREAM {
            sim.step();
            checker.check(&sim, SEED);
            if backup_journal.last_op() >= Some(FIRST_JOB_OP)
                && backup_consensus.commit_min() < FIRST_JOB_OP
            {
                gate = backup_metadata.hold_journal_writes().now_or_never();
                if gate.is_some() {
                    break 'submit;
                }
            }
        }
    }
    assert!(
        gate.is_some(),
        "replica {BACKUP} never sat at a step boundary with op {FIRST_JOB_OP} journaled \
         but not committed"
    );
    let durable_checkpoint = |sim: &Simulator| {
        sim.replicas[backup]
            .superblock
            .read_latest_sync()
            .and_then(|bytes| VsrState::try_from(bytes.as_slice()).ok())
            .map_or(0, |state| state.checkpoint_op)
    };
    assert!(
        (0..DURABLE_STEPS).any(|_| {
            sim.step();
            durable_checkpoint(&sim) >= FIRST_JOB_OP
        }),
        "replica {BACKUP}'s job never made its checkpoint durable"
    );
    assert_eq!(
        snapshot_floor(&sim, backup),
        0,
        "the job trimmed the WAL while the test held the gate"
    );

    sim.replica_crash(BACKUP);
    drop(gate);
    drop(backup_shard);
    sim.replica_restart(BACKUP);
    run(&mut sim, &mut checker, REJOIN_STEPS);
    for sequence in next_sequence..JOB_STREAMS {
        let msg = client.create_stream(&format!("wl-job-crash-{sequence}"));
        sim.submit_request(client.client_id(), 0, msg.into_generic());
        run(&mut sim, &mut checker, JOB_STEPS_PER_STREAM);
    }
    run(&mut sim, &mut checker, REJOIN_STEPS);

    // A trim keeps the checkpoint op's entry as the commit point.
    assert!(
        snapshot_floor(&sim, backup) >= FIRST_JOB_OP - 1,
        "replica {BACKUP} never trimmed to the checkpoint it crashed in"
    );
    assert_eq!(
        committed_stream_names(&sim, backup),
        committed_stream_names(&sim, 0),
        "replica {BACKUP} rejoined with other committed metadata than the primary"
    );
}

/// A merge writes new segments before the next checkpoint publishes them.
/// A restart drops the pending merge, so boot must remove its outputs.
#[test]
fn given_files_that_no_root_lists_when_the_backup_restarts_should_remove_them() {
    const SEED: u64 = 0xC4E0_0009;
    const BACKUP: u8 = 1;
    let (mut sim, client, _root) = checkpointing_sim(3, SEED);
    sim.set_metadata_journal_slots(JOB_JOURNAL_SLOTS);
    let mut checker = StateChecker::new();
    let holds_unlisted_files = (0..JOB_STREAMS).any(|sequence| {
        let msg = client.create_stream(&format!("wl-unlisted-{sequence}"));
        sim.submit_request(client.client_id(), 0, msg.into_generic());
        for _ in 0..JOB_STEPS_PER_STREAM {
            sim.step();
            checker.check(&sim, SEED);
        }
        unlisted_metadata_files(&sim, BACKUP) > 0
    });
    assert!(
        holds_unlisted_files,
        "replica {BACKUP} never held a file that its root does not list"
    );

    sim.replica_crash(BACKUP);
    sim.replica_restart(BACKUP);

    assert_eq!(
        unlisted_metadata_files(&sim, BACKUP),
        0,
        "the boot of replica {BACKUP} kept files that its root does not list"
    );
}

fn unlisted_metadata_files(sim: &Simulator, replica: u8) -> usize {
    let index = usize::from(replica);
    let storage = sim.replicas[index].metadata_storage.for_lifecycle();
    let directory = metadata_dir(sim, index);
    let root = directory.join(metadata::impls::SNAPSHOT_FILE_NAME);
    let known = if block_on(storage.exists(&root)).unwrap() {
        let (checkpoint, _) = block_on(IggySnapshot::load_with_storage(&root, &storage))
            .expect("the root and each file that it lists load");
        checkpoint.segments().len() + 1
    } else {
        0
    };
    block_on(storage.entries(&directory)).unwrap().len() - known
}

/// A superblock that records a checkpoint while the root is gone is a lost
/// root write. The server refuses that boot and keeps each segment file.
/// A boot that went on would remove them all as files that no root lists,
/// and start empty.
#[test]
fn given_a_recorded_checkpoint_when_the_replica_restarts_without_its_root_should_refuse_the_boot_and_keep_each_file()
 {
    const LOST_ROOT_REFUSAL: &str = "but the on-disk snapshot is only at op 0";
    let (mut sim, _client_id, _root) = checkpointing_cluster(1, 0xC4E0_000A, "lost-root", 40);
    let directory = metadata_dir(&sim, 0);
    let root_file = directory.join(metadata::impls::SNAPSHOT_FILE_NAME);
    let storage = sim.replicas[0].metadata_storage.for_lifecycle();
    let (checkpoint, _) = block_on(IggySnapshot::load_with_storage(&root_file, &storage))
        .expect("the solo replica checkpointed");
    assert!(
        !checkpoint.segments().is_empty(),
        "the root lists no segment file, so a boot has none to remove"
    );
    sim.replica_crash(0);
    let recorded_checkpoint = sim.replicas[0]
        .superblock
        .read_latest_sync()
        .and_then(|bytes| VsrState::try_from(bytes.as_slice()).ok())
        .map_or(0, |state| state.checkpoint_op);
    assert!(
        recorded_checkpoint > 0,
        "the superblock records no checkpoint, so a boot without a root is a fresh one"
    );
    block_on(storage.remove_file(&root_file)).expect("the root is removed");
    block_on(storage.sync_directory(&directory)).expect("the lost root survives restart");
    let files_before = metadata_files(&storage, &directory);

    let refusal = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| sim.replica_restart(0)))
        .err()
        .and_then(|panic| panic.downcast_ref::<String>().cloned())
        .unwrap_or_default();

    assert_eq!(
        (
            refusal.contains(LOST_ROOT_REFUSAL),
            metadata_files(&storage, &directory)
        ),
        (true, files_before),
        "(the boot refused the lost root, the files it left), the boot said: {refusal:?}"
    );
}

/// A solo replica that checkpointed recovers the state the checkpoint absorbed.
///
/// The case with no second opinion: a clustered replica repairs a botched local
/// recovery from a peer, so what boot reconstructs here IS the state. The client
/// table is asserted too, being folded in separately by `persist_snapshot`.
#[test]
fn solo_replica_recovers_the_state_its_checkpoint_absorbed() {
    let (mut sim, client_id, _root) = checkpointing_cluster(1, 0xC4E0_0002, "solo", 40);

    let before = committed_stream_names(&sim, 0);
    let watermark_before = client_watermark(&sim, 0, client_id);
    assert!(
        snapshot_floor(&sim, 0) > 0,
        "the solo replica never checkpointed, so this proves nothing about \
         snapshot recovery"
    );

    sim.replica_crash(0);
    sim.replica_restart(0);
    for _ in 0..2_000 {
        sim.step();
    }

    assert_eq!(
        committed_stream_names(&sim, 0),
        before,
        "the restarted solo replica lost committed streams the checkpoint \
         drained out of the WAL"
    );
    assert_eq!(
        client_watermark(&sim, 0, client_id),
        watermark_before,
        "the checkpoint's folded client table did not come back, so a session \
         below the snapshot floor lost its watermark"
    );
}

/// A checkpoint replaces the seeded baseline, so a restart from one must not
/// seed a fixture topic again that a committed delete removed before it.
#[test]
fn given_a_fixture_deleted_before_a_checkpoint_when_the_replica_restarts_should_stay_deleted() {
    const STREAMS: u32 = 40;
    const STEPS_PER_STREAM: usize = 40;
    const CLIENT_ID: u128 = 1;
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });
    let root = tempfile::tempdir().expect("temp dir for the simulator's snapshots");
    let mut sim = Simulator::with_checkpoints(
        1,
        std::iter::once(CLIENT_ID),
        packet::PacketSimulatorOptions {
            node_count: 1,
            client_count: 1,
            seed: 0xC4E0_0006,
            ..packet::PacketSimulatorOptions::default()
        },
        false,
        root.path(),
    );
    sim.set_metadata_journal_slots(80);
    let fixture = IggyNamespace::new(1, 1, 0);
    sim.init_partition(fixture);
    let client = SimClient::new(CLIENT_ID);
    sim.register_client_with_primary(&client);
    let fixture_exists = |sim: &Simulator| {
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(fixture)
            .is_some()
    };

    complete_metadata_op(
        &mut sim,
        &client,
        client.delete_topic(
            &Streams::seeded_stream_name(fixture.stream_id()),
            &Streams::seeded_topic_name(fixture.stream_id(), fixture.topic_id()),
        ),
    );
    assert!(!fixture_exists(&sim), "the delete must remove the fixture");
    for sequence in 0..STREAMS {
        let msg = client.create_stream(&format!("wl-reseed-{sequence}"));
        sim.submit_request(CLIENT_ID, 0, msg.into_generic());
        for _ in 0..STEPS_PER_STREAM {
            sim.step();
        }
    }
    assert!(
        snapshot_floor(&sim, 0) > 0,
        "the replica never checkpointed, so its restart reads no snapshot"
    );

    sim.replica_crash(0);
    sim.replica_restart(0);

    assert!(
        !fixture_exists(&sim),
        "the restart seeded the fixture topic that its checkpoint holds deleted"
    );
}

/// A clustered replica that took its own checkpoint rejoins holding the same
/// committed metadata as a healthy peer.
///
/// Against a peer, not a recorded snapshot of itself: a replica that dropped the
/// drained prefix still reports a plausible commit point, and only the peer
/// comparison shows the state behind it is wrong.
#[test]
fn a_checkpointed_replica_rejoins_agreeing_with_a_healthy_peer() {
    let (mut sim, _client_id, _root) = checkpointing_cluster(3, 0xC4E0_0003, "peer", 40);

    // A backup, so the restart does not also trigger a view change: the subject
    // here is local recovery, not election.
    let rejoining = 1u8;
    assert!(
        snapshot_floor(&sim, usize::from(rejoining)) > 0,
        "replica {rejoining} never checkpointed, so its restart exercises no \
         snapshot recovery"
    );
    let healthy = committed_stream_names(&sim, 0);
    assert!(
        healthy.len() > 1,
        "the peer holds no workload streams to compare"
    );

    sim.replica_crash(rejoining);
    sim.replica_restart(rejoining);
    for _ in 0..8_000 {
        sim.step();
    }

    assert_eq!(
        committed_stream_names(&sim, usize::from(rejoining)),
        healthy,
        "the rejoined replica disagrees with a healthy peer on committed \
         metadata: local recovery dropped the prefix its checkpoint drained"
    );
}

/// A primary that recovered a WAL suffix serves the state transfer that a
/// backup below its floor needs, once every voter is back.
///
/// Replica 2 is down while the others commit past a checkpoint, so its gap sits
/// below every peer's WAL floor. A full outage follows and replica 1 stays down.
/// Replica 0 boots with its WAL head as a recovery barrier (each prepare carries
/// the commit point of the one before it). Replicas 0 and 2 come back fenced
/// and wait for replica 1, so replica 0 keeps its suffix. Then replica 2 takes
/// the transfer past the floor and every replica re-commits the head.
#[test]
fn given_a_backup_below_the_floor_when_a_voter_is_missing_should_wait_then_transfer_and_recommit_once_it_returns()
 {
    const STREAMS: u32 = 40;
    const RECOVERY_TICKS: usize = 8_000;
    let (primary, absent, lagging) = (0u8, 1u8, 2u8);
    let (mut sim, client, _root) = checkpointing_sim(3, 0xC4E0_0005);

    sim.replica_crash(lagging);
    commit_streams(&mut sim, &client, "barrier", STREAMS);
    sim.replica_crash(absent);
    sim.replica_crash(primary);
    sim.replica_restart(primary);
    sim.replica_restart(lagging);

    let floor = snapshot_floor(&sim, usize::from(primary));
    let barrier = {
        let recovered = sim
            .metadata_consensus(usize::from(primary))
            .expect("shard 0 owns metadata consensus");
        assert!(
            recovered.recovery_barrier() > recovered.commit_max(),
            "replica {primary} recovered no suffix past its commit point, so \
             nothing waits on the barrier"
        );
        recovered.recovery_barrier()
    };
    let lagging_commit = sim
        .metadata_consensus(usize::from(lagging))
        .expect("shard 0 owns metadata consensus")
        .commit_min();
    assert!(
        lagging_commit < floor,
        "replica {lagging} commits through {lagging_commit} and replica {primary} \
         retains ops above {floor}: journal repair alone can close this gap"
    );

    let committed = committed_stream_names(&sim, usize::from(primary));
    for _ in 0..RECOVERY_TICKS {
        sim.step();
    }
    for replica in [primary, lagging] {
        let consensus = sim
            .metadata_consensus(usize::from(replica))
            .expect("shard 0 owns metadata consensus");
        assert_ne!(
            consensus.status(),
            consensus::Status::Normal,
            "replica {replica} started a view while replica {absent} was down"
        );
    }
    let recovered = sim
        .metadata_consensus(usize::from(primary))
        .expect("shard 0 owns metadata consensus");
    assert!(
        recovered.sequencer().current_sequence() >= barrier,
        "replica {primary} dropped the suffix it recovered while it waited"
    );
    assert_eq!(
        committed_stream_names(&sim, usize::from(primary)),
        committed,
        "replica {primary} lost committed metadata while it waited"
    );

    sim.replica_restart(absent);
    assert!(
        (0..2 * RECOVERY_TICKS).any(|_| {
            sim.step();
            [primary, absent, lagging].into_iter().all(|replica| {
                sim.metadata_consensus(usize::from(replica))
                    .is_some_and(|consensus| {
                        consensus.status() == consensus::Status::Normal
                            && consensus.commit_min() >= barrier
                    })
            })
        }),
        "the recovered head {barrier} never re-committed on every replica once \
         replica {absent} returned: the primary withheld the transfer replica \
         {lagging} needed"
    );
    for replica in [absent, lagging] {
        assert_eq!(
            committed_stream_names(&sim, usize::from(replica)),
            committed_stream_names(&sim, usize::from(primary)),
            "replica {replica} caught up to different committed metadata than replica {primary}"
        );
    }
}

/// A namespace still live in committed metadata but hosted by nobody is a
/// convergence FAILURE, not a converged cluster.
///
/// Settlement and the leader-relative offset check both skip such a namespace,
/// which is right for a deleted stream and used to be the only word on the
/// subject. Seeds the metadata half without the partition half, the state a total
/// loss of instances leaves.
#[test]
#[should_panic(expected = "no live replica hosts it at quiesce")]
fn a_live_namespace_with_no_host_fails_convergence() {
    use crate::workload::{Workload, options::WorkloadOptions, oracle};

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let seed = 0xC4E0_0004;
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count: 1,
            seed,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    let client = SimClient::new(client_id);
    let ns = server_common::sharding::IggyNamespace::new(1, 1, 0);
    // Metadata only: the namespace is committed-visible, but no replica ever
    // materialises the group (`init_partition` is deliberately not called).
    sim.seed_stream_topic_partition(ns);
    sim.register_client_with_primary(&client);
    for _ in 0..200 {
        sim.step();
    }

    let mut workload = Workload::new(WorkloadOptions::new(seed, replica_count, vec![ns]));
    oracle::assert_converged(&sim, &mut workload);
}

const TRANSFER_RECEIVER: u8 = 2;
const REJOIN_STEPS: u32 = 8_000;

#[test]
fn given_a_pending_replica_read_fault_when_verifying_a_checkpoint_should_leave_it_armed() {
    let (mut sim, client, _root) = checkpointing_sim(1, 0xC4E0_000C);
    sim.set_metadata_journal_slots(JOB_JOURNAL_SLOTS);
    hold_first_segment(&sim, 0);
    commit_streams(
        &mut sim,
        &client,
        "verify",
        u32::try_from(FIRST_JOB_OP).unwrap(),
    );
    let faults = sim.metadata_storage_faults(0);
    assert!(faults.is_paused());
    faults
        .fail_next(StorageOperation::Read, FaultMode::Before)
        .unwrap();
    faults.resume();
    assert!(step_until_true(
        &mut sim,
        REJOIN_STEPS,
        |sim| snapshot_floor(sim, 0) > 0
    ));

    let root = metadata_dir(&sim, 0).join(metadata::impls::SNAPSHOT_FILE_NAME);
    let storage = &sim.replicas[0].metadata_storage;
    assert!(block_on(IggySnapshot::load_with_storage(&root, storage)).is_err());
    block_on(IggySnapshot::load_with_storage(&root, storage)).expect("the next read must succeed");
}

#[test]
fn given_a_slow_checkpoint_when_power_fails_before_the_root_should_replay_the_untrimmed_wal() {
    const BACKUP: u8 = 2;
    let (mut sim, client, _root) = checkpointing_sim(3, 0xC4E0_000B);
    sim.set_metadata_journal_slots(JOB_JOURNAL_SLOTS);
    hold_first_segment(&sim, BACKUP);
    commit_streams(
        &mut sim,
        &client,
        "interrupted-job",
        u32::try_from(FIRST_JOB_OP).unwrap(),
    );
    assert!(sim.metadata_storage_faults(BACKUP).is_paused());
    assert_eq!(snapshot_floor(&sim, usize::from(BACKUP)), 0);
    let before = metadata_commit(&sim, 0);
    assert!(before >= FIRST_JOB_OP);
    let request = client.create_stream("wl-during-checkpoint");
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, request);
    assert_eq!(reply.header().status, 0);
    assert!(reply.header().op > before);

    cut_before_root(&mut sim, BACKUP);
    let backup = usize::from(BACKUP);
    assert!(committed_stream_names(&sim, backup).contains("wl-interrupted-job-0"));
    assert!(client_watermark(&sim, backup, client.client_id()).is_some());
    assert!(step_until_true(&mut sim, REJOIN_STEPS, |sim| {
        metadata_commit(sim, backup) >= reply.header().op
            && sim.metadata_consensus(backup).unwrap().status() == Status::Normal
    }));
    assert_eq!(
        committed_stream_names(&sim, backup),
        committed_stream_names(&sim, 0)
    );
    assert_eq!(
        client_watermark(&sim, backup, client.client_id()),
        client_watermark(&sim, 0, client.client_id())
    );
    assert_eq!(
        sim.transfer_history
            .metadata_counts(BACKUP)
            .nonempty_completions,
        1
    );
}

#[test]
fn checkpointing_cluster_serves_a_chunked_state_transfer() {
    let run = checkpoint_transfer_run(false);
    assert_eq!(
        checkpoint_transfer_run(false),
        run,
        "metadata transfer replay diverged"
    );
}

#[test]
fn given_a_slow_install_when_power_fails_before_the_root_should_recover_from_a_new_transfer() {
    let run = checkpoint_transfer_run(true);
    assert_eq!(
        checkpoint_transfer_run(true),
        run,
        "interrupted transfer replay diverged"
    );
}

fn checkpoint_transfer_run(interrupt_install: bool) -> (u64, u64) {
    const STREAMS: u32 = 40;
    let (mut sim, client, _root) = checkpointing_sim(3, 0xC4E0_0001);
    let receiver = usize::from(TRANSFER_RECEIVER);
    let mut replies = DefaultHasher::new();
    sim.replica_crash(TRANSFER_RECEIVER);
    for sequence in 0..STREAMS {
        let request = client.create_stream(&format!("wl-checkpoint-{sequence}"));
        sim.submit_request(client.client_id(), 0, request.into_generic());
        for _ in 0..JOB_STEPS_PER_STREAM {
            for reply in sim.step() {
                let header = reply.header();
                (
                    header.client,
                    header.request,
                    header.op,
                    header.commit,
                    header.operation as u8,
                    header.status,
                )
                    .hash(&mut replies);
            }
        }
    }

    let floor = snapshot_floor(&sim, 0);
    let head = metadata_commit(&sim, 0);
    let names = committed_stream_names(&sim, 0);
    let watermark = client_watermark(&sim, 0, client.client_id());
    assert!(watermark.is_some());
    assert!((0..STREAMS).all(|sequence| names.contains(&format!("wl-checkpoint-{sequence}"))));
    assert!(floor > 0 && head >= floor);
    let root = metadata_dir(&sim, 0).join(metadata::impls::SNAPSHOT_FILE_NAME);
    let disk = sim.replicas[0].metadata_storage.for_lifecycle();
    let (snapshot, _) = block_on(IggySnapshot::load_with_storage(&root, &disk)).unwrap();
    assert!(
        !snapshot.segments().is_empty(),
        "the donor must offer segment files"
    );

    sim.replica_restart(TRANSFER_RECEIVER);
    if interrupt_install {
        interrupt_metadata_install(&mut sim);
    }
    // A restarted metadata voter probes as a backup awaiting a fresh transfer.
    for completed in 1..=2 {
        if completed == 2 {
            reboot_metadata_receiver(&mut sim, client.client_id());
        }
        assert!(
            step_until_true(&mut sim, REJOIN_STEPS, |sim| {
                let consensus = sim.metadata_consensus(receiver).unwrap();
                consensus.status() == Status::Normal
                    && !consensus.is_transferring()
                    && consensus.commit_min() >= head
                    && consensus.commit_max() >= consensus.recovery_barrier()
            }),
            "receiver failed to recover through {head} in transfer {completed}"
        );
        assert_eq!(
            sim.transfer_history.metadata_counts(TRANSFER_RECEIVER),
            TransferCounts {
                nonempty_completions: completed,
                empty_offers: 0
            },
            "expected one completed install for each receiver boot"
        );
        assert!(snapshot_floor(&sim, receiver) > 0);
        let recovered = committed_stream_names(&sim, receiver);
        let restored = client_watermark(&sim, receiver, client.client_id());
        assert_eq!(recovered, names, "stream history after install {completed}");
        assert_eq!(
            restored, watermark,
            "client table after install {completed}"
        );
        (recovered, restored, metadata_commit(&sim, receiver)).hash(&mut replies);
    }
    assert!(sim.network.delivered_any(Command::RequestStateChunk));
    assert!(sim.network.delivered_any(Command::StateChunk));
    (sim.schedule_hash(), replies.finish())
}

fn reboot_metadata_receiver(sim: &mut Simulator, client: u128) {
    let receiver = usize::from(TRANSFER_RECEIVER);
    sim.replica_crash(TRANSFER_RECEIVER);
    let root = metadata_dir(sim, receiver).join(metadata::impls::SNAPSHOT_FILE_NAME);
    let disk = sim.replicas[receiver].metadata_storage.for_lifecycle();
    let (loaded, _) = block_on(IggySnapshot::load_with_storage(&root, &disk)).unwrap();
    let snapshot = loaded.snapshot();
    let table =
        consensus::ClientTable::from_snapshot(snapshot.client_table.clone().unwrap()).unwrap();

    // Check local recovery before a donor can repair a bad install.
    sim.replica_restart(TRANSFER_RECEIVER);
    let local = committed_stream_names(sim, receiver);
    let saved = &snapshot.streams.as_ref().unwrap().items;
    assert!(!saved.is_empty());
    assert!(saved.iter().all(|(_, stream)| local.contains(&stream.name)));
    assert!(metadata_commit(sim, receiver) >= snapshot.sequence_number);
    assert!(
        client_watermark(sim, receiver, client).unwrap() >= table.get_watermark(client).unwrap()
    );
}

fn interrupt_metadata_install(sim: &mut Simulator) {
    hold_first_segment(sim, TRANSFER_RECEIVER);
    assert!(step_until_true(sim, REJOIN_STEPS, |sim| sim
        .metadata_storage_faults(TRANSFER_RECEIVER)
        .is_paused()));
    for _ in 0..JOB_STEPS_PER_STREAM {
        sim.step();
    }
    assert_eq!(
        sim.metadata_consensus(usize::from(TRANSFER_RECEIVER))
            .unwrap()
            .state_transfer_stage(),
        consensus::StateTransferStage::Installing
    );
    cut_before_root(sim, TRANSFER_RECEIVER);
}

fn hold_first_segment(sim: &Simulator, replica: u8) {
    sim.metadata_storage_faults(replica).pause_next(
        StorageOperation::DirectorySync,
        StoragePhase::BeforeCompletion,
    );
}

fn cut_before_root(sim: &mut Simulator, replica: u8) {
    let index = usize::from(replica);
    let root = metadata_dir(sim, index).join(metadata::impls::SNAPSHOT_FILE_NAME);
    assert!(
        sim.replicas[index]
            .metadata_storage
            .file_bytes(&root)
            .is_none()
    );
    assert_eq!(unlisted_metadata_files(sim, replica), 1);

    // The first segment is durable. Lose power during the next file.
    let faults = sim.metadata_storage_faults(replica);
    assert!(faults.is_paused());
    faults.cut_after(1, Crash::PowerLoss);
    faults.resume();
    assert!(step_until_true(sim, REJOIN_STEPS, |sim| sim.is_crashed(replica)));
    assert_eq!(unlisted_metadata_files(sim, replica), 1);
    assert_eq!(
        sim.transfer_history.metadata_counts(replica),
        TransferCounts::default()
    );
    sim.replica_restart(replica);
    assert_eq!(unlisted_metadata_files(sim, replica), 0);
}

/// A client that dials a BACKUP still gets a working session, and the login
/// travels as a forwarded consensus proposal rather than a redirect.
///
/// Register forwarding exists so a client need not find the primary itself: the
/// backup verifies the credentials locally, sends only the proposal on as
/// `ForwardRegister`, parks the login until `ForwardRegisterResult` returns, then
/// answers on the connection it owns. The subsystem landed with no deterministic
/// coverage and could have none while the harness only dialed the primary.
///
/// Asserts the four frames were delivered rather than inferring them from a working
/// session: dialing a backup would also "work" under a silent redirect, which is
/// the design this replaced.
#[test]
fn login_via_backup_forwards_the_register_to_the_primary() {
    use iggy_binary_protocol::Command;

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed: 0xF02D_0001,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::with_shards_shell(
        usize::from(replica_count),
        1,
        std::iter::once(client_id),
        network_opts,
    );
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    sim.seed_stream_topic_partition(ns);

    // Replica 0 leads both planes at view 0, so replica 1 is a backup and the
    // login has to be forwarded.
    let client = SimClient::new(client_id);
    sim.shell_login_via(&client, 1);

    assert!(
        sim.network.delivered_any(Command::ForwardRegister),
        "no ForwardRegister crossed the wire: the backup answered the login \
         itself, so this covers nothing"
    );
    assert!(
        sim.network.delivered_any(Command::ForwardRegisterResult),
        "the forwarded register was never answered, so the login below \
         succeeded by some other route"
    );

    // Log out on the SAME backup: covers the other half of forwarding and proves
    // the session was real, only a bound session being torn down, with the
    // teardown replicating through the primary as the register did. A logout, not
    // a data request, because the session belongs to the connection and a backup
    // refuses a partition write for routing reasons (`NotPrimary`) that say
    // nothing about the session.
    let logout = client.logout();
    let request = logout.header().request;
    sim.submit_request(client_id, 1, logout.into_generic());
    let mut answered = false;
    for _ in 0..400 {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().request == request)
        {
            assert_eq!(
                reply.header().status,
                0,
                "logout on the forwarded session was refused (status {})",
                reply.header().status,
            );
            answered = true;
            break;
        }
    }
    assert!(answered, "no reply to the logout issued on the backup");
    assert!(
        sim.network.delivered_any(Command::ForwardLogout),
        "the backup committed the logout without asking the primary"
    );
    assert!(
        sim.network.delivered_any(Command::ForwardLogoutResult),
        "the forwarded logout was never answered"
    );
}
