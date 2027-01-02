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

use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use configs::partition::PartitionConfig;
use consensus::{MetadataHandle, PartitionsHandle};
use futures::channel::oneshot;
use futures::executor::block_on;
use iggy_binary_protocol::Operation;
use iggy_common::{ConsumerKind, IggyByteSize, IggyDuration, PollingStrategy};
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::Streams;
use partitions::{
    CREATED_REVISION_FILE, ChainLostReason, FatalCommit, PartitionRecoveryError,
    PartitionRecoveryRefusal, PollingArgs, PollingConsumer, ReleasedRead, WalStorage,
    write_revision_record_with_storage,
};
use server::server_error::ServerError;
use server_common::disk_io::DiskIo;
use server_common::sharding::IggyNamespace;
use shard::{PartitionRead, PartitionReadReply};

use crate::client::SimClient;
use crate::partition_repair_driver_tests::{
    file_cluster, partition_copy, send_messages_to, sized_cluster, step_until_committed,
    step_until_true,
};
use crate::stale_prepare_commit_tests::{poll_once, polled};
use crate::storage::{Crash, FaultMode, StorageOperation, StoragePhase};
use crate::tests::{complete_metadata_op, complete_now, retained_prepare};
use crate::{DISK_MODES, FileBackedConfig, SETUP_TOTAL_STEPS, SimReplica, Simulator};

const SEED: u64 = 0x5EED_0236;
const SEGMENT_BYTES: usize = 4096;
const FIRST: &[u8] = &[b'a'; SEGMENT_BYTES];
const BACKUP: u8 = 1;

#[test]
fn given_a_rotated_segment_when_the_journal_releases_a_body_should_repair_and_poll_from_files() {
    for disk_io in DISK_MODES {
        let (mut sim, client, namespace) = cluster(3, disk_io);
        let reply = send_messages_to(&mut sim, &client, 0, namespace, FIRST);
        assert_eq!(reply.header().status, 0);
        let op = reply.header().op;
        let expected = retained_prepare(&sim, 0, namespace, op);
        for payload in [b"second".as_slice(), b"third"] {
            let reply = send_messages_to(&mut sim, &client, 0, namespace, payload);
            assert_eq!(reply.header().status, 0);
        }
        assert!(
            step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
                sim.replicas[0]
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .peek_by_ns(&namespace)
                    .is_some_and(|copy| copy.log.journal().inner.evicted_header(op).is_some())
            }),
            "{disk_io:?} retained the first prepare despite the byte cap"
        );
        let replica = &sim.replicas[0];
        let storage = replica.partition_storage.clone();
        let copy = replica
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .unwrap();
        assert!(copy.log.segments().len() > 1);
        assert_eq!(copy.log.active_segment().start_offset, 1);
        block_on(check_files(replica, namespace, copy.created_revision()));

        let journal = &copy.log.journal().inner;
        assert!(journal.repair_entry(op).is_none());
        let released = journal.evicted_header(op).unwrap();
        storage.clear_trace();
        let read = ReleasedRead::new(&copy.log, vec![released], copy.storage());
        let mut bodies = block_on(read.read());
        let restored = bodies
            .take(&released)
            .expect("repair reads the released prepare");
        assert_eq!(restored.as_slice(), expected.as_slice());
        assert!(storage.trace().contains(&StorageOperation::Read));

        storage.clear_trace();
        let expected_messages = [
            (0, "a".repeat(SEGMENT_BYTES)),
            (1, "second".to_owned()),
            (2, "third".to_owned()),
        ];
        assert_eq!(polled(&mut sim, 0, namespace), expected_messages);
        assert!(storage.trace().contains(&StorageOperation::Read));
        if disk_io == DiskIo::Direct {
            let cache = sim.replicas[0]
                .partition_shard(namespace)
                .plane
                .partitions()
                .read_cache()
                .expect("direct partitions share a read cache");
            assert!(cache.take_metrics().local_block_misses > 0);
            assert_eq!(polled(&mut sim, 0, namespace), expected_messages);
            assert!(cache.take_metrics().local_block_hits > 0);
        }
    }
}

#[test]
fn given_a_flushed_batch_when_open_and_read_fail_should_retry_on_the_virtual_clock() {
    const BACKOFF: Duration = Duration::from_millis(10);
    let (mut sim, client, namespace) = cluster(1, DiskIo::Buffered);
    let sent = send_messages_to(&mut sim, &client, 0, namespace, b"flushed");
    assert_eq!(sent.header().status, 0);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.replicas[0]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .is_some_and(|copy| {
                copy.log.active_segment().size.as_bytes_u64() > 0
                    && copy.log.journal().inner.resident_messages() == 0
            })
    }));

    let storage = sim.replicas[0].partition_storage.clone();
    let args = PollingArgs::new(PollingStrategy::offset(0), 1, false);
    // The second poll reuses the descriptor opened by the first.
    for operation in [StorageOperation::Open, StorageOperation::Read] {
        storage.fail_at(0, FaultMode::Before);
        let poll = sim.poll_messages(0, namespace, PollingConsumer::Consumer(1, 0), &args);
        let (sender, mut reply) = oneshot::channel();
        sim.executor.spawn(async move {
            assert!(sender.send(poll.await).is_ok());
        });
        sim.run_pumps();
        assert_eq!(storage.trace(), [operation]);
        assert!(reply.try_recv().unwrap().is_none());
        sim.executor.advance_time(BACKOFF);
        sim.run_pumps();
        let fragments = reply.try_recv().unwrap().expect("retry completed").unwrap();
        assert!(
            !fragments.is_empty(),
            "poll lost the batch after {operation:?}"
        );
        assert!(storage.trace().starts_with(&[operation, operation]));
    }
}

#[test]
fn given_a_checkpoint_and_a_wal_tail_when_power_is_lost_should_reopen_and_continue_the_log() {
    for disk_io in DISK_MODES {
        let (mut sim, client, namespace) = cluster(1, disk_io);
        let reply = send_messages_to(&mut sim, &client, 0, namespace, FIRST);
        assert_eq!(reply.header().status, 0);
        let checkpoint = reply.header().op;
        assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            partition_copy(sim, 0, namespace).simulated_checkpoint_op() == checkpoint
        }));
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"tail");
        assert_eq!(reply.header().status, 0);
        let tail = reply.header().op;
        let partition = partition_copy(&sim, 0, namespace);
        assert_eq!(partition.simulated_checkpoint_op(), checkpoint);
        let checksum = partition.wal_checksum(tail).unwrap();
        let before = sim.offsets(0, namespace).unwrap();
        sim.replica_crash(0);
        sim.replica_restart(0);
        let recovered = partition_copy(&sim, 0, namespace);
        assert_eq!(recovered.simulated_checkpoint_op(), tail);
        assert_eq!(recovered.wal_checksum(tail), Some(checksum));
        assert!(!recovered.requires_state_transfer());
        assert!(step_until_committed(
            &mut sim,
            0,
            namespace,
            tail,
            SETUP_TOTAL_STEPS
        ));
        assert_eq!(sim.offsets(0, namespace), Some(before));
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"after");
        assert_eq!(reply.header().status, 0);
        assert_eq!(
            polled(&mut sim, 0, namespace),
            [
                (0, "a".repeat(SEGMENT_BYTES)),
                (1, "tail".to_owned()),
                (2, "after".to_owned()),
            ]
        );
    }
}

#[test]
fn given_a_committed_backup_when_restarted_should_recover_its_wal_before_probing_peers() {
    for disk_io in DISK_MODES {
        let (mut sim, client, namespace) = cluster(3, disk_io);
        let (op, checksum) = commit_on_backup(&mut sim, &client, namespace);
        let view = partition_copy(&sim, BACKUP, namespace).consensus().view();

        sim.replica_crash(BACKUP);
        sim.replica_restart(BACKUP);
        // Check before the first network step, while a peer still cannot repair the log.
        let recovered = partition_copy(&sim, BACKUP, namespace);
        assert_eq!(recovered.wal_checksum(op), Some(checksum));
        assert_eq!(recovered.consensus().view(), view);
        assert!(recovered.consensus().awaits_recovery_view());
        assert!(recovered.consensus().recovery_election_allowed());
        assert!(!recovered.requires_state_transfer());
        assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            let consensus = partition_copy(sim, BACKUP, namespace).consensus();
            !consensus.awaits_recovery_view() && consensus.commit_min() >= op
        }));
        assert_eq!(
            polled(&mut sim, BACKUP, namespace),
            [(0, "committed".to_owned())]
        );
        assert_eq!(sim.transfer_history.partition(namespace, BACKUP), []);
    }
}

#[test]
fn given_a_seeded_partition_when_restart_io_fails_once_should_reopen_the_log() {
    for operation in [StorageOperation::Exists, StorageOperation::Read] {
        let (mut sim, client, namespace) = cluster(1, DiskIo::Buffered);
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"committed");
        assert_eq!(reply.header().status, 0);
        sim.replica_crash(0);
        let faults = sim.storage_faults(0);
        if operation == StorageOperation::Exists {
            // Boot tolerates a failed `.removing` sweep, so fail the install backup probe after it.
            faults.fail_at(1, FaultMode::Before).unwrap();
        } else {
            faults.fail_next(operation, FaultMode::Before).unwrap();
        }
        sim.replica_restart(0);
        assert!(sim.partition_incarnation(0, namespace).is_none());
        if operation == StorageOperation::Exists {
            assert_eq!(
                sim.replicas[0].partition_storage.trace(),
                [StorageOperation::Exists, StorageOperation::Exists],
                "restart must stop at the install backup probe"
            );
        }
        assert!(
            step_until_committed(&mut sim, 0, namespace, reply.header().op, SETUP_TOTAL_STEPS),
            "restart did not retry after {operation:?}"
        );
        assert_eq!(
            polled(&mut sim, 0, namespace),
            [(0, "committed".to_owned())]
        );
    }
}

#[test]
fn given_an_unremovable_removing_dir_when_restarting_should_open_the_log_at_once() {
    let (mut sim, client, namespace) = cluster(1, DiskIo::Buffered);
    let reply = send_messages_to(&mut sim, &client, 0, namespace, b"committed");
    assert_eq!(reply.header().status, 0);
    sim.replica_crash(0);
    let replica = &sim.replicas[0];
    let removing = format!("{}.removing", replica.partition_path(namespace));
    block_on(
        replica
            .partition_storage
            .create_directories(Path::new(&removing)),
    )
    .unwrap();
    sim.storage_faults(0)
        .fail_next(StorageOperation::RemoveTree, FaultMode::Before)
        .unwrap();

    sim.replica_restart(0);

    assert!(
        sim.partition_incarnation(0, namespace).is_some(),
        "a failed sweep must not defer the partition"
    );
    assert!(
        block_on(
            sim.replicas[0]
                .partition_storage
                .exists(Path::new(&removing))
        )
        .unwrap(),
        "the sweep must fail for the boot to continue past it"
    );
    assert!(step_until_committed(
        &mut sim,
        0,
        namespace,
        reply.header().op,
        SETUP_TOTAL_STEPS
    ));
    assert_eq!(
        polled(&mut sim, 0, namespace),
        [(0, "committed".to_owned())]
    );
}

#[test]
fn given_a_pending_restart_when_the_fixture_is_recreated_should_mount_the_new_revision() {
    let (mut sim, client, namespace) = cluster(3, DiskIo::Buffered);
    sim.replica_crash(BACKUP);
    assert_recreation_during_restart(&mut sim, &client, namespace);
}

#[test]
fn given_a_mismatched_marker_when_the_fixture_is_recreated_should_retry_only_the_new_revision() {
    let (mut sim, client, namespace) = cluster(3, DiskIo::Buffered);
    let original = partition_copy(&sim, BACKUP, namespace).created_revision();
    sim.replica_crash(BACKUP);
    let replica = &sim.replicas[usize::from(BACKUP)];
    block_on(write_revision_record_with_storage(
        &replica.partition_storage,
        &replica.partition_path(namespace),
        CREATED_REVISION_FILE,
        original + 1,
    ))
    .unwrap();
    sim.replica_restart(BACKUP);
    assert!(
        sim.partition_incarnation(usize::from(BACKUP), namespace)
            .is_none()
    );
    assert!(
        !sim.replicas[usize::from(BACKUP)]
            .deferred_partitions
            .borrow()
            .contains(&namespace),
        "retry cannot fix a mismatched creation revision"
    );

    sim.replica_crash(BACKUP);
    assert_recreation_during_restart(&mut sim, &client, namespace);
}

fn assert_recreation_during_restart(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
) {
    let original = partition_copy(sim, 0, namespace).created_revision();
    sim.storage_faults(BACKUP)
        .pause_next(StorageOperation::Exists, StoragePhase::BeforeEffect);
    sim.replica_restart(BACKUP);
    assert!(sim.storage_faults(BACKUP).is_paused());

    recreate_fixture(sim, client, namespace);
    let replacement = partition_copy(sim, 0, namespace).created_revision();
    assert_ne!(replacement, original);
    sim.storage_faults(BACKUP).resume();
    sim.run_pumps();
    assert!(
        sim.replicas[usize::from(BACKUP)]
            .deferred_partitions
            .borrow()
            .contains(&namespace),
        "discarding the stale build must schedule its replacement"
    );
    assert!(step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
        sim.incarnation_settled(0, &[namespace])
    }));
    assert_eq!(
        partition_copy(sim, BACKUP, namespace).created_revision(),
        replacement
    );
}

#[test]
fn given_a_recreated_fixture_when_restarted_before_checkpoint_should_keep_its_create_op() {
    let (mut sim, client, namespace) = cluster(1, DiskIo::Buffered);
    recreate_fixture(&mut sim, &client, namespace);
    let created_op = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .with_committed_partition(namespace, |partition| partition.created_op)
        .expect("the recreated partition is committed");
    assert!(created_op > 0);
    assert_eq!(
        partition_copy(&sim, 0, namespace).simulated_checkpoint_op(),
        0
    );

    sim.replica_crash(0);
    sim.replica_restart(0);
    let owner = Rc::clone(sim.replicas[0].partition_shard(namespace));
    let poll = PartitionRead::Poll {
        consumer: PollingConsumer::Consumer(1, 0),
        args: PollingArgs::new(PollingStrategy::offset(0), 1, false),
        metadata: None,
    };
    let reply = complete_now(&mut sim, async move {
        owner.partition_read(namespace, poll).await
    });
    let Some(PartitionReadReply::Poll { context, .. }) = reply else {
        panic!("the recovered partition must serve a poll, got {reply:?}");
    };
    assert_eq!(context.metadata_op, created_op);
}

#[test]
fn given_a_recovered_direct_copy_when_the_journal_budget_is_too_small_should_preserve_the_wal() {
    let (mut sim, client, namespace) = cluster(3, DiskIo::Direct);
    let (op, checksum) = commit_on_backup(&mut sim, &client, namespace);
    sim.replica_crash(BACKUP);

    let config = Rc::make_mut(&mut sim.file_backed);
    let previous = config.partition.journal_memory_node_bytes_max;
    config.partition.journal_memory_node_bytes_max = IggyByteSize::new(1);
    sim.replica_restart(BACKUP);
    assert!(
        sim.replicas[usize::from(BACKUP)]
            .files
            .pending
            .borrow()
            .is_empty()
    );
    assert!(
        sim.partition_incarnation(usize::from(BACKUP), namespace)
            .is_none()
    );
    sim.replica_crash(BACKUP);
    Rc::make_mut(&mut sim.file_backed)
        .partition
        .journal_memory_node_bytes_max = previous;
    sim.replica_restart(BACKUP);
    let recovered = partition_copy(&sim, BACKUP, namespace);
    assert_eq!(recovered.wal_checksum(op), Some(checksum));
    assert!(!recovered.requires_state_transfer());
}

#[test]
fn given_a_tiered_copy_without_chain_or_log_when_booting_should_refuse_before_wal_recreates_the_log()
 {
    for mode in DISK_MODES {
        let (mut sim, client, namespace) = cluster(1, mode);
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"acknowledged");
        assert_eq!(reply.header().status, 0);
        let replica = &sim.replicas[0];
        let shard = replica.partition_shard(namespace);
        let mut boot = super::prepare_partition(replica, namespace, sim.consumer_offsets_max)
            .expect("recorded copy");
        assert!(!boot.first_initialization);
        boot.materialisation.runtime.topic.tiered_storage = true;
        let disk = replica.partition_storage.fork();
        let directory = replica.partition_path(namespace);
        let chain = partitions::segment_chain::chain_path(&directory);
        let path = shard.plane.partitions().config().get_messages_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
            0,
        );
        block_on(disk.remove_file(Path::new(&path))).unwrap();
        assert!(!block_on(disk.exists(Path::new(&chain))).unwrap());
        let result = block_on(boot.open(
            shard,
            namespace,
            WalStorage::Injected(Rc::new(disk.clone())),
            &sim.file_backed,
            false,
        ));
        assert!(matches!(
            result.map_err(|error| *error),
            Err(ServerError::PartitionRecovery(
                PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::ChainLost {
                        reason: ChainLostReason::NoLocalLog,
                        ..
                    },
                    ..
                }
            ))
        ));
        assert!(!block_on(disk.exists(Path::new(&path))).unwrap());
        assert!(!block_on(disk.exists(Path::new(&chain))).unwrap());
    }
}

#[test]
fn given_tiered_copy_without_chain_log_or_init_record_when_wal_has_head_should_refuse() {
    let (mut sim, client, namespace) = cluster(1, DiskIo::Buffered);
    let first = send_messages_to(&mut sim, &client, 0, namespace, FIRST);
    assert_eq!(first.header().status, 0);
    let second = send_messages_to(&mut sim, &client, 0, namespace, b"tail");
    assert_eq!(second.header().status, 0);
    let target_op = second.header().op;
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, 0, namespace).simulated_checkpoint_op() >= target_op
    }));

    let replica = &sim.replicas[0];
    let shard = replica.partition_shard(namespace);
    let mut boot = super::prepare_partition(replica, namespace, sim.consumer_offsets_max)
        .expect("recorded copy");
    boot.materialisation.runtime.topic.tiered_storage = true;
    // Simulate a lost initialization record (`first_initialization = true`).
    boot.first_initialization = true;

    let disk = replica.partition_storage.fork();
    let directory = replica.partition_path(namespace);
    let chain = partitions::segment_chain::chain_path(&directory);
    let cfg = shard.plane.partitions().config();
    for start in [0u64, 1] {
        for path in [
            cfg.get_messages_path(
                namespace.stream_id(),
                namespace.topic_id(),
                namespace.partition_id(),
                start,
            ),
            cfg.get_index_path(
                namespace.stream_id(),
                namespace.topic_id(),
                namespace.partition_id(),
                start,
            ),
        ] {
            if block_on(disk.exists(Path::new(&path))).unwrap() {
                block_on(disk.remove_file(Path::new(&path))).unwrap();
            }
        }
    }
    assert!(!block_on(disk.exists(Path::new(&chain))).unwrap());

    let result = block_on(boot.open(
        shard,
        namespace,
        WalStorage::Injected(Rc::new(disk.clone())),
        &sim.file_backed,
        false,
    ));
    assert!(
        matches!(
            result.map_err(|error| *error),
            Err(ServerError::PartitionRecovery(
                PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::ChainLost {
                        reason: ChainLostReason::NoLocalLog,
                        ..
                    },
                    ..
                }
            ))
        ),
        "tiered copy with published WAL head must be refused even without initialization record"
    );
    for start in [0u64, 1] {
        let log = cfg.get_messages_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
            start,
        );
        assert!(!block_on(disk.exists(Path::new(&log))).unwrap());
    }
}

#[test]
fn given_empty_tiered_copy_without_chain_log_or_init_record_when_wal_head_is_zero_should_load() {
    let (sim, _client, namespace) = cluster(1, DiskIo::Buffered);
    let replica = &sim.replicas[0];
    let shard = replica.partition_shard(namespace);
    let mut boot = super::prepare_partition(replica, namespace, sim.consumer_offsets_max)
        .expect("recorded copy");
    boot.materialisation.runtime.topic.tiered_storage = true;
    boot.first_initialization = true;

    let disk = replica.partition_storage.fork();
    let directory = replica.partition_path(namespace);
    let chain = partitions::segment_chain::chain_path(&directory);
    let cfg = shard.plane.partitions().config();
    for path in [
        cfg.get_messages_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
            0,
        ),
        cfg.get_index_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
            0,
        ),
    ] {
        if block_on(disk.exists(Path::new(&path))).unwrap() {
            block_on(disk.remove_file(Path::new(&path))).unwrap();
        }
    }
    assert!(!block_on(disk.exists(Path::new(&chain))).unwrap());

    let result = block_on(boot.open(
        shard,
        namespace,
        WalStorage::Injected(Rc::new(disk)),
        &sim.file_backed,
        false,
    ));
    assert!(
        result.is_ok(),
        "genuinely empty tiered copy with WAL head 0 must still load: {:?}",
        result.err()
    );
}

#[test]
fn given_a_singleton_when_a_crash_interrupts_the_first_build_should_finish_on_restart() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut baseline, _) = sized_cluster(SEED, 1, 1);
    baseline.replicas[0].partition_storage.clear_trace();
    baseline.init_partition(namespace);
    let trace = baseline.replicas[0].partition_storage.trace();
    assert!(trace.contains(&StorageOperation::Create), "{trace:?}");

    for cut in 0..=trace.len() {
        let (mut sim, client) = sized_cluster(SEED, 1, 1);
        sim.storage_faults(0).cut_after(cut, Crash::PowerLoss);
        sim.init_partition(namespace);
        assert!(sim.is_crashed(0), "unreached cut {cut}");
        sim.replica_restart(0);
        assert!(
            sim.partition_incarnation(0, namespace).is_some(),
            "refused restart after {cut} operations: {trace:?}"
        );
        sim.register_client_with_primary(&client);
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"after restart");
        assert_eq!(reply.header().status, 0);
        assert_eq!(
            polled(&mut sim, 0, namespace),
            [(0, "after restart".to_owned())]
        );
    }
}

#[test]
fn given_a_singleton_when_its_wal_is_lost_should_refuse_an_empty_replacement() {
    let (mut sim, client, namespace) = cluster(1, DiskIo::Buffered);
    let reply = send_messages_to(&mut sim, &client, 0, namespace, b"acknowledged");
    assert_eq!(reply.header().status, 0);
    sim.replica_crash(0);
    sim.storage_faults(0)
        .pause_next(StorageOperation::Exists, StoragePhase::BeforeEffect);
    sim.replica_restart_losing_partitions(0, &[namespace]);
    assert!(sim.storage_faults(0).is_paused());
    assert!(
        sim.replicas[0]
            .files
            .pending
            .borrow()
            .contains_key(&namespace),
        "the restarted replica must attempt to rebuild the missing copy"
    );
    sim.storage_faults(0).resume();
    sim.run_pumps();
    let replica = &sim.replicas[0];
    assert!(
        replica
            .partition_superblocks
            .borrow()
            .contains_key(&namespace)
    );
    assert!(replica.files.pending.borrow().is_empty());
    assert!(sim.partition_incarnation(0, namespace).is_none());
    let directory = replica.partition_path(namespace);
    assert!(!block_on(replica.partition_storage.exists(Path::new(&directory))).unwrap());
}

fn cluster(replica_count: u8, disk_io: DiskIo) -> (Simulator, SimClient, IggyNamespace) {
    let namespace = IggyNamespace::new(1, 1, 0);
    let segment_size = IggyByteSize::new(SEGMENT_BYTES as u64);
    let (sim, client) = file_cluster(
        SEED,
        replica_count,
        namespace,
        false,
        FileBackedConfig {
            segment_size,
            messages_required_to_save: 1,
            partition: PartitionConfig {
                disk_io,
                evicted_ring_bytes_max: segment_size,
                checkpoint_idle_delay: IggyDuration::new(Duration::from_secs(1)),
                ..PartitionConfig::default()
            },
            ..FileBackedConfig::default()
        },
    );
    (sim, client, namespace)
}

fn recreate_fixture(sim: &mut Simulator, client: &SimClient, namespace: IggyNamespace) {
    let stream = Streams::seeded_stream_name(namespace.stream_id());
    let topic = Streams::seeded_topic_name(namespace.stream_id(), namespace.topic_id());
    complete_metadata_op(sim, client, client.delete_topic(&stream, &topic));
    complete_metadata_op(sim, client, client.create_topic(&stream, &topic, 1));
}

fn commit_on_backup(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
) -> (u64, u128) {
    let reply = send_messages_to(sim, client, 0, namespace, b"committed");
    assert_eq!(reply.header().status, 0);
    let op = reply.header().op;
    assert!(step_until_committed(
        sim,
        BACKUP,
        namespace,
        op,
        SETUP_TOTAL_STEPS
    ));
    let checksum = partition_copy(sim, BACKUP, namespace)
        .wal_checksum(op)
        .expect("the backup accepted the prepare");
    (op, checksum)
}

async fn check_files(replica: &SimReplica, namespace: IggyNamespace, epoch: u64) {
    let config = replica
        .partition_shard(namespace)
        .plane
        .partitions()
        .config();
    let storage = &replica.partition_storage;
    let stream = namespace.stream_id();
    let topic = namespace.topic_id();
    let partition = namespace.partition_id();
    let directory = replica.partition_path(namespace);
    for path in [
        format!("{directory}/{CREATED_REVISION_FILE}"),
        format!("{directory}/prepares-{epoch}"),
        config.get_consumer_offsets_path(stream, topic, partition),
        config.get_consumer_group_offsets_path(stream, topic, partition),
        config.get_external_group_offsets_path(stream, topic, partition),
    ] {
        assert!(
            storage.exists(Path::new(&path)).await.unwrap(),
            "{path} missing"
        );
    }
    for path in [
        config.get_messages_path(stream, topic, partition, 0),
        config.get_index_path(stream, topic, partition, 0),
    ] {
        assert!(
            storage.metadata(Path::new(&path)).await.unwrap().length > 0,
            "{path} empty"
        );
    }
}

#[test]
fn given_auto_commit_after_failed_writeback_and_restart_when_power_lost_should_keep_offset() {
    const CONSUMER_ID: u32 = 1;
    let (mut sim, client, namespace) = cluster(1, DiskIo::Buffered);
    for _ in 0..4 {
        let reply = send_messages_to(&mut sim, &client, 0, namespace, b"auto-commit-msg");
        assert_eq!(reply.header().status, 0);
    }
    let consumer = PollingConsumer::Consumer(CONSUMER_ID as usize, 0);
    let args = PollingArgs::new(PollingStrategy::next(), 2, true);
    let first_poll = poll_once(&mut sim, 0, namespace, consumer, &args).unwrap();
    assert_eq!(first_poll.len(), 2);
    let first_commit_op = partition_copy(&sim, 0, namespace).consensus().commit_min();
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, 0, namespace).simulated_checkpoint_op() >= first_commit_op
    }));

    let second_poll = poll_once(&mut sim, 0, namespace, consumer, &args).unwrap();
    assert_eq!(second_poll.len(), 2);
    let second_commit_op = partition_copy(&sim, 0, namespace).consensus().commit_min();
    assert!(second_commit_op > first_commit_op);
    assert!(step_until_committed(
        &mut sim,
        0,
        namespace,
        second_commit_op,
        SETUP_TOTAL_STEPS
    ));

    sim.expect_partition_fault(
        0,
        FatalCommit {
            namespace_raw: namespace.inner(),
            op: second_commit_op,
            operation: Some(Operation::SendMessages),
        },
        Crash::Process,
    );
    sim.replicas[0]
        .partition_storage
        .fail_writeback_keeping_cache();
    assert!(
        step_until_true(&mut sim, 60_000, |sim| sim.is_crashed(0)),
        "failed offset writeback did not stop replica 0 on checkpoint"
    );

    sim.replica_restart(0);
    assert!(
        step_until_true(&mut sim, 60_000, |sim| {
            partition_copy(sim, 0, namespace).simulated_checkpoint_op() >= second_commit_op
        }),
        "restarted replica never checkpointed past auto-commit op {second_commit_op}"
    );
    sim.replica_crash(0);
    sim.replica_restart(0);
    assert!(step_until_committed(
        &mut sim,
        0,
        namespace,
        second_commit_op,
        SETUP_TOTAL_STEPS
    ));

    let stored = partition_copy(&sim, 0, namespace)
        .retained_consumer_offsets(ConsumerKind::Consumer)
        .into_iter()
        .find_map(|(id, offset)| (id == CONSUMER_ID).then_some(offset));
    assert_eq!(
        stored,
        Some(3),
        "auto-committed offset regressed after failed writeback, restart, and power loss"
    );
    let after = poll_once(&mut sim, 0, namespace, consumer, &args).unwrap();
    assert!(
        after.is_empty(),
        "next poll redelivered already auto-committed messages: {after:?}"
    );
}

#[test]
fn given_ordinary_copy_missing_first_of_two_segments_when_restarted_should_refuse() {
    let (mut sim, client, namespace) = cluster(3, DiskIo::Buffered);
    let first = send_messages_to(&mut sim, &client, 0, namespace, FIRST);
    assert_eq!(first.header().status, 0);
    let second = send_messages_to(&mut sim, &client, 0, namespace, b"second");
    assert_eq!(second.header().status, 0);
    let op = second.header().op;
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, BACKUP, namespace).simulated_checkpoint_op() >= op
    }));
    assert!(partition_copy(&sim, BACKUP, namespace).log.segments().len() >= 2);

    sim.replica_crash(BACKUP);
    let replica = &sim.replicas[usize::from(BACKUP)];
    let dir = replica.partition_path(namespace);
    let config = replica
        .partition_shard(namespace)
        .plane
        .partitions()
        .config();
    let stream = namespace.stream_id();
    let topic = namespace.topic_id();
    let partition = namespace.partition_id();
    let log = config.get_messages_path(stream, topic, partition, 0);
    let index = config.get_index_path(stream, topic, partition, 0);
    block_on(async {
        replica
            .partition_storage
            .remove_file(Path::new(&log))
            .await
            .unwrap();
        replica
            .partition_storage
            .remove_file(Path::new(&index))
            .await
            .unwrap();
        replica
            .partition_storage
            .sync_directory(Path::new(&dir))
            .await
            .unwrap();
    });

    sim.replica_restart(BACKUP);
    assert!(
        sim.partition_incarnation(usize::from(BACKUP), namespace)
            .is_none(),
        "copy missing its first segment must be refused instead of loading as healthy"
    );
}

#[test]
fn given_ordinary_copy_missing_only_full_segment_when_restarted_should_refuse() {
    let (mut sim, client, namespace) = cluster(3, DiskIo::Buffered);
    let first = send_messages_to(&mut sim, &client, 0, namespace, FIRST);
    assert_eq!(first.header().status, 0);
    let op = first.header().op;
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, BACKUP, namespace).simulated_checkpoint_op() >= op
    }));

    sim.replica_crash(BACKUP);
    let replica = &sim.replicas[usize::from(BACKUP)];
    let dir = replica.partition_path(namespace);
    let config = replica
        .partition_shard(namespace)
        .plane
        .partitions()
        .config();
    let stream = namespace.stream_id();
    let topic = namespace.topic_id();
    let partition = namespace.partition_id();
    let log = config.get_messages_path(stream, topic, partition, 0);
    let index = config.get_index_path(stream, topic, partition, 0);
    block_on(async {
        replica
            .partition_storage
            .remove_file(Path::new(&log))
            .await
            .unwrap();
        replica
            .partition_storage
            .remove_file(Path::new(&index))
            .await
            .unwrap();
        replica
            .partition_storage
            .sync_directory(Path::new(&dir))
            .await
            .unwrap();
    });

    sim.replica_restart(BACKUP);
    assert!(
        sim.partition_incarnation(usize::from(BACKUP), namespace)
            .is_none(),
        "copy missing its only full segment must be refused instead of loading as empty"
    );
}

#[test]
fn given_corrupt_retained_front_when_first_segment_missing_should_refuse() {
    for corrupt_kind in ["short_length", "bad_checksum"] {
        let (mut sim, client, namespace) = cluster(3, DiskIo::Buffered);
        let first = send_messages_to(&mut sim, &client, 0, namespace, FIRST);
        assert_eq!(first.header().status, 0);
        let second = send_messages_to(&mut sim, &client, 0, namespace, b"second");
        assert_eq!(second.header().status, 0);
        let op = second.header().op;
        assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            partition_copy(sim, BACKUP, namespace).simulated_checkpoint_op() >= op
        }));
        assert!(partition_copy(&sim, BACKUP, namespace).log.segments().len() >= 2);

        sim.replica_crash(BACKUP);
        let replica = &sim.replicas[usize::from(BACKUP)];
        let dir = replica.partition_path(namespace);
        let config = replica
            .partition_shard(namespace)
            .plane
            .partitions()
            .config();
        let stream = namespace.stream_id();
        let topic = namespace.topic_id();
        let partition = namespace.partition_id();
        let log = config.get_messages_path(stream, topic, partition, 0);
        let index = config.get_index_path(stream, topic, partition, 0);
        let front = Path::new(&dir).join("retained.front");
        block_on(async {
            replica
                .partition_storage
                .remove_file(Path::new(&log))
                .await
                .unwrap();
            replica
                .partition_storage
                .remove_file(Path::new(&index))
                .await
                .unwrap();
            let mut file = replica
                .partition_storage
                .open(&front, OpenMode::ReadWrite)
                .await
                .unwrap();
            if corrupt_kind == "short_length" {
                file.truncate(12).await.unwrap();
            } else {
                let mut bytes = file.read(0, 40).await.unwrap();
                bytes[39] ^= 0xff;
                file.write(0, bytes).await.unwrap();
            }
            file.sync_all().await.unwrap();
            replica
                .partition_storage
                .sync_directory(Path::new(&dir))
                .await
                .unwrap();
        });

        sim.replica_restart(BACKUP);
        assert!(
            sim.partition_incarnation(usize::from(BACKUP), namespace)
                .is_none(),
            "corrupt retained.front ({corrupt_kind}) must refuse recovery instead of serving shortened log"
        );
    }
}

#[test]
fn given_ordinary_copy_missing_first_segment_when_rebuilt_from_peer_should_recover_all_messages() {
    let (mut sim, client, namespace) = cluster(3, DiskIo::Buffered);
    let first = send_messages_to(&mut sim, &client, 0, namespace, FIRST);
    assert_eq!(first.header().status, 0);
    let second = send_messages_to(&mut sim, &client, 0, namespace, b"second");
    assert_eq!(second.header().status, 0);
    let op = second.header().op;
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, BACKUP, namespace).simulated_checkpoint_op() >= op
    }));
    assert!(partition_copy(&sim, BACKUP, namespace).log.segments().len() >= 2);

    sim.replica_crash(BACKUP);
    let replica = &sim.replicas[usize::from(BACKUP)];
    let dir = replica.partition_path(namespace);
    let config = replica
        .partition_shard(namespace)
        .plane
        .partitions()
        .config();
    let log = config.get_messages_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
        0,
    );
    let index = config.get_index_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
        0,
    );
    block_on(async {
        replica
            .partition_storage
            .remove_file(Path::new(&log))
            .await
            .unwrap();
        replica
            .partition_storage
            .remove_file(Path::new(&index))
            .await
            .unwrap();
        replica
            .partition_storage
            .sync_directory(Path::new(&dir))
            .await
            .unwrap();
    });

    sim.replica_restart(BACKUP);
    assert!(
        sim.partition_incarnation(usize::from(BACKUP), namespace)
            .is_none(),
        "damaged copy must be refused before rebuild"
    );
    sim.replica_crash(BACKUP);
    sim.replica_restart_losing_partitions(BACKUP, &[namespace]);
    assert!(
        step_until_true(&mut sim, 40_000, |sim| {
            sim.partition_consensus_state(usize::from(BACKUP), namespace)
                .is_some_and(|state| {
                    state.status == consensus::Status::Normal && state.commit_min >= op
                })
                && !partition_copy(sim, BACKUP, namespace).requires_state_transfer()
        }),
        "rebuilt copy did not catch up from intact peers"
    );
    let recovered = crate::stale_prepare_commit_tests::polled(&mut sim, BACKUP, namespace);
    let bodies: Vec<&str> = recovered.iter().map(|(_, body)| body.as_str()).collect();
    assert_eq!(bodies, vec![std::str::from_utf8(FIRST).unwrap(), "second"]);
}
