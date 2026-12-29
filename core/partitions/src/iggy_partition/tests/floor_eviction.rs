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

use super::checkpoint_policy::reboot_into;
use super::eviction::{
    KEEP_NOTHING, chain_records, checkpoint_wal, evict, reboot, replicate_offsets,
    settle_eviction_io, store_for_eviction, tiered_partition_on_disk,
    tiered_partition_on_disk_with, tiered_partition_with_wal, wal_segment_size,
};
use super::remote_poll::{attach, layout, upload_sealed_objects};
use super::segment_chain::{PREFIX, tiered_partition};
use super::*;
use crate::segment_chain::SegmentRecord;
use crate::segment_chain::{ChainRecord, chain_path, hash_segment_file};
use crate::segment_verify::SEGMENT_VERIFY_BATCH_MAX;
use crate::state_machine::MachineCommand;
use crate::tiered_floor::{ADVANCE_TIERED_FLOOR, AdvanceTieredFloor};
use crate::{
    ExecutorSegmentVerifier, ObjectHead, SegmentHeads, SegmentLocation, SegmentUpload,
    SegmentVerifier, SegmentVerifyReport, Unanswered, VerifyBegin, upload_segment,
};
use iggy_object_store::{
    InlineTierExecutor, MemoryStore, ObjectMeta, ObjectStoreError, SegmentMetadata, UserMetadata,
};
use std::time::SystemTime;

/// Sealed segments of a partition with [`RECEIVER_OPS`] one-message ops, as
/// `(first offset, last offset)`.
const SEALED: [(u64, u64); 2] = [(0, 1), (2, 3)];

/// The advance the primary commits once the store holds the segment from
/// `start` to `up_to`, with the hash of the bytes this replica holds.
pub(super) async fn advance_over(
    directory: &Path,
    (start, up_to): (u64, u64),
) -> AdvanceTieredFloor {
    let log = directory.join(format!("{start:020}.log"));
    let size = std::fs::metadata(&log).unwrap().len();
    let hashes = hash_segment_file(
        &log.to_string_lossy(),
        size,
        server_common::disk_io::DiskIo::Buffered,
    )
    .await
    .unwrap();
    AdvanceTieredFloor {
        start,
        up_to,
        hash: hashes.blake3,
    }
}

/// Apply `advance` as the commit path does: to the floor machine, and then to
/// the partition's own bookkeeping.
pub(super) async fn apply<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    op: u64,
    advance: AdvanceTieredFloor,
) {
    apply_to_floor(partition, op, advance);
    partition.note_tiered_advance(advance);
    Box::pin(settle_eviction_io(partition, &repair_config())).await;
}

/// Apply `advance` to the floor machine alone, as a restart that restores the
/// floor from a WAL checkpoint past the advance leaves it.
fn apply_to_floor<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    op: u64,
    advance: AdvanceTieredFloor,
) {
    let _ = partition.register_builtin_state_machines();
    let payload = advance.encode();
    let applied = partition
        .state_machines
        .apply(
            op,
            MachineCommand {
                kind: ADVANCE_TIERED_FLOOR,
                payload: &payload,
            },
        )
        .unwrap();
    assert_eq!(applied, crate::state_machine::Applied::Changed);
}

fn locations<B: MessageBus>(partition: &IggyPartition<B>) -> Vec<SegmentLocation> {
    partition
        .log
        .segments()
        .iter()
        .map(|segment| segment.location)
        .collect()
}

const LOCAL: SegmentLocation = SegmentLocation::Local;
const REMOTE: SegmentLocation = SegmentLocation::Remote;

#[compio::test]
async fn given_an_envelope_that_keeps_nothing_when_advances_apply_should_evict_each_segment_they_confirm()
 {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    Box::pin(store_for_eviction(
        &mut partition,
        &SEALED.map(|(start, _)| start),
    ))
    .await;
    partition.set_local_envelope(Some(KEEP_NOTHING));
    let first = Box::pin(advance_over(directory.path(), SEALED[0])).await;
    let second = Box::pin(advance_over(directory.path(), SEALED[1])).await;

    Box::pin(apply(&mut partition, 100, first)).await;

    assert_eq!(partition.tiered_floor(), Some(1));
    assert_eq!(locations(&partition), [REMOTE, LOCAL, LOCAL]);
    assert!(
        chain_records(directory.path())
            .await
            .contains(&ChainRecord::Advanced(first))
    );

    Box::pin(apply(&mut partition, 101, second)).await;

    assert_eq!(locations(&partition), [REMOTE, REMOTE, LOCAL]);
    assert_eq!(partition.tiered_divergences(), Vec::<u64>::new());
}

#[compio::test]
async fn given_no_envelope_when_an_advance_applies_should_confirm_and_wait_for_the_cleaner() {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    Box::pin(store_for_eviction(&mut partition, &[SEALED[0].0])).await;
    let first = Box::pin(advance_over(directory.path(), SEALED[0])).await;

    Box::pin(apply(&mut partition, 100, first)).await;
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);

    // The cleaner's pass brings the envelope and evicts what is confirmed.
    partition.set_local_envelope(Some(KEEP_NOTHING));
    partition.stage_eviction(IggyTimestamp::now());
    Box::pin(settle_eviction_io(&mut partition, &repair_config())).await;
    assert_eq!(locations(&partition), [REMOTE, LOCAL, LOCAL]);
}

#[compio::test]
async fn given_queued_evictions_when_the_local_envelope_widens_should_keep_the_newly_covered_logs()
{
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    Box::pin(store_for_eviction(
        &mut partition,
        &SEALED.map(|(start, _)| start),
    ))
    .await;
    let first = Box::pin(advance_over(directory.path(), SEALED[0])).await;
    let second = Box::pin(advance_over(directory.path(), SEALED[1])).await;
    Box::pin(apply(&mut partition, 100, first)).await;
    Box::pin(apply(&mut partition, 101, second)).await;

    let second_size = partition.log.segments()[1].size.as_bytes_u64();
    let now = IggyTimestamp::now();
    for (size, first_location) in [(None, LOCAL), (Some(second_size), REMOTE)] {
        let wider = LocalEnvelope {
            size,
            ..KEEP_NOTHING
        };
        partition.set_local_envelope(Some(wider));
        // Queue a pass with a tighter envelope before the cleaner stages the current one.
        Box::pin(partition.evict_segments(now, second.up_to, KEEP_NOTHING)).await;
        assert_eq!(partition.maintenance.eviction, Some(second.up_to));

        partition.stage_eviction(now);
        assert_eq!(partition.maintenance.eviction, size.map(|_| first.up_to));
        Box::pin(settle_eviction_io(&mut partition, &repair_config())).await;

        assert_eq!(locations(&partition), [first_location, LOCAL, LOCAL]);
        for (start, expected) in [(first.start, first_location), (second.start, LOCAL)] {
            let log = directory.path().join(format!("{start:020}.log"));
            assert_eq!(log.is_file(), expected == LOCAL);
        }
    }
}

#[compio::test]
async fn given_an_advance_that_contradicts_the_local_segment_when_it_applies_should_keep_the_segment_and_report_it()
 {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    Box::pin(store_for_eviction(
        &mut partition,
        &SEALED.map(|(start, _)| start),
    ))
    .await;
    partition.set_local_envelope(Some(KEEP_NOTHING));
    let other_bytes = AdvanceTieredFloor {
        hash: [9; 32],
        ..Box::pin(advance_over(directory.path(), SEALED[0])).await
    };
    // The store's segment ends at offset 2, inside this replica's second one.
    let other_end = AdvanceTieredFloor {
        start: 2,
        up_to: 2,
        hash: [9; 32],
    };

    Box::pin(apply(&mut partition, 100, other_bytes)).await;
    Box::pin(apply(&mut partition, 101, other_end)).await;

    assert_eq!(partition.tiered_floor(), Some(2));
    assert_eq!(partition.tiered_divergences(), [1, 2]);
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);
    // Nothing later clears a divergence, so the segments never leave.
    Box::pin(evict(&mut partition, u64::MAX, KEEP_NOTHING)).await;
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);
    assert!(matches!(partition.begin_floor_repair(0), VerifyBegin::Idle));
}

#[compio::test]
async fn given_advances_before_the_chain_exists_when_tiering_is_enabled_should_record_and_settle_them()
 {
    let config = repair_config();
    let (directory, mut partition) = Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    let batch_len = build_segment_record(partition.namespace(), 0).len() as u64;
    let segment_size = IggyByteSize::from(BATCHES_PER_SEGMENT * batch_len);
    partition.runtime_options.segment_size = Some(segment_size);
    partition.log.active_segment_mut().max_size = segment_size;
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    Box::pin(commit_records(
        &mut partition,
        1,
        &segment_records(RECEIVER_OPS),
    ))
    .await;
    partition.set_local_envelope(Some(KEEP_NOTHING));
    let first = Box::pin(advance_over(directory.path(), SEALED[0])).await;
    // There is no sealed chain record to construct an upload from yet.
    let store = Rc::new(MemoryStore::new());
    upload_sealed_objects(&store, directory.path(), &[first.start]).await;
    attach(&mut partition, store);

    Box::pin(apply(&mut partition, 100, first)).await;
    assert!(!partition.is_tiered());
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);

    partition.enable_tiering(PREFIX);
    Box::pin(settle_eviction_io(&mut partition, &config)).await;

    // The advance is recorded before the segment's hash from disk settles it.
    assert_eq!(locations(&partition), [REMOTE, LOCAL, LOCAL]);
}

#[compio::test]
async fn given_a_recorded_advance_when_the_replica_restarts_should_still_confirm_its_segment() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let first = Box::pin(advance_over(&directory, SEALED[0])).await;
    Box::pin(apply(&mut partition, 100, first)).await;
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);
    drop(partition);

    let mut rebooted = Box::pin(reboot(&config)).await;
    Box::pin(store_for_eviction(
        &mut rebooted,
        &SEALED.map(|(start, _)| start),
    ))
    .await;

    // The floor comes back with the machine's snapshot, which this bare
    // reboot does not restore, and nothing leaves above the floor.
    rebooted.set_local_envelope(Some(KEEP_NOTHING));
    rebooted.stage_eviction(IggyTimestamp::now());
    Box::pin(settle_partition_io(&mut rebooted, &repair_config())).await;
    assert_eq!(locations(&rebooted)[..2], [LOCAL, LOCAL]);

    Box::pin(evict(&mut rebooted, u64::MAX, KEEP_NOTHING)).await;
    assert_eq!(
        locations(&rebooted)[..2],
        [REMOTE, LOCAL],
        "only the segment an advance confirmed may leave"
    );
}

#[compio::test]
async fn given_a_committed_advance_when_it_applies_should_reach_the_partition_once() {
    let mut partition = Box::new(test_partition_with_replicas(1));
    partition.register_builtin_state_machines().unwrap();
    let advance = AdvanceTieredFloor {
        start: 0,
        up_to: 9,
        hash: [7; 32],
    };
    // A refused advance changes nothing, so the partition never hears of it.
    let gap = AdvanceTieredFloor {
        start: 20,
        up_to: 29,
        hash: [7; 32],
    };
    for (request, advance) in [(1, advance), (2, gap)] {
        let request = partition
            .advance_tiered_floor_request(&advance, request)
            .unwrap();
        Box::pin(partition.on_request(request, None)).await;
    }

    crate::state_machine::tests::commit_all(&mut partition).await;

    assert_eq!(partition.tiered_floor(), Some(9));
    assert_eq!(partition.pending_advances, [advance]);
}

/// A partition with an open chain and a WAL that a checkpoint is due on, and
/// its directory.
async fn partition_due_a_checkpoint() -> (
    tempfile::TempDir,
    PartitionsConfig,
    PathBuf,
    IggyPartition<RecordingBus>,
) {
    let root = tempfile::tempdir().unwrap();
    let mut config = repair_config();
    config.path_layout.streams_root = root.path().to_string_lossy().into_owned();
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    std::fs::create_dir_all(&directory).unwrap();
    let (mut partition, _) = recording_partition_at(1, 3);
    partition.set_partition_dir(directory.to_string_lossy().into_owned());
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.runtime_options.consumer_offset_durability = iggy_common::Durability::Replicated;
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    Box::pin(partition.open_segment_chain(PREFIX))
        .await
        .unwrap();
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let prepare = checksummed_segment_prepare(1, 0, 0, b"payload");
    let writer = hold_wal_writer(&persistence);
    Box::pin(partition.on_replicate(prepare)).await;
    writer.await;
    Box::pin(commit_on_heartbeat(&mut partition, &config, 1)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    persistence.request_checkpoint();
    assert!(partition.needs_persistence_checkpoint());
    (root, config, directory, partition)
}

const UNSEALED_ADVANCE: AdvanceTieredFloor = AdvanceTieredFloor {
    start: 0,
    up_to: 0,
    hash: [7; 32],
};

/// The checkpoint keeps the floor and lets the WAL drop the advance, so a
/// checkpoint taken before the chain holds the advance would leave a restarted
/// replica to find the segment in the store before it can evict it.
#[compio::test]
async fn given_an_advance_not_yet_in_the_chain_when_a_checkpoint_is_due_should_wait_for_its_record()
{
    let (_root, config, directory, mut partition) = Box::pin(partition_due_a_checkpoint()).await;
    let advance = UNSEALED_ADVANCE;

    partition.note_tiered_advance(advance);

    assert!(!partition.needs_persistence_checkpoint());
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(
        chain_records(&directory).await,
        [ChainRecord::Advanced(advance)]
    );
    assert!(partition.needs_persistence_checkpoint());
}

/// A checkpoint can still run while the partition shuts down, so the advances
/// it would outrun are recorded first. The rest of the chain's work is left
/// for the next start.
#[compio::test]
async fn given_an_advance_not_yet_in_the_chain_when_shutting_down_should_still_record_it() {
    let (_root, config, directory, mut partition) = Box::pin(partition_due_a_checkpoint()).await;
    partition.note_tiered_advance(UNSEALED_ADVANCE);

    partition.begin_shutdown_io();

    assert!(partition.checkpoint_waits_for_advances());
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(
        chain_records(&directory).await,
        [ChainRecord::Advanced(UNSEALED_ADVANCE)]
    );
    assert!(!partition.checkpoint_waits_for_advances());
    assert_eq!(partition.pending_tiering(), None);
}

/// Put a directory where the chain file is, so every append to it fails.
fn break_chain_file(directory: &Path) -> PathBuf {
    let chain = PathBuf::from(chain_path(&directory.to_string_lossy()));
    let kept = chain.with_extension("kept");
    std::fs::rename(&chain, &kept).unwrap();
    std::fs::create_dir(&chain).unwrap();
    kept
}

/// Put back the chain file that [`break_chain_file`] set aside as `kept`.
fn restore_chain_file(directory: &Path, kept: &Path) {
    let chain = chain_path(&directory.to_string_lossy());
    std::fs::remove_dir(&chain).unwrap();
    std::fs::rename(kept, &chain).unwrap();
}

/// A failed append is retried after a delay that grows to a minute, and the
/// WAL must not grow for as long as the chain file stays unwritable.
#[compio::test]
async fn given_an_advance_whose_record_fails_when_a_checkpoint_is_due_should_not_wait_for_the_retry()
 {
    let (_root, config, directory, mut partition) = Box::pin(partition_due_a_checkpoint()).await;
    let kept = break_chain_file(&directory);
    partition.note_tiered_advance(UNSEALED_ADVANCE);
    assert!(!partition.needs_persistence_checkpoint());

    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.pending_advances, [UNSEALED_ADVANCE]);
    assert_eq!(
        partition.pending_tiering(),
        Some(PREFIX),
        "the retry is armed"
    );
    assert!(partition.needs_persistence_checkpoint());

    // The shutdown does not wait for the retry either.
    partition.begin_shutdown_io();
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(partition.pending_tiering(), None);
    assert!(!partition.checkpoint_waits_for_advances());
    std::fs::remove_dir(chain_path(&directory.to_string_lossy())).unwrap();
    std::fs::rename(kept, chain_path(&directory.to_string_lossy())).unwrap();
    assert_eq!(chain_records(&directory).await, []);
}

/// While segments wait to be hashed the lane always has a next job, so the
/// queue is never found idle and emptied as a whole.
#[compio::test]
async fn given_a_recorded_advance_when_the_next_job_is_chosen_should_leave_the_queue() {
    let config = repair_config();
    let records = segment_records(RECEIVER_OPS);
    let (directory, mut partition) = Box::pin(tiered_partition(&records, records.len())).await;
    let first = Box::pin(advance_over(directory.path(), SEALED[0])).await;
    let second = Box::pin(advance_over(directory.path(), SEALED[1])).await;
    partition.note_tiered_advance(first);
    partition.note_tiered_advance(second);

    let crate::PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
        panic!("the first advance is ready to record");
    };
    Box::pin(execute_partition_io_plan(&mut partition, &config, plan)).await;
    assert_eq!(
        chain_records(directory.path()).await,
        [ChainRecord::Advanced(first)]
    );
    assert!(matches!(
        partition.resume_io(&config).await,
        crate::PartitionIoStep::Ready(_)
    ));

    assert_eq!(partition.pending_advances, [second]);
}

/// Sealed segments of [`tiered_partition_with_wal`] once offsets 0 to 4 are
/// committed, as `(first offset, last offset)`.
const WAL_SEALED: [(u64, u64); 2] = [(0, 1), (2, 3)];

/// The op of the advance whose record fails.
const UNRECORDED_ADVANCE_OP: u64 = 6;

type MemoryVerifier = ExecutorSegmentVerifier<InlineTierExecutor<MemoryStore>>;

/// A verifier whose store holds the objects of `segments` of `partition`,
/// uploaded from its directory as the primary uploads them.
async fn verifier_holding<B: MessageBus>(
    partition: &IggyPartition<B>,
    directory: &Path,
    segments: &[(u64, u64)],
) -> MemoryVerifier {
    let verifier =
        ExecutorSegmentVerifier::new(InlineTierExecutor::new(MemoryStore::new()), layout());
    for (start, _) in segments {
        let upload = SegmentUpload {
            disk_io: server_common::disk_io::DiskIo::Buffered,
            prefix: PREFIX,
            record: partition.sealed_segment_record(*start).unwrap(),
            log_path: directory
                .join(format!("{start:020}.log"))
                .to_string_lossy()
                .into_owned(),
            index_path: directory
                .join(format!("{start:020}.index"))
                .to_string_lossy()
                .into_owned(),
        };
        upload_segment(verifier.executor().store(), &layout(), &upload)
            .await
            .unwrap();
    }
    verifier
}

/// What a run of the segment cleaner asks of `partition` against the store of
/// `verifier`, and the I/O it leaves: the next job of its verify pass, or
/// else of its floor repair.
async fn cleaner_run<B: MessageBus>(partition: &mut IggyPartition<B>, verifier: &MemoryVerifier) {
    if let VerifyBegin::Job { id, job, scope } =
        partition.begin_segment_verify(IggyTimestamp::now(), 0)
    {
        let outcome = verifier.verify(job, scope).await;
        let _ = partition.finish_segment_verify(id, &outcome);
    } else if let VerifyBegin::Job { id, job, scope } = partition.begin_floor_repair(0) {
        let outcome = verifier.verify(job, scope).await;
        let _ = partition.finish_floor_repair(id, &outcome);
    }
    Box::pin(settle_eviction_io(partition, &repair_config())).await;
}

/// How a replica whose chain file failed an append ends before it boots
/// again.
#[derive(Debug, Clone, Copy)]
enum Ending {
    /// It crashes once a checkpoint passed the advance.
    Crash,
    /// The chain file heals, and a graceful stop checkpoints the partition.
    Stop,
}

/// A backup that applied the advance over its first segment while its chain
/// file failed every append, then took a WAL checkpoint past the advance, and
/// booted again with the chain file whole, under `root`.
async fn rebooted_after_an_unrecorded_advance(
    root: &Path,
    ending: Ending,
) -> (PathBuf, IggyPartition<RecordingBus>) {
    let (config, mut backup) = Box::pin(tiered_partition_with_wal(root)).await;
    backup.register_builtin_state_machines().unwrap();
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let persistence = Rc::clone(backup.persistence.as_ref().unwrap());
    let parent = Box::pin(replicate_offsets(&mut backup, &config, 0..=4, 0)).await;
    let kept = break_chain_file(&directory);
    let first = backup.sealed_segment_record(WAL_SEALED[0].0).unwrap();
    let advance = AdvanceTieredFloor {
        start: first.start_offset,
        up_to: first.end_offset,
        hash: first.hash,
    };
    let prepare = command_prepare_of(
        UNRECORDED_ADVANCE_OP,
        parent,
        ADVANCE_TIERED_FLOOR.0,
        &advance.encode(),
    );
    let writer = hold_wal_writer(&persistence);
    Box::pin(backup.on_replicate(prepare)).await;
    writer.await;
    Box::pin(commit_on_heartbeat(
        &mut backup,
        &config,
        UNRECORDED_ADVANCE_OP,
    ))
    .await;
    Box::pin(settle_partition_io(&mut backup, &config)).await;
    assert_eq!(backup.tiered_floor(), Some(first.end_offset));
    assert_eq!(backup.pending_advances, [advance], "the record failed");

    if matches!(ending, Ending::Stop) {
        restore_chain_file(&directory, &kept);
        backup.hold_shutdown_for_checkpoint();
        backup.begin_shutdown_io();
        Box::pin(settle_partition_io(&mut backup, &config)).await;
        assert_eq!(backup.pending_tiering(), None, "the stop dropped the retry");
    }
    persistence.request_checkpoint();
    Box::pin(checkpoint_wal(&mut backup, &config)).await;
    assert_eq!(persistence.checkpoint_op(), UNRECORDED_ADVANCE_OP);
    drop(persistence);
    drop(backup);
    if matches!(ending, Ending::Crash) {
        restore_chain_file(&directory, &kept);
    }
    assert!(
        !chain_records(&directory)
            .await
            .iter()
            .any(|record| matches!(record, ChainRecord::Advanced(_))),
        "the chain holds no advance"
    );

    let (mut rebooted, _) = recording_partition_at(1, 3);
    rebooted.register_builtin_state_machines().unwrap();
    rebooted.runtime_options.durability = iggy_common::Durability::Replicated;
    rebooted.runtime_options.consumer_offset_durability = iggy_common::Durability::Replicated;
    rebooted.runtime_options.segment_size = Some(wal_segment_size());
    let mut rebooted = Box::pin(reboot_into(&config, 0, rebooted)).await;
    rebooted.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    Box::pin(rebooted.open_segment_chain(PREFIX)).await.unwrap();
    assert_eq!(rebooted.tiered_floor(), Some(first.end_offset));
    (directory, rebooted)
}

/// Apply the advance over the second segment of `backup`, which its chain
/// records, run the segment cleaner against a store that holds both segments
/// as recorded, and evict with an envelope that keeps nothing. Returns where
/// the segments are.
async fn evict_after_the_next_advance(
    directory: &Path,
    backup: &mut IggyPartition<RecordingBus>,
) -> Vec<SegmentLocation> {
    let verifier = Box::pin(verifier_holding(&*backup, directory, &WAL_SEALED)).await;
    Box::pin(store_for_eviction(
        backup,
        &WAL_SEALED.map(|(start, _)| start),
    ))
    .await;
    let second = backup.sealed_segment_record(WAL_SEALED[1].0).unwrap();
    Box::pin(apply(
        backup,
        UNRECORDED_ADVANCE_OP + 1,
        AdvanceTieredFloor {
            start: second.start_offset,
            up_to: second.end_offset,
            hash: second.hash,
        },
    ))
    .await;
    assert_eq!(backup.tiered_floor(), Some(second.end_offset));

    Box::pin(cleaner_run(backup, &verifier)).await;
    Box::pin(evict(backup, second.end_offset, KEEP_NOTHING)).await;
    locations(backup)
}

#[compio::test]
async fn given_an_advance_a_checkpoint_passed_before_its_record_when_the_replica_crashed_should_still_evict_every_segment_the_floor_covers()
 {
    let root = tempfile::tempdir().unwrap();
    let (directory, mut backup) = Box::pin(rebooted_after_an_unrecorded_advance(
        root.path(),
        Ending::Crash,
    ))
    .await;

    let locations = Box::pin(evict_after_the_next_advance(&directory, &mut backup)).await;

    assert_eq!(locations, [REMOTE, REMOTE, LOCAL]);
}

#[compio::test]
async fn given_an_advance_a_checkpoint_passed_before_its_record_when_the_replica_stopped_should_still_evict_every_segment_the_floor_covers()
 {
    let root = tempfile::tempdir().unwrap();
    let (directory, mut backup) = Box::pin(rebooted_after_an_unrecorded_advance(
        root.path(),
        Ending::Stop,
    ))
    .await;

    let locations = Box::pin(evict_after_the_next_advance(&directory, &mut backup)).await;

    assert_eq!(locations, [REMOTE, REMOTE, LOCAL]);
}

/// A lost chain file with every segment still on disk gets a new chain, as
/// when tiering turns on. The floor comes back from the WAL checkpoint, and
/// the advances below it do not apply again.
#[compio::test]
async fn given_a_new_chain_under_an_existing_floor_when_the_store_holds_the_segments_should_evict_every_segment_the_floor_covers()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let verifier = Box::pin(verifier_holding(&partition, &directory, &SEALED)).await;
    let mut advances = Vec::new();
    for (op, segment) in (100..).zip(SEALED) {
        let advance = Box::pin(advance_over(&directory, segment)).await;
        Box::pin(apply(&mut partition, op, advance)).await;
        advances.push((op, advance));
    }
    drop(partition);
    std::fs::remove_file(chain_path(&directory.to_string_lossy())).unwrap();

    let mut rebooted = Box::pin(reboot(&config)).await;
    for (op, advance) in advances {
        apply_to_floor(&mut rebooted, op, advance);
    }
    rebooted.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(&mut rebooted, &config)).await;
    let floor = SEALED[1].1;
    assert_eq!(rebooted.tiered_floor(), Some(floor));
    assert!(
        SEALED
            .iter()
            .all(|(start, _)| rebooted.sealed_segment_record(*start).is_some()),
        "the new chain records every sealed segment"
    );

    Box::pin(store_for_eviction(
        &mut rebooted,
        &SEALED.map(|(start, _)| start),
    ))
    .await;
    Box::pin(cleaner_run(&mut rebooted, &verifier)).await;
    Box::pin(evict(&mut rebooted, floor, KEEP_NOTHING)).await;

    assert_eq!(locations(&rebooted), [REMOTE, REMOTE, LOCAL]);
}

/// A tiered partition whose floor covers its first segment while its chain
/// holds no advance for it, as a restart after a checkpoint that passed the
/// advance before its record leaves it.
async fn partition_with_an_unrecorded_floor(
    root: &Path,
) -> (PathBuf, IggyPartition<IggyMessageBus>) {
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root)).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let first = Box::pin(advance_over(&directory, SEALED[0])).await;
    apply_to_floor(&mut partition, 100, first);
    partition.set_local_envelope(Some(KEEP_NOTHING));
    Box::pin(store_for_eviction(
        &mut partition,
        &SEALED.map(|(start, _)| start),
    ))
    .await;
    (directory, partition)
}

/// The answers of a store that holds the segment of `record` with
/// `metadata` on its `.log`, and an `.index` of one entry.
fn stored_heads(record: SegmentRecord, metadata: &SegmentMetadata) -> SegmentHeads {
    let meta = |size, crc32c, metadata| ObjectMeta {
        size,
        etag: String::new(),
        last_modified: SystemTime::UNIX_EPOCH,
        filesystem_revision: None,
        metadata,
        crc32c: Some(crc32c),
    };
    SegmentHeads {
        log: ObjectHead::Found(meta(
            record.size,
            record.crc32c,
            UserMetadata::from(metadata),
        )),
        index: Some(ObjectHead::Found(meta(
            crate::iggy_index::IGGY_INDEX_SIZE as u64,
            0,
            UserMetadata::new(),
        ))),
        record,
    }
}

/// The number of the job the floor repair of `partition` starts, and the
/// segments it asks the store for.
fn floor_repair_job<B: MessageBus>(partition: &mut IggyPartition<B>) -> (u64, Vec<SegmentRecord>) {
    let VerifyBegin::Job { id, job, .. } = partition.begin_floor_repair(0) else {
        panic!("no floor repair job");
    };
    (id, job.segments)
}

#[compio::test]
async fn given_a_store_that_holds_other_bytes_when_the_floor_repair_runs_should_keep_the_segment_until_the_floor_moves()
 {
    let root = tempfile::tempdir().unwrap();
    let (directory, mut partition) =
        Box::pin(partition_with_an_unrecorded_floor(root.path())).await;
    let (id, asked) = floor_repair_job(&mut partition);
    assert_eq!(
        asked,
        [partition.sealed_segment_record(SEALED[0].0).unwrap()]
    );
    let other_bytes = SegmentMetadata {
        hash: [9; 32],
        ..SegmentMetadata::from(&asked[0])
    };
    let report = SegmentVerifyReport {
        answered: vec![stored_heads(asked[0], &other_bytes)],
        unanswered: None,
    };

    assert_eq!(partition.finish_floor_repair(id, &Ok(report)), Some(0));
    Box::pin(evict(&mut partition, SEALED[0].1, KEEP_NOTHING)).await;
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);
    assert!(
        matches!(partition.begin_floor_repair(0), VerifyBegin::Idle),
        "the store is asked again on the very next pass"
    );

    let second = Box::pin(advance_over(&directory, SEALED[1])).await;
    Box::pin(apply(&mut partition, 101, second)).await;
    assert_eq!(floor_repair_job(&mut partition).1, asked);
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);
}

/// The store lacked the segment when the floor repair asked, and holds it
/// once an operator puts it back. The floor of an idle partition does not
/// move, so the repair has to ask again on its own. Each refusal at the
/// same floor doubles the wait up to an hour, and a refusal at a new floor
/// starts over.
#[compio::test]
async fn given_a_store_that_lacked_a_segment_when_it_holds_it_again_should_ask_again_while_the_floor_stays()
 {
    let root = tempfile::tempdir().unwrap();
    let (directory, mut partition) =
        Box::pin(partition_with_an_unrecorded_floor(root.path())).await;
    let (mut id, asked) = floor_repair_job(&mut partition);
    let mut waits = Vec::new();
    for _ in 0..7 {
        assert_eq!(
            partition.finish_floor_repair(id, &Ok(lacking(&asked))),
            Some(0)
        );
        let (passes, (next, asked_again)) = passes_until_retry(&mut partition);
        assert_eq!(asked_again, asked);
        waits.push(passes);
        id = next;
    }
    assert_eq!(waits, [2, 4, 8, 16, 32, 64, 64]);

    assert_eq!(
        partition.finish_floor_repair(id, &Ok(lacking(&asked))),
        Some(0)
    );
    let second = Box::pin(advance_over(&directory, SEALED[1])).await;
    Box::pin(apply(&mut partition, 101, second)).await;
    let (id, asked_at_new_floor) = floor_repair_job(&mut partition);
    assert_eq!(asked_at_new_floor, asked, "a new floor asks at once");
    assert_eq!(
        partition.finish_floor_repair(id, &Ok(lacking(&asked))),
        Some(0)
    );
    let (passes, (id, asked_again)) = passes_until_retry(&mut partition);
    assert_eq!((passes, &asked_again), (2, &asked));

    let stored = SegmentVerifyReport {
        answered: vec![stored_heads(asked[0], &SegmentMetadata::from(&asked[0]))],
        unanswered: None,
    };
    assert_eq!(partition.finish_floor_repair(id, &Ok(stored)), Some(1));
    Box::pin(settle_eviction_io(&mut partition, &repair_config())).await;
    assert_eq!(locations(&partition), [REMOTE, REMOTE, LOCAL]);
}

/// More segments wait at the floor than one job asks for, and the store
/// lacks them all. The retries of the first ones, which the store refuses
/// again, do not hold back the last one, which an operator puts back.
#[compio::test]
async fn given_more_refused_segments_than_a_job_asks_for_when_the_store_holds_the_last_again_should_ask_for_it()
 {
    let sealed = SEGMENT_VERIFY_BATCH_MAX + 1;
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk_with(
        root.path(),
        sealed as u64 * BATCHES_PER_SEGMENT + 1,
    ))
    .await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let last = partition.log.segments()[sealed - 1].clone();
    assert!(last.sealed);
    let advance = Box::pin(advance_over(
        &directory,
        (last.start_offset, last.end_offset),
    ))
    .await;
    apply_to_floor(
        &mut partition,
        100,
        AdvanceTieredFloor {
            start: 0,
            ..advance
        },
    );

    // The store refuses every segment for a while, then holds the last one.
    let refusing = 4 * RETRY_PASSES_MAX;
    let mut confirmed = 0;
    for pass in 0..=refusing + RETRY_PASSES_MAX {
        let due = partition.floor_repair_due(0);
        let VerifyBegin::Job { id, job, .. } = partition.begin_floor_repair(0) else {
            assert!(!due, "pass {pass} was due and started no job");
            continue;
        };
        assert!(
            due,
            "pass {pass} started a job the partition was not due for"
        );
        let answered = job
            .segments
            .iter()
            .map(|record| {
                if pass >= refusing && record.start_offset == last.start_offset {
                    stored_heads(*record, &SegmentMetadata::from(record))
                } else {
                    missing_heads(*record)
                }
            })
            .collect();
        let report = SegmentVerifyReport {
            answered,
            unanswered: None,
        };
        confirmed += partition.finish_floor_repair(id, &Ok(report)).unwrap();
        Box::pin(settle_partition_io(&mut partition, &config)).await;
    }

    assert_eq!(confirmed, 1, "the last segment was not asked for again");
}

/// More segments wait at the floor than one job asks for, and the store
/// lacks every one but the first beyond what a job asks for. The floor moves
/// on each pass, which asks for the refused segments again at once, so a job
/// that started from the front each time would never reach that segment.
#[compio::test]
async fn given_more_missing_segments_than_a_job_asks_for_when_the_floor_moves_on_each_pass_should_reach_the_rest()
 {
    let sealed = SEGMENT_VERIFY_BATCH_MAX + 4;
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk_with(
        root.path(),
        sealed as u64 * BATCHES_PER_SEGMENT + 1,
    ))
    .await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let held = partition.log.segments()[SEGMENT_VERIFY_BATCH_MAX].clone();
    let advance = Box::pin(advance_over(
        &directory,
        (held.start_offset, held.end_offset),
    ))
    .await;
    apply_to_floor(
        &mut partition,
        100,
        AdvanceTieredFloor {
            start: 0,
            ..advance
        },
    );

    let mut confirmed = 0;
    for op in 101..104 {
        let VerifyBegin::Job { id, job, .. } = partition.begin_floor_repair(0) else {
            panic!("no floor repair job at op {op}");
        };
        let answered = job
            .segments
            .iter()
            .map(|record| {
                if record.start_offset == held.start_offset {
                    stored_heads(*record, &SegmentMetadata::from(record))
                } else {
                    missing_heads(*record)
                }
            })
            .collect();
        let report = SegmentVerifyReport {
            answered,
            unanswered: None,
        };
        confirmed += partition.finish_floor_repair(id, &Ok(report)).unwrap();
        Box::pin(settle_partition_io(&mut partition, &config)).await;
        let next = partition.tiered_floor().unwrap() + 1;
        apply_to_floor(
            &mut partition,
            op,
            AdvanceTieredFloor {
                start: next,
                up_to: next,
                hash: [0; 32],
            },
        );
    }

    assert_eq!(
        confirmed, 1,
        "the segment past the first job was not asked for"
    );
}

/// The answers of a store that lacks every segment of `records`.
fn lacking(records: &[SegmentRecord]) -> SegmentVerifyReport {
    SegmentVerifyReport {
        answered: records.iter().copied().map(missing_heads).collect(),
        unanswered: None,
    }
}

/// The answers of a store that lacks the segment of `record`.
const fn missing_heads(record: SegmentRecord) -> SegmentHeads {
    SegmentHeads {
        log: ObjectHead::NotFound,
        index: None,
        record,
    }
}

/// The passes of the segment cleaner until the floor repair of `partition`
/// asks the store again, and the job it starts then. The shard gives a job
/// a slot only when it finds the partition due before the pass, so every
/// pass that starts one must find it due.
fn passes_until_retry<B: MessageBus>(
    partition: &mut IggyPartition<B>,
) -> (u32, (u64, Vec<SegmentRecord>)) {
    for passes in 1..=RETRY_PASSES_MAX + 1 {
        let due = partition.floor_repair_due(0);
        if let VerifyBegin::Job { id, job, .. } = partition.begin_floor_repair(0) {
            assert!(
                due,
                "pass {passes} started a job the partition was not due for"
            );
            return (passes, (id, job.segments));
        }
        assert!(!due, "pass {passes} was due and started no job");
    }
    panic!(
        "the store was not asked again within {} cleaner passes",
        RETRY_PASSES_MAX + 1
    );
}

/// Cleaner passes within which a refused segment is asked for again: an
/// hour at the default interval of one minute.
const RETRY_PASSES_MAX: u32 = 64;

#[compio::test]
async fn given_a_store_that_does_not_answer_when_the_floor_repair_runs_should_ask_again_at_the_next_run()
 {
    let root = tempfile::tempdir().unwrap();
    let (_directory, mut partition) =
        Box::pin(partition_with_an_unrecorded_floor(root.path())).await;
    let (id, asked) = floor_repair_job(&mut partition);
    let report = SegmentVerifyReport {
        answered: Vec::new(),
        unanswered: Some(Unanswered {
            start_offset: asked[0].start_offset,
            error: ObjectStoreError::Unavailable("503".to_owned()),
        }),
    };

    assert_eq!(partition.finish_floor_repair(id, &Ok(report)), Some(0));
    Box::pin(evict(&mut partition, SEALED[0].1, KEEP_NOTHING)).await;
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);

    let (id, asked_again) = floor_repair_job(&mut partition);
    assert_eq!(asked_again, asked);
    let report = SegmentVerifyReport {
        answered: vec![stored_heads(asked[0], &SegmentMetadata::from(&asked[0]))],
        unanswered: None,
    };
    assert_eq!(partition.finish_floor_repair(id, &Ok(report)), Some(1));
    Box::pin(settle_eviction_io(&mut partition, &repair_config())).await;
    assert_eq!(locations(&partition), [REMOTE, LOCAL, LOCAL]);
}

/// A job stops at the first HEAD the store does not answer. A segment the
/// store never answers for does not hold back the ones after it in its job:
/// the next job starts after it and asks for it last.
#[compio::test]
async fn given_a_segment_the_store_never_answers_for_when_the_floor_repair_runs_again_should_ask_for_the_later_ones_first()
 {
    let sealed = 3;
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk_with(
        root.path(),
        sealed as u64 * BATCHES_PER_SEGMENT + 1,
    ))
    .await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let last = partition.log.segments()[sealed - 1].clone();
    assert!(last.sealed);
    let advance = Box::pin(advance_over(
        &directory,
        (last.start_offset, last.end_offset),
    ))
    .await;
    apply_to_floor(
        &mut partition,
        100,
        AdvanceTieredFloor {
            start: 0,
            ..advance
        },
    );
    let starts = |records: &[SegmentRecord]| -> Vec<u64> {
        records.iter().map(|record| record.start_offset).collect()
    };
    let (id, asked) = floor_repair_job(&mut partition);
    assert_eq!(asked.len(), sealed);
    let silent = asked[0].start_offset;
    let unanswered = || Unanswered {
        start_offset: silent,
        error: ObjectStoreError::Unavailable("503".to_owned()),
    };
    let report = SegmentVerifyReport {
        answered: Vec::new(),
        unanswered: Some(unanswered()),
    };
    assert_eq!(partition.finish_floor_repair(id, &Ok(report)), Some(0));

    let (id, asked_again) = floor_repair_job(&mut partition);

    let first = starts(&asked);
    assert_eq!(starts(&asked_again), [first[1], first[2], first[0]]);
    let report = SegmentVerifyReport {
        answered: asked_again[..2]
            .iter()
            .map(|record| stored_heads(*record, &SegmentMetadata::from(record)))
            .collect(),
        unanswered: Some(unanswered()),
    };
    assert_eq!(partition.finish_floor_repair(id, &Ok(report)), Some(2));
}

/// A change of one field of a segment's metadata.
type MetadataShift = fn(&mut SegmentMetadata);

/// A rebuilt chain takes the other fields from the object, and gap recovery
/// reads where a segment starts after a gap, so only the largest timestamp
/// may differ.
#[compio::test]
async fn given_a_stored_object_whose_metadata_differs_beyond_its_largest_timestamp_when_the_floor_repair_runs_should_keep_the_segment()
 {
    let shifts: [(&str, MetadataShift); 3] = [
        ("start_timestamp", |metadata| metadata.start_timestamp += 1),
        ("end_timestamp", |metadata| metadata.end_timestamp += 1),
        ("starts_after_gap", |metadata| {
            metadata.starts_after_gap = !metadata.starts_after_gap;
        }),
    ];
    for (field, shift) in shifts {
        let root = tempfile::tempdir().unwrap();
        let (_directory, mut partition) =
            Box::pin(partition_with_an_unrecorded_floor(root.path())).await;
        let (id, asked) = floor_repair_job(&mut partition);
        let mut other = SegmentMetadata::from(&asked[0]);
        shift(&mut other);
        let report = SegmentVerifyReport {
            answered: vec![stored_heads(asked[0], &other)],
            unanswered: None,
        };

        assert_eq!(
            partition.finish_floor_repair(id, &Ok(report)),
            Some(0),
            "{field}"
        );
        Box::pin(evict(&mut partition, SEALED[0].1, KEEP_NOTHING)).await;
        assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL], "{field}");
    }
}

/// Boot recovery can record another `max_timestamp` for the same bytes than
/// the replica that uploaded them. A smaller one in the store takes nothing
/// from the record, which keeps its own.
#[compio::test]
async fn given_a_stored_object_with_a_smaller_largest_timestamp_when_the_floor_repair_runs_should_confirm_the_segment()
 {
    let root = tempfile::tempdir().unwrap();
    let (directory, mut partition) =
        Box::pin(partition_with_an_unrecorded_floor(root.path())).await;
    let (id, asked) = floor_repair_job(&mut partition);
    let other_timestamps = SegmentMetadata {
        max_timestamp: asked[0].max_timestamp - 1,
        ..SegmentMetadata::from(&asked[0])
    };
    let report = SegmentVerifyReport {
        answered: vec![stored_heads(asked[0], &other_timestamps)],
        unanswered: None,
    };

    assert_eq!(partition.finish_floor_repair(id, &Ok(report)), Some(1));
    Box::pin(settle_eviction_io(&mut partition, &repair_config())).await;

    assert_eq!(locations(&partition), [REMOTE, LOCAL, LOCAL]);
    let records = chain_records(&directory).await;
    assert!(records.contains(&ChainRecord::Advanced(AdvanceTieredFloor {
        start: asked[0].start_offset,
        up_to: asked[0].end_offset,
        hash: asked[0].hash,
    })));
    assert!(records.contains(&ChainRecord::Remote(asked[0])));
}

/// A larger `max_timestamp` in the store is the one the newest message has.
/// A segment that left the disk keeps only its chain record, so the record
/// and the local segment take the larger one before the segment may leave,
/// or after a restart retention could expire it early and a poll from a
/// timestamp could skip its newest messages.
#[compio::test]
async fn given_a_stored_object_with_a_larger_largest_timestamp_when_the_floor_repair_runs_should_record_it_before_the_segment_leaves_the_disk()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let first = Box::pin(advance_over(&directory, SEALED[0])).await;
    apply_to_floor(&mut partition, 100, first);
    partition.set_local_envelope(Some(KEEP_NOTHING));
    Box::pin(store_for_eviction(&mut partition, &[SEALED[0].0])).await;
    let (id, asked) = floor_repair_job(&mut partition);
    let stored = SegmentMetadata {
        max_timestamp: asked[0].max_timestamp + 1,
        ..SegmentMetadata::from(&asked[0])
    };
    let report = |record| SegmentVerifyReport {
        answered: vec![stored_heads(record, &stored)],
        unanswered: None,
    };

    assert_eq!(
        partition.finish_floor_repair(id, &Ok(report(asked[0]))),
        Some(0)
    );
    Box::pin(settle_eviction_io(&mut partition, &config)).await;
    assert_eq!(locations(&partition), [LOCAL, LOCAL, LOCAL]);
    let raised = SegmentRecord {
        max_timestamp: stored.max_timestamp,
        ..asked[0]
    };
    assert_eq!(partition.sealed_segment_record(SEALED[0].0), Some(raised));
    assert_eq!(
        partition.log.segments()[0].max_timestamp,
        stored.max_timestamp
    );

    let (id, asked_again) = floor_repair_job(&mut partition);
    assert_eq!(asked_again, [raised]);
    assert_eq!(
        partition.finish_floor_repair(id, &Ok(report(raised))),
        Some(1)
    );
    Box::pin(settle_eviction_io(&mut partition, &config)).await;
    assert_eq!(locations(&partition), [REMOTE, LOCAL, LOCAL]);
    drop(partition);

    let rebooted = Box::pin(reboot(&config)).await;
    let front = &rebooted.log.segments()[0];
    assert_eq!(
        (front.location, front.max_timestamp),
        (REMOTE, stored.max_timestamp)
    );
}
