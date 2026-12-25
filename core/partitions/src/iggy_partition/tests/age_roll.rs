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

use super::*;
use iggy_common::IggyExpiry;

/// Microseconds a batch's stamp may run past its segment's first one.
const MAX_AGE: u64 = 100;
/// Large enough that no test here rolls by size.
const SEGMENT_BYTES: u64 = 1024 * 1024;

type Layout = Vec<(u64, u64, bool)>;

fn layout(partition: &IggyPartition<RecordingBus>) -> Layout {
    partition
        .log
        .segments()
        .iter()
        .map(|segment| (segment.start_offset, segment.end_offset, segment.sealed))
        .collect()
}

/// A backup of a three-replica group whose WAL owns segment bodies, rolling
/// them by `segment_max_age` as well as by size.
async fn aged_backup(
    directory: &std::path::Path,
    segment_max_age: IggyExpiry,
) -> (IggyPartition<RecordingBus>, PartitionsConfig) {
    let mut config = repair_config();
    config.path_layout.streams_root = directory.to_string_lossy().into_owned();
    let partition_directory = std::path::PathBuf::from(config.get_partition_path(1, 1, 0));
    std::fs::create_dir_all(&partition_directory).unwrap();
    let (mut partition, _) = recording_partition_at(1, 3);
    partition.set_partition_dir(partition_directory.to_string_lossy().into_owned());
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.runtime_options.consumer_offset_durability = iggy_common::Durability::Replicated;
    partition.runtime_options.segment_size = Some(IggyByteSize::from(SEGMENT_BYTES));
    partition.runtime_options.segment_max_age = Some(segment_max_age);
    partition.log.active_segment_mut().max_size = IggyByteSize::from(SEGMENT_BYTES);
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    (partition, config)
}

/// Replicate and commit one single-message batch per stamp, from offset
/// `first_op - 1`, returning the last prepare's checksum.
async fn replicate_stamped(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
    first_op: u64,
    mut parent: u128,
    stamps: &[u64],
) -> u128 {
    for (op, stamp) in (first_op..).zip(stamps) {
        let prepare = stamped_segment_prepare(op, parent, op - 1, b"payload", *stamp);
        parent = prepare.header().checksum;
        partition.on_replicate(prepare).await;
        partition
            .persistence
            .as_ref()
            .unwrap()
            .drain_with_timeout(compio::runtime::time::sleep)
            .await
            .unwrap();
        settle_partition_io(partition, config).await;
        commit_on_heartbeat(partition, config, op).await;
        settle_partition_io(partition, config).await;
    }
    partition.flush_committed_messages(config).await.unwrap();
    settle_partition_io(partition, config).await;
    parent
}

/// Where the WAL placed the bodies of ops `1..=last_op`.
fn wal_segment_starts(partition: &IggyPartition<RecordingBus>, last_op: u64) -> Vec<u64> {
    let persistence = partition.persistence.as_ref().unwrap();
    let mut starts: Vec<u64> = (1..=last_op)
        .map(|op| persistence.segment_reference(op).unwrap().start_offset)
        .collect();
    starts.dedup();
    starts
}

fn roll_segment_prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
    let size = std::mem::size_of::<PrepareHeader>();
    Message::<PrepareHeader>::new(size).transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::RollSegment;
        header.cluster = TEST_CLUSTER;
        header.group = IggyNamespace::new(1, 1, 0).inner();
        header.op = op;
        header.parent = parent;
        header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
        header.request = op;
        header.session = 1;
        header.retry_capacity = u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
        header.size = u32::try_from(size).unwrap();
        header.checksum = header.identity_checksum();
    })
}

#[compio::test]
async fn given_stamps_past_the_age_bound_when_materializing_should_roll_where_the_wal_rolled() {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::from(MAX_AGE)).await;

    replicate_stamped(
        &mut partition,
        &config,
        1,
        0,
        &[1_000, 1_050, 1_099, 1_100, 1_150, 1_200],
    )
    .await;

    assert!(partition.fatal().is_none());
    assert_eq!(
        layout(&partition),
        vec![(0, 2, true), (3, 4, true), (5, 5, false)]
    );
    assert_eq!(wal_segment_starts(&partition, 6), [0, 3, 5]);
    let directory = std::path::PathBuf::from(partition.partition_dir().unwrap());
    for segment in partition.log.segments() {
        let public = directory.join(format!("{:020}.log", segment.start_offset));
        assert_eq!(
            std::fs::metadata(public).unwrap().len(),
            segment.size.as_bytes_u64()
        );
    }
}

#[compio::test]
async fn given_a_first_stamp_ahead_of_later_ones_when_materializing_should_wait_for_the_clock() {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::from(MAX_AGE)).await;

    replicate_stamped(
        &mut partition,
        &config,
        1,
        0,
        &[1_000_000, 500, 900_000, 1_000_099, 1_000_100],
    )
    .await;

    assert!(partition.fatal().is_none());
    assert_eq!(layout(&partition), vec![(0, 3, true), (4, 4, false)]);
    assert_eq!(wal_segment_starts(&partition, 5), [0, 4]);
}

#[compio::test]
async fn given_no_age_bound_when_stamps_spread_out_should_roll_by_size_alone() {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::NeverExpire).await;

    replicate_stamped(
        &mut partition,
        &config,
        1,
        0,
        &[1_000, 1_000_000, 2_000_000],
    )
    .await;

    assert!(partition.fatal().is_none());
    assert_eq!(layout(&partition), vec![(0, 2, false)]);
}

/// Expiry removes only sealed segments, so on a partition that never fills
/// one the age roll is what lets `message_expiry` reach its messages.
#[compio::test]
async fn given_a_slow_partition_when_its_messages_expire_should_remove_only_what_the_age_roll_sealed()
 {
    const STAMPS: [u64; 6] = [1_000, 1_050, 1_099, 1_100, 1_150, 1_200];
    for (segment_max_age, retained) in [
        (IggyExpiry::from(MAX_AGE), vec![(5, 5, false)]),
        (IggyExpiry::NeverExpire, vec![(0, 5, false)]),
    ] {
        let root = tempfile::tempdir().unwrap();
        let (mut partition, config) = aged_backup(root.path(), segment_max_age).await;
        replicate_stamped(&mut partition, &config, 1, 0, &STAMPS).await;
        let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
        persistence.request_checkpoint();
        partition.checkpoint_persistence(&config).await;
        settle_partition_io(&mut partition, &config).await;
        persistence
            .drain_with_timeout(compio::runtime::time::sleep)
            .await
            .unwrap();
        settle_partition_io(&mut partition, &config).await;

        partition
            .clean_expired_segments(IggyTimestamp::from(10_000), IggyExpiry::from(1_000), None)
            .await;
        settle_partition_io(&mut partition, &config).await;

        assert!(partition.fatal().is_none());
        assert_eq!(layout(&partition), retained, "{segment_max_age:?}");
    }
}

/// Committed together, the batches reach materialization as one prefix, so the
/// chunk itself has to stop at the batch that ages its segment out.
#[compio::test]
async fn given_one_commit_across_age_rolls_when_materializing_should_split_its_chunks_at_them() {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::from(MAX_AGE)).await;
    let mut parent = 0;
    for (op, stamp) in (1..).zip([1_000, 1_050, 1_099, 1_100, 1_150, 1_200]) {
        let prepare = stamped_segment_prepare(op, parent, op - 1, b"payload", stamp);
        parent = prepare.header().checksum;
        partition.on_replicate(prepare).await;
    }
    partition
        .persistence
        .as_ref()
        .unwrap()
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    commit_on_heartbeat(&mut partition, &config, 6).await;
    settle_partition_io(&mut partition, &config).await;
    partition.flush_committed_messages(&config).await.unwrap();
    settle_partition_io(&mut partition, &config).await;

    assert!(partition.fatal().is_none());
    assert_eq!(
        layout(&partition),
        vec![(0, 2, true), (3, 4, true), (5, 5, false)]
    );
    assert_eq!(wal_segment_starts(&partition, 6), [0, 3, 5]);
}

/// A flush may stop before a replicated roll whose commit has not arrived.
/// The uncommitted marker must not rotate the active segment or fence the
/// partition while the committed batch is materialized.
#[compio::test]
async fn given_an_uncommitted_roll_after_a_batch_when_flushing_should_keep_the_layout() {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::NeverExpire).await;
    let first = stamped_segment_prepare(1, 0, 0, b"payload", 1_000);
    let roll = roll_segment_prepare(2, first.header().checksum);
    partition.on_replicate(first).await;
    partition.on_replicate(roll).await;
    partition
        .persistence
        .as_ref()
        .unwrap()
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    commit_on_heartbeat(&mut partition, &config, 1).await;
    settle_partition_io(&mut partition, &config).await;

    let before = layout(&partition);
    partition.flush_committed_messages(&config).await.unwrap();
    settle_partition_io(&mut partition, &config).await;

    assert!(partition.fatal().is_none());
    assert_eq!(layout(&partition), before);
}

#[compio::test]
async fn given_an_explicit_roll_when_materializing_should_split_chunks_at_it() {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::NeverExpire).await;
    let first = stamped_segment_prepare(1, 0, 0, b"before", 1_000);
    let roll = roll_segment_prepare(2, first.header().checksum);
    let second = stamped_segment_prepare(3, roll.header().checksum, 1, b"after", 1_001);
    for prepare in [first, roll, second] {
        partition.on_replicate(prepare).await;
    }
    partition
        .persistence
        .as_ref()
        .unwrap()
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    commit_on_heartbeat(&mut partition, &config, 3).await;
    settle_partition_io(&mut partition, &config).await;
    partition.flush_committed_messages(&config).await.unwrap();
    settle_partition_io(&mut partition, &config).await;

    assert!(partition.fatal().is_none());
    assert_eq!(layout(&partition), vec![(0, 0, true), (1, 1, false)]);
    let persistence = partition.persistence.as_ref().unwrap();
    assert_eq!(persistence.segment_reference(1).unwrap().start_offset, 0);
    assert_eq!(persistence.segment_reference(3).unwrap().start_offset, 1);
}

#[compio::test]
async fn given_a_heartbeat_committed_underfilled_roll_when_reopening_should_keep_the_seal() {
    Box::pin(assert_heartbeat_roll_reopens(false)).await;
}

#[compio::test]
async fn given_a_buffered_successor_of_a_short_checkpoint_when_power_is_lost_should_keep_the_seal()
{
    Box::pin(assert_buffered_age_roll_survives_power_loss(false)).await;
}

#[compio::test]
async fn given_an_inexact_pin_when_its_call_succeeds_should_still_protect_the_successor() {
    Box::pin(assert_buffered_age_roll_survives_power_loss(true)).await;
}

async fn assert_buffered_age_roll_survives_power_loss(try_inexact_pin: bool) {
    use journal::PartitionPrepareJournal;
    use journal::partition_journal::FRONTIER_FILE_NAME;

    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::from(MAX_AGE)).await;
    let namespace = partition.namespace();
    let directory = config.get_partition_path(1, 1, 0);
    let wal_directory = std::path::Path::new(&directory).join("prepares-0");
    partition.runtime_options.tiered_storage = true;
    partition
        .open_segment_chain(crate::object_prefix(namespace, 0))
        .await
        .unwrap();
    set_offset_dirs_under(&mut partition, std::path::Path::new(&directory));
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let first = replicate_stamped(&mut partition, &config, 1, 0, &[1_000]).await;
    persistence.request_checkpoint();
    assert!(partition.checkpoint_persistence(&config).await.is_some());
    settle_partition_io(&mut partition, &config).await;
    persistence.drain().await.unwrap();
    assert_eq!(persistence.checkpoint_op(), 1);

    let second = stamped_segment_prepare(2, first, 1, b"second", 1_050);
    let parent = second.header().checksum;
    partition.on_replicate(second).await;
    persistence.drain().await.unwrap();
    commit_on_heartbeat(&mut partition, &config, 2).await;
    settle_partition_io(&mut partition, &config).await;
    // A threshold flush entirely inside A must not wait for a WAL sync.
    assert_eq!(layout(&partition), [(0, 1, false)]);
    assert_eq!(persistence.durable_op(), 1);

    persistence.sync();
    partition.start_persistence();
    persistence.drain().await.unwrap();
    let frontier = std::fs::read(wal_directory.join(FRONTIER_FILE_NAME)).unwrap();
    assert_eq!(
        PartitionPrepareJournal::published_segment_tail(&frontier)
            .unwrap()
            .start_offset,
        0
    );
    assert_eq!(persistence.durable_op(), 2);
    assert_eq!(persistence.segment_checkpoint().unwrap().next_offset, 1);
    assert!(!persistence.checkpoint_pending());

    let third = stamped_segment_prepare(3, parent, 2, b"third", 1_100);
    let third_checksum = third.header().checksum;
    assert_eq!(third.header().commit, 0);
    partition.on_replicate(third).await;
    persistence.drain().await.unwrap();
    assert_eq!(persistence.segment_reference(3).unwrap().start_offset, 2);
    assert_eq!(persistence.written_op(), 3);
    assert_eq!(persistence.durable_op(), 2);
    if try_inexact_pin {
        prove_inexact_age_pin(&mut partition, &persistence, &config).await;
    } else {
        commit_on_heartbeat(&mut partition, &config, 3).await;
    }
    settle_partition_io(&mut partition, &config).await;
    assert!(partition.fatal().is_none());
    assert_eq!(layout(&partition), [(0, 1, true), (2, 2, false)]);
    assert!(partition.sealed_segment_record(0).is_some());
    assert_eq!(persistence.checkpoint_op(), 1);
    let runtime = partition.runtime_options;
    drop(persistence);
    drop(partition);
    assert_durable_age_seal(namespace, &config, runtime, &frontier, third_checksum).await;
}

async fn prove_inexact_age_pin(
    partition: &mut IggyPartition<RecordingBus>,
    persistence: &crate::PartitionPersistence,
    config: &PartitionsConfig,
) {
    let heartbeat = CommitEntry::new(
        partition.namespace().inner(),
        0,
        0,
        3,
        0,
        HeartbeatState::Busy,
        0,
        0,
    );
    assert!(matches!(
        partition.consensus().handle_commit(&heartbeat),
        consensus::CommitOutcome::Advanced
    ));
    let active = partition.log.active_segment();
    let proof = persistence.prepare_seal(
        crate::persistence::SealProtection::Replicated {
            segment: journal::partition_journal::SegmentPosition {
                start_offset: active.start_offset,
                length: active.size.as_bytes_u64(),
                next_offset: 2,
                ..Default::default()
            },
            try_pin: true,
        },
        2,
        3,
        active.max_size.as_bytes_u64(),
        None,
    );
    partition.start_persistence();
    proof.await.unwrap();
    // The pin ran against a shorter checkpoint: it did not move it.
    assert_eq!(persistence.segment_checkpoint().unwrap().next_offset, 1);
    assert_eq!(persistence.durable_op(), 3);
    partition.commit_journal(config).await;
}

async fn assert_durable_age_seal(
    namespace: IggyNamespace,
    config: &PartitionsConfig,
    runtime: iggy_common::TopicRuntimeOptions,
    frontier_before_roll: &[u8],
    third_checksum: u128,
) {
    use journal::PartitionPrepareJournal;
    use journal::partition_journal::{FRONTIER_FILE_NAME, PARTITION_WAL_BYTES_MAX};

    let directory = config.get_partition_path(1, 1, 0);
    let wal_directory = std::path::Path::new(&directory).join("prepares-0");
    let head = PartitionPrepareJournal::published_head(&wal_directory)
        .await
        .unwrap()
        .unwrap();
    if head == 2 {
        drop_unpublished_age_successor(&directory, &wal_directory, frontier_before_roll);
    } else {
        let path = wal_directory.join(FRONTIER_FILE_NAME);
        let mut frontier = std::fs::read(&path).unwrap();
        let slot_size = frontier.len() / 2;
        // The commit is not reconstructible from the prepare headers. Either
        // slot must carry the proof, even if this is the first seal mutation.
        let (first, second) = frontier.split_at_mut(slot_size);
        let first_is_missing = PartitionPrepareJournal::published_segment_tail(first)
            .is_none_or(|tail| tail.start_offset != 2);
        if first_is_missing {
            second.fill(0);
        } else {
            first.fill(0);
        }
        std::fs::write(path, frontier).unwrap();
    }
    let evidence = crate::WalRecoveryEvidence::read(&directory, namespace, 0, 0, config.disk_io)
        .await
        .unwrap();
    let (mut wal, prepares) = crate::PartitionPersistence::open_with_recovery_chain(
        &wal_directory,
        namespace.inner(),
        0,
        crate::WalStorage::new(config.disk_io),
        PARTITION_WAL_BYTES_MAX,
        false,
        Some(&evidence),
    )
    .await
    .unwrap();
    let recovered = Box::pin(crate::load_wal_segments(
        config,
        namespace,
        runtime,
        &PartitionStats::default(),
        Rc::get_mut(&mut wal).unwrap(),
        evidence,
        Some(&prepares),
    ))
    .await
    .unwrap_or_else(|error| panic!("cannot reopen durable seal with WAL head {head}: {error:?}"));
    // Boot may reconstruct the checkpoint prefix before replay. The
    // successor must still be in the WAL and committed, not just readable.
    let commit = wal.prepare_commit(&prepares);
    let recovered_head = wal.head();
    let initially_sealed = recovered.segments[0].segment.sealed;
    let successor = wal
        .segment_reference(3)
        .map(|reference| reference.start_offset);
    drop(recovered);
    drop(wal);
    let mut journal = PartitionPrepareJournal::open(&wal_directory, namespace.inner(), 0)
        .await
        .unwrap();
    let rewind_refused = journal.truncate_from(3).await.is_err();
    let tail_start = journal.segment_tail().unwrap().start_offset;
    assert_eq!(
        (
            recovered_head,
            commit,
            successor,
            rewind_refused,
            tail_start
        ),
        (3, 3, Some(2), true, 2),
        "published head {head}, segment A sealed at boot: {initially_sealed}"
    );
    // Once the witness is durable, a later uncommitted suffix is still
    // replaceable, and that rewrite must leave the witness in force.
    let fourth = stamped_segment_prepare(4, third_checksum, 3, b"fourth", 1_101);
    journal.append_buffered(fourth.into_frozen()).await.unwrap();
    journal.sync().await.unwrap();
    journal.truncate_from(4).await.unwrap();
    drop(journal);
    let mut journal = PartitionPrepareJournal::open(&wal_directory, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.head(), 3);
    assert_eq!(journal.segment_tail().unwrap().start_offset, 2);
    assert!(journal.truncate_from(3).await.is_err());
}

fn drop_unpublished_age_successor(
    directory: &str,
    wal_directory: &std::path::Path,
    frontier: &[u8],
) {
    use journal::PartitionPrepareJournal;
    use journal::partition_journal::FRONTIER_FILE_NAME;

    // Drop only the unpublished prepare and its segment evidence. Preserve
    // A, its checkpoint and the chain seal exactly as the writer left them.
    let (wal_file, wal_length) =
        PartitionPrepareJournal::published_data_file(wal_directory, frontier).unwrap();
    std::fs::write(wal_directory.join(FRONTIER_FILE_NAME), frontier).unwrap();
    std::fs::OpenOptions::new()
        .write(true)
        .open(wal_file)
        .unwrap()
        .set_len(wal_length)
        .unwrap();
    std::fs::remove_file(std::path::Path::new(directory).join("00000000000000000002.log")).unwrap();
    for entry in std::fs::read_dir(wal_directory).unwrap() {
        let entry = entry.unwrap();
        let name = entry.file_name();
        let name = name.to_str().unwrap();
        if name.starts_with("segment-") && name.ends_with("-2.log") {
            std::fs::remove_file(entry.path()).unwrap();
        }
    }
}

#[compio::test]
async fn given_a_checkpoint_queued_before_an_underfilled_roll_when_reopening_should_keep_the_seal()
{
    Box::pin(assert_heartbeat_roll_reopens(true)).await;
}

#[compio::test]
async fn given_a_queued_checkpoint_advancing_from_an_earlier_segment_when_rolling_should_reopen() {
    Box::pin(assert_checkpoint_across_roll_reopens(
        CheckpointRace::Queued,
    ))
    .await;
}

#[compio::test]
async fn given_a_staged_checkpoint_and_pending_commit_when_rolling_should_reopen() {
    Box::pin(assert_checkpoint_across_roll_reopens(
        CheckpointRace::Staged,
    ))
    .await;
}

#[compio::test]
async fn given_a_rotation_in_flight_when_a_checkpoint_tick_arrives_should_reopen() {
    Box::pin(assert_checkpoint_across_roll_reopens(
        CheckpointRace::Rotating,
    ))
    .await;
}

#[derive(Clone, Copy)]
enum CheckpointRace {
    Queued,
    Staged,
    Rotating,
}

async fn assert_checkpoint_across_roll_reopens(race: CheckpointRace) {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, mut config) = aged_backup(root.path(), IggyExpiry::NeverExpire).await;
    if !matches!(race, CheckpointRace::Staged) {
        // Stage the rotation by hand while the WAL writer is held.
        config.messages_required_to_save = 2;
    }
    let namespace = partition.namespace();
    let directory = config.get_partition_path(1, 1, 0);
    let directory = std::path::Path::new(&directory);
    partition.runtime_options.tiered_storage = true;
    partition
        .open_segment_chain(crate::object_prefix(namespace, 0))
        .await
        .unwrap();
    set_offset_dirs_under(&mut partition, directory);
    let first = stamped_segment_prepare(1, 0, 0, b"before", 1_000);
    let roll = roll_segment_prepare(2, first.header().checksum);
    let second = stamped_segment_prepare(3, roll.header().checksum, 1, b"after", 1_001);
    let last_roll = roll_segment_prepare(4, second.header().checksum);
    for prepare in [first, roll, second, last_roll] {
        assert_eq!(prepare.header().commit, 0);
        partition.on_replicate(prepare).await;
    }
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    persistence.drain().await.unwrap();
    commit_on_heartbeat(&mut partition, &config, 3).await;
    settle_partition_io(&mut partition, &config).await;
    partition.flush_committed_messages(&config).await.unwrap();
    settle_partition_io(&mut partition, &config).await;
    assert_eq!(layout(&partition), [(0, 0, true), (1, 1, false)]);
    assert_eq!(persistence.segment_checkpoint().unwrap().start_offset, 0);

    partition.consensus.advance_commit_max(4);
    let checkpoint_op = match race {
        CheckpointRace::Rotating => {
            let job = capture_checkpoint_race_rotation(&mut partition, &config).await;
            persistence.request_checkpoint();
            assert!(partition.checkpoint_persistence(&config).await.is_none());
            let result = job.job.execute().await;
            partition.accept_io(job.identity, result).unwrap();
            assert!(matches!(
                partition.drive_materialization().unwrap(),
                MaterializationStep::Complete
            ));
            // The seal is now present and the flush evicted op 4, but the
            // apply walk has yet to publish it.
            assert_eq!(partition.consensus.commit_min(), 3);
            assert!(partition.checkpoint_persistence(&config).await.is_none());
            // This forced flush evicted the header instead of leaving it for
            // the backup's resident commit walk. Advance past the roll, which
            // has no application state of its own.
            partition.consensus.advance_commit_min(4);
            assert!(partition.checkpoint_persistence(&config).await.is_some());
            4
        }
        CheckpointRace::Queued | CheckpointRace::Staged => {
            // Select the regular commit without publishing it. The checkpoint
            // captures receipts through op 3 while op 4 is still pending.
            let headers = partition.collect_committable_from_journal(1, &config);
            assert!(partition.select_commit(headers, &config, false));
            assert!(partition.has_pending_commit());
            persistence.request_checkpoint();
            assert!(partition.checkpoint_persistence(&config).await.is_some());
            assert!(!partition.persistence_checkpoint_pending());
            if matches!(race, CheckpointRace::Queued) {
                let writer = hold_wal_writer(&persistence);
                settle_partition_io(&mut partition, &config).await;
                assert!(partition.persistence_checkpoint_pending());
                assert_eq!(persistence.checkpoint_op(), 0);
                let job = capture_checkpoint_race_rotation(&mut partition, &config).await;
                writer.await;
                let result = job.job.execute().await;
                partition.accept_io(job.identity, result).unwrap();
            }
            3
        }
    };
    settle_partition_io(&mut partition, &config).await;
    persistence.drain().await.unwrap();
    assert!(partition.fatal().is_none());
    assert_eq!(
        layout(&partition),
        [(0, 0, true), (1, 1, true), (2, 2, false)]
    );
    assert!(partition.sealed_segment_record(1).is_some());
    assert_eq!(persistence.checkpoint_op(), checkpoint_op);
    let runtime = partition.runtime_options;
    drop(persistence);
    drop(partition);
    assert_checkpoint_roll_recovers(directory, namespace, runtime, &config, checkpoint_op).await;
}

async fn assert_checkpoint_roll_recovers(
    directory: &std::path::Path,
    namespace: IggyNamespace,
    runtime: iggy_common::TopicRuntimeOptions,
    config: &PartitionsConfig,
    checkpoint_op: u64,
) {
    let evidence = crate::WalRecoveryEvidence::read(
        directory.to_str().unwrap(),
        namespace,
        0,
        0,
        config.disk_io,
    )
    .await
    .unwrap();
    let (mut wal, prepares) =
        crate::PartitionPersistence::open(&directory.join("prepares-0"), namespace.inner(), 0)
            .await
            .unwrap();
    assert_eq!(wal.head(), 4);
    assert_eq!(wal.prepare_commit(&prepares), checkpoint_op);
    let recovered = Box::pin(crate::load_wal_segments(
        config,
        namespace,
        runtime,
        &PartitionStats::default(),
        Rc::get_mut(&mut wal).unwrap(),
        evidence,
        Some(&prepares),
    ))
    .await
    .unwrap();
    assert!(recovered.segments[1].segment.sealed);
    assert_eq!(recovered.segments[2].segment.start_offset, 2);
    assert_eq!(wal.segment_checkpoint().unwrap().start_offset, 2);
}

async fn capture_checkpoint_race_rotation(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
) -> crate::CapturedPartitionIo<journal::superblock::PingPongSuperblock> {
    assert!(partition.begin_materialization(4, u64::MAX).unwrap());
    let crate::PartitionIoStep::Ready(plan) = partition.resume_io(config).await else {
        panic!("materialization must be ready to rotate");
    };
    let job = partition.capture_io(plan, config).unwrap().unwrap();
    assert!(matches!(job.job, crate::PartitionIoJob::Rotate { .. }));
    job
}

async fn assert_heartbeat_roll_reopens(checkpoint_pending: bool) {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::NeverExpire).await;
    let namespace = partition.namespace();
    let directory = config.get_partition_path(1, 1, 0);
    partition.runtime_options.tiered_storage = true;
    partition
        .open_segment_chain(crate::object_prefix(namespace, 0))
        .await
        .unwrap();
    set_offset_dirs_under(&mut partition, std::path::Path::new(&directory));
    let mut parent = replicate_stamped(&mut partition, &config, 1, 0, &[1_000]).await;
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    persistence.request_checkpoint();
    assert!(
        Box::pin(partition.checkpoint_persistence(&config))
            .await
            .is_some()
    );
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    persistence.drain().await.unwrap();
    assert_eq!(persistence.checkpoint_op(), 1);

    if checkpoint_pending {
        parent = replicate_stamped(&mut partition, &config, 2, parent, &[1_001]).await;
    }
    let roll_op = if checkpoint_pending { 3 } else { 2 };
    let roll = roll_segment_prepare(roll_op, parent);
    assert_eq!(roll.header().commit, 0);
    partition.on_replicate(roll).await;
    persistence.drain().await.unwrap();
    commit_on_heartbeat(&mut partition, &config, roll_op).await;
    let next_offset = roll_op - 1;
    if checkpoint_pending {
        let writer = hold_wal_writer(&persistence);
        persistence.checkpoint(2);
        assert!(persistence.checkpoint_pending());
        assert_eq!(persistence.segment_checkpoint().unwrap().next_offset, 1);

        assert!(partition.begin_materialization(roll_op, u64::MAX).unwrap());
        assert!(matches!(
            partition.drive_materialization().unwrap(),
            MaterializationStep::Ready
        ));
        let job = partition.capture_materialization(&config).unwrap().unwrap();
        assert!(matches!(job, crate::PartitionIoJob::Rotate { .. }));
        assert_eq!(persistence.checkpoint_op(), 1);

        // The serialized writer reaches the exact seal boundary only after
        // capture. Let it finish before running the captured rotation.
        writer.await;
        assert_eq!(persistence.checkpoint_op(), 2);
        let result = job.execute().await;
        partition.accept_materialization_phase(result).unwrap();
    } else {
        settle_partition_io(&mut partition, &config).await;
        partition.flush_committed_messages(&config).await.unwrap();
        settle_partition_io(&mut partition, &config).await;
    }
    assert_eq!(
        layout(&partition),
        [
            (0, next_offset - 1, true),
            (next_offset, next_offset, false)
        ]
    );
    assert!(partition.sealed_segment_record(0).is_some());
    assert_eq!(persistence.checkpoint_op(), next_offset);
    let runtime = partition.runtime_options;
    drop(persistence);
    drop(partition);

    let evidence = crate::WalRecoveryEvidence::read(&directory, namespace, 0, 0, config.disk_io)
        .await
        .unwrap();
    let (mut wal, prepares) = crate::PartitionPersistence::open(
        &std::path::Path::new(&directory).join("prepares-0"),
        namespace.inner(),
        0,
    )
    .await
    .unwrap();
    assert_eq!(wal.head(), roll_op);
    let recovered = Box::pin(crate::load_wal_segments(
        &config,
        namespace,
        runtime,
        &PartitionStats::default(),
        Rc::get_mut(&mut wal).unwrap(),
        evidence,
        Some(&prepares),
    ))
    .await
    .unwrap();
    assert!(recovered.segments[0].segment.sealed);
    assert_eq!(recovered.segments[1].segment.start_offset, next_offset);
    assert_eq!(wal.segment_checkpoint().unwrap().start_offset, next_offset);
}

#[compio::test]
async fn given_a_checkpoint_followed_by_a_live_gap_when_reopening_should_keep_the_seal() {
    Box::pin(assert_live_gap_reopens(false)).await;
}

#[compio::test]
async fn given_a_speculative_gap_when_flushing_a_committed_roll_should_keep_the_empty_boundary() {
    Box::pin(assert_live_gap_reopens(true)).await;
}

#[compio::test]
async fn given_a_queued_checkpoint_replacing_a_reservation_when_rotating_above_a_gap_should_reopen()
{
    use super::linked_append::origin_batch;
    use super::linked_gap_files::{checkpoint, commit_held_through, linked_backup, origin_of};

    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_backup(root.path())).await;
    let namespace = partition.namespace();
    let messages_at = |offset| config.get_messages_path(1, 1, 0, offset);
    partition
        .open_segment_chain(crate::object_prefix(namespace, 0))
        .await
        .unwrap();
    let origin = Box::pin(origin_of(&[
        origin_batch(0, 1),
        origin_batch(100, 1),
        origin_batch(200, 1),
    ]))
    .await;
    partition.on_replicate(retained_prepare(&origin, 1)).await;
    Box::pin(commit_held_through(&mut partition, &config, 1)).await;
    Box::pin(checkpoint(&mut partition, &config)).await;

    let body = retained_prepare(&origin, 2);
    let roll = roll_segment_prepare(3, body.header().checksum);
    let gap =
        retained_prepare(&origin, 3).transmute_header(|original, header: &mut PrepareHeader| {
            *header = original;
            header.op = 4;
            header.parent = roll.header().checksum;
            header.checksum = header.identity_checksum();
        });
    assert_eq!(gap.header().commit, 0);
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    partition.on_replicate(body).await;
    Box::pin(commit_held_through(&mut partition, &config, 2)).await;
    partition.flush_committed_messages(&config).await.unwrap();
    partition.on_replicate(roll).await;
    Box::pin(commit_held_through(&mut partition, &config, 3)).await;
    partition.flush_committed_messages(&config).await.unwrap();
    assert_eq!(
        layout(&partition),
        [(0, 0, true), (100, 100, true), (101, 101, false)]
    );
    assert!(partition.sealed_segment_record(100).is_some());
    let sealed_body = std::fs::read(messages_at(100)).unwrap();
    assert_ne!(sealed_body, [0_u8; 0]);
    let reservation = persistence.segment_checkpoint().unwrap();
    assert_eq!((reservation.start_offset, reservation.length), (100, 0));
    assert!(persistence.segment_checkpoint_is_reserved());
    assert_eq!(persistence.checkpoint_op(), 1);

    partition.on_replicate(gap.clone()).await;
    persistence.drain().await.unwrap();
    assert_eq!(persistence.segment_reference(4).unwrap().start_offset, 200);
    let writer = hold_wal_writer(&persistence);
    persistence.checkpoint(3);
    partition.consensus.advance_commit_max(4);
    assert!(partition.begin_materialization(4, u64::MAX).unwrap());
    assert!(matches!(
        partition.drive_materialization().unwrap(),
        MaterializationStep::Ready
    ));
    let rotation = partition.capture_materialization(&config).unwrap().unwrap();
    let crate::PartitionIoJob::Rotate { target, .. } = &rotation else {
        panic!("the gap must rotate the empty roll");
    };
    assert_eq!((target.segment_start, target.planted_start), (101, 200));
    assert!(target.retires_empty && target.planted_after_gap);
    assert!(persistence.checkpoint_pending());
    assert_eq!(persistence.segment_checkpoint(), Some(reservation));
    assert!(persistence.segment_checkpoint_is_reserved());

    // The queued checkpoint makes the captured pin inapplicable. The writer
    // must still make the gap commit durable before letting the rotation retire 101.
    writer.await;
    assert!(
        persistence.failure().is_none(),
        "queued checkpoint and rotation proof: {:?}",
        persistence.failure()
    );
    let ordinary = persistence.segment_checkpoint().unwrap();
    assert_eq!(
        (ordinary.start_offset, ordinary.next_offset, ordinary.length),
        (101, 101, 0)
    );
    assert_eq!(persistence.checkpoint_op(), 3);
    assert!(!persistence.segment_checkpoint_is_reserved());
    partition
        .accept_materialization_phase(rotation.execute().await)
        .unwrap();
    assert_eq!(
        layout(&partition),
        [(0, 0, true), (100, 100, true), (200, 200, false)]
    );
    assert!(!std::path::Path::new(&messages_at(101)).exists());
    assert_eq!(std::fs::read(messages_at(100)).unwrap(), sealed_body);
    assert!(partition.fatal().is_none());

    let runtime = partition.runtime_options;
    drop(persistence);
    drop(partition);
    Box::pin(assert_ordinary_gap_checkpoint_reopens(
        &config, namespace, runtime, &gap,
    ))
    .await;
}

async fn assert_ordinary_gap_checkpoint_reopens(
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    runtime: iggy_common::TopicRuntimeOptions,
    gap: &Message<PrepareHeader>,
) {
    let directory = config.get_partition_path(1, 1, 0);
    let evidence = crate::WalRecoveryEvidence::read(&directory, namespace, 0, 0, config.disk_io)
        .await
        .unwrap();
    let (mut wal, prepares) = crate::PartitionPersistence::open(
        &std::path::Path::new(&directory).join("prepares-0"),
        namespace.inner(),
        0,
    )
    .await
    .unwrap();
    let checkpoint = wal.segment_checkpoint().unwrap();
    assert_eq!(
        (
            checkpoint.start_offset,
            checkpoint.next_offset,
            checkpoint.length
        ),
        (101, 101, 0)
    );
    assert!(!wal.recovered_checkpoint_is_reserved());
    assert_eq!(wal.checkpoint_op(), 3);
    assert_eq!(wal.durable_op(), 4);
    assert_eq!(wal.prepare_commit(&prepares), 4);
    assert_eq!(prepares.last().unwrap().as_slice(), gap.as_slice());
    let recovered = Box::pin(crate::load_wal_segments(
        config,
        namespace,
        runtime,
        &PartitionStats::default(),
        Rc::get_mut(&mut wal).unwrap(),
        evidence,
        Some(&prepares),
    ))
    .await
    .unwrap();
    assert_eq!(recovered.segments[1].segment.start_offset, 100);
    assert!(recovered.segments[1].segment.sealed);
}

async fn assert_live_gap_reopens(roll_first: bool) {
    use super::linked_append::origin_batch;
    use super::linked_gap_files::{checkpoint, commit_held_through, linked_backup, origin_of};

    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_backup(root.path())).await;
    let namespace = partition.namespace();
    let directory = config.get_partition_path(1, 1, 0);
    let prefix = crate::object_prefix(namespace, 0);
    let origin = Box::pin(origin_of(&[origin_batch(0, 1), origin_batch(100, 1)])).await;
    let first = retained_prepare(&origin, 1);
    let parent = first.header().checksum;
    if !roll_first {
        partition.open_segment_chain(prefix).await.unwrap();
    }
    partition.on_replicate(first).await;
    Box::pin(commit_held_through(&mut partition, &config, 1)).await;
    Box::pin(checkpoint(&mut partition, &config)).await;
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let gap = retained_prepare(&origin, 2);
    if roll_first {
        let roll = roll_segment_prepare(2, parent);
        let roll_checksum = roll.header().checksum;
        let gap = gap.transmute_header(|original, header: &mut PrepareHeader| {
            *header = original;
            header.op = 3;
            header.parent = roll_checksum;
            header.checksum = header.identity_checksum();
        });
        partition.on_replicate(roll).await;
        partition.on_replicate(gap).await;
        persistence.drain().await.unwrap();
        Box::pin(commit_held_through(&mut partition, &config, 2)).await;
        partition.flush_committed_messages(&config).await.unwrap();
        settle_partition_io(&mut partition, &config).await;
        assert_eq!(layout(&partition), [(0, 0, true), (1, 1, false)]);
        assert_eq!(persistence.segment_checkpoint().unwrap().start_offset, 1);
        // Tiering can publish this seal after the rotation that made it.
        partition.enable_tiering(prefix);
        settle_partition_io(&mut partition, &config).await;
    } else {
        partition.on_replicate(gap).await;
    }
    let gap_op = if roll_first { 3 } else { 2 };
    Box::pin(commit_held_through(&mut partition, &config, gap_op)).await;
    partition.flush_committed_messages(&config).await.unwrap();
    settle_partition_io(&mut partition, &config).await;
    assert_eq!(layout(&partition), [(0, 0, true), (100, 100, false)]);
    assert!(partition.sealed_segment_record(0).is_some());
    let pin = if roll_first { 1 } else { 100 };
    assert_eq!(persistence.checkpoint_op(), 1);
    assert_eq!(persistence.segment_checkpoint().unwrap().start_offset, pin);
    let runtime = iggy_common::TopicRuntimeOptions {
        tiered_storage: true,
        ..partition.runtime_options
    };
    drop(persistence);
    drop(partition);

    let evidence = crate::WalRecoveryEvidence::read(&directory, namespace, 0, 0, config.disk_io)
        .await
        .unwrap();
    let (mut wal, prepares) = crate::PartitionPersistence::open(
        &std::path::Path::new(&directory).join("prepares-0"),
        namespace.inner(),
        0,
    )
    .await
    .unwrap();
    let recovered = Box::pin(crate::load_wal_segments(
        &config,
        namespace,
        runtime,
        &PartitionStats::default(),
        Rc::get_mut(&mut wal).unwrap(),
        evidence,
        Some(&prepares),
    ))
    .await
    .unwrap();
    assert_eq!(recovered.segments.len(), 2);
    assert!(recovered.segments[0].segment.sealed);
    assert_eq!(recovered.segments[1].segment.start_offset, pin);
    assert_eq!(wal.recovered_checkpoint_is_reserved(), !roll_first);
    assert_eq!(wal.segment_reference(gap_op).unwrap().start_offset, 100);
    if !roll_first {
        drop(recovered);
        drop(wal);
        Box::pin(assert_gap_can_retire_reservation(
            &config, namespace, runtime, parent,
        ))
        .await;
    }
}

async fn assert_gap_can_retire_reservation(
    config: &PartitionsConfig,
    namespace: IggyNamespace,
    runtime: iggy_common::TopicRuntimeOptions,
    parent: u128,
) {
    use super::linked_append::origin_batch;
    use super::linked_gap_files::origin_of;

    let directory = config.get_partition_path(1, 1, 0);
    let wal_dir = std::path::Path::new(&directory).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal_dir, namespace.inner(), 0)
        .await
        .unwrap();
    journal.truncate_from(2).await.unwrap();
    assert!(journal.segment_checkpoint_is_reserved());
    let previous = journal.segment_checkpoint().unwrap();
    assert_eq!(previous.start_offset, 100);
    let origin = Box::pin(origin_of(&[origin_batch(0, 100), origin_batch(200, 1)])).await;
    let gap =
        retained_prepare(&origin, 2).transmute_header(|original, header: &mut PrepareHeader| {
            *header = original;
            header.parent = parent;
            header.checksum = header.identity_checksum();
        });
    journal.append(gap.into_frozen()).await.unwrap();
    journal
        .pin_seal_successor(
            previous,
            200,
            2,
            runtime.effective_segment_size().as_bytes_u64(),
            |next| crate::segment_anchor::anchor_wal_gap(&directory, previous, next.start_offset),
        )
        .await
        .unwrap();
    assert!(!std::path::Path::new(&config.get_messages_path(1, 1, 0, 100)).exists());
    // The rotation may now retire the previous anchor.
    std::fs::remove_file(crate::segment_anchor::anchor_path(&directory, 100)).unwrap();
    let anchor = crate::segment_anchor::read_anchor(&directory, 200)
        .await
        .unwrap()
        .unwrap();
    assert!(anchor.covers(200, 0, 0));
    drop(journal);

    let (mut wal, prepares) = crate::PartitionPersistence::open(&wal_dir, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(wal.checkpoint_op(), 1);
    assert_eq!(wal.segment_checkpoint().unwrap().start_offset, 200);
    let evidence = crate::WalRecoveryEvidence::read(&directory, namespace, 0, 0, config.disk_io)
        .await
        .unwrap();
    let recovered = Box::pin(crate::load_wal_segments(
        config,
        namespace,
        runtime,
        &PartitionStats::default(),
        Rc::get_mut(&mut wal).unwrap(),
        evidence,
        Some(&prepares),
    ))
    .await
    .unwrap();
    assert!(recovered.segments[0].segment.sealed);
    assert_eq!(recovered.segments[1].segment.start_offset, 200);
}

#[compio::test]
async fn given_consecutive_explicit_rolls_when_materializing_should_keep_one_boundary() {
    let root = tempfile::tempdir().unwrap();
    let (mut partition, config) = aged_backup(root.path(), IggyExpiry::NeverExpire).await;
    let first = stamped_segment_prepare(1, 0, 0, b"before", 1_000);
    let first_roll = roll_segment_prepare(2, first.header().checksum);
    let second_roll = roll_segment_prepare(3, first_roll.header().checksum);
    let second = stamped_segment_prepare(4, second_roll.header().checksum, 1, b"after", 1_001);
    for prepare in [first, first_roll, second_roll, second] {
        partition.on_replicate(prepare).await;
    }
    partition
        .persistence
        .as_ref()
        .unwrap()
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    commit_on_heartbeat(&mut partition, &config, 4).await;
    settle_partition_io(&mut partition, &config).await;
    partition.flush_committed_messages(&config).await.unwrap();
    settle_partition_io(&mut partition, &config).await;

    assert!(partition.fatal().is_none());
    assert_eq!(layout(&partition), vec![(0, 0, true), (1, 1, false)]);
    let persistence = partition.persistence.as_ref().unwrap();
    assert_eq!(persistence.segment_reference(1).unwrap().start_offset, 0);
    assert_eq!(persistence.segment_reference(4).unwrap().start_offset, 1);
}

/// A transfer resets the receiver's WAL around the installed active segment,
/// which has to carry the age bound and that segment's first stamp, or the WAL
/// and materialization roll the next batches at different places.
#[compio::test]
async fn given_an_installed_aged_segment_when_replicating_on_should_roll_where_the_origin_would() {
    let first = stamped_segment_prepare(1, 0, 0, b"payload", 1_000);
    let second = stamped_segment_prepare(2, first.header().checksum, 1, b"payload", 1_050);
    let mut body = first.as_slice()[size_of::<PrepareHeader>()..].to_vec();
    body.extend_from_slice(&second.as_slice()[size_of::<PrepareHeader>()..]);
    let artifact = consensus::StateArtifact::for_bytes(
        consensus::state_manifest::artifact_kind::SEGMENT_LOG,
        0,
        &body,
    );
    let offsets = crate::state_transfer::ConsumerOffsetsWire {
        producers: Vec::new(),
        owner_retirement: None,
        owners: Vec::new(),
        history_transition: None,
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        required_metadata_frontier: 0,
        prepare_checksum: Some(second.header().checksum),
        checkpoint_prepare: second.as_slice().to_vec(),
        next_offset: 2,
        reserved_append_offset: None,
        emptied_at: 0,
        consumers: Vec::new(),
        groups: Vec::new(),
        external_groups: Vec::new(),
        dedup: Vec::new(),
        retirement_paid_through: 0,
        machines: None,
    };
    let root = tempfile::tempdir().unwrap();
    let (mut receiver, config) = aged_backup(root.path(), IggyExpiry::from(MAX_AGE)).await;
    let partition_dir = receiver.partition_dir().unwrap();
    set_offset_dirs_under(&mut receiver, std::path::Path::new(&partition_dir));
    receiver.consensus().advance_commit_max(2);
    let staged = receiver
        .spill_transfer_segment(&artifact, body, None)
        .await
        .unwrap();
    receiver
        .install_state_transfer(&config, 2, vec![staged], &offsets.encode())
        .await
        .unwrap();
    settle_partition_io(&mut receiver, &config).await;
    assert_eq!(receiver.log.active_segment().start_timestamp, 1_000);

    replicate_stamped(
        &mut receiver,
        &config,
        3,
        second.header().checksum,
        &[1_099, 1_100],
    )
    .await;

    assert!(receiver.fatal().is_none());
    assert_eq!(layout(&receiver), vec![(0, 2, true), (3, 3, false)]);
    assert_eq!(
        receiver
            .persistence
            .as_ref()
            .unwrap()
            .segment_reference(4)
            .unwrap()
            .start_offset,
        3
    );
}

#[compio::test]
async fn given_an_in_memory_log_when_rolling_should_not_sync_nonexistent_segments() {
    let root = tempfile::tempdir().unwrap();
    let config = repair_config();
    let (mut partition, _) = recording_partition_at(1, 3);
    let (persistence, _) = crate::PartitionPersistence::open(
        root.path(),
        partition.namespace().inner(),
        partition.created_revision(),
    )
    .await
    .unwrap();
    partition.persistence = Some(Rc::clone(&persistence));
    let first = stamped_segment_prepare(1, 0, 0, b"before", 1_000);
    let roll = roll_segment_prepare(2, first.header().checksum);
    let second = stamped_segment_prepare(3, roll.header().checksum, 1, b"after", 1_001);
    for prepare in [first, roll, second] {
        partition.on_replicate(prepare).await;
    }
    persistence
        .drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    commit_on_heartbeat(&mut partition, &config, 3).await;
    settle_partition_io(&mut partition, &config).await;
    partition.flush_committed_messages(&config).await.unwrap();
    settle_partition_io(&mut partition, &config).await;
    assert_eq!(layout(&partition), vec![(0, 0, true), (1, 1, false)]);
    let (files, directories) = partition.persistence_checkpoint_files(&config);
    assert!(files.is_empty(), "{files:?}");
    assert!(directories.is_empty(), "{directories:?}");
}
