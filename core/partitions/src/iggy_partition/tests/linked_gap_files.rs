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

//! A linked partition with segment files whose log continues above a gap:
//! the other cluster no longer holds the offsets between, so a segment
//! starts at the base offset of the batch that says so.

use super::linked_append::{hand_over, origin_batch, origin_timestamp, segment_bounds};
use super::peer_log::polled;
use super::*;
use crate::LinkedGap;
#[cfg(unix)]
use crate::PartitionIoStep;
#[cfg(unix)]
use crate::repair_memory::{RepairFloor, RepairRingBudget};
#[cfg(unix)]
use crate::state_transfer::{ConsumerOffsetsWire, PartitionInstallError};
use iggy_common::PollingStrategy;
#[cfg(unix)]
use journal::superblock::{PingPongSuperblock, SuperblockContents};
#[cfg(unix)]
use server_common::disk_io::DiskIo;
#[cfg(unix)]
use std::task::Poll;
use std::time::Duration;

#[cfg(unix)]
mod cancelled_retention;
#[cfg(unix)]
mod install_retry_frontier;
#[cfg(unix)]
mod retention_sidecars;

const NAMESPACE: (usize, usize, usize) = (1, 1, 0);

/// A primary without files that proposed each of `batches` as one op, and
/// let each one continue the log above its next offset.
pub(super) async fn origin_of(batches: &[Vec<u8>]) -> IggyPartition<RecordingBus> {
    let (mut primary, _) = recording_partition_at(0, 3);
    primary.set_linked(true);
    for batch in batches {
        assert_eq!(
            hand_over(&mut primary, batch, LinkedGap::Continue).await,
            Ok(())
        );
    }
    assert_eq!(
        primary.consensus.sequencer().current_sequence(),
        batches.len() as u64
    );
    primary
}

/// A linked backup of three whose WAL owns its segment files under `root`.
pub(super) async fn linked_backup(root: &Path) -> (PartitionsConfig, IggyPartition<RecordingBus>) {
    let (config, mut backup) = Box::pin(replica_with_prepare_history(root, 1)).await;
    backup.set_linked(true);
    (config, backup)
}

/// The start offsets that the files with `extension` in the partition
/// directory are named for, ascending.
fn named_offsets(config: &PartitionsConfig, extension: &str) -> Vec<u64> {
    let directory = config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
    let mut offsets: Vec<u64> = std::fs::read_dir(directory)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|found| found == extension))
        .map(|path| path.file_stem().unwrap().to_str().unwrap().parse().unwrap())
        .collect();
    offsets.sort_unstable();
    offsets
}

/// The last offset and the message count of a poll for up to 100 messages.
pub(super) async fn poll_from<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    strategy: PollingStrategy,
) -> (Option<u64>, u32) {
    let (last, count, _) = polled(partition, strategy, 100).await;
    (last, count)
}

pub(super) fn at_timestamp(timestamp: u64) -> PollingStrategy {
    PollingStrategy::timestamp(IggyTimestamp::from(timestamp))
}

pub(super) async fn checkpoint(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
) {
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    persistence.request_checkpoint();
    partition.checkpoint_persistence(config).await;
    Box::pin(finish_checkpoint(partition, config)).await;
    assert_eq!(
        persistence.checkpoint_op(),
        partition.consensus.commit_min()
    );
}

/// Commit the ops the journal of `partition` holds through `commit_op`.
pub(super) async fn commit_held_through(
    partition: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
    commit_op: u64,
) {
    const ROUNDS_MAX: usize = 8;
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    partition.consensus.advance_commit_max(commit_op);
    for _ in 0..ROUNDS_MAX {
        partition.commit_journal(config).await;
        persistence
            .drain_with_timeout(compio::runtime::time::sleep)
            .await
            .unwrap();
        partition.drive_persistence().await;
        if partition.consensus.commit_min() == commit_op {
            break;
        }
    }
    assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    assert_eq!(partition.consensus.commit_min(), commit_op);
}

/// The linked backup under `config` as the server boots it again: the WAL,
/// the segments the WAL vouches for, a first segment when there is none,
/// then the replay of the WAL.
pub(super) async fn reboot(config: &PartitionsConfig) -> IggyPartition<RecordingBus> {
    Box::pin(reboot_with(config, |partition| partition.set_linked(true))).await
}

/// [`reboot`] with the link switched on by `switch`, which runs where a boot
/// installs the topic's options: before the WAL opens.
pub(super) async fn reboot_with(
    config: &PartitionsConfig,
    switch: impl FnOnce(&mut IggyPartition<RecordingBus>),
) -> IggyPartition<RecordingBus> {
    let namespace = IggyNamespace::new(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
    let directory = config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
    let wal = PartitionPersistence::open(
        &Path::new(&directory).join("prepares-0"),
        namespace.inner(),
        0,
    )
    .await
    .unwrap();
    let segment_checkpoint = wal.0.segment_checkpoint();
    let (mut partition, _) = recording_partition_at(1, 3);
    switch(&mut partition);
    partition.set_partition_dir(directory.clone());
    set_offset_dirs_under(&mut partition, Path::new(&directory));
    Box::pin(partition.restore_retry_checkpoint(wal.0.checkpoint_op()))
        .await
        .unwrap();
    let recovered = crate::segment_recovery::load_persisted_segments_with_checkpoint(
        config,
        namespace,
        partition.effective_segment_size(),
        false,
        &PartitionStats::default(),
        segment_checkpoint,
    )
    .await
    .unwrap();
    partition.log.retire_front().unwrap();
    crate::partition_storage::hydrate_partition_log(
        &mut partition,
        &directory,
        NAMESPACE.0,
        NAMESPACE.1,
        NAMESPACE.2,
        recovered,
    )
    .await
    .unwrap();
    if let Some(sized_end) = partition
        .log
        .segments()
        .iter()
        .filter(|segment| segment.size.as_bytes_u64() > 0)
        .map(|segment| segment.end_offset)
        .max()
    {
        partition.offset.store(sized_end, Ordering::Release);
        partition.dirty_offset.store(sized_end, Ordering::Relaxed);
        partition.set_offset_space_used(true);
    }
    if !partition.log.has_segments() {
        crate::partition_storage::ensure_initial_segment(
            &mut partition,
            config,
            namespace,
            segment_checkpoint.is_some(),
            segment_checkpoint.map(|checkpoint| checkpoint.next_offset),
        )
        .await
        .unwrap();
    }
    Box::pin(partition.open_persistence_with_recovered(
        journal::partition_journal::PARTITION_WAL_BYTES_MAX,
        Duration::ZERO,
        Some(wal),
    ))
    .await
    .unwrap();
    partition
}

#[compio::test]
async fn given_an_empty_log_with_files_when_a_backup_applies_a_batch_above_zero_should_start_its_segments_there()
 {
    let batches = [origin_batch(100, 2), origin_batch(102, 3)];
    let origin = Box::pin(origin_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut backup) = Box::pin(linked_backup(root.path())).await;
    assert_eq!(named_offsets(&config, "log"), [0]);

    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 2)).await;

    assert!(backup.fatal().is_none(), "{:?}", backup.fatal());
    assert_eq!(segment_bounds(&backup), [(100, 104, false)]);
    // No file is left that names an offset the log does not hold.
    assert_eq!(named_offsets(&config, "log"), [100]);
    assert_eq!(named_offsets(&config, "index"), [100]);
    assert_eq!(backup.linked_next_offset(), 105);
    let (last, count, bytes) = polled(&mut backup, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(104), 5));
    assert_eq!(bytes, batches.concat());
    assert_eq!(
        poll_from(&mut backup, PollingStrategy::offset(103)).await,
        (Some(104), 2)
    );
}

#[compio::test]
async fn given_a_log_with_files_when_a_backup_applies_a_batch_after_a_gap_should_open_a_segment_at_its_base()
 {
    let batches = [
        origin_batch(0, 2),
        origin_batch(2, 3),
        origin_batch(50, 2),
        origin_batch(52, 1),
    ];
    let origin = Box::pin(origin_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut backup) = Box::pin(linked_backup(root.path())).await;

    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 4)).await;

    assert!(backup.fatal().is_none(), "{:?}", backup.fatal());
    assert_eq!(segment_bounds(&backup), [(0, 4, true), (50, 52, false)]);
    assert_eq!(named_offsets(&config, "log"), [0, 50]);
    assert_eq!(named_offsets(&config, "index"), [0, 50]);
    assert_eq!(backup.linked_next_offset(), 53);

    // Below the gap, the poll reads on across it.
    let (last, count, bytes) = polled(&mut backup, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(52), 8));
    assert_eq!(bytes, batches.concat());
    assert_eq!(
        poll_from(&mut backup, PollingStrategy::offset(3)).await,
        (Some(52), 5)
    );
    // Inside it, the poll starts at the first offset the log holds above,
    // as one below the first retained offset does.
    let (last, count, bytes) = polled(&mut backup, PollingStrategy::offset(20), 100).await;
    assert_eq!((last, count), (Some(52), 3));
    assert_eq!(bytes, batches[2..].concat());
    assert_eq!(
        poll_from(&mut backup, PollingStrategy::offset(49)).await,
        (Some(52), 3)
    );
    // Above it.
    assert_eq!(
        poll_from(&mut backup, PollingStrategy::offset(51)).await,
        (Some(52), 2)
    );
    assert_eq!(
        poll_from(&mut backup, PollingStrategy::offset(53)).await,
        (None, 0)
    );
}

#[compio::test]
async fn given_a_gap_between_segment_files_when_polling_by_timestamp_should_read_across_it() {
    let batches = [origin_batch(0, 2), origin_batch(2, 3), origin_batch(50, 2)];
    let origin = Box::pin(origin_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut backup) = Box::pin(linked_backup(root.path())).await;
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 3)).await;
    assert_eq!(segment_bounds(&backup), [(0, 4, true), (50, 51, false)]);

    assert_eq!(
        poll_from(&mut backup, at_timestamp(origin_timestamp(0))).await,
        (Some(51), 7)
    );
    assert_eq!(
        poll_from(&mut backup, at_timestamp(origin_timestamp(2))).await,
        (Some(51), 5)
    );
    // A timestamp between the last batch below the gap and the first above.
    assert_eq!(
        poll_from(&mut backup, at_timestamp(origin_timestamp(20))).await,
        (Some(51), 2)
    );
    assert_eq!(
        poll_from(&mut backup, at_timestamp(origin_timestamp(50))).await,
        (Some(51), 2)
    );
    assert_eq!(
        poll_from(&mut backup, at_timestamp(origin_timestamp(50) + 1)).await,
        (None, 0)
    );
}

#[compio::test]
async fn given_a_gap_the_wal_checkpointed_when_the_partition_boots_again_should_recover_both_segments()
 {
    let batches = [
        origin_batch(0, 2),
        origin_batch(2, 3),
        origin_batch(50, 2),
        origin_batch(52, 1),
        origin_batch(53, 2),
    ];
    let origin = Box::pin(origin_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut backup) = Box::pin(linked_backup(root.path())).await;
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 4)).await;
    Box::pin(checkpoint(&mut backup, &config)).await;
    drop(backup);

    let mut backup = Box::pin(reboot(&config)).await;

    assert_eq!(segment_bounds(&backup), [(0, 4, true), (50, 52, false)]);
    assert_eq!(backup.consensus.commit_min(), 4);
    assert_eq!(backup.linked_next_offset(), 53);
    let (last, count, bytes) = polled(&mut backup, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(52), 8));
    assert_eq!(bytes, batches[..4].concat());
    assert_eq!(
        poll_from(&mut backup, PollingStrategy::offset(20)).await,
        (Some(52), 3)
    );
    // The log goes on where the segment above the gap ends.
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 5)).await;
    assert_eq!(segment_bounds(&backup), [(0, 4, true), (50, 54, false)]);
    assert_eq!(named_offsets(&config, "log"), [0, 50]);
}

#[compio::test]
async fn given_a_gap_the_wal_holds_past_its_checkpoint_when_the_partition_boots_again_should_replay_it()
 {
    let batches = [origin_batch(0, 2), origin_batch(2, 3), origin_batch(50, 2)];
    let origin = Box::pin(origin_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut backup) = Box::pin(linked_backup(root.path())).await;
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 2)).await;
    Box::pin(checkpoint(&mut backup, &config)).await;
    // The op above the gap reaches the WAL and its segment file, and the
    // replica stops before a checkpoint covers it.
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 3)).await;
    assert_eq!(segment_bounds(&backup), [(0, 4, true), (50, 51, false)]);
    drop(backup);

    let mut backup = Box::pin(reboot(&config)).await;

    // Only the segment the checkpoint covers is part of the log yet.
    assert_eq!(segment_bounds(&backup)[0], (0, 4, false));
    Box::pin(commit_held_through(&mut backup, &config, 3)).await;
    assert_eq!(segment_bounds(&backup), [(0, 4, true), (50, 51, false)]);
    assert_eq!(named_offsets(&config, "log"), [0, 50]);
    let (last, count, bytes) = polled(&mut backup, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(51), 7));
    assert_eq!(bytes, batches.concat());
}

#[compio::test]
async fn given_a_log_that_starts_above_zero_when_the_partition_boots_again_should_start_there() {
    let batches = [origin_batch(100, 2), origin_batch(102, 3)];
    let origin = Box::pin(origin_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut backup) = Box::pin(linked_backup(root.path())).await;
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 1)).await;
    assert_eq!(named_offsets(&config, "log"), [100]);
    drop(backup);

    // No checkpoint covers the batch, so the boot finds no segment and the
    // replay of the WAL starts the log at the batch again.
    let mut backup = Box::pin(reboot(&config)).await;
    Box::pin(commit_held_through(&mut backup, &config, 1)).await;
    assert_eq!(segment_bounds(&backup), [(100, 101, false)]);
    assert_eq!(named_offsets(&config, "log"), [100]);
    Box::pin(checkpoint(&mut backup, &config)).await;
    drop(backup);

    let mut backup = Box::pin(reboot(&config)).await;
    assert_eq!(segment_bounds(&backup), [(100, 101, false)]);
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 2)).await;
    assert_eq!(segment_bounds(&backup), [(100, 104, false)]);
    let (last, count, bytes) = polled(&mut backup, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(104), 5));
    assert_eq!(bytes, batches.concat());
}

#[compio::test]
async fn given_a_segment_below_a_gap_when_retention_removes_it_should_keep_the_log_above() {
    let batches = [origin_batch(0, 2), origin_batch(2, 3), origin_batch(50, 2)];
    let origin = Box::pin(origin_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut backup) = Box::pin(linked_backup(root.path())).await;
    Box::pin(commit_replicated_through(&mut backup, &origin, &config, 3)).await;
    Box::pin(checkpoint(&mut backup, &config)).await;

    let removal = Box::pin(backup.remove_sealed_segments_up_to(4)).await;
    Box::pin(settle_partition_io(&mut backup, &config)).await;

    assert_eq!((removal.segments, removal.messages), (1, 5));
    assert_eq!(segment_bounds(&backup), [(50, 51, false)]);
    assert_eq!(named_offsets(&config, "log"), [50]);
    assert_eq!(named_offsets(&config, "index"), [50]);
    assert_eq!(
        poll_from(&mut backup, PollingStrategy::offset(0)).await,
        (Some(51), 2)
    );
    drop(backup);
    let backup = Box::pin(reboot(&config)).await;
    assert_eq!(segment_bounds(&backup), [(50, 51, false)]);
}

/// A linked primary of three with segment files and its own writers.
pub(super) async fn linked_primary_on_disk(
    root: &Path,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let (config, partition) = Box::pin(boxed_linked_primary_on_disk(root)).await;
    (config, *partition)
}

async fn boxed_linked_primary_on_disk(
    root: &Path,
) -> (PartitionsConfig, Box<IggyPartition<IggyMessageBus>>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
    std::fs::create_dir_all(&directory).unwrap();
    let mut partition = Box::new(test_partition_with_replicas(3));
    partition.set_linked(true);
    set_offset_dirs_under(&mut partition, Path::new(&directory));
    partition.set_partition_dir(directory);
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    (config, partition)
}

/// Hand each of `batches` to the primary, commit it and write it to the
/// segments before the next.
pub(super) async fn commit_linked(
    partition: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    batches: &[Vec<u8>],
) {
    for batch in batches {
        assert_eq!(
            hand_over(partition, batch, LinkedGap::Continue).await,
            Ok(())
        );
        let head = partition.consensus.sequencer().current_sequence();
        partition.consensus.advance_commit_max(head);
        Box::pin(settle_partition_io(partition, config)).await;
        assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
        assert_eq!(partition.consensus.commit_min(), head);
    }
}

async fn recovered_bounds(config: &PartitionsConfig) -> Vec<(u64, u64)> {
    crate::segment_recovery::load_persisted_segments(
        config,
        IggyNamespace::new(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2),
        IggyByteSize::from(16 * 1024 * 1024_u64),
        false,
        &PartitionStats::default(),
    )
    .await
    .unwrap()
    .segments
    .iter()
    .map(|recovered| (recovered.segment.start_offset, recovered.segment.end_offset))
    .collect()
}

#[compio::test]
async fn given_a_primary_with_segment_files_when_a_batch_continues_after_a_gap_should_take_it() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut primary) = Box::pin(linked_primary_on_disk(root.path())).await;
    let batches = [origin_batch(7, 2), origin_batch(9, 1), origin_batch(40, 2)];

    Box::pin(commit_linked(&mut primary, &config, &batches)).await;

    assert_eq!(segment_bounds(&primary), [(7, 9, true), (40, 41, false)]);
    assert_eq!(named_offsets(&config, "log"), [7, 40]);
    assert_eq!(primary.linked_next_offset(), 42);
    let (last, count, bytes) = polled(&mut primary, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(41), 5));
    assert_eq!(bytes, batches.concat());
    assert_eq!(
        poll_from(&mut primary, PollingStrategy::offset(20)).await,
        (Some(41), 2)
    );
    drop(primary);
    // A boot takes the gap from the mark of the batch above it.
    assert_eq!(
        Box::pin(recovered_bounds(&config)).await,
        [(7, 9), (40, 41)]
    );
}

#[compio::test]
async fn given_a_gap_in_segment_files_when_the_mark_above_it_is_gone_should_refuse_the_chain() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut primary) = Box::pin(linked_primary_on_disk(root.path())).await;
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    Box::pin(commit_linked(&mut primary, &config, &batches)).await;
    drop(primary);
    let above = config.get_messages_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2, 40);
    let mut bytes = std::fs::read(&above).unwrap();
    iggy_binary_protocol::linked::mark_linked(
        &mut bytes,
        iggy_binary_protocol::linked::LinkedStart::Next,
    )
    .unwrap();
    std::fs::write(&above, bytes).unwrap();

    let refused = crate::segment_recovery::load_persisted_segments(
        &config,
        IggyNamespace::new(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2),
        IggyByteSize::from(16 * 1024 * 1024_u64),
        false,
        &PartitionStats::default(),
    )
    .await;

    assert!(
        matches!(
            refused,
            Err(crate::PartitionRecoveryError::Refused {
                reason: crate::PartitionRecoveryRefusal::Hole {
                    previous_end: 2,
                    next_start: 40,
                    ..
                },
                ..
            })
        ),
        "{:?}",
        refused.err()
    );
}

/// The boot of a linked log on disk whose batches are `batches`, after
/// `damage` changed its files.
async fn boot_after(
    batches: &[Vec<u8>],
    damage: impl FnOnce(&PartitionsConfig),
) -> Result<crate::RecoveredLog, crate::PartitionRecoveryError> {
    let root = tempfile::tempdir().unwrap();
    let (config, mut primary) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(&mut primary, &config, batches)).await;
    drop(primary);
    damage(&config);
    crate::segment_recovery::load_persisted_segments(
        &config,
        IggyNamespace::new(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2),
        IggyByteSize::from(16 * 1024 * 1024_u64),
        false,
        &PartitionStats::default(),
    )
    .await
}

fn is_hole(
    booted: &Result<crate::RecoveredLog, crate::PartitionRecoveryError>,
    previous: u64,
    next: u64,
) -> bool {
    matches!(
        booted,
        Err(crate::PartitionRecoveryError::Refused {
            reason: crate::PartitionRecoveryRefusal::Hole {
                previous_end,
                next_start,
                ..
            },
            ..
        }) if *previous_end == previous && *next_start == next
    )
}

/// Boot hands the server where the gap before the first segment starts, so
/// a chain that records no trim point can still account for a front that
/// starts after a gap, see [`crate::untrimmed_front`].
#[compio::test]
async fn given_a_first_segment_above_a_gap_when_the_partition_boots_should_return_where_the_gap_starts()
 {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];

    let whole = Box::pin(boot_after(&batches, |_| {})).await.unwrap();
    let lost_first = Box::pin(boot_after(&batches, |config| {
        let (stream, topic, partition) = NAMESPACE;
        std::fs::remove_file(config.get_messages_path(stream, topic, partition, 0)).unwrap();
        std::fs::remove_file(config.get_index_path(stream, topic, partition, 0)).unwrap();
    }))
    .await
    .unwrap();

    assert_eq!((whole.front, whole.front_gap_start), (Some(0), None));
    assert_eq!(
        (lost_first.front, lost_first.front_gap_start),
        (Some(40), Some(3))
    );
}

/// A linked log that starts above a gap has no chain until its topic tiers
/// and the tiering lane writes one, so a replica that restarts in between
/// finds a front above zero and no chain. Where boot says the gap starts
/// tells that front from one that lost segments, so the copy is not refused
/// for a state transfer that no other replica could serve either.
#[compio::test]
async fn given_a_first_segment_above_a_gap_and_no_chain_when_its_loss_is_decided_should_open_a_fresh_chain()
 {
    let batches = [origin_batch(40, 2), origin_batch(42, 1)];

    let booted = Box::pin(boot_after(&batches, |_| {})).await.unwrap();

    assert_eq!(booted.front, Some(40));
    let local = crate::LocalFront {
        front: booted.front,
        watermark: None,
        floor: None,
        stems_without_log: &booted.stems_without_log,
        replica_count: 3,
        front_gap_start: booted.front_gap_start,
    };
    assert_eq!(crate::chain_loss(&local), crate::ChainLoss::Fresh);
}

/// The mark above a gap names where the gap starts, so a boot that lost the
/// segment between two gaps does not take the gaps for one.
#[compio::test]
async fn given_a_lost_segment_below_a_marked_one_when_the_partition_boots_should_refuse_the_chain()
{
    let batches = [
        origin_batch(0, 3),
        origin_batch(40, 2),
        origin_batch(100, 2),
    ];

    let booted = Box::pin(boot_after(&batches, |config| {
        let (stream, topic, partition) = NAMESPACE;
        std::fs::remove_file(config.get_messages_path(stream, topic, partition, 40)).unwrap();
        std::fs::remove_file(config.get_index_path(stream, topic, partition, 40)).unwrap();
    }))
    .await;

    assert!(is_hole(&booted, 2, 100), "{:?}", booted.err());
}

/// A segment below the mark that lost its last batch ends below where the
/// gap starts.
#[compio::test]
async fn given_a_segment_that_lost_its_tail_below_a_marked_one_when_the_partition_boots_should_refuse_the_chain()
 {
    let batches = [origin_batch(0, 2), origin_batch(2, 1), origin_batch(40, 2)];
    let kept = batches[0].len() as u64;

    let booted = Box::pin(boot_after(&batches, |config| {
        let (stream, topic, partition) = NAMESPACE;
        std::fs::OpenOptions::new()
            .write(true)
            .open(config.get_messages_path(stream, topic, partition, 0))
            .unwrap()
            .set_len(kept)
            .unwrap();
    }))
    .await;

    assert!(is_hole(&booted, 1, 40), "{:?}", booted.err());
}

/// Install what `origin` offers on a linked replica with files under `root`.
async fn installed_receiver(
    origin: &mut IggyPartition<IggyMessageBus>,
    root: &Path,
) -> (PartitionsConfig, Box<IggyPartition<IggyMessageBus>>) {
    let offer = Box::pin(serve_offer(origin)).await;
    let (config, mut receiver) = Box::pin(boxed_linked_primary_on_disk(root)).await;
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    let directory = config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
    assert_eq!(
        segment_file_bytes(Path::new(&directory)),
        offered_segment_bytes(&offer)
    );
    assert_eq!(receiver.consensus.commit_min(), offer.commit_op);
    (config, receiver)
}

#[compio::test]
async fn given_a_linked_log_with_a_gap_when_its_state_is_transferred_should_install_both_segments()
{
    let origin_root = tempfile::tempdir().unwrap();
    let (origin_config, mut origin) =
        Box::pin(boxed_linked_primary_on_disk(origin_root.path())).await;
    let batches = [origin_batch(0, 3), origin_batch(40, 2), origin_batch(42, 1)];
    Box::pin(commit_linked(&mut origin, &origin_config, &batches)).await;
    assert_eq!(segment_bounds(&origin), [(0, 2, true), (40, 42, false)]);
    let root = tempfile::tempdir().unwrap();

    let (config, mut receiver) = Box::pin(installed_receiver(&mut origin, root.path())).await;

    assert_eq!(
        segment_bounds(&receiver)
            .iter()
            .map(|(start, end, _)| (*start, *end))
            .collect::<Vec<_>>(),
        [(0, 2), (40, 42)]
    );
    assert_eq!(receiver.linked_next_offset(), 43);
    let (last, count, bytes) =
        Box::pin(polled(&mut receiver, PollingStrategy::offset(0), 100)).await;
    assert_eq!((last, count), (Some(42), 6));
    assert_eq!(bytes, batches.concat());
    assert_eq!(
        Box::pin(poll_from(&mut receiver, PollingStrategy::offset(20))).await,
        (Some(42), 3)
    );
    drop(receiver);
    // The receiver holds no record of the gap but the mark in the segment.
    assert_eq!(
        Box::pin(recovered_bounds(&config)).await,
        [(0, 2), (40, 42)]
    );
}

#[compio::test]
async fn given_a_linked_log_without_a_gap_when_its_state_is_transferred_should_install_it_as_stored()
 {
    let origin_root = tempfile::tempdir().unwrap();
    let (origin_config, mut origin) =
        Box::pin(boxed_linked_primary_on_disk(origin_root.path())).await;
    let batches = [origin_batch(0, 3), origin_batch(3, 2)];
    Box::pin(commit_linked(&mut origin, &origin_config, &batches)).await;
    let root = tempfile::tempdir().unwrap();

    let (config, mut receiver) = Box::pin(installed_receiver(&mut origin, root.path())).await;

    assert_eq!(receiver.linked_next_offset(), 5);
    let (last, count, bytes) =
        Box::pin(polled(&mut receiver, PollingStrategy::offset(0), 100)).await;
    assert_eq!((last, count), (Some(4), 5));
    assert_eq!(bytes, batches.concat());
    drop(receiver);
    assert_eq!(Box::pin(recovered_bounds(&config)).await, [(0, 4)]);
}

#[cfg(unix)]
async fn retire_with_blocked_anchor(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
) -> String {
    let directory = config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
    let anchor = crate::segment_anchor::anchor_path(&directory, 0);
    std::fs::create_dir(&anchor).unwrap();
    let initial_segments = receiver.stats.segments_count_inconsistent();
    Box::pin(receiver.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(receiver, config)).await;
    assert_eq!(receiver.log.segments()[0].start_offset, 40);
    assert!(Path::new(&anchor).is_dir());
    assert!(receiver.retention_retry_deadline().is_some());
    assert_eq!(
        receiver.stats.segments_count_inconsistent(),
        initial_segments
    );
    anchor
}

#[cfg(unix)]
#[compio::test]
async fn given_pending_retention_when_install_reuses_the_start_should_remove_only_the_old_files() {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let (_origin_root, offer) = Box::pin(offer_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    let anchor = Box::pin(retire_with_blocked_anchor(&mut receiver, &config)).await;
    let directory = config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
    std::fs::remove_dir(&anchor).unwrap();
    std::fs::write(&anchor, b"old anchor").unwrap();

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert!(!Path::new(&anchor).exists());
    assert_eq!(
        segment_file_bytes(Path::new(&directory)),
        offered_segment_bytes(&offer)
    );

    let clock = receiver.consensus.tick_clock();
    while clock.now() < 100 {
        clock.advance();
    }
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    assert_eq!(
        segment_file_bytes(Path::new(&directory)),
        offered_segment_bytes(&offer)
    );
}

#[cfg(unix)]
#[compio::test]
async fn given_pending_retention_when_an_install_does_not_reuse_the_start_should_remove_the_obsolete_anchor()
 {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let origin_root = tempfile::tempdir().unwrap();
    let (origin_config, mut origin) = Box::pin(linked_primary_on_disk(origin_root.path())).await;
    Box::pin(commit_linked(&mut origin, &origin_config, &batches)).await;
    Box::pin(origin.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut origin, &origin_config)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offer.segments[0].entry.frontier, 40);

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(&mut receiver, &config, &batches)).await;
    let anchor = Box::pin(retire_with_blocked_anchor(&mut receiver, &config)).await;
    std::fs::remove_dir(&anchor).unwrap();
    std::fs::write(&anchor, b"old anchor").unwrap();

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert!(receiver.fatal().is_none());
    assert_eq!(segment_bounds(&receiver), [(40, 41, false)]);
    assert!(!Path::new(&anchor).exists());
}

#[cfg(unix)]
#[compio::test]
async fn given_a_retired_log_whose_unlink_failed_when_install_replaces_history_should_remove_it_before_restart()
 {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let origin_root = tempfile::tempdir().unwrap();
    let (origin_config, mut origin) = Box::pin(linked_primary_on_disk(origin_root.path())).await;
    Box::pin(commit_linked(&mut origin, &origin_config, &batches)).await;
    Box::pin(origin.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut origin, &origin_config)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offer.segments[0].entry.frontier, 40);

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    assert!(receiver.persistence.is_none());
    Box::pin(commit_linked(&mut receiver, &config, &batches)).await;
    let directory = PathBuf::from(config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2));
    let log = directory.join("00000000000000000000.log");
    let saved = root.path().join("retired-log");
    std::fs::rename(&log, &saved).unwrap();
    std::fs::create_dir(&log).unwrap();
    Box::pin(receiver.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    assert_eq!(receiver.pending_retention_start(), Some(0));
    assert!(log.is_dir());
    std::fs::remove_dir(&log).unwrap();
    std::fs::rename(&saved, &log).unwrap();

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert!(
        !log.exists(),
        "retired bytes must leave before the new history publishes"
    );
    assert_eq!(segment_bounds(&receiver), [(40, 41, false)]);
    assert_eq!(receiver.pending_retention_start(), None);
    drop(receiver);
    assert_eq!(Box::pin(recovered_bounds(&config)).await, [(40, 41)]);
}

#[cfg(unix)]
async fn blocked_retired_log(
    root: &Path,
    batches: &[Vec<u8>],
) -> (
    PartitionsConfig,
    Box<IggyPartition<IggyMessageBus>>,
    PathBuf,
    PathBuf,
) {
    let (config, receiver) = Box::pin(linked_primary_on_disk(root)).await;
    let mut receiver = Box::new(receiver);
    Box::pin(commit_linked(&mut receiver, &config, batches)).await;
    let log = PathBuf::from(config.get_messages_path(1, 1, 0, 0));
    let saved = root.join("retired-log");
    std::fs::rename(&log, &saved).unwrap();
    std::fs::create_dir(&log).unwrap();
    Box::pin(receiver.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    assert_eq!(receiver.pending_retention_start(), Some(0));
    (config, receiver, log, saved)
}

#[cfg(unix)]
#[compio::test]
async fn given_blocked_sidecars_when_retention_runs_should_remove_later_expired_logs() {
    for dispatched in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
        Box::pin(partition.open_segment_chain(super::segment_chain::PREFIX))
            .await
            .unwrap();
        let batches = [
            origin_batch(0, 3),
            origin_batch(40, 2),
            origin_batch(80, 2),
            origin_batch(120, 2),
        ];
        Box::pin(commit_linked(&mut partition, &config, &batches)).await;
        let directory = config.get_partition_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2);
        let index = config.get_index_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2, 0);
        let anchor = crate::segment_anchor::anchor_path(&directory, 40);
        std::fs::remove_file(&index).unwrap();
        std::fs::create_dir(&index).unwrap();
        std::fs::create_dir(&anchor).unwrap();
        if !dispatched {
            partition.io_notifier.borrow_mut().take();
        }

        let live_bytes = partition.log.active_segment().size.as_bytes_u64();
        let blocked_bytes: Vec<_> = partition.log.segments()[..2]
            .iter()
            .map(|segment| segment.size.as_bytes_u64())
            .collect();
        let stats = |partition: &IggyPartition<IggyMessageBus>| {
            (
                partition.stats.segments_count_inconsistent(),
                partition.stats.messages_count_inconsistent(),
                partition.stats.size_bytes_inconsistent(),
            )
        };
        let retired = |partition: &IggyPartition<IggyMessageBus>| {
            partition
                .object_deletes
                .retired
                .due(IggyTimestamp::from(u64::MAX), u64::MAX, |_| false)
                .collect::<Vec<_>>()
        };
        let removal = Box::pin(partition.remove_sealed_segments_up_to(81)).await;
        if dispatched {
            Box::pin(settle_partition_io(&mut partition, &config)).await;
        } else {
            assert_eq!((removal.segments, removal.messages), (1, 2));
        }

        assert!(Path::new(&index).is_dir());
        assert!(Path::new(&anchor).is_dir());
        assert_eq!(
            named_offsets(&config, "log"),
            [120],
            "dispatched={dispatched}"
        );
        let chain = crate::segment_chain::read_chain(&directory)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(partition.chain_trim_point(), Some(119));
        assert_eq!(chain.trim_point(), Some(119));
        assert_eq!(Box::pin(recovered_bounds(&config)).await, [(120, 121)]);
        assert_eq!(
            stats(&partition),
            (3, 7, live_bytes + blocked_bytes.iter().sum::<u64>()),
            "only the fully cleaned segment is accounted"
        );
        let retired_before_retry = retired(&partition);
        assert_eq!(
            retired_before_retry
                .iter()
                .map(|(start, segment)| (*start, segment.end_offset))
                .collect::<Vec<_>>(),
            [(0, 2), (40, 41), (80, 81)]
        );

        for (position, path) in [index, anchor].into_iter().enumerate() {
            std::fs::remove_dir(&path).unwrap();
            std::fs::write(&path, b"obsolete sidecar").unwrap();
            let deadline = partition.retention_retry_deadline().unwrap();
            let clock = partition.consensus.tick_clock();
            while clock.now() < deadline {
                clock.advance();
            }
            if dispatched {
                Box::pin(settle_partition_io(&mut partition, &config)).await;
            } else {
                let removal = Box::pin(partition.remove_sealed_segments_up_to(81)).await;
                assert_eq!((removal.segments, removal.messages), (1, [3, 2][position]));
            }
            assert!(!Path::new(&path).exists());
            assert_eq!(
                stats(&partition),
                if position == 0 {
                    (2, 4, live_bytes + blocked_bytes[1])
                } else {
                    (1, 2, live_bytes)
                }
            );
            assert_eq!(retired(&partition), retired_before_retry);
        }
        assert!(partition.retention_retry_deadline().is_none());
        assert_eq!(
            crate::segment_chain::read_chain(&directory).await.unwrap(),
            Some(chain),
            "sidecar retries must not append another trim"
        );
    }
}

#[cfg(unix)]
const BLOCKED_SIDECAR_SEGMENTS: usize = 19;

#[cfg(unix)]
fn blocked_sidecar_batches() -> Vec<Vec<u8>> {
    // One healthy sealed segment and an active tail follow the failed ones.
    (0..=BLOCKED_SIDECAR_SEGMENTS as u64 + 1)
        .map(|index| origin_batch(index * 40, 2))
        .collect()
}

#[cfg(unix)]
async fn retire_with_blocked_sidecars(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
) -> Vec<String> {
    let dir = config.get_partition_path(1, 1, 0);
    let blocked: Vec<_> = (0..BLOCKED_SIDECAR_SEGMENTS as u64)
        .flat_map(|index| {
            let start = index * 40;
            [
                config.get_index_path(1, 1, 0, start),
                crate::segment_anchor::anchor_path(&dir, start),
            ]
        })
        .collect();
    for path in &blocked {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => panic!("preparing blocked sidecar {path}: {error}"),
        }
        std::fs::create_dir(path).unwrap();
    }
    let through = BLOCKED_SIDECAR_SEGMENTS as u64 * 40 + 1;
    for _ in 0..2 {
        Box::pin(receiver.remove_sealed_segments_up_to(through)).await;
        if receiver.has_io_dispatcher() {
            Box::pin(settle_partition_io(receiver, config)).await;
        }
    }
    assert_eq!(named_offsets(config, "log"), [through + 39]);
    assert!(receiver.pending_retention_start().is_none());
    assert_eq!(
        receiver.maintenance.removing_sidecars.len(),
        BLOCKED_SIDECAR_SEGMENTS
    );
    for path in &blocked {
        std::fs::remove_dir(path).unwrap();
        std::fs::write(path, b"obsolete sidecar").unwrap();
    }
    blocked
}

#[cfg(unix)]
#[compio::test]
async fn given_pending_sidecars_when_restarting_should_sweep_them() {
    for tiered in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
        if tiered {
            Box::pin(receiver.open_segment_chain(super::segment_chain::PREFIX))
                .await
                .unwrap();
        }
        Box::pin(commit_linked(
            &mut receiver,
            &config,
            &blocked_sidecar_batches(),
        ))
        .await;
        if !tiered {
            receiver.io_notifier.borrow_mut().take();
        }
        let blocked = Box::pin(retire_with_blocked_sidecars(&mut receiver, &config)).await;
        drop(receiver);

        let tail = (BLOCKED_SIDECAR_SEGMENTS as u64 + 1) * 40;
        if tiered {
            // Without the chain, the same names could belong to remote
            // segments. Do not delete that evidence from an incomplete view.
            let dir = config.get_partition_path(1, 1, 0);
            let chain = crate::segment_chain::chain_path(&dir);
            let saved = root.path().join("saved-chain");
            std::fs::rename(&chain, &saved).unwrap();
            let recovered = crate::segment_recovery::load_tiered_segments(
                &config,
                IggyNamespace::new(1, 1, 0),
                IggyByteSize::from(16 * 1024 * 1024_u64),
                false,
                &PartitionStats::default(),
                None,
            )
            .await
            .unwrap();
            assert_eq!(recovered.stems_without_log.len(), BLOCKED_SIDECAR_SEGMENTS);
            assert!(blocked.iter().all(|path| Path::new(path).exists()));
            drop(recovered);
            std::fs::rename(saved, chain).unwrap();
        }
        assert_eq!(
            Box::pin(recovered_bounds(&config)).await,
            [(tail, tail + 1)]
        );
        assert!(blocked.iter().all(|path| !Path::new(path).exists()));
    }
}

#[cfg(unix)]
#[compio::test]
async fn given_a_deferred_retired_anchor_when_an_isolated_install_reuses_its_name_should_remove_it()
{
    let batches = blocked_sidecar_batches();
    let (_origin, offer) = Box::pin(offer_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(&mut receiver, &config, &batches)).await;
    receiver.io_notifier.borrow_mut().take();
    let blocked = Box::pin(retire_with_blocked_sidecars(&mut receiver, &config)).await;
    let dir = config.get_partition_path(1, 1, 0);
    let last_blocked_start = (BLOCKED_SIDECAR_SEGMENTS as u64 - 1) * 40;
    let anchor = crate::segment_anchor::anchor_path(&dir, last_blocked_start);
    let index = config.get_index_path(1, 1, 0, last_blocked_start);
    assert!(Path::new(&anchor).exists());
    let deadline = receiver.retention_retry_deadline().unwrap();

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;
    assert!(!Path::new(&anchor).exists());
    assert!(
        blocked
            .iter()
            .filter(|path| path.ends_with(crate::segment_anchor::ANCHOR_SUFFIX))
            .all(|path| !Path::new(path).exists())
    );
    let clock = receiver.consensus.tick_clock();
    while clock.now() <= deadline {
        clock.advance();
    }
    assert_eq!(
        receiver.remove_sealed_segments_up_to(0).await,
        crate::SegmentRemoval::default()
    );
    assert!(receiver.retention_retry_deadline().is_none());
    assert_ne!(std::fs::read(index).unwrap(), b"obsolete sidecar");
    assert_eq!(
        segment_file_bytes(Path::new(&dir)),
        offered_segment_bytes(&offer)
    );
    drop(receiver);
    assert_eq!(
        Box::pin(recovered_bounds(&config)).await,
        (0..batches.len() as u64)
            .map(|index| (index * 40, index * 40 + 1))
            .collect::<Vec<_>>()
    );
}

#[cfg(unix)]
#[compio::test]
async fn given_blocked_old_sidecars_when_a_disjoint_install_succeeds_should_retry_them_online() {
    Box::pin(install_with_blocked_sidecars(false, false)).await;
}

#[cfg(unix)]
#[compio::test]
async fn given_an_undeletable_matching_anchor_should_refuse_swap_but_converge() {
    Box::pin(install_with_blocked_sidecars(true, false)).await;
}

#[cfg(unix)]
#[compio::test]
async fn given_an_undeletable_convergence_anchor_should_not_plant_at_its_name() {
    Box::pin(install_with_blocked_sidecars(true, true)).await;
}

#[cfg(unix)]
async fn install_with_blocked_sidecars(matching: bool, block_fallback: bool) {
    let batches = blocked_sidecar_batches();
    let (_origin, offer) = Box::pin(offer_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(&mut receiver, &config, &batches)).await;
    receiver.io_notifier.borrow_mut().take();
    Box::pin(retire_with_blocked_sidecars(&mut receiver, &config)).await;

    // Block a deferred anchor without relying on file permissions. The
    // successful install reuses the next segment's name, not this one.
    let dir = config.get_partition_path(1, 1, 0);
    let first = BLOCKED_SIDECAR_SEGMENTS - 1;
    let start = (if matching { first } else { first - 1 }) as u64 * 40;
    let anchor = crate::segment_anchor::anchor_path(&dir, start);
    std::fs::remove_file(&anchor).unwrap();
    std::fs::create_dir(&anchor).unwrap();
    let unrelated_index = config.get_index_path(1, 1, 0, 0);
    std::fs::remove_file(&unrelated_index).unwrap();
    std::fs::create_dir(&unrelated_index).unwrap();
    let frontier = (batches.len() as u64 - 1) * 40 + 2;
    if block_fallback {
        std::fs::create_dir(crate::segment_anchor::anchor_path(&dir, frontier)).unwrap();
    }

    let expected = offered_segment_bytes(&offer);
    let mut staged = Vec::new();
    for (source, bytes) in offer.segments.iter().zip(&expected).skip(first) {
        staged.push(
            receiver
                .spill_transfer_segment(&source.entry, bytes.clone(), None)
                .await
                .unwrap(),
        );
    }
    let result = Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
    ))
    .await;
    assert!(Path::new(&anchor).is_dir());
    if block_fallback {
        assert!(matches!(
            result,
            Err(
                crate::state_transfer::PartitionInstallError::ConvergeFailed {
                    source: IggyError::CannotDeleteFile,
                    ..
                }
            )
        ));
        assert_eq!(named_offsets(&config, "log"), [] as [u64; 0]);
        assert!(receiver.requires_state_transfer());
    } else if matching {
        assert!(
            matches!(
                result,
                Err(crate::state_transfer::PartitionInstallError::SwapIo { .. })
            ),
            "the matching anchor must stop the swap, but not the disjoint fallback: {result:?}"
        );
        assert_eq!(receiver.log.active_segment().start_offset, frontier);
        assert_eq!(named_offsets(&config, "log"), [frontier]);
        Box::pin(retention_sidecars::check_installed_sidecar_retries(
            &mut receiver,
            &config,
            [&anchor, &unrelated_index],
            frontier,
        ))
        .await;
    } else {
        result.unwrap();
        assert_eq!(segment_file_bytes(Path::new(&dir)), expected[first..]);
        Box::pin(retention_sidecars::check_installed_sidecar_retries(
            &mut receiver,
            &config,
            [&anchor, &unrelated_index],
            first as u64 * 40,
        ))
        .await;
        drop(receiver);
        assert_eq!(
            Box::pin(recovered_bounds(&config)).await,
            (first as u64..batches.len() as u64)
                .map(|index| (index * 40, index * 40 + 1))
                .collect::<Vec<_>>()
        );
    }
}

#[cfg(unix)]
#[compio::test]
async fn given_a_disjoint_blocked_live_index_when_installing_should_remove_the_old_log() {
    Box::pin(install_with_blocked_old_index(false)).await;
}

#[cfg(unix)]
#[compio::test]
async fn given_a_disjoint_blocked_pending_index_when_installing_should_remove_the_pending_log() {
    Box::pin(install_with_blocked_old_index(true)).await;
}

#[cfg(unix)]
async fn install_with_blocked_old_index(pending: bool) {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let (_origin, offer) = Box::pin(offer_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = if pending {
        let (config, receiver, log, saved) =
            Box::pin(blocked_retired_log(root.path(), &batches)).await;
        std::fs::remove_dir(&log).unwrap();
        std::fs::rename(saved, log).unwrap();
        (config, receiver)
    } else {
        let (config, receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
        let mut receiver = Box::new(receiver);
        Box::pin(commit_linked(&mut receiver, &config, &batches)).await;
        (config, receiver)
    };
    receiver.io_notifier.borrow_mut().take();
    let log = config.get_messages_path(1, 1, 0, 0);
    let index = config.get_index_path(1, 1, 0, 0);
    assert!(Path::new(&log).is_file());
    assert_eq!(receiver.pending_retention_start(), pending.then_some(0));
    std::fs::remove_file(&index).unwrap();
    std::fs::create_dir(&index).unwrap();
    let source = &offer.segments[1];
    let bytes = offered_segment_bytes(&offer).remove(1);
    let staged = receiver
        .spill_transfer_segment(&source.entry, bytes.clone(), None)
        .await
        .unwrap();

    Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        vec![staged],
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    assert!(!Path::new(&log).exists());
    assert!(
        Path::new(&index).is_dir(),
        "disjoint sidecar stays for boot"
    );
    assert_eq!(receiver.pending_retention_start(), None);
    assert!(!receiver.has_install_removals());
    assert_eq!(
        std::fs::read(config.get_messages_path(1, 1, 0, 40)).unwrap(),
        bytes
    );
    drop(receiver);
    assert_eq!(Box::pin(recovered_bounds(&config)).await, [(40, 41)]);
}

#[cfg(unix)]
#[compio::test]
async fn given_an_older_sidecar_due_during_log_backoff_when_retried_should_preserve_log_order() {
    for (dispatched, log_also_due) in [(false, false), (false, true), (true, false), (true, true)] {
        let root = tempfile::tempdir().unwrap();
        let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
        Box::pin(commit_linked(
            &mut partition,
            &config,
            &[
                origin_batch(0, 3),
                origin_batch(40, 2),
                origin_batch(80, 2),
                origin_batch(120, 2),
            ],
        ))
        .await;
        let index = config.get_index_path(1, 1, 0, 0);
        let failed_log = config.get_messages_path(1, 1, 0, 40);
        let saved = root.path().join("failed-log");
        std::fs::remove_file(&index).unwrap();
        std::fs::create_dir(&index).unwrap();
        std::fs::rename(&failed_log, &saved).unwrap();
        std::fs::create_dir(&failed_log).unwrap();
        if !dispatched {
            partition.io_notifier.borrow_mut().take();
        }

        Box::pin(partition.remove_sealed_segments_up_to(2)).await;
        if dispatched {
            Box::pin(settle_partition_io(&mut partition, &config)).await;
        }
        let sidecar_deadline = partition.retention_retry_deadline().unwrap();
        let clock = partition.consensus.tick_clock();
        clock.advance();
        Box::pin(partition.remove_sealed_segments_up_to(81)).await;
        if dispatched {
            Box::pin(settle_partition_io(&mut partition, &config)).await;
        }
        let counts = |partition: &IggyPartition<IggyMessageBus>| {
            (
                partition.stats.segments_count_inconsistent(),
                partition.stats.messages_count_inconsistent(),
            )
        };
        assert_eq!(counts(&partition), (4, 9));
        assert_eq!(named_offsets(&config, "log"), [40, 80, 120]);
        assert_eq!(partition.pending_retention_start(), Some(40));
        assert_eq!(partition.retention_retry_deadline(), Some(sidecar_deadline));
        std::fs::remove_dir(&index).unwrap();
        std::fs::write(&index, []).unwrap();
        while clock.now() < sidecar_deadline + u64::from(log_also_due) {
            clock.advance();
        }
        if dispatched {
            let crate::PartitionIoStep::Ready(plan) = partition.resume_io(&config).await else {
                panic!("the older sidecar should have a turn");
            };
            assert_eq!(
                plan.continuation,
                crate::PartitionIoContinuation::RetentionSidecars
            );
            execute_partition_io_plan(&mut partition, &config, plan).await;
            Box::pin(settle_partition_io(&mut partition, &config)).await;
        } else {
            Box::pin(partition.remove_sealed_segments_up_to(81)).await;
        }
        assert!(!Path::new(&index).exists(), "dispatched={dispatched}");
        assert!(Path::new(&failed_log).is_dir());
        assert_eq!(partition.pending_retention_start(), Some(40));
        assert_eq!(counts(&partition), (3, 6));
        assert_eq!(named_offsets(&config, "log"), [40, 80, 120]);

        std::fs::remove_dir(&failed_log).unwrap();
        std::fs::rename(saved, &failed_log).unwrap();
        while clock.now() < partition.retention_retry_deadline().unwrap() {
            clock.advance();
        }
        Box::pin(partition.remove_sealed_segments_up_to(81)).await;
        if dispatched {
            Box::pin(settle_partition_io(&mut partition, &config)).await;
        }
        assert_eq!(counts(&partition), (1, 2));
        assert_eq!(named_offsets(&config, "log"), [120]);
    }
}

#[cfg(unix)]
#[compio::test]
async fn given_a_failed_retired_log_unlink_when_an_isolated_install_is_cancelled_should_retry_before_restart()
 {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let origin_root = tempfile::tempdir().unwrap();
    let (origin_config, mut origin) = Box::pin(linked_primary_on_disk(origin_root.path())).await;
    Box::pin(commit_linked(&mut origin, &origin_config, &batches)).await;
    Box::pin(origin.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut origin, &origin_config)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offer.segments[0].entry.frontier, 40);

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver, log, saved) =
        Box::pin(blocked_retired_log(root.path(), &batches)).await;
    assert!(receiver.persistence.is_none());
    assert!(receiver.superblock.is_none());

    let staged = receiver
        .spill_transfer_segment(
            &offer.segments[0].entry,
            offered_segment_bytes(&offer).remove(0),
            None,
        )
        .await
        .unwrap();
    receiver.io_notifier.borrow_mut().take();
    let first_staged = staged.clone();
    let first_offer = Rc::clone(&offer);
    let (config, mut receiver) = compio::runtime::spawn(Box::pin(async move {
        let mut install = Box::pin(receiver.install_state_transfer(
            &config,
            first_offer.commit_op,
            vec![first_staged],
            &first_offer.offsets.1,
        ));
        // With no offsets to stage, WAL or superblock, the first await is the
        // unlink of the blocked log. Wait for that I/O to wake this task,
        // then drop the install without polling it again.
        let mut first_poll = true;
        std::future::poll_fn(|cx| {
            if std::mem::take(&mut first_poll) {
                assert!(install.as_mut().poll(cx).is_pending());
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        drop(install);
        (config, receiver)
    }))
    .await
    .unwrap();
    std::fs::remove_dir(&log).unwrap();
    std::fs::rename(&saved, &log).unwrap();

    Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        vec![staged],
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    assert_eq!(segment_bounds(&receiver), [(40, 41, false)]);
    assert_eq!(receiver.stats.segments_count_inconsistent(), 1);
    assert_eq!(receiver.stats.messages_count_inconsistent(), 2);
    assert_eq!(named_offsets(&config, "log"), [40]);
    assert_eq!(named_offsets(&config, "index"), [40]);
    drop(receiver);
    assert_eq!(Box::pin(recovered_bounds(&config)).await, [(40, 41)]);
}

#[cfg(unix)]
#[compio::test]
async fn given_a_cancelled_destructive_install_when_retry_staging_fails_should_converge() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(&mut receiver, &config, &[origin_batch(0, 3)])).await;
    receiver.io_notifier.borrow_mut().take();
    let offsets = crate::state_transfer::ConsumerOffsetsWire {
        next_offset: 3,
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        ..Default::default()
    };
    let commit_op = receiver.consensus.commit_min();
    let dir = config.get_partition_path(1, 1, 0);
    let (started, release, finished) =
        crate::io::test_file_op::hold(crate::segment_chain::chain_path(&dir), 0);
    let wire = offsets.encode();
    let mut first =
        Box::pin(receiver.install_state_transfer(&config, commit_op, Vec::new(), &wire));
    assert!(matches!(
        futures::future::select(started, first.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(first);
    release.send(()).unwrap();
    finished.await.unwrap();
    assert!(
        receiver.log.segments().is_empty(),
        "the first install retired the live log"
    );

    // The retry validates, then its consumer-offset write fails before
    // it can reach the swap. Make the offset directory path a file.
    let offset_dir = receiver
        .consumer_offsets_dir(ConsumerKind::Consumer)
        .unwrap()
        .to_owned();
    std::fs::remove_dir(&offset_dir).unwrap();
    std::fs::write(&offset_dir, []).unwrap();
    let retry_wire = crate::state_transfer::ConsumerOffsetsWire {
        consumers: vec![(7, 1)],
        ..offsets
    }
    .encode();
    let error =
        Box::pin(receiver.install_state_transfer(&config, commit_op, Vec::new(), &retry_wire))
            .await
            .unwrap_err();
    assert!(matches!(
        error,
        crate::state_transfer::PartitionInstallError::ConvergeFailed { .. }
    ));
    assert!(receiver.log.segments().is_empty());
    assert!(receiver.requires_state_transfer());
    assert!(receiver.consensus.is_storage_recovering());

    std::fs::remove_file(&offset_dir).unwrap();
    std::fs::create_dir(&offset_dir).unwrap();
    Box::pin(receiver.install_state_transfer(&config, commit_op, Vec::new(), &wire))
        .await
        .unwrap();
    assert!(!receiver.requires_state_transfer());
    assert_eq!(receiver.log.active_segment().start_offset, 3);
}

#[cfg(unix)]
#[derive(Clone, Copy)]
enum HeldUnlinkPhase {
    LiveInstall { reject_retry: bool },
    InstallConvergence { keep_obstruction: bool },
    RetentionLog,
    RetentionSidecarRetry,
    RetentionTrim,
}

#[cfg(unix)]
#[compio::test]
async fn given_a_cancelled_live_unlink_when_retrying_should_wait_and_reuse_its_repair_floor() {
    Box::pin(reinstall_after_held_unlink(HeldUnlinkPhase::LiveInstall {
        reject_retry: false,
    }))
    .await;
}

#[cfg(unix)]
#[compio::test]
async fn given_a_cancelled_live_unlink_when_retry_validation_fails_should_keep_the_old_install() {
    Box::pin(reinstall_after_held_unlink(HeldUnlinkPhase::LiveInstall {
        reject_retry: true,
    }))
    .await;
}

#[cfg(unix)]
#[compio::test]
async fn given_a_cancelled_wal_install_when_retried_should_reuse_the_rollback_backup() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_backup(root.path())).await;
    let old = Box::pin(origin_of(&[origin_batch(0, 2)])).await;
    Box::pin(commit_replicated_through(&mut receiver, &old, &config, 1)).await;
    Box::pin(checkpoint(&mut receiver, &config)).await;
    let log = config.get_messages_path(1, 1, 0, 0);
    let original = std::fs::read(&log).unwrap();
    let directory = config.get_partition_path(1, 1, 0);
    let backup = Path::new(&directory).join(".install-backup");
    let superblock = journal::superblock::PingPongSuperblock::open(Path::new(&directory))
        .await
        .unwrap();
    receiver.set_superblock(Rc::new(superblock), None);

    let (_donor, offer) = Box::pin(offer_of(&[origin_batch(0, 3), origin_batch(40, 2)])).await;
    let expected = offered_segment_bytes(&offer);
    assert_ne!(original, expected[0]);
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &offer, &expected)).await;
    let (started, release, finished) = crate::io::test_file_op::hold(log.clone(), 0);
    let mut first = Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        staged.clone(),
        &offer.offsets.1,
    ));
    assert!(matches!(
        futures::future::select(started, first.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(first);
    assert_eq!(
        std::fs::read(backup.join("00000000000000000000.log")).unwrap(),
        original
    );
    release.send(()).unwrap();
    finished.await.unwrap();

    let mut stale = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    let durable = stale.next_offset;
    assert_eq!(receiver.durable_offset_frontier.get(), durable);
    stale.next_offset -= 1;
    let stale_bytes = stale.encode();
    let result = Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        Vec::new(),
        &stale_bytes,
    ))
    .await;
    assert!(matches!(
        result,
        Err(PartitionInstallError::OfferRewindsDurableData {
            offer_next_offset,
            local_next_offset,
        }) if offer_next_offset == stale.next_offset && local_next_offset == durable
    ));
    assert_eq!(
        std::fs::read(backup.join("00000000000000000000.log")).unwrap(),
        original
    );

    Box::pin(receiver.install_state_transfer(&config, offer.commit_op, staged, &offer.offsets.1))
        .await
        .unwrap();
    assert!(!backup.exists());
    assert!(receiver.fatal().is_none());
    drop(receiver);
    let mut recovered = Box::pin(reboot(&config)).await;
    assert_eq!(
        poll_from(&mut recovered, PollingStrategy::offset(0)).await,
        (Some(41), 5)
    );
}

#[cfg(unix)]
#[compio::test]
async fn given_a_cancelled_swap_after_journal_clear_when_commits_rewind_should_keep_the_wal() {
    let donor_root = tempfile::tempdir().unwrap();
    let ([send_prepare, offset_prepare], [older, latest]) =
        Box::pin(offset_rewind_offers(donor_root.path())).await;

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_backup(root.path())).await;
    Box::pin(receiver.on_replicate(send_prepare)).await;
    Box::pin(commit_held_through(&mut receiver, &config, 1)).await;
    Box::pin(receiver.on_replicate(offset_prepare)).await;
    receiver.start_persistence();
    let persistence = Rc::clone(receiver.persistence.as_ref().unwrap());
    persistence.drain().await.unwrap();
    assert_eq!(persistence.head(), 2);
    assert!(receiver.log.journal().inner.holds_op_in(2..=2));
    assert_eq!(receiver.consensus.commit_min(), 1);

    let (obsolete_offset, offset_dir) = persist_obsolete_install_offset(&receiver).await;
    let bytes = offered_segment_bytes(&latest);
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &latest, &bytes)).await;
    receiver
        .queue_state_transfer_install(latest.commit_op, staged.clone(), &latest.offsets.1, 0)
        .unwrap();
    Box::pin(cancel_after_offset_unlink(
        &mut receiver,
        &config,
        &obsolete_offset,
    ))
    .await;
    assert_eq!(persistence.head(), 2);
    assert_eq!(receiver.consensus.commit_min(), 1);
    assert!(!receiver.log.journal().inner.holds_op_in(2..=2));

    let result = Box::pin(receiver.install_state_transfer(
        &config,
        older.commit_op,
        Vec::new(),
        &older.offsets.1,
    ))
    .await;
    assert!(
        matches!(
            result,
            Err(PartitionInstallError::OfferErasesHeldOps {
                commit_op: 1,
                held_max: 2,
            })
        ),
        "{result:?}"
    );
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &latest, &bytes)).await;
    let (started, release, finished) = crate::io::test_file_op::hold(offset_dir, 0);
    let mut retry = Box::pin(receiver.install_state_transfer(
        &config,
        latest.commit_op,
        staged,
        &latest.offsets.1,
    ));
    assert!(
        matches!(
            futures::future::select(started, retry.as_mut()).await,
            futures::future::Either::Left((Ok(()), _))
        ),
        "the retry published before syncing the previous attempt's offset unlink"
    );
    let backup = Path::new(&config.get_partition_path(1, 1, 0)).join(".install-backup");
    assert!(
        backup.exists(),
        "the directory sync still owns the rollback point"
    );
    release.send(()).unwrap();
    finished.await.unwrap();
    retry.await.unwrap();
    assert!(!backup.exists());
    let offset_path = receiver
        .persisted_offset_path(ConsumerKind::Consumer, 7)
        .unwrap();
    drop(persistence);
    drop(receiver);
    let recovered = Box::pin(reboot(&config)).await;
    assert_eq!(recovered.consensus.commit_min(), 2);
    assert_eq!(
        std::fs::read(offset_path).unwrap(),
        crate::offset_storage::encode_offset_record(1)
    );
}

#[cfg(unix)]
#[compio::test]
async fn given_a_cancelled_install_without_wal_when_the_same_op_rewinds_offsets_should_refuse_it() {
    let (_donor, offer) = Box::pin(offer_of(&[origin_batch(40, 2)])).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    receiver.io_notifier.borrow_mut().take();
    let directory = config.get_partition_path(1, 1, 0);
    let superblock = Rc::new(
        PingPongSuperblock::open(Path::new(&directory))
            .await
            .unwrap(),
    );
    receiver.set_superblock(Rc::clone(&superblock), None);
    assert!(receiver.persistence.is_none());
    let mut stale = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    let frontier = stale.next_offset;
    assert_eq!(frontier, 42);
    assert_eq!(receiver.offset_frontier(), 0);

    let bytes = offered_segment_bytes(&offer);
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &offer, &bytes)).await;
    let log = config.get_messages_path(1, 1, 0, 0);
    let (started, release, finished) = crate::io::test_file_op::hold(log, 0);
    let mut first = Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
    ));
    assert!(matches!(
        futures::future::select(started, first.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(first);
    release.send(()).unwrap();
    finished.await.unwrap();
    assert_eq!(receiver.durable_offset_frontier.get(), frontier);
    assert_eq!(receiver.offset_frontier(), 0);
    assert!(!Path::new(&directory).join(".install-backup").exists());

    stale.next_offset -= 1;
    let result = Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        Vec::new(),
        &stale.encode(),
    ))
    .await;
    assert!(
        matches!(
            result,
            Err(PartitionInstallError::OfferRewindsDurableData {
                offer_next_offset,
                local_next_offset,
            }) if offer_next_offset == stale.next_offset && local_next_offset == frontier
        ),
        "{result:?}"
    );
    let from_disk = PingPongSuperblock::open(Path::new(&directory))
        .await
        .unwrap();
    let SuperblockContents::Present(bytes_on_disk) = from_disk.read_latest().await.unwrap() else {
        panic!("the first install must have persisted its frontier");
    };
    let record = consensus::VsrState::try_from(bytes_on_disk.as_slice()).unwrap();
    assert_eq!(record.offset_frontier, frontier);
    assert_eq!(receiver.offset_frontier(), 0);

    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &offer, &bytes)).await;
    Box::pin(receiver.install_state_transfer(&config, offer.commit_op, staged, &offer.offsets.1))
        .await
        .unwrap();
    assert_eq!(receiver.offset_frontier(), frontier);
}

#[cfg(unix)]
#[compio::test]
async fn given_a_cancelled_install_without_wal_when_commits_rewind_should_keep_the_acknowledged_offset()
 {
    let donor_root = tempfile::tempdir().unwrap();
    let ([send_prepare, offset_prepare], [older, latest]) =
        Box::pin(offset_rewind_offers(donor_root.path())).await;

    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(no_wal_backup_with_acked_offset(
        root.path(),
        send_prepare,
        offset_prepare,
    ))
    .await;
    let directory = config.get_partition_path(1, 1, 0);

    let (obsolete, _) = persist_obsolete_install_offset(&receiver).await;
    let bytes = offered_segment_bytes(&latest);
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &latest, &bytes)).await;
    receiver
        .queue_state_transfer_install(latest.commit_op, staged, &latest.offsets.1, 0)
        .unwrap();
    Box::pin(cancel_after_offset_unlink(
        &mut receiver,
        &config,
        &obsolete,
    ))
    .await;
    assert!(!receiver.log.journal().inner.holds_op(2));
    assert_eq!(receiver.consensus.commit_min(), 1);
    assert!(!Path::new(&directory).join(".install-backup").exists());

    let older_bytes = offered_segment_bytes(&older);
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &older, &older_bytes)).await;
    let result = Box::pin(receiver.install_state_transfer(
        &config,
        older.commit_op,
        staged,
        &older.offsets.1,
    ))
    .await;
    assert!(
        matches!(
            result,
            Err(PartitionInstallError::OfferErasesHeldOps {
                commit_op: 1,
                held_max: 2
            })
        ),
        "{result:?}"
    );

    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &latest, &bytes)).await;
    Box::pin(receiver.install_state_transfer(&config, latest.commit_op, staged, &latest.offsets.1))
        .await
        .unwrap();
    assert_eq!(receiver.consensus.commit_min(), 2);
    let offset = receiver
        .persisted_offset_path(ConsumerKind::Consumer, 7)
        .unwrap();
    drop(receiver);
    assert_eq!(
        std::fs::read(offset).unwrap(),
        crate::offset_storage::encode_offset_record(1)
    );
}

#[cfg(unix)]
#[compio::test]
async fn given_failed_convergence_when_a_retry_erases_an_acked_op_should_refuse_it() {
    let donor_root = tempfile::tempdir().unwrap();
    let ([send_prepare, offset_prepare], [older, latest]) =
        Box::pin(offset_rewind_offers(donor_root.path())).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(no_wal_backup_with_acked_offset(
        root.path(),
        send_prepare,
        offset_prepare,
    ))
    .await;
    // Block deletion of the live log in both swap and convergence. The
    // failed offer names an op beyond the one this replica acknowledged.
    let log = config.get_messages_path(1, 1, 0, 0);
    std::fs::remove_file(&log).unwrap();
    std::fs::create_dir(&log).unwrap();
    let failed_wire = ConsumerOffsetsWire {
        next_offset: receiver.offset_frontier(),
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        ..Default::default()
    };
    let result = Box::pin(receiver.install_state_transfer(
        &config,
        latest.commit_op + 1,
        Vec::new(),
        &failed_wire.encode(),
    ))
    .await;
    assert!(
        matches!(result, Err(PartitionInstallError::ConvergeFailed { .. })),
        "{result:?}"
    );
    assert!(receiver.transition.is_none());
    assert!(receiver.log.journal().inner.repair_entry(2).is_some());
    assert_eq!(receiver.consensus.commit_min(), 1);
    assert_eq!(receiver.discarded_install_op_floor(), 0);
    std::fs::remove_dir(&log).unwrap();

    let bytes = offered_segment_bytes(&older);
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &older, &bytes)).await;
    let result = Box::pin(receiver.install_state_transfer(
        &config,
        older.commit_op,
        staged,
        &older.offsets.1,
    ))
    .await;
    assert!(
        matches!(
            result,
            Err(PartitionInstallError::OfferErasesHeldOps {
                commit_op: 1,
                held_max: 2,
            })
        ),
        "{result:?}"
    );
    let bytes = offered_segment_bytes(&latest);
    let staged = Box::pin(stage_held_unlink_offer(&mut receiver, &latest, &bytes)).await;
    Box::pin(receiver.install_state_transfer(&config, latest.commit_op, staged, &latest.offsets.1))
        .await
        .unwrap();
    assert_eq!(receiver.consensus.commit_min(), 2);
    assert_eq!(receiver.discarded_install_op_floor(), 0);
}

#[cfg(unix)]
async fn no_wal_backup_with_acked_offset(
    root: &Path,
    send_prepare: Message<PrepareHeader>,
    offset_prepare: Message<PrepareHeader>,
) -> (PartitionsConfig, IggyPartition<RecordingBus>) {
    let mut config = repair_config();
    config.path_layout.streams_root = root.to_string_lossy().into_owned();
    let directory = config.get_partition_path(1, 1, 0);
    let (mut receiver, _) = recording_partition_at(1, 3);
    receiver.set_runtime_options(TopicRuntimeOptions {
        durability: Replicated,
        consumer_offset_durability: Replicated,
        ..Default::default()
    });
    receiver.set_linked(true);
    set_offset_dirs_under(&mut receiver, Path::new(&directory));
    receiver.set_partition_dir(directory);
    receiver.log.retire_front().unwrap();
    receiver.install_empty_segment(&config, 0).await.unwrap();
    Box::pin(receiver.on_replicate(send_prepare)).await;
    receiver.consensus.advance_commit_max(1);
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    Box::pin(receiver.on_replicate(offset_prepare)).await;
    let bus = receiver.consensus.message_bus();
    assert!(bus.sent_to_replicas.borrow().iter().any(|(_, frame)| {
        bytemuck::checked::try_from_bytes::<PrepareOkHeader>(frame.as_slice())
            .is_ok_and(|header| header.command == Command::PrepareOk && header.op == 2)
    }));
    assert!(receiver.persistence.is_none());
    assert_eq!(receiver.acknowledged_op.get(), 2);
    assert_eq!(receiver.consensus.commit_min(), 1);
    assert!(receiver.log.journal().inner.holds_op(2));
    (config, receiver)
}

#[cfg(unix)]
async fn offset_rewind_offers(
    root: &Path,
) -> (
    [Message<PrepareHeader>; 2],
    [Rc<crate::state_transfer::PartitionStateTransferOffer>; 2],
) {
    let (config, mut donor) = Box::pin(linked_primary_on_disk(root)).await;
    Box::pin(commit_linked(&mut donor, &config, &[origin_batch(0, 2)])).await;
    let send = retained_prepare(&donor, 1);
    let older = Box::pin(serve_offer(&mut donor)).await;
    let request = store_offset_request(42, 1, ConsumerKind::Consumer, 7, 1, AckLevel::Quorum);
    Box::pin(donor.on_request(request, None)).await;
    let offset = retained_prepare(&donor, 2);
    donor.consensus.advance_commit_max(2);
    Box::pin(settle_partition_io(&mut donor, &config)).await;
    let latest = Box::pin(serve_offer(&mut donor)).await;
    assert_eq!((older.commit_op, latest.commit_op), (1, 2));
    assert_eq!(
        ConsumerOffsetsWire::decode(&older.offsets.1)
            .unwrap()
            .next_offset,
        ConsumerOffsetsWire::decode(&latest.offsets.1)
            .unwrap()
            .next_offset
    );
    ([send, offset], [older, latest])
}

#[cfg(unix)]
async fn persist_obsolete_install_offset(
    receiver: &IggyPartition<RecordingBus>,
) -> (String, String) {
    let kind = ConsumerKind::ExternalGroup;
    let obsolete = PendingConsumerOffsetCommit::upsert(kind, 99, 1);
    Box::pin(receiver.persist_consumer_offset_commit(obsolete))
        .await
        .unwrap();
    receiver.apply_consumer_offset_commit(obsolete);
    let path = receiver.persisted_offset_path(kind, 99).unwrap();
    assert!(Path::new(&path).exists());
    (
        path,
        receiver.consumer_offsets_dir(kind).unwrap().to_owned(),
    )
}

#[cfg(unix)]
async fn cancel_after_offset_unlink(
    receiver: &mut IggyPartition<RecordingBus>,
    config: &PartitionsConfig,
    obsolete: &str,
) {
    for _ in 0..64 {
        match Box::pin(receiver.drive_install_io()).await {
            PartitionIoStep::Ready(_) => {
                let job = receiver
                    .capture_install_io::<PingPongSuperblock>(config)
                    .unwrap();
                receiver.accept_install_io(Box::pin(job.execute()).await);
            }
            PartitionIoStep::Progress => {}
            PartitionIoStep::Pending => compio::time::sleep(Duration::from_millis(1)).await,
            PartitionIoStep::InstallFinished { outcome, .. } => {
                panic!("install completed before the offset unlink: {outcome:?}");
            }
            PartitionIoStep::WireActions(_)
            | PartitionIoStep::Transition(_)
            | PartitionIoStep::PrimaryTransfer(_)
            | PartitionIoStep::ViewApplied { .. }
            | PartitionIoStep::QuarantineFinished(_)
            | PartitionIoStep::TransferReady => panic!("unexpected step before the offset unlink"),
        }
        if !Path::new(obsolete).exists() {
            return;
        }
    }
    panic!("install did not unlink the obsolete offset");
}

#[cfg(unix)]
async fn stage_held_unlink_offer<B: MessageBus>(
    receiver: &mut IggyPartition<B>,
    offer: &crate::state_transfer::PartitionStateTransferOffer,
    expected: &[Vec<u8>],
) -> Vec<crate::state_transfer::StagedSegmentMeta> {
    let mut staged = Vec::new();
    for (source, bytes) in offer.segments.iter().zip(expected.iter()) {
        staged.push(
            receiver
                .spill_transfer_segment(&source.entry, bytes.clone(), None)
                .await
                .unwrap(),
        );
    }
    staged
}

#[cfg(unix)]
async fn prepare_held_sidecar_retry(
    receiver: &mut IggyPartition<IggyMessageBus>,
    through: u64,
    log: &str,
    index: &str,
    saved: &Path,
) {
    std::fs::rename(index, saved).unwrap();
    std::fs::create_dir(index).unwrap();
    assert_eq!(
        receiver
            .remove_sealed_segments_up_to(through)
            .await
            .segments,
        0
    );
    assert!(!Path::new(log).exists());
    let deadline = receiver.retention_retry_deadline().unwrap();
    let clock = receiver.consensus.tick_clock();
    while clock.now() < deadline {
        clock.advance();
    }
    std::fs::remove_dir(index).unwrap();
    std::fs::rename(saved, index).unwrap();
}

#[cfg(unix)]
async fn reach_held_unlink(
    phase: HeldUnlinkPhase,
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    offer: &crate::state_transfer::PartitionStateTransferOffer,
    staged: Vec<crate::state_transfer::StagedSegmentMeta>,
    through: u64,
) {
    match phase {
        HeldUnlinkPhase::LiveInstall { .. } | HeldUnlinkPhase::InstallConvergence { .. } => {
            receiver
                .install_state_transfer(config, offer.commit_op, staged, &offer.offsets.1)
                .await
                .unwrap();
        }
        HeldUnlinkPhase::RetentionLog | HeldUnlinkPhase::RetentionSidecarRetry => {
            receiver.remove_sealed_segments_up_to(through).await;
        }
        HeldUnlinkPhase::RetentionTrim => {
            receiver.settle_retention_trim().await.unwrap();
        }
    }
}

#[cfg(unix)]
fn attach_checkpoint_floor(
    receiver: &mut IggyPartition<IggyMessageBus>,
    offer: &crate::state_transfer::PartitionStateTransferOffer,
) {
    let offsets = ConsumerOffsetsWire::decode(&offer.offsets.1).unwrap();
    let len = offsets.checkpoint_prepare.len();
    assert!(len > 0);
    let floor = RepairFloor::for_prepare(Some(Operation::SendMessages), len, true, 0);
    // Use direct journal accounting without requiring direct file I/O.
    receiver.set_disk_io(DiskIo::Direct);
    receiver
        .io_active
        .install_disk_io
        .set(Some(DiskIo::Buffered));
    receiver
        .log
        .journal()
        .inner
        .attach_ring_budget(
            Rc::new(RepairRingBudget::new(floor.total())),
            receiver.namespace(),
        )
        .unwrap();
}

#[cfg(unix)]
async fn reject_invalid_retry(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
    offer: &crate::state_transfer::PartitionStateTransferOffer,
    staged: &[crate::state_transfer::StagedSegmentMeta],
) {
    let Some(PendingPartitionTransition::Install(previous)) = &receiver.transition else {
        panic!("the cancelled install must own its unlink");
    };
    let previous = std::ptr::from_ref(previous.as_ref());
    let rejected = receiver
        .install_state_transfer_with_chain(
            config,
            offer.commit_op,
            staged.to_vec(),
            &offer.offsets.1,
            Some(&[]),
        )
        .await;
    assert!(matches!(
        rejected,
        Err(PartitionInstallError::ChainUnreadable)
    ));
    assert!(!receiver.inline_install_io_pending());
    assert!(!Path::new(&config.get_messages_path(1, 1, 0, 0)).exists());
    assert!(matches!(
        &receiver.transition,
        Some(PendingPartitionTransition::Install(install))
            if std::ptr::eq(install.as_ref(), previous)
    ));
    // Another reservation that would fit without the old guard must fail.
    assert!(matches!(
        receiver
            .log
            .journal()
            .inner
            .reserve_install_floor(Operation::SendMessages, 1, None),
        Err(PartitionInstallError::RepairFloorFull)
    ));
}

#[cfg(unix)]
async fn held_unlink_receiver(
    root: &Path,
    phase: HeldUnlinkPhase,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root)).await;
    if matches!(phase, HeldUnlinkPhase::RetentionTrim) {
        Box::pin(receiver.open_segment_chain(super::segment_chain::PREFIX))
            .await
            .unwrap();
    }
    Box::pin(commit_linked(
        &mut receiver,
        &config,
        &[origin_batch(0, 2), origin_batch(40, 2)],
    ))
    .await;
    receiver.io_notifier.borrow_mut().take();
    (config, receiver)
}

#[cfg(unix)]
async fn assert_failed_convergence(
    receiver: &mut IggyPartition<IggyMessageBus>,
    config: &PartitionsConfig,
) {
    let result = Box::pin(receiver.install_state_transfer(config, 0, Vec::new(), &[])).await;
    assert!(
        matches!(result, Err(PartitionInstallError::ConvergeFailed { .. })),
        "{result:?}"
    );
    assert!(!receiver.log.has_segments());
}

#[cfg(unix)]
async fn reinstall_after_held_unlink(phase: HeldUnlinkPhase) {
    let converging = matches!(phase, HeldUnlinkPhase::InstallConvergence { .. });
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let (_origin, offer) = Box::pin(offer_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(held_unlink_receiver(root.path(), phase)).await;
    let expected = offered_segment_bytes(&offer);
    let staged = stage_held_unlink_offer(&mut receiver, &offer, &expected).await;
    if matches!(phase, HeldUnlinkPhase::LiveInstall { .. }) {
        attach_checkpoint_floor(&mut receiver, &offer);
    }
    let log = config.get_messages_path(1, 1, 0, 0);
    let index = config.get_index_path(1, 1, 0, 0);
    assert_ne!(std::fs::read(&log).unwrap(), expected[0]);
    let saved = root.path().join("original-log");
    if converging {
        // The first unlink fails on a real directory. Convergence reaches
        // the same name and waits immediately before its syscall.
        std::fs::rename(&log, &saved).unwrap();
        std::fs::create_dir(&log).unwrap();
    }
    let through = receiver.log.segments()[0].end_offset;
    let held_path = if matches!(phase, HeldUnlinkPhase::RetentionSidecarRetry) {
        prepare_held_sidecar_retry(&mut receiver, through, &log, &index, &saved).await;
        index.clone()
    } else {
        log.clone()
    };
    if matches!(phase, HeldUnlinkPhase::RetentionTrim) {
        drop(receiver.capture_segment_removal().unwrap());
        assert!(receiver.retention_trim_pending());
    }
    let (started, release, finished) =
        crate::io::test_file_op::hold(held_path.clone(), usize::from(converging));

    let mut first = Box::pin(reach_held_unlink(
        phase,
        &mut receiver,
        &config,
        &offer,
        staged.clone(),
        through,
    ));
    assert!(matches!(
        futures::future::select(started, first.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(first);

    let rejected =
        receiver.queue_state_transfer_install(offer.commit_op, staged.clone(), &offer.offsets.1, 0);
    assert!(matches!(
        rejected,
        Err(PartitionInstallError::SwapIo { .. })
    ));

    if matches!(
        phase,
        HeldUnlinkPhase::InstallConvergence {
            keep_obstruction: true
        }
    ) {
        release.send(()).unwrap();
        finished.await.unwrap();
        Box::pin(assert_failed_convergence(&mut receiver, &config)).await;
        return;
    }

    if converging {
        std::fs::remove_dir(&log).unwrap();
        std::fs::rename(saved, &log).unwrap();
    }
    let mut retry = Box::pin(async {
        if matches!(phase, HeldUnlinkPhase::LiveInstall { reject_retry: true }) {
            let rejection = reject_invalid_retry(&mut receiver, &config, &offer, &staged);
            Box::pin(rejection).await;
        }
        let staged = if converging {
            stage_held_unlink_offer(&mut receiver, &offer, &expected).await
        } else {
            staged
        };
        receiver
            .install_state_transfer(&config, offer.commit_op, staged, &offer.offsets.1)
            .await
    });
    // Before release, install must not be able to publish the replacement.
    let early = compio::time::timeout(Duration::from_millis(250), retry.as_mut()).await;
    release.send(()).unwrap();
    finished.await.unwrap();
    assert!(
        early.is_err(),
        "retry published before the old unlink completed; replacement {held_path} still exists: {}",
        Path::new(&held_path).exists()
    );
    retry.await.unwrap();
    assert_eq!(std::fs::read(&log).unwrap(), expected[0]);
    assert!(Path::new(&index).exists());
    drop(receiver);
    assert_eq!(
        Box::pin(recovered_bounds(&config)).await,
        [(0, 2), (40, 41)]
    );
}

#[cfg(unix)]
#[compio::test]
async fn given_a_cancelled_rename_when_retry_excludes_its_segment_should_not_recover_it() {
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let (_origin, offer) = Box::pin(offer_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(&mut receiver, &config, &batches)).await;
    receiver.io_notifier.borrow_mut().take();
    let mut staged = Vec::new();
    let bytes = offered_segment_bytes(&offer);
    for (source, body) in offer.segments.iter().zip(bytes.iter()) {
        staged.push(
            receiver
                .spill_transfer_segment(&source.entry, body.clone(), None)
                .await
                .unwrap(),
        );
    }
    let log = config.get_messages_path(1, 1, 0, 0);
    let (started, release, finished) = crate::io::test_file_op::hold(log.clone(), 1);
    let mut first = Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
    ));
    assert!(matches!(
        futures::future::select(started, first.as_mut()).await,
        futures::future::Either::Left((Ok(()), _))
    ));
    drop(first);
    release.send(()).unwrap();
    finished.await.unwrap();
    assert!(Path::new(&log).exists(), "the old rename landed");
    assert!(receiver.log.segments().is_empty(), "it has not been opened");

    let tail = receiver
        .spill_transfer_segment(&offer.segments[1].entry, bytes[1].clone(), None)
        .await
        .unwrap();
    Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        vec![tail],
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    drop(receiver);
    assert_eq!(Box::pin(recovered_bounds(&config)).await, [(40, 41)]);
    assert_eq!(named_offsets(&config, "index"), [40]);
}

#[cfg(unix)]
#[compio::test]
async fn given_a_blocked_live_log_when_an_isolated_install_is_cancelled_should_retry_before_restart()
 {
    Box::pin(reinstall_after_a_blocked_live_log(true)).await;
}

#[cfg(unix)]
#[compio::test]
async fn given_a_blocked_live_log_when_an_isolated_install_fails_should_retry_before_restart() {
    Box::pin(reinstall_after_a_blocked_live_log(false)).await;
}

#[cfg(unix)]
async fn reinstall_after_a_blocked_live_log(cancel: bool) {
    let batches = [origin_batch(0, 3), origin_batch(40, 2), origin_batch(80, 2)];
    let origin_root = tempfile::tempdir().unwrap();
    let (origin_config, mut origin) = Box::pin(linked_primary_on_disk(origin_root.path())).await;
    Box::pin(commit_linked(&mut origin, &origin_config, &batches)).await;
    Box::pin(origin.remove_sealed_segments_up_to(41)).await;
    Box::pin(settle_partition_io(&mut origin, &origin_config)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offer.segments[0].entry.frontier, 80);
    let bytes = offered_segment_bytes(&offer).remove(0);

    let root = tempfile::tempdir().unwrap();
    let (config, receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    let mut receiver = Box::new(receiver);
    Box::pin(commit_linked(&mut receiver, &config, &batches)).await;
    // Neither old log can be unlinked by convergence, regardless of the
    // directory iteration order. The second is still live when 0.log fails.
    let blocked = [0, 40].map(|start| {
        let log = config.get_messages_path(NAMESPACE.0, NAMESPACE.1, NAMESPACE.2, start);
        let saved = root.path().join(format!("blocked-live-log-{start}"));
        std::fs::rename(&log, &saved).unwrap();
        std::fs::create_dir(&log).unwrap();
        (log, saved)
    });
    assert!(receiver.pending_retention_start().is_none());
    assert!(receiver.persistence.is_none());
    assert!(receiver.superblock.is_none());
    receiver.io_notifier.borrow_mut().take();
    let staged = receiver
        .spill_transfer_segment(&offer.segments[0].entry, bytes.clone(), None)
        .await
        .unwrap();

    if cancel {
        let first_config = config.clone();
        let first_offer = Rc::clone(&offer);
        receiver = compio::runtime::spawn(Box::pin(async move {
            let mut install = Box::pin(receiver.install_state_transfer(
                &first_config,
                first_offer.commit_op,
                vec![staged],
                &first_offer.offsets.1,
            ));
            // The first await is unlinking the blocked log. Drop after that I/O
            // wakes this task, without letting the install accept its result.
            let mut first_poll = true;
            std::future::poll_fn(|cx| {
                if std::mem::take(&mut first_poll) {
                    assert!(install.as_mut().poll(cx).is_pending());
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            })
            .await;
            drop(install);
            assert_eq!(segment_bounds(&receiver), [(40, 41, true), (80, 81, false)]);
            receiver
        }))
        .await
        .unwrap();
    } else {
        assert!(matches!(
            Box::pin(receiver.install_state_transfer(
                &config,
                offer.commit_op,
                vec![staged],
                &offer.offsets.1,
            ))
            .await,
            Err(
                crate::state_transfer::PartitionInstallError::ConvergeFailed {
                    source: IggyError::CannotDeleteFile,
                    ..
                }
            )
        ));
    }

    for (log, saved) in blocked {
        std::fs::remove_dir(&log).unwrap();
        std::fs::rename(&saved, &log).unwrap();
    }
    let staged = receiver
        .spill_transfer_segment(&offer.segments[0].entry, bytes, None)
        .await
        .unwrap();
    Box::pin(receiver.install_state_transfer(
        &config,
        offer.commit_op,
        vec![staged],
        &offer.offsets.1,
    ))
    .await
    .unwrap();
    assert_eq!(segment_bounds(&receiver), [(80, 81, false)]);
    assert_eq!(receiver.stats.segments_count_inconsistent(), 1);
    assert_eq!(receiver.stats.messages_count_inconsistent(), 2);
    drop(receiver);
    assert_eq!(Box::pin(recovered_bounds(&config)).await, [(80, 81)]);
    assert_eq!(named_offsets(&config, "log"), [80]);
    assert_eq!(named_offsets(&config, "index"), [80]);
}

#[cfg(unix)]
#[compio::test]
async fn given_install_convergence_when_a_cleanup_completion_is_lost_should_retry_without_old_accounting()
 {
    let root = tempfile::tempdir().unwrap();
    let batches = [origin_batch(0, 3), origin_batch(40, 2)];
    let (config, mut receiver, log, saved) =
        Box::pin(blocked_retired_log(root.path(), &batches)).await;
    let offsets = crate::state_transfer::ConsumerOffsetsWire {
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        next_offset: 42,
        ..Default::default()
    }
    .encode();
    let commit_op = receiver.consensus.commit_min();
    let capture_unlink = async |receiver: &mut IggyPartition<IggyMessageBus>, target: &Path| {
        receiver
            .queue_state_transfer_install(commit_op, Vec::new(), &offsets, 0)
            .unwrap();
        loop {
            let step = receiver.resume_io(&config).await;
            if matches!(step, crate::PartitionIoStep::Progress) {
                continue;
            }
            let crate::PartitionIoStep::Ready(plan) = step else {
                panic!("expected an install unlink plan");
            };
            let captured = receiver.capture_io(plan, &config).unwrap().unwrap();
            assert!(matches!(
                &captured.job,
                crate::PartitionIoJob::RemoveSegment { log, .. }
                    if log.as_deref() == target.to_str()
            ));
            break captured;
        }
    };
    let captured = Box::pin(capture_unlink(&mut receiver, &log)).await;
    let result = Box::pin(captured.job.execute()).await;
    assert!(matches!(
        result,
        crate::PartitionIoResult::SegmentRemoved(Err(IggyError::CannotDeleteFile))
    ));
    std::fs::remove_dir(&log).unwrap();
    std::fs::rename(&saved, &log).unwrap();
    receiver.accept_io(captured.identity, result).unwrap();
    assert!(matches!(
        Box::pin(finish_install_io(&mut receiver)).await,
        Err(crate::state_transfer::PartitionInstallError::SegmentOpen { .. })
    ));
    assert!(!log.exists(), "convergence unlinked the retired log");
    assert!(!receiver.has_install_removals());
    assert!(receiver.retention_retry_deadline().is_none());
    Box::pin(receiver.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut receiver, &config)).await;
    assert_eq!(receiver.stats.segments_count_inconsistent(), 1);
    assert_eq!(receiver.stats.messages_count_inconsistent(), 0);

    let fallback_log = config.get_messages_path(1, 1, 0, 42);
    let retry = Box::pin(capture_unlink(&mut receiver, Path::new(&fallback_log))).await;
    let result = Box::pin(retry.job.execute()).await;
    assert!(matches!(
        result,
        crate::PartitionIoResult::SegmentRemoved(Ok(()))
    ));
    // An obsolete identity cannot acknowledge this successful unlink.
    assert!(receiver.accept_io(captured.identity, result).is_err());
    retry.quiescence.settle(retry.identity);

    // The old lane has settled without delivering its completion. Retry as
    // the isolated owner so it inherits the active install's cleanup state.
    receiver.io_notifier.borrow_mut().take();
    Box::pin(receiver.install_state_transfer(&config, commit_op, Vec::new(), &offsets))
        .await
        .unwrap();
    assert!(!receiver.has_install_removals());
    assert_eq!(receiver.stats.segments_count_inconsistent(), 1);
    assert_eq!(receiver.stats.messages_count_inconsistent(), 0);
}

/// What a linked log on disk whose batches are `batches` offers, with the
/// directory that holds the segments it names.
async fn offer_of(
    batches: &[Vec<u8>],
) -> (
    tempfile::TempDir,
    Rc<crate::state_transfer::PartitionStateTransferOffer>,
) {
    let root = tempfile::tempdir().unwrap();
    let (config, mut origin) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(&mut origin, &config, batches)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    (root, offer)
}

/// Stage `segments`, each the segment at an index of an offer, on
/// `receiver`, and queue their install at the op of `last`.
async fn queued_install(
    receiver: &mut IggyPartition<IggyMessageBus>,
    segments: &[(&crate::state_transfer::PartitionStateTransferOffer, usize)],
    last: &crate::state_transfer::PartitionStateTransferOffer,
) -> Result<(), crate::state_transfer::PartitionInstallError> {
    let mut staged = Vec::with_capacity(segments.len());
    for (offer, index) in segments {
        let source = &offer.segments[*index];
        let mut bytes = std::fs::read(&source.log_path).unwrap();
        bytes.truncate(usize::try_from(source.entry.len).unwrap());
        staged.push(
            receiver
                .spill_transfer_segment(&source.entry, bytes, None)
                .await
                .unwrap(),
        );
    }
    receiver.queue_state_transfer_install_with_chain(
        last.commit_op,
        staged,
        &last.offsets.1,
        None,
        0,
    )
}

/// A donor that lost the segment between two gaps offers segments whose
/// marks name gaps that start elsewhere.
#[compio::test]
async fn given_an_offer_without_the_segment_between_two_gaps_when_installing_should_refuse_it() {
    let batches = [
        origin_batch(0, 3),
        origin_batch(40, 2),
        origin_batch(100, 2),
    ];
    let (_origin_root, offer) = Box::pin(offer_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (_config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;

    let queued = Box::pin(queued_install(
        &mut receiver,
        &[(&offer, 0), (&offer, 2)],
        &offer,
    ))
    .await;

    assert!(
        matches!(
            queued,
            Err(
                crate::state_transfer::PartitionInstallError::SegmentSetHole {
                    previous_end: 2,
                    next_start: 100,
                }
            )
        ),
        "{queued:?}"
    );
}

/// A donor whose segment below a gap lost its last batch offers a segment
/// that ends below where the mark above says the gap starts.
#[compio::test]
async fn given_an_offer_whose_segment_below_a_gap_lost_its_tail_when_installing_should_refuse_it() {
    let (_cut_root, cut_offer) = Box::pin(offer_of(&[origin_batch(0, 2)])).await;
    let batches = [origin_batch(0, 2), origin_batch(2, 1), origin_batch(40, 2)];
    let (_whole_root, whole_offer) = Box::pin(offer_of(&batches)).await;
    let root = tempfile::tempdir().unwrap();
    let (_config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;

    let queued = Box::pin(queued_install(
        &mut receiver,
        &[(&cut_offer, 0), (&whole_offer, 1)],
        &whole_offer,
    ))
    .await;

    assert!(
        matches!(
            queued,
            Err(
                crate::state_transfer::PartitionInstallError::SegmentSetHole {
                    previous_end: 1,
                    next_start: 40,
                }
            )
        ),
        "{queued:?}"
    );
}
