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

//! A linked partition whose log continues above a gap and tiers into its
//! own store. Once its segments leave the disk, only the chain record and
//! the stored object say where a gap is, and boot, polls, retention, a lost
//! chain and a state transfer have to find it there.

use super::eviction::{KEEP_NOTHING, chain_records, confirm, evict, reboot as reboot_tiered};
use super::floor_eviction::apply;
use super::linked_append::{origin_batch, origin_timestamp};
use super::linked_gap_files::{
    at_timestamp, checkpoint, commit_held_through, commit_linked, linked_backup,
    linked_primary_on_disk, poll_from, reboot as reboot_with_wal,
};
use super::object_delete::{deleter, pass, past_the_grace_period, store as deleter_store};
use super::peer_log::polled;
use super::remote_poll::{attach, layout};
use super::segment_chain::PREFIX;
use super::*;
use crate::chain_rebuild::{
    ChainLoss, ConsumerBarrier, LocalFront, RebuildInput, StoreViewRequest, chain_loss,
    read_store_view, rebuild_front,
};
use crate::object_delete::ObjectDeleteWork;
use crate::segment_chain::{
    Chain, ChainRecord, HEADER_SIZE, RECORD_SIZE, chain_path, create_chain, write_chain,
};
use crate::segment_upload::upload_segment;
use crate::state_transfer::PartitionStateTransferOffer;
use crate::tiered_floor::AdvanceTieredFloor;
use crate::{RemoteObjects, RemoteSegments, SegmentLocation};
use iggy_common::PollingStrategy;
use iggy_object_store::{MemoryStore, ObjectStore, SegmentKey, SegmentMetadata, SegmentObject};
use std::collections::BTreeMap;
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt;

pub(super) const REMOTE: SegmentLocation = SegmentLocation::Remote;
pub(super) const LOCAL: SegmentLocation = SegmentLocation::Local;

/// The first op number of the floor advances a test commits, above every
/// op of the linked batches.
const FIRST_ADVANCE_OP: u64 = 1_000;

/// A log that starts above zero, with a second gap above its first segment
/// and a third above its second.
fn starts_at_100() -> [Vec<u8>; 4] {
    [
        origin_batch(100, 2),
        origin_batch(102, 3),
        origin_batch(200, 2),
        origin_batch(300, 1),
    ]
}

/// The first offset, the last offset, where the bytes are and whether the
/// segment starts after a gap, for each segment.
fn shape<B: MessageBus>(partition: &IggyPartition<B>) -> Vec<(u64, u64, SegmentLocation, bool)> {
    partition
        .log
        .segments()
        .iter()
        .map(|segment| {
            (
                segment.start_offset,
                segment.end_offset,
                segment.location,
                segment.starts_after_gap,
            )
        })
        .collect()
}

/// A linked primary under `root` that tiers into `store` and keeps no sealed
/// segment on its disk once the store holds it.
async fn tiered_linked_primary(
    root: &Path,
    store: Rc<dyn RemoteObjects>,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root)).await;
    Box::pin(partition.open_segment_chain(PREFIX))
        .await
        .unwrap();
    attach(&mut partition, store);
    partition.set_local_envelope(Some(KEEP_NOTHING));
    (config, partition)
}

/// Upload up to `count` sealed segments oldest first, as the primary does,
/// and commit the floor advance of each, which evicts it. The truncation the
/// primary offers is committed first, as its timed pass commits it. Returns
/// the first and last offset of each advance.
async fn tier<S: ObjectStore>(
    partition: &mut IggyPartition<IggyMessageBus>,
    store: &S,
    count: usize,
) -> Vec<(u64, u64)> {
    if let Some(trim_point) = partition.trim_point_to_commit(None) {
        partition.note_committed_truncation(Some(trim_point));
    }
    let mut advanced = Vec::new();
    while advanced.len() < count {
        let Some(upload) = partition.next_segment_upload() else {
            break;
        };
        upload_segment(store, &layout(), &upload).await.unwrap();
        let advance = partition.note_segment_uploaded(&upload.record).unwrap();
        let op = FIRST_ADVANCE_OP + advanced.len() as u64;
        Box::pin(apply(partition, op, advance)).await;
        advanced.push((advance.start, advance.up_to));
    }
    advanced
}

/// The linked primary boot rebuilds from what `config` names on disk, reading
/// its remote segments from `store`, with its committed offset where its
/// last segment ends.
async fn rebooted(
    config: &PartitionsConfig,
    store: Rc<dyn RemoteObjects>,
) -> IggyPartition<IggyMessageBus> {
    let mut partition = Box::pin(reboot_tiered(config)).await;
    partition.set_linked(true);
    attach(&mut partition, store);
    commit_to_last_segment(&mut partition);
    partition
}

fn commit_to_last_segment<B: MessageBus>(partition: &mut IggyPartition<B>) {
    if let Some(end) = partition
        .log
        .segments()
        .iter()
        .filter(|segment| segment.size.as_bytes_u64() > 0)
        .map(|segment| segment.end_offset)
        .max()
    {
        partition.offset.store(end, Ordering::Release);
        partition.dirty_offset.store(end, Ordering::Relaxed);
        partition.set_offset_space_used(true);
    }
}

fn log_key(start_offset: u64) -> String {
    layout().segment_key(&SegmentKey {
        prefix: PREFIX,
        start_offset,
        object: SegmentObject::Log,
    })
}

/// What the `.log` object of the segment at `start_offset` records.
async fn stored_metadata<S: ObjectStore>(store: &S, start_offset: u64) -> SegmentMetadata {
    let held = store.head(&log_key(start_offset)).await.unwrap();
    SegmentMetadata::try_from(&held.metadata).unwrap()
}

/// The first and last offset and the gap flag of each segment record in the
/// chain under `config`.
async fn recorded_segments(config: &PartitionsConfig) -> Vec<(u64, u64, bool)> {
    let directory = config.get_partition_path(1, 1, 0);
    chain_records(Path::new(&directory))
        .await
        .iter()
        .filter_map(ChainRecord::segment)
        .map(|record| {
            (
                record.start_offset,
                record.end_offset,
                record.starts_after_gap,
            )
        })
        .collect()
}

/// Polls below, inside and above each gap of [`starts_at_100`], by offset
/// and by timestamp.
async fn assert_polls_across_the_gaps<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    batches: &[Vec<u8>],
) {
    let (last, count, bytes) = polled(partition, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(300), 8));
    assert_eq!(bytes, batches.concat());
    for (offset, expected) in [
        (100, (Some(300), 8)),
        (103, (Some(300), 5)),
        (105, (Some(300), 3)),
        (150, (Some(300), 3)),
        (200, (Some(300), 3)),
        (201, (Some(300), 2)),
        (250, (Some(300), 1)),
        (300, (Some(300), 1)),
    ] {
        assert_eq!(
            poll_from(partition, PollingStrategy::offset(offset)).await,
            expected,
            "offset {offset}"
        );
    }
    for (base_offset, expected) in [
        (0, (Some(300), 8)),
        (150, (Some(300), 3)),
        (250, (Some(300), 1)),
    ] {
        assert_eq!(
            poll_from(partition, at_timestamp(origin_timestamp(base_offset))).await,
            expected,
            "timestamp of offset {base_offset}"
        );
    }
}

#[compio::test]
async fn given_a_linked_log_above_zero_when_its_segments_are_tiered_should_mark_each_gap_in_the_chain_and_the_store()
 {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(tiered_linked_primary(root.path(), store.clone())).await;
    Box::pin(commit_linked(&mut partition, &config, &starts_at_100())).await;
    assert_eq!(
        shape(&partition),
        [
            (100, 104, LOCAL, true),
            (200, 201, LOCAL, true),
            (300, 300, LOCAL, true)
        ]
    );

    // Nothing tells a gap the log never held from one below which retention
    // removed segments, so the first advance from zero waits for the
    // truncation of the gap.
    assert_eq!(partition.chain_trim_point(), Some(99));
    assert_eq!(partition.trim_point_to_commit(None), Some(99));

    let advanced = Box::pin(tier(&mut partition, &*store, usize::MAX)).await;

    assert_eq!(advanced, [(0, 104), (105, 201)]);
    assert_eq!(partition.tiered_floor(), Some(201));
    assert_eq!(
        shape(&partition),
        [
            (100, 104, REMOTE, true),
            (200, 201, REMOTE, true),
            (300, 300, LOCAL, true)
        ]
    );
    for start_offset in [100, 200] {
        assert!(
            stored_metadata(&*store, start_offset)
                .await
                .starts_after_gap
        );
    }
    let recorded = Box::pin(recorded_segments(&config)).await;
    for segment in [(100, 104, true), (200, 201, true)] {
        assert!(recorded.contains(&segment), "{recorded:?}");
    }
    assert!(recorded.iter().all(|(_, _, after_gap)| *after_gap));
}

/// The shadow of a topic that starts to tier later holds its gaps already.
#[compio::test]
async fn given_a_linked_log_with_gaps_when_tiering_is_enabled_later_should_record_and_store_each_gap()
 {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    let batches = starts_at_100();
    Box::pin(commit_linked(&mut partition, &config, &batches)).await;
    assert!(!partition.is_tiered());

    partition.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert!(partition.is_tiered());
    // The front may be what retention left, so the primary commits the trim
    // point below it before an advance covers those offsets.
    assert_eq!(partition.trim_point_to_commit(None), Some(99));
    partition.note_committed_truncation(Some(99));
    attach(&mut partition, store.clone());
    partition.set_local_envelope(Some(KEEP_NOTHING));
    let advanced = Box::pin(tier(&mut partition, &*store, usize::MAX)).await;

    assert_eq!(advanced, [(0, 104), (105, 201)]);
    assert_eq!(
        shape(&partition),
        [
            (100, 104, REMOTE, true),
            (200, 201, REMOTE, true),
            (300, 300, LOCAL, true)
        ]
    );
    assert_polls_across_the_gaps(&mut partition, &batches).await;
    drop(partition);
    let mut partition = Box::pin(rebooted(&config, store)).await;
    assert_polls_across_the_gaps(&mut partition, &batches).await;
}

#[compio::test]
async fn given_an_evicted_linked_log_above_zero_when_polled_and_rebooted_should_read_across_each_gap_from_the_store()
 {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(tiered_linked_primary(root.path(), store.clone())).await;
    let batches = starts_at_100();
    Box::pin(commit_linked(&mut partition, &config, &batches)).await;
    Box::pin(tier(&mut partition, &*store, usize::MAX)).await;
    let before = shape(&partition);

    Box::pin(assert_polls_across_the_gaps(&mut partition, &batches)).await;
    drop(partition);

    // Boot takes the gaps between remote segments from their chain records.
    let mut partition = Box::pin(rebooted(&config, store)).await;
    assert_eq!(shape(&partition), before);
    Box::pin(assert_polls_across_the_gaps(&mut partition, &batches)).await;
}

/// A log of `0(2) 2(3) | 50(2) | 90(1)` whose first `remote` segments the
/// store holds and the disk no longer does, polled before and after a boot.
async fn gap_in_the_middle(remote: usize) -> Vec<(u64, u64, SegmentLocation, bool)> {
    let batches = [
        origin_batch(0, 2),
        origin_batch(2, 3),
        origin_batch(50, 2),
        origin_batch(90, 1),
    ];
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(tiered_linked_primary(root.path(), store.clone())).await;
    Box::pin(commit_linked(&mut partition, &config, &batches)).await;
    assert_eq!(
        Box::pin(tier(&mut partition, &*store, remote)).await.len(),
        remote
    );
    let before = shape(&partition);
    drop(partition);

    let mut partition = Box::pin(rebooted(&config, store)).await;

    assert_eq!(shape(&partition), before);
    let (last, count, bytes) = polled(&mut partition, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(90), 8));
    assert_eq!(bytes, batches.concat());
    for (offset, expected) in [
        (3, (Some(90), 5)),
        (10, (Some(90), 3)),
        (51, (Some(90), 2)),
        (60, (Some(90), 1)),
    ] {
        assert_eq!(
            poll_from(&mut partition, PollingStrategy::offset(offset)).await,
            expected,
            "offset {offset}"
        );
    }
    before
}

#[compio::test]
async fn given_a_gap_above_a_remote_segment_when_rebooted_should_take_it_from_the_mark_of_the_local_segment()
 {
    assert_eq!(
        Box::pin(gap_in_the_middle(1)).await,
        [
            (0, 4, REMOTE, false),
            (50, 51, LOCAL, true),
            (90, 90, LOCAL, true)
        ]
    );
}

#[compio::test]
async fn given_a_gap_between_remote_segments_when_rebooted_should_take_it_from_the_chain_record() {
    assert_eq!(
        Box::pin(gap_in_the_middle(2)).await,
        [
            (0, 4, REMOTE, false),
            (50, 51, REMOTE, true),
            (90, 90, LOCAL, true)
        ]
    );
}

#[compio::test]
async fn given_a_remote_segment_below_a_gap_when_retention_removes_it_should_keep_the_log_above_across_a_boot()
 {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(tiered_linked_primary(root.path(), store.clone())).await;
    Box::pin(commit_linked(&mut partition, &config, &starts_at_100())).await;
    Box::pin(tier(&mut partition, &*store, usize::MAX)).await;

    Box::pin(partition.remove_sealed_segments_up_to(104)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    // The trim point runs up to the next segment, so boot accepts the front.
    assert_eq!(partition.chain_trim_point(), Some(199));
    assert_eq!(
        shape(&partition),
        [(200, 201, REMOTE, true), (300, 300, LOCAL, true)]
    );
    drop(partition);

    let mut partition = Box::pin(rebooted(&config, store)).await;
    assert_eq!(
        shape(&partition),
        [(200, 201, REMOTE, true), (300, 300, LOCAL, true)]
    );
    assert_eq!(partition.chain_trim_point(), Some(199));
    assert_eq!(
        poll_from(&mut partition, PollingStrategy::offset(0)).await,
        (Some(300), 3)
    );
}

#[compio::test]
async fn given_a_removed_segment_below_a_gap_when_deletes_run_should_delete_its_objects_and_keep_the_ones_above()
 {
    let root = tempfile::tempdir().unwrap();
    let deleter = deleter();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(partition.open_segment_chain(PREFIX))
        .await
        .unwrap();
    partition.set_local_envelope(Some(KEEP_NOTHING));
    Box::pin(commit_linked(&mut partition, &config, &starts_at_100())).await;
    Box::pin(tier(&mut partition, deleter_store(&deleter), usize::MAX)).await;
    Box::pin(partition.remove_sealed_segments_up_to(104)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    let committed = partition.chain_trim_point().unwrap();
    let mut held_keys = deleter_store(&deleter).inner.keys();
    held_keys.sort_unstable();

    let first = pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await;
    assert!(
        matches!(first, Some(ObjectDeleteWork::Sweep { .. })),
        "{first:?}"
    );
    let later = past_the_grace_period();
    assert_eq!(
        pass(&mut partition, &deleter, later, committed).await,
        Some(ObjectDeleteWork::Delete {
            start_offsets: vec![100],
            retry_etags: BTreeMap::new(),
            bound: committed,
        })
    );

    let mut kept = deleter_store(&deleter).inner.keys();
    kept.sort_unstable();
    let removed: Vec<_> = held_keys
        .iter()
        .filter(|key| !kept.contains(key))
        .cloned()
        .collect();
    assert_eq!(removed.len(), 2);
    assert!(removed.contains(&log_key(100)));
    assert!(kept.contains(&log_key(200)));
}

#[compio::test]
async fn given_offsets_removed_below_a_gap_before_their_upload_when_the_next_segment_is_stored_should_wait_for_the_committed_truncation()
 {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(tiered_linked_primary(root.path(), store.clone())).await;
    let batches = [
        origin_batch(100, 2),
        origin_batch(200, 2),
        origin_batch(300, 1),
    ];
    Box::pin(commit_linked(&mut partition, &config, &batches)).await;
    Box::pin(partition.remove_sealed_segments_up_to(101)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(partition.chain_trim_point(), Some(199));
    assert_eq!(partition.trim_point_to_commit(None), Some(199));

    let upload = partition.next_segment_upload().unwrap();
    assert_eq!(upload.record.start_offset, 200);
    upload_segment(&*store, &layout(), &upload).await.unwrap();

    // The store never held 100..=101, and another replica may still serve
    // them, so no advance may declare them stored before they are deleted.
    assert_eq!(partition.note_segment_uploaded(&upload.record), None);
    assert_eq!(partition.pending_floor_advance(), None);
    partition.note_committed_truncation(Some(199));
    assert_eq!(
        partition.pending_floor_advance(),
        Some(AdvanceTieredFloor {
            start: 0,
            up_to: 201,
            hash: upload.record.hash,
        })
    );
}

#[compio::test]
async fn given_an_empty_front_left_by_retention_when_a_batch_continues_after_a_gap_should_move_the_trim_point_to_it()
 {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(tiered_linked_primary(root.path(), store.clone())).await;
    Box::pin(commit_linked(
        &mut partition,
        &config,
        &[origin_batch(0, 3)],
    ))
    .await;
    // The roll the segment cleaner commits before retention removes the
    // active segment's messages.
    Box::pin(partition.rotate_segment(&config)).await.unwrap();
    Box::pin(partition.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(partition.chain_trim_point(), Some(2));
    assert_eq!(shape(&partition), [(3, 3, LOCAL, false)]);

    Box::pin(commit_linked(
        &mut partition,
        &config,
        &[origin_batch(100, 2)],
    ))
    .await;

    assert_eq!(shape(&partition), [(100, 101, LOCAL, true)]);
    assert_eq!(partition.chain_trim_point(), Some(99));
    let directory = config.get_partition_path(1, 1, 0);
    assert_eq!(
        chain_records(Path::new(&directory)).await.last(),
        Some(&ChainRecord::TrimPoint(99))
    );
    drop(partition);

    let mut partition = Box::pin(rebooted(&config, store)).await;
    assert_eq!(shape(&partition), [(100, 101, LOCAL, true)]);
    assert_eq!(partition.chain_trim_point(), Some(99));
    assert_eq!(
        poll_from(&mut partition, PollingStrategy::offset(0)).await,
        (Some(101), 2)
    );
}

/// This replica's own retention removed 0..=2 before the topic was tiered,
/// and another replica can still hold them. The chain holds only its
/// header, as a build that appended the trim point after creating the chain
/// left it. That append fails, and the log goes on above a gap before it is
/// retried.
#[compio::test]
async fn given_a_failed_trim_append_when_the_log_continues_after_a_gap_should_wait_for_the_committed_truncation()
 {
    const READ_ONLY: u32 = 0o444;
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    Box::pin(commit_linked(
        &mut partition,
        &config,
        &[origin_batch(0, 3)],
    ))
    .await;
    Box::pin(partition.rotate_segment(&config)).await.unwrap();
    Box::pin(partition.remove_sealed_segments_up_to(2)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(shape(&partition), [(3, 3, LOCAL, false)]);
    let directory = config.get_partition_path(1, 1, 0);
    create_chain(&directory, &PREFIX).await.unwrap();
    Box::pin(partition.open_segment_chain(PREFIX))
        .await
        .unwrap();
    let chain = chain_path(&directory);
    let mode = std::fs::metadata(&chain).unwrap().permissions().mode();
    std::fs::set_permissions(&chain, Permissions::from_mode(READ_ONLY)).unwrap();
    // Root ignores the mode, so the append cannot be made to fail.
    if std::fs::OpenOptions::new().write(true).open(&chain).is_ok() {
        return;
    }
    partition.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    std::fs::set_permissions(&chain, Permissions::from_mode(mode)).unwrap();
    assert_eq!(partition.chain_trim_point(), None);
    assert_eq!(partition.pending_tiering(), Some(PREFIX));

    Box::pin(commit_linked(
        &mut partition,
        &config,
        &[origin_batch(100, 2)],
    ))
    .await;
    Box::pin(partition.rotate_segment(&config)).await.unwrap();
    let stored = partition.next_segment_upload().unwrap().record;
    assert_eq!((stored.start_offset, stored.end_offset), (100, 101));

    assert_eq!(
        stored_advance(&mut partition),
        None,
        "an advance covers 0..=2 before their delete"
    );
    assert_eq!(partition.chain_trim_point(), Some(99));
    assert_eq!(partition.trim_point_to_commit(None), Some(99));
    partition.note_committed_truncation(Some(99));
    assert_eq!(
        stored_advance(&mut partition),
        Some(AdvanceTieredFloor {
            start: 0,
            up_to: 101,
            hash: stored.hash,
        })
    );
}

/// A build that retired an empty front above a gap without moving the trim
/// point left a chain with none below the new front.
#[compio::test]
async fn given_a_gap_front_left_without_a_trim_point_when_its_segment_is_stored_should_record_it_first()
 {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(linked_primary_on_disk(root.path())).await;
    let batches = [origin_batch(0, 3), origin_batch(100, 2)];
    Box::pin(commit_linked(&mut partition, &config, &batches[..1])).await;
    Box::pin(partition.rotate_segment(&config)).await.unwrap();
    Box::pin(partition.remove_sealed_segments_up_to(2)).await;
    Box::pin(commit_linked(&mut partition, &config, &batches[1..])).await;
    Box::pin(partition.rotate_segment(&config)).await.unwrap();
    partition.enable_tiering(PREFIX);
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    drop(partition);
    let directory = config.get_partition_path(1, 1, 0);
    let records: Vec<_> = chain_records(Path::new(&directory))
        .await
        .into_iter()
        .filter(|record| !matches!(record, ChainRecord::TrimPoint(_)))
        .collect();
    let chain = Chain {
        prefix: PREFIX,
        valid_len: (HEADER_SIZE + records.len() * RECORD_SIZE) as u64,
        records,
        torn_tail: false,
    };
    write_chain(&directory, &chain).await.unwrap();
    let mut partition = Box::pin(rebooted(&config, store)).await;
    assert_eq!(partition.chain_trim_point(), None);
    assert_eq!(shape(&partition)[0], (100, 101, LOCAL, true));

    assert_eq!(stored_advance(&mut partition), None);
    assert_eq!(partition.pending_tiering(), Some(PREFIX));
    Box::pin(settle_partition_io(&mut partition, &config)).await;
    assert_eq!(partition.chain_trim_point(), Some(99));
    assert_eq!(partition.trim_point_to_commit(None), Some(99));
}

/// The advance a primary sends once the store holds its next segment.
fn stored_advance(partition: &mut IggyPartition<IggyMessageBus>) -> Option<AdvanceTieredFloor> {
    let (upload, _scope, attempt) = partition.begin_segment_upload()?;
    partition.finish_segment_upload(
        attempt,
        &upload.record,
        &Ok(Ok(crate::StoredSegment::default())),
    )
}

#[compio::test]
async fn given_a_lost_chain_of_an_evicted_linked_log_when_rebuilt_from_the_store_should_restore_each_gap()
 {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (config, mut partition) = Box::pin(tiered_linked_primary(root.path(), store.clone())).await;
    let batches = starts_at_100();
    Box::pin(commit_linked(&mut partition, &config, &batches)).await;
    Box::pin(tier(&mut partition, &*store, usize::MAX)).await;
    let before = shape(&partition);
    let floor = partition.tiered_floor();
    let hashes: Vec<_> = [100, 200]
        .map(|start_offset| partition.sealed_segment_record(start_offset).unwrap().hash)
        .to_vec();
    drop(partition);
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::remove_file(chain_path(&directory)).unwrap();

    let recovered = crate::segment_recovery::load_tiered_segments(
        &config,
        IggyNamespace::new(1, 1, 0),
        PREFIX.created_revision,
        config.segment_size,
        false,
        &PartitionStats::default(),
        None,
    )
    .await
    .unwrap();
    assert_eq!(recovered.stems_without_log, [100, 200]);
    let front = &recovered.segments[0].segment;
    assert_eq!((front.start_offset, front.starts_after_gap), (300, true));
    let local = LocalFront {
        front: Some(front.start_offset),
        watermark: None,
        floor,
        consumer_barrier: ConsumerBarrier::None,
        stems_without_log: &recovered.stems_without_log,
        replica_count: 3,
        front_gap_start: crate::segment_recovery::read_gap_start(
            &config.get_messages_path(1, 1, 0, front.start_offset),
            front,
            config.disk_io,
        )
        .await
        .unwrap(),
    };
    assert!(matches!(chain_loss(&local), ChainLoss::Rebuild));
    let request = StoreViewRequest {
        prefix: PREFIX,
        from: local.first_kept(),
        front: front.start_offset,
        local_sealed: Vec::new(),
    };
    let view = read_store_view(&*store, &layout(), request).await.unwrap();
    let rebuilt = rebuild_front(
        &view,
        &RebuildInput {
            local,
            created_revision: PREFIX.created_revision,
            anchors: &BTreeMap::new(),
            local_sealed: &[],
            checkpoint_start: None,
        },
    )
    .unwrap();

    assert_eq!(rebuilt.records[0], ChainRecord::TrimPoint(99));
    let remote: Vec<_> = rebuilt.records[1..]
        .iter()
        .map(|record| match record {
            ChainRecord::Remote(segment) => (
                segment.start_offset,
                segment.end_offset,
                segment.starts_after_gap,
                segment.hash,
            ),
            other @ (ChainRecord::Sealed(_)
            | ChainRecord::TrimPoint(_)
            | ChainRecord::Advanced(_)) => {
                panic!("{other:?}")
            }
        })
        .collect();
    assert_eq!(
        remote,
        [(100, 104, true, hashes[0]), (200, 201, true, hashes[1])]
    );
    let chain = Chain {
        prefix: PREFIX,
        valid_len: (HEADER_SIZE + rebuilt.records.len() * RECORD_SIZE) as u64,
        records: rebuilt.records,
        torn_tail: false,
    };
    write_chain(&directory, &chain).await.unwrap();

    let mut partition = Box::pin(rebooted(&config, store)).await;
    assert_eq!(shape(&partition), before);
    Box::pin(assert_polls_across_the_gaps(&mut partition, &batches)).await;
}

/// A tiered linked log of `100(2) 102(3) | 200(2) | 300(1) | 400(2)` whose
/// first `remote` segments the store holds and the disk no longer does.
pub(super) async fn tiered_origin(
    root: &Path,
    store: &Rc<MemoryStore>,
    remote: usize,
) -> (PartitionsConfig, IggyPartition<IggyMessageBus>) {
    let (config, mut origin) = Box::pin(tiered_linked_primary(root, store.clone())).await;
    origin.log.journal().inner.set_repair_retention(true);
    let mut batches = starts_at_100().to_vec();
    batches.push(origin_batch(400, 2));
    Box::pin(commit_linked(&mut origin, &config, &batches)).await;
    Box::pin(store_and_evict(&mut origin, store, remote)).await;
    (config, origin)
}

/// Upload the first `count` sealed segments, confirm each against the hash
/// the store holds, and evict it, as an applied floor advance would. The
/// advances stay out of the floor machine, whose ops would run ahead of the
/// ops the partition committed.
async fn store_and_evict(
    partition: &mut IggyPartition<IggyMessageBus>,
    store: &MemoryStore,
    count: usize,
) {
    let mut floor = 0;
    for _ in 0..count {
        let upload = partition.next_segment_upload().unwrap();
        upload_segment(store, &layout(), &upload).await.unwrap();
        partition.note_segment_uploaded(&upload.record);
        confirm(partition, &[upload.record.start_offset]);
        floor = upload.record.end_offset;
    }
    Box::pin(evict(partition, floor, KEEP_NOTHING)).await;
    let remote = partition
        .log
        .segments()
        .iter()
        .take_while(|segment| segment.location == REMOTE)
        .count();
    assert_eq!(remote, count);
}

const TRANSFERRED: [(u64, u64); 4] = [(100, 104), (200, 201), (300, 300), (400, 401)];

/// Polls below, inside and above each gap of a log that holds
/// [`TRANSFERRED`], and then `above` messages more up to `last`.
async fn assert_transferred_polls<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    last: u64,
    above: u32,
) {
    for (offset, count) in [(0, 10), (103, 7), (150, 5), (250, 3), (350, 2)] {
        assert_eq!(
            poll_from(partition, PollingStrategy::offset(offset)).await,
            (Some(last), count + above),
            "offset {offset}"
        );
    }
}

pub(super) fn bounds_and_flags<B: MessageBus>(
    partition: &IggyPartition<B>,
) -> Vec<(u64, u64, bool)> {
    shape(partition)
        .into_iter()
        .map(|(start, end, _, after_gap)| (start, end, after_gap))
        .collect()
}

pub(super) fn locations<B: MessageBus>(partition: &IggyPartition<B>) -> Vec<SegmentLocation> {
    shape(partition)
        .into_iter()
        .map(|(_, _, location, _)| location)
        .collect()
}

/// Transfer the state of an origin whose first `remote` segments are
/// remote to a linked receiver with its own writers, then boot it again.
async fn transfer_with_remote_front(remote: usize) {
    let store = Rc::new(MemoryStore::new());
    let origin_root = tempfile::tempdir().unwrap();
    let (_, mut origin) = Box::pin(tiered_origin(origin_root.path(), &store, remote)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert_eq!(offer.segments.len(), TRANSFERRED.len() - remote);
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_primary_on_disk(root.path())).await;
    attach(&mut receiver, store.clone());

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    let expected: Vec<_> = TRANSFERRED
        .iter()
        .map(|(start, end)| (*start, *end, true))
        .collect();
    assert_eq!(bounds_and_flags(&receiver), expected);
    let expected_locations: Vec<_> = (0..TRANSFERRED.len())
        .map(|slot| if slot < remote { REMOTE } else { LOCAL })
        .collect();
    assert_eq!(locations(&receiver), expected_locations);
    Box::pin(assert_transferred_polls(&mut receiver, 401, 0)).await;
    drop(receiver);

    let mut receiver = Box::pin(rebooted(&config, store)).await;
    assert_eq!(bounds_and_flags(&receiver), expected);
    assert_eq!(locations(&receiver), expected_locations);
    Box::pin(assert_transferred_polls(&mut receiver, 401, 0)).await;
}

#[compio::test]
async fn given_a_linked_log_with_remote_segments_across_a_gap_when_transferred_should_install_and_boot_into_each_gap()
 {
    Box::pin(transfer_with_remote_front(2)).await;
}

#[compio::test]
async fn given_a_gap_between_the_last_remote_and_the_first_local_segment_when_transferred_should_install_it()
 {
    Box::pin(transfer_with_remote_front(1)).await;
}

/// Stage every segment `offer` carries on `receiver`.
async fn staged_segments<B: MessageBus>(
    receiver: &mut IggyPartition<B>,
    offer: &PartitionStateTransferOffer,
) -> Vec<crate::state_transfer::StagedSegmentMeta> {
    let mut staged = Vec::with_capacity(offer.segments.len());
    for source in &offer.segments {
        let mut bytes = std::fs::read(&source.log_path).unwrap();
        bytes.truncate(usize::try_from(source.entry.len).unwrap());
        staged.push(
            receiver
                .spill_transfer_segment(&source.entry, bytes, None)
                .await
                .unwrap(),
        );
    }
    staged
}

#[compio::test]
async fn given_a_linked_gap_after_an_empty_tiered_checkpoint_when_reopening_should_replay_the_new_segment()
 {
    Box::pin(replay_gap_after_empty_tiered_checkpoint(true)).await;
}

#[compio::test]
async fn given_an_empty_tiered_checkpoint_without_a_private_link_when_reopening_should_replay_the_gap()
 {
    Box::pin(replay_gap_after_empty_tiered_checkpoint(false)).await;
}

#[expect(
    clippy::too_many_lines,
    reason = "the offer, disk writes, WAL reopen, and readback are one recovery scenario"
)]
async fn replay_gap_after_empty_tiered_checkpoint(keep_private_link: bool) {
    let root = tempfile::tempdir().unwrap();
    let store = Rc::new(MemoryStore::new());
    let (origin_config, mut origin) = Box::pin(tiered_linked_primary(
        &root.path().join("origin"),
        store.clone(),
    ))
    .await;
    origin.log.journal().inner.set_repair_retention(true);
    let first = origin_batch(0, 9);
    Box::pin(commit_linked(&mut origin, &origin_config, &[first])).await;
    Box::pin(origin.rotate_segment(&origin_config))
        .await
        .unwrap();
    Box::pin(store_and_evict(&mut origin, &store, 1)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    assert!(offer.segments.is_empty());

    let (config, mut receiver) = Box::pin(linked_backup(&root.path().join("receiver"))).await;
    Box::pin(receiver.install_state_transfer_with_chain(
        &config,
        offer.commit_op,
        Vec::new(),
        &offer.offsets.1,
        offer.chain.as_ref().map(|chain| chain.1.as_slice()),
    ))
    .await
    .unwrap();
    let wal = Rc::clone(receiver.persistence.as_ref().unwrap());
    let cursor = wal.segment_checkpoint().unwrap();
    assert_eq!(
        (cursor.start_offset, cursor.length, cursor.next_offset),
        (9, 0, 9)
    );
    assert_eq!(
        shape(&receiver),
        [(0, 8, REMOTE, false), (9, 9, LOCAL, false)]
    );
    let log9 = config.get_messages_path(1, 1, 0, 9);
    let log20 = config.get_messages_path(1, 1, 0, 20);
    assert_eq!(file_len(Path::new(&log9)), 0);

    Box::pin(commit_linked(
        &mut origin,
        &origin_config,
        &[origin_batch(20, 2)],
    ))
    .await;
    let next = std::fs::read(origin_config.get_messages_path(1, 1, 0, 20)).unwrap();
    let op = origin.consensus.commit_min();
    Box::pin(receiver.on_replicate(retained_prepare(&origin, op))).await;
    Box::pin(commit_held_through(&mut receiver, &config, op)).await;
    assert!(
        Box::pin(receiver.flush_committed_messages(&config))
            .await
            .unwrap()
    );
    wal.sync();
    receiver.start_persistence();
    wal.drain_with_timeout(compio::runtime::time::sleep)
        .await
        .unwrap();
    assert_eq!(wal.durable_op(), op);
    assert_eq!(wal.checkpoint_op(), offer.commit_op);
    assert_eq!(wal.segment_reference(op).unwrap().start_offset, 20);
    assert!(!Path::new(&log9).exists());
    assert_eq!(std::fs::read(&log20).unwrap(), next);
    drop(wal);
    drop(receiver);

    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let wal_dir = directory.join("prepares-0");
    let retained = std::fs::read_dir(&wal_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .find(|path| {
            let name = path.file_name().unwrap().to_str().unwrap();
            name.starts_with("segment-") && name.ends_with("-9.log")
        })
        .unwrap();
    assert_eq!(file_len(&retained), 0);
    // An install links the empty segment. A regular roll can publish the
    // same boundary without a private inode because no body was appended.
    if !keep_private_link {
        std::fs::remove_file(retained).unwrap();
    }
    let namespace = IggyNamespace::new(1, 1, 0);
    let (wal, prepares) = PartitionPersistence::open(&wal_dir, namespace.inner(), 0)
        .await
        .unwrap();
    let reopened = wal.segment_checkpoint().unwrap();
    assert_eq!(reopened, cursor);
    let entry = prepares
        .iter()
        .find(|prepare| prepare.header().op == op)
        .unwrap();
    assert_eq!(&entry.as_slice()[size_of::<PrepareHeader>()..], next);
    assert_eq!(std::fs::read(&log20).unwrap(), next);
    assert_eq!(file_len(Path::new(&log9)), 0);

    let (mut receiver, _) = recording_partition_at(1, 3);
    let recovered = Box::pin(crate::load_tiered_segments(
        &config,
        namespace,
        0,
        receiver.effective_segment_size(),
        true,
        &PartitionStats::default(),
        Some(reopened),
    ))
    .await
    .unwrap_or_else(|error| panic!("tiered boot after WAL open: {error:?}"));
    receiver.set_linked(true);
    receiver.set_partition_dir(directory.to_string_lossy().into_owned());
    set_offset_dirs_under(&mut receiver, &directory);
    receiver
        .restore_retry_checkpoint(wal.checkpoint_op())
        .await
        .unwrap();
    receiver.log.retire_front().unwrap();
    Box::pin(crate::partition_storage::hydrate_partition_log(
        &mut receiver,
        directory.to_str().unwrap(),
        1,
        1,
        0,
        recovered,
    ))
    .await
    .unwrap();
    assert_eq!(
        shape(&receiver),
        [(0, 8, REMOTE, false), (9, 9, LOCAL, false)]
    );
    commit_to_last_segment(&mut receiver);
    assert_eq!(receiver.offset_frontier(), 9);
    Box::pin(receiver.open_persistence_with_recovered(
        journal::partition_journal::PARTITION_WAL_BYTES_MAX,
        std::time::Duration::ZERO,
        Some((wal, prepares)),
    ))
    .await
    .unwrap();
    Box::pin(commit_held_through(&mut receiver, &config, op)).await;
    assert!(
        Box::pin(receiver.flush_committed_messages(&config))
            .await
            .unwrap()
    );
    receiver.set_remote_segments(Rc::new(RemoteSegments::new(store, layout())));
    assert_eq!(
        shape(&receiver),
        [(0, 8, REMOTE, false), (20, 21, LOCAL, true)]
    );
    assert!(std::fs::read(&log20).unwrap() == next);
    let mut expected_poll = next;
    iggy_binary_protocol::linked::clear_linked(&mut expected_poll).unwrap();
    assert_eq!(
        Box::pin(polled(&mut receiver, PollingStrategy::offset(20), 2)).await,
        (Some(21), 2, expected_poll)
    );
    assert!(!Path::new(&log9).exists());
}

#[compio::test]
async fn given_a_receiver_whose_wal_owns_its_segments_when_a_linked_log_with_gaps_is_installed_should_continue_and_boot_into_it()
 {
    let store = Rc::new(MemoryStore::new());
    let origin_root = tempfile::tempdir().unwrap();
    let (origin_config, mut origin) = Box::pin(tiered_origin(origin_root.path(), &store, 2)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let root = tempfile::tempdir().unwrap();
    let (config, mut receiver) = Box::pin(linked_backup(root.path())).await;
    let remote_segments = || Rc::new(RemoteSegments::new(store.clone(), layout()));
    receiver.set_remote_segments(remote_segments());

    let staged = Box::pin(staged_segments(&mut receiver, &offer)).await;
    Box::pin(receiver.install_state_transfer_with_chain(
        &config,
        offer.commit_op,
        staged,
        &offer.offsets.1,
        offer.chain.as_ref().map(|chain| chain.1.as_slice()),
    ))
    .await
    .unwrap();

    let expected: Vec<_> = TRANSFERRED
        .iter()
        .map(|(start, end)| (*start, *end, true))
        .collect();
    assert_eq!(bounds_and_flags(&receiver), expected);
    assert_eq!(locations(&receiver), [REMOTE, REMOTE, LOCAL, LOCAL]);
    Box::pin(assert_transferred_polls(&mut receiver, 401, 0)).await;

    // The log goes on above one more gap, through the WAL the install reset.
    let next = origin_batch(500, 1);
    Box::pin(commit_linked(&mut origin, &origin_config, &[next])).await;
    let op = origin.consensus.commit_min();
    receiver.on_replicate(retained_prepare(&origin, op)).await;
    Box::pin(commit_held_through(&mut receiver, &config, op)).await;
    assert_eq!(bounds_and_flags(&receiver).last(), Some(&(500, 500, true)));
    assert_eq!(
        poll_from(&mut receiver, PollingStrategy::offset(450)).await,
        (Some(500), 1)
    );
    Box::pin(checkpoint(&mut receiver, &config)).await;
    let before = shape(&receiver);
    drop(receiver);

    let mut receiver = Box::pin(reboot_with_wal(&config)).await;
    receiver.set_remote_segments(remote_segments());
    assert_eq!(shape(&receiver), before);
    Box::pin(assert_transferred_polls(&mut receiver, 500, 1)).await;
    assert_eq!(
        poll_from(&mut receiver, PollingStrategy::offset(450)).await,
        (Some(500), 1)
    );
}
