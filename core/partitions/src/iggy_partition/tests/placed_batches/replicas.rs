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

#[compio::test]
async fn given_a_placing_origin_when_a_placing_replica_installs_its_offer_should_hold_the_same_placed_batches()
 {
    // Two partitions on the test's own stack leave too little of it for the
    // install.
    let (origin_directory, origin) = Box::pin(placing_partition_of_small_segments()).await;
    let mut origin = Box::new(origin);
    let (records, placements) = placed_records(5);
    Box::pin(commit_records(&mut origin, 1, &records)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    let (receiver_directory, receiver) = Box::pin(placing_partition_of_small_segments()).await;
    let mut receiver = Box::new(receiver);

    Box::pin(install_offer_with_reuse(&mut receiver, &offer)).await;

    assert_eq!(
        segment_file_bytes(receiver_directory.path()),
        segment_file_bytes(origin_directory.path())
    );
    let installed: Vec<_> = segment_file_bytes(receiver_directory.path())
        .iter()
        .flat_map(|bytes| placed_batches_in(bytes))
        .collect();
    assert_eq!(installed.len(), 5);
    for (index, (placed, placement)) in installed.iter().zip(&placements).enumerate() {
        assert_eq!(placed.header.base_offset, index as u64);
        assert_eq!(placed.placement, *placement);
    }
    let starts: Vec<_> = receiver
        .log
        .segments()
        .iter()
        .map(|segment| (segment.start_offset, segment.end_offset))
        .collect();
    assert_eq!(starts, [(0, 1), (2, 3), (4, 4)]);
}

/// The offer of a placing origin that committed `count` placed batches. The
/// origin is dropped, and its directory holds the segments the offer names.
async fn placed_offer(
    count: u64,
) -> (
    tempfile::TempDir,
    Rc<crate::state_transfer::PartitionStateTransferOffer>,
) {
    let (directory, mut origin) = Box::pin(placing_partition_of_small_segments()).await;
    let (records, _) = placed_records(count);
    Box::pin(commit_records(&mut origin, 1, &records)).await;
    let offer = Box::pin(serve_offer(&mut origin)).await;
    (directory, offer)
}

/// A replica walks a transferred segment as what its own segments hold, so
/// placed batches never land in a partition of whole batches.
#[compio::test]
async fn given_a_placing_origin_when_a_replica_of_whole_batches_spills_its_segment_should_refuse_it()
 {
    let (_origin_directory, offer) = Box::pin(placed_offer(2)).await;
    let config = repair_config();
    let (_receiver_directory, mut receiver) =
        Box::pin(disk_poll_partition_with_replicas(&config, 3)).await;
    let entry = offer.segments[0].entry;
    let bytes = offered_segment_bytes(&offer).remove(0);

    let spilled = Box::pin(receiver.spill_transfer_segment(&entry, bytes, None)).await;

    assert!(matches!(
        spilled,
        Err(crate::state_transfer::SpillError::Walk(_))
    ));
}

#[compio::test]
async fn given_a_damaged_placed_batch_in_a_transferred_segment_when_spilling_should_refuse_it() {
    let (_origin_directory, offer) = Box::pin(placed_offer(2)).await;
    let (_receiver_directory, mut receiver) = Box::pin(placing_partition_of_small_segments()).await;
    let mut entry = offer.segments[0].entry;
    let mut bytes = offered_segment_bytes(&offer).remove(0);
    // Inside the second placement, with a checksum that covers the damage, so
    // only the walk can tell.
    bytes[PLACED_BATCH_SIZE + COMMAND_HEADER_SIZE + 16] ^= 1;
    entry.checksum = consensus::state_artifact_checksum(&bytes);

    let spilled = Box::pin(receiver.spill_transfer_segment(&entry, bytes, None)).await;

    assert!(matches!(
        spilled,
        Err(crate::state_transfer::SpillError::Walk(_))
    ));
}

/// Room for two placed batches in a segment.
const PLACED_PER_SEGMENT: u64 = 2;

/// With a WAL the WAL writes the placed batch into the segment, and the
/// partition checks what it wrote before it counts the batch as stored.
#[compio::test]
async fn given_a_backup_with_a_wal_when_placed_batches_commit_should_hold_them_in_its_segments() {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(placing_backup_with_wal(root.path())).await;
    let directory = config.get_partition_path(1, 1, 0);

    Box::pin(replicate_placed(&mut partition, &config, 0..=2, 0)).await;

    assert!(partition.fatal().is_none());
    assert_eq!(partition.consensus().commit_min(), 3);
    assert_eq!(partition.offset.load(Ordering::Acquire), 2);
    assert_eq!(stored_offsets(&directory), [0, 1, 2]);
    let segments: Vec<_> = partition
        .log
        .segments()
        .iter()
        .map(|segment| (segment.start_offset, segment.size.as_bytes_u64()))
        .collect();
    let placed = PLACED_BATCH_SIZE as u64;
    assert_eq!(segments, [(0, PLACED_PER_SEGMENT * placed), (2, placed)]);
}

/// The server's order at boot: the WAL is read first, and recovery cuts the
/// segments back to its checkpoint before the WAL replays what follows.
#[compio::test]
async fn given_a_restarted_backup_with_a_wal_when_more_placed_batches_commit_should_continue_from_what_it_held()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(placing_backup_with_wal(root.path())).await;
    let directory = config.get_partition_path(1, 1, 0);
    let parent = Box::pin(replicate_placed(&mut partition, &config, 0..=2, 0)).await;
    hold_wal_writer(partition.persistence.as_ref().unwrap()).await;
    drop(partition);

    let wal = Path::new(&directory).join("prepares-0");
    let recovered_wal = PartitionPersistence::open(&wal, IggyNamespace::new(1, 1, 0).inner(), 0)
        .await
        .unwrap();
    let recovered = crate::load_placed_segments(
        &config,
        IggyNamespace::new(1, 1, 0),
        placed_segment_size(),
        &PartitionStats::default(),
        recovered_wal.0.segment_checkpoint(),
    )
    .await
    .unwrap();
    let (mut partition, _) = recording_partition_at(1, 3);
    partition.set_places_batches(true);
    partition.set_partition_dir(directory.clone());
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.runtime_options.consumer_offset_durability = iggy_common::Durability::Replicated;
    partition.runtime_options.segment_size = Some(placed_segment_size());
    partition.log.retire_front().unwrap();
    crate::partition_storage::hydrate_partition_log(&mut partition, &directory, 1, 1, 0, recovered)
        .await
        .unwrap();
    partition
        .open_persistence_with_recovered(
            journal::partition_journal::PARTITION_WAL_BYTES_MAX,
            std::time::Duration::ZERO,
            Some(recovered_wal),
        )
        .await
        .unwrap();
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );

    Box::pin(replicate_placed(&mut partition, &config, 3..=4, parent)).await;

    assert!(partition.fatal().is_none());
    assert_eq!(partition.consensus().commit_min(), 5);
    assert_eq!(stored_offsets(&directory), [0, 1, 2, 3, 4]);
}

/// A view change discards the placed batches that did not commit. Their
/// offsets go back to the batches the new view replicates in their place.
#[compio::test]
async fn given_uncommitted_placed_batches_when_a_view_change_discards_them_should_take_the_replacements_at_their_offsets()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(placing_backup_with_wal(root.path())).await;
    let directory = config.get_partition_path(1, 1, 0);
    let committed = Box::pin(replicate_placed(&mut partition, &config, 0..=0, 0)).await;
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let mut parent = committed;
    for offset in 1..=2 {
        let prepare = placed_segment_prepare(offset + 1, parent, offset);
        parent = prepare.header().checksum;
        let writer = hold_wal_writer(&persistence);
        Box::pin(partition.on_replicate(prepare)).await;
        writer.await;
    }
    assert_eq!(partition.dirty_offset.load(Ordering::Relaxed), 2);
    assert_eq!(partition.offset.load(Ordering::Acquire), 0);

    Box::pin(partition.truncate_uncommitted_from(2))
        .await
        .unwrap();

    assert_eq!(partition.dirty_offset.load(Ordering::Relaxed), 0);
    assert_eq!(
        partition.log.active_segment().current_position,
        PLACED_BATCH_SIZE as u64
    );
    Box::pin(replicate_placed(&mut partition, &config, 1..=1, committed)).await;
    assert!(partition.fatal().is_none());
    assert_eq!(partition.consensus().commit_min(), 2);
    assert_eq!(partition.offset.load(Ordering::Acquire), 1);
    assert_eq!(stored_offsets(&directory), [0, 1]);
}
