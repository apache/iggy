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
use crate::{BodyPosition, IggyPartitions, RepairRingBudget};
use iggy_binary_protocol::linked::{LinkedStart, mark_linked};
use iggy_common::PollingStrategy;
use server_common::disk_io::{DiskIo, direct_test_supported};
use server_common::sharding::ShardId;

const BATCHES: u64 = 6;
const HELD: u64 = 2;

async fn flushed_partition(
    replicas: u8,
    retained: u64,
) -> (IggyPartition<IggyMessageBus>, Vec<u8>) {
    let mut partition = test_partition_with_replicas(replicas);
    partition.set_disk_io(DiskIo::Direct);
    let mut log = Vec::new();
    let mut positions = Vec::new();
    let journal = &partition.log.journal().inner;
    for offset in 0..BATCHES {
        let prepare = checksummed_segment_prepare(offset + 1, 0, offset, b"record");
        positions.push(log.len() as u64);
        log.extend_from_slice(prepare.body());
        journal.set_ring_caps(
            crate::EVICTED_RING_CAPACITY,
            retained * prepare.as_slice().len() as u64,
        );
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    journal.evict_prefix_located(positions.len(), |op| {
        Some(BodyPosition {
            segment_start: 0,
            position: positions[usize::try_from(op - 1).unwrap()],
        })
    });
    let segment = partition.log.active_segment_mut();
    segment.end_offset = BATCHES - 1;
    segment.size = IggyByteSize::from(log.len() as u64);
    partition.offset.store(BATCHES - 1, Ordering::Release);
    partition.dirty_offset.store(BATCHES - 1, Ordering::Relaxed);
    partition.note_committed_seeded();
    (partition, log)
}

fn poll(
    partition: &mut IggyPartition<IggyMessageBus>,
    offset: u64,
    count: u64,
) -> crate::poll_plan::PollPlan {
    let args = PollingArgs::new(
        PollingStrategy::offset(offset),
        u32::try_from(count).unwrap(),
        false,
    );
    partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, true)
}

fn poll_bytes(read: &PollReadResult) -> Vec<u8> {
    read.fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect()
}

#[compio::test]
async fn direct_timestamp_poll_keeps_earlier_matches_across_a_clock_rewind() {
    let mut partition = test_partition_with_replicas(3);
    partition.set_disk_io(DiskIo::Direct);
    for (offset, timestamp) in [(0, 5), (1, 8), (2, 6), (3, 6)] {
        let prepare = stamped_segment_prepare(offset + 1, 0, offset, b"record", timestamp);
        partition
            .log
            .journal()
            .inner
            .append(prepare.into_frozen())
            .await
            .unwrap();
    }
    partition.offset.store(3, Ordering::Release);
    partition.dirty_offset.store(3, Ordering::Relaxed);
    partition.note_committed_seeded();
    let mut from = |stamp| {
        let args = PollingArgs::new(
            PollingStrategy::timestamp(IggyTimestamp::from(stamp)),
            4,
            false,
        );
        partition
            .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, true)
            .execute_resident()
    };
    assert_eq!(from(6).message_count(), 3);
    assert_eq!(from(8).last_matching_offset(), Some(1));
    assert_eq!(from(9).message_count(), 0);
}

#[compio::test]
async fn direct_window_survives_a_shed_after_planning_and_splices_the_same_bytes_as_disk() {
    let root = tempfile::tempdir().unwrap();
    if !direct_test_supported(root.path()).await {
        return;
    }
    for replicas in [1, 3] {
        let (mut partition, expected) = Box::pin(flushed_partition(replicas, HELD)).await;
        let path = root.path().join(format!("{:020}.log", 0));
        std::fs::write(&path, &expected).unwrap();
        partition.set_partition_dir(root.path().to_string_lossy().into_owned());

        let tail = poll(&mut partition, BATCHES - HELD, HELD);
        assert!(!tail.needs_off_pump_io());
        assert_eq!(
            tail.execute_resident().last_matching_offset(),
            Some(BATCHES - 1)
        );

        let through_disk = poll(&mut partition, 0, BATCHES);
        let PollTier::Disk { resident_tail, .. } = &through_disk.tier else {
            panic!("poll below the window must start on disk");
        };
        assert_eq!(resident_tail.entries.len() as u64, HELD);
        assert_eq!(resident_tail.continuation_offset, Some(BATCHES - HELD));
        let short = poll(&mut partition, 0, BATCHES - HELD + 1);
        let PollTier::Disk { resident_tail, .. } = &short.tier else {
            panic!("short poll below the window must start on disk");
        };
        assert_eq!(resident_tail.entries.len(), 1);
        let journal = &partition.log.journal().inner;
        journal.release_ring_bodies(usize::MAX, None);
        let result = through_disk.execute().await;
        assert_eq!(u64::from(result.message_count()), BATCHES);
        assert_eq!(result.last_matching_offset(), Some(BATCHES - 1));
        assert!(!result.truncated());
        assert_eq!(poll_bytes(&result), expected);
        let timestamp = PollingArgs::new(
            PollingStrategy::timestamp(IggyTimestamp::from(0)),
            u32::try_from(BATCHES).unwrap(),
            false,
        );
        let disk = partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &timestamp, true);
        assert!(disk.needs_off_pump_io());
        assert_eq!(poll_bytes(&disk.execute().await), expected);
    }
}

#[compio::test]
async fn direct_poll_rejects_a_sealed_index_that_skips_to_the_window() {
    let root = tempfile::tempdir().unwrap();
    if !direct_test_supported(root.path()).await {
        return;
    }
    let (mut partition, log) = Box::pin(flushed_partition(3, HELD)).await;
    partition.set_partition_dir(root.path().to_string_lossy().into_owned());
    std::fs::write(root.path().join("00000000000000000000.log"), &log).unwrap();
    let next = crate::segment::Segment::new(BATCHES, partition.log.active_segment().max_size);
    partition.log.active_segment_mut().sealed = true;
    partition
        .log
        .add_persisted_segment(next, SegmentStorage::default(), None, None);

    let window = partition.log.journal().inner.window_position().unwrap();
    let first = iggy_binary_protocol::batch::BatchHeader::decode(&log).unwrap();
    for position in [window.position, window.position + 1, 0] {
        let entry = IggyIndex::new(first.base_offset, first.base_timestamp, position);
        super::disk_poll::damage_index(root.path(), &mut partition, 0, &entry);
        let result = poll(&mut partition, 0, BATCHES).execute().await;
        if position == 0 {
            assert_eq!(poll_bytes(&result), log);
        } else {
            assert_eq!(result.read_error, Some(IggyError::CannotReadMessage));
            assert_eq!(result.last_matching_offset(), None);
        }
    }
}

#[compio::test]
async fn direct_window_excludes_deleted_segments_and_honors_the_commit_offset() {
    for replicas in [1, 3] {
        let (mut partition, _) = Box::pin(flushed_partition(replicas, BATCHES)).await;
        let start = 2;
        let ceiling = 3;
        let max_size = partition.log.active_segment().max_size;
        partition.log.retire_front().unwrap();
        partition.log.add_persisted_segment(
            crate::segment::Segment::new(start, max_size),
            SegmentStorage::default(),
            None,
            None,
        );
        partition.log.journal().inner.forget_segment(0);
        partition.offset.store(ceiling, Ordering::Release);
        let result = poll(&mut partition, 0, BATCHES).execute_resident();
        assert_eq!(u64::from(result.message_count()), ceiling - start + 1);
        assert_eq!(result.last_matching_offset(), Some(ceiling));
    }
}

#[compio::test]
async fn direct_window_crosses_a_linked_gap_only_after_the_previous_segment_ends() {
    let (mut partition, _) = Box::pin(flushed_partition(3, HELD)).await;
    let after_gap = 50;
    let prepare = checksummed_segment_prepare(BATCHES + 1, 0, after_gap, b"record");
    let mut next = crate::segment::Segment::new(after_gap, partition.log.active_segment().max_size);
    next.end_offset = after_gap;
    next.size = IggyByteSize::from(prepare.body().len() as u64);
    partition.log.active_segment_mut().sealed = true;
    partition
        .log
        .add_persisted_segment(next, SegmentStorage::default(), None, None);
    partition.offset.store(after_gap, Ordering::Release);
    partition.dirty_offset.store(after_gap, Ordering::Relaxed);
    let journal = &partition.log.journal().inner;
    journal.append(prepare.into_frozen()).await.unwrap();
    journal.evict_prefix_located(1, |_| {
        Some(BodyPosition {
            segment_start: after_gap,
            position: 0,
        })
    });
    assert_eq!(journal.window_floor(), Some(after_gap));
    let plan = poll(&mut partition, 0, BATCHES + 1);
    let PollTier::Disk { resident_tail, .. } = plan.tier else {
        panic!("offset zero is below the gap");
    };
    assert_eq!(resident_tail.entries.len(), 1);
    assert_eq!(resident_tail.continuation_offset, Some(BATCHES));
}

#[compio::test]
async fn direct_poll_reads_flushed_batches_from_disk_when_their_pins_would_shorten_the_reply() {
    let root = tempfile::tempdir().unwrap();
    if !direct_test_supported(root.path()).await {
        return;
    }
    let (mut partition, mut expected) = Box::pin(flushed_partition(3, HELD)).await;
    std::fs::write(root.path().join("00000000000000000000.log"), &expected).unwrap();
    partition.set_partition_dir(root.path().to_string_lossy().into_owned());
    let prepare = checksummed_segment_prepare(BATCHES + 1, 0, BATCHES, b"resident");
    expected.extend_from_slice(prepare.body());
    let resident = prepare.into_frozen();
    let budget = resident.allocation_bytes() + size_of_val(&resident);
    assert!(expected.len() < budget);
    partition
        .log
        .journal()
        .inner
        .append(resident)
        .await
        .unwrap();
    partition.offset.store(BATCHES, Ordering::Release);
    partition.dirty_offset.store(BATCHES, Ordering::Relaxed);

    let args = PollingArgs::new(
        PollingStrategy::offset(0),
        u32::try_from(BATCHES + 1).unwrap(),
        false,
    );
    let plan =
        partition.build_poll_plan_within(PollingConsumer::Consumer(1, 0), &args, true, budget);
    let PollTier::Disk { resident_tail, .. } = &plan.tier else {
        panic!("offset zero precedes the window");
    };
    assert!(resident_tail.window_position.is_none());
    assert_eq!(resident_tail.entries.len(), 1);
    assert_eq!(resident_tail.entries.capacity(), 1);
    assert_eq!(resident_tail.continuation_offset, Some(BATCHES));
    let result = plan.execute().await;
    assert_eq!(result.last_matching_offset(), Some(BATCHES));
    assert!(!result.truncated());
    assert_eq!(poll_bytes(&result), expected);
}

#[compio::test]
async fn direct_window_tiny_budget_keeps_one_inline_batch_and_defers_large_flushed_pins_to_disk() {
    let (mut partition, _) = Box::pin(flushed_partition(3, HELD)).await;
    let prepare = checksummed_segment_prepare(BATCHES + 1, 0, BATCHES, b"record");
    partition
        .log
        .journal()
        .inner
        .append(prepare.into_frozen())
        .await
        .unwrap();
    partition.offset.store(BATCHES, Ordering::Release);
    partition.dirty_offset.store(BATCHES, Ordering::Relaxed);
    let mut plan = |offset| {
        let args = PollingArgs::new(
            PollingStrategy::offset(offset),
            u32::try_from(BATCHES + 1).unwrap(),
            false,
        );
        partition.build_poll_plan_within(PollingConsumer::Consumer(1, 0), &args, true, 1)
    };
    let tail = plan(BATCHES - HELD).execute_resident();
    assert_eq!(tail.message_count(), 1);
    assert_eq!(tail.last_matching_offset(), Some(BATCHES - HELD));
    assert!(tail.truncated());
    let PollTier::Disk { resident_tail, .. } = plan(0).tier else {
        panic!("offset zero precedes the window");
    };
    assert!(resident_tail.window_position.is_none());
    assert!(resident_tail.entries.is_empty());
    assert!(resident_tail.limited);
}

#[compio::test]
async fn direct_floor_refuses_a_recovered_partition_before_publishing_the_mount() {
    let (partition, _) = Box::pin(flushed_partition(3, HELD)).await;
    let stats = Arc::clone(&partition.stats);
    stats.increment_segments_count(1);
    stats.increment_size_bytes(4096);
    stats.increment_messages_count(BATCHES);
    let namespace = partition.namespace();
    let mut config = repair_config();
    config.disk_io = DiskIo::Direct;
    let budget = Rc::new(RepairRingBudget::new(1));
    let partitions =
        IggyPartitions::new(ShardId::new(0), config).with_repair_rings(Rc::clone(&budget));
    assert!(matches!(
        partitions.try_insert(namespace, partition),
        Err(IggyError::TransientNotAccepted)
    ));
    assert!(!partitions.contains(&namespace));
    assert_eq!(stats.segments_count_inconsistent(), 0);
    assert_eq!(stats.size_bytes_inconsistent(), 0);
    assert_eq!(stats.messages_count_inconsistent(), 0);
    assert_eq!(budget.usage().floor_bytes, 0);
}

#[test]
fn direct_floor_refuses_auto_commit_before_assigning_an_op_or_advancing_progress() {
    let (mut partition, _) = recording_partition_at(0, 3);
    partition.set_disk_io(DiskIo::Direct);
    let budget = Rc::new(RepairRingBudget::new(1));
    partition
        .log
        .journal()
        .inner
        .attach_ring_budget(Rc::clone(&budget), partition.namespace())
        .unwrap();
    let consumer = PollingConsumer::Consumer(7, 0);
    let read = poll_read_result(&partition, consumer, true, Some(0));
    let before = partition.consensus().sequencer().current_sequence();
    assert!(matches!(
        partition.complete_poll(read),
        Err(IggyError::TransientNotAccepted)
    ));
    assert_eq!(partition.consensus().sequencer().current_sequence(), before);
    assert_eq!(partition.get_consumer_offset(consumer), None);
    assert_eq!(budget.usage().floor_bytes, 0);
}

#[compio::test]
async fn direct_floor_refuses_primary_sends_before_sequencing_including_queued_promotions() {
    for replicas in [1, 3] {
        Box::pin(check_primary_floor(replicas)).await;
    }
}

async fn check_primary_floor(replicas: u8) {
    let (mut partition, _) = recording_partition_at(0, replicas);
    partition.runtime_options.durability = iggy_common::Durability::Replicated;
    partition.set_disk_io(DiskIo::Direct);
    let attach = |partition: &IggyPartition<RecordingBus>, bytes| {
        partition
            .log
            .journal()
            .inner
            .attach_ring_budget(Rc::new(RepairRingBudget::new(bytes)), partition.namespace())
            .unwrap();
    };
    attach(&partition, 1);
    let request = history_send_request(&partition, 1, 0);
    for queued in [false, true] {
        let (sender, refusal) = consensus::oneshot_channel();
        if queued {
            let order = partition.next_local_request_order().unwrap();
            let entry = consensus::RequestEntry::with_sender(request.clone(), Some(sender));
            assert!(partition.queue_local_request(entry, order).is_ok());
            Box::pin(partition.drain_request_queue_into_prepares(1)).await;
        } else {
            Box::pin(partition.on_request(request.clone(), Some(sender))).await;
        }
        assert_eq!(partition.consensus.sequencer().current_sequence(), 0);
        assert_eq!(partition.consensus.request_queue_len(), 0);
        assert_eq!(
            refusal.await.unwrap().header().status,
            IggyError::TransientNotAccepted.as_code()
        );
        assert!(partition.fatal().is_none());
    }
    attach(&partition, usize::MAX);
    Box::pin(partition.on_request(request, None)).await;
    assert_eq!(partition.consensus.sequencer().current_sequence(), 1);
    assert!(partition.log.journal().inner.repair_entry(1).is_some());
}

fn returned_offsets(mut bytes: &[u8]) -> Vec<u64> {
    let mut offsets = Vec::new();
    while !bytes.is_empty() {
        let header = BatchHeader::decode(bytes).expect("returned batch header");
        let total = header.total_size();
        let batch = decode_batch_slice(&bytes[..total]).expect("returned whole batch");
        offsets.extend(batch.iter_with_offsets().map(|record| {
            batch.header.base_offset + u64::from(record.message.header.offset_delta)
        }));
        bytes = &bytes[total..];
    }
    offsets
}

#[test]
fn given_offset_gaps_when_reading_the_last_messages_should_count_retained_records() {
    for (offsets, expected) in [
        ([0, 1, 2, 3, 4], vec![1, 2, 3, 4]),
        ([0, 1, 50, 51, 52], vec![1, 50, 51, 52]),
    ] {
        let mut partition = test_partition();
        let mut parent = 0;
        for (index, offset) in offsets.into_iter().enumerate() {
            let prepare = checksummed_segment_prepare(index as u64 + 1, parent, offset, b"record");
            parent = prepare.header().checksum;
            let journal = &partition.log.journal().inner;
            futures::executor::block_on(journal.append(prepare.into_frozen())).unwrap();
        }
        let ceiling = *offsets.last().unwrap();
        partition.offset.store(ceiling, Ordering::Release);
        partition.dirty_offset.store(ceiling, Ordering::Relaxed);
        partition.note_committed_seeded();

        let args = PollingArgs::new(PollingStrategy::last(), 4, false);
        let result = partition
            .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, true)
            .execute_resident();
        assert!(!result.truncated());
        assert_eq!(result.read_error, None);
        let (_, count, bytes) = super::peer_log::accepted(&mut partition, result).unwrap();
        assert_eq!(count, 4);
        assert_eq!(returned_offsets(&bytes), expected);
    }
}

#[compio::test]
async fn given_a_disk_prefix_and_buffered_journal_when_reading_last_should_require_a_matching_gap()
{
    for (gap_start, expected) in [
        (Some(2), &[1, 50, 51, 52][..]),
        (Some(3), &[1][..]),
        (None, &[1][..]),
    ] {
        let root = tempfile::tempdir().unwrap();
        let mut partition = test_partition();
        partition.set_partition_dir(root.path().to_string_lossy().into_owned());
        let mut disk_bytes = Vec::new();
        let mut parent = 0;
        for (index, offset) in [0, 1, 50, 51, 52].into_iter().enumerate() {
            let mut prepare =
                checksummed_segment_prepare(index as u64 + 1, parent, offset, b"record");
            parent = prepare.header().checksum;
            if offset < 2 {
                disk_bytes.extend_from_slice(prepare.body());
            } else {
                if offset == 50
                    && let Some(gap_start) = gap_start
                {
                    mark_linked(
                        &mut prepare.as_mut_slice()[size_of::<PrepareHeader>()..],
                        LinkedStart::AfterGap { gap_start },
                    )
                    .unwrap();
                }
                partition
                    .log
                    .journal()
                    .inner
                    .append(prepare.into_frozen())
                    .await
                    .unwrap();
            }
        }
        std::fs::write(root.path().join("00000000000000000000.log"), &disk_bytes).unwrap();
        let segment = partition.log.active_segment_mut();
        segment.end_offset = 1;
        segment.size = IggyByteSize::from(disk_bytes.len() as u64);
        partition.offset.store(52, Ordering::Release);
        partition.dirty_offset.store(52, Ordering::Relaxed);
        partition.note_committed_seeded();

        let args = PollingArgs::new(PollingStrategy::last(), 4, false);
        let result = partition
            .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, true)
            .execute()
            .await;
        assert_eq!(result.read_error, None);
        assert_eq!(returned_offsets(&poll_bytes(&result)), expected);
    }
}

#[test]
fn given_a_short_reply_after_a_gap_when_reading_last_should_keep_the_suffix_start() {
    let mut partition = test_partition();
    let mut parent = 0;
    for (index, offset) in [0, 1, 50, 51, 52].into_iter().enumerate() {
        let prepare = checksummed_segment_prepare(index as u64 + 1, parent, offset, b"record");
        parent = prepare.header().checksum;
        let journal = &partition.log.journal().inner;
        futures::executor::block_on(journal.append(prepare.into_frozen())).unwrap();
    }
    partition.offset.store(52, Ordering::Release);
    partition.dirty_offset.store(52, Ordering::Relaxed);
    partition.note_committed_seeded();

    let args = PollingArgs::new(PollingStrategy::last(), 4, false);
    let result = partition
        .build_poll_plan_within(
            PollingConsumer::Consumer(1, 0),
            &args,
            true,
            MESSAGE_ALIGN * 4,
        )
        .execute_resident();
    assert_eq!(result.message_count(), 4);
    let (result, limited) = result
        .limit_bytes(
            iggy_binary_protocol::responses::messages::poll_messages::POLL_RESPONSE_HEADER_SIZE
                + COMMAND_HEADER_SIZE
                + 48
                + 6,
            usize::MAX,
            || false,
        )
        .unwrap();
    assert_eq!(result.message_count(), 1);
    assert_eq!(result.last_matching_offset(), Some(1));
    assert!(limited);
}

#[test]
fn given_a_window_overlapping_disk_when_resolving_last_should_count_only_committed_offsets_once() {
    let (partition, _) = futures::executor::block_on(flushed_partition(3, HELD));
    assert_eq!(
        partition.log.journal().inner.window_message_range(),
        Some((4, 5))
    );
    assert_eq!(partition.last_poll_start_offset(1, 4), 4);
    assert_eq!(partition.last_poll_start_offset(3, 4), 2);
}

#[test]
fn given_segment_ranges_with_gaps_when_resolving_last_should_count_each_message() {
    let mut partition = test_partition();
    let max_size = partition.log.active_segment().max_size;
    let mut first = crate::Segment::new(0, max_size);
    first.end_offset = 1;
    first.size = IggyByteSize::from(4096);
    partition.log.retire_front().unwrap();
    partition
        .log
        .add_persisted_segment(first, SegmentStorage::default(), None, None);
    let mut second = crate::Segment::new(50, max_size);
    second.end_offset = 52;
    second.size = IggyByteSize::from(4096);
    partition
        .log
        .add_persisted_segment(second, SegmentStorage::default(), None, None);

    assert_eq!(partition.last_poll_start_offset(4, 52), 1);
    assert_eq!(partition.last_poll_start_offset(10, 52), 0);
}

#[test]
fn given_long_term_and_local_ranges_with_gaps_when_resolving_last_should_count_both() {
    let mut partition = test_partition();
    partition.register_builtin_state_machines().unwrap();
    partition.set_places_batches(true);
    let payload = crate::long_term::PublishSegment(iggy_object_store::ManifestSegment {
        start_offset: 0,
        end_offset: 2,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        size: 1,
        crc32c: 0,
        hash: [0; iggy_object_store::SEGMENT_HASH_LEN],
    })
    .encode();
    partition
        .state_machines
        .apply(
            100,
            crate::state_machine::MachineCommand {
                kind: crate::long_term::PUBLISH_SEGMENT,
                payload: &payload,
            },
        )
        .unwrap();
    let max_size = partition.log.active_segment().max_size;
    partition.log.retire_front().unwrap();
    let mut second = crate::Segment::new(50, max_size);
    second.end_offset = 52;
    second.size = IggyByteSize::from(4096);
    partition
        .log
        .add_persisted_segment(second, SegmentStorage::default(), None, None);

    assert_eq!(partition.last_poll_start_offset(4, 52), 2);
    assert_eq!(partition.last_poll_start_offset(2, 52), 51);
    assert_eq!(partition.last_poll_start_offset(8, 52), 0);
}
