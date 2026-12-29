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
use crate::placed_read::pack_of;
use server_common::disk_io::{ByteBudget, DiskIo};
use server_common::iobuf::Frozen;
use server_common::poll::IMMEDIATE_REPLY_BYTES;

#[compio::test]
async fn direct_placed_poll_only_pins_the_requested_journal_entry() {
    const BATCHES: u64 = 128;
    let mut partition = test_partition_with_replicas(3);
    partition.set_disk_io(DiskIo::Direct);
    partition.set_places_batches(true);
    for offset in 0..BATCHES {
        let prepare = placed_segment_prepare(offset + 1, 0, offset);
        partition
            .log
            .journal()
            .inner
            .append(prepare.into_frozen())
            .await
            .unwrap();
    }
    partition.offset.store(BATCHES - 1, Ordering::Release);
    partition.dirty_offset.store(BATCHES - 1, Ordering::Relaxed);
    partition.note_committed_seeded();
    let offset = BATCHES / 2;
    let args = PollingArgs::new(iggy_common::PollingStrategy::offset(offset), 1, false);
    let plan = partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false);
    let PollTier::Placed { placed, .. } = &plan.tier else {
        panic!("a placed batch requires a placed read");
    };
    assert_eq!(placed.resident.len(), 1);
    assert_eq!(placed.resident.capacity(), 1);
    let entry = &placed.resident[0];
    let batch = PlacedBatch::decode(&entry[size_of::<PrepareHeader>()..]).unwrap();
    assert_eq!(batch.header.base_offset, offset);
    let bytes = entry.allocation_bytes() + size_of::<Frozen<MESSAGE_ALIGN>>();
    assert!(
        plan.reserve_snapshot(&ByteBudget::new(bytes as u64 - 1))
            .is_none()
    );
    let budget = ByteBudget::new(bytes as u64);
    let permit = plan.reserve_snapshot(&budget).unwrap();
    assert_eq!(budget.used(), bytes as u64);
    drop((plan, permit));
    let args = PollingArgs::new(iggy_common::PollingStrategy::offset(offset), 10, false);
    let plan = partition.build_poll_plan_with_limits(
        PollingConsumer::Consumer(1, 0),
        &args,
        false,
        usize::MAX,
        2 * bytes,
    );
    let PollTier::Placed { placed, .. } = &plan.tier else {
        panic!("a placed batch requires a placed read");
    };
    assert_eq!(placed.resident.len(), 2);
    assert!(placed.resident_limited);
    assert_eq!(budget.used(), 0);
}

#[compio::test]
async fn maximum_capacity_snapshot_can_pack_a_whole_batch_when_alone() {
    let mut partition = test_partition_with_replicas(3);
    partition.set_disk_io(DiskIo::Direct);
    partition.set_places_batches(true);
    let prepare = checksummed_segment_prepare(1, 0, 0, &vec![7; 512 * 1024]);
    let mut buffer = Owned::<MESSAGE_ALIGN>::with_capacity(IMMEDIATE_REPLY_BYTES);
    buffer.extend_from_slice(prepare.as_slice());
    let journal = &partition.log.journal().inner;
    journal.append(buffer.into()).await.unwrap();
    journal
        .append(placed_segment_prepare(2, 0, 1).into_frozen())
        .await
        .unwrap();
    partition.offset.store(1, Ordering::Release);
    partition.dirty_offset.store(1, Ordering::Relaxed);
    partition.note_committed_seeded();
    let args = PollingArgs::new(iggy_common::PollingStrategy::first(), 1, false);
    let plan = partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false);
    assert!(matches!(plan.tier, PollTier::Placed { .. }));
    let budget = ByteBudget::new(IMMEDIATE_REPLY_BYTES as u64);
    let busy = budget.try_acquire(1).unwrap();
    assert!(plan.reserve_snapshot(&budget).is_none());
    drop(busy);
    let mut permit = plan.reserve_snapshot(&budget).unwrap();
    assert!(budget.used() > IMMEDIATE_REPLY_BYTES as u64);
    let selected = plan.execute_immediate(&mut permit).await;
    let reply = selected.reserve_reply(permit).unwrap().finish().await;
    assert_eq!(reply.last_matching_offset(), Some(0));
    assert_eq!(reply.fragments[0].as_slice(), prepare.body());
    assert!(budget.used() <= IMMEDIATE_REPLY_BYTES as u64);
    drop(reply);
    assert_eq!(budget.used(), 0);

    let (last, records, truncated) = polled_within(&mut partition, 0, IMMEDIATE_REPLY_BYTES).await;
    assert_eq!(last, Some(0));
    assert_eq!(records, prepare.body());
    assert!(
        truncated,
        "a deferred poll must return the prefix instead of waiting for its minimum count"
    );
}

/// Batches wider than a page, so that each one adds to the buffer of a poll.
fn wide_batches() -> (Vec<Vec<u8>>, Vec<Vec<u8>>, bytes::Bytes) {
    let record = build_segment_record_with_payload(
        IggyNamespace::new(1, 1, 0),
        0,
        bytes::Bytes::from(vec![7; 5000]),
    );
    let count = usize::try_from(RECEIVER_OPS).unwrap();
    placed_in(FRESH_OBJECT, vec![record; count])
}

/// Poll from `offset` on with `max_bytes` of read buffers, and return the
/// last offset, the bytes and whether the read was truncated.
async fn polled_within(
    partition: &mut IggyPartition<IggyMessageBus>,
    offset: u64,
    max_bytes: usize,
) -> (Option<u64>, Vec<u8>, bool) {
    let args = PollingArgs::new(iggy_common::PollingStrategy::offset(offset), 10, false);
    let result = partition
        .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false)
        .execute_with_limit(max_bytes, usize::MAX)
        .await;
    assert_eq!(result.read_error, None);
    let truncated = result.truncated();
    let last_matching_offset = result.last_matching_offset;
    let bytes = partition
        .complete_poll(result)
        .unwrap()
        .fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect();
    (last_matching_offset, bytes, truncated)
}

/// A placing partition that committed [`RECEIVER_OPS`] batches whose
/// messages its store holds, with the encoded length of one batch and the
/// bytes a partition of whole batches returns for a poll of all of them.
async fn placing_partition_to_poll() -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    usize,
    Vec<u8>,
) {
    let (whole, placed, object) = wide_batches();
    let (last, expected) = Box::pin(polls_of_whole_batches(&whole))
        .await
        .swap_remove(0);
    assert_eq!(last, Some(RECEIVER_OPS - 1));
    let (directory, mut partition) = Box::pin(placing_partition_with(&placed)).await;
    super::remote_poll::attach(&mut partition, Box::pin(store_with(object)).await);
    (directory, partition, whole[0].len(), expected)
}

/// A poll holds every batch it reads until it answers, so its read buffers
/// are capped as those of a poll of whole batches are. It stops between two
/// batches, and the next poll goes on from there.
#[compio::test]
async fn given_a_cap_inside_the_run_when_polling_placed_batches_should_return_the_batches_that_fit_and_continue_from_them()
 {
    let (_directory, mut partition, encoded, expected) =
        Box::pin(placing_partition_to_poll()).await;
    let max_bytes = pack_of(3, encoded) - 1;

    let mut polled = Vec::new();
    let mut polls = Vec::new();
    let mut offset = 0;
    while offset < RECEIVER_OPS {
        let (last, bytes, truncated) =
            Box::pin(polled_within(&mut partition, offset, max_bytes)).await;
        let last = last.expect("each poll returns a batch");
        polls.push((last, truncated));
        polled.extend(bytes);
        offset = last + 1;
    }

    const { assert!(RECEIVER_OPS == 5) };
    assert_eq!(polls, [(1, true), (3, true), (4, false)]);
    assert_eq!(
        polled, expected,
        "the polls together return every batch once, in order"
    );
}

/// The batch that holds the first message of a poll is returned whatever the
/// cap, or the same poll would return nothing each time it is sent.
#[compio::test]
async fn given_a_cap_below_one_batch_when_polling_placed_batches_should_return_one_batch_a_poll() {
    let (_directory, mut partition, encoded, expected) =
        Box::pin(placing_partition_to_poll()).await;

    let mut polled = Vec::new();
    for offset in 0..RECEIVER_OPS {
        let (last, bytes, truncated) = Box::pin(polled_within(
            &mut partition,
            offset,
            pack_of(1, encoded) - 1,
        ))
        .await;
        assert_eq!(last, Some(offset));
        assert_eq!(truncated, offset + 1 < RECEIVER_OPS, "the poll at {offset}");
        polled.extend(bytes);
    }

    assert_eq!(polled, expected);
}

#[compio::test]
async fn given_a_cap_that_covers_the_run_when_polling_placed_batches_should_return_them_all_untruncated()
 {
    let (_directory, mut partition, encoded, expected) =
        Box::pin(placing_partition_to_poll()).await;
    let max_bytes = pack_of(usize::try_from(RECEIVER_OPS).unwrap(), encoded);

    let (last, bytes, truncated) = Box::pin(polled_within(&mut partition, 0, max_bytes)).await;

    assert_eq!(last, Some(RECEIVER_OPS - 1));
    assert!(!truncated);
    assert_eq!(bytes, expected);
}

/// The selection of a reply is capped apart from the read buffers, and a
/// poll that stops at it says so too.
#[compio::test]
async fn given_a_reply_that_is_full_when_polling_placed_batches_should_stop_and_report_truncation()
{
    let (_directory, mut partition, _, expected) = Box::pin(placing_partition_to_poll()).await;
    let args = PollingArgs::new(iggy_common::PollingStrategy::offset(0), 10, false);

    let result = partition
        .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false)
        .execute_with_limit(usize::MAX, 1)
        .await;

    assert_eq!(result.read_error, None);
    assert_eq!(result.last_matching_offset, Some(0));
    assert!(result.truncated());
    assert!(result.encoded_bytes() < expected.len());
}

/// Primacy moved while the messages of a send were on their way to the
/// store. The object is stored, and the replica that stored it no longer
/// leads: it prepares nothing for the request, so nothing commits where
/// those messages sit and the producer sends them again to the primary.
#[compio::test]
async fn given_a_replica_that_lost_primacy_when_a_placed_request_arrives_should_admit_nothing() {
    let config = repair_config();
    let (_directory, mut partition) = Box::pin(placing_partition()).await;
    let placed = placed_client_request(&partition, 1, 2);
    assert!(partition.takes_placed_sends() && partition.has_request_room());
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(!partition.consensus.is_primary());
    assert!(!partition.takes_placed_sends());

    Box::pin(partition.on_placed_request(placed, None)).await;
    Box::pin(settle_partition_io(&mut partition, &config)).await;

    assert_eq!(partition.consensus().sequencer().current_sequence(), 0);
    assert_eq!(partition.log.active_segment().current_position, 0);
}

/// A backup whose ring released the body of a committed placed batch still
/// acknowledges the retransmit of that op. Only the placed batch's own
/// checksum can tell it from another batch under the same header.
#[compio::test]
async fn given_a_released_committed_placed_batch_when_retransmitted_should_ack_only_the_same_prepare()
 {
    const LATER_VIEW: u32 = 3;

    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(placing_backup_with_wal(root.path())).await;
    let sent = partition.consensus().message_bus().sent_to_replicas.clone();
    // No room for a body, so only the newest one stays in memory.
    partition
        .log
        .journal()
        .inner
        .set_ring_caps(crate::EVICTED_RING_CAPACITY, 1);
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());
    let released = placed_segment_prepare(1, 0, 0);
    let in_memory = placed_segment_prepare(2, released.header().checksum, 1);
    let mut writer = hold_wal_writer(&persistence);
    for prepare in [&released, &in_memory] {
        Box::pin(partition.on_replicate(prepare.clone())).await;
        writer.await;
        writer = hold_wal_writer(&persistence);
        Box::pin(commit_on_heartbeat(
            &mut partition,
            &config,
            prepare.header().op,
        ))
        .await;
        futures::join!(
            writer,
            Box::pin(settle_partition_io(&mut partition, &config))
        );
        writer = hold_wal_writer(&persistence);
    }
    writer.await;
    let journal = &partition.log.journal().inner;
    assert!(
        journal.evicted_header(1).is_some() && journal.repair_entry(1).is_none(),
        "the ring keeps op 1 as a header only"
    );

    partition.consensus.set_view(LATER_VIEW);
    partition.consensus.set_log_view(LATER_VIEW);
    if !partition.persist_superblock_if_needed().await {
        persistence
            .drain_with_timeout(compio::runtime::time::sleep)
            .await
            .unwrap();
    }
    assert!(partition.persist_superblock_if_needed().await);
    let resent = |prepare: &Message<PrepareHeader>| {
        prepare
            .clone()
            .transmute_header(|original, header: &mut PrepareHeader| {
                *header = original;
                header.view = LATER_VIEW;
            })
    };
    let acknowledged = || -> Vec<(u64, u128)> {
        sent.borrow_mut()
            .drain(..)
            .filter_map(|(_, frame)| {
                bytemuck::checked::try_from_bytes::<PrepareOkHeader>(frame.as_slice())
                    .ok()
                    .filter(|header| header.command == Command::PrepareOk)
                    .map(|header| (header.op, header.prepare_checksum))
            })
            .collect()
    };
    sent.borrow_mut().clear();

    for (prepare, body) in [(&in_memory, "in memory"), (&released, "in its segment")] {
        Box::pin(partition.on_replicate(resent(prepare))).await;
        assert_eq!(
            acknowledged(),
            vec![(prepare.header().op, prepare.header().checksum)],
            "a committed placed retransmit must be acknowledged when its body is {body}"
        );
    }

    let mut other_placement = released.clone();
    let placement_byte = size_of::<PrepareHeader>() + PLACED_BATCH_SIZE - 1;
    other_placement.as_mut_slice()[placement_byte] ^= 1;
    Box::pin(partition.on_replicate(resent(&other_placement))).await;
    assert!(
        acknowledged().is_empty(),
        "a placed batch that fails its checksum must not be acknowledged"
    );
}

#[compio::test]
async fn given_a_limit_on_the_first_batch_when_polling_placed_batches_should_refuse_a_wider_one_and_learn_its_width()
 {
    let (_directory, mut partition, encoded, _) = Box::pin(placing_partition_to_poll()).await;
    let held = pack_of(1, encoded);
    // A restart forgets what the partition committed before it.
    partition.read_policy = crate::remote_segments::ReadPolicy::default();
    for (limit, last, over_limit, widest) in [
        (held - 1, None, true, 0),
        (held, Some(RECEIVER_OPS - 1), false, encoded as u64),
    ] {
        let args = PollingArgs::new(iggy_common::PollingStrategy::offset(0), 10, false);
        let result = partition
            .build_poll_plan(PollingConsumer::Consumer(1, 0), &args, false)
            .with_first_batch_limit(Some(limit))
            .execute()
            .await;
        assert_eq!(result.first_batch_over_limit(), over_limit, "limit {limit}");
        assert_eq!(result.last_matching_offset, last, "limit {limit}");
        assert_eq!(
            partition.read_policy.widest_batch(),
            widest,
            "limit {limit}"
        );
    }
}
