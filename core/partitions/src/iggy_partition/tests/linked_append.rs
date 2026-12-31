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

//! A partition whose log a link feeds: it holds the batches of another
//! cluster at that cluster's offsets and with its timestamps.

use super::peer_log::polled;
use super::*;
use crate::{LinkedAppendError, LinkedGap, linked_request};
use iggy_binary_protocol::batch::BatchProducer;
use iggy_binary_protocol::linked::{self, LinkedStart};
use iggy_common::PollingStrategy;
use server_common::disk_io::{ByteBudget, DiskIo};

/// The other cluster stamped its batches long before this one proposes them.
const ORIGIN_TIMESTAMP: u64 = 1_700_000_000_000_000;

pub(super) fn origin_timestamp(base_offset: u64) -> u64 {
    ORIGIN_TIMESTAMP + base_offset * 1_000
}

/// A batch of `count` messages as the other cluster stored it at
/// `base_offset`, written by `producer` when it names one.
fn origin_batch_of(base_offset: u64, count: u32, producer: Option<BatchProducer>) -> Vec<u8> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut messages = IggyMessages::with_capacity(count as usize);
    for index in 0..count {
        let payload = Bytes::from(format!("origin-{base_offset}-{index}"));
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                payload_length: u32::try_from(payload.len()).unwrap(),
                ..Default::default()
            },
            payload,
            user_headers: None,
        });
    }
    let mut owned = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
    owned.header.base_offset = base_offset;
    owned.header.base_timestamp = origin_timestamp(base_offset);
    owned.header.producer = producer;
    owned.header.batch_checksum = owned.header.checksum_for_blob(&owned.blob);
    let mut batch = vec![0; COMMAND_HEADER_SIZE];
    owned.header.encode_into(&mut batch);
    batch.extend_from_slice(&owned.blob);
    batch
}

pub(super) fn origin_batch(base_offset: u64, count: u32) -> Vec<u8> {
    origin_batch_of(base_offset, count, None)
}

fn linked_partition() -> IggyPartition<IggyMessageBus> {
    let mut partition = test_partition();
    partition.set_linked(true);
    partition
}

/// Hand `batch` to `partition` and return what the entry answers at once.
pub(super) async fn hand_over<B: MessageBus>(
    partition: &mut IggyPartition<B>,
    batch: &[u8],
    gap: LinkedGap,
) -> Result<(), LinkedAppendError> {
    let request = linked_request(
        partition.namespace(),
        partition.created_revision(),
        0,
        batch,
    )
    .unwrap();
    partition.on_linked_request(request, gap, None).await
}

/// Keep committed batches in the journal until the test explicitly flushes.
async fn append_committed(partition: &mut IggyPartition<IggyMessageBus>, batches: &[Vec<u8>]) {
    for batch in batches {
        assert_eq!(hand_over(partition, batch, LinkedGap::Refuse).await, Ok(()));
    }
    let config = PartitionsConfig {
        messages_required_to_save: 10_000,
        ..repair_config()
    };
    let head = partition.consensus.sequencer().current_sequence();
    partition.consensus.advance_commit_max(head);
    for _ in 0..head {
        if partition.consensus.commit_min() == head || partition.fatal().is_some() {
            break;
        }
        partition.commit_journal(&config).await;
    }
    assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    assert_eq!(partition.consensus.commit_min(), head);
}

/// Move the committed batches from the journal to the segments.
async fn flush(partition: &mut IggyPartition<IggyMessageBus>) {
    assert_eq!(
        partition.flush_committed_messages(&repair_config()).await,
        Ok(true)
    );
}

pub(super) fn segment_bounds<B: MessageBus>(partition: &IggyPartition<B>) -> Vec<(u64, u64, bool)> {
    partition
        .log
        .segments()
        .iter()
        .map(|segment| (segment.start_offset, segment.end_offset, segment.sealed))
        .collect()
}

#[compio::test]
async fn given_a_linked_partition_when_batches_start_at_the_next_offset_should_store_them_as_the_origin_did()
 {
    let mut partition = linked_partition();
    let batches = [origin_batch(0, 2), origin_batch(2, 1), origin_batch(3, 3)];
    assert_eq!(partition.linked_next_offset(), 0);

    let (sender, committed) = consensus::oneshot_channel();
    let request = linked_request(
        partition.namespace(),
        partition.created_revision(),
        0,
        &batches[0],
    )
    .unwrap();
    assert_eq!(
        partition
            .on_linked_request(request, LinkedGap::Refuse, Some(sender))
            .await,
        Ok(())
    );
    assert_eq!(partition.linked_next_offset(), 2);
    append_committed(&mut partition, &batches[1..]).await;

    assert_eq!(committed.await.unwrap().header().status, 0);
    assert_eq!(partition.linked_next_offset(), 6);
    assert_eq!(partition.offsets().commit_offset, 5);
    // A reader gets the bytes the origin stored: its offsets, its timestamps
    // and its checksums, with nothing of the link in them.
    let (last, count, bytes) = polled(&mut partition, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(5), 6));
    assert_eq!(bytes, batches.concat());
}

#[compio::test]
async fn given_offsets_the_log_holds_when_their_batch_is_handed_over_again_should_refuse_the_repeat()
 {
    let mut partition = linked_partition();
    let batches = [origin_batch(0, 2), origin_batch(2, 1)];
    append_committed(&mut partition, &batches).await;
    let head = partition.consensus.sequencer().current_sequence();

    for repeated in &batches {
        let base_offset = BatchHeader::decode(repeated).unwrap().base_offset;
        assert_eq!(
            hand_over(&mut partition, repeated, LinkedGap::Continue).await,
            Err(LinkedAppendError::RepeatsOffsets {
                base_offset,
                next_offset: 3
            })
        );
    }

    assert_eq!(partition.consensus.sequencer().current_sequence(), head);
    assert_eq!(partition.linked_next_offset(), 3);
}

#[compio::test]
async fn given_a_batch_above_the_next_offset_when_no_gap_is_allowed_should_refuse_the_skip() {
    let mut partition = linked_partition();
    append_committed(&mut partition, &[origin_batch(0, 2)]).await;
    let head = partition.consensus.sequencer().current_sequence();

    assert_eq!(
        hand_over(&mut partition, &origin_batch(5, 1), LinkedGap::Refuse).await,
        Err(LinkedAppendError::SkipsOffsets {
            base_offset: 5,
            next_offset: 2
        })
    );

    assert_eq!(partition.consensus.sequencer().current_sequence(), head);
    // The batch in between still lands, and then the one that was early.
    append_committed(&mut partition, &[origin_batch(2, 3), origin_batch(5, 1)]).await;
    assert_eq!(partition.offsets().commit_offset, 5);
}

#[compio::test]
async fn given_an_empty_log_when_a_batch_continues_it_above_zero_should_start_the_log_there() {
    let (_directory, mut partition) = disk_poll_partition(&repair_config()).await;
    partition.set_linked(true);
    let batches = [origin_batch(100, 2), origin_batch(102, 1)];

    assert_eq!(
        hand_over(&mut partition, &batches[0], LinkedGap::Continue).await,
        Ok(())
    );
    append_committed(&mut partition, &batches[1..]).await;

    assert_eq!(partition.linked_next_offset(), 103);
    assert_eq!(partition.offsets().commit_offset, 102);
    // An offset the log never held reads on from the first one it holds.
    for offset in [0, 57, 100] {
        let (last, count, bytes) =
            polled(&mut partition, PollingStrategy::offset(offset), 100).await;
        assert_eq!((last, count), (Some(102), 3), "from offset {offset}");
        assert_eq!(bytes, batches.concat(), "from offset {offset}");
    }
    flush(&mut partition).await;
    assert_eq!(segment_bounds(&partition), [(100, 102, false)]);
}

#[compio::test]
async fn given_a_log_with_messages_when_a_batch_continues_it_after_a_gap_should_open_a_segment_at_its_base()
 {
    let (_directory, mut partition) = disk_poll_partition(&repair_config()).await;
    partition.set_linked(true);
    let batches = [origin_batch(0, 2), origin_batch(50, 2), origin_batch(52, 1)];
    append_committed(&mut partition, &batches[..1]).await;

    assert_eq!(
        hand_over(&mut partition, &batches[1], LinkedGap::Continue).await,
        Ok(())
    );
    append_committed(&mut partition, &batches[2..]).await;

    assert_eq!(partition.linked_next_offset(), 53);
    let (last, count, bytes) = polled(&mut partition, PollingStrategy::offset(0), 100).await;
    assert_eq!((last, count), (Some(52), 5));
    assert_eq!(bytes, batches.concat());
    // An offset of the gap reads on from the batch that continues the log.
    let (last, count, bytes) = polled(&mut partition, PollingStrategy::offset(17), 100).await;
    assert_eq!((last, count), (Some(52), 3));
    assert_eq!(bytes, batches[1..].concat());
    // The log only goes forward: the gap stays closed to what it skipped.
    assert_eq!(
        hand_over(&mut partition, &origin_batch(2, 1), LinkedGap::Continue).await,
        Err(LinkedAppendError::RepeatsOffsets {
            base_offset: 2,
            next_offset: 53
        })
    );
    flush(&mut partition).await;
    assert_eq!(
        segment_bounds(&partition),
        [(0, 1, true), (50, 52, false)],
        "no segment may name an offset of the gap"
    );
}

#[compio::test]
async fn given_a_partition_no_link_feeds_when_a_linked_batch_arrives_should_refuse_it() {
    let mut partition = test_partition();
    assert!(!partition.is_linked());

    assert_eq!(
        hand_over(&mut partition, &origin_batch(0, 1), LinkedGap::Refuse).await,
        Err(LinkedAppendError::NotLinked)
    );
    assert_eq!(partition.consensus.sequencer().current_sequence(), 0);

    // A backup tells by the batch, so a primary that holds the switch
    // differently gets no acknowledgement from it.
    let (mut primary, _) = recording_partition_at(0, 3);
    primary.set_linked(true);
    assert_eq!(
        hand_over(&mut primary, &origin_batch(0, 1), LinkedGap::Refuse).await,
        Ok(())
    );
    let (mut backup, _) = recording_partition_at(1, 3);
    backup.on_replicate(retained_prepare(&primary, 1)).await;
    assert_eq!(backup.consensus.sequencer().current_sequence(), 0);
    assert!(backup.log.journal().inner.repair_entry(1).is_none());
}

#[compio::test]
async fn given_a_linked_request_when_the_client_is_external_should_refuse_it_before_projection() {
    let mut partition = linked_partition();
    let request = linked_request(
        partition.namespace(),
        partition.created_revision(),
        0,
        &origin_batch(0, 1),
    )
    .unwrap()
    .transmute_header(|original, header: &mut RoutedRequestHeader| {
        *header = RoutedRequestHeader {
            client: 1,
            ..original
        };
    });

    assert_eq!(
        partition
            .on_linked_request(request, LinkedGap::Refuse, None)
            .await,
        Err(LinkedAppendError::NotLinkedBatch)
    );
    assert_eq!(partition.consensus.sequencer().current_sequence(), 0);
}

#[compio::test]
async fn given_a_linked_partition_when_a_client_sends_should_refuse_the_send() {
    let mut partition = linked_partition();
    append_committed(&mut partition, &[origin_batch(0, 2)]).await;
    let head = partition.consensus.sequencer().current_sequence();
    let namespace = partition.namespace();
    let mut send = checksumless_send_request(namespace, 1);
    send.as_mut_slice()[size_of::<RoutedRequestHeader>()..]
        .copy_from_slice(&build_segment_record(namespace, 0));

    let (sender, refusal) = consensus::oneshot_channel();
    partition.on_request(send, Some(sender)).await;

    assert_eq!(partition.consensus.sequencer().current_sequence(), head);
    assert_eq!(
        refusal.await.unwrap().header().status,
        IggyError::FeatureUnavailable.as_code()
    );
    // Nor does a prepare of a client's batch pass a replica of it.
    let (mut backup, _) = recording_partition_at(1, 3);
    backup.set_linked(true);
    backup
        .on_replicate(stamped_segment_prepare(1, 0, 0, b"client", 1_000))
        .await;
    assert_eq!(backup.consensus.sequencer().current_sequence(), 0);
}

#[compio::test]
async fn direct_linked_polls_charge_replacement_headers_and_continue_from_a_short_last_reply() {
    let mut partition = linked_partition();
    partition.set_disk_io(DiskIo::Direct);
    let batches = [origin_batch(0, 1), origin_batch(1, 1), origin_batch(2, 1)];
    append_committed(&mut partition, &batches).await;
    let consumer = PollingConsumer::Consumer(1, 0);
    let bytes = MESSAGE_ALIGN * 4;
    let budget = ByteBudget::new(bytes as u64);
    for (offset, batch) in batches.iter().enumerate() {
        let strategy = if offset == 0 {
            PollingStrategy::last()
        } else {
            PollingStrategy::offset(offset as u64)
        };
        let args = PollingArgs::new(strategy, 3, false);
        let result = partition
            .build_poll_plan_within(consumer, &args, true, bytes)
            .execute_resident();
        assert_eq!(result.message_count(), 1);
        assert_eq!(result.last_matching_offset(), Some(offset as u64));
        assert_eq!(result.truncated(), offset + 1 < batches.len());
        assert!(result.retained_bytes() <= bytes);
        let reply = result
            .reserve_reply(budget.try_acquire(0).unwrap())
            .unwrap()
            .finish()
            .await;
        let bytes: Vec<_> = reply
            .fragments
            .iter()
            .flat_map(|fragment| fragment.as_slice().iter().copied())
            .collect();
        assert_eq!(&bytes, batch);
    }
}

#[compio::test]
async fn given_linked_batches_when_polling_by_timestamp_should_read_by_the_origin_timestamps() {
    let (_directory, mut partition) = disk_poll_partition(&repair_config()).await;
    partition.set_linked(true);
    let batches = [origin_batch(0, 2), origin_batch(2, 2), origin_batch(4, 2)];
    append_committed(&mut partition, &batches).await;
    // The prepares were stamped by this cluster, long after the origin.
    let prepare_timestamp = retained_prepare(&partition, 2).header().timestamp;
    assert_ne!(prepare_timestamp, origin_timestamp(2));

    let from_second = PollingStrategy::timestamp(IggyTimestamp::from(origin_timestamp(2)));
    let (last, count, bytes) = polled(&mut partition, from_second, 100).await;

    assert_eq!((last, count), (Some(5), 4));
    assert_eq!(bytes, batches[1..].concat());
    let after_all = PollingStrategy::timestamp(IggyTimestamp::from(origin_timestamp(4) + 1));
    let (_, count, _) = polled(&mut partition, after_all, 100).await;
    assert_eq!(count, 0);
    flush(&mut partition).await;
    let segment = partition.log.active_segment();
    assert_eq!(
        (segment.start_timestamp, segment.max_timestamp),
        (origin_timestamp(0), origin_timestamp(4)),
        "retention by age reads the timestamps of the segment"
    );
}

#[compio::test]
async fn given_origin_producers_when_their_batches_are_linked_should_record_them_and_refuse_none() {
    const PRODUCER_ID: u64 = 9;
    let mut partition = linked_partition();
    // The origin admitted these: a first sequence above zero, as after its
    // retention dropped the producer's first batches, and a sequence the
    // producer table would call a duplicate.
    let batches = [
        origin_batch_of(0, 2, BatchProducer::new(PRODUCER_ID, 0, 5)),
        origin_batch_of(2, 2, BatchProducer::new(PRODUCER_ID, 0, 5)),
        origin_batch_of(4, 1, BatchProducer::new(PRODUCER_ID, 0, 40)),
    ];

    append_committed(&mut partition, &batches).await;

    assert_eq!(partition.offsets().commit_offset, 4);
    let (_, entry) = partition
        .producers
        .entries()
        .find(|(producer_id, _)| *producer_id == PRODUCER_ID)
        .expect("the producer of a linked batch is recorded");
    assert_eq!(entry.batches().last().unwrap().base_offset, 4);
}

#[compio::test]
async fn given_a_linked_backup_when_prepares_arrive_should_take_only_the_batch_that_continues_its_log()
 {
    let (mut primary, _) = recording_partition_at(0, 3);
    primary.set_linked(true);
    let batches = [origin_batch(0, 2), origin_batch(2, 1), origin_batch(40, 2)];
    for batch in &batches[..2] {
        assert_eq!(
            hand_over(&mut primary, batch, LinkedGap::Refuse).await,
            Ok(())
        );
    }
    assert_eq!(
        hand_over(&mut primary, &batches[2], LinkedGap::Continue).await,
        Ok(())
    );
    let (mut backup, _) = recording_partition_at(1, 3);
    backup.set_linked(true);

    for op in 1..=3 {
        backup.on_replicate(retained_prepare(&primary, op)).await;
    }

    // The batch keeps the timestamp of the origin, which is not the prepare's.
    let journaled = retained_prepare(&backup, 1);
    assert_ne!(journaled.header().timestamp, origin_timestamp(0));
    assert_eq!(backup.consensus.sequencer().current_sequence(), 3);
    assert_eq!(backup.linked_next_offset(), 42);
    for op in 1..=3 {
        assert_eq!(
            retained_prepare(&backup, op).as_slice(),
            retained_prepare(&primary, op).as_slice(),
            "op {op}"
        );
    }
    let after_gap = retained_prepare(&backup, 3);
    assert_eq!(
        linked::linked_start(&after_gap.as_slice()[size_of::<PrepareHeader>()..]),
        Some(LinkedStart::AfterGap { gap_start: 3 })
    );
}

#[compio::test]
async fn given_a_linked_prepare_that_does_not_continue_the_log_when_a_backup_gets_it_should_withhold_it()
 {
    // The prepares of a primary whose log continues at offset 7.
    let (mut ahead, _) = recording_partition_at(0, 3);
    ahead.set_linked(true);
    assert_eq!(
        hand_over(&mut ahead, &origin_batch(7, 1), LinkedGap::Continue).await,
        Ok(())
    );
    assert_eq!(
        hand_over(&mut ahead, &origin_batch(8, 1), LinkedGap::Refuse).await,
        Ok(())
    );
    let next_at_eight = retained_prepare(&ahead, 2);
    let (mut backup, _) = recording_partition_at(1, 3);
    backup.set_linked(true);

    // Its op is the next one, but its batch is marked to start where this
    // replica's log ends, and that is offset 0.
    backup
        .on_replicate(
            next_at_eight.transmute_header(|mut header, next: &mut PrepareHeader| {
                header.op = 1;
                header.parent = 0;
                header.checksum = header.identity_checksum();
                *next = header;
            }),
        )
        .await;

    assert_eq!(backup.consensus.sequencer().current_sequence(), 0);
    assert_eq!(backup.linked_next_offset(), 0);
}

/// What a restart does with the linked prepares its WAL holds: it journals
/// them through the repair path, at the offsets their batches carry, and the
/// segment recovery then reads the batches the segment file holds.
#[compio::test]
async fn given_a_linked_partition_with_files_when_its_wal_is_replayed_should_hold_the_batches_at_their_offsets()
 {
    const OPS: u64 = 3;
    const SEGMENT_BYTES: u64 = 16 * 1024 * 1024;
    let (mut primary, _) = recording_partition_at(0, 3);
    primary.set_linked(true);
    let batches = [origin_batch(0, 2), origin_batch(2, 3), origin_batch(5, 1)];
    for batch in &batches {
        assert_eq!(
            hand_over(&mut primary, batch, LinkedGap::Refuse).await,
            Ok(())
        );
    }
    let directory = tempfile::tempdir().unwrap();
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut config = repair_config();
    config.path_layout.streams_root = directory.path().to_string_lossy().into_owned();
    let partition_path = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&partition_path).unwrap();
    let (mut partition, _) = recording_partition_at(0, 1);
    partition.set_linked(true);
    set_offset_dirs_under(&mut partition, Path::new(&partition_path));
    partition.set_partition_dir(partition_path);
    partition.runtime_options.durability = Replicated;
    partition.runtime_options.segment_size = Some(IggyByteSize::from(SEGMENT_BYTES));
    partition.log.active_segment_mut().max_size = IggyByteSize::from(SEGMENT_BYTES);
    partition.open_persistence().await.unwrap();
    partition.log.retire_front().unwrap();
    partition.install_empty_segment(&config, 0).await.unwrap();
    let persistence = Rc::clone(partition.persistence.as_ref().unwrap());

    let mut stored = Vec::new();
    for op in 1..=OPS {
        let prepare = retained_prepare(&primary, op);
        stored.extend_from_slice(&prepare.as_slice()[size_of::<PrepareHeader>()..]);
        persistence
            .append(prepare.clone().into_frozen(), false)
            .unwrap();
        partition
            .append_repaired_send_messages(prepare)
            .await
            .unwrap();
    }
    assert!(persistence.start());
    Rc::clone(&persistence).run().await;
    partition.consensus.restore_commit_state(OPS, OPS);
    partition.consensus.sequencer().set_sequence(OPS);
    assert!(
        partition
            .commit_messages_inner(&config, true, OPS)
            .await
            .unwrap()
    );

    assert_eq!(partition.linked_next_offset(), 6);
    // The segment holds each batch as its prepare carried it, marked linked,
    // so a later replay or a state transfer tells it from a client's batch.
    assert_eq!(
        std::fs::read(config.get_messages_path(1, 1, 0, 0)).unwrap(),
        stored
    );
    assert_ne!(stored, batches.concat());
    // A reader of the segment file gets the bytes of the origin all the same.
    let args = PollingArgs::new(PollingStrategy::offset(0), 100, false);
    let plan = partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, true);
    assert!(matches!(plan.tier, PollTier::Disk { .. }));
    let result = plan.execute().await;
    assert_eq!(result.last_matching_offset, Some(5));
    let completion = partition.complete_poll(result).unwrap();
    let polled: Vec<_> = completion
        .fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect();
    assert_eq!(polled, batches.concat());

    persistence.request_checkpoint();
    partition.checkpoint_persistence(&config).await;
    persistence.drain().await.unwrap();
    let checkpoint = persistence.segment_checkpoint();
    drop(partition);
    drop(persistence);
    let recovered = crate::segment_recovery::load_persisted_segments_with_checkpoint(
        &config,
        namespace,
        IggyByteSize::from(SEGMENT_BYTES),
        false,
        &PartitionStats::default(),
        checkpoint,
    )
    .await
    .unwrap()
    .segments;
    assert_eq!(recovered.len(), 1);
    assert_eq!(
        (
            recovered[0].segment.start_offset,
            recovered[0].segment.end_offset
        ),
        (0, 5)
    );
    assert_eq!(recovered[0].segment.max_timestamp, origin_timestamp(5));
}

#[compio::test]
async fn given_a_replica_with_the_switch_off_when_replaying_a_linked_prepare_should_refuse_it() {
    let (mut primary, _) = recording_partition_at(0, 3);
    primary.set_linked(true);
    assert_eq!(
        hand_over(&mut primary, &origin_batch(0, 2), LinkedGap::Refuse).await,
        Ok(())
    );
    let (mut replica, _) = recording_partition_at(1, 3);

    assert_eq!(
        replica
            .append_repaired_send_messages(retained_prepare(&primary, 1))
            .await,
        Err(IggyError::CannotAppendMessage)
    );
    assert_eq!(replica.linked_next_offset(), 0);
}
