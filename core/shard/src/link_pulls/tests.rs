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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use std::time::{Duration, Instant};

use consensus::{JoinMode, PartitionsHandle};
use iggy_binary_protocol::PartitionContext;
use iggy_binary_protocol::batch::{
    BATCH_HEADER_SIZE, BATCH_MESSAGE_HEADER_SIZE, BatchHeader, calculate_batch_checksum,
};
use iggy_binary_protocol::responses::messages::poll_messages::PollMessagesResponseHeader;
use iggy_binary_protocol::responses::partitions::PartitionEndResponse;
use iggy_common::{GeoMode, IggyError, ResourceOptions, calculate_checksum};
use partitions::{LINK_NOTHING_PULLED, LinkedAppendError};
use peer_link::testing::peer_session;
use peer_link::{FetchedBatch, FetchedPartition, LinkError};
use server_common::iobuf::Owned;
use server_common::sharding::IggyNamespace;

use super::follow::{
    AfterHandover, NextRead, PartitionFollow, PositionPacer, Probed, Skip, SkipReason, Step,
};
use super::task::{is_refused_store, named_end, plain_reads_for, probed};
use super::{
    BucketFence, Handover, HandoverGap, HandoverStop, LinkedLogView, LinkedLogs, PullState,
};
use crate::metrics::{LinkedPartitionLabel, ShardMetrics};
use crate::partition_placement_tests::{PlacementShard, insert, owner};
use crate::peers::{PeerIdentity, PeerStatus, SharedPeerStatus};
use crate::{LifecycleFrame, PartitionRead, PartitionReadReply, ShardFrame, channel};

/// One batch record of `count` messages from `base_offset`, starting at its
/// message `first_delta` as a read that began inside the batch returns it.
pub(super) fn record(partition_id: u64, base_offset: u64, first_delta: u32, count: u32) -> Vec<u8> {
    let mut blob = Vec::new();
    for position in 0..count {
        let delta = first_delta + position;
        let payload = format!("message {}", base_offset + u64::from(delta));
        let mut frame = vec![0_u8; BATCH_MESSAGE_HEADER_SIZE];
        frame[8..24].copy_from_slice(&u128::from(base_offset + u64::from(delta)).to_le_bytes());
        frame[24..28].copy_from_slice(&delta.to_le_bytes());
        frame[28..32].copy_from_slice(&(delta * 10).to_le_bytes());
        frame[36..40].copy_from_slice(&u32::try_from(payload.len()).unwrap().to_le_bytes());
        frame.extend_from_slice(payload.as_bytes());
        let checksum = calculate_checksum(&frame[8..]);
        frame[..8].copy_from_slice(&checksum.to_le_bytes());
        blob.extend_from_slice(&frame);
    }
    let mut header = BatchHeader::new(
        partition_id,
        1_000,
        (BATCH_HEADER_SIZE + blob.len()) as u64,
        count,
    );
    header.base_offset = base_offset;
    header.base_timestamp = 5_000;
    header.batch_checksum = calculate_batch_checksum(&header, &blob);
    let mut record = vec![0_u8; BATCH_HEADER_SIZE];
    header.encode_into(&mut record);
    record.extend_from_slice(&blob);
    record
}

fn piece(base_offset: u64, first_delta: u32, count: u32) -> FetchedBatch {
    let mut buffer = Owned::zeroed(FetchedBatch::HEADER_ROOM);
    buffer.extend_from_slice(&record(0, base_offset, first_delta, count));
    FetchedBatch::from_buffer(buffer).unwrap()
}

fn batch(base_offset: u64, count: u32) -> FetchedBatch {
    piece(base_offset, 0, count)
}

pub(super) fn piece_of(base_offset: u64, count: u32) -> FetchedBatch {
    batch(base_offset, count)
}

/// A reply of a partition whose last committed offset is `current_offset`.
fn reply(batches: Vec<FetchedBatch>, current_offset: u64, next_offset: u64) -> FetchedPartition {
    FetchedPartition {
        partition_id: 0,
        status: Ok(()),
        current_offset,
        next_offset,
        messages_count: batches
            .iter()
            .map(|batch| batch.header().message_count)
            .sum(),
        context: PartitionContext::default(),
        batches,
    }
}

fn failed(error: LinkError) -> FetchedPartition {
    FetchedPartition {
        status: Err(error),
        ..reply(Vec::new(), 0, 0)
    }
}

fn spans(step: &Step) -> Vec<(u64, u64, HandoverGap)> {
    step.handovers
        .iter()
        .map(|handover| {
            (
                handover.batch.first_offset(),
                handover.batch.end_offset(),
                handover.gap,
            )
        })
        .collect()
}

/// Read from where the follow says for a shadow at `shadow_next`, and take
/// `fetched` as the reply.
fn read(follow: &mut PartitionFollow, shadow_next: u64, fetched: FetchedPartition) -> Step {
    let from = follow.fetch_from(shadow_next);
    follow.on_fetched(shadow_next, from, fetched)
}

#[test]
fn given_batches_at_the_shadows_end_when_read_should_hand_them_over_in_order() {
    let mut follow = PartitionFollow::new();
    assert_eq!(follow.fetch_from(10), 10);

    let step = read(
        &mut follow,
        10,
        reply(vec![batch(10, 2), batch(12, 3)], 14, 15),
    );

    assert_eq!(
        spans(&step),
        [(10, 12, HandoverGap::Next), (12, 15, HandoverGap::Next)]
    );
    assert_eq!(step.skipped(), 0);
    assert_eq!(step.next, NextRead::Now);
    assert_eq!(follow.state(), PullState::Pulling);
    assert_eq!(follow.origin_end(), Some(15));
    assert_eq!(follow.fetch_from(15), 15);
}

#[test]
fn given_a_shadow_at_the_origins_end_when_the_read_comes_back_empty_should_read_again_at_once() {
    let mut follow = PartitionFollow::new();

    let step = read(&mut follow, 15, reply(Vec::new(), 14, 15));

    assert!(step.handovers.is_empty());
    assert_eq!(step.skipped(), 0);
    assert_eq!(step.starts_at, None);
    assert_eq!(step.next, NextRead::Now);
    assert_eq!(follow.state(), PullState::Pulling);
    assert_eq!(follow.fetch_from(15), 15);
}

#[test]
fn given_a_batch_that_a_read_cut_when_the_rest_arrives_should_hand_over_the_joined_batch() {
    let mut follow = PartitionFollow::new();

    // The read stopped at a limit inside the batch 10..13.
    let step = read(&mut follow, 10, reply(vec![piece(10, 0, 1)], 20, 11));
    assert!(step.handovers.is_empty());
    assert_eq!(follow.fetch_from(10), 11);

    let step = read(&mut follow, 10, reply(vec![piece(10, 1, 2)], 12, 13));

    assert_eq!(spans(&step), [(10, 13, HandoverGap::Next)]);
    let joined = &step.handovers[0].batch;
    assert!(!joined.is_head_cut());
    assert_eq!(joined.header().message_count, 3);
    assert_eq!(joined.bytes(), record(0, 10, 0, 3));
    assert_eq!(step.skipped(), 0);
}

#[test]
fn given_a_cut_batch_whose_rest_the_origin_removed_when_the_read_comes_back_empty_should_skip_the_whole_batch()
 {
    let mut follow = PartitionFollow::new();
    // The read stopped at a limit inside the batch 10..14.
    let step = read(&mut follow, 10, reply(vec![piece(10, 0, 2)], 13, 12));
    assert!(step.handovers.is_empty());
    assert_eq!(follow.fetch_from(10), 12);

    // Retention removed the segment of the batch before the rest was read.
    let step = read(&mut follow, 10, reply(Vec::new(), 13, 14));

    assert_eq!(spans(&step), []);
    assert_eq!(step.proven, []);
    assert_eq!(step.next, NextRead::Now);
    assert_eq!(follow.fetch_from(10), 10);

    let step = read(&mut follow, 10, reply(Vec::new(), 13, 14));

    assert_eq!(spans(&step), []);
    assert_eq!(step.skipped(), 0, "no batch skips the gap yet");
    let skip = step.proven[0];
    assert_eq!(
        (skip.from, skip.to, skip.reason),
        (10, 14, SkipReason::Gone)
    );
    assert_eq!(follow.fetch_from(10), 14);
}

#[test]
fn given_a_cut_batch_prefix_when_a_restored_origin_ends_with_it_should_read_again_from_the_shadows_next_offset()
 {
    let mut follow = PartitionFollow::new();
    // The read stopped at a limit inside the batch 10..14.
    let step = read(&mut follow, 10, reply(vec![piece(10, 0, 2)], 14, 12));
    assert!(step.handovers.is_empty());
    assert_eq!(follow.fetch_from(10), 12);

    // The origin came back from an older state whose log ends at 11.
    let step = read(&mut follow, 10, reply(Vec::new(), 11, 12));

    assert_eq!(spans(&step), []);
    assert_eq!(step.proven, []);
    assert_eq!(step.next, NextRead::Now);
    assert_eq!(follow.fetch_from(10), 10);

    let step = read(&mut follow, 10, reply(vec![batch(10, 2)], 11, 12));

    assert_eq!(spans(&step), [(10, 12, HandoverGap::Next)]);
}

#[test]
fn given_a_batch_the_shadow_holds_when_read_or_refused_should_read_on_from_the_logs_end() {
    let mut follow = PartitionFollow::new();

    // The shadow holds 10..12 already.
    let step = read(
        &mut follow,
        12,
        reply(vec![batch(10, 2), batch(12, 1)], 12, 13),
    );
    assert_eq!(spans(&step), [(12, 13, HandoverGap::Next)]);

    // Another pull appended the batch first.
    let next = follow.on_refused(LinkedAppendError::RepeatsOffsets {
        base_offset: 12,
        next_offset: 13,
    });
    assert_eq!(next, NextRead::Now);
    assert_eq!(follow.fetch_from(13), 13);
}

#[test]
fn given_a_refusal_for_skipped_offsets_when_handled_should_drop_the_held_piece_and_read_from_the_logs_end()
 {
    let mut follow = PartitionFollow::new();
    let step = read(
        &mut follow,
        0,
        reply(vec![batch(0, 2), piece(2, 0, 1)], 9, 3),
    );
    assert_eq!(spans(&step), [(0, 2, HandoverGap::Next)]);
    assert_eq!(
        follow.fetch_from(2),
        3,
        "the piece of 2.. waits for its rest"
    );

    // The batch 0..2 did not reach the log.
    let next = follow.on_refused(LinkedAppendError::SkipsOffsets {
        base_offset: 2,
        next_offset: 0,
    });

    assert_eq!(next, NextRead::AfterBackoff);
    assert_eq!(follow.fetch_from(0), 0);
}

#[test]
fn given_batches_the_partition_denies_when_the_next_read_is_due_should_back_off_longer_each_time_until_a_commit()
 {
    let (min, max) = (Duration::from_millis(50), Duration::from_secs(5));
    let mut follow = PartitionFollow::new();
    let step = read(&mut follow, 10, reply(vec![batch(10, 2)], 11, 12));
    assert_eq!(spans(&step), [(10, 12, HandoverGap::Next)]);

    follow.on_not_committed();

    assert_eq!(follow.next_read(step.next), NextRead::AfterBackoff);
    assert_eq!(follow.backoff(min, max), min);
    assert_eq!(
        follow.next_read(NextRead::Now),
        NextRead::Now,
        "one denial defers one read"
    );

    // The origin answers, and the partition denies the same batch again.
    let step = read(&mut follow, 10, reply(vec![batch(10, 2)], 11, 12));
    follow.on_not_committed();
    assert_eq!(follow.next_read(step.next), NextRead::AfterBackoff);
    assert_eq!(follow.backoff(min, max), min * 2);
    for _ in 0..20 {
        follow.on_not_committed();
    }
    assert_eq!(follow.backoff(min, max), max);

    follow.on_committed();

    assert_eq!(follow.next_read(NextRead::Now), NextRead::Now);
    assert_eq!(follow.backoff(min, max), min);
}

#[test]
fn given_a_batch_the_partition_denies_during_a_handover_when_reads_are_planned_should_hold_them_until_the_backoff_is_set()
 {
    let mut follow = PartitionFollow::new();
    assert!(!follow.holds_reads());

    follow.on_not_committed();
    follow.on_not_committed();

    assert!(follow.holds_reads(), "a pipeline sends no read behind it");
    assert_eq!(follow.next_read(NextRead::Now), NextRead::AfterBackoff);
    assert!(
        !follow.holds_reads(),
        "the backoff now keeps the reads apart"
    );

    follow.on_not_committed();
    follow.on_committed();

    assert!(!follow.holds_reads());
    assert_eq!(follow.next_read(NextRead::Now), NextRead::Now);
}

#[test]
fn given_an_empty_shadow_when_the_origin_starts_above_zero_should_start_there_without_a_skip() {
    let mut follow = PartitionFollow::new();

    // A read below the first offset the origin holds points past it.
    let step = read(&mut follow, 0, reply(Vec::new(), 149, 100));
    assert!(step.handovers.is_empty());
    assert_eq!(step.starts_at, Some(100));
    assert_eq!(step.skipped(), 0);
    assert_eq!(follow.fetch_from(0), 100);

    let step = read(&mut follow, 0, reply(vec![batch(100, 5)], 104, 105));

    assert_eq!(
        spans(&step),
        [(100, 105, HandoverGap::AfterGap { from: 0 })]
    );
    assert_eq!(step.starts_at, None, "reported once");
    assert_eq!(step.skipped(), 0);
}

#[test]
fn given_an_empty_shadow_when_the_first_reply_starts_above_zero_should_start_at_its_first_batch() {
    let mut follow = PartitionFollow::new();

    let step = read(&mut follow, 0, reply(vec![batch(40, 2)], 41, 42));

    assert_eq!(spans(&step), [(40, 42, HandoverGap::AfterGap { from: 0 })]);
    assert_eq!(step.starts_at, Some(40));
    assert_eq!(step.skipped(), 0);
}

#[test]
fn given_an_empty_shadow_whose_origin_held_nothing_when_the_origin_then_starts_above_zero_should_count_the_skip()
 {
    let mut follow = PartitionFollow::new();

    let step = read(&mut follow, 0, failed(LinkError::NotRead));
    assert_eq!(
        step.next,
        NextRead::Probe,
        "the probe finds where it starts"
    );
    let empty = Probed {
        current_offset: 0,
        found: false,
        end: None,
    };
    assert_eq!(follow.on_probed(0, 0, empty), NextRead::Now);

    // The origin then took 0 to 70 and removed 0 to 65 while the link was
    // down.
    let step = read(&mut follow, 0, reply(vec![batch(66, 5)], 70, 71));

    assert_eq!(spans(&step), [(66, 71, HandoverGap::AfterGap { from: 0 })]);
    assert_eq!(step.starts_at, None);
    let gone = Skip {
        from: 0,
        to: 66,
        reason: SkipReason::Gone,
    };
    assert_eq!(carried(&step), [gone]);
    assert_eq!(step.proven, [gone]);
}

#[test]
fn given_an_empty_shadow_whose_origin_removed_all_it_held_when_it_then_starts_there_should_start_without_a_skip()
 {
    let mut follow = PartitionFollow::new();
    let _: Step = read(&mut follow, 0, failed(LinkError::NotRead));
    let emptied = Probed {
        current_offset: 99,
        found: false,
        end: None,
    };
    assert_eq!(follow.on_probed(0, 0, emptied), NextRead::Now);
    let step = read(&mut follow, 0, failed(LinkError::NotRead));
    assert_eq!(step.next, NextRead::Now, "one probe finds the start");

    let step = read(&mut follow, 0, reply(vec![batch(100, 5)], 104, 105));

    assert_eq!(
        spans(&step),
        [(100, 105, HandoverGap::AfterGap { from: 0 })]
    );
    assert_eq!(step.starts_at, Some(100));
    assert_eq!(step.skipped(), 0);
}

#[test]
fn given_an_empty_shadow_that_started_when_a_later_read_proves_more_gone_should_count_the_skip() {
    let mut follow = PartitionFollow::new();
    let step = read(&mut follow, 0, reply(Vec::new(), 149, 100));
    assert_eq!(step.starts_at, Some(100));
    assert_eq!(follow.on_link_failed(), NextRead::AfterBackoff);

    // The origin removed 100 to 129 before the link came back.
    let step = read(&mut follow, 0, reply(vec![batch(130, 5)], 134, 135));

    assert_eq!(
        spans(&step),
        [(130, 135, HandoverGap::AfterGap { from: 0 })]
    );
    assert_eq!(step.starts_at, None, "reported once");
    let gone = Skip {
        from: 100,
        to: 130,
        reason: SkipReason::Gone,
    };
    assert_eq!(carried(&step), [gone]);
    assert_eq!(step.proven, [gone]);
}

#[test]
fn given_a_gap_in_the_middle_when_the_origin_proves_it_gone_should_continue_after_it_and_report_it()
{
    let mut follow = PartitionFollow::new();

    let step = read(&mut follow, 50, reply(Vec::new(), 99, 80));
    assert!(step.handovers.is_empty());
    assert_eq!(step.skipped(), 0, "no batch skips the gap yet");
    assert_eq!(follow.fetch_from(50), 80);

    let step = read(&mut follow, 50, reply(vec![batch(80, 4)], 83, 84));
    assert_eq!(spans(&step), [(80, 84, HandoverGap::AfterGap { from: 50 })]);
    assert_eq!(step.handovers[0].skips.len(), 1);
    let skip = step.handovers[0].skips[0];
    assert_eq!(
        (skip.from, skip.to, skip.reason),
        (50, 80, SkipReason::Gone)
    );
    assert_eq!(step.skipped(), 30);
    assert_eq!(follow.fetch_from(84), 84);
}

/// The offsets that the skips of the first `committed` handovers of `step`
/// count: the pull reports a skip once its batch commits.
fn counted(step: &Step, committed: usize) -> u64 {
    step.handovers
        .iter()
        .take(committed)
        .flat_map(|handover| &handover.skips)
        .map(Skip::offsets)
        .sum()
}

/// The skips that the handovers of `step` carry, to count once they commit.
fn carried(step: &Step) -> Vec<Skip> {
    step.handovers
        .iter()
        .flat_map(|handover| handover.skips.iter().copied())
        .collect()
}

#[test]
fn given_a_post_gap_batch_that_did_not_commit_when_read_again_should_count_the_skip_once_at_the_commit()
 {
    // The origin proves offsets 50..80 gone with a reply of no records
    // before the batch past the gap, or with that batch as the first of the
    // reply that hands it over.
    for (case, proven_alone) in [("a reply of no records", true), ("the handover", false)] {
        let mut follow = PartitionFollow::new();
        if proven_alone {
            let step = read(&mut follow, 50, reply(Vec::new(), 99, 80));
            assert_eq!(step.skipped(), 0, "{case}");
        }
        let step = read(&mut follow, 50, reply(vec![batch(80, 4)], 83, 84));
        assert_eq!(
            spans(&step),
            [(80, 84, HandoverGap::AfterGap { from: 50 })],
            "{case}"
        );
        assert_eq!(step.skipped(), 30, "{case}: the batch carries the skip");

        // The partition did not commit the batch, so the shadow stays at 50
        // and reads the same batch again, past the gap it remembers or from
        // the shadow's end.
        follow.on_not_committed();
        let from = follow.fetch_from(50);
        assert_eq!(from, if proven_alone { 80 } else { 50 }, "{case}");
        let again = follow.on_fetched(50, from, reply(vec![batch(80, 4)], 83, 84));

        assert_eq!(
            spans(&again),
            [(80, 84, HandoverGap::AfterGap { from: 50 })],
            "{case}"
        );
        assert_eq!(
            counted(&step, 0) + counted(&again, 1),
            30,
            "{case}: only the batch that commits counts the skip"
        );
    }
}

#[test]
fn given_a_gap_proven_again_after_the_batch_past_it_did_not_commit_when_read_should_log_the_range_once()
 {
    for (case, proven_alone) in [("a reply of no records", true), ("the handover", false)] {
        let mut follow = PartitionFollow::new();
        let mut logged = Vec::new();
        if proven_alone {
            logged.extend(read(&mut follow, 50, reply(Vec::new(), 99, 80)).proven);
        }
        let step = read(&mut follow, 50, reply(vec![batch(80, 4)], 83, 84));
        logged.extend(step.proven);

        follow.on_not_committed();
        let from = follow.fetch_from(50);
        let again = follow.on_fetched(50, from, reply(vec![batch(80, 4)], 83, 84));
        assert_eq!(again.skipped(), 30, "{case}: the batch carries the skip");
        logged.extend(again.proven);
        // The origin removed more in the meantime, which the next proof
        // logs from where the last one ended.
        follow.on_not_committed();
        let from = follow.fetch_from(50);
        let further = follow.on_fetched(50, from, reply(vec![batch(90, 4)], 93, 94));
        logged.extend(further.proven);

        assert_eq!(
            logged
                .iter()
                .map(|skip| (skip.from, skip.to, skip.reason))
                .collect::<Vec<_>>(),
            [(50, 80, SkipReason::Gone), (80, 90, SkipReason::Gone)],
            "{case}: the proof logs each range once, whether its batch commits or not"
        );
    }
}

#[test]
fn given_a_denied_post_gap_batch_and_a_refused_next_one_when_read_again_should_count_the_skip_once_at_the_commit()
 {
    for (case, proven_alone) in [("a reply of no records", true), ("the handover", false)] {
        let mut follow = PartitionFollow::new();
        if proven_alone {
            let step = read(&mut follow, 50, reply(Vec::new(), 99, 80));
            assert_eq!(step.skipped(), 0, "{case}");
        }
        let step = read(
            &mut follow,
            50,
            reply(vec![batch(80, 4), batch(84, 2)], 85, 86),
        );
        assert_eq!(
            spans(&step),
            [
                (80, 84, HandoverGap::AfterGap { from: 50 }),
                (84, 86, HandoverGap::Next)
            ],
            "{case}"
        );
        assert_eq!(
            step.skipped(),
            30,
            "{case}: the first batch carries the skip"
        );

        // The free-space reserve denies the first batch, so the second does
        // not continue the log and the partition refuses it.
        let refused = Some(HandoverStop::Refused(LinkedAppendError::SkipsOffsets {
            base_offset: 84,
            next_offset: 50,
        }));
        assert!(matches!(
            follow.after_handover(refused, step.next),
            AfterHandover::Read(NextRead::AfterBackoff)
        ));
        follow.on_not_committed();
        let from = follow.fetch_from(50);
        assert_eq!(from, 50, "{case}: the refusal forgets the gap");
        let again = follow.on_fetched(50, from, reply(vec![batch(80, 4), batch(84, 2)], 85, 86));

        assert_eq!(spans(&again), spans(&step), "{case}");
        assert_eq!(
            counted(&step, 0) + counted(&again, 2),
            30,
            "{case}: only the batch that commits counts the skip"
        );
    }
}

#[test]
fn given_a_proposed_post_gap_batch_that_rolls_back_when_read_again_should_count_the_skip_once_at_the_commit()
 {
    for (case, proven_alone) in [("a reply of no records", true), ("the handover", false)] {
        let mut follow = PartitionFollow::new();
        if proven_alone {
            let step = read(&mut follow, 50, reply(Vec::new(), 99, 80));
            assert_eq!(step.skipped(), 0, "{case}");
        }
        let step = read(&mut follow, 50, reply(vec![batch(80, 4)], 83, 84));
        assert_eq!(step.skipped(), 30, "{case}: the batch carries the skip");
        assert!(matches!(
            follow.after_handover(None, step.next),
            AfterHandover::Read(NextRead::Now)
        ));

        // The proposed batch moves the shadow's next offset to 84, where the
        // next read starts, and then a view change rolls it back.
        assert_eq!(follow.fetch_from(84), 84, "{case}");
        follow.on_not_committed();
        let from = follow.fetch_from(50);
        assert_eq!(from, 50, "{case}: the read past the batch forgot the gap");
        let again = follow.on_fetched(50, from, reply(vec![batch(80, 4)], 83, 84));

        assert_eq!(
            spans(&again),
            [(80, 84, HandoverGap::AfterGap { from: 50 })],
            "{case}"
        );
        assert_eq!(
            counted(&step, 0) + counted(&again, 1),
            30,
            "{case}: only the batch that commits counts the skip"
        );
    }
}

#[test]
fn given_a_reply_whose_first_batch_starts_above_the_read_when_read_should_continue_after_the_gap() {
    let mut follow = PartitionFollow::new();

    let step = read(
        &mut follow,
        50,
        reply(vec![batch(70, 2), batch(72, 1)], 72, 73),
    );

    assert_eq!(
        spans(&step),
        [
            (70, 72, HandoverGap::AfterGap { from: 50 }),
            (72, 73, HandoverGap::Next)
        ]
    );
    assert_eq!(step.skipped(), 20);
}

#[test]
fn given_a_hole_between_batches_of_one_reply_when_read_should_hand_over_up_to_it_and_read_again() {
    let mut follow = PartitionFollow::new();

    let step = read(
        &mut follow,
        10,
        reply(vec![batch(10, 2), batch(20, 2)], 21, 22),
    );

    assert_eq!(spans(&step), [(10, 12, HandoverGap::Next)]);
    assert_eq!(step.skipped(), 0, "nothing proves 12..20 gone");
    assert_eq!(step.next, NextRead::Now);
    assert_eq!(follow.fetch_from(12), 12);
}

#[test]
fn given_a_batch_inside_which_the_shadow_ends_when_read_should_skip_the_batch_and_report_it() {
    let mut follow = PartitionFollow::new();

    let step = read(
        &mut follow,
        12,
        reply(vec![piece(10, 2, 3), batch(15, 1)], 15, 16),
    );

    assert_eq!(spans(&step), [(15, 16, HandoverGap::AfterGap { from: 12 })]);
    let skip = step.handovers[0].skips[0];
    assert_eq!(
        (skip.from, skip.to, skip.reason),
        (12, 15, SkipReason::InsideBatch)
    );
}

#[test]
fn given_an_origin_that_lost_its_tail_when_read_should_pull_nothing_until_it_passes_the_shadow() {
    let mut follow = PartitionFollow::new();

    // The shadow holds up to 99. The origin's log ends at 49.
    let step = read(&mut follow, 100, reply(Vec::new(), 49, 100));
    assert!(step.handovers.is_empty());
    assert_eq!(step.skipped(), 0, "the shadow is never truncated");
    assert_eq!(step.next, NextRead::AfterPause);
    assert_eq!(follow.state(), PullState::OriginLostTail);

    let step = read(&mut follow, 100, reply(Vec::new(), 99, 100));
    assert_eq!(follow.state(), PullState::Pulling);
    assert_eq!(step.next, NextRead::Now);

    let step = read(&mut follow, 100, reply(vec![batch(100, 2)], 101, 102));
    assert_eq!(spans(&step), [(100, 102, HandoverGap::Next)]);
}

#[test]
fn given_a_wait_that_brought_nothing_at_the_shadows_end_when_handled_should_probe_its_last_offset()
{
    let mut follow = PartitionFollow::new();

    let step = read(&mut follow, 100, failed(LinkError::NotRead));

    assert!(step.handovers.is_empty());
    assert_eq!(step.skipped(), 0);
    assert_eq!(step.next, NextRead::Probe);
}

#[test]
fn given_a_held_cut_piece_when_a_wait_brought_nothing_should_drop_it_and_probe() {
    let mut follow = PartitionFollow::new();

    // A read stopped inside the batch 10..13, so the assembler holds its
    // first piece and the next read goes on from 11.
    let step = read(&mut follow, 10, reply(vec![piece(10, 0, 1)], 20, 11));
    assert!(step.handovers.is_empty());
    assert_eq!(
        follow.fetch_from(10),
        11,
        "the piece of 10.. waits for its rest"
    );

    // The read from 11 waited out its wait and brought nothing, which hints
    // that the origin lost the tail it cut. The piece is dropped, and the
    // probe of the shadow's last offset decides.
    let from = follow.fetch_from(10);
    let step = follow.on_not_read(10, from, true);

    assert_eq!(step.next, NextRead::Probe);
    assert_eq!(follow.fetch_from(10), 10, "the held cut piece is dropped");
}

#[test]
fn given_a_held_cut_piece_of_an_empty_shadow_when_a_wait_brought_nothing_should_drop_it_and_read_from_the_start()
 {
    let mut follow = PartitionFollow::new();
    let step = read(&mut follow, 0, reply(vec![piece(0, 0, 1)], 20, 1));
    assert!(step.handovers.is_empty());
    assert_eq!(
        follow.fetch_from(0),
        1,
        "the piece of 0.. waits for its rest"
    );

    let step = follow.on_not_read(0, 1, true);

    assert_eq!(
        step.next,
        NextRead::Now,
        "an empty shadow has no offset to probe"
    );
    assert_eq!(
        follow.fetch_from(0),
        0,
        "the held cut piece is dropped, so the read does not wait past it"
    );
}

#[test]
fn given_a_held_cut_piece_when_another_partition_ended_the_wait_should_keep_it() {
    let mut follow = PartitionFollow::new();
    let step = read(&mut follow, 10, reply(vec![piece(10, 0, 1)], 20, 11));
    assert!(step.handovers.is_empty());

    let step = follow.on_not_read(10, 11, false);

    assert_eq!(step.next, NextRead::Now);
    assert_eq!(
        follow.fetch_from(10),
        11,
        "the read did not wait for the rest, so the piece waits for it"
    );
}

#[test]
fn given_a_read_that_another_partition_ended_when_handled_should_read_again_without_a_probe() {
    let mut follow = PartitionFollow::new();
    let from = follow.fetch_from(100);

    let step = follow.on_not_read(100, from, false);

    assert_eq!(step.next, NextRead::Now);
    assert_eq!(follow.state(), PullState::Pulling);
}

#[test]
fn given_an_empty_shadow_read_beside_a_busy_partition_when_it_brought_nothing_should_probe_where_it_starts()
 {
    let mut follow = PartitionFollow::new();
    let from = follow.fetch_from(0);

    let step = follow.on_not_read(0, from, false);
    assert_eq!(
        step.next,
        NextRead::Probe,
        "the messages of another partition ended the wait"
    );
    let emptied = Probed {
        current_offset: 0,
        found: false,
        end: Some(100),
    };
    assert_eq!(follow.on_probed(0, 0, emptied), NextRead::Now);

    // The origin then took 100 to 110 and removed 100 to 105 before the
    // next read reached the partition.
    let step = read(&mut follow, 0, reply(vec![batch(106, 5)], 110, 111));

    assert_eq!(step.starts_at, Some(100));
    let gone = Skip {
        from: 100,
        to: 106,
        reason: SkipReason::Gone,
    };
    assert_eq!(carried(&step), [gone]);
    assert_eq!(step.proven, [gone]);

    let mut follow = PartitionFollow::new();
    let from = follow.fetch_from(0);
    let _: Step = follow.on_not_read(0, from, false);
    let holds = Probed {
        current_offset: 41,
        found: true,
        end: None,
    };
    assert_eq!(follow.on_probed(0, 0, holds), NextRead::Now);
    let step = read(&mut follow, 0, reply(vec![batch(40, 2)], 41, 42));
    assert_eq!(
        step.starts_at,
        Some(40),
        "a probe that found a message leaves the start to the read"
    );
    assert_eq!(step.skipped(), 0);
}

#[test]
fn given_an_empty_shadow_that_knows_where_it_starts_when_a_wait_brought_nothing_should_read_again_without_a_probe()
 {
    let mut follow = PartitionFollow::new();
    let _: Step = read(&mut follow, 0, reply(vec![batch(0, 2)], 1, 2));

    let step = read(&mut follow, 0, failed(LinkError::NotRead));

    assert_eq!(step.next, NextRead::Now);
    assert_eq!(follow.state(), PullState::Pulling);
}

#[test]
fn given_a_probe_the_origin_answers_when_handled_should_keep_pulling() {
    let mut follow = PartitionFollow::new();

    let next = follow.on_probed(
        100,
        99,
        Probed {
            current_offset: 99,
            found: true,
            end: None,
        },
    );

    assert_eq!(next, NextRead::Now);
    assert_eq!(follow.state(), PullState::Pulling);
    assert_eq!(follow.origin_end(), Some(100));
}

#[test]
fn given_a_probe_the_origin_answers_below_the_shadows_end_when_handled_should_report_the_lost_tail()
{
    let mut follow = PartitionFollow::new();

    let next = follow.on_probed(
        100,
        99,
        Probed {
            current_offset: 97,
            found: false,
            end: None,
        },
    );

    assert_eq!(next, NextRead::AfterPause);
    assert_eq!(follow.state(), PullState::OriginLostTail);

    let step = read(&mut follow, 100, failed(LinkError::NotRead));
    assert_eq!(step.next, NextRead::Probe);
    assert_eq!(
        follow.state(),
        PullState::OriginLostTail,
        "a quiet read does not clear the lost tail"
    );
}

#[test]
fn given_a_shadow_that_holds_only_offset_0_when_the_origin_names_an_end_of_0_should_report_the_lost_tail()
 {
    let mut follow = PartitionFollow::new();
    let nothing = Probed {
        current_offset: 0,
        found: false,
        end: None,
    };
    assert!(
        nothing.needs_end(0),
        "a poll of offset 0 that found nothing cannot tell an empty origin"
    );
    assert!(!nothing.needs_end(1));

    let next = follow.on_probed(
        1,
        0,
        Probed {
            end: Some(0),
            ..nothing
        },
    );

    assert_eq!(next, NextRead::AfterPause);
    assert_eq!(follow.state(), PullState::OriginLostTail);
    assert_eq!(follow.origin_end(), Some(0));
}

#[test]
fn given_a_shadow_that_holds_only_offset_0_when_the_origin_removed_it_and_names_its_end_should_keep_pulling()
 {
    let mut follow = PartitionFollow::new();

    let next = follow.on_probed(
        1,
        0,
        Probed {
            current_offset: 0,
            found: false,
            end: Some(1),
        },
    );

    assert_eq!(next, NextRead::Now);
    assert_eq!(follow.state(), PullState::Pulling);
    assert_eq!(follow.origin_end(), Some(1));
}

#[test]
fn given_an_origin_that_names_no_end_when_a_shadow_that_holds_only_offset_0_probes_should_keep_pulling()
 {
    let mut follow = PartitionFollow::new();

    let next = follow.on_probed(
        1,
        0,
        Probed {
            current_offset: 0,
            found: false,
            end: None,
        },
    );

    assert_eq!(next, NextRead::Now);
    assert_eq!(
        follow.state(),
        PullState::Pulling,
        "without the end, an origin that removed offset 0 answers the same"
    );
}

#[test]
fn given_an_empty_shadow_when_the_origin_names_its_end_should_start_there() {
    let mut follow = PartitionFollow::new();
    let _: Step = read(&mut follow, 0, failed(LinkError::NotRead));

    let next = follow.on_probed(
        0,
        0,
        Probed {
            current_offset: 0,
            found: false,
            end: Some(1),
        },
    );

    assert_eq!(next, NextRead::Now);
    assert_eq!(follow.origin_end(), Some(1));
    let step = read(&mut follow, 0, reply(vec![batch(1, 2)], 2, 3));
    assert_eq!(step.starts_at, Some(1));
    assert_eq!(
        step.skipped(),
        0,
        "the origin removed offset 0 before the shadow started, so it is no skip"
    );
}

#[test]
fn given_an_end_of_another_incarnation_when_read_should_fail_the_probe() {
    let answer = PartitionEndResponse {
        partition_id: 0,
        end: 7,
        context: PartitionContext {
            incarnation: 5,
            ..PartitionContext::default()
        },
    };

    assert_eq!(named_end(&answer, 5).unwrap(), 7);
    assert!(matches!(
        named_end(&answer, 6),
        Err(LinkError::Transient(_))
    ));
}

#[test]
fn given_a_shadow_that_moved_while_probing_when_the_probe_returns_should_read_on() {
    let mut follow = PartitionFollow::new();

    let next = follow.on_probed(
        102,
        99,
        Probed {
            current_offset: 97,
            found: false,
            end: None,
        },
    );

    assert_eq!(next, NextRead::Now);
    assert_eq!(follow.state(), PullState::Pulling);
}

#[test]
fn given_poll_replies_to_a_probe_when_read_should_prove_a_lost_tail_only_from_the_origins_answer() {
    let answered =
        |current_offset: u64, messages_count: u32, incarnation: u64| PollMessagesResponseHeader {
            partition_id: 0,
            current_offset,
            messages_count,
            context: PartitionContext {
                incarnation,
                ..PartitionContext::default()
            },
        };

    assert_eq!(
        probed(&answered(97, 0, 5), 5).unwrap(),
        Probed {
            current_offset: 97,
            found: false,
            end: None,
        }
    );
    assert_eq!(
        probed(&answered(120, 1, 5), 5).unwrap(),
        Probed {
            current_offset: 120,
            found: true,
            end: None,
        }
    );
    // The empty reply of a poll the server could not serve names no
    // incarnation and no last offset.
    assert!(matches!(
        probed(&answered(0, 0, 0), 5),
        Err(LinkError::Transient(_))
    ));
}

#[test]
fn given_a_fenced_read_when_the_origin_may_be_lagging_should_back_off_and_read_again() {
    let (min, max) = (Duration::from_millis(50), Duration::from_millis(300));
    let mut follow = PartitionFollow::new();

    // An origin node whose metadata lags the create of a recreated topic
    // fences a read of the new incarnation, though its history is only
    // behind, not gone. One fence can no longer stop the pull for good: it
    // backs off and reads again until the origin serves it, or the scan
    // drops the member once the origin retires it.
    let step = read(&mut follow, 10, failed(LinkError::Fenced));
    assert!(step.handovers.is_empty());
    assert_eq!(step.next, NextRead::AfterBackoff);
    assert_eq!(
        follow.state(),
        PullState::Fenced,
        "the state tells a fence apart from a link that does not answer"
    );
    let step = read(&mut follow, 10, failed(LinkError::Fenced));
    assert_eq!(step.next, NextRead::AfterBackoff);
    assert_eq!(follow.backoff(min, max), Duration::from_millis(100));

    // The origin node knows the create now and serves the read.
    let step = read(&mut follow, 10, reply(vec![batch(10, 2)], 11, 12));

    assert_eq!(spans(&step), [(10, 12, HandoverGap::Next)]);
    assert_eq!(follow.state(), PullState::Pulling);
}

#[test]
fn given_a_link_that_fails_when_it_comes_back_should_back_off_longer_each_time_then_pull() {
    let (min, max) = (Duration::from_millis(50), Duration::from_millis(300));
    let mut follow = PartitionFollow::new();

    assert_eq!(follow.on_link_failed(), NextRead::AfterBackoff);
    assert_eq!(follow.state(), PullState::WaitingForLink);
    assert_eq!(follow.backoff(min, max), Duration::from_millis(50));
    let step = read(&mut follow, 10, failed(LinkError::ConnectionLost));
    assert_eq!(step.next, NextRead::AfterBackoff);
    assert_eq!(follow.backoff(min, max), Duration::from_millis(100));
    for _ in 0..5 {
        follow.on_link_failed();
    }
    assert_eq!(follow.backoff(min, max), max);

    let step = read(&mut follow, 10, reply(vec![batch(10, 1)], 10, 11));

    assert_eq!(spans(&step), [(10, 11, HandoverGap::Next)]);
    assert_eq!(follow.state(), PullState::Pulling);
    assert_eq!(follow.backoff(min, max), min);
}

#[test]
fn given_a_held_piece_when_the_link_fails_should_read_again_from_the_shadows_next_offset() {
    let mut follow = PartitionFollow::new();
    let step = read(&mut follow, 10, reply(vec![piece(10, 0, 1)], 20, 11));
    assert!(step.handovers.is_empty());
    assert_eq!(follow.fetch_from(10), 11);

    assert_eq!(follow.on_link_failed(), NextRead::AfterBackoff);

    assert_eq!(follow.fetch_from(10), 10);
}

#[test]
fn given_a_proven_gap_when_the_link_fails_should_read_again_from_the_shadows_next_offset() {
    let mut follow = PartitionFollow::new();
    read(&mut follow, 50, reply(Vec::new(), 99, 80));
    assert_eq!(follow.fetch_from(50), 80);

    follow.on_link_failed();

    assert_eq!(
        follow.fetch_from(50),
        50,
        "the origin that answers next may serve the offsets again"
    );
}

#[test]
fn given_a_proven_gap_when_the_origin_proves_it_again_after_the_link_failed_should_report_it_once()
{
    let mut follow = PartitionFollow::new();
    let step = read(&mut follow, 50, reply(Vec::new(), 99, 80));
    let gone = Skip {
        from: 50,
        to: 80,
        reason: SkipReason::Gone,
    };
    assert_eq!(step.proven, [gone]);
    follow.on_link_failed();

    let step = read(&mut follow, 50, reply(vec![batch(80, 4)], 83, 84));

    assert_eq!(spans(&step), [(80, 84, HandoverGap::AfterGap { from: 50 })]);
    assert_eq!(step.proven, [], "each range is logged once");
    assert_eq!(
        carried(&step),
        [gone],
        "the batch past the gap counts it once it commits"
    );
}

#[test]
fn given_a_proven_gap_when_the_link_session_changes_should_read_again_from_the_shadows_next_offset()
{
    let mut follow = PartitionFollow::new();
    follow.on_session(peer_session(1, 1));
    read(&mut follow, 50, reply(Vec::new(), 99, 80));
    follow.on_session(peer_session(1, 1));
    assert_eq!(follow.fetch_from(50), 80, "the same session keeps the gap");

    follow.on_session(peer_session(1, 2));

    assert_eq!(
        follow.fetch_from(50),
        50,
        "a restored origin may serve the offsets again"
    );
}

#[test]
fn given_a_link_that_failed_when_a_busy_sibling_ends_the_next_read_should_probe_the_shadows_last_offset()
 {
    let (min, max) = (Duration::from_millis(50), Duration::from_millis(300));
    let mut follow = PartitionFollow::new();
    follow.on_link_failed();
    follow.on_link_failed();
    let backoff = follow.backoff(min, max);
    let from = follow.fetch_from(10);

    let step = follow.on_not_read(10, from, false);

    assert_eq!(step.next, NextRead::Probe);
    assert_eq!(
        follow.state(),
        PullState::WaitingForLink,
        "the shadow does not know yet whether the origin lost its tail"
    );
    assert_eq!(
        follow.backoff(min, max),
        backoff,
        "a probe that fails waits as long as the next read after the link failed"
    );
}

#[test]
fn given_a_fenced_read_when_a_busy_sibling_ends_the_next_read_should_probe_the_shadows_last_offset()
{
    let mut follow = PartitionFollow::new();
    let step = read(&mut follow, 10, failed(LinkError::Fenced));
    assert_eq!(step.next, NextRead::AfterBackoff);
    let from = follow.fetch_from(10);

    let step = follow.on_not_read(10, from, false);

    assert_eq!(
        step.next,
        NextRead::Probe,
        "a fence backs off like a link failure, so the shadow does not know yet whether the \
         origin lost its tail"
    );
}

#[test]
fn given_a_held_piece_when_the_link_fails_and_the_wait_brings_nothing_should_probe() {
    let mut follow = PartitionFollow::new();
    read(&mut follow, 10, reply(vec![piece(10, 0, 1)], 20, 11));
    follow.on_link_failed();

    let step = read(&mut follow, 10, failed(LinkError::NotRead));

    assert_eq!(step.next, NextRead::Probe);
}

#[test]
fn given_a_shadow_that_moved_while_reading_when_the_reply_returns_should_drop_it() {
    let mut follow = PartitionFollow::new();
    let from = follow.fetch_from(10);

    // Another pull appended 10..12 meanwhile.
    let step = follow.on_fetched(12, from, reply(vec![batch(10, 2), batch(12, 1)], 12, 13));

    assert!(step.handovers.is_empty());
    assert_eq!(step.next, NextRead::Now);
    assert_eq!(follow.fetch_from(12), 12);
}

#[test]
fn given_a_batch_whose_checksum_fails_when_read_should_hand_over_the_ones_before_and_back_off() {
    let mut follow = PartitionFollow::new();
    let mut buffer = Owned::zeroed(FetchedBatch::HEADER_ROOM);
    let mut corrupt = record(0, 12, 0, 1);
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xff;
    buffer.extend_from_slice(&corrupt);
    let corrupt = FetchedBatch::from_buffer(buffer).unwrap();

    let step = read(&mut follow, 10, reply(vec![batch(10, 2), corrupt], 12, 13));

    assert_eq!(spans(&step), [(10, 12, HandoverGap::Next)]);
    assert_eq!(step.next, NextRead::AfterBackoff);
}

/// A record of `count` messages at `base_offset` whose header claims
/// `claimed`, with the checksum of the batch it was.
fn damaged(base_offset: u64, count: u32, claimed: u64) -> FetchedBatch {
    let mut record = record(0, base_offset, 0, count);
    let mut header = BatchHeader::decode(&record).unwrap();
    header.base_offset = claimed;
    header.encode_into(&mut record[..BATCH_HEADER_SIZE]);
    let mut buffer = Owned::zeroed(FetchedBatch::HEADER_ROOM);
    buffer.extend_from_slice(&record);
    FetchedBatch::from_buffer(buffer).unwrap()
}

#[test]
fn given_a_damaged_first_record_that_claims_a_later_offset_when_read_should_skip_nothing_and_read_it_again()
 {
    let mut follow = PartitionFollow::new();

    let step = read(&mut follow, 10, reply(vec![damaged(10, 1, 50)], 60, 51));

    assert!(step.handovers.is_empty());
    assert_eq!(step.skipped(), 0);
    assert_eq!(step.starts_at, None);
    assert_eq!(step.next, NextRead::AfterBackoff);
    assert_eq!(follow.fetch_from(10), 10);
}

#[test]
fn given_a_damaged_record_that_claims_an_earlier_offset_after_a_good_one_when_read_should_resume_after_the_good_one()
 {
    let mut follow = PartitionFollow::new();

    let step = read(
        &mut follow,
        10,
        reply(vec![batch(10, 2), damaged(12, 2, 11)], 13, 14),
    );

    assert_eq!(spans(&step), [(10, 12, HandoverGap::Next)]);
    assert_eq!(step.skipped(), 0);
    assert_eq!(step.next, NextRead::AfterBackoff);
    assert_eq!(follow.fetch_from(12), 12);
}

#[test]
fn given_the_pumps_answer_to_a_handover_when_handled_should_stop_only_once_primacy_is_lost() {
    let mut follow = PartitionFollow::new();
    assert!(matches!(
        follow.after_handover(None, NextRead::Now),
        AfterHandover::Read(NextRead::Now)
    ));
    assert!(matches!(
        follow.after_handover(None, NextRead::AfterBackoff),
        AfterHandover::Read(NextRead::AfterBackoff)
    ));
    // The pump proposed the batches before it and found this replica no
    // longer the primary.
    assert!(matches!(
        follow.after_handover(Some(HandoverStop::NotPrimary), NextRead::Now),
        AfterHandover::Stop
    ));
    assert!(matches!(
        follow.after_handover(Some(HandoverStop::Gone), NextRead::Now),
        AfterHandover::Stop
    ));
    let rest = vec![Handover {
        batch: batch(3, 1),
        gap: HandoverGap::Next,
        skips: Vec::new(),
    }];
    assert!(matches!(
        follow.after_handover(Some(HandoverStop::NoRoom(rest)), NextRead::Now),
        AfterHandover::WaitForRoom(rest) if rest.len() == 1
    ));
    assert!(matches!(
        follow.after_handover(
            Some(HandoverStop::Refused(LinkedAppendError::NotLinked)),
            NextRead::Now
        ),
        AfterHandover::Read(NextRead::Never)
    ));
    assert!(matches!(
        follow.after_handover(Some(HandoverStop::Malformed), NextRead::Now),
        AfterHandover::Read(NextRead::AfterBackoff)
    ));
    assert!(matches!(
        follow.after_handover(Some(HandoverStop::BucketFenced), NextRead::Now),
        AfterHandover::Read(NextRead::Now)
    ));
}

#[test]
fn given_a_committed_offset_when_storing_positions_should_store_once_per_interval_and_only_when_it_moved()
 {
    let interval = Duration::from_secs(1);
    let start = Instant::now();
    let mut pacer = PositionPacer::default();

    assert_eq!(pacer.due(10, start, interval), Some(9));
    assert_eq!(pacer.due(12, start, interval), None, "one store at a time");
    pacer.on_stored(9);
    assert_eq!(pacer.stored(), Some(9));
    assert_eq!(
        pacer.due(12, start + interval / 2, interval),
        None,
        "at most once per interval"
    );
    assert_eq!(pacer.due(12, start + interval, interval), Some(11));
    pacer.on_stored(11);
    assert_eq!(
        pacer.due(12, start + interval * 3, interval),
        None,
        "the position did not move"
    );
    assert_eq!(pacer.due(13, start + interval * 3, interval), Some(12));
    pacer.on_failed();
    assert_eq!(pacer.due(13, start + interval * 4, interval), Some(12));
}

#[test]
fn given_an_empty_shadow_when_storing_positions_should_store_that_it_pulled_nothing_yet() {
    let interval = Duration::from_secs(1);
    let start = Instant::now();
    let mut pacer = PositionPacer::default();

    assert_eq!(pacer.due(0, start, interval), Some(LINK_NOTHING_PULLED));
    pacer.on_stored(LINK_NOTHING_PULLED);
    assert_eq!(
        pacer.due(0, start + interval, interval),
        None,
        "the position did not move"
    );
    assert_eq!(
        pacer.due(5, start + interval, interval),
        Some(4),
        "the first commit moves it"
    );
}

#[test]
fn given_a_stored_offset_that_does_not_move_when_storing_positions_should_store_it_again_every_thirty_seconds()
 {
    let interval = Duration::from_secs(1);
    let start = Instant::now();
    let mut pacer = PositionPacer::default();
    assert_eq!(pacer.due(12, start, interval), Some(11));
    pacer.on_stored(11);

    assert_eq!(
        pacer.due(12, start + Duration::from_secs(29), interval),
        None,
        "too soon to store the same offset again"
    );
    let again = start + Duration::from_secs(30);
    assert_eq!(pacer.due(12, again, interval), Some(11));
    pacer.on_stored(11);
    assert_eq!(
        pacer.due(12, again + Duration::from_secs(29), interval),
        None
    );
    assert_eq!(
        pacer.due(12, again + Duration::from_secs(30), interval),
        Some(11)
    );
}

#[test]
fn given_an_answer_that_resets_the_link_session_when_a_store_fails_should_not_take_it_for_a_refusal()
 {
    for reset in [
        IggyError::InvalidSession(100),
        IggyError::EpochRoutesRequired,
    ] {
        assert!(
            !is_refused_store(&LinkError::Rejected(reset.clone())),
            "{reset} starts a new session, and the store goes again in it"
        );
    }
    for refusal in [
        LinkError::Rejected(IggyError::TooManyConsumerOffsets),
        LinkError::Rejected(IggyError::ConsumerGroupPartitionNotOwned(0, 0)),
        LinkError::Permission(IggyError::Unauthorized),
        LinkError::Fenced,
    ] {
        assert!(is_refused_store(&refusal), "{refusal}");
    }
}

#[test]
fn given_pull_states_when_reported_should_show_one_state_and_count_skips() {
    let metrics = ShardMetrics::for_shard();
    let label = LinkedPartitionLabel {
        origin: "dc-a".to_owned(),
        stream_id: 1,
        topic_id: 2,
        partition_id: 3,
    };

    metrics.set_geo_link_pull_state(&label, PullState::OriginLostTail);
    metrics.record_geo_link_skipped(&label, 30);
    assert_eq!(
        metrics.geo_link_pull_state_value(&label),
        Some(PullState::OriginLostTail)
    );
    metrics.set_geo_link_pull_state(&label, PullState::Pulling);
    assert_eq!(
        metrics.geo_link_pull_state_value(&label),
        Some(PullState::Pulling)
    );
    assert_eq!(metrics.geo_link_skipped_value(&label), 30);
}

/// A shard with the linked shadow partition `(0, 0, 0)` at incarnation 7,
/// whose primary is this replica unless `view` names another.
fn shard_with_linked_partition(view: u32) -> (PlacementShard, crate::Receiver<ShardFrame>) {
    let (shard, inbox) = owner(0);
    let namespace = insert(&shard, 0, 7, view);
    let mut options = ResourceOptions::default();
    let runtime = iggy_common::fix_options_by_mode(&mut options, Some(GeoMode::GeoLink)).runtime;
    shard
        .plane
        .partitions()
        .get_mut_by_ns(&namespace)
        .unwrap()
        .set_runtime_options(runtime);
    assert_eq!(namespace, IggyNamespace::new(0, 0, 0));
    (shard, inbox)
}

fn next_offset(shard: &PlacementShard) -> u64 {
    match shard.linked_log(IggyNamespace::new(0, 0, 0), 7) {
        LinkedLogView::Leading { next, .. } => next,
        view @ (LinkedLogView::Gone | LinkedLogView::NotLeading) => panic!("not leading: {view:?}"),
    }
}

#[compio::test]
async fn given_pulled_batches_when_the_pump_takes_their_handover_should_propose_them_in_order() {
    let (shard, inbox) = shard_with_linked_partition(0);
    let namespace = IggyNamespace::new(0, 0, 0);
    assert_eq!(next_offset(&shard), 0);
    let skip = Skip {
        from: 2,
        to: 5,
        reason: SkipReason::Gone,
    };
    let handovers = vec![
        Handover {
            batch: batch(0, 2),
            gap: HandoverGap::Next,
            skips: Vec::new(),
        },
        Handover {
            batch: batch(5, 3),
            gap: HandoverGap::AfterGap { from: 2 },
            skips: vec![skip],
        },
    ];

    let outcome = shard.hand_over(namespace, 7, handovers, None).unwrap();
    let ShardFrame::Lifecycle(LifecycleFrame::LinkedHandover { ticket }) =
        inbox.try_recv().unwrap()
    else {
        panic!("a handover frame");
    };
    shard.on_linked_handover(ticket).await;
    let outcome = outcome.await.unwrap();

    assert!(outcome.stop.is_none(), "{:?}", outcome.stop);
    let ends: Vec<u64> = outcome
        .proposed
        .iter()
        .map(|proposed| proposed.end_offset)
        .collect();
    assert_eq!(ends, [2, 8]);
    assert_eq!(outcome.proposed[0].skips, []);
    assert_eq!(
        outcome.proposed[1].skips,
        [skip],
        "the skip goes with its batch, to count once it commits"
    );
    assert_eq!(next_offset(&shard), 8);
}

#[compio::test]
async fn given_a_gap_that_the_log_no_longer_starts_at_when_handed_over_should_refuse_the_batch() {
    let (shard, _inbox) = shard_with_linked_partition(0);
    let handovers = vec![Handover {
        batch: batch(5, 1),
        gap: HandoverGap::AfterGap { from: 3 },
        skips: vec![Skip {
            from: 3,
            to: 5,
            reason: SkipReason::Gone,
        }],
    }];

    let outcome = shard
        .propose_linked(IggyNamespace::new(0, 0, 0), 7, handovers, None)
        .await;

    assert!(
        outcome.proposed.is_empty(),
        "a refused batch counts no skip"
    );
    assert!(matches!(
        outcome.stop,
        Some(HandoverStop::Refused(LinkedAppendError::SkipsOffsets {
            base_offset: 5,
            next_offset: 0
        }))
    ));
}

#[compio::test]
async fn given_a_replica_that_is_not_the_primary_when_handed_over_should_propose_nothing() {
    // View 1 makes replica 1 the primary.
    let (shard, _inbox) = shard_with_linked_partition(1);
    let namespace = IggyNamespace::new(0, 0, 0);
    assert_eq!(shard.linked_log(namespace, 7), LinkedLogView::NotLeading);
    assert_eq!(shard.linked_partitions(), []);

    let outcome = shard
        .propose_linked(
            namespace,
            7,
            vec![Handover {
                batch: batch(0, 1),
                gap: HandoverGap::Next,
                skips: Vec::new(),
            }],
            None,
        )
        .await;

    assert!(outcome.proposed.is_empty());
    assert!(matches!(outcome.stop, Some(HandoverStop::NotPrimary)));
}

#[compio::test]
async fn given_a_recovering_linked_partition_when_scanned_should_list_none_and_propose_nothing() {
    // View 0 makes this replica the primary, but it returns from a restart.
    let (shard, _inbox) = shard_with_linked_partition(0);
    let namespace = IggyNamespace::new(0, 0, 0);
    {
        let partitions = shard.plane.partitions();
        let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
        consensus.join(JoinMode::ProbeAsBackup {
            await_state_transfer: false,
        });
        assert!(consensus.is_primary());
    }
    assert_eq!(shard.linked_log(namespace, 7), LinkedLogView::NotLeading);
    assert_eq!(shard.linked_partitions(), []);

    let outcome = shard
        .propose_linked(
            namespace,
            7,
            vec![Handover {
                batch: batch(0, 1),
                gap: HandoverGap::Next,
                skips: Vec::new(),
            }],
            None,
        )
        .await;

    assert!(outcome.proposed.is_empty());
    assert!(matches!(outcome.stop, Some(HandoverStop::NotPrimary)));
}

#[compio::test]
async fn given_another_incarnation_when_handed_over_should_propose_nothing() {
    let (shard, _inbox) = shard_with_linked_partition(0);
    let namespace = IggyNamespace::new(0, 0, 0);
    assert_eq!(shard.linked_log(namespace, 8), LinkedLogView::Gone);

    let outcome = shard
        .propose_linked(
            namespace,
            8,
            vec![Handover {
                batch: batch(0, 1),
                gap: HandoverGap::Next,
                skips: Vec::new(),
            }],
            None,
        )
        .await;

    assert!(outcome.proposed.is_empty());
    assert!(matches!(outcome.stop, Some(HandoverStop::Gone)));
}

#[compio::test]
async fn given_a_bucket_handover_when_a_recovery_probe_arrives_before_pump_should_propose_nothing()
{
    const RETIRED: u128 = 0x55;
    let (shard, inbox) = shard_with_linked_partition(0);
    let namespace = IggyNamespace::new(0, 0, 0);
    let status = SharedPeerStatus::default();
    status.set(PeerStatus {
        identity: PeerIdentity::Verified {
            cluster_uid: RETIRED,
        },
        unreachable: false,
        retired: false,
    });
    let fence = BucketFence::new(status.clone(), RETIRED);
    let outcome = shard
        .hand_over(
            namespace,
            7,
            vec![Handover {
                batch: batch(0, 2),
                gap: HandoverGap::Next,
                skips: Vec::new(),
            }],
            Some(fence),
        )
        .unwrap();
    let ShardFrame::Lifecycle(LifecycleFrame::LinkedHandover { ticket }) =
        inbox.try_recv().unwrap()
    else {
        panic!("a handover frame");
    };
    // While the handover sits parked in the shard inbox, a recovery probe
    // arrives on another shard and fences bucket catch-up, and Uncommitted
    // must also see the parked handover before the pump runs it.
    let (reply, replies) = channel(1);
    shard
        .on_partition_read(namespace, PartitionRead::Uncommitted, reply, None)
        .await;
    assert!(
        matches!(
            replies.try_recv().unwrap(),
            PartitionReadReply::Uncommitted {
                pending: true,
                created_revision: 7
            }
        ),
        "a parked handover must mark the shadow partition unsettled"
    );
    assert!(status.note_recovery_probe(RETIRED, Instant::now()));

    shard.on_linked_handover(ticket).await;
    let outcome = outcome.await.unwrap();

    assert!(outcome.proposed.is_empty());
    assert!(matches!(outcome.stop, Some(HandoverStop::BucketFenced)));
    assert_eq!(next_offset(&shard), 0);

    let (reply, replies) = channel(1);
    shard
        .on_partition_read(namespace, PartitionRead::Uncommitted, reply, None)
        .await;
    assert!(
        matches!(
            replies.try_recv().unwrap(),
            PartitionReadReply::Uncommitted {
                pending: false,
                created_revision: 7
            }
        ),
        "once the fenced handover drops, the settled primary has nothing pending"
    );
}

#[test]
fn given_refusals_of_chained_reads_when_reading_plainly_should_try_chains_again_later_each_time_up_to_a_bound()
 {
    let waits: Vec<Duration> = (0..7).map(plain_reads_for).collect();

    assert_eq!(waits[0], Duration::from_mins(1));
    assert!(waits.windows(2).all(|pair| pair[0] <= pair[1]));
    assert_eq!(waits[4], Duration::from_mins(16));
    assert_eq!(waits[6], Duration::from_mins(16));
    assert_eq!(plain_reads_for(u32::MAX), Duration::from_mins(16));
}
