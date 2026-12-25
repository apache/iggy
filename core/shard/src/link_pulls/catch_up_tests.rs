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

use std::rc::Rc;
use std::time::{Duration, Instant};

use futures::FutureExt;
use iggy_binary_protocol::PartitionContext;
use iggy_object_store::{
    KeyLayout, ManifestSegment, MemoryStore, ObjectPrefix, ObjectStore, PartitionManifest, PutBody,
    PutOptions, ReadOnlyStore, SegmentKey, SegmentMetadata, SegmentObject, UserMetadata,
};
use message_bus::IggyMessageBus;
use peer_link::FetchedPartition;

use super::bucket::{BucketReadError, read_manifest, read_segment};
use super::catch_up::{
    CatchUp, CatchUpRead, SegmentRead, SegmentStart, TakeError, behind_by_more_than_a_read,
    index_position, take_batches,
};
use super::tests::{piece_of, record};
use super::{HandoverGap, PeerBucket, PullState};
use crate::peers::{PeerIdentity, PeerStatus, PeerStore, RECOVERY_PROBE_FENCE, SharedPeerStatus};
use crate::tier_service::TierServiceConfig;

const INTERVAL: Duration = Duration::from_secs(5);
const READ_BYTES: u32 = 1 << 20;

fn segment(start_offset: u64, end_offset: u64) -> ManifestSegment {
    ManifestSegment {
        start_offset,
        end_offset,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        size: 1_000,
        crc32c: 0,
        hash: [0; iggy_object_store::SEGMENT_HASH_LEN],
    }
}

fn manifest(segments: Vec<ManifestSegment>) -> PartitionManifest {
    PartitionManifest {
        prefix: ObjectPrefix {
            stream_id: 1,
            topic_id: 1,
            partition_id: 0,
            created_revision: 7,
        },
        published_at: 0,
        writer: iggy_object_store::ManifestWriter::default(),
        floor: segments.last().map(|segment| segment.end_offset),
        trim_point: None,
        segments_keyed_by_both_offsets: false,
        may_hold_unpublished_whole_batches: false,
        segments,
    }
}

/// A catch-up that read `segments` at `now` and whose last link read
/// stopped before the origin's end.
fn caught_up(segments: Vec<ManifestSegment>, now: Instant) -> CatchUp {
    let mut catch_up = CatchUp::default();
    catch_up.note_link_read(true);
    catch_up.on_manifest(manifest(segments), now);
    catch_up
}

fn three_segments() -> Vec<ManifestSegment> {
    vec![segment(0, 99), segment(100, 199), segment(200, 299)]
}

fn segment_read(read: CatchUpRead) -> SegmentRead {
    match read {
        CatchUpRead::Segment(read) => read,
        other @ (CatchUpRead::Link | CatchUpRead::Manifest) => {
            panic!("expected a read of a segment, got {other:?}")
        }
    }
}

/// The records of batches of `count` messages from each of `starts`, back
/// to back as a segment's `.log` holds them.
fn log(starts: &[(u64, u32)]) -> Vec<u8> {
    starts
        .iter()
        .flat_map(|&(base_offset, count)| record(0, base_offset, 0, count))
        .collect()
}

#[test]
fn given_a_shadow_more_than_a_segment_behind_when_deciding_should_read_the_segment_that_holds_its_next_offset()
 {
    let now = Instant::now();
    let catch_up = caught_up(three_segments(), now);

    let read = segment_read(catch_up.next_read(100, Some(400), PullState::Pulling, now, INTERVAL));

    assert_eq!(read.segment.start_offset, 100);
    assert_eq!((read.from, read.until), (100, 200));
    assert_eq!(read.start, SegmentStart::Position(0));
    assert_eq!(read.after_gap, None);
}

#[test]
fn given_a_shadow_inside_the_newest_segment_when_deciding_should_pull_over_the_link() {
    let now = Instant::now();
    let catch_up = caught_up(three_segments(), now);

    for next in [200, 250, 300, 350] {
        assert_eq!(
            catch_up.next_read(next, Some(400), PullState::Pulling, now, INTERVAL),
            CatchUpRead::Link,
            "a shadow at {next}"
        );
    }
}

#[test]
fn given_the_origins_end_that_the_link_saw_when_deciding_should_take_nothing_past_it() {
    let now = Instant::now();
    let catch_up = caught_up(three_segments(), now);

    let bounded = segment_read(catch_up.next_read(0, Some(50), PullState::Pulling, now, INTERVAL));
    assert_eq!((bounded.from, bounded.until), (0, 50));
    assert_eq!(
        catch_up.next_read(0, None, PullState::Pulling, now, INTERVAL),
        CatchUpRead::Link,
        "before the link answered once, the bucket gives nothing"
    );
    assert_eq!(
        catch_up.next_read(120, Some(120), PullState::Pulling, now, INTERVAL),
        CatchUpRead::Link,
        "a shadow at the origin's end takes nothing of the bucket"
    );
}

#[test]
fn given_a_link_that_is_down_when_deciding_should_still_catch_up_to_the_last_origin_end_it_saw() {
    let now = Instant::now();
    let catch_up = caught_up(three_segments(), now);

    let read =
        segment_read(catch_up.next_read(100, Some(150), PullState::WaitingForLink, now, INTERVAL));

    assert_eq!((read.from, read.until), (100, 150));
}

#[test]
fn given_an_origin_that_lost_its_tail_or_fenced_the_shadow_when_deciding_should_read_nothing_of_the_bucket()
 {
    let now = Instant::now();
    let catch_up = caught_up(three_segments(), now);

    for state in [PullState::OriginLostTail, PullState::Fenced] {
        assert_eq!(
            catch_up.next_read(0, Some(400), state, now, INTERVAL),
            CatchUpRead::Link,
            "{state:?}"
        );
    }
}

/// An answer of `count` messages from `first`, read when the origin's last
/// committed offset was `current_offset`.
fn answer_of(first: u64, count: u32, current_offset: u64) -> FetchedPartition {
    FetchedPartition {
        partition_id: 0,
        status: Ok(()),
        current_offset,
        next_offset: first + u64::from(count),
        messages_count: count,
        context: PartitionContext::default(),
        batches: vec![piece_of(first, count)],
    }
}

#[test]
fn given_link_answers_when_judging_the_backlog_should_count_only_more_than_a_read_left() {
    assert!(
        !behind_by_more_than_a_read(&answer_of(10, 1, 11), READ_BYTES),
        "an answer that a commit overtook leaves one message, no backlog"
    );
    assert!(
        !behind_by_more_than_a_read(&answer_of(10, 2, 11), READ_BYTES),
        "an answer that reached the origin's end"
    );
    assert!(behind_by_more_than_a_read(
        &answer_of(10, 2, 10_000_000),
        READ_BYTES
    ));
}

#[test]
fn given_no_fresh_manifest_when_deciding_should_read_it_only_while_the_shadow_is_behind() {
    let now = Instant::now();
    let mut catch_up = CatchUp::default();
    assert_eq!(
        catch_up.next_read(0, Some(400), PullState::Pulling, now, INTERVAL),
        CatchUpRead::Link,
        "a shadow whose reads reach the origin's end reads no manifest"
    );

    catch_up.note_link_read(true);
    assert_eq!(
        catch_up.next_read(0, Some(400), PullState::Pulling, now, INTERVAL),
        CatchUpRead::Manifest
    );

    catch_up.on_manifest(manifest(vec![segment(0, 99)]), now);
    assert_eq!(
        catch_up.next_read(0, Some(400), PullState::Pulling, now, INTERVAL),
        CatchUpRead::Link,
        "a fresh manifest whose only segment is the newest one leaves the shadow to the link"
    );
    assert_eq!(
        catch_up.next_read(0, Some(400), PullState::Pulling, now + INTERVAL, INTERVAL),
        CatchUpRead::Manifest,
        "a manifest older than the interval is read again"
    );
}

#[test]
fn given_a_manifest_with_a_lower_floor_when_taken_should_keep_the_newer_one() {
    let now = Instant::now();
    let mut catch_up = caught_up(three_segments(), now);

    catch_up.on_manifest(manifest(vec![segment(0, 99), segment(100, 199)]), now);

    let read = segment_read(catch_up.next_read(100, Some(400), PullState::Pulling, now, INTERVAL));
    assert_eq!(
        read.segment.start_offset, 100,
        "the newer manifest still holds"
    );
}

#[test]
fn given_a_shadow_inside_a_segment_when_deciding_should_find_its_batch_through_the_index_then_continue_where_the_read_ended()
 {
    let now = Instant::now();
    let mut catch_up = caught_up(three_segments(), now);

    let first = segment_read(catch_up.next_read(130, Some(400), PullState::Pulling, now, INTERVAL));
    assert_eq!(first.start, SegmentStart::Index);
    assert_eq!(first.from, 130);

    catch_up.on_taken(&first, 4_096, 160);
    let then = segment_read(catch_up.next_read(160, Some(400), PullState::Pulling, now, INTERVAL));
    assert_eq!(then.start, SegmentStart::Position(4_096));

    let moved = segment_read(catch_up.next_read(170, Some(400), PullState::Pulling, now, INTERVAL));
    assert_eq!(
        moved.start,
        SegmentStart::Index,
        "a shadow that moved past the read's end finds its batch again"
    );
}

#[test]
fn given_a_segment_whose_object_may_mark_a_gap_when_deciding_should_start_it_after_the_gap() {
    let now = Instant::now();
    let catch_up = caught_up(
        vec![segment(0, 99), segment(150, 199), segment(200, 299)],
        now,
    );

    let read = segment_read(catch_up.next_read(100, Some(400), PullState::Pulling, now, INTERVAL));

    assert_eq!(read.segment.start_offset, 150);
    assert_eq!((read.from, read.until), (150, 200));
    assert_eq!(read.after_gap, Some(100));
    assert_eq!(read.start, SegmentStart::Position(0));
    let handovers = read.handovers(vec![
        super::tests::piece_of(150, 10),
        super::tests::piece_of(160, 10),
    ]);
    let gaps: Vec<HandoverGap> = handovers.iter().map(|handover| handover.gap).collect();
    assert_eq!(
        gaps,
        vec![HandoverGap::AfterGap { from: 100 }, HandoverGap::Next],
        "only the first batch carries the gap"
    );
}

#[test]
fn given_a_hole_that_no_segment_before_it_bounds_when_deciding_should_leave_it_to_the_link() {
    let now = Instant::now();
    let below_first = caught_up(vec![segment(100, 199), segment(200, 299)], now);
    assert_eq!(
        below_first.next_read(50, Some(400), PullState::Pulling, now, INTERVAL),
        CatchUpRead::Link,
        "offsets below the first segment the origin's retention removed"
    );

    let inside_hole = caught_up(
        vec![segment(0, 99), segment(150, 199), segment(200, 299)],
        now,
    );
    assert_eq!(
        inside_hole.next_read(120, Some(400), PullState::Pulling, now, INTERVAL),
        CatchUpRead::Link,
        "a shadow inside the hole did not end where the segment before it ends"
    );

    let before_newest = caught_up(vec![segment(0, 99), segment(150, 199)], now);
    assert_eq!(
        before_newest.next_read(100, Some(400), PullState::Pulling, now, INTERVAL),
        CatchUpRead::Link,
        "a hole before the newest segment is the link's"
    );
}

#[test]
fn given_a_failed_read_when_deciding_should_pull_over_the_link_until_the_pause_passed() {
    let now = Instant::now();
    let mut catch_up = caught_up(three_segments(), now);

    catch_up.pause(now, INTERVAL);

    assert_eq!(
        catch_up.next_read(0, Some(400), PullState::Pulling, now, INTERVAL),
        CatchUpRead::Link
    );
    assert!(matches!(
        catch_up.next_read(0, Some(400), PullState::Pulling, now + INTERVAL, INTERVAL),
        CatchUpRead::Segment(_)
    ));
}

#[test]
fn given_a_segment_log_when_taking_batches_should_pass_over_the_ones_below_and_stop_before_the_bound()
 {
    let bytes = log(&[(100, 10), (110, 10), (120, 10), (130, 10)]);
    let batch_len = record(0, 100, 0, 10).len() as u64;

    let taken = take_batches(&bytes, 110, 130).expect("whole batches");

    let spans: Vec<(u64, u64)> = taken
        .batches
        .iter()
        .map(|batch| (batch.first_offset(), batch.end_offset()))
        .collect();
    assert_eq!(spans, vec![(110, 120), (120, 130)]);
    assert_eq!(taken.consumed, 3 * batch_len);
    assert_eq!(taken.needs, None);
    assert_eq!(
        taken.batches[0].bytes(),
        &bytes[usize::try_from(batch_len).unwrap()..usize::try_from(2 * batch_len).unwrap()],
        "a batch keeps the bytes of the segment"
    );
}

#[test]
fn given_a_read_that_ends_inside_its_first_batch_when_taking_should_say_how_long_the_batch_is() {
    let bytes = log(&[(100, 10)]);

    let taken = take_batches(&bytes[..bytes.len() - 1], 100, 200).expect("a cut batch");

    assert!(taken.batches.is_empty());
    assert_eq!(taken.needs, Some(bytes.len() as u64));
    assert_eq!(taken.consumed, 0);
}

#[test]
fn given_batches_that_do_not_continue_the_shadow_when_taking_should_refuse_them() {
    let straddling = log(&[(100, 10)]);
    assert_eq!(
        take_batches(&straddling, 105, 200).err(),
        Some(TakeError::Misaligned {
            expected: 105,
            found: 100
        })
    );

    let with_hole = log(&[(100, 10), (115, 10)]);
    assert_eq!(
        take_batches(&with_hole, 100, 200).err(),
        Some(TakeError::Misaligned {
            expected: 110,
            found: 115
        })
    );

    let mut corrupt = log(&[(100, 10)]);
    let last = corrupt.len() - 1;
    corrupt[last] ^= 0xff;
    assert_eq!(
        take_batches(&corrupt, 100, 200).err(),
        Some(TakeError::Checksum)
    );
}

#[test]
fn given_a_sparse_index_when_looking_up_an_offset_should_give_the_position_of_the_batch_at_or_below_it()
 {
    let index: Vec<u8> = [[100_u64, 1, 0], [120, 2, 4_000], [140, 3, 8_000]]
        .into_iter()
        .flatten()
        .flat_map(u64::to_le_bytes)
        .collect();

    assert_eq!(index_position(&index, 99), 0);
    assert_eq!(index_position(&index, 100), 0);
    assert_eq!(index_position(&index, 130), 4_000);
    assert_eq!(index_position(&index, 140), 8_000);
    assert_eq!(index_position(&index, 1_000), 8_000);
    assert_eq!(index_position(&[], 1_000), 0);
}

const CLUSTER: u128 = 0x0dca;

fn prefix() -> ObjectPrefix {
    manifest(Vec::new()).prefix
}

/// A store that holds one segment of the batches of `starts`, its `.index`
/// naming each batch, and a manifest of it.
fn stored_segment(starts: &[(u64, u32)], after_gap: bool) -> (MemoryStore, ManifestSegment) {
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();
    let bytes = log(starts);
    let mut index = Vec::new();
    let mut position = 0_u64;
    for &(base_offset, count) in starts {
        for field in [base_offset, 0, position] {
            index.extend_from_slice(&field.to_le_bytes());
        }
        position += record(0, base_offset, 0, count).len() as u64;
    }
    let (start_offset, last) = (starts[0].0, starts[starts.len() - 1]);
    let stored = ManifestSegment {
        size: bytes.len() as u64,
        ..segment(start_offset, last.0 + u64::from(last.1) - 1)
    };
    let key = |object| {
        layout.segment_key(&SegmentKey {
            prefix: prefix(),
            start_offset,
            object,
        })
    };
    let metadata = UserMetadata::from(&SegmentMetadata {
        start_offset,
        end_offset: stored.end_offset,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        size: stored.size,
        hash: stored.hash,
        starts_after_gap: after_gap,
    });
    let put = |key: String, bytes: Vec<u8>, metadata: UserMetadata| {
        let options = PutOptions {
            metadata,
            ..PutOptions::default()
        };
        store
            .put(&key, PutBody::from_bytes(bytes), &options)
            .now_or_never()
            .unwrap()
            .unwrap();
    };
    put(key(SegmentObject::Log), bytes, metadata);
    put(key(SegmentObject::Index), index, UserMetadata::default());
    put(
        layout.manifest_key(&prefix()),
        manifest(vec![segment(0, start_offset - 1), stored]).encode(),
        UserMetadata::default(),
    );
    (store, stored)
}

fn read_as(reads_as: u128) -> SharedPeerStatus {
    let status = SharedPeerStatus::default();
    status.set(PeerStatus {
        identity: PeerIdentity::Verified {
            cluster_uid: reads_as,
        },
        ..PeerStatus::default()
    });
    status
}

/// A bucket that this node reads as `reads_as`, holding what
/// [`stored_segment`] stored.
fn bucket(starts: &[(u64, u32)], after_gap: bool, reads_as: u128) -> (PeerBucket, ManifestSegment) {
    let (store, stored) = stored_segment(starts, after_gap);
    let bucket = PeerBucket {
        objects: Rc::new(store),
        layout: KeyLayout::new("iggy").unwrap(),
        status: read_as(reads_as),
    };
    (bucket, stored)
}

fn read_of(segment: ManifestSegment, from: u64, start: SegmentStart) -> SegmentRead {
    SegmentRead {
        segment,
        keyed_by_both_offsets: false,
        from,
        until: segment.end_offset + 1,
        start,
        after_gap: None,
    }
}

#[test]
fn given_a_shadow_inside_a_segment_when_reading_it_in_pieces_shorter_than_a_batch_should_take_the_next_whole_batch()
 {
    let starts = [(100, 10), (110, 10), (120, 10)];
    let (bucket, stored) = bucket(&starts, false, CLUSTER);
    let batch_len = record(0, 100, 0, 10).len() as u64;

    let chunk = read_segment(
        bucket,
        CLUSTER,
        prefix(),
        read_of(stored, 110, SegmentStart::Index),
        batch_len / 2,
    )
    .now_or_never()
    .unwrap()
    .expect("a read of the segment");

    let spans: Vec<(u64, u64)> = chunk
        .batches
        .iter()
        .map(|batch| (batch.first_offset(), batch.end_offset()))
        .collect();
    assert_eq!(spans, vec![(110, 120)]);
    assert_eq!(chunk.next_position, 2 * batch_len);
}

#[test]
fn given_a_segment_after_a_hole_when_its_object_marks_the_gap_should_take_it_and_otherwise_refuse()
{
    for (marked, taken) in [(true, true), (false, false)] {
        let (bucket, stored) = bucket(&[(150, 10)], marked, CLUSTER);
        let read = SegmentRead {
            after_gap: Some(100),
            ..read_of(stored, 150, SegmentStart::Position(0))
        };

        let result = read_segment(bucket, CLUSTER, prefix(), read, 1 << 20)
            .now_or_never()
            .unwrap();

        match result {
            Ok(chunk) if taken => assert_eq!(chunk.batches.len(), 1),
            Err(BucketReadError::UnmarkedGap) if !taken => {}
            other => panic!("marked {marked}: {other:?}"),
        }
    }
}

/// The reads a pull gets from [`PeerStore::manifest_objects`], as the shard
/// hands them out.
#[compio::test]
async fn given_a_segment_after_a_marked_gap_when_reading_through_the_peers_tier_service_should_take_it()
 {
    let (store, stored) = stored_segment(&[(150, 10)], true);
    let layout = KeyLayout::new("iggy").unwrap();
    let status = read_as(CLUSTER);
    let peer = PeerStore::new(
        "dc-b".to_owned(),
        layout.clone(),
        ReadOnlyStore::new(store),
        Rc::new(IggyMessageBus::new(0)),
        &TierServiceConfig::default(),
        status.clone(),
    );
    let bucket = PeerBucket {
        objects: peer.manifest_objects(),
        layout,
        status,
    };
    let read = SegmentRead {
        after_gap: Some(100),
        ..read_of(stored, 150, SegmentStart::Position(0))
    };

    let chunk = read_segment(bucket, CLUSTER, prefix(), read, 1 << 20)
        .await
        .expect("a read across the marked gap");

    assert_eq!(chunk.batches.len(), 1);
    assert_eq!(chunk.batches[0].first_offset(), 150);
}

#[test]
fn given_a_root_that_this_node_reads_as_another_cluster_when_reading_should_take_nothing() {
    let (bucket, stored) = bucket(&[(100, 10)], false, CLUSTER + 1);

    let segment = read_segment(
        bucket.clone(),
        CLUSTER,
        prefix(),
        read_of(stored, 100, SegmentStart::Position(0)),
        1 << 20,
    )
    .now_or_never()
    .unwrap();
    let manifest = read_manifest(bucket, CLUSTER, prefix())
        .now_or_never()
        .unwrap();

    assert!(matches!(segment, Err(BucketReadError::OtherCluster)));
    assert!(matches!(manifest, Err(BucketReadError::OtherCluster)));
}

#[test]
fn given_a_successor_that_asked_about_the_log_when_reading_should_take_nothing_until_the_fence_lapses()
 {
    let (bucket, stored) = bucket(&[(100, 10)], false, CLUSTER);
    let read = |bucket: &PeerBucket| {
        read_segment(
            bucket.clone(),
            CLUSTER,
            prefix(),
            read_of(stored, 100, SegmentStart::Position(0)),
            1 << 20,
        )
        .now_or_never()
        .unwrap()
    };
    let asked = Instant::now();
    assert!(bucket.status.note_recovery_probe(CLUSTER + 1, asked));
    assert!(
        read(&bucket).is_ok(),
        "a probe of another cluster fences nothing"
    );

    assert!(
        bucket.status.note_recovery_probe(CLUSTER, asked),
        "the first probe of the cluster starts the stop"
    );
    assert!(
        !bucket
            .status
            .note_recovery_probe(CLUSTER, asked + RECOVERY_PROBE_FENCE / 2),
        "a probe while the stop holds renews it"
    );
    let manifest = read_manifest(bucket.clone(), CLUSTER, prefix())
        .now_or_never()
        .unwrap();

    assert!(matches!(read(&bucket), Err(BucketReadError::OtherCluster)));
    assert!(matches!(manifest, Err(BucketReadError::OtherCluster)));
    let renewed = asked + RECOVERY_PROBE_FENCE / 2;
    assert!(bucket.status.recovery_probed(CLUSTER, renewed));
    assert!(
        bucket
            .status
            .recovery_probed(CLUSTER, asked + RECOVERY_PROBE_FENCE)
    );
    assert!(
        !bucket
            .status
            .recovery_probed(CLUSTER, renewed + RECOVERY_PROBE_FENCE)
    );
    assert!(
        bucket
            .status
            .note_recovery_probe(CLUSTER, renewed + RECOVERY_PROBE_FENCE),
        "a probe after the stop lapsed starts a new one"
    );
}

#[test]
fn given_a_manifest_in_the_bucket_when_read_should_decode_it_for_its_partition_alone() {
    let (bucket, stored) = bucket(&[(100, 10)], false, CLUSTER);

    let manifest = read_manifest(bucket.clone(), CLUSTER, prefix())
        .now_or_never()
        .unwrap()
        .expect("the manifest");
    let other = ObjectPrefix {
        partition_id: 1,
        ..prefix()
    };
    let missing = read_manifest(bucket, CLUSTER, other)
        .now_or_never()
        .unwrap();

    assert_eq!(manifest.segments.last(), Some(&stored));
    assert!(missing.is_err(), "no manifest of another partition");
}
