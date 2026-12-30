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
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]

use std::cell::Cell;
use std::collections::HashMap;
use std::ops::Range;

use iggy_object_store::{
    DeleteOutcome, InlineTierExecutor, ListPage, ListRequest, ManifestSegment, MemoryStore,
    ObjectMeta, ObjectRange, PutBody, PutOptions, PutOutcome, SEGMENT_HASH_LEN, TierScope,
    UserMetadata,
};
use server_common::yield_to_reactor;
use std::future::Future;

use super::*;

const PREFIX: ObjectPrefix = ObjectPrefix {
    stream_id: 1,
    topic_id: 2,
    partition_id: 0,
    created_revision: 7,
};
const INDEX_BYTES: u64 = 2 * IGGY_INDEX_SIZE as u64;

fn metadata(start: u64, end: u64) -> SegmentMetadata {
    SegmentMetadata {
        start_offset: start,
        end_offset: end,
        start_timestamp: 1_000 + start,
        end_timestamp: 1_000 + end,
        max_timestamp: 1_000 + end,
        size: (end - start + 1) * 100,
        hash: [u8::try_from(start % 251).unwrap(); SEGMENT_HASH_LEN],
        starts_after_gap: false,
    }
}

fn crc(start: u64) -> u32 {
    u32::try_from(start).unwrap() ^ 0x00ab_cdef
}

/// The view of a store that holds the segments `objects` whole, as their
/// uploads left them, asked to walk from `from` to `front`.
fn view(objects: &[(u64, u64)], from: u64, front: u64) -> StoreView {
    let mut listed = BTreeMap::new();
    let mut logs = BTreeMap::new();
    for &(start, end) in objects {
        let metadata = metadata(start, end);
        listed.insert(
            start,
            ListedSegment {
                log_size: Some(metadata.size),
                index_size: Some(INDEX_BYTES),
            },
        );
        logs.insert(
            start,
            StoredLog::Found {
                size: metadata.size,
                crc32c: Some(crc(start)),
                metadata: Ok(metadata),
            },
        );
    }
    StoreView {
        request: StoreViewRequest {
            prefix: PREFIX,
            from,
            front,
            local_sealed: Vec::new(),
        },
        listed,
        logs,
        manifest: ManifestRead::Absent,
    }
}

fn manifest(segments: &[(u64, u64)], trim_point: Option<u64>) -> ManifestRead {
    ManifestRead::Read(PartitionManifest {
        prefix: PREFIX,
        published_at: 1,
        writer: iggy_object_store::ManifestWriter::default(),
        floor: segments.last().map(|(_, end)| *end),
        trim_point,
        segments_keyed_by_both_offsets: false,
        may_hold_unpublished_whole_batches: false,
        segments: segments
            .iter()
            .map(|&(start, end)| {
                let metadata = metadata(start, end);
                ManifestSegment {
                    start_offset: start,
                    end_offset: end,
                    start_timestamp: metadata.start_timestamp,
                    end_timestamp: metadata.end_timestamp,
                    max_timestamp: metadata.max_timestamp,
                    size: metadata.size,
                    crc32c: crc(start),
                    hash: metadata.hash,
                }
            })
            .collect(),
    })
}

fn remote(start: u64, end: u64) -> ChainRecord {
    let metadata = metadata(start, end);
    ChainRecord::Remote(SegmentRecord {
        start_offset: start,
        end_offset: end,
        start_timestamp: metadata.start_timestamp,
        end_timestamp: metadata.end_timestamp,
        max_timestamp: metadata.max_timestamp,
        size: metadata.size,
        incarnation: PREFIX.created_revision,
        hash: metadata.hash,
        crc32c: crc(start),
        source: HashSource::Disk,
        starts_after_gap: false,
    })
}

/// What a partition knows of itself: its first `.log` at `front`, retention
/// through `watermark`, the floor at `floor`, one replica.
struct Local {
    front: u64,
    watermark: u64,
    floor: Option<u64>,
    stems: Vec<u64>,
    anchors: BTreeMap<u64, SegmentAnchor>,
    sealed: Vec<(u64, u64)>,
    checkpoint_start: Option<u64>,
    front_gap_start: Option<u64>,
}

impl Local {
    fn new(front: u64, watermark: u64, floor: Option<u64>) -> Self {
        Self {
            front,
            watermark,
            floor,
            stems: Vec::new(),
            anchors: BTreeMap::new(),
            sealed: Vec::new(),
            checkpoint_start: None,
            front_gap_start: None,
        }
    }

    fn input(&self) -> RebuildInput<'_> {
        RebuildInput {
            local: LocalFront {
                front: Some(self.front),
                watermark: (self.watermark > 0).then_some(self.watermark),
                floor: self.floor,
                consumer_barrier: ConsumerBarrier::None,
                stems_without_log: &self.stems,
                replica_count: REPLICAS,
                front_gap_start: self.front_gap_start,
            },
            created_revision: PREFIX.created_revision,
            anchors: &self.anchors,
            local_sealed: &self.sealed,
            checkpoint_start: self.checkpoint_start,
        }
    }

    fn rebuild(&self, view: &StoreView) -> Result<RebuiltFront, ChainLost> {
        rebuild_front(view, &self.input()).map_err(|failure| match failure {
            RebuildFailure::Lost(lost) => lost,
            unread @ RebuildFailure::Unread { .. } => panic!("{unread:?}"),
        })
    }
}

/// The replicas of the group a copy in these tests belongs to.
const REPLICAS: u8 = 3;

/// [`chain_loss`] for a copy of a group of [`REPLICAS`].
fn local_front(front: Option<u64>, watermark: u64, floor: Option<u64>, stems: &[u64]) -> ChainLoss {
    copy_front(front, watermark, floor, stems, REPLICAS)
}

fn copy_front(
    front: Option<u64>,
    watermark: u64,
    floor: Option<u64>,
    stems: &[u64],
    replica_count: u8,
) -> ChainLoss {
    chain_loss(&LocalFront {
        front,
        watermark: (watermark > 0).then_some(watermark),
        floor,
        consumer_barrier: ConsumerBarrier::None,
        stems_without_log: stems,
        replica_count,
        front_gap_start: None,
    })
}

fn anchor(planted_start: u64, sealed_start: u64, sealed_end: u64) -> SegmentAnchor {
    SegmentAnchor {
        planted_start,
        sealed_start,
        sealed_end,
    }
}

fn lost(from: u64, to: u64, reason: ChainLostReason) -> ChainLost {
    ChainLost { from, to, reason }
}

#[test]
fn given_no_local_log_when_deciding_should_refuse() {
    for (floor, stems) in [
        (None, &[][..]),
        (Some(99), &[0, 50][..]),
        (Some(99), &[][..]),
    ] {
        assert_eq!(
            local_front(None, 0, floor, stems),
            ChainLoss::Refuse(lost(0, u64::MAX, ChainLostReason::NoLocalLog))
        );
    }
    assert_eq!(
        local_front(None, 41, Some(99), &[]),
        ChainLoss::Refuse(lost(42, u64::MAX, ChainLostReason::NoLocalLog))
    );
}

#[test]
fn given_a_front_at_or_below_the_first_kept_offset_when_deciding_should_open_a_fresh_chain() {
    assert_eq!(local_front(Some(0), 0, Some(99), &[]), ChainLoss::Fresh);
    assert_eq!(
        local_front(Some(42), 41, Some(99), &[10, 20]),
        ChainLoss::Fresh
    );
    assert_eq!(local_front(Some(30), 41, Some(99), &[10]), ChainLoss::Fresh);
}

/// Retention of a topic that is not tiered yet trims each replica on its
/// own and commits no watermark, and leaves a front above the watermark
/// with nothing evicted. So does the loss of the front with the chain. The
/// store holds nothing below that front, and every replica can be in that
/// state after a restart before its first chain write, so each starts a
/// fresh chain. A copy with peers withholds its trim point, see
/// [`untrimmed_front`].
#[test]
fn given_a_front_above_the_trim_with_no_trace_of_an_eviction_when_deciding_should_open_a_fresh_chain()
 {
    for replica_count in [1, REPLICAS] {
        assert_eq!(
            copy_front(Some(50), 0, None, &[], replica_count),
            ChainLoss::Fresh
        );
        // Files of segments retention removed say nothing about an eviction.
        assert_eq!(
            copy_front(Some(50), 20, None, &[10, 20], replica_count),
            ChainLoss::Fresh
        );
    }
}

/// A chain without a trim point accounts for no front above the first
/// offset retention kept. A copy with peers withholds the trim point of
/// such a front, and a sole copy records it.
#[test]
fn given_a_chain_without_a_trim_point_when_deciding_should_withhold_only_a_front_above_the_first_kept_offset_with_peers()
 {
    let untrimmed = untrimmed_front(Some(50), None, Some(20), REPLICAS).unwrap();
    assert_eq!(
        untrimmed,
        UntrimmedFront {
            first_start: 50,
            first_kept: 21,
        }
    );
    assert_eq!(untrimmed.trim_point(), 49);
    assert!(matches!(
        untrimmed.refusal(),
        PartitionRecoveryRefusal::FrontWithoutTrimPoint {
            first_start: 50,
            first_kept: 21,
        }
    ));
    assert_eq!(
        untrimmed_front(Some(50), None, None, REPLICAS).map(|front| front.trim_point()),
        Some(49)
    );
    assert!(untrimmed_front(Some(21), None, Some(20), REPLICAS).is_none());
    assert!(untrimmed_front(Some(0), None, None, REPLICAS).is_none());
    assert!(untrimmed_front(None, None, None, REPLICAS).is_none());
    assert!(untrimmed_front(Some(50), None, None, 1).is_none());
}

/// A linked log can start after a gap, and a chain an older build created
/// records no trim point for that front. A gap from the first kept offset
/// or lower accounts for the front, and one that starts above it leaves
/// the offsets between them unaccounted for.
#[test]
fn given_a_chain_without_a_trim_point_when_the_front_starts_after_a_gap_should_withhold_only_a_gap_above_the_first_kept_offset()
 {
    assert!(untrimmed_front(Some(50), Some(0), None, REPLICAS).is_none());
    assert!(untrimmed_front(Some(50), Some(21), Some(20), REPLICAS).is_none());
    assert!(untrimmed_front(Some(50), Some(10), Some(20), REPLICAS).is_none());
    assert_eq!(
        untrimmed_front(Some(50), Some(22), Some(20), REPLICAS),
        Some(UntrimmedFront {
            first_start: 50,
            first_kept: 21,
        })
    );
}

#[test]
fn given_a_front_above_the_trim_and_a_floor_or_a_stem_when_deciding_should_rebuild() {
    assert_eq!(local_front(Some(50), 0, Some(49), &[]), ChainLoss::Rebuild);
    assert_eq!(local_front(Some(50), 0, None, &[10]), ChainLoss::Rebuild);
    assert_eq!(local_front(Some(50), 20, None, &[21]), ChainLoss::Rebuild);
}

/// [`chain_loss`] for a copy under the truncation watermark 20 whose
/// lowest stored consumer offset is `barrier`. Its front is at 30 above
/// the stems of evicted segments at 21 and 25 when `evicted`, else at 21
/// above the stems of segments at 10 and 15 that the barrier kept.
fn barrier_front(evicted: bool, barrier: ConsumerBarrier, replica_count: u8) -> ChainLoss {
    let (front, stems): (u64, &[u64]) = if evicted {
        (30, &[21, 25])
    } else {
        (21, &[10, 15])
    };
    chain_loss(&LocalFront {
        front: Some(front),
        watermark: Some(20),
        floor: None,
        consumer_barrier: barrier,
        stems_without_log: stems,
        replica_count,
        front_gap_start: None,
    })
}

/// Retention kept the segments that end above the barrier, and nothing on
/// disk says which, so the copy waits for a peer that kept its chain, both
/// where it would rebuild from the store and where it would open a fresh
/// chain.
#[test]
fn given_a_copy_with_peers_and_a_consumer_below_the_watermark_when_deciding_should_refuse() {
    let below = lost(6, 20, ChainLostReason::BelowConsumerBarrier { barrier: 5 });
    for evicted in [true, false] {
        assert_eq!(
            barrier_front(evicted, ConsumerBarrier::At(5), REPLICAS),
            ChainLoss::Refuse(below)
        );
    }
}

#[test]
fn given_a_consumer_at_or_above_the_watermark_when_deciding_should_decide_as_without_one() {
    for barrier in [
        ConsumerBarrier::None,
        ConsumerBarrier::At(20),
        ConsumerBarrier::At(25),
    ] {
        assert_eq!(barrier_front(true, barrier, REPLICAS), ChainLoss::Rebuild);
        assert_eq!(barrier_front(false, barrier, REPLICAS), ChainLoss::Fresh);
    }
}

/// A copy evicted up to the floor 20. The local log starts at or below the
/// offset after the barrier, so it holds every segment retention kept for
/// the consumer, and only a front above that offset is refused, for the
/// offsets below it.
#[test]
fn given_a_copy_with_peers_whose_log_holds_what_a_consumer_needs_when_deciding_should_decide_as_without_one()
 {
    let decide = |front| {
        chain_loss(&LocalFront {
            front: Some(front),
            watermark: Some(3),
            floor: Some(20),
            consumer_barrier: ConsumerBarrier::At(1),
            stems_without_log: &[],
            replica_count: REPLICAS,
            front_gap_start: None,
        })
    };
    for front in [0, 1, 2] {
        assert_eq!(decide(front), ChainLoss::Fresh, "front {front}");
    }
    assert_eq!(
        decide(3),
        ChainLoss::Refuse(lost(
            2,
            2,
            ChainLostReason::BelowConsumerBarrier { barrier: 1 }
        ))
    );
}

/// Tiering just turned on, so no copy wrote a chain yet, and none has a
/// tiered floor or an `.index` or `.anchor` without its `.log`: nothing left
/// the disk, so no chain recorded a segment kept for the consumer, and every
/// copy would be refused alike.
#[test]
fn given_a_copy_with_peers_that_evicted_nothing_when_a_consumer_needs_offsets_below_its_log_should_decide_as_without_one()
 {
    for barrier in [
        ConsumerBarrier::At(1),
        ConsumerBarrier::Unknown {
            lowest_loaded: None,
        },
    ] {
        let decide = |front| {
            chain_loss(&LocalFront {
                front: Some(front),
                watermark: Some(3),
                floor: None,
                consumer_barrier: barrier,
                stems_without_log: &[],
                replica_count: REPLICAS,
                front_gap_start: None,
            })
        };
        assert_eq!(decide(3), ChainLoss::Fresh, "{barrier:?}");
        assert_eq!(decide(4), ChainLoss::Fresh, "{barrier:?}");
        assert_eq!(decide(10), ChainLoss::Fresh, "{barrier:?}");
    }
}

/// An offset file that did not load may hold any offset, so a copy with
/// peers that evicted is refused while its local log starts above the first
/// offset.
#[test]
fn given_a_copy_with_peers_and_a_consumer_offset_that_did_not_load_when_deciding_should_refuse_a_log_above_the_first_offset()
 {
    for (floor, stems) in [(Some(20), &[][..]), (None, &[5][..])] {
        let decide = |front| {
            chain_loss(&LocalFront {
                front: Some(front),
                watermark: Some(20),
                floor,
                consumer_barrier: ConsumerBarrier::Unknown {
                    lowest_loaded: Some(1),
                },
                stems_without_log: stems,
                replica_count: REPLICAS,
                front_gap_start: None,
            })
        };
        assert_eq!(decide(0), ChainLoss::Fresh);
        assert_eq!(
            decide(10),
            ChainLoss::Refuse(lost(0, 9, ChainLostReason::UnknownConsumerOffset))
        );
        assert_eq!(
            decide(30),
            ChainLoss::Refuse(lost(0, 20, ChainLostReason::UnknownConsumerOffset))
        );
    }
}

/// A sole copy has no peer to take the chain from.
#[test]
fn given_a_sole_copy_and_a_consumer_below_the_watermark_when_deciding_should_decide_as_without_one()
{
    assert_eq!(
        barrier_front(true, ConsumerBarrier::At(5), 1),
        ChainLoss::Rebuild
    );
    assert_eq!(
        barrier_front(false, ConsumerBarrier::At(5), 1),
        ChainLoss::Fresh
    );
}

#[test]
fn given_a_store_that_holds_the_whole_front_when_rebuilding_should_chain_it_from_the_trim() {
    let view = view(&[(10, 19), (20, 29), (30, 39), (40, 49)], 20, 50);
    let local = Local::new(50, 19, Some(49));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(
        rebuilt.records,
        vec![
            ChainRecord::TrimPoint(19),
            remote(20, 29),
            remote(30, 39),
            remote(40, 49),
        ]
    );
    assert_eq!(rebuilt.remote_segments, 3);
    assert_eq!(rebuilt.trim_point, Some(19));
}

#[test]
fn given_nothing_trimmed_when_rebuilding_should_chain_from_offset_zero_without_a_trim_point() {
    let view = view(&[(0, 9), (10, 19)], 0, 20);
    let local = Local::new(20, 0, Some(19));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(rebuilt.records, vec![remote(0, 9), remote(10, 19)]);
    assert_eq!(rebuilt.trim_point, None);
}

#[test]
fn given_a_trim_inside_a_segment_when_rebuilding_should_start_at_the_segment_that_holds_it() {
    let view = view(&[(0, 9), (10, 19), (20, 29)], 15, 30);
    let local = Local::new(30, 14, Some(29));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(
        rebuilt.records,
        vec![ChainRecord::TrimPoint(14), remote(10, 19), remote(20, 29)]
    );
}

#[test]
fn given_trimmed_objects_still_in_the_store_when_rebuilding_should_start_at_the_first_kept_offset()
{
    // The object at 10 is gone, so a walk from the first listed key would
    // stop there.
    let mut view = view(&[(0, 9), (20, 29), (30, 39)], 20, 40);
    view.manifest = manifest(&[(0, 9), (20, 29), (30, 39)], Some(19));
    let local = Local::new(40, 19, Some(39));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(
        rebuilt.records,
        vec![ChainRecord::TrimPoint(19), remote(20, 29), remote(30, 39)]
    );
}

#[test]
fn given_a_manifest_and_a_store_with_other_trims_when_rebuilding_should_take_the_trim_from_the_watermark()
 {
    let mut view = view(&[(0, 9), (10, 19), (20, 29), (30, 39)], 20, 40);
    view.manifest = manifest(&[(10, 19), (20, 29), (30, 39)], Some(9));
    let local = Local::new(40, 19, Some(39));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(rebuilt.trim_point, Some(19));
    assert_eq!(rebuilt.records[0], ChainRecord::TrimPoint(19));
    assert!(
        rebuilt
            .records
            .iter()
            .filter_map(ChainRecord::segment)
            .all(|segment| segment.end_offset > 19),
        "{:?}",
        rebuilt.records
    );
}

#[test]
fn given_no_object_at_the_first_kept_offset_when_rebuilding_should_refuse_up_to_the_next_object() {
    let view = view(&[(20, 29), (30, 39)], 10, 40);
    let local = Local::new(40, 9, Some(39));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 19, ChainLostReason::MissingObject))
    );
}

#[test]
fn given_a_trimmed_object_below_a_missing_first_one_when_rebuilding_should_refuse_the_missing_range()
 {
    let view = view(&[(0, 9), (20, 29)], 10, 30);
    let local = Local::new(30, 9, Some(29));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 19, ChainLostReason::MissingObject))
    );
}

#[test]
fn given_a_missing_middle_object_when_rebuilding_should_refuse_its_range() {
    let view = view(&[(0, 9), (20, 29)], 0, 30);
    let local = Local::new(30, 0, Some(29));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 19, ChainLostReason::MissingObject))
    );
}

#[test]
fn given_a_missing_last_object_when_rebuilding_should_refuse_up_to_the_front() {
    let view = view(&[(0, 9)], 0, 30);
    let local = Local::new(30, 0, Some(29));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 29, ChainLostReason::MissingObject))
    );
}

#[test]
fn given_an_object_that_ends_above_the_floor_when_rebuilding_should_refuse() {
    let view = view(&[(0, 9), (10, 29)], 0, 30);
    let local = Local::new(30, 0, Some(19));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(
            10,
            29,
            ChainLostReason::AboveFloor { floor: Some(19) }
        ))
    );
}

#[test]
fn given_a_front_above_the_floor_when_rebuilding_should_refuse_the_offsets_above_it() {
    let view = view(&[(0, 9), (10, 19), (20, 29)], 0, 30);
    let local = Local::new(30, 0, Some(19));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(
            20,
            29,
            ChainLostReason::AboveFloor { floor: Some(19) }
        ))
    );
}

#[test]
fn given_no_floor_when_rebuilding_should_refuse_the_whole_front() {
    let view = view(&[(0, 9)], 0, 10);
    let local = Local::new(10, 0, None);

    assert_eq!(
        local.rebuild(&view),
        Err(lost(0, 9, ChainLostReason::AboveFloor { floor: None }))
    );
}

#[test]
fn given_metadata_that_names_another_start_when_rebuilding_should_refuse() {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    view.logs.insert(
        10,
        StoredLog::Found {
            size: metadata(10, 19).size,
            crc32c: Some(crc(10)),
            metadata: Ok(SegmentMetadata {
                start_offset: 11,
                ..metadata(10, 19)
            }),
        },
    );
    let local = Local::new(20, 0, Some(19));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(
            10,
            19,
            ChainLostReason::MisplacedObject {
                start: 10,
                recorded: 11
            }
        ))
    );
}

#[test]
fn given_metadata_that_does_not_decode_when_rebuilding_should_refuse() {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    view.logs.insert(
        0,
        StoredLog::Found {
            size: metadata(0, 9).size,
            crc32c: Some(crc(0)),
            metadata: Err(SegmentMetadataError::Missing("end-offset")),
        },
    );
    let local = Local::new(20, 0, Some(19));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(0, 9, ChainLostReason::UnreadableMetadata { start: 0 }))
    );
}

#[test]
fn given_an_object_of_another_size_than_its_metadata_when_rebuilding_should_refuse() {
    let size = metadata(10, 19).size;
    for (listed, headed) in [(size + 1, size + 1), (size, size + 1), (size + 1, size)] {
        let mut view = view(&[(0, 9), (10, 19)], 0, 20);
        view.listed.insert(
            10,
            ListedSegment {
                log_size: Some(listed),
                index_size: Some(INDEX_BYTES),
            },
        );
        view.logs.insert(
            10,
            StoredLog::Found {
                size: headed,
                crc32c: Some(crc(10)),
                metadata: Ok(metadata(10, 19)),
            },
        );
        let local = Local::new(20, 0, Some(19));

        assert_eq!(
            local.rebuild(&view),
            Err(lost(
                10,
                19,
                ChainLostReason::SizeMismatch {
                    start: 10,
                    listed,
                    recorded: size
                }
            )),
            "listed {listed}, head {headed}"
        );
    }
}

#[test]
fn given_an_object_gone_after_the_listing_when_rebuilding_should_refuse_it_as_missing() {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    view.logs.insert(10, StoredLog::Gone);
    let local = Local::new(20, 0, Some(19));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 19, ChainLostReason::MissingObject))
    );
}

#[test]
fn given_a_store_without_checksums_when_the_manifest_lists_the_segment_should_take_its_checksum() {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    for start in [0, 10] {
        if let Some(StoredLog::Found { crc32c, .. }) = view.logs.get_mut(&start) {
            *crc32c = None;
        }
    }
    view.manifest = manifest(&[(0, 9), (10, 19)], None);
    let local = Local::new(20, 0, Some(19));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(rebuilt.records, vec![remote(0, 9), remote(10, 19)]);
}

#[test]
fn given_a_store_without_checksums_when_the_manifest_does_not_list_the_segment_should_refuse() {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    for start in [0, 10] {
        if let Some(StoredLog::Found { crc32c, .. }) = view.logs.get_mut(&start) {
            *crc32c = None;
        }
    }
    // Published before the second segment was confirmed.
    view.manifest = manifest(&[(0, 9)], None);
    let local = Local::new(20, 0, Some(19));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 19, ChainLostReason::NoChecksum { start: 10 }))
    );
}

#[test]
fn given_a_log_without_a_hint_when_rebuilding_should_keep_the_recorded_range() {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    view.listed.get_mut(&10).unwrap().index_size = None;
    let local = Local::new(20, 0, Some(19));
    assert_eq!(
        local.rebuild(&view).unwrap().records,
        [remote(0, 9), remote(10, 19)]
    );
}

#[test]
fn given_an_empty_or_partial_index_when_rebuilding_should_refuse() {
    for (index_size, reason) in [
        (Some(0), ChainLostReason::IndexSize { start: 10, size: 0 }),
        (
            Some(INDEX_BYTES + 1),
            ChainLostReason::IndexSize {
                start: 10,
                size: INDEX_BYTES + 1,
            },
        ),
    ] {
        let mut view = view(&[(0, 9), (10, 19)], 0, 20);
        if let Some(listed) = view.listed.get_mut(&10) {
            listed.index_size = index_size;
        }
        let local = Local::new(20, 0, Some(19));

        assert_eq!(
            local.rebuild(&view),
            Err(lost(10, 19, reason)),
            "{index_size:?}"
        );
    }
}

#[test]
fn given_an_index_without_its_log_when_rebuilding_should_refuse_it_as_missing() {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    if let Some(listed) = view.listed.get_mut(&10) {
        listed.log_size = None;
    }
    view.logs.remove(&10);
    let local = Local::new(20, 0, Some(19));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 19, ChainLostReason::MissingObject))
    );
}

#[test]
fn given_a_manifest_that_records_a_segment_differently_when_rebuilding_should_refuse() {
    let mut disagreeing = view(&[(0, 9), (10, 19)], 0, 20);
    disagreeing.manifest = manifest(&[(0, 9), (10, 19)], None);
    if let ManifestRead::Read(manifest) = &mut disagreeing.manifest {
        manifest.segments[1].hash[0] ^= 1;
    }
    let local = Local::new(20, 0, Some(19));

    assert_eq!(
        local.rebuild(&disagreeing),
        Err(lost(
            10,
            19,
            ChainLostReason::ManifestDisagrees { start: 10 }
        ))
    );

    if let ManifestRead::Read(manifest) = &mut disagreeing.manifest {
        manifest.segments[1].hash[0] ^= 1;
        manifest.segments[0].crc32c ^= 1;
    }
    assert_eq!(
        local.rebuild(&disagreeing),
        Err(lost(0, 9, ChainLostReason::ManifestDisagrees { start: 0 }))
    );
}

/// A change of one timestamp of a manifest segment.
type TimestampShift = fn(&mut ManifestSegment);

#[test]
fn given_a_manifest_that_records_other_timestamps_when_rebuilding_should_refuse() {
    let shifts: [(&str, TimestampShift); 2] = [
        ("start", |segment| segment.start_timestamp += 1),
        ("end", |segment| segment.end_timestamp += 1),
    ];
    for (timestamp, shift) in shifts {
        let mut view = view(&[(0, 9), (10, 19)], 0, 20);
        view.manifest = manifest(&[(0, 9), (10, 19)], None);
        if let ManifestRead::Read(manifest) = &mut view.manifest {
            shift(&mut manifest.segments[1]);
        }
        let local = Local::new(20, 0, Some(19));

        assert_eq!(
            local.rebuild(&view),
            Err(lost(
                10,
                19,
                ChainLostReason::ManifestDisagrees { start: 10 }
            )),
            "{timestamp} timestamp"
        );
    }
}

/// The primary that wrote the manifest can have recovered the largest
/// timestamp of a segment otherwise than the one that stored its object.
/// Neither one is above the newest batch's, so the larger one is nearer.
#[test]
fn given_a_manifest_that_records_another_largest_timestamp_when_rebuilding_should_take_the_larger_one()
 {
    let stored = metadata(10, 19).max_timestamp;
    for listed in [stored + 1, stored - 1] {
        let mut view = view(&[(0, 9), (10, 19)], 0, 20);
        view.manifest = manifest(&[(0, 9), (10, 19)], None);
        if let ManifestRead::Read(manifest) = &mut view.manifest {
            manifest.segments[1].max_timestamp = listed;
        }
        let local = Local::new(20, 0, Some(19));

        let rebuilt = local.rebuild(&view).unwrap();

        let max_timestamps: Vec<_> = rebuilt
            .records
            .iter()
            .filter_map(ChainRecord::segment)
            .map(|segment| segment.max_timestamp)
            .collect();
        assert_eq!(
            max_timestamps,
            [metadata(0, 9).max_timestamp, listed.max(stored)],
            "the manifest lists {listed}"
        );
    }
}

#[test]
fn given_a_manifest_that_lists_a_segment_the_walk_skips_when_rebuilding_should_refuse() {
    let mut view = view(&[(0, 9), (20, 29)], 0, 30);
    view.manifest = manifest(&[(0, 9), (10, 19), (20, 29)], None);
    let mut local = Local::new(30, 0, Some(29));
    local.anchors.insert(
        20,
        SegmentAnchor {
            planted_start: 20,
            sealed_start: 0,
            sealed_end: 9,
        },
    );

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 19, ChainLostReason::ManifestSkipped { start: 10 }))
    );
}

#[test]
fn given_a_manifest_that_lags_the_store_when_rebuilding_should_take_the_later_segments_from_the_store()
 {
    let mut view = view(&[(0, 9), (10, 19), (20, 29)], 0, 30);
    view.manifest = manifest(&[(0, 9)], None);
    let local = Local::new(30, 0, Some(29));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(
        rebuilt.records,
        vec![remote(0, 9), remote(10, 19), remote(20, 29)]
    );
}

#[test]
fn given_a_manifest_of_another_incarnation_when_rebuilding_should_refuse() {
    let mut view = view(&[(0, 9)], 0, 10);
    view.manifest = manifest(&[(0, 9)], None);
    if let ManifestRead::Read(manifest) = &mut view.manifest {
        manifest.prefix.created_revision += 1;
    }
    let local = Local::new(10, 0, Some(9));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(0, 9, ChainLostReason::ForeignManifest))
    );
}

#[test]
fn given_a_manifest_that_was_not_read_when_rebuilding_should_rebuild_without_it() {
    for manifest in [
        ManifestRead::TooLarge {
            size: MANIFEST_CROSS_CHECK_BYTES_MAX + 1,
        },
        ManifestRead::Undecodable(ManifestError::Truncated(3)),
    ] {
        let mut view = view(&[(0, 9), (10, 19)], 0, 20);
        view.manifest = manifest;
        let local = Local::new(20, 0, Some(19));

        assert_eq!(
            local.rebuild(&view).unwrap().records,
            vec![remote(0, 9), remote(10, 19)]
        );
    }
}

#[test]
fn given_a_stem_on_disk_that_the_walk_does_not_take_when_rebuilding_should_refuse() {
    let view = view(&[(0, 9), (10, 19)], 0, 20);
    let mut local = Local::new(20, 0, Some(19));
    local.stems = vec![0, 5, 10];

    assert_eq!(
        local.rebuild(&view),
        Err(lost(5, 9, ChainLostReason::StrayFile { start: 5 }))
    );
}

#[test]
fn given_stems_of_walked_and_of_trimmed_segments_when_rebuilding_should_accept_them() {
    let view = view(&[(10, 19), (20, 29)], 10, 30);
    let mut local = Local::new(30, 9, Some(29));
    local.stems = vec![0, 5, 10, 20];

    assert!(local.rebuild(&view).is_ok());
}

#[test]
fn given_a_gap_an_anchor_names_when_rebuilding_should_walk_past_it() {
    let view = view(&[(0, 9), (100, 109)], 0, 110);
    let mut local = Local::new(110, 0, Some(109));
    local.anchors.insert(
        100,
        SegmentAnchor {
            planted_start: 100,
            sealed_start: 0,
            sealed_end: 9,
        },
    );
    local.stems = vec![0, 100];

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(rebuilt.records, vec![remote(0, 9), remote(100, 109)]);
}

#[test]
fn given_a_gap_up_to_the_front_that_an_anchor_names_when_rebuilding_should_end_before_it() {
    let view = view(&[(0, 9)], 0, 100);
    let mut local = Local::new(100, 0, Some(9));
    local.anchors.insert(
        100,
        SegmentAnchor {
            planted_start: 100,
            sealed_start: 0,
            sealed_end: 9,
        },
    );

    assert_eq!(local.rebuild(&view).unwrap().records, vec![remote(0, 9)]);
}

#[test]
fn given_a_gap_without_an_anchor_when_rebuilding_should_refuse_it() {
    let view = view(&[(0, 9), (100, 109)], 0, 110);
    let mut local = Local::new(110, 0, Some(109));
    // An anchor of another predecessor covers nothing here.
    local.anchors.insert(
        100,
        SegmentAnchor {
            planted_start: 100,
            sealed_start: 0,
            sealed_end: 8,
        },
    );

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 99, ChainLostReason::MissingObject))
    );
}

/// Mark the object keyed `start` of `view` as a segment that starts after a
/// gap, as its upload did.
fn mark_after_gap(view: &mut StoreView, start: u64) {
    let Some(StoredLog::Found {
        metadata: Ok(metadata),
        ..
    }) = view.logs.get_mut(&start)
    else {
        panic!("the view holds no object at {start}");
    };
    metadata.starts_after_gap = true;
}

fn remote_after_gap(start: u64, end: u64) -> ChainRecord {
    let ChainRecord::Remote(record) = remote(start, end) else {
        unreachable!()
    };
    ChainRecord::Remote(SegmentRecord {
        starts_after_gap: true,
        ..record
    })
}

#[test]
fn given_a_gap_the_next_object_starts_after_when_rebuilding_should_walk_past_it() {
    let mut view = view(&[(0, 9), (100, 109), (110, 119)], 0, 120);
    mark_after_gap(&mut view, 100);
    let mut local = Local::new(120, 0, Some(119));
    local.stems = vec![0, 100, 110];

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(
        rebuilt.records,
        vec![remote(0, 9), remote_after_gap(100, 109), remote(110, 119)]
    );
    assert_eq!(rebuilt.trim_point, None);
}

#[test]
fn given_a_gap_up_to_a_front_that_starts_after_it_when_rebuilding_should_end_before_it() {
    let view = view(&[(0, 9)], 0, 100);
    let mut local = Local::new(100, 0, Some(9));
    local.front_gap_start = Some(10);

    assert_eq!(local.rebuild(&view).unwrap().records, vec![remote(0, 9)]);
}

#[test]
fn given_a_log_whose_first_object_starts_after_a_gap_when_rebuilding_should_trim_up_to_it() {
    let mut view = view(&[(100, 109), (200, 209)], 0, 300);
    mark_after_gap(&mut view, 100);
    mark_after_gap(&mut view, 200);
    let mut local = Local::new(300, 0, Some(209));
    local.front_gap_start = Some(210);

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(
        rebuilt.records,
        vec![
            ChainRecord::TrimPoint(99),
            remote_after_gap(100, 109),
            remote_after_gap(200, 209)
        ]
    );
    assert_eq!(rebuilt.trim_point, Some(99));
}

#[test]
fn given_a_store_without_objects_below_a_front_that_starts_after_a_gap_when_rebuilding_should_trim_up_to_it()
 {
    let view = view(&[], 0, 100);
    let mut local = Local::new(100, 0, None);
    local.front_gap_start = Some(0);

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(rebuilt.records, vec![ChainRecord::TrimPoint(99)]);
}

#[test]
fn given_a_gap_before_an_object_or_a_front_that_does_not_start_after_one_when_rebuilding_should_refuse()
 {
    let unmarked_object = view(&[(0, 9), (100, 109)], 0, 110);
    assert_eq!(
        Local::new(110, 0, Some(109)).rebuild(&unmarked_object),
        Err(lost(10, 99, ChainLostReason::MissingObject))
    );

    let unmarked_front = view(&[(0, 9)], 0, 100);
    assert_eq!(
        Local::new(100, 0, Some(99)).rebuild(&unmarked_front),
        Err(lost(10, 99, ChainLostReason::MissingObject))
    );

    // The mark of a later object says nothing of the one before it.
    let mut later_mark = view(&[(0, 9), (100, 109), (200, 209)], 0, 210);
    mark_after_gap(&mut later_mark, 200);
    assert_eq!(
        Local::new(210, 0, Some(209)).rebuild(&later_mark),
        Err(lost(10, 99, ChainLostReason::MissingObject))
    );
}

/// The front's first batch names where its gap starts, so an object that
/// lost its tail, or a lost object between the last one and the gap, leaves
/// the walk below that offset.
#[test]
fn given_a_front_whose_gap_does_not_start_after_the_last_object_when_rebuilding_should_refuse() {
    let after_object = view(&[(0, 9)], 0, 100);
    for gap_start in [5, 9, 12, 99] {
        let mut local = Local::new(100, 0, Some(99));
        local.front_gap_start = Some(gap_start);
        assert_eq!(
            local.rebuild(&after_object),
            Err(lost(10, 99, ChainLostReason::MissingObject)),
            "gap from {gap_start}"
        );
    }

    let mut local = Local::new(100, 0, Some(99));
    local.front_gap_start = Some(50);
    assert_eq!(
        local.rebuild(&view(&[], 0, 100)),
        Err(lost(0, 99, ChainLostReason::MissingObject)),
        "a gap that starts above the first offset kept leaves offsets below it unaccounted for"
    );
}

/// The mark cannot tell a gap from a gap and a lost object below it. The
/// `.index` an eviction left of that object can.
#[test]
fn given_an_index_left_inside_a_gap_an_object_starts_after_when_rebuilding_should_refuse() {
    let mut view = view(&[(0, 9), (100, 109)], 0, 110);
    mark_after_gap(&mut view, 100);
    let mut local = Local::new(110, 0, Some(109));
    local.stems = vec![0, 10, 100];

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 99, ChainLostReason::StrayFile { start: 10 }))
    );
}

#[test]
fn given_an_object_that_reaches_the_local_front_when_rebuilding_should_refuse() {
    let view = view(&[(0, 9), (10, 24)], 0, 20);
    let local = Local::new(20, 0, Some(24));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(
            10,
            19,
            ChainLostReason::OverlapsFront { start: 10, end: 24 }
        ))
    );
}

#[test]
fn given_unconfirmed_objects_above_the_floor_and_between_confirmed_starts_when_rebuilding_should_ignore_them()
 {
    // A deposed primary sealed at 5 and uploaded; nobody confirmed it, nor the
    // upload at 30 above the floor.
    let mut view = view(&[(0, 9), (5, 14), (10, 19), (20, 29), (30, 39)], 0, 30);
    view.manifest = manifest(&[(0, 9), (10, 19), (20, 29)], None);
    let local = Local::new(30, 0, Some(29));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(
        rebuilt.records,
        vec![remote(0, 9), remote(10, 19), remote(20, 29)]
    );
}

#[test]
fn given_local_sealed_segments_stored_as_they_end_when_rebuilding_should_record_their_advances() {
    let mut view = view(&[(0, 9), (10, 19), (20, 29), (30, 39)], 0, 20);
    // Stored with another end than the local segment.
    view.logs.insert(
        30,
        StoredLog::Found {
            size: metadata(30, 39).size,
            crc32c: Some(crc(30)),
            metadata: Ok(metadata(30, 39)),
        },
    );
    let mut local = Local::new(20, 0, Some(39));
    local.sealed = vec![(20, 29), (30, 38), (40, 49)];

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(
        rebuilt.records,
        vec![
            remote(0, 9),
            remote(10, 19),
            ChainRecord::Advanced(AdvanceTieredFloor {
                start: 20,
                up_to: 29,
                hash: metadata(20, 29).hash,
            }),
        ]
    );
    assert_eq!(rebuilt.confirmed_local, 1);
}

#[test]
fn given_a_local_sealed_segment_whose_stored_index_is_empty_or_partial_when_rebuilding_should_not_confirm_it()
 {
    for index_size in [Some(0), Some(INDEX_BYTES + 1)] {
        let mut view = view(&[(0, 9), (10, 19)], 0, 10);
        if let Some(listed) = view.listed.get_mut(&10) {
            listed.index_size = index_size;
        }
        let mut local = Local::new(10, 0, Some(19));
        local.sealed = vec![(10, 19)];

        let rebuilt = local.rebuild(&view).unwrap();

        assert_eq!(rebuilt.records, vec![remote(0, 9)], "{index_size:?}");
        assert_eq!(rebuilt.confirmed_local, 0, "{index_size:?}");
    }
}

#[test]
fn given_a_rebuilt_chain_when_reading_it_back_should_count_every_remote_segment_as_live() {
    let view = view(&[(10, 19), (20, 29)], 15, 30);
    let local = Local::new(30, 14, Some(29));
    let rebuilt = local.rebuild(&view).unwrap();
    let chain = crate::segment_chain::Chain {
        prefix: PREFIX,
        valid_len: 0,
        records: rebuilt.records,
        torn_tail: false,
    };

    let decoded = crate::segment_chain::decode_chain(&chain.encode()).unwrap();

    assert_eq!(decoded.trim_point(), Some(14));
    assert_eq!(
        decoded
            .remote_segments()
            .iter()
            .map(|segment| (segment.start_offset, segment.end_offset))
            .collect::<Vec<_>>(),
        vec![(10, 19), (20, 29)]
    );
}

#[compio::test]
async fn given_a_store_when_reading_its_view_should_list_head_and_read_the_manifest() {
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();
    for (start, end) in [(0, 9), (10, 19), (20, 29), (30, 39)] {
        put_segment(&store, &layout, start, end).await;
    }
    // The store holds zeros, whose checksums the manifest records.
    let ManifestRead::Read(mut stored) = manifest(&[(10, 19), (20, 29)], Some(9)) else {
        unreachable!()
    };
    for segment in &mut stored.segments {
        segment.crc32c = zeros_crc32c(segment.size);
    }
    store
        .put(
            &layout.manifest_key(&PREFIX),
            PutBody::from_bytes(stored.encode()),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    let request = StoreViewRequest {
        prefix: PREFIX,
        from: 12,
        front: 30,
        local_sealed: vec![30],
    };
    let reader = ExecutorStoreViewReader::new(InlineTierExecutor::new(store), layout);
    let scope = TierScope::new();

    let view = reader
        .read(request.clone(), scope.token())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(view.request, request);
    assert_eq!(
        view.listed.keys().copied().collect::<Vec<_>>(),
        vec![0, 10, 20, 30]
    );
    assert_eq!(
        view.logs.keys().copied().collect::<Vec<_>>(),
        vec![10, 20, 30],
        "a HEAD for the segment that holds 12 up to the front, and for each local sealed one"
    );
    assert_eq!(view.manifest, ManifestRead::Read(stored));
    let local = Local::new(30, 11, Some(29));
    let stored_crc32c = |record: ChainRecord| match record {
        ChainRecord::Remote(segment) => ChainRecord::Remote(SegmentRecord {
            crc32c: zeros_crc32c(segment.size),
            ..segment
        }),
        other @ (ChainRecord::Sealed(_) | ChainRecord::TrimPoint(_) | ChainRecord::Advanced(_)) => {
            other
        }
    };
    assert_eq!(
        local.rebuild(&view).unwrap().records,
        vec![
            ChainRecord::TrimPoint(11),
            stored_crc32c(remote(10, 19)),
            stored_crc32c(remote(20, 29)),
        ]
    );
}

#[compio::test]
async fn given_a_manifest_above_the_limit_when_reading_the_view_should_not_decode_it() {
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();
    let size = usize::try_from(MANIFEST_CROSS_CHECK_BYTES_MAX).unwrap() + 1;
    store
        .put(
            &layout.manifest_key(&PREFIX),
            PutBody::from_bytes(vec![0; size]),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    let request = StoreViewRequest {
        prefix: PREFIX,
        from: 0,
        front: 10,
        local_sealed: Vec::new(),
    };

    let view = read_store_view(&store, &layout, request).await.unwrap();

    assert_eq!(
        view.manifest,
        ManifestRead::TooLarge {
            size: MANIFEST_CROSS_CHECK_BYTES_MAX + 1
        }
    );
}

#[compio::test]
async fn given_a_stale_manifest_size_from_a_head_when_reading_the_view_should_read_it_whole() {
    let layout = KeyLayout::new("iggy").unwrap();
    let key = layout.manifest_key(&PREFIX);
    let (ManifestRead::Read(older), ManifestRead::Read(current)) = (
        manifest(&[(0, 9)], None),
        manifest(&[(0, 9), (10, 19)], None),
    ) else {
        unreachable!()
    };
    let store = HeadBeforeReplace {
        store: MemoryStore::new(),
        key: key.clone(),
        size: older.encode().len() as u64,
    };
    store
        .put(
            &key,
            PutBody::from_bytes(current.encode()),
            &PutOptions::default(),
        )
        .await
        .unwrap();
    let request = StoreViewRequest {
        prefix: PREFIX,
        from: 0,
        front: 20,
        local_sealed: Vec::new(),
    };

    let view = read_store_view(&store, &layout, request).await.unwrap();

    assert_eq!(view.manifest, ManifestRead::Read(current));
}

#[compio::test]
async fn given_more_logs_than_heads_in_flight_when_reading_the_view_should_head_them_several_at_a_time()
 {
    let layout = KeyLayout::new("iggy").unwrap();
    let segments: Vec<(u64, u64)> = (0..=2 * STORE_VIEW_HEADS as u64)
        .map(|segment| (segment * 10, segment * 10 + 9))
        .collect();
    let gone = log_key(&layout, 10);
    let store = SlowHeads::new([(gone, (1, not_found))]);
    for &(start, end) in &segments {
        put_segment(&store.store, &layout, start, end).await;
    }
    let front = segments.last().map_or(0, |(_, end)| end + 1);
    let request = StoreViewRequest {
        prefix: PREFIX,
        from: 0,
        front,
        local_sealed: Vec::new(),
    };

    let view = read_store_view(&store, &layout, request).await.unwrap();

    assert_eq!(store.most_in_flight.get(), STORE_VIEW_HEADS);
    let expected: BTreeMap<u64, StoredLog> = segments
        .iter()
        .map(|&(start, end)| {
            let metadata = metadata(start, end);
            let stored = if start == 10 {
                StoredLog::Gone
            } else {
                StoredLog::Found {
                    size: metadata.size,
                    crc32c: Some(zeros_crc32c(metadata.size)),
                    metadata: Ok(metadata),
                }
            };
            (start, stored)
        })
        .collect();
    assert_eq!(view.logs, expected);
}

#[compio::test]
async fn given_heads_that_fail_when_reading_the_view_should_keep_each_failure_with_its_object() {
    let layout = KeyLayout::new("iggy").unwrap();
    // The HEAD at 20 fails first. The one at 0 finds no object, which is no
    // failure.
    let store = SlowHeads::new([
        (log_key(&layout, 0), (1, not_found)),
        (log_key(&layout, 10), (3, ObjectStoreError::Unavailable)),
        (log_key(&layout, 20), (1, ObjectStoreError::Transport)),
    ]);
    for (start, end) in [(0, 9), (10, 19), (20, 29), (30, 39)] {
        put_segment(&store.store, &layout, start, end).await;
    }
    let request = StoreViewRequest {
        prefix: PREFIX,
        from: 0,
        front: 40,
        local_sealed: Vec::new(),
    };

    let view = read_store_view(&store, &layout, request).await.unwrap();

    assert_eq!(view.logs.get(&0), Some(&StoredLog::Gone));
    assert!(
        matches!(view.logs.get(&10), Some(StoredLog::Failed(error)) if error.contains(&log_key(&layout, 10))),
        "{:?}",
        view.logs.get(&10)
    );
    assert!(
        matches!(view.logs.get(&20), Some(StoredLog::Failed(_))),
        "{:?}",
        view.logs.get(&20)
    );
    assert!(matches!(view.logs.get(&30), Some(StoredLog::Found { .. })));
}

#[test]
fn given_a_failed_head_of_an_object_the_walk_skips_when_rebuilding_should_rebuild_without_it() {
    // A deposed primary sealed at 5 and uploaded. The walk never takes it, so
    // the failure of its HEAD says nothing about the chain.
    let mut view = view(&[(0, 9), (5, 14), (10, 19)], 0, 20);
    view.logs
        .insert(5, StoredLog::Failed("the store is unavailable".to_owned()));
    let local = Local::new(20, 0, Some(19));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(rebuilt.records, vec![remote(0, 9), remote(10, 19)]);
}

#[test]
fn given_a_failed_head_of_an_object_the_walk_needs_when_rebuilding_should_read_again_and_not_refuse()
 {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    view.logs
        .insert(10, StoredLog::Failed("the store is unavailable".to_owned()));
    let local = Local::new(20, 0, Some(19));

    assert_eq!(
        rebuild_front(&view, &local.input()),
        Err(RebuildFailure::Unread {
            start: 10,
            error: "the store is unavailable".to_owned(),
        })
    );
}

/// What a recorded job asked of its executor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RecordedJob {
    class: TierJobClass,
    bytes: u64,
}

/// An [`InlineTierExecutor`] that records the class and the bytes of every
/// job submitted to it.
struct RecordingExecutor {
    inner: InlineTierExecutor<MemoryStore>,
    jobs: Rc<std::cell::RefCell<Vec<RecordedJob>>>,
}

impl TierExecutor for RecordingExecutor {
    type Store = MemoryStore;

    fn submit<T, F, Fut>(
        &self,
        request: TierJobRequest,
        job: F,
    ) -> iggy_object_store::TierJobHandle<T>
    where
        T: 'static,
        F: FnOnce(Rc<MemoryStore>) -> Fut + 'static,
        Fut: Future<Output = T> + 'static,
    {
        self.jobs.borrow_mut().push(RecordedJob {
            class: request.class(),
            bytes: request.bytes(),
        });
        self.inner.submit(request, job)
    }
}

#[compio::test]
async fn given_a_rebuild_when_reading_the_view_should_hold_the_manifest_bytes_only_in_its_own_job()
{
    let store = MemoryStore::new();
    let layout = KeyLayout::new("iggy").unwrap();
    put_segment(&store, &layout, 0, 9).await;
    let jobs = Rc::new(std::cell::RefCell::new(Vec::new()));
    let reader = ExecutorStoreViewReader::new(
        RecordingExecutor {
            inner: InlineTierExecutor::new(store),
            jobs: Rc::clone(&jobs),
        },
        layout,
    );
    let request = StoreViewRequest {
        prefix: PREFIX,
        from: 0,
        front: 10,
        local_sealed: Vec::new(),
    };
    let scope = TierScope::new();

    let view = reader.read(request, scope.token()).await.unwrap().unwrap();

    assert_eq!(view.logs.keys().copied().collect::<Vec<_>>(), vec![0]);
    assert_eq!(
        *jobs.borrow(),
        vec![
            RecordedJob {
                class: TierJobClass::DemandFetch,
                bytes: 0,
            },
            RecordedJob {
                class: TierJobClass::DemandFetch,
                bytes: MANIFEST_CROSS_CHECK_BYTES_MAX,
            },
        ]
    );
}

/// Retention removed the segment before a gap that an anchor names, so no
/// object holds the first offset it kept, and the offsets up to the anchored
/// segment were never written.
#[test]
fn given_a_trim_that_removed_the_segment_before_an_anchored_gap_when_rebuilding_should_start_past_the_gap()
 {
    let view = view(&[(100, 109), (110, 119)], 10, 120);
    let mut local = Local::new(120, 9, Some(119));
    local.anchors.insert(100, anchor(100, 0, 9));
    local.stems = vec![100, 110];

    let rebuilt = local.rebuild(&view).unwrap();

    // Recovery refuses a chain that starts above the offset after its trim
    // point, so the trim point closes the gap.
    assert_eq!(
        rebuilt.records,
        vec![
            ChainRecord::TrimPoint(99),
            remote(100, 109),
            remote(110, 119)
        ]
    );
    assert_eq!(rebuilt.trim_point, Some(99));
}

#[test]
fn given_a_trim_that_removed_the_segment_before_an_anchored_gap_up_to_the_front_when_rebuilding_should_chain_no_segment()
 {
    let view = view(&[], 10, 100);
    let mut local = Local::new(100, 9, Some(99));
    local.anchors.insert(100, anchor(100, 0, 9));

    let rebuilt = local.rebuild(&view).unwrap();

    assert_eq!(rebuilt.records, vec![ChainRecord::TrimPoint(99)]);
}

#[test]
fn given_a_leading_anchor_that_does_not_prove_the_gap_when_rebuilding_should_refuse() {
    // The segment the anchor names ends above the trim, at 14.
    let view = view(&[(100, 109)], 10, 110);
    let mut local = Local::new(110, 9, Some(109));
    local.anchors.insert(100, anchor(100, 0, 14));
    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 99, ChainLostReason::MissingObject))
    );

    // The store lists a segment inside the gap the anchor names.
    let view = self::view(&[(50, 59), (100, 109)], 10, 110);
    local.anchors.insert(100, anchor(100, 0, 9));
    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 49, ChainLostReason::MissingObject))
    );
}

#[test]
fn given_a_stem_inside_an_anchored_leading_gap_when_rebuilding_should_refuse() {
    let view = view(&[(100, 109)], 10, 110);
    let mut local = Local::new(110, 9, Some(109));
    local.anchors.insert(100, anchor(100, 0, 9));
    local.stems = vec![50, 100];

    assert_eq!(
        local.rebuild(&view),
        Err(lost(50, 99, ChainLostReason::StrayFile { start: 50 }))
    );
}

#[test]
fn given_an_empty_object_when_rebuilding_should_refuse_it() {
    let mut view = view(&[(0, 9), (10, 19)], 0, 20);
    let empty = SegmentMetadata {
        size: 0,
        ..metadata(10, 19)
    };
    view.listed.insert(
        10,
        ListedSegment {
            log_size: Some(0),
            index_size: Some(INDEX_BYTES),
        },
    );
    view.logs.insert(
        10,
        StoredLog::Found {
            size: 0,
            crc32c: Some(crc(10)),
            metadata: Ok(empty),
        },
    );
    let local = Local::new(20, 0, Some(19));

    assert_eq!(
        local.rebuild(&view),
        Err(lost(10, 19, ChainLostReason::EmptyObject { start: 10 }))
    );
}

#[test]
fn given_an_object_that_reaches_the_checkpoint_segment_when_rebuilding_should_refuse_it() {
    let view = view(&[(0, 9), (10, 19)], 0, 20);
    let mut local = Local::new(20, 0, Some(19));
    local.checkpoint_start = Some(15);

    assert_eq!(
        local.rebuild(&view),
        Err(lost(
            10,
            19,
            ChainLostReason::AtCheckpoint {
                start: 10,
                checkpoint_start: 15,
            }
        ))
    );
}

#[test]
fn given_a_request_when_the_incarnation_or_the_trim_changes_should_no_longer_be_asked() {
    let request = StoreViewRequest {
        prefix: PREFIX,
        from: 20,
        front: 40,
        local_sealed: Vec::new(),
    };

    assert!(request.is_for(PREFIX.created_revision, Some(19)));
    assert!(!request.is_for(PREFIX.created_revision + 1, Some(19)));
    assert!(!request.is_for(PREFIX.created_revision, Some(29)));
}

/// The turns that a failing HEAD waits, and the error it fails with, made
/// from its key.
type HeadFault = (usize, fn(String) -> ObjectStoreError);

/// A store whose HEADs each wait a turn before they answer, so HEADs that run
/// at the same time are seen to. A HEAD of a key in `failing` waits the turns
/// given there, then fails with the error made from its key.
struct SlowHeads {
    store: MemoryStore,
    failing: HashMap<String, HeadFault>,
    in_flight: Cell<usize>,
    most_in_flight: Cell<usize>,
}

impl SlowHeads {
    fn new<const N: usize>(failing: [(String, HeadFault); N]) -> Self {
        Self {
            store: MemoryStore::new(),
            failing: HashMap::from(failing),
            in_flight: Cell::new(0),
            most_in_flight: Cell::new(0),
        }
    }
}

impl ObjectStore for SlowHeads {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        ObjectStore::put(&self.store, key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        ObjectStore::get_range(&self.store, key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        self.in_flight.set(self.in_flight.get() + 1);
        self.most_in_flight
            .set(self.most_in_flight.get().max(self.in_flight.get()));
        let failing = self.failing.get(key).copied();
        for _ in 0..failing.map_or(1, |(turns, _)| turns) {
            yield_to_reactor().await;
        }
        self.in_flight.set(self.in_flight.get() - 1);
        match failing {
            Some((_, error)) => Err(error(key.to_owned())),
            None => ObjectStore::head(&self.store, key).await,
        }
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        ObjectStore::delete(&self.store, keys).await
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        ObjectStore::list(&self.store, request).await
    }
}

fn not_found(key: String) -> ObjectStoreError {
    ObjectStoreError::NotFound { key }
}

fn log_key(layout: &KeyLayout, start: u64) -> String {
    layout.segment_key(&SegmentKey {
        prefix: PREFIX,
        start_offset: start,
        object: SegmentObject::Log,
    })
}

/// A store whose head of `key` reports `size`, as a head that ran before the
/// object was replaced by a longer one.
struct HeadBeforeReplace {
    store: MemoryStore,
    key: String,
    size: u64,
}

impl ObjectStore for HeadBeforeReplace {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        ObjectStore::put(&self.store, key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        ObjectStore::get_range(&self.store, key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        let mut meta = ObjectStore::head(&self.store, key).await?;
        if key == self.key {
            meta.size = self.size;
        }
        Ok(meta)
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        ObjectStore::delete(&self.store, keys).await
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        ObjectStore::list(&self.store, request).await
    }
}

fn zeros_crc32c(size: u64) -> u32 {
    crc32c::crc32c(&vec![0; usize::try_from(size).unwrap()])
}

async fn put_segment(store: &MemoryStore, layout: &KeyLayout, start: u64, end: u64) {
    let metadata = metadata(start, end);
    let key = |object| {
        layout.segment_key(&SegmentKey {
            prefix: PREFIX,
            start_offset: start,
            object,
        })
    };
    store
        .put(
            &key(SegmentObject::Log),
            PutBody::from_bytes(vec![0; usize::try_from(metadata.size).unwrap()]),
            &PutOptions {
                metadata: UserMetadata::from(&metadata),
                ..PutOptions::default()
            },
        )
        .await
        .unwrap();
    store
        .put(
            &key(SegmentObject::Index),
            PutBody::from_bytes(vec![0; usize::try_from(INDEX_BYTES).unwrap()]),
            &PutOptions::default(),
        )
        .await
        .unwrap();
}

/// A consumer whose offset loaded skips what lies below the offset that the
/// copy serves from, whether or not another offset file loaded.
#[test]
fn given_an_offset_file_that_did_not_load_when_a_copy_serves_from_above_the_lowest_loaded_offset_should_report_its_skip()
 {
    let skipped = Some(SkippedOffsets {
        barrier: 1,
        resume: 6,
        possible: false,
    });
    assert_eq!(ConsumerBarrier::At(1).skipped_before(6), skipped);
    assert_eq!(
        ConsumerBarrier::Unknown {
            lowest_loaded: Some(1)
        }
        .skipped_before(6),
        skipped
    );
    assert_eq!(
        ConsumerBarrier::Unknown {
            lowest_loaded: Some(5)
        }
        .skipped_before(6),
        None
    );
    assert_eq!(
        ConsumerBarrier::Unknown {
            lowest_loaded: None
        }
        .skipped_before(6),
        None
    );
}
