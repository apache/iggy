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
use iggy_object_store::{SEGMENT_HASH_LEN, SegmentMetadata, SegmentMetadataError};

const REVISION: u64 = 7;

fn listed(starts: &[u64]) -> BTreeMap<u64, ListedSegment> {
    starts
        .iter()
        .map(|&start| {
            (
                start,
                ListedSegment {
                    log_size: Some(100),
                    index_size: Some(16),
                },
            )
        })
        .collect()
}

fn found(start: u64, end: u64, starts_after_gap: bool) -> StoredLog {
    StoredLog::Found {
        size: 100,
        crc32c: Some(9),
        metadata: Ok(SegmentMetadata {
            start_offset: start,
            end_offset: end,
            start_timestamp: start,
            end_timestamp: end,
            max_timestamp: end,
            size: 100,
            hash: [3; SEGMENT_HASH_LEN],
            starts_after_gap,
        }),
    }
}

fn walked(walk: &StoreWalk) -> Vec<(u64, u64, bool)> {
    walk.segments
        .iter()
        .map(|segment| {
            assert_eq!(segment.incarnation, REVISION);
            assert_eq!(segment.source, HashSource::Disk);
            (
                segment.start_offset,
                segment.end_offset,
                segment.starts_after_gap,
            )
        })
        .collect()
}

#[test]
fn given_segments_that_follow_or_start_after_a_marked_gap_when_walking_should_take_every_one() {
    let logs = BTreeMap::from([
        (10, found(10, 19, false)),
        (20, found(20, 29, false)),
        (50, found(50, 59, true)),
    ]);

    let walk = walk_store(&listed(&[10, 20, 50]), &logs, REVISION);

    assert_eq!(
        walked(&walk),
        [(10, 19, false), (20, 29, false), (50, 59, true)]
    );
    assert_eq!(walk.end(), 60);
    assert_eq!(walk.stopped_at, None);
    assert_eq!(walk.left_out, 0);
}

#[test]
fn given_a_segment_the_walk_cannot_take_when_walking_should_stop_before_it_and_leave_out_the_rest()
{
    let cases: [(&str, StoredLog, Option<u64>, StopReason); 5] = [
        (
            "a hole without a gap mark",
            found(40, 49, false),
            Some(16),
            StopReason::Hole { previous_end: 29 },
        ),
        (
            "an overlap",
            found(25, 49, false),
            Some(16),
            StopReason::Overlap { previous_end: 29 },
        ),
        (
            "no index object",
            found(30, 39, false),
            None,
            StopReason::Incomplete,
        ),
        (
            "deleted after the listing",
            StoredLog::Gone,
            Some(16),
            StopReason::Gone,
        ),
        (
            "no checksum",
            StoredLog::Found {
                size: 100,
                crc32c: None,
                metadata: match found(30, 39, false) {
                    StoredLog::Found { metadata, .. } => metadata,
                    StoredLog::Gone | StoredLog::Failed(_) => unreachable!(),
                },
            },
            Some(16),
            StopReason::NoChecksum,
        ),
    ];
    for (case, stopping, index_size, reason) in cases {
        let start = match &stopping {
            StoredLog::Found {
                metadata: Ok(metadata),
                ..
            } => metadata.start_offset,
            StoredLog::Found { .. } | StoredLog::Gone | StoredLog::Failed(_) => 30,
        };
        let mut listed = listed(&[10, 20, start, 90]);
        listed.get_mut(&start).unwrap().index_size = index_size;
        let logs = BTreeMap::from([
            (10, found(10, 19, false)),
            (20, found(20, 29, false)),
            (start, stopping),
            (90, found(90, 99, true)),
        ]);

        let walk = walk_store(&listed, &logs, REVISION);

        assert_eq!(walked(&walk), [(10, 19, false), (20, 29, false)], "{case}");
        assert_eq!(walk.stopped_at, Some((start, reason)), "{case}");
        assert_eq!(walk.left_out, 2, "{case}");
    }
}

#[test]
fn given_metadata_that_does_not_decode_or_names_another_segment_when_walking_should_stop_there() {
    let unreadable = StoredLog::Found {
        size: 100,
        crc32c: Some(9),
        metadata: Err(SegmentMetadataError::Missing("start-offset")),
    };
    for stopping in [unreadable, found(11, 19, false)] {
        let logs = BTreeMap::from([(10, stopping)]);

        let walk = walk_store(&listed(&[10]), &logs, REVISION);

        assert_eq!(walk.segments, []);
        assert!(matches!(
            walk.stopped_at,
            Some((10, StopReason::Metadata(_)))
        ));
        assert_eq!(walk.end(), 0);
    }
}

fn plan(segments: Vec<SegmentRecord>) -> LinkRecoveryPlan {
    LinkRecoveryPlan {
        retired_cluster_uid: 0x0a0a,
        attempt: 0x0c0c,
        prefix: ObjectPrefix {
            stream_id: 1,
            topic_id: 2,
            partition_id: 3,
            created_revision: REVISION,
        },
        trim_point: None,
        segments,
        tail: Vec::new(),
    }
}

#[test]
fn given_a_plan_when_round_tripping_should_keep_it_and_refuse_a_changed_byte() {
    let logs = BTreeMap::from([(10, found(10, 19, false)), (50, found(50, 59, true))]);
    let plan = plan(walk_store(&listed(&[10, 50]), &logs, REVISION).segments);

    let bytes = plan.encode().unwrap();

    assert_eq!(LinkRecoveryPlan::decode(&bytes), Ok(plan.clone()));
    assert_eq!(plan.store_end(), 60);
    assert_eq!(plan.cutover(), 60);
    let mut changed = bytes.clone();
    changed[40] ^= 1;
    assert!(matches!(
        LinkRecoveryPlan::decode(&changed),
        Err(LinkRecoveryPlanError::ChecksumMismatch { .. })
    ));
    assert!(matches!(
        LinkRecoveryPlan::decode(&bytes[..bytes.len() - 1]),
        Err(LinkRecoveryPlanError::ChecksumMismatch { .. } | LinkRecoveryPlanError::Truncated(_))
    ));
}

#[test]
fn given_segments_of_another_incarnation_or_with_a_hole_when_encoding_should_refuse_the_plan() {
    let logs = BTreeMap::from([(10, found(10, 19, false)), (20, found(20, 29, false))]);
    let segments = walk_store(&listed(&[10, 20]), &logs, REVISION).segments;
    let mut foreign = segments.clone();
    foreign[1].incarnation = REVISION + 1;
    let mut holed = segments;
    holed[1].start_offset = 21;

    assert_eq!(
        plan(foreign).encode(),
        Err(LinkRecoveryPlanError::Segment(20))
    );
    assert_eq!(
        plan(holed).encode(),
        Err(LinkRecoveryPlanError::Segment(21))
    );
}

#[test]
fn given_tail_pages_that_do_not_continue_the_store_when_encoding_should_refuse_the_plan() {
    let logs = BTreeMap::from([(10, found(10, 19, false))]);
    let page = |first_offset, end_offset| TailPage {
        first_offset,
        end_offset,
        len: 1000,
        crc32c: 7,
    };
    let mut paged = plan(walk_store(&listed(&[10]), &logs, REVISION).segments);
    paged.tail = vec![page(20, 25), page(25, 30)];
    assert_eq!(
        LinkRecoveryPlan::decode(&paged.encode().unwrap()),
        Ok(paged.clone())
    );
    assert_eq!(paged.cutover(), 30);

    for (case, tail) in [
        ("above the store's end", vec![page(21, 25)]),
        ("a gap between pages", vec![page(20, 25), page(26, 30)]),
        ("an empty page", vec![page(20, 20)]),
    ] {
        let mut refused = paged.clone();
        refused.tail = tail;
        assert!(
            matches!(refused.encode(), Err(LinkRecoveryPlanError::Tail { .. })),
            "{case}"
        );
    }
}

#[test]
fn given_a_trim_point_above_every_segment_when_planning_should_start_the_log_above_it() {
    let trimmed = LinkRecoveryPlan {
        trim_point: Some(59),
        ..plan(Vec::new())
    };

    assert_eq!(
        LinkRecoveryPlan::decode(&trimmed.encode().unwrap()),
        Ok(trimmed.clone())
    );
    assert!(trimmed.holds_anything());
    assert_eq!(trimmed.store_end(), 60);
    assert_eq!(trimmed.cutover(), 60);
    let logs = BTreeMap::from([(50, found(50, 59, false))]);
    let below = LinkRecoveryPlan {
        trim_point: Some(59),
        ..plan(walk_store(&listed(&[50]), &logs, REVISION).segments)
    };
    assert_eq!(below.encode(), Err(LinkRecoveryPlanError::Segment(50)));
}
