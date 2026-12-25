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

//! The retention of a partition that the positions of `geo_link` peers
//! hold, up to the cap past the topic's own limits.

use super::manifest_publish::SEALED;
use super::segment_chain::tiered_partition;
use super::{
    IggyMessageBus, IggyPartition, RECEIVER_OPS, repair_config, segment_records,
    settle_partition_io,
};
use crate::Segment;
use crate::iggy_partition::LazyMaintenance;
use crate::iggy_partition::link_hold::{
    HeldRetention, HoldEffect, LINK_NOTHING_PULLED, LinkHold, LinkHoldCap, held_retention,
    link_kept_from,
};
use iggy_common::{ConsumerKind, IggyByteSize, IggyDuration, IggyExpiry, IggyTimestamp};
use std::time::Duration;

const SECOND_MICROS: u64 = 1_000_000;
const SEGMENT_BYTES: u64 = 100;
/// When retention is judged.
const NOW_SECS: u64 = 1_000;

/// Four sealed segments of ten offsets each, whose newest messages are
/// 100, 80, 60 and 40 seconds old, then the active segment.
fn segments() -> Vec<Segment> {
    let sealed = [(9, 100), (19, 80), (29, 60), (39, 40)];
    let mut segments: Vec<Segment> = sealed
        .iter()
        .map(|&(end_offset, age_secs)| {
            let mut segment = Segment::new(end_offset - 9, IggyByteSize::from(0u64));
            segment.end_offset = end_offset;
            segment.max_timestamp = (NOW_SECS - age_secs) * SECOND_MICROS;
            segment.size = IggyByteSize::from(SEGMENT_BYTES);
            segment.sealed = true;
            segment
        })
        .collect();
    let mut active = Segment::new(40, IggyByteSize::from(0u64));
    active.end_offset = 44;
    active.max_timestamp = NOW_SECS * SECOND_MICROS;
    active.size = IggyByteSize::from(SEGMENT_BYTES);
    segments.push(active);
    segments
}

fn now() -> IggyTimestamp {
    IggyTimestamp::from(NOW_SECS * SECOND_MICROS)
}

fn seconds(secs: u64) -> IggyExpiry {
    IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(secs)))
}

fn age_cap(secs: u64) -> LinkHoldCap {
    LinkHoldCap {
        max_age: Some(IggyDuration::from(Duration::from_secs(secs))),
        max_bytes: None,
    }
}

fn size_cap(bytes: Option<u64>) -> LinkHoldCap {
    LinkHoldCap {
        max_age: None,
        max_bytes: bytes,
    }
}

fn decide(
    expiry: IggyExpiry,
    max_bytes: Option<u64>,
    barrier: Option<u64>,
    holds: &[Option<u64>],
    cap: LinkHoldCap,
) -> HeldRetention {
    held_retention(&segments(), now(), expiry, max_bytes, barrier, holds, cap)
}

#[test]
fn given_a_hold_within_the_age_cap_should_keep_everything_it_holds() {
    // An expiry of 50 s removes the three oldest segments, through 29.
    let retention = decide(seconds(50), None, None, &[Some(5)], age_cap(100));

    assert_eq!(retention.end, None);
    assert_eq!(
        retention.holds,
        [HoldEffect {
            kept_bytes: 3 * SEGMENT_BYTES,
            released: false,
            pulled_nothing: false,
        }]
    );
}

#[test]
fn given_a_hold_past_the_age_cap_should_release_to_the_end_of_the_widened_expiry() {
    // 50 s of expiry and 40 s of cap remove the segment 100 s old only.
    let retention = decide(seconds(50), None, None, &[Some(5)], age_cap(40));

    assert_eq!(retention.end, Some(9));
    assert_eq!(
        retention.holds,
        [HoldEffect {
            kept_bytes: 2 * SEGMENT_BYTES,
            released: true,
            pulled_nothing: false,
        }]
    );
    assert!(retention.released());

    let past_everything = decide(seconds(50), None, None, &[Some(5)], age_cap(0));
    assert_eq!(
        past_everything.end,
        Some(29),
        "never past the end without holds"
    );
    assert_eq!(past_everything.holds[0].kept_bytes, 0);
}

#[test]
fn given_a_hold_past_the_size_cap_should_release_to_the_end_of_the_widened_budget() {
    // A budget of one sealed segment removes the three oldest.
    let budget = Some(SEGMENT_BYTES);

    let within = decide(
        IggyExpiry::NeverExpire,
        budget,
        None,
        &[Some(5)],
        size_cap(Some(300)),
    );
    assert_eq!(within.end, None);
    assert!(!within.released());

    let past = decide(
        IggyExpiry::NeverExpire,
        budget,
        None,
        &[Some(5)],
        size_cap(Some(100)),
    );
    assert_eq!(past.end, Some(19));
    assert_eq!(
        past.holds,
        [HoldEffect {
            kept_bytes: SEGMENT_BYTES,
            released: true,
            pulled_nothing: false,
        }]
    );
}

#[test]
fn given_an_unlimited_size_cap_should_hold_a_size_bound_topic_without_limit() {
    let retention = decide(
        IggyExpiry::NeverExpire,
        Some(SEGMENT_BYTES),
        None,
        &[Some(5)],
        LinkHoldCap {
            max_age: Some(IggyDuration::from(Duration::ZERO)),
            max_bytes: None,
        },
    );

    assert_eq!(retention.end, None);
    assert_eq!(retention.holds[0].kept_bytes, 3 * SEGMENT_BYTES);
    assert!(!retention.released());
}

#[test]
fn given_a_topic_without_expiry_or_size_should_neither_remove_nor_hold_anything() {
    let retention = decide(
        IggyExpiry::NeverExpire,
        None,
        None,
        &[Some(5)],
        LinkHoldCap {
            max_age: Some(IggyDuration::from(Duration::ZERO)),
            max_bytes: Some(0),
        },
    );

    assert_eq!(retention.end, None);
    assert_eq!(retention.holds, [HoldEffect::default()]);
}

#[test]
fn given_a_consumer_below_the_widened_end_should_hold_at_the_consumer() {
    let retention = decide(seconds(50), None, Some(12), &[Some(5)], age_cap(0));

    assert_eq!(retention.end, Some(9), "the consumer at 12 keeps 10 to 19");
    assert!(retention.released());
    assert_eq!(retention.holds[0].kept_bytes, 0);
}

#[test]
fn given_several_holds_should_keep_each_one_what_it_alone_holds() {
    let retention = decide(
        seconds(50),
        None,
        None,
        &[Some(5), Some(25), None],
        age_cap(40),
    );

    assert_eq!(retention.end, Some(9));
    assert_eq!(
        retention.holds,
        [
            HoldEffect {
                kept_bytes: 2 * SEGMENT_BYTES,
                released: true,
                pulled_nothing: false,
            },
            HoldEffect {
                kept_bytes: SEGMENT_BYTES,
                released: false,
                pulled_nothing: false,
            },
            HoldEffect::default(),
        ]
    );
}

#[test]
fn given_no_holds_should_remove_what_the_topic_alone_removes() {
    for cap in [LinkHoldCap::default(), age_cap(0), age_cap(1_000)] {
        let retention = decide(seconds(50), None, None, &[], cap);
        assert_eq!(retention.end, Some(29));
        assert!(!retention.released());
    }
}

#[test]
fn given_a_hold_below_the_first_offset_held_should_stay_released_until_it_passes_the_gap() {
    // The partition already lost 0 to 19 past the cap of a hold at 5.
    let trimmed = &segments()[2..];
    let decide_at = |position| {
        held_retention(
            trimmed,
            now(),
            seconds(50),
            None,
            None,
            &[Some(position)],
            age_cap(1_000),
        )
    };

    let behind = decide_at(5);
    assert_eq!(behind.end, None);
    assert_eq!(
        behind.holds,
        [HoldEffect {
            kept_bytes: SEGMENT_BYTES,
            released: true,
            pulled_nothing: false,
        }]
    );

    let caught_up = decide_at(19);
    assert!(!caught_up.released(), "the peer skipped the gap");
}

#[test]
fn given_a_peer_that_pulled_nothing_yet_within_the_cap_should_keep_the_whole_partition() {
    let retention = decide(
        seconds(50),
        None,
        None,
        &[Some(LINK_NOTHING_PULLED)],
        age_cap(100),
    );

    assert_eq!(retention.end, None);
    assert_eq!(
        retention.holds,
        [HoldEffect {
            kept_bytes: 3 * SEGMENT_BYTES,
            released: false,
            pulled_nothing: true,
        }]
    );
}

#[test]
fn given_a_peer_that_pulled_nothing_yet_past_the_cap_should_release_what_the_cap_lets_go() {
    let retention = decide(
        seconds(50),
        None,
        None,
        &[Some(LINK_NOTHING_PULLED), Some(25)],
        age_cap(40),
    );

    assert_eq!(retention.end, Some(9));
    assert_eq!(
        retention.holds,
        [
            HoldEffect {
                kept_bytes: 2 * SEGMENT_BYTES,
                released: true,
                pulled_nothing: true,
            },
            HoldEffect {
                kept_bytes: SEGMENT_BYTES,
                released: false,
                pulled_nothing: false,
            },
        ]
    );
}

#[test]
fn given_a_peer_that_pulled_nothing_yet_of_a_partition_trimmed_before_should_hold_it_unreleased() {
    let trimmed = &segments()[2..];

    let retention = held_retention(
        trimmed,
        now(),
        seconds(50),
        None,
        None,
        &[Some(LINK_NOTHING_PULLED)],
        age_cap(1_000),
    );

    assert_eq!(retention.end, None);
    assert_eq!(
        retention.holds,
        [HoldEffect {
            kept_bytes: SEGMENT_BYTES,
            released: false,
            pulled_nothing: true,
        }],
        "the peer starts where the origin holds its first message"
    );
}

#[test]
fn given_a_hold_within_the_cap_when_limiting_a_truncation_should_stop_at_the_hold() {
    let kept_from = link_kept_from(
        &segments(),
        now(),
        seconds(50),
        None,
        [Some(25), Some(5), None],
        age_cap(100),
    );

    assert_eq!(kept_from, Some(6));
}

#[test]
fn given_a_hold_past_the_cap_when_limiting_a_truncation_should_reach_the_end_of_the_widened_expiry()
{
    let kept_from = link_kept_from(
        &segments(),
        now(),
        seconds(50),
        None,
        [Some(5)],
        age_cap(40),
    );

    assert_eq!(
        kept_from,
        Some(10),
        "the segment 100 s old is past 50 s and 40 s"
    );
}

#[test]
fn given_a_peer_that_pulled_nothing_yet_when_limiting_a_truncation_should_keep_what_the_cap_keeps()
{
    let kept_from = |cap| {
        link_kept_from(
            &segments(),
            now(),
            seconds(50),
            None,
            [Some(25), Some(LINK_NOTHING_PULLED)],
            cap,
        )
    };

    assert_eq!(kept_from(age_cap(100)), Some(0), "within the cap");
    assert_eq!(kept_from(age_cap(40)), Some(10), "past the cap");
}

#[test]
fn given_no_stored_hold_when_limiting_a_truncation_should_not_limit_it() {
    for holds in [&[][..], &[None]] {
        assert_eq!(
            link_kept_from(
                &segments(),
                now(),
                seconds(50),
                None,
                holds.iter().copied(),
                age_cap(0)
            ),
            None
        );
    }
}

/// The link group whose external offset holds the partition.
const LINK_GROUP: u32 = 7;
/// A cap that no hold in these tests passes.
const DAY_CAP: LinkHoldCap = LinkHoldCap {
    max_age: Some(IggyDuration::new_from_secs(24 * 3_600)),
    max_bytes: None,
};

/// An hour past the newest message of `partition`: every message is past
/// an expiry of one second, and none past a day more.
fn an_hour_later(partition: &IggyPartition<IggyMessageBus>) -> IggyTimestamp {
    let newest = partition
        .log
        .segments()
        .iter()
        .map(|segment| segment.max_timestamp)
        .max()
        .unwrap_or_default();
    IggyTimestamp::from(newest + IggyDuration::from(Duration::from_hours(1)).as_micros())
}

/// Store `offset` as the external offset of [`LINK_GROUP`], as a commit
/// leaves it.
fn hold_at(partition: &IggyPartition<IggyMessageBus>, offset: u64) {
    partition.durable_consumer_offsets.record_explicit(
        ConsumerKind::ExternalGroup,
        LINK_GROUP,
        offset,
        offset,
    );
}

/// The hold of [`LINK_GROUP`] up to `cap`, an hour past the newest message
/// of `partition`, on a topic whose messages expire after a second.
fn link_hold(partition: &IggyPartition<IggyMessageBus>, cap: LinkHoldCap) -> LinkHold {
    LinkHold {
        now: an_hour_later(partition),
        message_expiry: IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(1))),
        max_bytes: None,
        holders: vec![LINK_GROUP],
        group_ids_end: u64::from(NEW_GROUP),
        cap,
    }
}

/// Enforce a committed truncation through `watermark` as a replica does,
/// stopped at what the hold of [`LINK_GROUP`] keeps up to `cap`.
async fn truncate(partition: &mut IggyPartition<IggyMessageBus>, watermark: u64, cap: LinkHoldCap) {
    let hold = link_hold(partition, cap);
    Box::pin(partition.remove_held_segments_up_to(watermark, hold)).await;
    Box::pin(settle_partition_io(partition, &repair_config())).await;
}

fn starts(partition: &IggyPartition<IggyMessageBus>) -> Vec<u64> {
    partition
        .log
        .segments()
        .iter()
        .map(|segment| segment.start_offset)
        .collect()
}

#[compio::test]
async fn given_external_hold_below_watermark_within_cap_when_truncating_should_keep_held_segment() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let held = SEALED[1];
    hold_at(&partition, held.0);

    Box::pin(truncate(
        &mut partition,
        held.1,
        LinkHoldCap {
            max_age: Some(IggyDuration::from(Duration::from_hours(24))),
            max_bytes: None,
        },
    ))
    .await;

    assert_eq!(
        starts(&partition),
        [held.0, held.1 + 1],
        "the segment below the hold goes and the held one stays"
    );
}

#[compio::test]
async fn given_a_hold_of_a_peer_that_pulled_nothing_yet_when_truncating_within_the_cap_should_keep_every_segment()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    hold_at(&partition, LINK_NOTHING_PULLED);

    Box::pin(truncate(&mut partition, SEALED[1].1, DAY_CAP)).await;

    assert_eq!(
        starts(&partition),
        [SEALED[0].0, SEALED[1].0, SEALED[1].1 + 1]
    );
}

#[compio::test]
async fn given_external_hold_past_cap_when_truncating_should_remove_segment() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let held = SEALED[1];
    hold_at(&partition, held.0);

    Box::pin(truncate(
        &mut partition,
        held.1,
        LinkHoldCap {
            max_age: Some(IggyDuration::from(Duration::from_secs(1))),
            max_bytes: None,
        },
    ))
    .await;

    assert_eq!(starts(&partition), [held.1 + 1]);
}

#[compio::test]
async fn given_queued_truncation_when_hold_appears_and_capped_truncation_restages_should_keep_held_segments()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let watermark = SEALED[1].1;
    Box::pin(partition.remove_sealed_segments_up_to(watermark)).await;
    hold_at(&partition, SEALED[0].0);

    Box::pin(truncate(&mut partition, watermark, DAY_CAP)).await;

    assert_eq!(
        starts(&partition),
        [SEALED[0].0, SEALED[1].0, watermark + 1],
        "the hold at the first offset keeps both sealed segments"
    );
}

#[compio::test]
async fn given_queued_held_truncation_when_hold_appears_before_io_lane_runs_should_keep_held_segments()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let watermark = SEALED[1].1;
    let hold = link_hold(&partition, DAY_CAP);
    Box::pin(partition.remove_held_segments_up_to(watermark, hold)).await;
    hold_at(&partition, SEALED[0].0);

    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;

    assert_eq!(
        starts(&partition),
        [SEALED[0].0, SEALED[1].0, watermark + 1],
        "the I/O lane judges the hold stored after the removal was queued"
    );
}

#[compio::test]
async fn given_queued_truncation_past_the_trim_point_when_a_held_truncation_restages_should_stop_at_the_trim_point()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let watermark = SEALED[1].1;
    Box::pin(partition.remove_sealed_segments_up_to(watermark)).await;
    let trim_point = SEALED[0].1;

    let hold = link_hold(&partition, DAY_CAP);
    Box::pin(partition.remove_held_segments_up_to(trim_point, hold)).await;
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;

    assert_eq!(
        starts(&partition),
        [SEALED[1].0, watermark + 1],
        "a held removal goes no further than the trim point, whatever was queued before"
    );
}

#[compio::test]
async fn given_queued_truncation_without_a_hold_when_a_hold_appears_before_any_trim_should_keep_held_segments()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let watermark = SEALED[1].1;
    Box::pin(partition.remove_sealed_segments_up_to(watermark)).await;
    hold_at(&partition, SEALED[0].0);

    // What a replica does on the pass that finds the hold and no trim.
    partition.cancel_queued_retention();
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;

    assert_eq!(
        starts(&partition),
        [SEALED[0].0, SEALED[1].0, watermark + 1],
        "nothing leaves a held partition before its log commits a trim"
    );
}

/// The external group of a peer whose link group the metadata created after
/// the hold of [`link_hold`] was judged.
const NEW_GROUP: u32 = LINK_GROUP + 1;

#[compio::test]
async fn given_queued_held_truncation_when_a_group_it_does_not_name_stores_before_io_lane_runs_should_keep_held_segments()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let watermark = SEALED[1].1;
    let hold = link_hold(&partition, DAY_CAP);
    Box::pin(partition.remove_held_segments_up_to(watermark, hold)).await;
    partition.durable_consumer_offsets.record_explicit(
        ConsumerKind::ExternalGroup,
        NEW_GROUP,
        SEALED[0].0,
        SEALED[0].0,
    );

    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;

    assert_eq!(
        starts(&partition),
        [SEALED[0].0, SEALED[1].0, watermark + 1],
        "a group newer than the hold can be the link group of a peer"
    );
}

#[test]
fn given_a_staged_store_of_an_external_group_should_count_it_as_stored() {
    let mut partition = super::test_partition();
    let first_unknown = u64::from(NEW_GROUP);
    partition.stage_consumer_offset_upsert(1, ConsumerKind::ConsumerGroup, NEW_GROUP, 0, false);
    assert!(!partition.stores_external_group_from(first_unknown));

    partition.stage_consumer_offset_upsert(2, ConsumerKind::ExternalGroup, NEW_GROUP, 0, false);

    assert!(
        partition.stores_external_group_from(first_unknown),
        "a store that commits later still names the group"
    );
    assert!(!partition.stores_external_group_from(first_unknown + 1));
}

#[test]
fn given_idle_maintenance_when_clearing_retention_should_not_box_it() {
    let mut maintenance = LazyMaintenance::default();

    maintenance.clear_retention();

    assert!(maintenance.0.is_none());
}
