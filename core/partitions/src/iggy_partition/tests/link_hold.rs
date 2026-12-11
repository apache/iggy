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

use crate::Segment;
use crate::iggy_partition::link_hold::{HeldRetention, HoldEffect, LinkHoldCap, held_retention};
use iggy_common::{IggyByteSize, IggyDuration, IggyExpiry, IggyTimestamp};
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
            },
            HoldEffect {
                kept_bytes: SEGMENT_BYTES,
                released: false,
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
        }]
    );

    let caught_up = decide_at(19);
    assert!(!caught_up.released(), "the peer skipped the gap");
}
