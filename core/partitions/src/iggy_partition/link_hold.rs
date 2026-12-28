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

//! How far the positions of the peers that pull a `geo_link` topic hold its
//! retention: down to the lowest of them, but never longer than a cap past
//! the topic's own limits.

use super::retention_end;
use crate::segment::{RetainedSegment, Segment};
use iggy_common::{IggyDuration, IggyExpiry, IggyTimestamp};

/// How much longer, and how much more, the holds of the peers may keep a
/// partition than the retention of its topic does. A limit that is `None`
/// does not bound the holds.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LinkHoldCap {
    /// Kept past the topic's `message_expiry`. Bounds nothing on a topic
    /// that never expires.
    pub max_age: Option<IggyDuration>,
    /// Bytes kept past the partition's share of `max_topic_size`. Bounds
    /// nothing on a topic without one.
    pub max_bytes: Option<u64>,
}

impl LinkHoldCap {
    const fn widened_expiry(self, expiry: IggyExpiry) -> IggyExpiry {
        match (expiry, self.max_age) {
            (IggyExpiry::ExpireDuration(expiry), Some(max_age)) => IggyExpiry::ExpireDuration(
                IggyDuration::new(expiry.get_duration().saturating_add(max_age.get_duration())),
            ),
            _ => IggyExpiry::NeverExpire,
        }
    }

    fn widened_max_bytes(self, max_bytes: Option<u64>) -> Option<u64> {
        max_bytes
            .zip(self.max_bytes)
            .map(|(max_bytes, extra)| max_bytes.saturating_add(extra))
    }

    /// The end that retention removes through once the holds pass the cap:
    /// the end that the topic's limits, widened by the cap, give.
    pub(super) fn capped_end(
        self,
        segments: &[Segment],
        now: IggyTimestamp,
        expiry: IggyExpiry,
        max_bytes: Option<u64>,
        barrier: Option<u64>,
    ) -> Option<u64> {
        retention_end(
            segments,
            now,
            self.widened_expiry(expiry),
            self.widened_max_bytes(max_bytes),
            barrier,
        )
    }
}

/// What a removal from a partition whose topic the peers hold stops at.
///
/// The offsets that the external groups `holders` stored hold it, judged
/// again before each segment leaves, up to what the topic's limits widened
/// by `cap` keep.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkHold {
    /// When the removal was asked for. A segment that the cap released
    /// then is released when it leaves, which is never earlier.
    pub now: IggyTimestamp,
    /// The topic's `message_expiry`.
    pub message_expiry: IggyExpiry,
    /// The partition's share of `max_topic_size`, `None` for no limit.
    pub max_bytes: Option<u64>,
    /// The link groups of the peers, as external group ids.
    pub holders: Vec<u32>,
    /// One past the highest consumer group id that the metadata had given
    /// out when the hold was judged. An external group at or above it that
    /// stores an offset can be the link group of a peer `holders` lacks.
    pub group_ids_end: u64,
    /// How far past the topic's limits the holds keep.
    pub cap: LinkHoldCap,
}

/// What retention removes from a partition whose topic the peers hold, as
/// [`IggyPartition::total_retention_end_held`] judges it.
///
/// [`IggyPartition::total_retention_end_held`]: crate::IggyPartition::total_retention_end_held
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HeldRetention {
    /// The offset that retention removes through, `None` for nothing.
    pub end: Option<u64>,
    /// One per holder, in the order of the holds asked for.
    pub holds: Vec<HoldEffect>,
}

impl HeldRetention {
    /// Whether the partition lost what any hold held.
    #[must_use]
    pub fn released(&self) -> bool {
        self.holds.iter().any(|hold| hold.released)
    }
}

/// What one hold does to the retention of a partition.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HoldEffect {
    /// Bytes of the segments that the hold keeps past the topic's own
    /// retention.
    pub kept_bytes: u64,
    /// Whether retention removes, or removed before, messages above the
    /// hold's position, which the cap alone lets it do. It stays so until
    /// the position passes the gap.
    pub released: bool,
}

/// The end that retention removes through when the positions `holds` hold
/// the partition beside the consumers' `barrier`: the end at the lowest
/// position, never below the end that the topic's limits widened by `cap`
/// give, and never above the end without holds. A hold that is `None` holds
/// nothing.
pub fn held_retention(
    segments: &[Segment],
    now: IggyTimestamp,
    expiry: IggyExpiry,
    max_bytes: Option<u64>,
    barrier: Option<u64>,
    holds: &[Option<u64>],
    cap: LinkHoldCap,
) -> HeldRetention {
    let unheld = retention_end(segments, now, expiry, max_bytes, barrier);
    let lowest_hold = holds.iter().flatten().min().copied();
    let held_barrier = barrier.into_iter().chain(lowest_hold).min();
    let held = retention_end(segments, now, expiry, max_bytes, held_barrier);
    let hard = cap.capped_end(segments, now, expiry, max_bytes, barrier);
    let end = held.max(hard.min(unheld));
    let first_offset = segments.first().map(|segment| segment.start_offset);
    let holds = holds
        .iter()
        .map(|position| {
            let Some(position) = *position else {
                return HoldEffect::default();
            };
            let kept_above = end.map_or(position, |end| end.max(position));
            let kept_bytes = unheld.map_or(0, |unheld| {
                segments
                    .iter()
                    .take_while(|segment| segment.last_offset() <= unheld)
                    .filter(|segment| segment.last_offset() > kept_above)
                    .map(RetainedSegment::stored_bytes)
                    .sum()
            });
            HoldEffect {
                kept_bytes,
                released: end.is_some_and(|end| position < end)
                    || first_offset.is_some_and(|first| position.saturating_add(1) < first),
            }
        })
        .collect();
    HeldRetention { end, holds }
}

/// The highest offset that a removal from `segments` may reach while the
/// positions `holds` hold them: the lowest position, or past it the end that
/// the topic's limits widened by `cap` give. `None` when no position holds.
#[must_use]
pub fn link_hold_limit(
    segments: &[Segment],
    now: IggyTimestamp,
    expiry: IggyExpiry,
    max_bytes: Option<u64>,
    holds: impl IntoIterator<Item = Option<u64>>,
    cap: LinkHoldCap,
) -> Option<u64> {
    let lowest_hold = holds.into_iter().flatten().min()?;
    Some(held_through(
        lowest_hold,
        cap.capped_end(segments, now, expiry, max_bytes, None),
    ))
}

/// The highest offset that a removal may reach while the lowest position
/// that holds it is `lowest_hold`: that position, or past it `capped_end`,
/// the end that the topic's limits widened by the cap give.
pub(super) fn held_through(lowest_hold: u64, capped_end: Option<u64>) -> u64 {
    capped_end.map_or(lowest_hold, |capped| capped.max(lowest_hold))
}
