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

/// The offset that a link stores in its group for a shadow partition that
/// holds nothing yet: one below offset 0, so the group holds every message
/// of the origin's partition.
pub const LINK_NOTHING_PULLED: u64 = u64::MAX;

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
    /// the position passes the gap, except for a hold at
    /// [`LINK_NOTHING_PULLED`], see [`Self::pulled_nothing`].
    pub released: bool,
    /// Whether the hold's peer pulled nothing yet. Its hold starts at
    /// offset 0, so once a released segment left, the segments no longer
    /// tell its loss from what the origin removed before the peer linked.
    pub pulled_nothing: bool,
}

/// The end that retention removes through when the positions `holds` hold
/// the partition beside the consumers' `barrier`: the end at the lowest
/// position, never below the end that the topic's limits widened by `cap`
/// give, and never above the end without holds. A hold that is `None` holds
/// nothing, and one of [`LINK_NOTHING_PULLED`] holds every offset.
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
    let held = match lowest_kept(holds.iter().copied()) {
        Some(0) => None,
        lowest => {
            let lowest_hold = lowest.map(|kept| kept - 1);
            let held_barrier = barrier.into_iter().chain(lowest_hold).min();
            retention_end(segments, now, expiry, max_bytes, held_barrier)
        }
    };
    let hard = cap.capped_end(segments, now, expiry, max_bytes, barrier);
    let end = held.max(hard.min(unheld));
    let first_offset = segments.first().map(|segment| segment.start_offset);
    let holds = holds
        .iter()
        .map(|position| {
            let Some(position) = *position else {
                return HoldEffect::default();
            };
            let kept = kept_from(position);
            let kept_bytes = unheld.map_or(0, |unheld| {
                segments
                    .iter()
                    .take_while(|segment| segment.last_offset() <= unheld)
                    .filter(|segment| {
                        segment.last_offset() >= kept
                            && end.is_none_or(|end| segment.last_offset() > end)
                    })
                    .map(RetainedSegment::stored_bytes)
                    .sum()
            });
            // A peer that pulled nothing yet starts where the origin's log
            // starts, so what went before it stored the position is no loss.
            let removed_before =
                position != LINK_NOTHING_PULLED && first_offset.is_some_and(|first| kept < first);
            HoldEffect {
                kept_bytes,
                released: end.is_some_and(|end| end >= kept) || removed_before,
                pulled_nothing: position == LINK_NOTHING_PULLED,
            }
        })
        .collect();
    HeldRetention { end, holds }
}

/// The lowest offset that a removal from `segments` keeps while the
/// positions `holds` hold them: the one after the lowest position, or past
/// it the one after the end that the topic's limits widened by `cap` give.
/// `None` when no position holds.
#[must_use]
pub fn link_kept_from(
    segments: &[Segment],
    now: IggyTimestamp,
    expiry: IggyExpiry,
    max_bytes: Option<u64>,
    holds: impl IntoIterator<Item = Option<u64>>,
    cap: LinkHoldCap,
) -> Option<u64> {
    let lowest = lowest_kept(holds)?;
    Some(capped_kept_from(
        lowest,
        cap.capped_end(segments, now, expiry, max_bytes, None),
    ))
}

/// The lowest offset that a removal keeps while the lowest position that
/// holds it keeps `lowest_kept`: that offset, or past it the one after
/// `capped_end`, the end that the topic's limits widened by the cap give.
pub(super) fn capped_kept_from(lowest_kept: u64, capped_end: Option<u64>) -> u64 {
    capped_end.map_or(lowest_kept, |capped| {
        lowest_kept.max(capped.saturating_add(1))
    })
}

/// The first offset that the stored position `position` of a peer keeps:
/// the one after the last offset it pulled, and offset 0 for
/// [`LINK_NOTHING_PULLED`], which stands one below it.
pub const fn kept_from(position: u64) -> u64 {
    if position == LINK_NOTHING_PULLED {
        0
    } else {
        position + 1
    }
}

/// The lowest offset that any of the positions `holds` keeps, `None` when
/// none holds.
pub(super) fn lowest_kept(holds: impl IntoIterator<Item = Option<u64>>) -> Option<u64> {
    holds.into_iter().flatten().map(kept_from).min()
}
