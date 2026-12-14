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

use iggy_common::{IggyByteSize, IggyExpiry, IggyTimestamp};
use iggy_object_store::ManifestSegment;
use std::fmt::Display;

/// Where a segment's bytes live.
#[derive(Default, Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentLocation {
    /// Only in the local `.log`.
    #[default]
    Local,
    /// In the local `.log` and in the object store.
    Uploaded,
    /// Only in the object store: the local `.log` is gone, and the chain's
    /// marker stands in for it.
    Remote,
}

/// The bookkeeping of one segment of a partition log: its offset range, its
/// timestamps and its size. Timestamps are microseconds since the Unix epoch,
/// and `0` means that no batch set one yet.
#[derive(Default, Debug, Clone)]
pub struct Segment {
    /// The segment takes no more appends.
    pub sealed: bool,
    /// A tiered segment stays in the segment list wherever its bytes live, so
    /// resolving an offset or a timestamp never depends on the location.
    pub location: SegmentLocation,
    /// The timestamp of the first batch written to the `.log`.
    pub start_timestamp: u64,
    /// The timestamp of the last batch written to the `.log`.
    pub end_timestamp: u64,
    /// The largest batch timestamp in the segment. Retention by age compares
    /// it with the expiry.
    pub max_timestamp: u64,
    /// The bytes appended to the segment, journaled ones included. It runs
    /// ahead of `size` until the journal persists them.
    pub current_position: u64,
    /// The offset of the first message.
    pub start_offset: u64,
    /// The offset of the last message, inclusive. It equals `start_offset`
    /// while the segment holds no message.
    pub end_offset: u64,
    /// The bytes written to the `.log`.
    pub size: IggyByteSize,
    /// The byte limit. A segment that reaches it is full and rolls over to a
    /// new segment.
    pub max_size: IggyByteSize,
    /// The segment's first batch is marked to continue the log above a gap,
    /// so the log holds no offset between the segment before this one and
    /// `start_offset`. The chain record and the stored object repeat it for
    /// a reader that no longer has the batch.
    pub starts_after_gap: bool,
    /// The segment holds placed batches: each a batch header and where its
    /// messages sit in a fresh object. A segment holds one shape, set by its
    /// first batch, and only a partition that keeps the long-term log holds
    /// placed ones.
    pub holds_placed: bool,
}

impl Display for Segment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Segment {{ sealed: {}, location: {:?}, max_size: {}, start_timestamp: {}, end_timestamp: {}, max_timestamp: {}, start_offset: {}, end_offset: {}, size: {} }}",
            self.sealed,
            self.location,
            self.max_size,
            self.start_timestamp,
            self.end_timestamp,
            self.max_timestamp,
            self.start_offset,
            self.end_offset,
            self.size
        )
    }
}

impl Segment {
    /// An open, empty, local segment that starts at `start_offset` and rolls
    /// over at `max_size_bytes`.
    #[must_use]
    pub fn new(start_offset: u64, max_size_bytes: IggyByteSize) -> Self {
        Self {
            sealed: false,
            location: SegmentLocation::Local,
            max_size: max_size_bytes,
            start_timestamp: 0,
            end_timestamp: 0,
            max_timestamp: 0,
            start_offset,
            end_offset: start_offset,
            size: IggyByteSize::default(),
            current_position: 0,
            starts_after_gap: false,
            holds_placed: false,
        }
    }

    /// Whether the appended bytes or the written bytes reached `max_size`.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.current_position >= self.max_size.as_bytes_u64() || self.size >= self.max_size
    }

    /// Whether retention with the resolved `expiry` deletes this segment at
    /// `now`. Only a sealed segment with a known `max_timestamp` expires.
    #[must_use]
    pub fn is_expired(&self, now: IggyTimestamp, expiry: IggyExpiry) -> bool {
        // A sealed segment whose newest-message timestamp is unknown (0, e.g.
        // sealed before any index was written) must not count as expired:
        // `0 + duration <= now` is otherwise always true and would delete it
        // instantly. Mirrors the #2924 fix on the common Segment type.
        if !self.sealed || self.max_timestamp == 0 {
            return false;
        }
        outlived(self.max_timestamp, now, expiry)
    }
}

/// Whether a message stamped `max_timestamp` is older than `expiry` allows
/// at `now`. `expiry` must be resolved: a `ServerDefault` expires nothing.
fn outlived(max_timestamp: u64, now: IggyTimestamp, expiry: IggyExpiry) -> bool {
    match expiry {
        IggyExpiry::NeverExpire | IggyExpiry::ServerDefault => false,
        IggyExpiry::ExpireDuration(duration) => {
            max_timestamp.saturating_add(duration.as_micros()) <= now.as_micros()
        }
    }
}

/// What retention reads of a segment. The segments on a replica's disk and
/// the long-term segments in the object store are judged by the one rule
/// written over this.
pub trait RetainedSegment {
    fn last_offset(&self) -> u64;

    fn stored_bytes(&self) -> u64;

    /// Whether the segment takes no more messages. One that still does is
    /// never removed.
    fn is_closed(&self) -> bool;

    /// Whether its newest message is older than `expiry` allows at `now`.
    fn has_expired(&self, now: IggyTimestamp, expiry: IggyExpiry) -> bool;
}

impl RetainedSegment for Segment {
    fn last_offset(&self) -> u64 {
        self.end_offset
    }

    fn stored_bytes(&self) -> u64 {
        self.size.as_bytes_u64()
    }

    fn is_closed(&self) -> bool {
        self.sealed
    }

    fn has_expired(&self, now: IggyTimestamp, expiry: IggyExpiry) -> bool {
        self.is_expired(now, expiry)
    }
}

impl RetainedSegment for ManifestSegment {
    fn last_offset(&self) -> u64 {
        self.end_offset
    }

    fn stored_bytes(&self) -> u64 {
        self.size
    }

    fn is_closed(&self) -> bool {
        true
    }

    fn has_expired(&self, now: IggyTimestamp, expiry: IggyExpiry) -> bool {
        // A segment without a timestamp would have expired at any `now`.
        self.max_timestamp != 0 && outlived(self.max_timestamp, now, expiry)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use iggy_common::IggyDuration;
    use std::time::Duration;

    fn sealed_segment(max_timestamp: u64) -> Segment {
        let mut segment = Segment::new(0, IggyByteSize::from(1024u64));
        segment.sealed = true;
        segment.max_timestamp = max_timestamp;
        segment
    }

    #[test]
    fn unsealed_segment_is_never_expired() {
        let mut segment = sealed_segment(1);
        segment.sealed = false;
        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(1)));
        assert!(!segment.is_expired(IggyTimestamp::now(), expiry));
    }

    #[test]
    fn zero_max_timestamp_segment_is_not_expired() {
        let segment = sealed_segment(0);
        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(1)));
        assert!(!segment.is_expired(IggyTimestamp::now(), expiry));
    }

    #[test]
    fn old_sealed_segment_is_expired() {
        let segment = sealed_segment(1);
        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(1)));
        assert!(segment.is_expired(IggyTimestamp::now(), expiry));
    }

    #[test]
    fn recent_sealed_segment_is_not_expired() {
        let now = IggyTimestamp::now();
        let segment = sealed_segment(now.as_micros());
        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_hours(1)));
        assert!(!segment.is_expired(now, expiry));
    }

    #[test]
    fn expiry_past_the_end_of_the_clock_is_never_reached() {
        let now = IggyTimestamp::now();
        let segment = sealed_segment(now.as_micros());
        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(u64::MAX - 1));
        assert!(!segment.is_expired(now, expiry));
    }

    #[test]
    fn never_expire_and_server_default_never_expire() {
        let segment = sealed_segment(1);
        assert!(!segment.is_expired(IggyTimestamp::now(), IggyExpiry::NeverExpire));
        assert!(!segment.is_expired(IggyTimestamp::now(), IggyExpiry::ServerDefault));
    }
}
