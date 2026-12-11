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

use crate::{IggyByteSize, IggyExpiry, IggyTimestamp};
use std::fmt::Display;

/// One segment of a partition's log: its offsets, timestamps and size.
#[derive(Default, Debug, Clone)]
pub struct Segment {
    /// A sealed segment takes no more messages.
    pub sealed: bool,
    /// Timestamp of the first batch in microseconds, 0 before the first.
    pub start_timestamp: u64,
    /// Timestamp of the last batch in microseconds, 0 before the first.
    /// Retention counts the age of a sealed segment from it.
    pub end_timestamp: u64,
    /// Bytes written to the segment's log, where the next batch starts.
    pub current_position: u32,
    /// Offset of the first message.
    pub start_offset: u64,
    /// Offset of the last message, `start_offset` while the segment is empty.
    pub end_offset: u64,
    /// Bytes that the segment holds.
    pub size: IggyByteSize,
    /// Size at which the segment is full.
    pub max_size: IggyByteSize,
}

impl Display for Segment {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Segment {{ sealed: {}, max_size: {}, start_timestamp: {}, end_timestamp: {}, start_offset: {}, end_offset: {}, size: {} }}",
            self.sealed,
            self.max_size,
            self.start_timestamp,
            self.end_timestamp,
            self.start_offset,
            self.end_offset,
            self.size
        )
    }
}

impl Segment {
    /// An open, empty segment that starts at `start_offset` and is full at
    /// `max_size_bytes`.
    #[must_use]
    pub fn new(start_offset: u64, max_size_bytes: IggyByteSize) -> Self {
        Self {
            sealed: false,
            max_size: max_size_bytes,
            start_timestamp: 0,
            end_timestamp: 0,
            start_offset,
            end_offset: start_offset,
            size: IggyByteSize::default(),
            current_position: 0,
        }
    }

    /// Whether the segment reached its maximum size.
    #[must_use]
    pub fn is_full(&self) -> bool {
        self.size >= self.max_size
    }

    /// Whether the last batch of the sealed segment is older than the
    /// `expiry` duration at `now`. An open segment, a segment without a
    /// batch and an expiry without a duration never expire.
    #[must_use]
    pub fn is_expired(&self, now: IggyTimestamp, expiry: IggyExpiry) -> bool {
        if !self.sealed || self.end_timestamp == 0 {
            return false;
        }

        match expiry {
            IggyExpiry::NeverExpire | IggyExpiry::ServerDefault => false,
            IggyExpiry::ExpireDuration(duration) => {
                self.end_timestamp.saturating_add(duration.as_micros()) <= now.as_micros()
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{IggyDuration, IggyTimestamp};
    use std::time::Duration;

    #[test]
    fn zero_timestamp_segment_should_not_appear_expired() {
        // Reproduce Bug 3 from #2924: during bootstrap, segments with empty
        // indexes get end_timestamp = 0. is_expired() then evaluates
        // 0 + expiry <= now, which is always true, causing immediate deletion.
        let mut seg = Segment::new(5000, IggyByteSize::from(128 * 1024 * 1024u64));
        seg.sealed = true;
        seg.end_timestamp = 0; // simulates bootstrap with empty indexes

        let now = IggyTimestamp::now();
        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(Duration::from_secs(600)));

        // A segment with unknown timestamp (0) must NOT be considered expired.
        // Currently this FAILS - is_expired returns true because 0 + 600s <= now.
        assert!(
            !seg.is_expired(now, expiry),
            "BUG: segment with end_timestamp=0 appears instantly expired"
        );
    }

    #[test]
    fn segment_with_expiry_past_the_end_of_the_clock_should_not_appear_expired() {
        let now = IggyTimestamp::now();
        let mut seg = Segment::new(5000, IggyByteSize::from(128 * 1024 * 1024u64));
        seg.sealed = true;
        seg.end_timestamp = now.as_micros();

        let expiry = IggyExpiry::ExpireDuration(IggyDuration::from(u64::MAX - 1));

        assert!(!seg.is_expired(now, expiry));
    }
}
