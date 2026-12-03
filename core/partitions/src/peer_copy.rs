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

//! The reads of a shadow partition from the copy that this cluster keeps of
//! its peer's published segments, in its own store.
//!
//! A geo peer whose entry sets `keep_copy` has each long-term segment that it
//! publishes copied into this cluster's store, under the root that
//! [`iggy_object_store::KeyLayout::peer_copy_root`] names, with the peer's own keys below it.
//! The copy manifest there lists the segments the copy holds. The primary of
//! the shadow partition hands the partition what that manifest lists, and a
//! poll that starts in a segment it lists reads the copy, up to the first
//! segment it does not list. Every other poll reads the peer's store, so a
//! segment not copied yet serves as it does without a copy, and one the copy
//! holds serves while the peer's store does not answer.

use std::collections::BTreeMap;
use std::rc::Rc;

use iggy_object_store::PartitionManifest;

use crate::RemoteSegments;
use crate::segment::{Segment, SegmentLocation};

/// What a shadow partition reads from the copy of its peer's segments.
#[derive(Clone)]
pub struct PeerCopyReads {
    remote: Rc<RemoteSegments>,
    /// The first and last offset of each segment the copy holds, by the
    /// first.
    segments: BTreeMap<u64, u64>,
}

impl PeerCopyReads {
    /// The reads through `remote` of the segments that `copied`, the copy
    /// manifest, lists.
    #[must_use]
    pub fn new(remote: Rc<RemoteSegments>, copied: &PartitionManifest) -> Self {
        Self {
            remote,
            segments: copied
                .segments
                .iter()
                .map(|segment| (segment.start_offset, segment.end_offset))
                .collect(),
        }
    }

    pub(crate) const fn remote(&self) -> &Rc<RemoteSegments> {
        &self.remote
    }

    /// Whether the copy holds the segment from `start_offset` to
    /// `end_offset`, and not only one with the same first offset.
    #[must_use]
    pub fn holds(&self, start_offset: u64, end_offset: u64) -> bool {
        self.segments.get(&start_offset) == Some(&end_offset)
    }

    /// How many of `segments`, from the first, a walk reads from the copy:
    /// none unless the first is a remote segment the copy holds, and then
    /// each one up to the first remote segment it does not hold. A segment
    /// with no remote bytes, such as the empty tail, reads nothing of
    /// either store.
    pub(crate) fn run(&self, segments: &[Segment]) -> usize {
        let readable = |segment: &Segment| {
            segment.location != SegmentLocation::Remote
                || self.holds(segment.start_offset, segment.end_offset)
        };
        match segments.first() {
            Some(first)
                if first.location == SegmentLocation::Remote
                    && self.holds(first.start_offset, first.end_offset) =>
            {
                segments
                    .iter()
                    .take_while(|segment| readable(segment))
                    .count()
            }
            _ => 0,
        }
    }
}
