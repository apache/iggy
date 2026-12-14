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
//! segment it does not list. A segment the copy lacks is not served yet: the
//! shadow serves what the copy holds, so each segment crosses between the
//! regions once. The primary exposes a segment whose copy kept failing, and
//! polls read that one from the peer's store. A partition with no copy reads
//! at all, such as on a new primary before its first copy pass, reads the
//! peer's store as without a copy.

use std::collections::{BTreeMap, BTreeSet};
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
    /// The segments, by first and last offset, that the copy lacks and that
    /// polls read from the peer's store anyway, because copying them kept
    /// failing.
    exposed: BTreeSet<(u64, u64)>,
}

/// Where a walk over the segments of a peer's log reads them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyRun {
    /// From the copy, this many segments from the first.
    Copy(usize),
    /// From the peer's store, this many segments from the first.
    Peer(usize),
    /// Nowhere yet: the first segment is neither copied nor exposed.
    Held,
}

impl PeerCopyReads {
    /// The reads through `remote` of the segments that `copied`, the copy
    /// manifest, lists, and from the peer's store of the `exposed` ones.
    #[must_use]
    pub fn new(
        remote: Rc<RemoteSegments>,
        copied: &PartitionManifest,
        exposed: impl IntoIterator<Item = (u64, u64)>,
    ) -> Self {
        Self {
            remote,
            segments: copied
                .segments
                .iter()
                .map(|segment| (segment.start_offset, segment.end_offset))
                .collect(),
            exposed: exposed.into_iter().collect(),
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

    /// Where a walk of `segments` reads, and how many of them, from the
    /// first: the copy while it holds them, the peer's store while they are
    /// exposed. A segment with no remote bytes, such as the empty tail,
    /// reads nothing of either store.
    pub(crate) fn run(&self, segments: &[Segment]) -> CopyRun {
        let Some(first) = segments
            .first()
            .filter(|first| first.location == SegmentLocation::Remote)
        else {
            return CopyRun::Peer(segments.len());
        };
        let length = |readable: &dyn Fn(&Segment) -> bool| {
            segments
                .iter()
                .take_while(|segment| {
                    segment.location != SegmentLocation::Remote || readable(segment)
                })
                .count()
        };
        if self.holds(first.start_offset, first.end_offset) {
            CopyRun::Copy(length(&|segment| {
                self.holds(segment.start_offset, segment.end_offset)
            }))
        } else if self
            .exposed
            .contains(&(first.start_offset, first.end_offset))
        {
            CopyRun::Peer(length(&|segment| {
                self.exposed
                    .contains(&(segment.start_offset, segment.end_offset))
            }))
        } else {
            CopyRun::Held
        }
    }
}
