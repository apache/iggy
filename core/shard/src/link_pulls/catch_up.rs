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

//! When a linked shadow partition takes the origin's sealed segments from
//! the origin's bucket rather than over the link, decided from the manifest
//! of the origin's partition and the replies of the link alone, so that no
//! store is needed to test it.
//!
//! A shadow catches up from the bucket while its next offset is below the
//! first offset of the newest segment that the manifest names: at least one
//! whole sealed segment lies ahead of it there. It reads the segment that
//! holds its next offset, and only the whole batches that end at or below
//! the origin's end that the link saw last, so the bucket never hands it a
//! tail that the origin no longer holds. From the newest segment on, the
//! link pulls the rest.

use std::time::{Duration, Instant};

use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader};
use iggy_object_store::{ManifestSegment, PartitionManifest};
use peer_link::{FetchedBatch, FetchedPartition};
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Owned;

use super::follow::{Handover, HandoverGap, PullState};

/// Bytes of one entry of a segment's sparse `.index`: its batch's first
/// offset, its timestamp and its position in the `.log`, each a `u64`.
const INDEX_ENTRY_LEN: usize = 3 * size_of::<u64>();

/// Where a read of a segment's `.log` starts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SegmentStart {
    /// At this byte, where the read before ended.
    Position(u64),
    /// At the batch that the segment's `.index` names at or below the
    /// shadow's next offset.
    Index,
}

/// One read of a sealed segment of the origin's bucket.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentRead {
    pub segment: ManifestSegment,
    /// Whether the keys of the segment's objects name its last offset too.
    pub keyed_by_both_offsets: bool,
    /// The offset of the first batch to take.
    pub from: u64,
    /// No batch that ends past it is taken.
    pub until: u64,
    pub start: SegmentStart,
    /// `Some(next)` when the segment starts above `next`, the shadow's next
    /// offset, right after the segment before it. Its first batch is taken
    /// only when the segment's object says that it starts after a gap.
    pub after_gap: Option<u64>,
}

/// What a pull reads next for a partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatchUpRead {
    Link,
    /// The manifest of the origin's partition, before anything of its
    /// segments.
    Manifest,
    Segment(SegmentRead),
}

/// The whole batches that one read of a segment's `.log` brought.
#[derive(Debug, Default)]
pub struct Taken {
    pub batches: Vec<FetchedBatch>,
    /// The bytes of the read that the batches, and the ones skipped below
    /// the first wanted offset, take.
    pub consumed: u64,
    /// The bytes that the batch after [`Self::consumed`] needs, when the
    /// read took none and ended inside it.
    pub needs: Option<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TakeError {
    #[error("a batch header of the segment does not decode")]
    Malformed,
    #[error("a batch of the segment does not match its checksums")]
    Checksum,
    #[error("the segment holds a batch from offset {found} where offset {expected} was due")]
    Misaligned { expected: u64, found: u64 },
}

/// Whether more than `read_bytes` of the origin's messages lie past the
/// answer `fetched`, judged by the size of the messages it brought: the
/// shadow is more than one read behind. An answer that stopped a few
/// messages short of the origin's end, as one does when commits overtake
/// the read, says nothing of a backlog, and a read of the manifest for it
/// would hold back the link for a round trip to the bucket.
#[must_use]
pub fn behind_by_more_than_a_read(fetched: &FetchedPartition, read_bytes: u32) -> bool {
    if !fetched.tail_may_be_cut() || fetched.messages_count == 0 {
        return false;
    }
    let brought: u64 = fetched
        .batches
        .iter()
        .map(|batch| batch.bytes().len() as u64)
        .sum();
    let per_message = brought.div_ceil(u64::from(fetched.messages_count)).max(1);
    let left = fetched
        .current_offset
        .saturating_add(1)
        .saturating_sub(fetched.next_offset);
    left.saturating_mul(per_message) > u64::from(read_bytes)
}

/// Where the reads of one segment stand: the byte after the last batch
/// taken, and the offset after it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SegmentCursor {
    start_offset: u64,
    position: u64,
    next: u64,
}

/// The catch-up from the bucket of one linked shadow partition.
#[derive(Debug, Default)]
pub struct CatchUp {
    manifest: Option<PartitionManifest>,
    manifest_read_at: Option<Instant>,
    cursor: Option<SegmentCursor>,
    /// The last read of the link stopped at a limit before the origin's
    /// end: the shadow is more than one read behind.
    behind: bool,
    /// No read of the bucket starts before it, after one that failed.
    paused_until: Option<Instant>,
}

impl CatchUp {
    /// What to read next for a shadow whose next offset is `shadow_next`.
    /// `origin_end` is one past the last offset that the origin committed
    /// at the last answer of the link, `None` before one. A manifest older
    /// than `manifest_interval` is read again once the shadow is behind.
    #[must_use]
    pub fn next_read(
        &self,
        shadow_next: u64,
        origin_end: Option<u64>,
        state: PullState,
        now: Instant,
        manifest_interval: Duration,
    ) -> CatchUpRead {
        if matches!(state, PullState::OriginLostTail | PullState::Fenced)
            || self.paused_until.is_some_and(|until| now < until)
        {
            return CatchUpRead::Link;
        }
        let Some(origin_end) = origin_end.filter(|&end| shadow_next < end) else {
            return CatchUpRead::Link;
        };
        if let Some(read) = self.segment_read(shadow_next, origin_end) {
            return CatchUpRead::Segment(read);
        }
        let manifest_aged = self
            .manifest_read_at
            .is_none_or(|read_at| now.saturating_duration_since(read_at) >= manifest_interval);
        if self.behind && manifest_aged {
            CatchUpRead::Manifest
        } else {
            CatchUpRead::Link
        }
    }

    /// The read of the bucket that the manifest allows for a shadow at
    /// `shadow_next`, with `origin_end` as the bound of what it takes.
    fn segment_read(&self, shadow_next: u64, origin_end: u64) -> Option<SegmentRead> {
        let manifest = self.manifest.as_ref()?;
        let segments = &manifest.segments;
        let newest = segments.last()?;
        if shadow_next >= newest.start_offset {
            return None;
        }
        let index = segments.partition_point(|segment| segment.end_offset < shadow_next);
        let segment = *segments.get(index)?;
        let after_gap = if segment.start_offset <= shadow_next {
            None
        } else {
            // A hole that no record of the origin marks is left to the link,
            // which proves it gone or fills it. So is a hole before the newest
            // segment, which the link reads anyway.
            let previous = index
                .checked_sub(1)
                .and_then(|before| segments.get(before))?;
            if previous.end_offset.checked_add(1) != Some(shadow_next)
                || index + 1 == segments.len()
            {
                return None;
            }
            Some(shadow_next)
        };
        let from = segment.start_offset.max(shadow_next);
        let until = segment.end_offset.saturating_add(1).min(origin_end);
        if until <= from {
            return None;
        }
        let start = match self.cursor {
            Some(cursor) if cursor.start_offset == segment.start_offset && cursor.next == from => {
                SegmentStart::Position(cursor.position)
            }
            _ if from == segment.start_offset => SegmentStart::Position(0),
            _ => SegmentStart::Index,
        };
        Some(SegmentRead {
            segment,
            keyed_by_both_offsets: manifest.segments_keyed_by_both_offsets,
            from,
            until,
            start,
            after_gap,
        })
    }

    /// Note whether the last answer of the link stopped before the origin's
    /// end.
    pub const fn note_link_read(&mut self, behind: bool) {
        self.behind = behind;
    }

    /// Take `manifest`, read at `now`, unless its floor is below that of
    /// the one held: a manifest of a partition never goes back, so that one
    /// is older.
    pub fn on_manifest(&mut self, manifest: PartitionManifest, now: Instant) {
        self.manifest_read_at = Some(now);
        let older = self
            .manifest
            .as_ref()
            .is_some_and(|held| manifest.floor < held.floor);
        if !older {
            self.manifest = Some(manifest);
        }
    }

    /// Leave the partition to the link until `pause` passed: a read of the
    /// bucket failed, or took nothing below the origin's end.
    pub fn pause(&mut self, now: Instant, pause: Duration) {
        self.cursor = None;
        self.paused_until = now.checked_add(pause);
    }

    /// `read` took batches up to `next`, and its next read of the segment
    /// starts at byte `position`.
    pub const fn on_taken(&mut self, read: &SegmentRead, position: u64, next: u64) {
        self.cursor = Some(SegmentCursor {
            start_offset: read.segment.start_offset,
            position,
            next,
        });
    }
}

impl SegmentRead {
    /// The batches of `taken` as handovers: the first after the gap the
    /// read names, the others each at the end of the one before. A gap that
    /// the origin's segment marks is not reported as a skip.
    #[must_use]
    pub fn handovers(&self, taken: Vec<FetchedBatch>) -> Vec<Handover> {
        taken
            .into_iter()
            .enumerate()
            .map(|(position, batch)| Handover {
                batch,
                gap: match self.after_gap {
                    Some(from) if position == 0 => HandoverGap::AfterGap { from },
                    _ => HandoverGap::Next,
                },
                skips: Vec::new(),
            })
            .collect()
    }
}

/// The position in a segment's `.log` of the last batch that its `.index`
/// names at or below `offset`, 0 when it names none.
#[must_use]
pub fn index_position(index: &[u8], offset: u64) -> u64 {
    let field = |bytes: Option<&[u8; size_of::<u64>()]>| {
        bytes.map_or(0, |bytes| u64::from_le_bytes(*bytes))
    };
    let (entries, _) = index.as_chunks::<INDEX_ENTRY_LEN>();
    entries
        .iter()
        .map(|entry| (field(entry.first_chunk()), field(entry.last_chunk())))
        .take_while(|&(first_offset, _)| first_offset <= offset)
        .last()
        .map_or(0, |(_, position)| position)
}

/// The whole batches of `bytes`, read from a segment's `.log`, that start
/// at `from` and after, each starting where the one before ends, and that
/// end at or below `until`. Batches that end at or below `from` are passed
/// over. Each batch taken passes its checksums.
///
/// # Errors
/// A header that does not decode, a batch that fails its checksums, or a
/// batch that does not start where the one before it ends.
pub fn take_batches(bytes: &[u8], from: u64, until: u64) -> Result<Taken, TakeError> {
    let mut taken = Taken::default();
    let mut next = from;
    let mut at = 0_usize;
    while let Some(head) = bytes.get(at..at + BATCH_HEADER_SIZE) {
        let header = BatchHeader::decode(head).map_err(|_| TakeError::Malformed)?;
        if header.blob_len().is_err() {
            return Err(TakeError::Malformed);
        }
        let Ok(len) = usize::try_from(header.batch_length) else {
            return Err(TakeError::Malformed);
        };
        let Some(record) = bytes.get(at..at.saturating_add(len)) else {
            if taken.batches.is_empty() {
                taken.needs = Some(header.batch_length);
            }
            break;
        };
        let first = header.base_offset;
        let end = first.saturating_add(u64::from(header.message_count));
        if end <= next && taken.batches.is_empty() {
            at += len;
            taken.consumed = at as u64;
            continue;
        }
        if first != next {
            return Err(TakeError::Misaligned {
                expected: next,
                found: first,
            });
        }
        if end > until {
            break;
        }
        let batch = fetched_batch(record).ok_or(TakeError::Malformed)?;
        if batch.is_head_cut() || batch.end_offset() != end {
            return Err(TakeError::Malformed);
        }
        batch.verify().map_err(|_| TakeError::Checksum)?;
        taken.batches.push(batch);
        next = end;
        at += len;
        taken.consumed = at as u64;
    }
    Ok(taken)
}

/// `record` in a buffer with the room of a request header in front.
fn fetched_batch(record: &[u8]) -> Option<FetchedBatch> {
    let mut buffer =
        Owned::<MESSAGE_ALIGN>::with_capacity(FetchedBatch::HEADER_ROOM + record.len());
    buffer.extend_from_slice(&[0; FetchedBatch::HEADER_ROOM]);
    buffer.extend_from_slice(record);
    FetchedBatch::from_buffer(buffer).ok()
}
