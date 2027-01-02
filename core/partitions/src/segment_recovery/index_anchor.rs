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

use super::{
    INDEX_SCAN_YIELD_STRIDE, IndexedSegment, MAX_INDEX_ANCHOR_PROBE_ENTRIES,
    MAX_RECOVERABLE_BATCH_BYTES, PartitionIdentity, PartitionRecoveryError, SCAN_WINDOW_CAPACITY,
    ScanScratch, batch_verifies, file_len, file_scanner::FileScanner, file_scanner::read_u64_le,
    header_at, open_messages_file, unverified_residue,
};

use crate::iggy_index::IGGY_INDEX_SIZE;
use crate::io::ReadWindow;
use crate::read_runtime::yield_between_chunks;
use crate::{IggyIndex, WalFile};
use iggy_common::IggyError;
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::send_messages::{BatchHeader, COMMAND_HEADER_SIZE};
use std::path::Path;
use tracing::{error, warn};

const SPARSE_INDEX_STRIDE_BYTES: u64 = 64 * 1024;

/// How far the index has outrun the log, in the terms the refusal reports.
pub(super) struct IndexAnchorSearch {
    /// Entries at or below the highest one the log still proves, that entry
    /// included; 0 when nothing in the searched window proved.
    pub(super) provable_entries: u64,
    /// Position of that entry, or 0 when nothing proved.
    pub(super) provable_position: u64,
    /// Entries actually probed, capped by
    /// [`MAX_INDEX_ANCHOR_PROBE_ENTRIES`].
    pub(super) searched_entries: u64,
}

/// Independent sparse-index validation verdicts.
///
/// A structural contradiction means the index cannot be writer-produced and
/// carries no fsync evidence, so recovery drops it immediately. A mapping
/// mismatch can instead be the ordinary index-ahead-of-log crash shape, so an
/// fsynced topic must still run the step-back and durable-position gates before
/// rebuilding it.
pub(super) struct IndexValidation {
    pub(super) structurally_consistent: bool,
    pub(super) mappings_match: bool,
    pub(super) max_timestamp: u64,
}

/// Windowed log-header reader used while validating sparse index mappings.
/// Index positions ascend, so each window moves forward and every log byte is
/// read at most once even for an index with one entry per batch.
struct IndexLogScanner<'scan> {
    identity: PartitionIdentity<'scan>,
    file: &'scan WalFile,
    path: &'scan str,
    file_len: u64,
    durable_segments: bool,
    window_capacity: usize,
    window: &'scan mut ReadWindow,
    window_start: u64,
    next_position: u64,
    max_timestamp: u64,
}

impl<'scan> IndexLogScanner<'scan> {
    fn new(
        segment: &IndexedSegment<'scan>,
        file: &'scan WalFile,
        window: &'scan mut ReadWindow,
    ) -> Self {
        window.clear();
        // Replicated logs get a full checksum walk after this pass. Avoid
        // reading the intervening payload twice when the entries are far apart.
        let window_capacity = if !segment.durable_segments
            && segment.messages_size / segment.entry_count >= SPARSE_INDEX_STRIDE_BYTES
        {
            COMMAND_HEADER_SIZE
        } else {
            SCAN_WINDOW_CAPACITY
        };
        Self {
            identity: segment.identity,
            file,
            path: segment.messages_path,
            file_len: segment.messages_size,
            durable_segments: segment.durable_segments,
            window_capacity,
            window,
            window_start: 0,
            next_position: 0,
            max_timestamp: 0,
        }
    }

    async fn entry_matches(
        &mut self,
        offset: u64,
        timestamp: u64,
        position: u64,
    ) -> Result<bool, PartitionRecoveryError> {
        // A durable segment's checksum walk starts at the last index entry.
        // Earlier chunks can contain newer timestamps between entries.
        if !self.durable_segments {
            self.next_position = position;
        }
        while self.next_position <= position {
            let start = self.next_position;
            let Some(header) = self.header_at(start).await? else {
                return Ok(false);
            };
            self.next_position += header.batch_length;
            if header.message_count > 0 {
                self.max_timestamp = self.max_timestamp.max(header.base_timestamp);
            }
            if start == position {
                return Ok(header.message_count > 0
                    && header.base_offset == offset
                    && header.base_timestamp == timestamp);
            }
        }
        Ok(false)
    }

    async fn header_at(
        &mut self,
        position: u64,
    ) -> Result<Option<BatchHeader>, PartitionRecoveryError> {
        let Some(header_end) = position.checked_add(COMMAND_HEADER_SIZE as u64) else {
            return Ok(None);
        };
        if header_end > self.file_len {
            return Ok(None);
        }
        let window_end = self.window_start + self.window.as_slice().len() as u64;
        if position < self.window_start || header_end > window_end {
            // Header probes already yield at the index entry stride.
            if window_end > 0 && self.window_capacity == SCAN_WINDOW_CAPACITY {
                yield_between_chunks().await;
            }
            let fill = usize::try_from(self.file_len - position)
                .unwrap_or(usize::MAX)
                .min(self.window_capacity);
            self.window
                .read_segment(self.file, position, fill)
                .await
                .map_err(|source| {
                    error!(
                        target: "partitions::segment_recovery",
                        stream_id = self.identity.stream_id,
                        topic_id = self.identity.topic_id,
                        partition_id = self.identity.partition_id,
                        path = %self.path,
                        position,
                        error = %source,
                        "failed to read a segment log header for sparse index validation"
                    );
                    PartitionRecoveryError::from(IggyError::CannotReadFile)
                })?;
            self.window_start = position;
        }
        let at = usize::try_from(position - self.window_start).unwrap_or(0);
        Ok(
            BatchHeader::decode(&self.window.as_slice()[at..at + COMMAND_HEADER_SIZE])
                .ok()
                .filter(|header| {
                    header.partition_id == self.identity.partition_id as u64
                        && header.batch_length <= MAX_RECOVERABLE_BATCH_BYTES
                        && header.batch_length <= self.file_len - position
                }),
        )
    }
}

/// Index anchors for one segment: `(entry_count, first, last)`.
///
/// A `.log` with NO `.index` beside it reads exactly like a 0-byte one, and
/// both belong on the index-less walk. It is an ordinary shape:
/// `SegmentStorage::new` creates the log before the index, so a crash or a
/// failed open between the two leaves precisely that pair, as does any
/// operator restore that drops an index. The reader's open is bare
/// `read(true)` and folds ENOENT into `CannotReadFile`, which propagates as a
/// plain `PartitionRecoveryError::Iggy` -- not a `Refused` the caller
/// can fence -- so it would abort the whole boot for a segment the walk
/// rebuilds. Stat through the `NotFound`-lenient [`file_len`] first; every
/// other stat failure still fails stop there.
pub(super) async fn load_index_anchors(
    identity: PartitionIdentity<'_>,
    index_path: &str,
) -> Result<(u64, Option<IggyIndex>, Option<IggyIndex>), PartitionRecoveryError> {
    let entry_count = file_len(identity.storage, index_path).await? / IGGY_INDEX_SIZE as u64;
    if entry_count == 0 {
        return Ok((0, None, None));
    }
    let file = open_index_file(identity, index_path).await?;
    let first = read_index_entry(identity, &file, index_path, 0).await?;
    let last = if entry_count == 1 {
        first
    } else {
        read_index_entry(identity, &file, index_path, entry_count - 1).await?
    };
    Ok((entry_count, Some(first), Some(last)))
}

/// Retain the underlying I/O error for the descriptor exhaustion check.
async fn open_index_file(
    identity: PartitionIdentity<'_>,
    index_path: &str,
) -> Result<WalFile, PartitionRecoveryError> {
    identity
        .storage
        .open(Path::new(index_path), OpenMode::Read)
        .await
        .note_descriptor_exhaustion(|| format!("opening {index_path}"))
        .map_err(|source| {
            error!(
                target: "partitions::segment_recovery",
                stream_id = identity.stream_id,
                topic_id = identity.topic_id,
                partition_id = identity.partition_id,
                path = %index_path,
                error = %source,
                "failed to open sparse index during recovery"
            );
            PartitionRecoveryError::from(IggyError::CannotReadFile)
        })
}

/// Highest index entry below the last one that the log can still prove,
/// reported as the number of entries at or below it plus that entry's
/// position, alongside how deep the search went.
///
/// Reached only under `durable_segments`, and only to measure how far the index
/// has outrun the log: the index is dropped whole either way, so nothing is
/// anchored on the entry this returns. What the DEPTH decides is whether the
/// gap is the one chunk a crash can strand or previously durable data the log lost
/// (see [`MAX_FSYNCED_INDEX_STEP_BACK_ENTRIES`](super::MAX_FSYNCED_INDEX_STEP_BACK_ENTRIES)).
///
/// An entry proves when the log holds, at its position, the whole non-empty
/// batch it describes: decoding, fitting inside the log, carrying this
/// partition's stamp and the entry's own base offset, and passing its batch
/// checksum.
/// Entries are read one at a time from the back rather than
/// slurped: an index can run to megabytes, and the search stops at the first
/// entry that proves. The dominant shape costs no LOG read at all -- an
/// entry pointing past the log end is rejected on arithmetic alone -- so a
/// torn tail pays one header read for the entry it lands on; the index side
/// still costs a 24-byte pread per entry stepped over, which is what
/// [`MAX_INDEX_ANCHOR_PROBE_ENTRIES`] caps.
///
/// The log reads are budgeted like the damage probe's: the log span between
/// one probed entry and the one probed before it is the residue that entry
/// classifies. An honest index holds one entry per flushed chunk, so a whole
/// batch fits inside every such span and its verify always fits the residue
/// multiple; entries packed closer together than the batches they claim
/// exhaust it and refuse, rather than paying a verify per entry over an index
/// that never proves. That budget bounds hashed BYTES, so the step count is
/// capped separately.
/// Yields once per window of disk reads, like the walks, and additionally
/// every [`INDEX_SCAN_YIELD_STRIDE`] entries: an entry that overshoots the
/// log reads nothing from it, so there is no refill to key the yield on, and
/// an index that outran a truncated log is full of exactly those.
pub(super) async fn find_provable_index_anchor(
    identity: PartitionIdentity<'_>,
    index_path: &str,
    messages_path: &str,
    scanner: &mut FileScanner<'_>,
    start_offset: u64,
    entry_count: u64,
    messages_size: u64,
) -> Result<IndexAnchorSearch, PartitionRecoveryError> {
    // The last entry is the one that just failed to prove out.
    let Some(mut entry_index) = entry_count.checked_sub(2) else {
        return Ok(IndexAnchorSearch {
            provable_entries: 0,
            provable_position: 0,
            searched_entries: 0,
        });
    };
    let file = open_index_file(identity, index_path).await?;
    // Lowest log byte a probed entry has already paid for; the next probed
    // entry is budgeted by the span from its own position up to here.
    let mut budgeted_down_to = messages_size;
    let mut searched_entries = 0u64;
    loop {
        let entry = read_index_entry(identity, &file, index_path, entry_index).await?;
        searched_entries += 1;
        if entry.position < messages_size {
            scanner
                .budget
                .grow_for_residue(budgeted_down_to.saturating_sub(entry.position));
            budgeted_down_to = entry.position;
            if let Some(header) =
                header_at(identity, scanner, messages_path, entry.position).await?
                && header.partition_id == identity.partition_id as u64
                && header.base_offset == entry.offset
                && header.message_count > 0
                && entry.position.saturating_add(header.total_size() as u64) <= messages_size
            {
                if !scanner.budget.charge_verify(header.total_size() as u64) {
                    return Err(unverified_residue(
                        identity,
                        scanner,
                        start_offset,
                        entry.position,
                        messages_size,
                    ));
                }
                if batch_verifies(
                    identity,
                    scanner,
                    messages_path,
                    entry.position,
                    header.total_size(),
                )
                .await?
                {
                    return Ok(IndexAnchorSearch {
                        provable_entries: entry_index + 1,
                        provable_position: entry.position,
                        searched_entries,
                    });
                }
            }
        }
        if scanner.take_refilled() || entry_index.is_multiple_of(INDEX_SCAN_YIELD_STRIDE) {
            yield_between_chunks().await;
        }
        if searched_entries == MAX_INDEX_ANCHOR_PROBE_ENTRIES {
            break;
        }
        let Some(next) = entry_index.checked_sub(1) else {
            break;
        };
        entry_index = next;
    }
    Ok(IndexAnchorSearch {
        provable_entries: 0,
        provable_position: 0,
        searched_entries,
    })
}

/// The index entry at `entry_index`, read with one pread of its 24 bytes.
async fn read_index_entry(
    identity: PartitionIdentity<'_>,
    file: &WalFile,
    index_path: &str,
    entry_index: u64,
) -> Result<IggyIndex, PartitionRecoveryError> {
    let raw = file
        .read(entry_index * IGGY_INDEX_SIZE as u64, IGGY_INDEX_SIZE)
        .await
        .map_err(|source| {
            error!(
                target: "partitions::segment_recovery",
                stream_id = identity.stream_id,
                topic_id = identity.topic_id,
                partition_id = identity.partition_id,
                path = %index_path,
                error = %source,
                "failed to read a sparse index entry for anchor search during recovery"
            );
            PartitionRecoveryError::from(IggyError::CannotReadFile)
        })?;
    Ok(IggyIndex::new(
        read_u64_le(&raw, 0),
        read_u64_le(&raw, 8),
        read_u64_le(&raw, 16),
    ))
}

/// Checks every whole index entry: the first must name the segment's own
/// start -- its start offset, at byte 0 -- and offsets and positions must
/// strictly ascend (the writer appends one entry per flushed chunk over a
/// growing log, and every chunk covers at least one message and one byte).
/// Every entry must also point at a whole non-empty batch in this partition
/// whose offset and timestamp exactly match the entry. Monotonic columns alone
/// are insufficient: an ascending corrupt position can land on a different
/// valid batch, and an offset poll would then silently skip the requested
/// range instead of failing to decode.
/// Every producer of an index mints its first entry there: the writer at
/// `file_position == 0` on a fresh segment,
/// [`recover_by_walking_log`](super::recover_by_walking_log)'s rebuild, and the state-transfer
/// install's own walk. A first entry elsewhere means the file was written mis-strided or over
/// foreign bytes and describes no log at all -- and the accepted path reads that entry's
/// timestamp as the SEGMENT's start timestamp, so a head that belongs to
/// another segment is not merely unused. Logged here, where the entry is
/// known, and the caller rebuilds the index from the log.
///
/// Older logs may have a regressing `base_timestamp` after a clock rewind.
/// Each entry must still equal the batch timestamp it indexes.
///
/// Runs on EVERY clean boot over the whole index, and a window holds tens of
/// thousands of entries, so the per-read yield the walks rely on is far too
/// coarse here: yields every [`INDEX_SCAN_YIELD_STRIDE`] entries instead.
pub(super) async fn index_is_consistent(
    segment: IndexedSegment<'_>,
    scratch: &mut ScanScratch,
) -> Result<IndexValidation, PartitionRecoveryError> {
    let IndexedSegment {
        identity,
        index_path,
        messages_path,
        start_offset,
        entry_count,
        ..
    } = segment;
    let index_file = open_index_file(identity, index_path).await?;
    let messages_file = open_messages_file(identity, messages_path).await?;
    let ScanScratch {
        window: index_window,
        spill: log_window,
        ..
    } = scratch;
    let mut log_scanner = IndexLogScanner::new(&segment, &messages_file, log_window);
    let per_chunk_entries = SCAN_WINDOW_CAPACITY / IGGY_INDEX_SIZE;
    let mut previous: Option<(u64, u64)> = None;
    let mut mappings_match = true;
    let mut entry_index = 0u64;
    let mut byte_position = 0u64;
    while entry_index < entry_count {
        let chunk_entries = (entry_count - entry_index).min(per_chunk_entries as u64);
        // Bounded by the window capacity, so the try_from cannot fail.
        let chunk_bytes =
            usize::try_from(chunk_entries).unwrap_or(per_chunk_entries) * IGGY_INDEX_SIZE;
        index_window
            .read_segment(&index_file, byte_position, chunk_bytes)
            .await
            .map_err(|source| {
                error!(
                    target: "partitions::segment_recovery",
                    stream_id = identity.stream_id,
                    topic_id = identity.topic_id,
                    partition_id = identity.partition_id,
                    path = %index_path,
                    error = %source,
                    "failed to read sparse index entries for validation during recovery"
                );
                PartitionRecoveryError::from(IggyError::CannotReadFile)
            })?;
        for entry in index_window.as_slice().as_chunks::<IGGY_INDEX_SIZE>().0 {
            let entry_offset = read_u64_le(entry, 0);
            let entry_timestamp = read_u64_le(entry, 8);
            let entry_position = read_u64_le(entry, 16);
            if breaks_index_shape(
                identity,
                start_offset,
                entry_index,
                previous,
                entry_offset,
                entry_position,
            ) {
                return Ok(IndexValidation {
                    structurally_consistent: false,
                    mappings_match: false,
                    max_timestamp: 0,
                });
            }

            if mappings_match
                && !log_scanner
                    .entry_matches(entry_offset, entry_timestamp, entry_position)
                    .await?
            {
                warn!(
                    target: "partitions::segment_recovery",
                    stream_id = identity.stream_id,
                    topic_id = identity.topic_id,
                    partition_id = identity.partition_id,
                    start_offset,
                    entry_index,
                    entry_offset,
                    entry_timestamp,
                    entry_position,
                    "sparse index entry does not describe the log batch at its position; \
                         discarding the index and rebuilding it from the log"
                );
                mappings_match = false;
            }
            previous = Some((entry_offset, entry_position));
            entry_index += 1;
            if entry_index.is_multiple_of(INDEX_SCAN_YIELD_STRIDE) {
                yield_between_chunks().await;
            }
        }
        byte_position += chunk_bytes as u64;
    }
    Ok(IndexValidation {
        structurally_consistent: true,
        mappings_match,
        max_timestamp: log_scanner.max_timestamp,
    })
}

/// Whether the entry breaks the shape every index producer writes: offsets
/// and positions strictly ascend, and the first entry names the segment's own
/// start at byte 0. Logs the break it finds.
fn breaks_index_shape(
    identity: PartitionIdentity<'_>,
    start_offset: u64,
    entry_index: u64,
    previous: Option<(u64, u64)>,
    entry_offset: u64,
    entry_position: u64,
) -> bool {
    if let Some((previous_offset, previous_position)) = previous
        && (entry_offset <= previous_offset || entry_position <= previous_position)
    {
        warn!(
            target: "partitions::segment_recovery",
            stream_id = identity.stream_id,
            topic_id = identity.topic_id,
            partition_id = identity.partition_id,
            start_offset,
            entry_index,
            "sparse index entry regresses in offset or position; \
             discarding the index and rebuilding it from the log"
        );
        return true;
    }
    if previous.is_none() && (entry_offset != start_offset || entry_position != 0) {
        warn!(
            target: "partitions::segment_recovery",
            stream_id = identity.stream_id,
            topic_id = identity.topic_id,
            partition_id = identity.partition_id,
            start_offset,
            first_entry_offset = entry_offset,
            first_entry_position = entry_position,
            "sparse index does not start at the segment's own first batch; \
             discarding the index and rebuilding it from the log"
        );
        return true;
    }
    false
}
