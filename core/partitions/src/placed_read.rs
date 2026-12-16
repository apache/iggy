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

//! Polls of a partition that places its batches.
//!
//! Such a partition holds placed batches: in its segments once they commit,
//! and in its journal before that. A poll finds the placed batches of the
//! offsets it asks for, fetches the messages of each from the fresh object
//! its placement names, and puts the batch back together. The selection of
//! messages then runs over those batches as it does over the journal of any
//! other partition.
//!
//! A segment of placed batches needs no index to seek in: its batches have
//! one size and ascend by offset and by timestamp, so the walk finds its
//! start by halving.
//!
//! The primary rewrites committed batches into long-term segments, which
//! hold them whole. A poll reads the offsets at or below the long-term floor
//! from those, and goes on into the placed batches above it. A batch that
//! both hold is taken once, from the long-term segment.

use std::collections::BTreeSet;
use std::ops::Range;
use std::rc::Rc;
use std::task::Poll;
use std::time::Instant;

use bytes::{Bytes, BytesMut};
use futures::{StreamExt, stream};
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchChecksum, BatchHeader, BatchVerifier};
use iggy_binary_protocol::placement::{self, BlobChecksum, PLACED_BATCH_SIZE, PlacedBatch};
use iggy_binary_protocol::{Command, Operation, PrepareHeader};
use iggy_object_store::{
    FreshObjectId, FreshProofRow, ManifestSegment, ObjectPrefix, SegmentKey, SegmentObject,
};
use server_common::MESSAGE_ALIGN;
use server_common::disk_io::{BytePermit, DataFile, DiskIo};
use server_common::iobuf::{Frozen, Owned};
use server_common::send_messages::{
    decode_batch_slice, decode_prepare_batch_trusted, decode_prepare_slice_trusted,
};
use tracing::{error, warn};

use crate::RemoteSegments;
use crate::iggy_index::{IGGY_INDEX_SIZE, IggyIndex};
use crate::iggy_index_reader::IggyIndexReader;
use crate::journal::MessageLookup;
use crate::poll_plan::{
    DiskFault, PartitionDirResolution, REPLY_TARGET, entry_names_batch, sooner,
};
use crate::remote_blocks::{LocalFile, LocalSegment, NextSegment, PartitionReadSettings};
use crate::remote_segments::{
    FRESH_READ_BYTES_MAX, FRESH_READ_GAP_BYTES, FreshReads, ReadPolicy, RemoteRange,
};
use crate::rewrite_share::RewriteShare;

const PREPARE_HEADER_SIZE: usize = size_of::<PrepareHeader>();

/// Placed batches one read of a segment asks the disk for.
const PLACED_PER_READ: u64 = 256;

/// Long-term segments one plan carries, from the one that holds the poll's
/// start on. A poll that runs past them returns what it has.
pub const LONG_TERM_SEGMENTS_PER_POLL: usize = 4;

/// Bytes of a long-term segment one read asks the store for. A batch larger
/// than this is read on its own.
const LONG_TERM_READ_BYTES: u64 = 1024 * 1024;

/// Bytes of a local segment one read of a walk over its batch headers asks
/// for. The headers of the batches that fit come in one read, and the
/// messages of a larger batch are not read.
const HEADER_WALK_READ_BYTES: u64 = 64 * 1024;

/// The most a read of a long-term segment's index asks for. The index of a
/// segment is a small fraction of this.
pub const LONG_TERM_INDEX_BYTES: u64 = 4 * 1024 * 1024;

/// Reads of fresh objects one rewrite has in flight at once.
pub const REWRITE_FETCHES: usize = 4;

/// Bytes of batches a rewrite takes between two yields to the shard's other
/// tasks. Copying and summing this many takes a fraction of a millisecond,
/// against about 12 us for a yield.
pub const REWRITE_YIELD_BYTES: usize = 1024 * 1024;

/// [`REWRITE_YIELD_BYTES`] while sends wait on the shard and the rewrite
/// keeps to its share. A send that arrives during a stride waits for it, and
/// this many take some 60 us to copy and sum. The extra yields cost a
/// rewrite that is held to its share anyway.
pub const REWRITE_PACED_YIELD_BYTES: usize = 256 * 1024;

/// A piece of a batch as [`PlacedReadPlan::read_blobs`] hands it over: the
/// header first, then the messages in order, in as many pieces as it takes.
#[derive(Clone, Copy)]
pub enum BatchPiece<'a> {
    /// The header of the whole batch, with the batch checksum over its
    /// messages.
    Header(&'a BatchHeader),
    Messages(&'a [u8]),
}

/// A local segment of a long-term partition as a poll plan snapshots it.
#[derive(Debug, Clone, Copy)]
pub struct PlacedSegment {
    pub(crate) local: LocalSegment,
    pub start_offset: u64,
    pub end_offset: u64,
    pub max_timestamp: u64,
    /// Bytes the partition counts as stored, all of them committed.
    pub size: u64,
    /// The segment holds placed batches, not whole ones.
    pub holds_placed: bool,
}

/// One batch of a long-term partition's log, of either shape.
#[derive(Debug, Clone)]
pub enum LogBatch {
    Placed(PlacedBatch),
    /// A whole batch with its messages, as the prepare that holds it.
    Whole {
        header: BatchHeader,
        prepare: Frozen<MESSAGE_ALIGN>,
    },
    /// A whole batch of a local segment, read for its header only: the
    /// batch starts `position` bytes into the segment from `segment` on.
    Stored {
        header: BatchHeader,
        segment: u64,
        position: u64,
    },
}

impl LogBatch {
    pub(crate) const fn header(&self) -> &BatchHeader {
        match self {
            Self::Placed(placed) => &placed.header,
            Self::Whole { header, .. } | Self::Stored { header, .. } => header,
        }
    }

    /// Bytes of the batch, its header and its messages, once the read has it
    /// whole.
    fn encoded_len(&self) -> usize {
        match self {
            Self::Placed(placed) => usize::try_from(placed.placement.length)
                .unwrap_or(usize::MAX)
                .saturating_add(BATCH_HEADER_SIZE),
            Self::Whole { prepare, .. } => {
                prepare.as_slice().len().saturating_sub(PREPARE_HEADER_SIZE)
            }
            Self::Stored { header, .. } => {
                usize::try_from(header.batch_length).unwrap_or(usize::MAX)
            }
        }
    }
}

/// What a poll of a placing partition reads, captured under the partition
/// borrow so the read runs without it.
pub struct PlacedReadPlan {
    pub(crate) disk_io: DiskIo,
    pub(crate) cache: Option<Rc<crate::ReadCache>>,
    pub(crate) partition_dir: PartitionDirResolution,
    /// Segments that hold a batch, in offset order.
    pub(crate) segments: Vec<PlacedSegment>,
    /// The journal's message entries, op-ascending: the placed batches that
    /// no segment holds yet.
    pub(crate) resident: Vec<Frozen<MESSAGE_ALIGN>>,
    /// A deferred poll must return a byte-limited prefix even below its minimum count.
    pub(crate) resident_limited: bool,
    pub(crate) remote: Option<Rc<RemoteSegments>>,
    pub(crate) deadline: Option<Instant>,
    /// See [`crate::PollPlan::with_request_deadline`].
    pub(crate) request_deadline: Option<Instant>,
    /// See [`crate::PollPlan::with_first_batch_limit`].
    pub(crate) first_batch_limit: Option<usize>,
    /// The partition's prefix in the object store, where its long-term
    /// segments are.
    pub(crate) prefix: ObjectPrefix,
    /// The long-term segments the poll can start in, in offset order. Empty
    /// for a read that starts above the long-term floor.
    pub(crate) long_term: Vec<ManifestSegment>,
    /// The last offset a long-term segment holds. The placed batches at or
    /// below it name fresh objects that may be gone.
    pub(crate) long_term_floor: Option<u64>,
    /// The long-term segment after the last of [`Self::long_term`], which the
    /// poll does not read and readahead may.
    pub(crate) long_term_next: Option<ManifestSegment>,
    /// How the partition's reads of the store use the shard's cache.
    pub(crate) read_settings: ReadPolicy,
}

/// What [`PlacedReadPlan::read`] returns.
pub struct PlacedRead {
    /// The batches that answer the query, each put back together as the
    /// prepare a partition of whole batches would hold, in offset order.
    pub(crate) batches: Vec<Frozen<MESSAGE_ALIGN>>,
    /// A byte limit, or the end of the long-term segments the plan carries,
    /// stopped the read ahead of a batch the query asks for.
    pub(crate) truncated: bool,
}

impl PlacedReadPlan {
    /// What a read of the store reads with now.
    fn store_settings(&self) -> PartitionReadSettings {
        self.read_settings
            .current(sooner(self.deadline, self.request_deadline))
    }

    /// Only pin the resident batches that can answer this poll. The caller
    /// charges these allocations before handing the plan to a detached task.
    pub(crate) fn snapshot(
        query: MessageLookup,
        budget: usize,
        entries: impl Iterator<Item = Frozen<MESSAGE_ALIGN>>,
    ) -> (Vec<Frozen<MESSAGE_ALIGN>>, bool) {
        let mut wanted = Wanted::new(query, budget.min(REPLY_TARGET), usize::MAX);
        let mut resident = Vec::new();
        for entry in entries {
            let Ok(batch) = decode_prepare_batch_trusted(entry.as_slice()) else {
                continue;
            };
            let bytes = entry
                .allocation_bytes()
                .saturating_add(size_of::<Frozen<MESSAGE_ALIGN>>());
            if wanted.reaches(&batch.header)
                && wanted.counted_messages(&batch.header) != 0
                && wanted.admit(&batch.header, Held::Apart(bytes))
            {
                resident.push(entry);
            }
            if wanted.is_full() {
                break;
            }
        }
        resident.shrink_to_fit();
        (resident, wanted.limited)
    }

    /// The batches that answer `query`.
    ///
    /// The read takes whole batches, and stops once they hold the messages
    /// the query counts. It also stops ahead of a batch that would take the
    /// batches it holds past `max_bytes`, or that follows a selection of
    /// `max_selected_bytes`, and is then [`PlacedRead::truncated`]. Until a
    /// batch holds a message of the query, neither applies: that batch is
    /// read whatever its size, so a poll always makes progress, unless it and
    /// the batches held ahead of it are over [`Self::first_batch_limit`].
    pub(crate) async fn read(
        &self,
        query: MessageLookup,
        max_bytes: usize,
        max_selected_bytes: usize,
        permit: Option<&mut BytePermit>,
    ) -> Result<PlacedRead, DiskFault> {
        let mut wanted = Wanted {
            first_batch_limit: self.first_batch_limit,
            permit,
            ..Wanted::new(query, max_bytes, max_selected_bytes)
        };
        let mut batches = Vec::new();
        self.collect_from_long_term(&mut wanted, &mut batches)
            .await?;
        wanted.check_first_batch()?;
        self.read_settings.note_batch(wanted.widest as u64);
        if let Some(floor) = self.long_term_floor {
            // The plan carries only so many long-term segments. A read that
            // ran out of them below the floor ends there: going on above the
            // floor would leave a gap.
            if !self.long_term.is_empty() && !wanted.is_past(floor) {
                return Ok(PlacedRead {
                    batches,
                    truncated: wanted.limited || !wanted.is_full(),
                });
            }
            wanted.skip_through(floor);
        }
        let collected = self.collect_log(&mut wanted, true).await?;
        wanted.check_first_batch()?;
        self.read_settings.note_batch(wanted.widest as u64);
        let room = collected.iter().map(|batch| match batch {
            LogBatch::Placed(_) => prepare_stride(batch.encoded_len()),
            LogBatch::Whole { .. } | LogBatch::Stored { .. } => 0,
        });
        let mut pack = PreparePack::with_room(room.sum());
        let mut whole = Vec::with_capacity(collected.len());
        let mut run: Vec<PlacedBatch> = Vec::new();
        for batch in collected {
            match batch {
                LogBatch::Placed(placed) => {
                    if run
                        .last()
                        .is_some_and(|last| last.placement.object_id != placed.placement.object_id)
                    {
                        self.assemble_run(&run, &mut pack).await?;
                        run.clear();
                    }
                    run.push(placed);
                    whole.push(None);
                }
                LogBatch::Whole { prepare, .. } => whole.push(Some(prepare)),
                LogBatch::Stored { .. } => return Err(DiskFault::Unreadable),
            }
        }
        self.assemble_run(&run, &mut pack).await?;
        let mut packed = pack.into_prepares();
        batches.extend(
            whole
                .into_iter()
                .filter_map(|whole| whole.or_else(|| packed.next())),
        );
        Ok(PlacedRead {
            batches,
            truncated: wanted.limited || (self.resident_limited && !wanted.is_full()),
        })
    }

    /// The batches that answer `query`, in offset order and without the
    /// messages of a placed batch or of a whole one on local disk: what the
    /// segments hold, then what the journal does. They stop as
    /// [`Self::read`] does. The long-term segments are not read, so this is
    /// for a read that starts above the long-term floor.
    pub(crate) async fn placed_batches(
        &self,
        query: MessageLookup,
        max_bytes: usize,
    ) -> Result<Vec<LogBatch>, DiskFault> {
        self.collect_log(&mut Wanted::new(query, usize::MAX, max_bytes), false)
            .await
    }

    /// Put each batch of `run`, placed batches of one fresh object, back
    /// together into `pack`.
    async fn assemble_run(
        &self,
        run: &[PlacedBatch],
        pack: &mut PreparePack,
    ) -> Result<(), DiskFault> {
        if run.is_empty() {
            return Ok(());
        }
        let fetched = self.fetch_blobs(run).await?;
        for placed in run {
            self.assemble(placed, &fetched, pack).await?;
        }
        Ok(())
    }

    /// Hand `take` each batch of `placed` in order, as [`BatchPiece`]s: its
    /// header with the batch checksum it has over its messages, and the
    /// messages, checked against the placement that names them.
    ///
    /// The messages this shard holds in memory come from there. The others
    /// come from the store: the batches that follow each other closely in
    /// one fresh object in one read, and up to [`REWRITE_FETCHES`] reads at
    /// a time. Nothing read here is kept for the polls. No deadline ends
    /// the reads: the caller is a background job that its scope cancels.
    ///
    /// Each batch is gone through twice, checked and summed before its
    /// header, then copied. Both passes, and the copy of blocks of the
    /// cache that a read puts together, give way to the other tasks of the
    /// shard every stride of [`RewriteShare::room`], inside a batch too,
    /// since a segment's worth of messages takes tens of milliseconds to go
    /// through. It keeps to `share` as it does.
    ///
    /// A whole batch is handed as it is, from memory or from its local
    /// segment, and passes its checksums first.
    pub(crate) async fn read_blobs(
        &self,
        batches: &[LogBatch],
        mut take: impl FnMut(BatchPiece<'_>),
        share: &mut RewriteShare,
    ) -> Result<(), DiskFault> {
        let mut at = 0;
        while let Some(first) = batches.get(at) {
            let same_shape =
                |batch: &LogBatch| std::mem::discriminant(batch) == std::mem::discriminant(first);
            let run_len = batches[at..]
                .iter()
                .position(|batch| !same_shape(batch))
                .unwrap_or(batches.len() - at);
            let run = &batches[at..at + run_len];
            match first {
                LogBatch::Placed(_) => {
                    let placed: Vec<PlacedBatch> = run
                        .iter()
                        .filter_map(|batch| match batch {
                            LogBatch::Placed(placed) => Some(*placed),
                            LogBatch::Whole { .. } | LogBatch::Stored { .. } => None,
                        })
                        .collect();
                    self.read_placed_blobs(&placed, &mut take, share).await?;
                }
                LogBatch::Whole { .. } => {
                    for batch in run {
                        if let LogBatch::Whole { prepare, .. } = batch {
                            // The journal checked the batch when it took it.
                            let whole = decode_prepare_slice_trusted(prepare.as_slice())
                                .map_err(|_| DiskFault::Unreadable)?;
                            hand_over(&whole.header, whole.blob(), &mut take, share).await;
                        }
                    }
                }
                LogBatch::Stored { .. } => {
                    self.read_stored_blobs(run, &mut take, share).await?;
                }
            }
            at += run_len;
        }
        Ok(())
    }

    /// [`Self::read_blobs`] of a run of placed batches.
    async fn read_placed_blobs(
        &self,
        to_read: &[PlacedBatch],
        take: &mut impl FnMut(BatchPiece<'_>),
        share: &mut RewriteShare,
    ) -> Result<(), DiskFault> {
        // A shard that has not connected its store yet cannot read the
        // messages now, and can once it has.
        let remote = self.remote.as_deref().ok_or(DiskFault::Retryable)?;
        let reads = BlobReads {
            remote,
            placed: to_read,
            next: 0,
        };
        let mut fetched = stream::iter(reads)
            .map(|read| read.fetch(remote))
            .buffered(REWRITE_FETCHES);
        loop {
            let Some(read) = share.wait_for_store(fetched.next()).await else {
                break;
            };
            let (batches, start, pieces) = read?;
            let bytes = joined(pieces, share).await;
            for placed in &to_read[batches] {
                let blob = placed
                    .placement
                    .position
                    .checked_sub(start)
                    .and_then(|at| usize::try_from(at).ok())
                    .zip(usize::try_from(placed.placement.length).ok())
                    .and_then(|(at, len)| bytes.get(at..at.checked_add(len)?))
                    .ok_or(DiskFault::Tiered)?;
                let mut whole = WholeBatch::new(placed, blob);
                loop {
                    let took = whole.take(share.room().await);
                    if took == 0 {
                        break;
                    }
                    share.took(took);
                }
                hand_over(&whole.header()?, blob, take, share).await;
            }
        }
        Ok(())
    }

    /// [`Self::read_blobs`] of a run of whole batches on local disk, read a
    /// chunk of [`LONG_TERM_READ_BYTES`] at a time, or one batch when it is
    /// larger.
    async fn read_stored_blobs(
        &self,
        run: &[LogBatch],
        take: &mut impl FnMut(BatchPiece<'_>),
        share: &mut RewriteShare,
    ) -> Result<(), DiskFault> {
        let PartitionDirResolution::Resolved(directory) = &self.partition_dir else {
            return Err(DiskFault::Retryable);
        };
        let mut open: Option<(u64, LocalFile)> = None;
        let mut at = 0;
        while at < run.len() {
            let LogBatch::Stored {
                segment, position, ..
            } = &run[at]
            else {
                return Err(DiskFault::Unreadable);
            };
            let (segment, start) = (*segment, *position);
            // The batches that follow each other in the segment, in one read.
            let mut end = start;
            let mut chunk_end = at;
            while let Some(LogBatch::Stored {
                header,
                segment: next_segment,
                position: next_position,
            }) = run.get(chunk_end)
            {
                let next_end = next_position.saturating_add(header.batch_length);
                if *next_segment != segment
                    || *next_position != end
                    || (chunk_end > at && next_end - start > LONG_TERM_READ_BYTES)
                {
                    break;
                }
                end = next_end;
                chunk_end += 1;
            }
            if open.as_ref().is_none_or(|(opened, _)| *opened != segment) {
                let file =
                    LocalFile::uncached(open_segment(directory, segment, self.disk_io).await?);
                open = Some((segment, file));
            }
            let Some((_, file)) = &open else {
                return Err(DiskFault::Retryable);
            };
            let len = usize::try_from(end - start).map_err(|_| DiskFault::Unreadable)?;
            let chunk = file.read_range(start, len).await?;
            let mut rest = chunk.as_slice();
            for batch in &run[at..chunk_end] {
                let total = usize::try_from(batch.header().batch_length)
                    .map_err(|_| DiskFault::Unreadable)?;
                let (bytes, after) = rest.split_at_checked(total).ok_or(DiskFault::Unreadable)?;
                hand_over_whole(bytes, take, share).await?;
                rest = after;
            }
            at = chunk_end;
        }
        Ok(())
    }

    /// Bytes of the whole batches whose first offset is from `from` to
    /// `up_to`, as their headers state them, read from the segments and the
    /// journal without their messages. A batch that both hold counts once.
    pub(crate) async fn batch_bytes(&self, from: u64, up_to: u64) -> Result<u64, DiskFault> {
        let mut counted = CountedBatches {
            next_offset: from,
            up_to,
            bytes: 0,
        };
        match &self.partition_dir {
            PartitionDirResolution::Resolved(directory) => {
                self.count_in_segments(directory, &mut counted).await?;
            }
            PartitionDirResolution::NoFiles => {}
            PartitionDirResolution::Unresolvable => return Err(DiskFault::Retryable),
        }
        for entry in &self.resident {
            if let Ok(batch) = decode_prepare_batch_trusted(entry.as_slice()) {
                counted.take(&batch.header);
            }
        }
        Ok(counted.bytes)
    }

    /// The batches `wanted` takes from the segments and the journal. A whole
    /// batch of a local segment comes with its messages when
    /// `with_messages` is set, and as [`LogBatch::Stored`] otherwise.
    async fn collect_log(
        &self,
        wanted: &mut Wanted<'_>,
        with_messages: bool,
    ) -> Result<Vec<LogBatch>, DiskFault> {
        let mut taken = Vec::new();
        self.collect_from_segments(wanted, &mut taken, with_messages)
            .await?;
        for entry in &self.resident {
            if wanted.is_full() {
                break;
            }
            let Ok(batch) = decode_prepare_batch_trusted(entry.as_slice()) else {
                continue;
            };
            let batch = batch.placement.map_or_else(
                || LogBatch::Whole {
                    header: batch.header,
                    prepare: entry.clone(),
                },
                |placement| LogBatch::Placed(PlacedBatch::new(batch.header, placement)),
            );
            wanted.take(batch, &mut taken, true);
        }
        Ok(taken)
    }

    /// The batches the poll wants from the long-term segments, whole as the
    /// segments hold them.
    async fn collect_from_long_term(
        &self,
        wanted: &mut Wanted<'_>,
        batches: &mut Vec<Frozen<MESSAGE_ALIGN>>,
    ) -> Result<(), DiskFault> {
        for (at, segment) in self.long_term.iter().enumerate() {
            if wanted.is_full() {
                break;
            }
            if !wanted.may_start_in(
                segment.start_offset,
                segment.end_offset,
                segment.max_timestamp,
            ) {
                continue;
            }
            // A shard that has not connected its store yet cannot read the
            // segment now, and can once it has.
            let remote = self.remote.as_deref().ok_or(DiskFault::Retryable)?;
            let log = self.long_term_log(segment);
            let next_remote = self
                .long_term
                .get(at + 1)
                .or(self.long_term_next.as_ref())
                .map(|next| self.long_term_log(next));
            let next = next_remote
                .as_ref()
                .map(|range| NextSegment::Remote(remote, range))
                .or_else(|| {
                    // Long-term segments may overlap retained local copies.
                    let start = segment.end_offset.checked_add(1)?;
                    let local_index = self
                        .segments
                        .binary_search_by_key(&start, |local| local.start_offset)
                        .ok()?;
                    self.local_readahead_target(local_index)
                });
            let index = self
                .wait(
                    remote,
                    remote.read_long_term_index(
                        &log,
                        LONG_TERM_INDEX_BYTES,
                        &self.store_settings(),
                    ),
                )
                .await?;
            let mut unproven = wanted.first_entry(&index, segment.size);
            drop(index);
            let mut position = unproven.map_or(0, |entry| entry.position);
            let mut len = LONG_TERM_READ_BYTES;
            while position < segment.size && !wanted.is_full() {
                let end = segment.size.min(position.saturating_add(len));
                let read = usize::try_from(end - position).map_err(|_| DiskFault::Tiered)?;
                let chunk = self
                    .wait(
                        remote,
                        remote.read(
                            &log,
                            position,
                            read,
                            next,
                            wanted.poll_offset(),
                            &self.store_settings(),
                        ),
                    )
                    .await?;
                let named = unproven
                    .take()
                    .is_none_or(|entry| entry_names_batch(&entry, chunk.as_slice()));
                let taken = if named {
                    take_whole_batches(
                        chunk.as_slice(),
                        segment.size - position,
                        DiskFault::Tiered,
                        wanted,
                        |_, prepare| batches.push(prepare),
                    )
                } else {
                    Err(DiskFault::Tiered)
                };
                // Bytes that are not whole batches may be in the cache, and
                // the next poll asks the store for them again.
                let Some(next_read) =
                    taken.inspect_err(|_| remote.forget_cached(&log, position, read))?
                else {
                    return Ok(());
                };
                position += next_read.consumed;
                len = next_read.length;
            }
        }
        Ok(())
    }

    /// Where the `.log` of the long-term `segment` is.
    const fn long_term_log(&self, segment: &ManifestSegment) -> RemoteRange {
        RemoteRange {
            key: SegmentKey {
                prefix: self.prefix,
                start_offset: segment.start_offset,
                object: SegmentObject::Log,
            },
            keyed_end_offset: Some(segment.end_offset),
            range: 0..segment.size,
        }
    }

    fn local_readahead_target(&self, at: usize) -> Option<NextSegment<'_>> {
        if self.disk_io != DiskIo::Direct || self.cache.is_none() {
            return None;
        }
        let PartitionDirResolution::Resolved(directory) = &self.partition_dir else {
            return None;
        };
        let next = self.segments.get(at)?;
        Some(NextSegment::Local {
            directory,
            start_offset: next.start_offset,
            segment: next.local,
        })
    }

    async fn collect_from_segments(
        &self,
        wanted: &mut Wanted<'_>,
        taken: &mut Vec<LogBatch>,
        with_messages: bool,
    ) -> Result<(), DiskFault> {
        let directory = match &self.partition_dir {
            PartitionDirResolution::Resolved(directory) => directory,
            PartitionDirResolution::NoFiles => return Ok(()),
            PartitionDirResolution::Unresolvable => return Err(DiskFault::Retryable),
        };
        for (at, segment) in self.segments.iter().enumerate() {
            if wanted.is_full() {
                break;
            }
            if !wanted.may_start_in(
                segment.start_offset,
                segment.end_offset,
                segment.max_timestamp,
            ) {
                continue;
            }
            let file = open_segment(directory, segment.start_offset, self.disk_io).await?;
            let next = self.local_readahead_target(at + 1);
            let file = if with_messages {
                LocalFile::new(
                    file,
                    self.cache.clone(),
                    self.prefix,
                    segment.local,
                    self.read_settings.clone(),
                )
            } else {
                LocalFile::uncached(file)
            };
            if !segment.holds_placed {
                let start = local_index_entry(directory, segment, wanted).await;
                if with_messages {
                    walk_whole_segment(&file, segment, start, next, wanted, |header, prepare| {
                        taken.push(LogBatch::Whole { header, prepare });
                    })
                    .await?;
                } else {
                    walk_segment_headers(&file, segment, start, |position, header| {
                        if wanted.is_full() {
                            return Ok(false);
                        }
                        let batch = LogBatch::Stored {
                            header: *header,
                            segment: segment.start_offset,
                            position,
                        };
                        wanted.take(batch, taken, false);
                        Ok(!wanted.is_full())
                    })
                    .await?;
                }
                continue;
            }
            let count = segment.size / PLACED_BATCH_SIZE as u64;
            let (mut index, probes) = wanted
                .first_index(&file, segment.start_offset, count)
                .await?;
            while index < count && !wanted.is_full() {
                let mut batches = PLACED_PER_READ.min(count - index);
                if let Some(probes) = &probes {
                    if index < probes.start {
                        batches = batches.min(probes.start - index);
                    } else if let Some(batch) = probes.get(index) {
                        wanted.take(LogBatch::Placed(batch?), taken, false);
                        index += 1;
                        continue;
                    }
                }
                for (batch, _) in
                    read_placed_records(&file, index, batches, next, wanted.poll_offset()).await?
                {
                    wanted.take(LogBatch::Placed(batch), taken, false);
                }
                index += batches;
            }
        }
        Ok(())
    }

    /// The fresh objects that the placed batches above `floor` name, in the
    /// partition's segments and in its journal. With no floor, those of
    /// every placed batch the partition holds.
    ///
    /// The journal's batches count whether they are committed or not: one
    /// that is not yet committed may still commit.
    pub(crate) async fn fresh_objects_above(
        &self,
        floor: Option<u64>,
    ) -> Result<BTreeSet<u128>, DiskFault> {
        let first = floor.map_or(0, |floor| floor.saturating_add(1));
        let reaches =
            |header: &BatchHeader| header.base_offset + u64::from(header.message_count) > first;
        let mut objects = BTreeSet::new();
        let directory = match &self.partition_dir {
            PartitionDirResolution::Resolved(directory) => Some(directory),
            PartitionDirResolution::NoFiles => None,
            PartitionDirResolution::Unresolvable => return Err(DiskFault::Retryable),
        };
        // A whole batch names no fresh object.
        for segment in self.segments.iter().filter(|segment| segment.holds_placed) {
            if segment.end_offset < first {
                continue;
            }
            let Some(directory) = directory else {
                break;
            };
            let file = LocalFile::uncached(
                open_segment(directory, segment.start_offset, self.disk_io).await?,
            );
            let count = segment.size / PLACED_BATCH_SIZE as u64;
            let mut index = first_reaching(&file, count, first).await?;
            while index < count {
                let batches = PLACED_PER_READ.min(count - index);
                for batch in read_placed(&file, index, batches).await? {
                    if reaches(&batch.header) {
                        let _: bool = objects.insert(batch.placement.object_id);
                    }
                }
                index += batches;
            }
        }
        for entry in &self.resident {
            // An entry that does not decode is no placed batch a poll could
            // read, and the journal refuses it long before this walk.
            let Ok(batch) = decode_prepare_batch_trusted(entry.as_slice()) else {
                return Err(DiskFault::Unreadable);
            };
            if let Some(placement) = batch.placement
                && reaches(&batch.header)
            {
                let _: bool = objects.insert(placement.object_id);
            }
        }
        Ok(objects)
    }

    /// The proof rows of the committed placed batches from `from` to
    /// `up_to`, the last committed offset, from the segments and the
    /// journal, without their messages.
    ///
    /// The newest committed placement claims every batch below its
    /// `proven_below` proven, so the read starts there when that is past
    /// `from`, and reads the placed records of the tail that may lack a
    /// stored proof rather than every one above the floor.
    pub(crate) async fn proof_rows(
        &self,
        from: u64,
        up_to: u64,
    ) -> Result<WalkedProofs, DiskFault> {
        let claim = self.newest_claim(up_to).await?;
        let start = from.max(claim);
        let mut walked = WalkedProofs::starting_at(start, up_to, claim);
        let directory = match &self.partition_dir {
            PartitionDirResolution::Resolved(directory) => Some(directory),
            PartitionDirResolution::NoFiles => None,
            PartitionDirResolution::Unresolvable => return Err(DiskFault::Retryable),
        };
        let segments = self
            .segments
            .iter()
            .filter(|segment| segment.end_offset >= start && segment.start_offset <= up_to);
        for segment in segments {
            let Some(directory) = directory else {
                break;
            };
            let file = LocalFile::uncached(
                open_segment(directory, segment.start_offset, self.disk_io).await?,
            );
            if !segment.holds_placed {
                let from_start = Wanted::reading_from(start, up_to);
                let first_entry = local_index_entry(directory, segment, &from_start).await;
                walk_segment_headers(&file, segment, first_entry, |_, header| {
                    walked.pass(header);
                    Ok(header.base_offset <= up_to)
                })
                .await?;
                continue;
            }
            let count = segment.size / PLACED_BATCH_SIZE as u64;
            let mut index = first_reaching(&file, count, start).await?;
            while index < count {
                let batches = PLACED_PER_READ.min(count - index);
                for (batch, checksum) in
                    read_placed_records(&file, index, batches, None, None).await?
                {
                    walked.take(&batch, checksum);
                }
                index += batches;
            }
        }
        for entry in &self.resident {
            let Ok(batch) = decode_prepare_batch_trusted(entry.as_slice()) else {
                return Err(DiskFault::Unreadable);
            };
            match batch.placement {
                Some(placement) => walked.take(
                    &PlacedBatch::new(batch.header, placement),
                    batch.body_checksum,
                ),
                None => walked.pass(&batch.header),
            }
        }
        if walked.broken {
            return Err(DiskFault::Unreadable);
        }
        Ok(walked)
    }

    /// The `proven_below` of the newest placed batch at or below `up_to`,
    /// zero when there is none.
    async fn newest_claim(&self, up_to: u64) -> Result<u64, DiskFault> {
        for entry in self.resident.iter().rev() {
            if let Ok(batch) = decode_prepare_batch_trusted(entry.as_slice())
                && let Some(placement) = batch.placement
                && batch.header.base_offset <= up_to
            {
                return Ok(placement.proven_below);
            }
        }
        let PartitionDirResolution::Resolved(directory) = &self.partition_dir else {
            return Ok(0);
        };
        let newest = self.segments.iter().rev().find(|segment| {
            segment.holds_placed && segment.start_offset <= up_to && segment.size > 0
        });
        let Some(segment) = newest else {
            return Ok(0);
        };
        let file =
            LocalFile::uncached(open_segment(directory, segment.start_offset, self.disk_io).await?);
        let count = segment.size / PLACED_BATCH_SIZE as u64;
        let last = read_placed(&file, count.saturating_sub(1), 1).await?;
        Ok(last
            .first()
            .filter(|batch| batch.header.base_offset <= up_to)
            .map_or(0, |batch| batch.placement.proven_below))
    }

    /// Add to `counted` the batches of the segments in `directory`.
    async fn count_in_segments(
        &self,
        directory: &str,
        counted: &mut CountedBatches,
    ) -> Result<(), DiskFault> {
        let (from, up_to) = (counted.next_offset, counted.up_to);
        let start = Wanted::reading_from(from, up_to);
        let segments = self
            .segments
            .iter()
            .filter(|segment| segment.end_offset >= from && segment.start_offset <= up_to);
        for segment in segments {
            let file = LocalFile::uncached(
                open_segment(directory, segment.start_offset, self.disk_io).await?,
            );
            if !segment.holds_placed {
                let entry = local_index_entry(directory, segment, &start).await;
                walk_segment_headers(&file, segment, entry, |_, header| {
                    counted.take(header);
                    Ok(header.base_offset <= up_to)
                })
                .await?;
                continue;
            }
            let count = segment.size / PLACED_BATCH_SIZE as u64;
            let (mut index, _) = start
                .first_index(&file, segment.start_offset, count)
                .await?;
            while index < count {
                let batches = PLACED_PER_READ.min(count - index);
                for batch in read_placed(&file, index, batches).await? {
                    counted.take(&batch.header);
                }
                index += batches;
            }
        }
        Ok(())
    }

    /// Fetch the blobs of `run`, batches of one fresh object, so the batches
    /// that follow each other in it cost one read of the store and not one
    /// each. A batch alone in its object is left to [`Self::assemble`], which
    /// reads it the same way.
    async fn fetch_blobs(&self, run: &[PlacedBatch]) -> Result<FreshReads, DiskFault> {
        let (Some(remote), [first, _, ..]) = (self.remote.as_deref(), run) else {
            return Ok(FreshReads::default());
        };
        let blobs = run.iter().filter_map(|placed| {
            let placement = placed.placement;
            let end = placement.position.checked_add(placement.length)?;
            Some(placement.position..end)
        });
        self.wait(
            remote,
            remote.fetch_fresh(
                first.placement.object_id,
                blobs,
                self.prefix,
                &self.store_settings(),
            ),
        )
        .await
    }

    /// Put the whole batch of `placed` into `pack`: its header with the batch
    /// checksum it has over its messages, and the messages its placement
    /// names, out of `fetched` when they are there.
    async fn assemble(
        &self,
        placed: &PlacedBatch,
        fetched: &FreshReads,
        pack: &mut PreparePack,
    ) -> Result<(), DiskFault> {
        // A shard that has not connected its store yet cannot read the
        // messages now, and can once it has.
        let remote = self.remote.as_deref().ok_or(DiskFault::Retryable)?;
        let placement = placed.placement;
        let end = placement
            .position
            .checked_add(placement.length)
            .ok_or(DiskFault::Unreadable)?;
        let range = placement.position..end;
        let blob = if let Some(blob) = fetched.get(placement.object_id, &range) {
            blob
        } else {
            self.wait(
                remote,
                remote.read_fresh(
                    placement.object_id,
                    range,
                    self.prefix,
                    &self.store_settings(),
                ),
            )
            .await?
        };
        pack.push(&whole_header(placed, &blob)?, &blob)
    }

    /// One wait on the object store `remote`, which ends at the poll's
    /// deadline.
    ///
    /// A read that this shard answers from memory is ready at once, and most
    /// reads at the tail are. It takes no timer.
    async fn wait<T>(
        &self,
        remote: &RemoteSegments,
        read: impl Future<Output = Result<T, DiskFault>>,
    ) -> Result<T, DiskFault> {
        let mut read = std::pin::pin!(read);
        if let Poll::Ready(read) = futures::poll!(read.as_mut()) {
            return read;
        }
        let runtime = remote.runtime();
        let now = runtime.now();
        match self.deadline {
            None => read.await,
            Some(deadline) if deadline <= now => Err(DiskFault::Retryable),
            Some(deadline) => runtime
                .timeout(deadline - now, read)
                .await
                .unwrap_or(Err(DiskFault::Retryable)),
        }
    }
}

/// One read of a rewrite: the batches of `placed` it covers, and where
/// their messages are.
struct BlobRead {
    batches: Range<usize>,
    object_id: u128,
    range: Range<u64>,
    /// The bytes at `range` in the pieces the cache keeps them in, when
    /// this shard held them as the read was planned.
    cached: Option<Vec<Bytes>>,
}

impl BlobRead {
    /// The batches the read covers, where its bytes start in the object,
    /// and the bytes, in pieces to put back together.
    async fn fetch(
        self,
        remote: &RemoteSegments,
    ) -> Result<(Range<usize>, u64, Vec<Bytes>), DiskFault> {
        let pieces = match self.cached {
            Some(pieces) => pieces,
            None => vec![
                remote
                    .read_fresh_from_store(self.object_id, self.range.clone())
                    .await?,
            ],
        };
        Ok((self.batches, self.range.start, pieces))
    }
}

/// The reads that cover `placed` in order, planned as they are asked for.
struct BlobReads<'a> {
    remote: &'a RemoteSegments,
    placed: &'a [PlacedBatch],
    next: usize,
}

impl BlobReads<'_> {
    /// Where the messages of the batch at `index` are, and the messages
    /// when this shard holds them. `None` past the last batch, and for a
    /// placement that names no range.
    fn blob(&self, index: usize) -> Option<(u128, Range<u64>, Option<Vec<Bytes>>)> {
        let placement = self.placed.get(index)?.placement;
        let range = placement.position..placement.position.checked_add(placement.length)?;
        let cached = if range.is_empty() {
            Some(Vec::new())
        } else {
            self.remote.cached_fresh(placement.object_id, &range)
        };
        Some((placement.object_id, range, cached))
    }
}

impl Iterator for BlobReads<'_> {
    type Item = BlobRead;

    fn next(&mut self) -> Option<BlobRead> {
        let first = self.next;
        let placement = self.placed.get(first)?.placement;
        // A placement that names no range reads as an empty one, which the
        // batch then fails to match.
        let (object_id, mut range, cached) =
            self.blob(first)
                .unwrap_or((placement.object_id, 0..0, Some(Vec::new())));
        self.next += 1;
        if cached.is_none() {
            while let Some((next_object, next, next_cached)) = self.blob(self.next) {
                let close = next
                    .start
                    .checked_sub(range.end)
                    .is_some_and(|gap| gap <= FRESH_READ_GAP_BYTES);
                let follows = next_object == object_id
                    && close
                    && next.end - range.start <= FRESH_READ_BYTES_MAX;
                if !follows || next_cached.is_some() {
                    break;
                }
                range.end = next.end;
                self.next += 1;
            }
        }
        Some(BlobRead {
            batches: first..self.next,
            object_id,
            range,
            cached,
        })
    }
}

/// The header of the whole batch of `placed`, whose messages are `blob`:
/// the one it has, with the batch checksum over the messages.
fn whole_header(placed: &PlacedBatch, blob: &[u8]) -> Result<BatchHeader, DiskFault> {
    let mut whole = WholeBatch::new(placed, blob);
    let _: usize = whole.take(blob.len());
    whole.header()
}

/// The messages of a placed batch checked against the placement that names
/// them, and summed for the header of the whole batch, a stretch at a time.
///
/// This is the one place that checks the messages of a placed batch
/// against what its producer sent, so every read of one goes through it.
struct WholeBatch<'a> {
    placed: &'a PlacedBatch,
    blob: &'a [u8],
    /// The bytes at the start of `blob` taken so far.
    taken: usize,
    placement: BlobChecksum,
    batch: BatchChecksum<'a>,
}

impl<'a> WholeBatch<'a> {
    fn new(placed: &'a PlacedBatch, blob: &'a [u8]) -> Self {
        Self {
            placed,
            blob,
            taken: 0,
            placement: BlobChecksum::default(),
            batch: BatchChecksum::new(&placed.header, blob),
        }
    }

    /// Take up to `len` more bytes of the messages. Returns how many it
    /// took, none once it took them all.
    fn take(&mut self, len: usize) -> usize {
        let end = self.blob.len().min(self.taken.saturating_add(len));
        self.placement.update(&self.blob[self.taken..end]);
        self.batch.take_until(end);
        let took = end - self.taken;
        self.taken = end;
        took
    }

    /// The header of the whole batch, once every byte of the messages was
    /// taken and they are the ones the placement names.
    fn header(&self) -> Result<BatchHeader, DiskFault> {
        let placement = self.placed.placement;
        if self.taken != self.blob.len()
            || self.blob.len() as u64 != placement.length
            || self.placement.finish() != placement.blob_checksum
        {
            return Err(DiskFault::Tiered);
        }
        let mut header = self.placed.header;
        header.batch_checksum = self.batch.finish();
        Ok(header)
    }
}

/// `pieces` back to back, copied a stride of `share` at a time: the blocks
/// of the cache that one read covers can add up to megabytes.
async fn joined(mut pieces: Vec<Bytes>, share: &mut RewriteShare) -> Bytes {
    if pieces.len() == 1 {
        return pieces.pop().unwrap_or_default();
    }
    let mut joined = BytesMut::with_capacity(pieces.iter().map(Bytes::len).sum());
    for piece in &pieces {
        share
            .copy_in_strides(piece, |part| joined.extend_from_slice(part))
            .await;
    }
    joined.freeze()
}

/// The prepares of the batches that a read puts back together, in one
/// allocation.
///
/// An allocation has the alignment of a disk page. With one for each batch, a
/// read of small batches would spend most of its bytes on that.
struct PreparePack {
    bytes: Owned<MESSAGE_ALIGN>,
    /// Where each prepare is in `bytes`.
    prepares: Vec<Range<usize>>,
    used: usize,
}

impl PreparePack {
    /// A pack for batches whose [`prepare_stride`]s add up to `bytes`.
    fn with_room(bytes: usize) -> Self {
        Self {
            bytes: Owned::zeroed(bytes),
            prepares: Vec::new(),
            used: 0,
        }
    }

    /// Add the prepare a partition of whole batches would hold for the batch
    /// of `header` and `blob`, which is what the selection of messages reads.
    fn push(&mut self, header: &BatchHeader, blob: &[u8]) -> Result<(), DiskFault> {
        let total = PREPARE_HEADER_SIZE + BATCH_HEADER_SIZE + blob.len();
        let at = self.used..self.used + total;
        let bytes = self
            .bytes
            .as_mut_slice()
            .get_mut(at.clone())
            .ok_or(DiskFault::Unreadable)?;
        header
            .encode_into(&mut bytes[PREPARE_HEADER_SIZE..PREPARE_HEADER_SIZE + BATCH_HEADER_SIZE]);
        bytes[PREPARE_HEADER_SIZE + BATCH_HEADER_SIZE..].copy_from_slice(blob);
        let prepare_header =
            bytemuck::checked::from_bytes_mut::<PrepareHeader>(&mut bytes[..PREPARE_HEADER_SIZE]);
        prepare_header.command = Command::Prepare;
        prepare_header.operation = Operation::SendMessages;
        prepare_header.size = u32::try_from(total).map_err(|_| DiskFault::Unreadable)?;
        self.used += prepare_stride(BATCH_HEADER_SIZE + blob.len());
        self.prepares.push(at);
        Ok(())
    }

    fn into_prepares(self) -> impl Iterator<Item = Frozen<MESSAGE_ALIGN>> {
        let bytes = Frozen::from(self.bytes);
        self.prepares.into_iter().map(move |at| bytes.slice(at))
    }
}

/// Bytes that the prepare of a batch of `encoded` bytes, its header and its
/// messages, takes in a [`PreparePack`]: its own, up to where the header of
/// the next prepare can start.
fn prepare_stride(encoded: usize) -> usize {
    PREPARE_HEADER_SIZE
        .saturating_add(encoded)
        .checked_next_multiple_of(align_of::<PrepareHeader>())
        .unwrap_or(usize::MAX)
}

/// Bytes of the buffer of a [`PreparePack`] of `packed` bytes, without the
/// small control block that counts its views.
fn pack_bytes(packed: usize) -> usize {
    packed
        .checked_next_multiple_of(MESSAGE_ALIGN)
        .unwrap_or(usize::MAX)
}

/// Bytes of the buffer of a [`PreparePack`] of `batches` batches of `encoded`
/// bytes each.
#[cfg(test)]
pub fn pack_of(batches: usize, encoded: usize) -> usize {
    pack_bytes(batches * prepare_stride(encoded))
}

/// Bytes of the allocation that holds a batch of `encoded` bytes, its header
/// and its messages, alone.
pub fn prepare_allocation(encoded: usize) -> usize {
    Frozen::<MESSAGE_ALIGN>::allocation_size(PREPARE_HEADER_SIZE.saturating_add(encoded))
        .unwrap_or(usize::MAX)
}

/// Bytes that a [`PreparePack`] of `packed` bytes takes of a byte permit, with
/// the control block.
fn pack_charge(packed: usize) -> usize {
    if packed == 0 {
        return 0;
    }
    Frozen::<MESSAGE_ALIGN>::allocation_size(packed).unwrap_or(usize::MAX)
}

struct NextRead {
    consumed: u64,
    length: u64,
}

/// Walk the whole batches at the start of `chunk`, which starts at a batch,
/// and hand `take` the prepares of the ones the poll wants, all in one
/// [`PreparePack`]. Each one passes its checksums. `None` once the poll is
/// full, also when a limit turns away a batch wider than the chunk.
fn take_whole_batches(
    chunk: &[u8],
    remaining: u64,
    invalid: DiskFault,
    wanted: &mut Wanted<'_>,
    mut take: impl FnMut(BatchHeader, Frozen<MESSAGE_ALIGN>),
) -> Result<Option<NextRead>, DiskFault> {
    let mut admitted = Vec::new();
    wanted.close_pack();
    let next = walk_whole_chunk(chunk, remaining, invalid, |bytes| {
        let batch = decode_batch_slice(bytes).map_err(|_| invalid)?;
        if wanted.admit(&batch.header, Held::Packed(bytes.len())) {
            admitted.push((batch.header, &bytes[BATCH_HEADER_SIZE..]));
        }
        Ok(!wanted.is_full())
    })?;
    let mut pack = PreparePack::with_room(wanted.packed_bytes);
    wanted.close_pack();
    for (header, blob) in &admitted {
        pack.push(header, blob)?;
    }
    for ((header, _), prepare) in admitted.into_iter().zip(pack.into_prepares()) {
        take(header, prepare);
    }
    Ok(next.filter(|next| next.consumed > 0 || !wanted.turns_away_stored(next.length)))
}

/// Visit whole batches up to a split batch or the end of the selection.
fn walk_whole_chunk<'a>(
    chunk: &'a [u8],
    remaining: u64,
    invalid: DiskFault,
    mut visit: impl FnMut(&'a [u8]) -> Result<bool, DiskFault>,
) -> Result<Option<NextRead>, DiskFault> {
    let mut at = 0;
    while chunk.len() - at >= BATCH_HEADER_SIZE {
        let rest = &chunk[at..];
        let header = BatchHeader::decode(rest).map_err(|_| invalid)?;
        let total = usize::try_from(header.batch_length).map_err(|_| invalid)?;
        if total < BATCH_HEADER_SIZE {
            return Err(invalid);
        }
        if total > rest.len() {
            if at == 0 {
                if header.batch_length > remaining {
                    return Err(invalid);
                }
                return Ok(Some(NextRead {
                    consumed: 0,
                    length: header.batch_length,
                }));
            }
            break;
        }
        if !visit(&rest[..total])? {
            return Ok(None);
        }
        at += total;
    }
    if at == 0 {
        // A tail shorter than a batch header is no batch.
        return Err(invalid);
    }
    Ok(Some(NextRead {
        consumed: at as u64,
        length: LONG_TERM_READ_BYTES,
    }))
}

/// How a read holds a batch that it takes.
#[derive(Clone, Copy)]
enum Held {
    /// In the pack of the batches taken last, as this many bytes with its
    /// header and its messages.
    Packed(usize),
    /// In an allocation of its own, which adds this many bytes.
    Apart(usize),
}

/// What a poll still needs: where its first message is, and how many
/// messages and bytes it may take.
struct Wanted<'a> {
    query: MessageLookup,
    /// The offset after the last batch taken, so a batch that two sources
    /// hold is taken once.
    next_offset: u64,
    messages: u64,
    /// Bytes of the batches taken, as a reply counts them.
    selected_bytes: usize,
    max_selected_bytes: usize,
    /// Bytes of the allocations that hold the batches taken, without the open
    /// [`PreparePack`].
    held_bytes: usize,
    /// Bytes that the batches taken last fill of the pack they share.
    packed_bytes: usize,
    max_bytes: usize,
    /// Pays for the packs of an immediate poll before they exist.
    permit: Option<&'a mut BytePermit>,
    /// A byte limit turned away a batch the poll would have taken. Nothing
    /// is taken after it, or the poll would skip its messages.
    limited: bool,
    /// See [`PlacedReadPlan::first_batch_limit`].
    first_batch_limit: Option<usize>,
    /// [`Self::first_batch_limit`] turned away the batch that `limited` is
    /// about.
    refused_first_batch: bool,
    /// Bytes of the widest batch taken, as its header counts them.
    widest: usize,
}

impl Wanted<'_> {
    const fn new(query: MessageLookup, max_bytes: usize, max_selected_bytes: usize) -> Self {
        Self {
            query,
            next_offset: 0,
            messages: 0,
            selected_bytes: 0,
            max_selected_bytes,
            held_bytes: 0,
            packed_bytes: 0,
            max_bytes,
            permit: None,
            limited: false,
            first_batch_limit: None,
            refused_first_batch: false,
            widest: 0,
        }
    }

    /// A walk of every batch from `offset` to `ceiling`, with no limit.
    const fn reading_from(offset: u64, ceiling: u64) -> Self {
        Self::new(
            MessageLookup::Offset {
                offset,
                count: u32::MAX,
                ceiling,
            },
            usize::MAX,
            usize::MAX,
        )
    }

    fn is_full(&self) -> bool {
        self.limited || self.messages >= u64::from(self.query.count())
    }

    /// The offset the poll reads next, when it knows one. A consumer's next
    /// poll can read some of the same bytes again, and its later offset
    /// tells it apart from another poll of the same messages.
    const fn poll_offset(&self) -> Option<u64> {
        if self.messages > 0 {
            return Some(self.next_offset);
        }
        match self.query {
            MessageLookup::Offset { offset, .. } => Some(offset),
            MessageLookup::Timestamp { .. } => None,
        }
    }

    /// Whether taking a batch, after which the read holds `held` bytes, would
    /// pass a byte limit. Never before a batch counted a message of the poll.
    const fn over_limit(&self, held: usize) -> bool {
        self.messages > 0
            && (self.selected_bytes >= self.max_selected_bytes || held > self.max_bytes)
    }

    /// The batches taken next go into a pack of their own.
    fn close_pack(&mut self) {
        self.held_bytes = self
            .held_bytes
            .saturating_add(pack_bytes(self.packed_bytes));
        self.packed_bytes = 0;
    }

    /// Whether a limit turns away a batch `held` so, which then ends the read.
    /// The limit of the first batch covers the batches held ahead of it too,
    /// which counted no message yet.
    fn turns_away(&mut self, held: Held) -> bool {
        let (apart, packed) = self.holding(held);
        let total = apart.saturating_add(pack_bytes(packed));
        self.refused_first_batch =
            self.messages == 0 && self.first_batch_limit.is_some_and(|limit| total > limit);
        self.limited |= self.refused_first_batch || self.over_limit(total);
        self.limited
    }

    /// [`Self::held_bytes`] and [`Self::packed_bytes`] with a batch `held` so.
    fn holding(&self, held: Held) -> (usize, usize) {
        match held {
            Held::Packed(encoded) => (
                self.held_bytes,
                self.packed_bytes.saturating_add(prepare_stride(encoded)),
            ),
            Held::Apart(bytes) => (self.held_bytes.saturating_add(bytes), self.packed_bytes),
        }
    }

    /// Whether the permit, if there is one, pays for a batch `held` so. The
    /// first batch that counts a message may exceed it while nothing else
    /// holds its budget.
    fn charge(&mut self, held: Held) -> bool {
        let packed = self.packed_bytes;
        let (_, packed_with) = self.holding(held);
        let Some(permit) = self.permit.as_deref_mut() else {
            return true;
        };
        let added = match held {
            Held::Packed(encoded)
                if PREPARE_HEADER_SIZE.saturating_add(encoded)
                    > journal::partition_journal::PREPARE_BYTES_MAX =>
            {
                return false;
            }
            Held::Packed(_) => pack_charge(packed_with) - pack_charge(packed),
            Held::Apart(bytes) => bytes,
        };
        permit.try_grow(added, self.messages == 0)
    }

    /// [`Self::turns_away`] of a batch of `stored` bytes wider than a chunk,
    /// asked before the read fetches the rest of it.
    fn turns_away_stored(&mut self, stored: u64) -> bool {
        self.turns_away(Held::Packed(usize::try_from(stored).unwrap_or(usize::MAX)))
    }

    const fn check_first_batch(&self) -> Result<(), DiskFault> {
        if self.refused_first_batch {
            return Err(DiskFault::FirstBatchOverLimit);
        }
        Ok(())
    }

    /// Whether the batches taken so far reach past `offset`.
    const fn is_past(&self, offset: u64) -> bool {
        self.next_offset > offset
    }

    /// Take no batch that starts at or below `offset` from here on.
    fn skip_through(&mut self, offset: u64) {
        self.next_offset = self.next_offset.max(offset.saturating_add(1));
    }

    /// Whether the first message of the poll can be in a segment of these
    /// bounds or before it, so the walk has to look into it.
    const fn may_start_in(&self, start_offset: u64, end_offset: u64, max_timestamp: u64) -> bool {
        match self.query {
            MessageLookup::Offset {
                offset, ceiling, ..
            } => end_offset >= offset && start_offset <= ceiling,
            MessageLookup::Timestamp {
                timestamp,
                first_offset,
                ceiling,
                ..
            } => {
                max_timestamp >= timestamp && end_offset >= first_offset && start_offset <= ceiling
            }
        }
    }

    /// Whether the batch of `header` holds a message at or after the poll's
    /// start.
    const fn reaches(&self, header: &BatchHeader) -> bool {
        match self.query {
            MessageLookup::Offset { offset, .. } => {
                header.base_offset + header.message_count as u64 > offset
            }
            // A batch's messages are stamped from its base on, so one stamped
            // before the poll's start can still hold a message after it.
            MessageLookup::Timestamp { first_offset, .. } => {
                header.base_offset + header.message_count as u64 > first_offset
            }
        }
    }

    /// Take `batch` when the poll has not passed it and may still use it.
    fn take(&mut self, batch: LogBatch, taken: &mut Vec<LogBatch>, resident: bool) {
        // A whole resident batch shares the charged snapshot. A placement
        // still needs its own bytes when the fetched messages are assembled.
        let held = if resident && self.permit.is_some() && matches!(batch, LogBatch::Whole { .. }) {
            Held::Apart(0)
        } else {
            Held::Packed(batch.encoded_len())
        };
        if self.admit(batch.header(), held) {
            taken.push(batch);
        }
    }

    /// Count the batch of `header`, which the read holds as `held`,
    /// towards what the poll takes, when the poll has not passed it and may
    /// still use it. Returns whether it did.
    fn admit(&mut self, header: &BatchHeader, held: Held) -> bool {
        if self.is_full()
            || header.base_offset < self.next_offset
            || header.base_offset > self.query.ceiling()
            || !self.reaches(header)
        {
            return false;
        }
        let messages = self.counted_messages(header);
        if self.permit.is_some() && messages == 0 {
            return false;
        }
        if self.turns_away(held) || !self.charge(held) {
            self.limited = true;
            return false;
        }
        if let Held::Packed(encoded) = held {
            self.widest = self.widest.max(encoded);
        }
        (self.held_bytes, self.packed_bytes) = self.holding(held);
        self.next_offset = header.base_offset + u64::from(header.message_count);
        self.messages += messages;
        self.selected_bytes = self
            .selected_bytes
            .saturating_add(usize::try_from(header.batch_length).unwrap_or(usize::MAX));
        true
    }

    /// Messages of the batch of `header` that an offset poll counts: those
    /// from its start on. A timestamp poll cannot tell before it reads them,
    /// so it counts none of a batch stamped before its start.
    fn counted_messages(&self, header: &BatchHeader) -> u64 {
        match self.query {
            MessageLookup::Offset { offset, .. } => {
                let end = header.base_offset + u64::from(header.message_count);
                end - offset.max(header.base_offset)
            }
            MessageLookup::Timestamp {
                timestamp,
                first_offset,
                ..
            } if header.base_timestamp >= timestamp => {
                let end = header.base_offset + u64::from(header.message_count);
                end.saturating_sub(first_offset.max(header.base_offset))
            }
            MessageLookup::Timestamp { .. } => 0,
        }
    }

    /// The index of the first of `count` placed batches in `file` that the
    /// walk reads and any uncached tail records read to find it.
    async fn first_index(
        &self,
        file: &LocalFile,
        start_offset: u64,
        count: u64,
    ) -> Result<(u64, Option<PlacedProbes>), DiskFault> {
        if matches!(self.query, MessageLookup::Offset { offset, .. } if offset <= start_offset) {
            return Ok((0, None));
        }
        let (mut low, mut high) = (0, count);
        let tail = file
            .active_tail_start()
            .map(|position| position.div_ceil(PLACED_BATCH_SIZE as u64));
        let mut probes = None;
        while low < high {
            let middle = low + (high - low) / 2;
            // The cache bypasses the mutable tail. Fetch the remaining
            // probes together once they fit in an ordinary placed read.
            if probes.is_none()
                && let Some(start) = tail.map(|tail| tail.max(low))
                && middle >= start
                && high - start <= PLACED_PER_READ
            {
                let position = start * PLACED_BATCH_SIZE as u64;
                let len = usize::try_from(high - start).map_err(|_| DiskFault::Unreadable)?
                    * PLACED_BATCH_SIZE;
                probes = Some(PlacedProbes {
                    start,
                    bytes: file.read_range(position, len).await?,
                });
            }
            let batch = match probes.as_ref().and_then(|held| held.get(middle)) {
                Some(batch) => batch?,
                None => read_placed(file, middle, 1)
                    .await?
                    .pop()
                    .ok_or(DiskFault::Unreadable)?,
            };
            let before = match self.query {
                MessageLookup::Offset { offset, .. } => batch.header.base_offset <= offset,
                MessageLookup::Timestamp { timestamp, .. } => {
                    batch.header.base_timestamp < timestamp
                }
            };
            if before {
                low = middle + 1;
            } else {
                high = middle;
            }
        }
        Ok((low.saturating_sub(1), probes))
    }

    /// The entry of the index of a segment of `size` bytes that the walk
    /// starts from: the last one at or before the poll's start. `None`, for
    /// the start of the segment, when the index says nothing.
    ///
    /// The index can be damaged after it was written, so the walk proves the
    /// entry against the batch at its position before it takes anything. An
    /// entry that names a later batch would skip messages the poll asked
    /// for, and an auto-commit past them.
    fn first_entry(&self, index: &[u8], size: u64) -> Option<IggyIndex> {
        let entries = index.as_chunks::<IGGY_INDEX_SIZE>().0;
        let field = |entry: &[u8; IGGY_INDEX_SIZE], slot: usize| {
            let mut bytes = [0; size_of::<u64>()];
            let at = slot * size_of::<u64>();
            bytes.copy_from_slice(&entry[at..at + size_of::<u64>()]);
            u64::from_le_bytes(bytes)
        };
        let before = entries.partition_point(|entry| match self.query {
            MessageLookup::Offset { offset, .. } => field(entry, 0) <= offset,
            MessageLookup::Timestamp { timestamp, .. } => field(entry, 1) < timestamp,
        });
        let last = &entries[before.checked_sub(1)?];
        Some(IggyIndex::new(
            field(last, 0),
            field(last, 1),
            field(last, 2),
        ))
        .filter(|entry| entry.position < size)
    }
}

struct PlacedProbes {
    start: u64,
    bytes: Frozen<MESSAGE_ALIGN>,
}

impl PlacedProbes {
    fn get(&self, index: u64) -> Option<Result<PlacedBatch, DiskFault>> {
        let at = usize::try_from(index.checked_sub(self.start)?).ok()?;
        let (records, _) = self.bytes.as_chunks::<PLACED_BATCH_SIZE>();
        Some(PlacedBatch::decode(records.get(at)?).map_err(|_| DiskFault::Unreadable))
    }
}

/// The index of the first of `count` placed batches in `file` that holds an
/// offset at or after `first`, or `count` when none does.
async fn first_reaching(file: &LocalFile, count: u64, first: u64) -> Result<u64, DiskFault> {
    let (mut low, mut high) = (0, count);
    while low < high {
        let middle = low + (high - low) / 2;
        let Some(batch) = read_placed(file, middle, 1).await?.pop() else {
            return Err(DiskFault::Unreadable);
        };
        if batch.header.base_offset + u64::from(batch.header.message_count) > first {
            high = middle;
        } else {
            low = middle + 1;
        }
    }
    Ok(low)
}

/// The bytes of the batches a count of [`PlacedReadPlan::batch_bytes`] took
/// so far.
struct CountedBatches {
    /// The offset after the last batch counted, so a batch that two sources
    /// hold counts once.
    next_offset: u64,
    up_to: u64,
    bytes: u64,
}

impl CountedBatches {
    fn take(&mut self, header: &BatchHeader) {
        if header.base_offset < self.next_offset || header.base_offset > self.up_to {
            return;
        }
        self.bytes = self.bytes.saturating_add(header.batch_length);
        self.next_offset = header
            .base_offset
            .saturating_add(u64::from(header.message_count.max(1)));
    }
}

/// The proof rows a walk of [`PlacedReadPlan::proof_rows`] found: one per
/// committed placed batch from [`Self::from`] to the last committed offset,
/// contiguous.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WalkedProofs {
    /// Where the rows start.
    pub(crate) from: u64,
    up_to: u64,
    /// One past the last offset of the last row, or `from` without a row.
    pub(crate) end: u64,
    pub(crate) rows: Vec<FreshProofRow>,
    /// The highest `proven_below` among the placements read.
    pub(crate) highest_claim: u64,
    /// A batch did not follow the one before it.
    broken: bool,
    /// A batch of either shape was taken.
    walked_any: bool,
}

impl WalkedProofs {
    /// What a walk that found `rows`, contiguous, would hand back.
    #[cfg(test)]
    pub(crate) fn of(rows: Vec<FreshProofRow>, highest_claim: u64) -> Self {
        let mut walked = Self::starting_at(0, u64::MAX, highest_claim);
        for row in rows {
            walked.from = if walked.rows.is_empty() {
                row.base_offset
            } else {
                walked.from
            };
            walked.end = row.base_offset + u64::from(row.message_count);
            walked.rows.push(row);
        }
        walked
    }

    const fn starting_at(from: u64, up_to: u64, claim: u64) -> Self {
        Self {
            from,
            up_to,
            end: from,
            rows: Vec::new(),
            highest_claim: claim,
            broken: false,
            walked_any: false,
        }
    }

    /// Whether the batch of `header` is the next one the walk takes, and
    /// note it as taken. A batch that does not follow breaks the walk.
    fn follows(&mut self, header: &BatchHeader) -> bool {
        if header.base_offset < self.end || header.base_offset > self.up_to {
            return false;
        }
        if !self.walked_any {
            self.from = header.base_offset;
        } else if header.base_offset != self.end {
            self.broken = true;
            return false;
        }
        self.walked_any = true;
        self.end = header
            .base_offset
            .saturating_add(u64::from(header.message_count));
        true
    }

    /// Pass the whole batch of `header`, which needs no proof row.
    fn pass(&mut self, header: &BatchHeader) {
        let _: bool = self.follows(header);
    }

    /// Take `batch`, whose placed record carries `checksum`, when it is in
    /// the walk's range and not taken already from another source.
    fn take(&mut self, batch: &PlacedBatch, checksum: u64) {
        let header = &batch.header;
        if !self.follows(header) {
            return;
        }
        self.highest_claim = self.highest_claim.max(batch.placement.proven_below);
        self.rows.push(FreshProofRow {
            object_id: FreshObjectId::from_raw(batch.placement.object_id),
            position: batch.placement.position,
            base_offset: header.base_offset,
            base_timestamp: header.base_timestamp,
            message_count: header.message_count,
            placed_checksum: checksum,
        });
    }
}

/// Hand `take` the header of a whole batch and then its `messages`, a stride
/// of `share` at a time.
async fn hand_over(
    header: &BatchHeader,
    mut messages: &[u8],
    take: &mut impl FnMut(BatchPiece<'_>),
    share: &mut RewriteShare,
) {
    take(BatchPiece::Header(header));
    share.took(BATCH_HEADER_SIZE);
    loop {
        let room = share.room().await;
        if messages.is_empty() {
            break;
        }
        let (piece, rest) = messages.split_at(messages.len().min(room));
        take(BatchPiece::Messages(piece));
        share.took(piece.len());
        messages = rest;
    }
}

/// [`hand_over`] for the bytes of a whole batch, once they pass their
/// checksums. The messages are checked a stride of `share` at a time: a
/// batch can hold far more than one stride.
async fn hand_over_whole(
    bytes: &[u8],
    take: &mut impl FnMut(BatchPiece<'_>),
    share: &mut RewriteShare,
) -> Result<(), DiskFault> {
    let header = BatchHeader::decode(bytes).map_err(|_| DiskFault::Unreadable)?;
    let blob = header
        .blob_len()
        .ok()
        .and_then(|len| bytes.get(BATCH_HEADER_SIZE..BATCH_HEADER_SIZE.checked_add(len)?))
        .ok_or(DiskFault::Unreadable)?;
    verify_whole(&header, blob, share).await?;
    hand_over(&header, blob, take, share).await;
    Ok(())
}

pub async fn verify_whole(
    header: &BatchHeader,
    blob: &[u8],
    share: &mut RewriteShare,
) -> Result<(), DiskFault> {
    let mut verifier = BatchVerifier::new(header, blob);
    let mut checked = 0;
    while checked < blob.len() {
        let end = checked.saturating_add(share.room().await).min(blob.len());
        verifier
            .verify_until(end)
            .map_err(|_| DiskFault::Unreadable)?;
        share.took(end - checked);
        checked = end;
    }
    if verifier.finish() != Ok(header.batch_checksum) {
        return Err(DiskFault::Unreadable);
    }
    Ok(())
}

/// The entry of the `.index` of the local `segment` in `directory` that a
/// walk for `wanted` starts from: the last one before where the poll starts,
/// as [`Wanted::first_entry`] picks it. `None`, for the segment's first
/// batch, when the poll starts at or before the segment, or when the index
/// cannot be read.
///
/// A lower-bound search that reads one entry per probe, so a segment of
/// many small batches costs a few reads rather than its whole index. Only
/// the first segment a walk reads starts inside it: once the walk took a
/// batch, it goes on from the offset after it.
async fn local_index_entry(
    directory: &str,
    segment: &PlacedSegment,
    wanted: &Wanted<'_>,
) -> Option<IggyIndex> {
    let path = format!("{directory}/{:0>20}.index", segment.start_offset);
    let entry = match wanted.poll_offset() {
        Some(offset) if offset <= segment.start_offset => return None,
        Some(offset) => {
            let reader = IggyIndexReader::new(&path).await.ok()?;
            let entries = reader.entry_count().await.ok()?;
            reader.offset_lower_bound(entries, offset).await.ok()?
        }
        None => {
            let MessageLookup::Timestamp { timestamp, .. } = wanted.query else {
                return None;
            };
            // A batch stamped at the poll's start is one it takes, and
            // several batches can share a stamp: the walk starts at the
            // last entry stamped before it.
            let before = timestamp.checked_sub(1)?;
            let reader = IggyIndexReader::new(&path).await.ok()?;
            let entries = reader.entry_count().await.ok()?;
            reader.timestamp_lower_bound(entries, before).await.ok()?
        }
    };
    entry.filter(|entry| entry.position < segment.size)
}

async fn open_segment(
    directory: &str,
    start_offset: u64,
    disk_io: DiskIo,
) -> Result<DataFile, DiskFault> {
    let path = format!("{directory}/{start_offset:0>20}.log");
    DataFile::open(&path, disk_io).await.map_err(|error| {
        warn!(target: "iggy.partitions.diag", plane = "partitions", path, %error, "placed poll failed to open segment file");
        DiskFault::Retryable
    })
}

/// Hand `take` the prepare of each batch that `wanted` takes from the local
/// `segment`, from the position of the index entry `start` on, or from its
/// first batch. A batch larger than [`LONG_TERM_READ_BYTES`] is read in one
/// piece, unless a limit of `wanted` turns it away.
///
/// The batch at the entry's position has to be the one the entry names.
async fn walk_whole_segment(
    file: &LocalFile,
    segment: &PlacedSegment,
    start: Option<IggyIndex>,
    next: Option<NextSegment<'_>>,
    wanted: &mut Wanted<'_>,
    mut take: impl FnMut(BatchHeader, Frozen<MESSAGE_ALIGN>),
) -> Result<(), DiskFault> {
    let mut position = start.map_or(0, |entry| entry.position);
    let mut unproven = start;
    let poll_offset = wanted.poll_offset();
    let mut len = LONG_TERM_READ_BYTES;
    while position < segment.size && !wanted.is_full() {
        let end = segment.size.min(position.saturating_add(len));
        let read = usize::try_from(end - position).map_err(|_| DiskFault::Unreadable)?;
        let chunk = file.read(position, read, next, poll_offset).await?;
        let Some(next_read) = prove_entry(segment, unproven.take(), &chunk)
            .and_then(|()| {
                take_whole_batches(
                    &chunk,
                    segment.size - position,
                    DiskFault::Unreadable,
                    wanted,
                    &mut take,
                )
            })
            .inspect_err(|_| file.forget(position, read))?
        else {
            return Ok(());
        };
        position += next_read.consumed;
        len = next_read.length;
    }
    Ok(())
}

/// Hand `visit` the header of each whole batch of the local `segment`,
/// with where the batch starts, from the position of the index
/// entry `start` on or from its first batch, until it returns false.
///
/// The messages are not read: each read covers the headers of the batches
/// that fit in [`HEADER_WALK_READ_BYTES`], and the walk goes on after the
/// last one by its length. After a batch at least that large, the next read
/// asks for one header.
///
/// The batch at the entry's position has to be the one the entry names.
async fn walk_segment_headers(
    file: &LocalFile,
    segment: &PlacedSegment,
    start: Option<IggyIndex>,
    mut visit: impl FnMut(u64, &BatchHeader) -> Result<bool, DiskFault>,
) -> Result<(), DiskFault> {
    let mut position = start.map_or(0, |entry| entry.position);
    let mut unproven = start;
    let mut len = HEADER_WALK_READ_BYTES;
    while position < segment.size {
        let end = segment.size.min(position.saturating_add(len));
        let read = usize::try_from(end - position).map_err(|_| DiskFault::Unreadable)?;
        if read < BATCH_HEADER_SIZE {
            return Err(DiskFault::Unreadable);
        }
        let chunk = file.read_range(position, read).await?;
        prove_entry(segment, unproven.take(), &chunk)?;
        let mut at = 0;
        let mut last_length = 0;
        while chunk.len().saturating_sub(at) >= BATCH_HEADER_SIZE {
            let header = BatchHeader::decode(&chunk[at..]).map_err(|_| DiskFault::Unreadable)?;
            let starts_at = position + at as u64;
            if starts_at.saturating_add(header.batch_length) > segment.size {
                return Err(DiskFault::Unreadable);
            }
            if !visit(starts_at, &header)? {
                return Ok(());
            }
            last_length = header.batch_length;
            at = usize::try_from(header.batch_length)
                .ok()
                .and_then(|length| at.checked_add(length))
                .ok_or(DiskFault::Unreadable)?;
        }
        position += at as u64;
        len = if last_length >= HEADER_WALK_READ_BYTES {
            BATCH_HEADER_SIZE as u64
        } else {
            HEADER_WALK_READ_BYTES
        };
    }
    Ok(())
}

/// Fail the walk of `segment` when the batch at the start of `chunk` is not
/// the one the index entry `unproven` names.
fn prove_entry(
    segment: &PlacedSegment,
    unproven: Option<IggyIndex>,
    chunk: &[u8],
) -> Result<(), DiskFault> {
    let Some(entry) = unproven.filter(|entry| !entry_names_batch(entry, chunk)) else {
        return Ok(());
    };
    error!(
        target: "iggy.partitions.diag",
        plane = "partitions",
        segment = segment.start_offset,
        offset = entry.offset,
        position = entry.position,
        "long-term walk: an index entry does not name the batch at its position"
    );
    Err(DiskFault::Unreadable)
}

/// `count` placed batches of `file`, from the `index`-th one on. Each one
/// passes its own checksum, or the read fails.
async fn read_placed(
    file: &LocalFile,
    index: u64,
    count: u64,
) -> Result<Vec<PlacedBatch>, DiskFault> {
    Ok(read_placed_records(file, index, count, None, None)
        .await?
        .into_iter()
        .map(|(batch, _)| batch)
        .collect())
}

/// [`read_placed`], each batch with the checksum its record carries.
async fn read_placed_records(
    file: &LocalFile,
    index: u64,
    count: u64,
    next: Option<NextSegment<'_>>,
    poll_offset: Option<u64>,
) -> Result<Vec<(PlacedBatch, u64)>, DiskFault> {
    let len = usize::try_from(count)
        .ok()
        .and_then(|count| count.checked_mul(PLACED_BATCH_SIZE))
        .ok_or(DiskFault::Unreadable)?;
    let position = index
        .checked_mul(PLACED_BATCH_SIZE as u64)
        .ok_or(DiskFault::Unreadable)?;
    let bytes = file.read(position, len, next, poll_offset).await?;
    bytes
        .as_chunks::<PLACED_BATCH_SIZE>()
        .0
        .iter()
        .map(|placed| {
            PlacedBatch::decode(placed)
                .map(|batch| (batch, placement::checksum_of(placed)))
                .map_err(|_| DiskFault::Unreadable)
        })
        .collect::<Result<_, _>>()
        .inspect_err(|_| file.forget(position, len))
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;
    use crate::iggy_index::IggyIndexCache;
    use crate::remote_blocks::LocalSegmentId;
    use crate::rewrite_share::{ManualClock, REWRITE_SHARE_PERMILLE, RewriteBudget, RewriteClock};
    use crate::{ReadCache, ReadCacheSettings, RemoteObjects};
    use futures::FutureExt;
    use futures::future::LocalBoxFuture;
    use iggy_binary_protocol::placement::Placement;
    use iggy_object_store::{KeyLayout, ObjectRange, ObjectStoreError};
    use server_common::disk_io::{BLOCK_SIZE, ByteBudget, direct_test_supported};
    use server_common::send_messages::{
        IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
    };
    use server_common::sharding::IggyNamespace;
    use server_common::yield_to_reactor;
    use std::cell::{Cell, RefCell};
    use std::collections::HashMap;
    use std::os::unix::fs::FileExt;
    use std::path::Path;
    use std::time::Duration;

    /// Fresh objects by key. Every read waits one turn before it answers,
    /// so reads that run at the same time are seen to.
    #[derive(Default)]
    struct Objects {
        held: RefCell<HashMap<String, Bytes>>,
        asked: RefCell<Vec<(String, Range<u64>)>>,
        in_flight: Cell<usize>,
        most_in_flight: Cell<usize>,
    }

    impl RemoteObjects for Objects {
        fn get_range<'a>(
            &'a self,
            key: &'a str,
            range: Range<u64>,
        ) -> LocalBoxFuture<'a, Result<ObjectRange, ObjectStoreError>> {
            self.asked
                .borrow_mut()
                .push((key.to_owned(), range.clone()));
            self.in_flight.set(self.in_flight.get() + 1);
            self.most_in_flight
                .set(self.most_in_flight.get().max(self.in_flight.get()));
            async move {
                yield_to_reactor().await;
                self.in_flight.set(self.in_flight.get() - 1);
                let object = self.held.borrow().get(key).cloned().ok_or_else(|| {
                    ObjectStoreError::NotFound {
                        key: key.to_owned(),
                    }
                })?;
                let end = usize::try_from(range.end).unwrap().min(object.len());
                Ok(ObjectRange {
                    bytes: object.slice(usize::try_from(range.start).unwrap()..end),
                    etag: String::new(),
                    size: object.len() as u64,
                })
            }
            .boxed_local()
        }
    }

    fn layout() -> KeyLayout {
        KeyLayout::new("iggy").unwrap()
    }

    /// A plan that reads nothing from the disk and its fresh objects from
    /// `objects`.
    fn plan(objects: &Rc<Objects>) -> PlacedReadPlan {
        plan_through(objects, 0)
    }

    /// [`plan`] through a cache of `cache_bytes`.
    fn plan_through(objects: &Rc<Objects>, cache_bytes: usize) -> PlacedReadPlan {
        PlacedReadPlan {
            disk_io: DiskIo::Buffered,
            cache: None,
            partition_dir: PartitionDirResolution::NoFiles,
            segments: Vec::new(),
            resident: Vec::new(),
            resident_limited: false,
            // A cache that keeps nothing fetched, as at a read cache size of
            // 0, still holds what the shard uploaded.
            remote: Some(Rc::new(
                RemoteSegments::new(Rc::clone(objects) as Rc<dyn RemoteObjects>, layout())
                    .with_cache(
                        Rc::clone(objects) as Rc<dyn RemoteObjects>,
                        &ReadCache::new(ReadCacheSettings {
                            cache_bytes,
                            block_bytes: 256 * 1024,
                            read_ahead: 0,
                            read_ahead_fetches: 4,
                            read_ahead_fetch_bytes: 32 * 1024 * 1024,
                        }),
                    ),
            )),
            deadline: None,
            request_deadline: None,
            first_batch_limit: None,
            prefix: ObjectPrefix {
                stream_id: 1,
                topic_id: 1,
                partition_id: 0,
                created_revision: 0,
            },
            long_term: Vec::new(),
            long_term_floor: None,
            long_term_next: None,
            read_settings: ReadPolicy::default(),
        }
    }

    /// The fresh object `object_id` with one blob of `blob_len` bytes for
    /// each of `count` batches from `base_offset` on, `gap` bytes apart,
    /// and the placed batches that name them.
    fn object_of(
        object_id: u128,
        base_offset: u64,
        count: u64,
        blob_len: usize,
        gap: usize,
    ) -> (Bytes, Vec<PlacedBatch>) {
        let mut object = Vec::new();
        let placed = (0..count)
            .map(|batch| {
                object.resize(object.len() + gap, 0xEE);
                let position = object.len() as u64;
                let fill = u8::try_from((base_offset + batch) % 251).unwrap();
                object.resize(object.len() + blob_len, fill);
                let blob = &object[object.len() - blob_len..];
                let mut header = BatchHeader::new(0, 0, (BATCH_HEADER_SIZE + blob_len) as u64, 1);
                header.base_offset = base_offset + batch;
                PlacedBatch::new(header, Placement::of(object_id, position, blob, 0))
            })
            .collect();
        (Bytes::from(object), placed)
    }

    fn log_of(placed: &[PlacedBatch]) -> Vec<LogBatch> {
        placed.iter().copied().map(LogBatch::Placed).collect()
    }

    /// The offsets and the messages [`PlacedReadPlan::read_blobs`] hands
    /// over for `placed`.
    async fn blobs_of(
        plan: &PlacedReadPlan,
        placed: &[PlacedBatch],
    ) -> Result<Vec<(u64, Vec<u8>)>, DiskFault> {
        let mut taken: Vec<(BatchHeader, Vec<u8>)> = Vec::new();
        plan.read_blobs(
            &log_of(placed),
            |piece| match piece {
                BatchPiece::Header(header) => taken.push((*header, Vec::new())),
                BatchPiece::Messages(messages) => taken.last_mut().unwrap().1.extend(messages),
            },
            &mut RewriteShare::unpaced(),
        )
        .await?;
        Ok(taken
            .into_iter()
            .map(|(header, blob)| {
                assert_eq!(header.batch_checksum, header.checksum_for_blob(&blob));
                (header.base_offset, blob)
            })
            .collect())
    }

    /// The bytes [`PlacedReadPlan::read_blobs`] hands over between two of
    /// its yields while it reads `placed`, and after the last one.
    async fn stretches_of(plan: &PlacedReadPlan, placed: &[PlacedBatch]) -> Vec<usize> {
        stretches_of_batches(plan, &log_of(placed)).await
    }

    /// The bytes [`PlacedReadPlan::read_blobs`] hands over of `batches`
    /// between two yields, the first poll's first.
    async fn stretches_of_batches(plan: &PlacedReadPlan, batches: &[LogBatch]) -> Vec<usize> {
        let handed = Cell::new(0);
        let mut share = RewriteShare::unpaced();
        let mut reading = std::pin::pin!(plan.read_blobs(
            batches,
            |piece| {
                let len = match piece {
                    BatchPiece::Header(_) => BATCH_HEADER_SIZE,
                    BatchPiece::Messages(messages) => messages.len(),
                };
                handed.set(handed.get() + len);
            },
            &mut share,
        ));
        let mut stretches = Vec::new();
        loop {
            let polled = futures::poll!(reading.as_mut());
            stretches.push(handed.replace(0));
            if let Poll::Ready(read) = polled {
                read.unwrap();
                return stretches;
            }
            // Long enough for the timer of the yield to have fired.
            compio::time::sleep(Duration::from_millis(5)).await;
        }
    }

    fn expected(objects: &[(Bytes, Vec<PlacedBatch>)]) -> Vec<(u64, Vec<u8>)> {
        objects
            .iter()
            .flat_map(|(object, placed)| {
                placed.iter().map(|placed| {
                    let start = usize::try_from(placed.placement.position).unwrap();
                    let len = usize::try_from(placed.placement.length).unwrap();
                    (
                        placed.header.base_offset,
                        object[start..start + len].to_vec(),
                    )
                })
            })
            .collect()
    }

    /// Six objects: three batches in each of the first five, and one alone
    /// in the last.
    fn cold_objects(store: &Objects) -> Vec<(Bytes, Vec<PlacedBatch>)> {
        let objects: Vec<_> = (0..6_u64)
            .map(|object| {
                let count = if object == 5 { 1 } else { 3 };
                object_of(u128::from(object) + 1, object * 3, count, 100, 10)
            })
            .collect();
        for (id, (bytes, _)) in (1_u128..).zip(&objects) {
            store
                .held
                .borrow_mut()
                .insert(layout().fresh_key(id), bytes.clone());
        }
        objects
    }

    #[compio::test]
    async fn given_batches_the_shard_does_not_hold_when_reading_their_blobs_should_ask_once_an_object_and_several_at_a_time()
     {
        let store = Rc::new(Objects::default());
        let objects = cold_objects(&store);
        let placed: Vec<_> = objects
            .iter()
            .flat_map(|(_, placed)| placed.clone())
            .collect();
        let plan = plan(&store);

        let taken = blobs_of(&plan, &placed).await.unwrap();

        assert_eq!(taken, expected(&objects));
        let asked = store.asked.borrow();
        assert_eq!(asked.len(), objects.len(), "one read an object");
        assert_eq!(asked[0], (layout().fresh_key(1), 10..330));
        assert_eq!(asked[5], (layout().fresh_key(6), 10..110));
        assert_eq!(store.most_in_flight.get(), REWRITE_FETCHES);
    }

    #[compio::test]
    async fn given_blobs_far_apart_in_one_object_when_reading_them_should_ask_for_each_run() {
        let store = Rc::new(Objects::default());
        let gap = usize::try_from(FRESH_READ_GAP_BYTES).unwrap() + 1;
        let (object, placed) = object_of(1, 0, 2, 100, gap);
        store
            .held
            .borrow_mut()
            .insert(layout().fresh_key(1), object.clone());
        let plan = plan(&store);

        let taken = blobs_of(&plan, &placed).await.unwrap();

        assert_eq!(taken, expected(&[(object, placed)]));
        assert_eq!(store.asked.borrow().len(), 2);
    }

    #[compio::test]
    async fn given_batches_the_shard_does_not_hold_when_reading_their_blobs_should_keep_none_for_the_polls()
     {
        let store = Rc::new(Objects::default());
        let objects = cold_objects(&store);
        let placed: Vec<_> = objects
            .iter()
            .flat_map(|(_, placed)| placed.clone())
            .collect();
        // A cache that keeps what polls fetch.
        let plan = plan_through(&store, 64 * 1024 * 1024);
        let remote = plan.remote.clone().unwrap();

        blobs_of(&plan, &placed).await.unwrap();

        for placed in &placed {
            let placement = placed.placement;
            let range = placement.position..placement.position + placement.length;
            assert_eq!(remote.cached_fresh(placement.object_id, &range), None);
        }
        assert_eq!(remote.take_read_metrics().unwrap().cached_bytes, 0);
    }

    #[compio::test]
    async fn given_blobs_the_shard_holds_when_reading_them_should_not_ask_the_store() {
        let store = Rc::new(Objects::default());
        let (object, placed) = object_of(1, 0, 3, 100, 10);
        let plan = plan(&store);
        plan.remote
            .as_ref()
            .unwrap()
            .cache_fresh_object(1, object.clone(), std::iter::empty());

        let taken = blobs_of(&plan, &placed).await.unwrap();

        assert_eq!(taken, expected(&[(object, placed)]));
        assert!(store.asked.borrow().is_empty());
    }

    /// `object` with one bit of its last byte flipped, which is in the blob
    /// of its last batch.
    fn with_last_bit_flipped(object: &Bytes) -> Bytes {
        let mut changed = object.to_vec();
        let last = changed.len() - 1;
        changed[last] ^= 1;
        Bytes::from(changed)
    }

    #[compio::test]
    async fn given_a_blob_from_the_store_other_than_the_one_its_placement_names_when_reading_should_fail()
     {
        let store = Rc::new(Objects::default());
        let (object, placed) = object_of(1, 0, 3, 100, 10);
        store
            .held
            .borrow_mut()
            .insert(layout().fresh_key(1), with_last_bit_flipped(&object));
        let plan = plan(&store);

        assert_eq!(blobs_of(&plan, &placed).await, Err(DiskFault::Tiered));
    }

    /// A poll put the blocks of the object in the shard's cache, and the
    /// rewrite takes the blobs from there.
    #[compio::test]
    async fn given_a_blob_a_poll_fetched_into_the_cache_other_than_the_one_its_placement_names_when_reading_should_fail()
     {
        let store = Rc::new(Objects::default());
        let (object, placed) = object_of(1, 0, 3, 100, 10);
        store
            .held
            .borrow_mut()
            .insert(layout().fresh_key(1), with_last_bit_flipped(&object));
        let plan = plan_through(&store, 64 * 1024 * 1024);
        let remote = plan.remote.clone().unwrap();
        let whole = 0..object.len() as u64;
        remote
            .read_fresh(1, whole.clone(), plan.prefix, &plan.store_settings())
            .await
            .unwrap();
        let asked = store.asked.borrow().len();
        assert!(remote.cached_fresh(1, &whole).is_some());

        assert_eq!(blobs_of(&plan, &placed).await, Err(DiskFault::Tiered));
        assert_eq!(store.asked.borrow().len(), asked, "read from the cache");
    }

    /// A blob that a poll fetched into the cache in blocks is put back
    /// together a stride at a time, giving way in between, before any of it
    /// is checked. One the shard uploaded is kept whole and copies nothing.
    #[compio::test]
    async fn given_a_blob_in_cached_blocks_larger_than_a_stride_when_reading_should_put_it_together_in_strides()
     {
        let store = Rc::new(Objects::default());
        let (object, placed) = object_of(1, 0, 1, 3 * REWRITE_YIELD_BYTES, 0);
        store
            .held
            .borrow_mut()
            .insert(layout().fresh_key(1), object.clone());
        let in_blocks = plan_through(&store, 64 * 1024 * 1024);
        let remote = in_blocks.remote.clone().unwrap();
        remote
            .read_fresh(
                1,
                0..object.len() as u64,
                in_blocks.prefix,
                &in_blocks.store_settings(),
            )
            .await
            .unwrap();
        let asked = store.asked.borrow().len();
        let whole = plan(&store);
        whole
            .remote
            .as_ref()
            .unwrap()
            .cache_fresh_object(1, object, std::iter::empty());
        let leading_zeros =
            |stretches: &[usize]| stretches.iter().take_while(|&&handed| handed == 0).count();

        let from_blocks = stretches_of(&in_blocks, &placed).await;
        let from_whole = stretches_of(&whole, &placed).await;

        assert_eq!(store.asked.borrow().len(), asked, "read from the cache");
        assert_eq!(
            leading_zeros(&from_blocks),
            leading_zeros(&from_whole) + 3,
            "{from_blocks:?} against {from_whole:?}"
        );
        assert_eq!(
            from_blocks.iter().sum::<usize>(),
            from_whole.iter().sum::<usize>()
        );
        assert_eq!(
            blobs_of(&in_blocks, &placed).await,
            blobs_of(&whole, &placed).await
        );
    }

    /// The copy of the shard's own upload in its cache is checked as any
    /// other blob is.
    #[compio::test]
    async fn given_a_blob_of_the_shards_own_upload_other_than_the_one_its_placement_names_when_reading_should_fail()
     {
        let store = Rc::new(Objects::default());
        let (object, placed) = object_of(1, 0, 3, 100, 10);
        let plan = plan(&store);
        plan.remote.as_ref().unwrap().cache_fresh_object(
            1,
            with_last_bit_flipped(&object),
            std::iter::empty(),
        );

        assert_eq!(blobs_of(&plan, &placed).await, Err(DiskFault::Tiered));
        assert!(store.asked.borrow().is_empty(), "read from the cache");
    }

    /// Every batch is in memory, so nothing but the yields returns control
    /// while a segment is put together. A stride covers each byte twice,
    /// checked and then copied, so it hands over half of them.
    #[compio::test]
    async fn given_more_bytes_than_a_stride_in_memory_when_reading_the_blobs_should_yield_once_a_stride()
     {
        let store = Rc::new(Objects::default());
        let blob_len = REWRITE_YIELD_BYTES / 4 - BATCH_HEADER_SIZE;
        let (object, placed) = object_of(1, 0, 8, blob_len, 0);
        let plan = plan(&store);
        plan.remote
            .as_ref()
            .unwrap()
            .cache_fresh_object(1, object, std::iter::empty());

        let stretches = stretches_of(&plan, &placed).await;

        assert_eq!(stretches, [REWRITE_YIELD_BYTES / 2; 4]);
    }

    #[compio::test]
    async fn given_a_batch_larger_than_a_stride_when_reading_its_blob_should_yield_inside_it() {
        let store = Rc::new(Objects::default());
        let blob_len = 2 * REWRITE_YIELD_BYTES + REWRITE_YIELD_BYTES / 2 - BATCH_HEADER_SIZE;
        let (object, placed) = object_of(1, 0, 1, blob_len, 0);
        let plan = plan(&store);
        plan.remote
            .as_ref()
            .unwrap()
            .cache_fresh_object(1, object.clone(), std::iter::empty());

        let stretches = stretches_of(&plan, &placed).await;

        assert_eq!(
            stretches,
            [
                0,
                0,
                REWRITE_YIELD_BYTES / 2 + BATCH_HEADER_SIZE,
                REWRITE_YIELD_BYTES,
                REWRITE_YIELD_BYTES - BATCH_HEADER_SIZE,
            ],
            "two strides of checks before the header"
        );
        assert_eq!(
            blobs_of(&plan, &placed).await.unwrap(),
            expected(&[(object, placed)])
        );
    }

    /// One batch of `count` messages of `payload_len` bytes each, as the
    /// whole fresh object `object_id`, and the placed batch that names it.
    fn object_of_messages(object_id: u128, count: u32, payload_len: usize) -> (Bytes, PlacedBatch) {
        let mut messages = IggyMessages::with_capacity(usize::try_from(count).unwrap());
        for index in 0..count {
            messages.push(IggyMessage {
                header: IggyMessageHeader {
                    payload_length: u32::try_from(payload_len).unwrap(),
                    ..IggyMessageHeader::default()
                },
                payload: Bytes::from(vec![u8::try_from(index % 251).unwrap(); payload_len]),
                user_headers: None,
            });
        }
        let batch =
            SendMessagesOwned::from_messages(IggyNamespace::new(1, 1, 0), &messages).unwrap();
        let placement = Placement::of(object_id, 0, &batch.blob, 0);
        (batch.blob, PlacedBatch::new(batch.header, placement))
    }

    /// The batch checksum walks every message of a batch before its header
    /// is handed over. A batch of more than a stride is walked a stride at
    /// a time, the strides ending inside messages, to the checksum its
    /// producer summed in one pass.
    #[compio::test]
    async fn given_a_batch_of_messages_larger_than_a_stride_when_reading_it_should_sum_it_in_strides_to_the_one_pass_checksum()
     {
        let store = Rc::new(Objects::default());
        let (object, placed) = object_of_messages(1, 2_500, 1_000);
        assert!(object.len() > 2 * REWRITE_YIELD_BYTES);
        let plan = plan(&store);
        plan.remote
            .as_ref()
            .unwrap()
            .cache_fresh_object(1, object.clone(), std::iter::empty());
        let mut header = None;
        let mut batch = vec![0; BATCH_HEADER_SIZE];

        let stretches = stretches_of(&plan, &[placed]).await;
        plan.read_blobs(
            &[LogBatch::Placed(placed)],
            |piece| match piece {
                BatchPiece::Header(handed) => header = Some(*handed),
                BatchPiece::Messages(messages) => batch.extend_from_slice(messages),
            },
            &mut RewriteShare::unpaced(),
        )
        .await
        .unwrap();

        assert_eq!(stretches[..2], [0, 0], "gave way before the header");
        let header = header.unwrap();
        assert_eq!(header.batch_checksum, placed.header.batch_checksum);
        header.encode_into(&mut batch);
        assert_eq!(batch[BATCH_HEADER_SIZE..], object[..]);
        // The verifying decode walks the messages on its own.
        assert!(decode_batch_slice(&batch).is_ok());
    }

    /// A whole batch of a local segment, as the rewrite takes it: its
    /// messages are checked a stride at a time before the header is handed
    /// over, so a batch of several strides never holds the shard for longer
    /// than one.
    #[compio::test]
    async fn given_a_stored_whole_batch_larger_than_a_stride_when_reading_it_should_check_it_in_strides()
     {
        let directory = tempfile::tempdir().unwrap();
        let (blob, placed) = object_of_messages(1, 2_500, 1_000);
        assert!(blob.len() > 2 * REWRITE_YIELD_BYTES);
        let mut header = placed.header;
        header.batch_length = (BATCH_HEADER_SIZE + blob.len()) as u64;
        let mut batch = vec![0; BATCH_HEADER_SIZE];
        header.encode_into(&mut batch);
        batch.extend_from_slice(&blob);
        let log = directory.path().join(format!("{:020}.log", 0));
        std::fs::write(&log, &batch).unwrap();
        let mut plan = plan(&Rc::new(Objects::default()));
        plan.partition_dir =
            PartitionDirResolution::Resolved(directory.path().to_string_lossy().into_owned());
        let stored = [LogBatch::Stored {
            header,
            segment: 0,
            position: 0,
        }];

        let stretches = stretches_of_batches(&plan, &stored).await;

        assert_eq!(
            stretches[..2],
            [0, 0],
            "checked two strides before the header"
        );
        assert!(
            stretches
                .iter()
                .all(|&stretch| stretch <= REWRITE_YIELD_BYTES)
        );
        assert_eq!(stretches.iter().sum::<usize>(), batch.len());

        let last = batch.len() - 1;
        batch[last] ^= 0xFF;
        std::fs::write(&log, &batch).unwrap();
        let read = plan
            .read_blobs(&stored, |_| {}, &mut RewriteShare::unpaced())
            .await;
        assert_eq!(read, Err(DiskFault::Unreadable));
    }

    /// While sends wait on the shard, a rewrite works its share of the time
    /// and sleeps between its strides for the rest, and still hands over
    /// every byte.
    #[compio::test]
    async fn given_sends_waiting_when_reading_the_blobs_should_keep_to_the_share_and_hand_over_every_byte()
     {
        let store = Rc::new(Objects::default());
        let blob_len = REWRITE_YIELD_BYTES / 4 - BATCH_HEADER_SIZE;
        let (object, placed) = object_of(1, 0, 64, blob_len, 0);
        let plan = plan(&store);
        plan.remote
            .as_ref()
            .unwrap()
            .cache_fresh_object(1, object, std::iter::empty());
        let clock = Rc::new(ManualClock::default());
        clock.sends_waiting.set(true);
        let mut share = RewriteShare::paced(Rc::new(RewriteBudget::new(
            Rc::clone(&clock) as Rc<dyn RewriteClock>,
            false,
        )));
        let mut handed = 0;

        plan.read_blobs(
            &log_of(&placed),
            |piece| {
                let len = match piece {
                    BatchPiece::Header(_) => BATCH_HEADER_SIZE,
                    BatchPiece::Messages(messages) => messages.len(),
                };
                handed += len;
                // A microsecond of work a kibibyte.
                clock.pass(len as u64 / 1024);
            },
            &mut share,
        )
        .await
        .unwrap();

        assert_eq!(handed, placed.len() * (BATCH_HEADER_SIZE + blob_len));
        let worked = clock.now.get() - clock.slept.get();
        let share = worked * 1000 / clock.now.get();
        assert!(
            (REWRITE_SHARE_PERMILLE..=REWRITE_SHARE_PERMILLE + 20).contains(&share),
            "worked {share} per mille of the time"
        );
    }

    /// A segment file in `directory` of batches of `lengths`, one message
    /// each from offset 0 on, whose messages are holes: only the headers are
    /// written. Returns the segment, and where each batch starts.
    fn sparse_segment(directory: &Path, lengths: &[u64]) -> (PlacedSegment, Vec<u64>) {
        let size: u64 = lengths.iter().sum();
        let file = std::fs::File::create(directory.join(format!("{:020}.log", 0))).unwrap();
        file.set_len(size).unwrap();
        let mut starts = Vec::new();
        let mut position = 0;
        for (offset, &length) in (0..).zip(lengths) {
            let mut header = BatchHeader::new(0, 0, length, 1);
            header.base_offset = offset;
            header.base_timestamp = offset;
            let mut bytes = [0; BATCH_HEADER_SIZE];
            header.encode_into(&mut bytes);
            file.write_all_at(&bytes, position).unwrap();
            starts.push(position);
            position += length;
        }
        let segment = PlacedSegment {
            local: LocalSegment::default(),
            start_offset: 0,
            end_offset: lengths.len() as u64 - 1,
            max_timestamp: lengths.len() as u64 - 1,
            size,
            holds_placed: false,
        };
        (segment, starts)
    }

    /// The `(position, offset)` of each header a walk from `start` visits.
    async fn walked_headers(
        directory: &Path,
        segment: &PlacedSegment,
        start: Option<IggyIndex>,
    ) -> Result<Vec<(u64, u64)>, DiskFault> {
        let mut visited = Vec::new();
        let file = LocalFile::uncached(
            open_segment(
                &directory.to_string_lossy(),
                segment.start_offset,
                DiskIo::Buffered,
            )
            .await?,
        );
        walk_segment_headers(&file, segment, start, |position, header| {
            visited.push((position, header.base_offset));
            Ok(true)
        })
        .await?;
        Ok(visited)
    }

    /// The walk reads only the headers: batches larger than one of its reads
    /// are skipped by their length, so a hole where their messages would be
    /// is never read, and the small batches around them come several to a
    /// read.
    #[compio::test]
    async fn given_batches_of_any_size_when_walking_their_headers_should_visit_each_from_the_entry_it_starts_at()
     {
        let directory = tempfile::tempdir().unwrap();
        let large = 3 * HEADER_WALK_READ_BYTES;
        let small = BATCH_HEADER_SIZE as u64 + 100;
        let lengths = [
            small,
            large,
            large,
            small,
            small,
            HEADER_WALK_READ_BYTES,
            small,
        ];
        let (segment, starts) = sparse_segment(directory.path(), &lengths);
        let all: Vec<(u64, u64)> = starts.iter().copied().zip(0..).collect();

        assert_eq!(
            walked_headers(directory.path(), &segment, None).await,
            Ok(all.clone())
        );
        let entry = IggyIndex::new(3, 3, starts[3]);
        assert_eq!(
            walked_headers(directory.path(), &segment, Some(entry)).await,
            Ok(all[3..].to_vec())
        );
        let damaged = IggyIndex::new(3, 3, starts[4]);
        assert_eq!(
            walked_headers(directory.path(), &segment, Some(damaged)).await,
            Err(DiskFault::Unreadable)
        );
    }

    /// The journal entry of `placed`.
    fn journal_entry(placed: &PlacedBatch) -> Frozen<MESSAGE_ALIGN> {
        let total = PREPARE_HEADER_SIZE + PLACED_BATCH_SIZE;
        let mut prepare = Owned::<MESSAGE_ALIGN>::zeroed(total);
        let bytes = prepare.as_mut_slice();
        placed.encode_into(&mut bytes[PREPARE_HEADER_SIZE..]);
        let header =
            bytemuck::checked::from_bytes_mut::<PrepareHeader>(&mut bytes[..PREPARE_HEADER_SIZE]);
        header.command = Command::Prepare;
        header.operation = Operation::SendMessages;
        header.size = u32::try_from(total).unwrap();
        prepare.into()
    }

    #[compio::test]
    async fn immediate_placed_read_charges_the_reconstructed_batch_before_the_fetch() {
        let store = Rc::new(Objects::default());
        let (object, placed) = object_of_messages(1, 1, BLOCK_SIZE);
        store
            .held
            .borrow_mut()
            .insert(layout().fresh_key(1), object);
        let mut plan = plan(&store);
        plan.resident.push(journal_entry(&placed));
        let budget = ByteBudget::new(2 * BLOCK_SIZE as u64);
        let snapshot = plan.resident[0].allocation_bytes()
            + plan.resident.capacity() * size_of::<Frozen<MESSAGE_ALIGN>>();
        let mut permit = budget.try_acquire(snapshot).unwrap();
        let query = MessageLookup::Offset {
            offset: 0,
            count: 1,
            ceiling: 0,
        };
        let read = {
            let mut pending =
                std::pin::pin!(plan.read(query, usize::MAX, usize::MAX, Some(&mut permit)));
            assert!(futures::poll!(pending.as_mut()).is_pending());
            let batch = Frozen::<MESSAGE_ALIGN>::allocation_size(2 * BLOCK_SIZE).unwrap();
            assert_eq!(budget.used(), (snapshot + batch) as u64);
            assert!(budget.try_acquire(1).is_none());
            pending.await.unwrap()
        };
        assert_eq!(read.batches.len(), 1);
        assert_eq!(read.batches[0].backing_capacity(), 2 * BLOCK_SIZE);
        drop((plan, read, permit));
        assert_eq!(budget.used(), 0);
    }

    #[compio::test]
    async fn given_a_pending_log_read_when_its_index_is_evicted_should_release_the_index_bytes() {
        let store = Rc::new(Objects::default());
        let mut plan = plan_through(&store, usize::try_from(LONG_TERM_INDEX_BYTES).unwrap());
        let (blob, placed) = object_of_messages(1, 1, 16);
        let header = whole_header(&placed, &blob).unwrap();
        let mut pack = PreparePack::with_room(prepare_stride(BATCH_HEADER_SIZE + blob.len()));
        pack.push(&header, &blob).unwrap();
        let prepare = pack.into_prepares().next().unwrap();
        let bytes = &prepare.as_slice()[PREPARE_HEADER_SIZE..];
        let segment = ManifestSegment {
            start_offset: 0,
            end_offset: 0,
            start_timestamp: header.base_timestamp,
            end_timestamp: header.base_timestamp,
            max_timestamp: header.base_timestamp,
            size: bytes.len() as u64,
            crc32c: crc32c::crc32c(bytes),
            hash: *blake3::hash(bytes).as_bytes(),
        };
        plan.long_term.push(segment);
        let log = plan.long_term_log(&segment);
        let remote = plan.remote.as_ref().unwrap();
        let entry = IggyIndex::new(0, header.base_timestamp, 0);
        store.held.borrow_mut().insert(
            remote.object_key(&log, SegmentObject::Index),
            Bytes::from(IggyIndexCache::serialize(&entry)),
        );
        store.held.borrow_mut().insert(
            remote.object_key(&log, SegmentObject::Log),
            Bytes::copy_from_slice(bytes),
        );
        let index = remote
            .read_long_term_index(&log, LONG_TERM_INDEX_BYTES, &plan.store_settings())
            .await
            .unwrap();
        assert!(!index.is_unique(), "the cache must hold the index");
        let mut wanted = Wanted::reading_from(0, 0);
        let mut batches = Vec::new();
        let mut pending = Box::pin(plan.collect_from_long_term(&mut wanted, &mut batches));
        assert!(futures::poll!(pending.as_mut()).is_pending());
        assert_eq!(remote.take_read_metrics().unwrap().block_hits, 1);
        remote.forget_reader(plan.prefix);
        assert!(index.is_unique(), "the poll pinned the evicted index");
        pending.await.unwrap();
        assert_eq!(batches[0].as_slice(), prepare.as_slice());
    }

    #[compio::test]
    async fn given_direct_io_when_polling_placed_records_should_use_the_local_cache_without_reading_padding()
     {
        let directory = tempfile::tempdir().unwrap();
        if !direct_test_supported(directory.path()).await {
            return;
        }
        let (_, batches) = object_of(1, 0, 4, 32, 0);
        let mut bytes = vec![0; PLACED_BATCH_SIZE * batches.len()];
        let (records, _) = bytes.as_chunks_mut::<PLACED_BATCH_SIZE>();
        for (record, batch) in records.iter_mut().zip(&batches) {
            batch.encode_into(record);
        }
        let size = bytes.len() as u64;
        bytes.resize(bytes.len().next_multiple_of(BLOCK_SIZE), 0);
        let path = directory.path().join(format!("{:020}.log", 0));
        std::fs::write(&path, bytes).unwrap();
        let file = compio::fs::File::open(&path).await.unwrap();
        file.sync_all().await.unwrap();
        DiskIo::Direct.drop_cached(&file).await.unwrap();
        let cache = ReadCache::new(ReadCacheSettings {
            cache_bytes: BLOCK_SIZE * 8,
            block_bytes: BLOCK_SIZE as u64,
            read_ahead: 0,
            read_ahead_fetches: 1,
            read_ahead_fetch_bytes: BLOCK_SIZE as u64,
        });
        let mut plan = PlacedReadPlan {
            disk_io: DiskIo::Direct,
            cache: Some(Rc::clone(&cache)),
            partition_dir: PartitionDirResolution::Resolved(
                directory.path().to_string_lossy().into_owned(),
            ),
            segments: vec![PlacedSegment {
                local: LocalSegment::new(LocalSegmentId::next(), size, true),
                start_offset: 0,
                end_offset: 3,
                max_timestamp: 0,
                size,
                holds_placed: true,
            }],
            ..plan(&Rc::new(Objects::default()))
        };
        for _ in 0..2 {
            let got = plan
                .collect_log(&mut Wanted::reading_from(1, 3), true)
                .await
                .unwrap();
            let offsets: Vec<_> = got.iter().map(|batch| batch.header().base_offset).collect();
            assert_eq!(offsets, [1, 2, 3]);
        }
        assert!(cache.take_metrics().local_block_hits > 0);
        plan.segments[0].local = LocalSegment::new(LocalSegmentId::next(), size, false);
        for offset in 0..batches.len() as u64 {
            let mut wanted = Wanted::reading_from(offset, batches.len() as u64 - 1);
            let got = plan.collect_log(&mut wanted, true).await.unwrap();
            let offsets = got.iter().map(|batch| batch.header().base_offset);
            assert!(offsets.eq(offset..batches.len() as u64));
            assert_eq!(cache.take_metrics().local_bypass_bytes, size);
        }
        assert_eq!(
            DataFile::open(path, DiskIo::Direct)
                .await
                .unwrap()
                .cached_pages()
                .unwrap(),
            0
        );
    }

    /// Six batches of one message each, of different lengths: offsets 0 to
    /// 3 in a segment file, and 3 to 5 in the journal, which the segment
    /// has yet to drop. Only the lengths of 1 to 4 count.
    #[compio::test]
    async fn given_batches_in_a_segment_and_in_the_journal_when_counting_their_bytes_should_count_each_one_once()
     {
        let directory = tempfile::tempdir().unwrap();
        let placed: Vec<_> = (0..6_u64)
            .map(|offset| {
                let length = 10 * (offset + 1);
                let mut header = BatchHeader::new(0, 0, BATCH_HEADER_SIZE as u64 + length, 1);
                header.base_offset = offset;
                let blob = vec![0; usize::try_from(length).unwrap()];
                PlacedBatch::new(header, Placement::of(1, 0, &blob, 0))
            })
            .collect();
        let mut log = vec![0; 4 * PLACED_BATCH_SIZE];
        for (record, placed) in log.chunks_mut(PLACED_BATCH_SIZE).zip(&placed) {
            placed.encode_into(record);
        }
        std::fs::write(directory.path().join(format!("{:020}.log", 0)), &log).unwrap();
        let store = Rc::new(Objects::default());
        let plan = PlacedReadPlan {
            partition_dir: PartitionDirResolution::Resolved(
                directory.path().to_string_lossy().into_owned(),
            ),
            segments: vec![PlacedSegment {
                local: LocalSegment::default(),
                start_offset: 0,
                end_offset: 3,
                max_timestamp: 0,
                size: log.len() as u64,
                holds_placed: true,
            }],
            resident: placed[3..].iter().map(journal_entry).collect(),
            ..plan(&store)
        };
        let lengths: u64 = placed[1..5]
            .iter()
            .map(|placed| placed.header.batch_length)
            .sum();

        assert_eq!(plan.batch_bytes(1, 4).await, Ok(lengths));
    }

    /// A segment of one whole batch of one message for each base timestamp and
    /// payload length of `batches`, from offset 0 on.
    fn log_of_whole_batches(batches: &[(u64, usize)]) -> Vec<u8> {
        let mut log = Vec::new();
        for (offset, (timestamp, payload_len)) in (0..).zip(batches) {
            let (blob, placed) = object_of_messages(1, 1, *payload_len);
            let mut header = placed.header;
            header.base_offset = offset;
            header.base_timestamp = *timestamp;
            header.batch_length = (BATCH_HEADER_SIZE + blob.len()) as u64;
            header.batch_checksum = header.checksum_for_blob(&blob);
            let mut bytes = [0; BATCH_HEADER_SIZE];
            header.encode_into(&mut bytes);
            log.extend_from_slice(&bytes);
            log.extend_from_slice(&blob);
        }
        log
    }

    /// A plan that reads `log`, a segment of the offsets 0 and 1, from local
    /// disk, which holds its first `on_disk` bytes in `directory`, and one
    /// that reads it as a long-term segment from `objects`.
    fn plans_of_segment(
        log: Vec<u8>,
        on_disk: usize,
        directory: &Path,
        objects: &Rc<Objects>,
    ) -> [(&'static str, PlacedReadPlan); 2] {
        let size = log.len() as u64;
        let first = BatchHeader::decode(&log).unwrap();
        std::fs::write(directory.join(format!("{:020}.log", 0)), &log[..on_disk]).unwrap();
        let mut local = plan(&Rc::new(Objects::default()));
        local.partition_dir =
            PartitionDirResolution::Resolved(directory.to_string_lossy().into_owned());
        local.segments = vec![PlacedSegment {
            local: LocalSegment::default(),
            start_offset: 0,
            end_offset: 1,
            max_timestamp: u64::MAX,
            size,
            holds_placed: false,
        }];

        let mut long_term = plan(objects);
        long_term.long_term = vec![ManifestSegment {
            start_offset: 0,
            end_offset: 1,
            start_timestamp: 0,
            end_timestamp: 0,
            max_timestamp: u64::MAX,
            size,
            crc32c: 0,
            hash: [0; iggy_object_store::SEGMENT_HASH_LEN],
        }];
        long_term.long_term_floor = Some(1);
        let index: Vec<u8> = [first.base_offset, first.base_timestamp, 0]
            .iter()
            .flat_map(|field| field.to_le_bytes())
            .collect();
        objects.held.borrow_mut().extend([
            (long_term_key(SegmentObject::Log), Bytes::from(log)),
            (long_term_key(SegmentObject::Index), Bytes::from(index)),
        ]);
        [("local", local), ("long-term", long_term)]
    }

    /// The key of `object` of the long-term segment of [`plans_of_segment`].
    fn long_term_key(object: SegmentObject) -> String {
        layout().long_term_key(&iggy_object_store::LongTermKey {
            prefix: plan(&Rc::default()).prefix,
            start_offset: 0,
            end_offset: 1,
            object,
        })
    }

    /// The header of a batch tells the read that a limit turns it away, so
    /// the read does not fetch the rest of it on a budget that has no room.
    #[compio::test]
    async fn given_a_batch_wider_than_the_limits_when_reading_should_stop_before_fetching_it() {
        let log = log_of_whole_batches(&[(0, 1 << 10), (0, 3 << 20)]);
        // Past every chunk that a read takes to find the width of a batch.
        let chunks_end = 2 * LONG_TERM_READ_BYTES;
        let directory = tempfile::tempdir().unwrap();
        let objects = Rc::new(Objects::default());
        // The rest of the wide batch is missing on disk, so a read of it
        // fails.
        let on_disk = usize::try_from(chunks_end).unwrap();

        let limit = usize::try_from(LONG_TERM_READ_BYTES).unwrap();
        for (name, mut plan) in plans_of_segment(log, on_disk, directory.path(), &objects) {
            plan.first_batch_limit = Some(limit);
            let from = |offset| MessageLookup::Offset {
                offset,
                count: 2,
                ceiling: 1,
            };
            let wide = plan.read(from(1), limit, usize::MAX, None).await;
            assert_eq!(wide.err(), Some(DiskFault::FirstBatchOverLimit), "{name}");
            let both = plan.read(from(0), limit, usize::MAX, None).await.unwrap();
            assert_eq!(both.batches.len(), 1, "{name}");
            assert!(both.truncated, "{name}");
        }
        let log_key = long_term_key(SegmentObject::Log);
        let asked = objects.asked.borrow();
        assert!(
            asked
                .iter()
                .filter(|(key, _)| *key == log_key)
                .all(|(_, range)| range.end < chunks_end),
            "{asked:?}"
        );
    }

    /// The three places a poll reads batches from: 1 KiB messages, one in a
    /// batch and, for the placed ones, one batch in a fresh object.
    fn plans_of_small_batches(
        count: usize,
        directory: &Path,
        objects: &Rc<Objects>,
    ) -> (usize, Vec<(&'static str, PlacedReadPlan)>) {
        const PAYLOAD: usize = 1 << 10;
        let log = log_of_whole_batches(&vec![(0, PAYLOAD); count]);
        let encoded = log.len() / count;
        let on_disk = log.len();
        let mut plans = Vec::from(plans_of_segment(log, on_disk, directory, objects));
        let mut placed = plan(objects);
        placed.resident = (0..count)
            .map(|offset| {
                let object_id = offset as u128 + 1;
                let (blob, mut batch) = object_of_messages(object_id, 1, PAYLOAD);
                batch.header.base_offset = offset as u64;
                objects
                    .held
                    .borrow_mut()
                    .insert(layout().fresh_key(object_id), blob);
                journal_entry(&batch)
            })
            .collect();
        plans.push(("placed", placed));
        (encoded, plans)
    }

    /// With an allocation of its own for each batch, a poll of 1 MiB ended
    /// after 252 of these batches. Its buffers have to fit the limit too.
    #[compio::test]
    async fn given_small_batches_when_a_read_fills_its_limit_should_spend_the_limit_on_the_batches()
    {
        const COUNT: usize = 800;
        const LIMIT: usize = 1 << 20;
        let directory = tempfile::tempdir().unwrap();
        let objects = Rc::new(Objects::default());
        let query = MessageLookup::Offset {
            offset: 0,
            count: u32::try_from(COUNT).unwrap(),
            ceiling: COUNT as u64 - 1,
        };

        let (encoded, plans) = plans_of_small_batches(COUNT, directory.path(), &objects);
        for (name, plan) in plans {
            let read = plan.read(query, LIMIT, usize::MAX, None).await.unwrap();

            assert!(read.truncated, "{name}");
            assert_eq!(
                read.batches.len(),
                LIMIT / (PREPARE_HEADER_SIZE + encoded),
                "{name}"
            );
            let buffers: std::collections::BTreeMap<_, _> = read
                .batches
                .iter()
                .map(|batch| (batch.allocation_id(), batch.backing_capacity()))
                .collect();
            assert!(
                buffers.values().sum::<usize>() <= LIMIT,
                "{name}: {buffers:?}"
            );
            for (offset, batch) in (0..).zip(&read.batches) {
                let batch = decode_prepare_slice_trusted(batch.as_slice()).unwrap();
                assert_eq!(batch.header.base_offset, offset, "{name}");
            }
        }
    }

    /// A read holds a batch stamped before the poll's start, which can still
    /// end after it, and no message of it counts.
    #[compio::test]
    async fn given_a_timestamp_poll_that_holds_a_batch_before_its_first_match_when_both_are_over_the_limit_should_stop()
     {
        const LEN: usize = 768 << 10;
        let log = log_of_whole_batches(&[(10, LEN), (20, LEN)]);
        // Each comes with a chunk of its own, and so in a buffer of its own.
        let both = 2 * pack_of(1, log.len() / 2);
        let directory = tempfile::tempdir().unwrap();
        let objects = Rc::new(Objects::default());
        let on_disk = log.len();
        let query = MessageLookup::Timestamp {
            timestamp: 15,
            first_offset: 0,
            count: 1,
            ceiling: 1,
        };

        for (name, mut plan) in plans_of_segment(log, on_disk, directory.path(), &objects) {
            for limit in [1 << 20, both - 1] {
                plan.first_batch_limit = Some(limit);
                let read = plan.read(query, limit, usize::MAX, None).await;
                assert_eq!(read.err(), Some(DiskFault::FirstBatchOverLimit), "{name}");
            }
            for limit in [Some(both), None] {
                plan.first_batch_limit = limit;
                let read = plan.read(query, both, usize::MAX, None).await.unwrap();
                assert_eq!(read.batches.len(), 2, "{name}, limit {limit:?}");
            }
        }
    }

    /// A whole segment from offset 0 of `size` bytes, with four index
    /// entries: offsets 0, 5, 9 and 12, stamped 10, 20, 20 and 30.
    fn indexed_segment(directory: &Path, size: u64) -> PlacedSegment {
        let entries: [[u64; 3]; 4] = [[0, 10, 0], [5, 20, 100], [9, 20, 200], [12, 30, 300]];
        let bytes: Vec<u8> = entries
            .iter()
            .flatten()
            .flat_map(|field| field.to_le_bytes())
            .collect();
        std::fs::write(directory.join(format!("{:0>20}.index", 0)), bytes).unwrap();
        PlacedSegment {
            local: LocalSegment::default(),
            start_offset: 0,
            end_offset: 14,
            max_timestamp: 30,
            size,
            holds_placed: false,
        }
    }

    fn by_timestamp(timestamp: u64) -> Wanted<'static> {
        Wanted::new(
            MessageLookup::Timestamp {
                timestamp,
                first_offset: 0,
                count: u32::MAX,
                ceiling: u64::MAX,
            },
            usize::MAX,
            usize::MAX,
        )
    }

    /// The walk of a whole local segment starts at the entry a lower-bound
    /// search finds, as the whole index read found it: the last at or before
    /// the offset, or the last stamped before the timestamp. No entry for a
    /// poll that starts at the segment's start, an entry past the bytes the
    /// segment counts, or an index that cannot be read.
    #[compio::test]
    async fn given_a_local_index_when_finding_where_a_walk_starts_should_take_the_lower_bound_entry()
     {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().to_str().unwrap();
        let segment = indexed_segment(directory.path(), 400);
        let entry_at = |offset| async move {
            local_index_entry(path, &segment, &Wanted::reading_from(offset, u64::MAX))
                .await
                .map(|entry| (entry.offset, entry.position))
        };

        assert_eq!(entry_at(0).await, None);
        assert_eq!(entry_at(7).await, Some((5, 100)));
        assert_eq!(entry_at(9).await, Some((9, 200)));
        assert_eq!(entry_at(14).await, Some((12, 300)));
        for (timestamp, expected) in [(0, None), (10, None), (20, Some(0)), (21, Some(9))] {
            let entry = local_index_entry(path, &segment, &by_timestamp(timestamp)).await;
            assert_eq!(entry.map(|entry| entry.offset), expected, "{timestamp}");
        }

        let short = indexed_segment(directory.path(), 300);
        let entry = local_index_entry(path, &short, &Wanted::reading_from(14, u64::MAX)).await;
        assert_eq!(entry, None, "past the bytes the segment counts");
        let elsewhere = tempfile::tempdir().unwrap();
        let entry = local_index_entry(
            elsewhere.path().to_str().unwrap(),
            &segment,
            &Wanted::reading_from(7, u64::MAX),
        )
        .await;
        assert_eq!(entry, None, "no index");
    }
}
