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

use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsStr;
use std::io;
use std::ops::Bound;
use std::path::{Path, PathBuf};

use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader};
use iggy_binary_protocol::linked::{self, LinkedStart};
use iggy_binary_protocol::placement::{self, PLACED_BATCH_SIZE, PlacedBatch};
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::MAX_TOPIC_SEGMENT_SIZE;
use server_common::disk_io::{BLOCK_SIZE, covering_extent};
use server_common::iobuf::{Frozen, IOV_MAX, Owned};
use server_common::{DISK_USAGE, DiskCharge, unreserved_bytes};

use super::direct::{Tail, verify_messages};
use super::{
    JournalState, KEPT_TAIL_SYNC_BYTES, PartitionPrepareJournal, REWRITE_EXTENT_BYTES,
    SegmentReference, StoredPrepare, encode_record_into, invalid, segment_path,
};
use crate::durable_storage::{
    DurableFile, DurableStorage, OpenMode, StorageEntry, read_direct_tail, write_padded,
};
use crate::write_back::WriteBackCursor;

pub(super) const SEGMENT_STATE_FLAG: usize = 99;
pub(super) const SEGMENT_STATE_OFFSET: usize = 128;
pub(super) const SEGMENT_STATE_BYTES: usize = 10 * size_of::<u64>();
/// The age roll's state: the bound and each cursor's first batch timestamp.
pub(super) const SEGMENT_AGE_BYTES: usize = 3 * size_of::<u64>();
/// Values of [`SEGMENT_STATE_FLAG`]. A layout that rolls by age writes its own
/// value, which builds without the age roll refuse, so they cannot open such a
/// WAL and roll its segments at different batches.
pub(super) const SEGMENTS_ABSENT: u8 = 0;
pub(super) const SEGMENTS_BY_SIZE: u8 = 1;
pub(super) const SEGMENTS_BY_SIZE_AND_AGE: u8 = 2;
/// The two layouts whose segments hold placed batches: a batch header and a
/// placement, with the messages in the object store. A build that only knows
/// batches refuses both values, so it cannot open such a WAL and walk a
/// placement as messages.
pub(super) const PLACED_SEGMENTS_BY_SIZE: u8 = 3;
pub(super) const PLACED_SEGMENTS_BY_SIZE_AND_AGE: u8 = 4;
/// The two layouts whose segments each hold one shape, whole or placed, with
/// the shape of the tail's and the checkpoint's segment in
/// [`SEGMENT_SHAPE_BYTES`]. A build that knows only one shape per partition
/// refuses both values, so it cannot open such a WAL and take a segment of
/// the other shape for its own.
pub(super) const EITHER_SEGMENTS_BY_SIZE: u8 = 5;
pub(super) const EITHER_SEGMENTS_BY_SIZE_AND_AGE: u8 = 6;
/// The shapes of the tail's and the checkpoint's segment, which only a layout
/// of [`SegmentBodies::Either`] keeps.
pub(super) const SEGMENT_SHAPE_BYTES: usize = 1;
const TAIL_PLACED: u8 = 1;
const CHECKPOINT_PLACED: u8 = 2;

const SEGMENT_RECOVERY_EXTENSION: &str = "log.tmp";

/// A whole-batch boundary. `next_offset` is the first offset after this prefix.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SegmentPosition {
    /// First message offset of the segment.
    pub start_offset: u64,
    /// Bytes of the segment up to this boundary.
    pub length: u64,
    /// First message offset after this boundary.
    pub next_offset: u64,
    /// Base timestamp of the segment's first batch. Kept only by a layout that
    /// rolls by age, zero otherwise, and meaningless while `length` is zero.
    pub first_timestamp: u64,
}

/// Whether the WAL checkpoint can still take another batch by size.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentCheckpointExtent {
    /// The next batch cannot extend the checkpoint's segment by size.
    Full,
    /// An append could still extend the checkpoint's segment by size.
    Underfilled,
}

/// What the batches in a partition's segments are.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SegmentBodies {
    /// Every segment holds whole batches.
    Whole,
    /// Every segment holds placed batches: a batch header and a placement,
    /// with the messages in the object store.
    Placed,
    /// Each segment holds one of the two, and a batch of the other shape
    /// than the tail's starts the next segment. The shape is in the
    /// replicated batch, so every replica rolls at the same batch.
    Either,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SegmentCursor {
    pub generation: u64,
    pub position: SegmentPosition,
    /// Whether the segment holds placed batches. Meaningless while
    /// `position.length` is zero: the first batch decides.
    pub placed: bool,
}

/// Recovery materialization ends at `checkpoint`; live polls use the partition's
/// committed segment size, which can advance beyond it within the durable tail.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct SegmentState {
    /// What the segments hold. Fixed when segment storage is enabled, except
    /// that a layout of one shape may widen to [`SegmentBodies::Either`]. A
    /// segment never mixes placed batches with whole ones.
    pub bodies: SegmentBodies,
    pub max_size: u64,
    /// Microseconds a batch's base timestamp may run past the active segment's
    /// first one before that batch starts the next segment.
    pub max_age: Option<u64>,
    pub next_generation: u64,
    pub tail: SegmentCursor,
    pub checkpoint: SegmentCursor,
    /// The segment planted at a reservation, which does not prove committed data.
    pub reserved_generation: Option<u64>,
}

/// An open segment file and how much of it its reservation covers. Without a
/// reservation `reserved_end` is 0, so all its writes take new space.
pub(super) struct SegmentFile<F> {
    file: F,
    tail: Tail,
    reserved_end: u64,
    write_back: WriteBackCursor,
}

pub(super) struct SegmentReader<F> {
    pub(super) key: (u64, u64),
    file: F,
    window: Option<(u64, Owned<BLOCK_SIZE>)>,
}

impl<F: DurableFile> SegmentReader<F> {
    pub(super) const fn new(key: (u64, u64), file: F) -> Self {
        Self {
            key,
            file,
            window: None,
        }
    }

    pub(super) async fn read_body(
        &mut self,
        position: u64,
        prepare_header: &PrepareHeader,
    ) -> io::Result<Owned<BLOCK_SIZE>> {
        let header = size_of::<PrepareHeader>();
        let length = prepare_header.size as usize;
        if self.file.is_direct() && length > REWRITE_EXTENT_BYTES {
            let mut prepare = Owned::with_capacity(length);
            prepare.extend_from_slice(bytemuck::bytes_of(prepare_header));
            return read_direct_tail(&self.file, position, prepare, length).await;
        }
        let mut prepare = Owned::zeroed(length);
        prepare.as_mut_slice()[..header].copy_from_slice(bytemuck::bytes_of(prepare_header));
        let body = &mut prepare.as_mut_slice()[header..];
        if !self.file.is_direct() {
            return self.file.read_aligned_tail(position, prepare, header).await;
        }
        let (start, skip, extent) = covering_extent(position, body.len())?;
        let (base, bytes) = match &mut self.window {
            Some((base, bytes))
                if *base <= position
                    && position + body.len() as u64 <= *base + bytes.as_slice().len() as u64 =>
            {
                (*base, bytes)
            }
            _ => {
                let bytes = self.file.read_aligned(start, extent).await?;
                let (_, bytes) = self.window.insert((start, bytes));
                (start, bytes)
            }
        };
        let offset =
            usize::try_from(start - base).map_err(|_| invalid("segment offset overflow"))? + skip;
        let source = bytes
            .as_slice()
            .get(offset..offset + body.len())
            .ok_or(io::ErrorKind::UnexpectedEof)?;
        body.copy_from_slice(source);
        Ok(prepare)
    }
}

impl<F> SegmentFile<F> {
    fn new(file: F, reserved_end: u64) -> Self {
        Self {
            file,
            tail: Tail::default(),
            reserved_end,
            write_back: WriteBackCursor::default(),
        }
    }
}

pub(super) struct PublicSegmentSweep {
    entries: Vec<StorageEntry>,
    from: u64,
    owned: BTreeSet<u64>,
}

impl PublicSegmentSweep {
    fn unowned(&self) -> impl Iterator<Item = (u64, &OsStr)> {
        self.entries.iter().filter_map(|entry| {
            if entry.directory {
                return None;
            }
            let name = entry.name.to_str()?;
            let offset = name
                .strip_suffix(".log")
                .or_else(|| name.strip_suffix(".index"))?
                .parse::<u64>()
                .ok()?;
            (offset >= self.from && !self.owned.contains(&offset))
                .then_some((offset, entry.name.as_os_str()))
        })
    }
}

impl<S: DurableStorage> PartitionPrepareJournal<S> {
    /// Enable segment body ownership after recovering the legacy committed view.
    /// The initial boundary must describe durable materialized messages only.
    ///
    /// `max_age` adds the age roll, and then `initial.first_timestamp` must be
    /// the first batch timestamp of a non-empty initial segment.
    ///
    /// # Errors
    /// Returns an error for inconsistent boundaries, a `max_size` or `max_age`
    /// differing from an already enabled layout, or a failed storage barrier.
    pub async fn enable_segment_storage(
        &mut self,
        initial: SegmentPosition,
        max_size: u64,
        max_age: Option<u64>,
    ) -> io::Result<()> {
        self.enable_segment_storage_of(initial, max_size, max_age, SegmentBodies::Whole)
            .await
    }

    /// [`Self::enable_segment_storage`] for a partition that places its
    /// batches: every message prepare carries a batch header and a placement,
    /// and that is what its segments hold.
    ///
    /// # Errors
    /// As [`Self::enable_segment_storage`], and for a layout that already
    /// holds whole batches.
    pub async fn enable_placed_segment_storage(
        &mut self,
        initial: SegmentPosition,
        max_size: u64,
        max_age: Option<u64>,
    ) -> io::Result<()> {
        self.enable_segment_storage_of(initial, max_size, max_age, SegmentBodies::Placed)
            .await
    }

    /// Whether the segments hold placed batches, `None` without segment
    /// storage. False for a layout of [`SegmentBodies::Either`].
    #[must_use]
    pub fn segments_placed(&self) -> Option<bool> {
        self.segment_bodies()
            .map(|bodies| bodies == SegmentBodies::Placed)
    }

    /// What the segments hold, `None` without segment storage.
    #[must_use]
    pub fn segment_bodies(&self) -> Option<SegmentBodies> {
        self.state.segment_storage.map(|segments| segments.bodies)
    }

    /// [`Self::enable_segment_storage`] for segments that each hold one
    /// shape, by what `bodies` says. With [`SegmentBodies::Either`] the shape
    /// of a non-empty initial segment is read from its first batch.
    ///
    /// A layout of one shape that is already enabled widens to
    /// [`SegmentBodies::Either`], since each of its segments holds one shape.
    ///
    /// # Errors
    /// As [`Self::enable_segment_storage`], and for a layout that holds
    /// another kind of batch than `bodies` allows.
    pub async fn enable_segment_storage_of(
        &mut self,
        initial: SegmentPosition,
        max_size: u64,
        max_age: Option<u64>,
        bodies: SegmentBodies,
    ) -> io::Result<()> {
        self.enable_segment_storage_at(initial, max_size, max_age, bodies, false)
            .await
    }

    /// Enable segment storage, marking the initial cursor if the caller
    /// planted an empty segment at a reserved append point.
    ///
    /// # Errors
    /// As [`Self::enable_segment_storage_of`], and if a reserved cursor is not empty.
    pub async fn enable_segment_storage_at(
        &mut self,
        initial: SegmentPosition,
        max_size: u64,
        max_age: Option<u64>,
        bodies: SegmentBodies,
        initial_reserved: bool,
    ) -> io::Result<()> {
        self.ensure_healthy()?;
        if let Some(segments) = self.state.segment_storage {
            if segments.max_size != max_size {
                return Err(invalid("segment size differs from the durable WAL layout"));
            }
            if segments.max_age != max_age {
                return Err(invalid(
                    "segment age bound differs from the durable WAL layout",
                ));
            }
            if segments.bodies == bodies {
                return Ok(());
            }
            if bodies != SegmentBodies::Either {
                return Err(invalid("segment bodies differ from the durable WAL layout"));
            }
            return self.widen_segment_bodies().await;
        }
        if !valid_segment_size(max_size)
            || !valid_segment_age(max_age)
            || !initial.valid()
            || (initial_reserved && initial.length != 0)
        {
            return Err(invalid("invalid initial segment boundary"));
        }
        let initial = initial.aged_by(max_age);
        let generation = self
            .entries
            .values()
            .filter_map(|entry| entry.reference)
            .map(|reference| reference.generation)
            .max()
            .map_or(Some(0), |generation| generation.checked_add(1))
            .ok_or_else(|| invalid("segment generation exhausted"))?;
        let cursor = SegmentCursor {
            generation,
            position: initial,
            placed: self.installed_segment_placed(bodies, initial).await?,
        };
        let segments = SegmentState {
            bodies,
            max_size,
            max_age,
            next_generation: generation
                .checked_add(1)
                .ok_or_else(|| invalid("segment generation exhausted"))?,
            tail: cursor,
            checkpoint: cursor,
            reserved_generation: initial_reserved.then_some(generation),
        };
        let state = JournalState {
            segment_references: true,
            segment_storage: Some(segments),
            ..self.state
        };
        let migrate = self.segment_migration_needed(segments).await?;
        self.poisoned = true;
        if initial.length > 0 {
            self.open_segment_file(
                generation,
                initial.start_offset,
                initial.length,
                self.preallocate_segments.then_some(max_size),
            )
            .await?;
            self.sync_segment_files().await?;
        }
        self.file.sync().await?;
        // Upgrade before any uncommitted body reaches an offset-named file.
        self.publish(&state).await?;
        self.state = state;
        self.durable_head = state.head;
        self.poisoned = false;
        if migrate {
            self.rewrite(
                self.state.checkpoint,
                self.state.checkpoint_checksum,
                None,
                None,
            )
            .await?;
            self.reserve_recovered_tail().await;
        }
        Ok(())
    }

    /// Widen a layout of one shape to [`SegmentBodies::Either`]. Its cursors
    /// keep the shape every segment of it holds.
    async fn widen_segment_bodies(&mut self) -> io::Result<()> {
        let Some(segments) = self.state.segment_storage else {
            return Err(invalid("segment storage is not enabled"));
        };
        let state = JournalState {
            segment_storage: Some(SegmentState {
                bodies: SegmentBodies::Either,
                ..segments
            }),
            ..self.state
        };
        self.poisoned = true;
        // The frontier names the records, so they go to disk first.
        self.sync_segment_files().await?;
        self.file.sync().await?;
        self.publish(&state).await?;
        self.state = state;
        self.durable_head = state.head;
        self.poisoned = false;
        Ok(())
    }

    /// Whether the segment at `initial` holds placed batches: what its layout
    /// says, or for a layout of either shape, what its first batch says.
    async fn installed_segment_placed(
        &self,
        bodies: SegmentBodies,
        initial: SegmentPosition,
    ) -> io::Result<bool> {
        Ok(match bodies {
            SegmentBodies::Whole => false,
            SegmentBodies::Placed => true,
            SegmentBodies::Either => {
                initial.length > 0 && self.public_segment_placed(initial.start_offset).await?
            }
        })
    }

    /// Whether the first batch of the segment named `start_offset` is
    /// placed. The flag sits in the batch header, which both shapes open
    /// with.
    async fn public_segment_placed(&self, start_offset: u64) -> io::Result<bool> {
        let path = self
            .segment_directory()?
            .join(format!("{start_offset:020}.log"));
        let file = self.storage.open_data(&path, OpenMode::Read).await?;
        let header = file.read(0, BATCH_HEADER_SIZE).await?;
        if header.len() != BATCH_HEADER_SIZE {
            return Err(invalid("segment is shorter than its first batch header"));
        }
        Ok(placement::is_placed(&header))
    }

    /// The segment boundary at the checkpoint, or `None` when the WAL does not
    /// own segment storage.
    pub const fn segment_checkpoint(&self) -> Option<SegmentPosition> {
        match self.state.segment_storage {
            Some(segments) => Some(segments.checkpoint.position),
            None => None,
        }
    }

    /// The physical append cursor, which can be ahead of the checkpoint.
    #[must_use]
    pub const fn segment_tail(&self) -> Option<SegmentPosition> {
        match self.state.segment_storage {
            Some(segments) => Some(segments.tail.position),
            None => None,
        }
    }

    /// Private segment name a reanchor after replay will need, if it moves the WAL.
    #[must_use]
    pub fn reanchor_segment_path(&self, next_offset: u64) -> Option<PathBuf> {
        let segments = self.state.segment_storage?;
        (segments.tail.position.next_offset < next_offset)
            .then(|| segment_path(&self.directory, segments.next_generation, next_offset))
    }

    /// A full checkpoint cannot receive another body even after tail rewind.
    #[must_use]
    pub const fn segment_checkpoint_is_full(&self) -> bool {
        matches!(
            self.state.segment_storage,
            Some(segments) if segments.checkpoint.position.length >= segments.max_size
        )
    }

    /// Whether the checkpoint is still an empty append point at a reservation.
    #[must_use]
    pub const fn segment_checkpoint_is_reserved(&self) -> bool {
        matches!(self.state.segment_storage, Some(segments)
            if segments.checkpoint.position.length == 0
                && matches!(segments.reserved_generation, Some(generation)
                    if generation == segments.checkpoint.generation))
    }

    /// Move the physical append point over a reserved offset gap.
    /// The complete preceding chain must already be durably checkpointed.
    ///
    /// # Errors
    /// Returns an error for an uncheckpointed tail, a regressing offset, or a failed barrier.
    pub async fn reanchor_segment_storage(&mut self, next_offset: u64) -> io::Result<()> {
        self.ensure_healthy()?;
        let segments = self
            .state
            .segment_storage
            .ok_or_else(|| invalid("segment storage is not enabled"))?;
        if self.state.checkpoint != self.state.head || self.durable_head != self.state.head {
            return Err(invalid("cannot reanchor an uncheckpointed segment tail"));
        }
        if next_offset < segments.tail.position.next_offset {
            return Err(invalid(
                "reserved segment offset regresses the physical tail",
            ));
        }
        if next_offset == segments.tail.position.next_offset {
            return Ok(());
        }
        self.publish_empty_segment_checkpoint(segments, next_offset, true)
            .await
            .map(|_| ())
    }

    /// Record that recovery proved the existing empty checkpoint is a reservation.
    ///
    /// # Errors
    /// The WAL has a pending tail, its cursor differs, or publication fails.
    pub async fn mark_reserved_checkpoint(&mut self, next_offset: u64) -> io::Result<()> {
        self.ensure_healthy()?;
        let mut segments = self
            .state
            .segment_storage
            .ok_or_else(|| invalid("segment storage is not enabled"))?;
        if self.state.checkpoint != self.state.head
            || self.durable_head != self.state.head
            || segments.tail != segments.checkpoint
            || segments.checkpoint.position.length != 0
            || segments.checkpoint.position.next_offset != next_offset
            || next_offset == 0
        {
            return Err(invalid(
                "WAL does not hold the expected empty reserved checkpoint",
            ));
        }
        if !self.segment_checkpoint_is_reserved() {
            segments.reserved_generation = Some(segments.checkpoint.generation);
            self.poisoned = true;
            self.replace_frontier(&JournalState {
                segment_storage: Some(segments),
                ..self.state
            })
            .await?;
            self.poisoned = false;
        }
        Ok(())
    }

    /// Roll a verified seal without consuming retained control prepares. They
    /// can be replayed or rewound against either physical segment boundary.
    ///
    /// # Errors
    /// Returns an error if the caller's verified boundary is not the durable
    /// tail, if the successor contains bytes, or if a barrier fails.
    pub async fn roll_sealed_checkpoint(
        &mut self,
        checkpoint: SegmentPosition,
    ) -> io::Result<SegmentPosition> {
        self.ensure_healthy()?;
        let segments = self
            .state
            .segment_storage
            .ok_or_else(|| invalid("segment storage is not enabled"))?;
        if checkpoint.length == 0
            || segments.checkpoint.position != checkpoint
            || segments.tail != segments.checkpoint
            || self.durable_head != self.state.head
            || self
                .entries
                .range((Bound::Excluded(self.state.checkpoint), Bound::Unbounded))
                .any(|(_, entry)| {
                    matches!(
                        entry.operation,
                        Operation::SendMessages | Operation::RollSegment
                    )
                })
        {
            return Err(invalid(
                "cannot roll a seal across a pending segment change or an undurable tail",
            ));
        }
        let next_offset = checkpoint.next_offset;
        self.check_empty_segment_successor(next_offset).await?;
        let retained = segment_path(&self.directory, segments.next_generation, next_offset);
        if self.storage.exists(&retained).await? {
            return Err(io::Error::other(
                "could not reclaim the unowned segment generation",
            ));
        }
        self.publish_empty_segment_checkpoint(segments, next_offset, false)
            .await
    }

    /// The retained, committed boundary that can move the checkpoint off a seal.
    #[must_use]
    pub fn committed_segment_successor(&self, through_op: u64) -> Option<SegmentPosition> {
        self.committed_successor_cursor(through_op, None)
            .map(|(cursor, _, _)| cursor.position)
    }

    /// Move the physical checkpoint off an underfilled segment before sealing
    /// it, or off a pinned reservation before retiring it. The operation
    /// checkpoint is unchanged, so replay can lose the commit witness without
    /// ever appending to the seal.
    ///
    /// # Errors
    /// An unproved successor or a failed WAL barrier.
    pub async fn pin_seal_successor<F>(
        &mut self,
        segment: SegmentPosition,
        planted_start: u64,
        through_op: u64,
        max_size: u64,
        anchor_gap: impl FnOnce(SegmentPosition) -> F,
    ) -> io::Result<()>
    where
        F: std::future::Future<Output = io::Result<()>>,
    {
        self.ensure_healthy()?;
        let Some(segments) = self.state.segment_storage else {
            return Ok(());
        };
        let checkpoint = segments.checkpoint.position;
        if checkpoint.start_offset != segment.start_offset
            || checkpoint.length != segment.length
            || checkpoint.next_offset != segment.next_offset
            || checkpoint.length >= segments.max_size.max(max_size)
            || (checkpoint.length == 0
                && segments.reserved_generation != Some(segments.checkpoint.generation))
        {
            return Ok(());
        }
        let plan = self
            .committed_successor_cursor(through_op, Some(planted_start))
            .ok_or_else(|| invalid("cannot seal a checkpoint without a committed successor"))?;
        self.pin_successor(segments, plan, anchor_gap)
            .await
            .map(|_| ())
    }

    // The optional op is the first body after a gap. The last flag says the
    // successor is an empty roll, which may not have either file name yet.
    fn committed_successor_cursor(
        &self,
        through_op: u64,
        requested_start: Option<u64>,
    ) -> Option<(SegmentCursor, Option<u64>, bool)> {
        let segments = self.state.segment_storage?;
        let checkpoint = segments.checkpoint;
        if through_op <= self.state.checkpoint
            || (checkpoint.position.length == 0
                && (requested_start.is_none()
                    || segments.reserved_generation != Some(checkpoint.generation)))
        {
            return None;
        }
        let next_offset = checkpoint.position.next_offset;
        let mut changes = self
            .entries
            .range((Bound::Excluded(self.state.checkpoint), Bound::Unbounded))
            .filter(|(_, entry)| entry.reference.is_some() || entry.next_offset.is_some());
        let (&op, first) = changes.next()?;
        if op > through_op {
            return None;
        }
        let from_body = |body_op, reference: SegmentReference, entry: &StoredPrepare| {
            let start = reference.start_offset;
            let gap = start > next_offset && entry.gap_start == Some(next_offset);
            if (start != next_offset && !gap)
                || reference.position != 0
                || reference.generation == checkpoint.generation
            {
                return None;
            }
            Some((
                SegmentCursor {
                    generation: reference.generation,
                    position: SegmentPosition {
                        start_offset: start,
                        next_offset: start,
                        ..Default::default()
                    },
                    placed: entry.placed,
                },
                gap.then_some(body_op),
                false,
            ))
        };
        let plan = if let Some(reference) = first.reference {
            from_body(op, reference, first)?
        } else {
            if first.operation != Operation::RollSegment || first.next_offset != Some(next_offset) {
                return None;
            }
            let mut body = None;
            for (&body_op, entry) in changes {
                if let Some(reference) = entry.reference {
                    body = Some(from_body(body_op, reference, entry)?);
                    break;
                }
                if entry.operation != Operation::RollSegment
                    || entry.next_offset != Some(next_offset)
                {
                    return None;
                }
            }
            match body {
                Some(plan @ (_, None, _)) => plan,
                Some(plan @ (_, Some(body_op), _))
                    if body_op <= through_op && requested_start != Some(next_offset) =>
                {
                    plan
                }
                Some(_) => {
                    // The roll is committed, but replay must still start here.
                    // No body names the empty generation, so allocate a new one.
                    let mut allocation = segments;
                    let cursor = allocation
                        .allocate(
                            SegmentPosition {
                                start_offset: next_offset,
                                next_offset,
                                ..Default::default()
                            },
                            checkpoint.placed,
                        )
                        .ok()?;
                    (cursor, None, true)
                }
                None if segments.tail.position.start_offset == next_offset
                    && segments.tail.position.length == 0
                    && segments.tail.generation != checkpoint.generation =>
                {
                    (segments.tail, None, true)
                }
                None => return None,
            }
        };
        if requested_start.is_some_and(|start| plan.0.position.start_offset != start) {
            return None;
        }
        Some(plan)
    }

    /// Pin the segment cursor at the start of the committed successor,
    /// without advancing the applied op or removing prepares from replay.
    ///
    /// # Errors
    /// Returns an error if the boundary is not durable or cannot be published.
    pub async fn pin_committed_successor<F>(
        &mut self,
        through_op: u64,
        anchor_gap: impl FnOnce(SegmentPosition) -> F,
    ) -> io::Result<SegmentPosition>
    where
        F: std::future::Future<Output = io::Result<()>>,
    {
        self.ensure_healthy()?;
        let segments = self
            .state
            .segment_storage
            .ok_or_else(|| invalid("segment storage is not enabled"))?;
        let plan = self
            .committed_successor_cursor(through_op, None)
            .filter(|_| self.durable_head == self.state.head)
            .ok_or_else(|| invalid("no durable committed successor at the checkpoint boundary"))?;
        self.pin_successor(segments, plan, anchor_gap).await
    }

    async fn pin_successor<F>(
        &mut self,
        mut segments: SegmentState,
        (successor, gap_op, empty): (SegmentCursor, Option<u64>, bool),
        anchor_gap: impl FnOnce(SegmentPosition) -> F,
    ) -> io::Result<SegmentPosition>
    where
        F: std::future::Future<Output = io::Result<()>>,
    {
        let start = successor.position.start_offset;
        let previous = segments.checkpoint.position;
        let old_next = previous.next_offset;
        if empty && successor.generation == segments.next_generation {
            segments.next_generation = segments
                .next_generation
                .checked_add(1)
                .ok_or_else(|| invalid("segment generation exhausted"))?;
        }
        segments.checkpoint = successor;
        // The gap advances the append point, but it does not commit offsets.
        segments.reserved_generation = gap_op.map(|_| successor.generation);
        if !segments.valid() {
            return Err(invalid("invalid durable segment boundaries"));
        }
        let state = JournalState {
            segment_storage: Some(segments),
            ..self.state
        };
        let public = self.segment_directory()?.join(format!("{start:020}.log"));
        let retained = successor.path(&self.directory);
        let mismatched_links =
            || invalid("committed segment successor has missing or mismatched links");
        if previous.length == 0 {
            self.check_empty_segment_successor(previous.start_offset)
                .await?;
        }
        if empty {
            self.check_empty_segment_successor(start).await?;
            self.check_empty_public_segment(&retained).await?;
            if self.storage.exists(&public).await?
                && self.storage.exists(&retained).await?
                && !self.storage.same_file(&retained, &public).await?
            {
                return Err(mismatched_links());
            }
            self.poisoned = true;
            let reserve = (self.preallocate_segments && successor.key() == segments.tail.key())
                .then_some(segments.max_size);
            self.open_segment_file(successor.generation, start, 0, reserve)
                .await?;
            if !self.storage.exists(&public).await? {
                self.storage.hard_link(&retained, &public).await?;
                self.storage
                    .sync_directory(self.segment_directory()?)
                    .await?;
            }
        }
        if !self.storage.same_file(&retained, &public).await? {
            return Err(mismatched_links());
        }
        // From here an error can leave an anchor or link changed without a
        // corresponding frontier. Reopen before attempting any other writes.
        self.poisoned = true;
        if gap_op.is_some() {
            anchor_gap(successor.position).await?;
        }
        // A later cut can lose the commit witness but cannot reopen the seal.
        if previous.length == 0 {
            // The old slot can still restore this empty name from its
            // generation. Keep its anchor until the rotation retires it.
            let old_public = self
                .segment_directory()?
                .join(format!("{old_next:020}.log"));
            self.remove_segment_name(&old_public).await?;
            self.storage
                .sync_directory(self.segment_directory()?)
                .await?;
        }
        // A pin adds no prepare that could reconstruct it from the previous
        // slot. Replace both atomically so even a crash before sealing cannot
        // leave a rebooted writer with a fallback cursor behind a future seal.
        self.replace_frontier(&state).await?;
        if let Some(op) = gap_op {
            // Roll records store no offset. Match what an open will derive
            // from the new checkpoint if a rewrite runs before the next open.
            for (_, entry) in self
                .entries
                .range_mut((Bound::Excluded(self.state.checkpoint), Bound::Excluded(op)))
            {
                if entry.operation == Operation::RollSegment && entry.next_offset == Some(old_next)
                {
                    entry.next_offset = Some(successor.position.start_offset);
                }
            }
        }
        self.poisoned = false;
        Ok(successor.position)
    }

    pub(super) async fn preflight_segment_sweep(
        &self,
        committed_frontier: u64,
        protect_seal: &dyn Fn(SegmentPosition, SegmentCheckpointExtent) -> bool,
    ) -> io::Result<Option<PublicSegmentSweep>> {
        let Some(segments) = self.state.segment_storage else {
            return Ok(None);
        };
        let tail = segments.tail.position;
        let wal_is_behind = committed_frontier > tail.next_offset;
        if wal_is_behind {
            if tail.length == 0 {
                self.check_empty_segment_successor(tail.start_offset)
                    .await?;
            } else {
                self.check_recovered_public_tail(segments.tail).await?;
            }
        }
        let checkpoint = segments.checkpoint.position;
        let extent = if self.segment_checkpoint_is_full() {
            SegmentCheckpointExtent::Full
        } else {
            SegmentCheckpointExtent::Underfilled
        };
        let protected = checkpoint.length > 0 && protect_seal(checkpoint, extent);
        let gap_successor = protected
            .then(|| self.committed_segment_successor(self.state.head))
            .flatten()
            .filter(|successor| successor.start_offset > checkpoint.next_offset);
        let tail_on_seal = protected && tail.start_offset == checkpoint.start_offset;
        // WAL recovery can truncate the sealed log itself before the segment scan sees it.
        if !wal_is_behind
            && (tail_on_seal
                || gap_successor
                    .is_some_and(|successor| successor.start_offset == tail.start_offset))
        {
            self.check_recovered_public_tail(segments.tail).await?;
        }
        let protect_all_unowned = wal_is_behind || tail_on_seal;
        if !protect_all_unowned && gap_successor.is_none() {
            return Ok(None);
        }
        // A later successor can begin above a gap. Inspect every unowned
        // file the boot sweep would remove before unlinking any of them.
        let parent = self.segment_directory()?;
        let sweep = self.plan_segment_sweep(parent, segments).await?;
        for (offset, name) in sweep.unowned() {
            if protect_all_unowned
                || gap_successor.is_some_and(|successor| offset < successor.start_offset)
            {
                self.check_empty_public_segment(&parent.join(name)).await?;
            }
        }
        Ok(Some(sweep))
    }

    async fn check_recovered_public_tail(&self, cursor: SegmentCursor) -> io::Result<()> {
        let public = self
            .segment_directory()?
            .join(format!("{:020}.log", cursor.position.start_offset));
        let file = match self.storage.open_data(&public, OpenMode::Read).await {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(error) => return Err(error),
        };
        let length = file.length().await?;
        if length == 0 {
            return Ok(());
        }
        // A stale WAL must not replace a nonempty inode installed over its
        // older hard link, even if the installed log has the same size.
        if !self
            .storage
            .same_file(&public, &cursor.path(&self.directory))
            .await?
        {
            return Err(would_replace_segment(&public));
        }
        let end = cursor.position.length;
        if length <= end {
            return Ok(());
        }
        // Direct appends pad the last block. The buffered recovery pass must
        // recognize that layout too, without discarding a newer nonzero suffix.
        if end.checked_next_multiple_of(BLOCK_SIZE as u64) == Some(length)
            && let Ok(padding) = usize::try_from(length - end)
            && file.read(end, padding).await?.iter().all(|&byte| byte == 0)
        {
            return Ok(());
        }
        Err(would_replace_segment(&public))
    }

    async fn check_empty_segment_successor(&self, next_offset: u64) -> io::Result<()> {
        let directory = self.segment_directory()?;
        for extension in ["log", "index"] {
            self.check_empty_public_segment(
                &directory.join(format!("{next_offset:020}.{extension}")),
            )
            .await?;
        }
        Ok(())
    }

    async fn check_empty_public_segment(&self, path: &Path) -> io::Result<()> {
        match self.storage.open(path, OpenMode::Read).await {
            Ok(file) if file.length().await? > 0 => {
                return Err(would_replace_segment(path));
            }
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn publish_empty_segment_checkpoint(
        &mut self,
        mut segments: SegmentState,
        next_offset: u64,
        reserved: bool,
    ) -> io::Result<SegmentPosition> {
        let previous = segments.tail;
        segments.reset_position(
            SegmentPosition {
                start_offset: next_offset,
                length: 0,
                next_offset,
                first_timestamp: 0,
            },
            segments.tail.placed,
        )?;
        segments.reserved_generation = reserved.then_some(segments.checkpoint.generation);
        let state = JournalState {
            segment_storage: Some(segments),
            ..self.state
        };
        self.poisoned = true;
        self.seal_direct_segment(previous.key(), previous.position.length)
            .await?;
        if reserved {
            self.unlink_passed_tail_name(next_offset, false).await?;
        }
        // The empty file and its links must survive before a frontier can
        // name them. An older slot still names the old segment and treats
        // these names as unowned on restart.
        self.open_segment_file(
            segments.tail.generation,
            next_offset,
            0,
            self.preallocate_segments.then_some(segments.max_size),
        )
        .await?;
        self.publish(&state).await?;
        self.state = state;
        self.retain_active_segment_file();
        self.poisoned = false;
        Ok(segments.checkpoint.position)
    }

    /// Where the body of the prepare `header` names lives, when the WAL holds
    /// that prepare durably (see [`Self::contains`]) and its body is in a segment.
    pub fn segment_reference(&self, header: &PrepareHeader) -> Option<SegmentReference> {
        if !self.contains(header) {
            return None;
        }
        self.entries
            .get(&header.op)
            .and_then(|entry| entry.reference)
    }

    /// Completed body writes at or above `from_op`, in operation order.
    /// These references can precede durable publication.
    pub fn written_segment_references(
        &self,
        from_op: u64,
    ) -> impl Iterator<Item = (u64, SegmentReference)> + '_ {
        self.entries
            .range(from_op..)
            .filter_map(|(&op, entry)| entry.reference.map(|reference| (op, reference)))
    }

    /// Install a transferred checkpoint after all replacement segment files are durable.
    /// The replacement establishes its own segment size; it does not extend the old layout.
    ///
    /// # Errors
    /// Returns an error if the checkpoint contradicts the installed bytes or a barrier fails.
    #[expect(
        clippy::too_many_arguments,
        reason = "the checkpoint (op, checksum, prepare) and the installed segment layout \
                  (boundary, size, age, placement) are independent inputs of one install"
    )]
    pub async fn reset_with_segment_checkpoint(
        &mut self,
        op: u64,
        checksum: Option<u128>,
        prepare: Option<Frozen<4096>>,
        initial: SegmentPosition,
        max_size: u64,
        max_age: Option<u64>,
        bodies: SegmentBodies,
    ) -> io::Result<()> {
        self.reset_with_segment_checkpoint_at(
            op, checksum, prepare, initial, max_size, max_age, bodies, false,
        )
        .await
    }

    /// Install a checkpoint whose empty cursor may be a reserved append position.
    ///
    /// # Errors
    /// As [`Self::reset_with_segment_checkpoint`], or if a reservation names data.
    #[expect(
        clippy::too_many_arguments,
        reason = "the checkpoint and the installed segment layout are independent inputs"
    )]
    pub async fn reset_with_segment_checkpoint_at(
        &mut self,
        op: u64,
        checksum: Option<u128>,
        prepare: Option<Frozen<4096>>,
        initial: SegmentPosition,
        max_size: u64,
        max_age: Option<u64>,
        bodies: SegmentBodies,
        reserved: bool,
    ) -> io::Result<()> {
        self.ensure_healthy()?;
        if !initial.valid()
            || (reserved && initial.length != 0)
            || !valid_segment_size(max_size)
            || !valid_segment_age(max_age)
        {
            return Err(invalid("invalid installed segment boundary"));
        }
        // What a partition's segments hold changes only by widening to either
        // shape, an install included.
        if self
            .state
            .segment_storage
            .is_some_and(|segments| segments.bodies != bodies && bodies != SegmentBodies::Either)
        {
            return Err(invalid("segment bodies differ from the durable WAL layout"));
        }
        let initial = initial.aged_by(max_age);
        if let Some(prepare) = &prepare {
            let header = self.validate_checkpoint_prepare(prepare)?;
            if header.op != op || Some(header.checksum) != checksum {
                return Err(invalid("installed checkpoint prepare identity mismatch"));
            }
        }
        let generation = self
            .state
            .segment_storage
            .map_or(0, |segments| segments.next_generation);
        let cursor = SegmentCursor {
            generation,
            position: initial,
            placed: self.installed_segment_placed(bodies, initial).await?,
        };
        let mut segments = SegmentState {
            bodies,
            max_size,
            max_age,
            next_generation: generation
                .checked_add(1)
                .ok_or_else(|| invalid("segment generation exhausted"))?,
            tail: cursor,
            checkpoint: cursor,
            reserved_generation: reserved.then_some(generation),
        };
        self.verify_installed_segment_file(initial).await?;
        self.poisoned = true;
        self.truncated_tail_name = None;
        self.open_segment_file(generation, initial.start_offset, initial.length, None)
            .await?;
        let installed = self
            .segment_files
            .get_mut(&(generation, initial.start_offset))
            .ok_or_else(|| invalid("installed segment handle is absent"))?;
        if installed.file.length().await? != initial.length {
            return Err(invalid(
                "installed segment size differs from its checkpoint",
            ));
        }
        if self.preallocate_segments {
            installed.reserved_end = installed
                .file
                .preallocate(&cursor.path(&self.directory), max_size)
                .await;
        }
        let checkpoint_prepare = if let Some(prepare) = prepare {
            let header = self.validate_checkpoint_prepare(&prepare)?;
            let reference = if header.operation == Operation::SendMessages {
                self.installed_checkpoint_reference(
                    &mut segments,
                    &prepare,
                    &header,
                    op,
                    generation,
                    initial,
                )
                .await?
            } else {
                None
            };
            Some((prepare, header.operation, reference))
        } else {
            None
        };
        self.sync_segment_files().await?;
        self.storage.sync_directory(&self.directory).await?;
        self.state.segment_references = true;
        self.state.segment_storage = Some(segments);
        self.state.checkpoint = op;
        self.state.anchor_known = checksum.is_some();
        self.state.clear_certificate();
        self.rewrite(op, checksum.unwrap_or(0), Some(0), checkpoint_prepare)
            .await
    }

    async fn verify_installed_segment_file(&self, initial: SegmentPosition) -> io::Result<()> {
        let path = self
            .segment_directory()?
            .join(format!("{:020}.log", initial.start_offset));
        match self.storage.open_data(&path, OpenMode::Read).await {
            Ok(file) if file.length().await? != initial.length => Err(invalid(
                "installed segment size differs from its checkpoint",
            )),
            Ok(_) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound && initial.length == 0 => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Where the body of a message prepare installed as the checkpoint lives:
    /// at the end of the installed segment, in the reference the WAL already
    /// holds for it, or in a new retained segment file this writes and syncs.
    async fn installed_checkpoint_reference(
        &mut self,
        segments: &mut SegmentState,
        prepare: &Frozen<4096>,
        header: &PrepareHeader,
        op: u64,
        generation: u64,
        initial: SegmentPosition,
    ) -> io::Result<Option<SegmentReference>> {
        let batch = decode_batch(prepare.as_slice())?;
        let body_length = body_length(prepare.as_slice());
        if initial.length >= body_length
            && batch_next_offset(prepare.as_slice())? == initial.next_offset
        {
            let reference = SegmentReference {
                generation,
                start_offset: initial.start_offset,
                position: initial.length - body_length,
                length: body_length,
            };
            let file = &self
                .segment_files
                .get(&(generation, initial.start_offset))
                .ok_or_else(|| invalid("installed segment handle is absent"))?
                .file;
            if file
                .read(
                    reference.position,
                    prepare.len() - size_of::<PrepareHeader>(),
                )
                .await?
                != prepare.as_slice()[size_of::<PrepareHeader>()..]
            {
                return Err(invalid(
                    "checkpoint prepare differs from installed segment bytes",
                ));
            }
            Ok(Some(reference))
        } else if let Some(reference) = self
            .entries
            .get(&op)
            .filter(|entry| entry.checksum == header.checksum)
            .and_then(|entry| entry.reference)
        {
            Ok(Some(reference))
        } else {
            let retained = segments.allocate(
                SegmentPosition {
                    start_offset: batch.base_offset,
                    length: body_length,
                    next_offset: batch_next_offset(prepare.as_slice())?,
                    first_timestamp: 0,
                },
                is_placed(prepare.as_slice()),
            )?;
            let reference = SegmentReference {
                generation: retained.generation,
                start_offset: batch.base_offset,
                position: 0,
                length: body_length,
            };
            let path = reference.path(&self.directory);
            self.unlink_obsolete_segment(&path).await?;
            let mut file = self.storage.open_data(&path, OpenMode::Create).await?;
            let charge = DISK_USAGE.charge((prepare.len() - size_of::<PrepareHeader>()) as u64);
            file.write_frozen(0, prepare.slice(size_of::<PrepareHeader>()..))
                .await?;
            // Settled before the fsync, so a sample taken during it
            // does not count the bytes twice.
            drop(charge);
            file.sync().await?;
            Ok(Some(reference))
        }
    }

    pub(super) async fn migrate_segment_prepares(&mut self) -> io::Result<()> {
        if let Some(segments) = self.state.segment_storage
            && self.segment_migration_needed(segments).await?
        {
            self.rewrite(
                self.state.checkpoint,
                self.state.checkpoint_checksum,
                None,
                None,
            )
            .await?;
        }
        Ok(())
    }

    async fn segment_migration_needed(&self, mut segments: SegmentState) -> io::Result<bool> {
        let mut convertible = false;
        for entry in self.entries.values() {
            if entry.reference.is_some() {
                continue;
            }
            let (header, _, prepare, _) = self
                .read_record(entry.position, self.state.length, &mut None)
                .await?;
            if header.operation == Operation::SendMessages
                && decode_batch(prepare.as_slice())?.base_offset
                    >= segments.tail.position.next_offset
            {
                // Replay trusts referenced messages. An inline record gains
                // its first reference here, after the initial WAL scan.
                if !is_placed(prepare.as_slice()) {
                    verify_messages(prepare.as_slice(), self.file.is_direct()).await?;
                }
                let _: (Option<SegmentReference>, Option<u64>) =
                    segments.reserve(&header, prepare.as_slice())?;
                convertible = true;
            }
        }
        Ok(convertible)
    }

    pub(super) async fn write_segment_bodies(
        &mut self,
        prepares: &[Frozen<4096>],
        records: &[(u64, StoredPrepare, usize)],
        reserved: Option<SegmentState>,
    ) -> io::Result<()> {
        let (Some(previous), Some(reserved)) = (self.state.segment_storage, reserved) else {
            return Ok(());
        };
        let mut key = previous.tail.key();
        let mut length = previous.tail.position.length;
        let mut bodies = records
            .iter()
            .filter_map(|(_, record, index)| record.reference.map(|reference| (reference, *index)))
            .peekable();
        while let Some((first, index)) = bodies.next() {
            let next = (first.generation, first.start_offset);
            if next != key {
                self.seal_direct_segment(key, length).await?;
                key = next;
            }
            let mut buffers = Vec::with_capacity(records.len().min(IOV_MAX));
            buffers.push(prepares[index].slice(size_of::<PrepareHeader>()..));
            let mut end = first.position + first.length;
            while buffers.len() < IOV_MAX {
                let Some(&(reference, next_index)) = bodies.peek() else {
                    break;
                };
                if reference.generation != first.generation
                    || reference.start_offset != first.start_offset
                    || reference.position != end
                {
                    break;
                }
                end += reference.length;
                buffers.push(prepares[next_index].slice(size_of::<PrepareHeader>()..));
                let _: Option<(SegmentReference, usize)> = bodies.next();
            }
            let (_charge, segment) = self.charged_segment_writing_file(first, end).await?;
            if segment.file.is_direct() {
                segment
                    .tail
                    .append(&mut segment.file, first.position, &buffers)
                    .await?;
            } else {
                segment
                    .file
                    .write_frozen_vectored(first.position, buffers)
                    .await?;
            }
            length = end;
        }
        // A RollSegment record can leave the new tail empty. Its predecessor
        // still needs an exact durable length before the WAL names that tail.
        if key != reserved.tail.key() {
            self.seal_direct_segment(key, length).await?;
        }
        Ok(())
    }

    async fn seal_direct_segment(&mut self, key: (u64, u64), length: u64) -> io::Result<()> {
        if let Some(segment) = self.segment_files.get_mut(&key)
            && segment.file.is_direct()
            && length != 0
        {
            segment.tail.seal(&segment.file, length).await?;
        }
        Ok(())
    }

    pub(super) async fn write_segment_body(
        &mut self,
        reference: SegmentReference,
        prepare: &Frozen<4096>,
    ) -> io::Result<()> {
        let end = reference.position + (prepare.len() - size_of::<PrepareHeader>()) as u64;
        let (_charge, segment) = self.charged_segment_writing_file(reference, end).await?;
        segment.tail = Tail::default();
        segment
            .file
            .write_frozen(
                reference.position,
                prepare.slice(size_of::<PrepareHeader>()..),
            )
            .await?;
        // A positioned direct write trims its padding and can release
        // preallocated blocks. Re-reserve only after the final migration write.
        if segment.file.is_direct() && !end.is_multiple_of(BLOCK_SIZE as u64) {
            segment.reserved_end = 0;
        }
        Ok(())
    }

    /// Opens the segment `reference` writes into, which reserves a new one, and
    /// charges the bytes of `reference.position..end` that its reservation does
    /// not cover. Hold the charge until the write finishes or fails.
    async fn charged_segment_writing_file(
        &mut self,
        reference: SegmentReference,
        end: u64,
    ) -> io::Result<(DiskCharge<'static>, &mut SegmentFile<S::File>)> {
        let preallocate_size = self
            .state
            .segment_storage
            .filter(|_| self.preallocate_segments)
            .map(|segments| segments.max_size);
        self.open_segment_file(
            reference.generation,
            reference.start_offset,
            reference.position,
            preallocate_size,
        )
        .await?;
        self.segment_files_dirty = true;
        let segment = self
            .segment_files
            .get_mut(&(reference.generation, reference.start_offset))
            .ok_or_else(|| invalid("segment writing handle is absent"))?;
        let charge = DISK_USAGE.charge(unreserved_bytes(
            reference.position,
            end,
            segment.reserved_end,
        ));
        Ok((charge, segment))
    }

    /// Returns whether a write-back started.
    pub(super) fn start_segment_write_back(&mut self) -> bool {
        let Some(tail) = self.state.segment_storage.map(|segments| segments.tail) else {
            return false;
        };
        self.segment_files
            .get_mut(&tail.key())
            .is_some_and(|segment| {
                segment
                    .write_back
                    .advance(&segment.file, tail.position.length)
                    .is_some()
            })
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(super) fn segment_write_back(&self) -> u64 {
        self.state.segment_storage.map_or(0, |segments| {
            self.segment_files[&segments.tail.key()]
                .write_back
                .started_through()
        })
    }

    /// Barrier over every body and link this journal wrote, leaving the dirty
    /// flags alone. Split out of [`Self::sync_segment_files`] so that
    /// `PartitionPrepareJournal::sync` can overlap it with the WAL file's own
    /// barrier and clear both flags once the pair has completed.
    pub(super) async fn segment_barrier(&self) -> io::Result<()> {
        if self.segment_files_dirty {
            for SegmentFile { file, tail, .. } in self.segment_files.values() {
                // A direct seal already synced the bytes and the exact length.
                if tail.is_sealed() {
                    continue;
                }
                // Keep the writing handle: reopening after an errseq writeback error
                // could turn a failed body barrier into a successful acknowledgment.
                file.sync().await?;
            }
        }
        if self.segment_links_dirty {
            self.storage.sync_directory(&self.directory).await?;
            self.storage
                .sync_directory(self.segment_directory()?)
                .await?;
        }
        Ok(())
    }

    pub(super) async fn sync_segment_files(&mut self) -> io::Result<()> {
        self.segment_barrier().await?;
        self.segment_files_dirty = false;
        self.segment_links_dirty = false;
        Ok(())
    }

    /// Make the records an open kept past an intact frontier durable, then
    /// publish them.
    ///
    /// The process that wrote them is gone, and a sync through a new handle is
    /// no barrier for its writes. After a failed writeback the pages can stay
    /// in the cache, clean and unwritten, and that sync succeeds over them. So
    /// every kept record and body is written again, the bytes this open
    /// verified at the positions it found them, and the sync covers writes of
    /// its own.
    pub(super) async fn sync_kept_tail(&mut self, published_length: u64) -> io::Result<()> {
        let mut bodies_through = 0;
        let mut unsynced_records = 0;
        for index in 0..self.recovered_prepares.len() {
            let prepare = &self.recovered_prepares[index];
            let Some(entry) = self
                .entries
                .get(&prepare.header().op)
                .copied()
                .filter(|entry| entry.position >= published_length)
            else {
                continue;
            };
            let mut record = Owned::zeroed(entry.length);
            encode_record_into(
                prepare.as_slice(),
                entry.reference,
                self.state.generation,
                record.as_mut_slice(),
            )?;
            if index >= bodies_through
                && let Some(reference) = entry.reference
            {
                bodies_through = self.rewrite_kept_bodies(index, reference).await?;
                // The names of a segment the kept records rolled into.
                self.segment_links_dirty = true;
            }
            self.file.write_aligned(entry.position, record).await?;
            if !self.file.is_direct() {
                unsynced_records += entry.length;
                if unsynced_records >= KEPT_TAIL_SYNC_BYTES {
                    // Only the final journal sync may publish the frontier.
                    self.file.sync().await?;
                    unsynced_records = 0;
                }
            }
        }
        self.sync().await
    }

    async fn rewrite_kept_bodies(
        &mut self,
        first: usize,
        reference: SegmentReference,
    ) -> io::Result<usize> {
        let key = (reference.generation, reference.start_offset);
        let mut position = reference.position;
        self.open_segment_file(key.0, key.1, position + reference.length, None)
            .await?;
        let segment = self
            .segment_files
            .get_mut(&key)
            .ok_or_else(|| invalid("kept segment handle is absent"))?;
        let mut extent = Vec::new();
        let mut next = first;
        let mut unsynced = 0;
        for (index, prepare) in self.recovered_prepares.iter().enumerate().skip(first) {
            let Some(body) = self
                .entries
                .get(&prepare.header().op)
                .and_then(|entry| entry.reference)
            else {
                continue;
            };
            if (body.generation, body.start_offset) != key {
                break;
            }
            if body.position != position + extent.len() as u64 {
                return Err(invalid("kept bodies do not extend the segment tail"));
            }
            next = index + 1;
            let mut bytes = &prepare.as_slice()[size_of::<PrepareHeader>()..];
            while !bytes.is_empty() {
                // End intermediate writes at a block boundary. Only the last
                // extent can pad the file past EOF and require a trim.
                let prefix = usize::try_from(position % BLOCK_SIZE as u64)
                    .map_err(|_| invalid("segment offset overflow"))?;
                let room = REWRITE_EXTENT_BYTES - prefix - extent.len();
                let (piece, rest) = bytes.split_at(bytes.len().min(room));
                extent.extend_from_slice(piece);
                bytes = rest;
                if piece.len() == room {
                    let length = extent.len();
                    segment
                        .file
                        .write(position, std::mem::take(&mut extent))
                        .await?;
                    position += length as u64;
                    if !segment.file.is_direct() {
                        unsynced += length;
                        if unsynced >= KEPT_TAIL_SYNC_BYTES {
                            segment.file.sync().await?;
                            unsynced = 0;
                        }
                    }
                }
            }
        }
        let end = position + extent.len() as u64;
        if !extent.is_empty() && segment.file.is_direct() {
            let _: Option<u64> = write_padded(&mut segment.file, position, &extent).await?;
        } else if !extent.is_empty() {
            unsynced += extent.len();
            segment.file.write(position, extent).await?;
        }
        // Even a sealed file can have padding from an interrupted rewrite.
        // Finish it before moving on so short segments cannot pile up.
        let length = segment.file.length().await?;
        if length < end {
            return Err(invalid("rewritten segment lost verified bytes"));
        }
        let needs_sync = if length > end {
            segment.file.truncate(end).await?;
            // Direct truncation includes the durability barrier.
            !segment.file.is_direct()
        } else {
            segment.file.is_direct() || unsynced > 0
        };
        if needs_sync {
            segment.file.sync().await?;
        }
        Ok(next)
    }

    pub(super) fn retain_active_segment_file(&mut self) {
        // Buffered rotations must retain their original writers until publication.
        if let Some(segments) = self.state.segment_storage {
            let active = (
                segments.tail.generation,
                segments.tail.position.start_offset,
            );
            self.segment_files.retain(|key, _| *key == active);
        }
    }

    pub(super) fn retained_segment_paths(
        &self,
        entries: &BTreeMap<u64, StoredPrepare>,
        segments: Option<SegmentState>,
    ) -> BTreeSet<PathBuf> {
        let mut paths = super::referenced_segments(entries, &self.directory);
        if let Some(segments) = segments {
            let _: bool = paths.insert(segments.tail.path(&self.directory));
            let _: bool = paths.insert(segments.checkpoint.path(&self.directory));
        }
        paths
    }

    /// A roll without a body or tail at its offset names a fresh generation.
    /// The rewrite must reserve it and make both names durable before publication.
    pub(super) fn segment_boundary(&self, through_op: u64) -> Option<SegmentCursor> {
        let segments = self.state.segment_storage?;
        self.entries
            .range(..=through_op)
            .rev()
            .find_map(|(&op, entry)| {
                if op <= self.state.checkpoint {
                    return None;
                }
                if let (Some(reference), Some(next_offset)) = (entry.reference, entry.next_offset)
                    && next_offset >= segments.checkpoint.position.next_offset
                {
                    return Some(SegmentCursor {
                        generation: reference.generation,
                        position: SegmentPosition {
                            start_offset: reference.start_offset,
                            length: reference.position + reference.length,
                            next_offset,
                            first_timestamp: entry.segment_first_timestamp,
                        },
                        placed: entry.placed,
                    });
                }
                if entry.operation == Operation::RollSegment
                    && let Some(next_offset) = entry.next_offset
                    && next_offset >= segments.checkpoint.position.next_offset
                {
                    let next_segment =
                        self.entries
                            .range(op.saturating_add(1)..)
                            .find_map(|(_, next)| {
                                next.reference
                                    .filter(|reference| reference.start_offset == next_offset)
                            });
                    let generation = if let Some(reference) = next_segment {
                        reference.generation
                    } else if segments.tail.position.start_offset == next_offset {
                        segments.tail.generation
                    } else if segments.checkpoint.position.start_offset == next_offset {
                        return Some(segments.checkpoint);
                    } else {
                        // A speculative gap can skip this empty roll. Its
                        // prepare still defines the boundary, but neither
                        // the prepare nor a body names an inode for it.
                        segments.next_generation
                    };
                    return Some(SegmentCursor {
                        generation,
                        position: SegmentPosition {
                            start_offset: next_offset,
                            length: 0,
                            next_offset,
                            first_timestamp: 0,
                        },
                        placed: segments.bodies == SegmentBodies::Placed,
                    });
                }
                None
            })
            .or(Some(segments.checkpoint))
    }

    pub(super) async fn retain_empty_roll_checkpoint(
        &mut self,
        cursor: SegmentCursor,
    ) -> io::Result<()> {
        let start = cursor.position.start_offset;
        let public = self.segment_directory()?.join(format!("{start:020}.log"));
        let retained = cursor.path(&self.directory);
        self.check_empty_segment_successor(start).await?;
        self.unlink_obsolete_segment(&retained).await?;
        let has_retained = self.storage.exists(&retained).await?;
        if has_retained && !self.storage.exists(&public).await? {
            self.check_empty_public_segment(&retained).await?;
            self.storage.hard_link(&retained, &public).await?;
        }
        let file = self
            .storage
            .open_data(&public, OpenMode::CreateOrOpen)
            .await?;
        if file.length().await? != 0 {
            return Err(would_replace_segment(&public));
        }
        if !has_retained {
            self.storage.hard_link(&public, &retained).await?;
        }
        if !self.storage.same_file(&retained, &public).await? {
            return Err(invalid(
                "empty roll checkpoint has mismatched segment links",
            ));
        }
        file.sync().await?;
        // A prior attempt may have made the names visible without syncing them.
        self.segment_links_dirty = true;
        Ok(())
    }

    pub(super) async fn recover_segment_files(
        &mut self,
        preflight: Option<PublicSegmentSweep>,
        kept_from: Option<u64>,
    ) -> io::Result<()> {
        let Some(segments) = self.state.segment_storage else {
            return Ok(());
        };
        self.poisoned = true;
        let parent = self.segment_directory()?.to_path_buf();
        let checkpoint = segments.checkpoint.position;
        let cursor = segments.tail;

        let public = parent.join(format!("{:020}.log", cursor.position.start_offset));
        // Retention may remove a fully checkpointed sealed segment. Its private
        // checkpoint prepare remains available without restoring polled data.
        let restore = cursor.position.length < segments.max_size
            || cursor.position.next_offset > checkpoint.next_offset
            || self.storage.exists(&public).await?;
        if restore {
            self.open_segment_file(
                cursor.generation,
                cursor.position.start_offset,
                cursor.position.length,
                None,
            )
            .await?;
            let segment = self
                .segment_files
                .get_mut(&(cursor.generation, cursor.position.start_offset))
                .ok_or_else(|| invalid("segment rollback handle is absent"))?;
            let length = segment.file.length().await?;
            if length < cursor.position.length {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "segment {} (generation {}, start offset {}) lost durably published bytes: expected at least {}, found {}",
                        cursor.path(&self.directory).display(),
                        cursor.generation,
                        cursor.position.start_offset,
                        cursor.position.length,
                        length,
                    ),
                ));
            }
            if length > cursor.position.length {
                if segment.file.is_direct()
                    && length - cursor.position.length < super::PARTITION_WAL_BLOCK_SIZE as u64
                {
                    tracing::debug!(
                        group = self.state.group,
                        discarded_bytes = length - cursor.position.length,
                        "cutting segment tail padding"
                    );
                } else {
                    tracing::warn!(
                        group = self.state.group,
                        incarnation = self.state.incarnation,
                        start_offset = cursor.position.start_offset,
                        durable_bytes = cursor.position.length,
                        discarded_bytes = length - cursor.position.length,
                        "discarding unpublished segment bytes beyond the durable WAL frontier"
                    );
                }
                let rewriting_tail = kept_from.is_some_and(|published| {
                    self.entries
                        .values()
                        .rev()
                        .take_while(|entry| entry.position >= published)
                        .find_map(|entry| entry.reference)
                        .is_some_and(|body| (body.generation, body.start_offset) == cursor.key())
                });
                if !rewriting_tail {
                    segment.file.truncate(cursor.position.length).await?;
                    self.segment_files_dirty = !segment.file.is_direct();
                }
            }
            self.sync_segment_files().await?;
            // Keep the public name present across recovery crashes. Its absence
            // on a fully checkpointed sealed tail means retention removed it.
            let temporary = public.with_extension(SEGMENT_RECOVERY_EXTENSION);
            self.remove_segment_name(&temporary).await?;
            self.storage
                .hard_link(&cursor.path(&self.directory), &temporary)
                .await?;
            self.storage.rename(&temporary, &public).await?;
            // Renaming two links to the same inode leaves both names intact.
            self.remove_segment_name(&temporary).await?;
        }
        self.restore_empty_checkpoint_before_gap(&parent, segments)
            .await?;
        let sweep = match preflight {
            Some(sweep) => sweep,
            None => self.plan_segment_sweep(&parent, segments).await?,
        };
        self.remove_unowned_segment_files(&parent, cursor, &sweep)
            .await?;
        self.storage.sync_directory(&parent).await?;
        self.retain_active_segment_file();
        self.poisoned = false;
        Ok(())
    }

    // Both rollback and the final trim of a rewritten body free reserved blocks.
    pub(super) async fn reserve_recovered_tail(&mut self) {
        if self.preallocate_segments
            && let Some(segments) = self.state.segment_storage
            && let Some(segment) = self.segment_files.get_mut(&segments.tail.key())
        {
            segment.reserved_end = segment
                .file
                .preallocate(&segments.tail.path(&self.directory), segments.max_size)
                .await;
        }
    }

    /// A linked gap retires the empty local tail before the WAL checkpoints
    /// the new segment. Restore the old name so the partition loader has a local
    /// active segment from which to replay that gap.
    async fn restore_empty_checkpoint_before_gap(
        &self,
        parent: &Path,
        segments: SegmentState,
    ) -> io::Result<()> {
        let checkpoint = segments.checkpoint;
        let start = checkpoint.position.start_offset;
        if checkpoint.position.length != 0 || segments.tail.position.start_offset <= start {
            return Ok(());
        }
        let first = self
            .entries
            .range((Bound::Excluded(self.state.checkpoint), Bound::Unbounded))
            .find_map(|(_, entry)| {
                entry
                    .reference
                    .map(|reference| (reference, entry.gap_start))
            });
        let Some((reference, Some(gap_start))) = first else {
            return Ok(());
        };
        if reference.start_offset <= start || reference.position != 0 {
            return Ok(());
        }
        if gap_start != start {
            return Ok(());
        }
        let public = parent.join(format!("{start:020}.log"));
        if self.storage.exists(&public).await? {
            return Ok(());
        }
        let retained = checkpoint.path(&self.directory);
        match self.storage.open(&retained, OpenMode::Read).await {
            Ok(file) => {
                if file.length().await? == 0 {
                    self.storage.hard_link(&retained, &public).await?;
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                // A normal roll can publish the empty cursor without ever
                // writing a body to it or creating a private WAL link.
                self.storage
                    .open(&public, OpenMode::CreateOrOpen)
                    .await?
                    .sync()
                    .await?;
            }
            Err(error) => return Err(error),
        }
        Ok(())
    }

    async fn plan_segment_sweep(
        &self,
        parent: &Path,
        segments: SegmentState,
    ) -> io::Result<PublicSegmentSweep> {
        let checkpoint = segments.checkpoint.position;
        let mut owned: BTreeSet<u64> = self
            .entries
            .range((Bound::Excluded(self.state.checkpoint), Bound::Unbounded))
            .filter_map(|(_, entry)| entry.reference.map(|reference| reference.start_offset))
            .collect();
        let _: bool = owned.insert(checkpoint.start_offset);
        let _: bool = owned.insert(segments.tail.position.start_offset);
        Ok(PublicSegmentSweep {
            entries: self.storage.entries(parent).await?,
            from: checkpoint.next_offset,
            owned,
        })
    }

    async fn remove_unowned_segment_files(
        &self,
        parent: &Path,
        cursor: SegmentCursor,
        sweep: &PublicSegmentSweep,
    ) -> io::Result<()> {
        for (offset, name) in sweep.unowned() {
            let path = parent.join(name);
            if offset < cursor.position.next_offset {
                let file_length = async {
                    self.storage
                        .open(&path, OpenMode::Read)
                        .await?
                        .length()
                        .await
                }
                .await;
                tracing::warn!(
                    group = self.state.group,
                    incarnation = self.state.incarnation,
                    start_offset = offset,
                    path = %path.display(),
                    length = file_length.as_ref().ok(),
                    length_error = file_length.as_ref().err().map(tracing::field::display),
                    "removing unowned segment file inside the WAL tail"
                );
            }
            self.remove_segment_name(&path).await?;
        }
        Ok(())
    }

    /// Roll the physical tail back to the published cursor and unlink the
    /// public names of the `dropped_segments` that the truncated suffix
    /// rolled into, including `RollSegment` boundaries.
    pub(super) async fn truncate_segment_tail(
        &mut self,
        dropped_segments: &BTreeSet<u64>,
    ) -> io::Result<()> {
        let Some(segments) = self.state.segment_storage else {
            return Ok(());
        };
        self.poisoned = true;
        let cursor = segments.tail;
        // A partition may already have rotated into the segment at `next_offset`,
        // and the next batch may roll there again, replacing the name. A name
        // above it holds only the dropped suffix. Left in place, a replacement
        // that rolls elsewhere would cover it, and recovery refuses that
        // overlap. The kept name is tracked instead: a replacement that extends
        // the tail past it, as a shape, age or gap decided by the new primary
        // can make it, unlinks it before its frontier. Recovery unlinks every
        // name above the tail, so a crash that loses these unlinks is harmless
        // only until a replacement moves the tail past them. The frontier
        // publishing that replacement must sync the directory first.
        let parent = self.segment_directory()?.to_path_buf();
        let kept_name = cursor.position.next_offset;
        let earlier_name = self.truncated_tail_name.take();
        for start_offset in dropped_segments
            .range((Bound::Excluded(kept_name), Bound::Unbounded))
            .copied()
            .chain(earlier_name.filter(|name| *name > kept_name))
        {
            self.segment_links_dirty = true;
            self.remove_segment_name(&parent.join(format!("{start_offset:020}.log")))
                .await?;
        }
        if cursor.position.length > 0
            && (dropped_segments.contains(&kept_name) || earlier_name == Some(kept_name))
        {
            self.truncated_tail_name = Some(kept_name);
        }
        let key = (cursor.generation, cursor.position.start_offset);
        if !self.segment_files.contains_key(&key) {
            let path = cursor.path(&self.directory);
            match self.storage.open_data(&path, OpenMode::ReadWrite).await {
                Ok(file) => {
                    let _: Option<SegmentFile<S::File>> =
                        self.segment_files.insert(key, SegmentFile::new(file, 0));
                }
                Err(error)
                    if error.kind() == io::ErrorKind::NotFound && cursor.position.length == 0 =>
                {
                    self.poisoned = false;
                    return Ok(());
                }
                Err(error) => return Err(error),
            }
        }
        let segment = self
            .segment_files
            .get_mut(&key)
            .ok_or_else(|| invalid("segment rollback handle is absent"))?;
        if segment.file.length().await? < cursor.position.length {
            return Err(invalid("segment lost durably published bytes"));
        }
        segment.file.truncate(cursor.position.length).await?;
        segment.tail = Tail::default();
        segment.write_back.truncate(cursor.position.length);
        // Truncating frees the reservation past the new length, reserved
        // blocks included, so what it covered no longer holds.
        if self.preallocate_segments {
            segment.reserved_end = segment
                .file
                .preallocate(&cursor.path(&self.directory), segments.max_size)
                .await;
        }
        segment.file.sync().await?;
        self.poisoned = false;
        Ok(())
    }

    async fn open_segment_file(
        &mut self,
        generation: u64,
        start_offset: u64,
        length: u64,
        preallocate_size: Option<u64>,
    ) -> io::Result<()> {
        let key = (generation, start_offset);
        if self.segment_files.contains_key(&key) {
            return Ok(());
        }
        let retained = segment_path(&self.directory, generation, start_offset);
        self.unlink_obsolete_segment(&retained).await?;
        if self.storage.exists(&retained).await? {
            let file = self
                .storage
                .open_data(&retained, OpenMode::ReadWrite)
                .await?;
            // Nothing recorded survives a reopen, and only the file can tell.
            let reserved_end = match preallocate_size {
                Some(size) => file.preallocate(&retained, size).await,
                None => 0,
            };
            let _: Option<SegmentFile<S::File>> = self
                .segment_files
                .insert(key, SegmentFile::new(file, reserved_end));
            return Ok(());
        }
        let parent = self.segment_directory()?.to_path_buf();
        let public = parent.join(format!("{start_offset:020}.log"));
        if length == 0
            && self.storage.exists(&public).await?
            && self
                .storage
                .open_data(&public, OpenMode::Read)
                .await?
                .length()
                .await?
                > 0
        {
            // A view change can truncate a suffix that rolled into this offset.
            // Its public name survives the truncation with the dropped bytes.
            self.remove_segment_name(&public).await?;
        }
        // Segment roll can create the public name during any await. Both
        // creators must open that inode without truncation, then retain it.
        let mode = if length == 0 {
            OpenMode::CreateOrOpen
        } else {
            OpenMode::ReadWrite
        };
        let file = self.storage.open_data(&public, mode).await?;
        self.storage.hard_link(&public, &retained).await?;
        // A tail opened with bytes already in it, as `enable_segment_storage`
        // opens one, is reserved too, so its writes are not charged again.
        let reserved_end = match preallocate_size {
            Some(size) => file.preallocate(&retained, size).await,
            None => 0,
        };
        self.segment_files_dirty = true;
        self.segment_links_dirty = true;
        let _: Option<SegmentFile<S::File>> = self
            .segment_files
            .insert(key, SegmentFile::new(file, reserved_end));
        // Establish the inode and links before buffered appends can be acknowledged.
        // A later shutdown barrier must not need a new directory descriptor.
        self.sync_segment_files().await?;
        Ok(())
    }

    /// The unlink [`Self::unlink_passed_tail_name`] made for records a crash
    /// left past the `published` frontier may be lost with the crash. Only a
    /// truncation leaves a name at the end of a published tail, so the kept
    /// records unlink it again unless they reopened a segment there.
    pub(super) async fn unlink_name_kept_tail_passed(
        &mut self,
        published: &JournalState,
    ) -> io::Result<()> {
        let (Some(published), Some(kept)) = (published.segment_storage, self.state.segment_storage)
        else {
            return Ok(());
        };
        if published.tail.position.length == 0 {
            return Ok(());
        }
        let name = published.tail.position.next_offset;
        let reopened = self.entries.values().any(|entry| {
            entry
                .reference
                .is_some_and(|reference| reference.start_offset == name)
        });
        self.truncated_tail_name = Some(name);
        self.unlink_passed_tail_name(kept.tail.position.next_offset, reopened)
            .await
    }

    /// Forget the name [`Self::truncate_segment_tail`] kept once the log's
    /// `next_offset` passes it, and unlink it unless the log `reopened` a
    /// segment there, which replaced its bytes. Left in place it would sit
    /// inside the tail or above a gap with the dropped batches, which boot
    /// refuses as a hole, or serves once retention removes the segment below.
    pub(super) async fn unlink_passed_tail_name(
        &mut self,
        next_offset: u64,
        reopened: bool,
    ) -> io::Result<()> {
        let Some(start_offset) = self
            .truncated_tail_name
            .filter(|start_offset| next_offset > *start_offset)
        else {
            return Ok(());
        };
        self.truncated_tail_name = None;
        if reopened {
            return Ok(());
        }
        self.segment_links_dirty = true;
        let parent = self.segment_directory()?.to_path_buf();
        self.remove_segment_name(&parent.join(format!("{start_offset:020}.log")))
            .await
    }

    fn segment_directory(&self) -> io::Result<&Path> {
        self.directory
            .parent()
            .ok_or_else(|| invalid("WAL has no segment directory"))
    }

    // A failed install or migration can leave an orphan in a generation
    // we reuse. A later cleanup must never unlink the replacement.
    async fn unlink_obsolete_segment(&mut self, path: &Path) -> io::Result<()> {
        if self.obsolete.iter().any(|queued| queued == path) {
            self.remove_segment_name(path).await?;
            self.obsolete.retain(|queued| queued != path);
        }
        Ok(())
    }

    async fn remove_segment_name(&self, path: &Path) -> io::Result<()> {
        match self.storage.remove_file(path).await {
            Ok(()) => Ok(()),
            Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(()),
            Err(error) => Err(error),
        }
    }
}

impl SegmentPosition {
    const fn valid(self) -> bool {
        self.next_offset >= self.start_offset
            && ((self.length == 0) == (self.next_offset == self.start_offset))
    }

    /// Keep the first timestamp only for a layout that rolls by age, so a
    /// size-only layout holds the same state before and after a reopen.
    const fn aged_by(self, max_age: Option<u64>) -> Self {
        Self {
            first_timestamp: match max_age {
                Some(_) => self.first_timestamp,
                None => 0,
            },
            ..self
        }
    }
}

impl SegmentCursor {
    fn path(self, directory: &Path) -> PathBuf {
        segment_path(directory, self.generation, self.position.start_offset)
    }

    const fn key(self) -> (u64, u64) {
        (self.generation, self.position.start_offset)
    }
}

impl SegmentState {
    /// The value of [`SEGMENT_STATE_FLAG`] that names this layout.
    pub(super) const fn flag(&self) -> u8 {
        match (self.bodies, self.max_age.is_some()) {
            (SegmentBodies::Whole, false) => SEGMENTS_BY_SIZE,
            (SegmentBodies::Whole, true) => SEGMENTS_BY_SIZE_AND_AGE,
            (SegmentBodies::Placed, false) => PLACED_SEGMENTS_BY_SIZE,
            (SegmentBodies::Placed, true) => PLACED_SEGMENTS_BY_SIZE_AND_AGE,
            (SegmentBodies::Either, false) => EITHER_SEGMENTS_BY_SIZE,
            (SegmentBodies::Either, true) => EITHER_SEGMENTS_BY_SIZE_AND_AGE,
        }
    }

    pub(super) fn valid(self) -> bool {
        valid_segment_size(self.max_size)
            && valid_segment_age(self.max_age)
            && self.tail.generation < self.next_generation
            && self.checkpoint.generation < self.next_generation
            && self
                .reserved_generation
                .is_none_or(|generation| generation < self.next_generation)
            && self.tail.position.valid()
            && self.checkpoint.position.valid()
            && self.tail.position.next_offset >= self.checkpoint.position.next_offset
    }

    /// Whether `batch` starts a new segment instead of extending the tail. A
    /// full tail rolls, so does one of the other shape than `placed`, and so
    /// does one whose first batch is stamped `max_age` or more before this
    /// one. The stamps come from the primary and every
    /// replica stores them unchanged, so every replica rolls at the same batch.
    /// A stamp below the first one, which a restarted primary with a clock
    /// behind its last stamp can assign, counts as no age at all.
    fn rolls_before(&self, batch: &BatchHeader, placed: bool) -> bool {
        let tail = self.tail.position;
        tail.length >= self.max_size
            || (tail.length > 0
                && (placed != self.tail.placed
                    || self.max_age.is_some_and(|max_age| {
                        batch.base_timestamp.saturating_sub(tail.first_timestamp) >= max_age
                    })))
    }

    /// The first batch timestamp of the segment a recovered body lives in: its
    /// own batch's when it opens the segment, else that of the previous body
    /// recovered into the same segment, else the tail's or the checkpoint's,
    /// which cover the one segment that can open before the oldest record.
    ///
    /// The checkpoint's own prepare is the exception. A reanchor or a transfer
    /// that installs no body for it moves both cursors off its segment, and no
    /// rewind lands on the checkpoint, so its stamp is never read and is zero.
    ///
    /// # Errors
    /// Returns an error for a body above the checkpoint in a segment whose
    /// first batch is unknown.
    pub(super) fn recovered_first_timestamp(
        &self,
        reference: SegmentReference,
        prepare: &[u8],
        checkpoint_prepare: bool,
        previous: &mut Option<((u64, u64), u64)>,
    ) -> io::Result<u64> {
        if self.max_age.is_none() {
            return Ok(0);
        }
        let key = (reference.generation, reference.start_offset);
        let first = if reference.position == 0 {
            decode_batch(prepare)?.base_timestamp
        } else if let Some((_, first)) = previous.filter(|(segment, _)| *segment == key) {
            first
        } else if let Some(first) = self.cursor_first_timestamp(reference) {
            first
        } else if checkpoint_prepare {
            return Ok(0);
        } else {
            return Err(invalid("recovered segment body has no known first batch"));
        };
        *previous = Some((key, first));
        Ok(first)
    }

    /// The first batch timestamp of the segment `reference` points into, when
    /// that segment is the tail's or the checkpoint's.
    pub(super) fn cursor_first_timestamp(&self, reference: SegmentReference) -> Option<u64> {
        let key = (reference.generation, reference.start_offset);
        if key == self.tail.key() {
            Some(self.tail.position.first_timestamp)
        } else if key == self.checkpoint.key() {
            Some(self.checkpoint.position.first_timestamp)
        } else {
            None
        }
    }

    pub(super) fn reserve(
        &mut self,
        header: &PrepareHeader,
        prepare: &[u8],
    ) -> io::Result<(Option<SegmentReference>, Option<u64>)> {
        if header.operation == Operation::RollSegment {
            let next_offset = self.tail.position.next_offset;
            self.reserve_roll_at(next_offset)?;
            return Ok((None, Some(next_offset)));
        }
        if header.operation != Operation::SendMessages {
            return Ok((None, None));
        }
        let batch = decode_batch(prepare)?;
        let placed = is_placed(prepare);
        if !self.holds(placed) {
            return Err(invalid(
                "message prepare does not match what the segments hold",
            ));
        }
        // A batch that continues the log above a gap opens a segment at its
        // base offset. The batch says so itself, so every replica and every
        // replay opens that segment at the same batch.
        let after_gap =
            starts_after_gap(prepare) && batch.base_offset > self.tail.position.next_offset;
        if batch.base_offset != self.tail.position.next_offset && !after_gap {
            return Err(invalid(
                "message offsets do not extend the physical segment tail",
            ));
        }
        if after_gap || self.rolls_before(&batch, placed) {
            self.tail = self.allocate(
                SegmentPosition {
                    start_offset: batch.base_offset,
                    length: 0,
                    next_offset: batch.base_offset,
                    first_timestamp: 0,
                },
                placed,
            )?;
        }
        if self.tail.position.length == 0 {
            self.tail.placed = placed;
            if self.max_age.is_some() {
                self.tail.position.first_timestamp = batch.base_timestamp;
            }
        }
        let reference = SegmentReference {
            generation: self.tail.generation,
            start_offset: self.tail.position.start_offset,
            position: self.tail.position.length,
            length: body_length(prepare),
        };
        self.tail.position.length = reference
            .position
            .checked_add(reference.length)
            .ok_or_else(|| invalid("segment position exhausted"))?;
        self.tail.position.next_offset = batch_next_offset(prepare)?;
        Ok((Some(reference), Some(self.tail.position.next_offset)))
    }

    /// Replay a committed roll at the boundary it recorded the first time.
    ///
    /// Recovery and WAL rewrites start from an older segment cursor, then walk
    /// the retained prepares again. A roll that was already applied before the
    /// rewrite may therefore be encountered while the cursor is further ahead.
    /// Treat that exact segment start as an idempotent replay, and reject any
    /// other rewind rather than allocating a second segment for the same roll.
    pub(super) fn reserve_roll_at(&mut self, next_offset: u64) -> io::Result<()> {
        if next_offset < self.tail.position.next_offset {
            if self.tail.position.start_offset == next_offset {
                return Ok(());
            }
            return Err(invalid("segment roll rewinds the physical tail"));
        }
        if next_offset != self.tail.position.next_offset {
            return Err(invalid("segment roll does not extend the physical tail"));
        }
        if self.tail.position.length > 0 {
            self.tail = self.allocate(
                SegmentPosition {
                    start_offset: next_offset,
                    length: 0,
                    next_offset,
                    first_timestamp: 0,
                },
                self.tail.placed,
            )?;
        }
        Ok(())
    }

    /// Rebuild the logical tail from a prepare whose body already lives in a
    /// segment file. Rewritten WAL records carry only the prepare header, so
    /// they cannot go through [`Self::reserve`], which decodes an inline batch.
    ///
    /// `after_gap` is whether the prepare's batch is marked to continue the
    /// log above a gap. Only such a batch may open a segment above the tail.
    /// `placed` is the shape of the prepare's batch, and so of its segment.
    pub(super) fn replay_reference(
        &mut self,
        reference: SegmentReference,
        next_offset: u64,
        first_timestamp: u64,
        after_gap: bool,
        placed: bool,
    ) -> io::Result<()> {
        let expected_position = reference.position;
        if reference.start_offset == self.tail.position.start_offset {
            if expected_position != self.tail.position.length {
                return Err(invalid(
                    "segment reference does not extend the physical tail",
                ));
            }
        } else {
            let continues = reference.start_offset == self.tail.position.next_offset
                || (after_gap && reference.start_offset > self.tail.position.next_offset);
            if !continues || reference.position != 0 {
                return Err(invalid("segment reference skips the physical tail"));
            }
            self.tail = SegmentCursor {
                generation: reference.generation,
                position: SegmentPosition {
                    start_offset: reference.start_offset,
                    length: 0,
                    next_offset: reference.start_offset,
                    first_timestamp,
                },
                placed,
            };
        }
        self.tail.generation = reference.generation;
        self.tail.position.length = reference
            .position
            .checked_add(reference.length)
            .ok_or_else(|| invalid("segment position exhausted"))?;
        self.tail.position.next_offset = next_offset;
        if self.tail.position.length == reference.length {
            self.tail.position.first_timestamp = first_timestamp;
            self.tail.placed = placed;
        }
        Ok(())
    }

    pub(super) fn reset_position(
        &mut self,
        position: SegmentPosition,
        placed: bool,
    ) -> io::Result<()> {
        if !position.valid() {
            return Err(invalid("invalid replacement segment boundary"));
        }
        self.tail = self.allocate(position, placed)?;
        self.checkpoint = self.tail;
        self.reserved_generation = None;
        Ok(())
    }

    /// Whether a segment of this layout may hold a batch of the shape
    /// `placed`.
    const fn holds(&self, placed: bool) -> bool {
        match self.bodies {
            SegmentBodies::Whole => !placed,
            SegmentBodies::Placed => placed,
            SegmentBodies::Either => true,
        }
    }

    fn allocate(&mut self, position: SegmentPosition, placed: bool) -> io::Result<SegmentCursor> {
        let generation = self.next_generation;
        self.next_generation = generation
            .checked_add(1)
            .ok_or_else(|| invalid("segment generation exhausted"))?;
        Ok(SegmentCursor {
            generation,
            position,
            placed,
        })
    }

    /// Encode the shapes of the tail's and the checkpoint's segment, which
    /// only a layout of [`SegmentBodies::Either`] keeps.
    pub(super) const fn encode_shapes(self, bytes: &mut [u8]) {
        let mut shapes = 0;
        if self.tail.placed {
            shapes |= TAIL_PLACED;
        }
        if self.checkpoint.placed {
            shapes |= CHECKPOINT_PLACED;
        }
        bytes[0] = shapes;
    }

    pub(super) fn encode(self, bytes: &mut [u8]) {
        let values = [
            self.max_size,
            self.next_generation,
            self.tail.generation,
            self.tail.position.start_offset,
            self.tail.position.length,
            self.tail.position.next_offset,
            self.checkpoint.generation,
            self.checkpoint.position.start_offset,
            self.checkpoint.position.length,
            self.checkpoint.position.next_offset,
        ];
        for (field, value) in bytes
            .as_chunks_mut::<{ size_of::<u64>() }>()
            .0
            .iter_mut()
            .zip(values)
        {
            *field = value.to_le_bytes();
        }
    }

    /// Encode the age roll's state, which only a layout with `max_age` keeps.
    pub(super) fn encode_age(self, bytes: &mut [u8]) {
        let values = [
            self.max_age.unwrap_or(0),
            self.tail.position.first_timestamp,
            self.checkpoint.position.first_timestamp,
        ];
        for (field, value) in bytes
            .as_chunks_mut::<{ size_of::<u64>() }>()
            .0
            .iter_mut()
            .zip(values)
        {
            *field = value.to_le_bytes();
        }
    }

    /// Decode a layout, with `age` holding the age roll's state when the
    /// layout rolls by age, `bodies` saying what its segments hold, and
    /// `shapes` the shapes of its cursors, read only for
    /// [`SegmentBodies::Either`].
    pub(super) fn decode(
        bytes: &[u8],
        age: Option<&[u8]>,
        bodies: SegmentBodies,
        shapes: &[u8],
        reserved_generation: Option<u64>,
    ) -> io::Result<Self> {
        let mut values = [0; SEGMENT_STATE_BYTES / size_of::<u64>()];
        for (value, field) in values
            .iter_mut()
            .zip(bytes.as_chunks::<{ size_of::<u64>() }>().0)
        {
            *value = u64::from_le_bytes(*field);
        }
        let [
            max_size,
            next_generation,
            tail_generation,
            tail_start,
            tail_length,
            tail_next,
            checkpoint_generation,
            checkpoint_start,
            checkpoint_length,
            checkpoint_next,
        ] = values;
        let (max_age, tail_first, checkpoint_first) = age.map_or((None, 0, 0), |age_bytes| {
            let mut age_values = [0; SEGMENT_AGE_BYTES / size_of::<u64>()];
            for (value, field) in age_values
                .iter_mut()
                .zip(age_bytes.as_chunks::<{ size_of::<u64>() }>().0)
            {
                *value = u64::from_le_bytes(*field);
            }
            let [max_age, tail_first, checkpoint_first] = age_values;
            (Some(max_age), tail_first, checkpoint_first)
        });
        let (tail_placed, checkpoint_placed) = match bodies {
            SegmentBodies::Whole => (false, false),
            SegmentBodies::Placed => (true, true),
            SegmentBodies::Either => {
                let shapes = shapes
                    .first()
                    .copied()
                    .ok_or_else(|| invalid("missing segment shapes"))?;
                if shapes & !(TAIL_PLACED | CHECKPOINT_PLACED) != 0 {
                    return Err(invalid("invalid segment shapes"));
                }
                (shapes & TAIL_PLACED != 0, shapes & CHECKPOINT_PLACED != 0)
            }
        };
        let state = Self {
            bodies,
            max_size,
            max_age,
            next_generation,
            reserved_generation,
            tail: SegmentCursor {
                generation: tail_generation,
                position: SegmentPosition {
                    start_offset: tail_start,
                    length: tail_length,
                    next_offset: tail_next,
                    first_timestamp: tail_first,
                },
                placed: tail_placed,
            },
            checkpoint: SegmentCursor {
                generation: checkpoint_generation,
                position: SegmentPosition {
                    start_offset: checkpoint_start,
                    length: checkpoint_length,
                    next_offset: checkpoint_next,
                    first_timestamp: checkpoint_first,
                },
                placed: checkpoint_placed,
            },
        };
        if !state.valid() {
            return Err(invalid("invalid durable segment boundaries"));
        }
        Ok(state)
    }
}

/// Admission keeps the topic option at ten minutes or more. The journal only
/// refuses a bound that would roll every batch into a segment of its own.
const fn valid_segment_age(max_age: Option<u64>) -> bool {
    !matches!(max_age, Some(0))
}

fn would_replace_segment(path: &Path) -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!(
            "segment recovery would replace a nonempty file: {}",
            path.display()
        ),
    )
}

fn valid_segment_size(max_size: u64) -> bool {
    // The journal supports small test layouts; real topics validate their lower
    // bound and alignment at admission. Recovery must still cap allocation.
    (1..=MAX_TOPIC_SEGMENT_SIZE).contains(&max_size)
}

pub(super) fn batch_next_offset(prepare: &[u8]) -> io::Result<u64> {
    let batch = decode_batch(prepare)?;
    batch
        .base_offset
        .checked_add(u64::from(batch.message_count))
        .ok_or_else(|| invalid("message offset exhausted"))
}

/// The batch header of a message prepare, which carries either the whole
/// batch or a placed one.
pub(super) fn decode_batch(prepare: &[u8]) -> io::Result<BatchHeader> {
    let body = prepare
        .get(size_of::<PrepareHeader>()..)
        .ok_or_else(|| invalid("short message prepare"))?;
    if placement::is_placed(body) {
        let placed =
            PlacedBatch::decode(body).map_err(|_| invalid("invalid placed segment batch"))?;
        if body.len() != PLACED_BATCH_SIZE || placed.header.message_count == 0 {
            return Err(invalid("invalid placed segment batch bounds"));
        }
        return Ok(placed.header);
    }
    let batch = BatchHeader::decode(body).map_err(|_| invalid("invalid segment batch header"))?;
    if batch.batch_length != body.len() as u64 || batch.message_count == 0 {
        return Err(invalid("invalid segment batch bounds"));
    }
    Ok(batch)
}

/// Whether the batch of a message prepare is marked to continue the log
/// above a gap, see [`linked`].
pub(super) fn starts_after_gap(prepare: &[u8]) -> bool {
    prepare_gap_start(prepare).is_some()
}

pub(super) fn prepare_gap_start(prepare: &[u8]) -> Option<u64> {
    prepare_linked_start(prepare).and_then(LinkedStart::gap_start)
}

fn prepare_linked_start(prepare: &[u8]) -> Option<LinkedStart> {
    prepare
        .get(size_of::<PrepareHeader>()..)
        .and_then(linked::linked_start)
}

/// Whether a message prepare carries a placed batch.
pub(super) fn is_placed(prepare: &[u8]) -> bool {
    prepare
        .get(size_of::<PrepareHeader>()..)
        .is_some_and(placement::is_placed)
}

/// Bytes of a message prepare that go into its segment: the whole batch, or
/// the placed one. Less than the batch's own length for a placed batch.
const fn body_length(prepare: &[u8]) -> u64 {
    prepare.len().saturating_sub(size_of::<PrepareHeader>()) as u64
}

// Off Linux `preallocate_file` reserves nothing, so there is nothing to check.
#[cfg(all(test, target_os = "linux"))]
#[expect(
    clippy::unwrap_used,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;
    use crate::durable_storage::DiskStorage;
    use crate::partition_journal::{PARTITION_WAL_BYTES_MAX, WalOpenOptions};
    use server_common::fs_utils::supports_preallocation;
    use tempfile::{TempDir, tempdir};

    const MAX_SIZE: u64 = 1024 * 1024;
    const BODY_BYTES: u64 = 64 * 1024;
    const SEGMENT: (u64, u64) = (1, 0);

    #[compio::test]
    async fn given_a_queued_orphan_when_reusing_its_generation_should_relink_the_public_file() {
        let (directory, mut journal) = journal().await;
        let retained = segment_path(&journal.directory, SEGMENT.0, SEGMENT.1);
        let public = directory.path().join(format!("{:020}.log", SEGMENT.1));
        std::fs::write(&retained, b"abandoned migration").unwrap();
        journal.obsolete.push_back(retained.clone());
        journal
            .open_segment_file(SEGMENT.0, SEGMENT.1, 0, None)
            .await
            .unwrap();
        journal.cleanup_obsolete().await;
        assert!(journal.obsolete.is_empty());
        assert_eq!(std::fs::metadata(&public).unwrap().len(), 0);
        std::fs::write(&public, b"recovered").unwrap();
        assert_eq!(std::fs::read(&retained).unwrap(), b"recovered");
    }

    #[compio::test]
    async fn given_a_segment_when_opening_and_reopening_should_record_what_its_reservation_covers()
    {
        let (directory, mut journal) = journal().await;
        if !supports_preallocation(directory.path(), MAX_SIZE).unwrap() {
            eprintln!("skipped: fallocate allocates no blocks in the temporary directory");
            return;
        }

        journal
            .open_segment_file(SEGMENT.0, SEGMENT.1, 0, Some(MAX_SIZE))
            .await
            .unwrap();
        assert_eq!(journal.segment_files[&SEGMENT].reserved_end, MAX_SIZE);

        journal.segment_files.clear();
        journal
            .open_segment_file(SEGMENT.0, SEGMENT.1, 0, Some(MAX_SIZE))
            .await
            .unwrap();
        assert_eq!(
            journal.segment_files[&SEGMENT].reserved_end, MAX_SIZE,
            "a reopened segment must report the blocks it still owns"
        );
    }

    #[compio::test]
    async fn given_a_tail_with_bytes_when_enabling_segment_storage_should_record_what_its_reservation_covers()
     {
        let directory = tempdir().unwrap();
        if !supports_preallocation(directory.path(), MAX_SIZE).unwrap() {
            eprintln!("skipped: fallocate allocates no blocks in the temporary directory");
            return;
        }
        std::fs::write(
            directory.path().join(format!("{:020}.log", 0)),
            vec![7u8; usize::try_from(BODY_BYTES).unwrap()],
        )
        .unwrap();
        let mut journal = open_journal(&directory).await;

        journal
            .enable_segment_storage(
                SegmentPosition {
                    start_offset: 0,
                    length: BODY_BYTES,
                    next_offset: 1,
                    first_timestamp: 0,
                },
                MAX_SIZE,
                None,
            )
            .await
            .unwrap();

        assert_eq!(
            journal.segment_files[&(0, 0)].reserved_end,
            MAX_SIZE,
            "the tail's writes would otherwise be charged again until the next roll"
        );
    }

    async fn journal() -> (TempDir, PartitionPrepareJournal<DiskStorage>) {
        let directory = tempdir().unwrap();
        let mut journal = open_journal(&directory).await;
        journal
            .enable_segment_storage(SegmentPosition::default(), MAX_SIZE, None)
            .await
            .unwrap();
        (directory, journal)
    }

    async fn open_journal(directory: &TempDir) -> PartitionPrepareJournal<DiskStorage> {
        PartitionPrepareJournal::open_with_options(
            &directory.path().join("prepares-7"),
            42,
            7,
            DiskStorage::default(),
            WalOpenOptions {
                capacity: PARTITION_WAL_BYTES_MAX,
                preallocate_segments: true,
                ..WalOpenOptions::default()
            },
        )
        .await
        .unwrap()
    }
}
