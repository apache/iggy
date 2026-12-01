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

#![allow(clippy::future_not_send)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

use futures::TryStreamExt;
use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
use iggy_binary_protocol::{Command, ConsensusHeader, Operation, PrepareHeader};
use server_common::{
    DISK_USAGE, Message,
    fatal::NoteDescriptorExhaustion,
    iobuf::{Frozen, Owned},
    send_messages::decode_prepare_slice,
};
use twox_hash::XxHash3_64;

use crate::durable_storage::{DiskStorage, DurableFile, DurableStorage, OpenMode};

mod segments;
pub use segments::SegmentPosition;
use segments::{SegmentFile, SegmentState};

pub const PARTITION_WAL_BLOCK_SIZE: usize = 4096;
pub const PARTITION_WAL_BYTES_MAX: u64 = 256 * 1024 * 1024;
pub const PARTITION_WAL_CAPACITY_MIN: u64 = 2 * (64 * 1024 * 1024 + 4096);
pub const PARTITION_WAL_CAPACITY_MAX: u64 = 4 * 1024 * 1024 * 1024;
const RECORD_PREFIX: usize = 32;
/// The published frontier. Rewritten IN PLACE, so anything that freezes a
/// partition's files must copy this one rather than retain it by hard link.
pub const FRONTIER_FILE_NAME: &str = "frontier";
/// Scratch name the complete slot file is built under before it is renamed over
/// the frontier. Only [`PartitionPrepareJournal::install_frontier`] uses it, so
/// it appears once per open and never on an acknowledgment path.
const FRONTIER_TEMPORARY_NAME: &str = "frontier.tmp";
/// Fixed slots the frontier alternates between, so a publication overwrites the
/// older copy in place instead of creating and renaming a temporary file.
const FRONTIER_SLOTS: usize = 2;
const FRONTIER_BYTES: usize = FRONTIER_SLOTS * PARTITION_WAL_BLOCK_SIZE;
/// Publication counter, placed directly after the last field the frontier block
/// encodes so that adding a field cannot silently move it onto this one. Inside
/// the range the block's own checksum covers, and reserved in every frontier
/// this build and its predecessor wrote, so a block from before the two-slot
/// layout reads back as sequence zero.
const FRONTIER_SEQUENCE_OFFSET: usize = SEALED_STATE_MAGIC_OFFSET + size_of::<u64>();
const _: () = assert!(FRONTIER_SEQUENCE_OFFSET + size_of::<u64>() <= PARTITION_WAL_BLOCK_SIZE);
/// The age roll's state, after every field a size-only layout writes, so that
/// layout stays byte-identical. Inside the checksummed range, and zero in every
/// frontier that does not roll by age.
const SEGMENT_AGE_OFFSET: usize = FRONTIER_SEQUENCE_OFFSET + size_of::<u64>();
const _: () = assert!(SEGMENT_AGE_OFFSET + segments::SEGMENT_AGE_BYTES <= PARTITION_WAL_BLOCK_SIZE);
pub const PREPARE_BYTES_MAX: usize = 64 * 1024 * 1024;
/// Two-slot frontier. `IGGYWAL1` and `IGGYWAL2` were the single-block layout.
/// `IGGYWAL3` kept a purge marker in bytes 104..120, which are reserved now,
/// and reading it as this layout would replay the prepares the marker fenced.
/// This build neither writes nor reads any of the three.
///
/// The value has to differ from the single-block magics. A build that predates
/// the slots reads block 0 and truncates the data file to the length it finds
/// there, and after an acknowledgment lands in slot 1 that block is one
/// publication stale. Rejecting the magic makes such a build refuse the open
/// instead of dropping acknowledged records.
const STATE_MAGIC: &[u8; 8] = b"IGGYWAL4";
/// Segment references live in a flag inside the block, not in the magic, so a
/// later format bump costs one constant rather than doubling the set.
const SEGMENT_REFERENCES_FLAG: usize = 100;
const _: () = assert!(SEGMENT_REFERENCES_FLAG < segments::SEGMENT_STATE_OFFSET);
const SEALED_STATE_MAGIC_OFFSET: usize =
    segments::SEGMENT_STATE_OFFSET + segments::SEGMENT_STATE_BYTES;
const INLINE_RECORD: u32 = 0;
const SEGMENT_RECORD: u32 = 1;
const RECORD_KIND_OFFSET: usize = 4;
const SEGMENT_REFERENCE_BYTES: usize = 4 * size_of::<u64>();
const REFERENCED_PREPARE_BYTES: usize = size_of::<PrepareHeader>() + SEGMENT_REFERENCE_BYTES;
/// Why an open drops an unpublished record that verifies.
const UNCERTIFIED_TAIL: &str = "no certificate covers the view of the next record";
const FOREIGN_TAIL_BODY: &str = "the body of the next record is outside owned segment storage";

/// How [`PartitionPrepareJournal::open_with_options`] opens a WAL.
#[derive(Debug, Clone, Copy)]
pub struct WalOpenOptions {
    /// Admission budget. Recovery reads the existing history whatever it is.
    pub capacity: u64,
    pub preallocate_segments: bool,
    /// The WAL is one of the two logs of a partition consensus group and
    /// accepts gaps between its ops, see [`PartitionPrepareJournal::allow_gaps`].
    pub sparse: bool,
    /// The view a WAL this open creates starts certified at. An existing WAL
    /// keeps the certificate it published.
    pub new_log_view: u32,
}

impl WalOpenOptions {
    fn validate(&self) -> io::Result<()> {
        if (PARTITION_WAL_CAPACITY_MIN..=PARTITION_WAL_CAPACITY_MAX).contains(&self.capacity)
            && self
                .capacity
                .is_multiple_of(PARTITION_WAL_BLOCK_SIZE as u64)
        {
            Ok(())
        } else {
            Err(invalid(
                "partition WAL capacity is out of bounds or unaligned",
            ))
        }
    }
}

impl Default for WalOpenOptions {
    fn default() -> Self {
        Self {
            capacity: PARTITION_WAL_BYTES_MAX,
            preallocate_segments: false,
            sparse: false,
            new_log_view: 0,
        }
    }
}

/// A prepare body in a segment inode retained by the WAL.
///
/// The caller assigns a fresh generation whenever an offset-named segment is
/// replaced, and synchronizes the body through its writing handle before
/// submitting this reference. Referenced bytes must remain unchanged until the
/// WAL durably removes their operations.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct SegmentReference {
    pub generation: u64,
    pub start_offset: u64,
    pub position: u64,
    pub length: u64,
}

pub trait DurableAppend {
    /// # Errors
    /// Returns an error if persistence fails or the prepare does not extend the journal.
    fn append(&mut self, prepare: Frozen<4096>) -> impl Future<Output = io::Result<()>>;
}

#[allow(clippy::struct_excessive_bools)]
pub struct PartitionPrepareJournal<S: DurableStorage = DiskStorage> {
    directory: PathBuf,
    file: S::File,
    frontier: S::File,
    frontier_sequence: u64,
    recovered_frontier: bool,
    storage: S,
    capacity: u64,
    state: JournalState,
    entries: BTreeMap<u64, StoredPrepare>,
    poisoned: bool,
    durable_head: u64,
    obsolete: VecDeque<PathBuf>,
    cleanup_directory_dirty: bool,
    recovered_prepares: Vec<Message<PrepareHeader>>,
    segment_files: BTreeMap<(u64, u64), SegmentFile<S::File>>,
    segment_files_dirty: bool,
    segment_links_dirty: bool,
    stale_segment_at: Option<u64>,
    preallocate_segments: bool,
    retained_bytes: u64,
    /// Holds one of the two logs of a partition consensus group, so its ops
    /// skip the ops the other log holds. Each record still verifies on its
    /// own, and the parent link is checked wherever two ops are adjacent. The
    /// caller verifies the links across a gap against the other log.
    sparse: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct JournalState {
    group: u64,
    incarnation: u64,
    generation: u64,
    length: u64,
    checkpoint: u64,
    checkpoint_checksum: u128,
    head: u64,
    head_checksum: u128,
    anchor_known: bool,
    checkpoint_prepare: bool,
    certified_log_view: Option<u32>,
    segment_references: bool,
    segment_storage: Option<SegmentState>,
}

#[derive(Clone, Copy)]
struct StoredPrepare {
    position: u64,
    length: usize,
    checksum: u128,
    reference: Option<SegmentReference>,
    next_offset: Option<u64>,
    /// First batch timestamp of the segment the body lives in, so a rewind to
    /// this prepare restores the age roll's cursor. Zero without the age roll.
    segment_first_timestamp: u64,
    retained_bytes: u64,
}

impl PartitionPrepareJournal {
    /// Check prior publication without creating a frontier. Opening the WAL
    /// still validates its complete identity and referenced history.
    ///
    /// # Errors
    /// Returns an error if the frontier cannot be read.
    pub async fn has_published_frontier(directory: &Path) -> io::Result<bool> {
        let (frontier, slots) =
            Self::open_frontier(&DiskStorage, &directory.join(FRONTIER_FILE_NAME)).await?;
        let (state, _, _) = Self::read_frontier(frontier.as_ref(), slots).await?;
        Ok(state.is_some())
    }

    /// The segment tail in whichever slot of `frontier`, the bytes of a
    /// [`FRONTIER_FILE_NAME`] file, recovery would select. Recovery keeps the
    /// tail segment at least up to it. `None` when no slot verifies or the WAL
    /// does not own segment bodies.
    #[must_use]
    pub fn published_segment_tail(frontier: &[u8]) -> Option<SegmentPosition> {
        let (state, _, _) = newest_frontier_slot(frontier);
        state?
            .segment_storage
            .map(|segments| segments.tail.position)
    }

    /// The segment checkpoint in whichever slot of `frontier`, the bytes of a
    /// [`FRONTIER_FILE_NAME`] file, recovery would select. `None` when no slot
    /// verifies or the WAL does not own segment bodies.
    #[must_use]
    pub fn published_segment_checkpoint(frontier: &[u8]) -> Option<SegmentPosition> {
        let (state, _, _) = newest_frontier_slot(frontier);
        state?
            .segment_storage
            .map(|segments| segments.checkpoint.position)
    }

    /// The data file under `directory` that the same slot names, and the
    /// length it publishes. The bytes of that file past the length are the
    /// unpublished tail. `None` when no slot verifies.
    #[must_use]
    pub fn published_data_file(directory: &Path, frontier: &[u8]) -> Option<(PathBuf, u64)> {
        let (state, _, _) = newest_frontier_slot(frontier);
        state.map(|state| (data_path(directory, state.generation), state.length))
    }

    /// # Errors
    /// Returns an error on I/O failure or invalid durable history.
    pub async fn open(directory: &Path, group: u64, incarnation: u64) -> io::Result<Self> {
        Self::open_with_storage(directory, group, incarnation, DiskStorage).await
    }
}

impl<S: DurableStorage> PartitionPrepareJournal<S> {
    /// Open and verify the durably published partition history.
    /// The caller must first durably materialize the parent directory.
    ///
    /// # Errors
    /// Returns an error on I/O failure, invalid history, or a poisoned journal.
    pub async fn open_with_storage(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: S,
    ) -> io::Result<Self> {
        Self::open_with_options(
            directory,
            group,
            incarnation,
            storage,
            WalOpenOptions::default(),
        )
        .await
    }

    /// Open and verify the durably published partition history, independently
    /// of the current admission capacity.
    ///
    /// # Errors
    /// Returns an error for invalid capacity or unverifiable durable history.
    pub async fn open_with_options(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: S,
        options: WalOpenOptions,
    ) -> io::Result<Self> {
        options.validate()?;
        let parent = directory
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if !storage.exists(parent).await? {
            return Err(invalid(
                "partition WAL parent must already be durably materialized",
            ));
        }
        let state_path = directory.join(FRONTIER_FILE_NAME);
        let (published, slots) = Self::open_frontier(&storage, &state_path).await?;
        let (existing, sequence, verified) = Self::read_frontier(published.as_ref(), slots).await?;
        if slots > 0 && verified == 0 {
            return Err(invalid("unreadable partition WAL frontier"));
        }
        if let Some(state) = existing
            && (state.group != group || state.incarnation != incarnation)
        {
            return Err(invalid("partition WAL identity mismatch"));
        }
        // A verified frontier was installed after an earlier open made this
        // directory durable in its parent, so only a new WAL pays for that.
        if existing.is_none() {
            storage.create_directories(directory).await?;
            storage.sync_directory(parent).await?;
            Self::validate_unpublished_history(&storage, directory).await?;
        }
        let state = existing.unwrap_or_else(|| JournalState {
            group,
            incarnation,
            certified_log_view: Some(options.new_log_view),
            ..JournalState::default()
        });
        let mode = if existing.is_none() {
            OpenMode::Create
        } else {
            OpenMode::ReadWrite
        };
        let file = storage
            .open(&data_path(directory, state.generation), mode)
            .await?;
        let file_length = file.length().await?;
        if file_length < state.length {
            return Err(invalid("partition WAL lost acknowledged bytes"));
        }
        // After the data file it names, never before: a frontier is visible the
        // moment its rename lands, and one naming a generation that does not
        // exist is unrecoverable history rather than a fresh journal.
        let (frontier, frontier_sequence) = match published {
            Some(file) if slots == FRONTIER_SLOTS => (file, sequence),
            _ => {
                let sequence =
                    Self::install_frontier(&storage, directory, &state_path, state, sequence)
                        .await?;
                (
                    storage.open(&state_path, OpenMode::ReadWrite).await?,
                    sequence,
                )
            }
        };
        let mut journal = Self {
            directory: directory.to_path_buf(),
            file,
            frontier,
            frontier_sequence,
            recovered_frontier: existing.is_some(),
            storage,
            capacity: options.capacity,
            state,
            entries: BTreeMap::new(),
            poisoned: false,
            durable_head: state.head,
            obsolete: VecDeque::new(),
            cleanup_directory_dirty: false,
            recovered_prepares: Vec::new(),
            segment_files: BTreeMap::new(),
            segment_files_dirty: false,
            segment_links_dirty: false,
            stale_segment_at: None,
            preallocate_segments: options.preallocate_segments,
            retained_bytes: 0,
            sparse: options.sparse,
        };
        // A slot that did not verify may have been the newest, so the frontier
        // this open read can name less than a publication already covered.
        let lost_publication = verified < slots;
        journal
            .recover_entries(lost_publication, file_length)
            .await?;
        let recovered = journal.state;
        // The barriers of a lost publication covered every record it adopted.
        // No barrier covered a record kept past a frontier every slot agrees
        // on, so it stays unpublished until `sync_kept_tail`.
        let kept_tail = !lost_publication && recovered != state;
        journal.durable_head = if kept_tail { state } else { recovered }.head;
        let intact = existing.is_some() && slots == FRONTIER_SLOTS && verified == slots;
        journal.truncate_to_recovered(intact, file_length).await?;
        // Also when recovery changed nothing: leaving the slot damaged keeps
        // every later open on the refusing walk, where a tail the crash cut
        // short reads as damage and refuses the open. Publication targets the
        // slot that is not the newest, which is the damaged one.
        if lost_publication {
            journal.publish(recovered).await?;
        }
        journal.remove_obsolete_history().await?;
        journal.recover_segment_files().await?;
        if kept_tail {
            journal.sync_kept_tail(state.length).await?;
        }
        journal.migrate_segment_prepares().await?;
        Ok(journal)
    }

    /// Cut the data file to the recovered history and make that durable.
    ///
    /// A file that ends exactly at the recovered length under an intact
    /// frontier has no tail to drop. Every byte up to the published length was
    /// synced before its frontier, and `sync_kept_tail` makes the records kept
    /// past it durable.
    async fn truncate_to_recovered(&self, intact: bool, file_length: u64) -> io::Result<()> {
        if intact && file_length == self.state.length {
            return Ok(());
        }
        self.file.truncate(self.state.length).await?;
        self.file.sync().await?;
        self.storage.sync_directory(&self.directory).await
    }

    /// An existing verified frontier proves this WAL survived a prior process.
    #[must_use]
    pub const fn recovered_frontier(&self) -> bool {
        self.recovered_frontier
    }

    /// Accept gaps from now on, once the partition's other log holds an op.
    pub const fn allow_gaps(&mut self) {
        self.sparse = true;
    }

    #[must_use]
    pub fn directory(&self) -> &Path {
        &self.directory
    }

    /// The lowest op this WAL holds above `op`.
    #[must_use]
    pub fn first_op_above(&self, op: u64) -> Option<u64> {
        self.entries
            .range(op.checked_add(1)?..)
            .next()
            .map(|(op, _)| *op)
    }

    /// Open the frontier slot file without creating it, with the number of whole
    /// slots it holds.
    ///
    /// A visible frontier always holds whole slots: it is only ever created, or
    /// grown to its full slot count, by [`Self::install_frontier`], through a
    /// rename. Publication then overwrites one slot of a file it never resizes.
    /// A length in between belongs to no protocol this build can read.
    async fn open_frontier(storage: &S, path: &Path) -> io::Result<(Option<S::File>, usize)> {
        let published = match storage.open(path, OpenMode::ReadWrite).await {
            Ok(file) => Some(file),
            Err(error) if error.kind() == io::ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let length = match &published {
            Some(file) => file.length().await?,
            None => 0,
        };
        if length > FRONTIER_BYTES as u64 || !length.is_multiple_of(PARTITION_WAL_BLOCK_SIZE as u64)
        {
            return Err(invalid("unknown partition WAL frontier size"));
        }
        let slots = usize::try_from(length)
            .map_err(|_| invalid("unknown partition WAL frontier size"))?
            / PARTITION_WAL_BLOCK_SIZE;
        Ok((published, slots))
    }

    /// Install a complete slot file, atomically, and return its newest sequence.
    ///
    /// Runs once per open: for a journal that has no frontier yet, and for one
    /// whose frontier predates the second slot. Both slots carry `state`, so the
    /// first in-place publication always has an intact partner to fall back on,
    /// and a visible frontier never holds a slot no publication completed. That
    /// is what lets [`Self::open_frontier`] trust the file it finds: a torn
    /// write inside this temporary name never becomes the frontier, and a torn
    /// write afterwards can only damage the slot being published.
    async fn install_frontier(
        storage: &S,
        directory: &Path,
        path: &Path,
        state: JournalState,
        sequence: u64,
    ) -> io::Result<u64> {
        let temporary = directory.join(FRONTIER_TEMPORARY_NAME);
        let mut file = storage.open(&temporary, OpenMode::Create).await?;
        let mut newest = sequence;
        for _ in 0..FRONTIER_SLOTS {
            newest = newest
                .checked_add(1)
                .ok_or_else(|| invalid("WAL frontier sequence exhausted"))?;
            file.write_aligned(frontier_offset(newest), state.encode(newest))
                .await?;
        }
        file.sync().await?;
        storage.rename(&temporary, path).await?;
        storage.sync_directory(directory).await?;
        Ok(newest)
    }

    /// The newest intact slot wins. A slot that fails verification is either the
    /// interrupted half of the publication in flight, which never released an
    /// acknowledgment, or a copy the newer one superseded; either way its
    /// partner is the frontier. Losing the NEWEST slot rolls the published
    /// prefix back one publication, which [`Self::recover_unpublished_tail`]
    /// then re-adopts from the records themselves.
    ///
    /// Returns the newest intact slot, its publication sequence, and how many
    /// of the `slots` whole blocks verified. A slot that does not verify is
    /// either the interrupted half of a publication in flight or a copy the
    /// newer one superseded, so the count is what tells the caller whether the
    /// frontier it got could be older than an acknowledgment already covered.
    async fn read_frontier(
        file: Option<&S::File>,
        slots: usize,
    ) -> io::Result<(Option<JournalState>, u64, usize)> {
        let Some(file) = file.filter(|_| slots > 0) else {
            return Ok((None, 0, 0));
        };
        let bytes = file.read(0, slots * PARTITION_WAL_BLOCK_SIZE).await?;
        Ok(newest_frontier_slot(&bytes))
    }

    pub const fn certified_log_view(&self) -> Option<u32> {
        self.state.certified_log_view
    }

    /// Publish a complete canonical view only after its required head is durable.
    ///
    /// # Errors
    /// Returns an error if the expected history is absent or persistence fails.
    pub async fn certify_log_view(&mut self, view: u32, op: u64, checksum: u128) -> io::Result<()> {
        self.ensure_healthy()?;
        let matches = if op == self.state.checkpoint {
            (op == 0 && checksum == 0) || self.state.checkpoint_checksum == checksum
        } else if let Some(entry) = self.entries.get(&op) {
            entry.checksum == checksum
        } else {
            // The other log holds the op, and the caller checked it there.
            self.sparse && op > self.state.checkpoint
        };
        if (op > self.state.head && !self.sparse) || !matches {
            return Err(invalid("view certificate does not match WAL history"));
        }
        self.poisoned = true;
        self.sync_segment_files().await?;
        self.file.sync().await?;
        let state = JournalState {
            certified_log_view: Some(view),
            ..self.state
        };
        self.publish(state).await?;
        self.state = state;
        self.durable_head = state.head;
        self.retain_active_segment_file();
        self.poisoned = false;
        Ok(())
    }

    #[must_use]
    pub const fn durable_op(&self) -> u64 {
        self.durable_head
    }

    #[must_use]
    pub const fn head(&self) -> u64 {
        self.state.head
    }

    #[must_use]
    pub const fn checkpoint_op(&self) -> u64 {
        self.state.checkpoint
    }

    #[must_use]
    pub const fn checkpoint_checksum(&self) -> Option<u128> {
        if self.state.anchor_known {
            Some(self.state.checkpoint_checksum)
        } else {
            None
        }
    }

    #[must_use]
    pub const fn generation(&self) -> u64 {
        self.state.generation
    }

    #[must_use]
    pub const fn size_bytes(&self) -> u64 {
        self.state.length
    }

    /// Admission includes retained body bytes, even when the WAL stores references.
    pub const fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }

    /// The retained bytes above the checkpoint, which a boot loads into
    /// memory again. The record kept at the checkpoint op stays out: the boot
    /// restores it as the checkpoint, not as an op to apply.
    #[must_use]
    pub fn reload_bytes(&self) -> u64 {
        let kept: u64 = self
            .entries
            .range(..=self.state.checkpoint)
            .map(|(_, entry)| entry.retained_bytes)
            .sum();
        self.retained_bytes.saturating_sub(kept)
    }

    /// Physical write lengths an append occupies in the current storage mode.
    ///
    /// The first return value is the padded number of bytes written to the WAL.
    /// The second return value is the unpadded message-body bytes written to
    /// segment storage, or zero when the prepare remains inline in the WAL.
    ///
    /// # Errors
    /// Returns an error when `prepare_length` falls outside the supported bounds.
    pub fn append_lengths(
        &self,
        operation: Operation,
        prepare_length: usize,
    ) -> io::Result<(usize, usize)> {
        let inline_length = record_length(prepare_length)?;
        if self.state.segment_storage.is_some() && operation == Operation::SendMessages {
            Ok((
                record_length(REFERENCED_PREPARE_BYTES)?,
                prepare_length - size_of::<PrepareHeader>(),
            ))
        } else {
            Ok((inline_length, 0))
        }
    }

    #[must_use]
    pub fn contains(&self, header: &PrepareHeader) -> bool {
        if header.op > self.durable_head {
            return false;
        }
        self.entries
            .get(&header.op)
            .is_some_and(|entry| entry.checksum == header.checksum)
    }

    pub fn take_recovered_prepares(&mut self) -> Vec<Message<PrepareHeader>> {
        std::mem::take(&mut self.recovered_prepares)
    }

    /// Read the retained prepares in operation order.
    ///
    /// # Errors
    /// Returns an error on I/O failure, invalid history, or a poisoned journal.
    pub async fn prepares(&self) -> io::Result<Vec<Message<PrepareHeader>>> {
        let mut prepares = Vec::with_capacity(self.entries.len());
        for entry in self.entries.values() {
            let (_, length, prepare, _) =
                self.read_record(entry.position, self.state.length).await?;
            if length != entry.length {
                return Err(invalid("partition WAL index length mismatch"));
            }
            prepares.push(prepare);
        }
        Ok(prepares)
    }

    /// Durably replace the uncommitted suffix.
    ///
    /// # Errors
    /// Returns an error on I/O failure, invalid history, or a poisoned journal.
    pub async fn truncate_from(&mut self, from_op: u64) -> io::Result<()> {
        self.ensure_healthy()?;
        if from_op <= self.state.checkpoint {
            return Err(invalid("cannot truncate checkpointed partition operations"));
        }
        if from_op > self.state.head {
            return Ok(());
        }
        self.state.certified_log_view = None;
        self.drop_tail(from_op).await
    }

    /// [`Self::truncate_from`] at recovery, for a tail no acknowledgment
    /// covered. What stays is a prefix of the history the certificate already
    /// vouches for, so the certificate stays too, as it does when an open
    /// drops an unpublished tail.
    ///
    /// # Errors
    /// Returns an error on I/O failure, invalid history, or a poisoned journal.
    pub async fn discard_unacknowledged_tail(&mut self, from_op: u64) -> io::Result<()> {
        self.ensure_healthy()?;
        if from_op <= self.state.checkpoint {
            return Err(invalid("cannot truncate checkpointed partition operations"));
        }
        if from_op > self.state.head {
            return Ok(());
        }
        self.drop_tail(from_op).await
    }

    async fn drop_tail(&mut self, from_op: u64) -> io::Result<()> {
        let dropped_segments = self
            .written_segment_references(from_op)
            .map(|(_, reference)| reference.start_offset)
            .collect();
        self.rewrite(
            self.state.checkpoint,
            self.state.checkpoint_checksum,
            Some(from_op),
            None,
        )
        .await?;
        self.truncate_segment_tail(&dropped_segments).await
    }

    /// Synchronize required materialized files before removing their WAL coverage.
    /// Authorized deletions are excluded by the caller. A missing listed path
    /// does not prove deletion was authorized and cannot permit WAL reclamation.
    /// `synced_files` names files synchronized through their original writers;
    /// the caller must prevent replacement until this checkpoint completes.
    ///
    /// # Errors
    /// Returns an error if any file or directory barrier fails.
    pub async fn checkpoint_files(
        &mut self,
        through_op: u64,
        files: &[std::path::PathBuf],
        directories: &[std::path::PathBuf],
        synced_files: &BTreeSet<PathBuf>,
    ) -> io::Result<()> {
        self.sync_checkpoint_files(files, directories, synced_files)
            .await?;
        self.checkpoint(through_op).await
    }

    async fn sync_checkpoint_files(
        &self,
        files: &[std::path::PathBuf],
        directories: &[std::path::PathBuf],
        synced_files: &BTreeSet<PathBuf>,
    ) -> io::Result<()> {
        futures::stream::iter(files.iter().map(Ok::<_, io::Error>))
            .try_for_each_concurrent(16, |path| async {
                // Read-only, but part of the sync barrier, so it counts like a write open.
                let file = self
                    .storage
                    .open(path, OpenMode::Read)
                    .await
                    .note_descriptor_exhaustion(|| format!("opening {}", path.display()))?;
                if synced_files.contains(path) {
                    Ok(())
                } else {
                    file.sync().await
                }
            })
            .await?;
        for path in directories {
            self.storage.sync_directory(path).await?;
        }
        Ok(())
    }

    /// The caller has durably materialized every operation through this point.
    /// Reclaim a prefix already materialized durably by the caller.
    ///
    /// # Errors
    /// Returns an error on I/O failure, invalid history, or a poisoned journal.
    pub async fn checkpoint(&mut self, through_op: u64) -> io::Result<()> {
        self.ensure_healthy()?;
        if through_op <= self.state.checkpoint {
            return Ok(());
        }
        let checksum = self
            .entries
            .get(&through_op)
            .ok_or_else(|| invalid("unknown WAL checkpoint"))?
            .checksum;
        self.state.anchor_known = true;
        self.rewrite(through_op, checksum, None, None).await
    }

    /// [`Self::checkpoint`] at an op a sparse WAL may not hold, anchored to the
    /// checksum the partition's other log recorded for it.
    ///
    /// # Errors
    /// Returns an error when a held op disagrees with `checksum`, when a WAL
    /// that is not sparse lacks the op, or on a storage failure.
    pub async fn checkpoint_at(&mut self, through_op: u64, checksum: u128) -> io::Result<()> {
        self.ensure_healthy()?;
        if through_op <= self.state.checkpoint {
            return Ok(());
        }
        match self.entries.get(&through_op) {
            Some(entry) if entry.checksum != checksum => {
                return Err(invalid("WAL checkpoint checksum mismatch"));
            }
            None if !self.sparse => return Err(invalid("unknown WAL checkpoint")),
            _ => {}
        }
        self.state.anchor_known = true;
        self.rewrite(through_op, checksum, None, None).await
    }

    /// [`Self::checkpoint_files`] through [`Self::checkpoint_at`].
    ///
    /// # Errors
    /// Returns an error if any file or directory barrier or the checkpoint fails.
    pub async fn checkpoint_files_at(
        &mut self,
        through_op: u64,
        checksum: u128,
        files: &[std::path::PathBuf],
        directories: &[std::path::PathBuf],
        synced_files: &BTreeSet<PathBuf>,
    ) -> io::Result<()> {
        self.sync_checkpoint_files(files, directories, synced_files)
            .await?;
        self.checkpoint_at(through_op, checksum).await
    }

    /// Install an already durable replacement state, such as a completed transfer.
    /// Replace the journal with an already durable state-transfer checkpoint.
    ///
    /// # Errors
    /// Returns an error on I/O failure, invalid history, or a poisoned journal.
    pub async fn reset(&mut self, op: u64, checksum: Option<u128>) -> io::Result<()> {
        self.ensure_healthy()?;
        if self.state.segment_storage.is_some() {
            return Err(invalid(
                "segment reset requires the installed body boundary",
            ));
        }
        self.state.anchor_known = checksum.is_some();
        self.state.certified_log_view = None;
        self.rewrite(op, checksum.unwrap_or(0), Some(0), None).await
    }

    /// Install the committed prepare together with its materialized checkpoint.
    ///
    /// # Errors
    /// Returns an error for an invalid checkpoint prepare or a storage failure.
    pub async fn reset_with_prepare(&mut self, prepare: Frozen<4096>) -> io::Result<()> {
        self.ensure_healthy()?;
        if self.state.segment_storage.is_some() {
            return Err(invalid(
                "segment reset requires the installed body boundary",
            ));
        }
        let header = self.validate_checkpoint_prepare(&prepare)?;
        self.state.anchor_known = true;
        self.state.certified_log_view = None;
        self.rewrite(header.op, header.checksum, Some(0), Some((prepare, None)))
            .await
    }

    fn validate_checkpoint_prepare(&self, prepare: &Frozen<4096>) -> io::Result<PrepareHeader> {
        let header = *bytemuck::checked::try_from_bytes::<PrepareHeader>(
            prepare
                .as_slice()
                .get(..size_of::<PrepareHeader>())
                .ok_or_else(|| invalid("short checkpoint prepare"))?,
        )
        .map_err(|_| invalid("invalid checkpoint prepare"))?;
        if header.command != Command::Prepare
            || header.group != self.state.group
            || (header.checksum != 0 && header.identity_checksum() != header.checksum)
            || header.size as usize != prepare.len()
            || (header.checksum_body != 0
                && header.checksum_body
                    != u128::from(XxHash3_64::oneshot(
                        &prepare.as_slice()[size_of::<PrepareHeader>()..],
                    )))
        {
            return Err(invalid("invalid checkpoint prepare identity or checksum"));
        }
        Ok(header)
    }

    /// Make every buffered predecessor recoverable with one frontier publication.
    ///
    /// The body barrier and the WAL barrier cover different inodes, so they run
    /// under one `join` and a batch pays one barrier latency rather than two.
    /// Their completion order does not matter, because neither is the
    /// acknowledgment point: the frontier publication is, and it follows both.
    ///
    /// # Errors
    /// Returns an error unless the buffered prefix and its frontier are durable.
    pub async fn sync(&mut self) -> io::Result<()> {
        self.ensure_healthy()?;
        if self.durable_head == self.state.head {
            return Ok(());
        }
        self.poisoned = true;
        let (bodies, records) =
            futures::future::join(self.segment_barrier(), self.file.sync()).await;
        bodies?;
        records?;
        self.segment_files_dirty = false;
        self.segment_links_dirty = false;
        self.publish(self.state).await?;
        self.durable_head = self.state.head;
        self.retain_active_segment_file();
        self.poisoned = false;
        Ok(())
    }

    /// Append a predecessor without releasing a durable acknowledgment.
    ///
    /// # Errors
    /// Returns an error on write failure, capacity exhaustion, or a history conflict.
    pub async fn append_buffered(&mut self, prepare: Frozen<4096>) -> io::Result<()> {
        self.append_batch_buffered(std::slice::from_ref(&prepare))
            .await
    }

    /// Append a contiguous extent, validating every operation before allocation or I/O.
    ///
    /// # Errors
    /// Returns an error on invalid history, capacity exhaustion or failed write.
    pub async fn append_batch_buffered(&mut self, prepares: &[Frozen<4096>]) -> io::Result<()> {
        self.append_batch_inner(prepares, None).await
    }

    /// Retain durable segment bodies and append only their headers and locations.
    /// Non-message operations keep their inline payloads. The caller must first
    /// synchronize every referenced body through the handle that wrote it.
    ///
    /// Segment names in the parent directory remain offset-based. Hard links
    /// owned by this WAL keep referenced inodes alive across retention.
    ///
    /// # Errors
    /// Returns an error for invalid references, history, capacity, or storage.
    pub async fn append_batch_referenced_buffered(
        &mut self,
        prepares: &[Frozen<4096>],
        references: &[Option<SegmentReference>],
    ) -> io::Result<()> {
        if references.len() != prepares.len() {
            return Err(invalid("partition WAL reference count mismatch"));
        }
        self.append_batch_inner(prepares, Some(references)).await
    }

    #[allow(clippy::too_many_lines)]
    async fn append_batch_inner(
        &mut self,
        prepares: &[Frozen<4096>],
        references: Option<&[Option<SegmentReference>]>,
    ) -> io::Result<()> {
        self.ensure_healthy()?;
        self.recovered_prepares.clear();
        let mut state = self.state;
        let mut retained_bytes = self.retained_bytes;
        let mut records: Vec<(u64, StoredPrepare, usize)> = Vec::with_capacity(prepares.len());
        for (index, prepare) in prepares.iter().enumerate() {
            let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
                prepare
                    .as_slice()
                    .get(..size_of::<PrepareHeader>())
                    .ok_or_else(|| invalid("short WAL prepare"))?,
            )
            .map_err(|_| invalid("invalid WAL prepare alignment"))?;
            if self
                .entries
                .get(&header.op)
                .is_some_and(|entry| entry.checksum == header.checksum)
                || records.last().is_some_and(|(op, entry, _)| {
                    *op == header.op && entry.checksum == header.checksum
                })
            {
                continue;
            }
            let adjacent = header.op
                == state
                    .head
                    .checked_add(1)
                    .ok_or_else(|| invalid("WAL op exhausted"))?;
            let extends = if adjacent {
                !state.anchor_known || header.parent == state.head_checksum
            } else {
                self.sparse && header.op > state.head
            };
            if !extends || header.group != state.group {
                return Err(invalid("partition WAL append does not extend its history"));
            }
            let (reference, next_offset) = if let Some(segments) = &mut state.segment_storage {
                if references.is_some() {
                    return Err(invalid(
                        "externally assigned reference in owned segment storage",
                    ));
                }
                segments.reserve(header, prepare.as_slice())?
            } else {
                (references.and_then(|references| references[index]), None)
            };
            if let Some(reference) = reference {
                reference.validate(header, prepare.len())?;
            }
            let length =
                record_length(reference.map_or(prepare.len(), |_| REFERENCED_PREPARE_BYTES))?;
            let body_bytes = record_length(prepare.len())? as u64;
            if retained_bytes.saturating_add(body_bytes) > self.capacity {
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "partition WAL requires checkpoint",
                ));
            }
            records.push((
                header.op,
                StoredPrepare {
                    position: state.length,
                    length,
                    checksum: header.checksum,
                    reference,
                    next_offset,
                    segment_first_timestamp: state.tail_first_timestamp(reference),
                    retained_bytes: body_bytes,
                },
                index,
            ));
            state.length += length as u64;
            retained_bytes += body_bytes;
            state.head = header.op;
            state.head_checksum = header.checksum;
            state.segment_references |= reference.is_some();
            if state
                .certified_log_view
                .is_some_and(|view| header.view > view)
            {
                state.certified_log_view = None;
            }
            if !state.anchor_known {
                state.learn_anchor(header, adjacent)?;
            }
        }
        if records.is_empty() {
            return Ok(());
        }
        let mut extent = Owned::zeroed(
            usize::try_from(state.length - self.state.length)
                .map_err(|_| invalid("WAL extent overflow"))?,
        );
        for (_, record, index) in &records {
            let position = usize::try_from(record.position - self.state.length)
                .map_err(|_| invalid("WAL extent overflow"))?;
            encode_record_into(
                prepares[*index].as_slice(),
                record.reference,
                state.generation,
                &mut extent.as_mut_slice()[position..position + record.length],
            )?;
        }
        self.poisoned = true;
        self.write_segment_bodies(prepares, &records).await?;
        self.retain_segment_inodes(&records).await?;
        let _charge = DISK_USAGE.charge(extent.as_slice().len() as u64);
        self.file.write_aligned(self.state.length, extent).await?;
        for (op, record, _) in records {
            self.entries.insert(op, record);
        }
        self.state = state;
        self.retained_bytes = retained_bytes;
        self.poisoned = false;
        Ok(())
    }

    async fn retain_segment_inodes(
        &mut self,
        records: &[(u64, StoredPrepare, usize)],
    ) -> io::Result<()> {
        if self.state.segment_storage.is_some() {
            return Ok(());
        }
        let mut linked = false;
        let mut retained_segments = BTreeSet::new();
        for (_, record, _) in records {
            if let Some(reference) = record.reference
                && retained_segments.insert((reference.generation, reference.start_offset))
            {
                let retained = reference.path(&self.directory);
                // A failed unlink leaves its path queued for a retry. This
                // append is adopting that very link, so the retry would delete
                // a segment the new generation references. Claiming it back is
                // what makes reusing the existing inode safe.
                self.obsolete.retain(|queued| queued != &retained);
                if !self.storage.exists(&retained).await? {
                    let parent = self
                        .directory
                        .parent()
                        .ok_or_else(|| invalid("referenced segment has no partition directory"))?;
                    let source = parent.join(format!("{:020}.log", reference.start_offset));
                    self.storage.hard_link(&source, &retained).await?;
                    linked = true;
                }
            }
        }
        if linked {
            // A visible frontier must never name an inode whose last durable
            // directory entry a concurrent retention can remove.
            self.storage.sync_directory(&self.directory).await?;
        }
        Ok(())
    }

    /// Rebuild the entry index from the published prefix, which must verify in
    /// full, then from the records past it through
    /// [`Self::recover_unpublished_tail`].
    async fn recover_entries(
        &mut self,
        lost_publication: bool,
        file_length: u64,
    ) -> io::Result<()> {
        let state = self.state;
        let mut position = 0;
        let mut previous = state.checkpoint;
        let mut checksum = state.checkpoint_checksum;
        let mut previous_segment = None;
        while position < state.length {
            let (header, length, prepare, reference) =
                self.read_record(position, state.length).await?;
            let checkpoint_prepare = position == 0 && state.checkpoint_prepare;
            let (next_offset, segment_first_timestamp) = match (state.segment_storage, reference) {
                (Some(segments), Some(reference)) => (
                    Some(segments::batch_next_offset(prepare.as_slice())?),
                    segments.recovered_first_timestamp(
                        reference,
                        prepare.as_slice(),
                        checkpoint_prepare,
                        &mut previous_segment,
                    )?,
                ),
                _ => (None, 0),
            };
            self.recovered_prepares.push(prepare);
            if checkpoint_prepare {
                if header.op != state.checkpoint || header.checksum != state.checkpoint_checksum {
                    return Err(invalid("partition WAL checkpoint prepare mismatch"));
                }
            } else {
                let adjacent = header.op
                    == previous
                        .checked_add(1)
                        .ok_or_else(|| invalid("WAL op overflow"))?;
                if !(adjacent || self.sparse && header.op > previous)
                    || (adjacent && header.parent != checksum)
                {
                    return Err(invalid("partition WAL prepare chain is broken"));
                }
            }
            self.entries.insert(
                header.op,
                StoredPrepare {
                    position,
                    length,
                    checksum: header.checksum,
                    reference,
                    next_offset,
                    segment_first_timestamp,
                    retained_bytes: record_length(header.size as usize)? as u64,
                },
            );
            previous = header.op;
            checksum = header.checksum;
            position += length as u64;
        }
        if position != state.length || previous != state.head || checksum != state.head_checksum {
            return Err(invalid("partition WAL frontier disagrees with its data"));
        }
        self.retained_bytes = self
            .entries
            .values()
            .map(|entry| entry.retained_bytes)
            .sum();
        self.recover_unpublished_tail(previous, checksum, lost_publication, file_length)
            .await
    }

    /// Recover the records past the published frontier.
    ///
    /// The frontier is not the acknowledgment point of every group: one that
    /// completes on replication acknowledges a prepare its writer has only
    /// queued. So the records past the frontier can be acknowledged history,
    /// and an open keeps the ones it can vouch for.
    ///
    /// With `lost_publication` a slot failed to verify, which can happen only
    /// while a publication was in flight. The writer is serial and publishes
    /// after both data barriers, so that publication proves every record before
    /// it was already durable: between the surviving frontier and the end of
    /// the data file the records are complete, and every one of them is
    /// adopted. This walk REFUSES instead of stopping. Nothing left on disk
    /// says how far the lost publication reached, so a record that does not
    /// verify there cannot be dismissed as an unwritten tail. It is damage to
    /// history a barrier covered, and the partition has to fence and rebuild
    /// from its peers rather than open a truncated log.
    ///
    /// When every slot verifies, no barrier covered the tail, and a record that
    /// does not verify is a write the crash cut short. The walk stops there,
    /// and the caller drops what follows, then writes what precedes again and
    /// syncs it before publishing it. The walk also stops at a record of a
    /// view above the certified one. Adopting it clears the certificate, and a
    /// replica that boots certified from its published prefix would then boot
    /// barred from elections. What stays is the history the journal held at
    /// one moment before the crash, certified as it was then.
    async fn recover_unpublished_tail(
        &mut self,
        mut previous: u64,
        mut checksum: u128,
        lost_publication: bool,
        file_length: u64,
    ) -> io::Result<()> {
        // Bounded by the protocol, never by `capacity`: that budget is
        // configurable and only gates admission, so a lowered one must still
        // reopen the history it already accepted.
        if lost_publication && file_length > PARTITION_WAL_CAPACITY_MAX {
            return Err(invalid("partition WAL recovered tail exceeds its bounds"));
        }
        let limit = file_length.min(PARTITION_WAL_CAPACITY_MAX);
        let mut position = self.state.length;
        let discarded = loop {
            if position >= limit {
                break None;
            }
            let (prepare, entry, mut state) = match self
                .verify_tail_record(position, limit, previous, checksum)
                .await
            {
                Ok(record) => record,
                Err(error) if !lost_publication && is_damage(&error) => {
                    break Some(error.to_string());
                }
                Err(error) => return Err(error),
            };
            let header = *prepare.header();
            let uncertified = state
                .certified_log_view
                .is_none_or(|view| header.view > view);
            // The caller writes a kept record again before it publishes it,
            // and only owned segment storage can write a body.
            let foreign_body = entry.reference.is_some() && state.segment_storage.is_none();
            if !lost_publication && (uncertified || foreign_body) {
                break Some(if uncertified {
                    UNCERTIFIED_TAIL.to_owned()
                } else {
                    FOREIGN_TAIL_BODY.to_owned()
                });
            }
            if uncertified {
                state.certified_log_view = None;
            }
            self.retained_bytes += entry.retained_bytes;
            self.recovered_prepares.push(prepare);
            self.entries.insert(header.op, entry);
            self.state = state;
            previous = header.op;
            checksum = header.checksum;
            position = state.length;
        };
        if let Some(reason) = discarded {
            // These can be acknowledged writes of a group that completes on
            // replication, so the cut must not pass unseen.
            tracing::warn!(
                group = self.state.group,
                incarnation = self.state.incarnation,
                head = self.state.head,
                discarded_bytes = limit - position,
                reason,
                "discarding unpublished partition WAL records"
            );
        }
        Ok(())
    }

    /// The record at `position` with the entry and the journal state that
    /// adopting it yields, once its envelope, body, chain link and segment
    /// boundary verify.
    async fn verify_tail_record(
        &self,
        position: u64,
        limit: u64,
        previous: u64,
        checksum: u128,
    ) -> io::Result<(Message<PrepareHeader>, StoredPrepare, JournalState)> {
        let (header, length, prepare, reference) = self.read_record(position, limit).await?;
        let next_op = previous
            .checked_add(1)
            .ok_or_else(|| invalid("WAL op overflow"))?;
        let adjacent = header.op == next_op;
        if !(adjacent || self.sparse && header.op > previous)
            || (adjacent && self.state.anchor_known && header.parent != checksum)
        {
            return Err(invalid("partition WAL prepare chain is broken"));
        }
        let retained_bytes = record_length(header.size as usize)? as u64;
        let mut state = self.state;
        let next_offset = if let Some(segments) = &mut state.segment_storage {
            let (reserved, next_offset) = segments.reserve(&header, prepare.as_slice())?;
            if reserved != reference || !segments.valid() {
                return Err(invalid("partition WAL recovered segment boundary mismatch"));
            }
            next_offset
        } else {
            None
        };
        state.length = position + length as u64;
        state.head = header.op;
        state.head_checksum = header.checksum;
        state.segment_references |= reference.is_some();
        if !state.anchor_known {
            state.learn_anchor(&header, adjacent)?;
        }
        let entry = StoredPrepare {
            position,
            length,
            checksum: header.checksum,
            reference,
            next_offset,
            segment_first_timestamp: state.tail_first_timestamp(reference),
            retained_bytes,
        };
        Ok((prepare, entry, state))
    }

    /// Drop every file the recovered history does not retain.
    async fn remove_obsolete_history(&mut self) -> io::Result<()> {
        self.discover_obsolete().await?;
        self.cleanup_obsolete().await;
        Ok(())
    }

    async fn discover_obsolete(&mut self) -> io::Result<()> {
        let retained = self.retained_segment_paths(&self.entries, self.state.segment_storage);
        for entry in self.storage.entries(&self.directory).await? {
            let Some(name) = entry.name.to_str() else {
                continue;
            };
            let generation = name
                .strip_prefix("prepares-")
                .and_then(|name| name.strip_suffix(".wal"))
                .and_then(|value| value.parse::<u64>().ok());
            if !entry.directory
                && (generation.is_some_and(|generation| generation != self.state.generation)
                    || name == FRONTIER_TEMPORARY_NAME
                    || (is_retained_segment_name(name)
                        && !retained.contains(&self.directory.join(&entry.name))))
            {
                self.obsolete.push_back(self.directory.join(entry.name));
            }
        }
        Ok(())
    }

    /// Attempt every queued obsolete file once, and retry a directory barrier
    /// a previous pass could not complete. Failed unlinks stay queued.
    /// Does nothing when the queue is empty and no barrier is owed.
    ///
    /// Off the append path, so the unlinks and the barrier do not sit inside a
    /// group's durability. A generation reaches the queue from the boot scan,
    /// or from the rewrite behind a checkpoint, a truncate, or a reset, and
    /// always after the publication that stops naming it, so nothing here is
    /// still reachable by a reader or a recovery. The writer owns the journal,
    /// so this runs between mutations and never beside one.
    pub async fn cleanup_obsolete(&mut self) {
        let count = self.obsolete.len();
        for _ in 0..count {
            let Some(path) = self.obsolete.pop_front() else {
                break;
            };
            match self.storage.remove_file(&path).await {
                Ok(()) => self.cleanup_directory_dirty = true,
                Err(error) if error.kind() == io::ErrorKind::NotFound => {
                    self.cleanup_directory_dirty = true;
                }
                Err(error) => {
                    tracing::warn!(%error, path = %path.display(), "cannot remove obsolete partition WAL generation");
                    self.obsolete.push_back(path);
                }
            }
        }
        if self.cleanup_directory_dirty {
            match self.storage.sync_directory(&self.directory).await {
                Ok(()) => self.cleanup_directory_dirty = false,
                Err(error) => tracing::warn!(%error, "cannot synchronize partition WAL cleanup"),
            }
        }
    }

    async fn validate_unpublished_history(storage: &S, directory: &Path) -> io::Result<()> {
        for entry in storage.entries(directory).await? {
            if entry.directory || entry.name == FRONTIER_TEMPORARY_NAME {
                continue;
            }
            // An interrupted first open can leave only its empty generation-zero file.
            // Any other history without its frontier may contain acknowledged data.
            if entry.name != "prepares-0.wal"
                || storage
                    .open(&directory.join(&entry.name), OpenMode::Read)
                    .await?
                    .length()
                    .await?
                    != 0
            {
                return Err(invalid(
                    "partition WAL history exists without its durable frontier",
                ));
            }
        }
        Ok(())
    }

    fn ensure_healthy(&self) -> io::Result<()> {
        if self.poisoned {
            Err(invalid(
                "partition WAL requires recovery after failed mutation",
            ))
        } else {
            Ok(())
        }
    }

    async fn read_record(
        &self,
        position: u64,
        limit: u64,
    ) -> io::Result<(
        PrepareHeader,
        usize,
        Message<PrepareHeader>,
        Option<SegmentReference>,
    )> {
        let (mut buffer, frame_length, reference) =
            self.read_encoded_record(position, limit).await?;
        let length = buffer.as_slice().len();
        if let Some(reference) = reference {
            let payload = &buffer.as_slice()[RECORD_PREFIX..RECORD_PREFIX + frame_length];
            let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
                &payload[..size_of::<PrepareHeader>()],
            )
            .map_err(|_| invalid("invalid referenced prepare header"))?;
            let mut prepare = Owned::zeroed(header.size as usize);
            prepare.as_mut_slice()[..size_of::<PrepareHeader>()]
                .copy_from_slice(&payload[..size_of::<PrepareHeader>()]);
            buffer = self
                .storage
                .open(&reference.path(&self.directory), OpenMode::Read)
                .await?
                .read_aligned_tail(reference.position, prepare, size_of::<PrepareHeader>())
                .await?;
        } else {
            buffer
                .as_mut_slice()
                .copy_within(RECORD_PREFIX..RECORD_PREFIX + frame_length, 0);
            buffer.truncate(frame_length);
        }
        let message = Message::<PrepareHeader>::try_from(buffer)
            .map_err(|_| invalid("invalid partition WAL prepare"))?;
        let header = *message.header();
        if header.command != Command::Prepare
            || header.group != self.state.group
            || header.size as usize != message.as_slice().len()
        {
            return Err(invalid("partition WAL prepare identity mismatch"));
        }
        if reference.is_some()
            && ((header.checksum != 0 && header.identity_checksum() != header.checksum)
                || (header.checksum_body != 0
                    && header.checksum_body
                        != u128::from(XxHash3_64::oneshot(
                            &message.as_slice()[size_of::<PrepareHeader>()..],
                        ))))
        {
            return Err(invalid("referenced segment prepare checksum mismatch"));
        }
        if reference.is_some() && header.checksum_body == 0 {
            // Partition prepares delegate body integrity to the canonical
            // batch, or to the placed batch that stands in for it.
            if segments::is_placed(message.as_slice()) {
                segments::decode_batch(message.as_slice())?;
            } else {
                decode_prepare_slice(message.as_slice())
                    .map_err(|_| invalid("referenced segment message checksum mismatch"))?;
            }
        }
        Ok((header, length, message, reference))
    }

    async fn read_encoded_record(
        &self,
        position: u64,
        limit: u64,
    ) -> io::Result<(Owned<4096>, usize, Option<SegmentReference>)> {
        let prefix = self
            .file
            .read_aligned(position, PARTITION_WAL_BLOCK_SIZE)
            .await?;
        let frame_length = u32::from_le_bytes(
            prefix.as_slice()[..4]
                .try_into()
                .map_err(|_| invalid("invalid WAL prefix"))?,
        ) as usize;
        // The length comes from the file, so one out of range is damage to
        // the record, not the invalid input `record_length` reports.
        let length = record_length(frame_length)
            .map_err(|_| invalid("partition WAL record length is out of range"))?;
        if position
            .checked_add(length as u64)
            .is_none_or(|end| end > limit)
        {
            return Err(invalid("partition WAL record crosses durable frontier"));
        }
        let mut buffer = if length == PARTITION_WAL_BLOCK_SIZE {
            prefix
        } else {
            let mut bytes = Owned::zeroed(length);
            bytes.as_mut_slice()[..PARTITION_WAL_BLOCK_SIZE].copy_from_slice(prefix.as_slice());
            self.file
                .read_aligned_tail(
                    position + PARTITION_WAL_BLOCK_SIZE as u64,
                    bytes,
                    PARTITION_WAL_BLOCK_SIZE,
                )
                .await?
        };
        let bytes = buffer.as_mut_slice();
        let stored_hash = u64::from_le_bytes(
            bytes[16..24]
                .try_into()
                .map_err(|_| invalid("invalid WAL checksum"))?,
        );
        bytes[16..24].fill(0);
        if XxHash3_64::oneshot(&bytes[..RECORD_PREFIX + frame_length]) != stored_hash {
            return Err(invalid("partition WAL record checksum mismatch"));
        }
        let generation = u64::from_le_bytes(
            bytes[8..16]
                .try_into()
                .map_err(|_| invalid("invalid WAL generation"))?,
        );
        if generation != self.state.generation {
            return Err(invalid("partition WAL stale record generation"));
        }
        let kind = u32::from_le_bytes(
            bytes[RECORD_KIND_OFFSET..RECORD_KIND_OFFSET + size_of::<u32>()]
                .try_into()
                .map_err(|_| invalid("invalid WAL record kind"))?,
        );
        if kind != INLINE_RECORD && (kind != SEGMENT_RECORD || !self.state.segment_references) {
            return Err(invalid("unknown partition WAL record kind"));
        }
        let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
            &bytes[RECORD_PREFIX..RECORD_PREFIX + size_of::<PrepareHeader>()],
        )
        .map_err(|_| invalid("invalid partition WAL prepare"))?;
        header
            .validate()
            .map_err(|_| invalid("invalid partition WAL prepare"))?;
        if header.group != self.state.group
            || (kind == INLINE_RECORD && header.size as usize != frame_length)
        {
            return Err(invalid("partition WAL prepare identity mismatch"));
        }
        let reference = if kind == SEGMENT_RECORD {
            if frame_length != REFERENCED_PREPARE_BYTES {
                return Err(invalid("invalid segment reference record size"));
            }
            let reference = SegmentReference::decode(
                &bytes[RECORD_PREFIX + size_of::<PrepareHeader>()..RECORD_PREFIX + frame_length],
            )?;
            reference.validate(header, header.size as usize)?;
            Some(reference)
        } else {
            None
        };
        Ok((buffer, frame_length, reference))
    }

    /// Publish the frontier by overwriting the older of two fixed slots.
    ///
    /// Both slots exist and hold a complete record from the moment the journal
    /// opens ([`Self::install_frontier`]), so a publication is one 4096-byte
    /// overwrite plus `fdatasync`: no create, no truncate, no size change, no
    /// rename and no directory barrier. On a journaling filesystem that is the
    /// difference between zero metadata transactions per acknowledgment and
    /// roughly two, which at thousands of acknowledgments per second per node
    /// costs more than the prepare bytes the batch carries.
    ///
    /// A torn slot fails its checksum and its partner still holds the previous
    /// publication, the guarantee the temporary-file rename used to provide.
    /// Unlike the rename, an unreadable NEWEST slot leaves the published prefix
    /// one publication behind; [`Self::recover_unpublished_tail`] recovers it
    /// from the records themselves.
    ///
    /// The slot follows the sequence's parity, so a publication never overwrites
    /// the copy it would have to fall back on.
    async fn publish(&mut self, state: JournalState) -> io::Result<()> {
        if state
            .segment_storage
            .is_some_and(|segments| !segments.valid())
        {
            return Err(invalid("invalid durable segment boundaries"));
        }
        let sequence = self
            .frontier_sequence
            .checked_add(1)
            .ok_or_else(|| invalid("WAL frontier sequence exhausted"))?;
        self.frontier
            .write_aligned(frontier_offset(sequence), state.encode(sequence))
            .await?;
        self.frontier.sync().await?;
        self.frontier_sequence = sequence;
        Ok(())
    }

    #[allow(clippy::too_many_lines)]
    async fn rewrite(
        &mut self,
        checkpoint: u64,
        checksum: u128,
        truncate: Option<u64>,
        checkpoint_prepare: Option<(Frozen<4096>, Option<SegmentReference>)>,
    ) -> io::Result<()> {
        // A failed publication can leave a newer frontier visible on disk.
        // Poison until reopen instead of overwriting that possibly durable state.
        self.poisoned = true;
        let generation = self
            .state
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("WAL generation exhausted"))?;
        let path = data_path(&self.directory, generation);
        // A failed boot unlink may still name the generation this rewrite
        // adopts. It must no longer be eligible for deferred reclamation.
        self.obsolete.retain(|queued| queued != &path);
        let mut file = self.storage.open(&path, OpenMode::Create).await?;
        let mut entries = BTreeMap::new();
        let mut state = JournalState {
            generation,
            checkpoint,
            checkpoint_checksum: checksum,
            head: checkpoint,
            head_checksum: checksum,
            length: 0,
            checkpoint_prepare: false,
            ..self.state
        };
        if let Some(segments) = &mut state.segment_storage {
            if checkpoint > self.state.checkpoint {
                segments.checkpoint = self
                    .segment_boundary(checkpoint)
                    .ok_or_else(|| invalid("missing segment checkpoint boundary"))?;
            }
            if let Some(from_op) = truncate.filter(|from_op| *from_op > 0) {
                segments.tail = self
                    .segment_boundary(from_op - 1)
                    .ok_or_else(|| invalid("missing segment rollback boundary"))?;
            }
        }
        if let Some((prepare, reference)) = checkpoint_prepare {
            let length =
                record_length(reference.map_or(prepare.len(), |_| REFERENCED_PREPARE_BYTES))?;
            let mut encoded = Owned::zeroed(length);
            encode_record_into(
                prepare.as_slice(),
                reference,
                generation,
                encoded.as_mut_slice(),
            )?;
            let length = encoded.as_slice().len();
            let _charge = DISK_USAGE.charge(length as u64);
            file.write_aligned(0, encoded).await?;
            entries.insert(
                checkpoint,
                StoredPrepare {
                    position: 0,
                    length,
                    checksum,
                    reference,
                    next_offset: None,
                    segment_first_timestamp: state
                        .segment_storage
                        .zip(reference)
                        .and_then(|(segments, reference)| {
                            segments.cursor_first_timestamp(reference)
                        })
                        .unwrap_or(0),
                    retained_bytes: record_length(prepare.len())? as u64,
                },
            );
            state.length = length as u64;
            state.checkpoint_prepare = true;
        }
        let previous_entries: Vec<_> = self
            .entries
            .iter()
            .map(|(&op, &entry)| (op, entry))
            .collect();
        for (op, entry) in previous_entries {
            if op < checkpoint || truncate.is_some_and(|from| op >= from) {
                continue;
            }
            let (record, payload_length, mut reference) = self
                .read_encoded_record(entry.position, self.state.length)
                .await?;
            let mut next_offset = entry.next_offset;
            let payload = &record.as_slice()[RECORD_PREFIX..RECORD_PREFIX + payload_length];
            let mut converted = false;
            if reference.is_none()
                && let Some(segments) = &mut state.segment_storage
            {
                let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
                    &payload[..size_of::<PrepareHeader>()],
                )
                .map_err(|_| invalid("invalid prepare during segment migration"))?;
                if header.operation == Operation::SendMessages
                    && segments::decode_batch(payload)?.base_offset
                        >= segments.tail.position.next_offset
                {
                    (reference, next_offset) = segments.reserve(header, payload)?;
                    if let Some(reference) = reference {
                        self.write_segment_body(
                            reference,
                            &Frozen::from(Owned::copy_from_slice(payload)),
                        )
                        .await?;
                        converted = true;
                    }
                }
            }
            let encoded_length = if converted {
                REFERENCED_PREPARE_BYTES
            } else {
                payload.len()
            };
            let mut encoded = Owned::zeroed(record_length(encoded_length)?);
            if converted {
                encode_record_into(payload, reference, generation, encoded.as_mut_slice())?;
            } else {
                encode_payload_into(
                    payload,
                    if reference.is_some() {
                        SEGMENT_RECORD
                    } else {
                        INLINE_RECORD
                    },
                    generation,
                    encoded.as_mut_slice(),
                )?;
            }
            let length = encoded.as_slice().len();
            let _charge = DISK_USAGE.charge(length as u64);
            file.write_aligned(state.length, encoded).await?;
            entries.insert(
                op,
                StoredPrepare {
                    position: state.length,
                    length,
                    checksum: entry.checksum,
                    reference,
                    next_offset,
                    segment_first_timestamp: if converted {
                        state.tail_first_timestamp(reference)
                    } else {
                        entry.segment_first_timestamp
                    },
                    retained_bytes: entry.retained_bytes,
                },
            );
            state.length += length as u64;
            state.checkpoint_prepare |= op == checkpoint;
            state.head = op;
            state.head_checksum = entry.checksum;
        }
        self.sync_segment_files().await?;
        file.sync().await?;
        self.storage.sync_directory(&self.directory).await?;
        // The outgoing generation too, through the handle that wrote it. A torn
        // publication leaves the older slot naming this generation, and recovery
        // then walks its tail. An unsynced record there is indistinguishable
        // from damage, which would refuse an otherwise sound history.
        self.file.sync().await?;
        self.publish(state).await?;
        let obsolete = data_path(&self.directory, self.state.generation);
        let retained = self.retained_segment_paths(&entries, state.segment_storage);
        self.obsolete.extend(
            self.retained_segment_paths(&self.entries, self.state.segment_storage)
                .into_iter()
                .filter(|path| !retained.contains(path)),
        );
        self.file = file;
        self.state = state;
        self.durable_head = state.head;
        self.entries = entries;
        self.retained_bytes = self
            .entries
            .values()
            .map(|entry| entry.retained_bytes)
            .sum();
        self.retain_active_segment_file();
        self.poisoned = false;
        self.obsolete.push_back(obsolete);
        Ok(())
    }
}

impl<S: DurableStorage> DurableAppend for PartitionPrepareJournal<S> {
    async fn append(&mut self, prepare: Frozen<4096>) -> io::Result<()> {
        self.append_buffered(prepare).await?;
        self.sync().await
    }
}

impl JournalState {
    /// The first batch timestamp of the tail segment, for a body just reserved
    /// there. Zero for a prepare with no body in a segment.
    const fn tail_first_timestamp(&self, reference: Option<SegmentReference>) -> u64 {
        match (self.segment_storage, reference) {
            (Some(segments), Some(_)) => segments.tail.position.first_timestamp,
            _ => 0,
        }
    }

    /// The checkpoint's checksum is the parent of the op right above it. A
    /// sparse WAL whose first op skips past that one learns nothing from it,
    /// which is fine only at the genesis checkpoint, whose checksum is zero.
    fn learn_anchor(&mut self, header: &PrepareHeader, adjacent: bool) -> io::Result<()> {
        if adjacent {
            self.checkpoint_checksum = header.parent;
        } else if self.checkpoint != 0 {
            return Err(invalid(
                "partition WAL cannot skip ops before it knows its checkpoint checksum",
            ));
        }
        self.anchor_known = true;
        Ok(())
    }

    /// Encode one frontier slot into an aligned single-block buffer.
    ///
    /// Aligned, block-sized and written at a block-aligned offset into a file
    /// that never resizes, so the publication already satisfies what `O_DIRECT`
    /// requires of a write and needs no read-modify-write to get there.
    fn encode(self, sequence: u64) -> Owned<4096> {
        let mut buffer = Owned::zeroed(PARTITION_WAL_BLOCK_SIZE);
        let bytes = buffer.as_mut_slice();
        bytes[FRONTIER_SEQUENCE_OFFSET..FRONTIER_SEQUENCE_OFFSET + size_of::<u64>()]
            .copy_from_slice(&sequence.to_le_bytes());
        bytes[..8].copy_from_slice(STATE_MAGIC);
        bytes[SEGMENT_REFERENCES_FLAG] = u8::from(self.segment_references);
        for (offset, value) in [
            (16, self.group),
            (24, self.incarnation),
            (32, self.generation),
            (40, self.length),
            (48, self.checkpoint),
            (72, self.head),
        ] {
            bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        }
        bytes[56..72].copy_from_slice(&self.checkpoint_checksum.to_le_bytes());
        bytes[80..96].copy_from_slice(&self.head_checksum.to_le_bytes());
        bytes[96] = u8::from(self.anchor_known);
        bytes[97] = u8::from(self.checkpoint_prepare);
        bytes[98] = u8::from(self.certified_log_view.is_some());
        bytes[120..124].copy_from_slice(&self.certified_log_view.unwrap_or(0).to_le_bytes());
        // Bytes 104..120 are reserved and stay zero.
        bytes[segments::SEGMENT_STATE_FLAG] = self
            .segment_storage
            .map_or(segments::SEGMENTS_ABSENT, |segments| segments.flag());
        if let Some(segments) = self.segment_storage {
            segments.encode(
                &mut bytes[segments::SEGMENT_STATE_OFFSET
                    ..segments::SEGMENT_STATE_OFFSET + segments::SEGMENT_STATE_BYTES],
            );
            if segments.max_age.is_some() {
                segments.encode_age(
                    &mut bytes
                        [SEGMENT_AGE_OFFSET..SEGMENT_AGE_OFFSET + segments::SEGMENT_AGE_BYTES],
                );
            }
        }
        // Repeat the format tag inside the existing checksum range.
        bytes.copy_within(..8, SEALED_STATE_MAGIC_OFFSET);
        let checksum = XxHash3_64::oneshot(&bytes[16..]);
        bytes[8..16].copy_from_slice(&checksum.to_le_bytes());
        buffer
    }

    fn decode(bytes: &[u8]) -> io::Result<(Self, u64)> {
        if bytes.len() != PARTITION_WAL_BLOCK_SIZE || &bytes[..8] != STATE_MAGIC {
            return Err(invalid("unknown partition WAL frontier format"));
        }
        let read_u64 = |offset| -> io::Result<u64> {
            Ok(u64::from_le_bytes(
                bytes[offset..offset + 8]
                    .try_into()
                    .map_err(|_| invalid("invalid WAL frontier field"))?,
            ))
        };
        if read_u64(8)? != XxHash3_64::oneshot(&bytes[16..]) {
            return Err(invalid("partition WAL frontier checksum mismatch"));
        }
        // The magic sits outside the checksummed range, so this copy inside it
        // is what proves the magic itself was not damaged.
        if bytes[SEALED_STATE_MAGIC_OFFSET..SEALED_STATE_MAGIC_OFFSET + 8] != bytes[..8] {
            return Err(invalid("partition WAL frontier format checksum mismatch"));
        }
        let segment_references = match bytes[SEGMENT_REFERENCES_FLAG] {
            0 => false,
            1 => true,
            _ => return Err(invalid("invalid segment reference flag")),
        };
        let segment_state = &bytes[segments::SEGMENT_STATE_OFFSET
            ..segments::SEGMENT_STATE_OFFSET + segments::SEGMENT_STATE_BYTES];
        let segment_age =
            &bytes[SEGMENT_AGE_OFFSET..SEGMENT_AGE_OFFSET + segments::SEGMENT_AGE_BYTES];
        let state = Self {
            segment_references,
            segment_storage: match bytes[segments::SEGMENT_STATE_FLAG] {
                segments::SEGMENTS_ABSENT => None,
                segments::SEGMENTS_BY_SIZE if segment_references => {
                    Some(SegmentState::decode(segment_state, None, false)?)
                }
                segments::SEGMENTS_BY_SIZE_AND_AGE if segment_references => Some(
                    SegmentState::decode(segment_state, Some(segment_age), false)?,
                ),
                segments::PLACED_SEGMENTS_BY_SIZE if segment_references => {
                    Some(SegmentState::decode(segment_state, None, true)?)
                }
                segments::PLACED_SEGMENTS_BY_SIZE_AND_AGE if segment_references => Some(
                    SegmentState::decode(segment_state, Some(segment_age), true)?,
                ),
                _ => return Err(invalid("invalid segment storage flag")),
            },
            group: read_u64(16)?,
            incarnation: read_u64(24)?,
            generation: read_u64(32)?,
            length: read_u64(40)?,
            checkpoint: read_u64(48)?,
            head: read_u64(72)?,
            anchor_known: match bytes[96] {
                0 => false,
                1 => true,
                _ => return Err(invalid("invalid WAL anchor flag")),
            },
            checkpoint_prepare: match bytes[97] {
                0 => false,
                1 => true,
                _ => return Err(invalid("invalid checkpoint prepare flag")),
            },
            certified_log_view: match bytes[98] {
                0 => None,
                1 => Some(u32::from_le_bytes(
                    bytes[120..124]
                        .try_into()
                        .map_err(|_| invalid("invalid certified view"))?,
                )),
                _ => return Err(invalid("invalid certified view flag")),
            },
            checkpoint_checksum: u128::from_le_bytes(
                bytes[56..72]
                    .try_into()
                    .map_err(|_| invalid("invalid checkpoint checksum"))?,
            ),
            head_checksum: u128::from_le_bytes(
                bytes[80..96]
                    .try_into()
                    .map_err(|_| invalid("invalid head checksum"))?,
            ),
        };
        if state.length > PARTITION_WAL_CAPACITY_MAX
            || !state.length.is_multiple_of(PARTITION_WAL_BLOCK_SIZE as u64)
            || state.head < state.checkpoint
            || (!state.anchor_known && state.head != state.checkpoint)
            || (state.checkpoint_prepare
                && (state.checkpoint == 0 || state.length == 0 || !state.anchor_known))
        {
            return Err(invalid("invalid partition WAL frontier bounds"));
        }
        Ok((state, read_u64(FRONTIER_SEQUENCE_OFFSET)?))
    }
}

/// Byte offset of the slot a publication sequence owns. Alternating by parity is
/// what keeps a publication off the copy it would have to fall back on.
const fn frontier_offset(sequence: u64) -> u64 {
    (sequence % FRONTIER_SLOTS as u64) * PARTITION_WAL_BLOCK_SIZE as u64
}

/// The newest verifying slot in `bytes`, its publication sequence, and how
/// many whole slots verified. See [`PartitionPrepareJournal::read_frontier`].
fn newest_frontier_slot(bytes: &[u8]) -> (Option<JournalState>, u64, usize) {
    let mut newest = None;
    let mut sequence = 0;
    let mut verified = 0;
    for slot in bytes.as_chunks::<PARTITION_WAL_BLOCK_SIZE>().0 {
        if let Ok((state, slot_sequence)) = JournalState::decode(slot) {
            verified += 1;
            if newest.is_none() || slot_sequence > sequence {
                newest = Some(state);
                sequence = slot_sequence;
            }
        }
    }
    (newest, sequence, verified)
}

/// Padded size of a prepare record, including its envelope.
///
/// # Errors
/// Returns an error for a frame outside the protocol size bounds.
pub fn record_length(frame_length: usize) -> io::Result<usize> {
    if !(size_of::<PrepareHeader>()..=PREPARE_BYTES_MAX).contains(&frame_length) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "partition prepare size {frame_length} exceeds or falls below the supported range {}..={PREPARE_BYTES_MAX} bytes",
                size_of::<PrepareHeader>()
            ),
        ));
    }
    Ok((RECORD_PREFIX + frame_length).next_multiple_of(PARTITION_WAL_BLOCK_SIZE))
}

fn encode_record_into(
    prepare: &[u8],
    reference: Option<SegmentReference>,
    generation: u64,
    bytes: &mut [u8],
) -> io::Result<()> {
    if let Some(reference) = reference {
        let mut payload = [0; REFERENCED_PREPARE_BYTES];
        payload[..size_of::<PrepareHeader>()]
            .copy_from_slice(&prepare[..size_of::<PrepareHeader>()]);
        reference.encode(&mut payload[size_of::<PrepareHeader>()..]);
        encode_payload_into(&payload, SEGMENT_RECORD, generation, bytes)
    } else {
        encode_payload_into(prepare, INLINE_RECORD, generation, bytes)
    }
}

fn encode_payload_into(
    payload: &[u8],
    kind: u32,
    generation: u64,
    bytes: &mut [u8],
) -> io::Result<()> {
    let length = u32::try_from(payload.len()).map_err(|_| invalid("oversized prepare"))?;
    bytes[..4].copy_from_slice(&length.to_le_bytes());
    bytes[RECORD_KIND_OFFSET..RECORD_KIND_OFFSET + size_of::<u32>()]
        .copy_from_slice(&kind.to_le_bytes());
    bytes[8..16].copy_from_slice(&generation.to_le_bytes());
    bytes[RECORD_PREFIX..RECORD_PREFIX + payload.len()].copy_from_slice(payload);
    let checksum = XxHash3_64::oneshot(&bytes[..RECORD_PREFIX + payload.len()]);
    bytes[16..24].copy_from_slice(&checksum.to_le_bytes());
    Ok(())
}

impl SegmentReference {
    fn validate(self, header: &PrepareHeader, frame_length: usize) -> io::Result<()> {
        if header.command != Command::Prepare
            || header.operation != Operation::SendMessages
            || header.size as usize != frame_length
            || !(size_of::<PrepareHeader>() + BATCH_HEADER_SIZE..=PREPARE_BYTES_MAX)
                .contains(&frame_length)
            || self.length != (frame_length - size_of::<PrepareHeader>()) as u64
            || self.position.checked_add(self.length).is_none()
        {
            return Err(invalid("invalid partition WAL segment reference"));
        }
        Ok(())
    }

    fn path(self, directory: &Path) -> PathBuf {
        segment_path(directory, self.generation, self.start_offset)
    }

    fn encode(self, bytes: &mut [u8]) {
        for (field, value) in bytes
            .as_chunks_mut::<{ size_of::<u64>() }>()
            .0
            .iter_mut()
            .zip([
                self.generation,
                self.start_offset,
                self.position,
                self.length,
            ])
        {
            field.copy_from_slice(&value.to_le_bytes());
        }
    }

    fn decode(bytes: &[u8]) -> io::Result<Self> {
        if bytes.len() != SEGMENT_REFERENCE_BYTES {
            return Err(invalid("invalid partition WAL segment reference size"));
        }
        let mut fields = [0; SEGMENT_REFERENCE_BYTES / size_of::<u64>()];
        for (field, bytes) in fields
            .iter_mut()
            .zip(bytes.as_chunks::<{ size_of::<u64>() }>().0)
        {
            *field = u64::from_le_bytes(*bytes);
        }
        let [generation, start_offset, position, length] = fields;
        Ok(Self {
            generation,
            start_offset,
            position,
            length,
        })
    }
}

fn segment_path(directory: &Path, generation: u64, start_offset: u64) -> PathBuf {
    directory.join(format!("segment-{generation}-{start_offset}.log"))
}

fn referenced_segments(
    entries: &BTreeMap<u64, StoredPrepare>,
    directory: &Path,
) -> BTreeSet<PathBuf> {
    entries
        .values()
        .filter_map(|entry| entry.reference.map(|reference| reference.path(directory)))
        .collect()
}

fn is_retained_segment_name(name: &str) -> bool {
    name.strip_prefix("segment-")
        .and_then(|name| name.strip_suffix(".log"))
        .and_then(|name| name.split_once('-'))
        .is_some_and(|(generation, start_offset)| {
            generation.parse::<u64>().is_ok() && start_offset.parse::<u64>().is_ok()
        })
}

fn data_path(directory: &Path, generation: u64) -> PathBuf {
    directory.join(format!("prepares-{generation}.wal"))
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

/// Whether `error` says a record is absent or does not verify, as opposed to
/// a failure to read it. Only the first may end a recovered tail: a failed
/// read must fail the open and leave every byte in place.
fn is_damage(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof | io::ErrorKind::NotFound
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use compio::fs::File;
    use compio::io::AsyncWriteAtExt;
    use iggy_binary_protocol::Operation;
    use iggy_binary_protocol::batch::BatchHeader;
    use iggy_binary_protocol::placement::{PLACED_BATCH_SIZE, PlacedBatch, Placement};
    use std::cell::RefCell;
    use std::rc::Rc;
    use tempfile::tempdir;

    use crate::durable_storage::StorageEntry;

    #[cfg(target_os = "linux")]
    use server_common::fs_utils::supports_preallocation;
    #[cfg(target_os = "linux")]
    use std::os::unix::fs::MetadataExt;

    const REFERENCE_TEST_BODY_BYTES: usize = 1024 * 1024;
    #[cfg(target_os = "linux")]
    const FILE_BLOCK_BYTES: u64 = 512;

    /// Reclamation used to run at the head of every append, so an unlink and a
    /// directory barrier for a generation the append does not touch landed
    /// inside the acknowledgement it was waiting on. The append must leave the
    /// queue alone and the writer must drain it between mutations instead.
    #[compio::test]
    async fn append_leaves_obsolete_files_for_the_writer_to_reclaim() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();

        let stale = directory.join("prepares-6.wal");
        std::fs::write(&stale, b"a generation a checkpoint replaced").unwrap();
        journal.obsolete.push_back(stale.clone());

        let prepare = prepare(1, 0);
        journal
            .append_batch_buffered(&[prepare.into_frozen()])
            .await
            .unwrap();
        journal.sync().await.unwrap();

        assert!(
            stale.exists(),
            "the acknowledgement must not have waited on the unlink"
        );

        journal.cleanup_obsolete().await;

        assert!(!stale.exists());
    }

    #[compio::test]
    async fn cleanup_reclaims_all_generations_queued_between_writer_passes() {
        const GENERATIONS: u64 = 64;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let mut parent = 0;
        for op in 1..=GENERATIONS {
            let entry = prepare(op, parent);
            parent = entry.header().checksum;
            journal.append(entry.into_frozen()).await.unwrap();
            journal.checkpoint(op).await.unwrap();
        }
        let retired: Vec<_> = journal.obsolete.iter().cloned().collect();
        assert_eq!(retired.len(), usize::try_from(GENERATIONS).unwrap());
        journal.cleanup_obsolete().await;
        assert!(
            journal.obsolete.is_empty(),
            "one reclaim pass must keep up with a writer's accumulated generations"
        );
        assert!(retired.iter().all(|path| !path.exists()));
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.checkpoint_op(), GENERATIONS);
        assert_eq!(journal.head(), GENERATIONS);
    }

    #[compio::test]
    async fn a_rewrite_reclaims_the_wal_path_it_reuses() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        journal.append(first.clone().into_frozen()).await.unwrap();

        // A crash before publishing the frontier can leave the next generation
        // on disk; a failed boot unlink leaves that path queued for retry.
        let reused = data_path(&directory, journal.state.generation + 1);
        std::fs::write(&reused, b"unpublished generation").unwrap();
        journal.obsolete.push_back(reused.clone());
        journal.checkpoint(1).await.unwrap();
        let second = prepare(2, first.header().checksum);
        journal.append(second.clone().into_frozen()).await.unwrap();
        journal.cleanup_obsolete().await;
        assert!(reused.exists(), "cleanup must retain the published WAL");
        drop(journal);

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), second.as_slice());
    }

    /// A failed unlink leaves its path queued for a retry. When a later append
    /// references that same segment again it adopts the link already on disk,
    /// so the retry would delete an inode the live generation depends on.
    #[compio::test]
    async fn an_append_reclaims_the_retained_link_it_adopts() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();

        let prepare = sized_prepare(1, 0, size_of::<PrepareHeader>() + 4096);
        let parent = prepare.header().checksum;
        let reference = write_segment(partition.path(), 0, 0, &prepare).await;
        let retained = reference.path(&directory);
        journal
            .append_batch_referenced_buffered(&[prepare.into_frozen()], &[Some(reference)])
            .await
            .unwrap();
        journal.sync().await.unwrap();
        assert!(retained.exists(), "the body link must exist to be adopted");

        // Stand in for a removal that failed and was queued again.
        journal.obsolete.push_back(retained.clone());

        let second = sized_prepare(2, parent, size_of::<PrepareHeader>() + 4096);
        journal
            .append_batch_referenced_buffered(&[second.into_frozen()], &[Some(reference)])
            .await
            .unwrap();
        journal.sync().await.unwrap();
        journal.cleanup_obsolete().await;

        assert!(
            retained.exists(),
            "reclamation must not delete a link the newest generation references"
        );
    }

    #[compio::test]
    async fn referenced_bodies_survive_retention_and_checkpoint_without_wal_copies() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let first = sized_prepare(1, 0, size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES);
        let second = sized_prepare(
            2,
            first.header().checksum,
            size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES,
        );
        let first_reference = write_segment(partition.path(), 0, 0, &first).await;
        let second_reference = write_segment(partition.path(), 0, 1, &second).await;
        journal
            .append_batch_referenced_buffered(
                &[first.clone().into_frozen(), second.clone().into_frozen()],
                &[Some(first_reference), Some(second_reference)],
            )
            .await
            .unwrap();
        assert!(!journal.contains(second.header()));
        journal.sync().await.unwrap();
        assert_eq!(journal.size_bytes(), 2 * PARTITION_WAL_BLOCK_SIZE as u64);
        for offset in [0, 1] {
            DiskStorage
                .remove_file(&partition.path().join(format!("{offset:020}.log")))
                .await
                .unwrap();
        }
        DiskStorage.sync_directory(partition.path()).await.unwrap();
        drop(journal);

        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), second.as_slice());
        journal.checkpoint(2).await.unwrap();
        assert_eq!(journal.size_bytes(), PARTITION_WAL_BLOCK_SIZE as u64);
        journal.cleanup_obsolete().await;
        assert!(!first_reference.path(&directory).exists());
        assert!(second_reference.path(&directory).exists());
        drop(journal);

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].as_slice(), second.as_slice());
    }

    #[compio::test]
    async fn truncating_a_reference_keeps_the_shared_segment_for_its_retained_prefix() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let first = sized_prepare(1, 0, size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES);
        let second = sized_prepare(
            2,
            first.header().checksum,
            size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES,
        );
        let first_reference = write_segment(partition.path(), 0, 0, &first).await;
        let mut segment = DiskStorage
            .open(
                &partition.path().join("00000000000000000000.log"),
                OpenMode::ReadWrite,
            )
            .await
            .unwrap();
        DurableFile::write(
            &mut segment,
            first_reference.length,
            second.as_slice()[size_of::<PrepareHeader>()..].to_vec(),
        )
        .await
        .unwrap();
        DurableFile::sync(&segment).await.unwrap();
        let second_reference = SegmentReference {
            position: first_reference.length,
            ..first_reference
        };
        journal
            .append_batch_referenced_buffered(
                &[first.clone().into_frozen(), second.into_frozen()],
                &[Some(first_reference), Some(second_reference)],
            )
            .await
            .unwrap();
        journal.sync().await.unwrap();
        journal.truncate_from(2).await.unwrap();
        assert!(first_reference.path(&directory).exists());
        DurableFile::truncate(&segment, first_reference.length)
            .await
            .unwrap();
        let replacement = sized_prepare(
            2,
            first.header().checksum,
            size_of::<PrepareHeader>() + BATCH_HEADER_SIZE,
        );
        DurableFile::write(
            &mut segment,
            first_reference.length,
            replacement.as_slice()[size_of::<PrepareHeader>()..].to_vec(),
        )
        .await
        .unwrap();
        DurableFile::sync(&segment).await.unwrap();
        journal
            .append_batch_referenced_buffered(
                &[replacement.clone().into_frozen()],
                &[Some(SegmentReference {
                    length: BATCH_HEADER_SIZE as u64,
                    ..second_reference
                })],
            )
            .await
            .unwrap();
        journal.sync().await.unwrap();
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), replacement.as_slice());
    }

    #[compio::test]
    async fn references_coexist_with_legacy_records_and_survive_segment_replacement() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let legacy = prepare(1, 0);
        journal.append(legacy.clone().into_frozen()).await.unwrap();
        assert_eq!(
            &std::fs::read(directory.join("frontier")).unwrap()[..8],
            STATE_MAGIC
        );
        let first = sized_prepare(
            2,
            legacy.header().checksum,
            size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES,
        );
        let first_reference = write_segment(partition.path(), 0, 0, &first).await;
        journal
            .append_batch_referenced_buffered(
                &[first.clone().into_frozen()],
                &[Some(first_reference)],
            )
            .await
            .unwrap();
        journal.sync().await.unwrap();
        let published = std::fs::read(directory.join("frontier")).unwrap();
        assert_eq!(&published[..8], STATE_MAGIC);
        assert!(
            published
                .as_chunks::<PARTITION_WAL_BLOCK_SIZE>()
                .0
                .iter()
                .any(|slot| slot[SEGMENT_REFERENCES_FLAG] == 1)
        );
        DiskStorage
            .remove_file(&partition.path().join("00000000000000000000.log"))
            .await
            .unwrap();
        let second = sized_prepare(
            3,
            first.header().checksum,
            size_of::<PrepareHeader>() + BATCH_HEADER_SIZE,
        );
        let second_reference = write_segment(partition.path(), 1, 0, &second).await;
        journal
            .append_batch_referenced_buffered(
                &[second.clone().into_frozen()],
                &[Some(second_reference)],
            )
            .await
            .unwrap();
        journal.sync().await.unwrap();
        drop(journal);

        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[0].as_slice(), legacy.as_slice());
        assert_eq!(recovered[1].as_slice(), first.as_slice());
        assert_eq!(recovered[2].as_slice(), second.as_slice());
        journal.truncate_from(3).await.unwrap();
        assert!(first_reference.path(&directory).exists());
        journal.cleanup_obsolete().await;
        assert!(!second_reference.path(&directory).exists());
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            journal.prepares().await.unwrap()[1].as_slice(),
            first.as_slice()
        );
    }

    #[compio::test]
    async fn recovery_sweeps_unpublished_references_and_keeps_the_durable_prefix() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        journal.append(first.clone().into_frozen()).await.unwrap();
        let second = sized_prepare(
            2,
            first.header().checksum,
            size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES,
        );
        let reference = write_segment(partition.path(), 0, 0, &second).await;
        journal
            .append_batch_referenced_buffered(&[second.into_frozen()], &[Some(reference)])
            .await
            .unwrap();
        assert!(reference.path(&directory).exists());
        drop(journal);

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 1);
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            first.as_slice()
        );
        assert!(!reference.path(&directory).exists());
    }

    #[compio::test]
    async fn recovery_refuses_missing_torn_or_corrupt_referenced_bodies_without_rewriting_evidence()
    {
        for damage in ["missing", "torn", "corrupt"] {
            let partition = tempdir().unwrap();
            let directory = partition.path().join("prepares-7");
            let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap();
            let first = sized_prepare(1, 0, size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES);
            let reference = write_segment(partition.path(), 0, 0, &first).await;
            journal
                .append_batch_referenced_buffered(&[first.into_frozen()], &[Some(reference)])
                .await
                .unwrap();
            journal.sync().await.unwrap();
            drop(journal);
            let wal = std::fs::read(data_path(&directory, 0)).unwrap();
            let frontier = std::fs::read(directory.join("frontier")).unwrap();
            let retained = reference.path(&directory);
            if damage == "missing" {
                DiskStorage.remove_file(&retained).await.unwrap();
            } else {
                let mut file = DiskStorage
                    .open(&retained, OpenMode::ReadWrite)
                    .await
                    .unwrap();
                if damage == "torn" {
                    DurableFile::truncate(&file, reference.length - 1)
                        .await
                        .unwrap();
                } else {
                    DurableFile::write(&mut file, reference.length - 1, vec![0])
                        .await
                        .unwrap();
                }
                DurableFile::sync(&file).await.unwrap();
            }
            assert!(
                PartitionPrepareJournal::open(&directory, 42, 7)
                    .await
                    .is_err(),
                "{damage}"
            );
            assert_eq!(
                std::fs::read(data_path(&directory, 0)).unwrap(),
                wal,
                "{damage}"
            );
            assert_eq!(
                std::fs::read(directory.join("frontier")).unwrap(),
                frontier,
                "{damage}"
            );
        }
    }

    #[compio::test]
    async fn invalid_references_are_rejected_before_modifying_history() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let first = sized_prepare(1, 0, size_of::<PrepareHeader>() + REFERENCE_TEST_BODY_BYTES)
            .into_frozen();
        let reference = SegmentReference {
            generation: 0,
            start_offset: 0,
            position: 0,
            length: REFERENCE_TEST_BODY_BYTES as u64,
        };
        for invalid_reference in [
            SegmentReference {
                length: reference.length - 1,
                ..reference
            },
            SegmentReference {
                position: u64::MAX,
                ..reference
            },
        ] {
            assert!(
                journal
                    .append_batch_referenced_buffered(
                        std::slice::from_ref(&first),
                        &[Some(invalid_reference)]
                    )
                    .await
                    .is_err()
            );
        }
        assert!(
            journal
                .append_batch_referenced_buffered(&[first], &[])
                .await
                .is_err()
        );
        assert_eq!(journal.head(), 0);
        assert_eq!(journal.size_bytes(), 0);
        assert!(!reference.path(&directory).exists());
        assert!(!journal.poisoned);
    }

    async fn write_segment(
        partition: &Path,
        generation: u64,
        start_offset: u64,
        prepare: &Message<PrepareHeader>,
    ) -> SegmentReference {
        let body = &prepare.as_slice()[size_of::<PrepareHeader>()..];
        let path = partition.join(format!("{start_offset:020}.log"));
        let mut file = DiskStorage.open(&path, OpenMode::Create).await.unwrap();
        DurableFile::write(&mut file, 0, body.to_vec())
            .await
            .unwrap();
        DurableFile::sync(&file).await.unwrap();
        DiskStorage.sync_directory(partition).await.unwrap();
        SegmentReference {
            generation,
            start_offset,
            position: 0,
            length: body.len() as u64,
        }
    }

    #[compio::test]
    async fn given_buffered_appends_past_the_frontier_when_reopened_should_keep_and_publish_them() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        let third = prepare(3, second.header().checksum);
        journal.append(first.clone().into_frozen()).await.unwrap();
        for buffered in [&second, &third] {
            journal
                .append_buffered(buffered.clone().into_frozen())
                .await
                .unwrap();
        }
        assert!(journal.contains(first.header()));
        assert!(!journal.contains(second.header()));
        drop(journal);
        let (published, _) = JournalState::decode(&published_frontier(directory.path())).unwrap();
        assert_eq!(published.head, 1);
        let written = std::fs::read(data_path(directory.path(), 0)).unwrap();

        // Twice: the second open reads what the first one published.
        for _ in 0..2 {
            let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
                .await
                .unwrap();
            assert_eq!(journal.head(), 3);
            assert!(journal.contains(third.header()));
            // The open writes the kept records again. A second crash during
            // that leaves the file intact only if they are the same bytes.
            assert_eq!(
                std::fs::read(data_path(directory.path(), 0)).unwrap(),
                written
            );
            let recovered = journal.prepares().await.unwrap();
            for (recovered, appended) in recovered.iter().zip([&first, &second, &third]) {
                assert_eq!(recovered.as_slice(), appended.as_slice());
            }
            assert_eq!(
                journal.file.metadata().await.unwrap().len(),
                journal.size_bytes()
            );
            let (published, _) =
                JournalState::decode(&published_frontier(directory.path())).unwrap();
            assert_eq!(published.head, 3);
            assert_eq!(published.certified_log_view, Some(0));
        }
    }

    #[compio::test]
    async fn given_a_damaged_record_in_the_tail_when_reopened_should_keep_what_precedes_it() {
        for damage in ["zeroed", "shortened"] {
            let directory = tempdir().unwrap();
            let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
                .await
                .unwrap();
            let first = prepare(1, 0);
            let second = prepare(2, first.header().checksum);
            let third = prepare(3, second.header().checksum);
            let fourth = prepare(4, third.header().checksum);
            journal.append(first.into_frozen()).await.unwrap();
            for buffered in [&second, &third, &fourth] {
                journal
                    .append_buffered(buffered.clone().into_frozen())
                    .await
                    .unwrap();
            }
            let damaged = journal.entries[&3];
            let position = usize::try_from(damaged.position).unwrap();
            let data = data_path(directory.path(), journal.state.generation);
            drop(journal);
            let mut records = std::fs::read(&data).unwrap();
            match damage {
                "zeroed" => records[position..position + damaged.length].fill(0),
                "shortened" => records.truncate(position + PARTITION_WAL_BLOCK_SIZE / 2),
                _ => unreachable!(),
            }
            std::fs::write(&data, &records).unwrap();

            let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
                .await
                .unwrap_or_else(|error| panic!("{damage}: a cut tail must not refuse: {error}"));
            assert_eq!(journal.head(), 2, "{damage}");
            assert!(journal.contains(second.header()), "{damage}");
            // The intact fourth record follows damage, so nothing vouches for
            // the chain it extends.
            assert_eq!(std::fs::metadata(&data).unwrap().len(), damaged.position);
            journal.append(third.clone().into_frozen()).await.unwrap();
            drop(journal);
            let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
                .await
                .unwrap();
            assert_eq!(journal.head(), 3, "{damage}");
        }
    }

    #[compio::test]
    async fn given_a_zeroed_record_under_the_frontier_when_reopened_should_refuse_it_as_damage() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        let damaged = journal.entries[&2];
        let position = usize::try_from(damaged.position).unwrap();
        let data = data_path(directory.path(), journal.state.generation);
        drop(journal);
        let mut records = std::fs::read(&data).unwrap();
        records[position..position + damaged.length].fill(0);
        std::fs::write(&data, &records).unwrap();

        // Boot fences one partition on this kind and stops the node on a
        // failed call, so damage must not read as one.
        let error = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .err()
            .expect("a published record that is gone must refuse the open");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData, "{error}");
    }

    #[compio::test]
    async fn given_a_tail_record_of_a_later_view_when_reopened_should_stop_before_it_and_stay_certified()
     {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        let third = prepare_in_view(3, second.header().checksum, 1);
        let fourth = prepare_in_view(4, third.header().checksum, 1);
        journal.append(first.into_frozen()).await.unwrap();
        for buffered in [&second, &third, &fourth] {
            journal
                .append_buffered(buffered.clone().into_frozen())
                .await
                .unwrap();
        }
        assert_eq!(journal.certified_log_view(), None);
        drop(journal);

        // Keeping the later view would publish the cleared certificate, and
        // the replica would boot barred from elections.
        let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 2);
        assert_eq!(journal.certified_log_view(), Some(0));
        assert_eq!(
            journal.file.metadata().await.unwrap().len(),
            journal.size_bytes()
        );
    }

    #[compio::test]
    async fn given_no_certificate_when_reopened_should_keep_nothing_past_the_frontier() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        journal.truncate_from(2).await.unwrap();
        journal.append_buffered(second.into_frozen()).await.unwrap();
        drop(journal);

        let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.certified_log_view(), None);
        assert_eq!(journal.head(), 1);
    }

    #[compio::test]
    async fn a_lost_frontier_slot_recovers_the_acknowledged_tail() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        // Publication alternates two slots of one file in place: no temporary
        // name is created and renamed per acknowledgment.
        let path = directory.path().join("frontier");
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            FRONTIER_BYTES as u64
        );
        assert!(!directory.path().join("frontier.tmp").exists());
        let newest = usize::try_from(journal.frontier_sequence % FRONTIER_SLOTS as u64).unwrap()
            * PARTITION_WAL_BLOCK_SIZE;
        drop(journal);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
        std::fs::write(&path, bytes).unwrap();
        // The surviving slot names op 1, but op 2 was acknowledged: recovery
        // walks past the frontier it could read and adopts the verified record.
        let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 2);
        assert_eq!(journal.prepares().await.unwrap().len(), 2);
    }

    #[compio::test]
    async fn a_lost_frontier_slot_does_not_hide_damaged_acknowledged_records() {
        for damage in ["zeroed", "shortened"] {
            let directory = tempdir().unwrap();
            let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
                .await
                .unwrap();
            let first = prepare(1, 0);
            let second = prepare(2, first.header().checksum);
            journal.append(first.into_frozen()).await.unwrap();
            journal.append(second.into_frozen()).await.unwrap();
            let newest = usize::try_from(frontier_offset(journal.frontier_sequence)).unwrap();
            let position = usize::try_from(journal.entries[&2].position).unwrap();
            let data = data_path(directory.path(), journal.state.generation);
            drop(journal);
            let frontier = directory.path().join(FRONTIER_FILE_NAME);
            let mut slots = std::fs::read(&frontier).unwrap();
            slots[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
            std::fs::write(&frontier, &slots).unwrap();
            let mut records = std::fs::read(&data).unwrap();
            match damage {
                "zeroed" => records[position..].fill(0),
                "shortened" => records.truncate(position + PARTITION_WAL_BLOCK_SIZE / 2),
                _ => unreachable!(),
            }
            std::fs::write(&data, &records).unwrap();
            assert!(
                PartitionPrepareJournal::open(directory.path(), 42, 7)
                    .await
                    .is_err(),
                "{damage}: recovery must refuse uncertain acknowledged history"
            );
            assert_eq!(std::fs::read(&data).unwrap(), records);
            assert_eq!(std::fs::read(&frontier).unwrap(), slots);
        }
    }

    #[compio::test]
    async fn durable_append_covers_buffered_predecessors() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal
            .append_buffered(first.clone().into_frozen())
            .await
            .unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        assert!(journal.contains(first.header()));
        drop(journal);
        let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let entries = journal.prepares().await.unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[1].as_slice(), second.as_slice());
    }

    #[compio::test]
    async fn zeroed_interior_record_is_not_an_unwritten_tail() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        let length = journal.size_bytes();
        let (result, _) = journal
            .file
            .write_all_at(vec![0; PARTITION_WAL_BLOCK_SIZE], 0)
            .await
            .into();
        result.unwrap();
        journal.file.sync_data().await.unwrap();
        drop(journal);
        assert!(
            PartitionPrepareJournal::open(directory.path(), 42, 7)
                .await
                .is_err()
        );
        assert_eq!(
            File::open(data_path(directory.path(), 0))
                .await
                .unwrap()
                .metadata()
                .await
                .unwrap()
                .len(),
            length
        );
    }

    #[compio::test]
    async fn truncate_and_checkpoint_preserve_the_recoverable_history() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        let third = prepare(3, second.header().checksum);
        for entry in [&first, &second, &third] {
            journal.append(entry.clone().into_frozen()).await.unwrap();
        }
        journal.truncate_from(3).await.unwrap();
        journal.checkpoint(1).await.unwrap();
        drop(journal);
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.checkpoint_op(), 1);
        assert_eq!(journal.head(), 2);
        assert_eq!(journal.prepares().await.unwrap().len(), 2);
        journal.append(third.into_frozen()).await.unwrap();
        assert_eq!(journal.head(), 3);
        assert!(journal.truncate_from(1).await.is_err());
    }

    #[compio::test]
    async fn missing_durable_tail_and_wrong_incarnation_are_rejected() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        journal.append(prepare(1, 0).into_frozen()).await.unwrap();
        assert!(
            PartitionPrepareJournal::open(directory.path(), 42, 8)
                .await
                .is_err()
        );
        journal.file.set_len(0).await.unwrap();
        journal.file.sync_data().await.unwrap();
        drop(journal);
        assert!(
            PartitionPrepareJournal::open(directory.path(), 42, 7)
                .await
                .is_err()
        );
    }

    #[compio::test]
    async fn view_certificate_requires_complete_matching_history() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let checksum = first.header().checksum;
        assert!(journal.certify_log_view(2, 1, checksum).await.is_err());
        journal.append(first.into_frozen()).await.unwrap();
        journal.certify_log_view(2, 1, checksum).await.unwrap();
        drop(journal);
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.certified_log_view(), Some(2));
        journal.truncate_from(1).await.unwrap();
        drop(journal);
        let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.certified_log_view(), None);
    }

    #[compio::test]
    async fn transferred_checkpoint_retains_its_prepare_after_restart() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let checkpoint = prepare(7, 1234);
        let checksum = checkpoint.header().checksum;
        let expected = checkpoint.as_slice().to_vec();
        journal
            .reset_with_prepare(checkpoint.into_frozen())
            .await
            .unwrap();
        journal.certify_log_view(2, 7, checksum).await.unwrap();
        drop(journal);
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.checkpoint_op(), 7);
        assert_eq!(journal.certified_log_view(), Some(2));
        let prepares = journal.take_recovered_prepares();
        assert_eq!(prepares.len(), 1);
        assert_eq!(prepares[0].as_slice(), expected);
        journal
            .append(prepare(8, checksum).into_frozen())
            .await
            .unwrap();
    }

    #[compio::test]
    async fn transferred_checkpoint_binds_the_next_accepted_parent() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        journal.reset(7, None).await.unwrap();
        let next = prepare(8, 1234);
        journal.append(next.clone().into_frozen()).await.unwrap();
        drop(journal);
        let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.checkpoint_op(), 7);
        assert_eq!(journal.head(), 8);
        assert!(journal.contains(next.header()));
    }

    #[compio::test]
    async fn given_a_sparse_wal_when_its_ops_skip_the_other_log_should_recover_and_checkpoint_between_them()
     {
        const OTHER_LOG_CHECKSUM: u128 = 0xdead;
        let directory = tempdir().unwrap();
        let open = || {
            PartitionPrepareJournal::open_with_options(
                directory.path(),
                42,
                7,
                DiskStorage,
                WalOpenOptions {
                    sparse: true,
                    ..WalOpenOptions::default()
                },
            )
        };
        let first = prepare(1, 0);
        // Ops 2 and 3 sit in the partition's other log.
        let fourth = prepare(4, OTHER_LOG_CHECKSUM);
        let mut journal = open().await.unwrap();
        journal.append(first.clone().into_frozen()).await.unwrap();
        journal.append(fourth.clone().into_frozen()).await.unwrap();
        assert_eq!(journal.first_op_above(1), Some(4));
        journal
            .certify_log_view(1, 3, OTHER_LOG_CHECKSUM)
            .await
            .unwrap();
        drop(journal);

        let mut journal = open().await.unwrap();
        let recovered: Vec<u64> = journal
            .take_recovered_prepares()
            .iter()
            .map(|prepare| prepare.header().op)
            .collect();
        assert_eq!(recovered, vec![1, 4]);
        assert_eq!(journal.certified_log_view(), Some(1));
        journal.checkpoint_at(3, OTHER_LOG_CHECKSUM).await.unwrap();
        assert_eq!(journal.checkpoint_op(), 3);
        assert_eq!(journal.head(), 4);
        assert!(journal.checkpoint_at(4, OTHER_LOG_CHECKSUM).await.is_err());
        drop(journal);

        let mut journal = open().await.unwrap();
        assert_eq!(journal.checkpoint_op(), 3);
        assert_eq!(journal.checkpoint_checksum(), Some(OTHER_LOG_CHECKSUM));
        let recovered: Vec<u64> = journal
            .take_recovered_prepares()
            .iter()
            .map(|prepare| prepare.header().op)
            .collect();
        assert_eq!(recovered, vec![4]);
    }

    /// A checkpoint takes its ops out of the reload, and the record that the
    /// rewrite keeps at the checkpoint op does not count. A sparse log whose
    /// checkpoint op sits in the other log keeps nothing at it.
    #[compio::test]
    async fn given_checkpoints_when_measuring_the_reload_should_count_only_the_ops_above_them() {
        const OTHER_LOG_CHECKSUM: u128 = 0xdead;
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        let third = prepare(3, second.header().checksum);
        let record = |message: &Message<PrepareHeader>| {
            record_length(message.header().size as usize).unwrap() as u64
        };
        for message in [&first, &second, &third] {
            journal.append(message.clone().into_frozen()).await.unwrap();
        }
        assert_eq!(journal.reload_bytes(), journal.retained_bytes());

        journal.checkpoint(2).await.unwrap();
        assert_eq!(
            (journal.retained_bytes(), journal.reload_bytes()),
            (record(&second) + record(&third), record(&third))
        );
        journal.checkpoint(3).await.unwrap();
        assert_eq!(
            (journal.retained_bytes(), journal.reload_bytes()),
            (record(&third), 0)
        );

        let sparse_directory = tempdir().unwrap();
        let mut sparse = PartitionPrepareJournal::open_with_options(
            sparse_directory.path(),
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                sparse: true,
                ..WalOpenOptions::default()
            },
        )
        .await
        .unwrap();
        let fourth = prepare(4, OTHER_LOG_CHECKSUM);
        sparse.append(first.clone().into_frozen()).await.unwrap();
        sparse.append(fourth.clone().into_frozen()).await.unwrap();
        sparse
            .certify_log_view(1, 3, OTHER_LOG_CHECKSUM)
            .await
            .unwrap();
        sparse.checkpoint_at(3, OTHER_LOG_CHECKSUM).await.unwrap();
        assert_eq!(
            (sparse.retained_bytes(), sparse.reload_bytes()),
            (record(&fourth), record(&fourth))
        );
    }

    #[compio::test]
    async fn given_a_certified_wal_when_discarding_an_unacknowledged_tail_should_keep_the_certificate()
     {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = prepare(2, first.header().checksum);
        journal.append(first.clone().into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        journal
            .certify_log_view(3, 2, journal.entries[&2].checksum)
            .await
            .unwrap();

        journal.discard_unacknowledged_tail(2).await.unwrap();
        assert_eq!(journal.head(), 1);
        assert_eq!(journal.certified_log_view(), Some(3));
        drop(journal);

        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 1);
        assert_eq!(journal.certified_log_view(), Some(3));
        journal.truncate_from(1).await.unwrap();
        assert_eq!(journal.certified_log_view(), None);
    }

    /// A WAL created mid-view publishes its first frontier at that view, so a
    /// crash right after it is created leaves no lower certificate behind.
    #[compio::test]
    async fn given_a_new_log_view_when_creating_a_wal_should_publish_it_and_keep_an_existing_one() {
        let directory = tempdir().unwrap();
        let options = WalOpenOptions {
            sparse: true,
            new_log_view: 5,
            ..WalOpenOptions::default()
        };
        let journal = PartitionPrepareJournal::open_with_options(
            directory.path(),
            42,
            7,
            DiskStorage,
            options,
        )
        .await
        .unwrap();
        assert_eq!(journal.certified_log_view(), Some(5));
        drop(journal);
        let reopened = PartitionPrepareJournal::open_with_options(
            directory.path(),
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                new_log_view: 9,
                ..options
            },
        )
        .await
        .unwrap();
        assert_eq!(reopened.certified_log_view(), Some(5));
    }

    #[compio::test]
    async fn given_a_contiguous_wal_when_an_op_skips_ahead_should_refuse_it() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        journal.append(first.clone().into_frozen()).await.unwrap();
        assert!(
            journal
                .append(prepare(3, first.header().checksum).into_frozen())
                .await
                .is_err()
        );
        assert!(journal.checkpoint_at(2, 0).await.is_err());
        journal.allow_gaps();
        journal
            .append(prepare(3, 0xbeef).into_frozen())
            .await
            .unwrap();
        assert_eq!(journal.head(), 3);
    }

    #[compio::test]
    async fn reducing_capacity_recovers_existing_history_and_backpressures_new_appends() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let mut buffer = Owned::<4096>::zeroed(PREPARE_BYTES_MAX);
        let template = prepare(1, 0);
        buffer.as_mut_slice()[..size_of::<PrepareHeader>()]
            .copy_from_slice(&template.as_slice()[..size_of::<PrepareHeader>()]);
        let checksum_body = XxHash3_64::oneshot(&buffer.as_slice()[size_of::<PrepareHeader>()..]);
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut buffer.as_mut_slice()[..size_of::<PrepareHeader>()],
        );
        header.size = u32::try_from(PREPARE_BYTES_MAX).unwrap();
        header.checksum_body = u128::from(checksum_body);
        header.checksum = header.identity_checksum();
        let first = Message::<PrepareHeader>::try_from(buffer).unwrap();
        let second = sized_prepare(2, first.header().checksum, PREPARE_BYTES_MAX);
        let third = prepare(3, second.header().checksum);
        journal.append_buffered(first.into_frozen()).await.unwrap();
        let fourth = prepare(4, third.header().checksum);
        journal.append_buffered(second.into_frozen()).await.unwrap();
        journal.append(third.into_frozen()).await.unwrap();
        drop(journal);
        let mut journal = PartitionPrepareJournal::open_with_options(
            directory.path(),
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                capacity: PARTITION_WAL_CAPACITY_MIN,
                preallocate_segments: false,
                ..WalOpenOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(journal.head(), 3);
        assert!(journal.size_bytes() > PARTITION_WAL_CAPACITY_MIN);
        assert!(journal.append(fourth.clone().into_frozen()).await.is_err());
        journal.checkpoint(3).await.unwrap();
        journal.append(fourth.into_frozen()).await.unwrap();
        assert_eq!(journal.head(), 4);
    }

    #[test]
    fn record_padding_and_state_checksums_cover_the_format() {
        assert_eq!(record_length(256).unwrap(), 4096);
        assert_eq!(record_length(4096).unwrap(), 8192);
        assert!(record_length(PREPARE_BYTES_MAX + 1).is_err());
        let state = JournalState {
            group: 42,
            incarnation: 7,
            ..JournalState::default()
        };
        let mut bytes = state.encode(1);
        assert_eq!(JournalState::decode(bytes.as_slice()).unwrap().0, state);
        bytes.as_mut_slice()[24] ^= 1;
        assert!(JournalState::decode(bytes.as_slice()).is_err());
    }

    #[compio::test]
    async fn invalid_installed_empty_boundary_preserves_public_bytes_and_can_be_retried() {
        const BODY_BYTES: usize = 4096;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let prepare = segment_prepare(1, 0, 0, BODY_BYTES);
        write_segment(partition.path(), 0, 0, &prepare).await;
        let public = partition.path().join("00000000000000000000.log");
        let body = std::fs::read(&public).unwrap();
        let frontier = std::fs::read(directory.join("frontier")).unwrap();
        assert!(
            journal
                .reset_with_segment_checkpoint(
                    1,
                    Some(prepare.header().checksum),
                    Some(prepare.clone().into_frozen()),
                    SegmentPosition::default(),
                    BODY_BYTES as u64,
                    None,
                )
                .await
                .is_err()
        );
        assert!(!journal.poisoned);
        assert_eq!(journal.head(), 0);
        assert_eq!(std::fs::read(&public).unwrap(), body);
        assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
        let initial = SegmentPosition {
            start_offset: 0,
            length: BODY_BYTES as u64,
            next_offset: 1,
            first_timestamp: 0,
        };
        journal
            .reset_with_segment_checkpoint(
                1,
                Some(prepare.header().checksum),
                Some(prepare.into_frozen()),
                initial,
                BODY_BYTES as u64,
                None,
            )
            .await
            .unwrap();
        assert_eq!(journal.segment_checkpoint(), Some(initial));
        assert_eq!(std::fs::read(public).unwrap(), body);
    }

    #[compio::test]
    async fn inline_migration_refuses_offset_gaps_before_modifying_history() {
        const BODY_BYTES: usize = 4096;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 2, BODY_BYTES);
        journal
            .append_batch_buffered(&[first.into_frozen(), second.into_frozen()])
            .await
            .unwrap();
        journal.sync().await.unwrap();
        let frontier = std::fs::read(directory.join("frontier")).unwrap();
        let wal = std::fs::read(data_path(&directory, journal.state.generation)).unwrap();
        assert!(
            journal
                .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
                .await
                .is_err()
        );
        assert!(!journal.poisoned);
        assert!(journal.segment_checkpoint().is_none());
        assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
        assert_eq!(
            std::fs::read(data_path(&directory, journal.state.generation)).unwrap(),
            wal
        );
        assert!(!partition.path().join("00000000000000000000.log").exists());
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.prepares().await.unwrap().len(), 2);
    }

    #[compio::test]
    async fn non_message_prepares_do_not_rewrite_the_owned_wal_on_reopen() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(
                SegmentPosition::default(),
                PARTITION_WAL_BLOCK_SIZE as u64,
                None,
            )
            .await
            .unwrap();
        let offset = prepare(1, 0).transmute_header(|original, header: &mut PrepareHeader| {
            *header = original;
            header.operation = Operation::StoreConsumerOffset;
            header.checksum = header.identity_checksum();
        });
        journal.append(offset.clone().into_frozen()).await.unwrap();
        let generation = journal.state.generation;
        let frontier = std::fs::read(directory.join("frontier")).unwrap();
        for _ in 0..2 {
            drop(journal);
            journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap();
            assert_eq!(journal.state.generation, generation);
            assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
            assert_eq!(
                journal.prepares().await.unwrap()[0].as_slice(),
                offset.as_slice()
            );
        }
    }

    #[compio::test]
    async fn owned_segments_refuse_invalid_boundaries_and_preserve_recoverable_history() {
        const BODY_BYTES: usize = 4096;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        journal
            .append_batch_buffered(&[first.into_frozen(), second.into_frozen()])
            .await
            .unwrap();
        journal.sync().await.unwrap();
        let frontier = std::fs::read(directory.join("frontier")).unwrap();
        let mut invalid_state = journal.state;
        invalid_state
            .segment_storage
            .as_mut()
            .unwrap()
            .checkpoint
            .position
            .next_offset = 3;
        assert!(journal.publish(invalid_state).await.is_err());
        assert_eq!(std::fs::read(directory.join("frontier")).unwrap(), frontier);
        journal.checkpoint(2).await.unwrap();
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            journal.segment_checkpoint(),
            Some(SegmentPosition {
                start_offset: 1,
                length: BODY_BYTES as u64,
                next_offset: 2,
                first_timestamp: 0,
            })
        );
        assert_eq!(journal.prepares().await.unwrap().len(), 1);
    }

    #[compio::test]
    async fn malformed_durable_segment_boundaries_are_refused_on_reopen() {
        for invalid in [
            "zero size",
            "tail generation",
            "checkpoint generation",
            "tail ordering",
            "empty tail bytes",
            "empty tail offsets",
            "checkpoint ordering",
            "empty checkpoint bytes",
            "empty checkpoint offsets",
            "rewound tail",
        ] {
            let partition = tempdir().unwrap();
            let directory = partition.path().join("prepares-7");
            let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap();
            journal
                .enable_segment_storage(
                    SegmentPosition::default(),
                    PARTITION_WAL_BLOCK_SIZE as u64,
                    None,
                )
                .await
                .unwrap();
            let mut state = journal.state;
            let segments = state.segment_storage.as_mut().unwrap();
            match invalid {
                "zero size" => segments.max_size = 0,
                "tail generation" => segments.tail.generation = segments.next_generation,
                "checkpoint generation" => {
                    segments.checkpoint.generation = segments.next_generation;
                }
                "tail ordering" => segments.tail.position.start_offset = 1,
                "empty tail bytes" => segments.tail.position.next_offset = 1,
                "empty tail offsets" => segments.tail.position.length = 1,
                "checkpoint ordering" => segments.checkpoint.position.start_offset = 1,
                "empty checkpoint bytes" => segments.checkpoint.position.next_offset = 1,
                "empty checkpoint offsets" => segments.checkpoint.position.length = 1,
                "rewound tail" => {
                    segments.checkpoint.position = SegmentPosition {
                        length: 1,
                        next_offset: 1,
                        ..Default::default()
                    }
                }
                _ => unreachable!(),
            }
            let encoded = state.encode(1);
            assert!(
                JournalState::decode(encoded.as_slice()).is_err(),
                "{invalid}"
            );
            std::fs::write(directory.join("frontier"), encoded.as_slice()).unwrap();
            drop(journal);
            let error = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .err()
                .expect(invalid);
            assert_eq!(
                error.kind(),
                io::ErrorKind::InvalidData,
                "{invalid}: {error}"
            );
        }
    }

    #[compio::test]
    async fn a_segment_candidate_below_the_checkpoint_cannot_rewind_its_boundary() {
        const BODY_BYTES: usize = 4096;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();
        journal.checkpoint(1).await.unwrap();
        let checkpoint = journal.state.segment_storage.unwrap().checkpoint;
        assert_eq!(journal.segment_boundary(2).unwrap().position.next_offset, 2);
        journal.entries.get_mut(&2).unwrap().next_offset = Some(0);
        assert_eq!(journal.segment_boundary(2), Some(checkpoint));
    }

    #[compio::test]
    async fn oversized_durable_segment_layout_is_refused_before_recovery_allocation() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(
                SegmentPosition::default(),
                PARTITION_WAL_BLOCK_SIZE as u64,
                None,
            )
            .await
            .unwrap();
        let mut state = journal.state;
        state.segment_storage.as_mut().unwrap().max_size = iggy_common::MAX_TOPIC_SEGMENT_SIZE + 1;
        let encoded = state.encode(1);
        assert!(JournalState::decode(encoded.as_slice()).is_err());
        std::fs::write(directory.join("frontier"), encoded.as_slice()).unwrap();
        drop(journal);
        assert!(
            PartitionPrepareJournal::open_with_options(
                &directory,
                42,
                7,
                DiskStorage,
                WalOpenOptions {
                    capacity: PARTITION_WAL_BYTES_MAX,
                    preallocate_segments: true,
                    ..WalOpenOptions::default()
                },
            )
            .await
            .is_err()
        );
        assert!(!partition.path().join("00000000000000000000.log").exists());
    }

    #[test]
    fn frontier_magic_is_protected_with_legacy_reader_and_writer_compatibility() {
        for segment_references in [false, true] {
            let state = JournalState {
                group: 42,
                incarnation: 7,
                segment_references,
                ..JournalState::default()
            };
            let encoded = state.encode(1);
            assert_eq!(JournalState::decode(encoded.as_slice()).unwrap().0, state);
            // The old reader hashes the same payload and ignores reserved bytes.
            assert_eq!(
                u64::from_le_bytes(encoded.as_slice()[8..16].try_into().unwrap()),
                XxHash3_64::oneshot(&encoded.as_slice()[16..])
            );
            assert_eq!(
                encoded.as_slice()[SEGMENT_REFERENCES_FLAG],
                u8::from(segment_references)
            );
            // Both single-block magics are refused, which is what keeps a build
            // that predates the slots from reading block 0 as the whole record.
            // `IGGYWAL3` gave the reserved bytes a meaning this build ignores.
            for magic in [b"IGGYWAL1", b"IGGYWAL2", b"IGGYWAL3"] {
                let mut legacy = state.encode(1);
                legacy.as_mut_slice()[..8].copy_from_slice(magic);
                assert!(JournalState::decode(legacy.as_slice()).is_err());
            }
            // The magic is outside the checksummed range, so damaging it is
            // caught only by the copy inside that range.
            let mut damaged = state.encode(1);
            damaged.as_mut_slice()[SEALED_STATE_MAGIC_OFFSET..SEALED_STATE_MAGIC_OFFSET + 8]
                .fill(0);
            let checksum = XxHash3_64::oneshot(&damaged.as_slice()[16..]);
            damaged.as_mut_slice()[8..16].copy_from_slice(&checksum.to_le_bytes());
            assert!(JournalState::decode(damaged.as_slice()).is_err());
        }
    }

    #[compio::test]
    async fn given_checkpointed_history_when_reanchoring_a_reserved_gap_should_preserve_repair_bodies()
     {
        const BODY_BYTES: usize = 4096;
        const RESERVED_OFFSET: u64 = 8;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        journal.append(first.clone().into_frozen()).await.unwrap();
        let frontier = std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap();
        assert!(
            journal
                .reanchor_segment_storage(RESERVED_OFFSET)
                .await
                .is_err()
        );
        assert_eq!(
            std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap(),
            frontier,
            "uncheckpointed history must not be replaced by an empty append point"
        );
        journal.checkpoint(1).await.unwrap();
        assert!(journal.reanchor_segment_storage(0).await.is_err());
        journal
            .reanchor_segment_storage(RESERVED_OFFSET)
            .await
            .unwrap();
        drop(journal);

        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 1);
        assert_eq!(journal.checkpoint_op(), 1);
        assert_eq!(
            journal.segment_checkpoint(),
            Some(SegmentPosition {
                start_offset: RESERVED_OFFSET,
                length: 0,
                next_offset: RESERVED_OFFSET,
                first_timestamp: 0,
            })
        );
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            first.as_slice()
        );
        let second = segment_prepare(2, first.header().checksum, RESERVED_OFFSET, BODY_BYTES);
        journal.append(second.clone().into_frozen()).await.unwrap();
        drop(journal);

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), second.as_slice());
        assert_eq!(
            std::fs::read(partition.path().join(format!("{RESERVED_OFFSET:020}.log"))).unwrap(),
            second.as_slice()[size_of::<PrepareHeader>()..]
        );
    }

    #[compio::test]
    async fn owned_segments_rollback_physical_tails_without_advancing_the_checkpoint() {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        let third = segment_prepare(3, second.header().checksum, 2, BODY_BYTES);
        journal
            .append_batch_buffered(&[
                first.clone().into_frozen(),
                second.clone().into_frozen(),
                third.clone().into_frozen(),
            ])
            .await
            .unwrap();
        journal.sync().await.unwrap();
        assert_eq!(journal.size_bytes(), (3 * PARTITION_WAL_BLOCK_SIZE) as u64);
        assert_eq!(
            journal.segment_checkpoint(),
            Some(SegmentPosition::default())
        );
        journal.checkpoint(1).await.unwrap();
        let checkpoint = SegmentPosition {
            start_offset: 0,
            length: BODY_BYTES as u64,
            next_offset: 1,
            first_timestamp: 0,
        };
        assert_eq!(journal.segment_checkpoint(), Some(checkpoint));
        journal.truncate_from(2).await.unwrap();
        assert_eq!(
            std::fs::metadata(partition.path().join("00000000000000000000.log"))
                .unwrap()
                .len(),
            BODY_BYTES as u64
        );
        assert!(!partition.path().join("00000000000000000002.log").exists());
        let replacement = segment_prepare(2, first.header().checksum, 1, BODY_BYTES / 2);
        journal
            .append(replacement.clone().into_frozen())
            .await
            .unwrap();
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.segment_checkpoint(), Some(checkpoint));
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), replacement.as_slice());
        assert!(!partition.path().join("00000000000000000002.log").exists());
    }

    #[compio::test]
    async fn given_a_truncated_roll_when_the_replacement_rolls_at_the_same_offset_should_replace_the_public_file()
     {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), BODY_BYTES as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let dropped = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        journal.append(first.clone().into_frozen()).await.unwrap();
        journal.append(dropped.into_frozen()).await.unwrap();
        journal.truncate_from(2).await.unwrap();
        let rolled = partition.path().join("00000000000000000001.log");
        assert_eq!(std::fs::metadata(&rolled).unwrap().len(), BODY_BYTES as u64);

        let replacement = segment_prepare(2, first.header().checksum, 1, BODY_BYTES / 2);
        journal
            .append(replacement.clone().into_frozen())
            .await
            .unwrap();
        assert_eq!(
            std::fs::read(&rolled).unwrap(),
            replacement.as_slice()[size_of::<PrepareHeader>()..],
            "the replacement segment must not keep the truncated suffix's bytes"
        );
        drop(journal);

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), replacement.as_slice());
    }

    #[compio::test]
    async fn given_a_rewind_across_two_rolls_when_the_replacement_rolls_elsewhere_should_leave_no_orphan_segment()
     {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        journal.append(first.clone().into_frozen()).await.unwrap();
        let mut parent = first.header().checksum;
        for (op, offset) in (2..=5).zip(1..) {
            let dropped = segment_prepare(op, parent, offset, BODY_BYTES);
            parent = dropped.header().checksum;
            journal.append(dropped.into_frozen()).await.unwrap();
        }
        assert_eq!(
            segment_names(partition.path()),
            [
                "00000000000000000000.log",
                "00000000000000000002.log",
                "00000000000000000004.log"
            ]
        );

        journal.truncate_from(2).await.unwrap();
        // Shorter bodies fill segment 0 through offset 2, so the replacement
        // rolls at 3 and the dropped segment at 2 would sit inside segment 0.
        let mut replacements = Vec::new();
        let mut parent = first.header().checksum;
        for (op, offset, body) in [
            (2, 1, BODY_BYTES / 2),
            (3, 2, BODY_BYTES / 2),
            (4, 3, BODY_BYTES),
        ] {
            let replacement = segment_prepare(op, parent, offset, body);
            parent = replacement.header().checksum;
            journal
                .append(replacement.clone().into_frozen())
                .await
                .unwrap();
            replacements.push(replacement);
        }
        let expected = ["00000000000000000000.log", "00000000000000000003.log"];
        assert_eq!(segment_names(partition.path()), expected);
        drop(journal);

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(segment_names(partition.path()), expected);
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 4);
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        for (recovered, replacement) in recovered[1..].iter().zip(&replacements) {
            assert_eq!(recovered.as_slice(), replacement.as_slice());
        }
    }

    const AGE_BODY_BYTES: usize = 4096;
    const AGE_SEGMENT_BYTES: u64 = 1024 * 1024;
    const MAX_AGE: u64 = 100;

    /// A WAL rolling by age, with segments too large for any test to fill.
    async fn aged_journal(partition: &Path) -> PartitionPrepareJournal {
        let mut journal = PartitionPrepareJournal::open(&partition.join("prepares-7"), 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(MAX_AGE))
            .await
            .unwrap();
        journal
    }

    /// Append one batch per stamp, continuing the op chain and offsets from
    /// `parent` (op `first_op - 1`) and returning the last prepare's checksum.
    async fn append_stamped(
        journal: &mut PartitionPrepareJournal,
        first_op: u64,
        mut parent: u128,
        stamps: &[u64],
    ) -> u128 {
        for (op, stamp) in (first_op..).zip(stamps) {
            let prepare = timed_segment_prepare(op, parent, op - 1, AGE_BODY_BYTES, *stamp);
            parent = prepare.header().checksum;
            journal.append(prepare.into_frozen()).await.unwrap();
        }
        parent
    }

    fn segment_starts(journal: &PartitionPrepareJournal) -> Vec<u64> {
        let mut starts: Vec<_> = journal
            .written_segment_references(0)
            .map(|(_, reference)| reference.start_offset)
            .collect();
        starts.dedup();
        starts
    }

    fn published_frontier(directory: &Path) -> Vec<u8> {
        let bytes = std::fs::read(directory.join(FRONTIER_FILE_NAME)).unwrap();
        bytes
            .chunks(PARTITION_WAL_BLOCK_SIZE)
            .filter_map(|slot| {
                JournalState::decode(slot)
                    .ok()
                    .map(|(_, sequence)| (sequence, slot))
            })
            .max_by_key(|(sequence, _)| *sequence)
            .map(|(_, slot)| slot.to_vec())
            .unwrap()
    }

    #[compio::test]
    async fn given_an_age_bound_when_a_batch_is_stamped_past_it_should_start_a_segment_at_that_batch()
     {
        let partition = tempdir().unwrap();
        let mut journal = aged_journal(partition.path()).await;

        append_stamped(
            &mut journal,
            1,
            0,
            &[1_000, 1_050, 1_099, 1_100, 1_150, 1_199],
        )
        .await;

        assert_eq!(segment_starts(&journal), [0, 3]);
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log", "00000000000000000003.log"]
        );
    }

    #[compio::test]
    async fn given_a_first_stamp_from_a_clock_that_ran_ahead_when_later_stamps_are_behind_it_should_not_roll()
     {
        let partition = tempdir().unwrap();
        let mut journal = aged_journal(partition.path()).await;

        append_stamped(
            &mut journal,
            1,
            0,
            &[1_000_000, 500, 900_000, 1_000_099, 1_000_100],
        )
        .await;

        assert_eq!(segment_starts(&journal), [0, 4]);
    }

    #[compio::test]
    async fn given_an_aged_layout_when_reopened_should_roll_from_the_durable_first_stamp() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = aged_journal(partition.path()).await;
        let parent = append_stamped(&mut journal, 1, 0, &[1_000, 1_050]).await;
        journal.checkpoint(1).await.unwrap();
        drop(journal);

        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        append_stamped(&mut journal, 3, parent, &[1_099, 1_100]).await;

        assert_eq!(segment_starts(&journal), [0, 3]);
    }

    #[compio::test]
    async fn given_a_rewind_into_an_aged_segment_when_appending_again_should_roll_from_its_first_stamp()
     {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = aged_journal(partition.path()).await;
        // Segment 0 opens at 1_000, segment 2 at 1_100.
        let first = append_stamped(&mut journal, 1, 0, &[1_000]).await;
        let second = append_stamped(&mut journal, 2, first, &[1_050]).await;
        let third = append_stamped(&mut journal, 3, second, &[1_100]).await;
        append_stamped(&mut journal, 4, third, &[1_150]).await;
        journal.checkpoint(2).await.unwrap();
        drop(journal);
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();

        // Back into segment 2: its first stamp comes from the retained op 3.
        journal.truncate_from(4).await.unwrap();
        append_stamped(&mut journal, 4, third, &[1_199, 1_200]).await;
        assert_eq!(segment_starts(&journal), [0, 2, 4]);

        // Back into segment 0, which opened before the oldest retained record.
        journal.truncate_from(3).await.unwrap();
        append_stamped(&mut journal, 3, second, &[1_099, 1_100]).await;
        assert_eq!(segment_starts(&journal), [0, 3]);
    }

    #[compio::test]
    async fn given_layouts_with_and_without_an_age_bound_when_published_should_flag_only_the_aged_one()
     {
        let sized = tempdir().unwrap();
        let sized_directory = sized.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&sized_directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, None)
            .await
            .unwrap();
        append_stamped(&mut journal, 1, 0, &[1_000]).await;
        let frontier = published_frontier(&sized_directory);
        assert_eq!(
            frontier[segments::SEGMENT_STATE_FLAG],
            segments::SEGMENTS_BY_SIZE
        );
        assert!(frontier[SEGMENT_AGE_OFFSET..].iter().all(|byte| *byte == 0));

        let aged = tempdir().unwrap();
        let mut journal = aged_journal(aged.path()).await;
        append_stamped(&mut journal, 1, 0, &[1_000]).await;
        let frontier = published_frontier(&aged.path().join("prepares-7"));
        assert_eq!(
            frontier[segments::SEGMENT_STATE_FLAG],
            segments::SEGMENTS_BY_SIZE_AND_AGE
        );
        let age = &frontier[SEGMENT_AGE_OFFSET..SEGMENT_AGE_OFFSET + segments::SEGMENT_AGE_BYTES];
        assert_eq!(&age[..8], &MAX_AGE.to_le_bytes());
        assert_eq!(&age[8..16], &1_000_u64.to_le_bytes());
    }

    #[compio::test]
    async fn given_an_age_bound_that_differs_or_rolls_every_batch_when_enabling_should_refuse_it() {
        let partition = tempdir().unwrap();
        let mut journal = aged_journal(partition.path()).await;
        for max_age in [None, Some(MAX_AGE + 1)] {
            assert!(
                journal
                    .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, max_age)
                    .await
                    .is_err()
            );
        }

        let fresh = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(&fresh.path().join("prepares-7"), 42, 7)
            .await
            .unwrap();
        assert!(
            journal
                .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(0))
                .await
                .is_err()
        );
    }

    #[compio::test]
    async fn given_an_installed_aged_segment_when_appending_should_roll_from_its_installed_first_stamp()
     {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let installed = timed_segment_prepare(5, 0, 0, AGE_BODY_BYTES, 1_000);
        std::fs::write(
            partition.path().join("00000000000000000000.log"),
            &installed.as_slice()[size_of::<PrepareHeader>()..],
        )
        .unwrap();
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .reset_with_segment_checkpoint(
                5,
                Some(installed.header().checksum),
                Some(installed.clone().into_frozen()),
                SegmentPosition {
                    start_offset: 0,
                    length: AGE_BODY_BYTES as u64,
                    next_offset: 1,
                    first_timestamp: 1_000,
                },
                AGE_SEGMENT_BYTES,
                Some(MAX_AGE),
            )
            .await
            .unwrap();

        let mut parent = installed.header().checksum;
        for (op, stamp) in [(6, 1_099), (7, 1_100)] {
            let prepare = timed_segment_prepare(op, parent, op - 5, AGE_BODY_BYTES, stamp);
            parent = prepare.header().checksum;
            journal.append(prepare.into_frozen()).await.unwrap();
        }

        assert_eq!(segment_starts(&journal), [0, 2]);
    }

    #[compio::test]
    async fn given_an_aged_checkpoint_inside_a_segment_when_reanchored_should_reopen_and_append() {
        const RESERVED_OFFSET: u64 = 8;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = aged_journal(partition.path()).await;
        let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
        let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        journal.checkpoint(2).await.unwrap();
        // The checkpoint prepare stays in segment 0, past its first batch,
        // while both cursors move to the empty segment at the reserved offset.
        journal
            .reanchor_segment_storage(RESERVED_OFFSET)
            .await
            .unwrap();
        drop(journal);

        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            second.as_slice()
        );
        let mut parent = second.header().checksum;
        for (op, stamp) in [(3, 5_000), (4, 5_099), (5, 5_100)] {
            let prepare =
                timed_segment_prepare(op, parent, RESERVED_OFFSET + op - 3, AGE_BODY_BYTES, stamp);
            parent = prepare.header().checksum;
            journal.append(prepare.into_frozen()).await.unwrap();
        }
        assert_eq!(
            segment_starts(&journal),
            [0, RESERVED_OFFSET, RESERVED_OFFSET + 2]
        );
        drop(journal);

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 5);
    }

    #[compio::test]
    async fn given_an_aged_checkpoint_inside_a_segment_when_an_empty_transfer_installs_should_reopen()
     {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = aged_journal(partition.path()).await;
        let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
        let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        // No transferred body: the checkpoint prepare keeps its reference into
        // segment 0, and both cursors start an empty segment after it.
        journal
            .reset_with_segment_checkpoint(
                2,
                Some(second.header().checksum),
                Some(second.clone().into_frozen()),
                SegmentPosition {
                    start_offset: 2,
                    length: 0,
                    next_offset: 2,
                    first_timestamp: 0,
                },
                AGE_SEGMENT_BYTES,
                Some(MAX_AGE),
            )
            .await
            .unwrap();
        assert_eq!(
            journal.segment_reference(second.header()).unwrap().position,
            AGE_BODY_BYTES as u64
        );
        drop(journal);

        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            second.as_slice()
        );
        let mut parent = second.header().checksum;
        for (op, stamp) in [(3, 5_000), (4, 5_099), (5, 5_100)] {
            let prepare = timed_segment_prepare(op, parent, op - 1, AGE_BODY_BYTES, stamp);
            parent = prepare.header().checksum;
            journal.append(prepare.into_frozen()).await.unwrap();
        }
        assert_eq!(segment_starts(&journal), [0, 2, 4]);
    }

    #[compio::test]
    async fn given_a_rewind_across_a_roll_when_power_is_lost_after_the_replacement_should_not_restore_the_dropped_segment()
     {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let storage = UnlinkLosingStorage::default();
        let mut journal =
            PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                .await
                .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        journal.append(first.clone().into_frozen()).await.unwrap();
        let mut parent = first.header().checksum;
        for (op, offset) in (2..=3).zip(1..) {
            let dropped = segment_prepare(op, parent, offset, BODY_BYTES);
            parent = dropped.header().checksum;
            journal.append(dropped.into_frozen()).await.unwrap();
        }
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log", "00000000000000000002.log"]
        );

        journal.truncate_from(2).await.unwrap();
        // Shorter bodies keep the replacement inside segment 0 while its tail
        // moves past offset 2, so the pre-reopen check after `lose_power`
        // verifies the directory sync flushed the unlink before publication.
        let mut replacements = Vec::new();
        let mut parent = first.header().checksum;
        for (op, offset) in (2..=3).zip(1..) {
            let replacement = segment_prepare(op, parent, offset, BODY_BYTES / 2);
            parent = replacement.header().checksum;
            journal
                .append(replacement.clone().into_frozen())
                .await
                .unwrap();
            replacements.push(replacement);
        }
        drop(journal);
        storage.lose_power();
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log"]
        );

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log"]
        );
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 3);
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        for (recovered, replacement) in recovered[1..].iter().zip(&replacements) {
            assert_eq!(recovered.as_slice(), replacement.as_slice());
        }
    }

    #[compio::test]
    async fn given_an_age_roll_rewind_when_replacement_does_not_roll_should_remove_stale_segment_before_reopen()
     {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let storage = UnlinkLosingStorage::default();
        let mut journal =
            PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                .await
                .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(MAX_AGE))
            .await
            .unwrap();
        let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
        let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
        let rolled = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_100);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        journal.append(rolled.into_frozen()).await.unwrap();
        journal.checkpoint(2).await.unwrap();
        journal.truncate_from(3).await.unwrap();
        let stale = partition.path().join("00000000000000000002.log");
        assert!(stale.exists());

        let rep3 = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_099);
        let rep4 = timed_segment_prepare(4, rep3.header().checksum, 3, AGE_BODY_BYTES, 1_100);
        journal.append(rep3.clone().into_frozen()).await.unwrap();
        journal.append(rep4.clone().into_frozen()).await.unwrap();
        assert!(!stale.exists());

        drop(journal);
        storage.lose_power();
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log", "00000000000000000003.log"]
        );

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log", "00000000000000000003.log"]
        );
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 3);
        assert_eq!(recovered[0].as_slice(), second.as_slice());
        assert_eq!(recovered[1].as_slice(), rep3.as_slice());
        assert_eq!(recovered[2].as_slice(), rep4.as_slice());
    }

    #[compio::test]
    async fn given_nested_age_roll_rewinds_when_replacement_does_not_roll_should_remove_both_stale_segments()
     {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let storage = UnlinkLosingStorage::default();
        let mut journal =
            PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                .await
                .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(MAX_AGE))
            .await
            .unwrap();
        let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
        let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
        let third = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_100);
        let fourth = timed_segment_prepare(4, third.header().checksum, 3, AGE_BODY_BYTES, 1_200);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        journal.append(third.into_frozen()).await.unwrap();
        journal.append(fourth.into_frozen()).await.unwrap();
        journal.checkpoint(2).await.unwrap();

        journal.truncate_from(4).await.unwrap();
        journal.truncate_from(3).await.unwrap();
        assert!(!partition.path().join("00000000000000000003.log").exists());
        assert!(partition.path().join("00000000000000000002.log").exists());

        let rep3 = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_099);
        let rep4 = timed_segment_prepare(4, rep3.header().checksum, 3, AGE_BODY_BYTES, 1_099);
        journal.append(rep3.clone().into_frozen()).await.unwrap();
        journal.append(rep4.clone().into_frozen()).await.unwrap();

        drop(journal);
        storage.lose_power();
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log"]
        );

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log"]
        );
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 3);
        assert_eq!(recovered[0].as_slice(), second.as_slice());
        assert_eq!(recovered[1].as_slice(), rep3.as_slice());
        assert_eq!(recovered[2].as_slice(), rep4.as_slice());
    }

    #[compio::test]
    async fn given_a_stale_segment_at_tail_when_reanchored_should_remove_stale_segment_before_reopen()
     {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let storage = UnlinkLosingStorage::default();
        let mut journal =
            PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                .await
                .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), AGE_SEGMENT_BYTES, Some(MAX_AGE))
            .await
            .unwrap();
        let first = timed_segment_prepare(1, 0, 0, AGE_BODY_BYTES, 1_000);
        let second = timed_segment_prepare(2, first.header().checksum, 1, AGE_BODY_BYTES, 1_050);
        let rolled = timed_segment_prepare(3, second.header().checksum, 2, AGE_BODY_BYTES, 1_100);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        journal.append(rolled.into_frozen()).await.unwrap();
        journal.checkpoint(2).await.unwrap();
        journal.truncate_from(3).await.unwrap();
        let stale = partition.path().join("00000000000000000002.log");
        assert!(stale.exists());

        journal.reanchor_segment_storage(5).await.unwrap();
        assert!(!stale.exists());

        drop(journal);
        storage.lose_power();
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log", "00000000000000000005.log"]
        );

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(
            segment_names(partition.path()),
            ["00000000000000000000.log", "00000000000000000005.log"]
        );
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].as_slice(), second.as_slice());
    }

    /// Disk storage whose unlinks survive a power loss only once their
    /// directory has been synced.
    #[derive(Clone, Default)]
    struct UnlinkLosingStorage {
        volatile_unlinks: Rc<RefCell<BTreeMap<PathBuf, Vec<u8>>>>,
        fail_directory_sync: Rc<RefCell<Option<PathBuf>>>,
    }

    impl UnlinkLosingStorage {
        fn lose_power(&self) {
            for (path, bytes) in std::mem::take(&mut *self.volatile_unlinks.borrow_mut()) {
                std::fs::write(path, bytes).unwrap();
            }
        }

        fn fail_next_directory_sync(&self, path: &Path) {
            *self.fail_directory_sync.borrow_mut() = Some(path.to_path_buf());
        }
    }

    impl DurableStorage for UnlinkLosingStorage {
        type File = <DiskStorage as DurableStorage>::File;

        fn writer_identity(&self, path: &Path) -> io::Result<Option<PathBuf>> {
            DiskStorage.writer_identity(path)
        }

        async fn open(&self, path: &Path, mode: OpenMode) -> io::Result<Self::File> {
            DiskStorage.open(path, mode).await
        }

        async fn create_directories(&self, path: &Path) -> io::Result<()> {
            DiskStorage.create_directories(path).await
        }

        async fn sync_directory(&self, path: &Path) -> io::Result<()> {
            let fail = {
                let mut target = self.fail_directory_sync.borrow_mut();
                if target.as_deref() == Some(path) {
                    target.take();
                    true
                } else {
                    false
                }
            };
            if fail {
                return Err(io::Error::other("simulated crash before directory sync"));
            }
            DiskStorage.sync_directory(path).await?;
            self.volatile_unlinks
                .borrow_mut()
                .retain(|unlinked, _| unlinked.parent() != Some(path));
            Ok(())
        }

        async fn rename(&self, source: &Path, target: &Path) -> io::Result<()> {
            DiskStorage.rename(source, target).await
        }

        async fn remove_file(&self, path: &Path) -> io::Result<()> {
            let bytes = std::fs::read(path);
            DiskStorage.remove_file(path).await?;
            if let Ok(bytes) = bytes {
                self.volatile_unlinks
                    .borrow_mut()
                    .insert(path.to_path_buf(), bytes);
            }
            Ok(())
        }

        async fn hard_link(&self, source: &Path, target: &Path) -> io::Result<()> {
            DiskStorage.hard_link(source, target).await
        }

        async fn exists(&self, path: &Path) -> io::Result<bool> {
            DiskStorage.exists(path).await
        }

        async fn entries(&self, path: &Path) -> io::Result<Vec<StorageEntry>> {
            DiskStorage.entries(path).await
        }

        async fn remove_tree(&self, path: &Path) -> io::Result<()> {
            DiskStorage.remove_tree(path).await
        }
    }

    fn segment_names(partition: &Path) -> Vec<String> {
        let mut names: Vec<_> = std::fs::read_dir(partition)
            .unwrap()
            .map(|entry| entry.unwrap().path())
            .filter(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "log" || extension == "index")
            })
            .map(|path| path.file_name().unwrap().to_str().unwrap().to_owned())
            .collect();
        names.sort();
        names
    }

    #[compio::test]
    async fn given_buffered_segment_appends_across_a_roll_when_reopened_should_keep_their_bodies_and_names()
     {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let mut prepares = vec![segment_prepare(1, 0, 0, BODY_BYTES)];
        journal
            .append(prepares[0].clone().into_frozen())
            .await
            .unwrap();
        for (op, offset) in (2..=4).zip(1..) {
            let parent = prepares[prepares.len() - 1].header().checksum;
            let buffered = segment_prepare(op, parent, offset, BODY_BYTES);
            journal
                .append_buffered(buffered.clone().into_frozen())
                .await
                .unwrap();
            prepares.push(buffered);
        }
        drop(journal);

        for _ in 0..2 {
            let journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap();
            assert_eq!(journal.head(), 4);
            assert!(journal.contains(prepares[3].header()));
            let recovered = journal.prepares().await.unwrap();
            for (recovered, appended) in recovered.iter().zip(&prepares) {
                assert_eq!(recovered.as_slice(), appended.as_slice());
            }
            for (name, bodies) in [
                ("00000000000000000000.log", &prepares[..2]),
                ("00000000000000000002.log", &prepares[2..]),
            ] {
                assert_eq!(
                    std::fs::read(partition.path().join(name)).unwrap(),
                    bodies
                        .iter()
                        .flat_map(|prepare| &prepare.as_slice()[size_of::<PrepareHeader>()..])
                        .copied()
                        .collect::<Vec<u8>>(),
                    "{name}"
                );
            }
        }
    }

    #[compio::test]
    async fn given_the_first_segment_append_is_buffered_when_reopened_should_keep_it() {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        // Where a partition stands before its first message: the frontier
        // enabled segment storage and names no record.
        let (published, _) = JournalState::decode(&published_frontier(&directory)).unwrap();
        assert!(published.segment_storage.is_some());
        assert_eq!(published.head, 0);
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        journal
            .append_buffered(first.clone().into_frozen())
            .await
            .unwrap();
        drop(journal);
        let written = std::fs::read(data_path(&directory, 0)).unwrap();

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 1);
        assert!(journal.contains(first.header()));
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            first.as_slice()
        );
        assert_eq!(std::fs::read(data_path(&directory, 0)).unwrap(), written);
        assert_eq!(
            std::fs::read(partition.path().join("00000000000000000000.log")).unwrap(),
            first.as_slice()[size_of::<PrepareHeader>()..]
        );
    }

    #[compio::test]
    async fn given_a_tail_record_with_a_damaged_segment_body_when_reopened_should_cut_it_and_append_in_its_place()
     {
        const BODY_BYTES: usize = 8192;
        for damage in ["flipped", "shortened"] {
            let partition = tempdir().unwrap();
            let directory = partition.path().join("prepares-7");
            let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap();
            journal
                .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
                .await
                .unwrap();
            let first = segment_prepare(1, 0, 0, BODY_BYTES);
            let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
            let third = segment_prepare(3, second.header().checksum, 2, BODY_BYTES);
            journal.append(first.clone().into_frozen()).await.unwrap();
            for buffered in [&second, &third] {
                journal
                    .append_buffered(buffered.clone().into_frozen())
                    .await
                    .unwrap();
            }
            drop(journal);
            let log = partition.path().join("00000000000000000000.log");
            let mut bodies = std::fs::read(&log).unwrap();
            match damage {
                "flipped" => bodies[2 * BODY_BYTES + BODY_BYTES / 2] ^= 0xFF,
                "shortened" => bodies.truncate(2 * BODY_BYTES + BODY_BYTES / 2),
                _ => unreachable!(),
            }
            std::fs::write(&log, &bodies).unwrap();

            let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap_or_else(|error| panic!("{damage}: a cut tail must not refuse: {error}"));
            assert_eq!(journal.head(), 2, "{damage}");
            assert_eq!(
                std::fs::metadata(&log).unwrap().len(),
                (2 * BODY_BYTES) as u64,
                "{damage}"
            );
            let replacement = segment_prepare(3, second.header().checksum, 2, BODY_BYTES / 2);
            journal
                .append(replacement.clone().into_frozen())
                .await
                .unwrap();
            drop(journal);
            let journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap();
            let recovered = journal.prepares().await.unwrap();
            assert_eq!(recovered[2].as_slice(), replacement.as_slice(), "{damage}");
            assert_eq!(
                std::fs::read(&log).unwrap(),
                [&first, &second, &replacement]
                    .iter()
                    .flat_map(|prepare| &prepare.as_slice()[size_of::<PrepareHeader>()..])
                    .copied()
                    .collect::<Vec<u8>>(),
                "{damage}"
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[compio::test]
    async fn given_preallocated_segments_when_recovering_and_replacing_should_keep_reservations() {
        const SEGMENT_BYTES: u64 = 1024 * 1024;
        const BODY_BYTES: usize = 4096;

        for preallocate in [false, true] {
            let partition = tempdir().unwrap();
            let preallocation_supported =
                supports_preallocation(partition.path(), SEGMENT_BYTES).unwrap();
            let directory = partition.path().join("prepares-7");
            let mut journal = PartitionPrepareJournal::open_with_options(
                &directory,
                42,
                7,
                DiskStorage,
                WalOpenOptions {
                    capacity: PARTITION_WAL_BYTES_MAX,
                    preallocate_segments: preallocate,
                    ..WalOpenOptions::default()
                },
            )
            .await
            .unwrap();
            journal
                .enable_segment_storage(SegmentPosition::default(), SEGMENT_BYTES, None)
                .await
                .unwrap();
            let first = segment_prepare(1, 0, 0, usize::try_from(SEGMENT_BYTES).unwrap());
            let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
            journal.append(first.clone().into_frozen()).await.unwrap();
            journal.append(second.clone().into_frozen()).await.unwrap();
            journal.checkpoint(1).await.unwrap();
            drop(journal);

            let active = partition.path().join("00000000000000000001.log");
            std::fs::OpenOptions::new()
                .write(true)
                .open(&active)
                .unwrap()
                .set_len(SEGMENT_BYTES + BODY_BYTES as u64)
                .unwrap();
            let mut journal = PartitionPrepareJournal::open_with_options(
                &directory,
                42,
                7,
                DiskStorage,
                WalOpenOptions {
                    capacity: PARTITION_WAL_BYTES_MAX,
                    preallocate_segments: preallocate,
                    ..WalOpenOptions::default()
                },
            )
            .await
            .unwrap();
            let metadata = std::fs::metadata(&active).unwrap();
            assert_eq!(metadata.len(), BODY_BYTES as u64);
            if preallocation_supported {
                assert_eq!(
                    metadata.blocks() * FILE_BLOCK_BYTES >= SEGMENT_BYTES,
                    preallocate,
                    "recovery must preserve the reservation after trimming unpublished bytes"
                );
            }
            assert_eq!(
                std::fs::read(&active).unwrap(),
                second.as_slice()[size_of::<PrepareHeader>()..]
            );
            let recovered = journal.prepares().await.unwrap();
            assert_eq!(recovered[0].as_slice(), first.as_slice());
            assert_eq!(recovered[1].as_slice(), second.as_slice());

            journal.truncate_from(2).await.unwrap();
            let replacement = segment_prepare(2, first.header().checksum, 1, 2 * BODY_BYTES);
            journal
                .append(replacement.clone().into_frozen())
                .await
                .unwrap();
            let metadata = std::fs::metadata(&active).unwrap();
            assert_eq!(metadata.len(), (2 * BODY_BYTES) as u64);
            if preallocation_supported {
                assert_eq!(
                    metadata.blocks() * FILE_BLOCK_BYTES >= SEGMENT_BYTES,
                    preallocate,
                    "replacement segment must follow the preallocation policy"
                );
            }
            assert_eq!(
                std::fs::read(&active).unwrap(),
                replacement.as_slice()[size_of::<PrepareHeader>()..]
            );
        }
    }

    #[cfg(target_os = "linux")]
    #[compio::test]
    async fn given_a_preallocated_segment_when_truncating_its_tail_should_reserve_it_again() {
        const SEGMENT_BYTES: u64 = 4 * 1024 * 1024;
        const BODY_BYTES: usize = 256 * 1024;

        let partition = tempdir().unwrap();
        if !supports_preallocation(partition.path(), SEGMENT_BYTES).unwrap() {
            eprintln!("skipped: the temporary directory does not support fallocate");
            return;
        }
        let mut journal = PartitionPrepareJournal::open_with_options(
            &partition.path().join("prepares-7"),
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                capacity: PARTITION_WAL_BYTES_MAX,
                preallocate_segments: true,
                ..WalOpenOptions::default()
            },
        )
        .await
        .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), SEGMENT_BYTES, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();

        journal.truncate_from(2).await.unwrap();

        let metadata =
            std::fs::metadata(partition.path().join("00000000000000000000.log")).unwrap();
        assert_eq!(metadata.len(), BODY_BYTES as u64);
        assert!(
            metadata.blocks() * FILE_BLOCK_BYTES >= SEGMENT_BYTES,
            "the truncated tail must be reserved up to the segment size again, since writes \
             into it are charged only past that size; allocated {} bytes",
            metadata.blocks() * FILE_BLOCK_BYTES
        );
    }

    #[compio::test]
    async fn owned_segments_install_checkpoint_bodies_with_and_without_public_data() {
        const BODY_BYTES: usize = 8192;
        for materialized in [true, false] {
            let partition = tempdir().unwrap();
            let directory = partition.path().join("prepares-7");
            let mut journal = PartitionPrepareJournal::open_with_options(
                &directory,
                42,
                7,
                DiskStorage,
                WalOpenOptions {
                    capacity: PARTITION_WAL_BYTES_MAX,
                    preallocate_segments: true,
                    ..WalOpenOptions::default()
                },
            )
            .await
            .unwrap();
            journal
                .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
                .await
                .unwrap();
            let original = segment_prepare(1, 0, 0, BODY_BYTES);
            journal.append(original.into_frozen()).await.unwrap();
            std::fs::remove_file(partition.path().join("00000000000000000000.log")).unwrap();
            let checkpoint = segment_prepare(7, 0, 5, BODY_BYTES);
            let initial = if materialized {
                write_segment(partition.path(), 0, 5, &checkpoint).await;
                SegmentPosition {
                    start_offset: 5,
                    length: BODY_BYTES as u64,
                    next_offset: 6,
                    first_timestamp: 0,
                }
            } else {
                SegmentPosition {
                    start_offset: 6,
                    length: 0,
                    next_offset: 6,
                    first_timestamp: 0,
                }
            };
            journal
                .reset_with_segment_checkpoint(
                    7,
                    Some(checkpoint.header().checksum),
                    Some(checkpoint.clone().into_frozen()),
                    initial,
                    (4 * BODY_BYTES) as u64,
                    None,
                )
                .await
                .unwrap();
            assert_eq!(journal.size_bytes(), PARTITION_WAL_BLOCK_SIZE as u64);
            assert_eq!(journal.segment_checkpoint(), Some(initial));
            #[cfg(target_os = "linux")]
            {
                let installed = std::fs::metadata(
                    partition
                        .path()
                        .join(format!("{:020}.log", initial.start_offset)),
                )
                .unwrap();
                assert_eq!(installed.len(), initial.length);
                if supports_preallocation(partition.path(), (4 * BODY_BYTES) as u64).unwrap() {
                    assert!(installed.blocks() * FILE_BLOCK_BYTES >= (4 * BODY_BYTES) as u64);
                }
            }
            let checkpoint_reference = journal.segment_reference(checkpoint.header()).unwrap();
            if !materialized {
                assert!(!partition.path().join("00000000000000000005.log").exists());
            }
            drop(journal);
            let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap();
            assert_eq!(
                journal.prepares().await.unwrap()[0].as_slice(),
                checkpoint.as_slice()
            );
            assert_eq!(journal.segment_checkpoint(), Some(initial));
            let next = segment_prepare(8, checkpoint.header().checksum, 6, BODY_BYTES);
            journal.append(next.clone().into_frozen()).await.unwrap();
            journal.checkpoint(8).await.unwrap();
            assert_eq!(
                journal.prepares().await.unwrap()[0].as_slice(),
                next.as_slice()
            );
            journal.cleanup_obsolete().await;
            assert_eq!(checkpoint_reference.path(&directory).exists(), materialized);
            let expected = SegmentPosition {
                length: initial.length + BODY_BYTES as u64,
                next_offset: 7,
                ..initial
            };
            assert_eq!(journal.segment_checkpoint(), Some(expected));
            drop(journal);
            let journal = PartitionPrepareJournal::open(&directory, 42, 7)
                .await
                .unwrap();
            assert_eq!(journal.segment_checkpoint(), Some(expected));
            assert_eq!(
                journal.prepares().await.unwrap()[0].as_slice(),
                next.as_slice()
            );
        }
    }

    #[compio::test]
    async fn owned_segments_preserve_overlapping_names_for_chain_validation() {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        journal.checkpoint(2).await.unwrap();
        drop(journal);
        let overlap = partition.path().join("00000000000000000001.log");
        let unpublished = partition.path().join("00000000000000000002.log");
        std::fs::write(&overlap, []).unwrap();
        std::fs::write(&unpublished, b"unpublished suffix").unwrap();
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert!(
            overlap.exists(),
            "recovery must preserve the overlap for quarantine"
        );
        assert!(!unpublished.exists());
        assert_eq!(
            journal.prepares().await.unwrap()[0].as_slice(),
            second.as_slice()
        );
    }

    #[compio::test]
    async fn owned_segments_remove_unowned_empty_files_inside_wal_tail() {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let mut parent = 0;
        let mut expected = Vec::new();
        for op in 1..=6_u64 {
            let prepare = segment_prepare(op, parent, op - 1, BODY_BYTES);
            parent = prepare.header().checksum;
            if op >= 2 {
                expected.push(prepare.clone());
            }
            journal.append(prepare.into_frozen()).await.unwrap();
            if op == 2 {
                journal.checkpoint(2).await.unwrap();
            }
        }
        drop(journal);

        let stray_first_log = partition.path().join("00000000000000000003.log");
        let stray_first_index = partition.path().join("00000000000000000003.index");
        let stray_second_log = partition.path().join("00000000000000000005.log");
        let stray_second_index = partition.path().join("00000000000000000005.index");
        let unpublished = partition.path().join("00000000000000000006.log");
        for path in [
            &stray_first_log,
            &stray_first_index,
            &stray_second_log,
            &stray_second_index,
        ] {
            std::fs::write(path, []).unwrap();
        }
        std::fs::write(&unpublished, b"unpublished suffix").unwrap();

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        for path in [
            &stray_first_log,
            &stray_first_index,
            &stray_second_log,
            &stray_second_index,
            &unpublished,
        ] {
            assert!(!path.exists(), "{} should be removed", path.display());
        }
        for owned in [0_u64, 2, 4] {
            assert!(
                partition.path().join(format!("{owned:020}.log")).exists(),
                "owned segment {owned} must remain"
            );
        }
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), expected.len());
        for (actual, expected) in recovered.iter().zip(expected.iter()) {
            assert_eq!(actual.as_slice(), expected.as_slice());
        }
    }

    #[compio::test]
    async fn owned_segments_remove_unowned_non_empty_files_inside_wal_tail() {
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        journal
            .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let mut parent = 0;
        let mut expected = Vec::new();
        for op in 1..=4_u64 {
            let prepare = segment_prepare(op, parent, op - 1, BODY_BYTES);
            parent = prepare.header().checksum;
            if op >= 2 {
                expected.push(prepare.clone());
            }
            journal.append(prepare.into_frozen()).await.unwrap();
            if op == 2 {
                journal.checkpoint(2).await.unwrap();
            }
        }
        drop(journal);

        let stray_log = partition.path().join("00000000000000000003.log");
        let stray_index = partition.path().join("00000000000000000003.index");
        let unpublished = partition.path().join("00000000000000000004.log");
        std::fs::write(&stray_log, b"stray log").unwrap();
        std::fs::write(&stray_index, b"stray index").unwrap();
        std::fs::write(&unpublished, b"unpublished suffix").unwrap();

        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        for path in [&stray_log, &stray_index, &unpublished] {
            assert!(!path.exists(), "{} should be removed", path.display());
        }
        for owned in [0_u64, 2] {
            assert!(
                partition.path().join(format!("{owned:020}.log")).exists(),
                "owned segment {owned} must remain"
            );
        }
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), expected.len());
        for (actual, expected) in recovered.iter().zip(expected.iter()) {
            assert_eq!(actual.as_slice(), expected.as_slice());
        }
    }

    #[compio::test]
    async fn owned_segments_retry_unowned_tail_cleanup_after_crash_before_directory_sync() {
        const BODY_BYTES: usize = 8192;
        for non_empty in [false, true] {
            let partition = tempdir().unwrap();
            let directory = partition.path().join("prepares-7");
            let storage = UnlinkLosingStorage::default();
            let mut journal =
                PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                    .await
                    .unwrap();
            journal
                .enable_segment_storage(SegmentPosition::default(), (2 * BODY_BYTES) as u64, None)
                .await
                .unwrap();
            let mut parent = 0;
            let mut expected = Vec::new();
            for op in 1..=4_u64 {
                let prepare = segment_prepare(op, parent, op - 1, BODY_BYTES);
                parent = prepare.header().checksum;
                if op >= 2 {
                    expected.push(prepare.clone());
                }
                journal.append(prepare.into_frozen()).await.unwrap();
                if op == 2 {
                    journal.checkpoint(2).await.unwrap();
                }
            }
            drop(journal);

            let stray_log = partition.path().join("00000000000000000003.log");
            let stray_index = partition.path().join("00000000000000000003.index");
            if non_empty {
                std::fs::write(&stray_log, b"stray log").unwrap();
                std::fs::write(&stray_index, b"stray index").unwrap();
            } else {
                std::fs::write(&stray_log, []).unwrap();
                std::fs::write(&stray_index, []).unwrap();
            }

            storage.fail_next_directory_sync(partition.path());
            let err =
                PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                    .await
                    .err()
                    .expect("simulated crash before directory sync must fail open");
            assert_eq!(err.kind(), io::ErrorKind::Other);
            assert!(
                err.to_string()
                    .contains("simulated crash before directory sync"),
                "unexpected error: {err}"
            );
            assert!(!stray_log.exists());
            assert!(!stray_index.exists());

            storage.lose_power();
            assert!(stray_log.exists());
            assert!(stray_index.exists());

            let journal =
                PartitionPrepareJournal::open_with_storage(&directory, 42, 7, storage.clone())
                    .await
                    .unwrap();
            assert!(!stray_log.exists());
            assert!(!stray_index.exists());
            for owned in [0_u64, 2] {
                assert!(partition.path().join(format!("{owned:020}.log")).exists());
            }
            let recovered = journal.prepares().await.unwrap();
            assert_eq!(recovered.len(), expected.len());
            for (actual, expected) in recovered.iter().zip(expected.iter()) {
                assert_eq!(actual.as_slice(), expected.as_slice());
            }

            drop(journal);
            storage.lose_power();
            assert!(!stray_log.exists());
            assert!(!stray_index.exists());
        }
    }

    #[compio::test]
    async fn published_segment_checkpoint_matches_active_frontier_slot() {
        const BODY_BYTES: usize = 8192;
        assert_eq!(
            PartitionPrepareJournal::published_segment_checkpoint(&[]),
            None
        );
        assert_eq!(
            PartitionPrepareJournal::published_segment_checkpoint(&[0_u8; 64]),
            None
        );

        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let frontier_path = directory.join(FRONTIER_FILE_NAME);
        let bytes = std::fs::read(&frontier_path).unwrap();
        assert_eq!(
            PartitionPrepareJournal::published_segment_checkpoint(&bytes),
            None
        );

        journal
            .enable_segment_storage(SegmentPosition::default(), (4 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        journal.append(first.into_frozen()).await.unwrap();
        journal.append(second.into_frozen()).await.unwrap();

        journal.checkpoint(1).await.unwrap();
        let frontier = std::fs::read(&frontier_path).unwrap();
        assert_eq!(
            PartitionPrepareJournal::published_segment_checkpoint(&frontier),
            journal.segment_checkpoint()
        );
        assert_eq!(
            PartitionPrepareJournal::published_segment_checkpoint(&frontier)
                .map(|position| position.next_offset),
            Some(1)
        );

        journal.checkpoint(2).await.unwrap();
        let frontier = std::fs::read(&frontier_path).unwrap();
        assert_eq!(
            PartitionPrepareJournal::published_segment_checkpoint(&frontier),
            journal.segment_checkpoint()
        );
        assert_eq!(
            PartitionPrepareJournal::published_segment_checkpoint(&frontier)
                .map(|position| position.next_offset),
            Some(2)
        );
    }

    #[compio::test]
    async fn owned_segments_migrate_only_unmaterialized_legacy_prepares() {
        const EXISTING_GENERATION: u64 = 41;
        const BODY_BYTES: usize = 8192;
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        let first = segment_prepare(1, 0, 0, BODY_BYTES);
        let second = segment_prepare(2, first.header().checksum, 1, BODY_BYTES);
        let existing_reference =
            write_segment(partition.path(), EXISTING_GENERATION, 0, &first).await;
        journal
            .append_batch_referenced_buffered(
                &[first.clone().into_frozen()],
                &[Some(existing_reference)],
            )
            .await
            .unwrap();
        journal.sync().await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        let checkpoint = SegmentPosition {
            start_offset: 0,
            length: BODY_BYTES as u64,
            next_offset: 1,
            first_timestamp: 0,
        };
        journal
            .enable_segment_storage(checkpoint, (4 * BODY_BYTES) as u64, None)
            .await
            .unwrap();
        assert_eq!(
            journal.segment_reference(first.header()),
            Some(existing_reference)
        );
        assert!(
            journal
                .segment_reference(second.header())
                .unwrap()
                .generation
                > EXISTING_GENERATION
        );
        drop(journal);
        let journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.segment_checkpoint(), Some(checkpoint));
        assert_eq!(
            std::fs::metadata(partition.path().join("00000000000000000000.log"))
                .unwrap()
                .len(),
            (2 * BODY_BYTES) as u64
        );
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), second.as_slice());
    }

    fn segment_prepare(
        op: u64,
        parent: u128,
        offset: u64,
        body_length: usize,
    ) -> Message<PrepareHeader> {
        timed_segment_prepare(op, parent, offset, body_length, 0)
    }

    fn timed_segment_prepare(
        op: u64,
        parent: u128,
        offset: u64,
        body_length: usize,
        base_timestamp: u64,
    ) -> Message<PrepareHeader> {
        let template = sized_prepare(op, parent, size_of::<PrepareHeader>() + body_length);
        let mut bytes = Owned::copy_from_slice(template.as_slice());
        let body = &mut bytes.as_mut_slice()[size_of::<PrepareHeader>()..];
        let mut batch = BatchHeader::new(42, 0, body_length as u64, 1);
        batch.base_offset = offset;
        batch.base_timestamp = base_timestamp;
        batch.batch_checksum = batch.checksum_for_blob(&body[BATCH_HEADER_SIZE..]);
        batch.encode_into(body);
        let checksum = XxHash3_64::oneshot(body);
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut bytes.as_mut_slice()[..size_of::<PrepareHeader>()],
        );
        header.checksum_body = u128::from(checksum);
        header.checksum = header.identity_checksum();
        Message::try_from(bytes).unwrap()
    }

    /// A build that predates the two-slot layout reads block 0 and truncates to
    /// the length it finds there. After an acknowledgment lands in slot 1 that
    /// block is one publication stale, so the magic has to be one such a build
    /// rejects, and a frontier it wrote has to be rejected here in turn.
    #[compio::test]
    async fn the_two_slot_frontier_shares_no_magic_with_the_single_block_layout() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        journal.append(prepare(1, 0).into_frozen()).await.unwrap();
        drop(journal);
        let path = directory.path().join(FRONTIER_FILE_NAME);
        let bytes = std::fs::read(&path).unwrap();
        assert_eq!(bytes.len(), FRONTIER_BYTES);
        for slot in bytes.as_chunks::<PARTITION_WAL_BLOCK_SIZE>().0 {
            assert_eq!(&slot[..8], STATE_MAGIC);
            assert_ne!(&slot[..8], b"IGGYWAL1");
            assert_ne!(&slot[..8], b"IGGYWAL2");
            assert_ne!(&slot[..8], b"IGGYWAL3");
        }

        // The other direction. A frontier a single-block build wrote is not a
        // format this one reads, so it refuses rather than adopting a length
        // that predates the slots.
        let single = tempdir().unwrap();
        let mut block = JournalState {
            group: 42,
            incarnation: 7,
            ..JournalState::default()
        }
        .encode(0);
        let legacy = block.as_mut_slice();
        legacy[..8].copy_from_slice(b"IGGYWAL1");
        legacy.copy_within(..8, SEALED_STATE_MAGIC_OFFSET);
        let checksum = XxHash3_64::oneshot(&legacy[16..]);
        legacy[8..16].copy_from_slice(&checksum.to_le_bytes());
        std::fs::write(single.path().join(FRONTIER_FILE_NAME), block.as_slice()).unwrap();
        std::fs::write(data_path(single.path(), 0), []).unwrap();
        assert!(
            PartitionPrepareJournal::open(single.path(), 42, 7)
                .await
                .is_err()
        );
    }

    /// A slot left damaged keeps every later open on the tail-walking path,
    /// where an ordinary unacknowledged tail reads as damage. Reopening has to
    /// repair it even when recovery itself adopted nothing.
    #[compio::test]
    async fn reopening_repairs_a_damaged_slot_even_when_recovery_changes_nothing() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        journal.append(prepare(1, 0).into_frozen()).await.unwrap();
        let older = usize::try_from(frontier_offset(journal.frontier_sequence + 1)).unwrap();
        let data = data_path(directory.path(), journal.state.generation);
        drop(journal);
        let path = directory.path().join(FRONTIER_FILE_NAME);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[older..older + PARTITION_WAL_BLOCK_SIZE].fill(0);
        std::fs::write(&path, &bytes).unwrap();

        // Nothing to adopt, so the recovered state matches the published one.
        let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 1);
        drop(journal);
        let repaired = std::fs::read(&path).unwrap();
        for slot in repaired.as_chunks::<PARTITION_WAL_BLOCK_SIZE>().0 {
            assert!(JournalState::decode(slot).is_ok());
        }

        // With both slots intact an unacknowledged partial tail is truncated
        // rather than walked, so it cannot refuse the open.
        let mut records = std::fs::read(&data).unwrap();
        records.extend_from_slice(&[0; PARTITION_WAL_BLOCK_SIZE / 2]);
        std::fs::write(&data, &records).unwrap();
        let journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        assert_eq!(journal.head(), 1);
    }

    /// `capacity` gates admission, not recovery. Lowering it must still reopen
    /// the history the previous budget already accepted, including on the
    /// tail-walking path a damaged slot forces.
    #[compio::test]
    async fn a_lowered_capacity_still_reopens_history_through_a_damaged_slot() {
        let directory = tempdir().unwrap();
        let mut journal = PartitionPrepareJournal::open(directory.path(), 42, 7)
            .await
            .unwrap();
        let first = prepare(1, 0);
        let second = sized_prepare(2, first.header().checksum, PREPARE_BYTES_MAX);
        let third = sized_prepare(3, second.header().checksum, PREPARE_BYTES_MAX);
        journal.append(first.into_frozen()).await.unwrap();
        // Past the published frontier, so reopening has to walk them, and past
        // the lowered budget, so a budget check there would refuse them.
        journal.append_buffered(second.into_frozen()).await.unwrap();
        journal.append_buffered(third.into_frozen()).await.unwrap();
        let newest = usize::try_from(frontier_offset(journal.frontier_sequence)).unwrap();
        drop(journal);
        let path = directory.path().join(FRONTIER_FILE_NAME);
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[newest..newest + PARTITION_WAL_BLOCK_SIZE].fill(0);
        std::fs::write(&path, &bytes).unwrap();
        let journal = PartitionPrepareJournal::open_with_options(
            directory.path(),
            42,
            7,
            DiskStorage,
            WalOpenOptions {
                capacity: PARTITION_WAL_CAPACITY_MIN,
                preallocate_segments: false,
                ..WalOpenOptions::default()
            },
        )
        .await
        .unwrap();
        assert_eq!(journal.head(), 3);
        assert!(journal.size_bytes() > PARTITION_WAL_CAPACITY_MIN);
    }

    fn prepare(op: u64, parent: u128) -> Message<PrepareHeader> {
        sized_prepare(op, parent, size_of::<PrepareHeader>() + 16)
    }

    /// A message prepare whose batch of `count` messages from `offset` is
    /// placed in the object store, as a partition that places its batches
    /// replicates it: a zero body checksum and the placed batch as the body.
    fn placed_prepare(op: u64, parent: u128, offset: u64, count: u32) -> Message<PrepareHeader> {
        let blob = vec![u8::try_from(op).unwrap(); 4096];
        let mut batch = BatchHeader::new(42, 0, (BATCH_HEADER_SIZE + blob.len()) as u64, count);
        batch.base_offset = offset;
        batch.base_timestamp = 1_000 + op;
        let placed = PlacedBatch::new(batch, Placement::of(u128::from(op), op * 4096, &blob, 0));
        let template = sized_prepare(op, parent, size_of::<PrepareHeader>() + PLACED_BATCH_SIZE);
        let mut bytes = Owned::copy_from_slice(template.as_slice());
        placed.encode_into(&mut bytes.as_mut_slice()[size_of::<PrepareHeader>()..]);
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut bytes.as_mut_slice()[..size_of::<PrepareHeader>()],
        );
        header.checksum_body = 0;
        header.checksum = header.identity_checksum();
        Message::try_from(bytes).unwrap()
    }

    fn prepare_in_view(op: u64, parent: u128, view: u32) -> Message<PrepareHeader> {
        let mut bytes = Owned::copy_from_slice(prepare(op, parent).as_slice());
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut bytes.as_mut_slice()[..size_of::<PrepareHeader>()],
        );
        header.view = view;
        header.checksum = header.identity_checksum();
        Message::try_from(bytes).unwrap()
    }

    async fn placed_journal(partition: &Path) -> PartitionPrepareJournal {
        let mut journal = PartitionPrepareJournal::open(&partition.join("prepares-7"), 42, 7)
            .await
            .unwrap();
        journal
            .enable_placed_segment_storage(SegmentPosition::default(), PLACED_SEGMENT_BYTES, None)
            .await
            .unwrap();
        journal
    }

    /// Room for three placed batches, so the fourth starts a segment.
    const PLACED_SEGMENT_BYTES: u64 = 3 * PLACED_BATCH_SIZE as u64;

    #[compio::test]
    async fn given_placed_segments_when_appending_should_write_each_placed_batch_and_roll_by_its_own_size()
     {
        let partition = tempdir().unwrap();
        let mut journal = placed_journal(partition.path()).await;
        let mut parent = 0;
        let mut prepares = Vec::new();
        for op in 1..=4 {
            // Two messages a batch, so offsets run ahead of ops.
            let prepare = placed_prepare(op, parent, (op - 1) * 2, 2);
            parent = prepare.header().checksum;
            journal.append(prepare.clone().into_frozen()).await.unwrap();
            prepares.push(prepare);
        }

        assert_eq!(journal.segments_placed(), Some(true));
        assert_eq!(segment_starts(&journal), [0, 6]);
        assert_eq!(
            std::fs::metadata(partition.path().join("00000000000000000000.log"))
                .unwrap()
                .len(),
            PLACED_SEGMENT_BYTES
        );
        let references: Vec<_> = journal
            .written_segment_references(0)
            .map(|(_, reference)| (reference.position, reference.length))
            .collect();
        let placed = PLACED_BATCH_SIZE as u64;
        assert_eq!(
            references,
            [
                (0, placed),
                (placed, placed),
                (2 * placed, placed),
                (0, placed)
            ]
        );
        for (recovered, appended) in journal.prepares().await.unwrap().iter().zip(&prepares) {
            assert_eq!(recovered.as_slice(), appended.as_slice());
        }
    }

    #[compio::test]
    async fn given_placed_segments_when_reopened_should_keep_the_layout_and_the_prepares() {
        let partition = tempdir().unwrap();
        let directory = partition.path().join("prepares-7");
        let mut journal = placed_journal(partition.path()).await;
        let first = placed_prepare(1, 0, 0, 2);
        let second = placed_prepare(2, first.header().checksum, 2, 1);
        journal.append(first.clone().into_frozen()).await.unwrap();
        journal.append(second.clone().into_frozen()).await.unwrap();
        drop(journal);

        let mut journal = PartitionPrepareJournal::open(&directory, 42, 7)
            .await
            .unwrap();

        assert_eq!(journal.segments_placed(), Some(true));
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), second.as_slice());
        let third = placed_prepare(3, second.header().checksum, 3, 1);
        journal.append(third.into_frozen()).await.unwrap();
        // The layout is durable, so the other one is refused.
        assert!(
            journal
                .enable_segment_storage(SegmentPosition::default(), PLACED_SEGMENT_BYTES, None)
                .await
                .is_err()
        );
    }

    #[compio::test]
    async fn given_a_prepare_of_the_other_kind_when_appending_should_refuse_it() {
        let partition = tempdir().unwrap();
        let mut placed = placed_journal(partition.path()).await;
        let whole = segment_prepare(1, 0, 0, BATCH_HEADER_SIZE + 64);

        assert!(placed.append(whole.into_frozen()).await.is_err());

        let partition = tempdir().unwrap();
        let mut batches =
            PartitionPrepareJournal::open(&partition.path().join("prepares-7"), 42, 7)
                .await
                .unwrap();
        batches
            .enable_segment_storage(SegmentPosition::default(), 1024 * 1024, None)
            .await
            .unwrap();
        assert_eq!(batches.segments_placed(), Some(false));

        assert!(
            batches
                .append(placed_prepare(1, 0, 0, 1).into_frozen())
                .await
                .is_err()
        );
    }

    #[compio::test]
    async fn given_a_damaged_placed_batch_in_its_segment_when_reading_it_back_should_refuse_it() {
        let partition = tempdir().unwrap();
        let mut journal = placed_journal(partition.path()).await;
        journal
            .append(placed_prepare(1, 0, 0, 1).into_frozen())
            .await
            .unwrap();
        let segment = partition.path().join("00000000000000000000.log");
        let mut bytes = std::fs::read(&segment).unwrap();
        // Inside the placement: the position of the blob in its object.
        bytes[BATCH_HEADER_SIZE + 16] ^= 1;
        std::fs::write(&segment, bytes).unwrap();

        assert!(journal.prepares().await.is_err());
    }

    /// A view change discards what did not commit. The bytes a discarded
    /// placed batch wrote into its segment go with it, and the batches that
    /// replace it take its offsets.
    #[compio::test]
    async fn given_uncommitted_placed_batches_when_truncated_should_cut_them_from_the_segment_and_take_replacements()
     {
        let partition = tempdir().unwrap();
        let segment = partition.path().join("00000000000000000000.log");
        let mut journal = placed_journal(partition.path()).await;
        let first = placed_prepare(1, 0, 0, 1);
        let second = placed_prepare(2, first.header().checksum, 1, 1);
        let third = placed_prepare(3, second.header().checksum, 2, 1);
        for prepare in [&first, &second, &third] {
            journal.append(prepare.clone().into_frozen()).await.unwrap();
        }
        assert_eq!(
            std::fs::metadata(&segment).unwrap().len(),
            PLACED_SEGMENT_BYTES
        );

        journal.truncate_from(2).await.unwrap();

        assert_eq!(
            std::fs::metadata(&segment).unwrap().len(),
            PLACED_BATCH_SIZE as u64
        );
        // Two messages in the replacement, so it is another batch at offset 1.
        let replacement = placed_prepare(2, first.header().checksum, 1, 2);
        journal
            .append(replacement.clone().into_frozen())
            .await
            .unwrap();
        let recovered = journal.prepares().await.unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].as_slice(), first.as_slice());
        assert_eq!(recovered[1].as_slice(), replacement.as_slice());
        let next = placed_prepare(3, replacement.header().checksum, 3, 1);
        journal.append(next.into_frozen()).await.unwrap();
    }

    fn sized_prepare(op: u64, parent: u128, length: usize) -> Message<PrepareHeader> {
        let mut buffer = Owned::<4096>::zeroed(length);
        buffer.as_mut_slice()[size_of::<PrepareHeader>()..].fill(u8::try_from(op).unwrap());
        let checksum_body = XxHash3_64::oneshot(&buffer.as_slice()[size_of::<PrepareHeader>()..]);
        let length = buffer.as_slice().len();
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut buffer.as_mut_slice()[..size_of::<PrepareHeader>()],
        );
        header.command = Command::Prepare;
        header.operation = Operation::SendMessages;
        header.group = 42;
        header.op = op;
        header.parent = parent;
        header.size = u32::try_from(length).unwrap();
        header.checksum_body = u128::from(checksum_body);
        header.checksum = header.identity_checksum();
        Message::try_from(buffer).unwrap()
    }
}
