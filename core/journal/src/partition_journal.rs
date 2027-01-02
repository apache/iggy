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

//! The prepare WAL of one partition log.
//!
//! Records live in a data file per generation, and a two-slot frontier file
//! publishes how much of it is durable. Message bodies can live in segment
//! files instead, with the WAL keeping a reference to them.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::io;
use std::path::{Path, PathBuf};

use futures::TryStreamExt;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader};
use iggy_binary_protocol::{
    Command, ConsensusHeader, Operation, PrepareHeader, prepare_body_checksum,
};
use server_common::{
    DISK_USAGE, Message,
    fatal::NoteDescriptorExhaustion,
    iobuf::{Frozen, Owned},
};
use twox_hash::XxHash3_64;

use crate::durable_storage::{
    DIRECT_BYTES_PER_TURN, DiskStorage, DurableFile, DurableStorage, OpenMode, read_direct_tail,
    yield_direct_io,
};
use crate::write_back::WalWriteBack;

mod direct;
pub use direct::{APPEND_EXTENT_BYTES_MAX, DirectIoStats};
mod segments;
pub use segments::{SegmentBodies, SegmentCheckpointExtent, SegmentPosition};
use segments::{SegmentFile, SegmentReader, SegmentState};

/// Bytes every WAL record and frontier slot is padded to.
pub const PARTITION_WAL_BLOCK_SIZE: usize = server_common::disk_io::BLOCK_SIZE;
/// Default admission capacity of a partition WAL, in bytes.
pub const PARTITION_WAL_BYTES_MAX: u64 = 256 * 1024 * 1024;
/// Smallest admission capacity, in bytes: two records of the largest prepare.
pub const PARTITION_WAL_CAPACITY_MIN: u64 = 2 * (64 * 1024 * 1024 + 4096);
/// Largest admission capacity, in bytes.
pub const PARTITION_WAL_CAPACITY_MAX: u64 = 4 * 1024 * 1024 * 1024;
// Bound the work between I/O completions. A larger inline record goes alone.
const REWRITE_EXTENT_BYTES: usize = 256 * 1024;
// Limit dirty page cache during buffered recovery. A larger inline WAL
// record must still be written as a unit.
const KEPT_TAIL_SYNC_BYTES: usize = 8 * 1024 * 1024;
const RECORD_PREFIX: usize = 32;
/// The published frontier. Rewritten IN PLACE, so anything that freezes a
/// partition's files must copy this one rather than retain it by hard link.
pub const FRONTIER_FILE_NAME: &str = "frontier";
/// Scratch name the complete slot file is built under before it is renamed over
/// the frontier. Only [`PartitionPrepareJournal::install_frontier`] uses it,
/// never on the ordinary append acknowledgment path.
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
/// The shapes of the tail's and the checkpoint's segment, after the age roll's
/// state, so every layout of one shape stays byte-identical. Zero in every
/// frontier whose segments do not hold either shape.
const SEGMENT_SHAPE_OFFSET: usize = SEGMENT_AGE_OFFSET + segments::SEGMENT_AGE_BYTES;
/// The generation planted at a reservation, plus one to represent generation
/// zero. A zero field (including in older slots) leaves the checkpoint unmarked.
const RESERVED_SEGMENT_OFFSET: usize = SEGMENT_SHAPE_OFFSET + segments::SEGMENT_SHAPE_BYTES;
const _: () = assert!(RESERVED_SEGMENT_OFFSET + size_of::<u64>() <= PARTITION_WAL_BLOCK_SIZE);
/// Optional prefix certificate `(view, through_op)` preserved across a view
/// truncation or a newer-view append so a crash before re-certifying does not
/// mark an intact WAL prefix as missing.
const CERTIFIED_PREFIX_FLAG_OFFSET: usize = RESERVED_SEGMENT_OFFSET + size_of::<u64>();
const CERTIFIED_PREFIX_VIEW_OFFSET: usize = CERTIFIED_PREFIX_FLAG_OFFSET + 1;
const CERTIFIED_PREFIX_THROUGH_OFFSET: usize = CERTIFIED_PREFIX_VIEW_OFFSET + size_of::<u32>();
const _: () =
    assert!(CERTIFIED_PREFIX_THROUGH_OFFSET + size_of::<u64>() <= PARTITION_WAL_BLOCK_SIZE);
/// Largest prepare frame a record holds, header included, in bytes.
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
/// Slots carrying an uncheckpointed seal commit must be rejected by older
/// writers: they could otherwise reopen the WAL and truncate that commit.
const SEAL_COMMIT_STATE_MAGIC: &[u8; 8] = b"IGGYWAL5";
const SEAL_COMMIT_OP_OFFSET: usize = 104;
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
    /// Reserve disk space for each owned segment file up to its maximum size
    /// when the WAL opens it.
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
    /// Generation of the segment file, which tells apart files that replaced
    /// one another at the same start offset.
    pub generation: u64,
    /// First message offset of the segment, which also names its file.
    pub start_offset: u64,
    /// Byte position of the body in the segment file.
    pub position: u64,
    /// Length of the body in bytes: the prepare without its header.
    pub length: u64,
}

/// Append a prepare and return only once it is durable.
pub trait DurableAppend {
    /// # Errors
    /// Returns an error if persistence fails or the prepare does not extend the journal.
    fn append(&mut self, prepare: Frozen<4096>) -> impl Future<Output = io::Result<()>>;
}

/// The prepare WAL of one partition log, on storage `S`.
#[expect(
    clippy::struct_excessive_bools,
    reason = "each flag is an independent state of the journal: poison, dirty markers, \
              write-back order and open options"
)]
pub struct PartitionPrepareJournal<S: DurableStorage = DiskStorage> {
    directory: PathBuf,
    file: S::File,
    write_back: WalWriteBack,
    bodies_write_back_first: bool,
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
    /// The public name a truncation kept at the end of the truncated tail,
    /// holding dropped batches, until the log passes it. A replacement that
    /// extends the tail or opens a segment above it must unlink the name.
    truncated_tail_name: Option<u64>,
    preallocate_segments: bool,
    retained_bytes: u64,
    /// Holds one of the two logs of a partition consensus group, so its ops
    /// skip the ops the other log holds. Each record still verifies on its
    /// own, and the parent link is checked wherever two ops are adjacent. The
    /// caller verifies the links across a gap against the other log.
    sparse: bool,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum LogViewCertificate {
    #[default]
    None,
    /// Full log certified for `view` through `JournalState::head`.
    Full(u32),
    /// Prefix `0..=through` certified for `view` after a truncation or higher-view append.
    Prefix { view: u32, through: u64 },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct JournalState {
    group: u64,
    incarnation: u64,
    generation: u64,
    length: u64,
    checkpoint: u64,
    checkpoint_checksum: u128,
    /// A commit needed by an irreversible seal and not yet covered by the
    /// checkpoint. Zero when the checkpoint alone protects the prefix.
    seal_commit_op: u64,
    head: u64,
    head_checksum: u128,
    anchor_known: bool,
    checkpoint_prepare: bool,
    log_view_certificate: LogViewCertificate,
    segment_references: bool,
    segment_storage: Option<SegmentState>,
}

/// A record an append adds: its op, where it goes, and the index of its
/// prepare in the batch.
type AppendRecord = (u64, StoredPrepare, usize);

#[derive(Clone, Copy)]
struct StoredPrepare {
    position: u64,
    length: usize,
    operation: Operation,
    checksum: u128,
    reference: Option<SegmentReference>,
    next_offset: Option<u64>,
    /// First batch timestamp of the segment the body lives in, so a rewind to
    /// this prepare restores the age roll's cursor. Zero without the age roll.
    segment_first_timestamp: u64,
    retained_bytes: u64,
    /// The prepare's batch is marked to continue the log above a gap, so its
    /// body may open a segment above the end of the one before it. A record
    /// rewritten with a reference no longer holds the batch that says so.
    gap_start: Option<u64>,
    /// The prepare's batch is placed, and so is every batch of the segment
    /// its body lives in. Kept for the same reason as `gap_start`.
    placed: bool,
}

impl PartitionPrepareJournal {
    /// Check prior publication without creating a frontier. Opening the WAL
    /// still validates its complete identity and referenced history.
    ///
    /// # Errors
    /// Returns an error if the frontier cannot be read.
    pub async fn has_published_frontier(directory: &Path) -> io::Result<bool> {
        Ok(Self::published_head(directory).await?.is_some())
    }

    /// The published WAL head before recovery, or `None` if no frontier verifies.
    ///
    /// # Errors
    /// Returns an error if the frontier cannot be read.
    pub async fn published_head(directory: &Path) -> io::Result<Option<u64>> {
        Self::published_head_with_storage(&DiskStorage::default(), directory).await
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
        Self::open_with_storage(directory, group, incarnation, DiskStorage::default()).await
    }
}

impl<S: DurableStorage> PartitionPrepareJournal<S> {
    /// Read the published head before recovery can create an empty frontier.
    ///
    /// # Errors
    /// Returns an error if the frontier cannot be read.
    pub async fn published_head_with_storage(
        storage: &S,
        directory: &Path,
    ) -> io::Result<Option<u64>> {
        let (frontier, slots) =
            Self::open_frontier(storage, &directory.join(FRONTIER_FILE_NAME)).await?;
        let (state, _, _) = Self::read_frontier(frontier.as_ref(), slots).await?;
        Ok(state.map(|state| state.head))
    }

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
        Self::open_with_segment_guard(
            directory,
            group,
            incarnation,
            storage,
            options,
            0,
            &|_, _| false,
        )
        .await
    }

    /// Open the WAL with the caller's durable committed offset and seal
    /// predicate. When the WAL trails an install, even its own public tail
    /// name can point at a newer segment that must not be replaced.
    ///
    /// # Errors
    /// As [`Self::open_with_options`], or if protected public segment files
    /// cannot be inspected or would lose bytes.
    pub async fn open_with_segment_guard(
        directory: &Path,
        group: u64,
        incarnation: u64,
        storage: S,
        options: WalOpenOptions,
        committed_frontier: u64,
        protect_seal: &dyn Fn(SegmentPosition, SegmentCheckpointExtent) -> bool,
    ) -> io::Result<Self> {
        options.validate()?;
        let parent = Self::materialized_parent(&storage, directory).await?;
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
            log_view_certificate: LogViewCertificate::Full(options.new_log_view),
            ..JournalState::default()
        });
        let mode = if existing.is_none() {
            OpenMode::Create
        } else {
            OpenMode::ReadWrite
        };
        let file = storage
            .open_data(&data_path(directory, state.generation), mode)
            .await?;
        let file_length = file.length().await?;
        if file_length < state.length {
            return Err(invalid("partition WAL lost acknowledged bytes"));
        }
        // After the data file it names, never before: a frontier is visible the
        // moment its rename lands, and one naming a generation that does not
        // exist is unrecoverable history rather than a fresh journal.
        let (frontier, frontier_sequence) = match published {
            Some(frontier) if slots != 0 => (frontier, sequence),
            _ => {
                let sequence =
                    Self::install_frontier(&storage, directory, &state_path, &state, sequence)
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
            write_back: WalWriteBack::default(),
            bodies_write_back_first: false,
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
            truncated_tail_name: None,
            preallocate_segments: options.preallocate_segments,
            retained_bytes: 0,
            sparse: options.sparse,
        };
        journal
            .recover_opened_frontier(
                &state,
                slots,
                verified,
                file_length,
                committed_frontier,
                protect_seal,
            )
            .await?;
        Ok(journal)
    }

    async fn recover_opened_frontier(
        &mut self,
        published_state: &JournalState,
        slots: usize,
        verified: usize,
        file_length: u64,
        committed_frontier: u64,
        protect_seal: &dyn Fn(SegmentPosition, SegmentCheckpointExtent) -> bool,
    ) -> io::Result<()> {
        // A slot that did not verify may have been the newest, so the frontier
        // this open read can name less than a publication already covered.
        let lost_publication = verified < slots;
        self.recover_entries(lost_publication, file_length).await?;
        let sweep = self
            .preflight_segment_sweep(committed_frontier, protect_seal)
            .await?;
        let recovered = self.state;
        // The barriers of a lost publication covered every record it adopted.
        // No barrier covered a record kept past a frontier every slot agrees
        // on, so it stays unpublished until `sync_kept_tail`.
        let kept_tail = !lost_publication && recovered != *published_state;
        let durable = if kept_tail {
            *published_state
        } else {
            recovered
        };
        self.durable_head = durable.head;
        let intact = self.recovered_frontier && slots == FRONTIER_SLOTS && verified == slots;
        self.truncate_to_recovered(intact, file_length).await?;
        let state_path = self.directory.join(FRONTIER_FILE_NAME);
        self.repair_frontier(&state_path, &durable, lost_publication, slots == 1)
            .await?;
        let kept_from = kept_tail.then_some(published_state.length);
        self.recover_segment_files(sweep, kept_from).await?;
        if kept_tail {
            self.unlink_name_kept_tail_passed(published_state).await?;
            self.sync_kept_tail(published_state.length).await?;
        }
        self.migrate_segment_prepares().await?;
        self.reserve_recovered_tail().await;
        Ok(())
    }

    /// The parent directory of `directory`, which must already exist.
    async fn materialized_parent<'a>(storage: &S, directory: &'a Path) -> io::Result<&'a Path> {
        let parent = directory
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        if !storage.exists(parent).await? {
            return Err(invalid(
                "partition WAL parent must already be durably materialized",
            ));
        }
        Ok(parent)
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
        if !self.file.is_direct() {
            self.file.sync().await?;
        }
        self.storage.sync_directory(&self.directory).await
    }

    /// An existing verified frontier proves this WAL survived a prior process.
    #[must_use]
    pub const fn recovered_frontier(&self) -> bool {
        self.recovered_frontier
    }

    /// The open WAL's I/O mode, which can differ from configuration during recovery.
    #[must_use]
    pub fn is_direct(&self) -> bool {
        self.file.is_direct()
    }

    /// Accept gaps from now on, once the partition's other log holds an op.
    pub const fn allow_gaps(&mut self) {
        self.sparse = true;
    }

    /// Directory that holds the files of this WAL.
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
    /// Used when a journal first installs its slots, or when recovery cannot
    /// reconstruct a mutation by scanning the WAL. Both slots carry `state`, so the
    /// first in-place publication always has an intact partner to fall back on,
    /// and a visible frontier never holds a slot no publication completed. That
    /// is what lets [`Self::open_frontier`] trust the file it finds: a torn
    /// write inside this temporary name never becomes the frontier, and a torn
    /// write afterwards can only damage the slot being published.
    async fn install_frontier(
        storage: &S,
        directory: &Path,
        path: &Path,
        state: &JournalState,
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

    /// The view [`Self::certify_log_view`] last certified the log complete for.
    /// `None` while no certificate covers the log: a record of a later view,
    /// a truncation or a reset drops it.
    pub const fn certified_log_view(&self) -> Option<u32> {
        self.state.certified_log_view()
    }

    /// The `(view, through_op)` prefix certificate preserved across a view
    /// truncation or a higher-view append until a new view certifies the log.
    pub const fn certified_prefix(&self) -> Option<(u32, u64)> {
        self.state.certified_prefix()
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
            log_view_certificate: LogViewCertificate::Full(view),
            ..self.state
        };
        self.publish(&state).await?;
        self.state = state;
        self.durable_head = state.head;
        self.retain_active_segment_file();
        self.poisoned = false;
        Ok(())
    }

    /// Highest op that survives a crash. Ops above it are appended but not
    /// yet synced and published.
    #[must_use]
    pub const fn durable_op(&self) -> u64 {
        self.durable_head
    }

    /// Highest op the WAL holds, durable or not.
    #[must_use]
    pub const fn head(&self) -> u64 {
        self.state.head
    }

    /// Op of the last checkpoint. The retained records extend it.
    #[must_use]
    pub const fn checkpoint_op(&self) -> u64 {
        self.state.checkpoint
    }

    /// Checksum of the prepare at [`Self::checkpoint_op`], or `None` while the
    /// WAL does not know it.
    #[must_use]
    pub const fn checkpoint_checksum(&self) -> Option<u128> {
        if self.state.anchor_known {
            Some(self.state.checkpoint_checksum)
        } else {
            None
        }
    }

    /// Bytes of records in the current data file, durable or not.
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

    /// The backing size of each prepare that recovery would read, including
    /// the checkpoint. Inline prepares keep the padded record allocation,
    /// while a segment reference gets a fresh buffer for the full frame.
    pub fn replay_buffers(&self, from_op: u64) -> impl Iterator<Item = (Operation, usize)> + '_ {
        self.entries.range(from_op..).map(|(_, entry)| {
            let bytes = entry.reference.map_or(entry.length, |reference| {
                usize::try_from(reference.length)
                    .unwrap_or(usize::MAX)
                    .saturating_add(size_of::<PrepareHeader>())
            });
            (entry.operation, bytes)
        })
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

    /// Whether the WAL holds the prepare `header` names, with the same
    /// checksum, at or below [`Self::durable_op`].
    #[must_use]
    pub fn contains(&self, header: &PrepareHeader) -> bool {
        if header.op > self.durable_head {
            return false;
        }
        self.entries
            .get(&header.op)
            .is_some_and(|entry| entry.checksum == header.checksum)
    }

    /// The prepares the open read back, in op order, for the caller to replay.
    /// Taking them leaves the list empty, and every append clears it.
    pub fn take_recovered_prepares(&mut self) -> Vec<Message<PrepareHeader>> {
        std::mem::take(&mut self.recovered_prepares)
    }

    /// Read the retained prepares in operation order.
    ///
    /// # Errors
    /// Returns an error on I/O failure, invalid history, or a poisoned journal.
    pub async fn prepares(&self) -> io::Result<Vec<Message<PrepareHeader>>> {
        let mut prepares = Vec::with_capacity(self.entries.len());
        let mut reader = None;
        for entry in self.entries.values() {
            let (_, length, prepare, _) = self
                .read_record(entry.position, self.state.length, &mut reader)
                .await?;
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
        self.validate_truncation(from_op)?;
        let max_through = from_op.saturating_sub(1);
        if from_op > self.state.head {
            if self.sparse {
                let mut updated = self.state;
                updated.downgrade_sparse_certificate_to_prefix(max_through);
                self.publish_certificate_update(&updated).await?;
            }
            return Ok(());
        }
        self.state.downgrade_certificate_to_prefix(max_through);
        self.drop_tail(from_op).await
    }

    /// [`Self::truncate_from`] at recovery, for a tail no acknowledgment
    /// covered. What stays is a prefix of the history a full certificate
    /// already vouches for, so a full certificate stays too, while a prefix
    /// certificate is capped at `from_op - 1` so it never extends past the
    /// shortened log.
    ///
    /// # Errors
    /// Returns an error on I/O failure, invalid history, or a poisoned journal.
    pub async fn discard_unacknowledged_tail(&mut self, from_op: u64) -> io::Result<()> {
        self.ensure_healthy()?;
        self.validate_truncation(from_op)?;
        let max_through = from_op.saturating_sub(1);
        if from_op > self.state.head {
            let mut updated = self.state;
            updated.cap_prefix_certificate(max_through);
            self.publish_certificate_update(&updated).await?;
            return Ok(());
        }
        self.state.cap_prefix_certificate(max_through);
        self.drop_tail(from_op).await
    }

    async fn publish_certificate_update(&mut self, updated: &JournalState) -> io::Result<()> {
        if updated.log_view_certificate == self.state.log_view_certificate {
            return Ok(());
        }
        self.poisoned = true;
        self.sync_unpublished_records().await?;
        self.publish(updated).await?;
        self.state = *updated;
        self.durable_head = updated.head;
        self.retain_active_segment_file();
        self.poisoned = false;
        Ok(())
    }

    fn validate_truncation(&self, from_op: u64) -> io::Result<()> {
        if from_op <= self.state.checkpoint {
            return Err(invalid("cannot truncate checkpointed partition operations"));
        }
        if from_op <= self.state.seal_commit_op {
            return Err(invalid(
                "cannot truncate operations committed for a segment seal",
            ));
        }
        Ok(())
    }

    async fn drop_tail(&mut self, from_op: u64) -> io::Result<()> {
        // The rewrite reads every record it keeps, and only the newest stayed
        // cached after their write-back.
        let kept = self
            .entries
            .range(from_op..)
            .next()
            .map_or(self.state.length, |(_, entry)| entry.position);
        self.file.read_ahead(0..kept);
        let dropped_segments = self
            .entries
            .range(from_op..)
            .filter_map(|(_, entry)| {
                entry
                    .reference
                    .map(|reference| reference.start_offset)
                    .or(entry.next_offset)
            })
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
                let file = if path.extension().is_some_and(|ext| ext == "log") {
                    self.storage.open_data(path, OpenMode::Read).await
                } else {
                    self.storage.open(path, OpenMode::Read).await
                }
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
        self.state.clear_certificate();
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
        self.state.clear_certificate();
        self.rewrite(
            header.op,
            header.checksum,
            Some(0),
            Some((prepare, header.operation, None)),
        )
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
                    != prepare_body_checksum(
                        header.operation,
                        header.client,
                        prepare.as_slice(),
                        header.size,
                    ))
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
        self.sync_unpublished_records().await?;
        let state = self.state;
        self.publish(&state).await?;
        self.durable_head = self.state.head;
        self.retain_active_segment_file();
        self.poisoned = false;
        Ok(())
    }

    async fn sync_unpublished_records(&mut self) -> io::Result<()> {
        if self.durable_head != self.state.head {
            let (bodies, records) =
                futures::future::join(self.segment_barrier(), self.file.sync()).await;
            bodies?;
            records?;
            self.segment_files_dirty = false;
            self.segment_links_dirty = false;
        }
        Ok(())
    }

    /// The uncheckpointed op that replay must keep committed for a segment seal.
    pub const fn seal_commit_op(&self) -> u64 {
        self.state.seal_commit_op
    }

    /// Before an irreversible seal, remember a quorum-committed prefix that
    /// replay still needs. The caller must have made any intervening commands
    /// durable in the other WAL. Prepare headers cannot reconstruct a commit
    /// learned from a heartbeat, so both fallback slots must carry it.
    ///
    /// # Errors
    /// Returns an error if the op is missing or publication fails.
    pub async fn protect_seal_commit(&mut self, through_op: u64) -> io::Result<()> {
        self.ensure_healthy()?;
        if through_op <= self.state.checkpoint.max(self.state.seal_commit_op) {
            return Ok(());
        }
        if self.state.segment_storage.is_none() || !self.entries.contains_key(&through_op) {
            return Err(invalid("segment seal commit is absent from the data WAL"));
        }
        self.poisoned = true;
        self.replace_frontier(&JournalState {
            seal_commit_op: through_op,
            ..self.state
        })
        .await?;
        self.poisoned = false;
        Ok(())
    }

    async fn replace_frontier(&mut self, state: &JournalState) -> io::Result<()> {
        self.sync_unpublished_records().await?;
        self.install_replacement_frontier(state).await?;
        self.state = *state;
        self.durable_head = state.head;
        self.retain_active_segment_file();
        Ok(())
    }

    async fn install_replacement_frontier(&mut self, state: &JournalState) -> io::Result<()> {
        let path = self.directory.join(FRONTIER_FILE_NAME);
        self.frontier_sequence = Self::install_frontier(
            &self.storage,
            &self.directory,
            &path,
            state,
            self.frontier_sequence,
        )
        .await?;
        self.frontier = self.storage.open(&path, OpenMode::ReadWrite).await?;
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

    async fn append_batch_inner(
        &mut self,
        prepares: &[Frozen<4096>],
        references: Option<&[Option<SegmentReference>]>,
    ) -> io::Result<()> {
        self.ensure_healthy()?;
        self.recovered_prepares.clear();
        let (state, retained_bytes, records) = self.plan_append(prepares, references)?;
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
        if let Some(segments) = state.segment_storage {
            let reopened = records.iter().any(|(_, record, _)| {
                record.reference.is_some_and(|reference| {
                    Some(reference.start_offset) == self.truncated_tail_name
                })
            });
            self.unlink_passed_tail_name(segments.tail.position.next_offset, reopened)
                .await?;
        }
        self.write_segment_bodies(prepares, &records, state.segment_storage)
            .await?;
        self.retain_segment_inodes(&records).await?;
        let _charge = DISK_USAGE.charge(extent.as_slice().len() as u64);
        self.file.write_aligned(self.state.length, extent).await?;
        for (op, record, _) in records {
            let _: Option<StoredPrepare> = self.entries.insert(op, record);
        }
        self.state = state;
        self.retained_bytes = retained_bytes;
        self.poisoned = false;
        Ok(())
    }

    /// Check `prepares` against the history and lay out their records past
    /// the current tail, without changing the journal. Prepares it already
    /// holds are skipped. Returns the state and retained bytes after the
    /// append, and each new record with its op and the index of its prepare.
    fn plan_append(
        &self,
        prepares: &[Frozen<4096>],
        references: Option<&[Option<SegmentReference>]>,
    ) -> io::Result<(JournalState, u64, Vec<AppendRecord>)> {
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
                    operation: header.operation,
                    checksum: header.checksum,
                    reference,
                    next_offset,
                    segment_first_timestamp: state.tail_first_timestamp(reference),
                    retained_bytes: body_bytes,
                    gap_start: segments::prepare_gap_start(prepare.as_slice()),
                    placed: segments::is_placed(prepare.as_slice()),
                },
                index,
            ));
            let previous_head = state.head;
            state.length += length as u64;
            retained_bytes += body_bytes;
            state.head = header.op;
            state.head_checksum = header.checksum;
            state.segment_references |= reference.is_some();
            if state
                .certified_log_view()
                .is_some_and(|view| header.view > view)
            {
                state.downgrade_certificate_to_prefix(previous_head);
            }
            if !state.anchor_known {
                state.learn_anchor(header, adjacent)?;
            }
        }
        Ok((state, retained_bytes, records))
    }

    /// Start the write-back of appended records and bodies, for appends that no
    /// sync follows. One write-back runs at a time, so the file that started
    /// the last one goes second, or records that fill a step on every append
    /// would leave the bodies to the kernel.
    pub fn start_write_back(&mut self) {
        let started = if self.bodies_write_back_first {
            self.start_segment_write_back()
        } else {
            self.write_back.advance(&self.file, self.state.length)
        };
        if started {
            self.bodies_write_back_first = !self.bodies_write_back_first;
        } else if self.bodies_write_back_first {
            let _: bool = self.write_back.advance(&self.file, self.state.length);
        } else {
            let _: bool = self.start_segment_write_back();
        }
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
        let mut state = self.state;
        let mut replay_next_offset = state
            .segment_storage
            .map_or(0, |segments| segments.checkpoint.position.next_offset);
        if let Some(segments) = &mut state.segment_storage {
            // Rebuild the logical tail from the published checkpoint. The
            // frontier tail already includes the retained suffix, so replaying
            // a roll against it would allocate that boundary a second time.
            segments.tail = segments.checkpoint;
        }
        let mut position = 0;
        let mut previous = state.checkpoint;
        let mut checksum = state.checkpoint_checksum;
        let mut previous_segment = None;
        let mut reader = None;
        while position < state.length {
            let (header, length, prepare, reference) = self
                .read_record(position, state.length, &mut reader)
                .await?;
            let checkpoint_prepare = position == 0 && state.checkpoint_prepare;
            let (next_offset, segment_first_timestamp) =
                if let Some(segments) = &mut state.segment_storage {
                    if header.operation == Operation::RollSegment {
                        if header.op > state.checkpoint {
                            segments.reserve_roll_at(replay_next_offset)?;
                            (Some(replay_next_offset), 0)
                        } else {
                            // A roll at the checkpoint is represented by its
                            // checkpoint cursor. Older control entries do not
                            // need a segment boundary when rebuilding the
                            // retained index.
                            (
                                (header.op == state.checkpoint)
                                    .then_some(segments.checkpoint.position.next_offset),
                                0,
                            )
                        }
                    } else if let Some(reference) = reference {
                        let next_offset = segments::batch_next_offset(prepare.as_slice())?;
                        let already_in_checkpoint = reference.start_offset
                            == segments.checkpoint.position.start_offset
                            && reference.position + reference.length
                                <= segments.checkpoint.position.length
                            && next_offset <= segments.checkpoint.position.next_offset;
                        if header.op > state.checkpoint && !already_in_checkpoint {
                            let (expected, _) = segments.reserve(&header, prepare.as_slice())?;
                            let expected = expected
                                .ok_or_else(|| invalid("message has no segment reference"))?;
                            if expected.start_offset != reference.start_offset
                                || expected.position != reference.position
                                || expected.length != reference.length
                            {
                                return Err(invalid(
                                    "recovered segment reference disagrees with the WAL tail",
                                ));
                            }
                            replay_next_offset = next_offset;
                        }
                        (
                            Some(next_offset),
                            segments.recovered_first_timestamp(
                                reference,
                                prepare.as_slice(),
                                checkpoint_prepare,
                                &mut previous_segment,
                            )?,
                        )
                    } else {
                        (None, 0)
                    }
                } else {
                    (None, 0)
                };
            let gap_start = segments::prepare_gap_start(prepare.as_slice());
            let placed = segments::is_placed(prepare.as_slice());
            self.recovered_prepares.push(prepare);
            self.verify_recovered_link(&header, checkpoint_prepare, &state, previous, checksum)?;
            let retained_bytes = record_length(header.size as usize)? as u64;
            self.retained_bytes += retained_bytes;
            let _: Option<StoredPrepare> = self.entries.insert(
                header.op,
                StoredPrepare {
                    position,
                    length,
                    operation: header.operation,
                    checksum: header.checksum,
                    reference,
                    next_offset,
                    segment_first_timestamp,
                    retained_bytes,
                    gap_start,
                    placed,
                },
            );
            previous = header.op;
            checksum = header.checksum;
            position += length as u64;
        }
        self.verify_published_prefix(&state, position, previous, checksum)?;
        self.recover_unpublished_tail(lost_publication, file_length, &mut reader)
            .await
    }

    fn verify_published_prefix(
        &self,
        state: &JournalState,
        length: u64,
        head: u64,
        checksum: u128,
    ) -> io::Result<()> {
        if length != state.length || head != state.head || checksum != state.head_checksum {
            return Err(invalid("partition WAL frontier disagrees with its data"));
        }
        if state.seal_commit_op != 0 && !self.entries.contains_key(&state.seal_commit_op) {
            return Err(invalid("segment seal commit is absent from the data WAL"));
        }
        Ok(())
    }

    /// Check that a record read back on open continues the chain. The
    /// checkpoint prepare must be the checkpoint, and any other record must
    /// follow `previous` and, when adjacent, name `checksum` as its parent.
    fn verify_recovered_link(
        &self,
        header: &PrepareHeader,
        checkpoint_prepare: bool,
        state: &JournalState,
        previous: u64,
        checksum: u128,
    ) -> io::Result<()> {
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
        Ok(())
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
        lost_publication: bool,
        file_length: u64,
        reader: &mut Option<SegmentReader<S::File>>,
    ) -> io::Result<()> {
        let mut previous = self.state.head;
        let mut checksum = self.state.head_checksum;
        // Bounded by the protocol, never by `capacity`: that budget is
        // configurable and only gates admission, so a lowered one must still
        // reopen the history it already accepted.
        if lost_publication && file_length > PARTITION_WAL_CAPACITY_MAX {
            return Err(invalid("partition WAL recovered tail exceeds its bounds"));
        }
        let mut limit = file_length.min(PARTITION_WAL_CAPACITY_MAX);
        if !lost_publication && self.file.is_direct() {
            limit -= limit % PARTITION_WAL_BLOCK_SIZE as u64;
        }
        let mut position = self.state.length;
        let discarded = loop {
            if position >= limit {
                break (position < file_length).then(|| "partial or excess WAL record".to_owned());
            }
            let (prepare, entry, mut state) = match self
                .verify_tail_record(position, limit, previous, checksum, reader)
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
                .certified_log_view()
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
                state.downgrade_certificate_to_prefix(previous);
            }
            self.retained_bytes += entry.retained_bytes;
            self.recovered_prepares.push(prepare);
            let _: Option<StoredPrepare> = self.entries.insert(header.op, entry);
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
                discarded_bytes = file_length - position,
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
        reader: &mut Option<SegmentReader<S::File>>,
    ) -> io::Result<(Message<PrepareHeader>, StoredPrepare, JournalState)> {
        let (header, length, prepare, reference) =
            self.read_record(position, limit, reader).await?;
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
            operation: header.operation,
            checksum: header.checksum,
            reference,
            next_offset,
            segment_first_timestamp: state.tail_first_timestamp(reference),
            retained_bytes,
            gap_start: segments::prepare_gap_start(prepare.as_slice()),
            placed: segments::is_placed(prepare.as_slice()),
        };
        Ok((prepare, entry, state))
    }

    async fn repair_frontier(
        &mut self,
        path: &Path,
        verified: &JournalState,
        lost_publication: bool,
        legacy_slot: bool,
    ) -> io::Result<()> {
        self.discover_obsolete().await?;
        if legacy_slot || !self.obsolete.is_empty() {
            // A process restart can see a clean, unwritten frontier after
            // failed writeback. Replace both slots before unlinking the
            // generation still named on disk.
            self.frontier_sequence = Self::install_frontier(
                &self.storage,
                &self.directory,
                path,
                verified,
                self.frontier_sequence,
            )
            .await?;
            self.frontier = self.storage.open(path, OpenMode::ReadWrite).await?;
            self.cleanup_obsolete().await;
        } else {
            if verified.seal_commit_op != 0
                || (verified.head > verified.checkpoint
                    && verified.segment_storage.is_some_and(|segments| {
                        let position = segments.checkpoint.position;
                        position.start_offset != 0 && position.length == 0
                    }))
            {
                // A process restart may see a slot-file rename before it is
                // durable. Secure the file before trusting the pin or commit.
                self.storage.sync_directory(&self.directory).await?;
            }
            if lost_publication {
                // Repair the damaged slot so a later short tail can be discarded.
                self.publish(verified).await?;
            }
        }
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
                    .open_data(&directory.join(&entry.name), OpenMode::Read)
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
        reader: &mut Option<SegmentReader<S::File>>,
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
            let key = (reference.generation, reference.start_offset);
            let segment = match reader {
                Some(current) if current.key == key => current,
                _ => {
                    let file = self
                        .storage
                        .open_data(&reference.path(&self.directory), OpenMode::Read)
                        .await?;
                    reader.insert(SegmentReader::new(key, file))
                }
            };
            buffer = segment.read_body(reference.position, header).await?;
        } else if self.file.is_direct() && frame_length > DIRECT_BYTES_PER_TURN {
            for start in (0..frame_length).step_by(DIRECT_BYTES_PER_TURN) {
                if start != 0 {
                    yield_direct_io().await;
                }
                let end = (start + DIRECT_BYTES_PER_TURN).min(frame_length);
                buffer
                    .as_mut_slice()
                    .copy_within(RECORD_PREFIX + start..RECORD_PREFIX + end, start);
            }
            buffer.truncate(frame_length);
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
                        != direct::body_checksum(
                            &header,
                            message.as_slice(),
                            self.file.is_direct(),
                        )
                        .await))
        {
            return Err(invalid("referenced segment prepare checksum mismatch"));
        }
        if reference.is_some() && header.operation == Operation::SendMessages {
            // The prepare binds the stored message checksums. Verify their
            // payloads and the stamped fields before replay can trust them.
            if segments::is_placed(message.as_slice()) {
                let _: BatchHeader = segments::decode_batch(message.as_slice())?;
            } else {
                direct::verify_messages(message.as_slice(), self.file.is_direct()).await?;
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
        if prefix.as_slice().len() != PARTITION_WAL_BLOCK_SIZE {
            return Err(io::ErrorKind::UnexpectedEof.into());
        }
        let (frame_length, length) = record_lengths(prefix.as_slice())?;
        if position
            .checked_add(length as u64)
            .is_none_or(|end| end > limit)
        {
            return Err(invalid("partition WAL record crosses durable frontier"));
        }
        let mut buffer = if length == PARTITION_WAL_BLOCK_SIZE {
            prefix
        } else if self.file.is_direct() {
            let mut bytes = Owned::with_capacity(length);
            bytes.extend_from_slice(prefix.as_slice());
            read_direct_tail(
                &self.file,
                position + PARTITION_WAL_BLOCK_SIZE as u64,
                bytes,
                length,
            )
            .await?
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
        let reference = self
            .verify_record(position, buffer.as_mut_slice(), frame_length)
            .await?;
        Ok((buffer, frame_length, reference))
    }

    async fn verify_record(
        &self,
        position: u64,
        bytes: &mut [u8],
        frame_length: usize,
    ) -> io::Result<Option<SegmentReference>> {
        let stored_hash = u64::from_le_bytes(
            bytes[16..24]
                .try_into()
                .map_err(|_| invalid("invalid WAL checksum"))?,
        );
        bytes[16..24].fill(0);
        if direct::checksum(
            &bytes[..RECORD_PREFIX + frame_length],
            self.file.is_direct(),
        )
        .await
            != stored_hash
        {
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
        if kind != INLINE_RECORD && kind != SEGMENT_RECORD {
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
            // The surviving frontier can predate the first reference in the tail.
            if position < self.state.length && !self.state.segment_references {
                return Err(invalid(
                    "partition WAL frontier forbids segment references in the published prefix",
                ));
            }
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
        Ok(reference)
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
    async fn publish(&mut self, state: &JournalState) -> io::Result<()> {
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

    async fn rewrite(
        &mut self,
        checkpoint: u64,
        checksum: u128,
        truncate: Option<u64>,
        checkpoint_prepare: Option<(Frozen<4096>, Operation, Option<SegmentReference>)>,
    ) -> io::Result<()> {
        // A failed publication can leave a newer frontier visible on disk.
        // Poison until reopen instead of overwriting that possibly durable state.
        self.poisoned = true;
        // The outgoing generation, through the handle that wrote it. A torn
        // publication leaves the older slot naming this generation, and recovery
        // then walks its tail. An unsynced record there is indistinguishable
        // from damage, which would refuse an otherwise sound history. Before the
        // reads below, so a failed write-back whose pages left the cache fails
        // with its own error, not as a record that does not verify.
        self.file.sync().await?;
        let generation = self
            .state
            .generation
            .checked_add(1)
            .ok_or_else(|| invalid("WAL generation exhausted"))?;
        let path = data_path(&self.directory, generation);
        // A failed boot unlink may still name the generation this rewrite
        // adopts. It must no longer be eligible for deferred reclamation.
        self.obsolete.retain(|queued| queued != &path);
        let mut file = self.storage.open_data(&path, OpenMode::Create).await?;
        let mut entries = BTreeMap::new();
        let mut state = self
            .rewritten_state(generation, checkpoint, checksum)
            .await?;
        // An install replaces the materialized chain as well as its WAL.
        // The seal proof only protects the old chain, including when the
        // replacement is an older cut allowed by storage recovery.
        if truncate == Some(0) || state.seal_commit_op <= checkpoint {
            state.seal_commit_op = 0;
        }
        if let Some(checkpoint_prepare) = checkpoint_prepare {
            Self::write_checkpoint_record(
                &mut file,
                &mut entries,
                &mut state,
                generation,
                checkpoint,
                checksum,
                checkpoint_prepare,
            )
            .await?;
        }
        // Only the kept entries, from the checkpoint up to any truncation.
        // Copying every entry cost the shard thread time proportional to the
        // whole WAL.
        let previous_entries: Vec<_> = self
            .entries
            .range(checkpoint..)
            .map(|(&op, &entry)| (op, entry))
            .take_while(|&(op, _)| truncate.is_none_or(|from| op < from))
            .collect();
        let mut remaining = previous_entries.as_slice();
        while let Some((_, first)) = remaining.first() {
            let mut size = first.length;
            let mut count = 1;
            for (_, entry) in &remaining[1..] {
                if size + entry.length > REWRITE_EXTENT_BYTES
                    || entry.position != first.position + size as u64
                {
                    break;
                }
                size += entry.length;
                count += 1;
            }
            let (extent, rest) = remaining.split_at(count);
            if first
                .position
                .checked_add(size as u64)
                .is_none_or(|end| end > self.state.length)
            {
                return Err(invalid("partition WAL record crosses durable frontier"));
            }
            let mut source = self.file.read_aligned(first.position, size).await?;
            if source.as_slice().len() != size {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            let start = state.length;
            let encoded = self
                .rewrite_extent(source.as_mut_slice(), extent, &mut state, &mut entries)
                .await?;
            drop(source);
            let _charge = DISK_USAGE.charge(state.length - start);
            file.write_aligned(start, encoded).await?;
            remaining = rest;
        }
        let (bodies, records) = futures::future::join(self.sync_segment_files(), file.sync()).await;
        bodies?;
        records?;
        self.storage.sync_directory(&self.directory).await?;
        if self.state.seal_commit_op != 0 && state.seal_commit_op == 0 {
            // An older executable treats an intact v5 slot as damage. Do
            // not expose a mixed pair that would make it scan a torn tail.
            self.install_replacement_frontier(&state).await?;
        } else {
            self.publish(&state).await?;
        }
        let obsolete = self.adopt_rewrite(file, &state, entries);
        self.poisoned = false;
        self.obsolete.push_back(obsolete);
        Ok(())
    }

    /// State of the empty generation a rewrite starts, with its checkpoint at
    /// `checkpoint` and the segment cursor rewound to that checkpoint.
    async fn rewritten_state(
        &mut self,
        generation: u64,
        checkpoint: u64,
        checksum: u128,
    ) -> io::Result<JournalState> {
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
                if segments.checkpoint.generation == segments.next_generation {
                    segments.next_generation = segments
                        .next_generation
                        .checked_add(1)
                        .ok_or_else(|| invalid("segment generation exhausted"))?;
                    self.retain_empty_roll_checkpoint(segments.checkpoint)
                        .await?;
                }
            }
            // Rebuild the retained suffix from the checkpoint cursor. Using
            // the pre-truncate tail here and replaying the same rolls again
            // allocates a fresh segment for an already-applied boundary.
            segments.tail = segments.checkpoint;
        }
        Ok(state)
    }

    /// Write the checkpoint prepare as the first record of the generation a
    /// rewrite builds, and index it.
    async fn write_checkpoint_record(
        file: &mut S::File,
        entries: &mut BTreeMap<u64, StoredPrepare>,
        state: &mut JournalState,
        generation: u64,
        checkpoint: u64,
        checksum: u128,
        (prepare, operation, reference): (Frozen<4096>, Operation, Option<SegmentReference>),
    ) -> io::Result<()> {
        let padded_length =
            record_length(reference.map_or(prepare.len(), |_| REFERENCED_PREPARE_BYTES))?;
        let mut encoded = Owned::zeroed(padded_length);
        encode_record_into(
            prepare.as_slice(),
            reference,
            generation,
            encoded.as_mut_slice(),
        )?;
        let length = encoded.as_slice().len();
        let _charge = DISK_USAGE.charge(length as u64);
        file.write_aligned(0, encoded).await?;
        let _: Option<StoredPrepare> = entries.insert(
            checkpoint,
            StoredPrepare {
                position: 0,
                length,
                operation,
                checksum,
                reference,
                next_offset: None,
                segment_first_timestamp: state
                    .segment_storage
                    .zip(reference)
                    .and_then(|(segments, reference)| segments.cursor_first_timestamp(reference))
                    .unwrap_or(0),
                retained_bytes: record_length(prepare.len())? as u64,
                gap_start: segments::prepare_gap_start(prepare.as_slice()),
                placed: segments::is_placed(prepare.as_slice()),
            },
        );
        state.length = length as u64;
        state.checkpoint_prepare = true;
        Ok(())
    }

    /// Move the inline body of a kept message prepare into owned segment
    /// storage, or advance the segment cursor over a roll or a body already
    /// there. Returns whether the record now references a new segment body.
    async fn migrate_rewritten_body(
        &mut self,
        segments: &mut SegmentState,
        payload: &[u8],
        entry: &StoredPrepare,
        next_offset: &mut Option<u64>,
        reference: &mut Option<SegmentReference>,
    ) -> io::Result<bool> {
        let mut converted = false;
        let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
            &payload[..size_of::<PrepareHeader>()],
        )
        .map_err(|_| invalid("invalid prepare during segment migration"))?;
        if header.operation == Operation::RollSegment {
            let roll_next_offset = next_offset.unwrap_or(segments.tail.position.next_offset);
            segments.reserve_roll_at(roll_next_offset)?;
            if reference.is_some() {
                return Err(invalid("roll operation has a segment body"));
            }
            *next_offset = Some(roll_next_offset);
        } else if header.operation == Operation::SendMessages {
            if let Some(existing) = *reference {
                // Legacy referenced records predate owned-segment
                // offsets. The installed checkpoint already anchors
                // the physical tail; leave those bodies in place and
                // only advance it for newly migrated inline records.
                if let Some(next_offset) = *next_offset {
                    segments.replay_reference(
                        existing,
                        next_offset,
                        entry.segment_first_timestamp,
                        entry.gap_start.is_some(),
                        entry.placed,
                    )?;
                }
            } else if segments::decode_batch(payload)?.base_offset
                >= segments.tail.position.next_offset
            {
                let (expected, expected_next_offset) = segments.reserve(header, payload)?;
                let expected =
                    expected.ok_or_else(|| invalid("message has no segment reference"))?;
                self.write_segment_body(expected, &Frozen::from(Owned::copy_from_slice(payload)))
                    .await?;
                *reference = Some(expected);
                converted = true;
                *next_offset = expected_next_offset;
            }
        }
        Ok(converted)
    }

    async fn rewrite_extent(
        &mut self,
        mut source: &mut [u8],
        records: &[(u64, StoredPrepare)],
        state: &mut JournalState,
        entries: &mut BTreeMap<u64, StoredPrepare>,
    ) -> io::Result<Owned<4096>> {
        let mut encoded = Owned::with_capacity(0);
        let mut written = 0;
        for &(op, mut entry) in records {
            let (record, rest) = source.split_at_mut(entry.length);
            source = rest;
            let (frame_length, length) = record_lengths(record)?;
            if length != entry.length {
                return Err(invalid(
                    "partition WAL record length changed during rewrite",
                ));
            }
            let mut reference = self
                .verify_record(entry.position, record, frame_length)
                .await?;
            let payload = &record[RECORD_PREFIX..RECORD_PREFIX + frame_length];
            let mut next_offset = entry.next_offset;
            if op > state.checkpoint
                && let Some(segments) = &mut state.segment_storage
                && self
                    .migrate_rewritten_body(
                        segments,
                        payload,
                        &entry,
                        &mut next_offset,
                        &mut reference,
                    )
                    .await?
            {
                entry.length = record_length(REFERENCED_PREPARE_BYTES)?;
                entry.segment_first_timestamp = state.tail_first_timestamp(reference);
            }
            if written == 0 {
                // An oversized extent holds just one inline record. Migration
                // can shrink it to a single block before we allocate the output.
                encoded = Owned::zeroed(entry.length + source.len());
            }
            encode_record_into(
                payload,
                reference,
                state.generation,
                &mut encoded.as_mut_slice()[written..written + entry.length],
            )?;
            entry.position = state.length;
            entry.reference = reference;
            entry.next_offset = next_offset;
            let _: Option<StoredPrepare> = entries.insert(op, entry);
            written += entry.length;
            state.length += entry.length as u64;
            state.checkpoint_prepare |= op == state.checkpoint;
            state.head = op;
            state.head_checksum = entry.checksum;
        }
        encoded.truncate(written);
        Ok(encoded)
    }

    /// Swap in the generation a rewrite published, and queue the segment links
    /// it no longer retains for removal. Returns the replaced data file.
    fn adopt_rewrite(
        &mut self,
        file: S::File,
        state: &JournalState,
        entries: BTreeMap<u64, StoredPrepare>,
    ) -> PathBuf {
        let obsolete = data_path(&self.directory, self.state.generation);
        let retained = self.retained_segment_paths(&entries, state.segment_storage);
        self.obsolete.extend(
            self.retained_segment_paths(&self.entries, self.state.segment_storage)
                .into_iter()
                .filter(|old_path| !retained.contains(old_path)),
        );
        self.file = file;
        self.write_back = WalWriteBack::default();
        self.state = *state;
        self.durable_head = state.head;
        self.entries = entries;
        self.retained_bytes = self
            .entries
            .values()
            .map(|entry| entry.retained_bytes)
            .sum();
        self.retain_active_segment_file();
        obsolete
    }
}

impl<S: DurableStorage> DurableAppend for PartitionPrepareJournal<S> {
    async fn append(&mut self, prepare: Frozen<4096>) -> io::Result<()> {
        self.append_buffered(prepare).await?;
        self.sync().await
    }
}

impl JournalState {
    pub(super) const fn certified_log_view(&self) -> Option<u32> {
        match self.log_view_certificate {
            LogViewCertificate::Full(view) => Some(view),
            LogViewCertificate::None | LogViewCertificate::Prefix { .. } => None,
        }
    }

    const fn certified_prefix(&self) -> Option<(u32, u64)> {
        match self.log_view_certificate {
            LogViewCertificate::None => None,
            LogViewCertificate::Full(view) => Some((view, self.head)),
            LogViewCertificate::Prefix { view, through } => Some((view, through)),
        }
    }

    fn downgrade_certificate_to_prefix(&mut self, max_through: u64) {
        let (view, through) = match self.log_view_certificate {
            LogViewCertificate::None => return,
            LogViewCertificate::Full(view) => (view, self.head.min(max_through)),
            LogViewCertificate::Prefix { view, through } => (view, through.min(max_through)),
        };
        // A prefix through op 0 certifies no ops, so leave the WAL uncertified.
        self.log_view_certificate = if through == 0 {
            LogViewCertificate::None
        } else {
            LogViewCertificate::Prefix { view, through }
        };
    }

    /// Downgrade a sparse log whose own `head` lies below the merged truncation
    /// point: a full certificate covered ops in the sibling log up to
    /// `max_through`, so preserve `max_through` rather than collapsing to this
    /// log's lower head.
    fn downgrade_sparse_certificate_to_prefix(&mut self, max_through: u64) {
        let (view, through) = match self.log_view_certificate {
            LogViewCertificate::None => return,
            LogViewCertificate::Full(view) => (view, max_through),
            LogViewCertificate::Prefix { view, through } => (view, through.min(max_through)),
        };
        self.log_view_certificate = if through == 0 {
            LogViewCertificate::None
        } else {
            LogViewCertificate::Prefix { view, through }
        };
    }

    fn cap_prefix_certificate(&mut self, max_through: u64) {
        if let LogViewCertificate::Prefix { view, through } = self.log_view_certificate {
            let capped = through.min(max_through);
            self.log_view_certificate = if capped == 0 {
                LogViewCertificate::None
            } else {
                LogViewCertificate::Prefix {
                    view,
                    through: capped,
                }
            };
        }
    }

    pub(super) const fn clear_certificate(&mut self) {
        self.log_view_certificate = LogViewCertificate::None;
    }

    fn decode_certificate(bytes: &[u8]) -> io::Result<LogViewCertificate> {
        let certified_log_view = match bytes[98] {
            0 => None,
            1 => Some(u32::from_le_bytes(
                bytes[120..124]
                    .try_into()
                    .map_err(|_| invalid("invalid certified view"))?,
            )),
            _ => return Err(invalid("invalid certified view flag")),
        };
        if let Some(view) = certified_log_view {
            return Ok(LogViewCertificate::Full(view));
        }
        match bytes[CERTIFIED_PREFIX_FLAG_OFFSET] {
            0 => Ok(LogViewCertificate::None),
            1 => {
                let view = u32::from_le_bytes(
                    bytes[CERTIFIED_PREFIX_VIEW_OFFSET
                        ..CERTIFIED_PREFIX_VIEW_OFFSET + size_of::<u32>()]
                        .try_into()
                        .map_err(|_| invalid("invalid certified prefix view"))?,
                );
                let through = u64::from_le_bytes(
                    bytes[CERTIFIED_PREFIX_THROUGH_OFFSET
                        ..CERTIFIED_PREFIX_THROUGH_OFFSET + size_of::<u64>()]
                        .try_into()
                        .map_err(|_| invalid("invalid certified prefix through"))?,
                );
                Ok(LogViewCertificate::Prefix { view, through })
            }
            _ => Err(invalid("invalid certified prefix flag")),
        }
    }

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
    fn encode(&self, sequence: u64) -> Owned<4096> {
        let mut buffer = Owned::zeroed(PARTITION_WAL_BLOCK_SIZE);
        let bytes = buffer.as_mut_slice();
        bytes[FRONTIER_SEQUENCE_OFFSET..FRONTIER_SEQUENCE_OFFSET + size_of::<u64>()]
            .copy_from_slice(&sequence.to_le_bytes());
        let magic = if self.seal_commit_op == 0 {
            STATE_MAGIC
        } else {
            SEAL_COMMIT_STATE_MAGIC
        };
        bytes[..8].copy_from_slice(magic);
        bytes[SEGMENT_REFERENCES_FLAG] = u8::from(self.segment_references);
        for (offset, value) in [
            (16, self.group),
            (24, self.incarnation),
            (32, self.generation),
            (40, self.length),
            (48, self.checkpoint),
            (72, self.head),
            (SEAL_COMMIT_OP_OFFSET, self.seal_commit_op),
        ] {
            bytes[offset..offset + 8].copy_from_slice(&value.to_le_bytes());
        }
        bytes[56..72].copy_from_slice(&self.checkpoint_checksum.to_le_bytes());
        bytes[80..96].copy_from_slice(&self.head_checksum.to_le_bytes());
        bytes[96] = u8::from(self.anchor_known);
        bytes[97] = u8::from(self.checkpoint_prepare);
        bytes[98] = u8::from(self.certified_log_view().is_some());
        bytes[120..124].copy_from_slice(&self.certified_log_view().unwrap_or(0).to_le_bytes());
        if let LogViewCertificate::Prefix { view, through } = self.log_view_certificate {
            bytes[CERTIFIED_PREFIX_FLAG_OFFSET] = 1;
            bytes[CERTIFIED_PREFIX_VIEW_OFFSET..CERTIFIED_PREFIX_VIEW_OFFSET + size_of::<u32>()]
                .copy_from_slice(&view.to_le_bytes());
            bytes[CERTIFIED_PREFIX_THROUGH_OFFSET
                ..CERTIFIED_PREFIX_THROUGH_OFFSET + size_of::<u64>()]
                .copy_from_slice(&through.to_le_bytes());
        }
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
            if segments.bodies == SegmentBodies::Either {
                segments.encode_shapes(&mut bytes[SEGMENT_SHAPE_OFFSET..RESERVED_SEGMENT_OFFSET]);
            }
            let reserved = segments
                .reserved_generation
                .map_or(0, |generation| generation + 1);
            bytes[RESERVED_SEGMENT_OFFSET..RESERVED_SEGMENT_OFFSET + size_of::<u64>()]
                .copy_from_slice(&reserved.to_le_bytes());
        }
        // Repeat the format tag inside the existing checksum range.
        bytes.copy_within(..8, SEALED_STATE_MAGIC_OFFSET);
        let checksum = XxHash3_64::oneshot(&bytes[16..]);
        bytes[8..16].copy_from_slice(&checksum.to_le_bytes());
        buffer
    }

    fn decode(bytes: &[u8]) -> io::Result<(Self, u64)> {
        if bytes.len() != PARTITION_WAL_BLOCK_SIZE {
            return Err(invalid("unknown partition WAL frontier format"));
        }
        let seal_commit = match &bytes[..8] {
            magic if magic == STATE_MAGIC => false,
            magic if magic == SEAL_COMMIT_STATE_MAGIC => true,
            _ => return Err(invalid("unknown partition WAL frontier format")),
        };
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
        let reserved_generation = read_u64(RESERVED_SEGMENT_OFFSET)?.checked_sub(1);
        let log_view_certificate = Self::decode_certificate(bytes)?;
        let state = Self {
            segment_references,
            segment_storage: Self::decode_segments(bytes, segment_references, reserved_generation)?,
            group: read_u64(16)?,
            incarnation: read_u64(24)?,
            generation: read_u64(32)?,
            length: read_u64(40)?,
            checkpoint: read_u64(48)?,
            head: read_u64(72)?,
            seal_commit_op: if seal_commit {
                read_u64(SEAL_COMMIT_OP_OFFSET)?
            } else {
                0
            },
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
            log_view_certificate,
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
            || (seal_commit
                && (state.segment_storage.is_none()
                    || state.seal_commit_op <= state.checkpoint
                    || state.seal_commit_op > state.head))
            || (!state.anchor_known && state.head != state.checkpoint)
            || (state.checkpoint_prepare
                && (state.checkpoint == 0 || state.length == 0 || !state.anchor_known))
        {
            return Err(invalid("invalid partition WAL frontier bounds"));
        }
        Ok((state, read_u64(FRONTIER_SEQUENCE_OFFSET)?))
    }

    fn decode_segments(
        bytes: &[u8],
        segment_references: bool,
        reserved_generation: Option<u64>,
    ) -> io::Result<Option<SegmentState>> {
        let (bodies, aged) = match bytes[segments::SEGMENT_STATE_FLAG] {
            segments::SEGMENTS_ABSENT => return Ok(None),
            segments::SEGMENTS_BY_SIZE => (SegmentBodies::Whole, false),
            segments::SEGMENTS_BY_SIZE_AND_AGE => (SegmentBodies::Whole, true),
            segments::PLACED_SEGMENTS_BY_SIZE => (SegmentBodies::Placed, false),
            segments::PLACED_SEGMENTS_BY_SIZE_AND_AGE => (SegmentBodies::Placed, true),
            segments::EITHER_SEGMENTS_BY_SIZE => (SegmentBodies::Either, false),
            segments::EITHER_SEGMENTS_BY_SIZE_AND_AGE => (SegmentBodies::Either, true),
            _ => return Err(invalid("invalid segment storage flag")),
        };
        if !segment_references {
            return Err(invalid("invalid segment storage flag"));
        }
        let segment_state = &bytes[segments::SEGMENT_STATE_OFFSET
            ..segments::SEGMENT_STATE_OFFSET + segments::SEGMENT_STATE_BYTES];
        let age = aged.then_some(
            &bytes[SEGMENT_AGE_OFFSET..SEGMENT_AGE_OFFSET + segments::SEGMENT_AGE_BYTES],
        );
        let shapes = &bytes[SEGMENT_SHAPE_OFFSET..RESERVED_SEGMENT_OFFSET];
        SegmentState::decode(segment_state, age, bodies, shapes, reserved_generation).map(Some)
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

fn record_lengths(prefix: &[u8]) -> io::Result<(usize, usize)> {
    let frame_length = u32::from_le_bytes(
        prefix[..4]
            .try_into()
            .map_err(|_| invalid("invalid WAL prefix"))?,
    ) as usize;
    let length = record_length(frame_length)
        .map_err(|_| invalid("partition WAL record length is out of range"))?;
    Ok((frame_length, length))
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
        for (field, chunk) in fields
            .iter_mut()
            .zip(bytes.as_chunks::<{ size_of::<u64>() }>().0)
        {
            *field = u64::from_le_bytes(*chunk);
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
    // Thousands of entries name a few segments. A path per entry made every
    // checkpoint format and sort them all on the shard thread.
    let keys: BTreeSet<_> = entries
        .values()
        .filter_map(|entry| entry.reference)
        .map(|reference| (reference.generation, reference.start_offset))
        .collect();
    keys.into_iter()
        .map(|(generation, start_offset)| segment_path(directory, generation, start_offset))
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
mod tests;
