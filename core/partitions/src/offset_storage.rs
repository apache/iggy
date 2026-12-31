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

//! Store consumer bookmarks.
//!
//! A bookmark records the last consumed offset. Recovery uses it to restore
//! progress.
//!
//! Functions ending in `_with_storage` share the persistence sequence between
//! real disk and simulated storage. File sync makes record contents durable;
//! directory sync makes creation, replacement, or deletion durable. Offset callers
//! own that directory sync.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, HashMap};
use std::io;
use std::path::{Path, PathBuf};
use std::rc::{Rc, Weak};
use std::sync::LazyLock;
use std::sync::atomic::{AtomicUsize, Ordering};

use compio::fs::File;
use compio::io::{AsyncReadAt, AsyncWriteAtExt};
use iggy_common::{IggyError, calculate_checksum};
use journal::durable_storage::{DiskStorage, DurableFile, DurableStorage, OpenMode};
#[cfg(unix)]
use nix::sys::resource::{Resource, getrlimit};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::{DISK_USAGE, DiskCharge};

use crate::{LinkGeneration, WalFile, WalStorage};

const OFFSET_SIZE: usize = core::mem::size_of::<u64>();
const CHECKSUM_SIZE: usize = core::mem::size_of::<u64>();
/// The owner generation of a store, which a record held before it held the
/// pair of a [`LinkGeneration`].
const OWNER_GENERATION_SIZE: usize = core::mem::size_of::<u64>();

/// Bytes a consumer-offset file holds: the offset, then a checksum over it.
///
/// The offset is a consumer cursor reloaded unchanged on every restart, so a
/// flipped bit silently rewinds the consumer into redelivery or skips it forward.
pub const OFFSET_RECORD_SIZE: usize = OFFSET_SIZE + CHECKSUM_SIZE;

/// Bytes a consumer-offset file holds with a link generation: the offset
/// record, the revision and the view of the generation, then a checksum over
/// all of them.
pub const GENERATION_OFFSET_RECORD_SIZE: usize =
    OFFSET_RECORD_SIZE + LinkGeneration::ENCODED_SIZE + CHECKSUM_SIZE;

/// Disk space an offset file's first record allocates: one block on ext4 and
/// xfs defaults. The next disk usage sample corrects other block sizes.
const OFFSET_FILE_BLOCK_BYTES: u64 = 4096;

/// Sibling name an atomic offset replacement writes before its rename lands.
pub(crate) const OFFSET_REPLACEMENT_SUFFIX: &str = ".tmp";

#[cfg(unix)]
const OFFSET_FILES_TOTAL_MAX: usize = 1024;
const OFFSET_FILES_PER_PARTITION_MAX: usize = 64;
#[cfg(unix)]
const OFFSET_FILE_LIMIT_DIVISOR: u64 = 4;

static RETAINED_OFFSET_FILES: AtomicUsize = AtomicUsize::new(0);
static OFFSET_FILE_LIMIT: LazyLock<usize> = LazyLock::new(|| {
    #[cfg(unix)]
    let limit = getrlimit(Resource::RLIMIT_NOFILE).map_or(0, |(soft, _)| {
        usize::try_from(soft / OFFSET_FILE_LIMIT_DIVISOR)
            .unwrap_or(OFFSET_FILES_TOTAL_MAX)
            .min(OFFSET_FILES_TOTAL_MAX)
    });
    #[cfg(not(unix))]
    let limit = 0;
    limit
});

/// The permit follows the descriptor through checkout and checkpoint sync.
pub struct RetainedOffsetFile<F> {
    pub(crate) file: F,
    permit: Rc<OffsetFilePermit>,
}

pub(crate) struct OffsetFilePermit {
    partition_count: Rc<Cell<usize>>,
    valid: Cell<bool>,
}

enum OffsetFileEntry<F> {
    Cached(RetainedOffsetFile<F>),
    CheckedOut(Weak<OffsetFilePermit>),
}

/// One cache owner per partition. Invalidation also marks checked-out writers,
/// so returning a completed write cannot cache an obsolete inode.
pub(crate) struct RetainedOffsetFiles<F> {
    files: RefCell<HashMap<String, OffsetFileEntry<F>>>,
    retired: RefCell<Vec<RetainedOffsetFile<F>>>,
    count: Rc<Cell<usize>>,
}

impl<F> Default for RetainedOffsetFiles<F> {
    fn default() -> Self {
        Self {
            files: RefCell::new(HashMap::new()),
            retired: RefCell::new(Vec::new()),
            count: Rc::new(Cell::new(0)),
        }
    }
}

impl<F> RetainedOffsetFiles<F> {
    pub(crate) fn take(&self, path: &str) -> Option<RetainedOffsetFile<F>> {
        let mut files = self.files.borrow_mut();
        let entry = files.get_mut(path)?;
        let OffsetFileEntry::Cached(cached) = entry else {
            return None;
        };
        let placeholder = OffsetFileEntry::CheckedOut(Rc::downgrade(&cached.permit));
        match std::mem::replace(entry, placeholder) {
            OffsetFileEntry::Cached(retained) => Some(retained),
            OffsetFileEntry::CheckedOut(_) => unreachable!("checked cached entry"),
        }
    }

    pub(crate) fn checkout(&self, path: &str) -> Option<(Option<F>, Rc<OffsetFilePermit>)> {
        if let Some(retained) = self.take(path) {
            return Some((Some(retained.file), retained.permit));
        }
        if self.files.borrow().get(path).is_some_and(|entry| {
            matches!(entry, OffsetFileEntry::CheckedOut(permit) if permit.strong_count() != 0)
        }) {
            return None;
        }
        self.reserve(path).map(|permit| (None, permit))
    }

    pub(crate) fn reserve(&self, path: &str) -> Option<Rc<OffsetFilePermit>> {
        if self.count.get() >= OFFSET_FILES_PER_PARTITION_MAX {
            return None;
        }
        let acquired = OffsetFilePermit::acquire(Rc::clone(&self.count))?;
        self.retire(path);
        let mut files = self.files.borrow_mut();
        files.retain(|_, entry| {
            !matches!(entry, OffsetFileEntry::CheckedOut(permit) if permit.strong_count() == 0)
        });
        let _: Option<OffsetFileEntry<F>> = files.insert(
            path.to_owned(),
            OffsetFileEntry::CheckedOut(Rc::downgrade(&acquired)),
        );
        Some(acquired)
    }

    pub(crate) fn put(&self, path: &str, file: F, checkout_permit: Rc<OffsetFilePermit>) {
        let retained = RetainedOffsetFile {
            file,
            permit: checkout_permit,
        };
        if retained.permit.valid.get() {
            let mut files = self.files.borrow_mut();
            if let Some(entry) = files.get_mut(path)
                && matches!(entry, OffsetFileEntry::CheckedOut(permit) if permit.as_ptr() == Rc::as_ptr(&retained.permit))
            {
                *entry = OffsetFileEntry::Cached(retained);
                return;
            }
        }
        self.retired.borrow_mut().push(retained);
    }

    pub(crate) fn retire(&self, path: &str) {
        let entry = self.files.borrow_mut().remove(path);
        if let Some(entry) = entry {
            self.retire_entry(entry);
        }
    }

    pub(crate) fn retire_all(&self) {
        for (_, entry) in self.files.borrow_mut().drain() {
            self.retire_entry(entry);
        }
    }

    pub(crate) fn clear(&self) {
        self.retire_all();
        self.discard_retired();
    }

    pub(crate) fn discard_retired(&self) {
        self.retired.borrow_mut().clear();
    }

    pub(crate) fn take_checkpoint(&self) -> (Vec<RetainedOffsetFile<F>>, BTreeSet<PathBuf>) {
        let paths = self
            .files
            .borrow()
            .iter()
            .filter(|(_, entry)| matches!(entry, OffsetFileEntry::Cached(_)))
            .map(|(path, _)| PathBuf::from(path))
            .collect();
        self.retire_all();
        (std::mem::take(&mut *self.retired.borrow_mut()), paths)
    }

    fn retire_entry(&self, entry: OffsetFileEntry<F>) {
        match entry {
            OffsetFileEntry::Cached(retained) => {
                retained.permit.valid.set(false);
                self.retired.borrow_mut().push(retained);
            }
            OffsetFileEntry::CheckedOut(permit) => {
                if let Some(permit) = permit.upgrade() {
                    permit.valid.set(false);
                }
            }
        }
    }
}

impl OffsetFilePermit {
    fn acquire(partition_count: Rc<Cell<usize>>) -> Option<Rc<Self>> {
        let _: usize = RETAINED_OFFSET_FILES
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |count| {
                (count < *OFFSET_FILE_LIMIT).then_some(count + 1)
            })
            .ok()?;
        partition_count.set(partition_count.get() + 1);
        Some(Rc::new(Self {
            partition_count,
            valid: Cell::new(true),
        }))
    }
}

impl Drop for OffsetFilePermit {
    fn drop(&mut self) {
        self.partition_count
            .set(self.partition_count.get().wrapping_sub(1));
        let _: usize = RETAINED_OFFSET_FILES.fetch_sub(1, Ordering::Relaxed);
    }
}

/// What a consumer-offset file was found to hold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OffsetRecord {
    /// A usable offset. `checksummed` is false for a bare offset predating the
    /// checksum, read as-is and upgraded by the next write.
    Value {
        /// The offset the file holds.
        offset: u64,
        /// Whether a checksum stored beside the offset matched it.
        checksummed: bool,
    },
    /// Shorter than the value: a crash between the truncate and the write of an
    /// in-place update, the default path while `consumer_offset_persisted`
    /// is off.
    Torn,
    /// The checksum does not describe the value stored beside it.
    Corrupt {
        /// The offset the file holds.
        offset: u64,
        /// The checksum computed over the stored offset.
        expected: u64,
        /// The checksum stored in the file.
        found: u64,
    },
}

/// Encode a consumer offset for persistence.
#[must_use]
pub fn encode_offset_record(offset: u64) -> [u8; OFFSET_RECORD_SIZE] {
    let mut record = [0u8; OFFSET_RECORD_SIZE];
    record[..OFFSET_SIZE].copy_from_slice(&offset.to_le_bytes());
    let checksum = calculate_checksum(&record[..OFFSET_SIZE]);
    record[OFFSET_SIZE..].copy_from_slice(&checksum.to_le_bytes());
    record
}

/// Encode an external group's offset with the link generation that stored it.
///
/// Without a generation the record is the one [`encode_offset_record`]
/// writes. With one, the revision and the view of the generation, see
/// [`LinkGeneration::to_le_bytes`], and a checksum over the offset record and
/// the generation follow it.
#[must_use]
pub fn encode_offset_record_with_generation(
    offset: u64,
    generation: LinkGeneration,
) -> EncodedOffsetRecord {
    let mut bytes = [0u8; GENERATION_OFFSET_RECORD_SIZE];
    bytes[..OFFSET_RECORD_SIZE].copy_from_slice(&encode_offset_record(offset));
    if generation.is_none() {
        return EncodedOffsetRecord {
            bytes,
            len: OFFSET_RECORD_SIZE,
        };
    }
    let checksum_at = OFFSET_RECORD_SIZE + LinkGeneration::ENCODED_SIZE;
    bytes[OFFSET_RECORD_SIZE..checksum_at].copy_from_slice(&generation.to_le_bytes());
    let checksum = calculate_checksum(&bytes[..checksum_at]);
    bytes[checksum_at..].copy_from_slice(&checksum.to_le_bytes());
    EncodedOffsetRecord {
        bytes,
        len: GENERATION_OFFSET_RECORD_SIZE,
    }
}

/// An offset record of [`encode_offset_record_with_generation`], kept inline
/// so that a retained offset write allocates nothing.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct EncodedOffsetRecord {
    bytes: [u8; GENERATION_OFFSET_RECORD_SIZE],
    len: usize,
}

impl AsRef<[u8]> for EncodedOffsetRecord {
    fn as_ref(&self) -> &[u8] {
        &self.bytes[..self.len]
    }
}

// Named in full: in scope, its `is_empty` would shadow the one of slices.
impl compio::buf::IoBuf for EncodedOffsetRecord {
    fn as_init(&self) -> &[u8] {
        self.as_ref()
    }
}

/// The link generation that an offset file holds after its offset record:
/// [`LinkGeneration::NONE`] when it holds none, `None` when that part is cut
/// short or fails its checksum.
///
/// A record written before the generation held its full revision has the
/// owner generation of the store there instead, with the checksum right
/// after it, and reads as [`LinkGeneration::of_store`] names it.
#[must_use]
pub fn decode_offset_generation(bytes: &[u8]) -> Option<LinkGeneration> {
    if bytes.len() <= OFFSET_RECORD_SIZE {
        return Some(LinkGeneration::NONE);
    }
    // Whether a checksum over the bytes before `end` follows them.
    let checksummed = |end: usize| {
        bytes
            .get(end..)
            .and_then(<[u8]>::first_chunk::<CHECKSUM_SIZE>)
            .is_some_and(|stored| u64::from_le_bytes(*stored) == calculate_checksum(&bytes[..end]))
    };
    let generation_end = OFFSET_RECORD_SIZE + LinkGeneration::ENCODED_SIZE;
    if checksummed(generation_end) {
        let generation = bytes[OFFSET_RECORD_SIZE..generation_end].first_chunk()?;
        return Some(LinkGeneration::from_le_bytes(*generation));
    }
    let owner_generation_end = OFFSET_RECORD_SIZE + OWNER_GENERATION_SIZE;
    if !checksummed(owner_generation_end) {
        return None;
    }
    let owner_generation = bytes[OFFSET_RECORD_SIZE..owner_generation_end].first_chunk()?;
    Some(LinkGeneration::of_store(
        u64::from_le_bytes(*owner_generation),
        None,
    ))
}

/// Decode whatever a consumer-offset file contained.
///
/// A file of exactly one offset predates the checksum and is accepted. A partly
/// written checksum region reads as the bare offset for the same reason: the record
/// is written in one call, so the low bytes are the complete new value.
#[must_use]
pub fn decode_offset_record(bytes: &[u8]) -> OffsetRecord {
    let Some(value) = bytes.first_chunk::<OFFSET_SIZE>() else {
        return OffsetRecord::Torn;
    };
    let offset = u64::from_le_bytes(*value);
    let Some(stored) = bytes
        .get(OFFSET_SIZE..)
        .and_then(<[u8]>::first_chunk::<CHECKSUM_SIZE>)
    else {
        return OffsetRecord::Value {
            offset,
            checksummed: false,
        };
    };
    let found = u64::from_le_bytes(*stored);
    let expected = calculate_checksum(value);
    if found == expected {
        OffsetRecord::Value {
            offset,
            checksummed: true,
        }
    } else {
        OffsetRecord::Corrupt {
            offset,
            expected,
            found,
        }
    }
}

/// Overwrite a consumer-offset file with `offset` and a checksum over it.
///
/// Without `persisted` the file is rewritten in place and no directory is
/// synced. With it, the record goes to a sibling inode, is data-synced and
/// renamed over the prior file, so a failed write leaves the prior cursor
/// intact, and the caller marks the parent directory for a sync on the next
/// commit walk. The replacement is tied to the same knob as the sync: without
/// the sync neither the write nor the rename is ordered against a crash, so
/// the extra inode and rename buy nothing.
///
/// # Errors
/// [`IggyError`] when the directory, file, or write cannot be created or completed.
pub async fn persist_offset(path: &str, offset: u64, persisted: bool) -> Result<(), IggyError> {
    persist_offset_with_storage(&DiskStorage::default(), path, offset, persisted).await
}

/// [`persist_offset_with_storage`] for an external group's offset with the
/// link generation that stored it, see [`encode_offset_record_with_generation`].
///
/// # Errors
/// The errors of [`persist_offset`].
pub async fn persist_offset_with_generation<S: DurableStorage>(
    storage: &S,
    path: &str,
    offset: u64,
    generation: LinkGeneration,
    persisted: bool,
) -> Result<(), IggyError> {
    let record = encode_offset_record_with_generation(offset, generation)
        .as_ref()
        .to_vec();
    if persisted {
        replace_file(storage, path, record, true).await
    } else {
        write_in_place(storage, path, record).await
    }
}

/// Persist a consumer offset through the supplied storage backend.
///
/// Uses the same record and replacement policy as [`persist_offset`]. When
/// `persisted` is true, the caller must still sync the parent directory before
/// treating the replacement name as durable. Calls for one path must be serialized.
///
/// # Errors
/// Returns the directory, open, or write error from [`persist_offset`].
pub async fn persist_offset_with_storage<S: DurableStorage>(
    storage: &S,
    path: &str,
    offset: u64,
    persisted: bool,
) -> Result<(), IggyError> {
    let record = encode_offset_record(offset).to_vec();
    if persisted {
        replace_file(storage, path, record, true).await
    } else {
        write_in_place(storage, path, record).await
    }
}

/// Order in which a cold retained offset write attempts to open its file.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum OffsetOpenHint {
    /// First write for an untracked consumer key: try creating the file first.
    CreateFirst,
    /// Reopening a tracked key after cache eviction or restart: open existing first.
    OpenFirst,
}

/// Return the write result with its original descriptor so checkpoint observes
/// writeback errors even after an unsuccessful write.
///
/// No barrier runs here. For either offset durability policy, the caller must
/// retain the writer and sync it and its directory before reclaiming the WAL
/// history that protects the update.
/// Records have fixed [`OFFSET_RECORD_SIZE`] length, so overwrites need no
/// truncation. A size change must use replacement to avoid leaving stale bytes.
/// A record with a link generation is longer. A shorter one written over it
/// leaves the old generation behind, which then fails its checksum, so boot
/// drops the file instead of trusting it. Only a store into a file that boot
/// could not load writes that way: the generation of a loaded offset never
/// drops.
///
/// # Errors
/// The outer error reports directory/open failures before writing begins.
pub async fn persist_offset_retained(
    path: &str,
    offset: u64,
    existing: Option<File>,
) -> Result<(io::Result<()>, File), IggyError> {
    let (result, file) = persist_offset_retained_with_hint(
        &WalStorage::default(),
        path,
        offset,
        LinkGeneration::NONE,
        existing.map(WalFile::from),
        OffsetOpenHint::OpenFirst,
    )
    .await?;
    let file = File::try_from(file)
        .map_err(|_| IggyError::CannotOpenConsumerOffsetsFile(path.to_owned()))?;
    Ok((result, file))
}

pub(crate) async fn persist_offset_retained_with_hint(
    storage: &WalStorage,
    path: &str,
    offset: u64,
    generation: LinkGeneration,
    existing: Option<WalFile>,
    hint: OffsetOpenHint,
) -> Result<(io::Result<()>, WalFile), IggyError> {
    let (file, _charge) = if let Some(file) = existing {
        (file, None)
    } else {
        open_offset_file_lazy_dir(storage, path, hint).await?
    };
    let record = encode_offset_record_with_generation(offset, generation);
    // Keep the fixed-size write allocation-free for buffered disk handles.
    match File::try_from(file) {
        Ok(mut file) => Ok((file.write_all_at(record, 0).await.0, file.into())),
        Err(mut file) => Ok((file.write(0, record.as_ref().to_vec()).await, file)),
    }
}

/// Opens the offset file at `path` for writing without probing its parent
/// directory first. Partition creation already builds the standard offset
/// directories, so only `NotFound` triggers directory creation and a retry.
async fn open_offset_file_lazy_dir(
    storage: &WalStorage,
    path: &str,
    hint: OffsetOpenHint,
) -> Result<(WalFile, Option<DiskCharge<'static>>), IggyError> {
    match open_offset_file(storage, path, hint).await {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            create_parent_dir_with_storage(storage, path).await?;
            open_offset_file(storage, path, hint).await
        }
        opened => opened,
    }
    .note_descriptor_exhaustion(|| format!("opening {path}"))
    .map_err(|_| IggyError::CannotOpenConsumerOffsetsFile(path.to_owned()))
}

/// Opens the offset file at `path` for writing, creating it when absent. Only a
/// file this call creates is charged: its first record allocates a block, while
/// an existing file already owns one. Hold the charge until that record is
/// written.
async fn open_offset_file(
    storage: &WalStorage,
    path: &str,
    hint: OffsetOpenHint,
) -> io::Result<(WalFile, Option<DiskCharge<'static>>)> {
    let path = Path::new(path);
    if matches!(hint, OffsetOpenHint::OpenFirst) {
        match storage.open(path, OpenMode::WriteOnly).await {
            Ok(file) => return Ok((file, None)),
            Err(error) if error.kind() != io::ErrorKind::NotFound => return Err(error),
            Err(_) => {}
        }
    }
    match storage.open(path, OpenMode::CreateNewWriteOnly).await {
        Ok(file) => Ok((file, Some(DISK_USAGE.charge(OFFSET_FILE_BLOCK_BYTES)))),
        // Created by another writer between the opens, so it already owns its block.
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => storage
            .open(path, OpenMode::WriteOnly)
            .await
            .map(|file| (file, None)),
        Err(error) => Err(error),
    }
}

async fn write_in_place<S: DurableStorage>(
    storage: &S,
    path: &str,
    record: Vec<u8>,
) -> Result<(), IggyError> {
    create_parent_dir_with_storage(storage, path).await?;
    let mut file = storage
        .open(Path::new(path), OpenMode::CreateWriteOnly)
        .await
        .map_err(|_| IggyError::CannotOpenConsumerOffsetsFile(path.to_owned()))?;
    // The open truncates, so the record allocates a block whether or not the
    // file existed. The truncate freed the previous one, which the next sample sees.
    let _charge = DISK_USAGE.charge(OFFSET_FILE_BLOCK_BYTES);
    file.write(0, record)
        .await
        .map_err(|_| IggyError::CannotWriteToFile)
}

async fn create_parent_dir_with_storage<S: DurableStorage>(
    storage: &S,
    path: &str,
) -> Result<(), IggyError> {
    // Probing with `Path::exists()` blocks the pump before it can submit writes.
    // Creating an existing directory already succeeds without changing it.
    if let Some(parent) = Path::new(path).parent() {
        storage.create_directories(parent).await.map_err(|_| {
            IggyError::CannotCreateConsumerOffsetsDirectory(parent.display().to_string())
        })?;
    }
    Ok(())
}

pub(crate) async fn stage_offset_replacement(
    storage: &WalStorage,
    path: &str,
    offset: u64,
    generation: LinkGeneration,
) -> Result<(), IggyError> {
    // Install can remove old files before publishing replacements. Staging
    // must survive a crash regardless of the normal consumer offset durability policy.
    write_replacement(
        storage,
        path,
        encode_offset_record_with_generation(offset, generation)
            .as_ref()
            .to_vec(),
        true,
    )
    .await
    .map(|_| ())
}

pub(crate) async fn commit_offset_replacement(
    storage: &WalStorage,
    path: &str,
) -> Result<(), IggyError> {
    storage
        .rename(Path::new(&replacement_path(path)), Path::new(path))
        .await
        .map_err(|_| IggyError::CannotWriteToFile)
}

pub(crate) async fn discard_offset_replacement(storage: &WalStorage, path: &str) {
    // A replacement left behind is stale at the next boot, and the boot scan
    // of the offsets directory removes every replacement it finds.
    let _: Option<()> = storage
        .remove_file(Path::new(&replacement_path(path)))
        .await
        .ok();
}

async fn replace_file<S: DurableStorage>(
    storage: &S,
    path: &str,
    record: Vec<u8>,
    persisted: bool,
) -> Result<(), IggyError> {
    let temporary = write_replacement(storage, path, record, persisted).await?;
    if storage
        .rename(Path::new(&temporary), Path::new(path))
        .await
        .is_err()
    {
        // The failed rename is the error to report. A failed cleanup adds nothing to it.
        let _: Option<()> = storage.remove_file(Path::new(&temporary)).await.ok();
        return Err(IggyError::CannotWriteToFile);
    }

    Ok(())
}

async fn write_replacement<S: DurableStorage>(
    storage: &S,
    path: &str,
    record: Vec<u8>,
    persisted: bool,
) -> Result<String, IggyError> {
    create_parent_dir_with_storage(storage, path).await?;

    // Keep the previous cursor intact until the complete replacement exists.
    // A failed write after truncation otherwise turns a valid cursor into a
    // torn file, which boot keeps while it strands its key. The fixed sibling
    // is safe because writes to one consumer key are serialized by the
    // partition pump.
    let temporary = replacement_path(path);
    // The replacement is a fresh inode, so its record allocates a block. Renamed
    // over an existing file, it takes the place of the block the rename frees,
    // so only a replacement that creates the file grows the volume. A failed
    // probe charges, erring towards a fuller disk.
    let creates = !storage.exists(Path::new(path)).await.unwrap_or(false);
    let mut file = storage
        .open(Path::new(&temporary), OpenMode::CreateWriteOnly)
        .await
        .map_err(|_| IggyError::CannotOpenConsumerOffsetsFile(path.to_owned()))?;
    let charge = creates.then(|| DISK_USAGE.charge(OFFSET_FILE_BLOCK_BYTES));
    let written = file.write(0, record).await;
    drop(charge);
    if written.is_err() {
        // The failed write is the error to report. A failed cleanup adds nothing to it.
        let _: Option<()> = storage.remove_file(Path::new(&temporary)).await.ok();
        return Err(IggyError::CannotWriteToFile);
    }

    if persisted && file.sync().await.is_err() {
        // The failed sync is the error to report. A failed cleanup adds nothing to it.
        let _: Option<()> = storage.remove_file(Path::new(&temporary)).await.ok();
        return Err(IggyError::CannotWriteToFile);
    }
    drop(file);
    Ok(temporary)
}

fn replacement_path(path: &str) -> String {
    format!("{path}{OFFSET_REPLACEMENT_SUFFIX}")
}

#[must_use]
pub(crate) fn offset_replacement_id(name: &str) -> Option<u32> {
    name.strip_suffix(OFFSET_REPLACEMENT_SUFFIX)?.parse().ok()
}

/// The value a consumer offset file holds after a fold.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PersistedOffset {
    /// The offset the file holds once the fold is written.
    pub offset: u64,
    /// Whether the file must be written to hold `offset`.
    pub written: bool,
}

/// Fold a server auto-commit offset into its file without writing, the read
/// half of a monotone counterpart of [`persist_offset`].
///
/// Returns `max(current_on_disk, committed_offset)`, and whether the file must be
/// written to hold it: a file that already holds it skips the write.
///
/// Disk-tier polls replicate their auto-committed offsets in IO-completion order,
/// so a committed op can carry a lower offset than an earlier one, and a plain
/// overwrite would leave the file rewound for a restart to reload and re-deliver. The on-disk value is committed-only, so the
/// fold is identical on every replica applying the same op order.
///
/// The read makes this the cold-key path only: once the caller's persisted-offset
/// tracker knows the file's value, warm commits persist with a blind
/// [`persist_offset`] and skip covered offsets without reading.
///
/// A file that fails its checksum folds as absent and is overwritten. Its value is
/// untrusted and the boot loader already stranded its key, so nothing is preserved by
/// refusing, and refusing is not survivable: the caller reads a failed commit as
/// divergence and aborts the shard, and the key is cold on every boot, so one damaged
/// file aborts every boot. Redelivery is within at-least-once.
///
/// # Errors
/// Returns an error if the existing offset cannot be read.
pub(crate) async fn read_offset_max(
    storage: &WalStorage,
    path: &str,
    committed_offset: u64,
) -> Result<PersistedOffset, IggyError> {
    let on_disk = match read_offset_record(storage, path).await? {
        Some(OffsetRecord::Value { offset, .. }) => Some(offset),
        Some(OffsetRecord::Corrupt {
            offset: stored,
            expected,
            found,
        }) => {
            tracing::error!(
                path,
                stored,
                expected,
                found,
                fold_to = committed_offset,
                "consumer offset file failed its checksum; overwriting it with the committed \
                 offset. This consumer may see redelivery."
            );
            None
        }
        Some(OffsetRecord::Torn) | None => None,
    };
    let effective = on_disk.map_or(committed_offset, |current| current.max(committed_offset));
    let written = on_disk != Some(effective);
    Ok(PersistedOffset {
        offset: effective,
        written,
    })
}

/// Read whatever a consumer-offset file holds. `None` only when absent; a short file
/// reports [`OffsetRecord::Torn`] and the caller folds it as absent.
///
/// Real I/O errors propagate: unlike a failed checksum, an unreadable file may still
/// hold an intact cursor, and folding it as absent would rewind the consumer.
async fn read_offset_record(
    storage: &WalStorage,
    path: &str,
) -> Result<Option<OffsetRecord>, IggyError> {
    // Absence answered by the open, not a `Path::exists()` probe: that is a BLOCKING
    // stat on the pump before every cold-key commit (see `persist_offset`).
    //
    // Read-only, but one step of a commit write, so it counts like a write open.
    let file = match storage
        .open(Path::new(path), OpenMode::Read)
        .await
        .note_descriptor_exhaustion(|| format!("opening {path}"))
    {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(_) => return Err(IggyError::CannotOpenConsumerOffsetsFile(path.to_owned())),
    };
    let bytes = read_offset_bytes(file)
        .await
        .map_err(|_| IggyError::CannotReadConsumerOffsets(path.to_owned()))?;
    Ok((!bytes.is_empty()).then(|| decode_offset_record(&bytes)))
}

async fn read_offset_bytes(file: WalFile) -> io::Result<Vec<u8>> {
    // A legacy offset has no checksum. Decode only bytes present in the file
    // and keep the single short read on disk.
    match File::try_from(file) {
        Ok(file) => {
            let compio::BufResult(read, mut bytes) =
                file.read_at(vec![0; OFFSET_RECORD_SIZE], 0).await;
            bytes.truncate(read?);
            Ok(bytes)
        }
        Err(file) => {
            let length = usize::try_from(file.length().await?).unwrap_or(OFFSET_RECORD_SIZE);
            file.read(0, length.min(OFFSET_RECORD_SIZE)).await
        }
    }
}

/// Unlink a persisted consumer-offset file. A no-op if the file is absent.
/// Returns whether a file was removed. An absent file is `Ok(false)`.
///
/// # Errors
/// Returns [`IggyError::CannotDeleteConsumerOffsetFile`] if the unlink fails.
pub async fn delete_persisted_offset(path: &str) -> Result<bool, IggyError> {
    delete_persisted_offset_with_storage(&DiskStorage::default(), path).await
}

/// Unlink a consumer offset through the supplied storage backend.
///
/// Returns `false` when already absent. No directory sync runs here, so the caller
/// must sync the parent directory before treating a successful removal as durable.
///
/// # Errors
/// Returns [`IggyError::CannotDeleteConsumerOffsetFile`] if unlinking fails.
pub async fn delete_persisted_offset_with_storage<S: DurableStorage>(
    storage: &S,
    path: &str,
) -> Result<bool, IggyError> {
    // NotFound is tolerated on the result instead of probed for: the probe was
    // a blocking stat on the pump before every unlink, and "already gone" is
    // exactly the outcome this wants anyway.
    match storage.remove_file(Path::new(path)).await {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(_) => Err(IggyError::CannotDeleteConsumerOffsetFile(path.to_owned())),
    }
}

/// File in a partition's offsets directory that names the committed delete
/// which emptied every offset kind.
pub(crate) const EMPTIED_MARKER_FILE: &str = "emptied";

/// Leave `emptied_at` in the emptied-table marker at `path`, and remove the
/// marker for `0`.
///
/// Unlike an offset record, the marker is durable on return in every offset
/// durability mode: a state transfer trusts it to erase a receiver's offsets,
/// so it cannot wait for a checkpoint. It is replaced, never rewritten in
/// place, so a hard-linked install backup keeps the prior value.
///
/// # Errors
/// [`IggyError`] when the write, the unlink, or the directory sync fails.
pub(crate) async fn persist_emptied_marker_with_storage<S: DurableStorage>(
    storage: &S,
    path: &str,
    emptied_at: u64,
) -> Result<(), IggyError> {
    if emptied_at == 0 {
        let _: bool = delete_persisted_offset_with_storage(storage, path).await?;
    } else {
        replace_file(
            storage,
            path,
            encode_offset_record(emptied_at).to_vec(),
            true,
        )
        .await?;
    }
    let parent = Path::new(path).parent().ok_or(IggyError::CannotSyncFile)?;
    storage
        .sync_directory(parent)
        .await
        .map_err(|_| IggyError::CannotSyncFile)
}

#[cfg(test)]
#[expect(
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;

    fn unique_temp_dir() -> std::path::PathBuf {
        tempfile::tempdir()
            .expect("create offset storage test directory")
            .keep()
    }

    #[test]
    fn offset_record_round_trips() {
        let record = encode_offset_record(114);
        assert_eq!(record.len(), OFFSET_RECORD_SIZE);
        assert_eq!(
            decode_offset_record(&record),
            OffsetRecord::Value {
                offset: 114,
                checksummed: true
            }
        );
    }

    #[test]
    fn given_an_offset_with_and_without_a_link_generation_when_encoding_should_write_the_pinned_bytes()
     {
        const OFFSET_RECORD: [u8; OFFSET_RECORD_SIZE] = [
            114, 0, 0, 0, 0, 0, 0, 0, 37, 248, 24, 237, 184, 214, 215, 244,
        ];
        let mut generation_record = OFFSET_RECORD.to_vec();
        generation_record.extend_from_slice(&[
            7, 0, 0, 0, 0, 0, 0, 0, 4, 0, 0, 0, 36, 192, 48, 178, 24, 4, 112, 23,
        ]);
        let generation = LinkGeneration {
            revision: 7,
            view: 4,
        };

        assert_eq!(encode_offset_record(114), OFFSET_RECORD);
        assert_eq!(
            encode_offset_record_with_generation(114, LinkGeneration::NONE).as_ref(),
            OFFSET_RECORD
        );
        assert_eq!(
            encode_offset_record_with_generation(114, generation).as_ref(),
            generation_record
        );
        assert_eq!(generation_record.len(), GENERATION_OFFSET_RECORD_SIZE);
        assert_eq!(
            decode_offset_generation(&generation_record),
            Some(generation)
        );
    }

    #[test]
    fn given_a_record_from_before_the_full_revision_when_decoding_its_generation_should_read_the_owner_generation()
     {
        let mut record = encode_offset_record(114).to_vec();
        // The owner generation of the store, then a checksum over the
        // offset record and it.
        record.extend_from_slice(&[4, 0, 0, 0, 7, 0, 0, 0, 109, 137, 138, 78, 19, 30, 189, 211]);

        assert_eq!(
            decode_offset_generation(&record),
            Some(LinkGeneration {
                revision: 7,
                view: 4
            })
        );
        record[OFFSET_RECORD_SIZE] ^= 1;
        assert_eq!(decode_offset_generation(&record), None);
    }

    #[test]
    fn given_a_shorter_record_written_over_one_with_a_generation_when_decoding_should_name_it_damaged()
     {
        let generation = LinkGeneration {
            revision: 1_766_900_000_000_000,
            view: 4,
        };
        let mut bytes = encode_offset_record_with_generation(114, generation)
            .as_ref()
            .to_vec();

        bytes[..OFFSET_RECORD_SIZE].copy_from_slice(&encode_offset_record(115));

        assert_eq!(decode_offset_generation(&bytes), None);
    }

    #[test]
    fn retained_files_keep_permits_through_checkout_and_checkpoint() {
        let cache = RetainedOffsetFiles::default();
        for index in 0..OFFSET_FILES_PER_PARTITION_MAX {
            let path = index.to_string();
            let (file, permit) = cache.checkout(&path).unwrap();
            assert!(file.is_none());
            cache.put(&path, index, permit);
        }
        let checked_out = cache.take("0").unwrap();
        assert_eq!(cache.count.get(), OFFSET_FILES_PER_PARTITION_MAX);
        assert!(
            cache.checkout("overflow").is_none(),
            "checkout retains capacity"
        );
        cache.retire("1");
        assert!(
            cache.checkout("overflow").is_none(),
            "retired files retain capacity"
        );
        let (checkpoint, paths) = cache.take_checkpoint();
        assert_eq!(paths.len(), OFFSET_FILES_PER_PARTITION_MAX - 2);
        assert!(
            cache.checkout("overflow").is_none(),
            "queued checkpoint owns its descriptors"
        );
        drop(checkpoint);
        assert_eq!(cache.count.get(), 1, "checked-out descriptor is still open");
        drop(checked_out);
        assert_eq!(cache.count.get(), 0);
        assert!(cache.checkout("overflow").is_some());
    }

    #[test]
    fn invalidation_prevents_late_return_from_replacing_a_new_inode() {
        let cache = RetainedOffsetFiles::default();
        let (file, original) = cache.checkout("offset").unwrap();
        assert!(file.is_none());
        cache.put("offset", 7, original);
        let (file, original) = cache.checkout("offset").unwrap();
        assert_eq!(file, Some(7));
        cache.retire("offset");
        let (_, replacement) = cache.checkout("offset").unwrap();
        cache.put("offset", 9, replacement);
        cache.put("offset", 7, original);
        assert_eq!(cache.retired.borrow().len(), 1);
        let replacement = cache.take("offset").unwrap();
        assert_eq!(replacement.file, 9);
        cache.clear();
        assert_eq!(
            cache.count.get(),
            1,
            "clear cannot release a checked-out descriptor"
        );
        drop(replacement);
        assert_eq!(cache.count.get(), 0);
    }

    #[test]
    fn abandoned_cold_opens_do_not_accumulate_cache_entries_or_permits() {
        let cache = RetainedOffsetFiles::<u64>::default();
        for index in 0..OFFSET_FILES_PER_PARTITION_MAX * 2 {
            let (_, permit) = cache.checkout(&index.to_string()).unwrap();
            drop(permit);
            assert_eq!(cache.count.get(), 0);
            assert_eq!(cache.files.borrow().len(), 1);
        }
    }

    #[test]
    fn offset_record_accepts_a_bare_value_written_before_the_checksum() {
        assert_eq!(
            decode_offset_record(&114u64.to_le_bytes()),
            OffsetRecord::Value {
                offset: 114,
                checksummed: false
            }
        );
    }

    #[test]
    fn offset_record_rejects_either_half_flipped() {
        // The point of the checksum: a flipped bit rewinds a consumer into redelivery
        // or skips it forward, and nothing ever notices.
        let mut value_flipped = encode_offset_record(114);
        value_flipped[0] ^= 0x01;
        assert!(matches!(
            decode_offset_record(&value_flipped),
            OffsetRecord::Corrupt { offset: 115, .. }
        ));

        let mut checksum_flipped = encode_offset_record(114);
        checksum_flipped[OFFSET_SIZE] ^= 0x01;
        assert!(matches!(
            decode_offset_record(&checksum_flipped),
            OffsetRecord::Corrupt { offset: 114, .. }
        ));
    }

    #[test]
    fn offset_record_partly_written_is_torn_below_the_value_and_bare_above_it() {
        assert_eq!(decode_offset_record(&[]), OffsetRecord::Torn);
        assert_eq!(decode_offset_record(&[0xAB; 7]), OffsetRecord::Torn);

        // One `write_all_at` writes the whole record, so a torn tail keeps the value.
        let record = encode_offset_record(114);
        assert_eq!(
            decode_offset_record(&record[..OFFSET_SIZE + 3]),
            OffsetRecord::Value {
                offset: 114,
                checksummed: false
            }
        );
    }

    #[compio::test]
    async fn given_an_absent_offset_file_when_opening_should_create_and_charge_it() {
        let path = unique_temp_dir().join("7");
        let path = path.to_str().unwrap();

        let (_file, charge) =
            open_offset_file(&WalStorage::default(), path, OffsetOpenHint::OpenFirst)
                .await
                .unwrap();

        assert!(
            charge.is_some(),
            "a created file must be charged for its block"
        );
        assert!(Path::new(path).exists());
    }

    #[compio::test]
    async fn given_an_existing_offset_file_when_opening_should_keep_its_record_and_not_charge() {
        let path = unique_temp_dir().join("7");
        std::fs::write(&path, encode_offset_record(114)).unwrap();
        let path = path.to_str().unwrap();

        let (_file, charge) =
            open_offset_file(&WalStorage::default(), path, OffsetOpenHint::OpenFirst)
                .await
                .unwrap();

        assert!(charge.is_none(), "an existing file already owns its block");
        assert_eq!(
            read_offset_record(&WalStorage::default(), path)
                .await
                .unwrap(),
            Some(OffsetRecord::Value {
                offset: 114,
                checksummed: true,
            }),
            "opening must not truncate the record"
        );
    }

    #[compio::test]
    async fn read_offset_record_reports_a_corrupt_file_as_corrupt() {
        let dir = unique_temp_dir();
        let path = dir.join("42").to_string_lossy().into_owned();

        persist_offset(&path, 114, false).await.expect("persist");
        let mut bytes = std::fs::read(&path).expect("offset file exists");
        bytes[0] ^= 0x01;
        std::fs::write(&path, &bytes).expect("corrupt the file");

        let result = read_offset_record(&WalStorage::default(), &path).await;
        assert!(
            matches!(result, Ok(Some(OffsetRecord::Corrupt { .. }))),
            "a corrupt cursor must be distinguishable from an absent one, got {result:?}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn read_offset_record_reads_a_legacy_bare_value() {
        let dir = unique_temp_dir();
        let path = dir.join("42").to_string_lossy().into_owned();
        std::fs::write(&path, 114u64.to_le_bytes()).expect("write legacy file");

        let read = read_offset_record(&WalStorage::default(), &path)
            .await
            .expect("legacy file");
        assert_eq!(
            read,
            Some(OffsetRecord::Value {
                offset: 114,
                checksummed: false
            })
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn read_offset_record_absent_file_is_none() {
        let dir = unique_temp_dir();
        let path = dir.join("42").to_string_lossy().into_owned();

        let read = read_offset_record(&WalStorage::default(), &path)
            .await
            .expect("absent file");
        assert_eq!(read, None);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn read_offset_record_round_trips_persisted_value() {
        let dir = unique_temp_dir();
        let path = dir.join("42").to_string_lossy().into_owned();

        persist_offset(&path, 114, false).await.expect("persist");
        let read = read_offset_record(&WalStorage::default(), &path)
            .await
            .expect("valid file");
        assert_eq!(
            read,
            Some(OffsetRecord::Value {
                offset: 114,
                checksummed: true
            })
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn failed_replacement_keeps_the_previous_offset_file_intact() {
        let dir = unique_temp_dir();
        let path = dir.join("42").to_string_lossy().into_owned();
        persist_offset(&path, 114, true)
            .await
            .expect("initial persist");
        std::fs::create_dir(format!("{path}{OFFSET_REPLACEMENT_SUFFIX}"))
            .expect("block temporary file creation");

        assert!(persist_offset(&path, 115, true).await.is_err());
        let bytes = std::fs::read(&path).expect("previous offset survives");
        assert_eq!(
            decode_offset_record(&bytes),
            OffsetRecord::Value {
                offset: 114,
                checksummed: true,
            }
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn read_offset_record_torn_file_is_torn_not_error() {
        let dir = unique_temp_dir();
        let path = dir.join("42").to_string_lossy().into_owned();
        std::fs::write(&path, [0xAB, 0xCD, 0xEF]).expect("write torn file");

        let read = read_offset_record(&WalStorage::default(), &path)
            .await
            .expect("torn file must not error the commit path");
        assert_eq!(
            read,
            Some(OffsetRecord::Torn),
            "a short file folds as absent, like the boot loader, but is not silence"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn read_offset_record_real_io_error_propagates() {
        // A directory opens read-only but every read fails with EISDIR: a real
        // I/O error, not a short read. It must surface as Err, never as None
        // (a blanket None would silently rewind a valid higher offset).
        let dir = unique_temp_dir();
        let path = dir.to_string_lossy().into_owned();

        let result = read_offset_record(&WalStorage::default(), &path).await;
        assert!(
            matches!(result, Err(IggyError::CannotReadConsumerOffsets(_))),
            "real I/O error must propagate, got {result:?}",
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn read_offset_max_folds_a_torn_file_as_absent() {
        let dir = unique_temp_dir();
        let path = dir.join("42").to_string_lossy().into_owned();
        std::fs::write(&path, [0xABu8; 5]).expect("write torn file");

        let folded = read_offset_max(&WalStorage::default(), &path, 7)
            .await
            .expect("torn file folds as absent");
        assert_eq!(
            folded,
            PersistedOffset {
                offset: 7,
                written: true
            },
            "a torn file must be rewritten with the committed offset"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// The crash-loop guard: a fold against a failed-checksum file must ask for
    /// the write that repairs it, not fail the commit. The caller aborts the
    /// shard on a failed commit, and the key is cold on every boot, so the abort
    /// would repeat.
    #[compio::test]
    async fn read_offset_max_folds_a_corrupt_file_as_absent_instead_of_failing() {
        let dir = unique_temp_dir();
        let path = dir.join("42").to_string_lossy().into_owned();

        persist_offset(&path, 114, false).await.expect("persist");
        let mut bytes = std::fs::read(&path).expect("offset file exists");
        bytes[0] ^= 0x01;
        std::fs::write(&path, &bytes).expect("corrupt the file");

        let folded = read_offset_max(&WalStorage::default(), &path, 7)
            .await
            .expect("a corrupt file must not fail the commit");
        assert_eq!(
            folded.offset, 7,
            "the untrusted stored value must not win the fold"
        );
        assert!(
            folded.written,
            "the corrupt file must be rewritten, not left to trip the next commit"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[compio::test]
    async fn persist_offset_retained_creates_missing_parent_and_reopens_existing_for_both_hints() {
        for hint in [OffsetOpenHint::CreateFirst, OffsetOpenHint::OpenFirst] {
            let root = unique_temp_dir();
            let nested = root.join("missing/consumers/7");
            let path = nested.to_string_lossy().into_owned();

            // Missing parent directory: lazy fallback creates parent and writes file.
            let (result, file) = persist_offset_retained_with_hint(
                &WalStorage::default(),
                &path,
                42,
                LinkGeneration::NONE,
                None,
                hint,
            )
            .await
            .expect("lazy directory creation succeeds");
            result.expect("first write succeeds");
            drop(file);
            assert_eq!(
                decode_offset_record(&std::fs::read(&path).expect("offset file written")),
                OffsetRecord::Value {
                    offset: 42,
                    checksummed: true,
                }
            );

            // Existing file with no cached handle: reopens and overwrites cleanly.
            let (result, file) = persist_offset_retained_with_hint(
                &WalStorage::default(),
                &path,
                99,
                LinkGeneration::NONE,
                None,
                hint,
            )
            .await
            .expect("reopen existing file succeeds");
            result.expect("overwrite succeeds");
            drop(file);
            assert_eq!(
                decode_offset_record(&std::fs::read(&path).expect("offset file updated")),
                OffsetRecord::Value {
                    offset: 99,
                    checksummed: true,
                }
            );

            let _ = std::fs::remove_dir_all(&root);
        }
    }
}
