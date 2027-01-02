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

//! The metadata WAL. [`PrepareJournal`] appends prepares to one file and
//! indexes them by op in a fixed ring of slots. The open scans the file and
//! verifies the checksums and the parent chain of every entry.

mod scan_tail;

use crate::durable_storage::{DiskStorage, DurableFile, DurableStorage};
use crate::file_storage::FileStorage;
use crate::temporary_files::{TmpFileGuard, sweep_tmp_files};
use crate::{Journal, JournalHandle};
use futures::lock::Mutex;
use iggy_binary_protocol::consensus::{CHECKSUM_UNSEALED, Command, PrepareHeader};
use scan_tail::{TailHandling, repairable_tail_len};
use server_common::{DISK_USAGE, MESSAGE_ALIGN, Message, iobuf::Owned};
use std::cell::{Cell, OnceCell, Ref, RefCell};
use std::fmt;
use std::io::{self, Read};
use std::ops::RangeInclusive;
use std::path::Path;
use std::sync::Arc;
use twox_hash::XxHash3_64;

const HEADER_SIZE: usize = size_of::<PrepareHeader>();

/// Maximum allowed size for a single WAL entry (64 MiB).
///
/// A header with `size` exceeding this limit is treated as corrupt. This
/// prevents a bit-flipped size field (e.g. `0xFFFF_FFFF`) from causing a
/// multi-GiB allocation during the WAL scan.
const MAX_ENTRY_SIZE: u64 = 64 * 1024 * 1024;

/// Maximum bytes copied per contiguous read/write extent during a WAL rewrite.
/// Mirrors `partition_journal::REWRITE_EXTENT_BYTES`. A single entry larger
/// than this ceiling is copied in its own extent.
const REWRITE_EXTENT_BYTES: usize = 256 * 1024;

/// `checksum_body` of an entry no producer sealed: written by a build predating
/// body sealing, or replicated from a primary predating it (backups journal the
/// header verbatim, so the zero travels along). Indistinguishable from
/// sealed-then-corrupted, so the scan skips verification and counts these rather
/// than reject a WAL it cannot prove is damaged. Sound as a sentinel because a sealed
/// body hashing to `0` is a 1-in-2^64 event, not an impossible one: some input maps
/// there, we just do not know which. The consequence of that collision is a single
/// entry replayed unverified, the same treatment a genuinely unsealed one gets, which
/// is why the sentinel is worth the odds.
///
/// Never re-sealed on receipt: the producer seals once and every replica stores that
/// verbatim, so re-sealing locally would diverge the header bytes and break the
/// parent chain.
const CHECKSUM_BODY_UNSEALED: u128 = 0;

/// Number of slots in the journal ring buffer.
///
/// Bounds the entries between two snapshots: an append that would evict an
/// entry above the snapshot op fails instead.
///
/// The metadata plane starts a background checkpoint once half the slots
/// committed past the last one and forces one inline at a small margin only
/// when appends outrun it. So half the slots must outlast the checkpoint of
/// the largest catalog: 32,768 ops are about 100 s at 300 metadata ops/s.
pub(crate) const SLOT_COUNT: usize = 65_536;

/// Default in-memory index size, in slots, see `SLOT_COUNT`. Overridable per
/// journal via [`PrepareJournal::open_with_slots`] (operator knob: `[metadata]
/// journal_slots` in the server config).
pub const DEFAULT_SLOT_COUNT: usize = SLOT_COUNT;

/// Result of [`find_prepare_header`].
#[derive(Debug, Default)]
pub struct PrepareHeaderSearch {
    /// Header of the latest complete prepare of the op, if the verified
    /// prefix of the WAL holds one.
    pub header: Option<PrepareHeader>,
    /// Whether the verified prefix of the WAL holds any complete entry.
    pub has_entries: bool,
}

/// Find the latest complete prepare for an op using the recovery scan's integrity checks.
///
/// Physical WAL order can differ from op order after repair. A damaged suffix is left
/// for the recovery scan without changing the file.
///
/// # Errors
/// Returns an error if the WAL cannot be opened or read.
pub fn find_prepare_header(path: &Path, op: u64) -> io::Result<PrepareHeaderSearch> {
    let file = match std::fs::File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(PrepareHeaderSearch::default());
        }
        Err(error) => return Err(error),
    };
    let file_len = file.metadata()?.len();
    scan_prepare_headers(file, file_len, op)
}

/// The scan of [`find_prepare_header`] over a WAL that was `file_len` bytes
/// long when it was opened. Generic over the reader, so a WAL that shrinks or
/// fails between two reads can be modeled without a real disk fault.
fn scan_prepare_headers(
    mut file: impl Read,
    file_len: u64,
    op: u64,
) -> io::Result<PrepareHeaderSearch> {
    let mut result = PrepareHeaderSearch::default();
    let mut position = 0;
    let mut scratch = Owned::<16>::zeroed(HEADER_SIZE);
    let mut bytes = [0u8; HEADER_SIZE];
    let mut body = Vec::new();
    while file_len - position >= HEADER_SIZE as u64 {
        match file.read_exact(&mut bytes) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error),
        }
        let Ok(header) = decode_entry_header(&mut scratch, &bytes) else {
            break;
        };
        if u64::from(header.size) > file_len - position || !valid_header_checksum(&header) {
            break;
        }
        body.resize(header.size as usize - HEADER_SIZE, 0);
        match file.read_exact(&mut body) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => break,
            Err(error) => return Err(error),
        }
        if !valid_body_checksum(&header, &body) {
            break;
        }
        result.has_entries = true;
        if header.op == op {
            result.header = Some(header);
        }
        position += u64::from(header.size);
    }
    Ok(result)
}

/// Error type for journal operations.
#[derive(Debug)]
pub enum JournalError {
    /// An I/O error, or a WAL that does not verify (`InvalidData`).
    Io(io::Error),
    /// Journal entered an irrecoverable state: a rewrite stopped after its
    /// atomic `rename` (parent-dir fsync or storage reopen failed, or its
    /// future was dropped), or an append whose fsync failed could not be cut
    /// off again. In-memory state no longer matches the disk. Every IO entry
    /// point refuses further work until the WAL is opened again.
    ///
    /// `stage` names which step failed (for diagnostics). `source`
    /// is the underlying `io::Error` that caused it, kept so operators
    /// see the original kernel error (`ENOSPC`, `EIO`, ...) rather than
    /// just a generic poison marker.
    Poisoned {
        /// Which step failed.
        stage: &'static str,
        /// The I/O error that failed it.
        source: io::Error,
    },
}

impl fmt::Display for JournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "journal I/O error: {e}"),
            Self::Poisoned { stage, .. } => write!(f, "journal poisoned at {stage}"),
        }
    }
}

impl std::error::Error for JournalError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(e) => Some(e),
            Self::Poisoned { source, .. } => Some(source),
        }
    }
}

impl From<io::Error> for JournalError {
    fn from(e: io::Error) -> Self {
        Self::Io(e)
    }
}

/// Persistent prepare journal backed by an append-only WAL file.
///
/// Each WAL entry is a raw `Message<PrepareHeader>`:
/// `[PrepareHeader: 256 bytes][body: header.size - 256 bytes]`
///
/// The in-memory index is a fixed-size slot array indexed by
/// `op % SLOT_COUNT`.
pub struct PrepareJournal<S: DurableStorage = DiskStorage> {
    /// File-backed append-only WAL.
    storage: FileStorage<S>,
    /// In-memory slot array of entry headers, indexed by `op % SLOT_COUNT`.
    /// A slot is `None` if no entry occupies it (or it has been drained).
    headers: RefCell<Vec<Option<PrepareHeader>>>,
    /// Byte offset within the WAL file for each slot's entry, mirrors `headers`.
    offsets: RefCell<Vec<Option<u64>>>,
    /// Highest op number appended to the journal, or `None` if empty.
    /// Used to detect forward progress and validate append ordering.
    last_op: Cell<Option<u64>>,
    /// Highest op that has been durably snapshotted. Entries with `op <= snapshot_op`
    /// are safe to evict from the slot array. Appending an entry that would evict
    /// an un-snapshotted entry (op > `snapshot_op`) panics and the upper layer must
    /// take a snapshot before the journal wraps.
    snapshot_op: Cell<u64>,
    /// Populated once the on-disk WAL and the in-memory index no longer
    /// agree, see [`JournalError::Poisoned`]. All IO entry points must
    /// short-circuit with `JournalError::Poisoned` to prevent the next
    /// `append` from writing into the orphaned old fd or
    /// `entry`/`entry_at` from serving headers whose offsets reference
    /// the pre-drain layout.
    ///
    /// `OnceCell` (not `Cell<Option<_>>`) because the underlying
    /// `io::Error` is `!Clone` and the journal is dead after the first
    /// set; first-write-wins matches the actual semantics and avoids
    /// `RefCell` borrow-panic risk on the read fast path.
    poisoned: OnceCell<PoisonState>,
    /// True while a `drain()` is rewriting the WAL. Concurrent drains
    /// replace the same WAL and would race reads through the reopened fd, so overlap is
    /// refused up front with `ResourceBusy` instead. The upper layer
    /// serializes checkpoints anyway (metadata `journal_gate`); this is
    /// the journal's own defense so no future caller can reintroduce the
    /// race silently.
    drain_in_flight: Cell<bool>,
    temporary_file_gate: Arc<Mutex<()>>,
    /// Number of slots in the in-memory index; ops map to `op % slot_count`.
    /// [`DEFAULT_SLOT_COUNT`] unless the operator overrode it. Larger values
    /// let more committed-but-unsnapshotted entries accumulate between
    /// checkpoints (more WAL churn headroom, more memory).
    slot_count: usize,
    /// How many entries the opening scan accepted unverified because no producer
    /// sealed them ([`CHECKSUM_BODY_UNSEALED`]). Fixed at `open`, since every later
    /// entry comes from a sealing producer.
    unsealed_entries: u64,
}

/// Captured cause of journal poisoning. `stage` names the step
/// that tripped; `source` is the original `io::Error` for forensics.
struct PoisonState {
    stage: &'static str,
    source: io::Error,
}

impl<S> fmt::Debug for PrepareJournal<S>
where
    S: DurableStorage,
    S::File: Clone,
{
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PrepareJournal")
            .field("write_offset", &self.storage.file_len())
            .field("last_op", &self.last_op.get())
            .field("poisoned", &self.poisoned.get().map(|p| p.stage))
            .finish_non_exhaustive()
    }
}

#[expect(
    clippy::cast_possible_truncation,
    reason = "append, lookup and the recovery scan all map an op through this one cast, so \
              they agree on its slot even where usize is narrower than u64"
)]
const fn slot_for_op(op: u64, slot_count: usize) -> usize {
    op as usize % slot_count
}

/// Repair a damaged WAL tail by truncating to `pos`, or surface a loud
/// error when truncation would be unsafe.
///
/// Truncation is sound only for a torn final append. The question that decides it
/// is the one the interior-corruption branch in `scan` asks: does a complete entry
/// follow? An entry only exists past `pos` if an `append` completed after the damaged
/// region, and each `append` fsyncs before its `PrepareOk`, so discarding it would
/// drop an entry that was durable, acked, and possibly quorum-committed. `pos` alone
/// cannot answer this: a bit-flip in a header's `size` field loses the entry boundary
/// while leaving intact entries behind it, and those bytes are what the probe finds.
///
/// The `> MAX_ENTRY_SIZE` test is kept as a second refusal, not as the classifier:
/// one entry per `append` + fsync means a torn tail is at most one entry wide, so a
/// larger unparsable region is damage of some other kind and not this function's to
/// repair.
///
/// Both outcomes are traced. A silent truncation is the failure mode that hides
/// durable data loss from an operator who has no other signal.
async fn truncate_or_fail<S>(
    storage: &FileStorage<S>,
    pos: u64,
    reason: &'static str,
) -> Result<(), JournalError>
where
    S: DurableStorage,
    S::File: Clone,
{
    let trailing = repairable_tail_len(storage, pos, reason).await?;
    tracing::warn!(
        pos,
        trailing,
        reason,
        "truncating torn WAL tail; no complete entry follows the damage"
    );
    storage.truncate(pos).await?;
    Ok(())
}

/// Position of the first structurally complete entry starting after `from`, or
/// `None` when the region holds no entry a scan could read.
///
/// Entry starts are byte-aligned in the file (`append` writes exact-sized buffers
/// with no padding) and the damaged entry's own `size` cannot be trusted, so every
/// offset is a candidate. `command` is a `#[repr(u8)]` discriminant at a fixed offset,
/// so it pre-filters ~255 of every 256 offsets down to a byte compare, and the full
/// structural validation runs only on the rest. Cost is bounded by the trailing
/// region, which the caller refuses above `MAX_ENTRY_SIZE`, and this runs once on a
/// boot that is already repairing.
async fn find_complete_entry<S>(
    storage: &FileStorage<S>,
    from: u64,
    file_len: u64,
) -> Result<Option<u64>, JournalError>
where
    S: DurableStorage,
    S::File: Clone,
{
    const COMMAND_OFFSET: usize = std::mem::offset_of!(PrepareHeader, command);
    /// Fresh bytes read per pass, over the `HEADER_SIZE` overlap that lets a
    /// candidate straddle two passes.
    const PROBE_STRIDE: usize = 64 * 1024;

    // The entry AT `from` already failed to parse, so it is not a candidate.
    let mut base = from.saturating_add(1);
    let mut scratch = Owned::<16>::zeroed(HEADER_SIZE);
    while base + HEADER_SIZE as u64 <= file_len {
        let want = usize::try_from((file_len - base).min((PROBE_STRIDE + HEADER_SIZE) as u64))
            .unwrap_or(PROBE_STRIDE + HEADER_SIZE);
        let buf = storage.read_at(base, want).await?;

        let last_start = want - HEADER_SIZE;
        for offset in 0..=last_start {
            if buf[offset + COMMAND_OFFSET] != Command::Prepare as u8 {
                continue;
            }
            let candidate = &buf[offset..offset + HEADER_SIZE];
            let Ok(header) = decode_entry_header(&mut scratch, candidate) else {
                continue;
            };
            let start = base + offset as u64;
            if start + u64::from(header.size) <= file_len {
                return Ok(Some(start));
            }
        }
        base += last_start as u64 + 1;
    }
    Ok(None)
}

/// The structural checks `scan` applies before it trusts a header's `size`: a valid
/// bit pattern, the `Prepare` command, and a size that spans at least the header and
/// at most one entry.
fn decode_entry_header(
    scratch: &mut Owned<16>,
    bytes: &[u8],
) -> Result<PrepareHeader, &'static str> {
    scratch.as_mut_slice().copy_from_slice(bytes);
    let header = *bytemuck::checked::try_from_bytes::<PrepareHeader>(scratch.as_slice())
        .map_err(|_| "corrupt header (invalid bit pattern)")?;
    if !valid_entry_size_and_command(&header) {
        return Err("corrupt or non-prepare entry");
    }
    Ok(header)
}

fn valid_entry_size_and_command(header: &PrepareHeader) -> bool {
    header.command == Command::Prepare
        && header.size as usize >= HEADER_SIZE
        && u64::from(header.size) <= MAX_ENTRY_SIZE
}

fn valid_header_checksum(header: &PrepareHeader) -> bool {
    header.checksum == CHECKSUM_UNSEALED || header.identity_checksum() == header.checksum
}

/// Whether `header` comes right after the entry with `previous_op` and
/// `previous_checksum` and does not chain to it. The scan refuses a WAL that
/// stores such a pair with entries after it.
const fn breaks_chain(previous_op: u64, previous_checksum: u128, header: &PrepareHeader) -> bool {
    previous_op + 1 == header.op
        && previous_checksum != CHECKSUM_UNSEALED
        && header.parent != previous_checksum
}

/// Reorder the entries that a rewrite keeps in place so the boot scan accepts
/// them.
///
/// A view repair can leave an entry of an older view right below a repaired one
/// that does not chain to it. Op order would store the two side by side, so each
/// run of chained entries goes behind the runs above it.
fn order_for_scan(live: &mut [(PrepareHeader, u64)]) {
    live.sort_unstable_by_key(|(header, _)| header.op);
    let mut runs =
        live.chunk_by_mut(|(below, _), (above, _)| !breaks_chain(below.op, below.checksum, above));
    if let Some(first) = runs.next()
        && let Some(second) = runs.next()
    {
        first.reverse();
        second.reverse();
        for run in runs {
            run.reverse();
        }
        live.reverse();
    }
}

fn valid_body_checksum(header: &PrepareHeader, body: &[u8]) -> bool {
    header.checksum_body == CHECKSUM_BODY_UNSEALED
        || u128::from(XxHash3_64::oneshot(body)) == header.checksum_body
}

/// Verify raw entry bytes read from `offset` against the indexed `expected`
/// header and both integrity checksums without copying into a `Message`.
fn verify_retained_entry_bytes(
    expected: &PrepareHeader,
    bytes: &[u8],
    offset: u64,
    scratch: &mut Owned<16>,
) -> io::Result<()> {
    if bytes.len() != expected.size as usize || bytes.len() < HEADER_SIZE {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "journal entry op {} at offset {offset} has {} bytes, expected {}",
                expected.op,
                bytes.len(),
                expected.size,
            ),
        ));
    }
    let header = decode_entry_header(scratch, &bytes[..HEADER_SIZE])
        .map_err(|reason| io::Error::new(io::ErrorKind::InvalidData, reason))?;
    if bytemuck::bytes_of(&header) != bytemuck::bytes_of(expected) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "journal index points op {} at offset {offset}, whose header on disk no longer \
                 matches the index (found op {})",
                expected.op, header.op,
            ),
        ));
    }
    if !valid_header_checksum(&header) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "journal entry op {} at offset {offset} failed header checksum verification",
                expected.op,
            ),
        ));
    }
    if !valid_body_checksum(&header, &bytes[HEADER_SIZE..]) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "journal entry op {} at offset {offset} failed body checksum verification",
                expected.op,
            ),
        ));
    }
    Ok(())
}

/// Decode and verify an entry read from `offset` against the indexed `expected`
/// header, including both header and body checksums.
fn verify_entry_bytes(
    expected: &PrepareHeader,
    bytes: &[u8],
    offset: u64,
) -> io::Result<Message<PrepareHeader>> {
    let msg: Message<PrepareHeader> = Message::try_from(Owned::<MESSAGE_ALIGN>::copy_from_slice(
        bytes,
    ))
    .map_err(|e: iggy_binary_protocol::consensus::ConsensusError| {
        io::Error::new(io::ErrorKind::InvalidData, e.to_string())
    })?;
    if bytemuck::bytes_of(msg.header()) != bytemuck::bytes_of(expected) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "journal index points op {} at offset {offset}, whose header on disk no longer \
                 matches the index (found op {})",
                expected.op,
                msg.header().op,
            ),
        ));
    }
    if !valid_header_checksum(msg.header()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "journal entry op {} at offset {offset} failed header checksum verification",
                expected.op,
            ),
        ));
    }
    if !valid_body_checksum(msg.header(), msg.body()) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "journal entry op {} at offset {offset} failed body checksum verification",
                expected.op,
            ),
        ));
    }
    Ok(msg)
}

/// Clears `drain_in_flight` on every exit path of `drain()`: success,
/// `?` error, or caller cancellation at any await. A stuck flag would
/// refuse every future drain and let the journal fill for good.
struct DrainInFlightGuard<'a>(&'a Cell<bool>);

impl Drop for DrainInFlightGuard<'_> {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

/// Poisons the journal unless [`Self::disarm`] runs. An append or rewrite whose
/// future is dropped mid-mutation returns no error that could poison it.
struct InterruptedIoGuard<'a> {
    poisoned: &'a OnceCell<PoisonState>,
    stage: Option<&'static str>,
}

impl<'a> InterruptedIoGuard<'a> {
    const fn new(poisoned: &'a OnceCell<PoisonState>, stage: &'static str) -> Self {
        Self {
            poisoned,
            stage: Some(stage),
        }
    }

    const fn set_stage(&mut self, stage: &'static str) {
        self.stage = Some(stage);
    }

    fn disarm(mut self) {
        self.stage = None;
    }
}

impl Drop for InterruptedIoGuard<'_> {
    fn drop(&mut self) {
        if let Some(stage) = self.stage {
            // A step that failed has poisoned the journal with its own cause.
            let _: Option<()> = self
                .poisoned
                .set(PoisonState {
                    stage,
                    source: io::ErrorKind::Interrupted.into(),
                })
                .ok();
        }
    }
}

/// Poison stage names of one `rewrite_wal` caller, for the steps from its
/// rename onward. `poison` keeps a `&'static str`, so the names cannot be built
/// at runtime.
struct RewriteStages {
    interrupted: &'static str,
    rename: &'static str,
    sync_parent: &'static str,
    reopen: &'static str,
}

/// Whether [`PrepareJournal::rewrite_wal`] re-verifies each copied entry's
/// header and body checksum before writing the replacement file.
#[derive(Clone, Copy, PartialEq, Eq)]
enum RewriteVerification {
    /// Re-verify every retained entry against the index and checksums.
    VerifyEntries,
    /// Skip re-hashing entries the opening scan just verified.
    AlreadyScanned,
}

impl RewriteStages {
    const TRUNCATE_FROM: Self = Self {
        interrupted: "truncate_from: dropped during the rename or after it",
        rename: "truncate_from: rename over WAL",
        sync_parent: "truncate_from: parent dir fsync",
        reopen: "truncate_from: storage reopen after rename",
    };

    const DRAIN: Self = Self {
        interrupted: "drain: dropped during the rename or after it",
        rename: "drain: rename over WAL",
        sync_parent: "drain: parent dir fsync",
        reopen: "drain: storage reopen after rename",
    };

    const RECOVERY: Self = Self {
        interrupted: "open: dropped during recovery rewrite",
        rename: "open: recovery rename over WAL",
        sync_parent: "open: recovery parent dir fsync",
        reopen: "open: recovery storage reopen after rename",
    };
}

impl PrepareJournal {
    /// Open the WAL file in read-write mode, scanning forward to rebuild
    /// the in-memory index.
    ///
    /// `snapshot_op` is the highest op that has been durably snapshotted.
    /// It must be provided so that `append()` can detect slot collisions
    /// that would evict un-snapshotted entries.
    ///
    /// If a truncated entry is found at the tail (crash during write),
    /// the file is truncated to the last complete entry.
    ///
    /// # Errors
    /// Returns `JournalError::Io` if the WAL file cannot be opened or read.
    pub async fn open(path: &Path, snapshot_op: u64) -> Result<Self, JournalError> {
        Self::open_with_slots(path, snapshot_op, DEFAULT_SLOT_COUNT).await
    }

    /// [`Self::open`] with an operator-tuned index size.
    ///
    /// `slot_count` bounds how many committed-but-unsnapshotted entries the
    /// journal holds before a forced checkpoint must reclaim WAL space; the
    /// caller owns keeping it above its checkpoint margin + prepare-queue
    /// depth (validated at config load for the server `[metadata]` knob).
    ///
    /// # Errors
    /// Returns `JournalError::Io` if the WAL file cannot be opened or read,
    /// or (`InvalidInput`) if `slot_count` is zero.
    pub async fn open_with_slots(
        path: &Path,
        snapshot_op: u64,
        slot_count: usize,
    ) -> Result<Self, JournalError> {
        Self::open_with_storage(path, snapshot_op, slot_count, DiskStorage::default()).await
    }

    /// Validate the stored WAL and return its retained headers without repairing it.
    ///
    /// # Errors
    /// Returns an error if the WAL cannot be read or has an invalid or torn entry.
    #[cfg(test)]
    pub async fn inspect(
        path: &Path,
        snapshot_op: u64,
        slot_count: usize,
    ) -> Result<Vec<PrepareHeader>, JournalError> {
        let journal = Self::scan(
            FileStorage::open_read_only(path).await?,
            snapshot_op,
            slot_count,
            TailHandling::Refuse,
        )
        .await?;
        Ok(journal.iter_headers_from(0))
    }
}

impl<S> PrepareJournal<S>
where
    S: DurableStorage + Clone + 'static,
    S::File: Clone,
{
    /// [`PrepareJournal::open_with_slots`] on the given storage.
    ///
    /// # Errors
    /// Same as [`PrepareJournal::open_with_slots`].
    pub async fn open_with_storage(
        path: &Path,
        snapshot_op: u64,
        slot_count: usize,
        storage: S,
    ) -> Result<Self, JournalError> {
        if slot_count == 0 {
            return Err(JournalError::Io(io::Error::new(
                io::ErrorKind::InvalidInput,
                "journal slot_count must be non-zero",
            )));
        }
        sweep_tmp_files(&storage, &[path.with_extension("wal.tmp")]).await;
        let storage = FileStorage::open_with_storage(path, storage).await?;
        let journal = Self::scan(storage, snapshot_op, slot_count, TailHandling::Repair).await?;
        // A prior process whose fsync and rollback truncate both failed can
        // leave clean, unsynced bytes in the page cache. Rewriting and syncing
        // through a fresh file guarantees every recovered entry is durable on
        // disk before the replica can acknowledge it.
        journal.sync_recovered_entries().await?;
        Ok(journal)
    }

    async fn scan(
        storage: FileStorage<S>,
        snapshot_op: u64,
        slot_count: usize,
        mut tail: TailHandling<'_>,
    ) -> Result<Self, JournalError> {
        let file_len = storage.file_len();
        let mut headers: Vec<Option<PrepareHeader>> = vec![None; slot_count];
        let mut offsets: Vec<Option<u64>> = vec![None; slot_count];
        let mut last_op: Option<u64> = None;
        let mut unsealed_entries: u64 = 0;
        // Previous entry's `(op, checksum)`, for the parent-chain check.
        let mut chain_previous: Option<(u64, u128)> = None;
        let mut pos: u64 = 0;
        // Reused 16-aligned scratch (PrepareHeader has u128 fields). Avoids
        // per-iteration 4 KiB-aligned alloc; bytes never become a `Message`.
        let mut aligned = Owned::<16>::zeroed(HEADER_SIZE);
        let mut header_buf = Vec::with_capacity(HEADER_SIZE);
        let mut body_buf = Vec::new();

        while pos + HEADER_SIZE as u64 <= file_len {
            // Read the 256-byte header
            header_buf = storage.read_into_at(pos, HEADER_SIZE, header_buf).await?;
            let header = match decode_entry_header(&mut aligned, &header_buf) {
                Ok(header) => header,
                Err(reason) => {
                    tail.damaged(&storage, pos, reason).await?;
                    break;
                }
            };

            let entry_size = u64::from(header.size);

            // Check if the full entry fits
            if pos + entry_size > file_len {
                tail.damaged(&storage, pos, "truncated entry at tail")
                    .await?;
                break;
            }

            // Verify the body integrity field the primary sealed at prepare-build
            // (`checksum_body`, XxHash3_64 over the payload past the header,
            // replicated verbatim so it agrees on every replica), catching a body
            // bit-flip that leaves the header structurally valid. A completed entry
            // after the corrupt one means interior bit-rot and refuses boot below;
            // only a genuine torn tail is truncated. An unsealed entry has nothing to
            // verify against and is skipped, not rejected: see
            // [`CHECKSUM_BODY_UNSEALED`].
            //
            // The header's own integrity field is checked first, since a flipped
            // header field is the more dangerous of the two: recovery derives
            // `commit_watermark = max(header.commit)`, so a corrupted `commit` applies
            // uncommitted ops as committed, diverging from the group. `size` and `op`
            // are equally load-bearing for the scan itself.
            if !valid_header_checksum(&header) {
                if pos + entry_size < file_len {
                    return Err(Self::interior_header_damage(
                        pos, entry_size, file_len, &header,
                    ));
                }
                tail.damaged(&storage, pos, "prepare header checksum mismatch at tail")
                    .await?;
                break;
            }

            // The hash chain, checked only where meaningful: consecutive ops with both
            // ends sealed. A gap means compaction dropped the predecessor, and an
            // unsealed end has nothing to chain from, so neither is evidence of damage.
            if let Some((previous_op, previous_checksum)) = chain_previous
                && breaks_chain(previous_op, previous_checksum, &header)
            {
                if pos + entry_size < file_len {
                    return Err(Self::interior_chain_break(
                        pos,
                        entry_size,
                        file_len,
                        &header,
                        previous_op,
                        previous_checksum,
                    ));
                }
                tail.damaged(&storage, pos, "prepare parent chain break at tail")
                    .await?;
                break;
            }
            chain_previous = Some((header.op, header.checksum));

            if header.checksum_body == CHECKSUM_BODY_UNSEALED {
                // Skip the body read too, so a WAL written entirely by a pre-sealing
                // build scans without touching its payload.
                unsealed_entries += 1;
            } else if !Self::verify_scanned_body(
                &storage,
                pos,
                entry_size,
                file_len,
                &header,
                &mut body_buf,
                &mut tail,
            )
            .await?
            {
                break;
            }

            last_op = Self::index_scanned_entry(
                &mut headers,
                &mut offsets,
                last_op,
                header,
                pos,
                snapshot_op,
                slot_count,
            )?;

            pos += entry_size;
        }

        // A whole header at this position already produced its own diagnostic.
        if pos < file_len && file_len - pos < HEADER_SIZE as u64 {
            tail.damaged(&storage, pos, "leftover bytes shorter than a header")
                .await?;
        }

        Ok(Self {
            storage,
            headers: RefCell::new(headers),
            offsets: RefCell::new(offsets),
            last_op: Cell::new(last_op),
            snapshot_op: Cell::new(snapshot_op),
            poisoned: OnceCell::new(),
            drain_in_flight: Cell::new(false),
            temporary_file_gate: Arc::new(Mutex::new(())),
            slot_count,
            unsealed_entries,
        })
    }

    /// Read and verify one sealed entry body into the reused `body_buf`.
    /// Returns `Ok(true)` if the body verified, `Ok(false)` if a torn tail was
    /// truncated and scanning must stop, or `Err` on interior corruption / I/O
    /// error.
    async fn verify_scanned_body(
        storage: &FileStorage<S>,
        pos: u64,
        entry_size: u64,
        file_len: u64,
        header: &PrepareHeader,
        body_buf: &mut Vec<u8>,
        tail: &mut TailHandling<'_>,
    ) -> Result<bool, JournalError> {
        let reused = std::mem::take(body_buf);
        *body_buf = storage
            .read_into_at(
                pos + HEADER_SIZE as u64,
                header.size as usize - HEADER_SIZE,
                reused,
            )
            .await?;
        if valid_body_checksum(header, body_buf) {
            return Ok(true);
        }
        // The header passed the structural checks above, so `entry_size` is
        // trustworthy. Bytes following this entry mean a later append completed
        // after it, so this is interior bit-rot of a durable entry, NOT a torn
        // tail: one append+fsync per entry means a torn write can only be the
        // final entry. Truncating forward would discard the committed entries
        // that follow, so refuse boot.
        if pos + entry_size < file_len {
            return Err(Self::interior_body_damage(
                pos, entry_size, file_len, header,
            ));
        }
        tail.damaged(storage, pos, "prepare body checksum mismatch at tail")
            .await?;
        Ok(false)
    }

    /// Index an entry the scan verified, at `pos`, and return the new highest
    /// op. Refuses, as append does, an entry whose slot holds another op that
    /// is not snapshotted.
    fn index_scanned_entry(
        headers: &mut [Option<PrepareHeader>],
        offsets: &mut [Option<u64>],
        mut last_op: Option<u64>,
        header: PrepareHeader,
        pos: u64,
        snapshot_op: u64,
        slot_count: usize,
    ) -> Result<Option<u64>, JournalError> {
        let slot = slot_for_op(header.op, slot_count);

        // Match append's collision fence while rebuilding the index. Reopening
        // with fewer configured slots can otherwise hide an unsnapshotted op
        // even though its bytes remain in the WAL. A duplicate op deliberately
        // keeps the latest entry, a snapshotted op is safe to evict, and a
        // checkpointed entry following a live one in the same slot (for example
        // after `order_for_scan` or an index resize) leaves the live entry in
        // place instead of blocking restart.
        if let Some(existing) = headers[slot]
            && existing.op != header.op
            && existing.op > snapshot_op
        {
            if header.op <= snapshot_op {
                return Ok(last_op);
            }
            return Err(JournalError::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "journal slot collision while rebuilding the index: op {} and \
                 unsnapshotted op {} map to slot {slot} with slot_count={slot_count} \
                 (snapshot_op={snapshot_op}); restore the previous \
                 metadata.journal_slots value or checkpoint before shrinking it",
                    header.op, existing.op,
                ),
            )));
        }
        headers[slot] = Some(header);
        offsets[slot] = Some(pos);

        match last_op {
            Some(current) if header.op > current => last_op = Some(header.op),
            None => last_op = Some(header.op),
            _ => {}
        }
        Ok(last_op)
    }

    /// Boot refusal for a header that fails its checksum with complete entries
    /// after it: interior damage, not a torn tail.
    fn interior_header_damage(
        pos: u64,
        entry_size: u64,
        file_len: u64,
        header: &PrepareHeader,
    ) -> JournalError {
        JournalError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "interior WAL corruption at pos {pos} (op {}, operation {:?}): \
                 prepare header checksum mismatch with {} bytes of entries \
                 following; refusing to truncate and discard the committed suffix",
                header.op,
                header.operation,
                file_len - (pos + entry_size),
            ),
        ))
    }

    /// Boot refusal for an entry that does not chain to its predecessor with
    /// complete entries after it.
    fn interior_chain_break(
        pos: u64,
        entry_size: u64,
        file_len: u64,
        header: &PrepareHeader,
        previous_op: u64,
        previous_checksum: u128,
    ) -> JournalError {
        JournalError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "interior WAL corruption at pos {pos}: op {} does not chain to op \
                 {previous_op} (parent {} != {previous_checksum}) with {} bytes of \
                 entries following; refusing to truncate and discard the committed \
                 suffix",
                header.op,
                header.parent,
                file_len - (pos + entry_size),
            ),
        ))
    }

    /// Boot refusal for a body that fails its checksum with complete entries
    /// after it: interior damage, not a torn tail.
    fn interior_body_damage(
        pos: u64,
        entry_size: u64,
        file_len: u64,
        header: &PrepareHeader,
    ) -> JournalError {
        JournalError::Io(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "interior WAL corruption at pos {pos} (op {}, operation {:?}): \
                 prepare body checksum mismatch with {} bytes of entries \
                 following; refusing to truncate and discard the committed suffix",
                header.op,
                header.operation,
                file_len - (pos + entry_size),
            ),
        ))
    }

    /// Return headers with `op >= from_op`, sorted by op.
    pub fn iter_headers_from(&self, from_op: u64) -> Vec<PrepareHeader> {
        let headers = self.headers.borrow();
        let mut result: Vec<PrepareHeader> = headers
            .iter()
            .filter_map(|slot| slot.filter(|h| h.op >= from_op))
            .collect();
        result.sort_unstable_by_key(|h| h.op);
        result
    }

    /// Highest op number in the index, or `None` if empty.
    pub const fn last_op(&self) -> Option<u64> {
        self.last_op.get()
    }

    /// Current snapshot watermark: entries at or below it are evictable.
    pub const fn snapshot_op(&self) -> u64 {
        self.snapshot_op.get()
    }

    /// How many entries the opening scan replayed unverified
    /// (`CHECKSUM_BODY_UNSEALED`). `0` once every producer seals; the boot path
    /// warns while it is not, so the fail-open stretch is visible to an operator.
    pub const fn unsealed_entry_count(&self) -> u64 {
        self.unsealed_entries
    }

    /// Advance the snapshot watermark. The caller must ensure `op` is
    /// monotonically increasing and corresponds to a durable snapshot.
    ///
    /// # Panics
    /// Panics if `op` is less than the current snapshot watermark.
    pub fn set_snapshot_op(&self, op: u64) {
        assert!(
            op >= self.snapshot_op.get(),
            "snapshot_op must be monotonically increasing: {} -> {}",
            self.snapshot_op.get(),
            op
        );
        self.snapshot_op.set(op);
    }

    /// Access the underlying storage (for fsync in tests, etc.).
    pub const fn storage_ref(&self) -> &FileStorage<S> {
        &self.storage
    }

    /// Stage name at which the journal was poisoned, if any. `None`
    /// means healthy. Returned as a `&'static str` so callers in
    /// non-IO paths (diagnostics, `Debug`) can read it without an
    /// `io::Error` clone.
    pub fn poison_reason(&self) -> Option<&'static str> {
        self.poisoned.get().map(|p| p.stage)
    }

    /// Operator-facing description of the poison state, carrying the failing
    /// stage, WAL path, and original `io::Error`. `None` while healthy.
    pub fn poison_report(&self) -> Option<String> {
        let state = self.poisoned.get()?;
        Some(format!(
            "\"{}\" on {}: {}",
            state.stage,
            self.storage.path().display(),
            state.source,
        ))
    }

    /// Build an `io::Error` representing the current poison state. The
    /// caller is expected to have already established that the journal
    /// is poisoned; the embedded `source.kind()` propagates the original
    /// kernel error (`ENOSPC`, `EIO`, ...) so the operator sees more
    /// than a generic poison marker.
    fn poisoned_io_error(state: &PoisonState) -> io::Error {
        io::Error::new(
            state.source.kind(),
            format!("journal poisoned at {}: {}", state.stage, state.source),
        )
    }

    /// Record the first poison cause (subsequent calls are silently
    /// ignored - the journal is already dead) and build the descriptive
    /// `io::Error` callers return up the stack. Consumes `source` so the
    /// original kernel error is preserved in the cell for forensics
    /// rather than discarded after the immediate return.
    fn poison(&self, stage: &'static str, source: io::Error) -> io::Error {
        let kind = source.kind();
        let msg = format!("journal poisoned at {stage}: {source}");
        // A second poison keeps the first cause.
        let _: Option<()> = self.poisoned.set(PoisonState { stage, source }).ok();
        io::Error::new(kind, msg)
    }

    #[cfg(test)]
    pub(crate) fn force_poison(&self, reason: &'static str) {
        // A second poison keeps the first cause.
        let _: Option<()> = self
            .poisoned
            .set(PoisonState {
                stage: reason,
                source: io::Error::other(reason),
            })
            .ok();
    }

    /// Async entry read for recovery.
    ///
    /// Returns `Ok(None)` if the op is not in the index.
    ///
    /// # Errors
    /// Returns an I/O error if the read fails or the entry is malformed.
    /// Returns `io::ErrorKind::InvalidData` if the bytes at the indexed
    /// offset are another entry.
    /// Returns an `io::ErrorKind::Other` error if the journal is
    /// poisoned; the in-memory index and the on-disk layout disagree
    /// and the stored offsets cannot be trusted.
    pub async fn entry_at(
        &self,
        header: &PrepareHeader,
    ) -> io::Result<Option<Message<PrepareHeader>>> {
        if let Some(state) = self.poisoned.get() {
            return Err(Self::poisoned_io_error(state));
        }
        let (offset, stored) = {
            let headers = self.headers.borrow();
            let offsets = self.offsets.borrow();
            let slot = slot_for_op(header.op, self.slot_count);
            let stored = match headers[slot] {
                Some(h) if h.op == header.op => h,
                _ => return Ok(None),
            };
            let Some(offset) = offsets[slot] else {
                return Ok(None);
            };
            (offset, stored)
        };
        let buf = self.storage.read_at(offset, stored.size as usize).await?;
        Ok(Some(verify_entry_bytes(&stored, &buf, offset)?))
    }

    /// Replace the WAL with the `live` entries, in the given order, and point the
    /// storage at the new file. The caller holds `drain_in_flight`, because every
    /// rewrite replaces the same WAL and rebuilds the index afterwards.
    ///
    /// A failure before the rename leaves the old WAL in place and removes the tmp
    /// file, and is `InvalidData` only when a `live` entry does not read back.
    /// Cancellation schedules cleanup of this attempt's scratch path.
    /// A failure at or after rename poisons the journal under the matching name in
    /// `stages`.
    async fn rewrite_wal(
        &self,
        live: &[(PrepareHeader, u64)],
        stages: &RewriteStages,
        verification: RewriteVerification,
    ) -> io::Result<()> {
        let wal_path = self.storage.path();
        let storage = self.storage.storage();
        let (mut tmp, guard) = TmpFileGuard::create(
            storage,
            &wal_path.with_extension("wal.tmp"),
            &self.temporary_file_gate,
        )
        .await?;
        let prepared = async {
            let mut write_pos: u64 = 0;
            let mut aligned = Owned::<16>::zeroed(HEADER_SIZE);
            let mut remaining = live;
            while let Some((first_header, first_offset)) = remaining.first() {
                let mut size = first_header.size as usize;
                let mut count = 1;
                for (header, offset) in &remaining[1..] {
                    let entry_size = header.size as usize;
                    if size.saturating_add(entry_size) > REWRITE_EXTENT_BYTES
                        || first_offset.checked_add(size as u64) != Some(*offset)
                    {
                        break;
                    }
                    size += entry_size;
                    count += 1;
                }
                let (extent, rest) = remaining.split_at(count);
                // As bytes that fail verification: a caller tells an entry that
                // does not read back from a failed write of the new WAL.
                let bytes = self
                    .storage
                    .read_at(*first_offset, size)
                    .await
                    .map_err(|error| {
                        io::Error::new(
                            io::ErrorKind::InvalidData,
                            format!("journal extent at offset {first_offset} does not read back: {error}"),
                        )
                    })?;
                if bytes.len() != size {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        format!(
                            "journal extent at offset {first_offset} has {} bytes, expected {size}",
                            bytes.len(),
                        ),
                    ));
                }
                if verification == RewriteVerification::VerifyEntries {
                    let mut slice_pos = 0;
                    for (header, old_offset) in extent {
                        let entry_len = header.size as usize;
                        verify_retained_entry_bytes(
                            header,
                            &bytes[slice_pos..slice_pos + entry_len],
                            *old_offset,
                            &mut aligned,
                        )?;
                        slice_pos += entry_len;
                    }
                }
                let _charge = DISK_USAGE.charge(size as u64);
                tmp.write(write_pos, bytes).await?;
                write_pos += size as u64;
                remaining = rest;
            }
            tmp.sync().await
        }
        .await;
        if let Err(error) = prepared {
            guard.cleanup().await;
            return Err(error);
        }
        // Before the rename, which can still take effect after its future is dropped.
        let interrupted = InterruptedIoGuard::new(&self.poisoned, stages.interrupted);
        if let Err(error) = storage.rename(guard.path(), wal_path).await {
            // Storage cannot guarantee `wal_path` stayed on the old inode if
            // `rename` reports an error after moving the directory entry.
            // Poison immediately so later writes cannot land in an unlinked fd.
            let poisoned = self.poison(stages.rename, error);
            interrupted.disarm();
            guard.cleanup().await;
            return Err(poisoned);
        }
        guard.defuse();

        // COMMIT POINT. From here on the on-disk WAL is the new one while the
        // in-memory index still describes the old layout. Every fallible step
        // below poisons the journal before returning, so the next `append`
        // cannot write at a stale `write_offset` into the orphaned old fd, and
        // the next `entry`/`entry_at` cannot serve offsets that no longer exist
        // in the new file.
        // Without the parent directory fsync the rename can be lost across a
        // power failure, and the old WAL comes back on recovery. With the
        // journal poisoned the caller learns that the rewrite is not durable.
        if let Err(error) = storage.sync_directory(self.storage.directory()).await {
            return Err(self.poison(stages.sync_parent, error));
        }

        // A failed reopen leaves the old fd, now on the orphaned pre-rename
        // inode, live inside `FileStorage` with a stale `write_offset`. Bytes
        // appended there would disappear on the next restart.
        if let Err(error) = self.storage.reopen().await {
            return Err(self.poison(stages.reopen, error));
        }
        interrupted.disarm();
        Ok(())
    }

    /// Partition indexed entries into survivors (ordered for the boot scan) and
    /// count entries matched by `remove`.
    fn partition_entries(
        &self,
        mut remove: impl FnMut(u64) -> bool,
    ) -> (Vec<(PrepareHeader, u64)>, usize) {
        let mut removed = 0usize;
        let mut live: Vec<(PrepareHeader, u64)> = Vec::new();
        {
            let headers = self.headers.borrow();
            let offsets = self.offsets.borrow();
            for slot in 0..self.slot_count {
                if let (Some(header), Some(offset)) = (&headers[slot], offsets[slot]) {
                    if remove(header.op) {
                        removed += 1;
                    } else {
                        live.push((*header, offset));
                    }
                }
            }
        }
        order_for_scan(&mut live);
        (live, removed)
    }

    /// Update slot offsets to match the rewritten `live` layout and clear every
    /// slot matched by `remove`.
    fn apply_rewritten_index(
        &self,
        live: &[(PrepareHeader, u64)],
        mut remove: impl FnMut(u64) -> bool,
    ) {
        let mut headers = self.headers.borrow_mut();
        let mut offsets = self.offsets.borrow_mut();
        let mut pos: u64 = 0;
        for (header, _) in live {
            let slot = slot_for_op(header.op, self.slot_count);
            offsets[slot] = Some(pos);
            pos += u64::from(header.size);
        }
        for slot in 0..self.slot_count {
            if let Some(header) = &headers[slot]
                && remove(header.op)
            {
                headers[slot] = None;
                offsets[slot] = None;
            }
        }
    }

    /// Rewrite and sync recovered entries into a fresh file before boot returns
    /// the journal, so cached bytes from an earlier failed writeback + failed
    /// rollback truncate cannot be acknowledged and then erased by power loss.
    async fn sync_recovered_entries(&self) -> io::Result<()> {
        let (mut live, _) = self.partition_entries(|_| false);
        if live.is_empty() {
            return Ok(());
        }
        let live_bytes: u64 = live.iter().map(|(header, _)| u64::from(header.size)).sum();
        if live_bytes == self.storage.file_len() {
            // The scan accepted this order, and a boot that recovery refuses
            // after the open must leave the WAL bytes as they were.
            live.sort_unstable_by_key(|(_, offset)| *offset);
        }
        self.rewrite_wal(
            &live,
            &RewriteStages::RECOVERY,
            RewriteVerification::AlreadyScanned,
        )
        .await?;
        self.apply_rewritten_index(&live, |_| false);
        Ok(())
    }

    /// Remove every resident entry matched by `remove` in one WAL rewrite,
    /// leaving `snapshot_op` untouched and updating `last_op`.
    async fn remove_matching(&self, mut remove: impl FnMut(u64) -> bool) -> io::Result<usize> {
        if let Some(state) = self.poisoned.get() {
            return Err(Self::poisoned_io_error(state));
        }
        // Shares the drain guard: both rewrite the same WAL
        // path, so letting them overlap would race the swap.
        if self.drain_in_flight.replace(true) {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "drain or truncate already in flight: concurrent rewrites would race the WAL",
            ));
        }
        let _guard = DrainInFlightGuard(&self.drain_in_flight);

        let (live, removed) = self.partition_entries(&mut remove);
        if removed == 0 {
            return Ok(0);
        }

        self.rewrite_wal(
            &live,
            &RewriteStages::TRUNCATE_FROM,
            RewriteVerification::VerifyEntries,
        )
        .await?;

        // `snapshot_op` is deliberately untouched.
        self.apply_rewritten_index(&live, &mut remove);
        // Unlike a prefix drain, removing entries can move the head.
        self.last_op
            .set(live.iter().map(|(header, _)| header.op).max());

        Ok(removed)
    }

    /// Cut an append whose fsync failed off the WAL and return its error.
    ///
    /// The kernel reports the failure once and keeps the lost pages readable. An
    /// append behind them would leave a hole on the disk, and a restarted process
    /// would read the entry back. Poisons the journal when the bytes cannot go.
    /// The caller keeps its [`InterruptedIoGuard`] armed across this call so
    /// cancelling the rollback truncate poisons the journal too.
    async fn undo_append(
        &self,
        offset: u64,
        header: &PrepareHeader,
        error: io::Error,
    ) -> io::Error {
        if self.storage.file_len() != offset + u64::from(header.size) {
            return self.poison("append: fsync below a later append", error);
        }
        match self.storage.truncate(offset).await {
            Ok(()) => error,
            Err(truncate_error) => {
                self.poison("append: truncate after a failed fsync", truncate_error)
            }
        }
    }
}

impl<S> Journal for PrepareJournal<S>
where
    S: DurableStorage + Clone + 'static,
    S::File: Clone,
{
    fn last_op(&self) -> Option<u64> {
        self.last_op.get()
    }

    /// Preserve entries outside the repair range and leave removed ops refillable.
    ///
    /// # Errors
    /// I/O error if the rewrite fails. At or past the rename the journal is poisoned
    /// on any failure, as in `drain`: serving a pre-truncation offset or appending at
    /// a stale `write_offset` is worse than a hard stop. Ops are 1-based.
    async fn remove_range(&self, ops: RangeInclusive<u64>) -> io::Result<usize> {
        if *ops.start() == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "journal removal requires 1-based operations",
            ));
        }
        self.remove_matching(|op| ops.contains(&op)).await
    }

    async fn remove_ops(&self, ops: &[u64]) -> io::Result<usize> {
        if ops.is_empty() {
            return Ok(0);
        }
        let mut sorted = ops.to_vec();
        sorted.sort_unstable();
        sorted.dedup();
        if sorted[0] == 0 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "journal removal requires 1-based operations",
            ));
        }
        self.remove_matching(|op| sorted.binary_search(&op).is_ok())
            .await
    }

    type Header = PrepareHeader;
    type Entry = Message<PrepareHeader>;
    type HeaderRef<'a> = Ref<'a, PrepareHeader>;

    fn poison_reason(&self) -> Option<&'static str> {
        Self::poison_reason(self)
    }

    fn poison_report(&self) -> Option<String> {
        Self::poison_report(self)
    }

    fn snapshot_op(&self) -> u64 {
        Self::snapshot_op(self)
    }

    fn set_snapshot_op(&self, op: u64) {
        Self::set_snapshot_op(self, op);
    }

    fn header(&self, idx: usize) -> Option<Self::HeaderRef<'_>> {
        let headers = self.headers.borrow();
        Ref::filter_map(headers, |h| {
            let slot = slot_for_op(idx as u64, self.slot_count);
            let header = h[slot].as_ref()?;
            if header.op == idx as u64 {
                Some(header)
            } else {
                None
            }
        })
        .ok()
    }

    #[expect(
        clippy::cast_possible_truncation,
        reason = "`Journal::header` takes the op as a usize, which holds every op on the \
                  64-bit targets the server builds for"
    )]
    fn previous_header(&self, header: &Self::Header) -> Option<Self::HeaderRef<'_>> {
        if header.op == 0 {
            return None;
        }
        self.header((header.op - 1) as usize)
    }

    fn slot_count(&self) -> Option<usize> {
        Some(self.slot_count)
    }

    fn ops_below(&self, op: u64) -> Vec<u64> {
        let mut ops: Vec<u64> = self
            .headers
            .borrow()
            .iter()
            .flatten()
            .map(|header| header.op)
            .filter(|held| (1..op).contains(held))
            .collect();
        ops.sort_unstable();
        ops
    }

    fn remaining_capacity(&self) -> Option<usize> {
        let Some(last) = self.last_op.get() else {
            return Some(self.slot_count);
        };
        let snapshot = self.snapshot_op.get();
        if last <= snapshot {
            return Some(self.slot_count);
        }
        #[expect(
            clippy::cast_possible_truncation,
            reason = "usize holds every op distance on the 64-bit targets the server builds for"
        )]
        let used = (last - snapshot) as usize;
        Some(self.slot_count.saturating_sub(used))
    }

    /// Remove entries with ops in `ops` from the journal without reading
    /// them, returning how many were removed.
    ///
    /// Internally advances the snapshot watermark to `end_op` so that
    /// future appends treat drained slots as safe to overwrite. Rewrites
    /// the WAL file keeping only entries outside the drained range.
    async fn drain(&self, ops: RangeInclusive<u64>) -> io::Result<usize> {
        if let Some(state) = self.poisoned.get() {
            return Err(Self::poisoned_io_error(state));
        }
        // Overlapping drains would read stale offsets through the winner's
        // reopened fd. Refuse them before any WAL bytes move.
        if self.drain_in_flight.replace(true) {
            return Err(io::Error::new(
                io::ErrorKind::ResourceBusy,
                "drain already in flight: concurrent drains would race the WAL rewrite",
            ));
        }
        let _drain_guard = DrainInFlightGuard(&self.drain_in_flight);
        let end_op = *ops.end();

        let (live, drained) = self.partition_entries(|op| ops.contains(&op));

        self.rewrite_wal(
            &live,
            &RewriteStages::DRAIN,
            RewriteVerification::VerifyEntries,
        )
        .await?;

        // Advance the snapshot watermark only AFTER `rewrite_wal` made the
        // new WAL durable. Advancing earlier would leave `snapshot_op` past
        // entries still present on disk on any `?` failure above, letting
        // a future `append()` pass the slot collision check at
        // `existing.op <= snapshot_op` and silently evict a live entry
        // from the index. The entry would survive on disk but become
        // unreachable, stalling `RetransmitPrepares` until view change.
        if end_op > self.snapshot_op.get() {
            self.snapshot_op.set(end_op);
        }

        // Rebuild offsets for the compacted layout and clear drained slots.
        self.apply_rewritten_index(&live, |op| ops.contains(&op));

        Ok(drained)
    }

    async fn append(&self, entry: Self::Entry) -> io::Result<()> {
        debug_assert!(
            !self.drain_in_flight.get(),
            "append while a drain or remove_range rewrites the WAL: the new file would lack \
             the entry. The caller must keep the two apart, as the metadata journal_gate does"
        );
        if let Some(state) = self.poisoned.get() {
            return Err(Self::poisoned_io_error(state));
        }
        let header = *entry.header();
        let slot = slot_for_op(header.op, self.slot_count);

        // Reject a buffer with slack for the same reason as the slot-collision check
        // below: before it reaches disk. `Message::try_from` permits `len >= size`, and
        // `write_append` writes the WHOLE buffer, so slack would land on disk while the
        // scan's checksum verification and its `pos += entry_size` walk both use
        // `header.size`. The producer seals the whole buffer today, which makes an
        // over-length entry a loud checksum failure rather than a silent one, but the
        // seal is an integrity field and not the place to enforce framing.
        if entry.as_slice().len() != header.size as usize {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "journal entry buffer is {} bytes but its header claims {}: \
                     the slack would be written to disk and mis-frame the scan",
                    entry.as_slice().len(),
                    header.size,
                ),
            ));
        }

        // Slot collision must be detected BEFORE `write_append + fsync`:
        // a post-fsync panic would leave bytes durably on disk, and the
        // recovery scan on the next boot would re-hit the same collision,
        // turning a single shard fault into a cluster-wide bootloop.
        {
            let headers = self.headers.borrow();
            if let Some(existing) = &headers[slot]
                && existing.op > self.snapshot_op.get()
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!(
                        "journal slot collision: appending op {} would evict op {} \
                         which has not been snapshotted (snapshot_op={})",
                        header.op,
                        existing.op,
                        self.snapshot_op.get(),
                    ),
                ));
            }
        }

        // `truncate_or_fail` classifies any post-`pos` trailing region
        // larger than `MAX_ENTRY_SIZE` as mid-file damage rather than a
        // torn tail. That classification is only sound because this WAL
        // appends exactly one entry per `append` + fsync. A
        // batched-append regression that wrote more than one entry's
        // worth of bytes per fsync would let a crash leave a torn tail
        // many entries wide, and `truncate_or_fail` would silently
        // discard committed entries. Pin the invariant here so any such
        // regression trips in debug/test builds before reaching prod.
        debug_assert!(
            u64::from(header.size) <= MAX_ENTRY_SIZE,
            "WAL invariant: append must write at most MAX_ENTRY_SIZE bytes; \
             truncate_or_fail relies on this (got {} bytes)",
            header.size
        );
        // Hand the message's owned aligned buffer straight to compio: avoids a
        // per-append heap alloc + memcpy of up to MAX_ENTRY_SIZE bytes on the
        // consensus replicate hot path. `Owned` already implements `IoBuf`, so
        // `write_append` consumes it without copying, reserving its file
        // offset synchronously and returning it so the index records the
        // exact bytes written even when two appends interleave.
        //
        // Arm the poison guard before the reservation: dropping the future
        // during the write, sync, or rollback truncate can leave a hole or a
        // stray truncate worker that would corrupt or erase a later append.
        let before_offset = self.storage.file_len();
        let mut interrupted = InterruptedIoGuard::new(
            &self.poisoned,
            "append: dropped before completion or rollback",
        );
        let offset = match self.storage.write_append(entry.into_owned()).await {
            Ok(offset) => offset,
            Err(error) => {
                let result = if self.storage.file_len() == before_offset {
                    error
                } else {
                    self.poison("append: write failed below a later append", error)
                };
                interrupted.disarm();
                return Err(result);
            }
        };
        if let Err(error) = self.storage.fsync().await {
            interrupted.set_stage("append: rollback dropped before completion");
            let result = self.undo_append(offset, &header, error).await;
            interrupted.disarm();
            return Err(result);
        }
        interrupted.disarm();
        // The failed fsync of another append took the only report of this
        // entry's lost pages.
        if let Some(state) = self.poisoned.get() {
            return Err(Self::poisoned_io_error(state));
        }

        let mut headers = self.headers.borrow_mut();
        let mut offsets = self.offsets.borrow_mut();
        headers[slot] = Some(header);
        offsets[slot] = Some(offset);

        match self.last_op.get() {
            Some(current) if header.op > current => self.last_op.set(Some(header.op)),
            None => self.last_op.set(Some(header.op)),
            _ => {}
        }

        Ok(())
    }

    async fn entry(&self, header: &Self::Header) -> Option<Self::Entry> {
        if self.poisoned.get().is_some() {
            return None;
        }
        let (stored, offset) = {
            let headers = self.headers.borrow();
            let offsets = self.offsets.borrow();
            let slot = slot_for_op(header.op, self.slot_count);
            let stored = headers[slot]?;
            if stored.op != header.op {
                return None;
            }
            (stored, offsets[slot]?)
        };

        let buffer = self
            .storage
            .read_at(offset, stored.size as usize)
            .await
            .ok()?;
        verify_entry_bytes(&stored, &buffer, offset).ok()
    }
}

impl<S> JournalHandle for PrepareJournal<S>
where
    S: DurableStorage + Clone + 'static,
    S::File: Clone,
{
    type Target = Self;

    fn handle(&self) -> &Self::Target {
        self
    }
}

#[cfg(test)]
#[expect(
    clippy::cast_possible_truncation,
    clippy::cast_sign_loss,
    reason = "test ops and entry sizes are small constants"
)]
#[expect(
    unused_results,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    clippy::shadow_unrelated,
    reason = "test code discards results it does not check and reuses names for each step"
)]
mod tests {
    use super::*;
    use iggy_binary_protocol::consensus::Operation;
    use std::fs::Permissions;
    use std::os::unix::fs::PermissionsExt;
    use tempfile::tempdir;

    mod contract;
    use contract::UnreadableDir;

    /// An entry as the primary's `project` produces it: body checksum sealed.
    fn make_prepare(op: u64, body_size: usize) -> Message<PrepareHeader> {
        make_entry(op, body_size, |body| u128::from(XxHash3_64::oneshot(body)))
    }

    /// An entry as a pre-sealing build wrote it, or as a pre-sealing primary
    /// still replicates it: `checksum_body == 0`.
    fn make_unsealed_prepare(op: u64, body_size: usize) -> Message<PrepareHeader> {
        make_entry(op, body_size, |_| CHECKSUM_BODY_UNSEALED)
    }

    fn make_entry(
        op: u64,
        body_size: usize,
        seal: impl FnOnce(&[u8]) -> u128,
    ) -> Message<PrepareHeader> {
        let total_size = HEADER_SIZE + body_size;
        let mut buffer = Owned::<MESSAGE_ALIGN>::zeroed(total_size);

        // Recognizable pattern, then seal over it so the scan accepts the entry.
        for (i, byte) in buffer.as_mut_slice()[HEADER_SIZE..].iter_mut().enumerate() {
            *byte = (op as u8).wrapping_add(i as u8);
        }
        let checksum_body = seal(&buffer.as_slice()[HEADER_SIZE..]);

        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut buffer.as_mut_slice()[..HEADER_SIZE],
        );
        header.size = total_size as u32;
        header.command = Command::Prepare;
        header.op = op;
        header.operation = Operation::CreateStream;
        header.checksum_body = checksum_body;

        Message::try_from(buffer).unwrap()
    }

    /// A prepare with both integrity fields sealed and its parent chained, as a live
    /// producer writes them. `make_entry` leaves `checksum` zero, read as unsealed.
    fn make_identity_sealed_prepare(
        op: u64,
        body_size: usize,
        parent: u128,
    ) -> Message<PrepareHeader> {
        let mut message = make_prepare(op, body_size);
        let bytes = message.as_mut_slice();
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(&mut bytes[..HEADER_SIZE]);
        header.parent = parent;
        header.view = 1;
        let checksum = header.identity_checksum();
        header.checksum = checksum;
        message
    }

    /// Byte offset of `field_offset` within the entry for `op`, at a fixed stride.
    const fn header_field_offset(op: u64, body_size: usize, field_offset: usize) -> usize {
        (op as usize - 1) * (HEADER_SIZE + body_size) + field_offset
    }

    #[test]
    fn given_a_complete_first_prepare_when_reading_should_follow_recovery_checks_without_modifying_it()
     {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.wal");
        let entry = make_identity_sealed_prepare(1, 64, 0);
        std::fs::write(&path, entry.as_slice()).unwrap();
        let header = find_prepare_header(&path, 1).unwrap().header.unwrap();
        assert_eq!(header.op, 1);
        assert_eq!(header.operation, Operation::CreateStream);
        assert_eq!(std::fs::read(&path).unwrap(), entry.as_slice());
        let unsealed = make_unsealed_prepare(1, 64);
        std::fs::write(&path, unsealed.as_slice()).unwrap();
        assert_eq!(find_prepare_header(&path, 1).unwrap().header.unwrap().op, 1);
        assert_eq!(std::fs::read(&path).unwrap(), unsealed.as_slice());
    }

    #[test]
    fn given_reordered_prepares_when_finding_an_op_should_return_the_latest_complete_entry() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.wal");
        let entries = [
            make_identity_sealed_prepare(2, 64, 0),
            make_identity_sealed_prepare(1, 64, 0),
            make_identity_sealed_prepare(1, 128, 0),
            make_identity_sealed_prepare(3, 64, 0),
        ];
        let bytes: Vec<_> = entries
            .iter()
            .flat_map(|entry| entry.as_slice().iter().copied())
            .collect();
        std::fs::write(&path, &bytes).unwrap();
        let found = find_prepare_header(&path, 1).unwrap();
        assert!(found.has_entries);
        assert_eq!(found.header.unwrap().checksum, entries[2].header().checksum);
        let missing = find_prepare_header(&path, 4).unwrap();
        assert!(missing.has_entries);
        assert!(missing.header.is_none());
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
    }

    #[test]
    fn given_an_unverified_first_prepare_when_reading_should_leave_recovery_to_the_journal_scan() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.wal");
        let entry = make_identity_sealed_prepare(1, 64, 0);
        let mut invalid_entries = vec![
            Vec::new(),
            vec![0u8; HEADER_SIZE],
            entry.as_slice()[..HEADER_SIZE - 1].to_vec(),
            entry.as_slice()[..HEADER_SIZE + 63].to_vec(),
        ];
        for size in [
            u32::try_from(HEADER_SIZE - 1).unwrap(),
            u32::try_from(MAX_ENTRY_SIZE + 1).unwrap(),
        ] {
            let mut invalid_size = entry.deep_copy();
            let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut invalid_size.as_mut_slice()[..HEADER_SIZE],
            );
            header.size = size;
            header.checksum = header.identity_checksum();
            invalid_entries.push(invalid_size.as_slice().to_vec());
        }
        for (offset, value) in [
            (std::mem::offset_of!(PrepareHeader, checksum), 0xFF),
            (std::mem::offset_of!(PrepareHeader, command), 0),
            (std::mem::offset_of!(PrepareHeader, size), 0),
            (std::mem::offset_of!(PrepareHeader, operation), 0xFF),
            (HEADER_SIZE, 0xFF),
        ] {
            let mut corrupt = entry.as_slice().to_vec();
            corrupt[offset] ^= value;
            if value == 0 {
                corrupt[offset] = 0;
            }
            invalid_entries.push(corrupt);
        }
        assert!(find_prepare_header(&path, 1).unwrap().header.is_none());
        assert!(!path.exists());
        for bytes in invalid_entries {
            std::fs::write(&path, &bytes).unwrap();
            assert!(find_prepare_header(&path, 1).unwrap().header.is_none());
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
        }
    }

    /// Boot reads an empty result as a fresh node, so a WAL it cannot open
    /// must fail instead.
    #[test]
    fn given_a_wal_that_cannot_be_opened_when_finding_an_op_should_return_the_error() {
        let directory = tempfile::tempdir().unwrap();
        let file = directory.path().join("file");
        std::fs::write(&file, []).unwrap();
        assert!(find_prepare_header(&file.join("journal.wal"), 1).is_err());
    }

    #[test]
    fn given_cancelled_temporary_open_when_retrying_should_finish_cleanup_before_reuse() {
        let runtime = server_common::executor::create_shard_executor().unwrap();
        runtime.block_on(async {
            let directory = tempfile::tempdir().unwrap();
            let base = directory.path().join("journal.wal.tmp");
            let gate = Arc::new(Mutex::new(()));
            let storage = DiskStorage::default();
            let mut cancelled = Box::pin(TmpFileGuard::create(&storage, &base, &gate));
            assert!(futures::poll!(&mut cancelled).is_pending());
            drop(cancelled);

            let (file, guard) = TmpFileGuard::create(&storage, &base, &gate).await.unwrap();
            let old_path = guard.path().to_path_buf();
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 1);
            drop(file);
            drop(guard);

            let (file, replacement) = TmpFileGuard::create(&storage, &base, &gate).await.unwrap();
            assert_ne!(replacement.path(), old_path);
            assert!(!old_path.exists());
            assert!(replacement.path().exists());
            drop(file);
            replacement.cleanup().await;
            assert_eq!(std::fs::read_dir(directory.path()).unwrap().count(), 0);
        });
    }

    #[compio::test]
    async fn given_crash_scratch_when_opening_journal_should_remove_only_owned_temporary_files() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("journal.wal");
        let orphan = directory.path().join("journal.wal.tmp.7-11");
        let legacy = directory.path().join("journal.wal.tmp");
        // An owned name needs both a process id and a sequence number.
        let unrelated = ["backup", "x-11", "7-y"]
            .map(|suffix| directory.path().join(format!("journal.wal.tmp.{suffix}")));
        std::fs::write(&orphan, b"incomplete").unwrap();
        std::fs::write(&legacy, b"legacy incomplete").unwrap();
        for file in &unrelated {
            std::fs::write(file, b"keep").unwrap();
        }
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(journal.last_op(), None);
        assert!(!orphan.exists());
        assert!(!legacy.exists());
        for file in &unrelated {
            assert_eq!(std::fs::read(file).unwrap(), b"keep");
        }
    }

    #[compio::test]
    async fn truncate_from_removes_the_suffix_and_keeps_the_snapshot_floor() {
        // The property that makes this not-a-drain: the floor must not move, or the
        // removed ops become evictable and repair can never put them back.
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        for op in 1..=5u64 {
            journal
                .append(make_prepare(op, 64).deep_copy())
                .await
                .unwrap();
        }
        assert_eq!(journal.last_op(), Some(5));
        let floor_before = journal.snapshot_op();

        let removed = journal.truncate_from(3).await.unwrap();
        assert_eq!(removed, 3, "ops 3, 4 and 5 must go");
        assert_eq!(
            journal.snapshot_op(),
            floor_before,
            "truncating a suffix must not advance the snapshot floor"
        );
        assert_eq!(
            journal.last_op(),
            Some(2),
            "the head follows the truncation"
        );
        for op in 1..=2u64 {
            assert!(
                journal.header(op as usize).is_some(),
                "op {op} must survive"
            );
        }
        for op in 3..=5u64 {
            assert!(
                journal.header(op as usize).is_none(),
                "op {op} must be gone"
            );
        }
    }

    #[compio::test]
    async fn truncate_from_leaves_a_refillable_range() {
        // The whole point: after truncation the ops can be appended again. A raised
        // floor would either reject that or silently evict a live entry.
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        for op in 1..=4u64 {
            journal
                .append(make_prepare(op, 64).deep_copy())
                .await
                .unwrap();
        }
        journal.truncate_from(3).await.unwrap();

        for op in 3..=4u64 {
            journal
                .append(make_prepare(op, 64).deep_copy())
                .await
                .expect("a truncated op must be appendable again");
        }
        assert_eq!(journal.last_op(), Some(4));
        assert!(journal.header(3).is_some());
        assert!(journal.header(4).is_some());
    }

    #[compio::test]
    async fn given_a_repair_gap_when_rewriting_and_reopening_should_preserve_and_refill_both_sides()
    {
        const HEAD: u64 = 5;
        const GAP: u64 = 3;
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let mut parent = 0;
        let entries: Vec<_> = (1..=HEAD)
            .map(|op| {
                let entry = make_identity_sealed_prepare(op, BODY, parent);
                parent = entry.header().checksum;
                entry
            })
            .collect();
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            for entry in &entries {
                journal.append(entry.deep_copy()).await.unwrap();
            }
            assert_eq!(journal.remove_range(GAP..=GAP).await.unwrap(), 1);
        }
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            assert_eq!(journal.snapshot_op(), 0);
            assert_eq!(journal.last_op(), Some(HEAD));
            assert!(journal.header(GAP as usize).is_none());
            for entry in entries.iter().filter(|entry| entry.header().op != GAP) {
                let header = *journal.header(entry.header().op as usize).unwrap();
                assert_eq!(
                    journal.entry(&header).await.unwrap().as_slice(),
                    entry.as_slice()
                );
            }
            journal
                .append(entries[GAP as usize - 1].deep_copy())
                .await
                .unwrap();
        }
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        for entry in &entries {
            let header = *journal.header(entry.header().op as usize).unwrap();
            assert_eq!(
                journal.entry(&header).await.unwrap().as_slice(),
                entry.as_slice()
            );
        }
    }

    #[compio::test]
    async fn given_a_divergent_run_when_its_removal_stops_around_the_rename_should_keep_the_canonical_tail()
     {
        const FIRST: u64 = 3;
        const LAST: u64 = 34;
        const HEAD: u64 = LAST + 6;
        const BODY: usize = 64;
        let mut parent = 0;
        let entries: Vec<_> = (1..=HEAD)
            .map(|op| {
                let entry = make_identity_sealed_prepare(op, BODY, parent);
                parent = entry.header().checksum;
                entry
            })
            .collect();

        for renamed in [false, true] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("journal.wal");
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            for entry in &entries {
                journal.append(entry.deep_copy()).await.unwrap();
            }
            if renamed {
                let Some(unreadable) = UnreadableDir::new(dir.path()) else {
                    return;
                };
                journal
                    .remove_range(FIRST..=LAST)
                    .await
                    .expect_err("the directory sync after the rename must fail");
                drop(unreadable);
            } else {
                let mut removal = Box::pin(journal.remove_range(FIRST..=LAST));
                assert!(futures::poll!(&mut removal).is_pending());
                drop(removal);
            }
            drop(journal);

            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            assert_eq!(journal.last_op(), Some(HEAD));
            for entry in &entries {
                let op = entry.header().op;
                let held = journal.header(op as usize).map(|header| *header);
                if renamed && (FIRST..=LAST).contains(&op) {
                    assert_eq!(held, None, "op {op} went with the renamed WAL");
                    continue;
                }
                let header = held.unwrap_or_else(|| panic!("op {op} must survive"));
                assert_eq!(
                    journal.entry(&header).await.unwrap().as_slice(),
                    entry.as_slice()
                );
            }
        }
    }

    #[compio::test]
    async fn truncate_from_survives_reopen() {
        // The rewrite has to be durable, not just reflected in the index.
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            let mut parent = 0u128;
            for op in 1..=4u64 {
                let entry = make_identity_sealed_prepare(op, BODY, parent);
                parent = entry.header().checksum;
                journal.append(entry.deep_copy()).await.unwrap();
            }
            assert_eq!(journal.truncate_from(3).await.unwrap(), 2);
        }
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(
            journal.last_op(),
            Some(2),
            "the truncation must be on disk, not only in the index"
        );
        assert!(journal.header(3).is_none());
    }

    #[compio::test]
    async fn scan_accepts_a_sealed_and_chained_wal() {
        // Everything below only means something if the happy path still opens.
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            let mut parent = 0u128;
            for op in 1..=3u64 {
                let entry = make_identity_sealed_prepare(op, BODY, parent);
                parent = entry.header().checksum;
                journal.append(entry.deep_copy()).await.unwrap();
            }
        }
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(journal.last_op(), Some(3));
        assert_eq!(
            journal.unsealed_entry_count(),
            0,
            "sealed entries must not be counted as unsealed"
        );
    }

    #[compio::test]
    async fn scan_truncates_tail_entry_with_header_checksum_mismatch() {
        // A flipped `commit` leaves the header structurally valid, so only the identity
        // checksum catches it. Recovery derives its watermark from `max(header.commit)`,
        // so an undetected flip applies prepared-but-uncommitted ops as committed.
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            let first = make_identity_sealed_prepare(1, BODY, 0);
            let parent = first.header().checksum;
            journal.append(first.deep_copy()).await.unwrap();
            journal
                .append(make_identity_sealed_prepare(2, BODY, parent).deep_copy())
                .await
                .unwrap();
        }

        let commit_offset =
            header_field_offset(2, BODY, std::mem::offset_of!(PrepareHeader, commit));
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[commit_offset] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(
            journal.last_op(),
            Some(1),
            "a header-checksum mismatch on the tail entry must truncate it"
        );
        assert!(journal.header(2).is_none());
    }

    #[compio::test]
    async fn scan_refuses_boot_on_interior_header_checksum_mismatch() {
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            let mut parent = 0u128;
            for op in 1..=3u64 {
                let entry = make_identity_sealed_prepare(op, BODY, parent);
                parent = entry.header().checksum;
                journal.append(entry.deep_copy()).await.unwrap();
            }
        }

        let commit_offset =
            header_field_offset(2, BODY, std::mem::offset_of!(PrepareHeader, commit));
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[commit_offset] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let error = PrepareJournal::open(&path, 0).await.unwrap_err();
        let message = error.to_string();
        assert!(
            message.contains("interior WAL corruption"),
            "an interior header flip must refuse boot rather than discard the \
             committed suffix, got: {message}"
        );
    }

    #[compio::test]
    async fn scan_detects_a_parent_chain_break() {
        // Both entries are individually well sealed; only the link is wrong. Catching
        // this is what makes the log a chain rather than a bag of valid records.
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            journal
                .append(make_identity_sealed_prepare(1, BODY, 0).deep_copy())
                .await
                .unwrap();
            // Op 2 chains to a parent that is not op 1's checksum.
            journal
                .append(make_identity_sealed_prepare(2, BODY, 0xDEAD_BEEF).deep_copy())
                .await
                .unwrap();
        }

        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(
            journal.last_op(),
            Some(1),
            "op 2 does not chain to op 1 and must be truncated as a torn tail"
        );
    }

    #[compio::test]
    async fn scan_refuses_boot_on_interior_parent_chain_break() {
        // The shape a repair frontier rewind leaves behind: every entry is
        // complete and individually well sealed, op 3 parents to op 1 instead
        // of op 2, and a valid chain continues from op 3. Complete entries
        // after the break can be quorum committed, so boot must refuse rather
        // than truncate them away as a torn tail.
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            let op_1 = make_identity_sealed_prepare(1, BODY, 0);
            let checksum_1 = op_1.header().checksum;
            journal.append(op_1.deep_copy()).await.unwrap();
            let op_2 = make_identity_sealed_prepare(2, BODY, checksum_1);
            journal.append(op_2.deep_copy()).await.unwrap();
            let op_3 = make_identity_sealed_prepare(3, BODY, checksum_1);
            let checksum_3 = op_3.header().checksum;
            journal.append(op_3.deep_copy()).await.unwrap();
            let op_4 = make_identity_sealed_prepare(4, BODY, checksum_3);
            journal.append(op_4.deep_copy()).await.unwrap();
        }
        let bytes_before = std::fs::metadata(&path).unwrap().len();

        let error = PrepareJournal::open(&path, 0).await.unwrap_err();

        let message = error.to_string();
        assert!(
            message.contains("interior WAL corruption") && message.contains("does not chain"),
            "a rewound parent with a complete suffix following must refuse \
             boot rather than truncate, got: {message}"
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            bytes_before,
            "the refusal must leave the WAL bytes untouched"
        );
    }

    #[compio::test]
    async fn scan_skips_verification_for_unsealed_entries() {
        // A WAL from a pre-sealing build must still open: `checksum` reads as the
        // unsealed sentinel, so neither the identity nor the chain is checked.
        const BODY: usize = 32;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            for op in 1..=2u64 {
                journal
                    .append(make_unsealed_prepare(op, BODY).deep_copy())
                    .await
                    .unwrap();
            }
        }
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(journal.last_op(), Some(2));
    }

    #[compio::test]
    async fn scan_truncates_entry_with_body_checksum_mismatch() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            journal
                .append(make_prepare(1, 64).deep_copy())
                .await
                .unwrap();
            journal
                .append(make_prepare(2, 64).deep_copy())
                .await
                .unwrap();
            assert_eq!(journal.last_op(), Some(2));
        }

        // Flip a byte in the last entry's body, leaving its header structurally
        // valid (command/size/op intact) so only the body checksum can catch it.
        let mut bytes = std::fs::read(&path).unwrap();
        let last = bytes.len() - 1;
        bytes[last] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        // Reopen: the scan recomputes the body checksum, finds the mismatch, and
        // truncates the corrupt tail entry via the torn-tail repair.
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(
            journal.last_op(),
            Some(1),
            "a body-checksum mismatch on the tail entry must truncate it on scan"
        );
        assert!(journal.header(2).is_none());
    }

    #[compio::test]
    async fn scan_refuses_boot_on_interior_body_checksum_mismatch() {
        // Bit-rot in a committed entry that is NOT the tail must refuse boot:
        // truncating forward would discard the committed entries that follow
        // (here op 3). A torn tail, the final in-flight entry, stays truncatable.
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            for op in 1..=3u64 {
                journal
                    .append(make_prepare(op, BODY).deep_copy())
                    .await
                    .unwrap();
            }
            assert_eq!(journal.last_op(), Some(3));
        }

        // Flip a byte inside op 2's body. Entries append in order at a fixed
        // HEADER_SIZE + BODY stride, so op 2's body starts one full entry plus one
        // header in.
        let entry_size = HEADER_SIZE + BODY;
        let op2_body_byte = entry_size + HEADER_SIZE + 5;
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[op2_body_byte] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        // Reopen must refuse boot: op 3 (committed) follows the corrupt op 2, so
        // this is interior bit-rot, not a torn tail.
        let result = PrepareJournal::open(&path, 0).await;
        assert!(
            matches!(result, Err(JournalError::Io(_))),
            "interior body-checksum mismatch must refuse boot, not truncate the committed suffix"
        );
    }

    #[compio::test]
    async fn scan_replays_unsealed_entries_and_counts_them() {
        // A WAL from a pre-sealing build, or one a pre-sealing primary replicated:
        // every entry carries `checksum_body == 0`. Verifying against that would fail
        // every entry and brick the upgrade, so the scan replays them and reports how
        // many it could not verify.
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            for op in 1..=3u64 {
                journal
                    .append(make_unsealed_prepare(op, 64).deep_copy())
                    .await
                    .unwrap();
            }
        }

        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(
            journal.last_op(),
            Some(3),
            "an unsealed WAL must boot, not be rejected as corrupt"
        );
        assert_eq!(journal.unsealed_entry_count(), 3);
    }

    #[compio::test]
    async fn scan_verifies_sealed_entries_alongside_unsealed_ones() {
        // The sentinel must exempt only the entries carrying it: a rolling upgrade
        // leaves both kinds in one WAL, and bit-rot in a sealed one must still be
        // caught.
        const BODY: usize = 64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            // Op 1 from the old primary, ops 2 and 3 after it upgraded.
            journal
                .append(make_unsealed_prepare(1, BODY).deep_copy())
                .await
                .unwrap();
            for op in 2..=3u64 {
                journal
                    .append(make_prepare(op, BODY).deep_copy())
                    .await
                    .unwrap();
            }
        }

        // Flip a byte in sealed op 2's body, one full entry plus one header in.
        let entry_size = HEADER_SIZE + BODY;
        let mut bytes = std::fs::read(&path).unwrap();
        bytes[entry_size + HEADER_SIZE + 5] ^= 0xFF;
        std::fs::write(&path, &bytes).unwrap();

        let result = PrepareJournal::open(&path, 0).await;
        assert!(
            matches!(result, Err(JournalError::Io(_))),
            "a sealed entry must still be verified when unsealed entries precede it"
        );
    }

    #[compio::test]
    async fn open_empty_wal() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();

        assert!(journal.last_op().is_none());
        assert!(journal.header(0).is_none());
    }

    #[compio::test]
    async fn append_and_read() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();

        let msg1 = make_prepare(1, 64);
        let msg2 = make_prepare(2, 32);

        journal.append(msg1.deep_copy()).await.unwrap();
        journal.append(msg2.deep_copy()).await.unwrap();

        assert_eq!(journal.last_op(), Some(2));
        assert!(journal.header(1).is_some());
        assert!(journal.header(2).is_some());
        assert!(journal.header(3).is_none());

        let entry1 = journal.entry(msg1.header()).await.unwrap();
        assert_eq!(entry1.header().op, 1);
        assert_eq!(entry1.as_slice()[HEADER_SIZE..].len(), 64);

        let entry2 = journal.entry(msg2.header()).await.unwrap();
        assert_eq!(entry2.header().op, 2);
        assert_eq!(entry2.as_slice()[HEADER_SIZE..].len(), 32);
    }

    #[compio::test]
    async fn reopen_rebuilds_index() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");

        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            journal.append(make_prepare(1, 64)).await.unwrap();
            journal.append(make_prepare(2, 128)).await.unwrap();
            journal.append(make_prepare(3, 32)).await.unwrap();
            journal.storage.fsync().await.unwrap();
        }

        // Reopen and verify index is rebuilt
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(journal.last_op(), Some(3));

        for op in 1..=3 {
            let header = *journal.header(op).unwrap();
            assert_eq!(header.op, op as u64);
            let entry = journal.entry_at(&header).await.unwrap().unwrap();
            assert_eq!(entry.header().op, op as u64);
        }
    }

    #[compio::test]
    async fn reopen_restores_write_cursor_so_next_append_does_not_overwrite() {
        // Recovery must restore the write cursor (FileStorage::write_offset)
        // to the end of the scanned entries. If it were left at 0, the first
        // post-boot append would reserve offset 0 and overwrite op 1 -- the
        // recovery-side counterpart of the offset-reservation append fix.
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");

        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            journal.append(make_prepare(1, 64)).await.unwrap();
            journal.append(make_prepare(2, 128)).await.unwrap();
            journal.storage.fsync().await.unwrap();
        }

        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        let end_after_scan = journal.storage.file_len();
        assert_eq!(end_after_scan, (2 * HEADER_SIZE + 64 + 128) as u64);

        // A fresh append must land AFTER the recovered entries.
        journal.append(make_prepare(3, 32)).await.unwrap();
        assert_eq!(
            journal.storage.file_len(),
            end_after_scan + (HEADER_SIZE + 32) as u64
        );

        // All three entries remain intact and readable at distinct offsets.
        for (op, payload) in [(1u64, 64usize), (2, 128), (3, 32)] {
            let header = *journal.header(op as usize).unwrap();
            let entry = journal.entry(&header).await.unwrap();
            assert_eq!(entry.header().op, op);
            assert_eq!(entry.as_slice()[HEADER_SIZE..].len(), payload);
        }
    }

    #[compio::test]
    async fn corrupt_command_byte_truncates_on_reopen() {
        // Bit-flipped `Command` discriminant: must truncate, not panic.
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");

        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            journal.append(make_prepare(1, 64)).await.unwrap();
            journal.append(make_prepare(2, 128)).await.unwrap();
            journal.storage.fsync().await.unwrap();
        }

        // Entry 2 at offset HEADER_SIZE+64=320; `offset_of!` guards against
        // future field reorders silently corrupting an unrelated byte.
        let entry_2_offset = (HEADER_SIZE + 64) as u64;
        let command_byte_offset =
            entry_2_offset + std::mem::offset_of!(PrepareHeader, command) as u64;
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(command_byte_offset)).unwrap();
            file.write_all(&[99u8]).unwrap(); // out of range for Command
            file.sync_all().unwrap();
        }

        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(journal.last_op(), Some(1));
        assert!(journal.header(2).is_none());
        assert_eq!(journal.storage.file_len(), entry_2_offset);
    }

    #[compio::test]
    async fn truncated_entry_on_reopen() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");

        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            journal.append(make_prepare(1, 64)).await.unwrap();
            journal.append(make_prepare(2, 128)).await.unwrap();
            journal.storage.fsync().await.unwrap();
        }

        // Simulate crash: truncate the file to cut the second entry short
        {
            let storage = FileStorage::open(&path).await.unwrap();
            let full_len = storage.file_len();
            // Remove the last 10 bytes (partial second entry)
            storage.truncate(full_len - 10).await.unwrap();
        }

        // Reopen, should recover only the first entry
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(journal.last_op(), Some(1));
        assert!(journal.header(2).is_none());

        let h1 = *journal.header(1).unwrap();
        let entry = journal.entry_at(&h1).await.unwrap().unwrap();
        assert_eq!(entry.header().op, 1);
    }

    #[compio::test]
    async fn truncate_or_fail_durably_repairs_torn_tail() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");

        let good_len = {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            journal.append(make_prepare(1, 64)).await.unwrap();
            journal.append(make_prepare(2, 64)).await.unwrap();
            journal.storage.fsync().await.unwrap();
            journal.storage.file_len()
        };

        // Simulate a writer crash mid-append: junk bytes past the last
        // good entry, shorter than MAX_ENTRY_SIZE so it reads as a torn
        // tail rather than mid-file corruption.
        {
            let storage = FileStorage::open(&path).await.unwrap();
            storage
                .write_append(Owned::copy_from_slice(&[0xAB; 16]))
                .await
                .unwrap();
            storage.fsync().await.unwrap();
        }

        let bytes = std::fs::read(&path).unwrap();
        let error = PrepareJournal::inspect(&path, 0, 4).await.unwrap_err();
        assert!(
            error
                .to_string()
                .contains("A normal boot can repair this tail")
        );
        assert_eq!(std::fs::read(&path).unwrap(), bytes);

        let (inspected, repair) = PrepareJournal::open_read_only(&path, 0, 4).await.unwrap();
        assert!(repair.unwrap().contains(&format!("byte {good_len} ")));
        assert_eq!(inspected.last_op(), Some(2));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        drop(inspected);

        // The recovery repair path truncates back to the last good entry.
        {
            let storage = FileStorage::open(&path).await.unwrap();
            truncate_or_fail(&storage, good_len, "torn tail test")
                .await
                .unwrap();
        }

        // The repair is durable: a fresh open sees the file ending
        // exactly at the last good entry, with no torn tail to re-repair.
        assert_eq!(std::fs::metadata(&path).unwrap().len(), good_len);
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(journal.last_op(), Some(2));
        assert!(journal.header(3).is_none());
    }

    #[compio::test]
    async fn given_damage_wider_than_one_probe_pass_when_probing_should_find_the_next_complete_entry()
     {
        const DAMAGE_BYTES: usize = 70 * 1024;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let mut bytes = make_prepare(1, 64).as_slice().to_vec();
        let damage_start = bytes.len() as u64;
        bytes.resize(bytes.len() + DAMAGE_BYTES, 0);
        let next_start = bytes.len() as u64;
        bytes.extend_from_slice(make_prepare(2, 64).as_slice());
        std::fs::write(&path, &bytes).unwrap();
        let storage = FileStorage::open(&path).await.unwrap();
        let file_len = storage.file_len();

        assert_eq!(
            find_complete_entry(&storage, damage_start, file_len)
                .await
                .unwrap(),
            Some(next_start)
        );
        // A header whose body runs past the end is not a complete entry.
        assert_eq!(
            find_complete_entry(&storage, damage_start, file_len - 1)
                .await
                .unwrap(),
            None
        );
    }

    #[compio::test]
    async fn open_rejects_mid_file_corruption() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");

        // A corrupt header followed by more than MAX_ENTRY_SIZE of
        // trailing bytes is mid-file damage, not a torn final append. A
        // read-write open must hard-error instead of silently truncating
        // and discarding every committed entry after the corruption.
        {
            use std::io::Write;
            let mut file = std::fs::File::create(&path).unwrap();
            // All-0xFF is not a valid `Command`/`Operation` bit pattern,
            // so `try_from_bytes` rejects the header.
            file.write_all(&[0xFF_u8; HEADER_SIZE]).unwrap();
            // Sparse-extend past MAX_ENTRY_SIZE so the corruption at pos 0
            // sits far from EOF without writing 64 MiB.
            file.set_len(MAX_ENTRY_SIZE + HEADER_SIZE as u64).unwrap();
            file.sync_all().unwrap();
        }

        let size_before = std::fs::metadata(&path).unwrap().len();
        let err = PrepareJournal::open(&path, 0).await;
        assert!(
            err.is_err(),
            "mid-file corruption must hard-error, not truncate"
        );
        let size_after = std::fs::metadata(&path).unwrap().len();
        assert_eq!(
            size_before, size_after,
            "a rejected mid-file scan must not truncate the WAL"
        );
    }

    #[compio::test]
    async fn open_refuses_when_a_complete_entry_follows_the_damage() {
        // Bit-rot in an interior header loses that entry's boundary but leaves the
        // entries behind it intact. Each was fsynced before its PrepareOk, so they may
        // be quorum-committed: classifying this as a torn tail would silently discard
        // durable data. The trailing region is a few hundred bytes here, well under
        // MAX_ENTRY_SIZE, so only the forward probe can tell the two apart.
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");

        {
            let journal = PrepareJournal::open(&path, 0).await.unwrap();
            journal.append(make_prepare(1, 64)).await.unwrap();
            journal.append(make_prepare(2, 64)).await.unwrap();
            journal.append(make_prepare(3, 64)).await.unwrap();
            journal.storage.fsync().await.unwrap();
        }

        let entry_2_offset = (HEADER_SIZE + 64) as u64;
        let command_byte_offset =
            entry_2_offset + std::mem::offset_of!(PrepareHeader, command) as u64;
        {
            use std::io::{Seek, SeekFrom, Write};
            let mut file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(command_byte_offset)).unwrap();
            file.write_all(&[99u8]).unwrap(); // out of range for Command
            file.sync_all().unwrap();
        }

        let size_before = std::fs::metadata(&path).unwrap().len();
        let bytes = std::fs::read(&path).unwrap();
        let error = PrepareJournal::inspect(&path, 0, 4).await.unwrap_err();
        assert!(error.to_string().contains("a complete entry starts at pos"));
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        let error = PrepareJournal::open(&path, 0)
            .await
            .expect_err("damage with a complete entry behind it must refuse boot");
        let error = format!("{error:?}");
        assert!(
            error.contains("a complete entry starts at pos"),
            "the refusal must come from the forward probe, not the size heuristic: {error}"
        );
        assert_eq!(
            std::fs::metadata(&path).unwrap().len(),
            size_before,
            "a refused scan must leave the WAL intact for repair from a peer"
        );
    }

    #[compio::test]
    async fn append_rejects_entry_buffer_with_slack() {
        // `Message::try_from` permits `len >= size` and `write_append` writes the whole
        // buffer, so slack would reach disk while the scan frames on `header.size`.
        // Refuse before the write rather than leave a mis-framed entry durable.
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();

        let mut buffer = Owned::<MESSAGE_ALIGN>::zeroed(HEADER_SIZE + 64);
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
            &mut buffer.as_mut_slice()[..HEADER_SIZE],
        );
        header.command = Command::Prepare;
        header.op = 1;
        header.operation = Operation::CreateStream;
        header.size = (HEADER_SIZE + 48) as u32; // 16 bytes of slack
        let entry = Message::try_from(buffer).unwrap();

        let error = journal
            .append(entry)
            .await
            .expect_err("an over-length entry buffer must be refused");
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(
            journal.storage.file_len(),
            0,
            "a refused append must write nothing"
        );
    }

    #[compio::test]
    async fn iter_headers_from() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();

        journal.append(make_prepare(1, 32)).await.unwrap();
        journal.append(make_prepare(2, 32)).await.unwrap();
        journal.append(make_prepare(3, 32)).await.unwrap();
        journal.append(make_prepare(5, 32)).await.unwrap();

        let from_2 = journal.iter_headers_from(2);
        assert_eq!(from_2.len(), 3);
        assert_eq!(from_2[0].op, 2);
        assert_eq!(from_2[1].op, 3);
        assert_eq!(from_2[2].op, 5);

        let from_4 = journal.iter_headers_from(4);
        assert_eq!(from_4.len(), 1);
        assert_eq!(from_4[0].op, 5);

        let from_10 = journal.iter_headers_from(10);
        assert_eq!(from_10, []);
    }

    #[compio::test]
    async fn previous_header_navigation() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();

        journal.append(make_prepare(0, 32)).await.unwrap();
        journal.append(make_prepare(1, 32)).await.unwrap();

        let h1 = journal.header(1).unwrap();
        let h0 = journal.previous_header(&h1).unwrap();
        assert_eq!(h0.op, 0);
        assert!(journal.previous_header(&h0).is_none());
    }

    #[compio::test]
    async fn slot_wraparound_evicts_snapshotted_entry() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();

        // Op 3 goes to slot 3
        journal.append(make_prepare(3, 32)).await.unwrap();
        // Mark op 3 as snapshotted - safe to evict
        journal.set_snapshot_op(3);
        // Op 3 + SLOT_COUNT goes to the same slot, evicting op 3
        let wraparound_op = 3 + SLOT_COUNT as u64;
        journal
            .append(make_prepare(wraparound_op, 32))
            .await
            .unwrap();

        // Op 3 is evicted from the index
        assert!(journal.header(3).is_none());
        // The new op is present
        assert!(journal.header(3 + SLOT_COUNT).is_some());
        assert_eq!(journal.last_op(), Some(3 + SLOT_COUNT as u64));
    }

    #[compio::test]
    async fn drain_shrinks_wal_and_preserves_live_entries() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();

        let mut appended = Vec::new();
        for op in 1..=5 {
            let prepare = make_prepare(op, 64);
            appended.push(prepare.deep_copy());
            journal.append(prepare).await.unwrap();
        }
        let size_before = journal.storage.file_len();

        assert_eq!(journal.drain(1..=3).await.unwrap(), 3);

        let size_after = journal.storage.file_len();
        assert!(
            size_after < size_before,
            "WAL should shrink after drain: {size_before} -> {size_after}"
        );

        // Drained entries are gone from the index
        for op in 1..=3 {
            assert!(
                journal.header(op as usize).is_none(),
                "op {op} should be removed"
            );
        }

        for op in 4..=5 {
            let h = *journal.header(op as usize).unwrap();
            assert_eq!(h.op, op);
            let entry = journal.entry_at(&h).await.unwrap().unwrap();
            assert_eq!(
                entry.as_slice(),
                appended[op as usize - 1].as_slice(),
                "live op {op} must survive the drain byte for byte"
            );
        }

        // Reopen and verify the drained WAL is valid
        drop(journal);
        let journal = PrepareJournal::open(&path, 3).await.unwrap();
        assert_eq!(journal.last_op(), Some(5));
        for op in 4..=5 {
            let h = *journal.header(op as usize).unwrap();
            let entry = journal.entry_at(&h).await.unwrap().unwrap();
            assert_eq!(entry.header().op, op);
            assert_eq!(entry.as_slice()[HEADER_SIZE..].len(), 64);
        }
    }

    #[compio::test]
    async fn append_errors_on_evicting_unsnapshotted_entry() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();

        journal.append(make_prepare(3, 32)).await.unwrap();
        let size_after_first = journal.storage.file_len();

        // No snapshot taken: evicting op 3 must return an error WITHOUT
        // persisting any bytes; a post-fsync panic would otherwise wedge
        // recovery into a bootloop on the next open.
        let wraparound_op = 3 + SLOT_COUNT as u64;
        let err = journal
            .append(make_prepare(wraparound_op, 32))
            .await
            .expect_err("slot collision must surface as Err, not panic");
        assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        assert!(
            err.to_string().contains("journal slot collision"),
            "unexpected error message: {err}"
        );
        assert_eq!(
            journal.storage.file_len(),
            size_after_first,
            "failed append must not persist bytes"
        );

        // Reopen: prior op still recoverable, no collision residue.
        drop(journal);
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        assert_eq!(journal.last_op(), Some(3));
    }

    #[compio::test]
    async fn reopen_with_fewer_slots_rejects_unsnapshotted_collision_without_changing_wal() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open_with_slots(&path, 0, 4).await.unwrap();
        journal.append(make_prepare(1, 32)).await.unwrap();
        journal.append(make_prepare(3, 32)).await.unwrap();
        drop(journal);
        let wal_before = std::fs::read(&path).unwrap();

        let error = PrepareJournal::open_with_slots(&path, 0, 2)
            .await
            .expect_err("shrinking the index must not hide an unsnapshotted entry");

        assert!(
            error.to_string().contains("journal slot collision"),
            "unexpected error: {error}"
        );
        assert_eq!(
            std::fs::read(&path).unwrap(),
            wal_before,
            "a refused scan must leave the WAL intact"
        );
    }

    #[compio::test]
    async fn reopen_keeps_latest_duplicate_op() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open_with_slots(&path, 0, 4).await.unwrap();
        journal.append(make_prepare(1, 32)).await.unwrap();
        journal.set_snapshot_op(1);
        journal.append(make_prepare(1, 64)).await.unwrap();
        drop(journal);

        let journal = PrepareJournal::open_with_slots(&path, 0, 2).await.unwrap();
        let header = *journal.header(1).expect("duplicate op must remain indexed");
        assert_eq!(header.size as usize, HEADER_SIZE + 64);
        assert_eq!(
            journal
                .entry_at(&header)
                .await
                .unwrap()
                .unwrap()
                .as_slice()
                .len(),
            HEADER_SIZE + 64
        );
    }

    #[compio::test]
    async fn reopen_with_fewer_slots_can_evict_snapshotted_entry() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open_with_slots(&path, 0, 4).await.unwrap();
        journal.append(make_prepare(1, 32)).await.unwrap();
        journal.append(make_prepare(3, 32)).await.unwrap();
        drop(journal);

        let journal = PrepareJournal::open_with_slots(&path, 1, 2).await.unwrap();
        assert!(journal.header(1).is_none());
        assert_eq!(journal.header(3).map(|header| header.op), Some(3));
    }

    /// A WAL written under the old default of 1,024 slots, with its live ops
    /// wrapped around that index, reopens whole under the current default.
    #[compio::test]
    async fn reopen_with_the_default_slots_keeps_a_wal_written_with_fewer() {
        const OLD_DEFAULT_SLOT_COUNT: usize = 1_024;
        const SNAPSHOT_OP: u64 = 1_500;
        const LAST_OP: u64 = SNAPSHOT_OP + OLD_DEFAULT_SLOT_COUNT as u64;
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open_with_slots(&path, SNAPSHOT_OP, OLD_DEFAULT_SLOT_COUNT)
            .await
            .unwrap();
        for op in SNAPSHOT_OP + 1..=LAST_OP {
            journal.append(make_prepare(op, 32)).await.unwrap();
        }
        drop(journal);

        let journal = PrepareJournal::open(&path, SNAPSHOT_OP).await.unwrap();
        assert_eq!(journal.last_op(), Some(LAST_OP));
        for op in SNAPSHOT_OP + 1..=LAST_OP {
            let header = *journal
                .header(usize::try_from(op).unwrap())
                .unwrap_or_else(|| panic!("op {op} must stay indexed"));
            assert_eq!(header.op, op);
            assert!(
                journal.entry_at(&header).await.unwrap().is_some(),
                "op {op} must stay readable"
            );
        }
    }

    const POISON_REASON: &str = "test: simulated post-rename failure";

    #[compio::test]
    async fn poisoned_journal_rejects_append() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        journal.append(make_prepare(1, 32)).await.unwrap();
        let size_before = journal.storage.file_len();

        journal.force_poison(POISON_REASON);
        assert_eq!(journal.poison_reason(), Some(POISON_REASON));

        let err = journal
            .append(make_prepare(2, 32))
            .await
            .expect_err("poisoned journal must reject append");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(
            err.to_string().contains(POISON_REASON),
            "missing poison reason: {err}"
        );
        assert_eq!(
            journal.storage.file_len(),
            size_before,
            "rejected append must not touch storage"
        );
    }

    #[compio::test]
    async fn poisoned_journal_rejects_drain() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        for op in 1..=3 {
            journal.append(make_prepare(op, 32)).await.unwrap();
        }
        let size_before = journal.storage.file_len();

        journal.force_poison(POISON_REASON);

        let err = journal
            .drain(1..=2)
            .await
            .expect_err("poisoned journal must reject drain");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(err.to_string().contains(POISON_REASON));
        assert_eq!(
            journal.storage.file_len(),
            size_before,
            "rejected drain must not rewrite WAL"
        );
    }

    #[compio::test]
    async fn poisoned_journal_returns_none_from_entry() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        let msg = make_prepare(1, 32);
        journal.append(msg.deep_copy()).await.unwrap();

        journal.force_poison(POISON_REASON);

        let h = *msg.header();
        assert!(
            journal.entry(&h).await.is_none(),
            "poisoned journal must not serve cached on-disk reads"
        );
    }

    #[compio::test]
    async fn poisoned_journal_rejects_entry_at() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        let msg = make_prepare(1, 32);
        journal.append(msg.deep_copy()).await.unwrap();

        journal.force_poison(POISON_REASON);

        let err = journal
            .entry_at(msg.header())
            .await
            .expect_err("poisoned entry_at must err");
        assert_eq!(err.kind(), io::ErrorKind::Other);
        assert!(err.to_string().contains(POISON_REASON));
    }

    #[compio::test]
    async fn in_memory_accessors_still_work_when_poisoned() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("journal.wal");
        let journal = PrepareJournal::open(&path, 0).await.unwrap();
        journal.append(make_prepare(1, 32)).await.unwrap();
        journal.append(make_prepare(2, 32)).await.unwrap();

        journal.force_poison(POISON_REASON);

        // In-memory state remains the last-known-good snapshot. Useful
        // for diagnostics/recovery; the IO paths are what would corrupt
        // the WAL, not these lookups.
        assert_eq!(journal.last_op(), Some(2));
        assert!(journal.header(1).is_some());
        assert!(journal.header(2).is_some());
        assert_eq!(journal.iter_headers_from(1).len(), 2);
    }

    /// Reads each of `expected`, which must return its own bytes.
    async fn assert_live_entries(journal: &PrepareJournal, expected: &[Message<PrepareHeader>]) {
        for entry in expected {
            let op = entry.header().op;
            let read = journal
                .entry(entry.header())
                .await
                .unwrap_or_else(|| panic!("live op {op} read as missing"));
            assert_eq!(
                read.as_slice(),
                entry.as_slice(),
                "op {op} read bytes of another entry"
            );
        }
    }
}
