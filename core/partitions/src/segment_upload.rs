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

//! The upload of one sealed segment to the object store.
//!
//! The job reads the segment through its own descriptors, off the partition's
//! I/O lane. It reads the `.log` once, as the put sends it, and checks every
//! batch against its checksum and the whole file against the hashes the chain
//! records. The last piece goes out only after those checks, so a media fault
//! on the primary fails the upload and leaves no object. The store checks the
//! bytes it receives against the recorded CRC32C as well.
//!
//! Sends wait for the same disk, so each read of the `.log` first asks the
//! shard's [`UploadPace`].

use std::cell::RefCell;
use std::io;
use std::rc::Rc;

use bytes::Bytes;
use futures::future::LocalBoxFuture;
use futures::{FutureExt, Stream};
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader};
use iggy_object_store::{
    ErrorClass, KeyLayout, ObjectMeta, ObjectPrefix, ObjectStore, ObjectStoreError, PutBody,
    PutMode, PutOptions, PutParts, SegmentKey, SegmentMetadata, SegmentObject, TierExecutor,
    TierJobCancelled, TierJobClass, TierJobRequest, TierScopeToken, UserMetadata,
    VerificationProgress, verify_indexed_ranges,
};
use server_common::disk_io::{DataFile, DiskIo};
use server_common::send_messages::decode_batch_slice;

use crate::iggy_index::IGGY_INDEX_SIZE;
use crate::remote_segments::{IndexCheck, SegmentIndexCheck};
use crate::segment_chain::{SegmentHasher, SegmentRecord};
use crate::segment_recovery::MAX_RECOVERABLE_BATCH_BYTES;
use crate::segment_verify::log_divergence;
use crate::state_transfer::{ChunkHasher, hash_segment_range};

/// Bytes of a file that one piece of a put body holds.
const UPLOAD_PIECE_LEN: usize = 1 << 20;

/// Bytes of a body held in memory that one piece holds.
///
/// The tier store gives up an attempt at a create-only put whose provider
/// takes no piece within its stall deadline, so a small piece makes that
/// deadline mean "less than 64 KiB in that time", and a slow link that keeps
/// moving is not cut.
pub const MEMORY_PIECE_LEN: usize = 64 << 10;

/// A sealed segment to upload, as the partition's owner captured it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentUpload {
    /// Data I/O mode for the log. The index always uses buffered reads.
    pub disk_io: DiskIo,
    /// The partition incarnation that the object keys name.
    pub prefix: ObjectPrefix,
    /// The segment's chain record: its bounds, its size and the hashes its
    /// bytes must have.
    pub record: SegmentRecord,
    /// The path of the segment's local `.log` file.
    pub log_path: String,
    /// The path of the segment's local `.index` file.
    pub index_path: String,
}

/// One start of an upload by a partition. A segment whose upload was
/// cancelled is started again under another attempt, so the attempt, and not
/// the segment, says which upload a result belongs to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentUploadAttempt(pub(crate) u64);

/// An upload a partition started: what to upload, the scope to run it under,
/// and the attempt its result is handed back with.
pub type StartedSegmentUpload = (SegmentUpload, TierScopeToken, SegmentUploadAttempt);

/// Why the upload of a segment failed.
#[derive(Debug, thiserror::Error)]
pub enum UploadError {
    /// A read of the local segment files failed.
    #[error("cannot read the segment: {0}")]
    Io(#[from] io::Error),
    /// The primary's own copy is not what was committed, so the put was cut
    /// short and no object was made.
    #[error("the segment at offset {start_offset} does not match its record: {reason}")]
    MediaFault {
        /// The offset of the segment's first message.
        start_offset: u64,
        /// What does not match the record.
        reason: &'static str,
    },
    /// The store holds another object under the segment's key.
    #[error("the store holds a different object under {key:?}")]
    Diverged {
        /// The object key.
        key: String,
    },
    /// A request to the object store failed.
    #[error(transparent)]
    Store(#[from] ObjectStoreError),
}

impl UploadError {
    /// Whether the same upload can succeed later without anyone repairing the
    /// segment or the store.
    #[must_use]
    pub const fn is_transient(&self) -> bool {
        match self {
            Self::Store(error) => matches!(error.class(), ErrorClass::Transient),
            Self::Io(_) | Self::MediaFault { .. } | Self::Diverged { .. } => false,
        }
    }
}

/// What an upload ended as: the job's own result, or a cancellation before it
/// finished.
pub type UploadOutcome = Result<Result<(), UploadError>, TierJobCancelled>;

/// Runs the uploads of a shard, behind a pointer, so the shard does not carry
/// the executor's type.
pub trait SegmentUploader {
    /// Upload `upload` under `scope`. The upload stops when the scope is
    /// cancelled, as when its partition loses primacy.
    fn upload(
        &self,
        upload: SegmentUpload,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, UploadOutcome>;
}

/// Says when an upload may read more of its segment from the disk.
pub trait UploadPace {
    /// Resolves once the upload may read the next `bytes` bytes.
    fn admit(&self, bytes: u64) -> LocalBoxFuture<'static, ()>;
}

/// Uploads through a tier executor, in its upload class, so its caps bound
/// how many segments and bytes are in flight to the store.
pub struct ExecutorUploader<E> {
    executor: E,
    layout: KeyLayout,
    pace: Option<Rc<dyn UploadPace>>,
}

impl<E> ExecutorUploader<E> {
    /// An uploader that runs its uploads on `executor`, under the object keys
    /// of `layout`.
    #[must_use]
    pub const fn new(executor: E, layout: KeyLayout) -> Self {
        Self {
            executor,
            layout,
            pace: None,
        }
    }

    /// This uploader with its reads of segments held to `pace`. Without one
    /// it reads them as fast as the disk and the store allow.
    #[must_use]
    pub fn with_pace(mut self, pace: Rc<dyn UploadPace>) -> Self {
        self.pace = Some(pace);
        self
    }

    /// The executor the uploads go through.
    #[must_use]
    pub const fn executor(&self) -> &E {
        &self.executor
    }
}

impl<E: TierExecutor> SegmentUploader for ExecutorUploader<E> {
    fn upload(
        &self,
        upload: SegmentUpload,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, UploadOutcome> {
        let layout = self.layout.clone();
        let pace = self.pace.clone();
        let request =
            TierJobRequest::new(TierJobClass::Upload, scope).with_bytes(upload.record.size);
        self.executor
            .submit(request, move |store| async move {
                upload_segment_at(&*store, &layout, &upload, pace).await
            })
            .boxed_local()
    }
}

/// Store the `.log` and then the `.index` of `upload` under the keys of a
/// segment that starts at the record's first offset, as
/// `upload_segment_under` does.
///
/// # Errors
/// Those of `upload_segment_under`.
pub async fn upload_segment<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    upload: &SegmentUpload,
) -> Result<(), UploadError> {
    upload_segment_at(store, layout, upload, None).await
}

async fn upload_segment_at<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    upload: &SegmentUpload,
    pace: Option<Rc<dyn UploadPace>>,
) -> Result<(), UploadError> {
    let key = |object| {
        layout.segment_key(&SegmentKey {
            prefix: upload.prefix,
            start_offset: upload.record.start_offset,
            object,
        })
    };
    upload_segment_under(
        store,
        upload,
        key(SegmentObject::Log),
        &key(SegmentObject::Index),
        pace,
    )
    .await
}

/// Store the `.log` of `upload` under `log_key`, read at `pace`, and then its
/// `.index` under `index_key`.
///
/// An object that is there already counts as stored when it is the same one:
/// the `.log` must match the record, and an existing sparse `.index` must
/// point to matching batch headers in that log. Another primary may have
/// indexed a different subset of its batches.
///
/// # Errors
/// [`UploadError::MediaFault`] when the local files are not what the chain
/// records, [`UploadError::Diverged`] when the store holds something else
/// under a key, and the store's own error otherwise.
pub async fn upload_segment_under<S: ObjectStore>(
    store: &S,
    upload: &SegmentUpload,
    log_key: String,
    index_key: &str,
    pace: Option<Rc<dyn UploadPace>>,
) -> Result<(), UploadError> {
    let record = &upload.record;
    let index_len = compio::fs::metadata(&upload.index_path).await?.len();
    let mut index = IndexFileCheck::new(record);
    hash_segment_range(
        &upload.index_path,
        0,
        index_len,
        &mut index,
        None,
        DiskIo::Buffered,
    )
    .await?;
    if index_len == 0 || !index.is_whole() {
        return Err(UploadError::MediaFault {
            start_offset: record.start_offset,
            reason: "its index does not describe it",
        });
    }
    let failure = BodyFailure::default();
    let stored = store_segment(
        store,
        record,
        LogPut {
            key: log_key,
            body: checked_log_body(upload, pace, Rc::clone(&failure)),
            // A body streamed from a file cannot be sent again, so it never
            // goes up in parts.
            parts: PutParts::Whole,
        },
        index_key,
        file_body(&upload.index_path, index_len, DiskIo::Buffered),
        index.crc32c,
    )
    .await;
    // What a provider reports for a put whose body failed is its own choice.
    let failed = failure.borrow_mut().take();
    match (stored, failed) {
        (Err(_), Some(failed)) => Err(failed),
        (stored, _) => stored,
    }
}

/// The `.log` of a segment for [`store_segment`]: its key, its body, asked
/// for when its put starts, and whether its put may go up in parts.
pub struct LogPut<F> {
    pub key: String,
    pub body: F,
    pub parts: PutParts,
}

/// Put the `.log` of the segment of `record` and then its `.index` under
/// `index_key`, whose bytes the caller has checked. Each body is asked for
/// when its put starts. The `.index` always goes whole.
///
/// An object that is there already counts as stored when it is the same
/// one, as [`upload_segment_under`] says.
pub async fn store_segment<S: ObjectStore>(
    store: &S,
    record: &SegmentRecord,
    log: LogPut<impl Future<Output = Result<PutBody, ObjectStoreError>>>,
    index_key: &str,
    index: impl Future<Output = Result<PutBody, ObjectStoreError>>,
    index_crc32c: u32,
) -> Result<(), UploadError> {
    let LogPut {
        key: log_key,
        body: log,
        parts: log_parts,
    } = log;
    let fault = |reason| UploadError::MediaFault {
        start_offset: record.start_offset,
        reason,
    };
    let metadata = UserMetadata::from(&SegmentMetadata {
        start_offset: record.start_offset,
        end_offset: record.end_offset,
        start_timestamp: record.start_timestamp,
        end_timestamp: record.end_timestamp,
        max_timestamp: record.max_timestamp,
        size: record.size,
        hash: record.hash,
        starts_after_gap: record.starts_after_gap,
    });
    let log_options = PutOptions {
        mode: PutMode::IfAbsent,
        metadata,
        crc32c: Some(record.crc32c),
        parts: log_parts,
    };
    let log_stored = put_if_absent(store, &log_key, log, &log_options).await;
    match log_stored {
        Ok(()) => {}
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            let held = store.head(&log_key).await?;
            if log_divergence(&held, record).is_some() {
                return Err(UploadError::Diverged { key: log_key });
            }
        }
        // The bytes changed after they were checked.
        Err(ObjectStoreError::ChecksumMismatch { .. }) => {
            return Err(fault("its bytes changed while they were sent"));
        }
        Err(error) => return Err(UploadError::Store(error)),
    }

    let index_options = PutOptions {
        mode: PutMode::IfAbsent,
        crc32c: Some(index_crc32c),
        ..PutOptions::default()
    };
    let stored = put_if_absent(store, index_key, index, &index_options).await;
    match stored {
        Ok(()) => Ok(()),
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            verify_existing_index(store, record, &log_key, index_key).await
        }
        Err(error) => Err(UploadError::Store(error)),
    }
}

async fn verify_existing_index<S: ObjectStore>(
    store: &S,
    record: &SegmentRecord,
    log_key: &str,
    index_key: &str,
) -> Result<(), UploadError> {
    let check = SegmentIndexCheck::from(record);
    let heads = || futures::future::try_join(store.head(log_key), store.head(index_key));
    let scans_locally = !store.verification_read_budget(1).is_zero();
    let (log, index) = if scans_locally {
        store
            .head_verified_indexed(
                log_key,
                index_key,
                record.size,
                &check,
                &VerificationProgress::default(),
            )
            .await?
            .ok_or_else(|| {
                ObjectStoreError::Unsupported("filesystem log and index verification".to_owned())
            })?
    } else {
        heads().await?
    };
    if log_divergence(&log, record).is_some() {
        return Err(UploadError::Diverged {
            key: log_key.to_owned(),
        });
    }
    if !is_whole_index(&index) {
        return Err(UploadError::Diverged {
            key: index_key.to_owned(),
        });
    }
    // The filesystem scan checks both names again with the original files open.
    if scans_locally {
        return Ok(());
    }
    verify_indexed_ranges(
        (log_key, &log),
        (index_key, &index),
        &check,
        record.crc32c,
        async |key, range| store.get_range(key, range).await,
    )
    .await?;
    let (current_log, current_index) = heads().await?;
    for (key, initial, current) in [
        (log_key, log, current_log),
        (index_key, index, current_index),
    ] {
        if initial != current {
            return Err(ObjectStoreError::Contended {
                key: key.to_owned(),
            }
            .into());
        }
    }
    Ok(())
}

/// Whether `held`, the object under a segment's `.log` key, is the one
/// `record` describes: of the recorded size, with the recorded CRC32C, or
/// with the recorded hash in its metadata when the store keeps no CRC32C.
pub fn is_recorded_log(held: &ObjectMeta, record: &SegmentRecord) -> bool {
    let same_bytes = held.crc32c.map_or_else(
        || {
            SegmentMetadata::try_from(&held.metadata)
                .is_ok_and(|metadata| metadata.hash == record.hash)
        },
        |crc32c| crc32c == record.crc32c,
    );
    held.size == record.size && same_bytes
}

/// Whether `held`, the object under a segment's `.index` key, holds whole
/// index entries, at least one.
pub const fn is_whole_index(held: &ObjectMeta) -> bool {
    held.size != 0 && held.size.is_multiple_of(IGGY_INDEX_SIZE as u64)
}

/// Put `body` under `key` with the create-only `options`, unless an object
/// is there already.
async fn put_if_absent<S: ObjectStore>(
    store: &S,
    key: &str,
    body: impl Future<Output = Result<PutBody, ObjectStoreError>>,
    options: &PutOptions,
) -> Result<(), ObjectStoreError> {
    store.put(key, body.await?, options).await.map(drop)
}

/// Why the body of a `.log` ended early, kept for the upload that sent it.
type BodyFailure = Rc<RefCell<Option<UploadError>>>;

/// The `.log` of `upload` as a put body that reads at `pace` and checks the
/// bytes it hands over. It ends in an error, after leaving the reason in
/// `failure`, unless they are the ones its record describes.
async fn checked_log_body(
    upload: &SegmentUpload,
    pace: Option<Rc<dyn UploadPace>>,
    failure: BodyFailure,
) -> Result<PutBody, ObjectStoreError> {
    let file = DataFile::open(&upload.log_path, upload.disk_io)
        .await
        .map_err(|error| {
            let kind = error.kind();
            *failure.borrow_mut() = Some(UploadError::Io(error));
            ObjectStoreError::Body(kind.into())
        })?;
    let record = upload.record;
    let check = LogCheck::new(record.size);
    let pieces =
        futures::stream::try_unfold((file, 0_u64, check), move |(file, position, mut check)| {
            let pace = pace.clone();
            let failure = Rc::clone(&failure);
            async move {
                let next = async {
                    if position >= record.size {
                        check.matches(&record)?;
                        return Ok(None);
                    }
                    let want = piece_len(record.size - position);
                    if let Some(pace) = pace {
                        pace.admit(want as u64).await;
                    }
                    let piece = read_piece(&file, position, want).await?;
                    check.update(&piece);
                    check.so_far(&record)?;
                    Ok(Some(piece))
                }
                .await;
                match next {
                    Ok(piece) => Ok(piece.map(|piece| {
                        let position = position + piece.len() as u64;
                        (piece, (file, position, check))
                    })),
                    Err(error) => {
                        *failure.borrow_mut() = Some(error);
                        Err(io::Error::other("the segment cannot be sent"))
                    }
                }
            }
        });
    Ok(PutBody::from_stream(record.size, pieces))
}

/// The first `len` bytes of the file at `path` as a put body.
async fn file_body(path: &str, len: u64, disk_io: DiskIo) -> Result<PutBody, ObjectStoreError> {
    let file = DataFile::open(path, disk_io)
        .await
        .map_err(ObjectStoreError::Body)?;
    Ok(PutBody::from_stream(len, pieces(file, len)))
}

/// `bytes` as a put body that hands them over a piece at a time, so a
/// provider that sums or copies what it sends does so in steps, and that a
/// put can send again.
pub fn memory_body(bytes: &Bytes) -> PutBody {
    PutBody::from_bytes_in_pieces(bytes.clone(), MEMORY_PIECE_LEN)
}

/// The first `len` bytes of `file`, a piece at a time.
fn pieces(file: DataFile, len: u64) -> impl Stream<Item = io::Result<Bytes>> + 'static {
    futures::stream::try_unfold((file, 0_u64), move |(file, position)| async move {
        if position >= len {
            return Ok(None);
        }
        let piece = read_piece(&file, position, piece_len(len - position)).await?;
        let position = position + piece.len() as u64;
        Ok(Some((piece, (file, position))))
    })
}

/// The length of the next piece of a file with `left` bytes to go.
fn piece_len(left: u64) -> usize {
    usize::try_from(left).map_or(UPLOAD_PIECE_LEN, |left| left.min(UPLOAD_PIECE_LEN))
}

async fn read_piece(file: &DataFile, position: u64, len: usize) -> io::Result<Bytes> {
    Ok(Bytes::from_owner(file.read_range(position, len).await?))
}

/// Takes a `.log` in order: its hashes, and every batch against its own
/// checksum.
struct LogCheck {
    hasher: SegmentHasher,
    /// The bytes of the batch that the chunks so far have not completed.
    partial: Vec<u8>,
    /// The bytes of the segment after the batches checked so far.
    unchecked: u64,
    fault: Option<&'static str>,
}

impl LogCheck {
    /// A check of a segment of `size` bytes.
    fn new(size: u64) -> Self {
        Self {
            hasher: SegmentHasher::default(),
            partial: Vec::new(),
            unchecked: size,
            fault: None,
        }
    }

    /// Fails when a batch taken so far is not a whole, checksummed batch of
    /// the segment of `record`.
    fn so_far(&self, record: &SegmentRecord) -> Result<(), UploadError> {
        self.fault.map_or(Ok(()), |reason| {
            Err(UploadError::MediaFault {
                start_offset: record.start_offset,
                reason,
            })
        })
    }

    /// Fails unless the bytes taken are the whole segment of `record`.
    fn matches(&self, record: &SegmentRecord) -> Result<(), UploadError> {
        self.so_far(record)?;
        let hashes = self.hasher.finalize();
        let reason = if !self.partial.is_empty() {
            "it ends inside a batch"
        } else if (hashes.blake3, hashes.crc32c) != (record.hash, record.crc32c) {
            "its bytes hash to something else"
        } else {
            return Ok(());
        };
        Err(UploadError::MediaFault {
            start_offset: record.start_offset,
            reason,
        })
    }

    fn fail(&mut self, fault: &'static str) {
        self.fault = Some(fault);
        self.partial = Vec::new();
    }
}

impl ChunkHasher for LogCheck {
    fn update(&mut self, bytes: &[u8]) {
        self.hasher.update(bytes);
        if self.fault.is_some() {
            return;
        }
        self.partial.extend_from_slice(bytes);
        let mut at = 0;
        while let Some(header) = self.partial.get(at..at + BATCH_HEADER_SIZE) {
            let Ok(header) = BatchHeader::decode(header) else {
                return self.fail("a batch does not match its checksum");
            };
            // Checked before the batch is waited for: a length that no batch
            // has would otherwise keep every byte up to it in memory.
            if header.batch_length > self.unchecked.min(MAX_RECOVERABLE_BATCH_BYTES) {
                return self.fail("a batch is longer than a batch can be");
            }
            let Some(batch) = self.partial.get(at..at + header.total_size()) else {
                break;
            };
            if decode_batch_slice(batch).is_err() {
                return self.fail("a batch does not match its checksum");
            }
            at += header.total_size();
            self.unchecked -= header.batch_length;
        }
        let _: std::vec::Drain<'_, u8> = self.partial.drain(..at);
    }
}

/// Takes an `.index` in order: its CRC32C, and whether its entries ascend
/// inside the segment, as a reader of the object checks them.
struct IndexFileCheck {
    check: IndexCheck,
    crc32c: u32,
    partial: Vec<u8>,
    valid: bool,
}

impl IndexFileCheck {
    const fn new(record: &SegmentRecord) -> Self {
        Self {
            check: IndexCheck::new(record.start_offset, record.size),
            crc32c: 0,
            partial: Vec::new(),
            valid: true,
        }
    }

    const fn is_whole(&self) -> bool {
        self.valid && self.partial.is_empty()
    }
}

impl ChunkHasher for IndexFileCheck {
    fn update(&mut self, bytes: &[u8]) {
        self.crc32c = crc32c::crc32c_append(self.crc32c, bytes);
        self.partial.extend_from_slice(bytes);
        let whole = self.partial.len() - self.partial.len() % IGGY_INDEX_SIZE;
        self.valid &= self.check.accept(&self.partial[..whole]);
        let _: std::vec::Drain<'_, u8> = self.partial.drain(..whole);
    }
}
