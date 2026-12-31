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
use std::path::Path;
use std::rc::Rc;

use bytes::{Buf, Bytes};
use futures::future::{LocalBoxFuture, poll_fn, ready};
use futures::stream;
use futures::{FutureExt, Stream, StreamExt};
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BatchHeader};
use iggy_common::MAX_TOPIC_SEGMENT_SIZE;
use iggy_object_store::{
    ErrorClass, KeyLayout, ObjectMeta, ObjectPrefix, ObjectStore, ObjectStoreError, PutBody,
    PutMode, PutOptions, PutParts, SegmentKey, SegmentMetadata, SegmentObject, TierExecutor,
    TierJobCancelled, TierJobClass, TierJobRequest, TierScopeToken, UserMetadata,
    VerificationProgress, verify_indexed_ranges,
};
#[cfg(feature = "simulator")]
use journal::durable_storage::DurableFile;
use journal::durable_storage::{DurableStorage, OpenMode};
use server_common::disk_io::DiskIo;
use server_common::send_messages::decode_batch_slice;
use tracing::warn;

use crate::iggy_index::{IGGY_INDEX_SIZE, IggyIndex};
use crate::remote_segments::SegmentIndexCheck;
use crate::segment_chain::{SegmentHasher, SegmentRecord};
use crate::segment_recovery::MAX_RECOVERABLE_BATCH_BYTES;
use crate::segment_verify::{Divergence, log_divergence};
use crate::state_transfer::ChunkHasher;
use crate::{WalFile, WalStorage};

/// Bytes of a file that one piece of a put body holds.
const UPLOAD_PIECE_LEN: usize = 1 << 20;

/// Budget for a hint as dense as one entry per batch of the largest legal segment.
/// Historical hints can repeat entries, so their count need not track their own log's size.
pub const MAX_SPARSE_INDEX_BYTES: u64 = (MAX_TOPIC_SEGMENT_SIZE + MAX_RECOVERABLE_BATCH_BYTES)
    / BATCH_HEADER_SIZE as u64
    * IGGY_INDEX_SIZE as u64;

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
    #[error("the store holds a different object under {key:?}: {divergence}")]
    Diverged {
        /// The object key.
        key: String,
        /// How the stored object differs from the record.
        divergence: Divergence,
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
pub type UploadOutcome = Result<Result<StoredSegment, UploadError>, TierJobCancelled>;

/// What an upload that stored its segment learned of the store's copy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct StoredSegment {
    /// The largest timestamp the store held the `.log` with already, when it
    /// is larger than the one the record holds. Two replicas can recover
    /// other ones for the same bytes, and the larger one is the newest
    /// message's.
    pub larger_max_timestamp: Option<u64>,
}

impl StoredSegment {
    /// What the `.log` the store holds with `held` tells about the segment
    /// of `record`.
    fn of(held: &SegmentMetadata, record: &SegmentRecord) -> Self {
        Self {
            larger_max_timestamp: (held.max_timestamp > record.max_timestamp)
                .then_some(held.max_timestamp),
        }
    }
}

/// Runs the uploads of a shard, behind a pointer, so the shard does not carry
/// the executor's type.
pub trait SegmentUploader {
    /// Upload `upload` under `scope`. The upload stops when the scope is
    /// cancelled, as when its partition loses primacy.
    fn upload(
        &self,
        upload: SegmentUpload,
        scope: TierScopeToken,
        storage: WalStorage,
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
        storage: WalStorage,
    ) -> LocalBoxFuture<'static, UploadOutcome> {
        let layout = self.layout.clone();
        let pace = self.pace.clone();
        let request =
            TierJobRequest::new(TierJobClass::Upload, scope).with_bytes(upload.record.size);
        self.executor
            .submit(request, move |store| async move {
                upload_segment_at(&*store, &storage, &layout, &upload, pace).await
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
) -> Result<StoredSegment, UploadError> {
    upload_segment_at(
        store,
        &WalStorage::new(upload.disk_io),
        layout,
        upload,
        None,
    )
    .await
}

async fn upload_segment_at<S: ObjectStore>(
    store: &S,
    storage: &WalStorage,
    layout: &KeyLayout,
    upload: &SegmentUpload,
    pace: Option<Rc<dyn UploadPace>>,
) -> Result<StoredSegment, UploadError> {
    let key = |object| {
        layout.segment_key(&SegmentKey {
            prefix: upload.prefix,
            start_offset: upload.record.start_offset,
            object,
        })
    };
    upload_segment_under(
        store,
        storage,
        upload,
        key(SegmentObject::Log),
        &key(SegmentObject::Index),
        IndexKeyKind::Start,
        pace,
    )
    .await
}

/// Store the `.log` of `upload` under `log_key`, read at `pace`, and then its
/// `.index` under `index_key`.
///
/// An object that is there already counts as stored when it is the same one:
/// the log has to match the record in everything but its largest timestamp,
/// which two replicas can recover otherwise for the same bytes, and a bound
/// index must point to its batch headers. A checked upload can replace a
/// stale start-key hint after verifying the remote log independently. The
/// index carries the metadata of the stored log. A stored log with a larger
/// largest timestamp than the record's is reported in the returned
/// [`StoredSegment`].
///
/// # Errors
/// [`UploadError::MediaFault`] when the local files are not what the chain
/// records, [`UploadError::Diverged`] when the store holds something else
/// under a key, and the store's own error otherwise.
pub async fn upload_segment_under<S: ObjectStore>(
    store: &S,
    storage: &WalStorage,
    upload: &SegmentUpload,
    log_key: String,
    index_key: &str,
    key_kind: IndexKeyKind,
    pace: Option<Rc<dyn UploadPace>>,
) -> Result<StoredSegment, UploadError> {
    let record = &upload.record;
    let index = storage
        .open(Path::new(&upload.index_path), OpenMode::Read)
        .await?;
    let index_len = index.length().await?;
    let cursor = IndexCursor::open(index.clone(), index_len, record).await?;
    let log = storage
        .open_data(Path::new(&upload.log_path), OpenMode::Read)
        .await?;
    let verdict = Rc::new(RefCell::new(None));
    let scan = checked_log_pieces(log, *record, cursor, pace, Rc::clone(&verdict));
    let scan = Rc::new(RefCell::new(Box::pin(scan.fuse())));
    let for_put = Rc::clone(&scan);
    let body = PutBody::from_stream(
        record.size,
        stream::poll_fn(move |cx| for_put.borrow_mut().as_mut().poll_next(cx)),
    );
    let stored = store_with_index(
        store,
        record,
        LogPut {
            key: log_key,
            key_kind,
            body: ready(Ok(body)),
            parts: PutParts::Whole,
        },
        index_key,
        async {
            // A provider may return 412 before consuming any or all of the log.
            // Finish the same scan before publishing an index for the existing log.
            while verdict.borrow().is_none() {
                if !matches!(
                    poll_fn(|cx| scan.borrow_mut().as_mut().poll_next(cx)).await,
                    Some(Ok(_))
                ) {
                    break;
                }
            }
            let crc = verdict
                .take()
                .ok_or_else(|| io::Error::other("missing index verification"))??;
            Ok((
                PutBody::from_stream(index_len, pieces(index, index_len)),
                crc,
            ))
        },
    )
    .await;
    // A provider chooses its own error for a failed request body.
    if let Some(Err(failure)) = verdict.take() {
        return Err(failure);
    }
    stored
}

/// Which segment bounds identify the paired log and sparse index in the bucket.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum IndexKeyKind {
    /// An old index can survive reuse of this start by a wider segment.
    Start,
    /// A long-term key includes both the first and the last offsets.
    StartAndEnd,
}

/// The `.log` of a segment for [`store_segment`]: its key, its body, asked
/// for when its put starts, and whether its put may go up in parts.
pub struct LogPut<F> {
    pub key: String,
    pub key_kind: IndexKeyKind,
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
    store_with_index(store, record, log, index_key, async {
        Ok((index.await.map_err(UploadError::Store)?, index_crc32c))
    })
    .await
    .map(drop)
}

async fn store_with_index<S: ObjectStore>(
    store: &S,
    record: &SegmentRecord,
    upload: LogPut<impl Future<Output = Result<PutBody, ObjectStoreError>>>,
    index_key: &str,
    index: impl Future<Output = Result<(PutBody, u32), UploadError>>,
) -> Result<StoredSegment, UploadError> {
    let LogPut {
        key: log_key,
        key_kind,
        body: log_body,
        parts: log_parts,
    } = upload;
    let log_body = log_body.await.map_err(UploadError::Store)?;
    // A reader takes the index only when its metadata equals the log's, so the
    // index carries what the stored log holds, not what this replica records.
    let (existing_log, segment) = put_log(store, record, &log_key, log_body, log_parts).await?;

    // Indexes predate the log binding. Even a correctly sized legacy index
    // may name different batches after this start offset is reused.
    let repair = match store.head(index_key).await {
        Ok(held) if !is_whole_index(&held) => {
            return Err(UploadError::Diverged {
                key: index_key.to_owned(),
                divergence: Divergence::IndexEntries { stored: held.size },
            });
        }
        Ok(held) => {
            let log = match existing_log {
                Some(log) => log,
                None => confirm_log(store, &log_key, record).await?.0,
            };
            if key_kind == IndexKeyKind::StartAndEnd
                || (held.size <= MAX_SPARSE_INDEX_BYTES
                    && SegmentMetadata::try_from(&held.metadata) == Ok(segment))
            {
                match verify_existing_index(store, record, (&log_key, &log), (index_key, &held))
                    .await
                {
                    Ok(()) => return Ok(StoredSegment::of(&segment, record)),
                    Err(ObjectStoreError::IndexMismatch { key })
                        if key_kind == IndexKeyKind::Start && key == index_key => {}
                    Err(error) => return Err(error.into()),
                }
            }
            if held.etag.is_empty() {
                return Err(missing_version(index_key).into());
            }
            Some((log, held))
        }
        // S3 can hide a missing key behind 403 without ListBucket permission.
        // Conditional creation still protects an existing, unreadable index.
        Err(ObjectStoreError::NotFound { .. } | ObjectStoreError::Auth(_)) => None,
        Err(error) => return Err(UploadError::Store(error)),
    };
    let (body, index_crc32c) = index.await?;
    let mode = match &repair {
        Some((log, held)) => {
            same_version(index_key, held, &store.head(index_key).await?)?;
            verify_repair_log(store, &log_key, log, record).await?;
            PutMode::IfMatch(held.etag.clone())
        }
        None => PutMode::IfAbsent,
    };
    let options = PutOptions {
        mode,
        metadata: UserMetadata::from(&segment),
        crc32c: Some(index_crc32c),
        ..PutOptions::default()
    };
    match store.put(index_key, body, &options).await {
        Ok(_) => {}
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            // Restart from the log. The winner may be an upload for a
            // different segment, even if both indexes have the same size.
            return Err(ObjectStoreError::Contended {
                key: index_key.to_owned(),
            }
            .into());
        }
        Err(error) => return Err(UploadError::Store(error)),
    }

    // A delayed index put can commit after retention deleted its log. It
    // leaves a hint that a later uploader can replace, but earns no advance.
    let (current_log, held) = confirm_log(store, &log_key, record).await?;
    if let Some((log, _)) = repair {
        same_version(&log_key, &log, &current_log)?;
    }
    Ok(StoredSegment::of(&held, record))
}

/// Create the `.log` of `record` under `key` from `body`. A `.log` the store
/// holds there already has to be the same one, see [`confirm_log`], and comes
/// back with its metadata, which can hold another largest timestamp.
async fn put_log<S: ObjectStore>(
    store: &S,
    record: &SegmentRecord,
    key: &str,
    body: PutBody,
    parts: PutParts,
) -> Result<(Option<ObjectMeta>, SegmentMetadata), UploadError> {
    let segment = SegmentMetadata::from(record);
    let options = PutOptions {
        mode: PutMode::IfAbsent,
        metadata: UserMetadata::from(&segment),
        crc32c: Some(record.crc32c),
        parts,
    };
    match store.put(key, body, &options).await {
        Ok(_) => Ok((None, segment)),
        Err(ObjectStoreError::PreconditionFailed { .. }) => {
            let (held, held_segment) = confirm_log(store, key, record).await?;
            if held_segment != segment {
                warn!(
                    key,
                    start_offset = record.start_offset,
                    "the store holds the segment's bytes under another largest timestamp than \
                     this replica records"
                );
            }
            Ok((Some(held), held_segment))
        }
        // The bytes changed after they were checked.
        Err(ObjectStoreError::ChecksumMismatch { .. }) => Err(UploadError::MediaFault {
            start_offset: record.start_offset,
            reason: "its bytes changed while they were sent",
        }),
        Err(error) => Err(UploadError::Store(error)),
    }
}

/// The `.log` under `key` and its segment metadata, when it is the object
/// `record` describes.
async fn confirm_log<S: ObjectStore>(
    store: &S,
    key: &str,
    record: &SegmentRecord,
) -> Result<(ObjectMeta, SegmentMetadata), UploadError> {
    let diverged = |divergence| UploadError::Diverged {
        key: key.to_owned(),
        divergence,
    };
    let held = match store.head(key).await {
        Ok(held) => held,
        Err(ObjectStoreError::NotFound { .. }) => {
            return Err(UploadError::Store(ObjectStoreError::Contended {
                key: key.to_owned(),
            }));
        }
        Err(error) => return Err(UploadError::Store(error)),
    };
    if let Some(divergence) = log_divergence(&held, record) {
        return Err(diverged(divergence));
    }
    let segment =
        SegmentMetadata::try_from(&held.metadata).map_err(|_| diverged(Divergence::Metadata))?;
    Ok((held, segment))
}

async fn verify_existing_index<S: ObjectStore>(
    store: &S,
    record: &SegmentRecord,
    (log_key, log): (&str, &ObjectMeta),
    (index_key, index): (&str, &ObjectMeta),
) -> Result<(), ObjectStoreError> {
    let check = SegmentIndexCheck::from(record);
    let verify_ranges = || {
        verify_indexed_ranges(
            (log_key, log),
            (index_key, index),
            &check,
            record.crc32c,
            async |key, range| store.get_range(key, range).await,
        )
    };
    if !store.verification_read_budget(1).is_zero() {
        return match store
            .head_verified_indexed(
                log_key,
                index_key,
                record.size,
                &check,
                &VerificationProgress::default(),
            )
            .await
        {
            Ok(Some((current_log, current_index))) => {
                same_version(log_key, log, &current_log)?;
                same_version(index_key, index, &current_index)
            }
            Ok(None) => Err(ObjectStoreError::Unsupported(
                "filesystem log and index verification".to_owned(),
            )),
            Err(ObjectStoreError::IndexMismatch { .. }) => {
                // A failed filesystem scan does not return the versions it checked.
                verify_ranges().await?;
                Err(ObjectStoreError::Contended {
                    key: index_key.to_owned(),
                })
            }
            Err(error) => Err(error),
        };
    }
    verify_ranges().await?;
    let (current_log, current_index) =
        futures::future::try_join(store.head(log_key), store.head(index_key)).await?;
    same_version(log_key, log, &current_log)?;
    same_version(index_key, index, &current_index)
}

async fn verify_repair_log<S: ObjectStore>(
    store: &S,
    key: &str,
    log: &ObjectMeta,
    record: &SegmentRecord,
) -> Result<(), UploadError> {
    if log.etag.is_empty() {
        return Err(missing_version(key).into());
    }
    // An index mismatch can stop the pair walk before it checks the log body.
    let mut hasher = SegmentHasher::default();
    let mut offset = 0;
    while offset < record.size {
        let end = offset + piece_len(record.size - offset) as u64;
        let range = store.get_range(key, offset..end).await?;
        if range.etag != log.etag || range.size != log.size {
            return Err(ObjectStoreError::Contended {
                key: key.to_owned(),
            }
            .into());
        }
        if range.bytes.len() as u64 != end - offset {
            return Err(
                ObjectStoreError::Malformed(format!("{key:?}: unexpected range length")).into(),
            );
        }
        hasher.update(&range.bytes);
        offset = end;
    }
    let digest = hasher.finalize();
    if (digest.blake3, digest.crc32c) != (record.hash, record.crc32c) {
        return Err(UploadError::Diverged {
            key: key.to_owned(),
            divergence: Divergence::Hash,
        });
    }
    same_version(key, log, &store.head(key).await?)?;
    Ok(())
}

fn same_version(
    key: &str,
    initial: &ObjectMeta,
    current: &ObjectMeta,
) -> Result<(), ObjectStoreError> {
    if initial == current {
        Ok(())
    } else {
        Err(ObjectStoreError::Contended {
            key: key.to_owned(),
        })
    }
}

fn missing_version(key: &str) -> ObjectStoreError {
    ObjectStoreError::Malformed(format!("{key:?}: missing object version"))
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

/// The index checksum becomes usable only when the log and every index entry match.
type IndexVerdict = Rc<RefCell<Option<Result<u32, UploadError>>>>;

fn checked_log_pieces(
    file: WalFile,
    record: SegmentRecord,
    index: IndexCursor,
    pace: Option<Rc<dyn UploadPace>>,
    verdict: IndexVerdict,
) -> impl Stream<Item = io::Result<Bytes>> + 'static {
    let check = LogCheck {
        record,
        index,
        hasher: SegmentHasher::default(),
        partial: Vec::new(),
        position: 0,
    };
    stream::try_unfold((file, check), move |(file, mut check)| {
        let pace = pace.clone();
        let verdict = Rc::clone(&verdict);
        async move {
            match check.next_piece(&file, pace.as_deref()).await {
                Ok(Some(bytes)) => Ok(Some((bytes, (file, check)))),
                Ok(None) => {
                    *verdict.borrow_mut() = Some(Ok(check.index.crc32c));
                    Ok(None)
                }
                Err(error) => {
                    *verdict.borrow_mut() = Some(Err(error));
                    Err(io::Error::other("the segment cannot be sent"))
                }
            }
        }
    })
}

/// `bytes` as a put body that hands them over a piece at a time, so a
/// provider that sums or copies what it sends does so in steps, and that a
/// put can send again.
pub fn memory_body(bytes: &Bytes) -> PutBody {
    PutBody::from_bytes_in_pieces(bytes.clone(), MEMORY_PIECE_LEN)
}

/// The first `len` bytes of `file`, a piece at a time.
fn pieces(file: WalFile, len: u64) -> impl Stream<Item = io::Result<Bytes>> + 'static {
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

async fn read_piece(file: &WalFile, position: u64, len: usize) -> io::Result<Bytes> {
    Ok(Bytes::from_owner(file.read_range(position, len).await?))
}

/// Verify batch checksums and sparse entries during the upload's single log read.
struct LogCheck {
    record: SegmentRecord,
    index: IndexCursor,
    hasher: SegmentHasher,
    partial: Vec<u8>,
    /// Byte position of the first batch that has not been checked.
    position: u64,
}

impl LogCheck {
    async fn next_piece(
        &mut self,
        file: &WalFile,
        pace: Option<&dyn UploadPace>,
    ) -> Result<Option<Bytes>, UploadError> {
        let read = self.position + self.partial.len() as u64;
        if read == self.record.size {
            self.finish()?;
            return Ok(None);
        }
        let want = piece_len(self.record.size - read);
        if let Some(pace) = pace {
            pace.admit(want as u64).await;
        }
        let piece = read_piece(file, read, want).await?;
        self.hasher.update(&piece);
        self.partial.extend_from_slice(&piece);
        let mut at = 0;
        while let Some(bytes) = self.partial.get(at..at + BATCH_HEADER_SIZE) {
            let header = BatchHeader::decode(bytes)
                .map_err(|_| self.fault("a batch does not match its checksum"))?;
            if header.batch_length
                > (self.record.size - self.position).min(MAX_RECOVERABLE_BATCH_BYTES)
            {
                return Err(self.fault("a batch is longer than a batch can be"));
            }
            let Some(batch) = self.partial.get(at..at + header.total_size()) else {
                break;
            };
            let checked = decode_batch_slice(batch)
                .map_err(|_| self.fault("a batch does not match its checksum"))?;
            if !self.index.matches(&checked.header, self.position).await? {
                return Err(self.fault("its index does not describe it"));
            }
            at += header.total_size();
            self.position += header.batch_length;
        }
        let _: std::vec::Drain<'_, u8> = self.partial.drain(..at);
        Ok(Some(piece))
    }

    fn finish(&self) -> Result<(), UploadError> {
        let hashes = self.hasher.finalize();
        if !self.partial.is_empty() {
            return Err(self.fault("it ends inside a batch"));
        }
        if (hashes.blake3, hashes.crc32c) != (self.record.hash, self.record.crc32c) {
            return Err(self.fault("its bytes hash to something else"));
        }
        if self.index.next.is_some() {
            return Err(self.fault("its index does not describe it"));
        }
        Ok(())
    }

    const fn fault(&self, reason: &'static str) -> UploadError {
        UploadError::MediaFault {
            start_offset: self.record.start_offset,
            reason,
        }
    }
}

/// Read ahead a bounded number of sparse entries, regardless of the writer's stride.
struct IndexCursor {
    file: WalFile,
    len: u64,
    read: u64,
    window: Bytes,
    next: Option<IggyIndex>,
    crc32c: u32,
}

impl IndexCursor {
    async fn open(file: WalFile, len: u64, record: &SegmentRecord) -> Result<Self, UploadError> {
        let fault = UploadError::MediaFault {
            start_offset: record.start_offset,
            reason: "its index does not describe it",
        };
        if len == 0 || !len.is_multiple_of(IGGY_INDEX_SIZE as u64) || len > MAX_SPARSE_INDEX_BYTES {
            return Err(fault);
        }
        let mut cursor = Self {
            file,
            len,
            read: 0,
            window: Bytes::new(),
            next: None,
            crc32c: 0,
        };
        cursor.advance().await?;
        if cursor
            .next
            .is_some_and(|entry| entry.offset < record.start_offset)
        {
            return Err(fault);
        }
        Ok(cursor)
    }

    async fn matches(&mut self, header: &BatchHeader, position: u64) -> io::Result<bool> {
        let Some(entry) = self.next else {
            return Ok(true);
        };
        if entry.position >= position + header.batch_length {
            return Ok(true);
        }
        if entry != IggyIndex::new(header.base_offset, header.base_timestamp, position) {
            return Ok(false);
        }
        // Some sparse hints repeat the same entry, including across read windows.
        while self.next == Some(entry) {
            self.advance().await?;
        }
        Ok(self
            .next
            .is_none_or(|next| next.position > position && next.offset > entry.offset))
    }

    async fn advance(&mut self) -> io::Result<()> {
        const WINDOW: usize = 1024 * IGGY_INDEX_SIZE;
        if self.window.is_empty() && self.read < self.len {
            let want = usize::try_from((self.len - self.read).min(WINDOW as u64)).unwrap_or(WINDOW);
            self.window = read_piece(&self.file, self.read, want).await?;
            self.read += want as u64;
            self.crc32c = crc32c::crc32c_append(self.crc32c, &self.window);
        }
        self.next = (!self.window.is_empty()).then(|| {
            IggyIndex::new(
                self.window.get_u64_le(),
                self.window.get_u64_le(),
                self.window.get_u64_le(),
            )
        });
        Ok(())
    }
}
