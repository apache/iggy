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

//! The deletion of the objects of segments a tiered partition no longer has.
//!
//! Only the partition primary deletes, and only the objects of a segment that
//! ended at or below the truncation watermark metadata committed, the
//! primary's own trim point and every consumer offset committed on it. A
//! segment waits [`RETIRED_OBJECT_GRACE`] between the moment the primary
//! learned it is gone and the delete.
//!
//! The segments that wait are kept in memory, up to
//! [`RETIRED_SEGMENTS_MAX`]. A primary that starts without them lists its
//! incarnation's objects once and takes up the ones that [`sweepable`]
//! allows and whose log records an end at or below the same bound. A bound
//! hint left after its log also supplies its recorded end. It keeps those
//! that end above that bound, up to [`SWEPT_KEPT_MAX`], and takes each up
//! once the bound passes its end. The same primary lists again and reads on
//! from the first segment it did not read, once nothing is kept or the bound
//! reaches it: after a read above the bound failed, after the kept set was
//! full, and after the queue was. A live incarnation checks the current
//! range and deletes each object conditionally on its inspected etag.
//!
//! A partition that a committed delete removed has no primary left, so
//! [`DeletedIncarnations`] holds its incarnation for the node that saw the
//! delete commit, and [`delete_incarnation`] removes everything the
//! incarnation stored. The same queue takes the orphans that the sweep of
//! [`crate::orphan_sweep`] found, and deletes each in turns of
//! [`crate::orphan_sweep_job::delete_orphan`], each of which checks the store
//! first.
//!
//! A partition that places its batches deletes the objects of long-term
//! segments instead, by the rules of [`crate::long_term_delete`], through
//! the same jobs.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::time::{Duration, SystemTime};

use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::IggyTimestamp;
use iggy_object_store::{
    KeyLayout, ListRequest, LongTermKey, MAX_KEYS_PER_REQUEST, ObjectPrefix, ObjectStore,
    ObjectStoreError, SegmentKey, SegmentMetadata, SegmentObject, SweptUploads, TierExecutor,
    TierJobCancelled, TierJobClass, TierJobRequest, TierScope, TierScopeToken,
};
use tracing::warn;

use crate::long_term_delete::{LongTermNames, SweptLongTerm};
use crate::orphan_sweep::{
    ClaimStamp, OrphanDelete, OrphanGuard, OrphanProgress, OrphanRefusal, RootPages,
};
use crate::orphan_sweep_job::{delete_orphan, list_root, read_claim};

/// How long the objects of a removed segment stay in the store after the
/// primary learned the segment is gone.
pub const RETIRED_OBJECT_GRACE: Duration = Duration::from_mins(10);

/// How long a deleted incarnation waits after a delete of its objects that
/// did not finish, so a store that refuses is not asked on every pass.
pub const INCARNATION_DELETE_RETRY: Duration = Duration::from_mins(1);

/// The most deleted incarnations that wait at once. The queue is memory
/// only, so a delete of more partitions than this leaves the objects of the
/// rest in the store.
pub const MAX_QUEUED_INCARNATIONS: usize = 65_536;

/// The most orphans of the sweep that wait at once, so the rest of
/// [`MAX_QUEUED_INCARNATIONS`] stays free for the incarnations of committed
/// deletes.
pub const MAX_QUEUED_ORPHANS: usize = MAX_QUEUED_INCARNATIONS / 4;

/// The most segments a sweep reads past its bound for a primary to keep
/// until the bound passes them. A later sweep of the same primary reads on
/// from the first one it left out, once nothing is kept or the bound
/// reaches that segment.
pub const SWEPT_KEPT_MAX: usize = 256;

/// The most segments whose objects wait for their delete at once. While a
/// consumer offset holds the bound below them, every segment that retention
/// removes waits, so the queue leaves the rest out and a later sweep of the
/// same primary finds their objects, once the queue is at most half full.
pub const RETIRED_SEGMENTS_MAX: usize = 4096;

/// The most segments whose objects of one kind fit one delete call to the
/// store.
const SEGMENTS_PER_DELETE_CALL: usize = MAX_KEYS_PER_REQUEST;

/// Intact retired segments each need two HEADs and two conditional deletes
/// while holding a delete slot shared with other partitions.
pub const RETIRED_SEGMENTS_PER_TURN: usize = 8;

/// The most delete jobs in a row before a sweep that has more to read gets a
/// turn, so segments that become due on every pass cannot hold back the
/// objects the sweep has not read yet.
pub const DELETES_PER_SWEEP_TURN: u32 = 4;

/// What one job does in the store for a partition.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectDeleteWork {
    /// List segment starts and read the range of each candidate from `from`
    /// on that [`sweepable`] selects for the partition's `segment_starts` and
    /// `bound`, and of up to `SWEPT_KEPT_MAX` more that it selects for
    /// `keep_up_to`. If the `.log` is missing, the `.index` can supply its
    /// bound log range when its recorded start matches the key.
    Sweep {
        /// The first offsets of the partition's own segments, ascending.
        segment_starts: Vec<u64>,
        /// The last offset a segment may hold for its objects to be deleted.
        bound: u64,
        /// The last offset a segment may hold for the primary to keep it
        /// until `bound` passes it: the primary's own trim point.
        keep_up_to: u64,
        /// The first offset of the segments the sweep reads: 0 for the first
        /// listing of a primary, else where the reads of the one before it
        /// stopped.
        from: u64,
    },
    /// Delete the `.index` and then the `.log` of the segments that start
    /// at these offsets.
    Delete {
        /// The first offset of each segment to delete.
        start_offsets: Vec<u64>,
        /// Conditional deletes that did not confirm durability on an earlier turn.
        retry_etags: BTreeMap<u64, (SegmentObject, String)>,
        /// The last offset a deleted segment may hold: the lowest of the
        /// committed truncation watermark, the primary's own trim point and
        /// the lowest offset a consumer or a consumer group committed or
        /// the primary staged, at dispatch.
        bound: u64,
    },
    /// Delete every segment object and the manifest of the incarnation,
    /// which a committed delete removed.
    DeleteIncarnation,
    /// List the objects of the incarnation's long-term segments, and sort
    /// them by what the long-term `log` names.
    SweepLongTerm {
        /// What the long-term log names, by the offsets of each object.
        log: LongTermNames,
    },
    /// Delete the `.index` and then the `.log` of the long-term segments
    /// with these first and last offsets.
    DeleteLongTerm {
        /// The first and the last offset of each segment to delete.
        segments: Vec<(u64, u64)>,
    },
    /// Run one turn of the delete of an incarnation that the orphan sweep
    /// found, from where the turns before it stopped, once the store still
    /// holds what the guard records.
    DeleteOrphan(OrphanGuard, OrphanProgress),
}

/// A job the partition's owner captured, to run under the scope it came with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectDeleteJob {
    /// The partition's own number for the job, which its result carries back.
    pub id: u64,
    /// The prefix of the partition incarnation's objects.
    pub prefix: ObjectPrefix,
    /// What the job deletes or lists.
    pub work: ObjectDeleteWork,
}

/// What the shard should account for or schedule after settling a job.
#[derive(Default)]
pub struct ObjectDeleteProgress {
    /// Long-term objects removed by this job.
    pub long_term_deleted: usize,
    /// Bound of a full successful turn with more eligible retired segments.
    pub continue_through: Option<u64>,
}

/// What a job that ran to its end found or left.
#[derive(Debug)]
pub enum ObjectDeleteDone {
    /// What a sweep listed and read, or why it stopped.
    Swept(Result<SweptObjects, ObjectStoreError>),
    /// What a delete of retired segments must revisit.
    Deleted {
        /// Failed starts, with the last unconfirmed conditional delete, if any.
        failed: BTreeMap<u64, Option<(SegmentObject, String)>>,
        /// Objects whose recorded ends require a later watermark.
        wider: Vec<(u64, u64)>,
    },
    /// How many objects of a deleted incarnation are still to delete, or why
    /// its listing stopped.
    IncarnationDeleted(Result<usize, ObjectStoreError>),
    /// What a listing of the long-term objects found, or why it stopped.
    LongTermSwept(Result<SweptLongTerm, ObjectStoreError>),
    /// The first and the last offset of the long-term segments that still
    /// have an object.
    LongTermDeleted {
        /// The first and the last offset of each segment that still has an
        /// object.
        failed: Vec<(u64, u64)>,
    },
    /// What a turn of the delete of an orphan did, or why it stopped.
    OrphanDeleted(Result<OrphanDelete, ObjectStoreError>),
}

/// What a job ended as: its own result, or a cancellation before it finished.
pub type ObjectDeleteOutcome = Result<ObjectDeleteDone, TierJobCancelled>;

/// What a read of the claim of the root found, see
/// `orphan_sweep_job::read_claim`.
pub type ClaimReadOutcome = Result<Result<Option<ClaimStamp>, ObjectStoreError>, TierJobCancelled>;

/// What one listing job of the root read, see
/// `orphan_sweep_job::list_root`.
pub type RootListOutcome = Result<Result<RootPages, ObjectStoreError>, TierJobCancelled>;

/// What one page of a sweep of abandoned uploads in parts did, or that its
/// scope was cancelled first.
pub type UploadSweepOutcome = Result<Result<SweptUploads, ObjectStoreError>, TierJobCancelled>;

/// A job to run, with the token of the scope its owner keeps.
pub type ObjectDeleteStart = (ObjectDeleteJob, TierScopeToken);

/// Runs the object deletes of a shard, behind a pointer, so the shard does
/// not carry the executor's type.
pub trait ObjectDeleter {
    /// Submit `job` under `scope` and return its completion. Submitting on
    /// this call preserves the pump's order across partitions. The job stops
    /// when the scope is cancelled, as when its partition loses primacy.
    fn run(
        &self,
        job: ObjectDeleteJob,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, ObjectDeleteOutcome>;

    /// Read the claim of the root for a sweep of orphans, under `scope`.
    fn read_claim(&self, scope: TierScopeToken) -> LocalBoxFuture<'static, ClaimReadOutcome>;

    /// List the next pages of the root for a sweep of orphans, after `after`
    /// or from the first key, under `scope`, for a claim of the root the
    /// store committed at `claimed_at`.
    fn list_root(
        &self,
        after: Option<String>,
        claimed_at: SystemTime,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, RootListOutcome>;

    /// Remove one page, after `after`, of the uploads in parts under the
    /// root that began more than `older_than` ago, under `scope`, see
    /// [`ObjectStore::sweep_uploads`]. A deleter without a store of uploads
    /// in parts removes nothing.
    fn sweep_uploads(
        &self,
        older_than: Duration,
        after: Option<String>,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, UploadSweepOutcome> {
        let _: (Duration, Option<String>, TierScopeToken) = (older_than, after, scope);
        Box::pin(std::future::ready(Ok(Ok(SweptUploads::default()))))
    }
}

/// Deletes through a tier executor. Deletes go in its delete class and a
/// sweep in its housekeeping class, so neither takes a slot from an upload or
/// a read.
///
/// The delete of an incarnation is one job of the delete class, its listing
/// included, and so is each turn of the delete of an orphan. The read of the
/// claim of the root and each listing job of an orphan sweep are
/// housekeeping.
pub struct ExecutorDeleter<E> {
    executor: E,
    layout: KeyLayout,
}

impl<E> ExecutorDeleter<E> {
    /// Jobs that go through `executor`, with the object keys of `layout`.
    #[must_use]
    pub const fn new(executor: E, layout: KeyLayout) -> Self {
        Self { executor, layout }
    }

    /// The executor the jobs go through.
    #[must_use]
    pub const fn executor(&self) -> &E {
        &self.executor
    }
}

impl<E: TierExecutor> ObjectDeleter for ExecutorDeleter<E> {
    fn run(
        &self,
        job: ObjectDeleteJob,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, ObjectDeleteOutcome> {
        let layout = self.layout.clone();
        let prefix = job.prefix;
        match job.work {
            ObjectDeleteWork::Sweep {
                segment_starts,
                bound,
                keep_up_to,
                from,
            } => self
                .executor
                .submit(
                    TierJobRequest::new(TierJobClass::Housekeeping, scope),
                    move |store| async move {
                        ObjectDeleteDone::Swept(
                            sweep_segments(
                                &*store,
                                &layout,
                                &prefix,
                                &segment_starts,
                                bound,
                                keep_up_to,
                                from,
                            )
                            .await,
                        )
                    },
                )
                .boxed_local(),
            ObjectDeleteWork::Delete {
                start_offsets,
                retry_etags,
                bound,
            } => self
                .executor
                .submit(
                    TierJobRequest::new(TierJobClass::Delete, scope),
                    move |store| async move {
                        delete_retired_segments(
                            &*store,
                            &layout,
                            &prefix,
                            &start_offsets,
                            retry_etags,
                            bound,
                        )
                        .await
                    },
                )
                .boxed_local(),
            ObjectDeleteWork::DeleteIncarnation => self
                .executor
                .submit(
                    TierJobRequest::new(TierJobClass::Delete, scope),
                    move |store| async move {
                        ObjectDeleteDone::IncarnationDeleted(
                            delete_incarnation(&*store, &layout, &prefix).await,
                        )
                    },
                )
                .boxed_local(),
            ObjectDeleteWork::SweepLongTerm { log } => self
                .executor
                .submit(
                    TierJobRequest::new(TierJobClass::Housekeeping, scope),
                    move |store| async move {
                        ObjectDeleteDone::LongTermSwept(
                            sweep_long_term(&*store, &layout, &prefix, &log).await,
                        )
                    },
                )
                .boxed_local(),
            ObjectDeleteWork::DeleteLongTerm { segments } => self
                .executor
                .submit(
                    TierJobRequest::new(TierJobClass::Delete, scope),
                    move |store| async move {
                        ObjectDeleteDone::LongTermDeleted {
                            failed: delete_long_term_segments(&*store, &layout, &prefix, &segments)
                                .await,
                        }
                    },
                )
                .boxed_local(),
            ObjectDeleteWork::DeleteOrphan(guard, progress) => self
                .executor
                .submit(
                    TierJobRequest::new(TierJobClass::Delete, scope),
                    move |store| async move {
                        ObjectDeleteDone::OrphanDeleted(
                            delete_orphan(&*store, &layout, &prefix, &guard, progress).await,
                        )
                    },
                )
                .boxed_local(),
        }
    }

    fn read_claim(&self, scope: TierScopeToken) -> LocalBoxFuture<'static, ClaimReadOutcome> {
        let layout = self.layout.clone();
        self.executor
            .submit(
                TierJobRequest::new(TierJobClass::Housekeeping, scope),
                move |store| async move { read_claim(&*store, &layout).await },
            )
            .boxed_local()
    }

    fn list_root(
        &self,
        after: Option<String>,
        claimed_at: SystemTime,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, RootListOutcome> {
        let layout = self.layout.clone();
        self.executor
            .submit(
                TierJobRequest::new(TierJobClass::Housekeeping, scope),
                move |store| async move { list_root(&*store, &layout, after, claimed_at).await },
            )
            .boxed_local()
    }

    /// One page in one job of the housekeeping class.
    fn sweep_uploads(
        &self,
        older_than: Duration,
        after: Option<String>,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, UploadSweepOutcome> {
        let layout = self.layout.clone();
        self.executor
            .submit(
                TierJobRequest::new(TierJobClass::Housekeeping, scope),
                // The tier store bounds each request of the page by its own
                // request timeout.
                move |store| async move {
                    store
                        .sweep_uploads(&layout, older_than, after.as_deref(), Duration::MAX)
                        .await
                },
            )
            .boxed_local()
    }
}

/// Delete the objects under `keys`, at most [`MAX_KEYS_PER_REQUEST`] in one
/// call to the store, and return the keys that were not deleted.
///
/// A key without an object counts as deleted, so sending the same keys again
/// is harmless. Once the store refuses a whole call, the keys after it are
/// not sent and count as failed.
pub async fn delete_objects<S: ObjectStore>(store: &S, keys: &[String]) -> Vec<String> {
    let mut failed = Vec::new();
    let mut calls = keys.chunks(MAX_KEYS_PER_REQUEST);
    for call in calls.by_ref() {
        let Ok(outcome) = store.delete(call).await else {
            failed.extend_from_slice(call);
            break;
        };
        failed.extend(outcome.failed.into_iter().map(|failure| failure.key));
    }
    failed.extend(calls.flatten().cloned());
    failed
}

async fn delete_retired_segments<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    starts: &[u64],
    mut retry_etags: BTreeMap<u64, (SegmentObject, String)>,
    bound: u64,
) -> ObjectDeleteDone {
    let mut failed = BTreeMap::new();
    let mut wider = Vec::new();
    for &start in starts {
        let mut retry = retry_etags.remove(&start);
        match delete_retired_segment(store, layout, prefix, start, bound, &mut retry).await {
            Ok(Some(end)) => wider.push((start, end)),
            Ok(None) => {}
            Err(error) => {
                warn!(start, %error, "retired segment delete failed");
                drop(failed.insert(start, retry));
            }
        }
    }
    ObjectDeleteDone::Deleted { failed, wider }
}

async fn delete_retired_segment<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    start_offset: u64,
    bound: u64,
    retry: &mut Option<(SegmentObject, String)>,
) -> Result<Option<u64>, ObjectStoreError> {
    let segment_key = |object| {
        layout.segment_key(&SegmentKey {
            prefix: *prefix,
            start_offset,
            object,
        })
    };
    let index = segment_key(SegmentObject::Index);
    let inspect = async |key: &str, object| match store.head(key).await {
        Ok(held) => Ok(Some(held)),
        Err(ObjectStoreError::NotFound { .. }) => {
            // An unlink can be visible while its directory sync still needs a retry.
            if let Some((pending, etag)) = retry.as_ref()
                && *pending == object
            {
                store.delete_if_match(key, etag).await?;
            }
            Ok(None)
        }
        Err(error) => Err(error),
    };
    // Snapshot the hint before the log to avoid targeting a later upload.
    // A late put can still leave an orphan, and identical hints can reuse an
    // etag. Upload checks the hint's log binding and cold reads can rebuild it.
    let hint = inspect(&index, SegmentObject::Index).await?;
    let log = segment_key(SegmentObject::Log);
    let held = inspect(&log, SegmentObject::Log).await?;
    let mut remove = async |key: &str, object, etag: String| {
        let result = store.delete_if_match(key, &etag).await;
        if result.is_err() {
            *retry = Some((object, etag));
        }
        result
    };
    let Some(held) = held else {
        if let Some(hint) = hint
            && let Ok(segment) = SegmentMetadata::try_from(&hint.metadata)
            && segment.start_offset == start_offset
        {
            if segment.end_offset > bound {
                return Ok(Some(segment.end_offset));
            }
            remove(&index, SegmentObject::Index, hint.etag).await?;
        }
        return Ok(None);
    };
    let Ok(metadata) = SegmentMetadata::try_from(&held.metadata) else {
        warn!(
            log,
            "keeping a retired segment without readable range metadata"
        );
        return Ok(None);
    };
    if metadata.start_offset != start_offset || metadata.size != held.size {
        warn!(
            log,
            "keeping a retired segment whose metadata disagrees with the object"
        );
        return Ok(None);
    }
    if metadata.end_offset > bound {
        return Ok(Some(metadata.end_offset));
    }
    if let Some(hint) = hint {
        remove(&index, SegmentObject::Index, hint.etag).await?;
    }
    remove(&log, SegmentObject::Log, held.etag).await?;
    Ok(None)
}

/// Delete the segments at `start_offsets` of a deleted incarnation and return
/// the starts that still have an object. Live incarnations check the stored
/// range and etags in `delete_retired_segment` instead.
///
/// Every `.index` is deleted before any `.log`, and a segment keeps its
/// `.log` if its `.index` delete fails. A live incarnation can remove a lone
/// index only if its log-binding metadata records the start named by its key
/// and an end at or below both the committed watermark and the trim point.
pub async fn delete_segments<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    start_offsets: &[u64],
) -> Vec<u64> {
    let mut failed =
        delete_segment_objects(store, layout, prefix, start_offsets, SegmentObject::Index).await;
    let without_index: Vec<u64> = start_offsets
        .iter()
        .copied()
        .filter(|start_offset| !failed.contains(start_offset))
        .collect();
    failed.extend(
        delete_segment_objects(store, layout, prefix, &without_index, SegmentObject::Log).await,
    );
    failed.into_iter().collect()
}

/// Delete the `object` of every segment of `prefix` that starts at one of
/// `start_offsets`, and return the first offsets of the segments that still
/// have it.
async fn delete_segment_objects<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    start_offsets: &[u64],
    object: SegmentObject,
) -> BTreeSet<u64> {
    let keys: Vec<String> = start_offsets
        .iter()
        .map(|start_offset| {
            layout.segment_key(&SegmentKey {
                prefix: *prefix,
                start_offset: *start_offset,
                object,
            })
        })
        .collect();
    let failed: HashSet<String> = delete_objects(store, &keys).await.into_iter().collect();
    start_offsets
        .iter()
        .zip(&keys)
        .filter(|(_, key)| failed.contains(*key))
        .map(|(start_offset, _)| *start_offset)
        .collect()
}

/// The first offset of every segment object the store lists for `prefix`.
///
/// A key under the listing prefix that the layout did not build for this
/// incarnation is left out, so nothing ever deletes it.
///
/// # Errors
/// The store's error for the page that failed. Nothing is returned for the
/// pages before it: a partial listing cannot tell where a segment ends.
pub async fn list_segment_starts<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
) -> Result<BTreeSet<u64>, ObjectStoreError> {
    Ok(list_incarnation(store, layout, prefix)
        .await?
        .segments
        .into_keys()
        .collect())
}

/// List the segment objects of `prefix`, and read where each segment from
/// `from` on ends that [`sweepable`] takes for `segment_starts` and `bound`.
///
/// Of the others that it takes for `keep_up_to`, the first
/// `SWEPT_KEPT_MAX` are read too, for the primary to keep. The reads stop
/// there, or at the first of them that fails, and
/// [`SweptObjects::unread_from`] says where, so the primary reads on from
/// there later.
///
/// The end is the one in the user metadata of the segment's `.log` object,
/// read with a HEAD. If the log is missing, a second HEAD reads the `.index`.
/// Its log-binding metadata must record the start named by its key to supply
/// the end. An unbound legacy index has no proven range.
///
/// # Errors
/// The store's error for the listing page or a HEAD that failed at or below
/// `bound`, unless the HEAD found no object. Nothing is returned for what
/// came before it, so the caller sweeps again and no segment is passed over
/// for good.
pub async fn sweep_segments<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    segment_starts: &[u64],
    bound: u64,
    keep_up_to: u64,
    from: u64,
) -> Result<SweptObjects, ObjectStoreError> {
    let listed = list_segment_starts(store, layout, prefix).await?;
    let mut end_offsets = BTreeMap::new();
    let mut unread_from = None;
    let mut kept = 0;
    let readable = sweepable(&listed, segment_starts, bound.max(keep_up_to))
        .into_iter()
        .filter(|(start_offset, _)| *start_offset >= from);
    for (start_offset, last_possible) in readable {
        let above_bound = last_possible > bound;
        if above_bound {
            if kept == SWEPT_KEPT_MAX {
                unread_from = Some(start_offset);
                break;
            }
            kept += 1;
        }
        let key_of = |object| {
            layout.segment_key(&SegmentKey {
                prefix: *prefix,
                start_offset,
                object,
            })
        };
        let mut key = key_of(SegmentObject::Log);
        let mut read = store.head(&key).await;
        if matches!(read, Err(ObjectStoreError::NotFound { .. })) {
            key = key_of(SegmentObject::Index);
            read = store.head(&key).await;
        }
        let held = match read {
            Ok(held) => held,
            Err(ObjectStoreError::NotFound { .. }) => continue,
            Err(error) if above_bound => {
                warn!(
                    key,
                    %error,
                    "a segment object above the delete bound was not read, and a later sweep reads on from it"
                );
                unread_from = Some(start_offset);
                break;
            }
            Err(error) => return Err(error),
        };
        match SegmentMetadata::try_from(&held.metadata) {
            Ok(metadata) if metadata.start_offset == start_offset => {
                let _: Option<u64> = end_offsets.insert(start_offset, metadata.end_offset);
            }
            Ok(metadata) => warn!(
                key,
                start_offset = metadata.start_offset,
                "a segment object records another first offset than its key and is kept"
            ),
            Err(error) => warn!(
                key,
                %error,
                "the metadata of a segment object does not decode and the object is kept"
            ),
        }
    }
    Ok(SweptObjects {
        listed,
        end_offsets,
        unread_from,
    })
}

/// List the objects of the long-term segments of `prefix`, and sort them by
/// what the long-term `log` names.
///
/// A segment is found by either of its objects, so one that lost only its
/// `.index` is still reported.
///
/// # Errors
/// The store's error for the listing page that failed. Nothing is returned
/// for the pages before it, so the caller lists again.
pub async fn sweep_long_term<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    log: &LongTermNames,
) -> Result<SweptLongTerm, ObjectStoreError> {
    let listed = list_incarnation(store, layout, prefix).await?;
    Ok(SweptLongTerm::classified(listed.long_term, log))
}

/// Delete every segment object the store lists for `prefix`, those of
/// long-term segments included, then the incarnation's manifest, and return
/// how many objects are still to delete.
///
/// Only for an incarnation a committed delete removed: nothing here asks
/// whether a segment is still in use. The keys are the listed ones the
/// layout parses, so a key under the listing prefix that the layout did not
/// build for this incarnation stays. Deletes stop at the first call that
/// leaves an object behind, and the manifest goes only after every segment
/// did. Running it again deletes what is left.
///
/// # Errors
/// The store's error for the listing page that failed. Nothing is deleted
/// then.
pub async fn delete_incarnation<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
) -> Result<usize, ObjectStoreError> {
    let listed = list_incarnation(store, layout, prefix).await?;
    let start_offsets: Vec<u64> = listed.segments.into_keys().collect();
    let mut segment_calls = start_offsets.chunks(SEGMENTS_PER_DELETE_CALL);
    let mut segments_left = 0;
    for call in segment_calls.by_ref() {
        segments_left = delete_segments(store, layout, prefix, call).await.len();
        if segments_left > 0 {
            break;
        }
    }
    segments_left += segment_calls.map(<[u64]>::len).sum::<usize>();
    let long_term: Vec<(u64, u64)> = listed.long_term.into_iter().collect();
    let mut calls = long_term.chunks(SEGMENTS_PER_DELETE_CALL);
    if segments_left == 0 {
        for call in calls.by_ref() {
            segments_left = delete_long_term_segments(store, layout, prefix, call)
                .await
                .len();
            if segments_left > 0 {
                break;
            }
        }
    }
    segments_left += calls.map(<[(u64, u64)]>::len).sum::<usize>();
    if segments_left > 0 {
        // The manifest is the one object left to count besides them.
        return Ok(segments_left + 1);
    }
    Ok(delete_objects(store, &[layout.manifest_key(prefix)])
        .await
        .len())
}

/// What the store lists for one incarnation.
#[derive(Default)]
pub struct IncarnationObjects {
    /// The objects of every segment keyed by its start, by that start.
    pub segments: BTreeMap<u64, ListedSegment>,
    /// The first and the last offset of every object of a long-term segment.
    long_term: BTreeSet<(u64, u64)>,
}

/// The sizes of the objects the store lists for one segment keyed by its
/// start. `None` for an object it does not list.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ListedSegment {
    pub(crate) log_size: Option<u64>,
    pub(crate) index_size: Option<u64>,
}

/// The segment objects the store lists for `prefix`, of both kinds of key.
/// A key the layout did not build for this incarnation is left out.
pub async fn list_incarnation<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
) -> Result<IncarnationObjects, ObjectStoreError> {
    let listing_prefix = layout.incarnation_prefix(prefix);
    let mut listed = IncarnationObjects::default();
    let mut continuation: Option<String> = None;
    loop {
        let request = ListRequest::new(&listing_prefix);
        let request = continuation
            .as_deref()
            .map_or(request, |continuation| request.after(continuation));
        let page = store.list(&request).await?;
        for object in &page.objects {
            if let Some(key) = layout.parse_segment_key(&object.key) {
                if key.prefix == *prefix {
                    let segment = listed.segments.entry(key.start_offset).or_default();
                    match key.object {
                        SegmentObject::Log => segment.log_size = Some(object.size),
                        SegmentObject::Index => segment.index_size = Some(object.size),
                    }
                }
            } else if let Some(key) = layout.parse_long_term_key(&object.key)
                && key.prefix == *prefix
            {
                let _: bool = listed.long_term.insert((key.start_offset, key.end_offset));
            }
        }
        continuation = page.next;
        if continuation.is_none() {
            return Ok(listed);
        }
    }
}

/// Delete both objects of every long-term segment of `prefix` in `segments`,
/// each named by its first and its last offset.
///
/// Returns the ones that still have an object. Every `.index` goes before
/// any `.log`, as in [`delete_segments`].
pub async fn delete_long_term_segments<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    segments: &[(u64, u64)],
) -> Vec<(u64, u64)> {
    let mut failed =
        delete_long_term_objects(store, layout, prefix, segments, SegmentObject::Index).await;
    let without_index: Vec<(u64, u64)> = segments
        .iter()
        .copied()
        .filter(|segment| !failed.contains(segment))
        .collect();
    failed.extend(
        delete_long_term_objects(store, layout, prefix, &without_index, SegmentObject::Log).await,
    );
    failed.into_iter().collect()
}

/// Delete the `object` of every long-term segment of `prefix` in `segments`,
/// and return the segments that still have it.
async fn delete_long_term_objects<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
    segments: &[(u64, u64)],
    object: SegmentObject,
) -> BTreeSet<(u64, u64)> {
    let keys: Vec<String> = segments
        .iter()
        .map(|&(start_offset, end_offset)| {
            layout.long_term_key(&LongTermKey {
                prefix: *prefix,
                start_offset,
                end_offset,
                object,
            })
        })
        .collect();
    let failed: HashSet<String> = delete_objects(store, &keys).await.into_iter().collect();
    segments
        .iter()
        .zip(&keys)
        .filter(|(_, key)| failed.contains(*key))
        .map(|(segment, _)| *segment)
        .collect()
}

/// The listed segments that the starts after them place at or below `bound`,
/// each as `(first offset, the last offset it can hold)`.
///
/// A key names only where its segment starts. While every primary of an
/// incarnation seals its segments at the same offsets, a segment ends before
/// the next start that is known: the next listed object, or the next segment
/// of the partition's own list. A listed segment is taken only when that
/// offset is at or below `bound`. It is kept when nothing starts after it,
/// and when the partition still lists a segment at its first offset.
///
/// Primaries that sealed at different offsets leave segments that overlap,
/// so this alone does not prove an end: [`SweptObjects::ended_by`] asks the
/// object as well.
///
/// `listed` and `segment_starts` both ascend.
#[must_use]
pub fn sweepable(listed: &BTreeSet<u64>, segment_starts: &[u64], bound: u64) -> Vec<(u64, u64)> {
    listed
        .iter()
        .filter(|start_offset| segment_starts.binary_search(start_offset).is_err())
        .filter_map(|start_offset| {
            let next_listed = listed
                .range((
                    std::ops::Bound::Excluded(*start_offset),
                    std::ops::Bound::Unbounded,
                ))
                .next()
                .copied();
            let next_segment = segment_starts
                .get(segment_starts.partition_point(|start| start <= start_offset))
                .copied();
            let next_start = next_listed.into_iter().chain(next_segment).min()?;
            let last_possible = next_start - 1;
            (last_possible <= bound).then_some((*start_offset, last_possible))
        })
        .collect()
}

/// What a sweep found in the store for one incarnation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SweptObjects {
    /// The first offset of every segment object the store listed.
    pub listed: BTreeSet<u64>,
    /// The last offset from the log or its orphaned bound hint, by start.
    pub end_offsets: BTreeMap<u64, u64>,
    /// The first offset of the first segment above the bound whose objects
    /// the sweep did not read, `None` when it read every one it takes.
    pub unread_from: Option<u64>,
}

impl SweptObjects {
    /// The segments that are proven to end at or below `bound`, each as
    /// `(first offset, recorded last offset)`. The listing must still satisfy
    /// [`sweepable`] and the recorded range must fall within the current bound.
    #[must_use]
    pub fn ended_by(&self, segment_starts: &[u64], bound: u64) -> Vec<(u64, u64)> {
        self.recorded_by(segment_starts, bound)
            .filter(|(_, end_offset)| *end_offset <= bound)
            .collect()
    }

    /// The segments that the listing places at or below `bound` and whose
    /// objects record an end, each as `(first offset, recorded last
    /// offset)`, wherever that end lies. A log that another replica sealed
    /// later can end past the segments this replica still holds.
    #[must_use]
    pub fn read_by(&self, segment_starts: &[u64], bound: u64) -> Vec<(u64, u64)> {
        self.recorded_by(segment_starts, bound).collect()
    }

    fn recorded_by(&self, segment_starts: &[u64], bound: u64) -> impl Iterator<Item = (u64, u64)> {
        sweepable(&self.listed, segment_starts, bound)
            .into_iter()
            .filter_map(|(start_offset, _)| {
                Some((start_offset, *self.end_offsets.get(&start_offset)?))
            })
    }
}

/// The segments a sweep proved gone above the bound of its moment, by first
/// offset, each with the end its `.log` object records. Each waits here
/// until the bound passes that end, and then waits its grace period in
/// [`RetiredSegments`]. Also where the reads of the last sweep stopped,
/// for a later sweep to read on from there.
///
/// Boxed, and dropped while empty, so an idle partition fits one allocation
/// size class.
#[derive(Debug, Default)]
pub struct KeptSegments {
    kept: Option<Box<Kept>>,
}

#[derive(Debug, Default)]
struct Kept {
    end_by_start: BTreeMap<u64, u64>,
    unread_from: Option<u64>,
}

impl KeptSegments {
    /// Keep `segments`, as `(first offset, end)`, from a sweep whose reads
    /// stopped at `unread_from`. Of all that are kept only the
    /// [`SWEPT_KEPT_MAX`] lowest stay, and a later sweep reads on from the
    /// first one left out. A segment above them is left out before it takes
    /// any room, since a consumer that rewound during the sweep can put
    /// every segment it read above the bound.
    pub fn keep(
        &mut self,
        segments: impl IntoIterator<Item = (u64, u64)>,
        unread_from: Option<u64>,
    ) {
        let kept = self.kept.get_or_insert_default();
        kept.unread_from = unread_from;
        for (start_offset, end_offset) in segments {
            if kept.end_by_start.len() >= SWEPT_KEPT_MAX
                && !kept.end_by_start.contains_key(&start_offset)
            {
                let last = kept.end_by_start.last_key_value().map(|(last, _)| *last);
                match last {
                    Some(last) if start_offset < last => {
                        let _: Option<(u64, u64)> = kept.end_by_start.pop_last();
                        kept.unread_from = Some(lowest(kept.unread_from, last));
                    }
                    Some(_) | None => {
                        kept.unread_from = Some(lowest(kept.unread_from, start_offset));
                        continue;
                    }
                }
            }
            let _: Option<u64> = kept.end_by_start.insert(start_offset, end_offset);
        }
        self.drop_if_empty();
    }

    /// Queue in `retired` the kept segments that end at or below `bound`,
    /// to wait their grace period from `now`. A segment that a full queue
    /// does not admit stays kept.
    pub fn release(&mut self, bound: u64, now: IggyTimestamp, retired: &mut RetiredSegments) {
        let Some(kept) = self.kept.as_mut() else {
            return;
        };
        kept.end_by_start.retain(|start_offset, end_offset| {
            let queued = *end_offset <= bound && retired.admits(*start_offset);
            if queued {
                retired.observe_range(*start_offset, *end_offset, now);
            }
            !queued
        });
        self.drop_if_empty();
    }

    /// Where a sweep reads on, once nothing is kept or `bound` reached the
    /// first segment the last one did not read.
    #[must_use]
    pub fn resume_from(&self, bound: u64) -> Option<u64> {
        let kept = self.kept.as_ref()?;
        kept.unread_from
            .filter(|from| kept.end_by_start.is_empty() || bound >= *from)
    }

    /// Whether nothing is kept and the last sweep read everything it takes.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.kept.is_none()
    }

    fn drop_if_empty(&mut self) {
        if self
            .kept
            .as_ref()
            .is_some_and(|kept| kept.end_by_start.is_empty() && kept.unread_from.is_none())
        {
            self.kept = None;
        }
    }

    #[cfg(test)]
    pub fn start_offsets(&self) -> Vec<u64> {
        self.kept
            .as_ref()
            .map_or_default(|kept| kept.end_by_start.keys().copied().collect())
    }
}

/// A segment whose objects wait for their delete.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RetiredSegment {
    /// The last offset the segment can hold.
    pub end_offset: u64,
    /// When the primary learned the segment is gone, in microseconds.
    pub retired_at: u64,
}

/// The segments whose objects wait for their delete, by first offset.
#[derive(Debug, Default)]
pub struct RetiredSegments {
    // Most partitions have no retired objects. Allocate the queue on first use.
    queue: Option<Box<RetiredQueue>>,
}

#[derive(Debug, Default)]
struct RetiredQueue {
    by_start: BTreeMap<u64, RetiredSegment>,
    /// Unlinks whose durability the store has not confirmed, by segment start.
    retry_etags: BTreeMap<u64, (SegmentObject, String)>,
    /// Resume past the last attempted segment, even when the whole turn failed.
    next_start: u64,
    /// The first offset of the lowest segment that the full queue left out,
    /// which a later sweep reads on from.
    left_out: Option<u64>,
}

impl RetiredSegments {
    /// Queue the segment from `start_offset` to `end_offset`. A segment that
    /// is queued already waits from the later of the two moments: an upload
    /// that lands after its segment was removed stores objects after the
    /// first one. A full queue leaves a new segment out, for a later sweep
    /// to find, see [`Self::resweep_from`].
    pub fn retire(&mut self, start_offset: u64, end_offset: u64, retired_at: IggyTimestamp) {
        let retired_at = retired_at.as_micros();
        if !self.admits(start_offset) {
            self.leave_out(start_offset);
            return;
        }
        let queue = self.queue.get_or_insert_with(Box::default);
        let retired = queue
            .by_start
            .entry(start_offset)
            .or_insert(RetiredSegment {
                end_offset,
                retired_at,
            });
        retired.end_offset = retired.end_offset.max(end_offset);
        retired.retired_at = retired.retired_at.max(retired_at);
    }

    /// Record the range seen in the store without restarting an existing
    /// grace period. A full queue leaves a new segment out, as
    /// [`Self::retire`] does.
    pub fn observe_range(&mut self, start_offset: u64, end_offset: u64, retired_at: IggyTimestamp) {
        if !self.admits(start_offset) {
            self.leave_out(start_offset);
            return;
        }
        let queue = self.queue.get_or_insert_with(Box::default);
        let retired = queue
            .by_start
            .entry(start_offset)
            .or_insert(RetiredSegment {
                end_offset,
                retired_at: retired_at.as_micros(),
            });
        retired.end_offset = retired.end_offset.max(end_offset);
    }

    /// The queued segments whose grace period ended by `now`, that end at or
    /// below `bound`, and whose first offset `is_segment_start` does not take
    /// for a segment the partition lists.
    pub fn due(
        &self,
        now: IggyTimestamp,
        bound: u64,
        is_segment_start: impl Fn(u64) -> bool,
    ) -> impl Iterator<Item = (u64, RetiredSegment)> {
        let grace = micros(RETIRED_OBJECT_GRACE);
        self.queue
            .iter()
            .flat_map(move |queue| {
                queue
                    .by_start
                    .range(queue.next_start..)
                    .chain(queue.by_start.range(..queue.next_start))
            })
            .filter(move |(start_offset, retired)| {
                now.as_micros() >= retired.retired_at.saturating_add(grace)
                    && retired.end_offset <= bound
                    && !is_segment_start(**start_offset)
            })
            .take(RETIRED_SEGMENTS_PER_TURN)
            .map(|(start_offset, retired)| (*start_offset, *retired))
    }

    /// Whether the queue takes the segment at `start_offset`: it is queued
    /// already, or fewer than [`RETIRED_SEGMENTS_MAX`] are.
    #[must_use]
    pub fn admits(&self, start_offset: u64) -> bool {
        self.queue.as_ref().is_none_or(|queue| {
            queue.by_start.len() < RETIRED_SEGMENTS_MAX
                || queue.by_start.contains_key(&start_offset)
        })
    }

    /// Where a sweep reads on for the segments the queue left out, once it
    /// is at most half full. The wait keeps a queue that hovers at its limit
    /// from listing the store again for each segment that leaves it.
    #[must_use]
    pub fn resweep_from(&self) -> Option<u64> {
        let queue = self.queue.as_ref()?;
        queue
            .left_out
            .filter(|_| queue.by_start.len() <= RETIRED_SEGMENTS_MAX / 2)
    }

    /// Hand the lowest segment left out to a sweep that reads on from
    /// `from`, which finds it. A sweep that does not finish gives it back
    /// with [`Self::leave_out`].
    pub fn take_left_out(&mut self, from: u64) -> Option<u64> {
        let queue = self.queue.as_mut()?;
        let left_out = queue.left_out.take_if(|left_out| from <= *left_out);
        if queue.by_start.is_empty() && queue.left_out.is_none() {
            self.queue = None;
        }
        left_out
    }

    /// Note that the queue left out the segment at `start_offset`.
    pub fn leave_out(&mut self, start_offset: u64) {
        let queue = self.queue.get_or_insert_with(Box::default);
        queue.left_out = Some(lowest(queue.left_out, start_offset));
    }

    /// The last unconfirmed conditional delete for this start.
    pub fn retry_etag(&self, start: u64) -> Option<&(SegmentObject, String)> {
        self.queue.as_ref()?.retry_etags.get(&start)
    }

    /// Forget the segments of `sent` that a delete removed. A segment in
    /// `failed` stays, and so does one that was queued again while the delete
    /// ran, since its objects may have been stored after it.
    pub fn settle(
        &mut self,
        sent: &[(u64, RetiredSegment)],
        mut failed: BTreeMap<u64, Option<(SegmentObject, String)>>,
    ) {
        let Some(queue) = &mut self.queue else {
            return;
        };
        if let Some((last, _)) = sent.last() {
            queue.next_start = last.wrapping_add(1);
        }
        for (start_offset, retired) in sent {
            match failed.remove(start_offset) {
                Some(Some(retry)) => {
                    drop(queue.retry_etags.insert(*start_offset, retry));
                }
                Some(None) => {}
                None => {
                    drop(queue.retry_etags.remove(start_offset));
                    if queue.by_start.get(start_offset) == Some(retired) {
                        let _: Option<RetiredSegment> = queue.by_start.remove(start_offset);
                    }
                }
            }
        }
        if queue.by_start.is_empty() && queue.left_out.is_none() {
            self.queue = None;
        }
    }

    pub fn len(&self) -> usize {
        self.queue.as_ref().map_or(0, |queue| queue.by_start.len())
    }

    /// Whether nothing is queued and the queue left nothing out.
    pub const fn is_empty(&self) -> bool {
        self.queue.is_none()
    }

    #[cfg(test)]
    pub fn start_offsets(&self) -> Vec<u64> {
        self.queue
            .iter()
            .flat_map(|queue| queue.by_start.keys().copied())
            .collect()
    }
}

/// The incarnations a committed delete removed, whose objects wait for their
/// delete on the node that saw the delete commit, and the orphans that the
/// sweep of the store found.
///
/// Kept in memory only. What is queued here and lost, on a restart or when
/// the node stops being the one that deletes, stays in the store.
#[derive(Debug, Default)]
pub struct DeletedIncarnations {
    /// When each incarnation's delete may next run, in microseconds.
    due_at: BTreeMap<ObjectPrefix, u64>,
    /// The same entries by that moment, so a pass finds the next one without
    /// walking the queue.
    by_due: BTreeSet<(u64, ObjectPrefix)>,
    /// The entries the orphan sweep queued, with what their delete checks
    /// the store against first and where it stands.
    orphans: BTreeMap<ObjectPrefix, (OrphanGuard, OrphanProgress)>,
    /// The job in flight. Dropping its scope cancels it.
    running: Option<(u64, ObjectPrefix, TierScope)>,
    jobs: u64,
}

/// What the result of a delete job did to the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IncarnationSettled {
    /// Every object of the incarnation is gone, and it left the queue.
    /// `orphan` when the orphan sweep had queued it.
    Deleted {
        /// Whether the orphan sweep had queued it.
        orphan: bool,
    },
    /// The delete did not finish, and runs again after
    /// [`INCARNATION_DELETE_RETRY`].
    Retried,
    /// A turn of the delete of an orphan did its share, and the next turn
    /// waits behind every entry that was due.
    Continues,
    /// A turn of the delete of an orphan deleted nothing, and the orphan
    /// left the queue for the next sweeps to judge again.
    Refused(OrphanRefusal),
}

impl DeletedIncarnations {
    /// Queue the incarnation, to wait [`RETIRED_OBJECT_GRACE`] from `now`,
    /// the moment its committed delete was observed. An incarnation that
    /// waits already keeps its moment. `false` when the queue is full and
    /// the incarnation was left out.
    pub fn queue(&mut self, prefix: ObjectPrefix, now: IggyTimestamp) -> bool {
        if self.due_at.contains_key(&prefix) {
            return true;
        }
        if self.due_at.len() >= MAX_QUEUED_INCARNATIONS {
            return false;
        }
        let due_at = now.as_micros().saturating_add(micros(RETIRED_OBJECT_GRACE));
        let _: Option<u64> = self.due_at.insert(prefix, due_at);
        let _: bool = self.by_due.insert((due_at, prefix));
        true
    }

    /// Queue an orphan that the sweep of the store found, due at `now`: the
    /// sweep waited out its own grace period already. Its delete checks the
    /// store against `guard` first. An incarnation that waits already keeps
    /// its entry. `false` when the queue is full, or holds
    /// [`MAX_QUEUED_ORPHANS`] orphans already, and the orphan was left out.
    pub fn queue_orphan(
        &mut self,
        prefix: ObjectPrefix,
        guard: OrphanGuard,
        now: IggyTimestamp,
    ) -> bool {
        if self.due_at.contains_key(&prefix) {
            return true;
        }
        if self.due_at.len() >= MAX_QUEUED_INCARNATIONS || self.orphans.len() >= MAX_QUEUED_ORPHANS
        {
            return false;
        }
        let due_at = now.as_micros();
        let _: Option<u64> = self.due_at.insert(prefix, due_at);
        let _: bool = self.by_due.insert((due_at, prefix));
        let _: Option<(OrphanGuard, OrphanProgress)> = self
            .orphans
            .insert(prefix, (guard, OrphanProgress::default()));
        true
    }

    /// Start the delete of the next incarnation that waited long enough by
    /// `now`. `None` while a job is in flight and when nothing is due.
    ///
    /// `is_live` says whether committed metadata holds a partition of exactly
    /// that incarnation. Such an incarnation is dropped from the queue and
    /// never deleted: its queueing was wrong, whatever caused it. An orphan
    /// whose sweeps ran in a view other than `view`, the metadata view of
    /// this node now, is dropped as well: a node that became the primary
    /// again in a later view sweeps again first.
    pub fn begin(
        &mut self,
        now: IggyTimestamp,
        view: Option<u32>,
        mut is_live: impl FnMut(&ObjectPrefix) -> bool,
    ) -> Option<ObjectDeleteStart> {
        if self.running.is_some() {
            return None;
        }
        loop {
            let (due_at, prefix) = *self.by_due.first()?;
            if due_at > now.as_micros() {
                return None;
            }
            if is_live(&prefix) {
                warn!(
                    ?prefix,
                    "a live partition incarnation was queued for the delete of its objects and is dropped from the queue"
                );
                self.forget(&prefix);
                continue;
            }
            if self
                .orphans
                .get(&prefix)
                .is_some_and(|(guard, _)| Some(guard.view) != view)
            {
                warn!(
                    ?prefix,
                    ?view,
                    "an orphan incarnation that the sweeps of another view found is dropped from the queue"
                );
                self.forget(&prefix);
                continue;
            }
            let work = self
                .orphans
                .get(&prefix)
                .map_or(ObjectDeleteWork::DeleteIncarnation, |(guard, progress)| {
                    ObjectDeleteWork::DeleteOrphan(guard.clone(), progress.clone())
                });
            let scope = TierScope::new();
            let token = scope.token();
            self.jobs += 1;
            let id = self.jobs;
            self.running = Some((id, prefix, scope));
            return Some((ObjectDeleteJob { id, prefix, work }, token));
        }
    }

    /// Settle the job `id`. An incarnation with nothing left to delete
    /// leaves the queue, and so does an orphan whose delete found the store
    /// other than its sweep judged it. An orphan whose turn goes on waits
    /// just past `now` for its next turn. Any other end keeps the entry, to
    /// be tried again from the start [`INCARNATION_DELETE_RETRY`] after
    /// `now`. A result of a job that is not the one in flight settles
    /// nothing and gives `None`.
    pub fn finish(
        &mut self,
        id: u64,
        outcome: ObjectDeleteOutcome,
        now: IggyTimestamp,
    ) -> Option<IncarnationSettled> {
        if self
            .running
            .as_ref()
            .is_none_or(|(running, ..)| *running != id)
        {
            return None;
        }
        let (_, prefix, _scope) = self.running.take()?;
        let orphan = self.orphans.contains_key(&prefix);
        match outcome {
            Ok(
                ObjectDeleteDone::IncarnationDeleted(Ok(0))
                | ObjectDeleteDone::OrphanDeleted(Ok(OrphanDelete::Deleted)),
            ) => {
                self.forget(&prefix);
                return Some(IncarnationSettled::Deleted { orphan });
            }
            Ok(ObjectDeleteDone::OrphanDeleted(Ok(OrphanDelete::Refused(refusal)))) => {
                warn!(
                    ?prefix,
                    ?refusal,
                    "the store no longer holds an orphan incarnation as its sweep found it, so \
                     its delete stopped before the turn deleted anything"
                );
                self.forget(&prefix);
                return Some(IncarnationSettled::Refused(refusal));
            }
            Ok(ObjectDeleteDone::OrphanDeleted(Ok(OrphanDelete::Continues(progress)))) => {
                // Strictly after `now`: every entry due by then takes the
                // slot before the next turn of this one.
                self.requeue(prefix, now.as_micros().saturating_add(1), progress);
                return Some(IncarnationSettled::Continues);
            }
            Ok(ObjectDeleteDone::IncarnationDeleted(Ok(left))) => warn!(
                ?prefix,
                left, "some objects of a deleted incarnation were not deleted and are tried again"
            ),
            Ok(ObjectDeleteDone::OrphanDeleted(Ok(OrphanDelete::Unfinished))) => warn!(
                ?prefix,
                "the store kept an object of an orphan incarnation that its delete asked it to \
                 delete; the delete starts over later"
            ),
            Ok(
                ObjectDeleteDone::IncarnationDeleted(Err(error))
                | ObjectDeleteDone::OrphanDeleted(Err(error)),
            ) => warn!(
                ?prefix,
                %error,
                orphan,
                "reading the objects of a deleted incarnation failed and is tried again"
            ),
            // A cancelled job, or a result of another kind of work, proves
            // nothing about what the store still holds.
            Ok(
                ObjectDeleteDone::Swept(_)
                | ObjectDeleteDone::Deleted { .. }
                | ObjectDeleteDone::LongTermSwept(_)
                | ObjectDeleteDone::LongTermDeleted { .. },
            )
            | Err(_) => {}
        }
        let due_at = now
            .as_micros()
            .saturating_add(micros(INCARNATION_DELETE_RETRY));
        self.requeue(prefix, due_at, OrphanProgress::default());
        Some(IncarnationSettled::Retried)
    }

    /// Forget every incarnation and cancel the job in flight.
    pub fn clear(&mut self) {
        *self = Self {
            jobs: self.jobs,
            ..Self::default()
        };
    }

    /// Whether the orphan sweep queued the incarnation.
    #[must_use]
    pub fn is_orphan(&self, prefix: &ObjectPrefix) -> bool {
        self.orphans.contains_key(prefix)
    }

    /// Incarnations that wait for their delete, orphans included.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.due_at.len()
    }

    /// Whether no incarnation waits for its delete.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.due_at.is_empty()
    }

    /// Whether the incarnation waits for its delete.
    #[must_use]
    pub fn contains(&self, prefix: &ObjectPrefix) -> bool {
        self.due_at.contains_key(prefix)
    }

    fn forget(&mut self, prefix: &ObjectPrefix) {
        if let Some(due_at) = self.due_at.remove(prefix) {
            let _: bool = self.by_due.remove(&(due_at, *prefix));
        }
        let _: Option<(OrphanGuard, OrphanProgress)> = self.orphans.remove(prefix);
    }

    /// Move the entry of `prefix` to `due_at`. An orphan keeps its guard and
    /// goes on from `progress`. An entry no longer queued stays out.
    fn requeue(&mut self, prefix: ObjectPrefix, due_at: u64, progress: OrphanProgress) {
        let Some(queued_at) = self.due_at.get_mut(&prefix) else {
            return;
        };
        let _: bool = self.by_due.remove(&(*queued_at, prefix));
        *queued_at = due_at;
        let _: bool = self.by_due.insert((due_at, prefix));
        if let Some((_, held)) = self.orphans.get_mut(&prefix) {
            *held = progress;
        }
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// The lower of `current`, when there is one, and `offset`.
fn lowest(current: Option<u64>, offset: u64) -> u64 {
    current.map_or(offset, |current| current.min(offset))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(micros: u64) -> IggyTimestamp {
        IggyTimestamp::from(micros)
    }

    fn grace() -> u64 {
        u64::try_from(RETIRED_OBJECT_GRACE.as_micros()).unwrap()
    }

    fn listed(start_offsets: &[u64]) -> BTreeSet<u64> {
        start_offsets.iter().copied().collect()
    }

    #[test]
    fn given_listed_segments_when_sweeping_should_take_only_those_a_later_start_proves_below_the_bound()
     {
        // Objects at 0, 10 and 20, and the partition lists segments at 30
        // and 40.
        let objects = listed(&[0, 10, 20]);
        let segments = [30, 40];

        assert_eq!(sweepable(&objects, &segments, 8), []);
        assert_eq!(sweepable(&objects, &segments, 9), [(0, 9)]);
        assert_eq!(sweepable(&objects, &segments, 28), [(0, 9), (10, 19)]);
        // The partition's own next segment bounds the last object.
        assert_eq!(
            sweepable(&objects, &segments, 29),
            [(0, 9), (10, 19), (20, 29)]
        );
    }

    #[test]
    fn given_a_listed_segment_with_nothing_after_it_when_sweeping_should_keep_it() {
        assert_eq!(sweepable(&listed(&[50]), &[30, 40], u64::MAX), []);
        assert_eq!(sweepable(&listed(&[50]), &[], u64::MAX), []);
        // The object before it is bounded by it.
        assert_eq!(
            sweepable(&listed(&[45, 50]), &[30, 40], u64::MAX),
            [(45, 49)]
        );
    }

    #[test]
    fn given_a_listed_segment_the_partition_still_lists_when_sweeping_should_keep_it() {
        let objects = listed(&[0, 10, 20]);

        assert_eq!(sweepable(&objects, &[10, 20, 30], u64::MAX), [(0, 9)]);
        assert_eq!(sweepable(&objects, &[0, 10, 20, 30], u64::MAX), []);
    }

    #[test]
    fn given_a_start_between_two_objects_when_sweeping_should_end_the_earlier_one_there() {
        // The partition's segment at 5 is the nearest start after 0.
        assert_eq!(sweepable(&listed(&[0, 10]), &[5, 20], 4), [(0, 4)]);
        assert_eq!(sweepable(&listed(&[0, 10]), &[5, 20], 3), []);
    }

    fn swept(start_offsets: &[u64], end_offsets: &[(u64, u64)]) -> SweptObjects {
        SweptObjects {
            listed: listed(start_offsets),
            end_offsets: end_offsets.iter().copied().collect(),
            unread_from: None,
        }
    }

    #[test]
    fn given_recorded_ends_when_asking_what_ended_should_take_the_recorded_end_at_or_below_the_bound()
     {
        // The next start places the segment at 0 at or below 9, and its
        // object records less.
        let objects = swept(&[0, 10, 20], &[(0, 7), (10, 19)]);

        assert_eq!(objects.ended_by(&[30], 6), []);
        assert_eq!(objects.ended_by(&[30], 9), [(0, 7)]);
        assert_eq!(objects.ended_by(&[30], 19), [(0, 7), (10, 19)]);
    }

    #[test]
    fn given_an_object_that_records_more_than_the_next_start_allows_when_asking_what_ended_should_keep_it_above_the_bound()
     {
        // The object at 0 holds offsets through 14, over the start at 10.
        let objects = swept(&[0, 10], &[(0, 14)]);

        assert_eq!(sweepable(&objects.listed, &[20], 9), [(0, 9)]);
        assert_eq!(objects.ended_by(&[20], 9), []);
        assert_eq!(objects.ended_by(&[20], 13), []);
        assert_eq!(objects.ended_by(&[20], 14), [(0, 14)]);
    }

    #[test]
    fn given_a_recorded_end_the_starts_do_not_allow_when_asking_what_ended_should_keep_the_segment()
    {
        let objects = swept(&[0, 10], &[(0, 9), (10, 19)]);

        // Nothing starts after the object at 10.
        assert_eq!(objects.ended_by(&[], u64::MAX), [(0, 9)]);
        // The partition still lists a segment at 0.
        assert_eq!(objects.ended_by(&[0, 30], u64::MAX), [(10, 19)]);
        // No end was read for the object at 10.
        assert_eq!(
            swept(&[0, 10], &[(0, 9)]).ended_by(&[30], u64::MAX),
            [(0, 9)]
        );
    }

    #[test]
    fn given_a_retired_segment_when_asking_what_is_due_should_wait_for_the_grace_period_and_the_bound()
     {
        let mut retired = RetiredSegments::default();
        retired.retire(0, 9, at(1_000));

        assert_eq!(
            retired
                .due(at(1_000 + grace() - 1), 9, |start| start == 10)
                .collect::<Vec<_>>(),
            []
        );
        assert_eq!(
            retired
                .due(at(1_000 + grace()), 8, |start| start == 10)
                .collect::<Vec<_>>(),
            []
        );
        assert_eq!(
            retired
                .due(at(1_000 + grace()), 9, |start| [0, 10].contains(&start))
                .collect::<Vec<_>>(),
            []
        );
        assert_eq!(
            retired
                .due(at(1_000 + grace()), 9, |start| start == 10)
                .collect::<Vec<_>>(),
            [(
                0,
                RetiredSegment {
                    end_offset: 9,
                    retired_at: 1_000,
                }
            )]
        );
    }

    #[test]
    fn given_a_segment_retired_twice_when_asking_what_is_due_should_wait_from_the_later_moment() {
        let mut retired = RetiredSegments::default();
        retired.retire(0, 9, at(1_000));
        retired.retire(0, 9, at(5_000));
        retired.retire(0, 9, at(2_000));

        assert_eq!(
            retired
                .due(at(5_000 + grace() - 1), 9, |_| false)
                .collect::<Vec<_>>(),
            []
        );
        assert_eq!(retired.due(at(5_000 + grace()), 9, |_| false).count(), 1);
    }

    #[test]
    fn given_a_swept_segment_that_waits_already_when_queued_should_keep_its_first_moment() {
        let mut retired = RetiredSegments::default();
        retired.retire(0, 9, at(1_000));
        retired.observe_range(0, 9, at(5_000));

        assert_eq!(retired.due(at(1_000 + grace()), 9, |_| false).count(), 1);
    }

    #[test]
    fn given_a_failed_turn_when_more_segments_are_due_should_rotate_then_revisit_failures() {
        let mut retired = RetiredSegments::default();
        let limit = RETIRED_SEGMENTS_PER_TURN as u64;
        for start in (0..limit).chain([u64::MAX]) {
            retired.retire(start, start, at(0));
        }
        let first = retired
            .due(at(grace()), u64::MAX, |_| false)
            .collect::<Vec<_>>();
        assert_eq!(first.len(), RETIRED_SEGMENTS_PER_TURN);
        assert_eq!(first.last().map(|(start, _)| *start), Some(limit - 1));
        retired.settle(
            &first,
            first.iter().map(|(start, _)| (*start, None)).collect(),
        );

        let second = retired
            .due(at(grace()), u64::MAX, |_| false)
            .collect::<Vec<_>>();
        assert_eq!(second.len(), RETIRED_SEGMENTS_PER_TURN);
        assert_eq!(second[0].0, u64::MAX);
        assert_eq!(second[1].0, 0);
        retired.settle(&second, BTreeMap::new());
        let last = retired
            .due(at(grace()), u64::MAX, |_| false)
            .collect::<Vec<_>>();
        assert_eq!(last, [first[RETIRED_SEGMENTS_PER_TURN - 1]]);
    }

    #[test]
    fn given_a_full_queue_when_more_segments_retire_should_leave_them_out_until_it_is_half_empty() {
        let mut retired = RetiredSegments::default();
        let max = RETIRED_SEGMENTS_MAX as u64;
        for start_offset in 0..max + 2 {
            retired.retire(start_offset, start_offset, at(0));
        }
        assert_eq!(retired.len(), RETIRED_SEGMENTS_MAX);
        assert!(retired.admits(0));
        assert!(!retired.admits(max));
        assert_eq!(retired.resweep_from(), None);

        let sent: Vec<(u64, RetiredSegment)> = (0..max / 2)
            .map(|start_offset| {
                (
                    start_offset,
                    RetiredSegment {
                        end_offset: start_offset,
                        retired_at: 0,
                    },
                )
            })
            .collect();
        retired.settle(&sent, BTreeMap::new());

        assert_eq!(retired.resweep_from(), Some(max));
        assert_eq!(retired.take_left_out(max + 1), None);
        assert_eq!(retired.take_left_out(max), Some(max));
        assert_eq!(retired.resweep_from(), None);
        retired.leave_out(max);
        assert_eq!(retired.resweep_from(), Some(max));
    }

    #[test]
    fn given_more_segments_than_a_sweep_keeps_when_keeping_should_keep_the_lowest_and_read_on_from_the_first_left_out()
     {
        let max = SWEPT_KEPT_MAX as u64;
        let mut kept = KeptSegments::default();
        kept.keep((0..max + 10).rev().map(|start| (start, start)), None);

        assert_eq!(kept.start_offsets(), (0..max).collect::<Vec<_>>());
        assert_eq!(kept.resume_from(max), Some(max));
        assert_eq!(kept.resume_from(max - 1), None);
    }

    #[test]
    fn given_a_delete_result_when_settling_should_keep_failed_and_requeued_segments() {
        let mut retired = RetiredSegments::default();
        for start_offset in [0, 10, 20] {
            retired.retire(start_offset, start_offset + 9, at(1_000));
        }
        let sent = retired
            .due(at(1_000 + grace()), u64::MAX, |_| false)
            .collect::<Vec<_>>();
        assert_eq!(sent.len(), 3);
        // The segment at 20 was queued again while the delete ran.
        retired.retire(20, 29, at(9_000));

        retired.settle(&sent, BTreeMap::from([(10, None)]));

        assert_eq!(retired.start_offsets(), [10, 20]);
    }
}
