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

use super::eviction::{KEEP_NOTHING, confirm, evict, reboot, tiered_partition_on_disk};
use super::floor_eviction::apply;
use super::remote_poll::{attach, layout};
use super::segment_chain::{PREFIX, tiered_partition};
use super::segment_upload::Recording;
use super::*;
use crate::orphan_sweep_job::read_claim;
use crate::segment_chain::{Chain, ChainRecord, HEADER_SIZE, RECORD_SIZE};
use crate::{
    ClaimStamp, DeletedIncarnations, ExecutorDeleter, INCARNATION_DELETE_RETRY, IncarnationSettled,
    MAX_QUEUED_INCARNATIONS, MAX_QUEUED_ORPHANS, ObjectDeleteDone, ObjectDeleteWork, ObjectDeleter,
    OrphanDelete, OrphanGuard, OrphanProgress, OrphanRefusal, RETIRED_OBJECT_GRACE,
    SegmentLocation, SweptObjects, delete_incarnation, delete_objects, delete_segments,
    list_segment_starts, upload_segment,
};
use futures::channel::oneshot;
use futures::future::{Either, select};
use iggy_common::PollingStrategy;
use iggy_object_store::{
    DeleteFailure, DeleteOutcome, InlineTierExecutor, ListPage, ListRequest, ListedObject,
    LongTermKey, MAX_KEYS_PER_REQUEST, MemoryStore, ObjectMeta, ObjectPrefix, ObjectRange,
    ObjectStore, ObjectStoreError, PutBody, PutOptions, PutOutcome, SEGMENT_HASH_LEN, SegmentKey,
    SegmentMetadata, SegmentObject, TierJobClass, UserMetadata,
};
use std::collections::{BTreeMap, BTreeSet};

mod kept_segments;

/// Sealed segments of a partition with [`RECEIVER_OPS`] one-message ops, as
/// `(start offset, end offset)`. The active segment starts at offset 4.
const SEALED: [(u64, u64); 2] = [(0, 1), (2, 3)];

type StoreGate = (oneshot::Sender<()>, oneshot::Receiver<()>);

#[derive(Default)]
struct IndexGate(RefCell<Option<StoreGate>>);

impl IndexGate {
    fn arm(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, waiting) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        assert!(self.0.replace(Some((entered, resume))).is_none());
        (waiting, release)
    }

    async fn wait(&self, key: &str) {
        if layout()
            .parse_segment_key(key)
            .is_some_and(|key| key.object == SegmentObject::Index)
            && let Some((entered, resume)) = self.0.take()
        {
            entered.send(()).unwrap();
            resume.await.unwrap();
        }
    }
}

/// What [`Faulty`] does with a delete.
#[derive(Clone, Default, PartialEq, Eq)]
pub(super) enum Deletes {
    #[default]
    Work,
    /// Reports this key as not deleted, and deletes the others.
    RefuseKey(String),
    /// Fails every call from this one on, counted from zero.
    FailFromCall(usize),
}

/// A memory store whose deletes and HEADs can fail, that keeps the number of
/// keys of every delete call and the key of every HEAD, and that can list
/// keys it does not hold.
#[derive(Default)]
pub(super) struct Faulty {
    pub(super) inner: Rc<MemoryStore>,
    pub(super) deletes: RefCell<Deletes>,
    pub(super) delete_calls: RefCell<Vec<usize>>,
    lists_also: RefCell<Vec<String>>,
    /// Whether every listing fails.
    pub(super) lists_fail: Cell<bool>,
    /// Whether every HEAD fails.
    heads_fail: Cell<bool>,
    /// The keys whose HEAD fails.
    failing_heads: RefCell<BTreeSet<String>>,
    /// The moment a HEAD gives the identity object, in place of its own.
    identity_moved_to: Cell<Option<std::time::SystemTime>>,
    head_calls: RefCell<Vec<String>>,
    /// Replace both objects just after HEAD returned the old log identity.
    replace_after_log_head: Cell<Option<(u64, u64)>>,
    /// A wider log that arrives just after HEAD reported it missing.
    replace_missing_log: Cell<Option<(u64, u64)>>,
    index_put: IndexGate,
    index_delete: IndexGate,
    timeout_log_delete: Cell<bool>,
    /// Report a directory sync failure after the conditional unlink.
    fail_sync_for: Cell<Option<SegmentObject>>,
    conditional_deletes: RefCell<Vec<(String, String)>>,
    /// Expose content etags to the deleter even when identical index bytes are recreated.
    content_index_etags: bool,
}

impl Faulty {
    fn index_content_etag(&self, key: &str, meta: &ObjectMeta) -> Option<String> {
        (self.content_index_etags
            && layout()
                .parse_segment_key(key)
                .is_some_and(|key| key.object == SegmentObject::Index))
        .then(|| format!("index-{:08x}", meta.crc32c.unwrap()))
    }
}

impl ObjectStore for Faulty {
    async fn put(
        &self,
        key: &str,
        body: PutBody,
        options: &PutOptions,
    ) -> Result<PutOutcome, ObjectStoreError> {
        self.index_put.wait(key).await;
        self.inner.put(key, body, options).await
    }

    async fn get_range(
        &self,
        key: &str,
        range: std::ops::Range<u64>,
    ) -> Result<ObjectRange, ObjectStoreError> {
        self.inner.get_range(key, range).await
    }

    async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
        self.head_calls.borrow_mut().push(key.to_owned());
        if self.heads_fail.get() || self.failing_heads.borrow().contains(key) {
            return Err(ObjectStoreError::Unavailable("503".to_owned()));
        }
        let result = self.inner.head(key).await;
        if matches!(result, Err(ObjectStoreError::NotFound { .. }))
            && let Some((start, end)) = self.replace_missing_log.get()
            && key == key_of(PREFIX, start, SegmentObject::Log)
        {
            self.replace_missing_log.set(None);
            put_log(self, start, recording(start, end)).await;
        }
        let mut held = result?;
        if let Some(etag) = self.index_content_etag(key, &held) {
            held.etag = etag;
        }
        if key == layout().identity_key()
            && let Some(moved) = self.identity_moved_to.get()
        {
            held.last_modified = moved;
        }
        if let Some((start, end)) = self.replace_after_log_head.get()
            && key == key_of(PREFIX, start, SegmentObject::Log)
        {
            self.replace_after_log_head.set(None);
            put_log(self, start, recording(start, end)).await;
            put(self, &key_of(PREFIX, start, SegmentObject::Index)).await;
        }
        Ok(held)
    }

    async fn delete_if_match(&self, key: &str, etag: &str) -> Result<(), ObjectStoreError> {
        self.conditional_deletes
            .borrow_mut()
            .push((key.to_owned(), etag.to_owned()));
        self.index_delete.wait(key).await;
        let call = self.delete_calls.borrow().len();
        self.delete_calls.borrow_mut().push(1);
        if self.timeout_log_delete.get()
            && layout()
                .parse_segment_key(key)
                .is_some_and(|key| key.object == SegmentObject::Log)
        {
            self.timeout_log_delete.set(false);
            return Err(ObjectStoreError::Transport(
                "log delete timed out".to_owned(),
            ));
        }
        let refused = match &*self.deletes.borrow() {
            Deletes::RefuseKey(refused) => refused == key,
            Deletes::FailFromCall(first) => call >= *first,
            Deletes::Work => false,
        };
        if refused {
            return Err(ObjectStoreError::Unavailable("503".to_owned()));
        }
        if self.content_index_etags
            && let Ok(held) = self.inner.head(key).await
            && let Some(content_etag) = self.index_content_etag(key, &held)
        {
            if content_etag != etag {
                return Err(ObjectStoreError::PreconditionFailed {
                    key: key.to_owned(),
                });
            }
            return self.inner.delete_if_match(key, &held.etag).await;
        }
        self.inner.delete_if_match(key, etag).await?;
        if layout()
            .parse_segment_key(key)
            .is_some_and(|segment| Some(segment.object) == self.fail_sync_for.get())
        {
            return Err(ObjectStoreError::Unavailable(
                "directory sync failed".to_owned(),
            ));
        }
        Ok(())
    }

    async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
        let call = self.delete_calls.borrow().len();
        self.delete_calls.borrow_mut().push(keys.len());
        let deletes = self.deletes.borrow().clone();
        match deletes {
            Deletes::RefuseKey(refused) => {
                let others: Vec<String> = keys
                    .iter()
                    .filter(|key| **key != refused)
                    .cloned()
                    .collect();
                let mut outcome = self.inner.delete(&others).await?;
                if others.len() < keys.len() {
                    outcome.failed.push(DeleteFailure {
                        key: refused,
                        error: ObjectStoreError::Unavailable("503".to_owned()),
                    });
                }
                Ok(outcome)
            }
            Deletes::FailFromCall(first) if call >= first => {
                Err(ObjectStoreError::Unavailable("503".to_owned()))
            }
            Deletes::Work | Deletes::FailFromCall(_) => self.inner.delete(keys).await,
        }
    }

    async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
        if self.lists_fail.get() {
            return Err(ObjectStoreError::Unavailable("503".to_owned()));
        }
        let mut page = self.inner.list(request).await?;
        if page.next.is_none() {
            page.objects
                .extend(self.lists_also.borrow().iter().map(|key| ListedObject {
                    key: key.clone(),
                    size: 1,
                    etag: String::new(),
                    last_modified: std::time::SystemTime::now(),
                }));
        }
        Ok(page)
    }
}

pub(super) type Deleter = ExecutorDeleter<InlineTierExecutor<Faulty>>;

pub(super) fn deleter() -> Deleter {
    ExecutorDeleter::new(InlineTierExecutor::new(Faulty::default()), layout())
}

pub(super) fn store(deleter: &Deleter) -> &Faulty {
    deleter.executor().store()
}

fn key_of(prefix: ObjectPrefix, start_offset: u64, object: SegmentObject) -> String {
    layout().segment_key(&SegmentKey {
        prefix,
        start_offset,
        object,
    })
}

/// Both keys of a segment, in the order a store lists them.
fn keys_of(start_offset: u64) -> [String; 2] {
    [SegmentObject::Index, SegmentObject::Log].map(|object| key_of(PREFIX, start_offset, object))
}

pub(super) async fn put(store: &Faulty, key: &str) {
    store
        .put(key, PutBody::from_bytes(vec![1]), &PutOptions::default())
        .await
        .unwrap();
}

/// The user metadata of a `.log` object that records these offsets.
fn recording(start_offset: u64, end_offset: u64) -> UserMetadata {
    UserMetadata::from(&SegmentMetadata {
        start_offset,
        end_offset,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        size: 1,
        hash: [0; SEGMENT_HASH_LEN],
        starts_after_gap: false,
    })
}

/// Store a `.log` object of [`PREFIX`] under the key of `start_offset`, and
/// return the key.
async fn put_log(store: &Faulty, start_offset: u64, metadata: UserMetadata) -> String {
    let key = key_of(PREFIX, start_offset, SegmentObject::Log);
    let options = PutOptions {
        metadata,
        ..PutOptions::default()
    };
    store
        .put(&key, PutBody::from_bytes(vec![1]), &options)
        .await
        .unwrap();
    key
}

/// Store both objects of every sealed segment, the way an upload does.
async fn upload_sealed(partition: &mut IggyPartition<IggyMessageBus>, store: &Faulty) {
    while let Some(next) = partition.next_segment_upload() {
        upload_segment(store, &layout(), &next).await.unwrap();
        partition.note_segment_uploaded(&next.record);
    }
    assert_eq!(store.inner.len(), 2 * SEALED.len());
}

/// Upload the same records with a wider segment boundary on the other replica.
pub(super) async fn upload_wider_segment(records: &[Vec<u8>], store: &Faulty) -> u64 {
    let (_directory, other) = Box::pin(wider_partition(records)).await;
    let upload = other.next_segment_upload().unwrap();
    upload_segment(store, &layout(), &upload).await.unwrap();
    upload.record.end_offset
}

async fn wider_partition(
    records: &[Vec<u8>],
) -> (tempfile::TempDir, IggyPartition<IggyMessageBus>) {
    let (directory, mut other) = Box::pin(tiered_partition(&[], 0)).await;
    let size = IggyByteSize::from(2 * other.log.active_segment().max_size.as_bytes_u64());
    other.runtime_options.segment_size = Some(size);
    other.log.active_segment_mut().max_size = size;
    Box::pin(commit_records(&mut other, 1, records)).await;
    let upload = other.next_segment_upload().unwrap();
    assert_eq!(upload.record.start_offset, SEALED[0].0);
    assert_eq!(upload.record.end_offset, SEALED[1].1);
    (directory, other)
}

/// Enforce a truncation through `up_to_offset`, as the pump does.
async fn truncate(partition: &mut IggyPartition<IggyMessageBus>, up_to_offset: u64) {
    Box::pin(partition.remove_sealed_segments_up_to(up_to_offset)).await;
    Box::pin(settle_partition_io(partition, &repair_config())).await;
    assert_eq!(partition.chain_trim_point(), Some(up_to_offset));
}

pub(super) fn after(moment: IggyTimestamp, micros: u64) -> IggyTimestamp {
    IggyTimestamp::from(moment.as_micros() + micros)
}

pub(super) fn grace() -> u64 {
    u64::try_from(RETIRED_OBJECT_GRACE.as_micros()).unwrap()
}

/// A moment by which everything retired so far has waited its grace period.
pub(super) fn past_the_grace_period() -> IggyTimestamp {
    after(IggyTimestamp::now(), grace())
}

/// One pass: start the next job, run it and hand its result back. Returns
/// what the job did, `None` when the pass started none. A `committed_up_to` of
/// zero stands for no committed watermark.
pub(super) async fn pass(
    partition: &mut IggyPartition<IggyMessageBus>,
    deleter: &dyn ObjectDeleter,
    now: IggyTimestamp,
    committed_up_to: u64,
) -> Option<ObjectDeleteWork> {
    let committed_up_to = (committed_up_to > 0).then_some(committed_up_to);
    let (job, scope) = partition.begin_object_delete(now, committed_up_to)?;
    let (id, work) = (job.id, job.work.clone());
    let outcome = deleter.run(job, scope).await;
    partition.finish_object_delete(id, outcome, now);
    Some(work)
}

fn delete_of(start_offsets: &[u64], bound: u64) -> ObjectDeleteWork {
    ObjectDeleteWork::Delete {
        start_offsets: start_offsets.to_vec(),
        retry_etags: BTreeMap::new(),
        bound,
    }
}

/// The sweep a pass with this watermark starts for the partition as it is.
fn sweep_of(partition: &IggyPartition<IggyMessageBus>, committed_up_to: u64) -> ObjectDeleteWork {
    ObjectDeleteWork::Sweep {
        segment_starts: partition.segment_start_offsets(),
        bound: partition
            .object_delete_bound(Some(committed_up_to))
            .unwrap(),
        keep_up_to: partition.chain_trim_point().unwrap(),
        from: 0,
    }
}

/// What a sweep reports for objects that record these `(start, end)`
/// offsets.
fn swept_of(segments: &[(u64, u64)]) -> SweptObjects {
    SweptObjects {
        listed: segments
            .iter()
            .map(|(start_offset, _)| *start_offset)
            .collect(),
        end_offsets: segments.iter().copied().collect(),
        unread_from: None,
    }
}

fn queued(partition: &IggyPartition<IggyMessageBus>) -> Vec<u64> {
    partition.object_deletes.retired.start_offsets()
}

/// The segments the listing kept for the bound to pass them.
fn kept(partition: &IggyPartition<IggyMessageBus>) -> Vec<u64> {
    partition.object_deletes.kept.start_offsets()
}

/// Make the replica the primary of a later view, as after primacy moved away
/// and came back.
fn regain_primacy(partition: &mut IggyPartition<IggyMessageBus>) {
    loop {
        let view = partition.consensus.view() + 1;
        partition.consensus.set_view(view);
        if partition.consensus.is_primary() {
            break;
        }
    }
    assert!(partition.deletes_objects());
}

#[compio::test]
async fn given_a_removed_segment_when_passes_run_should_delete_its_objects_only_after_the_grace_period()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    let before = IggyTimestamp::now();
    truncate(&mut partition, SEALED[0].1).await;
    let committed = SEALED[0].1;

    // The first job of a primary lists, and deletes nothing.
    assert_eq!(
        pass(&mut partition, &deleter, before, committed).await,
        Some(sweep_of(&partition, committed))
    );
    let just_inside = after(before, grace() - 1);
    assert_eq!(
        pass(&mut partition, &deleter, just_inside, committed).await,
        None
    );
    assert_eq!(store(&deleter).inner.len(), 4);

    let later = past_the_grace_period();
    assert_eq!(
        pass(&mut partition, &deleter, later, committed).await,
        Some(delete_of(&[SEALED[0].0], committed))
    );
    assert_eq!(store(&deleter).inner.keys(), keys_of(SEALED[1].0));
    assert_eq!(queued(&partition), [0_u64; 0]);

    // Nothing is left to do, and a delete that runs again finds nothing.
    assert_eq!(pass(&mut partition, &deleter, later, committed).await, None);
    assert_eq!(
        delete_objects(store(&deleter), &keys_of(SEALED[0].0)).await,
        Vec::<String>::new()
    );
    assert_eq!(store(&deleter).inner.keys(), keys_of(SEALED[1].0));
}

#[cfg(unix)]
#[compio::test]
async fn given_a_blocked_log_after_the_view_sweep_when_retention_retries_should_retire_its_objects_once()
 {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    truncate(&mut partition, SEALED[0].1).await;
    assert_eq!(
        pass(&mut partition, &deleter, IggyTimestamp::now(), SEALED[0].1).await,
        Some(sweep_of(&partition, SEALED[0].1))
    );
    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            past_the_grace_period(),
            SEALED[0].1
        )
        .await,
        Some(delete_of(&[SEALED[0].0], SEALED[0].1))
    );

    let (start, end) = SEALED[1];
    let log = directory.path().join(format!("{start:020}.log"));
    let saved = log.with_extension("saved");
    std::fs::rename(&log, &saved).unwrap();
    std::fs::create_dir(&log).unwrap();
    let before = partition.stats.messages_count_inconsistent();
    let before_trim = IggyTimestamp::now();
    truncate(&mut partition, end).await;
    assert_eq!(partition.pending_retention_start(), Some(start));
    let due = past_the_grace_period();
    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            after(before_trim, grace() - 1),
            end
        )
        .await,
        None
    );
    assert_eq!(store(&deleter).inner.keys(), keys_of(start));

    // Advance the local retry independently of the object deletion clock.
    let advance_to_retry = |partition: &IggyPartition<IggyMessageBus>| {
        let clock = partition.consensus.tick_clock();
        let deadline = partition.retention_retry_deadline().unwrap();
        while clock.now() < deadline {
            clock.advance();
        }
    };
    advance_to_retry(&partition);
    truncate(&mut partition, end).await;
    assert_eq!(
        pass(&mut partition, &deleter, due, end).await,
        Some(delete_of(&[start], end))
    );
    assert!(store(&deleter).inner.is_empty());
    assert_eq!(partition.pending_retention_start(), Some(start));
    assert_eq!(partition.stats.messages_count_inconsistent(), before);

    std::fs::remove_dir(&log).unwrap();
    std::fs::rename(&saved, &log).unwrap();
    advance_to_retry(&partition);
    truncate(&mut partition, end).await;
    assert!(!log.exists());
    assert_eq!(partition.pending_retention_start(), None);
    assert_eq!(
        partition.stats.messages_count_inconsistent(),
        before - (end - start + 1)
    );
    assert_eq!(queued(&partition), [0_u64; 0]);
}

#[compio::test]
async fn given_a_recovered_trim_with_its_log_when_retiring_after_the_sweep_should_queue_its_objects()
 {
    let root = tempfile::tempdir().unwrap();
    let (config, mut partition) = Box::pin(tiered_partition_on_disk(root.path())).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    let (start, end) = SEALED[0];
    // Crash after the trim reached disk but before the log was unlinked.
    let job = partition.capture_segment_removal().unwrap();
    job.trim
        .unwrap()
        .execute(&partition.storage())
        .await
        .unwrap();
    drop(partition);

    let mut partition = Box::pin(reboot(&config)).await;
    assert_eq!(partition.chain_trim_point(), Some(end));
    assert_eq!(partition.log.segments()[0].start_offset, start);
    assert_eq!(
        pass(&mut partition, &deleter, IggyTimestamp::now(), end).await,
        Some(sweep_of(&partition, end))
    );
    assert_eq!(queued(&partition), [0_u64; 0]);
    truncate(&mut partition, end).await;
    assert_eq!(
        pass(&mut partition, &deleter, past_the_grace_period(), end).await,
        Some(delete_of(&[start], end))
    );
    assert_eq!(store(&deleter).inner.keys(), keys_of(SEALED[1].0));
}

/// The listing finds nothing here, so only the removal itself can have
/// queued the segment.
#[compio::test]
async fn given_a_primary_when_it_removes_a_segment_should_queue_its_objects_without_a_listing() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    truncate(&mut partition, SEALED[0].1).await;
    assert_eq!(queued(&partition), [SEALED[0].0]);

    assert_eq!(
        pass(&mut partition, &deleter, IggyTimestamp::now(), SEALED[0].1).await,
        Some(sweep_of(&partition, SEALED[0].1))
    );
    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            past_the_grace_period(),
            SEALED[0].1
        )
        .await,
        Some(delete_of(&[SEALED[0].0], SEALED[0].1))
    );
}

#[compio::test]
async fn given_a_wider_stored_log_when_its_local_segment_retires_should_wait_for_its_remote_end() {
    let records = segment_records(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let deleter = deleter();
    let store = store(&deleter);
    let (start, end) = SEALED[0];
    let wide_end = Box::pin(upload_wider_segment(&records, store)).await;
    truncate(&mut partition, end).await;

    pass(&mut partition, &deleter, IggyTimestamp::now(), end).await;
    let due = past_the_grace_period();
    assert_eq!(
        pass(&mut partition, &deleter, due, end).await,
        Some(delete_of(&[start], end))
    );
    assert_eq!(store.inner.keys(), keys_of(start));
    assert!(store.delete_calls.borrow().is_empty());
    assert_eq!(pass(&mut partition, &deleter, due, end).await, None);

    // These passes share a tick: learning the stored end does not restart grace.
    assert_eq!(pass(&mut partition, &deleter, due, wide_end).await, None);
    truncate(&mut partition, wide_end).await;
    let Some(ObjectDeleteWork::Delete {
        start_offsets,
        bound,
        ..
    }) = pass(&mut partition, &deleter, due, wide_end).await
    else {
        panic!("the wider segment is already due");
    };
    assert!(start_offsets.contains(&start));
    assert_eq!(bound, wide_end);
    assert!(store.inner.is_empty());
}

#[compio::test]
async fn given_a_log_replaced_during_retirement_when_deleting_should_keep_the_new_pair() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    let store = store(&deleter);
    upload_sealed(&mut partition, store).await;
    let (start, end) = SEALED[0];
    truncate(&mut partition, end).await;
    pass(&mut partition, &deleter, IggyTimestamp::now(), end).await;
    store.replace_after_log_head.set(Some((start, SEALED[1].1)));

    pass(&mut partition, &deleter, past_the_grace_period(), end).await;
    assert_eq!(store.inner.len(), 4);
    assert_eq!(queued(&partition), [start]);
    pass(&mut partition, &deleter, past_the_grace_period(), end).await;
    assert_eq!(store.inner.len(), 4);
}

#[compio::test]
async fn given_a_divergent_delayed_upload_when_retiring_should_keep_the_wider_pair() {
    let records = segment_records(RECEIVER_OPS);
    let (_directory, mut partition) = Box::pin(tiered_partition(&records, 0)).await;
    let deleter = deleter();
    let store = store(&deleter);
    let (start, end) = SEALED[0];
    Box::pin(upload_wider_segment(&records, store)).await;
    let (upload, _scope, attempt) = partition.begin_segment_upload().unwrap();
    let outcome = upload_segment(store, &layout(), &upload).await;
    assert!(matches!(outcome, Err(crate::UploadError::Diverged { .. })));
    truncate(&mut partition, end).await;
    pass(&mut partition, &deleter, IggyTimestamp::now(), end).await;
    assert_eq!(
        pass(&mut partition, &deleter, past_the_grace_period(), end).await,
        None
    );

    assert_eq!(
        partition.finish_segment_upload(attempt, &upload.record, &Ok(outcome)),
        None
    );
    pass(&mut partition, &deleter, past_the_grace_period(), end).await;
    assert_eq!(store.inner.keys(), keys_of(start));
    assert!(store.delete_calls.borrow().is_empty());
}

#[compio::test]
async fn given_an_index_put_after_its_log_was_deleted_when_the_successor_uploads_should_replace_the_hint_and_advance()
 {
    let records = segment_records(RECEIVER_OPS);
    let mut old_records = records.clone();
    // The second batch has a different byte position under the old log's index.
    old_records[0] = build_segment_record_with_payload(
        IggyNamespace::new(1, 1, 0),
        0,
        Bytes::from_static(b"a longer first payload"),
    );
    let (_old_dir, mut old) = Box::pin(tiered_partition(&old_records, 0)).await;
    let (_wide_dir, mut wide) = Box::pin(wider_partition(&records)).await;
    let (narrow, _scope, old_attempt) = old.begin_segment_upload().unwrap();
    let (start, end) = SEALED[0];
    assert_eq!(
        (narrow.record.start_offset, narrow.record.end_offset),
        (start, end)
    );
    let [index, log] = keys_of(start);
    let deleter = deleter();
    let store = store(&deleter);
    let layout = layout();
    let (waiting, release) = store.index_put.arm();
    let pending = Box::pin(upload_segment(store, &layout, &narrow));
    let Either::Left((Ok(()), pending)) = select(waiting, pending).await else {
        panic!("the old upload ended before its index PUT");
    };
    let old_log = store.inner.head(&log).await.unwrap();
    assert!(matches!(
        store.inner.head(&index).await,
        Err(ObjectStoreError::NotFound { .. })
    ));

    // Another primary can retire these objects while the old uploader is suspended.
    let scope = iggy_object_store::TierScope::new();
    let job = crate::ObjectDeleteJob {
        id: 1,
        prefix: PREFIX,
        work: delete_of(&[start], end),
    };
    store.head_calls.take();
    assert!(
        matches!(deleter.run(job, scope.token()).await, Ok(ObjectDeleteDone::Deleted { failed, wider })
        if failed.is_empty() && wider.is_empty())
    );
    assert_eq!(store.head_calls.take(), [index.clone(), log.clone()]);
    assert_eq!(
        store.conditional_deletes.take(),
        [(log.clone(), old_log.etag)]
    );
    assert!(store.inner.is_empty());
    release.send(()).unwrap();
    let outcome = pending.await;
    assert!(matches!(
        &outcome,
        Err(crate::UploadError::Store(ObjectStoreError::Contended { key })) if key == &log
    ));
    assert!(
        old.finish_segment_upload(old_attempt, &narrow.record, &Ok(outcome))
            .is_none()
    );
    let stale = store.inner.head(&index).await.unwrap();
    assert_eq!(
        SegmentMetadata::try_from(&stale.metadata).unwrap(),
        SegmentMetadata::from(&narrow.record)
    );
    assert_eq!(store.inner.keys(), std::slice::from_ref(&index));

    let (replacement, _scope, attempt) = wide.begin_segment_upload().unwrap();
    let expected_index = std::fs::read(&replacement.index_path).unwrap();
    let stale_bytes = store
        .inner
        .get_range(&index, 0..stale.size)
        .await
        .unwrap()
        .bytes;
    assert_ne!(
        &stale_bytes[IGGY_INDEX_SIZE..2 * IGGY_INDEX_SIZE],
        &expected_index[IGGY_INDEX_SIZE..2 * IGGY_INDEX_SIZE]
    );
    upload_segment(store, &layout, &replacement).await.unwrap();
    let repaired = store.inner.head(&index).await.unwrap();
    assert_ne!(repaired.etag, stale.etag);
    assert_eq!(
        SegmentMetadata::try_from(&repaired.metadata).unwrap(),
        SegmentMetadata::from(&replacement.record)
    );
    assert_eq!(
        store
            .inner
            .get_range(&index, 0..repaired.size)
            .await
            .unwrap()
            .bytes
            .as_ref(),
        expected_index.as_slice()
    );
    let advance = wide
        .finish_segment_upload(
            attempt,
            &replacement.record,
            &Ok(Ok(crate::StoredSegment::default())),
        )
        .unwrap();
    Box::pin(apply(&mut wide, 100, advance)).await;
    assert_eq!(wide.tiered_floor(), Some(SEALED[1].1));
}

#[compio::test]
async fn given_a_reused_index_etag_when_the_old_log_delete_loses_should_cold_read_the_wider_log() {
    for timeout in [false, true] {
        Box::pin(cold_read_after_old_delete(timeout)).await;
    }
}

async fn cold_read_after_old_delete(timeout: bool) {
    let records = segment_records(RECEIVER_OPS);
    let (_old_dir, mut old) = Box::pin(tiered_partition(&[], 0)).await;
    let (_wide_dir, mut wide) = Box::pin(tiered_partition(&[], 0)).await;
    // Flush each segment in one group: both real indexes contain just the common first entry.
    old.runtime_options.messages_required_to_save = Some(2);
    wide.runtime_options.messages_required_to_save = Some(4);
    let size = IggyByteSize::from(2 * old.log.active_segment().max_size.as_bytes_u64());
    wide.runtime_options.segment_size = Some(size);
    wide.log.active_segment_mut().max_size = size;
    Box::pin(commit_records(&mut old, 1, &records)).await;
    Box::pin(commit_records(&mut wide, 1, &records)).await;
    let narrow = old.next_segment_upload().unwrap();
    let replacement = wide.next_segment_upload().unwrap();
    let (start, end) = SEALED[0];
    assert_eq!(
        (narrow.record.start_offset, narrow.record.end_offset),
        (start, end)
    );
    assert_eq!(
        (
            replacement.record.start_offset,
            replacement.record.end_offset
        ),
        (start, SEALED[1].1)
    );
    let hint = std::fs::read(&narrow.index_path).unwrap();
    assert_eq!(hint.len(), IGGY_INDEX_SIZE);
    assert_eq!(std::fs::read(&replacement.index_path).unwrap(), hint);
    let expected = std::fs::read(&replacement.log_path).unwrap();

    let deleter = ExecutorDeleter::new(
        InlineTierExecutor::new(Faulty {
            content_index_etags: true,
            ..Default::default()
        }),
        layout(),
    );
    let store = store(&deleter);
    upload_segment(&*store.inner, &layout(), &narrow)
        .await
        .unwrap();
    truncate(&mut old, end).await;
    pass(&mut old, &deleter, IggyTimestamp::now(), end).await;
    let due = past_the_grace_period();
    let (job, scope) = old.begin_object_delete(due, Some(end)).unwrap();
    assert_eq!(job.work, delete_of(&[start], end));
    let id = job.id;
    let [index, log] = keys_of(start);
    let old_hint = store.head(&index).await.unwrap();
    let old_log = store.inner.head(&log).await.unwrap();
    store.head_calls.take();
    let (waiting, release) = store.index_delete.arm();
    let Either::Left((Ok(()), pending)) = select(waiting, deleter.run(job, scope)).await else {
        panic!("the deleter did not reach the conditional index delete");
    };
    assert_eq!(store.head_calls.take(), [index.clone(), log.clone()]);

    // A second retirement finishes first, freeing the keys for the wider upload.
    let hint_etag = store.inner.head(&index).await.unwrap().etag;
    store
        .inner
        .delete_if_match(&index, &hint_etag)
        .await
        .unwrap();
    store
        .inner
        .delete_if_match(&log, &old_log.etag)
        .await
        .unwrap();
    upload_segment(&*store.inner, &layout(), &replacement)
        .await
        .unwrap();
    let wide_hint = store.head(&index).await.unwrap();
    assert_eq!(wide_hint.etag, old_hint.etag);
    assert_eq!(
        SegmentMetadata::try_from(&wide_hint.metadata).unwrap(),
        SegmentMetadata::from(&replacement.record)
    );
    let wide_log = store.inner.head(&log).await.unwrap();
    assert_ne!(old_log.etag, wide_log.etag);
    store.timeout_log_delete.set(timeout);
    release.send(()).unwrap();
    let outcome = pending.await;
    assert!(
        matches!(&outcome, Ok(ObjectDeleteDone::Deleted { failed, wider })
        if failed.len() == 1 && failed.contains_key(&start) && wider.is_empty())
    );
    old.finish_object_delete(id, outcome, due);
    assert_eq!(queued(&old), [start]);
    assert_eq!(
        store.conditional_deletes.take(),
        [(index, old_hint.etag), (log.clone(), old_log.etag)]
    );
    assert_eq!(store.inner.keys(), std::slice::from_ref(&log));
    assert_eq!(store.inner.head(&log).await.unwrap().etag, wide_log.etag);

    Box::pin(assert_cold_segment(
        &mut wide,
        store,
        &replacement,
        &expected,
    ))
    .await;
}

async fn assert_cold_segment(
    partition: &mut IggyPartition<IggyMessageBus>,
    store: &Faulty,
    upload: &crate::SegmentUpload,
    expected: &[u8],
) {
    let (start, end) = (upload.record.start_offset, upload.record.end_offset);
    attach(partition, store.inner.clone());
    confirm(partition, &[start]);
    Box::pin(evict(partition, end, KEEP_NOTHING)).await;
    assert_eq!(
        partition.log.segments()[0].location,
        SegmentLocation::Remote
    );
    assert!(!Path::new(&upload.log_path).exists());
    std::fs::remove_file(&upload.index_path).unwrap();
    partition.invalidate_segment_reads();
    partition
        .log
        .journal()
        .inner
        .release_ring_bodies(usize::MAX, None);
    let count = u32::try_from(end - start + 1).unwrap();
    let args = PollingArgs::new(PollingStrategy::offset(start), count, false);
    let plan = partition.build_poll_plan(PollingConsumer::Consumer(1, 0), &args, true);
    assert!(matches!(&plan.tier, PollTier::Disk { disk, .. }
        if matches!(disk.segments[0].source, SegmentSource::Remote(_))));
    let result = plan.execute().await.checked().unwrap();
    assert_eq!(result.message_count, count);
    assert_eq!(result.last_matching_offset, Some(end));
    let completion = partition.complete_poll(result).unwrap();
    let bytes: Vec<u8> = completion
        .fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect();
    assert_eq!(bytes, expected);
}

#[compio::test]
async fn given_a_retired_segment_without_range_metadata_when_deleting_should_keep_both_keys() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    let store = store(&deleter);
    let (start, end) = SEALED[0];
    for key in keys_of(start) {
        put(store, &key).await;
    }
    truncate(&mut partition, end).await;
    pass(&mut partition, &deleter, IggyTimestamp::now(), end).await;
    pass(&mut partition, &deleter, past_the_grace_period(), end).await;
    assert_eq!(store.inner.keys(), keys_of(start));
    assert!(store.delete_calls.borrow().is_empty());
}

#[compio::test]
async fn given_a_backup_when_it_removes_a_segment_should_queue_and_delete_nothing() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(!partition.consensus.is_primary());

    truncate(&mut partition, SEALED[1].1).await;

    assert_eq!(queued(&partition), [0_u64; 0]);
    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            past_the_grace_period(),
            SEALED[1].1
        )
        .await,
        None
    );
    assert_eq!(store(&deleter).inner.len(), 4);
    assert!(store(&deleter).delete_calls.borrow().is_empty());
}

#[compio::test]
async fn given_a_delete_that_fails_when_it_finishes_should_keep_its_segments_queued() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    truncate(&mut partition, SEALED[1].1).await;
    let committed = SEALED[1].1;
    pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await;
    let later = past_the_grace_period();
    let both = [SEALED[0].0, SEALED[1].0];

    // The store takes no call at all.
    store(&deleter).deletes.replace(Deletes::FailFromCall(0));
    assert_eq!(
        pass(&mut partition, &deleter, later, committed).await,
        Some(delete_of(&both, committed))
    );
    assert_eq!(queued(&partition), both);
    assert_eq!(store(&deleter).inner.len(), 4);

    // The store refuses the `.log` of the second segment.
    let refused = key_of(PREFIX, SEALED[1].0, SegmentObject::Log);
    store(&deleter)
        .deletes
        .replace(Deletes::RefuseKey(refused.clone()));
    assert!(matches!(
        pass(&mut partition, &deleter, later, committed).await,
        Some(ObjectDeleteWork::Delete { start_offsets, .. }) if start_offsets == both
    ));
    assert_eq!(queued(&partition), [SEALED[1].0]);
    assert_eq!(store(&deleter).inner.keys(), [refused]);

    store(&deleter).deletes.replace(Deletes::Work);
    assert!(matches!(
        pass(&mut partition, &deleter, later, committed).await,
        Some(ObjectDeleteWork::Delete { start_offsets, .. }) if start_offsets == [SEALED[1].0]
    ));
    assert_eq!(queued(&partition), [0_u64; 0]);
    assert!(store(&deleter).inner.is_empty());
}

#[compio::test]
async fn given_an_unlink_with_failed_directory_sync_when_retrying_should_confirm_the_same_etag() {
    for object in SegmentObject::ALL {
        let (_directory, mut partition) =
            Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
        let deleter = deleter();
        let store = store(&deleter);
        upload_sealed(&mut partition, store).await;
        let (start, end) = SEALED[0];
        let key = key_of(PREFIX, start, object);
        let etag = store.inner.head(&key).await.unwrap().etag;
        truncate(&mut partition, end).await;
        pass(&mut partition, &deleter, IggyTimestamp::now(), end).await;
        let due = past_the_grace_period();

        store.fail_sync_for.set(Some(object));
        pass(&mut partition, &deleter, due, end).await;
        assert!(matches!(
            store.inner.head(&key).await,
            Err(ObjectStoreError::NotFound { .. })
        ));
        assert_eq!(queued(&partition), [start]);
        if object == SegmentObject::Index {
            assert!(
                store
                    .inner
                    .head(&key_of(PREFIX, start, SegmentObject::Log))
                    .await
                    .is_ok()
            );
        }
        store.conditional_deletes.take();
        pass(&mut partition, &deleter, due, end).await;
        assert_eq!(
            store.conditional_deletes.take(),
            [(key.clone(), etag.clone())]
        );
        assert_eq!(queued(&partition), [start]);

        store.fail_sync_for.set(None);
        pass(&mut partition, &deleter, due, end).await;
        assert_eq!(
            store.conditional_deletes.borrow().first(),
            Some(&(key, etag))
        );
        assert_eq!(queued(&partition), Vec::<u64>::new());
        assert_eq!(store.inner.keys(), keys_of(SEALED[1].0));
    }
}

#[compio::test]
async fn given_a_replacement_after_missing_head_when_retrying_an_unlink_should_keep_the_new_log() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    let store = store(&deleter);
    upload_sealed(&mut partition, store).await;
    let (start, end) = SEALED[0];
    let log = key_of(PREFIX, start, SegmentObject::Log);
    let old = store.inner.head(&log).await.unwrap().etag;
    truncate(&mut partition, end).await;
    pass(&mut partition, &deleter, IggyTimestamp::now(), end).await;
    let due = past_the_grace_period();
    store.fail_sync_for.set(Some(SegmentObject::Log));
    pass(&mut partition, &deleter, due, end).await;
    store.conditional_deletes.take();

    store.fail_sync_for.set(None);
    store.replace_missing_log.set(Some((start, SEALED[1].1)));
    pass(&mut partition, &deleter, due, end).await;
    assert_eq!(
        store.conditional_deletes.take(),
        [(log.clone(), old.clone())]
    );
    assert_eq!(queued(&partition), [start]);
    let replacement = store.inner.head(&log).await.unwrap().etag;
    assert_ne!(old, replacement);

    pass(&mut partition, &deleter, due, end).await;
    assert_eq!(pass(&mut partition, &deleter, due, end).await, None);
    assert_eq!(
        store.conditional_deletes.take(),
        Vec::<(String, String)>::new()
    );
    assert_eq!(store.inner.head(&log).await.unwrap().etag, replacement);
}

/// The next primary starts without the queue and finds a segment only by its
/// `.log` object, so a delete that got through half of a segment has to leave
/// that one.
#[compio::test]
async fn given_a_refused_index_delete_when_primacy_moves_should_leave_the_log_for_the_next_primary_to_finish()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    truncate(&mut partition, SEALED[1].1).await;
    let committed = SEALED[1].1;
    pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await;

    let refused = key_of(PREFIX, SEALED[1].0, SegmentObject::Index);
    store(&deleter).deletes.replace(Deletes::RefuseKey(refused));
    assert_eq!(
        pass(&mut partition, &deleter, past_the_grace_period(), committed).await,
        Some(delete_of(&[SEALED[0].0, SEALED[1].0], committed))
    );
    assert_eq!(store(&deleter).inner.keys(), keys_of(SEALED[1].0));

    regain_primacy(&mut partition);
    store(&deleter).deletes.replace(Deletes::Work);
    assert_eq!(
        pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await,
        Some(sweep_of(&partition, committed))
    );
    assert_eq!(
        pass(&mut partition, &deleter, past_the_grace_period(), committed).await,
        Some(delete_of(&[SEALED[1].0], committed))
    );
    assert!(store(&deleter).inner.is_empty());
}

/// Every `.index` goes before any `.log`, and a segment whose `.index` the
/// store kept is not asked for its `.log`.
#[compio::test]
async fn given_segments_to_delete_when_deleting_should_send_every_index_before_the_logs_of_the_deleted_ones()
 {
    let store = Faulty::default();
    for start_offset in [0, 10, 20] {
        for key in keys_of(start_offset) {
            put(&store, &key).await;
        }
    }
    store
        .deletes
        .replace(Deletes::RefuseKey(key_of(PREFIX, 10, SegmentObject::Index)));

    assert_eq!(
        delete_segments(&store, &layout(), &PREFIX, &[0, 10, 20]).await,
        [10]
    );

    assert_eq!(store.inner.keys(), keys_of(10));
    assert_eq!(store.delete_calls.take(), [3, 2]);

    // A store that takes no call is not asked for a single `.log`.
    store.deletes.replace(Deletes::FailFromCall(0));
    assert_eq!(
        delete_segments(&store, &layout(), &PREFIX, &[10, 20]).await,
        [10, 20]
    );
    assert_eq!(store.delete_calls.take(), [2]);
}

#[compio::test]
async fn given_more_keys_than_one_call_takes_when_deleting_should_split_them_and_report_the_unsent()
{
    let keys: Vec<String> = (0..2 * MAX_KEYS_PER_REQUEST as u64 + 500)
        .map(|start_offset| key_of(PREFIX, start_offset, SegmentObject::Log))
        .collect();
    let store = Faulty::default();
    for key in &keys[..3] {
        put(&store, key).await;
    }

    assert_eq!(delete_objects(&store, &keys).await, Vec::<String>::new());
    assert_eq!(
        store.delete_calls.take(),
        [MAX_KEYS_PER_REQUEST, MAX_KEYS_PER_REQUEST, 500]
    );
    assert!(store.inner.is_empty());

    // The second call fails, so the third is not sent, and the keys of both
    // are the ones to send again.
    store.deletes.replace(Deletes::FailFromCall(1));
    assert_eq!(
        delete_objects(&store, &keys).await,
        keys[MAX_KEYS_PER_REQUEST..]
    );
    assert_eq!(
        store.delete_calls.take(),
        [MAX_KEYS_PER_REQUEST, MAX_KEYS_PER_REQUEST]
    );
}

#[compio::test]
async fn given_more_objects_than_one_page_when_listing_should_follow_every_page() {
    let store = Faulty::default();
    let segments = MAX_KEYS_PER_REQUEST as u64 / 2 + 100;
    for start_offset in 0..segments {
        for key in keys_of(start_offset * 10) {
            put(&store, &key).await;
        }
    }

    let listed = list_segment_starts(&store, &layout(), &PREFIX)
        .await
        .unwrap();

    assert_eq!(
        listed,
        (0..segments)
            .map(|segment| segment * 10)
            .collect::<BTreeSet<_>>()
    );
}

#[compio::test]
async fn given_foreign_and_unparsable_keys_when_listing_should_leave_them_out() {
    let store = Faulty::default();
    let other_incarnation = ObjectPrefix {
        created_revision: PREFIX.created_revision + 1,
        ..PREFIX
    };
    let incarnation = layout().incarnation_prefix(&PREFIX);
    let strangers = [
        format!("{incarnation}00000000000000000007.tmp"),
        format!("{incarnation}8.log"),
        format!("{incarnation}nested/00000000000000000009.log"),
        format!("{incarnation}manifest.bin"),
    ];
    for key in keys_of(2).iter().chain(&strangers) {
        put(&store, key).await;
    }
    // A store that answers with a key of another incarnation.
    store
        .lists_also
        .borrow_mut()
        .push(key_of(other_incarnation, 5, SegmentObject::Log));

    let listed = list_segment_starts(&store, &layout(), &PREFIX)
        .await
        .unwrap();

    assert_eq!(listed, BTreeSet::from([2]));
}

/// A primary that starts without a queue: both sealed segments were removed
/// and uploaded before it took over.
async fn new_primary_after_removals(
    committed_up_to: u64,
) -> (
    tempfile::TempDir,
    IggyPartition<IggyMessageBus>,
    Deleter,
    Option<ObjectDeleteWork>,
) {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    truncate(&mut partition, SEALED[1].1).await;
    regain_primacy(&mut partition);
    let swept = pass(
        &mut partition,
        &deleter,
        IggyTimestamp::now(),
        committed_up_to,
    )
    .await;
    (directory, partition, deleter, swept)
}

#[compio::test]
async fn given_a_new_primary_when_it_sweeps_should_delete_the_objects_below_both_bounds_after_the_grace_period()
 {
    let (_directory, mut partition, deleter, swept) =
        Box::pin(new_primary_after_removals(SEALED[1].1)).await;
    assert_eq!(swept, Some(sweep_of(&partition, SEALED[1].1)));
    assert_eq!(queued(&partition), [SEALED[0].0, SEALED[1].0]);
    let swept_at = IggyTimestamp::now();

    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            after(swept_at, grace() / 2),
            SEALED[1].1
        )
        .await,
        None,
        "the grace period counts from the sweep"
    );
    assert_eq!(store(&deleter).inner.len(), 4);
    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            past_the_grace_period(),
            SEALED[1].1
        )
        .await,
        Some(delete_of(&[SEALED[0].0, SEALED[1].0], SEALED[1].1))
    );
    assert!(store(&deleter).inner.is_empty());
}

#[compio::test]
async fn given_no_committed_watermark_or_no_trim_point_when_a_pass_runs_should_start_no_job() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    let later = past_the_grace_period();

    assert_eq!(partition.chain_trim_point(), None);
    assert_eq!(pass(&mut partition, &deleter, later, u64::MAX).await, None);

    truncate(&mut partition, SEALED[0].1).await;
    assert_eq!(pass(&mut partition, &deleter, later, 0).await, None);
    assert_eq!(store(&deleter).inner.len(), 4);
}

#[compio::test]
async fn given_stray_objects_when_a_primary_sweeps_should_delete_only_the_proven_ones() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    upload_sealed(&mut partition, store(&deleter)).await;
    truncate(&mut partition, SEALED[1].1).await;
    regain_primacy(&mut partition);
    let active = partition.log.active_segment().start_offset;
    let incarnation = layout().incarnation_prefix(&PREFIX);
    let other_incarnation = ObjectPrefix {
        created_revision: PREFIX.created_revision + 1,
        ..PREFIX
    };
    let kept = [
        // Nothing known starts after it, so its end is unknown.
        key_of(PREFIX, active + 6, SegmentObject::Log),
        // The partition still lists a segment at its first offset.
        key_of(PREFIX, active, SegmentObject::Log),
        format!("{incarnation}00000000000000000001.tmp"),
        key_of(other_incarnation, 0, SegmentObject::Log),
    ];
    for key in &kept {
        put(store(&deleter), key).await;
    }

    let committed = u64::MAX;
    pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await;
    assert_eq!(queued(&partition), [SEALED[0].0, SEALED[1].0]);
    pass(&mut partition, &deleter, past_the_grace_period(), committed).await;

    let mut left = kept.to_vec();
    left.sort();
    assert_eq!(store(&deleter).inner.keys(), left);
}

/// A primary that starts without a queue and with an empty store: both sealed
/// segments were removed before it took over, and nothing was uploaded.
async fn new_primary_over_an_empty_store()
-> (tempfile::TempDir, IggyPartition<IggyMessageBus>, Deleter) {
    let (directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    truncate(&mut partition, SEALED[1].1).await;
    regain_primacy(&mut partition);
    (directory, partition, deleter)
}

/// Sweep with a watermark at the end of the first sealed segment, then run a
/// pass after the grace period, and return what that pass did.
async fn sweep_then_delete(
    partition: &mut IggyPartition<IggyMessageBus>,
    deleter: &Deleter,
) -> Option<ObjectDeleteWork> {
    let committed = SEALED[0].1;
    assert_eq!(
        pass(partition, deleter, IggyTimestamp::now(), committed).await,
        Some(sweep_of(partition, committed))
    );
    pass(partition, deleter, past_the_grace_period(), committed).await
}

#[compio::test]
async fn given_an_object_that_records_an_end_at_the_bound_when_a_primary_sweeps_should_queue_and_delete_it()
 {
    let (_directory, mut partition, deleter) = Box::pin(new_primary_over_an_empty_store()).await;
    let first = put_log(
        store(&deleter),
        SEALED[0].0,
        recording(SEALED[0].0, SEALED[0].1),
    )
    .await;
    let second = put_log(
        store(&deleter),
        SEALED[1].0,
        recording(SEALED[1].0, SEALED[1].1),
    )
    .await;

    assert_eq!(
        sweep_then_delete(&mut partition, &deleter).await,
        Some(delete_of(&[SEALED[0].0], SEALED[0].1))
    );

    assert_eq!(store(&deleter).inner.keys(), std::slice::from_ref(&second));
    // The second segment can end above the watermark, so the sweep reads it
    // only to keep it until the watermark passes it.
    assert_eq!(
        store(&deleter).head_calls.take(),
        [
            first.clone(),
            second,
            keys_of(SEALED[0].0)[0].clone(),
            first
        ]
    );
    assert_eq!(kept(&partition), [SEALED[1].0]);
}

/// Two primaries that sealed at different offsets: the object at the first
/// start holds the offsets of both sealed segments, and the next start says
/// it ends below the watermark.
#[compio::test]
async fn given_an_object_that_records_an_end_above_the_bound_when_a_primary_sweeps_should_keep_it_despite_the_next_start()
 {
    let (_directory, mut partition, deleter) = Box::pin(new_primary_over_an_empty_store()).await;
    let wide = put_log(
        store(&deleter),
        SEALED[0].0,
        recording(SEALED[0].0, SEALED[1].1),
    )
    .await;
    let next = put_log(
        store(&deleter),
        SEALED[1].0,
        recording(SEALED[1].0, SEALED[1].1),
    )
    .await;

    assert_eq!(sweep_then_delete(&mut partition, &deleter).await, None);

    assert_eq!(queued(&partition), [0_u64; 0]);
    assert_eq!(store(&deleter).inner.keys(), [wide.clone(), next.clone()]);
    assert_eq!(store(&deleter).head_calls.take(), [wide, next]);
    assert!(store(&deleter).delete_calls.borrow().is_empty());
}

#[compio::test]
async fn given_an_object_that_records_another_start_than_its_key_when_a_primary_sweeps_should_keep_it()
 {
    let (_directory, mut partition, deleter) = Box::pin(new_primary_over_an_empty_store()).await;
    let stray = put_log(store(&deleter), SEALED[0].0, recording(1, SEALED[0].1)).await;
    let next = put_log(
        store(&deleter),
        SEALED[1].0,
        recording(SEALED[1].0, SEALED[1].1),
    )
    .await;

    assert_eq!(sweep_then_delete(&mut partition, &deleter).await, None);

    assert_eq!(queued(&partition), [0_u64; 0]);
    assert_eq!(store(&deleter).inner.keys(), [stray.clone(), next.clone()]);
    assert_eq!(store(&deleter).head_calls.take(), [stray, next]);
}

#[compio::test]
async fn given_a_log_object_without_decodable_metadata_when_a_primary_sweeps_should_keep_it() {
    let (_directory, mut partition, deleter) = Box::pin(new_primary_over_an_empty_store()).await;
    let mut unversioned = recording(SEALED[0].0, SEALED[0].1);
    unversioned.remove("metadata-version").unwrap();
    let bare = put_log(store(&deleter), SEALED[0].0, unversioned).await;
    let next = put_log(
        store(&deleter),
        SEALED[1].0,
        recording(SEALED[1].0, SEALED[1].1),
    )
    .await;

    assert_eq!(sweep_then_delete(&mut partition, &deleter).await, None);

    assert_eq!(queued(&partition), [0_u64; 0]);
    assert_eq!(store(&deleter).inner.keys(), [bare.clone(), next.clone()]);
    assert_eq!(store(&deleter).head_calls.take(), [bare, next]);
}

#[compio::test]
async fn given_an_index_without_its_log_when_a_primary_sweeps_should_keep_it_and_finish_the_sweep()
{
    let (_directory, mut partition, deleter) = Box::pin(new_primary_over_an_empty_store()).await;
    let index = key_of(PREFIX, SEALED[0].0, SegmentObject::Index);
    put(store(&deleter), &index).await;
    let next = put_log(
        store(&deleter),
        SEALED[1].0,
        recording(SEALED[1].0, SEALED[1].1),
    )
    .await;

    assert_eq!(sweep_then_delete(&mut partition, &deleter).await, None);

    assert!(
        partition.object_deletes.swept(),
        "a missing object is an answer"
    );
    assert_eq!(queued(&partition), [0_u64; 0]);
    assert_eq!(
        store(&deleter).head_calls.take(),
        [
            key_of(PREFIX, SEALED[0].0, SegmentObject::Log),
            index.clone(),
            next.clone(),
        ]
    );
    assert_eq!(store(&deleter).inner.keys(), [index, next]);
    assert!(store(&deleter).delete_calls.borrow().is_empty());
}

#[compio::test]
async fn given_a_bound_index_without_its_log_when_the_next_primary_sweeps_should_collect_its_hint()
{
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    let store = store(&deleter);
    upload_sealed(&mut partition, store).await;
    let (start, end) = SEALED[0];
    let [index, log] = keys_of(start);
    let hint = store.inner.head(&index).await.unwrap();
    assert_eq!(
        SegmentMetadata::try_from(&hint.metadata).unwrap(),
        SegmentMetadata::from(&partition.sealed_segment_record(start).unwrap())
    );
    let log_etag = store.inner.head(&log).await.unwrap().etag;
    store.inner.delete_if_match(&log, &log_etag).await.unwrap();
    truncate(&mut partition, end).await;
    regain_primacy(&mut partition);
    store.head_calls.take();

    let now = IggyTimestamp::now();
    assert_eq!(
        pass(&mut partition, &deleter, now, end).await,
        Some(sweep_of(&partition, end))
    );
    assert_eq!(store.head_calls.take(), [log, index.clone()]);
    assert_eq!(queued(&partition), [start]);
    assert!(store.conditional_deletes.borrow().is_empty());
    assert_eq!(
        pass(&mut partition, &deleter, after(now, grace()), end).await,
        Some(delete_of(&[start], end))
    );
    assert_eq!(store.conditional_deletes.take(), [(index, hint.etag)]);
    assert_eq!(store.inner.keys(), keys_of(SEALED[1].0));
    assert_eq!(queued(&partition), [0_u64; 0]);
}

#[compio::test]
async fn given_a_head_that_fails_when_a_primary_sweeps_should_delete_nothing_and_sweep_again_on_the_next_pass()
 {
    let (_directory, mut partition, deleter) = Box::pin(new_primary_over_an_empty_store()).await;
    let first = put_log(
        store(&deleter),
        SEALED[0].0,
        recording(SEALED[0].0, SEALED[0].1),
    )
    .await;
    let second = put_log(
        store(&deleter),
        SEALED[1].0,
        recording(SEALED[1].0, SEALED[1].1),
    )
    .await;
    let committed = SEALED[0].1;
    let now = IggyTimestamp::now();

    store(&deleter).heads_fail.set(true);
    assert_eq!(
        pass(&mut partition, &deleter, now, committed).await,
        Some(sweep_of(&partition, committed))
    );
    assert!(!partition.object_deletes.swept());
    assert_eq!(queued(&partition), [0_u64; 0]);
    assert_eq!(
        store(&deleter).inner.keys(),
        [first.clone(), second.clone()]
    );
    assert!(store(&deleter).delete_calls.borrow().is_empty());

    store(&deleter).heads_fail.set(false);
    assert_eq!(
        pass(&mut partition, &deleter, now, committed).await,
        Some(sweep_of(&partition, committed))
    );
    assert_eq!(queued(&partition), [SEALED[0].0]);
    assert_eq!(
        pass(&mut partition, &deleter, past_the_grace_period(), committed).await,
        Some(delete_of(&[SEALED[0].0], committed))
    );
    assert_eq!(store(&deleter).inner.keys(), [second]);
}

#[compio::test]
async fn given_a_primary_that_swept_when_passes_repeat_should_list_once_until_primacy_moves() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    truncate(&mut partition, SEALED[0].1).await;
    let committed = SEALED[0].1;
    let now = IggyTimestamp::now();

    assert_eq!(
        pass(&mut partition, &deleter, now, committed).await,
        Some(sweep_of(&partition, committed))
    );
    assert_eq!(pass(&mut partition, &deleter, now, committed).await, None);

    regain_primacy(&mut partition);
    assert_eq!(
        pass(&mut partition, &deleter, now, committed).await,
        Some(sweep_of(&partition, committed))
    );
    assert_eq!(pass(&mut partition, &deleter, now, committed).await, None);
}

#[compio::test]
async fn given_a_listing_that_fails_when_it_finishes_should_list_again_on_the_next_pass() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    truncate(&mut partition, SEALED[0].1).await;
    let committed = SEALED[0].1;
    let now = IggyTimestamp::now();

    let (job, _scope) = partition.begin_object_delete(now, Some(committed)).unwrap();
    assert_eq!(job.work, sweep_of(&partition, committed));
    partition.finish_object_delete(
        job.id,
        Ok(ObjectDeleteDone::Swept(Err(ObjectStoreError::Unavailable(
            "503".to_owned(),
        )))),
        now,
    );

    let (job, _scope) = partition.begin_object_delete(now, Some(committed)).unwrap();
    assert_eq!(job.work, sweep_of(&partition, committed));
}

#[compio::test]
async fn given_an_upload_that_lands_after_its_segment_was_removed_when_it_finishes_should_not_advance_and_retire_its_objects()
 {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    let deleter = deleter();
    let (upload, _scope, attempt) = partition.begin_segment_upload().unwrap();
    assert_eq!(upload.record.start_offset, SEALED[0].0);
    upload_segment(store(&deleter), &layout(), &upload)
        .await
        .unwrap();
    truncate(&mut partition, SEALED[0].1).await;
    let committed = SEALED[0].1;
    assert_eq!(
        pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await,
        Some(sweep_of(&partition, committed))
    );
    compio::time::sleep(std::time::Duration::from_millis(5)).await;
    let landed = IggyTimestamp::now();

    assert_eq!(
        partition.finish_segment_upload(
            attempt,
            &upload.record,
            &Ok(Ok(crate::StoredSegment::default()))
        ),
        None,
        "no advance over a segment that is gone"
    );

    assert_eq!(partition.tiered_floor(), None);
    assert_eq!(queued(&partition), [SEALED[0].0]);
    // The removal is older than this, and the landing is not.
    assert_eq!(
        pass(
            &mut partition,
            &deleter,
            after(landed, grace() - 1),
            committed
        )
        .await,
        None
    );
    assert_eq!(store(&deleter).inner.keys(), keys_of(SEALED[0].0));
    assert_eq!(
        pass(&mut partition, &deleter, past_the_grace_period(), committed).await,
        Some(delete_of(&[SEALED[0].0], committed))
    );
    assert!(store(&deleter).inner.is_empty());
    // The next upload is the next segment, as if the first never ran. Its
    // advance reaches over the removed one, so it waits for a pass that
    // brings the watermark of that truncation.
    assert!(partition.begin_segment_upload().is_none());
    partition.note_committed_truncation(Some(committed));
    let (next, _scope, _attempt) = partition.begin_segment_upload().unwrap();
    assert_eq!(next.record.start_offset, SEALED[1].0);
}

#[compio::test]
async fn given_segments_still_in_the_list_when_passes_run_should_never_delete_their_objects() {
    // Sealed segments at 0, 2 and 4, and the active one at 6.
    let (_directory, mut partition) = Box::pin(tiered_partition(&segment_records(7), 0)).await;
    let deleter = deleter();
    while let Some(next) = partition.next_segment_upload() {
        upload_segment(store(&deleter), &layout(), &next)
            .await
            .unwrap();
        partition.note_segment_uploaded(&next.record);
    }
    // The `.log` of the first two leaves the disk, and the third stays.
    confirm(&mut partition, &[0, 2]);
    attach(&mut partition, Rc::clone(&store(&deleter).inner) as _);
    Box::pin(evict(&mut partition, 3, KEEP_NOTHING)).await;
    truncate(&mut partition, 1).await;
    assert_eq!(
        partition
            .log
            .segments()
            .iter()
            .map(|segment| (segment.start_offset, segment.location))
            .collect::<Vec<_>>(),
        [
            (2, SegmentLocation::Remote),
            (4, SegmentLocation::Uploaded),
            (6, SegmentLocation::Local)
        ]
    );

    let committed = u64::MAX;
    assert_eq!(
        pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await,
        Some(sweep_of(&partition, committed))
    );
    assert_eq!(queued(&partition), [0]);
    // The partition never queues a segment it lists. Even if it had, the
    // delete leaves the segment out.
    let long_ago = IggyTimestamp::from(1);
    for (start_offset, end_offset) in [(2, 3), (4, 5)] {
        partition
            .object_deletes
            .retired
            .retire(start_offset, end_offset, long_ago);
    }
    assert_eq!(
        pass(&mut partition, &deleter, past_the_grace_period(), committed).await,
        Some(delete_of(&[0], SEALED[0].1))
    );

    let mut left = [keys_of(2), keys_of(4)].concat();
    left.sort();
    assert_eq!(store(&deleter).inner.keys(), left);
}

#[compio::test]
async fn given_a_job_in_flight_when_passes_run_should_start_no_other_and_cancel_it_on_demotion() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    truncate(&mut partition, SEALED[0].1).await;
    let committed = SEALED[0].1;
    let now = IggyTimestamp::now();

    let (job, scope) = partition.begin_object_delete(now, Some(committed)).unwrap();
    assert!(
        partition
            .begin_object_delete(now, Some(committed))
            .is_none(),
        "one job at a time"
    );
    // A result of another job is not the one this partition waits for.
    partition.finish_object_delete(
        job.id + 1,
        Ok(ObjectDeleteDone::Swept(Ok(SweptObjects::default()))),
        now,
    );
    assert!(
        partition
            .begin_object_delete(now, Some(committed))
            .is_none()
    );
    assert!(!partition.object_deletes.swept());

    // The next view's primary is another replica.
    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    assert!(
        partition
            .begin_object_delete(now, Some(committed))
            .is_none()
    );
    assert!(
        scope.is_cancelled(),
        "the pass stops the demoted replica's job"
    );
    assert_eq!(queued(&partition), [0_u64; 0]);

    // The job's result arrives after the replica is the primary again.
    regain_primacy(&mut partition);
    partition.finish_object_delete(
        job.id,
        Ok(ObjectDeleteDone::Swept(Ok(SweptObjects::default()))),
        now,
    );
    let (again, _scope) = partition.begin_object_delete(now, Some(committed)).unwrap();
    assert_eq!(
        again.work,
        sweep_of(&partition, committed),
        "the stale listing did not count as this view's"
    );
}

/// A result that arrives after primacy moved, with no pass in between.
#[compio::test]
async fn given_a_listing_that_ends_after_primacy_moved_when_it_finishes_should_queue_nothing() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    truncate(&mut partition, SEALED[1].1).await;
    regain_primacy(&mut partition);
    let now = IggyTimestamp::now();
    let (job, _scope) = partition
        .begin_object_delete(now, Some(SEALED[1].1))
        .unwrap();
    let listed = Ok(ObjectDeleteDone::Swept(Ok(swept_of(&SEALED))));

    let view = partition.consensus.view() + 1;
    partition.consensus.set_view(view);
    partition.finish_object_delete(job.id, listed, now);

    assert_eq!(queued(&partition), [0_u64; 0]);
    assert!(!partition.object_deletes.swept());
}

/// Primacy moved away and came back with no pass in between, so nothing
/// dropped the job of the earlier view.
#[compio::test]
async fn given_a_listing_of_an_earlier_view_when_it_finishes_should_queue_nothing() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    truncate(&mut partition, SEALED[1].1).await;
    regain_primacy(&mut partition);
    let now = IggyTimestamp::now();
    let (job, _scope) = partition
        .begin_object_delete(now, Some(SEALED[1].1))
        .unwrap();

    regain_primacy(&mut partition);
    partition.finish_object_delete(
        job.id,
        Ok(ObjectDeleteDone::Swept(Ok(swept_of(&SEALED)))),
        now,
    );

    assert_eq!(queued(&partition), [0_u64; 0]);
    assert!(!partition.object_deletes.swept());
}

/// A replica listed as the primary of a view, lost the primacy, and leads
/// the next configuration from the same view number. A segment removed in
/// between was not queued, since a backup queues nothing, so only a new
/// listing finds its objects.
#[compio::test]
async fn given_a_new_configuration_at_the_view_of_the_listing_when_a_pass_runs_should_list_again() {
    let directory = tempfile::tempdir().unwrap();
    let mut partition = test_partition_on_shared_bus(3);
    partition.set_partition_dir(directory.path().to_string_lossy().into_owned());
    let records = vec![ChainRecord::TrimPoint(SEALED[0].1)];
    partition
        .adopt_segment_chain(&Chain {
            prefix: PREFIX,
            valid_len: (HEADER_SIZE + records.len() * RECORD_SIZE) as u64,
            records,
            torn_tail: false,
        })
        .unwrap();
    let committed = Some(SEALED[0].1);
    let now = IggyTimestamp::now();
    let (job, _scope) = partition.begin_object_delete(now, committed).unwrap();
    assert!(matches!(job.work, ObjectDeleteWork::Sweep { .. }));
    partition.finish_object_delete(
        job.id,
        Ok(ObjectDeleteDone::Swept(Ok(SweptObjects::default()))),
        now,
    );
    assert!(partition.begin_object_delete(now, committed).is_none());

    let listed_in = partition.consensus().view();
    partition.consensus.set_view(listed_in + 1);
    assert!(!partition.consensus().is_primary());
    let next = consensus::GroupConfiguration::new(
        1.into(),
        consensus::ReplicaSet::new(&[0, 1, 2]).unwrap(),
        &[1_u128.into(), 2_u128.into(), 3_u128.into()],
    )
    .unwrap();
    partition
        .consensus()
        .enter_configuration_in_place(next, listed_in)
        .unwrap();
    assert_eq!(partition.consensus().view(), listed_in);
    assert!(partition.deletes_objects());

    let work = partition
        .begin_object_delete(now, committed)
        .map(|(job, _scope)| job.work);
    assert!(
        matches!(work, Some(ObjectDeleteWork::Sweep { .. })),
        "{work:?}"
    );
}

#[compio::test]
async fn given_a_primary_in_a_state_transfer_when_passes_run_should_queue_and_start_nothing() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    truncate(&mut partition, SEALED[0].1).await;
    let now = IggyTimestamp::now();
    let (job, scope) = partition
        .begin_object_delete(now, Some(SEALED[1].1))
        .unwrap();

    partition.consensus.begin_state_transfer_await();
    assert!(partition.consensus.is_primary());

    // The result of the job it started before the transfer settles nothing.
    partition.finish_object_delete(
        job.id,
        Ok(ObjectDeleteDone::Swept(Ok(swept_of(&SEALED[..1])))),
        now,
    );
    assert_eq!(queued(&partition), [0_u64; 0]);
    assert!(scope.is_cancelled());

    truncate(&mut partition, SEALED[1].1).await;
    assert_eq!(queued(&partition), [0_u64; 0]);
    assert!(
        partition
            .begin_object_delete(past_the_grace_period(), Some(SEALED[1].1))
            .is_none()
    );
}

#[compio::test]
async fn given_a_partition_without_a_chain_when_it_removes_a_segment_should_queue_nothing() {
    let (_directory, mut partition) = Box::pin(partition_with_sealed_segments(&segment_records(
        RECEIVER_OPS,
    )))
    .await;
    assert!(partition.consensus.is_primary());

    Box::pin(partition.remove_sealed_segments_up_to(SEALED[0].1)).await;
    Box::pin(settle_partition_io(&mut partition, &repair_config())).await;

    assert_eq!(partition.log.segments()[0].start_offset, SEALED[1].0);
    assert_eq!(queued(&partition), [0_u64; 0]);
    assert!(
        partition
            .begin_object_delete(past_the_grace_period(), Some(u64::MAX))
            .is_none()
    );
}

/// The executor caps deletes apart from uploads and reads, so each job has
/// to name its class.
#[compio::test]
async fn given_delete_jobs_when_submitted_should_name_the_housekeeping_and_the_delete_class() {
    let (_directory, mut partition) =
        Box::pin(tiered_partition(&segment_records(RECEIVER_OPS), 0)).await;
    truncate(&mut partition, SEALED[0].1).await;
    let deleter = ExecutorDeleter::new(
        Recording {
            store: Rc::new(MemoryStore::new()),
            requests: RefCell::default(),
        },
        layout(),
    );

    let committed = SEALED[0].1;
    pass(&mut partition, &deleter, IggyTimestamp::now(), committed).await;
    pass(&mut partition, &deleter, past_the_grace_period(), committed).await;

    assert_eq!(
        deleter.executor().requests.take(),
        [(TierJobClass::Housekeeping, 0), (TierJobClass::Delete, 0)]
    );
}

/// Another incarnation of the ids of [`PREFIX`], as a topic recreated into
/// the same ids has.
const RECREATED: ObjectPrefix = ObjectPrefix {
    created_revision: PREFIX.created_revision + 1,
    ..PREFIX
};

fn retry() -> u64 {
    u64::try_from(INCARNATION_DELETE_RETRY.as_micros()).unwrap()
}

/// Store both objects of the segments at `start_offsets` and the manifest of
/// `prefix`, and return their keys in the order a store lists them.
async fn store_incarnation(
    store: &Faulty,
    prefix: ObjectPrefix,
    start_offsets: &[u64],
) -> Vec<String> {
    let mut keys = vec![layout().manifest_key(&prefix)];
    for start_offset in start_offsets {
        for object in SegmentObject::ALL {
            keys.push(key_of(prefix, *start_offset, object));
        }
    }
    for key in &keys {
        put(store, key).await;
    }
    keys.sort();
    keys
}

/// One pass over the deleted incarnations: start the next job, run it and
/// settle it. Returns the incarnation the job was for, `None` when the pass
/// started none.
async fn incarnation_pass(
    queue: &mut DeletedIncarnations,
    deleter: &dyn ObjectDeleter,
    now: IggyTimestamp,
) -> Option<ObjectPrefix> {
    let (job, scope) = queue.begin(now, VIEW, |_| false)?;
    assert_eq!(job.work, ObjectDeleteWork::DeleteIncarnation);
    let (id, prefix) = (job.id, job.prefix);
    let outcome = deleter.run(job, scope).await;
    queue.finish(id, outcome, now);
    Some(prefix)
}

#[compio::test]
async fn given_a_deleted_incarnation_when_passes_run_should_delete_its_objects_and_manifest_only_after_the_grace_period()
 {
    let deleter = deleter();
    let stored = store_incarnation(store(&deleter), PREFIX, &[0, 10, 20]).await;
    let mut queue = DeletedIncarnations::default();
    let observed = IggyTimestamp::from(1_000);
    assert!(queue.queue(PREFIX, observed));

    let just_inside = after(observed, grace() - 1);
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, just_inside).await,
        None
    );
    assert_eq!(store(&deleter).inner.keys(), stored);
    assert!(store(&deleter).delete_calls.borrow().is_empty());

    let due = after(observed, grace());
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, due).await,
        Some(PREFIX)
    );
    assert!(store(&deleter).inner.is_empty());
    assert!(queue.is_empty());

    // Nothing is left to do, and a delete that runs again finds nothing.
    assert_eq!(incarnation_pass(&mut queue, &deleter, due).await, None);
    assert_eq!(
        delete_incarnation(store(&deleter), &layout(), &PREFIX)
            .await
            .unwrap(),
        0
    );
}

#[compio::test]
async fn given_an_incarnation_queued_twice_when_asking_what_is_due_should_wait_from_the_first_moment()
 {
    let deleter = deleter();
    let mut queue = DeletedIncarnations::default();
    queue.queue(PREFIX, IggyTimestamp::from(1_000));
    queue.queue(PREFIX, IggyTimestamp::from(9_000));

    assert_eq!(queue.len(), 1);
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, IggyTimestamp::from(1_000 + grace())).await,
        Some(PREFIX)
    );
}

#[compio::test]
async fn given_keys_of_other_incarnations_and_unparsable_keys_when_deleting_an_incarnation_should_keep_them()
 {
    let store = Faulty::default();
    store_incarnation(&store, PREFIX, &[0, 10]).await;
    let other_partition = ObjectPrefix {
        partition_id: PREFIX.partition_id + 1,
        ..PREFIX
    };
    let incarnation = layout().incarnation_prefix(&PREFIX);
    let mut kept = store_incarnation(&store, RECREATED, &[0, 10]).await;
    kept.extend(store_incarnation(&store, other_partition, &[0]).await);
    let strangers = [
        format!("{incarnation}00000000000000000007.tmp"),
        format!("{incarnation}8.log"),
        format!("{incarnation}nested/00000000000000000009.log"),
        format!("{incarnation}manifest.bin"),
    ];
    for key in &strangers {
        put(&store, key).await;
    }
    kept.extend(strangers);
    kept.sort();
    // A store that answers the listing with a key of the recreated
    // incarnation.
    store
        .lists_also
        .borrow_mut()
        .push(key_of(RECREATED, 10, SegmentObject::Log));

    assert_eq!(
        delete_incarnation(&store, &layout(), &PREFIX)
            .await
            .unwrap(),
        0
    );

    assert_eq!(store.inner.keys(), kept);
}

fn long_term_key_of(
    prefix: ObjectPrefix,
    start_offset: u64,
    end_offset: u64,
    object: SegmentObject,
) -> String {
    layout().long_term_key(&LongTermKey {
        prefix,
        start_offset,
        end_offset,
        object,
    })
}

/// A partition that places its batches keeps its long-term segments under
/// keys that name both offsets. Two of them can start at one offset.
#[compio::test]
async fn given_long_term_segments_when_deleting_an_incarnation_should_delete_them_and_keep_those_of_others()
 {
    let store = Faulty::default();
    store_incarnation(&store, PREFIX, &[0]).await;
    let mut kept = vec![layout().manifest_key(&RECREATED)];
    for object in SegmentObject::ALL {
        for (start_offset, end_offset) in [(0, 4), (0, 9), (10, 19)] {
            put(
                &store,
                &long_term_key_of(PREFIX, start_offset, end_offset, object),
            )
            .await;
        }
        kept.push(long_term_key_of(RECREATED, 0, 9, object));
    }
    for key in &kept {
        put(&store, key).await;
    }
    kept.sort();
    // A store that answers the listing with a key of the recreated
    // incarnation.
    store
        .lists_also
        .borrow_mut()
        .push(long_term_key_of(RECREATED, 20, 29, SegmentObject::Log));

    assert_eq!(
        delete_incarnation(&store, &layout(), &PREFIX)
            .await
            .unwrap(),
        0
    );

    assert_eq!(store.inner.keys(), kept);
    // The segment keyed by its start, the long-term ones, and the manifest:
    // every `.index` in a call before the `.log` objects.
    assert_eq!(store.delete_calls.take(), [1, 1, 3, 3, 1]);
}

/// The manifest is what a reader starts from, so it goes last: a long-term
/// segment that is still there keeps it, and keeps its own `.log` while its
/// `.index` is not deleted.
#[compio::test]
async fn given_a_long_term_index_the_store_keeps_when_deleting_an_incarnation_should_keep_its_log_and_the_manifest()
 {
    let store = Faulty::default();
    store_incarnation(&store, PREFIX, &[]).await;
    for object in SegmentObject::ALL {
        for (start_offset, end_offset) in [(0, 9), (10, 19)] {
            put(
                &store,
                &long_term_key_of(PREFIX, start_offset, end_offset, object),
            )
            .await;
        }
    }
    let refused = long_term_key_of(PREFIX, 10, 19, SegmentObject::Index);
    store.deletes.replace(Deletes::RefuseKey(refused.clone()));

    assert_eq!(
        delete_incarnation(&store, &layout(), &PREFIX)
            .await
            .unwrap(),
        2,
        "the segment and the manifest"
    );

    assert_eq!(
        store.inner.keys(),
        [
            refused,
            long_term_key_of(PREFIX, 10, 19, SegmentObject::Log),
            layout().manifest_key(&PREFIX),
        ]
    );

    store.deletes.replace(Deletes::Work);
    assert_eq!(
        delete_incarnation(&store, &layout(), &PREFIX)
            .await
            .unwrap(),
        0
    );
    assert!(store.inner.is_empty());
}

#[compio::test]
async fn given_a_delete_that_fails_when_an_incarnation_is_deleted_should_keep_it_queued_and_try_again_later()
 {
    let deleter = deleter();
    store_incarnation(store(&deleter), PREFIX, &[0, 10]).await;
    let refused = key_of(PREFIX, 10, SegmentObject::Log);
    let mut queue = DeletedIncarnations::default();
    let observed = IggyTimestamp::from(1_000);
    queue.queue(PREFIX, observed);
    let due = after(observed, grace());

    store(&deleter)
        .deletes
        .replace(Deletes::RefuseKey(refused.clone()));
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, due).await,
        Some(PREFIX)
    );
    // The manifest outlives the segment that is still there.
    assert_eq!(
        store(&deleter).inner.keys(),
        [refused, layout().manifest_key(&PREFIX)]
    );
    assert!(queue.contains(&PREFIX));

    // The store refuses every call, and nothing is asked before the retry
    // delay ends.
    store(&deleter).deletes.replace(Deletes::FailFromCall(0));
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, after(due, retry() - 1)).await,
        None
    );
    let second = after(due, retry());
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, second).await,
        Some(PREFIX)
    );
    assert_eq!(store(&deleter).inner.len(), 2);
    assert!(queue.contains(&PREFIX));

    store(&deleter).deletes.replace(Deletes::Work);
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, after(second, retry())).await,
        Some(PREFIX)
    );
    assert!(store(&deleter).inner.is_empty());
    assert!(queue.is_empty());
}

#[compio::test]
async fn given_a_listing_that_fails_when_an_incarnation_is_deleted_should_delete_nothing_and_try_again_later()
 {
    let deleter = deleter();
    let stored = store_incarnation(store(&deleter), PREFIX, &[0]).await;
    let mut queue = DeletedIncarnations::default();
    let observed = IggyTimestamp::from(1_000);
    queue.queue(PREFIX, observed);
    let due = after(observed, grace());

    store(&deleter).lists_fail.set(true);
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, due).await,
        Some(PREFIX)
    );
    assert_eq!(store(&deleter).inner.keys(), stored);
    assert!(store(&deleter).delete_calls.borrow().is_empty());
    assert!(queue.contains(&PREFIX));

    store(&deleter).lists_fail.set(false);
    assert_eq!(
        incarnation_pass(&mut queue, &deleter, after(due, retry())).await,
        Some(PREFIX)
    );
    assert!(store(&deleter).inner.is_empty());
    assert!(queue.is_empty());
}

#[compio::test]
async fn given_more_objects_than_one_page_when_deleting_an_incarnation_should_follow_every_page_in_bounded_calls()
 {
    let store = Faulty::default();
    let segments = MAX_KEYS_PER_REQUEST as u64 + 100;
    let start_offsets: Vec<u64> = (0..segments).map(|segment| segment * 10).collect();
    store_incarnation(&store, PREFIX, &start_offsets).await;

    assert_eq!(
        delete_incarnation(&store, &layout(), &PREFIX)
            .await
            .unwrap(),
        0
    );

    assert!(store.inner.is_empty());
    // The `.index` and then the `.log` objects of a full call of segments,
    // the same for the rest, then the manifest.
    assert_eq!(
        store.delete_calls.take(),
        [MAX_KEYS_PER_REQUEST, MAX_KEYS_PER_REQUEST, 100, 100, 1]
    );

    // The first call fails, so no other is sent and the manifest stays.
    store_incarnation(&store, PREFIX, &start_offsets).await;
    store.deletes.replace(Deletes::FailFromCall(0));
    assert_eq!(
        delete_incarnation(&store, &layout(), &PREFIX)
            .await
            .unwrap(),
        start_offsets.len() + 1
    );
    assert_eq!(store.delete_calls.take(), [MAX_KEYS_PER_REQUEST]);
    assert_eq!(store.inner.len(), 2 * start_offsets.len() + 1);
}

#[compio::test]
async fn given_a_queued_incarnation_that_is_live_when_a_pass_runs_should_drop_it_and_delete_nothing()
 {
    let deleter = deleter();
    let stored = store_incarnation(store(&deleter), PREFIX, &[0]).await;
    let recreated = store_incarnation(store(&deleter), RECREATED, &[0]).await;
    let mut queue = DeletedIncarnations::default();
    let observed = IggyTimestamp::from(1_000);
    queue.queue(PREFIX, observed);
    queue.queue(RECREATED, observed);
    let due = after(observed, grace());

    // Committed metadata holds the recreated incarnation.
    let (job, scope) = queue
        .begin(due, VIEW, |prefix| *prefix == RECREATED)
        .unwrap();
    assert_eq!(job.prefix, PREFIX);
    let outcome = deleter.run(job.clone(), scope).await;
    queue.finish(job.id, outcome, due);
    assert!(
        queue
            .begin(due, VIEW, |prefix| *prefix == RECREATED)
            .is_none()
    );

    assert!(queue.is_empty());
    assert_eq!(store(&deleter).inner.keys(), recreated);
    assert_ne!(stored, recreated);
}

#[compio::test]
async fn given_a_job_in_flight_when_incarnation_passes_run_should_start_no_other_and_ignore_it_once_cleared()
 {
    let mut queue = DeletedIncarnations::default();
    let observed = IggyTimestamp::from(1_000);
    queue.queue(PREFIX, observed);
    queue.queue(RECREATED, observed);
    let due = after(observed, grace());

    let (first, scope) = queue.begin(due, VIEW, |_| false).unwrap();
    assert!(queue.begin(due, VIEW, |_| false).is_none());

    queue.clear();
    assert!(scope.is_cancelled());
    assert!(queue.is_empty());

    // A queue that filled again must not take the old job's result for its
    // own job.
    queue.queue(RECREATED, observed);
    let (second, _scope) = queue.begin(due, VIEW, |_| false).unwrap();
    assert_ne!(first.id, second.id);
    queue.finish(
        first.id,
        Ok(ObjectDeleteDone::IncarnationDeleted(Ok(0))),
        due,
    );
    assert!(queue.contains(&RECREATED));
    assert!(queue.begin(due, VIEW, |_| false).is_none());
}

#[compio::test]
async fn given_a_cancelled_or_foreign_result_when_an_incarnation_job_finishes_should_keep_it_queued()
 {
    let mut queue = DeletedIncarnations::default();
    let observed = IggyTimestamp::from(1_000);
    queue.queue(PREFIX, observed);
    let mut now = after(observed, grace());

    for outcome in [
        Err(iggy_object_store::TierJobCancelled),
        Ok(ObjectDeleteDone::Deleted {
            failed: BTreeMap::new(),
            wider: Vec::new(),
        }),
        Ok(ObjectDeleteDone::Swept(Ok(SweptObjects::default()))),
    ] {
        let (job, _scope) = queue.begin(now, VIEW, |_| false).unwrap();
        queue.finish(job.id, outcome, now);
        assert!(queue.contains(&PREFIX));
        now = after(now, retry());
    }
}

#[test]
fn given_a_full_queue_when_queueing_an_incarnation_should_leave_it_out() {
    let mut queue = DeletedIncarnations::default();
    let now = IggyTimestamp::from(1_000);
    for created_revision in 0..MAX_QUEUED_INCARNATIONS as u64 {
        assert!(queue.queue(
            ObjectPrefix {
                created_revision,
                ..PREFIX
            },
            now
        ));
    }
    let one_more = ObjectPrefix {
        created_revision: u64::MAX,
        ..PREFIX
    };

    assert!(!queue.queue(one_more, now));
    assert!(!queue.contains(&one_more));
    assert_eq!(queue.len(), MAX_QUEUED_INCARNATIONS);
    // One that waits already is not turned away.
    assert!(queue.queue(
        ObjectPrefix {
            created_revision: 0,
            ..PREFIX
        },
        now
    ));
}

#[compio::test]
async fn given_an_incarnation_delete_when_submitted_should_name_the_delete_class() {
    let deleter = ExecutorDeleter::new(
        Recording {
            store: Rc::new(MemoryStore::new()),
            requests: RefCell::default(),
        },
        layout(),
    );
    let mut queue = DeletedIncarnations::default();
    queue.queue(PREFIX, IggyTimestamp::from(1_000));

    incarnation_pass(&mut queue, &deleter, IggyTimestamp::from(1_000 + grace())).await;

    assert_eq!(
        deleter.executor().requests.take(),
        [(TierJobClass::Delete, 0)]
    );
}

/// The metadata view of the primary in these tests.
const VIEW: Option<u32> = Some(0);

/// Claim the root of `store` for `cluster_uid` at a moment two seconds ago,
/// as the age checks count in whole seconds, and return the guard of a
/// sweep in [`VIEW`] that read that claim and lets every object stored after
/// it go.
async fn claimed_guard(store: &Faulty, cluster_uid: u128) -> OrphanGuard {
    iggy_object_store::StoreIdentity { cluster_uid }
        .replace(store, &layout())
        .await
        .unwrap();
    store.identity_moved_to.set(Some(
        std::time::SystemTime::now() - std::time::Duration::from_secs(2),
    ));
    let claim: ClaimStamp = read_claim(store, &layout()).await.unwrap().unwrap();
    OrphanGuard {
        view: 0,
        claim,
        newest: std::time::SystemTime::now() + std::time::Duration::from_secs(3_600),
    }
}

/// One pass over the queue that runs the job it starts, with what
/// `holds` says committed metadata holds. Returns the work of the job and
/// what its result settled, `None` when the pass started none.
async fn orphan_pass(
    queue: &mut DeletedIncarnations,
    deleter: &dyn ObjectDeleter,
    now: IggyTimestamp,
    holds: impl FnMut(&ObjectPrefix) -> bool,
) -> Option<(ObjectDeleteWork, Option<IncarnationSettled>)> {
    let (job, scope) = queue.begin(now, VIEW, holds)?;
    let (id, work) = (job.id, job.work.clone());
    let outcome = deleter.run(job, scope).await;
    Some((work, queue.finish(id, outcome, now)))
}

/// Passes over the queue, each a microsecond after the one before, while
/// the delete of an orphan goes on in turns. Returns the work of the first
/// job and what the last result settled, `None` when a pass started none.
async fn orphan_turns(
    queue: &mut DeletedIncarnations,
    deleter: &dyn ObjectDeleter,
    mut now: IggyTimestamp,
    mut holds: impl FnMut(&ObjectPrefix) -> bool,
) -> Option<(ObjectDeleteWork, Option<IncarnationSettled>)> {
    let (first, mut settled) = orphan_pass(queue, deleter, now, &mut holds).await?;
    while settled == Some(IncarnationSettled::Continues) {
        now = after(now, 1);
        settled = orphan_pass(queue, deleter, now, &mut holds).await?.1;
    }
    Some((first, settled))
}

#[compio::test]
async fn given_an_orphan_the_sweep_queued_when_a_pass_runs_should_delete_it_at_once_through_its_guard()
 {
    let deleter = deleter();
    let guard = claimed_guard(store(&deleter), 7).await;
    store_incarnation(store(&deleter), PREFIX, &[0, 10]).await;
    let mut queue = DeletedIncarnations::default();
    let now = IggyTimestamp::from(1_000);

    assert!(queue.queue_orphan(PREFIX, guard.clone(), now));
    assert!(queue.is_orphan(&PREFIX));

    assert_eq!(
        orphan_turns(&mut queue, &deleter, now, |_| false).await,
        Some((
            ObjectDeleteWork::DeleteOrphan(guard, OrphanProgress::default()),
            Some(IncarnationSettled::Deleted { orphan: true })
        ))
    );
    assert_eq!(store(&deleter).inner.keys(), [layout().identity_key()]);
    assert!(queue.is_empty());
    assert!(!queue.is_orphan(&PREFIX));
}

#[compio::test]
async fn given_an_orphan_that_committed_metadata_holds_when_a_pass_runs_should_drop_it_and_delete_nothing()
 {
    let deleter = deleter();
    let guard = claimed_guard(store(&deleter), 7).await;
    store_incarnation(store(&deleter), PREFIX, &[0]).await;
    let stored = store(&deleter).inner.keys();
    let mut queue = DeletedIncarnations::default();
    let now = IggyTimestamp::from(1_000);
    queue.queue_orphan(PREFIX, guard, now);

    assert_eq!(
        orphan_pass(&mut queue, &deleter, now, |prefix| *prefix == PREFIX).await,
        None
    );
    assert!(queue.is_empty());
    assert!(!queue.is_orphan(&PREFIX));
    assert_eq!(store(&deleter).inner.keys(), stored);
    assert!(store(&deleter).delete_calls.borrow().is_empty());
}

#[compio::test]
async fn given_an_orphan_whose_claim_changed_when_a_pass_runs_should_delete_nothing_and_drop_it() {
    let deleter = deleter();
    let guard = claimed_guard(store(&deleter), 7).await;
    store_incarnation(store(&deleter), PREFIX, &[0]).await;
    claimed_guard(store(&deleter), 8).await;
    let stored = store(&deleter).inner.keys();
    let mut queue = DeletedIncarnations::default();
    let now = IggyTimestamp::from(1_000);
    queue.queue_orphan(PREFIX, guard, now);

    let (_, settled) = orphan_pass(&mut queue, &deleter, now, |_| false)
        .await
        .unwrap();

    assert_eq!(
        settled,
        Some(IncarnationSettled::Refused(OrphanRefusal::IdentityChanged))
    );
    assert!(queue.is_empty());
    assert_eq!(store(&deleter).inner.keys(), stored);
    assert!(store(&deleter).delete_calls.borrow().is_empty());
}

#[compio::test]
async fn given_an_orphan_delete_that_fails_when_a_pass_runs_should_try_again_later_with_its_guard()
{
    let deleter = deleter();
    let guard = claimed_guard(store(&deleter), 7).await;
    store_incarnation(store(&deleter), PREFIX, &[0]).await;
    let mut queue = DeletedIncarnations::default();
    let now = IggyTimestamp::from(1_000);
    queue.queue_orphan(PREFIX, guard.clone(), now);

    store(&deleter).lists_fail.set(true);
    let (_, settled) = orphan_pass(&mut queue, &deleter, now, |_| false)
        .await
        .unwrap();
    assert_eq!(settled, Some(IncarnationSettled::Retried));
    assert!(queue.is_orphan(&PREFIX));
    assert_eq!(
        orphan_pass(&mut queue, &deleter, after(now, retry() - 1), |_| false).await,
        None
    );

    store(&deleter).lists_fail.set(false);
    assert_eq!(
        orphan_turns(&mut queue, &deleter, after(now, retry()), |_| false).await,
        Some((
            ObjectDeleteWork::DeleteOrphan(guard, OrphanProgress::default()),
            Some(IncarnationSettled::Deleted { orphan: true })
        ))
    );
    assert_eq!(store(&deleter).inner.keys(), [layout().identity_key()]);
}

#[test]
fn given_an_incarnation_a_committed_delete_queued_when_the_sweep_queues_it_should_keep_the_committed_delete()
 {
    let mut queue = DeletedIncarnations::default();
    let guard = OrphanGuard {
        view: 0,
        claim: ClaimStamp {
            cluster_uid: 7,
            etag: "claim".to_owned(),
            claimed_at: std::time::UNIX_EPOCH,
        },
        newest: std::time::UNIX_EPOCH,
    };
    let observed = IggyTimestamp::from(1_000);
    queue.queue(PREFIX, observed);

    assert!(queue.queue_orphan(PREFIX, guard, observed));

    assert!(!queue.is_orphan(&PREFIX));
    assert!(
        queue.begin(observed, VIEW, |_| false).is_none(),
        "the grace holds"
    );
    let (job, _scope) = queue
        .begin(past_the_grace_period(), VIEW, |_| false)
        .unwrap();
    assert_eq!(job.work, ObjectDeleteWork::DeleteIncarnation);
}

fn orphan_guard() -> OrphanGuard {
    OrphanGuard {
        view: 0,
        claim: ClaimStamp {
            cluster_uid: 7,
            etag: "claim".to_owned(),
            claimed_at: std::time::UNIX_EPOCH,
        },
        newest: std::time::UNIX_EPOCH,
    }
}

/// Progress of a delete of an orphan that checked every object.
fn deleting_from(after: &str) -> OrphanProgress {
    OrphanProgress {
        deleting: true,
        after: Some(after.to_owned()),
        ..OrphanProgress::default()
    }
}

#[test]
fn given_a_refused_or_unfinished_orphan_delete_when_settling_should_drop_the_refused_and_retry_the_unfinished_from_the_start()
 {
    let guard = orphan_guard();
    let now = IggyTimestamp::from(1_000);
    for (outcome, settled, queued) in [
        (
            OrphanDelete::Refused(OrphanRefusal::Recent),
            IncarnationSettled::Refused(OrphanRefusal::Recent),
            false,
        ),
        (OrphanDelete::Unfinished, IncarnationSettled::Retried, true),
    ] {
        let mut queue = DeletedIncarnations::default();
        queue.queue_orphan(PREFIX, guard.clone(), now);
        let (job, _scope) = queue.begin(now, VIEW, |_| false).unwrap();
        let continued = queue.finish(
            job.id,
            Ok(ObjectDeleteDone::OrphanDeleted(Ok(
                OrphanDelete::Continues(deleting_from("key")),
            ))),
            now,
        );
        assert_eq!(continued, Some(IncarnationSettled::Continues));
        let (job, _scope) = queue.begin(after(now, 1), VIEW, |_| false).unwrap();
        assert_eq!(
            job.work,
            ObjectDeleteWork::DeleteOrphan(guard.clone(), deleting_from("key"))
        );

        assert_eq!(
            queue.finish(
                job.id,
                Ok(ObjectDeleteDone::OrphanDeleted(Ok(outcome))),
                now
            ),
            Some(settled)
        );
        assert_eq!(queue.is_orphan(&PREFIX), queued);
        assert_eq!(queue.contains(&PREFIX), queued);
        if queued {
            assert!(
                queue
                    .begin(after(now, retry() - 1), VIEW, |_| false)
                    .is_none()
            );
            let (job, _scope) = queue.begin(after(now, retry()), VIEW, |_| false).unwrap();
            assert_eq!(
                job.work,
                ObjectDeleteWork::DeleteOrphan(guard.clone(), OrphanProgress::default())
            );
        }
    }
}

#[test]
fn given_an_orphan_turn_that_goes_on_when_settling_should_run_its_next_turn_behind_every_due_entry()
{
    let guard = orphan_guard();
    let now = IggyTimestamp::from(1_000);
    let later = ObjectPrefix {
        partition_id: PREFIX.partition_id + 1,
        ..PREFIX
    };
    let mut queue = DeletedIncarnations::default();
    queue.queue_orphan(PREFIX, guard.clone(), now);
    queue.queue_orphan(later, guard.clone(), now);
    let (first, _scope) = queue.begin(now, VIEW, |_| false).unwrap();
    assert_eq!(first.prefix, PREFIX);

    let settled = queue.finish(
        first.id,
        Ok(ObjectDeleteDone::OrphanDeleted(Ok(
            OrphanDelete::Continues(deleting_from("key")),
        ))),
        now,
    );

    assert_eq!(settled, Some(IncarnationSettled::Continues));
    let (second, _scope) = queue.begin(now, VIEW, |_| false).unwrap();
    assert_eq!(
        second.prefix, later,
        "the other orphan due by then goes first"
    );
    queue.finish(
        second.id,
        Ok(ObjectDeleteDone::OrphanDeleted(Ok(OrphanDelete::Deleted))),
        now,
    );
    assert!(
        queue.begin(now, VIEW, |_| false).is_none(),
        "the next turn waits for a later pass"
    );
    let (next, _scope) = queue.begin(after(now, 1), VIEW, |_| false).unwrap();
    assert_eq!(next.prefix, PREFIX);
    assert_eq!(
        next.work,
        ObjectDeleteWork::DeleteOrphan(guard, deleting_from("key"))
    );
}

#[test]
fn given_orphans_up_to_their_share_when_queueing_should_leave_out_the_next_orphan_and_keep_room_for_committed_deletes()
 {
    let mut queue = DeletedIncarnations::default();
    let now = IggyTimestamp::from(1_000);
    let orphan = |created_revision: u64| ObjectPrefix {
        created_revision,
        ..PREFIX
    };
    for created_revision in 0..MAX_QUEUED_ORPHANS as u64 {
        assert!(queue.queue_orphan(orphan(created_revision), orphan_guard(), now));
    }

    assert!(!queue.queue_orphan(orphan(u64::MAX), orphan_guard(), now));
    assert!(!queue.contains(&orphan(u64::MAX)));
    for created_revision in MAX_QUEUED_ORPHANS as u64..MAX_QUEUED_INCARNATIONS as u64 {
        assert!(queue.queue(orphan(created_revision), now));
    }
    assert_eq!(queue.len(), MAX_QUEUED_INCARNATIONS);
}

#[test]
fn given_an_orphan_of_an_earlier_view_when_a_pass_runs_in_a_later_view_should_drop_it_and_keep_committed_deletes()
 {
    let mut queue = DeletedIncarnations::default();
    let observed = IggyTimestamp::from(1_000);
    queue.queue(RECREATED, observed);
    queue.queue_orphan(PREFIX, orphan_guard(), observed);

    assert!(queue.begin(observed, Some(1), |_| false).is_none());
    assert!(!queue.contains(&PREFIX));
    assert!(!queue.is_orphan(&PREFIX));
    assert!(queue.begin(observed, None, |_| false).is_none());

    let (job, _scope) = queue
        .begin(past_the_grace_period(), Some(1), |_| false)
        .unwrap();
    assert_eq!(job.prefix, RECREATED);
    assert_eq!(job.work, ObjectDeleteWork::DeleteIncarnation);
}
