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

//! The manifest object of a tiered partition, written by its primary.
//!
//! The manifest lists the segments the store holds, for a reader that has
//! the bucket and nothing else. The primary builds it from its chain: the
//! sealed segments whose hash a committed floor advance matched. An advance
//! commits only after its segment is stored, so the manifest never names an
//! object that an upload has not finished.
//!
//! A pass publishes when the manifest would differ from the one this primary
//! last stored. A new primary stores one on its first pass, whatever the
//! store holds, and the same one again [`MANIFEST_REPEAT_AFTER`] later.
//!
//! A primary stores its manifest only over the one it last read or stored:
//! each put is conditional on that manifest's etag, or on no manifest. The
//! manifest names its writer, the cluster lifetime and the view of the
//! partition's consensus group, see [`ManifestWriter`]. A new primary reads
//! the stored manifest once before its first put. A put that fails its
//! condition reads it again: a manifest of a later view of this cluster
//! lifetime means this primary is deposed, and it stores nothing more in its
//! view. One of its own view, a put of its own whose answer was lost, or of
//! an earlier writer, is replaced, a few times at most per publish. So the
//! put of a deposed primary that reaches the store after its job was
//! cancelled finds the etag it was conditional on gone, and never replaces
//! the newer manifest.
//!
//! Views compare only within one cluster lifetime. A manifest of another one
//! is replaced only while the store identity object names this cluster, read
//! after that manifest. So a cluster that recovered the bucket replaces the
//! manifests of the one it retired, and a late put of the retired one leaves
//! those of the owner.
//!
//! A partition that places its batches stores its manifest at most once a
//! [`MANIFEST_STORE_INTERVAL`]: the changes of its long-term log within that
//! time share the next store, which lists the latest of them. It says when it
//! owes a pass that no commit asks for, see
//! [`IggyPartition::manifest_pass_due_at`], so a change held back by the
//! interval is stored once the interval passed, with or without another
//! change.
//!
//! The manifest of a partition that keeps the long-term log also says
//! whether the partition may hold whole batches above its segments, which
//! only the disks of this cluster hold. The store holds the mark only once
//! a conditional put of this view that carries it succeeded, and a store
//! that sets the mark does not wait for the interval. Whole sends do not
//! wait for that store: a `geo_tiered` partition never waits on the bucket
//! to take a send. So the mark may reach the store after a whole batch is
//! acknowledged, or not at all from a deposed primary, and an origin
//! recovery also counts the topic's mode, see the server's recovery report.
//! The mark clears only in a manifest built from a state in which the
//! partition places its batches, holds no whole batch above its floor and
//! has no whole send queued, so the segments that manifest lists hold every
//! whole batch the partition acknowledged.

use crate::IggyPartition;
use crate::segment_chain::SegmentRecord;
use bytes::Bytes;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::IggyTimestamp;
use iggy_object_store::{
    IdentityRead, KeyLayout, ManifestError, ManifestSegment, ManifestWriter, ObjectStore,
    ObjectStoreError, PartitionManifest, PutBody, PutMode, PutOptions, StoreIdentity, TierExecutor,
    TierJobCancelled, TierJobClass, TierJobRequest, TierScope, TierScopeToken,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::cmp::Ordering;
use std::time::Duration;
use tracing::{debug, info, warn};

pub const PRIOR_CONFIGURATION_END: &str = "prior-configuration-end";

/// The shortest time between the starts of two stores of the manifest of a
/// partition that places its batches.
///
/// The manifest is one object that each store rewrites whole, and another
/// cluster reads a long-term segment only through it.
pub const MANIFEST_STORE_INTERVAL: Duration = Duration::from_secs(1);

/// How long after its first manifest a primary stores the same one again.
/// Longer than any put of the primary before it can stay in flight.
pub const MANIFEST_REPEAT_AFTER: Duration = Duration::from_mins(2);

/// How long a partition that places its batches waits to try a failed
/// publish again.
///
/// Doubled for each failure in a row up to [`MANIFEST_RETRY_AFTER_MAX`]:
/// partitions on a store that keeps failing must not put on every tick.
pub const MANIFEST_RETRY_AFTER: Duration = Duration::from_secs(1);

/// The longest wait before a failed publish is tried again.
pub const MANIFEST_RETRY_AFTER_MAX: Duration = Duration::from_mins(1);

/// The most puts of one publish.
///
/// Each put that fails its condition reads the stored manifest again, and
/// another writer can race each one, so a publish that runs out fails and
/// waits [`MANIFEST_RETRY_AFTER`] as any failure does.
pub const MANIFEST_PUT_ATTEMPTS: u32 = 3;

/// The result of a publish: what it did, or that the job's scope was
/// cancelled first.
pub type ManifestPublishOutcome =
    Result<Result<ManifestPublished, ManifestPublishError>, TierJobCancelled>;

/// What the primary knows of the manifest object in the store, which its
/// next put is conditional on.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub enum ManifestBase {
    /// Nothing yet in this view: the publish reads the stored manifest first.
    #[default]
    Unread,
    /// The store holds no manifest, so the put creates one.
    Absent,
    /// The store holds the manifest of this etag, so the put replaces it.
    Etag(String),
}

/// What a publish that the store answered did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ManifestPublished {
    /// The manifest is stored.
    Stored {
        /// The stored object's etag, `None` when the store named none and the
        /// next publish reads it first.
        etag: Option<String>,
    },
    /// The store holds a manifest of a later view of this cluster lifetime,
    /// so this primary is deposed and stored nothing.
    Deposed {
        /// The writer of the stored manifest.
        by: ManifestWriter,
    },
}

/// Why a publish stored no manifest.
#[derive(Debug, thiserror::Error)]
pub enum ManifestPublishError {
    /// A read or a put failed.
    #[error(transparent)]
    Store(#[from] ObjectStoreError),
    /// The store holds a manifest of another cluster, and the bucket belongs
    /// to another cluster than this one.
    #[error(
        "the bucket belongs to cluster {owner:032x} now, and this cluster does not replace the \
         manifest that another one stored there. Stop this cluster for good if cluster \
         {owner:032x} recovered its topics"
    )]
    OwnedByAnother {
        /// The cluster that the store identity object names.
        owner: u128,
    },
    /// The store holds a manifest of another cluster, and no store identity
    /// object that says which of the two owns the bucket.
    #[error(
        "the bucket holds a manifest of cluster {found:032x}, and no store identity object that \
         says which cluster owns the bucket"
    )]
    OwnerUnknown {
        /// The cluster that wrote the stored manifest.
        found: u128,
    },
}

/// Stores the manifests of a shard's partitions, behind a pointer, so the
/// shard does not carry the executor's type.
pub trait ManifestPublisher {
    /// Store `manifest` over `base`, see [`put_manifest`], under `scope`.
    /// The job stops when the scope is cancelled, as when its partition
    /// loses primacy.
    fn publish(
        &self,
        manifest: PartitionManifest,
        base: ManifestBase,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, ManifestPublishOutcome>;

    /// Publish with an upper bound on the committed offsets of earlier
    /// configurations. Without the bound, former holders keep their batches.
    fn publish_with_frontier(
        &self,
        manifest: PartitionManifest,
        base: ManifestBase,
        scope: TierScopeToken,
        _prior_end: Option<u64>,
    ) -> LocalBoxFuture<'static, ManifestPublishOutcome> {
        self.publish(manifest, base, scope)
    }
}

/// Publishes through a tier executor, in its upload class.
///
/// A manifest is the last step of an upload, and a reader sees no segment
/// until it is stored, so it must not wait behind the work that housekeeping
/// yields to.
pub struct ExecutorManifestPublisher<E> {
    executor: E,
    layout: KeyLayout,
}

impl<E> ExecutorManifestPublisher<E> {
    /// Jobs that go through `executor`, with the object keys of `layout`.
    #[must_use]
    pub const fn new(executor: E, layout: KeyLayout) -> Self {
        Self { executor, layout }
    }

    /// The executor the publishes go through.
    #[must_use]
    pub const fn executor(&self) -> &E {
        &self.executor
    }
}

impl<E: TierExecutor> ManifestPublisher for ExecutorManifestPublisher<E> {
    fn publish(
        &self,
        manifest: PartitionManifest,
        base: ManifestBase,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, ManifestPublishOutcome> {
        self.publish_with_frontier(manifest, base, scope, None)
    }

    fn publish_with_frontier(
        &self,
        manifest: PartitionManifest,
        base: ManifestBase,
        scope: TierScopeToken,
        prior_end: Option<u64>,
    ) -> LocalBoxFuture<'static, ManifestPublishOutcome> {
        let layout = self.layout.clone();
        let key = layout.manifest_key(&manifest.prefix);
        let writer = manifest.writer;
        let body = Bytes::from(manifest.encode());
        let request =
            TierJobRequest::new(TierJobClass::Upload, scope).with_bytes(body.len() as u64);
        self.executor
            .submit(request, move |store| async move {
                put_with_frontier((&*store, &layout), &key, body, writer, base, prior_end).await
            })
            .boxed_local()
    }
}

/// Store `body`, a manifest of `writer`, under `key`, only over the manifest
/// that `base` names.
///
/// A put that fails its condition reads the stored manifest and stops when
/// its writer deposes `writer`, see
/// [`ManifestWriter::deposed_by`]. Otherwise it puts again over what it read,
/// [`MANIFEST_PUT_ATTEMPTS`] puts at most.
///
/// A read that finds a manifest of the same partition ahead of `body`, by its
/// trim point or its progress, stores nothing: a replica that has not caught
/// up never takes segments back out of the store's listing.
///
/// A read that finds a manifest of another cluster lifetime also reads the
/// store identity object under `layout`, and stores nothing unless it names
/// the cluster of `writer`.
///
/// # Errors
/// [`ManifestPublishError::OwnedByAnother`] and
/// [`ManifestPublishError::OwnerUnknown`] when the store identity object does
/// not allow this cluster to replace the manifest of another one. As
/// [`ManifestPublishError::Store`]: [`ObjectStoreError::PreconditionFailed`]
/// when every put failed its condition or the stored manifest is ahead of
/// `body`, [`ObjectStoreError::Malformed`] when the stored manifest is of a
/// format this build cannot read, and any other error of a read or a put.
pub async fn put_manifest<S: ObjectStore>(
    (store, layout): (&S, &KeyLayout),
    key: &str,
    body: Bytes,
    writer: ManifestWriter,
    base: ManifestBase,
) -> Result<ManifestPublished, ManifestPublishError> {
    put_with_frontier((store, layout), key, body, writer, base, None).await
}

async fn put_with_frontier<S: ObjectStore>(
    (store, layout): (&S, &KeyLayout),
    key: &str,
    body: Bytes,
    writer: ManifestWriter,
    mut base: ManifestBase,
    prior_end: Option<u64>,
) -> Result<ManifestPublished, ManifestPublishError> {
    let crc32c = crc32c::crc32c(&body);
    let own = PartitionManifest::decode(&body).ok();
    for _ in 0..MANIFEST_PUT_ATTEMPTS {
        let mode = match std::mem::take(&mut base) {
            ManifestBase::Unread => match read_stored_manifest(store, key).await? {
                StoredManifest::Absent => PutMode::IfAbsent,
                StoredManifest::Present { etag, stored } => {
                    if let Some(stored) = stored {
                        if writer.deposed_by(&stored.writer) {
                            return Ok(ManifestPublished::Deposed { by: stored.writer });
                        }
                        check_owner(store, layout, writer, stored.writer).await?;
                        // The ahead check holds back only a replica of this
                        // writer's own cluster that has not caught up. A
                        // manifest of a retired cluster the successor owns is
                        // replaced even when it listed past the recovered
                        // floor, so it never stays visible to peers.
                        let same_cluster = stored.writer.cluster_uid == 0
                            || stored.writer.cluster_uid == writer.cluster_uid;
                        if same_cluster
                            && own.as_ref().is_some_and(|own| stored_ahead(&stored, own))
                        {
                            return Err(precondition_failed(key).into());
                        }
                    }
                    PutMode::IfMatch(etag)
                }
            },
            ManifestBase::Absent => PutMode::IfAbsent,
            ManifestBase::Etag(etag) => PutMode::IfMatch(etag),
        };
        let mut options = PutOptions {
            mode,
            crc32c: Some(crc32c),
            ..PutOptions::default()
        };
        if let Some(end) = prior_end {
            let _: Option<String> = options
                .metadata
                .insert(PRIOR_CONFIGURATION_END.to_owned(), end.to_string());
        }
        match store
            .put(key, PutBody::from_bytes(body.clone()), &options)
            .await
        {
            Ok(stored) => return Ok(ManifestPublished::Stored { etag: stored.etag }),
            Err(ObjectStoreError::PreconditionFailed { .. }) => {}
            Err(error) => return Err(error.into()),
        }
    }
    Err(precondition_failed(key).into())
}

/// Whether `writer` may replace a manifest of `stored`. One of another
/// cluster lifetime needs the store identity object to name the cluster of
/// `writer`. A manifest without a writer, whose `cluster_uid` is zero, names
/// no cluster to compare with.
async fn check_owner<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    writer: ManifestWriter,
    stored: ManifestWriter,
) -> Result<(), ManifestPublishError> {
    if stored.cluster_uid == 0 || stored.cluster_uid == writer.cluster_uid {
        return Ok(());
    }
    match StoreIdentity::read(store, layout).await? {
        IdentityRead::Found(identity) if identity.cluster_uid == writer.cluster_uid => Ok(()),
        IdentityRead::Found(identity) => Err(ManifestPublishError::OwnedByAnother {
            owner: identity.cluster_uid,
        }),
        IdentityRead::Missing | IdentityRead::Invalid => Err(ManifestPublishError::OwnerUnknown {
            found: stored.cluster_uid,
        }),
    }
}

fn precondition_failed(key: &str) -> ObjectStoreError {
    ObjectStoreError::PreconditionFailed {
        key: key.to_owned(),
    }
}

/// Whether `stored`, a manifest of the same partition as `own`, lists past
/// it: a later trim point, or more progress.
fn stored_ahead(stored: &PartitionManifest, own: &PartitionManifest) -> bool {
    stored.prefix == own.prefix
        && (stored.trim_point > own.trim_point
            || ManifestProgress::from(stored) > ManifestProgress::from(own))
}

/// The manifest object under a key, as a conditional put needs it.
enum StoredManifest {
    Absent,
    /// An object of `etag`. `stored` is `None` for bytes that do not decode
    /// as a manifest, which no writer is deposed by.
    Present {
        etag: String,
        stored: Option<PartitionManifest>,
    },
}

/// Read the manifest under `key` whole, with the etag of the object its bytes
/// come from. The primary wrote it, so it is no larger than the body the
/// primary is about to put.
///
/// # Errors
/// [`ObjectStoreError::PreconditionFailed`] when the object turned from
/// empty to not empty between a read and a head on every attempt, and any
/// other error of a read or a head.
async fn read_stored_manifest<S: ObjectStore>(
    store: &S,
    key: &str,
) -> Result<StoredManifest, ObjectStoreError> {
    for _ in 0..MANIFEST_PUT_ATTEMPTS {
        match store.get_range(key, 0..u64::MAX).await {
            Ok(read) => {
                let stored = match PartitionManifest::decode(&read.bytes) {
                    Ok(stored) => Some(stored),
                    // A later build wrote it, and this one must not take its
                    // listing over.
                    Err(error @ ManifestError::UnsupportedVersion(_)) => {
                        return Err(ObjectStoreError::Malformed(error.to_string()));
                    }
                    Err(_) => {
                        warn!(%key, "replacing a damaged partition manifest");
                        None
                    }
                };
                return Ok(StoredManifest::Present {
                    etag: read.etag,
                    stored,
                });
            }
            Err(ObjectStoreError::NotFound { .. }) => return Ok(StoredManifest::Absent),
            // An empty object has no readable range, and only a head gives
            // its etag. A head that finds bytes found a manifest stored after
            // the read, maybe by a later primary, so its writer must be read
            // before a put may replace it.
            Err(ObjectStoreError::InvalidRange { start: 0, .. }) => match store.head(key).await {
                Ok(head) if head.size == 0 => {
                    return Ok(StoredManifest::Present {
                        etag: head.etag,
                        stored: None,
                    });
                }
                Ok(_) => {}
                Err(ObjectStoreError::NotFound { .. }) => return Ok(StoredManifest::Absent),
                Err(error) => return Err(error),
            },
            Err(error) => return Err(error),
        }
    }
    Err(precondition_failed(key))
}

/// What a manifest says the store holds: its floor, its trim point and how
/// many segments it lists.
///
/// The floor and the trim point only rise. Between two changes of either,
/// the list only gets shorter, as a replace puts one segment in the place of
/// several. So two manifests of one incarnation that agree on all three list
/// the same segments, and of two that differ the greater one is the later.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ManifestProgress {
    floor: Option<u64>,
    trim_point: Option<u64>,
    segments: usize,
}

impl ManifestProgress {
    #[cfg(test)]
    pub(crate) const fn new(floor: Option<u64>, trim_point: Option<u64>, segments: usize) -> Self {
        Self {
            floor,
            trim_point,
            segments,
        }
    }
}

impl From<&PartitionManifest> for ManifestProgress {
    fn from(manifest: &PartitionManifest) -> Self {
        Self {
            floor: manifest.floor,
            trim_point: manifest.trim_point,
            segments: manifest.segments.len(),
        }
    }
}

impl Ord for ManifestProgress {
    fn cmp(&self, other: &Self) -> Ordering {
        self.floor
            .cmp(&other.floor)
            .then(self.trim_point.cmp(&other.trim_point))
            .then(other.segments.cmp(&self.segments))
    }
}

impl PartialOrd for ManifestProgress {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// What a replica publishes while it is the primary of a tiered partition.
/// Nothing here is persisted.
#[derive(Default)]
pub struct ManifestPublishes {
    /// The view this state belongs to, `None` until the replica acts as the
    /// primary.
    view: Option<u32>,
    /// The configuration epoch this state belongs to.
    configuration_epoch: u64,
    prior_configuration_end: Option<u64>,
    /// What the last manifest this view stored holds.
    published: Option<ManifestProgress>,
    /// Where the mark of unpublished whole batches stands in this view.
    marks: ManifestMarks,
    /// When this view's first manifest was stored.
    first_published_at: Option<IggyTimestamp>,
    /// Whether a manifest was stored [`MANIFEST_REPEAT_AFTER`] or more after
    /// the first one.
    repeated: bool,
    /// The job in flight: its number, what its manifest holds, and the scope
    /// whose end stops it.
    running: Option<(u64, ManifestProgress, TierScope)>,
    /// Publishes of this view that failed since one was last stored.
    failures: u32,
    /// When the publish that failed last may be tried again.
    retry_at: Option<IggyTimestamp>,
    /// When this view last started to store the manifest. A new view
    /// stores its first one at once.
    started_at: Option<IggyTimestamp>,
    /// What the next put of this view is conditional on.
    base: ManifestBase,
    /// The later view of this cluster whose manifest the store holds. This
    /// view stores nothing more once it is set. Only the view is kept, since
    /// a deposing writer is of this cluster, and the partition must fit one
    /// allocator size class.
    deposed_in: Option<u32>,
}

/// Whether the manifests of a view say the partition may hold unpublished
/// whole batches. Beside the job in flight, not in it, so the state of an
/// idle partition does not grow.
#[derive(Debug, Default, Clone, Copy)]
struct ManifestMarks {
    /// Whether the last manifest this view stored carries the mark.
    published: bool,
    /// Whether the manifest of the job in flight carries it.
    running: bool,
    /// Whether a conditional put of this view stored a manifest that
    /// carries it, and no publish of this view without it is in flight or
    /// may have landed after it.
    in_store: bool,
}

impl ManifestPublishes {
    /// The first moment a partition that places its batches may start to
    /// store its manifest again, `None` before the first store of the view.
    fn next_store_at(&self) -> Option<u64> {
        self.started_at.map(|started_at| {
            started_at
                .as_micros()
                .saturating_add(micros(MANIFEST_STORE_INTERVAL))
        })
    }

    fn repeat_due(&self, now: IggyTimestamp) -> bool {
        !self.repeated
            && self
                .first_published_at
                .is_some_and(|first| now.as_micros() >= repeat_at(first))
    }

    /// When the next pass that no commit asks for is due: the retry of a
    /// failed publish, the store of a mark the store lacks, the store of a
    /// long-term log that `changed` since the last stored manifest, or the
    /// repeat. A failed publish holds the others back until its own retry,
    /// and none but the mark is due sooner than [`MANIFEST_STORE_INTERVAL`]
    /// after the last store started.
    fn unasked_pass_at(&self, changed: bool, sets_mark: bool) -> Option<IggyTimestamp> {
        let owed = if let Some(retry_at) = self.retry_at {
            retry_at.as_micros()
        } else if sets_mark {
            return Some(IggyTimestamp::from(0));
        } else if changed {
            0
        } else {
            self.first_published_at
                .filter(|_| !self.repeated)
                .map(repeat_at)?
        };
        Some(IggyTimestamp::from(
            self.next_store_at().map_or(owed, |next| owed.max(next)),
        ))
    }

    fn note_failure(&mut self, now: IggyTimestamp) {
        self.failures = self.failures.saturating_add(1);
        self.retry_at = Some(retry_at(now, self.failures));
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

fn repeat_at(first_published_at: IggyTimestamp) -> u64 {
    first_published_at
        .as_micros()
        .saturating_add(micros(MANIFEST_REPEAT_AFTER))
}

/// When a publish that failed at `failed_at`, the last of `failures` in a
/// row, may be tried again.
fn retry_at(failed_at: IggyTimestamp, failures: u32) -> IggyTimestamp {
    let doubling = 1_u64
        .checked_shl(failures.saturating_sub(1))
        .unwrap_or(u64::MAX);
    let wait = micros(MANIFEST_RETRY_AFTER)
        .saturating_mul(doubling)
        .min(micros(MANIFEST_RETRY_AFTER_MAX));
    IggyTimestamp::from(failed_at.as_micros().saturating_add(wait))
}

impl From<&SegmentRecord> for ManifestSegment {
    fn from(record: &SegmentRecord) -> Self {
        Self {
            start_offset: record.start_offset,
            end_offset: record.end_offset,
            start_timestamp: record.start_timestamp,
            end_timestamp: record.end_timestamp,
            max_timestamp: record.max_timestamp,
            size: record.size,
            crc32c: record.crc32c,
            hash: record.hash,
        }
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The manifest of what the store holds of this partition, as this
    /// replica's chain records it. `None` without a chain.
    ///
    /// Also `None` while the chain cannot describe every segment up to the
    /// tiered floor: an advance committed that this replica has not matched
    /// against a segment of its own yet, or its own segment differs from the
    /// stored one. A manifest that stopped short of the floor would be older
    /// than one an earlier primary stored, and a reader refuses a manifest
    /// that goes back.
    #[must_use]
    pub fn manifest(&self, now: IggyTimestamp) -> Option<PartitionManifest> {
        if self.keeps_long_term_log() {
            return Some(self.long_term_manifest(now));
        }
        let chain = self.segment_chain.as_ref()?;
        let trim_point = self.chain_trim_point();
        let segments: Vec<ManifestSegment> =
            chain.stored_segments().map(ManifestSegment::from).collect();
        let listed_up_to = segments.last().map(|segment| segment.end_offset);
        let floor = self.tiered_floor().max(trim_point);
        if floor > listed_up_to.max(trim_point) {
            return None;
        }
        Some(PartitionManifest {
            prefix: self.object_prefix()?,
            published_at: now.as_micros(),
            writer: self.manifest_writer(),
            floor: listed_up_to.or(trim_point),
            trim_point,
            segments_keyed_by_both_offsets: false,
            may_hold_unpublished_whole_batches: false,
            segments,
        })
    }

    /// The manifest of a partition that places its batches: its long-term
    /// log. Every segment of the log was stored before its command was sent,
    /// so the manifest names no object that is not there.
    fn long_term_manifest(&self, now: IggyTimestamp) -> PartitionManifest {
        PartitionManifest {
            prefix: crate::object_prefix(self.namespace(), self.created_revision()),
            published_at: now.as_micros(),
            writer: self.manifest_writer(),
            floor: self.long_term_floor(),
            trim_point: self.long_term_trim_point(),
            segments_keyed_by_both_offsets: true,
            may_hold_unpublished_whole_batches: self.may_hold_unpublished_whole_batches(),
            segments: self.long_term_segments().to_vec(),
        }
    }

    /// The writer of a manifest this replica builds: its view, in no cluster
    /// lifetime yet. The shard that publishes it names its own, see
    /// [`ManifestWriter::cluster_uid`].
    fn manifest_writer(&self) -> ManifestWriter {
        ManifestWriter {
            cluster_uid: 0,
            configuration_epoch: self.consensus().configuration_epoch(),
            view: self.consensus().view(),
        }
    }

    /// What a manifest of the long-term log as it is now would hold.
    pub(crate) fn long_term_progress(&self) -> ManifestProgress {
        ManifestProgress {
            floor: self.long_term_floor(),
            trim_point: self.long_term_trim_point(),
            segments: self.long_term_segments().len(),
        }
    }

    /// Whether a conditional put of this view stored a manifest that says
    /// the partition may hold unpublished whole batches, and no publish of
    /// this view that says otherwise is in flight or failed after it. A
    /// publish that failed may still have stored its manifest. While not, the
    /// next store that carries the mark skips [`MANIFEST_STORE_INTERVAL`].
    #[must_use]
    pub fn store_marks_unpublished_whole_batches(&self) -> bool {
        self.manifest_publishes_in_current_view()
            .is_some_and(|publishes| publishes.marks.in_store)
    }

    /// Whether the manifest this replica would build now carries a mark that
    /// the store lacks: the next store sets it, without waiting for
    /// [`MANIFEST_STORE_INTERVAL`].
    fn manifest_sets_mark(&self) -> bool {
        !self.store_marks_unpublished_whole_batches() && self.may_hold_unpublished_whole_batches()
    }

    /// Whether the long-term log or the mark changed since the manifest this
    /// view last stored.
    fn long_term_manifest_changed(&self) -> bool {
        let marked = self.may_hold_unpublished_whole_batches();
        self.manifest_publishes_in_current_view()
            .is_none_or(|publishes| {
                publishes.published != Some(self.long_term_progress())
                    || publishes.marks.published != marked
            })
    }

    /// Whether this replica is the one that publishes the partition's
    /// manifest: the settled primary of a tiered partition, or of one that
    /// places its batches. A geo topic's partition publishes only once this
    /// view read a topic object that counts it, as it takes messages: the
    /// delete of a topic deletes the manifests of the partitions its object
    /// counts, and would leave the manifest of one added after it behind.
    fn publishes_manifest(&self) -> bool {
        (self.deletes_objects() || (self.keeps_long_term_log() && self.state_machines_current()))
            && self.takes_messages_of_its_topic()
    }

    /// Whether this replica is the primary of a partition that places its
    /// batches and no pass ran over it in this view. Until its first publish,
    /// a reader finds the manifest an earlier primary stored, which may list
    /// fewer segments than are committed.
    #[must_use]
    pub fn manifest_awaits_first_pass(&self) -> bool {
        self.keeps_long_term_log()
            && self.publishes_manifest()
            && self.manifest_publishes_in_current_view().is_none()
    }

    /// When this replica, the primary of a partition that places its
    /// batches, owes a manifest pass that no commit asks for: the retry of
    /// the publish that failed last, the store of a mark the store lacks at
    /// once, the store of a long-term log that changed since the last stored
    /// manifest once [`MANIFEST_STORE_INTERVAL`] passed, or the repeat
    /// [`MANIFEST_REPEAT_AFTER`] after its first one. `None` while a publish
    /// runs, before the first pass of the view, and on a replica that does
    /// not publish.
    #[must_use]
    pub fn manifest_pass_due_at(&self) -> Option<IggyTimestamp> {
        let publishes = self.manifest_publishes_in_current_view()?;
        let owes = publishes.running.is_none()
            && publishes.deposed_in.is_none()
            && self.keeps_long_term_log()
            && self.publishes_manifest();
        if !owes {
            return None;
        }
        publishes.unasked_pass_at(self.long_term_manifest_changed(), self.manifest_sets_mark())
    }

    /// Whether this replica, the primary of a partition that places its
    /// batches, holds back the store of a long-term log that changed since
    /// the last stored manifest, because [`MANIFEST_STORE_INTERVAL`] has not
    /// passed by `now` since the last store started.
    #[must_use]
    pub fn manifest_store_held(&self, now: IggyTimestamp) -> bool {
        let Some(publishes) = self.manifest_publishes_in_current_view() else {
            return false;
        };
        publishes.running.is_none()
            && publishes.deposed_in.is_none()
            && self.keeps_long_term_log()
            && publishes
                .next_store_at()
                .is_some_and(|next| now.as_micros() < next)
            && self.long_term_manifest_changed()
            && !self.manifest_sets_mark()
            && self.publishes_manifest()
    }

    /// Start the publish of this partition's manifest, when this replica is
    /// the primary, none is in flight, and the manifest differs from the
    /// one this view last stored or is due again. A partition that places
    /// its batches also waits [`MANIFEST_STORE_INTERVAL`] from the start of
    /// its last store, unless the manifest sets a mark the store lacks. A
    /// publish of a manifest without the mark ends what
    /// [`Self::store_marks_unpublished_whole_batches`] says from its start,
    /// since its put may land at any moment. The caller runs it under the
    /// returned scope, over the returned base, and hands the result to
    /// [`Self::finish_manifest_publish`] with the returned number. A view
    /// that found itself deposed starts none.
    ///
    /// A replica that is not the primary cancels the job it started, so a
    /// pass over a demoted replica is what stops its job.
    pub fn begin_manifest_publish(
        &mut self,
        now: IggyTimestamp,
    ) -> Option<(u64, PartitionManifest, ManifestBase, TierScopeToken)> {
        if !self.publishes_manifest() {
            self.manifest_publishes = None;
            return None;
        }
        let manifest = self.manifest(now)?;
        let progress = ManifestProgress::from(&manifest);
        let marked = manifest.may_hold_unpublished_whole_batches;
        let paced = self.keeps_long_term_log();
        let view = self.consensus().view();
        let configuration_epoch = manifest.writer.configuration_epoch;
        let prior_configuration_end =
            (paced && configuration_epoch != 0).then(|| self.offset_frontier());
        let publishes = self.manifest_publishes.get_or_insert_default();
        if publishes.view != Some(view) || publishes.configuration_epoch != configuration_epoch {
            // Reset whenever either the view or the configuration epoch moves.
            // The first committed frontier bounds every placement before the move.
            **publishes = ManifestPublishes {
                view: Some(view),
                configuration_epoch,
                prior_configuration_end,
                ..ManifestPublishes::default()
            };
        }
        // A failed store may still have replaced the last one that was
        // confirmed. So a pass that owes a retry stores a manifest that
        // equals that one, and a mark that may be gone does not wait.
        let sets_mark = marked && !publishes.marks.in_store;
        if publishes.running.is_some()
            || publishes.deposed_in.is_some()
            || (publishes.published == Some(progress)
                && publishes.marks.published == marked
                && publishes.retry_at.is_none()
                && !sets_mark
                && !publishes.repeat_due(now))
            || (paced
                && !sets_mark
                && publishes
                    .next_store_at()
                    .is_some_and(|next| now.as_micros() < next))
        {
            return None;
        }
        let scope = TierScope::new();
        let token = scope.token();
        self.manifest_publish_jobs += 1;
        let id = self.manifest_publish_jobs;
        publishes.running = Some((id, progress, scope));
        publishes.marks.running = marked;
        publishes.started_at = Some(now);
        publishes.marks.in_store &= marked;
        Some((id, manifest, publishes.base.clone(), token))
    }

    /// Exclusive upper bound on offsets committed before the current
    /// configuration, captured by the first manifest pass of this view.
    #[must_use]
    pub fn prior_configuration_end(&self) -> Option<u64> {
        self.manifest_publishes_in_current_view()?
            .prior_configuration_end
    }

    /// Take the result of the publish numbered `id`. A result of a job this
    /// partition does not wait for, or one that arrives after primacy moved,
    /// changes nothing. A publish that failed is repeated by a later pass,
    /// which [`Self::manifest_pass_due_at`] says when to stage.
    ///
    /// Returns whether the long-term log or its mark moved while the
    /// manifest was being stored. No publish starts while one runs, so the
    /// caller stages the next one.
    pub fn finish_manifest_publish(
        &mut self,
        id: u64,
        outcome: &ManifestPublishOutcome,
        now: IggyTimestamp,
    ) -> bool {
        let Some(recorded) = &self.manifest_publishes else {
            return false;
        };
        let awaited = recorded
            .running
            .as_ref()
            .is_some_and(|(running, _, _)| *running == id);
        if !awaited {
            return false;
        }
        if !self.publishes_manifest() || recorded.view != Some(self.consensus().view()) {
            self.manifest_publishes = None;
            return false;
        }
        let namespace_raw = self.namespace().inner();
        let view = self.consensus().view();
        let long_term = self.keeps_long_term_log().then(|| {
            (
                self.long_term_progress(),
                self.may_hold_unpublished_whole_batches(),
            )
        });
        let Some(publishes) = &mut self.manifest_publishes else {
            return false;
        };
        let Some((_, progress, _scope)) = publishes.running.take() else {
            return false;
        };
        let marked = publishes.marks.running;
        match outcome {
            Ok(Ok(ManifestPublished::Stored { etag })) => {
                publishes.base = etag
                    .clone()
                    .map_or(ManifestBase::Unread, ManifestBase::Etag);
                match publishes.first_published_at {
                    Some(first) => publishes.repeated |= now.as_micros() >= repeat_at(first),
                    None => publishes.first_published_at = Some(now),
                }
                publishes.published = Some(progress);
                publishes.marks.published = marked;
                publishes.marks.in_store = marked;
                self.long_term_deletes.manifest_stored(view, progress, now);
                publishes.failures = 0;
                publishes.retry_at = None;
                debug!(
                    namespace_raw,
                    floor = ?progress.floor,
                    trim_point = ?progress.trim_point,
                    segments = progress.segments,
                    may_hold_unpublished_whole_batches = marked,
                    "stored the manifest of the partition"
                );
                long_term.is_some_and(|current| current != (progress, marked))
            }
            Ok(Ok(ManifestPublished::Deposed { by })) => {
                publishes.deposed_in = Some(by.view);
                publishes.marks.in_store = false;
                info!(
                    namespace_raw,
                    view,
                    stored_view = by.view,
                    "the store holds a manifest of a later view, so this replica stops \
                     publishing the manifest of the partition in its view"
                );
                false
            }
            Ok(Err(error)) => {
                // The store holds another manifest than the last base, so the
                // next publish reads it first.
                if matches!(
                    error,
                    ManifestPublishError::Store(ObjectStoreError::PreconditionFailed { .. })
                        | ManifestPublishError::OwnedByAnother { .. }
                        | ManifestPublishError::OwnerUnknown { .. }
                ) {
                    publishes.base = ManifestBase::Unread;
                }
                publishes.note_failure(now);
                warn!(
                    namespace_raw,
                    %error,
                    failures = publishes.failures,
                    "storing the manifest of the partition failed and is tried again"
                );
                false
            }
            // This view still holds the scope, so the executor dropped the
            // job unanswered, and the put may never have run.
            Err(TierJobCancelled) => {
                publishes.note_failure(now);
                false
            }
        }
    }

    /// The first moment from `now` on at which this replica may start to
    /// store the manifest of its partition that places its batches.
    #[cfg(test)]
    pub(crate) fn manifest_store_allowed_from(&self, now: IggyTimestamp) -> IggyTimestamp {
        let now = now.as_micros();
        IggyTimestamp::from(
            self.manifest_publishes
                .as_deref()
                .and_then(ManifestPublishes::next_store_at)
                .map_or(now, |next| next.max(now)),
        )
    }

    /// What the manifest this view last stored holds, `None` before its
    /// first one.
    pub(crate) fn stored_manifest_progress(&self) -> Option<ManifestProgress> {
        self.manifest_publishes_in_current_view()?.published
    }

    /// The floor of the manifest this view last stored, `None` before its
    /// first one or when it listed no segment.
    pub(crate) fn stored_manifest_floor(&self) -> Option<u64> {
        self.stored_manifest_progress()
            .and_then(|progress| progress.floor)
    }

    /// Whether the manifest this view last stored already leaves out every
    /// segment at or below this replica's trim point, so their objects can go
    /// without a reader finding a listed segment missing.
    fn manifest_covers_trim_point(&self) -> bool {
        let Some(trim_point) = self.chain_trim_point() else {
            return true;
        };
        self.stored_manifest_progress()
            .is_some_and(|published| published.trim_point >= Some(trim_point))
    }

    /// Whether this replica is the one that deletes the partition's objects
    /// and has yet to store a manifest that leaves out what its trim point
    /// retired. Its deletes wait for that manifest.
    #[must_use]
    pub fn object_deletes_await_manifest(&self) -> bool {
        self.deletes_objects() && !self.manifest_covers_trim_point()
    }

    fn manifest_publishes_in_current_view(&self) -> Option<&ManifestPublishes> {
        self.manifest_publishes.as_deref().filter(|publishes| {
            publishes.view == Some(self.consensus().view())
                && publishes.configuration_epoch == self.consensus().configuration_epoch()
        })
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;
    use futures::channel::oneshot;
    use futures::poll;
    use iggy_object_store::{
        DeleteOutcome, ListPage, ListRequest, MemoryStore, ObjectMeta, ObjectPrefix, ObjectRange,
        PutOutcome,
    };
    use std::cell::{Cell, RefCell};
    use std::ops::Range;
    use std::pin::pin;

    const KEY: &str = "iggy/streams/1/topics/2/partitions/0/4096/manifest";
    const CLUSTER: u128 = 0x0123_4567_89ab_cdef_0011_2233_4455_6677;
    /// A cluster that recovered the bucket of [`CLUSTER`], or that
    /// [`CLUSTER`] recovered.
    const OTHER_CLUSTER: u128 = 7;

    fn layout() -> KeyLayout {
        KeyLayout::new("iggy").unwrap()
    }

    /// Make `cluster_uid` the owner of the bucket.
    async fn claim(store: &impl ObjectStore, cluster_uid: u128) {
        StoreIdentity { cluster_uid }
            .replace(store, &layout())
            .await
            .unwrap();
    }

    /// The manifest of a primary of `view` of [`OTHER_CLUSTER`].
    fn other_manifest(view: u32) -> (Bytes, ManifestWriter) {
        let writer = ManifestWriter {
            cluster_uid: OTHER_CLUSTER,
            ..writer(view)
        };
        let mut manifest = PartitionManifest::decode(&manifest_of(view, 10)).unwrap();
        manifest.writer = writer;
        (Bytes::from(manifest.encode()), writer)
    }

    fn writer(view: u32) -> ManifestWriter {
        ManifestWriter {
            cluster_uid: CLUSTER,
            configuration_epoch: 0,
            view,
        }
    }

    /// The manifest of a primary of `view`, which lists nothing up to
    /// `floor`, encoded.
    fn manifest_of(view: u32, floor: u64) -> Bytes {
        Bytes::from(
            PartitionManifest {
                prefix: ObjectPrefix {
                    stream_id: 1,
                    topic_id: 2,
                    partition_id: 0,
                    created_revision: 4096,
                },
                published_at: u64::from(view) * 1_000 + floor,
                writer: writer(view),
                floor: None,
                trim_point: Some(floor),
                segments_keyed_by_both_offsets: true,
                may_hold_unpublished_whole_batches: false,
                segments: Vec::new(),
            }
            .encode(),
        )
    }

    async fn stored(store: &impl ObjectStore) -> PartitionManifest {
        let read = store.get_range(KEY, 0..u64::MAX).await.unwrap();
        PartitionManifest::decode(&read.bytes).unwrap()
    }

    async fn etag_of(store: &impl ObjectStore) -> String {
        store.head(KEY).await.unwrap().etag
    }

    /// A store in memory whose first put waits for its gate before it
    /// reaches the store, as a put does that is still on the wire, and
    /// which counts the puts and the reads it takes and loses the answer of
    /// the first `lost_answers` puts.
    #[derive(Default)]
    struct Wire {
        store: MemoryStore,
        gate: RefCell<Option<oneshot::Receiver<()>>>,
        puts: Cell<u32>,
        reads: Cell<u32>,
        lost_answers: Cell<u32>,
        /// A body that replaces the object right after the next read
        /// returns, as a put of another primary does that lands between a
        /// read and the head after it.
        replace_after_read: RefCell<Option<Bytes>>,
    }

    impl Wire {
        fn held() -> (Self, oneshot::Sender<()>) {
            let (open, gate) = oneshot::channel();
            let wire = Self {
                gate: RefCell::new(Some(gate)),
                ..Self::default()
            };
            (wire, open)
        }

        fn losing_answers(lost_answers: u32) -> Self {
            Self {
                lost_answers: Cell::new(lost_answers),
                ..Self::default()
            }
        }
    }

    impl ObjectStore for Wire {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            self.puts.set(self.puts.get() + 1);
            let gate = self.gate.borrow_mut().take();
            if let Some(gate) = gate {
                let _: Option<()> = gate.await.ok();
            }
            let stored = self.store.put(key, body, options).await;
            if stored.is_ok() && self.lost_answers.get() > 0 {
                self.lost_answers.set(self.lost_answers.get() - 1);
                return Err(ObjectStoreError::Transport("no answer".to_owned()));
            }
            stored
        }

        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> Result<ObjectRange, ObjectStoreError> {
            self.reads.set(self.reads.get() + 1);
            let read = self.store.get_range(key, range).await;
            let replacement = self.replace_after_read.borrow_mut().take();
            if let Some(body) = replacement {
                self.store
                    .put(key, PutBody::from_bytes(body), &PutOptions::default())
                    .await?;
            }
            read
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
            self.store.head(key).await
        }

        async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
            self.store.delete(keys).await
        }

        async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
            self.store.list(request).await
        }
    }

    /// The primary of view 1 read an empty object. The primary of view 2
    /// stored its manifest before the head that gives the empty object's
    /// etag, so that head gives the etag of the newer manifest. The primary
    /// of view 1 reads it again and stops instead of putting over it.
    #[compio::test]
    async fn given_an_empty_manifest_replaced_between_the_read_and_the_head_when_publishing_should_read_it_again_and_stop()
     {
        let wire = Wire::default();
        wire.store
            .put(
                KEY,
                PutBody::from_bytes(Bytes::new()),
                &PutOptions::default(),
            )
            .await
            .unwrap();
        wire.replace_after_read.replace(Some(manifest_of(2, 20)));

        let published = put_manifest(
            (&wire, &layout()),
            KEY,
            manifest_of(1, 10),
            writer(1),
            ManifestBase::Unread,
        )
        .await;

        assert_eq!(
            published.unwrap(),
            ManifestPublished::Deposed { by: writer(2) }
        );
        assert_eq!(stored(&wire).await.writer, writer(2));
        assert_eq!(wire.puts.get(), 0);
    }

    /// The deposed primary of view 1 read no manifest and sent its put. The
    /// new primary of view 2 stores its own before that put reaches the
    /// store. The late put finds a manifest where it expected none, reads
    /// it, and stops: the store keeps the newer manifest.
    #[compio::test]
    async fn given_a_deposed_primary_s_put_that_lands_after_the_new_primary_s_store_when_publishing_should_refuse_it_and_keep_the_newer_manifest()
     {
        let (wire, open) = Wire::held();
        let layout = layout();
        let mut deposed = pin!(put_manifest(
            (&wire, &layout),
            KEY,
            manifest_of(1, 10),
            writer(1),
            ManifestBase::Absent,
        ));
        assert!(poll!(deposed.as_mut()).is_pending());

        let newer = put_manifest(
            (&wire, &layout),
            KEY,
            manifest_of(2, 20),
            writer(2),
            ManifestBase::Unread,
        )
        .await;
        open.send(()).unwrap();
        let late = deposed.await;

        assert!(
            matches!(newer, Ok(ManifestPublished::Stored { .. })),
            "{newer:?}"
        );
        assert_eq!(late.unwrap(), ManifestPublished::Deposed { by: writer(2) });
        assert_eq!(stored(&wire).await.writer, writer(2));
        assert_eq!(stored(&wire).await.trim_point, Some(20));
        assert_eq!(wire.puts.get(), 2, "the deposed primary put once");
    }

    /// The new primary of view 2 read the manifest of view 1, then the put
    /// of the primary of view 1 landed over it. The new primary's put fails
    /// its condition, reads the older manifest, and puts again over it.
    #[compio::test]
    async fn given_an_older_primary_s_put_that_landed_after_the_read_when_publishing_should_put_again_over_it_and_win()
     {
        let wire = Wire::default();
        put_manifest(
            (&wire, &layout()),
            KEY,
            manifest_of(1, 10),
            writer(1),
            ManifestBase::Absent,
        )
        .await
        .unwrap();
        let read = etag_of(&wire).await;
        put_manifest(
            (&wire, &layout()),
            KEY,
            manifest_of(1, 11),
            writer(1),
            ManifestBase::Etag(read.clone()),
        )
        .await
        .unwrap();

        let published = put_manifest(
            (&wire, &layout()),
            KEY,
            manifest_of(2, 20),
            writer(2),
            ManifestBase::Etag(read),
        )
        .await;

        let etag = etag_of(&wire).await;
        assert_eq!(
            published.unwrap(),
            ManifestPublished::Stored { etag: Some(etag) }
        );
        assert_eq!(stored(&wire).await.writer, writer(2));
        assert_eq!(wire.puts.get(), 4, "one refused put, then one that won");
    }

    /// A put of this view lost its answer after the store took it, so the
    /// publish failed. The next publish of the view is conditional on the
    /// etag before that put, fails its condition, finds its own view, and
    /// takes the stored manifest over in the same publish.
    #[compio::test]
    async fn given_an_own_put_that_timed_out_but_landed_when_publishing_again_should_take_it_over_in_one_publish()
     {
        let wire = Wire::losing_answers(1);
        put_manifest(
            (&wire, &layout()),
            KEY,
            manifest_of(1, 10),
            writer(1),
            ManifestBase::Absent,
        )
        .await
        .unwrap_err();
        assert_eq!(stored(&wire).await.trim_point, Some(10));

        let published = put_manifest(
            (&wire, &layout()),
            KEY,
            manifest_of(1, 11),
            writer(1),
            ManifestBase::Absent,
        )
        .await;

        assert!(
            matches!(published, Ok(ManifestPublished::Stored { .. })),
            "{published:?}"
        );
        assert_eq!(stored(&wire).await.trim_point, Some(11));
        assert_eq!(wire.puts.get(), 3);
    }

    /// A stored manifest of a later view of another cluster lifetime, as
    /// the cluster that took the store over in an origin recovery finds the
    /// one of the cluster it retired, is replaced: views restart with a
    /// lifetime.
    #[compio::test]
    async fn given_a_manifest_of_another_cluster_lifetime_when_the_owner_publishes_should_replace_it_whatever_its_view()
     {
        let wire = Wire::default();
        claim(&wire.store, CLUSTER).await;
        let (retired, _) = other_manifest(40);
        wire.store
            .put(KEY, PutBody::from_bytes(retired), &PutOptions::default())
            .await
            .unwrap();

        let published = put_manifest(
            (&wire, &layout()),
            KEY,
            manifest_of(0, 10),
            writer(0),
            ManifestBase::Unread,
        )
        .await;

        assert!(
            matches!(published, Ok(ManifestPublished::Stored { .. })),
            "{published:?}"
        );
        assert_eq!(stored(&wire).await.writer, writer(0));
    }

    /// The retired cluster trimmed further than the successor that owns the
    /// bucket now has. The ahead check guards only against a replica of the
    /// successor's own cluster, so the successor still replaces the retired
    /// manifest and it does not stay visible to peers.
    #[compio::test]
    async fn given_a_manifest_of_another_cluster_ahead_of_the_owner_when_publishing_should_replace_it()
     {
        let wire = Wire::default();
        claim(&wire.store, CLUSTER).await;
        let mut retired = PartitionManifest::decode(&manifest_of(40, 20)).unwrap();
        retired.writer = ManifestWriter {
            cluster_uid: OTHER_CLUSTER,
            ..writer(40)
        };
        wire.store
            .put(
                KEY,
                PutBody::from_bytes(Bytes::from(retired.encode())),
                &PutOptions::default(),
            )
            .await
            .unwrap();

        let published = put_manifest(
            (&wire, &layout()),
            KEY,
            manifest_of(0, 10),
            writer(0),
            ManifestBase::Unread,
        )
        .await;

        assert!(
            matches!(published, Ok(ManifestPublished::Stored { .. })),
            "{published:?}"
        );
        assert_eq!(stored(&wire).await.writer, writer(0));
    }

    /// The other cluster recovered the bucket and stored its first manifest
    /// before a put of the retired cluster, which still runs, reaches the
    /// store.
    #[compio::test]
    async fn given_a_store_that_another_cluster_took_over_when_a_retired_primary_s_put_lands_late_should_keep_the_owner_s_manifest()
     {
        let (wire, open) = Wire::held();
        let layout = layout();
        let mut retired = pin!(put_manifest(
            (&wire, &layout),
            KEY,
            manifest_of(3, 10),
            writer(3),
            ManifestBase::Absent,
        ));
        assert!(poll!(retired.as_mut()).is_pending());
        claim(&wire.store, OTHER_CLUSTER).await;
        let (manifest, owner) = other_manifest(0);
        put_manifest((&wire, &layout), KEY, manifest, owner, ManifestBase::Unread)
            .await
            .unwrap();

        open.send(()).unwrap();
        let late = retired.await;

        assert!(
            matches!(
                late,
                Err(ManifestPublishError::OwnedByAnother {
                    owner: OTHER_CLUSTER
                })
            ),
            "{late:?}"
        );
        assert_eq!(stored(&wire).await.writer, owner);
        assert_eq!(wire.puts.get(), 2, "the retired primary put once");
    }

    #[compio::test]
    async fn given_a_manifest_of_another_cluster_and_no_readable_identity_when_publishing_should_leave_it()
     {
        for identity in [None, Some(Bytes::from_static(b"other bytes"))] {
            let wire = Wire::default();
            let (manifest, other) = other_manifest(0);
            let mut objects = vec![(KEY.to_owned(), manifest)];
            objects.extend(identity.map(|bytes| (layout().identity_key(), bytes)));
            for (key, bytes) in objects {
                wire.store
                    .put(&key, PutBody::from_bytes(bytes), &PutOptions::default())
                    .await
                    .unwrap();
            }

            let published = put_manifest(
                (&wire, &layout()),
                KEY,
                manifest_of(3, 10),
                writer(3),
                ManifestBase::Unread,
            )
            .await;

            assert!(
                matches!(
                    published,
                    Err(ManifestPublishError::OwnerUnknown {
                        found: OTHER_CLUSTER
                    })
                ),
                "{published:?}"
            );
            assert_eq!(stored(&wire).await.writer, other);
            assert_eq!(wire.puts.get(), 0);
        }
    }

    /// The store identity object is read only for a manifest of another
    /// cluster. A manifest of a build that stored no writer is replaced as
    /// one of an earlier view is.
    #[compio::test]
    async fn given_no_manifest_of_another_cluster_when_publishing_should_not_read_the_identity() {
        let mut without_writer = PartitionManifest::decode(&manifest_of(0, 9)).unwrap();
        without_writer.writer = ManifestWriter::default();
        for held in [
            None,
            Some(manifest_of(1, 9)),
            Some(Bytes::from(without_writer.encode())),
        ] {
            let wire = Wire::default();
            if let Some(held) = held {
                wire.store
                    .put(KEY, PutBody::from_bytes(held), &PutOptions::default())
                    .await
                    .unwrap();
            }

            let published = put_manifest(
                (&wire, &layout()),
                KEY,
                manifest_of(2, 10),
                writer(2),
                ManifestBase::Unread,
            )
            .await
            .unwrap();
            assert_eq!(stored(&wire.store).await.writer, writer(2));
            assert_eq!(wire.reads.get(), 1, "the stored manifest");

            let ManifestPublished::Stored { etag: Some(etag) } = published else {
                panic!("stored under an etag: {published:?}");
            };
            put_manifest(
                (&wire, &layout()),
                KEY,
                manifest_of(2, 11),
                writer(2),
                ManifestBase::Etag(etag),
            )
            .await
            .unwrap();
            assert_eq!(wire.reads.get(), 1, "a put over a known etag reads nothing");
        }
    }

    /// Another writer lands before every put: the publish gives up after
    /// [`MANIFEST_PUT_ATTEMPTS`] puts and fails, so the backoff of a failed
    /// publish applies.
    #[compio::test]
    async fn given_a_writer_that_lands_before_every_put_when_publishing_should_fail_after_the_last_attempt()
     {
        struct Raced(Wire);

        impl ObjectStore for Raced {
            async fn put(
                &self,
                key: &str,
                body: PutBody,
                options: &PutOptions,
            ) -> Result<PutOutcome, ObjectStoreError> {
                let floor = u64::from(self.0.puts.get());
                self.0
                    .store
                    .put(
                        key,
                        PutBody::from_bytes(manifest_of(1, floor)),
                        &PutOptions::default(),
                    )
                    .await?;
                self.0.put(key, body, options).await
            }

            async fn get_range(
                &self,
                key: &str,
                range: Range<u64>,
            ) -> Result<ObjectRange, ObjectStoreError> {
                self.0.get_range(key, range).await
            }

            async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
                self.0.head(key).await
            }

            async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
                self.0.delete(keys).await
            }

            async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
                self.0.list(request).await
            }
        }
        let raced = Raced(Wire::default());

        let published = put_manifest(
            (&raced, &layout()),
            KEY,
            manifest_of(2, 20),
            writer(2),
            ManifestBase::Unread,
        )
        .await;

        assert!(
            matches!(
                published,
                Err(ManifestPublishError::Store(
                    ObjectStoreError::PreconditionFailed { .. }
                ))
            ),
            "{published:?}"
        );
        assert_eq!(raced.0.puts.get(), MANIFEST_PUT_ATTEMPTS);
        assert_eq!(stored(&raced.0).await.writer, writer(1));
    }

    const fn progress(
        floor: Option<u64>,
        trim_point: Option<u64>,
        segments: usize,
    ) -> ManifestProgress {
        ManifestProgress::new(floor, trim_point, segments)
    }

    #[test]
    fn given_the_states_of_one_history_when_ordering_their_progress_should_put_each_after_the_one_before()
     {
        // Two publishes, a replace of both segments, two more publishes, a
        // trim of the first segment and a replace of the two that are left.
        let history = [
            progress(None, None, 0),
            progress(Some(9), None, 1),
            progress(Some(19), None, 2),
            progress(Some(19), None, 1),
            progress(Some(29), None, 2),
            progress(Some(39), None, 3),
            progress(Some(39), Some(19), 2),
            progress(Some(39), Some(19), 1),
        ];

        for (earlier, later) in history.iter().zip(&history[1..]) {
            assert!(earlier < later, "{earlier:?} is before {later:?}");
        }
        assert!(history.is_sorted());
    }

    #[test]
    fn given_a_shorter_list_at_a_lower_floor_when_ordering_progress_should_take_the_higher_floor_as_later()
     {
        assert!(progress(Some(9), Some(4), 1) < progress(Some(19), None, 5));
        assert!(progress(Some(19), None, 1) < progress(Some(19), Some(4), 5));
    }
}
