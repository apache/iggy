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

//! Deletes of fresh objects that no placed batch names any more.
//!
//! A fresh object holds the messages of batches from many partitions. A
//! partition needs it for as long as it holds a placed batch above its
//! long-term floor that names it: the rewrite into long-term segments reads
//! the object for those batches, and so does a poll. Below the floor the
//! long-term segment holds the messages, and nothing reads the object for
//! them again. An object whose sends never committed is named by no batch at
//! all.
//!
//! So an object can go once no partition names it above its floor. Only the
//! replica that wrote the object decides that, from what its own partitions
//! hold. It led every partition whose send it put into the object, so it
//! holds each of them, and the floor it reads is committed. A replica that
//! is behind reads a lower floor and keeps the object for longer.
//!
//! After a move the former holder checks the current configuration's manifest.
//! The first committed frontier in that view bounds every placement before the move.
//! Once the manifest covers that frontier and every proof, a new grace period starts.
//! A missing bound or an unreadable manifest keeps the affected batches.
//!
//! A replica stops holding a partition it led without a delete of it: its
//! copy is fenced and rebuilt after it diverged or its files were damaged,
//! and a state transfer replaces what the copy holds. The group still holds
//! the placed batches then, and the copy that comes back reads them again.
//! A copy that restarted after it lost writes is in normal status before it
//! repaired the committed ops it lost, and so is a copy that waits for the
//! next attempt of a state transfer, one that took the view of its group
//! before its journal proved the log of that view, and a learner, which
//! copies its group without a vote. Until a copy holds its group's batches
//! again, the replica cannot tell which objects it needs, and it deletes
//! none.
//!
//! An object that nothing names waits out a grace period before it is
//! deleted. A poll that planned a read of it before the floor passed it
//! ends in that time. Nothing bounds how long a repair takes, so the grace
//! does not stand in for one.
//!
//! An object can also hold the proof rows of batches that other objects
//! hold, and a reader of the store alone needs a row for as long as no
//! long-term segment holds its batch. So before an object that is due goes,
//! the delete reads its index, and keeps the object while one of its rows
//! is of a batch above the long-term floor of its partition on this replica.
//! A store that fails the read, for a moment or for good, keeps the object
//! too: it may refuse a read and still take a delete. So does an index that
//! is damaged, its magic included. The placement of a batch leads to its
//! messages without the index, and a partition that moved to other replicas
//! can still name one of the object's batches. An object of the format
//! before, which has no index, goes only while no such partition is left. A
//! kept object is due again at the next sweep, which reads it again.
//!
//! The floor this replica committed is not the one a reader of the store
//! alone starts from: an origin recovery starts at the floor of the stored
//! manifest, which only the primary stores and which lags the commit. A
//! long-term segment that no stored manifest lists holds nothing for such
//! a recovery. So the delete also keeps an object while the stored manifest
//! of a partition with a row in it does not list every batch the row holds
//! or proves. A row of batches carries no offsets, but every batch of it
//! that committed is at or below the floor of its partition when a sweep
//! first found the object unnamed, and so below the floor of any later
//! sweep. A batch that commits later is no exception: a copy that holds
//! its placed batches holds every op of its view's log in its journal,
//! committed or not, and names the objects of those ops. The delete checks
//! such a row against the floor of an earlier sweep, which the stored
//! manifest has long reached under a steady stream of writes, and a row of
//! proofs against the last batch it proves.

use std::collections::btree_map::Entry;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use consensus::Consensus;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::IggyTimestamp;
use iggy_object_store::{
    ErrorClass, FreshIndex, FreshObjectError, FreshObjectId, FreshProofRow, KeyLayout, ListRequest,
    ObjectPrefix, ObjectStore, ObjectStoreError, TierExecutor, TierJobCancelled, TierJobClass,
    TierJobRequest, TierScopeToken, is_fresh_object,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::sharding::IggyNamespace;
use tracing::warn;

use crate::chain_rebuild::{ManifestRead, read_manifest, read_manifest_with_etag};
use crate::manifest_publish::PRIOR_CONFIGURATION_END;
use crate::object_delete::delete_objects;
use crate::placed_read::PlacedReadPlan;
use crate::{IggyPartition, IggyPartitions, object_prefix};

/// How long a fresh object that no placed batch names stays in the store.
pub const FRESH_OBJECT_GRACE: Duration = Duration::from_mins(10);

/// Keys of fresh objects that the listings of one sweep take together. Each
/// scope gets an equal share, and the next sweep goes on where a scope
/// stopped.
pub const FRESH_OBJECTS_PER_SWEEP: usize = 65_536;

/// Fresh objects one delete job takes. A sweep with more to delete runs one
/// job after another.
pub const FRESH_DELETES_PER_BATCH: usize = 4096;

/// Bytes of an object that the delete reads first for its index. An index
/// that is longer takes one more read, of the length its header names.
const INDEX_READ_BYTES: u64 = 16 * 1024;

/// A part of a replica's fresh objects that a sweep lists on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum FreshListScope {
    /// The objects one shard wrote.
    Shard(u16),
    /// The objects of every shard. It reaches the objects of a shard that
    /// this node no longer runs, which no [`Self::Shard`] lists.
    Replica,
}

/// Where the listing of a scope stopped.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreshListCursor {
    /// What the store gave for the page that follows.
    pub continuation: String,
    /// The last object the listing reached, `None` when it reached none.
    pub after: Option<u128>,
}

/// One scope for a sweep to list.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreshListRequest {
    /// The scope to list.
    pub scope: FreshListScope,
    /// Where the last sweep stopped, `None` to list from the first key.
    pub resume: Option<FreshListCursor>,
    /// The most keys to take.
    pub keys: usize,
}

/// How the listing of a scope ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FreshListEnd {
    /// It reached the last key of the scope.
    Complete,
    /// It took its share of keys. Holds what the store gave for the page
    /// that follows.
    Truncated(String),
    /// The store failed a page.
    Failed,
}

/// The objects of one scope that a listing found.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FreshListedScope {
    /// The scope listed.
    pub scope: FreshListScope,
    /// The object the listing went on after, `None` when it started at the
    /// first key.
    pub from: Option<u128>,
    /// The ids of the objects, in the order of their keys: by the shard
    /// that wrote them, then ascending.
    pub objects: Vec<u128>,
    /// How the listing of the scope ended.
    pub end: FreshListEnd,
}

impl FreshListedScope {
    /// Whether the listing went past where the key of `id` sorts, so that it
    /// holds the object if the store does.
    fn covers(&self, id: u128) -> bool {
        if let FreshListScope::Shard(shard) = self.scope
            && FreshObjectId::from_raw(id).shard() != shard
        {
            return false;
        }
        let key = key_order(id);
        if self.from.is_some_and(|from| key <= key_order(from)) {
            return false;
        }
        self.end == FreshListEnd::Complete
            || self
                .objects
                .last()
                .is_some_and(|last| key <= key_order(*last))
    }
}

/// The fresh objects of one replica that a sweep listed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FreshListing {
    /// What the listing of each scope found.
    pub scopes: Vec<FreshListedScope>,
    /// Bytes the listed objects hold together.
    pub bytes: u64,
    /// When the oldest of them was stored.
    pub oldest: Option<SystemTime>,
}

impl FreshListing {
    /// The ids of the listed objects, each once.
    #[must_use]
    pub fn objects(&self) -> BTreeSet<u128> {
        self.scopes
            .iter()
            .flat_map(|scope| scope.objects.iter().copied())
            .collect()
    }

    /// Scopes whose listing did not reach their last key.
    #[must_use]
    pub fn truncated(&self) -> usize {
        self.scopes
            .iter()
            .filter(|scope| scope.end != FreshListEnd::Complete)
            .count()
    }

    /// How long before `now` the oldest listed object was stored. Zero
    /// without objects, and for an object stored after `now`.
    #[must_use]
    pub fn oldest_age(&self, now: IggyTimestamp) -> Duration {
        // A store can date an object before the Unix epoch, as a file's
        // modification time can be, so the times are compared as they are.
        self.oldest
            .and_then(|oldest| SystemTime::from(now).duration_since(oldest).ok())
            .unwrap_or_default()
    }
}

/// What a listing ended as: what it found, or a cancellation before it
/// finished.
pub type FreshListOutcome = Result<FreshListing, TierJobCancelled>;

/// The objects a delete left in the store.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FreshDeleted {
    /// Those the store failed to delete.
    pub failed: Vec<u128>,
    /// Those kept for their proof rows, for a partition held elsewhere or for
    /// a stored manifest behind the floor, or whose index or manifest could
    /// not be read.
    pub kept: Vec<u128>,
    /// Remote rows first confirmed below their published floor in this job.
    pub covered: Vec<u128>,
    /// Those kept because the store refused the read of their index for
    /// good or their index is damaged, and those of the format before while
    /// remote partitions exist.
    pub unreadable: Vec<u128>,
}

/// What a delete ended as, or a cancellation before it finished.
pub type FreshDeleteOutcome = Result<FreshDeleted, TierJobCancelled>;

/// The long-term floor of each placing partition of a replica, by its
/// namespace and its incarnation, as a sweep found them.
///
/// A former holder uses the current configuration's published manifest.
/// A batch's predicted offset cannot prove where the batch committed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProofFloors {
    local: BTreeMap<(u64, u64), Option<u64>>,
    remote: BTreeMap<(u64, u64), u64>,
    covered: BTreeSet<u128>,
    /// The floors of an earlier sweep that ran once every object the delete
    /// is for was unnamed, `None` to check their batches against `local`.
    unnamed_by: Option<Arc<FloorMap>>,
}

/// Long-term floors by the namespace and the incarnation of a partition.
type FloorMap = BTreeMap<(u64, u64), Option<u64>>;

impl ProofFloors {
    /// The partition of `namespace` and `created_revision` has its long-term
    /// floor at `floor`, `None` before its first long-term segment.
    pub fn insert(&mut self, namespace: IggyNamespace, created_revision: u64, floor: Option<u64>) {
        let _: Option<Option<u64>> = self
            .local
            .insert((namespace.inner(), created_revision), floor);
    }

    /// Keep a remote partition until its holders publish evidence for its current epoch.
    pub fn retain_remote(&mut self, namespace: IggyNamespace, created_revision: u64, epoch: u64) {
        let _: Option<u64> = self
            .remote
            .insert((namespace.inner(), created_revision), epoch);
    }

    /// Take the floors `other` found as well.
    pub fn extend(&mut self, other: Self) {
        self.local.extend(other.local);
        self.remote.extend(other.remote);
    }

    /// Whether it holds no floor and no partition that
    /// [`Self::retain_remote`] kept.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.local.is_empty() && self.remote.is_empty()
    }

    /// Whether any local partition row in `index` still needs the object.
    #[must_use]
    fn needs_local(&self, index: &FreshIndex) -> bool {
        index.directory().iter().any(|row| {
            let partition = (row.namespace, row.created_revision);
            self.local.get(&partition).is_some_and(|floor| {
                let held_below = floor.map_or(0, |floor| floor.saturating_add(1));
                index
                    .proofs_of(row)
                    .iter()
                    .any(|proof| proof.end_offset().is_none_or(|end| end > held_below))
            })
        })
    }

    /// The partitions with a row in `index` that have a long-term floor
    /// here, each with the lowest floor a stored manifest must have to list
    /// every batch of the row that committed and every batch it proves.
    /// For an object that [`Self::needs_local`] does not keep. A row of neither
    /// needs none.
    fn stored_floors_needed<'a>(
        &'a self,
        index: &'a FreshIndex,
    ) -> impl Iterator<Item = ((u64, u64), u64)> + 'a {
        index.directory().iter().filter_map(|row| {
            let partition = (row.namespace, row.created_revision);
            let committed = (*self.local.get(&partition)?)?;
            let batches = (row.batch_count > 0).then(|| {
                self.unnamed_by
                    .as_ref()
                    .and_then(|floors| *floors.get(&partition)?)
                    .map_or(committed, |floor| floor.min(committed))
            });
            let proofs = index
                .proofs_of(row)
                .iter()
                .filter_map(FreshProofRow::end_offset)
                .max()
                .map(|end| end.saturating_sub(1));
            Some((partition, batches.max(proofs)?))
        })
    }
}

#[derive(Debug, Clone, Copy)]
struct RemoteFloor {
    cluster_uid: u128,
    end: u64,
    prior_end: Option<u64>,
}

#[derive(Debug)]
enum Retention {
    Keep,
    Unreadable,
    StartGrace,
    Delete,
}

/// Lists and deletes the fresh objects of a replica, behind a pointer, so
/// the shard does not carry the executor's type.
pub trait FreshObjectSweeper {
    /// List the fresh objects that `replica` wrote, scope by scope as
    /// `requests` say.
    fn list(
        &self,
        replica: u8,
        requests: Vec<FreshListRequest>,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshListOutcome>;

    /// Delete the fresh objects `objects`, but those whose proof rows
    /// `floors` still needs, and those of a partition whose stored manifest
    /// does not list every batch they hold or prove, by `floors`.
    fn delete(
        &self,
        objects: Vec<u128>,
        floors: Rc<ProofFloors>,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshDeleteOutcome>;
}

/// Sweeps through a tier executor. A listing goes in its housekeeping class
/// and a delete in its delete class, so neither takes a slot from an upload
/// or a read.
pub struct ExecutorFreshSweeper<E> {
    executor: E,
    layout: KeyLayout,
}

impl<E> ExecutorFreshSweeper<E> {
    /// Jobs that go through `executor`, with the object keys of `layout`.
    #[must_use]
    pub const fn new(executor: E, layout: KeyLayout) -> Self {
        Self { executor, layout }
    }

    /// The executor the jobs go through.
    #[cfg(any(test, feature = "simulator"))]
    #[must_use]
    pub const fn executor(&self) -> &E {
        &self.executor
    }
}

impl<E: TierExecutor> FreshObjectSweeper for ExecutorFreshSweeper<E> {
    fn list(
        &self,
        replica: u8,
        requests: Vec<FreshListRequest>,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshListOutcome> {
        let layout = self.layout.clone();
        self.executor
            .submit(
                TierJobRequest::new(TierJobClass::Housekeeping, scope),
                move |store| async move {
                    list_fresh_objects(&*store, &layout, replica, &requests).await
                },
            )
            .boxed_local()
    }

    fn delete(
        &self,
        objects: Vec<u128>,
        floors: Rc<ProofFloors>,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshDeleteOutcome> {
        let layout = self.layout.clone();
        self.executor
            .submit(
                TierJobRequest::new(TierJobClass::Delete, scope),
                move |store| async move {
                    let mut kept = Vec::new();
                    let mut covered = Vec::new();
                    let mut unreadable = Vec::new();
                    let mut keys = Vec::with_capacity(objects.len());
                    let mut unread = 0_usize;
                    let mut first_failure: Option<Unread> = None;
                    let mut manifests = ManifestFloors::default();
                    for id in objects {
                        match retention(&*store, &layout, id, &floors, &mut manifests).await {
                            Ok(Retention::Delete) => keys.push(layout.fresh_key(id)),
                            Ok(Retention::StartGrace) => {
                                kept.push(id);
                                covered.push(id);
                            }
                            Ok(Retention::Unreadable) => {
                                kept.push(id);
                                unreadable.push(id);
                            }
                            Ok(Retention::Keep) => kept.push(id),
                            Err(unread_by) => {
                                kept.push(id);
                                unread += 1;
                                let _: &mut Unread = first_failure.get_or_insert(unread_by);
                            }
                        }
                    }
                    if let Some(error) = first_failure {
                        warn!(
                            %error,
                            objects = unread,
                            "a read that the delete of due fresh objects needs failed; they \
                             stay until a later sweep reads them"
                        );
                    }
                    let failed = delete_objects(&*store, &keys)
                        .await
                        .iter()
                        .filter_map(|key| layout.parse_fresh_key(key))
                        .collect();
                    FreshDeleted {
                        failed,
                        kept,
                        covered,
                        unreadable,
                    }
                },
            )
            .boxed_local()
    }
}

/// The floor of the manifest a delete job read for a partition.
#[derive(Debug, Clone, Copy)]
enum StoredFloor {
    Read(Option<u64>),
    /// The store failed the read.
    Unread,
}

/// What a delete job read of the manifests of the partitions its objects
/// have rows of, so it reads each once.
#[derive(Default)]
struct ManifestFloors {
    /// The stored floors of partitions of this replica.
    stored: BTreeMap<(u64, u64), StoredFloor>,
    /// What the manifests of the current configurations of partitions held
    /// elsewhere cover, `None` for one that covers nothing yet.
    remote: BTreeMap<(u64, u64), Option<RemoteFloor>>,
}

/// Why the delete could not decide on an object for now, which it keeps.
#[derive(Debug, thiserror::Error)]
enum Unread {
    /// A read of the store failed: of the index for a moment, or of the
    /// manifest of one of the object's partitions.
    #[error(transparent)]
    Failed(ObjectStoreError),
    /// The read of the manifest of one of its partitions failed for an
    /// earlier object of the job.
    #[error("the manifest of one of its partitions was not read")]
    ManifestFailedBefore,
}

/// What an object that was read starts with.
enum ObjectStart {
    Index(FreshIndex),
    /// The magic of the fresh objects of the format before, which have no
    /// index.
    OtherFormat,
    /// The index is damaged, its magic included.
    Damaged,
    /// The object is gone or empty.
    Nothing,
}

/// What the delete does with the fresh object `id`, from a read of its
/// index. It keeps the object for a proof row that `floors` needs, for a row
/// of a partition whose stored manifest does not list every batch the row
/// holds or proves, and for a row of a partition held elsewhere until the
/// manifest of its current configuration covers the row. `manifests` holds
/// what the job read of each manifest, so each is read once.
///
/// An object whose index the store refuses for good, or whose index is
/// damaged, is unreadable and stays: a store that refuses a read may still
/// take a delete, and the placement of a batch leads to its messages without
/// the index. An object of the format before has no index to say whose
/// batches it holds, so it is unreadable while `floors` has a partition held
/// elsewhere, which may name one of them. Any other magic is a damaged index.
/// An object that is gone or empty goes.
///
/// # Errors
/// A transient error of the store on the index, and any error on the stored
/// manifest of a partition of this replica, after which the object is kept
/// until a later sweep reads it. A manifest whose read failed keeps the
/// objects of its partition for the rest of the job without another read,
/// each for that failure.
async fn retention<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    id: u128,
    floors: &ProofFloors,
    manifests: &mut ManifestFloors,
) -> Result<Retention, Unread> {
    if floors.is_empty() {
        return Ok(Retention::Delete);
    }
    let index = match read_index(store, layout, id).await {
        Ok(ObjectStart::Index(index)) => index,
        Ok(ObjectStart::Nothing) => return Ok(Retention::Delete),
        Ok(ObjectStart::OtherFormat) if floors.remote.is_empty() => return Ok(Retention::Delete),
        Err(error) if error.class() == ErrorClass::Transient => return Err(Unread::Failed(error)),
        Ok(ObjectStart::OtherFormat | ObjectStart::Damaged) | Err(_) => {
            return Ok(Retention::Unreadable);
        }
    };
    if floors.needs_local(&index) {
        return Ok(Retention::Keep);
    }
    for (partition, needed) in floors.stored_floors_needed(&index) {
        let stored = match manifests.stored.get(&partition) {
            Some(StoredFloor::Read(stored)) => *stored,
            Some(StoredFloor::Unread) => return Err(Unread::ManifestFailedBefore),
            None => {
                let (namespace, created_revision) = partition;
                let prefix = object_prefix(IggyNamespace::from_raw(namespace), created_revision);
                let read = stored_manifest_floor(store, layout, &prefix).await;
                let _: Option<StoredFloor> = manifests.stored.insert(
                    partition,
                    read.as_ref()
                        .map_or(StoredFloor::Unread, |stored| StoredFloor::Read(*stored)),
                );
                read.map_err(Unread::Failed)?
            }
        };
        if stored < Some(needed) {
            return Ok(Retention::Keep);
        }
    }
    let mut remote = false;
    for row in index.directory() {
        let partition = (row.namespace, row.created_revision);
        let Some(&epoch) = floors.remote.get(&partition) else {
            continue;
        };
        remote = true;
        let floor = match manifests.remote.entry(partition) {
            Entry::Occupied(entry) => *entry.get(),
            Entry::Vacant(entry) => {
                let found = read_remote_manifest_floor(store, layout, partition, epoch).await;
                *entry.insert(found)
            }
        };
        let Some(floor) = floor else {
            return Ok(Retention::Keep);
        };
        if floor.cluster_uid != index.header().cluster_uid
            || (row.batch_count != 0 && floor.prior_end.is_none_or(|end| end > floor.end))
            || index
                .proofs_of(row)
                .iter()
                .any(|proof| proof.end_offset().is_none_or(|end| end > floor.end))
        {
            return Ok(Retention::Keep);
        }
    }
    if remote && !floors.covered.contains(&id) {
        return Ok(Retention::StartGrace);
    }
    Ok(Retention::Delete)
}

/// The index of the fresh object `id`, or what it starts with instead.
///
/// # Errors
/// An error of the store other than an object that is gone or empty.
async fn read_index<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    id: u128,
) -> Result<ObjectStart, ObjectStoreError> {
    let key = layout.fresh_key(id);
    let mut read = INDEX_READ_BYTES;
    loop {
        let prefix = match store.get_range(&key, 0..read).await {
            Ok(range) => range.bytes,
            Err(ObjectStoreError::NotFound { .. } | ObjectStoreError::InvalidRange { .. }) => {
                return Ok(ObjectStart::Nothing);
            }
            Err(error) => return Err(error),
        };
        match FreshIndex::decode(&prefix, FreshObjectId::from_raw(id)) {
            Ok(index) => return Ok(ObjectStart::Index(index)),
            // Read again once, for the length the header names, unless the
            // object ends before it.
            Err(FreshObjectError::Incomplete { have, need }) if have == read && need > read => {
                read = need;
            }
            // Only the fresh objects of the format before carry another
            // magic. Any other one is damaged.
            Err(FreshObjectError::UnknownMagic(magic)) if is_fresh_object(&magic) => {
                return Ok(ObjectStart::OtherFormat);
            }
            Err(_) => return Ok(ObjectStart::Damaged),
        }
    }
}

async fn read_remote_manifest_floor<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    (namespace, revision): (u64, u64),
    epoch: u64,
) -> Option<RemoteFloor> {
    let prefix = crate::object_prefix(IggyNamespace::from_raw(namespace), revision);
    let (ManifestRead::Read(manifest), etag) =
        read_manifest_with_etag(store, layout, &prefix).await.ok()?
    else {
        return None;
    };
    if manifest.prefix != prefix
        || manifest.writer.configuration_epoch != epoch
        || (!manifest.segments.is_empty() && !manifest.segments_keyed_by_both_offsets)
    {
        return None;
    }
    let end = match manifest.floor {
        Some(floor) => floor.checked_add(1)?,
        None if manifest.segments.is_empty() => 0,
        None => return None,
    };
    // The metadata and the decoded bytes must belong to the same conditional put.
    let head = store.head(&layout.manifest_key(&prefix)).await.ok()?;
    if head.etag != etag {
        return None;
    }
    Some(RemoteFloor {
        cluster_uid: manifest.writer.cluster_uid,
        end,
        prior_end: head
            .metadata
            .get(PRIOR_CONFIGURATION_END)
            .and_then(|value| value.parse().ok()),
    })
}

/// The floor of the manifest stored under `prefix`. `None` without one, for
/// one that lists no segment, for one this build does not decode, and for
/// one that an origin recovery refuses: of another prefix, or with segments
/// keyed by their first offset alone. None of them lists a segment a
/// recovery from the store would read.
///
/// # Errors
/// An error of the store other than a missing or empty manifest.
async fn stored_manifest_floor<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    prefix: &ObjectPrefix,
) -> Result<Option<u64>, ObjectStoreError> {
    Ok(match read_manifest(store, layout, prefix).await? {
        ManifestRead::Read(manifest)
            if manifest.prefix == *prefix
                && (manifest.segments.is_empty() || manifest.segments_keyed_by_both_offsets) =>
        {
            manifest.floor
        }
        ManifestRead::Read(_)
        | ManifestRead::Absent
        | ManifestRead::TooLarge { .. }
        | ManifestRead::Undecodable(_) => None,
    })
}

/// List the fresh objects under `layout` that `replica` wrote, scope by
/// scope as `requests` say.
///
/// A key that names no fresh object of the replica is skipped: this build
/// did not write it and does not delete it. A scope whose page the store
/// fails ends there, and the other scopes are still listed.
pub async fn list_fresh_objects<S: ObjectStore>(
    store: &S,
    layout: &KeyLayout,
    replica: u8,
    requests: &[FreshListRequest],
) -> FreshListing {
    let mut listing = FreshListing::default();
    let mut counted = BTreeSet::new();
    for request in requests {
        let prefix = match request.scope {
            FreshListScope::Shard(shard) => layout.fresh_shard_prefix(replica, shard),
            FreshListScope::Replica => layout.fresh_replica_prefix(replica),
        };
        let (mut continuation, from) = request.resume.clone().map_or((None, None), |cursor| {
            (Some(cursor.continuation), cursor.after)
        });
        let mut objects = Vec::new();
        let mut keys_left = request.keys.max(1);
        let end = loop {
            // A page never holds more keys than are left, so the listing
            // stops at the end of a page, where the store says how to go on.
            let page = ListRequest::new(&prefix).with_max_keys(keys_left);
            let page = continuation
                .as_deref()
                .map_or(page, |continuation| page.after(continuation));
            let page = match store.list(&page).await {
                Ok(page) => page,
                Err(error) => {
                    warn!(%error, scope = ?request.scope, "listing fresh objects failed");
                    break FreshListEnd::Failed;
                }
            };
            keys_left = keys_left.saturating_sub(page.objects.len().max(1));
            for object in page.objects {
                let Some(id) = layout.parse_fresh_key(&object.key) else {
                    continue;
                };
                if FreshObjectId::from_raw(id).replica() != replica {
                    continue;
                }
                objects.push(id);
                if counted.insert(id) {
                    listing.bytes = listing.bytes.saturating_add(object.size);
                    listing.oldest = Some(listing.oldest.map_or(object.last_modified, |oldest| {
                        oldest.min(object.last_modified)
                    }));
                }
            }
            match page.next {
                None => break FreshListEnd::Complete,
                Some(next) if keys_left == 0 => break FreshListEnd::Truncated(next),
                Some(next) => continuation = Some(next),
            }
        };
        listing.scopes.push(FreshListedScope {
            scope: request.scope,
            from,
            objects,
            end,
        });
    }
    listing
}

/// What [`FreshSweep::settle`] found.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FreshSettled {
    /// The objects to delete now, oldest first.
    pub due: Vec<u128>,
    /// Objects this sweep first found unnamed.
    pub found_unnamed: usize,
}

/// Floors of earlier sweeps that a sweep keeps, each a quarter of the grace
/// after the one before, so the oldest is about a grace old.
const FLOOR_HISTORY_MAX: usize = 5;

/// What the sweeps of a replica keep between them.
///
/// The fresh objects that nothing names, each with when a sweep first found
/// it so, where the listing of each scope stopped, and the floors of a few
/// earlier sweeps. A sweep lists only a part of a scope that holds more keys
/// than its share. The objects of the other parts stay here as they were,
/// and their grace period runs on.
#[derive(Debug, Default)]
pub struct FreshSweep {
    unnamed: BTreeMap<u128, Unnamed>,
    covered: BTreeSet<u128>,
    unreadable_warned: BTreeSet<u128>,
    cursors: BTreeMap<FreshListScope, FreshListCursor>,
    /// Sweeps taken in so far.
    settled: u64,
    /// Oldest first, told apart by the number of their sweep.
    floor_history: VecDeque<SweptFloors>,
}

/// An object that nothing names.
#[derive(Debug, Clone, Copy)]
struct Unnamed {
    /// The monotonic time its grace period started at: when the first sweep
    /// that found it unnamed ran, or when its remote rows were first
    /// covered.
    since: u64,
    /// The number of the first sweep that found it unnamed.
    found_by: u64,
}

/// The long-term floors one sweep found.
#[derive(Debug)]
struct SweptFloors {
    sweep: u64,
    /// The monotonic time of the sweep.
    at: u64,
    floors: Arc<FloorMap>,
}

impl FreshSweep {
    /// What the next sweep lists on a node of `shards` shards: every shard
    /// and the replica as a whole, each from where its last listing stopped
    /// and with an equal share of `keys`. So a shard with few objects is
    /// listed to its end however many another one holds.
    #[must_use]
    pub fn plan(&self, shards: u16, keys: usize) -> Vec<FreshListRequest> {
        let share = (keys / (usize::from(shards) + 1)).max(1);
        (0..shards)
            .map(FreshListScope::Shard)
            .chain([FreshListScope::Replica])
            .map(|scope| FreshListRequest {
                scope,
                resume: self.cursors.get(&scope).cloned(),
                keys: share,
            })
            .collect()
    }

    /// Take in one sweep: `listing` is what it listed, and `in_use` every
    /// object that a placed batch of this replica names above its
    /// partition's long-term floor or that a send still waits on, read after
    /// the listing ended.
    ///
    /// An object is deleted once every sweep since one first listed it
    /// found it unnamed for `grace`, whether those sweeps listed it again or
    /// not. One that a sweep finds named again starts over.
    ///
    /// `floors` are the long-term floors the sweep found. It takes the
    /// floors of the oldest earlier sweep that ran once every due object
    /// was unnamed, which the delete checks the batches of those objects
    /// against.
    pub fn settle(
        &mut self,
        listing: &FreshListing,
        in_use: &BTreeSet<u128>,
        floors: &mut ProofFloors,
        monotonic_now: u64,
        grace: Duration,
    ) -> FreshSettled {
        self.settled += 1;
        for listed in &listing.scopes {
            match &listed.end {
                FreshListEnd::Truncated(continuation) => {
                    let _: Option<FreshListCursor> = self.cursors.insert(
                        listed.scope,
                        FreshListCursor {
                            continuation: continuation.clone(),
                            after: listed.objects.last().copied().or(listed.from),
                        },
                    );
                }
                // A scope that failed starts over: what the store gave for
                // its next page may be what it refuses.
                FreshListEnd::Complete | FreshListEnd::Failed => {
                    let _: Option<FreshListCursor> = self.cursors.remove(&listed.scope);
                }
            }
        }
        let objects = listing.objects();
        // An object that left the store has nothing left to delete. A
        // listing says so only about the keys it went past.
        let scopes: BTreeMap<_, _> = listing
            .scopes
            .iter()
            .map(|listed| (listed.scope, listed))
            .collect();
        self.unnamed.retain(|id, _| {
            if in_use.contains(id) {
                return false;
            }
            let shard = FreshListScope::Shard(FreshObjectId::from_raw(*id).shard());
            objects.contains(id)
                || ![shard, FreshListScope::Replica]
                    .iter()
                    .filter_map(|scope| scopes.get(scope))
                    .any(|listed| listed.covers(*id))
        });
        self.covered.retain(|id| self.unnamed.contains_key(id));
        self.unreadable_warned
            .retain(|id| self.unnamed.contains_key(id));
        let mut found_unnamed = 0;
        for id in objects.difference(in_use) {
            let _: &mut Unnamed = self.unnamed.entry(*id).or_insert_with(|| {
                found_unnamed += 1;
                Unnamed {
                    since: monotonic_now,
                    found_by: self.settled,
                }
            });
        }
        let grace_micros = u64::try_from(grace.as_micros()).unwrap_or(u64::MAX);
        let mut due = Vec::new();
        let mut last_found = None;
        for (id, unnamed) in &self.unnamed {
            if monotonic_now.saturating_sub(unnamed.since) >= grace_micros {
                due.push(*id);
                last_found = last_found.max(Some(unnamed.found_by));
            }
        }
        self.record_floors(floors, monotonic_now, grace);
        floors.unnamed_by = last_found.and_then(|last_found| {
            self.floor_history
                .iter()
                .find(|swept| swept.sweep >= last_found)
                .map(|swept| Arc::clone(&swept.floors))
        });
        FreshSettled { due, found_unnamed }
    }

    /// Keep the local floors of this sweep, unless the newest kept is not
    /// a quarter of `grace` old yet.
    fn record_floors(&mut self, floors: &ProofFloors, monotonic_now: u64, grace: Duration) {
        let spacing = u64::try_from((grace / 4).as_micros()).unwrap_or(u64::MAX);
        if self
            .floor_history
            .back()
            .is_some_and(|newest| monotonic_now.saturating_sub(newest.at) < spacing)
        {
            return;
        }
        self.floor_history.push_back(SweptFloors {
            sweep: self.settled,
            at: monotonic_now,
            floors: Arc::new(floors.local.clone()),
        });
        while self.floor_history.len() > FLOOR_HISTORY_MAX {
            let _: Option<SweptFloors> = self.floor_history.pop_front();
        }
    }

    /// Require a full monotonic grace period after all remote rows first pass
    /// the manifest check.
    pub fn start_remote_grace(&mut self, objects: &[u128], monotonic_now: u64) {
        for id in objects {
            if let Some(unnamed) = self.unnamed.get_mut(id)
                && self.covered.insert(*id)
            {
                unnamed.since = monotonic_now;
            }
        }
    }

    /// Record objects whose fresh index could not be read, returning the
    /// subset seen as unreadable for the first time so the caller can warn
    /// once per object.
    pub fn note_unreadable(&mut self, objects: &[u128]) -> Vec<u128> {
        objects
            .iter()
            .copied()
            .filter(|id| self.unnamed.contains_key(id) && self.unreadable_warned.insert(*id))
            .collect()
    }

    /// Unnamed objects whose fresh index a sweep could not read, until they
    /// are deleted or named again. A later read that succeeds leaves them.
    #[must_use]
    pub const fn unreadable_count(&self) -> usize {
        self.unreadable_warned.len()
    }

    /// Copy only the covered IDs that are in `due` into `floors`.
    pub fn remember_coverage(&self, due: &[u128], floors: &mut ProofFloors) {
        floors
            .covered
            .extend(due.iter().copied().filter(|id| self.covered.contains(id)));
    }

    /// Forget the objects a delete removed.
    pub fn forget(&mut self, deleted: &[u128]) {
        for id in deleted {
            let _: Option<Unnamed> = self.unnamed.remove(id);
            let _: bool = self.covered.remove(id);
            let _: bool = self.unreadable_warned.remove(id);
        }
    }

    /// Whether `listing`, planned from this state, went over every key of
    /// each scope from the first to the last and found no object.
    #[must_use]
    pub fn found_nothing(&self, listing: &FreshListing) -> bool {
        self.cursors.is_empty()
            && !listing.scopes.is_empty()
            && listing
                .scopes
                .iter()
                .all(|scope| scope.end == FreshListEnd::Complete && scope.objects.is_empty())
    }

    /// Objects that nothing names and that are still in the store as far as
    /// the sweeps know.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.unnamed.len()
    }

    /// Whether the sweeps know of no such object.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.unnamed.is_empty()
    }
}

/// Where the key of the fresh object `id` sorts among the keys of its
/// replica: under the directory of the shard that wrote it.
const fn key_order(id: u128) -> (u16, u128) {
    (FreshObjectId::from_raw(id).shard(), id)
}

/// The read of the fresh objects a partition names above its long-term
/// floor, captured under the partition borrow so it runs without.
pub struct FreshObjectsInUse {
    plan: PlacedReadPlan,
    floor: Option<u64>,
}

/// A read of a partition's placed batches that failed, so the sweep it was
/// for deletes nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreshScanFailed;

impl FreshObjectsInUse {
    /// The ids of the objects.
    ///
    /// # Errors
    /// Returns [`FreshScanFailed`] when a segment or a journal entry of the
    /// partition could not be read.
    pub async fn read(self) -> Result<BTreeSet<u128>, FreshScanFailed> {
        self.plan
            .fresh_objects_above(self.floor)
            .await
            .map_err(|_| FreshScanFailed)
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The read of the fresh objects this partition names above its
    /// long-term floor. `None` for a partition that does not place its
    /// batches, which names none.
    #[must_use]
    pub fn fresh_objects_in_use(&self) -> Option<FreshObjectsInUse> {
        self.keeps_long_term_log().then(|| FreshObjectsInUse {
            plan: self.placed_read_plan(None),
            floor: self.long_term_floor(),
        })
    }

    /// Whether this copy holds every placed batch that its group committed
    /// and that names an object of this replica. A copy outside normal
    /// status may miss some, and so may one that recovers its storage after
    /// a restart, one whose journal has yet to prove the log of the view it
    /// took, a learner, one that a state transfer is replacing or that waits
    /// for the next attempt of one, or one that lost its files and waits for
    /// one.
    fn holds_its_placed_batches(&self) -> bool {
        let consensus = self.consensus();
        consensus.is_normal()
            && !consensus.is_storage_recovering()
            && !consensus.view_log_unproven()
            && !consensus.is_learner()
            && !consensus.is_transferring()
            && self.transfer_rearm.is_none()
            && !self.requires_state_transfer()
    }
}

impl<B, SB> IggyPartitions<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The long-term floor of each placing partition of this shard, which
    /// the proof rows of its fresh objects are checked against.
    #[must_use]
    pub fn proof_floors(&self) -> ProofFloors {
        let mut floors = ProofFloors::default();
        for (namespace, partition) in self.stored() {
            if partition.keeps_long_term_log() && !self.is_tombstoned(namespace) {
                floors.insert(
                    *namespace,
                    partition.created_revision(),
                    partition.long_term_floor(),
                );
            }
        }
        floors
    }

    /// The reads of the fresh objects that the placing partitions of this
    /// shard name above their long-term floors. `None` when the shard cannot
    /// tell: a copy is fenced or misses placed batches of its group while
    /// `committed` says its namespace is still committed. A copy whose
    /// namespace is not committed was deleted and holds nothing back.
    #[must_use]
    pub fn fresh_objects_in_use(
        &self,
        committed: impl Fn(&IggyNamespace) -> bool,
    ) -> Option<Vec<FreshObjectsInUse>> {
        let mut readable = Vec::new();
        // Asked of every partition before any read is planned: one that
        // cannot tell makes all the plans useless.
        for (namespace, partition) in self.stored() {
            if !partition.keeps_long_term_log() {
                continue;
            }
            if !self.is_tombstoned(namespace) && partition.holds_its_placed_batches() {
                readable.push(partition);
            } else if committed(namespace) {
                return None;
            }
        }
        Some(
            readable
                .into_iter()
                .filter_map(IggyPartition::fresh_objects_in_use)
                .collect(),
        )
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code stops at the first broken assumption"
)]
mod tests {
    use super::*;
    use crate::PartitionsConfig;
    use bytes::Bytes;
    use consensus::{
        AdoptedView, ConfigurationEpoch, ConsensusClock, GroupConfiguration, LearnerSet,
        LocalPipeline, ReplicaSet, StateTransferStage, VsrConsensus,
    };
    use iggy_common::{IggyByteSize, PartitionStats, StorageIncarnation};
    use iggy_object_store::{
        DeleteOutcome, InlineTierExecutor, ListPage, ManifestWriter, MemoryStore, ObjectMeta,
        ObjectRange, PartitionManifest, PutBody, PutOptions, PutOutcome, RecordingStore, StoreCall,
        TierScope,
    };
    use message_bus::IggyMessageBus;
    use server_common::sharding::ShardId;
    use std::cell::{Cell, RefCell};
    use std::sync::Arc;
    use std::time::UNIX_EPOCH;

    const REPLICA: u8 = 1;

    /// No object to delete.
    const NONE: [u128; 0] = [];

    fn layout() -> KeyLayout {
        KeyLayout::new("iggy").unwrap()
    }

    fn id(replica: u8, sequence: u64) -> u128 {
        FreshObjectId::new(replica, 0, 7, sequence).unwrap().get()
    }

    /// An object that `shard` of [`REPLICA`] wrote in the life it started at
    /// `started_at`.
    fn id_of_shard(shard: u16, started_at: u64) -> u128 {
        FreshObjectId::new(REPLICA, shard, started_at, 0)
            .unwrap()
            .get()
    }

    fn sweeper() -> ExecutorFreshSweeper<InlineTierExecutor<MemoryStore>> {
        ExecutorFreshSweeper::new(InlineTierExecutor::new(MemoryStore::new()), layout())
    }

    async fn store_object(store: &MemoryStore, key: &str, bytes: &'static [u8]) {
        store
            .put(
                key,
                PutBody::from_bytes(Bytes::from_static(bytes)),
                &PutOptions::default(),
            )
            .await
            .unwrap();
    }

    /// Every key of the replica, in one scope.
    fn whole_replica() -> Vec<FreshListRequest> {
        vec![FreshListRequest {
            scope: FreshListScope::Replica,
            resume: None,
            keys: FRESH_OBJECTS_PER_SWEEP,
        }]
    }

    /// A listing of the whole replica that found `objects` and reached the
    /// last key.
    fn listing(objects: &[u128]) -> FreshListing {
        listing_of(
            FreshListScope::Replica,
            None,
            objects,
            FreshListEnd::Complete,
        )
    }

    /// A listing of one scope.
    fn listing_of(
        scope: FreshListScope,
        from: Option<u128>,
        objects: &[u128],
        end: FreshListEnd,
    ) -> FreshListing {
        FreshListing {
            scopes: vec![FreshListedScope {
                scope,
                from,
                objects: objects.to_vec(),
                end,
            }],
            ..FreshListing::default()
        }
    }

    fn truncated() -> FreshListEnd {
        FreshListEnd::Truncated("next".to_owned())
    }

    fn at(seconds: u64) -> u64 {
        seconds * 1_000_000
    }

    /// The objects that are due at `monotonic_now` when the sweep takes in
    /// `listing` and nothing is named.
    fn due(sweep: &mut FreshSweep, listing: &FreshListing, monotonic_now: u64) -> Vec<u128> {
        sweep
            .settle(
                listing,
                &BTreeSet::new(),
                &mut ProofFloors::default(),
                monotonic_now,
                FRESH_OBJECT_GRACE,
            )
            .due
    }

    #[compio::test]
    async fn given_objects_of_two_replicas_when_listing_should_return_those_of_the_replica() {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        store_object(store, &layout().fresh_key(id(REPLICA, 2)), b"second").await;
        store_object(store, &layout().fresh_key(id(REPLICA, 1)), b"first").await;
        store_object(store, &layout().fresh_key(id(2, 1)), b"another replica").await;
        store_object(store, "iggy/meta/fresh/01/not-an-id", b"another writer").await;

        let listed = sweeper
            .list(REPLICA, whole_replica(), TierScope::new().token())
            .await
            .unwrap();

        assert_eq!(listed.scopes.len(), 1);
        assert_eq!(
            listed.scopes[0].objects,
            vec![id(REPLICA, 1), id(REPLICA, 2)]
        );
        assert_eq!(listed.scopes[0].end, FreshListEnd::Complete);
        assert_eq!(listed.bytes, 11);
        assert!(listed.oldest.is_some());
        assert_eq!(listed.truncated(), 0);
    }

    /// A key holds the shard ahead of the id, and an id holds the start of
    /// its shard ahead of the shard. So the keys of two shards do not sort
    /// as their ids do.
    #[compio::test]
    async fn given_objects_of_two_shards_when_listing_should_return_them_shard_by_shard() {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let older_of_later_shard = id_of_shard(1, 7);
        let newer_of_first_shard = id_of_shard(0, 9);
        assert!(older_of_later_shard < newer_of_first_shard);
        store_object(store, &layout().fresh_key(older_of_later_shard), b"one").await;
        store_object(store, &layout().fresh_key(newer_of_first_shard), b"two").await;

        let listed = sweeper
            .list(REPLICA, whole_replica(), TierScope::new().token())
            .await
            .unwrap();

        assert_eq!(
            listed.scopes[0].objects,
            vec![newer_of_first_shard, older_of_later_shard]
        );
        assert_eq!(listed.scopes[0].end, FreshListEnd::Complete);

        let deleted = sweeper
            .delete(
                listed.objects().into_iter().collect(),
                Rc::default(),
                TierScope::new().token(),
            )
            .await
            .unwrap();

        assert_eq!(deleted, FreshDeleted::default());
        assert_eq!(store.keys(), Vec::<String>::new());
    }

    /// Each shard has its own share of the keys a sweep lists. The first
    /// shard holds more than its share here, and the objects of the second
    /// one and of a shard this node no longer runs are listed all the same.
    #[compio::test]
    async fn given_a_shard_with_more_objects_than_its_share_when_listing_should_list_the_other_shards_to_their_end()
     {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let crowded: Vec<u128> = (0..7)
            .map(|sequence| FreshObjectId::new(REPLICA, 0, 7, sequence).unwrap().get())
            .collect();
        let quiet = id_of_shard(1, 7);
        for object in crowded.iter().chain([&quiet]) {
            store_object(store, &layout().fresh_key(*object), b"x").await;
        }
        let requests = FreshSweep::default().plan(2, 9);
        assert_eq!(
            requests
                .iter()
                .map(|request| (request.scope, request.keys))
                .collect::<Vec<_>>(),
            [
                (FreshListScope::Shard(0), 3),
                (FreshListScope::Shard(1), 3),
                (FreshListScope::Replica, 3)
            ]
        );

        let listed = sweeper
            .list(REPLICA, requests, TierScope::new().token())
            .await
            .unwrap();

        assert_eq!(listed.scopes[0].objects, crowded[..3]);
        assert!(matches!(listed.scopes[0].end, FreshListEnd::Truncated(_)));
        assert_eq!(listed.scopes[1].objects, vec![quiet]);
        assert_eq!(listed.scopes[1].end, FreshListEnd::Complete);
        assert_eq!(listed.scopes[2].objects, crowded[..3]);
        assert_eq!(listed.truncated(), 2);
        assert_eq!(listed.objects().len(), 4);
        assert_eq!(listed.bytes, 4, "an object two scopes list counts once");
    }

    /// Sweep after sweep over a shard that holds more objects than a sweep
    /// lists: each one goes on where the last stopped, and the objects it
    /// does not list keep the time a sweep first found them unnamed.
    #[compio::test]
    async fn given_a_truncated_listing_when_later_sweeps_list_should_resume_where_it_stopped_and_restart_no_grace()
     {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let objects: Vec<u128> = (0..5)
            .map(|sequence| FreshObjectId::new(REPLICA, 0, 7, sequence).unwrap().get())
            .collect();
        for object in &objects {
            store_object(store, &layout().fresh_key(*object), b"x").await;
        }
        let mut sweep = FreshSweep::default();
        let mut listed_by_shard_scope = Vec::new();
        let mut unnamed_after = Vec::new();

        // Two keys for the shard and two for the replica as a whole.
        for seconds in [100, 200, 300, 400] {
            let listed = sweeper
                .list(REPLICA, sweep.plan(1, 4), TierScope::new().token())
                .await
                .unwrap();
            listed_by_shard_scope.push(listed.scopes[0].objects.clone());
            assert_eq!(due(&mut sweep, &listed, at(seconds)), NONE);
            unnamed_after.push(sweep.len());
        }

        assert_eq!(
            listed_by_shard_scope,
            [
                objects[..2].to_vec(),
                objects[2..4].to_vec(),
                objects[4..].to_vec(),
                objects[..2].to_vec()
            ],
            "the fourth sweep starts over after the third reached the end"
        );
        assert_eq!(unnamed_after, [2, 4, 5, 5]);
        let listed = sweeper
            .list(REPLICA, sweep.plan(1, 4), TierScope::new().token())
            .await
            .unwrap();
        assert_eq!(listed.scopes[0].objects, objects[2..4]);
        assert_eq!(
            due(&mut sweep, &listed, at(700)),
            objects[..2],
            "ten minutes after the first sweep found them, though this one did not list them"
        );
        assert_eq!(due(&mut sweep, &listed, at(800)), objects[..4]);
        assert_eq!(due(&mut sweep, &listed, at(900)), objects);
    }

    #[compio::test]
    async fn given_fresh_objects_when_deleting_some_should_leave_the_others() {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        store_object(store, &layout().fresh_key(id(REPLICA, 1)), b"first").await;
        store_object(store, &layout().fresh_key(id(REPLICA, 2)), b"second").await;

        let deleted = sweeper
            .delete(
                vec![id(REPLICA, 1), id(REPLICA, 9)],
                Rc::default(),
                TierScope::new().token(),
            )
            .await
            .unwrap();

        assert_eq!(deleted, FreshDeleted::default());
        assert_eq!(store.keys(), vec![layout().fresh_key(id(REPLICA, 2))]);
    }

    #[test]
    fn given_an_unnamed_object_when_its_grace_has_not_passed_should_keep_it() {
        let mut sweep = FreshSweep::default();
        let listing = listing(&[id(REPLICA, 1)]);

        assert_eq!(due(&mut sweep, &listing, at(100)), NONE);
        assert_eq!(due(&mut sweep, &listing, at(699)), NONE);
        assert_eq!(due(&mut sweep, &listing, at(700)), vec![id(REPLICA, 1)]);
    }

    #[test]
    fn given_an_object_named_again_when_settling_should_start_its_grace_over() {
        let mut sweep = FreshSweep::default();
        let listing = listing(&[id(REPLICA, 1)]);
        let named = BTreeSet::from([id(REPLICA, 1)]);

        assert_eq!(due(&mut sweep, &listing, at(100)), NONE);
        assert_eq!(
            sweep
                .settle(
                    &listing,
                    &named,
                    &mut ProofFloors::default(),
                    at(400),
                    FRESH_OBJECT_GRACE
                )
                .due,
            NONE
        );
        assert!(sweep.is_empty());
        assert_eq!(due(&mut sweep, &listing, at(800)), NONE);
        assert_eq!(due(&mut sweep, &listing, at(1400)), vec![id(REPLICA, 1)]);
    }

    /// The shards name what they need in every sweep, whatever part of the
    /// store the sweep lists. So an object named again starts over even when
    /// the sweep that hears of it did not list it.
    #[test]
    fn given_an_object_a_sweep_did_not_list_when_it_is_named_again_should_start_its_grace_over() {
        let mut sweep = FreshSweep::default();
        let first = id(REPLICA, 1);
        let second = id(REPLICA, 2);
        let scope = FreshListScope::Shard(0);
        let start = listing_of(scope, None, &[first], truncated());
        let rest = listing_of(scope, Some(first), &[second], FreshListEnd::Complete);
        assert_eq!(due(&mut sweep, &start, at(100)), NONE);

        let settled = sweep.settle(
            &rest,
            &BTreeSet::from([first]),
            &mut ProofFloors::default(),
            at(200),
            FRESH_OBJECT_GRACE,
        );

        assert_eq!((settled.found_unnamed, sweep.len()), (1, 1));
        assert_eq!(due(&mut sweep, &start, at(700)), NONE);
        assert_eq!(due(&mut sweep, &rest, at(800)), vec![second]);
        assert_eq!(due(&mut sweep, &rest, at(1300)), vec![first, second]);
    }

    #[test]
    fn given_a_named_object_when_settling_should_never_return_it() {
        let mut sweep = FreshSweep::default();
        let listing = listing(&[id(REPLICA, 1), id(REPLICA, 2)]);
        let in_use = BTreeSet::from([id(REPLICA, 2)]);

        let mut floors = ProofFloors::default();
        sweep.settle(&listing, &in_use, &mut floors, at(100), FRESH_OBJECT_GRACE);
        let settled = sweep.settle(
            &listing,
            &in_use,
            &mut floors,
            at(10_000),
            FRESH_OBJECT_GRACE,
        );

        assert_eq!(settled.due, vec![id(REPLICA, 1)]);
    }

    #[test]
    fn given_an_object_that_left_the_store_when_settling_should_forget_it() {
        let mut sweep = FreshSweep::default();
        due(
            &mut sweep,
            &listing(&[id(REPLICA, 1), id(REPLICA, 2)]),
            at(100),
        );
        assert_eq!(sweep.len(), 2);

        due(&mut sweep, &listing(&[id(REPLICA, 2)]), at(200));

        assert_eq!(sweep.len(), 1);
    }

    /// A listing that went on after one object and stopped at another says
    /// that an object between them left the store, and nothing about the
    /// ones before and after.
    #[test]
    fn given_a_listing_of_a_part_of_a_shard_when_settling_should_forget_only_the_objects_it_went_past()
     {
        let mut sweep = FreshSweep::default();
        let objects: Vec<u128> = (1..=5).map(|sequence| id(REPLICA, sequence)).collect();
        due(&mut sweep, &listing(&objects), at(100));
        let part = listing_of(
            FreshListScope::Shard(0),
            Some(objects[1]),
            &[objects[3]],
            truncated(),
        );

        assert_eq!(due(&mut sweep, &part, at(200)), NONE);

        assert_eq!(
            due(&mut sweep, &FreshListing::default(), at(700)),
            [objects[0], objects[1], objects[3], objects[4]],
            "the third one was between the two and was not listed"
        );
    }

    #[test]
    fn given_a_listing_that_stopped_early_when_settling_should_keep_the_objects_past_it() {
        let mut sweep = FreshSweep::default();
        due(
            &mut sweep,
            &listing(&[id(REPLICA, 1), id(REPLICA, 2), id(REPLICA, 3)]),
            at(100),
        );
        let partial = listing_of(
            FreshListScope::Replica,
            None,
            &[id(REPLICA, 2)],
            truncated(),
        );

        due(&mut sweep, &partial, at(200));

        // The first is gone from the store, the third was not listed.
        assert_eq!(sweep.len(), 2);
        assert_eq!(
            due(
                &mut sweep,
                &listing(&[id(REPLICA, 2), id(REPLICA, 3)]),
                at(700)
            ),
            vec![id(REPLICA, 2), id(REPLICA, 3)]
        );
    }

    /// The listing stops in the directory of the first shard. The object of
    /// the later shard has the lower id, and its key is still past the stop.
    #[test]
    fn given_a_listing_that_stopped_in_an_earlier_shard_when_settling_should_keep_the_objects_of_later_shards()
     {
        let mut sweep = FreshSweep::default();
        let of_first_shard = id_of_shard(0, 9);
        let of_later_shard = id_of_shard(1, 7);
        let both = listing(&[of_first_shard, of_later_shard]);
        due(&mut sweep, &both, at(100));
        let partial = listing_of(
            FreshListScope::Replica,
            None,
            &[of_first_shard],
            truncated(),
        );

        due(&mut sweep, &partial, at(200));

        assert_eq!(sweep.len(), 2);
        assert_eq!(
            due(&mut sweep, &both, at(700)),
            vec![of_later_shard, of_first_shard],
            "the grace of the object past the stop ran on"
        );
    }

    /// What the store gave for the next page of a listing that then failed
    /// may be what it refuses, so the scope is listed from its first key
    /// again. The objects found so far keep their time.
    #[test]
    fn given_a_scope_whose_listing_failed_when_planning_the_next_sweep_should_start_it_over() {
        let mut sweep = FreshSweep::default();
        let scope = FreshListScope::Shard(0);
        let first = id(REPLICA, 1);
        due(
            &mut sweep,
            &listing_of(scope, None, &[first], truncated()),
            at(100),
        );
        assert_eq!(
            sweep.plan(1, 2)[0].resume,
            Some(FreshListCursor {
                continuation: "next".to_owned(),
                after: Some(first),
            })
        );

        due(
            &mut sweep,
            &listing_of(scope, Some(first), &[], FreshListEnd::Failed),
            at(200),
        );

        assert_eq!(sweep.plan(1, 2)[0].resume, None);
        assert_eq!(sweep.len(), 1);
        assert_eq!(
            due(&mut sweep, &FreshListing::default(), at(700)),
            vec![first]
        );
    }

    #[test]
    fn given_a_listing_when_asking_whether_it_found_nothing_should_need_every_key_from_the_first() {
        let fresh = FreshSweep::default();
        let object = id(REPLICA, 1);
        let replica = FreshListScope::Replica;
        let cases = [
            (listing(&[]), true),
            (listing(&[object]), false),
            (listing_of(replica, None, &[], truncated()), false),
            (listing_of(replica, None, &[], FreshListEnd::Failed), false),
            (FreshListing::default(), false),
        ];
        for (listed, expected) in cases {
            assert_eq!(fresh.found_nothing(&listed), expected, "{listed:?}");
        }

        let mut resumed = FreshSweep::default();
        due(
            &mut resumed,
            &listing_of(replica, None, &[object], truncated()),
            at(100),
        );
        assert!(
            !resumed.found_nothing(&listing_of(
                replica,
                Some(object),
                &[],
                FreshListEnd::Complete
            )),
            "a listing that went on after an earlier one"
        );
    }

    #[test]
    fn given_deleted_objects_when_forgetting_should_drop_them() {
        let mut sweep = FreshSweep::default();
        due(
            &mut sweep,
            &listing(&[id(REPLICA, 1), id(REPLICA, 2)]),
            at(100),
        );

        sweep.forget(&[id(REPLICA, 1)]);

        assert_eq!(sweep.len(), 1);
    }

    #[test]
    fn given_an_object_stored_before_the_unix_epoch_when_ageing_the_listing_should_count_from_its_time()
     {
        let mut listed = listing(&[id(REPLICA, 1)]);
        listed.oldest = UNIX_EPOCH.checked_sub(Duration::from_secs(10));

        assert_eq!(
            listed.oldest_age(IggyTimestamp::from(at(5))),
            Duration::from_secs(15)
        );
    }

    #[test]
    fn given_no_object_older_than_the_sweep_when_ageing_the_listing_should_answer_zero() {
        let mut listed = listing(&[id(REPLICA, 1)]);
        listed.oldest = Some(SystemTime::from(IggyTimestamp::from(at(20))));

        assert_eq!(
            listed.oldest_age(IggyTimestamp::from(at(5))),
            Duration::ZERO
        );
        assert_eq!(
            listing(&NONE).oldest_age(IggyTimestamp::from(at(5))),
            Duration::ZERO
        );
    }

    fn placing() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    /// A shard whose one partition [`placing`] places its batches, a
    /// single-replica primary in normal status.
    fn shard_of_one_placing_partition() -> IggyPartitions<IggyMessageBus> {
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            placing().inner(),
            IggyMessageBus::new(0),
            LocalPipeline::new(),
        );
        consensus.init();
        shard_of_placing_copy(consensus)
    }

    /// A shard whose one partition [`placing`] places its batches, with
    /// `consensus`.
    fn shard_of_placing_copy(
        consensus: VsrConsensus<IggyMessageBus>,
    ) -> IggyPartitions<IggyMessageBus> {
        let size = IggyByteSize::from(1024 * 1024);
        let partitions = IggyPartitions::new(
            ShardId::new(0),
            PartitionsConfig {
                messages_required_to_save: 1,
                size_of_messages_required_to_save: size,
                disk_io: server_common::disk_io::DiskIo::Buffered,
                validate_checksum: false,
                segment_size: size,
                preallocate_segments: false,
                key_context: Arc::default(),
                path_layout: crate::PartitionPathLayout::default(),
            },
        );
        let mut partition = IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            size,
        );
        partition.set_places_batches(true);
        partitions.insert(placing(), partition);
        partitions
    }

    /// The reads the shard plans while [`placing`] is committed, and once its
    /// delete committed.
    fn planned_reads(
        partitions: &IggyPartitions<IggyMessageBus>,
    ) -> (Option<usize>, Option<usize>) {
        (
            partitions
                .fresh_objects_in_use(|_| true)
                .map(|reads| reads.len()),
            partitions
                .fresh_objects_in_use(|_| false)
                .map(|reads| reads.len()),
        )
    }

    /// A rebuilt copy whose state transfer waits for a free slot is back in
    /// the idle stage and normal status, and holds none of its group's
    /// batches yet.
    #[test]
    fn given_a_rebuilt_copy_waiting_for_a_transfer_slot_when_planning_reads_should_not_tell_until_its_delete_commits()
     {
        let partitions = shard_of_one_placing_partition();
        assert_eq!(planned_reads(&partitions), (Some(1), Some(1)));

        let copy = partitions.get_mut_by_ns(&placing()).unwrap();
        copy.materialization_missing = true;
        assert!(copy.consensus().is_normal() && !copy.consensus().is_transferring());

        assert_eq!(planned_reads(&partitions), (None, Some(0)));
    }

    /// A copy that restarted after a power loss is in normal status once it
    /// takes the view of its group, while it still repairs committed ops
    /// whose writes it lost, and the placed batches of those ops name
    /// objects of this replica.
    #[test]
    fn given_a_copy_recovering_its_storage_in_normal_status_when_planning_reads_should_not_tell_until_its_delete_commits()
     {
        let partitions = shard_of_one_placing_partition();
        assert_eq!(planned_reads(&partitions), (Some(1), Some(1)));

        let copy = partitions.get_mut_by_ns(&placing()).unwrap();
        copy.consensus().begin_storage_recovery();
        assert!(copy.consensus().is_normal() && !copy.consensus().is_transferring());
        assert!(!copy.requires_state_transfer());

        assert_eq!(planned_reads(&partitions), (None, Some(0)));
    }

    /// A copy whose state transfer failed waits out a backoff before the next
    /// attempt, back in the idle stage, and still lacks the committed ops the
    /// transfer was to bring.
    #[test]
    fn given_a_copy_between_two_state_transfer_attempts_when_planning_reads_should_not_tell_until_its_delete_commits()
     {
        let partitions = shard_of_one_placing_partition();
        assert_eq!(planned_reads(&partitions), (Some(1), Some(1)));

        let copy = partitions.get_mut_by_ns(&placing()).unwrap();
        copy.schedule_transfer_rearm(2, 1_024);
        assert!(copy.transfer_rearm.is_some());
        assert_eq!(
            copy.consensus().state_transfer_stage(),
            StateTransferStage::Idle
        );
        assert!(copy.consensus().is_normal() && !copy.consensus().is_transferring());
        assert!(!copy.requires_state_transfer());

        assert_eq!(planned_reads(&partitions), (None, Some(0)));
    }

    /// A copy that took the `StartView` of its group is in normal status
    /// before its journal proved that it holds the log of the view, and it
    /// applies no op above its commit until then. A placed batch of such an
    /// op names an object of this replica that nothing else on it names.
    #[test]
    fn given_a_copy_whose_view_log_is_unproven_in_normal_status_when_planning_reads_should_not_tell_until_its_delete_commits()
     {
        let partitions = shard_of_one_placing_partition();
        assert_eq!(planned_reads(&partitions), (Some(1), Some(1)));

        let copy = partitions.get_mut_by_ns(&placing()).unwrap();
        let consensus = copy.consensus();
        consensus.restore_adopted_view(Some(&AdoptedView {
            view: consensus.view(),
            group: placing().inner(),
            partition_incarnation: copy.created_revision(),
            op_head: 3,
            commit_max: 3,
            headers: Vec::new(),
        }));
        consensus.resume_adopted_view();
        assert!(consensus.view_log_unproven());
        assert!(consensus.is_normal() && !consensus.is_transferring());
        assert!(!consensus.is_storage_recovering() && !copy.requires_state_transfer());

        assert_eq!(planned_reads(&partitions), (None, Some(0)));
    }

    /// A learner copies its group without a vote and in normal status, and
    /// only the voters are sure to hold every op it committed. A learner left
    /// in place after a move holds no op committed after the move.
    #[test]
    fn given_a_learner_copy_in_normal_status_when_planning_reads_should_not_tell_until_its_delete_commits()
     {
        const LEARNER: u8 = 3;
        let source = GroupConfiguration::derived(ReplicaSet::all(3));
        let target = GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            ReplicaSet::new(&[0, 1, LEARNER]).unwrap(),
            &[
                StorageIncarnation::from(100),
                StorageIncarnation::from(101),
                StorageIncarnation::from(103),
            ],
        )
        .unwrap();
        let consensus = VsrConsensus::learner(
            1,
            LEARNER,
            source,
            LearnerSet::incoming(&source.members(), &target).unwrap(),
            placing().inner(),
            IggyMessageBus::new(0),
            LocalPipeline::new(),
            ConsensusClock::system(),
        )
        .unwrap();
        consensus.init();
        let partitions = shard_of_placing_copy(consensus);

        let copy = partitions.get_by_ns(&placing()).unwrap();
        let consensus = copy.consensus();
        assert!(consensus.is_learner());
        assert!(consensus.is_normal() && !consensus.is_transferring());
        assert!(!consensus.is_storage_recovering() && !consensus.view_log_unproven());
        assert!(!copy.requires_state_transfer());

        assert_eq!(planned_reads(&partitions), (None, Some(0)));
    }

    /// The partition whose proof rows the objects below carry.
    fn proving() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    const REVISION: u64 = 11;

    /// An object of proof rows alone, of `count` batches of one message of
    /// [`proving`] from `first` on, which the object `source` holds.
    fn proving_object(sequence: u64, source: u64, first: u64, count: u64) -> (u128, Bytes) {
        use iggy_object_store::{
            FreshObjectHeader, FreshPartition, FreshProofRow, SealedFreshObject,
        };

        let object_id = FreshObjectId::from_raw(id(REPLICA, sequence));
        let proofs = (first..first + count)
            .map(|offset| FreshProofRow {
                object_id: FreshObjectId::from_raw(id(REPLICA, source)),
                position: 1_000 + offset,
                base_offset: offset,
                base_timestamp: offset,
                message_count: 1,
                placed_checksum: offset,
            })
            .collect();
        let sealed = SealedFreshObject::seal::<&[u8]>(
            FreshObjectHeader {
                object_id,
                cluster_uid: 1,
                sealed_at: 1,
            },
            &[FreshPartition {
                namespace: proving().inner(),
                created_revision: REVISION,
                view: 0,
                claimed_first_offset: 0,
                proven_below: first,
                batches: Vec::new(),
                proofs,
            }],
        )
        .unwrap();
        (object_id.get(), sealed.bytes)
    }

    async fn store_bytes(store: &MemoryStore, id: u128, bytes: Bytes) {
        store
            .put(
                &layout().fresh_key(id),
                PutBody::from_bytes(bytes),
                &PutOptions::default(),
            )
            .await
            .unwrap();
    }

    fn floors(floor: Option<u64>) -> Rc<ProofFloors> {
        let mut floors = ProofFloors::default();
        floors.insert(proving(), REVISION, floor);
        Rc::new(floors)
    }

    /// An object that proves a batch above the long-term floor stays, and
    /// goes once the floor passes the last batch it proves. One whose index
    /// is longer than the first read is read again whole. The primary stores
    /// a manifest that lists each floor before the delete runs.
    #[compio::test]
    async fn given_objects_that_prove_batches_above_the_floor_when_deleting_should_keep_them_until_the_floor_passes()
     {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let (small, small_bytes) = proving_object(5, 1, 10, 2);
        let (large, large_bytes) = proving_object(6, 2, 100, 1_000);
        assert!(large_bytes.len() as u64 > INDEX_READ_BYTES);
        store_bytes(store, small, small_bytes).await;
        store_bytes(store, large, large_bytes).await;
        let delete = async |floor| {
            store_manifest(store, floor).await;
            sweeper
                .delete(vec![small, large], floors(floor), TierScope::new().token())
                .await
        };

        let deleted = delete(None).await.unwrap();
        assert_eq!(deleted.kept, [small, large], "a group moved away keeps all");
        let deleted = delete(Some(9)).await.unwrap();
        assert_eq!(deleted.kept, [small, large]);
        assert_eq!(deleted.failed, NONE);
        let deleted = delete(Some(11)).await.unwrap();
        assert_eq!(
            deleted.kept,
            [large],
            "the floor holds both batches of the first"
        );
        assert_eq!(
            store.keys(),
            vec![manifest_key(), layout().fresh_key(large)]
        );
        let deleted = delete(Some(1_098)).await.unwrap();
        assert_eq!(deleted.kept, [large], "its last batch is above the floor");
        let deleted = delete(Some(1_099)).await.unwrap();
        assert_eq!(deleted, FreshDeleted::default());
        assert_eq!(store.keys(), vec![manifest_key()]);
    }

    #[compio::test]
    async fn given_a_moved_partition_when_the_manifest_is_missing_or_misplaced_should_keep_all_proofs_and_read_once_per_job()
     {
        let store = RecordingStore::new(MemoryStore::new());
        let calls = store.calls();
        let sweeper = ExecutorFreshSweeper::new(InlineTierExecutor::new(store), layout());
        let store = sweeper.executor().store();
        let mut floors = ProofFloors::default();
        floors.retain_remote(proving(), REVISION, 3);
        let mut objects = Vec::new();
        for sequence in [5, 6] {
            let (id, bytes) = proving_object(sequence, 1, 0, 1);
            store
                .put(
                    &layout().fresh_key(id),
                    PutBody::from_bytes(bytes),
                    &PutOptions::default(),
                )
                .await
                .unwrap();
            objects.push(id);
        }
        let prefix = crate::object_prefix(proving(), REVISION);
        let key = layout().manifest_key(&prefix);
        let mut manifest = PartitionManifest {
            prefix,
            published_at: 1,
            writer: ManifestWriter {
                cluster_uid: 1,
                configuration_epoch: 2,
                view: 0,
            },
            floor: Some(0),
            trim_point: Some(0),
            segments_keyed_by_both_offsets: true,
            may_hold_unpublished_whole_batches: false,
            segments: Vec::new(),
        };
        let delete = || {
            sweeper.delete(
                objects.clone(),
                Rc::new(floors.clone()),
                TierScope::new().token(),
            )
        };
        for attempt in 1..=4 {
            if attempt != 1 {
                manifest.writer.configuration_epoch = if attempt == 2 { 2 } else { 3 };
                manifest.prefix.created_revision =
                    if attempt == 3 { REVISION + 1 } else { REVISION };
                store
                    .put(
                        &key,
                        PutBody::from_bytes(manifest.encode()),
                        &PutOptions::default(),
                    )
                    .await
                    .unwrap();
            }
            let result = delete().await.unwrap();
            assert_eq!(result.kept, objects);
            assert_eq!(result.covered == objects, attempt == 4);
            assert_eq!(
                calls
                    .all()
                    .iter()
                    .filter(
                        |call| matches!(call, StoreCall::GetRange {key: read, ..} if read == &key)
                    )
                    .count(),
                attempt
            );
        }
    }

    /// Proof rows keep an object only for a partition this replica holds, in
    /// the incarnation that wrote them.
    #[compio::test]
    async fn given_objects_whose_rows_no_partition_here_needs_when_deleting_should_delete_them() {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let (proof, proof_bytes) = proving_object(5, 1, 10, 2);
        store_bytes(store, proof, proof_bytes.clone()).await;
        store_object(
            store,
            &layout().fresh_key(id(REPLICA, 7)),
            b"IGGYFRS1 of an earlier build",
        )
        .await;
        let mut recreated = ProofFloors::default();
        recreated.insert(proving(), REVISION + 1, None);
        let mut elsewhere = ProofFloors::default();
        elsewhere.insert(IggyNamespace::new(1, 1, 1), REVISION, None);

        for floors in [recreated, elsewhere, ProofFloors::default()] {
            store_bytes(store, proof, proof_bytes.clone()).await;
            let deleted = sweeper
                .delete(
                    vec![proof, id(REPLICA, 7)],
                    Rc::new(floors),
                    TierScope::new().token(),
                )
                .await
                .unwrap();
            assert_eq!(deleted, FreshDeleted::default());
            assert_eq!(store.keys(), Vec::<String>::new());
        }
    }

    /// The error a store gives for a read of `key`.
    type Refusal = fn(&str) -> ObjectStoreError;

    /// A memory store whose reads of the keys that start with
    /// `refused_keys` fail with the error `refusal` makes, while it still
    /// takes every other call.
    #[derive(Default)]
    struct RefusesReads {
        inner: MemoryStore,
        refusal: Cell<Option<Refusal>>,
        refused_keys: RefCell<String>,
    }

    impl ObjectStore for RefusesReads {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            self.inner.put(key, body, options).await
        }

        async fn get_range(
            &self,
            key: &str,
            range: std::ops::Range<u64>,
        ) -> Result<ObjectRange, ObjectStoreError> {
            match self.refusal.get() {
                Some(refusal) if key.starts_with(self.refused_keys.borrow().as_str()) => {
                    Err(refusal(key))
                }
                _ => self.inner.get_range(key, range).await,
            }
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
            self.inner.head(key).await
        }

        async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
            self.inner.delete(keys).await
        }

        async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
            self.inner.list(request).await
        }
    }

    /// A store that refuses reads for good, as one that lost the permission
    /// to read or moved the object to an archive, tells nothing of the proof
    /// rows the object holds.
    #[compio::test]
    async fn given_a_store_that_refuses_index_reads_when_deleting_objects_proving_batches_above_the_floor_should_keep_them()
     {
        let sweeper =
            ExecutorFreshSweeper::new(InlineTierExecutor::new(RefusesReads::default()), layout());
        let store = sweeper.executor().store();
        let (proof, proof_bytes) = proving_object(5, 1, 10, 2);
        store_bytes(&store.inner, proof, proof_bytes).await;
        let refusals: [Refusal; 4] = [
            |_| ObjectStoreError::Auth("403 AccessDenied".to_owned()),
            |key| ObjectStoreError::Archived {
                key: key.to_owned(),
            },
            |_| ObjectStoreError::InvalidRequest("400".to_owned()),
            |_| ObjectStoreError::Malformed("no body".to_owned()),
        ];

        for refusal in refusals {
            store.refusal.set(Some(refusal));
            let deleted = sweeper
                .delete(vec![proof], floors(Some(9)), TierScope::new().token())
                .await
                .unwrap();
            assert_eq!(deleted.kept, [proof], "{}", refusal("the key"));
            assert_eq!(store.inner.keys(), vec![layout().fresh_key(proof)]);
        }
    }

    /// A partition that moved to other replicas has no floor here, and only
    /// its holders know whether its rows are still needed, so a refused read
    /// of the index of one of its objects cannot let the object go.
    #[compio::test]
    async fn given_a_store_that_refuses_index_reads_when_deleting_objects_of_a_partition_held_elsewhere_should_keep_them()
     {
        let sweeper =
            ExecutorFreshSweeper::new(InlineTierExecutor::new(RefusesReads::default()), layout());
        let store = sweeper.executor().store();
        let (proof, proof_bytes) = proving_object(5, 1, 10, 2);
        store_bytes(&store.inner, proof, proof_bytes).await;
        let mut moved = ProofFloors::default();
        moved.retain_remote(proving(), REVISION, 3);
        let moved = Rc::new(moved);
        store.refusal.set(Some(|_| {
            ObjectStoreError::Auth("403 AccessDenied".to_owned())
        }));

        let deleted = sweeper
            .delete(vec![proof], Rc::clone(&moved), TierScope::new().token())
            .await
            .unwrap();
        assert_eq!(deleted.kept, [proof]);
        assert_eq!(store.inner.keys(), vec![layout().fresh_key(proof)]);

        store.refusal.set(None);
        let deleted = sweeper
            .delete(vec![proof], moved, TierScope::new().token())
            .await
            .unwrap();
        assert_eq!(deleted.kept, [proof], "the read succeeds");
        assert_eq!(store.inner.keys(), vec![layout().fresh_key(proof)]);
    }

    /// A partition that moved to other replicas names the batch of an object
    /// whose index is damaged. The placement of the batch still leads to its
    /// messages, which nothing else holds, so the object stays, and it stays
    /// for a partition of this replica as well: another read may find the
    /// index whole.
    #[compio::test]
    async fn given_an_object_with_a_damaged_index_and_whole_messages_when_deleting_it_should_keep_it()
     {
        const MESSAGES: &[u8] = b"batch";
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let (batch, sealed) = batch_object(6);
        let index = FreshIndex::decode(&sealed, FreshObjectId::from_raw(batch)).unwrap();
        let mut damaged = sealed.to_vec();
        let checksum = usize::try_from(index.index_len()).unwrap() - 8;
        damaged[checksum] ^= 1;
        assert!(matches!(
            FreshIndex::decode(&damaged, FreshObjectId::from_raw(batch)),
            Err(FreshObjectError::ChecksumMismatch { .. })
        ));
        store_bytes(store, batch, Bytes::from(damaged)).await;
        store_manifest(store, Some(11)).await;
        let mut moved = ProofFloors::default();
        moved.retain_remote(proving(), REVISION, 3);

        for floors in [Rc::new(moved), floors(Some(11))] {
            let deleted = sweeper
                .delete(vec![batch], floors, TierScope::new().token())
                .await
                .unwrap();
            assert_eq!(deleted.kept, [batch]);
            let position = index.positions()[0];
            let read = store
                .get_range(
                    &layout().fresh_key(batch),
                    position..position + MESSAGES.len() as u64,
                )
                .await
                .unwrap();
            assert_eq!(read.bytes, MESSAGES, "the placement still reads them");
        }
    }

    /// An object of the format before may hold a batch that a partition
    /// held elsewhere names, so it stays while there is one.
    #[compio::test]
    async fn given_an_object_of_another_format_when_a_partition_is_held_elsewhere_should_keep_it() {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let other = id(REPLICA, 7);
        store_object(
            store,
            &layout().fresh_key(other),
            b"IGGYFRS1 of an earlier build",
        )
        .await;
        let mut moved = ProofFloors::default();
        moved.retain_remote(proving(), REVISION, 3);

        let deleted = sweeper
            .delete(vec![other], Rc::new(moved), TierScope::new().token())
            .await
            .unwrap();

        assert_eq!(deleted.kept, [other]);
        assert_eq!(store.keys(), vec![layout().fresh_key(other)]);
    }

    /// Only the objects of the format before carry another magic. Any other
    /// one is a damaged index, so the object stays for a partition of this
    /// replica too, and counts as unreadable.
    #[compio::test]
    async fn given_an_object_whose_magic_is_damaged_when_deleting_it_should_keep_it_as_unreadable()
    {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let (batch, sealed) = batch_object(6);
        let mut damaged = sealed.to_vec();
        damaged[7] ^= 1;
        assert!(matches!(
            FreshIndex::decode(&damaged, FreshObjectId::from_raw(batch)),
            Err(FreshObjectError::UnknownMagic(magic)) if &magic == b"IGGYFRS3"
        ));
        store_bytes(store, batch, Bytes::from(damaged)).await;
        store_manifest(store, Some(11)).await;

        let deleted = sweeper
            .delete(vec![batch], floors(Some(11)), TierScope::new().token())
            .await
            .unwrap();

        assert_eq!(deleted.kept, [batch]);
        assert_eq!(deleted.unreadable, [batch]);
        assert!(store.keys().contains(&layout().fresh_key(batch)));
    }

    /// An object that is gone, or empty, holds no index that keeps it.
    #[compio::test]
    async fn given_objects_without_an_index_when_deleting_them_should_delete_them() {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let empty = id(REPLICA, 3);
        store_object(store, &layout().fresh_key(empty), b"").await;

        let deleted = sweeper
            .delete(
                vec![id(REPLICA, 2), empty],
                floors(Some(9)),
                TierScope::new().token(),
            )
            .await
            .unwrap();

        assert_eq!(deleted, FreshDeleted::default());
        assert_eq!(store.keys(), Vec::<String>::new());
    }

    /// An object of one batch of [`proving`] and no proof rows, as a send
    /// that comes after a pause leaves.
    fn batch_object(sequence: u64) -> (u128, Bytes) {
        use iggy_object_store::{FreshBatch, FreshObjectHeader, FreshPartition, SealedFreshObject};

        let object_id = FreshObjectId::from_raw(id(REPLICA, sequence));
        let sealed = SealedFreshObject::seal(
            FreshObjectHeader {
                object_id,
                cluster_uid: 1,
                sealed_at: 1,
            },
            &[FreshPartition {
                namespace: proving().inner(),
                created_revision: REVISION,
                view: 0,
                claimed_first_offset: 10,
                proven_below: 10,
                batches: vec![FreshBatch {
                    blob: b"batch".as_slice(),
                    message_count: 1,
                    origin_timestamp: 0,
                    blob_checksum: iggy_common::calculate_checksum(b"batch"),
                    producer: None,
                }],
                proofs: Vec::new(),
            }],
        )
        .unwrap();
        (object_id.get(), sealed.bytes)
    }

    fn manifest_key() -> String {
        layout().manifest_key(&crate::object_prefix(proving(), REVISION))
    }

    /// A manifest of [`proving`] whose floor is `floor`.
    fn manifest(floor: Option<u64>) -> iggy_object_store::PartitionManifest {
        iggy_object_store::PartitionManifest {
            prefix: crate::object_prefix(proving(), REVISION),
            published_at: 1,
            writer: iggy_object_store::ManifestWriter::default(),
            floor,
            trim_point: None,
            segments_keyed_by_both_offsets: true,
            may_hold_unpublished_whole_batches: false,
            segments: Vec::new(),
        }
    }

    /// Store a manifest of [`proving`] whose floor is `floor`.
    async fn store_manifest(store: &MemoryStore, floor: Option<u64>) {
        put_manifest(store, &manifest(floor)).await;
    }

    /// Store `manifest` under the manifest key of [`proving`].
    async fn put_manifest(store: &MemoryStore, manifest: &iggy_object_store::PartitionManifest) {
        store
            .put(
                &manifest_key(),
                PutBody::from_bytes(manifest.encode()),
                &PutOptions::default(),
            )
            .await
            .unwrap();
    }

    /// An origin recovery refuses a manifest of another partition, and one
    /// whose segments are keyed by their first offset alone, so neither
    /// lists a batch for it. The objects of the partition stay as they do
    /// without a stored manifest.
    #[compio::test]
    async fn given_a_stored_manifest_that_a_recovery_refuses_when_deleting_objects_of_its_partition_should_keep_them()
     {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let (proof, proof_bytes) = proving_object(5, 1, 10, 2);
        let (batch, batch_bytes) = batch_object(6);
        let segment = iggy_object_store::ManifestSegment {
            start_offset: 0,
            end_offset: 11,
            start_timestamp: 0,
            end_timestamp: 0,
            max_timestamp: 0,
            size: 1,
            crc32c: 0,
            hash: [0; 32],
        };
        let refused = [
            (
                iggy_object_store::PartitionManifest {
                    prefix: crate::object_prefix(IggyNamespace::new(1, 1, 1), REVISION),
                    ..manifest(Some(11))
                },
                "of another partition",
            ),
            (
                iggy_object_store::PartitionManifest {
                    segments_keyed_by_both_offsets: false,
                    segments: vec![segment],
                    ..manifest(Some(11))
                },
                "keyed by the first offset alone",
            ),
        ];

        for (manifest, why) in refused {
            put_manifest(store, &manifest).await;
            store_bytes(store, proof, proof_bytes.clone()).await;
            store_bytes(store, batch, batch_bytes.clone()).await;
            let deleted = sweeper
                .delete(
                    vec![proof, batch],
                    floors(Some(11)),
                    TierScope::new().token(),
                )
                .await
                .unwrap();
            assert_eq!(deleted.kept, [proof, batch], "a manifest {why}");
        }
    }

    /// A recovery from the store alone starts at the floor of the stored
    /// manifest, which can be behind the floor this replica committed. An
    /// object of a partition whose stored manifest is behind stays, whether
    /// it holds proof rows or batches, and so does one whose manifest the
    /// store does not give.
    #[compio::test]
    async fn given_a_stored_manifest_behind_the_committed_floor_when_deleting_objects_of_its_partition_should_keep_them_until_it_catches_up()
     {
        let sweeper =
            ExecutorFreshSweeper::new(InlineTierExecutor::new(RefusesReads::default()), layout());
        let store = sweeper.executor().store();
        let (proof, proof_bytes) = proving_object(5, 1, 10, 2);
        let (batch, batch_bytes) = batch_object(6);
        let delete = async || {
            store_bytes(&store.inner, proof, proof_bytes.clone()).await;
            store_bytes(&store.inner, batch, batch_bytes.clone()).await;
            sweeper
                .delete(
                    vec![proof, batch],
                    floors(Some(11)),
                    TierScope::new().token(),
                )
                .await
                .unwrap()
        };

        assert_eq!(delete().await.kept, [proof, batch], "no manifest is stored");
        store_object(&store.inner, &manifest_key(), b"").await;
        assert_eq!(delete().await.kept, [proof, batch], "an empty manifest");
        for floor in [None, Some(9)] {
            store_manifest(&store.inner, floor).await;
            assert_eq!(delete().await.kept, [proof, batch], "{floor:?}");
        }
        store_manifest(&store.inner, Some(11)).await;
        *store.refused_keys.borrow_mut() = manifest_key();
        store.refusal.set(Some(|_| {
            ObjectStoreError::Auth("403 AccessDenied".to_owned())
        }));
        assert_eq!(
            delete().await.kept,
            [proof, batch],
            "the store refuses the read of the manifest"
        );
        store.refusal.set(None);
        assert_eq!(delete().await, FreshDeleted::default());
        assert_eq!(store.inner.keys(), vec![manifest_key()]);
    }
    /// Under a steady stream of writes the stored manifest is behind the
    /// floor this replica committed at every sweep. An object of batches
    /// that a sweep found unnamed at the floor the stored manifest reached
    /// goes once its grace passed. One that proves batches the stored
    /// manifest does not list stays, though the committed floor passed them.
    #[compio::test]
    async fn given_a_stored_manifest_at_the_floor_where_objects_became_unnamed_when_the_floor_moved_on_should_delete_only_those_it_lists_all_of()
     {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let (proof, proof_bytes) = proving_object(5, 1, 10, 6);
        let (batch, batch_bytes) = batch_object(6);
        store_bytes(store, proof, proof_bytes).await;
        store_bytes(store, batch, batch_bytes).await;
        store_manifest(store, Some(11)).await;
        let listed = listing(&[proof, batch]);
        let mut sweep = FreshSweep::default();
        let unnamed = sweep.settle(
            &listed,
            &BTreeSet::new(),
            &mut (*floors(Some(11))).clone(),
            at(100),
            FRESH_OBJECT_GRACE,
        );
        assert_eq!(unnamed.found_unnamed, 2);

        let mut moved_on = (*floors(Some(20))).clone();
        let settled = sweep.settle(
            &listed,
            &BTreeSet::new(),
            &mut moved_on,
            at(100 + FRESH_OBJECT_GRACE.as_secs()),
            FRESH_OBJECT_GRACE,
        );
        assert_eq!(settled.due, [proof, batch]);
        let deleted = sweeper
            .delete(settled.due, Rc::new(moved_on), TierScope::new().token())
            .await
            .unwrap();

        assert_eq!(deleted.kept, [proof], "it proves batches up to 15");
        assert_eq!(deleted.failed, NONE);
        assert!(!store.keys().contains(&layout().fresh_key(batch)));
    }

    /// A delete job reads the manifest of a partition once, for the first of
    /// its objects. When the store refuses that read, every later object of
    /// the partition in the job stays for the same failure, and none counts
    /// as kept for a manifest that is behind.
    #[compio::test]
    async fn given_a_refused_manifest_read_when_deciding_on_later_objects_of_its_partition_should_count_each_as_unread()
     {
        let store = RefusesReads::default();
        let (proof, proof_bytes) = proving_object(5, 1, 10, 2);
        let (batch, batch_bytes) = batch_object(6);
        store_bytes(&store.inner, proof, proof_bytes).await;
        store_bytes(&store.inner, batch, batch_bytes).await;
        store_manifest(&store.inner, Some(11)).await;
        *store.refused_keys.borrow_mut() = manifest_key();
        store.refusal.set(Some(|_| {
            ObjectStoreError::Auth("403 AccessDenied".to_owned())
        }));
        let floors = floors(Some(11));
        let mut manifests = ManifestFloors::default();

        for object in [proof, batch] {
            let decided = retention(&store, &layout(), object, &floors, &mut manifests).await;
            assert!(decided.is_err(), "{object:x}: {decided:?}");
        }
    }

    #[compio::test]
    async fn given_a_moved_empty_partition_with_valid_empty_manifest_when_deleting_abandoned_upload_should_start_grace()
     {
        use iggy_object_store::{FreshBatch, FreshObjectHeader, FreshPartition, SealedFreshObject};

        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let object_id = FreshObjectId::from_raw(id(REPLICA, 5));
        let abandoned = object_id.get();
        let sealed = SealedFreshObject::seal(
            FreshObjectHeader {
                object_id,
                cluster_uid: 1,
                sealed_at: 1,
            },
            &[FreshPartition {
                namespace: proving().inner(),
                created_revision: REVISION,
                view: 0,
                claimed_first_offset: 0,
                proven_below: 0,
                batches: vec![FreshBatch {
                    message_count: 1,
                    origin_timestamp: 1,
                    blob_checksum: 1,
                    producer: None,
                    blob: b"abandoned-batch".as_slice(),
                }],
                proofs: Vec::new(),
            }],
        )
        .unwrap();
        store_bytes(store, abandoned, sealed.bytes).await;
        let prefix = crate::object_prefix(proving(), REVISION);
        let key = layout().manifest_key(&prefix);
        let manifest = PartitionManifest {
            prefix,
            published_at: 1,
            writer: ManifestWriter {
                cluster_uid: 1,
                configuration_epoch: 3,
                view: 0,
            },
            floor: None,
            trim_point: None,
            segments_keyed_by_both_offsets: true,
            may_hold_unpublished_whole_batches: false,
            segments: Vec::new(),
        };
        let mut options = PutOptions::default();
        let _: Option<String> = options
            .metadata
            .insert(PRIOR_CONFIGURATION_END.to_owned(), "0".to_owned());
        store
            .put(&key, PutBody::from_bytes(manifest.encode()), &options)
            .await
            .unwrap();

        let mut floors = ProofFloors::default();
        floors.retain_remote(proving(), REVISION, 3);
        let first = sweeper
            .delete(
                vec![abandoned],
                Rc::new(floors.clone()),
                TierScope::new().token(),
            )
            .await
            .unwrap();
        assert_eq!(first.covered, vec![abandoned]);
        assert_eq!(first.kept, vec![abandoned]);

        // A non-zero prior_end still keeps the object even on an empty manifest.
        let _: Option<String> = options
            .metadata
            .insert(PRIOR_CONFIGURATION_END.to_owned(), "1".to_owned());
        store
            .put(&key, PutBody::from_bytes(manifest.encode()), &options)
            .await
            .unwrap();
        let blocked = sweeper
            .delete(vec![abandoned], Rc::new(floors), TierScope::new().token())
            .await
            .unwrap();
        assert_eq!(blocked.covered, Vec::<u128>::new());
        assert_eq!(blocked.kept, vec![abandoned]);
    }

    #[compio::test]
    async fn given_an_unreadable_fresh_object_when_remote_floors_exist_should_report_unreadable_once()
     {
        let sweeper = sweeper();
        let store = sweeper.executor().store();
        let corrupt = id(REPLICA, 9);
        let gone = id(REPLICA, 10);
        store_object(store, &layout().fresh_key(corrupt), b"not-a-fresh-index").await;
        let mut floors = ProofFloors::default();
        floors.retain_remote(proving(), REVISION, 3);

        let result = sweeper
            .delete(
                vec![corrupt, gone],
                Rc::new(floors),
                TierScope::new().token(),
            )
            .await
            .unwrap();
        assert_eq!(result.failed, Vec::<u128>::new());
        assert_eq!(result.kept, vec![corrupt]);
        assert_eq!(result.unreadable, vec![corrupt]);

        let mut sweep = FreshSweep::default();
        let _: Vec<u128> = due(&mut sweep, &listing(&[corrupt]), at(100));
        assert_eq!(sweep.note_unreadable(&result.unreadable), vec![corrupt]);
        assert_eq!(
            sweep.note_unreadable(&result.unreadable),
            Vec::<u128>::new()
        );
        assert_eq!(sweep.unreadable_count(), 1);
    }
}
