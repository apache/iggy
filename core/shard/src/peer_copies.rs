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

//! The copies that this cluster keeps of the published segments of the geo
//! peers whose entry sets `keep_copy`, in its own store.
//!
//! Every `[geo] manifest_poll_interval`, shard 0 hands each shard the
//! shadow partitions it owns whose primary this node is, of the peers that
//! keep a copy, see [`LifecycleFrame::PeerCopyPass`]. The listing of the
//! peer's manifests has no part in it, so a pass runs while the peer does not
//! answer and after its origin retired.
//!
//! A peer manifest that the primary of a shadow partition reads and the
//! partition takes starts a pass at once, beside its commit, see
//! [`IggyShard::on_peer_manifest_taken`]. A pass is a [`CopyPass`] in a
//! detached task, one at a time per partition, and the next one follows at
//! once while it copied a segment. It copies the segments of the newest
//! manifest from the peer's store into the copy root of this cluster's
//! store, and drops and deletes the ones that left. A segment leaves the
//! copy only with a trim of the peer's manifest, or once the rewind to the
//! successor of an origin recovery drops it from the shadow partition, so
//! the copy holds every segment the shadow partition lists, also while the
//! origin is down. The first pass reads the copy manifest, so a new primary,
//! or a node rebuilt on empty disks, finds the copy without the peer. Writes
//! run only while the node passes the identity check of its own store:
//! losing it cancels the passes in flight.
//!
//! The partition serves what the copy manifest lists, see
//! [`partitions::PeerCopyReads`], and a segment that waited for its copy
//! past [`COPY_STALL_BOUND`] from the peer's store. A partition whose
//! primary moved away forgets its copy here, and reads the peer's store
//! until its new primary's first pass read the manifest again.
//!
//! The sweep of removed copies runs on the metadata primary, which may not
//! be this node and may select other topics during a rolling change of
//! `keep_copy_topics`. It stores a removal marker, waits
//! [`removal_fence`], and only then deletes. A pass reads the marker at
//! least every [`REMOVAL_CHECK_INTERVAL`], and a copy whose last read is
//! [`REMOVAL_CHECK_BOUND`] old, or that found the marker, is not read any
//! more: the partition reads the peer's store until a pass reads the copy
//! manifest again and finds no marker.

mod pass;
#[cfg(test)]
mod tests;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use consensus::PartitionsHandle;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::IggyTimestamp;
use iggy_object_store::{
    ComposeSource, CopiedObject, CopySource, KeyLayout, ListRequest, MAX_KEYS_PER_REQUEST,
    ObjectStore, ObjectStoreError, PartitionManifest, PutBody, PutMode, PutOptions, TierExecutor,
    TierJobClass, TierJobRequest, TierScopeToken,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use partitions::{LONG_TERM_DELETE_DELAY, ReadCache, RemoteSegments, StoreSlot};
use server_common::sharding::IggyNamespace;

use crate::peers::SharedPeerStatus;
use crate::shards_table::ShardsTable;
use crate::{IggyShard, LifecycleFrame, ShardFrame};

pub use pass::{
    ComposeFallback, CopyFallback, CopyPass, CopyPassOutcome, CopyProbe, HeldCopy, OnCopyAnswer,
    PassProgress, PassScopes, PeerAdmits, PeerCopyStore, PeerReads, PendingDelete,
    SEGMENTS_PER_PASS, ServerSide, ServerSideCopy,
};

/// How long a new segment may wait for its copy before its shadow
/// partition serves it from the peer's store anyway, so a copy that keeps
/// failing never stops the shadow.
pub const COPY_STALL_BOUND: Duration = Duration::from_secs(30);

/// How often a pass reads whether the removal of the copy it holds started.
pub const REMOVAL_CHECK_INTERVAL: Duration = Duration::from_mins(1);

/// How long after its last read of the removal marker the partition still
/// reads the copy. Longer than [`REMOVAL_CHECK_INTERVAL`], so one failed
/// read does not stop the reads.
pub const REMOVAL_CHECK_BOUND: Duration = Duration::from_mins(3);

/// What a removal marker holds. Not empty: a ranged read of an empty object
/// fails on some stores.
pub const REMOVAL_MARKER_BODY: &[u8] = b"removing";

/// How long the sweep of removed copies waits after it stored the removal
/// marker of a copy before it deletes the copy's objects.
///
/// With passes handed out every `manifest_poll_interval`, every primary that
/// read the copy stopped by then, and the polls planned before that ended.
#[must_use]
pub fn removal_fence(manifest_poll_interval: Duration) -> Duration {
    REMOVAL_CHECK_BOUND + manifest_poll_interval + LONG_TERM_DELETE_DELAY
}

/// Added to the cache slot of a peer for the reads of its copy, which are
/// reads of this node's own store under other keys.
pub const PEER_COPY_SLOTS: u8 = 0x80;

/// How long the passes of a peer stream every object after a refusal.
///
/// After the store refused a copy inside it, the passes try one again only
/// once this passed. A refusal for the permissions of a bucket ends only when
/// an operator changes them.
pub const SERVER_SIDE_COPY_RETRY: Duration = Duration::from_mins(15);

/// A shadow partition whose copy a shard keeps, as shard 0 hands it out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerCopyTarget {
    /// The shadow partition in this cluster.
    pub namespace: IggyNamespace,
    /// Its incarnation in this cluster.
    pub created_revision: u64,
    /// The origin name of the peer whose log the partition follows.
    pub origin: String,
}

/// What a copy pass hands back to the pump.
#[derive(Debug)]
pub struct FinishedPeerCopy {
    pub(crate) namespace: IggyNamespace,
    pub(crate) created_revision: u64,
    /// The peer whose segments the pass copied.
    pub(crate) origin: String,
    /// Which pass of the partition this was.
    pub pass: u64,
    pub(crate) outcome: CopyPassOutcome,
}

/// Names the pass in flight that read or stored a version of the copy
/// manifest of its shadow partition.
#[derive(Debug, Clone, Copy)]
pub struct StoredPeerCopy {
    pub(crate) namespace: IggyNamespace,
    pub(crate) created_revision: u64,
    pub(crate) pass: u64,
}

/// What this shard knows of the copies of the shadow partitions whose
/// primary it is.
#[derive(Default)]
pub struct PeerCopies {
    store: RefCell<Option<Rc<dyn PeerCopyStore>>>,
    /// Whether the node passes the identity check of its own store, which
    /// writes need.
    writes: Cell<bool>,
    partitions: RefCell<HashMap<IggyNamespace, CopiedPartition>>,
    /// Where the passes read each peer's objects, by origin, for the peers
    /// that keep a copy.
    sources: RefCell<Vec<(String, Rc<dyn PeerReads>)>>,
    /// Results whose frame the inbox refused.
    pub(crate) undelivered: Rc<RefCell<Vec<FinishedPeerCopy>>>,
    passes: Cell<u64>,
    /// By origin, what the passes learned of copies inside the store.
    probes: RefCell<HashMap<String, Rc<CopyProbe>>>,
    /// Per origin, the segments the copies here lack, summed over their
    /// partitions.
    behind: RefCell<BTreeMap<String, usize>>,
}

impl PeerCopies {
    /// How the next pass of a peer copies, at `now`: inside the store from
    /// `source`, unless it takes no such copy or refused one lately. The
    /// passes of one peer share what they learn of such copies.
    fn server_side(
        &self,
        origin: &str,
        source: Option<&CopySource>,
        admits: PeerAdmits,
        now: u64,
    ) -> ServerSideCopy {
        let Some(source) = source else {
            return ServerSideCopy::Skip(CopyFallback::Unsupported);
        };
        let probe = Rc::clone(
            self.probes
                .borrow_mut()
                .entry(origin.to_owned())
                .or_default(),
        );
        if let Some(fallback) = probe.refusal(now) {
            return ServerSideCopy::Skip(fallback);
        }
        ServerSideCopy::Try(ServerSide {
            source: source.clone(),
            probe,
            admits,
        })
    }
}

/// Whether the node runs jobs on the store of the peer `origin` now.
fn peer_admits(origin: &str, status: SharedPeerStatus) -> PeerAdmits {
    let origin = origin.to_owned();
    Rc::new(move || {
        if status.get().serves_jobs() {
            Ok(())
        } else {
            Err(ObjectStoreError::Unavailable(format!(
                "this node runs no job on geo peer {origin} now"
            )))
        }
    })
}

struct CopiedPartition {
    origin: String,
    created_revision: u64,
    /// The newest peer manifest that the primary read and the partition
    /// takes, which may not have committed yet.
    read: Option<PartitionManifest>,
    /// The copy manifest as stored, `None` until a pass read it.
    held: Option<HeldCopy>,
    /// When a pass last found no removal marker of the copy `held`
    /// describes, in microseconds since the Unix epoch.
    removal_checked_at: Option<u64>,
    /// The copy manifest whose segments the partition reads from the copy.
    /// It outlives `held` while the node may not write to its store, since
    /// no primary deletes a segment that the committed peer manifest lists,
    /// until no pass read the removal marker for [`REMOVAL_CHECK_BOUND`].
    installed: Option<PartitionManifest>,
    pending: Vec<PendingDelete>,
    /// The segments, by first and last offset, whose copy failed in a pass
    /// and that the copy still lacks, with the number of the pass that last
    /// failed each.
    failing: BTreeMap<(u64, u64), u64>,
    running: Option<RunningPass>,
    /// A newer manifest came while a pass ran: run another once it ends.
    again: bool,
    /// Since when, in microseconds since the Unix epoch, each wanted or
    /// committed segment the copy lacks has waited, by first and last
    /// offset.
    waiting: BTreeMap<(u64, u64), u64>,
    /// The segments that waited past [`COPY_STALL_BOUND`], which polls read
    /// from the peer's store.
    exposed: BTreeSet<(u64, u64)>,
}

/// The pass in flight on a partition.
struct RunningPass {
    id: u64,
    /// Cancelled as this drops.
    scopes: Rc<PassScopes>,
    progress: Rc<PassProgress>,
    /// The partition read nothing from the copy when the pass started.
    first: bool,
}

impl Drop for RunningPass {
    fn drop(&mut self) {
        self.scopes.cancel();
    }
}

impl PeerCopies {
    fn set_writes(&self, writes: bool) {
        self.writes.set(writes);
        if writes {
            return;
        }
        for copy in self.partitions.borrow_mut().values_mut() {
            copy.end_pass();
            copy.again = false;
            copy.held = None;
            copy.pending.clear();
        }
    }
}

impl CopiedPartition {
    fn of(target: &PeerCopyTarget) -> Self {
        Self {
            origin: target.origin.clone(),
            created_revision: target.created_revision,
            read: None,
            held: None,
            removal_checked_at: None,
            installed: None,
            pending: Vec::new(),
            failing: BTreeMap::new(),
            running: None,
            again: false,
            waiting: BTreeMap::new(),
            exposed: BTreeSet::new(),
        }
    }

    /// Follow the committed manifest once it went past the newest one read.
    fn forget_passed_read(&mut self, committed: Option<&PartitionManifest>) {
        let reach = |manifest: &PartitionManifest| (manifest.trim_point, manifest.floor);
        let passed = self
            .read
            .as_ref()
            .zip(committed)
            .is_some_and(|(read, committed)| reach(committed) > reach(read));
        if passed {
            self.read = None;
        }
    }

    /// Whether the last read of the removal marker, by the pass in flight
    /// too, is too old at `now` for the partition to read the copy.
    fn removal_lapsed(&self, now: u64) -> bool {
        let bound = u64::try_from(REMOVAL_CHECK_BOUND.as_micros()).unwrap_or(u64::MAX);
        let running = self
            .running
            .as_ref()
            .and_then(|pass| pass.progress.checked());
        self.removal_checked_at
            .max(running)
            .is_none_or(|checked_at| now.saturating_sub(checked_at) >= bound)
    }

    /// Read what the newest copy manifest lists: the one that the pass in
    /// flight read or stored, or else the one held by the last pass.
    fn install_newest(&mut self) {
        let stored = self.running.as_ref().map(|pass| pass.progress.stored());
        let newest = stored
            .as_ref()
            .and_then(|stored| stored.as_ref())
            .or_else(|| self.held.as_ref().map(|held| &held.manifest));
        if newest.is_some() && self.installed.as_ref() != newest {
            self.installed = newest.cloned();
        }
    }

    /// Keep what the pass in flight told the shard, whose frame may still
    /// wait, and cancel what is left of the pass.
    fn end_pass(&mut self) {
        self.install_newest();
        if let Some(pass) = self.running.take() {
            self.removal_checked_at = self.removal_checked_at.max(pass.progress.checked());
        }
    }

    /// The segments the copy lacks that polls read from the peer's store:
    /// the ones that waited too long, and all of them while the first pass
    /// runs, as before it started.
    fn read_from_peer(&self) -> Vec<(u64, u64)> {
        if self.running.as_ref().is_some_and(|pass| pass.first) {
            return self.waiting.keys().copied().collect();
        }
        self.exposed.iter().copied().collect()
    }

    /// Stop reading the copy when the last read of its removal marker is
    /// too old at `now`. Returns whether it stopped.
    fn forget_lapsed(&mut self, now: u64) -> bool {
        if self.installed.is_none() || !self.removal_lapsed(now) {
            return false;
        }
        self.held = None;
        self.installed = None;
        self.pending.clear();
        true
    }

    /// The segments, by first and last offset, of `wanted` and of `committed`
    /// that the copy lacks. Polls ask for the committed ones, also for one
    /// that `wanted` merged into another before the merge committed.
    fn lacking(
        &self,
        wanted: &PartitionManifest,
        committed: Option<&PartitionManifest>,
    ) -> BTreeSet<(u64, u64)> {
        let held = self
            .installed
            .as_ref()
            .map_or(&[][..], |installed| &installed.segments[..]);
        [Some(wanted), committed]
            .into_iter()
            .flatten()
            .flat_map(|manifest| pass::lacking(&manifest.segments, held))
            .map(|segment| (segment.start_offset, segment.end_offset))
            .collect()
    }

    /// Note at `now` that the copy lacks the segments `lacking`, and expose
    /// the ones that waited past `bound`. Returns the ones exposed by this
    /// call.
    fn observe(
        &mut self,
        lacking: BTreeSet<(u64, u64)>,
        now: u64,
        bound: Duration,
    ) -> Vec<(u64, u64)> {
        self.waiting.retain(|segment, _| lacking.contains(segment));
        self.exposed.retain(|segment| lacking.contains(segment));
        self.failing.retain(|segment, _| lacking.contains(segment));
        let bound = u64::try_from(bound.as_micros()).unwrap_or(u64::MAX);
        let mut exposed = Vec::new();
        for segment in lacking {
            let since = *self.waiting.entry(segment).or_insert(now);
            if now.saturating_sub(since) >= bound && self.exposed.insert(segment) {
                exposed.push(segment);
            }
        }
        exposed
    }
}

/// A pass that [`IggyShard::on_peer_copy_pass`] starts once it let go of the
/// partitions.
struct StartedCopy {
    namespace: IggyNamespace,
    created_revision: u64,
    origin: String,
    pass_id: u64,
    pass: CopyPass,
    objects: Option<Rc<dyn PeerReads>>,
    scopes: Rc<PassScopes>,
}

/// [`PeerCopyStore`] over the tier service of this node's own store.
///
/// Copies, and the joins of merged segments, run in
/// [`TierJobClass::PeerCopy`], the small reads that decide what a partition
/// serves in [`TierJobClass::PeerCopyControl`], the reads of the removal
/// markers in [`TierJobClass::PeerCopyMarker`], the listings in
/// [`TierJobClass::PeerCopyListing`], the writes of the manifest versions and
/// the removal markers in [`TierJobClass::PeerCopyVersion`], and the streamed
/// puts, whose bytes pass through the node, in [`TierJobClass::Upload`].
pub struct ExecutorPeerCopyStore<E> {
    executor: E,
    layout: KeyLayout,
}

impl<E> ExecutorPeerCopyStore<E> {
    /// A copy store whose jobs run on `executor`, the tier service of this
    /// node's own store, under the root that `layout` describes.
    #[must_use]
    pub const fn new(executor: E, layout: KeyLayout) -> Self {
        Self { executor, layout }
    }
}

impl<E: TierExecutor> ExecutorPeerCopyStore<E> {
    /// The whole object under `key`, read by a job of `class`.
    fn get_as<'a>(
        &'a self,
        class: TierJobClass,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<Bytes>, ObjectStoreError>> {
        let request = TierJobRequest::new(class, token.clone());
        let key = key.to_owned();
        let job = self.executor.submit(request, move |store| async move {
            match ObjectStore::get_range(&*store, &key, 0..u64::MAX).await {
                Ok(range) => Ok(Some(range.bytes)),
                Err(ObjectStoreError::NotFound { .. }) => Ok(None),
                Err(error) => Err(error),
            }
        });
        async move {
            job.await
                .unwrap_or_else(|cancelled| Err(cancelled_error(&cancelled)))
        }
        .boxed_local()
    }
}

impl<E: TierExecutor + Clone + 'static> PeerCopyStore for ExecutorPeerCopyStore<E> {
    fn layout(&self) -> &KeyLayout {
        &self.layout
    }

    fn get<'a>(
        &'a self,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<Bytes>, ObjectStoreError>> {
        self.get_as(TierJobClass::PeerCopyControl, key, token)
    }

    fn get_marker<'a>(
        &'a self,
        key: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Option<Bytes>, ObjectStoreError>> {
        self.get_as(TierJobClass::PeerCopyMarker, key, token)
    }

    fn create_then<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        on_stored: Box<dyn FnOnce()>,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        let request = TierJobRequest::new(TierJobClass::PeerCopyVersion, token.clone())
            .with_bytes(body.len());
        let key = key.to_owned();
        let options = PutOptions {
            mode: PutMode::IfAbsent,
            ..PutOptions::default()
        };
        let job = self.executor.submit(request, move |store| async move {
            ObjectStore::put(&*store, &key, body, &options)
                .await
                .map(|_stored| on_stored())
        });
        async move {
            job.await
                .unwrap_or_else(|cancelled| Err(cancelled_error(&cancelled)))
        }
        .boxed_local()
    }

    fn put<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        crc32c: Option<u32>,
        admits: &'a PeerAdmits,
        on_stored: Box<dyn FnOnce()>,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        let request =
            TierJobRequest::new(TierJobClass::Upload, token.clone()).with_bytes(body.len());
        let key = key.to_owned();
        let admits = Rc::clone(admits);
        let options = PutOptions {
            crc32c,
            ..PutOptions::default()
        };
        let job = self.executor.submit(request, move |store| async move {
            admits()?;
            ObjectStore::put(&*store, &key, body, &options)
                .await
                .map(|_stored| on_stored())
        });
        async move {
            job.await
                .unwrap_or_else(|cancelled| Err(cancelled_error(&cancelled)))
        }
        .boxed_local()
    }

    fn list<'a>(
        &'a self,
        prefix: &'a str,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<Vec<String>, ObjectStoreError>> {
        async move {
            let mut keys = Vec::new();
            let mut next: Option<String> = None;
            loop {
                let job_request = TierJobRequest::new(TierJobClass::PeerCopyListing, token.clone());
                let page_prefix = prefix.to_owned();
                let continuation = next.clone();
                let page = self
                    .executor
                    .submit(job_request, move |store| async move {
                        let first = ListRequest::new(&page_prefix);
                        let request = continuation
                            .as_deref()
                            .map_or(first, |after| first.after(after));
                        ObjectStore::list(&*store, &request).await
                    })
                    .await
                    .unwrap_or_else(|cancelled| Err(cancelled_error(&cancelled)))?;
                keys.extend(page.objects.into_iter().map(|object| object.key));
                match page.next {
                    Some(after) => next = Some(after),
                    None => return Ok(keys),
                }
            }
        }
        .boxed_local()
    }

    fn delete<'a>(
        &'a self,
        keys: &'a [String],
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        async move {
            for batch in keys.chunks(MAX_KEYS_PER_REQUEST) {
                let request = TierJobRequest::new(TierJobClass::Delete, token.clone());
                let batch = batch.to_vec();
                let outcome = self
                    .executor
                    .submit(request, move |store| async move {
                        ObjectStore::delete(&*store, &batch).await
                    })
                    .await
                    .unwrap_or_else(|cancelled| Err(cancelled_error(&cancelled)))?;
                if let Some(failure) = outcome.failed.into_iter().next() {
                    return Err(failure.error);
                }
            }
            Ok(())
        }
        .boxed_local()
    }

    fn reads(
        &self,
        layout: KeyLayout,
        cache: Option<&Rc<ReadCache>>,
        slot: StoreSlot,
    ) -> RemoteSegments {
        RemoteSegments::peer_copy(self.executor.clone(), layout, cache, slot)
    }

    fn copy<'a>(
        &'a self,
        source: &'a CopySource,
        from: &'a str,
        to: &'a str,
        size: u64,
        admits: &'a PeerAdmits,
        on_answer: OnCopyAnswer,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<CopiedObject, ObjectStoreError>> {
        let request = TierJobRequest::new(TierJobClass::PeerCopy, token.clone());
        let (source, from, to) = (source.clone(), from.to_owned(), to.to_owned());
        let admits = Rc::clone(admits);
        let job = self.executor.submit(request, move |store| async move {
            let copied =
                ObjectStore::copy_from_admitted(&*store, &source, &from, &to, size, &*admits).await;
            on_answer(copied.as_ref());
            copied
        });
        async move {
            job.await
                .unwrap_or_else(|cancelled| Err(cancelled_error(&cancelled)))
        }
        .boxed_local()
    }

    fn compose<'a>(
        &'a self,
        sources: Vec<ComposeSource>,
        to: &'a str,
        len: u64,
        crc32c: u32,
        admits: &'a PeerAdmits,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        let request = TierJobRequest::new(TierJobClass::PeerCopy, token.clone());
        let to = to.to_owned();
        let admits = Rc::clone(admits);
        let job = self.executor.submit(request, move |store| async move {
            admits()?;
            ObjectStore::compose(&*store, &sources, &to, len, crc32c, &*admits).await
        });
        async move {
            job.await
                .unwrap_or_else(|cancelled| Err(cancelled_error(&cancelled)))
        }
        .boxed_local()
    }
}

fn cancelled_error(cancelled: &impl std::fmt::Display) -> ObjectStoreError {
    ObjectStoreError::Transport(cancelled.to_string())
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + Clone + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Give this shard the node's own store for the copies of its peers'
    /// segments, and the reads of each copy to the partitions here.
    pub fn set_peer_copy_store(&self, store: Rc<dyn PeerCopyStore>)
    where
        B: Unpin,
    {
        *self.peer_copies.store.borrow_mut() = Some(store);
        self.refresh_peer_copy_reads();
    }

    /// The node's own store for the copies of its peers' segments, while the
    /// node may write to it: it passes the identity check of that store.
    #[must_use]
    pub fn peer_copy_store(&self) -> Option<Rc<dyn PeerCopyStore>> {
        self.peer_copies
            .store
            .borrow()
            .clone()
            .filter(|_| self.peer_copies.writes.get())
    }

    /// Let the copy passes write to the node's own store, while the node
    /// passes the identity check of that store, or stop them. Stopping
    /// cancels the passes in flight, so none writes or deletes after it, and
    /// the next pass reads the copy manifest again.
    pub fn set_peer_copy_writes(&self, writes: bool) {
        self.peer_copies.set_writes(writes);
    }

    /// Hand the partitions here the reads of the copy of each peer that
    /// keeps one, through the shard's cache.
    pub(crate) fn refresh_peer_copy_reads(&self)
    where
        B: Unpin,
    {
        let partitions = self.plane.partitions();
        *self.peer_copies.sources.borrow_mut() = self
            .peer_stores()
            .iter()
            .filter(|peer| peer.keeps_copy())
            .map(|peer| (peer.origin().to_owned(), peer.copy_objects()))
            .collect();
        let behind = self.peer_copies.behind.borrow();
        for (origin, _) in self.peer_copies.sources.borrow().iter() {
            let total = behind.get(origin).copied().unwrap_or_default();
            self.metrics.set_peer_copy_behind(origin, total);
        }
        drop(behind);
        let Some(store) = self.peer_copies.store.borrow().clone() else {
            partitions.set_peer_copy_remote_segments(Vec::new());
            return;
        };
        let cache = partitions.read_cache();
        let reads = self
            .peer_stores()
            .iter()
            .zip(1..=u8::MAX)
            .filter(|(peer, _)| peer.keeps_copy())
            .filter_map(|(peer, slot)| {
                let layout = store.layout().peer_copy_root(peer.origin()).ok()?;
                let reads = store
                    .reads(layout, cache.as_ref(), StoreSlot(PEER_COPY_SLOTS | slot))
                    .with_runtime(Rc::new(self.bus.clone()))
                    .with_index_files(peer.index_files());
                Some((peer.origin().to_owned(), Rc::new(reads)))
            })
            .collect();
        partitions.set_peer_copy_remote_segments(reads);
    }

    /// Hand shard `shard` the shadow partitions whose copy it keeps. A
    /// refused frame is picked up by the next pass of shard 0.
    pub fn send_peer_copy_pass(
        &self,
        shard: u16,
        now: IggyTimestamp,
        targets: Vec<PeerCopyTarget>,
    ) {
        let Some(sender) = self.senders.get(usize::from(shard)) else {
            return;
        };
        // Shard 0 hands the passes out again every `manifest_poll_interval`.
        let _: Option<()> = sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::PeerCopyPass {
                now,
                targets,
            }))
            .ok();
    }

    /// Take the shadow partitions whose copy this shard keeps: start a pass
    /// on each whose primary this replica is and that runs none, expose the
    /// segments that waited too long for theirs, and forget the copies of the
    /// partitions that are not targets any more.
    pub(crate) fn on_peer_copy_pass(&self, now: IggyTimestamp, targets: Vec<PeerCopyTarget>) {
        let undelivered = std::mem::take(&mut *self.peer_copies.undelivered.borrow_mut());
        for finished in undelivered {
            self.on_peer_copy_finished(finished);
        }
        let targets: BTreeMap<IggyNamespace, PeerCopyTarget> = targets
            .into_iter()
            .map(|target| (target.namespace, target))
            .collect();
        let peers = self.peer_stores();
        let mut started_copies = Vec::new();
        {
            let partitions = self.plane.partitions();
            let mut copies = self.peer_copies.partitions.borrow_mut();
            copies.retain(|namespace, copy| {
                let kept = targets.get(namespace).is_some_and(|target| {
                    target.created_revision == copy.created_revision && target.origin == copy.origin
                });
                if !kept {
                    let _: bool =
                        partitions.set_peer_copy(namespace, copy.created_revision, None, &[]);
                    self.note_peer_copy_behind(&copy.origin, copy.waiting.len(), 0);
                }
                kept
            });
            for target in targets.values() {
                let primary = partitions
                    .get_by_ns(&target.namespace)
                    .filter(|partition| partition.created_revision() == target.created_revision)
                    .is_some_and(|partition| {
                        partition.peer_log().is_some() && partition.state_machines_current()
                    });
                let keeps_copy = peers
                    .get(&target.origin)
                    .is_some_and(crate::peers::PeerStore::keeps_copy);
                if !primary || !keeps_copy {
                    if let Some(copy) = copies.remove(&target.namespace) {
                        let _: bool = partitions.set_peer_copy(
                            &target.namespace,
                            copy.created_revision,
                            None,
                            &[],
                        );
                        self.note_peer_copy_behind(&copy.origin, copy.waiting.len(), 0);
                    }
                    continue;
                }
                let copy = copies
                    .entry(target.namespace)
                    .or_insert_with(|| CopiedPartition::of(target));
                started_copies.extend(self.next_peer_copy(target.namespace, copy, now, true));
            }
        }
        for started in started_copies {
            self.spawn_peer_copy(started);
        }
    }

    /// Copy the new segments of `manifest`, a peer manifest that the primary
    /// of `namespace` read and its partition takes, at once: the shadow
    /// serves them once the copy holds them, so the copy cannot wait for the
    /// next hand-out of shard 0.
    pub(crate) fn on_peer_manifest_taken(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        manifest: &PartitionManifest,
    ) {
        let now = IggyTimestamp::from(self.bus.realtime_micros());
        let started = {
            let mut copies = self.peer_copies.partitions.borrow_mut();
            let Some(copy) = copies
                .get_mut(&namespace)
                .filter(|copy| copy.created_revision == created_revision)
            else {
                return;
            };
            copy.read = Some(manifest.clone());
            self.next_peer_copy(namespace, copy, now, true)
        };
        if let Some(started) = started {
            self.spawn_peer_copy(started);
        }
    }

    /// Bring what the partition reads of `copy` up to date at `now`, and,
    /// when `start` says so, the pass to start on it, if one may start: none
    /// runs, and the node may write to its store. With a pass running, the
    /// next one starts once it ends.
    fn next_peer_copy(
        &self,
        namespace: IggyNamespace,
        copy: &mut CopiedPartition,
        now: IggyTimestamp,
        start: bool,
    ) -> Option<StartedCopy> {
        let partitions = self.plane.partitions();
        // Without writes no pass copies what the copy lacks, so polls read
        // it from the peer's store at once.
        let bound = if self.peer_copy_store().is_some() {
            COPY_STALL_BOUND
        } else {
            Duration::ZERO
        };
        let behind_before = copy.waiting.len();
        let newly_exposed = {
            let partition = partitions
                .get_by_ns(&namespace)
                .filter(|partition| partition.created_revision() == copy.created_revision)?;
            let committed = partition.committed_peer_manifest();
            copy.forget_passed_read(committed);
            copy.install_newest();
            let wanted = partition.peer_copy_wanted(copy.read.as_ref())?;
            let lacking = copy.lacking(wanted, committed);
            copy.observe(lacking, now.as_micros(), bound)
        };
        self.note_peer_copy_behind(&copy.origin, behind_before, copy.waiting.len());
        for (start_offset, end_offset) in newly_exposed {
            self.metrics.record_peer_copy_exposed(&copy.origin);
            tracing::warn!(
                shard = self.id,
                namespace_raw = namespace.inner(),
                origin = copy.origin,
                start_offset,
                end_offset,
                "a segment of the geo peer could not be copied in time; its shadow partition \
                 serves it from the peer's store"
            );
        }
        if copy.forget_lapsed(now.as_micros()) {
            tracing::debug!(
                shard = self.id,
                namespace_raw = namespace.inner(),
                origin = copy.origin,
                "no pass read the removal marker of the copy in time; the shadow partition \
                 reads the peer's store until a pass reads the copy again"
            );
            let _: bool = partitions.set_peer_copy(&namespace, copy.created_revision, None, &[]);
        }
        if let Some(installed) = copy.installed.as_ref() {
            let _: bool = partitions.set_peer_copy(
                &namespace,
                copy.created_revision,
                Some(installed),
                &copy.read_from_peer(),
            );
        }
        if !start {
            return None;
        }
        self.start_peer_copy(namespace, copy, now)
    }

    /// The pass to start on `copy` at `now`, if one may start: none runs,
    /// and the node may write to its store and does not stop. With a pass
    /// running, the next one starts once it ends.
    fn start_peer_copy(
        &self,
        namespace: IggyNamespace,
        copy: &mut CopiedPartition,
        now: IggyTimestamp,
    ) -> Option<StartedCopy> {
        if copy.running.is_some() {
            copy.again = true;
            return None;
        }
        // The exit of the process would cut its requests.
        if self.shutting_down.get() {
            return None;
        }
        let store = self.peer_copy_store()?;
        let partition = self.plane.partitions().get_by_ns(&namespace)?;
        let wanted = partition.peer_copy_wanted(copy.read.as_ref())?.clone();
        let committed = partition.committed_peer_manifest().cloned();
        let copy_root = store.layout().peer_copy_root(&copy.origin).ok()?;
        let peer = self.peer_stores();
        let peer = peer.get(&copy.origin)?;
        let server_side = self.peer_copies.server_side(
            &copy.origin,
            peer.copy_source(),
            peer_admits(&copy.origin, peer.shared_status().clone()),
            now.as_micros(),
        );
        let pass_id = self.peer_copies.passes.get().wrapping_add(1);
        self.peer_copies.passes.set(pass_id);
        let scopes = Rc::<PassScopes>::default();
        let progress = Rc::new(self.pass_progress(namespace, copy.created_revision, pass_id));
        let started = StartedCopy {
            namespace,
            created_revision: copy.created_revision,
            origin: copy.origin.clone(),
            pass_id,
            pass: CopyPass {
                peer_root: peer.layout().clone(),
                copy_root,
                wanted,
                committed,
                held: copy.held.clone(),
                pending: copy.pending.clone(),
                failing: copy.failing.clone(),
                removal_checked_at: copy.removal_checked_at,
                progress: Rc::clone(&progress),
                now: now.as_micros(),
                runtime: Rc::new(self.bus.clone()),
                grace: LONG_TERM_DELETE_DELAY,
                segments_per_pass: SEGMENTS_PER_PASS,
                server_side,
            },
            objects: peer
                .status()
                .serves_jobs()
                .then(|| self.peer_copy_objects(&copy.origin))
                .flatten(),
            scopes: Rc::clone(&scopes),
        };
        copy.again = false;
        copy.running = Some(RunningPass {
            id: pass_id,
            scopes,
            progress,
            first: copy.installed.is_none(),
        });
        Some(started)
    }

    /// The progress of the pass `pass`, whose stored versions a frame hands
    /// to [`Self::on_peer_copy_stored`].
    fn pass_progress(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        pass: u64,
    ) -> PassProgress {
        let sender = self.senders.get(usize::from(self.id)).cloned();
        let stored = StoredPeerCopy {
            namespace,
            created_revision,
            pass,
        };
        PassProgress::new(move || {
            let frame = ShardFrame::lifecycle(LifecycleFrame::PeerCopyStored(stored));
            // The next frame of the partition's copy reads the progress too.
            sender
                .as_ref()
                .is_some_and(|sender| sender.try_send(frame).is_ok())
        })
    }

    /// Where the copy passes read the objects of the peer `origin`.
    fn peer_copy_objects(&self, origin: &str) -> Option<Rc<dyn PeerReads>> {
        self.peer_copies
            .sources
            .borrow()
            .iter()
            .find(|(peer, _)| peer == origin)
            .map(|(_, objects)| Rc::clone(objects))
    }

    fn spawn_peer_copy(&self, started: StartedCopy) {
        let StartedCopy {
            namespace,
            created_revision,
            origin,
            pass_id,
            pass,
            objects,
            scopes,
        } = started;
        let Some(sender) = self.senders.get(self.id as usize).cloned() else {
            return;
        };
        let Some(store) = self.peer_copies.store.borrow().clone() else {
            return;
        };
        let undelivered = Rc::clone(&self.peer_copies.undelivered);
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        self.bus.spawn(async move {
            let progress = Rc::clone(&pass.progress);
            let outcome = pass.run(&*store, objects, &scopes).await;
            let finished_copy = Box::new(FinishedPeerCopy {
                namespace,
                created_revision,
                origin,
                pass: pass_id,
                outcome,
            });
            let frame = ShardFrame::lifecycle(LifecycleFrame::PeerCopyFinished(finished_copy));
            // The partition starts no other pass until it sees this result,
            // so a refused frame must not lose it.
            match sender.try_send(frame) {
                Ok(()) => progress.note_end_queued(),
                Err(
                    crossfire::TrySendError::Full(frame)
                    | crossfire::TrySendError::Disconnected(frame),
                ) => {
                    if let ShardFrame::Lifecycle(LifecycleFrame::PeerCopyFinished(finished)) = frame
                    {
                        undelivered.borrow_mut().push(*finished);
                    }
                }
            }
        });
    }

    /// Hand the partition the reads of the version of its copy manifest that
    /// the pass of `stored` read or stored, unless another pass is in flight,
    /// or its result follows in the inbox and does it. Also when the shard
    /// ended the pass with its writes, which happens outside the pump.
    pub(crate) fn on_peer_copy_stored(&self, stored: &StoredPeerCopy) {
        let now = IggyTimestamp::from(self.bus.realtime_micros());
        let mut copies = self.peer_copies.partitions.borrow_mut();
        let Some(copy) = copies.get_mut(&stored.namespace).filter(|copy| {
            copy.created_revision == stored.created_revision
                && copy
                    .running
                    .as_ref()
                    .is_none_or(|running| running.id == stored.pass)
        }) else {
            return;
        };
        if let Some(running) = &copy.running {
            if running.progress.end_queued() {
                return;
            }
            running.progress.take_notice();
        }
        let _: Option<StartedCopy> = self.next_peer_copy(stored.namespace, copy, now, false);
    }

    /// Take what a pass stored, hand the partition the reads of what its
    /// copy holds now, and start the next pass when a newer manifest came
    /// while it ran.
    pub(crate) fn on_peer_copy_finished(&self, finished: FinishedPeerCopy) {
        // Also when the partition is no target here any more.
        self.metrics.record_peer_copy(
            &finished.origin,
            finished.outcome.copied_segments,
            finished.outcome.copied_bytes,
            finished.outcome.deleted,
        );
        self.record_server_side_copies(&finished.origin, &finished.outcome);
        let started = {
            let mut copies = self.peer_copies.partitions.borrow_mut();
            let Some(copy) = copies
                .get_mut(&finished.namespace)
                .filter(|copy| copy.created_revision == finished.created_revision)
            else {
                return;
            };
            let in_flight = copy
                .running
                .as_ref()
                .is_some_and(|pass| pass.id == finished.pass);
            if in_flight {
                copy.end_pass();
            }
            let outcome = finished.outcome;
            // Also from a pass that the shard ended before this frame came:
            // the removal goes on without it.
            if outcome.removing && copy.removal_checked_at.is_some() {
                tracing::info!(
                    shard = self.id,
                    namespace_raw = finished.namespace.inner(),
                    origin = copy.origin,
                    "the copy of a shadow partition is being removed; the partition reads the \
                     peer's store until the removal ends"
                );
            }
            if outcome.removing {
                copy.installed = None;
                copy.removal_checked_at = None;
                let _: bool = self.plane.partitions().set_peer_copy(
                    &finished.namespace,
                    copy.created_revision,
                    None,
                    &[],
                );
            }
            if !in_flight {
                // The partition may not read yet what the pass stored before
                // the node lost its writes.
                if copy.running.is_none() {
                    let now = IggyTimestamp::from(self.bus.realtime_micros());
                    let _: Option<StartedCopy> =
                        self.next_peer_copy(finished.namespace, copy, now, false);
                }
                return;
            }
            if let Some(error) = &outcome.error {
                self.metrics.record_peer_copy_failure(&copy.origin);
                tracing::debug!(
                    shard = self.id,
                    namespace_raw = finished.namespace.inner(),
                    origin = copy.origin,
                    error,
                    "a pass of the copy of a shadow partition stopped; the next pass goes on"
                );
            }
            copy.pending = outcome.pending;
            copy.held = outcome.held;
            copy.removal_checked_at = outcome.removal_checked_at;
            copy.failing.extend(
                outcome
                    .failed
                    .into_iter()
                    .map(|segment| (segment, finished.pass)),
            );
            // Another pass goes on at once only while passes copy: one that
            // copied nothing waits for the next hand-out.
            let again = copy.again || outcome.copied_segments > 0;
            let now = IggyTimestamp::from(self.bus.realtime_micros());
            self.next_peer_copy(finished.namespace, copy, now, again)
        };
        if let Some(started) = started {
            self.spawn_peer_copy(started);
        }
    }

    /// Count what a pass of a copy of `origin` copied inside the store,
    /// what it joined from the copy and what it streamed, and report the
    /// refusals that it met first.
    fn record_server_side_copies(&self, origin: &str, outcome: &CopyPassOutcome) {
        self.metrics.record_peer_server_side_copies(
            origin,
            outcome.server_side_objects,
            outcome.server_side_bytes,
        );
        self.metrics.record_peer_composed(
            origin,
            outcome.composed_segments,
            outcome.composed_bytes,
        );
        for fallback in &outcome.compose_fallbacks {
            self.metrics
                .record_peer_compose_fallback(origin, fallback.label());
        }
        for (fallback, objects) in &outcome.streamed {
            self.metrics
                .record_peer_copy_fallbacks(origin, fallback.label(), *objects);
        }
        for (refused, refusals) in &outcome.refused {
            self.metrics
                .record_peer_server_side_copy_refusals(origin, refused.label(), *refusals);
            tracing::warn!(
                shard = self.id,
                origin,
                reason = refused.label(),
                refusals,
                retry_in_secs = SERVER_SIDE_COPY_RETRY.as_secs(),
                "the store refused to copy the geo peer's segments inside it; the copies read \
                 them from the peer's store and write them to this cluster's store until it \
                 tries again"
            );
        }
    }

    /// Move the gauge of the segments that the copies of `origin` lack by
    /// the change of one partition's count from `before` to `after`.
    fn note_peer_copy_behind(&self, origin: &str, before: usize, after: usize) {
        if before == after {
            return;
        }
        let mut behind = self.peer_copies.behind.borrow_mut();
        if !behind.contains_key(origin) {
            let _: Option<usize> = behind.insert(origin.to_owned(), 0);
        }
        if let Some(total) = behind.get_mut(origin) {
            *total = total.saturating_sub(before).saturating_add(after);
            self.metrics.set_peer_copy_behind(origin, *total);
        }
    }
}
