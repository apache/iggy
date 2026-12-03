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
//! keep a copy, with the retention of their topics, see
//! [`LifecycleFrame::PeerCopyPass`]. The listing of the peer's manifests has
//! no part in it, so a pass runs while the peer does not answer and after its
//! origin retired.
//!
//! On a partition whose primary this replica is, the shard runs one
//! [`CopyPass`] at a time in a detached task: it copies the segments that the
//! committed manifest lists and the topic's retention keeps, from the peer's
//! store into the copy root of this cluster's store, and drops and deletes
//! the ones that left. The pass reads the copy manifest the first time, so a
//! new primary, or a node rebuilt on empty disks, finds the copy without the
//! peer. Writes run only while the node passes the identity check of its own
//! store.
//!
//! After each pass the partition reads what the copy manifest lists from the
//! copy, see [`partitions::PeerCopyReads`]. A partition whose primary moved
//! away forgets its copy here, and its new primary reads the manifest again.

mod pass;
#[cfg(test)]
mod tests;

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use bytes::Bytes;
use consensus::PartitionsHandle;
use futures::FutureExt;
use futures::future::LocalBoxFuture;
use iggy_common::{IggyExpiry, IggyTimestamp};
use iggy_object_store::{
    KeyLayout, ListRequest, MAX_KEYS_PER_REQUEST, ObjectStore, ObjectStoreError, PartitionManifest,
    PutBody, PutOptions, TierExecutor, TierJobClass, TierJobRequest, TierScope, TierScopeToken,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use partitions::{LONG_TERM_DELETE_DELAY, ReadCache, RemoteObjects, RemoteSegments, StoreSlot};
use server_common::sharding::IggyNamespace;

use crate::shards_table::ShardsTable;
use crate::{IggyShard, LifecycleFrame, ShardFrame};

pub use pass::{CopyPass, CopyPassOutcome, PeerCopyStore, PendingDelete, SEGMENTS_PER_PASS};

/// Added to the cache slot of a peer for the reads of its copy, which are
/// reads of this node's own store under other keys.
pub const PEER_COPY_SLOTS: u8 = 0x80;

/// A shadow partition whose copy a shard keeps, as shard 0 hands it out.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerCopyTarget {
    pub namespace: IggyNamespace,
    /// Its incarnation in this cluster.
    pub created_revision: u64,
    pub origin: String,
    /// The retention of the topic in the peer, with its size shared between
    /// the partitions.
    pub message_expiry: IggyExpiry,
    pub max_bytes: Option<u64>,
}

/// What a copy pass hands back to the pump.
#[derive(Debug)]
pub struct FinishedPeerCopy {
    pub namespace: IggyNamespace,
    pub created_revision: u64,
    /// Which pass of the partition this was.
    pub pass: u64,
    pub outcome: CopyPassOutcome,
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
    sources: RefCell<Vec<(String, Rc<dyn RemoteObjects>)>>,
    /// Results whose frame the inbox refused.
    undelivered: Rc<RefCell<Vec<FinishedPeerCopy>>>,
    passes: Cell<u64>,
}

struct CopiedPartition {
    origin: String,
    created_revision: u64,
    /// The copy manifest as stored, `None` until a pass read it.
    held: Option<PartitionManifest>,
    pending: Vec<PendingDelete>,
    /// The pass in flight and its number. Dropping the scope cancels it.
    running: Option<(u64, TierScope)>,
    /// Wanted segments that the copy does not hold yet.
    behind: usize,
}

impl CopiedPartition {
    fn of(target: &PeerCopyTarget) -> Self {
        Self {
            origin: target.origin.clone(),
            created_revision: target.created_revision,
            held: None,
            pending: Vec::new(),
            running: None,
            behind: 0,
        }
    }

    /// How many segments of `wanted` the copy does not hold, as far as this
    /// shard knows.
    fn lacks(&self, wanted: &PartitionManifest) -> usize {
        self.held.as_ref().map_or(wanted.segments.len(), |held| {
            wanted
                .segments
                .iter()
                .filter(|segment| !held.segments.contains(segment))
                .count()
        })
    }
}

/// A pass that [`IggyShard::on_peer_copy_pass`] starts once it let go of the
/// partitions.
struct StartedCopy {
    namespace: IggyNamespace,
    created_revision: u64,
    pass_id: u64,
    pass: CopyPass,
    objects: Option<Rc<dyn RemoteObjects>>,
    token: TierScopeToken,
}

/// [`PeerCopyStore`] over the tier service of this node's own store.
pub struct ExecutorPeerCopyStore<E> {
    executor: E,
    layout: KeyLayout,
}

impl<E> ExecutorPeerCopyStore<E> {
    #[must_use]
    pub const fn new(executor: E, layout: KeyLayout) -> Self {
        Self { executor, layout }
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
        let request = TierJobRequest::new(TierJobClass::Housekeeping, token.clone());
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

    fn put<'a>(
        &'a self,
        key: &'a str,
        body: PutBody,
        crc32c: Option<u32>,
        token: &'a TierScopeToken,
    ) -> LocalBoxFuture<'a, Result<(), ObjectStoreError>> {
        let request =
            TierJobRequest::new(TierJobClass::Upload, token.clone()).with_bytes(body.len());
        let key = key.to_owned();
        let options = PutOptions {
            crc32c,
            ..PutOptions::default()
        };
        let job = self.executor.submit(request, move |store| async move {
            ObjectStore::put(&*store, &key, body, &options).await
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
                let request = TierJobRequest::new(TierJobClass::Housekeeping, token.clone());
                let page_prefix = prefix.to_owned();
                let continuation = next.clone();
                let page = self
                    .executor
                    .submit(request, move |store| async move {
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
}

fn cancelled_error(cancelled: &impl std::fmt::Display) -> ObjectStoreError {
    ObjectStoreError::Transport(cancelled.to_string())
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Give this shard the node's own store for the copies of its peers'
    /// segments, and the reads of each copy to the partitions here.
    pub fn set_peer_copy_store(&self, store: Rc<dyn PeerCopyStore>)
    where
        B: Clone + Unpin,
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
    /// passes the identity check of that store, or stop them.
    pub fn set_peer_copy_writes(&self, writes: bool) {
        self.peer_copies.writes.set(writes);
    }

    /// Hand the partitions here the reads of the copy of each peer that
    /// keeps one, through the shard's cache.
    pub(crate) fn refresh_peer_copy_reads(&self)
    where
        B: Clone + Unpin,
    {
        let partitions = self.plane.partitions();
        *self.peer_copies.sources.borrow_mut() = self
            .peer_stores()
            .iter()
            .filter(|peer| peer.keeps_copy())
            .map(|peer| (peer.origin().to_owned(), peer.copy_objects()))
            .collect();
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
        let _ = sender.try_send(ShardFrame::lifecycle(LifecycleFrame::PeerCopyPass {
            now,
            targets,
        }));
    }

    /// Start a copy pass on each of `targets` whose primary this replica is
    /// and that runs none, and forget the copies of the partitions that are
    /// not targets any more.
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
        let store = self
            .peer_copies
            .store
            .borrow()
            .clone()
            .filter(|_| self.peer_copies.writes.get());
        let mut started = Vec::new();
        {
            let partitions = self.plane.partitions();
            let mut copies = self.peer_copies.partitions.borrow_mut();
            copies.retain(|namespace, copy| {
                let kept = targets.get(namespace).is_some_and(|target| {
                    target.created_revision == copy.created_revision && target.origin == copy.origin
                });
                if !kept {
                    partitions.set_peer_copy(namespace, copy.created_revision, None);
                }
                kept
            });
            for target in targets.values() {
                let peer = peers.get(&target.origin).filter(|peer| peer.keeps_copy());
                let wanted = partitions
                    .get_by_ns(&target.namespace)
                    .filter(|partition| partition.created_revision() == target.created_revision)
                    .and_then(|partition| {
                        partition.peer_copy_wanted(now, target.message_expiry, target.max_bytes)
                    });
                let (Some(peer), Some(wanted)) = (peer, wanted) else {
                    if let Some(copy) = copies.remove(&target.namespace) {
                        partitions.set_peer_copy(&target.namespace, copy.created_revision, None);
                    }
                    continue;
                };
                let copy = copies
                    .entry(target.namespace)
                    .or_insert_with(|| CopiedPartition::of(target));
                copy.behind = copy.lacks(&wanted);
                let Some(store) = store.as_ref().filter(|_| copy.running.is_none()) else {
                    continue;
                };
                let Ok(copy_root) = store.layout().peer_copy_root(&target.origin) else {
                    continue;
                };
                let pass_id = self.peer_copies.passes.get().wrapping_add(1);
                self.peer_copies.passes.set(pass_id);
                let scope = TierScope::new();
                let pass = CopyPass {
                    peer_root: peer.layout().clone(),
                    copy_root,
                    wanted,
                    held: copy.held.clone(),
                    pending: copy.pending.clone(),
                    now: now.as_micros(),
                    grace: LONG_TERM_DELETE_DELAY,
                    segments_per_pass: SEGMENTS_PER_PASS,
                };
                started.push(StartedCopy {
                    namespace: target.namespace,
                    created_revision: target.created_revision,
                    pass_id,
                    pass,
                    objects: peer
                        .status()
                        .serves_jobs()
                        .then(|| self.peer_copy_objects(&target.origin))
                        .flatten(),
                    token: scope.token(),
                });
                copy.running = Some((pass_id, scope));
            }
        }
        self.report_peer_copy_lag();
        for started in started {
            self.spawn_peer_copy(started);
        }
    }

    /// Where the copy passes read the objects of the peer `origin`.
    fn peer_copy_objects(&self, origin: &str) -> Option<Rc<dyn RemoteObjects>> {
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
            pass_id,
            pass,
            objects,
            token,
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
            let outcome = pass.run(&*store, objects, &token).await;
            let finished = Box::new(FinishedPeerCopy {
                namespace,
                created_revision,
                pass: pass_id,
                outcome,
            });
            let frame = ShardFrame::lifecycle(LifecycleFrame::PeerCopyFinished(finished));
            // The partition starts no other pass until it sees this result,
            // so a refused frame must not lose it.
            if let Err(
                crossfire::TrySendError::Full(frame) | crossfire::TrySendError::Disconnected(frame),
            ) = sender.try_send(frame)
                && let ShardFrame::Lifecycle(LifecycleFrame::PeerCopyFinished(finished)) = frame
            {
                undelivered.borrow_mut().push(*finished);
            }
        });
    }

    /// Take what a pass stored, and hand the partition the reads of what its
    /// copy holds now.
    pub(crate) fn on_peer_copy_finished(&self, finished: FinishedPeerCopy) {
        let mut copies = self.peer_copies.partitions.borrow_mut();
        let Some(copy) = copies.get_mut(&finished.namespace).filter(|copy| {
            copy.created_revision == finished.created_revision
                && copy
                    .running
                    .as_ref()
                    .is_some_and(|(pass, _)| *pass == finished.pass)
        }) else {
            return;
        };
        copy.running = None;
        let outcome = finished.outcome;
        let metrics = &self.metrics;
        metrics.record_peer_copy(
            &copy.origin,
            outcome.copied_segments,
            outcome.copied_bytes,
            outcome.deleted,
        );
        if let Some(error) = &outcome.error {
            metrics.record_peer_copy_failure(&copy.origin);
            tracing::debug!(
                shard = self.id,
                namespace_raw = finished.namespace.inner(),
                origin = copy.origin,
                error,
                "a pass of the copy of a shadow partition stopped; the next pass goes on"
            );
        }
        copy.pending = outcome.pending;
        if outcome.held.is_some() {
            copy.held = outcome.held;
            copy.behind = copy.behind.saturating_sub(outcome.copied_segments);
        }
        self.plane.partitions().set_peer_copy(
            &finished.namespace,
            finished.created_revision,
            copy.held.as_ref(),
        );
        drop(copies);
        self.report_peer_copy_lag();
    }

    /// Set the gauge of the segments the copies here do not hold yet, per
    /// peer.
    fn report_peer_copy_lag(&self) {
        let mut behind: BTreeMap<String, usize> = self
            .peer_stores()
            .iter()
            .filter(|peer| peer.keeps_copy())
            .map(|peer| (peer.origin().to_owned(), 0))
            .collect();
        for copy in self.peer_copies.partitions.borrow().values() {
            *behind.entry(copy.origin.clone()).or_default() += copy.behind;
        }
        for (origin, behind) in behind {
            self.metrics.set_peer_copy_behind(&origin, behind);
        }
    }
}
