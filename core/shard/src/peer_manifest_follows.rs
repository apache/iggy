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

//! The primaries of shadow partitions, which commit the peer manifests that
//! shard 0 found changed.
//!
//! Shard 0 lists the manifests of each peer stream that a shadow stream
//! serves, see [`LifecycleFrame::PeerManifestsListed`], and hands each
//! shard the manifests of the shadow partitions it owns, with their etags.
//! For the ones whose primary this replica is and whose etag the partition
//! has not committed, the shard reads the manifests from the peer's store in
//! detached tasks of at most [`MANIFESTS_PER_PASS`] each, every one between
//! two reads of the peer's identity object of its own. The pump checks each
//! manifest against the peer log and commits it through the
//! partition-submit path, as one or more commands of
//! `partitions::peer_manifests`, only when both identity reads of its task
//! named the cluster that the node reads the peer as, see
//! [`IdentityBracket`].
//!
//! What a shard knows of etags lives in memory and only on the primary. A
//! new primary reads every manifest once, and one that the partition already
//! committed costs no command.
//!
//! Once the origin of a shadow partition retired, no listing comes again.
//! The segment cleaner then stages [`LifecycleFrame::RetainRetiredPeer`],
//! and the primary commits the committed manifest without the segments that
//! the topic's retention removes, through the same commands.

use std::cell::{Cell, RefCell};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;

use consensus::{MetadataHandle, PartitionsHandle};
use futures::future::join_all;
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{IggyError, IggyExpiry, IggyTimestamp};
use iggy_object_store::{ManifestSegment, PartitionManifest};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use partitions::peer_manifests::PeerManifestCommitError;
use partitions::{
    DiskIndexFiles, IggyPartition, IndexFiles, MissingSegment, PeerManifestRefusal, RemoteObjects,
};
use server_common::Message;
use server_common::sharding::IggyNamespace;

use crate::peers::{IdentityBracket, SharedPeerStatus, read_identity};
use crate::shards_table::ShardsTable;
use crate::{IggyShard, LifecycleFrame, RestorableMetadataStm, ShardFrame, channel};

/// The most manifests that one task reads between its two reads of the
/// peer's identity object. A slow read holds back the manifests of its own
/// task alone.
pub const MANIFESTS_PER_PASS: usize = 16;

/// One manifest a listing of a peer stream found, for the shadow partition
/// it describes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListedPeerManifest {
    /// The shadow partition in this cluster.
    pub namespace: IggyNamespace,
    /// Its incarnation in this cluster.
    pub created_revision: u64,
    /// Where the peer's store holds the manifest.
    pub key: String,
    /// The etag that the listing gave the manifest. A partition that
    /// committed the manifest of this etag reads it no more.
    pub etag: String,
}

/// Which peer streams a listing can prune when a partition is absent.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PeerManifestCoverage {
    /// A regular pass covers every stream except those whose listing failed.
    Full {
        /// Streams whose previous manifests must be kept.
        failed: BTreeSet<u64>,
    },
    /// An early refresh covers only streams it successfully listed.
    Early {
        /// Streams whose listing succeeded, even if it returned no keys.
        listed: BTreeSet<u64>,
    },
}

impl PeerManifestCoverage {
    /// A full pass without any failures.
    pub const ALL: Self = Self::Full {
        failed: BTreeSet::new(),
    };

    fn covers(&self, stream_id: u64) -> bool {
        match self {
            Self::Full { failed } => !failed.contains(&stream_id),
            Self::Early { listed } => listed.contains(&stream_id),
        }
    }
}

/// Payload for [`LifecycleFrame::PeerManifestsListed`].
pub struct ListedPeerManifests {
    /// The geo peer whose listing found the manifests.
    pub origin: String,
    /// The wall-clock time of the pass.
    pub now: IggyTimestamp,
    /// The monotonic time when shard 0 started the listing pass.
    pub listed_at: u64,
    /// The peer streams covered by this pass.
    pub coverage: PeerManifestCoverage,
    /// The manifests that the listing found.
    pub manifests: Vec<ListedPeerManifest>,
}

/// What the task reading a peer manifest hands back to the pump.
pub struct FinishedPeerManifestRead {
    pub(crate) namespace: IggyNamespace,
    pub(crate) created_revision: u64,
    pub(crate) origin: String,
    pub(crate) etag: String,
    listed_at: u64,
    /// The manifest, or why it was not read.
    pub outcome: Result<PartitionManifest, String>,
    /// What the reads of the peer's identity object around the task found.
    pub identity: IdentityBracket,
}

/// Where a shard reads the manifests of one peer.
#[derive(Clone)]
pub struct PeerManifestSource {
    /// See [`crate::peers::PeerStore::manifest_objects`].
    pub objects: Rc<dyn RemoteObjects>,
    /// The key of the peer's store identity object.
    pub identity_key: String,
    pub status: SharedPeerStatus,
}

/// What this shard knows of the manifests of the shadow partitions whose
/// primary it is.
#[derive(Default)]
pub struct PeerManifestFollows {
    /// Where the manifests of each peer are read, by origin.
    objects: RefCell<Vec<(String, PeerManifestSource)>>,
    follows: RefCell<HashMap<IggyNamespace, Follow>>,
    /// Results of reads whose frame the inbox refused. The partition counts
    /// such a read as in flight until it sees the result, so the next listing
    /// takes them from here.
    undelivered: Rc<RefCell<Vec<FinishedPeerManifestRead>>>,
    missing_objects: RefCell<HashMap<IggyNamespace, MissingObjects>>,
    next_prune_at: Cell<u64>,
    /// This shard's numbers for the commands it proposes.
    requests: Cell<u64>,
}

struct MissingObjects {
    created_revision: u64,
    segments: HashMap<MissingSegment, MissingObjectState>,
}

enum MissingObjectState {
    RefreshPending { requested_at: u64 },
    Exhausted,
}

impl MissingObjects {
    fn settle(
        &mut self,
        manifest: &PartitionManifest,
        listed_at: u64,
        refusal: Option<&RefusedManifest>,
    ) {
        self.segments.retain(|segment, state| {
            let Some(entry) = listed_segment(manifest, *segment) else {
                return false;
            };
            if let MissingObjectState::RefreshPending { requested_at } = state
                && listed_at >= *requested_at
                && !refusal.is_some_and(|refused| refused.can_retry(entry))
            {
                *state = MissingObjectState::Exhausted;
            }
            true
        });
    }
}

fn listed_segment(
    manifest: &PartitionManifest,
    segment: MissingSegment,
) -> Option<&ManifestSegment> {
    let index = manifest
        .segments
        .binary_search_by_key(&segment.start_offset, |entry| entry.start_offset)
        .ok()?;
    let entry = &manifest.segments[index];
    (manifest
        .segments_keyed_by_both_offsets
        .then_some(entry.end_offset)
        == segment.keyed_end_offset)
        .then_some(entry)
}

struct RefusedManifest {
    etag: String,
    retryable_offsets: Vec<(u64, u64)>,
}

impl RefusedManifest {
    fn new(etag: String, manifest: &PartitionManifest, error: PeerManifestCommitError) -> Self {
        let mut retryable_offsets = Vec::new();
        if !matches!(
            error,
            PeerManifestCommitError::Refused(
                PeerManifestRefusal::Diverged { .. }
                    | PeerManifestRefusal::OtherIncarnation { .. }
                    | PeerManifestRefusal::KeyScheme { .. }
            )
        ) {
            for entry in &manifest.segments {
                if let Some((_, end)) = retryable_offsets.last_mut()
                    && entry.start_offset.checked_sub(1) == Some(*end)
                {
                    *end = entry.end_offset;
                } else {
                    retryable_offsets.push((entry.start_offset, entry.end_offset));
                }
            }
        }
        Self {
            etag,
            retryable_offsets,
        }
    }

    fn can_retry(&self, segment: &ManifestSegment) -> bool {
        let index = self
            .retryable_offsets
            .partition_point(|&(_, end)| end < segment.start_offset);
        self.retryable_offsets
            .get(index)
            .is_some_and(|&(start, end)| start <= segment.start_offset && end >= segment.end_offset)
    }
}

struct ProposedManifest {
    etag: String,
    manifest: PartitionManifest,
    listed_at: u64,
}

#[derive(Default)]
struct Follow {
    origin: String,
    peer_stream_id: u64,
    created_revision: u64,
    /// The etag of the manifest that the partition committed.
    committed: Option<String>,
    /// A manifest whose commands this shard proposed, by its etag.
    proposed: Option<ProposedManifest>,
    /// The etag of a manifest that the peer log refused. The shard reads it
    /// again only once the etag changes.
    refused: Option<RefusedManifest>,
    /// When a listing first found an etag the partition has not committed,
    /// in microseconds since the Unix epoch.
    behind_since: Option<u64>,
    reading: Option<u64>,
}

impl Follow {
    fn observe_commit(&mut self, committed: &PartitionManifest) -> Option<u64> {
        let target = &self.proposed.as_ref()?.manifest;
        if committed.floor != target.floor
            || committed.trim_point != target.trim_point
            || committed.segments != target.segments
        {
            return None;
        }
        let proposed = self.proposed.take()?;
        self.committed = Some(proposed.etag);
        Some(proposed.listed_at)
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Ask shard 0 to list the manifests of `peer_stream_id` under `origin` on
    /// its next pass without waiting for backoff or the poll interval.
    pub fn request_peer_manifest_refresh(&self, origin: &str, peer_stream_id: u64) {
        if let Some(peer) = self.peer_stores.borrow().get(origin) {
            peer.shared_status()
                .request_manifest_refresh(peer_stream_id);
        }
    }

    /// The `(origin, peer_stream_id)` of `namespace` when it is a live,
    /// store-backed shadow partition whose manifests the peer lister still
    /// refreshes.
    fn live_store_shadow_source(&self, namespace: IggyNamespace) -> Option<(String, u64)>
    where
        M: StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            let stream = inner.items.get(namespace.stream_id())?;
            let source = stream.shadow.as_ref()?;
            if inner.retired_origins.contains_key(&source.origin) {
                return None;
            }
            let topic = stream.topics.get(namespace.topic_id())?;
            let shadow = topic.shadow?;
            (!shadow.is_detached() && !shadow.is_linked())
                .then(|| (source.origin.clone(), source.stream_id))
        })
    }

    pub(crate) fn remap_missing_shadow_object(
        &self,
        namespace: IggyNamespace,
        missing_segment: Option<MissingSegment>,
        error: IggyError,
    ) -> IggyError
    where
        M: StreamsFrontend,
    {
        let Some(segment) =
            missing_segment.filter(|_| matches!(error, IggyError::TieredReadFailed))
        else {
            return error;
        };
        let Some((origin, peer_stream_id)) = self.live_store_shadow_source(namespace) else {
            return error;
        };
        let Some(partition) = self.plane.partitions().peek_by_ns(&namespace) else {
            return error;
        };
        let created_revision = partition.created_revision();
        let mut missing = self.peer_manifest_follows.missing_objects.borrow_mut();
        let objects = missing.entry(namespace).or_insert_with(|| MissingObjects {
            created_revision,
            segments: HashMap::new(),
        });
        if objects.created_revision != created_revision {
            objects.segments.clear();
            objects.created_revision = created_revision;
        }
        if let Some(committed) = partition.committed_peer_manifest() {
            if listed_segment(committed, segment).is_none() {
                return IggyError::TransientNotAccepted;
            }
            if let Some(follow) = self
                .peer_manifest_follows
                .follows
                .borrow_mut()
                .get_mut(&namespace)
                && follow.created_revision == created_revision
                && let Some(listed_at) = follow.observe_commit(committed)
            {
                objects.settle(committed, listed_at, None);
            }
        }
        match objects.segments.entry(segment) {
            Entry::Occupied(entry) => {
                return match entry.get() {
                    MissingObjectState::RefreshPending { .. } => IggyError::TransientNotAccepted,
                    MissingObjectState::Exhausted => error,
                };
            }
            Entry::Vacant(entry) => {
                let _: &mut MissingObjectState = entry.insert(MissingObjectState::RefreshPending {
                    requested_at: self.bus.monotonic_micros(),
                });
            }
        }
        drop(missing);
        self.request_peer_manifest_refresh(&origin, peer_stream_id);
        IggyError::TransientNotAccepted
    }

    pub(crate) fn prune_missing_shadow_objects(&self, now: u64)
    where
        M: StreamsFrontend,
    {
        let follows = &self.peer_manifest_follows;
        if now < follows.next_prune_at.get() {
            return;
        }
        follows.next_prune_at.set(now.saturating_add(1_000_000));
        let partitions = self.plane.partitions();
        follows
            .missing_objects
            .borrow_mut()
            .retain(|namespace, objects| {
                let Some(partition) = partitions.peek_by_ns(namespace) else {
                    return false;
                };
                if partition.created_revision() != objects.created_revision
                    || self.live_store_shadow_source(*namespace).is_none()
                {
                    return false;
                }
                if let Some(manifest) = partition.committed_peer_manifest() {
                    objects
                        .segments
                        .retain(|segment, _| listed_segment(manifest, *segment).is_some());
                }
                !objects.segments.is_empty()
            });
    }
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + Clone + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Give this shard where it reads the manifests of each peer, by origin.
    pub(crate) fn set_peer_manifest_objects(&self, objects: Vec<(String, PeerManifestSource)>) {
        *self.peer_manifest_follows.objects.borrow_mut() = objects;
    }

    /// Hand shard `shard` the manifests that a full listing of the peer
    /// `origin` found for the shadow partitions it owns. A refused frame is
    /// picked up by the next listing.
    pub fn send_peer_manifests_listed(
        &self,
        shard: u16,
        origin: String,
        now: IggyTimestamp,
        manifests: Vec<ListedPeerManifest>,
    ) {
        self.send_peer_manifests_listed_for(
            shard,
            origin,
            now,
            self.bus.monotonic_micros(),
            PeerManifestCoverage::ALL,
            manifests,
        );
    }

    /// Hand shard `shard` the manifests from a listing of `origin` started at
    /// monotonic timestamp `listed_at` with the given stream coverage.
    pub fn send_peer_manifests_listed_for(
        &self,
        shard: u16,
        origin: String,
        now: IggyTimestamp,
        listed_at: u64,
        coverage: PeerManifestCoverage,
        manifests: Vec<ListedPeerManifest>,
    ) {
        let Some(sender) = self.senders.get(usize::from(shard)) else {
            return;
        };
        // The next listing of shard 0 hands the manifests out again.
        let _: Option<()> = sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::PeerManifestsListed(
                Box::new(ListedPeerManifests {
                    origin,
                    now,
                    listed_at,
                    coverage,
                    manifests,
                }),
            )))
            .ok();
    }

    /// Start a read of each listed manifest that the partition here has not
    /// committed, on the partitions whose primary this replica is.
    pub(crate) async fn on_peer_manifests_listed(
        &self,
        origin: &str,
        now: IggyTimestamp,
        listed_at: u64,
        coverage: &PeerManifestCoverage,
        manifests: Vec<ListedPeerManifest>,
    ) where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let undelivered = std::mem::take(&mut *self.peer_manifest_follows.undelivered.borrow_mut());
        for finished in undelivered {
            self.on_peer_manifest_read(finished).await;
        }
        if self.senders.get(self.id as usize).is_none() {
            return;
        }
        let Some(source) = self.peer_manifest_source(origin) else {
            return;
        };
        // In namespace order, so the reads start in the same order on every
        // run of the same input, as the simulator's replay needs.
        let listed: BTreeMap<IggyNamespace, ListedPeerManifest> = manifests
            .into_iter()
            .map(|manifest| (manifest.namespace, manifest))
            .collect();
        let partitions = self.plane.partitions();
        let mut follows = self.peer_manifest_follows.follows.borrow_mut();
        let mut reads = Vec::new();
        // A partition that left the listing, or whose primary moved away,
        // starts afresh when it comes back. Subset listings only prune streams
        // that were actually listed.
        follows.retain(|namespace, follow| {
            follow.origin != origin
                || !coverage.covers(follow.peer_stream_id)
                || listed
                    .get(namespace)
                    .is_some_and(|manifest| manifest.created_revision == follow.created_revision)
        });
        for manifest in listed.into_values() {
            let Some(partition) = partitions
                .get_mut_by_ns(&manifest.namespace)
                .filter(|partition| partition.created_revision() == manifest.created_revision)
            else {
                let _: Option<Follow> = follows.remove(&manifest.namespace);
                continue;
            };
            let retired = partition.take_retired_peer_indexes();
            if !retired.is_empty() {
                self.spawn_retired_peer_index_removal(origin, retired);
            }
            let Some(peer_log) = partition.peer_log() else {
                let _: Option<Follow> = follows.remove(&manifest.namespace);
                continue;
            };
            if !partition.state_machines_current() {
                let _: Option<Follow> = follows.remove(&manifest.namespace);
                continue;
            }
            let peer_stream_id = peer_log.prefix().stream_id;
            let follow = follows.entry(manifest.namespace).or_default();
            origin.clone_into(&mut follow.origin);
            follow.peer_stream_id = peer_stream_id;
            follow.created_revision = manifest.created_revision;
            if let Some(committed) = partition.committed_peer_manifest() {
                if let Some(started) = follow.observe_commit(committed) {
                    self.settle_missing_objects(manifest.namespace, partition, started, None);
                }
                if follow.committed.as_ref() == Some(&manifest.etag) {
                    follow.behind_since = None;
                    self.settle_missing_objects(manifest.namespace, partition, listed_at, None);
                    continue;
                }
            }
            let _: &mut u64 = follow.behind_since.get_or_insert(now.as_micros());
            if let Some(refused) = &follow.refused
                && refused.etag == manifest.etag
            {
                self.settle_missing_objects(
                    manifest.namespace,
                    partition,
                    listed_at,
                    Some(refused),
                );
                continue;
            }
            if follow.reading.is_some() {
                continue;
            }
            follow.reading = Some(listed_at);
            self.metrics.record_peer_manifest_read(origin);
            reads.push(manifest);
        }
        if !reads.is_empty() {
            self.spawn_peer_manifest_reads(&source, origin, listed_at, reads);
        }
        let (behind, lag) = follows
            .values()
            .filter(|follow| follow.origin == origin)
            .filter_map(|follow| follow.behind_since)
            .fold((0_usize, 0_u64), |(count, lag), since| {
                (count + 1, lag.max(now.as_micros().saturating_sub(since)))
            });
        self.metrics.set_shadow_manifest_lag(origin, behind, lag);
    }

    /// Remove retired peer index files asynchronously without blocking the pump.
    fn spawn_retired_peer_index_removal(&self, origin: &str, retired: Vec<String>) {
        let files = self.peer_stores().get(origin).map_or_else(
            || Rc::new(DiskIndexFiles::default()) as Rc<dyn IndexFiles>,
            crate::peers::PeerStore::index_files,
        );
        self.bus.spawn(async move {
            for path in retired {
                // A poll may never have fetched the file, and one that stays
                // costs disk space only.
                let _: Option<()> = files.remove(&path).await.ok();
            }
        });
    }

    fn settle_missing_objects(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        listed_at: u64,
        refusal: Option<&RefusedManifest>,
    ) {
        let mut missing = self.peer_manifest_follows.missing_objects.borrow_mut();
        if let Some(objects) = missing.get_mut(&namespace)
            && objects.created_revision == partition.created_revision()
            && let Some(committed) = partition.committed_peer_manifest()
        {
            objects.settle(committed, listed_at, refusal);
        }
    }

    /// Where this shard reads the manifests of the peer `origin`.
    fn peer_manifest_source(&self, origin: &str) -> Option<PeerManifestSource> {
        self.peer_manifest_follows
            .objects
            .borrow()
            .iter()
            .find(|(peer, _)| peer == origin)
            .map(|(_, source)| source.clone())
    }

    /// Read `manifests` from the peer's store in the detached tasks of
    /// [`peer_manifest_passes`], and send the results of each task back to
    /// this shard's pump once that task ends.
    fn spawn_peer_manifest_reads(
        &self,
        source: &PeerManifestSource,
        origin: &str,
        listed_at: u64,
        manifests: Vec<ListedPeerManifest>,
    ) {
        let Some(sender) = self.senders.get(self.id as usize) else {
            return;
        };
        for pass in peer_manifest_passes(source, origin, listed_at, manifests) {
            let sender = sender.clone();
            let undelivered = Rc::clone(&self.peer_manifest_follows.undelivered);
            // Through the bus, not the runtime directly: the simulator
            // supplies its own executor.
            self.bus.spawn(async move {
                for finished_read in pass.await {
                    let frame = ShardFrame::lifecycle(LifecycleFrame::PeerManifestRead(Box::new(
                        finished_read,
                    )));
                    // The partition starts no other read until it sees this
                    // result, so a refused frame must not lose it.
                    if let Err(
                        crossfire::TrySendError::Full(frame)
                        | crossfire::TrySendError::Disconnected(frame),
                    ) = sender.try_send(frame)
                        && let ShardFrame::Lifecycle(LifecycleFrame::PeerManifestRead(finished)) =
                            frame
                    {
                        undelivered.borrow_mut().push(*finished);
                    }
                }
            });
        }
    }

    fn peer_manifest_identity_matches(
        &self,
        origin: &str,
        namespace: IggyNamespace,
        identity: IdentityBracket,
    ) -> bool {
        // Checked on the pump, so a status that shard 0 moved while the
        // task ran counts too.
        if !self
            .peer_manifest_source(origin)
            .is_some_and(|source| source.status.adopts(identity))
        {
            self.metrics.record_peer_manifest_read_failure(origin);
            tracing::debug!(
                shard = self.id,
                namespace_raw = namespace.inner(),
                origin = origin,
                identity = ?identity,
                "the identity object of the geo peer did not name the cluster this node reads \
                 before and after the manifest read; the next listing reads it again"
            );
            return false;
        }
        true
    }

    /// Commit a manifest that a read brought back, when the partition is
    /// still the one that started the read and this replica its primary.
    pub(crate) async fn on_peer_manifest_read(&self, finished: FinishedPeerManifestRead)
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let namespace = finished.namespace;
        let listed_at = finished.listed_at;
        let (requests, taken) = {
            let mut follows = self.peer_manifest_follows.follows.borrow_mut();
            let Some(follow) = follows
                .get_mut(&namespace)
                .filter(|follow| follow.created_revision == finished.created_revision)
            else {
                return;
            };
            if follow.reading != Some(listed_at) || follow.origin != finished.origin {
                return;
            }
            follow.reading = None;
            let manifest = match finished.outcome {
                Ok(manifest) => manifest,
                Err(error) => {
                    self.metrics
                        .record_peer_manifest_read_failure(&finished.origin);
                    tracing::debug!(
                        shard = self.id,
                        namespace_raw = namespace.inner(),
                        origin = finished.origin,
                        error,
                        "reading a peer manifest failed; the next listing reads it again"
                    );
                    return;
                }
            };
            if !self.peer_manifest_identity_matches(&finished.origin, namespace, finished.identity)
            {
                return;
            }
            let Some(partition) = self
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .filter(|partition| partition.created_revision() == finished.created_revision)
                .filter(|partition| partition.state_machines_current())
            else {
                return;
            };
            let first = self.peer_manifest_follows.requests.get().wrapping_add(1);
            match partition.peer_manifest_requests(&manifest, first) {
                Ok(requests) if requests.is_empty() => {
                    follow.committed = Some(finished.etag);
                    follow.behind_since = None;
                    follow.proposed = None;
                    self.settle_missing_objects(namespace, partition, listed_at, None);
                    return;
                }
                Ok(requests) => {
                    self.peer_manifest_follows
                        .requests
                        .set(first.wrapping_add(requests.len() as u64));
                    let taken = manifest.clone();
                    follow.proposed = Some(ProposedManifest {
                        etag: finished.etag,
                        manifest,
                        listed_at,
                    });
                    (requests, taken)
                }
                Err(error) => {
                    self.metrics.record_peer_manifest_refused(&finished.origin);
                    tracing::warn!(
                        shard = self.id,
                        namespace_raw = namespace.inner(),
                        origin = finished.origin,
                        etag = finished.etag,
                        %error,
                        "refused a peer manifest; the shadow partition keeps the log it has"
                    );
                    let refused = RefusedManifest::new(finished.etag, &manifest, error);
                    self.settle_missing_objects(namespace, partition, listed_at, Some(&refused));
                    follow.refused = Some(refused);
                    return;
                }
            }
        };
        // The copy starts with the commit, so a shadow that serves what its
        // copy holds waits for the copy alone.
        self.on_peer_manifest_taken(namespace, finished.created_revision, &taken);
        self.metrics
            .record_peer_manifest_commands(&finished.origin, requests.len());
        for request in requests {
            // Nothing waits for the reply: a command that is refused or lost
            // leaves the committed manifest behind the etag, and the next
            // listing reads the manifest again.
            let (reply, _unread) = channel(1);
            self.dispatch_partition_submit(request, reply, None, None)
                .await;
        }
    }

    /// Stage the retention of `namespace`, a shadow partition whose origin
    /// retired, on this shard's pump. A refused frame is picked up by the
    /// cleaner's next tick.
    pub fn request_retain_retired_peer(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
    ) {
        let Some(sender) = self.senders.get(self.id as usize) else {
            return;
        };
        // The cleaner's next tick stages a refused frame again.
        let _: Option<()> = sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::RetainRetiredPeer {
                namespace,
                created_revision,
                now,
                message_expiry,
                max_bytes,
            }))
            .ok();
    }

    /// Forget what this replica knew of the manifests of `namespace`, so its
    /// lag no longer counts, and on its primary commit what the retention
    /// removes from the committed manifest.
    pub(crate) async fn on_retain_retired_peer(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        now: IggyTimestamp,
        message_expiry: IggyExpiry,
        max_bytes: Option<u64>,
    ) where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let requests = {
            let partitions = self.plane.partitions();
            let Some(partition) = partitions
                .get_mut_by_ns(&namespace)
                .filter(|partition| partition.created_revision() == created_revision)
            else {
                return;
            };
            if let Some(follow) = self
                .peer_manifest_follows
                .follows
                .borrow_mut()
                .remove(&namespace)
            {
                self.metrics.set_shadow_manifest_lag(&follow.origin, 0, 0);
            }
            let Some(trimmed) = partition.retired_peer_retention(now, message_expiry, max_bytes)
            else {
                return;
            };
            let first = self.peer_manifest_follows.requests.get().wrapping_add(1);
            match partition.peer_manifest_requests(&trimmed, first) {
                Ok(requests) => {
                    self.peer_manifest_follows
                        .requests
                        .set(first.wrapping_add(requests.len() as u64));
                    requests
                }
                Err(error) => {
                    tracing::warn!(
                        shard = self.id,
                        namespace_raw = namespace.inner(),
                        %error,
                        "the retention of a shadow partition of a retired origin cannot be committed"
                    );
                    return;
                }
            }
        };
        for request in requests {
            // The next tick of the cleaner proposes again what did not
            // commit.
            let (reply, _unread) = channel(1);
            self.dispatch_partition_submit(request, reply, None, None)
                .await;
        }
    }
}

/// One pass for each [`MANIFESTS_PER_PASS`] of `manifests`. Each reads its
/// manifests between two reads of the peer's identity object of its own,
/// and ends with what it read. A pass whose first identity read fails reads
/// no manifest, and ends with that error for each of them.
pub fn peer_manifest_passes(
    source: &PeerManifestSource,
    origin: &str,
    listed_at: u64,
    manifests: Vec<ListedPeerManifest>,
) -> Vec<impl Future<Output = Vec<FinishedPeerManifestRead>> + use<>> {
    let mut passes = Vec::with_capacity(manifests.len().div_ceil(MANIFESTS_PER_PASS));
    let mut manifests = manifests.into_iter().peekable();
    while manifests.peek().is_some() {
        let pass = manifests.by_ref().take(MANIFESTS_PER_PASS).collect();
        passes.push(read_peer_manifests(
            source.clone(),
            origin.to_owned(),
            listed_at,
            pass,
        ));
    }
    passes
}

async fn read_peer_manifests(
    source: PeerManifestSource,
    origin: String,
    listed_at: u64,
    manifests: Vec<ListedPeerManifest>,
) -> Vec<FinishedPeerManifestRead> {
    let objects = &*source.objects;
    let before = read_identity(objects, &source.identity_key).await;
    let (outcomes, identity) = if let Err(error) = &before {
        let error = format!("reading the identity object of the geo peer failed: {error}");
        let outcomes: Vec<Result<PartitionManifest, String>> =
            manifests.iter().map(|_| Err(error.clone())).collect();
        (outcomes, IdentityBracket::Unread)
    } else {
        let outcomes = join_all(manifests.iter().map(|manifest| async move {
            match objects.get_range(&manifest.key, 0..u64::MAX).await {
                Ok(object) => {
                    PartitionManifest::decode(&object.bytes).map_err(|error| error.to_string())
                }
                Err(error) => Err(error.to_string()),
            }
        }))
        .await;
        let after = read_identity(objects, &source.identity_key).await;
        (outcomes, IdentityBracket::of(&before, &after))
    };
    manifests
        .into_iter()
        .zip(outcomes)
        .map(|(manifest, outcome)| FinishedPeerManifestRead {
            namespace: manifest.namespace,
            created_revision: manifest.created_revision,
            origin: origin.clone(),
            etag: manifest.etag,
            listed_at,
            outcome,
            identity,
        })
        .collect()
}
