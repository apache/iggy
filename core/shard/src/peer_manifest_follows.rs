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
//! The committed manifest names the cluster that wrote it. When an origin
//! recovery retired that cluster and the node reads the peer as its
//! successor, see [`Succession`], the first manifest of the successor that
//! the primary reads is committed after a rewind of the log: it drops the
//! segments that end at or past the published end of the recovery records,
//! which the retired cluster can have stored after its successor read the
//! store.
//!
//! Shard 0 hands out the records that prove the successor only while
//! committed metadata expects a cluster before it, which ends once the
//! shadow streams follow the successor, and after a restart it never reads
//! them. So a read of a manifest whose writer is not the writer of the
//! committed manifest follows the recovery records under the peer's root
//! from the committed writer itself, between the same two identity reads.
//!
//! Once the origin of a shadow partition retired, no listing comes again.
//! The segment cleaner then stages [`LifecycleFrame::RetainRetiredPeer`],
//! and the primary commits the committed manifest without the segments that
//! the topic's retention removes, through the same commands.

use std::cell::{Cell, RefCell};
use std::collections::hash_map::Entry;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::sync::Arc;

use consensus::{MetadataHandle, PartitionsHandle};
use futures::FutureExt;
use futures::future::{LocalBoxFuture, Shared, join_all};
use iggy_binary_protocol::{PrepareHeader, RoutedRequestHeader};
use iggy_common::{IggyError, IggyExpiry, IggyTimestamp};
use iggy_object_store::{
    IdentityRead, KeyLayout, ManifestSegment, ObjectStoreError, PartitionManifest, RecoveryRecord,
};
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

use crate::peers::{IdentityBracket, SharedPeerStatus, Succession, read_identity};
use crate::shards_table::ShardsTable;
use crate::{IggyShard, LifecycleFrame, RestorableMetadataStm, ShardFrame, channel};

/// The most manifests that one task reads between its two reads of the
/// peer's identity object. A slow read holds back the manifests of its own
/// task alone.
pub const MANIFESTS_PER_PASS: usize = 16;

/// The most recovery records that a pass follows from the writer of a
/// committed manifest. Each record retires one cluster, and a walk reads no
/// cluster's record twice, so only a chain of more recoveries than a shadow
/// partition can lag behind reaches it.
const RECOVERY_RECORDS_PER_WALK: usize = 16;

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

/// A listed manifest that a pass reads, see [`peer_manifest_passes`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerManifestToRead {
    pub listed: ListedPeerManifest,
    /// The writer of the peer manifest that the shadow partition committed
    /// when the read started, 0 for none and for one that names no writer.
    pub committed_writer: u128,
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
    /// The recovery records that lead from the writer of the committed
    /// manifest to the writer of the one read, when the two differ and the
    /// records under the peer's root lead from one to the other.
    pub(crate) succession: Option<Arc<Succession>>,
    /// What the reads of the peer's identity object around the task found.
    pub identity: IdentityBracket,
}

/// Where a shard reads the manifests of one peer.
#[derive(Clone)]
pub struct PeerManifestSource {
    /// See [`crate::peers::PeerStore::manifest_objects`].
    pub objects: Rc<dyn RemoteObjects>,
    /// The layout of the peer's root, which keys its identity object and
    /// its recovery records.
    pub layout: KeyLayout,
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

struct ProposedManifest {
    etag: String,
    /// What the proposed commands commit: the manifest of `etag`, or that
    /// manifest trimmed up to a higher committed trim point. A commit counts
    /// as the etag's once it lists the same.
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
    /// A manifest the shard refused, which it reads again only once the
    /// refusal stops applying, see [`RefusedManifest::still_applies`].
    refused: Option<RefusedManifest>,
    /// A manifest the shard refused after the rewind that its commands start
    /// with, held back until a committed manifest shows that the rewind took,
    /// see [`Follow::observe_rewind`].
    rewinding: Option<RewindRefusal>,
    /// When a listing first found an etag the partition has not committed,
    /// in microseconds since the Unix epoch.
    behind_since: Option<u64>,
    reading: Option<u64>,
}

/// The refusal of a manifest whose commands stop after the rewind, and the
/// writer that the rewind hands the shadow's log to.
struct RewindRefusal {
    refused: RefusedManifest,
    writer: u128,
}

impl Follow {
    /// Hold `refused` until the log that `committed` reports belongs to
    /// `writer`, the writer the proposed rewind hands it to. The rewind
    /// travels as a command that the partition can refuse, as when its queue
    /// is full, and a refusal kept for the etag at once would stop the next
    /// listings from proposing the rewind again, so the shadow would keep
    /// serving the retired tail.
    fn refuse_after_rewind(&mut self, refused: RefusedManifest, writer: u128) {
        self.rewinding = Some(RewindRefusal { refused, writer });
    }

    /// Keep the refusal that waited for its rewind once `committed`, the
    /// partition's committed manifest, names the writer the rewind hands the
    /// log to.
    fn observe_rewind(&mut self, committed: &PartitionManifest) {
        if self
            .rewinding
            .as_ref()
            .is_some_and(|pending| pending.writer == committed.writer.cluster_uid)
        {
            self.refused = self.rewinding.take().map(|pending| pending.refused);
        }
    }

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

/// A peer manifest a shard refused and the condition under which it reads it
/// again.
struct RefusedManifest {
    /// The etag of the refused manifest. A manifest of another etag holds
    /// other bytes, so it is read again.
    etag: String,
    /// The cluster the node followed when it refused the manifest's writer,
    /// `None` for a refusal of the manifest's commands, which only its etag
    /// invalidates. A writer the node does not follow is read again once the
    /// node follows another cluster, under which the writer may match.
    followed_cluster: Option<u128>,
    /// The offset ranges of the refused manifest whose missing objects a
    /// later listing may still bring back, empty for a refusal that no
    /// listing of the same etag can lift.
    retryable_offsets: Vec<(u64, u64)>,
}

impl PeerManifestToRead {
    /// A read of `listed` for a shadow partition that committed `committed`.
    fn new(listed: ListedPeerManifest, committed: Option<&PartitionManifest>) -> Self {
        Self {
            listed,
            committed_writer: committed.map_or(0, |committed| committed.writer.cluster_uid),
        }
    }
}

impl RefusedManifest {
    /// A refusal of the manifest `etag` that the shadow partition could not
    /// turn into commands, which depends on the manifest's bytes alone, so a
    /// later listing reads it again once the etag changes.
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
            followed_cluster: None,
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

    /// A refusal of the manifest `etag` whose writer the node does not follow
    /// under `bracket`, so a later listing reads it again only once the etag
    /// or the followed cluster changes.
    const fn writer(bracket: IdentityBracket, etag: String) -> Self {
        Self {
            etag,
            followed_cluster: match bracket {
                IdentityBracket::Held(cluster_uid) => Some(cluster_uid),
                IdentityBracket::Moved | IdentityBracket::Unread => None,
            },
            retryable_offsets: Vec::new(),
        }
    }

    /// Whether the refusal of the manifest `etag` still stands while the node
    /// follows `followed`, so the shard reads it no again. A writer refusal
    /// holds while the node follows the cluster it named, and through an outage
    /// that reads no identity; a command refusal depends on the etag alone.
    fn still_applies(&self, etag: &str, followed: Option<u128>) -> bool {
        self.etag == etag
            && self
                .followed_cluster
                .zip(followed)
                .is_none_or(|(refused, current)| refused == current)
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
        // The cluster the node follows on this peer now. A writer refusal that
        // named a different cluster is read again once this changes.
        let followed = {
            let status = source.status.get();
            status.identity.readable().filter(|_| status.serves_jobs())
        };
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
                follow.observe_rewind(committed);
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
                && refused.still_applies(&manifest.etag, followed)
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
            reads.push(PeerManifestToRead::new(
                manifest,
                partition.committed_peer_manifest(),
            ));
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
            || Rc::new(DiskIndexFiles) as Rc<dyn IndexFiles>,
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

    /// Whether a peer manifest of `origin` may be committed: refuse and log
    /// one whose writer is not the followed cluster of `identity`.
    fn peer_manifest_writer_followed(
        &self,
        identity: IdentityBracket,
        namespace: IggyNamespace,
        origin: &str,
        manifest: &PartitionManifest,
    ) -> bool {
        if manifest_writer_followed(identity, manifest.writer.cluster_uid) {
            return true;
        }
        self.metrics.record_peer_manifest_refused(origin);
        tracing::warn!(
            shard = self.id,
            namespace_raw = namespace.inner(),
            origin,
            followed = ?identity,
            writer = ?manifest.writer.cluster_uid,
            "a peer manifest names a writer other than the cluster this node follows; the shadow \
             partition keeps the log it has"
        );
        false
    }

    /// Propose the commands that take `partition` to `manifest`, the read of
    /// `etag` that the listing at `listed_at` started and that came with the
    /// records `read_succession`, and note in `follow` what they lead to.
    /// `None` when there is nothing to send, otherwise the commands and the
    /// manifest they commit whole, `None` for commands that stop short of it.
    /// That is `manifest` trimmed up to the committed trim point while that
    /// one is higher, see [`IggyPartition::peer_manifest_trimmed_as_committed`].
    #[expect(
        clippy::too_many_arguments,
        reason = "the pieces of one finished read and the partition it moves"
    )]
    fn stage_peer_manifest(
        &self,
        follow: &mut Follow,
        origin: &str,
        namespace: IggyNamespace,
        etag: String,
        listed_at: u64,
        partition: &IggyPartition<B, SB>,
        manifest: PartitionManifest,
        read_succession: Option<&Succession>,
    ) -> Option<(Vec<Message<RoutedRequestHeader>>, Option<PartitionManifest>)> {
        let first = self.peer_manifest_follows.requests.get().wrapping_add(1);
        match self.peer_manifest_commands(
            origin,
            namespace,
            partition,
            &manifest,
            read_succession,
            first,
        ) {
            Ok((requests, None)) if requests.is_empty() => {
                follow.committed = Some(etag);
                follow.behind_since = None;
                follow.proposed = None;
                self.settle_missing_objects(namespace, partition, listed_at, None);
                None
            }
            Ok((requests, stopped)) => {
                self.peer_manifest_follows
                    .requests
                    .set(first.wrapping_add(requests.len() as u64));
                let taken = if let Some(error) = stopped {
                    let writer = manifest.writer.cluster_uid;
                    let refused = self.refuse_peer_manifest(
                        origin, namespace, etag, listed_at, partition, &manifest, error,
                    );
                    follow.refuse_after_rewind(refused, writer);
                    None
                } else {
                    let taken = partition
                        .peer_manifest_trimmed_as_committed(&manifest)
                        .unwrap_or(manifest);
                    follow.proposed = Some(ProposedManifest {
                        etag,
                        manifest: taken.clone(),
                        listed_at,
                    });
                    Some(taken)
                };
                Some((requests, taken))
            }
            Err(error) => {
                let refused = self.refuse_peer_manifest(
                    origin, namespace, etag, listed_at, partition, &manifest, error,
                );
                follow.refused = Some(refused);
                None
            }
        }
    }

    /// The commands that take `partition` to `manifest`, and why the last of
    /// them stop short of it when they do.
    ///
    /// A log that a retired cluster wrote can hold segments that it stored
    /// after its successor read the store, at offsets where the successor
    /// holds other messages. The commands drop them first, then follow the
    /// successor.
    ///
    /// The records that shard 0 proved the claim with come first, and those
    /// that the read of `manifest` followed, `read_succession`, cover a
    /// partition they do not: shard 0 drops its records once committed
    /// metadata follows the successor, and reads none after a restart. Both
    /// are the same immutable records of the peer's root, so where both
    /// answer they agree.
    fn peer_manifest_commands(
        &self,
        origin: &str,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        manifest: &PartitionManifest,
        read_succession: Option<&Succession>,
        first: u64,
    ) -> Result<PeerManifestCommands, PeerManifestCommitError> {
        let shared = self
            .peer_manifest_source(origin)
            .and_then(|source| source.status.succession());
        let keep_below = partition.committed_peer_manifest().and_then(|committed| {
            [shared.as_deref(), read_succession]
                .into_iter()
                .flatten()
                .find_map(|succession| retired_log_keeps_below(succession, committed, manifest))
        });
        let Some(keep_below) = keep_below else {
            return partition
                .peer_manifest_requests(manifest, first)
                .map(|requests| (requests, None));
        };
        let Some(rewind) = partition.peer_rewind_requests(manifest, keep_below, first)? else {
            return partition
                .peer_manifest_requests(manifest, first)
                .map(|requests| (requests, None));
        };
        tracing::warn!(
            shard = self.id,
            namespace_raw = namespace.inner(),
            origin,
            successor = ?manifest.writer.cluster_uid,
            keep_below,
            dropped = rewind.dropped,
            "the shadow partition holds segments that a cluster which an origin recovery retired \
             stored past what its successor took; the shadow drops them and follows the successor"
        );
        Ok((rewind.requests, rewind.refused))
    }

    /// Count and log a peer manifest that the shadow partition cannot commit,
    /// so it keeps the log it has, and settle the objects its reads missed
    /// by what the refusal leaves open.
    #[expect(
        clippy::too_many_arguments,
        reason = "the pieces of one refused read and the partition it leaves"
    )]
    fn refuse_peer_manifest(
        &self,
        origin: &str,
        namespace: IggyNamespace,
        etag: String,
        listed_at: u64,
        partition: &IggyPartition<B, SB>,
        manifest: &PartitionManifest,
        error: PeerManifestCommitError,
    ) -> RefusedManifest {
        self.metrics.record_peer_manifest_refused(origin);
        tracing::warn!(
            shard = self.id,
            namespace_raw = namespace.inner(),
            origin,
            etag,
            %error,
            "refused a peer manifest; the shadow partition keeps the log it has"
        );
        let refused = RefusedManifest::new(etag, manifest, error);
        self.settle_missing_objects(namespace, partition, listed_at, Some(&refused));
        refused
    }

    /// Read `manifests` from the peer's store in the detached tasks of
    /// [`peer_manifest_passes`], and send the results of each task back to
    /// this shard's pump once that task ends.
    fn spawn_peer_manifest_reads(
        &self,
        source: &PeerManifestSource,
        origin: &str,
        listed_at: u64,
        manifests: Vec<PeerManifestToRead>,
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
            // A node of the retired cluster that still runs can store a
            // manifest of its own writer after its successor took the store
            // over. The peer follows the successor now, so adopting the
            // retired writer's manifest would put the retired cluster's
            // messages into the shadow at offsets the successor fills with
            // other messages. Commit only a manifest of the followed cluster.
            if !self.peer_manifest_writer_followed(
                finished.identity,
                finished.namespace,
                &finished.origin,
                &manifest,
            ) {
                follow.refused = Some(RefusedManifest::writer(finished.identity, finished.etag));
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
            let Some(staged) = self.stage_peer_manifest(
                follow,
                &finished.origin,
                namespace,
                finished.etag,
                listed_at,
                partition,
                manifest,
                finished.succession.as_deref(),
            ) else {
                return;
            };
            staged
        };
        // The copy starts with the commit, so a shadow that serves what its
        // copy holds waits for the copy alone.
        if let Some(taken) = &taken {
            self.on_peer_manifest_taken(namespace, finished.created_revision, taken);
        }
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
/// manifests, and the recovery records that lead to their writers, see
/// [`read_successions`], between two reads of the peer's identity object of
/// its own, and ends with what it read. A pass whose first identity read
/// fails reads no manifest, and ends with that error for each of them.
pub fn peer_manifest_passes(
    source: &PeerManifestSource,
    origin: &str,
    listed_at: u64,
    manifests: Vec<PeerManifestToRead>,
) -> Vec<impl Future<Output = Vec<FinishedPeerManifestRead>> + use<>> {
    let mut passes = Vec::with_capacity(manifests.len().div_ceil(MANIFESTS_PER_PASS));
    let successions = SuccessionReads::default();
    let mut manifests = manifests.into_iter().peekable();
    while manifests.peek().is_some() {
        let pass = manifests.by_ref().take(MANIFESTS_PER_PASS).collect();
        passes.push(read_peer_manifests(
            source.clone(),
            successions.clone(),
            origin.to_owned(),
            listed_at,
            pass,
        ));
    }
    passes
}

/// A manifest that a pass read, and the records that lead to its writer.
type ReadManifest = Result<(PartitionManifest, Option<Arc<Succession>>), String>;

/// The records that lead from one writer to another, or why a pass could
/// not read them.
type ReadSuccession = Result<Option<Arc<Succession>>, String>;

/// The reads of the recovery records that the passes of one listing of a
/// peer share, by the writers they lead from and to. Each pair is read once
/// for the listing, however many passes of [`MANIFESTS_PER_PASS`] manifests
/// need it, also while the passes run at the same time.
#[derive(Clone, Default)]
struct SuccessionReads(Rc<RefCell<BTreeMap<(u128, u128), SuccessionRead>>>);

/// One read of the records between two writers, which every pass that
/// needs them awaits.
type SuccessionRead = Shared<LocalBoxFuture<'static, ReadSuccession>>;

impl SuccessionReads {
    /// The records from the one that retired `retired` to one that names
    /// `successor`, read once under the peer's root of `layout`.
    fn read(
        &self,
        objects: &Rc<dyn RemoteObjects>,
        layout: &KeyLayout,
        retired: u128,
        successor: u128,
    ) -> SuccessionRead {
        self.0
            .borrow_mut()
            .entry((retired, successor))
            .or_insert_with(|| {
                let objects = Rc::clone(objects);
                let layout = layout.clone();
                async move {
                    read_succession(&*objects, &layout, retired, successor)
                        .await
                        .map(|succession| succession.map(Arc::new))
                        .map_err(|error| {
                            format!("reading a recovery record of the geo peer failed: {error}")
                        })
                }
                .boxed_local()
                .shared()
            })
            .clone()
    }
}

async fn read_peer_manifests(
    source: PeerManifestSource,
    successions: SuccessionReads,
    origin: String,
    listed_at: u64,
    manifests: Vec<PeerManifestToRead>,
) -> Vec<FinishedPeerManifestRead> {
    let objects = &*source.objects;
    let identity_key = source.layout.identity_key();
    let before = read_identity(objects, &identity_key).await;
    let (reads, identity) = match &before {
        Err(error) => {
            let error = format!("reading the identity object of the geo peer failed: {error}");
            let reads: Vec<ReadManifest> = manifests.iter().map(|_| Err(error.clone())).collect();
            (reads, IdentityBracket::Unread)
        }
        Ok(claim) => {
            let outcomes = join_all(manifests.iter().map(|manifest| async move {
                match objects.get_range(&manifest.listed.key, 0..u64::MAX).await {
                    Ok(object) => {
                        PartitionManifest::decode(&object.bytes).map_err(|error| error.to_string())
                    }
                    Err(error) => Err(error.to_string()),
                }
            }))
            .await;
            let shared = source.status.succession();
            let reads = read_successions(
                (&source.objects, &source.layout),
                claim,
                (shared.as_ref(), &successions),
                &manifests,
                outcomes,
            )
            .await;
            let after = read_identity(objects, &identity_key).await;
            (reads, IdentityBracket::of(&before, &after))
        }
    };
    manifests
        .into_iter()
        .zip(reads)
        .map(|(manifest, read)| {
            let (outcome, succession) = match read {
                Ok((fetched, succession)) => (Ok(fetched), succession),
                Err(error) => (Err(error), None),
            };
            FinishedPeerManifestRead {
                namespace: manifest.listed.namespace,
                created_revision: manifest.listed.created_revision,
                origin: origin.clone(),
                etag: manifest.listed.etag,
                listed_at,
                outcome,
                succession,
                identity,
            }
        })
        .collect()
}

/// Each of the `outcomes` of the reads of `manifests`, with the recovery
/// records under the peer's root of `layout` that lead to its writer from
/// the writer of the manifest its shadow partition committed, when the two
/// differ and `claim`, the identity read that opened the pass, names the
/// fetched writer. A manifest of any other writer is refused on the pump,
/// see [`manifest_writer_followed`], so its records are not read.
///
/// The records that shard 0 shares, `shared`, answer first: a manifest whose
/// writers they lead between takes them, and the pass reads nothing for it.
/// Otherwise the passes of the listing follow each pair of writers once, see
/// [`SuccessionReads`]. A read of a record that fails fails the read of each
/// manifest that needs it, so the next listing reads them again, as it reads
/// a manifest whose own read failed.
async fn read_successions(
    (objects, layout): (&Rc<dyn RemoteObjects>, &KeyLayout),
    claim: &IdentityRead,
    (shared, successions): (Option<&Arc<Succession>>, &SuccessionReads),
    manifests: &[PeerManifestToRead],
    outcomes: Vec<Result<PartitionManifest, String>>,
) -> Vec<ReadManifest> {
    let claimed = match claim {
        IdentityRead::Found(identity) => Some(identity.cluster_uid),
        IdentityRead::Missing | IdentityRead::Invalid => None,
    };
    let mut reads = Vec::with_capacity(outcomes.len());
    for (manifest, outcome) in manifests.iter().zip(outcomes) {
        let fetched = match outcome {
            Ok(fetched) => fetched,
            Err(error) => {
                reads.push(Err(error));
                continue;
            }
        };
        let retired = manifest.committed_writer;
        let successor = fetched.writer.cluster_uid;
        if retired == 0 || successor == 0 || retired == successor || claimed != Some(successor) {
            reads.push(Ok((fetched, None)));
            continue;
        }
        // Shard 0 drops its records once committed metadata follows the
        // successor, so the read hands them on rather than counting on the
        // pump to find them there.
        if let Some(shared) =
            shared.filter(|shared| shared.successor() == successor && shared.leads_from(retired))
        {
            reads.push(Ok((fetched, Some(Arc::clone(shared)))));
            continue;
        }
        let walk = successions.read(objects, layout, retired, successor).await;
        reads.push(walk.map(|succession| (fetched, succession)));
    }
    reads
}

/// The recovery records under the peer's root of `layout` from the one that
/// retired `retired` to one that names `successor` its successor. `None`
/// when they do not lead there: a record is missing or unreadable, which
/// ends a chain of shard 0's check too, or the chain comes back to a cluster
/// it passed or runs past [`RECOVERY_RECORDS_PER_WALK`].
///
/// # Errors
/// Any error of a record read but a missing object.
async fn read_succession(
    objects: &dyn RemoteObjects,
    layout: &KeyLayout,
    retired: u128,
    successor: u128,
) -> Result<Option<Succession>, ObjectStoreError> {
    let mut records: Vec<RecoveryRecord> = Vec::new();
    let mut at = retired;
    while records.len() < RECOVERY_RECORDS_PER_WALK
        && !records
            .iter()
            .any(|record| record.retired_cluster_uid == at)
    {
        let Some(record) = read_recovery_record(objects, layout, at).await? else {
            return Ok(None);
        };
        at = record.successor_cluster_uid;
        records.push(record);
        if at == successor {
            return Ok(Some(Succession::new(successor, records)));
        }
    }
    Ok(None)
}

/// The record that retired `retired_cluster_uid` under the root of
/// `layout`, `None` when no object is under its key or the object is not
/// that record.
///
/// # Errors
/// Any error of the read but a missing object.
async fn read_recovery_record(
    objects: &dyn RemoteObjects,
    layout: &KeyLayout,
    retired_cluster_uid: u128,
) -> Result<Option<RecoveryRecord>, ObjectStoreError> {
    match objects
        .get_range(&layout.recovery_key(retired_cluster_uid), 0..u64::MAX)
        .await
    {
        Ok(object) => Ok(RecoveryRecord::decode(&object.bytes)
            .ok()
            .filter(|record| record.retired_cluster_uid == retired_cluster_uid)),
        // An empty object has no readable range.
        Err(ObjectStoreError::NotFound { .. } | ObjectStoreError::InvalidRange { .. }) => Ok(None),
        Err(error) => Err(error),
    }
}

/// The commands that move a shadow partition toward a peer manifest, and
/// why they stop short of it when they do.
type PeerManifestCommands = (
    Vec<Message<RoutedRequestHeader>>,
    Option<PeerManifestCommitError>,
);

/// Below which offset a shadow partition keeps its `committed` log before it
/// follows `fetched`: when an origin recovery retired the cluster that wrote
/// the log and `fetched` is of the successor that `succession` proves, the
/// lowest published end of the records between the two. `None` for any
/// other log, and for one whose writer is unknown.
fn retired_log_keeps_below(
    succession: &Succession,
    committed: &PartitionManifest,
    fetched: &PartitionManifest,
) -> Option<u64> {
    let writer = committed.writer.cluster_uid;
    if writer == 0
        || writer == fetched.writer.cluster_uid
        || fetched.writer.cluster_uid != succession.successor()
    {
        return None;
    }
    succession.keeps_below(writer, &committed.prefix)
}

/// Whether a peer manifest whose writer is `writer_cluster_uid` may be
/// committed under the identity `bracket` that the reads around it found. The
/// reads name the cluster this node follows; a manifest of another writer is
/// one a retired cluster stored before, or after a successor took over, and a
/// shadow that adopts it diverges from the followed cluster's log.
const fn manifest_writer_followed(bracket: IdentityBracket, writer_cluster_uid: u128) -> bool {
    // A manifest of a build that recorded no writer reads as cluster_uid 0;
    // adopt it, so an older-format manifest is still followed.
    if writer_cluster_uid == 0 {
        return true;
    }
    match bracket {
        IdentityBracket::Held(cluster_uid) => writer_cluster_uid == cluster_uid,
        IdentityBracket::Moved | IdentityBracket::Unread => false,
    }
}

#[cfg(test)]
mod tests {
    use iggy_object_store::{ManifestWriter, ObjectPrefix, RecoveredCutover, RecoveryRecord};

    use super::*;

    const FOLLOWED: u128 = 0x0a0a;
    const RETIRED: u128 = 0x0b0b;
    const BETWEEN: u128 = 0x0c0c;

    const PREFIX: ObjectPrefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 2,
        partition_id: 0,
        created_revision: 7,
    };

    fn record(retired: u128, successor: u128, published_end: u64) -> RecoveryRecord {
        RecoveryRecord {
            retired_cluster_uid: retired,
            successor_cluster_uid: successor,
            recovered_at: 1,
            adopted_unproven: true,
            partitions: vec![RecoveredCutover {
                prefix: PREFIX,
                published_end,
                proven_end: published_end,
                cutover: published_end + 5,
            }],
        }
    }

    fn manifest_of(writer: u128) -> PartitionManifest {
        PartitionManifest {
            prefix: PREFIX,
            published_at: 1,
            writer: ManifestWriter {
                cluster_uid: writer,
                ..ManifestWriter::default()
            },
            floor: None,
            trim_point: None,
            segments_keyed_by_both_offsets: true,
            may_hold_unpublished_whole_batches: false,
            segments: Vec::new(),
        }
    }

    /// The commands of a successor's manifest stop after the rewind. The
    /// refusal waits while the committed log is still the retired writer's,
    /// as when the partition refused the rewind command, so the next listing
    /// of the etag reads it and proposes the rewind again. Once the rewind
    /// commits, the refusal stands for the etag.
    #[test]
    fn given_a_refusal_after_a_proposed_rewind_when_the_rewind_has_not_committed_should_read_the_etag_again()
     {
        let mut follow = Follow::default();
        let refused = RefusedManifest {
            etag: "e1".to_owned(),
            followed_cluster: None,
            retryable_offsets: Vec::new(),
        };

        follow.refuse_after_rewind(refused, FOLLOWED);
        follow.observe_rewind(&manifest_of(RETIRED));
        let before = follow
            .refused
            .as_ref()
            .is_some_and(|refused| refused.still_applies("e1", Some(FOLLOWED)));
        follow.observe_rewind(&manifest_of(FOLLOWED));
        let after = follow
            .refused
            .as_ref()
            .is_some_and(|refused| refused.still_applies("e1", Some(FOLLOWED)));

        assert!(
            !before,
            "the rewind did not take, so the etag is read again"
        );
        assert!(after, "the rewind took, so the refusal stands");
        assert!(follow.rewinding.is_none());
    }

    /// A log of the retired cluster keeps its segments below the published
    /// end of its record once the successor's manifest arrives, and below
    /// the lowest one over every recovery between the two.
    #[test]
    fn given_a_log_of_a_retired_writer_when_the_successor_manifest_arrives_should_keep_it_below_the_published_end()
     {
        let once = Succession::new(FOLLOWED, [record(RETIRED, FOLLOWED, 20)]);
        let twice = Succession::new(
            FOLLOWED,
            [record(RETIRED, BETWEEN, 20), record(BETWEEN, FOLLOWED, 12)],
        );

        assert_eq!(
            retired_log_keeps_below(&once, &manifest_of(RETIRED), &manifest_of(FOLLOWED)),
            Some(20)
        );
        assert_eq!(
            retired_log_keeps_below(&twice, &manifest_of(RETIRED), &manifest_of(FOLLOWED)),
            Some(12)
        );
        assert_eq!(
            retired_log_keeps_below(&twice, &manifest_of(BETWEEN), &manifest_of(FOLLOWED)),
            Some(12)
        );
    }

    /// Only a log of a retired writer and a manifest of its successor ask
    /// for a rewind: a log the successor wrote already, one of an older
    /// build that names no writer, a manifest of another writer, and a
    /// partition the successor did not take keep their log.
    #[test]
    fn given_any_other_log_or_manifest_when_checking_for_a_rewind_should_keep_the_log() {
        let succession = Succession::new(FOLLOWED, [record(RETIRED, FOLLOWED, 20)]);
        let other_partition = PartitionManifest {
            prefix: ObjectPrefix {
                partition_id: 1,
                ..PREFIX
            },
            ..manifest_of(RETIRED)
        };

        for (committed, fetched) in [
            (manifest_of(FOLLOWED), manifest_of(FOLLOWED)),
            (manifest_of(0), manifest_of(FOLLOWED)),
            (manifest_of(RETIRED), manifest_of(RETIRED)),
            (manifest_of(RETIRED), manifest_of(BETWEEN)),
            (other_partition, manifest_of(FOLLOWED)),
        ] {
            assert_eq!(
                retired_log_keeps_below(&succession, &committed, &fetched),
                None,
                "{:?} then {:?}",
                committed.writer.cluster_uid,
                fetched.writer.cluster_uid
            );
        }
    }

    /// Records that do not lead from the writer to the successor, or that
    /// come back to a cluster, say nothing of the writer's log.
    #[test]
    fn given_records_that_do_not_lead_to_the_successor_when_asking_should_answer_nothing() {
        let elsewhere = Succession::new(FOLLOWED, [record(RETIRED, BETWEEN, 20)]);
        let around = Succession::new(
            FOLLOWED,
            [record(RETIRED, BETWEEN, 20), record(BETWEEN, RETIRED, 10)],
        );

        assert_eq!(elsewhere.keeps_below(RETIRED, &PREFIX), None);
        assert_eq!(around.keeps_below(RETIRED, &PREFIX), None);
        assert_eq!(around.keeps_below(FOLLOWED, &PREFIX), None);
    }

    #[test]
    fn given_a_manifest_of_the_followed_cluster_when_checking_the_writer_should_accept_it() {
        assert!(manifest_writer_followed(
            IdentityBracket::Held(FOLLOWED),
            FOLLOWED
        ));
    }

    #[test]
    fn given_a_manifest_of_another_writer_when_checking_the_writer_should_refuse_it() {
        // The retired cluster still running stores its own writer after the
        // successor FOLLOWED took the store over.
        assert!(!manifest_writer_followed(
            IdentityBracket::Held(FOLLOWED),
            RETIRED
        ));
    }

    #[test]
    fn given_an_unheld_identity_when_checking_the_writer_should_refuse_it() {
        assert!(!manifest_writer_followed(IdentityBracket::Moved, FOLLOWED));
        assert!(!manifest_writer_followed(IdentityBracket::Unread, FOLLOWED));
    }

    #[test]
    fn given_a_manifest_without_a_writer_when_checking_the_writer_should_accept_it() {
        // An older-format manifest records no writer, which reads as 0.
        assert!(manifest_writer_followed(IdentityBracket::Held(FOLLOWED), 0));
    }

    #[test]
    fn given_a_writer_refusal_when_the_etag_or_followed_cluster_changes_should_read_it_again() {
        let refused = RefusedManifest {
            etag: "e1".to_owned(),
            followed_cluster: Some(FOLLOWED),
            retryable_offsets: Vec::new(),
        };
        // The same manifest under the same followed cluster stays refused.
        assert!(refused.still_applies("e1", Some(FOLLOWED)));
        // An outage that reads no identity does not read it again.
        assert!(refused.still_applies("e1", None));
        // A new etag, or a new followed cluster, reads it again.
        assert!(!refused.still_applies("e2", Some(FOLLOWED)));
        assert!(!refused.still_applies("e1", Some(RETIRED)));
    }

    #[test]
    fn given_a_command_refusal_when_only_the_etag_changes_should_read_it_again() {
        let refused = RefusedManifest {
            etag: "e1".to_owned(),
            followed_cluster: None,
            retryable_offsets: Vec::new(),
        };
        // A command refusal depends on the manifest's bytes alone.
        assert!(refused.still_applies("e1", Some(FOLLOWED)));
        assert!(refused.still_applies("e1", Some(RETIRED)));
        assert!(!refused.still_applies("e2", Some(FOLLOWED)));
    }
}
