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
use std::collections::{BTreeMap, HashMap};
use std::rc::Rc;

use consensus::{MetadataHandle, PartitionsHandle};
use futures::future::join_all;
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{IggyError, IggyExpiry, IggyTimestamp};
use iggy_object_store::PartitionManifest;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use partitions::{DiskIndexFiles, IndexFiles, RemoteObjects};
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

/// Payload for [`LifecycleFrame::PeerManifestsListed`].
pub struct ListedPeerManifests {
    /// The geo peer whose listing found the manifests.
    pub origin: String,
    /// The wall-clock time of the pass.
    pub now: IggyTimestamp,
    /// The monotonic time when shard 0 started the listing pass.
    pub listed_at: u64,
    /// Peer stream IDs covered by an early subset listing, or `None` when
    /// the listing covered every wanted stream of `origin`.
    pub listed_streams: Option<Vec<u64>>,
    /// The manifests that the listing found.
    pub manifests: Vec<ListedPeerManifest>,
}

/// What the task reading a peer manifest hands back to the pump.
pub struct FinishedPeerManifestRead {
    pub(crate) namespace: IggyNamespace,
    pub(crate) created_revision: u64,
    pub(crate) origin: String,
    pub(crate) etag: String,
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
    /// Per-partition memory of a missing origin object on the current committed
    /// manifest so retries request at most one early refresh and stop remapping
    /// once a post-miss listing leaves the manifest unchanged.
    missing_objects: RefCell<HashMap<IggyNamespace, MissingObjectState>>,
    /// This shard's numbers for the commands it proposes.
    requests: Cell<u64>,
}

/// Identifies the committed peer manifest state of a shadow partition so we
/// can tell whether a post-miss listing advanced the partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ManifestFingerprint {
    published_at: u64,
    floor: Option<u64>,
    trim_point: Option<u64>,
    segment_count: usize,
    first_segment: Option<(u64, u64)>,
}

impl ManifestFingerprint {
    fn of(manifest: Option<&PartitionManifest>) -> Option<Self> {
        let manifest = manifest?;
        Some(Self {
            published_at: manifest.published_at,
            floor: manifest.floor,
            trim_point: manifest.trim_point,
            segment_count: manifest.segments.len(),
            first_segment: manifest
                .segments
                .first()
                .map(|segment| (segment.start_offset, segment.end_offset)),
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum MissingObjectState {
    RefreshPending {
        origin: String,
        peer_stream_id: u64,
        created_revision: u64,
        fingerprint: Option<ManifestFingerprint>,
        requested_at: u64,
    },
    Exhausted {
        created_revision: u64,
        fingerprint: Option<ManifestFingerprint>,
    },
}

#[derive(Default)]
struct Follow {
    origin: String,
    peer_stream_id: u64,
    created_revision: u64,
    /// The etag of the manifest that the partition committed.
    committed: Option<String>,
    /// A manifest whose commands this shard proposed, by its etag.
    proposed: Option<(String, PartitionManifest)>,
    /// The etag of a manifest that the peer log refused. The shard reads it
    /// again only once the etag changes.
    refused: Option<String>,
    /// When a listing first found an etag the partition has not committed,
    /// in microseconds since the Unix epoch.
    behind_since: Option<u64>,
    reading: bool,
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

    /// When a poll of a live, store-backed shadow partition hits a missing
    /// remote object, treat it as a stale manifest once and ask shard 0 to
    /// refresh that stream immediately. Once a listing started after the miss
    /// settles without advancing the manifest, return `TieredReadFailed`.
    pub(crate) fn remap_missing_shadow_object(
        &self,
        namespace: IggyNamespace,
        missing_remote_object: bool,
        error: IggyError,
    ) -> IggyError
    where
        M: StreamsFrontend,
    {
        if !missing_remote_object || !matches!(error, IggyError::TieredReadFailed) {
            return error;
        }
        let Some((origin, peer_stream_id)) = self.live_store_shadow_source(namespace) else {
            return error;
        };
        let (created_revision, fingerprint) = self
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .map_or((0, None), |partition| {
                (
                    partition.created_revision(),
                    ManifestFingerprint::of(partition.committed_peer_manifest()),
                )
            });
        let mut missing = self.peer_manifest_follows.missing_objects.borrow_mut();
        match missing.get(&namespace) {
            Some(MissingObjectState::RefreshPending {
                created_revision: recorded_revision,
                fingerprint: recorded_fingerprint,
                ..
            }) if *recorded_revision == created_revision
                && *recorded_fingerprint == fingerprint =>
            {
                return IggyError::TransientNotAccepted;
            }
            Some(MissingObjectState::Exhausted {
                created_revision: recorded_revision,
                fingerprint: recorded_fingerprint,
            }) if *recorded_revision == created_revision
                && *recorded_fingerprint == fingerprint =>
            {
                return error;
            }
            _ => {}
        }
        let _: Option<MissingObjectState> = missing.insert(
            namespace,
            MissingObjectState::RefreshPending {
                origin: origin.clone(),
                peer_stream_id,
                created_revision,
                fingerprint,
                requested_at: self.bus.monotonic_micros(),
            },
        );
        drop(missing);
        self.request_peer_manifest_refresh(&origin, peer_stream_id);
        IggyError::TransientNotAccepted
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
            None,
            manifests,
        );
    }

    /// Hand shard `shard` the manifests from a listing of `origin` started at
    /// monotonic timestamp `listed_at`. `listed_streams` names the peer stream
    /// IDs covered by an early subset pass, or `None` for a full pass.
    pub fn send_peer_manifests_listed_for(
        &self,
        shard: u16,
        origin: String,
        now: IggyTimestamp,
        listed_at: u64,
        listed_streams: Option<Vec<u64>>,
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
                    listed_streams,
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
        listed_streams: Option<&[u64]>,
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
        let covers_stream = |peer_stream_id: u64| {
            listed_streams.is_none_or(|streams| streams.contains(&peer_stream_id))
        };
        // A partition that left the listing, or whose primary moved away,
        // starts afresh when it comes back. Subset listings only prune streams
        // that were actually listed.
        follows.retain(|namespace, follow| {
            follow.origin != origin
                || !covers_stream(follow.peer_stream_id)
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
            if let Some((etag, target)) = &follow.proposed
                && partition
                    .committed_peer_manifest()
                    .is_some_and(|committed| {
                        committed.segments == target.segments
                            && committed.floor == target.floor
                            && committed.trim_point == target.trim_point
                    })
            {
                follow.committed = Some(etag.clone());
                follow.proposed = None;
            }
            if follow.committed.as_ref() == Some(&manifest.etag) {
                follow.behind_since = None;
                continue;
            }
            let _: &mut u64 = follow.behind_since.get_or_insert(now.as_micros());
            if follow.reading || follow.refused.as_ref() == Some(&manifest.etag) {
                continue;
            }
            follow.reading = true;
            self.metrics.record_peer_manifest_read(origin);
            reads.push(manifest);
        }
        self.settle_missing_objects_after_listing(
            origin,
            listed_at,
            listed_streams,
            partitions,
            &follows,
        );
        if !reads.is_empty() {
            self.spawn_peer_manifest_reads(&source, origin, reads);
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

    /// Settle pending missing-object remaps once a listing started after the
    /// miss finishes without starting a read or proposing a newer manifest.
    fn settle_missing_objects_after_listing(
        &self,
        origin: &str,
        listed_at: u64,
        listed_streams: Option<&[u64]>,
        partitions: &partitions::IggyPartitions<B, SB>,
        follows: &HashMap<IggyNamespace, Follow>,
    ) {
        let mut missing = self.peer_manifest_follows.missing_objects.borrow_mut();
        missing.retain(|namespace, state| {
            let MissingObjectState::RefreshPending {
                origin: miss_origin,
                peer_stream_id,
                created_revision,
                fingerprint,
                requested_at,
            } = state
            else {
                return true;
            };
            let covered = listed_streams.is_none_or(|streams| streams.contains(peer_stream_id));
            if miss_origin != origin || !covered || listed_at < *requested_at {
                return true;
            }
            let Some(partition) = partitions
                .peek_by_ns(namespace)
                .filter(|partition| partition.created_revision() == *created_revision)
            else {
                return false;
            };
            let current = ManifestFingerprint::of(partition.committed_peer_manifest());
            if current != *fingerprint {
                return false;
            }
            if follows
                .get(namespace)
                .is_some_and(|follow| follow.reading || follow.proposed.is_some())
            {
                return true;
            }
            *state = MissingObjectState::Exhausted {
                created_revision: *created_revision,
                fingerprint: *fingerprint,
            };
            true
        });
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
        manifests: Vec<ListedPeerManifest>,
    ) {
        let Some(sender) = self.senders.get(self.id as usize) else {
            return;
        };
        for pass in peer_manifest_passes(source, origin, manifests) {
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

    /// Commit a manifest that a read brought back, when the partition is
    /// still the one that started the read and this replica its primary.
    pub(crate) async fn on_peer_manifest_read(&self, finished: FinishedPeerManifestRead)
    where
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let (requests, taken) = {
            let mut follows = self.peer_manifest_follows.follows.borrow_mut();
            let Some(follow) = follows
                .get_mut(&finished.namespace)
                .filter(|follow| follow.created_revision == finished.created_revision)
            else {
                return;
            };
            follow.reading = false;
            let manifest = match finished.outcome {
                Ok(manifest) => manifest,
                Err(error) => {
                    self.metrics
                        .record_peer_manifest_read_failure(&finished.origin);
                    tracing::debug!(
                        shard = self.id,
                        namespace_raw = finished.namespace.inner(),
                        origin = finished.origin,
                        error,
                        "reading a peer manifest failed; the next listing reads it again"
                    );
                    return;
                }
            };
            // Checked on the pump, so a status that shard 0 moved while the
            // task ran counts too.
            if !self
                .peer_manifest_source(&finished.origin)
                .is_some_and(|source| source.status.adopts(finished.identity))
            {
                self.metrics
                    .record_peer_manifest_read_failure(&finished.origin);
                tracing::debug!(
                    shard = self.id,
                    namespace_raw = finished.namespace.inner(),
                    origin = finished.origin,
                    identity = ?finished.identity,
                    "the identity object of the geo peer did not name the cluster this node reads \
                     before and after the manifest read; the next listing reads it again"
                );
                return;
            }
            let Some(partition) = self
                .plane
                .partitions()
                .get_by_ns(&finished.namespace)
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
                    self.exhaust_pending_missing_object(
                        finished.namespace,
                        finished.created_revision,
                        ManifestFingerprint::of(partition.committed_peer_manifest()),
                    );
                    return;
                }
                Ok(requests) => {
                    self.peer_manifest_follows
                        .requests
                        .set(first.wrapping_add(requests.len() as u64));
                    let taken = manifest.clone();
                    follow.proposed = Some((finished.etag, manifest));
                    (requests, taken)
                }
                Err(error) => {
                    self.metrics.record_peer_manifest_refused(&finished.origin);
                    tracing::warn!(
                        shard = self.id,
                        namespace_raw = finished.namespace.inner(),
                        origin = finished.origin,
                        etag = finished.etag,
                        %error,
                        "refused a peer manifest; the shadow partition keeps the log it has"
                    );
                    follow.refused = Some(finished.etag);
                    self.exhaust_pending_missing_object(
                        finished.namespace,
                        finished.created_revision,
                        ManifestFingerprint::of(partition.committed_peer_manifest()),
                    );
                    return;
                }
            }
        };
        // The copy starts with the commit, so a shadow that serves what its
        // copy holds waits for the copy alone.
        self.on_peer_manifest_taken(finished.namespace, finished.created_revision, &taken);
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

    fn exhaust_pending_missing_object(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        current: Option<ManifestFingerprint>,
    ) {
        let mut missing = self.peer_manifest_follows.missing_objects.borrow_mut();
        if let Some(state) = missing.get_mut(&namespace)
            && let MissingObjectState::RefreshPending {
                created_revision: recorded_revision,
                fingerprint,
                ..
            } = state
            && *recorded_revision == created_revision
            && *fingerprint == current
        {
            *state = MissingObjectState::Exhausted {
                created_revision,
                fingerprint: current,
            };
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
    manifests: Vec<ListedPeerManifest>,
) -> Vec<impl Future<Output = Vec<FinishedPeerManifestRead>> + use<>> {
    let mut passes = Vec::with_capacity(manifests.len().div_ceil(MANIFESTS_PER_PASS));
    let mut manifests = manifests.into_iter().peekable();
    while manifests.peek().is_some() {
        let pass = manifests.by_ref().take(MANIFESTS_PER_PASS).collect();
        passes.push(read_peer_manifests(source.clone(), origin.to_owned(), pass));
    }
    passes
}

async fn read_peer_manifests(
    source: PeerManifestSource,
    origin: String,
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
            outcome,
            identity,
        })
        .collect()
}
