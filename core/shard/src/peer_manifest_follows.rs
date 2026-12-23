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

use consensus::PartitionsHandle;
use futures::future::join_all;
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{IggyExpiry, IggyTimestamp};
use iggy_object_store::PartitionManifest;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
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
    /// This shard's numbers for the commands it proposes.
    requests: Cell<u64>,
}

#[derive(Default)]
struct Follow {
    origin: String,
    created_revision: u64,
    /// The etag of the manifest that the partition committed.
    committed: Option<String>,
    /// A manifest whose commands this shard proposed, by its etag.
    proposed: Option<(String, PartitionManifest)>,
    /// A manifest the shard refused, which it reads again only once the
    /// refusal stops applying, see [`RefusedManifest::still_applies`].
    refused: Option<RefusedManifest>,
    /// When a listing first found an etag the partition has not committed,
    /// in microseconds since the Unix epoch.
    behind_since: Option<u64>,
    reading: bool,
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
}

impl RefusedManifest {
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
        }
    }

    /// A refusal of the manifest `etag` that the shadow partition could not
    /// turn into commands, which depends on the manifest's bytes alone, so a
    /// later listing reads it again once the etag changes.
    const fn command(etag: String) -> Self {
        Self {
            etag,
            followed_cluster: None,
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

    /// Hand shard `shard` the manifests that a listing of the peer `origin`
    /// found for the shadow partitions it owns. A refused frame is picked up
    /// by the next listing.
    pub fn send_peer_manifests_listed(
        &self,
        shard: u16,
        origin: String,
        now: IggyTimestamp,
        manifests: Vec<ListedPeerManifest>,
    ) {
        let Some(sender) = self.senders.get(usize::from(shard)) else {
            return;
        };
        // The next listing of shard 0 hands the manifests out again.
        let _: Option<()> = sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::PeerManifestsListed {
                origin,
                now,
                manifests,
            }))
            .ok();
    }

    /// Start a read of each listed manifest that the partition here has not
    /// committed, on the partitions whose primary this replica is.
    pub(crate) async fn on_peer_manifests_listed(
        &self,
        origin: &str,
        now: IggyTimestamp,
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
        // starts afresh when it comes back.
        follows.retain(|namespace, follow| {
            follow.origin != origin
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
            if partition.peer_log().is_none() || !partition.state_machines_current() {
                let _: Option<Follow> = follows.remove(&manifest.namespace);
                continue;
            }
            let follow = follows.entry(manifest.namespace).or_default();
            origin.clone_into(&mut follow.origin);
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
            if follow.reading
                || follow
                    .refused
                    .as_ref()
                    .is_some_and(|refused| refused.still_applies(&manifest.etag, followed))
            {
                continue;
            }
            follow.reading = true;
            self.metrics.record_peer_manifest_read(origin);
            reads.push(manifest);
        }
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
                    follow.refused = Some(RefusedManifest::command(finished.etag));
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
    use super::*;

    const FOLLOWED: u128 = 0x0a0a;
    const RETIRED: u128 = 0x0b0b;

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
        };
        // A command refusal depends on the manifest's bytes alone.
        assert!(refused.still_applies("e1", Some(FOLLOWED)));
        assert!(refused.still_applies("e1", Some(RETIRED)));
        assert!(!refused.still_applies("e2", Some(FOLLOWED)));
    }
}
