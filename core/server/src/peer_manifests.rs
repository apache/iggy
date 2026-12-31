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

//! The listings of the manifests that the geo peers publish, which keep the
//! shadow partitions of this node up to date.
//!
//! Every `[geo] manifest_poll_interval`, shard 0 of each node finds the
//! shadow partitions whose primary this node is, as their last reported view
//! names it. For each peer stream that one of them serves, it lists
//! `meta/{stream_id}/` in the peer's store. That prefix holds the manifests
//! of the stream's partitions and nothing else: the fresh objects and topic
//! objects of the peer sit under other words of `meta/`. Shard 0 then hands
//! each shard the listed manifests of the shadow partitions it owns, with
//! their etags. The shard reads and commits the ones that changed, see
//! `shard::ListedPeerManifest`.
//!
//! A peer whose origin retired is listed no more.
//!
//! At the same pace, and whatever the listings find, shard 0 hands each
//! shard the shadow partitions it owns whose primary this node is, of the
//! peers whose entry sets `keep_copy`, retired and detached ones too, for
//! the copies of their segments in this cluster's store, see
//! `shard::PeerCopyTarget`. A peer whose entry lists `keep_copy_topics`
//! has only the partitions of those topics handed out, see
//! [`CopySelection`].
//!
//! A listing of a peer that fails is tried again after a wait that doubles,
//! up to [`LIST_BACKOFF_MAX`]. The listings and reads go to the peer's own
//! tier service in its housekeeping class, so neither a slow peer nor a busy
//! one takes a job slot of this cluster's store, or one that a poll of a
//! shadow partition waits for.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;
use std::time::Duration;

use configs::geo::{CopiedTopics, GeoConfig};
use consensus::MetadataHandle;
use iggy_binary_protocol::PrepareHeader;
use iggy_common::IggyTimestamp;
use iggy_object_store::{
    KeyLayout, ListRequest, ObjectPrefix, ObjectStore, TierExecutor, TierJobClass, TierJobRequest,
    TierScope, TierScopeToken,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::shadow::peer_stream_name;
use metadata::stm::stream::StreamsInner;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::shards_table::PartitionShards;
use shard::{ListedPeerManifest, PeerCopyTarget, PeerManifestCoverage};
use tracing::{debug, warn};

use crate::shell::{ShellBus, ShellShard};

/// The longest wait before a listing of a peer that failed is tried again.
pub const LIST_BACKOFF_MAX: Duration = Duration::from_mins(1);

/// The listings of the geo peers' manifests that shard 0 runs.
pub struct PeerManifestLister {
    /// In microseconds. `None` on a node without geo peers.
    interval: Option<u64>,
    keep_copy: CopySelection,
    state: Rc<RefCell<State>>,
}

/// The peers whose entry sets `keep_copy`, and which of their topics the
/// copy holds.
#[derive(Clone, Default)]
pub struct CopySelection {
    peers: BTreeMap<String, CopiedTopics>,
}

#[derive(Default)]
struct State {
    /// The task in flight. Dropping the scope cancels it.
    running: Option<TierScope>,
    /// When the next pass may start, on the bus's monotonic clock.
    next_pass_at: u64,
    /// When the copy passes may be handed out next, the same way.
    next_copy_pass_at: u64,
    /// Per origin, the listings in a row that failed and when the next one
    /// may start.
    backoff: BTreeMap<String, (u32, u64)>,
}

/// The shadow partitions of one peer stream whose primary this node is,
/// by the incarnation of the peer's partition.
struct Wanted {
    origin: String,
    peer_stream_id: u64,
    partitions: HashMap<ObjectPrefix, (IggyNamespace, u64)>,
}

/// Where this node is in its cluster.
#[derive(Clone, Copy)]
pub struct NodePlace {
    /// The replica ID of this node, which the geo passes compare with the
    /// primary of each partition.
    pub self_replica_id: u8,
    /// The number of replicas, from which a view picks the primary of each
    /// partition.
    pub replica_count: u8,
    /// Which shard of this node owns each partition.
    pub partition_shards: PartitionShards,
}

impl PeerManifestLister {
    #[must_use]
    pub fn new(config: &GeoConfig) -> Self {
        Self {
            interval: config
                .has_store_peers()
                .then(|| micros(config.manifest_poll_interval.get_duration())),
            keep_copy: CopySelection::new(config),
            state: Rc::default(),
        }
    }

    /// List all due origins at the regular interval. Between passes, only
    /// origins with a pending refresh can bypass the interval and backoff.
    pub fn pass<B, MJ, S, SB>(
        &self,
        shell: &Rc<ShellShard<B, MJ, S, SB>>,
        now: IggyTimestamp,
        monotonic_now: u64,
        place: NodePlace,
    ) where
        B: ShellBus + Unpin,
        MJ: JournalHandle + 'static,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        S: 'static,
        SB: SuperblockStore + 'static,
    {
        let Some(interval) = self.interval else {
            return;
        };
        if shell.id != 0 {
            return;
        }
        self.hand_out_copy_passes(shell, now, monotonic_now, place, interval);
        let mut lister_state = self.state.borrow_mut();
        if lister_state.running.is_some() {
            return;
        }
        let peers = shell.peer_stores();
        let refresh_streams: BTreeMap<String, BTreeSet<u64>> = peers
            .iter()
            .filter_map(|peer| {
                let streams = peer.shared_status().take_manifest_refresh_streams();
                (!streams.is_empty()).then(|| (peer.origin().to_owned(), streams))
            })
            .collect();
        let listed_at = shell.bus.monotonic_micros();
        let regular = monotonic_now >= lister_state.next_pass_at;
        if regular {
            lister_state.next_pass_at = monotonic_now.saturating_add(interval);
        } else if refresh_streams.is_empty() {
            return;
        }
        let regular_due = |origin: &str| {
            regular
                && lister_state
                    .backoff
                    .get(origin)
                    .is_none_or(|(_, next_at)| monotonic_now >= *next_at)
        };
        let due: Vec<Wanted> = shell.plane.metadata().mux_stm.streams().read(|inner| {
            wanted(inner, place, |origin, peer_stream_id| {
                regular_due(origin)
                    || refresh_streams
                        .get(origin)
                        .is_some_and(|streams| streams.contains(&peer_stream_id))
            })
        });
        let full_origins: BTreeMap<_, _> = peers
            .iter()
            .filter(|peer| regular_due(peer.origin()) && peer.service().is_some())
            .map(|peer| (peer.origin().to_owned(), OriginListing::full()))
            .collect();
        let scope = TierScope::new();
        let listings = prepare_listings(&peers, due, &scope);
        if listings.is_empty() && full_origins.is_empty() {
            return;
        }
        lister_state.running = Some(scope);
        drop(lister_state);
        let task_shard = Rc::clone(shell);
        let state = Rc::clone(&self.state);
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        shell.bus.spawn(async move {
            run_listings(
                task_shard,
                state,
                listings,
                full_origins,
                PassSchedule {
                    now,
                    monotonic_now: listed_at,
                    interval,
                    partition_shards: place.partition_shards,
                },
            )
            .await;
        });
    }

    /// Hand each shard the shadow partitions whose copy it keeps, at most
    /// once an interval. A shard that owns none gets an empty list, which
    /// ends the copies it kept of partitions that are not targets any more.
    fn hand_out_copy_passes<B, MJ, S, SB>(
        &self,
        shard: &ShellShard<B, MJ, S, SB>,
        now: IggyTimestamp,
        monotonic_now: u64,
        place: NodePlace,
        interval: u64,
    ) where
        B: ShellBus + Unpin,
        MJ: JournalHandle + 'static,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        S: 'static,
        SB: SuperblockStore + 'static,
    {
        if self.keep_copy.is_empty() {
            return;
        }
        {
            let mut state = self.state.borrow_mut();
            if monotonic_now < state.next_copy_pass_at {
                return;
            }
            state.next_copy_pass_at = monotonic_now.saturating_add(interval);
        }
        let node_targets = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| copy_targets(inner, place, &self.keep_copy));
        let partition_shards = place.partition_shards;
        let mut by_shard: Vec<Vec<PeerCopyTarget>> =
            vec![Vec::new(); usize::from(partition_shards.shard_count())];
        for target in node_targets {
            let owner = partition_shards.shard_for(&target.namespace);
            if let Some(owned) = by_shard.get_mut(usize::from(owner)) {
                owned.push(target);
            }
        }
        for (owner, targets) in by_shard.into_iter().enumerate() {
            if let Ok(owner) = u16::try_from(owner) {
                shard.send_peer_copy_pass(owner, now, targets);
            }
        }
    }

    /// Cancel the task in flight.
    pub fn stop(&self) {
        let mut state = self.state.borrow_mut();
        state.running = None;
    }
}

impl CopySelection {
    #[must_use]
    pub fn new(config: &GeoConfig) -> Self {
        Self {
            peers: config
                .peers
                .iter()
                .filter_map(|peer| Some((peer.origin.clone(), peer.copied_topics()?)))
                .collect(),
        }
    }

    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.peers.is_empty()
    }

    /// The origins of the peers that keep a copy.
    pub fn origins(&self) -> impl Iterator<Item = &str> {
        self.peers.keys().map(String::as_str)
    }

    /// Whether the copy of `origin` holds the topic `topic` of the shadow
    /// stream `shadow_stream`.
    #[must_use]
    pub fn holds(&self, origin: &str, shadow_stream: &str, topic: &str) -> bool {
        self.peers.get(origin).is_some_and(|topics| {
            topics.holds_every()
                || peer_stream_name(origin, shadow_stream)
                    .is_some_and(|stream| topics.holds(stream, topic))
        })
    }
}

impl State {
    /// End a pass: start the wait of each peer whose listing failed, and end
    /// it for each one whose listings succeeded.
    fn settle(
        &mut self,
        listings_failed: BTreeMap<String, bool>,
        monotonic_now: u64,
        interval: u64,
    ) {
        for (origin, failed) in listings_failed {
            if !failed {
                let _: Option<(u32, u64)> = self.backoff.remove(&origin);
                continue;
            }
            let (failures, _) = self.backoff.get(&origin).copied().unwrap_or_default();
            let failures = failures.saturating_add(1);
            if failures == 1 {
                warn!(
                    origin,
                    "listing the manifests of a geo peer failed; its shadow partitions keep what they hold"
                );
            }
            let next_at = monotonic_now.saturating_add(backoff(interval, failures));
            let _: Option<(u32, u64)> = self.backoff.insert(origin, (failures, next_at));
        }
        self.running = None;
    }
}

/// The wait before the next listing of a peer after `failures` in a row
/// that failed, in microseconds.
pub fn backoff(interval: u64, failures: u32) -> u64 {
    let factor = 1_u64 << failures.min(16);
    interval
        .saturating_mul(factor)
        .min(micros(LIST_BACKOFF_MAX))
        .max(interval)
}

/// Every key under `prefix` in the store of `service`, page by page.
pub async fn list_all<E: TierExecutor>(
    service: E,
    token: TierScopeToken,
    prefix: String,
) -> Result<Vec<(String, String)>, String> {
    let mut keys = Vec::new();
    let mut next: Option<String> = None;
    loop {
        let job_request = TierJobRequest::new(TierJobClass::Housekeeping, token.clone());
        let page_prefix = prefix.clone();
        let continuation = next.clone();
        let page = service
            .submit(job_request, move |store| async move {
                let first = ListRequest::new(&page_prefix);
                let request = continuation
                    .as_deref()
                    .map_or(first, |after| first.after(after));
                ObjectStore::list(&*store, &request).await
            })
            .await
            .map_err(|cancelled| cancelled.to_string())?
            .map_err(|error| error.to_string())?;
        keys.extend(
            page.objects
                .into_iter()
                .map(|object| (object.key, object.etag)),
        );
        match page.next {
            Some(after) => next = Some(after),
            None => return Ok(keys),
        }
    }
}

/// The listed manifests that name a wanted shadow partition.
fn listed(
    layout: &KeyLayout,
    wanted: &Wanted,
    keys: Vec<(String, String)>,
) -> Vec<ListedPeerManifest> {
    keys.into_iter()
        .filter_map(|(key, etag)| {
            let prefix = layout.parse_manifest_key(&key)?;
            let (namespace, created_revision) = *wanted.partitions.get(&prefix)?;
            Some(ListedPeerManifest {
                namespace,
                created_revision,
                key,
                etag,
            })
        })
        .collect()
}

/// Hand every shard the manifests of `origin` of the shadow partitions it
/// owns. A shard that owns none gets an empty list, which ends what it
/// followed of partitions that are not wanted here any more.
fn hand_out<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    origin: &str,
    now: IggyTimestamp,
    listed_at: u64,
    coverage: &PeerManifestCoverage,
    origin_manifests: Vec<ListedPeerManifest>,
    partition_shards: PartitionShards,
) where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut by_shard: Vec<Vec<ListedPeerManifest>> =
        vec![Vec::new(); usize::from(partition_shards.shard_count())];
    for manifest in origin_manifests {
        let owner = partition_shards.shard_for(&manifest.namespace);
        if let Some(owned) = by_shard.get_mut(usize::from(owner)) {
            owned.push(manifest);
        }
    }
    for (owner, manifests) in by_shard.into_iter().enumerate() {
        let Ok(owner) = u16::try_from(owner) else {
            continue;
        };
        shard.send_peer_manifests_listed_for(
            owner,
            origin.to_owned(),
            now,
            listed_at,
            coverage.clone(),
            manifests,
        );
    }
}

type StreamListing = (
    Wanted,
    KeyLayout,
    Box<
        dyn FnOnce() -> futures::future::LocalBoxFuture<
            'static,
            Result<Vec<(String, String)>, String>,
        >,
    >,
);

struct PassSchedule {
    now: IggyTimestamp,
    monotonic_now: u64,
    interval: u64,
    partition_shards: PartitionShards,
}

struct OriginListing {
    coverage: PeerManifestCoverage,
    manifests: Vec<ListedPeerManifest>,
}

impl OriginListing {
    const fn full() -> Self {
        Self {
            coverage: PeerManifestCoverage::ALL,
            manifests: Vec::new(),
        }
    }

    const fn early() -> Self {
        Self {
            coverage: PeerManifestCoverage::Early {
                listed: BTreeSet::new(),
            },
            manifests: Vec::new(),
        }
    }

    fn listed(&mut self, stream_id: u64, manifests: Vec<ListedPeerManifest>) {
        if let PeerManifestCoverage::Early { listed } = &mut self.coverage {
            let _: bool = listed.insert(stream_id);
        }
        self.manifests.extend(manifests);
    }

    fn failed(&mut self, stream_id: u64) {
        if let PeerManifestCoverage::Full { failed } = &mut self.coverage {
            let _: bool = failed.insert(stream_id);
        }
    }
}

fn prepare_listings<B: ShellBus + Unpin>(
    peers: &shard::peers::PeerStores<B>,
    due: Vec<Wanted>,
    scope: &TierScope,
) -> Vec<StreamListing> {
    let mut listings: Vec<StreamListing> = Vec::new();
    for wanted in due {
        let Some(peer) = peers.get(&wanted.origin) else {
            continue;
        };
        let Some(service) = peer.service() else {
            continue;
        };
        let layout = peer.layout().clone();
        let service = service.clone();
        let token = scope.token();
        let prefix = layout.stream_manifests_prefix(wanted.peer_stream_id);
        listings.push((
            wanted,
            layout,
            Box::new(move || Box::pin(list_all(service, token, prefix))),
        ));
    }
    listings
}

async fn run_listings<B, MJ, S, SB>(
    shard: Rc<ShellShard<B, MJ, S, SB>>,
    state: Rc<RefCell<State>>,
    listings: Vec<StreamListing>,
    mut found: BTreeMap<String, OriginListing>,
    schedule: PassSchedule,
) where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut failed: BTreeMap<String, bool> = BTreeMap::new();
    for (wanted, layout, list) in listings {
        let listing = found
            .entry(wanted.origin.clone())
            .or_insert_with(OriginListing::early);
        match list().await {
            Ok(keys) => {
                shard.metrics().record_peer_manifest_list(
                    &wanted.origin,
                    Some(schedule.now.as_micros() / 1_000_000),
                );
                let _: &mut bool = failed.entry(wanted.origin.clone()).or_insert(false);
                listing.listed(wanted.peer_stream_id, listed(&layout, &wanted, keys));
            }
            Err(error) => {
                shard
                    .metrics()
                    .record_peer_manifest_list(&wanted.origin, None);
                debug!(
                    origin = wanted.origin,
                    stream_id = wanted.peer_stream_id,
                    error,
                    "listing the manifests of a geo peer stream failed; the next pass lists them again"
                );
                listing.failed(wanted.peer_stream_id);
                let _: Option<bool> = failed.insert(wanted.origin, true);
            }
        }
    }
    for (origin, listing) in found {
        if matches!(&listing.coverage, PeerManifestCoverage::Early { listed } if listed.is_empty())
        {
            continue;
        }
        hand_out(
            &shard,
            &origin,
            schedule.now,
            schedule.monotonic_now,
            &listing.coverage,
            listing.manifests,
            schedule.partition_shards,
        );
    }
    state
        .borrow_mut()
        .settle(failed, schedule.monotonic_now, schedule.interval);
}

/// The shadow partitions whose primary this node is, as their last reported
/// view names it, grouped by peer stream. Only `(origin, peer_stream_id)`
/// pairs accepted by `include` allocate partition maps. A detached shadow
/// topic takes no new data, and nothing of a retired origin is followed, so
/// both are left out. So is a linked shadow topic, which follows no manifest:
/// the link between the clusters appends to its own log.
fn wanted(
    inner: &StreamsInner,
    place: NodePlace,
    include: impl Fn(&str, u64) -> bool,
) -> Vec<Wanted> {
    let mut wanted = Vec::new();
    for (stream_id, stream) in &inner.items {
        let Some(source) = stream.shadow.as_ref().filter(|source| {
            !inner.retired_origins.contains_key(&source.origin)
                && include(&source.origin, source.stream_id)
        }) else {
            continue;
        };
        let mut partitions = HashMap::new();
        for (topic_id, topic) in &stream.topics {
            let Some(shadow) = topic
                .shadow
                .filter(|shadow| !shadow.is_detached() && !shadow.is_linked())
            else {
                continue;
            };
            for partition in &topic.partitions {
                let namespace = IggyNamespace::new(stream_id, topic_id, partition.id);
                let view = inner
                    .stats_registry
                    .directory()
                    .get(namespace, partition.created_revision)
                    .map_or(partition.created_view, |status| status.view);
                if partition.primary_node(view, place.replica_count) != Some(place.self_replica_id)
                {
                    continue;
                }
                let _: Option<(IggyNamespace, u64)> = partitions.insert(
                    ObjectPrefix {
                        stream_id: source.stream_id,
                        topic_id: topic_id as u64,
                        partition_id: partition.id as u64,
                        created_revision: shadow.created_revision,
                    },
                    (namespace, partition.created_revision),
                );
            }
        }
        if !partitions.is_empty() {
            wanted.push(Wanted {
                origin: source.origin.clone(),
                peer_stream_id: source.stream_id,
                partitions,
            });
        }
    }
    wanted
}

/// The shadow partitions whose primary this node is, as their last
/// reported view names it, of the topics that `keep_copy` holds. Retired
/// origins and detached shadow topics are in: their copies still serve. A
/// linked shadow topic is out: it holds its own log, so it has no copy.
fn copy_targets(
    inner: &StreamsInner,
    place: NodePlace,
    keep_copy: &CopySelection,
) -> Vec<PeerCopyTarget> {
    let mut targets = Vec::new();
    for (stream_id, stream) in &inner.items {
        let Some(source) = stream.shadow.as_ref() else {
            continue;
        };
        for (topic_id, topic) in &stream.topics {
            if topic.shadow.is_none_or(|shadow| shadow.is_linked())
                || !keep_copy.holds(&source.origin, &stream.name, &topic.name)
            {
                continue;
            }
            for partition in &topic.partitions {
                let namespace = IggyNamespace::new(stream_id, topic_id, partition.id);
                let view = inner
                    .stats_registry
                    .directory()
                    .get(namespace, partition.created_revision)
                    .map_or(partition.created_view, |status| status.view);
                if partition.primary_node(view, place.replica_count) != Some(place.self_replica_id)
                {
                    continue;
                }
                targets.push(PeerCopyTarget {
                    namespace,
                    created_revision: partition.created_revision,
                    origin: source.origin.clone(),
                });
            }
        }
    }
    targets
}

pub fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// Shadow streams and peers that keep a copy of some of them, for the tests
/// of the selection.
#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names for each step"
)]
pub mod selection_fixtures {
    use configs::geo::{GeoConfig, GeoPeerConfig};
    use configs::tiered_storage::TieredStorageBackend;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::{WireIdentifier, WireName, WireOptions};
    use iggy_common::{GeoMode, IggyTimestamp};
    use metadata::stm::StateHandler;
    use metadata::stm::shadow::{
        ShadowRetention, ShadowStream, ShadowTopicRequest, ShadowTopicTarget, shadow_stream_name,
    };
    use metadata::stm::stream::StreamsInner;

    /// A peer's origin, the id and name of its stream, and the ids and names
    /// of the topics of that stream.
    type ShadowStreamOf = (
        &'static str,
        u64,
        &'static str,
        &'static [(u32, &'static str)],
    );

    /// A configuration with the peers `dc-b`, which keeps a copy of the
    /// topics `dc_b_topics` lists, and `dc-c`, which keeps a copy of all.
    pub fn copying(dc_b_topics: &[&str]) -> GeoConfig {
        let peer = |origin: &str, topics: &[&str]| GeoPeerConfig {
            origin: origin.to_owned(),
            backend: TieredStorageBackend::Fs,
            path: format!("/mnt/{origin}"),
            keep_copy: true,
            keep_copy_topics: topics.iter().map(|topic| (*topic).to_owned()).collect(),
            ..GeoPeerConfig::default()
        };
        GeoConfig {
            origin: "dc-a".to_owned(),
            peers: vec![peer("dc-b", dc_b_topics), peer("dc-c", &[])],
            ..GeoConfig::default()
        }
    }

    /// Shadow streams to select copies from: `dc-b` holds the topics `eu` (id 1)
    /// and `us` (id 2) of its stream `orders` (id 7), and `invoices` (id 1) of
    /// `billing` (id 8); `dc-c` holds `eu` (id 1) of its `orders` (id 7). Each
    /// topic has one partition, adopted at the peer's revision 40 plus its id.
    pub fn shadow_streams() -> StreamsInner {
        let mut inner = StreamsInner::new();
        let mut next_group = 100;
        let apply = |inner: &mut StreamsInner, request: &ShadowTopicRequest| {
            let reply = request.apply(inner, IggyTimestamp::now());
            assert_eq!(reply.code, 0, "{request:?}");
        };
        let name = |name: &str| WireName::new(name).expect("a test name fits a wire name");
        let shadows: [ShadowStreamOf; 3] = [
            ("dc-b", 7, "orders", &[(1, "eu"), (2, "us")]),
            ("dc-b", 8, "billing", &[(1, "invoices")]),
            ("dc-c", 7, "orders", &[(1, "eu")]),
        ];
        for (origin, peer_stream_id, stream_name, topics) in shadows {
            let source = ShadowStream {
                origin: origin.to_owned(),
                cluster_uid: 1,
                stream_id: peer_stream_id,
            };
            let shadow_name = shadow_stream_name(origin, stream_name).expect("a short name");
            apply(
                &mut inner,
                &ShadowTopicRequest::CreateStream {
                    source: source.clone(),
                    name: name(&shadow_name),
                },
            );
            let stream_id = inner
                .resolve_stream_id(&WireIdentifier::named(&shadow_name).expect("a short name"))
                .and_then(|stream_id| u32::try_from(stream_id).ok())
                .expect("the shadow stream was created");
            for &(topic_id, topic_name) in topics {
                next_group += 1;
                apply(
                    &mut inner,
                    &ShadowTopicRequest::AdoptTopic {
                        target: ShadowTopicTarget {
                            stream_id,
                            source: source.clone(),
                            topic_id,
                            created_revision: 40 + u64::from(topic_id),
                        },
                        create: Box::new(CreateTopicWithAssignmentsRequest {
                            request: CreateTopicRequest {
                                stream_id: WireIdentifier::numeric(stream_id),
                                partitions_count: 1,
                                name: name(topic_name),
                                options: WireOptions::empty(),
                            },
                            derived_options: WireOptions::empty(),
                            partitions: vec![CreatedPartitionAssignment {
                                partition_id: 0,
                                consensus_group_id: next_group,
                                initial_view: 0,
                                members: Vec::new(),
                            }],
                            initial_segments_count: 1,
                        }),
                        retention: ShadowRetention::default(),
                        geo_mode: GeoMode::Geo,
                        origin_tiers: false,
                        published: false,
                    },
                );
            }
        }
        inner
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::peer_manifests::selection_fixtures::{copying, shadow_streams};
    use metadata::stm::stamped_slab::WITHOUT_OP;

    /// The origin and the peer's topic id of each copy target.
    fn targeted(dc_b_topics: &[&str]) -> Vec<(String, usize)> {
        let inner = shadow_streams();
        let place = NodePlace {
            self_replica_id: 0,
            replica_count: 1,
            partition_shards: PartitionShards::new(1, false),
        };
        let mut targets: Vec<(String, usize)> =
            copy_targets(&inner, place, &CopySelection::new(&copying(dc_b_topics)))
                .into_iter()
                .map(|target| {
                    let stream = &inner.items[target.namespace.stream_id()];
                    let peer_stream = stream.shadow.as_ref().map_or(0, |shadow| shadow.stream_id);
                    (
                        format!("{}:{peer_stream}", target.origin),
                        target.namespace.topic_id(),
                    )
                })
                .collect();
        targets.sort();
        targets
    }

    fn owned(targets: &[(&str, usize)]) -> Vec<(String, usize)> {
        targets
            .iter()
            .map(|(origin, topic)| ((*origin).to_owned(), *topic))
            .collect()
    }

    #[test]
    fn given_no_keep_copy_topics_when_choosing_copy_targets_should_take_every_topic() {
        assert_eq!(
            targeted(&[]),
            owned(&[("dc-b:7", 1), ("dc-b:7", 2), ("dc-b:8", 1), ("dc-c:7", 1)])
        );
    }

    #[test]
    fn given_keep_copy_topics_when_choosing_copy_targets_should_take_only_the_listed_topics() {
        assert_eq!(
            targeted(&["orders/us"]),
            owned(&[("dc-b:7", 2), ("dc-c:7", 1)])
        );
        assert_eq!(
            targeted(&["billing/*"]),
            owned(&[("dc-b:8", 1), ("dc-c:7", 1)])
        );
        assert_eq!(
            targeted(&["orders/*", "billing/invoices"]),
            owned(&[("dc-b:7", 1), ("dc-b:7", 2), ("dc-b:8", 1), ("dc-c:7", 1)])
        );
        assert_eq!(
            targeted(&["__shadow_dc-b_orders/eu", "orders/e"]),
            owned(&[("dc-c:7", 1)]),
            "the peer's names, not the shadow stream's"
        );
    }

    #[test]
    fn given_a_linked_shadow_topic_when_choosing_what_to_follow_and_copy_should_leave_it_out() {
        let mut inner = shadow_streams();
        let stream_id = inner
            .resolve_stream_id(
                &iggy_binary_protocol::WireIdentifier::named("__shadow_dc-b_orders").unwrap(),
            )
            .expect("the shadow stream of dc-b's orders");
        let linked_topic_id = 2;
        inner
            .items
            .make_mut(stream_id, WITHOUT_OP)
            .and_then(|stream| stream.topics.get_mut(linked_topic_id))
            .and_then(|topic| topic.shadow.as_mut())
            .expect("the shadow topic us")
            .geo_mode = iggy_common::GeoMode::GeoLink;
        let place = NodePlace {
            self_replica_id: 0,
            replica_count: 1,
            partition_shards: PartitionShards::new(1, false),
        };

        let mut followed: Vec<(String, u64, u64)> = wanted(&inner, place, |_, _| true)
            .into_iter()
            .flat_map(|wanted| {
                let origin = wanted.origin.clone();
                let peer_stream_id = wanted.peer_stream_id;
                wanted
                    .partitions
                    .into_keys()
                    .map(move |prefix| (origin.clone(), peer_stream_id, prefix.topic_id))
            })
            .collect();
        followed.sort();
        assert_eq!(
            followed,
            [
                ("dc-b".to_owned(), 7, 1),
                ("dc-b".to_owned(), 8, 1),
                ("dc-c".to_owned(), 7, 1)
            ]
        );

        let copied = copy_targets(&inner, place, &CopySelection::new(&copying(&[])));
        assert_eq!(copied.len(), 3);
        assert!(copied.iter().all(|target| {
            target.namespace.stream_id() != stream_id
                || target.namespace.topic_id() != linked_topic_id
        }));
    }

    #[test]
    fn given_a_peer_without_keep_copy_when_choosing_copy_targets_should_take_none_of_its_topics() {
        let mut config = copying(&[]);
        config.peers[1].keep_copy = false;
        let selection = CopySelection::new(&config);

        assert!(selection.holds("dc-b", "__shadow_dc-b_orders", "eu"));
        assert!(!selection.holds("dc-c", "__shadow_dc-c_orders", "eu"));
        assert!(!selection.holds("dc-d", "__shadow_dc-d_orders", "eu"));
        assert_eq!(selection.origins().collect::<Vec<_>>(), ["dc-b"]);
    }

    #[test]
    fn given_a_failed_stream_when_listing_should_exclude_it_from_full_and_early_passes() {
        let mut full = OriginListing::full();
        let mut early = OriginListing::early();
        for listing in [&mut full, &mut early] {
            listing.failed(7);
            listing.listed(8, Vec::new());
        }
        assert_eq!(
            full.coverage,
            PeerManifestCoverage::Full {
                failed: BTreeSet::from([7])
            }
        );
        assert_eq!(
            early.coverage,
            PeerManifestCoverage::Early {
                listed: BTreeSet::from([8])
            }
        );
    }

    #[test]
    fn given_a_failed_early_refresh_when_settling_should_keep_the_failure_count_until_success() {
        let interval = micros(Duration::from_secs(5));
        let mut state = State {
            next_pass_at: 100,
            ..State::default()
        };
        let _: Option<(u32, u64)> = state.backoff.insert("lagging".to_owned(), (2, 200));
        state.settle(
            BTreeMap::from([("lagging".to_owned(), true)]),
            120,
            interval,
        );
        assert_eq!(
            state.backoff.get("lagging"),
            Some(&(3, 120 + backoff(interval, 3))),
            "a failed early pass must advance backoff rather than resetting it"
        );
        assert_eq!(state.next_pass_at, 100);
        state.settle(
            BTreeMap::from([("lagging".to_owned(), false)]),
            150,
            interval,
        );
        assert!(!state.backoff.contains_key("lagging"));
    }

    #[test]
    fn given_an_early_stream_refresh_when_selecting_wanted_should_filter_before_building_maps() {
        let inner = shadow_streams();
        let place = NodePlace {
            self_replica_id: 0,
            replica_count: 1,
            partition_shards: PartitionShards::new(1, false),
        };
        let only_stream_8 = wanted(&inner, place, |origin, stream_id| {
            origin == "dc-b" && stream_id == 8
        });
        assert_eq!(only_stream_8.len(), 1);
        assert_eq!(only_stream_8[0].origin, "dc-b");
        assert_eq!(only_stream_8[0].peer_stream_id, 8);
    }

    #[test]
    fn given_failures_in_a_row_when_waiting_should_double_up_to_a_minute() {
        let interval = micros(Duration::from_secs(5));
        let waits: Vec<u64> = (1..=6)
            .map(|failures| backoff(interval, failures) / 1_000_000)
            .collect();

        assert_eq!(waits, [10, 20, 40, 60, 60, 60]);
    }

    #[test]
    fn given_listed_keys_when_matching_should_hand_out_only_wanted_manifests() {
        let layout = KeyLayout::new("dc-a").unwrap();
        let wanted_prefix = ObjectPrefix {
            stream_id: 7,
            topic_id: 3,
            partition_id: 1,
            created_revision: 41,
        };
        let namespace = IggyNamespace::new(2, 3, 1);
        let wanted = Wanted {
            origin: "dc-a".to_owned(),
            peer_stream_id: 7,
            partitions: HashMap::from([(wanted_prefix, (namespace, 9))]),
        };
        let other_incarnation = ObjectPrefix {
            created_revision: 40,
            ..wanted_prefix
        };
        let keys = vec![
            (layout.manifest_key(&wanted_prefix), "etag-1".to_owned()),
            (layout.manifest_key(&other_incarnation), "etag-2".to_owned()),
            (
                "dc-a/7/3/1/41/00000000000000000000.log".to_owned(),
                "x".to_owned(),
            ),
        ];

        assert_eq!(
            listed(&layout, &wanted, keys),
            [ListedPeerManifest {
                namespace,
                created_revision: 9,
                key: layout.manifest_key(&wanted_prefix),
                etag: "etag-1".to_owned(),
            }]
        );
    }
}
