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

//! The shadow streams of this cluster's geo peers, which the metadata
//! primary keeps in step with what each peer publishes in its store.
//!
//! A peer stores an object for each of its geo topics, see [`TopicObject`].
//! Every few seconds the metadata primary lists the topic objects of each
//! peer that it reads, and reads the new ones and, now and then, the known
//! ones again. Then it proposes one `ShadowTopic` operation at a time until
//! committed metadata matches what it read:
//!
//! - A live object whose peer stream has no shadow stream yet creates the
//!   stream `__shadow_{origin}_{stream}`. A stream that a user already named
//!   so is reported and left alone.
//! - A live object adopts its topic into the shadow stream, with the peer's
//!   topic id and partition count. A topic id or name that an older
//!   incarnation still holds waits for that one to go.
//! - A tombstone detaches the shadow topic. The topic is removed once
//!   `[geo] tombstone_grace` passed since the peer wrote the tombstone, or
//!   when the peer's store no longer lists the object for
//!   [`ABSENCE_CONFIRM`].
//! - A shadow stream without topics whose peer stream has no live object is
//!   removed, and one whose peer stream was renamed is renamed too.
//! - An adopted topic takes the `read_cache_size` and `read_ahead` that the
//!   live object of its incarnation sets, and loses each one that the object
//!   no longer sets, so its partitions read with what the peer's topic sets.
//!   After a recovery of the peer's origin, it takes them from the objects
//!   of the successor that the node reads the peer as.
//! - An adopted topic whose live object counts more partitions than the
//!   topic holds gets the missing ones, with the next partition ids, at
//!   most `MAX_PARTITIONS_PER_REQUEST` in one operation, as an adoption
//!   holds, and fewer when their assignments would not fit a prepare. A
//!   growth that the metadata primary refuses, as one over
//!   `[metadata] partitions_max`, waits for the next pass, and the other
//!   topics still grow in this one. The next pass goes on after the last
//!   topic that this one tried. A smaller count is reported and never
//!   applied: a geo topic never loses a partition.
//!
//! A peer with link settings lists its `geo_link` topics over the link as
//! well, see [`crate::link_topics`]. The listing yields the objects that the
//! peer's store would hold, so the same plan adopts them, and the shadow
//! topics of the peer's `geo_link` topics follow the link alone: the store
//! of such a peer plans every other topic. A `geo_link` topic that an
//! identity-checked listing confirms gone, or listed in a newer incarnation,
//! is detached when the pass first learns it, and removed once
//! `[geo] tombstone_grace` passed since then. A failed listing changes
//! nothing. A peer without link settings adopts its `geo_link` topics from
//! its store and pulls nothing into them, which the pass reports.
//!
//! Only the caught-up metadata primary proposes, so every replica learns the
//! shadow streams through consensus. A deposed primary that has not learned
//! of the new view yet can still propose, and each operation checks that its
//! target is still what the primary saw.
//!
//! Whether a peer's store answers is this node's view alone. While the
//! listing of a peer fails, or the node reads nothing from the peer, the
//! shadow topics of the peer are stale: they serve what they hold with the
//! read cache settings they took last, and the pass removes none of them but
//! those whose grace ended.
//!
//! The shadow streams of a peer follow the objects of the cluster that the
//! node reads the peer as when they came from that cluster, or when the node
//! reads the peer as the successor of the only cluster that committed
//! metadata records of it. A peer stream without a shadow stream gets none
//! while the node reads such a successor.
//!
//! A peer whose origin retired is read no more. Each of its shadow topics is
//! removed once the topic's retention in the peer passed since the
//! retirement, or once the grace of its tombstone ended, and each of its
//! shadow streams once it holds no topic. A topic whose messages never
//! expire stays until a client deletes it.
//!
//! A node whose own store names another cluster creates no shadow stream:
//! that cluster may be one that lost every disk, whose streams a recovery
//! restores under their ids, and a shadow stream created first could take
//! one of them.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::mem;
use std::rc::Rc;
use std::time::Duration;

use configs::geo::GeoConfig;
use consensus::MetadataHandle;
use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest,
};
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest,
};
use iggy_binary_protocol::{
    MAX_PARTITIONS_PER_REQUEST, PrepareHeader, WireIdentifier, WireName, WireOptions,
};
use iggy_common::{
    CompressionAlgorithm, GeoMode, IggyByteSize, IggyTimestamp, TopicCreateOptions, TopicReadCache,
};
use iggy_object_store::{
    ObjectPrefix, TierJobCancelled, TierScope, TierScopeToken, TopicCompression, TopicGeoMode,
    TopicKey, TopicObject, TopicRead, TopicState,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::shadow::{
    RetiredOrigin, ShadowReadCache, ShadowReadCacheKeys, ShadowRetention, ShadowStream,
    ShadowTopic, ShadowTopicRequest, ShadowTopicTarget, shadow_stream_name,
};
use metadata::stm::stream::{Stream, StreamsInner, Topic};
use partitions::{ExecutorTopicObjects, TopicObjects};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::peer_links::PeerLinks;
use tracing::{debug, info, warn};

use crate::link_topics::{self, Incarnations, LinkListError, LinkListing};
use crate::shell::{ShellBus, ShellShard};

/// The shortest time between two passes, each of which lists the topic
/// objects of every peer.
pub const PASS_INTERVAL: Duration = Duration::from_secs(5);

/// How long the pass trusts what it read of a topic object before it reads
/// the object again, to learn of a tombstone or a renamed stream.
pub const REREAD_INTERVAL: Duration = Duration::from_secs(30);

/// How long a topic object that every listing lacks stays missing before
/// the pass removes its shadow topic. A root that a failed mount leaves empty
/// lists no object, and the identity checks of the peer find its identity
/// object gone well within this time, which stops the pass from reading the
/// peer.
pub const ABSENCE_CONFIRM: Duration = Duration::from_mins(2);

/// The most operations one pass proposes. The next pass goes on.
const MAX_PROPOSALS_PER_PASS: usize = 64;

/// What the pass reads of one peer.
pub struct PeerTopics {
    /// The peer's `geo.origin`.
    pub origin: String,
    /// The cluster that owns the peer's store while the node reads it.
    pub cluster_uid: Option<u128>,
    /// The jobs on the peer's topic objects. `None` while the node reads
    /// nothing from the peer.
    pub objects: Option<Rc<dyn TopicObjects>>,
    /// The peer has link settings, so its `geo_link` topics follow the link
    /// and not its store.
    pub linked: bool,
}

/// The shadow streams that the metadata primary keeps in step with its geo
/// peers.
pub struct ShadowTopics {
    settings: Settings,
    /// Shared with the task of the pass.
    state: Rc<RefCell<State>>,
}

#[derive(Clone, Copy)]
struct Settings {
    /// In microseconds.
    tombstone_grace: u64,
    /// The node reads the store of a peer or dials one.
    has_peers: bool,
}

#[derive(Default)]
struct State {
    /// What the pass read of each peer, by origin.
    peers: BTreeMap<String, PeerView>,
    /// What the pass reported once, so the log does not repeat it.
    reported: BTreeSet<Report>,
    /// The task in flight with its number. Dropping the scope cancels it.
    running: Option<(u64, TierScope)>,
    /// Number of the last task this node started.
    tasks: u64,
    /// When the next pass may start, in microseconds since the Unix epoch.
    next_pass_at: u64,
    /// What the listings over the link of each peer found, by origin.
    links: BTreeMap<String, PeerView>,
    /// The listing over the link of each peer, by origin.
    listings: BTreeMap<String, Listing>,
    /// Counts the stops, so a listing that a stop outlived records nothing.
    epoch: u64,
    /// The shadow topics of each peer that wait for link settings, as the
    /// gauge and the log show them.
    unlinked: BTreeMap<String, usize>,
    /// The last shadow topic, by its stream and topic ids, whose growth a
    /// pass proposed. The next pass starts its growths after it, so topics
    /// that one pass's share of proposals does not reach get their turn.
    grown_last: Option<(u32, u32)>,
}

/// The listing over the link of one peer.
#[derive(Default)]
struct Listing {
    running: bool,
    /// When the next listing may start, in microseconds since the Unix
    /// epoch.
    next_at: u64,
    /// What the listings read of the peer's incarnations. A running listing
    /// holds it.
    incarnations: Incarnations,
}

/// What the pass read of one peer's store, or listed over its link.
#[derive(Default)]
struct PeerView {
    /// The shadow topics of the peer that this view plans.
    share: Share,
    /// The cluster that owned the store when the pass read it.
    cluster_uid: Option<u128>,
    /// The last listing failed, or the node reads nothing from the peer.
    stale: bool,
    /// The last listing succeeded, so a key that it lacks is gone from the
    /// store.
    complete: bool,
    objects: BTreeMap<TopicKey, Seen>,
    /// The incarnations of shadow topics that complete listings lacked, with
    /// when one first did, in microseconds since the Unix epoch. A view of
    /// a link holds only those that a listing confirmed gone.
    missing_since: BTreeMap<TopicKey, u64>,
}

/// Which shadow topics of a peer one view plans.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum Share {
    /// Every one: the store of a peer without link settings.
    #[default]
    All,
    /// All but those of the peer's `geo_link` topics: the store of a peer
    /// with link settings.
    Unlinked,
    /// Only those of the peer's `geo_link` topics: the link of a peer.
    /// `with_store` when the node reads the peer's store too.
    Linked { with_store: bool },
}

impl Share {
    const fn of_store(linked: bool) -> Self {
        if linked { Self::Unlinked } else { Self::All }
    }

    const fn owns_topic(self, shadow: &ShadowTopic) -> bool {
        match self {
            Self::All => true,
            Self::Unlinked => !shadow.is_linked(),
            Self::Linked { .. } => shadow.is_linked(),
        }
    }

    fn owns_object(self, object: &TopicObject) -> bool {
        let linked = object.geo_mode == TopicGeoMode::GeoLink;
        match self {
            Self::All => true,
            Self::Unlinked => !linked,
            Self::Linked { .. } => linked,
        }
    }

    const fn is_link(self) -> bool {
        matches!(self, Self::Linked { .. })
    }

    /// Whether another view plans the other shadow topics of the peer.
    const fn is_paired(self) -> bool {
        matches!(self, Self::Unlinked | Self::Linked { with_store: true })
    }
}

/// One topic object that the pass read.
struct Seen {
    /// `None` for bytes that this build cannot read as a topic object.
    object: Option<TopicObject>,
    /// In microseconds since the Unix epoch.
    read_at: u64,
}

/// Something the pass reports once in the log.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Report {
    /// A stream of this cluster holds the name of a shadow stream.
    NameTaken { origin: String, name: String },
    /// The shadow stream's name would be longer than a stream name may be.
    NameTooLong { origin: String, stream_id: u64 },
    /// The object names another origin or cluster than the peer's.
    Foreign { origin: String, key: TopicKey },
    /// The object does not decode.
    Invalid { origin: String, key: TopicKey },
    /// The shadow streams of the peer came from another cluster than the one
    /// that owns its store now.
    OtherCluster { origin: String, cluster_uid: u128 },
    /// A stream of a peer that the node reads as the successor of the
    /// cluster its shadow streams came from has no shadow stream.
    SuccessorStream { origin: String, stream_id: u64 },
    /// An operation committed as a no-op with this code.
    Refused { proposal: String, code: u32 },
    /// A shadow topic of a `geo_link` topic that the link's listing does
    /// not show, and that the peer still has or that the link's user may
    /// not read.
    Unlisted { origin: String, key: TopicKey },
    /// The live object counts fewer partitions than the shadow topic holds.
    Shrunk {
        origin: String,
        key: TopicKey,
        published: u32,
        held: usize,
    },
}

impl ShadowTopics {
    #[must_use]
    pub fn new(config: &GeoConfig) -> Self {
        Self {
            settings: Settings {
                tombstone_grace: micros(config.tombstone_grace.get_duration()),
                has_peers: !config.peers.is_empty(),
            },
            state: Rc::default(),
        }
    }

    /// Read the peers' stores and propose what committed metadata lacks, in
    /// a detached task. A pass while that task runs starts nothing. A node
    /// that is not the caught-up metadata primary forgets what it read and
    /// stops its task. A node without peers passes only while a shadow
    /// stream of a retired origin is left to remove.
    pub fn pass<B, MJ, S, SB>(&self, shard: &Rc<ShellShard<B, MJ, S, SB>>, now: IggyTimestamp)
    where
        B: ShellBus + Unpin,
        MJ: JournalHandle + 'static,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        S: 'static,
        SB: SuperblockStore + 'static,
    {
        let settings = self.settings;
        let metadata = shard.plane.metadata();
        let streams = metadata.mux_stm.streams();
        if !settings.has_peers && !streams.read(holds_retired_shadow_streams) {
            return;
        }
        if !metadata.is_caught_up_primary()
            || metadata.applied_frontier().store_claimed_by_another()
        {
            self.stop(shard);
            return;
        }
        let retired = streams.retired_origins();
        let mut state = self.state.borrow_mut();
        start_listings(shard, &self.state, &mut state, now, &retired);
        if state.running.is_some() || now.as_micros() < state.next_pass_at {
            return;
        }
        state.next_pass_at = now.as_micros().saturating_add(micros(PASS_INTERVAL));
        for origin in retired.keys() {
            let read = state.peers.remove(origin).is_some();
            if state.links.remove(origin).is_some() || read {
                shard.metrics().set_geo_shadow_topics_stale(origin, 0);
            }
            state.listings.remove(origin);
        }
        let peers: Vec<PeerTopics> = peer_topics(shard)
            .into_iter()
            .filter(|peer| !retired.contains_key(&peer.origin))
            .collect();
        let scope = TierScope::new();
        state.tasks += 1;
        let task = Task {
            id: state.tasks,
            shard: Rc::clone(shard),
            state: Rc::clone(&self.state),
            token: scope.token(),
            now,
            settings,
        };
        state.running = Some((task.id, scope));
        drop(state);
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        shard.bus.spawn(async move {
            task.run(peers).await;
        });
    }

    /// Forget what this node read, cancel the task in flight and clear the
    /// gauges it set.
    pub fn stop<B, MJ, S, SB>(&self, shard: &ShellShard<B, MJ, S, SB>)
    where
        B: ShellBus + Unpin,
        MJ: JournalHandle + 'static,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        S: 'static,
        SB: SuperblockStore + 'static,
    {
        let mut state = self.state.borrow_mut();
        if state.running.is_none()
            && state.peers.is_empty()
            && state.links.is_empty()
            && state.listings.is_empty()
            && state.unlinked.is_empty()
        {
            return;
        }
        for origin in state.peers.keys().chain(state.links.keys()) {
            shard.metrics().set_geo_shadow_topics_stale(origin, 0);
        }
        for origin in state.unlinked.keys() {
            shard.metrics().set_geo_shadow_topics_unlinked(origin, 0);
        }
        *state = State {
            tasks: state.tasks,
            epoch: state.epoch + 1,
            ..State::default()
        };
    }
}

/// Where a partition of a shadow topic reads its log: the peer's origin, and
/// the prefix of the partition's incarnation in the peer's store.
///
/// `None` for a partition of this cluster's own topics, and for a partition
/// of a linked shadow topic, which holds its own log and reads nothing from
/// the peer's store.
#[must_use]
pub fn peer_log_of(
    stream: &Stream,
    topic: &Topic,
    namespace: IggyNamespace,
) -> Option<(String, ObjectPrefix)> {
    let source = stream.shadow.as_ref()?;
    let shadow = topic.shadow.filter(|shadow| !shadow.is_linked())?;
    Some((
        source.origin.clone(),
        ObjectPrefix {
            stream_id: source.stream_id,
            topic_id: namespace.topic_id() as u64,
            partition_id: namespace.partition_id() as u64,
            created_revision: shadow.created_revision,
        },
    ))
}

/// The peers of `shard` as the identity checks left them.
fn peer_topics<B, MJ, S, SB>(shard: &ShellShard<B, MJ, S, SB>) -> Vec<PeerTopics>
where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    shard
        .peer_stores()
        .iter()
        .map(|peer| PeerTopics {
            origin: peer.origin().to_owned(),
            cluster_uid: peer.cluster_uid(),
            objects: peer.service().map(|service| {
                Rc::new(ExecutorTopicObjects::new(
                    service.clone(),
                    peer.layout().clone(),
                )) as Rc<dyn TopicObjects>
            }),
            linked: shard.peer_links().is_configured(peer.origin()),
        })
        .collect()
}

/// Start a listing over the link of each peer with link settings whose
/// listing is due, in a detached task each. A listing can wait on a peer
/// that does not answer up to the link's request timeout, so it never runs
/// in the task of the pass, which the stores' listings would wait behind.
fn start_listings<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    task_state: &Rc<RefCell<State>>,
    state: &mut State,
    now: IggyTimestamp,
    retired: &BTreeMap<String, RetiredOrigin>,
) where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let links = shard.peer_links();
    let stores = shard.peer_stores();
    for origin in links.origins() {
        if retired.contains_key(origin) {
            continue;
        }
        let listing = state.listings.entry(origin.to_owned()).or_default();
        if listing.running || now.as_micros() < listing.next_at {
            continue;
        }
        listing.running = true;
        listing.next_at = now.as_micros().saturating_add(micros(PASS_INTERVAL));
        let incarnations = mem::take(&mut listing.incarnations);
        let known = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| linked_shadow_keys(inner, origin));
        let task = ListingTask {
            state: Rc::clone(task_state),
            links: Rc::clone(&links),
            origin: origin.to_owned(),
            with_store: stores.iter().any(|peer| peer.origin() == origin),
            epoch: state.epoch,
            now: now.as_micros(),
        };
        shard.bus.spawn(async move {
            task.run(known, incarnations).await;
        });
    }
}

/// The incarnations of the shadow topics of the `geo_link` topics of
/// `origin` that the peer still holds as far as committed metadata knows.
fn linked_shadow_keys(inner: &StreamsInner, origin: &str) -> BTreeSet<TopicKey> {
    shadow_streams_of(inner, origin)
        .filter_map(|(_, stream)| Some((stream.shadow.as_ref()?.stream_id, stream)))
        .flat_map(|(peer_stream_id, stream)| {
            stream.topics.iter().filter_map(move |(topic_id, topic)| {
                let shadow = topic
                    .shadow
                    .filter(|shadow| shadow.is_linked() && shadow.deleted_at.is_none())?;
                Some(TopicKey {
                    stream_id: peer_stream_id,
                    topic_id: topic_id as u64,
                    created_revision: shadow.created_revision,
                })
            })
        })
        .collect()
}

/// One listing over the link of a peer.
struct ListingTask {
    state: Rc<RefCell<State>>,
    links: Rc<PeerLinks>,
    origin: String,
    with_store: bool,
    /// The stops of the pass when the listing started.
    epoch: u64,
    /// In microseconds since the Unix epoch.
    now: u64,
}

impl ListingTask {
    async fn run(self, known: BTreeSet<TopicKey>, mut incarnations: Incarnations) {
        let listed = link_topics::list_peer(
            &self.links,
            &self.origin,
            &known,
            &mut incarnations,
            self.now,
        )
        .await;
        let mut state = self.state.borrow_mut();
        if state.epoch != self.epoch {
            return;
        }
        if let Some(listing) = state.listings.get_mut(&self.origin) {
            listing.running = false;
            listing.incarnations = incarnations;
        }
        record_listing(&mut state, &self.origin, self.with_store, listed, self.now);
    }
}

/// Record what one listing over the link of the peer `origin` found at
/// `now`. A failed listing keeps what the view held, and no longer says
/// what the peer lacks.
fn record_listing(
    state: &mut State,
    origin: &str,
    with_store: bool,
    listed: Result<LinkListing, LinkListError>,
    now: u64,
) {
    let State {
        links, reported, ..
    } = state;
    let view = links.entry(origin.to_owned()).or_default();
    view.share = Share::Linked { with_store };
    let listing = match listed {
        Ok(listing) => listing,
        Err(error) => {
            if !view.stale {
                warn!(
                    origin,
                    %error,
                    "listing the geo_link topics of a peer over its link failed; their shadow topics keep what they hold"
                );
            }
            view.stale = true;
            view.complete = false;
            return;
        }
    };
    if view.stale {
        info!(
            origin,
            "the link to a geo peer lists its geo_link topics again; their shadow topics follow it"
        );
    }
    if view.cluster_uid != Some(listing.cluster_uid) {
        view.missing_since.clear();
    }
    view.objects = listing
        .topics
        .into_iter()
        .map(|object| {
            (
                object.key,
                Seen {
                    object: Some(object),
                    read_at: now,
                },
            )
        })
        .collect();
    let gone: BTreeSet<TopicKey> = listing.gone.into_iter().collect();
    view.missing_since.retain(|key, _| gone.contains(key));
    for key in gone {
        view.missing_since.entry(key).or_insert(now);
    }
    for key in listing.unlisted {
        if reported.insert(Report::Unlisted {
            origin: origin.to_owned(),
            key,
        }) {
            warn!(
                origin,
                ?key,
                "the link to a geo peer does not list a geo_link topic that the peer still holds; \
                 its shadow topic stays as it is until the link's user may read it again"
            );
        }
    }
    view.cluster_uid = Some(listing.cluster_uid);
    view.stale = false;
    view.complete = true;
}

/// One task of a pass: it reads every peer, then proposes one operation at a
/// time.
struct Task<B: ShellBus, MJ, S, SB> {
    id: u64,
    shard: Rc<ShellShard<B, MJ, S, SB>>,
    state: Rc<RefCell<State>>,
    token: TierScopeToken,
    now: IggyTimestamp,
    settings: Settings,
}

impl<B, MJ, S, SB> Task<B, MJ, S, SB>
where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    async fn run(self, peers: Vec<PeerTopics>) {
        let mut cancelled = false;
        for peer in &peers {
            if self.refresh(peer).await.is_err() {
                cancelled = true;
                break;
            }
        }
        if !cancelled {
            self.converge().await;
        }
        let mut state = self.state.borrow_mut();
        if state.running.as_ref().is_some_and(|(id, _)| *id == self.id) {
            state.running = None;
        }
    }

    /// Whether this task's pass is still the one in flight.
    fn current(&self) -> bool {
        self.state
            .borrow()
            .running
            .as_ref()
            .is_some_and(|(id, _)| *id == self.id)
    }

    /// List the topic objects of `peer` and read the new and the due ones.
    /// `Err` when the task's scope ended.
    async fn refresh(&self, peer: &PeerTopics) -> Result<(), TierJobCancelled> {
        if self.current() {
            self.state
                .borrow_mut()
                .peers
                .entry(peer.origin.clone())
                .or_default()
                .share = Share::of_store(peer.linked);
        }
        let (Some(objects), Some(cluster_uid)) = (&peer.objects, peer.cluster_uid) else {
            self.mark_stale(&peer.origin, peer.cluster_uid);
            return Ok(());
        };
        let listed = match objects.list(self.token.clone()).await? {
            Ok(listed) => listed,
            Err(error) => {
                if !self.is_stale(&peer.origin) {
                    warn!(
                        origin = peer.origin,
                        %error,
                        "listing the geo topic objects of a peer failed; its shadow topics serve what they hold"
                    );
                }
                self.mark_stale(&peer.origin, Some(cluster_uid));
                return Ok(());
            }
        };
        let due: Vec<TopicKey> = {
            let mut state = self.state.borrow_mut();
            let view = state.peers.entry(peer.origin.clone()).or_default();
            if view.cluster_uid != Some(cluster_uid) {
                view.objects.clear();
            }
            let reread_at = self.now.as_micros().saturating_sub(micros(REREAD_INTERVAL));
            listed
                .iter()
                .filter(|key| {
                    view.objects
                        .get(key)
                        .is_none_or(|seen| seen.read_at <= reread_at)
                })
                .copied()
                .collect()
        };
        let mut read = Vec::with_capacity(due.len());
        for key in due {
            match objects.read(key, self.token.clone()).await? {
                Ok(found) => read.push((key, found)),
                Err(error) => {
                    if !self.is_stale(&peer.origin) {
                        warn!(
                            origin = peer.origin,
                            ?key,
                            %error,
                            "reading a geo topic object of a peer failed; its shadow topics serve what they hold"
                        );
                    }
                    self.mark_stale(&peer.origin, Some(cluster_uid));
                    return Ok(());
                }
            }
        }
        self.record(&peer.origin, cluster_uid, listed, read);
        Ok(())
    }

    /// Record what one listing of the peer `origin` and the reads after it
    /// found.
    fn record(
        &self,
        origin: &str,
        cluster_uid: u128,
        listed: Vec<TopicKey>,
        read: Vec<(TopicKey, TopicRead)>,
    ) {
        if !self.current() {
            return;
        }
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        let view = state.peers.entry(origin.to_owned()).or_default();
        if view.stale {
            info!(
                origin,
                "the store of a geo peer answers again; its shadow topics follow it"
            );
        }
        let read_at = self.now.as_micros();
        for (key, found) in read {
            match found {
                TopicRead::Found(object) => {
                    view.objects.insert(
                        key,
                        Seen {
                            object: Some(object),
                            read_at,
                        },
                    );
                }
                // Gone between the listing and the read.
                TopicRead::Missing => {
                    view.objects.remove(&key);
                }
                TopicRead::Invalid(error) => {
                    let report = Report::Invalid {
                        origin: origin.to_owned(),
                        key,
                    };
                    if state.reported.insert(report) {
                        warn!(
                            origin,
                            ?key,
                            %error,
                            "a geo topic object of a peer does not decode; its topic is not adopted"
                        );
                    }
                    view.objects.insert(
                        key,
                        Seen {
                            object: None,
                            read_at,
                        },
                    );
                }
            }
        }
        let listed: BTreeSet<TopicKey> = listed.into_iter().collect();
        view.objects.retain(|key, _| listed.contains(key));
        view.cluster_uid = Some(cluster_uid);
        view.stale = false;
        view.complete = true;
    }

    fn is_stale(&self, origin: &str) -> bool {
        self.state
            .borrow()
            .peers
            .get(origin)
            .is_some_and(|view| view.stale)
    }

    /// Record that the node cannot read the store of `origin` now. What it
    /// read before stays, but no longer says what the store lacks.
    fn mark_stale(&self, origin: &str, cluster_uid: Option<u128>) {
        if !self.current() {
            return;
        }
        let mut state = self.state.borrow_mut();
        let view = state.peers.entry(origin.to_owned()).or_default();
        if cluster_uid.is_some() && view.cluster_uid != cluster_uid {
            view.objects.clear();
            view.cluster_uid = cluster_uid;
        }
        view.stale = true;
        view.complete = false;
    }

    /// Propose one operation at a time until committed metadata matches what
    /// the pass read, or the pass proposed its share.
    async fn converge(&self) {
        let metadata = self.shard.plane.metadata();
        {
            let mut state = self.state.borrow_mut();
            let () = metadata
                .mux_stm
                .streams()
                .read(|inner| note_absences(inner, &mut state.peers, self.now.as_micros()));
        }
        let mut adoptions = Adoptions::Propose;
        let mut growths = Growths {
            refused: BTreeSet::new(),
            resume_after: self.state.borrow().grown_last,
        };
        for _ in 0..MAX_PROPOSALS_PER_PASS {
            if self.token.is_cancelled() || !self.current() {
                return;
            }
            let plan = {
                let state = self.state.borrow();
                metadata.mux_stm.streams().read(|inner| {
                    plan(
                        inner,
                        Views {
                            stores: &state.peers,
                            links: &state.links,
                        },
                        self.now.as_micros(),
                        self.settings.tombstone_grace,
                        adoptions,
                        &growths,
                    )
                })
            };
            self.report(plan.reports);
            let Some(proposal) = plan.proposal else {
                break;
            };
            let adopting = matches!(
                proposal,
                ShadowTopicRequest::CreateStream { .. }
                    | ShadowTopicRequest::RenameStream { .. }
                    | ShadowTopicRequest::AdoptTopic { .. }
            );
            let growing = match &proposal {
                ShadowTopicRequest::AddPartitions { target, .. } => {
                    Some((target.stream_id, target.topic_id))
                }
                _ => None,
            };
            if let Some(grown) = growing {
                growths.resume_after = Some(grown);
                self.state.borrow_mut().grown_last = Some(grown);
            }
            let described = describe(&proposal);
            match metadata
                .submit_shadow_topic_in_process(proposal, self.shard.bus_max_message_size())
                .await
            {
                Ok(0) => info!(proposal = described, "applied a shadow topic operation"),
                Ok(code) => {
                    self.report(vec![Report::Refused {
                        proposal: described,
                        code,
                    }]);
                    // Another topic can still fit where a refused one does
                    // not, as a growth that needs fewer partitions than are
                    // left under the cap.
                    if let Some(grown) = growing {
                        growths.refused.insert(grown);
                        continue;
                    }
                    if adopting {
                        adoptions = Adoptions::Skip;
                        continue;
                    }
                    break;
                }
                Err(error) => {
                    debug!(
                        proposal = described,
                        %error,
                        "a shadow topic operation did not commit; the next pass proposes it again"
                    );
                    break;
                }
            }
        }
        self.set_gauges();
    }

    fn report(&self, reports: Vec<Report>) {
        let mut state = self.state.borrow_mut();
        for report in reports {
            if !state.reported.insert(report.clone()) {
                continue;
            }
            match report {
                Report::NameTaken { origin, name } => warn!(
                    origin,
                    name,
                    "a stream of this cluster holds the name of a shadow stream; the peer's topics are not adopted until it is renamed"
                ),
                Report::NameTooLong { origin, stream_id } => warn!(
                    origin,
                    stream_id,
                    "the shadow stream of a peer stream would have a name longer than 255 bytes; its topics are not adopted"
                ),
                Report::Foreign { origin, key } => warn!(
                    origin,
                    ?key,
                    "a geo topic object in a peer's store names another origin or cluster; it is not adopted"
                ),
                Report::Invalid { .. } | Report::Unlisted { .. } => {}
                Report::OtherCluster {
                    origin,
                    cluster_uid,
                } => warn!(
                    origin,
                    cluster_uid = format!("{cluster_uid:032x}"),
                    "the shadow streams of a peer came from another cluster than the one that owns its store now; they stay as they are"
                ),
                Report::SuccessorStream { origin, stream_id } => warn!(
                    origin,
                    stream_id,
                    "a stream of a peer that a recovery rebuilt has no shadow stream, and gets none while the shadow streams follow the rebuilt cluster"
                ),
                Report::Refused { proposal, code } => warn!(
                    proposal,
                    code,
                    "a shadow topic operation committed as a no-op; the next pass reads metadata again"
                ),
                Report::Shrunk {
                    origin,
                    key,
                    published,
                    held,
                } => warn!(
                    origin,
                    ?key,
                    published,
                    held,
                    "a geo topic object counts fewer partitions than its shadow topic holds; the shadow topic keeps them"
                ),
            }
        }
    }

    /// Set the stale gauge of every peer the pass read, and the gauge of
    /// the shadow topics that wait for link settings of every peer.
    fn set_gauges(&self) {
        let peer_links = self.shard.peer_links();
        let mut state = self.state.borrow_mut();
        let state = &mut *state;
        let (stale_counts, unlinked) =
            self.shard.plane.metadata().mux_stm.streams().read(|inner| {
                let views = Views {
                    stores: &state.peers,
                    links: &state.links,
                };
                let counts: Vec<(String, usize)> = views
                    .origins()
                    .into_iter()
                    .map(|origin| (origin.to_owned(), views.stale_topics(inner, origin)))
                    .collect();
                (counts, unlinked_topics(inner, &peer_links))
            });
        let metrics = self.shard.metrics();
        for (origin, count) in stale_counts {
            metrics.set_geo_shadow_topics_stale(&origin, count);
        }
        let origins: BTreeSet<String> = state
            .unlinked
            .keys()
            .chain(unlinked.keys())
            .cloned()
            .collect();
        for origin in origins {
            let before = state.unlinked.get(&origin).copied().unwrap_or(0);
            let count = unlinked.get(&origin).copied().unwrap_or(0);
            metrics.set_geo_shadow_topics_unlinked(&origin, count);
            match (before, count) {
                (0, 0) => {}
                (0, topics) => warn!(
                    origin,
                    topics,
                    "this cluster adopted geo_link topics of a geo peer that has no link settings; \
                     neither messages nor consumer positions reach them until the peer gets a link"
                ),
                (_, 0) => info!(
                    origin,
                    "no shadow topic of a geo peer waits for link settings any more"
                ),
                _ => {}
            }
        }
        state.unlinked = unlinked;
    }
}

/// The shadow topics of `geo_link` topics, by origin, of each peer that is
/// not retired and has no link settings.
fn unlinked_topics(inner: &StreamsInner, links: &PeerLinks) -> BTreeMap<String, usize> {
    let mut unlinked = BTreeMap::new();
    for (_, stream) in &inner.items {
        let Some(source) = stream.shadow.as_ref() else {
            continue;
        };
        if links.is_configured(&source.origin) || inner.retired_origins.contains_key(&source.origin)
        {
            continue;
        }
        let count = stream
            .topics
            .iter()
            .filter(|(_, topic)| {
                topic
                    .shadow
                    .is_some_and(|shadow| shadow.is_linked() && shadow.deleted_at.is_none())
            })
            .count();
        if count > 0 {
            *unlinked.entry(source.origin.clone()).or_default() += count;
        }
    }
    unlinked
}

/// The views of every peer that one plan reads.
#[derive(Clone, Copy)]
struct Views<'a> {
    stores: &'a BTreeMap<String, PeerView>,
    links: &'a BTreeMap<String, PeerView>,
}

static NO_VIEWS: BTreeMap<String, PeerView> = BTreeMap::new();

/// The views of the peers' stores, of a node that dials no peer.
impl<'a> From<&'a BTreeMap<String, PeerView>> for Views<'a> {
    fn from(stores: &'a BTreeMap<String, PeerView>) -> Self {
        Self {
            stores,
            links: &NO_VIEWS,
        }
    }
}

impl<'a> Views<'a> {
    /// Every view with the other view of the same peer, the stores first.
    fn each(self) -> impl Iterator<Item = (&'a str, &'a PeerView, Option<&'a PeerView>)> + Clone {
        let stores = self
            .stores
            .iter()
            .map(move |(origin, view)| (origin.as_str(), view, self.links.get(origin)));
        let links = self
            .links
            .iter()
            .map(move |(origin, view)| (origin.as_str(), view, self.stores.get(origin)));
        stores.chain(links)
    }

    fn origins(self) -> BTreeSet<&'a str> {
        self.stores
            .keys()
            .chain(self.links.keys())
            .map(String::as_str)
            .collect()
    }

    /// The topics of the shadow streams of `origin` whose view is stale.
    fn stale_topics(self, inner: &StreamsInner, origin: &str) -> usize {
        let views = [self.stores.get(origin), self.links.get(origin)];
        shadow_streams_of(inner, origin)
            .flat_map(|(_, stream)| stream.topics.iter())
            .filter(|(_, topic)| {
                topic.shadow.is_some_and(|shadow| {
                    views
                        .iter()
                        .flatten()
                        .find(|view| view.share.owns_topic(&shadow))
                        .is_some_and(|view| view.stale)
                })
            })
            .count()
    }
}

/// The next operation and what to report, from committed metadata and what
/// the pass read of the peers.
#[derive(Default)]
struct Plan {
    proposal: Option<ShadowTopicRequest>,
    reports: Vec<Report>,
}

/// Whether a plan proposes stream and topic adoptions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Adoptions {
    Propose,
    /// The pass skips them once the metadata primary refused one, such as a
    /// topic over the partition cap, which would come first again in every
    /// plan and keep the read cache changes behind it from being proposed.
    Skip,
}

/// The first operation that brings committed metadata closer to the peers.
/// Removals and detaches come first, so a topic id or name an old
/// incarnation holds frees up before an adoption needs it. The partition
/// growths and read cache settings of adopted topics come last, and of
/// those, the first after the topic that `growths` resumes after. `adoptions`
/// says whether it proposes adoptions.
fn plan<'a>(
    inner: &StreamsInner,
    views: impl Into<Views<'a>>,
    now: u64,
    tombstone_grace: u64,
    adoptions: Adoptions,
    growths: &Growths,
) -> Plan {
    let views = views.into();
    let mut plan = Plan::default();
    for (origin, retired) in &inner.retired_origins {
        if let Some(proposal) = expire_retired(inner, origin, retired, now, tombstone_grace) {
            plan.proposal = Some(proposal);
            return plan;
        }
    }
    let followed = views
        .each()
        .filter(|(origin, ..)| !inner.retired_origins.contains_key(*origin));
    let mut change = TopicChange::new(growths);
    for (origin, view, sibling) in followed.clone() {
        if let Some(proposal) = retire(
            inner,
            origin,
            (view, sibling),
            now,
            tombstone_grace,
            &mut change,
        ) {
            plan.proposal = Some(proposal);
            return plan;
        }
    }
    plan.reports.append(&mut change.reports);
    if adoptions == Adoptions::Propose {
        for (origin, view, sibling) in followed {
            if let Some(proposal) = adopt(inner, origin, (view, sibling), &mut plan.reports) {
                plan.proposal = Some(proposal);
                return plan;
            }
        }
    }
    plan.proposal = change.proposal();
    plan
}

/// Where the growths of one pass stand, by the stream and topic ids of the
/// shadow topics.
#[derive(Debug, Default)]
struct Growths {
    /// The topics whose growth the metadata primary refused in this pass,
    /// which get no growth proposed again in it.
    refused: BTreeSet<(u32, u32)>,
    /// The topic whose growth was proposed last.
    resume_after: Option<(u32, u32)>,
}

/// The partition growth or read cache change of a shadow topic that the
/// retirement scan found, which the plan proposes only after the adoptions:
/// the change of the lowest topic after the one that the growths resume
/// after, or else the first change.
struct TopicChange<'a> {
    keys: ShadowReadCacheKeys,
    growths: &'a Growths,
    first: Option<ShadowTopicRequest>,
    /// The change of the lowest topic after `growths.resume_after`, with the
    /// stream and topic ids of the topic.
    resumed: Option<((u32, u32), ShadowTopicRequest)>,
    reports: Vec<Report>,
}

impl<'a> TopicChange<'a> {
    fn new(growths: &'a Growths) -> Self {
        Self {
            keys: ShadowReadCacheKeys::default(),
            growths,
            first: None,
            resumed: None,
            reports: Vec::new(),
        }
    }

    /// Keep the change of `topic` to what `object`, the live object of its
    /// incarnation read as `read_as`, publishes, unless another topic's
    /// change comes first. Its partitions grow before its read cache
    /// changes.
    fn note(
        &mut self,
        origin: &str,
        read_as: u128,
        topic: &Topic,
        object: &TopicObject,
        target: impl Fn() -> ShadowTopicTarget,
    ) {
        if !object.is_live() || object.origin != origin || object.cluster_uid != read_as {
            return;
        }
        let held = topic.partitions.len();
        let published_count = object.partition_count as usize;
        if published_count < held {
            self.reports.push(Report::Shrunk {
                origin: origin.to_owned(),
                key: object.key,
                published: object.partition_count,
                held,
            });
        }
        let published = ShadowReadCache {
            size: object.read_cache_size,
            read_ahead: object.read_ahead,
        };
        let grows = published_count > held;
        let caches = self.keys.stored(&topic.options) != published;
        if !grows && !caches {
            return;
        }
        let target = target();
        let ids = (target.stream_id, target.topic_id);
        let resumes = self.growths.resume_after.is_some_and(|after| ids > after)
            && self
                .resumed
                .as_ref()
                .is_none_or(|(lowest, _)| ids < *lowest);
        if self.first.is_some() && !resumes {
            return;
        }
        let change = if grows && !self.growths.refused.contains(&ids) {
            growth(target, object.partition_count, held)
        } else if caches {
            ShadowTopicRequest::SetReadCache {
                target,
                read_cache: published,
            }
        } else {
            return;
        };
        if resumes {
            self.resumed = Some((ids, change));
        } else {
            self.first = Some(change);
        }
    }

    fn proposal(self) -> Option<ShadowTopicRequest> {
        self.resumed.map(|(_, change)| change).or(self.first)
    }
}

/// The growth of the shadow topic `target` from `held` partitions toward
/// the peer's `partition_count`, without the partition assignments that the
/// metadata primary fills in. It adds at most [`MAX_PARTITIONS_PER_REQUEST`],
/// the most that a create of partitions adds, and the metadata primary adds
/// fewer when their assignments would not fit a prepare. The next growth
/// adds the rest.
fn growth(target: ShadowTopicTarget, partition_count: u32, held: usize) -> ShadowTopicRequest {
    let held = u32::try_from(held).unwrap_or(u32::MAX);
    let added = partition_count
        .saturating_sub(held)
        .min(MAX_PARTITIONS_PER_REQUEST);
    let partition_count = held + added;
    ShadowTopicRequest::AddPartitions {
        create: Box::new(CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(target.stream_id),
                topic_id: WireIdentifier::numeric(target.topic_id),
                partitions_count: added,
            },
            partitions: Vec::new(),
        }),
        target,
        partition_count,
    }
}

/// Whether committed metadata holds a shadow stream of a retired origin.
fn holds_retired_shadow_streams(inner: &StreamsInner) -> bool {
    inner
        .retired_origins
        .keys()
        .any(|origin| shadow_streams_of(inner, origin).next().is_some())
}

/// A removal that the retirement of `origin` asks for: a shadow topic whose
/// retention in the peer passed since the retirement or whose tombstone's
/// grace ended, then a shadow stream without topics. Every message of the
/// topic is older than the retirement, so none is left by then.
fn expire_retired(
    inner: &StreamsInner,
    origin: &str,
    retired: &RetiredOrigin,
    now: u64,
    tombstone_grace: u64,
) -> Option<ShadowTopicRequest> {
    for (stream_id, stream) in shadow_streams_of(inner, origin) {
        let source = stream.shadow.as_ref()?;
        let stream_id = u32::try_from(stream_id).ok()?;
        for (topic_id, topic) in &stream.topics {
            let Some(shadow) = topic.shadow else {
                continue;
            };
            let detached_end = shadow
                .deleted_at
                .map(|deleted_at| deleted_at.saturating_add(tombstone_grace));
            let expired_end = shadow
                .retention
                .expiry_micros()
                .map(|expiry| retired.retired_at.saturating_add(expiry));
            if detached_end
                .into_iter()
                .chain(expired_end)
                .min()
                .is_some_and(|end| now >= end)
            {
                return Some(ShadowTopicRequest::RemoveTopic {
                    target: ShadowTopicTarget {
                        stream_id,
                        source: source.clone(),
                        topic_id: u32::try_from(topic_id).ok()?,
                        created_revision: shadow.created_revision,
                    },
                });
            }
        }
        if stream.topics.is_empty() {
            return Some(ShadowTopicRequest::RemoveStream {
                stream_id,
                source: source.clone(),
            });
        }
    }
    None
}

/// Record when a complete listing first lacked the object of each shadow
/// topic, and forget the ones that came back.
fn note_absences(inner: &StreamsInner, peers: &mut BTreeMap<String, PeerView>, now: u64) {
    for (origin, view) in peers.iter_mut() {
        if !view.complete || view.share.is_link() {
            continue;
        }
        let mut shadowed = BTreeSet::new();
        for (_, stream) in shadow_streams_of(inner, origin) {
            let Some(source) = &stream.shadow else {
                continue;
            };
            for (topic_id, topic) in &stream.topics {
                if let Some(shadow) = topic.shadow.filter(|shadow| view.share.owns_topic(shadow)) {
                    shadowed.insert(TopicKey {
                        stream_id: source.stream_id,
                        topic_id: topic_id as u64,
                        created_revision: shadow.created_revision,
                    });
                }
            }
        }
        view.missing_since
            .retain(|key, _| shadowed.contains(key) && !view.objects.contains_key(key));
        for key in shadowed {
            if !view.objects.contains_key(&key) {
                view.missing_since.entry(key).or_insert(now);
            }
        }
    }
}

/// Whether `view` holds a live object of the peer stream `stream_id` among
/// the topics it plans.
fn holds_live_stream(view: &PeerView, stream_id: u64) -> bool {
    view.objects.values().any(|seen| {
        seen.object.as_ref().is_some_and(|object| {
            object.is_live() && object.key.stream_id == stream_id && view.share.owns_object(object)
        })
    })
}

/// The shadow streams of `origin`, by their id in this cluster.
fn shadow_streams_of<'a>(
    inner: &'a StreamsInner,
    origin: &'a str,
) -> impl Iterator<Item = (usize, &'a Stream)> + 'a {
    inner
        .items
        .iter()
        .map(|(stream_id, stream)| (stream_id, stream.as_ref()))
        .filter(move |(_, stream)| {
            stream
                .shadow
                .as_ref()
                .is_some_and(|shadow| shadow.origin == origin)
        })
}

/// The clusters whose shadow streams of a peer follow what the pass read of
/// its store.
#[derive(Clone, Copy)]
struct Lineage {
    /// The cluster that the node reads the peer as.
    read_as: u128,
    /// The only cluster that committed metadata records of the peer, when
    /// the node reads the peer as another one. The identity checks accept an
    /// unrecorded cluster only as the successor of a recorded one that
    /// recovery records prove, see [`shard::peers::PeerRead::Successor`].
    predecessor: Option<u128>,
}

impl Lineage {
    /// The lineage of the peer `origin` as the pass read it in `view`,
    /// `None` while the pass cannot read the peer there. `sibling` is the
    /// other view of the peer.
    ///
    /// A link proves no succession: its view follows the clusters that the
    /// store's view follows when both read the peer as the same cluster,
    /// and else only the one it reads.
    fn of(
        inner: &StreamsInner,
        origin: &str,
        view: &PeerView,
        sibling: Option<&PeerView>,
    ) -> Option<Self> {
        let read_as = view.cluster_uid.filter(|_| !view.stale)?;
        if view.share.is_link() {
            return Some(
                sibling
                    .and_then(|store| Self::of(inner, origin, store, None))
                    .filter(|store| store.read_as == read_as)
                    .unwrap_or(Self {
                        read_as,
                        predecessor: None,
                    }),
            );
        }
        let mut recorded = inner.recorded_cluster_uids(origin).into_iter();
        let predecessor = recorded
            .next()
            .filter(|&only| only != read_as && recorded.next().is_none());
        Some(Self {
            read_as,
            predecessor,
        })
    }

    /// Whether the shadow streams that came from `cluster_uid` follow it.
    fn follows(self, cluster_uid: u128) -> bool {
        cluster_uid == self.read_as || self.predecessor == Some(cluster_uid)
    }
}

/// A detach or a removal that committed metadata lacks for `origin`.
///
/// It notes in `change` the partition growth and the change of the read
/// cache settings of each adopted topic to what the live object of its
/// incarnation publishes. Only
/// a peer that is read now changes them, through objects of the cluster that
/// owns its store: the one the shadow stream came from, or its successor
/// after a recovery.
fn retire(
    inner: &StreamsInner,
    origin: &str,
    (view, sibling): (&PeerView, Option<&PeerView>),
    now: u64,
    tombstone_grace: u64,
    change: &mut TopicChange,
) -> Option<ShadowTopicRequest> {
    let lineage = Lineage::of(inner, origin, view, sibling);
    for (stream_id, stream) in shadow_streams_of(inner, origin) {
        let source = stream.shadow.as_ref()?;
        let followed = lineage.filter(|lineage| lineage.follows(source.cluster_uid));
        let follows = followed.is_some();
        for (topic_id, topic) in &stream.topics {
            let Some(shadow) = topic.shadow.filter(|shadow| view.share.owns_topic(shadow)) else {
                continue;
            };
            let target = || ShadowTopicTarget {
                stream_id: u32::try_from(stream_id).unwrap_or(u32::MAX),
                source: source.clone(),
                topic_id: u32::try_from(topic_id).unwrap_or(u32::MAX),
                created_revision: shadow.created_revision,
            };
            if let Some(deleted_at) = shadow.deleted_at {
                if now >= deleted_at.saturating_add(tombstone_grace) {
                    return Some(ShadowTopicRequest::RemoveTopic { target: target() });
                }
                continue;
            }
            let Some(lineage) = followed else {
                continue;
            };
            let key = TopicKey {
                stream_id: source.stream_id,
                topic_id: topic_id as u64,
                created_revision: shadow.created_revision,
            };
            if view.share.is_link() {
                if let Some(deleted_at) = view.missing_since.get(&key) {
                    return Some(ShadowTopicRequest::DetachTopic {
                        target: target(),
                        deleted_at: *deleted_at,
                    });
                }
                if let Some(object) = view.objects.get(&key).and_then(|seen| seen.object.as_ref()) {
                    change.note(origin, lineage.read_as, topic, object, target);
                }
                continue;
            }
            match view.objects.get(&key).and_then(|seen| seen.object.as_ref()) {
                Some(TopicObject {
                    state: TopicState::Tombstone { deleted_at },
                    ..
                }) => {
                    return Some(ShadowTopicRequest::DetachTopic {
                        target: target(),
                        deleted_at: *deleted_at,
                    });
                }
                // The peer deleted the topic's objects after its grace, or
                // lost them. Nothing is left to read.
                None if view.complete
                    && !view.objects.contains_key(&key)
                    && view.missing_since.get(&key).is_some_and(|since| {
                        now >= since.saturating_add(micros(ABSENCE_CONFIRM))
                    }) =>
                {
                    return Some(ShadowTopicRequest::RemoveTopic { target: target() });
                }
                Some(object) => change.note(origin, lineage.read_as, topic, object, target),
                None => {}
            }
        }
        // The other view of the peer may hold a live object of the stream
        // that it has not adopted yet.
        let sibling_clear = !view.share.is_paired()
            || sibling.is_some_and(|sibling| {
                sibling.complete && !holds_live_stream(sibling, source.stream_id)
            });
        if follows
            && view.complete
            && stream.topics.is_empty()
            && !holds_live_stream(view, source.stream_id)
            && sibling_clear
        {
            return Some(ShadowTopicRequest::RemoveStream {
                stream_id: u32::try_from(stream_id).unwrap_or(u32::MAX),
                source: source.clone(),
            });
        }
    }
    None
}

/// A stream create or rename, or a topic adoption, that committed metadata
/// lacks for `origin`.
#[allow(clippy::too_many_lines)]
fn adopt(
    inner: &StreamsInner,
    origin: &str,
    (view, sibling): (&PeerView, Option<&PeerView>),
    reports: &mut Vec<Report>,
) -> Option<ShadowTopicRequest> {
    let lineage = Lineage::of(inner, origin, view, sibling)?;
    let cluster_uid = lineage.read_as;
    if let Some(shadow) = shadow_streams_of(inner, origin)
        .filter_map(|(_, stream)| stream.shadow.as_ref())
        .find(|shadow| !lineage.follows(shadow.cluster_uid))
    {
        reports.push(Report::OtherCluster {
            origin: origin.to_owned(),
            cluster_uid: shadow.cluster_uid,
        });
        return None;
    }
    // The live objects of each peer stream, newest stream name last.
    let mut streams: BTreeMap<u64, Vec<&TopicObject>> = BTreeMap::new();
    for (key, seen) in &view.objects {
        let Some(object) = seen
            .object
            .as_ref()
            .filter(|object| object.is_live() && view.share.owns_object(object))
        else {
            continue;
        };
        if object.origin != origin || object.cluster_uid != cluster_uid {
            reports.push(Report::Foreign {
                origin: origin.to_owned(),
                key: *key,
            });
            continue;
        }
        streams.entry(key.stream_id).or_default().push(object);
    }
    for (peer_stream_id, mut objects) in streams {
        objects.sort_by_key(|object| object.published_at);
        let newest = objects.last()?;
        let Some(name) = shadow_stream_name(origin, &newest.stream_name) else {
            reports.push(Report::NameTooLong {
                origin: origin.to_owned(),
                stream_id: peer_stream_id,
            });
            continue;
        };
        let committed = shadow_streams_of(inner, origin).find(|(_, stream)| {
            stream
                .shadow
                .as_ref()
                .is_some_and(|shadow| shadow.stream_id == peer_stream_id)
        });
        let name_holder = inner.resolve_stream_id(&WireIdentifier::named(&name).ok()?);
        let Some((stream_id, stream)) = committed else {
            // A shadow stream of the successor would record a second
            // cluster of the peer, and end the lineage of the others.
            if lineage.predecessor.is_some() {
                reports.push(Report::SuccessorStream {
                    origin: origin.to_owned(),
                    stream_id: peer_stream_id,
                });
                continue;
            }
            if name_holder.is_some() {
                reports.push(Report::NameTaken {
                    origin: origin.to_owned(),
                    name,
                });
                continue;
            }
            return Some(ShadowTopicRequest::CreateStream {
                source: ShadowStream {
                    origin: origin.to_owned(),
                    cluster_uid,
                    stream_id: peer_stream_id,
                },
                name: WireName::new(&name).ok()?,
            });
        };
        let source = stream.shadow.clone()?;
        // A link names the streams of the topics it lists: the store's
        // objects of a renamed stream are older.
        let link_names_it = view.share == Share::Unlinked
            && sibling.is_some_and(|link| link.complete && holds_live_stream(link, peer_stream_id));
        if *stream.name != *name && !link_names_it {
            if name_holder.is_none() {
                return Some(ShadowTopicRequest::RenameStream {
                    stream_id: u32::try_from(stream_id).ok()?,
                    source,
                    name: WireName::new(&name).ok()?,
                });
            }
            reports.push(Report::NameTaken {
                origin: origin.to_owned(),
                name,
            });
        }
        for object in objects {
            let topic_id = usize::try_from(object.key.topic_id).ok()?;
            // Taken by this incarnation, or by an older one that has to go
            // first.
            if stream.topics.contains(topic_id)
                || inner
                    .resolve_topic_id(stream_id, &WireIdentifier::named(&object.topic_name).ok()?)
                    .is_some()
            {
                continue;
            }
            return Some(ShadowTopicRequest::AdoptTopic {
                target: ShadowTopicTarget {
                    stream_id: u32::try_from(stream_id).ok()?,
                    source,
                    topic_id: u32::try_from(topic_id).ok()?,
                    created_revision: object.key.created_revision,
                },
                create: Box::new(adoption(stream_id, object)?),
                retention: retention_of(object),
                geo_mode: match object.geo_mode {
                    TopicGeoMode::Geo => GeoMode::Geo,
                    TopicGeoMode::GeoTiered => GeoMode::GeoTiered,
                    TopicGeoMode::GeoLink => GeoMode::GeoLink,
                },
            });
        }
    }
    None
}

/// The create of the shadow topic of `object`, without the partition
/// assignments that the metadata primary fills in. It holds at most
/// [`MAX_PARTITIONS_PER_REQUEST`] partitions, as [`growth`] adds, and the
/// growths that follow add the rest. The metadata stores the
/// durability that the origin's `geo_mode` fixes when it applies the create.
fn adoption(stream_id: usize, object: &TopicObject) -> Option<CreateTopicWithAssignmentsRequest> {
    let options = TopicCreateOptions {
        compression_algorithm: Some(match object.compression {
            TopicCompression::None => CompressionAlgorithm::None,
            TopicCompression::Gzip => CompressionAlgorithm::Gzip,
        }),
        read_cache: TopicReadCache {
            size: object.read_cache_size.map(IggyByteSize::from),
            read_ahead: object.read_ahead.map(IggyByteSize::from),
        },
        ..TopicCreateOptions::default()
    };
    Some(CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(u32::try_from(stream_id).ok()?),
            partitions_count: object.partition_count.min(MAX_PARTITIONS_PER_REQUEST),
            name: WireName::new(&object.topic_name).ok()?,
            options: options.to_wire().ok()?,
        },
        derived_options: WireOptions::empty(),
        partitions: Vec::new(),
    })
}

/// The retention of the topic of `object` in the peer.
const fn retention_of(object: &TopicObject) -> ShadowRetention {
    ShadowRetention {
        message_expiry: object.message_expiry,
        max_topic_size: object.max_topic_size,
    }
}

/// `proposal` for the log.
fn describe(proposal: &ShadowTopicRequest) -> String {
    match proposal {
        ShadowTopicRequest::CreateStream { source, name } => {
            format!(
                "create stream {} for {}",
                name.as_str(),
                describe_source(source)
            )
        }
        ShadowTopicRequest::RenameStream {
            stream_id, name, ..
        } => format!("rename stream {stream_id} to {}", name.as_str()),
        ShadowTopicRequest::RemoveStream { stream_id, .. } => {
            format!("remove stream {stream_id}")
        }
        ShadowTopicRequest::AdoptTopic { target, create, .. } => format!(
            "adopt topic {} ({}) of {} into stream {}",
            target.topic_id,
            create.request.name.as_str(),
            describe_source(&target.source),
            target.stream_id
        ),
        ShadowTopicRequest::DetachTopic { target, .. } => {
            format!(
                "detach topic {} of stream {}",
                target.topic_id, target.stream_id
            )
        }
        ShadowTopicRequest::RemoveTopic { target } => {
            format!(
                "remove topic {} of stream {}",
                target.topic_id, target.stream_id
            )
        }
        ShadowTopicRequest::RestoreStream { source, name } => format!(
            "restore stream {} as {}",
            describe_source(source),
            name.as_str()
        ),
        ShadowTopicRequest::RestoreTopic { target, create } => format!(
            "restore topic {} ({}) of {} at revision {}",
            target.topic_id,
            create.request.name.as_str(),
            describe_source(&target.source),
            target.created_revision
        ),
        ShadowTopicRequest::SetReadCache { target, read_cache } => format!(
            "set read_cache_size {:?} and read_ahead {:?} of topic {} of stream {}",
            read_cache.size, read_cache.read_ahead, target.topic_id, target.stream_id
        ),
        ShadowTopicRequest::AddPartitions {
            target,
            partition_count,
            create,
        }
        | ShadowTopicRequest::RestorePartitions {
            target,
            partition_count,
            create,
        } => format!(
            "add {} partitions to topic {} of stream {}, up to {partition_count}",
            create.request.partitions_count, target.topic_id, target.stream_id
        ),
    }
}

fn describe_source(source: &ShadowStream) -> String {
    format!("stream {} of {}", source.stream_id, source.origin)
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests {
    mod link;

    use super::*;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::system::RetireGeoOriginRequest;
    use iggy_object_store::TopicGeoMode;
    use metadata::stm::StateHandler;

    const PEER: &str = "dc-b";
    const PEER_CLUSTER: u128 = 0x0b0b_0b0b_0b0b_0b0b_0b0b_0b0b_0b0b_0b0b;
    const PEER_STREAM: u64 = 7;
    const PEER_TOPIC: u64 = 3;
    const PEER_TOPIC_SLOT: usize = 3;
    const PEER_REVISION: u64 = 41;
    const SHADOW_NAME: &str = "__shadow_dc-b_orders";
    const GRACE: u64 = 60_000_000;
    const NOW: u64 = 1_000_000_000;

    fn key() -> TopicKey {
        TopicKey {
            stream_id: PEER_STREAM,
            topic_id: PEER_TOPIC,
            created_revision: PEER_REVISION,
        }
    }

    fn object(key: TopicKey, stream_name: &str, published_at: u64) -> TopicObject {
        TopicObject {
            key,
            origin: PEER.to_owned(),
            cluster_uid: PEER_CLUSTER,
            stream_name: stream_name.to_owned(),
            topic_name: format!("topic-{}", key.topic_id),
            partition_count: 2,
            compression: TopicCompression::Gzip,
            max_message_size: 1024,
            message_expiry: u64::MAX,
            max_topic_size: u64::MAX,
            geo_mode: TopicGeoMode::Geo,
            created_at: 1,
            published_at,
            state: TopicState::Live,
            tombstone_grace: 0,
            read_cache_size: None,
            read_ahead: None,
        }
    }

    fn view(objects: impl IntoIterator<Item = TopicObject>) -> BTreeMap<String, PeerView> {
        let view = PeerView {
            share: Share::All,
            cluster_uid: Some(PEER_CLUSTER),
            stale: false,
            complete: true,
            missing_since: BTreeMap::new(),
            objects: objects
                .into_iter()
                .map(|object| {
                    (
                        object.key,
                        Seen {
                            object: Some(object),
                            read_at: NOW,
                        },
                    )
                })
                .collect(),
        };
        BTreeMap::from([(PEER.to_owned(), view)])
    }

    fn source() -> ShadowStream {
        ShadowStream {
            origin: PEER.to_owned(),
            cluster_uid: PEER_CLUSTER,
            stream_id: PEER_STREAM,
        }
    }

    fn apply(inner: &mut StreamsInner, request: &ShadowTopicRequest) {
        let reply = request.apply(inner, IggyTimestamp::from(NOW));
        assert_eq!(reply.code, 0, "{request:?}");
    }

    /// Apply what `plan` proposes, giving an adoption or a growth the
    /// assignments that the metadata primary would.
    fn apply_plan<'a>(inner: &mut StreamsInner, peers: impl Into<Views<'a>>) {
        let mut proposal = plan(
            inner,
            peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
        .proposal
        .expect("a proposal");
        let assignments = |count: u32, first_group: u64| -> Vec<CreatedPartitionAssignment> {
            (0..count)
                .map(|partition_id| CreatedPartitionAssignment {
                    partition_id,
                    consensus_group_id: first_group + u64::from(partition_id),
                    initial_view: 0,
                    members: Vec::new(),
                })
                .collect()
        };
        match &mut proposal {
            ShadowTopicRequest::AdoptTopic { create, .. } => {
                create.partitions = assignments(create.request.partitions_count, 100);
            }
            ShadowTopicRequest::AddPartitions { create, .. } => {
                create.partitions = assignments(create.request.partitions_count, 200);
            }
            _ => {}
        }
        apply(inner, &proposal);
    }

    /// The committed state once the pass adopted the peer's topic.
    fn adopted() -> (StreamsInner, u32) {
        adopted_from(object(key(), "orders", 10))
    }

    /// The committed state once the pass adopted the topic of `object`.
    fn adopted_from(object: TopicObject) -> (StreamsInner, u32) {
        let mut inner = StreamsInner::new();
        let peers = view([object]);
        apply_plan(&mut inner, &peers);
        apply_plan(&mut inner, &peers);
        let stream_id =
            u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
        (inner, stream_id)
    }

    /// The peer's object of a topic whose messages live `expiry`
    /// microseconds, in at most `bytes` bytes.
    fn retained(expiry: u64, bytes: u64) -> TopicObject {
        TopicObject {
            message_expiry: expiry,
            max_topic_size: bytes,
            ..object(key(), "orders", 10)
        }
    }

    fn target(stream_id: u32) -> ShadowTopicTarget {
        ShadowTopicTarget {
            stream_id,
            source: source(),
            topic_id: u32::try_from(PEER_TOPIC).unwrap(),
            created_revision: PEER_REVISION,
        }
    }

    /// Commit the retirement of `origin` at `at`.
    fn retire_origin(inner: &mut StreamsInner, origin: &str, at: u64) {
        let retire = RetireGeoOriginRequest {
            origin: WireName::new(origin).unwrap(),
        };
        assert_eq!(retire.apply(inner, IggyTimestamp::from(at)).code, 0);
    }

    fn named(name: &str) -> WireIdentifier {
        WireIdentifier::named(name).unwrap()
    }

    fn detach(inner: &mut StreamsInner, stream_id: u32, deleted_at: u64) {
        apply(
            inner,
            &ShadowTopicRequest::DetachTopic {
                target: ShadowTopicTarget {
                    stream_id,
                    source: source(),
                    topic_id: u32::try_from(PEER_TOPIC).unwrap(),
                    created_revision: PEER_REVISION,
                },
                deleted_at,
            },
        );
    }

    fn tombstone(deleted_at: u64) -> TopicObject {
        object(key(), "orders", 10).into_tombstone(deleted_at)
    }

    #[test]
    fn given_a_live_object_of_a_new_stream_when_planning_should_create_its_shadow_stream() {
        let inner = StreamsInner::new();

        let plan = plan(
            &inner,
            &view([object(key(), "orders", 10)]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        );

        assert_eq!(
            plan.proposal,
            Some(ShadowTopicRequest::CreateStream {
                source: source(),
                name: WireName::new(SHADOW_NAME).unwrap(),
            })
        );
    }

    #[test]
    fn given_a_shadow_stream_when_planning_should_adopt_the_topic_with_the_peers_ids() {
        let (inner, stream_id) = adopted();

        let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];
        assert_eq!(&*topic.name, "topic-3");
        assert_eq!(topic.partitions.len(), 2);
        assert_eq!(
            topic.resolved.compression_algorithm,
            CompressionAlgorithm::Gzip
        );
        assert_eq!(
            plan(
                &inner,
                &view([object(key(), "orders", 10)]),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "nothing more to do"
        );
    }

    #[test]
    fn given_an_object_with_retention_when_adopting_should_keep_the_peers_retention() {
        let (inner, stream_id) = adopted_from(retained(3_600_000_000, 1 << 30));

        let shadow = inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT]
            .shadow
            .unwrap();
        assert_eq!(
            shadow.retention,
            ShadowRetention {
                message_expiry: 3_600_000_000,
                max_topic_size: 1 << 30,
            }
        );
    }

    const MIB: u64 = 1024 * 1024;

    /// The peer's object of a topic that sets `read_cache_size` to `size` and
    /// `read_ahead` to `read_ahead`.
    fn cached(size: Option<u64>, read_ahead: Option<u64>) -> TopicObject {
        TopicObject {
            read_cache_size: size,
            read_ahead,
            ..object(key(), "orders", 10)
        }
    }

    /// The proposal that gives the adopted topic `size` and `read_ahead`.
    fn set_read_cache(
        stream_id: u32,
        size: Option<u64>,
        read_ahead: Option<u64>,
    ) -> ShadowTopicRequest {
        ShadowTopicRequest::SetReadCache {
            target: target(stream_id),
            read_cache: ShadowReadCache { size, read_ahead },
        }
    }

    #[test]
    fn given_an_object_with_a_read_cache_when_adopting_should_give_the_shadow_topic_the_same() {
        let published = cached(Some(16 * MIB), Some(0));
        let (inner, stream_id) = adopted_from(published.clone());

        let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];
        assert_eq!(
            topic.resolved.read_cache,
            iggy_common::TopicReadCache {
                size: Some(IggyByteSize::from(16 * MIB)),
                read_ahead: Some(IggyByteSize::from(0)),
            }
        );
        assert_eq!(
            plan(
                &inner,
                &view([published]),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "the shadow topic holds what the peer sets"
        );
    }

    #[test]
    fn given_a_peer_that_changes_its_read_cache_when_planning_should_set_each_change_on_the_shadow_topic()
     {
        let (mut inner, stream_id) = adopted();
        let steps = [
            (Some(16 * MIB), None),
            (Some(16 * MIB), Some(MIB)),
            (Some(0), Some(MIB)),
            (None, Some(MIB)),
            (None, None),
        ];

        for (size, read_ahead) in steps {
            let peers = view([cached(size, read_ahead)]);
            assert_eq!(
                plan(
                    &inner,
                    &peers,
                    NOW,
                    GRACE,
                    Adoptions::Propose,
                    &Growths::default()
                )
                .proposal,
                Some(set_read_cache(stream_id, size, read_ahead)),
                "{size:?}, {read_ahead:?}"
            );
            apply_plan(&mut inner, &peers);
            assert_eq!(
                plan(
                    &inner,
                    &peers,
                    NOW,
                    GRACE,
                    Adoptions::Propose,
                    &Growths::default()
                )
                .proposal,
                None,
                "applied {size:?}, {read_ahead:?}"
            );
        }
    }

    #[test]
    fn given_a_peer_that_is_not_followed_when_its_read_cache_changes_should_propose_nothing() {
        let (inner, stream_id) = adopted();
        let changed = cached(Some(16 * MIB), Some(MIB));

        let mut stale = view([changed.clone()]);
        let peer = stale.get_mut(PEER).unwrap();
        peer.stale = true;
        peer.complete = false;
        assert_eq!(
            plan(
                &inner,
                &stale,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "stale"
        );

        let mut taken = view([changed.clone()]);
        taken.get_mut(PEER).unwrap().cluster_uid = Some(PEER_CLUSTER + 1);
        assert_eq!(
            plan(
                &inner,
                &taken,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "an object of another cluster than the one that owns the store now"
        );

        let recreated = TopicObject {
            key: TopicKey {
                created_revision: PEER_REVISION + 5,
                ..key()
            },
            ..changed.clone()
        };
        assert_eq!(
            plan(
                &inner,
                &view([recreated]),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "another incarnation"
        );

        let (mut retired, _) = adopted();
        retire_origin(&mut retired, PEER, NOW);
        assert_eq!(
            plan(
                &retired,
                &view([changed.clone()]),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "a retired origin"
        );

        assert_eq!(
            plan(
                &inner,
                &view([changed]),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(set_read_cache(stream_id, Some(16 * MIB), Some(MIB))),
            "the same change from the followed peer"
        );
    }

    fn counted(partition_count: u32) -> TopicObject {
        TopicObject {
            partition_count,
            ..object(key(), "orders", 10)
        }
    }

    fn partition_ids(inner: &StreamsInner, stream_id: u32) -> Vec<usize> {
        inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT]
            .partitions
            .iter()
            .map(|partition| partition.id)
            .collect()
    }

    #[test]
    fn given_a_peer_that_adds_partitions_when_planning_should_add_them_with_the_next_ids() {
        let (mut inner, stream_id) = adopted();
        let peers = view([counted(4)]);

        let proposal = plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
        .proposal;

        let Some(ShadowTopicRequest::AddPartitions {
            target: grown,
            partition_count,
            create,
        }) = proposal
        else {
            panic!("a growth: {proposal:?}");
        };
        assert_eq!(grown, target(stream_id));
        assert_eq!(partition_count, 4);
        assert_eq!(create.request.partitions_count, 2);
        apply_plan(&mut inner, &peers);
        assert_eq!(partition_ids(&inner, stream_id), vec![0, 1, 2, 3]);
        assert_eq!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "the shadow topic holds the peer's count"
        );
    }

    #[test]
    fn given_a_peer_with_fewer_partitions_when_planning_should_report_it_and_keep_them() {
        let (inner, stream_id) = adopted();

        let plan = plan(
            &inner,
            &view([counted(1)]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        );

        assert_eq!(plan.proposal, None);
        assert_eq!(
            plan.reports,
            vec![Report::Shrunk {
                origin: PEER.to_owned(),
                key: key(),
                published: 1,
                held: 2,
            }]
        );
        assert_eq!(partition_ids(&inner, stream_id), vec![0, 1]);
    }

    #[test]
    fn given_a_peer_that_is_not_followed_when_it_adds_partitions_should_propose_nothing() {
        let (inner, _) = adopted();
        let grown = counted(4);

        let mut stale = view([grown.clone()]);
        let peer = stale.get_mut(PEER).unwrap();
        peer.stale = true;
        peer.complete = false;
        let mut taken = view([grown.clone()]);
        taken.get_mut(PEER).unwrap().cluster_uid = Some(PEER_CLUSTER + 1);
        let recreated = view([TopicObject {
            key: TopicKey {
                created_revision: PEER_REVISION + 5,
                ..key()
            },
            ..grown.clone()
        }]);
        let (mut retired, _) = adopted();
        retire_origin(&mut retired, PEER, NOW);
        let (mut detached, stream_id) = adopted();
        detach(&mut detached, stream_id, NOW);
        let tombstoned = view([grown.clone().into_tombstone(NOW)]);

        for (state, peers, case) in [
            (&inner, &stale, "stale"),
            (&inner, &taken, "an object of another cluster"),
            (&inner, &recreated, "another incarnation"),
            (&retired, &view([grown.clone()]), "a retired origin"),
            (&detached, &view([grown]), "a detached topic"),
            (&inner, &tombstoned, "a tombstone"),
        ] {
            assert!(
                !matches!(
                    plan(
                        state,
                        peers,
                        NOW,
                        GRACE,
                        Adoptions::Propose,
                        &Growths::default()
                    )
                    .proposal,
                    Some(ShadowTopicRequest::AddPartitions { .. })
                ),
                "{case}"
            );
        }
    }

    #[test]
    fn given_a_growth_and_a_read_cache_change_when_planning_should_grow_first_unless_refused() {
        let (inner, stream_id) = adopted();
        let peers = view([TopicObject {
            partition_count: 3,
            ..cached(Some(16 * MIB), None)
        }]);
        let refused = Growths {
            refused: BTreeSet::from([(stream_id, u32::try_from(PEER_TOPIC).unwrap())]),
            ..Growths::default()
        };

        assert!(matches!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Skip,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::AddPartitions { .. })
        ));
        assert_eq!(
            plan(&inner, &peers, NOW, GRACE, Adoptions::Propose, &refused).proposal,
            Some(set_read_cache(stream_id, Some(16 * MIB), None)),
            "a refused growth keeps no read cache change behind it"
        );
    }

    #[test]
    fn given_a_refused_growth_when_planning_again_should_grow_the_next_shadow_topic() {
        let other_key = TopicKey {
            topic_id: PEER_TOPIC + 1,
            ..key()
        };
        let mut inner = adopted_from(object(key(), "orders", 10)).0;
        let peers = view([object(key(), "orders", 10), object(other_key, "orders", 10)]);
        apply_plan(&mut inner, &peers);
        let stream_id =
            u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
        let first = u32::try_from(PEER_TOPIC).unwrap();
        let grown = view([
            TopicObject {
                partition_count: 4,
                ..object(key(), "orders", 10)
            },
            TopicObject {
                partition_count: 3,
                ..object(other_key, "orders", 10)
            },
        ]);
        let refused = Growths {
            refused: BTreeSet::from([(stream_id, first)]),
            ..Growths::default()
        };

        let proposal = plan(&inner, &grown, NOW, GRACE, Adoptions::Propose, &refused).proposal;

        let Some(ShadowTopicRequest::AddPartitions {
            target,
            partition_count,
            ..
        }) = proposal
        else {
            panic!("a growth: {proposal:?}");
        };
        assert_eq!((target.topic_id, partition_count), (first + 1, 3));
    }

    #[test]
    fn given_growths_an_earlier_pass_tried_when_planning_should_go_on_after_the_last_one() {
        let other_key = TopicKey {
            topic_id: PEER_TOPIC + 1,
            ..key()
        };
        let mut inner = adopted_from(object(key(), "orders", 10)).0;
        let peers = view([object(key(), "orders", 10), object(other_key, "orders", 10)]);
        apply_plan(&mut inner, &peers);
        let stream_id =
            u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
        let first = u32::try_from(PEER_TOPIC).unwrap();
        let grown = view([
            TopicObject {
                partition_count: 4,
                ..object(key(), "orders", 10)
            },
            TopicObject {
                partition_count: 3,
                ..object(other_key, "orders", 10)
            },
        ]);
        let grown_topic = |resume_after| {
            let growths = Growths {
                resume_after,
                ..Growths::default()
            };
            match plan(&inner, &grown, NOW, GRACE, Adoptions::Propose, &growths).proposal {
                Some(ShadowTopicRequest::AddPartitions { target, .. }) => target.topic_id,
                proposal => panic!("a growth: {proposal:?}"),
            }
        };

        assert_eq!(grown_topic(None), first);
        assert_eq!(grown_topic(Some((stream_id, first))), first + 1);
        assert_eq!(
            grown_topic(Some((stream_id, first + 1))),
            first,
            "past the last topic it starts over"
        );
    }

    #[test]
    fn given_a_peer_far_ahead_when_adopting_and_growing_should_add_at_most_one_request_of_partitions_at_a_time()
     {
        let far = MAX_PARTITIONS_PER_REQUEST * 2 + 5;
        let ahead = TopicObject {
            partition_count: far,
            ..object(key(), "orders", 10)
        };
        let peers = view([ahead.clone()]);
        let (mut inner, stream_id) = adopted_from(ahead);
        assert_eq!(
            partition_ids(&inner, stream_id).len(),
            MAX_PARTITIONS_PER_REQUEST as usize,
            "the adoption holds one request of partitions"
        );

        let mut steps = Vec::new();
        loop {
            let proposal = plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default(),
            )
            .proposal;
            let Some(ShadowTopicRequest::AddPartitions {
                partition_count,
                create,
                ..
            }) = &proposal
            else {
                break;
            };
            steps.push((create.request.partitions_count, *partition_count));
            apply_plan(&mut inner, &peers);
        }

        assert_eq!(
            steps,
            vec![
                (MAX_PARTITIONS_PER_REQUEST, MAX_PARTITIONS_PER_REQUEST * 2),
                (5, far),
            ]
        );
        assert_eq!(partition_ids(&inner, stream_id).len(), far as usize);
    }

    #[test]
    fn given_an_adoption_that_the_primary_refused_when_planning_again_should_propose_the_read_cache_change()
     {
        let (inner, stream_id) = adopted();
        let new_topic = object(
            TopicKey {
                topic_id: PEER_TOPIC + 1,
                ..key()
            },
            "orders",
            10,
        );
        let peers = view([cached(Some(16 * MIB), Some(MIB)), new_topic]);
        assert!(matches!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::AdoptTopic { .. })
        ));

        assert_eq!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Skip,
                &Growths::default()
            )
            .proposal,
            Some(set_read_cache(stream_id, Some(16 * MIB), Some(MIB)))
        );
    }

    #[test]
    fn given_an_origin_that_recovered_when_its_successor_changes_the_read_cache_should_set_it_on_the_existing_shadow_topic()
     {
        const SUCCESSOR: u128 = PEER_CLUSTER + 1;
        let read_as_successor = |objects: Vec<TopicObject>| {
            let mut peers = view(objects.into_iter().map(|object| TopicObject {
                cluster_uid: SUCCESSOR,
                ..object
            }));
            peers.get_mut(PEER).unwrap().cluster_uid = Some(SUCCESSOR);
            peers
        };
        let (mut inner, stream_id) = adopted();

        let recovered = read_as_successor(vec![cached(Some(16 * MIB), Some(MIB))]);
        assert_eq!(
            plan(
                &inner,
                &recovered,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(set_read_cache(stream_id, Some(16 * MIB), Some(MIB))),
            "the successor of the cluster that the shadow stream came from"
        );
        apply_plan(&mut inner, &recovered);
        assert_eq!(
            plan(
                &inner,
                &recovered,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None
        );

        let other_stream = TopicKey {
            stream_id: PEER_STREAM + 1,
            ..key()
        };
        apply(
            &mut inner,
            &ShadowTopicRequest::CreateStream {
                source: ShadowStream {
                    cluster_uid: SUCCESSOR,
                    stream_id: other_stream.stream_id,
                    ..source()
                },
                name: WireName::new("__shadow_dc-b_payments").unwrap(),
            },
        );
        let recorded_too = read_as_successor(vec![
            cached(Some(32 * MIB), None),
            object(other_stream, "payments", 10),
        ]);
        assert_eq!(
            plan(
                &inner,
                &recorded_too,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "a cluster that metadata records too proves no succession"
        );
    }

    #[test]
    fn given_a_retired_origin_when_planning_should_follow_nothing_of_it() {
        let mut inner = StreamsInner::new();
        retire_origin(&mut inner, PEER, NOW);

        let plan = plan(
            &inner,
            &view([object(key(), "orders", 10)]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        );

        assert_eq!(plan.proposal, None);
        assert_eq!(plan.reports, Vec::new());
    }

    #[test]
    fn given_a_retired_origin_when_the_topics_expiry_passed_should_remove_the_topic() {
        let expiry = 60_000_000;
        let (mut early, stream_id) = adopted_from(retained(expiry, u64::MAX));
        let (mut late, _) = adopted_from(retained(expiry, u64::MAX));
        retire_origin(&mut early, PEER, NOW - expiry + 1);
        retire_origin(&mut late, PEER, NOW - expiry);
        let no_peers = BTreeMap::new();

        assert_eq!(
            plan(
                &early,
                &no_peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None
        );
        assert_eq!(
            plan(
                &late,
                &no_peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::RemoveTopic {
                target: target(stream_id),
            })
        );
        assert!(holds_retired_shadow_streams(&late));
    }

    #[test]
    fn given_a_retired_origin_with_a_topic_that_never_expires_should_keep_it() {
        let (mut inner, _) = adopted();
        retire_origin(&mut inner, PEER, 0);

        assert_eq!(
            plan(
                &inner,
                &BTreeMap::new(),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None
        );
    }

    #[test]
    fn given_a_detached_topic_of_a_retired_origin_when_its_grace_ended_should_remove_it() {
        let (mut inner, stream_id) = adopted();
        detach(&mut inner, stream_id, NOW - GRACE);
        retire_origin(&mut inner, PEER, NOW);

        assert_eq!(
            plan(
                &inner,
                &BTreeMap::new(),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::RemoveTopic {
                target: target(stream_id),
            })
        );
    }

    #[test]
    fn given_an_empty_shadow_stream_of_a_retired_origin_when_planning_should_remove_it() {
        let mut inner = StreamsInner::new();
        apply_plan(&mut inner, &view([object(key(), "orders", 10)]));
        let stream_id =
            u32::try_from(inner.resolve_stream_id(&named(SHADOW_NAME)).unwrap()).unwrap();
        retire_origin(&mut inner, PEER, NOW);

        assert_eq!(
            plan(
                &inner,
                &BTreeMap::new(),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::RemoveStream {
                stream_id,
                source: source(),
            })
        );
    }

    #[test]
    fn given_a_tombstone_when_planning_should_detach_and_remove_after_the_grace() {
        let (mut inner, stream_id) = adopted();
        let deleted_at = NOW - 10;
        let peers = view([tombstone(deleted_at)]);

        assert!(matches!(
            plan(&inner, &peers, NOW, GRACE, Adoptions::Propose, &Growths::default()).proposal,
            Some(ShadowTopicRequest::DetachTopic { deleted_at: at, .. }) if at == deleted_at
        ));
        detach(&mut inner, stream_id, deleted_at);
        assert_eq!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "within the grace"
        );
        assert!(matches!(
            plan(
                &inner,
                &peers,
                deleted_at + GRACE,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::RemoveTopic { .. })
        ));
    }

    #[test]
    fn given_a_stale_peer_when_planning_should_remove_only_topics_past_their_grace() {
        let (mut inner, stream_id) = adopted();
        let mut peers = view([]);
        let peer = peers.get_mut(PEER).unwrap();
        peer.stale = true;
        peer.complete = false;

        assert_eq!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "an object a failed listing lacks is not gone"
        );
        detach(&mut inner, stream_id, NOW - GRACE);
        assert!(matches!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::RemoveTopic { .. })
        ));
    }

    #[test]
    fn given_listings_without_the_object_when_planning_should_remove_the_topic_once_confirmed() {
        let (inner, _) = adopted();
        let mut peers = view([]);
        let confirmed = NOW + micros(ABSENCE_CONFIRM);

        note_absences(&inner, &mut peers, NOW);
        assert_eq!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None,
            "an empty root lists nothing until the peer reads as unverified"
        );
        note_absences(&inner, &mut peers, confirmed);
        assert!(matches!(
            plan(
                &inner,
                &peers,
                confirmed,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::RemoveTopic { .. })
        ));

        let mut back = view([object(key(), "orders", 10)]);
        back.get_mut(PEER).unwrap().missing_since = peers[PEER].missing_since.clone();
        note_absences(&inner, &mut back, confirmed);
        assert!(back[PEER].missing_since.is_empty(), "the object came back");
    }

    #[test]
    fn given_an_empty_shadow_stream_without_live_objects_when_planning_should_remove_it() {
        let mut inner = StreamsInner::new();
        apply(
            &mut inner,
            &ShadowTopicRequest::CreateStream {
                source: source(),
                name: WireName::new(SHADOW_NAME).unwrap(),
            },
        );

        assert!(matches!(
            plan(
                &inner,
                &view([]),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::RemoveStream { .. })
        ));
    }

    #[test]
    fn given_a_renamed_peer_stream_when_planning_should_rename_the_shadow_stream() {
        let (inner, stream_id) = adopted();

        let plan = plan(
            &inner,
            &view([object(key(), "billing", 20)]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        );

        assert_eq!(
            plan.proposal,
            Some(ShadowTopicRequest::RenameStream {
                stream_id,
                source: source(),
                name: WireName::new("__shadow_dc-b_billing").unwrap(),
            })
        );
    }

    #[test]
    fn given_a_stream_that_holds_the_shadow_name_when_planning_should_report_it_and_adopt_nothing()
    {
        let mut inner = StreamsInner::new();
        apply(
            &mut inner,
            &ShadowTopicRequest::CreateStream {
                source: ShadowStream {
                    origin: "dc-c".to_owned(),
                    ..source()
                },
                name: WireName::new(SHADOW_NAME).unwrap(),
            },
        );

        let plan = plan(
            &inner,
            &view([object(key(), "orders", 10)]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        );

        assert_eq!(plan.proposal, None);
        assert_eq!(
            plan.reports,
            [Report::NameTaken {
                origin: PEER.to_owned(),
                name: SHADOW_NAME.to_owned(),
            }]
        );
    }

    #[test]
    fn given_an_object_of_another_cluster_when_planning_should_report_it_and_adopt_nothing() {
        let inner = StreamsInner::new();
        let mut foreign = object(key(), "orders", 10);
        foreign.cluster_uid = PEER_CLUSTER + 1;

        let plan = plan(
            &inner,
            &view([foreign]),
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        );

        assert_eq!(plan.proposal, None);
        assert_eq!(
            plan.reports,
            [Report::Foreign {
                origin: PEER.to_owned(),
                key: key(),
            }]
        );
    }

    /// The peer's store read as `cluster_uid`, holding `objects`, each
    /// published by that cluster.
    fn read_as(
        cluster_uid: u128,
        objects: impl IntoIterator<Item = TopicObject>,
    ) -> BTreeMap<String, PeerView> {
        let mut peers = view(objects.into_iter().map(|object| TopicObject {
            cluster_uid,
            ..object
        }));
        peers.get_mut(PEER).unwrap().cluster_uid = Some(cluster_uid);
        peers
    }

    /// The shadow streams of a peer came from clusters that the node does
    /// not read the peer as, and committed metadata records more than one
    /// of them, so none is the predecessor of the store's owner. They get no
    /// adoption, detach or removal, and the pass reports it once.
    #[test]
    fn given_shadow_streams_of_two_clusters_when_the_store_is_read_as_a_third_should_report_it_and_change_nothing()
     {
        let (mut inner, _) = adopted();
        apply(
            &mut inner,
            &ShadowTopicRequest::CreateStream {
                source: ShadowStream {
                    cluster_uid: PEER_CLUSTER + 2,
                    stream_id: PEER_STREAM + 1,
                    ..source()
                },
                name: WireName::new("__shadow_dc-b_payments").unwrap(),
            },
        );
        let another_topic = TopicKey {
            topic_id: PEER_TOPIC + 1,
            ..key()
        };
        let peers = read_as(
            PEER_CLUSTER + 1,
            [tombstone(NOW - GRACE), object(another_topic, "orders", 20)],
        );

        let plan = plan(
            &inner,
            &peers,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        );

        assert_eq!(plan.proposal, None);
        assert_eq!(
            plan.reports,
            [Report::OtherCluster {
                origin: PEER.to_owned(),
                cluster_uid: PEER_CLUSTER,
            }]
        );
    }

    /// A recovery of the cluster that the shadow streams came from gives
    /// the peer's store a successor, which the node reads the peer as. The
    /// shadow streams follow its objects: its tombstone detaches a topic,
    /// and its new topic in a shadowed stream is adopted into that shadow
    /// stream. Its stream without a shadow stream gets none.
    #[test]
    fn given_shadow_streams_of_the_only_recorded_cluster_when_the_store_is_read_as_its_successor_should_follow_its_objects()
     {
        const SUCCESSOR: u128 = PEER_CLUSTER + 1;
        let (inner, stream_id) = adopted();
        let deleted_at = NOW - 10;

        assert_eq!(
            plan(
                &inner,
                &read_as(SUCCESSOR, [tombstone(deleted_at)]),
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            Some(ShadowTopicRequest::DetachTopic {
                target: target(stream_id),
                deleted_at,
            })
        );

        let another_topic = TopicKey {
            topic_id: PEER_TOPIC + 1,
            created_revision: PEER_REVISION + 1,
            ..key()
        };
        let added = read_as(
            SUCCESSOR,
            [
                object(key(), "orders", 10),
                object(another_topic, "orders", 20),
            ],
        );
        let Some(ShadowTopicRequest::AdoptTopic { target: into, .. }) = plan(
            &inner,
            &added,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        )
        .proposal
        else {
            panic!("the successor's new topic is adopted");
        };
        assert_eq!(
            into,
            ShadowTopicTarget {
                stream_id,
                source: source(),
                topic_id: u32::try_from(PEER_TOPIC + 1).unwrap(),
                created_revision: PEER_REVISION + 1,
            },
            "into the shadow stream of the cluster it succeeded"
        );

        let another_stream = TopicKey {
            stream_id: PEER_STREAM + 1,
            ..key()
        };
        let new_stream = read_as(
            SUCCESSOR,
            [
                object(key(), "orders", 10),
                object(another_stream, "payments", 20),
            ],
        );
        let plan = plan(
            &inner,
            &new_stream,
            NOW,
            GRACE,
            Adoptions::Propose,
            &Growths::default(),
        );
        assert_eq!(plan.proposal, None);
        assert_eq!(
            plan.reports,
            [Report::SuccessorStream {
                origin: PEER.to_owned(),
                stream_id: PEER_STREAM + 1,
            }]
        );
    }

    #[test]
    fn given_a_new_incarnation_at_a_detached_topic_id_when_planning_should_wait_for_the_old_one() {
        let (mut inner, stream_id) = adopted();
        detach(&mut inner, stream_id, NOW - 10);
        let recreated = TopicKey {
            created_revision: PEER_REVISION + 5,
            ..key()
        };
        let peers = view([tombstone(NOW - 10), object(recreated, "orders", 30)]);

        assert_eq!(
            plan(
                &inner,
                &peers,
                NOW,
                GRACE,
                Adoptions::Propose,
                &Growths::default()
            )
            .proposal,
            None
        );
        assert!(matches!(
            plan(&inner, &peers, NOW + GRACE, GRACE, Adoptions::Propose, &Growths::default()).proposal,
            Some(ShadowTopicRequest::RemoveTopic { target }) if target.created_revision == PEER_REVISION
        ));
    }

    /// The peer's topic places its batches, and a partition that does cannot
    /// follow a peer's log. The shadow topic is a topic of this cluster that
    /// is no geo topic, so its partitions take the log.
    #[test]
    fn given_the_shadow_of_a_topic_that_places_batches_when_deriving_its_runtime_options_should_place_none()
     {
        assert_eq!(object(key(), "orders", NOW).geo_mode, TopicGeoMode::Geo);
        let (inner, stream_id) = adopted();
        let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];

        let runtime = topic.resolved.runtime;

        assert!(!runtime.places_batches);
        assert!(!runtime.geo_topic);
        assert!(!runtime.geo_link_shadow);
        assert!(!runtime.tiered_storage);
    }

    /// A linked shadow topic holds the copy of the peer's log that the link
    /// appends to, so its partitions follow no log in the peer's store and
    /// tier their own.
    #[test]
    fn given_the_object_of_a_geo_link_topic_when_adopted_should_keep_a_tiered_log_of_its_own_and_follow_no_peer_log()
     {
        let (inner, stream_id) = adopted_from(TopicObject {
            geo_mode: TopicGeoMode::GeoLink,
            ..object(key(), "orders", 10)
        });
        let stream = &inner.items[stream_id as usize];
        let topic = &stream.topics[PEER_TOPIC_SLOT];

        assert_eq!(
            topic.shadow.map(|shadow| shadow.geo_mode),
            Some(GeoMode::GeoLink)
        );
        let runtime = topic.resolved.runtime;
        assert!(runtime.geo_link_shadow);
        assert!(runtime.tiered_storage);
        assert!(!runtime.places_batches);
        assert!(!runtime.geo_topic);
        assert!(!runtime.geo_link_origin);
        assert_eq!(runtime.durability, iggy_common::Durability::Persisted);
        let namespace = IggyNamespace::new(stream_id as usize, PEER_TOPIC_SLOT, 1);
        assert_eq!(peer_log_of(stream, topic, namespace), None);
        assert!(!topic.skips_object_deletes());
    }

    #[test]
    fn given_the_shadow_of_a_topic_in_each_mode_when_deriving_its_runtime_options_should_run_the_durability_the_mode_fixes()
     {
        for (geo_mode, expected) in [
            (TopicGeoMode::Geo, iggy_common::Durability::Persisted),
            (TopicGeoMode::GeoTiered, iggy_common::Durability::Replicated),
            (TopicGeoMode::GeoLink, iggy_common::Durability::Persisted),
        ] {
            let (inner, stream_id) = adopted_from(TopicObject {
                geo_mode,
                ..object(key(), "orders", 10)
            });
            let topic = &inner.items[stream_id as usize].topics[PEER_TOPIC_SLOT];

            let runtime = iggy_common::TopicRuntimeOptions::from_resource_options(&topic.options);

            assert_eq!(runtime.durability, expected, "{geo_mode:?}");
            assert_eq!(runtime.consumer_offset_durability, expected, "{geo_mode:?}");
        }
    }

    #[test]
    fn given_a_shadow_partition_when_naming_its_peer_log_should_use_the_peers_incarnation() {
        let (inner, stream_id) = adopted();
        let stream = &inner.items[stream_id as usize];
        let topic = &stream.topics[PEER_TOPIC_SLOT];
        let namespace = IggyNamespace::new(stream_id as usize, PEER_TOPIC_SLOT, 1);

        assert_eq!(
            peer_log_of(stream, topic, namespace),
            Some((
                PEER.to_owned(),
                ObjectPrefix {
                    stream_id: PEER_STREAM,
                    topic_id: PEER_TOPIC,
                    partition_id: 1,
                    created_revision: PEER_REVISION,
                },
            ))
        );
    }
}
