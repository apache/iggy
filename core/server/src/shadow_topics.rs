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
//! - A second read that starts at least [`TOMBSTONE_CONFIRM`] after the first
//!   tombstone read completes can detach the shadow topic. The topic is removed once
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
use consensus::{MetadataHandle, VsrConsensus};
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
use message_bus::IggyMessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::shadow::{
    MAX_PROOFS_PER_REQUEST, ProvenTopic, RetiredOrigin, ShadowReadCache, ShadowReadCacheKeys,
    ShadowRetention, ShadowStream, ShadowTopic, ShadowTopicRequest, ShadowTopicTarget,
    shadow_stream_name,
};
use metadata::stm::stream::{Stream, StreamsInner, Topic};
use partitions::{ExecutorTopicObjects, IggyPartition, TopicObjects};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::peer_links::{PeerLinks, accepts_successor};
use tracing::{debug, error, info, warn};

use crate::link_topics::{
    self, Incarnations, KnownShadows, KnownTopics, LinkListError, LinkListing,
};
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

/// How long a tombstone must remain on a second read of the peer's store
/// before the pass detaches the shadow topic: one origin sweep interval, so a
/// transient tombstone written by a deposed primary is repaired before the
/// peer acts on it.
pub const TOMBSTONE_CONFIRM: Duration = crate::geo_topics::SWEEP_INTERVAL;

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
    /// The metadata view that this node led as the caught-up primary when
    /// the pass last ran.
    view: Option<u32>,
    /// What the pass read of each peer, by origin.
    peers: BTreeMap<String, PeerView>,
    /// What the pass reported once, so the log does not repeat it.
    reported: BTreeSet<Report>,
    /// The task in flight with its number. Dropping the scope cancels it.
    running: Option<(u64, TierScope)>,
    /// Number of the last task this node started.
    tasks: u64,
    /// When the next pass may start, on the bus's monotonic clock.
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

impl State {
    fn note_can_tier(&mut self, can_tier: bool) {
        for view in self.peers.values_mut().chain(self.links.values_mut()) {
            view.can_tier = can_tier;
        }
    }
}

/// The listing over the link of one peer.
#[derive(Default)]
struct Listing {
    running: bool,
    /// When the next listing may start, on the bus's monotonic clock.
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
    /// Every node of this cluster can tier topics, as of this pass.
    can_tier: bool,
    /// The topics of `objects` that tier in the peer, as a link lists them.
    /// Empty for a store.
    tiered: BTreeSet<TopicKey>,
    /// The cluster that owned the store when the pass read it.
    cluster_uid: Option<u128>,
    /// The clusters that the link's cluster names its predecessors. Empty
    /// for a store.
    predecessors: Vec<u128>,
    /// The highest revision that a topic which the link's cluster restored
    /// can have. `None` for a store, and when the cluster does not say.
    restored_revision: Option<u64>,
    /// The incarnations of `missing_since` whose ids the link's cluster gave
    /// to another topic. Empty for a store.
    reused: BTreeSet<TopicKey>,
    /// The successor that the operator named in the peer's
    /// `link.accept_successor_uid`. `None` for a store.
    accepted_successor: Option<u128>,
    /// The last listing failed, or the node reads nothing from the peer.
    stale: bool,
    /// The last listing succeeded, so a key that it lacks is gone from the
    /// store.
    complete: bool,
    objects: BTreeMap<TopicKey, Seen>,
    /// Monotonic time when the first read of this tombstone completed.
    tombstone_since: BTreeMap<TopicKey, u64>,
    /// First confirmed absence in microseconds. Store views use monotonic
    /// time. Link views use Unix time for the replicated deletion timestamp.
    missing_since: BTreeMap<TopicKey, u64>,
    /// The incarnations whose absence from a recovered cluster the log
    /// reported, which the plans report no more.
    not_recovered: BTreeSet<TopicKey>,
    /// The stream and topic ids that the last listing showed in another mode
    /// than `geo_link`.
    other_mode: BTreeSet<(u64, u64)>,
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
    /// Start of a store read on the monotonic clock, or the Unix time of a link listing.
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
    /// The link reaches a cluster that names the one the shadow streams
    /// came from its predecessor, and the operator did not name it in
    /// `link.accept_successor_uid`.
    UnacceptedSuccessor {
        origin: String,
        predecessor: u128,
        successor: u128,
    },
    /// An operation committed as a no-op with this code.
    Refused { proposal: String, code: u32 },
    /// A shadow topic of a `geo_link` topic that the link's listing does
    /// not show, and that the peer still has or that the link's user may
    /// not read.
    Unlisted { origin: String, key: TopicKey },
    /// The link's cluster recovered the peer without a `geo_link` topic that
    /// did not tier there, so the shadow topic may be its last copy.
    NotRecovered { origin: String, key: TopicKey },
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
    pub fn pass<B, MJ, S, SB>(
        &self,
        shard: &Rc<ShellShard<B, MJ, S, SB>>,
        now: IggyTimestamp,
        monotonic_now: u64,
    ) where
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
        let view = metadata.consensus.as_ref().map(VsrConsensus::view);
        let leads = Leadership {
            caught_up: metadata.is_caught_up_primary(),
            settled: metadata.is_settled_primary(),
            claimed: metadata.applied_frontier().store_claimed_by_another(),
            view,
        };
        let gate = leads.gate(self.state.borrow().view);
        match gate {
            Gate::Run => {}
            Gate::Pause => return,
            Gate::Stop => {
                self.stop(shard);
                return;
            }
            Gate::Restart => {
                self.stop(shard);
                self.state.borrow_mut().view = view;
            }
        }
        let retired = streams.retired_origins();
        let mut state = self.state.borrow_mut();
        start_listings(shard, &self.state, &mut state, now, monotonic_now, &retired);
        if state.running.is_some() || monotonic_now < state.next_pass_at {
            return;
        }
        state.next_pass_at = monotonic_now.saturating_add(micros(PASS_INTERVAL));
        for origin in retired.keys() {
            let read = state.peers.remove(origin).is_some();
            if state.links.remove(origin).is_some() || read {
                shard.metrics().set_geo_shadow_topics_stale(origin, 0);
            }
            let _: Option<Listing> = state.listings.remove(origin);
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
            monotonic_now,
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

/// Whether this node leads the metadata consensus group, as a pass sees it.
#[derive(Debug, Clone, Copy)]
struct Leadership {
    /// The caught-up primary.
    caught_up: bool,
    /// The primary of a normal view, however far it is from applying what
    /// is committed.
    settled: bool,
    /// Another cluster claims this cluster's store.
    claimed: bool,
    view: Option<u32>,
}

/// What a pass does, see [`Leadership::gate`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Gate {
    Run,
    /// Start nothing and keep what the passes read.
    Pause,
    /// Forget what the passes read.
    Stop,
    /// Forget what the passes read in an earlier view, then run.
    Restart,
}

impl Leadership {
    /// What a pass does after one that ran in `last_view`. Each commit of
    /// this node leaves a gap before it applies it, in the view it still
    /// leads. Forgetting the listings then would make the next one sign in
    /// on the peer again, which commits there and resets the peer's own
    /// listings of this node the same way.
    fn gate(self, last_view: Option<u32>) -> Gate {
        if self.claimed {
            return Gate::Stop;
        }
        if self.caught_up {
            return if last_view == self.view {
                Gate::Run
            } else {
                Gate::Restart
            };
        }
        if self.settled && last_view.is_some() && last_view == self.view {
            Gate::Pause
        } else {
            Gate::Stop
        }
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

/// A shadow partition holds no peer messages on disk. Both boot and
/// reconciliation must attach the peer log before publishing the mount.
pub fn attach_peer_log(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    namespace: IggyNamespace,
    peer_log: Option<(String, ObjectPrefix)>,
) -> bool {
    if let Some((origin, prefix)) = peer_log
        && let Err(error) = partition.follow_peer_log(origin, prefix)
    {
        error!(
            stream_id = namespace.stream_id(),
            topic_id = namespace.topic_id(),
            partition_id = namespace.partition_id(),
            %error,
            "a partition of a shadow topic cannot follow its peer's log"
        );
        return false;
    }
    true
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
    monotonic_now: u64,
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
        if listing.running || monotonic_now < listing.next_at {
            continue;
        }
        listing.running = true;
        listing.next_at = monotonic_now.saturating_add(micros(PASS_INTERVAL));
        let incarnations = mem::take(&mut listing.incarnations);
        let known = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| known_shadows(inner, origin));
        let task = ListingTask {
            state: Rc::clone(task_state),
            links: Rc::clone(&links),
            origin: origin.to_owned(),
            with_store: stores.iter().any(|peer| peer.origin() == origin),
            accepted_successor: links.accepted_successor(origin),
            epoch: state.epoch,
            now: now.as_micros(),
        };
        shard.bus.spawn(async move {
            task.run(known, incarnations).await;
        });
    }
}

/// What committed metadata holds of the `geo_link` topics of `origin`.
fn known_shadows(inner: &StreamsInner, origin: &str) -> KnownShadows {
    let mut topics = KnownTopics::new();
    let mut unproven = false;
    for (_, stream) in shadow_streams_of(inner, origin) {
        let Some(source) = stream.shadow.as_ref() else {
            continue;
        };
        for (topic_id, topic) in &stream.topics {
            let Some(shadow) = topic
                .shadow
                .filter(|shadow| shadow.is_linked() && shadow.deleted_at.is_none())
            else {
                continue;
            };
            let key = TopicKey {
                stream_id: source.stream_id,
                topic_id: topic_id as u64,
                created_revision: shadow.created_revision,
            };
            unproven |= shadow.is_unproven();
            let _: Option<u128> = topics.insert(key, source.cluster_uid);
        }
    }
    KnownShadows {
        topics,
        clusters: inner.recorded_cluster_uids(origin),
        unproven,
    }
}

/// One listing over the link of a peer.
struct ListingTask {
    state: Rc<RefCell<State>>,
    links: Rc<PeerLinks>,
    origin: String,
    with_store: bool,
    accepted_successor: Option<u128>,
    /// The stops of the pass when the listing started.
    epoch: u64,
    /// In microseconds since the Unix epoch.
    now: u64,
}

impl ListingTask {
    async fn run(self, known: KnownShadows, mut incarnations: Incarnations) {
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
        record_listing(
            &mut state,
            &self.origin,
            (self.with_store, self.accepted_successor),
            listed,
            self.now,
        );
    }
}

/// Record what one listing over the link of the peer `origin` found at
/// `now`, with whether the node reads the peer's store too and the
/// successor that the operator named. A failed listing keeps what the view
/// held, and no longer says what the peer lacks.
fn record_listing(
    state: &mut State,
    origin: &str,
    (with_store, accepted_successor): (bool, Option<u128>),
    listed: Result<LinkListing, LinkListError>,
    now: u64,
) {
    let State {
        links, reported, ..
    } = state;
    let view = links.entry(origin.to_owned()).or_default();
    view.share = Share::Linked { with_store };
    view.accepted_successor = accepted_successor;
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
    view.tiered = listing.tiered;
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
        let _: &mut u64 = view.missing_since.entry(key).or_insert(now);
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
    view.predecessors = listing.predecessors;
    view.restored_revision = listing.restored_revision;
    view.reused = listing.reused;
    view.other_mode = listing.other_mode;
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
    monotonic_now: u64,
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
                view.tombstone_since.clear();
            }
            let now = self.shard.bus.monotonic_micros();
            listed
                .iter()
                .filter(|key| view.due(key, now))
                .copied()
                .collect()
        };
        let mut read = Vec::with_capacity(due.len());
        for key in due {
            let started = self.shard.bus.monotonic_micros();
            match objects.read(key, self.token.clone()).await? {
                Ok(found) => read.push((key, found, started, self.shard.bus.monotonic_micros())),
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
        read: Vec<(TopicKey, TopicRead, u64, u64)>,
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
        for (key, found, read_at, completed) in read {
            match found {
                TopicRead::Found(object) => {
                    if object.is_live() {
                        let _: Option<u64> = view.tombstone_since.remove(&key);
                    } else if view
                        .objects
                        .get(&key)
                        .and_then(|seen| seen.object.as_ref())
                        .is_none_or(|previous| {
                            previous.state != object.state
                                || previous.cluster_uid != object.cluster_uid
                        })
                    {
                        let _: Option<u64> = view.tombstone_since.insert(key, completed);
                    }
                    let _: Option<Seen> = view.objects.insert(
                        key,
                        Seen {
                            object: Some(object),
                            read_at,
                        },
                    );
                }
                // Gone between the listing and the read.
                TopicRead::Missing => {
                    let _: Option<Seen> = view.objects.remove(&key);
                    let _: Option<u64> = view.tombstone_since.remove(&key);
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
                    let _: Option<u64> = view.tombstone_since.remove(&key);
                    let _: Option<Seen> = view.objects.insert(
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
        view.tombstone_since.retain(|key, _| listed.contains(key));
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
            view.tombstone_since.clear();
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
            let () = metadata.mux_stm.streams().read(|inner| {
                note_absences(inner, &mut state.peers, self.shard.bus.monotonic_micros());
            });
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
                let mut state = self.state.borrow_mut();
                // Read again before each proposal: the store can fail its
                // check while an earlier one commits.
                state.note_can_tier(metadata.tiered_storage_cluster_ready());
                metadata.mux_stm.streams().read(|inner| {
                    plan_at(
                        inner,
                        Views {
                            stores: &state.peers,
                            links: &state.links,
                        },
                        self.now.as_micros(),
                        self.monotonic_now,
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
            let growing = grown_topic(&proposal);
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
                        let _: bool = growths.refused.insert(grown);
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
        let state = &mut *state;
        for report in reports {
            if let Report::NotRecovered { origin, key } = &report
                && let Some(view) = state.links.get_mut(origin)
            {
                let _: bool = view.not_recovered.insert(*key);
            }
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
                Report::UnacceptedSuccessor {
                    origin,
                    predecessor,
                    successor,
                } => warn!(
                    origin,
                    predecessor = format!("{predecessor:032x}"),
                    successor = format!("{successor:032x}"),
                    to_accept = format!("link.accept_successor_uid = \"{successor:032x}\""),
                    "the link to a geo peer reaches a cluster that names itself the successor of the cluster that the shadow streams came from; they stay as they are until the operator confirms that this cluster recovered the peer and sets to_accept in the peer's [[geo.peers]] entry on every node"
                ),
                Report::NotRecovered { origin, key } => warn!(
                    origin,
                    ?key,
                    "the cluster that recovered a geo peer does not hold a geo_link topic of the peer; its shadow topic may be the last copy and stays as it is until the cluster creates a topic under the same id"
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
#[cfg(test)]
fn plan<'a>(
    inner: &StreamsInner,
    views: impl Into<Views<'a>>,
    now: u64,
    tombstone_grace: u64,
    adoptions: Adoptions,
    growths: &Growths,
) -> Plan {
    plan_at(inner, views, now, now, tombstone_grace, adoptions, growths)
}

fn plan_at<'a>(
    inner: &StreamsInner,
    views: impl Into<Views<'a>>,
    now: u64,
    monotonic_now: u64,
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
    for (origin, view, sibling) in followed.clone() {
        if let Some(proposal) =
            follow_successor(inner, origin, (view, sibling), now, &mut plan.reports)
        {
            plan.proposal = Some(proposal);
            return plan;
        }
    }
    let mut change = TopicChange::new(growths);
    for (origin, view, sibling) in followed.clone() {
        if let Some(proposal) = retire(
            inner,
            origin,
            (view, sibling),
            now,
            monotonic_now,
            tombstone_grace,
            &mut change,
        ) {
            plan.reports.append(&mut change.reports);
            plan.proposal = Some(proposal);
            return plan;
        }
    }
    plan.reports.append(&mut change.reports);
    if let Some((source, topics)) = change.proof.take() {
        plan.proposal = Some(ShadowTopicRequest::ProveTopics { source, topics });
        return plan;
    }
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

/// The stream and topic ids of the shadow topic that `proposal` grows.
const fn grown_topic(proposal: &ShadowTopicRequest) -> Option<(u32, u32)> {
    match proposal {
        ShadowTopicRequest::AddPartitions { target, .. } => {
            Some((target.stream_id, target.topic_id))
        }
        ShadowTopicRequest::CreateStream { .. }
        | ShadowTopicRequest::RenameStream { .. }
        | ShadowTopicRequest::RemoveStream { .. }
        | ShadowTopicRequest::AdoptTopic { .. }
        | ShadowTopicRequest::DetachTopic { .. }
        | ShadowTopicRequest::RemoveTopic { .. }
        | ShadowTopicRequest::RestoreStream { .. }
        | ShadowTopicRequest::RestoreTopic { .. }
        | ShadowTopicRequest::SetReadCache { .. }
        | ShadowTopicRequest::FollowSuccessor { .. }
        | ShadowTopicRequest::SetGeoMode { .. }
        | ShadowTopicRequest::StartTiering { .. }
        | ShadowTopicRequest::ProveTopics { .. }
        | ShadowTopicRequest::FinishRecovery { .. }
        | ShadowTopicRequest::RestorePartitions { .. } => None,
    }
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

/// The change of a shadow topic that the retirement scan found, see
/// [`Self::note`]. The plan proposes it only after the adoptions: the change
/// of the lowest topic after the one that the growths resume after, or else
/// the first change.
struct TopicChange<'a> {
    keys: ShadowReadCacheKeys,
    growths: &'a Growths,
    first: Option<ShadowTopicRequest>,
    /// The change of the lowest topic after `growths.resume_after`, with the
    /// stream and topic ids of the topic.
    resumed: Option<((u32, u32), ShadowTopicRequest)>,
    /// The proof of the unproven topics of one peer that its cluster lists.
    /// The plan proposes it ahead of the adoptions.
    proof: Option<(ShadowStream, Vec<ProvenTopic>)>,
    reports: Vec<Report>,
}

impl<'a> TopicChange<'a> {
    fn new(growths: &'a Growths) -> Self {
        Self {
            keys: ShadowReadCacheKeys::default(),
            growths,
            first: None,
            resumed: None,
            proof: None,
            reports: Vec::new(),
        }
    }

    /// Keep the change of `topic` to what `object`, the live object of its
    /// incarnation read as `read_as`, publishes, unless another topic's
    /// change comes first. Its partitions grow before its read cache
    /// changes, and that before its mode follows the peer's. `tiering` says
    /// whether the topic tiers in the peer, and whether this cluster can, so
    /// that its shadow topic does too. That comes last and never stops.
    fn note(
        &mut self,
        origin: &str,
        read_as: u128,
        topic: &Topic,
        (object, tiering): (&TopicObject, Tiering),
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
        let published_mode = geo_mode_of(object.geo_mode);
        let switches = topic.shadow.is_some_and(|shadow| {
            shadow.geo_mode != published_mode && !shadow.is_linked() && !published_mode.is_link()
        });
        let starts_tiering = topic.shadow.is_some_and(|shadow| shadow.is_linked())
            && tiering.in_peer
            && (!topic.origin_tiers()
                || (tiering.here && !topic.resolved.tiered_storage)
                || (tiering.published && topic.shadow.is_some_and(|shadow| !shadow.published)));
        if !grows && !caches && !switches && !starts_tiering {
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
        } else if switches {
            ShadowTopicRequest::SetGeoMode {
                target,
                geo_mode: published_mode,
            }
        } else if starts_tiering {
            ShadowTopicRequest::StartTiering {
                target,
                here: tiering.here,
                published: tiering.published,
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

    /// Prove the shadow topic `topic`, which came from the cluster
    /// `cluster_uid` of the peer `origin`, with the others of it that fit one
    /// request. The next plan proves the rest.
    fn prove(&mut self, (origin, cluster_uid): (&str, u128), topic: ProvenTopic) {
        let (source, topics) = self.proof.get_or_insert_with(|| {
            let source = ShadowStream {
                origin: origin.to_owned(),
                cluster_uid,
                stream_id: 0,
            };
            (source, Vec::new())
        });
        if topics.len() == MAX_PROOFS_PER_REQUEST
            || source.origin != origin
            || source.cluster_uid != cluster_uid
        {
            return;
        }
        topics.push(topic);
    }

    fn proposal(self) -> Option<ShadowTopicRequest> {
        self.resumed.map(|(_, change)| change).or(self.first)
    }
}

/// Where the topic of a shadow topic tiers.
#[derive(Debug, Clone, Copy)]
struct Tiering {
    /// The topic tiers in the peer.
    in_peer: bool,
    /// Every node of this cluster can tier topics.
    here: bool,
    /// The peer's store holds the topic's object.
    published: bool,
}

/// The growth of the shadow topic `target` from `held` partitions toward
/// the peer's `peer_partition_count`, without the partition assignments that
/// the metadata primary fills in. It adds at most
/// [`MAX_PARTITIONS_PER_REQUEST`], the most that a create of partitions adds,
/// and the metadata primary adds fewer when their assignments would not fit a
/// prepare. The next growth adds the rest.
fn growth(target: ShadowTopicTarget, peer_partition_count: u32, held: usize) -> ShadowTopicRequest {
    let held = u32::try_from(held).unwrap_or(u32::MAX);
    let added = peer_partition_count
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
                    let _: bool = shadowed.insert(TopicKey {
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
                let _: &mut u64 = view.missing_since.entry(key).or_insert(now);
            }
        }
    }
}

impl PeerView {
    fn due(&self, key: &TopicKey, now: u64) -> bool {
        self.objects.get(key).is_none_or(|seen| {
            now.saturating_sub(seen.read_at) >= micros(REREAD_INTERVAL)
                || self.tombstone_since.get(key).is_some_and(|since| {
                    let confirm_at = since.saturating_add(micros(TOMBSTONE_CONFIRM));
                    seen.read_at < confirm_at && now >= confirm_at
                })
        })
    }

    /// Where the topic of `object` tiers. Only a `geo_link` topic has a
    /// shadow topic that tiers, and its object is in the peer's store only
    /// once it does. A link learns that from `sibling`, the view of the
    /// peer's store, when the node reads that too.
    fn tiering(&self, object: &TopicObject, sibling: Option<&Self>) -> Tiering {
        let linked = object.geo_mode == TopicGeoMode::GeoLink;
        let published = linked
            && (!self.share.is_link() || sibling.is_some_and(|store| store.publishes(object)));
        Tiering {
            in_peer: published || (linked && self.tiered.contains(&object.key)),
            here: self.can_tier,
            published,
        }
    }

    /// Whether the cluster `read_as` of the peer `origin` gave the ids of
    /// `key` to another topic of any mode, as this view read it. Within one
    /// cluster the other topic is newer: the object of an older one is what
    /// the store kept of it. A `succeeded` key came from another cluster,
    /// whose revisions say nothing of the order.
    fn reuses_ids(&self, origin: &str, key: &TopicKey, read_as: u128, succeeded: bool) -> bool {
        if self.stale || self.cluster_uid != Some(read_as) {
            return false;
        }
        if self.reused.contains(key) {
            return true;
        }
        let lowest = TopicKey {
            created_revision: if succeeded { 0 } else { key.created_revision },
            ..*key
        };
        let highest = TopicKey {
            created_revision: u64::MAX,
            ..*key
        };
        self.objects.range(lowest..=highest).any(|(found, seen)| {
            found != key
                && seen.object.as_ref().is_some_and(|object| {
                    object.is_live() && object.origin == origin && object.cluster_uid == read_as
                })
        })
    }

    /// The live object of `key` in this view of a store, of `origin` and
    /// `cluster_uid`.
    fn published_object(
        &self,
        key: &TopicKey,
        origin: &str,
        cluster_uid: u128,
    ) -> Option<&TopicObject> {
        (!self.share.is_link() && !self.stale)
            .then(|| self.objects.get(key)?.object.as_ref())
            .flatten()
            .filter(|found| {
                found.is_live() && found.origin == origin && found.cluster_uid == cluster_uid
            })
    }

    /// Whether this view of a store read a live object of the incarnation
    /// of `object`, of its origin and cluster.
    fn publishes(&self, object: &TopicObject) -> bool {
        self.published_object(&object.key, &object.origin, object.cluster_uid)
            .is_some()
    }

    /// Whether this view read the tombstone of `key`.
    fn holds_tombstone(&self, key: &TopicKey) -> bool {
        self.objects
            .get(key)
            .and_then(|seen| seen.object.as_ref())
            .is_some_and(|object| !object.is_live())
    }
}

/// Whether `shadow` is a copy of a `geo_link` topic that this cluster never
/// saw in the peer's store.
const fn is_unpublished_copy(shadow: &ShadowTopic) -> bool {
    shadow.is_linked() && !shadow.published
}

/// Whether the cluster `successor`, which recovered the peer `origin`, may
/// lack the topic `key` because the store it recovered from never held it. A
/// topic that tiers is no exception: the peer can lose its disks after it
/// turned tiering on and before its store held the object. Only a tombstone,
/// or another topic under the ids in either view of the peer, says that the
/// topic is gone for good.
fn may_lack_from_recovery(
    origin: &str,
    key: &TopicKey,
    successor: u128,
    (view, sibling): (&PeerView, Option<&PeerView>),
) -> bool {
    ![Some(view), sibling]
        .into_iter()
        .flatten()
        .any(|seen| seen.holds_tombstone(key) || seen.reuses_ids(origin, key, successor, true))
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

/// Whether the peer holds no live topic of its stream `stream_id`, as far as
/// `view` plans. The other view of the peer may hold one that it has not
/// adopted yet.
fn lacks_stream((view, sibling): (&PeerView, Option<&PeerView>), stream_id: u64) -> bool {
    view.complete
        && !holds_live_stream(view, stream_id)
        && (!view.share.is_paired()
            || sibling
                .is_some_and(|sibling| sibling.complete && !holds_live_stream(sibling, stream_id)))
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

/// The move of the shadow streams of `origin` to the cluster that its link
/// reaches, when that cluster names the one they came from its
/// predecessor: it took back that cluster's store in an origin recovery,
/// and goes on with the logs the shadows follow.
///
/// Of a peer whose store the node reads, `store` is the view of that store,
/// and the move waits until it names the successor too: its identity checks
/// accept a successor only through the recovery record under the peer's
/// root, which a cluster recovered from a copy of the store cannot write.
/// The move also waits for the operator to name the successor where
/// [`accepts_successor`] asks for it, which a node that restarted needs as
/// well: its link takes the first cluster it reaches.
///
/// A shadow topic whose incarnation the successor lists under another name
/// is detached at `now` first, see [`detach_reused`].
fn follow_successor(
    inner: &StreamsInner,
    origin: &str,
    (view, store): (&PeerView, Option<&PeerView>),
    now: u64,
    reports: &mut Vec<Report>,
) -> Option<ShadowTopicRequest> {
    let Share::Linked { with_store } = view.share else {
        return None;
    };
    if view.stale {
        return None;
    }
    let successor = view.cluster_uid?;
    if with_store && store.and_then(|store| store.cluster_uid) != Some(successor) {
        return None;
    }
    let predecessor = inner
        .recorded_cluster_uids(origin)
        .into_iter()
        .find(|recorded| *recorded != successor && view.predecessors.contains(recorded))?;
    if !accepts_successor(view.accepted_successor, with_store, successor) {
        reports.push(Report::UnacceptedSuccessor {
            origin: origin.to_owned(),
            predecessor,
            successor,
        });
        return None;
    }
    if let Some(detach) = detach_reused(inner, origin, predecessor, view, now) {
        return Some(detach);
    }
    Some(ShadowTopicRequest::FollowSuccessor {
        source: ShadowStream {
            origin: origin.to_owned(),
            cluster_uid: predecessor,
            stream_id: 0,
        },
        successor,
        restored_revision: view.restored_revision,
    })
}

/// The detach at `now` of a live linked shadow topic of `predecessor` whose
/// incarnation the link's `view` lists under another topic name. The
/// successor reused its ids and revision for another topic, whose log the
/// shadow must not take over once it follows the successor. Geo topics
/// cannot be renamed, so the same incarnation keeps its name.
fn detach_reused(
    inner: &StreamsInner,
    origin: &str,
    predecessor: u128,
    view: &PeerView,
    now: u64,
) -> Option<ShadowTopicRequest> {
    let streams = shadow_streams_of(inner, origin).filter_map(|(stream_id, stream)| {
        let source = stream.shadow.as_ref()?;
        (source.cluster_uid == predecessor).then_some((stream_id, stream, source))
    });
    for (stream_id, stream, source) in streams {
        for (topic_id, topic) in &stream.topics {
            let Some(shadow) = topic
                .shadow
                .filter(|shadow| shadow.is_linked() && shadow.deleted_at.is_none())
            else {
                continue;
            };
            let key = TopicKey {
                stream_id: source.stream_id,
                topic_id: topic_id as u64,
                created_revision: shadow.created_revision,
            };
            let listed = view.objects.get(&key).and_then(|seen| seen.object.as_ref());
            let reused = view.other_mode.contains(&(key.stream_id, key.topic_id))
                || listed.is_some_and(|object| *object.topic_name != *topic.name);
            if !reused {
                continue;
            }
            return Some(ShadowTopicRequest::DetachTopic {
                target: ShadowTopicTarget {
                    stream_id: u32::try_from(stream_id).ok()?,
                    source: source.clone(),
                    topic_id: u32::try_from(topic_id).ok()?,
                    created_revision: shadow.created_revision,
                },
                deleted_at: now,
            });
        }
    }
    None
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
    monotonic_now: u64,
    tombstone_grace: u64,
    change: &mut TopicChange,
) -> Option<ShadowTopicRequest> {
    let read_lineage = Lineage::of(inner, origin, view, sibling);
    for (stream_id, stream) in shadow_streams_of(inner, origin) {
        let source = stream.shadow.as_ref()?;
        let followed = read_lineage.filter(|lineage| lineage.follows(source.cluster_uid));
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
                if detached_should_remove(
                    origin,
                    source,
                    topic_id,
                    &shadow,
                    deleted_at,
                    (view, sibling),
                    followed,
                    (now, monotonic_now, tombstone_grace),
                ) {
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
            // A cluster that recovered the peer did not prove the topic yet.
            let succeeded = shadow.is_linked()
                && (shadow.is_unproven() || source.cluster_uid != lineage.read_as);
            let may_lack =
                succeeded && may_lack_from_recovery(origin, &key, lineage.read_as, (view, sibling));
            if view.share.is_link() {
                let linked = LinkedShadow {
                    topic,
                    key,
                    unproven: shadow.is_unproven(),
                    not_restored: shadow.not_restored,
                    may_lack,
                    read_as: lineage.read_as,
                    proven: ProvenTopic {
                        stream_id: u32::try_from(stream_id).unwrap_or(u32::MAX),
                        topic_id: u32::try_from(topic_id).unwrap_or(u32::MAX),
                        created_revision: shadow.created_revision,
                    },
                };
                if let Some(proposal) = linked.retire(origin, (view, sibling), now, change, target)
                {
                    return Some(proposal);
                }
                continue;
            }
            if let Some(proposal) = retire_store_topic(
                origin,
                topic,
                &shadow,
                &key,
                lineage.read_as,
                succeeded,
                may_lack,
                (view, sibling),
                monotonic_now,
                change,
                target,
            ) {
                return Some(proposal);
            }
        }
        if follows && stream.topics.is_empty() && lacks_stream((view, sibling), source.stream_id) {
            return Some(ShadowTopicRequest::RemoveStream {
                stream_id: u32::try_from(stream_id).unwrap_or(u32::MAX),
                source: source.clone(),
            });
        }
    }
    None
}

/// Retire or update one attached, store-backed shadow topic against `view`.
#[expect(
    clippy::too_many_arguments,
    reason = "shares the local retirement context for attached store-backed shadow topics"
)]
fn retire_store_topic(
    origin: &str,
    topic: &Topic,
    shadow: &ShadowTopic,
    key: &TopicKey,
    read_as: u128,
    succeeded: bool,
    may_lack: bool,
    (view, sibling): (&PeerView, Option<&PeerView>),
    monotonic_now: u64,
    change: &mut TopicChange,
    target: impl Fn() -> ShadowTopicTarget,
) -> Option<ShadowTopicRequest> {
    match view.objects.get(key) {
        Some(seen) => match seen.object.as_ref() {
            Some(TopicObject {
                state: TopicState::Tombstone { deleted_at },
                ..
            }) if view.tombstone_since.get(key).is_some_and(|since| {
                seen.read_at.saturating_sub(*since) >= micros(TOMBSTONE_CONFIRM)
            }) =>
            {
                Some(ShadowTopicRequest::DetachTopic {
                    target: target(),
                    deleted_at: *deleted_at,
                })
            }
            Some(TopicObject {
                state: TopicState::Tombstone { .. },
                ..
            })
            | None => None,
            Some(object) => {
                change.note(
                    origin,
                    read_as,
                    topic,
                    (object, view.tiering(object, sibling)),
                    target,
                );
                None
            }
        },
        None if absence_confirmed(
            origin,
            view,
            shadow,
            key,
            read_as,
            succeeded,
            may_lack,
            monotonic_now,
        ) =>
        {
            Some(ShadowTopicRequest::RemoveTopic { target: target() })
        }
        None => None,
    }
}

/// Whether a detached shadow topic should be removed now: either the peer's
/// own tombstone grace passed, or the origin purged the topic's object and its
/// absence has been confirmed for [`ABSENCE_CONFIRM`].
#[expect(
    clippy::too_many_arguments,
    reason = "shares the local retirement context for detached shadow topics"
)]
fn detached_should_remove(
    origin: &str,
    source: &ShadowStream,
    topic_id: usize,
    shadow: &ShadowTopic,
    deleted_at: u64,
    (view, sibling): (&PeerView, Option<&PeerView>),
    followed: Option<Lineage>,
    (now, monotonic_now, tombstone_grace): (u64, u64, u64),
) -> bool {
    if now >= deleted_at.saturating_add(tombstone_grace) {
        return true;
    }
    if view.share.is_link() {
        return false;
    }
    let Some(lineage) = followed else {
        return false;
    };
    let key = TopicKey {
        stream_id: source.stream_id,
        topic_id: topic_id as u64,
        created_revision: shadow.created_revision,
    };
    let succeeded =
        shadow.is_linked() && (shadow.is_unproven() || source.cluster_uid != lineage.read_as);
    let may_lack =
        succeeded && may_lack_from_recovery(origin, &key, lineage.read_as, (view, sibling));
    absence_confirmed(
        origin,
        view,
        shadow,
        &key,
        lineage.read_as,
        succeeded,
        may_lack,
        monotonic_now,
    )
}

/// Whether a peer's store has confirmed `key` gone for at least
/// [`ABSENCE_CONFIRM`], so its shadow topic can be removed.
#[expect(
    clippy::too_many_arguments,
    reason = "shares the local retirement context between live and detached shadow topics"
)]
fn absence_confirmed(
    origin: &str,
    view: &PeerView,
    shadow: &ShadowTopic,
    key: &TopicKey,
    read_as: u128,
    succeeded: bool,
    may_lack: bool,
    now: u64,
) -> bool {
    view.complete
        && !view.objects.contains_key(key)
        && !may_lack
        && (succeeded
            || !is_unpublished_copy(shadow)
            || view.reuses_ids(origin, key, read_as, false))
        && view
            .missing_since
            .get(key)
            .is_some_and(|since| now >= since.saturating_add(micros(ABSENCE_CONFIRM)))
}

/// A linked shadow topic that its peer's link plans.
struct LinkedShadow<'a> {
    topic: &'a Topic,
    key: TopicKey,
    /// See [`ShadowTopic::proven_from`].
    unproven: bool,
    /// See [`ShadowTopic::not_restored`].
    not_restored: bool,
    /// See [`may_lack_from_recovery`].
    may_lack: bool,
    /// The cluster that the link reads the peer as.
    read_as: u128,
    /// The shadow topic as a proof names it.
    proven: ProvenTopic,
}

impl LinkedShadow<'_> {
    /// The detach of the shadow topic once the peer does not hold its topic
    /// any more. It notes in `change` the proof of an unproven topic, or
    /// else what [`TopicChange::note`] does.
    fn retire(
        &self,
        origin: &str,
        (view, store): (&PeerView, Option<&PeerView>),
        now: u64,
        change: &mut TopicChange,
        target: impl Fn() -> ShadowTopicTarget,
    ) -> Option<ShadowTopicRequest> {
        let detach = |deleted_at| ShadowTopicRequest::DetachTopic {
            target: target(),
            deleted_at,
        };
        if let Some(deleted_at) = view.missing_since.get(&self.key) {
            if !self.may_lack {
                return Some(detach(*deleted_at));
            }
            if !view.not_recovered.contains(&self.key) {
                change.reports.push(Report::NotRecovered {
                    origin: origin.to_owned(),
                    key: self.key,
                });
            }
            return None;
        }
        let object = view
            .objects
            .get(&self.key)
            .and_then(|seen| seen.object.as_ref())
            .or_else(|| {
                (!self.unproven)
                    .then(|| {
                        store.and_then(|store| {
                            store.published_object(&self.key, origin, self.read_as)
                        })
                    })
                    .flatten()
            })?;
        if !self.unproven {
            let tiering = view.tiering(object, store);
            change.note(origin, self.read_as, self.topic, (object, tiering), target);
            return None;
        }
        if self.not_restored {
            // Created since the recovery, under the key of a topic that the
            // recovery did not restore.
            return Some(detach(now));
        }
        change.prove((origin, self.read_as), self.proven);
        None
    }
}

/// A stream create or rename, or a topic adoption, that committed metadata
/// lacks for `origin`.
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
    let streams = live_objects(origin, cluster_uid, view, reports);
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
            let tiering = view.tiering(object, sibling);
            return Some(ShadowTopicRequest::AdoptTopic {
                target: ShadowTopicTarget {
                    stream_id: u32::try_from(stream_id).ok()?,
                    source,
                    topic_id: u32::try_from(topic_id).ok()?,
                    created_revision: object.key.created_revision,
                },
                create: Box::new(adoption(stream_id, object, tiering)?),
                retention: retention_of(object),
                geo_mode: geo_mode_of(object.geo_mode),
                origin_tiers: tiering.in_peer,
                published: tiering.published,
            });
        }
    }
    None
}

/// The mode of a shadow topic whose peer publishes `geo_mode`.
const fn geo_mode_of(geo_mode: TopicGeoMode) -> GeoMode {
    match geo_mode {
        TopicGeoMode::Geo => GeoMode::Geo,
        TopicGeoMode::GeoTiered => GeoMode::GeoTiered,
        TopicGeoMode::GeoLink => GeoMode::GeoLink,
    }
}

/// The live objects of each stream of the peer `origin` that the pass read,
/// by peer stream id. A live object of another origin or cluster than
/// `cluster_uid` is reported, and left out.
fn live_objects<'a>(
    origin: &str,
    cluster_uid: u128,
    view: &'a PeerView,
    reports: &mut Vec<Report>,
) -> BTreeMap<u64, Vec<&'a TopicObject>> {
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
    streams
}

/// The create of the shadow topic of `object`, without the partition
/// assignments that the metadata primary fills in. It holds at most
/// [`MAX_PARTITIONS_PER_REQUEST`] partitions, as [`growth`] adds, and the
/// growths that follow add the rest. The metadata stores the
/// durability that the origin's `geo_mode` fixes when it applies the create.
fn adoption(
    stream_id: usize,
    object: &TopicObject,
    tiering: Tiering,
) -> Option<CreateTopicWithAssignmentsRequest> {
    let options = TopicCreateOptions {
        compression_algorithm: Some(match object.compression {
            TopicCompression::None => CompressionAlgorithm::None,
            TopicCompression::Gzip => CompressionAlgorithm::Gzip,
        }),
        read_cache: TopicReadCache {
            size: object.read_cache_size.map(IggyByteSize::from),
            read_ahead: object.read_ahead.map(IggyByteSize::from),
        },
        // Named either way: metadata takes an adoption that names no choice
        // for one of the time when every `geo_link` topic tiered.
        tiered_storage: (object.geo_mode == TopicGeoMode::GeoLink)
            .then_some(tiering.in_peer && tiering.here),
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
        initial_segments_count: 0,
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
        ShadowTopicRequest::StartTiering {
            target, here: true, ..
        } => format!(
            "start tiering topic {} of stream {}",
            target.topic_id, target.stream_id
        ),
        ShadowTopicRequest::StartTiering {
            target,
            here: false,
            ..
        } => format!(
            "record that topic {} of stream {} tiers in the peer",
            target.topic_id, target.stream_id
        ),
        ShadowTopicRequest::ProveTopics { source, topics } => format!(
            "follow {} topics of {}, which the recovered peer restored",
            topics.len(),
            source.origin
        ),
        ShadowTopicRequest::FinishRecovery { source } => format!(
            "finish the recovery from cluster {:032x} of {}",
            source.cluster_uid, source.origin
        ),
        ShadowTopicRequest::SetGeoMode { target, geo_mode } => format!(
            "set geo_mode {geo_mode} of topic {} of stream {}",
            target.topic_id, target.stream_id
        ),
        ShadowTopicRequest::FollowSuccessor {
            source, successor, ..
        } => format!(
            "follow cluster {successor:032x}, the successor of cluster {:032x}, in the shadow \
             streams of {}",
            source.cluster_uid, source.origin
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
#[expect(
    clippy::shadow_unrelated,
    reason = "test code reuses names or discards results it does not assert on"
)]
mod tests;
