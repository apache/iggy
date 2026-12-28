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

//! The consumer positions of the geo and shadow partitions here, which
//! travel between datacenters through the buckets.
//!
//! They are those of consumer groups, of the external offsets of consumer
//! groups and of plain consumers.
//!
//! Each partition keeps its consumers' positions in a state machine, see
//! [`partitions::geo_positions`]. This module moves them:
//!
//! - **Fold and publish.** Shard 0 starts a round every publish interval: it
//!   asks every shard for the positions of the partitions whose primary is
//!   here. Before it answers, a shard has those primaries fold what their
//!   consumers committed, see [`IggyPartition::geo_notes`]. Shard 0 then stores
//!   one object per log in the node's store, [`PositionsObject`], when the
//!   positions of a partition it leads changed since the last one it stored.
//!   The backups commit the same positions after their primary, so only the
//!   primary publishes them, as only the primary uploads the messages.
//!   Between those rounds, shard 0 runs rounds of the topics whose consumers
//!   stored offsets themselves, whose replies wait for them, see
//!   [`crate::geo_commits`].
//! - **Adopt.** Shard 0 lists the positions that each geo peer publishes and
//!   hands every shard those of the partitions it owns, see
//!   [`PeerPositions`]. The primaries here commit the ones that win over
//!   their own, see [`IggyPartition::geo_adoptions`].
//! - **Resume.** After the node starts, the polls of geo and shadow
//!   partitions, and the reads of external offsets there, wait until the
//!   whole positions of every peer that did not retire left the partition
//!   nothing to adopt, or until a timeout. A consumer whose
//!   position a peer published before it was bound here waits until the
//!   position is bound to it.
//!
//! The logs of `geo_link` topics go through the same rounds, adoptions and
//! wait, with the link as the carrier instead of the stores, see
//! [`crate::geo_link_positions`]. Their partitions wait for the peers this
//! node dials, the others for the peers whose store it reads.
//!
//! [`IggyPartition::geo_notes`]: partitions::IggyPartition::geo_notes
//! [`IggyPartition::geo_adoptions`]: partitions::IggyPartition::geo_adoptions

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use consensus::{MetadataHandle, PartitionsHandle};
use crossfire::RecvError;
use futures::future::join_all;
use iggy_binary_protocol::requests::consumer_offsets::{
    DeleteConsumerOffsetRequest, StoreConsumerOffsetRequest,
};
use iggy_binary_protocol::{
    GenericHeader, KIND_CONSUMER, KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP, Operation,
    PrepareHeader, RoutedRequestHeader, WireDecode, WireIdentifier,
};
use iggy_common::{ConsumerKind, IggyError, IggyTimestamp, calculate_32, is_link_group_name};
use iggy_object_store::{
    GeoLog, GeoPosition, PositionHolder, PositionValue, PositionsKey, PositionsObject, TierScope,
    TierScopeToken,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::{MessageBus, is_auto_commit_client};
use metadata::change_log::ChangeLog;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::{Stream, StreamsInner, Topic};
use partitions::geo_positions::{
    ADOPT_GEO_POSITIONS, GEO_POSITIONS_PER_KIND_MAX, GeoNote, GeoPeerView, GeoPositions,
    LocalGroup, NOTE_GEO_POSITIONS, encode_adoptions, encode_notes, offset_kind,
};
use partitions::state_machine::{CommandKind, MachineCommand};
use partitions::{IggyPartition, PollingConsumer, PositionsPut, StoredPositions, TopicObjects};
use server_common::Message;
use server_common::sharding::IggyNamespace;

use crate::geo_commits::{RoundPacing, RoundStart, TopicPace};
use crate::geo_link_positions::{
    LinkLog, LinkLogSnapshot, LinkPositions, holds_link_log, is_link_namespace, link_logs,
    without_link_holders,
};
use crate::peers::PeerStore;
use crate::shards_table::ShardsTable;
use crate::{
    ExternalGroupRead, IggyShard, LifecycleFrame, PartitionRead, RestorableMetadataStm, ShardFrame,
    TaggedSender, bus_timeout, channel,
};

/// How long a round may wait for the answers of the shards and the store
/// before the next one replaces it.
const ROUND_TIMEOUT: Duration = Duration::from_secs(10);

/// How long a shard waits for the reply of a command it proposed before it
/// proposes again for that partition.
const COMMAND_REPLY_TIMEOUT: Duration = Duration::from_secs(10);

/// What a node needs to carry the positions of its groups.
#[derive(Debug, Clone)]
pub struct GeoPositionSettings {
    /// This cluster's `[geo] origin`.
    pub origin: String,
    /// The origins of the peers whose positions this node reads.
    pub peers: Vec<String>,
    /// The time between two rounds of every log, the node's
    /// `[geo] positions_publish_interval`.
    pub publish_interval: Duration,
    /// The shortest time between two rounds of the topics whose groups
    /// stored offsets themselves, `None` when such stores are answered at
    /// their commit.
    pub offset_upload_interval: Option<Duration>,
    /// How long group polls wait for the peers' positions after a start.
    pub resume_timeout: Duration,
    /// The origins of the peers this node dials, whose positions of the
    /// logs of `geo_link` topics it reads over the link.
    pub link_peers: Vec<String>,
    /// What the node serves of the positions of the logs of `geo_link`
    /// topics, one for every shard of the node.
    pub link_positions: LinkPositions,
}

/// A log that a topic of this cluster holds: one of its own geo topics, or a
/// shadow topic of a peer's.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LocalLog {
    /// The log the topic holds, see [`topic_log`].
    pub log: GeoLog,
    /// The id of the topic's stream here.
    pub stream_id: usize,
    /// The id of the topic in its stream here.
    pub topic_id: usize,
    /// `(partition id, namespace, created revision)` of each partition here.
    pub partitions: Vec<(u32, IggyNamespace, u64)>,
}

/// The positions of one partition whose primary is on this node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionPositions {
    pub(crate) log: GeoLog,
    pub(crate) partition_id: u32,
    pub(crate) namespace: IggyNamespace,
    pub(crate) positions: BTreeMap<PositionHolder, GeoPosition>,
    pub(crate) forgotten: BTreeMap<PositionHolder, GeoPosition>,
}

/// A shard's answer to a round.
#[derive(Debug, Clone)]
pub struct GeoPositionsReport {
    pub(crate) round: u64,
    pub(crate) shard: u16,
    /// The partitions the shard leads.
    pub partitions: Vec<PartitionPositions>,
    /// The partitions of `geo` logs the shard follows whose refresh epoch
    /// changed since the last report, so a former leader refreshes stale
    /// resets or forgotten entries in its own bucket object.
    pub followed: Vec<PartitionPositions>,
    /// Whether the positions carry commits whose replies the shard holds
    /// until the store takes them.
    pub carries_held_commits: bool,
    /// The partitions of the logs of `geo_link` topics that the shard
    /// leads, whose positions go to [`LinkPositions`] instead of the store.
    pub linked: Vec<PartitionPositions>,
    /// The partitions of `geo_link` logs the shard follows whose refresh epoch
    /// changed since the last report.
    pub linked_followed: Vec<PartitionPositions>,
    /// Whether any geo or shadow partition hosted on this shard has a crowded
    /// position table.
    pub has_crowded: bool,
}

/// What the store took of a round.
#[derive(Debug)]
pub struct FinishedPositionsStore {
    pub(crate) round: u64,
    /// The keys it stored, with what each object holds.
    pub stored: Vec<(PositionsKey, StoredPositions)>,
    /// The keys whose put failed.
    pub failed: Vec<PositionsKey>,
    /// The keys of logs this cluster no longer holds, which it deleted.
    pub deleted: Vec<PositionsKey>,
}

pub use partitions::LogPositions;

/// What a round found of one log: the partitions this node leads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct LogRound {
    partitions: BTreeMap<u32, PartitionPositions>,
}

/// What a whole round found, by log.
#[derive(Debug, Clone, Default)]
struct RoundSummary {
    logs: BTreeMap<GeoLog, LogRound>,
    followed: BTreeMap<GeoLog, LogRound>,
}

/// The positions of the partitions that a shard leads or follows.
#[derive(Debug, Default)]
struct LedPositions {
    /// Of the logs of `geo` topics, which the node's store takes.
    stored: Vec<PartitionPositions>,
    /// Of the logs of `geo` topics this shard follows as a current backup.
    followed: Vec<PartitionPositions>,
    /// Of the logs of `geo_link` topics, which [`LinkPositions`] takes.
    linked: Vec<PartitionPositions>,
    /// Of the logs of `geo_link` topics this shard follows as a current backup.
    linked_followed: Vec<PartitionPositions>,
    /// Whether any geo or shadow partition inspected on this shard is crowded.
    has_crowded: bool,
}

/// Where a [`PeerPositions`] hand-out came from.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum PeerPositionsSource {
    /// From a remote peer's object store, covering every `geo` / `geo_tiered`
    /// log partition.
    #[default]
    PeerStore,
    /// Over a peer link, covering only the listed `geo_link` partitions.
    PeerLink,
    /// From this cluster's own object store, used to verify local objects
    /// before forgetting resets.
    OwnStore,
}

/// The positions that a geo peer publishes, for the partitions of one shard.
#[derive(Debug, Clone, Default)]
pub struct PeerPositions {
    /// The `[geo] origin` of the peer that published the positions.
    pub origin: String,
    /// `(namespace, created revision, positions)` of each partition, the
    /// highest of the peer's nodes for each holder.
    pub partitions: Vec<(IggyNamespace, u64, BTreeMap<PositionHolder, GeoPosition>)>,
    /// Per partition, the highest recently forgotten position of each holder
    /// published across the peer's nodes, used to confirm drops.
    pub forgotten: BTreeMap<IggyNamespace, BTreeMap<PositionHolder, GeoPosition>>,
    /// Per partition, the lowest position of each holder that the peer's
    /// nodes publish at several, see [`outdated`].
    pub outdated: BTreeMap<IggyNamespace, BTreeMap<PositionHolder, GeoPosition>>,
    /// The positions are all that the peer published. A partition ends its
    /// resume wait for the peer only on positions that are.
    pub complete: bool,
    /// Where these positions came from.
    pub source: PeerPositionsSource,
    /// The shard weighed these before and its adoptions ended since: it only
    /// looks whether they left anything to take.
    pub again: bool,
}

type SlotReservationMap = BTreeMap<(IggyNamespace, usize), BTreeMap<PositionHolder, usize>>;

/// Holds one geo position slot reservation for a new holder from before
/// partition admission until its held commit settles, preventing concurrent
/// readers from claiming the last slot and committing locally before getting
/// `TooManyConsumerOffsets`.
pub(crate) struct GeoSlotReservation {
    reservations: Arc<Mutex<SlotReservationMap>>,
    key: (IggyNamespace, usize),
    holder: PositionHolder,
}

impl Drop for GeoSlotReservation {
    fn drop(&mut self) {
        let Ok(mut reservations) = self.reservations.lock() else {
            return;
        };
        let Some(holders) = reservations.get_mut(&self.key) else {
            return;
        };
        if let Some(count) = holders.get_mut(&self.holder) {
            *count = count.saturating_sub(1);
            if *count == 0 {
                let _: Option<usize> = holders.remove(&self.holder);
            }
        }
        if holders.is_empty() {
            let _: Option<BTreeMap<PositionHolder, usize>> = reservations.remove(&self.key);
        }
    }
}

/// What a shard does with the positions of its partitions.
#[derive(Default)]
pub struct ShardGeoPositions {
    settings: RefCell<Option<Rc<GeoPositionSettings>>>,
    /// When group polls began to wait for the peers, on the bus clock.
    resume_from: Cell<u64>,
    /// When the group polls of every partition stop waiting for the peers,
    /// on the bus clock: after the node's timeout, or after the longest that
    /// a topic sets.
    resume_by: Cell<u64>,
    gate: RefCell<ResumeGate>,
    /// Partitions with a command in flight, which get no other until it ends.
    in_flight: Rc<RefCell<BTreeSet<IggyNamespace>>>,
    /// This shard's numbers for the commands it proposes.
    requests: Cell<u64>,
    /// What each peer published last for the partitions here whose table is
    /// crowded, by the peer's origin.
    crowded: RefCell<BTreeMap<IggyNamespace, BTreeMap<String, GeoPeerView>>>,
    /// What this cluster's own bucket objects published last for the
    /// partitions here whose table is crowded.
    own_crowded: RefCell<BTreeMap<IggyNamespace, GeoPeerView>>,
    /// Monotonic start time and timeout-logged flag for crowded partitions
    /// waiting on missing peer views before folding unknown holders.
    crowded_wait_since: RefCell<BTreeMap<IggyNamespace, (u64, bool)>>,
    /// Last `(followed_epoch, refresh_epoch)` reported per partition so
    /// followed partitions avoid cloning on forward-only offset advances.
    last_reported_followed: RefCell<BTreeMap<IggyNamespace, (u64, u64)>>,
    /// Whether any shard reported a crowded geo partition in the last full
    /// round (or any scoped round since).
    any_crowded: Cell<bool>,
    /// Per-holder slot reservations held across admission and folding so
    /// concurrent new readers cannot both claim the last geo slot.
    slot_reservations: Arc<Mutex<SlotReservationMap>>,
    /// The full kinds of each table that a warning named already.
    warned_full: RefCell<BTreeMap<IggyNamespace, Vec<ConsumerKind>>>,
    /// The rounds that shard 0 runs.
    publisher: RefCell<Publisher>,
}

/// What the group polls of the partitions here wait for after the node
/// started.
#[derive(Default)]
struct ResumeGate {
    /// The wait ended for every partition: its timeout passed.
    over: bool,
    /// Per partition, the peers whose positions left the partition, as their
    /// primary, nothing to take since the node started.
    weighed: BTreeMap<IggyNamespace, BTreeSet<String>>,
    /// The partitions whose wait ended: every peer weighed and the
    /// adoptions committed.
    resumed: BTreeSet<IggyNamespace>,
}

type FollowedUpdates = BTreeMap<GeoLog, BTreeMap<u32, PartitionPositions>>;

#[derive(Default)]
struct Publisher {
    rounds: u64,
    round: Option<Round>,
    /// When rounds start, on the bus's monotonic clock.
    pacing: RoundPacing,
    /// What the node's store holds of each log, as this node stored it.
    stored: BTreeMap<PositionsKey, StoredPositions>,
    /// The logs this node may have an object of, until it deletes it: those
    /// it stored and those a round found held, whose object an earlier run
    /// may have stored.
    seen: BTreeSet<GeoLog>,
    /// Bumped when `seed_own_positions` loads an object from before restart so
    /// shards report followed partitions once against it.
    followed_epoch: u64,
    /// Pending followed-partition updates awaiting a successful store put,
    /// retained across failed puts so refreshes retry automatically.
    pending_followed: FollowedUpdates,
    /// Cancels the store task in flight when dropped.
    scope: Option<TierScope>,
}

struct Round {
    id: u64,
    /// Wall-clock timestamp stamped onto published bucket objects.
    now: IggyTimestamp,
    /// Monotonic start timestamp used to detect a stuck round.
    started_at: u64,
    /// The topics the round covers, by stream and topic id, `None` for
    /// every log.
    scope: Option<Vec<(usize, usize)>>,
    /// The topics whose logs a round of every log does not store, see
    /// [`RoundStart::skipped`].
    skipped: BTreeSet<(usize, usize)>,
    reports: Vec<Option<GeoPositionsReport>>,
    /// The shards whose reports carry held commits, which learn what the
    /// store took.
    carrying: BTreeSet<u16>,
    /// What the shards reported, once all did and the store task runs.
    found: Option<RoundSummary>,
}

impl Round {
    fn take_positions(
        &mut self,
    ) -> (
        RoundSummary,
        Vec<PartitionPositions>,
        Vec<PartitionPositions>,
        bool,
    ) {
        let mut summary = RoundSummary::default();
        let mut linked = Vec::new();
        let mut linked_followed = Vec::new();
        let mut any_crowded = false;
        for report in self.reports.iter_mut().filter_map(Option::take) {
            any_crowded |= report.has_crowded;
            linked.extend(report.linked);
            linked_followed.extend(report.linked_followed);
            for partition in report.partitions {
                let _: Option<PartitionPositions> = summary
                    .logs
                    .entry(partition.log.clone())
                    .or_default()
                    .partitions
                    .insert(partition.partition_id, partition);
            }
            for partition in report.followed {
                let _: Option<PartitionPositions> = summary
                    .followed
                    .entry(partition.log.clone())
                    .or_default()
                    .partitions
                    .insert(partition.partition_id, partition);
            }
        }
        (summary, linked, linked_followed, any_crowded)
    }
}

/// Every log that a topic of this cluster holds, see [`topic_log`], with its
/// partitions.
#[must_use]
pub fn local_logs(inner: &StreamsInner, origin: &str) -> Vec<LocalLog> {
    let mut logs = Vec::new();
    for (stream_id, stream) in &inner.items {
        for (topic_id, topic) in &stream.topics {
            let Some(log) = topic_log(stream_id, stream, topic_id, topic, origin) else {
                continue;
            };
            let partitions = topic
                .partitions
                .iter()
                .filter_map(|partition| {
                    Some((
                        u32::try_from(partition.id).ok()?,
                        IggyNamespace::try_new(stream_id, topic_id, partition.id)?,
                        partition.created_revision,
                    ))
                })
                .collect();
            logs.push(LocalLog {
                log,
                stream_id,
                topic_id,
                partitions,
            });
        }
    }
    logs
}

/// The log that the topic `topic_id` of the stream `stream_id` holds, `None`
/// for a topic that holds none.
///
/// This node stores the positions of such a log and takes them from its
/// peers, and only the offset stores on one wait for a round, see
/// [`crate::geo_commits`].
///
/// A detached shadow topic takes no new data, and its origin deleted the
/// topic, so no group of another cluster resumes from its positions: it is
/// left out. So is a geo topic whose partitions came at different revisions,
/// which a geo topic never has.
///
/// A geo topic in the `geo_link` mode and a linked shadow topic hold none
/// either: their positions travel over the link between the clusters, not
/// through the stores, so an offset store on one never waits for a put.
#[must_use]
pub fn topic_log(
    stream_id: usize,
    stream: &Stream,
    topic_id: usize,
    topic: &Topic,
    origin: &str,
) -> Option<GeoLog> {
    let runtime = topic.resolved.runtime;
    if runtime.geo_link_origin || runtime.geo_link_shadow {
        return None;
    }
    match (&stream.shadow, &topic.shadow) {
        (Some(source), Some(shadow)) if !shadow.is_detached() => Some(GeoLog {
            origin: source.origin.clone(),
            stream_id: source.stream_id,
            topic_id: topic_id as u64,
            created_revision: shadow.created_revision,
        }),
        (None, None) if topic.is_geo() && !origin.is_empty() => {
            let first = topic.partitions.first()?;
            if topic
                .partitions
                .iter()
                .any(|partition| partition.created_revision != first.created_revision)
            {
                return None;
            }
            Some(GeoLog {
                origin: origin.to_owned(),
                stream_id: stream_id as u64,
                topic_id: topic_id as u64,
                created_revision: first.created_revision,
            })
        }
        _ => None,
    }
}

/// The log of the topic of the partition `namespace`, see [`topic_log`].
#[must_use]
pub fn partition_log(
    inner: &StreamsInner,
    namespace: IggyNamespace,
    origin: &str,
) -> Option<GeoLog> {
    let stream = inner.items.get(namespace.stream_id())?;
    let topic = stream.topics.get(namespace.topic_id())?;
    topic_log(
        namespace.stream_id(),
        stream,
        namespace.topic_id(),
        topic,
        origin,
    )
}

/// The consumer groups of `topic` whose ids fit a partition's offset key.
#[must_use]
pub fn topic_groups(topic: &Topic) -> Vec<LocalGroup> {
    topic
        .consumer_groups
        .iter()
        .filter_map(|(group_id, group)| {
            Some(LocalGroup {
                group_id: u32::try_from(*group_id).ok()?,
                name: group.name.to_string(),
                consuming: !group.members.is_empty(),
            })
        })
        .collect()
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus + 'static,
    T: ShardsTable,
    SB: SuperblockStore,
{
    /// Give this shard what it needs to carry its groups' positions, or
    /// `None` on a node without an origin. Starts the wait of group polls
    /// for the peers' positions.
    pub fn set_geo_positions(&self, settings: Option<GeoPositionSettings>) {
        let state = &self.geo_positions;
        if let Some(settings) = &settings {
            let now = self.bus.monotonic_micros();
            state.resume_from.set(now);
            state
                .resume_by
                .set(now.saturating_add(micros(settings.resume_timeout)));
            let mut gate = state.gate.borrow_mut();
            gate.over = settings.peers.is_empty() && settings.link_peers.is_empty();
            self.metrics.set_positions_resume_waiting(!gate.over);
        }
        *state.settings.borrow_mut() = settings.map(Rc::new);
    }

    /// The settings shared by this shard's geo position publishers and readers.
    #[must_use]
    pub fn geo_settings(&self) -> Option<Rc<GeoPositionSettings>> {
        self.geo_positions.settings.borrow().clone()
    }

    /// The longest wait of group polls for the peers' positions: `node`, or a
    /// longer one that a topic sets.
    fn longest_resume_timeout(&self, node: Duration) -> Duration
    where
        M: StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            inner
                .items
                .iter()
                .flat_map(|(_, stream)| stream.topics.iter())
                .filter_map(|(_, topic)| topic.resolved.geo_durations.positions_resume_timeout)
                .map(|timeout| timeout.get_duration())
                .fold(node, Duration::max)
        })
    }

    /// The paces that the topics of this node's logs set for their rounds.
    fn topic_paces(&self, origin: &str) -> BTreeMap<(usize, usize), TopicPace>
    where
        M: StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            local_logs(inner, origin)
                .into_iter()
                .filter_map(|local| {
                    let topic = inner
                        .items
                        .get(local.stream_id)?
                        .topics
                        .get(local.topic_id)?;
                    let pace = TopicPace::of(&topic.resolved.geo_durations)?;
                    Some(((local.stream_id, local.topic_id), pace))
                })
                .collect()
        })
    }

    /// Whether the group polls of the partition of `namespace` still wait
    /// for the peers' positions: until it weighed those of every peer as
    /// their primary and the adoptions they gave committed, or until the
    /// timeout after the node started. The timeout is the one that the
    /// partition's topic sets, or else the node's.
    #[must_use]
    pub fn geo_positions_resume_waiting(&self, namespace: IggyNamespace) -> bool
    where
        M: StreamsFrontend,
    {
        let Some(settings) = self.geo_settings() else {
            return false;
        };
        let mut gate = self.geo_positions.gate.borrow_mut();
        if gate.over || gate.resumed.contains(&namespace) {
            return false;
        }
        let now = self.bus.monotonic_micros();
        let from = self.geo_positions.resume_from.get();
        if now >= self.geo_positions.resume_by.get() {
            let longest = self.longest_resume_timeout(settings.resume_timeout);
            let resume_by = from.saturating_add(micros(longest));
            if now >= resume_by {
                gate.over = true;
                gate.weighed.clear();
                gate.resumed.clear();
                self.metrics.set_positions_resume_waiting(false);
                tracing::info!(
                    shard = self.id,
                    "the wait of group polls for the geo peers' positions timed out"
                );
                return false;
            }
            // Only the topics that set a longer timeout wait on.
            self.geo_positions.resume_by.set(resume_by);
        }
        let timeout = self
            .geo_durations(namespace)
            .positions_resume_timeout
            .map_or(settings.resume_timeout, |timeout| timeout.get_duration());
        if now >= from.saturating_add(micros(timeout)) {
            let _: Option<BTreeSet<String>> = gate.weighed.remove(&namespace);
            let _: bool = gate.resumed.insert(namespace);
            return false;
        }
        let weighed = gate.weighed.get(&namespace);
        let weighed_all = self
            .publishing_peers(&settings, namespace)
            .all(|peer| weighed.is_some_and(|weighed| weighed.contains(peer)));
        if weighed_all && !self.geo_positions.in_flight.borrow().contains(&namespace) {
            let _: Option<BTreeSet<String>> = gate.weighed.remove(&namespace);
            let _: bool = gate.resumed.insert(namespace);
            return false;
        }
        true
    }

    /// The peers whose positions reach the partition of `namespace`. No
    /// position of a retired peer comes again, so it is not among them.
    fn publishing_peers<'a>(
        &self,
        settings: &'a GeoPositionSettings,
        namespace: IggyNamespace,
    ) -> impl Iterator<Item = &'a String>
    where
        M: StreamsFrontend,
    {
        let (peers, retired): (&[String], BTreeSet<String>) = if self.is_link_namespace(namespace) {
            (&settings.link_peers, self.retired_origins())
        } else {
            let peer_stores = self.peer_stores();
            let retired = settings
                .peers
                .iter()
                .filter(|peer| peer_stores.get(peer).is_some_and(PeerStore::retired))
                .cloned()
                .collect();
            (&settings.peers, retired)
        };
        peers.iter().filter(move |peer| !retired.contains(*peer))
    }

    /// The commands that the primary of the partition of `namespace` owes its
    /// table: the folds of `groups` and of its other readers, and what makes
    /// room in a crowded one.
    fn geo_table_commands(
        &self,
        settings: &GeoPositionSettings,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
        groups: &[LocalGroup],
    ) -> Vec<GeoCommands>
    where
        M: StreamsFrontend,
    {
        let mut notes = partition.geo_notes(groups);
        let mut commands = Vec::new();
        if partition.geo_positions_crowded() {
            let crowded = self.geo_positions.crowded.borrow();
            let views = crowded.get(&namespace);
            let complete_peers: Option<Vec<&GeoPeerView>> = self
                .publishing_peers(settings, namespace)
                .map(|peer| views.and_then(|views| views.get(peer)))
                .collect();
            if let Some(peers) = complete_peers {
                let _: Option<(u64, bool)> = self
                    .geo_positions
                    .crowded_wait_since
                    .borrow_mut()
                    .remove(&namespace);
                let returns = partition.geo_returns(&mut notes, &peers);
                drop(crowded);
                let mut forgets = self.geo_forgets(settings, namespace, partition);
                // A holder whose local reader is about to bind to its entry keeps
                // the entry's reset, so it must not be dropped ahead of the fold.
                forgets.retain(|(holder, _)| !notes.iter().any(|(noted, _)| noted == holder));
                if !forgets.is_empty() {
                    commands.push((NOTE_GEO_POSITIONS, encode_notes(&forgets)));
                }
                if !returns.is_empty() {
                    commands.push((ADOPT_GEO_POSITIONS, encode_adoptions(&returns)));
                }
            } else {
                drop(crowded);
                // After promotion or restart, wait up to `positions_resume_timeout`
                // for complete peer views before folding an unknown holder into a
                // crowded kind so a late peer reset cannot erase a newly
                // acknowledged offset without stalling new consumers forever.
                if let Some(positions) = partition.geo_positions() {
                    let crowded_kinds = positions.crowded_kinds();
                    let has_unknown_crowded = notes.iter().any(|(holder, _)| {
                        positions.get(holder).is_none()
                            && crowded_kinds.contains(&offset_kind(holder))
                    });
                    if has_unknown_crowded {
                        let now = self.bus.monotonic_micros();
                        let timeout = self
                            .geo_durations(namespace)
                            .positions_resume_timeout
                            .map_or(settings.resume_timeout, |timeout| timeout.get_duration());
                        let mut wait_since = self.geo_positions.crowded_wait_since.borrow_mut();
                        let (since, timed_out) =
                            wait_since.entry(namespace).or_insert((now, false));
                        if now.saturating_sub(*since) < micros(timeout) {
                            notes.retain(|(holder, _)| {
                                positions.get(holder).is_some()
                                    || !crowded_kinds.contains(&offset_kind(holder))
                            });
                        } else if !*timed_out {
                            *timed_out = true;
                            drop(wait_since);
                            self.metrics.record_positions_crowded_wait_timeout();
                            tracing::warn!(
                                shard = self.id,
                                stream_id = namespace.stream_id(),
                                topic_id = namespace.topic_id(),
                                partition_id = namespace.partition_id(),
                                "crowded geo partition stopped waiting for missing peer views \
                                 after positions_resume_timeout and folded unknown holders"
                            );
                        }
                    }
                }
            }
        } else {
            let _: Option<(u64, bool)> = self
                .geo_positions
                .crowded_wait_since
                .borrow_mut()
                .remove(&namespace);
        }
        if !notes.is_empty() {
            commands.push((NOTE_GEO_POSITIONS, encode_notes(&notes)));
        }
        commands
    }

    /// The entries that the crowded table of a partition drops, none while a
    /// peer that can still publish, or an object in this cluster's own bucket,
    /// has not confirmed them.
    fn geo_forgets(
        &self,
        settings: &GeoPositionSettings,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) -> Vec<(PositionHolder, GeoNote)>
    where
        M: StreamsFrontend,
    {
        let crowded = self.geo_positions.crowded.borrow();
        let own_crowded = self.geo_positions.own_crowded.borrow();
        let views = crowded.get(&namespace);
        let Some(mut peers) = self
            .publishing_peers(settings, namespace)
            .map(|peer| views.and_then(|views| views.get(peer)))
            .collect::<Option<Vec<_>>>()
        else {
            return Vec::new();
        };
        if !self.is_link_namespace(namespace) && self.topic_objects().is_some() {
            let Some(own) = own_crowded.get(&namespace) else {
                return Vec::new();
            };
            peers.push(own);
        }
        partition.geo_forgets(&peers)
    }

    /// Drop cached peer views, warning state, resume gate entries, and slot
    /// reservations for a removed partition.
    pub(crate) fn forget_geo_positions_partition(&self, namespace: IggyNamespace) {
        let _: Option<BTreeMap<String, GeoPeerView>> =
            self.geo_positions.crowded.borrow_mut().remove(&namespace);
        let _: Option<GeoPeerView> = self
            .geo_positions
            .own_crowded
            .borrow_mut()
            .remove(&namespace);
        let _: Option<(u64, bool)> = self
            .geo_positions
            .crowded_wait_since
            .borrow_mut()
            .remove(&namespace);
        let _: Option<(u64, u64)> = self
            .geo_positions
            .last_reported_followed
            .borrow_mut()
            .remove(&namespace);
        let _: Option<Vec<ConsumerKind>> = self
            .geo_positions
            .warned_full
            .borrow_mut()
            .remove(&namespace);
        let mut gate = self.geo_positions.gate.borrow_mut();
        let _: Option<BTreeSet<String>> = gate.weighed.remove(&namespace);
        let _: bool = gate.resumed.remove(&namespace);
        drop(gate);
        if let Ok(mut reservations) = self.geo_positions.slot_reservations.lock() {
            for kind in ConsumerKind::ALL {
                let _: Option<BTreeMap<PositionHolder, usize>> =
                    reservations.remove(&(namespace, kind.index()));
            }
        }
    }

    /// Whether any shard on this node reported a crowded geo position table.
    #[must_use]
    pub const fn any_geo_partition_crowded(&self) -> bool {
        self.geo_positions.any_crowded.get()
    }

    /// Seed `publisher.stored` on shard 0 with this node's own objects found
    /// in the bucket after a restart, so a former leader refreshes stale
    /// partitions it now follows.
    pub fn seed_own_positions<'a>(
        &self,
        objects: impl Iterator<Item = (&'a str, &'a PositionsObject)>,
    ) {
        if self.id != 0 {
            return;
        }
        let replica = self.partition_consensus.self_replica_id;
        let mut publisher = self.geo_positions.publisher.borrow_mut();
        let mut seeded_any = false;
        for (etag, object) in objects {
            if object.key.replica != replica || publisher.stored.contains_key(&object.key) {
                continue;
            }
            seeded_any = true;
            let _: bool = publisher.seen.insert(object.key.log.clone());
            let _: Option<StoredPositions> = publisher.stored.insert(
                object.key.clone(),
                StoredPositions {
                    etag: (!etag.is_empty()).then(|| etag.to_owned()),
                    partitions: object.partitions.clone(),
                    forgotten: object.forgotten.clone(),
                },
            );
        }
        if seeded_any {
            publisher.followed_epoch = publisher.followed_epoch.saturating_add(1);
        }
    }

    /// Reserve one slot in the partition's geo position table for a new holder
    /// before admitting its `StoreConsumerOffset`, so two concurrent readers
    /// cannot both claim the last slot and commit locally before getting
    /// `TooManyConsumerOffsets`.
    ///
    /// # Errors
    /// [`IggyError::TooManyConsumerOffsets`] when no slot is free or
    /// forgettable for `kind` after counting committed, unfolded durable, and
    /// already-reserved new holders.
    pub(crate) fn reserve_geo_position_slot(
        &self,
        namespace: IggyNamespace,
        kind: ConsumerKind,
        id: u32,
    ) -> Result<Option<GeoSlotReservation>, IggyError>
    where
        M: StreamsFrontend,
    {
        let Some(settings) = self.geo_settings() else {
            return Ok(None);
        };
        let partitions = self.plane.partitions();
        let Some(partition) = partitions
            .get_by_ns(&namespace)
            .filter(|partition| partition.state_machines_current())
        else {
            return Ok(None);
        };
        let Some(positions) = partition.geo_positions() else {
            return Ok(None);
        };
        if positions.bound_to(kind, id).is_some() {
            return Ok(None);
        }
        let Some(holder) = self.local_holder(namespace, kind, id) else {
            return Ok(None);
        };
        if positions.get(&holder).is_some() {
            return Ok(None);
        }
        #[expect(
            clippy::expect_used,
            reason = "lock poisoning is fatal; only in-memory map updates run under this lock"
        )]
        let mut reservations = self
            .geo_positions
            .slot_reservations
            .lock()
            .expect("geo slot reservations lock poisoned");
        let key = (namespace, kind.index());
        if let Some(count) = reservations
            .get_mut(&key)
            .and_then(|holders| holders.get_mut(&holder))
        {
            *count += 1;
            return Ok(Some(GeoSlotReservation {
                reservations: Arc::clone(&self.geo_positions.slot_reservations),
                key,
                holder,
            }));
        }
        let has_room = self.has_geo_slot_room(
            &settings,
            namespace,
            kind,
            partition,
            positions,
            reservations.get(&key),
        );
        if !has_room {
            drop(reservations);
            return Err(IggyError::TooManyConsumerOffsets);
        }
        let _: Option<usize> = reservations
            .entry(key)
            .or_default()
            .insert(holder.clone(), 1);
        drop(reservations);
        Ok(Some(GeoSlotReservation {
            reservations: Arc::clone(&self.geo_positions.slot_reservations),
            key,
            holder,
        }))
    }

    fn has_geo_slot_room(
        &self,
        settings: &GeoPositionSettings,
        namespace: IggyNamespace,
        kind: ConsumerKind,
        partition: &IggyPartition<B, SB>,
        positions: &GeoPositions,
        reserved_holders: Option<&BTreeMap<PositionHolder, usize>>,
    ) -> bool
    where
        M: StreamsFrontend,
    {
        let committed = positions.count(kind);
        let reserved_new = reserved_holders.map_or(0, |holders| {
            holders
                .keys()
                .filter(|reserved| positions.get(reserved).is_none())
                .count()
        });
        let durable_count = partition.durable_consumer_offset_count(kind);
        let in_flight_new = partition
            .geo_adoptions_in_flight()
            .into_iter()
            .filter(|adopting| {
                offset_kind(adopting) == kind
                    && positions.get(adopting).is_none()
                    && reserved_holders.is_none_or(|holders| !holders.contains_key(adopting))
            })
            .count();
        if committed
            .saturating_add(reserved_new)
            .saturating_add(in_flight_new)
            .saturating_add(durable_count)
            < GEO_POSITIONS_PER_KIND_MAX
        {
            return true;
        }
        let unfolded_durable =
            self.count_unfolded_durable(namespace, kind, partition, positions, reserved_holders);
        let forgettable = self
            .geo_forgets(settings, namespace, partition)
            .into_iter()
            .filter(|(forgotten, _)| offset_kind(forgotten) == kind)
            .count();
        committed
            .saturating_add(reserved_new)
            .saturating_add(in_flight_new)
            .saturating_add(unfolded_durable)
            < GEO_POSITIONS_PER_KIND_MAX.saturating_add(forgettable)
    }

    fn count_unfolded_durable(
        &self,
        namespace: IggyNamespace,
        kind: ConsumerKind,
        partition: &IggyPartition<B, SB>,
        positions: &GeoPositions,
        reserved_holders: Option<&BTreeMap<PositionHolder, usize>>,
    ) -> usize
    where
        M: StreamsFrontend,
    {
        partition
            .durable_consumer_offset_ids(kind)
            .into_iter()
            .filter(|&durable_id| {
                if positions.bound_to(kind, durable_id).is_some() {
                    return false;
                }
                self.local_holder(namespace, kind, durable_id)
                    .is_some_and(|durable_holder| {
                        positions.get(&durable_holder).is_none()
                            && reserved_holders
                                .is_none_or(|holders| !holders.contains_key(&durable_holder))
                    })
            })
            .count()
    }

    /// Whether the full table of the partition of `namespace` has no entry
    /// for the reader `id` of `kind` and drops none for it, so the position
    /// that the reader stores reaches no other datacenter.
    pub(crate) fn geo_table_refuses(
        &self,
        namespace: IggyNamespace,
        kind: ConsumerKind,
        id: u32,
    ) -> bool
    where
        M: StreamsFrontend,
    {
        let Some(settings) = self.geo_settings() else {
            return false;
        };
        self.plane
            .partitions()
            .get_by_ns(&namespace)
            .filter(|partition| partition.state_machines_current())
            .is_some_and(|partition| {
                partition
                    .geo_positions()
                    .filter(|positions| {
                        positions.bound_to(kind, id).is_none() && !positions.full_kinds().is_empty()
                    })
                    .is_some_and(|positions| {
                        self.local_holder(namespace, kind, id)
                            .is_some_and(|holder| positions.refuses(&holder))
                    })
                    && self
                        .geo_forgets(&settings, namespace, partition)
                        .iter()
                        .all(|(holder, _)| offset_kind(holder) != kind)
            })
    }

    /// Warn once for each kind of readers that the table of the partition of
    /// `namespace` holds no more of.
    fn warn_of_full_table(&self, namespace: IggyNamespace, positions: &GeoPositions) {
        let full = positions.full_kinds();
        let mut warned_full = self.geo_positions.warned_full.borrow_mut();
        let warned = if full.is_empty() {
            warned_full.remove(&namespace)
        } else {
            warned_full.insert(namespace, full.clone())
        };
        for kind in full {
            if !warned.as_ref().is_some_and(|warned| warned.contains(&kind)) {
                tracing::warn!(
                    shard = self.id,
                    stream_id = namespace.stream_id(),
                    topic_id = namespace.topic_id(),
                    partition_id = namespace.partition_id(),
                    %kind,
                    limit = GEO_POSITIONS_PER_KIND_MAX,
                    "the position table of a geo partition is full, so the offsets of its new \
                     consumers do not reach the other datacenters"
                );
            }
        }
    }

    /// Why a poll of `consumer` on the partition of `namespace` must wait,
    /// if it must, see [`Self::geo_reader_refusal`].
    pub(crate) fn geo_position_refusal(
        &self,
        namespace: IggyNamespace,
        consumer: PollingConsumer,
    ) -> Option<IggyError>
    where
        M: StreamsFrontend,
    {
        let (kind, id) = match consumer {
            PollingConsumer::ConsumerGroup(group_id, _) => (ConsumerKind::ConsumerGroup, group_id),
            PollingConsumer::Consumer(consumer_id, _) => (ConsumerKind::Consumer, consumer_id),
        };
        self.geo_reader_refusal(namespace, kind, u32::try_from(id).ok()?)
    }

    /// Why the local reader `id` of `kind` must wait to read its offset on
    /// the partition of `namespace`, if it must: the partition is a geo or
    /// shadow partition, and the node waits for its peers' positions, or a
    /// position that a peer published for the reader's holder is not
    /// committed yet, or not bound to the reader yet. The last one asks the
    /// pump for the bind.
    pub(crate) fn geo_reader_refusal(
        &self,
        namespace: IggyNamespace,
        kind: ConsumerKind,
        id: u32,
    ) -> Option<IggyError>
    where
        M: StreamsFrontend,
    {
        let _: Rc<GeoPositionSettings> = self.geo_settings()?;
        let holder = self.local_holder(namespace, kind, id);
        let (geo, unbound, moving) =
            self.plane
                .partitions()
                .with_partition(&namespace, |partition| {
                    let geo = partition.keeps_long_term_log() || partition.peer_log().is_some();
                    let unbound = holder.as_ref().is_some_and(|holder| {
                        partition.geo_positions().is_some_and(|positions| {
                            positions.bound_to(kind, id).is_none()
                                && positions.get(holder).is_some()
                        })
                    });
                    let moving = holder
                        .as_ref()
                        .is_some_and(|holder| partition.geo_adoption_in_flight_for(holder));
                    (geo, unbound, moving)
                })?;
        if !geo && !self.is_link_namespace(namespace) {
            return None;
        }
        if moving || self.geo_positions_resume_waiting(namespace) {
            return Some(IggyError::TransientNotAccepted);
        }
        if unbound {
            if let Some(sender) = self.senders.get(self.id as usize) {
                // The poll is refused either way, and its retry asks again.
                let _: Option<()> = sender
                    .try_send(ShardFrame::lifecycle(LifecycleFrame::NoteGeoPositions {
                        namespace,
                    }))
                    .ok();
            }
            return Some(IggyError::TransientNotAccepted);
        }
        None
    }

    /// Why a `StoreConsumerOffset` or `DeleteConsumerOffset` must wait until
    /// an adopted position finishes committing or binds to the local reader.
    ///
    /// Deferring a store while its entry is unbound keeps a first bind after a
    /// peer reset from acknowledging a higher local offset while publishing
    /// the peer's lower reset. Deferring a delete while an adoption is in
    /// flight keeps the peer adoption from superseding the delete's reset.
    pub(crate) fn geo_unbound_write_refusal(
        &self,
        request: &Message<RoutedRequestHeader>,
    ) -> Option<IggyError>
    where
        M: StreamsFrontend,
    {
        let header = request.header();
        let _: Rc<GeoPositionSettings> = self.geo_settings()?;
        let (is_delete, kind, id) = if header.operation == Operation::DeleteConsumerOffset {
            let delete = DeleteConsumerOffsetRequest::decode_from(request.body()).ok()?;
            let (kind, id) = resolve_wire_consumer(delete.consumer.kind, &delete.consumer.id)?;
            (true, kind, id)
        } else if header.operation == Operation::StoreConsumerOffset
            && !is_auto_commit_client(header.client)
        {
            let store = StoreConsumerOffsetRequest::decode_from(request.body()).ok()?;
            let (kind, id) = resolve_wire_consumer(store.consumer.kind, &store.consumer.id)?;
            (false, kind, id)
        } else {
            return None;
        };
        let namespace = IggyNamespace::from_raw(header.group);
        let holder = self.local_holder(namespace, kind, id)?;
        let (needs_bind, adopting) = self
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                if !partition.state_machines_current() {
                    return (false, false);
                }
                let adopting = partition.geo_adoption_in_flight_for(&holder);
                let needs_bind = partition.geo_positions().is_some_and(|positions| {
                    if positions.bound_to(kind, id).is_some() {
                        return false;
                    }
                    if is_delete {
                        kind != ConsumerKind::Consumer
                            && partition.committed_offset(kind, id).is_none()
                            && positions.get(&holder).is_some_and(|entry| {
                                entry.base.is_none()
                                    && matches!(entry.position.value, PositionValue::Offset(_))
                            })
                    } else {
                        positions.get(&holder).is_some()
                    }
                });
                (needs_bind, adopting)
            })
            .unwrap_or((false, false));
        if !needs_bind && !adopting {
            return None;
        }
        if needs_bind && let Some(sender) = self.senders.get(self.id as usize) {
            let _: Option<()> = sender
                .try_send(ShardFrame::lifecycle(LifecycleFrame::NoteGeoPositions {
                    namespace,
                }))
                .ok();
        }
        Some(IggyError::TransientNotAccepted)
    }

    /// Snapshot the new holders currently holding shard-level slot reservations
    /// for `namespace` across all consumer kinds.
    fn reserved_geo_holders(&self, namespace: IggyNamespace) -> BTreeSet<PositionHolder> {
        let Ok(reservations) = self.geo_positions.slot_reservations.lock() else {
            return BTreeSet::new();
        };
        let mut holders = BTreeSet::new();
        for kind in ConsumerKind::ALL {
            if let Some(reserved) = reservations.get(&(namespace, kind.index())) {
                holders.extend(reserved.keys().cloned());
            }
        }
        holders
    }

    /// Re-check `ADOPT_GEO_POSITIONS` right before partition admission with
    /// local metadata group names (so stores admitted before a holder has an
    /// entry are caught) and shard-level slot reservations (so an adoption
    /// cannot claim a reserved last slot).
    pub(crate) fn geo_adoption_submit_refusal(
        &self,
        request: &Message<RoutedRequestHeader>,
    ) -> Option<IggyError>
    where
        M: StreamsFrontend,
    {
        let header = request.header();
        if header.operation != Operation::StateMachineCommand {
            return None;
        }
        let command = MachineCommand::decode(request.body()).ok()?;
        if command.kind != ADOPT_GEO_POSITIONS {
            return None;
        }
        let namespace = IggyNamespace::from_raw(header.group);
        let groups = self
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| {
                let stream = inner.items.get(namespace.stream_id())?;
                let topic = stream.topics.get(namespace.topic_id())?;
                let mut groups = topic_groups(topic);
                if holds_link_log(stream, topic) {
                    groups.retain(|group| !is_link_group_name(&group.name));
                }
                Some(groups)
            })
            .unwrap_or_default();
        let reserved = self.reserved_geo_holders(namespace);
        let refused = self
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                partition
                    .adoption_refusal_with(command.payload, &groups, &reserved)
                    .is_some()
            })
            .unwrap_or(false);
        refused.then_some(IggyError::TransientNotAccepted)
    }

    /// Why `read` of the partition of `namespace` must wait for the
    /// positions of its readers, if it must: a poll, see
    /// [`Self::geo_position_refusal`], or a read of a consumer offset or a
    /// group's external offsets.
    pub(crate) fn geo_read_refusal(
        &self,
        namespace: IggyNamespace,
        read: &PartitionRead,
    ) -> Option<IggyError>
    where
        M: StreamsFrontend,
    {
        match read {
            PartitionRead::ExternalGroupOffsetOnPrimary {
                group: ExternalGroupRead::Group(group_id),
                ..
            } => self.geo_reader_refusal(namespace, ConsumerKind::ExternalGroup, *group_id),
            PartitionRead::ExternalGroupOffsetOnPrimary {
                group: ExternalGroupRead::Missing(name),
                ..
            } => self.geo_missing_reader_refusal(namespace, name),
            PartitionRead::ConsumerOffset { consumer }
            | PartitionRead::ConsumerOffsetOnPrimary {
                consumer: Some(consumer),
                ..
            } => self.geo_position_refusal(namespace, *consumer),
            PartitionRead::Primary
            | PartitionRead::PrimaryNow
            | PartitionRead::DeferredPoll(_)
            | PartitionRead::SessionsRetired { .. }
            | PartitionRead::RetirementDebt { .. }
            | PartitionRead::PollOnPrimary { .. }
            | PartitionRead::UnboundPollOnPrimary { .. }
            | PartitionRead::Poll { .. }
            | PartitionRead::ConsumerOffsetOnPrimary { consumer: None, .. }
            | PartitionRead::ConsumerOffsetsOnPrimary { .. }
            | PartitionRead::GroupOffsetState { .. }
            | PartitionRead::ResolveSegmentDeleteOffset { .. } => read
                .polling_consumer()
                .and_then(|consumer| self.geo_position_refusal(namespace, consumer)),
        }
    }

    /// [`Self::geo_reader_refusal`] for a read of the external offsets of a
    /// group that this cluster does not have: waits for the peers' positions
    /// and for any in-flight adoption of `ExternalGroup(name)`.
    pub(crate) fn geo_missing_reader_refusal(
        &self,
        namespace: IggyNamespace,
        name: &str,
    ) -> Option<IggyError>
    where
        M: StreamsFrontend,
    {
        let _: Rc<GeoPositionSettings> = self.geo_settings()?;
        let (geo, moving) = self
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                let geo = partition.keeps_long_term_log() || partition.peer_log().is_some();
                let moving = partition.geo_adoption_in_flight_for_external_group(name);
                (geo, moving)
            })?;
        if !geo && !self.is_link_namespace(namespace) {
            return None;
        }
        (moving || self.geo_positions_resume_waiting(namespace))
            .then_some(IggyError::TransientNotAccepted)
    }

    /// Whether the partition of `namespace` carries its positions over the
    /// link, see [`holds_link_log`].
    fn is_link_namespace(&self, namespace: IggyNamespace) -> bool
    where
        M: StreamsFrontend,
    {
        self.plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| is_link_namespace(inner, namespace))
    }

    /// The origins this cluster retired.
    fn retired_origins(&self) -> BTreeSet<String>
    where
        M: StreamsFrontend,
    {
        self.plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| inner.retired_origins.keys().cloned().collect())
    }

    /// This cluster's `cluster_uid`: the id of its metadata change log,
    /// `None` before the first metadata operation committed.
    pub(crate) fn own_cluster_uid(&self) -> Option<u128> {
        self.plane
            .metadata()
            .change_log()
            .read(ChangeLog::log_id)
            .flatten()
    }

    /// The holder of the local reader `id` of `kind` on the partition of
    /// `namespace`: the name of its group, or the plain consumer itself.
    fn local_holder(
        &self,
        namespace: IggyNamespace,
        kind: ConsumerKind,
        id: u32,
    ) -> Option<PositionHolder>
    where
        M: StreamsFrontend,
    {
        match kind {
            ConsumerKind::Consumer => Some(PositionHolder::Consumer(id)),
            ConsumerKind::ConsumerGroup => {
                self.group_name(namespace, id).map(PositionHolder::Group)
            }
            ConsumerKind::ExternalGroup => self
                .group_name(namespace, id)
                .map(PositionHolder::ExternalGroup),
        }
    }

    fn group_name(&self, namespace: IggyNamespace, group_id: u32) -> Option<String>
    where
        M: StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            inner
                .items
                .get(namespace.stream_id())?
                .topics
                .get(namespace.topic_id())?
                .consumer_groups
                .get(&u64::from(group_id))
                .map(|group| group.name.to_string())
        })
    }

    /// The pump's tick: start a round on shard 0 when one is due, and
    /// answer the held commits that wait no longer.
    pub(crate) fn tick_geo_positions(&self)
    where
        M: StreamsFrontend,
    {
        if self.geo_positions.settings.borrow().is_none() {
            return;
        }
        if self.id == 0 {
            self.start_geo_positions_round(IggyTimestamp::from(self.bus.realtime_micros()));
        }
        self.expire_geo_commits();
    }

    /// Start a round on shard 0 when one is due and none runs: one of every
    /// log each publish interval, and one of the topics with held commits
    /// in between, see [`RoundPacing`]. A round that waited too long for the
    /// shards or the store is dropped, and the commits it carried go into a
    /// later one.
    pub fn start_geo_positions_round(&self, now: IggyTimestamp)
    where
        M: StreamsFrontend,
    {
        if self.id != 0 {
            return;
        }
        let Some(settings) = self.geo_settings() else {
            return;
        };
        let monotonic_now = self.bus.monotonic_micros();
        let mut round_publisher = self.geo_positions.publisher.borrow_mut();
        if let Some(round) = &round_publisher.round {
            if monotonic_now < round.started_at.saturating_add(micros(ROUND_TIMEOUT)) {
                return;
            }
            round_publisher.round = None;
            round_publisher.scope = None;
        }
        // Read again before each round of every log, so a changed interval
        // applies within the node's publish interval.
        if round_publisher.pacing.every_log_due(monotonic_now) {
            let paces = self.topic_paces(&settings.origin);
            round_publisher.pacing.set_paces(paces, monotonic_now);
        }
        let Some(RoundStart { scope, skipped }) = round_publisher.pacing.start(
            monotonic_now,
            micros(settings.publish_interval),
            settings.offset_upload_interval.map(micros),
        ) else {
            return;
        };
        round_publisher.rounds += 1;
        let id = round_publisher.rounds;
        let followed_epoch = round_publisher.followed_epoch;
        round_publisher.round = Some(Round {
            id,
            now,
            started_at: monotonic_now,
            scope: scope.clone(),
            skipped,
            reports: vec![None; self.senders.len()],
            carrying: BTreeSet::new(),
            found: None,
        });
        drop(round_publisher);
        for sender in &self.senders {
            if sender
                .try_send(ShardFrame::lifecycle(LifecycleFrame::ReportGeoPositions {
                    round: id,
                    scope: scope.clone(),
                    followed_epoch,
                }))
                .is_err()
            {
                // A shard that was not asked never answers.
                let mut publisher = self.geo_positions.publisher.borrow_mut();
                publisher.round = None;
                publisher.pacing.wait(scope.into_iter().flatten());
                return;
            }
        }
    }

    /// Shard 0 learns that `topics` have held commits, and starts their
    /// round when it may. It reads their paces first, so a topic that sets a
    /// new offset upload interval has its next round spaced by it.
    pub(crate) fn on_geo_commits_waiting(&self, topics: Vec<(usize, usize)>)
    where
        M: StreamsFrontend,
    {
        if self.id != 0 {
            return;
        }
        let now = IggyTimestamp::from(self.bus.realtime_micros());
        let monotonic_now = self.bus.monotonic_micros();
        let paces: Vec<_> = topics
            .iter()
            .map(|&(stream_id, topic_id)| {
                let durations = self.geo_durations(IggyNamespace::new(stream_id, topic_id, 0));
                ((stream_id, topic_id), TopicPace::of(&durations))
            })
            .collect();
        let mut publisher = self.geo_positions.publisher.borrow_mut();
        for (topic, pace) in paces {
            publisher.pacing.set_pace(topic, pace, monotonic_now);
        }
        publisher.pacing.wait(topics);
        drop(publisher);
        self.start_geo_positions_round(now);
    }

    /// Stop the rounds of shard 0: drop the one in flight and its store
    /// task.
    pub fn stop_geo_positions(&self) {
        let mut publisher = self.geo_positions.publisher.borrow_mut();
        publisher.round = None;
        publisher.scope = None;
    }

    /// Hand shard `shard` the positions that the geo peer publishes for its
    /// partitions. A refused frame is picked up by the next listing.
    pub fn send_peer_positions(&self, shard: u16, positions: PeerPositions) {
        let Some(sender) = self.senders.get(usize::from(shard)) else {
            return;
        };
        // The next listing hands the positions out again.
        let _: Option<()> = sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::PeerPositionsListed(
                Box::new(positions),
            )))
            .ok();
    }

    /// Answer a round of shard 0 with the positions of the partitions here,
    /// of the topics in `scope` or of every log. When a primary here has
    /// commits to fold, the shard proposes the folds first and answers once
    /// they ended, so the round stores what the groups committed before it
    /// started.
    pub(crate) async fn on_report_geo_positions(
        &self,
        round: u64,
        scope: Option<Vec<(usize, usize)>>,
        followed_epoch: u64,
    ) where
        B: Clone,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let Some(settings) = self.geo_settings() else {
            return;
        };
        let (led, proposals) =
            self.collect_geo_positions(&settings, scope.as_deref(), followed_epoch);
        if proposals.is_empty() {
            self.send_geo_positions_report(round, scope.as_deref(), led);
            return;
        }
        let folded = ShardFrame::lifecycle(LifecycleFrame::ReportGeoPositionsFolded {
            round,
            scope,
            followed_epoch,
        });
        self.propose_geo_commands(proposals, Some(folded)).await;
    }

    /// Answer a round once the folds this shard proposed for it ended.
    pub(crate) fn on_report_geo_positions_folded(
        &self,
        round: u64,
        scope: Option<&[(usize, usize)]>,
        followed_epoch: u64,
    ) where
        M: RestorableMetadataStm,
    {
        let Some(settings) = self.geo_settings() else {
            return;
        };
        let (led, _) = self.collect_geo_positions(&settings, scope, followed_epoch);
        self.send_geo_positions_report(round, scope, led);
    }

    /// Send shard 0 the positions that the shard read just now, and mark the
    /// held commits they carry. Nothing runs between the read and the
    /// marking, so a marked commit's position is in the report.
    fn send_geo_positions_report(
        &self,
        round: u64,
        scope: Option<&[(usize, usize)]>,
        led: LedPositions,
    ) {
        let carries_held_commits = self.cover_geo_commits(round, scope, &led.stored);
        if let Some(sender) = self.senders.first() {
            // Shard 0 replaces a round that waited `ROUND_TIMEOUT` for a
            // report.
            let _: Option<()> = sender
                .try_send(ShardFrame::lifecycle(LifecycleFrame::GeoPositionsReported(
                    Box::new(GeoPositionsReport {
                        round,
                        shard: self.id,
                        partitions: led.stored,
                        followed: led.followed,
                        linked: led.linked,
                        linked_followed: led.linked_followed,
                        carries_held_commits,
                        has_crowded: led.has_crowded,
                    }),
                )))
                .ok();
        }
    }

    /// The positions of the geo and shadow partitions that this shard leads
    /// as a current primary, of the topics in `scope` or of every log, and
    /// the folds that its primaries owe.
    fn collect_geo_positions(
        &self,
        settings: &GeoPositionSettings,
        scope: Option<&[(usize, usize)]>,
        followed_epoch: u64,
    ) -> (LedPositions, Vec<GeoProposal>)
    where
        M: RestorableMetadataStm,
    {
        let own_cluster_uid = self.own_cluster_uid();
        let (logs, groups) = self.plane.metadata().mux_stm.streams().read(|inner| {
            let logs: Vec<(LocalLog, bool)> = local_logs(inner, &settings.origin)
                .into_iter()
                .map(|local| (local, false))
                .chain(
                    link_logs(inner, &settings.origin, own_cluster_uid)
                        .into_iter()
                        .map(|linked| (linked.local, true)),
                )
                .collect();
            let groups: BTreeMap<(usize, usize), Vec<LocalGroup>> = logs
                .iter()
                .filter_map(|(local, linked)| {
                    let topic = inner
                        .items
                        .get(local.stream_id)?
                        .topics
                        .get(local.topic_id)?;
                    let mut groups = topic_groups(topic);
                    if *linked {
                        groups.retain(|group| !is_link_group_name(&group.name));
                    }
                    Some(((local.stream_id, local.topic_id), groups))
                })
                .collect();
            (logs, groups)
        });
        let mut led = LedPositions::default();
        let mut proposals = Vec::new();
        let partitions = self.plane.partitions();
        let in_flight = self.geo_positions.in_flight.borrow();
        let mut last_reported = self.geo_positions.last_reported_followed.borrow_mut();
        for (local, linked) in &logs {
            if scope.is_some_and(|topics| !topics.contains(&(local.stream_id, local.topic_id))) {
                continue;
            }
            let local_groups = groups
                .get(&(local.stream_id, local.topic_id))
                .map_or(&[][..], Vec::as_slice);
            for (partition_id, namespace, created_revision) in &local.partitions {
                let Some(partition) = partitions
                    .get_by_ns(namespace)
                    .filter(|partition| partition.created_revision() == *created_revision)
                else {
                    continue;
                };
                let Some(positions) = partition.geo_positions() else {
                    continue;
                };
                if partition.geo_positions_crowded() {
                    led.has_crowded = true;
                }
                let marker = (followed_epoch, positions.refresh_epoch());
                if !partition.state_machines_current() {
                    if partition.local_state_machines_current()
                        && last_reported.get(namespace) != Some(&marker)
                    {
                        let _: Option<(u64, u64)> = last_reported.insert(*namespace, marker);
                        let target = if *linked {
                            &mut led.linked_followed
                        } else {
                            &mut led.followed
                        };
                        target.push(partition_positions_snapshot(
                            &local.log,
                            *partition_id,
                            *namespace,
                            positions,
                        ));
                    }
                    continue;
                }
                let _: Option<(u64, u64)> = last_reported.insert(*namespace, marker);
                if !in_flight.contains(namespace) {
                    self.warn_of_full_table(*namespace, positions);
                    let commands =
                        self.geo_table_commands(settings, *namespace, partition, local_groups);
                    if !commands.is_empty() {
                        proposals.push((*namespace, commands));
                    }
                }
                let found = if *linked {
                    &mut led.linked
                } else {
                    &mut led.stored
                };
                found.push(partition_positions_snapshot(
                    &local.log,
                    *partition_id,
                    *namespace,
                    positions,
                ));
            }
        }
        (led, proposals)
    }

    /// Fold what the groups of the partition of `namespace` committed, now:
    /// a group poll waits for its bind.
    pub(crate) async fn on_note_geo_positions(&self, namespace: IggyNamespace)
    where
        B: Clone,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let Some(settings) = self.geo_settings() else {
            return;
        };
        if self.geo_positions.in_flight.borrow().contains(&namespace) {
            return;
        }
        let Some(groups) = self.plane.metadata().mux_stm.streams().read(|inner| {
            let stream = inner.items.get(namespace.stream_id())?;
            let topic = stream.topics.get(namespace.topic_id())?;
            let mut groups = topic_groups(topic);
            if holds_link_log(stream, topic) {
                groups.retain(|group| !is_link_group_name(&group.name));
            }
            Some(groups)
        }) else {
            return;
        };
        let commands = {
            let partitions = self.plane.partitions();
            let Some(partition) = partitions
                .get_by_ns(&namespace)
                .filter(|partition| partition.state_machines_current())
            else {
                return;
            };
            self.geo_table_commands(&settings, namespace, partition, &groups)
        };
        if !commands.is_empty() {
            self.propose_geo_commands(vec![(namespace, commands)], None)
                .await;
        }
    }

    /// Commit the positions of a geo peer that win over the partitions'
    /// own, on the partitions whose primary is here. One that they leave
    /// nothing to take weighed the peer's positions for the resume wait,
    /// including one the peer published nothing for. The others look again
    /// once their adoptions ended, and a refused one waits for the peer's
    /// next listing. Positions that came over the link reach only
    /// the partitions of the logs of `geo_link` topics that they cover, and
    /// those from a store only the partitions of the logs of `geo` topics.
    pub(crate) async fn on_peer_positions_listed(&self, found: PeerPositions)
    where
        B: Clone,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let Some(settings) = self.geo_settings() else {
            return;
        };
        let linked = found.source == PeerPositionsSource::PeerLink;
        let (logs, groups) = self.adopting_logs(&settings, linked);
        if found.source == PeerPositionsSource::OwnStore {
            if found.complete && !found.again {
                let handed = handed_positions(found.partitions, false);
                self.record_own_views(&logs, &handed, &found.forgotten, &found.outdated);
            }
            return;
        }
        let plan = self.plan_peer_positions(&logs, &groups, found);
        if plan.adopted > 0 {
            self.metrics
                .record_peer_positions_adopted(&plan.origin, plan.adopted);
        }
        self.keep_weighed(&plan.origin, plan.weighed);
        let then = (!plan.look_again.is_empty()).then(|| {
            ShardFrame::lifecycle(LifecycleFrame::PeerPositionsListed(Box::new(
                PeerPositions {
                    origin: plan.origin,
                    partitions: plan.look_again,
                    forgotten: BTreeMap::new(),
                    outdated: BTreeMap::new(),
                    complete: plan.complete,
                    source: plan.source,
                    again: true,
                },
            )))
        });
        self.propose_geo_commands(plan.proposals, then).await;
        let waiting = plan
            .current
            .into_iter()
            .any(|namespace| self.geo_positions_resume_waiting(namespace));
        self.metrics.set_positions_resume_waiting(waiting);
    }

    /// Scan local partitions against a peer's listed positions, record peer
    /// views for crowded tables, and build the adoption proposals.
    fn plan_peer_positions(
        &self,
        logs: &[LocalLog],
        groups: &TopicGroups,
        found: PeerPositions,
    ) -> PeerPositionsPlan
    where
        M: StreamsFrontend,
    {
        let PeerPositions {
            origin,
            partitions: listed,
            forgotten,
            outdated,
            complete,
            source,
            again,
        } = found;
        let linked = source == PeerPositionsSource::PeerLink;
        let handed = handed_positions(listed, linked);
        let none = BTreeMap::new();
        let mut plan = PeerPositionsPlan {
            origin,
            source,
            complete,
            proposals: Vec::new(),
            weighed: Vec::new(),
            look_again: Vec::new(),
            current: Vec::new(),
            adopted: 0,
        };
        let partitions = self.plane.partitions();
        for local in logs {
            let local_groups = groups
                .get(&(local.stream_id, local.topic_id))
                .map_or(&[][..], Vec::as_slice);
            for (_, namespace, created_revision) in &local.partitions {
                if linked && !handed.contains_key(namespace) {
                    continue;
                }
                let Some(partition) = partitions
                    .get_by_ns(namespace)
                    .filter(|partition| partition.created_revision() == *created_revision)
                    .filter(|partition| partition.local_state_machines_current())
                else {
                    continue;
                };
                let peer = handed
                    .get(namespace)
                    .filter(|(revision, _)| revision == created_revision)
                    .map_or(&none, |(_, positions)| positions);
                // Backups keep the peer views too, so a new primary
                // already knows what each peer remembers of a crowded
                // table before the next listing.
                if complete && !again {
                    let peer_forgotten = forgotten.get(namespace).unwrap_or(&none);
                    let older = outdated.get(namespace).unwrap_or(&none);
                    self.keep_peer_view(
                        *namespace,
                        &plan.origin,
                        partition.geo_peer_view(peer, peer_forgotten, older),
                    );
                }
                if !partition.state_machines_current() {
                    continue;
                }
                plan.current.push(*namespace);
                if (again && !handed.contains_key(namespace))
                    || self.geo_positions.in_flight.borrow().contains(namespace)
                {
                    continue;
                }
                let waiting = self.geo_positions_resume_waiting(*namespace);
                let reserved = self.reserved_geo_holders(*namespace);
                let adoptions =
                    partition.geo_adoptions_with_reserved(local_groups, peer, waiting, &reserved);
                let settled = adoptions.rows.is_empty() && !adoptions.held_back;
                if waiting && complete {
                    if settled {
                        plan.weighed.push(*namespace);
                    } else if !again && !adoptions.rows.is_empty() {
                        plan.look_again
                            .push((*namespace, *created_revision, peer.clone()));
                    }
                }
                if !again && !adoptions.rows.is_empty() {
                    plan.adopted += adoptions.rows.len();
                    plan.proposals.push((
                        *namespace,
                        vec![(ADOPT_GEO_POSITIONS, encode_adoptions(&adoptions.rows))],
                    ));
                }
            }
        }
        plan
    }

    /// The positions of the peer `origin` left the partitions of `weighed`
    /// nothing to take.
    fn keep_weighed(&self, origin: &str, weighed: Vec<IggyNamespace>) {
        let mut gate = self.geo_positions.gate.borrow_mut();
        for namespace in weighed {
            let _: bool = gate
                .weighed
                .entry(namespace)
                .or_default()
                .insert(origin.to_owned());
        }
    }

    /// Record what this cluster's own bucket objects published for each local
    /// partition whose table is crowded.
    fn record_own_views(
        &self,
        logs: &[LocalLog],
        handed: &BTreeMap<IggyNamespace, (u64, BTreeMap<PositionHolder, GeoPosition>)>,
        forgotten: &BTreeMap<IggyNamespace, BTreeMap<PositionHolder, GeoPosition>>,
        outdated: &BTreeMap<IggyNamespace, BTreeMap<PositionHolder, GeoPosition>>,
    ) {
        let none = BTreeMap::new();
        let partitions = self.plane.partitions();
        for local in logs {
            for (_, namespace, created_revision) in &local.partitions {
                let Some(partition) = partitions
                    .get_by_ns(namespace)
                    .filter(|partition| partition.created_revision() == *created_revision)
                    .filter(|partition| partition.local_state_machines_current())
                else {
                    continue;
                };
                let published = handed
                    .get(namespace)
                    .filter(|(revision, _)| revision == created_revision)
                    .map_or(&none, |(_, positions)| positions);
                let own_forgotten = forgotten.get(namespace).unwrap_or(&none);
                let older = outdated.get(namespace).unwrap_or(&none);
                self.keep_own_view(
                    *namespace,
                    partition.geo_own_view(published, own_forgotten, older),
                );
            }
        }
    }

    /// Keep what this cluster's own bucket objects published for the crowded
    /// table of the partition of `namespace`, or drop it when not crowded.
    fn keep_own_view(&self, namespace: IggyNamespace, view: Option<GeoPeerView>) {
        let mut own_crowded = self.geo_positions.own_crowded.borrow_mut();
        match view {
            Some(view) => {
                let _: Option<GeoPeerView> = own_crowded.insert(namespace, view);
            }
            None => {
                let _: Option<GeoPeerView> = own_crowded.remove(&namespace);
            }
        }
    }

    /// Keep what the peer `origin` published for the crowded table of the
    /// partition of `namespace`, or drop what every peer did for one that is
    /// not crowded.
    fn keep_peer_view(&self, namespace: IggyNamespace, origin: &str, view: Option<GeoPeerView>) {
        let mut crowded = self.geo_positions.crowded.borrow_mut();
        match view {
            Some(view) => {
                let _: Option<GeoPeerView> = crowded
                    .entry(namespace)
                    .or_default()
                    .insert(origin.to_owned(), view);
            }
            None => {
                let _: Option<BTreeMap<String, GeoPeerView>> = crowded.remove(&namespace);
            }
        }
    }

    /// The logs whose partitions take a peer's positions, the logs of
    /// `geo_link` topics when they came over the link and the others when
    /// they came from a store, with the local groups of each topic. The
    /// groups of the link itself take none.
    fn adopting_logs(
        &self,
        settings: &GeoPositionSettings,
        linked: bool,
    ) -> (Vec<LocalLog>, TopicGroups)
    where
        M: RestorableMetadataStm,
    {
        let own_cluster_uid = linked.then(|| self.own_cluster_uid()).flatten();
        self.plane.metadata().mux_stm.streams().read(|inner| {
            let logs: Vec<LocalLog> = if linked {
                link_logs(inner, &settings.origin, own_cluster_uid)
                    .into_iter()
                    .map(|log| log.local)
                    .collect()
            } else {
                local_logs(inner, &settings.origin)
            };
            let groups = logs
                .iter()
                .filter_map(|local| {
                    let topic = inner
                        .items
                        .get(local.stream_id)?
                        .topics
                        .get(local.topic_id)?;
                    let mut groups = topic_groups(topic);
                    if linked {
                        groups.retain(|group| !is_link_group_name(&group.name));
                    }
                    Some(((local.stream_id, local.topic_id), groups))
                })
                .collect();
            (logs, groups)
        })
    }

    /// Propose the commands of each partition, one partition at a time, and
    /// keep each partition from another proposal, and its group polls from
    /// the end of their resume wait, until its replies come or time out.
    ///
    /// `then` goes to this shard's pump once every partition's replies came
    /// or timed out, at once when there was nothing to propose.
    async fn propose_geo_commands(&self, proposals: Vec<GeoProposal>, then: Option<ShardFrame>)
    where
        B: Clone,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: RestorableMetadataStm,
    {
        let then = Rc::new(RefCell::new(then));
        // One for this loop, released after it.
        let remaining = Rc::new(Cell::new(1_usize));
        let own = self.senders.get(self.id as usize).cloned();
        for (namespace, commands) in proposals {
            let mut requests = Vec::new();
            for (kind, payloads) in commands {
                let partitions = self.plane.partitions();
                let Some(partition) = partitions.get_by_ns(&namespace) else {
                    continue;
                };
                let first = self.geo_positions.requests.get().wrapping_add(1);
                match partition.geo_position_requests(kind, &payloads, first) {
                    Ok(encoded) => {
                        self.geo_positions
                            .requests
                            .set(first.wrapping_add(encoded.len() as u64));
                        requests.extend(encoded);
                    }
                    Err(error) => {
                        tracing::warn!(
                            shard = self.id,
                            namespace_raw = namespace.inner(),
                            %error,
                            "cannot encode the consumer group positions of a partition"
                        );
                    }
                }
            }
            if requests.is_empty() {
                continue;
            }
            let _: bool = self.geo_positions.in_flight.borrow_mut().insert(namespace);
            let mut replies = Vec::with_capacity(requests.len());
            for request in requests {
                let (reply, receiver) = channel(1);
                self.dispatch_partition_submit(request, reply, None, None)
                    .await;
                replies.push(receiver);
            }
            let in_flight = Rc::clone(&self.geo_positions.in_flight);
            let bus = self.bus.clone();
            remaining.set(remaining.get() + 1);
            let (remaining, then, own) = (Rc::clone(&remaining), Rc::clone(&then), own.clone());
            // Through the bus, not the runtime directly: the simulator
            // supplies its own executor.
            self.bus.spawn(async move {
                for receiver in replies {
                    // Only the wait matters: a reply, a closed channel and a
                    // timeout all end it.
                    let _: Option<Result<Option<Message<GenericHeader>>, RecvError>> =
                        bus_timeout(&bus, COMMAND_REPLY_TIMEOUT, receiver.recv()).await;
                }
                let _: bool = in_flight.borrow_mut().remove(&namespace);
                release(&remaining, &then, own.as_ref());
            });
        }
        release(&remaining, &then, own.as_ref());
    }

    /// Take a shard's answer to a round. With the last one, store the
    /// objects whose positions changed.
    pub(crate) fn on_geo_positions_reported(&self, shard_report: GeoPositionsReport)
    where
        M: RestorableMetadataStm,
    {
        let mut publisher = self.geo_positions.publisher.borrow_mut();
        let Some(reporting_round) = publisher
            .round
            .as_mut()
            .filter(|round| round.id == shard_report.round && round.found.is_none())
        else {
            return;
        };
        let Some(answer) = reporting_round
            .reports
            .get_mut(usize::from(shard_report.shard))
        else {
            return;
        };
        if shard_report.carries_held_commits {
            let _: bool = reporting_round.carrying.insert(shard_report.shard);
        }
        *answer = Some(shard_report);
        if reporting_round.reports.iter().any(Option::is_none) {
            return;
        }
        let (mut summary, linked, linked_followed, any_crowded) = reporting_round.take_positions();
        let round_id = reporting_round.id;
        let now = reporting_round.now;
        let every_log = reporting_round.scope.is_none();
        let skipped = std::mem::take(&mut reporting_round.skipped);
        if every_log {
            self.geo_positions.any_crowded.set(any_crowded);
        } else if any_crowded {
            self.geo_positions.any_crowded.set(true);
        }
        let replica = self.partition_consensus.self_replica_id;
        let replica_count = self.partition_consensus.replica_count;
        let settings = self.geo_settings();
        let own_cluster_uid = self.own_cluster_uid();
        let (held, skipped_logs, hosted_logs, held_links, hosted_links) =
            settings.as_ref().map_or_else(Default::default, |settings| {
                self.collect_round_topology(
                    settings,
                    own_cluster_uid,
                    &skipped,
                    replica,
                    replica_count,
                )
            });
        // A round of every log reads every partition the node leads, so only
        // its positions replace what a peer reads of this node.
        if every_log && let Some(settings) = &settings {
            let led_links = link_round_snapshot(linked, &held_links);
            let followed_links = link_round_snapshot(linked_followed, &held_links);
            settings.link_positions.record_with_followed(
                &led_links,
                &followed_links,
                Some(&hosted_links),
                &held_links,
            );
        }
        merge_pending_followed(
            &mut publisher.pending_followed,
            &mut summary,
            &held,
            every_log.then_some(&hosted_logs),
        );
        publisher.seen.extend(held.iter().cloned());
        let hosted_ref = every_log.then_some(&hosted_logs);
        let (mut puts, mut deletes) = store_plan(
            &publisher.stored,
            &publisher.seen,
            &summary,
            replica,
            &held,
            hosted_ref,
        );
        // Drop pending_followed entries that did not produce a put (either no
        // stored object exists or no refresh is needed).
        let put_logs: BTreeSet<GeoLog> = puts.iter().map(|(key, _)| key.log.clone()).collect();
        publisher
            .pending_followed
            .retain(|log, _| put_logs.contains(log));
        // Their logs wait for the rounds of their own publish interval.
        puts.retain(|(key, _)| !skipped_logs.contains(&key.log));
        // A round of the topics with held commits answers them sooner, and
        // leaves the deletes to the rounds of every log.
        if !every_log {
            deletes.clear();
        }
        let puts = objects_over(
            &publisher.stored,
            &summary,
            puts,
            hosted_ref,
            now.as_micros(),
        );
        let Some(round) = publisher.round.as_mut() else {
            return;
        };
        round.found = Some(summary);
        self.dispatch_positions_store(publisher, round_id, puts, deletes);
    }

    fn dispatch_positions_store(
        &self,
        mut publisher: std::cell::RefMut<'_, Publisher>,
        round_id: u64,
        puts: Vec<PlannedPut>,
        deletes: Vec<PositionsKey>,
    ) where
        M: StreamsFrontend,
    {
        let objects = self.topic_objects();
        let sender = self.senders.first().cloned();
        if objects.is_none() || sender.is_none() || (puts.is_empty() && deletes.is_empty()) {
            drop(publisher);
            self.on_positions_stored(FinishedPositionsStore {
                round: round_id,
                stored: Vec::new(),
                failed: puts.into_iter().map(|put| put.object.key).collect(),
                deleted: Vec::new(),
            });
            return;
        }
        let (Some(objects), Some(sender)) = (objects, sender) else {
            return;
        };
        let scope = TierScope::new();
        let token = scope.token();
        publisher.scope = Some(scope);
        drop(publisher);
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        self.bus.spawn(store_positions(
            objects, sender, round_id, puts, deletes, token,
        ));
    }

    fn collect_round_topology(
        &self,
        settings: &GeoPositionSettings,
        own_cluster_uid: Option<u128>,
        skipped: &BTreeSet<(usize, usize)>,
        replica: u8,
        replica_count: u8,
    ) -> RoundTopology
    where
        M: RestorableMetadataStm,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            let mut held = BTreeSet::new();
            let mut skipped_logs = BTreeSet::new();
            let mut hosted_logs: BTreeMap<GeoLog, BTreeSet<u32>> = BTreeMap::new();
            for local in local_logs(inner, &settings.origin) {
                if skipped.contains(&(local.stream_id, local.topic_id)) {
                    let _: bool = skipped_logs.insert(local.log.clone());
                }
                let hosted = hosted_partitions_of(
                    inner,
                    local.stream_id,
                    local.topic_id,
                    replica,
                    replica_count,
                );
                let _: Option<BTreeSet<u32>> = hosted_logs.insert(local.log.clone(), hosted);
                let _: bool = held.insert(local.log);
            }
            let mut held_links = BTreeSet::new();
            let mut hosted_links: BTreeMap<LinkLog, BTreeSet<u32>> = BTreeMap::new();
            for link_log in link_logs(inner, &settings.origin, own_cluster_uid) {
                let hosted = hosted_partitions_of(
                    inner,
                    link_log.local.stream_id,
                    link_log.local.topic_id,
                    replica,
                    replica_count,
                );
                let _: Option<BTreeSet<u32>> = hosted_links.insert(link_log.link.clone(), hosted);
                let _: bool = held_links.insert(link_log.link);
            }
            (held, skipped_logs, hosted_logs, held_links, hosted_links)
        })
    }

    /// Take the store's answer to a round, tell the shards whose held
    /// commits it carried which logs the store took, and start the next
    /// round when one is due.
    pub(crate) fn on_positions_stored(&self, finished: FinishedPositionsStore)
    where
        M: StreamsFrontend,
    {
        let mut publisher = self.geo_positions.publisher.borrow_mut();
        if publisher
            .round
            .as_ref()
            .is_none_or(|round| round.id != finished.round)
        {
            return;
        }
        let Some(round) = publisher.round.take() else {
            return;
        };
        publisher.scope = None;
        for (key, positions) in finished.stored {
            self.metrics.record_positions_stored(true);
            let _: Option<BTreeMap<u32, PartitionPositions>> =
                publisher.pending_followed.remove(&key.log);
            let _: bool = publisher.seen.insert(key.log.clone());
            let _: Option<StoredPositions> = publisher.stored.insert(key, positions);
        }
        for _ in &finished.failed {
            self.metrics.record_positions_stored(false);
        }
        for key in finished.deleted {
            let _: Option<BTreeMap<u32, PartitionPositions>> =
                publisher.pending_followed.remove(&key.log);
            let _: bool = publisher.seen.remove(&key.log);
            let _: Option<StoredPositions> = publisher.stored.remove(&key);
        }
        let replica = self.partition_consensus.self_replica_id;
        let summary = round.found.unwrap_or_default();
        let stored: Vec<GeoLog> = summary
            .logs
            .iter()
            .filter(|(log, found)| {
                let key = PositionsKey {
                    log: (*log).clone(),
                    replica,
                };
                holds(publisher.stored.get(&key), found)
            })
            .map(|(log, _)| log.clone())
            .collect();
        let now = IggyTimestamp::from(self.bus.realtime_micros());
        let monotonic_now = self.bus.monotonic_micros();
        let offset_upload_interval = self
            .geo_settings()
            .and_then(|settings| settings.offset_upload_interval.map(micros));
        publisher.pacing.finished(
            monotonic_now,
            !finished.failed.is_empty(),
            offset_upload_interval,
        );
        drop(publisher);
        for shard in round.carrying {
            if let Some(sender) = self.senders.get(usize::from(shard)) {
                // The commits stay held: a later round covers them again, and
                // the hold timeout answers them at the latest.
                let _: Option<()> = sender
                    .try_send(ShardFrame::lifecycle(
                        LifecycleFrame::GeoPositionsPublished {
                            round: round.id,
                            stored: stored.clone(),
                        },
                    ))
                    .ok();
            }
        }
        self.start_geo_positions_round(now);
    }
}

/// The local groups of each topic, by stream and topic id.
type TopicGroups = BTreeMap<(usize, usize), Vec<LocalGroup>>;

/// Commands of one kind, by payload.
type GeoCommands = (CommandKind, Vec<Vec<u8>>);

/// The commands of one partition, in the order they commit.
type GeoProposal = (IggyNamespace, Vec<GeoCommands>);

/// The positions that a peer handed to each partition, with the revision of
/// the partition that they are for.
fn handed_positions(
    listed: Vec<(IggyNamespace, u64, BTreeMap<PositionHolder, GeoPosition>)>,
    linked: bool,
) -> BTreeMap<IggyNamespace, (u64, BTreeMap<PositionHolder, GeoPosition>)> {
    listed
        .into_iter()
        .map(|(namespace, created_revision, positions)| {
            let positions = if linked {
                without_link_holders(positions)
            } else {
                positions
            };
            (namespace, (created_revision, positions))
        })
        .collect()
}

/// The lowest position of each holder that several nodes of a peer publish.
///
/// `published` holds what each node publishes of one log, by partition id.
/// The object of a former leader keeps the positions it stored, and they
/// count again once nothing higher is published.
pub fn outdated<'a>(published: impl Iterator<Item = &'a LogPositions>) -> LogPositions {
    let empty = LogPositions::new();
    outdated_with_forgotten(published.map(|active| (active, &empty)))
}

/// [`outdated`] across both active and forgotten entries of a peer.
///
/// Including forgotten records ensures a former leader's stale active entry
/// still blocks confirmation after the current leader forgets the holder.
pub fn outdated_with_forgotten<'a>(
    published: impl Iterator<Item = (&'a LogPositions, &'a LogPositions)>,
) -> LogPositions {
    let mut lowest = LogPositions::new();
    let mut outdated = LogPositions::new();
    for (active, forgotten) in published {
        for (partition_id, holders) in active.iter().chain(forgotten.iter()) {
            let lowest = lowest.entry(*partition_id).or_default();
            for (holder, position) in holders {
                let held = lowest.entry(holder.clone()).or_insert(*position);
                if held != position {
                    *held = (*held).min(*position);
                    let _: Option<GeoPosition> = outdated
                        .entry(*partition_id)
                        .or_default()
                        .insert(holder.clone(), *held);
                }
            }
        }
    }
    outdated
}

/// Whether a former leader's stored copy of a partition it now follows needs a
/// refresh: only when a holder that was in the stored copy either left the
/// current table or advanced to a higher reset (or a stored forgotten record
/// left or advanced). Normal forward offset advances at the same reset do not
/// trigger a rewrite.
#[must_use]
pub(crate) fn followed_needs_refresh(
    prior_positions: &BTreeMap<PositionHolder, GeoPosition>,
    prior_forgotten: &BTreeMap<PositionHolder, GeoPosition>,
    current_positions: &BTreeMap<PositionHolder, GeoPosition>,
    current_forgotten: &BTreeMap<PositionHolder, GeoPosition>,
) -> bool {
    prior_positions.iter().any(|(holder, prior)| {
        current_positions
            .get(holder)
            .is_none_or(|current| current.reset > prior.reset)
    }) || prior_forgotten.iter().any(|(holder, prior)| {
        current_forgotten
            .get(holder)
            .is_none_or(|current| current.reset > prior.reset)
    })
}

fn hosted_partitions_of(
    inner: &StreamsInner,
    stream_id: usize,
    topic_id: usize,
    replica: u8,
    replica_count: u8,
) -> BTreeSet<u32> {
    let Some(topic) = inner
        .items
        .get(stream_id)
        .and_then(|stream| stream.topics.get(topic_id))
    else {
        return BTreeSet::new();
    };
    topic
        .partitions
        .iter()
        .filter(|partition| {
            partition
                .replica_set(replica_count)
                .member(replica)
                .is_some()
        })
        .filter_map(|partition| u32::try_from(partition.id).ok())
        .collect()
}

/// Adoption proposals and resume-gate updates produced by scanning a peer's
/// listed positions against local partitions.
struct PeerPositionsPlan {
    origin: String,
    source: PeerPositionsSource,
    complete: bool,
    proposals: Vec<GeoProposal>,
    weighed: Vec<IggyNamespace>,
    look_again: Vec<(IggyNamespace, u64, BTreeMap<PositionHolder, GeoPosition>)>,
    current: Vec<IggyNamespace>,
    adopted: usize,
}

/// Count one proposal of a batch as ended, and send the batch's frame to the
/// pump with the last one.
fn release(
    remaining: &Cell<usize>,
    then: &RefCell<Option<ShardFrame>>,
    own: Option<&TaggedSender>,
) {
    remaining.set(remaining.get().saturating_sub(1));
    if remaining.get() == 0
        && let (Some(frame), Some(sender)) = (then.borrow_mut().take(), own)
    {
        // Only a round's report waits here: shard 0 replaces a round that
        // waited `ROUND_TIMEOUT` for it.
        let _: Option<()> = sender.try_send(frame).ok();
    }
}

/// Resolve a wire consumer kind and identifier to `(ConsumerKind, u32)`.
fn resolve_wire_consumer(kind: u8, id: &WireIdentifier) -> Option<(ConsumerKind, u32)> {
    match (kind, id) {
        (KIND_CONSUMER_GROUP, WireIdentifier::Numeric(id)) => {
            Some((ConsumerKind::ConsumerGroup, *id))
        }
        (KIND_EXTERNAL_GROUP, WireIdentifier::Numeric(id)) => {
            Some((ConsumerKind::ExternalGroup, *id))
        }
        (KIND_CONSUMER, WireIdentifier::Numeric(id)) => Some((ConsumerKind::Consumer, *id)),
        (KIND_CONSUMER, WireIdentifier::String(name)) => Some((
            ConsumerKind::Consumer,
            calculate_32(name.as_str().as_bytes()),
        )),
        _ => None,
    }
}

type RoundTopology = (
    BTreeSet<GeoLog>,
    BTreeSet<GeoLog>,
    BTreeMap<GeoLog, BTreeSet<u32>>,
    BTreeSet<LinkLog>,
    BTreeMap<LinkLog, BTreeSet<u32>>,
);

type PlannedLogPut = (PositionsKey, (LogPositions, LogPositions));

fn partition_positions_snapshot(
    log: &GeoLog,
    partition_id: u32,
    namespace: IggyNamespace,
    positions: &GeoPositions,
) -> PartitionPositions {
    PartitionPositions {
        log: log.clone(),
        partition_id,
        namespace,
        positions: positions
            .entries()
            .iter()
            .map(|(holder, entry)| (holder.clone(), entry.position))
            .collect(),
        forgotten: positions.forgotten_positions(),
    }
}

fn merge_pending_followed(
    pending_followed: &mut BTreeMap<GeoLog, BTreeMap<u32, PartitionPositions>>,
    summary: &mut RoundSummary,
    held: &BTreeSet<GeoLog>,
    hosted_logs: Option<&BTreeMap<GeoLog, BTreeSet<u32>>>,
) {
    for (log, round_followed) in &summary.followed {
        let pending = pending_followed.entry(log.clone()).or_default();
        for (partition_id, partition) in &round_followed.partitions {
            let _: Option<PartitionPositions> = pending.insert(*partition_id, partition.clone());
        }
    }
    pending_followed.retain(|log, partitions| {
        if !held.contains(log) {
            return false;
        }
        if let Some(hosted_map) = hosted_logs {
            let kept = hosted_map.get(log);
            partitions.retain(|pid, _| kept.is_some_and(|set| set.contains(pid)));
        }
        !partitions.is_empty()
    });
    for (log, pending) in pending_followed.iter() {
        let entry = summary.followed.entry(log.clone()).or_default();
        for (partition_id, partition) in pending {
            let _: &mut PartitionPositions = entry
                .partitions
                .entry(*partition_id)
                .or_insert_with(|| partition.clone());
        }
    }
}

/// What a round stores: the object of each log in which a partition this
/// node leads holds other positions than the node stored last, in which a
/// partition this node previously stored and now follows saw a higher reset or
/// a dropped entry, or in which a partition this node no longer hosts must be
/// dropped. Also returns the delete of the node's object of each log in `seen`
/// the cluster no longer holds (or that this node no longer hosts any
/// partition of).
fn store_plan(
    stored: &BTreeMap<PositionsKey, StoredPositions>,
    seen: &BTreeSet<GeoLog>,
    summary: &RoundSummary,
    replica: u8,
    held: &BTreeSet<GeoLog>,
    hosted: Option<&BTreeMap<GeoLog, BTreeSet<u32>>>,
) -> (Vec<PlannedLogPut>, Vec<PositionsKey>) {
    let mut puts = Vec::new();
    let mut deletes = Vec::new();
    let empty = LogRound::default();
    let empty_holders = BTreeMap::new();
    let mut candidate_logs: BTreeSet<&GeoLog> =
        summary.logs.keys().chain(summary.followed.keys()).collect();
    if hosted.is_some() {
        candidate_logs.extend(
            stored
                .keys()
                .filter(|key| key.replica == replica && held.contains(&key.log))
                .map(|key| &key.log),
        );
    }
    for log in candidate_logs {
        let key = PositionsKey {
            log: log.clone(),
            replica,
        };
        let last = stored.get(&key);
        let found = summary.logs.get(log).unwrap_or(&empty);
        let followed = summary.followed.get(log).unwrap_or(&empty);
        let hosted_set = hosted.and_then(|map| map.get(log));
        let drops_unhosted = hosted.is_some()
            && last.is_some_and(|last| {
                last.partitions
                    .keys()
                    .chain(last.forgotten.keys())
                    .any(|pid| hosted_set.is_none_or(|set| !set.contains(pid)))
            });
        let followed_updates: Vec<(u32, &PartitionPositions)> = last.map_or_default(|last| {
            followed
                .partitions
                .iter()
                .filter(|(partition_id, partition)| {
                    !found.partitions.contains_key(partition_id)
                        && hosted_set.is_none_or(|set| set.contains(partition_id))
                        && last.partitions.get(partition_id).is_some_and(|prior| {
                            let prior_forgotten =
                                last.forgotten.get(partition_id).unwrap_or(&empty_holders);
                            followed_needs_refresh(
                                prior,
                                prior_forgotten,
                                &partition.positions,
                                &partition.forgotten,
                            )
                        })
                })
                .map(|(partition_id, partition)| (*partition_id, partition))
                .collect()
        });
        if holds(last, found) && followed_updates.is_empty() && !drops_unhosted {
            continue;
        }
        let mut positions = last.map_or_else(LogPositions::new, |last| last.partitions.clone());
        let mut forgotten = last.map_or_else(LogPositions::new, |last| last.forgotten.clone());
        if hosted.is_some() {
            positions.retain(|pid, _| hosted_set.is_some_and(|set| set.contains(pid)));
            forgotten.retain(|pid, _| hosted_set.is_some_and(|set| set.contains(pid)));
        }
        for (partition_id, partition) in &found.partitions {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                positions.insert(*partition_id, partition.positions.clone());
            if partition.forgotten.is_empty() {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    forgotten.remove(partition_id);
            } else {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    forgotten.insert(*partition_id, partition.forgotten.clone());
            }
        }
        for (partition_id, updated) in followed_updates {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                positions.insert(partition_id, updated.positions.clone());
            if updated.forgotten.is_empty() {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    forgotten.remove(&partition_id);
            } else {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                    forgotten.insert(partition_id, updated.forgotten.clone());
            }
        }
        if drops_unhosted && positions.is_empty() && forgotten.is_empty() {
            deletes.push(key);
        } else {
            puts.push((key, (positions, forgotten)));
        }
    }
    deletes.extend(
        seen.iter()
            .filter(|log| !held.contains(*log))
            .map(|log| PositionsKey {
                log: log.clone(),
                replica,
            }),
    );
    (puts, deletes)
}

/// What a round found of the logs of `geo_link` topics, by log: `held`
/// names the `cluster_uid` that writes each.
fn link_round_snapshot(
    found: Vec<PartitionPositions>,
    held: &BTreeSet<LinkLog>,
) -> BTreeMap<LinkLog, LinkLogSnapshot> {
    let uids: BTreeMap<&GeoLog, &LinkLog> = held.iter().map(|link| (&link.log, link)).collect();
    let mut round: BTreeMap<LinkLog, LinkLogSnapshot> = held
        .iter()
        .map(|link| (link.clone(), LinkLogSnapshot::default()))
        .collect();
    for partition in found {
        let Some(link) = uids.get(&partition.log) else {
            continue;
        };
        if let Some(snapshot) = round.get_mut(*link) {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> = snapshot
                .positions
                .insert(partition.partition_id, partition.positions);
            if !partition.forgotten.is_empty() {
                let _: Option<BTreeMap<PositionHolder, GeoPosition>> = snapshot
                    .forgotten
                    .insert(partition.partition_id, partition.forgotten);
            }
        }
    }
    round
}

/// Whether `stored`, what the node's object of a log holds, holds what
/// `found` found of the partitions the node leads.
fn holds(stored: Option<&StoredPositions>, found: &LogRound) -> bool {
    found.partitions.iter().all(|(partition_id, partition)| {
        let active_matches = stored.and_then(|stored| stored.partitions.get(partition_id))
            == Some(&partition.positions);
        let forgotten_matches = stored
            .and_then(|stored| stored.forgotten.get(partition_id))
            .map_or(partition.forgotten.is_empty(), |stored_forgotten| {
                stored_forgotten == &partition.forgotten
            });
        active_matches && forgotten_matches
    })
}

/// One object of a round to put, with the etag it replaces, the partitions
/// that this node leads or refreshes in the round, and the hosted set on full
/// rounds.
struct PlannedPut {
    object: PositionsObject,
    over: Option<String>,
    led: BTreeSet<u32>,
    hosted: Option<BTreeSet<u32>>,
}

/// The objects of `puts` as published at `published_at`, each with the etag
/// of the one that the node stored last and the partitions it leads now.
fn objects_over(
    stored: &BTreeMap<PositionsKey, StoredPositions>,
    summary: &RoundSummary,
    puts: Vec<PlannedLogPut>,
    hosted: Option<&BTreeMap<GeoLog, BTreeSet<u32>>>,
    published_at: u64,
) -> Vec<PlannedPut> {
    puts.into_iter()
        .map(|(key, (partitions, forgotten))| {
            let over = stored.get(&key).and_then(|last| last.etag.clone());
            let mut led: BTreeSet<u32> = summary
                .logs
                .get(&key.log)
                .map_or_default(|found| found.partitions.keys().copied().collect());
            if let Some(last) = stored.get(&key)
                && let Some(followed) = summary.followed.get(&key.log)
            {
                for partition_id in followed.partitions.keys() {
                    if last.partitions.contains_key(partition_id) {
                        let _: bool = led.insert(*partition_id);
                    }
                }
            }
            let hosted_partitions =
                hosted.map(|map| map.get(&key.log).cloned().unwrap_or_default());
            let object = PositionsObject {
                key,
                published_at,
                partitions,
                forgotten,
            };
            PlannedPut {
                object,
                over,
                led,
                hosted: hosted_partitions,
            }
        })
        .collect()
}

/// Store the objects of a round whose positions changed and delete those of
/// logs this cluster no longer holds, then hand the outcome to shard 0.
async fn store_positions(
    objects: Rc<dyn TopicObjects>,
    sender: TaggedSender,
    round: u64,
    puts: Vec<PlannedPut>,
    deletes: Vec<PositionsKey>,
    token: TierScopeToken,
) {
    let mut finished = FinishedPositionsStore {
        round,
        stored: Vec::new(),
        failed: Vec::new(),
        deleted: Vec::new(),
    };
    let mut keys = Vec::with_capacity(puts.len());
    let mut puts_in_flight = Vec::with_capacity(puts.len());
    for PlannedPut {
        object,
        over,
        led,
        hosted,
    } in puts
    {
        let key = object.key.clone();
        match PositionsPut::new(object, over) {
            Ok(put) => {
                let put = put.with_led(led);
                let put = match hosted {
                    Some(hosted) => put.with_hosted(hosted),
                    None => put,
                };
                puts_in_flight.push(objects.put_positions(put, token.clone()));
                keys.push(key);
            }
            Err(error) => {
                tracing::warn!(
                    origin = key.log.origin,
                    stream_id = key.log.stream_id,
                    topic_id = key.log.topic_id,
                    %error,
                    "cannot encode the consumer group positions of a log"
                );
                finished.failed.push(key);
            }
        }
    }
    // At once, not one after another: a commit waits for the object of its
    // log, whichever other logs the round stores.
    let outcomes = join_all(puts_in_flight).await;
    for (key, outcome) in keys.into_iter().zip(outcomes) {
        match outcome {
            Ok(Ok(stored)) => finished.stored.push((key, stored)),
            _ => finished.failed.push(key),
        }
    }
    for key in deletes {
        if matches!(
            objects.delete_positions(key.clone(), token.clone()).await,
            Ok(Ok(()))
        ) {
            finished.deleted.push(key);
        }
    }
    // Shard 0 replaces a round that waited `ROUND_TIMEOUT` for its store.
    let _: Option<()> = sender
        .try_send(ShardFrame::lifecycle(LifecycleFrame::GeoPositionsStored(
            Box::new(finished),
        )))
        .ok();
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

#[cfg(test)]
mod tests;
