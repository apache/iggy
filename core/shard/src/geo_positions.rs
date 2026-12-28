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
//! - **Fold and publish.** The round shard, see [`IggyShard::geo_round_shard`],
//!   starts a round every publish interval: it asks every shard that owns
//!   partitions for the positions of the partitions whose primary is here.
//!   Before it answers, a shard has those primaries fold what their
//!   consumers committed, see [`IggyPartition::geo_notes`]. The round shard
//!   then stores one object per log in the node's store, [`PositionsObject`],
//!   when the positions of a partition it leads changed since the last one it
//!   stored. The backups commit the same positions after their primary, so
//!   only the primary publishes them, as only the primary uploads the
//!   messages. Between those rounds, the round shard runs rounds of the
//!   topics whose consumers stored offsets themselves, whose replies wait for
//!   them, see [`crate::geo_commits`].
//! - **Adopt.** Shard 0 lists the positions that each geo peer publishes and
//!   hands every shard those of the partitions it owns, see
//!   [`PeerPositions`]. The primaries here commit the ones that win over
//!   their own, see [`IggyPartition::geo_adoptions`].
//! - **Resume.** After the node starts, the polls of geo and shadow
//!   partitions, and the reads of external offsets there, wait until the
//!   positions of every peer that did not retire were handed out once and the
//!   adoptions they made committed, or until a timeout. A consumer whose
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
use std::future::poll_fn;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use consensus::{Consensus, MetadataHandle, PartitionsHandle};
use futures::future::join_all;
use iggy_binary_protocol::{PrepareHeader, ReplyHeader};
use iggy_common::{ConsumerKind, IggyError, IggyTimestamp, is_link_group_name};
use iggy_object_store::{
    GeoLog, GeoPosition, PositionHolder, PositionsKey, PositionsObject, TierScope, TierScopeToken,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::change_log::ChangeLog;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::{Stream, StreamsInner, Topic};
use partitions::geo_positions::{
    ADOPT_GEO_POSITIONS, LocalGroup, NOTE_GEO_POSITIONS, encode_adoptions, encode_notes,
};
use partitions::{PollingConsumer, TopicObjects};
use server_common::Message;
use server_common::sharding::IggyNamespace;

use crate::geo_commits::{RoundPacing, RoundStart, TopicPace};
use crate::geo_link_positions::{
    LinkLog, LinkPositions, holds_link_log, is_link_namespace, link_logs, without_link_holders,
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

/// The objects that a round encodes and submits before it lets the other
/// tasks of its shard run, such as the fresh uploads that producers wait for.
const PUTS_PER_YIELD: usize = 16;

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
}

/// A shard's answer to a round.
#[derive(Debug, Clone)]
pub struct GeoPositionsReport {
    pub(crate) round: u64,
    pub(crate) shard: u16,
    /// The partitions the shard leads.
    pub partitions: Vec<PartitionPositions>,
    /// Whether the positions carry commits whose replies the shard holds
    /// until the store takes them.
    pub carries_held_commits: bool,
    /// The partitions of the logs of `geo_link` topics that the shard
    /// leads, whose positions go to [`LinkPositions`] instead of the store.
    pub linked: Vec<PartitionPositions>,
    /// The logs of `geo_link` topics that the shard read every replica of:
    /// on verified storage, each committed replica that the shard owns of them
    /// is built at the current revision of its partition, and is either a
    /// current primary with its commits folded, a normal follower, or a copy
    /// awaiting state transfer for missing local data, see
    /// [`LinkPositions::record`]. A replica that recovery refused at that
    /// revision does not count.
    pub(crate) read_links: BTreeSet<LinkLog>,
}

/// What the store took of a round.
#[derive(Debug)]
pub struct FinishedPositionsStore {
    pub(crate) round: u64,
    /// The keys it stored, with what each object holds.
    pub stored: Vec<(PositionsKey, LogPositions)>,
    /// The keys whose put failed.
    pub failed: Vec<PositionsKey>,
    /// The keys of logs this cluster no longer holds, which it deleted.
    pub deleted: Vec<PositionsKey>,
}

/// The positions of one log by partition id, then by holder.
pub type LogPositions = BTreeMap<u32, BTreeMap<PositionHolder, GeoPosition>>;

/// What a round found of one log: the partitions this node leads.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct LogRound {
    partitions: BTreeMap<u32, PartitionPositions>,
}

/// What a whole round found, by log.
#[derive(Debug, Clone, Default)]
struct RoundSummary {
    logs: BTreeMap<GeoLog, LogRound>,
}

/// A `geo_link` partition primary that already had no commits to fold at round
/// start or committed its fold in this round: `(namespace, created revision, view)`.
pub(crate) type FoldedPrimary = (IggyNamespace, u64, u32);

/// What a shard gathered for a round of positions.
struct CollectedPositions {
    led: LedPositions,
    proposals: Vec<GeoProposal>,
    clean_primaries: BTreeSet<FoldedPrimary>,
}

/// The round waiting for a shard's proposed folds to end.
struct PendingGeoFold {
    round: u64,
    scope: Option<Vec<(usize, usize)>>,
    folded: BTreeSet<FoldedPrimary>,
}

/// Snapshot of logs and per-topic group state read from metadata for a round.
struct RoundMetadata {
    logs: Vec<(LocalLog, Option<LinkLog>)>,
    groups: BTreeMap<(usize, usize), (Vec<LocalGroup>, u64)>,
}

/// The positions of the partitions that a shard leads.
#[derive(Debug, Default)]
struct LedPositions {
    /// Of the logs of `geo` topics, which the node's store takes.
    stored: Vec<PartitionPositions>,
    /// Of the logs of `geo_link` topics, which [`LinkPositions`] takes.
    linked: Vec<PartitionPositions>,
    /// See [`GeoPositionsReport::read_links`].
    read_links: BTreeSet<LinkLog>,
}

/// The positions that a geo peer publishes, for the partitions of one shard.
#[derive(Debug, Clone, Default)]
pub struct PeerPositions {
    /// The `[geo] origin` of the peer that published the positions.
    pub origin: String,
    /// `(namespace, created revision, positions)` of each partition, the
    /// highest of the peer's nodes for each holder.
    pub partitions: Vec<(IggyNamespace, u64, BTreeMap<PositionHolder, GeoPosition>)>,
    /// The positions came over the link, for the logs of `geo_link` topics.
    /// They cover the partitions they list, with no positions for one the
    /// peer holds none of. Otherwise they came from the peer's store, for
    /// the logs of `geo` topics, and cover every partition of those.
    pub linked: bool,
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
    /// The rounds that the round shard runs.
    publisher: RefCell<Publisher>,
}

/// What the group polls of the partitions here wait for after the node
/// started.
#[derive(Default)]
struct ResumeGate {
    /// The wait ended for every partition: its timeout passed.
    over: bool,
    /// Per partition, the peers whose positions the partition weighed as
    /// their primary since the node started.
    weighed: BTreeMap<IggyNamespace, BTreeSet<String>>,
    /// The partitions whose wait ended: every peer weighed and the
    /// adoptions committed.
    resumed: BTreeSet<IggyNamespace>,
}

#[derive(Default)]
struct Publisher {
    rounds: u64,
    round: Option<Round>,
    /// When rounds start, on the bus's monotonic clock.
    pacing: RoundPacing,
    /// What the node's store holds of each log, as this node stored it.
    stored: BTreeMap<PositionsKey, LogPositions>,
    /// The logs this node may have an object of, until it deletes it: those
    /// it stored and those a round found held, whose object an earlier run
    /// may have stored.
    seen: BTreeSet<GeoLog>,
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
    /// The reports of the round shard and of the shards above it, in shard
    /// order.
    reports: Vec<Option<GeoPositionsReport>>,
    /// The shards whose reports carry held commits, which learn what the
    /// store took.
    carrying: BTreeSet<u16>,
    /// What the shards reported, once all did and the store task runs.
    found: Option<RoundSummary>,
}

impl Round {
    fn take_positions(&mut self) -> (RoundSummary, Vec<PartitionPositions>) {
        let mut summary = RoundSummary::default();
        let mut linked = Vec::new();
        for report in self.reports.iter_mut().filter_map(Option::take) {
            linked.extend(report.linked);
            for partition in report.partitions {
                let _: Option<PartitionPositions> = summary
                    .logs
                    .entry(partition.log.clone())
                    .or_default()
                    .partitions
                    .insert(partition.partition_id, partition);
            }
        }
        (summary, linked)
    }

    /// The logs of `geo_link` topics that every shard read, see
    /// [`GeoPositionsReport::read_links`]. A log that a shard did not scan,
    /// as one that its metadata did not hold yet, is not among them.
    fn take_read_links(&mut self) -> BTreeSet<LinkLog> {
        let mut reports = self.reports.iter_mut().flatten();
        let mut read = reports
            .next()
            .map_or_default(|report| std::mem::take(&mut report.read_links));
        for report in reports {
            read.retain(|link| report.read_links.contains(link));
        }
        read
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

    /// The shard that runs the node's rounds, the lowest one that owns
    /// partitions. Only it and the shards above it report to the rounds. On
    /// a node that keeps its partitions off shard 0, the round that an offset
    /// store waits for so does not wait for the metadata plane there.
    /// The round shard owns partitions, so a round puts its objects in a job
    /// class of its own, [`iggy_object_store::TierJobClass::PositionsUpload`],
    /// and a round of many logs does not delay the fresh uploads of its
    /// producers.
    #[must_use]
    pub const fn geo_round_shard(&self) -> u16 {
        self.partition_shards.first_owner()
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
        // No position of a retired peer comes again, so none is waited for.
        let weighed = gate.weighed.get(&namespace);
        let weighed_by = |peer: &String| weighed.is_some_and(|weighed| weighed.contains(peer));
        let weighed_all = if self.is_link_namespace(namespace) {
            let retired = self.retired_origins();
            settings
                .link_peers
                .iter()
                .all(|peer| weighed_by(peer) || retired.contains(peer))
        } else {
            let peer_stores = self.peer_stores();
            settings.peers.iter().all(|peer| {
                weighed_by(peer) || peer_stores.get(peer).is_some_and(PeerStore::retired)
            })
        };
        if weighed_all && !self.geo_positions.in_flight.borrow().contains(&namespace) {
            let _: Option<BTreeSet<String>> = gate.weighed.remove(&namespace);
            let _: bool = gate.resumed.insert(namespace);
            return false;
        }
        true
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
    /// position that a peer published for the reader's holder is not bound
    /// to the reader yet. The latter asks the pump for the bind.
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
        let (geo, unbound) = self
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                let geo = partition.keeps_long_term_log() || partition.peer_log().is_some();
                let unbound = partition
                    .geo_positions()
                    .filter(|positions| positions.bound_to(kind, id).is_none())
                    .and_then(|positions| {
                        let holder = self.local_holder(namespace, kind, id)?;
                        positions.get(&holder).map(|_| ())
                    })
                    .is_some();
                (geo, unbound)
            })?;
        if !geo && !self.is_link_namespace(namespace) {
            return None;
        }
        if self.geo_positions_resume_waiting(namespace) {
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

    /// Why `read` of the partition of `namespace` must wait for the
    /// positions of its readers, if it must: a poll, see
    /// [`Self::geo_position_refusal`], or a read of a group's external
    /// offsets, which the Kafka gateway sends where a Kafka group starts.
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
                group: ExternalGroupRead::Missing(_),
                ..
            } => self.geo_missing_reader_refusal(namespace),
            PartitionRead::Primary
            | PartitionRead::PrimaryNow
            | PartitionRead::DeferredPoll(_)
            | PartitionRead::SessionsRetired { .. }
            | PartitionRead::RetirementDebt { .. }
            | PartitionRead::PollOnPrimary { .. }
            | PartitionRead::UnboundPollOnPrimary { .. }
            | PartitionRead::Poll { .. }
            | PartitionRead::ConsumerOffset { .. }
            | PartitionRead::ConsumerOffsetOnPrimary { .. }
            | PartitionRead::ConsumerOffsetsOnPrimary { .. }
            | PartitionRead::GroupOffsetState { .. }
            | PartitionRead::ResolveSegmentDeleteOffset { .. } => read
                .polling_consumer()
                .and_then(|consumer| self.geo_position_refusal(namespace, consumer)),
        }
    }

    /// [`Self::geo_reader_refusal`] for a read of the external offsets of a
    /// group that this cluster does not have: only the wait for the peers'
    /// positions holds it.
    pub(crate) fn geo_missing_reader_refusal(&self, namespace: IggyNamespace) -> Option<IggyError>
    where
        M: StreamsFrontend,
    {
        let _: Rc<GeoPositionSettings> = self.geo_settings()?;
        let geo = self
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                partition.keeps_long_term_log() || partition.peer_log().is_some()
            })?;
        ((geo || self.is_link_namespace(namespace)) && self.geo_positions_resume_waiting(namespace))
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

    /// The pump's tick: start a round on the round shard when one is due,
    /// and answer the held commits that wait no longer.
    pub(crate) fn tick_geo_positions(&self)
    where
        M: StreamsFrontend,
    {
        if self.geo_positions.settings.borrow().is_none() {
            return;
        }
        if self.id == self.geo_round_shard() {
            self.start_geo_positions_round(IggyTimestamp::from(self.bus.realtime_micros()));
        }
        self.expire_geo_commits();
    }

    /// Start a round on the round shard when one is due and none runs: one
    /// of every log each publish interval, and one of the topics with held
    /// commits in between, see [`RoundPacing`]. A round that waited too long
    /// for the shards or the store is dropped, and the commits it carried go
    /// into a later one.
    pub fn start_geo_positions_round(&self, now: IggyTimestamp)
    where
        M: StreamsFrontend,
    {
        let round_shard = self.geo_round_shard();
        if self.id != round_shard {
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
        let reporting = self
            .senders
            .get(usize::from(round_shard)..)
            .unwrap_or_default();
        round_publisher.round = Some(Round {
            id,
            now,
            started_at: monotonic_now,
            scope: scope.clone(),
            skipped,
            reports: vec![None; reporting.len()],
            carrying: BTreeSet::new(),
            found: None,
        });
        drop(round_publisher);
        for sender in reporting {
            if sender
                .try_send(ShardFrame::lifecycle(LifecycleFrame::ReportGeoPositions {
                    round: id,
                    scope: scope.clone(),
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

    /// The round shard learns that `topics` have held commits, and starts
    /// their round when it may. It reads their paces first, so a topic that
    /// sets a new offset upload interval has its next round spaced by it.
    pub(crate) fn on_geo_commits_waiting(&self, topics: Vec<(usize, usize)>)
    where
        M: StreamsFrontend,
    {
        if self.id != self.geo_round_shard() {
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

    /// Stop the rounds that this shard runs: drop the one in flight and its
    /// store task.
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

    /// Answer a round of the round shard with the positions of the
    /// partitions here, of the topics in `scope` or of every log. When a
    /// primary here has commits to fold, the shard proposes the folds first
    /// and answers once they ended, so the round stores what the groups
    /// committed before it started.
    pub(crate) async fn on_report_geo_positions(
        &self,
        round: u64,
        scope: Option<Vec<(usize, usize)>>,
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
        let collected = self.collect_geo_positions(&settings, scope.as_deref(), None);
        if collected.proposals.is_empty() {
            self.send_geo_positions_report(round, scope.as_deref(), collected.led);
            return;
        }
        let pending = PendingGeoFold {
            round,
            scope,
            folded: collected.clean_primaries,
        };
        self.propose_geo_commands(collected.proposals, Some(pending))
            .await;
    }

    /// Answer a round once the folds this shard proposed for it ended.
    pub(crate) fn on_report_geo_positions_folded(
        &self,
        round: u64,
        scope: Option<&[(usize, usize)]>,
        folded: &BTreeSet<FoldedPrimary>,
    ) where
        M: RestorableMetadataStm,
    {
        let Some(settings) = self.geo_settings() else {
            return;
        };
        let collected = self.collect_geo_positions(&settings, scope, Some(folded));
        self.send_geo_positions_report(round, scope, collected.led);
    }

    /// Send the round shard the positions that the shard read just now, and
    /// mark the held commits they carry. Nothing runs between the read and
    /// the marking, so a marked commit's position is in the report.
    fn send_geo_positions_report(
        &self,
        round: u64,
        scope: Option<&[(usize, usize)]>,
        led: LedPositions,
    ) {
        let carries_held_commits = self.cover_geo_commits(round, scope, &led.stored);
        if let Some(sender) = self.senders.get(usize::from(self.geo_round_shard())) {
            // The round shard replaces a round that waited `ROUND_TIMEOUT`
            // for a report.
            let _: Option<()> = sender
                .try_send(ShardFrame::lifecycle(LifecycleFrame::GeoPositionsReported(
                    Box::new(GeoPositionsReport {
                        round,
                        shard: self.id,
                        partitions: led.stored,
                        linked: led.linked,
                        read_links: led.read_links,
                        carries_held_commits,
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
        folded: Option<&BTreeSet<FoldedPrimary>>,
    ) -> CollectedPositions
    where
        M: RestorableMetadataStm,
    {
        // Read the barrier before metadata so observing `true` happens-after
        // every commit published before storage verification finished.
        let storage_verified = self.plane.metadata().applied_frontier().storage_verified();
        let RoundMetadata { logs, groups } = self.round_logs_and_groups(settings);
        let mut led = LedPositions::default();
        let mut proposals = Vec::new();
        let mut clean_primaries = BTreeSet::new();
        let partitions = self.plane.partitions();
        let in_flight = self.geo_positions.in_flight.borrow();
        for (local, link) in &logs {
            if scope.is_some_and(|topics| !topics.contains(&(local.stream_id, local.topic_id))) {
                continue;
            }
            let (local_groups, next_group_id) = groups
                .get(&(local.stream_id, local.topic_id))
                .map_or((&[][..], 0), |(groups, next_group_id)| {
                    (groups.as_slice(), *next_group_id)
                });
            let mut read = storage_verified;
            for (partition_id, namespace, created_revision) in &local.partitions {
                let Some(partition) = partitions
                    .get_by_ns(namespace)
                    .filter(|partition| partition.created_revision() == *created_revision)
                else {
                    // Boot builds the replicas once the storage is verified,
                    // and a replica of another revision is replaced later.
                    read = read
                        && (link.is_none() || !self.awaits_replica(*namespace, *created_revision));
                    continue;
                };
                let Some(positions) = partition.geo_positions() else {
                    continue;
                };
                if self.stored_partition_revision(*namespace) != Some(*created_revision) {
                    // A staging learner or a retained donor copy outside the
                    // committed replica set cannot lead the partition.
                    continue;
                }
                if !partition.state_machines_current() {
                    // A replica that looks for its view, as after a restart,
                    // may lead the partition once it finds it. A normal
                    // follower already has a primary on another node, and a
                    // copy awaiting state transfer for missing local data
                    // cannot elect or lead until transfer finishes.
                    let consensus = partition.consensus();
                    read = read
                        && (partition.requires_state_transfer()
                            || (consensus.is_normal() && consensus.is_follower()));
                    continue;
                }
                let primary_key = (*namespace, *created_revision, partition.consensus().view());
                if in_flight.contains(namespace) {
                    // A fold or peer adoption is already running for this
                    // partition, so its positions do not hold that commit yet.
                    read = false;
                } else {
                    let notes = partition.geo_notes(local_groups, next_group_id);
                    if notes.is_empty() {
                        if link.is_some() {
                            let _: bool = clean_primaries.insert(primary_key);
                        }
                    } else {
                        if folded.is_some_and(|folded| !folded.contains(&primary_key)) {
                            read = false;
                        }
                        proposals.push((*namespace, NOTE_GEO_POSITIONS, encode_notes(&notes)));
                    }
                }
                let found = if link.is_some() {
                    &mut led.linked
                } else {
                    &mut led.stored
                };
                found.push(PartitionPositions {
                    log: local.log.clone(),
                    partition_id: *partition_id,
                    namespace: *namespace,
                    positions: positions
                        .entries()
                        .iter()
                        .map(|(holder, entry)| (holder.clone(), entry.position))
                        .collect(),
                });
            }
            if read && let Some(link) = link {
                let _: bool = led.read_links.insert(link.clone());
            }
        }
        CollectedPositions {
            led,
            proposals,
            clean_primaries,
        }
    }

    /// Snapshot every geo and `geo_link` log held here with each topic's
    /// local groups and `next_consumer_group_id` from one metadata read.
    fn round_logs_and_groups(&self, settings: &GeoPositionSettings) -> RoundMetadata
    where
        M: RestorableMetadataStm,
    {
        let own_cluster_uid = self.own_cluster_uid();
        self.plane.metadata().mux_stm.streams().read(|inner| {
            let logs: Vec<(LocalLog, Option<LinkLog>)> = local_logs(inner, &settings.origin)
                .into_iter()
                .map(|local| (local, None))
                .chain(
                    link_logs(inner, &settings.origin, own_cluster_uid)
                        .into_iter()
                        .map(|linked| (linked.local, Some(linked.link))),
                )
                .collect();
            let groups = logs
                .iter()
                .filter_map(|(local, link)| {
                    let topic = inner
                        .items
                        .get(local.stream_id)?
                        .topics
                        .get(local.topic_id)?;
                    let mut groups = topic_groups(topic);
                    if link.is_some() {
                        groups.retain(|group| !is_link_group_name(&group.name));
                    }
                    Some((
                        (local.stream_id, local.topic_id),
                        (groups, topic.next_consumer_group_id),
                    ))
                })
                .collect();
            RoundMetadata { logs, groups }
        })
    }

    /// Whether this shard builds a replica of the partition of `namespace`
    /// at its current revision `created_revision`: the partition hashes
    /// here, this node stores it, and recovery did not refuse that replica.
    /// A refused replica stays down until a repair, and the partition's
    /// primary on another node answers for it.
    fn awaits_replica(&self, namespace: IggyNamespace, created_revision: u64) -> bool
    where
        M: StreamsFrontend,
    {
        self.partition_shards.shard_for(&namespace) == self.id
            && self.stored_partition_revision(namespace).is_some()
            && self.plane.partitions().failed_revision(&namespace) != Some(created_revision)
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
        if self.geo_settings().is_none()
            || self.geo_positions.in_flight.borrow().contains(&namespace)
        {
            return;
        }
        let Some((groups, next_group_id)) = self.plane.metadata().mux_stm.streams().read(|inner| {
            let stream = inner.items.get(namespace.stream_id())?;
            let topic = stream.topics.get(namespace.topic_id())?;
            let mut groups = topic_groups(topic);
            if holds_link_log(stream, topic) {
                groups.retain(|group| !is_link_group_name(&group.name));
            }
            Some((groups, topic.next_consumer_group_id))
        }) else {
            return;
        };
        let notes = {
            let partitions = self.plane.partitions();
            let Some(partition) = partitions
                .get_by_ns(&namespace)
                .filter(|partition| partition.state_machines_current())
            else {
                return;
            };
            partition.geo_notes(&groups, next_group_id)
        };
        if !notes.is_empty() {
            self.propose_geo_commands(
                vec![(namespace, NOTE_GEO_POSITIONS, encode_notes(&notes))],
                None,
            )
            .await;
        }
    }

    /// Commit the positions of a geo peer that win over the partitions'
    /// own, on the partitions whose primary is here. Each of those weighed
    /// the peer's positions for the resume wait, including one the peer
    /// published nothing for. Positions that came over the link reach only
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
        let linked = found.linked;
        let handed: BTreeMap<IggyNamespace, (u64, BTreeMap<PositionHolder, GeoPosition>)> = found
            .partitions
            .into_iter()
            .map(|(namespace, created_revision, positions)| {
                let positions = if linked {
                    without_link_holders(positions)
                } else {
                    positions
                };
                (namespace, (created_revision, positions))
            })
            .collect();
        let (logs, groups) = self.adopting_logs(&settings, linked);
        let none = BTreeMap::new();
        let mut proposals = Vec::new();
        let mut weighed = Vec::new();
        let mut current = Vec::new();
        let mut adopted = 0;
        {
            let partitions = self.plane.partitions();
            for local in &logs {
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
                        .filter(|partition| partition.state_machines_current())
                    else {
                        continue;
                    };
                    current.push(*namespace);
                    if self.geo_positions.in_flight.borrow().contains(namespace) {
                        continue;
                    }
                    let peer = handed
                        .get(namespace)
                        .filter(|(revision, _)| revision == created_revision)
                        .map_or(&none, |(_, positions)| positions);
                    let waiting = self.geo_positions_resume_waiting(*namespace);
                    let adoptions = partition.geo_adoptions(local_groups, peer, waiting);
                    if !adoptions.is_empty() {
                        adopted += adoptions.len();
                        proposals.push((
                            *namespace,
                            ADOPT_GEO_POSITIONS,
                            encode_adoptions(&adoptions),
                        ));
                    }
                    if waiting {
                        weighed.push(*namespace);
                    }
                }
            }
        }
        if adopted > 0 {
            self.metrics
                .record_peer_positions_adopted(&found.origin, adopted);
        }
        {
            let mut gate = self.geo_positions.gate.borrow_mut();
            for namespace in weighed {
                let _: bool = gate
                    .weighed
                    .entry(namespace)
                    .or_default()
                    .insert(found.origin.clone());
            }
        }
        self.propose_geo_commands(proposals, None).await;
        let waiting = current
            .into_iter()
            .any(|namespace| self.geo_positions_resume_waiting(namespace));
        self.metrics.set_positions_resume_waiting(waiting);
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
    /// When `then` is given, it goes to this shard's pump once every
    /// partition's replies came or timed out, carrying the primaries whose
    /// fold committed, at once when there was nothing to propose.
    async fn propose_geo_commands(&self, proposals: Vec<GeoProposal>, then: Option<PendingGeoFold>)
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
        for (namespace, kind, payloads) in proposals {
            let requests = {
                let partitions = self.plane.partitions();
                let Some(partition) = partitions.get_by_ns(&namespace) else {
                    continue;
                };
                let first = self.geo_positions.requests.get().wrapping_add(1);
                match partition.geo_position_requests(kind, &payloads, first) {
                    Ok(requests) => {
                        self.geo_positions
                            .requests
                            .set(first.wrapping_add(requests.len() as u64));
                        requests
                    }
                    Err(error) => {
                        tracing::warn!(
                            shard = self.id,
                            namespace_raw = namespace.inner(),
                            %error,
                            "cannot encode the consumer group positions of a partition"
                        );
                        continue;
                    }
                }
            };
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
                let mut all_committed = true;
                let mut committed_key = None;
                for receiver in replies {
                    // Any reply, closed channel or timeout ends the wait, but
                    // only committed replies mark the partition folded.
                    let outcome = bus_timeout(&bus, COMMAND_REPLY_TIMEOUT, receiver.recv()).await;
                    let committed = match outcome {
                        Some(Ok(Some(reply))) => reply
                            .try_into_typed::<ReplyHeader>()
                            .ok()
                            .filter(|reply| reply.header().has_committed_result())
                            .map(|reply| {
                                let header = reply.header();
                                (namespace, header.partition_incarnation, header.view)
                            }),
                        _ => None,
                    };
                    if let Some(key) = committed {
                        committed_key = Some(key);
                    } else {
                        all_committed = false;
                    }
                }
                if all_committed
                    && let Some(key) = committed_key
                    && let Some(pending) = then.borrow_mut().as_mut()
                {
                    let _: bool = pending.folded.insert(key);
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
        let Some(answer) = usize::from(shard_report.shard)
            .checked_sub(usize::from(self.geo_round_shard()))
            .and_then(|index| reporting_round.reports.get_mut(index))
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
        let read_links = reporting_round.take_read_links();
        let (summary, linked) = reporting_round.take_positions();
        let round_id = reporting_round.id;
        let now = reporting_round.now;
        let every_log = reporting_round.scope.is_none();
        let skipped = std::mem::take(&mut reporting_round.skipped);
        let replica = self.partition_consensus.self_replica_id;
        let settings = self.geo_settings();
        let own_cluster_uid = self.own_cluster_uid();
        let (held, skipped_logs, held_links) =
            settings.as_ref().map_or_else(Default::default, |settings| {
                self.plane.metadata().mux_stm.streams().read(|inner| {
                    let mut held = BTreeSet::new();
                    let mut skipped_logs = BTreeSet::new();
                    for local in local_logs(inner, &settings.origin) {
                        if skipped.contains(&(local.stream_id, local.topic_id)) {
                            let _: bool = skipped_logs.insert(local.log.clone());
                        }
                        let _: bool = held.insert(local.log);
                    }
                    let held_links: BTreeSet<LinkLog> =
                        link_logs(inner, &settings.origin, own_cluster_uid)
                            .into_iter()
                            .map(|log| log.link)
                            .collect();
                    (held, skipped_logs, held_links)
                })
            });
        // A round of every log reads every partition the node leads, so only
        // its positions replace what a peer reads of this node.
        if every_log && let Some(settings) = &settings {
            let unread: BTreeSet<LinkLog> = held_links.difference(&read_links).cloned().collect();
            settings
                .link_positions
                .record(link_round(linked, &held_links), &held_links, &unread);
        }
        publisher.seen.extend(held.iter().cloned());
        let (mut puts, mut deletes) =
            store_plan(&publisher.stored, &publisher.seen, &summary, replica, &held);
        // Their logs wait for the rounds of their own publish interval.
        puts.retain(|(key, _)| !skipped_logs.contains(&key.log));
        // A round of the topics with held commits answers them sooner, and
        // leaves the deletes to the rounds of every log.
        if !every_log {
            deletes.clear();
        }
        let Some(round) = publisher.round.as_mut() else {
            return;
        };
        round.found = Some(summary);
        let objects = self.topic_objects();
        let sender = self.senders.get(self.id as usize).cloned();
        if objects.is_none() || sender.is_none() || (puts.is_empty() && deletes.is_empty()) {
            drop(publisher);
            self.on_positions_stored(FinishedPositionsStore {
                round: round_id,
                stored: Vec::new(),
                failed: puts.into_iter().map(|(key, _)| key).collect(),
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
            objects,
            sender,
            (round_id, now),
            puts,
            deletes,
            token,
        ));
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
            let _: bool = publisher.seen.insert(key.log.clone());
            let _: Option<LogPositions> = publisher.stored.insert(key, positions);
        }
        for _ in &finished.failed {
            self.metrics.record_positions_stored(false);
        }
        for key in finished.deleted {
            let _: bool = publisher.seen.remove(&key.log);
            let _: Option<LogPositions> = publisher.stored.remove(&key);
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

/// The commands of one partition: its namespace, their kind and payloads.
type GeoProposal = (
    IggyNamespace,
    partitions::state_machine::CommandKind,
    Vec<Vec<u8>>,
);

/// Count one proposal of a batch as ended, and send the batch's frame to the
/// pump with the last one.
fn release(
    remaining: &Cell<usize>,
    then: &RefCell<Option<PendingGeoFold>>,
    own: Option<&TaggedSender>,
) {
    remaining.set(remaining.get().saturating_sub(1));
    if remaining.get() == 0
        && let (Some(pending), Some(sender)) = (then.borrow_mut().take(), own)
    {
        // Only a round's report waits here: the round shard replaces a round
        // that waited `ROUND_TIMEOUT` for it.
        let frame = ShardFrame::lifecycle(LifecycleFrame::ReportGeoPositionsFolded {
            round: pending.round,
            scope: pending.scope,
            folded: pending.folded,
        });
        let _: Option<()> = sender.try_send(frame).ok();
    }
}

/// What a round stores: the object of each log in which a partition this
/// node leads holds other positions than the node stored last, and the
/// delete of the node's object of each log in `seen` the cluster no longer
/// holds.
///
/// An object keeps the partitions the node stopped leading as it stored
/// them: positions only rise, so the new primary's win at the peers.
fn store_plan(
    stored: &BTreeMap<PositionsKey, LogPositions>,
    seen: &BTreeSet<GeoLog>,
    summary: &RoundSummary,
    replica: u8,
    held: &BTreeSet<GeoLog>,
) -> (Vec<(PositionsKey, LogPositions)>, Vec<PositionsKey>) {
    let mut puts = Vec::new();
    for (log, found) in &summary.logs {
        let key = PositionsKey {
            log: log.clone(),
            replica,
        };
        let last = stored.get(&key);
        if holds(last, found) {
            continue;
        }
        let mut positions = last.cloned().unwrap_or_default();
        positions.extend(
            found
                .partitions
                .iter()
                .map(|(partition_id, partition)| (*partition_id, partition.positions.clone())),
        );
        puts.push((key, positions));
    }
    let deletes = seen
        .iter()
        .filter(|log| !held.contains(*log))
        .map(|log| PositionsKey {
            log: log.clone(),
            replica,
        })
        .collect();
    (puts, deletes)
}

/// What a round found of the logs of `geo_link` topics, by log: `held`
/// names the `cluster_uid` that writes each.
fn link_round(
    found: Vec<PartitionPositions>,
    held: &BTreeSet<LinkLog>,
) -> BTreeMap<LinkLog, LogPositions> {
    let uids: BTreeMap<&GeoLog, &LinkLog> = held.iter().map(|link| (&link.log, link)).collect();
    let mut round: BTreeMap<LinkLog, LogPositions> = held
        .iter()
        .map(|link| (link.clone(), LogPositions::new()))
        .collect();
    for partition in found {
        let Some(link) = uids.get(&partition.log) else {
            continue;
        };
        if let Some(positions) = round.get_mut(*link) {
            let _: Option<BTreeMap<PositionHolder, GeoPosition>> =
                positions.insert(partition.partition_id, partition.positions);
        }
    }
    round
}

/// Whether `stored`, what the node's object of a log holds, holds what
/// `found` found of the partitions the node leads.
fn holds(stored: Option<&LogPositions>, found: &LogRound) -> bool {
    found.partitions.iter().all(|(partition_id, partition)| {
        stored.and_then(|stored| stored.get(partition_id)) == Some(&partition.positions)
    })
}

/// Store the objects of a round whose positions changed and delete those of
/// logs this cluster no longer holds, then hand the outcome to the round
/// shard.
async fn store_positions(
    objects: Rc<dyn TopicObjects>,
    sender: TaggedSender,
    (round, now): (u64, IggyTimestamp),
    puts: Vec<(PositionsKey, LogPositions)>,
    deletes: Vec<PositionsKey>,
    token: TierScopeToken,
) {
    let mut finished = FinishedPositionsStore {
        round,
        stored: Vec::new(),
        failed: Vec::new(),
        deleted: Vec::new(),
    };
    let mut stores = Vec::with_capacity(puts.len());
    let mut puts_in_flight = Vec::with_capacity(puts.len());
    for (index, (key, positions)) in puts.into_iter().enumerate() {
        // The puts submitted so far go on meanwhile.
        if index > 0 && index.is_multiple_of(PUTS_PER_YIELD) {
            yield_now().await;
        }
        if token.is_cancelled() {
            return;
        }
        let object = PositionsObject {
            key: key.clone(),
            published_at: now.as_micros(),
            partitions: positions,
        };
        match object.encode() {
            Ok(body) => {
                puts_in_flight.push(objects.put_positions(key.clone(), body, token.clone()));
                stores.push((key, object.partitions));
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
    if token.is_cancelled() {
        return;
    }
    for ((key, positions), outcome) in stores.into_iter().zip(outcomes) {
        match outcome {
            Ok(Ok(())) => finished.stored.push((key, positions)),
            _ => finished.failed.push(key),
        }
    }
    for key in deletes {
        if token.is_cancelled() {
            return;
        }
        if matches!(
            objects.delete_positions(key.clone(), token.clone()).await,
            Ok(Ok(()))
        ) {
            finished.deleted.push(key);
        }
    }
    if token.is_cancelled() {
        return;
    }
    // The round shard replaces a round that waited `ROUND_TIMEOUT` for its
    // store.
    let _: Option<()> = sender
        .try_send(ShardFrame::lifecycle(LifecycleFrame::GeoPositionsStored(
            Box::new(finished),
        )))
        .ok();
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}

/// Let the other tasks of the shard run before the caller goes on.
async fn yield_now() {
    let mut yielded = false;
    poll_fn(|context| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            context.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;

    use futures::channel::oneshot;
    use iggy_object_store::{
        KeyLayout, MemoryStore, PositionValue, TierExecutor, TierJobHandle, TierJobRequest,
    };
    use partitions::ExecutorTopicObjects;

    use super::*;

    #[derive(Clone, Default)]
    struct GatedExecutor {
        store: Rc<MemoryStore>,
        submitted: Rc<Cell<usize>>,
        gates: Rc<RefCell<Vec<oneshot::Sender<()>>>>,
    }

    impl GatedExecutor {
        fn release_all(&self) {
            for gate in self.gates.borrow_mut().drain(..) {
                let _: Option<()> = gate.send(()).ok();
            }
        }
    }

    impl TierExecutor for GatedExecutor {
        type Store = MemoryStore;

        fn submit<T, F, Fut>(&self, request: TierJobRequest, job: F) -> TierJobHandle<T>
        where
            T: 'static,
            F: FnOnce(Rc<Self::Store>) -> Fut + 'static,
            Fut: Future<Output = T> + 'static,
        {
            self.submitted.set(self.submitted.get() + 1);
            let store = Rc::clone(&self.store);
            let (release, released) = oneshot::channel();
            self.gates.borrow_mut().push(release);
            let scope = request.scope().clone();
            TierJobHandle::new(async move {
                let work = async move {
                    let _: Option<()> = released.await.ok();
                    job(store).await
                };
                scope.run_until_cancelled(work).await
            })
        }
    }

    fn log(topic_id: u64) -> GeoLog {
        GeoLog {
            origin: "dc-a".to_owned(),
            stream_id: 1,
            topic_id,
            created_revision: 9,
        }
    }

    fn billing_at(offset: u64) -> BTreeMap<PositionHolder, GeoPosition> {
        BTreeMap::from([(
            PositionHolder::Group("billing".to_owned()),
            GeoPosition {
                reset: 0,
                value: PositionValue::Offset(offset),
            },
        )])
    }

    /// A log of which the node leads the partitions of `led`, each with the
    /// group at an offset.
    fn found_led(topic_id: u64, led: &[(u32, u64)]) -> (GeoLog, LogRound) {
        let partitions = led
            .iter()
            .map(|(partition_id, offset)| {
                (
                    *partition_id,
                    PartitionPositions {
                        log: log(topic_id),
                        partition_id: *partition_id,
                        namespace: IggyNamespace::new(
                            1,
                            usize::try_from(topic_id).expect("a topic id"),
                            usize::try_from(*partition_id).expect("a partition id"),
                        ),
                        positions: billing_at(*offset),
                    },
                )
            })
            .collect();
        (log(topic_id), LogRound { partitions })
    }

    fn found(topic_id: u64, offset: u64) -> (GeoLog, LogRound) {
        found_led(topic_id, &[(0, offset)])
    }

    fn key(topic_id: u64) -> PositionsKey {
        PositionsKey {
            log: log(topic_id),
            replica: 0,
        }
    }

    fn plan(
        stored: &BTreeMap<PositionsKey, LogPositions>,
        summary: &RoundSummary,
        held: &BTreeSet<GeoLog>,
    ) -> (Vec<(PositionsKey, LogPositions)>, Vec<PositionsKey>) {
        let seen = stored.keys().map(|key| key.log.clone()).collect();
        store_plan(stored, &seen, summary, 0, held)
    }

    fn stored_of(summary: &RoundSummary) -> BTreeMap<PositionsKey, LogPositions> {
        let (puts, _) = plan(&BTreeMap::new(), summary, &BTreeSet::new());
        puts.into_iter().collect()
    }

    #[test]
    fn given_unchanged_positions_when_planning_a_round_should_store_nothing() {
        let summary = RoundSummary {
            logs: BTreeMap::from([found(1, 10), found(2, 20)]),
        };
        let stored = stored_of(&summary);
        let held = BTreeSet::from([log(1), log(2)]);

        let (puts, deletes) = plan(&stored, &summary, &held);

        assert_eq!(puts, []);
        assert_eq!(deletes, []);
    }

    #[test]
    fn given_one_changed_log_when_planning_a_round_should_store_only_that_one() {
        let stored = stored_of(&RoundSummary {
            logs: BTreeMap::from([found(1, 10), found(2, 20)]),
        });
        let summary = RoundSummary {
            logs: BTreeMap::from([found(1, 10), found(2, 21)]),
        };
        let held = BTreeSet::from([log(1), log(2)]);

        let (puts, deletes) = plan(&stored, &summary, &held);

        assert_eq!(
            puts.iter()
                .map(|(key, _)| key.log.topic_id)
                .collect::<Vec<_>>(),
            [2]
        );
        assert_eq!(deletes, []);
    }

    #[test]
    fn given_a_log_this_cluster_no_longer_holds_when_planning_a_round_should_delete_its_object() {
        let stored = stored_of(&RoundSummary {
            logs: BTreeMap::from([found(1, 10), found(2, 20)]),
        });
        let summary = RoundSummary {
            logs: BTreeMap::from([found(1, 10)]),
        };

        let (puts, deletes) = plan(&stored, &summary, &BTreeSet::from([log(1)]));

        assert_eq!(puts, []);
        assert_eq!(deletes, [key(2)]);
        let (_, kept) = plan(&stored, &summary, &BTreeSet::from([log(1), log(2)]));
        assert_eq!(kept, [], "a log that still exists keeps its object");
    }

    #[test]
    fn given_a_log_the_node_held_without_storing_when_the_cluster_drops_it_should_delete_the_nodes_object()
     {
        let seen = BTreeSet::from([log(1), log(2)]);
        let summary = RoundSummary {
            logs: BTreeMap::from([found_led(1, &[])]),
        };

        let (puts, deletes) = store_plan(
            &BTreeMap::new(),
            &seen,
            &summary,
            0,
            &BTreeSet::from([log(1)]),
        );

        assert_eq!(
            puts,
            [],
            "a node that leads nothing of a log stores nothing"
        );
        assert_eq!(
            deletes,
            [key(2)],
            "an object of an earlier run goes with its log"
        );
    }

    #[test]
    fn given_partitions_the_node_only_follows_when_planning_a_round_should_store_nothing() {
        let summary = RoundSummary {
            logs: BTreeMap::from([found_led(1, &[])]),
        };
        let held = BTreeSet::from([log(1)]);

        let (fresh, _) = plan(&BTreeMap::new(), &summary, &held);
        let earlier = stored_of(&RoundSummary {
            logs: BTreeMap::from([found_led(1, &[(0, 10), (1, 20)])]),
        });
        let (left, _) = plan(&earlier, &summary, &held);

        assert_eq!(fresh, [], "no object for a log the node never led");
        assert_eq!(left, [], "the object of a former leader stays as it was");
    }

    #[test]
    fn given_a_partition_the_node_stopped_leading_when_another_one_changes_should_keep_it_in_the_object()
     {
        let stored = stored_of(&RoundSummary {
            logs: BTreeMap::from([found_led(1, &[(0, 10), (1, 20)])]),
        });
        let summary = RoundSummary {
            logs: BTreeMap::from([found_led(1, &[(1, 21)])]),
        };

        let (puts, _) = plan(&stored, &summary, &BTreeSet::from([log(1)]));

        assert_eq!(
            puts,
            [(
                key(1),
                BTreeMap::from([(0, billing_at(10)), (1, billing_at(21))])
            )]
        );
    }

    #[test]
    fn given_a_partition_the_node_starts_leading_with_unchanged_positions_when_planning_a_round_should_store_it()
     {
        let stored = stored_of(&RoundSummary {
            logs: BTreeMap::from([found_led(1, &[(1, 20)])]),
        });
        let summary = RoundSummary {
            logs: BTreeMap::from([found_led(1, &[(0, 10), (1, 20)])]),
        };
        let held = BTreeSet::from([log(1)]);

        let (puts, _) = plan(&stored, &summary, &held);
        let (first, _) = plan(&BTreeMap::new(), &summary, &held);

        assert_eq!(
            puts,
            [(
                key(1),
                BTreeMap::from([(0, billing_at(10)), (1, billing_at(20))])
            )]
        );
        assert_eq!(first.len(), 1, "a node's first round stores what it leads");
    }

    #[compio::test]
    async fn given_a_round_of_many_logs_when_it_stores_them_should_let_the_shard_run_between_batches()
     {
        let logs = 2 * PUTS_PER_YIELD + 1;
        let executor = GatedExecutor::default();
        let objects = Rc::new(ExecutorTopicObjects::new(
            executor.clone(),
            KeyLayout::new("iggy").unwrap(),
        ));
        let (sender, inbox, _) = crate::shard_channel(1, 1, 1);
        let puts: Vec<_> = (1..=u64::try_from(logs).unwrap())
            .map(|topic_id| (key(topic_id), BTreeMap::from([(0, billing_at(topic_id))])))
            .collect();
        let scope = TierScope::new();
        let mut storing = pin!(store_positions(
            Rc::clone(&objects) as Rc<dyn TopicObjects>,
            sender,
            (1, IggyTimestamp::now()),
            puts,
            Vec::new(),
            scope.token(),
        ));

        assert!(futures::poll!(storing.as_mut()).is_pending());
        assert_eq!(
            executor.submitted.get(),
            PUTS_PER_YIELD,
            "the shard runs its other tasks after the first batch"
        );
        assert_eq!(executor.store.len(), 0);

        assert!(futures::poll!(storing.as_mut()).is_pending());
        assert_eq!(
            executor.submitted.get(),
            2 * PUTS_PER_YIELD,
            "the shard yields again after the second batch"
        );
        assert_eq!(executor.store.len(), 0);

        assert!(futures::poll!(storing.as_mut()).is_pending());
        assert_eq!(
            executor.submitted.get(),
            logs,
            "every put is submitted before waiting for any of them to finish"
        );
        assert_eq!(executor.gates.borrow().len(), logs);
        assert_eq!(executor.store.len(), 0);

        executor.release_all();
        storing.await;

        assert_eq!(executor.store.len(), logs);
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::GeoPositionsStored(finished))) =
            inbox.try_recv()
        else {
            panic!("the round shard learns what the store took");
        };
        assert_eq!(finished.stored.len(), logs);
        assert_eq!(finished.failed, []);
    }

    #[compio::test]
    async fn given_a_cancelled_round_when_it_yields_between_batches_should_stop_without_encoding_more_or_reporting()
     {
        let logs = 2 * PUTS_PER_YIELD + 1;
        let executor = GatedExecutor::default();
        let objects = Rc::new(ExecutorTopicObjects::new(
            executor.clone(),
            KeyLayout::new("iggy").unwrap(),
        ));
        let (sender, inbox, _) = crate::shard_channel(1, 1, 1);
        let puts: Vec<_> = (1..=u64::try_from(logs).unwrap())
            .map(|topic_id| (key(topic_id), BTreeMap::from([(0, billing_at(topic_id))])))
            .collect();
        let deletes = vec![key(99)];
        let scope = TierScope::new();
        let mut storing = pin!(store_positions(
            Rc::clone(&objects) as Rc<dyn TopicObjects>,
            sender,
            (1, IggyTimestamp::now()),
            puts,
            deletes,
            scope.token(),
        ));

        assert!(futures::poll!(storing.as_mut()).is_pending());
        assert_eq!(executor.submitted.get(), PUTS_PER_YIELD);

        scope.cancel();
        storing.await;

        assert_eq!(
            executor.submitted.get(),
            PUTS_PER_YIELD,
            "remaining batches and deletes are skipped once the round is cancelled"
        );
        assert!(
            inbox.try_recv().is_err(),
            "a cancelled round sends no stale GeoPositionsStored frame"
        );
    }
}
