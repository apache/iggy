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

//! The objects of this cluster's geo topics in its own store, which the
//! metadata primary keeps in step with committed metadata.
//!
//! Another cluster adopts a geo topic from its object, see
//! [`TopicObject`], and the primary of each of the topic's partitions takes
//! no messages before it reads the object back, see
//! [`partitions::TopicObjects`]. So the metadata primary stores the object of
//! a new geo topic on its next pass after the topic commits. It stores the
//! object again whenever what the object holds changes, as when the stream
//! is renamed or an update changes the topic's read cache settings.
//!
//! Once a minute, a sweep lists every topic object under the root:
//!
//! - It reads the object of each topic that committed metadata holds, and
//!   stores it again when the store holds a tombstone or other content.
//! - It turns the live object of each topic that committed metadata no
//!   longer holds into a tombstone, which records when it was written.
//! - It deletes the segments and manifests of each topic whose tombstone is
//!   older than its grace, and then the tombstone. The grace is the topic's
//!   own `tombstone_grace`, which its object records because the topic is no
//!   longer in metadata then, or else `[geo] tombstone_grace`.
//! - It lists the records of the peers that pull the `geo_link` topics, see
//!   [`iggy_object_store::record_puller`], and stores again each one that
//!   committed metadata names and the store lost.
//!
//! The store holds everything that the sweep acts on, so nothing is lost
//! when the node restarts or another node becomes the metadata primary. The
//! deletes of removed incarnations, see [`crate::incarnation_deletes`], leave
//! the partitions of geo topics to the sweep.
//!
//! Only the caught-up metadata primary writes. A deposed primary that has
//! not learned of the new view yet can still write for a moment, so a peer
//! can see the tombstone of a live topic until the next sweep repairs it. A
//! write never lowers the partition count that the store holds for the same
//! incarnation, see [`TopicObject::put_keeping_count`]: a partition added to
//! the topic takes messages once the object counts it, and a recovery of
//! this cluster from its store and the delete of the topic both read the
//! count.
//! The node reads the stores of its peers through read-only stores, see
//! [`crate::geo_peers`], and never writes to them.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::time::Duration;

use configs::geo::{GeoConfig, check_origin};
use consensus::MetadataHandle;
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{
    CompressionAlgorithm, GeoMode, IggyExpiry, IggyTimestamp, MaxTopicSize, link_group_origin,
};
use iggy_object_store::{
    ObjectStoreError, TierJobCancelled, TierScope, TierScopeToken, TopicCompression, TopicGeoMode,
    TopicKey, TopicObject, TopicRead, TopicState,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::{Stream, StreamsInner, Topic};
use partitions::TopicObjects;
use server_common::Message;
use tracing::{debug, info, warn};

use crate::shell::{ShellBus, ShellShard};
use crate::store_identity::own_cluster_uid;

/// How often the metadata primary lists the topic objects of its store.
pub const SWEEP_INTERVAL: Duration = Duration::from_mins(1);

/// The shortest time between two passes that read committed metadata. The
/// partition reconciler wakes on every commit, and a new geo topic waits at
/// most this long for its object.
const PASS_INTERVAL: Duration = Duration::from_secs(1);

/// The topic objects that the metadata primary keeps in its store.
pub struct GeoTopics {
    /// `None` on a node without an origin, which has no geo topics to
    /// publish.
    settings: Option<Settings>,
    /// Shared with the task of the pass, which records what it stored.
    state: Rc<RefCell<State>>,
}

struct Settings {
    origin: String,
    /// In microseconds.
    tombstone_grace: u64,
}

#[derive(Default)]
struct State {
    /// What this node stored of each topic, or found stored, since it became
    /// the metadata primary, with [`unstamped`] times. A pass stores only
    /// the objects that differ from it.
    stored: BTreeMap<TopicKey, TopicObject>,
    /// The pullers this node recorded since it became the metadata primary,
    /// see [`Committed::pullers`]. A pass records only the others.
    recorded: BTreeSet<(TopicKey, String)>,
    /// The task in flight with its number. Dropping the scope cancels it.
    running: Option<(u64, TierScope)>,
    /// Number of the last task this node started.
    tasks: u64,
    /// When the next pass may read committed metadata, on the bus's monotonic
    /// clock.
    next_pass_at: u64,
    /// When the next sweep is due, on the bus's monotonic clock. The first
    /// pass of a primary sweeps.
    next_sweep_at: u64,
}

impl GeoTopics {
    #[must_use]
    pub fn new(config: &GeoConfig) -> Self {
        let settings = (!config.origin.is_empty()).then(|| Settings {
            origin: config.origin.clone(),
            tombstone_grace: micros(config.tombstone_grace.get_duration()),
        });
        Self {
            settings,
            state: Rc::default(),
        }
    }

    /// Store the objects that changed, and sweep when a sweep is due, in a
    /// detached task. A pass while that task runs starts nothing. A node
    /// that is not the caught-up metadata primary forgets what it stored and
    /// stops its task: the primary that took over stores every object again.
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
        let Some(settings) = &self.settings else {
            return;
        };
        let metadata = shard.plane.metadata();
        if !metadata.is_caught_up_primary()
            || metadata
                .consensus
                .as_ref()
                .is_some_and(|consensus| !consensus.applied_view_start())
        {
            self.stop();
            return;
        }
        let (Some(objects), Some(cluster_uid)) = (shard.topic_objects(), own_cluster_uid(shard))
        else {
            return;
        };
        let mut state = self.state.borrow_mut();
        if state.running.is_some() || monotonic_now < state.next_pass_at {
            return;
        }
        state.next_pass_at = monotonic_now.saturating_add(micros(PASS_INTERVAL));
        let max_message_size = u64::try_from(shard.bus_max_message_size()).unwrap_or(u64::MAX);
        let applied_op = metadata.applied_frontier().get();
        let committed = metadata.mux_stm.streams().read(|inner| {
            let metadata_revision = applied_op.max(inner.last_applied_op());
            Committed::of(
                inner,
                settings,
                cluster_uid,
                max_message_size,
                now,
                metadata_revision,
            )
        });
        // Topics and groups come and go for as long as this node leads
        // metadata, so it forgets those that committed metadata left.
        state
            .stored
            .retain(|key, _| committed.objects.contains_key(key));
        state
            .recorded
            .retain(|puller| committed.pullers.contains(puller));
        let puts: Vec<TopicObject> = committed
            .objects
            .values()
            .filter(|object| state.stored.get(&object.key) != Some(&unstamped(object)))
            .cloned()
            .collect();
        let pullers: Vec<(TopicKey, String)> = committed
            .pullers
            .difference(&state.recorded)
            .cloned()
            .collect();
        let sweep = monotonic_now >= state.next_sweep_at;
        if puts.is_empty() && pullers.is_empty() && !sweep {
            return;
        }
        if sweep {
            state.next_sweep_at = monotonic_now.saturating_add(micros(SWEEP_INTERVAL));
        }
        let metadata_revision = committed.metadata_revision;
        let scope = TierScope::new();
        let token = scope.token();
        state.tasks += 1;
        let task = Task {
            id: state.tasks,
            objects,
            state: Rc::clone(&self.state),
            token,
            now,
        };
        state.running = Some((task.id, scope));
        drop(state);
        let tombstone_grace = settings.tombstone_grace;
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        shard.bus.spawn(async move {
            task.run(
                puts,
                pullers,
                metadata_revision,
                sweep.then_some((committed, tombstone_grace)),
            )
            .await;
        });
    }

    /// Forget what this node stored and cancel the task in flight.
    pub fn stop(&self) {
        let mut state = self.state.borrow_mut();
        *state = State {
            tasks: state.tasks,
            ..State::default()
        };
    }

    /// Whether a task of a pass is in flight.
    #[cfg(test)]
    pub fn running(&self) -> bool {
        self.state.borrow().running.is_some()
    }

    /// How many topic objects and pullers this node remembers it stored.
    #[cfg(test)]
    pub fn remembered(&self) -> (usize, usize) {
        let state = self.state.borrow();
        (state.stored.len(), state.recorded.len())
    }
}

/// One task of a pass, which stores and sweeps one object at a time.
struct Task {
    id: u64,
    objects: Rc<dyn TopicObjects>,
    state: Rc<RefCell<State>>,
    token: TierScopeToken,
    now: IggyTimestamp,
}

impl Task {
    async fn run(
        self,
        puts: Vec<TopicObject>,
        pullers: Vec<(TopicKey, String)>,
        metadata_revision: u64,
        sweep: Option<(Committed, u64)>,
    ) {
        let mut stopped = false;
        for object in puts {
            if self.put(object, metadata_revision).await.is_err() {
                stopped = true;
                break;
            }
        }
        if !stopped {
            for puller in pullers {
                if self.record_puller(puller).await.is_err() {
                    stopped = true;
                    break;
                }
            }
        }
        if !stopped && let Some((committed, tombstone_grace)) = sweep {
            // `Err` says the task's scope ended, and the task then ends the
            // same way as after a full sweep.
            let _: Option<()> = self.sweep(&committed, tombstone_grace).await.ok();
        }
        let mut state = self.state.borrow_mut();
        if state.running.as_ref().is_some_and(|(id, _)| *id == self.id) {
            state.running = None;
        }
    }

    /// Store `object` over what the store holds under its key. `Err` when
    /// the task's scope ended.
    async fn put(
        &self,
        object: TopicObject,
        metadata_revision: u64,
    ) -> Result<(), TierJobCancelled> {
        let key = object.key;
        match self
            .objects
            .put(object.clone(), metadata_revision, self.token.clone())
            .await?
        {
            Ok(()) => {
                if object.is_live() {
                    debug!(?key, "stored the object of a geo topic");
                    self.record(unstamped(&object));
                } else {
                    info!(
                        ?key,
                        "stored the tombstone of a deleted geo topic; its objects stay for the tombstone grace"
                    );
                }
            }
            Err(ObjectStoreError::PreconditionFailed { .. }) => debug!(
                ?key,
                metadata_revision,
                "skipped storing a geo topic object superseded by a newer or concurrent write"
            ),
            Err(error) => warn!(
                ?key,
                %error,
                "storing the object of a geo topic failed; a later pass stores it again"
            ),
        }
        Ok(())
    }

    /// Record in the store that a peer pulled a topic. `Err` when the task's
    /// scope ended.
    async fn record_puller(&self, puller: (TopicKey, String)) -> Result<(), TierJobCancelled> {
        let (key, origin) = puller;
        match self
            .objects
            .record_puller(key, origin.clone(), self.token.clone())
            .await?
        {
            Ok(()) => {
                info!(
                    ?key,
                    puller = %origin,
                    "recorded a peer that pulls a geo_link topic; a recovery of this cluster asks it"
                );
                let mut state = self.state.borrow_mut();
                if state.running.as_ref().is_some_and(|(id, _)| *id == self.id) {
                    let _: bool = state.recorded.insert((key, origin));
                }
            }
            Err(error) => warn!(
                ?key,
                puller = %origin,
                %error,
                "recording a peer that pulls a geo_link topic failed; a later pass records it again"
            ),
        }
        Ok(())
    }

    /// List the topic objects of the store, and bring each one in line with
    /// what committed metadata holds. `Err` when the task's scope ended.
    async fn sweep(
        &self,
        committed: &Committed,
        tombstone_grace: u64,
    ) -> Result<(), TierJobCancelled> {
        let listed = match self.objects.list(self.token.clone()).await? {
            Ok(listed) => listed,
            Err(error) => {
                warn!(%error, "listing the geo topic objects of the store failed; the next sweep lists them again");
                return Ok(());
            }
        };
        let listed_keys: BTreeSet<TopicKey> = listed.iter().copied().collect();
        for key in listed {
            let read = match self.objects.read(key, self.token.clone()).await? {
                Ok(read) => read,
                Err(error) => {
                    warn!(?key, %error, "reading a geo topic object failed; the next sweep reads it again");
                    continue;
                }
            };
            match (committed.objects.get(&key), read) {
                (Some(object), TopicRead::Found(found))
                    if unstamped(&found) == unstamped(object) =>
                {
                    self.record(unstamped(&found));
                }
                (Some(object), _) => {
                    self.put(object.clone(), committed.metadata_revision)
                        .await?;
                }
                // A topic that metadata holds and the node cannot describe
                // keeps what the store holds of it.
                (None, _) if committed.incarnations.contains(&key) => {}
                (None, TopicRead::Found(found)) => {
                    self.retire(found, committed, tombstone_grace).await?;
                }
                (None, TopicRead::Missing) => {}
                (None, TopicRead::Invalid(error)) => warn!(
                    ?key,
                    %error,
                    "a geo topic object of the store does not decode; the sweep leaves it in place"
                ),
            }
        }
        // An object can go missing behind the node's back, as when an operator
        // restores the store.
        for object in committed.objects.values() {
            if !listed_keys.contains(&object.key) {
                self.put(object.clone(), committed.metadata_revision)
                    .await?;
            }
        }
        self.restore_pullers(committed).await
    }

    /// Store again each record of a puller that committed metadata names and
    /// the store lost. A pass records a puller once per metadata primary, so
    /// without this a recovery of this cluster would miss the peer until the
    /// primary changes. `Err` when the task's scope ended.
    async fn restore_pullers(&self, committed: &Committed) -> Result<(), TierJobCancelled> {
        if committed.pullers.is_empty() {
            return Ok(());
        }
        let recorded: BTreeSet<(TopicKey, String)> = match self
            .objects
            .list_puller_records(self.token.clone())
            .await?
        {
            Ok(recorded) => recorded.into_iter().collect(),
            Err(error) => {
                warn!(
                    %error,
                    "listing the records of the peers that pull geo_link topics failed; the next \
                     sweep lists them again"
                );
                return Ok(());
            }
        };
        for (key, origin) in committed.pullers.difference(&recorded) {
            warn!(
                ?key,
                puller = %origin,
                "the store holds no record of a peer that pulls a geo_link topic; the sweep \
                 stores it"
            );
            self.record_puller((*key, origin.clone())).await?;
        }
        Ok(())
    }

    /// Act on the object of a topic that committed metadata no longer holds:
    /// write its tombstone, or delete the topic once the tombstone is older
    /// than the grace that the object records, or else `tombstone_grace`.
    async fn retire(
        &self,
        found: TopicObject,
        committed: &Committed,
        tombstone_grace: u64,
    ) -> Result<(), TierJobCancelled> {
        let key = found.key;
        let deleted_at = match found.state {
            TopicState::Live => {
                let tombstone = TopicObject {
                    cluster_uid: committed.cluster_uid,
                    ..found.into_tombstone(self.now.as_micros().max(1))
                };
                return self.put(tombstone, committed.metadata_revision).await;
            }
            TopicState::Tombstone { deleted_at } => deleted_at,
        };
        let grace = match found.tombstone_grace {
            0 => tombstone_grace,
            topic_grace => topic_grace,
        };
        if self.now.as_micros() < deleted_at.saturating_add(grace) {
            return Ok(());
        }
        match self
            .objects
            .delete_topic(key, found.partition_count, self.token.clone())
            .await?
        {
            Ok(0) => info!(
                ?key,
                "deleted the objects and the tombstone of a geo topic whose tombstone grace ended"
            ),
            Ok(left) => warn!(
                ?key,
                left,
                "some objects of a deleted geo topic were not deleted; the next sweep tries again"
            ),
            Err(error) => warn!(
                ?key,
                %error,
                "listing the objects of a deleted geo topic failed; the next sweep tries again"
            ),
        }
        Ok(())
    }

    /// Record `object` as stored, unless the task's pass is no longer the
    /// one in flight, as after the node stopped being the primary.
    fn record(&self, object: TopicObject) {
        let mut state = self.state.borrow_mut();
        if state.running.as_ref().is_some_and(|(id, _)| *id == self.id) {
            let _: Option<TopicObject> = state.stored.insert(object.key, object);
        }
    }
}

/// What committed metadata holds of the geo topics.
struct Committed {
    cluster_uid: u128,
    metadata_revision: u64,
    /// The live object of each geo topic that the node can describe, by its
    /// key.
    objects: BTreeMap<TopicKey, TopicObject>,
    /// Every incarnation that a partition of a geo topic names, which the
    /// sweep never turns into a tombstone.
    incarnations: BTreeSet<TopicKey>,
    /// Each `geo_link` topic with an object and the origin of each peer
    /// whose link group the topic holds. A peer creates that group with its
    /// first store of a position, and the store records the peer so that a
    /// recovery of this cluster asks it, see
    /// [`iggy_object_store::record_puller`].
    pullers: BTreeSet<(TopicKey, String)>,
}

impl Committed {
    fn of(
        inner: &StreamsInner,
        settings: &Settings,
        cluster_uid: u128,
        max_message_size: u64,
        now: IggyTimestamp,
        metadata_revision: u64,
    ) -> Self {
        let mut objects = BTreeMap::new();
        let mut incarnations = BTreeSet::new();
        let mut pullers = BTreeSet::new();
        for (stream_id, stream) in &inner.items {
            for (topic_id, topic) in &stream.topics {
                if !topic.is_geo() {
                    continue;
                }
                incarnations.extend(topic.partitions.iter().map(|partition| TopicKey {
                    stream_id: stream_id as u64,
                    topic_id: topic_id as u64,
                    created_revision: partition.created_revision,
                }));
                // A `geo_link` topic that does not tier keeps nothing in the
                // store, so a reader of the store has nothing to adopt or to
                // recover. Its peers learn of it over the link.
                if topic.resolved.runtime.geo_link_origin && !topic.resolved.tiered_storage {
                    continue;
                }
                if let Some(object) = topic_object(
                    (stream_id, stream),
                    (topic_id, topic),
                    settings,
                    cluster_uid,
                    max_message_size,
                    now,
                ) {
                    if topic.resolved.runtime.geo_link_origin {
                        pullers.extend(
                            topic_pullers(topic, &settings.origin)
                                .map(|origin| (object.key, origin.to_owned())),
                        );
                    }
                    let _: Option<TopicObject> = objects.insert(object.key, object);
                }
            }
        }
        Self {
            cluster_uid,
            metadata_revision,
            objects,
            incarnations,
            pullers,
        }
    }
}

/// The origins of the peers whose link groups `topic` holds, other than
/// `own_origin`. A name that is no origin a peer can have, such as one that a
/// user gave a group of their own, names no peer.
fn topic_pullers<'a>(topic: &'a Topic, own_origin: &'a str) -> impl Iterator<Item = &'a str> {
    topic
        .consumer_groups
        .values()
        .filter_map(|group| link_group_origin(&group.name))
        .filter(move |origin| *origin != own_origin && check_origin(origin).is_ok())
}

/// The live object of one geo topic. `None` for a topic without partitions,
/// whose incarnation no partition names, and for one whose partitions came
/// at different revisions, which a geo topic never has.
fn topic_object(
    (stream_id, stream): (usize, &Stream),
    (topic_id, topic): (usize, &Topic),
    settings: &Settings,
    cluster_uid: u128,
    max_message_size: u64,
    now: IggyTimestamp,
) -> Option<TopicObject> {
    let created_revision = topic.partitions.first()?.created_revision;
    if topic
        .partitions
        .iter()
        .any(|partition| partition.created_revision != created_revision)
    {
        return None;
    }
    Some(TopicObject {
        key: TopicKey {
            stream_id: stream_id as u64,
            topic_id: topic_id as u64,
            created_revision,
        },
        origin: settings.origin.clone(),
        cluster_uid,
        stream_name: stream.name.to_string(),
        topic_name: topic.name.to_string(),
        partition_count: u32::try_from(topic.partitions.len()).ok()?,
        compression: match topic.resolved.compression_algorithm {
            CompressionAlgorithm::None => TopicCompression::None,
            CompressionAlgorithm::Gzip => TopicCompression::Gzip,
        },
        max_message_size,
        message_expiry: match topic.resolved.message_expiry {
            IggyExpiry::ExpireDuration(expiry) => expiry.as_micros(),
            IggyExpiry::ServerDefault | IggyExpiry::NeverExpire => u64::MAX,
        },
        max_topic_size: match topic.resolved.max_topic_size {
            MaxTopicSize::Custom(size) => size.as_bytes_u64(),
            MaxTopicSize::ServerDefault | MaxTopicSize::Unlimited => u64::MAX,
        },
        geo_mode: match topic.resolved.geo_mode.unwrap_or_default() {
            GeoMode::Geo => TopicGeoMode::Geo,
            GeoMode::GeoTiered => TopicGeoMode::GeoTiered,
            GeoMode::GeoLink => TopicGeoMode::GeoLink,
        },
        created_at: topic.created_at.as_micros(),
        published_at: now.as_micros(),
        state: TopicState::Live,
        tombstone_grace: topic
            .resolved
            .geo_durations
            .tombstone_grace
            .map_or(0, |grace| grace.as_micros()),
        read_cache_size: topic
            .resolved
            .read_cache
            .size
            .map(|size| size.as_bytes_u64()),
        read_ahead: topic
            .resolved
            .read_cache
            .read_ahead
            .map(|bytes| bytes.as_bytes_u64()),
    })
}

/// `object` without the moment it was built at, which two objects of the same
/// content can differ in.
fn unstamped(object: &TopicObject) -> TopicObject {
    TopicObject {
        published_at: 0,
        ..object.clone()
    }
}

fn micros(duration: Duration) -> u64 {
    u64::try_from(duration.as_micros()).unwrap_or(u64::MAX)
}
