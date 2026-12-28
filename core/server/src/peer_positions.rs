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

//! The listings of the consumer group positions that the geo peers publish,
//! which carry a group's progress from one datacenter to another.
//!
//! Every `[geo] positions_poll_interval`, shard 0 of a node that leads a
//! partition of a geo or shadow topic lists `meta/positions/` in the store of
//! each peer it reads. Each node of a peer stores one object there for each
//! log in which it leads a partition, see [`PositionsObject`], so a partition
//! may be in one object or in several. Shard 0 reads the objects whose etag
//! changed since its last read, and keeps the last one of each key, so an
//! unchanged object costs no read. It then takes, for each partition and
//! group, the highest position across the peer's nodes, maps each log to the
//! topic of this cluster that holds it, and hands every shard the positions
//! of the partitions it owns, see [`shard::geo_positions::PeerPositions`]. A
//! shard that owns none gets an empty hand-out, which still tells it that the
//! peer was read.
//!
//! The listings and reads go to the peer's own tier service in its
//! housekeeping class, as the listings of its manifests do, with the same
//! back-off for a peer whose listing failed. A peer whose origin retired is
//! listed no more.
//!
//! A pass that reads an object, or finds one gone, reads the peer's identity
//! object before those reads and after them, and hands out what it read only
//! when both reads named the cluster that the node reads the peer as, see
//! [`IdentityBracket`]. Otherwise it forgets every object of the peer, so the
//! next pass reads them again.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::rc::Rc;

use configs::geo::GeoConfig;
use consensus::MetadataHandle;
use futures::future::join_all;
use iggy_binary_protocol::PrepareHeader;
use iggy_object_store::{
    GeoLog, GeoPosition, IdentityRead, KeyLayout, MAX_POSITIONS_OBJECT_LEN, ObjectRange,
    ObjectStore, ObjectStoreError, PositionHolder, PositionsKey, PositionsObject, StoreIdentity,
    TierExecutor, TierJobClass, TierJobRequest, TierScope, TierScopeToken,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::StreamsInner;
use partitions::TopicObjects;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::geo_positions::{
    GeoPositionSettings, LocalLog, PeerPositions, PeerPositionsSource, local_logs,
};
use shard::metrics::ShardMetrics;
use shard::peers::{IdentityBracket, SharedPeerStatus};
use shard::shards_table::PartitionShards;
use tracing::{debug, warn};

use crate::geo_links::NodeLinks;
use crate::peer_manifests::{NodePlace, backoff, list_all, micros};
use crate::shell::{ShellBus, ShellShard};

/// The listings of the geo peers' consumer group positions that shard 0
/// runs.
pub struct PeerPositionLister {
    /// In microseconds. `None` on a node without geo peers.
    interval: Option<u64>,
    origin: String,
    state: Rc<RefCell<State>>,
}

#[derive(Default)]
struct State {
    /// The task in flight. Dropping the scope cancels it.
    running: Option<TierScope>,
    /// When the next pass can start, in microseconds on the monotonic clock.
    next_pass_at: u64,
    /// Per origin, the listings in a row that failed and when the next one
    /// may start.
    backoff: BTreeMap<String, (u32, u64)>,
    /// Per origin, the last object read under each key, with its etag.
    objects: BTreeMap<String, Objects>,
    /// Last object read under each key in this cluster's own store, with its
    /// etag.
    own_objects: Objects,
    /// Whether this process has completed its initial own-store listing and
    /// called `seed_own_positions`.
    own_seeded: bool,
    /// Active replica sets per log observed on the last own-store scan, so a
    /// replica departure triggers a cleanup scan even when no table is crowded.
    last_active_replicas: BTreeMap<GeoLog, BTreeSet<u8>>,
}

type Objects = BTreeMap<String, (String, PositionsObject)>;

/// The positions of one partition of a log, by holder.
type PartitionPositions = BTreeMap<PositionHolder, GeoPosition>;

/// What every shard of a node needs to carry its groups' positions, `None`
/// on a node without an origin. `links` holds what the node serves of the
/// positions of `geo_link` topics.
#[must_use]
pub fn settings(config: &GeoConfig, links: &NodeLinks) -> Option<GeoPositionSettings> {
    (!config.origin.is_empty()).then(|| GeoPositionSettings {
        origin: config.origin.clone(),
        // Only a peer with a store publishes positions there. A peer that
        // this cluster only dials would hold the resume of every group for
        // positions that never come.
        peers: config
            .store_peers()
            .map(|(_, peer)| peer.origin.clone())
            .collect(),
        publish_interval: config.positions_publish_interval.get_duration(),
        offset_upload_interval: (!config.consumer_offset_upload_interval.is_zero())
            .then(|| config.consumer_offset_upload_interval.get_duration()),
        resume_timeout: config.positions_resume_timeout.get_duration(),
        link_peers: config
            .link_peers()
            .map(|(_, peer)| peer.origin.clone())
            .collect(),
        link_positions: links.positions().clone(),
    })
}

impl PeerPositionLister {
    #[must_use]
    pub fn new(config: &GeoConfig) -> Self {
        Self {
            interval: (!config.origin.is_empty())
                .then(|| micros(config.positions_poll_interval.get_duration())),
            origin: config.origin.clone(),
            state: Rc::default(),
        }
    }

    /// Start a pass of listings in a detached task, on shard 0, at most once
    /// an interval. A pass while that task runs starts nothing.
    pub fn pass<B, MJ, S, SB>(
        &self,
        shell: &Rc<ShellShard<B, MJ, S, SB>>,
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
        let mut lister_state = self.state.borrow_mut();
        if lister_state.running.is_some() || monotonic_now < lister_state.next_pass_at {
            return;
        }
        lister_state.next_pass_at = monotonic_now.saturating_add(interval);
        let (leads, retired) = shell.plane.metadata().mux_stm.streams().read(|inner| {
            (
                leads_geo_partition(inner, &self.origin, place),
                inner.retired_origins.clone(),
            )
        });
        let own_topic_objects = shell.topic_objects();
        let any_crowded = !shell.crowded_geo_partitions().is_empty();
        let need_backup_own =
            own_topic_objects.is_some() && (!lister_state.own_seeded || any_crowded);
        if !leads && !need_backup_own {
            return;
        }
        let peers = shell.peer_stores();
        let scope = TierScope::new();
        let mut reads = Vec::new();
        if leads {
            for peer in peers.iter() {
                let origin = peer.origin().to_owned();
                if retired.contains_key(&origin)
                    || lister_state
                        .backoff
                        .get(&origin)
                        .is_some_and(|(_, next_at)| monotonic_now < *next_at)
                {
                    continue;
                }
                let Some(service) = peer.service() else {
                    continue;
                };
                let objects = lister_state.objects.remove(&origin).unwrap_or_default();
                reads.push(PeerRead {
                    origin,
                    layout: peer.layout().clone(),
                    service: service.clone(),
                    token: scope.token(),
                    objects,
                    status: peer.shared_status().clone(),
                });
            }
        }
        if reads.is_empty() && own_topic_objects.is_none() {
            return;
        }
        let own_cached = std::mem::take(&mut lister_state.own_objects);
        let own_seeded = lister_state.own_seeded;
        let last_active_replicas = lister_state.last_active_replicas.clone();
        let own_token = scope.token();
        lister_state.running = Some(scope);
        drop(lister_state);
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        shell.bus.spawn(run_pass(PassContext {
            shard: Rc::clone(shell),
            state: Rc::clone(&self.state),
            origin: self.origin.clone(),
            leads,
            reads,
            own_topic_objects,
            own_token,
            own_cached,
            own_seeded,
            last_active_replicas,
            monotonic_now,
            interval,
            place,
        }));
    }

    /// Cancel the task in flight.
    pub fn stop(&self) {
        self.state.borrow_mut().running = None;
    }
}

/// Inputs moved into the spawned position-listing task.
struct PassContext<E, B, MJ, S, SB>
where
    B: MessageBus,
    MJ: JournalHandle,
{
    shard: Rc<ShellShard<B, MJ, S, SB>>,
    state: Rc<RefCell<State>>,
    origin: String,
    leads: bool,
    reads: Vec<PeerRead<E>>,
    own_topic_objects: Option<Rc<dyn TopicObjects>>,
    own_token: TierScopeToken,
    own_cached: Objects,
    own_seeded: bool,
    last_active_replicas: BTreeMap<GeoLog, BTreeSet<u8>>,
    monotonic_now: u64,
    interval: u64,
    place: NodePlace,
}

/// Own-cluster partition placement used to filter own-store views by current
/// replica set and delete objects left behind by departed replicas.
#[derive(Default)]
struct OwnPlacement {
    /// Current committed replica set of each local geo/shadow partition.
    partition_replicas: BTreeMap<IggyNamespace, BTreeSet<u8>>,
    /// Union of committed replica sets across every partition of each log.
    active_replicas: BTreeMap<GeoLog, BTreeSet<u8>>,
    /// Logs that currently have an open partition move/transition.
    logs_with_transitions: BTreeSet<GeoLog>,
    /// Logs for which this node leads at least one partition.
    led_logs: BTreeSet<GeoLog>,
    /// Static cluster replica count.
    replica_count: u8,
    /// Whether this cluster has committed any dynamic membership changes.
    has_cluster_changes: bool,
}

/// Execute one peer and own-store listing pass and hand results to shards.
async fn run_pass<E, B, MJ, S, SB>(context: PassContext<E, B, MJ, S, SB>)
where
    E: TierExecutor + Clone,
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let PassContext {
        shard,
        state,
        origin,
        leads,
        reads,
        own_topic_objects,
        own_token,
        own_cached,
        own_seeded,
        last_active_replicas,
        monotonic_now,
        interval,
        place,
    } = context;
    let (failed, read) = read_peers(reads, shard.metrics()).await;
    let crowded = shard.crowded_geo_partitions();
    let (logs, placement) = shard.plane.metadata().mux_stm.streams().read(|inner| {
        let logs = local_logs(inner, &origin);
        let placement = own_placement(inner, &logs, place);
        (logs, placement)
    });
    // Hand out peer positions immediately before any own-store I/O so adoption
    // and the resume gate never lag behind own-bucket reads.
    {
        let mut state_ref = state.borrow_mut();
        state_ref.settle_peers(failed, monotonic_now, interval);
        for (peer_origin, objects, adopted, complete) in read {
            if adopted {
                hand_out(
                    &shard,
                    &peer_origin,
                    PeerPositionsSource::PeerStore,
                    &objects,
                    complete,
                    &logs,
                    &crowded,
                    None,
                    &BTreeSet::new(),
                    place.partition_shards,
                );
            }
            let _: Option<Objects> = state_ref.objects.insert(peer_origin, objects);
        }
    }
    let crowded_logs: BTreeSet<_> = logs
        .iter()
        .filter(|local| {
            local
                .partitions
                .iter()
                .any(|(_, namespace, _)| crowded.contains(namespace))
        })
        .map(|local| &local.log)
        .collect();
    let placement_changed = leads && placement.active_replicas != last_active_replicas;
    let need_own = !own_seeded || !crowded_logs.is_empty() || placement_changed;
    let (own_objects, own_result) = match (need_own, own_topic_objects) {
        (true, Some(objects)) => {
            let own_read = read_own_store(
                objects,
                own_token,
                own_cached,
                || {
                    shard.plane.metadata().mux_stm.streams().read(|inner| {
                        let current_logs = local_logs(inner, &origin);
                        own_placement(inner, &current_logs, place)
                    })
                },
                place.self_replica_id,
                &crowded_logs,
                !own_seeded,
            )
            .await;
            (own_read.objects, Some(own_read.summary))
        }
        _ => (own_cached, None),
    };
    let mut state_ref = state.borrow_mut();
    if let Some(summary) = own_result
        && summary.listed
    {
        finish_own_store(
            &shard,
            &mut state_ref,
            &origin,
            leads,
            &crowded,
            &logs,
            &placement,
            &own_objects,
            summary,
            place.partition_shards,
        );
    }
    state_ref.own_objects = own_objects;
    state_ref.running = None;
}

async fn read_peers<E: TierExecutor + Clone>(
    reads: Vec<PeerRead<E>>,
    metrics: &ShardMetrics,
) -> (BTreeMap<String, bool>, Vec<(String, Objects, bool, bool)>) {
    let mut failed = BTreeMap::new();
    let mut read = Vec::with_capacity(reads.len());
    for peer in reads {
        let peer_origin = peer.origin.clone();
        let status = peer.status.clone();
        let pass = peer.read(metrics).await;
        let _: Option<bool> = failed.insert(peer_origin.clone(), !pass.listed);
        let adopted = pass.adopted(&status);
        let objects = if pass.listed && !adopted {
            debug!(
                origin = peer_origin,
                identity = ?pass.identity,
                "the identity object of the geo peer did not name the cluster this node \
                 reads before and after the positions it read; the next pass reads them \
                 again"
            );
            Objects::new()
        } else {
            pass.objects
        };
        read.push((peer_origin, objects, adopted, pass.complete));
    }
    (failed, read)
}

#[expect(
    clippy::too_many_arguments,
    reason = "private helper settling own-store pass state without an extra wrapper struct"
)]
fn finish_own_store<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    state: &mut State,
    origin: &str,
    leads: bool,
    crowded: &BTreeSet<IggyNamespace>,
    logs: &[LocalLog],
    placement: &OwnPlacement,
    own_objects: &Objects,
    summary: OwnStoreSummary,
    partition_shards: PartitionShards,
) where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    shard.seed_own_positions(
        own_objects
            .values()
            .map(|(etag, object)| (etag.as_str(), object)),
    );
    state.own_seeded |= summary.self_complete;
    if !crowded.is_empty() {
        let invalid_namespaces: BTreeSet<IggyNamespace> = logs
            .iter()
            .filter(|local| summary.delete_failed_logs.contains(&local.log))
            .flat_map(|local| local.partitions.iter().map(|(_, ns, _)| *ns))
            .collect();
        hand_out(
            shard,
            origin,
            PeerPositionsSource::OwnStore,
            own_objects,
            summary.all_complete,
            logs,
            crowded,
            Some(&summary.placement.partition_replicas),
            &invalid_namespaces,
            partition_shards,
        );
    }
    if leads {
        for (log, replicas) in summary.placement.active_replicas {
            if !summary.delete_failed_logs.contains(&log) {
                let _: Option<BTreeSet<u8>> = state.last_active_replicas.insert(log, replicas);
            }
        }
        state.last_active_replicas.retain(|log, _| {
            placement.active_replicas.contains_key(log) || summary.delete_failed_logs.contains(log)
        });
    }
}

/// One peer of a pass: where to read it, and what the last pass read.
struct PeerRead<E> {
    origin: String,
    layout: KeyLayout,
    service: E,
    token: TierScopeToken,
    objects: Objects,
    status: SharedPeerStatus,
}

/// What a pass read of one peer.
struct PassRead {
    /// The objects it holds after the pass.
    objects: Objects,
    /// Whether the listing succeeded.
    listed: bool,
    /// Whether the objects hold what the listing named. When a read failed,
    /// they hold the last copy of its object, or none.
    complete: bool,
    /// What the reads of the identity object around the reads of objects
    /// found, `None` when the pass found every object as the last pass left
    /// it, and read none.
    identity: Option<IdentityBracket>,
}

impl PassRead {
    /// Whether the pass may hand out what it holds: the listing succeeded,
    /// and the identity object named the cluster that `status` reads the
    /// peer as around whatever the pass read.
    fn adopted(&self, status: &SharedPeerStatus) -> bool {
        self.listed && self.identity.is_none_or(|identity| status.adopts(identity))
    }
}

impl<E: TierExecutor + Clone> PeerRead<E> {
    /// List the peer's positions and read the objects that changed. An
    /// object whose read failed keeps its last copy.
    async fn read(self, metrics: &ShardMetrics) -> PassRead {
        let Self {
            origin,
            layout,
            service,
            token,
            mut objects,
            status: _,
        } = self;
        let listed = list_all(service.clone(), token.clone(), layout.positions_prefix()).await;
        metrics.record_peer_position_request(&origin, "list", listed.is_ok());
        let keys = match listed {
            Ok(keys) => keys,
            Err(error) => {
                debug!(
                    origin,
                    error, "listing the consumer group positions of a geo peer failed"
                );
                return PassRead {
                    objects,
                    listed: false,
                    complete: false,
                    identity: None,
                };
            }
        };
        let keys: Vec<_> = keys
            .into_iter()
            .filter_map(|(key, etag)| {
                let expected = layout.parse_positions_key(&key)?;
                Some((key, etag, expected))
            })
            .collect();
        let changed = keys.len() != objects.len()
            || keys
                .iter()
                .any(|(key, etag, _)| objects.get(key).is_none_or(|(known, _)| known != etag));
        if !changed {
            return PassRead {
                objects,
                listed: true,
                complete: true,
                identity: None,
            };
        }
        let before = read_identity(&service, &token, &layout).await;
        let mut kept = Objects::new();
        let mut complete = true;
        for (key, etag, expected) in keys {
            let last = objects.remove(&key);
            if let Some((known, _)) = &last
                && *known == etag
            {
                kept.extend(last.map(|last| (key, last)));
                continue;
            }
            let request = TierJobRequest::new(TierJobClass::Housekeeping, token.clone());
            let read_key = key.clone();
            let max_len = MAX_POSITIONS_OBJECT_LEN as u64;
            let got = service
                .submit(request, move |store| async move {
                    ObjectStore::get_range(&*store, &read_key, 0..max_len + 1).await
                })
                .await;
            let decoded = match got {
                Ok(Ok(range)) => decode(&expected, range),
                Ok(Err(error)) => Err(error.to_string()),
                Err(cancelled) => Err(cancelled.to_string()),
            };
            metrics.record_peer_position_request(&origin, "get", decoded.is_ok());
            match decoded {
                Ok((stored_etag, object)) => {
                    let etag = if stored_etag.is_empty() {
                        etag
                    } else {
                        stored_etag
                    };
                    let _: Option<(String, PositionsObject)> = kept.insert(key, (etag, object));
                }
                Err(error) => {
                    debug!(
                        origin,
                        key, error, "reading consumer group positions of a geo peer failed"
                    );
                    complete = false;
                    // Its old etag makes the next pass read the object again.
                    kept.extend(last.map(|last| (key, last)));
                }
            }
        }
        let after = read_identity(&service, &token, &layout).await;
        PassRead {
            objects: kept,
            listed: true,
            complete,
            identity: Some(IdentityBracket::of(&before, &after)),
        }
    }
}

/// The positions object that `range` holds, with its etag.
fn decode(
    expected: &PositionsKey,
    range: ObjectRange,
) -> Result<(String, PositionsObject), String> {
    if range.size > MAX_POSITIONS_OBJECT_LEN as u64 {
        return Err(format!(
            "the object is {} bytes, more than {MAX_POSITIONS_OBJECT_LEN}",
            range.size
        ));
    }
    PositionsObject::decode_under(expected, &range.bytes)
        .map(|object| (range.etag, object))
        .map_err(|error| error.to_string())
}

/// One read of the peer's identity object, in the class of the pass's other
/// reads.
async fn read_identity<E: TierExecutor>(
    service: &E,
    token: &TierScopeToken,
    layout: &KeyLayout,
) -> Result<IdentityRead, ObjectStoreError> {
    let request = TierJobRequest::new(TierJobClass::Housekeeping, token.clone());
    let layout = layout.clone();
    service
        .submit(request, move |store| async move {
            StoreIdentity::read(&*store, &layout).await
        })
        .await
        .map_err(|cancelled| ObjectStoreError::Transport(cancelled.to_string()))?
}

impl State {
    /// Update peer backoff after the peer reads of a pass finish.
    fn settle_peers(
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
                    "listing the consumer group positions of a geo peer failed; groups keep the positions they hold"
                );
            }
            let next_at = monotonic_now.saturating_add(backoff(interval, failures));
            let _: Option<(u32, u64)> = self.backoff.insert(origin, (failures, next_at));
        }
    }
}

fn own_placement(inner: &StreamsInner, logs: &[LocalLog], place: NodePlace) -> OwnPlacement {
    let mut placement = OwnPlacement {
        replica_count: place.replica_count,
        has_cluster_changes: inner.cluster.revision > 0,
        ..OwnPlacement::default()
    };
    for local in logs {
        let Some(topic) = inner
            .items
            .get(local.stream_id)
            .and_then(|stream| stream.topics.get(local.topic_id))
        else {
            continue;
        };
        let mut log_replicas = BTreeSet::new();
        for partition in &topic.partitions {
            let Some(namespace) =
                IggyNamespace::try_new(local.stream_id, local.topic_id, partition.id)
            else {
                continue;
            };
            if partition.transition.is_some() {
                let _: bool = placement.logs_with_transitions.insert(local.log.clone());
            }
            let replica_set = partition.replica_set(place.replica_count);
            let members: BTreeSet<u8> = replica_set.nodes().iter().copied().collect();
            log_replicas.extend(members.iter().copied());
            let _: Option<BTreeSet<u8>> = placement.partition_replicas.insert(namespace, members);
            let view = inner
                .stats_registry
                .directory()
                .get(namespace, partition.created_revision)
                .map_or(partition.created_view, |status| status.view);
            if partition.primary_node(view, place.replica_count) == Some(place.self_replica_id) {
                let _: bool = placement.led_logs.insert(local.log.clone());
            }
        }
        let _: Option<BTreeSet<u8>> = placement
            .active_replicas
            .insert(local.log.clone(), log_replicas);
    }
    placement
}

/// The highest position of each holder across the objects of a peer's
/// nodes, by log and partition id.
#[cfg(test)]
fn merged(objects: &Objects) -> HashMap<&GeoLog, BTreeMap<u32, PartitionPositions>> {
    merged_maps_filtered(objects, |_, _, _| true).0
}

type MergedLogs<'a> = HashMap<&'a GeoLog, BTreeMap<u32, PartitionPositions>>;

fn merged_maps_filtered(
    objects: &Objects,
    mut include: impl FnMut(&GeoLog, u32, u8) -> bool,
) -> (MergedLogs<'_>, MergedLogs<'_>) {
    let mut active: MergedLogs<'_> = HashMap::new();
    let mut forgotten: MergedLogs<'_> = HashMap::new();
    for (_, object) in objects.values() {
        merge_object_map(
            &mut active,
            &object.key.log,
            object.key.replica,
            &object.partitions,
            &mut include,
        );
        merge_object_map(
            &mut forgotten,
            &object.key.log,
            object.key.replica,
            &object.forgotten,
            &mut include,
        );
    }
    (active, forgotten)
}

fn merge_object_map<'a>(
    target: &mut MergedLogs<'a>,
    log: &'a GeoLog,
    replica: u8,
    source: &BTreeMap<u32, PartitionPositions>,
    include: &mut impl FnMut(&GeoLog, u32, u8) -> bool,
) {
    let log_entry = target.entry(log).or_default();
    for (partition_id, holders) in source {
        if !include(log, *partition_id, replica) {
            continue;
        }
        let partition = log_entry.entry(*partition_id).or_default();
        for (holder, position) in holders {
            let _: &mut GeoPosition = partition
                .entry(holder.clone())
                .and_modify(|held| *held = (*held).max(*position))
                .or_insert(*position);
        }
    }
}

struct OwnStoreSummary {
    listed: bool,
    self_complete: bool,
    all_complete: bool,
    delete_failed_logs: BTreeSet<GeoLog>,
    placement: OwnPlacement,
}

struct OwnStoreRead {
    objects: Objects,
    summary: OwnStoreSummary,
}

fn is_departed_object(
    expected: &PositionsKey,
    placement: &OwnPlacement,
    self_replica_id: u8,
) -> bool {
    let replica_known = expected.replica < placement.replica_count || placement.has_cluster_changes;
    replica_known
        && expected.replica != self_replica_id
        && placement.led_logs.contains(&expected.log)
        && !placement.logs_with_transitions.contains(&expected.log)
        && placement
            .active_replicas
            .get(&expected.log)
            .is_none_or(|replicas| !replicas.contains(&expected.replica))
}

/// Seed this node's objects and compare all replicas only for logs with crowded partitions.
async fn read_own_store(
    topic_objects: Rc<dyn TopicObjects>,
    token: TierScopeToken,
    mut objects: Objects,
    fresh_placement: impl Fn() -> OwnPlacement,
    self_replica_id: u8,
    crowded_logs: &BTreeSet<&GeoLog>,
    seed: bool,
) -> OwnStoreRead {
    let keys = match topic_objects.list_positions(token.clone()).await {
        Ok(Ok(keys)) => keys,
        Ok(Err(error)) => {
            debug!(%error, "listing own consumer group positions failed");
            return OwnStoreRead::unlisted(objects, fresh_placement());
        }
        Err(_) => return OwnStoreRead::unlisted(objects, fresh_placement()),
    };
    // Recheck placement right after listing so a replica that rejoined during
    // listing is never deleted.
    let placement = fresh_placement();
    let (keys_to_load, delete_failed_logs) = partition_and_delete_departed(
        &topic_objects,
        &token,
        keys,
        &placement,
        self_replica_id,
        crowded_logs,
        seed,
    )
    .await;
    let changed = keys_to_load.len() != objects.len()
        || keys_to_load
            .iter()
            .any(|(key, etag, _)| objects.get(key).is_none_or(|(known, _)| known != etag));
    if !changed {
        return OwnStoreRead {
            objects,
            summary: OwnStoreSummary {
                listed: true,
                self_complete: true,
                all_complete: true,
                delete_failed_logs,
                placement,
            },
        };
    }
    let (kept, self_complete, all_complete) = fetch_changed_own_objects(
        &topic_objects,
        &token,
        keys_to_load,
        &mut objects,
        self_replica_id,
    )
    .await;
    OwnStoreRead {
        objects: kept,
        summary: OwnStoreSummary {
            listed: true,
            self_complete,
            all_complete,
            delete_failed_logs,
            placement,
        },
    }
}

impl OwnStoreRead {
    const fn unlisted(objects: Objects, placement: OwnPlacement) -> Self {
        Self {
            objects,
            summary: OwnStoreSummary {
                listed: false,
                self_complete: false,
                all_complete: false,
                delete_failed_logs: BTreeSet::new(),
                placement,
            },
        }
    }
}

async fn partition_and_delete_departed(
    topic_objects: &Rc<dyn TopicObjects>,
    token: &TierScopeToken,
    keys: Vec<(String, String, PositionsKey)>,
    placement: &OwnPlacement,
    self_replica_id: u8,
    crowded_logs: &BTreeSet<&GeoLog>,
    seed: bool,
) -> (Vec<(String, String, PositionsKey)>, BTreeSet<GeoLog>) {
    let mut departed_logs = Vec::new();
    let mut departed_deletes = Vec::new();
    let mut delete_failed_logs = BTreeSet::new();
    let mut keys_to_load = Vec::with_capacity(keys.len());
    for (key, etag, expected) in keys {
        if is_departed_object(&expected, placement, self_replica_id) {
            if etag.is_empty() {
                let _: bool = delete_failed_logs.insert(expected.log);
            } else {
                departed_logs.push(expected.log.clone());
                departed_deletes.push(topic_objects.delete_positions_if_match(
                    expected,
                    etag,
                    token.clone(),
                ));
            }
            continue;
        }
        if crowded_logs.contains(&expected.log) || (seed && expected.replica == self_replica_id) {
            keys_to_load.push((key, etag, expected));
        }
    }
    if !departed_deletes.is_empty() {
        let outcomes = join_all(departed_deletes).await;
        for (log, outcome) in departed_logs.into_iter().zip(outcomes) {
            match outcome {
                Ok(Ok(()) | Err(ObjectStoreError::NotFound { .. })) => {}
                Ok(Err(error)) => {
                    debug!(
                        origin = log.origin,
                        stream_id = log.stream_id,
                        topic_id = log.topic_id,
                        %error,
                        "deleting departed replica consumer positions object failed"
                    );
                    let _: bool = delete_failed_logs.insert(log);
                }
                Err(_) => {
                    let _: bool = delete_failed_logs.insert(log);
                }
            }
        }
    }
    (keys_to_load, delete_failed_logs)
}

async fn fetch_changed_own_objects(
    topic_objects: &Rc<dyn TopicObjects>,
    token: &TierScopeToken,
    keys_to_load: Vec<(String, String, PositionsKey)>,
    objects: &mut Objects,
    self_replica_id: u8,
) -> (Objects, bool, bool) {
    let mut kept = Objects::new();
    let mut read_meta = Vec::new();
    let mut read_futs = Vec::new();
    for (key, etag, expected) in keys_to_load {
        let last = objects.remove(&key);
        if let Some((known, _)) = &last
            && *known == etag
        {
            kept.extend(last.map(|last| (key, last)));
            continue;
        }
        let is_self = expected.replica == self_replica_id;
        let read_fut = topic_objects.read_positions(key.clone(), expected, token.clone());
        read_meta.push((key, etag, is_self, last));
        read_futs.push(read_fut);
    }
    let outcomes = join_all(read_futs).await;
    let mut self_complete = true;
    let mut all_complete = true;
    for ((key, etag, is_self, last), outcome) in read_meta.into_iter().zip(outcomes) {
        match outcome {
            Ok(Ok((stored_etag, object))) => {
                let etag = if stored_etag.is_empty() {
                    etag
                } else {
                    stored_etag
                };
                let _: Option<(String, PositionsObject)> = kept.insert(key, (etag, object));
            }
            Ok(Err(error)) => {
                debug!(
                    key,
                    %error,
                    "reading an own consumer positions object failed"
                );
                all_complete = false;
                if is_self {
                    self_complete = false;
                }
                kept.extend(last.map(|last| (key, last)));
            }
            Err(_) => {
                all_complete = false;
                if is_self {
                    self_complete = false;
                }
                kept.extend(last.map(|last| (key, last)));
            }
        }
    }
    (kept, self_complete, all_complete)
}

/// Compare only a single partition's active and forgotten entries across
/// eligible replica objects, returning the lowest position of every holder
/// that disagrees across replicas.
pub fn outdated_partition<'a>(
    published: impl Iterator<
        Item = (
            Option<&'a PartitionPositions>,
            Option<&'a PartitionPositions>,
        ),
    >,
) -> PartitionPositions {
    let mut lowest = BTreeMap::new();
    let mut outdated = PartitionPositions::new();
    for (active, forgotten) in published {
        for (holder, position) in active
            .into_iter()
            .flatten()
            .chain(forgotten.into_iter().flatten())
        {
            let held = lowest.entry(holder).or_insert(*position);
            if held != position {
                *held = (*held).min(*position);
                let _: Option<GeoPosition> = outdated.insert(holder.clone(), *held);
            }
        }
    }
    outdated
}

/// The lowest position of each holder that the nodes of a peer publish at
/// several, by crowded partition.
fn outdated_here(
    objects: &Objects,
    logs: &[LocalLog],
    crowded: &BTreeSet<IggyNamespace>,
    partition_replicas: Option<&BTreeMap<IggyNamespace, BTreeSet<u8>>>,
) -> BTreeMap<IggyNamespace, PartitionPositions> {
    if crowded.is_empty() {
        return BTreeMap::new();
    }
    let mut by_log: HashMap<&GeoLog, Vec<&PositionsObject>> = HashMap::new();
    for (_, object) in objects.values() {
        by_log.entry(&object.key.log).or_default().push(object);
    }
    let mut result = BTreeMap::new();
    for local in logs {
        let group = by_log.get(&local.log).map_or(&[][..], Vec::as_slice);
        for (partition_id, namespace, _) in &local.partitions {
            if !crowded.contains(namespace) {
                continue;
            }
            let allowed = partition_replicas.and_then(|map| map.get(namespace));
            let positions = outdated_partition(
                group
                    .iter()
                    .filter(|object| {
                        allowed.is_none_or(|members| members.contains(&object.key.replica))
                    })
                    .map(|object| {
                        (
                            object.partitions.get(partition_id),
                            object.forgotten.get(partition_id),
                        )
                    }),
            );
            let _: Option<PartitionPositions> = result.insert(*namespace, positions);
        }
    }
    result
}

/// Hand every shard the positions of `origin` for the partitions it owns.
/// `complete` says that no object of the peer is missing from `objects`.
#[expect(
    clippy::too_many_arguments,
    reason = "internal helper passing the pass outputs to shard hand-out"
)]
fn hand_out<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    origin: &str,
    source: PeerPositionsSource,
    objects: &Objects,
    complete: bool,
    logs: &[LocalLog],
    crowded: &BTreeSet<IggyNamespace>,
    partition_replicas: Option<&BTreeMap<IggyNamespace, BTreeSet<u8>>>,
    invalid_namespaces: &BTreeSet<IggyNamespace>,
    partition_shards: PartitionShards,
) where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut outdated = outdated_here(objects, logs, crowded, partition_replicas);
    let (shards, mut forgotten) =
        by_shard_and_forgotten_filtered(objects, logs, partition_replicas, partition_shards);
    for (owner, partitions) in shards.into_iter().enumerate() {
        let Ok(owner) = u16::try_from(owner) else {
            continue;
        };
        let shard_forgotten = partitions
            .iter()
            .filter_map(|(namespace, _, _)| Some((*namespace, forgotten.remove(namespace)?)))
            .collect();
        let outdated = crowded
            .iter()
            .filter(|ns| partition_shards.shard_for(ns) == owner)
            .filter_map(|namespace| Some((*namespace, outdated.remove(namespace)?)))
            .collect();
        let invalidate_views = invalid_namespaces
            .iter()
            .filter(|ns| partition_shards.shard_for(ns) == owner)
            .copied()
            .collect();
        shard.send_peer_positions(
            owner,
            PeerPositions {
                origin: origin.to_owned(),
                partitions,
                forgotten: shard_forgotten,
                outdated,
                complete,
                source,
                again: false,
                invalidate_views,
            },
        );
    }
}

/// The positions in `objects` of each partition of `logs`, by the shard that
/// owns the partition. A position of a partition that `logs` lacks is left
/// out: the pass keeps every object it read and hands it out again on each
/// pass, so the position reaches the partition once it exists here.
#[cfg(test)]
fn by_shard(
    objects: &Objects,
    logs: &[LocalLog],
    partition_shards: PartitionShards,
) -> Vec<Vec<(IggyNamespace, u64, PartitionPositions)>> {
    by_shard_and_forgotten_filtered(objects, logs, None, partition_shards).0
}

type ShardedPartitions = Vec<Vec<(IggyNamespace, u64, PartitionPositions)>>;

fn by_shard_and_forgotten_filtered(
    objects: &Objects,
    logs: &[LocalLog],
    partition_replicas: Option<&BTreeMap<IggyNamespace, BTreeSet<u8>>>,
    partition_shards: PartitionShards,
) -> (
    ShardedPartitions,
    BTreeMap<IggyNamespace, PartitionPositions>,
) {
    let lookup: HashMap<(&GeoLog, u32), IggyNamespace> = logs
        .iter()
        .flat_map(|local| {
            local
                .partitions
                .iter()
                .map(move |(pid, ns, _)| ((&local.log, *pid), *ns))
        })
        .collect();
    let (merged_active, merged_forgotten) = merged_maps_filtered(objects, |log, pid, replica| {
        partition_replicas.is_none_or(|map| {
            lookup
                .get(&(log, pid))
                .and_then(|ns| map.get(ns))
                .is_none_or(|members| members.contains(&replica))
        })
    });
    let mut by_shard: ShardedPartitions =
        vec![Vec::new(); usize::from(partition_shards.shard_count())];
    let mut forgotten_by_ns = BTreeMap::new();
    for local in logs {
        let active_partitions = merged_active.get(&local.log);
        let forgotten_partitions = merged_forgotten.get(&local.log);
        for (partition_id, namespace, created_revision) in &local.partitions {
            let positions = active_partitions.and_then(|parts| parts.get(partition_id));
            if positions.is_some()
                || forgotten_partitions.is_some_and(|parts| parts.contains_key(partition_id))
            {
                let owner = partition_shards.shard_for(namespace);
                if let Some(owned) = by_shard.get_mut(usize::from(owner)) {
                    owned.push((
                        *namespace,
                        *created_revision,
                        positions.cloned().unwrap_or_default(),
                    ));
                }
            }
            if let Some(holders) = forgotten_partitions.and_then(|parts| parts.get(partition_id))
                && !holders.is_empty()
            {
                let _: Option<PartitionPositions> =
                    forgotten_by_ns.insert(*namespace, holders.clone());
            }
        }
    }
    (by_shard, forgotten_by_ns)
}

/// Whether this node leads a partition of a geo or shadow topic, as the
/// partition's last reported view names it.
fn leads_geo_partition(inner: &StreamsInner, origin: &str, place: NodePlace) -> bool {
    leads_partition_of(inner, &local_logs(inner, origin), place)
}

/// Whether this node leads a partition of one of `logs`, as the partition's
/// last reported view names it.
pub fn leads_partition_of(inner: &StreamsInner, logs: &[LocalLog], place: NodePlace) -> bool {
    logs.iter().any(|local| {
        let Some(topic) = inner
            .items
            .get(local.stream_id)
            .and_then(|stream| stream.topics.get(local.topic_id))
        else {
            return false;
        };
        topic.partitions.iter().any(|partition| {
            let Some(namespace) =
                IggyNamespace::try_new(local.stream_id, local.topic_id, partition.id)
            else {
                return false;
            };
            let view = inner
                .stats_registry
                .directory()
                .get(namespace, partition.created_revision)
                .map_or(partition.created_view, |status| status.view);
            partition.primary_node(view, place.replica_count) == Some(place.self_replica_id)
        })
    })
}

#[cfg(test)]
#[expect(
    unused_results,
    reason = "test code discards the results that it does not assert on"
)]
mod tests {
    use std::ops::Range;

    use iggy_object_store::{
        DeleteOutcome, ListPage, ListRequest, MemoryStore, ObjectMeta, PositionValue, PutBody,
        PutOptions, PutOutcome, ReadOnlyStore, RecordingStore, StoreCalls,
    };
    use shard::peers::{PeerIdentity, PeerStatus, PeerStore};
    use shard::tier_service::TierServiceConfig;

    use super::*;
    use crate::dispatch::test_support::SpyBus;

    /// The cluster that the node reads the peer as.
    const PEER_CLUSTER: u128 = 0x0a0a;
    /// A cluster that claims the peer's root in its place.
    const OTHER_CLUSTER: u128 = 0x0b0b;

    fn layout() -> KeyLayout {
        KeyLayout::new("iggy").unwrap()
    }

    /// The peer's store, as a pass reads it: a read of a positions object
    /// first hands the root to [`OTHER_CLUSTER`], or every read of the
    /// identity object or of a positions object gets no answer.
    struct Peer {
        inner: MemoryStore,
        fault: Option<Fault>,
    }

    #[derive(Clone, Copy)]
    enum Fault {
        ClaimedDuringThePass,
        IdentityUnanswered,
        PositionsUnanswered,
    }

    impl ObjectStore for Peer {
        async fn put(
            &self,
            key: &str,
            body: PutBody,
            options: &PutOptions,
        ) -> Result<PutOutcome, ObjectStoreError> {
            self.inner.put(key, body, options).await
        }

        async fn get_range(
            &self,
            key: &str,
            range: Range<u64>,
        ) -> Result<ObjectRange, ObjectStoreError> {
            let identity = key == layout().identity_key();
            match self.fault {
                Some(Fault::IdentityUnanswered) if identity => {
                    return Err(ObjectStoreError::Transport("reset".to_owned()));
                }
                Some(Fault::PositionsUnanswered) if !identity => {
                    return Err(ObjectStoreError::Transport("reset".to_owned()));
                }
                Some(Fault::ClaimedDuringThePass) if !identity => {
                    StoreIdentity {
                        cluster_uid: OTHER_CLUSTER,
                    }
                    .replace(&self.inner, &layout())
                    .await?;
                }
                _ => {}
            }
            self.inner.get_range(key, range).await
        }

        async fn head(&self, key: &str) -> Result<ObjectMeta, ObjectStoreError> {
            self.inner.head(key).await
        }

        async fn delete(&self, keys: &[String]) -> Result<DeleteOutcome, ObjectStoreError> {
            self.inner.delete(keys).await
        }

        async fn list(&self, request: &ListRequest<'_>) -> Result<ListPage, ObjectStoreError> {
            self.inner.list(request).await
        }
    }

    /// The peer `dc-b`, whose root [`PEER_CLUSTER`] claimed and the node
    /// reads, holding one positions object.
    async fn peer(fault: Option<Fault>) -> (PeerStore<SpyBus>, StoreCalls) {
        let inner = MemoryStore::new();
        StoreIdentity {
            cluster_uid: PEER_CLUSTER,
        }
        .claim(&inner, &layout())
        .await
        .unwrap();
        let object = object(0, 40, 0);
        inner
            .put(
                &layout().positions_key(&object.key),
                PutBody::from_bytes(object.encode().unwrap()),
                &PutOptions::default(),
            )
            .await
            .unwrap();
        let store = RecordingStore::new(Peer { inner, fault });
        let calls = store.calls();
        let status = SharedPeerStatus::default();
        status.set(PeerStatus {
            identity: PeerIdentity::Verified {
                cluster_uid: PEER_CLUSTER,
            },
            ..PeerStatus::default()
        });
        let peer = PeerStore::new(
            "dc-b".to_owned(),
            layout(),
            ReadOnlyStore::new(store),
            SpyBus::default(),
            &TierServiceConfig::default(),
            status,
        );
        (peer, calls)
    }

    /// One pass over `peer` that starts from `objects`.
    async fn pass(peer: &PeerStore<SpyBus>, objects: Objects) -> PassRead {
        let scope = TierScope::new();
        PeerRead {
            origin: peer.origin().to_owned(),
            layout: peer.layout().clone(),
            service: peer.service().unwrap().clone(),
            token: scope.token(),
            objects,
            status: peer.shared_status().clone(),
        }
        .read(&ShardMetrics::for_shard())
        .await
    }

    /// A pass under a claim that holds hands out what it read, and a pass
    /// that finds every object as the last one left it reads no identity.
    #[compio::test]
    async fn given_a_claim_that_holds_when_reading_positions_should_hand_them_out() {
        let (peer, calls) = peer(None).await;
        let status = peer.shared_status();

        let first = pass(&peer, Objects::new()).await;
        assert_eq!(first.identity, Some(IdentityBracket::Held(PEER_CLUSTER)));
        assert!(first.adopted(status));
        assert_eq!(first.objects.len(), 1);
        let reads = calls.all().len();

        let held: Vec<String> = first.objects.keys().cloned().collect();
        let second = pass(&peer, first.objects).await;
        assert_eq!(second.identity, None);
        assert!(second.adopted(status));
        assert_eq!(
            second.objects.keys().cloned().collect::<Vec<_>>(),
            held,
            "the objects of the last pass"
        );
        assert_eq!(calls.all().len(), reads + 1, "one listing");
        assert!(!status.take_check_request());
    }

    /// Positions read while another cluster took the root are not handed
    /// out, and shard 0 checks the peer at once.
    #[compio::test]
    async fn given_a_root_claimed_by_another_cluster_during_the_pass_when_reading_positions_should_hand_out_nothing_and_ask_for_a_check()
     {
        let (peer, _) = peer(Some(Fault::ClaimedDuringThePass)).await;

        let read = pass(&peer, Objects::new()).await;

        assert_eq!(read.identity, Some(IdentityBracket::Moved));
        assert!(!read.adopted(peer.shared_status()));
        assert!(peer.shared_status().take_check_request());
    }

    /// A read of the identity object that gets no answer hands out nothing
    /// and asks for no check.
    #[compio::test]
    async fn given_an_identity_read_without_an_answer_when_reading_positions_should_hand_out_nothing_and_ask_for_no_check()
     {
        let (peer, _) = peer(Some(Fault::IdentityUnanswered)).await;

        let read = pass(&peer, Objects::new()).await;

        assert_eq!(read.identity, Some(IdentityBracket::Unread));
        assert!(!read.adopted(peer.shared_status()));
        assert!(!peer.shared_status().take_check_request());
    }

    /// An object that a pass cannot read keeps the positions of the last pass,
    /// and the hand-out says that it is not all the peer published.
    #[compio::test]
    async fn given_a_read_of_an_object_that_fails_when_reading_positions_should_keep_its_last_ones_as_incomplete()
     {
        let (peer, _) = peer(Some(Fault::PositionsUnanswered)).await;
        let earlier = object(0, 30, 0);
        let last = Objects::from([(
            layout().positions_key(&earlier.key),
            ("earlier".to_owned(), earlier),
        )]);

        let read = pass(&peer, last.clone()).await;

        assert!(read.adopted(peer.shared_status()));
        assert!(!read.complete);
        assert_eq!(read.objects, last);
    }

    fn object(replica: u8, offset: u64, reset: u64) -> PositionsObject {
        led_object(replica, &[(0, offset, reset)])
    }

    /// The object of node `replica`, which leads the partitions of `led`,
    /// each with the group at `(partition id, offset, reset)`.
    fn led_object(replica: u8, led: &[(u32, u64, u64)]) -> PositionsObject {
        PositionsObject {
            key: PositionsKey {
                log: GeoLog {
                    origin: "dc-a".to_owned(),
                    stream_id: 1,
                    topic_id: 2,
                    created_revision: 3,
                },
                replica,
            },
            published_at: 0,
            partitions: led
                .iter()
                .map(|(partition_id, offset, reset)| {
                    (
                        *partition_id,
                        BTreeMap::from([(
                            PositionHolder::Group("billing".to_owned()),
                            GeoPosition {
                                reset: *reset,
                                value: PositionValue::Offset(*offset),
                            },
                        )]),
                    )
                })
                .collect(),
            forgotten: BTreeMap::new(),
        }
    }

    /// The local log of the topic of [`led_object`] with the partitions
    /// `0..count`.
    fn local_log(count: u32) -> shard::geo_positions::LocalLog {
        shard::geo_positions::LocalLog {
            log: led_object(0, &[]).key.log,
            stream_id: 4,
            topic_id: 5,
            partitions: (0..count)
                .map(|partition_id| {
                    (
                        partition_id,
                        IggyNamespace::new(4, 5, partition_id as usize),
                        9,
                    )
                })
                .collect(),
        }
    }

    fn handed_partitions(objects: &Objects, count: u32) -> Vec<u32> {
        let mut handed: Vec<u32> =
            by_shard(objects, &[local_log(count)], PartitionShards::new(1, false))
                .into_iter()
                .flatten()
                .map(|(namespace, _, _)| u32::try_from(namespace.partition_id()).unwrap())
                .collect();
        handed.sort_unstable();
        handed
    }

    #[test]
    fn given_positions_of_partitions_this_cluster_lacks_when_handing_out_should_hand_them_once_the_partitions_exist()
     {
        let objects = Objects::from([(
            "a".to_owned(),
            (
                "1".to_owned(),
                led_object(0, &[(0, 10, 0), (1, 20, 0), (2, 30, 0), (3, 40, 0)]),
            ),
        )]);

        assert_eq!(handed_partitions(&objects, 2), vec![0, 1]);
        assert_eq!(
            objects["a"].1.partitions.len(),
            4,
            "the object keeps the positions of the partitions not handed out"
        );
        assert_eq!(handed_partitions(&objects, 4), vec![0, 1, 2, 3]);
    }

    #[test]
    fn given_a_crowded_partition_when_comparing_copies_should_only_confirm_inspected_partitions() {
        let objects = Objects::from([
            (
                "a".to_owned(),
                ("1".to_owned(), led_object(0, &[(0, 10, 0), (1, 15, 0)])),
            ),
            (
                "b".to_owned(),
                ("2".to_owned(), led_object(1, &[(0, 20, 1), (1, 18, 1)])),
            ),
        ]);
        let log = local_log(3);
        let first = log.partitions[0].1;
        let second = log.partitions[1].1;
        let empty = log.partitions[2].1;
        let crowded = BTreeSet::from([first, empty]);
        let logs = [log];
        let lowest = outdated_here(&objects, &logs, &crowded, None);
        assert_eq!(lowest[&first], objects["a"].1.partitions[&0]);
        assert!(!lowest.contains_key(&second));
        assert!(lowest[&empty].is_empty());
        let replicas = BTreeMap::from([(first, BTreeSet::from([1]))]);
        let own = outdated_here(&objects, &logs, &crowded, Some(&replicas));
        assert!(own[&first].is_empty());
        assert!(!own.contains_key(&second));
    }

    #[test]
    fn given_objects_of_several_nodes_when_merging_should_take_the_highest_position_per_group() {
        let objects = Objects::from([
            ("a".to_owned(), ("1".to_owned(), object(0, 90, 0))),
            ("b".to_owned(), ("2".to_owned(), object(1, 120, 0))),
            ("c".to_owned(), ("3".to_owned(), object(2, 10, 1))),
        ]);

        let merged = merged(&objects);

        let log = &objects["a"].1.key.log;
        assert_eq!(
            merged[log][&0][&PositionHolder::Group("billing".to_owned())],
            GeoPosition {
                reset: 1,
                value: PositionValue::Offset(10)
            },
            "a seek backwards on one node wins over the higher offsets of the others"
        );
    }

    #[test]
    fn given_objects_that_each_hold_the_partitions_their_node_leads_when_merging_should_take_every_partition()
     {
        let objects = Objects::from([
            (
                "a".to_owned(),
                ("1".to_owned(), led_object(0, &[(0, 40, 0)])),
            ),
            (
                "b".to_owned(),
                ("2".to_owned(), led_object(1, &[(1, 50, 0), (0, 30, 0)])),
            ),
        ]);

        let merged = merged(&objects);

        let log = &objects["a"].1.key.log;
        let offsets: Vec<(u32, PositionValue)> = merged[log]
            .iter()
            .map(|(partition_id, groups)| {
                (
                    *partition_id,
                    groups[&PositionHolder::Group("billing".to_owned())].value,
                )
            })
            .collect();
        assert_eq!(
            offsets,
            [
                (0, PositionValue::Offset(40)),
                (1, PositionValue::Offset(50))
            ],
            "a former leader's older position of partition 0 does not win, and partition 1 comes from its only object"
        );
    }

    #[test]
    fn given_reconfigured_replica_set_with_node_id_above_replica_count_when_building_placement_should_include_it()
     {
        let mut inner = StreamsInner::default();
        let mut stream = metadata::stm::stream::Stream::default();
        let mut topic = metadata::stm::stream::Topic::default();
        topic.resolved.topic_type = iggy_common::TopicType::Geo;
        let mut partition = metadata::stm::stream::Partition::new(
            0,
            0,
            iggy_common::IggyTimestamp::default(),
            1,
            0,
        );
        partition.members = Some(consensus::ReplicaSet::new(&[0, 1, 3]).unwrap());
        topic.partitions.push(partition);
        stream.topics.insert(topic);
        inner.items.insert(
            std::sync::Arc::new(stream),
            metadata::stm::stamped_slab::WITHOUT_OP,
        );

        let place = NodePlace {
            self_replica_id: 0,
            replica_count: 3,
            partition_shards: PartitionShards::new(1, false),
        };
        let logs = local_logs(&inner, "dc-a");
        let placement = own_placement(&inner, &logs, place);
        let namespace = IggyNamespace::new(0, 0, 0);

        assert_eq!(
            placement.partition_replicas[&namespace],
            BTreeSet::from([0, 1, 3])
        );
        assert_eq!(
            placement.active_replicas[&logs[0].log],
            BTreeSet::from([0, 1, 3])
        );
    }
}
