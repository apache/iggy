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

//! The consumer positions of `geo_link` topics over the link between the
//! clusters: what a node serves of them with `GetGeoPositions`, and the
//! reads of them that shard 0 runs, which carry a group's progress from one
//! datacenter to another as the listings of [`crate::peer_positions`] do
//! through the buckets.
//!
//! Every `[geo] positions_poll_interval`, shard 0 of a node that leads a
//! partition of a log of a `geo_link` topic, its own or a linked shadow
//! topic, asks each peer it dials for the positions of every such log. It
//! asks every node of the peer, as each node answers for the partitions it
//! leads and led before, see [`LinkPositions`], and keeps the highest
//! position of each holder. It then hands every shard the positions of the
//! partitions it owns, and the primaries there adopt the ones that win. So
//! positions flow from the origin to its shadows, from the shadows back to
//! the origin, and between two clusters that shadow the same origin.
//!
//! What a pass read of a peer counts only when the link held the session
//! that the identity check ran in from its first request to its last. A log
//! whose origin is the peer is asked for only when the shadow stream here
//! came from the cluster that the link reached. Each node keeps a marker of
//! its last answer of each log, so an unchanged answer costs a few bytes.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::rc::Rc;

use configs::geo::GeoConfig;
use consensus::MetadataHandle;
use futures::future::{LocalBoxFuture, join_all};
use iggy_binary_protocol::codes::GET_GEO_POSITIONS_CODE;
use iggy_binary_protocol::requests::consumer_offsets::GetGeoPositionsRequest;
use iggy_binary_protocol::responses::consumer_offsets::GeoPositionsResponse;
use iggy_binary_protocol::{PrepareHeader, WireDecode};
use iggy_common::IggyError;
use iggy_object_store::{GeoLog, GeoPosition, PositionHolder};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::StreamsInner;
use peer_link::LinkError;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::geo_link_positions::{
    LinkLocalLog, LinkLog, LinkLogSnapshot, LinkPositions, from_wire_snapshot, link_logs,
    topic_link_log,
};
use shard::geo_positions::{LogPositions, PeerPositions, PeerPositionsSource};
use shard::peer_links::{LinkUnusable, VerifiedLink};
use shard::shards_table::PartitionShards;
use tracing::{debug, info, warn};

use crate::peer_manifests::{NodePlace, backoff, micros};
use crate::peer_positions::leads_partition_of;
use crate::shell::{ShellBus, ShellShard};
use crate::store_identity::own_cluster_uid;

/// The reads of the positions of `geo_link` topics that shard 0 runs.
pub struct LinkPositionLister {
    /// In microseconds. `None` on a node that dials no peer.
    interval: Option<u64>,
    origin: String,
    state: Rc<RefCell<State>>,
}

#[derive(Default)]
struct State {
    /// Bumped by each stop, so a pass that started before it hands out
    /// nothing.
    epoch: u64,
    running: bool,
    /// When the next pass can start, in microseconds on the monotonic clock.
    next_pass_at: u64,
    /// Per origin, the passes in a row that failed and when the next one
    /// may start.
    backoff: BTreeMap<String, (u32, u64)>,
    /// Per origin, the last answer of each node of the peer.
    answers: BTreeMap<String, NodeAnswers>,
    /// The logs whose origin is a peer that the link reached as another
    /// cluster than the one the shadow stream came from, already logged.
    other_cluster: BTreeSet<(String, LinkLog)>,
}

/// The first address in the order of [`NodeAnswers`] keys.
const LOWEST_ADDRESS: SocketAddr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, 0));

/// What each node of a peer last answered of a log: the answer's marker and
/// the active and recently forgotten positions it held.
pub type NodeAnswers = BTreeMap<(LinkLog, SocketAddr), (u64, LinkLogSnapshot)>;

/// What a pass read of one peer.
#[derive(Debug, Default)]
pub struct PeerPass {
    /// The last answer of each node of the peer, for the next pass.
    pub answers: NodeAnswers,
    /// The logs that every node of the peer answered for, now or in an
    /// earlier pass, with the highest active and forgotten position of each
    /// holder across them.
    pub covered: BTreeMap<LinkLog, LinkLogSnapshot>,
    /// The logs for which every node of the peer answered in this pass
    /// without an error or marker mismatch, so their cleanup views are fresh.
    pub fresh: BTreeSet<LinkLog>,
    /// The requests that a node answered and those that failed.
    pub answered: usize,
    pub failed: usize,
    /// The logs whose origin is the peer, and whose shadow stream here came
    /// from another cluster than the one the link reached. They were not
    /// asked for.
    pub other_cluster: Vec<LinkLog>,
}

/// Why a pass read nothing of a peer.
#[derive(Debug, thiserror::Error)]
pub enum LinkPassError {
    #[error(transparent)]
    Unusable(#[from] LinkUnusable),
    #[error(transparent)]
    Link(#[from] LinkError),
    #[error("the link started another session during the pass")]
    SessionChanged,
}

/// The link to a peer as a pass reads it.
pub trait PositionsSource {
    /// The `cluster_uid` of the cluster that the link reached.
    fn cluster_uid(&self) -> u128;

    /// Whether every answer since the link was checked came from that
    /// cluster.
    fn is_current(&self) -> bool;

    /// Ask each node of the peer for the positions of a log, with the
    /// request that `request` builds for the node's address.
    fn ask_each_node<'a>(
        &'a self,
        request: &'a dyn Fn(SocketAddr) -> GetGeoPositionsRequest,
    ) -> LocalBoxFuture<'a, NodeReplies>;

    /// Ask the node at `address` for a further page of its answer.
    fn ask_node<'a>(
        &'a self,
        address: SocketAddr,
        request: &'a GetGeoPositionsRequest,
    ) -> LocalBoxFuture<'a, Result<GeoPositionsResponse, LinkError>>;
}

/// Why the answer of one node of a peer did not come whole.
#[derive(Debug, thiserror::Error)]
pub enum NodeAnswerError {
    #[error(transparent)]
    Link(#[from] LinkError),
    #[error("a later page of the node's answer does not continue the earlier ones")]
    BrokenPages,
}

/// The answer of each node of a peer, or why no node was asked.
pub type NodeReplies =
    Result<Vec<(SocketAddr, Result<GeoPositionsResponse, LinkError>)>, LinkError>;

impl PositionsSource for VerifiedLink {
    fn cluster_uid(&self) -> u128 {
        Self::cluster_uid(self)
    }

    fn is_current(&self) -> bool {
        Self::is_current(self)
    }

    fn ask_each_node<'a>(
        &'a self,
        request: &'a dyn Fn(SocketAddr) -> GetGeoPositionsRequest,
    ) -> LocalBoxFuture<'a, NodeReplies> {
        Box::pin(self.link().call_each_node(GET_GEO_POSITIONS_CODE, request))
    }

    fn ask_node<'a>(
        &'a self,
        address: SocketAddr,
        request: &'a GetGeoPositionsRequest,
    ) -> LocalBoxFuture<'a, Result<GeoPositionsResponse, LinkError>> {
        Box::pin(
            self.link()
                .call_node(GET_GEO_POSITIONS_CODE, address, request),
        )
    }
}

/// Answer a `GetGeoPositions` request of the user `user_id` from what this
/// node holds of the log that the request names.
///
/// # Errors
/// [`IggyError::InvalidCommand`] for a body that does not decode,
/// [`IggyError::Unauthenticated`] without a user,
/// [`IggyError::Unauthorized`] when the user may not read the consumer
/// offsets of the topic that holds the log here, and
/// [`IggyError::TransientNotAccepted`] until the node read the positions of
/// its partitions of the log once since it started.
pub fn build_geo_positions_response<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    body: &[u8],
    user_id: Option<u32>,
) -> Result<GeoPositionsResponse, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let request =
        GetGeoPositionsRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
    let Some(settings) = shard.geo_settings() else {
        return Ok(GeoPositionsResponse::NotHeld);
    };
    let own_cluster_uid = own_cluster_uid(shard);
    let held = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| held_link_log(inner, &settings.origin, own_cluster_uid, &request));
    answer(
        held,
        |stream_id, topic_id| {
            shard
                .plane
                .metadata()
                .mux_stm
                .users()
                .authorize(|permissioner| {
                    permissioner.get_consumer_offset(user_id, stream_id, topic_id)
                })
        },
        &settings.link_positions,
        &request,
    )
}

/// The stream and topic ids of the topic of this cluster that holds the log
/// that `request` names, with the log, `None` when none holds it. `origin`
/// and `own_cluster_uid` are this cluster's.
#[must_use]
pub fn held_link_log(
    inner: &StreamsInner,
    origin: &str,
    own_cluster_uid: Option<u128>,
    request: &GetGeoPositionsRequest,
) -> Option<(usize, usize, LinkLog)> {
    let asked = LinkLog {
        log: GeoLog {
            origin: request.origin.clone(),
            stream_id: request.stream_id,
            topic_id: request.topic_id,
            created_revision: request.created_revision,
        },
        origin_cluster_uid: request.origin_cluster_uid,
    };
    let topic_id = usize::try_from(request.topic_id).ok()?;
    let stream_ids: Vec<usize> = if request.origin == origin {
        vec![usize::try_from(request.stream_id).ok()?]
    } else {
        inner
            .items
            .iter()
            .filter(|(_, stream)| {
                stream.shadow.as_ref().is_some_and(|source| {
                    source.origin == request.origin && source.stream_id == request.stream_id
                })
            })
            .map(|(stream_id, _)| stream_id)
            .collect()
    };
    stream_ids.into_iter().find_map(|stream_id| {
        let stream = inner.items.get(stream_id)?;
        let topic = stream.topics.get(topic_id)?;
        let held = topic_link_log(stream_id, stream, topic_id, topic, origin, own_cluster_uid)?;
        (held == asked).then_some((stream_id, topic_id, held))
    })
}

/// The answer to `request` for a log that the topic `held` names here, after
/// `permitted` allowed the reads of its consumer offsets.
///
/// # Errors
/// What `permitted` refuses, and [`IggyError::TransientNotAccepted`] until
/// `board` read the log.
pub fn answer(
    held: Option<(usize, usize, LinkLog)>,
    permitted: impl FnOnce(usize, usize) -> Result<(), IggyError>,
    board: &LinkPositions,
    request: &GetGeoPositionsRequest,
) -> Result<GeoPositionsResponse, IggyError> {
    let Some((stream_id, topic_id, link)) = held else {
        return Ok(GeoPositionsResponse::NotHeld);
    };
    permitted(stream_id, topic_id)?;
    board
        .answer(&link, request.known_marker, request.from_partition_id)
        .map_err(|_| IggyError::TransientNotAccepted)
}

/// Ask every node of the peer `peer_origin` through `source` for the
/// positions of `logs`. `known` is what the last pass kept of the peer.
///
/// # Errors
/// [`LinkPassError::SessionChanged`] when the link changed its session
/// during the pass, so an answer may come from another cluster.
pub async fn read_peer(
    source: &impl PositionsSource,
    peer_origin: &str,
    logs: &[LinkLog],
    known: &NodeAnswers,
) -> Result<PeerPass, LinkPassError> {
    let cluster_uid = source.cluster_uid();
    let mut pass = PeerPass::default();
    let mut asked = Vec::new();
    for link in logs {
        // The shadow stream holds another cluster's log than the one the
        // link reaches now: what that cluster answers is not its positions.
        if link.log.origin == peer_origin && link.origin_cluster_uid != cluster_uid {
            pass.other_cluster.push(link.clone());
            continue;
        }
        asked.push(link);
    }
    let log_replies = ask_for_logs(source, &asked, known).await;
    if !source.is_current() {
        return Err(LinkPassError::SessionChanged);
    }
    let mut first_error = None;
    for (link, replies) in asked.into_iter().zip(log_replies) {
        let replies = match replies {
            Ok(replies) => replies,
            Err(error) => {
                pass.failed += 1;
                carry(&mut pass.answers, known, link);
                let _: &mut LinkError = first_error.get_or_insert(error);
                continue;
            }
        };
        let mut covered = true;
        let mut fresh = !replies.is_empty();
        for (address, reply) in replies {
            let key = (link.clone(), address);
            match reply {
                Ok(GeoPositionsResponse::NotHeld) => pass.answered += 1,
                Ok(GeoPositionsResponse::Positions {
                    marker, partitions, ..
                }) => {
                    pass.answered += 1;
                    let _: Option<(u64, LinkLogSnapshot)> = pass
                        .answers
                        .insert(key, (marker, from_wire_snapshot(partitions)));
                }
                Ok(GeoPositionsResponse::Unchanged { marker }) => match known.get(&key) {
                    Some(held) if held.0 == marker => {
                        pass.answered += 1;
                        let _: Option<(u64, LinkLogSnapshot)> =
                            pass.answers.insert(key, held.clone());
                    }
                    // Not the answer the request named: the next pass asks
                    // for all of it.
                    _ => {
                        pass.failed += 1;
                        covered = false;
                        fresh = false;
                    }
                },
                Err(error) => {
                    pass.failed += 1;
                    fresh = false;
                    match known.get(&key) {
                        Some(held) => {
                            let _: Option<(u64, LinkLogSnapshot)> =
                                pass.answers.insert(key, held.clone());
                        }
                        None => covered = false,
                    }
                    debug!(
                        origin = peer_origin,
                        %address,
                        %error,
                        "a node of the geo peer did not answer for the consumer positions of a log"
                    );
                }
            }
        }
        if covered {
            let merged = merged(&pass.answers, link);
            let _: Option<LinkLogSnapshot> = pass.covered.insert(link.clone(), merged);
            if fresh {
                let _: bool = pass.fresh.insert(link.clone());
            }
        }
    }
    if pass.answered == 0
        && let Some(error) = first_error
    {
        return Err(LinkPassError::Link(error));
    }
    Ok(pass)
}

/// The whole answer of each node of the peer for each of `logs`, or why no
/// node was asked for a log.
async fn ask_for_logs(
    source: &impl PositionsSource,
    logs: &[&LinkLog],
    known: &NodeAnswers,
) -> Vec<Result<Vec<(SocketAddr, Result<GeoPositionsResponse, NodeAnswerError>)>, LinkError>> {
    let requests: Vec<_> = logs
        .iter()
        .map(|link| {
            move |address: SocketAddr| GetGeoPositionsRequest {
                origin: link.log.origin.clone(),
                stream_id: link.log.stream_id,
                topic_id: link.log.topic_id,
                created_revision: link.log.created_revision,
                origin_cluster_uid: link.origin_cluster_uid,
                known_marker: known
                    .get(&((*link).clone(), address))
                    .map_or(0, |(marker, _)| *marker),
                from_partition_id: 0,
            }
        })
        .collect();
    join_all(requests.iter().map(|request| async move {
        let replies = source.ask_each_node(request as &dyn Fn(_) -> _).await?;
        Ok(
            join_all(replies.into_iter().map(|(address, first)| async move {
                let whole = whole_answer(source, &request(address), address, first).await;
                (address, whole)
            }))
            .await,
        )
    }))
    .await
}

/// The answer `first` of the node at `address` to `request`, with the
/// further pages it names.
///
/// The first page's marker stands for the whole answer. A later page can
/// come from newer positions, whose marker differs, so the next pass asks
/// for all of it again.
async fn whole_answer(
    source: &impl PositionsSource,
    request: &GetGeoPositionsRequest,
    address: SocketAddr,
    first: Result<GeoPositionsResponse, LinkError>,
) -> Result<GeoPositionsResponse, NodeAnswerError> {
    let (marker, mut partitions, mut next_partition_id) = match first? {
        GeoPositionsResponse::Positions {
            marker,
            partitions,
            next_partition_id,
        } => (marker, partitions, next_partition_id),
        other @ (GeoPositionsResponse::NotHeld | GeoPositionsResponse::Unchanged { .. }) => {
            return Ok(other);
        }
    };
    while let Some(from_partition_id) = next_partition_id {
        let next = GetGeoPositionsRequest {
            known_marker: 0,
            from_partition_id,
            ..request.clone()
        };
        match source.ask_node(address, &next).await? {
            GeoPositionsResponse::Positions {
                partitions: page,
                next_partition_id: after,
                ..
            } if page
                .first()
                .is_none_or(|entry| entry.partition_id >= from_partition_id) =>
            {
                partitions.extend(page);
                next_partition_id = after;
            }
            GeoPositionsResponse::NotHeld
            | GeoPositionsResponse::Unchanged { .. }
            | GeoPositionsResponse::Positions { .. } => return Err(NodeAnswerError::BrokenPages),
        }
    }
    Ok(GeoPositionsResponse::Positions {
        marker,
        partitions,
        next_partition_id: None,
    })
}

/// Keep what the last pass held of `link` for the next one.
fn carry(answers: &mut NodeAnswers, known: &NodeAnswers, link: &LinkLog) {
    answers.extend(
        answers_of(known, link).map(|(address, answer)| ((link.clone(), *address), answer.clone())),
    );
}

/// The highest active and forgotten position of each holder of `link` across
/// the answers of the peer's nodes.
fn merged(answers: &NodeAnswers, link: &LinkLog) -> LinkLogSnapshot {
    let mut positions = LogPositions::new();
    let mut forgotten = LogPositions::new();
    for (_, (_, snapshot)) in answers_of(answers, link) {
        for (partition_id, holders) in &snapshot.positions {
            let partition = positions.entry(*partition_id).or_default();
            for (holder, position) in holders {
                let _: &mut GeoPosition = partition
                    .entry(holder.clone())
                    .and_modify(|held| *held = (*held).max(*position))
                    .or_insert(*position);
            }
        }
        for (partition_id, holders) in &snapshot.forgotten {
            let partition = forgotten.entry(*partition_id).or_default();
            for (holder, position) in holders {
                let _: &mut GeoPosition = partition
                    .entry(holder.clone())
                    .and_modify(|held| *held = (*held).max(*position))
                    .or_insert(*position);
            }
        }
    }
    LinkLogSnapshot {
        positions,
        forgotten,
    }
}

/// The answers of the peer's nodes for `link` alone, read as one range of
/// `answers` so that a pass over many logs reads each answer once.
fn answers_of<'a>(
    answers: &'a NodeAnswers,
    link: &'a LinkLog,
) -> impl Iterator<Item = (&'a SocketAddr, &'a (u64, LinkLogSnapshot))> {
    answers
        .range((link.clone(), LOWEST_ADDRESS)..)
        .take_while(move |((held, _), _)| held == link)
        .map(|((_, address), answer)| (address, answer))
}

impl LinkPositionLister {
    #[must_use]
    pub fn new(config: &GeoConfig) -> Self {
        Self {
            interval: (!config.origin.is_empty() && config.link_peers().next().is_some())
                .then(|| micros(config.positions_poll_interval.get_duration())),
            origin: config.origin.clone(),
            state: Rc::default(),
        }
    }

    /// Start a pass in a detached task, on shard 0, at most once an
    /// interval. A pass while that task runs starts nothing.
    pub fn pass<B, MJ, S, SB>(
        &self,
        shard: &Rc<ShellShard<B, MJ, S, SB>>,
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
        if shard.id != 0 {
            return;
        }
        let mut state = self.state.borrow_mut();
        if state.running || monotonic_now < state.next_pass_at {
            return;
        }
        state.next_pass_at = monotonic_now.saturating_add(interval);
        let cluster_uid = own_cluster_uid(shard);
        let (logs, leads, retired) = shard.plane.metadata().mux_stm.streams().read(|inner| {
            let logs = link_logs(inner, &self.origin, cluster_uid);
            let locals: Vec<_> = logs.iter().map(|linked| linked.local.clone()).collect();
            let retired: BTreeSet<String> = inner.retired_origins.keys().cloned().collect();
            (logs, leads_partition_of(inner, &locals, place), retired)
        });
        if !leads {
            return;
        }
        let links = shard.peer_links();
        let peers: Vec<(String, NodeAnswers)> = links
            .origins()
            .filter(|origin| {
                !retired.contains(*origin)
                    && state
                        .backoff
                        .get(*origin)
                        .is_none_or(|(_, next_at)| monotonic_now >= *next_at)
            })
            .map(|origin| {
                (
                    origin.to_owned(),
                    state.answers.get(origin).cloned().unwrap_or_default(),
                )
            })
            .collect();
        if peers.is_empty() {
            return;
        }
        state.running = true;
        let epoch = state.epoch;
        drop(state);
        let asked: Vec<LinkLog> = logs.into_iter().map(|linked| linked.link).collect();
        let task_shard = Rc::clone(shard);
        let task_state = Rc::clone(&self.state);
        let origin = self.origin.clone();
        // Through the bus, not the runtime directly: the simulator supplies
        // its own executor.
        shard.bus.spawn(async move {
            let mut read = Vec::with_capacity(peers.len());
            for (peer, known) in peers {
                let pass = match links.verified(&peer).await {
                    Ok(verified) => read_peer(&verified, &peer, &asked, &known).await,
                    Err(unusable) => Err(LinkPassError::Unusable(unusable)),
                };
                if let Err(LinkPassError::Link(error)) = &pass {
                    links.note_failure(&peer, error);
                }
                read.push((peer, pass));
            }
            let mut completed = task_state.borrow_mut();
            completed.running = false;
            if completed.epoch == epoch {
                completed.finish(&task_shard, &origin, read, (monotonic_now, interval), place);
            }
        });
    }

    /// Hand out nothing of the pass in flight, and forget what the passes
    /// read.
    pub fn stop(&self) {
        let mut state = self.state.borrow_mut();
        state.epoch = state.epoch.wrapping_add(1);
        state.running = false;
        state.answers.clear();
    }
}

impl State {
    /// Take what a pass of this node, of `origin`, read of each peer, and
    /// hand out the positions it covered.
    fn finish<B, MJ, S, SB>(
        &mut self,
        shard: &ShellShard<B, MJ, S, SB>,
        origin: &str,
        read: Vec<(String, Result<PeerPass, LinkPassError>)>,
        (monotonic_now, interval): (u64, u64),
        place: NodePlace,
    ) where
        B: ShellBus + Unpin,
        MJ: JournalHandle + 'static,
        MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        S: 'static,
        SB: SuperblockStore + 'static,
    {
        let cluster_uid = own_cluster_uid(shard);
        let logs = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| link_logs(inner, origin, cluster_uid));
        let metrics = shard.metrics();
        for (peer, pass) in read {
            self.settle(&peer, pass.is_err(), monotonic_now, interval);
            match pass {
                Ok(pass) => {
                    for _ in 0..pass.answered {
                        metrics.record_peer_position_request(&peer, "link", true);
                    }
                    for _ in 0..pass.failed {
                        metrics.record_peer_position_request(&peer, "link", false);
                    }
                    self.note_other_cluster(&peer, &pass.other_cluster);
                    hand_out(shard, &peer, &pass, &logs, place.partition_shards);
                    let _: Option<NodeAnswers> = self.answers.insert(peer, pass.answers);
                }
                Err(error) => {
                    metrics.record_peer_position_request(&peer, "link", false);
                    invalidate_all(shard, &peer, &logs, place.partition_shards);
                    debug!(
                        origin = peer,
                        %error,
                        "reading the consumer positions of a geo peer over its link failed"
                    );
                }
            }
        }
    }

    /// End a pass of `origin`: start its wait when it failed, and end it
    /// when it succeeded.
    fn settle(&mut self, origin: &str, failed: bool, monotonic_now: u64, interval: u64) {
        if !failed {
            if self.backoff.remove(origin).is_some() {
                info!(
                    origin,
                    "reading the consumer positions of a geo peer over its link works again"
                );
            }
            return;
        }
        let (failures, _) = self.backoff.get(origin).copied().unwrap_or_default();
        let failures = failures.saturating_add(1);
        if failures == 1 {
            warn!(
                origin,
                "reading the consumer positions of a geo peer over its link failed; groups keep \
                 the positions they hold"
            );
        }
        let next_at = monotonic_now.saturating_add(backoff(interval, failures));
        let _: Option<(u32, u64)> = self.backoff.insert(origin.to_owned(), (failures, next_at));
    }

    /// Log once each log of `origin` whose shadow stream came from another
    /// cluster than the one the link reached.
    fn note_other_cluster(&mut self, origin: &str, logs: &[LinkLog]) {
        for link in logs {
            if self.other_cluster.insert((origin.to_owned(), link.clone())) {
                warn!(
                    origin,
                    stream_id = link.log.stream_id,
                    topic_id = link.log.topic_id,
                    "the link reaches another cluster of the geo peer than the one a shadow topic \
                     came from; its consumer positions are not taken from it"
                );
            }
        }
    }
}

/// Invalidate cached cleanup views for `origin` across every linked partition
/// when a link pass fails before reading any log.
fn invalidate_all<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    origin: &str,
    logs: &[LinkLocalLog],
    partition_shards: PartitionShards,
) where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let mut invalid_by_shard: Vec<Vec<IggyNamespace>> =
        vec![Vec::new(); usize::from(partition_shards.shard_count())];
    for linked in logs {
        for (_, namespace, _) in &linked.local.partitions {
            let owner = partition_shards.shard_for(namespace);
            if let Some(owned) = invalid_by_shard.get_mut(usize::from(owner)) {
                owned.push(*namespace);
            }
        }
    }
    for (owner, invalidate_views) in invalid_by_shard.into_iter().enumerate() {
        let Ok(owner) = u16::try_from(owner) else {
            continue;
        };
        if invalidate_views.is_empty() {
            continue;
        }
        shard.send_peer_positions(
            owner,
            PeerPositions {
                origin: origin.to_owned(),
                partitions: Vec::new(),
                forgotten: BTreeMap::new(),
                outdated: BTreeMap::new(),
                complete: false,
                source: PeerPositionsSource::PeerLink,
                again: false,
                invalidate_views,
            },
        );
    }
}

/// Per-shard hand-out batch accumulated from one peer-link pass.
#[derive(Default)]
struct HandOutBatch {
    partitions: Vec<(IggyNamespace, u64, BTreeMap<PositionHolder, GeoPosition>)>,
    forgotten: BTreeMap<IggyNamespace, BTreeMap<PositionHolder, GeoPosition>>,
    outdated: BTreeMap<IggyNamespace, BTreeMap<PositionHolder, GeoPosition>>,
    invalidate_views: Vec<IggyNamespace>,
}

/// Hand every shard the positions of the peer `origin` for the partitions it
/// owns of the logs that `pass` covered, see [`handed_positions`].
fn hand_out<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    origin: &str,
    pass: &PeerPass,
    logs: &[LinkLocalLog],
    partition_shards: PartitionShards,
) where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let shards = usize::from(partition_shards.shard_count());
    let mut fresh: Vec<HandOutBatch> = (0..shards).map(|_| HandOutBatch::default()).collect();
    let mut stale: Vec<HandOutBatch> = (0..shards).map(|_| HandOutBatch::default()).collect();
    let crowded = shard.crowded_geo_partitions();
    for linked in logs {
        collect_linked_log(
            linked,
            pass,
            partition_shards,
            &crowded,
            &mut fresh,
            &mut stale,
        );
    }
    send_batches(shard, origin, fresh, true);
    send_batches(shard, origin, stale, false);
}

fn collect_linked_log(
    linked: &LinkLocalLog,
    pass: &PeerPass,
    partition_shards: PartitionShards,
    crowded: &BTreeSet<IggyNamespace>,
    fresh: &mut [HandOutBatch],
    stale: &mut [HandOutBatch],
) {
    let is_fresh = pass.fresh.contains(&linked.link);
    let Some(snapshot) = pass.covered.get(&linked.link) else {
        for (_, namespace, _) in &linked.local.partitions {
            let owner = usize::from(partition_shards.shard_for(namespace));
            if let Some(batch) = stale.get_mut(owner) {
                batch.invalidate_views.push(*namespace);
            }
        }
        return;
    };
    let held = peer_holds(&pass.answers, &linked.link);
    let target = if is_fresh { fresh } else { stale };
    for (partition_id, namespace, created_revision) in &linked.local.partitions {
        let owner = usize::from(partition_shards.shard_for(namespace));
        let Some(batch) = target.get_mut(owner) else {
            continue;
        };
        let Some(positions) = handed_positions(&snapshot.positions, held, *partition_id) else {
            // No node of the peer read the partition since it started, so a
            // view kept from an earlier answer may miss what it holds.
            batch.invalidate_views.push(*namespace);
            continue;
        };
        batch
            .partitions
            .push((*namespace, *created_revision, positions));
        if let Some(dropped) = snapshot.forgotten.get(partition_id)
            && !dropped.is_empty()
        {
            let _: Option<BTreeMap<_, _>> = batch.forgotten.insert(*namespace, dropped.clone());
        }
        if is_fresh {
            if crowded.contains(namespace) {
                let answers = answers_of(&pass.answers, &linked.link).map(|(_, (_, answer))| {
                    (
                        answer.positions.get(partition_id),
                        answer.forgotten.get(partition_id),
                    )
                });
                let lowest = crate::peer_positions::outdated_partition(answers);
                let _: Option<BTreeMap<_, _>> = batch.outdated.insert(*namespace, lowest);
            }
        } else {
            batch.invalidate_views.push(*namespace);
        }
    }
}

fn send_batches<B, MJ, S, SB>(
    shard: &ShellShard<B, MJ, S, SB>,
    origin: &str,
    batches: Vec<HandOutBatch>,
    complete: bool,
) where
    B: ShellBus + Unpin,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    for (owner, batch) in batches.into_iter().enumerate() {
        let Ok(owner) = u16::try_from(owner) else {
            continue;
        };
        if batch.partitions.is_empty() && batch.invalidate_views.is_empty() {
            continue;
        }
        shard.send_peer_positions(
            owner,
            PeerPositions {
                origin: origin.to_owned(),
                partitions: batch.partitions,
                forgotten: batch.forgotten,
                outdated: batch.outdated,
                complete,
                source: PeerPositionsSource::PeerLink,
                again: false,
                invalidate_views: batch.invalidate_views,
            },
        );
    }
}

/// The positions of the partition `partition_id` of a log to hand out, from
/// `positions`, what the peer's nodes answered of the log. `held` tells
/// whether a node of the peer holds the log, see [`peer_holds`]. `None`
/// leaves the partition out, so its resume wait goes on.
///
/// A node of the peer answers for each partition it leads, also one without
/// positions. A partition that no node answers for was read by none of them,
/// as after a start of the whole peer, and may hold positions. A peer whose
/// nodes all hold no such log has no positions of it.
fn handed_positions(
    positions: &LogPositions,
    held: bool,
    partition_id: u32,
) -> Option<BTreeMap<PositionHolder, GeoPosition>> {
    positions
        .get(&partition_id)
        .cloned()
        .or_else(|| (!held).then(BTreeMap::new))
}

/// Whether a node of the peer answered `link` with positions, so it holds
/// the log, from what the nodes last answered, `answers`.
fn peer_holds(answers: &NodeAnswers, link: &LinkLog) -> bool {
    answers_of(answers, link).next().is_some()
}

#[cfg(test)]
#[expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code reuses names or discards results it does not assert on"
)]
mod tests {
    use std::cell::{Cell, RefCell};
    use std::sync::Arc;

    use iggy_binary_protocol::responses::consumer_offsets::{
        GeoHolder, GeoPartitionPositions, GeoPositionEntry, GeoPositionValue,
    };
    use iggy_common::{
        GeoMode, GlobalPermissions, LINK_GROUP_PREFIX, Permissions, StreamPermissions,
    };
    use iggy_object_store::PositionValue;
    use metadata::permissioner::Permissioner;
    use metadata::stm::shadow::{ShadowRetention, ShadowStream, ShadowTopic};
    use metadata::stm::stamped_slab::WITHOUT_OP;
    use metadata::stm::stream::{Partition, Stream, Topic};
    use shard::geo_positions::LocalLog;

    use super::*;

    const OWN: &str = "dc-b";
    const OWN_CLUSTER: u128 = 0xB;
    const PEER: &str = "dc-a";
    const PEER_CLUSTER: u128 = 0xA;
    const PEER_STREAM_ID: u64 = 7;
    const PEER_REVISION: u64 = 41;
    const OWN_REVISION: u64 = 12;
    const USER: u32 = 3;

    /// How the shadow topic of [`PEER`] in [`catalog`] stands.
    #[derive(Clone, Copy)]
    struct Shadow {
        geo_mode: GeoMode,
        detached: bool,
    }

    const LINKED: Shadow = Shadow {
        geo_mode: GeoMode::GeoLink,
        detached: false,
    };

    fn topic(revision: u64) -> Topic {
        let mut topic = Topic::default();
        for partition_id in 0..2 {
            topic.partitions.push(Partition::new(
                partition_id,
                0,
                iggy_common::IggyTimestamp::default(),
                revision,
                0,
            ));
        }
        topic
    }

    /// A catalog with this cluster's `geo_link` topic in stream 0 and the
    /// shadow topic of [`PEER`]'s topic 0 in stream 1.
    fn catalog(shadow: Shadow) -> StreamsInner {
        let mut own = Stream::default();
        let mut own_topic = topic(OWN_REVISION);
        own_topic.resolved.runtime.geo_link_origin = true;
        own.topics.insert(own_topic);
        let mut shadow_stream = Stream::default();
        shadow_stream.shadow = Some(ShadowStream {
            origin: PEER.to_owned(),
            cluster_uid: PEER_CLUSTER,
            stream_id: PEER_STREAM_ID,
        });
        let mut shadow_topic = topic(1);
        shadow_topic.shadow = Some(ShadowTopic {
            created_revision: PEER_REVISION,
            deleted_at: shadow.detached.then_some(1),
            retention: ShadowRetention::default(),
            geo_mode: shadow.geo_mode,
            origin_tiers: false,
            published: false,
            proven_from: None,
            not_restored: false,
        });
        shadow_stream.topics.insert(shadow_topic);
        let mut inner = StreamsInner::default();
        inner.items.insert(Arc::new(own), WITHOUT_OP);
        inner.items.insert(Arc::new(shadow_stream), WITHOUT_OP);
        inner
    }

    fn own_request() -> GetGeoPositionsRequest {
        GetGeoPositionsRequest {
            origin: OWN.to_owned(),
            stream_id: 0,
            topic_id: 0,
            created_revision: OWN_REVISION,
            origin_cluster_uid: OWN_CLUSTER,
            known_marker: 0,
            from_partition_id: 0,
        }
    }

    fn shadow_request() -> GetGeoPositionsRequest {
        GetGeoPositionsRequest {
            origin: PEER.to_owned(),
            stream_id: PEER_STREAM_ID,
            topic_id: 0,
            created_revision: PEER_REVISION,
            origin_cluster_uid: PEER_CLUSTER,
            known_marker: 0,
            from_partition_id: 0,
        }
    }

    fn held(shadow: Shadow, request: &GetGeoPositionsRequest) -> Option<(usize, usize, LinkLog)> {
        held_link_log(&catalog(shadow), OWN, Some(OWN_CLUSTER), request)
    }

    fn link_of(request: &GetGeoPositionsRequest) -> LinkLog {
        LinkLog {
            log: GeoLog {
                origin: request.origin.clone(),
                stream_id: request.stream_id,
                topic_id: request.topic_id,
                created_revision: request.created_revision,
            },
            origin_cluster_uid: request.origin_cluster_uid,
        }
    }

    fn billing() -> PositionHolder {
        PositionHolder::Group("billing".to_owned())
    }

    fn at(offset: u64) -> GeoPosition {
        GeoPosition {
            reset: 0,
            value: PositionValue::Offset(offset),
        }
    }

    fn holding(offset: u64) -> (u64, LinkLogSnapshot) {
        (
            offset,
            LinkLogSnapshot {
                positions: LogPositions::from([(0, BTreeMap::from([(billing(), at(offset))]))]),
                forgotten: LogPositions::new(),
            },
        )
    }

    #[test]
    fn given_answers_for_several_logs_when_one_log_is_merged_or_carried_should_read_only_its_own() {
        let logs: Vec<LinkLog> = (0..3)
            .map(|topic_id| {
                link_of(&GetGeoPositionsRequest {
                    topic_id,
                    ..shadow_request()
                })
            })
            .collect();
        let v6: SocketAddr = "[::1]:9000".parse().unwrap();
        let v4: SocketAddr = "10.0.0.1:9000".parse().unwrap();
        let mut known = NodeAnswers::new();
        for (index, link) in logs.iter().enumerate() {
            let base = 10 * index as u64;
            known.insert((link.clone(), LOWEST_ADDRESS), holding(base + 1));
            known.insert((link.clone(), v4), holding(base + 3));
            known.insert((link.clone(), v6), holding(base + 2));
        }

        assert_eq!(merged(&known, &logs[1]).positions[&0][&billing()], at(13));
        let mut carried = NodeAnswers::new();
        carry(&mut carried, &known, &logs[1]);
        let expected: NodeAnswers = known
            .iter()
            .filter(|((held, _), _)| *held == logs[1])
            .map(|(key, answer)| (key.clone(), answer.clone()))
            .collect();
        assert_eq!(carried, expected);
        assert_eq!(carried.len(), 3);
    }

    #[test]
    fn given_a_geo_link_topic_of_this_cluster_when_its_log_is_asked_for_should_find_it() {
        let found = held(LINKED, &own_request());
        assert_eq!(found, Some((0, 0, link_of(&own_request()))));
    }

    #[test]
    fn given_a_linked_shadow_topic_when_its_origins_log_is_asked_for_should_find_it() {
        let found = held(LINKED, &shadow_request());
        assert_eq!(found, Some((1, 0, link_of(&shadow_request()))));
    }

    #[test]
    fn given_another_cluster_or_incarnation_when_a_log_is_asked_for_should_hold_none() {
        for request in [
            GetGeoPositionsRequest {
                origin_cluster_uid: 0xC,
                ..own_request()
            },
            GetGeoPositionsRequest {
                created_revision: OWN_REVISION + 1,
                ..own_request()
            },
            GetGeoPositionsRequest {
                origin_cluster_uid: 0xC,
                ..shadow_request()
            },
            GetGeoPositionsRequest {
                created_revision: PEER_REVISION + 1,
                ..shadow_request()
            },
            GetGeoPositionsRequest {
                origin: "dc-z".to_owned(),
                ..shadow_request()
            },
            GetGeoPositionsRequest {
                topic_id: 1,
                ..shadow_request()
            },
        ] {
            assert_eq!(held(LINKED, &request), None, "{request:?}");
        }
    }

    #[test]
    fn given_a_detached_or_store_read_shadow_when_its_log_is_asked_for_should_hold_none() {
        for shadow in [
            Shadow {
                detached: true,
                ..LINKED
            },
            Shadow {
                geo_mode: GeoMode::Geo,
                ..LINKED
            },
        ] {
            assert_eq!(held(shadow, &shadow_request()), None);
        }
    }

    #[test]
    fn given_a_cluster_without_a_cluster_uid_when_its_own_log_is_asked_for_should_hold_none() {
        let found = held_link_log(&catalog(LINKED), OWN, None, &own_request());
        assert_eq!(found, None);
    }

    fn permissioner(permissions: Option<Permissions>) -> Permissioner {
        let mut permissioner = Permissioner::new();
        permissioner.init_permissions_for_user(USER, permissions);
        permissioner
    }

    fn ready_board(link: &LinkLog) -> LinkPositions {
        let board = LinkPositions::default();
        board.record(
            BTreeMap::from([(
                link.clone(),
                BTreeMap::from([(0, BTreeMap::from([(billing(), at(4))]))]),
            )]),
            &BTreeSet::from([link.clone()]),
            &BTreeSet::new(),
        );
        board
    }

    fn serve(
        permissions: Option<Permissions>,
        board: &LinkPositions,
    ) -> Result<GeoPositionsResponse, IggyError> {
        let permissioner = permissioner(permissions);
        answer(
            held(LINKED, &shadow_request()),
            |stream_id, topic_id| permissioner.get_consumer_offset(USER, stream_id, topic_id),
            board,
            &shadow_request(),
        )
    }

    #[test]
    fn given_an_account_without_a_grant_on_the_topic_when_asking_should_be_refused() {
        let board = ready_board(&link_of(&shadow_request()));
        let other_stream = Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                0,
                StreamPermissions {
                    read_stream: true,
                    ..StreamPermissions::default()
                },
            )])),
        };
        for permissions in [None, Some(other_stream)] {
            assert_eq!(serve(permissions, &board), Err(IggyError::Unauthorized));
        }
    }

    #[test]
    fn given_an_account_that_may_poll_the_topic_when_asking_should_get_the_positions() {
        let board = ready_board(&link_of(&shadow_request()));
        let grants = [
            GlobalPermissions {
                poll_messages: true,
                ..GlobalPermissions::default()
            },
            GlobalPermissions {
                read_topics: true,
                ..GlobalPermissions::default()
            },
        ];
        for global in grants {
            let response = serve(
                Some(Permissions {
                    global,
                    streams: None,
                }),
                &board,
            )
            .unwrap();
            assert!(matches!(response, GeoPositionsResponse::Positions { .. }));
        }
        let on_the_stream = Permissions {
            global: GlobalPermissions::default(),
            streams: Some(BTreeMap::from([(
                1,
                StreamPermissions {
                    read_stream: true,
                    ..StreamPermissions::default()
                },
            )])),
        };
        let response = serve(Some(on_the_stream), &board).unwrap();
        let GeoPositionsResponse::Positions { partitions, .. } = response else {
            panic!("expected positions, got {response:?}");
        };
        assert_eq!(
            from_wire_snapshot(partitions).positions[&0][&billing()],
            at(4)
        );
    }

    #[test]
    fn given_a_node_that_did_not_read_its_partitions_yet_when_asking_should_answer_later() {
        let everything = Permissions {
            global: GlobalPermissions {
                poll_messages: true,
                ..GlobalPermissions::default()
            },
            streams: None,
        };
        assert_eq!(
            serve(Some(everything), &LinkPositions::default()),
            Err(IggyError::TransientNotAccepted)
        );
    }

    #[test]
    fn given_a_log_held_nowhere_here_when_asking_should_answer_not_held_before_any_permission() {
        let response = answer(
            None,
            |_, _| Err(IggyError::Unauthorized),
            &LinkPositions::default(),
            &shadow_request(),
        );
        assert_eq!(response, Ok(GeoPositionsResponse::NotHeld));
    }

    /// One node's answer to one request.
    type Reply = Result<GeoPositionsResponse, LinkError>;

    /// How the nodes of a [`FakePeer`] answer a request.
    type Answer = Box<dyn Fn(SocketAddr, &GetGeoPositionsRequest) -> Reply>;

    /// A peer reached through a link, whose nodes answer with `answer`.
    struct FakePeer {
        cluster_uid: u128,
        current: Cell<bool>,
        nodes: Vec<SocketAddr>,
        answer: Answer,
        asked: RefCell<Vec<(SocketAddr, GetGeoPositionsRequest)>>,
    }

    impl FakePeer {
        fn new(answer: impl Fn(SocketAddr, &GetGeoPositionsRequest) -> Reply + 'static) -> Self {
            Self {
                cluster_uid: PEER_CLUSTER,
                current: Cell::new(true),
                nodes: vec![node(1), node(2)],
                answer: Box::new(answer),
                asked: RefCell::new(Vec::new()),
            }
        }
    }

    impl PositionsSource for FakePeer {
        fn cluster_uid(&self) -> u128 {
            self.cluster_uid
        }

        fn is_current(&self) -> bool {
            self.current.get()
        }

        fn ask_each_node<'a>(
            &'a self,
            request: &'a dyn Fn(SocketAddr) -> GetGeoPositionsRequest,
        ) -> LocalBoxFuture<'a, NodeReplies> {
            let replies = self
                .nodes
                .iter()
                .map(|address| {
                    let request = request(*address);
                    let reply = (self.answer)(*address, &request);
                    self.asked.borrow_mut().push((*address, request));
                    (*address, reply)
                })
                .collect();
            Box::pin(std::future::ready(Ok(replies)))
        }

        fn ask_node<'a>(
            &'a self,
            address: SocketAddr,
            request: &'a GetGeoPositionsRequest,
        ) -> LocalBoxFuture<'a, Reply> {
            let reply = (self.answer)(address, request);
            self.asked.borrow_mut().push((address, request.clone()));
            Box::pin(std::future::ready(reply))
        }
    }

    fn node(port: u16) -> SocketAddr {
        SocketAddr::from(([10, 0, 0, 1], port))
    }

    fn entry(holder: GeoHolder, offset: u64) -> GeoPositionEntry {
        GeoPositionEntry {
            holder,
            reset: 0,
            value: GeoPositionValue::Offset(offset),
        }
    }

    /// The answer of a node that holds `offset` for the group `billing` on
    /// partition 0, with the marker `marker`.
    fn positions(marker: u64, offset: u64) -> GeoPositionsResponse {
        GeoPositionsResponse::Positions {
            marker,
            partitions: vec![GeoPartitionPositions {
                partition_id: 0,
                entries: vec![entry(GeoHolder::Group("billing".to_owned()), offset)],
            }],
            next_partition_id: None,
        }
    }

    fn shadow_link() -> LinkLog {
        link_of(&shadow_request())
    }

    #[compio::test]
    async fn given_two_nodes_when_reading_a_peer_should_keep_the_highest_position_of_each_holder() {
        let peer = FakePeer::new(|address, _| {
            if address == node(1) {
                Ok(positions(11, 5))
            } else {
                Ok(positions(22, 9))
            }
        });

        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();

        assert_eq!(
            pass.covered[&shadow_link()].positions[&0][&billing()],
            at(9)
        );
        assert_eq!(pass.answered, 2);
        assert_eq!(pass.answers.len(), 2);
    }

    #[compio::test]
    async fn given_the_markers_of_the_last_pass_when_nodes_answer_unchanged_should_reuse_their_positions()
     {
        let first = FakePeer::new(|address, _| {
            if address == node(1) {
                Ok(positions(11, 5))
            } else {
                Ok(positions(22, 9))
            }
        });
        let known = read_peer(&first, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap()
            .answers;
        let second = FakePeer::new(|_, request| {
            Ok(GeoPositionsResponse::Unchanged {
                marker: request.known_marker,
            })
        });

        let pass = read_peer(&second, PEER, &[shadow_link()], &known)
            .await
            .unwrap();

        let markers: Vec<_> = second
            .asked
            .borrow()
            .iter()
            .map(|(address, request)| (*address, request.known_marker))
            .collect();
        assert_eq!(markers, [(node(1), 11), (node(2), 22)]);
        assert_eq!(
            pass.covered[&shadow_link()].positions[&0][&billing()],
            at(9)
        );
    }

    #[compio::test]
    async fn given_a_node_that_fails_with_no_earlier_answer_when_reading_should_leave_the_log_uncovered()
     {
        let peer = FakePeer::new(|address, _| {
            if address == node(1) {
                Ok(positions(11, 5))
            } else {
                Err(LinkError::Timeout)
            }
        });

        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();

        assert!(pass.covered.is_empty(), "a node may hold a higher position");
        assert_eq!((pass.answered, pass.failed), (1, 1));

        let known = pass.answers;
        let mut known_both = known.clone();
        known_both.insert(
            (shadow_link(), node(2)),
            (
                22,
                LinkLogSnapshot {
                    positions: BTreeMap::from([(0, BTreeMap::from([(billing(), at(9))]))]),
                    forgotten: LogPositions::new(),
                },
            ),
        );
        let pass = read_peer(&peer, PEER, &[shadow_link()], &known_both)
            .await
            .unwrap();
        assert_eq!(
            pass.covered[&shadow_link()].positions[&0][&billing()],
            at(9),
            "a node that answered before keeps what it answered"
        );
    }

    /// A page of the group `billing` at `offset` on `partition_id`.
    fn page(
        marker: u64,
        partition_id: u32,
        offset: u64,
        next: Option<u32>,
    ) -> GeoPositionsResponse {
        GeoPositionsResponse::Positions {
            marker,
            partitions: vec![GeoPartitionPositions {
                partition_id,
                entries: vec![entry(GeoHolder::Group("billing".to_owned()), offset)],
            }],
            next_partition_id: next,
        }
    }

    #[compio::test]
    async fn given_an_answer_in_pages_when_reading_should_fetch_every_page_before_covering_the_log()
    {
        let peer = FakePeer::new(|_, request| match request.from_partition_id {
            0 => Ok(page(11, 0, 5, Some(3))),
            3 => Ok(page(12, 3, 6, Some(7))),
            _ => Ok(page(12, 7, 8, None)),
        });

        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();

        let covered = &pass.covered[&shadow_link()].positions;
        assert_eq!(covered.keys().copied().collect::<Vec<_>>(), [0, 3, 7]);
        assert_eq!(covered[&7][&billing()], at(8));
        assert_eq!(pass.answers[&(shadow_link(), node(1))].0, 11);
        let asked: Vec<_> = peer
            .asked
            .borrow()
            .iter()
            .filter(|(address, _)| *address == node(1))
            .map(|(_, request)| (request.from_partition_id, request.known_marker))
            .collect();
        assert_eq!(asked, [(0, 0), (3, 0), (7, 0)]);
    }

    #[compio::test]
    async fn given_a_page_that_fails_when_reading_should_leave_the_log_uncovered() {
        let peer = FakePeer::new(|_, request| match request.from_partition_id {
            0 => Ok(page(11, 0, 5, Some(3))),
            _ => Err(LinkError::Timeout),
        });
        let broken = FakePeer::new(|_, request| match request.from_partition_id {
            0 => Ok(page(11, 4, 5, Some(5))),
            _ => Ok(page(11, 2, 6, None)),
        });

        for peer in [peer, broken] {
            let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
                .await
                .unwrap();
            assert!(pass.covered.is_empty());
            assert_eq!((pass.answered, pass.failed), (0, 2));
        }
    }

    #[compio::test]
    async fn given_nodes_that_hold_no_topic_of_the_log_when_reading_should_cover_it_with_no_positions()
     {
        let peer = FakePeer::new(|_, _| Ok(GeoPositionsResponse::NotHeld));

        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();

        assert_eq!(pass.covered[&shadow_link()], LinkLogSnapshot::default());
    }

    #[compio::test]
    async fn given_a_partition_that_no_node_answered_for_when_handing_out_should_leave_it_out() {
        let peer = FakePeer::new(|address, _| {
            if address == node(1) {
                Ok(positions(11, 5))
            } else {
                Ok(GeoPositionsResponse::Positions {
                    marker: 22,
                    partitions: Vec::new(),
                    next_partition_id: None,
                })
            }
        });
        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();
        let covered = &pass.covered[&shadow_link()].positions;
        let held = peer_holds(&pass.answers, &shadow_link());

        assert_eq!(
            handed_positions(covered, held, 0),
            Some(BTreeMap::from([(billing(), at(5))]))
        );
        assert_eq!(
            handed_positions(covered, held, 1),
            None,
            "no node read the partition since it started"
        );

        let all_empty = FakePeer::new(|_, _| {
            Ok(GeoPositionsResponse::Positions {
                marker: 22,
                partitions: Vec::new(),
                next_partition_id: None,
            })
        });
        let pass = read_peer(&all_empty, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();
        let held = peer_holds(&pass.answers, &shadow_link());
        assert!(held, "nodes answered Positions even with no led partitions");
        assert_eq!(
            handed_positions(&pass.covered[&shadow_link()].positions, held, 0),
            None,
            "an empty Positions answer keeps the resume wait open"
        );

        let empty_led = FakePeer::new(|address, _| {
            if address == node(1) {
                Ok(GeoPositionsResponse::Positions {
                    marker: 33,
                    partitions: vec![GeoPartitionPositions {
                        partition_id: 0,
                        entries: Vec::new(),
                    }],
                    next_partition_id: None,
                })
            } else {
                Ok(GeoPositionsResponse::Positions {
                    marker: 22,
                    partitions: Vec::new(),
                    next_partition_id: None,
                })
            }
        });
        let pass = read_peer(&empty_led, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();
        let held = peer_holds(&pass.answers, &shadow_link());
        assert_eq!(
            handed_positions(&pass.covered[&shadow_link()].positions, held, 0),
            Some(BTreeMap::new()),
            "a led partition with no positions closes its resume wait"
        );
        assert_eq!(
            handed_positions(&pass.covered[&shadow_link()].positions, held, 1),
            None
        );

        let peer = FakePeer::new(|_, _| Ok(GeoPositionsResponse::NotHeld));
        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();
        let held = peer_holds(&pass.answers, &shadow_link());
        assert!(!held);
        assert_eq!(
            handed_positions(&pass.covered[&shadow_link()].positions, held, 1),
            Some(BTreeMap::new()),
            "the peer holds no positions of the log"
        );
    }

    #[compio::test]
    async fn given_a_partition_that_no_node_answered_for_when_collecting_a_hand_out_should_leave_it_out_and_drop_its_view()
     {
        let peer = FakePeer::new(|address, _| {
            if address == node(1) {
                Ok(positions(11, 5))
            } else {
                Ok(GeoPositionsResponse::Positions {
                    marker: 22,
                    partitions: Vec::new(),
                    next_partition_id: None,
                })
            }
        });
        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();
        assert!(pass.fresh.contains(&shadow_link()));
        let answered = IggyNamespace::new(1, 0, 0);
        let unanswered = IggyNamespace::new(1, 0, 1);
        let linked = LinkLocalLog {
            link: shadow_link(),
            local: LocalLog {
                log: shadow_link().log,
                stream_id: 1,
                topic_id: 0,
                partitions: vec![(0, answered, 3), (1, unanswered, 3)],
            },
        };
        let mut fresh = vec![HandOutBatch::default()];

        collect_linked_log(
            &linked,
            &pass,
            PartitionShards::new(1, false),
            &BTreeSet::new(),
            &mut fresh,
            &mut [HandOutBatch::default()],
        );

        assert_eq!(
            fresh[0].partitions,
            [(answered, 3, BTreeMap::from([(billing(), at(5))]))],
            "a partition that no node read since it started keeps its resume wait"
        );
        assert_eq!(fresh[0].invalidate_views, [unanswered]);
    }

    #[compio::test]
    async fn given_a_link_that_changed_its_session_when_reading_should_keep_nothing() {
        let peer = FakePeer::new(|_, _| Ok(positions(11, 5)));
        peer.current.set(false);

        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new()).await;

        assert!(matches!(pass, Err(LinkPassError::SessionChanged)));
    }

    #[compio::test]
    async fn given_a_shadow_of_another_cluster_of_the_peer_when_reading_should_not_ask_for_it() {
        let mut peer = FakePeer::new(|_, _| Ok(positions(11, 5)));
        peer.cluster_uid = 0xC;
        let own = link_of(&own_request());

        let pass = read_peer(
            &peer,
            PEER,
            &[shadow_link(), own.clone()],
            &NodeAnswers::new(),
        )
        .await
        .unwrap();

        assert_eq!(pass.other_cluster, [shadow_link()]);
        assert!(!pass.covered.contains_key(&shadow_link()));
        assert!(
            pass.covered.contains_key(&own),
            "the peer is asked for this cluster's own log, which names this cluster"
        );
        assert!(
            peer.asked
                .borrow()
                .iter()
                .all(|(_, request)| request.origin == OWN)
        );
    }

    #[compio::test]
    async fn given_a_group_of_the_link_in_an_answer_when_reading_should_leave_it_out() {
        let peer = FakePeer::new(|_, _| {
            Ok(GeoPositionsResponse::Positions {
                marker: 3,
                partitions: vec![GeoPartitionPositions {
                    partition_id: 0,
                    entries: vec![
                        entry(GeoHolder::Group("billing".to_owned()), 4),
                        entry(GeoHolder::Group(format!("{LINK_GROUP_PREFIX}dc-c")), 8),
                    ],
                }],
                next_partition_id: None,
            })
        });

        let pass = read_peer(&peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();

        assert_eq!(
            pass.covered[&shadow_link()].positions,
            BTreeMap::from([(0, BTreeMap::from([(billing(), at(4))]))])
        );
    }

    #[compio::test]
    async fn given_a_peer_no_node_of_which_answers_when_reading_should_fail_the_pass() {
        struct Down;
        impl PositionsSource for Down {
            fn cluster_uid(&self) -> u128 {
                PEER_CLUSTER
            }
            fn is_current(&self) -> bool {
                true
            }
            fn ask_each_node<'a>(
                &'a self,
                _: &'a dyn Fn(SocketAddr) -> GetGeoPositionsRequest,
            ) -> LocalBoxFuture<'a, NodeReplies> {
                Box::pin(std::future::ready(Err(LinkError::Unreachable)))
            }
            fn ask_node<'a>(
                &'a self,
                _: SocketAddr,
                _: &'a GetGeoPositionsRequest,
            ) -> LocalBoxFuture<'a, Reply> {
                Box::pin(std::future::ready(Err(LinkError::Unreachable)))
            }
        }

        let pass = read_peer(&Down, PEER, &[shadow_link()], &NodeAnswers::new()).await;

        assert!(matches!(
            pass,
            Err(LinkPassError::Link(LinkError::Unreachable))
        ));
    }

    #[compio::test]
    async fn given_one_node_timing_out_with_cached_reply_when_reading_should_mark_log_not_fresh() {
        let first_peer = FakePeer::new(|_, _| Ok(positions(11, 5)));
        let first = read_peer(&first_peer, PEER, &[shadow_link()], &NodeAnswers::new())
            .await
            .unwrap();
        assert!(first.fresh.contains(&shadow_link()));

        let timeout_peer = FakePeer::new(|address, _| {
            if address == node(2) {
                Err(LinkError::Timeout)
            } else {
                Ok(GeoPositionsResponse::Unchanged { marker: 11 })
            }
        });
        let second = read_peer(&timeout_peer, PEER, &[shadow_link()], &first.answers)
            .await
            .unwrap();

        assert!(second.covered.contains_key(&shadow_link()));
        assert!(
            !second.fresh.contains(&shadow_link()),
            "a timed-out node falling back to its cached reply must invalidate cleanup approval"
        );
    }
}
