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

use crate::connection::{Connection, Expect, FetchedSection, Reply};
use crate::error::LinkError;
use crate::fetch::{FetchRequest, FetchedPartition, ServedPartition};
use crate::routes::{PartitionKey, PartitionRoute, RouteCache};
use crate::session::{Bound, PeerSession, Session};
use crate::settings::PeerLinkSettings;
use crate::transport::TlsContext;
use crate::wire::request_frame;
use bytes::BytesMut;
use futures::future::join_all;
use futures::lock::Mutex;
use futures::stream::{self, StreamExt};
use iggy_binary_protocol::codes::{
    CREATE_CONSUMER_GROUP_CODE, FETCH_MESSAGES_CODE, GET_CLUSTER_METADATA_CODE,
    GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE, STORE_CONSUMER_OFFSET_CODE,
};
use iggy_binary_protocol::consensus::{Operation, operation_for_code};
use iggy_binary_protocol::requests::consumer_groups::CreateLinkGroupRequest;
use iggy_binary_protocol::requests::consumer_offsets::StoreLinkOffsetRequest;
use iggy_binary_protocol::requests::messages::fetch_messages::FetchMessagesTarget;
use iggy_binary_protocol::requests::messages::get_partition_route::GetPartitionRouteRequest;
use iggy_binary_protocol::requests::system::get_cluster_metadata::GetClusterMetadataRequest;
use iggy_binary_protocol::responses::messages::partition_route::{
    PartitionEpochRouteResponse, PartitionRouteResponse,
};
use iggy_binary_protocol::responses::system::get_cluster_metadata::ClusterMetadataResponse;
use iggy_binary_protocol::version::{LINK_GENERATION_PROTOCOL, ROUTES_BY_EPOCH};
use iggy_binary_protocol::{PartitionContext, STATUS_OK, WireDecode, WireEncode, WireError};
use iggy_common::{ClusterNodeRole, IggyError};
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Owned;
use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::ops::Range;
use std::rc::Rc;
use std::time::{Duration, Instant};
use tracing::{debug, warn};

const MAX_ROUTE_LOOKUPS_IN_FLIGHT: usize = 16;
const RETRY_PAUSE: Duration = Duration::from_millis(20);
const RETRY_PAUSE_MAX: Duration = Duration::from_millis(500);
/// The peer answers a fetch before the timeout of the request. A reply that
/// is still missing this long after it is lost.
const FETCH_REPLY_SLACK: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, PartialEq, Eq)]
enum RosterRefresh {
    Available,
    Used,
    Confirmed(SocketAddr),
}

impl RosterRefresh {
    const fn for_batch(nodes_known: bool) -> Self {
        if nodes_known {
            Self::Available
        } else {
            Self::Used
        }
    }
}

/// A client of one peer cluster, for one shard.
///
/// The link is not `Send`: the thread that creates it makes every call, and
/// the calls run on the `compio` runtime of that thread. Clones share the
/// session, the connections and the route cache, so a shard that reaches one
/// peer cluster from several tasks clones one link. Any number of calls can
/// run at once.
///
/// The link holds one session on the peer and at most one connection to each
/// peer node. It opens a connection when a call first needs the node, and
/// again, after a backoff, when a call needs a node whose connection ended.
#[derive(Clone)]
pub struct PeerLink {
    inner: Rc<Inner>,
    /// Set on a clone from [`Self::bound_to`]: its calls go out only in this
    /// session.
    bound_to: Option<PeerSession>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum RosterKind {
    Unknown,
    Single,
    Clustered,
}

struct Inner {
    settings: PeerLinkSettings,
    tls: Option<TlsContext>,
    session: Rc<RefCell<Session>>,
    nodes: RefCell<Vec<Rc<Node>>>,
    /// The node that takes the metadata writes.
    leader: Cell<Option<SocketAddr>>,
    /// The node that the next read with a minimum op asks first, `None` for
    /// the leader, where [`PeerLink::return_to_leader`] sends it again. It outlives a call, because a call can time out before a
    /// node that lags refuses it.
    bounded_reader: Cell<Option<SocketAddr>>,
    /// The node that the next [`PeerLink::connect_separate`] signs in at.
    registrar: Cell<Option<SocketAddr>>,
    nodes_known: Cell<bool>,
    /// Whether the last clustered roster omitted any node whose host name had
    /// no resolved address or whose TCP port was zero.
    omitted_roster_nodes: Cell<bool>,
    /// The host names of the last roster that the settings give no address
    /// for.
    unresolved_hosts: RefCell<Vec<String>>,
    /// A singleton uses the seed address only while its advertised ID matches the route or the ID is unknown.
    roster: Cell<RosterKind>,
    routes: RefCell<RouteCache>,
    metadata_lane: Lane,
    partition_lanes: RefCell<HashMap<PartitionKey, Lane>>,
}

/// The writes of one lane go out one at a time. The peer drops a write whose
/// request id is below the newest one it has taken from this client in the
/// same lane: the metadata, or the history of one partition. Two writes in
/// flight could arrive out of order after a retry or a move of the primary.
type Lane = Rc<futures::lock::Mutex<()>>;

/// Lanes the link keeps for partitions that have no write in flight.
const MAX_IDLE_PARTITION_LANES: usize = 4096;

struct Node {
    address: SocketAddr,
    replica_id: Cell<Option<u8>>,
    connection: RefCell<Option<Rc<Connection>>>,
    /// One caller connects, the others wait for its connection.
    connecting: futures::lock::Mutex<()>,
    retry_at: Cell<Option<Instant>>,
    backoff: Cell<Duration>,
}

/// One node of the peer cluster, as the link knows it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PeerNode {
    /// The client listener address used to dial this node.
    pub address: SocketAddr,
    /// `None` for a seed address that the peer cluster did not list.
    pub replica_id: Option<u8>,
    pub(crate) is_leader: bool,
    pub(crate) is_connected: bool,
}

/// The node that answered a call, over the connection that carried the reply.
/// A later call to it sees metadata at least as new as that reply did.
#[derive(Clone)]
pub struct ReplySource {
    node: Rc<Node>,
    connection: Rc<Connection>,
}

impl PartialEq for ReplySource {
    fn eq(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.connection, &other.connection)
    }
}

/// The partition a partition request goes to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PartitionTarget {
    /// The stream, topic and partition on the peer.
    pub key: PartitionKey,
    /// The partition history the request is for. `None` takes the history
    /// the partition has now.
    pub incarnation: Option<u64>,
    /// What the request names in its owner generation.
    pub generation: TargetGeneration,
}

/// The generation that a partition request names in the owner generation
/// of its header.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum TargetGeneration {
    /// None: the field is zero.
    #[default]
    None,
    /// The owner generation of a consumer group.
    Owner(u64),
    /// The link generation that a store of an external group's offset
    /// names. It goes out only to a node bound at
    /// [`LINK_GENERATION_PROTOCOL`] or later, and as zero to an earlier one,
    /// which refuses such a store unless the field is zero.
    Link(u64),
}

impl TargetGeneration {
    /// The owner generation that the request carries to a node bound at
    /// `protocol`.
    const fn at(self, protocol: u32) -> u64 {
        match self {
            Self::None => 0,
            Self::Owner(generation) => generation,
            Self::Link(generation) => {
                if reads_link_fields(protocol) {
                    generation
                } else {
                    0
                }
            }
        }
    }
}

impl PeerLink {
    /// Builds a link. It connects on the first call.
    ///
    /// With TLS and a CA file this reads the file, so build the link before
    /// the shard serves.
    ///
    /// # Errors
    /// Returns [`LinkError::Settings`] for settings the link cannot use.
    pub fn new(settings: PeerLinkSettings) -> Result<Self, LinkError> {
        settings.validate()?;
        let tls = settings.tls.as_ref().map(TlsContext::new).transpose()?;
        Self::with_tls(settings, tls)
    }

    /// A link with the settings of this one that signs in on its own, so it
    /// shares no session, connection or node state with it. It starts with
    /// the nodes that this link learned, the connected ones first, because
    /// the seed addresses may be down.
    ///
    /// # Errors
    /// Returns [`LinkError::Settings`] when no session identity can be drawn.
    pub fn separate(&self) -> Result<Self, LinkError> {
        let mut settings = self.inner.settings.clone();
        let mut nodes = self.nodes();
        nodes.sort_by_key(|node| (!node.is_connected, !node.is_leader));
        let registrar = self.inner.registrar.get();
        if let Some(position) = nodes
            .iter()
            .position(|node| registrar == Some(node.address))
        {
            nodes.rotate_left(position);
        }
        settings.addresses = nodes.iter().map(|node| node.address).collect();
        Self::with_tls(settings, self.inner.tls.clone())
    }

    /// [`Self::separate`], signed in, with the node whose connection signed
    /// it in. A call over that connection reads in the new session without
    /// waiting on a leader that stalls. A node that stalls can use up the
    /// timeout alone, so after one the next call starts at another node.
    ///
    /// # Errors
    /// As [`Self::separate`] and [`Self::connect`].
    pub async fn connect_separate(&self) -> Result<(Self, ReplySource), LinkError> {
        let separate = self.separate()?;
        let connected = separate.refresh_nodes_until(separate.deadline()).await;
        if matches!(connected, Err(LinkError::Timeout)) {
            let next = separate.inner.settings.addresses.get(1).copied();
            self.inner.registrar.set(next);
        }
        connected.map(|source| (separate, source))
    }

    fn with_tls(settings: PeerLinkSettings, tls: Option<TlsContext>) -> Result<Self, LinkError> {
        let nodes = settings
            .addresses
            .iter()
            .map(|address| Rc::new(Node::new(*address, settings.reconnect_backoff)))
            .collect();
        Ok(Self {
            inner: Rc::new(Inner {
                settings,
                tls,
                session: Rc::new(RefCell::new(Session::new()?)),
                nodes: RefCell::new(nodes),
                leader: Cell::new(None),
                bounded_reader: Cell::new(None),
                registrar: Cell::new(None),
                nodes_known: Cell::new(false),
                omitted_roster_nodes: Cell::new(false),
                unresolved_hosts: RefCell::new(Vec::new()),
                roster: Cell::new(RosterKind::Unknown),
                routes: RefCell::new(RouteCache::default()),
                metadata_lane: Lane::default(),
                partition_lanes: RefCell::new(HashMap::new()),
            }),
            bound_to: None,
        })
    }

    /// Close every open connection of this link and drop its cached roster
    /// state. For links that are no longer needed, such as recovery-only
    /// links once origin recovery finishes.
    pub fn close(&self) {
        for node in self.inner.nodes.borrow().iter() {
            node.close_connection();
        }
        self.inner.nodes_known.set(false);
        self.inner.omitted_roster_nodes.set(false);
    }

    /// Reaches the peer cluster, signs in and learns its nodes. Optional:
    /// every call does the same when it has to.
    ///
    /// # Errors
    /// Returns the error of the last node tried when none answered.
    pub async fn connect(&self) -> Result<(), LinkError> {
        self.refresh_nodes().await
    }

    /// The user the session signed in as, once a call reached the peer.
    #[must_use]
    pub fn user_id(&self) -> Option<u32> {
        self.inner
            .session
            .borrow()
            .bound()
            .map(|bound| bound.user_id)
    }

    /// The session the link holds on the peer now, `None` before the first
    /// call reached the peer and after the peer dropped the session.
    ///
    /// A caller that checked something about the peer in one session reads
    /// it again here: the same value says that every call in between ran in
    /// that session, on the cluster that registered it.
    #[must_use]
    pub fn session(&self) -> Option<PeerSession> {
        self.inner.session.borrow().current()
    }

    /// A clone whose calls go out only in `session`. Once the link holds
    /// another session, its calls fail with [`LinkError::SessionChanged`]
    /// before they reach the peer, so what a caller checked about the peer in
    /// `session` holds for every request it sends.
    #[must_use]
    pub fn bound_to(&self, session: PeerSession) -> Self {
        Self {
            inner: Rc::clone(&self.inner),
            bound_to: Some(session),
        }
    }

    /// The host names under which the peer cluster last listed nodes that
    /// the link has no address for, so it does not reach them. The owner of
    /// the link resolves them and builds a link whose
    /// [`PeerLinkSettings::host_addresses`] holds them.
    #[must_use]
    pub fn unresolved_hosts(&self) -> Vec<String> {
        self.inner.unresolved_hosts.borrow().clone()
    }

    /// The nodes the link knows now.
    #[must_use]
    pub fn nodes(&self) -> Vec<PeerNode> {
        let leader = self.inner.leader.get();
        self.inner
            .nodes
            .borrow()
            .iter()
            .map(|node| PeerNode {
                address: node.address,
                replica_id: node.replica_id.get(),
                is_leader: leader == Some(node.address),
                is_connected: node
                    .connection
                    .borrow()
                    .as_ref()
                    .is_some_and(|connection| !connection.is_closed()),
            })
            .collect()
    }

    /// Asks the peer cluster for its nodes and their roles again.
    ///
    /// # Errors
    /// Returns the error of the last node tried when none answered.
    pub async fn refresh_nodes(&self) -> Result<(), LinkError> {
        self.refresh_nodes_until(self.deadline()).await.map(drop)
    }

    /// [`Self::refresh_nodes`], returning the node that answered.
    async fn refresh_nodes_until(&self, deadline: Instant) -> Result<ReplySource, LinkError> {
        let mut last = LinkError::Unreachable;
        for node in self.nodes_leader_first() {
            let remaining = deadline
                .checked_duration_since(Instant::now())
                .ok_or(LinkError::Timeout)?;
            let request = std::pin::pin!(async {
                let connection = self.connection(&node).await?;
                self.request_on(
                    (&node, &connection),
                    GET_CLUSTER_METADATA_CODE,
                    self.read_context(),
                    (&GetClusterMetadataRequest, None),
                    deadline,
                )
                .await
                .map(|payload| (payload, connection))
            });
            let answer = compio::time::timeout(remaining, request)
                .await
                .map_err(|_| LinkError::Timeout)?;
            match answer {
                Ok((payload, connection)) => {
                    let roster = ClusterMetadataResponse::decode_from(payload.bytes())?;
                    self.apply_roster(&roster, &node);
                    return Ok(ReplySource {
                        node: Rc::clone(&node),
                        connection,
                    });
                }
                Err(error) if error.is_retryable() => last = error,
                Err(error) => return Err(error),
            }
        }
        Err(last)
    }

    /// Sends the request of command `code` to the peer cluster and decodes
    /// the reply as `S`.
    ///
    /// For every command that names no partition in its header: the reads of
    /// streams, topics, consumer groups and metadata changes, and the
    /// metadata writes. The link retries a refusal that left the peer
    /// unchanged until the request timeout, and follows the node that takes
    /// the metadata writes. A write whose reply was lost comes back as
    /// [`LinkError::ConnectionLost`] or [`LinkError::Timeout`] and is not
    /// sent twice. A write that the peer took but did not commit yet goes
    /// again under its request id, as long as the session lasts, and comes
    /// back as [`LinkError::NotCommitted`] when the timeout ends it. Writes
    /// go out one at a time, reads all at once.
    ///
    /// # Errors
    /// Returns the last [`LinkError`] when no attempt got its reply.
    pub async fn call<R: WireEncode, S: WireDecode>(
        &self,
        code: u32,
        request: &R,
    ) -> Result<S, LinkError> {
        let (payload, _) = self.cluster_exchange(code, request, 0).await?;
        Ok(S::decode_from(payload.bytes())?)
    }

    /// [`Self::call`] for a read that no node may answer from metadata older
    /// than `minimum_metadata_op`.
    ///
    /// Replies to reads do not raise what the link asks of later reads, so a
    /// read that must not fall behind an earlier one names the op that the
    /// earlier reply carried. Every attempt carries it. A node that lags
    /// refuses the read, so a failed attempt moves this read and the later
    /// ones to the next node.
    ///
    /// # Errors
    /// As [`Self::call`].
    pub async fn call_at<R: WireEncode, S: WireDecode>(
        &self,
        code: u32,
        request: &R,
        minimum_metadata_op: u64,
    ) -> Result<S, LinkError> {
        self.call_at_with_source(code, request, minimum_metadata_op)
            .await
            .map(|(reply, _)| reply)
    }

    /// [`Self::call_at`] with the node that answered, for
    /// [`Self::call_source`].
    ///
    /// # Errors
    /// As [`Self::call`].
    pub async fn call_at_with_source<R: WireEncode, S: WireDecode>(
        &self,
        code: u32,
        request: &R,
        minimum_metadata_op: u64,
    ) -> Result<(S, ReplySource), LinkError> {
        let (payload, source) = self
            .cluster_exchange(code, request, minimum_metadata_op)
            .await?;
        Ok((S::decode_from(payload.bytes())?, source))
    }

    /// Asks the peer for its roster and sends the next [`Self::call_at`] to
    /// the leader that it names. Without this, the calls stay on the node
    /// that answered the last one, even one that lags behind what the leader
    /// committed since. They stay there when the peer names no leader.
    pub async fn return_to_leader(&self) {
        if self.refresh_nodes().await.is_ok() && self.inner.leader.get().is_some() {
            self.inner.bounded_reader.set(None);
        }
    }

    /// Sends a read of command `code` over the connection of `source` and
    /// decodes the reply as `S`. The call does not retry.
    ///
    /// # Errors
    /// Returns [`LinkError::ConnectionLost`] when that connection ended,
    /// after which the node can have restarted with older metadata, else the
    /// error of the request.
    pub async fn call_source<R: WireEncode, S: WireDecode>(
        &self,
        source: &ReplySource,
        code: u32,
        request: &R,
    ) -> Result<S, LinkError> {
        let payload = self
            .request_on(
                (&source.node, &source.connection),
                code,
                self.read_context(),
                (request, None),
                self.deadline(),
            )
            .await?;
        Ok(S::decode_from(payload.bytes())?)
    }

    /// [`Self::call`] for a command whose reply has no payload.
    ///
    /// # Errors
    /// As [`Self::call`].
    pub async fn send<R: WireEncode>(&self, code: u32, request: &R) -> Result<(), LinkError> {
        self.cluster_exchange(code, request, 0).await.map(drop)
    }

    /// [`Self::send`] of the `CreateConsumerGroup` of this cluster's link
    /// group. The revision of the topic goes only to a node bound at
    /// [`LINK_GENERATION_PROTOCOL`] or later. An earlier node would commit
    /// the op with the revision unchecked, and a later build that replays it
    /// from the log checks it, so a topic replaced in between would lose
    /// the group on replay and shift the ids of the groups after it.
    ///
    /// # Errors
    /// As [`Self::call`].
    pub async fn create_link_group(
        &self,
        request: &CreateLinkGroupRequest,
    ) -> Result<(), LinkError> {
        self.cluster_exchange(CREATE_CONSUMER_GROUP_CODE, &LinkGroupBody(request), 0)
            .await
            .map(drop)
    }

    /// Sends the request of command `code` to the primary of a partition and
    /// decodes the reply as `S`.
    ///
    /// For the commands the primary of a partition serves, such as the read
    /// and the store of a consumer offset. Retries as [`Self::call`] does,
    /// and asks for the route again when the primary moved. The writes of
    /// one partition go out one at a time.
    ///
    /// # Errors
    /// Returns [`LinkError::Fenced`] when the partition has another history
    /// than `target` names, else the last [`LinkError`].
    pub async fn call_partition<R: WireEncode, S: WireDecode>(
        &self,
        code: u32,
        target: &PartitionTarget,
        request: &R,
    ) -> Result<S, LinkError> {
        let payload = self.partition_exchange(code, target, request).await?;
        Ok(S::decode_from(payload.bytes())?)
    }

    /// [`Self::call_partition`] for a command whose reply has no payload.
    ///
    /// # Errors
    /// As [`Self::call_partition`].
    pub async fn send_partition<R: WireEncode>(
        &self,
        code: u32,
        target: &PartitionTarget,
        request: &R,
    ) -> Result<(), LinkError> {
        self.partition_exchange(code, target, request)
            .await
            .map(drop)
    }

    /// [`Self::send_partition`] of the `StoreConsumerOffset` of a shadow
    /// partition's position in this cluster's link group. The revision of
    /// the shadow partition goes only to a node bound at
    /// [`LINK_GENERATION_PROTOCOL`] or later, as the link generation in
    /// `target` does. An earlier node gets the store alone.
    ///
    /// # Errors
    /// As [`Self::call_partition`].
    pub async fn store_link_offset(
        &self,
        target: &PartitionTarget,
        request: &StoreLinkOffsetRequest,
    ) -> Result<(), LinkError> {
        self.partition_exchange(STORE_CONSUMER_OFFSET_CODE, target, &LinkStoreBody(request))
            .await
            .map(drop)
    }

    /// The primary and the history of a partition, from the cache or from
    /// the peer.
    ///
    /// # Errors
    /// Returns [`LinkError::Rejected`] when the peer has no such partition,
    /// and a retryable error while no node names a primary.
    pub async fn partition_route(&self, key: &PartitionKey) -> Result<PartitionRoute, LinkError> {
        self.resolve_route(key, self.deadline()).await
    }

    /// Look up the routes in input order with one roster refresh budget for the batch.
    pub async fn partition_routes(
        &self,
        keys: impl IntoIterator<Item = PartitionKey>,
    ) -> Vec<Result<PartitionRoute, LinkError>> {
        let keys = keys.into_iter();
        let mut routes = Vec::with_capacity(keys.size_hint().0);
        self.route_partitions(keys.map(|key| ((), key)), |(), result| routes.push(result))
            .await;
        routes
    }

    /// Deliver each result with its target as soon as the route is known, sharing one roster refresh across the batch.
    pub async fn route_partitions<T>(
        &self,
        targets: impl IntoIterator<Item = (T, PartitionKey)>,
        mut visit: impl FnMut(T, Result<PartitionRoute, LinkError>),
    ) {
        let refreshed = Mutex::new(RosterRefresh::for_batch(self.inner.nodes_known.get()));
        let mut roster = None;
        for (target, key) in targets {
            if let Some(route) = self.cached_route(&key) {
                visit(target, Ok(route));
                continue;
            }
            let deadline = self.deadline();
            if roster.is_none() {
                roster = Some(self.ensure_nodes(deadline).await);
            }
            if let Some(Err(error)) = &roster {
                visit(target, Err(error.clone()));
            } else {
                visit(
                    target,
                    self.lookup_route(&key, None, deadline, &refreshed).await,
                );
            }
        }
    }

    /// Reads the targets of `request`, each from the primary of its
    /// partition, and returns one entry per target in the order of the
    /// targets.
    ///
    /// Targets of different nodes go out as one request per node, at once,
    /// and each node applies `wait`, `min_count`, `count` and `max_bytes` to
    /// its own targets. The call does not retry: a partition that was not
    /// read carries its error, and the link has already dropped the route of
    /// a primary that moved or did not answer, so the next fetch asks for it
    /// again. A partition that the reply carries nothing of has
    /// [`LinkError::NotRead`], as the peer answers a wait that ended with no
    /// message for it.
    ///
    /// # Errors
    /// Returns an error when the request names no partition or no node of
    /// the peer cluster is reachable. Every other failure is the status of a
    /// partition, also [`LinkError::InvalidRequest`] for limits the peer
    /// would refuse.
    pub async fn fetch(&self, request: &FetchRequest) -> Result<Vec<FetchedPartition>, LinkError> {
        Ok(self
            .fetch_served(request)
            .await?
            .into_iter()
            .map(|served| served.partition)
            .collect())
    }

    /// [`Self::fetch`], with the node that each partition's read went to.
    ///
    /// # Errors
    /// As [`Self::fetch`].
    pub async fn fetch_served(
        &self,
        request: &FetchRequest,
    ) -> Result<Vec<ServedPartition>, LinkError> {
        if request.targets.is_empty() {
            return Err(LinkError::InvalidRequest(WireError::Validation(
                "fetch names no partition".into(),
            )));
        }
        let refreshed = Mutex::new(RosterRefresh::for_batch(self.inner.nodes_known.get()));
        self.ensure_nodes(self.deadline()).await?;
        let mut partitions = Vec::with_capacity(request.targets.len());
        let mut groups: Vec<FetchGroup> = Vec::new();
        let lookups = stream::iter(&request.targets)
            .map(|target| async {
                let deadline = self.deadline();
                let key = PartitionKey {
                    stream_id: request.stream_id.clone(),
                    topic_id: request.topic_id.clone(),
                    partition_id: target.partition_id,
                };
                let route = self
                    .lookup_route(&key, target.incarnation, deadline, &refreshed)
                    .await;
                if let Ok(resolved) = &route
                    && self.replica_node(resolved.primary_replica).is_none()
                {
                    let _: Option<SocketAddr> = self.refresh_once(&refreshed, deadline).await;
                }
                (key, route)
            })
            .buffered(MAX_ROUTE_LOOKUPS_IN_FLIGHT);
        let mut lookups = std::pin::pin!(lookups);
        while let Some((key, result)) = lookups.next().await {
            let index = partitions.len();
            let target = &request.targets[index];
            let route = match result {
                Ok(route) => route,
                Err(error) => {
                    partitions.push(Some(ServedPartition {
                        partition: FetchedPartition::failed(target.partition_id, error),
                        node: None,
                    }));
                    continue;
                }
            };
            partitions.push(None);
            let wire = target.to_wire(target.incarnation.unwrap_or(route.incarnation));
            match groups
                .iter_mut()
                .find(|group| group.replica == route.primary_replica)
            {
                Some(group) => group.push(index, key, route, wire),
                None => groups.push(FetchGroup::new(
                    route,
                    index,
                    key,
                    wire,
                    request.targets.len(),
                    self.inner.session.borrow().fence(),
                )),
            }
        }
        let replies = join_all(
            groups
                .iter_mut()
                .map(|group| self.fetch_from(request, group)),
        )
        .await;
        for (group, reply) in groups.iter().zip(replies) {
            self.place_sections(group, reply, &mut partitions);
        }
        Ok(partitions.into_iter().flatten().collect())
    }

    /// Sends a request of command `code` to each node of the peer cluster
    /// that its roster lists, at once, and decodes each reply as `S`.
    /// `request` builds the request of a node from its address, so a caller
    /// can tell each node what it holds of that node's last answer.
    ///
    /// For a read whose answer differs from node to node, such as what each
    /// node holds of the partitions that it leads. The call does not retry:
    /// a node that did not answer carries its error, by its address.
    ///
    /// # Errors
    /// Returns an error when the link knows no node of the peer cluster and
    /// none answers the request for its roster.
    pub async fn call_each_node<R: WireEncode, S: WireDecode>(
        &self,
        code: u32,
        request: impl Fn(SocketAddr) -> R,
    ) -> Result<Vec<(SocketAddr, Result<S, LinkError>)>, LinkError> {
        let deadline = self.deadline();
        self.ensure_nodes(deadline).await?;
        let nodes = self.roster_nodes();
        if nodes.is_empty() || self.inner.omitted_roster_nodes.get() {
            // The peer listed no reachable node, or omitted nodes whose names
            // are not resolved or have no TCP port yet, so ask again once the
            // full roster can be reached.
            self.inner.nodes_known.set(false);
            return Err(LinkError::Unreachable);
        }
        let context = self.read_context();
        let requests: Vec<R> = nodes.iter().map(|node| request(node.address)).collect();
        let replies = join_all(nodes.iter().zip(&requests).map(|(node, node_request)| {
            self.node_request(node, code, context, (node_request, None), deadline)
        }))
        .await;
        Ok(nodes
            .iter()
            .zip(replies)
            .map(|(node, reply)| {
                let decoded = reply.and_then(|payload| Ok(S::decode_from(payload.bytes())?));
                (node.address, decoded)
            })
            .collect())
    }

    /// Sends a request of command `code` to the node at `address`, one that
    /// [`Self::call_each_node`] answered for, and decodes the reply as `S`.
    /// The call does not retry.
    ///
    /// # Errors
    /// Returns [`LinkError::Unreachable`] when the roster no longer lists the
    /// node, else the error of the request.
    pub async fn call_node<R: WireEncode, S: WireDecode>(
        &self,
        code: u32,
        address: SocketAddr,
        request: &R,
    ) -> Result<S, LinkError> {
        let deadline = self.deadline();
        let node = self
            .roster_nodes()
            .into_iter()
            .find(|node| node.address == address)
            .ok_or(LinkError::Unreachable)?;
        let payload = self
            .node_request(&node, code, self.read_context(), (request, None), deadline)
            .await?;
        Ok(S::decode_from(payload.bytes())?)
    }
}

/// The targets of a fetch that one node serves.
struct FetchGroup {
    replica: u8,
    /// The node the read went to, `None` until it is sent there over a
    /// connection of the current session.
    node: Option<SocketAddr>,
    fence: u64,
    /// Where each target sits in the request, with the key of its route.
    members: Vec<(usize, PartitionKey, PartitionRoute)>,
    targets: Vec<FetchMessagesTarget>,
}

impl FetchGroup {
    fn new(
        route: PartitionRoute,
        index: usize,
        key: PartitionKey,
        target: FetchMessagesTarget,
        capacity: usize,
        fence: u64,
    ) -> Self {
        let mut group = Self {
            replica: route.primary_replica,
            node: None,
            fence,
            members: Vec::with_capacity(capacity),
            targets: Vec::with_capacity(capacity),
        };
        group.push(index, key, route, target);
        group
    }

    fn push(
        &mut self,
        index: usize,
        key: PartitionKey,
        route: PartitionRoute,
        target: FetchMessagesTarget,
    ) {
        self.members.push((index, key, route));
        self.targets.push(target);
    }
}

/// Whether a node bound at `protocol` reads what [`LINK_GENERATION_PROTOCOL`]
/// added for the link of a peer cluster.
const fn reads_link_fields(protocol: u32) -> bool {
    protocol & !ROUTES_BY_EPOCH >= LINK_GENERATION_PROTOCOL
}

/// The body of a request, which can depend on the client protocol that the
/// node taking it negotiated.
trait RequestBody {
    /// The frame of the request to a node bound at `protocol`, with room for
    /// the header.
    fn frame(&self, protocol: u32) -> BytesMut;
}

impl<R: WireEncode> RequestBody for R {
    fn frame(&self, _protocol: u32) -> BytesMut {
        request_frame(self)
    }
}

/// The body of [`PeerLink::create_link_group`].
struct LinkGroupBody<'a>(&'a CreateLinkGroupRequest);

impl RequestBody for LinkGroupBody<'_> {
    fn frame(&self, protocol: u32) -> BytesMut {
        if reads_link_fields(protocol) {
            request_frame(self.0)
        } else {
            request_frame(&self.0.group)
        }
    }
}

/// The body of [`PeerLink::store_link_offset`].
struct LinkStoreBody<'a>(&'a StoreLinkOffsetRequest);

impl RequestBody for LinkStoreBody<'_> {
    fn frame(&self, protocol: u32) -> BytesMut {
        if reads_link_fields(protocol) {
            request_frame(self.0)
        } else {
            request_frame(&self.0.store)
        }
    }
}

/// The reply frame of a call and where its payload sits.
struct Payload {
    frame: Owned<MESSAGE_ALIGN>,
    range: Range<usize>,
}

impl Payload {
    fn bytes(&self) -> &[u8] {
        &self.frame.as_slice()[self.range.clone()]
    }
}

impl PeerLink {
    async fn cluster_exchange<R: RequestBody>(
        &self,
        code: u32,
        request: &R,
        minimum_metadata_op: u64,
    ) -> Result<(Payload, ReplySource), LinkError> {
        let replicated = operation_for_code(code) != Operation::NonReplicated;
        let _lane = if replicated {
            Some(self.inner.metadata_lane.lock().await)
        } else {
            None
        };
        let deadline = self.deadline();
        let mut retries = Retries::new(deadline);
        let write = replicated.then(WriteId::default);
        let mut attempt = 0_usize;
        let mut refused = None;
        loop {
            let node = if minimum_metadata_op > 0 {
                self.bounded_read_node()?
            } else {
                self.cluster_node(attempt, refused)?
            };
            let context = if replicated {
                PartitionContext::default()
            } else {
                let seen = self.read_context();
                PartitionContext {
                    metadata_op: seen.metadata_op.max(minimum_metadata_op),
                    ..seen
                }
            };
            let answer = match self.connection(&node).await {
                Ok(connection) => self
                    .request_on(
                        (&node, &connection),
                        code,
                        context,
                        (request, write.as_ref()),
                        deadline,
                    )
                    .await
                    .map(|payload| (payload, connection)),
                Err(error) => Err(error),
            };
            let error = match answer {
                Ok((payload, connection)) => {
                    if replicated {
                        self.inner.leader.set(Some(node.address));
                    }
                    if minimum_metadata_op > 0 {
                        self.inner.bounded_reader.set(Some(node.address));
                    }
                    return Ok((payload, ReplySource { node, connection }));
                }
                Err(error) => error,
            };
            if minimum_metadata_op > 0 && error.is_retryable() {
                self.pass_over_bounded_reader(&node);
            }
            if matches!(error, LinkError::NotPrimary) {
                self.leader_moved(&node, deadline).await;
            }
            if matches!(
                error,
                LinkError::NotPrimary | LinkError::Unreachable | LinkError::ConnectionLost
            ) {
                refused = Some(node.address);
                attempt += 1;
            }
            if !retries.should_retry(&error, write.as_ref()) || !retries.pause().await {
                return Err(WriteId::settle(write.as_ref(), error));
            }
        }
    }

    async fn partition_exchange<R: RequestBody>(
        &self,
        code: u32,
        target: &PartitionTarget,
        request: &R,
    ) -> Result<Payload, LinkError> {
        let replicated = operation_for_code(code) != Operation::NonReplicated;
        let lane = replicated.then(|| self.partition_lane(&target.key));
        let _lane = match &lane {
            Some(lane) => Some(lane.lock().await),
            None => None,
        };
        let deadline = self.deadline();
        let mut retries = Retries::new(deadline);
        let write = replicated.then(WriteId::default);
        loop {
            let error = match self
                .partition_attempt(code, target, (request, write.as_ref()), deadline)
                .await
            {
                Ok(payload) => return Ok(payload),
                Err(error) => error,
            };
            if !retries.should_retry(&error, write.as_ref()) || !retries.pause().await {
                return Err(WriteId::settle(write.as_ref(), error));
            }
        }
    }

    async fn partition_attempt<R: RequestBody>(
        &self,
        code: u32,
        target: &PartitionTarget,
        request: (&R, Option<&WriteId>),
        deadline: Instant,
    ) -> Result<Payload, LinkError> {
        let refreshed = Mutex::new(RosterRefresh::for_batch(self.inner.nodes_known.get()));
        self.ensure_nodes(deadline).await?;
        let route = self
            .lookup_route(&target.key, target.incarnation, deadline, &refreshed)
            .await?;
        let replica = route.primary_replica;
        if *refreshed.lock().await == RosterRefresh::Available
            && self.replica_node(replica).is_none()
        {
            self.try_refresh_nodes(deadline).await;
        }
        let Some(node) = self.replica_node(replica) else {
            self.forget_node(&target.key, replica);
            return Err(LinkError::NotPrimary);
        };
        let (fence, metadata_op) = {
            let session = self.inner.session.borrow();
            (session.fence(), session.metadata_watermark())
        };
        let reply = match self.connection(&node).await {
            Ok(connection) => {
                let context = PartitionContext {
                    incarnation: target.incarnation.unwrap_or(route.incarnation),
                    owner_generation: target.generation.at(connection.bound().protocol),
                    metadata_op,
                };
                self.request_on((&node, &connection), code, context, request, deadline)
                    .await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = &reply {
            self.note_partition_error(&target.key, fence, route, error);
        }
        reply
    }

    fn cached_route(&self, key: &PartitionKey) -> Option<PartitionRoute> {
        let session = self.inner.session.borrow();
        self.inner
            .routes
            .borrow()
            .fresh(key, session.fence(), session.metadata_watermark())
    }

    async fn resolve_route(
        &self,
        key: &PartitionKey,
        deadline: Instant,
    ) -> Result<PartitionRoute, LinkError> {
        if let Some(route) = self.cached_route(key) {
            return Ok(route);
        }
        self.ensure_nodes(deadline).await?;
        let refreshed = Mutex::new(RosterRefresh::Available);
        self.lookup_route(key, None, deadline, &refreshed).await
    }

    /// The route of `key`, from the cache or from the nodes in the order of
    /// [`Self::route_candidates`]. With `incarnation`, a route of another
    /// history is passed over while a later node may name that one, since a
    /// node whose metadata lags the create of a recreated topic names the
    /// old one. When no node names it, the first route of another history is
    /// taken, so the request goes out and the peer fences it.
    async fn lookup_route(
        &self,
        key: &PartitionKey,
        incarnation: Option<u64>,
        deadline: Instant,
        refreshed: &Mutex<RosterRefresh>,
    ) -> Result<PartitionRoute, LinkError> {
        let names_history =
            |route: &PartitionRoute| incarnation.is_none_or(|named| named == route.incarnation);
        if let Some(route) = self.cached_route(key).filter(names_history) {
            return Ok(route);
        }
        let request = GetPartitionRouteRequest {
            stream_id: key.stream_id.clone(),
            topic_id: key.topic_id.clone(),
            partition_id: key.partition_id,
        };
        let candidates = self.route_candidates(key, self.inner.session.borrow().fence());
        if candidates.is_empty() {
            // The peer listed no node the link can reach, so it asks again.
            self.inner.nodes_known.set(false);
            return Err(LinkError::Unreachable);
        }
        let leader = self.inner.leader.get();
        // No node named a primary that the link can use: the route settles.
        let mut last = LinkError::NotPrimary;
        let mut unconfirmed_miss = false;
        let mut other_histories = Vec::new();
        for node in candidates {
            let connection = match self.connection(&node).await {
                Ok(connection) => connection,
                Err(error @ (LinkError::Permission(_) | LinkError::Protocol(_))) => {
                    return Err(error);
                }
                Err(error) => {
                    last = error;
                    continue;
                }
            };
            let fence = connection.bound().fence;
            let legacy = connection.bound().protocol & ROUTES_BY_EPOCH == 0;
            let route_code = if legacy {
                GET_PARTITION_ROUTE_CODE
            } else {
                GET_PARTITION_EPOCH_ROUTE_CODE
            };
            let source = node.replica_id.get();
            let confirmation = self.inner.routes.borrow().confirmation(key, fence, source);
            let answer = self
                .request_on(
                    (&node, &connection),
                    route_code,
                    self.read_context(),
                    (&request, None),
                    deadline,
                )
                .await;
            match answer {
                Ok(payload) => {
                    let route: PartitionRoute = if legacy {
                        PartitionRouteResponse::decode_from(payload.bytes())?.into()
                    } else {
                        PartitionEpochRouteResponse::decode_from(payload.bytes())?.into()
                    };
                    // Zero is the answer of a node that does not serve the
                    // partition yet.
                    if route.incarnation != 0 && source == node.replica_id.get() {
                        if !names_history(&route) {
                            other_histories.push((fence, route, confirmation));
                        } else if let Some(merged) =
                            self.merge_route(key, fence, route, confirmation)
                        {
                            return Ok(merged);
                        }
                    }
                }
                // A backup can miss a new topic, so only the node with the
                // newest metadata says for good that there is none.
                Err(LinkError::Rejected(IggyError::EpochRoutesRequired)) if legacy => {
                    last = LinkError::NotPrimary;
                }
                Err(LinkError::Rejected(error)) if is_namespace_miss(&error) => {
                    if self.inner.leader.get() == Some(node.address) {
                        if self.refresh_once(refreshed, deadline).await == Some(node.address)
                            && self.inner.leader.get() == Some(node.address)
                        {
                            return Err(LinkError::Rejected(error));
                        }
                        unconfirmed_miss = true;
                    }
                    last = LinkError::NotPrimary;
                }
                Err(LinkError::Rejected(error)) if leader == Some(node.address) => {
                    return Err(LinkError::Rejected(error));
                }
                Err(error @ (LinkError::Permission(_) | LinkError::Protocol(_))) => {
                    return Err(error);
                }
                Err(error) => last = error,
            }
        }
        self.settle_lookup(key, other_histories, unconfirmed_miss, last)
    }

    /// How a lookup ends that no node answered with a route of the history
    /// it names: with the first of `other_histories`, the answers of another
    /// history each with its session fence and confirmation, that the cache
    /// takes, else with `last`.
    fn settle_lookup(
        &self,
        key: &PartitionKey,
        other_histories: Vec<(u64, PartitionRoute, Option<u64>)>,
        unconfirmed_miss: bool,
        last: LinkError,
    ) -> Result<PartitionRoute, LinkError> {
        for (fence, route, confirmation) in other_histories {
            if let Some(merged) = self.merge_route(key, fence, route, confirmation) {
                return Ok(merged);
            }
        }
        if !unconfirmed_miss
            && matches!(
                last,
                LinkError::Unreachable | LinkError::ConnectionLost | LinkError::NotPrimary
            )
        {
            self.inner.nodes_known.set(false);
        }
        Err(last)
    }

    /// Merge the route a node answered in the session `fence`, while that
    /// session lasts and the answer is not older than the newest metadata
    /// reply the link has seen. `None` when the cache does not take it.
    fn merge_route(
        &self,
        key: &PartitionKey,
        fence: u64,
        route: PartitionRoute,
        confirmation: Option<u64>,
    ) -> Option<PartitionRoute> {
        let session = self.inner.session.borrow();
        if session.fence() != fence || route.metadata_op < session.metadata_watermark() {
            return None;
        }
        self.inner
            .routes
            .borrow_mut()
            .merge(key, fence, route, confirmation)
    }

    async fn refresh_once(
        &self,
        refresh: &Mutex<RosterRefresh>,
        deadline: Instant,
    ) -> Option<SocketAddr> {
        let remaining = deadline.checked_duration_since(Instant::now())?;
        let mut state = compio::time::timeout(remaining, refresh.lock())
            .await
            .ok()?;
        if *state == RosterRefresh::Available {
            *state = RosterRefresh::Used;
            if self.refresh_nodes_until(deadline).await.is_ok()
                && let Some(primary) = self.inner.leader.get()
            {
                *state = RosterRefresh::Confirmed(primary);
            }
        }
        match *state {
            RosterRefresh::Confirmed(primary) => Some(primary),
            RosterRefresh::Available | RosterRefresh::Used => None,
        }
    }

    fn route_candidates(&self, key: &PartitionKey, fence: u64) -> Vec<Rc<Node>> {
        let hint = self.inner.routes.borrow().hint(key, fence);
        let mut candidates = self.nodes_leader_first();
        if self.inner.roster.get() != RosterKind::Single {
            candidates.retain(|node| node.replica_id.get().is_some());
        }
        // Stable, so the leader stays in front of the nodes without a hint.
        candidates.sort_by_key(|node| {
            let replica = node.replica_id.get();
            if replica == hint.ask_first {
                0
            } else if replica == hint.ask_last {
                2
            } else {
                1
            }
        });
        candidates
    }

    async fn fetch_from(
        &self,
        request: &FetchRequest,
        group: &mut FetchGroup,
    ) -> Result<Vec<FetchedSection>, LinkError> {
        let reply_margin = self.inner.settings.request_timeout;
        let wire = request.to_wire(std::mem::take(&mut group.targets), reply_margin)?;
        let context = PartitionContext {
            metadata_op: request
                .metadata_op
                .max(self.inner.session.borrow().metadata_watermark()),
            ..PartitionContext::default()
        };
        let expect = Expect::Fetch {
            targets: wire.targets.len(),
            limit: wire.reply_limit(),
        };
        let node = self
            .replica_node(group.replica)
            .ok_or(LinkError::Unreachable)?;
        let connection = self.connection(&node).await?;
        if group.fence != connection.bound().fence
            || self
                .replica_node(group.replica)
                .is_none_or(|current| !Rc::ptr_eq(&current, &node))
        {
            return Err(LinkError::ConnectionLost);
        }
        self.check_bound_session()?;
        group.node = Some(node.address);
        let reply = compio::time::timeout(
            request.request_timeout(reply_margin) + FETCH_REPLY_SLACK,
            connection.request(
                FETCH_MESSAGES_CODE,
                context,
                request_frame(&wire),
                None,
                expect,
            ),
        )
        .await
        .unwrap_or(Err(LinkError::Timeout));
        let reply = match reply {
            Ok(Reply::Fetch(sections)) => Ok(sections),
            // The peer refused the whole request in the status of the reply.
            Ok(Reply::Frame { head, frame }) => Err(head
                .payload(frame.as_slice())
                .err()
                .unwrap_or_else(|| LinkError::malformed("fetch reply has no sections"))),
            Err(error) => Err(error),
        };
        if let Err(error) = &reply {
            self.note_session_error(&connection, error);
        }
        reply
    }

    fn place_sections(
        &self,
        group: &FetchGroup,
        reply: Result<Vec<FetchedSection>, LinkError>,
        partitions: &mut [Option<ServedPartition>],
    ) {
        let served = |partition| ServedPartition {
            partition,
            node: group.node,
        };
        let mut sections = match reply {
            Ok(sections) => sections,
            Err(error) => {
                for (index, key, route) in &group.members {
                    self.note_partition_error(key, group.fence, *route, &error);
                    partitions[*index] = Some(served(FetchedPartition::failed(
                        key.partition_id,
                        error.clone(),
                    )));
                }
                return;
            }
        };
        for (index, key, route) in &group.members {
            let section = sections
                .iter()
                .position(|section| section.header.partition_id == key.partition_id)
                .map(|position| sections.swap_remove(position));
            let partition = match section {
                Some(section) if section.header.status == STATUS_OK => FetchedPartition {
                    partition_id: key.partition_id,
                    status: Ok(()),
                    current_offset: section.header.current_offset,
                    next_offset: section.header.next_offset,
                    messages_count: section.header.messages_count,
                    context: section.header.context,
                    batches: section.batches,
                },
                Some(section) => {
                    let error = LinkError::from(IggyError::from_code(section.header.status));
                    self.note_partition_error(key, group.fence, *route, &error);
                    FetchedPartition::failed(key.partition_id, error)
                }
                None => FetchedPartition::failed(key.partition_id, LinkError::NotRead),
            };
            partitions[*index] = Some(served(partition));
        }
    }

    /// One request to one node, without a retry. `write` holds the request
    /// id of a write, which every attempt in one session carries.
    async fn node_request<R: WireEncode>(
        &self,
        node: &Node,
        code: u32,
        context: PartitionContext,
        (request, write): (&R, Option<&WriteId>),
        deadline: Instant,
    ) -> Result<Payload, LinkError> {
        let connection = self.connection(node).await?;
        self.request_on(
            (node, &connection),
            code,
            context,
            (request, write),
            deadline,
        )
        .await
    }

    async fn request_on<R: RequestBody>(
        &self,
        (node, connection): (&Node, &Rc<Connection>),
        code: u32,
        context: PartitionContext,
        (request, write): (&R, Option<&WriteId>),
        deadline: Instant,
    ) -> Result<Payload, LinkError> {
        self.check_bound_session()?;
        let request_id = match write {
            Some(write) => Some(write.for_attempt(connection.bound(), &self.inner.session)?),
            None => None,
        };
        let reply = compio::time::timeout(
            deadline.saturating_duration_since(Instant::now()),
            connection.request(
                code,
                context,
                request.frame(connection.bound().protocol),
                request_id,
                Expect::Frame,
            ),
        )
        .await
        .unwrap_or(Err(LinkError::Timeout));
        let payload = match reply {
            Ok(Reply::Frame { head, frame }) => head
                .payload(frame.as_slice())
                .map(|range| Payload { frame, range }),
            Ok(Reply::Fetch(_)) => Err(LinkError::malformed("reply is not a frame")),
            Err(error) => Err(error),
        };
        if payload.is_ok()
            && matches!(
                code,
                GET_PARTITION_EPOCH_ROUTE_CODE | GET_PARTITION_ROUTE_CODE
            )
            && self
                .live_connection(node)
                .is_none_or(|active| !Rc::ptr_eq(&active, connection))
        {
            return Err(LinkError::ConnectionLost);
        }
        if let Err(error) = &payload {
            self.note_session_error(connection, error);
        }
        payload
    }

    /// The connection to `node`, opened when there is none. While the node
    /// is in its backoff the call fails at once, so a peer that is down
    /// costs its callers no wait.
    async fn connection(&self, node: &Node) -> Result<Rc<Connection>, LinkError> {
        if let Some(connection) = self.live_connection(node) {
            return Ok(connection);
        }
        let _connecting = node.connecting.lock().await;
        if let Some(connection) = self.live_connection(node) {
            return Ok(connection);
        }
        if node
            .retry_at
            .get()
            .is_some_and(|retry_at| Instant::now() < retry_at)
        {
            return Err(LinkError::Unreachable);
        }
        let settings = &self.inner.settings;
        let opened = Box::pin(Connection::open(
            node.address,
            self.inner.tls.as_ref(),
            settings,
            Rc::clone(&self.inner.session),
        ))
        .await;
        match opened {
            Ok(connection) => {
                let connection = Rc::new(connection);
                let _: Option<Rc<Connection>> =
                    node.connection.replace(Some(Rc::clone(&connection)));
                node.retry_at.set(None);
                node.backoff.set(settings.reconnect_backoff);
                Ok(connection)
            }
            Err(error) => {
                if matches!(
                    error,
                    LinkError::Unreachable | LinkError::ConnectionLost | LinkError::Timeout
                ) {
                    let backoff = node.backoff.get();
                    node.retry_at.set(Some(Instant::now() + backoff));
                    node.backoff
                        .set((backoff * 2).min(settings.reconnect_backoff_max));
                    debug!(address = %node.address, ?backoff, "peer node is unreachable");
                }
                Err(error)
            }
        }
    }

    /// Opening a connection can register a new session, possibly on another
    /// cluster at the same address, so this runs after it and before the
    /// request goes out.
    fn check_bound_session(&self) -> Result<(), LinkError> {
        match self.bound_to {
            Some(bound_to) if self.session() != Some(bound_to) => Err(LinkError::SessionChanged),
            _ => Ok(()),
        }
    }

    /// The open connection of `node`, unless it ended or belongs to a
    /// session the link no longer has.
    fn live_connection(&self, node: &Node) -> Option<Rc<Connection>> {
        let session = self.inner.session.borrow().bound();
        let mut connection = node.connection.borrow_mut();
        if connection.as_ref().is_some_and(|open| {
            open.is_closed() || session.is_none_or(|current| !open.bound().same_session(current))
        }) {
            *connection = None;
        }
        connection.clone()
    }

    /// A refusal as unauthenticated on a bound connection means the peer
    /// dropped the session, and one as an invalid session that it holds
    /// another session of the client, so the next call signs in again. A
    /// link without epoch routing also resets on `EpochRoutesRequired` so
    /// login can negotiate that capability.
    fn note_session_error(&self, connection: &Connection, error: &LinkError) {
        let bound = connection.bound();
        let should_reset =
            matches!(
                error,
                LinkError::Permission(IggyError::Unauthenticated)
                    | LinkError::Rejected(IggyError::InvalidSession(_))
            ) || (matches!(error, LinkError::Rejected(IggyError::EpochRoutesRequired))
                && bound.protocol & ROUTES_BY_EPOCH == 0);
        if should_reset
            && let Err(reset_error) = self
                .inner
                .session
                .borrow_mut()
                .reset(bound.fence, bound.session)
        {
            warn!(error = %reset_error, "cannot start a new peer session");
        }
    }

    fn note_partition_error(
        &self,
        key: &PartitionKey,
        fence: u64,
        route: PartitionRoute,
        error: &LinkError,
    ) {
        if self.inner.session.borrow().fence() != fence {
            return;
        }
        let replica = route.primary_replica;
        if matches!(
            error,
            LinkError::ConnectionLost | LinkError::Unreachable | LinkError::Timeout
        ) {
            self.inner.nodes_known.set(false);
        }
        let mut routes = self.inner.routes.borrow_mut();
        match error {
            LinkError::NotPrimary => routes.not_primary(key, fence, route),
            LinkError::ConnectionLost
            | LinkError::Unreachable
            | LinkError::Timeout
            | LinkError::Transient(IggyError::TransientNotAccepted) => {
                routes.failed(key, fence, replica);
            }
            LinkError::Fenced => routes.fenced(key, fence, replica),
            LinkError::Rejected(IggyError::EpochRoutesRequired) => routes.invalidate(key, fence),
            LinkError::Transient(_)
            | LinkError::NotCommitted
            | LinkError::NotRead
            | LinkError::SessionChanged
            | LinkError::Permission(_)
            | LinkError::Rejected(_)
            | LinkError::Protocol(_)
            | LinkError::InvalidRequest(_)
            | LinkError::Settings(_) => {}
        }
    }

    fn partition_lane(&self, key: &PartitionKey) -> Lane {
        let mut lanes = self.inner.partition_lanes.borrow_mut();
        if let Some(lane) = lanes.get(key) {
            return Rc::clone(lane);
        }
        if lanes.len() >= MAX_IDLE_PARTITION_LANES {
            lanes.retain(|_, lane| Rc::strong_count(lane) > 1);
        }
        let lane = Lane::default();
        let _: Option<Lane> = lanes.insert(key.clone(), Rc::clone(&lane));
        lane
    }

    /// The route names a replica the link has no address for.
    fn forget_node(&self, key: &PartitionKey, replica: u8) {
        let fence = self.inner.session.borrow().fence();
        self.inner.routes.borrow_mut().failed(key, fence, replica);
        self.inner.nodes_known.set(false);
    }

    async fn ensure_nodes(&self, deadline: Instant) -> Result<(), LinkError> {
        if self.inner.nodes_known.get() {
            return Ok(());
        }
        self.refresh_nodes_until(deadline).await.map(drop)
    }

    async fn leader_moved(&self, refused: &Node, deadline: Instant) {
        if self.inner.leader.get() == Some(refused.address) {
            self.inner.leader.set(None);
        }
        self.try_refresh_nodes(deadline).await;
    }

    async fn try_refresh_nodes(&self, deadline: Instant) {
        if let Err(error) = self.refresh_nodes_until(deadline).await {
            debug!(%error, "cannot refresh the peer cluster roster");
        }
    }

    fn apply_roster(&self, roster: &ClusterMetadataResponse, via: &Node) {
        let inner = &self.inner;
        // The one node of a cluster names the address it listens on, which
        // need not be the one it is reached at.
        if roster.nodes.len() > 1
            || roster.nodes.first().is_some_and(|node| {
                via.replica_id.get().is_some_and(|id| id != node.replica_id)
                    || inner.nodes.borrow().iter().any(|known| {
                        known
                            .replica_id
                            .get()
                            .is_some_and(|id| id != node.replica_id)
                    })
            })
        {
            inner.roster.set(RosterKind::Clustered);
        }
        if inner.roster.get() != RosterKind::Clustered {
            via.replica_id
                .set(roster.nodes.first().map(|node| node.replica_id));
            inner.leader.set(Some(via.address));
            inner.roster.set(RosterKind::Single);
            inner.nodes_known.set(true);
            inner.omitted_roster_nodes.set(false);
            inner.unresolved_hosts.borrow_mut().clear();
            self.keep_nodes(&[via.address]);
            return;
        }
        let mut nodes = inner.nodes.borrow_mut();
        let previous: Vec<Option<u8>> = nodes
            .iter()
            .map(|node| node.replica_id.replace(None))
            .collect();
        let mut listed_addresses = Vec::with_capacity(roster.nodes.len());
        let mut leader = None;
        let mut unresolved = Vec::new();
        let mut omitted = false;
        for listed in &roster.nodes {
            let Some(ip) = inner.settings.host_address(&listed.ip) else {
                if !inner.unresolved_hosts.borrow().contains(&listed.ip) {
                    warn!(node = %listed.name, host = %listed.ip, "no address for the host name of a peer node");
                }
                unresolved.push(listed.ip.clone());
                omitted = true;
                continue;
            };
            if listed.tcp_port == 0 {
                omitted = true;
                continue;
            }
            let address = SocketAddr::new(ip, listed.tcp_port);
            listed_addresses.push(address);
            let known = nodes.iter().position(|node| node.address == address);
            let position = known.unwrap_or_else(|| {
                nodes.push(Rc::new(Node::new(
                    address,
                    inner.settings.reconnect_backoff,
                )));
                nodes.len() - 1
            });
            nodes[position].replica_id.set(Some(listed.replica_id));
            if listed.role == ClusterNodeRole::Leader as u8 {
                leader = Some(address);
            }
        }
        for (node, before) in nodes.iter().zip(previous) {
            if before.is_some() && before != node.replica_id.get() {
                node.close_connection();
            }
        }
        inner.leader.set(leader);
        inner.nodes_known.set(true);
        inner.omitted_roster_nodes.set(omitted);
        let _: Vec<String> = inner.unresolved_hosts.replace(unresolved);
        drop(nodes);
        self.keep_nodes(&listed_addresses);
    }

    /// Drops every node that is neither a seed nor at one of `listed`, so a
    /// node that left the roster or moved to another address is no longer
    /// dialled. The seeds stay: the link reaches the cluster through them
    /// when no listed node answers.
    fn keep_nodes(&self, listed: &[SocketAddr]) {
        let seeds = &self.inner.settings.addresses;
        let mut nodes = self.inner.nodes.borrow_mut();
        nodes.retain(|node| {
            // A seed the roster omits may be the node that answered, and its
            // connection still carries the reads of that sign-in.
            if listed.contains(&node.address) || seeds.contains(&node.address) {
                return true;
            }
            node.close_connection();
            false
        });
    }

    /// The node for a call to the cluster: the leader, unless it is the node
    /// that just `refused`, and else each node in turn.
    fn cluster_node(
        &self,
        attempt: usize,
        refused: Option<SocketAddr>,
    ) -> Result<Rc<Node>, LinkError> {
        let nodes = self.inner.nodes.borrow();
        let leader = self
            .inner
            .leader
            .get()
            .filter(|leader| Some(*leader) != refused);
        nodes
            .iter()
            .find(|node| leader == Some(node.address))
            .or_else(|| nodes.get(attempt % nodes.len().max(1)))
            .cloned()
            .ok_or(LinkError::Unreachable)
    }

    fn bounded_read_node(&self) -> Result<Rc<Node>, LinkError> {
        let nodes = self.inner.nodes.borrow();
        let find =
            |address: Option<SocketAddr>| nodes.iter().find(|node| address == Some(node.address));
        find(self.inner.bounded_reader.get())
            .or_else(|| find(self.inner.leader.get()))
            .or_else(|| nodes.first())
            .cloned()
            .ok_or(LinkError::Unreachable)
    }

    /// Makes the next read with a minimum op ask the node after `failed`.
    fn pass_over_bounded_reader(&self, failed: &Node) {
        let nodes = self.inner.nodes.borrow();
        let next = nodes
            .iter()
            .position(|node| node.address == failed.address)
            .and_then(|position| nodes.get((position + 1) % nodes.len()));
        self.inner.bounded_reader.set(next.map(|node| node.address));
    }

    fn nodes_leader_first(&self) -> Vec<Rc<Node>> {
        let leader = self.inner.leader.get();
        let mut nodes = self.inner.nodes.borrow().clone();
        nodes.sort_by_key(|node| leader != Some(node.address));
        nodes
    }

    /// The nodes of the peer's roster: the one node of a cluster of one, as
    /// it was reached, and else each listed node the link has an address for.
    fn roster_nodes(&self) -> Vec<Rc<Node>> {
        let leader = self.inner.leader.get();
        let single_node = self.inner.roster.get() == RosterKind::Single;
        self.inner
            .nodes
            .borrow()
            .iter()
            .filter(|node| {
                if single_node {
                    leader == Some(node.address)
                } else {
                    node.replica_id.get().is_some()
                }
            })
            .cloned()
            .collect()
    }

    fn replica_node(&self, replica: u8) -> Option<Rc<Node>> {
        let leader = self.inner.leader.get();
        let single_node = self.inner.roster.get() == RosterKind::Single;
        self.inner
            .nodes
            .borrow()
            .iter()
            .find(|node| {
                if single_node {
                    leader == Some(node.address)
                        && node.replica_id.get().is_none_or(|id| id == replica)
                } else {
                    node.replica_id.get() == Some(replica)
                }
            })
            .cloned()
    }

    /// The context of a read: no node answers it from metadata older than
    /// the newest metadata reply the link has seen.
    fn read_context(&self) -> PartitionContext {
        PartitionContext {
            metadata_op: self.inner.session.borrow().metadata_watermark(),
            ..PartitionContext::default()
        }
    }

    fn deadline(&self) -> Instant {
        Instant::now() + self.inner.settings.request_timeout
    }
}

impl Node {
    const fn new(address: SocketAddr, backoff: Duration) -> Self {
        Self {
            address,
            replica_id: Cell::new(None),
            connection: RefCell::new(None),
            connecting: futures::lock::Mutex::new(()),
            retry_at: Cell::new(None),
            backoff: Cell::new(backoff),
        }
    }

    fn close_connection(&self) {
        if let Some(connection) = self.connection.borrow_mut().take() {
            connection.close();
        }
    }
}

const fn is_namespace_miss(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::StreamIdNotFound(_)
            | IggyError::StreamNameNotFound(_)
            | IggyError::TopicIdNotFound(_, _)
            | IggyError::TopicNameNotFound(_, _)
            | IggyError::PartitionNotFound(_, _, _)
    )
}

/// The request id of one write, drawn by its first attempt.
///
/// Every attempt in the session that drew the id carries it, so the peer
/// applies the write at most once and answers a replay with the outcome of
/// the attempt before. A new id would make the replay a second write.
#[derive(Debug, Default)]
struct WriteId {
    drawn: Cell<Option<(Bound, u64)>>,
    /// An attempt came back not committed: the write can still commit under
    /// the drawn id.
    in_doubt: Cell<bool>,
    /// The session changed while the write was in doubt.
    stranded: Cell<bool>,
}

impl WriteId {
    /// The id of an attempt on a connection bound to `bound`. A write in
    /// doubt does not move to another session, where the peer cannot match
    /// its replay.
    fn for_attempt(&self, bound: Bound, session: &RefCell<Session>) -> Result<u64, LinkError> {
        match self.drawn.get() {
            Some((drawn_in, id)) if drawn_in.same_session(bound) => Ok(id),
            Some(_) if self.in_doubt.get() => {
                self.stranded.set(true);
                Err(LinkError::NotCommitted)
            }
            _ => {
                let id = session.borrow_mut().next_request_id();
                self.drawn.set(Some((bound, id)));
                Ok(id)
            }
        }
    }

    /// Notes an answer of not committed, and tells whether the write can go
    /// again under its id.
    fn replayable(&self) -> bool {
        self.in_doubt.set(true);
        !self.stranded.get()
    }

    /// The error a call ends with. A write in doubt that got no final answer
    /// may still commit.
    fn settle(write: Option<&Self>, error: LinkError) -> LinkError {
        if !write.is_some_and(|write| write.in_doubt.get()) {
            return error;
        }
        match error {
            LinkError::Rejected(_)
            | LinkError::Fenced
            | LinkError::Protocol(_)
            | LinkError::InvalidRequest(_)
            | LinkError::Settings(_)
            | LinkError::ConnectionLost
            | LinkError::Timeout => error,
            LinkError::Transient(_)
            | LinkError::NotCommitted
            | LinkError::NotPrimary
            | LinkError::Unreachable
            | LinkError::NotRead
            | LinkError::SessionChanged
            | LinkError::Permission(_) => LinkError::NotCommitted,
        }
    }
}

/// The retries of one call: a pause that doubles, until the deadline.
struct Retries {
    deadline: Instant,
    pause: Duration,
    signed_in_again: bool,
}

impl Retries {
    const fn new(deadline: Instant) -> Self {
        Self {
            deadline,
            pause: RETRY_PAUSE,
            signed_in_again: false,
        }
    }

    /// Whether another attempt can safely send the request.
    fn should_retry(&mut self, error: &LinkError, write: Option<&WriteId>) -> bool {
        match error {
            LinkError::Transient(_) | LinkError::NotPrimary | LinkError::Unreachable => true,
            LinkError::ConnectionLost => write.is_none(),
            // Only under the id it took, which another session cannot replay.
            LinkError::NotCommitted => write.is_none_or(WriteId::replayable),
            // The link forgot the session, so one more try signs in again.
            LinkError::Permission(IggyError::Unauthenticated) if !self.signed_in_again => {
                self.signed_in_again = true;
                true
            }
            LinkError::Timeout
            | LinkError::Fenced
            | LinkError::NotRead
            | LinkError::SessionChanged
            | LinkError::Permission(_)
            | LinkError::Rejected(_)
            | LinkError::Protocol(_)
            | LinkError::InvalidRequest(_)
            | LinkError::Settings(_) => false,
        }
    }

    /// Waits before the next try. `false` when the deadline comes first.
    async fn pause(&mut self) -> bool {
        if Instant::now() + self.pause >= self.deadline {
            return false;
        }
        compio::time::sleep(self.pause).await;
        self.pause = (self.pause * 2).min(RETRY_PAUSE_MAX);
        true
    }
}
