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

//! What a client with a rack knows about the racks of a cluster: the rack of
//! each node, the in-sync replicas of each partition it reads, and the nodes
//! and partitions that read from their primary for a while.

use super::{
    Attempts, Call, CallReply, OperationDriver, RequestTarget, operation_deadline, with_deadline,
};
use bytes::Bytes;
use iggy_binary_protocol::codes::{GET_NODE_RACKS_CODE, GET_PARTITIONS_CODE};
use iggy_binary_protocol::primitives::page::{MAX_PAGE_LIMIT, WirePageQuery};
use iggy_binary_protocol::requests::messages::FetchMessagesRequest;
use iggy_binary_protocol::requests::partitions::GetPartitionsRequest;
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::system::NodeRacksResponse;
use iggy_binary_protocol::responses::topics::get_topic::PartitionResponse;
use iggy_binary_protocol::{WireDecode, WireEncode};
use iggy_common::wire_conversions::identifier_to_wire;
use iggy_common::{Identifier, IggyError};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use tracing::{debug, warn};

/// How long the racks of the nodes and the in-sync replicas of a topic stay
/// cached.
pub const RACKS_TTL: Duration = Duration::from_secs(30);

/// How long one caller holds a rack lookup that it claimed. A lookup that
/// ends in time renews the cache for [`RACKS_TTL`]. One that fails, or whose
/// caller leaves, lets the next caller look up again after this, sooner than
/// [`RACKS_TTL`], so a transient failure does not keep the reads on the
/// primaries for the whole cache interval.
const RACKS_RETRY: Duration = Duration::from_secs(1);

/// How long a fetch, a balanced send or a reader that groups its partitions
/// waits for the rack lookups it owns, both together, before it goes on with
/// the last known racks. A silent metadata primary so delays the one caller
/// per [`RACKS_TTL`] that looks the racks up by at most this, and never fails
/// it. It is shorter than [`RACKS_RETRY`], so a claim outlasts its lookup.
pub const RACKS_REFRESH_BUDGET: Duration = Duration::from_millis(500);

/// The most topics a rack cache holds. A client that reads more drops a
/// cached topic to make room, so the cache cannot grow without bound. The
/// other SDKs cap their caches at the same size.
const RACK_CACHE_TOPICS_MAX: usize = 4096;

/// How long a node that failed a read from a replica, or a partition whose
/// replica refused one, reads from its primary instead.
pub const REPLICA_READ_PAUSE: Duration = Duration::from_secs(30);

/// How long the partitions that a balanced send prefers stay computed. A send
/// learns the primary of its partition, so the set follows the routes soon.
const BALANCED_PARTITIONS_TTL: Duration = Duration::from_secs(1);

impl OperationDriver {
    /// The partitions of a topic of `count` that a balanced send prefers:
    /// those whose primary, as the client last saw it, is in the rack of the
    /// client, and those whose primary it has not seen yet. Empty without a
    /// rack, or when no primary it saw is in the rack, so the sends spread
    /// over every partition.
    pub(crate) async fn balanced_partitions(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        count: u32,
    ) -> Arc<[u32]> {
        let Some(rack) = self.client_rack.as_deref() else {
            return Arc::from([]);
        };
        let cached = self
            .racks()
            .cached_balanced(stream_id, topic_id, count, Instant::now());
        if let Some(balanced) = cached {
            return balanced;
        }
        within_refresh_budget(self.refresh_node_racks()).await;
        let fence = self.session.fence();
        let watermark = self.session.metadata_watermark();
        let now = Instant::now();
        let routes = self.routes();
        let primaries = routes.primaries(stream_id, topic_id);
        let balanced =
            self.racks()
                .balanced_partitions(rack, stream_id, topic_id, count, now, |partition| {
                    primaries.fresh_primary(partition, fence, watermark, RACKS_TTL, now)
                });
        drop(routes);
        balanced
    }

    /// Looks the racks of the nodes and the in-sync replicas of the topic up
    /// again once their cache expired, within [`RACKS_REFRESH_BUDGET`]. A
    /// failed lookup keeps the last map and is due again after
    /// [`RACKS_RETRY`].
    pub(super) async fn refresh_racks(&self, stream_id: &Identifier, topic_id: &Identifier) {
        let Some(rack) = self.client_rack.as_deref() else {
            return;
        };
        if !self
            .racks()
            .refresh_due(rack, stream_id, topic_id, Instant::now())
        {
            return;
        }
        within_refresh_budget(async {
            self.refresh_node_racks().await;
            // No node sits in the rack of the client, so every read goes to a
            // primary and the in-sync replicas never decide one: skip the list.
            if !self.racks().has_rack(rack)
                || !self
                    .racks()
                    .claim_topic(stream_id, topic_id, Instant::now())
            {
                return;
            }
            match self.in_sync_replicas(stream_id, topic_id).await {
                Ok(in_sync) => self
                    .racks()
                    .set_topic(stream_id, topic_id, in_sync, Instant::now()),
                // A missing permission is not transient, so it keeps the full
                // interval rather than retrying every second.
                Err(IggyError::Unauthorized) => {
                    warn!(
                        "A client with a rack cannot list the in-sync replicas of topic: {topic_id}, stream: {stream_id}: Unauthorized. `client_rack` needs the `read_topic` permission, so the reads go to the primaries."
                    );
                    self.racks()
                        .renew_topic(stream_id, topic_id, Instant::now());
                }
                Err(error) => {
                    debug!(
                        "Failed to read the in-sync replicas of topic: {topic_id}, stream: {stream_id}: {error}. Keeping the last map."
                    );
                }
            }
        })
        .await;
    }

    /// The replica in the rack of the client that reads every target of
    /// `request`, unless a target reads from its primary or the request
    /// [`reads_on_primary`]. A cached primary of any age serves, because the
    /// replica checks the route of the read.
    pub(super) fn replica_for(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        request: &FetchMessagesRequest,
    ) -> Option<u8> {
        let rack = self.client_rack.as_deref()?;
        if reads_on_primary(request) {
            return None;
        }
        let routes = self.routes();
        let racks = self.racks();
        let primaries = routes.primaries(stream_id, topic_id);
        let reads = racks.reads(rack, stream_id, topic_id, Instant::now());
        let mut reader = None;
        let mut off_primary = false;
        for target in &request.targets {
            let primary = primaries.primary(target.partition_id)?;
            let node = reads.node(target.partition_id, primary);
            if reader.is_some_and(|reader| reader != node) {
                return None;
            }
            reader = Some(node);
            off_primary |= node != primary;
        }
        drop(racks);
        drop(routes);
        reader.filter(|_| off_primary)
    }

    /// Looks up the route of every target of a read in the rack of the
    /// client before the read goes out, and gives each target without a fence
    /// the incarnation of its route. A failed lookup tells nothing about the
    /// replica, so the caller reads from the primary without pausing it. The
    /// read on the primary after a failed read on the replica keeps these
    /// fences, as every later attempt of a call keeps those of its first, so
    /// it cannot read the same offsets of a topic recreated meanwhile.
    pub(super) async fn fence_rack_read(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        request: &mut FetchMessagesRequest,
    ) -> Result<(), IggyError> {
        let partitions: Vec<u32> = request
            .targets
            .iter()
            .map(|target| target.partition_id)
            .collect();
        let lineage = self.session.operation_lineage().lineage();
        let routes = self
            .routes_of(
                stream_id,
                topic_id,
                &partitions,
                lineage,
                (operation_deadline(), true),
            )
            .await?;
        for (target, route) in request.targets.iter_mut().zip(routes) {
            if target.incarnation == 0 {
                target.incarnation = route.incarnation;
            }
        }
        Ok(())
    }

    /// The one attempt of `request` in the rack of the client on `replica`,
    /// or `None` when the primary reads instead. Only a failure that the
    /// replica can cause pauses it: a refused session, or a session that
    /// changed meanwhile, tells nothing about it, and a read that began with
    /// less than the reply margin left was never sent. The routes of the read
    /// were looked up before, by [`Self::fence_rack_read`], so a failed
    /// lookup never pauses the replica either. A replica refuses as
    /// not accepted only until its metadata catches up, so that refusal does
    /// not pause it either. A read that was sent and got no reply by its
    /// deadline does pause the replica, so a silent replica stops taking rack
    /// reads.
    ///
    /// A failure of the topic or the user, which the primary answers the same
    /// way, pauses only the partitions of the request instead of the whole
    /// node, so the node still serves other topics in the rack.
    pub(super) async fn read_on_replica(
        &self,
        call: Call,
        replica: u8,
        (stream_id, topic_id): (&Identifier, &Identifier),
        request: &FetchMessagesRequest,
    ) -> Result<Option<CallReply>, IggyError> {
        let session = self.session.epoch();
        let last_attempt = call.attempt_deadline();
        let started = Instant::now();
        let failure = match self.drive_with_retries(call, Attempts::Once).await {
            Ok(reply) => return Ok(Some(reply)),
            Err(failure) => failure,
        };
        if let Some(stopped) = self.stopped() {
            return Err(stopped);
        }
        let error = failure.error;
        if ends_every_call(&error) {
            return Err(error);
        }
        let epoch = self.session.epoch();
        if refuses_session(&error)
            || matches!(
                failure.cause.as_deref(),
                Some(IggyError::TransientNotAccepted)
            )
            || started >= last_attempt
            || (epoch.fence, epoch.lineage) != (session.fence, session.lineage)
        {
            debug!(
                "Replica {replica} did not serve a read in the rack of the client: {error}. The primary reads instead."
            );
            return Ok(None);
        }
        let now = Instant::now();
        if refuses_topic(&error) {
            debug!(
                "Replica {replica} refused a read of topic: {topic_id}, stream: {stream_id} in the rack of the client: {error}. Its partitions read from their primaries for a while."
            );
            let partitions: Vec<u32> = request
                .targets
                .iter()
                .map(|target| target.partition_id)
                .collect();
            self.racks()
                .pause_partitions(stream_id, topic_id, &partitions, now);
        } else {
            debug!(
                "Replica {replica} failed a read in the rack of the client: {error}. It reads from the primaries for a while."
            );
            self.racks().pause_node(replica, now);
        }
        Ok(None)
    }

    async fn refresh_node_racks(&self) {
        if !self.racks().claim_nodes(Instant::now()) {
            return;
        }
        match self.node_racks().await {
            Ok(nodes) => self.racks().set_nodes(nodes, Instant::now()),
            Err(error) => {
                debug!("Failed to read the racks of the nodes: {error}. Keeping the last map.");
            }
        }
    }

    async fn node_racks(&self) -> Result<BTreeMap<u8, String>, IggyError> {
        let body = self
            .send(GET_NODE_RACKS_CODE, Bytes::new(), RequestTarget::Metadata)
            .await?;
        let response =
            NodeRacksResponse::decode_from(&body).map_err(|_| IggyError::InvalidFormat)?;
        Ok(response
            .racks
            .into_iter()
            .map(|node| (node.node_id, node.rack.as_str().to_owned()))
            .collect())
    }

    /// The in-sync replicas of each partition of the topic, page by page.
    async fn in_sync_replicas(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
    ) -> Result<HashMap<u32, Vec<u8>>, IggyError> {
        let mut in_sync = HashMap::new();
        let mut cursor = None;
        loop {
            let request = GetPartitionsRequest {
                stream_id: identifier_to_wire(stream_id)?,
                topic_id: identifier_to_wire(topic_id)?,
                page: WirePageQuery {
                    limit: MAX_PAGE_LIMIT,
                    cursor,
                    ..WirePageQuery::default()
                },
            };
            let body = self
                .send(
                    GET_PARTITIONS_CODE,
                    request.to_bytes(),
                    RequestTarget::Metadata,
                )
                .await?;
            let page = PageResponse::<PartitionResponse>::decode_from(&body)
                .map_err(|_| IggyError::InvalidFormat)?;
            in_sync.extend(
                page.items
                    .into_iter()
                    .map(|partition| (partition.id, partition.in_sync_members)),
            );
            // A cursor that does not move would ask for the same page forever.
            match page.next {
                Some(next) if Some(next) != cursor => cursor = Some(next),
                Some(_) => return Err(IggyError::InvalidFormat),
                None => return Ok(in_sync),
            }
        }
    }
}

/// Whether `request` reads from the primaries of its targets. A fetch of a
/// consumer group, or one that stores its offsets or reads a stored one,
/// needs the primaries. So does a chained one: each connection keeps its own
/// chains, so a link read from another node than the one before it starts
/// over from its own offset and serves the first batch again.
pub(super) fn reads_on_primary(request: &FetchMessagesRequest) -> bool {
    request.needs_primary()
        || request
            .targets
            .iter()
            .any(|target| target.strategy.is_chained())
}

/// Whether `error` ends every call of the client, so a read that failed on
/// a replica does not go on to the primary.
const fn ends_every_call(error: &IggyError) -> bool {
    matches!(error, IggyError::ClientShutdown | IggyError::NotConnected)
}

/// Whether `error` refuses the session of the client rather than the read.
/// The primary recovers the session, so it says nothing about the replica
/// that refused.
const fn refuses_session(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::Unauthenticated
            | IggyError::StaleClient
            | IggyError::AlreadyAuthenticated
            | IggyError::InvalidSession(_)
            | IggyError::SessionMismatch(..)
    )
}

/// Whether `error` refuses a read for its topic or its user, not for the
/// health of the replica. The primary answers it the same way, so only the
/// partitions of the request pause, not the whole node.
const fn refuses_topic(error: &IggyError) -> bool {
    matches!(
        error,
        IggyError::Unauthorized
            | IggyError::StreamIdNotFound(..)
            | IggyError::StreamNameNotFound(..)
            | IggyError::TopicIdNotFound(..)
            | IggyError::TopicNameNotFound(..)
    )
}

/// Runs the rack lookups of `lookup` by [`RACKS_REFRESH_BUDGET`] from now,
/// or by the deadline of the caller when that comes first.
fn within_refresh_budget<F: Future>(lookup: F) -> impl Future<Output = F::Output> {
    with_deadline(Instant::now() + RACKS_REFRESH_BUDGET, lookup)
}

#[derive(Debug, Default)]
pub struct RackCache {
    nodes: BTreeMap<u8, String>,
    /// When the racks of the nodes need a new lookup, `None` before the first.
    nodes_due: Option<Instant>,
    /// By stream, then by topic, as the caller spelled them.
    topics: HashMap<Identifier, HashMap<Identifier, TopicRacks>>,
    paused_nodes: HashMap<u8, Instant>,
}

#[derive(Debug, Default)]
struct TopicRacks {
    in_sync: HashMap<u32, Vec<u8>>,
    /// When the in-sync replicas need a new lookup, `None` before the first.
    in_sync_due: Option<Instant>,
    /// The partitions that read from their primary until the instant.
    paused: HashMap<u32, Instant>,
    balanced: Option<BalancedPartitions>,
}

#[derive(Debug)]
struct BalancedPartitions {
    count: u32,
    due: Instant,
    partitions: Arc<[u32]>,
}

impl RackCache {
    /// Whether the racks of the nodes need a lookup, which the caller then
    /// owes. The claim lasts [`RACKS_RETRY`], so concurrent callers do not all
    /// ask, and a lookup that fails or is dropped is due again after it.
    pub fn claim_nodes(&mut self, now: Instant) -> bool {
        claim(&mut self.nodes_due, now)
    }

    /// Takes the racks of a lookup that ended at `now`, which stand for
    /// [`RACKS_TTL`].
    pub fn set_nodes(&mut self, nodes: BTreeMap<u8, String>, now: Instant) {
        self.nodes = nodes;
        self.nodes_due = Some(now + RACKS_TTL);
        for topic in self.topics.values_mut().flat_map(HashMap::values_mut) {
            topic.balanced = None;
        }
    }

    /// Whether any node sits in `rack`.
    pub fn has_rack(&self, rack: &str) -> bool {
        self.nodes.values().any(|node| node == rack)
    }

    /// Whether a client in `rack` that reads the topic owes a rack lookup at
    /// `now`: of the racks of the nodes, or of the in-sync replicas of the
    /// topic while a node sits in `rack`. A lookup that another caller
    /// claimed is not owed, so a steady read takes one lock and returns.
    pub fn refresh_due(
        &self,
        rack: &str,
        stream_id: &Identifier,
        topic_id: &Identifier,
        now: Instant,
    ) -> bool {
        !held(self.nodes_due, now)
            || (self.has_rack(rack)
                && !self
                    .topic(stream_id, topic_id)
                    .is_some_and(|topic| held(topic.in_sync_due, now)))
    }

    /// The partitions of a topic of `count` that a balanced send prefers, as
    /// [`Self::balanced_partitions`] last kept them, while neither they nor
    /// the racks of the nodes are due, else `None`.
    pub fn cached_balanced(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        count: u32,
        now: Instant,
    ) -> Option<Arc<[u32]>> {
        if !held(self.nodes_due, now) {
            return None;
        }
        self.topic(stream_id, topic_id)?
            .balanced
            .as_ref()
            .filter(|balanced| balanced.count == count && now < balanced.due)
            .map(|balanced| Arc::clone(&balanced.partitions))
    }

    /// Whether the in-sync replicas of the topic need a lookup, which the
    /// caller then owes, as [`Self::claim_nodes`].
    pub fn claim_topic(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        now: Instant,
    ) -> bool {
        // A topic whose lookup is not yet due needs no mutation, so the common
        // path neither clones the identifiers nor allocates a cache entry.
        if self
            .topic(stream_id, topic_id)
            .is_some_and(|topic| held(topic.in_sync_due, now))
        {
            return false;
        }
        claim(&mut self.topic_mut(stream_id, topic_id).in_sync_due, now)
    }

    /// Takes the in-sync replicas of a lookup that ended at `now`, which
    /// stand for [`RACKS_TTL`], as [`Self::set_nodes`].
    pub fn set_topic(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        in_sync: HashMap<u32, Vec<u8>>,
        now: Instant,
    ) {
        let topic = self.topic_mut(stream_id, topic_id);
        topic.in_sync = in_sync;
        topic.in_sync_due = Some(now + RACKS_TTL);
    }

    /// Keeps the cached in-sync replicas of a topic for [`RACKS_TTL`] after a
    /// lookup that ended at `now` without them.
    pub fn renew_topic(&mut self, stream_id: &Identifier, topic_id: &Identifier, now: Instant) {
        self.topic_mut(stream_id, topic_id).in_sync_due = Some(now + RACKS_TTL);
    }

    pub fn rack_of(&self, node: u8) -> Option<&str> {
        self.nodes.get(&node).map(String::as_str)
    }

    /// The reads of the partitions of one topic by a client in `rack` at
    /// `now`, which find the topic once for all of them.
    pub fn reads<'a>(
        &'a self,
        rack: &'a str,
        stream_id: &Identifier,
        topic_id: &Identifier,
        now: Instant,
    ) -> TopicReads<'a> {
        TopicReads {
            cache: self,
            topic: self.topic(stream_id, topic_id),
            rack,
            now,
        }
    }

    pub fn pause_node(&mut self, node: u8, now: Instant) {
        self.paused_nodes.retain(|_, until| now < *until);
        let _: Option<Instant> = self.paused_nodes.insert(node, now + REPLICA_READ_PAUSE);
    }

    pub fn pause_partitions(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partitions: &[u32],
        now: Instant,
    ) {
        let topic = self.topic_mut(stream_id, topic_id);
        topic.paused.retain(|_, until| now < *until);
        for &partition in partitions {
            let _: Option<Instant> = topic.paused.insert(partition, now + REPLICA_READ_PAUSE);
        }
    }

    /// The partitions of a topic of `count` that a balanced send prefers, as
    /// [`balanced_partitions`] picks them from the primaries that
    /// `primary_of` names. Once every primary is known, recomputed at most
    /// every [`BALANCED_PARTITIONS_TTL`].
    pub fn balanced_partitions(
        &mut self,
        rack: &str,
        stream_id: &Identifier,
        topic_id: &Identifier,
        count: u32,
        now: Instant,
        primary_of: impl Fn(u32) -> Option<u8>,
    ) -> Arc<[u32]> {
        if let Some(balanced) = self
            .topic(stream_id, topic_id)
            .and_then(|topic| topic.balanced.as_ref())
            .filter(|balanced| balanced.count == count && now < balanced.due)
        {
            return Arc::clone(&balanced.partitions);
        }
        let (partitions, every_primary_known) = balanced_partitions(count, |partition| {
            primary_of(partition).map(|primary| self.rack_of(primary) == Some(rack))
        });
        let partitions: Arc<[u32]> = partitions.into();
        // While the sends still learn primaries, each one changes the choice.
        // A set kept from before the first primary in the rack was learned
        // spreads every send of the TTL over all partitions.
        if every_primary_known {
            self.topic_mut(stream_id, topic_id).balanced = Some(BalancedPartitions {
                count,
                due: now + BALANCED_PARTITIONS_TTL,
                partitions: Arc::clone(&partitions),
            });
        }
        partitions
    }

    fn topic(&self, stream_id: &Identifier, topic_id: &Identifier) -> Option<&TopicRacks> {
        self.topics.get(stream_id)?.get(topic_id)
    }

    fn topic_mut(&mut self, stream_id: &Identifier, topic_id: &Identifier) -> &mut TopicRacks {
        let cached = self
            .topics
            .get(stream_id)
            .is_some_and(|topics| topics.contains_key(topic_id));
        if !cached && self.topic_count() >= RACK_CACHE_TOPICS_MAX {
            self.evict_one_topic();
        }
        self.topics
            .entry(stream_id.clone())
            .or_default()
            .entry(topic_id.clone())
            .or_default()
    }

    /// The total number of cached topics across all streams.
    fn topic_count(&self) -> usize {
        self.topics.values().map(HashMap::len).sum()
    }

    /// Drops one cached topic to make room, and its stream when it held the
    /// last. A dropped topic is looked up again the next time it is read.
    fn evict_one_topic(&mut self) {
        let victim = self.topics.iter().find_map(|(stream_id, topics)| {
            topics
                .keys()
                .next()
                .map(|topic_id| (stream_id.clone(), topic_id.clone()))
        });
        let Some((stream_id, topic_id)) = victim else {
            return;
        };
        if let Some(topics) = self.topics.get_mut(&stream_id) {
            let _: Option<TopicRacks> = topics.remove(&topic_id);
            if topics.is_empty() {
                let _: Option<HashMap<Identifier, TopicRacks>> = self.topics.remove(&stream_id);
            }
        }
    }
}

/// Where the reads of one topic by a client in a rack go, from
/// [`RackCache::reads`].
pub struct TopicReads<'a> {
    cache: &'a RackCache,
    topic: Option<&'a TopicRacks>,
    rack: &'a str,
    now: Instant,
}

impl TopicReads<'_> {
    /// The node that a read of the partition goes to: its primary when the
    /// primary is in the rack, else an in-sync replica in the rack that is
    /// not paused, else its primary. The partitions of one primary spread over
    /// the replicas in the rack by partition id.
    pub fn node(&self, partition_id: u32, primary: u8) -> u8 {
        let Some(topic) = self.topic else {
            return primary;
        };
        let (cache, rack, now) = (self.cache, self.rack, self.now);
        if cache.rack_of(primary) == Some(rack)
            || topic
                .paused
                .get(&partition_id)
                .is_some_and(|until| now < *until)
        {
            return primary;
        }
        let is_local = |node: u8| {
            node != primary
                && cache.rack_of(node) == Some(rack)
                && cache
                    .paused_nodes
                    .get(&node)
                    .is_none_or(|until| now >= *until)
        };
        let members = topic
            .in_sync
            .get(&partition_id)
            .map(Vec::as_slice)
            .unwrap_or_default();
        let count = members
            .iter()
            .copied()
            .filter(|&node| is_local(node))
            .count();
        if count == 0 {
            return primary;
        }
        members
            .iter()
            .copied()
            .filter(|&node| is_local(node))
            .nth(partition_id as usize % count)
            .unwrap_or(primary)
    }
}

/// The partitions below `count` that a balanced send prefers, and whether
/// every primary was known. It prefers those whose primary `in_rack` places
/// in the rack of the client, and those whose primary is not known yet, so
/// that a send learns it. None when no known primary is in the rack, so the
/// sends spread over every partition.
pub fn balanced_partitions(count: u32, in_rack: impl Fn(u32) -> Option<bool>) -> (Vec<u32>, bool) {
    let mut local = false;
    let mut known = true;
    let preferred: Vec<u32> = (0..count)
        .filter(|&partition| match in_rack(partition) {
            Some(true) => {
                local = true;
                true
            }
            Some(false) => false,
            None => {
                known = false;
                true
            }
        })
        .collect();
    (if local { preferred } else { Vec::new() }, known)
}

/// Takes the due lookup of `due` for [`RACKS_RETRY`].
fn claim(due: &mut Option<Instant>, now: Instant) -> bool {
    if held(*due, now) {
        return false;
    }
    *due = Some(now + RACKS_RETRY);
    true
}

/// Whether a lookup of `due` is not owed at `now`: it is fresh, or another
/// caller claimed it.
fn held(due: Option<Instant>, now: Instant) -> bool {
    due.is_some_and(|due| now < due)
}

#[cfg(test)]
mod tests {
    use super::*;

    const RACK: &str = "zone-a";
    const PRIMARY: u8 = 0;

    fn ids() -> (Identifier, Identifier) {
        (
            Identifier::numeric(1).unwrap(),
            Identifier::numeric(2).unwrap(),
        )
    }

    /// Node 0 in `zone-b`, nodes 1 and 2 in `zone-a`, node 3 in `zone-c`, and
    /// each partition below four in sync on all of them.
    fn cache() -> RackCache {
        let (stream_id, topic_id) = ids();
        let mut cache = RackCache::default();
        let now = Instant::now();
        cache.set_nodes(
            BTreeMap::from([
                (0, "zone-b".to_owned()),
                (1, RACK.to_owned()),
                (2, RACK.to_owned()),
                (3, "zone-c".to_owned()),
            ]),
            now,
        );
        cache.set_topic(
            &stream_id,
            &topic_id,
            (0..4)
                .map(|partition| (partition, vec![0, 1, 2, 3]))
                .collect(),
            now,
        );
        cache
    }

    #[test]
    fn given_in_sync_replicas_in_the_rack_when_choosing_should_spread_partitions_over_them() {
        let (stream_id, topic_id) = ids();
        let cache = cache();
        let now = Instant::now();
        let nodes: Vec<u8> = (0..4)
            .map(|partition| {
                cache
                    .reads(RACK, &stream_id, &topic_id, now)
                    .node(partition, PRIMARY)
            })
            .collect();
        assert_eq!(nodes, [1, 2, 1, 2]);
    }

    #[test]
    fn given_a_primary_in_the_rack_when_choosing_should_read_from_the_primary() {
        let (stream_id, topic_id) = ids();
        let cache = cache();
        let now = Instant::now();
        assert_eq!(cache.reads(RACK, &stream_id, &topic_id, now).node(1, 2), 2);
        assert_eq!(
            cache
                .reads("zone-c", &stream_id, &topic_id, now)
                .node(1, PRIMARY),
            3
        );
        assert_eq!(
            cache
                .reads("zone-d", &stream_id, &topic_id, now)
                .node(1, PRIMARY),
            PRIMARY
        );
    }

    #[test]
    fn given_a_replica_out_of_sync_when_choosing_should_skip_it() {
        let (stream_id, topic_id) = ids();
        let mut cache = cache();
        let now = Instant::now();
        cache.set_topic(
            &stream_id,
            &topic_id,
            HashMap::from([(0, vec![0, 2, 3])]),
            now,
        );
        assert_eq!(
            cache
                .reads(RACK, &stream_id, &topic_id, now)
                .node(0, PRIMARY),
            2
        );
        assert_eq!(
            cache
                .reads(RACK, &stream_id, &topic_id, now)
                .node(1, PRIMARY),
            PRIMARY
        );
    }

    #[test]
    fn given_a_paused_node_or_partition_when_choosing_should_read_elsewhere_until_the_pause_ends() {
        let (stream_id, topic_id) = ids();
        let mut cache = cache();
        let now = Instant::now();
        cache.pause_node(1, now);
        assert_eq!(
            cache
                .reads(RACK, &stream_id, &topic_id, now)
                .node(0, PRIMARY),
            2
        );
        cache.pause_partitions(&stream_id, &topic_id, &[1], now);
        assert_eq!(
            cache
                .reads(RACK, &stream_id, &topic_id, now)
                .node(1, PRIMARY),
            PRIMARY
        );
        let later = now + REPLICA_READ_PAUSE;
        assert_eq!(
            cache
                .reads(RACK, &stream_id, &topic_id, later)
                .node(0, PRIMARY),
            1
        );
        assert_eq!(
            cache
                .reads(RACK, &stream_id, &topic_id, later)
                .node(1, PRIMARY),
            2
        );
    }

    #[test]
    fn given_a_topic_without_replicas_when_choosing_should_read_from_the_primary() {
        let cache = cache();
        let other = Identifier::numeric(9).unwrap();
        let (stream_id, _) = ids();
        let now = Instant::now();
        assert_eq!(
            cache.reads(RACK, &stream_id, &other, now).node(0, PRIMARY),
            PRIMARY
        );
    }

    #[test]
    fn given_primaries_in_and_out_of_the_rack_when_balancing_should_prefer_local_and_unknown() {
        let in_rack = |partition: u32| match partition {
            0 | 3 => Some(true),
            1 => Some(false),
            _ => None,
        };
        assert_eq!(balanced_partitions(5, in_rack), (vec![0, 2, 3, 4], false));
        assert_eq!(
            balanced_partitions(3, |partition| (partition != 1).then_some(false)),
            (Vec::new(), false)
        );
        assert_eq!(
            balanced_partitions(2, |partition| Some(partition == 1)),
            (vec![1], true)
        );
        assert_eq!(balanced_partitions(0, |_| Some(true)), (Vec::new(), true));
    }

    #[test]
    fn given_unknown_primaries_when_balancing_should_recompute_until_every_primary_is_known() {
        let (stream_id, topic_id) = ids();
        let mut cache = cache();
        let now = Instant::now();
        let mut balanced = |primaries: [Option<u8>; 4]| {
            cache
                .balanced_partitions(RACK, &stream_id, &topic_id, 4, now, |partition| {
                    primaries[partition as usize]
                })
                .to_vec()
        };
        assert_eq!(balanced([None; 4]), Vec::<u32>::new());
        assert_eq!(balanced([Some(1), None, None, None]), [0, 1, 2, 3]);
        assert_eq!(balanced([Some(1), Some(0), Some(3), None]), [0, 3]);
        assert_eq!(balanced([Some(1), Some(0), Some(3), Some(0)]), [0]);
        // Every primary is known, so the set stands for the TTL.
        assert_eq!(balanced([Some(0); 4]), [0]);
    }

    #[test]
    fn given_fresh_or_claimed_lookups_when_checking_a_refresh_should_owe_one_only_once_due() {
        let (stream_id, topic_id) = ids();
        let other = Identifier::numeric(9).unwrap();
        let mut empty = RackCache::default();
        let now = Instant::now();
        assert!(empty.refresh_due(RACK, &stream_id, &topic_id, now));
        assert!(empty.claim_nodes(now));
        assert!(
            !empty.refresh_due(RACK, &stream_id, &topic_id, now),
            "another caller looks the racks up, and no node is known in the rack"
        );

        let cache = cache();
        let listed = Instant::now();
        assert!(!cache.refresh_due(RACK, &stream_id, &topic_id, listed));
        assert!(
            cache.refresh_due(RACK, &stream_id, &other, listed),
            "a topic not listed yet"
        );
        assert!(
            !cache.refresh_due("zone-d", &stream_id, &other, listed),
            "no node in the rack, so no in-sync replicas to list"
        );
        assert!(cache.refresh_due(RACK, &stream_id, &topic_id, listed + RACKS_TTL));
    }

    #[test]
    fn given_a_kept_balanced_set_when_reading_it_should_serve_until_it_or_the_racks_are_due() {
        let (stream_id, topic_id) = ids();
        let mut cache = cache();
        let now = Instant::now();
        assert_eq!(cache.cached_balanced(&stream_id, &topic_id, 4, now), None);
        let balanced = cache.balanced_partitions(RACK, &stream_id, &topic_id, 4, now, |_| Some(1));
        assert_eq!(
            cache.cached_balanced(&stream_id, &topic_id, 4, now),
            Some(balanced)
        );
        assert_eq!(cache.cached_balanced(&stream_id, &topic_id, 5, now), None);
        assert_eq!(
            cache.cached_balanced(&stream_id, &topic_id, 4, now + BALANCED_PARTITIONS_TTL),
            None
        );

        let mut due = cache;
        due.nodes_due = Some(now);
        assert_eq!(
            due.cached_balanced(&stream_id, &topic_id, 4, now),
            None,
            "the racks of the nodes need a lookup first"
        );
    }

    #[test]
    fn given_due_claims_when_claiming_should_hand_each_lookup_to_one_caller_until_it_ends_or_lapses()
     {
        let mut cache = RackCache::default();
        let (stream_id, topic_id) = ids();
        let now = Instant::now();
        assert!(cache.claim_nodes(now));
        assert!(!cache.claim_nodes(now));
        assert!(cache.claim_topic(&stream_id, &topic_id, now));
        assert!(!cache.claim_topic(&stream_id, &topic_id, now));

        // A lookup that failed, or whose caller left, is due again soon.
        let retry = now + RACKS_RETRY;
        assert!(cache.claim_nodes(retry));
        assert!(cache.claim_topic(&stream_id, &topic_id, retry));

        // A lookup that ended in time stands for the whole TTL.
        cache.set_nodes(BTreeMap::new(), retry);
        cache.set_topic(&stream_id, &topic_id, HashMap::new(), retry);
        assert!(!cache.claim_nodes(retry + RACKS_RETRY));
        assert!(!cache.claim_topic(&stream_id, &topic_id, retry + RACKS_RETRY));
        assert!(cache.claim_nodes(retry + RACKS_TTL));
        assert!(cache.claim_topic(&stream_id, &topic_id, retry + RACKS_TTL));
    }
}
