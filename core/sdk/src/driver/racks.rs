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

use super::{OperationDriver, RequestTarget};
use bytes::Bytes;
use iggy_binary_protocol::codes::{GET_NODE_RACKS_CODE, GET_PARTITIONS_CODE};
use iggy_binary_protocol::primitives::page::{MAX_PAGE_LIMIT, WirePageQuery};
use iggy_binary_protocol::requests::messages::FetchMessagesRequest;
use iggy_binary_protocol::requests::partitions::GetPartitionsRequest;
use iggy_binary_protocol::responses::PageResponse;
use iggy_binary_protocol::responses::system::NodeRacksResponse;
use iggy_binary_protocol::responses::topics::get_topic::PartitionResponse;
use iggy_binary_protocol::{WireDecode, WireEncode, WirePollingStrategy};
use iggy_common::wire_conversions::identifier_to_wire;
use iggy_common::{Identifier, IggyError};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::Instant;
use tracing::debug;

/// How long the racks of the nodes and the in-sync replicas of a topic stay
/// cached. A failed lookup also waits this long before the next one.
pub const RACKS_TTL: Duration = Duration::from_secs(30);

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
        self.refresh_node_racks().await;
        let routes = self.routes();
        self.racks().balanced_partitions(
            rack,
            stream_id,
            topic_id,
            count,
            Instant::now(),
            |partition| routes.cached_primary(stream_id, topic_id, partition),
        )
    }

    /// Looks the racks of the nodes and the in-sync replicas of the topic up
    /// again once their cache expired. A failed lookup leaves them empty
    /// until the next expiry, so the reads meanwhile go to the primaries.
    pub(super) async fn refresh_racks(&self, stream_id: &Identifier, topic_id: &Identifier) {
        if self.client_rack.is_none() {
            return;
        }
        self.refresh_node_racks().await;
        if !self
            .racks()
            .claim_topic(stream_id, topic_id, Instant::now())
        {
            return;
        }
        let in_sync = self
            .in_sync_replicas(stream_id, topic_id)
            .await
            .unwrap_or_else(|error| {
                debug!("Failed to read the in-sync replicas of topic: {topic_id}, stream: {stream_id}: {error}");
                HashMap::new()
            });
        self.racks().set_topic(stream_id, topic_id, in_sync);
    }

    /// The replica in the rack of the client that reads every target of
    /// `request`, unless a target reads from its primary. A fetch that
    /// stores its offsets or reads a stored one needs the primaries.
    pub(super) fn replica_for(
        &self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        request: &FetchMessagesRequest,
    ) -> Option<u8> {
        let rack = self.client_rack.as_deref()?;
        if !reads_on_replicas(request) {
            return None;
        }
        let routes = self.routes();
        let racks = self.racks();
        let now = Instant::now();
        let mut reader = None;
        let mut off_primary = false;
        for target in &request.targets {
            let primary = routes.cached_primary(stream_id, topic_id, target.partition_id)?;
            let node =
                racks.read_node(rack, stream_id, topic_id, target.partition_id, primary, now);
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

    async fn refresh_node_racks(&self) {
        if !self.racks().claim_nodes(Instant::now()) {
            return;
        }
        let nodes = self.node_racks().await.unwrap_or_else(|error| {
            debug!("Failed to read the racks of the nodes: {error}");
            BTreeMap::new()
        });
        self.racks().set_nodes(nodes);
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
    /// owes. The claim lasts [`RACKS_TTL`], so concurrent callers do not all
    /// ask.
    pub fn claim_nodes(&mut self, now: Instant) -> bool {
        claim(&mut self.nodes_due, now)
    }

    pub fn set_nodes(&mut self, nodes: BTreeMap<u8, String>) {
        self.nodes = nodes;
        for topic in self.topics.values_mut().flat_map(HashMap::values_mut) {
            topic.balanced = None;
        }
    }

    /// Whether the in-sync replicas of the topic need a lookup, which the
    /// caller then owes, as [`Self::claim_nodes`].
    pub fn claim_topic(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        now: Instant,
    ) -> bool {
        claim(&mut self.topic_mut(stream_id, topic_id).in_sync_due, now)
    }

    pub fn set_topic(
        &mut self,
        stream_id: &Identifier,
        topic_id: &Identifier,
        in_sync: HashMap<u32, Vec<u8>>,
    ) {
        self.topic_mut(stream_id, topic_id).in_sync = in_sync;
    }

    pub fn rack_of(&self, node: u8) -> Option<&str> {
        self.nodes.get(&node).map(String::as_str)
    }

    /// The node that a read of the partition goes to: its primary when the
    /// primary is in `rack`, else an in-sync replica in `rack` that is not
    /// paused, else its primary. The partitions of one primary spread over
    /// the replicas in the rack by partition id.
    pub fn read_node(
        &self,
        rack: &str,
        stream_id: &Identifier,
        topic_id: &Identifier,
        partition_id: u32,
        primary: u8,
        now: Instant,
    ) -> u8 {
        let Some(topic) = self.topic(stream_id, topic_id) else {
            return primary;
        };
        if self.rack_of(primary) == Some(rack)
            || topic
                .paused
                .get(&partition_id)
                .is_some_and(|until| now < *until)
        {
            return primary;
        }
        let local: Vec<u8> = topic
            .in_sync
            .get(&partition_id)
            .into_iter()
            .flatten()
            .copied()
            .filter(|node| {
                *node != primary
                    && self.rack_of(*node) == Some(rack)
                    && self
                        .paused_nodes
                        .get(node)
                        .is_none_or(|until| now >= *until)
            })
            .collect();
        if local.is_empty() {
            return primary;
        }
        local[partition_id as usize % local.len()]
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
    /// `primary_of` names. Recomputed at most every
    /// [`BALANCED_PARTITIONS_TTL`].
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
        self.topics
            .entry(stream_id.clone())
            .or_default()
            .entry(topic_id.clone())
            .or_default()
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

/// Whether a replica may serve `request`: a fetch that stores no offset and
/// reads no stored one, which only the primary holds.
pub fn reads_on_replicas(request: &FetchMessagesRequest) -> bool {
    let next = WirePollingStrategy::next().kind;
    !request.auto_commit
        && request
            .targets
            .iter()
            .all(|target| target.strategy.kind != next)
}

/// Takes the due lookup of `due`, which is then due again after
/// [`RACKS_TTL`].
fn claim(due: &mut Option<Instant>, now: Instant) -> bool {
    if due.is_some_and(|due| now < due) {
        return false;
    }
    *due = Some(now + RACKS_TTL);
    true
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
        cache.set_nodes(BTreeMap::from([
            (0, "zone-b".to_owned()),
            (1, RACK.to_owned()),
            (2, RACK.to_owned()),
            (3, "zone-c".to_owned()),
        ]));
        cache.set_topic(
            &stream_id,
            &topic_id,
            (0..4)
                .map(|partition| (partition, vec![0, 1, 2, 3]))
                .collect(),
        );
        cache
    }

    #[test]
    fn given_in_sync_replicas_in_the_rack_when_choosing_should_spread_partitions_over_them() {
        let (stream_id, topic_id) = ids();
        let cache = cache();
        let now = Instant::now();
        let nodes: Vec<u8> = (0..4)
            .map(|partition| cache.read_node(RACK, &stream_id, &topic_id, partition, PRIMARY, now))
            .collect();
        assert_eq!(nodes, [1, 2, 1, 2]);
    }

    #[test]
    fn given_a_primary_in_the_rack_when_choosing_should_read_from_the_primary() {
        let (stream_id, topic_id) = ids();
        let cache = cache();
        let now = Instant::now();
        assert_eq!(cache.read_node(RACK, &stream_id, &topic_id, 1, 2, now), 2);
        assert_eq!(
            cache.read_node("zone-c", &stream_id, &topic_id, 1, PRIMARY, now),
            3
        );
        assert_eq!(
            cache.read_node("zone-d", &stream_id, &topic_id, 1, PRIMARY, now),
            PRIMARY
        );
    }

    #[test]
    fn given_a_replica_out_of_sync_when_choosing_should_skip_it() {
        let (stream_id, topic_id) = ids();
        let mut cache = cache();
        cache.set_topic(&stream_id, &topic_id, HashMap::from([(0, vec![0, 2, 3])]));
        let now = Instant::now();
        assert_eq!(
            cache.read_node(RACK, &stream_id, &topic_id, 0, PRIMARY, now),
            2
        );
        assert_eq!(
            cache.read_node(RACK, &stream_id, &topic_id, 1, PRIMARY, now),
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
            cache.read_node(RACK, &stream_id, &topic_id, 0, PRIMARY, now),
            2
        );
        cache.pause_partitions(&stream_id, &topic_id, &[1], now);
        assert_eq!(
            cache.read_node(RACK, &stream_id, &topic_id, 1, PRIMARY, now),
            PRIMARY
        );
        let later = now + REPLICA_READ_PAUSE;
        assert_eq!(
            cache.read_node(RACK, &stream_id, &topic_id, 0, PRIMARY, later),
            1
        );
        assert_eq!(
            cache.read_node(RACK, &stream_id, &topic_id, 1, PRIMARY, later),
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
            cache.read_node(RACK, &stream_id, &other, 0, PRIMARY, now),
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
    fn given_due_claims_when_claiming_should_hand_each_lookup_to_one_caller_per_ttl() {
        let mut cache = RackCache::default();
        let now = Instant::now();
        assert!(cache.claim_nodes(now));
        assert!(!cache.claim_nodes(now));
        assert!(cache.claim_nodes(now + RACKS_TTL));
        let (stream_id, topic_id) = ids();
        assert!(cache.claim_topic(&stream_id, &topic_id, now));
        assert!(!cache.claim_topic(&stream_id, &topic_id, now));
    }
}
