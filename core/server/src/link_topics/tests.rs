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

use std::cell::{Cell, RefCell};
use std::future::{Future, ready};
use std::time::Duration;

use futures::executor::block_on;
use iggy_binary_protocol::namespace::MAX_PARTITIONS;
use iggy_binary_protocol::{PartitionContext, WireName, WireOptions};
use iggy_common::{IggyByteSize, IggyDuration, IggyError, TopicReadCache, TopicType};
use metadata::stm::shadow::SHADOW_STREAM_PREFIX;

use super::*;

const ORIGIN: &str = "dc-a";
const CLUSTER: u128 = 0x0a0a;
const NOW: u64 = 5_000_000;
const READ_CACHE: u64 = 16 << 20;

/// A peer whose streams and topics a test sets, and that counts the reads.
#[derive(Default)]
struct FakePeer {
    streams: Vec<GetStreamResponse>,
    /// The incarnation of each topic by its ids.
    revisions: BTreeMap<(u32, u32), u64>,
    /// Topics that the user may not read.
    forbidden: BTreeSet<(u32, u32)>,
    /// Topics whose partitions the peer refuses to read.
    refused: BTreeSet<(u32, u32)>,
    /// When the first partition of a topic was created, if not with it.
    partition_created_at: BTreeMap<(u32, u32), u64>,
    /// Streams that `GetStreams` does not list.
    hidden: BTreeSet<u32>,
    /// The topic created at the ids of a topic right after the first
    /// `GetStream` listed that one, with its incarnation.
    replaced: BTreeMap<(u32, u32), (TopicResponse, u64)>,
    /// The op of the metadata that served each first partition read.
    partition_ops: BTreeMap<(u32, u32), u64>,
    /// The minimum op of each `GetStreams`.
    page_minimums: RefCell<Vec<u64>>,
    /// The minimum op of each read of a first partition.
    partition_minimums: RefCell<Vec<u64>>,
    /// The minimum op of each `GetStream`.
    stream_minimums: RefCell<Vec<u64>>,
    /// The node that answers each first partition read, zero by default.
    partition_sources: BTreeMap<(u32, u32), u8>,
    /// Nodes that restarted after they answered.
    lost_sources: BTreeSet<u8>,
    /// The nodes that each confirming `GetStream` asked.
    confirmed_by: RefCell<Vec<u8>>,
    /// The op that a new session registers at.
    committed_op: Cell<u64>,
    committed_op_reads: Cell<usize>,
    /// The identity of another cluster that answers the sign-in instead.
    other_cluster: RefCell<Option<ClusterIdentityResponse>>,
    /// `committed_op` fails with a link error, as when the probe sign-in fails.
    fail_committed_op: Cell<bool>,
    /// What `GetStream` calls a stream that took the id since the page.
    renamed: BTreeMap<u32, WireName>,
    partition_reads: Cell<usize>,
    stream_reads: Cell<usize>,
    fail_partitions: Cell<bool>,
    /// `GetStreams` times out, as when the peer committed less than asked.
    fail_streams: Cell<bool>,
    pages: RefCell<Vec<Option<WirePageCursor>>>,
    /// The node that answers reads from this op on, when this one lags.
    current: Option<(u64, Box<Self>)>,
}

impl PeerCatalog for FakePeer {
    type Source = u8;

    fn committed_op(&self, _: u128, _: &str) -> impl Future<Output = Result<u64, LinkListError>> {
        self.committed_op_reads
            .set(self.committed_op_reads.get() + 1);
        ready(self.other_cluster.borrow().clone().map_or_else(
            || {
                if self.fail_committed_op.get() {
                    Err(LinkListError::Link(LinkError::Unreachable))
                } else {
                    Ok(self.committed_op.get())
                }
            },
            |identity| Err(LinkListError::OtherCluster(identity)),
        ))
    }

    async fn streams(
        &self,
        cursor: Option<WirePageCursor>,
        minimum_metadata_op: u64,
    ) -> Result<PageResponse<StreamResponse>, LinkError> {
        if let Some(current) = self.current_for(minimum_metadata_op) {
            return Box::pin(current.streams(cursor, minimum_metadata_op)).await;
        }
        self.pages.borrow_mut().push(cursor);
        self.page_minimums.borrow_mut().push(minimum_metadata_op);
        if self.fail_streams.get() {
            return Err(LinkError::Timeout);
        }
        // One stream per page, so a listing has to follow the cursor.
        let listed: Vec<&GetStreamResponse> = self
            .streams
            .iter()
            .filter(|stream| !self.hidden.contains(&stream.stream.id))
            .collect();
        let index = match cursor {
            None => 0,
            Some(WirePageCursor::Id(id)) => listed
                .iter()
                .position(|stream| u64::from(stream.stream.id) == id)
                .map_or(listed.len(), |position| position + 1),
            Some(WirePageCursor::Created { .. }) => listed.len(),
        };
        let items: Vec<StreamResponse> = listed
            .get(index)
            .map(|stream| stream.stream.clone())
            .into_iter()
            .collect();
        let next = (index + 1 < listed.len())
            .then(|| WirePageCursor::Id(u64::from(listed[index].stream.id)));
        Ok(PageResponse { items, next })
    }

    async fn stream(
        &self,
        stream_id: u32,
        minimum_metadata_op: u64,
    ) -> Result<Option<GetStreamResponse>, LinkError> {
        if let Some(current) = self.current_for(minimum_metadata_op) {
            return Box::pin(current.stream(stream_id, minimum_metadata_op)).await;
        }
        self.stream_minimums.borrow_mut().push(minimum_metadata_op);
        let read_before = self.stream_reads.replace(self.stream_reads.get() + 1) > 0;
        let found = self.stream_of(stream_id, read_before);
        Ok(found)
    }

    fn stream_from(
        &self,
        source: &u8,
        stream_id: u32,
    ) -> impl Future<Output = Result<Option<GetStreamResponse>, LinkError>> {
        self.confirmed_by.borrow_mut().push(*source);
        ready(if self.lost_sources.contains(source) {
            Err(LinkError::ConnectionLost)
        } else {
            Ok(self.stream_of(stream_id, true))
        })
    }

    async fn first_partition(
        &self,
        stream_id: u32,
        topic_id: u32,
        minimum_metadata_op: u64,
    ) -> Result<Option<(PartitionResponse, u8)>, LinkError> {
        if let Some(current) = self.current_for(minimum_metadata_op) {
            return Box::pin(current.first_partition(stream_id, topic_id, minimum_metadata_op))
                .await;
        }
        self.partition_reads.set(self.partition_reads.get() + 1);
        self.partition_minimums
            .borrow_mut()
            .push(minimum_metadata_op);
        if self.fail_partitions.get() {
            Err(LinkError::Unreachable)
        } else if self.forbidden.contains(&(stream_id, topic_id)) {
            Err(LinkError::Permission(IggyError::Unauthorized))
        } else if self.refused.contains(&(stream_id, topic_id)) {
            Err(LinkError::from(IggyError::InvalidCommand))
        } else {
            let mut found = self.first_partition_of(stream_id, topic_id);
            if let Some(found) = &mut found {
                found.context.metadata_op = self
                    .partition_ops
                    .get(&(stream_id, topic_id))
                    .copied()
                    .unwrap_or_default();
            }
            let source = self
                .partition_sources
                .get(&(stream_id, topic_id))
                .copied()
                .unwrap_or_default();
            Ok(found.map(|found| (found, source)))
        }
    }
}

impl FakePeer {
    fn current_for(&self, minimum_metadata_op: u64) -> Option<&Self> {
        self.current
            .as_ref()
            .filter(|(op, _)| minimum_metadata_op >= *op)
            .map(|(_, current)| &**current)
    }

    /// This node lags behind `current`, which committed `op` since.
    fn behind(mut self, op: u64, current: Self) -> Self {
        self.committed_op.set(op);
        self.current = Some((op, Box::new(current)));
        self
    }

    fn stream_of(&self, stream_id: u32, replaced: bool) -> Option<GetStreamResponse> {
        let mut found = self
            .streams
            .iter()
            .find(|stream| stream.stream.id == stream_id)?
            .clone();
        if let Some(name) = self.renamed.get(&stream_id) {
            found.stream.name = name.clone();
        }
        if replaced {
            for topic in &mut found.topics {
                if let Some((created_again, _)) = self.replaced.get(&(stream_id, topic.id)) {
                    *topic = created_again.clone();
                }
            }
        }
        Some(found)
    }

    fn first_partition_of(&self, stream_id: u32, topic_id: u32) -> Option<PartitionResponse> {
        let ids = (stream_id, topic_id);
        if let Some((topic, revision)) = self.replaced.get(&ids) {
            return (topic.partitions_count > 0).then(|| partition(topic.created_at, *revision));
        }
        let stream = self
            .streams
            .iter()
            .find(|stream| stream.stream.id == stream_id)?;
        let topic = stream.topics.iter().find(|topic| topic.id == topic_id)?;
        let created_at = self.partition_created_at.get(&ids).copied();
        (topic.partitions_count > 0)
            .then(|| partition(created_at.unwrap_or(topic.created_at), self.revisions[&ids]))
    }

    fn with_stream(mut self, id: u32, name: &str, topics: Vec<(TopicResponse, u64)>) -> Self {
        for (topic, revision) in &topics {
            self.revisions.insert((id, topic.id), *revision);
        }
        let topics: Vec<TopicResponse> = topics.into_iter().map(|(topic, _)| topic).collect();
        self.streams.push(GetStreamResponse {
            stream: StreamResponse {
                id,
                created_at: 1,
                topics_count: u32::try_from(topics.len()).unwrap(),
                size_bytes: 0,
                messages_count: 0,
                name: WireName::new(name).unwrap(),
                options: WireOptions::empty(),
                derived_options: WireOptions::empty(),
            },
            topics,
        });
        self
    }
}

fn partition(created_at: u64, revision: u64) -> PartitionResponse {
    PartitionResponse {
        id: 0,
        created_at,
        segments_count: 1,
        current_offset: 0,
        size_bytes: 0,
        messages_count: 0,
        context: PartitionContext {
            incarnation: revision,
            ..PartitionContext::default()
        },
        members: Vec::new(),
        in_sync_members: Vec::new(),
    }
}

fn topic(id: u32, name: &str, options: &TopicCreateOptions) -> TopicResponse {
    TopicResponse {
        id,
        created_at: 100 + u64::from(id),
        partitions_count: 2,
        size_bytes: 0,
        messages_count: 0,
        name: WireName::new(name).unwrap(),
        options: options.to_wire().unwrap(),
        derived_options: WireOptions::empty(),
    }
}

fn geo(mode: GeoMode) -> TopicCreateOptions {
    TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(mode),
        ..TopicCreateOptions::default()
    }
}

fn key(stream_id: u64, topic_id: u64, created_revision: u64) -> TopicKey {
    TopicKey {
        stream_id,
        topic_id,
        created_revision,
    }
}

fn run(
    peer: &FakePeer,
    known: &[TopicKey],
    incarnations: &mut Incarnations,
) -> Result<LinkListing, LinkListError> {
    let known = known.iter().map(|key| (*key, CLUSTER)).collect();
    block_on(list(peer, ORIGIN, CLUSTER, &known, incarnations, NOW))
}

#[test]
fn given_topics_of_each_kind_when_listed_should_keep_only_the_geo_link_ones_as_objects() {
    let cached = TopicCreateOptions {
        compression_algorithm: Some(CompressionAlgorithm::Gzip),
        message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::new(
            Duration::from_secs(10),
        ))),
        read_cache: TopicReadCache {
            size: Some(IggyByteSize::from(READ_CACHE)),
            read_ahead: None,
        },
        ..geo(GeoMode::GeoLink)
    };
    let peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![
            (topic(1, "linked", &cached), 41),
            (topic(2, "bucket", &geo(GeoMode::Geo)), 42),
            (topic(3, "plain", &TopicCreateOptions::default()), 43),
        ],
    );

    let listing = run(&peer, &[], &mut Incarnations::default()).unwrap();

    assert_eq!(listing.cluster_uid, CLUSTER);
    assert_eq!(
        listing.topics,
        vec![TopicObject {
            key: key(1, 1, 41),
            origin: ORIGIN.to_owned(),
            cluster_uid: CLUSTER,
            stream_name: "orders".to_owned(),
            topic_name: "linked".to_owned(),
            partition_count: 2,
            compression: TopicCompression::Gzip,
            max_message_size: 0,
            message_expiry: 10_000_000,
            max_topic_size: u64::MAX,
            geo_mode: TopicGeoMode::GeoLink,
            created_at: 101,
            published_at: NOW,
            state: TopicState::Live,
            tombstone_grace: 0,
            read_cache_size: Some(READ_CACHE),
            read_ahead: None,
            metadata_revision: 0,
        }]
    );
    assert!(listing.gone.is_empty() && listing.unlisted.is_empty());
}

#[test]
fn given_a_topic_created_again_between_the_reads_when_listed_should_not_take_the_new_ones_incarnation()
 {
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "linked", &geo(GeoMode::GeoLink)), 41)],
    );
    let mut created_again = topic(1, "plain", &TopicCreateOptions::default());
    created_again.created_at = 500;
    peer.replaced.insert((1, 1), (created_again, 77));
    let mut linked_again = topic(1, "linked", &geo(GeoMode::GeoLink));
    linked_again.created_at = 600;
    let mut incarnations = Incarnations::default();

    let listing = run(&peer, &[], &mut incarnations).unwrap();

    assert!(listing.topics.is_empty(), "{:?}", listing.topics);
    assert!(incarnations.known.is_empty());

    // A geo_link topic of the same name created again is another topic too.
    peer.replaced.insert((1, 1), (linked_again, 78));
    peer.stream_reads.set(0);
    let listing = run(&peer, &[], &mut incarnations).unwrap();

    assert!(listing.topics.is_empty(), "{:?}", listing.topics);
    assert!(incarnations.known.is_empty());
}

#[test]
fn given_several_pages_and_the_peers_own_shadow_streams_when_listed_should_skip_the_shadows() {
    let linked = geo(GeoMode::GeoLink);
    let peer = FakePeer::default()
        .with_stream(1, "orders", vec![(topic(1, "a", &linked), 41)])
        .with_stream(
            2,
            "__shadow_dc-b_orders",
            vec![(topic(1, "b", &linked), 50)],
        )
        .with_stream(3, "billing", vec![(topic(4, "c", &linked), 44)]);

    let listing = run(&peer, &[], &mut Incarnations::default()).unwrap();

    let keys: Vec<TopicKey> = listing.topics.iter().map(|object| object.key).collect();
    assert_eq!(keys, vec![key(1, 1, 41), key(3, 4, 44)]);
    assert_eq!(peer.pages.borrow().len(), 3);
}

#[test]
fn given_a_known_incarnation_when_listed_again_should_not_read_the_topic_again() {
    let peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    let mut incarnations = Incarnations::default();
    run(&peer, &[], &mut incarnations).unwrap();
    let reads = peer.partition_reads.get();

    let listing = run(&peer, &[key(1, 1, 41)], &mut incarnations).unwrap();

    assert_eq!(peer.partition_reads.get(), reads);
    assert_eq!(listing.topics.len(), 1);
    assert_eq!(listing.gone, Vec::<TopicKey>::new());
}

#[test]
fn given_known_topics_that_the_peer_deleted_or_created_again_when_listed_should_call_them_gone() {
    let linked = geo(GeoMode::GeoLink);
    let peer = FakePeer::default().with_stream(1, "orders", vec![(topic(1, "a", &linked), 60)]);

    let listing = run(
        &peer,
        &[key(1, 1, 41), key(1, 2, 42), key(9, 1, 43)],
        &mut Incarnations::default(),
    )
    .unwrap();

    assert_eq!(listing.topics[0].key, key(1, 1, 60));
    assert_eq!(
        listing.gone,
        vec![key(1, 1, 41), key(1, 2, 42), key(9, 1, 43)]
    );
}

#[test]
fn given_known_topics_that_the_user_cannot_list_or_read_when_listed_should_keep_them_unlisted() {
    let linked = geo(GeoMode::GeoLink);
    let mut peer = FakePeer::default()
        .with_stream(1, "orders", vec![(topic(1, "a", &linked), 41)])
        .with_stream(2, "billing", vec![(topic(1, "b", &linked), 42)]);
    peer.hidden.insert(1);
    peer.hidden.insert(2);
    peer.forbidden.insert((2, 1));

    let listing = run(
        &peer,
        &[key(1, 1, 41), key(2, 1, 42)],
        &mut Incarnations::default(),
    )
    .unwrap();

    assert_eq!(listing.topics, Vec::<TopicObject>::new());
    assert_eq!(listing.gone, Vec::<TopicKey>::new());
    assert_eq!(listing.unlisted, vec![key(1, 1, 41), key(2, 1, 42)]);
}

#[test]
fn given_a_topic_the_peer_refuses_to_read_when_listed_should_list_the_others_and_keep_it_unlisted()
{
    let linked = geo(GeoMode::GeoLink);
    let mut peer = FakePeer::default()
        .with_stream(1, "orders", vec![(topic(1, "a", &linked), 41)])
        .with_stream(
            2,
            "billing",
            vec![(topic(1, "b", &linked), 42), (topic(2, "c", &linked), 43)],
        );
    peer.refused.insert((2, 1));

    let listing = run(&peer, &[key(2, 1, 42)], &mut Incarnations::default()).unwrap();

    let listed: Vec<TopicKey> = listing.topics.iter().map(|object| object.key).collect();
    assert_eq!(listed, vec![key(1, 1, 41), key(2, 2, 43)]);
    assert_eq!(listing.gone, Vec::<TopicKey>::new());
    assert_eq!(listing.unlisted, vec![key(2, 1, 42)]);
}

#[test]
fn given_a_read_that_fails_when_listed_should_fail_the_whole_listing() {
    let peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    peer.fail_partitions.set(true);

    assert!(matches!(
        run(&peer, &[key(1, 1, 41)], &mut Incarnations::default()),
        Err(LinkListError::Link(LinkError::Unreachable))
    ));
}

#[test]
fn given_a_topic_that_added_partitions_when_listing_again_should_count_them_under_its_incarnation()
{
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(3, "payments", &geo(GeoMode::GeoLink)), 41)],
    );
    let mut incarnations = Incarnations::default();
    let first = run(&peer, &[], &mut incarnations).unwrap();
    assert_eq!(first.topics[0].partition_count, 2);
    let reads = peer.partition_reads.get();

    peer.streams[0].topics[0].partitions_count = 4;
    let grown = run(&peer, &[key(1, 3, 41)], &mut incarnations).unwrap();

    assert_eq!(grown.topics.len(), 1);
    assert_eq!(grown.topics[0].key, key(1, 3, 41));
    assert_eq!(grown.topics[0].partition_count, 4);
    assert!(grown.gone.is_empty() && grown.unlisted.is_empty());
    assert_eq!(
        peer.partition_reads.get(),
        reads,
        "a growth keeps the creation time, so the incarnation is not read again"
    );
}

#[test]
fn given_a_normal_topic_under_the_id_of_a_known_one_when_listed_should_call_the_id_reused() {
    let normal = TopicCreateOptions::default();
    let mut peer = FakePeer::default()
        .with_stream(1, "orders", vec![(topic(1, "a", &normal), 41)])
        .with_stream(2, "billing", vec![(topic(1, "b", &normal), 42)]);
    peer.hidden.insert(2);

    let known = [key(1, 1, 41), key(2, 1, 99), key(3, 1, 43)];
    let listing = run(&peer, &known, &mut Incarnations::default()).unwrap();

    assert_eq!(listing.gone, known);
    assert_eq!(
        listing.reused,
        BTreeSet::from([key(1, 1, 41), key(2, 1, 99)]),
        "also where the normal topic has the revision of the known one"
    );
    assert_eq!(
        peer.partition_reads.get(),
        2,
        "the stream shows the first one"
    );
}

#[test]
fn given_a_topic_of_the_most_partitions_when_listed_should_count_them_after_one_partition_read() {
    let mut largest = topic(1, "a", &geo(GeoMode::GeoLink));
    largest.partitions_count = u32::try_from(MAX_PARTITIONS).unwrap();
    let peer = FakePeer::default().with_stream(1, "orders", vec![(largest, 41)]);

    let listing = run(&peer, &[], &mut Incarnations::default()).unwrap();

    assert_eq!(listing.topics[0].key, key(1, 1, 41));
    assert_eq!(listing.topics[0].partition_count as usize, MAX_PARTITIONS);
    assert_eq!(peer.partition_reads.get(), 1);
    assert_eq!(peer.stream_reads.get(), 1);
    let request = first_partition_request(1, 1);
    assert_eq!(request.page.limit, 1, "the link reads one partition");
    assert_eq!(request.topic_id, WireIdentifier::numeric(1));
}

#[test]
fn given_a_topic_created_empty_when_it_grows_should_be_listed_from_then_on() {
    let mut empty = topic(1, "a", &geo(GeoMode::GeoLink));
    empty.partitions_count = 0;
    let mut peer = FakePeer::default().with_stream(1, "orders", vec![(empty, 41)]);
    let mut incarnations = Incarnations::default();

    let listing = run(&peer, &[], &mut incarnations).unwrap();
    assert!(listing.topics.is_empty(), "{:?}", listing.topics);
    assert_eq!(peer.partition_reads.get(), 0);

    peer.streams[0].topics[0].partitions_count = 2;
    peer.partition_created_at.insert((1, 1), 900);
    let listing = run(&peer, &[], &mut incarnations).unwrap();

    assert_eq!(listing.topics[0].key, key(1, 1, 41));
    assert_eq!(listing.topics[0].partition_count, 2);
    let reads = peer.partition_reads.get();
    run(&peer, &[key(1, 1, 41)], &mut incarnations).unwrap();
    assert_eq!(peer.partition_reads.get(), reads);
}

#[test]
fn given_a_partition_under_an_older_op_when_the_topic_was_created_again_should_ask_its_node() {
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "linked", &geo(GeoMode::GeoLink)), 41)],
    );
    let mut created_again = topic(1, "other", &geo(GeoMode::GeoLink));
    created_again.created_at = 500;
    peer.replaced.insert((1, 1), (created_again, 77));
    peer.partition_ops.insert((1, 1), 3);
    peer.partition_sources.insert((1, 1), 2);
    let mut incarnations = Incarnations::default();

    let listing = run(&peer, &[], &mut incarnations).unwrap();

    assert!(listing.topics.is_empty(), "{:?}", listing.topics);
    assert!(incarnations.known.is_empty());
    assert_eq!(*peer.stream_minimums.borrow(), vec![0]);
    assert_eq!(*peer.confirmed_by.borrow(), vec![2]);
}

#[test]
fn given_several_topics_that_grew_from_empty_when_listed_should_confirm_them_with_one_read_per_node()
 {
    let linked = geo(GeoMode::GeoLink);
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![
            (topic(1, "a", &linked), 41),
            (topic(2, "b", &linked), 42),
            (topic(3, "c", &linked), 43),
        ],
    );
    for (topic_id, source) in [(1, 0), (2, 1), (3, 0)] {
        peer.partition_created_at.insert((1, topic_id), 900);
        peer.partition_sources.insert((1, topic_id), source);
    }
    let mut recreated = topic(3, "c", &linked);
    recreated.created_at = 800;
    peer.replaced.insert((1, 3), (recreated, 99));

    let listing = run(&peer, &[], &mut Incarnations::default()).unwrap();

    let listed: Vec<TopicKey> = listing.topics.iter().map(|object| object.key).collect();
    assert_eq!(listed, vec![key(1, 1, 41), key(1, 2, 42)]);
    assert_eq!(*peer.confirmed_by.borrow(), vec![0, 1]);
}

/// A node that lags answers for the topic that the listed one replaced.
#[test]
fn given_a_partition_of_the_topic_before_when_listed_should_keep_the_known_one_unlisted() {
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    peer.partition_created_at.insert((1, 1), 1);
    let mut incarnations = Incarnations::default();

    let listing = run(&peer, &[key(1, 1, 77)], &mut incarnations).unwrap();

    assert!(listing.topics.is_empty(), "{:?}", listing.topics);
    assert_eq!(listing.gone, Vec::<TopicKey>::new());
    assert_eq!(listing.unlisted, vec![key(1, 1, 77)]);
    assert!(incarnations.known.is_empty());
}

#[test]
fn given_an_op_that_one_listing_observed_when_listing_again_should_ask_every_read_for_it() {
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    peer.partition_ops.insert((1, 1), 30);
    let mut incarnations = Incarnations::default();
    run(&peer, &[], &mut incarnations).unwrap();
    for minimums in [
        &peer.page_minimums,
        &peer.stream_minimums,
        &peer.partition_minimums,
    ] {
        assert_eq!(minimums.take(), vec![0]);
    }

    // No op that covers topic 2 was observed, so the listing that misses it
    // runs once more.
    run(&peer, &[key(1, 2, 42)], &mut incarnations).unwrap();

    for minimums in [
        &peer.page_minimums,
        &peer.stream_minimums,
        &peer.partition_minimums,
    ] {
        assert_eq!(minimums.take(), vec![30, 30]);
    }

    // Another cluster counts its own ops.
    block_on(list(
        &peer,
        ORIGIN,
        CLUSTER + 1,
        &KnownTopics::new(),
        &mut incarnations,
        NOW,
    ))
    .unwrap();
    assert_eq!(peer.page_minimums.take(), vec![0]);
    assert_eq!(peer.partition_minimums.take(), vec![0]);
}

#[test]
fn given_a_node_that_restarted_when_it_should_confirm_a_topic_should_leave_the_topic_unlisted() {
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    peer.partition_created_at.insert((1, 1), 900);
    peer.lost_sources.insert(0);

    let listing = run(&peer, &[key(1, 1, 41)], &mut Incarnations::default()).unwrap();

    assert!(listing.topics.is_empty(), "{:?}", listing.topics);
    assert_eq!(listing.gone, Vec::<TopicKey>::new());
    assert_eq!(listing.unlisted, vec![key(1, 1, 41)]);
}

#[test]
fn given_shadows_no_listing_read_when_listed_should_first_ask_for_a_committed_op() {
    let peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    peer.committed_op.set(70);
    let mut incarnations = Incarnations::default();

    run(&peer, &[key(1, 1, 41)], &mut incarnations).unwrap();

    assert_eq!(peer.page_minimums.take(), vec![70]);
    assert_eq!(peer.partition_minimums.take(), vec![70]);
    run(&peer, &[key(1, 1, 41)], &mut incarnations).unwrap();
    assert_eq!(peer.committed_op_reads.get(), 1);

    // The peer's store showed a topic before the link did.
    peer.committed_op.set(90);
    peer.page_minimums.take();
    run(&peer, &[key(1, 1, 41), key(1, 2, 42)], &mut incarnations).unwrap();
    assert_eq!(peer.committed_op_reads.get(), 2);
    assert_eq!(peer.page_minimums.take(), vec![70, 90]);
}

#[test]
fn given_a_deleted_topic_when_a_lagging_node_lists_it_again_should_not_take_it_back() {
    let linked = geo(GeoMode::GeoLink);
    let live = || {
        FakePeer::default().with_stream(
            1,
            "orders",
            vec![(topic(1, "a", &linked), 41), (topic(2, "b", &linked), 42)],
        )
    };
    let mut incarnations = Incarnations::default();
    run(&live(), &[], &mut incarnations).unwrap();
    let after_delete =
        || FakePeer::default().with_stream(1, "orders", vec![(topic(1, "a", &linked), 41)]);
    let known = [key(1, 1, 41), key(1, 2, 42)];
    let listing = run(&after_delete(), &known, &mut incarnations).unwrap();
    assert_eq!(listing.gone, vec![key(1, 2, 42)]);

    let lagging = live().behind(90, after_delete());
    let listing = run(&lagging, &[key(1, 1, 41)], &mut incarnations).unwrap();

    let listed: Vec<TopicKey> = listing.topics.iter().map(|object| object.key).collect();
    assert_eq!(listed, vec![key(1, 1, 41)]);
}

/// Releases before 0.10.1-edge.10 can list a topic that is newer than the op
/// they name.
#[test]
fn given_an_adopted_topic_that_a_lagging_node_misses_when_listed_should_ask_for_a_committed_op() {
    let live = || {
        let mut peer = FakePeer::default().with_stream(
            1,
            "orders",
            vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 20)],
        );
        peer.partition_ops.insert((1, 1), 19);
        peer
    };
    let mut incarnations = Incarnations::default();
    let current = live();
    run(&current, &[], &mut incarnations).unwrap();
    run(&current, &[key(1, 1, 20)], &mut incarnations).unwrap();
    assert_eq!(current.committed_op_reads.get(), 1);

    let lagging = FakePeer::default().behind(25, live());
    let listing = run(&lagging, &[key(1, 1, 20)], &mut incarnations).unwrap();

    assert_eq!(lagging.committed_op_reads.get(), 1);
    assert_eq!(listing.topics.len(), 1);
    assert!(listing.gone.is_empty() && listing.unlisted.is_empty());
}

#[test]
fn given_a_deleted_shadow_when_a_lagging_node_lists_it_should_stay_gone() {
    let linked = geo(GeoMode::GeoLink);
    let live = FakePeer::default()
        .with_stream(1, "orders", vec![(topic(1, "a", &linked), 41)])
        .behind(90, FakePeer::default());
    let mut incarnations = Incarnations::default();
    let known = [key(1, 1, 41)];
    let deleted = run(&FakePeer::default(), &known, &mut incarnations).unwrap();
    assert_eq!(deleted.gone, known);

    let listing = run(&live, &known, &mut incarnations).unwrap();

    assert_eq!(listing.gone, known);
    assert!(listing.topics.is_empty() && listing.unlisted.is_empty());
}

#[test]
fn given_a_topic_deleted_and_created_again_many_times_when_listed_should_remember_one_delete() {
    let linked = geo(GeoMode::GeoLink);
    let mut incarnations = Incarnations::default();
    for revision in 41..50 {
        let known = [key(1, 1, revision)];
        let listing = run(&FakePeer::default(), &known, &mut incarnations).unwrap();
        assert_eq!(listing.gone, known);
        let mut next = topic(1, "a", &linked);
        next.created_at = 100 * revision;
        let live = FakePeer::default().with_stream(1, "orders", vec![(next, revision + 1)]);
        let listing = run(&live, &[], &mut incarnations).unwrap();
        assert_eq!(listing.topics.len(), 1);
    }

    assert_eq!(incarnations.deleted, BTreeMap::from([((1, 1), 49)]));
}

/// An origin recovery restores the topics of the cluster before it one at a
/// time, with their revisions.
#[test]
fn given_a_topic_of_the_cluster_before_when_a_recovery_has_not_restored_it_should_wait_for_it() {
    const PREDECESSOR: u128 = CLUSTER + 1;
    let mut incarnations = Incarnations::default();
    let list_from = |peer: &FakePeer, source, incarnations: &mut Incarnations| {
        let known = KnownTopics::from([(key(1, 1, 41), source)]);
        block_on(list(peer, ORIGIN, CLUSTER, &known, incarnations, NOW)).unwrap()
    };

    let listing = list_from(&FakePeer::default(), PREDECESSOR, &mut incarnations);
    assert!(listing.gone.is_empty() && listing.unlisted.is_empty());
    let restored = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    let listing = list_from(&restored, PREDECESSOR, &mut incarnations);
    assert_eq!(listing.topics.len(), 1);

    let deleted = FakePeer::default();
    let listing = list_from(&deleted, CLUSTER, &mut incarnations);
    assert_eq!(deleted.committed_op_reads.get(), 1);
    assert_eq!(listing.gone, vec![key(1, 1, 41)]);
}

#[test]
fn given_a_topic_created_again_when_a_lagging_node_lists_the_old_one_should_keep_the_new_one() {
    let linked = geo(GeoMode::GeoLink);
    let current = || {
        let mut created_again = topic(1, "a", &linked);
        created_again.created_at = 500;
        FakePeer::default().with_stream(1, "orders", vec![(created_again, 77)])
    };
    let lagging = FakePeer::default()
        .with_stream(1, "orders", vec![(topic(1, "a", &linked), 41)])
        .behind(90, current());
    let mut incarnations = Incarnations::default();
    run(&current(), &[], &mut incarnations).unwrap();

    let listing = run(&lagging, &[key(1, 1, 77)], &mut incarnations).unwrap();

    let listed: Vec<TopicKey> = listing.topics.iter().map(|object| object.key).collect();
    assert_eq!(listed, vec![key(1, 1, 77)]);
    assert!(listing.gone.is_empty() && listing.unlisted.is_empty());
}

/// A cluster that recovered its origin can create a topic before it restores
/// one with a higher revision.
#[test]
fn given_ids_reused_at_a_lower_revision_than_a_deleted_one_when_listed_should_list_the_new_topic() {
    let mut incarnations = Incarnations::default();
    let known = [key(1, 1, 41)];
    run(&FakePeer::default(), &known, &mut incarnations).unwrap();
    let mut reused = topic(1, "a", &geo(GeoMode::GeoLink));
    reused.created_at = 500;
    let peer = FakePeer::default().with_stream(1, "orders", vec![(reused, 2)]);
    peer.committed_op.set(90);

    for _ in 0..2 {
        let listing = run(&peer, &known, &mut incarnations).unwrap();

        let listed: Vec<TopicKey> = listing.topics.iter().map(|object| object.key).collect();
        assert_eq!(listed, vec![key(1, 1, 2)]);
        assert_eq!(listing.gone, known);
    }
    assert_eq!(peer.committed_op_reads.get(), 1, "settled by the first");
}

/// The deletes that a listing remembers can name a higher revision than a
/// live shadow at the same ids, once a recovery reused them.
#[test]
fn given_a_delete_at_a_higher_revision_when_the_reused_ids_go_unlisted_should_keep_the_shadow() {
    let mut incarnations = Incarnations::default();
    run(&FakePeer::default(), &[key(1, 1, 41)], &mut incarnations).unwrap();
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 2)],
    );
    peer.hidden.insert(1);

    let listing = run(&peer, &[key(1, 1, 2)], &mut incarnations).unwrap();

    assert!(listing.gone.is_empty(), "{:?}", listing.gone);
    assert_eq!(listing.unlisted, vec![key(1, 1, 2)]);
}

#[test]
fn given_a_known_topic_whose_ids_a_normal_topic_took_at_the_same_revision_when_listed_should_count_it_gone()
 {
    let peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &TopicCreateOptions::default()), 2)],
    );

    let listing = run(&peer, &[key(1, 1, 2)], &mut Incarnations::default()).unwrap();

    assert_eq!(listing.gone, vec![key(1, 1, 2)]);
    assert!(listing.other_mode.contains(&(1, 1)));
}

#[test]
fn given_a_peer_restored_below_the_observed_op_when_listings_keep_failing_should_read_from_its_lower_op()
 {
    let peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    peer.committed_op.set(90);
    let mut incarnations = Incarnations::default();
    run(&peer, &[], &mut incarnations).unwrap();
    peer.committed_op.set(10);
    peer.fail_streams.set(true);

    for _ in 0..STALLS_BEFORE_CHECK {
        assert!(run(&peer, &[], &mut incarnations).is_err());
    }
    peer.fail_streams.set(false);
    run(&peer, &[], &mut incarnations).unwrap();

    assert_eq!(peer.page_minimums.borrow().last(), Some(&10));
}

/// A cluster whose shadows are all detached or read from the store has no
/// linked topic that names it.
#[test]
fn given_a_recorded_cluster_without_linked_shadows_when_the_peer_does_not_name_it_should_check_the_peer_again()
 {
    const PREDECESSOR: u128 = CLUSTER + 1;
    let own = BTreeSet::from([CLUSTER]);
    let recorded = BTreeSet::from([CLUSTER, PREDECESSOR]);

    assert!(!names_unknown_cluster(&own, CLUSTER, &[]));
    assert!(names_unknown_cluster(&recorded, CLUSTER, &[]));
    assert!(!names_unknown_cluster(&recorded, CLUSTER, &[PREDECESSOR]));
}

#[test]
fn given_a_shadow_stream_that_took_a_listed_id_when_read_should_not_adopt_its_topics() {
    let mut peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    let shadow = format!("{SHADOW_STREAM_PREFIX}dc-b_orders");
    peer.renamed.insert(1, WireName::new(shadow).unwrap());

    let listing = run(&peer, &[], &mut Incarnations::default()).unwrap();

    assert!(listing.topics.is_empty(), "{:?}", listing.topics);
    assert_eq!(peer.partition_reads.get(), 0);
}

#[test]
fn given_a_sign_in_that_reaches_another_cluster_when_listing_should_report_its_identity() {
    let other = ClusterIdentityResponse {
        name: "other".to_owned(),
        geo_origin: ORIGIN.to_owned(),
        cluster_uid: Some(CLUSTER + 1),
        predecessors: Vec::new(),
    };
    let peer = FakePeer {
        other_cluster: RefCell::new(Some(other.clone())),
        ..FakePeer::default()
    };

    let listed = run(&peer, &[], &mut Incarnations::default());

    assert!(matches!(listed, Err(LinkListError::OtherCluster(found)) if found == other));
}

#[test]
fn given_a_lagging_replica_that_lists_a_normal_topic_when_an_uncovered_geo_link_topic_is_known_should_repeat_and_keep_it()
 {
    let leader = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 2)],
    );
    leader.committed_op.set(20);
    let lagging = FakePeer {
        current: Some((20, Box::new(leader))),
        ..FakePeer::default().with_stream(
            1,
            "orders",
            vec![(topic(1, "a", &TopicCreateOptions::default()), 1)],
        )
    };
    lagging.committed_op.set(20);
    let mut incarnations = Incarnations::default();
    let empty = FakePeer::default();
    empty.committed_op.set(10);
    run(&empty, &[], &mut incarnations).unwrap();

    let listing = run(&lagging, &[key(1, 1, 2)], &mut incarnations).unwrap();

    assert!(listing.gone.is_empty(), "{:?}", listing.gone);
    assert_eq!(listing.topics.len(), 1);
    assert_eq!(listing.topics[0].key, key(1, 1, 2));
}

#[test]
fn given_stalled_listings_when_the_probe_reaches_another_cluster_or_fails_should_propagate_other_cluster_and_preserve_link_error()
 {
    let mut incarnations = Incarnations::default();
    let peer = FakePeer::default();
    peer.committed_op.set(10);
    run(&peer, &[], &mut incarnations).unwrap();
    peer.fail_streams.set(true);

    for _ in 0..STALLS_BEFORE_CHECK - 1 {
        assert!(matches!(
            run(&peer, &[], &mut incarnations),
            Err(LinkListError::Link(LinkError::Timeout))
        ));
    }
    let other = ClusterIdentityResponse {
        name: "other".to_owned(),
        geo_origin: ORIGIN.to_owned(),
        cluster_uid: Some(CLUSTER + 1),
        predecessors: Vec::new(),
    };
    *peer.other_cluster.borrow_mut() = Some(other.clone());
    assert!(matches!(
        run(&peer, &[], &mut incarnations),
        Err(LinkListError::OtherCluster(found)) if found == other
    ));

    *peer.other_cluster.borrow_mut() = None;
    peer.fail_committed_op.set(true);
    for _ in 0..STALLS_BEFORE_CHECK {
        assert!(matches!(
            run(&peer, &[], &mut incarnations),
            Err(LinkListError::Link(LinkError::Timeout))
        ));
    }
}

#[test]
fn given_ordinary_topics_when_listing_should_index_only_ids_matching_linked_shadows() {
    let peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![
            (topic(1, "unlinked", &TopicCreateOptions::default()), 1),
            (topic(2, "predecessor", &TopicCreateOptions::default()), 1),
            (topic(3, "current", &TopicCreateOptions::default()), 1),
        ],
    );
    let known = KnownTopics::from([(key(1, 2, 9), CLUSTER + 1), (key(1, 3, 9), CLUSTER)]);

    let listing = block_on(list(
        &peer,
        ORIGIN,
        CLUSTER,
        &known,
        &mut Incarnations::default(),
        NOW,
    ))
    .unwrap();

    assert_eq!(listing.other_mode, BTreeSet::from([(1, 2), (1, 3)]));
}
