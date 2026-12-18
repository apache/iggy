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
use std::time::Duration;

use futures::executor::block_on;
use iggy_binary_protocol::responses::topics::get_topic::PartitionResponse;
use iggy_binary_protocol::{PartitionContext, WireName, WireOptions};
use iggy_common::{IggyByteSize, IggyDuration, IggyError, TopicReadCache, TopicType};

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
    /// Topics whose `GetTopic` the user may not read.
    forbidden: BTreeSet<(u32, u32)>,
    /// Topics whose `GetTopic` reply is too large to send.
    too_large: BTreeSet<(u32, u32)>,
    /// Streams that `GetStreams` does not list.
    hidden: BTreeSet<u32>,
    /// What `GetTopic` finds at the ids of a topic that `GetStream` lists:
    /// a topic created there since, with its incarnation.
    replaced: BTreeMap<(u32, u32), (TopicResponse, u64)>,
    topic_reads: Cell<usize>,
    fail_topics: Cell<bool>,
    /// Topics whose `GetTopic` fails.
    failing: BTreeSet<(u32, u32)>,
    pages: RefCell<Vec<Option<WirePageCursor>>>,
}

impl PeerCatalog for FakePeer {
    fn streams(
        &self,
        cursor: Option<WirePageCursor>,
    ) -> LocalBoxFuture<'_, Result<PageResponse<StreamResponse>, LinkError>> {
        self.pages.borrow_mut().push(cursor);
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
        Box::pin(async move { Ok(PageResponse { items, next }) })
    }

    fn stream(
        &self,
        stream_id: u32,
    ) -> LocalBoxFuture<'_, Result<Option<GetStreamResponse>, LinkError>> {
        let found = self
            .streams
            .iter()
            .find(|stream| stream.stream.id == stream_id)
            .cloned();
        Box::pin(async move { Ok(found) })
    }

    fn topic(
        &self,
        stream_id: u32,
        topic_id: u32,
    ) -> LocalBoxFuture<'_, Result<Option<GetTopicResponse>, LinkError>> {
        self.topic_reads.set(self.topic_reads.get() + 1);
        let answer = if self.fail_topics.get() || self.failing.contains(&(stream_id, topic_id)) {
            Err(LinkError::Unreachable)
        } else if self.forbidden.contains(&(stream_id, topic_id)) {
            Err(LinkError::Permission(IggyError::Unauthorized))
        } else if self.too_large.contains(&(stream_id, topic_id)) {
            Err(LinkError::from(IggyError::ReplyTooLarge))
        } else {
            Ok(self.topic_of(stream_id, topic_id))
        };
        Box::pin(async move { answer })
    }
}

impl FakePeer {
    fn topic_of(&self, stream_id: u32, topic_id: u32) -> Option<GetTopicResponse> {
        if let Some((topic, revision)) = self.replaced.get(&(stream_id, topic_id)) {
            return Some(GetTopicResponse {
                topic: topic.clone(),
                partitions: (0..topic.partitions_count)
                    .map(|id| partition(id, *revision))
                    .collect(),
            });
        }
        let stream = self
            .streams
            .iter()
            .find(|stream| stream.stream.id == stream_id)?;
        let topic = stream.topics.iter().find(|topic| topic.id == topic_id)?;
        let revision = *self.revisions.get(&(stream_id, topic_id))?;
        Some(GetTopicResponse {
            topic: topic.clone(),
            partitions: (0..topic.partitions_count)
                .map(|id| partition(id, revision))
                .collect(),
        })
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

fn partition(id: u32, revision: u64) -> PartitionResponse {
    PartitionResponse {
        id,
        created_at: 1,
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
) -> Result<LinkListing, LinkError> {
    let known = known.iter().copied().collect();
    block_on(list(peer, ORIGIN, CLUSTER, &known, incarnations, NOW))
}

/// [`run`] as a listing of the link runs it, which ran in one session when
/// `counts`.
fn run_counted(
    peer: &FakePeer,
    known: &[TopicKey],
    incarnations: &mut Incarnations,
    counts: bool,
) -> Result<LinkListing, LinkListError> {
    let known = known.iter().copied().collect();
    block_on(list_counted(
        peer,
        ORIGIN,
        (CLUSTER, None),
        &known,
        incarnations,
        NOW,
        || counts,
    ))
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
    let reads = peer.topic_reads.get();

    let listing = run(&peer, &[key(1, 1, 41)], &mut incarnations).unwrap();

    assert_eq!(peer.topic_reads.get(), reads);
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
fn given_a_topic_too_large_to_read_when_listed_should_list_the_others_and_keep_it_unlisted() {
    let linked = geo(GeoMode::GeoLink);
    let mut peer = FakePeer::default()
        .with_stream(1, "orders", vec![(topic(1, "a", &linked), 41)])
        .with_stream(
            2,
            "billing",
            vec![(topic(1, "b", &linked), 42), (topic(2, "c", &linked), 43)],
        );
    peer.too_large.insert((2, 1));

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
    peer.fail_topics.set(true);

    assert!(matches!(
        run(&peer, &[key(1, 1, 41)], &mut Incarnations::default()),
        Err(LinkError::Unreachable)
    ));
}

/// A reconnect fails a listing midway, and the reads before it can come
/// from a cluster that the link no longer reaches.
#[test]
fn given_a_listing_that_fails_or_changes_session_after_a_read_when_listed_again_should_not_keep_that_read()
 {
    let normal = TopicCreateOptions::default();
    let mut peer = FakePeer::default().with_stream(1, "orders", vec![(topic(1, "a", &normal), 7)]);
    peer.hidden.insert(1);
    peer.failing.insert((1, 2));
    let known = [key(1, 1, 41), key(1, 2, 42)];
    let mut incarnations = Incarnations::default();

    assert!(run_counted(&peer, &known, &mut incarnations, true).is_err());
    assert!(
        incarnations.missing.is_empty(),
        "{:?}",
        incarnations.missing
    );

    peer.failing.clear();
    let rejected = run_counted(&peer, &known, &mut incarnations, false);
    assert!(matches!(rejected, Err(LinkListError::SessionChanged)));
    assert!(
        incarnations.missing.is_empty(),
        "{:?}",
        incarnations.missing
    );

    let listing = run_counted(&FakePeer::default(), &known, &mut incarnations, true).unwrap();
    assert_eq!(listing.gone, known);
    assert!(listing.reused.is_empty(), "{:?}", listing.reused);
    assert_eq!(incarnations.missing.len(), known.len());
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
    let reads = peer.topic_reads.get();

    peer.streams[0].topics[0].partitions_count = 4;
    let grown = run(&peer, &[key(1, 3, 41)], &mut incarnations).unwrap();

    assert_eq!(grown.topics.len(), 1);
    assert_eq!(grown.topics[0].key, key(1, 3, 41));
    assert_eq!(grown.topics[0].partition_count, 4);
    assert!(grown.gone.is_empty() && grown.unlisted.is_empty());
    assert_eq!(
        peer.topic_reads.get(),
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

    let known = [key(1, 1, 41), key(2, 1, 42), key(3, 1, 43)];
    let listing = run(&peer, &known, &mut Incarnations::default()).unwrap();

    assert_eq!(listing.gone, known);
    assert_eq!(
        listing.reused,
        BTreeSet::from([key(1, 1, 41), key(2, 1, 42)]),
        "also where the normal topic has the revision of the known one"
    );
    assert_eq!(peer.topic_reads.get(), 2, "the stream shows the first one");
}

#[test]
fn given_more_missing_topics_than_a_listing_reads_when_listed_again_should_remember_them_and_read_the_rest()
 {
    let mut peer = FakePeer::default();
    let count = MAX_MISSING_READS + 5;
    let known: Vec<TopicKey> = (1..=count as u64).map(|topic| key(1, topic, 41)).collect();
    let mut incarnations = Incarnations::default();

    let first = run(&peer, &known, &mut incarnations).unwrap();

    assert_eq!(first.gone, known[..MAX_MISSING_READS]);
    assert_eq!(first.unlisted, Vec::<TopicKey>::new());
    assert_eq!(peer.topic_reads.get(), MAX_MISSING_READS);

    peer.forbidden.insert((1, 1));
    let second = run(&peer, &known, &mut incarnations).unwrap();

    assert_eq!(peer.topic_reads.get(), 2 * MAX_MISSING_READS);
    assert_eq!(second.gone.len() + second.unlisted.len(), count);
    assert_eq!(
        second.unlisted,
        vec![key(1, 1, 41)],
        "the oldest reads come again after the new ones"
    );

    block_on(list_counted(
        &peer,
        ORIGIN,
        (CLUSTER, Some(50)),
        &BTreeSet::new(),
        &mut incarnations,
        NOW,
        || true,
    ))
    .unwrap();
    assert!(incarnations.missing.is_empty(), "a recovery ended since");
}

#[test]
fn given_a_session_change_or_deleted_topics_when_listing_should_keep_cache_unchanged_and_prune_obsolete_ids()
 {
    let peer = FakePeer::default().with_stream(
        1,
        "orders",
        vec![(topic(1, "a", &geo(GeoMode::GeoLink)), 41)],
    );
    let mut incarnations = Incarnations::default();
    assert!(matches!(
        run_counted(&peer, &[], &mut incarnations, false),
        Err(LinkListError::SessionChanged)
    ));
    assert!(incarnations.known.is_empty());

    run_counted(&peer, &[], &mut incarnations, true).unwrap();
    assert!(incarnations.known.contains_key(&(1, 1)));

    let empty = FakePeer::default();
    run_counted(&empty, &[], &mut incarnations, true).unwrap();
    assert!(incarnations.known.is_empty());
}
