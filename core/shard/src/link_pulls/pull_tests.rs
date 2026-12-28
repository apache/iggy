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

//! A whole pull of a linked shadow topic, against an origin node on a
//! loopback socket that answers each read as the test tells it to, and a
//! shadow partition that takes every handover at once.

use std::cell::{Cell, RefCell};
use std::collections::HashSet;
use std::rc::Rc;
use std::time::{Duration, Instant};

use futures::channel::oneshot;
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::codes::{
    FETCH_MESSAGES_CODE, GET_CLUSTER_IDENTITY_CODE, GET_PARTITION_END_CODE,
    GET_PARTITION_EPOCH_ROUTE_CODE, POLL_MESSAGES_CODE,
};
use iggy_binary_protocol::consensus::Operation;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, CreateLinkGroupRequest,
};
use iggy_binary_protocol::requests::consumer_offsets::{
    StoreConsumerOffsetRequest, StoreLinkOffsetRequest,
};
use iggy_binary_protocol::requests::messages::fetch_messages::FetchMessagesRequest;
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::responses::messages::fetch_messages::{
    FetchMessagesResponse, FetchMessagesSection, FetchMessagesSectionHeader,
};
use iggy_binary_protocol::responses::messages::partition_route::PartitionEpochRouteResponse;
use iggy_binary_protocol::responses::messages::poll_messages::PollMessagesResponseHeader;
use iggy_binary_protocol::responses::partitions::PartitionEndResponse;
use iggy_binary_protocol::responses::system::get_cluster_identity::{
    ClusterIdentityResponse, PeerIdentityResponse,
};
use iggy_binary_protocol::responses::users::login_register::LoginRegisterResponse;
use iggy_binary_protocol::version::{LINK_GENERATION_PROTOCOL, pack_protocol_version};
use iggy_binary_protocol::{
    Command, HEADER_SIZE, PartitionContext, PrepareHeader, STATUS_OK, WireDecode, WireEncode,
    WireIdentifier, WireName, WireOptions,
};
use iggy_common::{
    Credentials, Either, GeoMode, Identifier, IggyError, TopicCreateOptions, TopicType,
    link_group_name,
};
use message_bus::Shutdown;
use metadata::stm::State;
use metadata::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};
use metadata::stm::stream::{LinkedShadowSource, Streams, StreamsInner};
use partitions::LinkGeneration;
use peer_link::testing::{Answer, FakePeer, Request, TEST_USER};
use secrecy::SecretString;
use server_common::Message;
use server_common::sharding::IggyNamespace;

use super::task::{FencedKey, TopicKey, TopicMembers, TopicPull};
use super::tests::record;
use super::{
    Handover, HandoverOutcome, LinkPullSettings, LinkedLogView, LinkedLogs, LinkedShadowPartition,
    PeerBucket, PullState,
};
use crate::metrics::{LinkedPartitionLabel, ShardMetrics};
use crate::peer_links::{
    LinkAddresses, LinkDial, LinkState, PeerLinkEntry, PeerLinks, ResolverWake,
    SharedLinkAddresses, SharedLinkStatus,
};

const ORIGIN: &str = "dc-a";
const CLUSTER: u128 = 0x0a0a;
const INCARNATION: u64 = 5;
const MIN_BACKOFF: Duration = Duration::from_millis(300);
/// Bounds a pull that should stop on its own, so a regression fails the test
/// instead of hanging it.
const PULL_LIMIT: Duration = Duration::from_secs(10);
/// The partition ids that the batch headers of two origin nodes carry, so a
/// test tells which node a handed over batch came from.
const OLD_NODE: u64 = 1;
const NEW_NODE: u64 = 2;

/// The shadow side of a pull: one linked shadow partition that this replica
/// leads, whose log takes every handover at once.
struct Shadow {
    links: Rc<PeerLinks>,
    /// The status of the link that the node shows for the origin.
    link_status: SharedLinkStatus,
    metrics: ShardMetrics,
    partition: LinkedShadowPartition,
    next: Cell<u64>,
    /// The offset after the last one the partition committed.
    committed: Cell<u64>,
    /// The generation that the replica's stores of the position name.
    generation: Cell<LinkGeneration>,
    /// The batches handed over, as `(first offset, end offset, the
    /// partition id in the batch header)`.
    handed: RefCell<Vec<(u64, u64, u64)>>,
    /// The ends of the handovers that the test ends itself, in order. While
    /// it is `None` every handover ends at once.
    held_outcomes: RefCell<Option<Vec<oneshot::Sender<HandoverOutcome>>>>,
}

impl LinkedLogs for Shadow {
    fn shard_id(&self) -> u16 {
        0
    }

    fn metrics(&self) -> ShardMetrics {
        ShardMetrics::clone(&self.metrics)
    }

    fn peer_links(&self) -> Rc<PeerLinks> {
        Rc::clone(&self.links)
    }

    fn peer_bucket(&self, _: &str) -> Option<PeerBucket> {
        None
    }

    fn linked_partitions(&self) -> Vec<LinkedShadowPartition> {
        vec![self.partition.clone()]
    }

    fn linked_log(&self, _: IggyNamespace, _: u64) -> LinkedLogView {
        LinkedLogView::Leading {
            next: self.next.get(),
            committed_next: self.committed.get(),
            generation: self.generation.get(),
        }
    }

    fn hand_over(
        &self,
        _: IggyNamespace,
        _: u64,
        handovers: Vec<Handover>,
    ) -> Result<oneshot::Receiver<HandoverOutcome>, Vec<Handover>> {
        if let Some(last) = handovers.last() {
            self.next.set(last.batch.end_offset());
        }
        self.handed
            .borrow_mut()
            .extend(handovers.iter().map(|handover| {
                (
                    handover.batch.first_offset(),
                    handover.batch.end_offset(),
                    handover.batch.header().partition_id,
                )
            }));
        let (done, outcome) = oneshot::channel();
        if let Some(held) = self.held_outcomes.borrow_mut().as_mut() {
            held.push(done);
            return Ok(outcome);
        }
        let _: Option<()> = done
            .send(HandoverOutcome {
                proposed: Vec::new(),
                stop: None,
            })
            .ok();
        Ok(outcome)
    }

    fn spawn(&self, future: LocalBoxFuture<'static, ()>) {
        compio::runtime::spawn(future).detach();
    }
}

/// The reads of the origin's partition 0, by the offset each started at,
/// with when the origin received it.
type Reads = Rc<RefCell<Vec<(u64, Instant)>>>;

/// An origin node of the cluster [`CLUSTER`] that leads partition 0 and
/// answers each read of it with `answer` of the offset the read starts at.
async fn origin(mut answer: impl FnMut(u64) -> Answer + 'static) -> (FakePeer, Reads) {
    let reads = Reads::default();
    let recorded = Rc::clone(&reads);
    let peer = FakePeer::start(move |request: &Request| match request.code {
        GET_CLUSTER_IDENTITY_CODE => Some(Answer::Payload(identity())),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route()),
        FETCH_MESSAGES_CODE => {
            let fetch = FetchMessagesRequest::decode_from(&request.payload).unwrap();
            let from = fetch.targets[0].strategy.value;
            recorded.borrow_mut().push((from, Instant::now()));
            Some(answer(from))
        }
        _ => None,
    })
    .await;
    (peer, reads)
}

fn identity() -> Vec<u8> {
    PeerIdentityResponse {
        identity: ClusterIdentityResponse {
            name: "origin".to_owned(),
            geo_origin: ORIGIN.to_owned(),
            cluster_uid: Some(CLUSTER),
            predecessors: Vec::new(),
        },
        restored_revision: None,
    }
    .to_bytes()
    .to_vec()
}

fn route() -> Answer {
    Answer::Payload(
        PartitionEpochRouteResponse {
            incarnation: INCARNATION,
            configuration_epoch: 0,
            metadata_op: 1,
            view: 0,
            partitions_count: 1,
            primary_replica: 0,
        }
        .to_bytes()
        .to_vec(),
    )
}

/// A reply with the section of partition 0.
fn section(status: u32, current_offset: u64, next_offset: u64, records: &[u8]) -> Answer {
    let section = FetchMessagesSection {
        header: FetchMessagesSectionHeader {
            partition_id: 0,
            status,
            current_offset,
            messages_count: 0,
            context: PartitionContext {
                incarnation: INCARNATION,
                ..PartitionContext::default()
            },
            next_offset,
            records_len: u32::try_from(records.len()).unwrap(),
        },
        records,
    };
    Answer::Raw(
        FetchMessagesResponse {
            sections: vec![section],
        }
        .to_bytes()
        .unwrap()
        .to_vec(),
    )
}

fn refused(error: &IggyError) -> Answer {
    section(error.as_code(), 0, 0, &[])
}

/// An origin whose partition holds the batches 0..2 and 10..12 and nothing
/// in between, so the first read returns both and the shadow hands over
/// only the first. The read that goes out from 12 meanwhile gets `past_hole`,
/// and any other read is fenced, as a real origin fences every read of an
/// incarnation it no longer holds.
async fn origin_with_a_hole(past_hole: Answer) -> (FakePeer, Reads) {
    let mut past_hole = Some(past_hole);
    origin(move |from| match from {
        0 => {
            let mut records = record(0, 0, 0, 2);
            records.extend_from_slice(&record(0, 10, 0, 2));
            section(STATUS_OK, 11, 12, &records)
        }
        12 => past_hole
            .take()
            .unwrap_or_else(|| refused(&IggyError::HistoryUnavailable)),
        _ => refused(&IggyError::HistoryUnavailable),
    })
    .await
}

fn addresses_of(peer: &FakePeer) -> LinkAddresses {
    LinkAddresses {
        seeds: vec![peer.address],
        hosts: Vec::new(),
    }
}

fn shadow_of(peer: &FakePeer) -> Shadow {
    shadow_at(SharedLinkAddresses::new(
        addresses_of(peer),
        ResolverWake::default(),
    ))
}

/// A shadow whose link dials the addresses that the node's resolver
/// publishes in `addresses`.
fn shadow_at(addresses: SharedLinkAddresses) -> Shadow {
    let dial = LinkDial {
        tls: None,
        credentials: Credentials::UsernamePassword(
            "link".to_owned(),
            SecretString::from("secret".to_owned()),
        ),
        connect_timeout: Duration::from_secs(2),
        request_timeout: Duration::from_secs(2),
    };
    let link_status = SharedLinkStatus::configured();
    let entry = PeerLinkEntry {
        origin: ORIGIN.to_owned(),
        dial: Some(dial),
        addresses,
        status: link_status.clone(),
        store_status: None,
        accepted_successor: None,
    };
    Shadow {
        links: Rc::new(PeerLinks::new(vec![entry], ShardMetrics::for_shard())),
        link_status,
        metrics: ShardMetrics::for_shard(),
        partition: LinkedShadowPartition {
            namespace: IggyNamespace::new(1, 1, 0),
            created_revision: 3,
            source: LinkedShadowSource {
                origin: ORIGIN.to_owned(),
                cluster_uid: CLUSTER,
                stream_id: 1,
                topic_id: 1,
                incarnation: INCARNATION,
                tiers: false,
            },
        },
        next: Cell::new(0),
        committed: Cell::new(0),
        generation: Cell::new(LinkGeneration {
            revision: 3,
            view: 1,
        }),
        handed: RefCell::new(Vec::new()),
        held_outcomes: RefCell::new(None),
    }
}

fn label_of(partition: &LinkedShadowPartition) -> LinkedPartitionLabel {
    LinkedPartitionLabel {
        origin: ORIGIN.to_owned(),
        stream_id: 1,
        topic_id: 1,
        partition_id: u32::try_from(partition.namespace.partition_id()).unwrap(),
    }
}

/// Pull `shadow` with one read of a partition at a time until the pull
/// stops, and return the partitions it fenced.
async fn pull_until_stopped(shadow: &Rc<Shadow>) -> HashSet<FencedKey> {
    let mut settings = LinkPullSettings::new("dc-b".to_owned());
    settings.reads_in_flight = 1;
    settings.min_backoff = MIN_BACKOFF;
    settings.max_backoff = MIN_BACKOFF * 4;
    let fenced = Rc::new(RefCell::new(HashSet::new()));
    let pull = TopicPull::new(
        Rc::clone(shadow),
        TopicKey::of(&shadow.partition),
        Rc::new(TopicMembers::new(vec![shadow.partition.clone()])),
        Rc::new(settings),
        Rc::clone(&fenced),
    );
    let (_signal, token) = Shutdown::new();
    compio::time::timeout(PULL_LIMIT, pull.run(token))
        .await
        .unwrap();
    fenced.take()
}

fn offsets(reads: &Reads) -> Vec<u64> {
    reads.borrow().iter().map(|(from, _)| *from).collect()
}

#[compio::test]
async fn given_a_read_past_a_hole_when_the_origin_fences_it_after_the_shadow_moved_should_fence_the_partition_and_read_no_more()
 {
    let (peer, reads) = origin_with_a_hole(refused(&IggyError::HistoryUnavailable)).await;
    let shadow = Rc::new(shadow_of(&peer));

    let fenced = pull_until_stopped(&shadow).await;

    assert_eq!(shadow.next.get(), 2, "the batch before the hole");
    assert_eq!(
        offsets(&reads),
        [0, 12],
        "no read goes out after the origin fenced one"
    );
    assert!(fenced.contains(&FencedKey::of(&shadow.partition)));
    assert_eq!(
        shadow
            .metrics
            .geo_link_pull_state_value(&label_of(&shadow.partition)),
        Some(PullState::Fenced)
    );
}

#[compio::test]
async fn given_a_read_past_a_hole_when_the_origin_refuses_it_for_now_after_the_shadow_moved_should_read_again_after_the_backoff()
 {
    let (peer, reads) = origin_with_a_hole(refused(&IggyError::LifecycleBusy)).await;
    let shadow = Rc::new(shadow_of(&peer));

    let _: HashSet<FencedKey> = pull_until_stopped(&shadow).await;

    assert_eq!(offsets(&reads), [0, 12, 2]);
    let reads = reads.borrow();
    let gap = reads[2].1.duration_since(reads[1].1);
    assert!(
        gap >= MIN_BACKOFF,
        "the read after the refusal went out {gap:?} after it"
    );
}

#[compio::test]
async fn given_a_held_piece_when_the_resolver_moves_the_link_to_another_node_should_read_again_from_the_shadows_next_offset()
 {
    // A node of the same cluster and incarnation whose log has other batches
    // than the one the old node cut. The batch headers name the node.
    let (new_node, new_reads) = origin(|from| match from {
        0 => {
            let mut records = record(NEW_NODE, 0, 0, 1);
            records.extend_from_slice(&record(NEW_NODE, 1, 0, 2));
            section(STATUS_OK, 2, 3, &records)
        }
        1 => section(STATUS_OK, 2, 3, &record(NEW_NODE, 1, 0, 2)),
        _ => refused(&IggyError::HistoryUnavailable),
    })
    .await;
    let addresses = SharedLinkAddresses::new(LinkAddresses::default(), ResolverWake::default());
    let resolver = addresses.clone();
    let moved_to = addresses_of(&new_node);
    let (old_node, old_reads) = origin(move |from| match from {
        // The read stops at its limit inside the batch 0..2, and the
        // resolver moves the link before the rest is read.
        0 => {
            assert!(resolver.publish(moved_to.clone()));
            section(STATUS_OK, 2, 1, &record(OLD_NODE, 0, 0, 1))
        }
        _ => refused(&IggyError::HistoryUnavailable),
    })
    .await;
    assert!(addresses.publish(addresses_of(&old_node)));
    let shadow = Rc::new(shadow_at(addresses));

    let fenced = pull_until_stopped(&shadow).await;

    assert_eq!(offsets(&old_reads), [0]);
    assert_eq!(
        *shadow.handed.borrow(),
        [(0, 1, NEW_NODE), (1, 3, NEW_NODE)],
        "the shadow takes only the batches of the node it reads now"
    );
    assert_eq!(offsets(&new_reads), [1, 0, 3]);
    assert!(fenced.contains(&FencedKey::of(&shadow.partition)));
}

/// The generation that the stores of the position of a replica name while
/// it leads its log. The revision is one that a recovery gives, in
/// microseconds, past the 32 bits that the owner generation holds of it.
const VIEW_GENERATION: LinkGeneration = LinkGeneration {
    revision: 1_766_900_000_000_000,
    view: 4,
};

/// The first store of the position that a replica leading its log in
/// [`VIEW_GENERATION`] sends to an origin that signs it in at `protocol`.
async fn first_position_store(protocol: u32) -> Request {
    let stored = Rc::new(Cell::new(false));
    let answered = Rc::clone(&stored);
    let peer = FakePeer::start(move |request: &Request| match request.code {
        GET_CLUSTER_IDENTITY_CODE => Some(Answer::Payload(identity())),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route()),
        // The reads wait at the origin, so only the position moves.
        FETCH_MESSAGES_CODE => Some(Answer::Silent),
        _ if request.header.operation == Operation::Register => {
            Some(Answer::Payload(signed_in_at(protocol)))
        }
        _ if request.header.operation == Operation::StoreConsumerOffset => {
            answered.set(true);
            Some(Answer::Payload(Vec::new()))
        }
        _ => None,
    })
    .await;
    let shadow = Rc::new(shadow_of(&peer));
    shadow.next.set(15);
    shadow.committed.set(15);
    shadow.generation.set(VIEW_GENERATION);
    let mut settings = LinkPullSettings::new("dc-b".to_owned());
    settings.tick = Duration::from_millis(10);
    let pull = TopicPull::new(
        Rc::clone(&shadow),
        TopicKey::of(&shadow.partition),
        Rc::new(TopicMembers::new(vec![shadow.partition.clone()])),
        Rc::new(settings),
        Rc::new(RefCell::new(HashSet::new())),
    );
    let (_signal, token) = Shutdown::new();
    let running = pull.run(token);
    let waited = async {
        while !stored.get() {
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    futures::pin_mut!(running);
    let stored_first = compio::time::timeout(
        PULL_LIMIT,
        futures::future::select(running, Box::pin(waited)),
    )
    .await
    .is_ok_and(|first| matches!(first, futures::future::Either::Right(_)));
    assert!(stored_first, "the pull stored no position");

    let store_requests = peer.with_operation(Operation::StoreConsumerOffset);
    assert_eq!(store_requests.len(), 1);
    store_requests[0].clone()
}

/// A sign-in reply of an origin whose newest protocol is `protocol`.
fn signed_in_at(protocol: u32) -> Vec<u8> {
    LoginRegisterResponse {
        user_id: TEST_USER,
        session: 100,
        server_protocol_version: protocol,
        server_version: WireName::new("origin").unwrap(),
    }
    .to_bytes()
    .to_vec()
}

#[compio::test]
async fn given_a_leading_replica_when_it_stores_its_position_should_name_the_generation_of_its_view()
 {
    let store = first_position_store(LINK_GENERATION_PROTOCOL).await;

    assert_eq!(
        store.header.owner_generation,
        VIEW_GENERATION.owner_generation(),
        "the store names no generation, so the origin cannot tell it from a late one"
    );
    let (request, consumed) = StoreLinkOffsetRequest::decode(&store.payload).unwrap();
    assert_eq!(consumed, store.payload.len());
    assert_eq!(
        request.created_revision, VIEW_GENERATION.revision,
        "the owner generation holds 32 bits of the revision, so a replacement shadow with a \
         lower view would look older"
    );
}

#[compio::test]
async fn given_an_origin_on_protocol_0_12_7_when_a_leading_replica_stores_its_position_should_name_no_generation()
 {
    let store = first_position_store(pack_protocol_version(0, 12, 7)).await;

    assert_eq!(
        store.header.owner_generation, 0,
        "an origin on 0.12.7 refuses an external group store that names a generation"
    );
    let (_, consumed) = StoreConsumerOffsetRequest::decode(&store.payload).unwrap();
    assert_eq!(
        consumed,
        store.payload.len(),
        "an origin on 0.12.7 gets the store without the revision"
    );
}

#[compio::test]
async fn given_an_origin_that_refuses_the_generation_when_storing_the_position_should_store_it_less_often()
 {
    let refused = refused_stores(IggyError::ConsumerGroupPartitionNotOwned(0, 0)).await;

    refused.assert_backed_off();
}

#[compio::test]
async fn given_an_origin_at_its_offset_limit_when_storing_the_position_should_store_it_less_often_and_count_the_refusals()
 {
    let refused = refused_stores(IggyError::TooManyConsumerOffsets).await;

    refused.assert_backed_off();
    assert_eq!(
        refused
            .shadow
            .metrics
            .geo_link_refused_position_stores_value(&label_of(&refused.shadow.partition)),
        REFUSED_STORES as u64,
        "every refused store counts"
    );
}

#[compio::test]
async fn given_an_origin_that_denies_the_store_of_the_position_when_storing_it_should_store_it_less_often_and_keep_the_link_connected()
 {
    let refused = refused_stores(IggyError::Unauthorized).await;

    refused.assert_backed_off();
    assert_eq!(
        refused.shadow.link_status.get().state,
        LinkState::Connected,
        "the pulls go on, so the link is not refused"
    );
}

#[compio::test]
async fn given_an_origin_that_refuses_to_create_the_link_group_when_storing_the_position_should_store_it_less_often_and_count_the_refusals()
 {
    let refused = refused_group_creations(IggyError::Unauthorized).await;

    refused.assert_backed_off();
    let label = label_of(&refused.shadow.partition);
    assert!(
        refused
            .shadow
            .metrics
            .geo_link_refused_position_stores_value(&label)
            >= (REFUSED_STORES - 1) as u64,
        "every store that waited for a refused group counts"
    );
    assert_eq!(
        refused.shadow.link_status.get().state,
        LinkState::Connected,
        "the pulls go on, so the link is not refused"
    );
}

#[compio::test]
async fn given_an_origin_whose_topic_is_another_incarnation_when_creating_the_link_group_should_store_the_position_less_often_and_count_the_refusals()
 {
    let refused = refused_group_creations(IggyError::HistoryUnavailable).await;

    refused.assert_backed_off();
    assert!(
        refused
            .shadow
            .metrics
            .geo_link_refused_position_stores_value(&label_of(&refused.shadow.partition))
            >= (REFUSED_STORES - 1) as u64,
        "every store that waited for a refused group counts"
    );
}

#[compio::test]
async fn given_a_topic_replaced_before_the_link_group_is_created_when_storing_the_position_should_create_no_group_on_the_new_topic()
 {
    let (name, groups) = link_group_after_missing_store(true).await;

    assert_eq!(name, "unrelated", "the scripted origin replaced the topic");
    assert!(
        !groups.contains(&link_group_name("dc-b")),
        "the origin created the link group on a topic that only got the number of the followed \
         one: {groups:?}"
    );
}

#[compio::test]
async fn given_the_followed_topic_when_the_store_finds_the_link_group_missing_should_create_it_there()
 {
    let (name, groups) = link_group_after_missing_store(false).await;

    assert_eq!(name, "linked");
    assert_eq!(groups, [link_group_name("dc-b")]);
}

/// Pull the linked topic of an [`OriginCatalog`] whose origin answers the
/// first store of the position that the link group is missing, after it
/// replaced the topic when `replace`, until the link asked it to create the
/// group. Returns the name and the group names of the topic of that id.
async fn link_group_after_missing_store(replace: bool) -> (String, Vec<String>) {
    let catalog = Rc::new(OriginCatalog::with_linked_topic());
    let incarnation = catalog.linked_incarnation();
    let answered = Rc::new(Cell::new(false));
    let peer = {
        let catalog = Rc::clone(&catalog);
        let answered = Rc::clone(&answered);
        FakePeer::start(move |request: &Request| match request.code {
            GET_CLUSTER_IDENTITY_CODE => Some(Answer::Payload(identity())),
            GET_PARTITION_EPOCH_ROUTE_CODE => Some(route()),
            FETCH_MESSAGES_CODE => Some(Answer::Silent),
            _ if request.header.operation == Operation::StoreConsumerOffset => {
                if replace {
                    catalog.replace_linked_topic();
                }
                Some(Answer::Status(IggyError::ConsumerGroupNameNotFound(
                    link_group_name("dc-b"),
                    Identifier::numeric(LINKED_TOPIC).unwrap(),
                )))
            }
            _ if request.header.operation == Operation::CreateConsumerGroup => {
                let answer = catalog.apply(Operation::CreateConsumerGroup, &request.payload);
                answered.set(true);
                Some(answer)
            }
            _ => None,
        })
        .await
    };
    let mut shadow = shadow_of(&peer);
    shadow.partition.source.incarnation = incarnation;
    shadow.next.set(15);
    shadow.committed.set(15);
    let shadow = Rc::new(shadow);
    let mut settings = LinkPullSettings::new("dc-b".to_owned());
    settings.tick = Duration::from_millis(10);
    let pull = TopicPull::new(
        Rc::clone(&shadow),
        TopicKey::of(&shadow.partition),
        Rc::new(TopicMembers::new(vec![shadow.partition.clone()])),
        Rc::new(settings),
        Rc::new(RefCell::new(HashSet::new())),
    );
    let (_signal, token) = Shutdown::new();
    let running = pull.run(token);
    let waited = async {
        while !answered.get() {
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    futures::pin_mut!(running);
    let asked = compio::time::timeout(
        PULL_LIMIT,
        futures::future::select(running, Box::pin(waited)),
    )
    .await
    .is_ok_and(|first| matches!(first, futures::future::Either::Right(_)));
    assert!(asked, "the link never asked the origin to create its group");
    catalog.linked_topic_groups()
}

/// The ids of the stream and the topic that the shadow of [`shadow_of`]
/// pulls on the origin.
const LINKED_STREAM: u32 = 1;
const LINKED_TOPIC: u32 = 1;

/// The catalog of the origin, which applies each request as the origin's
/// replicas apply the committed op.
struct OriginCatalog {
    streams: Streams,
    op: Cell<u64>,
    replaced: Cell<bool>,
}

impl OriginCatalog {
    /// A catalog whose stream [`LINKED_STREAM`] holds the `geo_link` topic
    /// [`LINKED_TOPIC`] beside a normal one.
    fn with_linked_topic() -> Self {
        let catalog = Self {
            streams: StreamsInner::new().into(),
            op: Cell::new(0),
            replaced: Cell::new(false),
        };
        for name in ["other", "orders"] {
            let _: u64 = catalog.commit(
                Operation::CreateStream,
                &CreateStreamRequest {
                    name: WireName::new(name).unwrap(),
                    options: WireOptions::empty(),
                },
            );
        }
        let geo_link = TopicCreateOptions {
            topic_type: Some(TopicType::Geo),
            geo_mode: Some(GeoMode::GeoLink),
            ..TopicCreateOptions::default()
        };
        catalog.create_topic("first", WireOptions::empty());
        catalog.create_topic("linked", geo_link.to_wire().unwrap());
        catalog
    }

    /// The revision that every partition of the linked topic carries.
    fn linked_incarnation(&self) -> u64 {
        self.streams.read(|inner| {
            inner.items[LINKED_STREAM as usize].topics[LINKED_TOPIC as usize].partitions[0]
                .created_revision
        })
    }

    /// Delete the linked topic, then create a normal topic that takes its
    /// number. Only the first call replaces it.
    fn replace_linked_topic(&self) {
        if self.replaced.replace(true) {
            return;
        }
        let deleted = self.commit(
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(LINKED_STREAM),
                topic_id: WireIdentifier::numeric(LINKED_TOPIC),
            },
        );
        let completion = LifecycleCompletion {
            topic_id: LINKED_TOPIC,
            partition_id: 0,
            partition_op: 1,
        };
        let _: u64 = self.commit(
            Operation::CompleteLifecycle,
            &CompleteLifecycleRequest::new(deleted, LINKED_STREAM, vec![completion]).unwrap(),
        );
        self.create_topic("unrelated", WireOptions::empty());
    }

    /// The name and the group names of the topic [`LINKED_TOPIC`].
    fn linked_topic_groups(&self) -> (String, Vec<String>) {
        self.streams.read(|inner| {
            let topic = &inner.items[LINKED_STREAM as usize].topics[LINKED_TOPIC as usize];
            let groups = topic
                .consumer_groups
                .values()
                .map(|group| group.name.to_string())
                .collect();
            (topic.name.to_string(), groups)
        })
    }

    fn create_topic(&self, name: &str, options: WireOptions) {
        let _: u64 = self.commit(
            Operation::CreateTopicWithAssignments,
            &CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(LINKED_STREAM),
                    partitions_count: 1,
                    name: WireName::new(name).unwrap(),
                    options,
                },
                derived_options: WireOptions::empty(),
                partitions: vec![CreatedPartitionAssignment {
                    partition_id: 0,
                    consensus_group_id: 100 + self.op.get(),
                    initial_view: 0,
                    members: Vec::new(),
                }],
                initial_segments_count: 1,
            },
        );
    }

    /// Apply `request` as the op after the last one, which must commit, and
    /// return its op.
    fn commit(&self, operation: Operation, request: &impl WireEncode) -> u64 {
        let answer = self.apply(operation, &request.to_bytes());
        assert!(
            matches!(answer, Answer::Committed(..)),
            "{operation:?} did not commit"
        );
        self.op.get()
    }

    /// Apply the body `body` of `operation` as the op after the last one,
    /// and answer as the origin answers its client.
    fn apply(&self, operation: Operation, body: &[u8]) -> Answer {
        let op = self.op.get() + 1;
        self.op.set(op);
        let size = HEADER_SIZE + body.len();
        let mut prepare = Message::<PrepareHeader>::new(size).transmute_header(
            |_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.operation = operation;
                header.op = op;
                header.timestamp = 100;
                header.size = u32::try_from(size).unwrap();
            },
        );
        prepare.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
        let Ok(Either::Left(reply)) = State::apply(&self.streams, prepare) else {
            panic!("the catalog did not apply {operation:?}");
        };
        if reply.code == 0 {
            Answer::Committed(op, Vec::new())
        } else {
            Answer::Rejected(IggyError::from_code(reply.code))
        }
    }
}

#[compio::test]
async fn given_an_origin_on_the_link_generation_protocol_when_the_link_creates_its_group_should_name_the_topic_revision()
 {
    let body = link_group_body(LINK_GENERATION_PROTOCOL).await;

    let (request, consumed) = CreateLinkGroupRequest::decode(&body).unwrap();
    assert_eq!(consumed, body.len());
    assert_eq!(request.group.name.as_str(), link_group_name("dc-b"));
    assert_eq!(request.created_revision, INCARNATION);
}

#[compio::test]
async fn given_an_origin_on_protocol_0_12_7_when_the_link_creates_its_group_should_name_no_topic_revision()
 {
    let body = link_group_body(pack_protocol_version(0, 12, 7)).await;

    let (request, consumed) = CreateConsumerGroupRequest::decode(&body).unwrap();
    assert_eq!(
        consumed,
        body.len(),
        "a node on 0.12.7 commits a revision unchecked, and the origin checks it when it \
         replays the op after an upgrade"
    );
    assert_eq!(request.name.as_str(), link_group_name("dc-b"));
}

/// The body of the `CreateConsumerGroup` that the link sends to an origin
/// that signs it in at `protocol` and lacks the link group.
async fn link_group_body(protocol: u32) -> Vec<u8> {
    let peer = FakePeer::start(move |request: &Request| match request.code {
        GET_CLUSTER_IDENTITY_CODE => Some(Answer::Payload(identity())),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route()),
        FETCH_MESSAGES_CODE => Some(Answer::Silent),
        _ if request.header.operation == Operation::Register => {
            Some(Answer::Payload(signed_in_at(protocol)))
        }
        _ if request.header.operation == Operation::StoreConsumerOffset => {
            Some(Answer::Status(IggyError::ConsumerGroupNameNotFound(
                link_group_name("dc-b"),
                Identifier::numeric(LINKED_TOPIC).unwrap(),
            )))
        }
        _ if request.header.operation == Operation::CreateConsumerGroup => {
            Some(Answer::Committed(1, Vec::new()))
        }
        _ => None,
    })
    .await;
    let shadow = Rc::new(shadow_of(&peer));
    shadow.next.set(15);
    shadow.committed.set(15);
    let asked = pull_while(&shadow, async {
        while peer
            .with_operation(Operation::CreateConsumerGroup)
            .is_empty()
        {
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;
    assert!(asked, "the link never asked the origin to create its group");
    peer.with_operation(Operation::CreateConsumerGroup)[0]
        .payload
        .clone()
}

#[compio::test]
async fn given_an_origin_that_ends_the_session_on_a_store_when_storing_the_position_should_not_count_a_refusal()
 {
    let reset = refused_stores(IggyError::InvalidSession(100)).await;

    assert_eq!(
        reset
            .shadow
            .metrics
            .geo_link_refused_position_stores_value(&label_of(&reset.shadow.partition)),
        0,
        "the link stores again in a new session"
    );
}

/// The stores of the position that [`refused_stores`] waits for.
const REFUSED_STORES: usize = 4;
const REFUSED_POSITION_INTERVAL: Duration = Duration::from_millis(100);

/// What a pull did while the origin answered each store of its position
/// with an error.
struct RefusedStores {
    shadow: Rc<Shadow>,
    store_times: Vec<Instant>,
}

impl RefusedStores {
    fn assert_backed_off(&self) {
        let gap = self.store_times[REFUSED_STORES - 1]
            .duration_since(self.store_times[REFUSED_STORES - 2]);
        assert!(
            gap >= REFUSED_POSITION_INTERVAL * 3,
            "the third retry of a refused store went out {gap:?} after the second"
        );
    }
}

/// Pull a shadow whose origin answers every store of the position with
/// `refusal`, until it stored [`REFUSED_STORES`] times.
async fn refused_stores(refusal: IggyError) -> RefusedStores {
    pull_against_refusals(refusal, IggyError::InvalidCommand).await
}

/// Pull a shadow whose origin lacks the link group and answers every
/// creation of it with `refusal`, until it stored [`REFUSED_STORES`] times.
async fn refused_group_creations(refusal: IggyError) -> RefusedStores {
    let missing = IggyError::ConsumerGroupNameNotFound(
        "__link_dc-b".to_owned(),
        Identifier::numeric(1).unwrap(),
    );
    pull_against_refusals(missing, refusal).await
}

async fn pull_against_refusals(
    store_refusal: IggyError,
    group_refusal: IggyError,
) -> RefusedStores {
    let store_times = Rc::new(RefCell::new(Vec::new()));
    let refused = Rc::clone(&store_times);
    let peer = FakePeer::start(move |request: &Request| match request.code {
        GET_CLUSTER_IDENTITY_CODE => Some(Answer::Payload(identity())),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route()),
        FETCH_MESSAGES_CODE => Some(Answer::Silent),
        _ if request.header.operation == Operation::StoreConsumerOffset => {
            refused.borrow_mut().push(Instant::now());
            Some(Answer::Status(store_refusal.clone()))
        }
        _ if request.header.operation == Operation::CreateConsumerGroup => {
            Some(Answer::Status(group_refusal.clone()))
        }
        _ => None,
    })
    .await;
    let shadow = Rc::new(shadow_of(&peer));
    shadow.next.set(15);
    shadow.committed.set(15);
    shadow.generation.set(VIEW_GENERATION);
    let mut settings = LinkPullSettings::new("dc-b".to_owned());
    settings.tick = Duration::from_millis(10);
    settings.position_interval = REFUSED_POSITION_INTERVAL;
    let pull = TopicPull::new(
        Rc::clone(&shadow),
        TopicKey::of(&shadow.partition),
        Rc::new(TopicMembers::new(vec![shadow.partition.clone()])),
        Rc::new(settings),
        Rc::new(RefCell::new(HashSet::new())),
    );
    let (_signal, token) = Shutdown::new();
    let running = pull.run(token);
    let waited = async {
        while store_times.borrow().len() < REFUSED_STORES {
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    futures::pin_mut!(running);
    let stored_often = compio::time::timeout(
        PULL_LIMIT,
        futures::future::select(running, Box::pin(waited)),
    )
    .await
    .is_ok_and(|first| matches!(first, futures::future::Either::Right(_)));
    assert!(
        stored_often,
        "the pull stored the position {REFUSED_STORES} times"
    );
    let store_times = store_times.borrow()[..REFUSED_STORES].to_vec();
    RefusedStores {
        shadow,
        store_times,
    }
}

#[compio::test]
async fn given_a_partition_added_again_while_its_handover_is_out_when_the_old_handover_ends_should_leave_the_new_one_handing_over()
 {
    let (peer, _) = origin(|from| section(STATUS_OK, 99, from + 2, &record(0, from, 0, 2))).await;
    let shadow = Rc::new(shadow_of(&peer));
    *shadow.held_outcomes.borrow_mut() = Some(Vec::new());
    let members = Rc::new(TopicMembers::new(vec![shadow.partition.clone()]));
    let mut settings = LinkPullSettings::new("dc-b".to_owned());
    settings.tick = Duration::from_millis(10);
    settings.reads_in_flight = 1;
    let pull = TopicPull::new(
        Rc::clone(&shadow),
        TopicKey::of(&shadow.partition),
        Rc::clone(&members),
        Rc::new(settings),
        Rc::new(RefCell::new(HashSet::new())),
    );
    let (_signal, token) = Shutdown::new();
    let running = pull.run(token);
    let handed_at_least = |count: usize| {
        let shadow = Rc::clone(&shadow);
        async move {
            while shadow.handed.borrow().len() < count {
                compio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    };
    let steps = async {
        handed_at_least(1).await;
        // A scan that takes the partition as recreated drops its entry and
        // adds a new one, while the first handover is still out.
        let recreated = LinkedShadowPartition {
            created_revision: shadow.partition.created_revision + 1,
            ..shadow.partition.clone()
        };
        members.set(vec![recreated]);
        handed_at_least(2).await;
        let first = shadow
            .held_outcomes
            .borrow_mut()
            .as_mut()
            .unwrap()
            .remove(0);
        let _: Option<()> = first
            .send(HandoverOutcome {
                proposed: Vec::new(),
                stop: None,
            })
            .ok();
        compio::time::sleep(HANDOVER_SETTLES).await;
    };
    futures::pin_mut!(running);
    let stepped = compio::time::timeout(
        PULL_LIMIT,
        futures::future::select(running, Box::pin(steps)),
    )
    .await
    .is_ok_and(|first| matches!(first, futures::future::Either::Right(_)));
    assert!(stepped, "the pull handed over twice");

    let handed: Vec<(u64, u64)> = shadow
        .handed
        .borrow()
        .iter()
        .map(|&(first, end, _)| (first, end))
        .collect();
    assert_eq!(
        handed,
        [(0, 2), (2, 4)],
        "the new entry handed over again while its own handover was out"
    );
}

/// Long enough for a pull to read and hand over again after a handover
/// ended.
const HANDOVER_SETTLES: Duration = Duration::from_millis(200);

#[compio::test]
async fn given_a_partition_added_again_while_its_pause_runs_when_the_old_pause_ends_should_keep_the_new_one_paused()
 {
    // Each read finds the origin's log below the shadow's end, so the
    // partition pauses after it.
    let (peer, reads) = origin(|_| section(STATUS_OK, 49, 100, &[])).await;
    let shadow = Rc::new(shadow_of(&peer));
    shadow.next.set(100);
    shadow.committed.set(100);
    let members = Rc::new(TopicMembers::new(vec![shadow.partition.clone()]));
    let mut settings = LinkPullSettings::new("dc-b".to_owned());
    settings.tick = Duration::from_millis(10);
    settings.reads_in_flight = 1;
    settings.lost_tail_pause = LOST_TAIL_PAUSE;
    let pull = TopicPull::new(
        Rc::clone(&shadow),
        TopicKey::of(&shadow.partition),
        Rc::clone(&members),
        Rc::new(settings),
        Rc::new(RefCell::new(HashSet::new())),
    );
    let (_signal, token) = Shutdown::new();
    let running = pull.run(token);
    let read_at_least = |count: usize| {
        let reads = Rc::clone(&reads);
        async move {
            while reads.borrow().len() < count {
                compio::time::sleep(Duration::from_millis(5)).await;
            }
        }
    };
    let steps = async {
        read_at_least(1).await;
        compio::time::sleep(LOST_TAIL_PAUSE / 3).await;
        members.set(vec![LinkedShadowPartition {
            created_revision: shadow.partition.created_revision + 1,
            ..shadow.partition.clone()
        }]);
        read_at_least(3).await;
    };
    futures::pin_mut!(running);
    let stepped = compio::time::timeout(
        PULL_LIMIT,
        futures::future::select(running, Box::pin(steps)),
    )
    .await
    .is_ok_and(|first| matches!(first, futures::future::Either::Right(_)));
    assert!(stepped, "the new entry read twice");

    let reads = reads.borrow();
    let paused = reads[2].1.duration_since(reads[1].1);
    assert!(
        paused >= LOST_TAIL_PAUSE,
        "the new entry read again {paused:?} after its first read, when the pause of the old \
         entry ended"
    );
}

/// The pause after a read that finds the origin's log below the shadow's.
const LOST_TAIL_PAUSE: Duration = Duration::from_millis(450);

/// An origin whose partition 0 holds no message and reports its current
/// offset as 0, as one restored empty does and as one does whose only
/// message, offset 0, retention removed. It names `end` as where the log
/// ends, and refuses to name it as a server older than `GetPartitionEnd`
/// does when `end` is `None`.
async fn origin_without_messages(end: Option<u64>) -> FakePeer {
    FakePeer::start(move |request: &Request| match request.code {
        GET_CLUSTER_IDENTITY_CODE => Some(Answer::Payload(identity())),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route()),
        FETCH_MESSAGES_CODE => Some(nothing_read()),
        POLL_MESSAGES_CODE => Some(nothing_polled()),
        GET_PARTITION_END_CODE => end.map(end_at),
        _ => None,
    })
    .await
}

/// An origin whose partition 0 holds no message and ends at 3, as one does
/// whose retention removed the offsets 0 to 2. It does not answer the first
/// `GetPartitionEnd` in time, and names 3 after that. Once it was asked
/// twice, a message arrives at offset 3, and every later read returns it.
async fn origin_that_names_its_end_late() -> FakePeer {
    let asked = Cell::new(0_usize);
    FakePeer::start(move |request: &Request| match request.code {
        GET_CLUSTER_IDENTITY_CODE => Some(Answer::Payload(identity())),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route()),
        FETCH_MESSAGES_CODE if asked.get() < 2 => Some(nothing_read()),
        FETCH_MESSAGES_CODE => Some(section(STATUS_OK, 3, 4, &record(0, 3, 0, 1))),
        POLL_MESSAGES_CODE => Some(nothing_polled()),
        GET_PARTITION_END_CODE => {
            asked.set(asked.get() + 1);
            Some(if asked.get() == 1 {
                Answer::Silent
            } else {
                end_at(3)
            })
        }
        _ => None,
    })
    .await
}

/// A read that waited and brought nothing names no section.
fn nothing_read() -> Answer {
    Answer::Raw(
        FetchMessagesResponse {
            sections: Vec::new(),
        }
        .to_bytes()
        .unwrap()
        .to_vec(),
    )
}

/// A poll of a partition that holds no message.
fn nothing_polled() -> Answer {
    Answer::Payload(
        PollMessagesResponseHeader {
            partition_id: 0,
            current_offset: 0,
            messages_count: 0,
            context: incarnation_context(),
        }
        .to_le_bytes()
        .to_vec(),
    )
}

/// A `GetPartitionEnd` answer that names `end`.
fn end_at(end: u64) -> Answer {
    Answer::Payload(
        PartitionEndResponse {
            partition_id: 0,
            end,
            context: incarnation_context(),
        }
        .to_bytes()
        .to_vec(),
    )
}

fn incarnation_context() -> PartitionContext {
    PartitionContext {
        incarnation: INCARNATION,
        ..PartitionContext::default()
    }
}

/// A shadow that holds offset 0 only, linked to `origin`.
fn shadow_with_offset_0(origin: &FakePeer) -> Rc<Shadow> {
    let shadow = shadow_of(origin);
    shadow.next.set(1);
    shadow.committed.set(1);
    Rc::new(shadow)
}

/// Pull `shadow` until it asked `origin` twice where the log ends, and
/// return whether its partition showed a lost tail meanwhile.
async fn pull_until_asked_twice_for_the_end(shadow: &Rc<Shadow>, origin: &FakePeer) -> bool {
    let label = label_of(&shadow.partition);
    let lost = Cell::new(false);
    let asked = async {
        while origin.with_code(GET_PARTITION_END_CODE).len() < 2 {
            lost.set(
                lost.get()
                    || shadow.metrics.geo_link_pull_state_value(&label)
                        == Some(PullState::OriginLostTail),
            );
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    assert!(
        pull_while(shadow, asked).await,
        "the shadow asked the origin where its log ends twice"
    );
    lost.get()
        || shadow.metrics.geo_link_pull_state_value(&label) == Some(PullState::OriginLostTail)
}

/// Pull `shadow` until its partition shows `state` or [`PULL_LIMIT`]
/// passes, and return whether it showed it.
async fn pull_until_state(shadow: &Rc<Shadow>, state: PullState) -> bool {
    let label = label_of(&shadow.partition);
    pull_while(shadow, async {
        while shadow.metrics.geo_link_pull_state_value(&label) != Some(state) {
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
}

/// Pull `shadow` until `until` ends or [`PULL_LIMIT`] passes, and return
/// whether `until` ended.
async fn pull_while(shadow: &Rc<Shadow>, until: impl Future<Output = ()>) -> bool {
    let mut settings = LinkPullSettings::new("dc-b".to_owned());
    settings.tick = Duration::from_millis(10);
    settings.reads_in_flight = 1;
    settings.min_backoff = MIN_BACKOFF;
    let pull = TopicPull::new(
        Rc::clone(shadow),
        TopicKey::of(&shadow.partition),
        Rc::new(TopicMembers::new(vec![shadow.partition.clone()])),
        Rc::new(settings),
        Rc::new(RefCell::new(HashSet::new())),
    );
    let (_signal, token) = Shutdown::new();
    let running = pull.run(token);
    futures::pin_mut!(running);
    compio::time::timeout(
        PULL_LIMIT,
        futures::future::select(running, Box::pin(until)),
    )
    .await
    .is_ok_and(|first| matches!(first, futures::future::Either::Right(_)))
}

#[compio::test]
async fn given_a_shadow_that_holds_only_offset_0_when_the_origin_comes_back_empty_should_report_the_lost_tail()
 {
    let peer = origin_without_messages(Some(0)).await;
    let shadow = shadow_with_offset_0(&peer);

    assert!(
        pull_until_state(&shadow, PullState::OriginLostTail).await,
        "an origin that holds nothing lost the offset 0 that the shadow holds"
    );
}

#[compio::test]
async fn given_a_shadow_that_holds_only_offset_0_when_the_origin_removed_it_should_keep_pulling() {
    for end in [Some(1), None] {
        let peer = origin_without_messages(end).await;
        let shadow = shadow_with_offset_0(&peer);

        assert!(
            !pull_until_asked_twice_for_the_end(&shadow, &peer).await,
            "the shadow reported a lost tail of an origin that ends at {end:?}"
        );
    }
}

#[compio::test]
async fn given_an_empty_shadow_when_the_origin_does_not_name_its_end_in_time_should_start_at_its_first_offset()
 {
    let peer = origin_that_names_its_end_late().await;
    let shadow = Rc::new(shadow_of(&peer));

    let handed = pull_while(&shadow, async {
        while shadow.handed.borrow().is_empty() {
            compio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await;

    assert!(handed, "the shadow handed over the message at offset 3");
    assert_eq!(*shadow.handed.borrow(), vec![(3, 4, 0)]);
    assert_eq!(
        shadow
            .metrics
            .geo_link_skipped_value(&label_of(&shadow.partition)),
        0,
        "the origin removed the offsets 0 to 2 before the shadow started, so they are no skip"
    );
}
