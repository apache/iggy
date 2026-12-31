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

use crate::testing::{Answer, FakePeer, Request, TEST_PARTITION, TEST_USER, batch_record, roster};
use crate::{
    BatchAssembler, FetchRequest, FetchStart, FetchTarget, FetchedBatch, LinkError, PartitionKey,
    PartitionTarget, PeerLink, PeerLinkSettings, PeerTlsSettings, TargetGeneration,
};
use bytes::{BufMut, BytesMut};
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, CANCEL_DEFERRED_REQUEST_CODE, CREATE_STREAM_CODE, FETCH_MESSAGES_CODE,
    GET_CLUSTER_METADATA_CODE, GET_CONSUMER_OFFSET_CODE, GET_GEO_POSITIONS_CODE,
    GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE, GET_STREAMS_CODE, PING_CODE,
    STORE_CONSUMER_OFFSET_CODE,
};
use iggy_binary_protocol::consensus::{EvictionReason, HEADER_SIZE, Operation};
use iggy_binary_protocol::requests::messages::fetch_messages::FetchMessagesRequest;
use iggy_binary_protocol::requests::messages::get_partition_route::GetPartitionRouteRequest;
use iggy_binary_protocol::requests::system::bind_session::BindSessionRequest;
use iggy_binary_protocol::responses::messages::fetch_messages::{
    FetchMessagesResponse, FetchMessagesSection, FetchMessagesSectionHeader,
};
use iggy_binary_protocol::responses::messages::partition_route::{
    PartitionEpochRouteResponse, PartitionRouteResponse,
};
use iggy_binary_protocol::responses::system::get_cluster_metadata::{
    ClusterMetadataResponse, ClusterNodeResponse,
};
use iggy_binary_protocol::responses::users::login_register::LoginRegisterResponse;
use iggy_binary_protocol::version::{
    IGGY_PROTOCOL_VERSION, IGGY_PROTOCOL_VERSION_MIN, ROUTES_BY_EPOCH,
    SUPERVISED_MIGRATION_PROTOCOL,
};
use iggy_binary_protocol::{
    ClientVersionInfo, PartitionContext, WireConsumer, WireDecode, WireEncode, WireError,
    WireIdentifier, WireName,
};
use iggy_common::{Credentials, Identifier, IggyError};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use secrecy::SecretString;
use std::cell::{Cell, RefCell};
use std::io::Write;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

const INCARNATION: u64 = 5;

/// A payload the tests send and get back as it is.
#[derive(Debug, PartialEq, Eq)]
struct Text(Vec<u8>);

impl WireEncode for Text {
    fn encode(&self, buf: &mut BytesMut) {
        buf.put_slice(&self.0);
    }

    fn encoded_size(&self) -> usize {
        self.0.len()
    }
}

impl WireDecode for Text {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        Ok((Self(buf.to_vec()), buf.len()))
    }
}

fn text(value: &str) -> Text {
    Text(value.as_bytes().to_vec())
}

pub fn settings(addresses: Vec<SocketAddr>) -> PeerLinkSettings {
    let credentials =
        Credentials::UsernamePassword("iggy".to_string(), SecretString::from("secret"));
    let mut settings = PeerLinkSettings::new(addresses, credentials);
    settings.connect_timeout = Duration::from_secs(2);
    settings.request_timeout = Duration::from_millis(600);
    settings.keepalive_interval = Duration::from_millis(100);
    settings.reconnect_backoff = Duration::from_millis(300);
    settings.reconnect_backoff_max = Duration::from_millis(600);
    settings
}

fn link_to(peer: &FakePeer) -> PeerLink {
    PeerLink::new(settings(vec![peer.address])).unwrap()
}

fn echo_streams(request: &Request) -> Option<Answer> {
    (request.code == GET_STREAMS_CODE).then(|| Answer::Payload(b"streams".to_vec()))
}

fn route(view: u32, primary_replica: u8) -> Answer {
    epoch_route(0, view, primary_replica)
}

fn epoch_route(configuration_epoch: u64, view: u32, primary_replica: u8) -> Answer {
    Answer::Payload(
        PartitionEpochRouteResponse {
            incarnation: INCARNATION,
            metadata_op: 3,
            view,
            partitions_count: 2,
            primary_replica,
            configuration_epoch,
        }
        .to_bytes()
        .to_vec(),
    )
}

fn static_route(view: u32, primary_replica: u8) -> Answer {
    Answer::Payload(
        PartitionRouteResponse {
            incarnation: INCARNATION,
            metadata_op: 3,
            view,
            partitions_count: 2,
            primary_replica,
        }
        .to_bytes()
        .to_vec(),
    )
}

fn partition(partition_id: u32) -> PartitionKey {
    PartitionKey {
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(2),
        partition_id,
    }
}

fn fetch_of(targets: &[(u32, u64)]) -> FetchRequest {
    FetchRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(9)),
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(2),
        wait: Duration::from_millis(250),
        min_count: 1,
        count: 100,
        max_bytes: 1 << 20,
        auto_commit: false,
        metadata_op: 4,
        targets: targets
            .iter()
            .map(|(partition_id, offset)| FetchTarget {
                partition_id: *partition_id,
                start: FetchStart::Offset(*offset),
                max_bytes: 1 << 20,
                incarnation: None,
                owner_generation: 0,
            })
            .collect(),
    }
}

fn section(
    partition_id: u32,
    status: u32,
    current_offset: u64,
    next_offset: u64,
    records: &[u8],
) -> FetchMessagesSection<'_> {
    FetchMessagesSection {
        header: FetchMessagesSectionHeader {
            partition_id,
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
    }
}

fn fetch_reply(sections: Vec<FetchMessagesSection<'_>>) -> Answer {
    Answer::Raw(
        FetchMessagesResponse { sections }
            .to_bytes()
            .unwrap()
            .to_vec(),
    )
}

/// Two fetches of partition 0, whose batch at offset 2 holds three messages:
/// the first reply stops after one of them, the second brings the rest.
fn cut_batch_peer(request: &Request) -> Option<Answer> {
    match request.code {
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route(1, 0)),
        FETCH_MESSAGES_CODE => {
            let fetch = FetchMessagesRequest::decode_from(&request.payload).unwrap();
            if fetch.targets[0].strategy.value == 0 {
                let mut records = batch_record(TEST_PARTITION, 0, 0, &["a", "b"]);
                records.extend_from_slice(&batch_record(TEST_PARTITION, 2, 0, &["c"]));
                Some(fetch_reply(vec![
                    section(0, 0, 9, 3, &records),
                    section(1, IggyError::NotPrimary.as_code(), 0, 0, &[]),
                ]))
            } else {
                let records = batch_record(TEST_PARTITION, 2, 1, &["d", "e"]);
                Some(fetch_reply(vec![section(0, 0, 4, 5, &records)]))
            }
        }
        _ => None,
    }
}

async fn assert_cut_batch_is_joined(link: &PeerLink) {
    let mut first = link.fetch(&fetch_of(&[(0, 0), (1, 0)])).await.unwrap();
    assert_eq!(first.len(), 2);
    assert!(matches!(first[1].status, Err(LinkError::NotPrimary)));
    let read = first.swap_remove(0);
    assert!(read.status.is_ok());
    assert_eq!((read.current_offset, read.next_offset), (9, 3));
    assert_eq!(read.context.incarnation, INCARNATION);
    assert_eq!(read.batches.len(), 2);
    assert!(read.tail_may_be_cut());
    let whole_record = batch_record(TEST_PARTITION, 0, 0, &["a", "b"]);
    assert_eq!(read.batches[0].bytes(), whole_record.as_slice());
    read.batches[0].verify().unwrap();
    assert_eq!(read.batches[1].first_offset(), 2);
    assert!(!read.batches[1].is_head_cut());

    let mut assembler = BatchAssembler::new();
    let mut whole = Vec::new();
    assembler.push(read, &mut whole).unwrap();
    assert_eq!(whole.len(), 1);

    let mut second = link.fetch(&fetch_of(&[(0, 3)])).await.unwrap();
    let rest = second.swap_remove(0);
    assert!(rest.batches[0].is_head_cut());
    assert!(rest.reached_end());
    assembler.push(rest, &mut whole).unwrap();
    assert_eq!(whole.len(), 2);
    let joined = whole.pop().unwrap();
    joined.verify().unwrap();
    let original = batch_record(TEST_PARTITION, 2, 0, &["c", "d", "e"]);
    assert_eq!(joined.bytes(), original.as_slice());
    let buffer = joined.into_buffer();
    let (room, record) = buffer.as_slice().split_at(FetchedBatch::HEADER_ROOM);
    assert!(room.iter().all(|byte| *byte == 0));
    assert_eq!(record, original.as_slice());
}

#[compio::test]
async fn given_a_peer_when_called_should_sign_in_once_and_frame_each_request() {
    let peer = FakePeer::start(echo_streams).await;
    let link = link_to(&peer);
    assert_eq!(link.user_id(), None);

    let first: Text = link.call(GET_STREAMS_CODE, &text("ask")).await.unwrap();
    let second: Text = link.call(GET_STREAMS_CODE, &text("ask")).await.unwrap();

    assert_eq!(first, text("streams"));
    assert_eq!(second, text("streams"));
    assert_eq!(link.user_id(), Some(TEST_USER));
    assert_eq!(peer.connections(), 1);
    let registrations = peer.with_operation(Operation::Register);
    assert_eq!(registrations.len(), 1);
    let registration = registrations[0].header;
    assert_eq!((registration.request, registration.session), (0, 0));
    assert_ne!(registration.request_checksum, 0);
    let calls = peer.with_code(GET_STREAMS_CODE);
    assert_eq!(calls.len(), 2);
    assert!(calls[0].header.request >= 1);
    assert!(calls[1].header.request > calls[0].header.request);
    for call in &calls {
        assert_eq!(call.header.client, registration.client);
        assert_eq!(call.header.session, 100);
        assert_eq!(call.header.size as usize, HEADER_SIZE + 3);
        assert_eq!(call.payload, b"ask");
    }
}

#[compio::test]
async fn given_a_personal_access_token_when_connected_should_sign_in_with_it() {
    let peer = FakePeer::start(|_| None).await;
    let mut settings = settings(vec![peer.address]);
    settings.credentials = Credentials::PersonalAccessToken(SecretString::from("the-token"));
    let link = PeerLink::new(settings).unwrap();

    link.connect().await.unwrap();

    let registrations = peer.with_operation(Operation::Register);
    assert_eq!(registrations.len(), 1);
    assert!(
        registrations[0]
            .payload
            .windows(9)
            .any(|window| window == b"the-token")
    );
    let nodes = link.nodes();
    assert_eq!(nodes.len(), 1);
    assert!(nodes[0].is_leader && nodes[0].is_connected);
    assert_eq!(nodes[0].replica_id, Some(0));
}

#[compio::test]
async fn given_refusals_when_called_should_map_each_to_its_class() {
    let peer = FakePeer::start(|request| match request.payload.as_slice() {
        b"unauthorized" => Some(Answer::Status(IggyError::Unauthorized)),
        b"fenced" => Some(Answer::Status(IggyError::HistoryUnavailable)),
        b"rejected" => Some(Answer::Rejected(IggyError::InvalidCommand)),
        b"garbage" => Some(Answer::Raw(vec![1])),
        _ => None,
    })
    .await;
    let link = link_to(&peer);

    let unauthorized = link.send(GET_STREAMS_CODE, &text("unauthorized")).await;
    let fenced = link.send(GET_STREAMS_CODE, &text("fenced")).await;
    let rejected = link.send(CREATE_STREAM_CODE, &text("rejected")).await;
    let garbage = link.send(CREATE_STREAM_CODE, &text("garbage")).await;

    assert!(matches!(
        unauthorized,
        Err(LinkError::Permission(IggyError::Unauthorized))
    ));
    assert!(matches!(fenced, Err(LinkError::Fenced)));
    assert!(matches!(
        rejected,
        Err(LinkError::Rejected(IggyError::InvalidCommand))
    ));
    assert!(matches!(garbage, Err(LinkError::Protocol(_))));
    assert!(!garbage.unwrap_err().is_retryable());
}

#[compio::test]
async fn given_transient_refusals_when_called_should_retry_until_the_peer_takes_it() {
    let refusals = Cell::new(2);
    let peer = FakePeer::start(move |request| {
        if request.header.operation != Operation::CreateStream {
            return None;
        }
        if refusals.get() == 0 {
            return Some(Answer::Committed(9, b"created".to_vec()));
        }
        refusals.set(refusals.get() - 1);
        Some(Answer::Rejected(IggyError::TransientNotAccepted))
    })
    .await;
    let link = link_to(&peer);

    let created: Text = link.call(CREATE_STREAM_CODE, &text("s")).await.unwrap();
    link.send(GET_STREAMS_CODE, &text("ask")).await.unwrap_err();

    assert_eq!(created, text("created"));
    let attempts = peer.with_operation(Operation::CreateStream);
    assert_eq!(attempts.len(), 3);
    assert_eq!(attempts[0].header.minimum_metadata_op, 0);
    // The read after the write names the commit the write returned.
    let reads = peer.with_code(GET_STREAMS_CODE);
    assert_eq!(reads[0].header.minimum_metadata_op, 9);
}

#[compio::test]
async fn given_a_write_the_peer_did_not_commit_when_retried_should_replay_it_under_its_request_id()
{
    let refusals = Cell::new(2);
    let peer = FakePeer::start(move |request| {
        if request.header.operation != Operation::CreateStream {
            return None;
        }
        if refusals.get() == 0 {
            return Some(Answer::Committed(9, b"created".to_vec()));
        }
        refusals.set(refusals.get() - 1);
        Some(Answer::Rejected(IggyError::TransientNotCommitted))
    })
    .await;
    let link = link_to(&peer);

    let created: Text = link.call(CREATE_STREAM_CODE, &text("s")).await.unwrap();

    assert_eq!(created, text("created"));
    let attempts = peer.with_operation(Operation::CreateStream);
    assert_eq!(attempts.len(), 3);
    assert!(
        attempts
            .iter()
            .all(|attempt| attempt.header.request == attempts[0].header.request),
        "a replay under a new request id is a second write"
    );
    assert!(attempts.iter().all(|attempt| attempt.header.session == 100));
}

#[compio::test]
async fn given_a_write_the_peer_never_commits_when_the_timeout_ends_should_report_it_in_doubt() {
    let peer = FakePeer::start(|request| {
        (request.header.operation == Operation::CreateStream)
            .then_some(Answer::Rejected(IggyError::TransientNotCommitted))
    })
    .await;
    let link = link_to(&peer);

    let error = link.send(CREATE_STREAM_CODE, &text("s")).await.unwrap_err();

    assert!(matches!(error, LinkError::NotCommitted));
    assert!(error.outcome_unknown());
    let attempts = peer.with_operation(Operation::CreateStream);
    assert!(attempts.len() > 1);
    assert!(
        attempts
            .iter()
            .all(|attempt| attempt.header.request == attempts[0].header.request)
    );
}

#[compio::test]
async fn given_a_write_in_doubt_when_the_peer_drops_the_session_should_not_send_it_in_another() {
    let answers = RefCell::new(vec![
        Answer::Status(IggyError::Unauthenticated),
        Answer::Rejected(IggyError::TransientNotCommitted),
    ]);
    let peer = FakePeer::start(move |request| {
        if request.header.operation != Operation::CreateStream {
            return None;
        }
        Some(
            answers
                .borrow_mut()
                .pop()
                .unwrap_or(Answer::Committed(9, Vec::new())),
        )
    })
    .await;
    let link = link_to(&peer);

    let error = link.send(CREATE_STREAM_CODE, &text("s")).await.unwrap_err();

    assert!(matches!(error, LinkError::NotCommitted));
    let attempts = peer.with_operation(Operation::CreateStream);
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[0].header.request, attempts[1].header.request);
}

#[compio::test]
async fn given_a_link_bound_to_a_session_when_the_call_registers_another_should_send_nothing_in_it()
{
    let answers = RefCell::new(vec![
        Answer::Status(IggyError::Unauthenticated),
        Answer::Committed(9, Vec::new()),
    ]);
    let peer = FakePeer::start(move |request| {
        if request.header.operation != Operation::CreateStream {
            return None;
        }
        answers.borrow_mut().pop()
    })
    .await;
    let link = link_to(&peer);
    link.connect().await.unwrap();
    let session = link.session().unwrap();
    let bound = link.bound_to(session);

    bound.send(CREATE_STREAM_CODE, &text("s")).await.unwrap();
    let error = bound
        .send(CREATE_STREAM_CODE, &text("t"))
        .await
        .unwrap_err();

    assert!(matches!(error, LinkError::SessionChanged));
    assert_eq!(peer.with_operation(Operation::Register).len(), 2);
    assert_ne!(link.session(), Some(session));
    let writes = peer.with_operation(Operation::CreateStream);
    assert_eq!(writes.len(), 2);
    assert!(writes.iter().all(|write| write.header.session == 100));
    let later = bound
        .send(CREATE_STREAM_CODE, &text("u"))
        .await
        .unwrap_err();
    assert!(matches!(later, LinkError::SessionChanged));
    assert_eq!(peer.with_operation(Operation::CreateStream).len(), 2);
}

#[compio::test]
async fn given_a_silent_peer_when_the_only_slot_is_taken_should_time_out_and_free_it() {
    let peer = FakePeer::start(|request| match request.payload.as_slice() {
        b"silent" => Some(Answer::Silent),
        _ => echo_streams(request),
    })
    .await;
    let mut settings = settings(vec![peer.address]);
    settings.max_in_flight = 1;
    let link = PeerLink::new(settings).unwrap();
    link.connect().await.unwrap();
    let started = Instant::now();

    let (first, second) = (text("silent"), text("queued"));
    let (silent, queued) = futures::join!(
        link.send(GET_STREAMS_CODE, &first),
        compio::time::timeout(
            Duration::from_millis(200),
            link.send(GET_STREAMS_CODE, &second)
        ),
    );

    assert!(matches!(silent, Err(LinkError::Timeout)));
    // It waited for the slot of the silent request and never went out.
    assert!(queued.is_err());
    assert!(started.elapsed() < Duration::from_secs(2));
    link.send(GET_STREAMS_CODE, &text("after")).await.unwrap();
    let payloads: Vec<Vec<u8>> = peer
        .with_code(GET_STREAMS_CODE)
        .into_iter()
        .map(|request| request.payload)
        .collect();
    assert_eq!(payloads, [b"silent".to_vec(), b"after".to_vec()]);
}

#[compio::test]
async fn given_a_lost_connection_when_reading_should_reconnect_and_bind_the_same_session() {
    let closed = Cell::new(false);
    let peer = FakePeer::start(move |request| {
        if request.code == GET_STREAMS_CODE && !closed.replace(true) {
            return Some(Answer::Close);
        }
        echo_streams(request)
    })
    .await;
    let link = link_to(&peer);

    let reply: Text = link.call(GET_STREAMS_CODE, &text("ask")).await.unwrap();

    assert_eq!(reply, text("streams"));
    assert_eq!(peer.connections(), 2);
    assert_eq!(peer.with_operation(Operation::Register).len(), 1);
    let binds = peer.with_code(BIND_SESSION_CODE);
    assert_eq!(binds.len(), 2);
    assert_eq!((binds[0].header.session, binds[0].connection), (100, 0));
    assert_eq!((binds[1].header.session, binds[1].connection), (100, 1));
    let calls = peer.with_code(GET_STREAMS_CODE);
    assert_eq!(calls[1].header.session, 100);
    assert!(calls[1].header.request > binds[1].header.request);
}

#[compio::test]
async fn given_a_minimum_op_when_nodes_fail_or_lag_should_name_it_to_each_until_one_meets_it() {
    let lost =
        FakePeer::start(|request| (request.code == GET_STREAMS_CODE).then_some(Answer::Close))
            .await;
    let lagging = FakePeer::start(|request| {
        (request.code == GET_STREAMS_CODE).then(|| Answer::Status(IggyError::TransientNotAccepted))
    })
    .await;
    let current = FakePeer::start(echo_streams).await;
    let nodes = [&lost, &lagging, &current];
    let link = PeerLink::new(settings(nodes.map(|node| node.address).to_vec())).unwrap();

    let reply: Text = link
        .call_at(GET_STREAMS_CODE, &text("ask"), 12)
        .await
        .unwrap();

    assert_eq!(reply, text("streams"));
    for node in nodes {
        let reads = node.with_code(GET_STREAMS_CODE);
        assert_eq!(reads.len(), 1);
        assert_eq!(reads[0].header.minimum_metadata_op, 12);
    }
}

#[compio::test]
async fn given_a_node_that_refuses_later_than_the_timeout_when_called_again_should_ask_the_next() {
    let lagging =
        FakePeer::start(|request| (request.code == GET_STREAMS_CODE).then_some(Answer::Silent))
            .await;
    let current = FakePeer::start(echo_streams).await;
    let link = PeerLink::new(settings(vec![lagging.address, current.address])).unwrap();

    let first = link
        .call_at::<_, Text>(GET_STREAMS_CODE, &text("ask"), 12)
        .await;
    let second: Text = link
        .call_at(GET_STREAMS_CODE, &text("ask"), 12)
        .await
        .unwrap();
    let _: Text = link
        .call_at(GET_STREAMS_CODE, &text("ask"), 12)
        .await
        .unwrap();

    assert!(matches!(first, Err(LinkError::Timeout)));
    assert_eq!(second, text("streams"));
    assert_eq!(lagging.with_code(GET_STREAMS_CODE).len(), 1);
    assert_eq!(current.with_code(GET_STREAMS_CODE).len(), 2);
}

#[compio::test]
async fn given_the_source_of_a_reply_when_its_connection_ends_should_not_ask_the_node_again() {
    let peer = FakePeer::start(|request| match request.payload.as_slice() {
        b"close" => Some(Answer::Close),
        _ => echo_streams(request),
    })
    .await;
    let link = link_to(&peer);
    let (_, source) = link
        .call_at_with_source::<_, Text>(GET_STREAMS_CODE, &text("ask"), 12)
        .await
        .unwrap();

    let again: Text = link
        .call_source(&source, GET_STREAMS_CODE, &text("ask"))
        .await
        .unwrap();
    let closed = link
        .call_source::<_, Text>(&source, GET_STREAMS_CODE, &text("close"))
        .await;
    let after = link
        .call_source::<_, Text>(&source, GET_STREAMS_CODE, &text("ask"))
        .await;

    assert_eq!(again, text("streams"));
    assert!(matches!(closed, Err(LinkError::ConnectionLost)));
    assert!(matches!(after, Err(LinkError::ConnectionLost)));
    assert_eq!(peer.connections(), 1);
}

#[compio::test]
async fn given_a_separate_link_when_connected_should_register_a_session_of_its_own() {
    let peer = FakePeer::start(|_| None).await;
    let link = link_to(&peer);
    link.connect().await.unwrap();
    let session = link.session().unwrap();

    let separate = link.separate().unwrap();
    separate.connect().await.unwrap();

    assert!(separate.session().unwrap().registered_op() > session.registered_op());
    assert_eq!(link.session(), Some(session));
}

/// Two nodes whose roster names `leader`, the first of them the seed.
async fn cluster_led_by(leader: &Rc<Cell<u8>>) -> [FakePeer; 2] {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let start = || {
        let addresses = Rc::clone(&addresses);
        let leader = Rc::clone(leader);
        FakePeer::start(move |request| match request.code {
            GET_CLUSTER_METADATA_CODE => {
                Some(Answer::Payload(roster(&addresses.borrow(), leader.get())))
            }
            _ => echo_streams(request),
        })
    };
    let nodes = [start().await, start().await];
    addresses
        .borrow_mut()
        .extend(nodes.iter().map(|node| node.address));
    nodes
}

#[compio::test]
async fn given_a_learned_leader_when_a_separate_link_connects_should_not_need_the_seed() {
    let [seed, learned] = cluster_led_by(&Rc::new(Cell::new(1))).await;
    let link = link_to(&seed);
    link.connect().await.unwrap();
    let _: Text = link.call(GET_STREAMS_CODE, &text("ask")).await.unwrap();

    let separate = link.separate().unwrap();
    let tried: Vec<SocketAddr> = separate.nodes().iter().map(|node| node.address).collect();
    separate.connect().await.unwrap();

    assert_eq!(tried, [learned.address, seed.address]);
    assert_eq!((seed.connections(), learned.connections()), (1, 2));
}

#[compio::test]
async fn given_a_node_that_stalls_sign_ins_when_connecting_separately_again_should_ask_the_next() {
    let stalls = Rc::new(Cell::new(false));
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let start = |stalls: Rc<Cell<bool>>| {
        let addresses = Rc::clone(&addresses);
        FakePeer::start(move |request| {
            if stalls.get() && request.header.operation == Operation::Register {
                return Some(Answer::Silent);
            }
            (request.code == GET_CLUSTER_METADATA_CODE)
                .then(|| Answer::Payload(roster(&addresses.borrow(), 0)))
        })
    };
    let stalled = start(Rc::clone(&stalls)).await;
    let healthy = start(Rc::default()).await;
    addresses
        .borrow_mut()
        .extend([stalled.address, healthy.address]);
    let link = link_to(&stalled);
    link.connect().await.unwrap();
    stalls.set(true);

    let first = link.connect_separate().await;
    let second = link.connect_separate().await;

    assert!(matches!(first, Err(LinkError::Timeout)));
    assert!(second.unwrap().0.session().is_some());
    assert_eq!(healthy.with_operation(Operation::Register).len(), 1);
}

#[compio::test]
async fn given_a_stalled_leader_when_reading_over_a_separate_sign_in_should_ask_the_node_that_signed_in()
 {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let start = |stalls: bool| {
        let addresses = Rc::clone(&addresses);
        FakePeer::start(move |request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&addresses.borrow(), 1))),
            GET_STREAMS_CODE if stalls => Some(Answer::Silent),
            _ => echo_streams(request),
        })
    };
    let backup = start(false).await;
    let leader = start(true).await;
    addresses
        .borrow_mut()
        .extend([backup.address, leader.address]);
    let link = link_to(&backup);
    link.connect().await.unwrap();

    let (separate, registrar) = link.connect_separate().await.unwrap();
    let reply: Text = separate
        .call_source(&registrar, GET_STREAMS_CODE, &text("ask"))
        .await
        .unwrap();

    assert_eq!(reply, text("streams"));
    assert_eq!(backup.with_operation(Operation::Register).len(), 2);
    assert!(leader.with_code(GET_STREAMS_CODE).is_empty());
}

#[compio::test]
async fn given_a_roster_that_omits_the_seed_when_reading_over_a_separate_sign_in_should_ask_the_seed()
 {
    let listed = Rc::new(RefCell::new(Vec::new()));
    let start = |stalls: bool| {
        let listed = Rc::clone(&listed);
        FakePeer::start(move |request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&listed.borrow(), 0))),
            GET_STREAMS_CODE if stalls => Some(Answer::Silent),
            _ => echo_streams(request),
        })
    };
    let seed = start(false).await;
    let leader = start(true).await;
    let backup = start(true).await;
    listed.borrow_mut().extend([leader.address, backup.address]);
    let link = link_to(&seed);

    let (separate, registrar) = link.connect_separate().await.unwrap();
    let reply: Text = separate
        .call_source(&registrar, GET_STREAMS_CODE, &text("ask"))
        .await
        .unwrap();

    assert_eq!(reply, text("streams"));
    assert!(leader.with_code(GET_STREAMS_CODE).is_empty());
    assert!(backup.with_code(GET_STREAMS_CODE).is_empty());
}

#[compio::test]
async fn given_a_moved_leader_when_returning_to_it_should_leave_the_node_that_answered_last() {
    let leader = Rc::new(Cell::new(0));
    let [first, second] = cluster_led_by(&leader).await;
    let link = link_to(&first);
    link.connect().await.unwrap();
    let read = async || {
        let _: Text = link
            .call_at(GET_STREAMS_CODE, &text("ask"), 12)
            .await
            .unwrap();
    };
    read().await;
    leader.set(1);
    read().await;
    assert!(second.with_code(GET_STREAMS_CODE).is_empty());

    link.return_to_leader().await;
    read().await;

    assert_eq!(first.with_code(GET_STREAMS_CODE).len(), 2);
    assert_eq!(second.with_code(GET_STREAMS_CODE).len(), 1);
}

#[compio::test]
async fn given_a_lost_connection_when_writing_should_report_it_and_not_send_twice() {
    let peer = FakePeer::start(|request| {
        (request.header.operation == Operation::CreateStream).then_some(Answer::Close)
    })
    .await;
    let link = link_to(&peer);

    let created = link.send(CREATE_STREAM_CODE, &text("s")).await;

    let error = created.unwrap_err();
    assert!(matches!(error, LinkError::ConnectionLost));
    assert!(error.outcome_unknown());
    assert_eq!(peer.with_operation(Operation::CreateStream).len(), 1);
}

#[compio::test]
async fn given_two_writes_when_called_at_once_should_send_the_second_after_the_first() {
    let peer = FakePeer::start(|request| match request.payload.as_slice() {
        b"first" => Some(Answer::Silent),
        b"second" => Some(Answer::Committed(1, Vec::new())),
        _ => None,
    })
    .await;
    let link = link_to(&peer);
    link.connect().await.unwrap();
    let (first, second) = (text("first"), text("second"));

    let (first, second, sent_meanwhile) = futures::join!(
        link.send(CREATE_STREAM_CODE, &first),
        link.send(CREATE_STREAM_CODE, &second),
        async {
            compio::time::sleep(Duration::from_millis(300)).await;
            peer.with_operation(Operation::CreateStream).len()
        },
    );

    assert!(matches!(first, Err(LinkError::Timeout)));
    second.unwrap();
    assert_eq!(sent_meanwhile, 1);
    let writes = peer.with_operation(Operation::CreateStream);
    assert_eq!(writes.len(), 2);
    assert!(writes[1].header.request > writes[0].header.request);
}

#[compio::test]
async fn given_a_forgotten_session_when_binding_should_sign_in_again() {
    let closed = Cell::new(false);
    let peer = FakePeer::start(move |request| match request.code {
        GET_STREAMS_CODE if !closed.replace(true) => Some(Answer::Close),
        BIND_SESSION_CODE if request.connection == 1 && request.header.session == 100 => {
            Some(Answer::Status(IggyError::Unauthenticated))
        }
        _ => echo_streams(request),
    })
    .await;
    let link = link_to(&peer);

    link.send(GET_STREAMS_CODE, &text("ask")).await.unwrap();

    let registrations = peer.with_operation(Operation::Register);
    assert_eq!(registrations.len(), 2);
    assert_ne!(
        registrations[0].header.client,
        registrations[1].header.client
    );
    let calls = peer.with_code(GET_STREAMS_CODE);
    assert_eq!(calls[1].header.session, 101);
    assert_eq!(calls[1].header.client, registrations[1].header.client);
    assert!(calls[1].header.request > calls[0].header.request);
}

#[compio::test]
async fn given_an_eviction_when_called_should_sign_in_again_and_retry() {
    let evicted = Cell::new(false);
    let peer = FakePeer::start(move |request| {
        if request.code == GET_STREAMS_CODE && !evicted.replace(true) {
            return Some(Answer::Evict(EvictionReason::NoSession));
        }
        echo_streams(request)
    })
    .await;
    let link = link_to(&peer);

    link.send(GET_STREAMS_CODE, &text("ask")).await.unwrap();

    assert_eq!(peer.with_operation(Operation::Register).len(), 2);
    assert_eq!(peer.with_code(GET_STREAMS_CODE)[1].header.session, 101);
}

#[compio::test]
async fn given_an_evicted_session_when_looking_up_a_moved_partition_should_negotiate_first() {
    let peer = FakePeer::start(|request| match request.code {
        GET_STREAMS_CODE => Some(Answer::Evict(EvictionReason::NoSession)),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(epoch_route(1, 0, 0)),
        GET_PARTITION_ROUTE_CODE => Some(Answer::Status(IggyError::EpochRoutesRequired)),
        _ => None,
    })
    .await;
    let link = link_to(&peer);
    link.connect().await.unwrap();
    assert!(link.send(GET_STREAMS_CODE, &text("evict")).await.is_err());
    assert!(link.session().is_none());
    let resolved = link.partition_route(&partition(0)).await.unwrap();
    assert_eq!(resolved.configuration_epoch, 1);
    assert!(peer.with_code(GET_PARTITION_ROUTE_CODE).is_empty());
}

#[compio::test]
async fn given_a_peer_that_is_down_when_it_comes_back_should_connect_after_the_backoff() {
    let address = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    let link = PeerLink::new(settings(vec![address])).unwrap();

    assert!(matches!(link.connect().await, Err(LinkError::Unreachable)));
    let peer = FakePeer::start_at(address, None, |_| None).await;
    let during_backoff = link.connect().await;
    let dials_during_backoff = peer.connections();
    compio::time::sleep(Duration::from_millis(350)).await;
    let after_backoff = link.connect().await;

    assert!(matches!(during_backoff, Err(LinkError::Unreachable)));
    assert_eq!(dials_during_backoff, 0);
    after_backoff.unwrap();
    assert!(link.nodes()[0].is_connected);
}

#[compio::test]
async fn given_a_stalled_lookup_when_fetching_should_refresh_other_routes_before_timeout() {
    let peer = FakePeer::start(|request| {
        if request.code != GET_PARTITION_EPOCH_ROUTE_CODE {
            return None;
        }
        let query = GetPartitionRouteRequest::decode_from(&request.payload).unwrap();
        Some(if query.partition_id == 0 {
            Answer::Silent
        } else {
            epoch_route(1, 0, 1)
        })
    })
    .await;
    let link = link_to(&peer);
    link.refresh_nodes().await.unwrap();
    let request = fetch_of(&[(0, 0), (1, 0), (2, 0)]);
    let result = compio::time::timeout(Duration::from_millis(300), link.fetch(&request)).await;
    assert!(result.is_err());
    assert_eq!(peer.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 3);
    assert_eq!(peer.with_code(GET_CLUSTER_METADATA_CODE).len(), 2);
}

#[compio::test]
async fn given_unresolved_targets_when_fetching_should_refresh_the_roster_once_per_fetch() {
    let peer = FakePeer::start(|request| {
        (request.code == GET_PARTITION_EPOCH_ROUTE_CODE)
            .then_some(Answer::Status(IggyError::NotPrimary))
    })
    .await;
    let link = link_to(&peer);
    let routes = link.partition_routes((0..3).map(partition)).await;
    assert_eq!(routes.len(), 3);
    assert!(
        routes
            .iter()
            .all(|route| matches!(route, Err(LinkError::NotPrimary)))
    );
    assert_eq!(peer.with_code(GET_CLUSTER_METADATA_CODE).len(), 1);
    let request = fetch_of(&[(0, 0), (1, 0), (2, 0)]);
    for expected in 2..=3 {
        let sections = link.fetch(&request).await.unwrap();
        assert_eq!(sections.len(), request.targets.len());
        assert!(
            sections
                .iter()
                .all(|section| matches!(section.status, Err(LinkError::NotPrimary)))
        );
        assert_eq!(peer.with_code(GET_CLUSTER_METADATA_CODE).len(), expected);
    }
}

#[compio::test]
async fn given_a_moved_primary_when_it_refuses_once_should_reconfirm_the_same_epoch_and_view() {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let node = |replica: u8| {
        let addresses = Rc::clone(&addresses);
        let refused = Cell::new(false);
        move |request: &Request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&addresses.borrow(), 0))),
            GET_PARTITION_EPOCH_ROUTE_CODE => Some(epoch_route(1, 2, 1)),
            GET_CONSUMER_OFFSET_CODE if replica == 1 && !refused.replace(true) => {
                Some(Answer::Status(IggyError::NotPrimary))
            }
            GET_CONSUMER_OFFSET_CODE if replica == 1 => Some(Answer::Payload(vec![replica])),
            _ => None,
        }
    };
    let first = FakePeer::start(node(0)).await;
    let second = FakePeer::start(node(1)).await;
    addresses
        .borrow_mut()
        .extend([first.address, second.address]);
    let link = link_to(&first);
    let target = PartitionTarget {
        key: partition(0),
        incarnation: None,
        generation: TargetGeneration::None,
    };
    let answer: Text = link
        .call_partition(GET_CONSUMER_OFFSET_CODE, &target, &text("ask"))
        .await
        .unwrap();
    assert_eq!(answer, Text(vec![1]));
    assert_eq!(second.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 1);
    assert_eq!(second.with_code(GET_CONSUMER_OFFSET_CODE).len(), 2);
}

#[compio::test]
async fn given_an_unknown_primary_after_retries_when_the_roster_stalls_should_keep_the_original_deadline()
 {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let listed = Rc::clone(&addresses);
    let view = Cell::new(0);
    let peer = FakePeer::start(move |request| match request.code {
        GET_CLUSTER_METADATA_CODE if view.get() == 0 => {
            Some(Answer::Payload(roster(&listed.borrow(), 0)))
        }
        GET_CLUSTER_METADATA_CODE => Some(Answer::Silent),
        GET_PARTITION_EPOCH_ROUTE_CODE => {
            view.set(view.get() + 1);
            Some(route(view.get(), if view.get() > 5 { 2 } else { 0 }))
        }
        GET_CONSUMER_OFFSET_CODE => Some(Answer::Status(IggyError::NotPrimary)),
        _ => None,
    })
    .await;
    let backup = FakePeer::start(|_| None).await;
    addresses
        .borrow_mut()
        .extend([peer.address, backup.address]);
    let mut settings = settings(vec![peer.address]);
    settings.request_timeout = Duration::from_secs(1);
    let link = PeerLink::new(settings).unwrap();
    link.connect().await.unwrap();
    let target = PartitionTarget {
        key: partition(0),
        incarnation: None,
        generation: TargetGeneration::None,
    };
    let result = compio::time::timeout(
        Duration::from_millis(1400),
        link.send_partition(GET_CONSUMER_OFFSET_CODE, &target, &text("ask")),
    )
    .await
    .unwrap();
    assert!(matches!(result, Err(LinkError::NotPrimary)));
    assert_eq!(peer.with_code(GET_CLUSTER_METADATA_CODE).len(), 2);
    assert!(backup.with_code(GET_CLUSTER_METADATA_CODE).is_empty());
}

#[compio::test]
async fn given_a_moved_primary_when_called_should_ask_for_the_route_and_follow_it() {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let primary = Rc::new(Cell::new(0_u8));
    let node = |replica: u8| {
        let addresses = Rc::clone(&addresses);
        let primary = Rc::clone(&primary);
        move |request: &Request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&addresses.borrow(), 0))),
            GET_PARTITION_EPOCH_ROUTE_CODE => {
                Some(route(u32::from(primary.get()) + 1, primary.get()))
            }
            GET_CONSUMER_OFFSET_CODE if primary.get() == replica => {
                Some(Answer::Payload(vec![replica]))
            }
            GET_CONSUMER_OFFSET_CODE => Some(Answer::Status(IggyError::NotPrimary)),
            _ => None,
        }
    };
    let first = FakePeer::start(node(0)).await;
    let second = FakePeer::start(node(1)).await;
    addresses
        .borrow_mut()
        .extend([first.address, second.address]);
    let link = link_to(&first);
    let target = PartitionTarget {
        key: partition(0),
        incarnation: None,
        generation: TargetGeneration::None,
    };

    let before: Text = link
        .call_partition(GET_CONSUMER_OFFSET_CODE, &target, &text("ask"))
        .await
        .unwrap();
    let cached: Text = link
        .call_partition(GET_CONSUMER_OFFSET_CODE, &target, &text("ask"))
        .await
        .unwrap();
    let lookups_before_move = first.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len();
    primary.set(1);
    let after: Text = link
        .call_partition(GET_CONSUMER_OFFSET_CODE, &target, &text("ask"))
        .await
        .unwrap();

    assert_eq!(
        (before, cached, after),
        (Text(vec![0]), Text(vec![0]), Text(vec![1]))
    );
    assert_eq!(lookups_before_move, 1);
    assert_eq!(first.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 2);
    assert_eq!(first.with_code(GET_CONSUMER_OFFSET_CODE).len(), 3);
    let served = second.with_code(GET_CONSUMER_OFFSET_CODE);
    assert_eq!(served.len(), 1);
    assert_eq!(served[0].header.partition_incarnation, INCARNATION);
    assert_eq!(served[0].header.session, 100);
    assert_eq!(second.with_code(BIND_SESSION_CODE).len(), 1);
    assert_eq!(
        link.partition_route(&partition(0))
            .await
            .unwrap()
            .primary_replica,
        1
    );
    assert_eq!(link.nodes().len(), 2);
}

#[compio::test]
async fn given_a_cluster_of_nodes_when_calling_each_should_ask_every_listed_node_once_with_its_own_request()
 {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let node = |replica: u8| {
        let addresses = Rc::clone(&addresses);
        move |request: &Request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&addresses.borrow(), 0))),
            GET_GEO_POSITIONS_CODE if replica == 2 => Some(Answer::Status(IggyError::Unauthorized)),
            GET_GEO_POSITIONS_CODE => Some(Answer::Payload(vec![replica])),
            _ => None,
        }
    };
    let nodes = [
        FakePeer::start(node(0)).await,
        FakePeer::start(node(1)).await,
        FakePeer::start(node(2)).await,
    ];
    addresses
        .borrow_mut()
        .extend(nodes.iter().map(|node| node.address));
    let link = link_to(&nodes[0]);

    let answers = link
        .call_each_node::<_, Text>(GET_GEO_POSITIONS_CODE, |address| {
            text(&format!("ask {address}"))
        })
        .await
        .unwrap();

    let by_node: Vec<(SocketAddr, Result<Text, String>)> = answers
        .into_iter()
        .map(|(address, answer)| (address, answer.map_err(|error| error.to_string())))
        .collect();
    assert_eq!(by_node.len(), 3);
    for (index, (address, answer)) in by_node.iter().enumerate() {
        assert_eq!(*address, nodes[index].address);
        if index == 2 {
            assert!(answer.is_err(), "{answer:?}");
        } else {
            assert_eq!(
                answer.as_ref().unwrap(),
                &Text(vec![u8::try_from(index).unwrap()])
            );
        }
    }
    for node in &nodes {
        let asked = node.with_code(GET_GEO_POSITIONS_CODE);
        assert_eq!(asked.len(), 1);
        assert_eq!(
            asked[0].payload,
            format!("ask {}", node.address).into_bytes(),
            "each node gets the request built for it"
        );
    }
}

#[compio::test]
async fn given_a_cluster_of_nodes_when_calling_one_node_should_ask_only_that_node() {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let node = |replica: u8| {
        let addresses = Rc::clone(&addresses);
        move |request: &Request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&addresses.borrow(), 0))),
            GET_GEO_POSITIONS_CODE => Some(Answer::Payload(vec![replica])),
            _ => None,
        }
    };
    let nodes = [
        FakePeer::start(node(0)).await,
        FakePeer::start(node(1)).await,
    ];
    addresses
        .borrow_mut()
        .extend(nodes.iter().map(|node| node.address));
    let link = link_to(&nodes[0]);
    link.connect().await.unwrap();

    let answer: Text = link
        .call_node(GET_GEO_POSITIONS_CODE, nodes[1].address, &text("next page"))
        .await
        .unwrap();
    let unlisted = link
        .call_node::<_, Text>(
            GET_GEO_POSITIONS_CODE,
            SocketAddr::from(([127, 0, 0, 1], 1)),
            &text("next page"),
        )
        .await;

    assert_eq!(answer, Text(vec![1]));
    assert!(matches!(unlisted, Err(LinkError::Unreachable)));
    assert!(nodes[0].with_code(GET_GEO_POSITIONS_CODE).is_empty());
    assert_eq!(nodes[1].with_code(GET_GEO_POSITIONS_CODE).len(), 1);
}

#[compio::test]
async fn given_a_cluster_of_one_when_calling_each_node_should_ask_the_node_it_reached() {
    let peer = FakePeer::start(|request| {
        (request.code == GET_GEO_POSITIONS_CODE).then(|| Answer::Payload(b"one".to_vec()))
    })
    .await;
    let link = link_to(&peer);

    let answers = link
        .call_each_node::<_, Text>(GET_GEO_POSITIONS_CODE, |_| text("ask"))
        .await
        .unwrap();

    assert_eq!(answers.len(), 1);
    assert_eq!(answers[0].0, peer.address);
    assert_eq!(answers[0].1.as_ref().unwrap(), &text("one"));
}

#[compio::test]
async fn given_nodes_listed_by_name_when_connected_should_reach_only_the_ones_with_an_address() {
    let listed = Rc::new(RefCell::new(Vec::new()));
    let roster_of = Rc::clone(&listed);
    let peer = FakePeer::start(move |request| {
        (request.code == GET_CLUSTER_METADATA_CODE)
            .then(|| Answer::Payload(roster_of.borrow().clone()))
    })
    .await;
    let port = peer.address.port();
    let nodes = ["localhost", "node-b.peer", "node-c.peer"]
        .iter()
        .zip(0_u8..)
        .map(|(host, replica_id)| ClusterNodeResponse {
            replica_id,
            name: (*host).to_string(),
            ip: (*host).to_string(),
            tcp_port: port + u16::from(replica_id),
            quic_port: 0,
            http_port: 0,
            websocket_port: 0,
            role: u8::from(replica_id != 0),
            status: 0,
        })
        .collect();
    *listed.borrow_mut() = ClusterMetadataResponse {
        name: "peer".to_string(),
        nodes,
    }
    .to_bytes()
    .to_vec();
    let mut settings = settings(vec![peer.address]);
    settings.host_addresses = vec![("node-b.peer".to_string(), "127.0.0.9".parse().unwrap())];
    let link = PeerLink::new(settings).unwrap();

    link.connect().await.unwrap();

    let known: Vec<(String, Option<u8>)> = link
        .nodes()
        .iter()
        .map(|node| (node.address.to_string(), node.replica_id))
        .collect();
    assert_eq!(
        known,
        [
            (format!("127.0.0.1:{port}"), Some(0)),
            (format!("127.0.0.9:{}", port + 1), Some(1)),
        ]
    );
    assert!(link.nodes()[0].is_leader);
    assert_eq!(link.unresolved_hosts(), ["node-c.peer"]);
    assert!(
        matches!(
            link.call_each_node::<_, Text>(GET_GEO_POSITIONS_CODE, |_| text("ask"))
                .await,
            Err(LinkError::Unreachable)
        ),
        "call_each_node must refuse a clustered roster with unresolved hosts instead of omitting them"
    );
}

#[compio::test]
async fn given_a_clustered_roster_with_zero_tcp_port_when_calling_each_node_should_refuse_incomplete_roster()
 {
    let listed = Rc::new(RefCell::new(Vec::new()));
    let roster_of = Rc::clone(&listed);
    let peer = FakePeer::start(move |request| {
        (request.code == GET_CLUSTER_METADATA_CODE)
            .then(|| Answer::Payload(roster_of.borrow().clone()))
    })
    .await;
    let port = peer.address.port();
    let nodes = vec![
        ClusterNodeResponse {
            replica_id: 0,
            name: "node-a".to_string(),
            ip: "127.0.0.1".to_string(),
            tcp_port: port,
            quic_port: 0,
            http_port: 0,
            websocket_port: 0,
            role: 0,
            status: 0,
        },
        ClusterNodeResponse {
            replica_id: 1,
            name: "node-b".to_string(),
            ip: "127.0.0.1".to_string(),
            tcp_port: 0,
            quic_port: 0,
            http_port: 0,
            websocket_port: 0,
            role: 1,
            status: 0,
        },
    ];
    *listed.borrow_mut() = ClusterMetadataResponse {
        name: "peer".to_string(),
        nodes,
    }
    .to_bytes()
    .to_vec();
    let link = link_to(&peer);
    link.connect().await.unwrap();

    assert!(matches!(
        link.call_each_node::<_, Text>(GET_GEO_POSITIONS_CODE, |_| text("ask"))
            .await,
        Err(LinkError::Unreachable)
    ));
}

#[compio::test]
async fn given_a_roster_with_reassigned_ids_when_refreshed_should_close_only_the_changed_connections()
 {
    let listed = Rc::new(RefCell::new(Vec::new()));
    let roster_of = Rc::clone(&listed);
    let leader = FakePeer::start(move |request| match request.code {
        GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&roster_of.borrow(), 0))),
        _ => echo_streams(request),
    })
    .await;
    let first = FakePeer::start(echo_streams).await;
    let second = FakePeer::start(echo_streams).await;
    listed
        .borrow_mut()
        .extend([leader.address, first.address, second.address]);
    let link = link_to(&leader);
    let replies = link
        .call_each_node::<_, Text>(GET_STREAMS_CODE, |_| text("ask"))
        .await
        .unwrap();
    assert_eq!(replies.len(), 3);
    assert!(replies.iter().all(|(_, reply)| reply.is_ok()));
    assert!(link.nodes().iter().all(|node| node.is_connected));
    listed.borrow_mut().swap(1, 2);
    link.refresh_nodes().await.unwrap();
    let nodes = link.nodes();
    assert!(nodes[0].is_connected);
    assert_eq!(nodes[1].replica_id, Some(2));
    assert_eq!(nodes[2].replica_id, Some(1));
    assert!(nodes[1..].iter().all(|node| !node.is_connected));
}

#[compio::test]
async fn given_a_roster_that_drops_or_moves_a_node_when_refreshed_should_forget_its_old_address() {
    let listed = Rc::new(RefCell::new(Vec::new()));
    let roster_of = Rc::clone(&listed);
    let peer = FakePeer::start(move |request| {
        (request.code == GET_CLUSTER_METADATA_CODE)
            .then(|| Answer::Payload(roster(&roster_of.borrow(), 0)))
    })
    .await;
    let elsewhere = |port_offset: u16| SocketAddr::new(peer.address.ip(), 1 + port_offset);
    *listed.borrow_mut() = vec![peer.address, elsewhere(1), elsewhere(2)];
    let link = link_to(&peer);
    link.connect().await.unwrap();
    assert_eq!(link.nodes().len(), 3);

    *listed.borrow_mut() = vec![peer.address, elsewhere(1), elsewhere(3)];
    link.refresh_nodes().await.unwrap();
    *listed.borrow_mut() = vec![peer.address, elsewhere(4)];
    link.refresh_nodes().await.unwrap();

    let known: Vec<(SocketAddr, Option<u8>)> = link
        .nodes()
        .iter()
        .map(|node| (node.address, node.replica_id))
        .collect();
    assert_eq!(known, [(peer.address, Some(0)), (elsewhere(4), Some(1))]);
}

#[compio::test]
async fn given_a_roster_without_the_seed_when_refreshed_should_keep_the_seed_to_reach_the_cluster()
{
    let listed = Rc::new(RefCell::new(Vec::new()));
    let roster_of = Rc::clone(&listed);
    let peer = FakePeer::start(move |request| {
        (request.code == GET_CLUSTER_METADATA_CODE)
            .then(|| Answer::Payload(roster(&roster_of.borrow(), 0)))
    })
    .await;
    let elsewhere = |port_offset: u16| SocketAddr::new(peer.address.ip(), 1 + port_offset);
    *listed.borrow_mut() = vec![elsewhere(1), elsewhere(2)];
    let link = link_to(&peer);

    link.connect().await.unwrap();

    let known: Vec<(SocketAddr, Option<u8>)> = link
        .nodes()
        .iter()
        .map(|node| (node.address, node.replica_id))
        .collect();
    assert_eq!(
        known,
        [
            (peer.address, None),
            (elsewhere(1), Some(0)),
            (elsewhere(2), Some(1)),
        ]
    );
}

#[compio::test]
async fn given_a_cut_batch_when_fetched_should_decode_each_record_and_join_the_pieces() {
    let peer = FakePeer::start(cut_batch_peer).await;
    let link = link_to(&peer);

    assert_cut_batch_is_joined(&link).await;

    let fetches = peer.with_code(FETCH_MESSAGES_CODE);
    assert_eq!(fetches.len(), 2);
    assert_eq!(fetches[0].header.minimum_metadata_op, 4);
    let sent = FetchMessagesRequest::decode_from(&fetches[0].payload).unwrap();
    sent.validate().unwrap();
    assert_eq!(sent.wait_us, 250_000);
    assert_eq!(sent.request_timeout_us, 250_000 + 1_000_000);
    assert_eq!(
        (sent.min_count, sent.count, sent.max_bytes),
        (1, 100, 1 << 20)
    );
    assert_eq!(sent.targets.len(), 2);
    assert_eq!(sent.targets[0].incarnation, INCARNATION);
    // The refused partition lost its route, the read one kept it.
    assert_eq!(peer.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 2);
    link.partition_route(&partition(0)).await.unwrap();
    // The peer still names the primary that refused, in the same view.
    assert!(matches!(
        link.partition_route(&partition(1)).await,
        Err(LinkError::NotPrimary)
    ));
    assert_eq!(peer.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 3);
}

#[compio::test]
async fn given_a_refused_fetch_when_the_session_changes_before_all_replies_should_keep_the_new_route()
 {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let listed = Rc::clone(&addresses);
    let first = FakePeer::start(move |request| match request.code {
        GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&listed.borrow(), 0))),
        GET_PARTITION_EPOCH_ROUTE_CODE => {
            let query = GetPartitionRouteRequest::decode_from(&request.payload).unwrap();
            Some(route(1, u8::try_from(query.partition_id).unwrap()))
        }
        FETCH_MESSAGES_CODE => Some(fetch_reply(vec![section(
            0,
            IggyError::NotPrimary.as_code(),
            0,
            0,
            &[],
        )])),
        GET_STREAMS_CODE if request.header.session == 100 => {
            Some(Answer::Evict(EvictionReason::NoSession))
        }
        _ => echo_streams(request),
    })
    .await;
    let second =
        FakePeer::start(|request| (request.code == FETCH_MESSAGES_CODE).then_some(Answer::Silent))
            .await;
    addresses
        .borrow_mut()
        .extend([first.address, second.address]);
    let link = link_to(&first);
    let request = fetch_of(&[(0, 0), (1, 0)]);
    let (result, ()) = futures::join!(link.fetch(&request), async {
        compio::time::timeout(Duration::from_secs(1), async {
            while first.with_code(FETCH_MESSAGES_CODE).is_empty()
                || second.with_code(FETCH_MESSAGES_CODE).is_empty()
            {
                compio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        let session = link.session().unwrap();
        link.send(GET_STREAMS_CODE, &text("ask")).await.unwrap();
        assert_ne!(link.session(), Some(session));
        link.partition_route(&partition(0)).await.unwrap();
        addresses.borrow_mut().truncate(1);
        link.refresh_nodes().await.unwrap();
    });
    let fetched = result.unwrap();
    assert!(matches!(fetched[0].status, Err(LinkError::NotPrimary)));
    assert!(matches!(fetched[1].status, Err(LinkError::ConnectionLost)));
    link.partition_route(&partition(0)).await.unwrap();
    assert_eq!(first.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 3);
}

#[compio::test]
async fn given_a_refused_fetch_when_fetched_should_fail_every_partition_alike() {
    let peer = FakePeer::start(|request| match request.code {
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route(1, 0)),
        FETCH_MESSAGES_CODE => Some(Answer::Status(IggyError::Unauthorized)),
        _ => None,
    })
    .await;
    let link = link_to(&peer);

    let partitions = link.fetch(&fetch_of(&[(0, 0), (1, 7)])).await.unwrap();

    assert_eq!(partitions.len(), 2);
    for (partition, partition_id) in partitions.iter().zip([0, 1]) {
        assert_eq!(partition.partition_id, partition_id);
        assert!(matches!(
            partition.status,
            Err(LinkError::Permission(IggyError::Unauthorized))
        ));
        assert!(partition.batches.is_empty());
    }
}

#[compio::test]
async fn given_a_reply_without_a_section_of_a_partition_when_fetched_should_report_it_not_read() {
    let peer = FakePeer::start(|request| match request.code {
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route(1, 0)),
        FETCH_MESSAGES_CODE => {
            let records = batch_record(TEST_PARTITION, 0, 0, &["a"]);
            Some(fetch_reply(vec![section(0, 0, 0, 1, &records)]))
        }
        _ => None,
    })
    .await;
    let link = link_to(&peer);

    let partitions = link.fetch(&fetch_of(&[(0, 0), (1, 4)])).await.unwrap();

    assert_eq!(partitions.len(), 2);
    assert!(partitions[0].status.is_ok());
    assert_eq!(partitions[0].batches.len(), 1);
    assert_eq!(partitions[1].partition_id, 1);
    assert!(
        matches!(partitions[1].status, Err(LinkError::NotRead)),
        "{:?}",
        partitions[1].status
    );
    assert!(partitions[1].batches.is_empty());
    link.partition_route(&partition(1)).await.unwrap();
    assert_eq!(
        peer.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(),
        2,
        "a partition that was not read keeps its route"
    );
}

fn history_route(incarnation: u64, view: u32, primary_replica: u8) -> Vec<u8> {
    PartitionEpochRouteResponse {
        incarnation,
        metadata_op: 3,
        view,
        partitions_count: 2,
        primary_replica,
        configuration_epoch: 0,
    }
    .to_bytes()
    .to_vec()
}

/// Two nodes of a cluster led by replica 0. Each answers a route lookup with
/// its entry of `routes`, and a fetch with a record when its entry of
/// `serves` is set, else as fenced.
async fn nodes_with_routes(routes: [Vec<u8>; 2], serves: [bool; 2]) -> ([FakePeer; 2], PeerLink) {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let start = |route: Vec<u8>, serves: bool| {
        let addresses = Rc::clone(&addresses);
        FakePeer::start(move |request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&addresses.borrow(), 0))),
            GET_PARTITION_EPOCH_ROUTE_CODE => Some(Answer::Payload(route.clone())),
            FETCH_MESSAGES_CODE if serves => {
                let records = batch_record(TEST_PARTITION, 0, 0, &["a"]);
                Some(fetch_reply(vec![section(0, 0, 0, 1, &records)]))
            }
            FETCH_MESSAGES_CODE => Some(fetch_reply(vec![section(
                0,
                IggyError::HistoryUnavailable.as_code(),
                0,
                0,
                &[],
            )])),
            _ => None,
        })
    };
    let [first_route, second_route] = routes;
    let nodes = [
        start(first_route, serves[0]).await,
        start(second_route, serves[1]).await,
    ];
    addresses
        .borrow_mut()
        .extend(nodes.iter().map(|node| node.address));
    let link = link_to(&nodes[0]);
    (nodes, link)
}

fn fetch_of_incarnation(incarnation: u64) -> FetchRequest {
    let mut request = fetch_of(&[(0, 0)]);
    request.targets[0].incarnation = Some(incarnation);
    request
}

#[compio::test]
async fn given_a_replica_that_fenced_a_fetch_when_fetched_again_should_ask_another_node_for_the_route_first()
 {
    // The leader lags the create of the topic: it still names itself the
    // primary of an older view, and fences the read of the new incarnation.
    let ([lagging, current], link) = nodes_with_routes(
        [
            history_route(INCARNATION, 1, 0),
            history_route(INCARNATION, 2, 1),
        ],
        [false, true],
    )
    .await;
    let request = fetch_of_incarnation(INCARNATION);
    let fenced = link.fetch(&request).await.unwrap();
    assert!(
        matches!(fenced[0].status, Err(LinkError::Fenced)),
        "{:?}",
        fenced[0].status
    );

    let read = link.fetch(&request).await.unwrap();

    assert!(read[0].status.is_ok(), "{:?}", read[0].status);
    assert_eq!(read[0].batches.len(), 1);
    assert_eq!(lagging.with_code(FETCH_MESSAGES_CODE).len(), 1);
    assert_eq!(lagging.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 1);
    assert_eq!(current.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 1);
    assert_eq!(current.with_code(FETCH_MESSAGES_CODE).len(), 1);
}

#[compio::test]
async fn given_a_node_that_names_another_incarnation_when_fetching_one_should_take_the_route_of_a_node_that_names_it()
 {
    let ([lagging, current], link) = nodes_with_routes(
        [
            history_route(INCARNATION - 1, 1, 0),
            history_route(INCARNATION, 1, 1),
        ],
        [false, true],
    )
    .await;

    let read = link
        .fetch(&fetch_of_incarnation(INCARNATION))
        .await
        .unwrap();

    assert!(read[0].status.is_ok(), "{:?}", read[0].status);
    assert_eq!(lagging.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 1);
    assert!(lagging.with_code(FETCH_MESSAGES_CODE).is_empty());
    assert_eq!(current.with_code(FETCH_MESSAGES_CODE).len(), 1);
    let route = link.partition_route(&partition(0)).await.unwrap();
    assert_eq!((route.incarnation, route.primary_replica), (INCARNATION, 1));
}

#[compio::test]
async fn given_a_recreated_partition_when_fetching_the_old_incarnation_should_send_the_read_for_the_peer_to_fence()
 {
    let ([primary, backup], link) = nodes_with_routes(
        [
            history_route(INCARNATION + 1, 1, 0),
            history_route(INCARNATION + 1, 1, 0),
        ],
        [false, true],
    )
    .await;

    let read = link
        .fetch(&fetch_of_incarnation(INCARNATION))
        .await
        .unwrap();

    assert!(
        matches!(read[0].status, Err(LinkError::Fenced)),
        "{:?}",
        read[0].status
    );
    assert_eq!(backup.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 1);
    assert!(backup.with_code(FETCH_MESSAGES_CODE).is_empty());
    let fetches = primary.with_code(FETCH_MESSAGES_CODE);
    assert_eq!(fetches.len(), 1);
    let sent = FetchMessagesRequest::decode_from(&fetches[0].payload).unwrap();
    assert_eq!(sent.targets[0].incarnation, INCARNATION);
}

#[compio::test]
async fn given_a_partition_whose_node_cannot_be_reached_when_fetched_should_name_only_the_nodes_its_reads_reached()
 {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let listed = Rc::clone(&addresses);
    let peer = FakePeer::start(move |request| match request.code {
        GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&listed.borrow(), 0))),
        GET_PARTITION_EPOCH_ROUTE_CODE => {
            let query = GetPartitionRouteRequest::decode_from(&request.payload).unwrap();
            Some(route(1, u8::try_from(query.partition_id).unwrap()))
        }
        FETCH_MESSAGES_CODE => {
            let records = batch_record(TEST_PARTITION, 0, 0, &["a"]);
            Some(fetch_reply(vec![section(0, 0, 0, 1, &records)]))
        }
        _ => None,
    })
    .await;
    // Nothing listens at the address of the second node once the listener
    // that drew its port is gone.
    let closed = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap();
    addresses.borrow_mut().extend([peer.address, closed]);
    let link = link_to(&peer);

    let served = link
        .fetch_served(&fetch_of(&[(0, 0), (1, 0)]))
        .await
        .unwrap();

    assert_eq!(served.len(), 2);
    assert!(served[0].partition.status.is_ok());
    assert_eq!(served[0].node, Some(peer.address));
    assert!(served[1].partition.status.is_err());
    assert_eq!(
        served[1].node, None,
        "no read of the second partition reached its node"
    );
}

#[compio::test]
async fn given_a_peer_that_stays_behind_the_session_when_binding_should_start_a_new_session() {
    let closed = Cell::new(false);
    let behind_binds = Rc::new(Cell::new(0_u32));
    let behind_counter = Rc::clone(&behind_binds);
    let peer = FakePeer::start(move |request| match request.code {
        GET_STREAMS_CODE if !closed.replace(true) => Some(Answer::Close),
        BIND_SESSION_CODE if request.connection > 0 && behind_counter.get() < 3 => {
            behind_counter.set(behind_counter.get() + 1);
            Some(Answer::Status(IggyError::TransientNotAccepted))
        }
        _ => echo_streams(request),
    })
    .await;
    let link = link_to(&peer);

    link.send(GET_STREAMS_CODE, &text("ask")).await.unwrap();

    assert_eq!(behind_binds.get(), 3);
    let registrations = peer.with_operation(Operation::Register);
    assert_eq!(registrations.len(), 2);
    assert_ne!(
        registrations[0].header.client,
        registrations[1].header.client
    );
    let calls = peer.with_code(GET_STREAMS_CODE);
    assert_eq!(calls[1].header.session, 101);
    assert_eq!(calls[1].header.client, registrations[1].header.client);
}

#[compio::test]
async fn given_a_fetch_the_caller_left_when_dropped_should_cancel_it_on_the_peer() {
    let peer = FakePeer::start(|request| match request.code {
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route(1, 0)),
        FETCH_MESSAGES_CODE => Some(Answer::Silent),
        _ => None,
    })
    .await;
    let link = link_to(&peer);
    link.partition_route(&partition(0)).await.unwrap();

    let left =
        compio::time::timeout(Duration::from_millis(100), link.fetch(&fetch_of(&[(0, 0)]))).await;
    compio::time::sleep(Duration::from_millis(100)).await;

    assert!(left.is_err());
    let fetches = peer.with_code(FETCH_MESSAGES_CODE);
    let cancellations = peer.with_code(CANCEL_DEFERRED_REQUEST_CODE);
    assert_eq!((fetches.len(), cancellations.len()), (1, 1));
    assert_eq!(cancellations[0].header.request, fetches[0].header.request);
}

#[compio::test]
async fn given_an_idle_connection_when_time_passes_should_send_pings() {
    let peer = FakePeer::start(|_| None).await;
    let link = link_to(&peer);
    link.connect().await.unwrap();

    compio::time::sleep(Duration::from_millis(450)).await;

    assert!(peer.with_code(PING_CODE).len() >= 2);
    assert!(link.nodes()[0].is_connected);
}

#[compio::test]
async fn given_a_peer_that_stops_answering_when_time_passes_should_drop_the_connection() {
    let peer =
        FakePeer::start(|request| (request.code == PING_CODE).then_some(Answer::Silent)).await;
    let link = link_to(&peer);
    link.connect().await.unwrap();
    assert!(link.nodes()[0].is_connected);

    // Two keepalive intervals and the request timeout, with room.
    compio::time::sleep(Duration::from_millis(1_200)).await;

    assert!(!link.nodes()[0].is_connected);
    link.connect().await.unwrap();
    assert_eq!(peer.connections(), 2);
}

#[compio::test]
async fn given_limits_the_peer_would_refuse_when_fetched_should_not_send_the_request() {
    let peer = FakePeer::start(|request| {
        (request.code == GET_PARTITION_EPOCH_ROUTE_CODE).then(|| route(1, 0))
    })
    .await;
    let link = link_to(&peer);
    let mut request = fetch_of(&[(0, 0)]);
    request.min_count = 0;

    let partitions = link.fetch(&request).await.unwrap();
    request.targets.clear();
    let no_targets = link.fetch(&request).await;

    assert!(matches!(
        partitions[0].status,
        Err(LinkError::InvalidRequest(_))
    ));
    assert!(matches!(no_targets, Err(LinkError::InvalidRequest(_))));
    assert!(peer.with_code(FETCH_MESSAGES_CODE).is_empty());
}

#[compio::test]
async fn given_a_tls_peer_when_fetched_should_verify_it_and_decode_the_records() {
    let certificate = rcgen::generate_simple_self_signed(vec!["localhost".to_owned()]).unwrap();
    let mut ca_file = tempfile::NamedTempFile::new().unwrap();
    ca_file
        .write_all(certificate.cert.pem().as_bytes())
        .unwrap();
    message_bus::transports::tls::install_default_crypto_provider();
    let server = message_bus::transports::tls::server_config_builder()
        .expect("server config builder")
        .with_no_client_auth()
        .with_single_cert(
            vec![CertificateDer::from(certificate.cert.der().to_vec())],
            PrivateKeyDer::try_from(certificate.signing_key.serialize_der()).unwrap(),
        )
        .unwrap();
    let peer = FakePeer::start_at(
        "127.0.0.1:0".parse().unwrap(),
        Some(Arc::new(server)),
        cut_batch_peer,
    )
    .await;
    let mut trusted = settings(vec![peer.address]);
    trusted.tls = Some(PeerTlsSettings {
        ca_file: Some(ca_file.path().to_path_buf()),
        domain: Some("localhost".to_string()),
    });
    let mut wrong_name = trusted.clone();
    wrong_name.tls = Some(PeerTlsSettings {
        ca_file: Some(ca_file.path().to_path_buf()),
        domain: Some("another.example".to_string()),
    });

    // Without a domain the certificate is checked against the name the
    // node is listed under.
    let mut by_host = trusted.clone();
    by_host.tls = Some(PeerTlsSettings {
        ca_file: Some(ca_file.path().to_path_buf()),
        domain: None,
    });
    by_host.host_addresses = vec![("localhost".to_string(), peer.address.ip())];
    let mut by_wrong_host = by_host.clone();
    by_wrong_host.host_addresses = vec![("another.example".to_string(), peer.address.ip())];
    // A seed reached at another address of its name than the first.
    let mut by_second_address = by_host.clone();
    by_second_address.host_addresses = vec![
        ("localhost".to_string(), "127.0.0.2".parse().unwrap()),
        ("localhost".to_string(), peer.address.ip()),
    ];

    let trusted = PeerLink::new(trusted).unwrap();
    assert!(trusted.session().is_none());
    assert_cut_batch_is_joined(&trusted).await;
    let session = trusted.session();
    assert!(session.is_some());
    trusted.connect().await.unwrap();
    assert_eq!(trusted.session(), session);
    let refused = PeerLink::new(wrong_name).unwrap().connect().await;
    let named = PeerLink::new(by_host).unwrap().connect().await;
    let misnamed = PeerLink::new(by_wrong_host).unwrap().connect().await;
    let named_second = PeerLink::new(by_second_address).unwrap().connect().await;

    assert!(matches!(refused, Err(LinkError::Unreachable)));
    assert!(named.is_ok());
    assert!(named_second.is_ok(), "{named_second:?}");
    assert!(matches!(misnamed, Err(LinkError::Unreachable)));
}

#[compio::test]
async fn given_a_capable_peer_when_connected_should_negotiate_routes_by_epoch_and_use_command_110()
{
    let peer = FakePeer::start(|request| match request.code {
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(epoch_route(2, 4, 0)),
        GET_PARTITION_ROUTE_CODE => Some(Answer::Status(IggyError::EpochRoutesRequired)),
        _ => None,
    })
    .await;
    let link = link_to(&peer);

    let resolved = link.partition_route(&partition(0)).await.unwrap();
    assert_eq!(resolved.configuration_epoch, 2);
    assert_eq!(resolved.view, 4);

    let registrations = peer.with_operation(Operation::Register);
    assert_eq!(registrations.len(), 1);
    let (reg_ver, _) = ClientVersionInfo::decode(&registrations[0].payload).unwrap();
    assert_eq!(reg_ver.protocol_version, IGGY_PROTOCOL_VERSION_MIN);

    let binds = peer.with_code(BIND_SESSION_CODE);
    assert_eq!(binds.len(), 1);
    let bind_req = BindSessionRequest::decode_from(&binds[0].payload).unwrap();
    assert_eq!(
        bind_req.version_info.protocol_version,
        IGGY_PROTOCOL_VERSION | ROUTES_BY_EPOCH
    );
    assert_eq!(peer.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 1);
    assert!(peer.with_code(GET_PARTITION_ROUTE_CODE).is_empty());
}

#[compio::test]
async fn given_a_legacy_peer_when_connected_should_stay_on_static_routes_105() {
    let peer = FakePeer::start(|request| {
        if request.header.operation == Operation::Register {
            return Some(Answer::Payload(
                LoginRegisterResponse {
                    user_id: TEST_USER,
                    session: 100,
                    server_protocol_version: IGGY_PROTOCOL_VERSION_MIN,
                    server_version: WireName::new("legacy").unwrap(),
                }
                .to_bytes()
                .to_vec(),
            ));
        }
        match request.code {
            GET_PARTITION_ROUTE_CODE => Some(static_route(3, 0)),
            GET_PARTITION_EPOCH_ROUTE_CODE => Some(Answer::Status(IggyError::InvalidCommand)),
            _ => None,
        }
    })
    .await;
    let link = link_to(&peer);

    let resolved = link.partition_route(&partition(0)).await.unwrap();
    assert_eq!(resolved.configuration_epoch, 0);
    assert_eq!(resolved.view, 3);
    assert!(peer.with_code(BIND_SESSION_CODE).is_empty());
    assert_eq!(peer.with_code(GET_PARTITION_ROUTE_CODE).len(), 1);
    assert!(peer.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).is_empty());
}

#[compio::test]
async fn given_a_moved_partition_to_newly_added_replica_with_lower_view_when_fetched_should_discover_and_serve()
 {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let moved = Rc::new(Cell::new(false));
    let node = |replica: u8| {
        let addresses = Rc::clone(&addresses);
        let moved = Rc::clone(&moved);
        move |request: &Request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&addresses.borrow(), 0))),
            GET_PARTITION_EPOCH_ROUTE_CODE => {
                if moved.get() {
                    // Epoch 1 starts at view 0, lower than epoch 0's view 5.
                    Some(epoch_route(1, 0, 2))
                } else {
                    Some(epoch_route(0, 5, 0))
                }
            }
            FETCH_MESSAGES_CODE => {
                if (!moved.get() && replica == 0) || (moved.get() && replica == 2) {
                    let payload = if moved.get() { "after" } else { "before" };
                    let offset = u64::from(moved.get());
                    let records = batch_record(TEST_PARTITION, offset, 0, &[payload]);
                    Some(fetch_reply(vec![section(
                        0,
                        0,
                        offset,
                        offset + 1,
                        &records,
                    )]))
                } else {
                    Some(fetch_reply(vec![section(
                        0,
                        IggyError::NotPrimary.as_code(),
                        0,
                        0,
                        &[],
                    )]))
                }
            }
            _ => None,
        }
    };
    let n0 = FakePeer::start(node(0)).await;
    let n1 = FakePeer::start(node(1)).await;
    let n2 = FakePeer::start(node(2)).await;
    addresses.borrow_mut().extend([n0.address, n1.address]);
    let link = link_to(&n0);

    let before = link.fetch(&fetch_of(&[(0, 0)])).await.unwrap();
    assert!(before[0].status.is_ok());

    // Partition moves to replica 2 (newly added to roster) at epoch 1, view 0.
    moved.set(true);
    addresses.borrow_mut().push(n2.address);
    let refused = link.fetch(&fetch_of(&[(0, 1)])).await.unwrap();
    assert!(matches!(refused[0].status, Err(LinkError::NotPrimary)));

    // Next fetch resolves epoch 1, view 0 -> discovers replica 2 via roster refresh and fetches it.
    let after = link.fetch(&fetch_of(&[(0, 1)])).await.unwrap();
    assert!(after[0].status.is_ok(), "{:?}", after[0].status);
    assert_eq!(after[0].next_offset, 2);
    assert_eq!(n2.with_code(FETCH_MESSAGES_CODE).len(), 1);
    let resolved = link.partition_route(&partition(0)).await.unwrap();
    assert_eq!(
        (
            resolved.configuration_epoch,
            resolved.view,
            resolved.primary_replica
        ),
        (1, 0, 2)
    );
}

#[compio::test]
async fn given_a_slow_lookup_when_resolving_a_batch_should_give_the_next_partition_its_own_deadline()
 {
    let first = Cell::new(true);
    let peer = FakePeer::start(move |request| match request.code {
        GET_PARTITION_EPOCH_ROUTE_CODE if first.replace(false) => Some(Answer::Silent),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(route(1, 0)),
        _ => None,
    })
    .await;
    let routes = link_to(&peer)
        .partition_routes([partition(0), partition(1)])
        .await;
    assert!(matches!(routes[0], Err(LinkError::Timeout)));
    assert_eq!(routes[1].as_ref().unwrap().primary_replica, 0);
    assert_eq!(peer.with_code(GET_CLUSTER_METADATA_CODE).len(), 1);
}

#[compio::test]
async fn given_a_cold_roster_when_a_batch_misses_should_confirm_the_leader_on_retry() {
    let peer = FakePeer::start(|request| {
        (request.code == GET_PARTITION_EPOCH_ROUTE_CODE).then(|| {
            Answer::Status(IggyError::TopicIdNotFound(
                Identifier::numeric(1).unwrap(),
                Identifier::numeric(2).unwrap(),
            ))
        })
    })
    .await;
    let link = link_to(&peer);
    let first = link.partition_routes((0..2).map(partition)).await;
    assert!(
        first
            .iter()
            .all(|route| matches!(route, Err(LinkError::NotPrimary)))
    );
    let confirmed = link.partition_routes((0..2).map(partition)).await;
    assert!(confirmed.iter().all(|route| matches!(
        route,
        Err(LinkError::Rejected(IggyError::TopicIdNotFound(..)))
    )));
    assert_eq!(peer.with_code(GET_CLUSTER_METADATA_CODE).len(), 2);
}

#[compio::test]
async fn given_a_stale_leader_when_a_topic_is_missing_should_check_the_new_leader() {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let roster_addresses = Rc::clone(&addresses);
    let leader = Cell::new(0);
    let first = FakePeer::start(move |request| match request.code {
        GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(
            &roster_addresses.borrow(),
            leader.get(),
        ))),
        GET_PARTITION_EPOCH_ROUTE_CODE => {
            leader.set(1);
            Some(Answer::Status(IggyError::TopicIdNotFound(
                Identifier::numeric(1).unwrap(),
                Identifier::numeric(2).unwrap(),
            )))
        }
        _ => None,
    })
    .await;
    let second = FakePeer::start(|request| {
        (request.code == GET_PARTITION_EPOCH_ROUTE_CODE).then(|| epoch_route(2, 1, 1))
    })
    .await;
    addresses
        .borrow_mut()
        .extend([first.address, second.address]);
    let link = link_to(&first);
    let routes = link.partition_routes([partition(0)]).await;
    assert_eq!(routes[0].as_ref().unwrap().primary_replica, 1);
    assert_eq!(first.with_code(GET_CLUSTER_METADATA_CODE).len(), 1);
    let resolved = link.partition_route(&partition(1)).await.unwrap();
    assert_eq!(resolved.primary_replica, 1);
    assert_eq!(resolved.configuration_epoch, 2);
    assert_eq!(first.with_code(GET_CLUSTER_METADATA_CODE).len(), 2);
    assert_eq!(second.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 2);
}

#[compio::test]
async fn given_a_legacy_peer_when_epoch_routes_become_required_should_register_again() {
    let legacy = Cell::new(true);
    let peer = FakePeer::start(move |request| {
        if request.header.operation == Operation::Register && legacy.replace(false) {
            return Some(Answer::Payload(
                LoginRegisterResponse {
                    user_id: TEST_USER,
                    session: 91,
                    server_protocol_version: IGGY_PROTOCOL_VERSION_MIN,
                    server_version: WireName::new("legacy").unwrap(),
                }
                .to_bytes()
                .to_vec(),
            ));
        }
        match request.code {
            GET_PARTITION_ROUTE_CODE => Some(Answer::Status(IggyError::EpochRoutesRequired)),
            GET_PARTITION_EPOCH_ROUTE_CODE => Some(epoch_route(1, 0, 0)),
            _ => None,
        }
    })
    .await;
    let link = link_to(&peer);
    link.connect().await.unwrap();
    let old_session = link.session().unwrap();
    assert!(matches!(
        link.partition_route(&partition(0)).await,
        Err(LinkError::NotPrimary)
    ));
    let route = link.partition_route(&partition(0)).await.unwrap();
    assert_eq!(route.configuration_epoch, 1);
    assert_ne!(link.session(), Some(old_session));
    assert_eq!(peer.with_operation(Operation::Register).len(), 2);
    assert_eq!(peer.with_code(GET_PARTITION_ROUTE_CODE).len(), 1);
    assert_eq!(peer.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).len(), 1);
}

#[compio::test]
async fn given_mixed_protocol_limits_when_binding_a_backup_should_keep_the_epoch_leader() {
    let addresses = Rc::new(RefCell::new(Vec::new()));
    let listed = Rc::clone(&addresses);
    let primary = FakePeer::start(move |request| match request.code {
        GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&listed.borrow(), 0))),
        GET_PARTITION_EPOCH_ROUTE_CODE => Some(epoch_route(1, 2, 0)),
        _ => echo_streams(request),
    })
    .await;
    let legacy = FakePeer::start(|request| match request.code {
        BIND_SESSION_CODE => Some(Answer::Payload(
            LoginRegisterResponse {
                user_id: TEST_USER,
                session: request.header.session,
                server_protocol_version: IGGY_PROTOCOL_VERSION_MIN,
                server_version: WireName::new("legacy").unwrap(),
            }
            .to_bytes()
            .to_vec(),
        )),
        _ => echo_streams(request),
    })
    .await;
    addresses
        .borrow_mut()
        .extend([primary.address, legacy.address]);
    let link = link_to(&primary);
    for _ in 0..2 {
        let replies = link
            .call_each_node::<_, Text>(GET_STREAMS_CODE, |_| text("ask"))
            .await
            .unwrap();
        assert_eq!(replies.len(), 2);
        assert!(replies.iter().all(|(_, result)| result.is_ok()));
    }
    assert_eq!(
        link.partition_route(&partition(0))
            .await
            .unwrap()
            .configuration_epoch,
        1
    );
    assert_eq!(primary.with_code(BIND_SESSION_CODE).len(), 1);
    assert_eq!(legacy.with_code(BIND_SESSION_CODE).len(), 2);
}

#[compio::test]
async fn given_a_peer_with_a_lower_protocol_when_reconnecting_should_bind_again_at_its_version() {
    let peer = FakePeer::start(|request| match request.code {
        GET_STREAMS_CODE if request.connection == 0 => Some(Answer::Close),
        BIND_SESSION_CODE if request.connection > 0 => Some(Answer::Payload(
            LoginRegisterResponse {
                user_id: TEST_USER,
                session: request.header.session,
                server_protocol_version: IGGY_PROTOCOL_VERSION_MIN,
                server_version: WireName::new("legacy").unwrap(),
            }
            .to_bytes()
            .to_vec(),
        )),
        GET_PARTITION_ROUTE_CODE => Some(static_route(3, 0)),
        _ => echo_streams(request),
    })
    .await;
    let link = link_to(&peer);
    link.connect().await.unwrap();
    let session = link.session().unwrap();
    let reply: Text = link.call(GET_STREAMS_CODE, &text("ask")).await.unwrap();
    assert_eq!(reply, text("streams"));
    assert_eq!(link.session(), Some(session));
    let versions: Vec<u32> = peer
        .with_code(BIND_SESSION_CODE)
        .into_iter()
        .filter(|request| request.connection > 0)
        .map(|request| {
            BindSessionRequest::decode_from(&request.payload)
                .unwrap()
                .version_info
                .protocol_version
        })
        .collect();
    assert_eq!(
        versions,
        [
            IGGY_PROTOCOL_VERSION | ROUTES_BY_EPOCH,
            IGGY_PROTOCOL_VERSION_MIN
        ]
    );
    assert_eq!(link.partition_route(&partition(0)).await.unwrap().view, 3);
    assert!(peer.with_code(GET_PARTITION_EPOCH_ROUTE_CODE).is_empty());
}

#[compio::test]
async fn given_nodes_bound_at_two_protocols_when_storing_a_link_position_should_name_the_generation_only_to_the_newer()
 {
    const GENERATION: u64 = (3 << 32) | 2;
    let addresses = Rc::new(RefCell::new(Vec::new()));
    // Partition 0 is led by replica 0, which binds at this build's protocol,
    // and partition 1 by replica 1, which binds at 0.12.7.
    let node = |legacy: bool| {
        let listed = Rc::clone(&addresses);
        move |request: &Request| match request.code {
            GET_CLUSTER_METADATA_CODE => Some(Answer::Payload(roster(&listed.borrow(), 0))),
            GET_PARTITION_EPOCH_ROUTE_CODE => {
                let query = GetPartitionRouteRequest::decode_from(&request.payload).unwrap();
                Some(epoch_route(0, 1, u8::try_from(query.partition_id).unwrap()))
            }
            BIND_SESSION_CODE if legacy => Some(Answer::Payload(
                LoginRegisterResponse {
                    user_id: TEST_USER,
                    session: request.header.session,
                    server_protocol_version: SUPERVISED_MIGRATION_PROTOCOL,
                    server_version: WireName::new("legacy").unwrap(),
                }
                .to_bytes()
                .to_vec(),
            )),
            _ if request.header.operation == Operation::StoreConsumerOffset => {
                Some(Answer::Payload(Vec::new()))
            }
            _ => None,
        }
    };
    let current = FakePeer::start(node(false)).await;
    let legacy = FakePeer::start(node(true)).await;
    addresses
        .borrow_mut()
        .extend([current.address, legacy.address]);
    let link = link_to(&current);

    for partition_id in [0, 1] {
        let target = PartitionTarget {
            key: partition(partition_id),
            incarnation: None,
            generation: TargetGeneration::Link(GENERATION),
        };
        link.send_partition(STORE_CONSUMER_OFFSET_CODE, &target, &text("offset"))
            .await
            .unwrap();
    }

    let generations = |peer: &FakePeer| -> Vec<u64> {
        peer.with_operation(Operation::StoreConsumerOffset)
            .iter()
            .map(|request| request.header.owner_generation)
            .collect()
    };
    assert_eq!(generations(&current), [GENERATION]);
    assert_eq!(
        generations(&legacy),
        [0],
        "a node on 0.12.7 refuses an external group store that names a generation"
    );
}
