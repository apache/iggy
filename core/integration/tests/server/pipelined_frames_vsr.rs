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

//! Frames a client pipelines on one connection, against the server (vsr). A
//! read held for the metadata frontier runs in its own task, so a frame sent
//! behind it on the same connection gets its reply first.
//!
//! The frames are hand-crafted on a raw TCP socket, because the SDK waits for
//! each reply before it sends the next frame.

use iggy::prelude::*;
use iggy_binary_protocol::codes::{
    FETCH_MESSAGES_CODE, GET_ME_CODE, GET_STREAM_CODE, PING_CODE, POLL_MESSAGES_CODE,
};
use iggy_binary_protocol::consensus::{Operation, ReplyHeader, result_code};
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::requests::messages::{
    FetchMessagesRequest, FetchMessagesTarget, PollMessagesRequest,
};
use iggy_binary_protocol::requests::streams::{CreateStreamRequest, GetStreamRequest};
use iggy_binary_protocol::responses::messages::poll_messages::PollMessagesResponseHeader;
use iggy_binary_protocol::responses::streams::GetStreamResponse;
use iggy_binary_protocol::{
    AckLevel, HEADER_SIZE, WireConsumer, WireDecode, WireEncode, WireIdentifier, WireName,
    WireOptions, WirePollingStrategy,
};
use iggy_common::{DeferredPollOptions, FetchedSection, MIN_TOPIC_SEGMENT_SIZE};
use integration::harness::{TestBinary, TestHarness};
use integration::iggy_harness;
use server_common::disk_io::direct_test_supported;

use crate::server::http_client::HttpClient;
use crate::server::raw_tcp::{
    connect, non_replicated_header, partition_context, read_reply, register_root, request_header,
    write_frame,
};
use crate::server::tiered_storage_fs::settled_metric;

/// The header validator requires a nonzero client id; the value is otherwise
/// free since nothing here reconnects.
const CLIENT_ID: u128 = 0x9_1BE;

/// No commit reaches this op, so a read that waits for it is held for its
/// whole budget and then fails retryable.
const UNREACHED_OP: u64 = u64::MAX;

const READ_REQUEST: u64 = 1;
const PING_REQUEST: u64 = 2;

#[iggy_harness]
async fn given_a_held_read_when_a_ping_follows_on_one_tcp_connection_should_answer_the_ping_first(
    harness: &TestHarness,
) {
    let mut stream = connect(harness).await;
    let session = register_root(&mut stream, CLIENT_ID).await;

    let mut read = non_replicated_header(CLIENT_ID, session, READ_REQUEST, GET_ME_CODE);
    read.minimum_metadata_op = UNREACHED_OP;
    write_frame(&mut stream, &read, &[]).await;
    let ping = non_replicated_header(CLIENT_ID, session, PING_REQUEST, PING_CODE);
    write_frame(&mut stream, &ping, &[]).await;

    let first = reply_header(&read_reply(&mut stream).await.0);
    assert_eq!(
        first.request, PING_REQUEST,
        "the ping must not wait for the held read"
    );
    assert_eq!(first.status, 0, "a served ping succeeds");
    let second = reply_header(&read_reply(&mut stream).await.0);
    assert_eq!(second.request, READ_REQUEST);
    assert_eq!(
        second.status,
        IggyError::TransientNotAccepted.as_code(),
        "a read held past its budget must fail retryable"
    );
}

fn reply_header(header: &[u8]) -> ReplyHeader {
    bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header)
        .expect("a Reply header decodes")
}

#[iggy_harness(cluster_nodes = 3)]
async fn given_a_pending_metadata_write_when_a_read_and_ping_follow_should_order_the_read_and_serve_ping(
    harness: &TestHarness,
) {
    const NAME: &str = "pipelined-created-stream";
    const CREATE: u64 = 1;
    const READ: u64 = 2;
    const PING: u64 = 3;
    let mut socket = connect(harness).await;
    let session = register_root(&mut socket, CLIENT_ID).await;
    for node in 1..harness.cluster_size() {
        signal_node(harness, node, libc::SIGSTOP);
    }
    let create = CreateStreamRequest {
        name: WireName::new(NAME).unwrap(),
        options: WireOptions::empty(),
    }
    .to_bytes();
    let header = request_header(
        Operation::CreateStream,
        CLIENT_ID,
        session,
        CREATE,
        create.len(),
    );
    write_frame(&mut socket, &header, &create).await;
    let read = GetStreamRequest {
        stream_id: WireIdentifier::named(NAME).unwrap(),
    }
    .to_bytes();
    let mut header = non_replicated_header(CLIENT_ID, session, READ, GET_STREAM_CODE);
    header.size = u32::try_from(HEADER_SIZE + read.len()).unwrap();
    write_frame(&mut socket, &header, &read).await;
    write_frame(
        &mut socket,
        &non_replicated_header(CLIENT_ID, session, PING, PING_CODE),
        &[],
    )
    .await;
    let first = reply_header(&read_reply(&mut socket).await.0);
    for node in 1..harness.cluster_size() {
        signal_node(harness, node, libc::SIGCONT);
    }
    assert_eq!(
        first.request, PING,
        "PING must bypass both the blocked write and its dependent read"
    );
    assert_eq!(first.status, 0);
    for _ in 0..2 {
        let (header, body) = read_reply(&mut socket).await;
        let reply = reply_header(&header);
        assert_eq!(reply.status, 0);
        match reply.request {
            CREATE => assert_eq!(result_code(&body), Some(0)),
            READ => assert_eq!(
                GetStreamResponse::decode_from(&body)
                    .unwrap()
                    .stream
                    .name
                    .as_str(),
                NAME
            ),
            request => panic!("unexpected reply {request}"),
        }
    }
}

#[iggy_harness(cluster_nodes = 1)]
async fn given_a_sealed_segment_when_two_clients_poll_a_dense_hit_should_send_the_same_record(
    harness: &mut TestHarness,
) {
    const PAYLOAD: usize = 128 * 1024;
    if !compio::runtime::Runtime::new()
        .unwrap()
        .block_on(direct_test_supported(&harness.node(0).data_path()))
    {
        return;
    }
    let client = harness.tcp_root_client().await.unwrap();
    let (stream, topic) = create_topic(&client, 1, Some(MIN_TOPIC_SEGMENT_SIZE.into())).await;
    for value in 0..=MIN_TOPIC_SEGMENT_SIZE / PAYLOAD as u64 {
        let mut messages = [IggyMessage::builder()
            .payload(vec![u8::try_from(value).unwrap(); PAYLOAD].into())
            .build()
            .unwrap()];
        client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(0),
                &mut messages,
            )
            .await
            .unwrap();
    }
    drop(client);
    harness.stop_node(0).unwrap();
    harness
        .node_mut(0)
        .add_env("IGGY_PARTITION_DISK_IO", "direct");
    harness.restart_server().await.unwrap();
    let client = harness.tcp_root_client().await.unwrap();
    let context = partition_context(&client, &stream, &topic, 0).await;
    let body = PollMessagesRequest {
        strategy: WirePollingStrategy::offset(0),
        auto_commit: false,
        ..next_poll()
    }
    .to_bytes();
    let mut first = None;
    for id in [CLIENT_ID, CLIENT_ID + 1] {
        let mut socket = connect(harness).await;
        let session = register_root(&mut socket, id).await;
        let mut header = non_replicated_header(id, session, READ_REQUEST, POLL_MESSAGES_CODE);
        header.size = u32::try_from(HEADER_SIZE + body.len()).unwrap();
        header.partition_incarnation = context.incarnation;
        header.minimum_metadata_op = context.metadata_op;
        write_frame(&mut socket, &header, &body).await;
        let (head, bytes) = read_reply(&mut socket).await;
        let reply = reply_header(&head);
        assert_eq!(reply.status, 0);
        assert_eq!(reply.client, id);
        let (prefix, start) = PollMessagesResponseHeader::decode(&bytes).unwrap();
        assert_eq!(prefix.partition_id, 0);
        assert_eq!(prefix.messages_count, 1);
        assert_eq!(prefix.context.incarnation, context.incarnation);
        assert!(prefix.context.metadata_op >= context.metadata_op);
        if let Some(previous) = &first {
            assert!(
                previous == &bytes[start..],
                "cache hit changed the encoded batch"
            );
        } else {
            first = Some(bytes[start..].to_vec());
        }
        let polled = PolledMessages::from_bytes(bytes.into(), &PollingStrategy::offset(0)).unwrap();
        assert_eq!(polled.messages.len(), 1);
        assert_eq!(polled.messages[0].header.offset, 0);
        assert_eq!(polled.messages[0].payload.as_ref(), vec![0; PAYLOAD]);
    }
    let http = HttpClient::login_root(harness).await;
    settled_metric(&http, "local_read_block_hits_total", |hits| hits > 0).await;
    // Only the second poll can send a leased view. Any copy between
    // cache lookup and the writer would lose the allocator's return handle.
    let sent = settled_metric(&http, "poll_tcp_borrow_bytes_total", |bytes| bytes > 0).await;
    assert_eq!(sent, first.unwrap().len() as u64);
    settled_metric(&http, "poll_cache_borrow_bytes_total", |bytes| {
        bytes >= sent
    })
    .await;
    settled_metric(&http, "poll_reply_charged_bytes_total", |bytes| {
        bytes > 2 * sent
    })
    .await;
    settled_metric(&http, "local_read_leased_bytes", |bytes| bytes >= sent).await;
}

#[iggy_harness(cluster_nodes = 1)]
async fn given_two_pipelined_next_polls_when_auto_committing_should_return_distinct_messages(
    harness: &mut TestHarness,
) {
    let context = seed_poll_messages(harness, 1).await;
    let mut socket = connect(harness).await;
    let session = register_root(&mut socket, CLIENT_ID).await;
    let body = next_poll().to_bytes();
    for request in 1..=2 {
        let mut header = non_replicated_header(CLIENT_ID, session, request, POLL_MESSAGES_CODE);
        header.size = u32::try_from(HEADER_SIZE + body.len()).unwrap();
        header.partition_incarnation = context.incarnation;
        header.minimum_metadata_op = context.metadata_op;
        write_frame(&mut socket, &header, &body).await;
    }
    for offset in 0..2 {
        let (header, body) = read_reply(&mut socket).await;
        let reply = reply_header(&header);
        assert_eq!(reply.status, 0);
        assert_eq!(reply.request, offset + 1);
        let polled = PolledMessages::from_bytes(body.into(), &PollingStrategy::next()).unwrap();
        assert_eq!(polled.messages.len(), 1);
        assert_eq!(polled.messages[0].header.offset, offset);
    }
}

#[iggy_harness(cluster_nodes = 1)]
async fn given_a_pipelined_poll_then_store_when_both_complete_should_preserve_consumer_progress(
    harness: &mut TestHarness,
) {
    let context = seed_poll_messages(harness, 1).await;
    let mut socket = connect(harness).await;
    let session = register_root(&mut socket, CLIENT_ID).await;
    let poll = next_poll();
    let body = poll.to_bytes();
    let mut header = non_replicated_header(CLIENT_ID, session, 1, POLL_MESSAGES_CODE);
    header.size = u32::try_from(HEADER_SIZE + body.len()).unwrap();
    header.partition_incarnation = context.incarnation;
    header.minimum_metadata_op = context.metadata_op;
    write_frame(&mut socket, &header, &body).await;
    let store = StoreConsumerOffsetRequest {
        consumer: poll.consumer,
        stream_id: poll.stream_id,
        topic_id: poll.topic_id,
        partition_id: Some(0),
        offset: 1,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    let mut header = request_header(
        Operation::StoreConsumerOffset,
        CLIENT_ID,
        session,
        2,
        store.len(),
    );
    header.partition_incarnation = context.incarnation;
    header.minimum_metadata_op = context.metadata_op;
    write_frame(&mut socket, &header, &store).await;
    let (header, body) = read_reply(&mut socket).await;
    let reply = reply_header(&header);
    assert_eq!(
        reply.request, 1,
        "the poll must finish before its following store"
    );
    assert_eq!(reply.status, 0);
    let polled = PolledMessages::from_bytes(body.into(), &PollingStrategy::next()).unwrap();
    assert_eq!(polled.messages.len(), 1);
    assert_eq!(polled.messages[0].header.offset, 0);
    let (header, _) = read_reply(&mut socket).await;
    let reply = reply_header(&header);
    assert_eq!(reply.request, 2);
    assert_eq!(reply.status, 0);
    let client = harness.tcp_root_client().await.unwrap();
    let stored = client
        .get_consumer_offset(
            &Consumer::new(Identifier::numeric(1).unwrap()),
            &Identifier::named(STREAM).unwrap(),
            &Identifier::named(TOPIC).unwrap(),
            Some(0),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.stored_offset, 1);
}

const STREAM: &str = "pipelined-stream";
const TOPIC: &str = "pipelined-topic";

#[iggy_harness(cluster_nodes = 1)]
async fn given_a_committing_fetch_when_a_store_follows_on_its_second_target_should_preserve_progress(
    harness: &mut TestHarness,
) {
    const FETCH_REQUEST: u64 = 1;
    const STORE_REQUEST: u64 = 2;
    const SECOND_PARTITION: u32 = 1;
    const STORED_OFFSET: u64 = 2;
    const FIRST_PARTITION_END: u64 = 3;
    let first_context = seed_poll_messages(harness, 2).await;
    let client = harness.tcp_root_client().await.unwrap();
    let stream = Identifier::named(STREAM).unwrap();
    let topic = Identifier::named(TOPIC).unwrap();
    let second_context = partition_context(&client, &stream, &topic, SECOND_PARTITION).await;
    let mut socket = connect(harness).await;
    let session = register_root(&mut socket, CLIENT_ID).await;
    let options = DeferredPollOptions::default();
    let poll = next_poll();
    let fetch = FetchMessagesRequest {
        consumer: poll.consumer,
        stream_id: poll.stream_id,
        topic_id: poll.topic_id,
        wait_us: 0,
        request_timeout_us: options.request_timeout.as_micros(),
        min_count: 1,
        count: 1,
        max_bytes: options.max_bytes,
        auto_commit: true,
        targets: [
            (0, FIRST_PARTITION_END, first_context),
            (SECOND_PARTITION, 0, second_context),
        ]
        .map(|(partition_id, offset, context)| FetchMessagesTarget {
            partition_id,
            strategy: WirePollingStrategy::offset(offset),
            max_bytes: options.max_bytes,
            incarnation: context.incarnation,
            owner_generation: context.owner_generation,
        })
        .into(),
    };
    let body = fetch.to_bytes();
    let mut header = non_replicated_header(CLIENT_ID, session, FETCH_REQUEST, FETCH_MESSAGES_CODE);
    header.size = u32::try_from(HEADER_SIZE + body.len()).unwrap();
    write_frame(&mut socket, &header, &body).await;
    let store = StoreConsumerOffsetRequest {
        consumer: fetch.consumer,
        stream_id: fetch.stream_id,
        topic_id: fetch.topic_id,
        partition_id: Some(SECOND_PARTITION),
        offset: STORED_OFFSET,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    let mut header = request_header(
        Operation::StoreConsumerOffset,
        CLIENT_ID,
        session,
        STORE_REQUEST,
        store.len(),
    );
    header.partition_incarnation = second_context.incarnation;
    header.minimum_metadata_op = second_context.metadata_op;
    write_frame(&mut socket, &header, &store).await;
    let (header, body) = read_reply(&mut socket).await;
    let reply = reply_header(&header);
    assert_eq!(
        reply.request, FETCH_REQUEST,
        "a store on the second target waits for its committing fetch"
    );
    assert_eq!(reply.status, 0);
    let sections = FetchedSection::from_reply(&body.into()).unwrap();
    assert_eq!(sections.len(), 1);
    assert_eq!(sections[0].partition_id, SECOND_PARTITION);
    assert_eq!(sections[0].decode().unwrap().messages[0].header.offset, 0);
    let (header, _) = read_reply(&mut socket).await;
    let reply = reply_header(&header);
    assert_eq!(reply.request, STORE_REQUEST);
    assert_eq!(reply.status, 0);
    let stored = client
        .get_consumer_offset(
            &Consumer::new(Identifier::numeric(1).unwrap()),
            &stream,
            &topic,
            Some(SECOND_PARTITION),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored.stored_offset, STORED_OFFSET,
        "the earlier fetch must not overwrite the later store"
    );
}

async fn create_topic(
    client: &IggyClient,
    partitions: u32,
    segment_size: Option<IggyByteSize>,
) -> (Identifier, Identifier) {
    let stream = Identifier::named(STREAM).unwrap();
    let topic = Identifier::named(TOPIC).unwrap();
    client
        .create_stream(STREAM, &StreamCreateOptions::default())
        .await
        .unwrap();
    client
        .create_topic(
            &stream,
            TOPIC,
            &TopicCreateOptions {
                partitions_count: Some(partitions),
                segment_size,
                messages_required_to_save: Some(1),
                durability: Durability::Persisted,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    (stream, topic)
}

async fn seed_poll_messages(harness: &mut TestHarness, partitions: u32) -> PartitionContext {
    let client = harness.tcp_root_client().await.unwrap();
    let (stream, topic) = create_topic(&client, partitions, None).await;
    let mut messages = (0..3)
        .map(|value| {
            IggyMessage::builder()
                .payload(format!("message-{value}").into())
                .build()
                .unwrap()
        })
        .collect::<Vec<_>>();
    for partition in 0..partitions {
        client
            .send_messages(
                &stream,
                &topic,
                &Partitioning::partition_id(partition),
                &mut messages,
            )
            .await
            .unwrap();
    }
    drop(client);
    // Recovery leaves the messages on disk, so polling must yield for I/O.
    harness.restart_server().await.unwrap();
    let client = harness.tcp_root_client().await.unwrap();
    partition_context(&client, &stream, &topic, 0).await
}

fn next_poll() -> PollMessagesRequest {
    PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::named(STREAM).unwrap(),
        topic_id: WireIdentifier::named(TOPIC).unwrap(),
        partition_id: Some(0),
        strategy: WirePollingStrategy::next(),
        count: 1,
        auto_commit: true,
    }
}

#[expect(
    unsafe_code,
    reason = "`kill` takes only integers and touches no memory of this process"
)]
fn signal_node(harness: &TestHarness, node: usize, signal: libc::c_int) {
    let pid = harness.node(node).pid().expect("the node is running");
    // SAFETY: the signal targets a child owned by the harness and not yet reaped.
    assert_eq!(unsafe { libc::kill(pid as libc::pid_t, signal) }, 0);
}
