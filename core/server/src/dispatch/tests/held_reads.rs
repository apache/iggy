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

use super::*;
use crate::dispatch::migration::write_placement;
use iggy_binary_protocol::codes::IMPORT_PARTITION_CODE;
use iggy_binary_protocol::requests::cluster::{
    ImportPartitionRequest, ImportPartitionResponse, WireImportPartitionStep, WireImportedBatches,
    WireImportedMessage, WireStoredOffset, WireStoredOffsets,
};
use metadata::stm::migration::{
    ImportPhase, ImportRecord, MigrationOperation, MigrationRequest, MigrationRole,
};
use metadata::stm::stamped_slab::WITHOUT_OP;
use metadata::stm::stream::{Partition, Stream, StreamsInner, Topic};
use metadata::stm::user::Users;
use shard::migration_import::MigrationImportReply;
use std::pin::pin;

/// A read carries the metadata op of the client's last write, and the
/// connection floor can be older. The read must wait for that op, or a
/// client could miss its own write.
#[compio::test]
async fn given_read_above_the_frontier_when_dispatched_should_wait_for_its_metadata_op() {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    commit_root_session(&shard);
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    bind_root_session(&shard, &sessions).await;
    let server_config = Arc::new(ServerConfig::default());

    let queues = ClientRequestQueues::default();
    let drain = Rc::new(ClientDrain::new(&server_config));
    let read = handle_client_request(
        &shard,
        ClientDispatch {
            sessions: &sessions,
            server_config: &server_config,
            queues: &queues,
        },
        &drain,
        ClientOrigin::capture(&shard.bus, ROOT_TRANSPORT),
        held_get_me(1, UNAPPLIED_OP),
        None,
    );
    futures::pin_mut!(read);
    assert!(futures::poll!(read.as_mut()).is_pending());
    assert!(
        bus.client_replies.borrow().is_empty(),
        "the read must wait for op {UNAPPLIED_OP}"
    );
    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(UNAPPLIED_OP);
    read.await;
    await_replies(&bus, 1).await;
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1);
    assert_eq!(reply_status(&replies[0].1), 0);
}

#[compio::test]
async fn given_unverified_storage_when_reading_should_allow_discovery_and_refuse_privileged_reads()
{
    let (bus, shard, host) = root_host(ServerConfig::default());
    bind_root_session(&shard, host.sessions()).await;
    shard
        .plane
        .metadata()
        .applied_frontier()
        .begin_storage_verification();

    for (request, code, refused) in [
        (1, GET_CLUSTER_METADATA_CODE, false),
        (2, GET_STATS_CODE, true),
        (3, GET_SNAPSHOT_FILE_CODE, true),
    ] {
        bus.client_replies.borrow_mut().clear();
        host.on_client_request(ROOT_TRANSPORT, root_read(code, request).into_generic());
        await_replies(&bus, 1).await;
        let status = reply_status(&bus.client_replies.borrow()[0].1);
        assert_eq!(
            status == IggyError::TransientNotAccepted.as_code(),
            refused,
            "code {code} answered {status}"
        );
    }
}

/// A caller checks the cluster behind an address against this answer, so it
/// must name the configured origin and the id of the change log, and say that
/// the id is unknown while no operation has set it.
#[compio::test]
async fn given_a_bound_session_when_reading_the_cluster_identity_should_name_origin_and_uid() {
    let (bus, shard, host) = root_host(ServerConfig::default());
    bind_root_session(&shard, host.sessions()).await;
    host.sessions()
        .borrow_mut()
        .set_cluster_roster(Rc::new(ClusterRoster {
            geo_origin: "dc-a".to_owned(),
            ..ClusterRoster::disabled()
        }));
    let identity = |frame: &[u8]| {
        assert_eq!(reply_status(frame), 0);
        ClusterIdentityResponse::decode_from(&frame[size_of::<ReplyHeader>()..]).unwrap()
    };

    host.on_client_request(
        ROOT_TRANSPORT,
        root_read(GET_CLUSTER_IDENTITY_CODE, 1).into_generic(),
    );
    await_replies(&bus, 1).await;
    assert_eq!(
        identity(&bus.client_replies.borrow()[0].1),
        ClusterIdentityResponse {
            name: "single-node".to_owned(),
            geo_origin: "dc-a".to_owned(),
            cluster_uid: None,
            predecessors: Vec::new(),
        }
    );

    shard
        .plane
        .metadata()
        .change_log()
        .append(
            &PrepareHeader {
                op: 1,
                checksum: 0x5eed,
                ..PrepareHeader::default()
            },
            Vec::new(),
        )
        .unwrap();
    host.on_client_request(
        ROOT_TRANSPORT,
        root_read(GET_CLUSTER_IDENTITY_CODE, 2).into_generic(),
    );
    await_replies(&bus, 2).await;
    assert_eq!(
        identity(&bus.client_replies.borrow()[1].1).cluster_uid,
        Some(0x5eed)
    );
}

#[compio::test]
async fn given_root_session_when_reading_metadata_changes_should_answer_pages_and_refuse_bad_bodies()
 {
    let (bus, shard, host) = root_host(ServerConfig::default());
    bind_root_session(&shard, host.sessions()).await;
    let metadata = shard.plane.metadata();
    metadata
        .change_log()
        .append(
            &PrepareHeader {
                op: 1,
                checksum: 0x5eed,
                ..PrepareHeader::default()
            },
            Vec::new(),
        )
        .unwrap();
    let read = |request, body: &[u8]| {
        let mut read = wire_request(
            Operation::NonReplicated,
            ROOT_CLIENT,
            ROOT_SESSION,
            request,
            body,
        );
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .reserved[..4]
            .copy_from_slice(&GET_METADATA_CHANGES_CODE.to_le_bytes());
        read.into_generic()
    };
    let latest = GetMetadataChangesRequest::from(&MetadataChangesQuery {
        start: MetadataChangeStart::Latest,
        ..MetadataChangesQuery::default()
    })
    .to_bytes();

    host.on_client_request(ROOT_TRANSPORT, read(1, &latest));
    host.on_client_request(ROOT_TRANSPORT, read(2, &[0xff]));
    await_replies(&bus, 2).await;

    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 2);
    let (header, body) = replies[0].1.split_at(size_of::<ReplyHeader>());
    assert_eq!(reply_status(header), 0);
    let page = GetMetadataChangesResponse::decode_from(body).expect("a change page");
    assert_eq!(page.status, WireMetadataChangeStatus::Ok);
    assert_eq!(page.log_id, Some(0x5eed));
    assert_eq!(
        reply_status(&replies[1].1),
        IggyError::InvalidCommand.as_code()
    );
}

#[compio::test]
async fn given_a_read_held_at_the_frontier_when_the_session_ends_should_refuse_stale_client() {
    let (bus, shard, host) = root_host(ServerConfig::default());
    bind_root_session(&shard, host.sessions()).await;

    host.on_client_request(ROOT_TRANSPORT, held_get_me(1, UNAPPLIED_OP));
    settle().await;
    assert!(
        bus.client_replies.borrow().is_empty(),
        "the read must wait for op {UNAPPLIED_OP}"
    );
    let metadata = shard.plane.metadata();
    assert!(metadata.client_table.borrow_mut().end_session(
        ROOT_CLIENT,
        DEFAULT_ROOT_USER_ID,
        ROOT_SESSION,
        UNAPPLIED_OP
    ));
    metadata.applied_frontier().advance(UNAPPLIED_OP);

    await_replies(&bus, 1).await;
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1);
    assert_eq!(
        reply_status(&replies[0].1),
        IggyError::StaleClient.as_code()
    );
}

#[compio::test]
async fn given_held_read_when_its_binding_expires_should_refuse_at_the_deadline() {
    let (bus, shard, host) = root_host(ServerConfig::default());
    connect_root(host.sessions());
    let attachment = shard
        .plane
        .metadata()
        .client_table
        .borrow_mut()
        .attach_session(ROOT_CLIENT, ROOT_SESSION, DEFAULT_ROOT_USER_ID)
        .unwrap();
    bus.realtime.set(Some(10));
    host.sessions()
        .borrow_mut()
        .bind_authenticated_connection(
            ROOT_TRANSPORT,
            SessionBinding {
                client_id: ROOT_CLIENT,
                session: ROOT_SESSION,
                user_id: DEFAULT_ROOT_USER_ID,
            },
            attachment.expiring_at(11),
            ROOT_SESSION,
            std::time::Instant::now(),
        )
        .unwrap();
    host.on_client_request(ROOT_TRANSPORT, held_get_me(1, UNAPPLIED_OP));
    settle().await;
    assert!(bus.client_replies.borrow().is_empty());
    bus.realtime.set(Some(11));
    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(UNAPPLIED_OP);
    await_replies(&bus, 1).await;
    assert_eq!(
        reply_status(&bus.client_replies.borrow()[0].1),
        IggyError::StaleClient.as_code()
    );
}

#[compio::test]
async fn given_a_read_waiting_on_a_shard_when_the_session_ends_should_refuse_stale_client() {
    for (code, body) in shard_waiting_reads() {
        assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Session).await;
    }
}

#[compio::test]
async fn given_a_read_waiting_on_a_shard_when_grants_are_revoked_should_refuse_unauthorized() {
    for (code, body) in shard_waiting_reads() {
        assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Grants(None)).await;
    }
}

/// After the rename the names in the request resolve to nothing, so the
/// check after the owner answers must not resolve them again.
#[compio::test]
async fn given_a_read_by_name_waiting_on_a_shard_when_renamed_and_revoked_should_refuse_unauthorized()
 {
    let stream_id = WireIdentifier::named("stream").unwrap();
    let topic_id = WireIdentifier::named("topic").unwrap();
    for (code, body) in partition_namespace_reads(&stream_id, &topic_id) {
        for rename in [
            Operation::UpdateStreamResolved,
            Operation::UpdateTopicResolved,
        ] {
            assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Grants(Some(rename)))
                .await;
        }
    }
}

/// A read waiting on a shard belongs to the connection that sent it, so a
/// connection that took the id during the wait must not get its reply.
#[compio::test]
async fn given_a_read_waiting_on_a_shard_when_the_connection_is_replaced_should_not_answer_the_new_one()
 {
    for (code, body) in shard_waiting_reads() {
        assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Connection).await;
    }
}

#[compio::test]
async fn given_a_partition_read_waiting_on_a_shard_when_the_topic_is_recreated_should_refuse_not_accepted()
 {
    for (code, body) in shard_waiting_reads().into_iter().filter(|(code, _)| {
        matches!(
            *code,
            GET_PARTITION_ROUTE_CODE | POLL_MESSAGES_CODE | GET_CONSUMER_OFFSET_CODE
        )
    }) {
        assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Topic).await;
    }
}

/// `GetPartitionRoute` carries no epoch, so it refuses a partition whose
/// voter set moved, and so does every read of a connection that did not
/// declare `ROUTES_BY_EPOCH`. `GetPartitionEpochRoute` names the epoch of
/// the view it reports. A partition that never moved serves every client.
#[compio::test]
async fn given_a_moved_partition_when_a_connection_reads_it_should_serve_only_epoch_routes() {
    const TARGET_VIEW: u32 = 3;
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
    let (sender, shard_inbox, _shard_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let metadata = shard.plane.metadata();
    metadata.mux_stm.users().ensure_root_user("iggy", "hash");
    let streams = metadata.mux_stm.streams();
    let [moved, unmoved] = [0, 1].map(|id| IggyNamespace::new(0, 0, id));
    streams.seed_namespace_on(unmoved, unmoved.inner(), 0, Durability::Persisted, &[0, 1]);
    streams.seed_partition_move(moved, 0b111, &[0, 2], 10);
    for namespace in [moved, unmoved] {
        shard
            .shards_table()
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    }
    let incarnation = streams.created_revision_for_namespace(moved).unwrap();
    let sessions = bind_reader_session(&shard).await;
    let server_config = Arc::new(ServerConfig::default());
    let queues = ClientRequestQueues::default();
    let drain = Rc::new(ClientDrain::new(&server_config));
    let request = Cell::new(0);
    let read = |code: u32, body: Bytes| {
        request.set(request.get() + 1);
        let mut message = wire_request(
            Operation::NonReplicated,
            READER_CLIENT,
            READER_SESSION,
            request.get(),
            &body,
        );
        let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
        );
        header.reserved[..4].copy_from_slice(&code.to_le_bytes());
        header.partition_incarnation = incarnation;
        handle_client_request(
            &shard,
            ClientDispatch {
                sessions: &sessions,
                server_config: &server_config,
                queues: &queues,
            },
            &drain,
            ClientOrigin::capture(&shard.bus, READER_TRANSPORT),
            message.into_generic(),
            None,
        )
    };
    let route = |partition_id| {
        GetPartitionRouteRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id,
        }
        .to_bytes()
    };
    let poll = |partition_id| {
        PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(partition_id),
            strategy: WirePollingStrategy::offset(0),
            count: 1,
            auto_commit: false,
        }
        .to_bytes()
    };

    read(GET_PARTITION_ROUTE_CODE, route(0)).await;
    read(POLL_MESSAGES_CODE, poll(0)).await;
    await_replies(&bus, 2).await;
    assert_eq!(
        bus.client_replies
            .borrow()
            .iter()
            .map(|(_, frame)| reply_status(frame))
            .collect::<Vec<_>>(),
        [IggyError::EpochRoutesRequired.as_code(); 2],
        "the legacy route and a poll of a connection routing by view"
    );
    assert!(shard_inbox.try_recv().is_err(), "no shard saw either read");

    let mut epoch_route = Box::pin(read(GET_PARTITION_EPOCH_ROUTE_CODE, route(0)));
    assert!(futures::poll!(epoch_route.as_mut()).is_pending());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
        read: PartitionRead::Primary,
        reply,
        ..
    })) = shard_inbox.try_recv()
    else {
        panic!("the epoch route asks the owner for its primary");
    };
    reply
        .try_send(PartitionReadReply::Primary {
            configuration_epoch: 1,
            view: TARGET_VIEW,
            primary: 0,
        })
        .unwrap();
    epoch_route.await;
    await_replies(&bus, 3).await;
    let (_, frame) = bus.client_replies.borrow_mut().pop().unwrap();
    assert_eq!(reply_status(&frame), 0);
    let answered = PartitionEpochRouteResponse::decode_from(&frame[size_of::<ReplyHeader>()..])
        .expect("an epoch route");
    assert_eq!(
        (
            answered.incarnation,
            answered.configuration_epoch,
            answered.view
        ),
        (incarnation, 1, TARGET_VIEW)
    );

    let mut static_poll = Box::pin(read(POLL_MESSAGES_CODE, poll(1)));
    assert!(futures::poll!(static_poll.as_mut()).is_pending());
    assert!(
        shard_inbox.try_recv().is_ok(),
        "a partition that never moved serves a connection routing by view"
    );
    drop(static_poll);
    sessions
        .borrow_mut()
        .record_protocol_version(READER_TRANSPORT, IGGY_PROTOCOL_VERSION | ROUTES_BY_EPOCH);
    let mut epoch_poll = pin!(read(POLL_MESSAGES_CODE, poll(0)));
    assert!(futures::poll!(epoch_poll.as_mut()).is_pending());
    assert!(
        shard_inbox.try_recv().is_ok(),
        "a connection routing by epoch reads the moved partition"
    );
}

#[compio::test]
async fn given_a_route_read_waiting_on_a_shard_when_topic_deletion_starts_should_refuse() {
    let (_, body) =
        partition_namespace_reads(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0))[2]
            .clone();
    assert_read_refused_after_shard_wait(
        GET_PARTITION_ROUTE_CODE,
        &body,
        ReadRevocation::TopicDeleting,
    )
    .await;
}

/// `GetClients` and the reads of `build_non_replicated_response` answer a
/// reply frame above the cap with a bare `ReplyTooLarge`, and the same
/// read under the cap still answers on that connection.
#[compio::test]
async fn given_a_reply_above_the_cap_when_reading_should_refuse_it_and_keep_the_connection() {
    let describe_options = DescribeOptionsRequest {
        scope: OPTIONS_SCOPE_TOPIC,
    };
    for (code, body) in [
        (GET_CLIENTS_CODE, GetClientsRequest.to_bytes()),
        (DESCRIBE_OPTIONS_CODE, describe_options.to_bytes()),
    ] {
        let bus = SpyBus::default();
        let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
        let (sender, shard_inbox, _shard_replies) = shard_channel(0, 1, 1);
        shard.attach_senders(vec![sender]);
        let shard = Rc::new(shard);
        shard
            .plane
            .metadata()
            .mux_stm
            .users()
            .ensure_root_user("iggy", "hash");
        let sessions = bind_reader_session(&shard).await;
        let server_config = Arc::new(ServerConfig::default());
        for reply_cap in [HEADER_SIZE, MAX_RECORD_REPLY_SIZE] {
            let context = sessions
                .borrow_mut()
                .touch_connection(READER_TRANSPORT, true, std::time::Instant::now(), 0)
                .unwrap();
            let request = request_message(
                Operation::NonReplicated,
                READER_CLIENT,
                READER_SESSION,
                1,
                &body,
            )
            .transmute_header(|old, header: &mut RoutedRequestHeader| {
                *header = old;
                header.reserved[..4].copy_from_slice(&code.to_le_bytes());
            });
            let mut read = Box::pin(handle_non_replicated_request(
                &shard,
                &sessions,
                &server_config,
                ClientOrigin::capture(&shard.bus, READER_TRANSPORT),
                request,
                context,
                reply_cap,
            ));
            if code == GET_CLIENTS_CODE {
                assert!(futures::poll!(read.as_mut()).is_pending());
                let Ok(ShardFrame::Lifecycle(LifecycleFrame::ListClients {
                    reply: ListClientsReply::Clients(reply),
                })) = shard_inbox.try_recv()
                else {
                    panic!("GetClients must ask the shard for its clients");
                };
                let reader = sessions.borrow().client_record(READER_TRANSPORT).unwrap();
                reply.try_send(vec![reader]).unwrap();
            }
            read.await;
        }
        await_replies(&bus, 2).await;
        let replies: Vec<_> = bus
            .client_replies
            .borrow()
            .iter()
            .map(|(client, frame)| {
                (
                    *client,
                    frame_command(frame),
                    reply_status(frame),
                    frame.len() > HEADER_SIZE,
                )
            })
            .collect();
        let reply = Command::Reply as u8;
        assert_eq!(
            replies,
            [
                (
                    READER_TRANSPORT,
                    reply,
                    IggyError::ReplyTooLarge.as_code(),
                    false
                ),
                (READER_TRANSPORT, reply, 0, true),
            ],
            "code {code}: a refusal without a body, then the reply under the cap"
        );
    }
}

/// Every read that asks another shard before it answers: the client reads
/// ask every shard, the rest ask the owner of the partition.
fn shard_waiting_reads() -> [(u32, Bytes); 6] {
    let [poll, offset, route] =
        partition_namespace_reads(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0));
    [
        (GET_CLIENTS_CODE, GetClientsRequest.to_bytes()),
        (
            GET_CLIENT_CODE,
            GetClientRequest { client_id: 1 }.to_bytes(),
        ),
        (GET_STATS_CODE, GetStatsRequest.to_bytes()),
        route,
        poll,
        offset,
    ]
}

/// Reads of partition 0 that resolve `stream_id` and `topic_id`.
fn partition_namespace_reads(
    stream_id: &WireIdentifier,
    topic_id: &WireIdentifier,
) -> [(u32, Bytes); 3] {
    let poll = PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: stream_id.clone(),
        topic_id: topic_id.clone(),
        partition_id: Some(0),
        strategy: WirePollingStrategy::offset(0),
        count: 1,
        auto_commit: false,
    }
    .to_bytes();
    let offset = GetConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: stream_id.clone(),
        topic_id: topic_id.clone(),
        partition_id: Some(0),
    }
    .to_bytes();
    [
        (POLL_MESSAGES_CODE, poll),
        (GET_CONSUMER_OFFSET_CODE, offset),
        (
            GET_PARTITION_ROUTE_CODE,
            GetPartitionRouteRequest {
                stream_id: stream_id.clone(),
                topic_id: topic_id.clone(),
                partition_id: 0,
            }
            .to_bytes(),
        ),
    ]
}

#[compio::test]
async fn given_expired_metadata_when_partition_reads_name_revoked_or_missing_topics_should_refuse_before_authorization()
 {
    let epoch = std::time::Instant::now()
        .checked_sub(Duration::from_secs(9))
        .unwrap();
    let frontier = Arc::new(
        metadata::AppliedFrontier::default()
            .with_partition_freshness(epoch, Duration::from_secs(5)),
    );
    frontier.credit_partition_freshness(epoch, Duration::ZERO);
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard_with_frontier(&bus, 0, 3, FIRST_BOOT, frontier));
    create_one_partition(&shard);
    let sessions = bind_reader_session(&shard).await;
    let revoke = UpdatePermissionsRequest {
        user_id: WireIdentifier::numeric(READER),
        permissions: None,
    };
    assert_eq!(
        shard
            .plane
            .metadata()
            .mux_stm
            .update(prepare_message(
                Operation::UpdatePermissions,
                0,
                4,
                &revoke.to_bytes()
            ))
            .unwrap()
            .code,
        0
    );
    let config = Arc::new(ServerConfig::default());
    let mut count = 0;
    for name in ["stream", "missing"] {
        for (code, body) in partition_namespace_reads(
            &WireIdentifier::named(name).unwrap(),
            &WireIdentifier::named("topic").unwrap(),
        )
        .into_iter()
        .take(2)
        {
            let mut read = wire_request(
                Operation::NonReplicated,
                READER_CLIENT,
                READER_SESSION,
                1,
                &body,
            );
            let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
                &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
            );
            header.reserved[..4].copy_from_slice(&code.to_le_bytes());
            handle_client_request(
                &shard,
                ClientDispatch {
                    sessions: &sessions,
                    server_config: &config,
                    queues: &ClientRequestQueues::default(),
                },
                &Rc::new(ClientDrain::new(&config)),
                ClientOrigin::capture(&shard.bus, READER_TRANSPORT),
                read.into_generic(),
                None,
            )
            .await;
            count += 1;
            await_replies(&bus, count).await;
            assert_eq!(
                reply_status(&bus.client_replies.borrow()[count - 1].1),
                IggyError::TransientNotAccepted.as_code(),
                "{name} code{code}"
            );
        }
    }
}

#[derive(Debug)]
enum ReadRevocation {
    Session,
    /// Revoke the reader's grants, after renaming the partition's stream
    /// (`UpdateStream`) or topic (`UpdateTopic`) when one is given.
    Grants(Option<Operation>),
    Topic,
    TopicDeleting,
    /// The connection is replaced under the same id, so nothing answers.
    Connection,
}

async fn assert_read_refused_after_shard_wait(code: u32, body: &[u8], change: ReadRevocation) {
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
    let (sender, shard_inbox, _shard_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = create_one_partition(&shard);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    let sessions = bind_reader_session(&shard).await;
    let read = shard_read_request(&shard, code, body, namespace);
    let server_config = Arc::new(ServerConfig::default());

    let queues = ClientRequestQueues::default();
    let drain = Rc::new(ClientDrain::new(&server_config));
    let mut dispatched = Box::pin(handle_client_request(
        &shard,
        ClientDispatch {
            sessions: &sessions,
            server_config: &server_config,
            queues: &queues,
        },
        &drain,
        ClientOrigin::capture(&shard.bus, READER_TRANSPORT),
        read.into_generic(),
        None,
    ));
    assert!(futures::poll!(dispatched.as_mut()).is_pending());
    let Ok(ShardFrame::Lifecycle(frame)) = shard_inbox.try_recv() else {
        panic!("code {code} must wait on a shard");
    };
    assert!(bus.client_replies.borrow().is_empty());
    let case = format!("code {code} after {change:?}");
    let metadata = shard.plane.metadata();
    let refusal = match change {
        ReadRevocation::Connection => {
            bus.reconnect_client(READER_TRANSPORT);
            None
        }
        ReadRevocation::Session => {
            assert!(metadata.client_table.borrow_mut().end_session(
                READER_CLIENT,
                READER,
                READER_SESSION,
                READER_SESSION + 1
            ));
            Some(IggyError::StaleClient)
        }
        ReadRevocation::Grants(rename) => {
            if let Some(operation) = rename {
                let body = rename_body(operation, namespace);
                let renamed = metadata
                    .mux_stm
                    .update(prepare_message(operation, 0, 4, &body))
                    .unwrap();
                assert_eq!(renamed.code, 0);
            }
            let revoked = metadata.mux_stm.update(revoke_reader_grants()).unwrap();
            assert_eq!(revoked.code, 0);
            Some(IggyError::Unauthorized)
        }
        ReadRevocation::Topic => {
            recreate_topic_in(&metadata.mux_stm, namespace);
            Some(IggyError::TransientNotAccepted)
        }
        ReadRevocation::TopicDeleting => {
            assert_eq!(
                metadata
                    .mux_stm
                    .update(delete_topic(namespace))
                    .unwrap()
                    .code,
                0
            );
            Some(IggyError::TransientNotAccepted)
        }
    };
    answer_shard_read(code, frame);
    dispatched.await;
    let Some(refusal) = refusal else {
        settle().await;
        assert_no_reply_to(&bus, READER_TRANSPORT);
        return;
    };

    await_replies(&bus, 1).await;
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1, "{case} must answer once");
    assert_eq!(
        reply_status(&replies[0].1),
        refusal.as_code(),
        "{case} must refuse a stale read"
    );
    assert_eq!(
        replies[0].1.len(),
        size_of::<ReplyHeader>(),
        "{case} must refuse without a body"
    );
}

fn shard_read_request(
    shard: &TestShard,
    code: u32,
    body: &[u8],
    namespace: IggyNamespace,
) -> Message<RequestHeader> {
    let mut read = wire_request(
        Operation::NonReplicated,
        READER_CLIENT,
        READER_SESSION,
        1,
        body,
    );
    let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
    );
    header.reserved[..4].copy_from_slice(&code.to_le_bytes());
    header.partition_incarnation = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    read
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the callers rename only through the two `Operation`s named here, and any other operation fails the test"
)]
fn rename_body(operation: Operation, namespace: IggyNamespace) -> Bytes {
    let stream_id = WireIdentifier::numeric(namespace.stream_id().try_into().unwrap());
    let name = WireName::new("renamed").unwrap();
    match operation {
        Operation::UpdateStreamResolved => UpdateStreamResolvedRequest {
            stream_id,
            name: Some(name),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        }
        .to_bytes(),
        Operation::UpdateTopicResolved => UpdateTopicResolvedRequest {
            stream_id,
            topic_id: WireIdentifier::numeric(namespace.topic_id().try_into().unwrap()),
            name: Some(name),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        }
        .to_bytes(),
        _ => panic!("{operation:?} renames neither a stream nor a topic"),
    }
}

fn revoke_reader_grants() -> Message<iggy_binary_protocol::PrepareHeader> {
    let revoke = UpdatePermissionsRequest {
        user_id: WireIdentifier::numeric(READER),
        permissions: None,
    };
    prepare_message(Operation::UpdatePermissions, 0, 4, &revoke.to_bytes())
}

fn delete_topic(namespace: IggyNamespace) -> Message<iggy_binary_protocol::PrepareHeader> {
    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(namespace.stream_id().try_into().unwrap()),
        topic_id: WireIdentifier::numeric(namespace.topic_id().try_into().unwrap()),
    };
    prepare_message(Operation::DeleteTopic, 0, 4, &delete.to_bytes())
}

/// The user of [`create_reader_request`], the first one after root, and
/// its session.
const READER: u32 = 1;

const READER_CLIENT: u128 = 10;

const READER_TRANSPORT: u128 = 20;

const READER_SESSION: u64 = 1;

const READER_SECRET: [u8; 32] = [0x5a; 32];

/// Create the reader, commit its session, and bind `READER_TRANSPORT` to
/// that session.
async fn bind_reader_session(shard: &Rc<TestShard>) -> Rc<RefCell<SessionManager>> {
    let metadata = shard.plane.metadata();
    let created = metadata
        .mux_stm
        .update(prepare_message(
            Operation::CreateUser,
            0,
            3,
            &create_reader_request().to_bytes(),
        ))
        .unwrap();
    assert_eq!(created.code, 0);
    metadata
        .client_table
        .borrow_mut()
        .commit_register(
            READER_CLIENT,
            READER,
            bind_verifier(READER_CLIENT, READER, &READER_SECRET),
            register_reply(READER_CLIENT, READER_SESSION),
        )
        .unwrap();
    metadata.applied_frontier().advance(READER_SESSION);
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    sessions.borrow_mut().ensure_connection(
        READER_TRANSPORT,
        "127.0.0.1:34567".parse().unwrap(),
        ClientTransportKind::Tcp,
        std::time::Instant::now(),
    );
    complete_session_binding(
        shard,
        &sessions,
        READER_TRANSPORT,
        SessionIdentity {
            client_id: READER_CLIENT,
            session: READER_SESSION,
            metadata_watermark: READER_SESSION,
        },
        BindSecret::new(Box::new(READER_SECRET)),
    )
    .await
    .unwrap();
    sessions
}

/// Answer `frame` of the read `code` the way a shard does when it has no
/// clients, is the partition primary and holds a stored offset.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the reads of these tests send a shard only client lists and the partition reads named here, and any other frame fails the test"
)]
fn answer_shard_read(code: u32, frame: LifecycleFrame) {
    const STORED_OFFSET: u64 = 5;
    match frame {
        LifecycleFrame::ListClients {
            reply: ListClientsReply::Clients(reply),
        } => reply.try_send(Vec::new()).unwrap(),
        LifecycleFrame::ListClients {
            reply: ListClientsReply::Count(reply),
        } => reply.try_send(0).unwrap(),
        LifecycleFrame::PartitionRead {
            read: PartitionRead::Primary,
            reply,
            ..
        } => reply
            .try_send(PartitionReadReply::Primary {
                configuration_epoch: 0,
                view: 0,
                primary: 0,
            })
            .unwrap(),
        LifecycleFrame::PartitionRead {
            read: PartitionRead::PollOnPrimary { attachment, .. },
            reply,
            ..
        } => reply
            .try_send(PartitionReadReply::Poll {
                context: attachment.metadata.context(0),
                empty_permit: None,
                fragments: Vec::new().into(),
                current_offset: STORED_OFFSET,
                encryptor: None,
                next_offset: None,
            })
            .unwrap(),
        LifecycleFrame::PartitionRead {
            read: PartitionRead::ConsumerOffsetOnPrimary { .. },
            reply,
            ..
        } => reply
            .try_send(PartitionReadReply::ConsumerOffset {
                stored: Some(STORED_OFFSET),
                current_offset: STORED_OFFSET,
            })
            .unwrap(),
        _ => panic!("code {code} sent an unexpected frame"),
    }
}

fn import_shard(bus: &SpyBus) -> (Rc<TestShard>, Receiver<ShardFrame>) {
    let mut shard = test_shard(bus, 0, 1, FIRST_BOOT);
    let namespace = IggyNamespace::new(0, 0, 0);
    let mut inner = StreamsInner::default();
    let mut stream = Stream::default();
    let mut topic = Topic::default();
    let mut partition = Partition::new(
        0,
        namespace.inner(),
        iggy_common::IggyTimestamp::default(),
        2,
        0,
    );
    partition.created_op = 2;
    partition.deleted_up_to_offset = 7;
    topic.partitions.push(partition);
    topic.next_consumer_group_id = 12;
    stream.topics.insert(topic);
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    inner.cluster.migration.seed_active(MigrationOperation {
        operation_id: 1,
        migration_id: 9,
        generation: 1,
        peer_cluster: 2,
        request: MigrationRequest {
            request_id: 8,
            expected_revision: 0,
        },
        subject_node: 0,
        created_at_us: 0,
        updated_op: 1,
        role: MigrationRole::Import(ImportRecord {
            aborted: None,
            phase: ImportPhase::Closed,
            manifest: [1; 32],
            verification_key: [2; 32],
            prepared: None,
            opened: None,
            groups: std::collections::BTreeMap::new(),
        }),
    });
    shard.plane.metadata_mut().mux_stm =
        Rc::new(TestMux::new((Users::default(), (inner.into(), ()))));
    let (sender, inbox, _replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    commit_root_session(&shard);
    (Rc::new(shard), inbox)
}

#[test]
fn given_a_closed_import_when_resolving_local_placement_should_block_every_partition_write() {
    let bus = SpyBus::default();
    let (shard, _inbox) = import_shard(&bus);
    let namespace = IggyNamespace::new(0, 0, 0);
    for operation in [
        Operation::SendMessages,
        Operation::StoreConsumerOffset,
        Operation::DeleteConsumerOffset,
    ] {
        let placement = shard.plane.metadata().mux_stm.streams().read(|state| {
            write_placement(state, namespace, 0, operation, &[], IGGY_PROTOCOL_VERSION)
        });
        assert_eq!(placement, Err(IggyError::ClusterImportClosed));
    }
}

#[test]
fn given_an_opened_import_when_legacy_producer_writes_should_require_0_12_7() {
    let imported_ns = IggyNamespace::new(0, 0, 0);
    let fresh_ns = IggyNamespace::new(0, 0, 1);
    let mut inner = StreamsInner::default();
    let mut stream = Stream::default();
    let mut topic = Topic::default();
    for (id, ns, created_op) in [(0, imported_ns, 5), (1, fresh_ns, 20)] {
        let mut partition = Partition::new(
            id,
            ns.inner(),
            iggy_common::IggyTimestamp::default(),
            created_op,
            0,
        );
        partition.created_op = created_op;
        topic.partitions.push(partition);
    }
    stream.topics.insert(topic);
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    inner.cluster.migration.seed_active(MigrationOperation {
        operation_id: 1,
        generation: 1,
        migration_id: 7,
        peer_cluster: 9,
        subject_node: 0,
        request: MigrationRequest {
            request_id: 1,
            expected_revision: 0,
        },
        created_at_us: 1,
        updated_op: 10,
        role: MigrationRole::Import(ImportRecord {
            phase: ImportPhase::Opened,
            manifest: [1; 32],
            verification_key: [2; 32],
            prepared: None,
            opened: None,
            groups: std::collections::BTreeMap::new(),
            aborted: None,
        }),
    });
    let mut producer_body = vec![6, 0, 0, 0, 0, 0, 0, 0, 0, 0];
    producer_body.extend_from_slice(&[0; iggy_binary_protocol::batch::BATCH_PRODUCER_OFFSET]);
    producer_body.push(1);
    let mut plain_body = producer_body.clone();
    *plain_body.last_mut().unwrap() = 0;
    let routes = iggy_binary_protocol::version::ROUTES_BY_EPOCH;
    let legacy = iggy_binary_protocol::version::MIGRATION_PROTOCOL | routes;
    let current = IGGY_PROTOCOL_VERSION | routes;
    assert_eq!(
        write_placement(
            &inner,
            imported_ns,
            0,
            Operation::SendMessages,
            &producer_body,
            legacy
        ),
        Err(IggyError::ClusterMigrationProducerState)
    );
    assert_eq!(
        write_placement(
            &inner,
            imported_ns,
            0,
            Operation::SendMessages,
            &plain_body,
            legacy
        ),
        Ok(true)
    );
    assert_eq!(
        write_placement(
            &inner,
            imported_ns,
            0,
            Operation::SendMessages,
            &producer_body,
            current
        ),
        Ok(true)
    );
    assert_eq!(
        write_placement(
            &inner,
            fresh_ns,
            0,
            Operation::SendMessages,
            &producer_body,
            legacy
        ),
        Ok(true)
    );
}

#[compio::test]
async fn given_an_owed_trim_when_importing_a_deleted_message_should_refuse_before_forwarding() {
    let bus = SpyBus::default();
    let (shard, inbox) = import_shard(&bus);
    let messages = [WireImportedMessage {
        offset: 7,
        id: 1,
        timestamp: 2,
        origin_timestamp: 3,
        user_headers: Bytes::new(),
        payload: Bytes::from_static(b"deleted"),
    }];
    let body = ImportPartitionRequest {
        operation_id: 1,
        generation: 1,
        stream_id: 0,
        topic_id: 0,
        partition_id: 0,
        step: WireImportPartitionStep::Messages(WireImportedBatches::new(0, &messages).unwrap()),
    }
    .to_bytes();
    let request = request_message(
        Operation::NonReplicated,
        ROOT_CLIENT,
        ROOT_SESSION,
        1,
        &body,
    );
    let mut result = pin!(crate::dispatch::import::import_partition(&shard, request));
    assert!(matches!(
        futures::poll!(result.as_mut()),
        std::task::Poll::Ready(Err(IggyError::ClusterRequestMismatch))
    ));
    assert!(inbox.try_recv().is_err());
}

#[compio::test]
async fn given_import_replies_when_the_cap_is_one_byte_short_should_refuse_and_keep_the_connection()
{
    let offsets = WireStoredOffsets {
        consumers: vec![WireStoredOffset { id: 1, offset: 13 }],
        ..WireStoredOffsets::default()
    };
    let messages = vec![WireImportedMessage {
        offset: 10,
        id: 1,
        timestamp: 2,
        origin_timestamp: 3,
        user_headers: Bytes::new(),
        payload: Bytes::from_static(b"record"),
    }];
    for (step, owner, response) in [
        (
            WireImportPartitionStep::ReadOffsets,
            Some(MigrationImportReply::Offsets(offsets.clone().into())),
            ImportPartitionResponse::Offsets(offsets.clone()),
        ),
        (
            WireImportPartitionStep::ReadEnd,
            Some(MigrationImportReply::End {
                start_offset: 3,
                next_offset: 11,
            }),
            ImportPartitionResponse::End {
                start_offset: 8,
                next_offset: 11,
                deleted_up_to_offset: 7,
            },
        ),
        (
            WireImportPartitionStep::ReadGroupCounter,
            None,
            ImportPartitionResponse::GroupCounter {
                next_consumer_group_id: 12,
            },
        ),
        (
            WireImportPartitionStep::Offsets(offsets),
            Some(MigrationImportReply::Installed { stored: 1 }),
            ImportPartitionResponse::Installed { stored: 1 },
        ),
        (
            WireImportPartitionStep::Messages(WireImportedBatches::new(0, &messages).unwrap()),
            Some(MigrationImportReply::Appended {
                next_offset: 11,
                appended: 1,
            }),
            ImportPartitionResponse::Appended {
                next_offset: 11,
                appended: 1,
            },
        ),
    ] {
        let bus = SpyBus::default();
        let (shard, inbox) = import_shard(&bus);
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        bind_root_session(&shard, &sessions).await;
        let server_config = Arc::new(ServerConfig::default());
        let body = ImportPartitionRequest {
            operation_id: 1,
            generation: 1,
            stream_id: 0,
            topic_id: 0,
            partition_id: 0,
            step,
        }
        .to_bytes();
        let cap = HEADER_SIZE + response.encoded_size();
        for (request_id, limit) in [(1, cap - 1), (2, cap)] {
            let context = sessions
                .borrow_mut()
                .touch_connection(ROOT_TRANSPORT, true, std::time::Instant::now(), 0)
                .unwrap();
            let request = request_message(
                Operation::NonReplicated,
                ROOT_CLIENT,
                ROOT_SESSION,
                request_id,
                &body,
            )
            .transmute_header(|old, header: &mut RoutedRequestHeader| {
                *header = old;
                header.reserved = IMPORT_PARTITION_CODE.to_le_bytes();
            });
            let mut read = Box::pin(handle_non_replicated_request(
                &shard,
                &sessions,
                &server_config,
                ClientOrigin::capture(&shard.bus, ROOT_TRANSPORT),
                request,
                context,
                limit,
            ));
            if let Some(answer) = &owner {
                assert!(futures::poll!(read.as_mut()).is_pending());
                let Ok(ShardFrame::Lifecycle(LifecycleFrame::MigrationImport(import))) =
                    inbox.try_recv()
                else {
                    panic!("the import must reach the partition owner");
                };
                import.reply.try_send(answer.clone()).unwrap();
            }
            read.await;
        }
        await_replies(&bus, 2).await;
        let replies = bus.client_replies.borrow();
        assert_eq!(
            reply_status(&replies[0].1),
            IggyError::ReplyTooLarge.as_code(),
            "{response:?}"
        );
        assert_eq!(replies[0].1.len(), HEADER_SIZE);
        assert_eq!(reply_status(&replies[1].1), 0);
        assert_eq!(replies[1].1.len(), cap);
        assert_eq!(
            ImportPartitionResponse::decode_from(&replies[1].1[HEADER_SIZE..]).unwrap(),
            response
        );
    }
}

#[compio::test]
async fn given_an_admitted_offset_import_when_the_session_ends_should_withhold_the_owner_result() {
    let bus = SpyBus::default();
    let (shard, inbox) = import_shard(&bus);
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    bind_root_session(&shard, &sessions).await;
    let config = Arc::new(ServerConfig::default());
    let body = ImportPartitionRequest {
        operation_id: 1,
        generation: 1,
        stream_id: 0,
        topic_id: 0,
        partition_id: 0,
        step: WireImportPartitionStep::Offsets(WireStoredOffsets {
            consumers: vec![WireStoredOffset { id: 1, offset: 13 }],
            ..WireStoredOffsets::default()
        }),
    }
    .to_bytes();
    let context = sessions
        .borrow_mut()
        .touch_connection(ROOT_TRANSPORT, true, std::time::Instant::now(), 0)
        .unwrap();
    let request = request_message(
        Operation::NonReplicated,
        ROOT_CLIENT,
        ROOT_SESSION,
        1,
        &body,
    )
    .transmute_header(|old, header: &mut RoutedRequestHeader| {
        *header = old;
        header.reserved = IMPORT_PARTITION_CODE.to_le_bytes();
    });
    let mut read = Box::pin(handle_non_replicated_request(
        &shard,
        &sessions,
        &config,
        ClientOrigin::capture(&shard.bus, ROOT_TRANSPORT),
        request,
        context,
        HEADER_SIZE,
    ));
    assert!(futures::poll!(read.as_mut()).is_pending());
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::MigrationImport(import))) = inbox.try_recv()
    else {
        panic!("import did not reach the owner");
    };
    assert!(
        shard
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .end_session(
                ROOT_CLIENT,
                DEFAULT_ROOT_USER_ID,
                ROOT_SESSION,
                UNAPPLIED_OP
            )
    );
    import
        .reply
        .try_send(MigrationImportReply::Installed { stored: 1 })
        .unwrap();
    read.await;
    await_replies(&bus, 1).await;
    let replies = bus.client_replies.borrow();
    assert_eq!(
        reply_status(&replies[0].1),
        IggyError::StaleClient.as_code()
    );
    assert_eq!(replies[0].1.len(), HEADER_SIZE);
}
