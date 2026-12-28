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

/// A consumer drops its position on `HistoryUnavailable`. A caller context
/// from a node ahead of this one can name an incarnation this node has not
/// applied yet, so only metadata this node has applied can prove it gone.
#[compio::test]
async fn given_context_ahead_of_local_metadata_when_polling_should_report_not_accepted() {
    const TRANSPORT_CLIENT_ID: u128 = 91;
    const VSR_CLIENT_ID: u128 = 1;
    const SESSION: u64 = 1;
    const LOCAL_FRONTIER: u64 = 10;
    const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
    let bus = SpyBus::default();
    // A poll the gate wrongly admits fails on the owner reply timeout
    // instead of hanging the test.
    bus.instant_timers.set(true);
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    route_one_partition(&shard);
    let metadata = shard.plane.metadata();
    metadata.applied_frontier().advance(LOCAL_FRONTIER);
    let attachment = attach_root_session(&shard, VSR_CLIENT_ID, SESSION);
    let streams = metadata.mux_stm.streams();
    let namespace = streams
        .namespace_from_partition(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0), 0)
        .unwrap();
    let incarnation = streams.created_revision_for_namespace(namespace).unwrap();
    let poll_body = PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        strategy: WirePollingStrategy::offset(0),
        count: 10,
        auto_commit: false,
    }
    .to_bytes();

    for (minimum_metadata_op, expected) in [
        (LOCAL_FRONTIER + 1, IggyError::TransientNotAccepted),
        (LOCAL_FRONTIER, IggyError::HistoryUnavailable),
    ] {
        let request = request_message(
            Operation::NonReplicated,
            VSR_CLIENT_ID,
            SESSION,
            1,
            &poll_body,
        )
        .transmute_header(|old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.partition_incarnation = incarnation + 1;
            header.minimum_metadata_op = minimum_metadata_op;
        });
        handle_poll_messages(
            &shard,
            ClientOrigin::capture(&shard.bus, TRANSPORT_CLIENT_ID),
            &request,
            Some(DEFAULT_ROOT_USER_ID),
            VSR_CLIENT_ID,
            &attachment,
        )
        .await;

        let (client_id, frame) = bus.client_replies.borrow_mut().pop().unwrap();
        assert_eq!(client_id, TRANSPORT_CLIENT_ID);
        let status =
            u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
        assert_eq!(
            IggyError::from_code(status),
            expected,
            "a context requiring metadata op {minimum_metadata_op} at local frontier {LOCAL_FRONTIER}"
        );
    }
    assert!(
        owner_inbox.try_recv().is_err(),
        "a refused poll must never reach the owner"
    );
}

/// The re-sync sentinel tells a group consumer that its assignment is
/// stale. A caller context from a node ahead of this one can name a member
/// this node has not applied yet, so the group fence may judge it only
/// once this node has applied that metadata.
#[compio::test]
async fn given_group_poll_ahead_of_local_metadata_when_member_is_unknown_should_report_not_accepted()
 {
    const TRANSPORT_CLIENT_ID: u128 = 91;
    const VSR_CLIENT_ID: u128 = 1;
    const SESSION: u64 = 1;
    const LOCAL_FRONTIER: u64 = 10;
    const UNKNOWN_GROUP_ID: u32 = 1;
    const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
    const BODY_OFFSET: usize = std::mem::size_of::<ReplyHeader>();
    let bus = SpyBus::default();
    // A poll the gate wrongly admits fails on the owner reply timeout
    // instead of hanging the test.
    bus.instant_timers.set(true);
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    route_one_partition(&shard);
    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(LOCAL_FRONTIER);
    let attachment = attach_root_session(&shard, VSR_CLIENT_ID, SESSION);
    let poll_body = PollMessagesRequest {
        consumer: WireConsumer::consumer_group(WireIdentifier::numeric(UNKNOWN_GROUP_ID)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        strategy: WirePollingStrategy::offset(0),
        count: 10,
        auto_commit: false,
    }
    .to_bytes();

    // A refusal carries no body. The fence answers a status-0 empty poll
    // whose partition id is the sentinel.
    for (minimum_metadata_op, expected) in [
        (
            LOCAL_FRONTIER + 1,
            (IggyError::TransientNotAccepted.as_code(), None),
        ),
        (
            LOCAL_FRONTIER,
            (0, Some(RESYNC_REQUIRED_PARTITION_SENTINEL)),
        ),
    ] {
        let request = request_message(
            Operation::NonReplicated,
            VSR_CLIENT_ID,
            SESSION,
            1,
            &poll_body,
        )
        .transmute_header(|old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.minimum_metadata_op = minimum_metadata_op;
        });
        handle_poll_messages(
            &shard,
            ClientOrigin::capture(&shard.bus, TRANSPORT_CLIENT_ID),
            &request,
            Some(DEFAULT_ROOT_USER_ID),
            VSR_CLIENT_ID,
            &attachment,
        )
        .await;

        let (client_id, frame) = bus.client_replies.borrow_mut().pop().unwrap();
        assert_eq!(client_id, TRANSPORT_CLIENT_ID);
        let status =
            u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
        let polled_partition_id = frame
            .get(BODY_OFFSET..BODY_OFFSET + 4)
            .map(|bytes| u32::from_le_bytes(bytes.try_into().unwrap()));
        assert_eq!(
            (status, polled_partition_id),
            expected,
            "a group poll requiring metadata op {minimum_metadata_op} at local frontier {LOCAL_FRONTIER}"
        );
    }
    assert!(
        owner_inbox.try_recv().is_err(),
        "a refused or fenced poll must never reach the owner"
    );
}

#[compio::test]
async fn given_group_offset_ahead_of_local_metadata_when_group_is_unknown_should_report_not_accepted()
 {
    const TRANSPORT: u128 = 91;
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const LOCAL_FRONTIER: u64 = 10;
    const UNKNOWN_GROUP: u32 = 1;
    let bus = SpyBus::default();
    // A request ahead of the frontier waits out the frontier budget first.
    bus.instant_timers.set(true);
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    route_one_partition(&shard);
    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(LOCAL_FRONTIER);
    let attachment = attach_root_session(&shard, CLIENT, SESSION);
    for operation in [
        Operation::StoreConsumerOffset,
        Operation::DeleteConsumerOffset,
    ] {
        let offset = GetConsumerOffsetRequest {
            consumer: WireConsumer::consumer_group(WireIdentifier::numeric(UNKNOWN_GROUP)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
        };
        let body = if operation == Operation::StoreConsumerOffset {
            StoreConsumerOffsetRequest {
                consumer: offset.consumer,
                stream_id: offset.stream_id,
                topic_id: offset.topic_id,
                partition_id: offset.partition_id,
                offset: 0,
                ack: iggy_binary_protocol::AckLevel::Quorum,
            }
            .to_bytes()
        } else {
            DeleteConsumerOffsetRequest {
                consumer: offset.consumer,
                stream_id: offset.stream_id,
                topic_id: offset.topic_id,
                partition_id: offset.partition_id,
                ack: iggy_binary_protocol::AckLevel::Quorum,
            }
            .to_bytes()
        };
        for (minimum_metadata_op, expected) in [
            (
                LOCAL_FRONTIER + 1,
                IggyError::TransientNotAccepted.as_code(),
            ),
            (
                LOCAL_FRONTIER,
                IggyError::ConsumerGroupIdNotFound(
                    Identifier::numeric(UNKNOWN_GROUP).unwrap(),
                    Identifier::numeric(0).unwrap(),
                )
                .as_code(),
            ),
        ] {
            let request = request_message(operation, CLIENT, SESSION, 1, &body).transmute_header(
                |old, header: &mut RoutedRequestHeader| {
                    *header = old;
                    header.minimum_metadata_op = minimum_metadata_op;
                },
            );
            dispatch_partition_request(
                &shard,
                request,
                PartitionRequester {
                    vsr_client_id: CLIENT,
                    bound_session: SESSION,
                    origin: ClientOrigin::capture(&shard.bus, TRANSPORT),
                    acting_user_id: Some(DEFAULT_ROOT_USER_ID),
                },
                Some((CLIENT, attachment.clone())),
                None,
                None,
            )
            .await;
            let (client, reply) = bus.client_replies.borrow_mut().pop().unwrap();
            assert_eq!(client, TRANSPORT);
            let reply = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(
                &reply[..size_of::<ReplyHeader>()],
            )
            .unwrap();
            assert_eq!(
                reply.status, expected,
                "{operation:?} at {minimum_metadata_op}"
            );
        }
    }
}

/// The delete of a group removes its offsets last, and with them one that a
/// client stores after the delete began. An HTTP request names the partition
/// that it resolved before the dispatch, which then skips its first look at
/// the group.
#[compio::test]
async fn given_a_pending_group_delete_when_an_external_offset_is_written_should_refuse_it_before_any_owner()
 {
    const TRANSPORT: u128 = 91;
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const DELETE_OP: u64 = 4;
    let bus = SpyBus::default();
    // An admitted write waits for an owner that never answers.
    bus.frozen_timers.set(true);
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);
    create_consumer_group(&shard);
    let attachment = attach_root_session(&shard, CLIENT, SESSION);
    let topic = || WireIdentifier::numeric(0);
    let group = || WireIdentifier::named("group").unwrap();
    let store = StoreConsumerOffsetRequest {
        consumer: WireConsumer::external_group(group()),
        stream_id: WireIdentifier::numeric(0),
        topic_id: topic(),
        partition_id: Some(0),
        offset: 0,
        ack: iggy_binary_protocol::AckLevel::Quorum,
    }
    .to_bytes();
    let delete = DeleteConsumerOffsetRequest {
        consumer: WireConsumer::external_group(group()),
        stream_id: WireIdentifier::numeric(0),
        topic_id: topic(),
        partition_id: Some(0),
        ack: iggy_binary_protocol::AckLevel::Quorum,
    }
    .to_bytes();
    let http = Some(namespace.inner());
    let writes = [
        (Operation::StoreConsumerOffset, &store, None),
        (Operation::StoreConsumerOffset, &store, http),
        (Operation::DeleteConsumerOffset, &delete, None),
        (Operation::DeleteConsumerOffset, &delete, http),
    ];
    let dispatch = |operation, body: &[u8], resolved_namespace| {
        dispatch_partition_request(
            &shard,
            request_message(operation, CLIENT, SESSION, 1, body),
            PartitionRequester {
                vsr_client_id: CLIENT,
                bound_session: SESSION,
                origin: ClientOrigin::capture(&shard.bus, TRANSPORT),
                acting_user_id: Some(DEFAULT_ROOT_USER_ID),
            },
            Some((CLIENT, attachment.clone())),
            resolved_namespace,
            None,
        )
    };
    for (operation, body, resolved_namespace) in writes {
        assert_eq!(
            dispatch(operation, body, resolved_namespace).await,
            PartitionAdmission::Admitted,
            "{operation:?} with the namespace {resolved_namespace:?}"
        );
        assert!(
            owner_inbox.try_recv().is_ok(),
            "the write reaches its owner"
        );
    }
    let deleting = apply_metadata_op(
        &shard.plane.metadata().mux_stm,
        DELETE_OP,
        Operation::DeleteConsumerGroup,
        &DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: topic(),
            group_id: group(),
        }
        .to_bytes(),
    );
    assert_eq!(deleting.code, 0);

    for (operation, body, resolved_namespace) in writes {
        assert_eq!(
            dispatch(operation, body, resolved_namespace).await,
            PartitionAdmission::Denied,
            "{operation:?} with the namespace {resolved_namespace:?}"
        );
        let (client, frame) = bus.client_replies.borrow_mut().pop().unwrap();
        let reply = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(
            &frame[..size_of::<ReplyHeader>()],
        )
        .unwrap();
        assert_eq!(
            (client, reply.status),
            (TRANSPORT, IggyError::TransientNotAccepted.as_code())
        );
        assert!(owner_inbox.try_recv().is_err(), "no owner saw the write");
    }
}

/// HTTP polls share this gate with TCP. A context from a node ahead of this
/// one is refused only as not accepted, whatever incarnation or owner it
/// names. Once this node has applied that metadata, each mismatch keeps its
/// own refusal.
#[test]
fn given_context_ahead_of_local_metadata_when_fencing_poll_should_report_not_accepted() {
    const CLIENT_ID: u128 = (1 << 64) + 3;
    const PARTITION_ID: u32 = 0;
    let local = PartitionContext {
        incarnation: 7,
        owner_generation: 2,
        metadata_op: 10,
    };
    let another_incarnation = PartitionContext {
        incarnation: 8,
        ..local
    };
    let another_owner = PartitionContext {
        owner_generation: 3,
        ..local
    };
    for requested in [another_incarnation, another_owner] {
        let ahead = PartitionContext {
            metadata_op: local.metadata_op + 1,
            ..requested
        };
        let refusal = fence_poll_context(ahead, local, CLIENT_ID, PARTITION_ID);
        assert!(
            matches!(refusal, Err(IggyError::TransientNotAccepted)),
            "{ahead:?} against {local:?} answered {refusal:?}"
        );
    }

    assert!(matches!(
        fence_poll_context(another_incarnation, local, CLIENT_ID, PARTITION_ID),
        Err(IggyError::HistoryUnavailable)
    ));
    assert!(matches!(
        fence_poll_context(another_owner, local, CLIENT_ID, PARTITION_ID),
        Err(IggyError::ConsumerGroupPartitionNotOwned(
            CLIENT_ID,
            PARTITION_ID
        ))
    ));
    assert!(fence_poll_context(local, local, CLIENT_ID, PARTITION_ID).is_ok());
}

/// A member poll whose context names an owner generation that this node
/// did not install for the member is refused as not owned. The refusal
/// names the member client, as the resolve fence does, not the group.
#[compio::test]
async fn given_other_owner_generation_when_member_polls_should_name_the_member_client() {
    const TRANSPORT_CLIENT_ID: u128 = 91;
    // Wider than u64, so a refusal that truncated it would name another client.
    const MEMBER_CLIENT_ID: u128 = (1 << 64) + 41;
    const SESSION: u64 = 1;
    const GROUP_ID: u32 = 0;
    const PARTITION_ID: u32 = 0;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = create_one_partition(&shard);
    let attachment = attach_root_session(&shard, MEMBER_CLIENT_ID, SESSION);
    let mux = &shard.plane.metadata().mux_stm;
    mux.update(prepare_message(
        Operation::CreateConsumerGroup,
        MEMBER_CLIENT_ID,
        3,
        &CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: WireName::new("group").unwrap(),
        }
        .to_bytes(),
    ))
    .unwrap();
    mux.update(prepare_message(
        Operation::JoinConsumerGroup,
        MEMBER_CLIENT_ID,
        4,
        &JoinConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(GROUP_ID),
            client_id: MEMBER_CLIENT_ID,
            session: SESSION,
        }
        .to_bytes(),
    ))
    .unwrap();
    for transition in mux.streams().consumer_group_pending_revocations() {
        mux.update(prepare_message(
            Operation::CompleteConsumerGroupRevocation,
            MEMBER_CLIENT_ID,
            5,
            &CompleteConsumerGroupRevocationRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: transition.partition_id,
                installation: transition.installation,
                partition_op: 1,
            }
            .to_bytes(),
        ))
        .unwrap();
    }
    let metadata = mux
        .streams()
        .poll_metadata(namespace, Some(u64::from(GROUP_ID)), MEMBER_CLIENT_ID)
        .unwrap();
    let installed = metadata.context(0);
    let request = request_message(Operation::NonReplicated, MEMBER_CLIENT_ID, SESSION, 1, &[])
        .transmute_header(|old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.partition_incarnation = installed.incarnation;
            header.owner_generation = installed.owner_generation + 1;
        });
    let poll = (
        namespace,
        PARTITION_ID,
        PollingConsumer::ConsumerGroup(GROUP_ID as usize, PARTITION_ID as usize),
        PollingArgs::new(PollingStrategy::offset(0), 1, false),
    );

    let Err(ReadPolledMessagesError::Rejected(refusal)) = read_polled_messages(
        &shard,
        ClientOrigin::capture(&shard.bus, TRANSPORT_CLIENT_ID),
        &request,
        poll,
        &attachment,
        metadata,
    )
    .await
    else {
        panic!("a poll that names another owner generation must be refused");
    };
    // `IggyError` equality compares codes only, so match the payload.
    assert!(
        matches!(
            refusal,
            IggyError::ConsumerGroupPartitionNotOwned(MEMBER_CLIENT_ID, PARTITION_ID)
        ),
        "the refusal must name member client {MEMBER_CLIENT_ID}, not group {GROUP_ID}, got {refusal:?}"
    );
}

/// A group poll from a client that owns no partition of the group is
/// refused before it reaches the owner, and the refusal names that client.
#[test]
fn given_non_member_when_resolving_group_poll_should_name_the_full_client_id() {
    // Wider than u64, so a refusal that truncated it would name another client.
    const CLIENT_ID: u128 = (1 << 64) + 41;
    const GROUP_ID: u32 = 0;
    const PARTITION_ID: u32 = 0;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    create_one_partition(&shard);
    create_consumer_group(&shard);
    let wire = PollMessagesRequest {
        consumer: WireConsumer::consumer_group(WireIdentifier::numeric(GROUP_ID)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(PARTITION_ID),
        strategy: WirePollingStrategy::offset(0),
        count: 1,
        auto_commit: false,
    };

    let refusal = resolve_poll_request(&shard, &wire, CLIENT_ID).err();
    assert!(matches!(
        resolve_binary_poll(&shard, &wire, CLIENT_ID),
        Err(IggyError::ConsumerGroupPartitionNotOwned(
            CLIENT_ID,
            PARTITION_ID
        ))
    ));

    assert!(
        matches!(
            refusal,
            Some(IggyError::ConsumerGroupPartitionNotOwned(
                CLIENT_ID,
                PARTITION_ID
            ))
        ),
        "{refusal:?}"
    );
}

/// An empty body reads as "no stored offset", and a consumer that reads it
/// resets its position. A read with no reply must deny instead.
#[compio::test]
async fn given_pending_offset_read_when_owner_reply_times_out_should_deny_not_accepted() {
    const TRANSPORT_CLIENT_ID: u128 = 91;
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);
    let offset_body = GetConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
    }
    .to_bytes();
    let request = with_partition_incarnation(
        &shard,
        namespace,
        request_message(Operation::NonReplicated, 1, 1, 1, &offset_body),
    );
    let attachment = attach_root_session(&shard, 1, 1);

    handle_get_consumer_offset(
        &shard,
        ClientOrigin::capture(&shard.bus, TRANSPORT_CLIENT_ID),
        &request,
        Some(DEFAULT_ROOT_USER_ID),
        Some(&attachment),
    )
    .await;

    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1);
    let (client_id, frame) = &replies[0];
    assert_eq!(*client_id, TRANSPORT_CLIENT_ID);
    assert_eq!(frame.len(), std::mem::size_of::<ReplyHeader>());
    let status_start = std::mem::offset_of!(ReplyHeader, status);
    let status = u32::from_le_bytes(frame[status_start..status_start + 4].try_into().unwrap());
    assert_eq!(status, IggyError::TransientNotAccepted.as_code());
    assert!(
        owner_inbox.try_recv().is_ok(),
        "the read must have reached its owner before the timeout"
    );
}

/// Only the owner's own "no stored offset" may go back as the empty body.
/// An owner that does not hold the partition says nothing about the offset.
#[compio::test]
async fn given_owner_reply_when_reading_offset_should_send_empty_body_only_for_no_offset() {
    const TRANSPORT_CLIENT_ID: u128 = 91;
    for (owner_reply, expected_status) in [
        (
            PartitionReadReply::NotFound,
            IggyError::TransientNotAccepted.as_code(),
        ),
        (
            PartitionReadReply::Rejected(IggyError::NotPrimary),
            IggyError::NotPrimary.as_code(),
        ),
        (
            PartitionReadReply::Rejected(IggyError::HistoryUnavailable),
            IggyError::HistoryUnavailable.as_code(),
        ),
        (
            PartitionReadReply::ConsumerOffset {
                stored: None,
                current_offset: 0,
            },
            0,
        ),
    ] {
        let bus = SpyBus::default();
        let mut shard = test_shard(&bus, 0, 1, 1);
        let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        shard.attach_senders(vec![sender]);
        let shard = Rc::new(shard);
        let namespace = route_one_partition(&shard);
        let owner_task = compio::runtime::spawn(async move {
            let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { read, reply, .. }) =
                owner_inbox.recv().await.unwrap()
            else {
                panic!("the read must have reached the owner");
            };
            assert!(matches!(
                read,
                PartitionRead::ConsumerOffsetOnPrimary { .. }
            ));
            reply.try_send(owner_reply).unwrap();
        });
        let offset_body = GetConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
        }
        .to_bytes();
        let request = with_partition_incarnation(
            &shard,
            namespace,
            request_message(Operation::NonReplicated, 1, 1, 1, &offset_body),
        );
        let attachment = attach_root_session(&shard, 1, 1);

        handle_get_consumer_offset(
            &shard,
            ClientOrigin::capture(&shard.bus, TRANSPORT_CLIENT_ID),
            &request,
            Some(DEFAULT_ROOT_USER_ID),
            Some(&attachment),
        )
        .await;
        owner_task.await.expect("the owner task must finish");

        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1);
        let (_, frame) = &replies[0];
        assert_eq!(frame.len(), std::mem::size_of::<ReplyHeader>());
        let status_start = std::mem::offset_of!(ReplyHeader, status);
        let status = u32::from_le_bytes(frame[status_start..status_start + 4].try_into().unwrap());
        assert_eq!(status, expected_status);
    }
}

#[compio::test]
async fn given_an_offset_read_when_history_is_stale_should_reject_before_owner_dispatch() {
    for consumer in [
        WireConsumer::consumer(WireIdentifier::numeric(1)),
        WireConsumer::consumer_group(WireIdentifier::numeric(999)),
        WireConsumer::external_group(WireIdentifier::numeric(999)),
    ] {
        for (ahead, expected) in [
            (false, IggyError::HistoryUnavailable),
            (true, IggyError::TransientNotAccepted),
        ] {
            let bus = SpyBus::default();
            let mut shard = test_shard(&bus, 0, 1, 1);
            let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
            shard.attach_senders(vec![sender]);
            let shard = Rc::new(shard);
            let namespace = route_one_partition(&shard);
            let wire = GetConsumerOffsetRequest {
                consumer: consumer.clone(),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
            };
            let request = with_partition_incarnation(
                &shard,
                namespace,
                request_message(Operation::NonReplicated, 1, 1, 1, &wire.to_bytes()),
            )
            .transmute_header(|old, header: &mut RoutedRequestHeader| {
                *header = old;
                if ahead {
                    header.minimum_metadata_op = current_metadata_commit(&shard) + 1;
                } else {
                    header.partition_incarnation = 0;
                }
            });
            let attachment = attach_root_session(&shard, 1, 1);

            handle_get_consumer_offset(
                &shard,
                ClientOrigin::capture(&shard.bus, 91),
                &request,
                Some(DEFAULT_ROOT_USER_ID),
                Some(&attachment),
            )
            .await;

            let replies = bus.client_replies.borrow();
            assert_eq!(replies.len(), 1);
            let frame = &replies[0].1;
            let status_start = std::mem::offset_of!(ReplyHeader, status);
            let status =
                u32::from_le_bytes(frame[status_start..status_start + 4].try_into().unwrap());
            assert_eq!(status, expected.as_code(), "consumer {consumer:?}");
            assert!(owner_inbox.try_recv().is_err());
        }
    }
}

#[test]
fn given_a_missing_group_when_resolving_offset_should_still_require_its_partition_primary() {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = route_one_partition(&shard);
    let context = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_offset_metadata(namespace, None, 0)
        .unwrap()
        .context(current_metadata_commit(&shard));
    for consumer in [
        WireConsumer::consumer_group(WireIdentifier::numeric(999)),
        WireConsumer::external_group(WireIdentifier::numeric(999)),
    ] {
        let (resolved, partition, read) = resolve_primary_consumer_offset_request(
            &shard,
            &GetConsumerOffsetRequest {
                consumer,
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: None,
            },
            context,
        )
        .unwrap();
        assert_eq!(resolved, namespace);
        assert_eq!(partition, 0);
        assert!(matches!(
            read,
            PartitionRead::ConsumerOffsetOnPrimary { consumer: None, .. }
        ));
    }
}

#[test]
fn given_an_offset_read_ahead_of_metadata_when_namespace_is_missing_should_report_not_accepted() {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    route_one_partition(&shard);
    let local_metadata_op = current_metadata_commit(&shard);
    for (stream_id, topic_id, partition_id, expected) in [
        (
            1,
            0,
            0,
            IggyError::StreamIdNotFound(Identifier::numeric(1).unwrap()),
        ),
        (
            0,
            1,
            0,
            IggyError::TopicIdNotFound(
                Identifier::numeric(1).unwrap(),
                Identifier::numeric(0).unwrap(),
            ),
        ),
        (
            0,
            0,
            1,
            IggyError::PartitionNotFound(
                1,
                Identifier::numeric(0).unwrap(),
                Identifier::numeric(0).unwrap(),
            ),
        ),
    ] {
        let wire = GetConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(stream_id),
            topic_id: WireIdentifier::numeric(topic_id),
            partition_id: Some(partition_id),
        };
        for (metadata_op, expected) in [
            (local_metadata_op + 1, IggyError::TransientNotAccepted),
            (local_metadata_op, expected),
        ] {
            let result = resolve_primary_consumer_offset_request(
                &shard,
                &wire,
                PartitionContext {
                    metadata_op,
                    ..PartitionContext::default()
                },
            );
            assert_eq!(
                result.err(),
                Some(expected),
                "stream={stream_id}, topic={topic_id}, partition={partition_id}, metadata_op={metadata_op}"
            );
        }
    }
}
