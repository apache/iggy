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

/// An undecodable request body is a PERMANENT client error, so every read
/// on this path must answer a nonzero status. The fail-fast shapes these
/// used to borrow all decode as success: the empty poll reads as a
/// 0-message poll, an empty consumer-offset body as "no offset stored",
/// and a status-0 `delete_segments` ack as a completed trim. A client on a
/// skewed protocol would loop on those forever with no error to surface.
#[compio::test]
async fn undecodable_read_bodies_must_deny_typed_not_fabricate_success() {
    const TRANSPORT: u128 = 91;
    const VSR_CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
    // Shorter than any of the three request encodings, so each decoder
    // fails on length before it can interpret a field.
    const TRUNCATED_BODY: &[u8] = &[0x01];

    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let attachment = attach_root_session(&shard, VSR_CLIENT, SESSION);

    let poll = request_message(
        Operation::NonReplicated,
        VSR_CLIENT,
        SESSION,
        1,
        TRUNCATED_BODY,
    );
    handle_poll_messages(
        &shard,
        ClientOrigin::capture(&shard.bus, TRANSPORT),
        &poll,
        Some(DEFAULT_ROOT_USER_ID),
        poll.header().client,
        &attachment,
    )
    .await;

    let offset = request_message(
        Operation::NonReplicated,
        VSR_CLIENT,
        SESSION,
        2,
        TRUNCATED_BODY,
    );
    handle_get_consumer_offset(
        &shard,
        ClientOrigin::capture(&shard.bus, TRANSPORT),
        &offset,
        Some(DEFAULT_ROOT_USER_ID),
        Some(&attachment),
    )
    .await;

    let delete = request_message(
        Operation::DeleteSegments,
        VSR_CLIENT,
        SESSION,
        3,
        TRUNCATED_BODY,
    );
    handle_delete_segments_request(
        &shard,
        ClientOrigin::capture(&shard.bus, TRANSPORT),
        Some((VSR_CLIENT, SESSION)),
        &delete,
    )
    .await;

    let replies = bus.client_replies.borrow();
    assert_eq!(
        replies.len(),
        3,
        "one deny frame per undecodable request, none of them silent"
    );
    for (label, (client, frame)) in ["poll_messages", "get_consumer_offset", "delete_segments"]
        .into_iter()
        .zip(replies.iter())
    {
        assert_eq!(*client, TRANSPORT, "{label} deny must target the transport");
        let status =
            u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
        assert_eq!(
            status,
            IggyError::InvalidCommand.as_code(),
            "{label} with an undecodable body must carry a nonzero status"
        );
    }
}

/// A WELL-FORMED read against a stream that does not exist is a permanent
/// addressing error, and it reaches the server through a public SDK method
/// (a typo'd or deleted stream). Both fail-fast shapes decode as success:
/// the empty poll as a 0-message read, and an empty consumer-offset body
/// as `None`, which is indistinguishable from a fresh consumer -- so the
/// caller resumes from its configured default and silently reprocesses.
/// The same lookup 404s over REST.
#[compio::test]
async fn unresolved_read_targets_must_deny_typed_not_read_as_empty() {
    const TRANSPORT: u128 = 91;
    const VSR_CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
    const MISSING_STREAM: u32 = 404;

    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let attachment = attach_root_session(&shard, VSR_CLIENT, SESSION);

    let poll_body = PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::Numeric(1)),
        stream_id: WireIdentifier::Numeric(MISSING_STREAM),
        topic_id: WireIdentifier::Numeric(1),
        partition_id: Some(1),
        strategy: WirePollingStrategy::offset(0),
        count: 10,
        auto_commit: false,
    }
    .to_bytes();
    let poll = request_message(Operation::NonReplicated, VSR_CLIENT, SESSION, 1, &poll_body);
    handle_poll_messages(
        &shard,
        ClientOrigin::capture(&shard.bus, TRANSPORT),
        &poll,
        Some(DEFAULT_ROOT_USER_ID),
        poll.header().client,
        &attachment,
    )
    .await;

    let offset_body = GetConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::Numeric(1)),
        stream_id: WireIdentifier::Numeric(MISSING_STREAM),
        topic_id: WireIdentifier::Numeric(1),
        partition_id: Some(1),
    }
    .to_bytes();
    let offset = request_message(
        Operation::NonReplicated,
        VSR_CLIENT,
        SESSION,
        2,
        &offset_body,
    );
    handle_get_consumer_offset(
        &shard,
        ClientOrigin::capture(&shard.bus, TRANSPORT),
        &offset,
        Some(DEFAULT_ROOT_USER_ID),
        Some(&attachment),
    )
    .await;

    let replies = bus.client_replies.borrow();
    assert_eq!(
        replies.len(),
        2,
        "one deny frame per unresolved read, none of them silent"
    );
    for (label, (client, frame)) in ["poll_messages", "get_consumer_offset"]
        .into_iter()
        .zip(replies.iter())
    {
        assert_eq!(*client, TRANSPORT, "{label} deny must target the transport");
        let status =
            u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
        assert_eq!(
            status,
            IggyError::StreamIdNotFound(
                Identifier::numeric(MISSING_STREAM).expect("a nonzero numeric identifier")
            )
            .as_code(),
            "{label} against a missing stream must carry the not-found status"
        );
    }
}

/// The owner can build a partition before this shard seeds its row.
#[compio::test]
async fn given_committed_partition_without_a_row_when_polling_should_reach_the_hash_owner() {
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = create_one_partition(&shard);
    assert!(shard.shards_table().shard_for(namespace).is_none());

    assert_poll_reaches_owner(&shard, namespace, &owner_inbox).await;
}

#[compio::test]
async fn given_missing_owner_sender_when_polling_should_report_not_accepted() {
    const OWNER_WITHOUT_SENDER: u16 = 1;
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = create_one_partition(&shard);
    shard.shards_table().insert(
        namespace,
        PartitionLocation::new(ShardId::new(OWNER_WITHOUT_SENDER), 0),
    );

    // A route exists, but no sender was attached to submit work to its owner.
    assert_eq!(
        poll_and_expect_error(&shard, namespace).await,
        IggyError::TransientNotAccepted
    );
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    assert_poll_reaches_owner(&shard, namespace, &owner_inbox).await;
}

#[compio::test]
async fn given_full_owner_inbox_when_polling_should_report_not_accepted() {
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let inbox_capacity = 1;
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, inbox_capacity, 1);
    // Occupy the only slot before polling; no task drains this inbox.
    sender
        .try_send(ShardFrame::lifecycle(LifecycleFrame::MetadataCommitTick))
        .unwrap();
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);

    assert_eq!(
        poll_and_expect_error(&shard, namespace).await,
        IggyError::TransientNotAccepted
    );
    assert!(matches!(
        owner_inbox.try_recv().unwrap(),
        ShardFrame::Lifecycle(LifecycleFrame::MetadataCommitTick)
    ));
    assert!(
        owner_inbox.try_recv().is_err(),
        "only the filler frame may be queued; the poll was never submitted"
    );
    assert_poll_reaches_owner(&shard, namespace, &owner_inbox).await;
}

#[compio::test]
async fn given_closed_owner_inbox_when_polling_should_report_not_accepted() {
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);
    assert_poll_reaches_owner(&shard, namespace, &owner_inbox).await;
    // Closing the destination leaves its sender attached, so submission fails.
    drop(owner_inbox);

    assert_eq!(
        poll_and_expect_error(&shard, namespace).await,
        IggyError::TransientNotAccepted
    );
}

#[compio::test]
async fn given_submitted_poll_when_owner_drops_reply_should_report_unknown_acceptance() {
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);

    // Receive the request before dropping its reply. Submission succeeded,
    // so the caller cannot infer whether the owner accepted any progress.
    let owner_task = compio::runtime::spawn(async move {
        let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. }) =
            owner_inbox.recv().await.unwrap()
        else {
            panic!("the poll must have reached the owner");
        };
        drop(reply);
    });

    assert_eq!(
        poll_and_expect_error(&shard, namespace).await,
        IggyError::ShardCommunicationError
    );
    owner_task.await.expect("the owner task must finish");
}

#[compio::test]
async fn given_decrypt_failure_when_building_poll_reply_should_return_rejected_error() {
    let bus = SpyBus::default();
    let encryptor = Arc::new(EncryptorKind::Aes256Gcm(
        Aes256GcmEncryptor::new(&[7; 32]).expect("valid key"),
    ));
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);

    // The first stored record was written in plaintext, the second with
    // the partition's key: only the second may be served.
    let owner_task = compio::runtime::spawn(async move {
        for record in [
            stored_batch_record(None),
            stored_batch_record(Some(&encryptor)),
        ] {
            let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. }) =
                owner_inbox.recv().await.unwrap()
            else {
                panic!("the poll must have reached the owner");
            };
            reply
                .try_send(PartitionReadReply::Poll {
                    context: PartitionContext::default(),
                    empty_permit: None,
                    fragments: PollFragments::from_iter([Fragment::whole(record)]),
                    current_offset: 1,
                    encryptor: Some(Arc::clone(&encryptor)),
                    next_offset: None,
                })
                .expect("the caller still awaits the reply");
        }
    });

    let attachment = attach_root_session(&shard, 1, 1);
    assert!(matches!(
        poll_attached(&shard, namespace, &attachment).await,
        Err(ReadPolledMessagesError::Rejected(
            IggyError::CannotDecryptData
        ))
    ));
    let reply = poll_attached(&shard, namespace, &attachment)
        .await
        .unwrap_or_else(|_| panic!("a record encrypted with the shard key must decrypt"));
    assert!(reply.total_len() > size_of::<ReplyHeader>());
    owner_task.await.expect("the owner task must finish");
}

#[compio::test]
async fn given_pending_poll_when_owner_reply_times_out_should_report_unknown_acceptance() {
    const TRANSPORT_CLIENT_ID: u128 = 91;
    const VSR_CLIENT_ID: u128 = 1;
    let bus = SpyBus::default();
    // Expire the reply timeout deterministically, without a wall clock wait.
    bus.instant_timers.set(true);
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);
    let attachment = attach_root_session(&shard, VSR_CLIENT_ID, 1);
    let poll_body = PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        strategy: WirePollingStrategy::offset(0),
        count: 10,
        auto_commit: true,
    }
    .to_bytes();
    let request = with_partition_incarnation(
        &shard,
        namespace,
        request_message(Operation::NonReplicated, VSR_CLIENT_ID, 1, 1, &poll_body),
    );

    // Keep the owner request queued so its live reply sender forces the
    // timeout path. The owner can still receive the request after that timeout.
    handle_poll_messages(
        &shard,
        ClientOrigin::capture(&shard.bus, TRANSPORT_CLIENT_ID),
        &request,
        Some(DEFAULT_ROOT_USER_ID),
        request.header().client,
        &attachment,
    )
    .await;

    // The client receives one error header, with no successful empty poll body.
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1);
    let (client_id, frame) = &replies[0];
    assert_eq!(*client_id, TRANSPORT_CLIENT_ID);
    assert_eq!(frame.len(), std::mem::size_of::<ReplyHeader>());
    let status_start = std::mem::offset_of!(ReplyHeader, status);
    let status = u32::from_le_bytes(frame[status_start..status_start + 4].try_into().unwrap());
    assert_eq!(status, IggyError::ShardCommunicationError.as_code());
    drop(replies);

    // Timing out abandons the reply receiver; a late owner reply cannot
    // replace the communication error or produce a second client response.
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. }) =
        owner_inbox.try_recv().unwrap()
    else {
        panic!("the timed out poll must remain queued for its owner");
    };
    assert!(
        reply
            .try_send(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
            .is_err(),
        "the timeout must have dropped the caller's reply receiver"
    );
    assert_eq!(bus.client_replies.borrow().len(), 1);
}

/// A relayed write whose owner drops the reply channel (a view-change
/// reset, a park eviction) has an unknown outcome. The client must hear
/// that at once under its own request id, so it replays the id instead of
/// waiting out its whole deadline.
#[compio::test]
async fn given_relayed_write_when_owner_drops_reply_should_answer_not_committed() {
    let bus = SpyBus::default();
    let owner_inbox = Box::pin(relay_partition_write(&bus)).await;
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { reply, .. }) =
        owner_inbox.try_recv().unwrap()
    else {
        panic!("the write must reach its owner");
    };
    drop(reply);

    assert_relayed_not_committed(&bus).await;
}

/// An owner that does not answer within the submit budget leaves the
/// outcome unknown too. The answer must come while the client can still
/// replay, so the budget stays below the SDK's operation deadline.
#[compio::test]
async fn given_relayed_write_when_owner_reply_expires_should_answer_not_committed() {
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    // Held, so the reply sender stays alive and only the budget can expire.
    let _owner_inbox = Box::pin(relay_partition_write(&bus)).await;

    assert_relayed_not_committed(&bus).await;
    let budget = *bus
        .sleeps
        .borrow()
        .last()
        .expect("the wait arms its budget");
    assert!(
        budget < iggy_common::BINARY_OPERATION_TIMEOUT,
        "the expiry answer must reach a client that can still replay, budget {budget:?}"
    );
}

const RELAYED_TRANSPORT: u128 = 91;

const RELAYED_REQUEST: u64 = 7;

/// Dispatch a partition write from a transport whose id differs from its
/// VSR client id, so the committed reply is relayed. Returns the owner
/// inbox holding the submitted write and its reply sender.
async fn relay_partition_write(bus: &SpyBus) -> Receiver<ShardFrame> {
    const VSR_CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    let mut shard = test_shard(bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);
    let admission = dispatch_partition_request(
        &shard,
        request_message(
            Operation::SendMessages,
            VSR_CLIENT,
            SESSION,
            RELAYED_REQUEST,
            &[],
        ),
        PartitionRequester {
            vsr_client_id: VSR_CLIENT,
            bound_session: SESSION,
            origin: ClientOrigin::capture(&shard.bus, RELAYED_TRANSPORT),
            acting_user_id: Some(DEFAULT_ROOT_USER_ID),
        },
        None,
        Some(namespace.inner()),
        None,
    )
    .await;
    assert!(matches!(admission, PartitionAdmission::Admitted));
    owner_inbox
}

/// Wait for the relay task to answer, then check that its one frame
/// carries `TransientNotCommitted` for the relayed request.
async fn assert_relayed_not_committed(bus: &SpyBus) {
    const POLL: std::time::Duration = std::time::Duration::from_millis(1);
    const MAX_POLLS: usize = 1_000;
    const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
    const REQUEST_OFFSET: usize = std::mem::offset_of!(ReplyHeader, request);
    for _ in 0..MAX_POLLS {
        if !bus.client_replies.borrow().is_empty() {
            break;
        }
        compio::time::sleep(POLL).await;
    }
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1, "an unknown outcome must not be silent");
    let (client, frame) = &replies[0];
    assert_eq!(*client, RELAYED_TRANSPORT);
    let status = u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
    assert_eq!(status, IggyError::TransientNotCommitted.as_code());
    let request = u64::from_le_bytes(
        frame[REQUEST_OFFSET..REQUEST_OFFSET + 8]
            .try_into()
            .unwrap(),
    );
    assert_eq!(request, RELAYED_REQUEST, "the replay must reuse this id");
}

/// Attempt an already resolved poll of an attached root session and
/// require an error, including when no owner reply arrives. Bypassing the
/// request resolve isolates owner routing and reply handling from
/// authentication and request decoding. The poll names the incarnation of
/// `namespace`, so the poll metadata gate and the context fence pass for
/// an existing partition.
async fn poll_and_expect_error(shard: &Rc<TestShard>, namespace: IggyNamespace) -> IggyError {
    match poll_once(shard, namespace).await {
        Err(ReadPolledMessagesError::Rejected(error)) => error,
        Err(ReadPolledMessagesError::Fallback(_)) => {
            panic!("poll must not return an empty reply")
        }
        Ok(_) => panic!("poll must not succeed without an owner reply"),
    }
}

/// One root-session poll of partition 0 of `namespace`, as the binary
/// transports resolve it.
async fn poll_once(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
) -> Result<BusMessage, ReadPolledMessagesError> {
    let attachment = attach_root_session(shard, 1, 1);
    poll_attached(shard, namespace, &attachment).await
}

async fn poll_attached(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
    attachment: &SessionAttachment,
) -> Result<BusMessage, ReadPolledMessagesError> {
    let vsr_client_id = 1;
    let session = 1;
    let transport_client_id = 91;
    let consumer_id = 1;
    let partition_id = 0;
    let request = with_partition_incarnation(
        shard,
        namespace,
        request_message(Operation::NonReplicated, vsr_client_id, session, 1, &[]),
    );
    let resolved_poll = (
        namespace,
        partition_id,
        PollingConsumer::Consumer(consumer_id, usize::try_from(partition_id).unwrap()),
        PollingArgs::new(PollingStrategy::offset(0), 1, true),
    );
    read_polled_messages(
        shard,
        ClientOrigin::capture(&shard.bus, transport_client_id),
        &request,
        resolved_poll,
        attachment,
        shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .poll_metadata(namespace, None, transport_client_id)
            .unwrap(),
    )
    .await
}

/// The control of a routing refusal: the same poll reaches the owner
/// inbox once routing can deliver it, so the refusal came from routing
/// and not from a gate before it. Nothing answers in the inbox, so the
/// bus expires the reply timeout at once.
async fn assert_poll_reaches_owner(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
    owner_inbox: &Receiver<ShardFrame>,
) {
    shard.bus.instant_timers.set(true);
    assert_eq!(
        poll_and_expect_error(shard, namespace).await,
        IggyError::ShardCommunicationError
    );
    assert!(
        matches!(
            owner_inbox.try_recv(),
            Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
                read: PartitionRead::PollOnPrimary { .. },
                ..
            }))
        ),
        "the poll must reach the owner once routing can deliver it"
    );
}
