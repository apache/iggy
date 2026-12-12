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

#[compio::test]
async fn given_a_lockstep_read_when_drained_should_finish_without_a_child_task() {
    const READ_REQUEST: u64 = 1;
    let config = Arc::new(ServerConfig::default());
    let (bus, shard, host) = root_host(ServerConfig::default());
    bind_root_session(&shard, host.sessions()).await;
    let queued = QueuedClientRequest::new(
        ClientOrigin::capture(&bus, ROOT_TRANSPORT),
        held_get_me(READ_REQUEST, 0),
    );
    let queues = Rc::new(RefCell::new(AHashMap::from_iter([(
        ROOT_TRANSPORT,
        ClientRequestQueue::from_iter([queued]),
    )])));
    let drain = Rc::new(ClientDrain::new(&config));
    let spawned_before = bus.spawned.get();
    drain_client_requests(
        shard,
        Rc::clone(host.sessions()),
        config,
        queues,
        &drain,
        ROOT_TRANSPORT,
    )
    .await;
    assert_eq!(bus.spawned.get() - spawned_before, 0);
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1);
    assert_eq!(reply_request(&replies[0].1), READ_REQUEST);
    assert_eq!(reply_status(&replies[0].1), 0);
}

#[compio::test]
async fn given_no_queued_frame_when_another_request_ends_should_keep_the_read_inline() {
    const READ_REQUEST: u64 = 1;
    let config = Arc::new(ServerConfig::default());
    let (bus, shard, host) = root_host(ServerConfig::default());
    bind_root_session(&shard, host.sessions()).await;
    let queued = QueuedClientRequest::new(
        ClientOrigin::capture(&bus, ROOT_TRANSPORT),
        held_get_me(READ_REQUEST, UNAPPLIED_OP),
    );
    let queues = Rc::new(RefCell::new(AHashMap::from_iter([(
        ROOT_TRANSPORT,
        ClientRequestQueue::from_iter([queued]),
    )])));
    let drain = Rc::new(ClientDrain::new(&config));
    let unrelated = drain.admit(Admission::Cap).await;
    let spawned_before = bus.spawned.get();
    let running = drain_client_requests(
        Rc::clone(&shard),
        Rc::clone(host.sessions()),
        config,
        queues,
        &drain,
        ROOT_TRANSPORT,
    );
    futures::pin_mut!(running);
    assert!(futures::poll!(running.as_mut()).is_pending());
    drop(unrelated);
    assert!(futures::poll!(running.as_mut()).is_pending());
    assert_eq!(bus.spawned.get() - spawned_before, 0);
    assert!(bus.client_replies.borrow().is_empty());
    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(UNAPPLIED_OP);
    running.await;
    assert_eq!(bus.spawned.get() - spawned_before, 0);
    assert_eq!(bus.client_replies.borrow().len(), 1);
}

/// A read held for the metadata frontier runs in its own task, so a `PING`
/// behind it on the same connection gets its reply first.
#[compio::test]
async fn given_a_held_read_when_a_ping_follows_on_one_connection_should_answer_the_ping_first() {
    const READ_REQUEST: u64 = 1;
    const PING_REQUEST: u64 = 2;
    let (bus, shard, host) = root_host(ServerConfig::default());
    bind_root_session(&shard, host.sessions()).await;

    host.on_client_request(ROOT_TRANSPORT, held_get_me(READ_REQUEST, UNAPPLIED_OP));
    host.on_client_request(
        ROOT_TRANSPORT,
        root_read(PING_CODE, PING_REQUEST).into_generic(),
    );
    await_replies(&bus, 1).await;
    {
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "the ping must not wait for the held read");
        assert_eq!(reply_request(&replies[0].1), PING_REQUEST);
        assert_eq!(reply_status(&replies[0].1), 0);
    }

    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(UNAPPLIED_OP);
    await_replies(&bus, 2).await;
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 2, "the read must answer once its op applies");
    assert_eq!(reply_request(&replies[1].1), READ_REQUEST);
    assert_eq!(reply_status(&replies[1].1), 0);
}

#[compio::test]
async fn given_a_held_partition_poll_when_ping_follows_should_answer_ping_before_owner_reply() {
    assert_held_poll_promotes(WirePollingStrategy::offset(0), false).await;
}

#[compio::test]
async fn given_a_promoted_next_poll_when_store_queues_should_keep_its_progress_guard() {
    assert_held_poll_promotes(WirePollingStrategy::next(), true).await;
}

async fn assert_held_poll_promotes(strategy: WirePollingStrategy, store_follows: bool) {
    const POLL_REQUEST: u64 = 1;
    const PING_REQUEST: u64 = 2;
    const STORE_REQUEST: u64 = 3;
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = create_one_partition(&shard);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    commit_root_session(&shard);
    let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
    let host = ServerHost::new(&bus, &shard_handle, Arc::new(ServerConfig::default()));
    bind_root_session(&shard, host.sessions()).await;
    let poll = with_incarnation(&shard, namespace, root_poll(POLL_REQUEST, strategy));
    let spawned_before = bus.spawned.get();
    host.on_client_request(ROOT_TRANSPORT, poll.into_generic());
    settle().await;
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
        read: PartitionRead::PollOnPrimary { .. },
        reply,
        ..
    }) = owner_inbox
        .try_recv()
        .expect("the poll must reach its partition owner")
    else {
        panic!("the owner must receive a primary-gated poll");
    };
    assert!(bus.client_replies.borrow().is_empty());
    assert_eq!(
        bus.spawned.get() - spawned_before,
        1,
        "only the connection drain is spawned"
    );

    if store_follows {
        let store = with_incarnation(&shard, namespace, root_offset_store(STORE_REQUEST));
        host.on_client_request(ROOT_TRANSPORT, store.into_generic());
    }

    host.on_client_request(
        ROOT_TRANSPORT,
        root_read(PING_CODE, PING_REQUEST).into_generic(),
    );
    await_replies(&bus, 1).await;
    {
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "PING must not wait for partition I/O");
        assert_eq!(reply_request(&replies[0].1), PING_REQUEST);
    }
    assert_eq!(
        bus.spawned.get() - spawned_before,
        2,
        "the held read is promoted once"
    );
    assert!(
        owner_inbox.try_recv().is_err(),
        "promotion must reuse the same read"
    );
    reply
        .try_send(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted,
        ))
        .unwrap();
    await_replies(&bus, 2).await;
    if store_follows {
        settle().await;
        if let Ok(frame) = owner_inbox.try_recv() {
            let ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { reply, .. }) = frame else {
                panic!("only the queued store may reach the owner after the poll replies");
            };
            drop(reply);
        }
        await_replies(&bus, 3).await;
    }
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), if store_follows { 3 } else { 2 });
    assert_eq!(reply_request(&replies[1].1), POLL_REQUEST);
    if store_follows {
        assert_eq!(reply_request(&replies[2].1), STORE_REQUEST);
    }
}

#[compio::test]
async fn given_a_deferred_poll_when_resolving_progress_should_take_the_lane_of_its_plain_poll() {
    let (_bus, shard, _host) = root_host(ServerConfig::default());
    create_one_partition(&shard);
    let key = |code: u32, body: &[u8]| {
        let mut message =
            wire_request(Operation::NonReplicated, ROOT_CLIENT, ROOT_SESSION, 1, body);
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .reserved[..4]
            .copy_from_slice(&code.to_le_bytes());
        progress_key(&shard, &message.into_generic())
    };
    for (strategy, auto_commit, takes_lane) in [
        (WirePollingStrategy::next(), false, true),
        (WirePollingStrategy::offset(0), true, true),
        (WirePollingStrategy::offset(0), false, false),
    ] {
        let poll = PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
            strategy,
            count: 1,
            auto_commit,
        };
        let plain = key(POLL_MESSAGES_CODE, &poll.to_bytes());
        assert_eq!(plain.is_some(), takes_lane);
        let deferred = DeferredPollMessagesRequest {
            poll,
            wait_us: 1,
            min_count: 1,
            max_bytes: u32::try_from(MIN_DEFERRED_POLL_MAX_BYTES).unwrap(),
            request_timeout_us: 1 + MIN_DEFERRED_POLL_REPLY_MARGIN_US,
        };
        assert_eq!(
            key(POLL_MESSAGES_DEFERRED_CODE, &deferred.to_bytes()),
            plain
        );
    }
}

#[compio::test]
async fn given_a_full_cap_when_a_deferred_poll_queues_should_keep_it_where_a_cancel_finds_it() {
    let (bus, shard, host) = root_host(ServerConfig::default());
    create_one_partition(&shard);
    bind_root_session(&shard, host.sessions()).await;
    let mut config = ServerConfig::default();
    config.message_bus.client_queue_capacity = 1;
    let config = Arc::new(config);
    let drain = Rc::new(ClientDrain::new(&config));
    let held = drain.admit(Admission::Cap).await;
    let message = root_deferred_poll(1, false);
    let mut queue = ClientRequestQueue::default();
    queue.push_back(QueuedClientRequest::new(
        ClientOrigin::capture(&bus, ROOT_TRANSPORT),
        message.into_generic(),
    ));
    let queues = Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, queue)])));
    let queued = || {
        queues
            .borrow()
            .get(&ROOT_TRANSPORT)
            .map_or(0, |queue| queue.requests.len())
    };
    let running = drain_client_requests(
        Rc::clone(&shard),
        Rc::clone(host.sessions()),
        config,
        Rc::clone(&queues),
        &drain,
        ROOT_TRANSPORT,
    );
    futures::pin_mut!(running);
    assert!(futures::poll!(running.as_mut()).is_pending());
    assert_eq!(queued(), 1, "at the cap the deferred poll stays queued");

    drop(held);
    let _ = futures::poll!(running.as_mut());
    assert_eq!(queued(), 0, "room under the cap admits it");
}

#[compio::test]
async fn given_a_queued_deferred_poll_when_its_cancel_arrives_should_drop_it_before_admission() {
    assert_cancel_of_queued_deferred_poll(true).await;
}

#[compio::test]
async fn given_a_queued_deferred_poll_when_a_cancel_names_another_request_should_still_admit_it() {
    assert_cancel_of_queued_deferred_poll(false).await;
}

/// Queues an auto-commit deferred poll behind a drain whose only place
/// under the cap is taken, then sends a cancellation the way the transport
/// does. A poll admitted after its own cancellation would park and commit
/// with nothing left to abort it, so only that cancellation may keep it
/// from its owner.
async fn assert_cancel_of_queued_deferred_poll(cancel_names_the_poll: bool) {
    const POLL_REQUEST: u64 = 3;
    let cancelled = if cancel_names_the_poll {
        POLL_REQUEST
    } else {
        POLL_REQUEST + 1
    };
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = create_one_partition(&shard);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    commit_root_session(&shard);
    let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    bind_root_session(&shard, &sessions).await;
    let mut server_config = ServerConfig::default();
    server_config.message_bus.client_queue_capacity = 1;
    let server_config = Arc::new(server_config);
    let queues: ClientRequestQueues = Rc::default();
    let active: ActiveClientRequests = Rc::default();
    let enqueue = |message| {
        enqueue_client_request(
            &bus,
            &shard_handle,
            ClientDispatch {
                sessions: &sessions,
                server_config: &server_config,
                queues: &queues,
            },
            &active,
            ROOT_TRANSPORT,
            message,
        );
    };
    let poll_queued = || {
        queues.borrow().get(&ROOT_TRANSPORT).is_some_and(|queue| {
            queue.requests.iter().any(|queued| {
                queued
                    .message
                    .try_as_typed::<RequestHeader>()
                    .is_ok_and(|request| request.header().request == POLL_REQUEST)
            })
        })
    };

    // The first read takes the only place under the cap and the second
    // holds the drain, so the poll behind them stays queued.
    enqueue(held_get_me(1, UNAPPLIED_OP));
    enqueue(held_get_me(2, UNAPPLIED_OP));
    settle().await;
    let poll = with_incarnation(&shard, namespace, root_deferred_poll(POLL_REQUEST, true));
    enqueue(poll.into_generic());
    assert!(poll_queued(), "the full cap keeps the poll queued");

    enqueue(root_read(CANCEL_DEFERRED_REQUEST_CODE, cancelled).into_generic());
    assert_eq!(
        poll_queued(),
        !cancel_names_the_poll,
        "a cancellation removes only the queued poll that it names"
    );

    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(UNAPPLIED_OP);
    await_replies(&bus, 2).await;
    settle().await;
    let reached_owner = std::iter::from_fn(|| owner_inbox.try_recv().ok()).any(|frame| {
        matches!(
            frame,
            ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
                read: PartitionRead::DeferredPoll(_),
                ..
            })
        )
    });
    assert_eq!(
        reached_owner, !cancel_names_the_poll,
        "only a poll that was not cancelled reaches its owner"
    );
    let mut replies: Vec<u64> = bus
        .client_replies
        .borrow()
        .iter()
        .map(|(_, frame)| reply_request(frame))
        .collect();
    replies.sort_unstable();
    let expected: &[u64] = if cancel_names_the_poll {
        &[1, 2, POLL_REQUEST]
    } else {
        &[1, 2]
    };
    assert_eq!(
        replies, expected,
        "a cancelled committing poll answers once, and the cancellation gets no reply of its own"
    );
}

/// A poll of partition 0 by the root session, sent as `request`.
fn root_poll(request: u64, strategy: WirePollingStrategy) -> Message<RequestHeader> {
    let body = PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        strategy,
        count: 1,
        auto_commit: false,
    }
    .to_bytes();
    let mut poll = wire_request(
        Operation::NonReplicated,
        ROOT_CLIENT,
        ROOT_SESSION,
        request,
        &body,
    );
    let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut poll.as_mut_slice()[..size_of::<RequestHeader>()],
    );
    header.reserved[..4].copy_from_slice(&POLL_MESSAGES_CODE.to_le_bytes());
    poll
}

/// A consumer offset store of partition 0 by the root session, sent as
/// `request`.
fn root_offset_store(request: u64) -> Message<RequestHeader> {
    let body = StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        offset: 7,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    wire_request(
        Operation::StoreConsumerOffset,
        ROOT_CLIENT,
        ROOT_SESSION,
        request,
        &body,
    )
}

/// `message` with the incarnation of the partition at `namespace`.
fn with_incarnation(
    shard: &TestShard,
    namespace: IggyNamespace,
    mut message: Message<RequestHeader>,
) -> Message<RequestHeader> {
    bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
    )
    .partition_incarnation = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    message
}

/// A deferred poll of partition 0 by the root session, sent as `request`.
fn root_deferred_poll(request: u64, auto_commit: bool) -> Message<RequestHeader> {
    let poll = DeferredPollMessagesRequest {
        poll: PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
            strategy: WirePollingStrategy::offset(0),
            count: 1,
            auto_commit,
        },
        wait_us: 1,
        min_count: 1,
        max_bytes: u32::try_from(MIN_DEFERRED_POLL_MAX_BYTES).unwrap(),
        request_timeout_us: 1 + MIN_DEFERRED_POLL_REPLY_MARGIN_US,
    }
    .to_bytes();
    let mut message = wire_request(
        Operation::NonReplicated,
        ROOT_CLIENT,
        ROOT_SESSION,
        request,
        &poll,
    );
    bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
    )
    .reserved[..4]
        .copy_from_slice(&POLL_MESSAGES_DEFERRED_CODE.to_le_bytes());
    message
}
