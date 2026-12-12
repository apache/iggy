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

/// Partitions of the topic that the lane tests of a fetch create.
const FETCH_PARTITIONS: u32 = 3;

#[compio::test]
async fn given_a_held_store_when_next_and_offset_reads_queue_should_wait_for_its_guard() {
    const CONSUMER_ID: u32 = 1;
    const NEXT_REQUEST: u64 = 2;
    const OFFSET_REQUEST: u64 = 3;
    let (bus, shard, host) = root_host(ServerConfig::default());
    let namespace = create_one_partition(&shard);
    bind_root_session(&shard, host.sessions()).await;
    let config = Arc::new(ServerConfig::default());
    let drain = Rc::new(ClientDrain::new(&config));
    let store = StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER_ID)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        offset: 0,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    let store = wire_request(
        Operation::StoreConsumerOffset,
        ROOT_CLIENT,
        ROOT_SESSION,
        1,
        &store,
    )
    .into_generic();
    let key = progress_key(&shard, &store).expect("store must take a consumer progress lane");
    assert_eq!(key.0, namespace.inner());
    let held = drain.admit_progress(ProgressKeys::One(key));
    let poll = PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER_ID)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        strategy: WirePollingStrategy::next(),
        count: 1,
        auto_commit: false,
    }
    .to_bytes();
    let offset = GetConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER_ID)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
    }
    .to_bytes();
    let mut reads = ClientRequestQueue::default();
    for (request, code, body) in [
        (NEXT_REQUEST, POLL_MESSAGES_CODE, poll),
        (OFFSET_REQUEST, GET_CONSUMER_OFFSET_CODE, offset),
    ] {
        let mut message = wire_request(
            Operation::NonReplicated,
            ROOT_CLIENT,
            ROOT_SESSION,
            request,
            &body,
        );
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .reserved[..4]
            .copy_from_slice(&code.to_le_bytes());
        reads.push_back(QueuedClientRequest::new(
            ClientOrigin::capture(&bus, ROOT_TRANSPORT),
            message.into_generic(),
        ));
    }
    let queues = Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, reads)])));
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
    settle().await;
    assert_eq!(
        queues
            .borrow()
            .get(&ROOT_TRANSPORT)
            .map_or(0, |queue| queue.requests.len()),
        2,
        "Next without auto-commit and GetConsumerOffset must both stay queued"
    );
    assert!(bus.client_replies.borrow().is_empty());

    drop(held);
    running.await;
    await_replies(&bus, 2).await;
    let replies = bus.client_replies.borrow();
    assert_eq!(
        replies
            .iter()
            .map(|(_, reply)| reply_request(reply))
            .collect::<Vec<_>>(),
        [NEXT_REQUEST, OFFSET_REQUEST]
    );
}

/// A consumer-offset store of `consumer` by the root session for
/// partition 0 of the first topic, which needs metadata op
/// `minimum_metadata_op`.
fn root_offset_store(
    request: u64,
    consumer: WireConsumer,
    minimum_metadata_op: u64,
) -> Message<GenericHeader> {
    root_offset_store_in(
        WireIdentifier::numeric(0),
        request,
        consumer,
        minimum_metadata_op,
    )
}

/// [`root_offset_store`] that names the first stream as `stream_id`.
fn root_offset_store_in(
    stream_id: WireIdentifier,
    request: u64,
    consumer: WireConsumer,
    minimum_metadata_op: u64,
) -> Message<GenericHeader> {
    let body = StoreConsumerOffsetRequest {
        consumer,
        stream_id,
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        offset: 7,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    let mut store = wire_request(
        Operation::StoreConsumerOffset,
        ROOT_CLIENT,
        ROOT_SESSION,
        request,
        &body,
    );
    bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut store.as_mut_slice()[..size_of::<RequestHeader>()],
    )
    .minimum_metadata_op = minimum_metadata_op;
    store.into_generic()
}

/// A `GetConsumerOffset` of `consumer` by the root session for partition 0
/// of the first topic, which is the partition at `namespace`.
fn root_offset_read(
    shard: &TestShard,
    namespace: IggyNamespace,
    request: u64,
    consumer: WireConsumer,
) -> Message<GenericHeader> {
    let body = GetConsumerOffsetRequest {
        consumer,
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
    }
    .to_bytes();
    let mut read = wire_request(
        Operation::NonReplicated,
        ROOT_CLIENT,
        ROOT_SESSION,
        request,
        &body,
    );
    let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
    );
    header.reserved[..4].copy_from_slice(&GET_CONSUMER_OFFSET_CODE.to_le_bytes());
    header.partition_incarnation = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    read.into_generic()
}

/// A shard whose partition owner is `owner_inbox`, with the root session
/// bound on the returned host. No partition exists yet.
async fn root_host_with_owner() -> (
    SpyBus,
    Rc<TestShard>,
    ServerHost<SpyBus, PrepareJournal, IggySnapshot>,
    Receiver<ShardFrame>,
) {
    let bus = SpyBus::default();
    let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    commit_root_session(&shard);
    let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
    let host = ServerHost::new(&bus, &shard_handle, Arc::new(ServerConfig::default()));
    bind_root_session(&shard, host.sessions()).await;
    (bus, shard, host, owner_inbox)
}

/// The drain takes a store without its lane while this node has not
/// applied the partition. The store then waits for the frontier, resolves
/// and reaches the owner. A read of the offset behind it ran beside it
/// and could answer the offset from before the store.
#[compio::test]
async fn given_a_store_that_resolves_after_its_frontier_wait_when_an_offset_read_follows_should_hold_the_read_until_the_store_ends()
 {
    const STORE_REQUEST: u64 = 1;
    const OFFSET_REQUEST: u64 = 2;
    let (bus, shard, host, owner_inbox) = root_host_with_owner().await;
    let frontier = shard.plane.metadata().applied_frontier();
    let created_frontier = frontier.get() + 1;

    host.on_client_request(
        ROOT_TRANSPORT,
        root_offset_store(STORE_REQUEST, plain_consumer(), created_frontier),
    );
    settle().await;
    assert!(
        owner_inbox.try_recv().is_err(),
        "the store waits for the metadata of its partition"
    );
    assert!(bus.client_replies.borrow().is_empty());

    let namespace = create_one_partition(&shard);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    frontier.advance(created_frontier);
    settle().await;
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { reply: store, .. }) = owner_inbox
        .try_recv()
        .expect("the store must reach its partition owner")
    else {
        panic!("the owner must receive the store");
    };

    host.on_client_request(
        ROOT_TRANSPORT,
        root_offset_read(&shard, namespace, OFFSET_REQUEST, plain_consumer()),
    );
    settle().await;
    assert!(
        owner_inbox.try_recv().is_err(),
        "the read must wait for the store of its offset"
    );
    assert!(bus.client_replies.borrow().is_empty());

    drop(store);
    await_replies(&bus, 1).await;
    settle().await;
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply: read, .. }) = owner_inbox
        .try_recv()
        .expect("the read must run once the store ended")
    else {
        panic!("the owner must receive the offset read");
    };
    drop(read);
    await_replies(&bus, 2).await;
    assert_eq!(
        bus.client_replies
            .borrow()
            .iter()
            .map(|(_, reply)| reply_request(reply))
            .collect::<Vec<_>>(),
        [STORE_REQUEST, OFFSET_REQUEST]
    );
}

/// The drain picks the lane of a store from the metadata of this node. A
/// group created again under its name during the frontier wait of the
/// store gets a new id, and the store writes the offset of that id. The
/// store kept the lane of the old id, so a read of the new one ran beside
/// it.
#[compio::test]
async fn given_a_group_created_again_during_the_frontier_wait_of_a_store_when_its_offset_is_read_should_hold_the_read_until_the_store_ends()
 {
    const STORE_REQUEST: u64 = 1;
    const OFFSET_REQUEST: u64 = 2;
    const POLL_ROUNDS: usize = 50;
    let (bus, shard, host, owner_inbox) = root_host_with_owner().await;
    let namespace = create_one_partition(&shard);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    create_consumer_group(&shard);
    let group = || WireConsumer::external_group(WireIdentifier::named("group").unwrap());
    let frontier = shard.plane.metadata().applied_frontier();
    let recreated_frontier = frontier.get() + 1;
    let store = || root_offset_store(STORE_REQUEST, group(), recreated_frontier);
    let old_key = progress_key(&shard, &store()).expect("the store resolves its group");
    let config = Arc::new(ServerConfig::default());
    let drain = Rc::new(ClientDrain::new(&config));
    let mut queue = ClientRequestQueue::default();
    queue.push_back(QueuedClientRequest::new(
        ClientOrigin::capture(&bus, ROOT_TRANSPORT),
        store(),
    ));
    let queues = Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, queue)])));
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
    assert!(
        drain.progress.borrow().contains(&old_key),
        "the drain gives the store the lane of the group it knows"
    );

    recreate_consumer_group(&shard);
    let new_key = progress_key(&shard, &store()).expect("the group exists again");
    assert_ne!(new_key, old_key, "the group created again has a new id");
    frontier.advance(recreated_frontier);
    let mut submitted = None;
    for _ in 0..POLL_ROUNDS {
        assert!(futures::poll!(running.as_mut()).is_pending());
        if let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { reply, .. })) =
            owner_inbox.try_recv()
        {
            submitted = Some(reply);
            break;
        }
        settle().await;
    }
    let store_reply = submitted.expect("the store must reach its partition owner");
    {
        let held = drain.progress.borrow();
        assert!(
            held.contains(&new_key),
            "the store holds the lane of the offset it writes"
        );
        assert!(
            !held.contains(&old_key),
            "the lane of the old group is free"
        );
    }

    queues
        .borrow_mut()
        .entry(ROOT_TRANSPORT)
        .or_default()
        .push_back(QueuedClientRequest::new(
            ClientOrigin::capture(&bus, ROOT_TRANSPORT),
            root_offset_read(&shard, namespace, OFFSET_REQUEST, group()),
        ));
    drain.wake();
    for _ in 0..POLL_ROUNDS {
        assert!(futures::poll!(running.as_mut()).is_pending());
        settle().await;
    }
    assert!(
        owner_inbox.try_recv().is_err(),
        "the read must wait for the store of its offset"
    );

    drop(store_reply);
    let mut finished = false;
    let mut read = None;
    for _ in 0..POLL_ROUNDS {
        if !finished {
            finished = futures::poll!(running.as_mut()).is_ready();
        }
        if let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. })) =
            owner_inbox.try_recv()
        {
            read = Some(reply);
            break;
        }
        settle().await;
    }
    assert!(read.is_some(), "the read must run once the store ended");
}

/// Nothing orders a store that resolves late against a request that took
/// its lane meanwhile. The store is refused before the owner sees it, and
/// its end must not free the lane of the other request.
#[compio::test]
async fn given_a_store_that_resolves_behind_a_request_of_its_lane_when_its_frontier_wait_ends_should_refuse_it_and_keep_the_lane()
 {
    const STORE_REQUEST: u64 = 1;
    const POLL_ROUNDS: usize = 50;
    let (bus, shard, host, owner_inbox) = root_host_with_owner().await;
    let frontier = shard.plane.metadata().applied_frontier();
    let created_frontier = frontier.get() + 1;
    let config = Arc::new(ServerConfig::default());
    let drain = Rc::new(ClientDrain::new(&config));
    let mut queue = ClientRequestQueue::default();
    queue.push_back(QueuedClientRequest::new(
        ClientOrigin::capture(&bus, ROOT_TRANSPORT),
        root_offset_store(STORE_REQUEST, plain_consumer(), created_frontier),
    ));
    let queues = Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, queue)])));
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
    assert!(bus.client_replies.borrow().is_empty());

    let namespace = create_one_partition(&shard);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    let key = progress_key(
        &shard,
        &root_offset_store(STORE_REQUEST, plain_consumer(), created_frontier),
    )
    .expect("the store resolves once its partition exists");
    let held = drain.admit_progress(ProgressKeys::One(key));
    frontier.advance(created_frontier);
    for _ in 0..POLL_ROUNDS {
        assert!(futures::poll!(running.as_mut()).is_pending());
        if !bus.client_replies.borrow().is_empty() {
            break;
        }
        settle().await;
    }

    assert_eq!(
        bus.client_replies
            .borrow()
            .iter()
            .map(|(_, reply)| reply_status(reply))
            .collect::<Vec<_>>(),
        [IggyError::TransientNotAccepted.as_code()]
    );
    assert!(
        owner_inbox.try_recv().is_err(),
        "a store that nothing orders must not reach the owner"
    );
    assert!(
        drain.progress.borrow().contains(&key),
        "the refused store must leave the lane to its holder"
    );
    drop(held);
    assert!(!drain.progress.borrow().contains(&key));
}

/// The drain passes a read that waits for its lane, and takes a store
/// behind it that names the stream by a name this node has not applied
/// yet. The holder of the lane can end during the frontier wait of the
/// store. The store then took the free lane and reached the owner before
/// the older read.
#[compio::test]
async fn given_a_store_that_resolves_to_the_lane_of_an_older_queued_read_when_its_frontier_wait_ends_should_refuse_it()
 {
    const READ_REQUEST: u64 = 1;
    const STORE_REQUEST: u64 = 2;
    const POLL_ROUNDS: usize = 50;
    const NEW_NAME: &str = "renamed";
    let (bus, shard, host, owner_inbox) = root_host_with_owner().await;
    let namespace = create_one_partition(&shard);
    shard
        .shards_table()
        .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
    let frontier = shard.plane.metadata().applied_frontier();
    let renamed_frontier = frontier.get() + 1;
    let config = Arc::new(ServerConfig::default());
    let drain = Rc::new(ClientDrain::new(&config));
    let read = root_offset_read(&shard, namespace, READ_REQUEST, plain_consumer());
    let key = progress_key(&shard, &read).expect("the read resolves its partition");
    let holder = drain.admit_progress(ProgressKeys::One(key));
    let queues = root_queue(
        &bus,
        [
            read,
            root_offset_store_in(
                WireIdentifier::named(NEW_NAME).unwrap(),
                STORE_REQUEST,
                plain_consumer(),
                renamed_frontier,
            ),
        ],
    );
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
    assert_eq!(
        queued_requests(&queues),
        [READ_REQUEST],
        "the drain passes the read and takes the store, which has no lane yet"
    );
    assert!(bus.client_replies.borrow().is_empty());

    let renamed = shard
        .plane
        .metadata()
        .mux_stm
        .update(prepare_message(
            Operation::UpdateStreamResolved,
            0,
            4,
            &UpdateStreamResolvedRequest {
                stream_id: WireIdentifier::numeric(0),
                name: Some(WireName::new(NEW_NAME).unwrap()),
                explicit_options: WireOptions::empty(),
                derived_options: WireOptions::empty(),
            }
            .to_bytes(),
        ))
        .unwrap();
    assert_eq!(renamed.code, 0);
    drop(holder);
    frontier.advance(renamed_frontier);
    for _ in 0..POLL_ROUNDS {
        assert!(futures::poll!(running.as_mut()).is_pending());
        if !bus.client_replies.borrow().is_empty() {
            break;
        }
        settle().await;
    }

    assert_eq!(
        bus.client_replies
            .borrow()
            .iter()
            .map(|(_, reply)| (reply_request(reply), reply_status(reply)))
            .collect::<Vec<_>>(),
        [(STORE_REQUEST, IggyError::TransientNotAccepted.as_code())],
        "a store that would pass the older read of its offset must be refused"
    );
    let mut reached_owner = None;
    for _ in 0..POLL_ROUNDS {
        assert!(futures::poll!(running.as_mut()).is_pending());
        reached_owner = owner_inbox.try_recv().ok();
        if reached_owner.is_some() {
            break;
        }
        settle().await;
    }
    assert!(
        matches!(
            reached_owner,
            Some(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { .. }))
        ),
        "the read must reach the owner, and the store must not"
    );
}

/// A drain ends when its connection has nothing queued and nothing in
/// flight, so a client that retries one request at a time gets a new
/// drain for each retry. The mark of a frontier wait in vain ended with
/// its drain, and each retry waited one more budget.
#[compio::test]
async fn given_a_frontier_wait_in_vain_when_the_connection_retries_on_a_new_drain_should_refuse_at_once_until_the_frontier_moves()
 {
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    commit_root_session(&shard);
    let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    bind_root_session(&shard, &sessions).await;
    let server_config = Arc::new(ServerConfig::default());
    let queues: ClientRequestQueues = Rc::default();
    let active: ActiveClientRequests = Rc::default();
    let frontier = shard.plane.metadata().applied_frontier();
    let budget = frontier.partition_request_budget();
    bus.instant_timers.set(true);
    let slept_before = bus.sleeps.borrow().len();
    let frontier_waits = || bus.sleeps.borrow()[slept_before..].to_vec();
    let send_ahead_of_the_frontier = |request| {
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
            root_offset_store(request, plain_consumer(), frontier.get() + 1),
        );
    };

    send_ahead_of_the_frontier(1);
    await_replies(&bus, 1).await;
    settle().await;
    assert!(
        active.borrow().is_empty(),
        "the drain ends with its only request"
    );
    assert_eq!(frontier_waits(), [budget]);

    send_ahead_of_the_frontier(2);
    await_replies(&bus, 2).await;
    settle().await;
    assert!(active.borrow().is_empty());
    assert_eq!(
        frontier_waits(),
        [budget],
        "the retry on a new drain waits for nothing"
    );

    frontier.advance(frontier.get() + 1);
    send_ahead_of_the_frontier(3);
    await_replies(&bus, 3).await;
    assert_eq!(
        frontier_waits(),
        [budget, budget],
        "the connection waits again for a frontier that moved"
    );
    assert_eq!(
        bus.client_replies
            .borrow()
            .iter()
            .map(|(_, reply)| reply_status(reply))
            .collect::<Vec<_>>(),
        [IggyError::TransientNotAccepted.as_code(); 3]
    );
}

/// A fetch of `targets` of the first topic by the root session, sent as
/// `request`.
fn root_fetch(
    request: u64,
    auto_commit: bool,
    targets: &[(u32, WirePollingStrategy)],
) -> Message<GenericHeader> {
    let max_bytes = u32::try_from(MIN_DEFERRED_POLL_MAX_BYTES).unwrap();
    let fetch = FetchMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        wait_us: 0,
        request_timeout_us: MIN_DEFERRED_POLL_REPLY_MARGIN_US,
        min_count: 1,
        count: 1,
        max_bytes,
        auto_commit,
        targets: targets
            .iter()
            .map(|(partition_id, strategy)| FetchMessagesTarget {
                partition_id: *partition_id,
                strategy: strategy.clone(),
                max_bytes,
                incarnation: 0,
                owner_generation: 0,
            })
            .collect(),
    }
    .to_bytes();
    let mut message = wire_request(
        Operation::NonReplicated,
        ROOT_CLIENT,
        ROOT_SESSION,
        request,
        &fetch,
    );
    bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
    )
    .reserved[..4]
        .copy_from_slice(&FETCH_MESSAGES_CODE.to_le_bytes());
    message.into_generic()
}

/// The queue of the root transport, holding `messages` in order.
fn root_queue<const N: usize>(
    bus: &SpyBus,
    messages: [Message<GenericHeader>; N],
) -> ClientRequestQueues {
    let queue = messages
        .into_iter()
        .map(|message| {
            QueuedClientRequest::new(ClientOrigin::capture(bus, ROOT_TRANSPORT), message)
        })
        .collect();
    Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, queue)])))
}

/// The request ids that wait in the queue of the root transport.
fn queued_requests(queues: &ClientRequestQueues) -> Vec<u64> {
    queues
        .borrow()
        .get(&ROOT_TRANSPORT)
        .map_or_else(Vec::new, |queue| {
            queue
                .requests
                .iter()
                .filter_map(|queued| {
                    queued
                        .message
                        .try_as_typed::<RequestHeader>()
                        .ok()
                        .map(|request| request.header().request)
                })
                .collect()
        })
}

/// A fetch that commits, or that starts at a stored offset, takes the lane
/// that a poll of each of its partitions takes. A fetch of offsets without
/// a commit takes none.
#[compio::test]
async fn given_a_fetch_when_resolving_progress_should_take_the_lane_of_each_partition_it_can_commit()
 {
    let (_bus, shard, _host) = root_host(ServerConfig::default());
    create_partitions_in(&shard.plane.metadata().mux_stm, FETCH_PARTITIONS);
    let offset = || WirePollingStrategy::offset(0);
    let next = WirePollingStrategy::next;
    let partitions = [2, 0, 1];
    let poll_lanes = ProgressKeys::Many(
        partitions
            .iter()
            .map(|&partition_id| {
                let poll = PollMessagesRequest {
                    consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partition_id: Some(partition_id),
                    strategy: next(),
                    count: 1,
                    auto_commit: false,
                }
                .to_bytes();
                let mut message = wire_request(
                    Operation::NonReplicated,
                    ROOT_CLIENT,
                    ROOT_SESSION,
                    1,
                    &poll,
                );
                bytemuck::checked::from_bytes_mut::<RequestHeader>(
                    &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
                )
                .reserved[..4]
                    .copy_from_slice(&POLL_MESSAGES_CODE.to_le_bytes());
                progress_key(&shard, &message.into_generic())
                    .expect("a poll of the next offset takes its lane")
            })
            .collect(),
    );
    for (strategies, auto_commit, takes_lanes) in [
        ([offset(), next(), offset()], false, true),
        ([offset(), offset(), offset()], true, true),
        ([offset(), offset(), offset()], false, false),
    ] {
        let targets: Vec<_> = partitions.into_iter().zip(strategies).collect();
        assert_eq!(
            progress_keys(&shard, &root_fetch(1, auto_commit, &targets)),
            takes_lanes.then(|| poll_lanes.clone()),
            "{targets:?} with auto-commit {auto_commit}"
        );
    }
    for (strategy, auto_commit, takes_lane) in [
        (next(), false, true),
        (offset(), true, true),
        (offset(), false, false),
        (WirePollingStrategy::chain_after(3), false, false),
    ] {
        assert_eq!(
            progress_keys(&shard, &root_fetch(1, auto_commit, &[(2, strategy)])),
            takes_lane.then(|| ProgressKeys::One(poll_lanes.as_slice()[0]))
        );
    }
    assert_eq!(
        progress_keys(
            &shard,
            &root_fetch(1, true, &[(0, offset()), (u32::MAX, offset())])
        ),
        None,
        "a partition id that no namespace can hold takes no lane"
    );
}

/// The fetch is first in the queue, so only the lane can let the store
/// behind it go first.
#[compio::test]
async fn given_a_held_store_when_a_committing_fetch_queues_should_wait_while_other_partitions_pass()
{
    const FETCH_REQUEST: u64 = 2;
    const OTHER_STORE_REQUEST: u64 = 3;
    let offset = || WirePollingStrategy::offset(0);
    for store_held in [true, false] {
        let (bus, shard, host) = root_host(ServerConfig::default());
        create_partitions_in(&shard.plane.metadata().mux_stm, FETCH_PARTITIONS);
        bind_root_session(&shard, host.sessions()).await;
        let config = Arc::new(ServerConfig::default());
        let drain = Rc::new(ClientDrain::new(&config));
        let held = store_held.then(|| {
            drain.admit_progress(
                progress_keys(&shard, &root_store(1, 1))
                    .expect("a store takes a consumer progress lane"),
            )
        });
        let queues = root_queue(
            &bus,
            [
                root_fetch(FETCH_REQUEST, true, &[(0, offset()), (1, offset())]),
                root_store(OTHER_STORE_REQUEST, 2),
            ],
        );
        let running = drain_client_requests(
            Rc::clone(&shard),
            Rc::clone(host.sessions()),
            config,
            Rc::clone(&queues),
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(running);
        let _ = futures::poll!(running.as_mut());
        let queued = queued_requests(&queues);
        if store_held {
            assert_eq!(
                queued,
                [FETCH_REQUEST],
                "a store of one of its partitions holds the fetch, and a store of \
                 another partition passes it"
            );
        } else {
            assert!(
                !queued.contains(&FETCH_REQUEST),
                "a fetch with free lanes goes first"
            );
        }
        drop(held);
    }
}

#[compio::test]
async fn given_a_running_fetch_when_stores_queue_should_hold_only_the_stores_of_its_partitions() {
    const HELD_STORE_REQUEST: u64 = 2;
    const OTHER_STORE_REQUEST: u64 = 3;
    let offset = || WirePollingStrategy::offset(0);
    let (bus, shard, host) = root_host(ServerConfig::default());
    create_partitions_in(&shard.plane.metadata().mux_stm, FETCH_PARTITIONS);
    bind_root_session(&shard, host.sessions()).await;
    let config = Arc::new(ServerConfig::default());
    let drain = Rc::new(ClientDrain::new(&config));
    let lanes = progress_keys(
        &shard,
        &root_fetch(1, true, &[(0, offset()), (1, offset())]),
    )
    .expect("an auto-committing fetch takes the lanes of its partitions");
    let taken = lanes.as_slice().to_vec();
    let fetch = drain.admit_progress(lanes);
    let queues = root_queue(
        &bus,
        [
            root_store(HELD_STORE_REQUEST, 1),
            root_store(OTHER_STORE_REQUEST, 2),
        ],
    );
    let running = drain_client_requests(
        Rc::clone(&shard),
        Rc::clone(host.sessions()),
        config,
        Rc::clone(&queues),
        &drain,
        ROOT_TRANSPORT,
    );
    futures::pin_mut!(running);
    let _ = futures::poll!(running.as_mut());
    assert_eq!(queued_requests(&queues), [HELD_STORE_REQUEST]);

    drop(fetch);
    assert!(
        taken
            .iter()
            .all(|lane| !drain.progress.borrow().contains(lane)),
        "the end of the fetch frees every lane that it took"
    );
}

/// The plain consumer whose offsets the lane tests store and read.
const fn plain_consumer() -> WireConsumer {
    WireConsumer::consumer(WireIdentifier::numeric(1))
}
