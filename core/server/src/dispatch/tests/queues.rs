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
use crate::dispatch::test_support::journaled_shard;
use iggy_binary_protocol::requests::personal_access_tokens::DeletePersonalAccessTokenRequest as WireDeletePersonalAccessTokenRequest;

/// A non-replicated frame counts under the code in its header, a
/// replicated one under its operation, a login or a logout under its
/// command, and a frame that declares no command as unknown. A cancel
/// counts too, although the queue answers it before admission.
#[compio::test]
async fn given_client_frames_when_enqueued_should_count_each_under_its_command() {
    const UNKNOWN_COMMAND: &str = "unknown";
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    commit_root_session(&shard);
    let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    bind_root_session(&shard, &sessions).await;
    let server_config = Arc::new(ServerConfig::default());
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
    let mut undeclared = root_read(PING_CODE, 5).into_generic();
    undeclared.as_mut_slice()[offset_of!(RequestHeader, operation)] = UNDECLARED_OPERATION;

    enqueue(root_read(PING_CODE, 1).into_generic());
    enqueue(root_read(PING_CODE, 2).into_generic());
    enqueue(root_read(CANCEL_DEFERRED_REQUEST_CODE, 3).into_generic());
    enqueue(root_store(4, 0));
    enqueue(undeclared);
    enqueue(wire_request(Operation::Register, ROOT_CLIENT, 0, 0, &[]).into_generic());
    enqueue(wire_request(Operation::Logout, ROOT_CLIENT, ROOT_SESSION, 6, &[]).into_generic());
    settle().await;

    let mut registry = Registry::default();
    shard.metrics().register(&mut registry);
    let mut scrape = String::new();
    encode(&mut scrape, &registry).expect("the scrape encodes");
    let command = |code| lookup_command(code).expect("a declared command").name;
    for (command, count) in [
        (command(PING_CODE), 2),
        (command(CANCEL_DEFERRED_REQUEST_CODE), 1),
        (command(STORE_CONSUMER_OFFSET_CODE), 1),
        (command(LOGIN_REGISTER_CODE), 1),
        (command(LOGOUT_USER_CODE), 1),
        (UNKNOWN_COMMAND, 1),
    ] {
        let series = format!("client_requests_total{{command=\"{command}\"}} {count}");
        assert!(
            scrape.lines().any(|line| line == series),
            "{series} is not in the scrape:\n{scrape}"
        );
    }
}

#[compio::test]
async fn given_queued_progress_when_metadata_changes_should_resolve_once_per_frontier() {
    const CREATED_FRONTIER: u64 = ROOT_SESSION + 1;
    let (_, shard, _) = root_host(ServerConfig::default());
    let body = StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::named("stream").unwrap(),
        topic_id: WireIdentifier::named("topic").unwrap(),
        partition_id: Some(0),
        offset: 1,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    let mut queued = QueuedClientRequest::new(
        ClientOrigin::capture(&shard.bus, ROOT_TRANSPORT),
        wire_request(
            Operation::StoreConsumerOffset,
            ROOT_CLIENT,
            ROOT_SESSION,
            1,
            &body,
        )
        .into_generic(),
    );
    assert!(
        queued.progress.is_none(),
        "enqueue must not resolve ahead of a metadata barrier"
    );
    let resolutions = Cell::new(0);
    let resolve = |message: &Message<GenericHeader>| {
        resolutions.set(resolutions.get() + 1);
        progress_keys(&shard, message)
    };
    for _ in 0..3 {
        assert_eq!(queued.progress_keys(ROOT_SESSION, resolve), None);
    }
    assert_eq!(
        resolutions.get(),
        1,
        "wakes must reuse a resolved missing key too"
    );
    let namespace = create_one_partition(&shard);
    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(CREATED_FRONTIER);
    for _ in 0..3 {
        assert_eq!(
            queued.progress_keys(shard.plane.metadata().applied_frontier().get(), resolve),
            Some(&ProgressKeys::One((
                namespace.inner(),
                iggy_binary_protocol::KIND_CONSUMER,
                1
            )))
        );
    }
    assert_eq!(
        resolutions.get(),
        2,
        "new metadata must invalidate the cached namespace"
    );
}

#[compio::test]
async fn given_pending_metadata_when_read_and_ping_queue_should_answer_ping_then_wake_read() {
    const READ_REQUEST: u64 = 1;
    const PING_REQUEST: u64 = 2;
    let config = Arc::new(ServerConfig::default());
    let (bus, shard, host) = root_host((*config).clone());
    bind_root_session(&shard, host.sessions()).await;
    let drain = Rc::new(ClientDrain::new(&config));
    let metadata = drain.admit(Admission::MetadataLane).await;
    let queues = Rc::new(RefCell::new(AHashMap::from_iter([(
        ROOT_TRANSPORT,
        ClientRequestQueue::from_iter(
            [
                held_get_me(READ_REQUEST, 0),
                root_read(PING_CODE, PING_REQUEST).into_generic(),
            ]
            .map(|message| {
                QueuedClientRequest::new(ClientOrigin::capture(&bus, ROOT_TRANSPORT), message)
            }),
        ),
    )])));
    let draining = drain_client_requests(
        shard,
        Rc::clone(host.sessions()),
        config,
        queues,
        &drain,
        ROOT_TRANSPORT,
    );
    futures::pin_mut!(draining);
    assert!(futures::poll!(draining.as_mut()).is_pending());
    {
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "the dependent read must remain queued");
        assert_eq!(reply_request(&replies[0].1), PING_REQUEST);
    }
    drop(metadata);
    draining.await;
    let replies = bus.client_replies.borrow();
    assert_eq!(
        replies.len(),
        2,
        "release must wake the read without another frame"
    );
    assert_eq!(reply_request(&replies[1].1), READ_REQUEST);
}

#[test]
fn given_queued_progress_conflict_when_session_barrier_follows_should_only_let_ping_pass() {
    const BLOCKED: u64 = 1;
    const BARRIER: u64 = 2;
    const READ: u64 = 3;
    const PING: u64 = 4;
    for operation in [
        Operation::Logout,
        Operation::DeleteTopic,
        Operation::NonReplicated,
    ] {
        let barrier = if operation == Operation::NonReplicated {
            root_read(BIND_SESSION_CODE, BARRIER).into_generic()
        } else {
            wire_request(operation, ROOT_CLIENT, ROOT_SESSION, BARRIER, &[]).into_generic()
        };
        let queues = Rc::new(RefCell::new(AHashMap::from_iter([(
            ROOT_TRANSPORT,
            ClientRequestQueue::from_iter(
                [
                    wire_request(
                        Operation::StoreConsumerOffset,
                        ROOT_CLIENT,
                        ROOT_SESSION,
                        BLOCKED,
                        &[],
                    )
                    .into_generic(),
                    barrier,
                    held_get_me(READ, 0),
                    root_read(PING_CODE, PING).into_generic(),
                ]
                .map(|message| {
                    QueuedClientRequest::new(
                        ClientOrigin::capture(&SpyBus::default(), ROOT_TRANSPORT),
                        message,
                    )
                }),
            ),
        )])));
        let ready = |queued: &mut QueuedClientRequest| {
            queued
                .message
                .try_as_typed::<RequestHeader>()
                .unwrap()
                .header()
                .request
                != BLOCKED
        };
        let (_, ping) = pop_next_client_request(&queues, ROOT_TRANSPORT, ready).unwrap();
        assert!(is_ping(&ping.message));
        assert!(pop_next_client_request(&queues, ROOT_TRANSPORT, ready).is_none());
        for expected in [BLOCKED, BARRIER, READ] {
            let (_, message) = pop_next_client_request(&queues, ROOT_TRANSPORT, |_| true).unwrap();
            assert_eq!(
                message
                    .message
                    .try_as_typed::<RequestHeader>()
                    .unwrap()
                    .header()
                    .request,
                expected
            );
        }
    }
}

#[compio::test]
async fn given_a_full_in_flight_cap_when_another_frame_arrives_should_serve_it_after_a_slot_frees()
{
    const CAPACITY: usize = 2;
    const HELD_READS: u64 = CAPACITY as u64 + 1;
    const PING_REQUEST: u64 = HELD_READS + 1;
    let mut server_config = ServerConfig::default();
    server_config.message_bus.client_queue_capacity = CAPACITY;
    let (bus, shard, host) = root_host(server_config);
    bind_root_session(&shard, host.sessions()).await;

    for request in 1..=HELD_READS {
        host.on_client_request(ROOT_TRANSPORT, held_get_me(request, UNAPPLIED_OP));
    }
    host.on_client_request(
        ROOT_TRANSPORT,
        root_read(PING_CODE, PING_REQUEST).into_generic(),
    );
    settle().await;
    assert!(
        bus.client_replies.borrow().is_empty(),
        "the read past the cap and the ping behind it must wait"
    );

    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(UNAPPLIED_OP);
    await_replies(&bus, 4).await;
    let replies = bus.client_replies.borrow();
    let mut requests: Vec<u64> = replies
        .iter()
        .map(|(_, frame)| reply_request(frame))
        .collect();
    requests.sort_unstable();
    assert_eq!(requests, [1, 2, HELD_READS, PING_REQUEST]);
    assert!(replies.iter().all(|(_, frame)| reply_status(frame) == 0));
}

/// The bus hook of a lost connection drops its queue but not its drain.
/// The drain admits the frame it holds, then goes after its last request
/// task ends.
#[compio::test]
async fn given_a_lost_connection_when_requests_are_in_flight_should_remove_the_drain_after_they_end()
 {
    const LATER_OP: u64 = UNAPPLIED_OP + 1;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    commit_root_session(&shard);
    let shard_handle = unset_shard_handle();
    *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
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

    // The first read takes the only place under the cap, the second waits
    // for it on the drain, and the ping waits in the queue.
    enqueue(held_get_me(1, UNAPPLIED_OP));
    enqueue(held_get_me(2, LATER_OP));
    enqueue(root_read(PING_CODE, 3).into_generic());
    settle().await;
    assert!(queues.borrow().contains_key(&ROOT_TRANSPORT));

    // What the `ServerHost` hook does when the bus loses the connection.
    queues.borrow_mut().remove(&ROOT_TRANSPORT);
    sessions.borrow_mut().remove_connection(ROOT_TRANSPORT);
    let frontier = shard.plane.metadata().applied_frontier();
    frontier.advance(UNAPPLIED_OP);
    await_replies(&bus, 1).await;
    settle().await;
    assert!(
        active.borrow().contains_key(&ROOT_TRANSPORT),
        "the drain must stay while its second read runs"
    );

    frontier.advance(LATER_OP);
    for _ in 0..500 {
        if active.borrow().is_empty() {
            break;
        }
        run_spawned_tasks().await;
    }
    assert!(
        active.borrow().is_empty(),
        "the drain must go after its last request task"
    );
    let replies = bus.client_replies.borrow();
    let mut requests: Vec<u64> = replies
        .iter()
        .map(|(_, frame)| reply_request(frame))
        .collect();
    requests.sort_unstable();
    assert_eq!(
        requests,
        [1, 2],
        "both reads run, and the dropped ping does not"
    );
}

/// Frames that would take a connection's queue past its byte budget get
/// the retryable deny at once, like frames past the frame cap. The frames
/// already queued are still served in order.
#[compio::test]
async fn given_a_queue_at_its_byte_budget_when_another_frame_arrives_should_deny_it_retryable() {
    const OVER_BUDGET: u64 = 5;
    let ping_bytes = root_read(PING_CODE, OVER_BUDGET).as_slice().len() as u64;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    commit_root_session(&shard);
    let shard_handle = unset_shard_handle();
    *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    bind_root_session(&shard, &sessions).await;
    let mut server_config = ServerConfig::default();
    server_config.message_bus.client_queue_capacity = 1;
    server_config.message_bus.client_request_queue_bytes_max = IggyByteSize::from(2 * ping_bytes);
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

    // The first read takes the only place under the cap and the second
    // holds the drain, so the pings behind them stay queued.
    enqueue(held_get_me(1, UNAPPLIED_OP));
    enqueue(held_get_me(2, UNAPPLIED_OP));
    settle().await;
    for request in 3..=OVER_BUDGET {
        enqueue(root_read(PING_CODE, request).into_generic());
    }
    await_replies(&bus, 1).await;
    {
        let replies = bus.client_replies.borrow();
        assert_eq!(
            replies.len(),
            1,
            "only the frame past the budget is answered"
        );
        assert_eq!(reply_request(&replies[0].1), OVER_BUDGET);
        assert_eq!(
            reply_status(&replies[0].1),
            IggyError::TransientNotAccepted.as_code()
        );
    }

    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(UNAPPLIED_OP);
    await_replies(&bus, 5).await;
    let replies = bus.client_replies.borrow();
    let served: Vec<u64> = replies[1..]
        .iter()
        .filter(|(_, frame)| reply_status(frame) == 0)
        .map(|(_, frame)| reply_request(frame))
        .collect();
    assert_eq!(served, [1, 2, 3, 4]);
}

/// `BIND_SESSION` runs on the drain, so the replicated frame behind it is
/// served on the session it binds, not evicted for a missing session.
#[compio::test]
async fn given_a_bind_session_when_a_replicated_frame_follows_should_serve_it_bound() {
    const MISSING_STREAM: u32 = 404;
    let (bus, _shard, host) = root_host(ServerConfig::default());
    connect_root(host.sessions());
    let bind = BindSessionRequest {
        version_info: ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("test-sdk").unwrap(),
            sdk_version: WireName::new("1.0.0").unwrap(),
        },
        identity: SessionIdentity {
            client_id: ROOT_CLIENT,
            session: ROOT_SESSION,
            metadata_watermark: ROOT_SESSION,
        },
        bind_secret: BindSecret::new(Box::new(ROOT_SECRET)),
    }
    .to_bytes();
    let mut bind = wire_request(Operation::NonReplicated, ROOT_CLIENT, 0, 1, &bind);
    bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut bind.as_mut_slice()[..size_of::<RequestHeader>()],
    )
    .reserved[..4]
        .copy_from_slice(&BIND_SESSION_CODE.to_le_bytes());
    let store = StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::Numeric(1)),
        stream_id: WireIdentifier::Numeric(MISSING_STREAM),
        topic_id: WireIdentifier::Numeric(1),
        partition_id: Some(0),
        offset: 0,
        ack: AckLevel::Quorum,
    }
    .to_bytes();
    let store = wire_request(
        Operation::StoreConsumerOffset,
        ROOT_CLIENT,
        ROOT_SESSION,
        2,
        &store,
    );

    host.on_client_request(ROOT_TRANSPORT, bind.into_generic());
    host.on_client_request(ROOT_TRANSPORT, store.into_generic());
    await_replies(&bus, 2).await;

    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 2);
    assert_eq!(reply_status(&replies[0].1), 0, "the bind must succeed");
    assert_eq!(
        frame_command(&replies[1].1),
        Command::Reply as u8,
        "a frame after the bind must not be evicted"
    );
    assert_eq!(
        reply_status(&replies[1].1),
        IggyError::StreamIdNotFound(Identifier::numeric(MISSING_STREAM).unwrap()).as_code()
    );
}

/// The metadata lane admits one metadata write of a connection at a time,
/// and a read passes it under the cap.
#[compio::test]
async fn given_a_metadata_write_in_flight_when_another_admits_should_wait_until_the_first_drops() {
    let drain = Rc::new(ClientDrain::new(&ServerConfig::default()));
    let first = drain.admit(Admission::MetadataLane).await;
    let read = drain.admit(Admission::Cap);
    futures::pin_mut!(read);
    assert!(
        futures::poll!(read.as_mut()).is_ready(),
        "a read takes no lane"
    );
    let second = drain.admit(Admission::MetadataLane);
    futures::pin_mut!(second);
    assert!(futures::poll!(second.as_mut()).is_pending());
    drop(first);
    assert!(futures::poll!(second.as_mut()).is_ready());
}

/// A logout waits for the metadata lane while a write of its connection is
/// in flight, so it cannot overtake that write in the metadata client
/// table.
#[compio::test]
async fn given_a_metadata_write_in_flight_when_logout_arrives_should_wait_for_the_write() {
    let (bus, shard, host) = root_host(ServerConfig::default());
    bind_root_session(&shard, host.sessions()).await;
    let create = CreateStreamRequest {
        name: WireName::new("stream").unwrap(),
        options: WireOptions::empty(),
    }
    .to_bytes();

    // The test shard has no journal, so the write never commits.
    host.on_client_request(
        ROOT_TRANSPORT,
        wire_request(
            Operation::CreateStream,
            ROOT_CLIENT,
            ROOT_SESSION,
            1,
            &create,
        )
        .into_generic(),
    );
    host.on_client_request(
        ROOT_TRANSPORT,
        wire_request(Operation::Logout, ROOT_CLIENT, ROOT_SESSION, 2, &[]).into_generic(),
    );
    settle().await;

    assert!(
        bus.client_replies.borrow().is_empty(),
        "the logout must wait for the write"
    );
    assert_eq!(
        host.sessions().borrow().get_session(ROOT_TRANSPORT),
        Some((ROOT_CLIENT, ROOT_SESSION)),
        "the logout must not unbind the connection under the write"
    );
}

#[compio::test]
async fn given_legacy_dot_segment_pat_when_deleted_in_a_tcp_session_should_revoke_it() {
    for name in [".", ".."] {
        let directory = tempfile::tempdir().unwrap();
        let bus = SpyBus::default();
        let shard = Rc::new(journaled_shard(&bus, directory.path()).await);
        commit_root_session(&shard);
        let metadata = shard.plane.metadata();
        let consensus = metadata.consensus.as_ref().unwrap();
        consensus.restore_commit_state(ROOT_SESSION, ROOT_SESSION);
        consensus.sequencer().set_sequence(ROOT_SESSION);

        // Apply the old server's committed create without admitting a new one.
        let token = CreatePersonalAccessTokenRequest {
            user_id: DEFAULT_ROOT_USER_ID,
            name: WireName::new(name).unwrap(),
            expiry: 0,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        };
        let created = metadata
            .mux_stm
            .update(prepare_message(
                Operation::CreatePersonalAccessToken,
                0,
                0,
                &token.to_bytes(),
            ))
            .unwrap();
        assert_eq!(created.code, 0);

        let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
        let host = ServerHost::new(&bus, &shard_handle, Arc::new(ServerConfig::default()));
        bind_root_session(&shard, host.sessions()).await;
        let delete = WireDeletePersonalAccessTokenRequest { name: token.name };
        let request = wire_request(
            Operation::DeletePersonalAccessToken,
            ROOT_CLIENT,
            ROOT_SESSION,
            1,
            &delete.to_bytes(),
        );
        host.on_client_request(ROOT_TRANSPORT, request.into_generic());
        await_replies(&bus, 1).await;

        let replies = bus.client_replies.borrow();
        let body = &replies[0].1[size_of::<ReplyHeader>()..];
        assert_eq!(iggy_binary_protocol::result_code(body), Some(0));
        assert_eq!(
            metadata
                .mux_stm
                .users()
                .read(|users| users.pat_count_of(DEFAULT_ROOT_USER_ID)),
            0
        );
    }
}

/// A create that took the caller's last allowed token comes back as a
/// same-id replay when its reply is lost. A deny at the token cap proves
/// nothing about the create, so the client could never settle it. The
/// replay must reach the dedup cache and get the committed refusal.
#[compio::test]
async fn given_committed_pat_create_at_token_cap_when_replayed_should_prove_the_commit() {
    const REQUEST: u64 = 1;
    const TOKEN_CAP: u32 = 1;

    // Older servers accepted ".", so its replay must also reach the cache.
    for token_name in ["token", "."] {
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;
        let metadata = shard.plane.metadata();
        metadata.set_max_tokens_per_user(TOKEN_CAP);
        let token = CreatePersonalAccessTokenRequest {
            user_id: DEFAULT_ROOT_USER_ID,
            name: WireName::new(token_name).unwrap(),
            expiry: 0,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        };
        let prepare = prepare_message(
            Operation::CreatePersonalAccessToken,
            ROOT_CLIENT,
            REQUEST,
            &token.to_bytes(),
        )
        .transmute_header(|old, header: &mut PrepareHeader| {
            *header = old;
            header.op = UNAPPLIED_OP;
        });
        let created = metadata::apply_committed_prepare(
            &*metadata.mux_stm,
            &metadata.client_table,
            true,
            |_| {},
            prepare,
        )
        .reply;
        assert_eq!(iggy_binary_protocol::result_code(created.body()), Some(0));
        let create = |request, name| {
            let body = WireCreatePersonalAccessTokenRequest {
                name: WireName::new(name).unwrap(),
                expiry: 0,
            }
            .to_bytes();
            wire_request(
                Operation::CreatePersonalAccessToken,
                ROOT_CLIENT,
                ROOT_SESSION,
                request,
                &body,
            )
            .into_generic()
        };

        host.on_client_request(ROOT_TRANSPORT, create(REQUEST, token_name));
        await_replies(&bus, 1).await;
        host.on_client_request(ROOT_TRANSPORT, create(REQUEST + 1, "other"));
        await_replies(&bus, 2).await;

        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 2, "both creates must be answered");
        let (client, reply) = &replies[0];
        assert_eq!(*client, ROOT_TRANSPORT);
        assert_eq!(
            reply_status(reply),
            0,
            "a deny at the token cap cannot prove that the create committed"
        );
        let (header, body) = reply.split_at(size_of::<ReplyHeader>());
        let header = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header).unwrap();
        assert!(header.has_committed_result());
        assert_eq!(
            (header.op, header.commit, header.request),
            (UNAPPLIED_OP, UNAPPLIED_OP, REQUEST)
        );
        assert_eq!(
            iggy_binary_protocol::result_code(body),
            Some(IggyError::PersonalAccessTokenAlreadyExists(String::new(), 0).as_code())
        );
        let (header, body) = replies[1].1.split_at(size_of::<ReplyHeader>());
        let header = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header).unwrap();
        assert!(!header.has_committed_result());
        assert_eq!(
            iggy_binary_protocol::result_code(body),
            Some(IggyError::PersonalAccessTokensLimitReached(0, 0).as_code()),
            "a new create at the cap must be denied"
        );
    }
}

/// After a transient, the HTTP write path resends the PAT create it
/// minted, hash included. When the first copy committed, the resend must
/// get the cached success, so the handler returns the token it holds.
#[compio::test]
async fn given_committed_http_pat_create_when_resent_should_serve_the_held_token() {
    const REQUEST: u64 = 1;
    let (_bus, shard, _host) = root_host(ServerConfig::default());
    let body = WireCreatePersonalAccessTokenRequest {
        name: WireName::new("token").unwrap(),
        expiry: 0,
    }
    .to_bytes();
    let request = request_message(
        Operation::CreatePersonalAccessToken,
        ROOT_CLIENT,
        ROOT_SESSION,
        REQUEST,
        &body,
    );
    let (minted, raw_token) = crate::rewrite::http_chain(
        &shard,
        DEFAULT_ROOT_USER_ID,
        &configs::cluster::ClusterConfig::default(),
        request,
    )
    .unwrap();
    let raw_token = raw_token.expect("the HTTP rewrite mints the token");
    // The first copy commits, but its answer never reaches the handler.
    let metadata = shard.plane.metadata();
    let prepare = prepare_message(
        Operation::CreatePersonalAccessToken,
        ROOT_CLIENT,
        REQUEST,
        minted.body(),
    )
    .transmute_header(|old, header: &mut PrepareHeader| {
        *header = old;
        header.op = UNAPPLIED_OP;
    });
    let created = metadata::apply_committed_prepare(
        &*metadata.mux_stm,
        &metadata.client_table,
        true,
        |_| {},
        prepare,
    )
    .reply;
    assert_eq!(iggy_binary_protocol::result_code(created.body()), Some(0));

    let arrived_us = message_bus::MessageBus::monotonic_micros(&shard.bus);
    let resent = submit_client_request_on_owner(&shard, minted, arrived_us)
        .await
        .expect("the resend must be answered");
    let (header, result) = resent.as_slice().split_at(size_of::<ReplyHeader>());
    let header = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header).unwrap();
    assert!(header.has_committed_result());
    assert_eq!(
        iggy_binary_protocol::result_code(result),
        Some(0),
        "a resend of the committed frame must get its cached success"
    );
    assert_eq!(
        session_ops::verify_pat_credentials(&shard, &raw_token)
            .unwrap()
            .0,
        DEFAULT_ROOT_USER_ID,
        "the token the handler holds must log in"
    );
}

/// The two frames differ only in the operation byte. A declared one gets
/// the retryable deny, and an undeclared one gets `InvalidCommand`,
/// because no retry of that frame can succeed.
#[compio::test]
async fn overflowing_request_gets_transient_deny_unless_its_operation_is_undeclared() {
    const TRANSPORT: u128 = 99;
    assert!(
        !Operation::is_known_code(UNDECLARED_OPERATION),
        "test needs an operation byte this build does not declare"
    );
    for (operation, status) in [
        (
            Operation::NonReplicated as u8,
            IggyError::TransientNotAccepted.as_code(),
        ),
        (UNDECLARED_OPERATION, IggyError::InvalidCommand.as_code()),
    ] {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let shard_handle = unset_shard_handle();
        *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
        let mut frame = non_replicated_request(TRANSPORT, PING_CODE);
        frame.as_mut_slice()[offset_of!(RequestHeader, operation)] = operation;

        deny_overflowing_client_request(
            &shard_handle,
            ClientOrigin::capture(&shard.bus, TRANSPORT),
            frame,
        );
        for _ in 0..500 {
            if !bus.client_replies.borrow().is_empty() {
                break;
            }
            run_spawned_tasks().await;
        }

        let replies = bus.client_replies.borrow();
        assert_eq!(
            replies.len(),
            1,
            "operation {operation:#04x}: an over-queue request must be answered"
        );
        let (client, reply) = &replies[0];
        assert_eq!(*client, TRANSPORT);
        assert_eq!(frame_command(reply), Command::Reply as u8);
        assert_eq!(
            reply_status(reply),
            status,
            "operation {operation:#04x}: wrong deny status"
        );
        assert_eq!(
            reply[offset_of!(ReplyHeader, operation)],
            operation,
            "the deny must echo the request's own operation byte"
        );
    }
}
