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
use iggy_binary_protocol::codes::{ATTEST_MIGRATION_CODE, IMPORT_PARTITION_CODE};
use iggy_binary_protocol::requests::cluster::{
    AttestMigrationRequest, ImportPartitionRequest, WireImportPartitionStep,
};
use iggy_binary_protocol::responses::cluster::MigrationAttestationResponse;

const HOME_TRANSPORT: u128 = 95;

const HOME_CLIENT: u128 = 1;

const HOME_SESSION: u64 = 1;

/// Dispatch `request` on shard 1 from `HOME_TRANSPORT`, bound to a session
/// of `HOME_CLIENT`, and wait for one reply. Shard 1 forwards a metadata
/// write that passes the pre-consensus chain to `owner`, the inbox of the
/// metadata owner shard 0.
async fn dispatch_on_home_shard(
    bus: &SpyBus,
    owner: shard::TaggedSender,
    request: Message<RequestHeader>,
) {
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    let shard = home_shard(bus, owner, &sessions);
    let server_config = Arc::new(ServerConfig::default());

    handle_client_request(
        &shard,
        ClientDispatch {
            sessions: &sessions,
            server_config: &server_config,
            queues: &ClientRequestQueues::default(),
        },
        &Rc::new(ClientDrain::new(&server_config)),
        ClientOrigin::capture(&shard.bus, HOME_TRANSPORT),
        request.into_generic(),
        None,
    )
    .await;
    await_replies(bus, 1).await;
}

/// A home shard other than 0 forwards a metadata write to shard 0. A full
/// inbox there drops the forward, so no verdict comes back. A silent drop
/// left the client waiting for its whole read timeout.
#[compio::test]
async fn given_full_owner_inbox_when_metadata_write_is_forwarded_should_deny_transient_not_committed()
 {
    let bus = SpyBus::default();
    let (owner, _owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    owner
        .try_send(reply_lane_forward(HOME_TRANSPORT))
        .expect("owner inbox has one slot");
    let body = DeleteUserRequest {
        user_id: WireIdentifier::numeric(1),
    }
    .to_bytes();
    let request = wire_request(Operation::DeleteUser, HOME_CLIENT, HOME_SESSION, 1, &body);

    dispatch_on_home_shard(&bus, owner, request).await;

    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1, "a lost forward must still answer");
    let (client, reply) = &replies[0];
    assert_eq!(*client, HOME_TRANSPORT);
    assert_eq!(frame_command(reply), Command::Reply as u8);
    assert_eq!(
        reply_status(reply),
        IggyError::TransientNotCommitted.as_code(),
        "only a replay of the same request id is safe"
    );
}

/// Shard 1, relaying to shard 0 through `owner`, with `HOME_TRANSPORT`
/// bound in `sessions` to a session of `HOME_CLIENT`.
fn home_shard(
    bus: &SpyBus,
    owner: shard::TaggedSender,
    sessions: &RefCell<SessionManager>,
) -> Rc<TestShard> {
    const USER: u32 = 0;
    let mut shard = test_shard(bus, 0, 1, FIRST_BOOT);
    let (home, _, _) = shard_channel(1, 1, 1);
    shard.id = 1;
    shard.attach_senders(vec![owner, home]);
    let attachment = {
        let mut client_table = shard.plane.metadata().client_table.borrow_mut();
        client_table
            .commit_register(
                HOME_CLIENT,
                USER,
                [0x5a; 32],
                register_reply(HOME_CLIENT, HOME_SESSION),
            )
            .unwrap();
        client_table
            .attach_session(HOME_CLIENT, HOME_SESSION, USER)
            .unwrap()
    };
    sessions.borrow_mut().ensure_connection(
        HOME_TRANSPORT,
        "127.0.0.1:34567".parse().unwrap(),
        ClientTransportKind::Tcp,
        std::time::Instant::now(),
    );
    sessions
        .borrow_mut()
        .bind_authenticated_connection(
            HOME_TRANSPORT,
            SessionBinding {
                client_id: HOME_CLIENT,
                session: HOME_SESSION,
                user_id: USER,
            },
            attachment,
            HOME_SESSION,
            std::time::Instant::now(),
        )
        .unwrap();
    Rc::new(shard)
}

/// A host over [`home_shard`], so requests arrive the way a connection
/// delivers its frames.
fn home_host(
    bus: &SpyBus,
    owner: shard::TaggedSender,
) -> (
    Rc<TestShard>,
    ServerHost<SpyBus, PrepareJournal, IggySnapshot>,
) {
    let shard_handle = unset_shard_handle();
    let host = ServerHost::new(bus, &shard_handle, Arc::new(ServerConfig::default()));
    let shard = home_shard(bus, owner, host.sessions());
    *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
    (shard, host)
}

/// Run spawned tasks until the home shard hands shard 0 a metadata
/// submit, and take it.
async fn forwarded_metadata_submit(owner_inbox: &Receiver<ShardFrame>) -> MetadataSubmit {
    for _ in 0..500 {
        if let Ok(frame) = owner_inbox.try_recv() {
            let ShardFrame::Lifecycle(LifecycleFrame::MetadataSubmit(submit)) = frame else {
                panic!("the home shard must hand shard 0 a metadata submit");
            };
            return submit;
        }
        run_spawned_tasks().await;
    }
    panic!("the home shard must hand shard 0 a metadata submit");
}

#[compio::test]
async fn given_victim_transport_id_in_wire_header_when_signing_in_writing_and_out_should_only_change_caller()
 {
    const CALLER: u128 = 97;
    const REGISTER_OP: u64 = 5;
    const WRITE_OP: u64 = 6;
    const PASSWORD: &str = "caller-password";
    let bus = SpyBus::default();
    let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let (shard, host) = home_host(&bus, owner);
    host.sessions().borrow_mut().ensure_connection(
        CALLER,
        "127.0.0.1:34568".parse().unwrap(),
        ClientTransportKind::Tcp,
        message_bus::MessageBus::monotonic_now(&bus),
    );
    let metadata = shard.plane.metadata();
    metadata
        .mux_stm
        .users()
        .ensure_root_user("iggy", &server_common::crypto::hash_password(PASSWORD));
    let login = LoginRegisterRequest {
        version_info: ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("test-sdk").unwrap(),
            sdk_version: WireName::new("1.0.0").unwrap(),
        },
        bind_secret: BindSecret::new(Box::new(ROOT_SECRET)),
        username: WireName::new("iggy").unwrap(),
        password: PASSWORD.into(),
        client_context: None,
    }
    .to_bytes();
    host.on_client_request(
        CALLER,
        wire_request(Operation::Register, HOME_TRANSPORT, 0, 0, &login).into_generic(),
    );
    let MetadataSubmit::Register {
        vsr_client_id,
        user_id,
        registration,
        reply,
    } = forwarded_metadata_submit(&owner_inbox).await
    else {
        panic!("caller login must submit Register");
    };
    assert_eq!(vsr_client_id, HOME_TRANSPORT);
    metadata
        .client_table
        .borrow_mut()
        .commit_register(
            vsr_client_id,
            user_id,
            registration.bind_verifier,
            register_reply(vsr_client_id, REGISTER_OP),
        )
        .unwrap();
    metadata.applied_frontier().advance(REGISTER_OP);
    reply
        .try_send(Ok(metadata::BoundSession {
            epoch: REGISTER_OP,
            watermark: 0,
        }))
        .unwrap();
    let MetadataSubmit::BindSession {
        vsr_client_id,
        session,
        secret,
        reply,
    } = forwarded_metadata_submit(&owner_inbox).await
    else {
        panic!("caller login must bind the committed session");
    };
    let binding = metadata
        .client_table
        .borrow_mut()
        .bind_session(vsr_client_id, session, secret.expose_secret())
        .unwrap();
    reply.try_send(Ok(binding)).unwrap();
    await_replies(&bus, 1).await;
    assert_eq!(
        host.sessions().borrow().get_session(CALLER),
        Some((HOME_TRANSPORT, REGISTER_OP))
    );
    assert_eq!(
        host.sessions().borrow().get_session(HOME_TRANSPORT),
        Some((HOME_CLIENT, HOME_SESSION))
    );
    assert_eq!(
        host.sessions()
            .borrow_mut()
            .touch_connection(
                HOME_TRANSPORT,
                false,
                message_bus::MessageBus::monotonic_now(&bus),
                0
            )
            .unwrap()
            .metadata_watermark,
        HOME_SESSION
    );

    let body = CreateStreamRequest {
        name: WireName::new("caller-stream").unwrap(),
        options: WireOptions::empty(),
    }
    .to_bytes();
    host.on_client_request(
        CALLER,
        wire_request(
            Operation::CreateStream,
            HOME_TRANSPORT,
            HOME_SESSION,
            1,
            &body,
        )
        .into_generic(),
    );
    let MetadataSubmit::ClientRequest { request, reply } =
        forwarded_metadata_submit(&owner_inbox).await
    else {
        panic!("caller write must reach the metadata owner");
    };
    let request = request.try_into_typed::<RoutedRequestHeader>().unwrap();
    assert_eq!(request.header().session, REGISTER_OP);
    let prepare = prepare_message(Operation::CreateStream, HOME_TRANSPORT, 1, &body)
        .transmute_header(|mut header, prepare: &mut PrepareHeader| {
            header.op = WRITE_OP;
            header.session = REGISTER_OP;
            *prepare = header;
        });
    let committed =
        consensus::build_reply_message_with(prepare.header(), size_of::<u32>(), |body| {
            body.copy_from_slice(&0_u32.to_le_bytes());
        });
    reply.try_send(Some(committed.into_generic())).unwrap();
    await_replies(&bus, 2).await;
    assert_eq!(
        host.sessions()
            .borrow_mut()
            .touch_connection(
                CALLER,
                false,
                message_bus::MessageBus::monotonic_now(&bus),
                0
            )
            .unwrap()
            .metadata_watermark,
        WRITE_OP
    );
    assert_eq!(
        host.sessions()
            .borrow_mut()
            .touch_connection(
                HOME_TRANSPORT,
                false,
                message_bus::MessageBus::monotonic_now(&bus),
                0
            )
            .unwrap()
            .metadata_watermark,
        HOME_SESSION
    );

    host.on_client_request(
        CALLER,
        wire_request(Operation::Logout, HOME_TRANSPORT, HOME_SESSION, 2, &[]).into_generic(),
    );
    let MetadataSubmit::Logout {
        vsr_client_id,
        session,
        reply,
        ..
    } = forwarded_metadata_submit(&owner_inbox).await
    else {
        panic!("caller logout must reach the metadata owner");
    };
    assert_eq!((vsr_client_id, session), (HOME_TRANSPORT, REGISTER_OP));
    reply.try_send(Ok(WRITE_OP + 1)).unwrap();
    await_replies(&bus, 3).await;
    assert_eq!(host.sessions().borrow().get_session(CALLER), None);
    assert_eq!(
        host.sessions().borrow().get_session(HOME_TRANSPORT),
        Some((HOME_CLIENT, HOME_SESSION))
    );
    assert_eq!(
        host.sessions()
            .borrow_mut()
            .touch_connection(
                HOME_TRANSPORT,
                false,
                message_bus::MessageBus::monotonic_now(&bus),
                0
            )
            .unwrap()
            .metadata_watermark,
        HOME_SESSION
    );
    assert!(
        bus.client_replies
            .borrow()
            .iter()
            .all(|(client, _)| *client == CALLER)
    );
}

/// A metadata write that waits for the metadata lane belongs to the
/// connection that sent it, so a connection that took the id during the
/// wait must not get its reply.
#[compio::test]
async fn given_a_metadata_write_waiting_for_the_lane_when_the_connection_is_replaced_should_not_answer_the_new_one()
 {
    let bus = SpyBus::default();
    let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let (_shard, host) = home_host(&bus, owner);
    let body = DeleteUserRequest {
        user_id: WireIdentifier::numeric(1),
    }
    .to_bytes();
    for request in 1..=2 {
        let write = wire_request(
            Operation::DeleteUser,
            HOME_CLIENT,
            HOME_SESSION,
            request,
            &body,
        );
        host.on_client_request(HOME_TRANSPORT, write.into_generic());
    }
    let first = forwarded_metadata_submit(&owner_inbox).await;
    bus.reconnect_client(HOME_TRANSPORT);
    // No verdict: each write answers its own connection with a retryable deny.
    drop(first);
    let second = forwarded_metadata_submit(&owner_inbox).await;
    drop(second);
    settle().await;

    assert_no_reply_to(&bus, HOME_TRANSPORT);
}

#[compio::test]
async fn given_a_metadata_write_waiting_for_the_lane_when_its_binding_expires_should_evict_it_unsubmitted()
 {
    const USER: u32 = 0;
    const EXPIRES_AT: u64 = 100;
    let bus = SpyBus::default();
    let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let (shard, host) = home_host(&bus, owner);
    let attachment = shard
        .plane
        .metadata()
        .client_table
        .borrow_mut()
        .attach_session(HOME_CLIENT, HOME_SESSION, USER)
        .expect("the home session is live");
    bus.realtime.set(Some(EXPIRES_AT - 1));
    host.sessions()
        .borrow_mut()
        .bind_authenticated_connection(
            HOME_TRANSPORT,
            SessionBinding {
                client_id: HOME_CLIENT,
                session: HOME_SESSION,
                user_id: USER,
            },
            attachment.expiring_at(EXPIRES_AT),
            HOME_SESSION,
            std::time::Instant::now(),
        )
        .expect("rebind with a credential deadline");
    let body = DeleteUserRequest {
        user_id: WireIdentifier::numeric(1),
    }
    .to_bytes();
    for request in 1..=2 {
        let write = wire_request(
            Operation::DeleteUser,
            HOME_CLIENT,
            HOME_SESSION,
            request,
            &body,
        );
        host.on_client_request(HOME_TRANSPORT, write.into_generic());
    }
    let first = forwarded_metadata_submit(&owner_inbox).await;

    bus.realtime.set(Some(EXPIRES_AT));
    drop(first);
    settle().await;

    assert!(
        owner_inbox.try_recv().is_err(),
        "a write that waited past the expiry must not be submitted"
    );
    let replies = bus.client_replies.borrow();
    let (client, frame) = replies.last().expect("the waiting write is answered");
    assert_eq!(*client, HOME_TRANSPORT);
    assert_eq!(frame_command(frame), Command::Eviction as u8);
    assert_eq!(eviction_reason_byte(frame), EvictionReason::NoSession as u8);
}

/// A login waits for shard 0 to commit its register. A connection that
/// took the id during that wait must not get the login's reply.
#[compio::test]
async fn given_a_login_waiting_on_shard_zero_when_the_connection_is_replaced_should_not_answer_the_new_one()
 {
    const LOGIN_TRANSPORT: u128 = 96;
    const LOGIN_CLIENT: u128 = 0x77;
    const USERNAME: &str = "login-user";
    const PASSWORD: &str = "login-password";
    let bus = SpyBus::default();
    let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let (shard, host) = home_host(&bus, owner);
    let create = CreateUserRequest {
        username: WireName::new(USERNAME).unwrap(),
        password: server_common::crypto::hash_password(PASSWORD),
        status: UserStatus::Active.as_code(),
        permissions: None,
        options: WireOptions::empty(),
    };
    let created = shard
        .plane
        .metadata()
        .mux_stm
        .update(prepare_message(
            Operation::CreateUser,
            0,
            3,
            &create.to_bytes(),
        ))
        .unwrap();
    assert_eq!(created.code, 0);
    let login = LoginRegisterRequest {
        version_info: ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("test-sdk").unwrap(),
            sdk_version: WireName::new("1.0.0").unwrap(),
        },
        bind_secret: BindSecret::new(Box::new([0x5a; 32])),
        username: WireName::new(USERNAME).unwrap(),
        password: PASSWORD.into(),
        client_context: None,
    }
    .to_bytes();
    host.on_client_request(
        LOGIN_TRANSPORT,
        wire_request(Operation::Register, LOGIN_CLIENT, 0, 0, &login).into_generic(),
    );
    let MetadataSubmit::Register { reply, .. } = forwarded_metadata_submit(&owner_inbox).await
    else {
        panic!("a login on shard 1 must hand its register to shard 0");
    };
    bus.reconnect_client(LOGIN_TRANSPORT);
    assert!(reply.try_send(Err(MetadataSubmitError::Canceled)).is_ok());
    settle().await;

    assert_no_reply_to(&bus, LOGIN_TRANSPORT);
}

/// A logout waits for shard 0 to commit it. A connection that took the
/// id during that wait must not get the logout's reply.
#[compio::test]
async fn given_a_logout_waiting_on_shard_zero_when_the_connection_is_replaced_should_not_answer_the_new_one()
 {
    const LOGOUT_COMMIT: u64 = 2;
    let bus = SpyBus::default();
    let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let (_shard, host) = home_host(&bus, owner);
    host.on_client_request(
        HOME_TRANSPORT,
        wire_request(Operation::Logout, HOME_CLIENT, HOME_SESSION, 1, &[]).into_generic(),
    );
    let MetadataSubmit::Logout { reply, .. } = forwarded_metadata_submit(&owner_inbox).await else {
        panic!("a logout on shard 1 must hand itself to shard 0");
    };
    bus.reconnect_client(HOME_TRANSPORT);
    assert!(reply.try_send(Ok(LOGOUT_COMMIT)).is_ok());
    settle().await;

    assert_no_reply_to(&bus, HOME_TRANSPORT);
}

/// The group rewrite is the last step of the pre-consensus chain. A join
/// whose body does not decode must be denied there, before the home
/// shard forwards it to the metadata owner.
#[compio::test]
async fn given_malformed_join_when_dispatching_should_deny_invalid_command_before_consensus() {
    // Shorter than any join encoding, so the decoder fails on length.
    const TRUNCATED_BODY: &[u8] = &[0x01];
    let bus = SpyBus::default();
    let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    let request = wire_request(
        Operation::JoinConsumerGroup,
        HOME_CLIENT,
        HOME_SESSION,
        1,
        TRUNCATED_BODY,
    );

    dispatch_on_home_shard(&bus, owner, request).await;

    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1, "a malformed join must be answered");
    let (client, reply) = &replies[0];
    assert_eq!(*client, HOME_TRANSPORT);
    assert_eq!(frame_command(reply), Command::Reply as u8);
    assert_eq!(reply_status(reply), IggyError::InvalidCommand.as_code());
    assert!(
        owner_inbox.try_recv().is_err(),
        "a denied join must never reach the metadata owner"
    );
}

/// The per-client queue entry goes with its last frame. The
/// connection-lost hook cannot be its only owner: the dispatch task still
/// delivers frames it had buffered when the socket closed, which re-create
/// the entry after the hook ran, and `client_id` is monotonic - so an
/// entry nothing frees again lives until process exit.
#[test]
fn draining_a_client_queue_frees_its_entry() {
    const CLIENT: u128 = 7;
    let queues: ClientRequestQueues = Rc::new(RefCell::new(AHashMap::new()));
    queues
        .borrow_mut()
        .entry(CLIENT)
        .or_default()
        .push_back(QueuedClientRequest::new(
            ClientOrigin::capture(&SpyBus::default(), CLIENT),
            non_replicated_request(CLIENT, PING_CODE),
        ));

    assert!(pop_next_client_request(&queues, CLIENT, |_| true).is_some());
    assert!(
        queues.borrow().is_empty(),
        "the entry must be freed as soon as it drains empty"
    );
    assert!(
        pop_next_client_request(&queues, CLIENT, |_| true).is_none(),
        "a drained client has nothing left to pop"
    );
}

fn migration_read(code: u32, body: &[u8], watermark: u64) -> Message<GenericHeader> {
    let mut read = wire_request(Operation::NonReplicated, HOME_CLIENT, HOME_SESSION, 1, body);
    let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
        &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
    );
    header.reserved[..4].copy_from_slice(&code.to_le_bytes());
    header.minimum_metadata_op = watermark;
    read.into_generic()
}

#[compio::test]
async fn given_a_forwarded_attestation_when_the_owner_replies_should_recheck_the_session() {
    for revoke in [false, true] {
        let bus = SpyBus::default();
        let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let (shard, host) = home_host(&bus, owner);
        let metadata = shard.plane.metadata();
        metadata.mux_stm.users().ensure_root_user("iggy", "hash");
        metadata.applied_frontier().advance(HOME_SESSION);
        let attest = AttestMigrationRequest {
            operation_id: 7,
            challenge: [1; 32],
        };
        host.on_client_request(
            HOME_TRANSPORT,
            migration_read(ATTEST_MIGRATION_CODE, &attest.to_bytes(), HOME_SESSION),
        );
        let MetadataSubmit::AttestMigration(submit) = forwarded_metadata_submit(&owner_inbox).await
        else {
            panic!("attestation must reach the metadata owner")
        };
        assert_eq!(submit.request, attest);
        assert!(bus.client_replies.borrow().is_empty());
        if revoke {
            assert!(metadata.client_table.borrow_mut().end_session(
                HOME_CLIENT,
                DEFAULT_ROOT_USER_ID,
                HOME_SESSION,
                UNAPPLIED_OP
            ));
        }
        let answer = MigrationAttestationResponse {
            operation_id: attest.operation_id,
            challenge: attest.challenge,
            slot: 1,
            disk: 2,
            boot: 3,
            decision_op: 4,
            decision_checksum: 5,
            configuration_epoch: 6,
            decision_digest: [8; 32],
            mac: [9; 32],
        };
        submit.reply.try_send(Ok(answer)).unwrap();
        await_replies(&bus, 1).await;
        let replies = bus.client_replies.borrow();
        assert_eq!(
            reply_status(&replies[0].1),
            if revoke {
                IggyError::StaleClient.as_code()
            } else {
                0
            }
        );
        if !revoke {
            assert_eq!(
                MigrationAttestationResponse::decode_from(
                    &replies[0].1[size_of::<ReplyHeader>()..]
                )
                .unwrap(),
                answer
            );
        }
    }
}

#[compio::test]
async fn given_a_parked_migration_read_when_the_session_ends_should_not_forward_it() {
    let attestation = AttestMigrationRequest {
        operation_id: 7,
        challenge: [1; 32],
    }
    .to_bytes();
    let partition = ImportPartitionRequest {
        operation_id: 7,
        generation: 1,
        stream_id: 0,
        topic_id: 0,
        partition_id: 0,
        step: WireImportPartitionStep::ReadEnd,
    }
    .to_bytes();
    for (code, body) in [
        (ATTEST_MIGRATION_CODE, attestation),
        (IMPORT_PARTITION_CODE, partition),
    ] {
        let bus = SpyBus::default();
        let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let (shard, host) = home_host(&bus, owner);
        let metadata = shard.plane.metadata();
        metadata.mux_stm.users().ensure_root_user("iggy", "hash");
        metadata.applied_frontier().advance(HOME_SESSION);
        host.on_client_request(HOME_TRANSPORT, migration_read(code, &body, UNAPPLIED_OP));
        settle().await;
        assert!(bus.client_replies.borrow().is_empty());
        assert!(metadata.client_table.borrow_mut().end_session(
            HOME_CLIENT,
            DEFAULT_ROOT_USER_ID,
            HOME_SESSION,
            UNAPPLIED_OP
        ));
        metadata.applied_frontier().advance(UNAPPLIED_OP);
        await_replies(&bus, 1).await;
        assert_eq!(
            reply_status(&bus.client_replies.borrow()[0].1),
            IggyError::StaleClient.as_code()
        );
        assert!(owner_inbox.try_recv().is_err());
    }
}
