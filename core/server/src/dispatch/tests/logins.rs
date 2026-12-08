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
#[allow(clippy::too_many_lines)]
async fn given_a_verified_login_when_register_commits_after_user_deletion_should_refuse_id_reuse() {
    const CLIENT: u128 = 10;
    const TRANSPORT: u128 = 20;
    const USER: u32 = 1;
    const CREATED_AT: u64 = 10;
    const REPLACED_AT: u64 = 30;
    const REGISTER_OP: u64 = 40;
    const SECRET: [u8; 32] = [0x5a; 32];
    const PASSWORD: &str = "original-password";
    const TOKEN: &str = "original-personal-access-token";
    let password_hash = server_common::crypto::hash_password(PASSWORD);
    for replace_before_register in [false, true] {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let metadata = shard.plane.metadata();
        metadata.mux_stm.users().ensure_root_user("root", "hash");
        let apply = |op, operation, client, user_id, body: &[u8]| {
            let prepare = prepare_message(operation, client, 0, body).transmute_header(
                |old, header: &mut iggy_binary_protocol::PrepareHeader| {
                    *header = old;
                    header.op = op;
                    header.timestamp = op;
                    header.user_id = user_id;
                    header.session = 0;
                },
            );
            metadata::apply_committed_prepare(
                &*metadata.mux_stm,
                &metadata.client_table,
                true,
                |_| {},
                prepare,
            )
            .reply
        };
        let create = CreateUserRequest {
            username: WireName::new("original").unwrap(),
            password: password_hash.clone(),
            status: UserStatus::Active.as_code(),
            permissions: None,
            options: WireOptions::empty(),
        };
        let created = apply(CREATED_AT, Operation::CreateUser, 0, 0, &create.to_bytes());
        assert_eq!(iggy_binary_protocol::result_code(created.body()), Some(0));
        let token_hash = iggy_common::PersonalAccessToken::hash_token(TOKEN);
        let token = CreatePersonalAccessTokenRequest {
            user_id: USER,
            name: WireName::new("original-token").unwrap(),
            expiry: 0,
            token_hash: token_hash.as_bytes().try_into().unwrap(),
        };
        let created = apply(
            CREATED_AT + 1,
            Operation::CreatePersonalAccessToken,
            0,
            0,
            &token.to_bytes(),
        );
        assert_eq!(iggy_binary_protocol::result_code(created.body()), Some(0));
        let verified = session_ops::verify_login_credentials(&shard, "original", PASSWORD).unwrap();
        let (token_user, token_proof) = session_ops::verify_pat_credentials(&shard, TOKEN).unwrap();
        assert_eq!(verified.0, token_user);
        assert_eq!(verified.1.user_created_at, token_proof.user_created_at);
        assert_eq!(
            verified,
            (USER, CredentialProof::account(CREATED_AT, CREATED_AT))
        );
        assert_eq!(
            token_proof,
            CredentialProof::token(CREATED_AT, CREATED_AT + 1)
        );
        let registration = RegisterRequest {
            credential: verified.1,
            bind_verifier: bind_verifier(CLIENT, verified.0, &SECRET),
        };
        let deleted = apply(
            CREATED_AT + 2,
            Operation::DeleteUser,
            0,
            0,
            &DeleteUserRequest {
                user_id: WireIdentifier::numeric(USER),
            }
            .to_bytes(),
        );
        assert_eq!(iggy_binary_protocol::result_code(deleted.body()), Some(0));
        let replacement = CreateUserRequest {
            username: WireName::new("replacement").unwrap(),
            ..create
        }
        .to_bytes();
        if replace_before_register {
            apply(REPLACED_AT, Operation::CreateUser, 0, 0, &replacement);
        }
        let denied = apply(
            REGISTER_OP,
            Operation::Register,
            CLIENT,
            USER,
            &registration.to_bytes(),
        );
        assert_eq!(
            iggy_binary_protocol::result_code(denied.body()),
            Some(IggyError::Unauthenticated.as_code())
        );
        assert_eq!(metadata.client_table.borrow().get_user_id(CLIENT), None);
        if !replace_before_register {
            apply(REGISTER_OP + 1, Operation::CreateUser, 0, 0, &replacement);
        }
        metadata.applied_frontier().advance(REGISTER_OP + 1);
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        sessions.borrow_mut().ensure_connection(
            TRANSPORT,
            "127.0.0.1:34567".parse().unwrap(),
            ClientTransportKind::Tcp,
            std::time::Instant::now(),
        );
        for session in [0, REGISTER_OP] {
            let result = complete_session_binding(
                &shard,
                &sessions,
                TRANSPORT,
                SessionIdentity {
                    client_id: CLIENT,
                    session,
                    metadata_watermark: REGISTER_OP,
                },
                BindSecret::new(Box::new(SECRET)),
            )
            .await;
            assert!(
                result.is_err(),
                "replaced before Register: {replace_before_register}, session: {session}, result: {result:?}"
            );
        }
        assert_eq!(sessions.borrow().get_session(TRANSPORT), None);
    }
}

#[compio::test]
async fn given_reserved_client_id_when_logging_in_should_evict_without_registering() {
    const TRANSPORT: u128 = 94;
    let version_info = ClientVersionInfo {
        protocol_version: IGGY_PROTOCOL_VERSION,
        sdk_name: WireName::new("test-sdk").unwrap(),
        sdk_version: WireName::new("1.0.0").unwrap(),
    };
    let bodies = [
        LoginRegisterRequest {
            version_info: version_info.clone(),
            bind_secret: BindSecret::new(Box::new([0x5a; 32])),
            username: WireName::new("root").unwrap(),
            password: "password".into(),
            client_context: None,
        }
        .to_bytes(),
        LoginRegisterWithPatRequest {
            version_info,
            bind_secret: BindSecret::new(Box::new([0x5a; 32])),
            token: "personal-access-token".into(),
            client_context: None,
        }
        .to_bytes(),
    ];
    for replica in [0, 1] {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, replica, 3, FIRST_BOOT));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        for client in [
            message_bus::server_internal_client_id(0),
            message_bus::AUTO_COMMIT_CLIENT_ID,
        ] {
            let ext_auth = configs::external_auth::ExternalAuthConfig::default();
            for body in &bodies {
                handle_login_register_request(
                    &shard,
                    &sessions,
                    &ext_auth,
                    ClientOrigin::capture(&shard.bus, TRANSPORT),
                    request_message(Operation::Register, client, 0, 0, body),
                )
                .await;
                let replies = bus.client_replies.take();
                assert_eq!(replies.len(), 1);
                let (transport, frame) = &replies[0];
                assert_eq!(*transport, TRANSPORT);
                assert_eq!(frame_command(frame), Command::Eviction as u8);
                assert_eq!(
                    eviction_reason_byte(frame),
                    EvictionReason::MalformedLogin as u8
                );
                assert!(bus.replica_sends.borrow().is_empty());
                assert_eq!(
                    shard
                        .plane
                        .metadata()
                        .client_table
                        .borrow()
                        .get_epoch(client),
                    None
                );
                assert_eq!(sessions.borrow().get_session(TRANSPORT), None);
            }
        }
    }
}

#[compio::test]
async fn bind_session_rechecks_the_client_id_and_active_account() {
    const CLIENT: u128 = 1;
    const TRANSPORT: u128 = 2;
    const SESSION: u64 = 1;
    const SECRET: [u8; 32] = [0x5a; 32];
    for (client_id, status) in [
        (CLIENT, None),
        (CLIENT, Some(UserStatus::Inactive)),
        (CLIENT, Some(UserStatus::Active)),
        (
            message_bus::server_internal_client_id(0),
            Some(UserStatus::Active),
        ),
        (message_bus::AUTO_COMMIT_CLIENT_ID, Some(UserStatus::Active)),
    ] {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let metadata = shard.plane.metadata();
        let account_id = u32::from(status == Some(UserStatus::Inactive));
        if let Some(status) = status {
            metadata.mux_stm.users().ensure_root_user("iggy", "hash");
            if status == UserStatus::Inactive {
                metadata
                    .mux_stm
                    .update(prepare_message(
                        Operation::CreateUser,
                        CLIENT,
                        SESSION,
                        &CreateUserRequest {
                            username: WireName::new("inactive-user").unwrap(),
                            password: "hash".to_owned(),
                            status: status.as_code(),
                            permissions: None,
                            options: WireOptions::empty(),
                        }
                        .to_bytes(),
                    ))
                    .unwrap();
            }
        }
        metadata
            .client_table
            .borrow_mut()
            .commit_register(
                client_id,
                account_id,
                bind_verifier(client_id, account_id, &SECRET),
                register_reply(client_id, SESSION),
            )
            .unwrap();
        metadata.applied_frontier().advance(SESSION);
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        sessions.borrow_mut().ensure_connection(
            TRANSPORT,
            "127.0.0.1:34567".parse().unwrap(),
            ClientTransportKind::Tcp,
            std::time::Instant::now(),
        );
        let outcome = complete_session_binding(
            &shard,
            &sessions,
            TRANSPORT,
            SessionIdentity {
                client_id,
                session: SESSION,
                metadata_watermark: SESSION,
            },
            BindSecret::new(Box::new(SECRET)),
        )
        .await;
        if status == Some(UserStatus::Active) && !message_bus::is_server_internal_client(client_id)
        {
            assert_eq!(outcome.unwrap(), (account_id, SESSION));
            assert_eq!(
                sessions.borrow().get_session(TRANSPORT),
                Some((client_id, SESSION))
            );
        } else {
            assert!(
                matches!(outcome, Err(IggyError::Unauthenticated)),
                "client {client_id}, {status:?}: {outcome:?}"
            );
            assert!(sessions.borrow().get_session(TRANSPORT).is_none());
        }
    }
}

#[compio::test]
async fn given_a_token_session_when_binding_should_last_only_while_the_token_is_live() {
    const CLIENT: u128 = 1;
    const TRANSPORT: u128 = 2;
    const USER: u32 = 0;
    const TOKEN_OP: u64 = 5;
    const SESSION: u64 = TOKEN_OP + 1;
    const LIFETIME: u64 = 1_000;
    const EXPIRES_AT: u64 = TOKEN_OP + LIFETIME;
    const SECRET: [u8; 32] = [0x5a; 32];
    const TOKEN_NAME: &str = "service";
    for (now, deleted, bound) in [
        (EXPIRES_AT - 1, false, true),
        (EXPIRES_AT, false, false),
        (EXPIRES_AT - 1, true, false),
    ] {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let metadata = shard.plane.metadata();
        metadata.mux_stm.users().ensure_root_user("iggy", "hash");
        let commit = |op, operation, body: &[u8]| {
            let prepare = prepare_message(operation, 0, 0, body).transmute_header(
                |old, header: &mut iggy_binary_protocol::PrepareHeader| {
                    *header = old;
                    header.op = op;
                    header.timestamp = op;
                },
            );
            let reply = metadata.mux_stm.update(prepare).expect("the op applies");
            assert_eq!(reply.code, 0);
        };
        commit(
            TOKEN_OP,
            Operation::CreatePersonalAccessToken,
            &CreatePersonalAccessTokenRequest {
                user_id: USER,
                name: WireName::new(TOKEN_NAME).unwrap(),
                expiry: LIFETIME,
                token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
            }
            .to_bytes(),
        );
        let registration = RegisterRequest {
            credential: CredentialProof::token(ROOT_USER_CREATED_AT_MICROS, TOKEN_OP),
            bind_verifier: bind_verifier(CLIENT, USER, &SECRET),
        };
        metadata
            .client_table
            .borrow_mut()
            .commit_registration(CLIENT, USER, &registration, register_reply(CLIENT, SESSION))
            .expect("the token session registers");
        if deleted {
            commit(
                SESSION + 1,
                Operation::DeletePersonalAccessToken,
                &DeletePersonalAccessTokenRequest {
                    user_id: USER,
                    name: WireName::new(TOKEN_NAME).unwrap(),
                    only_if_expired: false,
                }
                .to_bytes(),
            );
        }
        metadata.applied_frontier().advance(SESSION + 1);
        bus.realtime.set(Some(now));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        sessions.borrow_mut().ensure_connection(
            TRANSPORT,
            "127.0.0.1:34567".parse().unwrap(),
            ClientTransportKind::Tcp,
            std::time::Instant::now(),
        );

        let outcome = complete_session_binding(
            &shard,
            &sessions,
            TRANSPORT,
            SessionIdentity {
                client_id: CLIENT,
                session: SESSION,
                metadata_watermark: SESSION,
            },
            BindSecret::new(Box::new(SECRET)),
        )
        .await;

        if bound {
            assert_eq!(outcome.expect("a live token binds"), (USER, SESSION));
            let at_expiry = sessions
                .borrow_mut()
                .touch_connection(TRANSPORT, false, std::time::Instant::now(), EXPIRES_AT)
                .expect("the connection is known");
            assert_eq!(at_expiry.bound, None, "the binding ends with its token");
        } else {
            assert!(
                matches!(outcome, Err(IggyError::Unauthenticated)),
                "at {now}, deleted {deleted}: {outcome:?}"
            );
            assert!(sessions.borrow().get_session(TRANSPORT).is_none());
        }
    }
}
