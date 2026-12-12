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
async fn given_deleted_user_when_id_reused_should_reject_retained_session() {
    for primary in [false, true] {
        Box::pin(assert_revoked_user_cannot_resume(
            Operation::DeleteUser,
            primary,
        ))
        .await;
    }
}

#[compio::test]
async fn given_deactivated_user_when_reactivated_should_reject_retained_session() {
    for primary in [false, true] {
        Box::pin(assert_revoked_user_cannot_resume(
            Operation::UpdateUserResolved,
            primary,
        ))
        .await;
    }
}

const CLIENT: u128 = 10;
const TRANSPORT: u128 = 20;
const SESSION: u64 = 2;
const USER: u32 = 1;
const ROOT_CLIENT: u128 = CLIENT + 1;
const SECRET: [u8; 32] = [0x5a; 32];

async fn assert_revoked_user_cannot_resume(operation: Operation, primary: bool) {
    let bus = SpyBus::default();
    let directory = tempfile::tempdir().unwrap();
    let shard = Rc::new(journaled_shard(&bus, directory.path()).await);
    let metadata = shard.plane.metadata();
    metadata.mux_stm.users().ensure_root_user("iggy", "hash");
    let create = CreateUserRequest {
        username: WireName::new("original").unwrap(),
        password: "hash".to_owned(),
        status: UserStatus::Active.as_code(),
        permissions: None,
        options: WireOptions::empty(),
    };
    let created = metadata
        .mux_stm
        .update(prepare_message(
            Operation::CreateUser,
            0,
            1,
            &create.to_bytes(),
        ))
        .unwrap();
    assert_eq!(created.code, 0);
    metadata
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            USER,
            bind_verifier(CLIENT, USER, &SECRET),
            register_reply(CLIENT, SESSION),
        )
        .unwrap();
    metadata.applied_frontier().advance(SESSION);
    let sessions = connected_sessions();
    let identity = SessionIdentity {
        client_id: CLIENT,
        session: SESSION,
        metadata_watermark: SESSION,
    };
    complete_session_binding(
        &shard,
        &sessions,
        TRANSPORT,
        identity,
        BindSecret::new(Box::new(SECRET)),
    )
    .await
    .unwrap();
    let body = revocation_body(operation);
    metadata
        .client_table
        .borrow_mut()
        .commit_register(ROOT_CLIENT, 0, SECRET, register_reply(ROOT_CLIENT, 1))
        .unwrap();
    if primary {
        submit_revocation_as_primary(&shard, operation, body).await;
    } else {
        let reply = apply_revocation_as_backup(&shard, operation, &body);
        assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
    }
    let old_binding = sessions.borrow().get_session(TRANSPORT);
    let restore = restore_message(operation, create);
    assert_eq!(metadata.mux_stm.update(restore).unwrap().code, 0);
    assert!(metadata.mux_stm.users().read(|users| {
        users
            .items
            .get(USER as usize)
            .is_some_and(|user| user.status == UserStatus::Active)
    }));
    let outcome = complete_session_binding(
        &shard,
        &sessions,
        TRANSPORT,
        identity,
        BindSecret::new(Box::new(SECRET)),
    )
    .await;
    assert!(
        matches!(outcome, Err(IggyError::Unauthenticated)),
        "committed {operation:?} must reject the old secret after restoring user id {USER}: {outcome:?}"
    );
    assert!(
        old_binding.is_none(),
        "committed {operation:?} must invalidate an already authenticated connection"
    );
    assert_eq!(metadata.client_table.borrow().ended_sessions().count(), 1);
}

async fn journaled_shard(bus: &SpyBus, directory: &std::path::Path) -> TestShard {
    let mut shard = test_shard(bus, 0, 1, FIRST_BOOT);
    shard.plane.metadata_mut().journal = Some(
        PrepareJournal::open(&directory.join("journal.wal"), 0)
            .await
            .unwrap(),
    );
    shard
}

fn connected_sessions() -> Rc<RefCell<SessionManager>> {
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    sessions.borrow_mut().ensure_connection(
        TRANSPORT,
        "127.0.0.1:34567".parse().unwrap(),
        ClientTransportKind::Tcp,
        std::time::Instant::now(),
    );
    sessions
}

fn revocation_body(operation: Operation) -> Bytes {
    if operation == Operation::DeleteUser {
        DeleteUserRequest {
            user_id: WireIdentifier::numeric(USER),
        }
        .to_bytes()
    } else {
        UpdateUserResolvedRequest {
            user_id: WireIdentifier::numeric(USER),
            username: None,
            status: Some(UserStatus::Inactive.as_code()),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        }
        .to_bytes()
    }
}

async fn submit_revocation_as_primary(shard: &TestShard, operation: Operation, body: Bytes) {
    let metadata = shard.plane.metadata();
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.restore_commit_state(SESSION, SESSION);
    consensus.sequencer().set_sequence(SESSION);
    // A client sends the generic patch, the primary resolves it.
    let (operation, body) = if operation == Operation::UpdateUserResolved {
        let patch = iggy_common::UserUpdateOptions {
            status: Some(UserStatus::Inactive),
            ..iggy_common::UserUpdateOptions::default()
        }
        .to_patch()
        .unwrap();
        (
            Operation::UpdateResource,
            UpdateResourceRequest {
                target: ResourceTarget::User {
                    user_id: WireIdentifier::numeric(USER),
                },
                reset: patch.reset,
                options: patch.set,
            }
            .to_bytes(),
        )
    } else {
        (operation, body)
    };
    let request = request_message(operation, ROOT_CLIENT, 1, 1, &body).transmute_header(
        |old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.metadata_watermark = SESSION;
        },
    );
    metadata.submit_request_in_process(request).await.unwrap();
}

fn apply_revocation_as_backup(
    shard: &TestShard,
    operation: Operation,
    body: &Bytes,
) -> Message<ReplyHeader> {
    let metadata = shard.plane.metadata();
    let revocation = prepare_message(operation, ROOT_CLIENT, 3, body).transmute_header(
        |old, header: &mut iggy_binary_protocol::PrepareHeader| {
            *header = old;
            header.op = 3;
        },
    );
    metadata::apply_committed_prepare(
        &*metadata.mux_stm,
        &metadata.client_table,
        true,
        |_| {},
        consensus::seal_prepare_checksum(revocation),
    )
    .reply
}

fn restore_message(
    operation: Operation,
    create: CreateUserRequest,
) -> Message<iggy_binary_protocol::PrepareHeader> {
    if operation == Operation::DeleteUser {
        prepare_message(
            Operation::CreateUser,
            0,
            4,
            &CreateUserRequest {
                username: WireName::new("replacement").unwrap(),
                ..create
            }
            .to_bytes(),
        )
    } else {
        prepare_message(
            Operation::UpdateUserResolved,
            0,
            4,
            &UpdateUserResolvedRequest {
                user_id: WireIdentifier::numeric(USER),
                username: None,
                status: Some(UserStatus::Active.as_code()),
                explicit_options: WireOptions::empty(),
                derived_options: WireOptions::empty(),
            }
            .to_bytes(),
        )
    }
}
