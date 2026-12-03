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

#[test]
fn given_two_sessions_when_password_changes_should_end_both_sessions() {
    let harness = Harness::new();
    let root_session = harness
        .client_table
        .borrow()
        .get_epoch(ROOT_CLIENT)
        .expect("root session");
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let first = harness.register(CLIENT_A, ALICE);
    let second = harness.register(CLIENT_B, ALICE);
    let alice = harness.user(ALICE);
    assert_eq!(harness.client_table.borrow().active_sessions().count(), 3);

    let changed = harness.commit(
        ROOT_CALLER,
        Operation::ChangePassword,
        &ChangePasswordRequest {
            user_id: WireIdentifier::numeric(ALICE),
            access_revision: alice.access_revision,
            keep_session: true,
            password_hash: "new-hash".to_owned(),
        },
    );

    let key = WireUserKey::from(&alice);
    assert_eq!(
        decoded(&changed),
        [
            WireMetadataChange::UserPasswordChanged(WireUserIdentityBody {
                key,
                username: name("alice"),
            }),
            WireMetadataChange::SessionClosed(WireSessionClosedBody {
                user: key,
                client_id: CLIENT_A,
                session: first,
                reason: WireSessionClosedReason::Revoked,
            }),
            WireMetadataChange::SessionClosed(WireSessionClosedBody {
                user: key,
                client_id: CLIENT_B,
                session: second,
                reason: WireSessionClosedReason::Revoked,
            }),
        ]
    );
    assert_eq!(
        harness
            .client_table
            .borrow()
            .active_sessions()
            .collect::<Vec<_>>(),
        [(ROOT_CLIENT, ROOT, root_session)]
    );
    assert!(
        harness.user(ALICE).access_revision > alice.access_revision,
        "a password change is a credential boundary"
    );
}

#[test]
fn given_change_verified_at_an_older_revision_when_committed_should_refuse_without_ending_sessions()
{
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let alice = harness.user(ALICE);
    let change = |password_hash: &str| ChangePasswordRequest {
        user_id: WireIdentifier::numeric(ALICE),
        access_revision: alice.access_revision,
        keep_session: true,
        password_hash: password_hash.to_owned(),
    };
    harness.commit(
        ROOT_CALLER,
        Operation::ChangePassword,
        &change("first-hash"),
    );
    let session = harness.register(CLIENT_A, ALICE);
    let revised = harness.user(ALICE);

    let stale = harness.commit(
        ROOT_CALLER,
        Operation::ChangePassword,
        &change("stale-hash"),
    );

    assert_eq!(stale, NO_CHANGES);
    let current = harness.user(ALICE);
    assert_eq!(&*current.password_hash, "first-hash");
    assert_eq!(current.access_revision, revised.access_revision);
    assert_eq!(
        harness
            .client_table
            .borrow()
            .active_sessions()
            .filter(|(_, user_id, _)| *user_id == ALICE)
            .collect::<Vec<_>>(),
        [(CLIENT_A, ALICE, session)]
    );
}

#[test]
fn given_session_proved_before_password_change_when_registering_should_refuse() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let before = harness.user(ALICE);
    harness.commit(
        ROOT_CALLER,
        Operation::ChangePassword,
        &ChangePasswordRequest {
            user_id: WireIdentifier::numeric(ALICE),
            access_revision: before.access_revision,
            keep_session: true,
            password_hash: "new-hash".to_owned(),
        },
    );

    let stale = harness.commit_register(
        CLIENT_A,
        ALICE,
        CredentialProof::account(before.created_at.as_micros(), before.access_revision),
    );

    assert_eq!(stale, NO_CHANGES);
    assert!(!harness.client_table.borrow().contains(CLIENT_A));
    harness.register(CLIENT_A, ALICE);
    assert!(harness.client_table.borrow().contains(CLIENT_A));
}

#[test]
fn given_sessions_of_two_tokens_and_a_password_when_one_token_is_deleted_should_end_only_its_sessions()
 {
    const CLIENT_C: u128 = 103;
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    for (token, hash) in [("ci", b'c'), ("deploy", b'd')] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreatePersonalAccessToken,
            &CreatePersonalAccessTokenRequest {
                user_id: ALICE,
                name: name(token),
                expiry: 0,
                token_hash: [hash; PAT_TOKEN_HASH_BYTES],
            },
        );
    }
    let alice = harness.user(ALICE);
    let created_at = alice.created_at.as_micros();
    let ci = harness.token_id(ALICE, "ci");
    let deploy = harness.token_id(ALICE, "deploy");
    harness.commit_register(CLIENT_A, ALICE, CredentialProof::token(created_at, ci));
    harness.commit_register(CLIENT_B, ALICE, CredentialProof::token(created_at, deploy));
    let password = harness.register(CLIENT_C, ALICE);
    let ci_session = harness
        .client_table
        .borrow()
        .get_epoch(CLIENT_A)
        .expect("ci");
    let deploy_session = harness
        .client_table
        .borrow()
        .get_epoch(CLIENT_B)
        .expect("deploy");

    let deleted = harness.commit(
        ROOT_CALLER,
        Operation::DeletePersonalAccessToken,
        &DeletePersonalAccessTokenRequest {
            user_id: ALICE,
            name: name("ci"),
            only_if_expired: false,
        },
    );

    let key = WireUserKey::from(&alice);
    assert_eq!(
        decoded(&deleted),
        [
            WireMetadataChange::PersonalAccessTokenDeleted(WireTokenDeletedBody {
                user: key,
                name: name("ci"),
                reason: WireTokenDeletedReason::Deleted,
            }),
            WireMetadataChange::SessionClosed(WireSessionClosedBody {
                user: key,
                client_id: CLIENT_A,
                session: ci_session,
                reason: WireSessionClosedReason::Revoked,
            }),
        ]
    );
    assert_eq!(
        harness
            .client_table
            .borrow()
            .active_sessions()
            .filter(|(_, user_id, _)| *user_id == ALICE)
            .collect::<Vec<_>>(),
        [
            (CLIENT_B, ALICE, deploy_session),
            (CLIENT_C, ALICE, password)
        ]
    );
}

#[test]
fn given_deleted_token_when_a_same_name_replacement_exists_should_refuse_only_the_old_proof() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let create = |hash: u8| CreatePersonalAccessTokenRequest {
        user_id: ALICE,
        name: name("ci"),
        expiry: 0,
        token_hash: [hash; PAT_TOKEN_HASH_BYTES],
    };
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &create(b'o'),
    );
    let old = harness.token_id(ALICE, "ci");
    harness.commit(
        ROOT_CALLER,
        Operation::DeletePersonalAccessToken,
        &DeletePersonalAccessTokenRequest {
            user_id: ALICE,
            name: name("ci"),
            only_if_expired: false,
        },
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &create(b'n'),
    );
    let replacement = harness.token_id(ALICE, "ci");
    let created_at = harness.user(ALICE).created_at.as_micros();

    let refused = harness.commit_register(CLIENT_A, ALICE, CredentialProof::token(created_at, old));
    harness.commit_register(
        CLIENT_B,
        ALICE,
        CredentialProof::token(created_at, replacement),
    );

    assert_ne!(old, replacement);
    assert_eq!(refused, NO_CHANGES);
    assert!(!harness.client_table.borrow().contains(CLIENT_A));
    assert!(harness.client_table.borrow().contains(CLIENT_B));
}

#[test]
fn given_token_session_write_prepared_after_the_token_expired_when_committing_should_refuse_it() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    // Each op is stamped op * 1000 micros, so the token expires between the two writes.
    let token = |token_name: &str, expiry| CreatePersonalAccessTokenRequest {
        user_id: ALICE,
        name: name(token_name),
        expiry,
        token_hash: [token_name.as_bytes()[0]; PAT_TOKEN_HASH_BYTES],
    };
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &token("ci", 2_500),
    );
    let created_at = harness.user(ALICE).created_at.as_micros();
    let token_id = harness.token_id(ALICE, "ci");
    harness.commit_register(
        CLIENT_A,
        ALICE,
        CredentialProof::token(created_at, token_id),
    );
    let token_session = harness
        .client_table
        .borrow()
        .get_epoch(CLIENT_A)
        .expect("live");
    let caller = |client, session| Caller {
        client,
        user_id: ALICE,
        session,
    };

    harness.commit(
        caller(CLIENT_A, token_session),
        Operation::CreatePersonalAccessToken,
        &token("before", 0),
    );
    let password_session = harness.register(CLIENT_B, ALICE);
    harness.commit(
        caller(CLIENT_A, token_session),
        Operation::CreatePersonalAccessToken,
        &token("after", 0),
    );
    harness.commit(
        caller(CLIENT_B, password_session),
        Operation::CreatePersonalAccessToken,
        &token("password", 0),
    );

    let live = |token_name| {
        harness
            .mux
            .users()
            .read(|users| users.token_id_of(ALICE, token_name))
            .is_some()
    };
    assert!(
        live("before"),
        "a write prepared while the token lived commits"
    );
    assert!(
        !live("after"),
        "a write prepared after the token expired is refused"
    );
    assert!(
        live("password"),
        "a password session of the same user is untouched"
    );
}

#[test]
fn given_token_expired_at_the_prepare_timestamp_when_registering_should_refuse_and_cleaner_should_end_sessions()
 {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    // Each op is stamped op * 1000 micros, so these tokens expire between ops.
    for (token, expiry) in [("short", 500), ("hour", 2_500)] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreatePersonalAccessToken,
            &CreatePersonalAccessTokenRequest {
                user_id: ALICE,
                name: name(token),
                expiry,
                token_hash: [token.as_bytes()[0]; PAT_TOKEN_HASH_BYTES],
            },
        );
    }
    let created_at = harness.user(ALICE).created_at.as_micros();
    let short = harness.token_id(ALICE, "short");
    let hour = harness.token_id(ALICE, "hour");

    let expired =
        harness.commit_register(CLIENT_A, ALICE, CredentialProof::token(created_at, short));
    harness.commit_register(CLIENT_B, ALICE, CredentialProof::token(created_at, hour));
    let session = harness
        .client_table
        .borrow()
        .get_epoch(CLIENT_B)
        .expect("live");
    let cleaned = harness.commit(
        SERVER,
        Operation::DeletePersonalAccessToken,
        &DeletePersonalAccessTokenRequest {
            user_id: ALICE,
            name: name("hour"),
            only_if_expired: true,
        },
    );

    assert_eq!(expired, NO_CHANGES);
    assert!(!harness.client_table.borrow().contains(CLIENT_A));
    let key = WireUserKey::from(&harness.user(ALICE));
    assert_eq!(
        decoded(&cleaned),
        [
            WireMetadataChange::PersonalAccessTokenDeleted(WireTokenDeletedBody {
                user: key,
                name: name("hour"),
                reason: WireTokenDeletedReason::Expired,
            }),
            WireMetadataChange::SessionClosed(WireSessionClosedBody {
                user: key,
                client_id: CLIENT_B,
                session,
                reason: WireSessionClosedReason::Revoked,
            }),
        ]
    );
}

#[test]
fn given_password_proof_from_before_deactivation_when_reactivated_should_refuse_it() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let before = harness.user(ALICE);
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &CreatePersonalAccessTokenRequest {
            user_id: ALICE,
            name: name("build"),
            expiry: 0,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        },
    );
    let token_id = harness.token_id(ALICE, "build");
    let status = |status: UserStatus| UpdateUserResolvedRequest {
        user_id: WireIdentifier::numeric(ALICE),
        username: None,
        status: Some(status.as_code()),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    let unrelated = UpdateUserResolvedRequest {
        username: Some(name("alicia")),
        status: None,
        ..status(UserStatus::Active)
    };

    harness.commit(ROOT_CALLER, Operation::UpdateUserResolved, &unrelated);
    let renamed = harness.user(ALICE);
    let deactivation = harness.commit(
        ROOT_CALLER,
        Operation::UpdateUserResolved,
        &status(UserStatus::Inactive),
    );
    let deactivated_at = harness.last_op();
    let inactive_rename = UpdateUserResolvedRequest {
        username: Some(name("alicja")),
        status: None,
        ..status(UserStatus::Active)
    };
    let inactive_patch =
        harness.commit(ROOT_CALLER, Operation::UpdateUserResolved, &inactive_rename);
    let inactive_revision = harness.user(ALICE).access_revision;
    harness.commit(
        ROOT_CALLER,
        Operation::UpdateUserResolved,
        &status(UserStatus::Active),
    );
    let reactivated_at = harness.last_op();
    let stale = harness.commit_register(
        CLIENT_A,
        ALICE,
        CredentialProof::account(before.created_at.as_micros(), before.access_revision),
    );

    assert!(decoded(&deactivation).iter().any(|record| matches!(record, WireMetadataChange::PersonalAccessTokenDeleted(body) if body.name == name("build"))));
    let token = harness.commit_register(
        CLIENT_B,
        ALICE,
        CredentialProof::token(before.created_at.as_micros(), token_id),
    );
    assert_eq!(token, NO_CHANGES);
    assert!(!harness.client_table.borrow().contains(CLIENT_B));
    assert_eq!(renamed.access_revision, before.access_revision);
    assert_eq!(inactive_revision, deactivated_at);
    assert!(
        !decoded(&inactive_patch).iter().any(|record| matches!(
            record,
            WireMetadataChange::SessionClosed(_)
                | WireMetadataChange::PersonalAccessTokenDeleted(_)
        )),
        "a patch of an inactive user revokes nothing"
    );
    assert_eq!(harness.user(ALICE).access_revision, reactivated_at);
    assert_eq!(stale, NO_CHANGES);
    assert!(!harness.client_table.borrow().contains(CLIENT_A));
}

#[test]
fn given_session_deleting_its_own_token_when_restoring_the_table_should_keep_the_receipt() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &CreatePersonalAccessTokenRequest {
            user_id: ALICE,
            name: name("ci"),
            expiry: 0,
            token_hash: [b'c'; PAT_TOKEN_HASH_BYTES],
        },
    );
    let alice = harness.user(ALICE);
    let token = harness.token_id(ALICE, "ci");
    harness.commit_register(
        CLIENT_A,
        ALICE,
        CredentialProof::token(alice.created_at.as_micros(), token),
    );
    let session = harness
        .client_table
        .borrow()
        .get_epoch(CLIENT_A)
        .expect("live");
    let caller = Caller {
        client: CLIENT_A,
        user_id: ALICE,
        session,
    };

    harness.commit(
        caller,
        Operation::DeletePersonalAccessToken,
        &DeletePersonalAccessTokenRequest {
            user_id: ALICE,
            name: name("ci"),
            only_if_expired: false,
        },
    );

    let ended_at = harness.last_op();
    let table = harness.client_table.borrow();
    assert_eq!(
        table
            .active_sessions()
            .filter(|(client, ..)| *client == CLIENT_A)
            .count(),
        0
    );
    let reply = table
        .get_reply(CLIENT_A)
        .expect("receipt retained")
        .header();
    assert_eq!(
        (reply.operation, reply.commit),
        (Operation::DeletePersonalAccessToken, ended_at)
    );
    let restored = ClientTable::from_snapshot(table.to_snapshot()).expect("the receipt restores");
    assert_eq!(restored.token_id(CLIENT_A), token);
    let transferred = ClientTable::decode(&table.encode()).expect("the receipt transfers");
    assert_eq!(transferred.token_id(CLIENT_A), token);
}

#[test]
fn given_two_sessions_when_one_changes_its_own_password_should_keep_it_and_end_the_other() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let submitter = harness.register(CLIENT_A, ALICE);
    let other = harness.register(CLIENT_B, ALICE);
    let alice = harness.user(ALICE);
    let caller = Caller {
        client: CLIENT_A,
        user_id: ALICE,
        session: submitter,
    };

    let changed = harness.commit(
        caller,
        Operation::ChangePassword,
        &ChangePasswordRequest {
            user_id: WireIdentifier::numeric(ALICE),
            access_revision: alice.access_revision,
            keep_session: true,
            password_hash: "new-hash".to_owned(),
        },
    );

    let key = WireUserKey::from(&alice);
    assert_eq!(
        decoded(&changed),
        [
            WireMetadataChange::UserPasswordChanged(WireUserIdentityBody {
                key,
                username: name("alice"),
            }),
            WireMetadataChange::SessionClosed(WireSessionClosedBody {
                user: key,
                client_id: CLIENT_B,
                session: other,
                reason: WireSessionClosedReason::Revoked,
            }),
        ]
    );
    assert_eq!(
        harness
            .client_table
            .borrow()
            .active_sessions()
            .filter(|(_, user_id, _)| *user_id == ALICE)
            .collect::<Vec<_>>(),
        [(CLIENT_A, ALICE, submitter)]
    );
}

#[test]
fn given_a_token_session_when_the_password_changes_should_end_it_and_keep_the_token() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &CreatePersonalAccessTokenRequest {
            user_id: ALICE,
            name: name("ci"),
            expiry: 0,
            token_hash: [b'c'; PAT_TOKEN_HASH_BYTES],
        },
    );
    let alice = harness.user(ALICE);
    let token = CredentialProof::token(alice.created_at.as_micros(), harness.token_id(ALICE, "ci"));
    harness.commit_register(CLIENT_A, ALICE, token);

    harness.commit(
        ROOT_CALLER,
        Operation::ChangePassword,
        &ChangePasswordRequest {
            user_id: WireIdentifier::numeric(ALICE),
            access_revision: alice.access_revision,
            keep_session: true,
            password_hash: "new-hash".to_owned(),
        },
    );

    assert_eq!(harness.client_table.borrow().get_epoch(CLIENT_A), None);
    assert_eq!(harness.token_id(ALICE, "ci"), token.token_id);
    harness.commit_register(CLIENT_B, ALICE, token);
    assert!(
        harness.client_table.borrow().get_epoch(CLIENT_B).is_some(),
        "the token opens a new session after the change"
    );
}

#[test]
fn given_http_self_rotation_when_checkpointing_should_retain_its_receipt_and_end_its_session() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let session = harness.register(CLIENT_A, ALICE);
    let caller = Caller {
        client: CLIENT_A,
        user_id: ALICE,
        session,
    };
    let account = harness.user(ALICE);
    harness.commit(
        caller,
        Operation::ChangePassword,
        &ChangePasswordRequest {
            user_id: WireIdentifier::numeric(ALICE),
            access_revision: account.access_revision,
            keep_session: false,
            password_hash: "new-hash".to_owned(),
        },
    );
    let table = harness.client_table.borrow();
    for restored in [
        ClientTable::from_snapshot(table.to_snapshot()).expect("the checkpoint restores"),
        ClientTable::decode(&table.encode()).expect("the transfer decodes"),
    ] {
        assert_eq!(restored.get_epoch(CLIENT_A), None);
        assert_eq!(
            restored
                .get_reply(CLIENT_A)
                .expect("the receipt of the change")
                .header()
                .operation,
            Operation::ChangePassword
        );
    }
}
