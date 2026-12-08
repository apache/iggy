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
fn given_created_user_when_applying_should_record_permissions_matching_get_user() {
    let harness = Harness::new();
    for stream_name in ["orders", "audit", "billing"] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreateStream,
            &create_stream(stream_name),
        );
    }

    let committed = harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", Some(stream_grants(&[2, 1]))),
    );

    let user = harness.user(ALICE);
    assert_eq!(
        decoded(&committed),
        [WireMetadataChange::UserCreated(WireUserBody {
            key: WireUserKey::from(&user),
            username: name("alice"),
            status: UserStatus::Active.as_code(),
            permissions: user.permissions.as_deref().map(permissions_to_wire),
            options: read_projection(OptionsScope::User, &user.options),
        })]
    );
}

#[test]
fn given_user_patches_when_applying_should_record_only_changed_values() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let patch = |username: &str, status: UserStatus| UpdateUserResolvedRequest {
        user_id: WireIdentifier::numeric(ALICE),
        username: Some(WireName::new(username).expect("valid name")),
        status: Some(status.as_code()),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };

    let equal = harness.commit(
        ROOT_CALLER,
        Operation::UpdateUserResolved,
        &patch("alice", UserStatus::Active),
    );
    let renamed = harness.commit(
        ROOT_CALLER,
        Operation::UpdateUserResolved,
        &patch("alicia", UserStatus::Active),
    );

    assert_eq!(equal, NO_CHANGES);
    assert_eq!(
        decoded(&renamed),
        [WireMetadataChange::UserUpdated(
            user_body(&harness.user(ALICE)).expect("valid user")
        )]
    );
}

#[test]
fn given_deactivated_user_with_member_when_applying_should_record_update_session_closed_then_member_left()
 {
    let harness = Harness::with_group(1);
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let session = harness.register(CLIENT_A, ALICE);
    harness.join(CLIENT_A, session);
    let alice = WireUserKey::from(&harness.user(ALICE));

    let committed = harness.commit(
        ROOT_CALLER,
        Operation::UpdateUserResolved,
        &UpdateUserResolvedRequest {
            user_id: WireIdentifier::numeric(ALICE),
            username: None,
            status: Some(UserStatus::Inactive.as_code()),
            explicit_options: WireOptions::empty(),
            derived_options: WireOptions::empty(),
        },
    );

    let records = decoded(&committed);
    assert_eq!(records.len(), 3);
    assert!(matches!(&records[0], WireMetadataChange::UserUpdated(body)
        if body.status == UserStatus::Inactive.as_code()));
    assert_eq!(
        records[1],
        WireMetadataChange::SessionClosed(WireSessionClosedBody {
            user: alice,
            client_id: CLIENT_A,
            session,
            reason: WireSessionClosedReason::Revoked,
        })
    );
    assert!(
        matches!(&records[2], WireMetadataChange::ConsumerGroupMemberLeft(body)
        if body.client_id == CLIENT_A && body.reason == WireMemberLeftReason::SessionEnded)
    );
    assert_eq!(actors(&committed), [Some(ROOT), Some(ROOT), Some(ROOT)]);
}

#[test]
fn given_deleted_user_with_sessions_when_applying_should_close_each_session_in_client_order() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let second = harness.register(CLIENT_B, ALICE);
    let first = harness.register(CLIENT_A, ALICE);
    let alice = WireUserKey::from(&harness.user(ALICE));

    let committed = harness.commit(
        ROOT_CALLER,
        Operation::DeleteUser,
        &DeleteUserRequest {
            user_id: WireIdentifier::numeric(ALICE),
        },
    );

    let closed = |client_id, session| {
        WireMetadataChange::SessionClosed(WireSessionClosedBody {
            user: alice,
            client_id,
            session,
            reason: WireSessionClosedReason::Revoked,
        })
    };
    let records = decoded(&committed);
    assert!(matches!(&records[0], WireMetadataChange::UserDeleted(_)));
    assert_eq!(
        records[1..],
        [closed(CLIENT_A, first), closed(CLIENT_B, second)]
    );
    assert_eq!(actors(&committed), [Some(ROOT); 3]);
}

#[test]
fn given_deleted_user_and_changed_password_when_applying_should_record_identity_only() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let alice = harness.user(ALICE);
    let identity = WireUserIdentityBody {
        key: WireUserKey::from(&alice),
        username: name("alice"),
    };
    let change_password = |password_hash: &str| ChangePasswordRequest {
        user_id: WireIdentifier::numeric(ALICE),
        access_revision: alice.access_revision,
        keep_session: true,
        password_hash: password_hash.to_owned(),
    };

    let refused = harness.commit(ROOT_CALLER, Operation::ChangePassword, &change_password(""));
    let changed = harness.commit(
        ROOT_CALLER,
        Operation::ChangePassword,
        &change_password("new-hash"),
    );
    let deleted = harness.commit(
        ROOT_CALLER,
        Operation::DeleteUser,
        &DeleteUserRequest {
            user_id: WireIdentifier::numeric(ALICE),
        },
    );

    assert_eq!(refused, NO_CHANGES);
    assert_eq!(
        decoded(&changed),
        [WireMetadataChange::UserPasswordChanged(identity.clone())]
    );
    assert_eq!(
        decoded(&deleted),
        [WireMetadataChange::UserDeleted(identity)]
    );
    assert!(!contains(&changed[0].body, b"new-hash"));
}

#[test]
fn given_permission_replacements_when_applying_should_record_only_a_different_set() {
    let harness = Harness::new();
    for stream_name in ["orders", "audit", "billing"] {
        harness.commit(
            ROOT_CALLER,
            Operation::CreateStream,
            &create_stream(stream_name),
        );
    }
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", Some(stream_grants(&[1]))),
    );
    let replace = |permissions: Option<WirePermissions>| UpdatePermissionsRequest {
        user_id: WireIdentifier::numeric(ALICE),
        permissions,
    };

    let equal = harness.commit(
        ROOT_CALLER,
        Operation::UpdatePermissions,
        &replace(Some(stream_grants(&[1]))),
    );
    let changed = harness.commit(
        ROOT_CALLER,
        Operation::UpdatePermissions,
        &replace(Some(stream_grants(&[1, 2]))),
    );

    let alice = harness.user(ALICE);
    assert_eq!(equal, NO_CHANGES);
    assert_eq!(
        decoded(&changed),
        [WireMetadataChange::UserPermissionsUpdated(
            WireUserPermissionsBody {
                key: WireUserKey::from(&alice),
                username: name("alice"),
                permissions: alice.permissions.as_deref().map(permissions_to_wire),
                reason: WirePermissionsUpdatedReason::Updated,
            }
        )]
    );
}

#[test]
fn given_personal_access_tokens_when_created_and_deleted_should_record_names_without_secrets() {
    let harness = Harness::new();
    let root = harness.user(ROOT);
    let token_hash = [b'f'; PAT_TOKEN_HASH_BYTES];
    let create = |name: &str, expiry: u64| CreatePersonalAccessTokenRequest {
        user_id: ROOT,
        name: WireName::new(name).expect("valid name"),
        expiry,
        token_hash,
    };
    let delete = |name: &str, only_if_expired: bool| DeletePersonalAccessTokenRequest {
        user_id: ROOT,
        name: WireName::new(name).expect("valid name"),
        only_if_expired,
    };

    let created = harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &create("ci", 0),
    );
    let renewed_skip = harness.commit(
        SERVER,
        Operation::DeletePersonalAccessToken,
        &delete("ci", true),
    );
    let deleted = harness.commit(
        ROOT_CALLER,
        Operation::DeletePersonalAccessToken,
        &delete("ci", false),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreatePersonalAccessToken,
        &create("short", 1),
    );
    let expired = harness.commit_bytes(
        SERVER,
        Operation::DeletePersonalAccessToken,
        &delete("short", true).to_bytes(),
        |header| header.timestamp += 10_000_000_000,
    );

    assert_eq!(
        decoded(&created),
        [WireMetadataChange::PersonalAccessTokenCreated(
            WireTokenBody {
                user: WireUserKey::from(&root),
                name: name("ci"),
                expiry: 0,
            }
        )]
    );
    assert!(!contains(&created[0].body, &token_hash));
    assert_eq!(renewed_skip, NO_CHANGES, "a token that never expires stays");
    assert_eq!(
        decoded(&deleted),
        [WireMetadataChange::PersonalAccessTokenDeleted(
            WireTokenDeletedBody {
                user: WireUserKey::from(&root),
                name: name("ci"),
                reason: WireTokenDeletedReason::Deleted,
            }
        )]
    );
    assert_eq!(
        decoded(&expired),
        [WireMetadataChange::PersonalAccessTokenDeleted(
            WireTokenDeletedBody {
                user: WireUserKey::from(&root),
                name: name("short"),
                reason: WireTokenDeletedReason::Expired,
            }
        )]
    );
    assert_eq!(actors(&expired), [None]);
}
