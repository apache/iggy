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
use iggy_binary_protocol::primitives::permissions::{WireStreamPermissions, WireTopicPermissions};
use iggy_common::wire_conversions::resource_options_to_wire;
use iggy_common::{HeaderKey, HeaderValue, IggyError, OptionKey, OptionValue, OptionsProvenance};

#[test]
fn create_pat_request_roundtrip_preserves_user_id() {
    let request = CreatePersonalAccessTokenRequest {
        user_id: 7,
        name: WireName::new("api-token").unwrap(),
        expiry: 3600,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    };

    let bytes = request.to_bytes();
    let (decoded, consumed) = CreatePersonalAccessTokenRequest::decode(&bytes).unwrap();

    assert_eq!(consumed, bytes.len());
    assert_eq!(decoded, request);
}

#[test]
fn delete_pat_request_roundtrip_preserves_user_id() {
    let request = DeletePersonalAccessTokenRequest {
        user_id: 11,
        name: WireName::new("staging").unwrap(),
        only_if_expired: true,
    };

    let bytes = request.to_bytes();
    let (decoded, consumed) = DeletePersonalAccessTokenRequest::decode(&bytes).unwrap();

    assert_eq!(consumed, bytes.len());
    assert_eq!(decoded, request);
}

#[test]
fn given_a_token_request_short_of_its_hash_when_decoding_should_report_the_missing_bytes() {
    // The user id, the name "api-token" with its length byte and the
    // expiry take 4, 10 and 8 bytes.
    const HASH_AT: usize = 22;
    let request = CreatePersonalAccessTokenRequest {
        user_id: 7,
        name: WireName::new("api-token").unwrap(),
        expiry: 3600,
        token_hash: std::array::from_fn(|index| u8::try_from(index).unwrap()),
    };
    let mut bytes = request.to_bytes().to_vec();

    for have in [0, 63] {
        assert_eq!(
            CreatePersonalAccessTokenRequest::decode(&bytes[..HASH_AT + have]),
            Err(iggy_binary_protocol::WireError::UnexpectedEof {
                offset: HASH_AT,
                need: 64,
                have,
            })
        );
    }
    bytes.push(0xFF);
    assert_eq!(
        CreatePersonalAccessTokenRequest::decode(&bytes),
        Ok((request, HASH_AT + 64))
    );
}

#[test]
fn given_a_password_change_when_decoding_should_consume_exactly_its_bytes() {
    // A numeric id takes 6 bytes, the revision 8, the flag and the hash
    // length 1 each and the hash 13.
    const LENGTH: usize = 29;
    let request = ChangePasswordRequest {
        user_id: WireIdentifier::numeric(3),
        access_revision: 0x0102_0304_0506_0708,
        keep_session: true,
        password_hash: "argon2id-hash".to_owned(),
    };
    let mut bytes = request.to_bytes().to_vec();
    bytes.push(0xFF);

    assert_eq!(ChangePasswordRequest::decode(&bytes), Ok((request, LENGTH)));
    for length in 0..LENGTH {
        assert!(ChangePasswordRequest::decode(&bytes[..length]).is_err());
    }
}

#[test]
fn pat_apply_uses_authenticated_user_id() {
    let mut users = UsersInner::new();
    let create = CreatePersonalAccessTokenRequest {
        user_id: 5,
        name: WireName::new("deploy").unwrap(),
        expiry: 0,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    };
    create.apply(&mut users, IggyTimestamp::now());

    assert!(users.personal_access_tokens.contains_key(&5));
    assert!(!users.personal_access_tokens.contains_key(&0));
    let token = users.personal_access_tokens[&5]
        .get("deploy")
        .expect("token should be stored under the authenticated user");
    assert_eq!(token.user_id, 5);

    let delete = DeletePersonalAccessTokenRequest {
        user_id: 5,
        name: WireName::new("deploy").unwrap(),
        only_if_expired: false,
    };
    delete.apply(&mut users, IggyTimestamp::now());

    assert!(users.personal_access_tokens[&5].is_empty());
    assert!(users.personal_access_token_index.is_empty());
}

#[test]
fn pat_count_of_tracks_create_and_delete() {
    let mut users = UsersInner::new();
    assert_eq!(users.pat_count_of(9), 0);

    for (name, hash_byte) in [("first", b'a'), ("second", b'b')] {
        CreatePersonalAccessTokenRequest {
            user_id: 9,
            name: WireName::new(name).unwrap(),
            expiry: 0,
            token_hash: [hash_byte; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::now());
    }
    assert_eq!(users.pat_count_of(9), 2);
    assert_eq!(users.pat_count_of(1), 0, "count is scoped per user");

    DeletePersonalAccessTokenRequest {
        user_id: 9,
        name: WireName::new("first").unwrap(),
        only_if_expired: false,
    }
    .apply(&mut users, IggyTimestamp::now());
    assert_eq!(users.pat_count_of(9), 1);
}

#[test]
fn given_expiry_past_the_end_of_the_clock_when_creating_token_should_refuse_it() {
    let mut users = UsersInner::new();
    let now = IggyTimestamp::now();
    for expiry in [u64::MAX - now.as_micros() + 1, 0xFFFF_FFFF_0000_0000] {
        let reply = CreatePersonalAccessTokenRequest {
            user_id: 4,
            name: WireName::new("far").unwrap(),
            expiry,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, now);

        assert_eq!(
            reply.code,
            u32::from(CreatePersonalAccessTokenResult::InvalidExpiry)
        );
    }
    assert_eq!(users.pat_count_of(4), 0);
    assert!(users.personal_access_token_index.is_empty());
    assert!(users.personal_access_token_expiry_index.is_empty());
}

#[test]
fn delete_keeps_expiry_index_in_sync() {
    let mut users = UsersInner::new();
    // Created at the epoch with a 1-unit expiry: a `Some(expiry_at)`, so
    // it lands in the expiry index (a never-expiring token would not).
    CreatePersonalAccessTokenRequest {
        user_id: 7,
        name: WireName::new("ci").unwrap(),
        expiry: 1,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    }
    .apply(&mut users, IggyTimestamp::zero());
    assert_eq!(users.personal_access_token_expiry_index.len(), 1);

    DeletePersonalAccessTokenRequest {
        user_id: 7,
        name: WireName::new("ci").unwrap(),
        only_if_expired: false,
    }
    .apply(&mut users, IggyTimestamp::zero());
    assert!(users.personal_access_token_expiry_index.is_empty());
}

#[test]
fn given_credential_proofs_when_checking_should_accept_only_the_current_account_and_live_tokens() {
    const CREATED_AT: u64 = 50;
    const REVISION: u64 = 5;
    const TOKEN_ID: u64 = 6;
    let mut users = UsersInner::new();
    users.apply_context.metadata_op = REVISION;
    let create = |username: &str| CreateUserRequest {
        username: WireName::new(username).unwrap(),
        password: "hash".to_owned(),
        status: UserStatus::Active.as_code(),
        permissions: None,
        options: WireOptions::empty(),
    };
    create("alice").apply(&mut users, IggyTimestamp::from(CREATED_AT));
    users.apply_context.metadata_op = TOKEN_ID;
    // Expires at 60 + 1000 micros.
    CreatePersonalAccessTokenRequest {
        user_id: 0,
        name: WireName::new("ci").unwrap(),
        expiry: 1_000,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    }
    .apply(&mut users, IggyTimestamp::from(60));
    users.apply_context.metadata_op = 7;
    create("bob").apply(&mut users, IggyTimestamp::from(70));
    let account = CredentialProof::account(CREATED_AT, REVISION);
    let token = CredentialProof::token(CREATED_AT, TOKEN_ID);

    for (user_id, proof, now, accepted) in [
        (0, account, 0, true),
        (0, token, 1_059, true),
        (0, token, 1_060, false),
        (
            0,
            CredentialProof {
                access_revision: REVISION,
                ..token
            },
            100,
            true,
        ),
        (
            0,
            CredentialProof::account(CREATED_AT, REVISION - 1),
            0,
            false,
        ),
        (
            0,
            CredentialProof::account(CREATED_AT + 1, REVISION),
            0,
            false,
        ),
        (
            0,
            CredentialProof::token(CREATED_AT, TOKEN_ID + 1),
            0,
            false,
        ),
        (
            0,
            CredentialProof {
                user_created_at: CREATED_AT,
                access_revision: 0,
                token_id: 0,
            },
            0,
            false,
        ),
        (1, CredentialProof::token(70, TOKEN_ID), 0, false),
    ] {
        assert_eq!(
            users.accepts_credential_at(user_id, &proof, IggyTimestamp::from(now)),
            accepted,
            "user {user_id} with {proof:?} at {now}"
        );
    }

    let restored = UsersInner::inner_from_snapshot(Users::from(users.clone()).to_snapshot());
    assert_eq!(restored.token_id_of(0, "ci"), Some(TOKEN_ID));
    assert_eq!(
        restored.items.get(0).map(|user| user.access_revision),
        Some(REVISION)
    );
    assert!(restored.accepts_credential_at(0, &token, IggyTimestamp::from(100)));
    assert!(restored.accepts_credential_at(0, &account, IggyTimestamp::from(100)));
}

#[test]
fn given_multiple_token_owners_when_checkpointing_should_encode_a_stable_order() {
    let mut users = UsersInner::new();
    for owner in 0..16u32 {
        users.apply_context.metadata_op = u64::from(owner) + 1;
        create_user(&mut users, &format!("owner-{owner}"));
    }
    for owner in (0..16u32).rev() {
        for suffix in (1..=8u32).rev() {
            users.apply_context.metadata_op = u64::from(16 + owner * 8 + suffix);
            CreatePersonalAccessTokenRequest {
                user_id: owner,
                name: WireName::new(format!("token-{suffix}")).unwrap(),
                expiry: 0,
                token_hash: format!("{:064x}", users.apply_context.metadata_op)
                    .as_bytes()
                    .try_into()
                    .unwrap(),
            }
            .apply(&mut users, IggyTimestamp::from(1));
        }
    }
    let snapshot = Users::from(users).to_snapshot();
    assert!(
        snapshot
            .personal_access_tokens
            .iter()
            .map(|(owner, _)| owner)
            .is_sorted()
    );
    for (_, tokens) in snapshot.personal_access_tokens {
        assert!(tokens.iter().map(|(name, _)| name).is_sorted());
    }
}

#[test]
fn given_token_lifecycle_when_indexing_names_should_follow_every_change_and_restore() {
    let mut users = UsersInner::new();
    users.apply_context.metadata_op = 1;
    create_user(&mut users, "alice");
    let token = |name: &str| CreatePersonalAccessTokenRequest {
        user_id: 0,
        name: WireName::new(name).unwrap(),
        expiry: 0,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    };
    let names = |users: &UsersInner| {
        users
            .personal_access_token_name_index
            .keys()
            .map(|(user_id, name)| (*user_id, name.to_string()))
            .collect::<Vec<_>>()
    };
    for (op, name) in [(2, "ci"), (3, "build")] {
        users.apply_context.metadata_op = op;
        token(name).apply(&mut users, IggyTimestamp::zero());
    }
    let snapshot = Users::from(users.clone()).to_snapshot();
    snapshot.validate_credential_ids(3).unwrap();
    let restored = UsersInner::inner_from_snapshot(snapshot);
    assert_eq!(restored.token_id_of(0, "ci"), Some(2));
    assert_eq!(restored.token_id_of(0, "build"), Some(3));

    DeletePersonalAccessTokenRequest {
        user_id: 0,
        name: WireName::new("ci").unwrap(),
        only_if_expired: false,
    }
    .apply(&mut users, IggyTimestamp::zero());
    assert_eq!(names(&users), [(0, "build".to_owned())]);

    let restored = UsersInner::inner_from_snapshot(Users::from(users.clone()).to_snapshot());
    assert_eq!(names(&restored), names(&users));
    assert_eq!(restored.token_id_of(0, "build"), Some(3));

    users.remove_personal_access_tokens(0);
    assert_eq!(names(&users), [] as [(UserId, String); 0]);
}

#[test]
fn given_a_token_with_a_broken_identity_when_validating_credential_ids_should_refuse_the_snapshot()
{
    const CHECKPOINT_OP: u64 = 3;
    let mut users = UsersInner::new();
    users.apply_context.metadata_op = 1;
    create_user(&mut users, "alice");
    create_user(&mut users, "bob");
    for (op, user_id, fill) in [(2, 0, b'a'), (CHECKPOINT_OP, 1, b'b')] {
        users.apply_context.metadata_op = op;
        let reply = CreatePersonalAccessTokenRequest {
            user_id,
            name: WireName::new("ci").unwrap(),
            expiry: 0,
            token_hash: [fill; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::zero());
        assert_eq!(reply.code, 0);
    }
    let snapshot = Users::from(users).to_snapshot();
    snapshot.validate_credential_ids(CHECKPOINT_OP).unwrap();

    let edited = |owner: usize, edit: fn(&mut PersonalAccessTokenSnapshot)| {
        let mut edited = snapshot.clone();
        edit(&mut edited.personal_access_tokens[owner].1[0].1);
        edited
    };
    for (edited, rule) in [
        (
            edited(0, |token| token.user_id = 1),
            "a token of another owner",
        ),
        (
            edited(0, |token| token.name = "build".to_owned()),
            "a token under another name",
        ),
        (
            edited(1, |token| token.id = CHECKPOINT_OP + 1),
            "an id past the checkpoint",
        ),
        (edited(1, |token| token.id = 2), "the id of another token"),
    ] {
        assert!(
            matches!(
                edited.validate_credential_ids(CHECKPOINT_OP),
                Err(SnapshotError::InvalidState(
                    "invalid personal access token identity"
                ))
            ),
            "{rule}"
        );
    }
}

#[test]
fn expiry_gated_delete_skips_token_until_expired() {
    let mut users = UsersInner::new();
    // Created at the epoch with a 1-unit expiry, so it lands in the expiry
    // index with a `Some(expiry_at)` just after the epoch.
    CreatePersonalAccessTokenRequest {
        user_id: 3,
        name: WireName::new("foo").unwrap(),
        expiry: 1,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    }
    .apply(&mut users, IggyTimestamp::zero());

    // Gated delete stamped at the epoch: the token's expiry is still in the
    // future relative to this prepare, so the cleaner-style delete is a
    // no-op. Models a fresh recreate racing the cleaner.
    DeletePersonalAccessTokenRequest {
        user_id: 3,
        name: WireName::new("foo").unwrap(),
        only_if_expired: true,
    }
    .apply(&mut users, IggyTimestamp::zero());
    assert!(users.personal_access_tokens[&3].contains_key("foo"));
    assert_eq!(users.personal_access_token_expiry_index.len(), 1);

    // Gated delete stamped now (>> the epoch+1 expiry): genuinely expired,
    // so it is removed and the indices stay in sync.
    DeletePersonalAccessTokenRequest {
        user_id: 3,
        name: WireName::new("foo").unwrap(),
        only_if_expired: true,
    }
    .apply(&mut users, IggyTimestamp::now());
    assert!(users.personal_access_tokens[&3].is_empty());
    assert!(users.personal_access_token_expiry_index.is_empty());
    assert!(users.personal_access_token_index.is_empty());
}

#[test]
fn expired_personal_access_tokens_collects_only_expired() {
    let mut users = UsersInner::new();
    // Created at the epoch with a 1-unit expiry: expired relative to now.
    for (user_id, name, fill) in [(5u32, "expired", b'a'), (9u32, "stale", b'b')] {
        CreatePersonalAccessTokenRequest {
            user_id,
            name: WireName::new(name).unwrap(),
            expiry: 1,
            token_hash: [fill; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::zero());
    }
    // expiry 0 -> ServerDefault -> no expiry_at, so never collected as expired.
    CreatePersonalAccessTokenRequest {
        user_id: 5,
        name: WireName::new("forever").unwrap(),
        expiry: 0,
        token_hash: [b'c'; PAT_TOKEN_HASH_BYTES],
    }
    .apply(&mut users, IggyTimestamp::zero());

    let mut expired = users.expired_personal_access_tokens(IggyTimestamp::now());
    expired.sort();
    assert_eq!(
        expired,
        vec![(5, Arc::from("expired")), (9, Arc::from("stale"))]
    );
}

#[test]
fn personal_access_tokens_of_lists_only_callers_sorted_by_name() {
    let mut users = UsersInner::new();
    // Insertion order deliberately not name order; a token for user 9
    // proves the listing is caller-scoped.
    for (user_id, name, expiry, fill) in [
        (5u32, "zeta", 0u64, b'a'),
        (5u32, "alpha", 1, b'b'),
        (9u32, "other", 0, b'c'),
    ] {
        CreatePersonalAccessTokenRequest {
            user_id,
            name: WireName::new(name).unwrap(),
            expiry,
            token_hash: [fill; PAT_TOKEN_HASH_BYTES],
        }
        .apply(&mut users, IggyTimestamp::zero());
    }

    let tokens = users.personal_access_tokens_of(5);
    let names: Vec<&str> = tokens.iter().map(|(name, _)| name.as_ref()).collect();
    assert_eq!(names, ["alpha", "zeta"], "own tokens only, sorted by name");
    assert!(
        tokens[0].1.is_some(),
        "expiring token must carry its expiry_at"
    );
    assert!(
        tokens[1].1.is_none(),
        "never-expiring token must carry no expiry_at"
    );
    assert!(
        users.personal_access_tokens_of(42).is_empty(),
        "a user without tokens lists empty"
    );
}

/// User ids come from `items.insert`, and the free list is not part of
/// `UsersSnapshot`, so the next `CreateUser` id depended on local delete
/// order rather than committed state. A restored replica would hand a
/// different id to the same log entry, forking the users table and every
/// permission keyed off it.
#[test]
fn given_descending_deletes_when_round_tripping_a_snapshot_should_keep_the_next_user_id() {
    let mut users = UsersInner::new();
    for username in ["alpha", "bravo", "charlie", "delta"] {
        create_user(&mut users, username);
    }
    // Key 0 is the protected root user, so holes go above it. The highest
    // key stays occupied, or the holes are trailing and a rebuild agrees.
    let keys: Vec<usize> = users.items.iter().map(|(key, _)| key).collect();
    let last = keys.len() - 1;
    for user_id in [keys[last - 1], keys[last - 2]] {
        let request = DeleteUserRequest {
            user_id: WireIdentifier::numeric(u32::try_from(user_id).unwrap()),
        };
        assert_eq!(
            StateHandler::apply(&request, &mut users, IggyTimestamp::now()).code,
            0,
            "user {user_id} must delete"
        );
    }
    let before = users.items.vacant_key();

    let snapshot = Users::from(users.clone()).to_snapshot();
    let restored = UsersInner::inner_from_snapshot(snapshot);

    assert_eq!(
        restored.items.vacant_key(),
        before,
        "the id the next CreateUser is assigned must not depend on whether \
         a snapshot was restored in between"
    );
}

fn create_user(users: &mut UsersInner, username: &str) {
    let request = CreateUserRequest {
        username: WireName::new(username).unwrap(),
        password: "hash".to_owned(),
        status: 1,
        permissions: None,
        options: WireOptions::empty(),
    };
    let apply = StateHandler::apply(&request, users, IggyTimestamp::now());
    assert_eq!(apply.code, 0);
}

#[test]
fn given_unknown_critical_key_when_apply_create_user_should_store_it_without_echoing_options() {
    let mut options = ResourceOptions::new();
    options.insert(
        HeaderKey::from(OptionKey::CriticalKeys),
        OptionValue::explicit(HeaderValue::try_from("a_future_key").unwrap()),
    );
    options.insert(
        HeaderKey::try_from("a_future_key").unwrap(),
        OptionValue::explicit(HeaderValue::from(7u64)),
    );
    let request = CreateUserRequest {
        username: WireName::new("alice").unwrap(),
        password: "hash".to_owned(),
        status: 1,
        permissions: None,
        options: resource_options_to_wire(&options, OptionsProvenance::All).unwrap(),
    };
    let mut users = UsersInner::new();

    let apply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());

    assert_eq!(apply.code, 0);
    assert_eq!(users.items.get(0).unwrap().options, options);
    let (reply, _) = UserDetailsResponse::decode(&apply.body).unwrap();
    assert_eq!(
        (reply.user.options, reply.user.derived_options),
        (WireOptions::empty(), WireOptions::empty())
    );
}

#[test]
fn given_duplicate_username_when_apply_create_user_should_return_user_already_exists() {
    let mut users = UsersInner::new();
    create_user(&mut users, "alice");
    let request = CreateUserRequest {
        username: WireName::new("alice").unwrap(),
        password: "hash".to_owned(),
        status: 1,
        permissions: None,
        options: WireOptions::empty(),
    };
    let apply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());
    assert_eq!(apply.code, u32::from(CreateUserResult::UserAlreadyExists));
    assert!(apply.body.is_empty());
}

#[test]
fn given_missing_user_when_apply_delete_user_should_return_user_not_found() {
    let mut users = UsersInner::new();
    let request = DeleteUserRequest {
        user_id: WireIdentifier::numeric(999),
    };
    let apply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());
    assert_eq!(apply.code, u32::from(DeleteUserResult::UserNotFound));
}

#[test]
fn given_root_user_when_apply_delete_user_should_reject_and_keep_root() {
    // Replicated root creation takes the first slab slot, id 0.
    // Deleting it must be rejected in-apply, or
    // a later `CreateUser` would reclaim slot 0 and inherit the RBAC gate's
    // `user_id == 0` root short-circuit.
    let mut users = UsersInner::new();
    let root_id = create_user_with(&mut users, "iggy", None);
    assert_eq!(root_id, DEFAULT_ROOT_USER_ID, "root takes slab id 0");

    let delete_root = DeleteUserRequest {
        user_id: WireIdentifier::numeric(root_id),
    };
    let reply = StateHandler::apply(&delete_root, &mut users, IggyTimestamp::now());
    assert_eq!(reply.code, u32::from(DeleteUserResult::CannotDeleteUser));
    assert!(
        users.items.contains(root_id as usize),
        "root must survive a delete attempt"
    );

    // A non-root user (slab id 1) stays deletable: the guard is scoped to
    // root, so there is no over-block regression.
    let alice_id = create_user_with(&mut users, "alice", None);
    assert_ne!(alice_id, DEFAULT_ROOT_USER_ID);
    let delete_alice = DeleteUserRequest {
        user_id: WireIdentifier::numeric(alice_id),
    };
    let reply = StateHandler::apply(&delete_alice, &mut users, IggyTimestamp::now());
    assert_eq!(reply.code, 0, "non-root deletion still succeeds");
    assert!(!users.items.contains(alice_id as usize));
}

#[test]
fn given_root_user_when_apply_update_permissions_should_reject_and_keep_grants() {
    // Replicated root creation occupies slab id 0. Its
    // permissions must be immutable in-apply, or a delegated manage_users
    // admin could tamper with root's grants.
    let mut users = UsersInner::new();
    let mut root_global = empty_global();
    root_global.manage_servers = true;
    root_global.poll_messages = true;
    let root_id = create_user_with(
        &mut users,
        "iggy",
        Some(WirePermissions {
            global: root_global,
            streams: Vec::new(),
        }),
    );
    assert_eq!(root_id, DEFAULT_ROOT_USER_ID, "root takes slab id 0");
    assert!(users.permissioner.poll_messages(root_id, 1, 1).is_ok());

    // Attempt to strip root's grants: rejected, nothing mutates.
    let strip = UpdatePermissionsRequest {
        user_id: WireIdentifier::numeric(root_id),
        permissions: None,
    };
    let reply = StateHandler::apply(&strip, &mut users, IggyTimestamp::now());
    assert_eq!(
        reply.code,
        u32::from(UpdatePermissionsResult::CannotChangePermissions)
    );
    assert!(
        users
            .items
            .get(root_id as usize)
            .and_then(|user| user.permissions.as_ref())
            .is_some(),
        "root permissions must survive"
    );
    assert!(
        users.permissioner.poll_messages(root_id, 1, 1).is_ok(),
        "root gate access unchanged"
    );

    // A non-root user's permissions can still be updated: no over-block.
    let alice_id = create_user_with(&mut users, "alice", None);
    assert_ne!(alice_id, DEFAULT_ROOT_USER_ID);
    let mut alice_global = empty_global();
    alice_global.poll_messages = true;
    let grant = UpdatePermissionsRequest {
        user_id: WireIdentifier::numeric(alice_id),
        permissions: Some(WirePermissions {
            global: alice_global,
            streams: Vec::new(),
        }),
    };
    let reply = StateHandler::apply(&grant, &mut users, IggyTimestamp::now());
    assert_eq!(reply.code, 0, "non-root permission update still succeeds");
    assert!(users.permissioner.poll_messages(alice_id, 1, 1).is_ok());
}

fn empty_global() -> WireGlobalPermissions {
    WireGlobalPermissions {
        manage_servers: false,
        read_servers: false,
        manage_users: false,
        read_users: false,
        manage_streams: false,
        read_streams: false,
        manage_topics: false,
        read_topics: false,
        poll_messages: false,
        send_messages: false,
    }
}

fn create_user_with(
    users: &mut UsersInner,
    username: &str,
    permissions: Option<WirePermissions>,
) -> UserId {
    let request = CreateUserRequest {
        username: WireName::new(username).unwrap(),
        password: "hash".to_owned(),
        status: 1,
        permissions,
        options: WireOptions::empty(),
    };
    let reply = StateHandler::apply(&request, users, IggyTimestamp::now());
    assert_eq!(reply.code, 0);
    *users.index.get(username).expect("user created")
}

#[test]
fn given_global_poll_grant_when_apply_create_user_should_allow_poll_from_any_stream() {
    let mut users = UsersInner::new();
    let mut global = empty_global();
    global.poll_messages = true;
    let uid = create_user_with(
        &mut users,
        "poller",
        Some(WirePermissions {
            global,
            streams: Vec::new(),
        }),
    );

    // The global poll bit denormalizes into the can-poll-all set, so the
    // user may poll any stream/topic without a stream-specific grant.
    assert!(users.permissioner.poll_messages(uid, 7, 3).is_ok());
    assert!(
        users
            .permissioner
            .users_that_can_poll_messages_from_all_streams
            .contains(&uid)
    );
}

#[test]
fn given_poll_grant_when_apply_update_permissions_removes_it_should_return_unauthorized() {
    let mut users = UsersInner::new();
    // Occupy slab id 0 with the (immutable) root user so the poller under
    // test is a non-root user; root permission changes are rejected in-apply.
    create_user_with(&mut users, "iggy", None);
    let mut global = empty_global();
    global.poll_messages = true;
    let uid = create_user_with(
        &mut users,
        "poller",
        Some(WirePermissions {
            global,
            streams: Vec::new(),
        }),
    );
    assert!(users.permissioner.poll_messages(uid, 1, 1).is_ok());

    let update = UpdatePermissionsRequest {
        user_id: WireIdentifier::numeric(uid),
        permissions: None,
    };
    let reply = StateHandler::apply(&update, &mut users, IggyTimestamp::now());
    assert_eq!(reply.code, 0);

    assert!(matches!(
        users.permissioner.poll_messages(uid, 1, 1),
        Err(IggyError::Unauthorized)
    ));
    assert!(
        !users
            .permissioner
            .users_that_can_poll_messages_from_all_streams
            .contains(&uid)
    );
}

#[test]
fn given_permissioned_user_when_apply_delete_user_should_clear_all_indexes() {
    let mut users = UsersInner::new();
    // Occupy slab id 0 with the (undeletable) root user so the victim under
    // test is a non-root user; root deletion is rejected in-apply.
    create_user_with(&mut users, "iggy", None);
    let mut global = empty_global();
    global.poll_messages = true;
    global.send_messages = true;
    let stream = WireStreamPermissions {
        stream_id: 4,
        manage_stream: false,
        read_stream: false,
        manage_topics: false,
        read_topics: false,
        poll_messages: true,
        send_messages: true,
        topics: Vec::new(),
    };
    let uid = create_user_with(
        &mut users,
        "victim",
        Some(WirePermissions {
            global,
            streams: vec![stream],
        }),
    );
    assert!(!users.permissioner.users_permissions.is_empty());

    let delete = DeleteUserRequest {
        user_id: WireIdentifier::numeric(uid),
    };
    let reply = StateHandler::apply(&delete, &mut users, IggyTimestamp::now());
    assert_eq!(reply.code, 0);

    let permissioner = &users.permissioner;
    assert!(permissioner.users_permissions.is_empty());
    assert!(permissioner.users_streams_permissions.is_empty());
    assert!(
        permissioner
            .users_that_can_poll_messages_from_all_streams
            .is_empty()
    );
    assert!(
        permissioner
            .users_that_can_send_messages_to_all_streams
            .is_empty()
    );
    assert!(
        permissioner
            .users_that_can_poll_messages_from_specific_streams
            .is_empty()
    );
    assert!(
        permissioner
            .users_that_can_send_messages_to_specific_streams
            .is_empty()
    );
}

#[test]
fn given_tokens_left_at_a_freed_id_when_create_user_reuses_it_should_drop_their_index_entries() {
    let mut users = UsersInner::new();
    create_user_with(&mut users, "iggy", None);
    let alice = create_user_with(&mut users, "alice", None);
    let delete = DeleteUserRequest {
        user_id: WireIdentifier::numeric(alice),
    };
    let reply = StateHandler::apply(&delete, &mut users, IggyTimestamp::now());
    assert_eq!(reply.code, 0);

    // A token create admitted before the delete applied commits after it.
    let reply = CreatePersonalAccessTokenRequest {
        user_id: alice,
        name: WireName::new("ci").unwrap(),
        expiry: 1,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    }
    .apply(&mut users, IggyTimestamp::zero());
    assert_eq!(reply.code, 0);
    assert_eq!(users.personal_access_token_index.len(), 1);
    assert_eq!(users.personal_access_token_expiry_index.len(), 1);

    let bob = create_user_with(&mut users, "bob", None);
    assert_eq!(bob, alice, "bob must take the freed id");
    assert!(users.personal_access_token_index.is_empty());
    assert!(users.personal_access_token_expiry_index.is_empty());
}

const DELETED_STREAM: usize = 4;
const KEPT_STREAM: usize = 5;
const TOPIC: usize = 2;

/// The users of the shared grant test, after root.
struct SharedGrantUsers {
    /// Grants on both streams and on `TOPIC` in each.
    alice: UserId,
    /// The same grants as `alice`.
    bob: UserId,
    /// Global poll and send grants only.
    global_user: UserId,
    /// A poll grant on `DELETED_STREAM` only.
    stream_only: UserId,
}

#[test]
fn given_shared_grants_when_removing_resource_should_preserve_other_permissions() {
    for deleted in [
        DeletedResource::Stream(DELETED_STREAM),
        DeletedResource::Topic {
            stream_id: DELETED_STREAM,
            topic_id: TOPIC,
        },
    ] {
        let mut inner = UsersInner::new();
        let ids = create_shared_grant_users(&mut inner);
        let stream_only_record = |inner: &UsersInner| {
            inner
                .items
                .get(ids.stream_only as usize)
                .and_then(|user| user.permissions.clone())
                .unwrap()
        };
        let stream_only_before = stream_only_record(&inner);
        let keeps_stream = matches!(deleted, DeletedResource::Topic { .. });

        let reply = RemoveGrantsRequest {
            deleted,
            actor_user_id: None,
        }
        .apply(&mut inner, IggyTimestamp::now());
        assert_eq!(reply.code, 0);
        assert_eq!(
            Arc::ptr_eq(&stream_only_before, &stream_only_record(&inner)),
            keeps_stream,
            "a stream delete must replace the stream-only record, a topic delete must keep it"
        );
        let users: Users = inner.into();
        let restored = Users::from_snapshot(users.to_snapshot()).unwrap();
        for users in [&users, &restored] {
            assert_grants_after_removal(users, &ids, keeps_stream);
        }
    }
}

fn create_shared_grant_users(inner: &mut UsersInner) -> SharedGrantUsers {
    create_user_with(inner, "iggy", None);
    let permissions = WirePermissions {
        global: empty_global(),
        streams: [DELETED_STREAM, KEPT_STREAM]
            .into_iter()
            .map(|stream_id| WireStreamPermissions {
                stream_id: u32::try_from(stream_id).unwrap(),
                manage_stream: false,
                read_stream: stream_id == KEPT_STREAM,
                manage_topics: false,
                read_topics: false,
                poll_messages: true,
                send_messages: true,
                topics: vec![WireTopicPermissions {
                    topic_id: u32::try_from(TOPIC).unwrap(),
                    manage_topic: false,
                    read_topic: true,
                    poll_messages: false,
                    send_messages: false,
                }],
            })
            .collect(),
    };
    let alice = create_user_with(inner, "alice", Some(permissions.clone()));
    let bob = create_user_with(inner, "bob", Some(permissions));
    let mut global = empty_global();
    global.poll_messages = true;
    global.send_messages = true;
    let global_user = create_user_with(
        inner,
        "global",
        Some(WirePermissions {
            global,
            streams: Vec::new(),
        }),
    );
    let stream_only = create_user_with(
        inner,
        "stream-only",
        Some(WirePermissions {
            global: empty_global(),
            streams: vec![WireStreamPermissions {
                stream_id: u32::try_from(DELETED_STREAM).unwrap(),
                manage_stream: false,
                read_stream: false,
                manage_topics: false,
                read_topics: false,
                poll_messages: true,
                send_messages: false,
                topics: Vec::new(),
            }],
        }),
    );
    SharedGrantUsers {
        alice,
        bob,
        global_user,
        stream_only,
    }
}

fn assert_grants_after_removal(users: &Users, ids: &SharedGrantUsers, keeps_stream: bool) {
    let SharedGrantUsers {
        alice,
        bob,
        global_user,
        stream_only,
    } = *ids;
    let () = users.read(|inner| {
        let permissioner = &inner.permissioner;
        assert_eq!(
            permissioner
                .poll_messages(stream_only, DELETED_STREAM, TOPIC)
                .is_ok(),
            keeps_stream
        );
        for user_id in [alice, bob] {
            assert!(
                permissioner
                    .get_topic(user_id, DELETED_STREAM, TOPIC)
                    .is_err()
            );
            assert_eq!(
                permissioner
                    .poll_messages(user_id, DELETED_STREAM, TOPIC)
                    .is_ok(),
                keeps_stream
            );
            assert_eq!(
                permissioner
                    .append_messages(user_id, DELETED_STREAM, TOPIC)
                    .is_ok(),
                keeps_stream
            );
            assert!(permissioner.get_stream(user_id, KEPT_STREAM).is_ok());
            assert!(permissioner.get_topic(user_id, KEPT_STREAM, TOPIC).is_ok());
            assert!(
                permissioner
                    .poll_messages(user_id, KEPT_STREAM, TOPIC)
                    .is_ok()
            );
            assert!(
                permissioner
                    .append_messages(user_id, KEPT_STREAM, TOPIC)
                    .is_ok()
            );
        }
        assert!(
            permissioner
                .poll_messages(global_user, DELETED_STREAM, TOPIC)
                .is_ok()
        );
        assert!(
            permissioner
                .append_messages(global_user, DELETED_STREAM, TOPIC)
                .is_ok()
        );
    });
}

#[test]
fn given_populated_permissions_when_snapshot_round_trip_should_rebuild_index_and_persist_empty_vecs()
 {
    let mut inner = UsersInner::new();
    let mut global = empty_global();
    global.poll_messages = true;
    global.send_messages = true;
    let stream = WireStreamPermissions {
        stream_id: 2,
        manage_stream: false,
        read_stream: false,
        manage_topics: false,
        read_topics: false,
        poll_messages: true,
        send_messages: true,
        topics: Vec::new(),
    };
    let uid = create_user_with(
        &mut inner,
        "alice",
        Some(WirePermissions {
            global,
            streams: vec![stream],
        }),
    );
    let pre_poll = inner.permissioner.poll_messages(uid, 9, 9).is_ok();
    let pre_send = inner.permissioner.append_messages(uid, 2, 0).is_ok();

    let users: Users = inner.into();
    let snapshot = users.to_snapshot();

    // The derived index is not serialized: every permissioner vec is empty.
    let snap = &snapshot.permissioner;
    assert_eq!(snap.users_permissions, []);
    assert_eq!(snap.users_streams_permissions, []);
    assert_eq!(
        snap.users_that_can_poll_messages_from_all_streams,
        [] as [u32; 0]
    );
    assert_eq!(
        snap.users_that_can_send_messages_to_all_streams,
        [] as [u32; 0]
    );
    assert_eq!(snap.users_that_can_poll_messages_from_specific_streams, []);
    assert_eq!(snap.users_that_can_send_messages_to_specific_streams, []);

    let restored = Users::from_snapshot(snapshot).expect("snapshot restore");
    let (poll_ok, send_ok, in_poll_all, in_send_specific) = restored.read(|inner| {
        let permissioner = &inner.permissioner;
        (
            permissioner.poll_messages(uid, 9, 9).is_ok(),
            permissioner.append_messages(uid, 2, 0).is_ok(),
            permissioner
                .users_that_can_poll_messages_from_all_streams
                .contains(&uid),
            permissioner
                .users_that_can_send_messages_to_specific_streams
                .contains(&(uid, 2)),
        )
    });

    // Rule results survive the round-trip...
    assert_eq!(poll_ok, pre_poll);
    assert_eq!(send_ok, pre_send);
    // ...because the index was rebuilt from the restored user: the global
    // poll bit repopulated the can-poll-all set and the stream send bit
    // repopulated the specific set.
    assert!(in_poll_all);
    assert!(in_send_specific);
}

#[test]
fn given_root_user_when_ensure_root_after_bootstrap_should_have_root_grants() {
    let users = Users::default();
    users.ensure_root_user("iggy", "hash");
    // Root carries `Permissions::root()`: full grants across every rule.
    let (can_create_stream, can_get_stats, can_poll) = users.read(|inner| {
        let root = *inner.index.get("iggy").expect("root user created");
        (
            inner.permissioner.create_stream(root).is_ok(),
            inner.permissioner.get_stats(root).is_ok(),
            inner.permissioner.poll_messages(root, 1, 1).is_ok(),
        )
    });
    assert!(can_create_stream);
    assert!(can_get_stats);
    assert!(can_poll);
}

#[test]
fn given_out_of_bound_username_when_apply_create_user_should_reject_without_insert() {
    let mut users = UsersInner::new();

    // `WireName` accepts 1..=255 bytes, so a raw binary client can submit a
    // username shorter than the edge-enforced minimum. Apply must reject it.
    for username in [
        "a".repeat(MIN_USERNAME_LENGTH - 1),
        "a".repeat(MAX_USERNAME_LENGTH + 1),
    ] {
        let request = CreateUserRequest {
            username: WireName::new(&username).unwrap(),
            password: "hash".to_owned(),
            status: 1,
            permissions: None,
            options: WireOptions::empty(),
        };
        let reply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());
        assert_eq!(reply.code, u32::from(CreateUserResult::InvalidUsername));
        assert!(reply.body.is_empty());
    }
    assert!(users.items.is_empty(), "no user inserted on reject");
    assert!(users.index.is_empty(), "index untouched on reject");

    // The minimum-length boundary is accepted.
    let username = "a".repeat(MIN_USERNAME_LENGTH);
    let request = CreateUserRequest {
        username: WireName::new(&username).unwrap(),
        password: "hash".to_owned(),
        status: 1,
        permissions: None,
        options: WireOptions::empty(),
    };
    let reply = StateHandler::apply(&request, &mut users, IggyTimestamp::now());
    assert_eq!(reply.code, 0);
    assert!(users.index.contains_key(username.as_str()));
}

#[test]
fn given_too_short_rename_when_apply_update_user_should_reject_and_keep_username() {
    let mut users = UsersInner::new();
    create_user_with(&mut users, "iggy", None);
    let alice_id = create_user_with(&mut users, "alice", None);

    let short = "a".repeat(MIN_USERNAME_LENGTH - 1);
    let rename = UpdateUserResolvedRequest {
        user_id: WireIdentifier::numeric(alice_id),
        username: Some(WireName::new(&short).unwrap()),
        status: None,
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };
    let reply = StateHandler::apply(&rename, &mut users, IggyTimestamp::now());
    assert_eq!(reply.code, u32::from(UpdateUserResult::InvalidUsername));

    assert_eq!(
        users
            .items
            .get(alice_id as usize)
            .map(|u| u.username.as_ref()),
        Some("alice"),
        "username must survive a rejected rename"
    );
    assert_eq!(users.index.get("alice"), Some(&alice_id));
    assert!(!users.index.contains_key(short.as_str()));
}

#[test]
fn given_user_status_patch_when_applying_should_revoke_inactive_sessions() {
    let mut users = UsersInner::new();
    create_user_with(&mut users, "iggy", None);
    let alice_id = create_user_with(&mut users, "alice", None);
    let patch = |username: Option<&str>, status: Option<UserStatus>| UpdateUserResolvedRequest {
        user_id: WireIdentifier::numeric(alice_id),
        username: username.map(|name| WireName::new(name).unwrap()),
        status: status.map(|status| status.as_code()),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };

    let rename = StateHandler::apply(
        &patch(Some("alicia"), None),
        &mut users,
        IggyTimestamp::now(),
    );
    assert_eq!(rename.code, 0);
    assert_eq!(rename.revoked_user, None);
    assert_eq!(users.index.get("alicia"), Some(&alice_id));
    assert!(!users.index.contains_key("alice"));

    let deactivate = StateHandler::apply(
        &patch(None, Some(UserStatus::Inactive)),
        &mut users,
        IggyTimestamp::now(),
    );
    assert_eq!(deactivate.code, 0);
    assert_eq!(
        deactivate.revoked_user.map(|user| user.user_id),
        Some(alice_id)
    );
    assert_eq!(
        users.items.get(alice_id as usize).map(|user| user.status),
        Some(UserStatus::Inactive)
    );

    let taken = StateHandler::apply(&patch(Some("iggy"), None), &mut users, IggyTimestamp::now());
    assert_eq!(
        taken.code,
        u32::from(UpdateUserResult::UsernameAlreadyExists)
    );
    assert_eq!(taken.revoked_user, None);

    let invalid_status = UpdateUserResolvedRequest {
        status: Some(9),
        ..patch(None, None)
    };
    assert_eq!(
        StateHandler::apply(&invalid_status, &mut users, IggyTimestamp::now()).code,
        u32::from(UpdateUserResult::InvalidUserStatus)
    );
}

#[test]
fn given_root_patch_when_applying_should_enforce_root_identity_and_active_status() {
    let mut users = UsersInner::new();
    create_user_with(&mut users, "iggy", None);
    let manager_id = create_user_with(&mut users, "manager", None);
    let patch = |username: Option<&str>, status: Option<UserStatus>| UpdateUserResolvedRequest {
        user_id: WireIdentifier::numeric(DEFAULT_ROOT_USER_ID),
        username: username.map(|name| WireName::new(name).unwrap()),
        status: status.map(|value| value.as_code()),
        explicit_options: WireOptions::empty(),
        derived_options: WireOptions::empty(),
    };

    users.apply_context.user_id = manager_id;
    for request in [
        patch(Some("root-renamed"), None),
        patch(None, Some(UserStatus::Inactive)),
    ] {
        let reply = StateHandler::apply(&request, &mut users, IggyTimestamp::zero());
        assert_eq!(reply.code, IggyError::CannotModifyRootUser.as_code());
        assert_eq!(
            users.items.get(0).map(|user| user.username.as_ref()),
            Some("iggy")
        );
        assert_eq!(
            users.items.get(0).map(|user| user.status),
            Some(UserStatus::Active)
        );
    }

    users.apply_context.user_id = DEFAULT_ROOT_USER_ID;
    let renamed = StateHandler::apply(
        &patch(Some("root-renamed"), None),
        &mut users,
        IggyTimestamp::zero(),
    );
    assert_eq!(renamed.code, 0);
    assert_eq!(
        users.items.get(0).map(|user| user.username.as_ref()),
        Some("root-renamed")
    );

    let deactivated = StateHandler::apply(
        &patch(None, Some(UserStatus::Inactive)),
        &mut users,
        IggyTimestamp::zero(),
    );
    assert_eq!(deactivated.code, IggyError::CannotModifyRootUser.as_code());
    assert_eq!(
        users.items.get(0).map(|user| user.status),
        Some(UserStatus::Active)
    );
}

fn user_creation_keys(users: &UsersInner) -> BTreeSet<(u64, usize)> {
    users
        .items
        .iter()
        .map(|(id, user)| (user.created_at.as_micros(), id))
        .collect()
}

fn create_user_at(users: &mut UsersInner, username: &str, micros: u64) {
    let request = CreateUserRequest {
        username: WireName::new(username).unwrap(),
        password: "hash".to_owned(),
        status: 1,
        permissions: None,
        options: WireOptions::empty(),
    };
    let reply = StateHandler::apply(&request, users, IggyTimestamp::from(micros));
    assert_eq!(reply.code, 0);
}

fn delete_user_at(users: &mut UsersInner, user_id: usize, micros: u64) {
    let request = DeleteUserRequest {
        user_id: WireIdentifier::numeric(u32::try_from(user_id).unwrap()),
    };
    let reply = StateHandler::apply(&request, users, IggyTimestamp::from(micros));
    assert_eq!(reply.code, 0);
}

#[test]
fn given_random_user_creates_and_deletes_when_applied_should_keep_the_creation_index_exact() {
    let mut users = UsersInner::new();
    create_user_at(&mut users, "root", 1);
    let mut seed = 0x2545_f491_4f6c_dd1d_u64;
    for step in 2..=400u64 {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        let deletable: Vec<usize> = users
            .items
            .iter()
            .map(|(id, _)| id)
            .filter(|&id| id != DEFAULT_ROOT_USER_ID as usize)
            .collect();
        if deletable.is_empty() || !seed.is_multiple_of(3) {
            create_user_at(&mut users, &format!("user{step}"), step);
        } else {
            let pick = usize::try_from(seed % deletable.len() as u64).unwrap();
            delete_user_at(&mut users, deletable[pick], step);
        }
        assert_eq!(
            users.created_index,
            user_creation_keys(&users),
            "step {step}"
        );
    }
    assert!(users.created_index.len() > 10);
    let snapshot = Users::from(users.clone()).to_snapshot();
    let restored = UsersInner::inner_from_snapshot(snapshot);
    assert_eq!(restored.created_index, user_creation_keys(&users));
}

#[test]
fn given_a_reused_user_id_when_walking_by_creation_should_list_the_new_user_last() {
    let mut users = UsersInner::new();
    for (micros, username) in [(10, "root"), (20, "bravo"), (30, "charlie")] {
        create_user_at(&mut users, username, micros);
    }
    delete_user_at(&mut users, 1, 40);
    create_user_at(&mut users, "delta", 50);
    assert_eq!(users.items[1].username.as_ref(), "delta");

    let by_created = |after, descending| {
        users
            .users_by_created(after, descending)
            .map(|((_, id), _)| id)
            .collect::<Vec<_>>()
    };
    assert_eq!(by_created(None, false), [0, 2, 1]);
    assert_eq!(by_created(None, true), [1, 2, 0]);
    assert_eq!(by_created(Some((30, 2)), false), [1]);
    assert_eq!(
        by_created(Some((20, 1)), true),
        [0],
        "a deleted key still splits"
    );
}
