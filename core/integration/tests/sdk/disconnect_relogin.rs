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

//! An explicit disconnect ends the session for good: the credentials a manual
//! sign-in remembered (for reconnecting across involuntary drops and
//! failovers) must not resurrect it. Pins at the Rust layer the contract the
//! C++ e2e suite asserts through the FFI (`DisconnectThenReconnectWithoutRelogin`,
//! `GetStatsBeforeLoginThrows`), so a regression fails here first instead of
//! three suites downstream.

use iggy::prelude::*;
use integration::iggy_harness;

#[iggy_harness]
async fn given_a_logged_in_client_when_explicitly_disconnected_should_require_a_fresh_login(
    harness: &TestHarness,
) {
    let client = harness.new_client().await.unwrap();
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    client.get_me().await.expect("authenticated get_me works");

    client.disconnect().await.unwrap();
    client.connect().await.unwrap();
    assert!(
        matches!(client.get_me().await, Err(IggyError::Unauthenticated)),
        "an explicit disconnect is caller intent, like a logout: the sign-in it ended \
         must not be silently replayed by the reconnect, so the client's own \
         authentication gate refuses the request before it is sent"
    );

    client.disconnect().await.unwrap();
    assert!(
        matches!(client.get_stats().await, Err(IggyError::NotConnected)),
        "an operation after an explicit disconnect must fail on the dead transport \
         instead of reconnecting into a resurrected session"
    );

    // The remembered sign-in exists for involuntary drops; a fresh manual
    // login after the disconnect works exactly as before.
    client.connect().await.unwrap();
    client
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();
    client
        .get_me()
        .await
        .expect("a fresh login restores service");
}

#[iggy_harness]
async fn given_a_renamed_user_when_changing_password_by_old_username_should_not_switch_to_other_user(
    harness: &TestHarness,
) {
    let admin = harness.new_client().await.unwrap();
    admin
        .login_user(DEFAULT_ROOT_USERNAME, DEFAULT_ROOT_PASSWORD)
        .await
        .unwrap();

    let manage_users = Permissions {
        global: GlobalPermissions {
            manage_users: true,
            ..GlobalPermissions::default()
        },
        streams: None,
    };
    let alice = admin
        .create_user(
            "alice",
            "alice_pass_1",
            UserStatus::Active,
            Some(manage_users),
            &UserCreateOptions::default(),
        )
        .await
        .unwrap();

    let client = harness.new_client().await.unwrap();
    client.login_user("alice", "alice_pass_1").await.unwrap();
    assert_eq!(client.get_me().await.unwrap().user_id, Some(alice.id));

    // Rename user 1 away from "alice" and create a new user taking the name "alice".
    admin
        .update_user(
            &Identifier::numeric(alice.id).unwrap(),
            &UserUpdateOptions {
                username: Some("bob".to_owned()),
                ..UserUpdateOptions::default()
            },
        )
        .await
        .unwrap();
    let other = admin
        .create_user(
            "alice",
            "alice_pass_1",
            UserStatus::Active,
            None,
            &UserCreateOptions::default(),
        )
        .await
        .unwrap();
    assert_ne!(other.id, alice.id);

    // Client changes password by the stale name "alice" (resolved by the server to `other`).
    client
        .change_password(
            &Identifier::named("alice").unwrap(),
            "alice_pass_1",
            "other_pass_2",
        )
        .await
        .unwrap();

    // End client's session by rotating user 1's password from admin.
    admin
        .change_password(
            &Identifier::numeric(alice.id).unwrap(),
            "alice_pass_1",
            "bob_pass_2",
        )
        .await
        .unwrap();

    let me = client.get_me().await;
    assert_eq!(
        me.unwrap_err(),
        IggyError::Unauthenticated,
        "client originally signed in as user {} must never silently switch to user {}",
        alice.id,
        other.id
    );
}
