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
fn given_first_registration_when_applying_should_record_session_with_its_epoch() {
    let harness = Harness::new();

    let committed = harness.commit_register(
        CLIENT_A,
        ROOT,
        CredentialProof::account(ROOT_USER_CREATED_AT_MICROS, ROOT_USER_ACCESS_REVISION),
    );
    let op = harness.last_op();

    assert_eq!(harness.client_table.borrow().get_epoch(CLIENT_A), Some(op));
    assert_eq!(
        decoded(&committed),
        [WireMetadataChange::SessionRegistered(WireSessionBody {
            user: WireUserKey::from(&harness.user(ROOT)),
            client_id: CLIENT_A,
            session: op,
        })]
    );
    assert_eq!(actors(&committed), [Some(ROOT)]);
}

#[test]
fn given_unauthenticated_register_when_applying_should_record_nothing() {
    let harness = Harness::new();

    let committed = harness.commit_register(
        CLIENT_A,
        ROOT,
        CredentialProof::account(ROOT_USER_CREATED_AT_MICROS + 1, ROOT_USER_ACCESS_REVISION),
    );

    assert_eq!(committed, NO_CHANGES);
    assert!(!harness.client_table.borrow().contains(CLIENT_A));
}

#[test]
fn given_retried_register_when_applying_should_record_nothing_and_keep_epoch() {
    let harness = Harness::new();
    let epoch = harness.register(CLIENT_A, ROOT);

    let retried = harness.commit_register(
        CLIENT_A,
        ROOT,
        CredentialProof::account(ROOT_USER_CREATED_AT_MICROS, ROOT_USER_ACCESS_REVISION),
    );

    assert_eq!(retried, NO_CHANGES);
    assert_eq!(
        harness.client_table.borrow().get_epoch(CLIENT_A),
        Some(epoch)
    );
}

#[test]
fn given_logout_of_member_when_applying_should_record_session_closed_before_member_left() {
    let harness = Harness::with_group(1);
    let session = harness.register(CLIENT_A, ROOT);
    harness.join(CLIENT_A, session);
    let caller = Caller {
        client: CLIENT_A,
        user_id: ROOT,
        session,
    };

    let committed = harness.commit_bytes(caller, Operation::Logout, &[], |_| {});
    let repeated = harness.commit_bytes(caller, Operation::Logout, &[], |_| {});

    let records = decoded(&committed);
    assert_eq!(
        records[0],
        WireMetadataChange::SessionClosed(WireSessionClosedBody {
            user: WireUserKey::from(&harness.user(ROOT)),
            client_id: CLIENT_A,
            session,
            reason: WireSessionClosedReason::Logout,
        })
    );
    assert!(
        matches!(&records[1], WireMetadataChange::ConsumerGroupMemberLeft(body)
        if body.client_id == CLIENT_A && body.reason == WireMemberLeftReason::SessionEnded)
    );
    assert_eq!(records.len(), 2);
    assert_eq!(actors(&committed), [Some(ROOT), Some(ROOT)]);
    assert!(
        repeated.is_empty(),
        "only the logout that ends the session records"
    );
}

#[test]
fn given_lease_expiry_logout_when_applying_should_record_expired_close_without_actor() {
    let harness = Harness::new();
    let session = harness.register(CLIENT_A, ROOT);

    let committed = harness.commit_bytes(
        Caller {
            client: CLIENT_A,
            user_id: ROOT,
            session,
        },
        Operation::Logout,
        &[],
        |header| header.request = EXPIRED_SESSION_REQUEST_ID,
    );

    assert_eq!(
        decoded(&committed),
        [WireMetadataChange::SessionClosed(WireSessionClosedBody {
            user: WireUserKey::from(&harness.user(ROOT)),
            client_id: CLIENT_A,
            session,
            reason: WireSessionClosedReason::Expired,
        })]
    );
    assert_eq!(actors(&committed), [None]);
}

#[test]
fn given_refused_denied_or_stale_operations_when_applying_should_record_nothing() {
    let harness = Harness::new();
    harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    harness.commit(
        ROOT_CALLER,
        Operation::CreateUser,
        &create_user("alice", None),
    );
    let session = harness.register(CLIENT_A, ALICE);

    let duplicate = harness.commit(
        ROOT_CALLER,
        Operation::CreateStream,
        &create_stream("orders"),
    );
    let denied = harness.commit(
        Caller {
            client: CLIENT_A,
            user_id: ALICE,
            session,
        },
        Operation::CreateStream,
        &create_stream("audit"),
    );
    let stale = harness.commit(
        Caller {
            client: CLIENT_A,
            user_id: ALICE,
            session: session + 1,
        },
        Operation::CreateStream,
        &create_stream("audit"),
    );

    assert_eq!(duplicate, NO_CHANGES);
    assert_eq!(denied, NO_CHANGES);
    assert_eq!(stale, NO_CHANGES);
    assert!(
        harness
            .mux
            .streams()
            .read(|streams| streams.items.len() == 1)
    );
}
