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

use super::admission::primary_with_clients;
use super::logouts::GROUP_MEMBER_USER;
use super::*;

#[test]
fn take_prepare_gap_drops_drains_the_count() {
    let md = peer_metadata();
    assert_eq!(md.take_prepare_gap_drops(), 0);

    md.prepare_gap_drops.set(2);
    assert_eq!(md.take_prepare_gap_drops(), 2);
    assert_eq!(
        md.take_prepare_gap_drops(),
        0,
        "a second drain must not re-report drops the metrics already counted"
    );
}

#[test]
fn commit_notifier_fires_with_received_operation() {
    let md = peer_metadata();
    let captured: Rc<RefCell<Vec<Operation>>> = Rc::new(RefCell::new(Vec::new()));

    let observer = Rc::clone(&captured);
    md.set_commit_notifier(Some(Rc::new(move |op| {
        observer.borrow_mut().push(op);
    })));

    md.fire_commit_notifier(Operation::CreateTopicWithAssignments);
    md.fire_commit_notifier(Operation::DeletePartitions);
    md.fire_commit_notifier(Operation::DeleteStream);

    let seen = captured.borrow();
    assert_eq!(
        seen.as_slice(),
        &[
            Operation::CreateTopicWithAssignments,
            Operation::DeletePartitions,
            Operation::DeleteStream,
        ],
        "notifier must observe every fired operation in order"
    );
}

#[test]
fn commit_notifier_is_no_op_when_unset() {
    // No notifier installed: firing must not panic, must not allocate.
    // Mirrors the production-side guarantee that peer shards (no
    // notifier) take the same commit path as shard 0 (with notifier).
    let md = peer_metadata();
    md.fire_commit_notifier(Operation::CreateStream);
}

#[test]
fn commit_notifier_can_be_replaced_and_cleared() {
    let md = peer_metadata();
    let first_count: Rc<RefCell<usize>> = Rc::new(RefCell::new(0));
    let second_count: Rc<RefCell<usize>> = Rc::new(RefCell::new(0));

    let first_observer = Rc::clone(&first_count);
    md.set_commit_notifier(Some(Rc::new(move |_op| {
        *first_observer.borrow_mut() += 1;
    })));
    md.fire_commit_notifier(Operation::CreateStream);
    assert_eq!(*first_count.borrow(), 1);

    // Replace: the first closure must no longer run.
    let second_observer = Rc::clone(&second_count);
    md.set_commit_notifier(Some(Rc::new(move |_op| {
        *second_observer.borrow_mut() += 1;
    })));
    md.fire_commit_notifier(Operation::DeleteStream);
    assert_eq!(*first_count.borrow(), 1, "old notifier must be detached");
    assert_eq!(*second_count.borrow(), 1, "new notifier must take over");

    // Clear: subsequent fires must be no-ops.
    md.set_commit_notifier(None);
    md.fire_commit_notifier(Operation::DeleteTopic);
    assert_eq!(
        *second_count.borrow(),
        1,
        "cleared notifier must stay quiet"
    );
}

#[test]
fn resolve_acting_user_id_skips_register_and_logout() {
    // Session-lifecycle ops keep the user id their request builder set
    // (Register's login identity, Logout's ungated value); the ClientTable
    // is never consulted, so an empty table still yields `Ok(None)`.
    let client_table = RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX));
    for operation in [Operation::Register, Operation::Logout] {
        assert!(
            matches!(
                resolve_acting_user_id(operation, 1, &client_table),
                Ok(None)
            ),
            "{operation:?} must not be stamped"
        );
    }
}

#[compio::test]
async fn given_a_token_expired_at_the_prepare_timestamp_when_registering_should_return_unauthenticated()
 {
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = metadata_plane();
    metadata.journal = Some(
        PrepareJournal::open(&directory.path().join("journal.wal"), 0)
            .await
            .unwrap(),
    );
    metadata.mux_stm = Rc::new(TestMux::new((session_users(), (Streams::default(), ()))));
    let consensus = metadata.consensus.as_ref().unwrap();
    let now = consensus.clock_realtime_micros();
    let lifetime = 60_000_000;
    let token = CreatePersonalAccessTokenRequest {
        expiry: lifetime,
        ..token_create(TOKEN_NAME)
    };
    let create = build_prepare_message(
        consensus,
        &RoutedRequestHeader::default(),
        Operation::CreatePersonalAccessToken,
        &token.to_bytes(),
    );
    let id = create.header().op;
    metadata.mux_stm.update(create).unwrap();
    consensus.observe_prepare_timestamp(now + lifetime * 2);
    let registration = RegisterRequest {
        credential: CredentialProof::token(1, id),
        bind_verifier: [0x5a; 32],
    };
    assert!(metadata.accepts_registration_proof(TOKEN_OWNER, &registration.credential, now));
    assert_eq!(
        metadata
            .submit_register_in_process(77, TOKEN_OWNER, registration)
            .await,
        Err(MetadataSubmitError::Unauthenticated)
    );
    assert!(!metadata.client_table.borrow().contains(77));
}

/// A caught-up primary checks the proof before it prepares the register, so
/// a refused login answers at once instead of waiting for a quorum.
#[compio::test]
async fn given_a_caught_up_primary_when_registering_with_a_wrong_proof_should_refuse_before_preparing()
 {
    const REFUSED_CLIENT: u128 = 21;
    const ADMITTED_CLIENT: u128 = 22;
    let metadata = primary_with_clients(
        NoopBus,
        session_users(),
        StreamsInner::new(),
        GROUP_MEMBER_USER,
        std::iter::empty(),
    );
    let consensus = metadata.consensus.as_ref().unwrap();
    // The user was created at 1, so a proof naming 2 is for another user.
    for (client, user_created_at, refused) in
        [(REFUSED_CLIENT, 2, true), (ADMITTED_CLIENT, 1, false)]
    {
        let registration = RegisterRequest {
            credential: CredentialProof::account(user_created_at, 1),
            bind_verifier: [0x5a; 32],
        };
        let mut register = std::pin::pin!(metadata.submit_register_in_process(
            client,
            GROUP_MEMBER_USER,
            registration
        ));
        let polled = futures::poll!(register.as_mut());
        if refused {
            assert!(
                matches!(
                    polled,
                    std::task::Poll::Ready(Err(MetadataSubmitError::Unauthenticated))
                ),
                "{polled:?}"
            );
            assert_eq!(consensus.pipeline_len(), 0);
        } else {
            assert!(polled.is_pending());
            assert_eq!(consensus.pipeline_len(), 1);
        }
    }
}

// The login frame's `client` field is caller-supplied and
// `resolve_acting_user_id` resolves authority from the entry it names, so
// the register ownership gate must refuse an entry owned by another user
// rather than resume the caller onto it. Two shapes reach this: a caller
// presenting someone else's id with its own valid credentials, and an
// honest login landing on a recovered entry after a restart (the HTTP id
// minter restarts at 1 while WAL replay rebuilds the previous boot's
// entries).
#[compio::test]
async fn register_gate_refuses_an_entry_owned_by_another_user() {
    const CLIENT: u128 = 1;
    const OWNER: u32 = 7;
    const IMPOSTOR: u32 = 9;

    let dir = tempfile::tempdir().unwrap();
    let journal =
        journal::prepare_journal::PrepareJournal::open(&dir.path().join("journal.wal"), 0)
            .await
            .unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md: IggyMetadata<_, journal::prepare_journal::PrepareJournal, (), TestMux> =
        IggyMetadata::new(
            Some(consensus),
            Some(journal),
            None,
            None,
            TestMux::new((session_users(), (Streams::default(), ()))),
            None,
        );
    md.client_table
        .borrow_mut()
        .commit_register(CLIENT, OWNER, [0x5a; 32], register_reply(CLIENT, 1))
        .unwrap();

    assert_eq!(
        md.submit_register_in_process(
            CLIENT,
            IMPOSTOR,
            RegisterRequest {
                credential: CredentialProof::account(1, 1),
                bind_verifier: [0x5a; 32]
            }
        )
        .await,
        Err(MetadataSubmitError::ClientIdOwnedByAnotherUser),
        "a different user must not be resumed onto this entry"
    );
    assert!(
        !MetadataSubmitError::ClientIdOwnedByAnotherUser.is_transient(),
        "the refusal is terminal; retrying anywhere cannot help"
    );
    assert_eq!(
        md.client_table.borrow().get_user_id(CLIENT),
        Some(OWNER),
        "the refused attempt must not rewrite the entry's owner"
    );

    assert_eq!(
        md.submit_register_in_process(
            CLIENT,
            OWNER,
            RegisterRequest {
                credential: CredentialProof::account(1, 1),
                bind_verifier: [0x5a; 32]
            }
        )
        .await,
        Ok(BoundSession {
            epoch: 1,
            watermark: 0
        })
    );
}

#[compio::test]
async fn given_reserved_client_id_when_registering_in_process_should_reject_before_queueing() {
    const REGISTRATION_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);
    let metadata = metadata_plane();
    metadata.mux_stm.users().ensure_root_user("root", "hash");
    let consensus = metadata.consensus.as_ref().unwrap();
    for commit_max in [0, 1] {
        consensus.advance_commit_max(commit_max);
        for client in [
            message_bus::server_internal_client_id(server_common::sharding::METADATA_GROUP),
            message_bus::AUTO_COMMIT_CLIENT_ID,
        ] {
            let result = Box::pin(compio::time::timeout(
                REGISTRATION_TIMEOUT,
                metadata.submit_register_in_process(
                    client,
                    0,
                    RegisterRequest {
                        credential: CredentialProof::account(1, 1),
                        bind_verifier: [0x5a; 32],
                    },
                ),
            ))
            .await
            .expect("reserved IDs must be rejected without waiting for consensus");
            let error = result.expect_err("reserved IDs cannot acquire a session");
            assert_eq!(error, MetadataSubmitError::Unauthenticated);
            assert!(!error.is_transient());
            assert_eq!(metadata.client_table.borrow().get_epoch(client), None);
            assert!(!consensus.pipeline_has_message_from_client(client));
        }
    }
}

#[test]
fn resolve_acting_user_id_stamps_from_client_table() {
    // A gated client op takes the acting user from the committed session,
    // independent of any wire-supplied header value.
    const CLIENT: u128 = 1;
    const SESSION: u64 = 10;
    const ACTING_USER: u32 = 7;
    let mut table = ClientTable::new(CLIENTS_TABLE_MAX);
    table
        .commit_register(
            CLIENT,
            ACTING_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();
    let client_table = RefCell::new(table);

    match resolve_acting_user_id(Operation::CreateStream, CLIENT, &client_table) {
        Ok(Some(user_id)) => assert_eq!(user_id, ACTING_USER),
        other => panic!("expected Ok(Some({ACTING_USER})), got {other:?}"),
    }
}

#[test]
fn resolve_acting_user_id_fails_closed_for_unknown_session() {
    // A gated client op with no committed session is denied, never
    // defaulted to root (user id 0).
    let client_table = RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX));
    match resolve_acting_user_id(Operation::CreateStream, 999, &client_table) {
        Err(IggyError::Unauthenticated) => {}
        other => panic!("expected Err(Unauthenticated), got {other:?}"),
    }
}

#[compio::test]
async fn given_committed_lifecycle_intent_when_waiting_for_completion_should_not_prove_final_result()
 {
    const CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const ROOT_USER: u32 = 0;
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = metadata_plane();
    metadata.journal = Some(
        PrepareJournal::open(&directory.path().join("journal.wal"), 0)
            .await
            .unwrap(),
    );
    metadata.mux_stm = Rc::new(TestMux::new((
        users_with_topic_manager(),
        (stream_with_one_partition().into(), ()),
    )));
    metadata
        .client_table
        .borrow_mut()
        .commit_register(
            CLIENT,
            ROOT_USER,
            [0x5a; 32],
            register_reply(CLIENT, SESSION),
        )
        .unwrap();
    let consensus = metadata.consensus.as_ref().unwrap();
    let request_header = RoutedRequestHeader {
        client: CLIENT,
        session: SESSION,
        request: 1,
        user_id: ROOT_USER,
        group: server_common::sharding::METADATA_GROUP,
        ..Default::default()
    };
    let body = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    }
    .to_bytes();
    let prepare = consensus::seal_prepare_capacity(
        build_prepare_message(consensus, &request_header, Operation::DeleteTopic, &body),
        consensus.retry_capacity(&metadata.client_table.borrow()),
    );
    let intent_op = prepare.header().op;
    let pending = metadata
        .dispatch_prepare_and_await(consensus, prepare)
        .await
        .unwrap();
    assert!(metadata.mux_stm.streams().lifecycle_pending(intent_op));
    assert_eq!(
        iggy_binary_protocol::result_code(pending.body()),
        Some(IggyError::TransientNotCommitted.as_code())
    );
    assert!(
        !pending.header().has_committed_result(),
        "a committed intent cannot prove its final outcome before every partition finishes"
    );

    // A batch for another stream does not apply, and the reporter learns it
    // from the result.
    for (stream_id, applied) in [(1, false), (0, true)] {
        let completion = CompleteLifecycleRequest::new(
            intent_op,
            stream_id,
            vec![LifecycleCompletion {
                topic_id: 0,
                partition_id: 0,
                partition_op: 1,
            }],
        )
        .unwrap();
        assert_eq!(
            metadata
                .submit_complete_lifecycle_in_process(completion, 0)
                .await,
            Ok(applied),
            "stream {stream_id}"
        );
        assert_eq!(
            metadata.mux_stm.streams().lifecycle_pending(intent_op),
            !applied
        );
    }
    let final_reply = metadata
        .client_table
        .borrow()
        .get_reply(CLIENT)
        .unwrap()
        .clone()
        .into_message();
    assert!(final_reply.header().has_committed_result());
    assert_eq!(
        iggy_binary_protocol::result_code(final_reply.body()),
        Some(0)
    );
}
