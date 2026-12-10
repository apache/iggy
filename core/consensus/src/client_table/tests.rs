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
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_binary_protocol::{
    Command, Operation, PrepareHeader, REJECTION_SECTION_LEN, RoutedRequestHeader, result_code,
    write_rejection_section,
};

/// Arbitrary non-zero user id for register fixtures; most tests don't
/// assert on it (see `register_stores_user_id` for the accessor check).
const TEST_USER_ID: u32 = 7;

fn make_register_reply(client: u128, commit: u64) -> Message<ReplyHeader> {
    let header_size = std::mem::size_of::<ReplyHeader>();
    let mut msg = Message::<ReplyHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<ReplyHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes are valid");
    *header = ReplyHeader {
        client,
        request: REGISTER_REQUEST_ID,
        commit,
        // Real size so codec-roundtripped replies re-parse.
        size: header_size as u32,
        command: Command::Reply,
        operation: Operation::Register,
        ..ReplyHeader::default()
    };
    msg
}

fn make_reply_for(client: u128, request: u64, commit: u64) -> Message<ReplyHeader> {
    make_reply_with_checksum(client, request, commit, 0)
}

/// A reply heavy enough that two of them exhaust
/// [`REPLY_RING_RETENTION_BYTES`], so only the floor keeps it cached.
fn make_big_reply(client: u128, request: u64, commit: u64) -> Message<ReplyHeader> {
    make_sized_reply(
        client,
        request,
        commit,
        size_of::<ReplyHeader>() + REPLY_RING_RETENTION_BYTES,
    )
}

fn make_sized_reply(client: u128, request: u64, commit: u64, size: usize) -> Message<ReplyHeader> {
    let header_size = std::mem::size_of::<ReplyHeader>();
    let mut msg = Message::<ReplyHeader>::new(size);
    let header = bytemuck::checked::try_from_bytes_mut::<ReplyHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes are valid");
    *header = ReplyHeader {
        client,
        request,
        commit,
        size: u32::try_from(size).unwrap(),
        command: Command::Reply,
        operation: Operation::SendMessages,
        ..ReplyHeader::default()
    };
    msg
}

fn make_reply_with_checksum(
    client: u128,
    request: u64,
    commit: u64,
    request_checksum: u128,
) -> Message<ReplyHeader> {
    let header_size = std::mem::size_of::<ReplyHeader>();
    let mut msg = Message::<ReplyHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<ReplyHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes are valid");
    *header = ReplyHeader {
        client,
        request,
        commit,
        request_checksum,
        // Real size so codec-roundtripped replies re-parse.
        size: header_size as u32,
        command: Command::Reply,
        operation: Operation::SendMessages,
        ..ReplyHeader::default()
    };
    msg
}

#[test]
fn given_ended_and_live_sessions_when_listing_active_should_yield_only_live_identities() {
    let mut table = ClientTable::new(8);
    for (client, user, epoch) in [(1, 11, 10), (2, 22, 20), (3, 11, 30)] {
        table
            .commit_register(client, user, [0x5a; 32], make_register_reply(client, epoch))
            .unwrap();
    }
    table.end_user_sessions(22, 40);

    let mut active: Vec<_> = table.active_sessions().collect();
    active.sort_unstable();

    assert_eq!(active, [(1, 11, 10), (3, 11, 30)]);
}

#[test]
fn to_from_snapshot_round_trips_epochs_and_watermarks() {
    let mut table = ClientTable::new(8);
    table
        .commit_register(1, 11, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    table
        .commit_register(2, 22, [0x5a; 32], make_register_reply(2, 20))
        .unwrap();
    // Client 1 committed request 5; its reply is the entry's latest.
    table.commit_reply(1, 11, make_reply_with_checksum(1, 5, 30, 0xbeef));

    let restored = ClientTable::from_snapshot(table.to_snapshot()).unwrap();

    // Fences and dedup history survive, and the index is rebuilt (every
    // accessor reads through it).
    assert_eq!(restored.get_epoch(1), Some(10));
    assert_eq!(restored.get_epoch(2), Some(20));
    assert_eq!(restored.get_watermark(1), Some(5));
    assert_eq!(restored.get_watermark(2), Some(0));
    assert_eq!(restored.get_user_id(1), Some(11));
    // Replaying request 5 is a dedup hit, not a re-execution: at-most-once
    // holds across a restart, and the original bytes still answer it.
    match restored.check_request(1, 10, 5, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => assert_eq!(cached.header().request, 5),
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected Duplicate, got {other:?}"),
    }
    assert!(matches!(
        restored.check_request(1, 10, 5, Operation::StoreConsumerOffset),
        RequestStatus::OperationMismatch { request: 5 }
    ));
    // A zombie holding the pre-restart epoch of a since-rebound client is
    // still fenced, so the fence is not weakened by the round trip.
    assert!(matches!(
        restored.check_request(1, 9, 6, Operation::SendMessages),
        RequestStatus::Fenced {
            current: 10,
            received: 9
        }
    ));
    // A client that never registered is still unknown.
    assert!(matches!(
        restored.check_request(3, 1, 1, Operation::SendMessages),
        RequestStatus::NoSession
    ));
}

// Only the entry's latest reply is persisted, so a retransmit of an older
// ring entry is refused execution rather than answered from cache.
#[test]
fn snapshot_drops_stale_ring_replies_but_keeps_at_most_once() {
    let mut table = ClientTable::new(4);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 5, 20));
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 6, 21));

    let restored = ClientTable::from_snapshot(table.to_snapshot()).unwrap();

    assert!(matches!(
        restored.check_request(1, 10, 5, Operation::SendMessages),
        RequestStatus::AlreadyApplied {
            request: 5,
            watermark: 6
        }
    ));
}

#[test]
fn from_snapshot_preserves_committed_capacity_and_slot_identity() {
    let mut table = ClientTable::new(8);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    let mut snapshot = table.to_snapshot();
    snapshot.slots[0].0 = 5;

    let restored = ClientTable::from_snapshot(snapshot).unwrap();
    assert_eq!(restored.capacity(), 8);
    assert_eq!(
        restored.get_epoch(1),
        Some(10),
        "the committed slot identity must survive recovery"
    );
}

#[test]
fn from_snapshot_rejects_two_entries_in_one_slot() {
    let mut table = ClientTable::new(2);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    table
        .commit_register(2, TEST_USER_ID, [0x5a; 32], make_register_reply(2, 20))
        .unwrap();
    let mut snapshot = table.to_snapshot();
    snapshot.slots[1].0 = snapshot.slots[0].0;

    assert!(matches!(
        ClientTable::from_snapshot(snapshot),
        Err(ClientTableDecodeError::DuplicateSlot { slot: 0 })
    ));
}

#[test]
fn from_snapshot_rejects_a_slot_index_past_the_ceiling() {
    // The capacity is allocated from this index, so an out-of-range one must be
    // refused before the allocation rather than sized from.
    let mut table = ClientTable::new(2);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    let mut snapshot = table.to_snapshot();
    snapshot.slots[0].0 = u32::MAX;

    assert!(matches!(
        ClientTable::from_snapshot(snapshot),
        Err(ClientTableDecodeError::SlotOutOfRange { .. })
    ));
}

#[test]
fn from_snapshot_rejects_duplicate_client_ids() {
    let mut table = ClientTable::new(2);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    table
        .commit_register(2, TEST_USER_ID, [0x5a; 32], make_register_reply(2, 20))
        .unwrap();
    let mut snapshot = table.to_snapshot();
    snapshot.slots[1].1 = snapshot.slots[0].1.clone();

    assert!(matches!(
        ClientTable::from_snapshot(snapshot),
        Err(ClientTableDecodeError::DuplicateClientId {
            slot: 1,
            first_slot: 0,
            client_id: 1
        })
    ));
}

#[test]
fn from_snapshot_rejects_invalid_reply_bytes() {
    let mut table = ClientTable::new(2);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    let mut snapshot = table.to_snapshot();
    snapshot.slots[0].1.reply = vec![0xff; 8];

    assert!(matches!(
        ClientTable::from_snapshot(snapshot),
        Err(ClientTableDecodeError::InvalidReply { slot: 0, .. })
    ));
}

#[test]
fn recovered_registry_refuses_inconsistent_session_protection() {
    let mut table = ClientTable::new(2);
    table
        .commit_register(
            1,
            TEST_USER_ID,
            [0x5a; BIND_SECRET_BYTES],
            make_register_reply(1, 10),
        )
        .unwrap();
    table.commit_reply(1, TEST_USER_ID, make_reply_with_checksum(1, 5, 30, 0xbeef));
    let valid = table.to_snapshot();
    for corruption in [
        "zero epoch",
        "future epoch",
        "watermark",
        "end marker",
        "regressing end marker",
        "foreign receipt",
        "zero client",
    ] {
        let mut snapshot = valid.clone();
        let entry = &mut snapshot.slots[0].1;
        match corruption {
            "zero client" => {
                entry.client_id = RESERVED_CLIENT_ID;
                entry.reply = make_reply_with_checksum(RESERVED_CLIENT_ID, 5, 30, 0xbeef)
                    .as_slice()
                    .to_vec();
            }
            "zero epoch" => entry.epoch = 0,
            "future epoch" => entry.epoch = 31,
            "watermark" => entry.watermark = 6,
            "end marker" => entry.ended_op = Some(30),
            "regressing end marker" => entry.ended_op = Some(29),
            "foreign receipt" => {
                entry.reply = make_reply_with_checksum(2, 5, 30, 0xbeef)
                    .as_slice()
                    .to_vec();
            }
            _ => unreachable!(),
        }
        assert!(
            matches!(
                ClientTable::from_snapshot(snapshot),
                Err(ClientTableDecodeError::InvalidEntry { .. })
            ),
            "accepted registry corruption: {corruption}"
        );
    }
    assert!(ClientTable::from_snapshot(valid).is_ok());
}

#[test]
fn given_a_token_created_at_or_after_registration_when_restoring_should_refuse_both_formats() {
    let (mut table, epoch) = table_with_client();
    for (token_id, valid) in [
        (0, true),
        (epoch - 1, true),
        (epoch, false),
        (epoch + 1, false),
    ] {
        table.slots[0].as_mut().expect("registered client").token_id = token_id;
        let checkpoint = ClientTable::from_snapshot(table.to_snapshot()).is_ok();
        let transfer = ClientTable::decode(&table.encode()).is_ok();
        assert_eq!(
            (checkpoint, transfer),
            (valid, valid),
            "token op {token_id}, registration op {epoch}"
        );
    }
}

#[test]
fn given_revoked_user_when_recovered_should_preserve_tombstones_and_receipts() {
    const CLIENT: u128 = 7;
    const EPOCH: u64 = 10;
    const END: u64 = 40;
    let secret = [0x5a; BIND_SECRET_BYTES];
    for self_revocation in [
        None,
        Some(Operation::UpdateUserResolved),
        Some(Operation::DeleteUser),
    ] {
        let mut table = ClientTable::new(1);
        table
            .commit_register(
                CLIENT,
                TEST_USER_ID,
                bind_verifier(CLIENT, TEST_USER_ID, &secret),
                make_register_reply(CLIENT, EPOCH),
            )
            .unwrap();
        let attachment = table.attach_session(CLIENT, EPOCH, TEST_USER_ID).unwrap();
        let mut receipt = make_reply_for(CLIENT, 5, END - 1);
        assert_eq!(
            table.commit_reply(CLIENT, TEST_USER_ID, receipt.clone()),
            CommitReply::Cached
        );
        let ended = table.end_user_sessions(TEST_USER_ID, END);
        assert_eq!(ended.len(), 1);
        if let Some(operation) = self_revocation {
            receipt = make_reply_for(CLIENT, 6, END).transmute_header(|old, header| {
                *header = old;
                header.operation = operation;
            });
            assert_eq!(
                table.commit_reply(CLIENT, TEST_USER_ID, receipt.clone()),
                CommitReply::Cached
            );
        }
        assert!(!attachment.is_valid());
        for mut restored in [
            ClientTable::from_snapshot(table.to_snapshot()).unwrap(),
            ClientTable::decode(&table.encode()).unwrap(),
        ] {
            assert_eq!(restored.ended_sessions().collect::<Vec<_>>(), ended);
            assert_eq!(
                restored.get_reply(CLIENT).unwrap().as_bytes(),
                receipt.as_slice()
            );
            assert!(restored.bind_session(CLIENT, EPOCH, &secret).is_err());
            assert!(matches!(
                restored.check_request(CLIENT, EPOCH, 7, Operation::SendMessages),
                RequestStatus::NoSession
            ));
            assert_eq!(restored.finalize_sessions_through(END), 1);
            assert_eq!(restored.count(), 0);
        }
    }
}

#[test]
fn given_self_deactivation_through_generic_patch_when_validating_protection_should_accept_resolved_operation()
 {
    const CLIENT: u128 = 7;
    const EPOCH: u64 = 10;
    const END: u64 = 40;
    let secret = [0x5a; BIND_SECRET_BYTES];
    for (operation, accepted) in [
        (Operation::UpdateUserResolved, true),
        (Operation::UpdateStreamResolved, false),
        (Operation::UpdateTopicResolved, false),
    ] {
        let mut table = ClientTable::new(1);
        table
            .commit_register(
                CLIENT,
                TEST_USER_ID,
                bind_verifier(CLIENT, TEST_USER_ID, &secret),
                make_register_reply(CLIENT, EPOCH),
            )
            .unwrap();
        table.commit_reply(CLIENT, TEST_USER_ID, make_reply_for(CLIENT, 5, END - 1));
        assert_eq!(table.end_user_sessions(TEST_USER_ID, END).len(), 1);
        let receipt = make_reply_for(CLIENT, 6, END).transmute_header(|old, header| {
            *header = old;
            header.operation = operation;
        });
        table.commit_reply(CLIENT, TEST_USER_ID, receipt);
        assert_eq!(
            ClientTable::from_snapshot(table.to_snapshot()).is_ok(),
            accepted,
            "{operation:?}"
        );
    }
}

#[test]
fn given_resolved_update_receipt_when_retrying_client_operation_should_return_cached_reply() {
    for resolved in [
        Operation::UpdateStreamResolved,
        Operation::UpdateTopicResolved,
        Operation::UpdateUserResolved,
    ] {
        let (mut table, epoch) = table_with_client();
        let reply = make_reply_for(1, 1, 11).transmute_header(|old, header| {
            *header = old;
            header.operation = resolved;
        });
        table.commit_reply(1, TEST_USER_ID, reply.clone());
        for restored in [
            ClientTable::from_snapshot(table.to_snapshot()).unwrap(),
            ClientTable::decode(&table.encode()).unwrap(),
        ] {
            let RequestStatus::Duplicate(cached) =
                restored.check_request(1, epoch, 1, Operation::UpdateResource)
            else {
                panic!("lost the receipt for {resolved:?}");
            };
            assert_eq!(cached.into_message().as_slice(), reply.as_slice());
            assert!(matches!(
                restored.check_request(1, epoch, 1, Operation::DeleteStream),
                RequestStatus::OperationMismatch { .. }
            ));
        }
    }
}

/// A request admitted before its user's revocation committed commits
/// right behind it. Its session already ended, so the op stays uncertain.
#[test]
fn given_revoked_user_when_a_pipelined_request_commits_should_keep_the_tombstone() {
    const REVOKER: u128 = 7;
    const PIPELINED: u128 = 8;
    const REVOKER_EPOCH: u64 = 10;
    const PIPELINED_EPOCH: u64 = 11;
    const END: u64 = 40;
    let secret = [0x5a; BIND_SECRET_BYTES];
    for self_revocation in [
        None,
        Some(Operation::UpdateUserResolved),
        Some(Operation::DeleteUser),
    ] {
        let mut table = ClientTable::new(2);
        for (client, epoch) in [(REVOKER, REVOKER_EPOCH), (PIPELINED, PIPELINED_EPOCH)] {
            table
                .commit_register(
                    client,
                    TEST_USER_ID,
                    bind_verifier(client, TEST_USER_ID, &secret),
                    make_register_reply(client, epoch),
                )
                .unwrap();
        }
        let ended = table.end_user_sessions(TEST_USER_ID, END);
        if let Some(operation) = self_revocation {
            let revocation = make_reply_for(REVOKER, 1, END).transmute_header(|old, header| {
                *header = old;
                header.operation = operation;
            });
            assert_eq!(
                table.commit_reply(REVOKER, TEST_USER_ID, revocation),
                CommitReply::Cached,
                "the revoking op commits at the end marker itself"
            );
        }
        let at_end = table.encode();
        assert_eq!(
            table.commit_reply(
                PIPELINED,
                TEST_USER_ID,
                make_reply_for(PIPELINED, 1, END + 1)
            ),
            CommitReply::SessionEnded { ended_op: END },
            "{self_revocation:?}"
        );
        let transferred = table.encode();
        assert!(
            transferred == at_end,
            "{self_revocation:?}: an op after the end must leave the table unchanged"
        );
        let revoker_receipt = if self_revocation.is_some() {
            END
        } else {
            REVOKER_EPOCH
        };
        for restored in [
            ClientTable::from_snapshot(table.to_snapshot()).expect("checkpoint must restore"),
            ClientTable::decode(&transferred).expect("state transfer must decode"),
        ] {
            assert_eq!(restored.ended_sessions().collect::<Vec<_>>(), ended);
            assert_eq!(
                restored
                    .get_reply(REVOKER)
                    .map(|receipt| receipt.header().commit),
                Some(revoker_receipt)
            );
            assert_eq!(restored.get_watermark(PIPELINED), Some(REGISTER_REQUEST_ID));
        }
    }
}

/// Register client 1 (register commit stamped at op 10). Returns
/// (table, epoch=1).
fn table_with_client() -> (ClientTable, u64) {
    let mut table = ClientTable::new(10);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    let epoch = table.get_epoch(1).expect("just registered");
    (table, epoch)
}

#[test]
fn given_committed_rejection_when_receipt_is_restored_should_preserve_final_result_proof() {
    const CLIENT: u128 = 1;
    const REQUEST: u64 = 1;
    const COMMIT: u64 = 11;
    let (mut table, epoch) = table_with_client();
    let request = RoutedRequestHeader {
        client: CLIENT,
        session: epoch,
        request: REQUEST,
        operation: Operation::CreateUser,
        ..Default::default()
    };
    let code = IggyError::UserAlreadyExists.as_code();
    let uncommitted = crate::build_result_rejection_reply(&request, COMMIT, code);
    assert!(!uncommitted.header().has_committed_result());
    let prepare = PrepareHeader {
        client: CLIENT,
        request: REQUEST,
        op: COMMIT,
        operation: request.operation,
        ..Default::default()
    };
    let committed = crate::build_reply_message_with(&prepare, REJECTION_SECTION_LEN, |body| {
        write_rejection_section(body, code);
    });
    assert_eq!(uncommitted.header().op, committed.header().op);
    assert_eq!(uncommitted.header().commit, committed.header().commit);
    assert_eq!(uncommitted.body(), committed.body());
    assert!(committed.header().has_committed_result());
    assert_eq!(
        table.commit_reply(CLIENT, TEST_USER_ID, committed.clone()),
        CommitReply::Cached
    );

    for restored in [
        ClientTable::from_snapshot(table.to_snapshot()).unwrap(),
        ClientTable::decode(&table.encode()).unwrap(),
    ] {
        let RequestStatus::Duplicate(reply) =
            restored.check_request(CLIENT, epoch, REQUEST, request.operation)
        else {
            panic!("restored committed rejection must remain available to a retry");
        };
        assert_eq!(reply.as_bytes(), committed.as_slice());
        let reply = reply.into_message();
        assert!(reply.header().has_committed_result());
        assert_eq!(result_code(reply.body()), Some(code));
    }
}

// Registration tests

#[test]
fn register_epoch_is_the_register_commit_op() {
    let mut table = ClientTable::new(10);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 42))
        .unwrap();
    assert_eq!(table.get_epoch(1), Some(42));
    assert_eq!(table.get_watermark(1), Some(0));
    assert_eq!(table.get_user_id(1), Some(TEST_USER_ID));
    assert_eq!(table.count(), 1);
}

// Each entry keeps the user id it registered with; lookups are per-client.
#[test]
fn register_stores_user_id() {
    let mut table = ClientTable::new(10);
    table
        .commit_register(1, 11, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    table
        .commit_register(2, 22, [0x5a; 32], make_register_reply(2, 20))
        .unwrap();
    assert_eq!(table.get_user_id(1), Some(11));
    assert_eq!(table.get_user_id(2), Some(22));
    assert_eq!(
        table.get_user_id(3),
        None,
        "unregistered client has no user"
    );
}

// Epoch fence tests

#[test]
fn check_request_no_session() {
    let table = ClientTable::new(10);
    // Not registered: valid epoch/request but no entry.
    assert!(matches!(
        table.check_request(1, 99, 1, Operation::SendMessages),
        RequestStatus::NoSession
    ));
}

// Epochs are only handed out by register replies; a newer-than-minted
// epoch is a client bug, distinct from the zombie case.
#[test]
fn check_request_future_epoch_is_client_bug() {
    let (table, epoch) = table_with_client();
    match table.check_request(1, epoch + 1, 1, Operation::SendMessages) {
        RequestStatus::EpochAhead { current, received } => {
            assert_eq!(current, epoch);
            assert_eq!(received, epoch + 1);
        }
        other @ (RequestStatus::New
        | RequestStatus::Duplicate(_)
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }) => panic!("expected EpochAhead, got {other:?}"),
    }
}

// Watermark tests

#[test]
fn check_request_above_watermark_is_new() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));
    assert!(matches!(
        table.check_request(1, epoch, 2, Operation::SendMessages),
        RequestStatus::New
    ));
}

// No contiguity requirement: a jump past the watermark executes. The
// watermark records the highest committed request, not a sequence.
#[test]
fn check_request_jump_above_watermark_is_new() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));
    assert!(matches!(
        table.check_request(1, epoch, 9, Operation::SendMessages),
        RequestStatus::New
    ));
    // And committing the jump moves the watermark to it.
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 9, 12));
    assert_eq!(table.get_watermark(1), Some(9));
}

// The shape a client that spends request ids off the metadata plane
// produces: partition-plane ids never reach this table, so the next
// metadata request arrives with a gap under it. It executes, moves the
// watermark to itself, and its retry still replays the original reply --
// gaps cost the skipped ids and nothing else.
#[test]
fn check_request_dedups_a_metadata_request_that_arrives_after_a_gap() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));
    // Requests 2..=5 went to the partition plane, which keeps no table.
    assert!(matches!(
        table.check_request(1, epoch, 6, Operation::SendMessages),
        RequestStatus::New
    ));

    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 6, 12));
    assert_eq!(table.get_watermark(1), Some(6));
    match table.check_request(1, epoch, 6, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => {
            assert_eq!(cached.header().request, 6);
            assert_eq!(
                cached.header().commit,
                12,
                "the original reply, not a re-run"
            );
        }
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => {
            panic!("expected the gapped request to dedup, got {other:?}")
        }
    }
}

#[test]
fn check_request_duplicate_at_watermark() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));
    match table.check_request(1, epoch, 1, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => assert_eq!(cached.header().request, 1),
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected Duplicate, got {other:?}"),
    }
}

// Below-watermark duplicate with the original still in the ring answers
// with the original bytes.
#[test]
fn check_request_below_watermark_hits_ring() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 2, 12));
    match table.check_request(1, epoch, 1, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => {
            assert_eq!(cached.header().request, 1, "original reply, not latest");
            assert_eq!(cached.header().commit, 11, "original commit op");
        }
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => {
            panic!("expected Duplicate from ring, got {other:?}")
        }
    }
}

// Below-watermark duplicate whose reply aged out of the ring is refused
// execution with nothing to replay.
#[test]
fn check_request_below_watermark_past_retention_is_already_applied() {
    let (mut table, epoch) = table_with_client();
    // Enough small replies to exhaust the byte budget several times over,
    // so the oldest are certain to have been dropped.
    let requests = (REPLY_RING_RETENTION_BYTES / size_of::<ReplyHeader>() + 8) as u64;
    for request in 1..=requests {
        table.commit_reply(1, TEST_USER_ID, make_reply_for(1, request, 10 + request));
    }
    match table.check_request(1, epoch, 1, Operation::SendMessages) {
        RequestStatus::AlreadyApplied { request, watermark } => {
            assert_eq!(request, 1);
            assert_eq!(watermark, requests);
        }
        other @ (RequestStatus::New
        | RequestStatus::Duplicate(_)
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected AlreadyApplied, got {other:?}"),
    }
    // The newest still answers with its own bytes.
    match table.check_request(1, epoch, requests, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => assert_eq!(cached.header().request, requests),
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected Duplicate, got {other:?}"),
    }
}

// A retry that arrives after more commits than the floor holds still gets
// its original bytes back: retention past the floor is budgeted in bytes,
// and small replies are what a late retrier usually has outstanding.
#[test]
fn a_late_retry_replays_while_the_retention_budget_holds_it() {
    let (mut table, epoch) = table_with_client();
    let requests = REPLY_RING_CAPACITY as u64 + 2;
    for request in 1..=requests {
        table.commit_reply(1, TEST_USER_ID, make_reply_for(1, request, 10 + request));
    }

    match table.check_request(1, epoch, 1, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => {
            assert_eq!(cached.header().request, 1);
            assert_eq!(
                cached.header().commit,
                11,
                "the original reply, not a re-run"
            );
        }
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => {
            panic!("expected the original reply to replay, got {other:?}")
        }
    }
}

// Heavy replies stay bounded by the floor, so the deeper retention cannot
// be turned into a memory amplifier by a client polling large batches.
#[test]
fn heavy_replies_are_retained_only_to_the_floor() {
    let (mut table, epoch) = table_with_client();
    let requests = REPLY_RING_CAPACITY as u64 + 2;
    for request in 1..=requests {
        table.commit_reply(1, TEST_USER_ID, make_big_reply(1, request, 10 + request));
    }

    // The floor counts the register reply out: it aged out first, leaving
    // the last REPLY_RING_CAPACITY app replies.
    let oldest_retained = requests - REPLY_RING_CAPACITY as u64 + 1;
    assert!(matches!(
        table.check_request(1, epoch, oldest_retained - 1, Operation::SendMessages),
        RequestStatus::AlreadyApplied { .. }
    ));
    assert!(matches!(
        table.check_request(1, epoch, oldest_retained, Operation::SendMessages),
        RequestStatus::Duplicate(_)
    ));
}

// Dedup across view change. Backup inherits client_table via
// commit_journal; on failover, retry must return ORIGINAL cached reply
// (same request, same commit op), no re-execution. Pipeline state is
// on PipelineEntry, so view-change cleanup doesn't touch slots.
// Simulator test covers end-to-end; this is the unit invariant.
#[test]
fn duplicate_survives_view_change_reset() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));

    match table.check_request(1, epoch, 1, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => {
            assert_eq!(cached.header().client, 1, "original client_id");
            assert_eq!(cached.header().request, 1, "ORIGINAL request, not re-issue");
            assert_eq!(
                cached.header().commit,
                11,
                "ORIGINAL commit op (no re-exec)"
            );
        }
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected Duplicate, got {other:?}"),
    }
}

#[test]
fn check_request_rejects_another_operation_at_watermark() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_with_checksum(1, 1, 11, 0xAA));
    match table.check_request(1, epoch, 1, Operation::StoreConsumerOffset) {
        RequestStatus::OperationMismatch { request } => assert_eq!(request, 1),
        other @ (RequestStatus::New
        | RequestStatus::Duplicate(_)
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected OperationMismatch, got {other:?}"),
    }
    assert!(matches!(
        table.check_request(1, epoch, 1, Operation::SendMessages),
        RequestStatus::Duplicate(_)
    ));
}

#[test]
fn check_request_rejects_another_operation_below_watermark() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_with_checksum(1, 1, 11, 0xAA));
    table.commit_reply(1, TEST_USER_ID, make_reply_with_checksum(1, 2, 12, 0xBB));
    assert!(matches!(
        table.check_request(1, epoch, 1, Operation::SendMessages),
        RequestStatus::Duplicate(_)
    ));
    assert!(matches!(
        table.check_request(1, epoch, 1, Operation::StoreConsumerOffset),
        RequestStatus::OperationMismatch { request: 1 }
    ));
}

#[test]
fn check_request_replays_projected_operations_after_recovery() {
    for (request_operation, prepared_operation) in [
        (
            Operation::CreateTopic,
            Operation::CreateTopicWithAssignments,
        ),
        (
            Operation::CreatePartitions,
            Operation::CreatePartitionsWithAssignments,
        ),
        (Operation::DeleteSegments, Operation::TruncatePartition),
    ] {
        let (mut table, epoch) = table_with_client();
        let reply = make_reply_for(1, 1, 11).transmute_header(|old, header| {
            *header = old;
            header.operation = prepared_operation;
        });
        table.commit_reply(1, TEST_USER_ID, reply.clone());
        for restored in [
            ClientTable::from_snapshot(table.to_snapshot()).unwrap(),
            ClientTable::decode(&table.encode()).unwrap(),
        ] {
            let RequestStatus::Duplicate(cached) =
                restored.check_request(1, epoch, 1, request_operation)
            else {
                panic!("lost the receipt for {request_operation:?}");
            };
            assert_eq!(cached.into_message().as_slice(), reply.as_slice());
            assert!(matches!(
                restored.check_request(1, epoch, 1, Operation::UpdateResource),
                RequestStatus::OperationMismatch { .. }
            ));
        }
    }
}

// Commit tests

#[test]
fn commit_caches_reply() {
    let (mut table, _epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));
    let cached = table.get_reply(1).expect("should have cached reply");
    assert_eq!(cached.header().request, 1);
}

#[test]
fn commit_updates_preserves_epoch() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 2, 12));
    assert_eq!(table.get_reply(1).unwrap().header().request, 2);
    assert_eq!(table.get_epoch(1), Some(epoch));
    assert_eq!(table.count(), 1);
}

// Same request re-committed (WAL replay shape): replace in place, no
// ring push - two cached replies for one request number would make
// duplicate lookups ambiguous.
#[test]
fn commit_reply_same_request_replaces_in_place() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11));
    assert_eq!(
        table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 11)),
        CommitReply::Cached,
        "a replay at the latest commit op is not a regression"
    );
    assert_eq!(table.get_watermark(1), Some(1));
    match table.check_request(1, epoch, 1, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => assert_eq!(cached.header().request, 1),
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected Duplicate, got {other:?}"),
    }
    let retained: Vec<u64> = table.slots[0]
        .as_ref()
        .expect("registered client")
        .ring
        .iter()
        .map(|reply| reply.header().request)
        .collect();
    assert_eq!(retained, [REGISTER_REQUEST_ID, 1]);
    assert!(
        ClientTable::decode(&table.encode()).is_ok(),
        "the replayed table must stay transferable"
    );
}

// Eviction tests

// Capacity resize (boot-only)

// --- ClientTableMode::PartitionSlice: watermark-only dedup ---
//
// One consensus group's slice. No register mints entries here, no reply is
// cached, and slots grow on demand, so these pin the behaviour the
// partition plane actually relies on.

const SLICE_USER: u32 = 3;

fn slice(clients_max: usize) -> ClientTable {
    ClientTable::with_mode(clients_max, ClientTableMode::PartitionSlice)
}

fn watermark(client: u128, watermark: u64, latest_commit: u64) -> DedupWatermark {
    DedupWatermark {
        client,
        user_id: SLICE_USER,
        watermark,
        latest_commit,
        committed_window: 1,
        session: 0,
        reply: Vec::new(),
    }
}

fn receipt_watermark(client: u128, request: u64, commit: u64) -> DedupWatermark {
    let mut reply = Message::<ReplyHeader>::new(size_of::<ReplyHeader>() + size_of::<u32>());
    reply = reply.transmute_header(|_, header: &mut ReplyHeader| {
        *header = ReplyHeader {
            client,
            request,
            commit,
            command: Command::Reply,
            operation: iggy_binary_protocol::Operation::StoreConsumerOffset,
            size: (size_of::<ReplyHeader>() + size_of::<u32>()) as u32,
            ..Default::default()
        };
    });
    DedupWatermark {
        session: 42,
        reply: reply.as_slice().to_vec(),
        ..watermark(client, request, commit)
    }
}

fn clients_of(table: &ClientTable) -> Vec<u128> {
    table
        .watermarks_sorted()
        .into_iter()
        .map(|entry| entry.client)
        .collect()
}

#[test]
fn given_partition_slice_when_commit_replayed_should_be_idempotent() {
    let mut table = slice(4);
    table.commit_request(7, SLICE_USER, 5, 100).unwrap();
    table.commit_request(7, SLICE_USER, 5, 100).unwrap();
    table.commit_request(7, SLICE_USER, 5, 100).unwrap();

    assert_eq!(table.watermarks_sorted(), vec![watermark(7, 5, 100)]);
}

#[test]
fn given_partition_slice_when_filled_to_cap_should_grow_without_holes() {
    // The lazily grown array must hand out every index once and never
    // rescan for a hole that cannot exist below the cap.
    let mut table = slice(64);
    for client in 1..=64u128 {
        table
            .commit_request(client, SLICE_USER, 1, client as u64)
            .unwrap();
    }

    assert_eq!(table.count(), 64);
    assert_eq!(table.slots.len(), 64);
    assert!(table.slots.iter().all(Option::is_some));
}

#[test]
fn given_partition_slice_when_install_exceeds_local_cap_should_preserve_committed_limit() {
    let mut table = slice(2);
    table
        .install_watermarks(
            3,
            [
                receipt_watermark(1, 1, 300),
                receipt_watermark(2, 1, 100),
                receipt_watermark(3, 1, 200),
            ],
        )
        .unwrap();
    assert_eq!(table.capacity(), 3);
    assert_eq!(clients_of(&table), vec![1, 2, 3]);
}

#[test]
fn given_partition_slice_when_exported_should_sort_ascending_by_client() {
    let mut table = slice(8);
    for (commit_op, client) in [30u128, 10, 20].into_iter().enumerate() {
        table
            .commit_request(client, SLICE_USER, 1, commit_op as u64)
            .unwrap();
    }

    assert_eq!(clients_of(&table), vec![10, 20, 30]);
}

#[test]
fn given_partition_slice_when_client_is_reserved_zero_should_record_nothing() {
    // Zero is reserved cluster-wide and refused at every ingress; a commit
    // or install that still carries it degrades to no entry, not a panic.
    let mut table = slice(4);
    assert!(table.commit_request(0, SLICE_USER, 5, 100).is_err());
    assert!(
        table
            .install_watermarks(
                4,
                [receipt_watermark(0, 5, 100), receipt_watermark(1, 1, 101)]
            )
            .is_err()
    );
    assert_eq!(clients_of(&table), [] as [u128; 0]);
}

/// Each rejected watermark breaks one rule, and every other rule holds.
#[test]
fn given_one_broken_watermark_rule_when_installing_should_reject_it_and_keep_the_table() {
    type Edit = fn(&mut DedupWatermark);
    const WATERMARK: u64 = COMMITTED_WINDOW_BITS;
    fn edit_reply(entry: &mut DedupWatermark, edit: fn(&mut ReplyHeader)) {
        let reply =
            Message::<ReplyHeader>::try_from(Owned::<MESSAGE_ALIGN>::copy_from_slice(&entry.reply))
                .unwrap();
        entry.reply = reply
            .transmute_header(|old, header: &mut ReplyHeader| {
                *header = old;
                edit(header);
            })
            .as_slice()
            .to_vec();
    }
    // The receipt is the oldest request that the window still covers.
    let valid = DedupWatermark {
        watermark: WATERMARK,
        committed_window: 1 | 1 << (COMMITTED_WINDOW_BITS - 1),
        ..receipt_watermark(7, 1, 100)
    };
    let mut table = slice(1);
    table.install_watermarks(1, [valid.clone()]).unwrap();
    assert_eq!(table.watermarks_sorted(), std::slice::from_ref(&valid));

    let invalid_watermarks: [(&str, Edit); 3] = [
        ("client 0", |entry| entry.client = 0),
        ("session 0", |entry| entry.session = 0),
        ("watermark not committed", |entry| {
            entry.committed_window = 1 << (COMMITTED_WINDOW_BITS - 1);
        }),
    ];
    let invalid_replies: [(&str, Edit); 8] = [
        ("reply of another client", |entry| {
            edit_reply(entry, |header| header.client = 8);
        }),
        ("reply above the watermark", |entry| {
            edit_reply(entry, |header| header.request = WATERMARK + 1);
        }),
        ("reply below the window", |entry| {
            edit_reply(entry, |header| header.request = 0);
        }),
        ("reply not committed in the window", |entry| {
            entry.committed_window = 1;
        }),
        ("reply of another commit", |entry| {
            edit_reply(entry, |header| header.commit = 101);
        }),
        ("reply at commit 0", |entry| {
            entry.latest_commit = 0;
            edit_reply(entry, |header| header.commit = 0);
        }),
        ("reply size differs from its bytes", |entry| {
            entry.reply.push(0);
        }),
        ("reply of a non-receipt operation", |entry| {
            edit_reply(entry, |header| header.operation = Operation::Register);
        }),
    ];
    let mut install = |edit: Edit| {
        let mut entry = valid.clone();
        edit(&mut entry);
        table.install_watermarks(1, [entry])
    };
    for (rule, edit) in invalid_watermarks {
        assert!(
            matches!(
                install(edit),
                Err(ClientTableWireError::InvalidWatermark { .. })
            ),
            "{rule}"
        );
    }
    for (rule, edit) in invalid_replies {
        assert!(
            matches!(install(edit), Err(ClientTableWireError::InvalidReply)),
            "{rule}"
        );
    }
    assert!(matches!(
        table.install_watermarks(1, [valid.clone(), valid.clone()]),
        Err(ClientTableWireError::TooManyEntries { count: 2, max: 1 })
    ));
    assert_eq!(table.watermarks_sorted(), [valid]);
}

#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "a reply-caching table must use commit_reply")]
fn given_metadata_table_when_commit_request_called_should_panic() {
    ClientTable::new(4)
        .commit_request(7, SLICE_USER, 1, 1)
        .unwrap();
}

#[test]
fn given_registered_client_when_retry_names_another_token_should_refuse() {
    let mut table = ClientTable::new(1);
    let registration = RegisterRequest {
        credential: CredentialProof::token(1, 8),
        bind_verifier: [0x5a; BIND_SECRET_BYTES],
    };
    table
        .commit_registration(7, TEST_USER_ID, &registration, make_register_reply(7, 10))
        .unwrap();
    for token_id in [0, 9] {
        let mut different = registration;
        different.credential.token_id = token_id;
        different.credential.access_revision = 1;
        assert!(
            table
                .commit_registration(7, TEST_USER_ID, &different, make_register_reply(7, 11))
                .is_err()
        );
        assert_eq!(
            table.registered_session(7, TEST_USER_ID, registration.bind_verifier, token_id),
            Err(IggyError::Unauthenticated),
            "a retry naming token {token_id} must not resume the session of token 8"
        );
    }
    assert_eq!(
        table.registered_session(7, TEST_USER_ID, registration.bind_verifier, 8),
        Ok(Some(10))
    );
    assert_eq!(table.token_id(7), 8);
}

#[test]
fn login_retry_and_capacity_pressure_preserve_session_protection() {
    const CLIENT: u128 = 7;
    const EPOCH: u64 = 10;
    let secret = [0x5a; BIND_SECRET_BYTES];
    let verifier = bind_verifier(CLIENT, TEST_USER_ID, &secret);
    let mut table = ClientTable::new(1);
    table.commit_capacity(1).unwrap();
    table
        .commit_register(
            CLIENT,
            TEST_USER_ID,
            verifier,
            make_register_reply(CLIENT, EPOCH),
        )
        .unwrap();
    let (_, discovered, attached, token_id) = table.bind_session(CLIENT, 0, &secret).unwrap();
    assert_eq!(token_id, 0);
    assert_eq!(discovered, EPOCH);
    let second = table.attach_session(CLIENT, EPOCH, TEST_USER_ID).unwrap();
    table.commit_reply(
        CLIENT,
        TEST_USER_ID,
        make_reply_with_checksum(CLIENT, 1, 11, 0xbeef),
    );
    let original = table.get_reply(CLIENT).unwrap().as_bytes().to_vec();
    table
        .commit_register(
            CLIENT,
            TEST_USER_ID,
            verifier,
            make_register_reply(CLIENT, 20),
        )
        .unwrap();
    assert_eq!(table.get_epoch(CLIENT), Some(EPOCH));
    assert_eq!(table.get_watermark(CLIENT), Some(1));
    assert!(
        table
            .commit_register(
                CLIENT,
                TEST_USER_ID + 1,
                verifier,
                make_register_reply(CLIENT, 21)
            )
            .is_err()
    );
    assert!(
        table
            .commit_register(
                CLIENT,
                TEST_USER_ID,
                [0x6a; BIND_SECRET_BYTES],
                make_register_reply(CLIENT, 22)
            )
            .is_err()
    );
    assert!(
        table
            .commit_register(
                CLIENT + 1,
                TEST_USER_ID,
                verifier,
                make_register_reply(CLIENT + 1, 23)
            )
            .is_err()
    );
    assert!(attached.is_valid() && second.is_valid());
    let RequestStatus::Duplicate(reply) =
        table.check_request(CLIENT, EPOCH, 1, Operation::SendMessages)
    else {
        panic!("capacity pressure lost the committed result");
    };
    assert_eq!(reply.into_message().as_slice(), original);
    assert!(matches!(
        table.check_request(CLIENT, EPOCH, 1, Operation::StoreConsumerOffset),
        RequestStatus::OperationMismatch { .. }
    ));
}

#[test]
fn expired_logout_ends_session_after_client_max_request() {
    let (mut table, epoch) = table_with_client();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, u64::MAX, epoch + 1));
    let logout =
        make_reply_for(1, EXPIRED_SESSION_REQUEST_ID, epoch + 2).transmute_header(|old, header| {
            *header = old;
            header.operation = Operation::Logout;
        });
    assert!(table.commit_logout(1, TEST_USER_ID, epoch, logout).unwrap());
    assert_eq!(table.get_epoch(1), None);
    assert_eq!(table.ended_sessions().count(), 1);
}

#[test]
fn stale_logout_preserves_live_session_and_latest_receipt() {
    let (mut table, epoch) = table_with_client();
    let original = make_reply_for(1, 5, epoch + 1);
    table.commit_reply(1, TEST_USER_ID, original.clone());
    let attachment = table.attach_session(1, epoch, TEST_USER_ID).unwrap();
    for request in [1, 5] {
        let logout = make_reply_for(1, request, epoch + 2).transmute_header(|old, header| {
            *header = old;
            header.operation = Operation::Logout;
        });
        assert!(!table.commit_logout(1, TEST_USER_ID, epoch, logout).unwrap());
        assert!(attachment.is_valid());
        assert_eq!(
            table
                .get_reply(1)
                .unwrap()
                .clone()
                .into_message()
                .as_slice(),
            original.as_slice()
        );
        assert_eq!(table.ended_sessions().count(), 0);
    }
}

#[test]
fn logout_replay_survives_recovery_until_exact_finalization() {
    const CLIENT: u128 = 7;
    const EPOCH: u64 = 10;
    const END: u64 = 13;
    let secret = [0x5a; BIND_SECRET_BYTES];
    let verifier = bind_verifier(CLIENT, TEST_USER_ID, &secret);
    let mut table = ClientTable::new(1);
    table.commit_capacity(1).unwrap();
    table
        .commit_register(
            CLIENT,
            TEST_USER_ID,
            verifier,
            make_register_reply(CLIENT, EPOCH),
        )
        .unwrap();
    let attached = table.attach_session(CLIENT, EPOCH, TEST_USER_ID).unwrap();
    let reply = make_reply_with_checksum(CLIENT, 2, END, 0xbeef).transmute_header(|old, header| {
        *header = old;
        header.operation = iggy_binary_protocol::Operation::Logout;
    });
    assert!(
        !table
            .commit_logout(CLIENT, TEST_USER_ID, EPOCH - 1, reply.clone())
            .unwrap()
    );
    assert!(attached.is_valid());
    assert!(
        table
            .commit_logout(CLIENT, TEST_USER_ID, EPOCH, reply.clone())
            .unwrap()
    );
    assert!(!attached.is_valid());
    assert!(table.bind_session(CLIENT, EPOCH, &secret).is_err());
    assert!(
        table
            .commit_register(
                CLIENT + 1,
                TEST_USER_ID,
                verifier,
                make_register_reply(CLIENT + 1, END + 1)
            )
            .is_err()
    );
    for mut restored in [
        ClientTable::from_snapshot(table.to_snapshot()).unwrap(),
        ClientTable::decode(&table.encode()).unwrap(),
    ] {
        assert_eq!(restored.capacity(), 1);
        let RequestStatus::Duplicate(cached) =
            restored.check_request(CLIENT, EPOCH, 2, Operation::Logout)
        else {
            panic!("the ended session lost its Logout result");
        };
        assert_eq!(cached.into_message().as_slice(), reply.as_slice());
        assert_eq!(restored.finalize_sessions_through(END - 1), 0);
        assert_eq!(restored.count(), 1);
        assert_eq!(restored.finalize_sessions_through(END), 1);
        restored.set_capacity(20);
        assert_eq!(restored.capacity(), 1);
        restored
            .commit_register(
                CLIENT,
                TEST_USER_ID,
                verifier,
                make_register_reply(CLIENT, END + 2),
            )
            .unwrap();
        assert!(matches!(
            restored.check_request(CLIENT, EPOCH, 2, Operation::SendMessages),
            RequestStatus::Fenced { .. }
        ));
    }
}

#[test]
fn given_partition_receipts_when_requests_commit_should_retain_only_the_latest() {
    const CLIENT: u128 = 7;
    const SESSION: u64 = 42;
    const REQUESTS: u64 = 40;
    let mut table = slice(1);
    for request in 1..=REQUESTS {
        table
            .commit_partition_reply(
                TEST_USER_ID,
                SESSION,
                make_reply_for(CLIENT, request, request),
            )
            .unwrap();
    }
    let entry = table.slots[table.index[&CLIENT]].as_ref().unwrap();
    assert_eq!(
        entry.ring.len(),
        1,
        "only the unresolved result needs bytes"
    );
    assert_eq!(entry.latest().header().request, REQUESTS);
    assert!(matches!(
        table.check_partition_request(
            CLIENT,
            TEST_USER_ID,
            SESSION,
            REQUESTS - 1,
            Operation::SendMessages,
        ),
        RequestStatus::AlreadyApplied { .. }
    ));
    assert!(matches!(
        table.check_partition_request(
            CLIENT,
            TEST_USER_ID,
            SESSION,
            REQUESTS,
            Operation::SendMessages,
        ),
        RequestStatus::Duplicate(_)
    ));
}

#[test]
fn given_pinned_receipt_when_lower_request_commits_should_preserve_retry_result() {
    const CLIENT: u128 = 7;
    const SESSION: u64 = 42;
    const PINNED_REQUEST: u64 = 5;
    const PINNED_COMMIT: u64 = 100;
    const REORDERED_REQUEST: u64 = 3;
    let mut table = slice(1);
    let pinned = make_reply_with_checksum(CLIENT, PINNED_REQUEST, PINNED_COMMIT, 0xabcd);
    table
        .commit_partition_reply(TEST_USER_ID, SESSION, pinned.clone())
        .unwrap();
    let reordered = make_reply_with_checksum(CLIENT, REORDERED_REQUEST, PINNED_COMMIT + 1, 0xef01);
    for _ in 0..2 {
        let committed = table
            .commit_partition_reply(TEST_USER_ID, SESSION, reordered.clone())
            .unwrap();
        assert_eq!(committed.as_bytes(), reordered.as_slice());
        assert_eq!(table.watermarks_sorted()[0].latest_commit, PINNED_COMMIT);
        let mut restored = slice(1);
        restored
            .install_watermarks(1, table.watermarks_sorted())
            .unwrap();
        for retained in [&table, &restored] {
            let RequestStatus::Duplicate(cached) = retained.check_partition_request(
                CLIENT,
                TEST_USER_ID,
                SESSION,
                PINNED_REQUEST,
                Operation::SendMessages,
            ) else {
                panic!("the higher request lost its pinned receipt");
            };
            assert_eq!(cached.as_bytes(), pinned.as_slice());
            assert!(matches!(
                retained.check_partition_request(
                    CLIENT,
                    TEST_USER_ID,
                    SESSION,
                    REORDERED_REQUEST,
                    Operation::SendMessages,
                ),
                RequestStatus::AlreadyApplied {
                    request: REORDERED_REQUEST,
                    watermark: PINNED_REQUEST
                }
            ));
        }
    }
}

#[test]
fn given_missing_session_when_binding_should_distinguish_registration_uncertainty() {
    const CLIENT: u128 = 7;
    const SESSION: u64 = 42;
    let secret = [0x5a; BIND_SECRET_BYTES];
    let mut table = ClientTable::new(1);
    assert!(matches!(
        table.bind_session(CLIENT, SESSION, &secret),
        Err(IggyError::Unauthenticated)
    ));
    assert!(matches!(
        table.bind_session(CLIENT, 0, &secret),
        Err(IggyError::TransientNotAccepted)
    ));
    table
        .commit_register(
            CLIENT,
            TEST_USER_ID,
            bind_verifier(CLIENT, TEST_USER_ID, &secret),
            make_register_reply(CLIENT, SESSION),
        )
        .unwrap();
    assert!(matches!(
        table.bind_session(CLIENT, SESSION, &[0x6a; BIND_SECRET_BYTES]),
        Err(IggyError::Unauthenticated)
    ));
}

#[test]
fn given_partition_receipts_when_request_ids_skip_should_protect_only_committed_ids() {
    const CLIENT: u128 = 7;
    const SESSION: u64 = 42;
    let mut table = slice(1);
    for (request, commit) in [(1, 100), (5, 101)] {
        table
            .commit_partition_reply(
                TEST_USER_ID,
                SESSION,
                make_reply_for(CLIENT, request, commit),
            )
            .unwrap();
    }
    assert!(matches!(
        table.check_partition_request(CLIENT, TEST_USER_ID, SESSION, 3, Operation::SendMessages,),
        RequestStatus::New
    ));
    assert!(matches!(
        table.check_partition_request(CLIENT, TEST_USER_ID, SESSION, 1, Operation::SendMessages,),
        RequestStatus::AlreadyApplied {
            request: 1,
            watermark: 5
        }
    ));
    table
        .commit_partition_reply(
            TEST_USER_ID,
            SESSION,
            make_reply_for(CLIENT, COMMITTED_WINDOW_BITS + 10, 102),
        )
        .unwrap();
    assert!(matches!(
        table.check_partition_request(CLIENT, TEST_USER_ID, SESSION, 3, Operation::SendMessages,),
        RequestStatus::AlreadyApplied { .. }
    ));
    assert!(matches!(
        table.check_partition_request(
            CLIENT,
            TEST_USER_ID + 1,
            SESSION,
            COMMITTED_WINDOW_BITS + 11,
            Operation::SendMessages,
        ),
        RequestStatus::Fenced { .. }
    ));
}

#[test]
fn partition_pressure_and_transfer_preserve_the_exact_receipt() {
    let mut table = slice(1);
    table.commit_capacity(1).unwrap();
    let watermark = receipt_watermark(7, 5, 11);
    let reply = Message::<ReplyHeader>::try_from(Owned::copy_from_slice(&watermark.reply)).unwrap();
    let committed = table
        .commit_partition_reply(TEST_USER_ID, watermark.session, reply.clone())
        .unwrap();
    let mut changed = reply.clone();
    changed.as_mut_slice()[size_of::<ReplyHeader>()] ^= 1;
    let replayed = table
        .commit_partition_reply(TEST_USER_ID, watermark.session, changed)
        .unwrap();
    assert!(
        committed
            .into_wire_bytes()
            .shares_allocation(&replayed.into_wire_bytes())
    );
    assert!(
        table
            .commit_partition_reply(TEST_USER_ID + 1, watermark.session, reply.clone())
            .is_err()
    );
    let other = receipt_watermark(8, 1, 12);
    let other_reply =
        Message::<ReplyHeader>::try_from(Owned::copy_from_slice(&other.reply)).unwrap();
    assert!(matches!(
        table.commit_partition_reply(TEST_USER_ID, other.session, other_reply),
        Err(ClientTableWireError::TooManyEntries { count: 2, max: 1 })
    ));
    let mut restored = slice(20);
    restored
        .install_watermarks(1, table.watermarks_sorted())
        .unwrap();
    assert_eq!(restored.capacity(), 1);
    let RequestStatus::Duplicate(cached) = restored.check_partition_request(
        7,
        TEST_USER_ID,
        watermark.session,
        5,
        Operation::StoreConsumerOffset,
    ) else {
        panic!("a transferred receipt must replay its original bytes");
    };
    assert_eq!(cached.into_message().as_slice(), reply.as_slice());
    assert!(matches!(
        restored.check_partition_request(
            7,
            TEST_USER_ID,
            watermark.session,
            5,
            Operation::SendMessages,
        ),
        RequestStatus::OperationMismatch { request: 5 }
    ));
    assert!(matches!(
        restored.check_partition_request(
            7,
            TEST_USER_ID + 1,
            watermark.session,
            5,
            Operation::StoreConsumerOffset,
        ),
        RequestStatus::Fenced { .. }
    ));
    assert!(!restored.forget_session(7, watermark.session + 1));
    assert_eq!(restored.count(), 1);
    assert!(restored.forget_session(7, watermark.session));
    assert_eq!(restored.count(), 0);
    assert_eq!(restored.capacity(), 1);
}

#[test]
fn set_capacity_resizes_empty_table() {
    let mut table = ClientTable::new(10);
    table.set_capacity(2);
    table
        .commit_register(100, TEST_USER_ID, [0x5a; 32], make_register_reply(100, 10))
        .unwrap();
    table
        .commit_register(200, TEST_USER_ID, [0x5a; 32], make_register_reply(200, 20))
        .unwrap();
    assert!(matches!(
        table.commit_register(300, TEST_USER_ID, [0x5a; 32], make_register_reply(300, 30)),
        Err(ClientTableWireError::TooManyEntries { count: 3, max: 2 })
    ));
    assert_eq!(table.count(), 2);
    assert_eq!(table.get_epoch(100), Some(10));
    assert_eq!(table.get_epoch(200), Some(20));
}

// The empty-table contract is asserted, not silently honored: resizing a
// populated table would drop live sessions, so it must panic.
#[test]
#[should_panic(expected = "before any client registers")]
fn set_capacity_rejects_a_populated_table() {
    let (mut table, _session) = table_with_client();
    table.set_capacity(2);
}

// Edge cases

// commit_reply for unregistered/evicted client must not panic;
// wire reply still ships, cache silently skipped.
#[test]
fn commit_reply_for_unregistered_client_is_noop() {
    let mut table = ClientTable::new(10);
    // No register: index has no entry.
    let outcome = table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 10));
    assert_eq!(outcome, CommitReply::NoEntry);
    assert!(table.get_reply(1).is_none(), "no entry must be created");
    assert_eq!(table.count(), 0);
}

#[test]
fn a_server_originated_commit_under_the_reserved_id_is_not_cached() {
    const NO_USER: u32 = 0;
    const DEFAULT_REQUEST: u64 = 0;
    const COMMIT: u64 = 5;

    let mut table = ClientTable::new(2);
    let outcome = table.commit_reply(
        RESERVED_CLIENT_ID,
        NO_USER,
        make_reply_for(RESERVED_CLIENT_ID, DEFAULT_REQUEST, COMMIT),
    );

    assert_eq!(outcome, CommitReply::NoEntry);
    assert!(
        table.index.is_empty(),
        "the reserved id must not gain an entry"
    );
    assert_eq!(table.count(), 0);
}

#[test]
fn commit_reply_watermark_regression_is_skipped() {
    let (mut table, _epoch) = table_with_client();
    assert_eq!(
        table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 5, 15)),
        CommitReply::Cached
    );
    assert_eq!(
        table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 3, 16)),
        CommitReply::SkippedRegression {
            stored: 5,
            received: 3
        }
    );
    assert_eq!(
        table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 6, 14)),
        CommitReply::SkippedRegression {
            stored: 15,
            received: 14
        },
        "an older commit op regresses even under a newer request"
    );
    // Watermark holds at the newer request, cache keeps the newer reply.
    assert_eq!(table.get_watermark(1), Some(5));
    assert_eq!(
        table.get_reply(1).map(|reply| reply.header().commit),
        Some(15)
    );
}

#[test]
fn different_clients_independent_epochs() {
    let mut table = ClientTable::new(10);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    table
        .commit_register(2, TEST_USER_ID, [0x5a; 32], make_register_reply(2, 20))
        .unwrap();
    // Retrying login must not replace either epoch.
    table
        .commit_register(2, TEST_USER_ID, [0x5a; 32], make_register_reply(2, 30))
        .unwrap();
    assert_eq!(table.get_epoch(1), Some(10));
    assert_eq!(table.get_epoch(2), Some(20));
    assert!(matches!(
        table.check_request(1, 10, 1, Operation::SendMessages),
        RequestStatus::New
    ));
    assert!(matches!(
        table.check_request(2, 20, 1, Operation::SendMessages),
        RequestStatus::New
    ));
    // A stale presented epoch remains fenced.
    assert!(matches!(
        table.check_request(2, 19, 1, Operation::SendMessages),
        RequestStatus::Fenced { .. }
    ));
}

// Codec tests

// State transfer ships the table as bytes; the decoded table must answer
// every dedup question identically to the original.
#[test]
fn encode_decode_roundtrip_preserves_dedup_state() {
    let mut table = ClientTable::new(10);
    table
        .commit_register(1, 11, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    table.commit_reply(1, 11, make_reply_with_checksum(1, 1, 11, 0xAA));
    table.commit_reply(1, 11, make_reply_for(1, 2, 12));
    // A repeated login preserves the original identity and request history.
    table
        .commit_register(1, 11, [0x5a; 32], make_register_reply(1, 20))
        .unwrap();
    table
        .commit_register(2, 33, [0x5a; 32], make_register_reply(2, 30))
        .unwrap();

    let encoded = table.encode();
    let decoded = ClientTable::decode(&encoded).expect("roundtrip decodes");

    assert_eq!(decoded.count(), 2);
    assert_eq!(decoded.get_epoch(1), Some(10));
    assert_eq!(decoded.get_user_id(1), Some(11));
    assert_eq!(decoded.get_watermark(1), Some(2));
    assert_eq!(decoded.get_epoch(2), Some(30));
    match decoded.check_request(1, 10, 2, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => {
            assert_eq!(cached.header().request, 2, "latest reply survives");
            assert_eq!(cached.header().commit, 12, "original bytes survive");
        }
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected Duplicate, got {other:?}"),
    }
    assert!(matches!(
        decoded.check_request(1, 10, 1, Operation::StoreConsumerOffset),
        RequestStatus::OperationMismatch { request: 1 }
    ));
    assert!(matches!(
        decoded.check_request(1, 9, 1, Operation::SendMessages),
        RequestStatus::Fenced { .. }
    ));

    // Deterministic bytes: encoding the decoded table reproduces them.
    assert_eq!(decoded.encode(), encoded);
}

// Deep retention is a live-memory property, not a transferred one: the
// artifact carries the floor, so a retry the serving replica would have
// replayed loses its bytes on the receiver. The fence still rides along, so
// the answer degrades and the operation is still never re-executed.
#[test]
fn state_transfer_cuts_retention_back_to_the_floor() {
    let (mut table, epoch) = table_with_client();
    let requests = REPLY_RING_CAPACITY as u64 + 3;
    for request in 1..=requests {
        table.commit_reply(1, TEST_USER_ID, make_reply_for(1, request, 10 + request));
    }
    // The whole run is still cached locally: retention is byte-budgeted and
    // these replies are headers.
    assert!(matches!(
        table.check_request(1, epoch, 1, Operation::SendMessages),
        RequestStatus::Duplicate(_)
    ));

    let decoded = ClientTable::decode(&table.encode()).expect("roundtrip decodes");

    assert_eq!(decoded.get_watermark(1), Some(requests));
    let oldest_transferred = requests - REPLY_RING_CAPACITY as u64 + 1;
    match decoded.check_request(1, epoch, oldest_transferred - 1, Operation::SendMessages) {
        RequestStatus::AlreadyApplied { request, watermark } => {
            assert_eq!(request, oldest_transferred - 1);
            assert_eq!(watermark, requests, "the fence survives the transfer");
        }
        other @ (RequestStatus::New
        | RequestStatus::Duplicate(_)
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => {
            panic!("expected AlreadyApplied past the transferred floor, got {other:?}")
        }
    }
    match decoded.check_request(1, epoch, oldest_transferred, Operation::SendMessages) {
        RequestStatus::Duplicate(cached) => {
            assert_eq!(cached.header().request, oldest_transferred);
        }
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected Duplicate, got {other:?}"),
    }
}

#[test]
fn decode_rejects_corruption() {
    let mut table = ClientTable::new(4);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    let encoded = table.encode();

    let mut previous_format = encoded[..encoded.len() - size_of::<u64>()].to_vec();
    previous_format[..CLIENT_TABLE_MAGIC.len()].copy_from_slice(b"ICT5");
    assert!(matches!(
        ClientTable::decode(&reseal(previous_format)),
        Err(ClientTableWireError::BadMagic)
    ));

    // Flipped content byte -> checksum mismatch.
    let mut flipped = encoded.clone();
    flipped[8] ^= 0xFF;
    assert!(matches!(
        ClientTable::decode(&flipped),
        Err(ClientTableWireError::ChecksumMismatch { .. })
    ));

    // Truncation.
    assert!(matches!(
        ClientTable::decode(&encoded[..encoded.len() - 1]),
        Err(ClientTableWireError::ChecksumMismatch { .. } | ClientTableWireError::Truncated)
    ));

    let empty = ClientTable::new(4).encode();
    assert_eq!(
        ClientTable::decode(&empty)
            .expect("empty table decodes")
            .count(),
        0
    );
}

/// Re-stamp a hand-edited body so it passes the trailer check and the
/// per-field validations are what the decode actually exercises.
fn reseal(mut content: Vec<u8>) -> Vec<u8> {
    let trailer = crate::state_manifest::state_artifact_checksum(&content);
    content.extend_from_slice(&trailer.to_le_bytes());
    content
}

// A duplicate client_id would collapse the index onto one slot, leaving the
// other occupied but unindexed, breaking capacity accounting and lookup.
#[test]
fn decode_rejects_a_duplicate_client_id() {
    let mut table = ClientTable::new(2);
    table
        .commit_register(7, TEST_USER_ID, [0x5a; 32], make_register_reply(7, 10))
        .unwrap();
    table
        .commit_register(9, TEST_USER_ID, [0x5a; 32], make_register_reply(9, 20))
        .unwrap();
    let encoded = table.encode();

    // Rewrite the second entry's client_id to match the first. Entries are
    // fixed-width up to their ring, and both rings hold one register reply
    // of equal length, so the second entry starts at a computable offset.
    let content = &encoded[..encoded.len() - size_of::<u64>()];
    let header_len = CLIENT_TABLE_MAGIC.len() + 2 * size_of::<u32>();
    let reply_len = (content.len() - header_len - 2 * ENCODED_ENTRY_FIXED_LEN) / 2;
    let second = header_len + ENCODED_ENTRY_FIXED_LEN + reply_len;
    let mut duped = content.to_vec();
    duped[second..second + size_of::<u128>()].copy_from_slice(&7u128.to_le_bytes());
    let receipt_client = second
        + ENCODED_ENTRY_FIXED_LEN
        + size_of::<u32>()
        + std::mem::offset_of!(ReplyHeader, client);
    duped[receipt_client..receipt_client + size_of::<u128>()].copy_from_slice(&7u128.to_le_bytes());

    assert!(matches!(
        ClientTable::decode(&reseal(duped)),
        Err(ClientTableWireError::DuplicateClientId { client_id: 7, .. })
    ));
}

// The received count is the only bound between a peer-supplied u32 and the
// eager slot allocation, so it must stop at the same ceiling
// `from_snapshot` enforces.
#[test]
fn decode_rejects_a_count_past_the_slot_ceiling() {
    let mut table = ClientTable::new(1);
    table
        .commit_register(3, TEST_USER_ID, [0x5a; 32], make_register_reply(3, 10))
        .unwrap();
    let encoded = table.encode();

    let content = &encoded[..encoded.len() - size_of::<u64>()];
    let mut oversized = content.to_vec();
    let count_at = CLIENT_TABLE_MAGIC.len();
    oversized[count_at..count_at + size_of::<u32>()]
        .copy_from_slice(&(CLIENTS_TABLE_SLOT_MAX as u32 + 1).to_le_bytes());

    assert!(matches!(
        ClientTable::decode(&reseal(oversized)),
        Err(ClientTableWireError::TooManyEntries {
            max: CLIENTS_TABLE_SLOT_MAX,
            ..
        })
    ));
}

// A ring longer than `transferable_replies` emits comes from a peer this
// one cannot model; admitting it would eventually wrap `encode`'s u8 length
// and leave the table untransferable onward.
#[test]
fn decode_rejects_a_ring_longer_than_capacity() {
    let mut table = ClientTable::new(1);
    table
        .commit_register(3, TEST_USER_ID, [0x5a; 32], make_register_reply(3, 10))
        .unwrap();
    let encoded = table.encode();

    let content = &encoded[..encoded.len() - size_of::<u64>()];
    let mut oversized = content.to_vec();
    // ring_len is the last fixed field of the entry.
    let ring_len_at = CLIENT_TABLE_MAGIC.len() + 2 * size_of::<u32>() + ENCODED_ENTRY_FIXED_LEN - 1;
    assert_eq!(oversized[ring_len_at], 1, "entry's ring holds one reply");
    oversized[ring_len_at] = REPLY_RING_CAPACITY as u8 + 1;

    assert!(matches!(
        ClientTable::decode(&reseal(oversized)),
        Err(ClientTableWireError::RingTooLong { .. })
    ));
}

/// Each refused receipt breaks one rule, and every other rule holds.
#[test]
fn given_one_broken_receipt_rule_when_committing_a_partition_reply_should_refuse_it() {
    const CLIENT: u128 = 7;
    const SESSION: u64 = 42;
    const COMMIT: u64 = 100;
    let receipt = |client, commit, operation| {
        make_reply_for(client, 1, commit).transmute_header(|old, header| {
            *header = old;
            header.operation = operation;
        })
    };
    let valid = || receipt(CLIENT, COMMIT, Operation::StoreConsumerOffset);
    for (rule, session, reply) in [
        (
            "client 0",
            SESSION,
            receipt(RESERVED_CLIENT_ID, COMMIT, Operation::StoreConsumerOffset),
        ),
        ("session 0", 0, valid()),
        (
            "commit 0",
            SESSION,
            receipt(CLIENT, 0, Operation::StoreConsumerOffset),
        ),
        (
            "not a partition receipt",
            SESSION,
            receipt(CLIENT, COMMIT, Operation::CreateStream),
        ),
    ] {
        let mut table = slice(1);
        assert!(
            matches!(
                table.commit_partition_reply(TEST_USER_ID, session, reply),
                Err(ClientTableWireError::InvalidReply)
            ),
            "{rule}"
        );
        assert_eq!(table.count(), 0, "{rule}");
    }
    let mut table = slice(1);
    table
        .commit_partition_reply(TEST_USER_ID, SESSION, valid())
        .unwrap();
    assert_eq!(table.count(), 1);
}

#[test]
fn given_ids_at_the_edge_of_the_committed_window_when_they_commit_should_mark_only_the_one_inside()
{
    const CLIENT: u128 = 7;
    const SESSION: u64 = 42;
    const WATERMARK: u64 = 200;
    const INSIDE: u64 = WATERMARK - (COMMITTED_WINDOW_BITS - 1);
    const OUTSIDE: u64 = WATERMARK - COMMITTED_WINDOW_BITS;
    let check = |table: &ClientTable, request| {
        table.check_partition_request(
            CLIENT,
            TEST_USER_ID,
            SESSION,
            request,
            Operation::SendMessages,
        )
    };
    let mut table = slice(1);
    for (request, commit) in [(WATERMARK, 300), (INSIDE, 301)] {
        table
            .commit_partition_reply(
                TEST_USER_ID,
                SESSION,
                make_reply_for(CLIENT, request, commit),
            )
            .unwrap();
    }
    assert!(matches!(
        check(&table, INSIDE),
        RequestStatus::AlreadyApplied {
            request: INSIDE,
            watermark: WATERMARK
        }
    ));
    assert!(matches!(check(&table, INSIDE + 1), RequestStatus::New));

    let before = table.watermarks_sorted();
    table
        .commit_partition_reply(TEST_USER_ID, SESSION, make_reply_for(CLIENT, OUTSIDE, 302))
        .unwrap();
    assert_eq!(
        table.watermarks_sorted(),
        before,
        "an id below the window has no commit mark to set"
    );
}

/// A request commits once: a second commit of the same id, at the
/// watermark or below it, records nothing.
#[test]
fn given_a_committed_request_when_it_commits_again_should_keep_the_first_commit() {
    const CLIENT: u128 = 7;
    let mut table = slice(1);
    table.commit_request(CLIENT, SLICE_USER, 3, 90).unwrap();
    table.commit_request(CLIENT, SLICE_USER, 5, 100).unwrap();
    let first = table.watermarks_sorted();
    for (request, commit) in [(5, 120), (3, 110)] {
        table
            .commit_request(CLIENT, SLICE_USER, request, commit)
            .unwrap();
        assert_eq!(
            table.watermarks_sorted(),
            first,
            "request {request} committed again at op {commit}"
        );
    }
}

#[test]
fn given_partition_slice_when_checking_a_request_should_not_fence_on_the_session() {
    let mut table = slice(1);
    table.commit_request(7, SLICE_USER, 5, 100).unwrap();
    for session in [1, 99] {
        assert!(
            matches!(
                table.check_request(7, session, 6, Operation::SendMessages),
                RequestStatus::New
            ),
            "session {session}"
        );
    }
}

/// Each refused registration breaks one rule, and every other rule holds.
/// A zero commit has no row: every token id is at or after it, so it
/// always breaks the token rule too.
#[test]
fn given_one_broken_registration_rule_when_registering_should_refuse_it() {
    const CLIENT: u128 = 7;
    const COMMIT: u64 = 10;
    const TOKEN: u64 = COMMIT - 1;
    let register = |client, token_id, reply| {
        let mut table = ClientTable::new(1);
        let registration = RegisterRequest {
            credential: CredentialProof::token(1, token_id),
            bind_verifier: [0x5a; BIND_SECRET_BYTES],
        };
        let outcome = table.commit_registration(client, TEST_USER_ID, &registration, reply);
        (outcome, table.count())
    };
    let edited = |edit: fn(&mut ReplyHeader)| {
        make_register_reply(CLIENT, COMMIT).transmute_header(|old, header| {
            *header = old;
            edit(header);
        })
    };
    for (rule, (outcome, count)) in [
        (
            "client 0",
            register(
                RESERVED_CLIENT_ID,
                TOKEN,
                make_register_reply(RESERVED_CLIENT_ID, COMMIT),
            ),
        ),
        (
            "reply of another client",
            register(CLIENT, TOKEN, make_register_reply(CLIENT + 1, COMMIT)),
        ),
        (
            "token created at the registration op",
            register(CLIENT, COMMIT, make_register_reply(CLIENT, COMMIT)),
        ),
        (
            "reply to a client request",
            register(CLIENT, TOKEN, edited(|header| header.request = 1)),
        ),
        (
            "reply of another operation",
            register(
                CLIENT,
                TOKEN,
                edited(|header| header.operation = Operation::Logout),
            ),
        ),
    ] {
        assert!(
            matches!(outcome, Err(ClientTableWireError::InvalidReply)),
            "{rule}"
        );
        assert_eq!(count, 0, "{rule}");
    }
    let (outcome, count) = register(CLIENT, TOKEN, make_register_reply(CLIENT, COMMIT));
    assert!(outcome.is_ok());
    assert_eq!(count, 1);
}

#[test]
fn given_an_attachment_when_its_credential_expires_or_its_session_ends_should_refuse_it() {
    const EXPIRES_AT: u64 = 1_000;
    let (mut table, epoch) = table_with_client();
    let attachment = table
        .attach_session(1, epoch, TEST_USER_ID)
        .expect("live session")
        .expiring_at(EXPIRES_AT);
    assert_eq!(attachment.user_id(), TEST_USER_ID);
    assert!(attachment.is_valid_at(EXPIRES_AT - 1));
    assert!(
        !attachment.is_valid_at(EXPIRES_AT),
        "refused from the expiry on"
    );
    assert!(table.end_session(1, TEST_USER_ID, epoch, epoch + 1));
    assert!(
        !attachment.is_valid_at(EXPIRES_AT - 1),
        "an unexpired credential does not keep an ended session"
    );
}

/// Each refused attach breaks one rule, and every other rule holds.
#[test]
fn given_one_broken_attach_rule_when_attaching_should_refuse_it() {
    let (mut table, epoch) = table_with_client();
    for (rule, session, user_id) in [
        ("another session", epoch + 1, TEST_USER_ID),
        ("another user", epoch, TEST_USER_ID + 1),
    ] {
        assert!(
            table.attach_session(1, session, user_id).is_none(),
            "{rule}"
        );
    }
    assert!(table.attach_session(1, epoch, TEST_USER_ID).is_some());
    assert!(table.end_session(1, TEST_USER_ID, epoch, epoch + 1));
    assert!(
        table.attach_session(1, epoch, TEST_USER_ID).is_none(),
        "ended session"
    );
}

#[test]
fn given_live_and_ended_sessions_when_resolving_should_answer_for_the_exact_session() {
    let mut table = ClientTable::new(4);
    for (client, user_id, epoch) in [(3, 11, 10), (5, 22, 20)] {
        table
            .commit_register(
                client,
                user_id,
                [0x5a; 32],
                make_register_reply(client, epoch),
            )
            .unwrap();
    }
    assert_eq!(table.end_user_sessions(22, 30).len(), 1);

    assert_eq!(table.client_ids().collect::<Vec<_>>(), [3, 5]);
    assert_eq!(table.user_id_for_session(3, 10), Some(11));
    assert_eq!(
        table.user_id_for_session(5, 20),
        Some(22),
        "an ended session still owns its Logout replay"
    );
    assert_eq!(table.user_id_for_session(3, 11), None);
    assert_eq!(table.user_id_for_session(4, 10), None);
    assert_eq!(table.session_epoch(3), Some(10));
    assert_eq!(
        table.session_epoch(5),
        Some(20),
        "the slot outlives its session"
    );
    assert_eq!(table.get_epoch(5), None);
    assert_eq!(table.session_epoch(4), None);
}

#[test]
fn given_sessions_opened_with_a_token_when_it_is_deleted_should_end_only_those() {
    const TOKEN: u64 = 5;
    const END: u64 = 40;
    let mut table = ClientTable::new(4);
    for (client, user_id, token_id, epoch) in [
        (1, TEST_USER_ID, TOKEN, 10),
        (2, TEST_USER_ID, TOKEN + 1, 20),
        (3, TEST_USER_ID + 1, TOKEN, 30),
        (4, TEST_USER_ID, TOKEN, 35),
    ] {
        let registration = RegisterRequest {
            credential: CredentialProof::token(1, token_id),
            bind_verifier: [0x5a; BIND_SECRET_BYTES],
        };
        table
            .commit_registration(
                client,
                user_id,
                &registration,
                make_register_reply(client, epoch),
            )
            .unwrap();
    }
    let ended = |client_id, session| iggy_binary_protocol::requests::system::SessionIdentity {
        client_id,
        session,
        metadata_watermark: END,
    };

    assert_eq!(
        table.end_token_sessions(TEST_USER_ID, TOKEN, END),
        [ended(1, 10), ended(4, 35)]
    );
    let mut active: Vec<_> = table.active_sessions().collect();
    active.sort_unstable();
    assert_eq!(active, [(2, TEST_USER_ID, 20), (3, TEST_USER_ID + 1, 30)]);
}

#[test]
fn given_a_logout_by_another_user_or_for_an_ended_session_when_committing_should_change_nothing() {
    let (mut table, epoch) = table_with_client();
    let logout = |commit| {
        make_reply_for(1, 1, commit).transmute_header(|old, header| {
            *header = old;
            header.operation = Operation::Logout;
        })
    };
    let live = table.encode();
    assert!(matches!(
        table.commit_logout(1, TEST_USER_ID + 1, epoch, logout(epoch + 1)),
        Ok(false)
    ));
    assert!(
        table.encode() == live,
        "another user cannot end the session"
    );

    assert_eq!(table.end_user_sessions(TEST_USER_ID, epoch + 2).len(), 1);
    let ended = table.encode();
    assert!(matches!(
        table.commit_logout(1, TEST_USER_ID, epoch, logout(epoch + 3)),
        Ok(false)
    ));
    assert!(
        table.encode() == ended,
        "an ended session takes no Logout receipt"
    );
}

/// Each refused capacity breaks one rule, and every other rule holds.
#[test]
fn given_one_broken_capacity_rule_when_committing_should_refuse_it() {
    let refused = |table: &mut ClientTable, capacity| {
        matches!(
            table.commit_capacity(capacity),
            Err(ClientTableWireError::InvalidCapacity { capacity: refused }) if refused == capacity
        )
    };
    let mut table = slice(4);
    assert!(!table.capacity_committed());
    assert!(refused(&mut table, 0), "zero");
    assert!(
        refused(&mut table, CLIENTS_TABLE_SLOT_MAX + 1),
        "past the slot ceiling"
    );
    assert!(!table.capacity_committed());

    let mut occupied = slice(4);
    for client in [1, 2] {
        occupied
            .commit_request(client, SLICE_USER, 1, client as u64)
            .unwrap();
    }
    assert!(refused(&mut occupied, 1), "below live protection");
    occupied.commit_capacity(2).unwrap();

    table.commit_capacity(CLIENTS_TABLE_SLOT_MAX).unwrap();
    assert!(table.capacity_committed());
    assert!(refused(&mut table, 4), "a changed committed capacity");
    table.commit_capacity(CLIENTS_TABLE_SLOT_MAX).unwrap();
    assert_eq!(table.capacity(), CLIENTS_TABLE_SLOT_MAX);
}

#[test]
fn given_a_checkpoint_capacity_at_each_bound_when_restoring_should_accept_only_valid_ones() {
    let restore = |capacity| {
        ClientTable::from_snapshot(ClientTableSnapshot {
            capacity,
            slots: Vec::new(),
        })
    };
    for capacity in [0, CLIENTS_TABLE_SLOT_MAX + 1] {
        assert!(
            matches!(
                restore(capacity),
                Err(ClientTableDecodeError::SlotOutOfRange {
                    slot,
                    max: CLIENTS_TABLE_SLOT_MAX
                }) if slot == capacity
            ),
            "capacity {capacity}"
        );
    }
    for capacity in [1, CLIENTS_TABLE_SLOT_MAX] {
        assert_eq!(
            restore(capacity)
                .expect("a configurable capacity")
                .capacity(),
            capacity
        );
    }
}

/// Each refused ring breaks one receipt rule, and every other rule holds.
#[test]
fn given_one_broken_receipt_order_rule_when_decoding_should_refuse_the_table() {
    type Edit = fn(&mut VecDeque<CachedReply>);
    const EPOCH: u64 = 10;
    fn edit_receipt(ring: &mut VecDeque<CachedReply>, at: usize, edit: fn(&mut ReplyHeader)) {
        let receipt = ring[at]
            .clone()
            .into_message()
            .transmute_header(|old, header| {
                *header = old;
                edit(header);
            });
        ring[at] = CachedReply::from(receipt);
    }
    let mut table = ClientTable::new(1);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, EPOCH))
        .unwrap();
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 1, 20));
    table.commit_reply(1, TEST_USER_ID, make_reply_for(1, 2, 30));
    let valid = table.slots[0].as_ref().expect("registered").ring.clone();
    let mut decode = |ring| {
        table.slots[0].as_mut().expect("registered").ring = ring;
        ClientTable::decode(&table.encode())
    };

    let broken: [(&str, Edit); 6] = [
        ("receipt before its registration", |ring| {
            ring.pop_front();
            edit_receipt(ring, 0, |header| header.commit = EPOCH - 1);
        }),
        ("registration answered by another operation", |ring| {
            edit_receipt(ring, 0, |header| header.operation = Operation::SendMessages);
        }),
        ("registration at another op", |ring| {
            edit_receipt(ring, 0, |header| header.commit = EPOCH + 5);
        }),
        ("client request answered as a registration", |ring| {
            edit_receipt(ring, 1, |header| header.operation = Operation::Register);
        }),
        ("repeated request", |ring| {
            edit_receipt(ring, 1, |header| header.request = 2);
        }),
        ("repeated commit op", |ring| {
            edit_receipt(ring, 1, |header| header.commit = 30);
        }),
    ];
    for (rule, edit) in broken {
        let mut ring = valid.clone();
        edit(&mut ring);
        assert!(
            matches!(
                decode(ring),
                Err(ClientTableWireError::InvalidWatermark { client_id: 1 })
            ),
            "{rule}"
        );
    }
    let mut aged_out = valid.clone();
    aged_out.pop_front();
    assert!(
        decode(aged_out).is_ok(),
        "the registration reply may age out"
    );
    assert!(decode(valid).is_ok());
}

/// A heavier reply displaces only as many older replies as its size
/// needs, so retention stays as deep as the byte budget allows.
#[test]
fn given_a_full_byte_budget_when_a_heavier_reply_commits_should_drop_only_what_it_needs() {
    // 8 KiB holds 32 header-only replies: the registration and requests 1
    // to 31. A reply four headers long then displaces four of them.
    const FILLING_REQUESTS: u64 = 31;
    const DISPLACED: u64 = 4;
    assert_eq!(REPLY_RING_RETENTION_BYTES, 32 * size_of::<ReplyHeader>());
    let (mut table, epoch) = table_with_client();
    for request in 1..=FILLING_REQUESTS {
        table.commit_reply(1, TEST_USER_ID, make_reply_for(1, request, 10 + request));
    }
    let heavy = FILLING_REQUESTS + 1;
    table.commit_reply(
        1,
        TEST_USER_ID,
        make_sized_reply(
            1,
            heavy,
            10 + heavy,
            DISPLACED as usize * size_of::<ReplyHeader>(),
        ),
    );

    // The registration and requests 1 to 3 made room.
    assert!(matches!(
        table.check_request(1, epoch, DISPLACED - 1, Operation::SendMessages),
        RequestStatus::AlreadyApplied { .. }
    ));
    assert!(matches!(
        table.check_request(1, epoch, DISPLACED, Operation::SendMessages),
        RequestStatus::Duplicate(_)
    ));
}

/// A data format that hands the visitor an owned buffer instead of
/// lending a slice, as a reader-based decoder may.
struct OwnedBytes(Vec<u8>);

impl<'de> serde::Deserializer<'de> for OwnedBytes {
    type Error = serde::de::value::Error;

    fn deserialize_any<V: serde::de::Visitor<'de>>(
        self,
        visitor: V,
    ) -> Result<V::Value, Self::Error> {
        visitor.visit_byte_buf(self.0)
    }

    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 i128 u8 u16 u32 u64 u128 f32 f64 char str string
        bytes byte_buf option unit unit_struct newtype_struct seq tuple
        tuple_struct map struct enum identifier ignored_any
    }
}

#[test]
fn given_checkpoint_reply_bytes_when_deserializing_should_keep_them_or_name_the_expected_form() {
    let reply = make_reply_for(1, 1, 11).as_slice().to_vec();
    assert_eq!(
        reply_bytes::deserialize(OwnedBytes(reply.clone())).expect("owned bytes"),
        reply
    );
    let error = reply_bytes::deserialize(serde::de::value::StrDeserializer::<
        serde::de::value::Error,
    >::new("reply"))
    .expect_err("a string is not reply bytes");
    assert!(
        error.to_string().ends_with("expected reply bytes"),
        "{error}"
    );
}

#[test]
fn given_a_refused_table_when_reporting_should_name_the_cause() {
    let mut table = ClientTable::new(2);
    table
        .commit_register(1, TEST_USER_ID, [0x5a; 32], make_register_reply(1, 10))
        .unwrap();
    let mut snapshot = table.to_snapshot();
    snapshot.slots[0].0 = 1;
    snapshot.slots[0].1.reply = vec![0xff; 8];

    let checkpoint = ClientTable::from_snapshot(snapshot).expect_err("invalid reply bytes");
    let source = std::error::Error::source(&checkpoint).expect("the reply decode failure");
    assert_eq!(
        checkpoint.to_string(),
        format!("client-table checkpoint slot 1 holds invalid reply bytes: {source}")
    );
    assert_eq!(
        ClientTableWireError::InvalidWatermark { client_id: 7 }.to_string(),
        "invalid committed watermark for client 7"
    );
}
