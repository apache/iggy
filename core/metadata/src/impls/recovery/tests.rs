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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for \
              each step"
)]

use super::*;
use crate::impls::metadata::{StreamsFrontend, apply_committed_prepare, checkpoint_checksum};
use crate::stm::consumer_group::JoinConsumerGroupRequest;
use crate::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};
use crate::stm::snapshot::{ACTIVATED_SNAPSHOT_FORMAT_VERSION, Snapshotable};
use crate::stm::stream::{Streams, StreamsSnapshot};
use crate::stm::user::{
    ChangePasswordRequest, CreatePersonalAccessTokenRequest, DeletePersonalAccessTokenRequest,
    PAT_TOKEN_HASH_BYTES, Users,
};
use consensus::{CLIENTS_TABLE_MAX, ConfigurationEpoch, HistoryCertificate};
use iggy_binary_protocol::consensus::{Command, Operation};
use iggy_binary_protocol::primitives::metadata_changes::WireMetadataChangeKind;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::primitives::permissions::{WireGlobalPermissions, WirePermissions};
use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest,
};
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_binary_protocol::requests::users::{
    CreateUserRequest, DeleteUserRequest, UpdateUserResolvedRequest,
};
use iggy_binary_protocol::{WireEncode, WireIdentifier, WireName, WireOptions, result_code};
use iggy_common::{IggyTimestamp, MetadataChangeClass, StorageIncarnation, UserStatus};
use journal::Journal;
use server_common::iobuf::Owned;
use std::cell::RefCell;
use tempfile::tempdir;

use crate::MuxStateMachine;

mod create_topic_receipts;
mod reports;

type TestStm = MuxStateMachine<()>;

mod bootstrap;

const HEADER_SIZE: usize = size_of::<PrepareHeader>();

/// Replica 0 of a 3-node cluster 1: quorum 2, so the WAL's embedded commit
/// stamps bound replay.
const CLUSTERED: ReplicaIdentity = ReplicaIdentity {
    cluster: 1,
    replica_id: 0,
    replica_count: 3,
};

/// The same replica running solo: quorum 1/1, so replay runs to the journal head.
const SOLO: ReplicaIdentity = ReplicaIdentity {
    cluster: 1,
    replica_id: 0,
    replica_count: 1,
};

fn vsr_state_with_checkpoint(checkpoint_op: u64, checkpoint_checksum: u128) -> VsrState {
    VsrState {
        cluster: 1,
        replica_id: 0,
        replica_count: 3,
        view: 7,
        log_view: 7,
        commit_max: 100,
        checkpoint_op,
        checkpoint_checksum,
        offset_frontier: 0,
        offset_reserved: 0,
        adopted_view: None,
        storage_recovering: false,
        configuration: None,
    }
}

/// The full accept/reject matrix for the checkpoint pairing cross-check, which
/// decides whether a node boots at all. Grouped because each case is one call
/// on a pure function and the boundaries only mean something together.
#[test]
fn checkpoint_pairing_accepts_consistent_pairings_and_rejects_violations() {
    // The directory only reaches the error message, so one stand-in serves every case.
    let dir = Path::new("/metadata");

    // No superblock yet (fresh or not-yet-checkpointed): nothing to cross-check.
    assert!(verify_checkpoint_pairing(None, 42, 0xabc, dir).is_ok());

    // Exact pairing.
    let matching = vsr_state_with_checkpoint(42, 0xabc);
    assert!(verify_checkpoint_pairing(Some(&matching), 42, 0xabc, dir).is_ok());

    // A checkpoint whose superblock update had not yet landed leaves the
    // superblock behind an atomically-complete newer snapshot: safe, and it must
    // NOT refuse boot on an otherwise healthy node.
    let lagging = vsr_state_with_checkpoint(40, 0xdead);
    assert!(verify_checkpoint_pairing(Some(&lagging), 42, 0xbeef, dir).is_ok());

    // Superblock points past the snapshot on disk: a lost snapshot write.
    let ahead = vsr_state_with_checkpoint(50, 0xabc);
    assert!(matches!(
        verify_checkpoint_pairing(Some(&ahead), 42, 0xabc, dir),
        Err(RecoveryError::CheckpointAheadOfSnapshot {
            checkpoint_op: 50,
            snapshot_op: 42,
            ..
        })
    ));

    // A checkpoint claim with no snapshot on disk is the same violation at op 0.
    let claim_without_snapshot = vsr_state_with_checkpoint(5, 0xabc);
    assert!(matches!(
        verify_checkpoint_pairing(Some(&claim_without_snapshot), 0, 0, dir),
        Err(RecoveryError::CheckpointAheadOfSnapshot {
            checkpoint_op: 5,
            snapshot_op: 0,
            ..
        })
    ));

    // Same op, different content: corrupt or torn snapshot.
    let mismatched = vsr_state_with_checkpoint(42, 0xaaaa);
    assert!(matches!(
        verify_checkpoint_pairing(Some(&mismatched), 42, 0xbbbb, dir),
        Err(RecoveryError::CheckpointChecksumMismatch {
            op: 42,
            expected: 0xaaaa,
            actual: 0xbbbb,
            ..
        })
    ));
}

fn protected_snapshot(op: u64) -> IggySnapshot {
    let mut snapshot = IggySnapshot::new(op);
    snapshot.snapshot_mut().client_table = Some(ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot());
    snapshot
}

fn make_prepare(op: u64, body_size: usize) -> Message<PrepareHeader> {
    make_prepare_with_commit(op, op.saturating_sub(1), body_size)
}

/// A prepare as a live primary stamps it: `commit` carries the primary's
/// commit point when the prepare is sent.
fn make_prepare_with_commit(op: u64, commit: u64, body_size: usize) -> Message<PrepareHeader> {
    let total_size = HEADER_SIZE + body_size;
    let mut buffer = Owned::<4096>::zeroed(total_size);
    // Seal the body checksum so the WAL scan's integrity check accepts it,
    // matching what the primary seals in `project`.
    let checksum_body = u128::from(iggy_common::calculate_checksum(
        &buffer.as_slice()[HEADER_SIZE..],
    ));
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..HEADER_SIZE],
    );
    header.size = u32::try_from(total_size).unwrap();
    header.command = Command::Prepare;
    header.op = op;
    header.commit = commit;
    header.operation = Operation::CreateStream;
    header.retry_capacity = u32::try_from(consensus::CLIENTS_TABLE_MAX).unwrap();
    header.checksum_body = checksum_body;
    Message::try_from(buffer).unwrap()
}

/// A client-attributed prepare (Register / app op / Logout) as the
/// admission path stamps it.
fn make_client_prepare(
    op: u64,
    operation: Operation,
    client: u128,
    user_id: u32,
    request: u64,
) -> Message<PrepareHeader> {
    let body = if operation == Operation::Register {
        RegisterRequest {
            credential: CredentialProof::account(1, 1),
            bind_verifier: [0x5a; 32],
        }
        .to_bytes()
    } else {
        bytes::Bytes::new()
    };
    make_client_prepare_with_body(op, operation, client, user_id, request, &body)
}

fn make_client_prepare_with_body(
    op: u64,
    operation: Operation,
    client: u128,
    user_id: u32,
    request: u64,
    body: &[u8],
) -> Message<PrepareHeader> {
    let total_size = HEADER_SIZE + body.len();
    let mut buffer = Owned::<4096>::zeroed(total_size);
    buffer.as_mut_slice()[HEADER_SIZE..].copy_from_slice(body);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut buffer.as_mut_slice()[..HEADER_SIZE],
    );
    header.size = u32::try_from(total_size).unwrap();
    header.command = Command::Prepare;
    header.op = op;
    header.commit = op.saturating_sub(1);
    header.operation = operation;
    header.client = client;
    header.user_id = user_id;
    header.request = request;
    header.session = 1;
    header.retry_capacity = u32::try_from(consensus::CLIENTS_TABLE_MAX).unwrap();
    header.checksum_body = u128::from(iggy_common::calculate_checksum(body));
    Message::try_from(buffer).unwrap()
}

#[compio::test]
async fn recover_empty_state() {
    let dir = tempdir().unwrap();
    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert_eq!(recovered.last_applied_op, None);
    assert!(recovered.journal.last_op().is_none());
}

#[compio::test]
async fn recover_snapshot_only() {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    let snapshot = protected_snapshot(42);
    snapshot
        .persist(&metadata_dir.join("snapshot.bin"))
        .await
        .unwrap();

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        recovered
            .snapshot
            .as_ref()
            .map(IggySnapshot::sequence_number),
        Some(42)
    );
    assert_eq!(recovered.last_applied_op, None);
}

#[compio::test]
async fn given_a_journal_only_identity_when_preflighting_should_read_the_committed_first_checksum()
{
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir(&metadata_dir).unwrap();
    let path = metadata_dir.join(METADATA_JOURNAL_FILE);
    let first = make_chained_prepare(1, 0, 0);
    let checksum = first.header().checksum;
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    journal.append(first).await.unwrap();
    journal.storage_ref().fsync().await.unwrap();
    drop(journal);
    let slots = journal::prepare_journal::DEFAULT_SLOT_COUNT;
    let solo = inspect_recovery(dir.path(), SOLO.into(), slots)
        .await
        .unwrap();
    assert!(solo.snapshot.is_none());
    assert_eq!(solo.log_id, Some(checksum));
    let clustered = inspect_recovery(dir.path(), CLUSTERED.into(), slots)
        .await
        .unwrap();
    assert_eq!(clustered.log_id, None);
    let journal = PrepareJournal::open(&path, 0).await.unwrap();
    journal
        .append(make_chained_prepare(2, 1, checksum))
        .await
        .unwrap();
    journal.storage_ref().fsync().await.unwrap();
    drop(journal);
    let clustered = inspect_recovery(dir.path(), CLUSTERED.into(), slots)
        .await
        .unwrap();
    assert_eq!(clustered.log_id, Some(checksum));
}

#[compio::test]
async fn given_a_wal_missing_a_whole_committed_prepare_when_preflighting_should_refuse_without_repairing_it()
 {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir(&metadata_dir).unwrap();
    let wal = metadata_dir.join(METADATA_JOURNAL_FILE);
    let journal = PrepareJournal::open(&wal, 0).await.unwrap();
    journal.append(make_prepare(1, 32)).await.unwrap();
    journal.storage_ref().fsync().await.unwrap();
    drop(journal);
    let before = std::fs::read(&wal).unwrap();
    let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
    let mut state = vsr_state_with_checkpoint(0, 0);
    state.commit_max = 1;
    superblock.write(&state.to_bytes()).await.unwrap();
    let slots = journal::prepare_journal::DEFAULT_SLOT_COUNT;
    assert!(
        inspect_recovery(dir.path(), CLUSTERED.into(), slots)
            .await
            .unwrap()
            .snapshot
            .is_none()
    );

    state.commit_max = 2;
    superblock.write(&state.to_bytes()).await.unwrap();
    drop(superblock);
    let result = inspect_recovery(dir.path(), CLUSTERED.into(), slots).await;
    assert!(
        matches!(result, Err(RecoveryError::Journal(JournalError::Io(ref error)))
        if error.kind() == std::io::ErrorKind::InvalidData && error.to_string().contains("through op 2"))
    );
    assert_eq!(std::fs::read(wal).unwrap(), before);
}

#[compio::test]
async fn recover_journal_only() {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        journal.append(make_prepare(1, 32)).await.unwrap();
        journal.append(make_prepare(2, 32)).await.unwrap();
        journal.append(make_prepare(3, 32)).await.unwrap();
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert!(recovered.snapshot.is_none());
    // Op 3's entry proves commit=2; op 3 itself is journaled but not
    // provably committed, so it stays journal-only.
    assert_eq!(recovered.last_applied_op, Some(2));
    assert_eq!(recovered.last_journaled_op, Some(3));
    assert_eq!(recovered.journal.last_op(), Some(3));
}

/// A prepare sealed the way a live primary seals one: `parent` chains to the
/// previous op's identity and `checksum` is that identity.
fn make_chained_prepare(op: u64, commit: u64, parent: u128) -> Message<PrepareHeader> {
    let mut message = make_prepare_with_commit(op, commit, 32);
    let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
        &mut message.as_mut_slice()[..HEADER_SIZE],
    );
    header.parent = parent;
    let checksum = header.identity_checksum();
    header.checksum = checksum;
    message
}

#[compio::test]
async fn given_a_snapshot_and_disconnected_wal_when_recovering_should_ignore_its_commit_claims() {
    for contiguous in [0, 2] {
        let directory = tempdir().unwrap();
        let metadata_dir = directory.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        protected_snapshot(100)
            .persist(&metadata_dir.join("snapshot.bin"))
            .await
            .unwrap();
        {
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 100)
                .await
                .unwrap();
            journal
                .append(make_prepare_with_commit(100, 100, 32))
                .await
                .unwrap();
            for op in 101..101 + contiguous {
                journal
                    .append(make_prepare_with_commit(op, 100, 32))
                    .await
                    .unwrap();
            }
            for op in 179..=181 {
                journal
                    .append(make_prepare_with_commit(op, op - 1, 32))
                    .await
                    .unwrap();
            }
        }
        let recovered = recover::<TestStm>(
            directory.path(),
            CLUSTERED,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .unwrap();
        assert_eq!(recovered.chain_break_op, Some(179));
        assert_eq!(recovered.last_applied_op, None);
        assert_eq!(recovered.last_journaled_op, Some(181));
        assert_eq!(recovered.journal.last_op(), Some(181));
    }
}

#[compio::test]
async fn given_a_fork_after_a_snapshot_when_recovering_should_stop_at_the_snapshot_parent() {
    let directory = tempdir().unwrap();
    let metadata_dir = directory.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    protected_snapshot(100)
        .persist(&metadata_dir.join("snapshot.bin"))
        .await
        .unwrap();
    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 100)
            .await
            .unwrap();
        let fork = make_chained_prepare(101, 101, 0xdead_beef);
        let child = make_chained_prepare(102, 102, fork.header().checksum);
        journal.append(fork).await.unwrap();
        journal
            .append(make_chained_prepare(100, 100, 0))
            .await
            .unwrap();
        journal.append(child).await.unwrap();
    }
    let recovered = recover::<TestStm>(
        directory.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.chain_break_op, Some(101));
    assert_eq!(recovered.last_applied_op, None);
    assert_eq!(recovered.last_journaled_op, Some(102));
    assert_eq!(recovered.journal.last_op(), Some(102));
}

#[compio::test]
async fn given_an_uncommitted_root_and_disconnected_tail_when_recovering_should_not_apply_root() {
    type UserStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;
    let directory = tempdir().unwrap();
    let metadata_dir = directory.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let body = CreateUserRequest {
        username: WireName::new("uncommitted-root").unwrap(),
        password: "hash".to_owned(),
        status: UserStatus::Active.as_code(),
        permissions: None,
        options: WireOptions::empty(),
    }
    .to_bytes();
    let mut root = make_prepare_with_commit(1, 0, body.len());
    root.as_mut_slice()[HEADER_SIZE..].copy_from_slice(&body);
    let header =
        bytemuck::checked::from_bytes_mut::<PrepareHeader>(&mut root.as_mut_slice()[..HEADER_SIZE]);
    header.operation = Operation::CreateUser;
    header.timestamp = 1;
    header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
    header.checksum = header.identity_checksum();
    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        journal.append(root).await.unwrap();
        for op in 179..=181 {
            journal
                .append(make_prepare_with_commit(op, op - 1, 32))
                .await
                .unwrap();
        }
    }
    let recovered = recover::<UserStm>(
        directory.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert!(
        recovered
            .mux_stm
            .users()
            .read(|users| users.items.is_empty())
    );
    assert_eq!(recovered.last_applied_op, None);
    assert_eq!(recovered.last_journaled_op, Some(181));
    assert_eq!(recovered.chain_break_op, Some(179));
    assert_eq!(recovered.journal.last_op(), Some(181));
}

#[compio::test]
async fn given_a_disconnected_solo_wal_when_recovering_should_refuse_without_rewriting_it() {
    for forked in [false, true] {
        let directory = tempdir().unwrap();
        let metadata_dir = directory.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        protected_snapshot(100)
            .persist(&metadata_dir.join("snapshot.bin"))
            .await
            .unwrap();
        let path = metadata_dir.join("journal.wal");
        {
            let journal = PrepareJournal::open(&path, 100).await.unwrap();
            if forked {
                let fork = make_chained_prepare(101, 101, 0xdead_beef);
                let child = make_chained_prepare(102, 102, fork.header().checksum);
                journal.append(fork).await.unwrap();
                journal
                    .append(make_chained_prepare(100, 100, 0))
                    .await
                    .unwrap();
                journal.append(child).await.unwrap();
            } else {
                journal
                    .append(make_prepare_with_commit(100, 100, 32))
                    .await
                    .unwrap();
                journal
                    .append(make_prepare_with_commit(179, 178, 32))
                    .await
                    .unwrap();
            }
            journal.storage_ref().fsync().await.unwrap();
        }
        let before = std::fs::read(&path).unwrap();
        assert!(matches!(
            recover::<TestStm>(directory.path(), SOLO,
                journal::prepare_journal::DEFAULT_SLOT_COUNT, CLIENTS_TABLE_MAX,
                |_| {}, ChangeLogCapacities::default()).await,
            Err(RecoveryError::DisconnectedSoloJournal { op, .. })
                if op == if forked { 101 } else { 179 }
        ));
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }
}

#[compio::test]
async fn given_a_gap_when_recovering_a_cluster_should_preserve_the_durable_suffix() {
    // Ops 1-3 then 5: op 4 never landed. Replaying 5 over a state machine that
    // never saw 4 diverges silently, and the WAL scan waves this through --
    // its chain check only fires on CONSECUTIVE ops, since a gap is also what
    // ordinary compaction leaves behind.
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        for op in 1..=3u64 {
            journal
                .append(make_prepare_with_commit(op, op, 32))
                .await
                .unwrap();
        }
        journal
            .append(make_prepare_with_commit(5, 5, 32))
            .await
            .unwrap();
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    assert_eq!(recovered.chain_break_op, Some(5));
    assert_eq!(
        recovered.last_applied_op,
        Some(3),
        "op 5 must not apply across the hole at op 4"
    );
    assert_eq!(
        recovered.last_journaled_op,
        Some(5),
        "the restored head must include every durable prepare for the view change"
    );
    assert_eq!(
        recovered.journal.last_op(),
        Some(5),
        "only a cluster view-log proof may remove a durable prepare"
    );
    assert_eq!(
        recovered.journal.snapshot_op(),
        0,
        "truncating a suffix must leave the watermark, or the ops stop being refillable"
    );
}

#[compio::test]
async fn given_repaired_adopted_bodies_when_restarting_should_retain_them_without_recertifying() {
    const CERTIFIED_VIEW: u32 = 5;
    const ANNOUNCED_VIEW: u32 = 7;
    const BINDING: u64 = 2;
    const COMMITTED: u64 = 4;
    const ANNOUNCED_HEAD: u64 = 5;
    for (missing_op, expected_applied, expected_chain_break) in [
        (None, COMMITTED - 1, None),
        (Some(BINDING + 1), BINDING - 1, Some(COMMITTED)),
    ] {
        let directory = tempdir().unwrap();
        let metadata_dir = directory.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        let mut messages = Vec::new();
        let mut parent = 0;
        for op in 1..=ANNOUNCED_HEAD {
            let mut prepare = make_chained_prepare(op, op.saturating_sub(1), parent);
            let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut prepare.as_mut_slice()[..HEADER_SIZE],
            );
            header.cluster = CLUSTERED.cluster;
            header.group = server_common::sharding::METADATA_GROUP;
            header.view = ANNOUNCED_VIEW;
            header.timestamp = op;
            header.checksum = header.identity_checksum();
            parent = header.checksum;
            messages.push(prepare);
        }
        let certificate = HistoryCertificate::new(
            CERTIFIED_VIEW,
            BINDING,
            messages[usize::try_from(BINDING).unwrap() - 1]
                .header()
                .checksum,
        );
        let adopted = consensus::AdoptedView {
            view: ANNOUNCED_VIEW,
            group: server_common::sharding::METADATA_GROUP,
            partition_incarnation: 0,
            op_head: ANNOUNCED_HEAD,
            commit_max: COMMITTED,
            headers: messages
                .iter()
                .rev()
                .map(|prepare| *prepare.header())
                .collect(),
        };
        let state = VsrState {
            view: ANNOUNCED_VIEW,
            log_view: ANNOUNCED_VIEW,
            commit_max: COMMITTED,
            adopted_view: Some(adopted),
            ..vsr_state_with_checkpoint(0, 0)
        }
        .with_history_certificate(Some(certificate));
        {
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
                .await
                .unwrap();
            for prepare in &messages[..usize::try_from(COMMITTED).unwrap()] {
                if Some(prepare.header().op) != missing_op {
                    journal.append(prepare.clone()).await.unwrap();
                }
            }
            // A resident tail with a different identity must still be discarded.
            let mut divergent = messages[usize::try_from(ANNOUNCED_HEAD).unwrap() - 1].clone();
            let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(
                &mut divergent.as_mut_slice()[..HEADER_SIZE],
            );
            header.request += 1;
            header.checksum = header.identity_checksum();
            journal.append(divergent).await.unwrap();
            journal.storage_ref().fsync().await.unwrap();
            let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
            superblock.write(&state.to_bytes()).await.unwrap();
        }
        // The donor is gone. Both boots must recover the last copy of the
        // committed body, including when an earlier repair is still missing.
        for _ in 0..2 {
            let recovered = recover::<TestStm>(
                directory.path(),
                CLUSTERED,
                journal::prepare_journal::DEFAULT_SLOT_COUNT,
                CLIENTS_TABLE_MAX,
                |_| {},
                ChangeLogCapacities::default(),
            )
            .await
            .unwrap();
            assert_eq!(
                recovered.journal.last_op(),
                Some(COMMITTED),
                "gap {missing_op:?}"
            );
            let retained = recovered
                .journal
                .entry(messages[usize::try_from(COMMITTED).unwrap() - 1].header())
                .await
                .unwrap();
            assert_eq!(
                retained.as_slice(),
                messages[usize::try_from(COMMITTED).unwrap() - 1].as_slice()
            );
            assert!(
                recovered
                    .journal
                    .header(usize::try_from(ANNOUNCED_HEAD).unwrap())
                    .is_none()
            );
            // A retained body beyond a gap cannot establish the replay commit point.
            assert_eq!(recovered.last_applied_op, Some(expected_applied));
            assert_eq!(recovered.chain_break_op, expected_chain_break);
            if let Some(missing) = missing_op {
                assert!(
                    recovered
                        .journal
                        .header(usize::try_from(missing).unwrap())
                        .is_none()
                );
            }
            assert_eq!(
                recovered
                    .recovered_state
                    .as_ref()
                    .unwrap()
                    .history_certificate(),
                Some(certificate),
            );
        }
    }
}

/// Entries journaled for a view the replica recorded but never proved go before
/// replay can apply them or count their commit stamps. While no later view is
/// recorded, every entry stays the certified view's.
#[compio::test]
async fn recover_drops_entries_journaled_for_a_view_it_never_proved() {
    const CERTIFIED_VIEW: u32 = 5;
    const ADOPTED_VIEW: u32 = 7;
    const BINDING: u64 = 2;
    const HEAD: u64 = 4;
    for (view, kept) in [(ADOPTED_VIEW, BINDING), (CERTIFIED_VIEW, HEAD)] {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        {
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
                .await
                .unwrap();
            let mut parent = 0;
            let mut binding = None;
            for op in 1..=HEAD {
                let prepare = make_chained_prepare(op, op, parent);
                parent = prepare.header().checksum;
                if op == BINDING {
                    binding = Some(HistoryCertificate::new(CERTIFIED_VIEW, op, parent));
                }
                journal.append(prepare).await.unwrap();
            }
            journal.storage_ref().fsync().await.unwrap();
            let state = VsrState {
                view,
                log_view: view,
                ..vsr_state_with_checkpoint(0, 0)
            }
            .with_history_certificate(binding);
            let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
            superblock.write(&state.to_bytes()).await.unwrap();
        }

        let recovered = recover::<TestStm>(
            dir.path(),
            CLUSTERED,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .unwrap();
        assert_eq!(recovered.history.log_view(), CERTIFIED_VIEW, "view {view}");
        assert_eq!(recovered.journal.last_op(), Some(kept), "view {view}");
        assert_eq!(recovered.last_journaled_op, Some(kept), "view {view}");
        assert_eq!(
            recovered.last_applied_op,
            Some(kept),
            "view {view}: a commit stamp from a dropped entry applied its predecessors"
        );
    }
}

#[compio::test]
async fn recover_stops_at_a_broken_chain_between_consecutive_ops() {
    // Consecutive and sealed on both ends, but op 3 names a parent that is not
    // op 2: a fork left by a crash mid view change. Ops are appended out of
    // ascending file order so the scan's own chain check does not fire first.
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        let first = make_chained_prepare(1, 1, 0);
        let first_checksum = first.header().checksum;
        journal.append(first).await.unwrap();
        let second = make_chained_prepare(2, 2, first_checksum);
        journal.append(second).await.unwrap();
        // Parent of a prepare that is not op 2.
        journal
            .append(make_chained_prepare(3, 3, 0xdead_beef))
            .await
            .unwrap();
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await;

    // The WAL scan reaches this first and refuses boot: consecutive ops, both
    // sealed, chain broken, with no entry after it is only a tail. Either
    // outcome is a refusal to apply the fork; what must never happen is a
    // clean recovery that replayed op 3.
    match recovered {
        Err(RecoveryError::Journal(_) | RecoveryError::Io(_)) => {}
        Ok(recovered) => {
            assert!(
                recovered.last_applied_op < Some(3),
                "op 3 forks the chain and must not be applied"
            );
        }
        Err(other) => panic!("unexpected recovery error: {other:?}"),
    }
}

#[compio::test]
async fn recover_applies_only_the_committed_prefix() {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    // Ops 1-5 journaled, but the last entry proves commit only up to 3:
    // the primary crashed before 4 and 5 reached quorum.
    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        for op in 1..=4u64 {
            journal
                .append(make_prepare_with_commit(op, op.saturating_sub(1), 32))
                .await
                .unwrap();
        }
        journal
            .append(make_prepare_with_commit(5, 3, 32))
            .await
            .unwrap();
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.last_applied_op, Some(3));
    assert_eq!(recovered.last_journaled_op, Some(5));
    assert_eq!(recovered.journal.last_op(), Some(5));
}

#[compio::test]
async fn recover_snapshot_plus_journal() {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    // Snapshot at op 5
    let snapshot = protected_snapshot(5);
    snapshot
        .persist(&metadata_dir.join("snapshot.bin"))
        .await
        .unwrap();

    // WAL has ops 1-10
    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        for op in 1..=10 {
            journal.append(make_prepare(op, 32)).await.unwrap();
        }
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    // Replays ops 6-9 (snapshot at 5; op 10's entry proves commit=9).
    assert_eq!(recovered.last_applied_op, Some(9));
    assert_eq!(recovered.last_journaled_op, Some(10));
    assert_eq!(
        recovered
            .snapshot
            .as_ref()
            .map(IggySnapshot::sequence_number),
        Some(5)
    );
}

#[compio::test]
async fn recovery_refuses_invalid_session_protection_before_repairing_the_wal() {
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let wal_path = metadata_dir.join("journal.wal");
    {
        let journal = PrepareJournal::open(&wal_path, 0).await.unwrap();
        journal
            .append(make_client_prepare(3, Operation::Register, 7, 1, 0))
            .await
            .unwrap();
        journal.storage_ref().fsync().await.unwrap();
    }
    let mut before = std::fs::read(&wal_path).unwrap();
    before.extend_from_slice(b"torn-prepare-header");
    std::fs::write(&wal_path, &before).unwrap();

    let mut malformed = protected_snapshot(2);
    malformed
        .snapshot_mut()
        .client_table
        .as_mut()
        .unwrap()
        .capacity = 0;
    for snapshot in [IggySnapshot::new(2), malformed] {
        snapshot
            .persist(&metadata_dir.join("snapshot.bin"))
            .await
            .unwrap();
        let result = recover::<TestStm>(
            dir.path(),
            SOLO,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await;
        assert!(matches!(
            result,
            Err(
                RecoveryError::RetryProtection(consensus::ClientTableWireError::EmptyRing)
                    | RecoveryError::ClientTableDecode(
                        ClientTableDecodeError::SlotOutOfRange { .. }
                    )
            )
        ));
        assert_eq!(std::fs::read(&wal_path).unwrap(), before);
        for slot in journal::superblock::SLOT_FILE_NAMES {
            assert!(!metadata_dir.join(slot).exists());
        }
    }
}

// The fold closes the gap above: same WAL and same floor, but the checkpoint
// carries the client table as it stood at the floor, so the pre-floor
// watermark is restored and only advanced by replay. Without this, replicas
// that checkpoint at different ops disagree on which requests are duplicates
// and exactly-once silently degrades to at-least-once.
#[compio::test]
async fn recover_restores_the_watermark_from_a_folded_checkpoint_table() {
    const CLIENT: u128 = 0x1337;
    const USER: u32 = 7;
    const FLOOR: u64 = 2;

    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    // The table as the live commit path left it at the floor: registered at
    // op 1, request 1 committed at op 2.
    let mut at_checkpoint = ClientTable::new(CLIENTS_TABLE_MAX);
    let register = make_client_prepare(1, Operation::Register, CLIENT, USER, 0);
    at_checkpoint
        .commit_register(
            CLIENT,
            USER,
            [0x5a; 32],
            build_reply_message(register.header(), &bytes::Bytes::new()),
        )
        .unwrap();
    let app = make_client_prepare(2, Operation::CreateStream, CLIENT, USER, 1);
    at_checkpoint.commit_reply(
        CLIENT,
        USER,
        build_reply_message(app.header(), &bytes::Bytes::new()),
    );

    let mut snapshot = protected_snapshot(FLOOR);
    snapshot.snapshot_mut().client_table = Some(at_checkpoint.to_snapshot());
    snapshot
        .persist(&metadata_dir.join("snapshot.bin"))
        .await
        .unwrap();

    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        for entry in [
            register,
            app,
            // The rebind, above the floor, so replay does see this one.
            make_client_prepare(3, Operation::Register, CLIENT, USER, 0),
        ] {
            journal.append(entry).await.unwrap();
        }
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    let table = &recovered.client_table;
    assert_eq!(
        table.get_epoch(CLIENT),
        Some(1),
        "a matching registration preserves the original epoch"
    );
    assert_eq!(
        table.get_watermark(CLIENT),
        Some(1),
        "the pre-floor watermark comes back from the checkpoint's folded table"
    );
    assert_eq!(
        table.get_user_id(CLIENT),
        Some(USER),
        "the folded entry carries the acting user, so no metadata lookup is needed"
    );
}

#[compio::test]
async fn given_finalization_when_replaying_should_release_only_sessions_ended_at_or_below_it() {
    const CLIENT: u128 = 7;
    const USER: u32 = 0;
    const SNAPSHOT_OP: u64 = 2;
    const CURRENT_REVISION: u64 = 2;
    type SessionStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;

    for below_end in [1, 0] {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        let mut table = ClientTable::new(CLIENTS_TABLE_MAX);
        let register = make_client_prepare(1, Operation::Register, CLIENT, USER, 0);
        table
            .commit_register(
                CLIENT,
                USER,
                [0x5a; 32],
                build_reply_message(register.header(), &bytes::Bytes::new()),
            )
            .unwrap();
        let logout = make_client_prepare(SNAPSHOT_OP, Operation::Logout, CLIENT, USER, 1);
        table
            .commit_logout(
                CLIENT,
                USER,
                1,
                build_reply_message(logout.header(), &bytes::Bytes::new()),
            )
            .unwrap();
        let identity = table.ended_sessions().next().unwrap();
        let mut snapshot = protected_snapshot(SNAPSHOT_OP);
        snapshot.snapshot_mut().client_table = Some(table.to_snapshot());
        snapshot.snapshot_mut().users = Some(Users::default().to_snapshot());
        snapshot.snapshot_mut().streams = Some(StreamsSnapshot {
            lifecycle_intents: std::collections::BTreeMap::default(),
            retired_origins: std::collections::BTreeMap::default(),
            cluster: crate::stm::cluster::ClusterState::default(),
            segments: Vec::new(),
            predecessors: std::collections::BTreeSet::new(),
            restored_revision: None,
            items: Vec::new(),
            revision: CURRENT_REVISION,
            namespace_revision: CURRENT_REVISION,
        });
        snapshot
            .persist(&metadata_dir.join("snapshot.bin"))
            .await
            .unwrap();

        let retired_through = identity.metadata_watermark - below_end;
        let body = FinalizeSessionRequest {
            retired_through,
            debt: Vec::new(),
        }
        .to_bytes();
        let mut prepare = make_prepare(SNAPSHOT_OP + 1, body.len());
        prepare.as_mut_slice()[HEADER_SIZE..].copy_from_slice(&body);
        let prepare = prepare.transmute_header(|old, header: &mut PrepareHeader| {
            *header = old;
            header.operation = Operation::FinalizeSession;
            header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
        });
        {
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), SNAPSHOT_OP)
                .await
                .unwrap();
            journal.append(prepare).await.unwrap();
            journal.storage_ref().fsync().await.unwrap();
        }
        let recovered = recover::<SessionStm>(
            dir.path(),
            SOLO,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await
        .unwrap();
        assert_eq!(recovered.last_applied_op, Some(SNAPSHOT_OP + 1));
        assert_eq!(
            recovered.client_table.ended_sessions().next(),
            (retired_through < identity.metadata_watermark).then_some(identity),
            "WAL replay must keep a session that ended above the watermark"
        );
    }
}

// The IGGY-137 restart contract: a rebooted node must remember where
// each client left off. Replay re-mints the epoch, restores the
// watermark, and re-caches the reply so a retry of the last committed
// request id dedups instead of re-executing or silently dropping.
#[compio::test]
async fn recover_rebuilds_client_table_from_wal() {
    use consensus::client_table::RequestStatus;

    const CLIENT: u128 = 0x1337;
    const USER: u32 = 7;

    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        journal
            .append(make_client_prepare(1, Operation::Register, CLIENT, USER, 0))
            .await
            .unwrap();
        journal
            .append(make_client_prepare(
                2,
                Operation::CreateStream,
                CLIENT,
                USER,
                1,
            ))
            .await
            .unwrap();
        journal.storage_ref().fsync().await.unwrap();
    }

    // Solo: every journaled op is committed.
    let recovered = recover::<TestStm>(
        dir.path(),
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    let table = &recovered.client_table;
    assert_eq!(table.get_epoch(CLIENT), Some(1), "register minted epoch 1");
    assert_eq!(table.get_user_id(CLIENT), Some(USER));
    assert_eq!(
        table.get_watermark(CLIENT),
        Some(1),
        "committed request 1 restored the watermark"
    );
    match table.check_request(CLIENT, 1, 1, Operation::CreateStream) {
        RequestStatus::Duplicate(cached) => {
            assert_eq!(cached.header().request, 1, "retry replays the cached reply");
        }
        other @ (RequestStatus::New
        | RequestStatus::AlreadyApplied { .. }
        | RequestStatus::OperationMismatch { .. }
        | RequestStatus::NoSession
        | RequestStatus::Fenced { .. }
        | RequestStatus::EpochAhead { .. }) => panic!("expected Duplicate, got {other:?}"),
    }
    assert!(
        matches!(
            table.check_request(CLIENT, 1, 2, Operation::CreateStream),
            RequestStatus::New
        ),
        "the next request id is admitted"
    );
}

#[compio::test]
async fn recover_retains_the_logout_result_and_ended_session() {
    const CLIENT: u128 = 0x1337;
    const USER: u32 = 7;

    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();

    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        journal
            .append(make_client_prepare(1, Operation::Register, CLIENT, USER, 0))
            .await
            .unwrap();
        journal
            .append(make_client_prepare(2, Operation::Logout, CLIENT, USER, 1))
            .await
            .unwrap();
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        recovered.client_table.get_epoch(CLIENT),
        None,
        "an ended session cannot accept another mutation"
    );
    assert_eq!(recovered.client_table.count(), 1);
    assert!(matches!(
        recovered
            .client_table
            .check_request(CLIENT, 1, 1, Operation::Logout),
        consensus::client_table::RequestStatus::Duplicate(_)
    ));
    assert!(matches!(
        recovered
            .client_table
            .check_request(CLIENT, 1, 2, Operation::CreateStream),
        consensus::client_table::RequestStatus::NoSession
    ));
    let sessions = recovered
        .change_log
        .read(|log| {
            log.ring(MetadataChangeClass::Activity)
                .entries()
                .iter()
                .map(|entry| (entry.op, entry.kind))
                .collect::<Vec<_>>()
        })
        .expect("readable");
    assert_eq!(
        sessions,
        [
            (1, WireMetadataChangeKind::SessionRegistered),
            (2, WireMetadataChangeKind::SessionClosed)
        ],
        "replay must record the session the logout ended"
    );
    assert_eq!(recovered.last_applied_op, Some(2));
}

#[compio::test]
async fn given_reused_user_id_when_pending_operations_commit_should_reject_the_old_session() {
    const CLIENT: u128 = 1;
    const ROOT_CLIENT: u128 = 2;
    const REPLACEMENT_CLIENT: u128 = 3;
    const USER: u32 = 1;
    const ROOT_SESSION: u64 = 1;
    const SESSION: u64 = 3;
    const REPLACEMENT_SESSION: u64 = 8;
    const TOKEN_HASH: [u8; PAT_TOKEN_HASH_BYTES] = [b'a'; PAT_TOKEN_HASH_BYTES];
    type UserStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;

    // Admission rejects reserved IDs, but previously committed sessions must
    // still replay and fence their pending operations after user deletion.
    for (client_id, replace_before_token) in [
        CLIENT,
        message_bus::server_internal_client_id(0),
        message_bus::AUTO_COMMIT_CLIENT_ID,
    ]
    .into_iter()
    .flat_map(|client_id| [(client_id, false), (client_id, true)])
    {
        let directory = tempdir().unwrap();
        let metadata_dir = directory.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        let stm = UserStm::default();
        stm.users().ensure_root_user("root", "hash");
        let table = RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX));
        let mut account = CreateUserRequest {
            username: WireName::new("original").unwrap(),
            password: "hash".to_owned(),
            status: UserStatus::Active.as_code(),
            permissions: None,
            options: WireOptions::empty(),
        };
        let original = account.to_bytes();
        account.username = WireName::new("replacement").unwrap();
        account.permissions = Some(WirePermissions {
            global: WireGlobalPermissions {
                manage_servers: false,
                read_servers: false,
                manage_users: false,
                read_users: false,
                manage_streams: true,
                read_streams: false,
                manage_topics: false,
                read_topics: false,
                poll_messages: false,
                send_messages: false,
            },
            streams: Vec::new(),
        });
        let token = CreatePersonalAccessTokenRequest {
            user_id: USER,
            name: WireName::new("token").unwrap(),
            expiry: 0,
            token_hash: TOKEN_HASH,
        }
        .to_bytes();
        let stream = CreateStreamRequest {
            name: WireName::new("stream").unwrap(),
            options: WireOptions::empty(),
        }
        .to_bytes();
        // Each op is stamped with its own number, so an account created at
        // op N has creation time N and access revision N.
        let register = |created_at| {
            RegisterRequest {
                credential: CredentialProof::account(created_at, created_at),
                bind_verifier: [0x5a; 32],
            }
            .to_bytes()
        };
        let replacement = (
            Operation::CreateUser,
            account.to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        );
        let pending_token = (
            Operation::CreatePersonalAccessToken,
            token.clone(),
            client_id,
            USER,
            SESSION,
        );
        let (first, second) = if replace_before_token {
            (replacement, pending_token)
        } else {
            (pending_token, replacement)
        };
        let operations = [
            (Operation::Register, register(1), ROOT_CLIENT, 0, 0),
            (
                Operation::CreateUser,
                original,
                ROOT_CLIENT,
                0,
                ROOT_SESSION,
            ),
            (Operation::Register, register(2), client_id, USER, 0),
            (
                Operation::DeleteUser,
                DeleteUserRequest {
                    user_id: WireIdentifier::numeric(USER),
                }
                .to_bytes(),
                ROOT_CLIENT,
                0,
                ROOT_SESSION,
            ),
            first,
            second,
            (
                Operation::CreateStream,
                stream.clone(),
                client_id,
                USER,
                SESSION,
            ),
            (
                Operation::Register,
                register(if replace_before_token { 5 } else { 6 }),
                REPLACEMENT_CLIENT,
                USER,
                0,
            ),
            (
                Operation::CreatePersonalAccessToken,
                token,
                REPLACEMENT_CLIENT,
                USER,
                REPLACEMENT_SESSION,
            ),
            (
                Operation::CreateStream,
                stream,
                REPLACEMENT_CLIENT,
                USER,
                REPLACEMENT_SESSION,
            ),
            (
                Operation::CompleteLifecycle,
                CompleteLifecycleRequest::new(
                    ROOT_SESSION,
                    0,
                    vec![LifecycleCompletion {
                        topic_id: 0,
                        partition_id: 0,
                        partition_op: 1,
                    }],
                )
                .unwrap()
                .to_bytes(),
                message_bus::server_internal_client_id(server_common::sharding::METADATA_GROUP),
                0,
                1,
            ),
        ];
        let mut parent = 0;
        {
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
                .await
                .unwrap();
            for (index, (operation, body, client, user_id, session)) in
                operations.into_iter().enumerate()
            {
                let op = u64::try_from(index).unwrap() + 1;
                let mut prepare = make_prepare(op, body.len());
                prepare.as_mut_slice()[HEADER_SIZE..].copy_from_slice(&body);
                let prepare = consensus::seal_prepare_checksum(prepare.transmute_header(
                    |old, header: &mut PrepareHeader| {
                        *header = old;
                        header.operation = operation;
                        header.client = client;
                        header.user_id = user_id;
                        header.session = session;
                        header.request = if operation == Operation::Register {
                            0
                        } else {
                            op
                        };
                        header.timestamp = op;
                        header.parent = parent;
                        header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
                    },
                ));
                parent = prepare.header().checksum;
                let reply =
                    apply_committed_prepare(&stm, &table, true, |_| {}, prepare.clone()).reply;
                let status = if operation == Operation::Register {
                    result_code(reply.body()).unwrap_or(0)
                } else {
                    result_code(reply.body()).unwrap()
                };
                let stale = client == client_id && operation != Operation::Register;
                assert_eq!(
                    status,
                    if stale {
                        IggyError::StaleClient.as_code()
                    } else {
                        0
                    },
                    "{operation:?} at op {op}, client {client_id}, replace before token: {replace_before_token}"
                );
                if stale {
                    assert_eq!(stm.users().read(|users| users.pat_count_of(USER)), 0);
                    assert!(stm.streams().read(|streams| streams.items.is_empty()));
                }
                journal.append(prepare).await.unwrap();
            }
            journal.storage_ref().fsync().await.unwrap();
        }
        let recovered = recover::<UserStm>(
            directory.path(),
            SOLO,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |stm| stm.users().ensure_root_user("root", "hash"),
            ChangeLogCapacities::default(),
        )
        .await
        .unwrap();
        assert_eq!(recovered.client_table.encode(), table.borrow().encode());
        assert_eq!(recovered.client_table.get_epoch(client_id), None);
        assert_eq!(
            recovered.client_table.get_epoch(REPLACEMENT_CLIENT),
            Some(REPLACEMENT_SESSION)
        );
        assert_eq!(
            recovered.mux_stm.users().read(|users| {
                let replacement = users.user_by_name("replacement").unwrap();
                (replacement.id, users.pat_count_of(USER))
            }),
            (USER, 1)
        );
        assert_eq!(
            recovered
                .mux_stm
                .streams()
                .read(|streams| streams.items.len()),
            1
        );
    }
}

/// WAL replay must rebuild the table that live apply built. A request the
/// primary admitted before the revocation of its user committed commits
/// right behind it as a `StaleClient` no-op, and a checkpoint of that table
/// must restart.
#[compio::test]
async fn given_revoked_user_when_replaying_wal_should_preserve_session_revocation() {
    const CLIENT: u128 = 0x1337;
    const ROOT_CLIENT: u128 = CLIENT + 1;
    const USER: u32 = 1;
    const ROOT_SESSION: u64 = 1;
    // The op of the registration that runs before the revocation.
    const SESSION: u64 = 3;
    const REVOCATION_OP: u64 = 4;
    type UserStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;
    for (operation, register_first, replace) in [
        (Operation::DeleteUser, true, false),
        (Operation::UpdateUserResolved, true, false),
        (Operation::ChangePassword, true, false),
        (Operation::DeleteUser, false, false),
        (Operation::UpdateUserResolved, false, false),
        (Operation::ChangePassword, false, false),
        (Operation::DeleteUser, false, true),
    ] {
        let directory = tempdir().unwrap();
        let metadata_dir = directory.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        let register = |user_created_at| {
            RegisterRequest {
                credential: CredentialProof::account(user_created_at, user_created_at),
                bind_verifier: [0x5a; 32],
            }
            .to_bytes()
        };
        let create = CreateUserRequest {
            username: WireName::new("user").unwrap(),
            password: "hash".to_owned(),
            status: UserStatus::Active.as_code(),
            permissions: None,
            options: WireOptions::empty(),
        }
        .to_bytes();
        let revocation = if operation == Operation::DeleteUser {
            DeleteUserRequest {
                user_id: WireIdentifier::numeric(USER),
            }
            .to_bytes()
        } else if operation == Operation::ChangePassword {
            // The user was created at op 2, its access revision.
            ChangePasswordRequest {
                user_id: WireIdentifier::numeric(USER),
                access_revision: 2,
                keep_session: true,
                password_hash: "new-hash".to_owned(),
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
        };
        let registration = (Operation::Register, register(2), CLIENT, USER, 0);
        let mut entries = vec![
            (Operation::Register, register(1), ROOT_CLIENT, 0, 0),
            (
                Operation::CreateUser,
                create.clone(),
                ROOT_CLIENT,
                0,
                ROOT_SESSION,
            ),
        ];
        if register_first {
            entries.push(registration.clone());
        }
        entries.push((operation, revocation, ROOT_CLIENT, 0, ROOT_SESSION));
        if register_first {
            let pipelined = CreateStreamRequest {
                name: WireName::new("stream").unwrap(),
                options: WireOptions::empty(),
            }
            .to_bytes();
            entries.push((Operation::CreateStream, pipelined, CLIENT, USER, SESSION));
        }
        if replace {
            entries.push((Operation::CreateUser, create, ROOT_CLIENT, 0, ROOT_SESSION));
        }
        if !register_first {
            entries.push(registration);
        }
        let last_op = entries.len() as u64;
        let stm = UserStm::default();
        stm.users().ensure_root_user("root", "hash");
        let table = RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX));
        let live_log = MetadataChangeLog::new(ChangeLogCapacities::default());
        let mut last_reply = None;
        let mut parent = 0;
        {
            let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
                .await
                .unwrap();
            for (index, (operation, body, client, user_id, session)) in
                entries.into_iter().enumerate()
            {
                let op = index as u64 + 1;
                let mut prepare = make_prepare(op, body.len());
                prepare.as_mut_slice()[HEADER_SIZE..].copy_from_slice(&body);
                let prepare = consensus::seal_prepare_checksum(prepare.transmute_header(
                    |old, header: &mut PrepareHeader| {
                        *header = old;
                        header.operation = operation;
                        header.timestamp = op;
                        header.client = client;
                        header.user_id = user_id;
                        header.session = session;
                        header.request = if operation == Operation::Register {
                            0
                        } else {
                            op
                        };
                        header.parent = parent;
                        header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
                    },
                ));
                parent = prepare.header().checksum;
                let committed =
                    apply_committed_prepare(&stm, &table, true, |_| {}, prepare.clone());
                live_log
                    .append(prepare.header(), committed.changes)
                    .expect("live ops append in order");
                last_reply = Some(committed.reply);
                journal.append(prepare).await.unwrap();
            }
            journal.storage_ref().fsync().await.unwrap();
        }
        if register_first {
            assert_eq!(
                last_reply.and_then(|reply| result_code(reply.body())),
                Some(IggyError::StaleClient.as_code())
            );
        }
        let live = table.borrow().encode();
        ClientTable::decode(&live).expect("the state transfer form must decode");
        let recovered = recover::<UserStm>(
            directory.path(),
            SOLO,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |stm| {
                stm.users().ensure_root_user("root", "hash");
            },
            ChangeLogCapacities::default(),
        )
        .await
        .unwrap();
        assert_eq!(recovered.last_applied_op, Some(last_op));
        assert!(
            recovered.client_table.encode() == live,
            "{operation:?}: WAL replay must rebuild the live table"
        );
        assert_eq!(recovered.client_table.get_epoch(CLIENT), None);
        assert_eq!(
            recovered.client_table.get_epoch(ROOT_CLIENT),
            Some(ROOT_SESSION)
        );
        assert_eq!(
            recovered.change_log.snapshot(),
            live_log.snapshot(),
            "{operation:?}: WAL replay must rebuild the live change log"
        );
        let ended: Vec<_> = recovered.client_table.ended_sessions().collect();
        if register_first {
            assert_eq!(
                ended,
                vec![iggy_binary_protocol::requests::system::SessionIdentity {
                    client_id: CLIENT,
                    session: SESSION,
                    metadata_watermark: REVOCATION_OP,
                }]
            );
        } else {
            assert_eq!(
                ended,
                [] as [iggy_binary_protocol::requests::system::SessionIdentity; 0]
            );
        }
        drop(recovered);

        let mut checkpoint = <IggySnapshot as Snapshot>::create(&stm, last_op, 0).unwrap();
        checkpoint.snapshot_mut().client_table = Some(table.borrow().to_snapshot());
        checkpoint
            .persist(&metadata_dir.join("snapshot.bin"))
            .await
            .unwrap();
        let restarted = recover::<UserStm>(
            directory.path(),
            SOLO,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |stm| stm.users().ensure_root_user("root", "hash"),
            ChangeLogCapacities::default(),
        )
        .await
        .expect("restart must accept the checkpointed table");
        assert_eq!(
            restarted.client_table.ended_sessions().collect::<Vec<_>>(),
            ended
        );
    }
}

#[compio::test]
async fn given_a_token_delete_and_a_self_password_change_when_replaying_wal_should_end_the_sessions_live_apply_ended()
 {
    const CLIENT: u128 = 0x21;
    const ROOT_CLIENT: u128 = CLIENT + 1;
    const PASSWORD_CLIENT: u128 = CLIENT + 2;
    const LATE_CLIENT: u128 = CLIENT + 3;
    const OTHER_CLIENT: u128 = CLIENT + 4;
    const USER: u32 = 1;
    const ROOT_SESSION: u64 = 1;
    // Each op is stamped with its own number: the user is created at op 2,
    // its token at op 3 and the token session registers at op 4.
    const CREATED_AT: u64 = 2;
    const TOKEN_ID: u64 = 3;
    const TOKEN_SESSION: u64 = 4;
    const PASSWORD_SESSION: u64 = 5;
    const EXPIRED_WRITE: u64 = 6;
    const DELETE_OP: u64 = 7;
    // The refused late registration takes op 8.
    const OTHER_SESSION: u64 = 9;
    const CHANGE_OP: u64 = 10;
    const TOKEN_HASH: [u8; PAT_TOKEN_HASH_BYTES] = [b'c'; PAT_TOKEN_HASH_BYTES];
    type UserStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;
    let directory = tempdir().unwrap();
    let metadata_dir = directory.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let register = |credential| {
        RegisterRequest {
            credential,
            bind_verifier: [0x5a; 32],
        }
        .to_bytes()
    };
    let token_proof = CredentialProof::token(CREATED_AT, TOKEN_ID);
    let entries = [
        (
            Operation::Register,
            register(CredentialProof::account(1, 1)),
            ROOT_CLIENT,
            0,
            0,
        ),
        (
            Operation::CreateUser,
            CreateUserRequest {
                username: WireName::new("user").unwrap(),
                password: "hash".to_owned(),
                status: UserStatus::Active.as_code(),
                permissions: None,
                options: WireOptions::empty(),
            }
            .to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        (
            Operation::CreatePersonalAccessToken,
            CreatePersonalAccessTokenRequest {
                user_id: USER,
                name: WireName::new("ci").unwrap(),
                expiry: EXPIRED_WRITE - TOKEN_ID,
                token_hash: TOKEN_HASH,
            }
            .to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        (Operation::Register, register(token_proof), CLIENT, USER, 0),
        (
            Operation::Register,
            register(CredentialProof::account(CREATED_AT, CREATED_AT)),
            PASSWORD_CLIENT,
            USER,
            0,
        ),
        (
            Operation::CreatePersonalAccessToken,
            CreatePersonalAccessTokenRequest {
                user_id: USER,
                name: WireName::new("after-expiry").unwrap(),
                expiry: 0,
                token_hash: [b'd'; PAT_TOKEN_HASH_BYTES],
            }
            .to_bytes(),
            CLIENT,
            USER,
            TOKEN_SESSION,
        ),
        (
            Operation::DeletePersonalAccessToken,
            DeletePersonalAccessTokenRequest {
                user_id: USER,
                name: WireName::new("ci").unwrap(),
                only_if_expired: false,
            }
            .to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        (
            Operation::Register,
            register(token_proof),
            LATE_CLIENT,
            USER,
            0,
        ),
        (
            Operation::Register,
            register(CredentialProof::account(CREATED_AT, CREATED_AT)),
            OTHER_CLIENT,
            USER,
            0,
        ),
        // The password session changes its own password and stays.
        (
            Operation::ChangePassword,
            ChangePasswordRequest {
                user_id: WireIdentifier::numeric(USER),
                access_revision: CREATED_AT,
                keep_session: true,
                password_hash: "new-hash".to_owned(),
            }
            .to_bytes(),
            PASSWORD_CLIENT,
            USER,
            PASSWORD_SESSION,
        ),
    ];
    let last_op = entries.len() as u64;
    let stm = UserStm::default();
    stm.users().ensure_root_user("root", "hash");
    let table = RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX));
    let live_log = MetadataChangeLog::new(ChangeLogCapacities::default());
    let mut parent = 0;
    let mut before_delete = None;
    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        for (index, (operation, body, client, user_id, session)) in entries.into_iter().enumerate()
        {
            let op = index as u64 + 1;
            let mut prepare = make_prepare(op, body.len());
            prepare.as_mut_slice()[HEADER_SIZE..].copy_from_slice(&body);
            let prepare = consensus::seal_prepare_checksum(prepare.transmute_header(
                |old, header: &mut PrepareHeader| {
                    *header = old;
                    header.operation = operation;
                    header.timestamp = op;
                    header.client = client;
                    header.user_id = user_id;
                    header.session = session;
                    header.request = if operation == Operation::Register {
                        0
                    } else {
                        op
                    };
                    header.parent = parent;
                    header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
                },
            ));
            parent = prepare.header().checksum;
            let committed = apply_committed_prepare(&stm, &table, true, |_| {}, prepare.clone());
            if op == EXPIRED_WRITE {
                assert_eq!(
                    result_code(committed.reply.body()),
                    Some(IggyError::StaleClient.as_code())
                );
            }
            live_log
                .append(prepare.header(), committed.changes)
                .expect("live ops append in order");
            journal.append(prepare).await.unwrap();
            // Both sessions are open and the token is live, so the restored
            // token ids alone decide which sessions the replayed delete ends.
            if op == PASSWORD_SESSION {
                let mut checkpoint = <IggySnapshot as Snapshot>::create(&stm, op, 0).unwrap();
                checkpoint.snapshot_mut().client_table = Some(table.borrow().to_snapshot());
                checkpoint.snapshot_mut().change_log = live_log.snapshot();
                before_delete = Some(checkpoint);
            }
        }
        journal.storage_ref().fsync().await.unwrap();
    }
    let live = table.borrow().encode();
    let expected_ended = vec![
        iggy_binary_protocol::requests::system::SessionIdentity {
            client_id: CLIENT,
            session: TOKEN_SESSION,
            metadata_watermark: DELETE_OP,
        },
        iggy_binary_protocol::requests::system::SessionIdentity {
            client_id: OTHER_CLIENT,
            session: OTHER_SESSION,
            metadata_watermark: CHANGE_OP,
        },
    ];
    assert_eq!(
        table.borrow().ended_sessions().collect::<Vec<_>>(),
        expected_ended
    );
    assert_eq!(
        table.borrow().get_epoch(PASSWORD_CLIENT),
        Some(PASSWORD_SESSION)
    );
    assert_eq!(table.borrow().get_epoch(LATE_CLIENT), None);

    let recovered = recover::<UserStm>(
        directory.path(),
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |stm| stm.users().ensure_root_user("root", "hash"),
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.last_applied_op, Some(last_op));
    assert!(
        recovered.client_table.encode() == live,
        "WAL replay must rebuild the live table"
    );
    assert_eq!(
        recovered.change_log.snapshot(),
        live_log.snapshot(),
        "WAL replay must rebuild the live change log"
    );
    drop(recovered);

    let mut checkpoint = <IggySnapshot as Snapshot>::create(&stm, last_op, 0).unwrap();
    checkpoint.snapshot_mut().client_table = Some(table.borrow().to_snapshot());
    checkpoint
        .persist(&metadata_dir.join("snapshot.bin"))
        .await
        .unwrap();
    let restarted = recover::<UserStm>(
        directory.path(),
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |stm| stm.users().ensure_root_user("root", "hash"),
        ChangeLogCapacities::default(),
    )
    .await
    .expect("restart must accept the checkpointed table");
    assert_eq!(
        restarted.client_table.ended_sessions().collect::<Vec<_>>(),
        expected_ended
    );
    assert_eq!(restarted.client_table.token_id(CLIENT), TOKEN_ID);
    assert_eq!(restarted.client_table.token_id(PASSWORD_CLIENT), 0);
    assert!(
        !restarted
            .mux_stm
            .users()
            .read(|users| users.accepts_credential_at(
                USER,
                &token_proof,
                IggyTimestamp::from(100)
            )),
        "the deleted token must not come back from the checkpoint"
    );
    drop(restarted);

    before_delete
        .expect("a checkpoint before the delete")
        .persist(&metadata_dir.join("snapshot.bin"))
        .await
        .unwrap();
    let replayed = recover::<UserStm>(
        directory.path(),
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |stm| stm.users().ensure_root_user("root", "hash"),
        ChangeLogCapacities::default(),
    )
    .await
    .expect("restart must replay the delete over the earlier checkpoint");
    assert_eq!(replayed.last_applied_op, Some(last_op));
    // A restored entry keeps only its latest reply, so compare the checkpoint forms.
    let checkpointed =
        |table: &ClientTable| rmp_serde::to_vec(&table.to_snapshot()).expect("the table encodes");
    assert!(
        checkpointed(&replayed.client_table) == checkpointed(&table.borrow()),
        "replay over the checkpoint must rebuild the live table"
    );
    assert_eq!(
        replayed.change_log.snapshot(),
        live_log.snapshot(),
        "replay over the checkpoint must rebuild the live change log"
    );
}

#[compio::test]
async fn given_memberships_ended_by_logout_and_revocation_when_replaying_wal_should_rebuild_the_live_change_log()
 {
    const ROOT_CLIENT: u128 = 0x10;
    const CLIENT_A: u128 = 0x11;
    const CLIENT_B: u128 = 0x12;
    const USER: u32 = 1;
    // Epochs are the ops of the registrations below.
    const ROOT_SESSION: u64 = 1;
    const SESSION_A: u64 = 6;
    const SESSION_B: u64 = 7;
    type UserStm = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;
    let register = |user_created_at| {
        RegisterRequest {
            credential: CredentialProof::account(user_created_at, user_created_at),
            bind_verifier: [0x5a; 32],
        }
        .to_bytes()
    };
    let join = |client_id, session| {
        JoinConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
            client_id,
            session,
        }
        .to_bytes()
    };
    let entries = [
        (Operation::Register, register(1), ROOT_CLIENT, 0, 0),
        (
            Operation::CreateUser,
            CreateUserRequest {
                username: WireName::new("user").unwrap(),
                password: "hash".to_owned(),
                status: UserStatus::Active.as_code(),
                permissions: None,
                options: WireOptions::empty(),
            }
            .to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        (
            Operation::CreateStream,
            CreateStreamRequest {
                name: WireName::new("orders").unwrap(),
                options: WireOptions::empty(),
            }
            .to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        (
            Operation::CreateTopicWithAssignments,
            CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    partitions_count: 2,
                    name: WireName::new("events").unwrap(),
                    options: WireOptions::empty(),
                },
                derived_options: WireOptions::empty(),
                partitions: (0..2)
                    .map(|partition_id| CreatedPartitionAssignment {
                        partition_id,
                        consensus_group_id: u64::from(partition_id) + 1,
                        initial_view: 0,
                        members: Vec::new(),
                    })
                    .collect(),
                initial_segments_count: 1,
            }
            .to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        (
            Operation::CreateConsumerGroup,
            CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new("billing").unwrap(),
            }
            .to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        // The user was created at op 2, whose timestamp is 2.
        (Operation::Register, register(2), CLIENT_A, USER, 0),
        (Operation::Register, register(2), CLIENT_B, USER, 0),
        (
            Operation::JoinConsumerGroup,
            join(CLIENT_A, SESSION_A),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        (
            Operation::JoinConsumerGroup,
            join(CLIENT_B, SESSION_B),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
        (
            Operation::Logout,
            bytes::Bytes::new(),
            CLIENT_A,
            USER,
            SESSION_A,
        ),
        (
            Operation::DeleteUser,
            DeleteUserRequest {
                user_id: WireIdentifier::numeric(USER),
            }
            .to_bytes(),
            ROOT_CLIENT,
            0,
            ROOT_SESSION,
        ),
    ];
    let directory = tempdir().unwrap();
    let metadata_dir = directory.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let stm = UserStm::default();
    stm.users().ensure_root_user("root", "hash");
    let table = RefCell::new(ClientTable::new(CLIENTS_TABLE_MAX));
    let live_log = MetadataChangeLog::new(ChangeLogCapacities::default());
    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        let mut parent = 0;
        for (index, (operation, body, client, user_id, session)) in entries.into_iter().enumerate()
        {
            let op = index as u64 + 1;
            let mut prepare = make_prepare(op, body.len());
            prepare.as_mut_slice()[HEADER_SIZE..].copy_from_slice(&body);
            let prepare = consensus::seal_prepare_checksum(prepare.transmute_header(
                |old, header: &mut PrepareHeader| {
                    *header = old;
                    header.operation = operation;
                    header.timestamp = op;
                    header.client = client;
                    header.user_id = user_id;
                    header.session = session;
                    header.request = if operation == Operation::Register {
                        0
                    } else {
                        op
                    };
                    header.parent = parent;
                    header.checksum_body = u128::from(iggy_common::calculate_checksum(&body));
                },
            ));
            parent = prepare.header().checksum;
            let committed = apply_committed_prepare(&stm, &table, true, |_| {}, prepare.clone());
            assert_eq!(result_code(committed.reply.body()).unwrap_or(0), 0);
            live_log
                .append(prepare.header(), committed.changes)
                .expect("live ops append in order");
            journal.append(prepare).await.unwrap();
        }
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<UserStm>(
        directory.path(),
        SOLO,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |stm| stm.users().ensure_root_user("root", "hash"),
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();

    let live = live_log.snapshot();
    assert_eq!(recovered.change_log.snapshot(), live);
    let kinds: Vec<_> = live
        .activity
        .entries
        .iter()
        .map(|entry| (entry.op, entry.kind))
        .collect();
    assert_eq!(
        kinds,
        [
            (1, WireMetadataChangeKind::SessionRegistered.as_u8()),
            (6, WireMetadataChangeKind::SessionRegistered.as_u8()),
            (7, WireMetadataChangeKind::SessionRegistered.as_u8()),
            (8, WireMetadataChangeKind::ConsumerGroupMemberJoined.as_u8()),
            (9, WireMetadataChangeKind::ConsumerGroupMemberJoined.as_u8()),
            (10, WireMetadataChangeKind::SessionClosed.as_u8()),
            (10, WireMetadataChangeKind::ConsumerGroupMemberLeft.as_u8()),
            (11, WireMetadataChangeKind::SessionClosed.as_u8()),
            (11, WireMetadataChangeKind::ConsumerGroupMemberLeft.as_u8()),
        ],
        "the replayed history must hold every session and membership change"
    );
}

#[compio::test]
async fn snapshot_persist_load_roundtrip() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("snapshot.bin");

    let snapshot = protected_snapshot(99);
    snapshot.persist(&path).await.unwrap();

    let (loaded, checksum) = IggySnapshot::load(&path).unwrap();
    assert_eq!(loaded.sequence_number(), 99);
    assert_eq!(
        checksum,
        checkpoint_checksum(&snapshot.encode().unwrap()),
        "load must report the checksum of the payload bytes on disk, which is what \
         the superblock pairing recorded"
    );

    // The trailer makes the file self-verifying, so a torn or bit-rotted snapshot is
    // caught even when the superblock's pairing cannot judge it (a crash inside a
    // checkpoint leaves the pairing behind the snapshot on disk).
    let mut bytes = std::fs::read(&path).unwrap();
    bytes[0] ^= 0xFF;
    std::fs::write(&path, &bytes).unwrap();
    assert!(matches!(
        IggySnapshot::load(&path),
        Err(SnapshotError::ChecksumMismatch { .. })
    ));
}

#[compio::test]
async fn snapshot_refuses_absent_truncated_and_damaged_integrity_framing() {
    let dir = tempdir().unwrap();
    let path = dir.path().join("snapshot.bin");
    let snapshot = protected_snapshot(99);
    let payload = snapshot.encode().unwrap();
    snapshot.persist(&path).await.unwrap();
    let sealed = std::fs::read(&path).unwrap();
    assert_eq!(
        IggySnapshot::decode(&payload).unwrap().sequence_number(),
        99
    );
    for trailer_len in 0..sealed.len() - payload.len() {
        std::fs::write(&path, &sealed[..payload.len() + trailer_len]).unwrap();
        assert!(
            IggySnapshot::load(&path).is_err(),
            "accepted {trailer_len} trailer bytes"
        );
    }
    let mut damaged = sealed.clone();
    damaged[payload.len()] ^= u8::MAX;
    std::fs::write(&path, damaged).unwrap();
    assert!(matches!(
        IggySnapshot::load(&path),
        Err(SnapshotError::InvalidTrailer)
    ));
    std::fs::write(&path, sealed).unwrap();
    assert_eq!(IggySnapshot::load(&path).unwrap().0.sequence_number(), 99);
}

#[compio::test]
async fn recover_refuses_boot_on_undecodable_superblock() {
    // A checksum-clean record whose payload is not a valid VsrState: here a short
    // payload, in the field a layout change that skipped a version bump or
    // corruption inside the checksummed region. Refuse boot rather than infer a
    // stale view from the WAL.
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    {
        let sb = PingPongSuperblock::open(&metadata_dir).await.unwrap();
        sb.write(b"short").await.unwrap();
    }

    // `matches!` rather than `unwrap_err`: the Ok type `RecoveredMetadata` holds
    // non-Debug handles.
    let result = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(RecoveryError::SuperblockUndecodable { .. })
    ));
}

#[compio::test]
async fn recover_refuses_boot_on_corrupt_superblock() {
    // Bytes on disk but no copy verifies: a superblock was written and is now
    // torn, NOT a fresh deployment. Refuse boot rather than degrade to WAL-view
    // inference.
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    {
        let sb = PingPongSuperblock::open(&metadata_dir).await.unwrap();
        sb.write(b"durable").await.unwrap();
    }
    let path = metadata_dir.join(journal::superblock::SLOT_FILE_NAMES[0]);
    let mut bytes = std::fs::read(&path).unwrap();
    let last = bytes.len() - 1;
    bytes[last] ^= 0xFF; // break the trailing checksum
    std::fs::write(&path, &bytes).unwrap();

    let result = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await;
    assert!(matches!(
        result,
        Err(RecoveryError::SuperblockUnreadable { version: None, .. })
    ));
}

#[compio::test]
async fn recover_treats_absent_superblock_with_wal_as_fresh() {
    // A node that took writes but never checkpointed or changed view has a
    // non-empty WAL and NO superblock. It must recover as fresh, NOT refuse boot,
    // which would brick a healthy node. The persist-before-send gate makes this
    // safe: it never externalized a view it cannot re-derive by re-probing.
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    {
        let journal = PrepareJournal::open(&metadata_dir.join("journal.wal"), 0)
            .await
            .unwrap();
        journal.append(make_prepare(1, 32)).await.unwrap();
        journal.storage_ref().fsync().await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert!(recovered.recovered_state.is_none());
}

#[compio::test]
async fn recover_refuses_boot_on_foreign_superblock_identity() {
    // The superblock is the only on-disk identity in the metadata directory, and
    // the wire handshake cannot substitute: both peers derive `cluster` from the
    // configured cluster name, so it never sees a foreign DISK. Each field is
    // checked on its own, since a copied directory, a replica index swap, and a
    // cluster resized without reconfiguration are distinct operator mistakes.
    let cases = [
        (
            VsrState {
                cluster: 99,
                ..vsr_state_with_checkpoint(0, 0)
            },
            IdentityField::Cluster,
        ),
        (
            VsrState {
                replica_id: 2,
                ..vsr_state_with_checkpoint(0, 0)
            },
            IdentityField::ReplicaId,
        ),
        (
            VsrState {
                replica_count: 5,
                ..vsr_state_with_checkpoint(0, 0)
            },
            IdentityField::ReplicaCount,
        ),
    ];

    for (state, expected_field) in cases {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        {
            let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
            superblock.write(&state.to_bytes()).await.unwrap();
        }

        let result = recover::<TestStm>(
            dir.path(),
            CLUSTERED,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await;
        match result {
            Err(RecoveryError::SuperblockIdentityMismatch { field, .. }) => {
                assert_eq!(field, expected_field);
            }
            Err(other) => panic!("expected an identity mismatch, got {other}"),
            Ok(_) => panic!("expected {expected_field} mismatch to refuse boot"),
        }
    }
}

#[compio::test]
async fn given_a_recorded_configuration_the_roster_does_not_derive_when_recovering_should_refuse_boot()
 {
    let configured = |group: u64, nodes: &[u8]| {
        let incarnations: Vec<_> = nodes
            .iter()
            .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
            .collect();
        VsrState {
            configuration: Some(Box::new(RecordedConfiguration {
                group,
                partition_incarnation: 0,
                configuration: GroupConfiguration::new(
                    ConfigurationEpoch::from(1),
                    ReplicaSet::new(nodes).expect("members"),
                    &incarnations,
                )
                .expect("configuration"),
            })),
            ..vsr_state_with_checkpoint(0, 0)
        }
    };
    // Without a bootstrap record a dynamic configuration leaves nothing to
    // vote in, whatever the roster says.
    let cases = [
        (configured(METADATA_GROUP, &[0, 1, 2]), None),
        (configured(METADATA_GROUP, &[2, 0, 1]), None),
        (
            configured(7, &[0, 1, 2]),
            Some(IdentityField::ConfigurationGroup),
        ),
    ];

    for (state, expected_field) in cases {
        let dir = tempdir().unwrap();
        let metadata_dir = dir.path().join("metadata");
        std::fs::create_dir_all(&metadata_dir).unwrap();
        {
            let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
            superblock.write(&state.to_bytes()).await.unwrap();
        }

        let result = recover::<TestStm>(
            dir.path(),
            CLUSTERED,
            journal::prepare_journal::DEFAULT_SLOT_COUNT,
            CLIENTS_TABLE_MAX,
            |_| {},
            ChangeLogCapacities::default(),
        )
        .await;
        match (result, expected_field) {
            (Err(RecoveryError::SuperblockIdentityMismatch { field, .. }), Some(expected)) => {
                assert_eq!(field, expected);
            }
            (Err(RecoveryError::MetadataRepairPending { recorded_epoch, .. }), None) => {
                assert_eq!(recorded_epoch, 1);
            }
            (Err(other), _) => panic!("unexpected refusal {other}"),
            (Ok(_), _) => panic!("expected {expected_field:?} to refuse boot"),
        }
    }
}

#[compio::test]
async fn recover_refuses_a_snapshot_from_another_format_version() {
    // A snapshot shape is only as trustworthy as the version stamped on it, so a
    // foreign one refuses boot rather than restoring whatever msgpack happens to
    // make of the bytes. Everything else about the directory is healthy: the
    // superblock pairs with the file on disk, so the refusal can only be the
    // version.
    const CHECKPOINT_OP: u64 = 42;
    let mut snapshot = protected_snapshot(CHECKPOINT_OP);
    snapshot.snapshot_mut().version = ACTIVATED_SNAPSHOT_FORMAT_VERSION + 1;
    let foreign = snapshot.encode().unwrap();

    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let state = vsr_state_with_checkpoint(CHECKPOINT_OP, checkpoint_checksum(&foreign));
    IggySnapshot::write_durably(&metadata_dir.join("snapshot.bin"), foreign)
        .await
        .unwrap();
    {
        let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
        superblock.write(&state.to_bytes()).await.unwrap();
    }

    match recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    {
        Err(RecoveryError::Snapshot(SnapshotError::UnsupportedFormatVersion {
            found,
            expected,
        })) => {
            assert_eq!(found, ACTIVATED_SNAPSHOT_FORMAT_VERSION + 1);
            assert_eq!(expected, ACTIVATED_SNAPSHOT_FORMAT_VERSION);
        }
        Err(other) => panic!("expected a format-version refusal, got {other}"),
        Ok(_) => panic!("expected a foreign format version to refuse boot"),
    }
}

#[compio::test]
async fn recover_pairs_the_checkpoint_against_the_bytes_on_disk() {
    // The pairing checksum is taken over the file's bytes, never over a re-encode
    // of the decoded snapshot. Re-encoding would tie recovery to
    // decode-then-encode staying byte-identical across every serde and rmp
    // release, and a divergence there would refuse boot on every checkpointed node
    // with its WAL prefix already drained.
    //
    // Canonical bytes cannot show that: they re-encode byte-identically (pinned by
    // `populated_snapshot_reencode_and_checksum_are_stable`), so both candidate
    // checksums agree and the assertion holds either way. This file is instead
    // noncanonical but decodable, carrying the version in a `u32` marker that
    // `read_int` accepts and a re-encode collapses back to a fixint, so hashing a
    // re-encode gives a different checksum and the test can fail.
    const CHECKPOINT_OP: u64 = 42;
    let canonical = protected_snapshot(CHECKPOINT_OP).encode().unwrap();
    let on_disk = with_wide_version_marker(&canonical);

    // Both halves of "noncanonical but decodable", so this cannot pass vacuously.
    assert_ne!(
        on_disk, canonical,
        "the file must not be byte-identical to the canonical encoding"
    );
    let round_tripped = MetadataSnapshot::decode(&on_disk)
        .expect("a wide version marker must still decode")
        .encode()
        .unwrap();
    assert_ne!(
        checkpoint_checksum(&on_disk),
        checkpoint_checksum(&round_tripped),
        "the two candidate checksums must differ, or this proves nothing"
    );

    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let checksum = checkpoint_checksum(&on_disk);
    IggySnapshot::write_durably(&metadata_dir.join("snapshot.bin"), on_disk)
        .await
        .unwrap();
    let state = vsr_state_with_checkpoint(CHECKPOINT_OP, checksum);
    {
        let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
        superblock.write(&state.to_bytes()).await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.snapshot_checkpoint.0, CHECKPOINT_OP);
    assert_eq!(
        recovered.snapshot_checkpoint.1, checksum,
        "the verified pairing must be the checksum of the bytes on disk"
    );
}

/// Re-encode a snapshot's leading `version` as an explicit msgpack `u32` marker
/// instead of the canonical fixint: same value, five bytes instead of one.
///
/// `rmp` reads it back through the same `read_int` the peek uses, and a re-encode
/// canonicalizes it away, which is what makes it a probe for "did recovery hash
/// the file or its own re-encode".
fn with_wide_version_marker(canonical: &[u8]) -> Vec<u8> {
    let mut cursor = canonical;
    rmp::decode::read_array_len(&mut cursor).expect("a snapshot encodes as an array");
    let array_header = canonical.len() - cursor.len();
    let version: u32 = rmp::decode::read_int(&mut cursor).expect("version is the first element");
    let version_len = canonical.len() - cursor.len() - array_header;

    let mut wide = Vec::with_capacity(canonical.len() + 4);
    wide.extend_from_slice(&canonical[..array_header]);
    rmp::encode::write_u32(&mut wide, version).expect("writing to a Vec cannot fail");
    wide.extend_from_slice(&canonical[array_header + version_len..]);
    wide
}

#[compio::test]
async fn recover_accepts_matching_superblock_identity() {
    // The fence must not brick the healthy case it guards: the replica's own
    // record boots, so the mismatch arm above is proving identity and not just
    // that any record refuses.
    let dir = tempdir().unwrap();
    let metadata_dir = dir.path().join("metadata");
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let state = vsr_state_with_checkpoint(0, 0);
    {
        let superblock = PingPongSuperblock::open(&metadata_dir).await.unwrap();
        superblock.write(&state.to_bytes()).await.unwrap();
    }

    let recovered = recover::<TestStm>(
        dir.path(),
        CLUSTERED,
        journal::prepare_journal::DEFAULT_SLOT_COUNT,
        CLIENTS_TABLE_MAX,
        |_| {},
        ChangeLogCapacities::default(),
    )
    .await
    .unwrap();
    assert_eq!(recovered.recovered_state, Some(state));
}
