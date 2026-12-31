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

use super::transfers::transfer_with_tail;
use super::*;

#[test]
fn given_cancelled_snapshot_writer_when_replaced_should_keep_the_new_snapshot() {
    let runtime = server_common::executor::create_shard_executor().unwrap();
    runtime.block_on(async {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snapshot.bin");
        let first = IggySnapshot::create(&TestMux::default(), 1, 1).unwrap();
        let mut cancelled = Box::pin(first.persist(&path));
        assert!(futures::poll!(&mut cancelled).is_pending());
        drop(cancelled);

        let replacement = IggySnapshot::create(&TestMux::default(), 2, 2).unwrap();
        replacement.persist(&path).await.unwrap();
        let (loaded, checksum) = IggySnapshot::load(&path).unwrap();
        assert_eq!(loaded.sequence_number(), 2);
        assert_eq!(
            checksum,
            checkpoint_checksum(&replacement.encode().unwrap())
        );
        assert!(!path.with_extension("bin.tmp").exists());
    });
}

#[compio::test]
async fn given_cached_offer_when_installing_snapshot_should_invalidate_without_rereading() {
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
    let mut metadata = metadata_plane();
    metadata.coordinator = Some(SnapshotCoordinator::new(
        directory.path().to_path_buf(),
        MetadataCapture::create,
    ));
    let path = metadata.coordinator.as_ref().unwrap().snapshot_path();
    IggySnapshot::create(&TestMux::default(), 0, 1)
        .unwrap()
        .persist(&path)
        .await
        .unwrap();
    seed_checkpoint_ref_from_disk(&metadata);
    let checkpoint = metadata.checkpoint_lock.acquire().await;
    assert!(
        matches!(
            metadata.state_transfer_offer().await,
            Err(StateTransferUnavailable::SnapshotReplaced)
        ),
        "a running checkpoint must refuse an offer of the file it replaces"
    );
    drop(checkpoint);
    let first = metadata.state_transfer_offer().await.unwrap();
    std::fs::remove_file(&path).unwrap();
    let cached = metadata.state_transfer_offer().await.unwrap();
    assert!(
        Rc::ptr_eq(&first, &cached),
        "a cache hit must need no disk read"
    );

    let mut snapshot = IggySnapshot::create(&TestMux::default(), 1, 2).unwrap();
    snapshot.snapshot_mut().client_table = Some(metadata.client_table.borrow().to_snapshot());
    let incoming = snapshot.encode().unwrap();
    metadata
        .install_state_transfer(
            &incoming,
            Vec::new(),
            ClientTable::new(CLIENTS_TABLE_MAX),
            1,
            1,
            0,
        )
        .await
        .unwrap();
    let replaced = metadata.state_transfer_offer().await.unwrap();
    assert_eq!(replaced.snapshot_seq, 1);
    assert!(!Rc::ptr_eq(&first, &replaced));

    metadata.clear_state_transfer_offer_cache();
    let mut damaged = std::fs::read(&path).unwrap();
    damaged[0] ^= 1;
    std::fs::write(&path, damaged).unwrap();
    assert!(matches!(
        metadata.state_transfer_offer().await,
        Err(StateTransferUnavailable::SnapshotUnreadable(_))
    ));
}

#[compio::test]
async fn given_a_snapshot_replacement_when_offering_should_never_serve_the_replaced_file_after_it()
{
    const OLD_SEQ: u64 = 1;
    const NEW_SEQ: u64 = 2;
    const NEWER_SEQ: u64 = 3;
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
    let mut metadata = metadata_plane();
    metadata.coordinator = Some(SnapshotCoordinator::new(
        directory.path().to_path_buf(),
        MetadataCapture::create,
    ));
    let path = metadata.coordinator.as_ref().unwrap().snapshot_path();
    IggySnapshot::create(&TestMux::default(), OLD_SEQ, 1)
        .unwrap()
        .persist(&path)
        .await
        .unwrap();
    seed_checkpoint_ref_from_disk(&metadata);
    let transferred = |seq| {
        let mut snapshot = IggySnapshot::create(&TestMux::default(), seq, seq).unwrap();
        snapshot.snapshot_mut().client_table = Some(metadata.client_table.borrow().to_snapshot());
        snapshot.encode().unwrap()
    };
    let table = || ClientTable::new(CLIENTS_TABLE_MAX);

    // An offer cached before the install is refused while the install writes
    // and dropped at its rename.
    let before = metadata.state_transfer_offer().await.unwrap();
    assert_eq!(before.snapshot_seq, OLD_SEQ);
    let new_bytes = transferred(NEW_SEQ);
    let held = SNAPSHOT_IO.lock().await;
    let mut installing = Box::pin(metadata.install_state_transfer(
        &new_bytes,
        Vec::new(),
        table(),
        NEW_SEQ,
        NEW_SEQ,
        0,
    ));
    assert!(futures::poll!(&mut installing).is_pending());
    assert!(matches!(
        metadata.state_transfer_offer().await,
        Err(StateTransferUnavailable::SnapshotReplaced)
    ));
    drop(held);
    installing.await.unwrap();
    assert_eq!(
        metadata.state_transfer_offer().await.unwrap().snapshot_seq,
        NEW_SEQ,
        "the cache must not outlive the file it was read from"
    );

    // A read that spans a rename is refused and leaves the cache empty.
    metadata.clear_state_transfer_offer_cache();
    let newer_bytes = transferred(NEWER_SEQ);
    let mut offer = Box::pin(metadata.state_transfer_offer());
    assert!(
        futures::poll!(&mut offer).is_pending(),
        "the read must suspend"
    );
    metadata
        .install_state_transfer(&newer_bytes, Vec::new(), table(), NEWER_SEQ, NEWER_SEQ, 0)
        .await
        .unwrap();
    assert!(matches!(
        offer.await,
        Err(StateTransferUnavailable::SnapshotReplaced)
    ));
    assert!(
        metadata.transfer_offer_cache.borrow().is_none(),
        "a refused offer must not reach the cache"
    );
    assert_eq!(
        metadata.state_transfer_offer().await.unwrap().snapshot_seq,
        NEWER_SEQ
    );
}

/// A caught-up single-node primary that checkpoints under `directory`, with a
/// persisted snapshot of `snapshot_seq` when one is given.
async fn offering_primary(
    directory: &Path,
    snapshot_seq: Option<u64>,
) -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    std::fs::create_dir_all(directory.join(crate::impls::METADATA_DIR)).unwrap();
    let mut metadata = metadata_plane();
    metadata.coordinator = Some(SnapshotCoordinator::new(
        directory.to_path_buf(),
        MetadataCapture::create,
    ));
    if let Some(snapshot_seq) = snapshot_seq {
        let path = metadata.coordinator.as_ref().unwrap().snapshot_path();
        IggySnapshot::create(&TestMux::default(), snapshot_seq, 1)
            .unwrap()
            .persist(&path)
            .await
            .unwrap();
        // A boot pairs the coordinator with the root it loaded, and only the
        // paired root is offered.
        let (snapshot, checksum) = IggySnapshot::load(&path).unwrap();
        metadata.seed_checkpoint_ref(&snapshot, checksum);
    }
    metadata
}

#[compio::test]
async fn given_a_persisted_snapshot_when_offering_should_advertise_every_byte_it_serves() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = offering_primary(directory.path(), Some(1)).await;

    let offer = metadata.state_transfer_offer().await.unwrap();

    assert_eq!(offer.len(), 2, "the snapshot and the client table");
    assert!(!offer.is_empty());
    let served: usize = (0..2)
        .map(|index| offer.payload(index).unwrap().len())
        .sum();
    assert_eq!(offer.total_len(), served as u64);
    let empty = StateTransferOffer {
        commit_op: 0,
        snapshot_seq: 0,
        artifacts: Vec::new(),
    };
    assert!(empty.is_empty());
    assert_eq!(empty.total_len(), 0);
}

/// The WAL still holds the whole history then, so the requester repairs
/// from it instead of treating the snapshot as damaged.
#[compio::test]
async fn given_no_persisted_snapshot_when_offering_should_refuse_as_no_snapshot() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = offering_primary(directory.path(), None).await;

    assert!(matches!(
        metadata.state_transfer_offer().await,
        Err(StateTransferUnavailable::NoSnapshot)
    ));
}

#[cfg(feature = "simulator")]
#[compio::test]
async fn given_refused_offers_when_a_snapshot_is_persisted_should_refuse_as_replaced() {
    let directory = tempfile::tempdir().unwrap();
    let metadata = offering_primary(directory.path(), Some(1)).await;

    metadata.refuse_state_transfer_offers();

    assert!(matches!(
        metadata.state_transfer_offer().await,
        Err(StateTransferUnavailable::SnapshotReplaced)
    ));
}

/// A requester installs the snapshot of the offer it holds and repairs from
/// the op after it, so a later offer must not hide that the older one is
/// still held.
#[compio::test]
async fn given_a_held_offer_when_a_later_offer_is_dropped_should_still_need_the_wal_above_it() {
    const SNAPSHOT_SEQ: u64 = 1;
    let directory = tempfile::tempdir().unwrap();
    let metadata = offering_primary(directory.path(), Some(SNAPSHOT_SEQ)).await;

    let held = metadata.state_transfer_offer().await.unwrap();
    metadata.clear_state_transfer_offer_cache();
    drop(metadata.state_transfer_offer().await.unwrap());
    metadata.clear_state_transfer_offer_cache();

    assert!(metadata.offer_needs_wal_above(SNAPSHOT_SEQ));
    drop(held);
    assert!(!metadata.offer_needs_wal_above(SNAPSHOT_SEQ));
}

#[compio::test]
async fn given_a_persisted_snapshot_when_peeking_its_sequence_number_should_return_it() {
    const SEQUENCE_NUMBER: u64 = 42;
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("snapshot.bin");
    IggySnapshot::create(&TestMux::default(), SEQUENCE_NUMBER, 1)
        .unwrap()
        .persist(&path)
        .await
        .unwrap();

    assert_eq!(
        IggySnapshot::load_sequence_number(&path).unwrap(),
        SEQUENCE_NUMBER
    );
}

#[test]
fn given_input_around_the_trailer_length_when_splitting_should_refuse_only_a_shorter_one() {
    let empty_payload_checksum = checkpoint_checksum(&[]);
    let sealed = snapshot_trailer(empty_payload_checksum);

    let (payload, checksum) = split_trailer(&sealed).unwrap();
    assert_eq!(payload, &[] as &[u8]);
    assert_eq!(checksum, empty_payload_checksum);
    assert!(matches!(
        split_trailer(&sealed[1..]),
        Err(SnapshotError::Truncated { size }) if size == SNAPSHOT_TRAILER_LEN as u64 - 1
    ));
}

/// A commit point below the snapshot puts the table frontier below the
/// snapshot or above the commit point, so no row breaks that order alone.
#[test]
fn given_manifest_frontiers_when_verifying_should_refuse_each_incoherent_order() {
    for (snapshot_seq, commit_op, table_frontier, coherent) in [
        (2, 5, 3, true),
        (5, 5, 5, true),
        (5, 5, 4, false),
        (5, 5, 6, false),
    ] {
        assert_eq!(
            verify_state_transfer_manifest(snapshot_seq, commit_op, table_frontier).is_ok(),
            coherent,
            "snapshot {snapshot_seq}, commit {commit_op}, table {table_frontier}"
        );
    }
}

#[test]
fn given_each_refusal_when_displayed_should_name_a_distinct_cause() {
    let submit = [
        MetadataSubmitError::NotPrimary,
        MetadataSubmitError::NotCaughtUp,
        MetadataSubmitError::PipelineFull,
        MetadataSubmitError::InProgress,
        MetadataSubmitError::Canceled,
        MetadataSubmitError::PrimaryUnreachable,
        MetadataSubmitError::ForwardTimedOut,
        MetadataSubmitError::ClientIdOwnedByAnotherUser,
        MetadataSubmitError::Unauthenticated,
        MetadataSubmitError::RequestTooOld,
        MetadataSubmitError::OperationMismatch,
    ]
    .map(|error| error.to_string());
    let transfer = [
        StateTransferUnavailable::NotCaughtUpPrimary,
        StateTransferUnavailable::NoCoordinator,
        StateTransferUnavailable::NoSnapshot,
        StateTransferUnavailable::SnapshotReplaced,
        StateTransferUnavailable::SnapshotUnreadable(SnapshotError::InvalidTrailer),
    ]
    .map(|error| error.to_string());

    for messages in [&submit[..], &transfer[..]] {
        assert!(messages.iter().all(|message| !message.is_empty()));
        assert_eq!(
            messages.iter().collect::<BTreeSet<_>>().len(),
            messages.len(),
            "{messages:?}"
        );
    }
    assert!(transfer[4].contains(&SnapshotError::InvalidTrailer.to_string()));
}

#[test]
fn given_an_unreadable_snapshot_refusal_when_asking_its_source_should_return_the_snapshot_error() {
    let unreadable = StateTransferUnavailable::SnapshotUnreadable(SnapshotError::InvalidTrailer);

    let source = std::error::Error::source(&unreadable).expect("the refusal names its cause");
    assert_eq!(
        source.to_string(),
        SnapshotError::InvalidTrailer.to_string()
    );
    assert!(std::error::Error::source(&StateTransferUnavailable::NoSnapshot).is_none());
}

#[test]
fn given_a_recovered_checkpoint_when_seeding_should_pair_it_and_count_commits_from_it() {
    const CHECKPOINT_OP: u64 = 9;
    const CHECKPOINT_CHECKSUM: u128 = 0xfeed;
    let directory = tempfile::tempdir().unwrap();
    let mut metadata = metadata_plane();
    metadata.coordinator = Some(SnapshotCoordinator::new(
        directory.path().to_path_buf(),
        MetadataCapture::create,
    ));

    metadata.seed_checkpoint_ref(&IggySnapshot::new(CHECKPOINT_OP), CHECKPOINT_CHECKSUM);

    let coordinator = metadata.coordinator.as_ref().unwrap();
    assert_eq!(
        coordinator.last_checkpoint(),
        (CHECKPOINT_OP, CHECKPOINT_CHECKSUM)
    );
    assert_eq!(coordinator.superblock_checkpoint_op.get(), CHECKPOINT_OP);
}

#[test]
fn given_a_live_session_when_installing_a_recovered_table_should_keep_the_live_table() {
    const LIVE_CLIENT: u128 = 1;
    const RECOVERED_CLIENT: u128 = 2;
    const SESSION: u64 = 1;
    let table_holding = |client: u128| {
        let mut table = ClientTable::new(CLIENTS_TABLE_MAX);
        table
            .commit_register(client, 1, [0x5a; 32], register_reply(client, SESSION))
            .unwrap();
        table
    };
    let empty = metadata_plane();
    assert!(empty.install_client_table(table_holding(RECOVERED_CLIENT)));
    assert_eq!(
        empty.client_table.borrow().get_epoch(RECOVERED_CLIENT),
        Some(SESSION)
    );

    let live = metadata_plane();
    *live.client_table.borrow_mut() = table_holding(LIVE_CLIENT);

    assert!(!live.install_client_table(table_holding(RECOVERED_CLIENT)));
    let table = live.client_table.borrow();
    assert_eq!(table.get_epoch(LIVE_CLIENT), Some(SESSION));
    assert_eq!(table.get_epoch(RECOVERED_CLIENT), None);
}

const CAPACITY_WARNING: &str =
    "metadata retry capacity is fixed by committed state; ignoring local configuration";
const CONFIGURED_CAPACITY: usize = 4;
const OTHER_CAPACITY: usize = 6;

/// `(capacity, committed)` of a client table that replaces one sized by
/// [`CONFIGURED_CAPACITY`], and whether the operator is told that the
/// configuration is ignored. Only a committed capacity binds the node.
const CAPACITY_CASES: [(usize, bool, bool); 3] = [
    (OTHER_CAPACITY, true, true),
    (CONFIGURED_CAPACITY, true, false),
    (OTHER_CAPACITY, false, false),
];

fn client_table_of(capacity: usize, committed: bool) -> ClientTable {
    let mut table = ClientTable::new(capacity);
    if committed {
        table.commit_capacity(capacity).unwrap();
    }
    table
}

/// The capacity warnings among `events`, and the one expected when a table
/// that committed `committed_capacity` replaces the configured one.
fn capacity_warnings(
    events: Vec<LoggedEvent>,
    committed_capacity: Option<usize>,
) -> (Vec<LoggedEvent>, Vec<LoggedEvent>) {
    let logged = events
        .into_iter()
        .filter(|event| event.field("message") == Some(CAPACITY_WARNING))
        .collect();
    let expected = committed_capacity
        .map(|capacity| LoggedEvent {
            target: "metadata::impls::metadata",
            level: tracing::Level::WARN,
            fields: vec![
                ("committed_capacity", capacity.to_string()),
                ("configured_capacity", CONFIGURED_CAPACITY.to_string()),
                ("message", CAPACITY_WARNING.to_owned()),
            ],
        })
        .into_iter()
        .collect();
    (logged, expected)
}

#[test]
fn given_a_recovered_table_when_its_committed_capacity_differs_from_the_configured_one_should_warn()
{
    for (capacity, committed, warned) in CAPACITY_CASES {
        let metadata = metadata_plane();
        metadata.set_clients_table_max(CONFIGURED_CAPACITY);
        let mut installed = false;

        let events = logged_events(|| {
            installed = metadata.install_client_table(client_table_of(capacity, committed));
        });

        assert!(installed);
        assert_eq!(metadata.client_table.borrow().capacity(), capacity);
        let (logged, expected) = capacity_warnings(events, warned.then_some(capacity));
        assert_eq!(
            logged, expected,
            "capacity {capacity}, committed {committed}"
        );
    }
}

#[compio::test]
async fn given_a_transferred_table_when_its_committed_capacity_differs_from_the_configured_one_should_warn()
 {
    const SNAPSHOT_OP: u64 = 1;
    for (capacity, committed, warned) in CAPACITY_CASES {
        let metadata = metadata_plane();
        metadata.set_clients_table_max(CONFIGURED_CAPACITY);
        let mut snapshot = IggySnapshot::create(&TestMux::default(), SNAPSHOT_OP, 1).unwrap();
        snapshot.snapshot_mut().client_table =
            Some(ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot());

        let (installed, events) = logged_events_while(metadata.install_state_transfer(
            &snapshot.encode().unwrap(),
            Vec::new(),
            client_table_of(capacity, committed),
            SNAPSHOT_OP,
            SNAPSHOT_OP,
            0,
        ))
        .await;

        assert_eq!(installed.unwrap().installed_frontier, SNAPSHOT_OP);
        assert_eq!(metadata.client_table.borrow().capacity(), capacity);
        let (logged, expected) = capacity_warnings(events, warned.then_some(capacity));
        assert_eq!(
            logged, expected,
            "capacity {capacity}, committed {committed}"
        );
    }
}

#[test]
fn given_configured_limits_when_reading_them_back_should_return_the_configured_values() {
    const CLIENTS_MAX: usize = 5;
    const TOKENS_MAX: u32 = 3;
    let metadata = metadata_plane();

    metadata.set_clients_table_max(CLIENTS_MAX);
    metadata.set_max_tokens_per_user(TOKENS_MAX);

    assert_eq!(metadata.client_table_capacity(), CLIENTS_MAX);
    assert_eq!(metadata.max_tokens_per_user(), TOKENS_MAX);
}

#[test]
fn given_each_role_when_asking_for_primaryship_should_tell_caught_up_from_settled() {
    let primary = metadata_plane();
    assert!(primary.is_caught_up_primary());
    assert!(primary.is_settled_primary());

    primary.consensus.as_ref().unwrap().advance_commit_max(1);
    assert!(
        !primary.is_caught_up_primary(),
        "a committed op is still to apply"
    );
    assert!(primary.is_settled_primary());

    let backup = backup_plane();
    assert!(!backup.is_caught_up_primary());
    assert!(!backup.is_settled_primary());
}

#[test]
fn given_log_and_frontier_when_reading_changes_should_answer_only_a_coherent_image() {
    let metadata = metadata_plane();
    let latest = MetadataChangesQuery {
        start: MetadataChangeStart::Latest,
        ..MetadataChangesQuery::default()
    };
    let header = |op| PrepareHeader {
        op,
        checksum: 0x5eed,
        timestamp: op,
        ..PrepareHeader::default()
    };
    assert_eq!(
        metadata.metadata_changes(&latest).unwrap().status,
        WireMetadataChangeStatus::Behind,
        "no op 1 applied yet"
    );

    metadata
        .change_log()
        .append(
            &header(1),
            vec![AppliedChange {
                kind: WireMetadataChangeKind::UserCreated,
                actor_user_id: None,
                body: Bytes::new(),
            }],
        )
        .unwrap();
    assert_eq!(
        metadata.metadata_changes(&latest),
        Err(IggyError::TransientNotAccepted),
        "a log ahead of the frontier is not a coherent image"
    );
    metadata.advance_applied_frontier(1);
    let page = metadata.metadata_changes(&latest).unwrap();
    assert_eq!(page.status, WireMetadataChangeStatus::Ok);
    assert_eq!(page.head_op, 1);
    assert_eq!(page.next.map(|next| (next.op, next.ordinal)), Some((1, 0)));

    let current = MetadataChangesQuery {
        start: MetadataChangeStart::Current(None),
        groups: vec![MetadataChangeGroup::Streams],
        ..MetadataChangesQuery::default()
    };
    assert_eq!(
        metadata.metadata_changes(&current),
        Err(IggyError::InvalidCommand)
    );
    assert_eq!(
        metadata.metadata_current_state(&current).unwrap().status,
        WireMetadataChangeStatus::Ok
    );
    assert_eq!(
        peer_metadata().metadata_current_state(&current),
        Err(IggyError::InvalidConfiguration),
        "only the metadata shard holds the client table"
    );
}

#[compio::test]
async fn given_state_transfer_when_installing_should_replace_the_change_log_only_with_the_state_machines()
 {
    const TRANSFER_OP: u64 = 2;
    let metadata = metadata_plane();
    let local = |op, checksum| PrepareHeader {
        op,
        checksum,
        timestamp: op,
        ..PrepareHeader::default()
    };
    metadata
        .change_log()
        .append(&local(1, 0xaa), Vec::new())
        .unwrap();
    let before = metadata.change_log().snapshot();
    let transferred = |sequence_number, log_id| {
        let mut snapshot = IggySnapshot::create(&TestMux::default(), sequence_number, 1).unwrap();
        snapshot.snapshot_mut().client_table =
            Some(ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot());
        let log = MetadataChangeLog::new(ChangeLogCapacities::default());
        log.append(&local(1, log_id), Vec::new()).unwrap();
        log.append(
            &local(sequence_number, log_id),
            vec![AppliedChange {
                kind: WireMetadataChangeKind::StreamCreated,
                actor_user_id: None,
                body: Bytes::from_static(b"body"),
            }],
        )
        .unwrap();
        snapshot.snapshot_mut().change_log = log.snapshot();
        snapshot
    };

    let incoherent = transferred(TRANSFER_OP, 0xbb).encode().unwrap();
    assert!(matches!(
        metadata
            .install_state_transfer(
                &incoherent,
                Vec::new(),
                ClientTable::new(CLIENTS_TABLE_MAX),
                TRANSFER_OP,
                TRANSFER_OP - 1,
                0,
            )
            .await,
        Err(SnapshotError::IncoherentManifest { .. })
    ));
    assert_eq!(
        metadata.change_log().snapshot(),
        before,
        "a refused transfer leaves the log untouched"
    );

    let ahead = transferred(TRANSFER_OP, 0xbb);
    metadata
        .install_state_transfer(
            &ahead.encode().unwrap(),
            Vec::new(),
            ClientTable::new(CLIENTS_TABLE_MAX),
            TRANSFER_OP,
            TRANSFER_OP,
            0,
        )
        .await
        .unwrap();
    assert_eq!(
        metadata.change_log().snapshot(),
        ahead.snapshot().change_log,
        "the transfer replaces the log with the state machines"
    );

    let behind = transferred(TRANSFER_OP, 0xcc);
    metadata
        .install_state_transfer(
            &behind.encode().unwrap(),
            Vec::new(),
            ClientTable::new(CLIENTS_TABLE_MAX),
            TRANSFER_OP,
            TRANSFER_OP,
            0,
        )
        .await
        .unwrap();
    assert_eq!(
        metadata.change_log().snapshot(),
        ahead.snapshot().change_log,
        "a transfer at the applied frontier keeps the local state and log"
    );
}

/// The offer ships state at or below `commit_min`, which a recovered suffix
/// above `commit_max` cannot change, so the barrier waiting on that suffix must
/// not withhold it.
#[compio::test]
async fn given_a_primary_below_its_recovery_barrier_when_a_peer_asks_for_state_should_serve_its_checkpoint()
 {
    const SNAPSHOT_OP: u64 = 3;
    const COMMITTED: u64 = 5;
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
    let mut metadata = metadata_plane();
    metadata.coordinator = Some(SnapshotCoordinator::new(
        directory.path().to_path_buf(),
        MetadataCapture::create,
    ));
    let path = metadata.coordinator.as_ref().unwrap().snapshot_path();
    IggySnapshot::create(&TestMux::default(), SNAPSHOT_OP, 1)
        .unwrap()
        .persist(&path)
        .await
        .unwrap();
    seed_checkpoint_ref_from_disk(&metadata);
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.restore_commit_state(COMMITTED, COMMITTED);
    consensus.set_recovery_barrier(COMMITTED + 1);

    let offer = metadata
        .state_transfer_offer()
        .await
        .expect("a primary below its recovery barrier must still serve committed state");
    assert_eq!(offer.snapshot_seq, SNAPSHOT_OP);
    assert_eq!(
        offer.commit_op, COMMITTED,
        "the offer must stop at the applied commit point, below the barrier"
    );
}

#[compio::test]
async fn given_commits_during_snapshot_io_when_installing_should_preserve_the_newer_frontier() {
    const SNAPSHOT_OP: u64 = 1;
    const LOCAL_OP: u64 = 2;
    const TRANSFER_OP: u64 = 3;
    const CLIENT: u128 = 9;
    const USER: u32 = 7;
    const BIND_VERIFIER: [u8; 32] = [0x5a; 32];
    for table_frontier in [SNAPSHOT_OP, TRANSFER_OP] {
        let directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
        let mut metadata = metadata_plane();
        metadata.coordinator = Some(SnapshotCoordinator::new(
            directory.path().to_path_buf(),
            MetadataCapture::create,
        ));
        let mut table = ClientTable::new(CLIENTS_TABLE_MAX);
        table.commit_capacity(CLIENTS_TABLE_MAX).unwrap();
        let mut snapshot = IggySnapshot::create(&TestMux::default(), SNAPSHOT_OP, 1).unwrap();
        snapshot.snapshot_mut().client_table = Some(table.to_snapshot());
        let incoming = snapshot.encode().unwrap();
        let held = SNAPSHOT_IO.lock().await;
        let mut install = Box::pin(metadata.install_state_transfer(
            &incoming,
            Vec::new(),
            table,
            table_frontier,
            table_frontier,
            0,
        ));
        assert!(futures::poll!(&mut install).is_pending());
        let consensus = metadata.consensus.as_ref().unwrap();
        consensus.advance_commit_max(LOCAL_OP);
        consensus.set_commit_floor(LOCAL_OP);
        {
            let mut local_table = metadata.client_table.borrow_mut();
            local_table.commit_capacity(CLIENTS_TABLE_MAX).unwrap();
            local_table
                .commit_register(
                    CLIENT,
                    USER,
                    BIND_VERIFIER,
                    register_reply(CLIENT, LOCAL_OP),
                )
                .unwrap();
        }
        drop(held);
        let outcome = install.await.unwrap();
        assert_eq!(outcome.installed_frontier, LOCAL_OP);
        assert_eq!(consensus.commit_min(), LOCAL_OP);
        if table_frontier > LOCAL_OP {
            assert_eq!(metadata.client_table.borrow().get_epoch(CLIENT), None);
            let replay = metadata.replay_client_table.borrow();
            assert_eq!(
                replay.as_ref().unwrap().borrow().get_epoch(CLIENT),
                Some(LOCAL_OP),
                "tail replay must retain the session committed during snapshot I/O"
            );
        } else {
            assert_eq!(
                metadata.client_table.borrow().get_epoch(CLIENT),
                Some(LOCAL_OP)
            );
            assert!(metadata.replay_client_table.borrow().is_none());
        }
    }
}

/// Commits during snapshot I/O can reach the snapshot's op exactly. The
/// local state is then as new as the snapshot, so it keeps its change log,
/// which is node-local and can be deeper than the transferred one.
#[compio::test]
async fn given_commits_reaching_the_snapshot_during_io_when_installing_should_keep_the_local_change_log()
 {
    const SNAPSHOT_OP: u64 = 1;
    let directory = tempfile::tempdir().unwrap();
    let metadata = offering_primary(directory.path(), None).await;
    let (incoming, table) = transfer_with_tail(SNAPSHOT_OP, 0);
    let held = SNAPSHOT_IO.lock().await;
    let mut install = Box::pin(metadata.install_state_transfer(
        &incoming,
        Vec::new(),
        table,
        SNAPSHOT_OP,
        SNAPSHOT_OP,
        0,
    ));
    assert!(futures::poll!(&mut install).is_pending());
    metadata
        .change_log()
        .append(
            &PrepareHeader {
                op: SNAPSHOT_OP,
                checksum: 0xaa,
                timestamp: SNAPSHOT_OP,
                ..PrepareHeader::default()
            },
            Vec::new(),
        )
        .unwrap();
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.advance_commit_max(SNAPSHOT_OP);
    consensus.set_commit_floor(SNAPSHOT_OP);
    let local = metadata.change_log().snapshot();
    drop(held);

    assert_eq!(install.await.unwrap().installed_frontier, SNAPSHOT_OP);
    assert_eq!(metadata.change_log().snapshot(), local);
}

/// A transfer at the applied frontier changes no local state, so it must
/// not wait for a running checkpoint or replace the local snapshot file.
#[compio::test]
async fn given_a_transfer_at_the_applied_frontier_when_installing_should_neither_wait_nor_touch_the_checkpoint()
 {
    const SNAPSHOT_OP: u64 = 2;
    let directory = tempfile::tempdir().unwrap();
    let metadata = offering_primary(directory.path(), Some(SNAPSHOT_OP)).await;
    let consensus = metadata.consensus.as_ref().unwrap();
    consensus.advance_commit_max(SNAPSHOT_OP);
    consensus.set_commit_floor(SNAPSHOT_OP);
    let path = metadata.coordinator.as_ref().unwrap().snapshot_path();
    let local = std::fs::read(&path).unwrap();
    let (incoming, table) = transfer_with_tail(SNAPSHOT_OP, 0);
    assert_ne!(incoming, local);

    let installed = metadata
        .install_state_transfer(&incoming, Vec::new(), table, SNAPSHOT_OP, SNAPSHOT_OP, 0)
        .await
        .unwrap();
    assert_eq!(installed.installed_frontier, SNAPSHOT_OP);
    assert!(
        std::fs::read(&path).unwrap() == local,
        "the install replaced the local snapshot file"
    );

    let (incoming, table) = transfer_with_tail(SNAPSHOT_OP, 0);
    let _running_checkpoint = metadata.checkpoint_lock.acquire().await;
    let mut install = Box::pin(metadata.install_state_transfer(
        &incoming,
        Vec::new(),
        table,
        SNAPSHOT_OP,
        SNAPSHOT_OP,
        0,
    ));
    assert!(
        futures::poll!(&mut install).is_ready(),
        "the install waited for the checkpoint"
    );
}

/// Ops up to the transferred table's frontier replay against a table of
/// their own, so one exists only while that frontier is above the state
/// machine, whether the snapshot moved the state machine or not.
#[compio::test]
async fn given_a_table_frontier_when_installing_should_keep_a_replay_table_only_below_it() {
    const SNAPSHOT_OP: u64 = 2;
    for (applied, tail) in [(0, 0), (0, 1), (SNAPSHOT_OP, 0), (SNAPSHOT_OP, 1)] {
        let metadata = metadata_plane();
        let consensus = metadata.consensus.as_ref().unwrap();
        consensus.advance_commit_max(applied);
        consensus.set_commit_floor(applied);
        let (incoming, table) = transfer_with_tail(SNAPSHOT_OP, tail);
        let frontier = SNAPSHOT_OP + tail;

        metadata
            .install_state_transfer(&incoming, Vec::new(), table, frontier, frontier, 0)
            .await
            .unwrap();

        assert_eq!(
            metadata.replay_client_table.borrow().is_some(),
            tail > 0,
            "applied {applied}, tail {tail}"
        );
    }
}

#[compio::test]
async fn given_failed_snapshot_replacement_when_retrying_should_publish_valid_bytes() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("snapshot.bin");
    std::fs::create_dir(&path).unwrap();
    let snapshot = IggySnapshot::create(&TestMux::default(), 1, 1).unwrap();
    assert!(matches!(
        snapshot.persist(&path).await,
        Err(SnapshotError::Persist {
            stage: PersistStage::Rename,
            ..
        })
    ));
    std::fs::remove_dir(&path).unwrap();
    snapshot.persist(&path).await.unwrap();
    let (loaded, _) = IggySnapshot::load(&path).unwrap();
    assert_eq!(loaded.sequence_number(), 1);
}

#[test]
fn eviction_reason_splits_client_and_internal_ops() {
    // Client-allowed op with a bad body evicts InvalidRequestBody; an internal
    // / unknown op (here `CreateTopicWithAssignments`) evicts
    // InvalidRequestOperation.
    assert_eq!(
        eviction_reason_for_invalid(Operation::CreateStream),
        EvictionReason::InvalidRequestBody,
    );
    assert_eq!(
        eviction_reason_for_invalid(Operation::CreateTopicWithAssignments),
        EvictionReason::InvalidRequestOperation,
    );
}

#[test]
fn populated_snapshot_reencode_and_checksum_are_stable() {
    // Two replicas holding identical state must serialize it identically, which
    // holds only while every serialized collection keeps a deterministic order.
    // Fold a multi-slot client table (the envelope's own Vec) and assert the raw
    // re-encode survives the round-trip. The streams sub-tree's map-derived Vecs are
    // covered by
    // `crate::stm::stream::tests::snapshots::populated_streams_snapshot_reencode_is_byte_stable`.
    let mut snapshot = IggySnapshot::new(7);
    snapshot.snapshot.client_table = Some(two_session_client_table());

    let encoded = snapshot.encode().unwrap();
    let decoded = IggySnapshot::decode(&encoded).unwrap();
    assert_eq!(
        encoded,
        decoded.encode().unwrap(),
        "a populated snapshot must re-encode byte-identically after a decode; an \
         unordered collection in the serialized form would make two replicas with \
         identical state serialize differently"
    );
    assert_ne!(
        checkpoint_checksum(&encoded),
        checkpoint_checksum(&IggySnapshot::new(7).encode().unwrap()),
        "the checksum must track content, else it could not detect a torn snapshot"
    );
}

fn two_session_client_table() -> consensus::ClientTableSnapshot {
    consensus::ClientTableSnapshot {
        capacity: 4,
        slots: vec![
            (
                0,
                consensus::ClientEntrySnapshot {
                    bind_verifier: [0x5a; 32],
                    ended_op: None,
                    client_id: 1,
                    epoch: 10,
                    user_id: 1,
                    token_id: 0,
                    watermark: 3,
                    reply: vec![1, 2, 3],
                },
            ),
            (
                2,
                consensus::ClientEntrySnapshot {
                    bind_verifier: [0x5a; 32],
                    ended_op: None,
                    client_id: 2,
                    epoch: 20,
                    user_id: 2,
                    token_id: 9,
                    watermark: 0,
                    reply: vec![4, 5],
                },
            ),
        ],
    }
}

/// One user holding one token (more tokens encode in hash order), the
/// populated stream catalog, two sessions and change log records in both
/// rings.
fn populated_checkpoint_state() -> (TestMux, ClientTableSnapshot, ChangeLogSnapshot) {
    let mut users = UsersInner::new();
    let timestamp = IggyTimestamp::from(1);
    // The op of an apply is the access revision of its user and the id of
    // its token, and a checkpoint refuses either at zero.
    users.apply_context.metadata_op = 1;
    let created = StateHandler::apply(
        &CreateUserRequest {
            username: WireName::new("token-owner").unwrap(),
            password: "hash".to_owned(),
            status: UserStatus::Active.as_code(),
            permissions: None,
            options: WireOptions::empty(),
        },
        &mut users,
        timestamp,
    );
    assert_eq!(created.code, 0);
    let token = CreatePersonalAccessTokenRequest {
        user_id: 0,
        ..token_create(TOKEN_NAME)
    };
    users.apply_context.metadata_op = 3;
    assert_eq!(StateHandler::apply(&token, &mut users, timestamp).code, 0);
    let streams = Streams::from(crate::stm::stream::tests::populated_catalog());

    let change_log = MetadataChangeLog::new(ChangeLogCapacities::default());
    let header = |op| PrepareHeader {
        op,
        checksum: 0x5eed + u128::from(op),
        timestamp: op,
        ..PrepareHeader::default()
    };
    let change = |kind, body: &'static [u8]| AppliedChange {
        kind,
        actor_user_id: Some(0),
        body: Bytes::from_static(body),
    };
    change_log
        .append(
            &header(1),
            vec![change(WireMetadataChangeKind::UserCreated, b"user")],
        )
        .unwrap();
    change_log
        .append(
            &header(2),
            vec![
                change(WireMetadataChangeKind::StreamCreated, b"stream"),
                change(WireMetadataChangeKind::SessionRegistered, b"session"),
            ],
        )
        .unwrap();

    (
        TestMux::new((users.into(), (streams, ()))),
        two_session_client_table(),
        change_log.snapshot(),
    )
}

#[compio::test]
async fn given_empty_or_populated_state_when_persisting_a_checkpoint_should_write_the_encoded_snapshot()
 {
    // Above every op the fixtures record, which `IggySnapshot::load` validates.
    const SEQUENCE_NUMBER: u64 = 1_000;
    const CREATED_AT: u64 = 1_700_000_000_000_000;
    let empty = (
        TestMux::default(),
        ClientTable::new(CLIENTS_TABLE_MAX).to_snapshot(),
        ChangeLogSnapshot::default(),
    );
    for (mux, client_table, change_log) in [empty, populated_checkpoint_state()] {
        let directory = tempfile::tempdir().unwrap();
        std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
        let coordinator =
            SnapshotCoordinator::new(directory.path().to_path_buf(), MetadataCapture::create);
        let mut snapshot = IggySnapshot::create(&mux, SEQUENCE_NUMBER, CREATED_AT).unwrap();
        snapshot.snapshot.client_table = Some(client_table.clone());
        snapshot.snapshot.change_log = change_log.clone();
        let expected = snapshot.encode().unwrap();
        let streams = snapshot.snapshot.streams.as_ref().unwrap().items.len();
        let mut one_step_chunks =
            MetadataCapture::create(&mux, SEQUENCE_NUMBER, CREATED_AT, None).unwrap();
        one_step_chunks.client_table = Some(client_table.clone());
        one_step_chunks.change_log = change_log.clone();

        let capture = coordinator
            .capture(
                &mux,
                SEQUENCE_NUMBER,
                CREATED_AT,
                Some(client_table),
                change_log,
            )
            .unwrap();
        let (checksum, sizes) = Box::pin(coordinator.persist_capture(capture, false))
            .await
            .unwrap();

        let path = coordinator.snapshot_path();
        let (loaded, loaded_checksum) = IggySnapshot::load(&path).unwrap();
        assert_eq!(
            loaded.encode().unwrap(),
            expected,
            "the loaded checkpoint must be the encoded snapshot"
        );
        let listed = loaded.segments().to_vec();
        assert_eq!(
            listed.len(),
            usize::from(streams > 0),
            "the streams of the fixture fit one file, and no stream needs no file"
        );
        let expected_root = snapshot.snapshot.encode_root(&listed).unwrap();
        let file = std::fs::read(&path).unwrap();
        let (payload, trailer) = file.split_at(file.len() - SNAPSHOT_TRAILER_LEN);
        assert_eq!(
            payload, expected_root,
            "the streamed payload must be the encoded root"
        );
        assert_eq!(checksum, checkpoint_checksum(&expected_root));
        assert_eq!(trailer, snapshot_trailer(checksum));
        assert_eq!(coordinator.last_checkpoint(), (SEQUENCE_NUMBER, checksum));
        assert_eq!(*coordinator.checkpoint_segments.borrow(), listed);
        assert_eq!(loaded_checksum, checksum);
        assert_eq!(loaded.sequence_number(), SEQUENCE_NUMBER);
        assert!(!path.with_extension("bin.tmp").exists());
        let segment_files: Vec<Vec<u8>> = listed
            .iter()
            .map(|segment| std::fs::read(path.with_file_name(segment.file_name())).unwrap())
            .collect();
        assert_eq!(
            sizes,
            CheckpointSizes {
                changed_streams: streams,
                segment_bytes: segment_files.iter().map(|file| file.len() as u64).sum(),
                root_bytes: file.len() as u64,
                listed_segments: listed.len(),
            }
        );

        // One byte per chunk cuts after every step. Spawned as the server runs
        // it: a yield whose wake got lost would hang here.
        let chunked = directory.path().join("one-step-chunks");
        std::fs::create_dir(&chunked).unwrap();
        let chunked_root = chunked.join(crate::impls::SNAPSHOT_FILE_NAME);
        let chunked_segments: Vec<PathBuf> = listed
            .iter()
            .map(|segment| chunked.join(segment.file_name()))
            .collect();
        let changes = std::mem::take(&mut one_step_chunks.changes);
        one_step_chunks.list_segments(listed).unwrap();
        let chunked_checksum = compio::runtime::spawn({
            let chunked_root = chunked_root.clone();
            let chunked_segments = chunked_segments.clone();
            async move {
                let mut encoder = SegmentEncoder::new(changes, SEGMENT_BYTES_MAX);
                for path in &chunked_segments {
                    write_snapshot_file(path, &mut encoder, &SnapshotIo::Compio, 1).await?;
                }
                if encoder.has_file() {
                    return Err(SnapshotError::InvalidState("a segment file is left"));
                }
                write_snapshot_file(
                    &chunked_root,
                    one_step_chunks.into_encoder(),
                    &SnapshotIo::Compio,
                    1,
                )
                .await
                .map(|root| root.checksum)
            }
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(chunked_checksum, checksum);
        assert_eq!(
            std::fs::read(&chunked_root).unwrap(),
            file,
            "chunk boundaries must not change a byte"
        );
        for (chunked, file) in chunked_segments.iter().zip(&segment_files) {
            assert_eq!(
                &std::fs::read(chunked).unwrap(),
                file,
                "chunk boundaries must not change a byte of a segment file"
            );
        }
    }
}

/// Synchronous I/O never suspends, so every `Pending` of the write is a yield
/// after a chunk, and each must wake its own task first or no executor polls it
/// again.
#[cfg(feature = "simulator")]
#[test]
fn given_one_byte_chunks_when_writing_a_checkpoint_should_yield_after_every_step() {
    const SEQUENCE_NUMBER: u64 = 1_000;
    const CREATED_AT: u64 = 1_700_000_000_000_000;

    struct CountingWaker(std::sync::atomic::AtomicUsize);

    impl std::task::Wake for CountingWaker {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
    }

    /// The bytes of `payload`, and its chunks when a step that writes a
    /// byte ends its chunk.
    fn step_chunks(mut payload: impl SnapshotPayload) -> (Vec<u8>, usize) {
        let mut bytes = Vec::new();
        let mut chunks = 0;
        loop {
            let mut chunk = Vec::new();
            let more = payload.fill(&mut chunk, 1).unwrap();
            chunks += usize::from(!chunk.is_empty());
            bytes.extend(chunk);
            if !more {
                return (bytes, chunks);
            }
        }
    }

    /// Writes `payload` with one step a chunk. Returns the payload of the
    /// file and the yields of the write.
    fn written_in_steps(payload: impl SnapshotPayload) -> (Vec<u8>, usize) {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join(crate::impls::SNAPSHOT_FILE_NAME);
        let wake_count = Arc::new(CountingWaker(std::sync::atomic::AtomicUsize::new(0)));
        let waker = std::task::Waker::from(Arc::clone(&wake_count));
        let mut context = std::task::Context::from_waker(&waker);
        let mut write = std::pin::pin!(write_snapshot_file(
            &path,
            payload,
            &SnapshotIo::Synchronous,
            1
        ));
        let mut pending_polls = 0;
        let written = loop {
            match write.as_mut().poll(&mut context) {
                Poll::Ready(result) => break result.unwrap(),
                Poll::Pending => pending_polls += 1,
            }
        };
        assert_eq!(
            wake_count.0.load(std::sync::atomic::Ordering::Relaxed),
            pending_polls
        );
        let mut file = std::fs::read(&path).unwrap();
        assert_eq!(written.len, file.len() as u64);
        file.truncate(file.len() - SNAPSHOT_TRAILER_LEN);
        assert_eq!(written.checksum, checkpoint_checksum(&file));
        (file, pending_polls)
    }

    let (mux, client_table, change_log) = populated_checkpoint_state();
    let mut snapshot = IggySnapshot::create(&mux, SEQUENCE_NUMBER, CREATED_AT).unwrap();
    snapshot.snapshot.client_table = Some(client_table.clone());
    snapshot.snapshot.change_log = change_log.clone();
    let streams = snapshot.snapshot.streams.as_ref().unwrap().items.len();
    let capture = || {
        let mut capture = MetadataCapture::create(&mux, SEQUENCE_NUMBER, CREATED_AT, None).unwrap();
        capture.client_table = Some(client_table.clone());
        capture.change_log = change_log.clone();
        capture
    };
    let segment_encoder = || SegmentEncoder::new(capture().changes, SEGMENT_BYTES_MAX);
    let (root, root_steps) = step_chunks(capture().into_encoder());
    assert_eq!(root, snapshot.snapshot.encode_root(&[]).unwrap());
    let (segment, segment_steps) = step_chunks(&mut segment_encoder());
    assert!(
        segment_steps > streams,
        "the fixture must hold streams of several steps"
    );

    let (root_file, root_yields) = written_in_steps(capture().into_encoder());
    let (segment_file, segment_yields) = written_in_steps(&mut segment_encoder());

    assert!(
        root_yields >= root_steps,
        "{root_yields} yields for {root_steps} steps of the root in chunks of their own"
    );
    assert!(
        segment_yields >= segment_steps,
        "{segment_yields} yields for {segment_steps} steps of a segment file in chunks \
         of their own"
    );
    assert_eq!(root_file, root);
    assert_eq!(segment_file, segment);
}

/// Chunks of about a MiB bound each stall of the core, and a yield per
/// encoding step would only slow the write. The fixture's steps would each
/// end a chunk of their own, see the test above, yet all fit in one MiB.
#[cfg(feature = "simulator")]
#[test]
fn given_a_catalog_below_a_mib_when_the_coordinator_persists_it_should_yield_once_for_each_file() {
    const SEQUENCE_NUMBER: u64 = 1_000;
    const CREATED_AT: u64 = 1_700_000_000_000_000;
    const MIB: usize = 1 << 20;
    let (mux, client_table, change_log) = populated_checkpoint_state();
    let directory = tempfile::tempdir().unwrap();
    std::fs::create_dir(directory.path().join(crate::impls::METADATA_DIR)).unwrap();
    let mut coordinator =
        SnapshotCoordinator::new(directory.path().to_path_buf(), MetadataCapture::create);
    coordinator.use_synchronous_io();
    let capture = coordinator
        .capture(
            &mux,
            SEQUENCE_NUMBER,
            CREATED_AT,
            Some(client_table),
            change_log,
        )
        .unwrap();

    let mut persist = std::pin::pin!(coordinator.persist_capture(capture, false));
    let mut context = std::task::Context::from_waker(std::task::Waker::noop());
    let mut yields = 0;
    let (checksum, sizes) = loop {
        match persist.as_mut().poll(&mut context) {
            Poll::Ready(result) => break result.unwrap(),
            Poll::Pending => yields += 1,
        }
    };

    assert_eq!(sizes.listed_segments, 1);
    assert_eq!(yields, 2, "one for the segment file and one for the root");
    assert!(std::fs::read(coordinator.snapshot_path()).unwrap().len() < MIB);
    assert_eq!(coordinator.last_checkpoint(), (SEQUENCE_NUMBER, checksum));
}

/// Linux refuses to sync `/dev/null`, so a temporary file linked there
/// takes every write and fails only its sync. A snapshot whose bytes may
/// not be durable must never replace the published one.
#[cfg(target_os = "linux")]
#[compio::test]
async fn given_a_snapshot_file_that_fails_to_sync_when_writing_should_not_publish_it() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(crate::impls::SNAPSHOT_FILE_NAME);
    std::os::unix::fs::symlink("/dev/null", path.with_extension("bin.tmp")).unwrap();

    let written = write_snapshot_file(
        &path,
        b"payload".to_vec(),
        &SnapshotIo::Compio,
        SNAPSHOT_CHUNK_BYTES,
    )
    .await;

    assert!(
        matches!(
            written,
            Err(SnapshotError::Persist {
                stage: PersistStage::Sync,
                ..
            })
        ),
        "{written:?}"
    );
    assert!(
        std::fs::symlink_metadata(&path).is_err(),
        "nothing may be renamed into place"
    );
}

#[test]
fn client_table_reply_bytes_encode_as_a_msgpack_blob() {
    // A `Vec<u8>` serialized through serde's sequence path spends 2 bytes on every
    // byte >= 0x80, so a checkpoint's reply payload runs up to roughly double.
    // Reply bytes are wire messages, mostly high bytes, so pin the `bin` encoding:
    // the format freezes at release and this is much cheaper to fix now.
    const REPLY_LEN: usize = 512;
    let mut snapshot = IggySnapshot::new(1);
    snapshot.snapshot.client_table = Some(consensus::ClientTableSnapshot {
        capacity: 4,
        slots: vec![(
            0,
            consensus::ClientEntrySnapshot {
                bind_verifier: [0x5a; 32],
                ended_op: None,
                client_id: 1,
                epoch: 1,
                user_id: 1,
                token_id: 0,
                watermark: 0,
                reply: vec![0xFF; REPLY_LEN],
            },
        )],
    });

    let encoded = snapshot.encode().unwrap();
    let baseline = IggySnapshot::new(1).encode().unwrap().len();
    let reply_cost = encoded.len() - baseline;
    assert!(
        reply_cost < REPLY_LEN * 2,
        "a {REPLY_LEN}-byte reply of high bytes cost {reply_cost} bytes, so it is \
         still encoding as an integer array rather than a msgpack blob"
    );

    // And it must decode back to the same bytes.
    let decoded = IggySnapshot::decode(&encoded).unwrap();
    let table = decoded.snapshot().client_table.as_ref().unwrap();
    assert_eq!(table.slots[0].1.reply, vec![0xFF; REPLY_LEN]);
}
