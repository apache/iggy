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
        .install_state_transfer(&incoming, ClientTable::new(CLIENTS_TABLE_MAX), 1, 1)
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
    let mut installing =
        Box::pin(metadata.install_state_transfer(&new_bytes, table(), NEW_SEQ, NEW_SEQ));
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
        .install_state_transfer(&newer_bytes, table(), NEWER_SEQ, NEWER_SEQ)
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
                ClientTable::new(CLIENTS_TABLE_MAX),
                TRANSFER_OP,
                TRANSFER_OP - 1,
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
            ClientTable::new(CLIENTS_TABLE_MAX),
            TRANSFER_OP,
            TRANSFER_OP,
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
            ClientTable::new(CLIENTS_TABLE_MAX),
            TRANSFER_OP,
            TRANSFER_OP,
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
            table,
            table_frontier,
            table_frontier,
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
        let mut one_step_chunks =
            MetadataCapture::create(&mux, SEQUENCE_NUMBER, CREATED_AT).unwrap();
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
        let checksum = coordinator.persist_capture(capture).await.unwrap();

        let path = coordinator.snapshot_path();
        let file = std::fs::read(&path).unwrap();
        let (payload, trailer) = file.split_at(file.len() - SNAPSHOT_TRAILER_LEN);
        assert_eq!(
            payload, expected,
            "the streamed payload must be the encoded snapshot"
        );
        assert_eq!(checksum, checkpoint_checksum(&expected));
        assert_eq!(trailer, snapshot_trailer(checksum));
        assert_eq!(coordinator.last_checkpoint(), (SEQUENCE_NUMBER, checksum));
        let (loaded, loaded_checksum) = IggySnapshot::load(&path).unwrap();
        assert_eq!(loaded_checksum, checksum);
        assert_eq!(loaded.sequence_number(), SEQUENCE_NUMBER);
        assert!(!path.with_extension("bin.tmp").exists());

        // One byte per chunk cuts after every step. Spawned as the server runs
        // it: a yield whose wake got lost would hang here.
        let chunked_path = directory.path().join("one-step-chunks.bin");
        let chunked_checksum = compio::runtime::spawn({
            let chunked_path = chunked_path.clone();
            async move {
                write_snapshot_file(
                    &chunked_path,
                    one_step_chunks.into_encoder(),
                    SnapshotIo::Compio,
                    1,
                )
                .await
            }
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(chunked_checksum, checksum);
        assert_eq!(
            std::fs::read(&chunked_path).unwrap(),
            file,
            "chunk boundaries must not change a byte"
        );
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

    let (mux, client_table, change_log) = populated_checkpoint_state();
    let mut snapshot = IggySnapshot::create(&mux, SEQUENCE_NUMBER, CREATED_AT).unwrap();
    snapshot.snapshot.client_table = Some(client_table.clone());
    snapshot.snapshot.change_log = change_log.clone();
    let expected = snapshot.encode().unwrap();
    let capture = || {
        let mut capture = MetadataCapture::create(&mux, SEQUENCE_NUMBER, CREATED_AT).unwrap();
        capture.client_table = Some(client_table.clone());
        capture.change_log = change_log.clone();
        capture
    };
    // A step that writes a byte ends its chunk.
    let mut steps = 0;
    let mut encoder = capture().into_encoder();
    let mut written = Vec::new();
    loop {
        let before = written.len();
        let more = encoder.encode_next(&mut written).unwrap();
        steps += usize::from(written.len() > before);
        if !more {
            break;
        }
    }
    let streams = snapshot.snapshot.streams.as_ref().unwrap().items.len();
    assert!(
        steps > streams,
        "the fixture must hold streams of several steps"
    );
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join(crate::impls::SNAPSHOT_FILE_NAME);

    let wake_count = Arc::new(CountingWaker(std::sync::atomic::AtomicUsize::new(0)));
    let waker = std::task::Waker::from(Arc::clone(&wake_count));
    let mut context = std::task::Context::from_waker(&waker);
    let mut write = std::pin::pin!(write_snapshot_file(
        &path,
        capture().into_encoder(),
        SnapshotIo::Synchronous,
        1
    ));
    let mut pending_polls = 0;
    let checksum = loop {
        match write.as_mut().poll(&mut context) {
            Poll::Ready(result) => break result.unwrap(),
            Poll::Pending => pending_polls += 1,
        }
    };

    assert!(
        pending_polls >= steps,
        "{pending_polls} yields for {steps} steps in chunks of their own"
    );
    assert_eq!(
        wake_count.0.load(std::sync::atomic::Ordering::Relaxed),
        pending_polls
    );
    let file = std::fs::read(&path).unwrap();
    assert_eq!(file[..file.len() - SNAPSHOT_TRAILER_LEN], expected);
    assert_eq!(checksum, checkpoint_checksum(&expected));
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
