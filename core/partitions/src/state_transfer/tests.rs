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
use crate::geo_positions::GeoPositions;
use crate::iggy_partition::tests::{repair_config, test_partition_with_replicas};
use crate::link_trim::{LINK_TRIM_MACHINE, LinkTrim, TRIM_LINKED_SEGMENTS};
use crate::peer_manifests::PEER_MANIFEST_MACHINE;
use crate::state_machine::PartitionStateMachine;
use consensus::client_table::RequestStatus;
use iggy_binary_protocol::Operation;
use iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner;
use iggy_object_store::PartitionManifest;
use journal::read_only_storage::ReadOnlyStorage;
use journal::superblock::{PingPongSuperblock, SuperblockContents, SuperblockStore};
use server_common::disk_io::{DataFile, direct_test_supported};
use std::sync::Arc;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;

#[test]
fn given_a_cancelled_receive_when_staging_still_owns_its_buffer_should_keep_the_node_slot() {
    let available = Arc::new(AtomicUsize::new(1));
    let inflight = Rc::new(Cell::new(0));
    let session = TransferSlot::try_acquire(&inflight, None, Some(&available), 1).unwrap();
    let staging = session.node_permit.clone();
    drop(session);
    assert_eq!(inflight.get(), 0);
    assert_eq!(available.load(Ordering::Relaxed), 0);
    drop(staging);
    assert_eq!(available.load(Ordering::Relaxed), 1);
}

#[compio::test]
async fn given_direct_io_when_reusing_a_staged_link_should_require_exact_length_and_keep_the_live_log_uncached()
 {
    let directory = tempfile::tempdir().unwrap();
    if !direct_test_supported(directory.path()).await {
        return;
    }
    let mode = DiskIo::Direct;
    let live = directory.path().join("source.log");
    let staged = directory.path().join("source.log.staging");
    let bytes = vec![0x71; OFFER_HASH_CHUNK_LEN + 17];
    let entry =
        consensus::StateArtifact::for_bytes(consensus::artifact_kind::SEGMENT_LOG, 0, &bytes);
    let mut padded = bytes.clone();
    padded.resize(padded.len().next_multiple_of(BLOCK_SIZE), 0);
    write_staging_file(&WalStorage::new(mode), &staged, padded, mode)
        .await
        .unwrap();
    compio::fs::hard_link(&staged, &live).await.unwrap();
    let name = live.to_str().unwrap();
    let data = DataFile::open(&live, mode).await.unwrap();
    assert_eq!(data.cached_pages().unwrap(), 0);
    assert!(
        read_reusable_segment(&staged, &entry, &WalStorage::new(mode))
            .await
            .is_none()
    );
    assert_eq!(
        load_verified_segment_artifact(name, &entry, mode)
            .await
            .unwrap(),
        bytes
    );
    let tail = bytes.len() - BLOCK_SIZE;
    assert_eq!(
        load_segment_chunk(name, tail as u64, BLOCK_SIZE, mode)
            .await
            .unwrap(),
        bytes[tail..]
    );
    assert_eq!(data.cached_pages().unwrap(), 0);

    write_staging_file(&WalStorage::new(mode), &staged, bytes.clone(), mode)
        .await
        .unwrap();
    assert_eq!(
        read_reusable_segment(&staged, &entry, &WalStorage::new(mode))
            .await
            .unwrap()
            .as_slice(),
        bytes
    );
    assert_eq!(
        data.length().await.unwrap(),
        bytes.len().next_multiple_of(BLOCK_SIZE) as u64
    );
    assert_eq!(
        DataFile::open(&staged, mode)
            .await
            .unwrap()
            .cached_pages()
            .unwrap(),
        0
    );
}

#[test]
fn partition_transfer_formats_match_replica_wire_revision() {
    let mut snapshot = Vec::new();
    StateMachineSnapshot::default().encode_into(&mut snapshot);
    let mut geo_positions = Vec::new();
    GeoPositions::default().snapshot_into(&mut geo_positions);
    let mut link_trim = LinkTrim::default();
    let trim = crate::link_trim::TrimLinkedSegments {
        up_to: 1,
        holds: Vec::new(),
    };
    let _: crate::state_machine::Applied = link_trim.apply(
        1,
        crate::state_machine::MachineCommand {
            kind: TRIM_LINKED_SEGMENTS,
            payload: &trim.encode(),
        },
    );
    let mut link_trim_snapshot = Vec::new();
    link_trim.snapshot_into(&mut link_trim_snapshot);
    assert_eq!(
        (
            iggy_binary_protocol::REPLICA_WIRE_REVISION,
            CONSUMER_OFFSETS_MAGIC,
            (
                CONSUMER_OFFSETS_VERSION_MIN,
                CONSUMER_OFFSETS_VERSION,
                CONSUMER_OFFSETS_ACTIVATED_VERSION,
                CONSUMER_OFFSETS_RESERVATION_VERSION,
                CONSUMER_OFFSETS_ANCHORED_VERSION,
                CONSUMER_OFFSETS_SEGMENT_ANCHORS_VERSION,
                CONSUMER_OFFSETS_LOCAL_EXPIRY_VERSION,
                CONSUMER_OFFSETS_EXPIRY_RANGE_VERSION,
                CONSUMER_OFFSETS_LINKED_VERSION,
                CONSUMER_OFFSETS_SEALED_TAIL_VERSION,
            ),
            &snapshot[..8],
            geo_positions[0],
            (LINK_TRIM_MACHINE.0, TRIM_LINKED_SEGMENTS.0),
            link_trim_snapshot.as_slice(),
        ),
        (
            37,
            *b"ICO1",
            (8, 9, 12, 13, 14, 15, 16, 17, 18, 19),
            b"IGGYSMS1".as_slice(),
            2,
            (9, 17),
            1u64.to_le_bytes().as_slice(),
        )
    );
    assert_eq!(
        (
            iggy_binary_protocol::REPLICA_WIRE_REVISION,
            crate::peer_manifests::REWOUND_SNAPSHOT_MAGIC,
        ),
        (37, *b"IGGYPMR1")
    );
}

/// A producer entry with `(first_sequence, last_sequence, base_offset)`
/// batches, oldest first.
fn producer_entry(producer_id: u64, batches: &[(u32, u32, u64)]) -> (u64, ProducerEntry) {
    let batches: Vec<ProducerBatch> = batches
        .iter()
        .map(
            |&(first_sequence, last_sequence, base_offset)| ProducerBatch {
                first_sequence,
                last_sequence,
                base_offset,
            },
        )
        .collect();
    (
        producer_id,
        ProducerEntry::restored(3, 1_000, &batches).expect("at most the retained batches"),
    )
}

#[test]
fn given_a_prefix_read_that_stops_without_a_result_should_land_an_error_and_wake() {
    let result = Rc::new(RefCell::new(None));
    let woken = Rc::new(Cell::new(false));
    let io = Rc::new(PartitionIoQuiescence::default());
    assert!(io.begin_local_work());
    let landing = Landing {
        io: Rc::clone(&io),
        result: Rc::clone(&result),
        wake: {
            let woken = Rc::clone(&woken);
            move || woken.set(true)
        },
        stopped: prefix_read_stopped,
    };

    drop(landing);

    assert!(
        matches!(result.borrow().as_ref(), Some(Err(_))),
        "the pull must see a failed read and fetch the whole artifact"
    );
    assert!(woken.get(), "the partition must resume the pull");
    assert!(
        io.is_interrupted(),
        "teardown must keep interrupted I/O fenced"
    );
}

#[test]
fn given_segment_read_error_when_classifying_should_tell_local_faults_from_stale_offers() {
    const EIO: i32 = 5;

    assert!(matches!(
        SegmentLoadError::classify(std::io::Error::from_raw_os_error(EIO)),
        SegmentLoadError::LocalFault(_)
    ));
    assert!(matches!(
        SegmentLoadError::classify(std::io::Error::from(std::io::ErrorKind::PermissionDenied)),
        SegmentLoadError::LocalFault(_)
    ));
    assert!(matches!(
        SegmentLoadError::classify(std::io::Error::from(std::io::ErrorKind::UnexpectedEof)),
        SegmentLoadError::Stale(_)
    ));
}

#[compio::test]
async fn given_transient_offset_io_failure_when_retried_should_succeed_without_exhausting_budget() {
    let attempts = std::cell::Cell::new(0);
    let result = retry_offset_mutation(&crate::read_runtime::CompioRuntime, || {
        attempts.set(attempts.get() + 1);
        std::future::ready(if attempts.get() == 1 { Err(()) } else { Ok(7) })
    })
    .await;
    assert_eq!(result, Ok(7));
    assert_eq!(attempts.get(), 2);
}

#[compio::test]
async fn given_persistent_offset_io_failure_when_retried_should_stop_at_attempt_limit() {
    let attempts = std::cell::Cell::new(0);
    let result = retry_offset_mutation(&crate::read_runtime::CompioRuntime, || {
        attempts.set(attempts.get() + 1);
        std::future::ready(Err::<(), _>(7))
    })
    .await;
    assert_eq!(result, Err(7));
    assert_eq!(attempts.get(), OFFSET_IO_ATTEMPTS);
}

fn table() -> ConsumerOffsetsWire {
    ConsumerOffsetsWire {
        link_generations: Vec::new(),
        producers: Vec::new(),
        owner_retirement: None,
        owners: Vec::new(),
        history_transition: None,
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        required_metadata_frontier: 0,
        prepare_checksum: None,
        checkpoint_prepare: Vec::new(),
        next_offset: 43,
        reserved_append_offset: None,
        emptied_at: 0,
        consumers: vec![(1, 10), (7, 42)],
        groups: vec![(2, 5)],
        external_groups: Vec::new(),
        dedup: vec![
            dedup_entry(11, 4, 90),
            dedup_entry(usize::MAX as u128 + 5, 9, 91),
        ],
        retirement_paid_through: 0,
        machines: None,
    }
}

fn dedup_entry(client: u128, watermark: u64, latest_commit: u64) -> DedupWatermark {
    let header = ReplyHeader {
        command: iggy_binary_protocol::Command::Reply,
        operation: Operation::StoreConsumerOffset,
        client,
        request: watermark,
        commit: latest_commit,
        size: u32::try_from(size_of::<ReplyHeader>()).unwrap(),
        ..Default::default()
    };
    DedupWatermark {
        session: 1,
        reply: bytemuck::bytes_of(&header).to_vec(),
        client,
        user_id: 1,
        watermark,
        latest_commit,
        committed_window: 0b1011,
    }
}

#[compio::test]
async fn given_a_boot_storage_view_when_restoring_should_replay_its_receipt_and_keep_its_checkpoint()
 {
    let root = tempfile::tempdir().unwrap();
    let mut partition = test_partition_with_replicas(1);
    partition.set_partition_dir(root.path().to_str().unwrap().to_owned());
    let through = 4;
    let path = partition.retry_checkpoint_path(through).unwrap();
    std::fs::create_dir(path.parent().unwrap()).unwrap();
    let obsolete = partition.retry_checkpoint_path(0).unwrap();
    std::fs::write(&obsolete, b"old checkpoint").unwrap();
    let storage = ReadOnlyStorage::new(root.path()).unwrap();
    let wire = ConsumerOffsetsWire {
        next_offset: 10,
        prepare_checksum: Some(7),
        dedup_capacity: partition.dedup().capacity(),
        dedup: vec![dedup_entry(11, 4, through)],
        producers: vec![producer_entry(7, &[(0, 0, 9)])],
        ..Default::default()
    };
    let bytes = retry_checkpoint_bytes(
        partition.consensus().group(),
        partition.created_revision(),
        through,
        &wire,
    );
    storage
        .open(&path, OpenMode::CreateWriteOnly)
        .await
        .unwrap()
        .write(0, bytes)
        .await
        .unwrap();

    let frontier = partition
        .restore_retry_checkpoint_frontier_with_storage(&storage, through)
        .await
        .unwrap();
    assert_eq!(frontier.confirmed(Some(7)).unwrap(), Some(10));
    let receipt = &wire.dedup[0];
    let RequestStatus::Duplicate(reply) = partition.dedup().check_partition_request(
        receipt.client,
        receipt.user_id,
        receipt.session,
        receipt.watermark,
        Operation::StoreConsumerOffset,
    ) else {
        panic!("boot must restore the original reply for a retried request");
    };
    assert_eq!(reply.into_wire_bytes().as_slice(), receipt.reply);
    assert_eq!(partition.producer_entries(), wire.producers);
    assert!(!storage.exists(&obsolete).await.unwrap());
    assert!(storage.exists(&path).await.unwrap());
    assert_eq!(std::fs::read(obsolete).unwrap(), b"old checkpoint");
    assert!(!path.exists());
}

fn install_receiver(root: &Path) -> crate::IggyPartition {
    let mut receiver = test_partition_with_replicas(1);
    receiver.set_partition_dir(root.to_string_lossy().into_owned());
    let dirs = ["consumers", "groups", "external_groups"].map(|name| {
        let dir = root.join("offsets").join(name);
        std::fs::create_dir_all(&dir).unwrap();
        dir.to_string_lossy().into_owned()
    });
    receiver.configure_consumer_offset_storage(dirs, BTreeMap::new(), BTreeMap::new());
    receiver
}

fn trimmed_peer_offer(prefix: ObjectPrefix, next_offset: u64) -> Vec<u8> {
    let floor = next_offset.checked_sub(1);
    let manifest = PartitionManifest {
        prefix,
        published_at: 1,
        writer: iggy_object_store::ManifestWriter::default(),
        floor,
        trim_point: floor,
        segments_keyed_by_both_offsets: false,
        may_hold_unpublished_whole_batches: false,
        segments: Vec::new(),
    };
    ConsumerOffsetsWire {
        next_offset,
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        machines: Some(StateMachineSnapshot::from_parts(
            1,
            &[(PEER_MANIFEST_MACHINE, &manifest.encode())],
        )),
        ..Default::default()
    }
    .encode()
}

#[compio::test]
async fn given_a_shadow_before_manifest_replay_when_admitting_or_draining_should_protect_its_durable_frontier()
 {
    let prefix = ObjectPrefix {
        stream_id: 1,
        topic_id: 1,
        partition_id: 0,
        created_revision: 5,
    };
    let stale = trimmed_peer_offer(prefix, 29);
    let current = trimmed_peer_offer(prefix, 30);
    for queued_before_sync in [false, true] {
        let directory = tempfile::tempdir().unwrap();
        let store = Rc::new(PingPongSuperblock::open(directory.path()).await.unwrap());
        let mut shadow = Box::new(install_receiver(directory.path()));
        shadow.register_builtin_state_machines().unwrap();
        let mut record = shadow.consensus().vsr_state(0, 0);
        record.offset_frontier = 30;
        record.offset_reserved = 30;
        if queued_before_sync {
            shadow.set_superblock(Rc::clone(&store), None);
        } else {
            store.write(&record.to_bytes()).await.unwrap();
            shadow.set_superblock(Rc::clone(&store), Some(&record));
        }
        shadow.recover_peer_log("peer".to_owned(), prefix).unwrap();
        assert_eq!(shadow.offset_frontier(), 0);
        assert!(shadow.peer_log().unwrap().applied().is_none());

        let error = if queued_before_sync {
            shadow
                .queue_state_transfer_install(1, vec![], &stale, 0)
                .unwrap();
            assert!(matches!(
                shadow.drive_install_io().await,
                crate::PartitionIoStep::Progress
            ));
            // The peer floor write completes after the offsets stage, before the WAL drain.
            let write = crate::io::SuperblockIoJob {
                superblock: Rc::clone(&store),
                state: record.clone(),
            };
            assert!(shadow.accept_superblock(write.execute().await, false));
            loop {
                let step = shadow.drive_install_io().await;
                if let crate::PartitionIoStep::InstallFinished { outcome, .. } = step {
                    break outcome.unwrap_err();
                }
                assert!(
                    matches!(step, crate::PartitionIoStep::Progress),
                    "a stale snapshot must be discarded before touching live files"
                );
            }
        } else {
            shadow
                .queue_state_transfer_install(1, vec![], &stale, 0)
                .unwrap_err()
        };
        assert!(
            matches!(
                error,
                PartitionInstallError::OfferRewindsDurableData {
                    offer_next_offset: 29,
                    local_next_offset: 30,
                }
            ),
            "{error:?}"
        );
        assert!(shadow.transition.is_none());
        assert!(shadow.committed_peer_manifest().is_none());
        assert_eq!(shadow.offset_frontier(), 0);
        assert_eq!(
            store.read_latest().await.unwrap(),
            SuperblockContents::Present(record.to_bytes())
        );
        shadow
            .queue_state_transfer_install(1, vec![], &current, 0)
            .unwrap();
    }
}

#[compio::test]
async fn given_an_unused_local_reservation_when_installing_should_reclaim_it_at_the_offered_frontier()
 {
    let directory = tempfile::tempdir().unwrap();
    let mut receiver = Box::new(install_receiver(directory.path()));
    let store = Rc::new(PingPongSuperblock::open(directory.path()).await.unwrap());
    let mut previous = receiver.consensus().vsr_state(0, 0);
    previous.offset_reserved = 100;
    store.write(&previous.to_bytes()).await.unwrap();
    receiver.set_superblock(Rc::clone(&store), Some(&previous));
    receiver.restore_offset_frontier(Some(&previous));
    assert_eq!(
        (receiver.offset_frontier(), receiver.mint_frontier()),
        (0, 100)
    );

    let wire = ConsumerOffsetsWire {
        next_offset: 30,
        dedup_capacity: consensus::PARTITION_DEDUP_CLIENTS_MAX,
        ..Default::default()
    };
    Box::pin(receiver.install_state_transfer(&repair_config(), 1, vec![], &wire.encode()))
        .await
        .unwrap();
    assert_eq!(
        (receiver.offset_frontier(), receiver.mint_frontier()),
        (30, 30)
    );
    let SuperblockContents::Present(bytes) = store.read_latest().await.unwrap() else {
        panic!("the installed frontier must survive restart");
    };
    let installed = consensus::VsrState::try_from(bytes.as_slice()).unwrap();
    assert_eq!(
        (installed.offset_frontier, installed.offset_reserved),
        (30, 30)
    );
}

#[test]
fn given_zero_frontier_transfer_when_capacity_is_uncommitted_should_keep_local_limit() {
    const LOCAL_CAPACITY: usize = 2;
    const FIRST_COMMITTED_CAPACITY: usize = 3;
    let wire = ConsumerOffsetsWire {
        producers: Vec::new(),
        dedup_capacity: 0,
        ..Default::default()
    };
    let decoded = ConsumerOffsetsWire::decode(&wire.encode()).unwrap();
    let mut restored = checked_retry_table(&decoded, 0, LOCAL_CAPACITY).unwrap();
    assert!(!restored.capacity_committed());
    assert_eq!(restored.capacity(), LOCAL_CAPACITY);
    restored.commit_capacity(FIRST_COMMITTED_CAPACITY).unwrap();
    assert_eq!(restored.capacity(), FIRST_COMMITTED_CAPACITY);
    assert!(checked_retry_table(&decoded, 1, LOCAL_CAPACITY).is_err());
    let with_receipt = ConsumerOffsetsWire {
        producers: Vec::new(),
        owner_retirement: None,
        dedup: vec![dedup_entry(1, 1, 1)],
        ..wire
    };
    assert!(ConsumerOffsetsWire::decode(&with_receipt.encode()).is_err());
}

#[test]
fn given_offset_table_when_encoded_should_round_trip() {
    let encoded = table().encode();
    assert_eq!(
        ConsumerOffsetsWire::decode(&encoded).expect("round trip"),
        table()
    );
}

#[test]
fn given_history_and_owner_evidence_when_restored_should_validate_order_and_identity() {
    const INCARNATION: u64 = 7;
    let mut wire = table();
    wire.required_metadata_frontier = 13;
    wire.history_transition = Some(InstalledPartitionHistory {
        transition: TransitionPartitionHistoryRequest {
            incarnation: INCARNATION,
            metadata_op: 12,
        },
        partition_op: 6,
    });
    wire.owners.push(InstalledConsumerGroupOwner {
        installation: InstallConsumerGroupOwnerRequest {
            incarnation: INCARNATION,
            group_id: 2,
            owner: iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner {
                client_id: 11,
                session: 4,
                generation: 9,
            },
            metadata_op: 13,
        },
        partition_op: 5,
    });
    wire.owner_retirement = Some(
        iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest {
            incarnation: INCARNATION,
            metadata_op: 13,
            next_group_id: 4,
            live_group_ids: vec![2],
        },
    );
    let restored = ConsumerOffsetsWire::decode(&wire.encode()).unwrap();
    assert_eq!(wire, restored);
    assert!(restored.validate_owners(INCARNATION, 91).is_ok());
    assert_eq!(
        restored.validate_owners(INCARNATION + 1, 91),
        Err(ConsumerOffsetsWireError::InvalidOwnership)
    );
    assert_eq!(
        restored.validate_owners(INCARNATION, 5),
        Err(ConsumerOffsetsWireError::InvalidOwnership)
    );

    let mut invalid = wire.clone();
    invalid
        .owner_retirement
        .as_mut()
        .unwrap()
        .live_group_ids
        .clear();
    assert_eq!(
        invalid.validate_owners(INCARNATION, 91),
        Err(ConsumerOffsetsWireError::InvalidOwnership)
    );
    invalid = wire.clone();
    invalid.owner_retirement.as_mut().unwrap().metadata_op += 1;
    assert_eq!(
        ConsumerOffsetsWire::decode(&invalid.encode()),
        Err(ConsumerOffsetsWireError::InvalidOwnership)
    );
    // The delete fence is terminal, so no owner shares or follows its op.
    for partition_op in [6, 7] {
        invalid = wire.clone();
        invalid.owners[0].partition_op = partition_op;
        assert_eq!(
            invalid.validate_owners(INCARNATION, 91),
            Err(ConsumerOffsetsWireError::InvalidOwnership)
        );
    }
    invalid = wire.clone();
    invalid.owners[0].installation.incarnation += 1;
    assert_eq!(
        invalid.validate_owners(INCARNATION, 91),
        Err(ConsumerOffsetsWireError::InvalidOwnership)
    );
    invalid = wire.clone();
    invalid.owners.push(invalid.owners[0]);
    assert_eq!(
        ConsumerOffsetsWire::decode(&invalid.encode()),
        Err(ConsumerOffsetsWireError::InvalidOwnership)
    );
    invalid = wire;
    invalid.required_metadata_frontier = 11;
    assert_eq!(
        ConsumerOffsetsWire::decode(&invalid.encode()),
        Err(ConsumerOffsetsWireError::InvalidOwnership)
    );
}

#[test]
fn transferred_prepare_checksum_is_covered_by_the_artifact() {
    let mut table = table();
    table.prepare_checksum = Some(u128::MAX - 7);
    let bytes = table.encode();
    assert_eq!(
        ConsumerOffsetsWire::decode(&bytes)
            .unwrap()
            .prepare_checksum,
        table.prepare_checksum
    );
    let mut corrupt = bytes;
    let position = corrupt.len() - 9;
    corrupt[position] ^= 1;
    assert!(matches!(
        ConsumerOffsetsWire::decode(&corrupt),
        Err(ConsumerOffsetsWireError::ChecksumMismatch { .. })
    ));
}

#[test]
fn given_empty_table_when_encoded_should_round_trip() {
    let empty = ConsumerOffsetsWire {
        link_generations: Vec::new(),
        producers: Vec::new(),
        owner_retirement: None,
        owners: Vec::new(),
        history_transition: None,
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        required_metadata_frontier: 0,
        prepare_checksum: None,
        checkpoint_prepare: Vec::new(),
        next_offset: 0,
        reserved_append_offset: None,
        emptied_at: 0,
        consumers: Vec::new(),
        groups: Vec::new(),
        external_groups: Vec::new(),
        dedup: Vec::new(),
        retirement_paid_through: 0,
        machines: None,
    };
    let encoded = empty.encode();
    assert_eq!(
        ConsumerOffsetsWire::decode(&encoded).expect("round trip"),
        empty
    );
}

#[test]
fn given_emptied_table_when_encoded_should_round_trip_the_emptied_op() {
    let emptied = ConsumerOffsetsWire {
        producers: Vec::new(),
        emptied_at: 9,
        consumers: Vec::new(),
        groups: Vec::new(),
        ..table()
    };
    assert_eq!(
        ConsumerOffsetsWire::decode(&emptied.encode()).expect("round trip"),
        emptied
    );
}

/// Version 7 had no emptied-at op after the next offset. Read in place, its
/// later fields would land one word early.
#[test]
fn given_version_7_offsets_artifact_when_decoded_should_reject_it() {
    const RELEASED_VERSION: u8 = 7;
    const EMPTIED_AT_START: usize =
        CONSUMER_OFFSETS_MAGIC.len() + size_of::<u8>() + size_of::<u64>();
    let encoded = table().encode();
    let mut released = encoded[..encoded.len() - size_of::<u64>()].to_vec();
    released.drain(EMPTIED_AT_START..EMPTIED_AT_START + size_of::<u64>());
    released[CONSUMER_OFFSETS_MAGIC.len()] = RELEASED_VERSION;
    let trailer = state_artifact_checksum(&released);
    released.extend_from_slice(&trailer.to_le_bytes());

    assert_eq!(
        ConsumerOffsetsWire::decode(&released),
        Err(ConsumerOffsetsWireError::UnsupportedVersion {
            version: RELEASED_VERSION
        })
    );
}

#[test]
fn given_flipped_bit_when_decoded_should_reject_checksum() {
    let mut encoded = table().encode();
    encoded[6] ^= 1;
    assert!(matches!(
        ConsumerOffsetsWire::decode(&encoded),
        Err(ConsumerOffsetsWireError::ChecksumMismatch { .. })
    ));
}

#[test]
fn given_truncated_bytes_when_decoded_should_reject() {
    let encoded = table().encode();
    for len in 0..encoded.len() {
        assert!(
            ConsumerOffsetsWire::decode(&encoded[..len]).is_err(),
            "strict prefix of {len} bytes must fail closed"
        );
    }
}

#[test]
fn given_a_reserved_append_position_when_transferring_should_keep_the_committed_frontier() {
    let wire = ConsumerOffsetsWire {
        next_offset: 1,
        reserved_append_offset: Some(AppendReservation {
            offset: 100,
            sealed_start: None,
        }),
        ..Default::default()
    };
    let bytes = wire.encode();
    assert_eq!(
        bytes[CONSUMER_OFFSETS_MAGIC.len()],
        CONSUMER_OFFSETS_RESERVATION_VERSION
    );
    let legacy = wire.encode_for_checkpoint();
    // Revision 13 inserted exactly one little-endian offset after next_offset.
    let mut v13 = legacy[..legacy.len() - size_of::<u64>()].to_vec();
    v13[4] = 13;
    drop(v13.splice(13..13, 100_u64.to_le_bytes()));
    let trailer = state_artifact_checksum(&v13);
    v13.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(bytes, v13);
    assert_eq!(ConsumerOffsetsWire::decode(&v13), Ok(wire));
    let decoded = ConsumerOffsetsWire::decode(&legacy).unwrap();
    assert_eq!(decoded.next_offset, 1);
    assert_eq!(decoded.reserved_append_offset, None);
    assert_eq!(decoded.encode(), legacy);

    for invalid in [0, 1] {
        let wire = ConsumerOffsetsWire {
            next_offset: 1,
            reserved_append_offset: Some(AppendReservation {
                offset: invalid,
                sealed_start: None,
            }),
            ..Default::default()
        };
        assert_eq!(
            ConsumerOffsetsWire::decode(&wire.encode()),
            Err(ConsumerOffsetsWireError::InvalidAppendReservation)
        );
    }
}

#[test]
fn given_local_expiry_when_decoding_a_reserved_tail_should_require_its_record_and_exact_frontier() {
    let wire = ConsumerOffsetsWire {
        next_offset: 10,
        reserved_append_offset: Some(AppendReservation {
            offset: 100,
            sealed_start: None,
        }),
        ..table()
    };
    let expiry = LocalExpiry {
        group: 42,
        incarnation: 7,
        start: 0,
        through: 9,
    };
    let v16 = wire.encode_with_expiry(expiry);
    let record_end = 6 + LocalExpiry::PREFIX_LEN;
    assert_eq!(&v16[4..6], &[16, 13]);
    assert_eq!(&v16[6..14], b"IGGYEXPR");
    assert_eq!(&v16[14..22], &42_u64.to_le_bytes());
    assert_eq!(&v16[22..30], &7_u64.to_le_bytes());
    assert_eq!(&v16[30..38], &9_u64.to_le_bytes());
    let v13 = wire.encode();
    assert_eq!(&v16[record_end..v16.len() - 8], &v13[5..v13.len() - 8]);
    let (decoded, proofs) = ConsumerOffsetsWire::decode_with_proofs(&v16).unwrap();
    assert_eq!(decoded, wire);
    assert_eq!(
        proofs,
        TransferProofs {
            anchors: Vec::new(),
            local_expiry: Some(expiry),
            sealed_tail: false,
        }
    );
    let normal = ConsumerOffsetsWire {
        reserved_append_offset: None,
        ..wire.clone()
    };
    assert_eq!(decoded.encode_for_checkpoint(), normal.encode());
    let mut normal_bytes = normal.encode_with_expiry(expiry);
    assert_eq!(&normal_bytes[4..6], &[16, 9]);
    assert_eq!(
        ConsumerOffsetsWire::decode_with_proofs(&normal_bytes),
        Ok((normal, proofs))
    );
    for layout in [8, 10, 14, 15, 16, u8::MAX] {
        normal_bytes[5] = layout;
        let content_len = normal_bytes.len() - size_of::<u64>();
        let (body, trailer) = normal_bytes.split_at_mut(content_len);
        trailer.copy_from_slice(&state_artifact_checksum(body).to_le_bytes());
        assert_eq!(
            ConsumerOffsetsWire::decode(&normal_bytes),
            Err(ConsumerOffsetsWireError::UnsupportedVersion { version: layout })
        );
    }
    for through in [8, 10, u64::MAX] {
        assert_eq!(
            ConsumerOffsetsWire::decode(
                &wire.encode_with_expiry(LocalExpiry { through, ..expiry })
            ),
            Err(ConsumerOffsetsWireError::InvalidAppendReservation)
        );
    }
    let mut damaged = v16;
    damaged[14] ^= 1;
    let length = damaged.len() - size_of::<u64>();
    let trailer = state_artifact_checksum(&damaged[..length]);
    damaged[length..].copy_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&damaged),
        Err(ConsumerOffsetsWireError::InvalidAppendReservation)
    );
}

#[test]
fn given_a_nonzero_expiry_start_when_encoding_should_preserve_the_exact_range() {
    let wire = ConsumerOffsetsWire {
        next_offset: 10,
        ..table()
    };
    let proof = LocalExpiry {
        group: 42,
        incarnation: 7,
        start: 8,
        through: 9,
    };
    let bytes = wire.encode_with_expiry(proof);
    assert_eq!(bytes[4], CONSUMER_OFFSETS_EXPIRY_RANGE_VERSION);
    assert_eq!(&bytes[6..14], b"IGGYEXRG");
    assert_eq!(
        ConsumerOffsetsWire::decode_with_proofs(&bytes),
        Ok((
            wire.clone(),
            TransferProofs {
                local_expiry: Some(proof),
                ..TransferProofs::default()
            }
        ))
    );
    let invalid = LocalExpiry { start: 10, ..proof };
    assert_eq!(
        ConsumerOffsetsWire::decode(&wire.encode_with_expiry(invalid)),
        Err(ConsumerOffsetsWireError::InvalidAppendReservation)
    );
}

#[compio::test]
async fn given_an_expiry_offer_when_retrying_chunks_after_a_new_snapshot_should_keep_the_accepted_proof_and_reservation()
 {
    let directory = tempfile::tempdir().unwrap();
    let directory_name = directory.path().to_str().unwrap();
    let mut donor = test_partition_with_replicas(1);
    donor.set_partition_dir(directory_name.to_owned());
    let expiry = LocalExpiry {
        group: donor.namespace().inner(),
        incarnation: donor.created_revision(),
        start: 0,
        through: 9,
    };
    expiry.replace(directory_name).await.unwrap();
    let mut plan = TransferPlan {
        commit_op: 100,
        segments: Vec::new(),
        gaps: Vec::new(),
        checked_anchors: Cell::new(0),
        expected_expiry: Some(expiry),
        expiry_read: RefCell::default(),
        chain: None,
        sealed_tail: false,
        offsets: ConsumerOffsetsWire {
            next_offset: 10,
            reserved_append_offset: Some(AppendReservation {
                offset: 100,
                sealed_start: None,
            }),
            ..table()
        },
    };
    let offer = PartitionStateTransferOffer {
        commit_op: plan.commit_op,
        segments: Vec::new(),
        chain: None,
        offsets: donor.offered_offsets(&plan).await.unwrap(),
    };
    let entry = offer.manifest()[0];
    let Some(PartitionArtifactSource::Offsets(bytes)) = offer.artifact_at(0) else {
        panic!("an empty offer carries its offsets artifact");
    };
    let mut artifacts = [TransferArtifact::Pending(ArtifactProgress {
        entry,
        buf: Vec::new(),
    })];
    let split = 21;
    assert!(consensus::append_chunk(
        &mut artifacts,
        0,
        0,
        &bytes[..split]
    ));

    plan.offsets.reserved_append_offset = Some(AppendReservation {
        offset: 200,
        sealed_start: None,
    });
    let (new_entry, new_bytes) = donor.offered_offsets(&plan).await.unwrap();
    assert_ne!(new_entry.checksum, entry.checksum);
    let mut mixed = artifacts[0].pending().unwrap().buf.clone();
    mixed.extend_from_slice(&new_bytes[split..]);
    assert!(!consensus::verify_state_artifact(&entry, &mixed));
    let (updated, proofs) = ConsumerOffsetsWire::decode_with_proofs(&new_bytes).unwrap();
    assert_eq!(updated.append_start(), 200);
    assert_eq!(proofs.local_expiry, Some(expiry));
    std::fs::remove_file(directory.path().join(LOCAL_EXPIRY_FILE)).unwrap();
    assert!(matches!(
        donor.offered_offsets(&plan).await,
        Err(PartitionTransferUnavailable::UnprovenAppendReservation { offset: 200 })
    ));

    assert!(!consensus::append_chunk(
        &mut artifacts,
        0,
        0,
        &bytes[..split]
    ));
    let (index, offset, _) = consensus::next_pending_chunk(&artifacts, entry.len).unwrap();
    assert!(consensus::append_chunk(
        &mut artifacts,
        index,
        offset,
        &bytes[usize::try_from(offset).unwrap()..]
    ));
    let received = &artifacts[0].pending().unwrap().buf;
    assert!(consensus::verify_state_artifact(&entry, received));
    let (original, proofs) = ConsumerOffsetsWire::decode_with_proofs(received).unwrap();
    assert_eq!((original.next_offset, original.append_start()), (10, 100));
    assert_eq!(proofs.local_expiry, Some(expiry));
}

#[test]
fn given_a_reservation_after_history_when_decoded_should_bind_its_predecessor() {
    for (start, offset) in [(0, 100), (9, 100), (10, 100), (11, 100), (0, 10), (0, 9)] {
        let wire = ConsumerOffsetsWire {
            next_offset: 10,
            reserved_append_offset: Some(AppendReservation {
                offset,
                sealed_start: Some(start),
            }),
            ..Default::default()
        };
        let bytes = wire.encode();
        assert_eq!(
            bytes[CONSUMER_OFFSETS_MAGIC.len()],
            CONSUMER_OFFSETS_ANCHORED_VERSION
        );
        if start < 10 && offset > 10 {
            assert_eq!(&bytes[13..21], &offset.to_le_bytes());
            assert_eq!(&bytes[21..29], &start.to_le_bytes());
            let checkpoint = wire.encode_for_checkpoint();
            assert_eq!(checkpoint[4], CONSUMER_OFFSETS_VERSION);
            assert_eq!(
                ConsumerOffsetsWire::decode(&checkpoint)
                    .unwrap()
                    .reserved_append_offset,
                None
            );
            assert_eq!(ConsumerOffsetsWire::decode(&bytes), Ok(wire));
        } else {
            assert_eq!(
                ConsumerOffsetsWire::decode(&bytes),
                Err(ConsumerOffsetsWireError::InvalidAppendReservation)
            );
        }
    }
}

#[compio::test]
async fn given_many_pinned_gap_anchors_when_building_should_resume_the_disk_checks() {
    let dir = tempfile::tempdir().unwrap();
    let directory = dir.path().to_str().unwrap();
    let mut partition = crate::iggy_partition::tests::test_partition_on_shared_bus(1);
    partition.set_partition_dir(directory.to_owned());
    partition.set_io_notifier(
        Rc::new(|_, _| {}),
        crate::largest_legal_job_charge().unwrap(),
    );
    let gaps: Vec<_> = (0..9).map(|i| gap(i * 2, i * 2, i * 2 + 2)).collect();
    for anchor in &gaps[..8] {
        crate::segment_anchor::write_anchor(directory, *anchor)
            .await
            .unwrap();
    }
    let plan = TransferPlan {
        commit_op: 0,
        segments: Vec::new(),
        chain: None,
        sealed_tail: false,
        offsets: ConsumerOffsetsWire::default(),
        gaps,
        checked_anchors: Cell::new(0),
        expected_expiry: None,
        expiry_read: RefCell::default(),
    };
    assert!(matches!(
        partition.verify_transfer_anchors(&plan).await,
        Err(PartitionTransferUnavailable::AnchorCheckPending)
    ));
    assert_eq!(plan.checked_anchors.get(), 8);
    assert!(matches!(
        partition.verify_transfer_anchors(&plan).await,
        Err(PartitionTransferUnavailable::UnprovenAppendReservation { offset: 18 })
    ));
}

fn gap(sealed_start: u64, sealed_end: u64, planted_start: u64) -> SegmentAnchor {
    SegmentAnchor {
        planted_start,
        sealed_start,
        sealed_end,
    }
}

fn v15_offsets(layout: u8, count: u32, records: &[u8], body: &[u8]) -> Vec<u8> {
    let mut bytes = b"ICO1\x0f".to_vec();
    bytes.push(layout);
    bytes.extend_from_slice(&count.to_le_bytes());
    bytes.extend_from_slice(records);
    bytes.extend_from_slice(body);
    let checksum = state_artifact_checksum(&bytes);
    bytes.extend_from_slice(&checksum.to_le_bytes());
    bytes
}

#[test]
fn given_segment_anchors_when_encoded_should_prefix_the_selected_offsets_layout() {
    let anchors = [gap(0, 0, 12), gap(12, 29, 40)];
    let records = anchors.map(|anchor| anchor.to_bytes()).concat();
    let mut floor_bytes = [1_u64, 2, 3, 4].map(u64::to_le_bytes).concat();
    floor_bytes.extend_from_slice(&2_u32.to_le_bytes());
    let activated = StateMachineSnapshot::from_parts(
        2,
        &[(
            crate::release_activation::RELEASE_ACTIVATION_MACHINE,
            &floor_bytes,
        )],
    );
    let handover = StateMachineSnapshot::from_parts(2, &[(crate::handover::HANDOVER_MACHINE, &[])]);
    for (layout, machines, reservation) in [
        (9, None, None),
        (11, Some(handover), None),
        (12, Some(activated), None),
        (
            13,
            None,
            Some(AppendReservation {
                offset: 100,
                sealed_start: None,
            }),
        ),
        (
            14,
            None,
            Some(AppendReservation {
                offset: 100,
                sealed_start: Some(40),
            }),
        ),
    ] {
        let wire = ConsumerOffsetsWire {
            machines,
            required_metadata_frontier: 2,
            reserved_append_offset: reservation,
            ..table()
        };
        let legacy = wire.encode();
        assert_eq!(legacy[4], layout);
        let checkpoint = ConsumerOffsetsWire {
            reserved_append_offset: None,
            ..wire.clone()
        };
        assert_eq!(wire.encode_for_checkpoint(), checkpoint.encode());
        assert_eq!(wire.encode_with_anchors(&[]), legacy);
        assert_eq!(
            ConsumerOffsetsWire::decode_with_proofs(&legacy),
            Ok((wire.clone(), TransferProofs::default()))
        );
        let body = &legacy[5..legacy.len() - size_of::<u64>()];
        if layout != CONSUMER_OFFSETS_ANCHORED_VERSION {
            let expiry = LocalExpiry {
                group: 42,
                incarnation: 7,
                start: 0,
                through: wire.next_offset - 1,
            };
            let bytes = wire.encode_with_expiry(expiry);
            assert_eq!(
                &bytes[4..6],
                &[CONSUMER_OFFSETS_LOCAL_EXPIRY_VERSION, layout]
            );
            assert_eq!(
                &bytes[6 + LocalExpiry::PREFIX_LEN..bytes.len() - size_of::<u64>()],
                body
            );
            assert_eq!(
                ConsumerOffsetsWire::decode_with_proofs(&bytes),
                Ok((
                    wire.clone(),
                    TransferProofs {
                        anchors: vec![],
                        local_expiry: Some(expiry),
                        sealed_tail: false,
                    }
                ))
            );
        }
        let expected = v15_offsets(layout, 2, &records, body);
        assert_eq!(wire.encode_with_anchors(&anchors), expected);
        assert_eq!(
            ConsumerOffsetsWire::decode_with_proofs(&expected),
            Ok((
                wire.clone(),
                TransferProofs {
                    anchors: anchors.to_vec(),
                    local_expiry: None,
                    sealed_tail: false,
                }
            ))
        );
        assert_eq!(ConsumerOffsetsWire::decode(&expected), Ok(wire));
    }
}

#[test]
fn given_invalid_segment_anchor_counts_when_decoded_should_reject_before_allocating() {
    let too_many = CONSUMER_OFFSETS_ENTRIES_MAX + 1;
    for (count, records, error) in [
        (0, &[][..], ConsumerOffsetsWireError::InvalidSegmentAnchor),
        (
            too_many,
            &[],
            ConsumerOffsetsWireError::TooManyEntries {
                section: "segment anchors",
                count: too_many,
                max: CONSUMER_OFFSETS_ENTRIES_MAX,
            },
        ),
        (
            CONSUMER_OFFSETS_ENTRIES_MAX,
            &[],
            ConsumerOffsetsWireError::Truncated,
        ),
        (
            1,
            &gap(0, 0, 2).to_bytes()[..39],
            ConsumerOffsetsWireError::Truncated,
        ),
    ] {
        assert_eq!(
            ConsumerOffsetsWire::decode_with_proofs(&v15_offsets(9, count, records, &[])),
            Err(error)
        );
    }
}

#[test]
fn given_invalid_segment_anchors_when_decoded_should_reject_the_proof() {
    let first = gap(0, 0, 12);
    let legacy = table().encode();
    let body = &legacy[5..legacy.len() - size_of::<u64>()];
    for invalid in [
        first,           // Duplicate plant.
        gap(0, 0, 10),   // Descending plants.
        gap(18, 17, 25), // Inverted predecessor bounds.
        gap(12, 24, 25), // No missing offset.
        gap(12, 26, 25), // Overlapping segments.
        gap(12, u64::MAX, u64::MAX),
    ] {
        let records = [first.to_bytes(), invalid.to_bytes()].concat();
        assert_eq!(
            ConsumerOffsetsWire::decode_with_proofs(&v15_offsets(9, 2, &records, body)),
            Err(ConsumerOffsetsWireError::InvalidSegmentAnchor),
            "{invalid:?}"
        );
    }

    let mut corrupt_trailer = v15_offsets(9, 1, &first.to_bytes(), body);
    *corrupt_trailer.last_mut().unwrap() ^= 1;
    assert!(matches!(
        ConsumerOffsetsWire::decode_with_proofs(&corrupt_trailer),
        Err(ConsumerOffsetsWireError::ChecksumMismatch { .. })
    ));
    let mut damaged = first.to_bytes();
    damaged[8] ^= 1;
    assert_eq!(
        ConsumerOffsetsWire::decode_with_proofs(&v15_offsets(9, 1, &damaged, body)),
        Err(ConsumerOffsetsWireError::InvalidSegmentAnchor)
    );
}

#[test]
fn given_segment_anchors_when_the_layout_selector_is_invalid_should_reject() {
    let legacy = table().encode();
    let body = &legacy[5..legacy.len() - size_of::<u64>()];
    let record = gap(0, 0, 12).to_bytes();
    for layout in [0, 8, 10, 15, u8::MAX] {
        assert_eq!(
            ConsumerOffsetsWire::decode_with_proofs(&v15_offsets(layout, 1, &record, body)),
            Err(ConsumerOffsetsWireError::UnsupportedVersion { version: layout })
        );
    }
    assert_eq!(
        ConsumerOffsetsWire::decode_with_proofs(&v15_offsets(12, 1, &record, body)),
        Err(ConsumerOffsetsWireError::InvalidActivationFloor)
    );
}

#[test]
fn given_sealed_tail_version_19_when_decoded_should_round_trip_with_anchors_and_reject_invalid_inner_versions()
 {
    let anchors = [gap(0, 0, 12), gap(12, 29, 40)];
    let wire = ConsumerOffsetsWire {
        required_metadata_frontier: 2,
        ..table()
    };
    let encoded_with_anchors = wire.encode_with_sealed_tail(&anchors);
    assert_eq!(
        encoded_with_anchors[4],
        CONSUMER_OFFSETS_SEALED_TAIL_VERSION
    );
    assert_eq!(
        encoded_with_anchors[5],
        CONSUMER_OFFSETS_SEGMENT_ANCHORS_VERSION
    );
    assert_eq!(encoded_with_anchors[6], CONSUMER_OFFSETS_VERSION);
    assert_eq!(
        ConsumerOffsetsWire::decode_with_proofs(&encoded_with_anchors),
        Ok((
            wire.clone(),
            TransferProofs {
                anchors: anchors.to_vec(),
                local_expiry: None,
                sealed_tail: true,
            }
        ))
    );

    let encoded_plain = wire.encode_with_sealed_tail(&[]);
    assert_eq!(encoded_plain[4], CONSUMER_OFFSETS_SEALED_TAIL_VERSION);
    assert_eq!(encoded_plain[5], CONSUMER_OFFSETS_VERSION);
    assert_eq!(
        ConsumerOffsetsWire::decode_with_proofs(&encoded_plain),
        Ok((
            wire,
            TransferProofs {
                anchors: Vec::new(),
                local_expiry: None,
                sealed_tail: true,
            }
        ))
    );

    let legacy = table().encode();
    let body = &legacy[5..legacy.len() - size_of::<u64>()];
    for inner in [
        CONSUMER_OFFSETS_LOCAL_EXPIRY_VERSION,
        CONSUMER_OFFSETS_EXPIRY_RANGE_VERSION,
        CONSUMER_OFFSETS_SEALED_TAIL_VERSION,
    ] {
        let mut bytes = Vec::with_capacity(6 + body.len() + size_of::<u64>());
        bytes.extend_from_slice(&CONSUMER_OFFSETS_MAGIC);
        bytes.push(CONSUMER_OFFSETS_SEALED_TAIL_VERSION);
        bytes.push(inner);
        bytes.extend_from_slice(body);
        let checksum = state_artifact_checksum(&bytes);
        bytes.extend_from_slice(&checksum.to_le_bytes());
        assert_eq!(
            ConsumerOffsetsWire::decode_with_proofs(&bytes),
            Err(ConsumerOffsetsWireError::UnsupportedVersion { version: inner }),
            "19|{inner} must be rejected"
        );
    }
}

#[test]
fn given_unknown_version_when_decoded_should_reject() {
    for version in [
        CONSUMER_OFFSETS_VERSION_MIN - 1,
        CONSUMER_OFFSETS_SEALED_TAIL_VERSION + 1,
    ] {
        let mut wrong = table().encode();
        wrong[CONSUMER_OFFSETS_MAGIC.len()] = version;
        let content_len = wrong.len() - size_of::<u64>();
        let trailer = state_artifact_checksum(&wrong[..content_len]);
        wrong[content_len..].copy_from_slice(&trailer.to_le_bytes());
        assert_eq!(
            ConsumerOffsetsWire::decode(&wrong),
            Err(ConsumerOffsetsWireError::UnsupportedVersion { version })
        );
    }
}

/// The reservation kinds that version 18 carries: none, that of version 13
/// and that of version 14.
const LINKED_RESERVATIONS: [Option<AppendReservation>; 3] = [
    None,
    Some(AppendReservation {
        offset: 100,
        sealed_start: None,
    }),
    Some(AppendReservation {
        offset: 100,
        sealed_start: Some(4),
    }),
];

/// The offsets of a partition that a peer's link group holds, with `reservation`.
fn linked_offsets(reservation: Option<AppendReservation>) -> ConsumerOffsetsWire {
    ConsumerOffsetsWire {
        next_offset: 10,
        reserved_append_offset: reservation,
        external_groups: vec![(3, 9)],
        link_generations: vec![(
            3,
            LinkGeneration {
                revision: 7,
                view: 4,
            },
        )],
        ..table()
    }
}

/// `bytes` with its trailer recomputed after an edit.
fn resealed(mut bytes: Vec<u8>) -> Vec<u8> {
    let content_len = bytes.len() - size_of::<u64>();
    let trailer = state_artifact_checksum(&bytes[..content_len]);
    bytes[content_len..].copy_from_slice(&trailer.to_le_bytes());
    bytes
}

#[test]
fn given_each_reservation_kind_when_linked_offsets_round_trip_should_keep_both() {
    // The kind byte follows the version byte and `next_offset`.
    const KIND_AT: usize = CONSUMER_OFFSETS_MAGIC.len() + size_of::<u8>() + size_of::<u64>();
    let unreserved_len = linked_offsets(None).encode().len();
    for (kind, (reservation, plain_version)) in LINKED_RESERVATIONS
        .into_iter()
        .zip([
            CONSUMER_OFFSETS_VERSION,
            CONSUMER_OFFSETS_RESERVATION_VERSION,
            CONSUMER_OFFSETS_ANCHORED_VERSION,
        ])
        .enumerate()
    {
        let wire = linked_offsets(reservation);
        let bytes = wire.encode();
        // Each kind adds one u64: the reserved position, then the sealed start.
        assert_eq!(
            (
                bytes[CONSUMER_OFFSETS_MAGIC.len()],
                usize::from(bytes[KIND_AT]),
                bytes.len()
            ),
            (
                CONSUMER_OFFSETS_LINKED_VERSION,
                kind,
                unreserved_len + kind * size_of::<u64>()
            )
        );
        assert_eq!(ConsumerOffsetsWire::decode(&bytes), Ok(wire.clone()));
        // The superblock and WAL cursor carry the reservation of a checkpoint.
        assert_eq!(wire.encode_for_checkpoint(), linked_offsets(None).encode());
        let plain = ConsumerOffsetsWire {
            link_generations: Vec::new(),
            ..wire
        };
        assert_eq!(plain.encode()[CONSUMER_OFFSETS_MAGIC.len()], plain_version);
    }

    let mut unknown_kind = linked_offsets(None).encode();
    unknown_kind[KIND_AT] = 3;
    let below_frontier = linked_offsets(Some(AppendReservation {
        offset: 10,
        sealed_start: None,
    }))
    .encode();
    for invalid in [unknown_kind, below_frontier] {
        assert_eq!(
            ConsumerOffsetsWire::decode(&resealed(invalid)),
            Err(ConsumerOffsetsWireError::InvalidAppendReservation)
        );
    }
}

#[test]
fn given_link_generations_when_wrapped_by_anchors_or_expiry_should_carry_version_18_inside() {
    let anchors = [gap(0, 0, 5)];
    let records = anchors.map(|anchor| anchor.to_bytes()).concat();
    for reservation in LINKED_RESERVATIONS {
        let wire = linked_offsets(reservation);
        let plain = wire.encode();
        let body = &plain[5..plain.len() - size_of::<u64>()];
        let v15 = wire.encode_with_anchors(&anchors);
        assert_eq!(
            v15,
            v15_offsets(CONSUMER_OFFSETS_LINKED_VERSION, 1, &records, body)
        );
        assert_eq!(
            ConsumerOffsetsWire::decode_with_proofs(&v15),
            Ok((
                wire.clone(),
                TransferProofs {
                    anchors: anchors.to_vec(),
                    local_expiry: None,
                    sealed_tail: false,
                }
            ))
        );
        for (start, version) in [
            (0, CONSUMER_OFFSETS_LOCAL_EXPIRY_VERSION),
            (8, CONSUMER_OFFSETS_EXPIRY_RANGE_VERSION),
        ] {
            let expiry = LocalExpiry {
                group: 42,
                incarnation: 7,
                start,
                through: 9,
            };
            let wrapped = wire.encode_with_expiry(expiry);
            assert_eq!(&wrapped[4..6], &[version, CONSUMER_OFFSETS_LINKED_VERSION]);
            // An expiry record never wraps the reservation of version 14.
            let expected = if reservation.is_some_and(|reserved| reserved.sealed_start.is_some()) {
                Err(ConsumerOffsetsWireError::InvalidAppendReservation)
            } else {
                Ok((
                    wire.clone(),
                    TransferProofs {
                        anchors: Vec::new(),
                        local_expiry: Some(expiry),
                        sealed_tail: false,
                    },
                ))
            };
            assert_eq!(ConsumerOffsetsWire::decode_with_proofs(&wrapped), expected);
            let mut unknown = wrapped;
            unknown[5] = CONSUMER_OFFSETS_LINKED_VERSION + 1;
            assert_eq!(
                ConsumerOffsetsWire::decode(&resealed(unknown)),
                Err(ConsumerOffsetsWireError::UnsupportedVersion { version: 19 })
            );
        }
        let mut unknown = v15;
        unknown[5] = CONSUMER_OFFSETS_LINKED_VERSION + 1;
        assert_eq!(
            ConsumerOffsetsWire::decode(&resealed(unknown)),
            Err(ConsumerOffsetsWireError::UnsupportedVersion { version: 19 })
        );
    }
}

#[test]
fn given_entry_in_every_section_when_encoded_should_match_the_version_pins() {
    // Nothing else fails when a layout changes and its version bump is
    // forgotten, and a peer on another release then reads the artifact out
    // of place. One entry per section makes each length cover the header,
    // every count field and every entry stride. Changing a length is the
    // reminder to change its version.
    const WITHOUT_EXTERNAL_LEN: usize = 602;
    const WITH_EXTERNAL_LEN: usize = 614;
    const WITH_LINK_GENERATION_LEN: usize = 635;

    const INCARNATION: u64 = 1;
    let with_external = ConsumerOffsetsWire {
        link_generations: Vec::new(),
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        required_metadata_frontier: 3,
        prepare_checksum: Some(1),
        checkpoint_prepare: Vec::new(),
        next_offset: 0,
        reserved_append_offset: None,
        emptied_at: 0,
        consumers: vec![(1, 0)],
        groups: vec![(1, 0)],
        external_groups: vec![(1, 0)],
        dedup: vec![dedup_entry(1, 0, 0)],
        owners: vec![InstalledConsumerGroupOwner {
            installation: InstallConsumerGroupOwnerRequest {
                incarnation: INCARNATION,
                group_id: 1,
                owner: ConsumerGroupOwner {
                    client_id: 1,
                    session: 1,
                    generation: 1,
                },
                metadata_op: 2,
            },
            partition_op: 1,
        }],
        history_transition: Some(InstalledPartitionHistory {
            transition: TransitionPartitionHistoryRequest {
                incarnation: INCARNATION,
                metadata_op: 3,
            },
            partition_op: 2,
        }),
        owner_retirement: Some(RetireConsumerGroupOwnersRequest {
            incarnation: INCARNATION,
            metadata_op: 3,
            next_group_id: 2,
            live_group_ids: vec![1],
        }),
        retirement_paid_through: 0,
        producers: vec![producer_entry(1, &[(0, 2, 7)])],
        machines: None,
    };
    let without_external = ConsumerOffsetsWire {
        external_groups: Vec::new(),
        ..with_external.clone()
    };

    let with_link_generation = ConsumerOffsetsWire {
        link_generations: vec![(
            1,
            LinkGeneration {
                revision: 1,
                view: 1,
            },
        )],
        ..with_external.clone()
    };

    for (wire, version, len) in [
        (
            &without_external,
            CONSUMER_OFFSETS_VERSION,
            WITHOUT_EXTERNAL_LEN,
        ),
        (&with_external, CONSUMER_OFFSETS_VERSION, WITH_EXTERNAL_LEN),
        (
            &with_link_generation,
            CONSUMER_OFFSETS_LINKED_VERSION,
            WITH_LINK_GENERATION_LEN,
        ),
    ] {
        let encoded = wire.encode();
        assert_eq!(
            (encoded[CONSUMER_OFFSETS_MAGIC.len()], encoded.len()),
            (version, len),
            "a consumer-offsets layout changed; bump its version with it"
        );
    }
    assert_eq!(
        (CONSUMER_OFFSETS_VERSION, CONSUMER_OFFSETS_LINKED_VERSION),
        (9, 18),
        "a consumer-offsets version moved; confirm its layout moved with it"
    );
}

/// Legacy artifacts omit session-qualified receipts and cannot restore retry protection.
#[test]
fn given_server_0_9_0_artifact_when_decoded_should_reject() {
    let wire = ConsumerOffsetsWire {
        producers: Vec::new(),
        prepare_checksum: Some(u128::MAX - 7),
        checkpoint_prepare: vec![1, 2, 3],
        ..table()
    };
    let mut released = Vec::new();
    released.extend_from_slice(&CONSUMER_OFFSETS_MAGIC);
    released.push(1);
    // 0.9.0 wrote its purge generation here.
    released.extend_from_slice(&0u64.to_le_bytes());
    released.extend_from_slice(&wire.next_offset.to_le_bytes());
    for count in [wire.consumers.len(), wire.groups.len(), wire.dedup.len()] {
        released.extend_from_slice(&u32::try_from(count).unwrap().to_le_bytes());
    }
    for (id, offset) in wire.consumers.iter().chain(&wire.groups) {
        released.extend_from_slice(&id.to_le_bytes());
        released.extend_from_slice(&offset.to_le_bytes());
    }
    for entry in &wire.dedup {
        released.extend_from_slice(&entry.client.to_le_bytes());
        released.extend_from_slice(&entry.watermark.to_le_bytes());
        released.extend_from_slice(&entry.latest_commit.to_le_bytes());
        released.extend_from_slice(&entry.user_id.to_le_bytes());
        released.extend_from_slice(&entry.committed_window.to_le_bytes());
    }
    released.push(1);
    released.extend_from_slice(&wire.prepare_checksum.unwrap().to_le_bytes());
    released.extend_from_slice(
        &u32::try_from(wire.checkpoint_prepare.len())
            .unwrap()
            .to_le_bytes(),
    );
    released.extend_from_slice(&wire.checkpoint_prepare);
    let trailer = state_artifact_checksum(&released);
    released.extend_from_slice(&trailer.to_le_bytes());

    assert_eq!(
        ConsumerOffsetsWire::decode(&released),
        Err(ConsumerOffsetsWireError::UnsupportedVersion { version: 1 })
    );
}

#[test]
fn given_external_groups_when_encoded_should_round_trip() {
    let wire = ConsumerOffsetsWire {
        producers: Vec::new(),
        external_groups: vec![(2, 0), (9, 1 << 40)],
        ..table()
    };

    assert_eq!(ConsumerOffsetsWire::decode(&wire.encode()), Ok(wire));
}

#[test]
fn given_foreign_magic_when_decoded_should_reject() {
    let mut wrong = table().encode();
    // Rewrite the magic and re-seal so only the magic check can fire.
    wrong[0] = b'X';
    let content_len = wrong.len() - size_of::<u64>();
    let trailer = state_artifact_checksum(&wrong[..content_len]);
    wrong[content_len..].copy_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&wrong),
        Err(ConsumerOffsetsWireError::BadMagic)
    );
}

#[test]
fn given_unordered_dedup_clients_when_decoded_should_reject() {
    let unordered = ConsumerOffsetsWire {
        link_generations: Vec::new(),
        producers: Vec::new(),
        owner_retirement: None,
        owners: Vec::new(),
        history_transition: None,
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        required_metadata_frontier: 0,
        prepare_checksum: None,
        checkpoint_prepare: Vec::new(),
        next_offset: 0,
        reserved_append_offset: None,
        emptied_at: 0,
        consumers: Vec::new(),
        groups: Vec::new(),
        external_groups: Vec::new(),
        dedup: vec![dedup_entry(9, 1, 1), dedup_entry(4, 2, 2)],
        retirement_paid_through: 0,
        machines: None,
    };
    assert_eq!(
        ConsumerOffsetsWire::decode(&unordered.encode()),
        Err(ConsumerOffsetsWireError::NonAscendingClient { client: 4 })
    );
}

#[test]
fn given_reserved_client_in_dedup_when_decoded_should_reject() {
    let reserved = ConsumerOffsetsWire {
        link_generations: Vec::new(),
        producers: Vec::new(),
        owner_retirement: None,
        owners: Vec::new(),
        history_transition: None,
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        required_metadata_frontier: 0,
        prepare_checksum: None,
        checkpoint_prepare: Vec::new(),
        next_offset: 0,
        reserved_append_offset: None,
        emptied_at: 0,
        consumers: Vec::new(),
        groups: Vec::new(),
        external_groups: Vec::new(),
        dedup: vec![dedup_entry(0, 1, 1), dedup_entry(4, 2, 2)],
        retirement_paid_through: 0,
        machines: None,
    };
    assert_eq!(
        ConsumerOffsetsWire::decode(&reserved.encode()),
        Err(ConsumerOffsetsWireError::ReservedClient)
    );
}

#[test]
fn given_unknown_artifact_formats_when_decoded_should_reject() {
    for magic in [b"BAD1", b"ICO9"] {
        let mut bytes = table().encode();
        bytes[..4].copy_from_slice(magic);
        let length = bytes.len() - 8;
        let checksum = state_artifact_checksum(&bytes[..length]);
        bytes[length..].copy_from_slice(&checksum.to_le_bytes());
        assert_eq!(
            ConsumerOffsetsWire::decode(&bytes),
            Err(ConsumerOffsetsWireError::BadMagic)
        );
    }
}

#[test]
fn given_dedup_count_past_ceiling_when_decoded_should_reject_before_allocating() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&CONSUMER_OFFSETS_MAGIC);
    bytes.push(CONSUMER_OFFSETS_VERSION);
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&(u32::try_from(CLIENTS_TABLE_SLOT_MAX).unwrap()).to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&(CONSUMER_OFFSETS_ENTRIES_MAX + 1).to_le_bytes());
    let trailer = state_artifact_checksum(&bytes);
    bytes.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&bytes),
        Err(ConsumerOffsetsWireError::TooManyEntries {
            section: "dedup",
            count: CONSUMER_OFFSETS_ENTRIES_MAX + 1,
            max: u32::try_from(CLIENTS_TABLE_SLOT_MAX).unwrap(),
        })
    );
}

#[test]
fn given_dedup_count_exceeding_bytes_when_decoded_should_reject_as_truncated() {
    // Under the ceiling but past the bytes present: the stride guard is
    // what stops a ~30 byte artifact reserving megabytes.
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&CONSUMER_OFFSETS_MAGIC);
    bytes.push(CONSUMER_OFFSETS_VERSION);
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&(u32::try_from(CLIENTS_TABLE_SLOT_MAX).unwrap()).to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&1_000u32.to_le_bytes());
    let trailer = state_artifact_checksum(&bytes);
    bytes.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&bytes),
        Err(ConsumerOffsetsWireError::Truncated)
    );
}

#[test]
fn given_count_past_ceiling_when_decoded_should_reject_before_allocating() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&CONSUMER_OFFSETS_MAGIC);
    bytes.push(CONSUMER_OFFSETS_VERSION);
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&(u32::try_from(CLIENTS_TABLE_SLOT_MAX).unwrap()).to_le_bytes());
    bytes.extend_from_slice(&(CONSUMER_OFFSETS_ENTRIES_MAX + 1).to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    let trailer = state_artifact_checksum(&bytes);
    bytes.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&bytes),
        Err(ConsumerOffsetsWireError::TooManyEntries {
            section: "consumers",
            count: CONSUMER_OFFSETS_ENTRIES_MAX + 1,
            max: CONSUMER_OFFSETS_ENTRIES_MAX,
        })
    );
}

#[test]
fn given_owner_count_past_ceiling_when_decoded_should_reject_before_allocating() {
    let mut bytes = Vec::new();
    bytes.extend_from_slice(&CONSUMER_OFFSETS_MAGIC);
    bytes.push(CONSUMER_OFFSETS_VERSION);
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&0u64.to_le_bytes());
    bytes.extend_from_slice(&(u32::try_from(CLIENTS_TABLE_SLOT_MAX).unwrap()).to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&0u32.to_le_bytes());
    bytes.extend_from_slice(&(CONSUMER_OFFSETS_ENTRIES_MAX + 1).to_le_bytes());
    let trailer = state_artifact_checksum(&bytes);
    bytes.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&bytes),
        Err(ConsumerOffsetsWireError::TooManyEntries {
            section: "owners",
            count: CONSUMER_OFFSETS_ENTRIES_MAX + 1,
            max: CONSUMER_OFFSETS_ENTRIES_MAX,
        })
    );
}

#[test]
fn given_duplicate_or_unordered_ids_when_decoded_should_reject() {
    let duplicate = ConsumerOffsetsWire {
        link_generations: Vec::new(),
        producers: Vec::new(),
        owner_retirement: None,
        owners: Vec::new(),
        history_transition: None,
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        required_metadata_frontier: 0,
        prepare_checksum: None,
        checkpoint_prepare: Vec::new(),
        next_offset: 0,
        reserved_append_offset: None,
        emptied_at: 0,
        consumers: vec![(5, 1), (5, 2)],
        groups: Vec::new(),
        external_groups: Vec::new(),
        dedup: Vec::new(),
        retirement_paid_through: 0,
        machines: None,
    };
    assert_eq!(
        ConsumerOffsetsWire::decode(&duplicate.encode()),
        Err(ConsumerOffsetsWireError::NonAscendingId {
            section: "consumers",
            id: 5,
        })
    );
    let unordered = ConsumerOffsetsWire {
        link_generations: Vec::new(),
        producers: Vec::new(),
        owner_retirement: None,
        owners: Vec::new(),
        history_transition: None,
        dedup_capacity: consensus::CLIENTS_TABLE_MAX,
        required_metadata_frontier: 0,
        prepare_checksum: None,
        checkpoint_prepare: Vec::new(),
        next_offset: 0,
        reserved_append_offset: None,
        emptied_at: 0,
        consumers: Vec::new(),
        groups: vec![(9, 1), (4, 2)],
        external_groups: Vec::new(),
        dedup: Vec::new(),
        retirement_paid_through: 0,
        machines: None,
    };
    assert_eq!(
        ConsumerOffsetsWire::decode(&unordered.encode()),
        Err(ConsumerOffsetsWireError::NonAscendingId {
            section: "groups",
            id: 4,
        })
    );
}

#[test]
fn given_trailing_bytes_when_decoded_should_reject() {
    let with_machines = ConsumerOffsetsWire {
        machines: Some(StateMachineSnapshot::default()),
        ..table()
    };
    let mut padded = with_machines.encode();
    let content_len = padded.len() - size_of::<u64>();
    padded.truncate(content_len);
    padded.push(0);
    let trailer = state_artifact_checksum(&padded);
    padded.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&padded),
        Err(ConsumerOffsetsWireError::TrailingBytes { extra: 1 }),
        "bytes past the last section must fail closed"
    );

    // Without machines the optional tail starts there, so a short tail is
    // a truncated machine section, which fails closed as well.
    let mut padded = table().encode();
    let content_len = padded.len() - size_of::<u64>();
    padded.truncate(content_len);
    padded.push(0);
    let trailer = state_artifact_checksum(&padded);
    padded.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&padded),
        Err(ConsumerOffsetsWireError::Truncated)
    );
}

#[test]
fn given_an_artifact_without_paid_through_when_decoded_should_read_it_as_zero() {
    let paid = ConsumerOffsetsWire {
        retirement_paid_through: 9,
        ..table()
    };
    let encoded = paid.encode();
    assert_eq!(ConsumerOffsetsWire::decode(&encoded), Ok(paid));
    // Version 8 builds from before retirement debt end at the prepare.
    let content_end = encoded.len() - 2 * size_of::<u64>() - size_of::<u32>();
    let mut legacy = encoded[..content_end].to_vec();
    legacy[CONSUMER_OFFSETS_MAGIC.len()] = 8;
    let trailer = state_artifact_checksum(&legacy);
    legacy.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(ConsumerOffsetsWire::decode(&legacy), Ok(table()));
}

#[test]
fn given_offset_count_above_transfer_ceiling_when_validated_should_reject() {
    assert!(validate_consumer_offset_transfer_count(ConsumerKind::Consumer, 4, 4).is_ok());
    assert!(matches!(
        validate_consumer_offset_transfer_count(ConsumerKind::ConsumerGroup, 5, 4),
        Err(PartitionTransferUnavailable::ConsumerOffsetsTooLarge {
            kind: ConsumerKind::ConsumerGroup,
            count: 5,
            max: 4,
        })
    ));
    let error = validate_consumer_offset_transfer_count(ConsumerKind::Consumer, 5, 4)
        .expect_err("count above ceiling");
    assert!(
        !error.transient(),
        "an artifact that cannot fit the decoder will not heal by retrying"
    );
}

#[test]
fn given_producers_when_encoded_should_round_trip() {
    let wire = ConsumerOffsetsWire {
        producers: vec![
            producer_entry(4, &[(0, 2, 10)]),
            producer_entry(9, &[(0, 0, 11), (1, 4, 12)]),
        ],
        ..table()
    };

    assert_eq!(ConsumerOffsetsWire::decode(&wire.encode()), Ok(wire));
}

#[test]
fn given_a_malformed_producer_entry_when_decoded_should_reject_it() {
    let one = [(0, 0, 1)];
    let mut epoch_over_max = producer_entry(1, &one);
    epoch_over_max.1.epoch = BatchProducer::EPOCH_MAX + 1;
    let cases = [
        vec![producer_entry(2, &one), producer_entry(2, &one)],
        vec![producer_entry(3, &one), producer_entry(2, &one)],
        vec![producer_entry(1, &[])],
        vec![producer_entry(BatchProducer::PRODUCER_ID_MAX + 1, &one)],
        vec![epoch_over_max],
        vec![producer_entry(
            1,
            &[(BatchProducer::SEQUENCE_MAX + 1, 0, 1)],
        )],
    ];
    for producers in cases {
        let wire = ConsumerOffsetsWire {
            producers: producers.clone(),
            ..table()
        };
        assert_eq!(
            ConsumerOffsetsWire::decode(&wire.encode()),
            Err(ConsumerOffsetsWireError::InvalidProducer),
            "{producers:?}"
        );
    }
}

/// A writer with a wider window stores more batches, and the decoder keeps
/// the newest.
#[test]
fn given_more_batches_than_the_window_when_decoded_should_keep_the_newest() {
    let newest: Vec<(u32, u32, u64)> = (1..=PRODUCER_BATCHES_RETAINED)
        .map(|batch| {
            let sequence = u32::try_from(batch).unwrap();
            (sequence, sequence, u64::from(sequence))
        })
        .collect();
    let kept = ConsumerOffsetsWire {
        producers: vec![producer_entry(1, &newest)],
        ..table()
    };
    let encoded = kept.encode();
    // An entry cannot hold one batch more, so the older batch goes in on the wire.
    let content_len = encoded.len() - size_of::<u64>();
    let batches_at = content_len - PRODUCER_BATCHES_RETAINED * PRODUCER_BATCH_LEN;
    let mut wider = encoded[..batches_at].to_vec();
    wider[batches_at - 1] += 1;
    wider.extend_from_slice(&[0; PRODUCER_BATCH_LEN]);
    wider.extend_from_slice(&encoded[batches_at..content_len]);
    let trailer = state_artifact_checksum(&wider);
    wider.extend_from_slice(&trailer.to_le_bytes());

    assert_eq!(ConsumerOffsetsWire::decode(&wider), Ok(kept));
}

/// Version 8 ends at the paid-through op, and its builds kept no
/// producers.
#[test]
fn given_version_8_offsets_artifact_when_decoded_should_read_no_producers() {
    const RELEASED_VERSION: u8 = 8;
    let paid = ConsumerOffsetsWire {
        retirement_paid_through: 9,
        ..table()
    };
    let encoded = paid.encode();
    let content_end = encoded.len() - size_of::<u64>() - size_of::<u32>();
    let mut released = encoded[..content_end].to_vec();
    released[CONSUMER_OFFSETS_MAGIC.len()] = RELEASED_VERSION;
    let trailer = state_artifact_checksum(&released);
    released.extend_from_slice(&trailer.to_le_bytes());

    assert_eq!(ConsumerOffsetsWire::decode(&released), Ok(paid));
}

#[test]
fn given_machines_when_round_tripping_should_keep_their_snapshot() {
    let wire = ConsumerOffsetsWire {
        machines: Some(StateMachineSnapshot::from_parts(
            12,
            &[
                (crate::state_machine::MachineId(1), b"floor"),
                (crate::state_machine::MachineId(3), b""),
            ],
        )),
        ..table()
    };
    let encoded = wire.encode();
    let snapshot_len = wire.machines.as_ref().unwrap().encoded_size();
    assert_eq!(
        encoded.len(),
        table().encode().len() + size_of::<u32>() + snapshot_len,
        "machines only append their own section to the version 9 layout"
    );
    assert_eq!(encoded[CONSUMER_OFFSETS_MAGIC.len()], 9);
    assert_eq!(ConsumerOffsetsWire::decode(&encoded), Ok(wire));

    let mut damaged = table().encode();
    let content_len = damaged.len() - size_of::<u64>();
    damaged.truncate(content_len);
    damaged.extend_from_slice(&3u32.to_le_bytes());
    damaged.extend_from_slice(&[1, 2, 3]);
    let trailer = state_artifact_checksum(&damaged);
    damaged.extend_from_slice(&trailer.to_le_bytes());
    assert_eq!(
        ConsumerOffsetsWire::decode(&damaged),
        Err(ConsumerOffsetsWireError::InvalidStateMachines(
            SnapshotDecodeError::Truncated
        ))
    );
}

/// The chain describes the refused history, so it is fenced with the segments
/// rather than left to describe the rebuild.
#[compio::test]
async fn given_a_chain_when_quarantining_should_move_it_with_the_segment_files() {
    let root = tempfile::tempdir().unwrap();
    let directory = root.path().join("partition");
    std::fs::create_dir(&directory).unwrap();
    let files = [
        "00000000000000000000.log",
        CHAIN_FILE,
        LOCAL_EXPIRY_FILE,
        EXPIRY_RESERVATION_FILE,
    ];
    for name in files {
        std::fs::write(directory.join(name), name).unwrap();
    }
    let link = "00000000000000000001.log";
    let missing = Path::new("missing");
    std::os::unix::fs::symlink(missing, directory.join(link)).unwrap();

    let fenced = quarantine_partition_files(&directory.to_string_lossy(), None)
        .await
        .unwrap();

    for name in files {
        assert!(!directory.join(name).exists());
        assert_eq!(
            std::fs::read(Path::new(&fenced).join(name)).unwrap(),
            name.as_bytes()
        );
    }
    assert!(!directory.join(link).is_symlink());
    assert_eq!(
        std::fs::read_link(Path::new(&fenced).join(link)).unwrap(),
        missing
    );
}
