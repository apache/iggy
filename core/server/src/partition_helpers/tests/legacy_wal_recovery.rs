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
use crate::boot::inspect_fixture_wal;
use crate::server_error::RefusalReason;
use iggy_binary_protocol::batch::BatchHeader;
use iggy_binary_protocol::linked::LinkedStart;
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::{AckLevel, WireConsumer, WireIdentifier};
use journal::PartitionPrepareJournal;
use journal::partition_journal::{FRONTIER_FILE_NAME, SegmentBodies};
use partitions::release_activation::InitializedReleaseFloor;
use partitions::segment_chain::{self, ChainRecord, HashSource, SegmentRecord};
use partitions::{SegmentInspectionError, SegmentRepair};
use server_common::disk_io::{DiskIo, direct_test_supported};
use std::collections::BTreeMap;
use std::os::unix::fs::MetadataExt;

const NAMESPACE: IggyNamespace = match IggyNamespace::try_new(1, 1, 0) {
    Some(namespace) => namespace,
    None => unreachable!(),
};

async fn load_solo(
    config: &ServerConfig,
    runtime: TopicRuntimeOptions,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    load_replicas(config, runtime, 1).await
}

async fn load_replicas(
    config: &ServerConfig,
    runtime: TopicRuntimeOptions,
    replicas: u8,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    load_with_stats(config, runtime, replicas, Arc::default(), None).await
}

async fn load_with_stats(
    config: &ServerConfig,
    runtime: TopicRuntimeOptions,
    replicas: u8,
    partition_stats: Arc<PartitionStats>,
    release_floor: Option<PartitionReleaseFloor>,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    let metadata = Partition::new(0, NAMESPACE.inner(), IggyTimestamp::now(), 0, 0);
    Box::pin(load_partition(
        PartitionLoad {
            config,
            dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
            namespace: NAMESPACE,
            partition_stats,
            release_floor,
            partition_metadata: &metadata,
            peer_prefix: None,
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        &solo_partitions_config(config),
        ReplicaSet::all(replicas),
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
    ))
    .await
}

async fn legacy_reservation(config: &ServerConfig, reserved: u64) -> PathBuf {
    let directory = config.get_partition_path(1, 1, 0);
    let (store, _) = open_partition_superblock(&directory, solo_identity(), 0)
        .await
        .unwrap();
    store
        .write(&reserved_solo_state(reserved).to_bytes())
        .await
        .unwrap();
    drop(store);
    let partition = Box::pin(build_solo_partition(config)).await.unwrap();
    let max_size = partition.log.active_segment().max_size.as_bytes_u64();
    drop(partition);

    let path = Path::new(&directory).join("prepares-0");
    std::fs::remove_dir_all(&path).unwrap();
    let mut wal = PartitionPrepareJournal::open(&path, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    wal.enable_segment_storage(
        SegmentPosition {
            start_offset: reserved,
            next_offset: reserved,
            ..Default::default()
        },
        max_size,
        None,
    )
    .await
    .unwrap();
    assert_eq!(wal.checkpoint_op(), 0);
    assert_eq!(wal.head(), 0);
    assert!(!wal.segment_checkpoint_is_reserved());
    path
}

#[compio::test]
async fn given_an_unmarked_empty_genesis_reservation_when_reopening_should_only_restore_minting() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let reserved = 65_537;
    let wal = legacy_reservation(&config, reserved).await;

    for _ in 0..2 {
        let mut loaded = Box::pin(load_solo(&config, TopicRuntimeOptions::default()))
            .await
            .unwrap();
        assert_eq!(loaded.log.active_segment().start_offset, reserved);
        assert_eq!(loaded.mint_frontier(), reserved);
        assert_eq!(loaded.offset_frontier(), 0);
        assert_eq!(loaded.handover_append_reservation(), Some(reserved));
        let offer = Box::pin(loaded.state_transfer_offer(&solo_partitions_config(&config)))
            .await
            .unwrap();
        assert_eq!(offer.commit_op, 0);
        assert!(offer.segments.is_empty());
        assert_eq!(
            offer.offsets.1[4],
            partitions::state_transfer::CONSUMER_OFFSETS_RESERVATION_VERSION
        );
    }
    assert_eq!(
        recorded_reservation(&config.get_partition_path(1, 1, 0)).await,
        reserved
    );

    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    journal
        .append(send_prepare(&config, 1, 0, reserved).into_frozen())
        .await
        .unwrap();
    assert_eq!(journal.checkpoint_op(), 0);
    drop(journal);
    let mut loaded = Box::pin(load_solo(&config, TopicRuntimeOptions::default()))
        .await
        .unwrap();
    let paths = solo_partitions_config(&config);
    assert!(
        Box::pin(loaded.flush_committed_messages(&paths))
            .await
            .unwrap()
    );
    assert_eq!(loaded.offset_frontier(), reserved + 1);
    assert_eq!(loaded.log.active_segment().end_offset, reserved);
}

#[compio::test]
async fn given_an_offset_only_checkpoint_on_an_unmarked_reservation_when_reopening_should_only_restore_minting()
 {
    const RESERVED: u64 = 65_537;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let wal = legacy_reservation(&config, RESERVED).await;
    let runtime = TopicRuntimeOptions::default();
    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    journal
        .append(
            control_prepare(
                &config,
                1,
                Operation::StoreConsumerOffset,
                0,
                &store_offset_body(),
            )
            .into_frozen(),
        )
        .await
        .unwrap();
    let frontier = wal.join(FRONTIER_FILE_NAME);
    let before = std::fs::read(&frontier).unwrap();
    assert_eq!(
        journal
            .mark_reserved_checkpoint(RESERVED)
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(std::fs::read(&frontier).unwrap(), before);
    write_receipt_checkpoint(&wal, &config, NAMESPACE, 1, 0);
    journal.checkpoint(1).await.unwrap();
    let before = std::fs::read(&frontier).unwrap();
    assert_eq!(
        journal
            .mark_reserved_checkpoint(RESERVED + 1)
            .await
            .unwrap_err()
            .kind(),
        std::io::ErrorKind::InvalidData
    );
    assert_eq!(std::fs::read(&frontier).unwrap(), before);
    assert!(!journal.segment_checkpoint_is_reserved());
    drop(journal);

    for _ in 0..2 {
        let (_, committed) = Box::pin(inspect_sealed_checkpoint(&config, runtime, 1))
            .await
            .unwrap();
        assert_eq!(committed, None);
        let loaded = Box::pin(load_solo(&config, runtime)).await.unwrap();
        assert_eq!(loaded.offset_frontier(), 0);
        assert_eq!(loaded.mint_frontier(), RESERVED);
        assert_eq!(loaded.handover_append_reservation(), Some(RESERVED));
        assert_eq!(loaded.log.active_segment().start_offset, RESERVED);
    }
}

#[compio::test]
async fn given_only_a_retained_send_when_marking_a_legacy_reservation_should_keep_its_frontier() {
    const RESERVED: u64 = 100;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    let wal = legacy_reservation(&config, RESERVED).await;
    let runtime = TopicRuntimeOptions::default();
    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let cursor = journal.segment_checkpoint().unwrap();
    let send = send_prepare(&config, 1, 0, 0);
    let checksum = send.header().checksum;
    let body = send.body().to_vec();
    // Only the checkpoint prepare still identifies the trimmed message.
    journal
        .reset_with_segment_checkpoint(
            1,
            Some(checksum),
            Some(send.into_frozen()),
            cursor,
            runtime.effective_segment_size().as_bytes_u64(),
            runtime.effective_segment_max_age(),
            SegmentBodies::Whole,
        )
        .await
        .unwrap();
    journal.certify_log_view(0, 1, checksum).await.unwrap();
    write_receipt_checkpoint(&wal, &config, NAMESPACE, 1, 0);
    assert!(!journal.segment_checkpoint_is_reserved());
    drop(journal);

    for _ in 0..2 {
        let loaded = Box::pin(load_solo(&config, runtime)).await.unwrap();
        assert_eq!(loaded.offset_frontier(), 1);
        assert_eq!(loaded.handover_append_reservation(), Some(RESERVED));
        drop(loaded);
        let (_, state) = open_partition_superblock(&directory, solo_identity(), 0)
            .await
            .unwrap();
        assert_eq!(state.unwrap().offset_frontier, 1);
        let journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
            .await
            .unwrap();
        assert!(journal.segment_checkpoint_is_reserved());
        assert_eq!(journal.segment_checkpoint(), Some(cursor));
        let retained = journal.prepares().await.unwrap();
        assert_eq!(retained.len(), 1);
        assert_eq!(retained[0].body(), body.as_slice());
    }
}

struct SealedCheckpoint {
    wal: PathBuf,
    checkpoint: SegmentPosition,
    checksum: u128,
    runtime: TopicRuntimeOptions,
    body: Vec<u8>,
}

enum Seal {
    Local,
    Remote,
    WrongDigest,
    Foreign,
}

async fn sealed_checkpoint(config: &ServerConfig, seal: Seal) -> SealedCheckpoint {
    sealed_checkpoint_with_layout(config, seal, 1, None).await
}

async fn sealed_checkpoint_with_layout(
    config: &ServerConfig,
    seal: Seal,
    replicas: u8,
    segment_size: Option<IggyByteSize>,
) -> SealedCheckpoint {
    sealed_checkpoint_with_options(
        config,
        seal,
        replicas,
        TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            tiered_storage: true,
            preallocate_segments: Some(false),
            segment_size,
            ..Default::default()
        },
    )
    .await
}

async fn fresh_wal(config: &ServerConfig, replicas: u8, runtime: TopicRuntimeOptions) -> PathBuf {
    let dates = StorageDates::read(&config.get_system_path()).await.unwrap();
    drop(
        Box::pin(build_partition_fresh(
            config,
            dates,
            &solo_partitions_config(config),
            FreshPartition {
                namespace: NAMESPACE,
                stats: Arc::new(PartitionStats::default()),
                created_revision: 0,
                created_op: 0,
                created_at_us: 0,
                runtime_options: runtime.into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
            ReplicaSet::all(replicas),
            0,
            Rc::new(IggyMessageBus::new(0)),
        ))
        .await
        .unwrap(),
    );
    Path::new(&config.get_partition_path(1, 1, 0)).join("prepares-0")
}

#[compio::test]
async fn given_a_persisted_singleton_when_reopening_should_checkpoint_the_replayed_tail() {
    for mode in [DiskIo::Buffered, DiskIo::Direct] {
        Box::pin(check_recovered_tail(mode)).await;
    }
}

async fn check_recovered_tail(mode: DiskIo) {
    let root = tempfile::tempdir().unwrap();
    if mode == DiskIo::Direct && !direct_test_supported(root.path()).await {
        return;
    }
    let mut config = solo_config(&root);
    config.partition.disk_io = mode;
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        preallocate_segments: Some(false),
        ..Default::default()
    };
    let wal = Box::pin(fresh_wal(&config, 1, runtime)).await;
    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let mut expected = Vec::new();
    let mut parent = 0;
    for op in 1..=3 {
        let prepare = send_prepare(&config, op, parent, op - 1);
        expected.extend_from_slice(prepare.body());
        parent = prepare.header().checksum;
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    assert_eq!(journal.checkpoint_op(), 0);
    drop(journal);

    let floor = PartitionReleaseFloor::Initialized(InitializedReleaseFloor {
        generation: 1,
        published_op: 2,
        namespace: NAMESPACE.inner(),
        incarnation: 0,
        level: 2,
    });
    for _ in 0..2 {
        let mut partition = Box::pin(load_with_stats(
            &config,
            runtime,
            1,
            Arc::default(),
            Some(floor),
        ))
        .await
        .unwrap();
        partition.enforce_release_floor(floor);
        assert!(!partition.requires_state_transfer(), "{mode:?}");
        assert_eq!(partition.consensus().commit_min(), 3);
        assert_eq!(partition.offset_frontier(), 3);
        assert_eq!(partition.log.segments().len(), 1);
        let mounted = solo_partitions(&config);
        mounted.try_insert(NAMESPACE, partition).unwrap();
        mounted.settle(&NAMESPACE, None);
        assert_eq!(mounted.gauge_sums().poll_window_bytes, 0, "{mode:?}");
        drop(mounted);
        let journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
            .await
            .unwrap();
        assert_eq!(journal.checkpoint_op(), 3);
        assert_eq!(journal.checkpoint_checksum(), Some(parent));
        assert_eq!(journal.segment_checkpoint().unwrap().next_offset, 3);
        assert_eq!(
            std::fs::read(solo_partitions_config(&config).get_messages_path(1, 1, 0, 0)).unwrap(),
            expected
        );
    }
}

#[compio::test]
async fn given_a_failed_recovery_checkpoint_when_retrying_should_count_the_partition_once() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        preallocate_segments: Some(false),
        ..Default::default()
    };
    let wal = Box::pin(fresh_wal(&config, 1, runtime)).await;
    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let prepare = send_prepare(&config, 1, 0, 0);
    let bytes = prepare.body().len() as u64;
    journal.append(prepare.into_frozen()).await.unwrap();
    drop(journal);

    // Fail the receipt rename after the recovered send has updated the counters.
    let receipt = wal.join("receipts-1.checkpoint");
    std::fs::create_dir(&receipt).unwrap();
    let stats = Arc::new(PartitionStats::default());
    let failed = Box::pin(load_with_stats(
        &config,
        runtime,
        1,
        Arc::clone(&stats),
        None,
    ))
    .await;
    assert!(
        matches!(failed, Err(ServerError::Iggy(error)) if matches!(*error, IggyError::CannotSyncFile))
    );
    assert_eq!(stats.segments_count_inconsistent(), 0);
    assert_eq!(stats.messages_count_inconsistent(), 0);
    assert_eq!(stats.size_bytes_inconsistent(), 0);

    std::fs::remove_dir(receipt).unwrap();
    let loaded = Box::pin(load_with_stats(
        &config,
        runtime,
        1,
        Arc::clone(&stats),
        None,
    ))
    .await
    .unwrap();
    assert_eq!(loaded.offset_frontier(), 1);
    assert_eq!(stats.segments_count_inconsistent(), 1);
    assert_eq!(stats.messages_count_inconsistent(), 1);
    assert_eq!(stats.size_bytes_inconsistent(), bytes);
}

#[compio::test]
async fn given_a_persisted_replica_when_reopening_should_leave_an_uncommitted_tail_rewindable() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        ..Default::default()
    };
    let wal = Box::pin(fresh_wal(&config, REPLICAS, runtime)).await;
    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let prepare = send_prepare(&config, 1, 0, 0);
    journal.append(prepare.into_frozen()).await.unwrap();
    drop(journal);
    let partition = Box::pin(load_replicas(&config, runtime, REPLICAS))
        .await
        .unwrap();
    assert_eq!(partition.consensus().commit_min(), 0);
    drop(partition);

    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.head(), 1);
    assert_eq!(journal.checkpoint_op(), 0);
    journal.truncate_from(1).await.unwrap();
    assert_eq!(journal.head(), 0);
}

async fn sealed_checkpoint_with_options(
    config: &ServerConfig,
    seal: Seal,
    replicas: u8,
    runtime: TopicRuntimeOptions,
) -> SealedCheckpoint {
    let wal = Box::pin(fresh_wal(config, replicas, runtime)).await;
    let directory = config.get_partition_path(1, 1, 0);
    let prepare = send_prepare(config, 1, 0, 0);
    let body = prepare.body().to_vec();
    let checksum = prepare.header().checksum;
    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    journal.append(prepare.into_frozen()).await.unwrap();
    write_receipt_checkpoint(&wal, config, NAMESPACE, 1, 1);
    journal.checkpoint(1).await.unwrap();
    let checkpoint = journal.segment_checkpoint().unwrap();
    assert_eq!(
        (
            checkpoint.start_offset,
            checkpoint.length,
            checkpoint.next_offset
        ),
        (0, body.len() as u64, 1)
    );
    let hashes = segment_chain::hash_segment_file(
        &solo_partitions_config(config).get_messages_path(1, 1, 0, 0),
        checkpoint.length,
        config.partition.disk_io,
    )
    .await
    .unwrap();
    let record = SegmentRecord {
        start_offset: 0,
        end_offset: 0,
        start_timestamp: 0,
        end_timestamp: 0,
        max_timestamp: 0,
        size: body.len() as u64,
        incarnation: u64::from(matches!(seal, Seal::Foreign)),
        hash: if matches!(seal, Seal::WrongDigest) {
            [0; 32]
        } else {
            hashes.blake3
        },
        crc32c: hashes.crc32c,
        source: HashSource::CommitPath,
        starts_after_gap: false,
    };
    let record = if matches!(seal, Seal::Remote) {
        ChainRecord::Remote(record)
    } else {
        ChainRecord::Sealed(record)
    };
    write_seal(&directory, record).await;
    SealedCheckpoint {
        wal,
        checkpoint,
        checksum,
        runtime: TopicRuntimeOptions {
            long_term_log: matches!(seal, Seal::Foreign),
            ..runtime
        },
        body,
    }
}

async fn write_seal(directory: &str, record: ChainRecord) {
    if segment_chain::read_chain(directory)
        .await
        .unwrap()
        .is_none()
    {
        let seal = record.segment().unwrap();
        segment_chain::create_chain(
            directory,
            &partitions::object_prefix(NAMESPACE, seal.incarnation),
        )
        .await
        .unwrap();
    }
    let chain = segment_chain::read_chain(directory).await.unwrap().unwrap();
    segment_chain::append_record(
        &segment_chain::chain_path(directory),
        chain.valid_len,
        &record,
    )
    .await
    .unwrap();
}

async fn assert_unchanged_checkpoint(fixture: &SealedCheckpoint) {
    // Reading frontier bytes from a file would not prove which slot wins.
    // The caller must first assert any public evidence that WAL open can sweep.
    let journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(fixture.checkpoint));
}

async fn inspect_sealed_checkpoint(
    config: &ServerConfig,
    runtime: TopicRuntimeOptions,
    replicas: u8,
) -> Result<(Vec<SegmentRepair>, Option<u64>), RefusalReason> {
    let metadata = Partition::new(0, NAMESPACE.inner(), IggyTimestamp::now(), 0, 0);
    let directory = config.get_partition_path(1, 1, 0);
    let before = disk_snapshot(Path::new(&directory));
    let result = inspect_fixture_wal(
        &PartitionLoad {
            config,
            dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
            namespace: NAMESPACE,
            partition_stats: Arc::new(PartitionStats::default()),
            release_floor: None,
            partition_metadata: &metadata,
            peer_prefix: None,
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        replicas,
        runtime.geo_link_shadow,
    )
    .await;
    assert_eq!(disk_snapshot(Path::new(&directory)), before);
    result
}

pub(super) fn disk_snapshot(directory: &Path) -> BTreeMap<PathBuf, (u64, Option<Vec<u8>>)> {
    let mut files = BTreeMap::new();
    for entry in std::fs::read_dir(directory).unwrap() {
        let entry = entry.unwrap();
        let path = entry.path();
        let metadata = entry.metadata().unwrap();
        let bytes = if metadata.is_dir() {
            files.extend(disk_snapshot(&path));
            None
        } else {
            Some(std::fs::read(&path).unwrap())
        };
        let _: Option<_> = files.insert(path, (metadata.ino(), bytes));
    }
    files
}

#[compio::test]
async fn given_a_nonempty_unowned_successor_when_loading_a_sealed_checkpoint_should_keep_the_evidence()
 {
    for (start, index_only) in [(1, false), (1, true), (4, false), (4, true)] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let fixture = Box::pin(sealed_checkpoint(&config, Seal::Local)).await;
        let paths = solo_partitions_config(&config);
        let successor = if index_only {
            paths.get_index_path(1, 1, 0, start)
        } else {
            paths.get_messages_path(1, 1, 0, start)
        };
        std::fs::write(&successor, b"unowned but not empty").unwrap();
        let frontier = fixture.wal.join(FRONTIER_FILE_NAME);
        let before = std::fs::read(&frontier).unwrap();

        for _ in 0..2 {
            let result = Box::pin(load_solo(&config, fixture.runtime)).await;
            assert_eq!(
                std::fs::read(&successor).ok().as_deref(),
                Some(b"unowned but not empty".as_slice())
            );
            assert_eq!(std::fs::read(&frontier).unwrap(), before);
            assert!(matches!(
                result,
                Err(ServerError::PartitionRecovery(
                    PartitionRecoveryError::Refused {
                        reason: PartitionRecoveryRefusal::PrepareWal { .. },
                        ..
                    }
                ))
            ));
        }
    }
}

#[compio::test]
async fn given_a_committed_frontier_ahead_of_a_seal_when_reopening_should_not_publish_a_lower_tail()
{
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint(&config, Seal::Local)).await;
    let directory = config.get_partition_path(1, 1, 0);
    let (store, _) = open_partition_superblock(&directory, solo_identity(), 0)
        .await
        .unwrap();
    let state = VsrState {
        offset_frontier: 9,
        ..reserved_solo_state(12)
    };
    store.write(&state.to_bytes()).await.unwrap();
    drop(store);

    let result = Box::pin(load_solo(&config, fixture.runtime)).await;
    assert_unchanged_checkpoint(&fixture).await;
    assert!(matches!(
        result,
        Err(ServerError::PartitionRecovery(
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::SealedCheckpointTail { .. },
                ..
            }
        ))
    ));

    let (store, _) = open_partition_superblock(&directory, solo_identity(), 0)
        .await
        .unwrap();
    let state = VsrState {
        offset_frontier: fixture.checkpoint.next_offset,
        ..state
    };
    store.write(&state.to_bytes()).await.unwrap();
    drop(store);
    let loaded = Box::pin(load_solo(&config, fixture.runtime)).await.unwrap();
    assert_eq!(
        loaded.log.active_segment().start_offset,
        state.offset_frontier
    );
}

#[compio::test]
async fn given_an_index_that_cannot_be_installed_when_reopening_should_keep_the_old_wal_boundary() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint(&config, Seal::Local)).await;
    let paths = solo_partitions_config(&config);
    let old_index = paths.get_index_path(1, 1, 0, 0);
    std::fs::remove_file(&old_index).unwrap();
    // A staged index can be written beside this name, but cannot replace it.
    std::fs::create_dir(&old_index).unwrap();
    assert!(matches!(
        Box::pin(inspect_sealed_checkpoint(&config, fixture.runtime, 1)).await,
        Err(RefusalReason::Segments(SegmentInspectionError::Recovery(
            PartitionRecoveryError::Iggy(IggyError::CannotWriteToFile)
        )))
    ));
    let result = Box::pin(load_solo(&config, fixture.runtime)).await;
    assert!(matches!(
        result,
        Err(ServerError::PartitionRecovery(
            PartitionRecoveryError::Iggy(IggyError::CannotWriteToFile)
        ))
    ));
    assert!(Path::new(&format!("{old_index}.staging")).is_file());
    assert_unchanged_checkpoint(&fixture).await;
    std::fs::remove_dir(&old_index).unwrap();
    let loaded = Box::pin(load_solo(&config, fixture.runtime)).await.unwrap();
    assert_eq!(loaded.log.active_segment().start_offset, 1);
    assert!(std::fs::metadata(old_index).unwrap().len() > 0);
}

#[compio::test]
async fn given_a_foreign_long_term_chain_when_reopening_should_refuse_before_mutating_disk() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint(&config, Seal::Foreign)).await;
    let paths = solo_partitions_config(&config);
    let old_index = paths.get_index_path(1, 1, 0, 0);
    let extra_log = paths.get_messages_path(1, 1, 0, 2);
    std::fs::write(&old_index, b"sentinel").unwrap();
    std::fs::write(&extra_log, b"unowned").unwrap();
    let result = Box::pin(load_solo(&config, fixture.runtime)).await;
    assert!(matches!(
        result,
        Err(ServerError::PartitionRecovery(
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::ForeignChain { .. },
                ..
            }
        ))
    ));
    assert_eq!(std::fs::read(old_index).unwrap(), b"sentinel");
    assert_eq!(std::fs::read(extra_log).unwrap(), b"unowned");
    assert!(!Path::new(&paths.get_messages_path(1, 1, 0, 1)).exists());
    assert_unchanged_checkpoint(&fixture).await;
}

#[compio::test]
async fn given_an_exact_sealed_checkpoint_when_reopening_should_put_wal_and_log_on_a_new_tail() {
    for (seal, long_term_log) in [
        (Seal::Local, false),
        (Seal::Remote, false),
        (Seal::Local, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let fixture = Box::pin(sealed_checkpoint(&config, seal)).await;
        let runtime = TopicRuntimeOptions {
            long_term_log,
            ..fixture.runtime
        };
        let paths = solo_partitions_config(&config);
        let sealed_log = paths.get_messages_path(1, 1, 0, 0);
        let next_log = paths.get_messages_path(1, 1, 0, 1);

        // A crash before WAL publication can leave an unowned empty file at the next offset.
        std::fs::File::create(&next_log)
            .unwrap()
            .sync_all()
            .unwrap();
        let (repairs, committed) = Box::pin(inspect_sealed_checkpoint(&config, runtime, 1))
            .await
            .unwrap();
        assert!(repairs.contains(&SegmentRepair::MoveWalTail { from: 0, to: 1 }));
        assert_eq!(committed, Some(1));
        for restart in 0..2 {
            let loaded = Box::pin(load_solo(&config, runtime)).await.unwrap();
            assert_eq!(loaded.log.segments().len(), 2);
            assert!(loaded.log.segments()[0].sealed);
            assert!(!loaded.log.active_segment().sealed);
            assert_eq!(loaded.log.active_segment().start_offset, 1);
            assert_eq!(loaded.offset_frontier(), 1);
            assert_eq!(std::fs::read(&sealed_log).unwrap(), fixture.body);
            assert_eq!(std::fs::metadata(&next_log).unwrap().len(), 0);
            drop(loaded);
            if restart == 0 {
                // Only the WAL and empty log are durable at the publication boundary.
                std::fs::remove_file(paths.get_index_path(1, 1, 0, 1)).unwrap();
            }
        }

        let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
            .await
            .unwrap();
        let cursor = journal.segment_checkpoint().unwrap();
        assert_eq!(
            (cursor.start_offset, cursor.length, cursor.next_offset),
            (1, 0, 1)
        );
        assert_eq!(journal.checkpoint_op(), 1);
        assert!(!journal.segment_checkpoint_is_reserved());
        let prepare = send_prepare(&config, 2, fixture.checksum, 1);
        let appended = prepare.body().to_vec();
        journal.append(prepare.into_frozen()).await.unwrap();
        journal.checkpoint(2).await.unwrap();
        assert_eq!(std::fs::read(&sealed_log).unwrap(), fixture.body);
        assert_eq!(std::fs::read(&next_log).unwrap(), appended);
    }
}

#[compio::test]
async fn given_an_exact_checkpoint_with_a_bad_seal_when_reopening_should_refuse_to_roll() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint(&config, Seal::WrongDigest)).await;
    let result = Box::pin(load_solo(&config, fixture.runtime)).await;
    assert!(matches!(
        result,
        Err(ServerError::PartitionRecovery(
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::SealedCheckpointTail {
                    start_offset: 0,
                    next_offset: 1,
                    cause: "the local log digest differs from its seal",
                },
                ..
            }
        ))
    ));
    let paths = solo_partitions_config(&config);
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 0)).unwrap(),
        fixture.body,
    );
    assert!(!Path::new(&paths.get_messages_path(1, 1, 0, 1)).exists());
    let journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(fixture.checkpoint));
}

#[compio::test]
async fn given_an_exact_seal_with_a_retained_roll_when_reopening_should_checkpoint_after_the_roll()
{
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint(&config, Seal::Local)).await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let roll = control_prepare(&config, 2, Operation::RollSegment, fixture.checksum, &[]);
    let checksum = roll.header().checksum;
    journal.append(roll.into_frozen()).await.unwrap();
    let next = send_prepare(&config, 3, checksum, 1);
    let body = next.body().to_vec();
    journal.append(next.into_frozen()).await.unwrap();
    drop(journal);

    let loaded = Box::pin(load_solo(&config, fixture.runtime)).await.unwrap();
    assert_eq!(loaded.consensus().commit_min(), 3);
    let paths = solo_partitions_config(&config);
    assert_eq!(loaded.log.segments().len(), 2);
    assert!(loaded.log.segments()[0].sealed);
    assert_eq!(loaded.log.active_segment().start_offset, 1);
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 0)).unwrap(),
        fixture.body
    );
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 1)).unwrap(),
        body
    );
    assert_eq!(loaded.offset_frontier(), 2);
    drop(loaded);
    let journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.head(), 3);
    assert_eq!(journal.checkpoint_op(), 3);
    assert_eq!(journal.segment_checkpoint(), journal.segment_tail());
    let tail = journal.segment_tail().unwrap();
    assert_eq!((tail.start_offset, tail.next_offset), (1, 2));
    drop(journal);
    let reopened = Box::pin(load_solo(&config, fixture.runtime)).await.unwrap();
    assert_eq!(reopened.offset_frontier(), 2);
    assert_eq!(reopened.log.active_segment().start_offset, 1);
}

pub(super) fn control_prepare(
    config: &ServerConfig,
    op: u64,
    operation: Operation,
    parent: u128,
    body: &[u8],
) -> Message<PrepareHeader> {
    let header_size = size_of::<PrepareHeader>();
    let size = header_size + body.len();
    let mut message = Message::<PrepareHeader>::new(size);
    message.as_mut_slice()[header_size..].copy_from_slice(body);
    message.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = operation;
        header.cluster = CLUSTER;
        header.group = NAMESPACE.inner();
        header.op = op;
        header.parent = parent;
        header.retry_capacity = u32::try_from(config.partition.dedup_clients_max).unwrap();
        header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
        header.session = 1;
        header.request = op;
        header.size = u32::try_from(size).unwrap();
        header.checksum = header.identity_checksum();
    })
}

pub(super) fn store_offset_body() -> Vec<u8> {
    let mut body = StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::Numeric(1)),
        stream_id: WireIdentifier::Numeric(1),
        topic_id: WireIdentifier::Numeric(1),
        partition_id: Some(0),
        offset: 0,
        ack: AckLevel::Quorum,
    }
    .to_bytes()
    .to_vec();
    body.extend_from_slice(&0_u64.to_le_bytes());
    body
}

#[compio::test]
async fn given_a_superblock_ahead_of_the_wal_when_replaying_an_offset_should_survive_two_restarts()
{
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        preallocate_segments: Some(false),
        ..Default::default()
    };
    let wal = Box::pin(fresh_wal(&config, 1, runtime)).await;
    let mut journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let send = send_prepare(&config, 1, 0, 0);
    let offset = control_prepare(
        &config,
        2,
        Operation::StoreConsumerOffset,
        send.header().checksum,
        &store_offset_body(),
    );
    journal.append(send.into_frozen()).await.unwrap();
    write_receipt_checkpoint(&wal, &config, NAMESPACE, 1, 1);
    journal.checkpoint(1).await.unwrap();
    journal.append(offset.into_frozen()).await.unwrap();
    assert_eq!(journal.segment_tail().unwrap().next_offset, 1);
    drop(journal);

    let directory = config.get_partition_path(1, 1, 0);
    let (store, _) = open_partition_superblock(&directory, solo_identity(), 0)
        .await
        .unwrap();
    let state = VsrState {
        offset_frontier: 2,
        ..reserved_solo_state(2)
    };
    store.write(&state.to_bytes()).await.unwrap();
    drop(store);

    for _ in 0..2 {
        let loaded = Box::pin(load_solo(&config, runtime)).await.unwrap();
        assert_eq!(loaded.offset_frontier(), 2);
        assert_eq!(loaded.consensus().commit_min(), 2);
        assert!(loaded.consumer_offsets.borrow().contains_key(&1));
        assert!(!loaded.needs_persistence_checkpoint());
    }
    let journal = PartitionPrepareJournal::open(&wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.checkpoint_op(), 1);
    assert_eq!(journal.head(), 2);
}

#[compio::test]
async fn given_a_full_checkpoint_with_a_retained_offset_when_reopening_should_keep_the_wal() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint_with_layout(
        &config,
        Seal::Local,
        1,
        Some(IggyByteSize::from(256_u64)),
    ))
    .await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    journal
        .append(
            control_prepare(
                &config,
                2,
                Operation::StoreConsumerOffset,
                fixture.checksum,
                &store_offset_body(),
            )
            .into_frozen(),
        )
        .await
        .unwrap();
    assert_eq!(journal.segment_tail(), Some(fixture.checkpoint));
    drop(journal);

    let loaded = Box::pin(load_solo(&config, fixture.runtime)).await.unwrap();
    assert_eq!(loaded.consensus().sequencer().current_sequence(), 2);
    assert_eq!(loaded.offset_frontier(), 1);
    drop(loaded);
    assert_unchanged_checkpoint(&fixture).await;
}

#[compio::test]
async fn given_an_underfilled_seal_with_a_retained_offset_when_reopening_should_roll_and_replay_it()
{
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint(&config, Seal::Local)).await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let prepare = control_prepare(
        &config,
        2,
        Operation::StoreConsumerOffset,
        fixture.checksum,
        &store_offset_body(),
    );
    let checksum = prepare.header().checksum;
    let frame = prepare.as_slice().to_vec();
    journal.append(prepare.into_frozen()).await.unwrap();
    assert_eq!(journal.segment_tail(), Some(fixture.checkpoint));
    drop(journal);

    let (repairs, _) = Box::pin(inspect_sealed_checkpoint(&config, fixture.runtime, 1))
        .await
        .unwrap();
    assert!(repairs.contains(&SegmentRepair::MoveWalTail { from: 0, to: 1 }));
    let paths = solo_partitions_config(&config);
    let loaded = Box::pin(load_solo(&config, fixture.runtime)).await.unwrap();
    assert_eq!(loaded.consensus().commit_min(), 2);
    assert_eq!(
        loaded
            .consumer_offsets
            .borrow()
            .get(&1)
            .map(|stored| stored.offset.load(Ordering::Relaxed)),
        Some(0)
    );
    assert_eq!(loaded.offset_frontier(), 1);
    assert_eq!(loaded.log.active_segment().start_offset, 1);
    assert!(loaded.log.segments()[0].sealed);
    drop(loaded);

    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.checkpoint_op(), 2);
    assert_eq!(
        journal.prepares().await.unwrap().last().unwrap().as_slice(),
        frame
    );
    assert!(journal.truncate_from(2).await.is_err());
    let next = send_prepare(&config, 3, checksum, 1);
    let body = next.body().to_vec();
    journal.append(next.into_frozen()).await.unwrap();
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 0)).unwrap(),
        fixture.body
    );
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 1)).unwrap(),
        body
    );
}

#[compio::test]
async fn given_a_full_checkpoint_with_an_unpublished_roll_when_reopening_should_replace_only_the_orphan()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint_with_layout(
        &config,
        Seal::Local,
        1,
        Some(IggyByteSize::from(256_u64)),
    ))
    .await;
    let paths = solo_partitions_config(&config);
    let next_log = paths.get_messages_path(1, 1, 0, 1);
    let next_index = paths.get_index_path(1, 1, 0, 1);
    let prepare = send_prepare(&config, 2, fixture.checksum, 1);
    std::fs::write(&next_log, prepare.body()).unwrap();
    std::fs::write(&next_index, b"unpublished").unwrap();

    let loaded = Box::pin(load_solo(&config, fixture.runtime)).await.unwrap();
    // Boot normally rotates a full segment, planting the same names empty.
    assert_eq!(loaded.log.active_segment().start_offset, 1);
    assert_eq!(std::fs::metadata(&next_log).unwrap().len(), 0);
    assert_eq!(std::fs::metadata(&next_index).unwrap().len(), 0);
    drop(loaded);

    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(fixture.checkpoint));
    let body = prepare.body().to_vec();
    journal.append(prepare.into_frozen()).await.unwrap();
    assert_eq!(std::fs::read(&next_log).unwrap(), body);
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 0)).unwrap(),
        fixture.body,
    );
}

#[compio::test]
async fn given_an_underfilled_seal_with_a_rewindable_roll_when_replicated_should_refuse_to_load() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint_with_layout(&config, Seal::Local, 3, None)).await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    journal
        .append(
            control_prepare(&config, 2, Operation::RollSegment, fixture.checksum, &[])
                .into_frozen(),
        )
        .await
        .unwrap();
    assert_eq!(journal.segment_tail().unwrap().start_offset, 1);
    drop(journal);

    // An old local WAL can contain a different op 2 than the superblock
    // counted, beside a seal and empty index from a different history.
    let directory = config.get_partition_path(1, 1, 0);
    let (store, _) = open_partition_superblock(
        &directory,
        ReplicaIdentity {
            replica_count: 3,
            ..solo_identity()
        },
        0,
    )
    .await
    .unwrap();
    store
        .write(
            &VsrState {
                replica_count: 3,
                commit_max: 2,
                offset_frontier: 1,
                ..reserved_solo_state(1)
            }
            .to_bytes(),
        )
        .await
        .unwrap();
    drop(store);
    let paths = solo_partitions_config(&config);
    std::fs::write(paths.get_index_path(1, 1, 0, 1), []).unwrap();

    assert!(matches!(
        Box::pin(inspect_sealed_checkpoint(&config, fixture.runtime, 3)).await,
        Err(RefusalReason::Segments(SegmentInspectionError::Recovery(
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::SealedCheckpointTail { .. },
                ..
            }
        )))
    ));
    let result = Box::pin(load_replicas(&config, fixture.runtime, 3)).await;
    assert!(matches!(
        result,
        Err(ServerError::PartitionRecovery(
            PartitionRecoveryError::Refused {
                reason: PartitionRecoveryRefusal::SealedCheckpointTail { .. },
                ..
            }
        ))
    ));
    assert_unchanged_checkpoint(&fixture).await;
    Box::pin(assert_rewindable_roll_is_fenced(
        &config, &fixture, &directory,
    ))
    .await;
}

async fn assert_rewindable_roll_is_fenced(
    config: &ServerConfig,
    fixture: &SealedCheckpoint,
    directory: &str,
) {
    let metadata = Partition::new(0, NAMESPACE.inner(), IggyTimestamp::now(), 0, 0);
    let partitions = solo_partitions(config);
    let frontier = std::fs::read(fixture.wal.join(FRONTIER_FILE_NAME)).unwrap();
    let (partition, _) = Box::pin(load_partition_or_fence(
        PartitionLoad {
            config,
            dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
            namespace: NAMESPACE,
            partition_stats: Arc::new(PartitionStats::default()),
            release_floor: None,
            partition_metadata: &metadata,
            peer_prefix: None,
            topic_runtime: fixture.runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        ReplicaSet::all(3),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    ))
    .await
    .unwrap();
    let partition = partition.expect("the copy remains mounted as a recovering member");
    assert!(partition.requires_state_transfer());
    assert!(!partition.consensus().recovery_election_allowed());
    let fenced = PathBuf::from(format!("{directory}.fenced.0"));
    assert_eq!(
        std::fs::read(fenced.join("00000000000000000000.log")).unwrap(),
        fixture.body
    );
    assert_eq!(
        std::fs::read(fenced.join("prepares-0").join(FRONTIER_FILE_NAME)).unwrap(),
        frontier
    );
}

/// Only the uncertified record proves that the roll is committed. Boot plans
/// the segments before it drops that record, so the offline check must too.
#[compio::test]
async fn given_an_uncertified_record_that_commits_the_roll_when_inspecting_should_agree_with_boot()
{
    const CERTIFIED_THROUGH: u64 = 2;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint_with_layout(&config, Seal::Local, 3, None)).await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let roll = control_prepare(
        &config,
        CERTIFIED_THROUGH,
        Operation::RollSegment,
        fixture.checksum,
        &[],
    );
    let parent = roll.header().checksum;
    journal.append(roll.into_frozen()).await.unwrap();
    let uncertified = send_prepare(&config, CERTIFIED_THROUGH + 1, parent, 1).transmute_header(
        |original, header: &mut PrepareHeader| {
            *header = original;
            header.view = 1;
            header.commit = CERTIFIED_THROUGH;
            header.checksum = header.identity_checksum();
        },
    );
    journal.append(uncertified.into_frozen()).await.unwrap();
    assert_eq!(journal.certified_log_view(), None);
    assert_eq!(journal.certified_prefix(), Some((0, CERTIFIED_THROUGH)));
    drop(journal);

    let inspected = Box::pin(inspect_sealed_checkpoint(&config, fixture.runtime, 3)).await;
    let loaded = Box::pin(load_replicas(&config, fixture.runtime, 3))
        .await
        .expect("boot serves the copy through its certified prefix");

    assert_eq!(
        loaded.consensus().sequencer().current_sequence(),
        CERTIFIED_THROUGH
    );
    let (_, committed_end) = inspected.expect("the offline check must accept what boot serves");
    assert_eq!(committed_end, Some(fixture.checkpoint.next_offset));
    assert_eq!(loaded.offset_frontier(), fixture.checkpoint.next_offset);
}

#[compio::test]
async fn given_an_underfilled_seal_with_a_committed_roll_when_replicated_should_replay_it() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint_with_layout(&config, Seal::Local, 3, None)).await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let roll = control_prepare(&config, 2, Operation::RollSegment, fixture.checksum, &[]);
    let parent = roll.header().checksum;
    journal.append(roll.into_frozen()).await.unwrap();
    let next = send_prepare(&config, 3, parent, 1).transmute_header(
        |original, header: &mut PrepareHeader| {
            *header = original;
            header.commit = 2;
            header.checksum = header.identity_checksum();
        },
    );
    let next_bytes = next.body().to_vec();
    journal.append(next.into_frozen()).await.unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(fixture.checkpoint));
    drop(journal);

    let paths = solo_partitions_config(&config);
    std::fs::File::create(paths.get_index_path(1, 1, 0, 1))
        .unwrap()
        .sync_all()
        .unwrap();
    let loaded = Box::pin(load_replicas(&config, fixture.runtime, 3))
        .await
        .unwrap();
    assert_eq!(loaded.consensus().commit_min(), 1);
    assert_eq!(loaded.consensus().commit_max(), 2);
    assert_eq!(loaded.fence_floor(), 2);
    assert_eq!(loaded.offset_frontier(), 1);
    assert!(loaded.log.segments()[0].sealed);
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 0)).unwrap(),
        fixture.body
    );
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 1)).unwrap(),
        next_bytes
    );
    drop(loaded);
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.checkpoint_op(), 1);
    journal.truncate_from(3).await.unwrap();
    let tail = journal.segment_tail().unwrap();
    assert_eq!(
        (tail.start_offset, tail.length, tail.next_offset),
        (1, 0, 1)
    );
    drop(journal);

    let loaded = Box::pin(load_replicas(&config, fixture.runtime, 3))
        .await
        .unwrap();
    assert!(loaded.log.segments()[0].sealed);
    assert_eq!(loaded.log.active_segment().start_offset, 1);
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 0)).unwrap(),
        fixture.body
    );
}

fn stamp_send(prepare: &mut Message<PrepareHeader>, timestamp: u64) {
    let body = &mut prepare.as_mut_slice()[size_of::<PrepareHeader>()..];
    let mut batch = BatchHeader::decode(body).unwrap();
    batch.base_timestamp = timestamp;
    batch.batch_checksum = batch.checksum_for_blob(&body[BATCH_HEADER_SIZE..]);
    batch.encode_into(body);
}

#[compio::test]
async fn given_an_underfilled_seal_followed_by_a_committed_gap_when_reopening_should_keep_the_gap()
{
    Box::pin(assert_sealed_gap_reopens(false)).await;
}

#[compio::test]
async fn given_an_empty_roll_before_a_sealed_gap_when_reopening_should_keep_the_gap() {
    Box::pin(assert_sealed_gap_reopens(true)).await;
}

async fn assert_sealed_gap_reopens(roll_first: bool) {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint_with_options(
        &config,
        Seal::Local,
        3,
        TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            tiered_storage: true,
            preallocate_segments: Some(false),
            geo_link_shadow: true,
            ..Default::default()
        },
    ))
    .await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let (op, parent) = if roll_first {
        let roll = control_prepare(&config, 2, Operation::RollSegment, fixture.checksum, &[]);
        let checksum = roll.header().checksum;
        journal.append(roll.into_frozen()).await.unwrap();
        (3, checksum)
    } else {
        (2, fixture.checksum)
    };
    let gap = link_send(
        send_prepare(&config, op, parent, 100),
        LinkedStart::AfterGap { gap_start: 1 },
    );
    let witness = link_send(
        send_prepare(&config, op + 1, gap.header().checksum, 101),
        LinkedStart::Next,
    )
    .transmute_header(|original, header: &mut PrepareHeader| {
        *header = original;
        header.commit = op;
        header.checksum = header.identity_checksum();
    });
    journal.append(gap.into_frozen()).await.unwrap();
    journal.append(witness.into_frozen()).await.unwrap();
    drop(journal);

    let directory = config.get_partition_path(1, 1, 0);
    let anchor = partitions::segment_anchor::anchor_path(&directory, 100);
    let staging = format!("{anchor}.staging");
    std::fs::create_dir(&staging).unwrap();
    assert!(matches!(
        Box::pin(inspect_sealed_checkpoint(&config, fixture.runtime, 3)).await,
        Err(RefusalReason::Segments(SegmentInspectionError::Recovery(
            PartitionRecoveryError::Iggy(IggyError::CannotSyncFile)
        )))
    ));
    let frontier = fixture.wal.join(FRONTIER_FILE_NAME);
    let before = std::fs::read(&frontier).unwrap();
    assert!(matches!(
        Box::pin(load_replicas(&config, fixture.runtime, 3)).await,
        Err(ServerError::PartitionRecovery(
            PartitionRecoveryError::Iggy(IggyError::CannotSyncFile)
        ))
    ));
    assert_eq!(std::fs::read(frontier).unwrap(), before);
    assert!(!Path::new(&anchor).exists());
    std::fs::remove_dir(&staging).unwrap();

    let (repairs, committed) = Box::pin(inspect_sealed_checkpoint(&config, fixture.runtime, 3))
        .await
        .unwrap();
    assert!(repairs.contains(&SegmentRepair::MoveWalTail { from: 0, to: 100 }));
    assert_eq!(committed, None);

    for _ in 0..2 {
        let loaded = Box::pin(load_replicas(&config, fixture.runtime, 3))
            .await
            .unwrap();
        assert!(loaded.log.segments()[0].sealed);
        assert_eq!(loaded.log.active_segment().start_offset, 100);
        assert_eq!(loaded.offset_frontier(), 1);
    }
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    journal.truncate_from(op).await.unwrap();
    drop(journal);
    let loaded = Box::pin(load_replicas(&config, fixture.runtime, 3))
        .await
        .unwrap();
    assert_eq!(loaded.offset_frontier(), 1);
    assert_eq!(loaded.log.active_segment().start_offset, 100);
}

fn link_send(mut gap: Message<PrepareHeader>, linked: LinkedStart) -> Message<PrepareHeader> {
    let body = &mut gap.as_mut_slice()[size_of::<PrepareHeader>()..];
    let mut batch = BatchHeader::decode(body).unwrap();
    batch.linked = Some(linked);
    batch.batch_checksum = batch.checksum_for_blob(&body[BATCH_HEADER_SIZE..]);
    batch.encode_into(body);
    gap.transmute_header(|original, header: &mut PrepareHeader| {
        *header = original;
        header.checksum = header.identity_checksum();
    })
}

#[compio::test]
async fn given_an_underfilled_seal_with_a_committed_age_roll_when_replicated_should_pin_the_writer()
{
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint_with_options(
        &config,
        Seal::Local,
        3,
        TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            tiered_storage: true,
            preallocate_segments: Some(false),
            segment_max_age: Some(100.into()),
            ..Default::default()
        },
    ))
    .await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let mut send = send_prepare(&config, 2, fixture.checksum, 1);
    stamp_send(&mut send, 101);
    let witness = send_prepare(&config, 3, send.header().checksum, 2).transmute_header(
        |original, header: &mut PrepareHeader| {
            *header = original;
            header.commit = 2;
            header.checksum = header.identity_checksum();
        },
    );
    let bytes = [send.body(), witness.body()].concat();
    journal.append(send.into_frozen()).await.unwrap();
    journal.append(witness.into_frozen()).await.unwrap();
    assert_eq!(journal.segment_checkpoint(), Some(fixture.checkpoint));
    assert_eq!(journal.segment_tail().unwrap().start_offset, 1);
    drop(journal);

    let paths = solo_partitions_config(&config);
    let log = paths.get_messages_path(1, 1, 0, 1);
    let loaded = Box::pin(load_replicas(&config, fixture.runtime, 3))
        .await
        .unwrap();
    assert_eq!(loaded.consensus().commit_min(), 1);
    assert_eq!(loaded.consensus().commit_max(), 2);
    assert_eq!(loaded.offset_frontier(), 1);
    assert!(loaded.log.segments()[0].sealed);
    assert_eq!(loaded.log.active_segment().start_offset, 1);
    assert_eq!(std::fs::read(&log).unwrap(), bytes);
    drop(loaded);

    // A conflicting view can cut the suffix, including its commit witness.
    // The op checkpoint stays put, but the writer cannot return to the seal.
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.checkpoint_op(), 1);
    journal.truncate_from(2).await.unwrap();
    assert_eq!(
        journal.segment_tail(),
        Some(SegmentPosition {
            start_offset: 1,
            next_offset: 1,
            ..Default::default()
        })
    );
    drop(journal);
    let loaded = Box::pin(load_replicas(&config, fixture.runtime, 3))
        .await
        .unwrap();
    assert_eq!(loaded.log.active_segment().start_offset, 1);
    assert_eq!(
        std::fs::read(paths.get_messages_path(1, 1, 0, 0)).unwrap(),
        fixture.body
    );
    assert_eq!(std::fs::metadata(log).unwrap().len(), 0);
}

#[compio::test]
async fn given_an_owned_empty_tail_behind_a_committed_install_when_reopening_should_preserve_the_files()
 {
    for checkpoint_roll in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let fixture = Box::pin(sealed_checkpoint(&config, Seal::Local)).await;
        let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
            .await
            .unwrap();
        let roll = control_prepare(&config, 2, Operation::RollSegment, fixture.checksum, &[]);
        let parent = roll.header().checksum;
        journal.append(roll.into_frozen()).await.unwrap();
        if checkpoint_roll {
            write_receipt_checkpoint(&fixture.wal, &config, NAMESPACE, 2, 1);
            journal.checkpoint(2).await.unwrap();
        }
        let tail = journal.segment_tail().unwrap();
        assert_eq!(
            (tail.start_offset, tail.length, tail.next_offset),
            (1, 0, 1)
        );
        drop(journal);
        drop(
            PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
                .await
                .unwrap(),
        );

        let directory = config.get_partition_path(1, 1, 0);
        let (store, _) = open_partition_superblock(&directory, solo_identity(), 0)
            .await
            .unwrap();
        let state = VsrState {
            offset_frontier: 2,
            ..reserved_solo_state(2)
        };
        store.write(&state.to_bytes()).await.unwrap();
        drop(store);
        let paths = solo_partitions_config(&config);
        let log = paths.get_messages_path(1, 1, 0, 1);
        let index = paths.get_index_path(1, 1, 0, 1);
        let installed = send_prepare(&config, 3, parent, 1);
        let frontier = fixture.wal.join(FRONTIER_FILE_NAME);
        let before = std::fs::read(&frontier).unwrap();
        assert_eq!(std::fs::metadata(&log).unwrap().len(), 0);
        std::fs::remove_file(&log).unwrap();
        std::fs::write(&log, installed.body()).unwrap();
        std::fs::write(&index, [0; 24]).unwrap();

        for _ in 0..2 {
            let result = Box::pin(load_solo(&config, fixture.runtime)).await;
            assert_eq!(std::fs::read(&log).unwrap(), installed.body());
            assert_eq!(std::fs::read(&index).unwrap(), [0; 24]);
            assert_eq!(std::fs::read(&frontier).unwrap(), before);
            assert!(matches!(
                result,
                Err(ServerError::PartitionRecovery(
                    PartitionRecoveryError::Refused { .. }
                ))
            ));
        }
    }
}

#[compio::test]
async fn given_an_owned_nonempty_tail_behind_a_committed_install_when_reopening_should_preserve_the_files()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint(&config, Seal::Local)).await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let roll = control_prepare(&config, 2, Operation::RollSegment, fixture.checksum, &[]);
    let parent = roll.header().checksum;
    journal.append(roll.into_frozen()).await.unwrap();
    let old = send_prepare(&config, 3, parent, 1);
    let old_bytes = old.body().to_vec();
    journal.append(old.into_frozen()).await.unwrap();
    let tail = journal.segment_tail().unwrap();
    assert_eq!((tail.start_offset, tail.next_offset), (1, 2));
    assert_eq!(tail.length, old_bytes.len() as u64);
    write_receipt_checkpoint(&fixture.wal, &config, NAMESPACE, 3, 2);
    journal.checkpoint(3).await.unwrap();
    drop(journal);

    let directory = config.get_partition_path(1, 1, 0);
    let (store, _) = open_partition_superblock(&directory, solo_identity(), 0)
        .await
        .unwrap();
    store
        .write(
            &VsrState {
                offset_frontier: 3,
                ..reserved_solo_state(3)
            }
            .to_bytes(),
        )
        .await
        .unwrap();
    drop(store);
    let paths = solo_partitions_config(&config);
    let log = paths.get_messages_path(1, 1, 0, 1);
    let index = paths.get_index_path(1, 1, 0, 1);

    // A normal shared inode must still load even when the superblock is ahead.
    drop(Box::pin(load_solo(&config, fixture.runtime)).await.unwrap());
    assert_eq!(std::fs::read(&log).unwrap(), old_bytes);
    let mut installed = send_prepare(&config, 3, parent, 1);
    stamp_send(&mut installed, 101);
    assert_eq!(installed.body().len(), old_bytes.len());
    assert_ne!(installed.body(), old_bytes);
    std::fs::remove_file(&log).unwrap();
    std::fs::write(&log, installed.body()).unwrap();
    std::fs::write(&index, [0; 24]).unwrap();
    let frontier = fixture.wal.join(FRONTIER_FILE_NAME);
    let before = std::fs::read(&frontier).unwrap();

    for _ in 0..2 {
        let result = Box::pin(load_solo(&config, fixture.runtime)).await;
        assert_eq!(std::fs::read(&log).unwrap(), installed.body());
        assert_eq!(std::fs::read(&index).unwrap(), [0; 24]);
        assert_eq!(std::fs::read(&frontier).unwrap(), before);
        assert!(matches!(
            result,
            Err(ServerError::PartitionRecovery(
                PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::PrepareWal { .. },
                    ..
                }
            ))
        ));
    }
}

#[compio::test]
async fn given_an_unowned_successor_of_a_stale_rolled_tail_when_reopening_should_preserve_it() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let fixture = Box::pin(sealed_checkpoint(&config, Seal::Local)).await;
    let mut journal = PartitionPrepareJournal::open(&fixture.wal, NAMESPACE.inner(), 0)
        .await
        .unwrap();
    let roll = control_prepare(&config, 2, Operation::RollSegment, fixture.checksum, &[]);
    let parent = roll.header().checksum;
    journal.append(roll.into_frozen()).await.unwrap();
    let tail = journal.segment_tail().unwrap();
    assert_eq!(
        (tail.start_offset, tail.length, tail.next_offset),
        (1, 0, 1)
    );
    drop(journal);

    let directory = config.get_partition_path(1, 1, 0);
    let (store, _) = open_partition_superblock(&directory, solo_identity(), 0)
        .await
        .unwrap();
    store
        .write(
            &VsrState {
                offset_frontier: 5,
                ..reserved_solo_state(5)
            }
            .to_bytes(),
        )
        .await
        .unwrap();
    drop(store);
    let paths = solo_partitions_config(&config);
    let stale_tail = paths.get_messages_path(1, 1, 0, 1);
    if let Err(error) = std::fs::remove_file(&stale_tail) {
        assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
    }
    let installed_log = paths.get_messages_path(1, 1, 0, 4);
    let installed_index = paths.get_index_path(1, 1, 0, 4);
    let installed = send_prepare(&config, 3, parent, 4);
    std::fs::write(&installed_log, installed.body()).unwrap();
    std::fs::write(&installed_index, [0; 24]).unwrap();
    let frontier = fixture.wal.join(FRONTIER_FILE_NAME);
    let before = std::fs::read(&frontier).unwrap();

    for _ in 0..2 {
        let result = Box::pin(load_solo(&config, fixture.runtime)).await;
        assert_eq!(std::fs::read(&installed_log).unwrap(), installed.body());
        assert_eq!(std::fs::read(&installed_index).unwrap(), [0; 24]);
        assert!(!Path::new(&stale_tail).exists());
        assert_eq!(std::fs::read(&frontier).unwrap(), before);
        assert!(matches!(
            result,
            Err(ServerError::PartitionRecovery(
                PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::PrepareWal { .. },
                    ..
                }
            ))
        ));
    }
}
