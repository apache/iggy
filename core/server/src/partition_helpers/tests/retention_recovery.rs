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

use super::legacy_wal_recovery::disk_snapshot;
use super::*;
use crate::server_error::RefusalReason;
use partitions::segment_chain::{self, ChainRecord, HashSource, SegmentRecord};
use partitions::tiered_floor::AdvanceTieredFloor;
use partitions::{SegmentInspectionError, SegmentRepair};
use std::os::unix::fs::FileExt;

const RESERVED_START: u64 = 100;
const OLD_EMPTY_START: u64 = 1;

fn trimmed_empty_runtime(config: &ServerConfig) -> TopicRuntimeOptions {
    let first = send_prepare(config, 1, 0, 0);
    let body_bytes = first.as_slice().len() - size_of::<PrepareHeader>();
    TopicRuntimeOptions {
        durability: iggy_common::Durability::Replicated,
        // The original segment is full even when the WAL has not rolled yet.
        segment_size: Some(IggyByteSize::from(body_bytes as u64)),
        tiered_storage: true,
        preallocate_segments: Some(false),
        ..Default::default()
    }
}

async fn prepare_trimmed_empty_partition(
    config: &ServerConfig,
    roll_before_checkpoint: bool,
) -> SegmentPosition {
    let namespace = IggyNamespace::new(1, 1, 0);
    let dir = config.get_partition_path(1, 1, 0);
    let wal = Path::new(&dir).join("prepares-0");
    let partition = build_partition_fresh(
        config,
        StorageDates::read(&config.get_system_path()).await.unwrap(),
        &solo_partitions_config(config),
        FreshPartition {
            namespace,
            stats: Arc::new(PartitionStats::default()),
            created_revision: 0,
            created_op: 0,
            created_at_us: 0,
            runtime_options: trimmed_empty_runtime(config).into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        ReplicaSet::all(1),
        0,
        Rc::new(IggyMessageBus::new(0)),
    )
    .await
    .unwrap();
    drop(partition);
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    let prepare = send_prepare(config, 1, 0, 0);
    let parent = prepare.header().checksum;
    journal.append(prepare.into_frozen()).await.unwrap();
    let op = if roll_before_checkpoint {
        let size = size_of::<PrepareHeader>();
        let roll = Message::<PrepareHeader>::new(size).transmute_header(
            |_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.operation = Operation::RollSegment;
                header.cluster = CLUSTER;
                header.group = namespace.inner();
                header.op = 2;
                header.parent = parent;
                header.size = u32::try_from(size).unwrap();
                header.checksum = header.identity_checksum();
            },
        );
        journal.append(roll.into_frozen()).await.unwrap();
        2
    } else {
        1
    };
    write_receipt_checkpoint(&wal, config, namespace, op, OLD_EMPTY_START);
    journal.checkpoint(op).await.unwrap();
    let checkpoint = journal.segment_checkpoint().unwrap();
    assert_eq!(checkpoint.next_offset, OLD_EMPTY_START);
    drop(journal);
    let retired = solo_partitions_config(config).get_messages_path(1, 1, 0, 0);
    assert!(std::fs::metadata(&retired).unwrap().len() > 0);

    // Retention persisted the trim, but crashed before unlinking the last log.
    let prefix = partitions::object_prefix(namespace, 0);
    let chain = segment_chain::read_chain(&dir).await.unwrap();
    if chain.is_none() {
        segment_chain::create_chain(&dir, &prefix).await.unwrap();
    }
    let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
    segment_chain::append_record(
        &segment_chain::chain_path(&dir),
        chain.valid_len,
        &ChainRecord::TrimPoint(0),
    )
    .await
    .unwrap();
    let (store, _) = open_partition_superblock(&dir, solo_identity(), 0)
        .await
        .unwrap();
    store
        .write(&reserved_solo_state(RESERVED_START).to_bytes())
        .await
        .unwrap();
    checkpoint
}

async fn trimmed_empty_load<'a>(
    config: &'a ServerConfig,
    metadata: &'a Partition,
) -> PartitionLoad<'a> {
    let namespace = IggyNamespace::new(1, 1, 0);
    PartitionLoad {
        config,
        dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
        namespace,
        partition_stats: Arc::new(PartitionStats::default()),
        partition_metadata: metadata,
        topic_runtime: trimmed_empty_runtime(config).into(),
        cluster_id: CLUSTER,
        self_replica_id: 0,
    }
}

async fn inspect_trimmed_empty_partition(
    config: &ServerConfig,
) -> Result<Vec<SegmentRepair>, RefusalReason> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    let load = trimmed_empty_load(config, &metadata).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let before = disk_snapshot(&directory);
    let result = crate::boot::inspect_fixture_wal(&load, 1, false).await;
    assert_eq!(disk_snapshot(&directory), before);
    result.map(|(repairs, _)| repairs)
}

async fn load_trimmed_empty_partition(
    config: &ServerConfig,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    Box::pin(load_partition(
        trimmed_empty_load(config, &metadata).await,
        &solo_partitions_config(config),
        ReplicaSet::all(1),
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await
}

fn published_checkpoint(dir: &str) -> Option<SegmentPosition> {
    let frontier = Path::new(dir)
        .join("prepares-0")
        .join(journal::partition_journal::FRONTIER_FILE_NAME);
    let bytes = std::fs::read(frontier).unwrap();
    journal::PartitionPrepareJournal::published_segment_checkpoint(&bytes)
}

async fn assert_empty_partition_reopens_at_reservation(config: &ServerConfig) {
    let dir = config.get_partition_path(1, 1, 0);
    let paths = solo_partitions_config(config);
    for boot in 1..=2 {
        let partition = load_trimmed_empty_partition(config)
            .await
            .unwrap_or_else(|error| panic!("boot {boot} must load the empty partition: {error:?}"));
        assert_eq!(partition.offset_frontier(), OLD_EMPTY_START, "boot {boot}");
        assert_eq!(partition.mint_frontier(), RESERVED_START, "boot {boot}");
        assert_eq!(partition.log.segments().len(), 1);
        assert_eq!(partition.log.active_segment().start_offset, RESERVED_START);
        assert_eq!(partition.log.active_segment().size.as_bytes_u64(), 0);
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, 0)).exists());
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, OLD_EMPTY_START)).exists());
        drop(partition);
        let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
        assert_eq!(
            chain.records,
            [
                ChainRecord::TrimPoint(0),
                ChainRecord::TrimPoint(RESERVED_START - 1)
            ],
        );
        assert_eq!(
            published_checkpoint(&dir),
            Some(SegmentPosition {
                start_offset: RESERVED_START,
                next_offset: RESERVED_START,
                ..Default::default()
            }),
        );
    }
}

#[compio::test]
async fn loading_a_trimmed_empty_partition_twice_recovers_the_reserved_segment() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    prepare_trimmed_empty_partition(&config, false).await;
    let repairs = inspect_trimmed_empty_partition(&config).await.unwrap();
    assert!(repairs.contains(&SegmentRepair::ReanchorEmpty {
        from: OLD_EMPTY_START,
        to: RESERVED_START,
    }));
    assert_empty_partition_reopens_at_reservation(&config).await;
}

#[compio::test]
async fn transferring_a_reserved_empty_tail_preserves_both_frontiers_after_reopen() {
    let source_root = tempfile::tempdir().unwrap();
    let source_config = solo_config(&source_root);
    prepare_trimmed_empty_partition(&source_config, false).await;
    let mut source = Box::new(
        Box::pin(load_trimmed_empty_partition(&source_config))
            .await
            .unwrap(),
    );
    assert_eq!(source.offset_frontier(), OLD_EMPTY_START);
    assert_eq!(source.mint_frontier(), RESERVED_START);
    let offer = Box::pin(source.state_transfer_offer(&solo_partitions_config(&source_config)))
        .await
        .unwrap();
    assert!(offer.segments.is_empty());

    let destination_root = tempfile::tempdir().unwrap();
    let destination_config = solo_config(&destination_root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let incoming = 1;
    let dates = StorageDates {
        incarnation: Some(StorageIncarnation::from(100_u128)),
        ..StorageDates::default()
    };
    let placement = GroupPlacement {
        transition: Some((
            AuthorizedTransition {
                target: GroupConfiguration::new(
                    ConfigurationEpoch::from(1),
                    ReplicaSet::new(&[incoming]).unwrap(),
                    &[dates.incarnation.unwrap()],
                )
                .unwrap(),
                cut_committed: false,
            },
            None,
        )),
        ..GroupPlacement::from(ReplicaSet::all(1))
    };
    let mut destination = Box::new(
        Box::pin(build_partition_fresh(
            &destination_config,
            dates,
            &solo_partitions_config(&destination_config),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: 0,
                created_op: 0,
                created_at_us: 0,
                runtime_options: trimmed_empty_runtime(&destination_config).into(),
                cluster_id: CLUSTER,
                self_replica_id: incoming,
            },
            placement,
            0,
            Rc::new(IggyMessageBus::new(0)),
        ))
        .await
        .unwrap(),
    );
    assert!(destination.consensus().is_learner());
    Box::pin(destination.install_state_transfer_with_chain(
        &solo_partitions_config(&destination_config),
        offer.commit_op,
        Vec::new(),
        &offer.offsets.1,
        Some(&offer.chain.as_ref().unwrap().1),
    ))
    .await
    .unwrap();
    assert_eq!(destination.offset_frontier(), OLD_EMPTY_START);
    assert_eq!(destination.mint_frontier(), RESERVED_START);
    assert_eq!(
        destination.log.active_segment().start_offset,
        RESERVED_START
    );
    drop(destination);

    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    let mut reopened = Box::pin(load_partition(
        PartitionLoad {
            dates,
            self_replica_id: incoming,
            ..trimmed_empty_load(&destination_config, &metadata).await
        },
        &solo_partitions_config(&destination_config),
        placement,
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await
    .unwrap();
    assert!(reopened.consensus().is_learner());
    assert_eq!(reopened.offset_frontier(), OLD_EMPTY_START);
    assert_eq!(reopened.mint_frontier(), RESERVED_START);
    assert_eq!(reopened.log.active_segment().start_offset, RESERVED_START);
    assert_eq!(reopened.handover_append_reservation(), Some(RESERVED_START));

    // A lease extension writes no prepare. The source can restart with a new
    // append position at the same committed op while the learner still holds
    // the old position.
    drop(source);
    let extended = RESERVED_START * 2;
    let source_dir = source_config.get_partition_path(1, 1, 0);
    let (store, state) = open_partition_superblock(&source_dir, solo_identity(), 0)
        .await
        .unwrap();
    let mut state = state.unwrap();
    state.offset_reserved = extended;
    store.write(&state.to_bytes()).await.unwrap();
    drop(store);
    let mut source = Box::pin(load_trimmed_empty_partition(&source_config))
        .await
        .unwrap();
    assert_eq!(source.handover_append_reservation(), Some(extended));
    let refreshed = Box::pin(source.state_transfer_offer(&solo_partitions_config(&source_config)))
        .await
        .unwrap();
    assert_eq!(refreshed.commit_op, offer.commit_op);
    Box::pin(reopened.install_state_transfer_with_chain(
        &solo_partitions_config(&destination_config),
        refreshed.commit_op,
        Vec::new(),
        &refreshed.offsets.1,
        Some(&refreshed.chain.as_ref().unwrap().1),
    ))
    .await
    .unwrap();
    assert_eq!(reopened.offset_frontier(), OLD_EMPTY_START);
    assert_eq!(reopened.handover_append_reservation(), Some(extended));

    let stale = Box::pin(reopened.install_state_transfer_with_chain(
        &solo_partitions_config(&destination_config),
        offer.commit_op,
        Vec::new(),
        &offer.offsets.1,
        Some(&offer.chain.as_ref().unwrap().1),
    ))
    .await;
    assert!(matches!(
        stale,
        Err(partitions::state_transfer::PartitionInstallError::Offsets(
            partitions::state_transfer::ConsumerOffsetsWireError::InvalidAppendReservation
        ))
    ));
    drop(reopened);
    let dir = destination_config.get_partition_path(1, 1, 0);
    let wal = Path::new(&dir).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint().unwrap().next_offset, extended);
    assert!(journal.segment_checkpoint_is_reserved());
    let prepare = send_prepare(
        &destination_config,
        refreshed.commit_op + 1,
        journal.checkpoint_checksum().unwrap(),
        extended,
    );
    journal.append(prepare.into_frozen()).await.unwrap();
    drop(journal);
    let journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.segment_tail().unwrap().next_offset, extended + 1);
}

#[compio::test]
async fn loading_after_reanchor_trim_can_sweep_the_old_empty_wal_segment() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let paths = solo_partitions_config(&config);
    let dir = config.get_partition_path(1, 1, 0);
    let checkpoint = prepare_trimmed_empty_partition(&config, true).await;
    assert_eq!(checkpoint.start_offset, OLD_EMPTY_START);
    let namespace = IggyNamespace::new(1, 1, 0);
    let wal = Path::new(&dir).join("prepares-0");
    // A roll publishes the empty cursor; reopening restores its public name.
    drop(
        journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap(),
    );
    let old_empty = paths.get_messages_path(1, 1, 0, OLD_EMPTY_START);
    assert_eq!(std::fs::metadata(&old_empty).unwrap().len(), 0);

    // The trim is durable; the WAL still owns the old empty file.
    let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
    segment_chain::append_record(
        &segment_chain::chain_path(&dir),
        chain.valid_len,
        &ChainRecord::TrimPoint(RESERVED_START - 1),
    )
    .await
    .unwrap();
    assert_empty_partition_reopens_at_reservation(&config).await;
}

#[compio::test]
async fn loading_after_a_partial_reanchor_recovers_without_a_second_trim() {
    // Block unlinking the old anchor or creating the new index. The latter
    // leaves the new .log on disk without a WAL publication that owns it.
    for advance_to_plant in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let paths = solo_partitions_config(&config);
        let dir = config.get_partition_path(1, 1, 0);
        let checkpoint = prepare_trimmed_empty_partition(&config, true).await;
        assert_eq!(checkpoint.start_offset, OLD_EMPTY_START);
        let planted = paths.get_messages_path(1, 1, 0, RESERVED_START);
        let blocker = if advance_to_plant {
            paths.get_index_path(1, 1, 0, RESERVED_START)
        } else {
            partitions::segment_anchor::anchor_path(&dir, OLD_EMPTY_START)
        };
        std::fs::create_dir(&blocker).unwrap();
        let refused = inspect_trimmed_empty_partition(&config).await.unwrap_err();
        assert!(matches!(
            refused,
            RefusalReason::Segments(SegmentInspectionError::ReanchorPath { path, source })
                if path == Path::new(&blocker) && source.kind() == std::io::ErrorKind::IsADirectory
        ));
        let err = load_trimmed_empty_partition(&config).await.unwrap_err();
        let expected = if advance_to_plant {
            IggyError::CannotCreateSegmentLogFile(planted.clone())
        } else {
            IggyError::CannotDeleteFile
        };
        assert!(matches!(err, ServerError::Iggy(error) if *error == expected));
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, OLD_EMPTY_START)).exists());
        if advance_to_plant {
            assert_eq!(std::fs::metadata(&planted).unwrap().len(), 0);
        } else {
            assert!(!Path::new(&planted).exists());
        }
        assert_eq!(published_checkpoint(&dir), Some(checkpoint));
        let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
        assert_eq!(chain.trim_point(), Some(RESERVED_START - 1));

        std::fs::remove_dir(&blocker).unwrap();
        let repairs = inspect_trimmed_empty_partition(&config).await.unwrap();
        assert!(repairs.contains(&SegmentRepair::ReanchorEmpty {
            from: OLD_EMPTY_START,
            to: RESERVED_START,
        }));
        assert_empty_partition_reopens_at_reservation(&config).await;
    }
}

#[compio::test]
async fn loading_with_a_read_only_trim_preserves_the_old_empty_segment() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let dir = config.get_partition_path(1, 1, 0);
    let checkpoint = prepare_trimmed_empty_partition(&config, false).await;
    let paths = solo_partitions_config(&config);
    std::fs::remove_file(paths.get_messages_path(1, 1, 0, 0)).unwrap();
    let chain_path = segment_chain::chain_path(&dir);
    let permissions = std::fs::metadata(&chain_path).unwrap().permissions();
    std::fs::set_permissions(&chain_path, Permissions::from_mode(0o400)).unwrap();
    // Root opens the file anyway, so this test cannot exercise a failed append.
    let blocked = std::fs::OpenOptions::new()
        .write(true)
        .open(&chain_path)
        .is_err();
    let result = load_trimmed_empty_partition(&config).await;
    std::fs::set_permissions(&chain_path, permissions).unwrap();
    if !blocked {
        return;
    }
    assert!(matches!(
        result,
        Err(ServerError::Iggy(error)) if *error == IggyError::CannotWriteToFile
    ));
    let old_empty = paths.get_messages_path(1, 1, 0, OLD_EMPTY_START);
    assert_eq!(std::fs::metadata(old_empty).unwrap().len(), 0);
    assert!(!Path::new(&paths.get_messages_path(1, 1, 0, RESERVED_START)).exists());
    assert_eq!(published_checkpoint(&dir), Some(checkpoint));
    let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
    assert_eq!(chain.records, [ChainRecord::TrimPoint(0)]);
    assert_empty_partition_reopens_at_reservation(&config).await;
}

#[compio::test]
async fn loading_with_a_visible_trim_requires_sync_before_publishing_the_reanchor() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let dir = config.get_partition_path(1, 1, 0);
    let checkpoint = prepare_trimmed_empty_partition(&config, false).await;
    let paths = solo_partitions_config(&config);
    // Use the full, unrolled checkpoint and remove its public log. The WAL
    // does not restore it, so startup has no trimmed file to sweep and cannot
    // accidentally supply the sync that re-anchor is responsible for.
    std::fs::remove_file(paths.get_messages_path(1, 1, 0, 0)).unwrap();
    let path = segment_chain::chain_path(&dir);
    let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    // A process crash can leave a readable complete record without a sync.
    file.write_all_at(
        &ChainRecord::TrimPoint(RESERVED_START - 1).encode(),
        chain.valid_len,
    )
    .unwrap();
    let permissions = file.metadata().unwrap().permissions();
    drop(file);
    std::fs::set_permissions(&path, Permissions::from_mode(0o400)).unwrap();
    let blocked = std::fs::OpenOptions::new().write(true).open(&path).is_err();
    let result = load_trimmed_empty_partition(&config).await;
    std::fs::set_permissions(&path, permissions).unwrap();
    if !blocked {
        return;
    }
    assert!(
        matches!(result, Err(ServerError::Iggy(error)) if *error == IggyError::CannotSyncFile),
        "the old WAL cursor must not move without the trim sync"
    );
    assert_eq!(published_checkpoint(&dir), Some(checkpoint));
    let old = paths.get_messages_path(1, 1, 0, OLD_EMPTY_START);
    assert_eq!(std::fs::metadata(old).unwrap().len(), 0);
    let planted = paths.get_messages_path(1, 1, 0, RESERVED_START);
    assert!(!Path::new(&planted).exists());
    assert_empty_partition_reopens_at_reservation(&config).await;
}

#[compio::test]
async fn loading_with_live_chain_evidence_refuses_to_move_the_empty_front() {
    // Neither an unconfirmed seal beyond the WAL cursor nor a recorded floor
    // advance can be retired just because the recovered local front is empty.
    for live in [
        ChainRecord::Sealed(SegmentRecord {
            start_offset: 2,
            end_offset: 2,
            start_timestamp: 0,
            end_timestamp: 0,
            max_timestamp: 0,
            size: 42,
            incarnation: 0,
            hash: [7; 32],
            crc32c: 0,
            source: HashSource::Disk,
            starts_after_gap: false,
        }),
        ChainRecord::Advanced(AdvanceTieredFloor {
            start: 1,
            up_to: 2,
            hash: [7; 32],
        }),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let dir = config.get_partition_path(1, 1, 0);
        let paths = solo_partitions_config(&config);
        let checkpoint = prepare_trimmed_empty_partition(&config, true).await;
        let path = segment_chain::chain_path(&dir);
        let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
        segment_chain::append_record(&path, chain.valid_len, &live)
            .await
            .unwrap();
        let before = std::fs::read(&path).unwrap();

        let namespace = IggyNamespace::new(1, 1, 0);
        let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
        let inspection = crate::boot::inspect_fixture_wal(
            &trimmed_empty_load(&config, &metadata).await,
            1,
            false,
        )
        .await;
        assert!(
            matches!(
                inspection,
                Err(RefusalReason::Segments(SegmentInspectionError::Recovery(
                    PartitionRecoveryError::Refused {
                        reason: PartitionRecoveryRefusal::EmptyReanchorConflict {
                            old_start: OLD_EMPTY_START,
                            new_start: RESERVED_START,
                            ..
                        },
                        ..
                    }
                )))
            ),
            "preflight must refuse the same re-anchor as startup for {live:?}: {inspection:?}"
        );
        assert_eq!(published_checkpoint(&dir), Some(checkpoint));
        assert_eq!(std::fs::read(&path).unwrap(), before);

        let result = load_trimmed_empty_partition(&config).await;
        assert!(
            matches!(
                result,
                Err(ServerError::PartitionRecovery(
                    PartitionRecoveryError::Refused {
                        reason: PartitionRecoveryRefusal::EmptyReanchorConflict {
                            old_start: OLD_EMPTY_START,
                            new_start: RESERVED_START,
                            ..
                        },
                        ..
                    }
                ))
            ),
            "reanchor must refuse {live:?}"
        );
        let partitions = solo_partitions(&config);
        let (loaded, _) = Box::pin(load_partition_or_fence(
            trimmed_empty_load(&config, &metadata).await,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        ))
        .await
        .expect("one conflicting partition must not fail boot");
        assert!(loaded.is_none());
        assert_eq!(published_checkpoint(&dir), Some(checkpoint));
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let old = paths.get_messages_path(1, 1, 0, OLD_EMPTY_START);
        assert_eq!(std::fs::metadata(old).unwrap().len(), 0);
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, RESERVED_START)).exists());
    }
}

/// The checkpoint cursor ends the removed segment 0 exactly, and the recorded
/// frontier lies above it. The emptied chain must start at the cursor, where the
/// WAL's tail begins, not at the frontier.
#[compio::test]
async fn loading_after_retention_plants_the_empty_chain_at_the_checkpoint_when_the_frontier_is_above_it()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut parent = 0;
    let prepares = [0, 1].map(|offset| {
        let prepare = send_prepare(&config, offset + 1, parent, offset);
        parent = prepare.header().checksum;
        prepare
    });
    let tail_body = prepares[1].as_slice()[size_of::<PrepareHeader>()..].to_vec();
    // One batch fills a segment, so the second batch starts the next one.
    let segment_size = IggyByteSize::from(tail_body.len() as u64);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        segment_size: Some(segment_size),
        preallocate_segments: Some(false),
        ..Default::default()
    };
    drop(
        build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(&config),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: 0,
                created_op: 0,
                created_at_us: 0,
                runtime_options: runtime.into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
            ReplicaSet::all(REPLICAS),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap(),
    );
    let wal = Path::new(&config.get_partition_path(1, 1, 0)).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    for prepare in prepares {
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    write_receipt_checkpoint(&wal, &config, namespace, 1, 1);
    journal.checkpoint(1).await.unwrap();
    drop(journal);
    let partitions_config = solo_partitions_config(&config);
    std::fs::remove_file(partitions_config.get_messages_path(1, 1, 0, 0)).unwrap();
    std::fs::remove_file(partitions_config.get_index_path(1, 1, 0, 0)).unwrap();
    let (store, _) =
        open_partition_superblock(&config.get_partition_path(1, 1, 0), test_identity(), 0)
            .await
            .unwrap();
    store
        .write(
            &VsrState {
                commit_max: 0,
                offset_frontier: 2,
                offset_reserved: 2,
                ..recorded_state(0, 0)
            }
            .to_bytes(),
        )
        .await
        .unwrap();
    drop(store);
    let partitions = solo_partitions(&config);
    let partition = Box::pin(load_partition(
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        partitions.config(),
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await
    .unwrap();
    assert_eq!(partition.log.active_segment().start_offset, 1);
    assert_eq!(partition.log.active_segment().size.as_bytes_u64(), 0);
    assert!(partition.log.messages_writers().last().unwrap().is_none());
    assert_eq!(
        std::fs::read(partitions_config.get_messages_path(1, 1, 0, 1)).unwrap(),
        tail_body
    );
    drop(partition);
    let recovered = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(recovered.head(), 2);
    assert_eq!(
        recovered.prepares().await.unwrap()[1].as_slice()[size_of::<PrepareHeader>()..],
        tail_body
    );
}

#[compio::test]
async fn loading_removes_unowned_empty_segment_files_inside_the_wal_tail() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut parent = 0;
    let prepares = [0, 1, 2, 3].map(|offset| {
        let prepare = send_prepare(&config, offset + 1, parent, offset);
        parent = prepare.header().checksum;
        prepare
    });
    let single_body_len = prepares[0].as_slice()[size_of::<PrepareHeader>()..].len() as u64;
    // Two single-message batches fill a segment, so offsets 0..2 fill segment 0
    // and offsets 2..4 live in segment 2.
    let segment_size = IggyByteSize::from(2 * single_body_len);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        segment_size: Some(segment_size),
        preallocate_segments: Some(false),
        ..Default::default()
    };
    drop(
        build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(&config),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: 0,
                created_op: 0,
                created_at_us: 0,
                runtime_options: runtime.into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
            ReplicaSet::all(REPLICAS),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap(),
    );
    let wal = Path::new(&config.get_partition_path(1, 1, 0)).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    for prepare in prepares {
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    write_receipt_checkpoint(&wal, &config, namespace, 2, 2);
    journal.checkpoint(2).await.unwrap();
    drop(journal);

    let partitions_config = solo_partitions_config(&config);
    std::fs::remove_file(partitions_config.get_messages_path(1, 1, 0, 0)).unwrap();
    std::fs::remove_file(partitions_config.get_index_path(1, 1, 0, 0)).unwrap();
    let stray_log = partitions_config.get_messages_path(1, 1, 0, 3);
    let stray_index = partitions_config.get_index_path(1, 1, 0, 3);
    std::fs::write(&stray_log, []).unwrap();
    std::fs::write(&stray_index, []).unwrap();
    let (store, _) =
        open_partition_superblock(&config.get_partition_path(1, 1, 0), test_identity(), 0)
            .await
            .unwrap();
    store
        .write(
            &VsrState {
                commit_max: 0,
                offset_frontier: 4,
                offset_reserved: 4,
                ..recorded_state(0, 0)
            }
            .to_bytes(),
        )
        .await
        .unwrap();
    drop(store);

    let partitions = solo_partitions(&config);
    let partition = Box::pin(load_partition(
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        partitions.config(),
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await
    .unwrap();
    assert!(!Path::new(&stray_log).exists());
    assert!(!Path::new(&stray_index).exists());
    assert_eq!(partition.log.active_segment().start_offset, 2);
    drop(partition);

    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    write_receipt_checkpoint(&wal, &config, namespace, 4, 4);
    journal.checkpoint(4).await.unwrap();
    drop(journal);

    let reloaded = Box::pin(load_partition(
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        partitions.config(),
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await
    .unwrap();
    assert_eq!(reloaded.log.segments()[0].start_offset, 2);
    assert_eq!(reloaded.log.active_segment().start_offset, 4);
}

#[compio::test]
async fn loading_after_retention_preserves_the_wal_owned_tail_when_the_logical_chain_is_empty() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut parent = 0;
    let prepares = [0, 1].map(|offset| {
        let prepare = send_prepare(&config, offset + 1, parent, offset);
        parent = prepare.header().checksum;
        prepare
    });
    let tail_body = prepares[1].as_slice()[size_of::<PrepareHeader>()..].to_vec();
    // One batch fills a segment, so the second batch starts the next one.
    let segment_size = IggyByteSize::from(tail_body.len() as u64);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        segment_size: Some(segment_size),
        preallocate_segments: Some(false),
        ..Default::default()
    };
    drop(
        build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(&config),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: 0,
                created_op: 0,
                created_at_us: 0,
                runtime_options: runtime.into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
            ReplicaSet::all(REPLICAS),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap(),
    );
    let wal = Path::new(&config.get_partition_path(1, 1, 0)).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    for prepare in prepares {
        journal.append(prepare.into_frozen()).await.unwrap();
    }
    write_receipt_checkpoint(&wal, &config, namespace, 1, 1);
    journal.checkpoint(1).await.unwrap();
    drop(journal);
    let partitions_config = solo_partitions_config(&config);
    std::fs::remove_file(partitions_config.get_messages_path(1, 1, 0, 0)).unwrap();
    std::fs::remove_file(partitions_config.get_index_path(1, 1, 0, 0)).unwrap();
    let partitions = solo_partitions(&config);
    let partition = Box::pin(load_partition(
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        partitions.config(),
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await
    .unwrap();
    assert_eq!(partition.log.active_segment().start_offset, 1);
    assert_eq!(partition.log.active_segment().size.as_bytes_u64(), 0);
    assert!(partition.log.messages_writers().last().unwrap().is_none());
    assert_eq!(
        std::fs::read(partitions_config.get_messages_path(1, 1, 0, 1)).unwrap(),
        tail_body
    );
    drop(partition);
    let recovered = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(recovered.head(), 2);
    assert_eq!(
        recovered.prepares().await.unwrap()[1].as_slice()[size_of::<PrepareHeader>()..],
        tail_body
    );
}
