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
use bytes::Bytes;
use configs::server::ServerConfig;
use consensus::Sequencer;
use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
use iggy_binary_protocol::requests::system::SessionIdentity;
use iggy_binary_protocol::{Command, Operation, PrepareHeader, WireEncode};
use iggy_common::ConsumerKind;
use journal::DurableAppend;
use journal::superblock::SuperblockStore;
use partitions::PartitionPathLayout;
use server_common::Message;
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::ShardId;
use std::fs::Permissions;
use std::os::unix::fs::PermissionsExt;

const CLUSTER: u128 = 7;
const REPLICA: u8 = 1;
const REPLICAS: u8 = 3;
const OFFSETS_MAGIC: &[u8; 4] = b"ICO1";
const OFFSETS_VERSION: u8 = 9;
const RETRY_CHECKPOINT_MAGIC: &[u8; 4] = b"IRP2";

#[compio::test]
async fn given_uninitialized_singleton_when_booting_should_finish_initialization() {
    Box::pin(assert_uninitialized_partition_recovers(1)).await;
}

#[compio::test]
async fn given_uninitialized_replica_when_booting_should_finish_initialization() {
    Box::pin(assert_uninitialized_partition_recovers(REPLICAS)).await;
}

async fn assert_uninitialized_partition_recovers(replica_count: u8) {
    const REVISION: u64 = 7;
    let namespace = IggyNamespace::new(1, 1, 0);
    for interrupted in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        let directory = config.get_partition_path(1, 1, 0);
        if interrupted {
            create_partition_file_hierarchy(1, 1, 0, partitions.config())
                .await
                .unwrap();
            record_created_revision(&directory, REVISION).await.unwrap();
            open_partition_superblock(
                &directory,
                ReplicaIdentity {
                    cluster: CLUSTER,
                    replica_id: 0,
                    replica_count,
                },
                0,
            )
            .await
            .unwrap();
        }
        let recovered = load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0),
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(replica_count),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap()
        .expect("a partition that never initialized must finish its committed creation");
        assert!(
            !recovered.requires_state_transfer(),
            "first initialization has no missing history to transfer; interrupted={interrupted}"
        );
        assert!(
            journal::PartitionPrepareJournal::has_published_frontier(
                &Path::new(&directory).join(format!("prepares-{REVISION}"))
            )
            .await
            .unwrap()
        );
    }
}

#[compio::test]
async fn given_initialized_partition_when_directory_lost_should_preserve_recovery_fence() {
    const REVISION: u64 = 7;
    let namespace = IggyNamespace::new(1, 1, 0);
    for replica_count in [1, REPLICAS] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        let initialized = build_partition_fresh(
            &config,
            partitions.config(),
            namespace,
            Arc::new(PartitionStats::default()),
            REVISION,
            0,
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(replica_count),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap();
        drop(initialized);
        std::fs::remove_dir_all(config.get_partition_path(1, 1, 0)).unwrap();
        let recovered = load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0),
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(replica_count),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap();
        if replica_count == 1 {
            assert!(
                recovered.is_none(),
                "a singleton must not hide lost history"
            );
        } else {
            assert!(recovered.unwrap().requires_state_transfer());
        }
    }
}

#[compio::test]
async fn given_storage_younger_than_an_unrecorded_partition_when_loading_should_refuse_a_singleton_and_rebuild_a_wider_member_as_lost()
 {
    const REVISION: u64 = 7;
    const EPOCH: u64 = 1_000 * STORAGE_EPOCH_SKEW_MICROS;
    let namespace = IggyNamespace::new(1, 1, 0);
    for (replica_count, created_at, served, lost) in [
        (1, EPOCH - 2 * STORAGE_EPOCH_SKEW_MICROS, false, true),
        (1, EPOCH - STORAGE_EPOCH_SKEW_MICROS / 2, true, false),
        (1, EPOCH + 1, true, false),
        (REPLICAS, EPOCH - 2 * STORAGE_EPOCH_SKEW_MICROS, true, true),
        (REPLICAS, EPOCH + 1, true, false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        std::fs::create_dir_all(config.get_system_path()).unwrap();
        record_storage_epoch(&config.get_system_path(), EPOCH)
            .await
            .unwrap();
        let loaded = load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(
                0,
                namespace.inner(),
                IggyTimestamp::from(created_at),
                REVISION,
                0,
            ),
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(replica_count),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap();
        let context = format!("replicas={replica_count} created_at={created_at}");
        assert_eq!(loaded.is_some(), served, "{context}");
        assert_eq!(partitions.is_tombstoned(&namespace), !served, "{context}");
        if let Some(partition) = loaded
            && replica_count > 1
        {
            assert_eq!(partition.requires_state_transfer(), lost, "{context}");
            assert_eq!(
                partition.consensus().recovery_election_allowed(),
                !lost,
                "{context}: a lost copy elects nothing on its empty log"
            );
        }
    }
}

/// The reconciler's path: a partition whose directory went with the
/// storage reaches the fresh build. Boot's loader sends it there too.
#[compio::test]
async fn given_storage_younger_than_an_unrecorded_partition_when_building_fresh_should_refuse_a_singleton_and_keep_a_wider_member_out_of_elections()
 {
    const REVISION: u64 = 7;
    const EPOCH: u64 = 1_000 * STORAGE_EPOCH_SKEW_MICROS;
    let namespace = IggyNamespace::new(1, 1, 0);
    for (replica_count, created_at, built, lost) in [
        (1, EPOCH - 2 * STORAGE_EPOCH_SKEW_MICROS, false, true),
        (1, EPOCH + 1, true, false),
        (REPLICAS, EPOCH - 2 * STORAGE_EPOCH_SKEW_MICROS, true, true),
        (REPLICAS, EPOCH + 1, true, false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        std::fs::create_dir_all(config.get_system_path()).unwrap();
        record_storage_epoch(&config.get_system_path(), EPOCH)
            .await
            .unwrap();
        let result = build_partition_fresh(
            &config,
            &solo_partitions_config(&config),
            namespace,
            Arc::new(PartitionStats::default()),
            REVISION,
            created_at,
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(replica_count),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await;
        let context = format!("replicas={replica_count} created_at={created_at}");
        match result {
            Ok(partition) => {
                assert!(built, "{context}");
                assert_eq!(partition.requires_state_transfer(), lost, "{context}");
                assert_eq!(
                    partition.consensus().recovery_election_allowed(),
                    !lost,
                    "{context}"
                );
            }
            Err(error) => {
                assert!(!built, "{context}");
                assert!(
                    matches!(error, ServerError::PartitionLostWithStorage { .. }),
                    "{context}"
                );
            }
        }
    }
}

#[compio::test]
async fn given_initialized_singleton_when_rebuilding_lost_directory_should_refuse() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    drop(build_solo_partition(&config).await.unwrap());
    std::fs::remove_dir_all(config.get_partition_path(1, 1, 0)).unwrap();
    assert!(
        build_solo_partition(&config).await.is_err(),
        "reconciliation must not bypass the initialized partition's missing-history fence"
    );
}

#[compio::test]
async fn given_uncertified_view_when_loading_or_rebuilding_should_persist_creation_floor() {
    const CREATED_VIEW: u32 = 2;
    let namespace = IggyNamespace::new(1, 1, 0);
    for (use_loader, old_view) in [
        (true, None),
        (false, None),
        (true, Some(CREATED_VIEW - 1)),
        (false, Some(CREATED_VIEW - 1)),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        let partitions_config = solo_partitions_config(&config);
        let fresh = build_partition_fresh(
            &config,
            &partitions_config,
            namespace,
            Arc::new(PartitionStats::default()),
            0,
            0,
            TopicRuntimeOptions::default(),
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            CREATED_VIEW,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap();
        assert_eq!(fresh.consensus().view(), CREATED_VIEW);
        assert!(fresh.consensus().needs_superblock_persist());
        drop(fresh);

        std::fs::remove_dir_all(Path::new(&directory).join("prepares-0")).unwrap();

        if let Some(view) = old_view {
            let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
                .await
                .unwrap();
            let state = VsrState {
                commit_max: 0,
                ..recorded_state(view, 0)
            };
            store.write(&state.to_bytes()).await.unwrap();
        }

        let recovered = if use_loader {
            Box::pin(load_partition(
                &config,
                &partitions_config,
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, CREATED_VIEW),
                TopicRuntimeOptions::default(),
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                Rc::new(IggyMessageBus::new(0)),
                None,
            ))
            .await
        } else {
            build_partition_fresh(
                &config,
                &partitions_config,
                namespace,
                Arc::new(PartitionStats::default()),
                0,
                0,
                TopicRuntimeOptions::default(),
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                CREATED_VIEW,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await
        }
        .unwrap();
        assert_eq!(
            recovered.consensus().status(),
            consensus::Status::Recovering
        );
        assert_eq!(
            recovered.consensus().log_view(),
            0,
            "creation metadata must not certify the recovered log"
        );
        assert!(recovered.consensus().needs_superblock_persist());
        assert_eq!(recovered.consensus().view(), CREATED_VIEW);
        assert!(recovered.persist_superblock_if_needed().await);
        assert!(!recovered.consensus().needs_superblock_persist());
        drop(recovered);
        let (_, recorded) = open_partition_superblock(&directory, test_identity(), CREATED_VIEW)
            .await
            .unwrap();
        let recorded = recorded.unwrap();
        assert_eq!(recorded.view, CREATED_VIEW);
        assert_eq!(recorded.log_view, 0);
    }
}

#[compio::test]
async fn given_durable_state_below_creation_view_when_loading_should_refuse_unchanged() {
    const CREATED_VIEW: u32 = 2;
    let namespace = IggyNamespace::new(1, 1, 0);
    for state in [recorded_state(1, 1), recorded_state(3, 1)] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
            .await
            .unwrap();
        store.write(&state.to_bytes()).await.unwrap();
        drop(store);
        let partitions = solo_partitions(&config);
        let loaded = load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, CREATED_VIEW),
            TopicRuntimeOptions::default(),
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap();
        assert!(loaded.is_none());
        assert!(partitions.is_tombstoned(&namespace));
        let (_, recovered) = open_partition_superblock(&directory, test_identity(), 0)
            .await
            .unwrap();
        assert_eq!(
            recovered,
            Some(state),
            "refusal must preserve contradictory durable state"
        );
        assert!(!Path::new(&format!("{directory}.fenced.0")).exists());
        assert!(matches!(
            build_partition_fresh(
                &config,
                partitions.config(),
                namespace,
                Arc::new(PartitionStats::default()),
                0,
                0,
                TopicRuntimeOptions::default(),
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                CREATED_VIEW,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await,
            Err(ServerError::PartitionViewBelowCreation { .. }),
        ));
    }
}

#[compio::test]
async fn given_certified_wal_below_creation_view_when_loading_should_refuse_unchanged() {
    const CREATED_VIEW: u32 = 2;
    const LOG_VIEW: u32 = 1;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let directory = config.get_partition_path(1, 1, 0);
    let wal = Path::new(&directory).join("prepares-0");
    create_dir_all(&directory).await.unwrap();
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    journal.certify_log_view(LOG_VIEW, 0, 0).await.unwrap();
    drop(journal);
    let partitions = solo_partitions(&config);
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, CREATED_VIEW);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        preallocate_segments: Some(false),
        ..Default::default()
    };
    let result = Box::pin(load_partition(
        &config,
        partitions.config(),
        namespace,
        Arc::new(PartitionStats::default()),
        &metadata,
        runtime,
        CLUSTER,
        REPLICA,
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await;
    assert!(matches!(
        result,
        Err(ServerError::PartitionWalViewBelowCreation {
            dir,
            log_view: LOG_VIEW,
            created_view: CREATED_VIEW,
        }) if dir == wal
    ));
    let loaded = load_partition_or_fence(
        &config,
        namespace,
        Arc::new(PartitionStats::default()),
        &metadata,
        runtime,
        CLUSTER,
        REPLICA,
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    )
    .await
    .map(|(partition, _)| partition)
    .unwrap();
    assert!(loaded.is_none());
    assert!(partitions.is_tombstoned(&namespace));
    assert!(!Path::new(&format!("{directory}.fenced.0")).exists());
    let journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.certified_log_view(), Some(LOG_VIEW));
}

#[compio::test]
async fn given_directory_of_an_older_incarnation_when_loading_should_delete_it_and_probe() {
    const LEFTOVER_REVISION: u64 = 1;
    const CREATED_REVISION: u64 = 2;
    const CREATED_VIEW: u32 = 2;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    drop(build_incarnation(&config, LEFTOVER_REVISION, CREATED_VIEW).await);
    // The deleted incarnation had moved past its creation view, so its
    // superblock passes the creation floor and only the marker tells.
    let leftover_view = CREATED_VIEW + 3;
    let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
        .await
        .unwrap();
    store
        .write(&recorded_state(leftover_view, leftover_view).to_bytes())
        .await
        .unwrap();
    drop(store);
    let partitions = solo_partitions(&config);

    let partition = load_incarnation(&config, &partitions, CREATED_REVISION, CREATED_VIEW)
        .await
        .expect("a dead incarnation's directory must not fence the new one");
    assert_eq!(
        partition.consensus().view(),
        CREATED_VIEW,
        "the dead incarnation's view must not be adopted"
    );
    assert_eq!(
        partition.consensus().status(),
        consensus::Status::Recovering,
        "a replica that found a leftover must not count toward quorums before a peer answers"
    );
    assert_eq!(partition.consensus().log_view(), 0);
    drop(partition);
    assert!(!partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)));
    assert_eq!(
        partitions::read_created_revision(&directory).await.unwrap(),
        Some(CREATED_REVISION)
    );
    let (_, recorded) = open_partition_superblock(&directory, test_identity(), 0)
        .await
        .unwrap();
    assert!(recorded.is_none_or(|state| state.view == CREATED_VIEW));
}

#[compio::test]
async fn given_directory_of_a_newer_incarnation_when_loading_should_defer_until_metadata_catches_up()
 {
    const COMMITTED_REVISION: u64 = 2;
    const DIRECTORY_REVISION: u64 = 3;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    drop(build_incarnation(&config, DIRECTORY_REVISION, 0).await);
    let segment = solo_partitions_config(&config).get_messages_path(1, 1, 0, 0);
    let partitions = solo_partitions(&config);

    assert!(
        load_incarnation(&config, &partitions, COMMITTED_REVISION, 0)
            .await
            .is_none()
    );
    assert!(
        !partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)),
        "a deferral must leave the namespace for a later pass"
    );
    assert_eq!(
        partitions::read_created_revision(&directory).await.unwrap(),
        Some(DIRECTORY_REVISION)
    );
    assert!(Path::new(&segment).exists());

    assert!(
        load_incarnation(&config, &partitions, DIRECTORY_REVISION, 0)
            .await
            .is_some(),
        "once metadata names the directory's incarnation, it loads"
    );
}

#[compio::test]
async fn given_retirement_fence_when_restarting_should_require_a_new_incarnation() {
    const REVISION: u64 = 7;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    drop(build_incarnation(&config, REVISION, 0).await);
    record_partition_retirement_fence(&config.get_system_path(), namespace, REVISION)
        .await
        .unwrap();
    for directory_lost in [false, true] {
        if directory_lost {
            std::fs::remove_dir_all(config.get_partition_path(1, 1, 0)).unwrap();
        }
        let partitions = solo_partitions(&config);
        assert!(
            load_incarnation(&config, &partitions, REVISION, 0)
                .await
                .is_none()
        );
        assert_eq!(partitions.failed_revision(&namespace), Some(REVISION));
        assert!(matches!(
            build_partition_fresh(
                &config,
                &solo_partitions_config(&config),
                namespace,
                Arc::new(PartitionStats::default()),
                REVISION,
                0,
                TopicRuntimeOptions::default(),
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                0,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await,
            Err(ServerError::PartitionRetirementFenced { .. })
        ));
    }
    drop(build_incarnation(&config, REVISION + 1, 0).await);
    assert!(
        load_incarnation(&config, &solo_partitions(&config), REVISION + 1, 0)
            .await
            .is_some()
    );
}

#[compio::test]
async fn given_corrupt_retirement_fence_when_restarting_should_refuse_partition() {
    const REVISION: u64 = 7;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    drop(build_incarnation(&config, REVISION, 0).await);
    let directory = partition_initialization_path(&config.get_system_path(), namespace);
    std::fs::write(Path::new(&directory).join(RETIREMENT_FENCE_FILE), b"torn").unwrap();
    let partitions = solo_partitions(&config);
    assert!(
        load_incarnation(&config, &partitions, REVISION, 0)
            .await
            .is_none()
    );
    assert!(
        record_partition_retirement_fence(&config.get_system_path(), namespace, REVISION)
            .await
            .is_err()
    );
}

#[compio::test]
async fn given_no_recorded_revision_when_loading_should_record_the_committed_one() {
    const CREATED_REVISION: u64 = 4;
    for directory_exists in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        if directory_exists {
            // What an older server leaves: the same files, no marker.
            drop(build_incarnation(&config, CREATED_REVISION, 0).await);
            std::fs::remove_file(Path::new(&directory).join(partitions::CREATED_REVISION_FILE))
                .unwrap();
        }
        let partitions = solo_partitions(&config);

        assert!(
            load_incarnation(&config, &partitions, CREATED_REVISION, 0)
                .await
                .is_some()
        );
        assert_eq!(
            partitions::read_created_revision(&directory).await.unwrap(),
            Some(CREATED_REVISION)
        );
    }
}

#[compio::test]
async fn given_unreadable_recorded_revision_when_loading_should_tombstone_in_place() {
    const CREATED_REVISION: u64 = 1;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    drop(build_incarnation(&config, CREATED_REVISION, 0).await);
    let marker = Path::new(&directory).join(partitions::CREATED_REVISION_FILE);
    std::fs::write(&marker, [0u8; 3]).unwrap();
    let partitions = solo_partitions(&config);

    assert!(
        load_incarnation(&config, &partitions, CREATED_REVISION, 0)
            .await
            .is_none()
    );
    assert!(partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)));
    assert_eq!(std::fs::read(&marker).unwrap(), [0u8; 3]);
    assert!(Path::new(&solo_partitions_config(&config).get_messages_path(1, 1, 0, 0)).exists());
}

#[compio::test]
async fn given_a_failed_hierarchy_sync_when_loading_should_leave_the_directory_unmarked() {
    const CREATED_REVISION: u64 = 1;
    const NOT_LISTABLE: u32 = 0o300;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let directory = config.get_partition_path(1, 1, 0);
    let parent = Path::new(&directory)
        .parent()
        .expect("a partition directory has a parent");
    std::fs::create_dir_all(parent).unwrap();
    let mode = std::fs::metadata(parent).unwrap().permissions().mode();
    std::fs::set_permissions(parent, Permissions::from_mode(NOT_LISTABLE)).unwrap();
    // Root opens the directory anyway, so nothing would fail its sync.
    let blocked = std::fs::read_dir(parent).is_err();
    let partitions = solo_partitions(&config);

    let failed = try_load_incarnation(&config, &partitions, CREATED_REVISION, 0).await;
    let marker = partitions::read_created_revision(&directory).await.unwrap();
    std::fs::set_permissions(parent, Permissions::from_mode(mode)).unwrap();
    if !blocked {
        return;
    }

    assert!(failed.is_err(), "the parent directory cannot be synced");
    assert_eq!(
        marker, None,
        "a marker must prove that the hierarchy sync finished"
    );
    assert!(
        load_incarnation(&config, &partitions, CREATED_REVISION, 0)
            .await
            .is_some(),
        "the retry repeats the sync"
    );
    assert_eq!(
        partitions::read_created_revision(&directory).await.unwrap(),
        Some(CREATED_REVISION)
    );
}

#[compio::test]
#[allow(clippy::too_many_lines)]
async fn given_creation_floor_when_replaying_certified_wal_should_preserve_history_and_view() {
    const CREATED_VIEW: u32 = 2;
    const LOG_VIEW: u32 = 5;
    const PAYLOAD: &[u8] = b"certified-history";
    let namespace = IggyNamespace::new(1, 1, 0);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        preallocate_segments: Some(false),
        ..Default::default()
    };
    for durable_view in [None, Some(LOG_VIEW + 1)] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let partitions_config = solo_partitions_config(&config);
        let fresh = build_partition_fresh(
            &config,
            &partitions_config,
            namespace,
            Arc::new(PartitionStats::default()),
            0,
            0,
            runtime,
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            CREATED_VIEW,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap();
        assert!(!fresh.requires_state_transfer());
        assert_eq!(fresh.consensus().log_view(), CREATED_VIEW);
        drop(fresh);
        let directory = config.get_partition_path(1, 1, 0);
        let mut messages = IggyMessages::with_capacity(1);
        messages.push(IggyMessage {
            header: IggyMessageHeader::default(),
            payload: Bytes::from_static(PAYLOAD),
            user_headers: None,
        });
        let batch = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
        let total = size_of::<PrepareHeader>() + batch.header.total_size();
        let mut prepare = Message::<PrepareHeader>::new(total);
        let body = &mut prepare.as_mut_slice()[size_of::<PrepareHeader>()..];
        batch.header.encode_into(body);
        body[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
        let prepare = prepare.transmute_header(|_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.operation = Operation::SendMessages;
            header.cluster = CLUSTER;
            header.group = namespace.inner();
            header.view = LOG_VIEW;
            header.op = 1;
            header.commit = 1;
            header.size = u32::try_from(total).unwrap();
            header.checksum = header.identity_checksum();
        });
        let checksum = prepare.header().checksum;
        let wal = Path::new(&directory).join("prepares-0");
        let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap();
        journal.append(prepare.into_frozen()).await.unwrap();
        journal
            .certify_log_view(LOG_VIEW, 1, checksum)
            .await
            .unwrap();
        drop(journal);
        if let Some(view) = durable_view {
            let (store, _) = open_partition_superblock(&directory, test_identity(), CREATED_VIEW)
                .await
                .unwrap();
            let state = VsrState {
                commit_max: 1,
                ..recorded_state(view, LOG_VIEW)
            };
            store.write(&state.to_bytes()).await.unwrap();
        }
        let recovered = Box::pin(load_partition(
            &config,
            &partitions_config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, CREATED_VIEW),
            runtime,
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            None,
        ))
        .await
        .unwrap();
        assert_eq!(
            recovered.consensus().view(),
            durable_view.unwrap_or(LOG_VIEW)
        );
        assert_eq!(recovered.consensus().log_view(), LOG_VIEW);
        assert_eq!(recovered.consensus().sequencer().current_sequence(), 1);
        assert_eq!(recovered.consensus().commit_max(), 1);
        assert!(!recovered.requires_state_transfer());
        let stored = recovered.log.journal().inner.repair_entry(1).unwrap();
        assert!(
            stored
                .as_slice()
                .windows(PAYLOAD.len())
                .any(|bytes| bytes == PAYLOAD)
        );
        drop(recovered);
        let journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap();
        assert_eq!(journal.certified_log_view(), Some(LOG_VIEW));
        assert_eq!(journal.head(), 1);
    }
}

#[compio::test]
async fn missing_or_corrupt_retry_checkpoints_fence_only_the_partition() {
    let namespace = IggyNamespace::new(1, 1, 0);
    for checkpoint in [None, Some(b"corrupt receipt checkpoint".as_slice())] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        drop(build_solo_partition(&config).await.unwrap());
        let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
        let wal = directory.join("prepares-0");
        let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap();
        let identity = SessionIdentity {
            client_id: 1,
            session: 1,
            metadata_watermark: 2,
        };
        let body = identity.to_bytes();
        let total = size_of::<PrepareHeader>() + body.len();
        let mut prepare = Message::<PrepareHeader>::new(total);
        prepare.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
        let prepare = prepare.transmute_header(|_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.operation = Operation::RetireSession;
            header.cluster = CLUSTER;
            header.group = namespace.inner();
            header.op = 1;
            header.retry_capacity = u32::try_from(config.partition.dedup_clients_max).unwrap();
            header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
            header.session = 1;
            header.request = identity.metadata_watermark;
            header.size = u32::try_from(total).unwrap();
            header.checksum = header.identity_checksum();
        });
        journal.append(prepare.into_frozen()).await.unwrap();
        journal.checkpoint(1).await.unwrap();
        drop(journal);
        if let Some(checkpoint) = checkpoint {
            std::fs::write(wal.join("receipts-1.checkpoint"), checkpoint).unwrap();
        }
        let partitions = solo_partitions(&config);
        let outcome = load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap();
        assert!(
            outcome.is_none(),
            "unusable retry protection must refuse this partition"
        );
        assert!(wal.exists(), "refusal must retain the WAL evidence");
        if let Some(checkpoint) = checkpoint {
            assert_eq!(
                std::fs::read(wal.join("receipts-1.checkpoint")).unwrap(),
                checkpoint
            );
        }
    }
}

#[compio::test]
async fn given_solo_segments_without_wal_when_reloaded_should_refuse_and_preserve_bytes() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    drop(build_solo_partition(&config).await.unwrap());
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let log_path = directory.join("00000000000000000000.log");
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader::default(),
        payload: Bytes::from_static(b"retained-without-retry-history"),
        user_headers: None,
    });
    let batch = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
    let mut bytes = vec![0; batch.header.total_size()];
    batch.header.encode_into(&mut bytes);
    bytes[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    std::fs::write(&log_path, &bytes).unwrap();
    std::fs::remove_dir_all(directory.join("prepares-0")).unwrap();

    for _ in 0..2 {
        let partitions = solo_partitions(&config);
        let recovered = load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap();
        assert!(
            recovered.is_none(),
            "missing retry history must fence the partition"
        );
        assert_eq!(std::fs::read(&log_path).unwrap(), bytes);
        assert!(!directory.join("prepares-0").exists());
    }
}

/// The store may hold every segment this partition ever stored, and
/// still only a prefix of what it acknowledged, so a tiered partition
/// whose disk lost every `.log` is not rebuilt from it.
#[compio::test]
async fn given_a_tiered_singleton_without_a_chain_or_a_log_when_loading_should_refuse_without_planting_a_segment()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let runtime = TopicRuntimeOptions {
        tiered_storage: true,
        preallocate_segments: Some(false),
        ..TopicRuntimeOptions::default()
    };
    drop(
        build_partition_fresh(
            &config,
            &solo_partitions_config(&config),
            namespace,
            Arc::new(PartitionStats::default()),
            0,
            0,
            runtime,
            CLUSTER,
            0,
            ReplicaSet::all(1),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap(),
    );
    let partitions_config = solo_partitions_config(&config);
    let directory = config.get_partition_path(1, 1, 0);
    let log_path = partitions_config.get_messages_path(1, 1, 0, 0);
    std::fs::remove_file(&log_path).unwrap();
    assert!(!Path::new(&partitions::segment_chain::chain_path(&directory)).exists());
    let view = StoreView {
        request: StoreViewRequest {
            prefix: partitions::object_prefix(namespace, 0),
            from: 0,
            front: 100,
            local_sealed: Vec::new(),
        },
        listed: BTreeMap::new(),
        logs: BTreeMap::new(),
        manifest: ManifestRead::Absent,
    };

    for store_view in [None, Some(&view)] {
        let partitions = solo_partitions(&config);
        let (partition, chain) = load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            runtime,
            CLUSTER,
            0,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            store_view,
        )
        .await
        .unwrap();

        assert!(partition.is_none());
        assert_eq!(chain, ChainRecovery::Refused);
        assert!(partitions.is_tombstoned(&namespace));
        assert!(!Path::new(&log_path).exists(), "a segment was planted");
        assert!(
            !Path::new(&partitions::segment_chain::chain_path(&directory)).exists(),
            "a chain was created"
        );
        assert!(
            Path::new(&partitions_config.get_index_path(1, 1, 0, 0)).exists(),
            "the index the loader found was swept"
        );
    }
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
            &solo_partitions_config(&config),
            namespace,
            Arc::new(PartitionStats::default()),
            0,
            0,
            runtime,
            CLUSTER,
            REPLICA,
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
    let mut protection = OFFSETS_MAGIC.to_vec();
    protection.push(OFFSETS_VERSION);
    // next_offset, emptied_at, required_metadata_frontier
    for value in [1_u64, 0, 0] {
        protection.extend_from_slice(&value.to_le_bytes());
    }
    protection.extend_from_slice(
        &u32::try_from(config.partition.dedup_clients_max)
            .unwrap()
            .to_le_bytes(),
    );
    protection.extend_from_slice(&[0; (ConsumerKind::COUNT + 1) * size_of::<u32>()]);
    protection.extend_from_slice(&0_u32.to_le_bytes());
    protection.push(0);
    protection.extend_from_slice(&0_u32.to_le_bytes());
    protection.push(0);
    protection.extend_from_slice(&0_u128.to_le_bytes());
    protection.extend_from_slice(&0_u32.to_le_bytes());
    protection.extend_from_slice(&0_u64.to_le_bytes());
    protection.extend_from_slice(&0_u32.to_le_bytes());
    protection.extend_from_slice(&consensus::state_artifact_checksum(&protection).to_le_bytes());
    let mut checkpoint = RETRY_CHECKPOINT_MAGIC.to_vec();
    checkpoint.extend_from_slice(&namespace.inner().to_le_bytes());
    checkpoint.extend_from_slice(&0_u64.to_le_bytes());
    checkpoint.extend_from_slice(&1_u64.to_le_bytes());
    checkpoint.extend_from_slice(&protection);
    checkpoint.extend_from_slice(&consensus::state_artifact_checksum(&checkpoint).to_le_bytes());
    std::fs::write(wal.join("receipts-1.checkpoint"), checkpoint).unwrap();
    journal.checkpoint(1).await.unwrap();
    drop(journal);
    let partitions_config = solo_partitions_config(&config);
    std::fs::remove_file(partitions_config.get_messages_path(1, 1, 0, 0)).unwrap();
    std::fs::remove_file(partitions_config.get_index_path(1, 1, 0, 0)).unwrap();
    let partitions = solo_partitions(&config);
    let partition = Box::pin(load_partition(
        &config,
        partitions.config(),
        namespace,
        Arc::new(PartitionStats::default()),
        &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
        runtime,
        CLUSTER,
        REPLICA,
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
async fn corrupt_prepare_wal_is_quarantined_without_losing_the_recovery_fence() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Persisted,
        preallocate_segments: Some(false),
        ..Default::default()
    };
    drop(
        build_partition_fresh(
            &config,
            &solo_partitions_config(&config),
            namespace,
            Arc::new(PartitionStats::default()),
            0,
            0,
            runtime,
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap(),
    );
    let directory = config.get_partition_path(1, 1, 0);
    let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
        .await
        .unwrap();
    let state = recorded_state(3, 2);
    store.write(&state.to_bytes()).await.unwrap();
    drop(store);
    let frontier = Path::new(&directory).join("prepares-0/frontier");
    let mut corrupt = std::fs::read(&frontier).unwrap();
    // Every slot: the frontier alternates between two of them, and one
    // damaged copy is recoverable by design, so damaging a single slot
    // would open the partition instead of fencing it.
    for slot in corrupt.chunks_mut(journal::partition_journal::PARTITION_WAL_BLOCK_SIZE) {
        slot[0] ^= u8::MAX;
    }
    std::fs::write(&frontier, &corrupt).unwrap();
    let partitions = solo_partitions(&config);
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);

    for _ in 0..2 {
        let partition = load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &metadata,
            runtime,
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap()
        .unwrap();
        assert!(partition.requires_state_transfer());
        assert!(partition.consensus().view() >= state.view);
        let (_, recovered) = open_partition_superblock(&directory, test_identity(), 0)
            .await
            .unwrap();
        assert_eq!(recovered.as_ref(), Some(&state));
    }
    assert_eq!(
        std::fs::read(format!("{directory}.fenced.0/prepares-0/frontier")).unwrap(),
        corrupt,
    );
}

fn recorded_state(view: u32, log_view: u32) -> VsrState {
    VsrState {
        cluster: CLUSTER,
        replica_id: REPLICA,
        replica_count: REPLICAS,
        view,
        log_view,
        commit_max: 42,
        checkpoint_op: 0,
        checkpoint_checksum: 0,
        offset_frontier: 0,
        offset_reserved: 0,
        adopted_view: None,
    }
}

/// The solo shape the reservation is scoped to, with a claim already
/// recorded and nothing flushed behind it.
fn reserved_solo_state(reserved: u64) -> VsrState {
    VsrState {
        replica_id: 0,
        replica_count: 1,
        commit_max: 0,
        offset_reserved: reserved,
        ..recorded_state(0, 0)
    }
}

fn partition_dir(root: &tempfile::TempDir) -> String {
    root.path().join("partition").to_string_lossy().into_owned()
}

const fn test_identity() -> ReplicaIdentity {
    ReplicaIdentity {
        cluster: CLUSTER,
        replica_id: REPLICA,
        replica_count: REPLICAS,
    }
}

/// The offset reservation is solo-only, so every test that touches it builds
/// under this identity.
const fn solo_identity() -> ReplicaIdentity {
    ReplicaIdentity {
        cluster: CLUSTER,
        replica_id: 0,
        replica_count: 1,
    }
}

fn solo_config(root: &tempfile::TempDir) -> ServerConfig {
    ServerConfig {
        path: root.path().to_string_lossy().into_owned(),
        ..ServerConfig::default()
    }
}

async fn build_solo_partition(
    config: &ServerConfig,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    build_partition_fresh(
        config,
        &solo_partitions_config(config),
        IggyNamespace::new(1, 1, 0),
        Arc::new(PartitionStats::default()),
        0,
        0,
        TopicRuntimeOptions::default(),
        CLUSTER,
        0,
        ReplicaSet::all(1),
        0,
        Rc::new(IggyMessageBus::new(0)),
    )
    .await
}

/// Rooted where `solo_config` puts the server's own paths, so the builder's
/// segment and offset directories land beside the superblock.
fn solo_partitions_config(config: &ServerConfig) -> PartitionsConfig {
    PartitionsConfig {
        messages_required_to_save: 1,
        size_of_messages_required_to_save: IggyByteSize::from(1024_u64),
        validate_checksum: true,
        segment_size: IggyByteSize::from(1_048_576_u64),
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: PartitionPathLayout {
            streams_root: config.get_streams_path(),
        },
    }
}

/// The container the loader tombstones into.
fn solo_partitions(config: &ServerConfig) -> IggyPartitions<Rc<IggyMessageBus>> {
    IggyPartitions::new(ShardId::new(0), solo_partitions_config(config))
}

/// Builds partition 1/1/0 of a three-replica group fresh for the
/// incarnation created at `created_revision`.
async fn build_incarnation(
    config: &ServerConfig,
    created_revision: u64,
    created_view: u32,
) -> IggyPartition<Rc<IggyMessageBus>> {
    build_partition_fresh(
        config,
        &solo_partitions_config(config),
        IggyNamespace::new(1, 1, 0),
        Arc::new(PartitionStats::default()),
        created_revision,
        0,
        TopicRuntimeOptions::default(),
        CLUSTER,
        REPLICA,
        ReplicaSet::all(REPLICAS),
        created_view,
        Rc::new(IggyMessageBus::new(0)),
    )
    .await
    .unwrap()
}

/// Loads partition 1/1/0 the way boot does, with committed metadata naming
/// the incarnation created at `created_revision`.
async fn load_incarnation(
    config: &ServerConfig,
    partitions: &IggyPartitions<Rc<IggyMessageBus>>,
    created_revision: u64,
    created_view: u32,
) -> Option<IggyPartition<Rc<IggyMessageBus>>> {
    try_load_incarnation(config, partitions, created_revision, created_view)
        .await
        .unwrap()
}

async fn try_load_incarnation(
    config: &ServerConfig,
    partitions: &IggyPartitions<Rc<IggyMessageBus>>,
    created_revision: u64,
    created_view: u32,
) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
    let namespace = IggyNamespace::new(1, 1, 0);
    load_partition_or_fence(
        config,
        namespace,
        Arc::new(PartitionStats::default()),
        &Partition::new(
            0,
            namespace.inner(),
            IggyTimestamp::now(),
            created_revision,
            created_view,
        ),
        TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            consumer_offset_durability: iggy_common::Durability::Persisted,
            ..TopicRuntimeOptions::default()
        },
        CLUSTER,
        REPLICA,
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        partitions,
        None,
    )
    .await
    .map(|(partition, _)| partition)
}

/// The reservation the partition left on disk, which is the only copy a
/// restart or a first send can read.
async fn recorded_reservation(dir: &str) -> u64 {
    let (_store, recorded) = open_partition_superblock(dir, solo_identity(), 0)
        .await
        .expect("reopen the partition superblock");
    recorded
        .expect("a partition that recorded a reservation")
        .offset_reserved
}

/// The create claims the first lease block, so the DURABLE record covers the
/// first send before it arrives. Asserting on the returned partition alone
/// would pass with no claim at all: the inline fence at the mint writes the
/// same block on the first send, which is exactly what this moves off the
/// append path.
#[compio::test]
async fn given_a_fresh_solo_partition_when_building_should_record_its_first_claim() {
    let root = tempfile::tempdir().expect("tempdir");
    let config = solo_config(&root);
    let dir = config.get_partition_path(1, 1, 0);

    let partition = build_solo_partition(&config)
        .await
        .expect("build a fresh partition");
    drop(partition);

    assert_eq!(
        recorded_reservation(&dir).await,
        1 + u64::from(config.partition.offset_reservation_lease.get()),
        "the create must leave a full lease block covering offset 0 on disk"
    );
}

/// A rebuild that reads a reservation back must NAME its planted segment for
/// the append point. Named 0, the segment takes the first append's
/// `base_offset` of N instead, `rposition(|s| s.start_offset <= offset)`
/// routes every poll for `0..N-1` into it, and the next boot makes that
/// durable.
#[compio::test]
async fn given_a_recorded_reservation_when_building_fresh_should_plant_at_the_append_point() {
    const RESERVED: u64 = 65_537;
    let root = tempfile::tempdir().expect("tempdir");
    let config = solo_config(&root);
    let dir = config.get_partition_path(1, 1, 0);

    let (store, recovered) = open_partition_superblock(&dir, solo_identity(), 0)
        .await
        .expect("open a fresh partition superblock");
    assert!(recovered.is_none());
    store
        .write(&reserved_solo_state(RESERVED).to_bytes())
        .await
        .expect("record the reservation");
    drop(store);

    let partition = build_solo_partition(&config)
        .await
        .expect("rebuild the partition over its recorded reservation");

    assert_eq!(
        partition.mint_frontier(),
        RESERVED,
        "the append point must resume above every offset the reservation covered"
    );
    assert_eq!(
        partition.offset_frontier(),
        0,
        "nothing was flushed, so the committed frontier names no data"
    );

    let planted: Vec<String> = std::fs::read_dir(&dir)
        .expect("list the partition dir")
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            (path.extension()? == "log")
                .then(|| path.file_name()?.to_str().map(str::to_owned))
                .flatten()
        })
        .collect();
    assert_eq!(
        planted,
        vec![format!("{RESERVED:0>20}.log")],
        "the initial segment must be named for the append point, not offset 0"
    );

    drop(partition);
    assert_eq!(
        recorded_reservation(&dir).await,
        RESERVED,
        "a rebuild resumes ON its recorded reservation, so re-claiming here would \
         burn a lease block and two fsyncs per rebuild"
    );
}

/// One-message `SendMessages` prepare of partition 1/1/0 stamped at
/// `base_offset`, in the shape the partition WAL accepts.
fn send_prepare(
    config: &ServerConfig,
    op: u64,
    parent: u128,
    base_offset: u64,
) -> Message<PrepareHeader> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader::default(),
        payload: Bytes::from_static(b"payload"),
        user_headers: None,
    });
    let mut batch = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
    batch.header.base_offset = base_offset;
    batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
    let total = size_of::<PrepareHeader>() + batch.header.total_size();
    let mut prepare = Message::<PrepareHeader>::new(total);
    let body = &mut prepare.as_mut_slice()[size_of::<PrepareHeader>()..];
    batch.header.encode_into(body);
    body[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
    prepare.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::SendMessages;
        header.cluster = CLUSTER;
        header.group = namespace.inner();
        header.op = op;
        header.retry_capacity = u32::try_from(config.partition.dedup_clients_max).unwrap();
        header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
        header.session = 1;
        header.request = op;
        header.parent = parent;
        header.size = u32::try_from(total).unwrap();
        header.checksum = header.identity_checksum();
    })
}

/// A group that acks before it persists can record a frontier over a tail
/// that a crash then takes from this replica. Boot must leave the append
/// point on the log it recovered: the WAL only extends its own segment
/// tail, so a batch minted at the recorded frontier fences the partition.
#[compio::test]
async fn given_a_frontier_above_the_recovered_log_when_loading_a_replicated_durability_group_should_mint_at_the_wal_tail()
 {
    const RECOVERED_MESSAGES: u64 = 10;
    const LOST_MESSAGES: u64 = 3;
    let root = tempfile::tempdir().expect("tempdir");
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let dir = config.get_partition_path(1, 1, 0);
    drop(build_incarnation(&config, 0, 0).await);
    let wal = Path::new(&dir).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .expect("open the partition WAL");
    let mut parent = 0;
    for offset in 0..RECOVERED_MESSAGES {
        let prepare = send_prepare(&config, offset + 1, parent, offset);
        parent = prepare.header().checksum;
        journal
            .append(prepare.into_frozen())
            .await
            .expect("the WAL keeps the batch");
    }
    drop(journal);
    let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
        .await
        .expect("open the partition superblock");
    store
        .write(
            &VsrState {
                commit_max: 0,
                offset_frontier: RECOVERED_MESSAGES + LOST_MESSAGES,
                ..recorded_state(0, 0)
            }
            .to_bytes(),
        )
        .await
        .expect("record the frontier");
    drop(store);

    let partitions = solo_partitions(&config);
    let mut partition = Box::pin(load_partition(
        &config,
        partitions.config(),
        namespace,
        Arc::new(PartitionStats::default()),
        &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
        TopicRuntimeOptions::default(),
        CLUSTER,
        REPLICA,
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await
    .expect("load the partition");
    let mint_frontier = partition.mint_frontier();
    let op = RECOVERED_MESSAGES + 1;
    partitions::Partition::append_messages(&mut partition, send_prepare(&config, op, parent, 0))
        .await
        .expect("the primary mints the next batch");
    let minted = partition
        .log
        .journal()
        .inner
        .repair_entry(op)
        .expect("the minted batch is journaled");
    drop(partition);

    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .expect("reopen the partition WAL");
    journal
        .append(minted)
        .await
        .expect("the WAL must take the first batch a primary mints after boot");
    assert_eq!(
        mint_frontier, RECOVERED_MESSAGES,
        "the recovered log sets the append point, not the recorded frontier"
    );
}

/// Boot moves a refused chain of a wider group aside, and the rebuilt
/// replica waits for a state transfer. A persisted group anchors the
/// rebuild at its recorded frontier. A group that acks before it persists
/// must not: its record can name offsets that a crash took from every
/// member, and a replica at them refuses every offer of a group that
/// resumed below, so a group of two never commits again.
#[compio::test]
async fn given_a_recorded_frontier_when_rebuilding_a_refused_chain_of_a_wider_group_should_anchor_only_a_persisted_durability_group()
 {
    const FRONTIER: u64 = 13;
    for (durability, anchor) in [
        (iggy_common::Durability::Persisted, FRONTIER),
        (iggy_common::Durability::Replicated, 0),
    ] {
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let partitions_config = solo_partitions_config(&config);
        let namespace = IggyNamespace::new(1, 1, 0);
        let dir = config.get_partition_path(1, 1, 0);
        drop(build_incarnation(&config, 0, 0).await);
        // Without a WAL that owns the tail, an empty segment below another
        // one is a chain that boot refuses.
        std::fs::remove_dir_all(Path::new(&dir).join("prepares-0")).expect("remove the WAL");
        std::fs::File::create(partitions_config.get_messages_path(1, 1, 0, 1))
            .expect("second empty segment log");
        let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
            .await
            .expect("open the partition superblock");
        store
            .write(
                &VsrState {
                    commit_max: 0,
                    offset_frontier: FRONTIER,
                    ..recorded_state(0, 0)
                }
                .to_bytes(),
            )
            .await
            .expect("record the frontier");
        drop(store);

        let partitions = solo_partitions(&config);
        let partition = Box::pin(load_partition_or_fence(
            &config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            TopicRuntimeOptions {
                durability,
                ..TopicRuntimeOptions::default()
            },
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        ))
        .await
        .map(|(partition, _)| partition)
        .expect("boot rebuilds the refused chain")
        .expect("the rebuilt partition");

        assert!(
            std::fs::metadata(format!("{dir}.fenced.0")).is_ok(),
            "{durability:?}: boot did not refuse the chain, so this is not a rebuild"
        );
        assert!(partition.requires_state_transfer(), "{durability:?}");
        assert_eq!(partition.offset_frontier(), anchor, "{durability:?}");
        assert_eq!(partition.mint_frontier(), anchor, "{durability:?}");
        assert_eq!(
            partition.log.active_segment().start_offset,
            anchor,
            "{durability:?}: the chain must be planted where the counters resume"
        );
    }
}

/// A stored consumer offset can name a message that only the WAL holds.
/// The clamp removes an offset above everything the partition minted, in
/// its file too, so the loader must replay the WAL before it clamps.
#[compio::test]
async fn given_a_stored_consumer_offset_inside_wal_data_when_loading_should_keep_the_offset() {
    const WAL_MESSAGES: u64 = 10;
    let root = tempfile::tempdir().expect("tempdir");
    let config = solo_config(&root);
    let partitions_config = solo_partitions_config(&config);
    let namespace = IggyNamespace::new(1, 1, 0);
    drop(build_incarnation(&config, 0, 0).await);
    let wal = Path::new(&config.get_partition_path(1, 1, 0)).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .expect("open the partition WAL");
    let mut parent = 0;
    for offset in 0..WAL_MESSAGES {
        let prepare = send_prepare(&config, offset + 1, parent, offset);
        parent = prepare.header().checksum;
        journal
            .append(prepare.into_frozen())
            .await
            .expect("the WAL keeps the batch");
    }
    drop(journal);
    let offset_file = store_consumer_offset(&partitions_config).await;

    let partition = Box::pin(load_partition(
        &config,
        &partitions_config,
        namespace,
        Arc::new(PartitionStats::default()),
        &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
        TopicRuntimeOptions::default(),
        CLUSTER,
        REPLICA,
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
    ))
    .await
    .expect("load the partition");

    assert_eq!(partition.mint_frontier(), WAL_MESSAGES);
    assert_eq!(
        partition
            .consumer_offsets
            .borrow()
            .get(&STORED_CONSUMER_ID)
            .map(|offset| offset.offset.load(Ordering::Relaxed)),
        Some(STORED_OFFSET),
        "boot clamped an offset inside the WAL data"
    );
    assert!(Path::new(&offset_file).exists());
}

/// Boot moves a refused chain of a wider group aside, and the rebuilt
/// replica waits for a state transfer with counters at 0. Its stored
/// consumer offsets are its only proof that the group committed a message,
/// so the rebuild must not clamp them away.
#[compio::test]
async fn given_a_stored_consumer_offset_when_rebuilding_a_refused_chain_of_a_wider_group_should_keep_the_offset()
 {
    let root = tempfile::tempdir().expect("tempdir");
    let config = solo_config(&root);
    let partitions_config = solo_partitions_config(&config);
    let dir = config.get_partition_path(1, 1, 0);
    drop(build_incarnation(&config, 0, 0).await);
    // Without a WAL that owns the tail, an empty segment below another one
    // is a chain that boot refuses.
    std::fs::remove_dir_all(Path::new(&dir).join("prepares-0")).expect("remove the WAL");
    std::fs::File::create(partitions_config.get_messages_path(1, 1, 0, 1))
        .expect("second empty segment log");
    let offset_file = store_consumer_offset(&partitions_config).await;

    let partitions = solo_partitions(&config);
    let partition = load_incarnation(&config, &partitions, 0, 0)
        .await
        .expect("boot rebuilds the refused chain");

    assert!(
        std::fs::metadata(format!("{dir}.fenced.0")).is_ok(),
        "boot did not refuse the chain, so this is not a rebuild"
    );
    assert!(partition.requires_state_transfer());
    assert_eq!(
        partition.occupied_consumer_offset_count(ConsumerKind::Consumer),
        1
    );
    assert!(
        Path::new(&offset_file).exists(),
        "the rebuild removed the offset file of a replica that waits for a transfer"
    );
}

const STORED_CONSUMER_ID: usize = 7;
const STORED_OFFSET: u64 = 4;

/// Stores offset [`STORED_OFFSET`] for consumer [`STORED_CONSUMER_ID`] of
/// partition 1/1/0 and returns the path of its file.
async fn store_consumer_offset(partitions_config: &PartitionsConfig) -> String {
    let offset_file = format!(
        "{}/{STORED_CONSUMER_ID}",
        partitions_config.get_consumer_offsets_path(1, 1, 0)
    );
    partitions::offset_storage::persist_offset(&offset_file, STORED_OFFSET, true)
        .await
        .expect("store the consumer offset");
    offset_file
}

/// The loader's fence-and-rebuild arm is the claim's SECOND caller. A
/// refused claim is a failed superblock write, not damage, so it has to come
/// back as an error every caller can retry: absorbing it into a tombstone
/// here would darken the namespace for the life of the process over a fault
/// the next attempt may not even hit.
#[compio::test]
async fn given_a_failing_claim_when_rebuilding_a_fenced_chain_should_refuse_not_tombstone() {
    let root = tempfile::tempdir().expect("tempdir");
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let dir = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&dir).expect("partition dir");
    let partitions_config = solo_partitions_config(&config);
    // Two empty segments make the first a NON-tail empty, the refusal a solo
    // group rebuilds through (zero recoverable bytes) instead of tombstoning
    // where it stands.
    for start_offset in [0, 1] {
        std::fs::File::create(partitions_config.get_messages_path(1, 1, 0, start_offset))
            .expect("empty segment log");
    }
    drop(
        journal::PartitionPrepareJournal::open(
            &Path::new(&dir).join("prepares-0"),
            namespace.inner(),
            0,
        )
        .await
        .unwrap(),
    );

    let stats = Arc::new(PartitionStats::default());
    let partitions = solo_partitions(&config);
    let partition_metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    let mut loaded = Box::pin(load_partition_or_fence(
        &config,
        namespace,
        Arc::clone(&stats),
        &partition_metadata,
        TopicRuntimeOptions::default(),
        CLUSTER,
        0,
        ReplicaSet::all(1),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    ));
    // Segment provisioning finishes before the claim's detached file-open
    // task can run. Removing its directory here fails only that claim.
    loop {
        assert!(
            futures::poll!(&mut loaded).is_pending(),
            "the loader must reach the claim before completing"
        );
        if stats.segments_count_inconsistent() == 1 {
            break;
        }
        server_common::yield_to_reactor().await;
    }
    let unavailable = root.path().join("unavailable-partition");
    std::fs::rename(&dir, &unavailable).expect("make the claim's directory unavailable");
    let loaded = loaded.await.map(|(partition, _)| partition);
    std::fs::rename(&unavailable, &dir).expect("restore the partition directory");

    match loaded {
        Err(ServerError::PartitionOffsetReservationClaim { .. }) => {}
        Err(other) => panic!("expected the claim's own refusal, got {other}"),
        Ok(Some(_)) => panic!("the missing directory must fail the rebuild's claim"),
        Ok(None) => panic!("a refused claim must reach the caller, not be absorbed here"),
    }
    assert!(
        std::fs::metadata(format!("{dir}.fenced.0")).is_ok(),
        "the quarantine must have run, or this asserts on the wrong arm"
    );
    assert!(
        !partitions.is_tombstoned(&namespace),
        "a transient write failure must leave the namespace materialisable"
    );
    assert_eq!(
        stats.segments_count_inconsistent(),
        0,
        "the rebuild counted its initial segment before the claim refused, and the \
         retry counts the same file again"
    );
}

#[compio::test]
async fn given_fresh_partition_dir_when_superblock_opened_should_yield_no_state() {
    let root = tempfile::tempdir().expect("tempdir");
    // A not-yet-materialized directory must open as fresh, not error: the
    // helper creates it, since a follower can reach load before its first
    // segment write.
    let (_store, recovered) = open_partition_superblock(&partition_dir(&root), test_identity(), 0)
        .await
        .expect("open a fresh partition superblock");
    assert!(
        recovered.is_none(),
        "an empty superblock is a fresh group, never an error"
    );
}

#[compio::test]
async fn given_recorded_view_when_superblock_reopened_should_recover_state() {
    for (view, log_view, created_view) in [(3, 2, 2), (2, 0, 2), (0, 0, 0)] {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = partition_dir(&root);
        let (store, recovered) = open_partition_superblock(&dir, test_identity(), created_view)
            .await
            .expect("first open");
        assert!(recovered.is_none());
        let state = recorded_state(view, log_view);
        store
            .write(&state.to_bytes())
            .await
            .expect("record the advanced view");
        drop(store);

        let (_store, recovered) = open_partition_superblock(&dir, test_identity(), created_view)
            .await
            .expect("reopen after a restart");
        assert_eq!(
            recovered,
            Some(state),
            "a restarted partition must recover exactly its recorded state"
        );
    }
}

#[compio::test]
async fn given_foreign_cluster_record_when_superblock_opened_should_refuse_boot() {
    let root = tempfile::tempdir().expect("tempdir");
    let dir = partition_dir(&root);
    let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
        .await
        .expect("first open");
    let foreign = VsrState {
        cluster: CLUSTER + 1,
        ..recorded_state(1, 1)
    };
    store
        .write(&foreign.to_bytes())
        .await
        .expect("record a foreign identity");
    drop(store);

    let refused = open_partition_superblock(&dir, test_identity(), 0).await;

    match refused {
        Err(ServerError::PartitionSuperblockIdentityMismatch { field, .. }) => {
            assert_eq!(field, IdentityField::Cluster);
        }
        Err(other) => panic!("expected an identity mismatch, got {other}"),
        Ok(_) => panic!("a copied or misplaced partition directory must refuse boot"),
    }
}
