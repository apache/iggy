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
    reason = "test code discards the results that it does not assert on and reuses names for each \
              step"
)]

use super::placement::StagedCut;
use super::*;
use bytes::Bytes;
use configs::server::ServerConfig;
use consensus::{
    AuthorizedTransition, ConfigurationEpoch, ConfigurationMismatch, GroupConfiguration,
    RecordedConfiguration, ReplicaSet, Sequencer,
};
use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
use iggy_binary_protocol::requests::system::SessionIdentity;
use iggy_binary_protocol::{Command, Operation, PrepareHeader, WireEncode};
use iggy_common::{ConsumerKind, StorageIncarnation};
use journal::DurableAppend;
use journal::superblock::SuperblockStore;
use nix::errno::Errno;
use nix::sys::resource::{Resource, getrlimit, setrlimit};
use partitions::PartitionPathLayout;
use partitions::handover::Handover;
use server_common::Message;
use server_common::send_messages::{
    IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
};
use server_common::sharding::ShardId;
use std::fs::Permissions;
use std::future::poll_fn;
use std::os::unix::fs::PermissionsExt;
use std::pin::pin;
use std::process::Stdio;

mod barrier_chains;
mod disk_records;
mod frontier_rebuilds;
mod placement;
mod retention_recovery;
mod superblocks;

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
async fn given_a_partition_created_inside_clock_skew_when_recovering_the_disk_should_use_the_metadata_revision()
 {
    const REVISION: u64 = 7;
    let namespace = IggyNamespace::new(1, 1, 0);
    for (cutoff, loaded, requires_transfer) in [
        (STORAGE_REVISION_PENDING, false, false),
        (REVISION, true, true),
        (REVISION - 1, true, false),
    ] {
        let root = tempfile::tempdir().expect("data directory");
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        std::fs::create_dir_all(config.get_system_path()).expect("system directory");
        record_storage_revision(&config.get_system_path(), cutoff)
            .await
            .expect("record recovery revision");
        let (partition, _) = load_partition_or_fence(
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition {
                    created_op: REVISION,
                    ..Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0)
                },
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .expect("check partition storage");
        assert_eq!(partition.is_some(), loaded);
        if let Some(partition) = partition {
            assert_eq!(partition.requires_state_transfer(), requires_transfer);
            assert_eq!(
                partition.consensus().awaits_recovery_view(),
                requires_transfer
            );
        }
    }
}

#[compio::test]
async fn given_a_legacy_epoch_when_loading_a_missing_singleton_should_preserve_the_clock_skew_allowance()
 {
    const EPOCH: u64 = 20_000_000;
    for (created_at, served) in [(EPOCH - 10_000_001, false), (EPOCH - 10_000_000, true)] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        let system = config.get_system_path();
        std::fs::create_dir_all(&system).unwrap();
        partitions::write_revision_record(&system, LEGACY_STORAGE_EPOCH, EPOCH)
            .await
            .unwrap();
        date_storage_older_than_its_records(&system).await.unwrap();
        record_storage_revision(&system, 9).await.unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let (loaded, _) = load_partition_or_fence(
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&system).await.unwrap(),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition {
                    created_op: 7,
                    ..Partition::new(0, namespace.inner(), IggyTimestamp::from(created_at), 7, 0)
                },
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .unwrap();
        assert_eq!(loaded.is_some(), served);
        assert_eq!(partitions.is_tombstoned(&namespace), !served);
    }
}

#[compio::test]
async fn given_a_damaged_storage_revision_when_reading_should_refuse_the_record() {
    let root = tempfile::tempdir().expect("system directory");
    let directory = root.path().to_str().expect("directory path");
    record_storage_revision(directory, 23)
        .await
        .expect("publish revision");
    let path = root.path().join(STORAGE_REVISION_FILE);
    let mut bytes = std::fs::read(&path).expect("record");
    bytes[8] = 0;
    std::fs::write(path, bytes).expect("damage the cutoff");
    assert!(storage_revision(directory).await.is_err());
}

#[compio::test]
async fn given_a_damaged_storage_birth_when_reading_should_refuse_the_record() {
    let root = tempfile::tempdir().expect("system directory");
    let directory = root.path().to_str().expect("directory path");
    record_storage_revision(directory, 23)
        .await
        .expect("publish revision");
    let path = root.path().join(STORAGE_BIRTH_FILE);
    let mut bytes = std::fs::read(&path).expect("record");
    bytes[0] ^= 1;
    std::fs::write(path, bytes).expect("damage the birth");
    assert!(StorageDates::read(directory).await.is_err());
}

#[compio::test]
async fn given_a_first_proof_when_its_revision_cannot_be_published_should_have_dated_the_disk() {
    let root = tempfile::tempdir().expect("system directory");
    let directory = root.path().to_str().expect("directory path");
    std::fs::create_dir(root.path().join(format!("{STORAGE_REVISION_FILE}.tmp")))
        .expect("block the revision publish");

    assert!(record_storage_revision(directory, 23).await.is_err());

    let dates = StorageDates::read(directory).await.expect("storage dates");
    assert_eq!((dates.revision, dates.birth), (None, Some(23)));
}

#[compio::test]
async fn given_a_disk_older_than_its_storage_records_when_building_a_copy_it_lacks_should_report_it_never_built()
 {
    const REVISION: u64 = 7;
    const CUTOFF: u64 = 9;
    let root = tempfile::tempdir().expect("data directory");
    let config = solo_config(&root);
    std::fs::create_dir_all(config.get_system_path()).expect("system directory");
    date_storage_older_than_its_records(&config.get_system_path())
        .await
        .expect("date the upgraded disk");
    record_storage_revision(&config.get_system_path(), CUTOFF)
        .await
        .expect("first proof after the upgrade");

    let partition = build_partition_fresh(
        &config,
        StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        &solo_partitions_config(&config),
        FreshPartition {
            namespace: IggyNamespace::new(1, 1, 0),
            stats: Arc::new(PartitionStats::default()),
            created_revision: REVISION,
            created_op: CUTOFF,
            created_at_us: 0,
            runtime_options: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        ReplicaSet::all(REPLICAS),
        0,
        Rc::new(IggyMessageBus::new(0)),
    )
    .await
    .expect("build the copy");

    assert!(!partition.consensus().holds_history_record());
    assert!(
        !partition.consensus().history_gone(),
        "a copy this upgraded disk never built is not one a replaced disk held"
    );
}

#[compio::test]
async fn given_a_foreign_legacy_partition_without_a_wal_when_recovering_should_withhold_its_vote() {
    let root = tempfile::tempdir().expect("data directory");
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let revision = 17;
    let source = config.get_partition_path(2, 3, 0);
    let directory = config.get_partition_path(1, 1, 0);
    let (store, _) = open_partition_superblock(&source, test_identity(), 0)
        .await
        .expect("foreign superblock");
    let legacy = VsrState {
        commit_max: 0,
        ..recorded_state(1, 1)
    };
    store
        .write(&legacy.to_bytes())
        .await
        .expect("foreign durable view");
    drop(store);
    std::fs::create_dir_all(
        std::path::Path::new(&directory)
            .parent()
            .expect("topic directory"),
    )
    .expect("target directory");
    std::fs::rename(&source, &directory).expect("misplaced partition directory");
    std::fs::create_dir_all(config.get_system_path()).expect("system directory");
    record_storage_revision(&config.get_system_path(), revision)
        .await
        .expect("recovered metadata head");
    let partitions = solo_partitions(&config);
    let (partition, _) = load_partition_or_fence(
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &Partition::new(
                0,
                namespace.inner(),
                IggyTimestamp::now(),
                revision,
                0,
            ),
            topic_runtime: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    )
    .await
    .expect("open for recovery");
    let partition = partition.expect("fenced recovery member");
    assert!(partition.requires_state_transfer());
    assert!(partition.consensus().awaits_recovery_view());
    assert!(!partition.consensus().recovery_election_allowed());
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
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    REVISION,
                    0,
                ),
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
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
async fn given_a_copy_restored_from_before_its_initialization_record_when_loading_should_recover_its_view()
 {
    const REVISION: u64 = 7;
    let namespace = IggyNamespace::new(1, 1, 0);
    let root = tempfile::tempdir().expect("data directory");
    let config = solo_config(&root);
    let partitions = solo_partitions(&config);
    let built = build_partition_fresh(
        &config,
        StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        partitions.config(),
        FreshPartition {
            namespace,
            stats: Arc::new(PartitionStats::default()),
            created_revision: REVISION,
            created_op: 0,
            created_at_us: 0,
            runtime_options: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        ReplicaSet::all(REPLICAS),
        0,
        Rc::new(IggyMessageBus::new(0)),
    )
    .await
    .expect("first build");
    assert!(!built.consensus().awaits_recovery_view());
    drop(built);
    std::fs::remove_dir_all(partition_initialization_path(
        &config.get_system_path(),
        namespace,
    ))
    .expect("an image taken before the initialization record");

    let (loaded, _) = load_partition_or_fence(
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &Partition::new(
                0,
                namespace.inner(),
                IggyTimestamp::now(),
                REVISION,
                0,
            ),
            topic_runtime: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    )
    .await
    .expect("load the restored image");

    let loaded = loaded.expect("a copy with its prepare WAL loads");
    assert!(
        loaded.consensus().awaits_recovery_view(),
        "a published WAL frontier proves an earlier life that may have acknowledged"
    );
    assert!(
        loaded.consensus().is_storage_recovering(),
        "its votes stay untrusted until it holds a proven log"
    );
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
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            partitions.config(),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: REVISION,
                created_op: 0,
                created_at_us: 0,
                runtime_options: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
            ReplicaSet::all(replica_count),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap();
        drop(initialized);
        std::fs::remove_dir_all(config.get_partition_path(1, 1, 0)).unwrap();
        let recovered = load_partition_or_fence(
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    REVISION,
                    0,
                ),
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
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
    const CUTOFF: u64 = 9;
    let namespace = IggyNamespace::new(1, 1, 0);
    for stale_record in [false, true] {
        for (replica_count, birth, created_op, served, lost) in [
            (1, CUTOFF, CUTOFF, false, true),
            (1, CUTOFF - 1, CUTOFF, true, false),
            (1, CUTOFF, CUTOFF + 1, true, false),
            (REPLICAS, CUTOFF, CUTOFF, true, true),
            (REPLICAS, CUTOFF, CUTOFF + 1, true, false),
        ] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let partitions = solo_partitions(&config);
            std::fs::create_dir_all(config.get_system_path()).unwrap();
            for revision in [birth, STORAGE_REVISION_PENDING, CUTOFF] {
                record_storage_revision(&config.get_system_path(), revision)
                    .await
                    .unwrap();
            }
            if stale_record {
                let directory = config.get_partition_path(1, 1, 0);
                std::fs::create_dir_all(&directory).unwrap();
                record_created_revision(&directory, REVISION - 1)
                    .await
                    .unwrap();
                record_partition_initialization(&config, namespace, REVISION - 1)
                    .await
                    .unwrap();
            }
            let loaded = load_partition_or_fence(
                PartitionLoad {
                    config: &config,
                    dates: StorageDates::read(&config.get_system_path())
                        .await
                        .expect("storage dates"),
                    namespace,
                    partition_stats: Arc::new(PartitionStats::default()),
                    partition_metadata: &Partition {
                        created_op,
                        ..Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0)
                    },
                    topic_runtime: TopicRuntimeOptions::default().into(),
                    cluster_id: CLUSTER,
                    self_replica_id: 0,
                },
                ReplicaSet::all(replica_count),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .map(|(partition, _)| partition)
            .unwrap();
            let context = format!(
                "replicas={replica_count} birth={birth} created_op={created_op} stale={stale_record}"
            );
            assert_eq!(loaded.is_some(), served, "{context}");
            if served && replica_count == 1 {
                assert!(
                    !partition_needs_initialization(&config, namespace, REVISION)
                        .await
                        .unwrap(),
                    "{context}"
                );
            }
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
}

/// The reconciler's path: a partition whose directory went with the
/// storage reaches the fresh build. Boot's loader sends it there too.
#[compio::test]
async fn given_storage_younger_than_an_unrecorded_partition_when_building_fresh_should_refuse_a_singleton_and_keep_a_wider_member_out_of_elections()
 {
    const REVISION: u64 = 7;
    const CUTOFF: u64 = 9;
    let namespace = IggyNamespace::new(1, 1, 0);
    for (replica_count, birth, created_op, built, lost) in [
        (1, CUTOFF, CUTOFF, false, true),
        (1, CUTOFF - 1, CUTOFF, true, false),
        (1, CUTOFF, CUTOFF + 1, true, false),
        (REPLICAS, CUTOFF, CUTOFF, true, true),
        (REPLICAS, CUTOFF, CUTOFF + 1, true, false),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        std::fs::create_dir_all(config.get_system_path()).unwrap();
        for revision in [birth, STORAGE_REVISION_PENDING, CUTOFF] {
            record_storage_revision(&config.get_system_path(), revision)
                .await
                .unwrap();
        }
        let result = build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(&config),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: REVISION,
                created_op,
                created_at_us: 0,
                runtime_options: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
            ReplicaSet::all(replica_count),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await;
        let context = format!("replicas={replica_count} birth={birth} created_op={created_op}");
        match result {
            Ok(partition) => {
                assert!(built, "{context}");
                if replica_count == 1 {
                    assert!(
                        !partition_needs_initialization(&config, namespace, REVISION)
                            .await
                            .unwrap(),
                        "{context}"
                    );
                }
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

/// A lost wider member's copy of a partition its disk saw created reports
/// no history record, so a roster that never initialized the partition can
/// elect it fresh, until the mark is cleared before its first
/// acknowledgement. A copy possibly lost with an earlier disk reports that separately.
#[compio::test]
async fn given_a_lost_wider_member_when_built_should_hold_no_history_record_until_its_mark_is_cleared()
 {
    const REVISION: u64 = 7;
    const CUTOFF: u64 = 9;
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut lost_config = None;
    for (created_op, birth, lost, gone) in [
        (CUTOFF + 1, CUTOFF, false, false),
        (CUTOFF, CUTOFF - 1, true, false),
        (CUTOFF, CUTOFF, true, true),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        std::fs::create_dir_all(config.get_system_path()).unwrap();
        for revision in [birth, CUTOFF] {
            record_storage_revision(&config.get_system_path(), revision)
                .await
                .unwrap();
        }
        let partition = build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(&config),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: REVISION,
                created_op,
                created_at_us: 0,
                runtime_options: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
            ReplicaSet::all(REPLICAS),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap();
        assert_eq!(
            partition.consensus().holds_history_record(),
            !lost,
            "created at {created_op}, disk born at {birth}"
        );
        assert_eq!(partition.consensus().history_gone(), gone);
        assert_ne!(partition.consensus().incarnation(), 0);
        assert_eq!(
            history_record_pending(&config, namespace, REVISION)
                .await
                .unwrap(),
            lost
        );
        if lost {
            lost_config = Some((root, config));
        }
    }
    let (_root, config) = lost_config.expect("the lost case ran");

    assert!(
        mark_history_pending(&config, namespace, REVISION, false)
            .await
            .unwrap(),
        "the next boot reads the mark the lost build left next to its record"
    );
    assert!(
        !history_record_pending(&config, namespace, REVISION + 1)
            .await
            .unwrap(),
        "a mark names one incarnation"
    );
    clear_history_pending(&config.get_system_path(), namespace)
        .await
        .unwrap();
    assert!(
        !mark_history_pending(&config, namespace, REVISION, false)
            .await
            .unwrap()
    );
}

#[compio::test]
async fn given_an_absent_history_mark_when_retrying_clear_should_require_its_directory_to_sync() {
    let root = tempfile::tempdir().unwrap();
    let system_path = root.path().to_str().unwrap();
    let namespace = IggyNamespace::new(1, 1, 0);
    let directory = partition_initialization_path(system_path, namespace);
    assert!(clear_history_pending(system_path, namespace).await.is_err());
    std::fs::create_dir_all(directory).unwrap();
    clear_history_pending(system_path, namespace).await.unwrap();
}

/// The prepare WAL publishes its frontier as it opens, and a copy with a
/// frontier and no record boots as a first initialization. A lost build
/// that stops there must already have marked that it holds no history.
#[compio::test]
async fn given_a_lost_wider_member_when_its_build_stops_at_the_prepare_wal_should_have_marked_it() {
    const REVISION: u64 = 7;
    const CUTOFF: u64 = 9;
    let namespace = IggyNamespace::new(1, 1, 0);
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    std::fs::create_dir_all(config.get_system_path()).unwrap();
    for revision in [CUTOFF - 1, CUTOFF] {
        record_storage_revision(&config.get_system_path(), revision)
            .await
            .unwrap();
    }
    let partition_dir = config.get_partition_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    std::fs::create_dir_all(&partition_dir).unwrap();
    std::fs::write(
        Path::new(&partition_dir).join(format!("prepares-{REVISION}")),
        b"not a directory",
    )
    .unwrap();

    let result = build_partition_fresh(
        &config,
        StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        &solo_partitions_config(&config),
        FreshPartition {
            namespace,
            stats: Arc::new(PartitionStats::default()),
            created_revision: REVISION,
            created_op: CUTOFF,
            created_at_us: 0,
            runtime_options: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        ReplicaSet::all(REPLICAS),
        0,
        Rc::new(IggyMessageBus::new(0)),
    )
    .await;
    assert!(result.is_err(), "the prepare WAL cannot open over a file");
    assert!(
        history_record_pending(&config, namespace, REVISION)
            .await
            .unwrap()
    );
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
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &partitions_config,
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: 0,
                created_op: 0,
                created_at_us: 0,
                runtime_options: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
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
                PartitionLoad {
                    config: &config,
                    dates: StorageDates::read(&config.get_system_path())
                        .await
                        .expect("storage dates"),
                    namespace,
                    partition_stats: Arc::new(PartitionStats::default()),
                    partition_metadata: &Partition::new(
                        0,
                        namespace.inner(),
                        IggyTimestamp::now(),
                        0,
                        CREATED_VIEW,
                    ),
                    topic_runtime: TopicRuntimeOptions::default().into(),
                    cluster_id: CLUSTER,
                    self_replica_id: REPLICA,
                },
                &partitions_config,
                ReplicaSet::all(REPLICAS),
                Rc::new(IggyMessageBus::new(0)),
                None,
            ))
            .await
        } else {
            build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &partitions_config,
                FreshPartition {
                    namespace,
                    stats: Arc::new(PartitionStats::default()),
                    created_revision: 0,
                    created_op: 0,
                    created_at_us: 0,
                    runtime_options: TopicRuntimeOptions::default().into(),
                    cluster_id: CLUSTER,
                    self_replica_id: REPLICA,
                },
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
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    0,
                    CREATED_VIEW,
                ),
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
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
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                partitions.config(),
                FreshPartition {
                    namespace,
                    stats: Arc::new(PartitionStats::default()),
                    created_revision: 0,
                    created_op: 0,
                    created_at_us: 0,
                    runtime_options: TopicRuntimeOptions::default().into(),
                    cluster_id: CLUSTER,
                    self_replica_id: REPLICA,
                },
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
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &metadata,
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        partitions.config(),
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
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &metadata,
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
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
async fn given_a_record_under_another_configuration_when_loading_should_tombstone_before_consensus()
{
    let namespace = IggyNamespace::new(1, 1, 0);
    let configured = |group: u64, writer: u8, nodes: &[u8]| {
        let incarnations: Vec<_> = nodes
            .iter()
            .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
            .collect();
        VsrState {
            replica_id: writer,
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
            ..recorded_state(1, 1)
        }
    };
    let static_record = |writer: u8| VsrState {
        replica_id: writer,
        ..recorded_state(1, 1)
    };
    let cases = [
        // Identical members reordered: member indices move, the count stays.
        (static_record(1), 1, vec![2, 0, 1], true),
        (
            configured(namespace.inner(), 1, &[0, 1, 2]),
            1,
            vec![2, 0, 1],
            true,
        ),
        // The middle member removed and a new one added: node 2 moves from
        // member 2 to member 1 in a group of the same size.
        (
            configured(namespace.inner(), 2, &[0, 1, 2]),
            2,
            vec![0, 2, 3],
            true,
        ),
        // A record copied from another group of the same size.
        (
            configured(IggyNamespace::new(1, 1, 1).inner(), 1, &[0, 1, 2]),
            1,
            vec![0, 1, 2],
            true,
        ),
        (static_record(1), 1, vec![0, 1, 2], false),
    ];
    for (case, (record, self_node, members, refused)) in cases.into_iter().enumerate() {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        let identity = ReplicaIdentity {
            replica_id: self_node,
            ..test_identity()
        };
        let (store, _) = open_partition_superblock(&directory, identity, 0)
            .await
            .unwrap();
        store.write(&record.to_bytes()).await.unwrap();
        drop(store);
        open_partition_superblock(&directory, identity, 0)
            .await
            .expect("cluster, node id and group size alone accept the record");
        let partitions = solo_partitions(&config);

        let loaded = load_partition_or_fence(
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    0,
                    0,
                ),
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: self_node,
            },
            ReplicaSet::new(&members).unwrap(),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap();

        assert_eq!(loaded.is_none(), refused, "case {case}");
        assert_eq!(partitions.is_tombstoned(&namespace), refused, "case {case}");
        if let Some(loaded) = loaded {
            assert!(loaded.requires_state_transfer());
            assert!(!loaded.consensus().recovery_election_allowed());
        }
    }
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
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &solo_partitions_config(&config),
                FreshPartition {
                    namespace,
                    stats: Arc::new(PartitionStats::default()),
                    created_revision: REVISION,
                    created_op: 0,
                    created_at_us: 0,
                    runtime_options: TopicRuntimeOptions::default().into(),
                    cluster_id: CLUSTER,
                    self_replica_id: REPLICA,
                },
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
    let (superblock, _) =
        open_partition_superblock(&config.get_partition_path(1, 1, 0), test_identity(), 0)
            .await
            .unwrap();
    superblock
        .write(&recorded_state(13, 13).to_bytes())
        .await
        .unwrap();
    drop(superblock);
    std::fs::write(Path::new(&directory).join(RETIREMENT_FENCE_FILE), b"torn").unwrap();
    let partitions = solo_partitions(&config);
    assert!(
        load_incarnation(&config, &partitions, REVISION, 0)
            .await
            .is_none()
    );
    assert_eq!(partitions.refused_view(&namespace, REVISION), Some(13));
    assert!(
        record_partition_retirement_fence(&config.get_system_path(), namespace, REVISION)
            .await
            .is_err()
    );
}

#[compio::test]
async fn given_an_unreadable_superblock_when_loading_should_tombstone_only_a_singleton() {
    let namespace = IggyNamespace::new(1, 1, 0);
    for count in [1, REPLICAS] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        let directory = config.get_partition_path(1, 1, 0);
        std::fs::create_dir_all(Path::new(&directory).join("superblock.a")).unwrap();
        record_created_revision(&directory, 7).await.unwrap();
        let loaded = load_partition_or_fence(
            PartitionLoad {
                config: &config,
                dates: StorageDates::default(),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    7,
                    0,
                ),
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
            ReplicaSet::all(count),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await;
        if count == 1 {
            assert!(matches!(loaded, Ok((None, _))));
        } else {
            assert!(matches!(
                loaded,
                Err(ServerError::PartitionSuperblockIo { .. })
            ));
        }
        assert_eq!(partitions.is_tombstoned(&namespace), count == 1);
    }
}

#[compio::test]
async fn given_no_free_descriptor_when_loading_a_singleton_should_return_the_error_without_tombstoning()
 {
    const OUTCOME_ENV: &str = "IGGY_TEST_SUPERBLOCK_DESCRIPTOR_OUTCOME";
    // Only stdin, stdout and stderr sit below this limit, so every open fails.
    const STANDARD_STREAMS: u64 = 3;
    let namespace = IggyNamespace::new(1, 1, 0);
    let Some(outcome) = std::env::var_os(OUTCOME_ENV) else {
        // The descriptor limit binds the whole process, so the load runs in a child.
        let directory = tempfile::tempdir().expect("tempdir");
        let outcome = directory.path().join("outcome");
        let probe = std::process::Command::new(std::env::current_exe().expect("test binary"))
            .args([
                "--exact",
                "partition_helpers::tests::given_no_free_descriptor_when_loading_a_singleton_should_return_the_error_without_tombstoning",
            ])
            .env(OUTCOME_ENV, &outcome)
            .stdin(Stdio::null())
            .output()
            .expect("run the descriptor probe");
        assert!(
            probe.status.success(),
            "descriptor probe failed: {}",
            String::from_utf8_lossy(&probe.stderr)
        );
        assert_eq!(
            std::fs::read_to_string(outcome).expect("read the probe outcome"),
            format!("{:?}", (Some(Errno::EMFILE as i32), false))
        );
        return;
    };
    let root = tempfile::tempdir().expect("tempdir");
    let config = solo_config(&root);
    let partitions = solo_partitions(&config);
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::create_dir_all(&directory).expect("partition directory");
    record_created_revision(&directory, 7)
        .await
        .expect("record the created revision");
    // Opening the superblock sweeps this file right before it reads the first slot.
    let leftover = Path::new(&directory).join("superblock.a.tmp");
    std::fs::write(&leftover, b"").expect("leave a temporary slot");
    let (soft_limit, hard_limit) = getrlimit(Resource::RLIMIT_NOFILE).expect("descriptor limit");
    let mut exhausted = false;
    let partition = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, 0);
    let mut load = pin!(load_partition_or_fence(
        PartitionLoad {
            config: &config,
            dates: StorageDates::default(),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &partition,
            topic_runtime: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
        ReplicaSet::all(1),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    ));
    let loaded = poll_fn(|context| {
        if !exhausted && !leftover.exists() {
            setrlimit(Resource::RLIMIT_NOFILE, STANDARD_STREAMS, hard_limit)
                .expect("lower the descriptor limit");
            exhausted = true;
        }
        load.as_mut().poll(context)
    })
    .await;
    setrlimit(Resource::RLIMIT_NOFILE, soft_limit, hard_limit)
        .expect("restore the descriptor limit");
    let superblock_error = match loaded {
        Err(ServerError::PartitionSuperblockIo { source, .. }) => source.raw_os_error(),
        _ => None,
    };
    std::fs::write(
        outcome,
        format!(
            "{:?}",
            (superblock_error, partitions.is_tombstoned(&namespace))
        ),
    )
    .expect("write the probe outcome");
}

#[compio::test]
async fn given_a_moved_partition_when_refused_should_use_the_durable_view_of_its_bound_disk() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut partition = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, 5);
    partition.configuration_epoch = 1;
    partition.epoch_view = 8;
    partition.members = Some(ReplicaSet::all(REPLICAS));
    partition.incarnations = (0..REPLICAS)
        .map(|id| StorageIncarnation::from(1 + u128::from(id)))
        .collect();
    let group = GroupPlacement::committed(&partition, None, REPLICAS).unwrap();
    let state = VsrState {
        configuration: Some(Box::new(RecordedConfiguration {
            group: namespace.inner(),
            partition_incarnation: partition.created_revision,
            configuration: group.committed,
        })),
        ..recorded_state(13, 13)
    };
    let (disk, _) =
        open_partition_superblock(&config.get_partition_path(1, 1, 0), test_identity(), 0)
            .await
            .unwrap();
    disk.write(&state.to_bytes()).await.unwrap();
    for (storage, expected) in [
        (partition.incarnations[usize::from(REPLICA)], 13),
        (StorageIncarnation::from(99), 8),
    ] {
        assert_eq!(
            refused_partition_view(
                &config,
                namespace,
                &partition,
                CLUSTER,
                REPLICA,
                Some(storage),
                group
            )
            .await
            .unwrap(),
            Some(expected)
        );
    }
}

#[compio::test]
async fn given_a_refused_copy_when_reading_its_superblock_should_report_its_own_view_or_the_creation_view()
 {
    const CREATED_VIEW: u32 = 5;
    let namespace = IggyNamespace::new(1, 1, 0);
    let partition = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, CREATED_VIEW);
    let own_record = recorded_state(13, 13).to_bytes();
    let foreign_identity = VsrState {
        cluster: CLUSTER + 1,
        ..recorded_state(13, 13)
    };
    let foreign_group = VsrState {
        configuration: Some(Box::new(RecordedConfiguration {
            group: IggyNamespace::new(1, 2, 0).inner(),
            partition_incarnation: partition.created_revision,
            configuration: GroupConfiguration::derived(ReplicaSet::all(REPLICAS)),
        })),
        ..recorded_state(13, 13)
    };
    let flip_checksum: fn(&mut [u8]) = |bytes| {
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
    };
    let unknown_version: fn(&mut [u8]) = |bytes| bytes[5] ^= 1;
    for (case, record, damage, expected_view) in [
        ("absent", None, None, CREATED_VIEW),
        ("own record", Some(own_record.clone()), None, 13),
        (
            "checksum damage",
            Some(own_record.clone()),
            Some(flip_checksum),
            CREATED_VIEW,
        ),
        (
            "unknown format",
            Some(own_record),
            Some(unknown_version),
            CREATED_VIEW,
        ),
        (
            "foreign identity",
            Some(foreign_identity.to_bytes()),
            None,
            CREATED_VIEW,
        ),
        (
            "foreign group",
            Some(foreign_group.to_bytes()),
            None,
            CREATED_VIEW,
        ),
        ("undecodable", Some(vec![0]), None, CREATED_VIEW),
        (
            "below creation",
            Some(recorded_state(13, 1).to_bytes()),
            None,
            CREATED_VIEW,
        ),
    ] {
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        if let Some(record) = record {
            let (superblock, _) = open_partition_superblock(&directory, test_identity(), 0)
                .await
                .expect("open the superblock");
            superblock
                .write(&record)
                .await
                .expect("write the first slot");
            superblock.write(&record).await.expect("write the record");
        }
        if let Some(damage) = damage {
            let path = Path::new(&directory).join("superblock.a");
            let mut bytes = std::fs::read(&path).expect("read the slot");
            damage(&mut bytes);
            std::fs::write(path, bytes).expect("damage one slot");
        }
        let view = refused_partition_view(
            &config,
            namespace,
            &partition,
            CLUSTER,
            REPLICA,
            None,
            ReplicaSet::all(REPLICAS),
        )
        .await
        .expect("read the refused superblock");
        assert_eq!(view, Some(expected_view), "{case}");
    }
}

#[compio::test]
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
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &partitions_config,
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
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    0,
                    CREATED_VIEW,
                ),
                topic_runtime: runtime.into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
            &partitions_config,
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
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    0,
                    0,
                ),
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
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
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    0,
                    0,
                ),
                topic_runtime: TopicRuntimeOptions::default().into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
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
                self_replica_id: 0,
            },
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
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    0,
                    0,
                ),
                topic_runtime: runtime.into(),
                cluster_id: CLUSTER,
                self_replica_id: 0,
            },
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
            PartitionLoad {
                config: &config,
                dates: StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                partition_stats: Arc::new(PartitionStats::default()),
                partition_metadata: &metadata,
                topic_runtime: runtime.into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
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
        storage_recovering: false,
        configuration: None,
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
        StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        &solo_partitions_config(config),
        FreshPartition {
            namespace: IggyNamespace::new(1, 1, 0),
            stats: Arc::new(PartitionStats::default()),
            created_revision: 0,
            created_op: 0,
            created_at_us: 0,
            runtime_options: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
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
        disk_io: config.partition.disk_io,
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
        StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        &solo_partitions_config(config),
        FreshPartition {
            namespace: IggyNamespace::new(1, 1, 0),
            stats: Arc::new(PartitionStats::default()),
            created_revision,
            created_op: 0,
            created_at_us: 0,
            runtime_options: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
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
        PartitionLoad {
            config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            partition_metadata: &Partition::new(
                0,
                namespace.inner(),
                IggyTimestamp::now(),
                created_revision,
                created_view,
            ),
            topic_runtime: TopicRuntimeOptions {
                durability: iggy_common::Durability::Persisted,
                consumer_offset_durability: iggy_common::Durability::Persisted,
                ..TopicRuntimeOptions::default()
            }
            .into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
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

fn write_receipt_checkpoint(
    wal: &Path,
    config: &ServerConfig,
    namespace: IggyNamespace,
    op: u64,
    next_offset: u64,
) {
    let mut protection = OFFSETS_MAGIC.to_vec();
    protection.push(OFFSETS_VERSION);
    // next_offset, emptied_at, required_metadata_frontier
    for value in [next_offset, 0, 0] {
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
    checkpoint.extend_from_slice(&op.to_le_bytes());
    checkpoint.extend_from_slice(&protection);
    checkpoint.extend_from_slice(&consensus::state_artifact_checksum(&checkpoint).to_le_bytes());
    std::fs::write(wal.join(format!("receipts-{op}.checkpoint")), checkpoint).unwrap();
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

#[test]
fn given_a_superblock_when_restoring_durable_view_should_require_the_same_epoch() {
    let static_state = recorded_state(9, 9);
    assert_eq!(
        durable_view_for_epoch(Some(&static_state), ConfigurationEpoch::STATIC),
        Some((9, 9))
    );
    assert_eq!(
        durable_view_for_epoch(Some(&static_state), ConfigurationEpoch::from(1)),
        None
    );

    let incarnations: Vec<StorageIncarnation> = (0..REPLICAS)
        .map(|id| StorageIncarnation::from(1 + u128::from(id)))
        .collect();
    let target_cfg = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::all(REPLICAS),
        &incarnations,
    )
    .expect("target config");
    let epoch_one_state = VsrState {
        configuration: Some(Box::new(RecordedConfiguration {
            group: IggyNamespace::new(1, 1, 0).inner(),
            partition_incarnation: 7,
            configuration: target_cfg,
        })),
        ..recorded_state(4, 4)
    };
    assert_eq!(
        durable_view_for_epoch(Some(&epoch_one_state), ConfigurationEpoch::from(1)),
        Some((4, 4))
    );
    for epoch in [ConfigurationEpoch::STATIC, ConfigurationEpoch::from(2)] {
        assert_eq!(durable_view_for_epoch(Some(&epoch_one_state), epoch), None);
    }
}
