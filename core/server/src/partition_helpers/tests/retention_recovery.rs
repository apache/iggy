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
        &mut ChainRecovery::Kept,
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
        &mut ChainRecovery::Kept,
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
        &mut ChainRecovery::Kept,
    ))
    .await
    .unwrap();
    assert_eq!(reloaded.log.segments()[0].start_offset, 2);
    assert_eq!(reloaded.log.active_segment().start_offset, 4);
}
