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

/// A replica of a tiered partition lost its chain and its first segment,
/// and no tiered floor covers them. Retention that ran before tiering took
/// effect leaves the same front, so the copy cannot tell what it lost. Its
/// peers hold the history: boot sets the files aside, and the copy waits
/// for a state transfer instead of recording its front as the trim point.
#[compio::test]
async fn given_a_replicated_tiered_copy_that_lost_its_chain_and_first_segment_when_loading_should_wait_for_a_state_transfer()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let namespace = IggyNamespace::new(1, 1, 0);
    let directory = config.get_partition_path(1, 1, 0);
    let mut parent = 0;
    let prepares = [0, 1, 2, 3].map(|offset| {
        let prepare = send_prepare(&config, offset + 1, parent, offset);
        parent = prepare.header().checksum;
        prepare
    });
    let body_len = prepares[0].as_slice()[size_of::<PrepareHeader>()..].len() as u64;
    // Two batches fill a segment: offsets 0..2 in segment 0, 2..4 in segment 2.
    let runtime = TopicRuntimeOptions {
        tiered_storage: true,
        durability: iggy_common::Durability::Persisted,
        segment_size: Some(IggyByteSize::from(2 * body_len)),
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
    let wal = Path::new(&directory).join("prepares-0");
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
    let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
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
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    let dates = StorageDates::read(&config.get_system_path())
        .await
        .expect("storage dates");
    let load = |topic_runtime: TopicRuntimeOptions| PartitionLoad {
        config: &config,
        dates,
        namespace,
        partition_stats: Arc::new(PartitionStats::default()),
        partition_metadata: &metadata,
        topic_runtime: topic_runtime.into(),
        cluster_id: CLUSTER,
        self_replica_id: REPLICA,
    };
    // A load before the topic keeps a chain writes segment 2 from the WAL.
    drop(
        Box::pin(load_partition(
            load(TopicRuntimeOptions {
                tiered_storage: false,
                ..runtime
            }),
            partitions.config(),
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            None,
        ))
        .await
        .unwrap(),
    );
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    write_receipt_checkpoint(&wal, &config, namespace, 4, 4);
    journal.checkpoint(4).await.unwrap();
    drop(journal);
    assert!(!Path::new(&partitions::segment_chain::chain_path(&directory)).exists());

    let (partition, chain) = Box::pin(load_partition_or_fence(
        load(runtime),
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    ))
    .await
    .unwrap();
    let partition = partition.expect("the copy is built again for a state transfer");

    let front = partition
        .log
        .segments()
        .first()
        .map(|segment| segment.start_offset);
    assert_eq!(
        chain,
        ChainRecovery::Refused,
        "boot served the copy from offset {front:?} with a new chain"
    );
    assert!(
        std::fs::metadata(format!("{directory}.fenced.0")).is_ok(),
        "the refused files were not set aside"
    );
    assert!(partition.requires_state_transfer());
}
