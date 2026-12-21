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

/// The offset a consumer of the partition committed: retention kept every
/// segment that ends above it, segment 2 among them.
const BARRIER: u64 = 1;

/// The offset a consumer committed past every segment below the front.
const PASSED: u64 = 5;

/// The copy lost its chain while a consumer that committed below the
/// truncation watermark kept segment 2, and only the `.index` files of the
/// evicted segments 2 and 4 say what it held. Nothing local proves which of
/// them retention still kept, or that a removal did not leave one behind.
/// Its peers hold the chain, so the copy waits for a state transfer.
#[compio::test]
async fn given_a_replicated_copy_whose_consumer_is_below_the_watermark_when_its_chain_is_lost_should_wait_for_a_state_transfer()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, REPLICAS, BARRIER)).await;

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(3)))
        .await
        .unwrap();
    let partition = partition.expect("the copy is built again for a state transfer");

    assert_eq!(chain, ChainRecovery::Refused);
    assert_waits_for_a_state_transfer(&config, &partition);
}

/// The truncation watermark covers every sealed segment, so the front of the
/// copy is the first offset retention kept, and nothing local tells that the
/// consumer still needs the segments below it.
#[compio::test]
async fn given_a_replicated_copy_whose_watermark_covers_every_sealed_segment_when_its_chain_is_lost_should_wait_for_a_state_transfer()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, REPLICAS, BARRIER)).await;

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(5)))
        .await
        .unwrap();
    let partition = partition.expect("the copy is built again for a state transfer");

    assert_eq!(
        chain,
        ChainRecovery::Refused,
        "boot served the copy with a new chain from offset 6"
    );
    assert_waits_for_a_state_transfer(&config, &partition);
}

/// No consumer needs a segment below the watermark, so the chain is rebuilt
/// from the store from the first offset retention kept, and the `.index` of
/// segment 2 is one a removal left behind.
#[compio::test]
async fn given_a_replicated_copy_whose_consumer_passed_the_watermark_when_its_chain_is_lost_should_ask_the_store_from_the_first_kept_offset()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, REPLICAS, PASSED)).await;

    let loaded = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(3))).await;

    assert_eq!(store_read_from(loaded), 4);
}

/// A sole copy has no peer to take the chain from, so it rebuilds from the
/// first offset retention kept, as without a consumer.
#[compio::test]
async fn given_a_sole_copy_whose_consumer_is_below_the_watermark_when_its_chain_is_lost_should_ask_the_store_from_the_first_kept_offset()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, 1, BARRIER)).await;

    let loaded = Box::pin(load_tiered_copy(&config, runtime, 1, Some(3))).await;

    assert_eq!(store_read_from(loaded), 4);
}

fn namespace() -> IggyNamespace {
    IggyNamespace::new(1, 1, 0)
}

const fn self_replica_id(replicas: u8) -> u8 {
    if replicas == 1 { 0 } else { REPLICA }
}

/// Leave under `config` the copy of a partition of `replicas` replicas whose
/// segments 0, 2, 4 and 6 hold two offsets each, with no chain file. The
/// `.log` of segments 2 and 4 is evicted and their `.index` stays, segment
/// 0 is removed, and `barrier` is the stored consumer offset. Returns the
/// options of the tiered topic.
async fn evict_the_kept_segments(
    config: &ServerConfig,
    replicas: u8,
    barrier: u64,
) -> TopicRuntimeOptions {
    let namespace = namespace();
    let directory = config.get_partition_path(1, 1, 0);
    let mut parent = 0;
    let prepares: [_; 8] = std::array::from_fn(|offset| {
        let offset = offset as u64;
        let prepare = send_prepare(config, offset + 1, parent, offset);
        parent = prepare.header().checksum;
        prepare
    });
    let body_len = prepares[0].as_slice()[size_of::<PrepareHeader>()..].len() as u64;
    let runtime = TopicRuntimeOptions {
        tiered_storage: true,
        durability: iggy_common::Durability::Persisted,
        segment_size: Some(IggyByteSize::from(2 * body_len)),
        preallocate_segments: Some(false),
        ..Default::default()
    };
    drop(
        build_partition_fresh(
            config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(config),
            FreshPartition {
                namespace,
                stats: Arc::new(PartitionStats::default()),
                created_revision: 0,
                created_op: 0,
                created_at_us: 0,
                runtime_options: runtime.into(),
                cluster_id: CLUSTER,
                self_replica_id: self_replica_id(replicas),
            },
            ReplicaSet::all(replicas),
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
    drop(journal);
    let identity = ReplicaIdentity {
        cluster: CLUSTER,
        replica_id: self_replica_id(replicas),
        replica_count: replicas,
    };
    let (store, _) = open_partition_superblock(&directory, identity, 0)
        .await
        .unwrap();
    store
        .write(
            &VsrState {
                replica_id: self_replica_id(replicas),
                replica_count: replicas,
                commit_max: 0,
                offset_frontier: 8,
                offset_reserved: 8,
                ..recorded_state(0, 0)
            }
            .to_bytes(),
        )
        .await
        .unwrap();
    drop(store);
    // A load before the topic keeps a chain writes the segments from the WAL.
    let (partition, _) = Box::pin(load_tiered_copy(
        config,
        TopicRuntimeOptions {
            tiered_storage: false,
            ..runtime
        },
        replicas,
        None,
    ))
    .await
    .unwrap();
    drop(partition.expect("the untiered copy loads"));
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    write_receipt_checkpoint(&wal, config, namespace, 8, 8);
    journal.checkpoint(8).await.unwrap();
    drop(journal);
    Box::pin(evict_and_store(config, barrier)).await;
    runtime
}

/// Remove segment 0, evict segments 2 and 4, and store `barrier` as the
/// offset of a consumer.
async fn evict_and_store(config: &ServerConfig, barrier: u64) {
    let partitions_config = solo_partitions_config(config);
    for start_offset in [0, 2, 4] {
        std::fs::remove_file(partitions_config.get_messages_path(1, 1, 0, start_offset)).unwrap();
    }
    std::fs::remove_file(partitions_config.get_index_path(1, 1, 0, 0)).unwrap();
    // Only the name of a file below the front counts.
    for start_offset in [2, 4] {
        std::fs::write(partitions_config.get_index_path(1, 1, 0, start_offset), []).unwrap();
    }
    std::fs::create_dir_all(partitions_config.get_consumer_offsets_path(1, 1, 0)).unwrap();
    partitions::offset_storage::persist_offset(
        &format!("{}/7", partitions_config.get_consumer_offsets_path(1, 1, 0)),
        barrier,
        true,
    )
    .await
    .expect("store the consumer offset");
}

/// Load the copy of [`namespace`] under `config` as boot does, with the
/// topic options `runtime`, in a group of `replicas` replicas, under the
/// truncation `watermark`.
async fn load_tiered_copy(
    config: &ServerConfig,
    runtime: TopicRuntimeOptions,
    replicas: u8,
    watermark: Option<u64>,
) -> Result<LoadedPartition, ServerError> {
    let partitions = solo_partitions(config);
    let mut metadata = Partition::new(0, namespace().inner(), IggyTimestamp::now(), 0, 0);
    if let Some(watermark) = watermark {
        metadata.deleted_up_to_offset = watermark;
        metadata.first_offset_deleted = true;
    }
    let load = PartitionLoad {
        config,
        dates: StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        namespace: namespace(),
        partition_stats: Arc::new(PartitionStats::default()),
        partition_metadata: &metadata,
        topic_runtime: runtime.into(),
        cluster_id: CLUSTER,
        self_replica_id: self_replica_id(replicas),
    };
    Box::pin(load_partition_or_fence(
        load,
        ReplicaSet::all(replicas),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    ))
    .await
}

/// Where the rebuild of the lost chain asked the store to start reading.
fn store_read_from(loaded: Result<LoadedPartition, ServerError>) -> u64 {
    match loaded {
        Err(ServerError::PartitionChainMissing { request, .. }) => request.from,
        Err(error) => panic!("the load failed with {error}"),
        Ok((_, chain)) => panic!("the load did not ask the store, chain {chain:?}"),
    }
}

fn assert_waits_for_a_state_transfer(
    config: &ServerConfig,
    partition: &IggyPartition<Rc<IggyMessageBus>>,
) {
    let directory = config.get_partition_path(1, 1, 0);
    assert!(
        std::fs::metadata(format!("{directory}.fenced.0")).is_ok(),
        "the refused files were not set aside"
    );
    assert!(partition.requires_state_transfer());
}
