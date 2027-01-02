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
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::{AckLevel, WireConsumer, WireIdentifier};
use std::fmt::Debug;
use std::sync::Mutex;
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Metadata, Subscriber};

/// The offset a consumer of the partition committed: retention kept every
/// segment that ends above it, segment 2 among them.
pub const BARRIER: u64 = 1;

/// The offset a consumer committed past every segment below the front.
pub const PASSED: u64 = 5;

/// The consumer that stores the offsets.
pub const CONSUMER: u32 = 7;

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

/// The offset file says the consumer passed the watermark, while a store
/// the WAL holds past its checkpoint rewound it below, and that store
/// applies once it commits after the load. A chain rebuilt from the first
/// kept offset would skip what the consumer reads next.
#[compio::test]
async fn given_a_replicated_copy_whose_wal_rewinds_its_consumer_below_the_watermark_when_its_chain_is_lost_should_wait_for_a_state_transfer()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, REPLICAS, PASSED)).await;
    store_offset_past_the_checkpoint(&config, CONSUMER, BARRIER).await;

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(3)))
        .await
        .unwrap();
    let partition = partition.expect("the copy is built again for a state transfer");

    assert_eq!(chain, ChainRecovery::Refused);
    assert_waits_for_a_state_transfer(&config, &partition);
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

/// Tiering just turned on, so no replica wrote a chain yet, and the `.log`
/// files of the copy still start at 0, below the consumer.
#[compio::test]
async fn given_a_replicated_copy_whose_log_holds_what_its_consumer_needs_when_its_chain_is_lost_should_serve_it()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(write_the_segments(&config, REPLICAS)).await;
    store_offset(&config, CONSUMER, BARRIER).await;

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(3)))
        .await
        .unwrap();
    let partition = partition.expect("the copy loads");

    assert_eq!(chain, ChainRecovery::Started { skipped: None });
    assert!(!partition.requires_state_transfer());
    assert_eq!(partition.first_retained_offset(), 0);
}

/// Retention removed segments 0 and 2 before tiering took effect, so no
/// replica evicted a segment or wrote a chain, and every replica would be
/// refused alike. The copy serves from the first offset it holds.
#[compio::test]
async fn given_a_replicated_copy_that_evicted_nothing_when_its_consumer_needs_removed_offsets_should_serve_it()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(remove_segments_before_tiering(&config)).await;
    store_offset(&config, CONSUMER, BARRIER).await;

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(3)))
        .await
        .unwrap();
    let partition = partition.expect("the copy loads");

    assert_eq!(
        chain,
        ChainRecovery::Started {
            skipped: Some(SkippedOffsets {
                barrier: BARRIER,
                resume: 4,
                possible: false,
            }),
        }
    );
    assert!(!partition.requires_state_transfer());
}

/// The copy restarts before the state transfer that its refusal waits for
/// replaced its files. Its consumer is still below the watermark and its
/// chain still absent, which is no new loss.
#[compio::test]
async fn given_a_refused_copy_that_waits_for_a_state_transfer_when_it_restarts_should_not_set_its_files_aside_again()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, REPLICAS, BARRIER)).await;
    let (partition, _) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(3)))
        .await
        .unwrap();
    drop(partition.expect("the copy is built again for a state transfer"));

    for _ in 0..2 {
        let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(3)))
            .await
            .unwrap();
        let partition = partition.expect("the copy loads to wait for its state transfer");

        assert_eq!(chain, ChainRecovery::Kept);
        assert!(partition.requires_state_transfer());
    }
    let directory = config.get_partition_path(1, 1, 0);
    assert!(
        std::fs::metadata(format!("{directory}.fenced.1")).is_err(),
        "a restart set the files aside again"
    );
}

/// The sole copy still holds the `.log` files from 0, so it serves every
/// offset its consumer needs, and nothing is skipped.
#[test]
fn given_a_sole_copy_whose_log_holds_what_its_consumer_needs_when_its_chain_is_lost_should_report_no_skipped_offsets()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let messages = LogMessages::default();
    let _collecting = tracing::subscriber::set_default(messages.clone());
    tracing::callsite::rebuild_interest_cache();

    let (partition, chain) = compio::runtime::Runtime::new().unwrap().block_on(async {
        let runtime = Box::pin(write_the_segments(&config, 1)).await;
        store_offset(&config, CONSUMER, BARRIER).await;
        Box::pin(load_tiered_copy(&config, runtime, 1, Some(3)))
            .await
            .unwrap()
    });

    assert!(partition.is_some());
    assert_eq!(chain, ChainRecovery::Started { skipped: None });
    let logged = messages.0.lock().unwrap().clone();
    assert!(
        !logged.iter().any(|message| message.contains("skips")),
        "{logged:?}"
    );
}

/// The truncation watermark covers every sealed segment, so the sole copy
/// starts a new chain from offset 6, and its consumer at 1 skips the
/// offsets the evicted segments 2 and 4 held.
#[compio::test]
async fn given_a_sole_copy_whose_watermark_covers_every_sealed_segment_when_its_chain_is_lost_should_report_the_offsets_its_consumer_skips()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, 1, BARRIER)).await;

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, 1, Some(5)))
        .await
        .unwrap();

    assert!(partition.is_some());
    assert_eq!(
        chain,
        ChainRecovery::Started {
            skipped: Some(SkippedOffsets {
                barrier: BARRIER,
                resume: 6,
                possible: false,
            }),
        }
    );
}

/// As above, with the offset file of another consumer damaged. That file
/// hides whatever offset it held, and the consumer whose offset loaded
/// still skips the offsets of the evicted segments.
#[compio::test]
async fn given_a_sole_copy_with_a_damaged_offset_file_when_its_chain_is_lost_should_report_the_offsets_a_loaded_consumer_skips()
 {
    const DAMAGED: u32 = 9;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, 1, BARRIER)).await;
    let mut record = partitions::offset_storage::encode_offset_record(1);
    record[0] ^= 1;
    std::fs::write(consumer_offset_path(&config, DAMAGED), record).unwrap();

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, 1, Some(5)))
        .await
        .unwrap();

    assert!(partition.is_some());
    assert_eq!(
        chain,
        ChainRecovery::Started {
            skipped: Some(SkippedOffsets {
                barrier: BARRIER,
                resume: 6,
                possible: false,
            }),
        }
    );
}

/// A sole copy commits the rewind before it reports what the consumer skips.
#[compio::test]
async fn given_a_sole_copy_whose_wal_rewinds_its_consumer_when_its_chain_is_lost_should_report_the_committed_skip()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(evict_the_kept_segments(&config, 1, PASSED)).await;
    store_offset_past_the_checkpoint(&config, CONSUMER, BARRIER).await;

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, 1, Some(5)))
        .await
        .unwrap();

    let partition = partition.expect("the sole copy loads");
    assert_eq!(
        partition.committed_offset_barrier(),
        ConsumerBarrier::At(BARRIER)
    );
    assert!(!partition.stages_consumer_offset_stores());
    assert_eq!(
        chain,
        ChainRecovery::Started {
            skipped: Some(SkippedOffsets {
                barrier: BARRIER,
                resume: 6,
                possible: false,
            }),
        }
    );
}

/// A view change can still discard the replicated copy's staged rewind.
#[compio::test]
async fn given_a_replicated_copy_with_a_staged_rewind_when_its_chain_is_lost_should_report_a_possible_skip()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(remove_segments_before_tiering(&config)).await;
    store_offset(&config, CONSUMER, PASSED).await;
    store_offset_past_the_checkpoint(&config, CONSUMER, BARRIER).await;

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, Some(3)))
        .await
        .unwrap();
    let partition = partition.expect("the replicated copy loads");
    assert_eq!(
        partition.committed_offset_barrier(),
        ConsumerBarrier::At(PASSED)
    );
    assert!(partition.stages_consumer_offset_stores());
    assert_eq!(
        chain,
        ChainRecovery::Started {
            skipped: Some(SkippedOffsets {
                barrier: BARRIER,
                resume: 4,
                possible: true,
            }),
        }
    );
}

/// A consumer whose offset file boot cannot trust is absent from the
/// offsets of the copy, so the lowest offset that the copy knows is no bound
/// of what its consumers need.
#[compio::test]
async fn given_a_corrupt_consumer_offset_when_a_tiered_copy_boots_should_leave_its_barrier_unknown()
{
    const DAMAGED: u32 = 9;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(write_the_segments(&config, REPLICAS)).await;
    store_offset(&config, CONSUMER, PASSED).await;
    let damaged = consumer_offset_path(&config, DAMAGED);
    let mut record = partitions::offset_storage::encode_offset_record(1);
    record[0] ^= 1;
    std::fs::write(&damaged, record).unwrap();

    for _ in 0..2 {
        let (partition, _) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, None))
            .await
            .unwrap();
        let partition = partition.expect("the copy loads");

        assert_eq!(
            partition.committed_offset_barrier(),
            ConsumerBarrier::Unknown {
                lowest_loaded: Some(PASSED)
            }
        );
    }
    assert!(std::fs::metadata(&damaged).is_ok());
}

/// The file of a consumer that boot cannot read holds an offset the copy
/// does not know.
#[compio::test]
async fn given_an_unreadable_consumer_offset_when_a_tiered_copy_boots_should_leave_its_barrier_unknown()
 {
    const UNREADABLE: u32 = 9;
    const NO_ACCESS: u32 = 0o000;
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(write_the_segments(&config, REPLICAS)).await;
    store_offset(&config, CONSUMER, PASSED).await;
    store_offset(&config, UNREADABLE, 1).await;
    let unreadable = consumer_offset_path(&config, UNREADABLE);
    std::fs::set_permissions(&unreadable, Permissions::from_mode(NO_ACCESS)).unwrap();
    // Root ignores the mode, so the file reads as any other.
    if std::fs::read(&unreadable).is_ok() {
        return;
    }

    let (partition, _) = Box::pin(load_tiered_copy(&config, runtime, REPLICAS, None))
        .await
        .unwrap();
    let partition = partition.expect("the copy loads");

    assert_eq!(
        partition.committed_offset_barrier(),
        ConsumerBarrier::Unknown {
            lowest_loaded: Some(PASSED)
        }
    );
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
                release_floor: None,
                partition_metadata: &Partition::new(
                    0,
                    namespace.inner(),
                    IggyTimestamp::now(),
                    0,
                    0,
                ),
                peer_prefix: None,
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
pub async fn evict_the_kept_segments(
    config: &ServerConfig,
    replicas: u8,
    barrier: u64,
) -> TopicRuntimeOptions {
    let runtime = Box::pin(write_the_segments(config, replicas)).await;
    Box::pin(evict_and_store(config, barrier)).await;
    runtime
}

/// Leave under `config` the copy of a partition of `replicas` replicas whose
/// segments 0, 2, 4 and 6 hold two offsets each on disk, with no chain file
/// and no stored offset. Returns the options of the tiered topic.
pub async fn write_the_segments(config: &ServerConfig, replicas: u8) -> TopicRuntimeOptions {
    let namespace = namespace();
    let directory = config.get_partition_path(1, 1, 0);
    let prepares = segment_prepares(config);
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
    runtime
}

/// The prepares of ops 1 to 8, which send one message each at the offsets 0
/// to 7.
fn segment_prepares(config: &ServerConfig) -> [Message<PrepareHeader>; 8] {
    let mut parent = 0;
    std::array::from_fn(|offset| {
        let offset = offset as u64;
        let prepare = send_prepare(config, offset + 1, parent, offset);
        parent = prepare.header().checksum;
        prepare
    })
}

/// Append to the WAL of the copy under `config` op 9, past the checkpoint at
/// op 8, a store of `offset` for the consumer `consumer_id` by a client. The
/// offset file holds what the checkpoint flushed, so it misses the store.
pub async fn store_offset_past_the_checkpoint(
    config: &ServerConfig,
    consumer_id: u32,
    offset: u64,
) {
    let namespace = namespace();
    let [.., checkpoint] = segment_prepares(config);
    let mut body = StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(consumer_id)),
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(1),
        partition_id: Some(0),
        offset,
        ack: AckLevel::Quorum,
    }
    .to_bytes()
    .to_vec();
    // The owner generation, which only a consumer group store carries.
    body.extend_from_slice(&0_u64.to_le_bytes());
    let total = size_of::<PrepareHeader>() + body.len();
    let mut prepare = Message::<PrepareHeader>::new(total);
    prepare.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
    let prepare = prepare.transmute_header(|_, header: &mut PrepareHeader| {
        header.command = Command::Prepare;
        header.operation = Operation::StoreConsumerOffset;
        header.cluster = CLUSTER;
        header.group = namespace.inner();
        header.op = 9;
        header.retry_capacity = u32::try_from(config.partition.dedup_clients_max).unwrap();
        header.client = u128::from(consumer_id);
        header.session = 1;
        header.request = 1;
        header.parent = checkpoint.header().checksum;
        header.size = u32::try_from(total).unwrap();
        header.checksum = header.identity_checksum();
    });
    let wal = Path::new(&config.get_partition_path(1, 1, 0)).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    journal.append(prepare.into_frozen()).await.unwrap();
}

async fn remove_segments_before_tiering(config: &ServerConfig) -> TopicRuntimeOptions {
    let runtime = Box::pin(write_the_segments(config, REPLICAS)).await;
    let partitions_config = solo_partitions_config(config);
    for start_offset in [0, 2] {
        std::fs::remove_file(partitions_config.get_messages_path(1, 1, 0, start_offset)).unwrap();
        if let Err(error) =
            std::fs::remove_file(partitions_config.get_index_path(1, 1, 0, start_offset))
        {
            assert_eq!(error.kind(), std::io::ErrorKind::NotFound);
        }
    }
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
    store_offset(config, CONSUMER, barrier).await;
}

/// Store `offset` as the offset of the consumer `consumer_id`.
async fn store_offset(config: &ServerConfig, consumer_id: u32, offset: u64) {
    let path = consumer_offset_path(config, consumer_id);
    std::fs::create_dir_all(Path::new(&path).parent().unwrap()).unwrap();
    partitions::offset_storage::persist_offset(&path, offset, true)
        .await
        .expect("store the consumer offset");
}

pub fn consumer_offset_path(config: &ServerConfig, consumer_id: u32) -> String {
    format!(
        "{}/{consumer_id}",
        solo_partitions_config(config).get_consumer_offsets_path(1, 1, 0)
    )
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
        release_floor: None,
        partition_metadata: &metadata,
        peer_prefix: None,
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

/// Keeps the message of every event.
#[derive(Clone, Default)]
struct LogMessages(Arc<Mutex<Vec<String>>>);

impl Subscriber for LogMessages {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _attributes: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let mut message = LogMessage::default();
        event.record(&mut message);
        self.0.lock().unwrap().push(message.0);
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

#[derive(Default)]
struct LogMessage(String);

impl Visit for LogMessage {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            self.0 = format!("{value:?}");
        }
    }
}
