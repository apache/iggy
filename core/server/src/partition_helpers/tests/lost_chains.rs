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
    let runtime = Box::pin(lose_the_first_segment(&config)).await;
    let directory = config.get_partition_path(1, 1, 0);
    assert!(!Path::new(&partitions::segment_chain::chain_path(&directory)).exists());

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime)).await;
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
    assert_waits_for_a_state_transfer(&directory, &partition);
}

/// The chain file holds only its header, as after a crash before its first
/// record, so it records neither the trim point nor the lost segment. The
/// copy cannot tell its front from one that retention left before tiering
/// took effect, and its peers still hold the history.
#[compio::test]
async fn given_a_replicated_tiered_copy_whose_chain_holds_no_record_when_its_first_segment_is_lost_should_wait_for_a_state_transfer()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(lose_the_first_segment(&config)).await;
    let directory = config.get_partition_path(1, 1, 0);
    partitions::segment_chain::create_chain(&directory, &partitions::object_prefix(namespace(), 0))
        .await
        .unwrap();

    let (partition, _) = Box::pin(load_tiered_copy(&config, runtime)).await;
    let partition = partition.expect("the copy is built again for a state transfer");

    assert_waits_for_a_state_transfer(&directory, &partition);
}

/// Every log left the disk, and the WAL checkpoint ends the last segment,
/// so boot would plant the active segment there. The chain holds only its
/// header and accounts for none of the offsets below that front, which the
/// peers still hold.
#[compio::test]
async fn given_a_replicated_tiered_copy_that_lost_every_log_below_its_checkpoint_when_its_chain_records_no_trim_point_should_wait_for_a_state_transfer()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(lose_the_first_segment(&config)).await;
    let directory = config.get_partition_path(1, 1, 0);
    for entry in std::fs::read_dir(&directory).unwrap() {
        let path = entry.unwrap().path();
        if path
            .extension()
            .is_some_and(|extension| extension == "log" || extension == "index")
        {
            std::fs::remove_file(path).unwrap();
        }
    }
    partitions::segment_chain::create_chain(&directory, &partitions::object_prefix(namespace(), 0))
        .await
        .unwrap();

    let (partition, _) = Box::pin(load_tiered_copy(&config, runtime)).await;
    let partition = partition.expect("the copy is built again for a state transfer");

    assert_waits_for_a_state_transfer(&directory, &partition);
}

/// The disk was restored from before the copy's initialization record was
/// written, so boot takes the load for a first build. The prepare WAL still
/// holds the frontier an earlier process published, which proves the copy
/// had a life, and a front it lost then is as unaccounted for as on a copy
/// that kept its record: with a header-only chain, or with none at all.
#[compio::test]
async fn given_a_replicated_tiered_copy_without_its_initialization_record_when_its_wal_proves_history_and_its_first_segment_is_lost_should_wait_for_a_state_transfer()
 {
    for header_only_chain in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let runtime = Box::pin(lose_the_first_segment(&config)).await;
        let directory = config.get_partition_path(1, 1, 0);
        if header_only_chain {
            partitions::segment_chain::create_chain(
                &directory,
                &partitions::object_prefix(namespace(), 0),
            )
            .await
            .unwrap();
        }
        std::fs::remove_dir_all(partition_initialization_path(
            &config.get_system_path(),
            namespace(),
        ))
        .unwrap();

        let (partition, _) = Box::pin(load_tiered_copy(&config, runtime)).await;
        let partition = partition.expect("the copy is built again for a state transfer");

        assert_waits_for_a_state_transfer(&directory, &partition);
    }
}

fn namespace() -> IggyNamespace {
    IggyNamespace::new(1, 1, 0)
}

/// Leave under `config` the copy of a replicated partition whose first
/// segment, offsets 0 and 1, left the disk while segment 2 holds offsets 2
/// and 3, with no chain file. Returns the options of the tiered topic.
async fn lose_the_first_segment(config: &ServerConfig) -> TopicRuntimeOptions {
    let namespace = namespace();
    let directory = config.get_partition_path(1, 1, 0);
    let mut parent = 0;
    let prepares = [0, 1, 2, 3].map(|offset| {
        let prepare = send_prepare(config, offset + 1, parent, offset);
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
    write_receipt_checkpoint(&wal, config, namespace, 2, 2);
    journal.checkpoint(2).await.unwrap();
    drop(journal);
    let partitions_config = solo_partitions_config(config);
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
    // A load before the topic keeps a chain writes segment 2 from the WAL.
    let (partition, _) = Box::pin(load_tiered_copy(
        config,
        TopicRuntimeOptions {
            tiered_storage: false,
            ..runtime
        },
    ))
    .await;
    drop(partition.expect("the untiered copy loads"));
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    write_receipt_checkpoint(&wal, config, namespace, 4, 4);
    journal.checkpoint(4).await.unwrap();
    drop(journal);
    runtime
}

/// Load the copy of [`namespace`] under `config` as boot does, with the
/// topic options `runtime`.
async fn load_tiered_copy(config: &ServerConfig, runtime: TopicRuntimeOptions) -> LoadedPartition {
    let partitions = solo_partitions(config);
    let metadata = Partition::new(0, namespace().inner(), IggyTimestamp::now(), 0, 0);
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
        self_replica_id: REPLICA,
    };
    Box::pin(load_partition_or_fence(
        load,
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        &partitions,
        None,
    ))
    .await
    .unwrap()
}

fn assert_waits_for_a_state_transfer(
    directory: &str,
    partition: &IggyPartition<Rc<IggyMessageBus>>,
) {
    assert!(
        std::fs::metadata(format!("{directory}.fenced.0")).is_ok(),
        "the refused files were not set aside, and boot served the copy from offset {:?}",
        partition
            .log
            .segments()
            .first()
            .map(|segment| segment.start_offset)
    );
    assert!(partition.requires_state_transfer());
}
