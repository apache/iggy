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

/// Retention of the topic before it kept a chain removed the first segment
/// of every replica, each on its own, and committed no truncation. Every
/// replica then restarted after the tiering update and before its first
/// chain write, so none holds a chain. Refusing each for a state transfer
/// would leave no donor, and tiering is never turned off again, so each
/// serves its log from its own front and withholds the trim point below it
/// until a committed truncation reaches it. A replica that lost its chain
/// and its first segment some other way looks the same and is served the
/// same way.
#[compio::test]
async fn given_every_replica_restarted_after_the_tiering_update_before_its_first_chain_write_when_loading_should_serve_each_without_its_trim_point()
 {
    for replica_id in 0..REPLICAS {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let runtime = Box::pin(lose_the_first_segment(&config, replica_id)).await;
        let directory = config.get_partition_path(1, 1, 0);
        assert!(!Path::new(&partitions::segment_chain::chain_path(&directory)).exists());

        let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, replica_id)).await;
        let mut partition = partition.expect("the copy loads");

        assert_eq!(
            chain,
            ChainRecovery::Started { skipped: None },
            "replica {replica_id}"
        );
        assert_serves_without_its_trim_point(&directory, &partition);
        partition.note_committed_truncation(Some(1));
        assert_eq!(partition.withheld_trim_point(), None);
    }
}

/// The chain file holds only its header, as an older release left it after
/// a crash before its first record, so it records neither a trim point nor
/// a segment below the front. Boot refuses a front above a segment that the
/// chain records, so this front is one that retention left before the
/// chain existed.
#[compio::test]
async fn given_a_replicated_tiered_copy_whose_chain_holds_no_record_when_its_first_segment_is_gone_should_serve_it_without_its_trim_point()
 {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let runtime = Box::pin(lose_the_first_segment(&config, REPLICA)).await;
    let directory = config.get_partition_path(1, 1, 0);
    partitions::segment_chain::create_chain(&directory, &partitions::object_prefix(namespace(), 0))
        .await
        .unwrap();

    let (partition, chain) = Box::pin(load_tiered_copy(&config, runtime, REPLICA)).await;
    let partition = partition.expect("the copy loads");

    assert_eq!(chain, ChainRecovery::Kept);
    assert_serves_without_its_trim_point(&directory, &partition);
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
    let runtime = Box::pin(lose_the_first_segment(&config, REPLICA)).await;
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

    let (partition, _) = Box::pin(load_tiered_copy(&config, runtime, REPLICA)).await;
    let partition = partition.expect("the copy is built again for a state transfer");

    assert_waits_for_a_state_transfer(&directory, &partition);
}

/// The disk was restored from before the copy's initialization record was
/// written, so boot takes the load for a first build. The prepare WAL still
/// holds the frontier an earlier process published, which proves the copy
/// had a life, so its front is judged as on a copy that kept its record:
/// with a header-only chain, or with none at all, it serves the front and
/// withholds the trim point below it.
#[compio::test]
async fn given_a_replicated_tiered_copy_without_its_initialization_record_when_its_wal_proves_history_and_its_first_segment_is_gone_should_serve_it_without_its_trim_point()
 {
    for header_only_chain in [true, false] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let runtime = Box::pin(lose_the_first_segment(&config, REPLICA)).await;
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

        let (partition, _) = Box::pin(load_tiered_copy(&config, runtime, REPLICA)).await;
        let partition = partition.expect("the copy loads");

        assert_serves_without_its_trim_point(&directory, &partition);
    }
}

fn namespace() -> IggyNamespace {
    IggyNamespace::new(1, 1, 0)
}

/// Leave under `config` the copy of replica `replica_id` of a replicated
/// partition whose first segment, offsets 0 and 1, left the disk while
/// segment 2 holds offsets 2 and 3, with no chain file. Returns the options
/// of the tiered topic.
async fn lose_the_first_segment(config: &ServerConfig, replica_id: u8) -> TopicRuntimeOptions {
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
                self_replica_id: replica_id,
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
    let identity = ReplicaIdentity {
        replica_id,
        ..test_identity()
    };
    let (store, _) = open_partition_superblock(&directory, identity, 0)
        .await
        .unwrap();
    store
        .write(
            &VsrState {
                replica_id,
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
        replica_id,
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

/// Load the copy of replica `replica_id` of [`namespace`] under `config` as
/// boot does, with the topic options `runtime`.
async fn load_tiered_copy(
    config: &ServerConfig,
    runtime: TopicRuntimeOptions,
    replica_id: u8,
) -> LoadedPartition {
    let partitions = solo_partitions(config);
    let metadata = Partition::new(0, namespace().inner(), IggyTimestamp::now(), 0, 0);
    let load = PartitionLoad {
        config,
        dates: StorageDates::read(&config.get_system_path())
            .await
            .expect("storage dates"),
        namespace: namespace(),
        partition_stats: Arc::new(PartitionStats::default()),
        release_floor: None,
        partition_metadata: &metadata,
        topic_runtime: runtime.into(),
        peer_prefix: None,
        cluster_id: CLUSTER,
        self_replica_id: replica_id,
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

fn assert_serves_without_its_trim_point(
    directory: &str,
    partition: &IggyPartition<Rc<IggyMessageBus>>,
) {
    assert!(
        std::fs::metadata(format!("{directory}.fenced.0")).is_err(),
        "boot set the files aside"
    );
    assert!(!partition.requires_state_transfer());
    assert_eq!(
        partition
            .log
            .segments()
            .first()
            .map(|segment| segment.start_offset),
        Some(2)
    );
    assert_eq!(partition.withheld_trim_point(), Some(1));
}
