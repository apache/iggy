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
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            release_floor: None,
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            peer_prefix: None,
            topic_runtime: TopicRuntimeOptions::default().into(),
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
                topic_runtime: TopicRuntimeOptions {
                    durability,
                    ..TopicRuntimeOptions::default()
                }
                .into(),
                cluster_id: CLUSTER,
                self_replica_id: REPLICA,
            },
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
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            release_floor: None,
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            peer_prefix: None,
            topic_runtime: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: REPLICA,
        },
        &partitions_config,
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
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
        PartitionLoad {
            config: &config,
            dates: StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            partition_stats: Arc::clone(&stats),
            release_floor: None,
            partition_metadata: &partition_metadata,
            peer_prefix: None,
            topic_runtime: TopicRuntimeOptions::default().into(),
            cluster_id: CLUSTER,
            self_replica_id: 0,
        },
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
