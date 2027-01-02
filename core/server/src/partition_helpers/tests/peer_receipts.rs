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

use super::legacy_wal_recovery::{control_prepare, disk_snapshot, store_offset_body};
use super::retention_recovery::apply_through;
use super::*;
use crate::boot::inspect_fixture_wal;
use iggy_object_store::{ManifestWriter, PartitionManifest};
use journal::PartitionPrepareJournal;
use partitions::CheckpointTrigger;
use partitions::peer_manifests::{FOLLOW_PEER_MANIFEST, PeerManifests};
use partitions::state_machine::PartitionStateMachine;
use std::time::Duration;

const PEER: ObjectPrefix = ObjectPrefix {
    stream_id: 9,
    topic_id: 1,
    partition_id: 0,
    created_revision: 7,
};

fn trimmed_manifest(floor: u64) -> PartitionManifest {
    PartitionManifest {
        prefix: PEER,
        published_at: floor,
        writer: ManifestWriter::default(),
        floor: Some(floor),
        trim_point: Some(floor),
        segments_keyed_by_both_offsets: true,
        may_hold_unpublished_whole_batches: false,
        segments: Vec::new(),
    }
}

async fn commit_first_manifest(config: &ServerConfig) -> Box<IggyPartition<Rc<IggyMessageBus>>> {
    let mut source = Box::new(Box::pin(build_solo_partition(config)).await.unwrap());
    let manifest = trimmed_manifest(29);
    source.follow_peer_log("dc-a", PEER).unwrap();
    for request in source.peer_manifest_requests(&manifest, 1).unwrap() {
        Box::pin(source.on_request(request, None)).await;
    }
    Box::pin(apply_through(&mut source, config, 1)).await;
    assert_eq!(source.committed_peer_manifest(), Some(&manifest));
    source
}

async fn checkpoint_peer_manifest(config: &ServerConfig, paths: &PartitionsConfig) -> u128 {
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut source = Box::pin(commit_first_manifest(config)).await;
    let _applied = source.apply_peer_manifest(&trimmed_manifest(39)).unwrap();
    assert_eq!(source.offset_frontier(), 40);
    let offer = Box::pin(source.state_transfer_offer(paths)).await.unwrap();
    assert!(offer.segments.is_empty());
    assert!(offer.chain.is_none());
    Box::pin(reopen_transferred_peer(&offer)).await;
    drop(offer);
    let partitions = solo_partitions(config);
    partitions.try_insert(namespace, *source).unwrap();
    partitions.enqueue_checkpoint(namespace, CheckpointTrigger::Idle);
    assert_eq!(partitions.request_queued_checkpoints(1), 1);
    let mut source = Box::new(partitions.remove(&namespace).unwrap());
    assert!(
        Box::pin(source.checkpoint_persistence(paths))
            .await
            .is_some()
    );
    compio::time::timeout(Duration::from_secs(5), async {
        loop {
            let metrics = source.take_persistence_metrics().unwrap();
            assert_eq!(metrics.failed_writes, 0);
            if metrics.completed_checkpoints > 0 {
                break;
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    drop(source);

    let dir = PathBuf::from(config.get_partition_path(1, 1, 0));
    let wal = dir.join("prepares-0");
    let journal = PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.checkpoint_op(), 1);
    assert_eq!(journal.segment_checkpoint().unwrap().next_offset, 0);
    journal.checkpoint_checksum().unwrap()
}

async fn reopen_transferred_peer(offer: &partitions::state_transfer::PartitionStateTransferOffer) {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let paths = solo_partitions_config(&config);
    let mut copy = Box::new(Box::pin(build_solo_partition(&config)).await.unwrap());
    copy.follow_peer_log("dc-a", PEER).unwrap();
    Box::pin(copy.install_state_transfer(&paths, offer.commit_op, Vec::new(), &offer.offsets.1))
        .await
        .unwrap();
    assert_eq!(copy.offset_frontier(), 30);
    drop(copy);

    let namespace = IggyNamespace::new(1, 1, 0);
    let wal = PathBuf::from(config.get_partition_path(1, 1, 0)).join("prepares-0");
    let journal = PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    let cursor = journal.segment_checkpoint().unwrap();
    assert_eq!((cursor.length, cursor.next_offset), (0, 30));
    drop(journal);
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    let load = PartitionLoad {
        config: &config,
        dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
        namespace,
        release_floor: None,
        partition_metadata: &metadata,
        partition_stats: Arc::new(PartitionStats::default()),
        topic_runtime: TopicRuntimeOptions::default().into(),
        peer_prefix: Some(PEER),
        cluster_id: CLUSTER,
        self_replica_id: 0,
    };
    Box::pin(refuse_as_local(&load, &paths)).await;
    let recovered = Box::pin(load_partition(
        load,
        &paths,
        ReplicaSet::all(1),
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
    ))
    .await
    .unwrap();
    assert_eq!(recovered.offset_frontier(), 30);
    assert_eq!(recovered.recovered_durable_offset, None);
}

async fn refuse_as_local(load: &PartitionLoad<'_>, paths: &PartitionsConfig) {
    let ordinary = PartitionLoad {
        peer_prefix: None,
        ..load.clone()
    };
    let reason = Box::pin(inspect_fixture_wal(&ordinary, 1, false))
        .await
        .unwrap_err();
    assert!(
        reason
            .to_string()
            .contains("local partition history contains a committed peer manifest"),
        "{reason}"
    );
    assert!(
        Box::pin(load_partition(
            ordinary,
            paths,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            None,
            &mut ChainRecovery::Kept,
        ))
        .await
        .is_err()
    );
}

// The peer's trim can leave no local segment bytes. Only the committed
// manifest identifies the frontier, even if the read-side log moved since.
#[compio::test]
async fn peer_receipts_restore_the_committed_manifest_without_claiming_local_messages() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let paths = solo_partitions_config(&config);
    let namespace = IggyNamespace::new(1, 1, 0);
    let dir = PathBuf::from(config.get_partition_path(1, 1, 0));
    let wal = dir.join("prepares-0");
    let checksum = Box::pin(checkpoint_peer_manifest(&config, &paths)).await;
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    let mut load = PartitionLoad {
        config: &config,
        dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
        namespace,
        partition_stats: Arc::new(PartitionStats::default()),
        release_floor: None,
        partition_metadata: &metadata,
        peer_prefix: Some(PEER),
        topic_runtime: TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            ..Default::default()
        }
        .into(),
        cluster_id: CLUSTER,
        self_replica_id: 0,
    };
    let before = disk_snapshot(&dir);
    assert_eq!(
        Box::pin(inspect_fixture_wal(&load, 1, false))
            .await
            .unwrap()
            .1,
        Some(30)
    );
    assert_eq!(disk_snapshot(&dir), before);
    let loaded = Box::pin(load_partition(
        load.clone(),
        &paths,
        ReplicaSet::all(1),
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
    ))
    .await
    .unwrap();
    assert_eq!(loaded.offset_frontier(), 30);
    assert_eq!(loaded.recovered_durable_offset, None);
    drop(loaded);

    for prefix in [
        None,
        Some(ObjectPrefix {
            created_revision: 8,
            ..PEER
        }),
    ] {
        load.peer_prefix = prefix;
        assert!(
            Box::pin(inspect_fixture_wal(&load, 1, false))
                .await
                .is_err()
        );
        assert!(
            Box::pin(load_partition(
                load.clone(),
                &paths,
                ReplicaSet::all(1),
                Rc::new(IggyMessageBus::new(0)),
                None,
                &mut ChainRecovery::Kept,
            ))
            .await
            .is_err()
        );
    }
    load.peer_prefix = Some(PEER);
    let mut journal = PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    journal
        .append(send_prepare(&config, 2, checksum, 0).into_frozen())
        .await
        .unwrap();
    drop(journal);
    let reason = Box::pin(inspect_fixture_wal(&load, 1, false))
        .await
        .unwrap_err();
    assert!(
        reason.to_string().contains("local message history"),
        "{reason}"
    );
    assert!(
        Box::pin(load_partition(
            load,
            &paths,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            None,
            &mut ChainRecovery::Kept,
        ))
        .await
        .is_err()
    );
}

#[compio::test]
async fn peer_receipts_require_a_manifest_for_progress_on_an_empty_wal_cursor() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let source = Box::pin(build_solo_partition(&config)).await.unwrap();
    let ns = IggyNamespace::new(1, 1, 0);
    drop(source);
    let wal = PathBuf::from(config.get_partition_path(1, 1, 0)).join("prepares-0");
    let mut journal = PartitionPrepareJournal::open(&wal, ns.inner(), 0)
        .await
        .unwrap();
    let prepare = control_prepare(
        &config,
        1,
        Operation::StoreConsumerOffset,
        0,
        &store_offset_body(),
    );
    journal.append(prepare.into_frozen()).await.unwrap();
    journal.checkpoint(1).await.unwrap();
    drop(journal);
    write_receipt_checkpoint(&wal, &config, ns, 1, 30);
    let metadata = Partition::new(0, ns.inner(), IggyTimestamp::now(), 0, 0);
    let load = PartitionLoad {
        config: &config,
        dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
        namespace: ns,
        partition_stats: Arc::new(PartitionStats::default()),
        release_floor: None,
        partition_metadata: &metadata,
        peer_prefix: Some(PEER),
        topic_runtime: TopicRuntimeOptions::default().into(),
        cluster_id: CLUSTER,
        self_replica_id: 0,
    };
    let reason = Box::pin(inspect_fixture_wal(&load, 1, false))
        .await
        .unwrap_err();
    assert!(
        reason
            .to_string()
            .contains("differs from its peer manifest"),
        "{reason}"
    );
}

#[compio::test]
async fn given_the_first_manifest_after_the_checkpoint_when_restarting_should_attach_before_replay()
{
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let paths = solo_partitions_config(&config);
    let ns = IggyNamespace::new(1, 1, 0);
    drop(Box::pin(commit_first_manifest(&config)).await);
    let dir = config.get_partition_path(1, 1, 0);
    let wal = Path::new(&dir).join("prepares-0");
    let (log, prepares) = PartitionPersistence::open(&wal, ns.inner(), 0)
        .await
        .unwrap();
    assert_eq!(log.checkpoint_op(), 0);
    assert_eq!(log.replay_commit(&prepares, 1), 1);
    assert_eq!(
        PeerManifests::recovered_end(None, Some(PEER), &prepares, 0, 0).unwrap(),
        Some(0)
    );
    assert_eq!(
        PeerManifests::recovered_end(None, Some(PEER), &prepares, 0, 1).unwrap(),
        Some(30)
    );
    drop(log);
    let (store, _) = open_partition_superblock(&dir, solo_identity(), 0)
        .await
        .unwrap();
    let state = VsrState {
        offset_frontier: 30,
        commit_max: 1,
        ..reserved_solo_state(30)
    };
    store.write(&state.to_bytes()).await.unwrap();
    let position = format!("{}/7", paths.get_consumer_offsets_path(1, 1, 0));
    partitions::offset_storage::persist_offset(&position, 29, true)
        .await
        .unwrap();
    let before = std::fs::read(&position).unwrap();
    let metadata = Partition::new(0, ns.inner(), IggyTimestamp::now(), 0, 0);
    let load = PartitionLoad {
        config: &config,
        dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
        namespace: ns,
        release_floor: None,
        partition_metadata: &metadata,
        partition_stats: Arc::new(PartitionStats::default()),
        peer_prefix: Some(PEER),
        topic_runtime: TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            ..Default::default()
        }
        .into(),
        cluster_id: CLUSTER,
        self_replica_id: 0,
    };
    assert_eq!(
        Box::pin(inspect_fixture_wal(&load, 1, false))
            .await
            .unwrap()
            .1,
        Some(30)
    );
    Box::pin(refuse_as_local(&load, &paths)).await;
    let mut loaded = Box::new(
        Box::pin(load_partition(
            load,
            &paths,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            None,
            &mut ChainRecovery::Kept,
        ))
        .await
        .unwrap(),
    );
    assert_eq!(std::fs::read(&position).unwrap(), before);
    assert_eq!(loaded.consensus().commit_min(), 0);
    assert_eq!(loaded.committed_peer_manifest(), None);
    assert_eq!(loaded.mint_frontier(), 0);
    assert!(crate::shadow_topics::attach_peer_log(
        &mut loaded,
        ns,
        Some(("dc-a".into(), PEER))
    ));
    Box::pin(apply_through(&mut loaded, &config, 1)).await;
    assert_eq!(
        loaded.committed_peer_manifest(),
        Some(&trimmed_manifest(29))
    );
    assert_eq!(loaded.offset_frontier(), 30);
    assert_eq!(loaded.recovered_durable_offset, None);
}

#[test]
fn peer_receipts_check_the_recorded_frontier_and_local_wal_independently() {
    let manifest = Some((PEER, 30));
    let empty = SegmentPosition::default();
    for recorded in [None, Some(30)] {
        assert_eq!(
            peer_checkpoint_frontier(PEER, manifest, None, recorded, Some(empty), None, false)
                .unwrap(),
            Some(30)
        );
    }
    for recorded in [0, 29, 31] {
        assert!(
            peer_checkpoint_frontier(
                PEER,
                manifest,
                None,
                Some(recorded),
                Some(empty),
                None,
                false
            )
            .is_err()
        );
    }
    let installed = SegmentPosition {
        start_offset: 20,
        next_offset: 20,
        ..empty
    };
    assert_eq!(
        peer_checkpoint_frontier(PEER, manifest, None, Some(30), Some(installed), None, false)
            .unwrap(),
        Some(30)
    );
    let ahead = SegmentPosition {
        start_offset: 31,
        next_offset: 31,
        ..empty
    };
    assert!(
        peer_checkpoint_frontier(PEER, manifest, None, Some(30), Some(ahead), None, false).is_err()
    );
    let populated = SegmentPosition { length: 1, ..empty };
    assert!(
        peer_checkpoint_frontier(PEER, manifest, None, Some(30), Some(populated), None, false)
            .is_err()
    );
    assert!(
        peer_checkpoint_frontier(PEER, manifest, None, Some(30), Some(empty), Some(1), false)
            .is_err()
    );
}

/// A transfer planted the cursor at 30, and a rewind then lowered the peer
/// log to 20. The cursor stays where the transfer left it, below the end
/// before the rewind, while the receipt records the lowered end.
#[test]
fn given_a_cursor_planted_before_a_rewind_when_checking_a_peer_receipt_should_accept_it() {
    let manifest = Some((PEER, 20));
    let planted = SegmentPosition {
        start_offset: 30,
        next_offset: 30,
        ..SegmentPosition::default()
    };
    assert_eq!(
        peer_checkpoint_frontier(
            PEER,
            manifest,
            Some(30),
            Some(20),
            Some(planted),
            None,
            false
        )
        .unwrap(),
        Some(20)
    );
    assert!(
        peer_checkpoint_frontier(PEER, manifest, None, Some(20), Some(planted), None, false)
            .is_err()
    );
    let ahead = SegmentPosition {
        start_offset: 31,
        next_offset: 31,
        ..planted
    };
    assert!(
        peer_checkpoint_frontier(PEER, manifest, Some(30), Some(20), Some(ahead), None, false)
            .is_err()
    );
    assert!(
        peer_checkpoint_frontier(
            PEER,
            manifest,
            Some(30),
            Some(30),
            Some(planted),
            None,
            false
        )
        .is_err()
    );
}

#[compio::test]
async fn given_a_refused_peer_command_when_reopening_an_ordinary_partition_should_keep_the_no_op() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let mut source = Box::new(Box::pin(build_solo_partition(&config)).await.unwrap());
    let request = source
        .command_request(FOLLOW_PEER_MANIFEST, &[1], 1)
        .unwrap();
    Box::pin(source.on_request(request, None)).await;
    Box::pin(apply_through(&mut source, &config, 1)).await;
    assert!(source.committed_peer_manifest().is_none());
    drop(source);
    let ns = IggyNamespace::new(1, 1, 0);
    let wal = PathBuf::from(config.get_partition_path(1, 1, 0)).join("prepares-0");
    let (wal, prepares) = PartitionPersistence::open(&wal, ns.inner(), 0)
        .await
        .unwrap();
    assert_eq!(
        (wal.checkpoint_op(), wal.replay_commit(&prepares, 1)),
        (0, 1)
    );
    let end = recovered_peer_end(None, None, &wal, &prepares, 1, None).unwrap();
    assert_eq!(end, None);
    drop(wal);
    let metadata = Partition::new(0, ns.inner(), IggyTimestamp::now(), 0, 0);
    let load = ordinary_load(&config, &metadata, 0).await;
    Box::pin(inspect_fixture_wal(&load, 1, false))
        .await
        .unwrap();
    let copy = Box::pin(load_partition(
        load,
        &solo_partitions_config(&config),
        ReplicaSet::all(1),
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
    ))
    .await
    .unwrap();
    assert!(copy.committed_peer_manifest().is_none());
    assert_eq!(copy.recovered_durable_offset, None);
}

async fn ordinary_load<'a>(
    config: &'a ServerConfig,
    metadata: &'a Partition,
    self_replica_id: u8,
) -> PartitionLoad<'a> {
    PartitionLoad {
        config,
        dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
        namespace: IggyNamespace::new(1, 1, 0),
        release_floor: None,
        partition_metadata: metadata,
        partition_stats: Arc::new(PartitionStats::default()),
        peer_prefix: None,
        topic_runtime: TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            ..Default::default()
        }
        .into(),
        cluster_id: CLUSTER,
        self_replica_id,
    }
}

#[compio::test]
async fn given_only_a_peer_prepare_when_reopening_a_replica_should_leave_it_unapplied() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let mut source = Box::new(Box::pin(build_incarnation(&config, 0, 0)).await);
    source.follow_peer_log("dc-a", PEER).unwrap();
    let request = source
        .peer_manifest_requests(&trimmed_manifest(29), 1)
        .unwrap()
        .pop()
        .unwrap();
    let prepare = control_prepare(
        &config,
        1,
        Operation::StateMachineCommand,
        0,
        request.body(),
    );
    drop(source);
    let ns = IggyNamespace::new(1, 1, 0);
    let wal = PathBuf::from(config.get_partition_path(1, 1, 0)).join("prepares-0");
    let mut journal = PartitionPrepareJournal::open(&wal, ns.inner(), 0)
        .await
        .unwrap();
    journal.append(prepare.into_frozen()).await.unwrap();
    drop(journal);
    let metadata = Partition::new(0, ns.inner(), IggyTimestamp::now(), 0, 0);
    let load = ordinary_load(&config, &metadata, REPLICA).await;
    Box::pin(inspect_fixture_wal(&load, REPLICAS, false))
        .await
        .unwrap();
    let copy = Box::pin(load_partition(
        load,
        &solo_partitions_config(&config),
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
    ))
    .await
    .unwrap();
    assert_eq!(copy.consensus().sequencer().current_sequence(), 1);
    assert_eq!(copy.consensus().commit_max(), 0);
    assert!(copy.committed_peer_manifest().is_none());
    assert_eq!(copy.offset_frontier(), 0);
}

#[compio::test]
async fn given_a_durable_peer_floor_ahead_of_the_wal_commit_hint_should_keep_its_consumer_position()
{
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let paths = solo_partitions_config(&config);
    let mut source = Box::new(Box::pin(build_incarnation(&config, 0, 0)).await);
    source.follow_peer_log("dc-a", PEER).unwrap();
    let request = source
        .peer_manifest_requests(&trimmed_manifest(29), 1)
        .unwrap()
        .pop()
        .unwrap();
    let prepare = control_prepare(
        &config,
        1,
        Operation::StateMachineCommand,
        0,
        request.body(),
    );
    drop(source);

    let ns = IggyNamespace::new(1, 1, 0);
    let dir = config.get_partition_path(1, 1, 0);
    let wal = Path::new(&dir).join("prepares-0");
    let mut journal = PartitionPrepareJournal::open(&wal, ns.inner(), 0)
        .await
        .unwrap();
    journal.append(prepare.into_frozen()).await.unwrap();
    drop(journal);
    let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
        .await
        .unwrap();
    store
        .write(
            &VsrState {
                commit_max: 1,
                offset_frontier: 30,
                ..recorded_state(0, 0)
            }
            .to_bytes(),
        )
        .await
        .unwrap();
    drop(store);
    let position = format!("{}/7", paths.get_consumer_offsets_path(1, 1, 0));
    partitions::offset_storage::persist_offset(&position, 29, true)
        .await
        .unwrap();
    let before = std::fs::read(&position).unwrap();

    let metadata = Partition::new(0, ns.inner(), IggyTimestamp::now(), 0, 0);
    let mut load = ordinary_load(&config, &metadata, REPLICA).await;
    load.peer_prefix = Some(PEER);
    assert_eq!(
        Box::pin(inspect_fixture_wal(&load, REPLICAS, false))
            .await
            .unwrap()
            .1,
        Some(30)
    );
    let copy = Box::pin(load_partition(
        load,
        &paths,
        ReplicaSet::all(REPLICAS),
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
    ))
    .await
    .unwrap();
    assert_eq!(copy.consensus().commit_max(), 0);
    assert!(copy.committed_peer_manifest().is_none());
    assert_eq!(std::fs::read(position).unwrap(), before);
}

#[test]
fn peer_receipts_reject_a_checksummed_manifest_whose_floor_has_no_segment_or_trim() {
    let mut machine = PeerManifests::default();
    let valid = trimmed_manifest(29);
    machine.restore(&valid.encode()).unwrap();
    let bad = PartitionManifest {
        floor: Some(39),
        ..valid.clone()
    };
    let bytes = bad.encode();
    assert_eq!(PartitionManifest::decode(&bytes).unwrap(), bad);
    assert!(machine.restore(&bytes).is_err());
    assert_eq!(machine.applied(), Some(&valid));
}
