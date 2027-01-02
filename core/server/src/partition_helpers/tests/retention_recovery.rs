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

use super::legacy_wal_recovery::disk_snapshot;
use super::*;
use crate::server_error::RefusalReason;
use consensus::{Consensus, state_artifact_checksum};
use iggy_binary_protocol::RoutedRequestHeader;
use iggy_common::IggyExpiry;
use partitions::segment_chain::{self, ChainRecord, HashSource, SegmentRecord};
use partitions::state_transfer::{
    AppendReservation, ConsumerOffsetsWireError, PartitionInstallError,
    PartitionStateTransferOffer, PartitionTransferSession, PartitionTransferUnavailable,
};
use partitions::tiered_floor::AdvanceTieredFloor;
use partitions::{SegmentInspectionError, SegmentRepair};
use std::os::unix::fs::FileExt;
use std::time::Duration;

const RESERVED_START: u64 = 100;
const OLD_EMPTY_START: u64 = 1;

fn trimmed_empty_runtime(config: &ServerConfig) -> TopicRuntimeOptions {
    let first = send_prepare(config, 1, 0, 0);
    let body_bytes = first.as_slice().len() - size_of::<PrepareHeader>();
    TopicRuntimeOptions {
        durability: iggy_common::Durability::Replicated,
        // The original segment is full even when the WAL has not rolled yet.
        segment_size: Some(IggyByteSize::from(body_bytes as u64)),
        tiered_storage: true,
        preallocate_segments: Some(false),
        ..Default::default()
    }
}

async fn fresh_copy(
    config: &ServerConfig,
    dates: StorageDates,
    placement: &GroupPlacement,
    self_replica_id: u8,
    runtime: TopicRuntimeOptions,
) -> IggyPartition<Rc<IggyMessageBus>> {
    let namespace = IggyNamespace::new(1, 1, 0);
    Box::pin(build_partition_fresh(
        config,
        dates,
        &solo_partitions_config(config),
        FreshPartition {
            namespace,
            stats: Arc::new(PartitionStats::default()),
            created_revision: 0,
            created_op: 0,
            created_at_us: 0,
            runtime_options: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id,
        },
        *placement,
        0,
        Rc::new(IggyMessageBus::new(0)),
    ))
    .await
    .unwrap()
}

async fn fresh_source(
    config: &ServerConfig,
    runtime: TopicRuntimeOptions,
) -> IggyPartition<Rc<IggyMessageBus>> {
    fresh_copy(
        config,
        StorageDates::read(&config.get_system_path()).await.unwrap(),
        &ReplicaSet::all(1).into(),
        0,
        runtime,
    )
    .await
}

async fn prepare_reserved_history(
    config: &ServerConfig,
    roll_before_checkpoint: bool,
) -> SegmentPosition {
    let namespace = IggyNamespace::new(1, 1, 0);
    let dir = config.get_partition_path(1, 1, 0);
    let wal = Path::new(&dir).join("prepares-0");
    drop(Box::pin(fresh_source(config, trimmed_empty_runtime(config))).await);
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    let prepare = send_prepare(config, 1, 0, 0);
    let parent = prepare.header().checksum;
    journal.append(prepare.into_frozen()).await.unwrap();
    let op = if roll_before_checkpoint {
        let size = size_of::<PrepareHeader>();
        let roll = Message::<PrepareHeader>::new(size).transmute_header(
            |_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.operation = Operation::RollSegment;
                header.cluster = CLUSTER;
                header.group = namespace.inner();
                header.op = 2;
                header.parent = parent;
                header.size = u32::try_from(size).unwrap();
                header.checksum = header.identity_checksum();
            },
        );
        journal.append(roll.into_frozen()).await.unwrap();
        2
    } else {
        1
    };
    write_receipt_checkpoint(&wal, config, namespace, op, OLD_EMPTY_START);
    journal.checkpoint(op).await.unwrap();
    let checkpoint = journal.segment_checkpoint().unwrap();
    assert_eq!(checkpoint.next_offset, OLD_EMPTY_START);
    drop(journal);
    let retired = solo_partitions_config(config).get_messages_path(1, 1, 0, 0);
    assert!(std::fs::metadata(&retired).unwrap().len() > 0);

    let (store, _) = open_partition_superblock(&dir, solo_identity(), 0)
        .await
        .unwrap();
    store
        .write(&reserved_solo_state(RESERVED_START).to_bytes())
        .await
        .unwrap();
    checkpoint
}

#[compio::test]
async fn a_trimmed_legacy_checkpoint_without_a_proven_frontier_refuses_before_reanchoring() {
    use super::legacy_wal_recovery::{control_prepare, store_offset_body};

    for later_control in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let dir = PathBuf::from(config.get_partition_path(1, 1, 0));
        let paths = solo_partitions_config(&config);
        let namespace = IggyNamespace::new(1, 1, 0);
        let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
        let checkpoint = Box::pin(prepare_reserved_history(&config, true)).await;
        assert_eq!(checkpoint.length, 0);
        let wal = dir.join("prepares-0");
        let op = if later_control {
            let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
                .await
                .unwrap();
            let parent = journal.checkpoint_checksum().unwrap();
            journal
                .append(
                    control_prepare(
                        &config,
                        3,
                        Operation::StoreConsumerOffset,
                        parent,
                        &store_offset_body(),
                    )
                    .into_frozen(),
                )
                .await
                .unwrap();
            journal.checkpoint(3).await.unwrap();
            3
        } else {
            2
        };
        write_receipt_checkpoint(&wal, &config, namespace, op, 0);
        std::fs::remove_file(paths.get_messages_path(1, 1, 0, 0)).unwrap();
        for obsolete in [
            PathBuf::from(paths.get_index_path(1, 1, 0, 0)),
            segment_chain::chain_path(dir.to_str().unwrap()).into(),
        ] {
            if obsolete.exists() {
                std::fs::remove_file(obsolete).unwrap();
            }
        }
        let mut load = trimmed_empty_load(&config, &metadata).await;
        load.topic_runtime.topic.tiered_storage = false;
        let before = disk_snapshot(&dir);
        let reason = Box::pin(crate::boot::inspect_fixture_wal(&load, 1, false))
            .await
            .unwrap_err();
        assert!(
            matches!(reason, RefusalReason::PrepareWal(ref e) if e.to_string().contains("no proven message frontier")),
            "{reason:?}"
        );
        assert_eq!(disk_snapshot(&dir), before);
        let result = Box::pin(load_partition(
            load,
            &paths,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            None,
            &mut ChainRecovery::Kept,
        ))
        .await;
        assert!(
            matches!(result, Err(ServerError::PartitionRecovery(PartitionRecoveryError::Refused {reason: PartitionRecoveryRefusal::PrepareWal {ref source, ..}, ..})) if source.to_string().contains("no proven message frontier"))
        );
        assert_eq!(
            published_checkpoint(dir.to_str().unwrap()),
            Some(checkpoint)
        );
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, RESERVED_START)).exists());
    }
}

async fn prepare_trimmed_empty_partition(
    config: &ServerConfig,
    roll_before_checkpoint: bool,
) -> SegmentPosition {
    let checkpoint = prepare_reserved_history(config, roll_before_checkpoint).await;
    let namespace = IggyNamespace::new(1, 1, 0);
    let dir = config.get_partition_path(1, 1, 0);
    // Retention persisted the trim, but crashed before unlinking the last log.
    let prefix = partitions::object_prefix(namespace, 0);
    let chain = segment_chain::read_chain(&dir).await.unwrap();
    if chain.is_none() {
        segment_chain::create_chain(&dir, &prefix).await.unwrap();
    }
    let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
    segment_chain::append_record(
        &segment_chain::chain_path(&dir),
        chain.valid_len,
        &ChainRecord::TrimPoint(0),
    )
    .await
    .unwrap();
    checkpoint
}

async fn trimmed_empty_load<'a>(
    config: &'a ServerConfig,
    metadata: &'a Partition,
) -> PartitionLoad<'a> {
    let namespace = IggyNamespace::new(1, 1, 0);
    PartitionLoad {
        config,
        dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
        namespace,
        partition_stats: Arc::new(PartitionStats::default()),
        release_floor: None,
        partition_metadata: metadata,
        peer_prefix: None,
        topic_runtime: trimmed_empty_runtime(config).into(),
        cluster_id: CLUSTER,
        self_replica_id: 0,
    }
}

async fn inspect_trimmed_empty_partition(
    config: &ServerConfig,
) -> Result<Vec<SegmentRepair>, RefusalReason> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    let load = trimmed_empty_load(config, &metadata).await;
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let before = disk_snapshot(&directory);
    let result = crate::boot::inspect_fixture_wal(&load, 1, false).await;
    assert_eq!(disk_snapshot(&directory), before);
    result.map(|(repairs, _)| repairs)
}

async fn load_trimmed_empty_partition(
    config: &ServerConfig,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    Box::pin(load_partition(
        trimmed_empty_load(config, &metadata).await,
        &solo_partitions_config(config),
        ReplicaSet::all(1),
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
    ))
    .await
}

fn published_checkpoint(dir: &str) -> Option<SegmentPosition> {
    let frontier = Path::new(dir)
        .join("prepares-0")
        .join(journal::partition_journal::FRONTIER_FILE_NAME);
    let bytes = std::fs::read(frontier).unwrap();
    journal::PartitionPrepareJournal::published_segment_checkpoint(&bytes)
}

async fn assert_empty_partition_reopens_at_reservation(config: &ServerConfig) {
    let dir = config.get_partition_path(1, 1, 0);
    let paths = solo_partitions_config(config);
    for boot in 1..=2 {
        let partition = load_trimmed_empty_partition(config)
            .await
            .unwrap_or_else(|error| panic!("boot {boot} must load the empty partition: {error:?}"));
        assert_eq!(partition.offset_frontier(), OLD_EMPTY_START, "boot {boot}");
        assert_eq!(
            partition.recovered_durable_offset,
            OLD_EMPTY_START.checked_sub(1),
            "boot {boot}"
        );
        assert_eq!(partition.mint_frontier(), RESERVED_START, "boot {boot}");
        assert_eq!(partition.log.segments().len(), 1);
        assert_eq!(partition.log.active_segment().start_offset, RESERVED_START);
        assert_eq!(partition.log.active_segment().size.as_bytes_u64(), 0);
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, 0)).exists());
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, OLD_EMPTY_START)).exists());
        drop(partition);
        let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
        assert_eq!(
            chain.records,
            [
                ChainRecord::TrimPoint(0),
                ChainRecord::TrimPoint(RESERVED_START - 1)
            ],
        );
        assert_eq!(
            published_checkpoint(&dir),
            Some(SegmentPosition {
                start_offset: RESERVED_START,
                next_offset: RESERVED_START,
                ..Default::default()
            }),
        );
    }
}

#[compio::test]
async fn loading_a_trimmed_empty_partition_twice_recovers_the_reserved_segment() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    prepare_trimmed_empty_partition(&config, false).await;
    let repairs = inspect_trimmed_empty_partition(&config).await.unwrap();
    assert!(repairs.contains(&SegmentRepair::ReanchorEmpty {
        from: OLD_EMPTY_START,
        to: RESERVED_START,
    }));
    assert_empty_partition_reopens_at_reservation(&config).await;
}

fn learner_placement() -> (StorageDates, GroupPlacement) {
    singleton_move_to(&ReplicaSet::all(1).into(), 1)
}

fn singleton_move_to(current: &GroupPlacement, incoming: u8) -> (StorageDates, GroupPlacement) {
    let dates = StorageDates {
        incarnation: Some(StorageIncarnation::from(100 + u128::from(incoming))),
        ..StorageDates::default()
    };
    let placement = GroupPlacement {
        transition: Some((
            AuthorizedTransition {
                target: GroupConfiguration::new(
                    ConfigurationEpoch::from(u64::from(current.committed.epoch()) + 1),
                    ReplicaSet::new(&[incoming]).unwrap(),
                    &[dates.incarnation.unwrap()],
                )
                .unwrap(),
                cut_committed: false,
            },
            None,
        )),
        ..*current
    };
    (dates, placement)
}

async fn reopen_learner(
    config: &ServerConfig,
    dates: StorageDates,
    placement: &GroupPlacement,
) -> IggyPartition<Rc<IggyMessageBus>> {
    let learner = Box::pin(reopen_copy(
        config,
        dates,
        placement,
        1,
        trimmed_empty_runtime(config),
    ))
    .await;
    assert!(learner.consensus().is_learner());
    learner
}

async fn reopen_copy(
    config: &ServerConfig,
    dates: StorageDates,
    placement: &GroupPlacement,
    self_replica_id: u8,
    runtime: TopicRuntimeOptions,
) -> IggyPartition<Rc<IggyMessageBus>> {
    let namespace = IggyNamespace::new(1, 1, 0);
    let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
    Box::pin(load_partition(
        PartitionLoad {
            config,
            dates,
            namespace,
            partition_stats: Arc::new(PartitionStats::default()),
            release_floor: None,
            partition_metadata: &metadata,
            peer_prefix: None,
            topic_runtime: runtime.into(),
            cluster_id: CLUSTER,
            self_replica_id,
        },
        &solo_partitions_config(config),
        *placement,
        Rc::new(IggyMessageBus::new(0)),
        None,
        &mut ChainRecovery::Kept,
    ))
    .await
    .unwrap()
}

#[compio::test]
async fn given_a_reserved_tail_when_deleting_its_sealed_first_offset_should_transfer_the_trim() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    Box::pin(prepare_reserved_history(&config, false)).await;
    let mut source = Box::pin(load_trimmed_empty_partition(&config))
        .await
        .unwrap();
    let namespace = IggyNamespace::new(1, 1, 0);
    Box::pin(source.open_segment_chain(partitions::object_prefix(namespace, 0)))
        .await
        .unwrap();
    let first = source.nth_oldest_sealed_end_offset(1);
    assert_eq!(first, Some(0));
    assert_eq!(
        source.handover_append_witness().unwrap().sealed_start,
        Some(0)
    );
    let seed = metadata::stm::stream::Streams::default();
    seed.seed_namespace(namespace, namespace.inner(), 0);
    let mut state = seed.read(Clone::clone);
    let revision = source.created_revision();
    state
        .items
        .make_mut(1, 0)
        .unwrap()
        .topics
        .get_mut(1)
        .unwrap()
        .partitions[0]
        .created_revision = revision;
    let streams = metadata::stm::stream::Streams::from(state);
    let truncate = metadata::stm::stream::TruncatePartitionRequest {
        stream_id: iggy_binary_protocol::WireIdentifier::numeric(1),
        topic_id: iggy_binary_protocol::WireIdentifier::numeric(1),
        partition_id: 0,
        up_to_offset: first.unwrap(),
        delete_first_offset: true,
        expected_history: Some(revision),
    };
    let prepare = crate::dispatch::test_support::prepare_message(
        Operation::TruncatePartition,
        1,
        1,
        &truncate.to_bytes(),
    );
    let reply = metadata::stm::State::apply(&streams, prepare).unwrap();
    assert!(matches!(reply, iggy_common::Either::Left(result) if result.code == 0));
    let watermark = streams.read(|state| {
        state
            .committed_partition(namespace)
            .unwrap()
            .delete_watermark()
    });
    assert_eq!(watermark, Some(0));
    let removed = Box::pin(source.remove_sealed_segments_up_to(watermark.unwrap())).await;
    assert_eq!((removed.segments, removed.messages), (1, 1));
    assert!(removed.invalidates_transfer);
    assert_eq!(source.nth_oldest_sealed_end_offset(1), None);
    assert_eq!(source.chain_trim_point(), Some(RESERVED_START - 1));
    drop(source);

    let mut source = Box::pin(load_trimmed_empty_partition(&config))
        .await
        .unwrap();
    let witness = AppendReservation {
        offset: RESERVED_START,
        sealed_start: None,
    };
    assert_eq!(source.handover_append_witness(), Some(witness));
    let offer = Box::pin(source.state_transfer_offer(&solo_partitions_config(&config)))
        .await
        .unwrap();
    assert_eq!(offer.commit_op, 1);
    assert_eq!(offer.offsets.1[4], 13);
    assert!(offer.segments.is_empty());

    let target_root = tempfile::tempdir().unwrap();
    let target = solo_config(&target_root);
    let (dates, placement) = learner_placement();
    let mut learner = Box::pin(fresh_copy(
        &target,
        dates,
        &placement,
        1,
        trimmed_empty_runtime(&target),
    ))
    .await;
    Box::pin(learner.install_state_transfer_with_chain(
        &solo_partitions_config(&target),
        offer.commit_op,
        Vec::new(),
        &offer.offsets.1,
        Some(&offer.chain.as_ref().unwrap().1),
    ))
    .await
    .unwrap();
    drop(learner);
    let learner = Box::pin(reopen_learner(&target, dates, &placement)).await;
    assert_eq!(learner.handover_append_witness(), Some(witness));
    assert_eq!(learner.offset_frontier(), 1);
    assert_eq!(learner.nth_oldest_sealed_end_offset(1), None);
}

#[compio::test]
async fn transferring_a_reserved_empty_tail_preserves_both_frontiers_after_reopen() {
    let source_root = tempfile::tempdir().unwrap();
    let source_config = solo_config(&source_root);
    prepare_trimmed_empty_partition(&source_config, false).await;
    let mut source = Box::new(
        Box::pin(load_trimmed_empty_partition(&source_config))
            .await
            .unwrap(),
    );
    assert_eq!(source.offset_frontier(), OLD_EMPTY_START);
    assert_eq!(source.mint_frontier(), RESERVED_START);
    let offer = Box::pin(source.state_transfer_offer(&solo_partitions_config(&source_config)))
        .await
        .unwrap();
    assert!(offer.segments.is_empty());

    let destination_root = tempfile::tempdir().unwrap();
    let destination_config = solo_config(&destination_root);
    let (dates, placement) = learner_placement();
    let mut destination = Box::pin(fresh_copy(
        &destination_config,
        dates,
        &placement,
        1,
        trimmed_empty_runtime(&destination_config),
    ))
    .await;
    assert!(destination.consensus().is_learner());
    Box::pin(destination.install_state_transfer_with_chain(
        &solo_partitions_config(&destination_config),
        offer.commit_op,
        Vec::new(),
        &offer.offsets.1,
        Some(&offer.chain.as_ref().unwrap().1),
    ))
    .await
    .unwrap();
    assert_eq!(destination.offset_frontier(), OLD_EMPTY_START);
    assert_eq!(destination.mint_frontier(), RESERVED_START);
    assert_eq!(
        destination.log.active_segment().start_offset,
        RESERVED_START
    );
    drop(destination);

    let mut reopened = Box::pin(reopen_learner(&destination_config, dates, &placement)).await;
    assert!(reopened.consensus().is_learner());
    assert_eq!(reopened.offset_frontier(), OLD_EMPTY_START);
    assert_eq!(reopened.mint_frontier(), RESERVED_START);
    assert_eq!(reopened.log.active_segment().start_offset, RESERVED_START);
    assert_eq!(reopened.handover_append_reservation(), Some(RESERVED_START));

    // A lease extension writes no prepare. The source can restart with a new
    // append position at the same committed op while the learner still holds
    // the old position.
    drop(source);
    let extended = RESERVED_START * 2;
    let source_dir = source_config.get_partition_path(1, 1, 0);
    let (store, state) = open_partition_superblock(&source_dir, solo_identity(), 0)
        .await
        .unwrap();
    let mut state = state.unwrap();
    state.offset_reserved = extended;
    store.write(&state.to_bytes()).await.unwrap();
    drop(store);
    let mut source = Box::pin(load_trimmed_empty_partition(&source_config))
        .await
        .unwrap();
    assert_eq!(source.handover_append_reservation(), Some(extended));
    let refreshed = Box::pin(source.state_transfer_offer(&solo_partitions_config(&source_config)))
        .await
        .unwrap();
    assert_eq!(refreshed.commit_op, offer.commit_op);
    Box::pin(reopened.install_state_transfer_with_chain(
        &solo_partitions_config(&destination_config),
        refreshed.commit_op,
        Vec::new(),
        &refreshed.offsets.1,
        Some(&refreshed.chain.as_ref().unwrap().1),
    ))
    .await
    .unwrap();
    assert_eq!(reopened.offset_frontier(), OLD_EMPTY_START);
    assert_eq!(reopened.handover_append_reservation(), Some(extended));

    let stale = Box::pin(reopened.install_state_transfer_with_chain(
        &solo_partitions_config(&destination_config),
        offer.commit_op,
        Vec::new(),
        &offer.offsets.1,
        Some(&offer.chain.as_ref().unwrap().1),
    ))
    .await;
    assert!(matches!(
        stale,
        Err(partitions::state_transfer::PartitionInstallError::Offsets(
            partitions::state_transfer::ConsumerOffsetsWireError::InvalidAppendReservation
        ))
    ));
    drop(reopened);
    let dir = destination_config.get_partition_path(1, 1, 0);
    let namespace = IggyNamespace::new(1, 1, 0);
    let wal = Path::new(&dir).join("prepares-0");
    let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.segment_checkpoint().unwrap().next_offset, extended);
    assert!(journal.segment_checkpoint_is_reserved());
    let prepare = send_prepare(
        &destination_config,
        refreshed.commit_op + 1,
        journal.checkpoint_checksum().unwrap(),
        extended,
    );
    journal.append(prepare.into_frozen()).await.unwrap();
    drop(journal);
    let journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
        .await
        .unwrap();
    assert_eq!(journal.segment_tail().unwrap().next_offset, extended + 1);
}

fn adopt_source_view(
    learner: &IggyPartition<Rc<IggyMessageBus>>,
    source: &IggyPartition<Rc<IggyMessageBus>>,
) {
    use consensus::PlaneKind;
    use iggy_binary_protocol::{ConsensusHeader, StartViewHeader};

    let primary = source.consensus();
    let local = learner.consensus();
    let message = Message::<StartViewHeader>::new(size_of::<StartViewHeader>()).transmute_header(
        |_, header: &mut StartViewHeader| {
            header.command = Command::StartView;
            header.cluster = primary.cluster();
            header.group = primary.group();
            header.view = primary.view();
            header.configuration_epoch = primary.configuration_epoch();
            header.replica = primary.replica();
            header.op = primary.sequencer().current_sequence();
            header.commit = primary.commit_max();
            header.incarnation = local.incarnation();
            header.size = u32::try_from(size_of::<StartViewHeader>()).unwrap();
            header.seal();
        },
    );
    local
        .try_handle_start_view(PlaneKind::Partitions, message.header(), &[], |op| {
            learner.applied_header(op)
        })
        .unwrap();
    assert!(local.is_normal() && local.is_learner());
}

async fn install_learner_offer(
    config: &ServerConfig,
    learner: &mut IggyPartition<Rc<IggyMessageBus>>,
    offer: &PartitionStateTransferOffer,
) {
    use consensus::StateTransferStage;

    let partitions = solo_partitions(config);
    assert_eq!(
        learner.consensus().state_transfer_stage(),
        StateTransferStage::AwaitingTarget
    );
    learner
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Fetching);
    learner.set_transfer(Some(PartitionTransferSession {
        nonce: 1,
        peer: 0,
        commit_op: offer.commit_op,
        artifacts: Vec::new(),
        target_accepted: true,
        hash_seals: offer.chain.is_some(),
        idle_ticks: 0,
        local_writer_wait_ticks: 0,
        spill: None,
        scan: None,
        seed: None,
        pulled_len: 0,
        slot: partitions.transfer_slot(),
    }));
    let mut staged = Vec::new();
    for segment in &offer.segments {
        let bytes = std::fs::read(&segment.log_path).unwrap();
        let spill = learner.begin_transfer_segment_spill(&segment.entry, bytes, None);
        compio::time::timeout(Duration::from_secs(5), async {
            while !spill.landed() {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("segment spill");
        let result = spill.result.borrow_mut().take().unwrap().unwrap();
        staged.push(learner.accept_transfer_segment_spill(result));
    }
    learner.set_transfer(None);
    learner
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Installing);
    Box::pin(learner.install_state_transfer_with_chain(
        partitions.config(),
        offer.commit_op,
        staged,
        &offer.offsets.1,
        offer.chain.as_ref().map(|(_, bytes)| bytes.as_slice()),
    ))
    .await
    .expect("install the offered state on the learner");
    learner
        .consensus()
        .set_state_transfer_stage(StateTransferStage::Idle);
    learner.note_transfer_installed();
    // This offer covers the entire source view. The shard reconciles the
    // adopted log after installing and before reporting learner progress.
    let consensus = learner.consensus();
    let head = consensus.sequencer().current_sequence();
    assert_eq!(head, offer.commit_op);
    assert_eq!(
        consensus::view_log_proof(consensus.commit_min(), &[], head, |op| learner
            .applied_header(op)),
        consensus::ViewLogProof::Proven
    );
    consensus.settle_view_log_proof();
}

pub(super) async fn apply_through(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    op: u64,
) {
    let paths = solo_partitions_config(config);
    compio::time::timeout(Duration::from_secs(5), async {
        while partition.durable_applied_op() != Some(op) || partition.repair().is_some() {
            assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
            let _ready = partition.persist_superblock_if_needed().await;
            Box::pin(partition.drive_persistence()).await;
            let mut loopback = Vec::new();
            partition.consensus().drain_loopback_into(&mut loopback);
            for ack in loopback {
                Box::pin(
                    partition.on_ack(
                        ack.try_into_typed::<iggy_binary_protocol::PrepareOkHeader>()
                            .unwrap(),
                        &paths,
                    ),
                )
                .await;
            }
            if partition.repair().is_some() {
                let outcome = Box::pin(partition.complete_repair(&paths)).await;
                let expected = if partition.repair().is_some() {
                    partitions::RepairConclusion::InProgress
                } else {
                    partitions::RepairConclusion::Done
                };
                assert_eq!(outcome, expected);
            } else {
                Box::pin(partition.commit_journal(&paths)).await;
            }
            if partition.consensus().commit_min() == op && partition.durable_applied_op() != Some(op) {
                // Replicated sends may commit before the buffered WAL is synced.
                assert!(Box::pin(partition.flush_committed_messages(&paths)).await.unwrap());
            }
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap_or_else(|_| {
        let consensus = partition.consensus();
        panic!(
            "op {op} at view {}: head {}, commit {}..{}, durable {:?}, WAL checksum {:?}, certified view {}",
            consensus.view(),
            consensus.sequencer().current_sequence(),
            consensus.commit_min(),
            consensus.commit_max(),
            partition.durable_applied_op(),
            partition.wal_checksum(op),
            partition.wal_keeps_log_view(),
        );
    });
}

async fn reserved_source_offer(
    config: &ServerConfig,
    has_history: bool,
) -> (
    Box<IggyPartition<Rc<IggyMessageBus>>>,
    Rc<PartitionStateTransferOffer>,
    AppendReservation,
) {
    if has_history {
        Box::pin(prepare_reserved_history(config, false)).await;
    } else {
        drop(Box::pin(fresh_source(config, trimmed_empty_runtime(config))).await);
    }
    let source_dir = config.get_partition_path(1, 1, 0);
    let reserved = recorded_reservation(&source_dir).await;
    let witness = AppendReservation {
        offset: reserved,
        sealed_start: has_history.then_some(0),
    };
    let committed = u64::from(has_history);
    let mut source = Box::new(
        Box::pin(load_trimmed_empty_partition(config))
            .await
            .unwrap(),
    );
    assert_eq!(source.handover_append_witness(), Some(witness));
    drop(source);
    source = Box::new(
        Box::pin(load_trimmed_empty_partition(config))
            .await
            .unwrap(),
    );
    assert_eq!(source.offset_frontier(), committed);
    assert_eq!(source.handover_append_witness(), Some(witness));
    let offer = Box::pin(source.state_transfer_offer(&solo_partitions_config(config)))
        .await
        .unwrap();
    assert_eq!(offer.commit_op, committed);
    assert_eq!(offer.segments.len(), usize::from(has_history));
    assert_eq!(offer.offsets.1[4], if has_history { 14 } else { 13 });
    (source, offer, witness)
}

async fn stage_reserved_learner(
    config: &ServerConfig,
    dates: StorageDates,
    placement: &GroupPlacement,
    source: &IggyPartition<Rc<IggyMessageBus>>,
    offer: &PartitionStateTransferOffer,
    witness: AppendReservation,
) -> Box<IggyPartition<Rc<IggyMessageBus>>> {
    let mut learner = Box::new(
        Box::pin(fresh_copy(
            config,
            dates,
            placement,
            1,
            trimmed_empty_runtime(config),
        ))
        .await,
    );
    if witness.sealed_start.is_some() {
        let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
        let before = disk_snapshot(&directory);
        let missing = Box::pin(learner.install_state_transfer(
            &solo_partitions_config(config),
            offer.commit_op,
            Vec::new(),
            &offer.offsets.1,
        ))
        .await;
        assert!(matches!(
            missing,
            Err(partitions::state_transfer::PartitionInstallError::Offsets(
                partitions::state_transfer::ConsumerOffsetsWireError::InvalidAppendReservation
            ))
        ));
        assert_eq!(disk_snapshot(&directory), before);
    }
    adopt_source_view(&learner, source);
    Box::pin(install_learner_offer(config, &mut learner, offer)).await;
    assert_eq!(learner.handover_append_witness(), Some(witness));
    assert!(!learner.requires_state_transfer());
    let namespace = IggyNamespace::new(1, 1, 0);
    assert!(partitions::gains_history_record(
        learner.consensus().holds_history_record(),
        learner.consensus().is_normal(),
        learner.requires_state_transfer()
    ));
    clear_history_pending(&config.get_system_path(), namespace)
        .await
        .unwrap();
    drop(learner);
    let mut target = Box::new(Box::pin(reopen_learner(config, dates, placement)).await);
    assert!(target.consensus().is_learner());
    assert_eq!(target.durable_applied_op(), None);
    assert_eq!(target.offset_frontier(), offer.commit_op);
    assert_eq!(target.handover_append_witness(), Some(witness));
    if witness.sealed_start.is_some() {
        let log = solo_partitions_config(config).get_messages_path(1, 1, 0, 0);
        assert_eq!(
            std::fs::read(log).unwrap(),
            std::fs::read(&offer.segments[0].log_path).unwrap()
        );
    }

    // A restarted learner must adopt the primary's view and restage before
    // acknowledging, even when the disk already holds the exact cursor.
    adopt_source_view(&target, source);
    Box::pin(install_learner_offer(config, &mut target, offer)).await;
    assert_eq!(target.durable_applied_op(), Some(offer.commit_op));
    assert_eq!(target.handover_append_witness(), Some(witness));
    target
}

async fn commit_move(
    source: &mut IggyPartition<Rc<IggyMessageBus>>,
    source_config: &ServerConfig,
    target: &mut IggyPartition<Rc<IggyMessageBus>>,
    target_config: &ServerConfig,
    placement: &GroupPlacement,
    cut_op: u64,
) -> (partitions::handover::GroupCut, u32) {
    let configuration = placement.transition.unwrap().0.target;
    let cut = partitions::handover::GroupCut {
        authorized_op: u64::from(configuration.epoch()),
        source_epoch: placement.committed.epoch(),
        target: configuration,
        designated: 0,
    };
    source
        .consensus()
        .register_learners(
            LearnerSet::incoming(&source.consensus().members(), &cut.target).unwrap(),
        )
        .unwrap();
    source.log.journal().inner.set_repair_retention(true);
    source.begin_handover_drain(Instant::now() + Duration::from_secs(30));
    assert!(source.persist_superblock_if_needed().await);
    let request = source.cut_request(&cut, cut_op).unwrap();
    Box::pin(source.on_request(request, None)).await;
    assert_eq!(source.consensus().sequencer().current_sequence(), cut_op);
    Box::pin(apply_through(source, source_config, cut_op)).await;
    let (_, checksum, view) = source.committed_cut().unwrap();
    let frame = source.log.journal().inner.repair_entry(cut_op).unwrap();
    let prepare = Message::<PrepareHeader>::try_from(server_common::iobuf::Owned::copy_from_slice(
        frame.as_slice(),
    ))
    .unwrap();
    assert!(target.commit_through_cut(cut_op, checksum));
    target.set_repair(Some(partitions::RepairSession {
        nonce: 2,
        peer: 0,
        view,
        from_op: cut_op,
        commit_to_op: cut_op,
        fetch_to_op: cut_op,
        floor: None,
        idle_ticks: 0,
        floor_pulled_from: 0,
        requested_from: Some(cut_op),
    }));
    assert_eq!(
        Box::pin(target.apply_repaired_prepare(prepare)).await,
        partitions::RepairIngest::Handled
    );
    assert_eq!(target.applied_header(cut_op).unwrap().checksum, checksum);
    Box::pin(apply_through(target, target_config, cut_op)).await;
    assert!(target.cut_survives_restart());
    let target_view = consensus::target_view_after(
        view,
        cut.target.members().nodes(),
        target.consensus().node_id(),
    )
    .unwrap();
    assert_eq!(target.enter_cut_target(target_view).unwrap(), cut);
    compio::time::timeout(Duration::from_secs(5), async {
        while !target.persist_superblock_if_needed().await {
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("certify the target view");
    let confirm = target.confirm_request(&cut, cut_op + 1).unwrap();
    Box::pin(target.on_request(confirm, None)).await;
    assert_eq!(
        target.consensus().sequencer().current_sequence(),
        cut_op + 1
    );
    Box::pin(apply_through(target, target_config, cut_op + 1)).await;
    assert_eq!(target.handover().unwrap().confirmed_cut().unwrap().cut, cut);

    (cut, target_view)
}

async fn append_one_at(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    op: u64,
    client: u128,
    offset: u64,
) {
    let request = send_prepare(config, op, 0, 0).transmute_header(
        |prepare, header: &mut RoutedRequestHeader| {
            header.command = Command::Request;
            header.operation = Operation::SendMessages;
            header.client = client;
            header.session = 1;
            header.request = 1;
            header.group = prepare.group;
            header.partition_incarnation = partition.created_revision();
            header.size = prepare.size;
        },
    );
    Box::pin(partition.on_request(request, None)).await;
    assert_eq!(partition.consensus().sequencer().current_sequence(), op);
    Box::pin(apply_through(partition, config, op)).await;
    assert_eq!(partition.offset_frontier(), offset + 1);
    let paths = solo_partitions_config(config);
    let bytes = std::fs::read(paths.get_messages_path(1, 1, 0, offset)).unwrap();
    let batch = server_common::send_messages::decode_batch_slice(&bytes).unwrap();
    assert_eq!(
        (batch.header.base_offset, batch.header.message_count),
        (offset, 1)
    );
}

async fn move_and_append_at_reservation(has_history: bool) {
    let source_root = tempfile::tempdir().unwrap();
    let source_config = solo_config(&source_root);
    let (mut source, offer, witness) =
        Box::pin(reserved_source_offer(&source_config, has_history)).await;
    let reserved = witness.offset;
    let target_root = tempfile::tempdir().unwrap();
    let target_config = solo_config(&target_root);
    let (dates, placement) = learner_placement();
    let mut target = Box::pin(stage_reserved_learner(
        &target_config,
        dates,
        &placement,
        &source,
        &offer,
        witness,
    ))
    .await;
    let cut_op = offer.commit_op + 1;
    let (cut, target_view) = Box::pin(commit_move(
        &mut source,
        &source_config,
        &mut target,
        &target_config,
        &placement,
        cut_op,
    ))
    .await;
    assert!(target.consensus().is_acting_primary());
    let op = cut_op + 2;
    Box::pin(append_one_at(&mut target, &target_config, op, 1, reserved)).await;
    drop(target);
    // The cut and its confirmation live in the command WAL. Server recovery
    // opens it with the sparse data WAL and verifies their combined history.
    let committed_placement = GroupPlacement {
        committed: cut.target,
        committed_view: Some(target_view),
        transition: None,
        staged_cut: None,
    };
    let reopened = Box::pin(reopen_copy(
        &target_config,
        dates,
        &committed_placement,
        1,
        trimmed_empty_runtime(&target_config),
    ))
    .await;
    assert!(reopened.consensus().is_acting_primary());
    assert_eq!(reopened.consensus().commit_min(), op);
    assert_eq!(
        reopened.handover().unwrap().confirmed_cut().unwrap().cut,
        cut
    );
    assert_eq!(reopened.offset_frontier(), reserved + 1);
}

#[compio::test]
async fn given_a_singleton_restarted_before_first_send_when_its_first_segment_expires_should_transfer_the_range()
 {
    let runtime = local_expiry_runtime();
    let source_root = tempfile::tempdir().unwrap();
    let source_config = solo_config(&source_root);
    drop(Box::pin(fresh_source(&source_config, runtime)).await);
    let source_dates = StorageDates::read(&source_config.get_system_path())
        .await
        .unwrap();
    let mut source = Box::new(
        Box::pin(reopen_copy(
            &source_config,
            source_dates,
            &ReplicaSet::all(1).into(),
            0,
            runtime,
        ))
        .await,
    );
    assert_eq!(source.offset_frontier(), 0);
    let start = source.mint_frontier();
    assert!(start > 0);

    let target_root = tempfile::tempdir().unwrap();
    let target_config = solo_config(&target_root);
    let (dates, placement) = learner_placement();
    let mut target =
        Box::new(Box::pin(fresh_copy(&target_config, dates, &placement, 1, runtime)).await);
    Box::pin(stage_active_copy(
        &mut source,
        &source_config,
        &mut target,
        &target_config,
        1,
        start,
    ))
    .await;
    let (offer, proof) = Box::pin(roll_and_expire(&mut source, &source_config, start)).await;
    assert_eq!(&proof[..8], b"IGGYEXRG");
    assert_eq!(&proof[24..32], &start.to_le_bytes());
    drop(offer);
    drop(source);

    let mut source = Box::new(
        Box::pin(reopen_copy(
            &source_config,
            source_dates,
            &ReplicaSet::all(1).into(),
            0,
            runtime,
        ))
        .await,
    );
    let reserved = source.handover_append_reservation().unwrap();
    assert!(reserved > start + 1);
    let offer = Box::pin(source.state_transfer_offer(&solo_partitions_config(&source_config)))
        .await
        .unwrap();
    assert_expiry_offer(
        &offer,
        source.consensus().commit_min(),
        start + 1,
        Some(reserved),
        &proof,
    );

    adopt_source_view(&target, &source);
    target.consensus().begin_state_transfer_await();
    Box::pin(install_learner_offer(&target_config, &mut target, &offer)).await;
    assert_eq!(target.offset_frontier(), start + 1);
    assert_eq!(target.handover_append_reservation(), Some(reserved));
    assert_eq!(std::fs::read(expiry_marker(&target_config)).unwrap(), proof);
    let old = solo_partitions_config(&target_config).get_messages_path(1, 1, 0, start);
    assert!(!Path::new(&old).exists());

    drop(target);
    let target = Box::pin(reopen_copy(&target_config, dates, &placement, 1, runtime)).await;
    assert_eq!(target.offset_frontier(), start + 1);
    assert_eq!(target.handover_append_reservation(), Some(reserved));
    assert_eq!(std::fs::read(expiry_marker(&target_config)).unwrap(), proof);
}

#[compio::test]
async fn moving_a_singleton_after_local_expiry_replaces_the_learners_active_copy() {
    let runtime = local_expiry_runtime();
    let source_root = tempfile::tempdir().unwrap();
    let source_config = solo_config(&source_root);
    let source_dir = source_config.get_partition_path(1, 1, 0);
    let mut source = Box::new(Box::pin(fresh_source(&source_config, runtime)).await);
    let target_root = tempfile::tempdir().unwrap();
    let target_config = solo_config(&target_root);
    let (dates, placement) = learner_placement();
    let mut target =
        Box::new(Box::pin(fresh_copy(&target_config, dates, &placement, 1, runtime)).await);
    Box::pin(stage_active_copy(
        &mut source,
        &source_config,
        &mut target,
        &target_config,
        1,
        0,
    ))
    .await;
    let active_op = source.consensus().commit_min();
    let reserved = recorded_reservation(&source_dir).await;
    assert!(reserved > source.mint_frontier());
    drop(source);

    let (mut source, offer) = Box::pin(offer_after_local_expiry(
        &source_config,
        runtime,
        active_op,
        reserved,
    ))
    .await;
    Box::pin(assert_empty_offer_refused(
        &mut target,
        &target_config,
        offer.commit_op,
        &without_expiry(&offer),
        "v13 without proof",
    ))
    .await;
    Box::pin(assert_invalid_expiry_refused(
        &mut target,
        &target_config,
        &offer,
    ))
    .await;
    adopt_source_view(&target, &source);
    target.require_append_restage();
    target.consensus().begin_state_transfer_await();
    Box::pin(install_learner_offer(&target_config, &mut target, &offer)).await;
    assert!(
        !Path::new(&solo_partitions_config(&target_config).get_messages_path(1, 1, 0, 0)).exists()
    );
    let proof = std::fs::read(expiry_marker(&source_config)).unwrap();
    assert_eq!(std::fs::read(expiry_marker(&target_config)).unwrap(), proof);
    assert_eq!(target.offset_frontier(), 1);
    assert_eq!(target.handover_append_reservation(), Some(reserved));
    let namespace = IggyNamespace::new(1, 1, 0);
    clear_history_pending(&target_config.get_system_path(), namespace)
        .await
        .unwrap();
    drop(target);

    let mut target =
        Box::new(Box::pin(reopen_copy(&target_config, dates, &placement, 1, runtime)).await);
    assert!(target.consensus().is_learner());
    assert_eq!(target.durable_applied_op(), None);
    assert_eq!(target.offset_frontier(), 1);
    assert_eq!(target.handover_append_reservation(), Some(reserved));
    assert_eq!(target.log.active_segment().start_offset, reserved);
    assert_eq!(target.log.active_segment().size.as_bytes_u64(), 0);
    adopt_source_view(&target, &source);
    Box::pin(install_learner_offer(&target_config, &mut target, &offer)).await;
    assert_eq!(target.durable_applied_op(), Some(offer.commit_op));
    let cut_op = offer.commit_op + 1;
    Box::pin(commit_move(
        &mut source,
        &source_config,
        &mut target,
        &target_config,
        &placement,
        cut_op,
    ))
    .await;
    assert!(target.consensus().is_acting_primary());
    // Use a different client so the transferred receipt cannot satisfy this append.
    let op = cut_op + 2;
    Box::pin(append_one_at(&mut target, &target_config, op, 2, reserved)).await;
}

#[compio::test]
async fn moving_a_singleton_after_local_expiry_replaces_the_learners_active_copy_across_two_idle_moves()
 {
    let runtime = local_expiry_runtime();
    let source_root = tempfile::tempdir().unwrap();
    let source_config = solo_config(&source_root);
    let mut source = Box::new(Box::pin(fresh_source(&source_config, runtime)).await);
    let first_root = tempfile::tempdir().unwrap();
    let first_config = solo_config(&first_root);
    let (first_dates, first_move) = learner_placement();
    let (mut first, proof) = Box::pin(stage_expired_roll(
        &mut source,
        &source_config,
        &first_config,
        first_dates,
        &first_move,
    ))
    .await;
    let namespace = IggyNamespace::new(1, 1, 0);
    clear_history_pending(&first_config.get_system_path(), namespace)
        .await
        .unwrap();
    let cut_op = first.consensus().commit_min() + 1;
    let (cut, view) = Box::pin(commit_move(
        &mut source,
        &source_config,
        &mut first,
        &first_config,
        &first_move,
        cut_op,
    ))
    .await;
    drop(source);
    assert!(first.consensus().is_acting_primary());
    assert_ordinary_empty_tail(&first, 1);
    assert!(first.needs_offset_reservation_extension());
    assert!(first.extend_offset_reservation().await);
    assert_eq!(first.consensus().sequencer().current_sequence(), cut_op + 1);
    assert_ordinary_empty_tail(&first, 1);
    drop(first);

    let current = GroupPlacement {
        committed: cut.target,
        committed_view: Some(view),
        transition: None,
        staged_cut: None,
    };
    let (next_dates, second_move) = singleton_move_to(&current, 2);
    let mut first = Box::new(
        Box::pin(reopen_copy(
            &first_config,
            first_dates,
            &second_move,
            1,
            runtime,
        ))
        .await,
    );
    let reserved = 1 + u64::from(first_config.partition.offset_reservation_lease.get());
    assert_eq!(std::fs::read(expiry_marker(&first_config)).unwrap(), proof);
    assert_eq!(first.offset_frontier(), 1);
    assert_eq!(first.handover_append_reservation(), Some(reserved));
    assert!(first.persist_superblock_if_needed().await);
    let second = Box::pin(first.state_transfer_offer(&solo_partitions_config(&first_config)))
        .await
        .unwrap();
    assert_expiry_offer(&second, cut_op + 1, 1, Some(reserved), &proof);

    let next_root = tempfile::tempdir().unwrap();
    let next_config = solo_config(&next_root);
    let mut next = Box::new(
        Box::pin(fresh_copy(
            &next_config,
            next_dates,
            &second_move,
            2,
            runtime,
        ))
        .await,
    );
    adopt_source_view(&next, &first);
    Box::pin(install_learner_offer(&next_config, &mut next, &second)).await;
    assert_eq!(next.handover_append_reservation(), Some(reserved));
    assert_eq!(std::fs::read(expiry_marker(&next_config)).unwrap(), proof);
    let cut_op = second.commit_op + 1;
    let (cut, view) = Box::pin(commit_move(
        &mut first,
        &first_config,
        &mut next,
        &next_config,
        &second_move,
        cut_op,
    ))
    .await;
    let current = GroupPlacement {
        committed: cut.target,
        committed_view: Some(view),
        ..current
    };
    Box::pin(expire_and_transfer_first_reserved_write(
        &mut next,
        &next_config,
        &current,
        reserved,
    ))
    .await;
}

async fn expire_and_transfer_first_reserved_write(
    source: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    current: &GroupPlacement,
    reserved: u64,
) {
    assert!(source.consensus().is_acting_primary());
    assert!(reserved > 1);
    let (third_dates, third_move) = singleton_move_to(current, 3);
    let third_root = tempfile::tempdir().unwrap();
    let third_config = solo_config(&third_root);
    let mut third = Box::new(
        Box::pin(fresh_copy(
            &third_config,
            third_dates,
            &third_move,
            3,
            local_expiry_runtime(),
        ))
        .await,
    );
    Box::pin(stage_active_copy(
        source,
        config,
        &mut third,
        &third_config,
        2,
        reserved,
    ))
    .await;
    let (offer, proof) = Box::pin(roll_and_expire(source, config, reserved)).await;
    adopt_source_view(&third, source);
    third.consensus().begin_state_transfer_await();
    Box::pin(install_learner_offer(&third_config, &mut third, &offer)).await;
    let old_log = solo_partitions_config(&third_config).get_messages_path(1, 1, 0, reserved);
    assert!(!Path::new(&old_log).exists());
    assert_eq!(std::fs::read(expiry_marker(&third_config)).unwrap(), proof);
    assert_eq!(third.durable_applied_op(), Some(offer.commit_op));
    assert_ordinary_empty_tail(&third, reserved + 1);
}

async fn stage_expired_roll(
    source: &mut IggyPartition<Rc<IggyMessageBus>>,
    source_config: &ServerConfig,
    config: &ServerConfig,
    dates: StorageDates,
    placement: &GroupPlacement,
) -> (Box<IggyPartition<Rc<IggyMessageBus>>>, Vec<u8>) {
    let mut first = Box::new(
        Box::pin(fresh_copy(
            config,
            dates,
            placement,
            1,
            local_expiry_runtime(),
        ))
        .await,
    );
    Box::pin(stage_active_copy(
        source,
        source_config,
        &mut first,
        config,
        1,
        0,
    ))
    .await;
    let (offer, proof) = Box::pin(roll_and_expire(source, source_config, 0)).await;
    let legacy = Box::pin(legacy_offer_without_local_expiry(
        source,
        source_config,
        &offer,
        &proof,
    ))
    .await;
    Box::pin(assert_empty_offer_refused(
        &mut first,
        config,
        legacy.commit_op,
        &legacy.offsets.1,
        "legacy offer over local data",
    ))
    .await;
    Box::pin(assert_invalid_expiry_refused(&mut first, config, &offer)).await;
    Box::pin(install_on_empty_learner(source, dates, placement, &legacy)).await;

    adopt_source_view(&first, source);
    first.consensus().begin_state_transfer_await();
    Box::pin(install_learner_offer(config, &mut first, &offer)).await;
    let marker = expiry_marker(config);
    assert_eq!(std::fs::read(&marker).unwrap(), proof);
    let old_log = solo_partitions_config(config).get_messages_path(1, 1, 0, 0);
    assert!(!Path::new(&old_log).exists());
    assert_ordinary_empty_tail(&first, 1);
    Box::pin(assert_invalid_expiry_refused(&mut first, config, &offer)).await;
    // An older peer can restage the same empty frontier without knowing its local proof.
    first.consensus().begin_state_transfer_await();
    Box::pin(install_learner_offer(config, &mut first, &legacy)).await;
    assert_eq!(std::fs::read(&marker).unwrap(), proof);
    assert_ordinary_empty_tail(&first, 1);
    (first, proof)
}

fn expiry_marker(config: &ServerConfig) -> PathBuf {
    PathBuf::from(config.get_partition_path(1, 1, 0)).join("local.expiry")
}

async fn roll_and_expire(
    source: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    offset: u64,
) -> (Rc<PartitionStateTransferOffer>, Vec<u8>) {
    let paths = solo_partitions_config(config);
    let op = source.consensus().commit_min() + 1;
    let size = size_of::<RoutedRequestHeader>();
    let roll = Message::<RoutedRequestHeader>::new(size).transmute_header(
        |_, header: &mut RoutedRequestHeader| {
            header.command = Command::Request;
            header.operation = Operation::RollSegment;
            header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
            header.session = 1;
            header.request = op;
            header.group = source.consensus().group();
            header.partition_incarnation = source.created_revision();
            header.size = u32::try_from(size).unwrap();
        },
    );
    Box::pin(source.on_request(roll, None)).await;
    Box::pin(apply_through(source, config, op)).await;
    assert!(
        Box::pin(source.flush_committed_messages(&paths))
            .await
            .unwrap()
    );
    assert!(matches!(source.log.segments().as_slice(), [sealed, tail]
        if sealed.sealed && sealed.start_offset == offset && sealed.end_offset == offset
            && sealed.size.as_bytes_u64() > 0 && tail.start_offset == offset + 1
            && tail.size.as_bytes_u64() == 0));
    let proof = Box::pin(expire_last_segment(source, config, offset)).await;
    assert!(!Path::new(&paths.get_messages_path(1, 1, 0, offset)).exists());
    assert_ordinary_empty_tail(source, offset + 1);
    let offer = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert_expiry_offer(&offer, op, offset + 1, None, &proof);
    (offer, proof)
}

fn assert_ordinary_empty_tail(partition: &IggyPartition<Rc<IggyMessageBus>>, frontier: u64) {
    assert_eq!(partition.offset_frontier(), frontier);
    assert_eq!(partition.mint_frontier(), frontier);
    assert_eq!(partition.handover_append_reservation(), None);
    assert!(matches!(partition.log.segments().as_slice(), [tail]
        if tail.start_offset == frontier && tail.size.as_bytes_u64() == 0));
}

async fn legacy_offer_without_local_expiry(
    source: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    proven: &PartitionStateTransferOffer,
    proof: &[u8],
) -> Rc<PartitionStateTransferOffer> {
    let paths = solo_partitions_config(config);
    let marker = expiry_marker(config);
    std::fs::remove_file(&marker).unwrap();
    let missing = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert!(missing.segments.is_empty() && missing.chain.is_none());
    assert_eq!(missing.commit_op, proven.commit_op);
    assert_eq!(missing.offsets.1.as_slice(), without_expiry(proven));
    let mut foreign = proof.to_vec();
    foreign[16] ^= 1;
    replace_trailer(&mut foreign);
    std::fs::write(&marker, foreign).unwrap();
    let wrong = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert_eq!(wrong.offsets.1, missing.offsets.1);
    std::fs::write(&marker, proof).unwrap();
    let restored = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert_expiry_offer(&restored, proven.commit_op, 1, None, proof);
    missing
}

async fn install_on_empty_learner(
    source: &IggyPartition<Rc<IggyMessageBus>>,
    dates: StorageDates,
    placement: &GroupPlacement,
    legacy: &PartitionStateTransferOffer,
) {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let mut empty = Box::new(
        Box::pin(fresh_copy(
            &config,
            dates,
            placement,
            1,
            local_expiry_runtime(),
        ))
        .await,
    );
    let marker = expiry_marker(&config);
    assert_eq!(empty.offset_frontier(), 0);
    assert_eq!(empty.log.active_segment().size.as_bytes_u64(), 0);
    assert!(!marker.exists());
    adopt_source_view(&empty, source);
    Box::pin(install_learner_offer(&config, &mut empty, legacy)).await;
    assert_eq!(empty.durable_applied_op(), Some(legacy.commit_op));
    assert_ordinary_empty_tail(&empty, 1);
    assert!(!marker.exists());
}

fn local_expiry_runtime() -> TopicRuntimeOptions {
    TopicRuntimeOptions {
        durability: iggy_common::Durability::Replicated,
        segment_size: Some(IggyByteSize::from(1024_u64)),
        preallocate_segments: Some(false),
        tiered_storage: false,
        ..Default::default()
    }
}

async fn stage_active_copy(
    source: &mut IggyPartition<Rc<IggyMessageBus>>,
    source_config: &ServerConfig,
    target: &mut IggyPartition<Rc<IggyMessageBus>>,
    target_config: &ServerConfig,
    client: u128,
    offset: u64,
) {
    assert!(source.persist_superblock_if_needed().await);
    let op = source.consensus().commit_min() + 1;
    Box::pin(append_one_at(source, source_config, op, client, offset)).await;
    let active = Box::pin(source.state_transfer_offer(&solo_partitions_config(source_config)))
        .await
        .unwrap();
    assert!(
        matches!(source.log.segments().as_slice(), [segment] if !segment.sealed && segment.start_offset == offset)
    );
    assert_eq!(active.commit_op, op);
    assert!(active.chain.is_none());
    assert_eq!(active.segments.len(), 1);
    let target_log = solo_partitions_config(target_config).get_messages_path(1, 1, 0, offset);
    adopt_source_view(target, source);
    Box::pin(install_learner_offer(target_config, target, &active)).await;
    assert!(!target.transfer_reads_store());
    assert_eq!(target.log.segments().len(), 1);
    assert!(!target.log.active_segment().sealed);
    assert!(target.log.active_segment().size.as_bytes_u64() > 0);
    assert_eq!(target.mint_frontier(), offset + 1);
    assert_eq!(
        std::fs::read(target_log).unwrap(),
        std::fs::read(&active.segments[0].log_path).unwrap()
    );
}

async fn offer_after_local_expiry(
    config: &ServerConfig,
    runtime: TopicRuntimeOptions,
    op: u64,
    reserved: u64,
) -> (
    Box<IggyPartition<Rc<IggyMessageBus>>>,
    Rc<PartitionStateTransferOffer>,
) {
    let paths = solo_partitions_config(config);
    let directory = config.get_partition_path(1, 1, 0);
    let marker = expiry_marker(config);
    let dates = StorageDates::read(&config.get_system_path()).await.unwrap();
    let placement = ReplicaSet::all(1).into();
    let reopen = || reopen_copy(config, dates, &placement, 0, runtime);
    let mut source = Box::new(Box::pin(reopen()).await);
    let sealed = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert_eq!(sealed.commit_op, op);
    assert_eq!(sealed.segments.len(), 1);
    assert_eq!(source.handover_append_reservation(), Some(reserved));
    assert!(!marker.exists());
    let proof = Box::pin(expire_last_segment(&mut source, config, 0)).await;
    assert!(!Path::new(&sealed.segments[0].log_path).exists());
    let offer = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert_expiry_offer(&offer, op, 1, Some(reserved), &proof);
    drop(source);

    let mut source = Box::new(Box::pin(reopen()).await);
    let offer = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert_expiry_offer(&offer, op, 1, Some(reserved), &proof);
    // The surviving anchor proves the lease gap, but cannot authorize expiry.
    assert!(
        partitions::segment_anchor::read_anchor(&directory, reserved)
            .await
            .unwrap()
            .is_some_and(|anchor| anchor.covers(reserved, 0, 0))
    );
    assert_eq!(
        std::fs::metadata(paths.get_messages_path(1, 1, 0, reserved))
            .unwrap()
            .len(),
        0
    );
    let saved = marker.with_extension("saved");
    std::fs::rename(&marker, &saved).unwrap();
    let missing = Box::pin(source.state_transfer_offer(&paths)).await;
    assert!(
        matches!(missing, Err(PartitionTransferUnavailable::UnprovenAppendReservation { offset }) if offset == reserved),
        "{missing:?}"
    );
    std::fs::rename(saved, marker).unwrap();
    let restored = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert_expiry_offer(&restored, op, 1, Some(reserved), &proof);
    (source, restored)
}

async fn expire_last_segment(
    source: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    through: u64,
) -> Vec<u8> {
    let paths = solo_partitions_config(config);
    let expires_at = IggyTimestamp::from(source.log.segments()[0].max_timestamp + 1);
    // Retention requests a WAL checkpoint if the old segment still owns its cursor.
    compio::time::timeout(Duration::from_secs(5), async {
        loop {
            let removed =
                Box::pin(source.clean_expired_segments(expires_at, IggyExpiry::from(1), None))
                    .await;
            if removed.segments != 0 {
                assert_eq!((removed.segments, removed.messages), (1, 1));
                break;
            }
            assert!(source.fatal().is_none(), "{:?}", source.fatal());
            let _started = Box::pin(source.checkpoint_persistence(&paths)).await;
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("retention deletes the sealed segment after its checkpoint");
    let proof = std::fs::read(expiry_marker(config)).unwrap();
    let end = match &proof[..8] {
        b"IGGYEXPR" => 24,
        b"IGGYEXRG" => 32,
        _ => panic!("unexpected expiry record"),
    };
    assert_eq!(proof.len(), end + 16);
    assert_eq!(&proof[8..16], &source.consensus().group().to_le_bytes());
    assert_eq!(&proof[16..24], &source.created_revision().to_le_bytes());
    assert_eq!(&proof[end..end + 8], &through.to_le_bytes());
    assert_eq!(
        &proof[end + 8..],
        &state_artifact_checksum(&proof[..end + 8]).to_le_bytes()
    );
    proof
}

fn assert_expiry_offer(
    offer: &PartitionStateTransferOffer,
    op: u64,
    frontier: u64,
    reserved: Option<u64>,
    proof: &[u8],
) {
    assert_eq!(offer.commit_op, op);
    assert!(offer.segments.is_empty());
    assert!(offer.chain.is_none());
    let version = if proof.starts_with(b"IGGYEXPR") {
        16
    } else {
        17
    };
    let (layout, record) = offer
        .offsets
        .1
        .strip_prefix(&[b'I', b'C', b'O', b'1', version][..])
        .unwrap()
        .split_first()
        .unwrap();
    let body = record.strip_prefix(proof).unwrap();
    assert_eq!(&body[..8], &frontier.to_le_bytes());
    if let Some(reserved) = reserved {
        assert_eq!(*layout, 13);
        assert_eq!(&body[8..16], &reserved.to_le_bytes());
    } else {
        assert!(matches!(*layout, 9 | 11 | 12));
    }
}

const EXPIRY_PROOF_START: usize = b"ICO1".len() + 2;
const EXPIRY_PROOF_END: usize = EXPIRY_PROOF_START + 40;

fn without_expiry(offer: &PartitionStateTransferOffer) -> Vec<u8> {
    let offsets = offer.offsets.1.as_slice();
    let mut legacy = b"ICO1".to_vec();
    legacy.push(offsets[EXPIRY_PROOF_START - 1]);
    legacy.extend_from_slice(&offsets[EXPIRY_PROOF_END..]);
    replace_trailer(&mut legacy);
    legacy
}

async fn assert_invalid_expiry_refused(
    target: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    offer: &PartitionStateTransferOffer,
) {
    // Both checksums stay valid so the receiver has to check the evidence.
    for (field, case) in [
        (8, "foreign group"),
        (16, "foreign incarnation"),
        (24, "wrong frontier"),
    ] {
        let mut offsets = offer.offsets.1.as_slice().to_vec();
        let proof = &mut offsets[EXPIRY_PROOF_START..EXPIRY_PROOF_END];
        proof[field] ^= 1;
        replace_trailer(proof);
        replace_trailer(&mut offsets);
        Box::pin(assert_empty_offer_refused(
            target,
            config,
            offer.commit_op,
            &offsets,
            case,
        ))
        .await;
    }
}

async fn assert_empty_offer_refused(
    target: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    op: u64,
    offsets: &[u8],
    case: &str,
) {
    let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
    let before = disk_snapshot(&directory);
    let result = Box::pin(target.install_state_transfer(
        &solo_partitions_config(config),
        op,
        Vec::new(),
        offsets,
    ))
    .await;
    assert!(
        matches!(
            result,
            Err(PartitionInstallError::Offsets(
                ConsumerOffsetsWireError::InvalidAppendReservation
            ))
        ),
        "{case}: {result:?}"
    );
    assert_eq!(disk_snapshot(&directory), before, "{case}");
    assert_eq!(target.mint_frontier(), 1);
}

fn replace_trailer(bytes: &mut [u8]) {
    let (body, trailer) = bytes.split_at_mut(bytes.len() - size_of::<u64>());
    trailer.copy_from_slice(&state_artifact_checksum(body).to_le_bytes());
}

fn write_retained_front(dir: &str, namespace: IggyNamespace, incarnation: u64, first_offset: u64) {
    let mut bytes = Vec::with_capacity(40);
    bytes.extend_from_slice(b"IGGYFRNT");
    bytes.extend_from_slice(&namespace.inner().to_le_bytes());
    bytes.extend_from_slice(&incarnation.to_le_bytes());
    bytes.extend_from_slice(&first_offset.to_le_bytes());
    bytes.extend_from_slice(&state_artifact_checksum(&bytes).to_le_bytes());
    std::fs::write(Path::new(dir).join("retained.front"), bytes).unwrap();
}

#[compio::test]
async fn offering_a_reserved_singleton_requires_the_predecessor_anchor_on_disk() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    Box::pin(prepare_reserved_history(&config, false)).await;
    let mut source = Box::pin(load_trimmed_empty_partition(&config))
        .await
        .unwrap();
    let paths = solo_partitions_config(&config);
    let offer = Box::pin(source.state_transfer_offer(&paths)).await.unwrap();
    assert_eq!(offer.offsets.1[4], 14);
    let directory = config.get_partition_path(1, 1, 0);
    std::fs::remove_file(partitions::segment_anchor::anchor_path(
        &directory,
        RESERVED_START,
    ))
    .unwrap();
    assert!(matches!(
        Box::pin(source.state_transfer_offer(&paths)).await,
        Err(
            partitions::state_transfer::PartitionTransferUnavailable::UnprovenAppendReservation {
                offset: RESERVED_START,
            }
        )
    ));
}

#[compio::test]
async fn offering_a_new_singleton_requires_more_than_an_unused_lease() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let mut source = Box::pin(fresh_source(&config, trimmed_empty_runtime(&config))).await;
    assert_eq!(source.consensus().commit_min(), 0);
    assert!(recorded_reservation(&config.get_partition_path(1, 1, 0)).await > 0);
    assert_eq!(source.handover_append_witness(), None);
    assert!(source.persist_superblock_if_needed().await);
    assert!(source.serves_state_transfer());
    assert!(matches!(
        Box::pin(source.state_transfer_offer(&solo_partitions_config(&config))).await,
        Err(partitions::state_transfer::PartitionTransferUnavailable::NothingCommitted)
    ));
}

#[compio::test]
async fn moving_a_reserved_singleton_with_sealed_history_preserves_the_first_append() {
    Box::pin(move_and_append_at_reservation(true)).await;
}

#[compio::test]
async fn moving_a_reserved_singleton_at_genesis_preserves_the_first_append() {
    Box::pin(move_and_append_at_reservation(false)).await;
}

#[compio::test]
async fn loading_after_reanchor_trim_can_sweep_the_old_empty_wal_segment() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let paths = solo_partitions_config(&config);
    let dir = config.get_partition_path(1, 1, 0);
    let checkpoint = prepare_trimmed_empty_partition(&config, true).await;
    assert_eq!(checkpoint.start_offset, OLD_EMPTY_START);
    let namespace = IggyNamespace::new(1, 1, 0);
    let wal = Path::new(&dir).join("prepares-0");
    // A roll publishes the empty cursor; reopening restores its public name.
    drop(
        journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap(),
    );
    let old_empty = paths.get_messages_path(1, 1, 0, OLD_EMPTY_START);
    assert_eq!(std::fs::metadata(&old_empty).unwrap().len(), 0);

    // The trim is durable; the WAL still owns the old empty file.
    let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
    segment_chain::append_record(
        &segment_chain::chain_path(&dir),
        chain.valid_len,
        &ChainRecord::TrimPoint(RESERVED_START - 1),
    )
    .await
    .unwrap();
    assert_empty_partition_reopens_at_reservation(&config).await;
}

#[compio::test]
async fn given_a_blocked_private_wal_segment_when_inspecting_a_reanchor_should_refuse_it() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let checkpoint = prepare_trimmed_empty_partition(&config, true).await;
    let directory = config.get_partition_path(1, 1, 0);
    let namespace = IggyNamespace::new(1, 1, 0);
    let wal = journal::PartitionPrepareJournal::open(
        &Path::new(&directory).join("prepares-0"),
        namespace.inner(),
        0,
    )
    .await
    .unwrap();
    let private = wal.reanchor_segment_path(RESERVED_START).unwrap();
    drop(wal);
    std::fs::create_dir(&private).unwrap();

    assert!(matches!(
        inspect_trimmed_empty_partition(&config).await,
        Err(RefusalReason::Segments(SegmentInspectionError::ReanchorPath { path, source }))
            if path == private && source.kind() == std::io::ErrorKind::IsADirectory
    ));
    assert!(matches!(
        load_trimmed_empty_partition(&config).await,
        Err(ServerError::Iggy(error)) if *error == IggyError::CannotSyncFile
    ));
    assert_eq!(published_checkpoint(&directory), Some(checkpoint));
    std::fs::remove_dir(&private).unwrap();
    assert_empty_partition_reopens_at_reservation(&config).await;
}

#[compio::test]
async fn loading_after_a_partial_reanchor_recovers_without_a_second_trim() {
    // Block unlinking the old anchor or creating the new index. The latter
    // leaves the new .log on disk without a WAL publication that owns it.
    for advance_to_plant in [false, true] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let paths = solo_partitions_config(&config);
        let dir = config.get_partition_path(1, 1, 0);
        let checkpoint = prepare_trimmed_empty_partition(&config, true).await;
        assert_eq!(checkpoint.start_offset, OLD_EMPTY_START);
        let planted = paths.get_messages_path(1, 1, 0, RESERVED_START);
        let blocker = if advance_to_plant {
            paths.get_index_path(1, 1, 0, RESERVED_START)
        } else {
            partitions::segment_anchor::anchor_path(&dir, OLD_EMPTY_START)
        };
        std::fs::create_dir(&blocker).unwrap();
        let refused = inspect_trimmed_empty_partition(&config).await.unwrap_err();
        assert!(matches!(
            refused,
            RefusalReason::Segments(SegmentInspectionError::ReanchorPath { path, source })
                if path == Path::new(&blocker) && source.kind() == std::io::ErrorKind::IsADirectory
        ));
        let err = load_trimmed_empty_partition(&config).await.unwrap_err();
        let expected = if advance_to_plant {
            IggyError::CannotCreateSegmentLogFile(planted.clone())
        } else {
            IggyError::CannotDeleteFile
        };
        assert!(matches!(err, ServerError::Iggy(error) if *error == expected));
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, OLD_EMPTY_START)).exists());
        if advance_to_plant {
            assert_eq!(std::fs::metadata(&planted).unwrap().len(), 0);
        } else {
            assert!(!Path::new(&planted).exists());
        }
        assert_eq!(published_checkpoint(&dir), Some(checkpoint));
        let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
        assert_eq!(chain.trim_point(), Some(RESERVED_START - 1));

        std::fs::remove_dir(&blocker).unwrap();
        let repairs = inspect_trimmed_empty_partition(&config).await.unwrap();
        assert!(repairs.contains(&SegmentRepair::ReanchorEmpty {
            from: OLD_EMPTY_START,
            to: RESERVED_START,
        }));
        assert_empty_partition_reopens_at_reservation(&config).await;
    }
}

#[compio::test]
async fn loading_with_a_read_only_trim_preserves_the_old_empty_segment() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let dir = config.get_partition_path(1, 1, 0);
    let checkpoint = prepare_trimmed_empty_partition(&config, true).await;
    let paths = solo_partitions_config(&config);
    std::fs::remove_file(paths.get_messages_path(1, 1, 0, 0)).unwrap();
    let chain_path = segment_chain::chain_path(&dir);
    let permissions = std::fs::metadata(&chain_path).unwrap().permissions();
    std::fs::set_permissions(&chain_path, Permissions::from_mode(0o400)).unwrap();
    // Root opens the file anyway, so this test cannot exercise a failed append.
    let blocked = std::fs::OpenOptions::new()
        .write(true)
        .open(&chain_path)
        .is_err();
    let result = load_trimmed_empty_partition(&config).await;
    std::fs::set_permissions(&chain_path, permissions).unwrap();
    if !blocked {
        return;
    }
    assert!(matches!(
        result,
        Err(ServerError::PartitionRecovery(
            PartitionRecoveryError::Iggy(IggyError::CannotSyncFile)
        ))
    ));
    let old_empty = paths.get_messages_path(1, 1, 0, OLD_EMPTY_START);
    assert_eq!(std::fs::metadata(old_empty).unwrap().len(), 0);
    assert!(!Path::new(&paths.get_messages_path(1, 1, 0, RESERVED_START)).exists());
    assert_eq!(published_checkpoint(&dir), Some(checkpoint));
    let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
    assert_eq!(chain.records, [ChainRecord::TrimPoint(0)]);
    assert_empty_partition_reopens_at_reservation(&config).await;
}

#[compio::test]
async fn loading_with_a_visible_trim_requires_sync_before_publishing_the_reanchor() {
    let root = tempfile::tempdir().unwrap();
    let config = solo_config(&root);
    let dir = config.get_partition_path(1, 1, 0);
    let checkpoint = prepare_trimmed_empty_partition(&config, false).await;
    let paths = solo_partitions_config(&config);
    // Use the full, unrolled checkpoint and remove its public log. The WAL
    // does not restore it, so startup has no trimmed file to sweep and cannot
    // accidentally supply the sync that re-anchor is responsible for.
    std::fs::remove_file(paths.get_messages_path(1, 1, 0, 0)).unwrap();
    let path = segment_chain::chain_path(&dir);
    let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
    let file = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
    // A process crash can leave a readable complete record without a sync.
    file.write_all_at(
        &ChainRecord::TrimPoint(RESERVED_START - 1).encode(),
        chain.valid_len,
    )
    .unwrap();
    let permissions = file.metadata().unwrap().permissions();
    drop(file);
    std::fs::set_permissions(&path, Permissions::from_mode(0o400)).unwrap();
    let blocked = std::fs::OpenOptions::new().write(true).open(&path).is_err();
    let result = load_trimmed_empty_partition(&config).await;
    std::fs::set_permissions(&path, permissions).unwrap();
    if !blocked {
        return;
    }
    assert!(
        matches!(
            result,
            Err(ServerError::PartitionRecovery(
                PartitionRecoveryError::Iggy(IggyError::CannotSyncFile)
            ))
        ),
        "the old WAL cursor must not move without the trim sync"
    );
    assert_eq!(published_checkpoint(&dir), Some(checkpoint));
    let old = paths.get_messages_path(1, 1, 0, OLD_EMPTY_START);
    assert!(!Path::new(&old).exists());
    let planted = paths.get_messages_path(1, 1, 0, RESERVED_START);
    assert!(!Path::new(&planted).exists());
    assert_empty_partition_reopens_at_reservation(&config).await;
}

#[compio::test]
async fn loading_with_live_chain_evidence_refuses_to_move_the_empty_front() {
    // Neither an unconfirmed seal beyond the WAL cursor nor a recorded floor
    // advance can be retired just because the recovered local front is empty.
    for live in [
        ChainRecord::Sealed(SegmentRecord {
            start_offset: 2,
            end_offset: 2,
            start_timestamp: 0,
            end_timestamp: 0,
            max_timestamp: 0,
            size: 42,
            incarnation: 0,
            hash: [7; 32],
            crc32c: 0,
            source: HashSource::Disk,
            starts_after_gap: false,
        }),
        ChainRecord::Advanced(AdvanceTieredFloor {
            start: 1,
            up_to: 2,
            hash: [7; 32],
        }),
    ] {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let dir = config.get_partition_path(1, 1, 0);
        let paths = solo_partitions_config(&config);
        let checkpoint = prepare_trimmed_empty_partition(&config, true).await;
        let path = segment_chain::chain_path(&dir);
        let chain = segment_chain::read_chain(&dir).await.unwrap().unwrap();
        segment_chain::append_record(&path, chain.valid_len, &live)
            .await
            .unwrap();
        let before = std::fs::read(&path).unwrap();

        let namespace = IggyNamespace::new(1, 1, 0);
        let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
        let inspection = crate::boot::inspect_fixture_wal(
            &trimmed_empty_load(&config, &metadata).await,
            1,
            false,
        )
        .await;
        assert!(
            matches!(
                inspection,
                Err(RefusalReason::Segments(SegmentInspectionError::Recovery(
                    PartitionRecoveryError::Refused {
                        reason: PartitionRecoveryRefusal::EmptyReanchorConflict {
                            old_start: OLD_EMPTY_START,
                            new_start: RESERVED_START,
                            ..
                        },
                        ..
                    }
                )))
            ),
            "preflight must refuse the same re-anchor as startup for {live:?}: {inspection:?}"
        );
        assert_eq!(published_checkpoint(&dir), Some(checkpoint));
        assert_eq!(std::fs::read(&path).unwrap(), before);

        let result = load_trimmed_empty_partition(&config).await;
        assert!(
            matches!(
                result,
                Err(ServerError::PartitionRecovery(
                    PartitionRecoveryError::Refused {
                        reason: PartitionRecoveryRefusal::EmptyReanchorConflict {
                            old_start: OLD_EMPTY_START,
                            new_start: RESERVED_START,
                            ..
                        },
                        ..
                    }
                ))
            ),
            "reanchor must refuse {live:?}"
        );
        let partitions = solo_partitions(&config);
        let (loaded, _) = Box::pin(load_partition_or_fence(
            trimmed_empty_load(&config, &metadata).await,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        ))
        .await
        .expect("one conflicting partition must not fail boot");
        assert!(loaded.is_none());
        assert_eq!(published_checkpoint(&dir), Some(checkpoint));
        assert_eq!(std::fs::read(&path).unwrap(), before);
        let old = paths.get_messages_path(1, 1, 0, OLD_EMPTY_START);
        assert_eq!(std::fs::metadata(old).unwrap().len(), 0);
        assert!(!Path::new(&paths.get_messages_path(1, 1, 0, RESERVED_START)).exists());
    }
}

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
    write_retained_front(&config.get_partition_path(1, 1, 0), namespace, 0, 1);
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
            release_floor: None,
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            peer_prefix: None,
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
    write_retained_front(&config.get_partition_path(1, 1, 0), namespace, 0, 2);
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
            release_floor: None,
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            peer_prefix: None,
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
            release_floor: None,
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            peer_prefix: None,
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
    write_retained_front(&config.get_partition_path(1, 1, 0), namespace, 0, 1);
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
            release_floor: None,
            partition_metadata: &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            peer_prefix: None,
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
async fn given_replicated_singleton_learner_with_adopted_view_when_reopened_should_load() {
    let source_root = tempfile::tempdir().unwrap();
    let learner_root = tempfile::tempdir().unwrap();
    let source_config = solo_config(&source_root);
    let learner_config = solo_config(&learner_root);
    let runtime = TopicRuntimeOptions {
        durability: iggy_common::Durability::Replicated,
        consumer_offset_durability: iggy_common::Durability::Replicated,
        ..TopicRuntimeOptions::default()
    };
    let source_dates = StorageDates::read(&source_config.get_system_path())
        .await
        .unwrap();
    let (learner_dates, placement) = singleton_move_to(&ReplicaSet::all(1).into(), 1);

    let source = Box::pin(fresh_copy(
        &source_config,
        source_dates,
        &GroupPlacement::from(ReplicaSet::all(1)),
        0,
        runtime,
    ))
    .await;
    source.consensus().sequencer().set_sequence(1);
    source.consensus().advance_commit_max(1);

    let learner = Box::pin(fresh_copy(
        &learner_config,
        learner_dates,
        &placement,
        1,
        runtime,
    ))
    .await;
    adopt_source_view(&learner, &source);
    assert!(learner.persist_superblock_if_needed().await);
    drop(learner);

    let reopened = Box::pin(reopen_copy(
        &learner_config,
        learner_dates,
        &placement,
        1,
        runtime,
    ))
    .await;
    assert!(reopened.consensus().is_learner());
    assert!(reopened.requires_state_transfer());
}
