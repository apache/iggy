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
    reason = "test code discards the results that it does not assert on"
)]

use super::*;
use crate::partition_placement_tests::{PlacementShard, insert, owner_with_repair_memory};

use consensus::{
    Learner, LearnerSet, PartitionsHandle, REPLICATION_BATCH_BYTES_MAX, ReplicationSend,
    configuration_installs,
};

use iggy_binary_protocol::{ConsensusHeader, Operation, PrepareProgressHeader};
use iggy_common::StorageIncarnation;

use crate::shards_table::PapayaShardsTable;
use journal::prepare_journal::PrepareJournal;
use journal::superblock::PingPongSuperblock;
use message_bus::{
    BusMessage, ConnectionLostFn, IggyMessageBus, JoinHandle, MessageBus, ReplicaForwardFn,
    ReplicaLinkId, SendError,
};
use metadata::MuxStateMachine;
use metadata::impls::metadata::IggySnapshot;
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use partitions::{PartitionPathLayout, PartitionsConfig};
use server_common::iobuf::Owned;
use server_common::sharding::METADATA_GROUP;
use std::cell::Cell;
use std::collections::BTreeSet;
use std::sync::Arc;

type SentFrames = Rc<RefCell<Vec<(u8, Frozen<MESSAGE_ALIGN>)>>>;

fn recording_shard() -> (PlacementShard, SentFrames) {
    const REPAIR_MEMORY_BYTES_MAX: usize = 64 * 1024;
    let (shard, _) = owner_with_repair_memory(
        0,
        Some(Arc::new(partitions::RepairMemoryBudget::new(
            REPAIR_MEMORY_BYTES_MAX,
        ))),
    );
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    shard
        .bus
        .set_replica_forward_fn(Box::new(move |replica, _, frame| {
            captured.borrow_mut().push((replica, frame));
            Ok(())
        }));
    for replica in 1..3 {
        crate::test_support::connect_replica_on(&shard.bus, replica, 1);
    }
    (shard, sent)
}

fn prepare(group: u64, op: u64) -> Message<PrepareHeader> {
    Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
        |_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.operation = Operation::StoreConsumerOffset;
            header.cluster = 1;
            header.group = group;
            header.op = op;
            header.timestamp = op;
            header.size = u32::try_from(size_of::<PrepareHeader>()).unwrap();
            header.checksum = header.identity_checksum();
        },
    )
}

pub fn ready_reply(
    consensus: &VsrConsensus<Rc<IggyMessageBus>>,
    replica: u8,
    nonce: u64,
    observed_op: u64,
    received_op: u64,
) -> Message<PrepareProgressHeader> {
    Message::<PrepareProgressHeader>::new(size_of::<PrepareProgressHeader>()).transmute_header(
        |_, header: &mut PrepareProgressHeader| {
            header.command = Command::PrepareProgress;
            header.cluster = consensus.cluster();
            header.group = consensus.group();
            header.view = consensus.view();
            header.partition_incarnation = consensus.partition_incarnation();
            header.replica = replica;
            header.kind = PrepareProgressHeader::REPLY;
            header.ready = 1;
            header.nonce = nonce;
            header.observed_op = observed_op;
            header.held_op = received_op;
            header.received_op = received_op;
            header.size = u32::try_from(size_of::<PrepareProgressHeader>()).unwrap();
            header.seal();
        },
    )
}

#[compio::test]
async fn given_a_learner_confirmation_when_binding_its_sender_should_only_credit_the_registered_learner()
 {
    const LEARNER: u8 = 3;
    const STRANGER: u8 = 4;
    let (shard, _) = recording_shard();
    crate::test_support::connect_replica_on(&shard.bus, LEARNER, 1);
    crate::test_support::connect_replica_on(&shard.bus, STRANGER, 1);
    let namespace = insert(&shard, 0, 1, 0);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    let consensus = partition.consensus();
    let learners = LearnerSet::new(
        &consensus.members(),
        &[Learner {
            node: LEARNER,
            incarnation: StorageIncarnation::from(1),
        }],
    )
    .unwrap();
    consensus.register_learners(learners.clone()).unwrap();
    let origin = |link_node| FrameOrigin {
        link_node,
        queued_at: configuration_installs(),
        link: shard
            .bus
            .replica_link_epoch(link_node)
            .map(|epoch| ReplicaLinkId {
                replica: link_node,
                link: 0,
                epoch,
            }),
    };
    let progress = |replica, applied| {
        MessageBag::PrepareProgress(ready_reply(consensus, replica, 0, 0, applied))
    };
    for (node, replica, applied) in [
        (STRANGER, u8::MAX, 0),
        (LEARNER, 1, 0),
        (LEARNER, u8::MAX, 1),
    ] {
        shard
            .on_replica_frame(progress(replica, applied), origin(node))
            .await;
        assert!(!partition.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX));
        assert!(!partition.learner_staged(STRANGER, 0, partitions::handover::TARGET_READY_LAG_MAX));
    }

    for (view, incarnation, ready) in [(1, 1, 1), (0, 0, 1), (0, 1, 0)] {
        let frame = ready_reply(consensus, u8::MAX, 0, 0, 0).transmute_header(
            |original, header: &mut PrepareProgressHeader| {
                *header = original;
                header.view = view;
                header.partition_incarnation = incarnation;
                header.ready = ready;
                header.seal();
            },
        );
        shard
            .on_replica_frame(MessageBag::PrepareProgress(frame), origin(LEARNER))
            .await;
        assert!(
            !partition.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX),
            "view {view}, incarnation {incarnation}, ready {ready}"
        );
    }

    let backup = insert(&shard, 1, 1, 1);
    let backup = shard.plane.partitions().get_by_ns(&backup).unwrap();
    backup.consensus().register_learners(learners).unwrap();
    let reply = ready_reply(backup.consensus(), u8::MAX, 0, 0, 0);
    shard
        .on_replica_frame(MessageBag::PrepareProgress(reply), origin(LEARNER))
        .await;
    assert!(
        !backup.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX),
        "only a primary credits progress"
    );

    shard
        .on_replica_frame(progress(u8::MAX, 0), origin(LEARNER))
        .await;
    assert!(partition.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX));

    let unready = ready_reply(consensus, u8::MAX, 0, 0, 0).transmute_header(
        |original, header: &mut PrepareProgressHeader| {
            *header = original;
            header.ready = 0;
            header.seal();
        },
    );
    shard
        .on_replica_frame(MessageBag::PrepareProgress(unready), origin(LEARNER))
        .await;
    assert!(
        !partition.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX),
        "an unready reply must clear previously staged progress"
    );
}

#[compio::test]
async fn given_a_waiting_transfer_when_the_front_group_leaves_should_admit_the_next_group_immediately()
 {
    let (shard, _) = recording_shard();
    let busy = insert(&shard, 0, 0, 0).inner();
    let front = insert(&shard, 1, 0, 0).inner();
    let next = insert(&shard, 2, 0, 0).inner();
    shard.served_segment_cache_bytes_max.set(0);
    shard.partition_offer_builds.borrow_mut().insert(busy, 0);
    assert!(!shard.admit_partition_transfer(front));
    assert!(!shard.admit_partition_transfer(next));

    shard.drop_transfers_for(busy);
    assert!(
        !shard.admit_partition_transfer(next),
        "the front group has priority"
    );
    shard.drop_transfers_for(front);
    assert!(shard.admit_partition_transfer(next));
}

#[compio::test]
async fn given_a_full_transfer_admission_when_another_group_requests_should_not_pin_its_repair_tail()
 {
    const NONCE: u128 = 1;
    let (shard, _) = recording_shard();
    let namespace = insert(&shard, 0, 0, 0);
    let busy = insert(&shard, 1, 0, 0);
    shard.served_segment_cache_bytes_max.set(0);
    shard
        .partition_offer_builds
        .borrow_mut()
        .insert(busy.inner(), 0);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    assert!(partition.serves_state_transfer());
    assert!(!partition.touch_transfer_tail(TransferPeer::Member(1), NONCE, 0));
    let request =
        Message::<RequestStateTransferHeader>::new(size_of::<RequestStateTransferHeader>())
            .transmute_header(|_, header: &mut RequestStateTransferHeader| {
                header.command = Command::RequestStateTransfer;
                header.cluster = 1;
                header.replica = 1;
                header.group = namespace.inner();
                header.partition_incarnation = partition.consensus().partition_incarnation();
                header.nonce = NONCE;
                header.size = u32::try_from(size_of::<RequestStateTransferHeader>()).unwrap();
                header.seal();
            });

    shard
        .serve_partition_transfer_request(*request.header(), TransferPeer::Member(1), None)
        .await;

    assert!(
        !partition.touch_transfer_tail(TransferPeer::Member(1), NONCE, 0),
        "a refused transfer must not retain a live repair-tail lease"
    );
    assert_eq!(
        shard.partition_transfer_waiters.borrow().as_slice(),
        &[(namespace.inner(), 0)]
    );
}

#[compio::test]
async fn given_a_delayed_progress_probe_when_prepares_retransmit_should_share_credit_and_resume_after_its_reply()
 {
    let (shard, sent) = recording_shard();
    let namespace = insert(&shard, 0, 0, 0);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    let entry = prepare(namespace.inner(), 1);
    let header = *entry.header();
    partition
        .log
        .journal()
        .inner
        .append(entry.into_frozen())
        .await
        .unwrap();
    let consensus = partition.consensus();
    consensus.sequencer().set_sequence(1);
    assert!(consensus.admit_replication(1, 1, REPLICATION_BATCH_BYTES_MAX, ReplicationSend::Live));
    let Some(consensus::ReplicationWork::Probe { nonce, through, .. }) =
        consensus.record_replication_send(1, 1, REPLICATION_BATCH_BYTES_MAX, ReplicationSend::Live)
    else {
        panic!("a full window must send a checkpoint behind its last frame");
    };
    let retry = VsrAction::RetransmitPrepares {
        targets: vec![(header, vec![1, 2])],
    };

    dispatch_partition_journal_actions(consensus, partition, &[retry]).await;

    assert_eq!(
        sent.borrow()
            .iter()
            .map(|(replica, _)| *replica)
            .collect::<Vec<_>>(),
        vec![2]
    );
    assert!(
        !consensus.admit_replication(
            2,
            2,
            REPLICATION_BATCH_BYTES_MAX,
            ReplicationSend::Retransmit
        ),
        "a successful timeout retry must consume the same byte credit as replay"
    );
    let reply = ready_reply(consensus, 1, nonce, through, 1);
    assert!(consensus.handle_prepare_progress(reply.header()).is_some());
    assert_eq!(
        consensus.commit_max(),
        0,
        "progress is not a PrepareOk vote"
    );
    sent.borrow_mut().clear();
    dispatch_partition_journal_actions(
        consensus,
        partition,
        &[VsrAction::RetransmitPrepares {
            targets: vec![(header, vec![1])],
        }],
    )
    .await;
    assert_eq!(
        sent.borrow().len(),
        1,
        "the duplicate must still recover a lost PrepareOk"
    );
    assert_eq!(sent.borrow()[0].0, 1);
}

#[compio::test]
async fn given_a_metadata_progress_probe_when_prepares_retransmit_should_share_the_peer_window() {
    const JOURNAL_SLOTS: usize = 128;
    let (shard, sent) = recording_shard();
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        METADATA_GROUP,
        Rc::clone(&shard.bus),
        consensus::LocalPipeline::new(),
    );
    consensus.init();
    let directory = tempfile::tempdir().unwrap();
    let journal =
        PrepareJournal::open_with_slots(&directory.path().join("journal.wal"), 0, JOURNAL_SLOTS)
            .await
            .unwrap();
    let entry = prepare(METADATA_GROUP, 1);
    let header = *entry.header();
    journal.append(entry).await.unwrap();
    consensus.sequencer().set_sequence(1);
    assert!(consensus.admit_replication(1, 1, REPLICATION_BATCH_BYTES_MAX, ReplicationSend::Live));
    let Some(consensus::ReplicationWork::Probe { nonce, through, .. }) =
        consensus.record_replication_send(1, 1, REPLICATION_BATCH_BYTES_MAX, ReplicationSend::Live)
    else {
        panic!("a full metadata window must send a checkpoint behind its last frame");
    };
    dispatch_vsr_actions(
        &consensus,
        Some(&journal),
        &[VsrAction::RetransmitPrepares {
            targets: vec![(header, vec![1, 2])],
        }],
    )
    .await;
    assert_eq!(
        sent.borrow()
            .iter()
            .map(|(replica, _)| *replica)
            .collect::<Vec<_>>(),
        vec![2]
    );
    assert!(!consensus.admit_replication(
        2,
        2,
        REPLICATION_BATCH_BYTES_MAX,
        ReplicationSend::Retransmit
    ));
    let reply = ready_reply(&consensus, 1, nonce, through, 1);
    assert!(consensus.handle_prepare_progress(reply.header()).is_some());
    sent.borrow_mut().clear();
    dispatch_vsr_actions(
        &consensus,
        Some(&journal),
        &[VsrAction::RetransmitPrepares {
            targets: vec![(header, vec![1])],
        }],
    )
    .await;
    assert_eq!(
        sent.borrow().len(),
        1,
        "metadata retries resume after the correlated reply"
    );
}

#[compio::test]
async fn given_several_groups_and_peers_in_replay_when_ticks_advance_should_bound_each_turn_and_visit_every_pair()
 {
    const GROUPS: usize = 3;
    const OPS: u64 = 3;
    const PULL_ROUND_OPS_MAX: u64 = 1;
    let (shard, sent) = recording_shard();
    shard.repair_chunk_max.set(PULL_ROUND_OPS_MAX);
    let mut expected = BTreeSet::new();
    for id in 0..GROUPS {
        let namespace = insert(&shard, id, 0, 0);
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        for op in 1..=OPS {
            partition
                .log
                .journal()
                .inner
                .append(prepare(namespace.inner(), op).into_frozen())
                .await
                .unwrap();
        }
        let consensus = partition.consensus();
        consensus.sequencer().set_sequence(OPS);
        for replica in 1..3 {
            assert!(consensus.admit_replication(
                replica,
                1,
                size_of::<PrepareHeader>() as u64,
                ReplicationSend::Live
            ));
            consensus.record_replication_failure(replica, 1);
            let Some(consensus::ReplicationWork::Probe { nonce, through, .. }) =
                consensus.replication_work(replica)
            else {
                panic!("a missing prefix must request progress");
            };
            let reply = ready_reply(consensus, replica, nonce, through, 0);
            assert!(consensus.handle_prepare_progress(reply.header()).is_some());
            expected.insert((namespace.inner(), replica));
        }
    }
    let mut observed = BTreeSet::new();
    for tick in 1..=expected.len() {
        let op = OPS + u64::try_from(tick).unwrap();
        for id in 0..GROUPS {
            let namespace = IggyNamespace::new(0, 0, id);
            let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
            partition
                .log
                .journal()
                .inner
                .append(prepare(namespace.inner(), op).into_frozen())
                .await
                .unwrap();
            partition.consensus().sequencer().set_sequence(op);
        }
        sent.borrow_mut().clear();
        assert!(shard.tick_partitions(&mut Vec::new()).await.is_none());
        let frames = sent.borrow();
        let prepares: Vec<_> = frames
            .iter()
            .filter_map(|(replica, frame)| {
                let message =
                    Message::<PrepareHeader>::try_from(Owned::copy_from_slice(frame.as_slice()))
                        .ok()?;
                let header = message.header();
                (header.command == Command::Prepare).then_some((header.group, *replica))
            })
            .collect();
        assert!(
            u64::try_from(prepares.len()).unwrap() > PULL_ROUND_OPS_MAX,
            "live replay must not inherit the pull repair operation-count limit"
        );
        let pairs: BTreeSet<_> = prepares.into_iter().collect();
        assert_eq!(
            pairs.len(),
            1,
            "one shard tick must drive only one bounded replay range"
        );
        assert!(
            observed.insert(*pairs.first().unwrap()),
            "a busy pair must not starve another pair"
        );
    }
    assert_eq!(observed, expected);
}

#[compio::test]
async fn given_a_queued_learner_progress_from_a_closed_link_when_delivered_after_reconnect_should_be_ignored()
 {
    const LEARNER: u8 = 3;
    let (shard, _sent) = recording_shard();
    let namespace = insert(&shard, 0, 1, 0);
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    let consensus = partition.consensus();
    let learners = LearnerSet::new(
        &consensus.members(),
        &[Learner {
            node: LEARNER,
            incarnation: StorageIncarnation::from(1),
        }],
    )
    .unwrap();
    consensus.register_learners(learners).unwrap();

    shard.bus.owner_table().try_claim(
        ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: 0,
        },
        0,
    );
    shard.bus.refresh_replica_bundle(LEARNER);
    let old_epoch = shard
        .bus
        .replica_link_epoch(LEARNER)
        .expect("connected learner");
    let old_origin = FrameOrigin {
        link_node: LEARNER,
        queued_at: configuration_installs(),
        link: Some(ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: old_epoch,
        }),
    };
    let queued_ready = MessageBag::PrepareProgress(ready_reply(consensus, u8::MAX, 0, 0, 0));

    let new_epoch = old_epoch + 1;
    shard.bus.owner_table().release(
        ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: old_epoch,
        },
        0,
    );
    shard.bus.owner_table().try_claim(
        ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: new_epoch,
        },
        0,
    );
    shard.bus.refresh_replica_bundle(LEARNER);
    assert_eq!(shard.bus.replica_link_epoch(LEARNER), Some(new_epoch));

    shard.on_replica_frame(queued_ready, old_origin).await;
    assert!(
        !partition.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX),
        "a queued ready report from a closed link must not credit the replacement link"
    );

    let new_origin = FrameOrigin {
        link_node: LEARNER,
        queued_at: configuration_installs(),
        link: Some(ReplicaLinkId {
            replica: LEARNER,
            link: 0,
            epoch: new_epoch,
        }),
    };
    let fresh_ready = MessageBag::PrepareProgress(ready_reply(consensus, u8::MAX, 0, 0, 0));
    shard.on_replica_frame(fresh_ready, new_origin).await;
    assert!(partition.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX));

    let stale_unready = ready_reply(consensus, u8::MAX, 0, 0, 0).transmute_header(
        |original, header: &mut PrepareProgressHeader| {
            *header = original;
            header.ready = 0;
            header.held_op = 0;
            header.received_op = 0;
            header.seal();
        },
    );
    shard
        .on_replica_frame(MessageBag::PrepareProgress(stale_unready), old_origin)
        .await;
    assert!(
        partition.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX),
        "a queued withdrawal from a closed link must not clear progress on the replacement link"
    );
}

#[derive(Clone)]
struct CountingSendBus {
    inner: Rc<IggyMessageBus>,
    send_calls: Rc<Cell<usize>>,
}

impl MessageBus for CountingSendBus {
    async fn send_to_client(
        &self,
        client_id: u128,
        data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        self.inner.send_to_client(client_id, data).await
    }

    async fn send_to_replica(
        &self,
        replica: u8,
        data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        self.send_calls.set(self.send_calls.get() + 1);
        self.inner.send_to_replica(replica, data).await
    }

    fn set_connection_lost_fn(&self, f: ConnectionLostFn) {
        self.inner.set_connection_lost_fn(f);
    }

    fn set_replica_forward_fn(&self, f: ReplicaForwardFn) {
        self.inner.set_replica_forward_fn(f);
    }

    fn track_background(&self, handle: JoinHandle<()>) {
        self.inner.track_background(handle);
    }

    fn replica_is_up(&self, replica: u8) -> bool {
        self.inner.replica_is_up(replica)
    }

    fn replica_link_epoch(&self, replica: u8) -> Option<u32> {
        self.inner.replica_link_epoch(replica)
    }
}

type CountingShard = IggyShard<
    CountingSendBus,
    PrepareJournal,
    IggySnapshot,
    MuxStateMachine<variadic!(Users, Streams)>,
    PapayaShardsTable,
    PingPongSuperblock,
>;

#[compio::test]
async fn given_an_unready_learner_with_disconnected_primary_when_confirming_history_should_send_immediately_on_reconnect()
 {
    const PRIMARY: u8 = 4;
    const LEARNER: u8 = 3;
    let inner_bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    inner_bus.set_replica_forward_fn(Box::new(move |replica, _, frame| {
        captured.borrow_mut().push((replica, frame));
        Ok(())
    }));
    let send_calls = Rc::new(Cell::new(0));
    let bus = CountingSendBus {
        inner: Rc::clone(&inner_bus),
        send_calls: Rc::clone(&send_calls),
    };
    let segment_size = iggy_common::IggyByteSize::from(1_048_576_u64);
    let config = PartitionsConfig {
        messages_required_to_save: 100,
        size_of_messages_required_to_save: segment_size,
        disk_io: server_common::disk_io::DiskIo::Buffered,
        validate_checksum: true,
        segment_size,
        preallocate_segments: false,
        key_context: Arc::default(),
        path_layout: PartitionPathLayout::default(),
    };
    let shard = CountingShard::without_inbox(
        ShardIdentity::new(0, "counting-send-test".to_string()),
        bus.clone(),
        IggyMetadata::new(
            None,
            None,
            None,
            None,
            MuxStateMachine::<variadic!(Users, Streams)>::default(),
            None,
        ),
        IggyPartitions::new(ShardId::new(0), config),
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 3), bus.clone()),
    );
    let namespace = IggyNamespace::new(0, 0, 9);
    let members = consensus::ReplicaSet::new(&[PRIMARY, 1, 2]).unwrap();
    let learner = Learner {
        node: LEARNER,
        incarnation: StorageIncarnation::from(1),
    };
    let learner_consensus = consensus::VsrConsensus::learner(
        1,
        LEARNER,
        consensus::GroupConfiguration::derived(members),
        LearnerSet::new(&members, &[learner]).unwrap(),
        namespace.inner(),
        bus,
        consensus::LocalPipeline::new(),
        consensus::ConsensusClock::system(),
    )
    .unwrap();
    learner_consensus.init();
    let partitions = shard.plane.partitions();
    let mut learner_partition = partitions::IggyPartition::with_in_memory_storage(
        Arc::new(iggy_common::PartitionStats::default()),
        learner_consensus,
        partitions.config().segment_size,
    );
    learner_partition.set_created_revision(1);
    learner_partition.fence_view_window(1, None);
    assert_eq!(learner_partition.durable_applied_op(), None);
    let _inserted = partitions.insert(namespace, learner_partition);

    assert!(!shard.bus.replica_is_up(PRIMARY));

    sent.borrow_mut().clear();
    let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
    shard.confirm_staged_history(partition).await;
    assert_eq!(
        send_calls.get(),
        0,
        "an unready learner must not build or invoke send_to_replica while its primary is disconnected"
    );
    assert!(sent.borrow().is_empty());

    crate::test_support::connect_replica_on(&inner_bus, PRIMARY, 1);
    assert!(shard.bus.replica_is_up(PRIMARY));

    shard.confirm_staged_history(partition).await;
    assert_eq!(send_calls.get(), 1);
    let frames = sent.borrow();
    assert_eq!(
        frames.len(),
        1,
        "reconnecting the primary must trigger an immediate unready report"
    );
    let reply =
        Message::<PrepareProgressHeader>::try_from(Owned::copy_from_slice(frames[0].1.as_slice()))
            .expect("progress reply");
    assert_eq!(reply.header().kind, PrepareProgressHeader::REPLY);
    assert_eq!(reply.header().replica, u8::MAX);
    assert_eq!(reply.header().ready, 0);
}
