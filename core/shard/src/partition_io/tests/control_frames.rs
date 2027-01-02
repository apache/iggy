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

use super::transfer_rearm::one_transfer_slot_owner;
use super::*;
use crate::metadata_transfer::StateChunkRequest;
use crate::prepare_repair::PreparesRequest;
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use metadata::impls::metadata::StreamsFrontend;

#[compio::test]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the test loops over four commands, so no other variant reaches its matches"
)]
async fn given_a_partition_incarnation_when_foreign_view_frames_arrive_should_preserve_consensus() {
    const INCARNATION: u64 = 7;
    const NEXT_COMMIT: u64 = 14;
    let namespace = IggyNamespace::new(0, 0, 0);
    for command in [
        Command::Commit,
        Command::StartViewChange,
        Command::DoViewChange,
        Command::StartView,
    ] {
        for incoming in [0, INCARNATION - 1, INCARNATION + 1, INCARNATION] {
            let bus = Rc::new(IggyMessageBus::new(0));
            let (owner, _sender) = test_owner(&bus, None);
            let partitions = owner.plane.partitions();
            partitions.remove(&namespace).unwrap();
            let mut partition =
                repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
            partition.set_created_revision(INCARNATION);
            partition.set_repair(None);
            partitions.insert(namespace, partition);
            let message = if command == Command::Commit {
                MessageBag::Commit(
                    encode_commit_batch(
                        1,
                        REPAIR_PRIMARY,
                        &[CommitEntry::new(
                            namespace.inner(),
                            incoming,
                            REPAIR_VIEW,
                            NEXT_COMMIT,
                            0,
                            HeartbeatState::Busy,
                            REPAIR_PRIMARY,
                            0,
                        )],
                    )
                    .unwrap(),
                )
            } else {
                view_control_message(namespace, command, REPAIR_VIEW + 3, REPAIR_PRIMARY)
            };
            let message = match message {
                MessageBag::Commit(message) => MessageBag::Commit(message),
                MessageBag::StartViewChange(message) => MessageBag::StartViewChange(
                    message.transmute_header(|old, header: &mut StartViewChangeHeader| {
                        *header = old;
                        header.partition_incarnation = incoming;
                        header.seal();
                    }),
                ),
                MessageBag::DoViewChange(message) => MessageBag::DoViewChange(
                    message.transmute_header(|old, header: &mut DoViewChangeHeader| {
                        *header = old;
                        header.partition_incarnation = incoming;
                        header.seal();
                    }),
                ),
                MessageBag::StartView(message) => MessageBag::StartView(message.transmute_header(
                    |old, header: &mut StartViewHeader| {
                        *header = old;
                        header.partition_incarnation = incoming;
                        header.seal();
                    },
                )),
                _ => unreachable!(),
            };
            owner.on_message(message).await;
            let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
            let drops = owner.metrics.partition_incarnation_mismatch_value(command);
            if incoming == INCARNATION {
                assert!(
                    consensus.view() > REPAIR_VIEW || consensus.commit_max() == NEXT_COMMIT,
                    "matching {command:?} did not reach consensus"
                );
                assert_eq!(drops, 0, "matching {command:?} counted as a drop");
            } else {
                assert_eq!(drops, 1, "foreign {command:?} not counted once");
                assert_eq!(
                    consensus.view(),
                    REPAIR_VIEW,
                    "foreign {command:?} changed the view"
                );
                assert_eq!(
                    consensus.commit_max(),
                    0,
                    "foreign {command:?} advanced commit_max"
                );
                assert!(consensus.is_normal(), "foreign {command:?} changed status");
            }
        }
    }
}

#[compio::test]
async fn given_control_actions_when_sent_should_stamp_the_consensus_incarnation() {
    const INCARNATION: u64 = 7;
    const PEER: u8 = 1;
    for incarnation in [0, INCARNATION] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = Rc::new(RefCell::new(Vec::new()));
        let captured = Rc::clone(&sent);
        bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
            captured.borrow_mut().push(frame);
            Ok(())
        }));
        crate::test_support::connect_replica_on(&bus, PEER, 1);
        let group = if incarnation == 0 {
            METADATA_GROUP
        } else {
            IggyNamespace::new(0, 0, 0).inner()
        };
        let consensus = VsrConsensus::new(1, 0, 2, group, Rc::clone(&bus), LocalPipeline::new());
        consensus.set_partition_incarnation(incarnation);
        consensus.init();
        let group = consensus.group();
        let view = consensus.view();
        let actions = [
            VsrAction::SendStartViewChange { view, group },
            VsrAction::SendDoViewChange {
                view,
                target: PEER,
                log_view: view,
                op: 0,
                commit: 0,
                group,
                suffix: DvcSuffix::empty(),
                untrusted_log: false,
                log_scanned: true,
            },
            VsrAction::SendRequestStartView { view, group },
            VsrAction::SendStartView {
                view,
                op: 0,
                commit: 0,
                incarnation: 0,
                target: Some(PEER),
                group,
                suffix: Vec::new(),
            },
            VsrAction::SendCommit {
                view,
                commit: 0,
                group,
                timestamp_monotonic: 1,
                heartbeat_state: HeartbeatState::Busy,
                target: None,
            },
        ];
        crate::dispatch_vsr_actions::<_, _, PrepareJournal>(&consensus, None, &actions).await;
        assert_eq!(sent.borrow().len(), actions.len());
        let (owner, _sender) = test_owner(&bus, None);
        owner.send_request_state_transfer(&consensus, PEER, 1).await;
        owner
            .send_request_prepares(
                &consensus,
                PreparesRequest {
                    target: PEER,
                    nonce: 1,
                    from_op: 1,
                    to_op: 1,
                    namespace: group,
                    partition_incarnation: consensus.partition_incarnation(),
                    held_below_hole: None,
                },
            )
            .await;
        owner
            .send_request_state_chunk(StateChunkRequest {
                cluster: consensus.cluster(),
                self_id: consensus.replica(),
                node: consensus.member_node(PEER),
                nonce: 1,
                namespace: group,
                partition_incarnation: consensus.partition_incarnation(),
                configuration_epoch: consensus.configuration_epoch(),
                artifact: 0,
                offset: 0,
                len: 1,
            })
            .await;
        assert_eq!(sent.borrow().len(), actions.len() + 3);
        for frame in sent.borrow().iter() {
            assert_eq!(control_frame_incarnation(frame.as_slice()), incarnation);
        }
    }
}

#[compio::test]
async fn given_a_prepare_ok_from_outside_the_group_when_dispatched_should_drop_it() {
    const OUTSIDER: u8 = 4;
    let bus = Rc::new(IggyMessageBus::new(0));
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        2,
        namespace.inner(),
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.init();
    crate::test_support::grant_quorum_lease(&consensus, PlaneKind::Partitions);
    partitions.insert(
        namespace,
        IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(SEGMENT_BYTES),
        ),
    );
    partitions
        .on_request_with_reply(send_request(namespace, 1), None)
        .await;
    let prepare = partitions
        .get_by_ns(&namespace)
        .unwrap()
        .consensus()
        .pipeline_head_header()
        .expect("the write is pipelined");
    let ack = Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>()).transmute_header(
        |_, ack: &mut PrepareOkHeader| {
            ack.command = Command::PrepareOk;
            ack.cluster = 1;
            ack.replica = OUTSIDER;
            ack.view = prepare.view;
            ack.op = prepare.op;
            ack.prepare_checksum = prepare.checksum;
            ack.operation = prepare.operation;
            ack.group = prepare.group;
            ack.size = u32::try_from(size_of::<PrepareOkHeader>()).unwrap();
            ack.seal();
        },
    );
    owner.on_message(MessageBag::PrepareOk(ack)).await;
    assert_eq!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .consensus()
            .pipeline_head_header(),
        Some(prepare),
        "an ack from a replica outside the group must not count"
    );
}

#[compio::test]
async fn given_a_partition_transfer_offer_when_serving_a_chunk_should_stamp_the_hosted_incarnation()
{
    const INCARNATION: u64 = 7;
    const REQUESTER: u8 = 1;
    const NONCE: u128 = 1;
    const CHUNK_LEN: u32 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, REQUESTER, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.partition_consensus.replica_count = 2;
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let partitions = owner.plane.partitions();
    // The requester has to be a member of the group it pulls from.
    partitions.remove(&namespace).unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        2,
        namespace.inner(),
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.init();
    crate::test_support::grant_quorum_lease(&consensus, PlaneKind::Partitions);
    partitions.insert(
        namespace,
        IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(SEGMENT_BYTES),
        ),
    );
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.set_created_revision(INCARNATION);
    attach_segment_files(partition, directory.path(), false).await;
    let request =
        send_request(namespace, 1).transmute_header(|old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.partition_incarnation = INCARNATION;
        });
    let (reply, replied) = consensus::oneshot_channel();
    partitions.on_request_with_reply(request, Some(reply)).await;
    owner
        .process_loopback(&mut crate::router::LoopbackRound::default())
        .await;
    let prepare = partitions
        .get_by_ns(&namespace)
        .unwrap()
        .consensus()
        .pipeline_head_header()
        .expect("the write is pipelined");
    let ack = Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>()).transmute_header(
        |_, ack: &mut PrepareOkHeader| {
            ack.command = Command::PrepareOk;
            ack.cluster = 1;
            ack.replica = REQUESTER;
            ack.view = prepare.view;
            ack.op = prepare.op;
            ack.prepare_checksum = prepare.checksum;
            ack.operation = prepare.operation;
            ack.group = prepare.group;
            ack.size = u32::try_from(size_of::<PrepareOkHeader>()).unwrap();
            ack.seal();
        },
    );
    owner.on_message(MessageBag::PrepareOk(ack)).await;
    owner
        .process_loopback(&mut crate::router::LoopbackRound::default())
        .await;
    assert_eq!(replied.await.unwrap().header().status, 0);
    let request =
        Message::<RequestStateTransferHeader>::new(size_of::<RequestStateTransferHeader>())
            .transmute_header(|_, header: &mut RequestStateTransferHeader| {
                header.command = Command::RequestStateTransfer;
                header.size = u32::try_from(size_of::<RequestStateTransferHeader>()).unwrap();
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = REQUESTER;
                header.partition_incarnation = INCARNATION;
                header.nonce = NONCE;
                header.seal();
            });
    owner
        .on_message(MessageBag::RequestStateTransfer(request))
        .await;
    let artifact = {
        let offers = owner.state_transfer_offers.borrow();
        let crate::ServedOffer::Partition(offer) =
            &offers[&(namespace.inner(), TransferPeer::Member(REQUESTER))].offer
        else {
            panic!("the partition must serve its committed offer");
        };
        u32::try_from(offer.artifact_count() - 1).unwrap()
    };
    sent.borrow_mut().clear();
    let request = Message::<RequestStateChunkHeader>::new(size_of::<RequestStateChunkHeader>())
        .transmute_header(|_, header: &mut RequestStateChunkHeader| {
            header.command = Command::RequestStateChunk;
            header.size = u32::try_from(size_of::<RequestStateChunkHeader>()).unwrap();
            header.cluster = 1;
            header.group = namespace.inner();
            header.replica = REQUESTER;
            header.partition_incarnation = INCARNATION;
            header.nonce = NONCE;
            header.artifact = artifact;
            header.len = CHUNK_LEN;
            header.seal();
        });
    owner
        .on_message(MessageBag::RequestStateChunk(request))
        .await;
    assert_eq!(sent.borrow().len(), 1);
    let frame = &sent.borrow()[0];
    let message =
        Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
    assert_eq!(message.header().command, Command::StateChunk);
    assert_eq!(control_frame_incarnation(frame.as_slice()), INCARNATION);
}

#[compio::test]
async fn given_a_staged_learner_when_it_pulls_a_transfer_should_serve_its_node_and_refuse_strangers()
 {
    const INCARNATION: u64 = 7;
    const LEARNER: u8 = 3;
    const STRANGER: u8 = 4;
    const NONCE: u128 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |node, _, frame| {
        captured.borrow_mut().push((node, frame));
        Ok(())
    }));
    crate::test_support::connect_replica_on(&bus, LEARNER, 1);
    crate::test_support::connect_replica_on(&bus, STRANGER, 1);
    let (owner, _sender) = test_owner(&bus, None);
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let partitions = owner.plane.partitions();
    partitions.remove(&namespace).unwrap();
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        namespace.inner(),
        Rc::clone(&bus),
        LocalPipeline::new(),
    );
    consensus.init();
    consensus
        .register_learners(
            LearnerSet::new(
                &consensus.members(),
                &[Learner {
                    node: LEARNER,
                    incarnation: StorageIncarnation::from(33),
                }],
            )
            .expect("learner set"),
        )
        .expect("registered");
    partitions.insert(
        namespace,
        IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(SEGMENT_BYTES),
        ),
    );
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    partition.set_created_revision(INCARNATION);
    attach_segment_files(partition, directory.path(), false).await;
    let request =
        send_request(namespace, 1).transmute_header(|old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.partition_incarnation = INCARNATION;
        });
    let (reply, replied) = consensus::oneshot_channel();
    partitions.on_request_with_reply(request, Some(reply)).await;
    owner
        .process_loopback(&mut crate::router::LoopbackRound::default())
        .await;
    assert_eq!(replied.await.unwrap().header().status, 0);
    let transfer = |replica| {
        Message::<RequestStateTransferHeader>::new(size_of::<RequestStateTransferHeader>())
            .transmute_header(|_, header: &mut RequestStateTransferHeader| {
                header.command = Command::RequestStateTransfer;
                header.size = u32::try_from(size_of::<RequestStateTransferHeader>()).unwrap();
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = replica;
                header.partition_incarnation = INCARNATION;
                header.nonce = NONCE;
                header.seal();
            })
    };

    sent.borrow_mut().clear();
    owner
        .on_learner_pull(
            MessageBag::RequestStateTransfer(transfer(u8::MAX)),
            STRANGER,
        )
        .await;
    assert!(
        sent.borrow().is_empty(),
        "a node the group does not stage gets nothing"
    );
    assert!(
        !owner
            .state_transfer_offers
            .borrow()
            .contains_key(&(namespace.inner(), TransferPeer::Learner(STRANGER)))
    );

    let partition = partitions.get_by_ns(&namespace).unwrap();
    let learner_epoch = partition
        .consensus()
        .message_bus()
        .replica_link_epoch(LEARNER)
        .expect("learner link");
    partition.note_staged(LEARNER, partition.consensus().commit_min(), learner_epoch);
    assert!(partition.learner_staged(LEARNER, 0, partitions::handover::TARGET_READY_LAG_MAX));
    owner
        .on_learner_pull(MessageBag::RequestStateTransfer(transfer(u8::MAX)), LEARNER)
        .await;
    let artifact = {
        let offers = owner.state_transfer_offers.borrow();
        let crate::ServedOffer::Partition(offer) =
            &offers[&(namespace.inner(), TransferPeer::Learner(LEARNER))].offer
        else {
            panic!("the learner must be offered the committed history");
        };
        u32::try_from(offer.artifact_count() - 1).unwrap()
    };
    assert!(
        sent.borrow().iter().all(|(node, _)| *node == LEARNER),
        "the offer goes to the learner's node"
    );
    let staged = || {
        partitions.get_by_ns(&namespace).unwrap().learner_staged(
            LEARNER,
            0,
            partitions::handover::TARGET_READY_LAG_MAX,
        )
    };
    assert!(
        !staged(),
        "a new transfer invalidates the old copy's credit"
    );

    let chunk = |offset: u64, len: u32| {
        Message::<RequestStateChunkHeader>::new(size_of::<RequestStateChunkHeader>())
            .transmute_header(|_, header: &mut RequestStateChunkHeader| {
                header.command = Command::RequestStateChunk;
                header.size = u32::try_from(size_of::<RequestStateChunkHeader>()).unwrap();
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = u8::MAX;
                header.partition_incarnation = INCARNATION;
                header.nonce = NONCE;
                header.artifact = artifact;
                header.offset = offset;
                header.len = len;
                header.seal();
            })
    };
    sent.borrow_mut().clear();
    owner
        .on_learner_pull(MessageBag::RequestStateChunk(chunk(0, 1)), LEARNER)
        .await;
    {
        let sent = sent.borrow();
        assert_eq!(sent.len(), 1);
        assert_eq!(sent[0].0, LEARNER);
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(sent[0].1.as_slice()))
                .unwrap();
        assert_eq!(message.header().command, Command::StateChunk);
    }
    assert!(!staged(), "a partial pull proves no copy");

    owner
        .on_learner_pull(MessageBag::RequestStateChunk(chunk(1, u32::MAX)), LEARNER)
        .await;
    assert_eq!(sent.borrow().len(), 2, "the rest of the last artifact");
    assert!(
        !staged(),
        "sending the last byte cannot prove that the learner installed it"
    );
}

#[compio::test]
async fn given_a_served_snapshot_when_later_writes_overflow_the_ring_should_keep_its_repair_tail() {
    const NONCE: u128 = 1;
    const OPS: u64 = 8;
    const BUDGET: usize = 64 * 1024;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner_with_repair_budgets(
        &bus,
        None,
        Some(Arc::new(partitions::RepairMemoryBudget::new(BUDGET))),
        None,
    );
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let partitions = owner.plane.partitions();
    serve_to_requester(&owner, &bus, namespace);
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    attach_segment_files(partition, directory.path(), false).await;
    let journal = &partition.log.journal().inner;
    journal.set_repair_retention(true);
    journal.set_ring_caps(1, u64::MAX);
    for op in 1..=OPS {
        commit_acked_write(&owner, namespace, op).await;
        if op == 1 {
            owner
                .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
                .await;
            assert_eq!(
                targets.borrow().last(),
                Some(&(namespace.inner(), NONCE, OFFERED))
            );
        }
    }
    let partition = partitions.get_by_ns(&namespace).unwrap();
    // Flushing also exercises eviction after the offer's pinned cut.
    partition
        .log
        .journal()
        .inner
        .evict_prefix(usize::try_from(OPS).unwrap());
    let journal = &partition.log.journal().inner;
    assert_eq!(journal.repair_retained_from(), Some(2));
    for op in 2..=OPS {
        assert!(
            journal.repair_entry(op).is_some(),
            "snapshot tail lost op {op}"
        );
    }
    for _ in 0..9 {
        partitions.tick_clock().advance();
    }
    let repair = Message::<RequestPreparesHeader>::new(size_of::<RequestPreparesHeader>())
        .transmute_header(|_, header: &mut RequestPreparesHeader| {
            header.command = Command::RequestPrepares;
            header.size = u32::try_from(size_of::<RequestPreparesHeader>()).unwrap();
            header.cluster = 1;
            header.group = namespace.inner();
            header.replica = TRANSFER_REQUESTER;
            header.partition_incarnation = SERVED_INCARNATION;
            header.nonce = NONCE + 1;
            header.from_op = 2;
            header.to_op = OPS;
            header.seal();
        });
    owner.on_message(MessageBag::RequestPrepares(repair)).await;
    partition.expire_transfer_tails(10, 10);
    assert_eq!(
        journal.repair_retained_from(),
        Some(2),
        "active pull repair must renew the snapshot suffix"
    );
    partition.expire_transfer_tails(19, 10);
    assert_eq!(journal.repair_retained_from(), Some(OPS));
    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    assert_eq!(
        targets.borrow().last(),
        Some(&(namespace.inner(), NONCE, REFUSED))
    );
    assert_eq!(
        owner.state_transfer_offers.borrow()
            [&(namespace.inner(), TransferPeer::Member(TRANSFER_REQUESTER))]
            .nonce,
        NONCE
    );
}

#[test]
fn given_a_stalled_learner_when_retrying_should_request_the_primary() {
    let members = ReplicaSet::all(2);
    let learner = Learner {
        node: 3,
        incarnation: StorageIncarnation::from(1),
    };
    let consensus = VsrConsensus::learner(
        1,
        learner.node,
        GroupConfiguration::derived(members),
        LearnerSet::new(&members, &[learner]).expect("learner set"),
        METADATA_GROUP,
        Rc::new(IggyMessageBus::new(0)),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .expect("learner");
    assert_eq!(
        next_stalled_repair_peer(&consensus, 0),
        0,
        "a learner retries the primary after repair stalls"
    );
    assert_eq!(
        next_transfer_peer(consensus.replica(), 0, consensus.replica_count(), Some(0)),
        0
    );
}

#[compio::test]
async fn given_a_large_transfer_artifact_when_requesting_a_range_should_read_only_that_range() {
    const NONCE: u128 = 1;
    const PREFIX: &[u8] = b"held prefix";
    const SUFFIX: &[u8] = b"remaining segment";
    const CHUNK_LEN: u32 = 4;
    for offset in [0, PREFIX.len()] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let sent = Rc::new(RefCell::new(Vec::new()));
        let captured = Rc::clone(&sent);
        bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
            captured.borrow_mut().push(frame);
            Ok(())
        }));
        connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
        let (mut owner, _sender) = test_owner(&bus, None);
        owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
        let namespace = IggyNamespace::new(0, 0, 0);
        serve_to_requester(&owner, &bus, namespace);
        let directory = tempfile::tempdir().unwrap();
        let log_path = directory.path().join("segment.log");
        let mut bytes = [PREFIX, SUFFIX].concat();
        bytes.resize(crate::STATE_CHUNK_LEN as usize + 1, 0);
        let entry = StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, 0, &bytes);
        let expected = bytes[offset..offset + CHUNK_LEN as usize].to_vec();
        // Unrequested bytes need not be read to answer this chunk.
        bytes[..offset].fill(0);
        bytes.truncate(offset + CHUNK_LEN as usize);
        std::fs::write(&log_path, &bytes).unwrap();
        let offer = partitions::state_transfer::PartitionStateTransferOffer {
            commit_op: 0,
            segments: vec![partitions::state_transfer::SegmentArtifactSource {
                entry,
                log_path: log_path.to_str().unwrap().to_owned(),
            }],
            chain: None,
            offsets: (
                StateArtifact::for_bytes(artifact_kind::CONSUMER_OFFSETS, 0, &[]),
                Rc::new(Vec::new()),
            ),
        };
        owner.state_transfer_offers.borrow_mut().insert(
            (namespace.inner(), TransferPeer::Member(TRANSFER_REQUESTER)),
            crate::ServedStateTransfer {
                nonce: NONCE,
                offer: crate::ServedOffer::Partition(Rc::new(offer)),
                view: 0,
                idle_ticks: 0,
                fully_served: false,
                pulled: true,
            },
        );
        owner
            .on_message(request_transfer_chunk(
                namespace,
                NONCE,
                (0, offset as u64),
                CHUNK_LEN,
            ))
            .await;
        assert!(
            sent.borrow().is_empty(),
            "the chunk goes out once its read lands"
        );
        owner.settle_served_reads().await;
        let frames = sent.borrow();
        assert_eq!(frames.len(), 1, "one reply for the requested chunk");
        assert_eq!(
            frames[0].as_slice()[std::mem::offset_of!(GenericHeader, command)],
            Command::StateChunk as u8,
            "the held prefix and unread tail must not be loaded"
        );
        let chunk =
            Message::<StateChunkHeader>::try_from(Owned::copy_from_slice(frames[0].as_slice()))
                .unwrap();
        assert_eq!(chunk.header().offset, offset as u64);
        assert_eq!(chunk.body(), expected);
        assert!(
            !owner.state_transfer_offers.borrow()
                [&(namespace.inner(), TransferPeer::Member(TRANSFER_REQUESTER))]
                .fully_served
        );
    }
}

#[cfg(unix)]
#[compio::test]
async fn given_a_partial_retention_unlink_when_cleanup_retries_should_serve_the_next_chunk() {
    const OLD_NONCE: u128 = 1;
    const NEW_NONCE: u128 = 2;
    const RETRY_TICKS: u64 = 100;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let replies = Rc::new(RefCell::new(Vec::new()));
    let recorded = Rc::clone(&replies);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if matches!(
            message.header().command,
            Command::StateTransferTarget | Command::StateChunk
        ) {
            recorded
                .borrow_mut()
                .push(MessageBag::try_from(message).unwrap());
        }
        Ok(())
    }));
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    serve_to_requester(&owner, &bus, namespace);
    let partitions = owner.plane.partitions();
    let chunk_len = owner.state_chunk_len_max();
    let (retired_log, retired_index) =
        commit_retention_segments(&owner, namespace, directory.path(), chunk_len * 2).await;
    let live_bytes = std::fs::read(directory.path().join("00000000000000000001.log")).unwrap();
    assert!(live_bytes.len() > chunk_len * 2);

    owner
        .on_message(request_state_transfer(
            namespace,
            OLD_NONCE,
            SERVED_INCARNATION,
        ))
        .await;
    assert!(matches!(
        replies.borrow_mut().pop(),
        Some(MessageBag::StateTransferTarget(target)) if target.header().available == 1
    ));
    let request_chunk = |nonce, offset| {
        request_transfer_chunk(
            namespace,
            nonce,
            (0, offset),
            u32::try_from(chunk_len).unwrap(),
        )
    };

    std::fs::remove_file(&retired_index).unwrap();
    std::fs::create_dir(&retired_index).unwrap();
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );
    partitions
        .get_mut_by_ns(&namespace)
        .unwrap()
        .remove_sealed_segments_up_to(0)
        .await;
    let token = queued_retention(&owner).await;
    owner.on_message(request_chunk(OLD_NONCE, 0)).await;
    owner.settle_served_reads().await;
    assert!(matches!(
        replies.borrow_mut().pop(),
        Some(MessageBag::StateTransferTarget(target))
            if target.header().unavailable_transient == 1 && target.header().nonce == OLD_NONCE
    ));
    owner.accept_partition_io_completion(token);
    assert!(!retired_log.exists());
    assert!(retired_index.is_dir());
    assert_eq!(
        partitions.get_by_ns(&namespace).unwrap().chain_trim_point(),
        Some(0)
    );

    owner
        .on_message(request_state_transfer(
            namespace,
            NEW_NONCE,
            SERVED_INCARNATION,
        ))
        .await;
    pin_transfer_plans(&owner, &[namespace]).await;
    owner.serve_parked_partition_transfer_requests().await;
    assert!(matches!(
        replies.borrow_mut().pop(),
        Some(MessageBag::StateTransferTarget(target)) if target.header().available == 1
    ));
    for offset in [0, chunk_len] {
        owner
            .on_message(request_chunk(NEW_NONCE, offset as u64))
            .await;
        owner.settle_served_reads().await;
        let reply = replies.borrow_mut().pop();
        let Some(MessageBag::StateChunk(chunk)) = reply else {
            panic!(
                "expected chunk at offset {offset}, got {:?}",
                reply.map(|reply| reply.command())
            );
        };
        assert_eq!(chunk.header().nonce, NEW_NONCE);
        assert_eq!(chunk.header().offset, offset as u64);
        assert_eq!(chunk.body(), &live_bytes[offset..offset + chunk_len]);
        if offset == 0 {
            for _ in 0..RETRY_TICKS {
                partitions.tick_clock().advance();
            }
            let partition = partitions.get_by_ns(&namespace).unwrap();
            assert!(partition.needs_io_retry());
            owner.partition_io.retry(namespace, partition.incarnation());
            owner.accept_partition_io_completion(queued_retention(&owner).await);
            assert!(
                retired_index.is_dir(),
                "the retry still cannot unlink the index"
            );
            assert!(!partitions.get_by_ns(&namespace).unwrap().needs_io_retry());
        }
    }
}

/// Retention removes the oldest segment of an offer that a requester pulls.
/// The offer stays, so the requester goes on with the segments that remain
/// under the nonce it holds, and only a chunk of the removed segment sends
/// it back for a new offer.
#[cfg(unix)]
#[compio::test]
async fn given_a_served_offer_when_retention_removes_its_oldest_segment_should_serve_the_rest_under_its_nonce()
 {
    const NONCE: u128 = 1;
    const RETIRED_ARTIFACT: u32 = 0;
    const LIVE_ARTIFACT: u32 = 1;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let replies = Rc::new(RefCell::new(Vec::new()));
    let recorded = Rc::clone(&replies);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if matches!(
            message.header().command,
            Command::StateTransferTarget | Command::StateChunk
        ) {
            recorded
                .borrow_mut()
                .push(MessageBag::try_from(message).unwrap());
        }
        Ok(())
    }));
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    serve_to_requester(&owner, &bus, namespace);
    let partitions = owner.plane.partitions();
    let chunk_len = owner.state_chunk_len_max();
    let (retired_log, _) =
        commit_retention_segments(&owner, namespace, directory.path(), chunk_len * 2).await;
    let live_bytes = std::fs::read(directory.path().join("00000000000000000001.log")).unwrap();
    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    assert!(matches!(
        replies.borrow_mut().pop(),
        Some(MessageBag::StateTransferTarget(target)) if target.header().available == 1
    ));

    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );
    partitions
        .get_mut_by_ns(&namespace)
        .unwrap()
        .remove_sealed_segments_up_to(0)
        .await;
    owner.accept_partition_io_completion(queued_retention(&owner).await);
    assert!(!retired_log.exists());
    let chunk_len_u32 = u32::try_from(chunk_len).unwrap();
    owner
        .on_message(request_transfer_chunk(
            namespace,
            NONCE,
            (LIVE_ARTIFACT, 0),
            chunk_len_u32,
        ))
        .await;
    owner.settle_served_reads().await;
    let reply = replies.borrow_mut().pop();
    let Some(MessageBag::StateChunk(chunk)) = reply else {
        panic!(
            "expected a chunk of the live segment, got {:?}",
            reply.map(|reply| reply.command())
        );
    };
    assert_eq!(
        (chunk.header().nonce, chunk.body()),
        (NONCE, &live_bytes[..chunk_len])
    );

    owner
        .on_message(request_transfer_chunk(
            namespace,
            NONCE,
            (RETIRED_ARTIFACT, 0),
            chunk_len_u32,
        ))
        .await;
    owner.settle_served_reads().await;
    assert!(matches!(
        replies.borrow_mut().pop(),
        Some(MessageBag::StateTransferTarget(target))
            if target.header().unavailable_transient == 1 && target.header().nonce == NONCE
    ));
}

/// A chunk read of the oldest segment of an offer lands with its bytes, and
/// retention removes that segment before the serve takes them. The bytes of
/// the removed segment must neither serve nor fill the cache that later
/// chunks of the offer read first, so the requester starts again.
#[cfg(unix)]
#[compio::test]
async fn given_a_chunk_read_in_flight_when_retention_removes_its_segment_should_not_serve_it() {
    const NONCE: u128 = 1;
    const RETIRED_ARTIFACT: u32 = 0;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let replies = Rc::new(RefCell::new(Vec::new()));
    let recorded = Rc::clone(&replies);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if matches!(
            message.header().command,
            Command::StateTransferTarget | Command::StateChunk
        ) {
            recorded
                .borrow_mut()
                .push(MessageBag::try_from(message).unwrap());
        }
        Ok(())
    }));
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    serve_to_requester(&owner, &bus, namespace);
    let partitions = owner.plane.partitions();
    let chunk_len = owner.state_chunk_len_max();
    let (retired_log, _) =
        commit_retention_segments(&owner, namespace, directory.path(), chunk_len * 2).await;
    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    assert!(matches!(
        replies.borrow_mut().pop(),
        Some(MessageBag::StateTransferTarget(target)) if target.header().available == 1
    ));
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );

    owner
        .on_message(request_transfer_chunk(
            namespace,
            NONCE,
            (RETIRED_ARTIFACT, 0),
            u32::try_from(chunk_len).unwrap(),
        ))
        .await;
    owner.served_reads.landed().await;
    partitions
        .get_mut_by_ns(&namespace)
        .unwrap()
        .remove_sealed_segments_up_to(0)
        .await;
    owner.accept_partition_io_completion(queued_retention(&owner).await);
    assert!(!retired_log.exists());
    owner.serve_landed_read().await;

    assert!(matches!(
        replies.borrow_mut().pop(),
        Some(MessageBag::StateTransferTarget(target))
            if target.header().unavailable_transient == 1 && target.header().nonce == NONCE
    ));
    assert!(
        !owner
            .state_transfer_offers
            .borrow()
            .contains_key(&(namespace.inner(), TransferPeer::Member(TRANSFER_REQUESTER)))
    );
}

/// A chunk of a segment that retention removed evicts the offer, and the
/// requester starts again under a new nonce. Nothing else releases the
/// repair-tail lease of the evicted nonce when that request gets no slot, and
/// the progress replies of the requester renew it, so the eviction releases it.
#[cfg(unix)]
#[compio::test]
async fn given_a_served_offer_when_a_chunk_of_a_removed_segment_evicts_it_should_release_its_lease()
{
    const NONCE: u128 = 1;
    const RETIRED_ARTIFACT: u32 = 0;
    const REPAIR_MEMORY_BYTES_MAX: usize = 8 * 1024 * 1024;
    let directory = tempfile::tempdir().unwrap();
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner_with_repair_budgets(
        &bus,
        None,
        Some(Arc::new(partitions::RepairMemoryBudget::new(
            REPAIR_MEMORY_BYTES_MAX,
        ))),
        None,
    );
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    serve_to_requester(&owner, &bus, namespace);
    let partitions = owner.plane.partitions();
    let chunk_len = owner.state_chunk_len_max();
    commit_retention_segments(&owner, namespace, directory.path(), chunk_len * 2).await;
    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    let leased = || {
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .touch_transfer_tail(
                TransferPeer::Member(TRANSFER_REQUESTER),
                NONCE,
                owner.ticks(),
            )
    };
    assert!(leased(), "the request leases the repair tail");
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );
    partitions
        .get_mut_by_ns(&namespace)
        .unwrap()
        .remove_sealed_segments_up_to(0)
        .await;
    owner.accept_partition_io_completion(queued_retention(&owner).await);

    owner
        .on_message(request_transfer_chunk(
            namespace,
            NONCE,
            (RETIRED_ARTIFACT, 0),
            u32::try_from(chunk_len).unwrap(),
        ))
        .await;
    owner.settle_served_reads().await;

    assert_eq!(
        *targets.borrow(),
        [
            (namespace.inner(), NONCE, OFFERED),
            (namespace.inner(), NONCE, REFUSED)
        ]
    );
    assert!(
        !owner
            .state_transfer_offers
            .borrow()
            .contains_key(&(namespace.inner(), TransferPeer::Member(TRANSFER_REQUESTER)))
    );
    assert!(!leased(), "the evicted nonce still leases the repair tail");
}

/// Commit two sealed segments, the second big enough for multiple chunks.
#[cfg(unix)]
async fn commit_retention_segments(
    owner: &IoTestShard,
    namespace: IggyNamespace,
    directory: &Path,
    live_payload_len: usize,
) -> (PathBuf, PathBuf) {
    let partition = owner.plane.partitions().get_mut_by_ns(&namespace).unwrap();
    let segment_size = IggyByteSize::from(1);
    partition.set_runtime_options(TopicRuntimeOptions {
        segment_size: Some(segment_size),
        messages_required_to_save: Some(1),
        ..Default::default()
    });
    let paths = attach_segment_files(partition, directory, false).await;
    partition.log.active_segment_mut().max_size = segment_size;
    partition
        .open_segment_chain(partitions::object_prefix(namespace, SERVED_INCARNATION))
        .await
        .unwrap();
    commit_acked_write(owner, namespace, 1).await;
    commit_acked_request(owner, sized_send_request(namespace, 2, live_payload_len)).await;
    paths
}

/// Dispatch the retention job and take its token without accepting its result.
#[cfg(unix)]
async fn queued_retention(owner: &IoTestShard) -> super::super::PartitionIoToken {
    compio::time::timeout(REPLY_DEADLINE, async {
        while owner.partition_io.outstanding() == 0 {
            owner.service_partition_io().await;
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
        owner.partition_io.recv().await
    })
    .await
    .expect("retention completed")
}

fn request_transfer_chunk(
    namespace: IggyNamespace,
    nonce: u128,
    (artifact, offset): (u32, u64),
    len: u32,
) -> MessageBag {
    MessageBag::RequestStateChunk(
        Message::<RequestStateChunkHeader>::new(size_of::<RequestStateChunkHeader>())
            .transmute_header(|_, header: &mut RequestStateChunkHeader| {
                header.command = Command::RequestStateChunk;
                header.size = u32::try_from(size_of::<RequestStateChunkHeader>()).unwrap();
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = TRANSFER_REQUESTER;
                header.partition_incarnation = SERVED_INCARNATION;
                header.nonce = nonce;
                header.artifact = artifact;
                header.offset = offset;
                header.len = len;
                header.seal();
            }),
    )
}

/// The offer can change while a chunk read runs. Bytes read for the
/// artifact of the old offer never answer the request or fill the cache:
/// the serve reads the artifact of the offer of now.
#[compio::test]
async fn given_a_chunk_read_when_the_offer_changes_before_it_lands_should_serve_the_new_artifact() {
    const NONCE: u128 = 1;
    const OLD: &[u8] = b"old segment bytes";
    const NEW: &[u8] = b"new segment bytes";
    const CHUNK_LEN: u32 = 8;
    let bus = Rc::new(IggyMessageBus::new(0));
    let sent = Rc::new(RefCell::new(Vec::new()));
    let captured = Rc::clone(&sent);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        captured.borrow_mut().push(frame);
        Ok(())
    }));
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    serve_to_requester(&owner, &bus, namespace);
    let directory = tempfile::tempdir().unwrap();
    let offer_of = |name: &str, bytes: &[u8]| {
        let log_path = directory.path().join(name);
        std::fs::write(&log_path, bytes).unwrap();
        let offer = partitions::state_transfer::PartitionStateTransferOffer {
            commit_op: 0,
            segments: vec![partitions::state_transfer::SegmentArtifactSource {
                entry: StateArtifact::for_bytes(artifact_kind::SEGMENT_LOG, 0, bytes),
                log_path: log_path.to_str().unwrap().to_owned(),
            }],
            chain: None,
            offsets: (
                StateArtifact::for_bytes(artifact_kind::CONSUMER_OFFSETS, 0, &[]),
                Rc::new(Vec::new()),
            ),
        };
        crate::ServedStateTransfer {
            nonce: NONCE,
            offer: crate::ServedOffer::Partition(Rc::new(offer)),
            view: 0,
            idle_ticks: 0,
            fully_served: false,
            pulled: true,
        }
    };
    let offer_key = (namespace.inner(), TransferPeer::Member(TRANSFER_REQUESTER));
    owner
        .state_transfer_offers
        .borrow_mut()
        .insert(offer_key, offer_of("old.log", OLD));
    owner
        .on_message(request_first_chunk(namespace, NONCE, CHUNK_LEN))
        .await;
    owner
        .state_transfer_offers
        .borrow_mut()
        .insert(offer_key, offer_of("new.log", NEW));
    owner.settle_served_reads().await;

    let frames = sent.borrow();
    assert_eq!(frames.len(), 1, "one reply for the requested chunk");
    let chunk = Message::<StateChunkHeader>::try_from(Owned::copy_from_slice(frames[0].as_slice()))
        .unwrap();
    assert_eq!(chunk.body(), &NEW[..CHUNK_LEN as usize]);
}

#[compio::test]
async fn given_source_transfer_requests_when_the_epoch_changes_before_serving_should_ignore_the_old_requester()
 {
    const NONCE: u128 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    connect_replica_on(&bus, INCOMING_NODE, 1);
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let (owner, _sender) = Box::pin(serving_shard(&bus, &[namespace], directory.path())).await;
    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    let requester = TransferPeer::Member(TRANSFER_REQUESTER);
    let header =
        owner.parked_partition_transfer_requests.borrow()[&(namespace.inner(), requester)].header;
    Box::pin(pin_transfer_plans(&owner, &[namespace])).await;
    owner.serve_parked_partition_transfer_requests().await;
    assert_eq!(*targets.borrow(), [(namespace.inner(), NONCE, OFFERED)]);
    targets.borrow_mut().clear();
    owner
        .on_message(request_first_chunk(namespace, NONCE, 1))
        .await;
    assert!(
        !owner.served_reads.is_empty(),
        "the segment read must be in flight"
    );

    let target = GroupConfiguration::new(
        1.into(),
        ReplicaSet::new(&[0, INCOMING_NODE]).unwrap(),
        &[1, 2].map(StorageIncarnation::from),
    )
    .unwrap();
    let partition = owner.plane.partitions().get_by_ns(&namespace).unwrap();
    partition
        .consensus()
        .enter_configuration_in_place(target, 0)
        .unwrap();
    owner.drop_transfers_for(namespace.inner());
    owner.settle_served_reads().await;
    assert!(
        targets.borrow().is_empty(),
        "the landed read answered a different node"
    );

    owner
        .serve_partition_transfer_request(header, requester, Some(1))
        .await;
    assert!(
        targets.borrow().is_empty(),
        "the parked request answered a different node"
    );
    assert_eq!(parked_nonce(&owner, namespace), None);
}

#[compio::test]
async fn given_a_parked_transfer_when_its_partition_is_removed_should_release_the_request() {
    const NONCE: u128 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let (owner, _sender) = Box::pin(serving_shard(&bus, &[namespace], directory.path())).await;
    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    assert_eq!(parked_nonce(&owner, namespace), Some(NONCE));

    owner.plane.partitions().tombstone(namespace);
    owner.enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace });
    owner.apply_reconcile_ops();
    assert_eq!(parked_nonce(&owner, namespace), None);
    assert!(
        !owner
            .partition_offer_builds
            .borrow()
            .contains_key(&namespace.inner())
    );
}

/// A request frame that fails the gates, here one with a stale partition
/// incarnation, must leave the parked request of its requester in place,
/// so the tick answers that request once its plan pins.
#[compio::test]
async fn given_a_parked_transfer_request_when_a_stale_request_arrives_should_answer_the_parked_one()
{
    const PARKED_NONCE: u128 = 1;
    const STALE_NONCE: u128 = 2;
    const STALE_INCARNATION: u64 = SERVED_INCARNATION - 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let (owner, _sender) = Box::pin(serving_shard(&bus, &[namespace], directory.path())).await;
    owner
        .on_message(request_state_transfer(
            namespace,
            PARKED_NONCE,
            SERVED_INCARNATION,
        ))
        .await;
    assert_eq!(parked_nonce(&owner, namespace), Some(PARKED_NONCE));

    owner
        .on_message(request_state_transfer(
            namespace,
            STALE_NONCE,
            STALE_INCARNATION,
        ))
        .await;

    assert_eq!(
        parked_nonce(&owner, namespace),
        Some(PARKED_NONCE),
        "a request that fails the gates must not replace the parked one"
    );
    Box::pin(pin_transfer_plans(&owner, &[namespace])).await;
    owner.serve_parked_partition_transfer_requests().await;
    assert_eq!(
        *targets.borrow(),
        [(namespace.inner(), PARKED_NONCE, OFFERED)],
        "the tick must answer the parked request with its offer"
    );
}

/// Two parked requests whose plans pin together at their bound must start
/// their offer builds on two ticks. One build reads and hashes up to a
/// whole round budget, and every timer of the shard waits for the tick
/// that runs it. The bound refuses only a request that still waits for its
/// pin, so the request that misses the bound tick builds on the next one.
#[compio::test]
async fn given_two_parked_transfer_requests_when_their_plans_pin_at_the_bound_should_answer_both_on_two_ticks()
 {
    const NONCE: u128 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    let namespaces = [IggyNamespace::new(0, 0, 0), IggyNamespace::new(0, 0, 1)];
    let directory = tempfile::tempdir().unwrap();
    let (owner, _sender) = Box::pin(serving_shard(&bus, &namespaces, directory.path())).await;
    for namespace in namespaces {
        owner
            .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
            .await;
    }
    for _ in 1..PARKED_WAIT_TICKS {
        owner.serve_parked_partition_transfer_requests().await;
    }
    assert!(targets.borrow().is_empty());
    Box::pin(pin_transfer_plans(&owner, &namespaces)).await;

    owner.serve_parked_partition_transfer_requests().await;
    assert_eq!(
        *targets.borrow(),
        [(namespaces[0].inner(), NONCE, OFFERED)],
        "the bound tick must start one offer build"
    );
    assert_eq!(parked_nonce(&owner, namespaces[1]), Some(NONCE));
    owner.serve_parked_partition_transfer_requests().await;

    assert_eq!(
        *targets.borrow(),
        [
            (namespaces[0].inner(), NONCE, OFFERED),
            (namespaces[1].inner(), NONCE, OFFERED),
        ],
        "the request that missed the bound tick must get its offer, not a refusal"
    );
}

/// A parked request whose plan does not pin must get one transient refusal
/// at its bound, before the requester re-sends and burns a stall retry.
/// The build slot stays claimed, as for any resumable refusal.
#[compio::test]
async fn given_a_parked_transfer_request_when_its_plan_does_not_pin_should_refuse_it_at_the_bound()
{
    const NONCE: u128 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let (owner, _sender) = Box::pin(serving_shard(&bus, &[namespace], directory.path())).await;
    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    assert_eq!(parked_nonce(&owner, namespace), Some(NONCE));
    assert!(
        owner
            .partition_offer_builds
            .borrow()
            .contains_key(&namespace.inner())
    );

    for _ in 1..PARKED_WAIT_TICKS {
        owner.serve_parked_partition_transfer_requests().await;
    }
    assert!(
        targets.borrow().is_empty(),
        "the request must wait its whole bound"
    );
    owner.serve_parked_partition_transfer_requests().await;

    assert_eq!(*targets.borrow(), [(namespace.inner(), NONCE, REFUSED)]);
    assert_eq!(parked_nonce(&owner, namespace), None);
    assert!(
        owner
            .partition_offer_builds
            .borrow()
            .contains_key(&namespace.inner()),
        "the build slot must stay claimed for the next request"
    );
}

/// A re-send of a parked request keeps the wait of its nonce, so re-sends
/// cannot hold the build slot past the bound. A request with a new nonce
/// replaces the parked one and waits a whole bound of its own.
#[compio::test]
async fn given_a_parked_transfer_request_when_it_is_re_sent_should_refuse_it_at_the_bound_of_its_nonce()
 {
    const NONCE: u128 = 1;
    const NEW_NONCE: u128 = 2;
    const RE_SENT_AT: u32 = PARKED_WAIT_TICKS / 2;
    for (re_sent, refused_at) in [
        (NONCE, PARKED_WAIT_TICKS),
        (NEW_NONCE, RE_SENT_AT + PARKED_WAIT_TICKS),
    ] {
        let bus = Rc::new(IggyMessageBus::new(0));
        let targets = record_transfer_targets(&bus);
        let namespace = IggyNamespace::new(0, 0, 0);
        let directory = tempfile::tempdir().unwrap();
        let (owner, _sender) = Box::pin(serving_shard(&bus, &[namespace], directory.path())).await;
        owner
            .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
            .await;
        for _ in 0..RE_SENT_AT {
            owner.serve_parked_partition_transfer_requests().await;
        }
        owner
            .on_message(request_state_transfer(
                namespace,
                re_sent,
                SERVED_INCARNATION,
            ))
            .await;

        for _ in RE_SENT_AT + 1..refused_at {
            owner.serve_parked_partition_transfer_requests().await;
        }
        assert!(
            targets.borrow().is_empty(),
            "nonce {re_sent} must wait until tick {refused_at}"
        );
        owner.serve_parked_partition_transfer_requests().await;

        assert_eq!(
            *targets.borrow(),
            [(namespace.inner(), re_sent, REFUSED)],
            "nonce {re_sent} must get its refusal at tick {refused_at}"
        );
    }
}

/// A request parked in the source of a move names its requester by member
/// index. Once the partition enters the target, that index names the node
/// that the move added, and the requester's frames of the source no longer
/// pass the binding. So no answer may follow, and the build slot and the
/// repair-tail lease of the request must go to the next group at once.
#[compio::test]
async fn given_a_parked_transfer_request_when_the_partition_enters_a_move_target_should_drop_it_with_its_slot_and_lease()
 {
    const NONCE: u128 = 1;
    const MOVE_OP: u64 = 10;
    const CUT_REQUEST: u64 = 1;
    const REPAIR_MEMORY_BYTES_MAX: usize = 64 * 1024;
    // Long enough that the drain never gives up while the test runs.
    const DRAIN: Duration = Duration::from_secs(60);
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    for node in [TRANSFER_REQUESTER, INCOMING_NODE] {
        connect_replica_on(&bus, node, 1);
    }
    let (mut owner, _sender) = test_owner_with_repair_budgets(
        &bus,
        None,
        Some(Arc::new(partitions::RepairMemoryBudget::new(
            REPAIR_MEMORY_BYTES_MAX,
        ))),
        None,
    );
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    owner.set_served_segment_cache_bytes_max(crate::PARTITION_ARTIFACT_LEN_DEFAULT);
    assert_eq!(owner.partition_transfer_admission_cap(), 1);
    let [moved, other] = [IggyNamespace::new(1, 0, 0), IggyNamespace::new(0, 0, 0)];
    let streams = owner.plane.metadata().mux_stm.streams();
    streams.seed_namespace_on(
        moved,
        moved.inner(),
        0,
        Durability::Persisted,
        &[0, TRANSFER_REQUESTER],
    );
    streams.seed_partition_move(moved, 0b111, &[0, INCOMING_NODE], MOVE_OP);
    let [record] = <[_; 1]>::try_from(streams.active_moves()).expect("the seeded move");
    let directory = tempfile::tempdir().unwrap();
    let partitions = owner.plane.partitions();
    for namespace in [moved, other] {
        let directory = directory.path().join(namespace.inner().to_string());
        std::fs::create_dir(&directory).unwrap();
        serve_to_requester(&owner, &bus, namespace);
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        if namespace == moved {
            partition.set_created_revision(record.partition_incarnation);
            partition
                .register_builtin_state_machines()
                .expect("the machines register once");
        }
        attach_segment_files(partition, &directory, false).await;
        commit_acked_write(&owner, namespace, 1).await;
    }
    let partition = partitions.get_mut_by_ns(&moved).unwrap();
    partition.begin_handover_drain(bus.monotonic_now() + DRAIN);
    let cut = crate::handover::group_cut(&record).expect("the cut of the move");
    let request = partition
        .cut_request(&cut, CUT_REQUEST)
        .expect("a cut fits a command");
    Box::pin(partition.on_request(request, None)).await;
    // Commit the cut the way a copy does when it learns of the commit.
    let cut_op = partition.consensus().sequencer().current_sequence();
    partition.consensus().advance_commit_max(cut_op);
    partition.commit_journal(partitions.config()).await;
    let partition = partitions.get_by_ns(&moved).unwrap();
    let (applied, cut_checksum, cut_view) = partition.committed_cut().expect("the cut committed");
    streams.seed_cluster_report(
        ReportClusterTransitionRequest::CutCommitted {
            operation_id: record.operation_id,
            namespace: moved.inner(),
            partition_incarnation: record.partition_incarnation,
            source_epoch: record.source.epoch,
            cut_op: applied.op,
            cut_checksum,
            cut_view,
        },
        record.operation_id + 1,
    );
    // The incoming node pulled the source, so the source primary enters at once.
    let incoming_epoch = partition
        .consensus()
        .message_bus()
        .replica_link_epoch(INCOMING_NODE)
        .expect("incoming link");
    partition.note_staged(INCOMING_NODE, applied.op, incoming_epoch);
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );
    owner
        .on_message(request_state_transfer(
            moved,
            NONCE,
            record.partition_incarnation,
        ))
        .await;
    assert_eq!(parked_nonce(&owner, moved), Some(NONCE));
    Box::pin(pin_transfer_plans(&owner, &[moved])).await;

    // The tick enters the target before it answers the parked requests.
    owner.drive_handovers().await;
    assert_eq!(
        partitions
            .get_by_ns(&moved)
            .unwrap()
            .consensus()
            .configuration_epoch(),
        record.target.epoch
    );
    owner.serve_parked_partition_transfer_requests().await;
    owner
        .on_message(request_state_transfer(other, NONCE, SERVED_INCARNATION))
        .await;

    let leased = partitions.get_by_ns(&moved).unwrap().touch_transfer_tail(
        TransferPeer::Member(TRANSFER_REQUESTER),
        NONCE,
        owner.ticks(),
    );
    assert_eq!(
        (
            targets.borrow().clone(),
            parked_nonce(&owner, other),
            leased
        ),
        (Vec::new(), Some(NONCE), false),
        "(answers after the entry, request of the next group, lease of the source request)"
    );
}

#[compio::test]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the test loops over four commands, so no other variant reaches its matches"
)]
async fn given_a_partition_incarnation_when_foreign_repair_or_transfer_requests_arrive_should_not_reply()
 {
    const INCARNATION: u64 = 7;
    const REQUESTER: u8 = 0;
    const NONCE: u128 = 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    for command in [
        Command::RequestStartView,
        Command::RequestPrepares,
        Command::RequestStateTransfer,
        Command::RequestStateChunk,
    ] {
        for incoming in [0, INCARNATION - 1, INCARNATION + 1, INCARNATION] {
            let bus = Rc::new(IggyMessageBus::new(0));
            let sent = Rc::new(RefCell::new(Vec::new()));
            let captured = Rc::clone(&sent);
            bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
                captured.borrow_mut().push(frame);
                Ok(())
            }));
            crate::test_support::connect_replica_on(&bus, REQUESTER, 1);
            let (mut owner, _sender) = test_owner(&bus, None);
            owner.partition_consensus.replica_count = 3;
            let partitions = owner.plane.partitions();
            partitions.remove(&namespace).unwrap();
            let mut partition =
                repairing_replica(&bus, namespace, (REPAIR_PRIMARY, 3), REQUESTER, 0, 0);
            partition.set_created_revision(INCARNATION);
            partition.set_repair(None);
            partitions.insert(namespace, partition);
            macro_rules! request {
                ($header:ty, $variant:ident $(, $field:ident = $value:expr)*) => {
                    MessageBag::$variant(Message::<$header>::new(size_of::<$header>()).transmute_header(|_, header: &mut $header| {
                        header.command = command;
                        header.size = u32::try_from(size_of::<$header>()).unwrap();
                        header.cluster = 1;
                        header.group = namespace.inner();
                        header.replica = REQUESTER;
                        header.partition_incarnation = incoming;
                        $(header.$field = $value;)*
                        header.seal();
                    }))
                };
            }
            let request = match command {
                Command::RequestStartView => {
                    request!(RequestStartViewHeader, RequestStartView, view = REPAIR_VIEW)
                }
                Command::RequestPrepares => request!(
                    RequestPreparesHeader,
                    RequestPrepares,
                    nonce = NONCE,
                    from_op = 1,
                    to_op = 1
                ),
                Command::RequestStateTransfer => request!(
                    RequestStateTransferHeader,
                    RequestStateTransfer,
                    nonce = NONCE
                ),
                Command::RequestStateChunk => request!(
                    RequestStateChunkHeader,
                    RequestStateChunk,
                    nonce = NONCE,
                    len = 1
                ),
                _ => unreachable!(),
            };
            owner.on_message(request).await;
            let sent = sent.borrow();
            if incoming == INCARNATION {
                assert!(
                    !sent.is_empty(),
                    "matching {command:?} never reached the handler"
                );
                for frame in sent.iter() {
                    assert_eq!(control_frame_incarnation(frame.as_slice()), INCARNATION);
                }
            } else {
                assert!(sent.is_empty(), "foreign {command:?} received a reply");
                assert!(owner.state_transfer_offers.borrow().is_empty());
                assert!(owner.partition_offer_builds.borrow().is_empty());
            }
        }
    }
}

#[compio::test]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the test loops over four commands, so no other variant reaches its matches"
)]
async fn given_live_recovery_when_foreign_replies_arrive_should_preserve_the_session() {
    const INCARNATION: u64 = 7;
    const NONCE: u128 = 1;
    const IDLE_TICKS: u32 = 3;
    const PAYLOAD: &[u8] = b"ab";
    let namespace = IggyNamespace::new(0, 0, 0);
    for command in [
        Command::RepairDone,
        Command::RangeEvicted,
        Command::StateTransferTarget,
        Command::StateChunk,
    ] {
        for incoming in [0, INCARNATION - 1, INCARNATION + 1, INCARNATION] {
            let bus = Rc::new(IggyMessageBus::new(0));
            let sent = Rc::new(RefCell::new(Vec::new()));
            let captured = Rc::clone(&sent);
            bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
                captured.borrow_mut().push(frame);
                Ok(())
            }));
            crate::test_support::connect_replica_on(&bus, REPAIR_PRIMARY, 1);
            let (mut owner, _sender) = test_owner(&bus, None);
            owner.partition_consensus.replica_count = 3;
            let partitions = owner.plane.partitions();
            partitions.remove(&namespace).unwrap();
            let mut partition =
                repairing_replica(&bus, namespace, (REPAIR_BACKUP, 3), REPAIR_PRIMARY, 0, 0);
            partition.set_created_revision(INCARNATION);
            if matches!(command, Command::StateTransferTarget | Command::StateChunk) {
                partition.set_repair(None);
                partition
                    .consensus()
                    .set_state_transfer_stage(StateTransferStage::AwaitingTarget);
                if command == Command::StateChunk {
                    partition
                        .consensus()
                        .set_state_transfer_stage(StateTransferStage::Fetching);
                }
                partition.set_transfer(Some(PartitionTransferSession {
                    nonce: NONCE,
                    peer: REPAIR_PRIMARY,
                    commit_op: 0,
                    offer_view: 0,
                    artifacts: vec![TransferArtifact::Pending(ArtifactProgress {
                        entry: StateArtifact::for_bytes(
                            artifact_kind::CONSUMER_OFFSETS,
                            0,
                            PAYLOAD,
                        ),
                        buf: Vec::new(),
                    })],
                    target_accepted: command == Command::StateChunk,
                    hash_seals: false,
                    idle_ticks: IDLE_TICKS,
                    spill: None,
                    scan: None,
                    seed: None,
                    pulled_len: 0,
                    slot: partitions.transfer_slot(),
                }));
            }
            partitions.insert(namespace, partition);
            macro_rules! response {
                ($header:ty, $variant:ident $(, $field:ident = $value:expr)*) => {
                    MessageBag::$variant(Message::<$header>::new(size_of::<$header>()).transmute_header(|_, header: &mut $header| {
                        header.command = command;
                        header.size = u32::try_from(size_of::<$header>()).unwrap();
                        header.cluster = 1;
                        header.group = namespace.inner();
                        header.replica = REPAIR_PRIMARY;
                        header.partition_incarnation = incoming;
                        header.nonce = NONCE;
                        $(header.$field = $value;)*
                        header.seal();
                    }))
                };
            }
            let response = match command {
                Command::RepairDone | Command::RangeEvicted => {
                    response!(RepairRangeReplyHeader, RepairRangeReply, op = 2)
                }
                Command::StateTransferTarget => response!(
                    StateTransferTargetHeader,
                    StateTransferTarget,
                    unavailable_transient = 1
                ),
                Command::StateChunk => {
                    let size = size_of::<StateChunkHeader>() + 1;
                    let mut message = Message::<StateChunkHeader>::new(size);
                    message.as_mut_slice()[size_of::<StateChunkHeader>()] = PAYLOAD[0];
                    MessageBag::StateChunk(message.transmute_header(
                        |_, header: &mut StateChunkHeader| {
                            header.command = command;
                            header.size = u32::try_from(size).unwrap();
                            header.cluster = 1;
                            header.group = namespace.inner();
                            header.replica = REPAIR_PRIMARY;
                            header.partition_incarnation = incoming;
                            header.nonce = NONCE;
                            header.seal();
                        },
                    ))
                }
                _ => unreachable!(),
            };
            owner.on_message(response).await;
            let partition = partitions.get_by_ns(&namespace).unwrap();
            if incoming == INCARNATION {
                match command {
                    Command::RepairDone => assert!(partition.repair().is_none()),
                    Command::RangeEvicted => {
                        assert_eq!(partition.repair().unwrap().floor, Some(1));
                    }
                    Command::StateTransferTarget => assert!(partition.transfer().is_none()),
                    Command::StateChunk => assert_eq!(
                        partition.transfer().unwrap().artifacts[0]
                            .pending()
                            .unwrap()
                            .buf,
                        &PAYLOAD[..1]
                    ),
                    _ => unreachable!(),
                }
                for frame in sent.borrow().iter() {
                    assert_eq!(control_frame_incarnation(frame.as_slice()), INCARNATION);
                }
            } else {
                assert!(
                    sent.borrow().is_empty(),
                    "foreign {command:?} sent a follow-up"
                );
                if matches!(command, Command::RepairDone | Command::RangeEvicted) {
                    assert_eq!(partition.repair().unwrap().floor, None);
                } else {
                    let transfer = partition.transfer().unwrap();
                    assert_eq!(transfer.idle_ticks, IDLE_TICKS);
                    assert_eq!(transfer.artifacts[0].pending().unwrap().buf, [] as [u8; 0]);
                }
            }
        }
    }
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "a frame of any other command is one that the test did not expect, and fails it"
)]
fn control_frame_incarnation(frame: &[u8]) -> u64 {
    let message = Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame)).unwrap();
    let offset = match message.header().command {
        Command::Commit => HEADER_SIZE + std::mem::offset_of!(CommitEntry, partition_incarnation),
        Command::StartViewChange => {
            std::mem::offset_of!(StartViewChangeHeader, partition_incarnation)
        }
        Command::DoViewChange => {
            std::mem::offset_of!(DoViewChangeHeader, partition_incarnation)
        }
        Command::StartView => std::mem::offset_of!(StartViewHeader, partition_incarnation),
        Command::RequestStartView => {
            std::mem::offset_of!(RequestStartViewHeader, partition_incarnation)
        }
        Command::RequestPrepares => {
            std::mem::offset_of!(RequestPreparesHeader, partition_incarnation)
        }
        Command::RepairDone | Command::RangeEvicted => {
            std::mem::offset_of!(RepairRangeReplyHeader, partition_incarnation)
        }
        Command::RequestStateTransfer => {
            std::mem::offset_of!(RequestStateTransferHeader, partition_incarnation)
        }
        Command::StateTransferTarget => {
            std::mem::offset_of!(StateTransferTargetHeader, partition_incarnation)
        }
        Command::RequestStateChunk => {
            std::mem::offset_of!(RequestStateChunkHeader, partition_incarnation)
        }
        Command::StateChunk => std::mem::offset_of!(StateChunkHeader, partition_incarnation),
        command => panic!("unexpected control frame {command:?}"),
    };
    u64::from_le_bytes(frame[offset..offset + size_of::<u64>()].try_into().unwrap())
}

/// Incarnation of the groups that a [`serving_shard`] hosts.
const SERVED_INCARNATION: u64 = 7;

/// The replica that asks a [`serving_shard`] for every transfer.
const TRANSFER_REQUESTER: u8 = 1;

/// The node that a move adds in place of [`TRANSFER_REQUESTER`], at its
/// member index.
const INCOMING_NODE: u8 = 2;

/// Builds `namespace` at [`SERVED_INCARNATION`] as a two-member group
/// with [`TRANSFER_REQUESTER`] as its backup, in place of any copy: a
/// requester has to be a member of the group it pulls from.
fn serve_to_requester(owner: &IoTestShard, bus: &Rc<IggyMessageBus>, namespace: IggyNamespace) {
    let partitions = owner.plane.partitions();
    let _: Option<IggyPartition<Rc<IggyMessageBus>, HeldSuperblock>> =
        partitions.remove(&namespace);
    let consensus = VsrConsensus::new(
        1,
        0,
        TRANSFER_REQUESTER + 1,
        namespace.inner(),
        Rc::clone(bus),
        LocalPipeline::new(),
    );
    consensus.init();
    crate::test_support::grant_quorum_lease(&consensus, PlaneKind::Partitions);
    let mut partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(SEGMENT_BYTES),
    );
    partition.set_created_revision(SERVED_INCARNATION);
    partitions.insert(namespace, partition);
}

/// Commits write `op` of a [`serve_to_requester`] group once
/// [`TRANSFER_REQUESTER`] acks it.
async fn commit_acked_write(owner: &IoTestShard, namespace: IggyNamespace, op: u64) {
    commit_acked_request(owner, send_request(namespace, op)).await;
}

async fn commit_acked_request(owner: &IoTestShard, request: Message<RoutedRequestHeader>) {
    let partitions = owner.plane.partitions();
    let namespace = IggyNamespace::from_raw(request.header().group);
    let incarnation = partitions.get_by_ns(&namespace).unwrap().created_revision();
    let request = request.transmute_header(|old, header: &mut RoutedRequestHeader| {
        *header = old;
        header.partition_incarnation = incarnation;
    });
    let (reply, replied) = consensus::oneshot_channel();
    partitions.on_request_with_reply(request, Some(reply)).await;
    owner
        .process_loopback(&mut crate::router::LoopbackRound::default())
        .await;
    let prepare = partitions
        .get_by_ns(&namespace)
        .unwrap()
        .consensus()
        .pipeline_head_header()
        .expect("the write is pipelined");
    let ack = Message::<PrepareOkHeader>::new(size_of::<PrepareOkHeader>()).transmute_header(
        |_, ack: &mut PrepareOkHeader| {
            ack.command = Command::PrepareOk;
            ack.cluster = 1;
            ack.replica = TRANSFER_REQUESTER;
            ack.view = prepare.view;
            ack.op = prepare.op;
            ack.prepare_checksum = prepare.checksum;
            ack.operation = prepare.operation;
            ack.group = prepare.group;
            ack.size = u32::try_from(size_of::<PrepareOkHeader>()).unwrap();
            ack.seal();
        },
    );
    owner.on_message(MessageBag::PrepareOk(ack)).await;
    owner
        .process_loopback(&mut crate::router::LoopbackRound::default())
        .await;
    assert_eq!(replied.await.unwrap().header().status, 0);
}

/// A shard whose primaries of `namespaces` each hold one committed op in
/// segment files under `directory`. Its I/O owner pins their transfer
/// plans, so a transfer request parks until an I/O turn pins its plan.
async fn serving_shard(
    bus: &Rc<IggyMessageBus>,
    namespaces: &[IggyNamespace],
    directory: &Path,
) -> (IoTestShard, TaggedSender) {
    connect_replica_on(bus, TRANSFER_REQUESTER, 1);
    let (mut owner, sender) = test_owner(bus, None);
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let partitions = owner.plane.partitions();
    for namespace in namespaces {
        let directory = directory.join(namespace.inner().to_string());
        std::fs::create_dir(&directory).unwrap();
        serve_to_requester(&owner, bus, *namespace);
        let partition = partitions.get_mut_by_ns(namespace).unwrap();
        attach_segment_files(partition, &directory, false).await;
        commit_acked_write(&owner, *namespace, 1).await;
    }
    partitions.set_io_notifier(
        owner.partition_io.notifier(),
        owner.partition_io.limits.bytes_max(),
    );
    (owner, sender)
}

fn request_first_chunk(namespace: IggyNamespace, nonce: u128, len: u32) -> MessageBag {
    MessageBag::RequestStateChunk(
        Message::<RequestStateChunkHeader>::new(size_of::<RequestStateChunkHeader>())
            .transmute_header(|_, header: &mut RequestStateChunkHeader| {
                header.command = Command::RequestStateChunk;
                header.size = u32::try_from(size_of::<RequestStateChunkHeader>()).unwrap();
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = TRANSFER_REQUESTER;
                header.partition_incarnation = SERVED_INCARNATION;
                header.nonce = nonce;
                header.len = len;
                header.seal();
            }),
    )
}

/// A `RequestStateTransfer` for `namespace` from [`TRANSFER_REQUESTER`].
fn request_state_transfer(
    namespace: IggyNamespace,
    nonce: u128,
    partition_incarnation: u64,
) -> MessageBag {
    MessageBag::RequestStateTransfer(
        Message::<RequestStateTransferHeader>::new(size_of::<RequestStateTransferHeader>())
            .transmute_header(|_, header: &mut RequestStateTransferHeader| {
                header.command = Command::RequestStateTransfer;
                header.size = u32::try_from(size_of::<RequestStateTransferHeader>()).unwrap();
                header.cluster = 1;
                header.group = namespace.inner();
                header.replica = TRANSFER_REQUESTER;
                header.partition_incarnation = partition_incarnation;
                header.nonce = nonce;
                header.seal();
            }),
    )
}

/// `available` and `unavailable_transient` of a transfer target that
/// carries an offer.
const OFFERED: (u8, u8) = (1, 0);

/// `available` and `unavailable_transient` of a transient refusal.
const REFUSED: (u8, u8) = (0, 1);
/// `available` and `unavailable_transient` of an offer refused for its size.
const REFUSED_FOR_SIZE: (u8, u8) = (0, 0);
/// Ticks that a parked request waits for its plan pin at the default
/// repair-retry interval.
const PARKED_WAIT_TICKS: u32 =
    partitions::REPAIR_RETRY_TICKS / crate::PARKED_TRANSFER_REQUEST_WAIT_DIVISOR;

/// `(group, nonce, (available, unavailable_transient))` of each
/// `StateTransferTarget` that a bus forwarded.
type RecordedTargets = Rc<RefCell<Vec<(u64, u128, (u8, u8))>>>;

/// Records each `StateTransferTarget` that `bus` forwards.
fn record_transfer_targets(bus: &IggyMessageBus) -> RecordedTargets {
    let targets = Rc::new(RefCell::new(Vec::new()));
    let recorded = Rc::clone(&targets);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::StateTransferTarget {
            let target = Message::<StateTransferTargetHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            let header = target.header();
            recorded.borrow_mut().push((
                header.group,
                header.nonce,
                (header.available, header.unavailable_transient),
            ));
        }
        Ok(())
    }));
    targets
}

fn parked_nonce(owner: &IoTestShard, namespace: IggyNamespace) -> Option<u128> {
    owner
        .parked_partition_transfer_requests
        .borrow()
        .get(&(namespace.inner(), TransferPeer::Member(TRANSFER_REQUESTER)))
        .map(|parked| parked.header.nonce)
}

/// Runs I/O turns until the transfer plans of `namespaces` are pinned. A
/// pin waits for one flush, so it gets the [`REPLY_DEADLINE`] that these
/// tests give one write, also on a loaded host.
async fn pin_transfer_plans(owner: &IoTestShard, namespaces: &[IggyNamespace]) {
    let pinned = || {
        namespaces.iter().all(|namespace| {
            owner
                .plane
                .partitions()
                .get_by_ns(namespace)
                .is_some_and(IggyPartition::transfer_plan_pinned)
        })
    };
    let pin = async {
        while !pinned() {
            owner.service_partition_io().await;
            compio::time::sleep(TASK_POLL_INTERVAL).await;
        }
    };
    assert!(
        compio::time::timeout(REPLY_DEADLINE, Box::pin(pin))
            .await
            .is_ok(),
        "the I/O turns must pin every transfer plan"
    );
}

/// An offer above the bus cap goes out as a refusal, and nothing pulls it.
/// It must not stay registered, or it holds the transfer slot that the
/// next group needs.
#[compio::test]
async fn given_a_partition_offer_above_the_bus_cap_when_it_is_refused_should_leave_its_slot_to_the_next_group()
 {
    const NONCE: u128 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = one_transfer_slot_owner(&bus);
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let [oversized, fitting] = [0, 1].map(|partition_id| IggyNamespace::new(0, 0, partition_id));
    let directory = tempfile::tempdir().unwrap();
    let partitions = owner.plane.partitions();
    for namespace in [oversized, fitting] {
        let directory = directory.path().join(namespace.inner().to_string());
        std::fs::create_dir(&directory).unwrap();
        serve_to_requester(&owner, &bus, namespace);
        let partition = partitions.get_mut_by_ns(&namespace).unwrap();
        attach_segment_files(partition, &directory, false).await;
    }
    // The write gives its partition a segment artifact. The other partition
    // holds nothing, so its descriptor carries the offsets artifact alone,
    // and the cap is the size of that descriptor.
    commit_acked_write(&owner, oversized, 1).await;
    let offsets_alone = [StateArtifact::for_bytes(
        artifact_kind::CONSUMER_OFFSETS,
        0,
        &[],
    )];
    owner.set_bus_max_message_size(
        size_of::<StateTransferTargetHeader>()
            + consensus::encode_state_manifest(&offsets_alone).len(),
    );

    owner
        .on_message(request_state_transfer(oversized, NONCE, SERVED_INCARNATION))
        .await;
    assert_eq!(
        *targets.borrow(),
        [(oversized.inner(), NONCE, REFUSED_FOR_SIZE)],
        "the descriptor with a segment artifact must not fit the bus cap"
    );
    let registered = owner
        .state_transfer_offers
        .borrow()
        .contains_key(&(oversized.inner(), TransferPeer::Member(TRANSFER_REQUESTER)));
    owner
        .on_message(request_state_transfer(fitting, NONCE, SERVED_INCARNATION))
        .await;

    assert_eq!(
        (registered, targets.borrow().last().copied()),
        (false, Some((fitting.inner(), NONCE, OFFERED))),
        "(refused offer registered, answer to the next group)"
    );
}

/// No transfer follows an offer that went out as a refusal, so its
/// repair-tail lease serves nothing. A lease that stays keeps later writes
/// in repair memory until it expires.
#[compio::test]
async fn given_a_partition_offer_above_the_bus_cap_when_it_is_refused_should_release_its_repair_tail()
 {
    const NONCE: u128 = 1;
    const OPS: u64 = 8;
    const REPAIR_MEMORY_BYTES_MAX: usize = 64 * 1024;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner_with_repair_budgets(
        &bus,
        None,
        Some(Arc::new(partitions::RepairMemoryBudget::new(
            REPAIR_MEMORY_BYTES_MAX,
        ))),
        None,
    );
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    let partitions = owner.plane.partitions();
    serve_to_requester(&owner, &bus, namespace);
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    attach_segment_files(partition, directory.path(), false).await;
    let journal = &partition.log.journal().inner;
    journal.set_repair_retention(true);
    // A ring of one entry holds a lower op only for a lease.
    journal.set_ring_caps(1, u64::MAX);
    commit_acked_write(&owner, namespace, 1).await;
    // One header holds a refusal and no manifest.
    owner.set_bus_max_message_size(size_of::<StateTransferTargetHeader>());
    let partition = partitions.get_by_ns(&namespace).unwrap();
    let leased = || {
        partition.touch_transfer_tail(
            partitions::state_transfer::TransferPeer::Member(TRANSFER_REQUESTER),
            NONCE,
            owner.ticks(),
        )
    };
    assert!(
        !leased(),
        "without repair memory every lease check answers true"
    );

    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    let leased_after_refusal = leased();
    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;
    let leased_after_repeat = leased();
    for op in 2..=OPS {
        commit_acked_write(&owner, namespace, op).await;
    }
    let journal = &partition.log.journal().inner;
    journal.evict_prefix(usize::try_from(OPS).unwrap());

    // A build without a valid lease gets a transient refusal, so each
    // refusal for size shows that its request took a lease.
    assert_eq!(
        (
            targets.borrow().clone(),
            [leased_after_refusal, leased_after_repeat],
            journal.repair_retained_from(),
        ),
        (
            vec![(namespace.inner(), NONCE, REFUSED_FOR_SIZE); 2],
            [false; 2],
            Some(OPS),
        ),
        "(answer to the request and to its repeat, lease after each, oldest op held for repair)"
    );
}

/// A build that fails for good, such as one of a copy without a partition
/// directory, abandons the request. Nothing pulls after its refusal, so the
/// lease that the request took goes with its build slot, or it would keep
/// later writes in repair memory until it expires.
#[compio::test]
async fn given_a_transfer_request_when_its_offer_build_fails_for_good_should_release_its_lease() {
    const NONCE: u128 = 1;
    const REPAIR_MEMORY_BYTES_MAX: usize = 64 * 1024;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner_with_repair_budgets(
        &bus,
        None,
        Some(Arc::new(partitions::RepairMemoryBudget::new(
            REPAIR_MEMORY_BYTES_MAX,
        ))),
        None,
    );
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let namespace = IggyNamespace::new(0, 0, 0);
    serve_to_requester(&owner, &bus, namespace);
    let partitions = owner.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    let requester = TransferPeer::Member(TRANSFER_REQUESTER);
    assert!(
        !partition.touch_transfer_tail(requester, NONCE, owner.ticks()),
        "without repair memory every lease check answers true"
    );

    owner
        .on_message(request_state_transfer(namespace, NONCE, SERVED_INCARNATION))
        .await;

    assert_eq!(
        (
            targets.borrow().clone(),
            owner
                .partition_offer_builds
                .borrow()
                .contains_key(&namespace.inner()),
            partition.touch_transfer_tail(requester, NONCE, owner.ticks()),
        ),
        (vec![(namespace.inner(), NONCE, (0, 0))], false, false),
        "(answer to the request, build slot held, lease held)"
    );
}

/// A requester that asks again under a new nonce before it pulled a chunk
/// drops its offer, and a refusal of the new request then leaves the group
/// without a served offer. The expiry sweep releases an offer cache and a
/// repair-tail lease only for an entry that ages out, so the refusal must
/// release both, or the lease keeps later writes in repair memory.
#[compio::test]
async fn given_an_unpulled_offer_when_a_request_under_a_new_nonce_is_refused_should_release_its_cache_and_lease()
 {
    const FIRST_NONCE: u128 = 1;
    const NEXT_NONCE: u128 = 2;
    const REPAIR_MEMORY_BYTES_MAX: usize = 64 * 1024;
    let bus = Rc::new(IggyMessageBus::new(0));
    let targets = record_transfer_targets(&bus);
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner_with_repair_budgets(
        &bus,
        None,
        Some(Arc::new(partitions::RepairMemoryBudget::new(
            REPAIR_MEMORY_BYTES_MAX,
        ))),
        None,
    );
    owner.set_served_segment_cache_bytes_max(crate::PARTITION_ARTIFACT_LEN_DEFAULT);
    assert_eq!(owner.partition_transfer_admission_cap(), 1);
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let [served, waiting] = [0, 1].map(|partition_id| IggyNamespace::new(0, 0, partition_id));
    let directory = tempfile::tempdir().unwrap();
    serve_to_requester(&owner, &bus, served);
    let partition = owner.plane.partitions().get_mut_by_ns(&served).unwrap();
    attach_segment_files(partition, directory.path(), false).await;
    commit_acked_write(&owner, served, 1).await;
    owner
        .on_message(request_state_transfer(
            served,
            FIRST_NONCE,
            SERVED_INCARNATION,
        ))
        .await;
    let offer = owner
        .state_transfer_offers
        .borrow()
        .get(&(served.inner(), TransferPeer::Member(TRANSFER_REQUESTER)))
        .map(|entry| match &entry.offer {
            crate::ServedOffer::Partition(offer) => Rc::clone(offer),
            crate::ServedOffer::Metadata(_) => panic!("a partition offer was served"),
        })
        .expect("the first request is served");
    assert_eq!(
        Rc::strong_count(&offer),
        3,
        "the served entry and the partition's offer cache hold the offer"
    );
    let leased = || {
        owner
            .plane
            .partitions()
            .get_by_ns(&served)
            .unwrap()
            .touch_transfer_tail(
                TransferPeer::Member(TRANSFER_REQUESTER),
                FIRST_NONCE,
                owner.ticks(),
            )
    };
    assert!(leased(), "the first request leases the repair tail");
    // Another group waits for the one slot, so the next request is refused.
    owner
        .partition_transfer_waiters
        .borrow_mut()
        .push((waiting.inner(), 0));

    owner
        .on_message(request_state_transfer(
            served,
            NEXT_NONCE,
            SERVED_INCARNATION,
        ))
        .await;

    assert_eq!(
        *targets.borrow(),
        [
            (served.inner(), FIRST_NONCE, OFFERED),
            (served.inner(), NEXT_NONCE, REFUSED)
        ]
    );
    assert_eq!(
        Rc::strong_count(&offer),
        1,
        "the partition still caches the offer that nothing serves"
    );
    assert!(
        !leased(),
        "the discarded nonce still leases the repair tail"
    );
}

#[compio::test]
async fn given_an_unpulled_offer_when_a_request_under_a_new_nonce_waits_out_a_view_change_should_release_its_lease()
 {
    const FIRST_NONCE: u128 = 1;
    const NEXT_NONCE: u128 = 2;
    const REPAIR_MEMORY_BYTES_MAX: usize = 64 * 1024;
    let bus = Rc::new(IggyMessageBus::new(0));
    let _targets = record_transfer_targets(&bus);
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner_with_repair_budgets(
        &bus,
        None,
        Some(Arc::new(partitions::RepairMemoryBudget::new(
            REPAIR_MEMORY_BYTES_MAX,
        ))),
        None,
    );
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let served = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    serve_to_requester(&owner, &bus, served);
    let partition = owner.plane.partitions().get_mut_by_ns(&served).unwrap();
    attach_segment_files(partition, directory.path(), false).await;
    commit_acked_write(&owner, served, 1).await;
    owner
        .on_message(request_state_transfer(
            served,
            FIRST_NONCE,
            SERVED_INCARNATION,
        ))
        .await;
    let partition = owner.plane.partitions().get_mut_by_ns(&served).unwrap();
    partition.defer_view_transition(view_control_message(
        served,
        Command::StartViewChange,
        1,
        TRANSFER_REQUESTER,
    ));
    assert!(!partition.serves_state_transfer());
    let leased = || {
        owner
            .plane
            .partitions()
            .get_by_ns(&served)
            .unwrap()
            .touch_transfer_tail(
                TransferPeer::Member(TRANSFER_REQUESTER),
                FIRST_NONCE,
                owner.ticks(),
            )
    };
    assert!(leased(), "the first request leases the repair tail");

    owner
        .on_message(request_state_transfer(
            served,
            NEXT_NONCE,
            SERVED_INCARNATION,
        ))
        .await;

    assert!(
        owner
            .state_transfer_offers
            .borrow()
            .get(&(served.inner(), TransferPeer::Member(TRANSFER_REQUESTER)))
            .is_none(),
        "the request under the new nonce discards the unpulled offer"
    );
    assert!(
        !leased(),
        "the discarded nonce still leases the repair tail"
    );
}

#[compio::test]
async fn given_a_lost_offer_descriptor_when_the_donor_answers_the_retry_in_a_later_view_should_stamp_the_first_view()
 {
    const NONCE: u128 = 1;
    // A primary that hears its quorum refuses a lone vote for the next view.
    const NEXT_VIEW: u32 = 2;
    let bus = Rc::new(IggyMessageBus::new(0));
    let views = Rc::new(RefCell::new(Vec::new()));
    let recorded = Rc::clone(&views);
    bus.set_replica_forward_fn(Box::new(move |_, _, frame| {
        let message =
            Message::<GenericHeader>::try_from(Owned::copy_from_slice(frame.as_slice())).unwrap();
        if message.header().command == Command::StateTransferTarget {
            let target = Message::<StateTransferTargetHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .unwrap();
            recorded
                .borrow_mut()
                .push((target.header().available, target.header().view));
        }
        Ok(())
    }));
    connect_replica_on(&bus, TRANSFER_REQUESTER, 1);
    let (mut owner, _sender) = test_owner(&bus, None);
    owner.partition_consensus.replica_count = TRANSFER_REQUESTER + 1;
    let served = IggyNamespace::new(0, 0, 0);
    let directory = tempfile::tempdir().unwrap();
    serve_to_requester(&owner, &bus, served);
    let partition = owner.plane.partitions().get_mut_by_ns(&served).unwrap();
    attach_segment_files(partition, directory.path(), false).await;
    commit_acked_write(&owner, served, 1).await;
    owner
        .on_message(request_state_transfer(served, NONCE, SERVED_INCARNATION))
        .await;
    let vote = Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
        .transmute_header(|_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.size = u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
            header.cluster = 1;
            header.group = served.inner();
            header.partition_incarnation = SERVED_INCARNATION;
            header.replica = TRANSFER_REQUESTER;
            header.view = NEXT_VIEW;
            header.seal();
        });
    owner.on_message(MessageBag::StartViewChange(vote)).await;
    let view = || {
        owner
            .plane
            .partitions()
            .get_by_ns(&served)
            .unwrap()
            .consensus()
            .view()
    };
    assert_eq!(view(), NEXT_VIEW);

    // The requester lost the first descriptor and asks again under its nonce.
    owner
        .on_message(request_state_transfer(served, NONCE, SERVED_INCARNATION))
        .await;

    assert_eq!(
        *views.borrow(),
        [(1, 0), (1, 0)],
        "(available, view) per descriptor: a repeat of the offer stamps the view that built it"
    );
}
