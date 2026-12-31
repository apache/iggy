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
use crate::router::COOPERATIVE_EVENT_BUDGET;
use server_common::disk_io::DiskIo;
use server_common::poll::IMMEDIATE_REPLY_BYTES;
use std::time::Duration;

/// A replica applies the delete fence from its partition log, and its metadata
/// can apply the delete later. Until then that metadata authorizes reads of the
/// old incarnation, on a backup or on a primary elected after the fence. The
/// partition refuses them before reading, and refuses a read captured before
/// the fence when it completes.
#[compio::test]
async fn given_deleted_history_when_metadata_still_lists_the_partition_should_refuse_every_poll() {
    const CLIENT: u128 = 41;
    const USER: u32 = 7;
    const DELETE_METADATA_OP: u64 = 10;
    let namespace = IggyNamespace::new(0, 0, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (partition, config) = partition_with_messages(&bus, namespace, &["message"]).await;
    let created_revision = partition.created_revision();
    let mut topic = Topic::default();
    topic.partitions.push(Partition::new(
        0,
        namespace.inner(),
        IggyTimestamp::default(),
        created_revision,
        0,
    ));
    let mut stream = Stream::default();
    stream.topics.insert(topic);
    let mut inner = StreamsInner::default();
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    let metadata = PollTestMetadata::new((Users::default(), (inner.into(), ())));
    let (owner, _owner_sender) = owner_with_metadata(&bus, config.clone(), namespace, metadata);
    owner.shards_table.insert(
        namespace,
        PartitionLocation::new(ShardId::new(0), created_revision),
    );
    let partitions = owner.plane.partitions();
    partitions.insert(namespace, partition);
    let mut table = ClientTable::new(1);
    let registration = PrepareHeader {
        client: CLIENT,
        user_id: USER,
        operation: Operation::Register,
        op: 1,
        ..Default::default()
    };
    table
        .commit_register(
            CLIENT,
            USER,
            [0x5a; 32],
            build_reply_message_with(&registration, 0, |_| {}),
        )
        .unwrap();
    let streams = owner.plane.metadata().mux_stm.streams();
    let consumer = PollingConsumer::Consumer(USER as usize, 0);
    let first = |auto_commit| PollingArgs::new(PollingStrategy::first(), 1, auto_commit);

    let (late_reply, late_replies) = channel(1);
    let late = owner
        .poll_completions
        .try_reserve(namespace, late_reply, None)
        .expect("reserve the read before the fence");
    let late_result = partitions
        .build_poll_snapshot(&namespace, consumer, &first(false))
        .expect("the partition holds a message")
        .execute_resident();
    let fence_op = delete_history(
        partitions
            .get_mut_by_ns(&namespace)
            .expect("partition exists"),
        &config,
        DELETE_METADATA_OP,
    )
    .await;
    late.complete(late_result).await;
    let completion = owner
        .poll_completions
        .try_recv()
        .expect("the late read reached its owner");
    owner.on_poll_completed(*completion).await;
    let reply = late_replies.try_recv();
    assert!(
        matches!(
            reply,
            Ok(PartitionReadReply::Rejected(IggyError::HistoryUnavailable))
        ),
        "a read captured before the fence must not return the deleted history, got {reply:?}"
    );

    for disk in [false, true] {
        if disk {
            partitions
                .with_partition(&namespace, |partition| {
                    partition.log.journal().inner.evict_prefix(1);
                })
                .expect("partition exists");
            assert!(
                partitions
                    .build_poll_snapshot(&namespace, consumer, &first(false))
                    .expect("partition exists")
                    .needs_off_pump_io()
            );
        }
        for auto_commit in [false, true] {
            let metadata = streams
                .poll_metadata(namespace, None, CLIENT)
                .expect("metadata still lists the partition");
            let reads = [
                (
                    "Poll",
                    PartitionRead::Poll {
                        consumer,
                        args: first(auto_commit),
                        metadata: Some(metadata),
                    },
                ),
                (
                    "PollOnPrimary",
                    PartitionRead::PollOnPrimary {
                        consumer,
                        args: first(auto_commit),
                        attachment: ConsumerAttachment {
                            session: table.attach_session(CLIENT, 1, USER).unwrap(),
                            metadata,
                        },
                    },
                ),
                (
                    "ConsumerOffsetOnPrimary",
                    PartitionRead::ConsumerOffsetOnPrimary {
                        consumer: Some(consumer),
                        metadata,
                    },
                ),
                (
                    "MissingGroupOffsetOnPrimary",
                    PartitionRead::ConsumerOffsetOnPrimary {
                        consumer: None,
                        metadata,
                    },
                ),
                (
                    "ExternalGroupOffsetOnPrimary",
                    PartitionRead::ExternalGroupOffsetOnPrimary {
                        group: ExternalGroupRead::Group(1),
                        metadata,
                    },
                ),
            ];
            for (shape, read) in reads {
                let (reply, replies) = channel(1);
                owner.on_partition_read(namespace, read, reply, None).await;
                let reply = replies.try_recv();
                assert!(
                    matches!(
                        reply,
                        Ok(PartitionReadReply::Rejected(IggyError::HistoryUnavailable))
                    ),
                    "{shape}, disk {disk}, auto_commit {auto_commit}: the read must be refused \
                     before reading, got {reply:?}"
                );
            }
        }
    }
    let (stored, _) = partitions
        .consumer_offset_read(&namespace, consumer)
        .expect("partition exists");
    assert_eq!(stored, None);
    partitions
        .with_partition(&namespace, |partition| {
            let consensus = partition.consensus();
            assert_eq!(consensus.sequencer().current_sequence(), fence_op);
            assert!(consensus.pipeline_is_empty());
            assert_eq!(consensus.request_queue_len(), 0);
        })
        .expect("partition exists");
}

#[compio::test]
async fn given_queued_offset_write_when_parent_or_history_changes_should_fence_admission() {
    const PARENT: u128 = 41;
    const DATA_CLIENT: u128 = PARENT;
    const USER: u32 = 7;
    const GROUP: u64 = 7;
    const OWNER_OP: u64 = 10;
    #[derive(Clone, Copy, Debug)]
    enum Change {
        None,
        PendingRevocation,
        Logout,
        SessionReplacement,
        Leave,
        Delete,
        Replaced,
        Unmaterialized,
        Materialized,
        LogoutWhileParked,
    }
    for change in [
        Change::None,
        Change::PendingRevocation,
        Change::Logout,
        Change::SessionReplacement,
        Change::Leave,
        Change::Delete,
        Change::Replaced,
        Change::Unmaterialized,
        Change::Materialized,
        Change::LogoutWhileParked,
    ] {
        let namespace = IggyNamespace::new(0, 0, 1);
        let bus = Rc::new(IggyMessageBus::new(0));
        let (mut partition, config) = partition_with_messages(&bus, namespace, &["message"]).await;
        let mut inner = StreamsInner::default();
        let mut stream = Stream::default();
        let mut topic = Topic::default();
        for partition_id in [0, 1] {
            let namespace = IggyNamespace::new(0, 0, partition_id);
            topic.partitions.push(Partition::new(
                partition_id,
                namespace.inner(),
                IggyTimestamp::default(),
                1,
                0,
            ));
        }
        let mut group = ConsumerGroup::new(GROUP, Arc::from("offset-group"));
        let mut member = ConsumerGroupMember::new(0, PARENT);
        member.session = Some(1);
        group.members.insert(member);
        group.rebalance_members(&topic.partitions, OWNER_OP, 1);
        for partition_id in [0, 1] {
            let assignment = &group.assignments[&partition_id];
            let pending = assignment.pending.unwrap();
            let installation = InstallConsumerGroupOwnerRequest {
                incarnation: assignment.incarnation,
                group_id: GROUP,
                owner: pending.owner,
                metadata_op: pending.metadata_op,
            };
            let op = if partition_id == 1 {
                install_group_owner(&mut partition, &config, installation).await
            } else {
                2
            };
            assert!(group.complete_revocation(partition_id, &installation, op));
        }
        if matches!(change, Change::PendingRevocation) {
            let mut member = ConsumerGroupMember::new(1, PARENT + 1);
            member.session = Some(2);
            group.members.insert(member);
            group.rebalance_members(&topic.partitions, 11, 2);
            assert!(group.assignments[&1].pending.is_some());
        }
        topic.consumer_groups.insert(GROUP, Box::new(group));
        stream.topics.insert(topic);
        inner.items.insert(Arc::new(stream), WITHOUT_OP);
        inner.recompute_consumer_group_metadata();
        let metadata = PollTestMetadata::new((Users::default(), (inner.into(), ())));
        let (owner, _sender) = owner_with_metadata(&bus, config.clone(), namespace, metadata);
        owner
            .shards_table
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 1));
        let partitions = owner.plane.partitions();
        partitions.insert(namespace, partition);
        let mut table = ClientTable::new(1);
        let mut registration = PrepareHeader {
            client: PARENT,
            user_id: USER,
            operation: Operation::Register,
            op: 1,
            ..Default::default()
        };
        table
            .commit_register(
                PARENT,
                USER,
                [0x5a; 32],
                build_reply_message_with(&registration, 0, |_| {}),
            )
            .unwrap();
        let streams = owner.plane.metadata().mux_stm.streams();
        if matches!(change, Change::PendingRevocation) {
            assert!(
                streams
                    .poll_metadata(namespace, Some(GROUP), PARENT)
                    .is_none()
            );
        }
        let attachment = ConsumerAttachment {
            session: table.attach_session(PARENT, registration.op, USER).unwrap(),
            metadata: streams
                .consumer_offset_metadata(namespace, Some(GROUP), PARENT)
                .unwrap(),
        };
        let body = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer_group(WireIdentifier::numeric(
                u32::try_from(GROUP).unwrap(),
            )),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(1),
            offset: 0,
            ack: AckLevel::Quorum,
        }
        .to_bytes();
        let size = size_of::<RoutedRequestHeader>() + body.len();
        let mut request = Message::<RoutedRequestHeader>::new(size);
        request.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&body);
        let request = request.transmute_header::<RoutedRequestHeader>(|_, header| {
            *header = RoutedRequestHeader {
                command: Command::Request,
                operation: Operation::StoreConsumerOffset,
                size: u32::try_from(size).unwrap(),
                cluster: 1,
                group: namespace.inner(),
                client: DATA_CLIENT,
                partition_incarnation: 1,
                owner_generation: OWNER_OP,
                metadata_watermark: OWNER_OP,
                user_id: USER,
                session: 1,
                request: 1,
                ..Default::default()
            }
        });
        let ticket = owner
            .partition_submit_attached(namespace, request, Some(attachment))
            .unwrap();
        match change {
            Change::None
            | Change::PendingRevocation
            | Change::Unmaterialized
            | Change::Materialized
            | Change::LogoutWhileParked => {}
            Change::Logout => {
                table.end_session(PARENT, USER, table.get_epoch(PARENT).unwrap(), 100);
            }
            Change::SessionReplacement => {
                assert!(table.end_session(PARENT, USER, registration.op, registration.op + 1));
                assert_eq!(table.finalize_sessions_through(registration.op + 1), 1);
                registration.op += 1;
                table
                    .commit_register(
                        PARENT,
                        USER,
                        [0x5a; 32],
                        build_reply_message_with(&registration, 0, |_| {}),
                    )
                    .unwrap();
            }
            Change::Leave => {
                streams.remove_consumer_group_member(PARENT, IggyTimestamp::default(), 0, None);
            }
            Change::Delete => apply_poll_metadata(
                &owner,
                Operation::DeleteTopic,
                DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                }
                .to_bytes(),
            ),
            Change::Replaced => {
                owner
                    .shards_table
                    .insert(namespace, PartitionLocation::new(ShardId::new(0), 2));
            }
        }
        let parked = matches!(
            change,
            Change::Unmaterialized | Change::Materialized | Change::LogoutWhileParked
        );
        let removed_partition = parked.then(|| partitions.remove(&namespace).unwrap());
        let (_stop, stop) = channel(1);
        let pump = owner.run_message_pump(stop, Arc::new(AtomicBool::new(false)));
        futures::pin_mut!(pump);
        assert!(futures::poll!(pump.as_mut()).is_pending());
        if parked {
            assert_eq!(owner.parked_frame_count(namespace), 1, "{change:?}");
            if matches!(change, Change::Unmaterialized) {
                for _ in 0..=crate::MAX_PARKED_PASSES {
                    owner.age_parked_partition_frames(namespace);
                }
                assert_eq!(owner.parked_frame_count(namespace), 0);
            } else {
                if matches!(change, Change::LogoutWhileParked) {
                    assert!(table.end_session(PARENT, USER, registration.op, 100));
                }
                partitions.insert(namespace, removed_partition.unwrap());
                assert!(owner.redispatch_parked_frames(namespace, 1));
                assert!(futures::poll!(pump.as_mut()).is_pending());
            }
        }
        let admitted = matches!(
            change,
            Change::None | Change::PendingRevocation | Change::Materialized
        );
        if let Some(partition) = partitions.get_mut_by_ns(&namespace) {
            assert_eq!(
                partition.consensus().sequencer().current_sequence(),
                if admitted { 3 } else { 2 },
                "{change:?}"
            );
            if admitted {
                partition.consensus().advance_commit_max(3);
                partition.commit_journal(&config).await;
            }
        }
        let futures::future::Either::Left((reply, _)) = futures::future::select(
            Box::pin(owner.await_partition_submit(ticket)),
            pump.as_mut(),
        )
        .await
        else {
            panic!("pump stopped before the admitted offset write completed");
        };
        let reply = reply.unwrap().try_into_typed::<ReplyHeader>().unwrap();
        let header = reply.header();
        let status = if admitted {
            0
        } else if matches!(
            change,
            Change::Logout | Change::SessionReplacement | Change::LogoutWhileParked
        ) {
            IggyError::StaleClient.as_code()
        } else {
            IggyError::TransientNotAccepted.as_code()
        };
        assert_eq!(header.status, status, "{change:?}");
        assert_eq!(
            header.client, DATA_CLIENT,
            "the parent must not replace the write's deduplication identity"
        );
        if !matches!(change, Change::Unmaterialized) {
            assert_eq!(
                partitions.group_offset_state(&namespace, GROUP).unwrap().1,
                admitted.then_some(0),
                "{change:?}"
            );
        }
    }
}

/// Replacement can reuse every message offset from the old history. The pump
/// must reject the old completion by history, then accept a fresh completion
/// through the same completion lane without inheriting stale group progress.
#[compio::test]
async fn given_pending_group_read_when_partition_is_replaced_should_reject_stale_completion_through_owner_pump()
 {
    let namespace = IggyNamespace::new(1, 1, 0);
    let group_id = 7;
    let consumer = PollingConsumer::ConsumerGroup(
        usize::try_from(group_id).expect("group id fits the consumer key"),
        0,
    );
    let bus = Rc::new(IggyMessageBus::new(0));
    let old_payloads = ["old zero", "old one", "old two"];
    let (mut old_partition, config) = partition_with_messages(&bus, namespace, &old_payloads).await;
    install_test_group_owner(&mut old_partition, &config, group_id).await;
    let (owner, _owner_sender) = owner_with_inbox(&bus, config, namespace);
    let partitions = owner.plane.partitions();
    partitions.insert(namespace, old_partition);
    let poll_args = PollingArgs::new(PollingStrategy::offset(0), 3, true);

    // Read the committed old batch but hold its result before owner acceptance.
    // Resident bytes make the release ordering explicit without disk timing.
    let (stale_reply_sender, stale_replies) = channel(1);
    let old_completion = owner
        .poll_completions
        .try_reserve(namespace, stale_reply_sender, None)
        .expect("reserve the old read before executing it");
    let old_plan = partitions
        .build_poll_snapshot(&namespace, consumer, &poll_args)
        .expect("old partition has a read snapshot");
    assert!(!old_plan.needs_off_pump_io());
    let delayed_result = old_plan.execute_resident();

    // Reuse offsets 0 through 2 in a different history. Checking only that the
    // old offset fits the current partition would wrongly accept this result.
    // The pump has not started, so no partition borrow can span replacement.
    let fresh_payloads = ["fresh zero", "fresh one", "fresh two"];
    let (mut replacement, replacement_config) =
        partition_with_messages_at_revision(&bus, namespace, &fresh_payloads, 2).await;
    install_test_group_owner(&mut replacement, &replacement_config, group_id).await;
    drop(
        partitions
            .remove(&namespace)
            .expect("remove the old history"),
    );
    partitions.insert(namespace, replacement);
    let (last_polled, committed) = partitions.group_offset_state(&namespace, group_id).unwrap();
    assert_eq!(last_polled, None);
    assert_eq!(committed, None);

    // Keep stop open and drive the real pump only after each completion is
    // queued. Dropping the pump at the end avoids an unrelated shutdown flush.
    let (_stop_sender, stop_receiver) = channel(1);
    let pump = owner.run_message_pump(stop_receiver, Arc::new(AtomicBool::new(false)));
    futures::pin_mut!(pump);
    old_completion.complete(delayed_result).await;
    assert_eq!(
        owner.poll_completion_inbox_len(),
        1,
        "stale result is queued for owner validation"
    );
    assert!(
        matches!(
            stale_replies.try_recv(),
            Err(crossfire::TryRecvError::Empty)
        ),
        "the sender must leave rejection to the owner"
    );
    assert!(futures::poll!(pump.as_mut()).is_pending());
    let stale_reply = stale_replies
        .try_recv()
        .expect("owner processed the stale completion");

    // Check both offsets before a fresh read can hide a stale update. These
    // assertions also expose nonempty stale admission if the history check fails.
    let (last_polled, committed) = partitions.group_offset_state(&namespace, group_id).unwrap();
    assert_eq!(
        last_polled, None,
        "stale completion must not restore the group's last polled offset"
    );
    assert_eq!(
        committed, None,
        "stale completion must not admit an automatic commit"
    );
    assert!(
        matches!(
            stale_reply,
            PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
        ),
        "old history must be rejected, got {stale_reply:?}"
    );

    // A fresh result takes the same completion lane and pump. Distinct
    // payloads prove the reply belongs to the replacement at the reused offsets.
    let (fresh_reply_sender, fresh_replies) = channel(1);
    let fresh_completion = owner
        .poll_completions
        .try_reserve(namespace, fresh_reply_sender, None)
        .expect("reserve the fresh read before executing it");
    let fresh_plan = partitions
        .build_poll_snapshot(&namespace, consumer, &poll_args)
        .expect("replacement has a read snapshot");
    assert!(!fresh_plan.needs_off_pump_io());
    let fresh_result = fresh_plan.execute_resident();
    fresh_completion.complete(fresh_result).await;
    assert_eq!(
        owner.poll_completion_inbox_len(),
        1,
        "fresh result uses the same completion lane"
    );
    assert!(
        matches!(
            fresh_replies.try_recv(),
            Err(crossfire::TryRecvError::Empty)
        ),
        "the sender must leave success to the owner"
    );
    assert!(futures::poll!(pump.as_mut()).is_pending());
    let PartitionReadReply::Poll {
        fragments,
        current_offset,
        ..
    } = fresh_replies
        .try_recv()
        .expect("owner processed the fresh completion")
    else {
        panic!("fresh history should produce a successful poll reply");
    };
    assert_eq!(current_offset, 2);
    let bytes: Vec<u8> = fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect();
    let batch = decode_batch_slice(&bytes).expect("decode the fresh batch");
    let offsets: Vec<u64> = batch
        .iter()
        .map(|message| batch.header.base_offset + u64::from(message.header.offset_delta))
        .collect();
    let payloads: Vec<&[u8]> = batch.iter().map(|message| message.payload).collect();
    assert_eq!(offsets, vec![0, 1, 2]);
    assert_eq!(payloads, fresh_payloads.map(str::as_bytes));
    let (last_polled, committed) = partitions.group_offset_state(&namespace, group_id).unwrap();
    assert_eq!(last_polled, Some(2));
    assert_eq!(
        committed,
        Some(2),
        "fresh acceptance advances the stored offset locally"
    );
}

/// A full ordinary inbox must not refuse a completed read. Interleaving offset
/// queries with two reads also proves neither lane drains its whole backlog
/// before giving the other lane a turn.
#[compio::test]
async fn given_full_owner_inbox_when_reserved_reads_complete_should_interleave_both_lanes() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let group_id = 7;
    let consumer = PollingConsumer::ConsumerGroup(
        usize::try_from(group_id).expect("group id fits the consumer key"),
        0,
    );
    let bus = Rc::new(IggyMessageBus::new(0));
    let payloads = ["first completion", "second completion"];
    let (mut partition, config) = partition_with_messages(&bus, namespace, &payloads).await;
    install_test_group_owner(&mut partition, &config, group_id).await;
    let (owner, owner_sender) = owner_with_inbox(&bus, config, namespace);
    let partitions = owner.plane.partitions();
    partitions.insert(namespace, partition);
    let mut delayed_reads = Vec::new();
    let mut poll_replies = Vec::new();

    // Reserve both reads before executing them. Each nonempty result advances
    // the same group's progress by one offset, making acceptance order visible.
    for offset in [0, 1] {
        let (reply_sender, replies) = channel(1);
        let completion = owner
            .poll_completions
            .try_reserve(namespace, reply_sender, None)
            .expect("reserve completion capacity before reading");
        let plan = partitions
            .build_poll_snapshot(
                &namespace,
                consumer,
                &PollingArgs::new(PollingStrategy::offset(offset), 1, false),
            )
            .expect("fixture partition has a read snapshot");
        assert!(!plan.needs_off_pump_io());
        delayed_reads.push((completion, plan.execute_resident()));
        poll_replies.push(replies);
    }

    // The fixture's ordinary inbox has two slots. These queries fill it before
    // either completed read is returned, reproducing the former refusal path.
    let mut progress_replies = Vec::new();
    for _ in 0..2 {
        let (reply, replies) = channel(1);
        assert!(
            owner_sender
                .try_send(ShardFrame::lifecycle(LifecycleFrame::PartitionRead {
                    namespace,
                    read: PartitionRead::GroupOffsetState { group_id },
                    reply,
                    hold: None,
                }))
                .is_ok()
        );
        progress_replies.push(replies);
    }
    assert!(matches!(
        owner_sender.try_send(ShardFrame::lifecycle(LifecycleFrame::ReconcileApply)),
        Err(crossfire::TrySendError::Full(_))
    ));
    for (completion, result) in delayed_reads {
        completion.complete(result).await;
    }
    assert_eq!(owner.inbox_len(), 2, "ordinary work remains queued");
    assert_eq!(owner.poll_completion_inbox_len(), 2);
    assert_eq!(owner.metrics().frame_drops_value(), 0);
    for replies in &poll_replies {
        assert!(matches!(
            replies.try_recv(),
            Err(crossfire::TryRecvError::Empty)
        ));
    }

    let (_stop_sender, stop_receiver) = channel(1);
    let pump = owner.run_message_pump(stop_receiver, Arc::new(AtomicBool::new(false)));
    futures::pin_mut!(pump);
    assert!(futures::poll!(pump.as_mut()).is_pending());

    // The first query runs before either read is accepted. The second runs
    // after exactly one acceptance: each lane yields while the other has work.
    for (replies, expected_last_polled) in progress_replies.iter().zip([None, Some(0)]) {
        let PartitionReadReply::GroupOffsetState {
            last_polled,
            committed,
        } = replies.try_recv().expect("ordinary query was processed")
        else {
            panic!("expected the group's progress at this pump turn");
        };
        assert_eq!(last_polled, expected_last_polled);
        assert_eq!(committed, None, "automatic commits were disabled");
    }

    // Both accepted results contain their requested message, so an empty read
    // or an early rejection cannot make the progress observations pass.
    for (expected_offset, replies) in poll_replies.iter().enumerate() {
        let PartitionReadReply::Poll { fragments, .. } = replies
            .try_recv()
            .expect("completed read reached its caller")
        else {
            panic!("a full ordinary inbox must not reject a reserved completion");
        };
        let bytes: Vec<u8> = fragments
            .iter()
            .flat_map(|fragment| fragment.as_slice().iter().copied())
            .collect();
        let batch = decode_batch_slice(&bytes).expect("decode the completed read");
        let offsets: Vec<u64> = batch
            .iter()
            .map(|message| batch.header.base_offset + u64::from(message.header.offset_delta))
            .collect();
        let returned_payloads: Vec<&[u8]> = batch.iter().map(|message| message.payload).collect();
        assert_eq!(offsets, vec![expected_offset as u64]);
        assert_eq!(
            returned_payloads,
            vec![payloads[expected_offset].as_bytes()]
        );
    }
    let (last_polled, committed) = partitions.group_offset_state(&namespace, group_id).unwrap();
    assert_eq!(last_polled, Some(1));
    assert_eq!(committed, None);
    assert_eq!(owner.inbox_len(), 0);
    assert_eq!(owner.poll_completion_inbox_len(), 0);
}

#[compio::test]
async fn given_owner_processed_completion_when_shutdown_arrives_should_wake_and_drain_queued_completion()
 {
    let namespace = IggyNamespace::new(1, 1, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (partition, config) = partition_with_messages(&bus, namespace, &["message"]).await;
    let (owner, _owner_sender) = owner_with_inbox(&bus, config, namespace);
    owner.plane.partitions().insert(namespace, partition);
    let (stop_sender, stop_receiver) = channel(1);
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    let wake_observer = Arc::new(PumpWakeObserver::default());
    let waker = Arc::clone(&wake_observer).into();
    let mut context = Context::from_waker(&waker);
    let pump = owner.run_message_pump(stop_receiver, Arc::clone(&shutdown_flag));
    futures::pin_mut!(pump);

    // Processing a completion advances the pump into another wait. Shutdown
    // must still wake it after a completion branch has already won.
    let first_reply = queue_resident_poll(&owner, namespace).await;
    assert!(pump.as_mut().poll(&mut context).is_pending());
    assert_single_message_reply(&first_reply);
    wake_observer.notified.store(false, Ordering::Relaxed);
    stop_sender.try_send(()).expect("signal shutdown");
    assert!(wake_observer.notified.load(Ordering::Relaxed));

    // Both shutdown and a completion are ready before the pump resumes.
    // Graceful shutdown must drain the completion before the final flush.
    let queued_reply = queue_resident_poll(&owner, namespace).await;
    assert!(matches!(
        pump.as_mut().poll(&mut context),
        Poll::Ready(None)
    ));
    assert_single_message_reply(&queued_reply);
    assert_eq!(owner.inbox_len(), 0);
    assert_eq!(owner.poll_completion_inbox_len(), 0);
    assert!(!shutdown_flag.load(Ordering::Relaxed));
}

#[compio::test]
async fn given_owner_processed_completion_when_shutdown_sender_drops_should_wake_and_stop() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (partition, config) = partition_with_messages(&bus, namespace, &["message"]).await;
    let (owner, _owner_sender) = owner_with_inbox(&bus, config, namespace);
    owner.plane.partitions().insert(namespace, partition);
    let (stop_sender, stop_receiver) = channel(1);
    let shutdown_flag = Arc::new(AtomicBool::new(false));
    let wake_observer = Arc::new(PumpWakeObserver::default());
    let waker = Arc::clone(&wake_observer).into();
    let mut context = Context::from_waker(&waker);
    let pump = owner.run_message_pump(stop_receiver, Arc::clone(&shutdown_flag));
    futures::pin_mut!(pump);

    let reply = queue_resident_poll(&owner, namespace).await;
    assert!(pump.as_mut().poll(&mut context).is_pending());
    assert_single_message_reply(&reply);

    // Losing the final shutdown sender must wake an otherwise idle owner;
    // manually polling to completion alone would miss a lost notification.
    wake_observer.notified.store(false, Ordering::Relaxed);
    drop(stop_sender);
    assert!(wake_observer.notified.load(Ordering::Relaxed));
    assert!(matches!(
        pump.as_mut().poll(&mut context),
        Poll::Ready(None)
    ));
    assert_eq!(owner.inbox_len(), 0);
    assert_eq!(owner.poll_completion_inbox_len(), 0);
    assert!(!shutdown_flag.load(Ordering::Relaxed));
}

#[compio::test]
async fn given_parked_pump_when_shutdown_and_main_are_ready_should_stop_before_draining() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (partition, config) = partition_with_messages(&bus, namespace, &["message"]).await;
    let (owner, sender) = owner_with_inbox(&bus, config, namespace);
    owner.plane.partitions().insert(namespace, partition);
    let (stop, receiver) = channel(1);
    let pump = owner.run_message_pump(receiver, Arc::new(AtomicBool::new(false)));
    futures::pin_mut!(pump);

    let first = Arc::new(PumpWakeObserver::default());
    let latest = Arc::new(PumpWakeObserver::default());
    for observer in [&first, &latest] {
        let waker = Arc::clone(observer).into();
        assert!(
            pump.as_mut()
                .poll(&mut Context::from_waker(&waker))
                .is_pending()
        );
        observer.notified.store(false, Ordering::Relaxed);
    }

    stop.try_send(()).unwrap();
    assert!(latest.notified.load(Ordering::Relaxed));
    assert!(!first.notified.load(Ordering::Relaxed));
    assert!(
        sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::ReconcileApply))
            .is_ok()
    );
    owner.cooperative_events.set(COOPERATIVE_EVENT_BUDGET - 1);
    assert!(futures::poll!(pump.as_mut()).is_pending());
    assert!(owner.shutting_down.get());
    assert_eq!(owner.inbox_len(), 0);
    assert!(pump.await.is_none());
}

#[compio::test]
async fn large_direct_reply_copy_returns_to_the_owner_before_auto_commit() {
    const COMPLETION_TIMEOUT: Duration = Duration::from_secs(5);
    let namespace = IggyNamespace::new(1, 1, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let payload = "x".repeat(512 * 1024);
    let (mut partition, mut config) = partition_with_messages(&bus, namespace, &[&payload]).await;
    config.disk_io = DiskIo::Direct;
    partition.set_disk_io(config.disk_io);
    let journal = &partition.log.journal().inner;
    let entries = journal.commit();
    assert_eq!(entries.len(), 1);
    let mut buffer = Owned::<MESSAGE_ALIGN>::with_capacity(IMMEDIATE_REPLY_BYTES);
    buffer.extend_from_slice(&entries[0]);
    journal.append(buffer.into()).await.unwrap();

    let (owner, _sender) = owner_with_inbox(&bus, config, namespace);
    let partitions = owner.plane.partitions();
    partitions.insert(namespace, partition);
    let budget = owner.poll_completions.reply_budget().unwrap();
    let consumer = PollingConsumer::Consumer(7, 0);
    let args = PollingArgs::new(PollingStrategy::first(), 1, true);
    let plan = partitions
        .build_poll_snapshot(&namespace, consumer, &args)
        .unwrap();
    let (reply, replies) = channel(1);
    let reserved = owner
        .poll_completions
        .reserve_reply(plan.execute_resident(), &reply)
        .unwrap();
    let completion = owner
        .poll_completions
        .try_reserve(namespace, reply, None)
        .unwrap();
    drop(replies);
    let mut cancelled = std::pin::pin!(completion.complete_reserved(reserved));
    assert!(
        futures::poll!(cancelled.as_mut()).is_ready(),
        "a disconnected caller needs no copy"
    );
    assert_eq!(owner.poll_completions.len(), 0);
    assert_eq!(budget.used(), 0);
    let poll = PartitionRead::Poll {
        consumer,
        args,
        metadata: None,
    };
    let (reply, replies) = channel(1);
    owner.on_partition_read(namespace, poll, reply, None).await;
    assert!(matches!(
        replies.try_recv(),
        Err(crossfire::TryRecvError::Empty)
    ));
    assert!(budget.used() > IMMEDIATE_REPLY_BYTES as u64);
    let completion = compio::time::timeout(COMPLETION_TIMEOUT, owner.poll_completions.recv())
        .await
        .expect("the packed reply must return to the owner")
        .unwrap();
    assert!(budget.used() <= IMMEDIATE_REPLY_BYTES as u64);
    assert_eq!(
        partitions
            .consumer_offset_read(&namespace, consumer)
            .unwrap()
            .0,
        None
    );
    owner.on_poll_completed(*completion).await;
    assert_eq!(
        partitions
            .consumer_offset_read(&namespace, consumer)
            .unwrap()
            .0,
        Some(0)
    );
    let PartitionReadReply::Poll { fragments, .. } = replies.try_recv().unwrap() else {
        panic!("the packed reply must reach the consumer");
    };
    assert_eq!(fragments.len(), 1);
    let batch = decode_batch_slice(fragments[0].as_slice()).unwrap();
    assert_eq!(batch.iter().next().unwrap().payload, payload.as_bytes());
    drop(fragments);
    assert_eq!(budget.used(), 0);
}

#[compio::test]
async fn empty_direct_poll_holds_its_head_in_the_reply_mailbox() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (partition, mut config) = partition_with_messages(&bus, namespace, &["message"]).await;
    config.disk_io = DiskIo::Direct;
    let (owner, _sender) = owner_with_inbox(&bus, config, namespace);
    owner.plane.partitions().insert(namespace, partition);
    let budget = owner.poll_completions.reply_budget().unwrap();
    let poll = || PartitionRead::Poll {
        consumer: PollingConsumer::Consumer(7, 0),
        args: PollingArgs::new(PollingStrategy::offset(1), 1, false),
        metadata: None,
    };
    let (reply, replies) = channel(1);
    owner
        .on_partition_read(namespace, poll(), reply, None)
        .await;
    let charged = budget.used();
    assert!(charged > 0, "the empty reply already owns its aligned head");
    let room = IMMEDIATE_REPLY_BYTES - usize::try_from(charged).unwrap();
    let occupied = budget.try_acquire(room).unwrap();
    let (reply, rejected) = channel(1);
    owner
        .on_partition_read(namespace, poll(), reply, None)
        .await;
    assert!(matches!(
        rejected.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    drop(occupied);
    let response = replies.try_recv().unwrap();
    assert!(
        matches!(&response, PartitionReadReply::Poll { fragments, .. } if fragments.is_empty())
    );
    assert_eq!(budget.used(), charged);
    drop(response);
    assert_eq!(budget.used(), 0);
}

#[compio::test]
async fn direct_poll_holds_capacity_until_the_last_slice_and_refuses_before_advancing() {
    let namespace = IggyNamespace::new(1, 1, 0);
    let bus = Rc::new(IggyMessageBus::new(0));
    let (partition, mut config) = partition_with_messages(&bus, namespace, &["message"]).await;
    config.disk_io = DiskIo::Direct;
    let (owner, _sender) = owner_with_inbox(&bus, config, namespace);
    let partitions = owner.plane.partitions();
    partitions.insert(namespace, partition);
    let budget = owner.poll_completions.reply_budget().unwrap();
    let replies = queue_resident_poll(&owner, namespace).await;
    let charged = budget.used();
    assert!(charged > 0, "queued bytes must already hold capacity");
    let room = IMMEDIATE_REPLY_BYTES - usize::try_from(charged).unwrap();
    let _occupied = budget.try_acquire(room).unwrap();

    let completion = owner.poll_completions.try_recv().unwrap();
    owner.on_poll_completed(*completion).await;
    assert_eq!(budget.used(), IMMEDIATE_REPLY_BYTES as u64);
    let PartitionReadReply::Poll { fragments, .. } = replies.try_recv().unwrap() else {
        panic!("the reserved reply must reach the mailbox");
    };
    let last_slice = fragments[0].clone().into_frozen().slice(..1);
    drop(fragments);
    let consumer = PollingConsumer::Consumer(7, 0);
    let poll = || PartitionRead::Poll {
        consumer,
        args: PollingArgs::new(PollingStrategy::next(), 1, true),
        metadata: None,
    };
    let (reply, replies) = channel(1);
    owner
        .on_partition_read(namespace, poll(), reply, None)
        .await;
    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    assert_eq!(
        partitions
            .consumer_offset_read(&namespace, consumer)
            .unwrap()
            .0,
        None
    );

    std::thread::spawn(move || drop(last_slice)).join().unwrap();
    assert_eq!(budget.used(), room as u64);
    let (reply, replies) = channel(1);
    owner
        .on_partition_read(namespace, poll(), reply, None)
        .await;
    assert_single_message_reply(&replies);
    assert_eq!(
        partitions
            .consumer_offset_read(&namespace, consumer)
            .unwrap()
            .0,
        Some(0)
    );
    assert_eq!(budget.used(), room as u64);
}

async fn queue_resident_poll(
    owner: &CompletionTestShard,
    namespace: IggyNamespace,
) -> Receiver<PartitionReadReply> {
    let plan = owner
        .plane
        .partitions()
        .build_poll_snapshot(
            &namespace,
            PollingConsumer::Consumer(1, 0),
            &PollingArgs::new(PollingStrategy::offset(0), 1, false),
        )
        .expect("fixture has a read snapshot");
    assert!(!plan.needs_off_pump_io());
    let (reply_sender, replies) = channel(1);
    owner
        .poll_completions
        .try_reserve(namespace, reply_sender, None)
        .expect("reserve capacity before completing the read")
        .complete(plan.execute_resident())
        .await;
    assert_eq!(
        owner.poll_completion_inbox_len(),
        1,
        "completion awaits owner acceptance"
    );
    assert!(matches!(
        replies.try_recv(),
        Err(crossfire::TryRecvError::Empty)
    ));
    replies
}

fn assert_single_message_reply(replies: &Receiver<PartitionReadReply>) {
    let PartitionReadReply::Poll {
        fragments,
        current_offset,
        ..
    } = replies.try_recv().expect("owner replied to the completion")
    else {
        panic!("the fixture's read should succeed");
    };
    assert_eq!(current_offset, 0);
    let bytes: Vec<u8> = fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect();
    let batch = decode_batch_slice(&bytes).expect("decode the reply");
    let payloads: Vec<&[u8]> = batch.iter().map(|message| message.payload).collect();
    assert_eq!(payloads, vec![b"message".as_slice()]);
    assert!(matches!(
        replies.try_recv(),
        Err(crossfire::TryRecvError::Disconnected)
    ));
}

#[derive(Default)]
struct PumpWakeObserver {
    notified: AtomicBool,
}

impl Wake for PumpWakeObserver {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.notified.store(true, Ordering::Relaxed);
    }
}

async fn install_test_group_owner(
    partition: &mut partitions::IggyPartition<Rc<IggyMessageBus>>,
    config: &PartitionsConfig,
    group_id: u64,
) {
    let installation = InstallConsumerGroupOwnerRequest {
        incarnation: partition.created_revision(),
        group_id,
        owner: iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner {
            client_id: 1,
            session: 1,
            generation: 1,
        },
        metadata_op: 1,
    };
    install_group_owner(partition, config, installation).await;
}
