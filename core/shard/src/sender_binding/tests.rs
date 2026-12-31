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
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on and drops the values that it \
              does not check with `let _`"
)]

use super::*;
use crate::commit_batch::{encode_commit_batch, encode_commit_reply_batch};
use crate::replication_flow_tests::ready_reply;
use crate::shards_table::PapayaShardsTable;
use crate::test_support::connect_replica_on;
use crate::{
    MAX_PARKED_BYTES, PARKED_VOTE_EXPIRY_TICKS, PartitionConsensusConfig, Receiver, ReconcileOp,
    ReplicaTopology, ShardFrame, ShardIdentity, shard_mesh_channels,
};
use consensus::{
    ConsensusClock, DVC_HEADERS_MAX, GroupConfiguration, Learner, LearnerSet, LocalPipeline,
    PlaneKind, ReplicaSet, Status, VsrAction, configuration_installs,
};
use iggy_binary_protocol::requests::cluster::ReportClusterTransitionRequest;
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;
use iggy_binary_protocol::{
    Command, CommitEntry, CommitReplyEntry, ConsensusHeader, ConsumerSessionHeartbeatHeader,
    DoViewChangeHeader, ForwardCompletionHeader, HEADER_SIZE, HeartbeatState,
    LIFECYCLE_BATCH_HEADER_SIZE, LIFECYCLE_COMPLETION_SIZE, PrepareOkHeader,
    PrimaryRebalanceHeader, PrimaryRebalanceKind, RepairPrepareHeader, RepairRangeReplyHeader,
    RequestPreparesHeader, RequestStateTransferHeader, SegmentDeleteHeader, SegmentDeleteKind,
    StartViewChangeHeader, WireEncode, WireIdentifier,
};
use iggy_common::{IggyByteSize, PartitionStats, StorageIncarnation, variadic};
use journal::prepare_journal::PrepareJournal;
use journal::superblock::PingPongSuperblock;
use message_bus::IggyMessageBus;
use metadata::impls::metadata::IggySnapshot;
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use metadata::{IggyMetadata, MuxStateMachine};
use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig};
use server_common::sharding::ShardId;
use server_common::{MESSAGE_ALIGN, Message};
use std::cell::Cell;
use std::rc::Rc;
use std::sync::Arc;

const CLUSTER: u128 = 7;
const LEARNER_NODE: u8 = 3;

#[test]
fn given_voter_frames_when_classifying_should_require_the_member_index_of_the_link_node() {
    let (shard, _inbox) = shard_of(&[0, 1, 2], &[]);

    assert!(shard.bind_replica_frame(&prepare_ok(1), from(1)).is_some());
    assert!(shard.bind_replica_frame(&prepare_ok(2), from(1)).is_none());
    assert!(
        shard
            .bind_replica_frame(&start_view_change(2), from(1))
            .is_none()
    );
    assert!(shard.bind_replica_frame(&prepare_ok(1), from(5)).is_none());
    assert_eq!(
        shard.metrics.frame_drop_count(
            frame_drop_variant::CONSENSUS,
            frame_drop_reason::SENDER_UNBOUND
        ),
        3
    );
}

#[test]
fn given_a_group_ordered_unlike_its_node_ids_when_classifying_should_translate_through_its_members()
{
    let (shard, _inbox) = shard_of(&[2, 0, 1], &[]);

    assert!(
        shard
            .bind_replica_frame(&start_view_change(2), from(1))
            .is_some()
    );
    assert!(
        shard
            .bind_replica_frame(&start_view_change(1), from(1))
            .is_none()
    );
    assert!(shard.batch_entry_is_bound(shard.group_consensus(METADATA_GROUP).unwrap(), 0, 1, 0));
    assert!(!shard.batch_entry_is_bound(shard.group_consensus(METADATA_GROUP).unwrap(), 0, 0, 0));
}

#[test]
fn given_frames_from_a_learner_when_classifying_should_admit_only_state_and_repair_pulls() {
    let (shard, _inbox) = shard_of(&[0, 1, 2], &[LEARNER_NODE]);
    let learner = from(LEARNER_NODE);
    let metadata = shard.group_consensus(METADATA_GROUP).unwrap();
    metadata.init();
    let progress = ready_reply(metadata, u8::MAX, 0, 0, 0);

    for (frame, case) in [
        (
            MessageBag::PrepareProgress(progress),
            "partition progress in the metadata group",
        ),
        (do_view_change(u8::MAX, 4), "DoViewChange"),
        (do_view_change(u8::MAX, 0), "empty vote"),
        (prepare_ok(u8::MAX), "PrepareOk"),
        (prepare_ok(1), "PrepareOk in a voter's slot"),
        (start_view_change(u8::MAX), "StartViewChange"),
        (do_view_change(2, 4), "DoViewChange in a voter's slot"),
    ] {
        assert!(
            shard.bind_replica_frame(&frame, learner).is_none(),
            "{case}"
        );
    }
    assert!(
        shard
            .bind_replica_frame(
                &segment_delete(LEARNER_NODE, SegmentDeleteKind::Query),
                learner
            )
            .is_some()
    );
    assert!(
        shard
            .bind_replica_frame(
                &segment_delete(LEARNER_NODE, SegmentDeleteKind::Resolved),
                learner
            )
            .is_none()
    );
    assert!(
        shard
            .bind_replica_frame(&request_state_transfer(u8::MAX), learner)
            .is_some()
    );
    for (command, claimed, allowed) in [
        (Command::ConsumerSessionHeartbeat, LEARNER_NODE, true),
        (Command::ConsumerSessionHeartbeat, 1, false),
        (Command::SessionRetirementProgress, LEARNER_NODE, false),
    ] {
        assert_eq!(
            shard
                .bind_replica_frame(&consumer_session_heartbeat(command, claimed), learner)
                .is_some(),
            allowed
        );
    }
    let partition_prefix = 2 * WireIdentifier::numeric(0).encoded_size() + size_of::<u32>();
    for (operation, body_size, allowed) in [
        (
            Operation::CompleteConsumerGroupRevocation,
            partition_prefix + InstallConsumerGroupOwnerRequest::ENCODED_SIZE + size_of::<u64>(),
            true,
        ),
        (
            Operation::ReportClusterTransition,
            ReportClusterTransitionRequest::MetadataStaged {
                operation_id: 1,
                node: LEARNER_NODE,
                incarnation: 7,
            }
            .to_bytes()
            .len(),
            true,
        ),
        (
            Operation::CompleteLifecycle,
            LIFECYCLE_BATCH_HEADER_SIZE + LIFECYCLE_COMPLETION_SIZE,
            false,
        ),
        (
            Operation::TruncatePartition,
            partition_prefix + 2 * size_of::<u64>(),
            false,
        ),
    ] {
        assert_eq!(
            shard
                .bind_replica_frame(&learner_completion(operation, body_size), learner)
                .is_some(),
            allowed
        );
    }
    assert!(!shard.batch_entry_is_bound(
        shard.group_consensus(METADATA_GROUP).unwrap(),
        LEARNER_NODE,
        0,
        0
    ));
}

#[test]
fn given_a_batch_or_rebalance_frame_when_its_sender_is_not_the_link_node_should_drop_it() {
    let (shard, _inbox) = shard_of(&[0, 1, 2], &[]);
    let commit = || {
        encode_commit_batch(
            CLUSTER,
            1,
            &[CommitEntry::new(
                METADATA_GROUP,
                0,
                0,
                0,
                1,
                HeartbeatState::Busy,
                1,
                0,
            )],
        )
        .expect("batch")
    };

    assert!(
        shard
            .bind_replica_frame(&MessageBag::Commit(commit()), from(1))
            .is_some()
    );
    assert!(
        shard
            .bind_replica_frame(&MessageBag::Commit(commit()), from(2))
            .is_none()
    );
    for kind in [
        PrimaryRebalanceKind::MetadataProbe,
        PrimaryRebalanceKind::MetadataReply,
        PrimaryRebalanceKind::PartitionProbe,
        PrimaryRebalanceKind::PartitionReply,
        PrimaryRebalanceKind::SourceProbe,
        PrimaryRebalanceKind::SourceReply,
        PrimaryRebalanceKind::PrimaryTransfer,
    ] {
        assert!(
            shard
                .bind_replica_frame(&primary_rebalance(2, kind), from(1))
                .is_none(),
            "{kind:?}"
        );
        assert!(
            shard
                .bind_replica_frame(&primary_rebalance(1, kind), from(1))
                .is_some(),
            "{kind:?}"
        );
    }
    for kind in [
        SegmentDeleteKind::Query,
        SegmentDeleteKind::Resolved,
        SegmentDeleteKind::Retry,
    ] {
        assert!(
            shard
                .bind_replica_frame(&segment_delete(2, kind), from(1))
                .is_none(),
            "{kind:?}"
        );
        assert!(
            shard
                .bind_replica_frame(&segment_delete(1, kind), from(1))
                .is_some(),
            "{kind:?}"
        );
    }
}

#[test]
fn given_a_reordered_group_when_a_historical_prepare_is_repaired_should_keep_its_creator_index() {
    let (shard, _inbox) = shard_of(&[2, 0, 1], &[]);
    // Node 0 created the prepare as member 1, and any voter may serve it.
    let repaired = MessageBag::RepairPrepare(
        Message::<RepairPrepareHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut RepairPrepareHeader| {
                header.0.cluster = CLUSTER;
                header.0.group = METADATA_GROUP;
                header.0.replica = 1;
                header.0.command = Command::RepairPrepare;
                header.0.size = u32::try_from(HEADER_SIZE).unwrap();
            },
        ),
    );

    assert!(shard.bind_replica_frame(&repaired, from(1)).is_some());
    assert!(shard.bind_replica_frame(&repaired, from(2)).is_some());
    assert!(
        shard
            .bind_replica_frame(&repaired, from(LEARNER_NODE))
            .is_none()
    );
}

#[test]
fn given_a_moved_group_when_a_frame_names_another_epoch_should_drop_it_and_keep_repaired_history() {
    // Nodes 0 and 1 keep member indexes 0 and 1 across [0, 1, 2] to [0, 1, 3].
    let (shard, _inbox) = shard_at_epoch(&[0, 1, 3], 2);
    let repaired = |epoch: u64| {
        MessageBag::RepairPrepare(
            Message::<RepairPrepareHeader>::new(HEADER_SIZE).transmute_header(
                |_, header: &mut RepairPrepareHeader| {
                    header.0.cluster = CLUSTER;
                    header.0.group = METADATA_GROUP;
                    header.0.replica = 2;
                    header.0.configuration_epoch = epoch;
                    header.0.command = Command::RepairPrepare;
                    header.0.size = u32::try_from(HEADER_SIZE).expect("header size");
                },
            ),
        )
    };
    let consensus = shard
        .group_consensus(METADATA_GROUP)
        .expect("metadata group");

    assert_eq!(consensus.configuration_epoch(), 2);
    assert!(
        shard
            .bind_replica_frame(&prepare_ok_at(1, 2), from(1))
            .is_some()
    );
    assert!(
        shard
            .bind_replica_frame(&prepare_ok_at(1, 1), from(1))
            .is_none()
    );
    assert!(
        shard
            .bind_replica_frame(&prepare_ok_at(1, 3), from(1))
            .is_none()
    );
    assert!(shard.bind_replica_frame(&prepare_ok(1), from(1)).is_none());
    assert!(shard.bind_replica_frame(&repaired(1), from(1)).is_some());
    assert!(shard.batch_entry_is_bound(consensus, 1, 1, 2));
    assert!(!shard.batch_entry_is_bound(consensus, 1, 1, 1));
    assert_eq!(
        shard.metrics.frame_drop_count(
            frame_drop_variant::CONSENSUS,
            frame_drop_reason::EPOCH_MISMATCH
        ),
        4
    );
}

#[test]
fn given_a_node_that_missed_the_cut_when_it_repairs_should_serve_its_pulls_and_answer_its_range() {
    let (shard, _inbox) = shard_at_epoch(&[0, 1, 3], 2);
    let pull = |epoch: u64| {
        MessageBag::RequestPrepares(
            Message::<RequestPreparesHeader>::new(HEADER_SIZE).transmute_header(
                |_, header: &mut RequestPreparesHeader| {
                    header.cluster = CLUSTER;
                    header.group = METADATA_GROUP;
                    header.replica = u8::MAX;
                    header.configuration_epoch = epoch;
                    header.command = Command::RequestPrepares;
                    header.from_op = 1;
                    header.to_op = 1;
                    header.size = u32::try_from(HEADER_SIZE).expect("header size");
                },
            ),
        )
    };
    let range_reply = |epoch: u64| {
        MessageBag::RepairRangeReply(
            Message::<RepairRangeReplyHeader>::new(HEADER_SIZE).transmute_header(
                |_, header: &mut RepairRangeReplyHeader| {
                    header.cluster = CLUSTER;
                    header.group = METADATA_GROUP;
                    header.replica = 1;
                    header.configuration_epoch = epoch;
                    header.command = Command::RepairDone;
                    header.size = u32::try_from(HEADER_SIZE).expect("header size");
                },
            ),
        )
    };

    assert_eq!(
        shard.bind_replica_frame(&pull(1), from(3)),
        Some(Delivery::LearnerPull)
    );
    assert_eq!(shard.bind_replica_frame(&pull(1), from(2)), None);
    assert_eq!(shard.bind_replica_frame(&pull(3), from(3)), None);
    assert_eq!(
        shard.bind_replica_frame(&range_reply(3), from(1)),
        Some(Delivery::Group)
    );
    assert_eq!(shard.bind_replica_frame(&range_reply(3), from(2)), None);
    assert_eq!(shard.bind_replica_frame(&range_reply(1), from(1)), None);
}

#[compio::test]
async fn given_frames_queued_before_an_install_when_delivered_should_drop_them_and_their_batch_entries()
 {
    const NEWER_VIEW: u32 = 2;
    let (mut shard, inbox) = shard_of(&[0, 1, 2], &[]);
    shard.dispatch_from_replica(1, start_view_change(1).into_generic());
    let Ok(ShardFrame::Replica {
        message: queued,
        origin: queued_origin,
        ..
    }) = inbox.try_recv()
    else {
        panic!("a frame from a replica link carries its origin");
    };
    assert_eq!(queued_origin.link_node, 1);
    // Node 1 keeps member index 1, so only the install generation tells the
    // queued vote from one sent under the new configuration.
    let members = ReplicaSet::all(3);
    let learner = Learner {
        node: LEARNER_NODE,
        incarnation: StorageIncarnation::from(1),
    };
    shard.plane.inner_mut().0.consensus = Some(
        VsrConsensus::learner(
            CLUSTER,
            LEARNER_NODE,
            GroupConfiguration::derived(members),
            LearnerSet::new(&members, &[learner]).expect("learners"),
            METADATA_GROUP,
            Rc::clone(&shard.bus),
            LocalPipeline::new(),
            ConsensusClock::system(),
        )
        .expect("learner"),
    );

    assert!(shard.bind_replica_frame(&queued, queued_origin).is_none());
    assert!(shard.bind_replica_frame(&queued, from(1)).is_some());
    let query = segment_delete(1, SegmentDeleteKind::Query);
    assert!(shard.bind_replica_frame(&query, queued_origin).is_none());
    assert!(shard.bind_replica_frame(&query, from(1)).is_some());
    let stale = CommitReplyEntry::new(METADATA_GROUP, 0, NEWER_VIEW, 5, 1, 0);
    let current = CommitReplyEntry::new(17, 1, NEWER_VIEW, 5, 1, 0);
    let reply = encode_commit_reply_batch(CLUSTER, 1, &[stale, current]).expect("reply batch");
    let Some(MessageBag::CommitReply(filtered)) =
        shard.without_stale_commit_entries(MessageBag::CommitReply(reply), queued_origin.queued_at)
    else {
        panic!("the current group keeps its reply");
    };
    assert_eq!(
        commit_batch::verified_entries(&filtered, filtered.header().checksum_body),
        Some(vec![current])
    );
    assert_eq!(
        shard.metrics.frame_drop_count(
            frame_drop_variant::CONSENSUS,
            frame_drop_reason::STALE_CONFIGURATION
        ),
        3
    );
}

#[compio::test]
async fn given_a_learner_outside_normal_when_heartbeats_arrive_should_request_the_view_once_per_interval()
 {
    let (mut shard, _inbox) = shard_of(&[0, 1, 2], &[]);
    let members = ReplicaSet::all(3);
    let learner = Learner {
        node: LEARNER_NODE,
        incarnation: StorageIncarnation::from(1),
    };
    shard.plane.inner_mut().0.consensus = Some(
        VsrConsensus::learner(
            CLUSTER,
            LEARNER_NODE,
            GroupConfiguration::derived(members),
            LearnerSet::new(&members, &[learner]).expect("learners"),
            METADATA_GROUP,
            Rc::clone(&shard.bus),
            LocalPipeline::new(),
            ConsensusClock::system(),
        )
        .expect("learner"),
    );
    let sent = Rc::new(Cell::new(0_usize));
    let counted = Rc::clone(&sent);
    shard.bus.set_replica_forward_fn(Box::new(move |_, _, _| {
        counted.set(counted.get() + 1);
        Ok(())
    }));
    connect_replica_on(&shard.bus, 0, 1);
    let consensus = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("learner replica");
    assert_ne!(consensus.status(), Status::Normal);
    let heartbeat = CommitEntry::new(METADATA_GROUP, 0, 0, 0, 0, HeartbeatState::Busy, 0, 0);

    for _ in 0..5 {
        shard.apply_heartbeat(consensus, &heartbeat).await;
    }

    assert_eq!(
        sent.get(),
        1,
        "one StartView request per retransmit interval"
    );
}

#[compio::test]
async fn given_prepares_parked_for_an_unbuilt_group_when_it_materialises_should_deliver_only_the_one_from_its_primary_link()
 {
    const VIEW: u32 = 1;
    const PRIMARY_NODE: u8 = 1;
    const BACKUP_NODE: u8 = 2;
    let (shard, _inbox) = shard_of(&[0, 1, 2], &[]);
    let namespace = IggyNamespace::new(1, 1, 0);
    for link_node in [BACKUP_NODE, PRIMARY_NODE] {
        shard
            .on_replica_frame(
                partition_prepare(namespace, VIEW, PRIMARY_NODE),
                from(link_node),
            )
            .await;
    }
    assert_eq!(shard.parked_frame_count(namespace), 2);
    let mut consensus = VsrConsensus::with_members(
        CLUSTER,
        0,
        ReplicaSet::all(3),
        namespace.inner(),
        Rc::clone(&shard.bus),
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    consensus.set_view(VIEW);
    consensus.set_log_view(VIEW);
    consensus.init();
    let partition = IggyPartition::with_in_memory_storage(
        Arc::new(PartitionStats::default()),
        consensus,
        IggyByteSize::from(1_048_576_u64),
    );
    shard.enqueue_reconcile_op(ReconcileOp::InsertOwned {
        namespace,
        epoch: partition.created_revision(),
        partition: Box::new(partition),
    });
    shard.apply_reconcile_ops();
    assert_eq!(shard.redispatched_frame_count(), 2);

    let mut outcomes = Vec::new();
    while let Some(frame) = shard.pop_redispatched_frame() {
        shard.dispatch_redispatched_frame(frame).await;
        let unbound = shard.metrics.frame_drop_count(
            frame_drop_variant::CONSENSUS,
            frame_drop_reason::SENDER_UNBOUND,
        );
        let taken = shard
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .expect("materialised group")
            .take_prepare_gap_drops();
        outcomes.push((unbound, taken));
    }
    assert_eq!(
        outcomes,
        [(1, 0), (1, 1)],
        "(unbound senders, prepares the group took) after each redispatch"
    );
}

#[compio::test]
async fn given_parked_votes_when_replaced_forgotten_expired_or_replayed_should_return_their_bytes_and_refuse_one_past_the_budget()
 {
    const VIEW: u32 = 5;
    const BOOT: u128 = 7;
    let (shard, _inbox) = shard_of(&[0, 1, 2], &[]);
    let consensus = shard
        .group_consensus(METADATA_GROUP)
        .expect("metadata group");
    // A replica without a boot of its own admits every vote.
    consensus.set_incarnation(1);
    consensus.init();
    let parked = || {
        (
            shard.parked_votes.borrow().len(),
            shard.parked_vote_bytes.get(),
        )
    };
    // A parked frame holds whole buffers of `MESSAGE_ALIGN` bytes.
    let largest = (HEADER_SIZE * (DVC_HEADERS_MAX + 1)).next_multiple_of(MESSAGE_ALIGN);
    let fitting = MAX_PARKED_BYTES / largest;

    shard.park_unregistered_vote(consensus, &unregistered_vote(1, BOOT, VIEW, 0));
    shard.park_unregistered_vote(
        consensus,
        &unregistered_vote(1, BOOT, VIEW + 1, DVC_HEADERS_MAX),
    );
    assert_eq!(parked(), (1, largest), "replaced");
    // One more than fits beside the vote of node 1.
    for boot in (BOOT + 1..).take(fitting) {
        shard.park_unregistered_vote(
            consensus,
            &unregistered_vote(2, boot, VIEW, DVC_HEADERS_MAX),
        );
    }
    assert_eq!(parked(), (fitting, fitting * largest), "past the budget");
    shard.forget_parked_votes(METADATA_GROUP);
    assert_eq!(parked(), (0, 0), "group removed");

    shard.park_unregistered_vote(consensus, &unregistered_vote(2, BOOT, VIEW, 0));
    let clock = shard.plane.partitions().tick_clock();
    while clock.now() + 1 < PARKED_VOTE_EXPIRY_TICKS {
        clock.advance();
    }
    assert!(shard.tick_partitions(&mut Vec::new()).await.is_none());
    assert_eq!(parked(), (0, 0), "expired");

    let vote = unregistered_vote(1, BOOT, VIEW, 0);
    shard.park_unregistered_vote(consensus, &vote);
    register_boot(consensus, &vote);
    shard.replay_parked_vote(consensus, 1).await;
    assert_eq!(parked(), (0, 0), "replayed");
}

fn from(link_node: u8) -> FrameOrigin {
    FrameOrigin {
        link_node,
        queued_at: configuration_installs(),
        link: None,
    }
}

fn prepare_ok(member: u8) -> MessageBag {
    prepare_ok_at(member, 0)
}

fn prepare_ok_at(member: u8, epoch: u64) -> MessageBag {
    MessageBag::PrepareOk(
        Message::<PrepareOkHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut PrepareOkHeader| {
                header.cluster = CLUSTER;
                header.group = METADATA_GROUP;
                header.replica = member;
                header.configuration_epoch = epoch;
                header.command = Command::PrepareOk;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
            },
        ),
    )
}

fn start_view_change(member: u8) -> MessageBag {
    MessageBag::StartViewChange(
        Message::<StartViewChangeHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut StartViewChangeHeader| {
                header.cluster = CLUSTER;
                header.group = METADATA_GROUP;
                header.view = 2;
                header.replica = member;
                header.command = Command::StartViewChange;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
                header.seal();
            },
        ),
    )
}

fn do_view_change(member: u8, log_view: u32) -> MessageBag {
    MessageBag::DoViewChange(
        Message::<DoViewChangeHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut DoViewChangeHeader| {
                header.cluster = CLUSTER;
                header.group = METADATA_GROUP;
                header.view = 5;
                header.log_view = log_view;
                header.replica = member;
                header.command = Command::DoViewChange;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
            },
        ),
    )
}

/// A `DoViewChange` from `member` with `suffix_len` headers, stamped with a
/// `boot` the receiver has not registered.
fn unregistered_vote(
    member: u8,
    boot: u128,
    view: u32,
    suffix_len: usize,
) -> Message<DoViewChangeHeader> {
    let size = HEADER_SIZE * (suffix_len + 1);
    Message::<DoViewChangeHeader>::new(size).transmute_header(
        |_, header: &mut DoViewChangeHeader| {
            header.cluster = CLUSTER;
            header.group = METADATA_GROUP;
            header.view = view;
            header.replica = member;
            header.incarnation = boot;
            header.command = Command::DoViewChange;
            header.size = u32::try_from(size).expect("frame size");
        },
    )
}

/// Answer the challenge `vote` draws, which registers the boot it carries.
fn register_boot(consensus: &VsrConsensus<Rc<IggyMessageBus>>, vote: &Message<DoViewChangeHeader>) {
    let actions = consensus.handle_do_view_change(PlaneKind::Metadata, vote.header(), &[]);
    let [VsrAction::SendRecoveryChallenge { member, challenge }] = actions.as_slice() else {
        panic!("an unregistered boot draws a challenge");
    };
    let reply = Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut PrepareProgressHeader| {
            header.cluster = CLUSTER;
            header.group = METADATA_GROUP;
            header.replica = *member;
            header.command = Command::PrepareProgress;
            header.size = u32::try_from(HEADER_SIZE).expect("header size");
            header.kind = PrepareProgressHeader::RECOVERY_REPLY;
            header.set_recovery_challenge(*challenge);
            header.incarnation = vote.header().incarnation;
        },
    );
    let _ = consensus.handle_storage_view(reply.header());
}

/// A partition `Prepare` of op 2 over an empty log, which a backup drops as a
/// gap without decoding a body.
fn partition_prepare(namespace: IggyNamespace, view: u32, primary: u8) -> MessageBag {
    MessageBag::Prepare(Message::<PrepareHeader>::new(HEADER_SIZE).transmute_header(
        |_, header: &mut PrepareHeader| {
            header.cluster = CLUSTER;
            header.group = namespace.inner();
            header.view = view;
            header.op = 2;
            header.replica = primary;
            header.operation = Operation::SendMessages;
            header.command = Command::Prepare;
            header.size = u32::try_from(HEADER_SIZE).expect("header size");
        },
    ))
}

fn primary_rebalance(sender: u8, kind: PrimaryRebalanceKind) -> MessageBag {
    MessageBag::PrimaryRebalance(
        Message::<PrimaryRebalanceHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut PrimaryRebalanceHeader| {
                header.command = Command::PrimaryRebalance;
                header.size = u32::try_from(HEADER_SIZE).expect("header size");
                header.replica = sender;
                header.nonce = 1;
                header.kind = kind;
                header.quorum_age_ns = PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE;
                if kind != PrimaryRebalanceKind::MetadataProbe
                    && kind != PrimaryRebalanceKind::MetadataReply
                {
                    header.created_revision = 1;
                }
                header.ready = u8::from(matches!(
                    kind,
                    PrimaryRebalanceKind::MetadataReply
                        | PrimaryRebalanceKind::PartitionReply
                        | PrimaryRebalanceKind::SourceReply
                ));
                header.target = u8::from(kind == PrimaryRebalanceKind::PrimaryTransfer);
            },
        ),
    )
}

fn segment_delete(sender: u8, kind: SegmentDeleteKind) -> MessageBag {
    MessageBag::SegmentDelete(
        Message::<SegmentDeleteHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut SegmentDeleteHeader| {
                header.command = Command::SegmentDelete;
                header.size = u32::try_from(HEADER_SIZE).expect("header size");
                header.replica = sender;
                header.nonce = 1;
                header.created_revision = 1;
                header.kind = kind;
                header.seal();
            },
        ),
    )
}

fn request_state_transfer(member: u8) -> MessageBag {
    MessageBag::RequestStateTransfer(
        Message::<RequestStateTransferHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut RequestStateTransferHeader| {
                header.cluster = CLUSTER;
                header.group = METADATA_GROUP;
                header.replica = member;
                header.command = Command::RequestStateTransfer;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
            },
        ),
    )
}

fn consumer_session_heartbeat(command: Command, claimed: u8) -> MessageBag {
    MessageBag::ConsumerSessionHeartbeat(
        Message::<ConsumerSessionHeartbeatHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut ConsumerSessionHeartbeatHeader| {
                header.command = command;
                header.replica = claimed;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
                header.retired_through = u64::from(command == Command::SessionRetirementProgress);
                header.seal();
            },
        ),
    )
}

/// A `ForwardCompletion` of `operation` from the learner, with a body of
/// `body_size` bytes.
fn learner_completion(operation: Operation, body_size: usize) -> MessageBag {
    let size = HEADER_SIZE + body_size;
    MessageBag::ForwardCompletion(
        Message::<ForwardCompletionHeader>::new(size).transmute_header(
            |_, header: &mut ForwardCompletionHeader| {
                header.command = Command::ForwardCompletion;
                header.size = u32::try_from(size).unwrap();
                header.replica = LEARNER_NODE;
                header.operation = operation;
                header.seal();
            },
        ),
    )
}

type TestShard = IggyShard<
    Rc<IggyMessageBus>,
    PrepareJournal,
    IggySnapshot,
    MuxStateMachine<variadic!(Users, Streams)>,
    PapayaShardsTable,
    PingPongSuperblock,
>;

/// Shard 0 of a node whose metadata group moved to `members` at `epoch`,
/// this node first.
fn shard_at_epoch(members: &[u8], epoch: u64) -> (TestShard, Receiver<ShardFrame>) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let members = ReplicaSet::new(members).expect("members");
    let incarnations: Vec<_> = members
        .nodes()
        .iter()
        .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
        .collect();
    let configuration =
        GroupConfiguration::new(epoch.into(), members, &incarnations).expect("configuration");
    let consensus = VsrConsensus::voter(
        CLUSTER,
        members.nodes()[0],
        configuration,
        LearnerSet::EMPTY,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .expect("voter");
    shard_around(consensus, members, bus)
}

/// Shard 0 of a node whose metadata group has `members`, this node first.
fn shard_of(members: &[u8], learners: &[u8]) -> (TestShard, Receiver<ShardFrame>) {
    let bus = Rc::new(IggyMessageBus::new(0));
    let members = ReplicaSet::new(members).expect("members");
    let self_node = members.nodes()[0];
    let consensus = VsrConsensus::with_members(
        CLUSTER,
        self_node,
        members,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
        ConsensusClock::system(),
    );
    if !learners.is_empty() {
        let learners: Vec<_> = learners
            .iter()
            .map(|node| Learner {
                node: *node,
                incarnation: StorageIncarnation::from(u128::from(*node) + 100),
            })
            .collect();
        consensus
            .register_learners(LearnerSet::new(&members, &learners).expect("learners"))
            .expect("registers");
    }
    shard_around(consensus, members, bus)
}

fn shard_around(
    consensus: VsrConsensus<Rc<IggyMessageBus>>,
    members: ReplicaSet,
    bus: Rc<IggyMessageBus>,
) -> (TestShard, Receiver<ShardFrame>) {
    let self_node = members.nodes()[0];
    let segment_size = IggyByteSize::from(1_048_576_u64);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 100,
            size_of_messages_required_to_save: segment_size,
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: true,
            segment_size,
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout::default(),
        },
    );
    let metadata = IggyMetadata::new(
        Some(consensus),
        None,
        None,
        None,
        MuxStateMachine::<variadic!(Users, Streams)>::default(),
        None,
    );
    let mut shard = TestShard::without_inbox(
        ShardIdentity::new(0, "sender-binding-test".to_owned()),
        Rc::clone(&bus),
        metadata,
        partitions,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(CLUSTER, ReplicaTopology::new(self_node, members.len()), bus),
    );
    let (senders, mut inboxes, _reply_inboxes) = shard_mesh_channels(1, 4, 1);
    shard.attach_senders(senders);
    (shard, inboxes[0].take().expect("inbox"))
}
