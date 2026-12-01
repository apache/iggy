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
use crate::commit_batch::{encode_commit_batch, encode_commit_reply_batch};
use crate::shards_table::PapayaShardsTable;
use crate::test_support::connect_replica_on;
use crate::{
    PartitionConsensusConfig, Receiver, ReplicaTopology, ShardFrame, ShardIdentity,
    shard_mesh_channels,
};
use consensus::{
    ConfigurationEpoch, ConsensusClock, GroupConfiguration, Learner, LearnerSet, LocalPipeline,
    ReplicaSet, Status, configuration_installs,
};
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;
use iggy_binary_protocol::{
    Command, CommitEntry, CommitReplyEntry, ConsensusHeader, ConsumerSessionHeartbeatHeader,
    DoViewChangeHeader, ForwardCompletionHeader, HEADER_SIZE, HeartbeatState,
    LIFECYCLE_BATCH_HEADER_SIZE, LIFECYCLE_COMPLETION_SIZE, PrepareOkHeader,
    PrimaryRebalanceHeader, PrimaryRebalanceKind, RepairPrepareHeader, RequestStateTransferHeader,
    SegmentDeleteHeader, SegmentDeleteKind, StartViewChangeHeader, WireEncode, WireIdentifier,
};
use iggy_common::{IggyByteSize, StorageIncarnation, variadic};
use journal::prepare_journal::PrepareJournal;
use journal::superblock::PingPongSuperblock;
use message_bus::IggyMessageBus;
use metadata::impls::metadata::IggySnapshot;
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use metadata::{IggyMetadata, MuxStateMachine};
use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig};
use server_common::Message;
use server_common::sharding::ShardId;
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
    assert!(shard.batch_entry_is_bound(METADATA_GROUP, 0, 1));
    assert!(!shard.batch_entry_is_bound(METADATA_GROUP, 0, 0));
}

#[test]
fn given_frames_from_a_learner_when_classifying_should_admit_only_state_and_repair_pulls() {
    let (shard, _inbox) = shard_of(&[0, 1, 2], &[LEARNER_NODE]);
    let learner = from(LEARNER_NODE);

    for (frame, case) in [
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
        let heartbeat = Message::<ConsumerSessionHeartbeatHeader>::new(HEADER_SIZE)
            .transmute_header(|_, header: &mut ConsumerSessionHeartbeatHeader| {
                header.command = command;
                header.replica = claimed;
                header.size = u32::try_from(HEADER_SIZE).unwrap();
                header.retired_through = u64::from(command == Command::SessionRetirementProgress);
                header.seal();
            });
        assert_eq!(
            shard
                .bind_replica_frame(&MessageBag::ConsumerSessionHeartbeat(heartbeat), learner)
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
        let size = HEADER_SIZE + body_size;
        let completion = Message::<ForwardCompletionHeader>::new(size).transmute_header(
            |_, header: &mut ForwardCompletionHeader| {
                header.command = Command::ForwardCompletion;
                header.size = u32::try_from(size).unwrap();
                header.replica = LEARNER_NODE;
                header.operation = operation;
                header.seal();
            },
        );
        assert_eq!(
            shard
                .bind_replica_frame(&MessageBag::ForwardCompletion(completion), learner)
                .is_some(),
            allowed
        );
    }
    assert!(!shard.batch_entry_is_bound(METADATA_GROUP, LEARNER_NODE, 0));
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
        admitted_at: ConfigurationEpoch::STATIC,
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
    let stale = CommitReplyEntry::new(METADATA_GROUP, 0, NEWER_VIEW, 5, 1);
    let current = CommitReplyEntry::new(17, 1, NEWER_VIEW, 5, 1);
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
        admitted_at: ConfigurationEpoch::STATIC,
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
    let heartbeat = CommitEntry::new(METADATA_GROUP, 0, 0, 0, 0, HeartbeatState::Busy, 0);

    for _ in 0..5 {
        shard.apply_heartbeat(consensus, &heartbeat).await;
    }

    assert_eq!(
        sent.get(),
        1,
        "one StartView request per retransmit interval"
    );
}

fn from(link_node: u8) -> FrameOrigin {
    FrameOrigin {
        link_node,
        queued_at: configuration_installs(),
    }
}

fn prepare_ok(member: u8) -> MessageBag {
    MessageBag::PrepareOk(
        Message::<PrepareOkHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut PrepareOkHeader| {
                header.cluster = CLUSTER;
                header.group = METADATA_GROUP;
                header.replica = member;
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

type TestShard = IggyShard<
    Rc<IggyMessageBus>,
    PrepareJournal,
    IggySnapshot,
    MuxStateMachine<variadic!(Users, Streams)>,
    PapayaShardsTable,
    PingPongSuperblock,
>;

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
                admitted_at: ConfigurationEpoch::STATIC,
            })
            .collect();
        consensus
            .register_learners(LearnerSet::new(&members, &learners).expect("learners"))
            .expect("registers");
    }
    let segment_size = IggyByteSize::from(1_048_576_u64);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 100,
            size_of_messages_required_to_save: segment_size,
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
