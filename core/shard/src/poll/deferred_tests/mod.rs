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
    clippy::shadow_unrelated,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on, reuses names for each step, \
              and drops the values that it does not check with `let _`"
)]

use super::*;
use crate::poll::completion::PollCompletionLane;
use crate::poll::test_support::{
    PollTestMetadata, commit_messages, delete_history, grant_quorum_lease, install_group_owner,
    normal_backup, partition_with_messages, partition_with_messages_at_revision,
    primary_with_pending_view_write, store_consumer_offset,
};
use crate::poll::timeout_tests::{PollTestBus, evict_messages_for_disk_dispatch};
use crate::shards_table::PapayaShardsTable;
use crate::vsr_dispatch::dispatch_partition_wire_actions;
use crate::{
    ConsumerOffsetRead, LifecycleFrame, OffsetReadDeadlines, PARTITION_READ_TIMEOUT,
    PartitionConsensusConfig, PartitionRead, Receiver, ReconcileOp, ReplicaTopology, ShardFrame,
    ShardIdentity, channel, shard_channel,
};
use consensus::{
    ClientTable, ConfigurationEpoch, GroupConfiguration, PartitionsHandle, PlaneKind, ReplicaSet,
    Sequencer, build_reply_message_with,
};
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;
use iggy_binary_protocol::{
    AckLevel, Command, Operation, PrepareHeader, StartViewChangeHeader, WireEncode, WireIdentifier,
};
use iggy_common::{
    ConsumerGroupId, ConsumerKind, ConsumerOffset, DEFAULT_POLL_MAX_BYTES, IggyByteSize,
    IggyTimestamp, StorageIncarnation,
};
use journal::prepare_journal::PrepareJournal;
use metadata::IggyMetadata;
use metadata::stm::StateMachine;
use metadata::stm::consumer_group::{ConsumerGroup, ConsumerGroupMember};
use metadata::stm::stamped_slab::WITHOUT_OP;
use metadata::stm::stream::{Partition as MetadataPartition, Stream, StreamsInner, Topic};
use metadata::stm::user::{
    ChangePasswordRequest, ROOT_USER_ACCESS_REVISION, ROOT_USER_CREATED_AT_MICROS, Users,
};
use partitions::handover::GroupCut;
use partitions::{Fragment, IggyPartitions};
use server_common::Message;
use server_common::send_messages::decode_batch_slice;
use server_common::sharding::{PartitionLocation, ShardId};
use std::time::{Duration, Instant};

mod fetch_sections;
mod mirrors;
mod peer_logs;
mod read_budget;
mod readiness;
mod stored_offsets;
mod waiters;

const DEADLINE: u64 = 100;
const REQUEST_DEADLINE: u64 = DEADLINE + iggy_common::MIN_DEFERRED_POLL_REPLY_MARGIN_US;
const CLIENT: u128 = 41;
const CREATED_REVISION: u64 = 1;
/// The metadata op that installs the fixture's consumer group owners.
const METADATA_OP: u64 = 1;
fn namespace() -> IggyNamespace {
    partition_namespace(0)
}

fn partition_namespace(partition: usize) -> IggyNamespace {
    IggyNamespace::new(0, 0, partition)
}
type TestShard = IggyShard<PollTestBus, (), (), PollTestMetadata, PapayaShardsTable>;

async fn owner(payloads: &[&str]) -> TestShard {
    owner_of(&[payloads]).await
}

/// One owner shard with a partition for each entry of `partitions`.
async fn owner_of(partitions: &[&[&str]]) -> TestShard {
    shard_of(0, PollTestBus::default(), partitions, CREATED_REVISION).await
}

/// Shard `shard` that owns a partition for each entry of `partitions`.
async fn shard_of(
    shard: u16,
    bus: PollTestBus,
    partitions: &[&[&str]],
    created_revision: u64,
) -> TestShard {
    let mut plane = None;
    let mut topic = Topic::default();
    let routes = PapayaShardsTable::new();
    for (id, payloads) in partitions.iter().enumerate() {
        let namespace = partition_namespace(id);
        let (partition, config) =
            partition_with_messages_at_revision(&bus, namespace, payloads, created_revision).await;
        plane
            .get_or_insert_with(|| IggyPartitions::new(ShardId::new(shard), config))
            .insert(namespace, partition);
        topic.partitions.push(MetadataPartition::new(
            id,
            namespace.inner(),
            IggyTimestamp::default(),
            created_revision,
            0,
        ));
        routes.insert(
            namespace,
            PartitionLocation::new(ShardId::new(shard), created_revision),
        );
    }
    let partitions_plane = plane.expect("fixture requires a partition");
    let mut inner = StreamsInner::default();
    let mut stream = Stream::default();
    let mut group = ConsumerGroup::new(0, Arc::from("group"));
    let mut member = ConsumerGroupMember::new(0, CLIENT);
    member.session = Some(1);
    group.members.insert(member);
    group.rebalance_members(&topic.partitions, METADATA_OP.max(created_revision), 1);
    let config = partitions_plane.config().clone();
    for id in 0..partitions.len() {
        let assignment = &group.assignments[&id];
        let pending = assignment.pending.unwrap();
        let installation = InstallConsumerGroupOwnerRequest {
            incarnation: assignment.incarnation,
            group_id: 0,
            owner: pending.owner,
            metadata_op: pending.metadata_op,
        };
        let partition = partitions_plane
            .get_mut_by_ns(&partition_namespace(id))
            .unwrap();
        let op = install_group_owner(partition, &config, installation).await;
        assert!(group.complete_revocation(id, &installation, op));
    }
    topic.consumer_groups.insert(0, Box::new(group));
    stream.topics.insert(topic);
    inner.items.insert(Arc::new(stream), WITHOUT_OP);
    let users = Users::default();
    users.ensure_root_user("iggy", "password-hash");
    let metadata = IggyMetadata::new(
        None,
        None,
        None,
        None,
        PollTestMetadata::new((users, (inner.into(), ()))),
        None,
    );
    TestShard::without_inbox(
        ShardIdentity::new(shard, "deferred-test".to_string()),
        bus.clone(),
        metadata,
        partitions_plane,
        routes,
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 3), bus),
    )
}

fn request(owner: &TestShard, count: u32, group: bool, auto_commit: bool) -> DeferredPollRequest {
    let metadata = owner
        .plane
        .metadata()
        .mux_stm
        .streams()
        .poll_metadata(namespace(), group.then_some(0), CLIENT)
        .unwrap();
    let mut request = DeferredPollRequest::new(
        if group {
            PollingConsumer::ConsumerGroup(0, 0)
        } else {
            PollingConsumer::Consumer(0, 0)
        },
        PollingArgs {
            kind: PollingKind::Next,
            value: 0,
            count,
            auto_commit,
        },
        metadata,
        DeferredPollContext {
            session: None,
            user_id: 0,
            credential: None,
            quota: PollQuotaIdentity::Session(CLIENT),
            primary: false,
        },
        iggy_common::DeferredPollOptions {
            max_wait: DEADLINE.into(),
            min_count: count,
            request_timeout: REQUEST_DEADLINE.into(),
            ..Default::default()
        },
    );
    request.deadline = DEADLINE;
    request.request_deadline = REQUEST_DEADLINE;
    request
}

async fn submit(owner: &TestShard, request: DeferredPollRequest) -> Receiver<PartitionReadReply> {
    let (reply, replies) = channel(1);
    owner.admit_deferred_poll(namespace(), request, &reply);
    owner.service_deferred_polls().await;
    replies
}

fn offsets(replies: &Receiver<PartitionReadReply>) -> Vec<u64> {
    let PartitionReadReply::Poll { fragments, .. } = replies.try_recv().expect("poll completed")
    else {
        panic!("poll was rejected");
    };
    let bytes: Vec<u8> = fragments
        .iter()
        .flat_map(|fragment| fragment.as_slice().iter().copied())
        .collect();
    let mut bytes = bytes.as_slice();
    let mut offsets = Vec::new();
    while !bytes.is_empty() {
        let batch = decode_batch_slice(bytes).unwrap();
        offsets.extend(
            batch
                .iter()
                .map(|message| batch.header.base_offset + u64::from(message.header.offset_delta)),
        );
        bytes = &bytes[batch.header.total_size()..];
    }
    offsets
}

fn pending(replies: &Receiver<PartitionReadReply>) {
    assert!(matches!(
        replies.try_recv(),
        Err(crossfire::TryRecvError::Empty)
    ));
}

/// What a disk read of the fixture's `request` reserves.
fn read_bytes(owner: &TestShard) -> usize {
    owner
        .deferred_polls
        .read_bytes(request(owner, 1, false, false).options.max_bytes)
}

async fn commit(owner: &TestShard, payloads: &[&str], request: u64) {
    commit_to(owner, 0, payloads, request).await;
}

async fn commit_to(owner: &TestShard, partition: usize, payloads: &[&str], request: u64) {
    let namespace = partition_namespace(partition);
    let partitions = owner.plane.partitions();
    let mut stored = partitions.remove(&namespace).unwrap();
    commit_messages(
        &mut stored,
        partitions.config(),
        namespace,
        payloads,
        (request, METADATA_OP),
    )
    .await;
    partitions.insert(namespace, stored);
}

/// Applies an explicit offset store of another session. Unlike the commit of
/// a poll, it can move the offset back.
fn store_offset(owner: &TestShard, consumer: PollingConsumer, offset: u64) {
    owner
        .plane
        .partitions()
        .with_partition(&namespace(), |partition| match consumer {
            PollingConsumer::Consumer(id, _) => {
                let stored = ConsumerOffset::new(
                    ConsumerKind::Consumer,
                    u32::try_from(id).unwrap(),
                    offset,
                    String::new(),
                );
                partition.consumer_offsets.borrow_mut().insert(id, stored);
            }
            PollingConsumer::ConsumerGroup(id, _) => {
                let stored = ConsumerOffset::new(
                    ConsumerKind::ConsumerGroup,
                    u32::try_from(id).unwrap(),
                    offset,
                    String::new(),
                );
                partition
                    .consumer_group_offsets
                    .borrow_mut()
                    .insert(ConsumerGroupId(id), stored);
            }
        })
        .unwrap();
}

fn stored_offset(owner: &TestShard, consumer: PollingConsumer) -> Option<u64> {
    owner
        .plane
        .partitions()
        .consumer_offset_read(&namespace(), consumer)
        .unwrap()
        .0
}

fn readiness_target(
    owner: &TestShard,
    partition: usize,
    strategy: PollingStrategy,
) -> ReadinessTarget {
    let namespace = partition_namespace(partition);
    let metadata = owner
        .plane
        .metadata()
        .mux_stm
        .streams()
        .poll_metadata(namespace, None, CLIENT)
        .unwrap();
    ReadinessTarget {
        namespace,
        partition_id: u32::try_from(partition).unwrap(),
        consumer: PollingConsumer::Consumer(0, partition),
        strategy,
        metadata,
    }
}

fn readiness_caller() -> DeferredPollContext {
    DeferredPollContext {
        session: None,
        user_id: 0,
        credential: None,
        quota: PollQuotaIdentity::Session(CLIENT),
        primary: true,
    }
}

fn wait(owner: &TestShard, targets: Vec<ReadinessTarget>) -> Receiver<PartitionReadReply> {
    let (reply, replies) = channel(2);
    owner.admit_readiness_wait(
        ReadinessWait {
            context: readiness_caller(),
            targets,
            deadline: DEADLINE,
            min_count: ANY_MESSAGE,
        },
        &reply,
        None,
    );
    replies
}

/// The parked waiter and the ready partitions of the next answer.
fn answer(replies: &Receiver<PartitionReadReply>) -> (Option<u64>, Vec<u32>) {
    let Ok(PartitionReadReply::Ready {
        shard: 0,
        parked,
        partitions,
    }) = replies.try_recv()
    else {
        panic!("expected a readiness answer from shard 0");
    };
    (parked, ids(&partitions))
}

fn ids(ready: &[ReadyTarget]) -> Vec<u32> {
    ready.iter().map(|target| target.partition_id).collect()
}

fn set_committed(owner: &TestShard, partition: usize, committed: bool) {
    owner
        .plane
        .partitions()
        .get_mut_by_ns(&partition_namespace(partition))
        .unwrap()
        .set_offset_space_used(committed);
}

fn assert_released(owner: &TestShard) {
    let state = owner.deferred_polls.state.borrow();
    assert!(state.readiness.is_empty());
    assert!(state.sessions.is_empty());
    assert!(state.partitions.is_empty());
    assert!(state.deadlines.is_empty());
    assert!(state.ready.is_empty());
    assert!(state.read_queue.is_empty());
}

/// The partition refuses reads but marks nothing, so only an evaluation of
/// its target finds it.
fn begin_state_transfer(owner: &TestShard, partition: usize) {
    owner
        .plane
        .partitions()
        .with_partition(&partition_namespace(partition), |partition| {
            partition.consensus().begin_state_transfer_await();
        })
        .unwrap();
}

/// A vote of replica 1 for a view two ahead takes the fixture primary into a
/// view change, and the shard sends its answer as the vote handler does.
async fn lose_primary_role(owner: &TestShard) {
    let partitions = owner.plane.partitions();
    let partition = partitions
        .get_by_ns(&namespace())
        .expect("fixture partition");
    let consensus = partition.consensus();
    let vote = Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
        .transmute_header(|_, header: &mut StartViewChangeHeader| {
            header.command = Command::StartViewChange;
            header.cluster = 1;
            header.view = consensus.view() + 2;
            header.replica = 1;
            header.group = namespace().inner();
            header.partition_incarnation = partition.created_revision();
            header.size =
                u32::try_from(size_of::<StartViewChangeHeader>()).expect("header fits u32");
        });
    let actions = consensus.handle_start_view_change(PlaneKind::Partitions, vote.header());
    assert!(!consensus.is_normal(), "the vote starts a view change");
    dispatch_partition_wire_actions::<_, _, PrepareJournal, _>(consensus, partition, actions).await;
}

/// Commits a cut of the fixture group to a new configuration, which seals
/// this copy as its source.
async fn seal_source(owner: &TestShard) {
    let partitions = owner.plane.partitions();
    let config = partitions.config().clone();
    let partition = partitions
        .get_mut_by_ns(&namespace())
        .expect("fixture partition");
    partition
        .register_builtin_state_machines()
        .expect("registers the handover");
    partition.begin_handover_drain(Instant::now() + Duration::from_secs(60));
    let target = GroupConfiguration::new(
        ConfigurationEpoch::from(1),
        ReplicaSet::new(&[0, 1, 3]).expect("members"),
        &[100, 101, 103].map(StorageIncarnation::from),
    )
    .expect("target");
    let cut = GroupCut {
        authorized_op: METADATA_OP,
        source_epoch: ConfigurationEpoch::STATIC,
        target,
        designated: 0,
    };
    let request = partition.cut_request(&cut, 2).expect("cut request");
    Box::pin(partition.on_request(request, None)).await;
    let op = partition.consensus().sequencer().current_sequence();
    partition.consensus().advance_commit_max(op);
    partition.commit_journal(&config).await;
    partition.end_handover_drain();
    assert!(
        partition.sealed_source(),
        "the committed cut seals the source"
    );
}

/// Commits the delete fence of the fixture group, so this copy no longer
/// owns the incarnation it served.
async fn delete_fixture_history(owner: &TestShard) {
    let partitions = owner.plane.partitions();
    let config = partitions.config().clone();
    let partition = partitions
        .get_mut_by_ns(&namespace())
        .expect("fixture partition");
    partition
        .register_builtin_state_machines()
        .expect("registers the history transition");
    delete_history(partition, &config, METADATA_OP + 1).await;
    assert!(
        partition.history_deleted(),
        "the committed fence deletes the history"
    );
}

/// A failed install retires the partition for a rebuild, as the transfer
/// path does, which tombstones it and drops its route.
fn fence_for_rebuild(owner: &TestShard) {
    let partition = owner
        .plane
        .partitions()
        .get_mut_by_ns(&namespace())
        .expect("fixture partition");
    owner.fence_partition_for_rebuild(namespace(), partition, 1);
}

/// A delete reaches the shard: the reconciler tombstones the partition and
/// drops its route, then the pump drops the partition.
fn confirm_removal(owner: &TestShard) {
    owner.plane.partitions().tombstone(namespace());
    let _: Option<PartitionLocation> = owner.shards_table.remove(&namespace());
    apply_reconcile_op(
        owner,
        ReconcileOp::ConfirmRemove {
            namespace: namespace(),
        },
    );
}

/// Runs `op` as the pump drains the reconcile queue, without the wake frame
/// that a queued op sends to the shard inbox.
fn apply_reconcile_op(shard: &TestShard, op: ReconcileOp<PollTestBus>) {
    shard.reconcile_queue.borrow_mut().push_back(op);
    shard.apply_reconcile_ops();
}

struct Inbox {
    main: Receiver<ShardFrame>,
    replies: Receiver<ShardFrame>,
}

/// Runs the frames of `inbox` as the pump of `shard` does, then its service
/// loop and its flush.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "a readiness test sends only the frames that the named arms take, and any other frame \
              fails it"
)]
async fn pump(shard: &TestShard, inbox: &Inbox) {
    while let Ok(frame) = inbox.replies.try_recv().or_else(|_| inbox.main.try_recv()) {
        let ShardFrame::Lifecycle(frame) = frame else {
            panic!("a readiness test sends lifecycle frames only");
        };
        match frame {
            LifecycleFrame::ReadinessWait { wait, reply, watch } => {
                shard.admit_readiness_wait(*wait, &reply, watch);
            }
            LifecycleFrame::ReadinessCancel { waiter } => shard.cancel_readiness_wait(waiter),
            LifecycleFrame::ReadinessUpdate { from, states } => {
                shard.apply_readiness_update(from, states);
            }
            LifecycleFrame::ReadinessUnwatch { from, watches } => {
                shard.unwatch_readiness(from, watches);
            }
            LifecycleFrame::ReadinessInterest {
                from,
                watches,
                parked,
            } => shard.set_readiness_interest(from, watches, parked),
            LifecycleFrame::PartitionRead {
                namespace,
                read,
                reply,
                hold,
            } => {
                shard.on_partition_read(namespace, read, reply, hold).await;
            }
            _ => panic!("a readiness test sends readiness frames and reads only"),
        }
    }
    shard.service_deferred_polls().await;
    shard.flush_readiness_pushes();
}

/// A target of the group of the fixture, whose owner the partitions install.
fn group_target(shard: &TestShard, partition: usize, strategy: PollingStrategy) -> ReadinessTarget {
    let namespace = partition_namespace(partition);
    ReadinessTarget {
        consumer: PollingConsumer::ConsumerGroup(0, partition),
        metadata: shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .poll_metadata(namespace, Some(0), CLIENT)
            .unwrap(),
        ..readiness_target(shard, partition, strategy)
    }
}
