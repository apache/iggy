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
use crate::partition_reconciler::consumer_groups::{
    GROUP_OFFSET_DELETES_PER_PASS, group_offset_delete_request,
};

fn seed_join_consumer_group(
    mux: &TestMux,
    op: u64,
    stream_id: u32,
    topic_id: u32,
    group_id: u32,
    client_id: u128,
) {
    seed_pending_join(mux, op, stream_id, topic_id, group_id, client_id);
    seed_installed_owners(mux);
}

/// A join whose owner decisions metadata has not seen installed yet.
fn seed_pending_join(
    mux: &TestMux,
    op: u64,
    stream_id: u32,
    topic_id: u32,
    group_id: u32,
    client_id: u128,
) {
    use metadata::stm::consumer_group::JoinConsumerGroupRequest;
    let req = JoinConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        topic_id: WireIdentifier::numeric(topic_id),
        group_id: WireIdentifier::numeric(group_id),
        client_id,

        session: 1,
    };
    mux.update(build_prepare(op, Operation::JoinConsumerGroup, &req))
        .expect("JoinConsumerGroup apply succeeds");
}

fn seed_installed_owners(mux: &TestMux) {
    for transition in mux.streams().consumer_group_pending_revocations() {
        mux.update(build_prepare(
            transition.installation.metadata_op,
            Operation::CompleteConsumerGroupRevocation,
            &metadata::stm::consumer_group::CompleteConsumerGroupRevocationRequest {
                stream_id: WireIdentifier::numeric(transition.stream_id),
                topic_id: WireIdentifier::numeric(transition.topic_id),
                partition_id: transition.partition_id,
                installation: transition.installation,
                partition_op: 1,
            },
        ))
        .unwrap();
    }
}

async fn install_deleted_group_owner(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
    group_id: u32,
    delete_op: u64,
) {
    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    let installation =
        iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest {
            incarnation: partition.created_revision(),
            group_id: u64::from(group_id),
            owner: iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner {
                generation: delete_op,
                ..Default::default()
            },
            metadata_op: delete_op,
        };
    let body = installation.to_bytes();
    let size = size_of::<RoutedRequestHeader>() + body.len();
    let mut request = Message::<RoutedRequestHeader>::new(size);
    request.as_mut_slice()[size_of::<RoutedRequestHeader>()..].copy_from_slice(&body);
    let request = request.transmute_header(|_, header| {
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::InstallConsumerGroupOwner,
            size: u32::try_from(size).unwrap(),
            client: message_bus::AUTO_COMMIT_CLIENT_ID,
            session: 1,
            request: installation.metadata_op,
            group: namespace.inner(),
            partition_incarnation: installation.incarnation,
            metadata_watermark: installation.metadata_op,
            ..Default::default()
        };
    });
    let op = commit_partition_submit(shard, namespace, request).await;
    assert_eq!(
        partitions
            .get_by_ns(&namespace)
            .unwrap()
            .installed_consumer_group_owner(&installation),
        Some(op)
    );
}

/// Admit `request` on a partition primary and drive the commit until it
/// applies or fences the partition. Returns the request's partition op.
pub(super) async fn commit_partition_submit(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
    request: Message<RoutedRequestHeader>,
) -> u64 {
    let partitions = shard.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    let previous = partition.consensus().sequencer().current_sequence();
    partition.on_request(request, None).await;
    let op = partition.consensus().sequencer().current_sequence();
    assert_eq!(op, previous + 1, "the partition must admit the request");
    partition.consensus().drain_loopback_into(&mut Vec::new());
    partition.consensus().advance_commit_max(op);
    compio::time::timeout(std::time::Duration::from_secs(5), async {
        while partition.fatal().is_none() && partition.consensus().commit_min() < op {
            partition.commit_journal(partitions.config()).await;
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
    op
}

/// Let both other voters move replica 0 of a three-copy partition out of view
/// 0, into the next view that replica 0 leads. No vote of a log arrives, so
/// the view change stays open.
pub(super) fn change_view(shard: &TestShard, namespace: IggyNamespace) {
    const NEXT_VIEW: u32 = 3;
    shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            for voter in [1, 2] {
                let change =
                    Message::<StartViewChangeHeader>::new(size_of::<StartViewChangeHeader>())
                        .transmute_header(|_, header: &mut StartViewChangeHeader| {
                            header.command = Command::StartViewChange;
                            header.size =
                                u32::try_from(size_of::<StartViewChangeHeader>()).unwrap();
                            header.cluster = CLUSTER_ID;
                            header.group = namespace.inner();
                            header.replica = voter;
                            header.view = NEXT_VIEW;
                            header.seal();
                        });
                partition
                    .consensus()
                    .handle_start_view_change(PlaneKind::Partitions, change.header());
            }
            assert_eq!(partition.consensus().status(), Status::ViewChange);
        })
        .expect("the pass must build the partition");
}

/// One group cleanup pass that must submit exactly one owner retirement. The
/// retirement commits before the pass's completion task releases the namespace.
async fn commit_owner_retirement(
    ctx: &ReconcilerCtx,
    lanes: &TestLanes,
    namespace: IggyNamespace,
) -> RetireConsumerGroupOwnersRequest {
    reconcile_group_offsets(
        &ctx.shard,
        &ctx.group_offset_cleanup,
        &mut PassCounters::default(),
    );
    let mut submitted = drain_partition_submits(lanes);
    assert_eq!(submitted.len(), 1, "the pass submits one owner retirement");
    let request = submitted.remove(0);
    assert_eq!(
        request.header().operation,
        Operation::RetireConsumerGroupOwners
    );
    let catalog = RetireConsumerGroupOwnersRequest::decode_from(request.body()).unwrap();
    commit_partition_submit(&ctx.shard, namespace, request).await;
    await_group_offset_cleanup(ctx, namespace).await;
    catalog
}

async fn await_group_offset_cleanup(ctx: &ReconcilerCtx, namespace: IggyNamespace) {
    compio::time::timeout(std::time::Duration::from_secs(5), async {
        while ctx
            .group_offset_cleanup
            .inflight
            .borrow()
            .contains(&namespace)
        {
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

/// Take the partition writes submitted to a test shard, in arrival order.
fn drain_partition_submits(lanes: &TestLanes) -> Vec<Message<RoutedRequestHeader>> {
    let mut requests = Vec::new();
    while let Ok(frame) = lanes.main.try_recv() {
        if let shard::ShardFrame::Lifecycle(shard::LifecycleFrame::PartitionSubmit {
            request,
            ..
        }) = frame
        {
            requests.push(request);
        }
    }
    requests
}

/// Failed delivery must leave the offset and its quota slot intact for a
/// later replicated delete. This fixture deliberately has no running pump.
#[compio::test]
async fn given_pending_group_cleanup_when_another_topic_arrives_should_reconcile_without_waiting() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "cleanup-stream");
    seed_topic(&mux, 2, 0, "cleanup-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "deleted");
    seed_delete_consumer_group(&mux, 4, 0, 0, 0);
    let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    install_deleted_group_owner(&shard, namespace, 0, 4).await;
    shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            partition.seed_recovered_consumer_offset(
                iggy_common::ConsumerKind::ConsumerGroup,
                0,
                0,
                0,
            );
            partition.consumer_group_offsets.borrow_mut().insert(
                iggy_common::ConsumerGroupId(0),
                iggy_common::ConsumerOffset::new(
                    iggy_common::ConsumerKind::ConsumerGroup,
                    0,
                    0,
                    String::new(),
                ),
            );
        });
    reconcile_group_offsets(
        &ctx.shard,
        &ctx.group_offset_cleanup,
        &mut PassCounters::default(),
    );
    assert!(
        ctx.group_offset_cleanup
            .inflight
            .borrow()
            .contains(&namespace)
    );
    seed_topic(
        &shard.plane.metadata().mux_stm,
        5,
        0,
        "unrelated-topic",
        vec![assignment(0, 1)],
    );
    reconcile_pass(&ctx).await;
    assert!(
        shard
            .plane
            .partitions()
            .contains(&IggyNamespace::new(0, 1, 0)),
        "an unanswered cleanup must not block partition creation"
    );
    assert!(
        ctx.group_offset_cleanup
            .inflight
            .borrow()
            .contains(&namespace)
    );
}

#[compio::test]
async fn given_admitted_owner_install_when_revocations_reconcile_should_not_resubmit_it() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "revocation-stream");
    seed_topic(&mux, 2, 0, "revocation-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "group");
    mux.update(build_prepare(
        4,
        Operation::JoinConsumerGroup,
        &metadata::stm::consumer_group::JoinConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::numeric(0),
            client_id: 100,
            session: 1,
        },
    ))
    .expect("JoinConsumerGroup apply succeeds");
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let rebalancing_timeout = config.consumer_group.rebalancing_timeout.as_micros();
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    drain_partition_submits(&inbox);
    let now = iggy_common::IggyTimestamp::now().as_micros();

    reconcile_pending_revocations(&shard, now, rebalancing_timeout);
    let mut submitted = drain_partition_submits(&inbox);
    assert_eq!(submitted.len(), 1, "the revocation submits its install");
    let partitions = shard.plane.partitions();
    let partition = partitions
        .get_mut_by_ns(&IggyNamespace::new(0, 0, 0))
        .unwrap();
    partition.on_request(submitted.remove(0), None).await;
    assert_eq!(partition.consensus().sequencer().current_sequence(), 1);

    reconcile_pending_revocations(&shard, now, rebalancing_timeout);
    assert!(
        drain_partition_submits(&inbox).is_empty(),
        "an admitted install must not be submitted again"
    );
}

#[compio::test]
async fn given_transferring_partition_when_revocations_reconcile_should_not_submit_the_install() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "revocation-stream");
    seed_topic(&mux, 2, 0, "revocation-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "group");
    seed_pending_join(&mux, 4, 0, 0, 0, 100);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let rebalancing_timeout = config.consumer_group.rebalancing_timeout.as_micros();
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    drain_partition_submits(&inbox);
    let now = iggy_common::IggyTimestamp::now().as_micros();
    let partitions = shard.plane.partitions();
    let consensus = partitions
        .get_by_ns(&IggyNamespace::new(0, 0, 0))
        .unwrap()
        .consensus();
    consensus.set_state_transfer_stage(StateTransferStage::AwaitingTarget);

    reconcile_pending_revocations(&shard, now, rebalancing_timeout);
    assert!(
        drain_partition_submits(&inbox).is_empty(),
        "a transferring partition must not get the install"
    );

    consensus.set_state_transfer_stage(StateTransferStage::Idle);
    reconcile_pending_revocations(&shard, now, rebalancing_timeout);
    assert_eq!(
        drain_partition_submits(&inbox).len(),
        1,
        "the install goes out once the transfer ends"
    );
}

#[compio::test]
async fn given_pending_group_deletion_when_a_member_reregisters_should_not_submit_its_install() {
    const CLIENT_ID: u128 = 100;
    const NEW_SESSION: u64 = 2;
    const REGISTER_OP: u64 = 6;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "revocation-stream");
    seed_topic(&mux, 2, 0, "revocation-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "group");
    seed_join_consumer_group(&mux, 4, 0, 0, 0, CLIENT_ID);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let rebalancing_timeout = config.consumer_group.rebalancing_timeout.as_micros();
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    drain_partition_submits(&inbox);
    let stm = &shard.plane.metadata().mux_stm;
    seed_consumer_group_deletion_intent(stm, 5, 0, 0, 0);
    let now = iggy_common::IggyTimestamp::now();
    stm.streams()
        .refresh_consumer_group_session(CLIENT_ID, NEW_SESSION, REGISTER_OP, now, None);
    assert_eq!(
        stm.streams().consumer_group_pending_revocations().len(),
        1,
        "the new session decides an owner while the deletion is pending"
    );

    reconcile_pending_revocations(&shard, now.as_micros(), rebalancing_timeout);
    assert!(
        drain_partition_submits(&inbox).is_empty(),
        "an owner decided under a pending group deletion must not be installed"
    );
}

/// The second join moves partitions 2 and 3 to the second member. Only
/// partition 3 commits that install, and the third join takes partition 3
/// before metadata records it. Metadata then still names the first member.
#[compio::test]
async fn given_superseded_install_committed_when_successor_waits_should_drain_the_installed_owner()
{
    const GROUP_ID: u32 = 0;
    const PARTITIONS: u32 = 4;
    const FIRST_CLIENT: u128 = 100;
    const SUPERSEDED_CLIENT: u128 = 200;
    const SUCCESSOR_CLIENT: u128 = 300;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "revocation-stream");
    seed_topic(
        &mux,
        2,
        0,
        "revocation-topic",
        (0..PARTITIONS)
            .map(|id| assignment(id, u64::from(id) + 1))
            .collect(),
    );
    seed_create_consumer_group(&mux, 3, 0, 0, "group");
    seed_join_consumer_group(&mux, 4, 0, 0, GROUP_ID, FIRST_CLIENT);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let timeout = config.consumer_group.rebalancing_timeout.as_micros();
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    drain_partition_submits(&inbox);
    let stm = &shard.plane.metadata().mux_stm;
    seed_pending_join(stm, 6, 0, 0, GROUP_ID, SUPERSEDED_CLIENT);
    reconcile_pending_revocations(&shard, timeout, timeout);
    let superseded = IggyNamespace::new(0, 0, 3);
    let request = drain_partition_submits(&inbox)
        .into_iter()
        .find(|request| request.header().group == superseded.inner())
        .expect("the deadline submits the install of the second member");
    commit_partition_submit(&shard, superseded, request).await;
    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&superseded).unwrap();
    assert_eq!(
        partition
            .consumer_group_owner(u64::from(GROUP_ID))
            .map(|owner| owner.client_id),
        Some(SUPERSEDED_CLIENT)
    );
    assert!(
        partition.consumer_group_drained(u64::from(GROUP_ID)),
        "an owner that never polled must read as drained"
    );

    seed_pending_join(stm, 7, 0, 0, GROUP_ID, SUCCESSOR_CLIENT);
    reconcile_pending_revocations(&shard, 0, timeout);
    let submitted = drain_partition_submits(&inbox);
    assert_eq!(
        submitted.len(),
        1,
        "only the drained partition may hand off before the deadline"
    );
    assert_eq!(submitted[0].header().group, superseded.inner());
    assert_eq!(
        submitted[0].header().operation,
        Operation::InstallConsumerGroupOwner
    );
    let installation =
        iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest::decode_from(
            submitted[0].body(),
        )
        .unwrap();
    assert_eq!(installation.owner.client_id, SUCCESSOR_CLIENT);
}

#[compio::test]
async fn given_lagging_group_metadata_when_reconciling_should_wait_for_proven_deletion() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream");
    seed_topic(&mux, 2, 0, "topic", vec![assignment(0, 1)]);
    let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    install_deleted_group_owner(&shard, namespace, 0, 4).await;
    shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            partition.seed_recovered_consumer_offset(
                iggy_common::ConsumerKind::ConsumerGroup,
                0,
                0,
                0,
            );
            partition.consumer_group_offsets.borrow_mut().insert(
                iggy_common::ConsumerGroupId(0),
                iggy_common::ConsumerOffset::new(
                    iggy_common::ConsumerKind::ConsumerGroup,
                    0,
                    0,
                    String::new(),
                ),
            );
        });
    let mut counters = PassCounters::default();
    reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
    assert_eq!(counters.cg_offsets_submitted, 0);
    let stm = &shard.plane.metadata().mux_stm;
    seed_create_consumer_group(stm, 3, 0, 0, "not-replayed-yet");
    reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
    assert_eq!(counters.cg_offsets_submitted, 0);
    seed_delete_consumer_group(stm, 4, 0, 0, 0);
    reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
    assert_eq!(counters.cg_offsets_submitted, 1);
}

/// Each completion commit wakes every shard, so a shard reports its installed
/// fences in one batch and sends the next batch only after a reply.
#[compio::test]
async fn given_installed_history_fences_when_reconciling_should_report_one_batch_at_a_time() {
    const PARTITIONS: u32 = 3;
    const INSTALLED: usize = 2;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "batch-stream");
    let assignments = (0..PARTITIONS)
        .map(|id| assignment(id, u64::from(id) + 1))
        .collect();
    seed_topic(&mux, 2, 0, "batch-topic", assignments);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 64);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let wakes = Rc::new(Cell::new(0));
    let counter = Rc::clone(&wakes);
    shard.set_metadata_tick_handler(Some(Rc::new(move || counter.set(counter.get() + 1))));
    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(3, Operation::DeleteTopic, &delete))
        .unwrap();
    let reports = &ctx.lifecycle_reports;
    let now = iggy_common::IggyTimestamp::now().as_micros();

    reconcile_partition_lifecycles(&shard, reports, now);
    let (fences, batches) = drain_lifecycle_reports(&lanes);
    assert_eq!(fences.len(), PARTITIONS as usize);
    assert!(batches.is_empty());
    reconcile_partition_lifecycles(&shard, reports, now + LIFECYCLE_FENCE_RETRY_MICROS - 1);
    let (resent, _) = drain_lifecycle_reports(&lanes);
    assert!(
        resent.is_empty(),
        "a sent fence waits out its retry interval"
    );

    let mut expected = Vec::new();
    for fence in fences.into_iter().take(INSTALLED) {
        let namespace = IggyNamespace::from_raw(fence.header().group);
        let partition_op = commit_partition_submit(&shard, namespace, fence).await;
        expected.push(LifecycleCompletion {
            topic_id: 0,
            partition_id: u32::try_from(namespace.partition_id()).unwrap(),
            partition_op,
        });
    }
    let later = now + LIFECYCLE_FENCE_RETRY_MICROS;
    reconcile_partition_lifecycles(&shard, reports, later);
    let (resent, mut batches) = drain_lifecycle_reports(&lanes);
    assert_eq!(resent.len(), 1, "the fence without an install is due again");
    assert_eq!(batches.len(), 1);
    assert_eq!(batches[0].0.completions(), expected);

    reconcile_partition_lifecycles(&shard, reports, later);
    let (_, waiting) = drain_lifecycle_reports(&lanes);
    assert!(waiting.is_empty(), "one batch waits for metadata at a time");

    for (applied, expected_wakes) in [(false, 0), (true, 1)] {
        let (_, reply) = batches.pop().unwrap();
        reply.try_send(applied).unwrap();
        compio::time::timeout(std::time::Duration::from_secs(5), async {
            while reports.batch_in_flight.get() {
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(wakes.get(), expected_wakes, "applied={applied}");
        reconcile_partition_lifecycles(&shard, reports, later);
        (_, batches) = drain_lifecycle_reports(&lanes);
        assert_eq!(batches.len(), 1, "a pending report goes out again");
    }
}

/// Shard 0 publishes metadata while a peer shard runs this pass, so the
/// node-wide applied frontier can already cover a group removal that the
/// catalog the pass captured does not show. The frontier is advanced before
/// the removal applies here, which is the order those two reads observe.
#[compio::test]
async fn given_frontier_ahead_of_catalog_when_owners_retire_should_not_fence_partition() {
    const DELETED_GROUP: u32 = 0;
    const DELETING_GROUP: u32 = 1;
    const DELETED_REMOVAL_OP: u64 = 5;
    const DELETING_INTENT_OP: u64 = 6;
    const DELETING_REMOVAL_OP: u64 = 7;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retire-stream");
    seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "deleted");
    seed_create_consumer_group(&mux, 4, 0, 0, "deleting");
    seed_delete_consumer_group(&mux, DELETED_REMOVAL_OP, 0, 0, DELETED_GROUP);
    seed_consumer_group_deletion_intent(&mux, DELETING_INTENT_OP, 0, 0, DELETING_GROUP);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    install_deleted_group_owner(&shard, namespace, DELETED_GROUP, DELETED_REMOVAL_OP).await;
    reconcile_partition_lifecycles(
        &shard,
        &ctx.lifecycle_reports,
        iggy_common::IggyTimestamp::now().as_micros(),
    );
    let mut fences = drain_partition_submits(&inbox);
    assert_eq!(
        fences.len(),
        1,
        "the pending deletion submits its owner fence"
    );
    let fence_op = commit_partition_submit(&shard, namespace, fences.remove(0)).await;

    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(DELETING_REMOVAL_OP);
    let first = commit_owner_retirement(&ctx, &inbox, namespace).await;
    shard
        .plane
        .metadata()
        .mux_stm
        .update(build_prepare(
            DELETING_REMOVAL_OP,
            Operation::CompleteLifecycle,
            &CompleteLifecycleRequest::new(
                DELETING_INTENT_OP,
                0,
                vec![LifecycleCompletion {
                    topic_id: 0,
                    partition_id: 0,
                    partition_op: fence_op,
                }],
            )
            .unwrap(),
        ))
        .unwrap();
    let second = commit_owner_retirement(&ctx, &inbox, namespace).await;

    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(
        partition.fatal().is_none(),
        "{:?} after retiring {first:?} then {second:?}",
        partition.fatal()
    );
    assert_eq!(
        (first.metadata_op, first.live_group_ids),
        (DELETED_REMOVAL_OP, vec![u64::from(DELETING_GROUP)]),
        "a catalog is labelled with the op that last changed it"
    );
    assert_eq!(
        (second.metadata_op, second.live_group_ids),
        (DELETING_REMOVAL_OP, Vec::new())
    );
    assert_eq!(
        partition.consumer_group_owner(u64::from(DELETED_GROUP)),
        None
    );
    assert_eq!(
        partition.consumer_group_owner(u64::from(DELETING_GROUP)),
        None
    );
}

#[compio::test]
async fn given_dead_group_offset_when_reconciling_should_defer_owner_retirement() {
    const GROUP_WITH_OFFSET: u32 = 0;
    const GROUP_WITHOUT_OFFSET: u32 = 1;
    const FIRST_REMOVAL_OP: u64 = 5;
    const SECOND_REMOVAL_OP: u64 = 6;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retire-stream");
    seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "with-offset");
    seed_create_consumer_group(&mux, 4, 0, 0, "without-offset");
    seed_delete_consumer_group(&mux, FIRST_REMOVAL_OP, 0, 0, GROUP_WITH_OFFSET);
    seed_delete_consumer_group(&mux, SECOND_REMOVAL_OP, 0, 0, GROUP_WITHOUT_OFFSET);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    install_deleted_group_owner(&shard, namespace, GROUP_WITH_OFFSET, FIRST_REMOVAL_OP).await;
    install_deleted_group_owner(&shard, namespace, GROUP_WITHOUT_OFFSET, SECOND_REMOVAL_OP).await;
    shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            partition.seed_recovered_consumer_offset(
                iggy_common::ConsumerKind::ConsumerGroup,
                GROUP_WITH_OFFSET,
                0,
                0,
            );
        });

    reconcile_group_offsets(
        &ctx.shard,
        &ctx.group_offset_cleanup,
        &mut PassCounters::default(),
    );
    let mut submitted = drain_partition_submits(&inbox);
    assert_eq!(
        submitted
            .iter()
            .map(|request| request.header().operation)
            .collect::<Vec<_>>(),
        [Operation::DeleteConsumerOffset],
        "the catalog must wait for the offset delete"
    );
    commit_partition_submit(&shard, namespace, submitted.remove(0)).await;
    await_group_offset_cleanup(&ctx, namespace).await;
    let catalog = commit_owner_retirement(&ctx, &inbox, namespace).await;

    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    for group_id in [GROUP_WITH_OFFSET, GROUP_WITHOUT_OFFSET].map(u64::from) {
        assert!(catalog.retires(group_id), "{catalog:?}");
        assert_eq!(partition.consumer_group_owner(group_id), None);
    }
}

/// A partition marks itself for the group sweep once per view, at the
/// first operation that sees it, which can come before the view is
/// normal. A sweep in that window must keep the mark.
#[compio::test]
async fn given_view_change_when_the_group_sweep_runs_should_keep_the_mark() {
    const NODES: u8 = 3;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "view-change-stream");
    let shard = build_test_shard(0, &config, mux);
    let ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(&shard),
        Rc::new(config),
        CLUSTER_ID,
        0,
        NODES,
    ));
    let namespace = IggyNamespace::new(0, 0, 0);
    shard.plane.metadata().mux_stm.streams().seed_namespace_on(
        namespace,
        1,
        0,
        Durability::Persisted,
        &[0, 1, 2],
    );
    reconcile_pass(&ctx).await;
    change_view(&shard, namespace);
    let partitions = shard.plane.partitions();
    let _ = partitions.take_consumer_group_offsets_dirty();
    partitions.mark_consumer_group_offsets_dirty(namespace);

    reconcile_group_offsets(
        &ctx.shard,
        &ctx.group_offset_cleanup,
        &mut PassCounters::default(),
    );

    assert!(
        partitions
            .take_consumer_group_offsets_dirty()
            .contains(&namespace),
        "the next sweep must still visit the partition once the view is normal"
    );
}

/// A failed `NoAck` write leaves a durable group offset with a stranded
/// mark, and the pass sends no delete for it until the mark clears.
#[compio::test]
async fn given_stranded_offset_of_deleted_group_when_reconciling_should_retire_the_others() {
    const STRANDED_GROUP: u32 = 0;
    const FREE_GROUP: u32 = 1;
    const LIVE_GROUP: u32 = 2;
    const STRANDED_REMOVAL_OP: u64 = 6;
    const FREE_REMOVAL_OP: u64 = 7;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retire-stream");
    seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "stranded");
    seed_create_consumer_group(&mux, 4, 0, 0, "free");
    seed_create_consumer_group(&mux, 5, 0, 0, "live");
    seed_delete_consumer_group(&mux, STRANDED_REMOVAL_OP, 0, 0, STRANDED_GROUP);
    seed_delete_consumer_group(&mux, FREE_REMOVAL_OP, 0, 0, FREE_GROUP);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    install_deleted_group_owner(&shard, namespace, STRANDED_GROUP, STRANDED_REMOVAL_OP).await;
    install_deleted_group_owner(&shard, namespace, FREE_GROUP, FREE_REMOVAL_OP).await;
    shard
        .plane
        .partitions()
        .with_partition(&namespace, |partition| {
            let kind = iggy_common::ConsumerKind::ConsumerGroup;
            assert!(partition.seed_stranded_consumer_offset(kind, STRANDED_GROUP));
            partition.seed_recovered_consumer_offset(kind, STRANDED_GROUP, 0, 0);
        });

    let catalog = commit_owner_retirement(&ctx, &inbox, namespace).await;

    assert_eq!(
        catalog.live_group_ids,
        [STRANDED_GROUP, LIVE_GROUP].map(u64::from)
    );
    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    assert_eq!(partition.consumer_group_owner(u64::from(FREE_GROUP)), None);
    assert!(
        partition
            .consumer_group_owner(u64::from(STRANDED_GROUP))
            .is_some()
    );
}

/// A primary with no copy of a deleted group's offset, and no stranded mark,
/// retires the group on every replica. A replica that loaded its own copy
/// must still delete it once it leads. The one replica here plays both: it
/// retires the group, then loads the copy.
#[compio::test]
async fn given_offset_of_retired_group_when_reconciling_should_delete_it() {
    const RETIRED_GROUP: u32 = 0;
    const REMOVAL_OP: u64 = 4;
    let kind = iggy_common::ConsumerKind::ConsumerGroup;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retire-stream");
    seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "retired");
    seed_delete_consumer_group(&mux, REMOVAL_OP, 0, 0, RETIRED_GROUP);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    install_deleted_group_owner(&shard, namespace, RETIRED_GROUP, REMOVAL_OP).await;
    let catalog = commit_owner_retirement(&ctx, &inbox, namespace).await;
    assert!(catalog.retires(u64::from(RETIRED_GROUP)), "{catalog:?}");
    Box::pin(reconcile_once(&ctx)).await;
    Box::pin(reconcile_once(&ctx)).await;
    assert!(
        drain_partition_submits(&inbox).is_empty(),
        "the retired group must leave nothing to submit"
    );
    let partitions = shard.plane.partitions();
    let recovered = partitions.remove(&namespace).unwrap();
    recovered.seed_recovered_consumer_offset(kind, RETIRED_GROUP, 0, 0);
    partitions.insert(namespace, recovered);

    // Nothing committed, so only the partition's own mark brings it back.
    Box::pin(reconcile_once(&ctx)).await;
    let mut submitted = drain_partition_submits(&inbox);
    assert_eq!(
        submitted
            .iter()
            .map(|request| request.header().operation)
            .collect::<Vec<_>>(),
        [Operation::DeleteConsumerOffset],
        "the offset of a retired group must get its delete"
    );
    commit_partition_submit(&shard, namespace, submitted.remove(0)).await;
    await_group_offset_cleanup(&ctx, namespace).await;

    let partitions = shard.plane.partitions();
    let partition = partitions.get_by_ns(&namespace).unwrap();
    assert!(partition.fatal().is_none(), "{:?}", partition.fatal());
    assert_eq!(partition.durable_consumer_offset_count(kind), 0);
}

/// Metadata keeps the groups of a topic in a hash map, and a partition
/// refuses a catalog whose live ids are out of order.
#[compio::test]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "a cleanup pass submits only offset deletes and owner retirements, and any other operation fails the test"
)]
async fn given_burst_group_deletes_when_reconciling_should_bound_actual_submissions() {
    let groups = u32::try_from(GROUP_OFFSET_DELETES_PER_PASS + 1).unwrap();
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retire-stream");
    seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
    for group in 0..groups {
        seed_create_consumer_group(&mux, u64::from(group) + 3, 0, 0, &format!("group-{group}"));
    }
    for group in 0..groups {
        seed_delete_consumer_group(&mux, u64::from(groups + group) + 3, 0, 0, group);
    }
    let (shard, inbox) =
        build_test_shard_with_inbox(0, &config, mux, GROUP_OFFSET_DELETES_PER_PASS + 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let namespace = IggyNamespace::new(0, 0, 0);
    for group in 0..groups {
        install_deleted_group_owner(&shard, namespace, group, u64::from(groups + group) + 3).await;
        shard
            .plane
            .partitions()
            .with_partition(&namespace, |partition| {
                partition.seed_recovered_consumer_offset(
                    iggy_common::ConsumerKind::ConsumerGroup,
                    group,
                    0,
                    0,
                );
            });
    }
    let mut deletes = 0;
    let mut retirements = 0;
    for _ in 0..4 {
        Box::pin(reconcile_once(&ctx)).await;
        let submitted = drain_partition_submits(&inbox);
        let pass_deletes = submitted
            .iter()
            .filter(|request| request.header().operation == Operation::DeleteConsumerOffset)
            .count();
        assert!(pass_deletes <= GROUP_OFFSET_DELETES_PER_PASS);
        for request in submitted {
            match request.header().operation {
                Operation::DeleteConsumerOffset => deletes += 1,
                Operation::RetireConsumerGroupOwners => {
                    retirements += 1;
                    let catalog = iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest::decode_from(request.body()).unwrap();
                    assert!(catalog.live_group_ids.len() <= iggy_binary_protocol::requests::partitions::retire_consumer_group_owners::CONSUMER_GROUP_OWNERS_MAX as usize);
                }
                operation => panic!("unexpected cleanup operation {operation:?}"),
            }
            commit_partition_submit(&shard, namespace, request).await;
        }
        await_group_offset_cleanup(&ctx, namespace).await;
        if retirements > 0 {
            break;
        }
    }
    assert_eq!(deletes, groups as usize);
    assert_eq!(
        retirements, 1,
        "all confirmed deletions share one retirement catalog"
    );
}

#[compio::test]
async fn given_two_retirable_partitions_when_reconciling_should_submit_one_sorted_catalog_each() {
    const DELETED_GROUP: u32 = 0;
    const LIVE_GROUPS: u32 = 8;
    let delete_op = u64::from(LIVE_GROUPS) + 4;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retire-stream");
    seed_topic(
        &mux,
        2,
        0,
        "retire-topic",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    for group_id in DELETED_GROUP..=LIVE_GROUPS {
        seed_create_consumer_group(
            &mux,
            u64::from(group_id) + 3,
            0,
            0,
            &format!("group-{group_id}"),
        );
    }
    seed_delete_consumer_group(&mux, delete_op, 0, 0, DELETED_GROUP);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let namespaces = [IggyNamespace::new(0, 0, 0), IggyNamespace::new(0, 0, 1)];
    for namespace in namespaces {
        install_deleted_group_owner(&shard, namespace, DELETED_GROUP, delete_op).await;
    }

    reconcile_group_offsets(
        &ctx.shard,
        &ctx.group_offset_cleanup,
        &mut PassCounters::default(),
    );
    let submitted = drain_partition_submits(&inbox);
    let mut targets: Vec<_> = submitted
        .iter()
        .map(|request| request.header().group)
        .collect();
    targets.sort_unstable();
    assert_eq!(targets, namespaces.map(|namespace| namespace.inner()));
    let live: Vec<u64> = (DELETED_GROUP + 1..=LIVE_GROUPS).map(u64::from).collect();
    for request in &submitted {
        assert_eq!(
            request.header().operation,
            Operation::RetireConsumerGroupOwners
        );
        let catalog = RetireConsumerGroupOwnersRequest::decode_from(request.body()).unwrap();
        assert_eq!(catalog.live_group_ids, live);
    }
}

/// A refused catalog leaves no completion task, and an idle shard commits
/// nothing. Only the mark the refusal leaves brings the namespace back.
#[compio::test]
async fn given_refused_catalog_submit_when_the_next_pass_runs_should_retry_it() {
    const DELETED_GROUP: u32 = 0;
    const REMOVAL_OP: u64 = 4;
    const INBOX_CAPACITY: usize = 4;
    const FILLER_CONSUMER: u32 = 99;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retire-stream");
    seed_topic(&mux, 2, 0, "retire-topic", vec![assignment(0, 1)]);
    seed_create_consumer_group(&mux, 3, 0, 0, "deleted");
    seed_delete_consumer_group(&mux, REMOVAL_OP, 0, 0, DELETED_GROUP);
    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, INBOX_CAPACITY);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    drain_partition_submits(&inbox);
    let namespace = IggyNamespace::new(0, 0, 0);
    install_deleted_group_owner(&shard, namespace, DELETED_GROUP, REMOVAL_OP).await;
    while shard
        .partition_submit(
            namespace,
            group_offset_delete_request(
                namespace,
                iggy_common::ConsumerKind::ConsumerGroup,
                FILLER_CONSUMER,
                PartitionContext::default(),
            ),
        )
        .is_ok()
    {}

    Box::pin(reconcile_once(&ctx)).await;
    assert!(
        drain_partition_submits(&inbox)
            .iter()
            .all(|request| request.header().operation != Operation::RetireConsumerGroupOwners),
        "a full inbox refuses the catalog"
    );

    Box::pin(reconcile_once(&ctx)).await;
    assert_eq!(
        drain_partition_submits(&inbox)
            .iter()
            .map(|request| request.header().operation)
            .collect::<Vec<_>>(),
        [Operation::RetireConsumerGroupOwners],
        "a refused catalog must go out on a later pass"
    );
}

#[compio::test]
async fn given_missing_topic_snapshot_when_group_offset_exists_should_not_submit_delete() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream");
    seed_topic(&mux, 2, 0, "topic", vec![assignment(0, 1)]);
    let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 32);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    shard
        .plane
        .partitions()
        .with_partition(&IggyNamespace::new(0, 0, 0), |partition| {
            partition.consumer_group_offsets.borrow_mut().insert(
                iggy_common::ConsumerGroupId(0),
                iggy_common::ConsumerOffset::new(
                    iggy_common::ConsumerKind::ConsumerGroup,
                    0,
                    0,
                    String::new(),
                ),
            );
        });
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    let mut counters = PassCounters::default();
    reconcile_group_offsets(&ctx.shard, &ctx.group_offset_cleanup, &mut counters);
    assert_eq!(counters.cg_offsets_submitted, 0);
    assert!(ctx.group_offset_cleanup.inflight.borrow().is_empty());
}

#[compio::test]
async fn given_deleted_group_when_cleanup_submit_fails_should_preserve_state_for_retry() {
    use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset};

    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-cg");
    seed_topic(&mux, 2, 0, "topic-cg", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;

    let ns = IggyNamespace::new(0, 0, 0);
    assert!(shard.plane.partitions().contains(&ns));

    // Two groups: "dead" gets id 0, "live" gets id 1 (per-topic monotonic).
    let stm = &shard.plane.metadata().mux_stm;
    seed_create_consumer_group(stm, 3, 0, 0, "dead");
    seed_create_consumer_group(stm, 4, 0, 0, "live");

    // Offsets are keyed by the monotonic group id (the id the store path is
    // rewritten to and the read path / live-set resolve), not the name hash.
    let dead_key: u32 = 0;
    let live_key: u32 = 1;
    {
        let partitions = shard.plane.partitions();
        let partition = partitions.get_by_ns(&ns).expect("partition materialised");
        partition.seed_recovered_consumer_offset(ConsumerKind::ConsumerGroup, dead_key, 7, 7);
        partition.seed_recovered_consumer_offset(ConsumerKind::ConsumerGroup, live_key, 9, 9);
        partition.consumer_group_offsets.borrow_mut().insert(
            ConsumerGroupId(dead_key as usize),
            ConsumerOffset::new(ConsumerKind::ConsumerGroup, dead_key, 7, String::new()),
        );
        partition.consumer_group_offsets.borrow_mut().insert(
            ConsumerGroupId(live_key as usize),
            ConsumerOffset::new(ConsumerKind::ConsumerGroup, live_key, 9, String::new()),
        );
    }

    // Delete the "dead" group (id 0); "live" (id 1) stays.
    seed_delete_consumer_group(stm, 5, 0, 0, 0);
    reconcile_pass(&ctx).await;

    let partitions = shard.plane.partitions();
    let partition = partitions
        .get_by_ns(&ns)
        .expect("partition still materialised");
    let mut ids = partition.consumer_group_offset_ids();
    ids.sort_unstable();
    assert_eq!(
        ids,
        vec![u64::from(dead_key), u64::from(live_key)],
        "failed submission must not unlink or remove either offset"
    );
    assert_eq!(
        partition.dead_group_offset_keys(|id| id == u64::from(live_key)),
        vec![(ConsumerKind::ConsumerGroup, dead_key)]
    );
    assert_eq!(
        partitions.take_consumer_group_offsets_dirty(),
        BTreeSet::from([ns]),
        "failed cleanup must be retried"
    );
}

/// A partition-count change must re-run consumer-group assignment: a new
/// partition gets assigned, a removed one is dropped. Pure metadata test --
/// the assignment lives in the Streams STM.
#[compio::test]
async fn create_delete_partitions_reassigns_consumer_group() {
    use metadata::impls::metadata::StreamsFrontend;

    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-rp");
    seed_topic(
        &mux,
        2,
        0,
        "topic-rp",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    seed_create_consumer_group(&mux, 3, 0, 0, "cg");
    // Single member owns every partition (group id 0, the first in topic).
    seed_join_consumer_group(&mux, 4, 0, 0, 0, 100);

    let group = WireIdentifier::numeric(0);
    let stream = WireIdentifier::numeric(0);
    let topic = WireIdentifier::numeric(0);
    let assigned = |mux: &TestMux| -> Vec<u32> {
        let (_, mut partitions) = mux
            .streams()
            .consumer_group_member_assignment(&stream, &topic, &group, 100)
            .expect("member assignment present");
        partitions.sort_unstable();
        partitions
    };
    assert_eq!(
        assigned(&mux),
        vec![0, 1],
        "joined member owns both partitions"
    );

    // Add one partition (request-relative id 0 rebases to absolute id 2).
    mux.update(build_prepare(
        5,
        Operation::CreatePartitionsWithAssignments,
        &CreatePartitionsWithAssignmentsRequest {
            request: CreatePartitionsRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partitions_count: 1,
            },
            partitions: vec![assignment(0, 3)],
        },
    ))
    .expect("CreatePartitions apply succeeds");
    assert_eq!(
        assigned(&mux),
        vec![0, 1],
        "new partition waits for installation"
    );
    seed_installed_owners(&mux);
    assert_eq!(
        assigned(&mux),
        vec![0, 1, 2],
        "added partition must be reassigned to the member"
    );

    // Remove one partition; the member drops the highest id.
    mux.update(build_prepare(
        6,
        Operation::DeletePartitions,
        &iggy_binary_protocol::requests::partitions::DeletePartitionsRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partitions_count: 1,
        },
    ))
    .expect("DeletePartitions apply succeeds");
    seed_completed_lifecycles(&mux);
    assert_eq!(
        assigned(&mux),
        vec![0, 1],
        "removed partition must be dropped from the assignment"
    );
}

/// A disconnect (`remove_consumer_group_member`) drops the client from
/// every group it joined and rebalances its partitions onto the survivors.
#[compio::test]
async fn disconnect_removes_member_from_groups_and_rebalances() {
    use metadata::impls::metadata::StreamsFrontend;

    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-dc");
    seed_topic(
        &mux,
        2,
        0,
        "topic-dc",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    seed_create_consumer_group(&mux, 3, 0, 0, "cg"); // group id 0
    seed_join_consumer_group(&mux, 4, 0, 0, 0, 100);
    seed_join_consumer_group(&mux, 5, 0, 0, 0, 200);

    let stream = WireIdentifier::numeric(0);
    let topic = WireIdentifier::numeric(0);
    let group = WireIdentifier::numeric(0);
    let assigned = |client: u128| -> Option<Vec<u32>> {
        mux.streams()
            .consumer_group_member_assignment(&stream, &topic, &group, client)
            .map(|(_, mut partitions)| {
                partitions.sort_unstable();
                partitions
            })
    };
    // Two members, two partitions: each owns one.
    assert_eq!(assigned(100).map(|p| p.len()), Some(1));
    assert_eq!(assigned(200).map(|p| p.len()), Some(1));

    // Client 100 disconnects.
    mux.streams()
        .remove_consumer_group_member(100, iggy_common::IggyTimestamp::default(), 6, None);
    assert_eq!(assigned(200), Some(vec![1]));
    seed_installed_owners(&mux);

    assert_eq!(
        assigned(100),
        None,
        "disconnected client must leave the group"
    );
    assert_eq!(
        assigned(200),
        Some(vec![0, 1]),
        "survivor must take over the disconnected member's partitions"
    );
}
