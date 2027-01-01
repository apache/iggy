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

/// Build a partition-plane `RepairRangeReply` as the serving peer would
/// send it. Only the fields the receive path reads are stamped: routing
/// (`group`, `partition_incarnation`), session (`peer`, `nonce`), and verdict.
fn build_repair_range_reply(
    namespace: IggyNamespace,
    partition_incarnation: u64,
    peer: u8,
    command: Command,
    nonce: u128,
    op: u64,
) -> MessageBag {
    let header_size = size_of::<RepairRangeReplyHeader>();
    let mut msg = Message::<RepairRangeReplyHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<RepairRangeReplyHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes form a valid RepairRangeReplyHeader");
    header.command = command;
    header.size = u32::try_from(header_size).expect("header size fits u32");
    header.replica = peer;
    header.nonce = nonce;
    header.op = op;
    header.group = namespace.inner();
    header.partition_incarnation = partition_incarnation;
    MessageBag::RepairRangeReply(msg)
}

/// Receive half of the inverted-range fix: a `RepairDone` landing on a
/// session whose floor the commit walk already passed must close the
/// session. Verifying the moot floor kept it armed while the walk ran to
/// the fetch ceiling, and the next chunk request was `9..=8`.
#[compio::test]
async fn repair_done_over_a_passed_floor_closes_the_session() {
    const NONCE: u128 = 13;
    const PEER: u8 = 1;
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-repair-ceiling");
    seed_topic(&mux, 2, 0, "topic-repair-ceiling", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    // The repair peer must be a member of the group it repairs from.
    let ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(&shard),
        Rc::new(config),
        CLUSTER_ID,
        0,
        2,
    ));
    reconcile_pass(&ctx).await;

    let ns = IggyNamespace::new(0, 0, 0);
    let served = iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partition_id: Some(0),
        offset: 0,
        ack: AckLevel::NoAck,
    };
    {
        let partitions = shard.plane.partitions();
        let partition = partitions
            .get_mut_by_ns(&ns)
            .expect("partition is materialised");
        partition.set_repair(Some(RepairSession {
            nonce: NONCE,
            view: 0,
            from_op: 1,
            commit_to_op: 8,
            fetch_to_op: 8,
            floor: None,
            peer: PEER,
            idle_ticks: 0,
            floor_pulled_from: 0,
            requested_from: Some(1),
        }));
        for op in 1..=8 {
            let parent = partition.consensus().last_prepare_checksum();
            let group = partition.consensus().group();
            let cluster = partition.consensus().cluster();
            let body = served.to_bytes();
            let mut body = body.to_vec();
            body.extend_from_slice(&0_u64.to_le_bytes());
            let total = size_of::<PrepareHeader>() + body.len();
            let mut prepare = Message::<PrepareHeader>::new(total);
            prepare.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
            let incarnation = partition.created_revision();
            let prepare = prepare.transmute_header(|old, header| {
                *header = old;
                header.command = Command::Prepare;
                header.operation = Operation::StoreConsumerOffset;
                header.size = u32::try_from(total).unwrap();
                header.op = op;
                header.partition_incarnation = incarnation;
                header.retry_capacity =
                    u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
                header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
                header.session = 1;
                header.request = op;
                header.parent = parent;
                header.group = group;
                header.cluster = cluster;
                header.checksum = header.identity_checksum();
            });
            partition
                .apply_repaired_prepare(consensus::seal_prepare_checksum(prepare))
                .await;
            if op < 8 {
                partition.consensus().advance_commit_max(op);
                partition.commit_journal(partitions.config()).await;
            }
        }
        assert_eq!(partition.consensus().commit_min(), 7);
        partition.consensus().advance_commit_max(8);
        partition.recovered_durable_offset = Some(10);
        let repair = partition.repair_mut().expect("repair remains armed");
        repair.floor = Some(5);
    }

    Box::pin(compio::time::timeout(
        std::time::Duration::from_secs(5),
        async {
            loop {
                let incarnation = shard
                    .plane
                    .partitions()
                    .get_by_ns(&ns)
                    .expect("partition remains materialised")
                    .created_revision();
                shard
                    .on_message(build_repair_range_reply(
                        ns,
                        incarnation,
                        PEER,
                        Command::RepairDone,
                        NONCE,
                        8,
                    ))
                    .await;
                if shard
                    .plane
                    .partitions()
                    .get_by_ns(&ns)
                    .is_some_and(|partition| partition.repair().is_none())
                {
                    break;
                }
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        },
    ))
    .await
    .expect("repair finishes after its WAL becomes durable");

    let partitions = shard.plane.partitions();
    let partition = partitions
        .get_mut_by_ns(&ns)
        .expect("partition survives the reply");
    assert_eq!(partition.consensus().commit_min(), 8);
    assert!(
        partition.repair().is_none(),
        "a walk that reached the fetch ceiling leaves nothing to request"
    );
}

/// Permanent-tombstone-wedge regression: a teardown whose disk delete
/// fails sets the tombstone and removes the `shards_table` row but never
/// enqueues `ConfirmRemove`, so the tombstone never lifts. If the same
/// `(stream, topic, partition)` is then recreated, `ns` is back in the
/// committed target: the additions pass used to see `contains +
/// is_tombstoned` and defer forever while the removals pass no longer
/// treated `ns` as a ghost, fencing the partition for good and dropping
/// every data-plane frame. The additions pass must instead notice the
/// recorded delete failure (no `ConfirmRemove` in flight) and re-drive
/// teardown, retrying the delete so the partition recovers.
#[compio::test]
async fn reconcile_recovers_permanently_wedged_tombstone() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-wedge");
    seed_topic(&mux, 2, 0, "topic-wedge", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    assert!(partitions.contains(&ns));
    let partition_root = ctx.config.get_partition_path(0, 0, 0);
    assert!(std::path::Path::new(&partition_root).exists());

    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "topic-wedge",
        vec![assignment(0, 1)],
    );

    // Reconstruct the post-failed-teardown state: tombstone set +
    // shards_table row gone + a `FailureCause::Delete` record, but the
    // partition still in the map and its directory still on disk (the
    // disk delete "failed"). `ns` is still in the committed target, so
    // this is the recreate-after-failed-delete shape. The injected
    // record's `next_retry_at` is captured now, so it is already due by
    // the time teardown checks the backoff (the monotonic clock only
    // advances).
    partitions.tombstone(ns);
    shard.shards_table().remove(&ns);
    ctx.failure_state.borrow_mut().insert(
        (ns, FailureCause::Delete),
        FailureRecord {
            attempts: 1,
            next_retry_at: Instant::now(),
        },
    );

    // Pass 1: additions must re-drive teardown (the delete now succeeds,
    // the directory is present), enqueue `ConfirmRemove`, and the inline
    // pump drops the partition + clears the tombstone. Without the fix
    // this pass defers and leaves the partition tombstoned forever.
    reconcile_pass(&ctx).await;
    assert!(
        !partitions.contains(&ns),
        "re-driven teardown must drop the wedged partition"
    );
    assert!(
        !partitions.is_tombstoned(&ns),
        "ConfirmRemove must clear the tombstone once the delete succeeds"
    );
    assert!(
        !std::path::Path::new(&partition_root).exists(),
        "re-driven teardown must delete the on-disk hierarchy"
    );

    // Pass 2: with the tombstone cleared the partition rebuilds fresh
    // and is addressable again.
    reconcile_pass(&ctx).await;
    assert!(
        partitions.contains(&ns),
        "partition must rebuild fresh after the wedge is cleared"
    );
    assert!(!partitions.is_tombstoned(&ns));
    assert_eq!(
        shard.shards_table().shard_for(ns),
        Some(0),
        "rebuilt partition must be addressable through shards_table"
    );
    assert!(
        std::path::Path::new(&partition_root).exists(),
        "rebuilt partition must recreate its on-disk hierarchy"
    );
}

/// The wedge fix must not break the legitimate defer: when teardown's
/// disk delete SUCCEEDED a `ConfirmRemove` is in flight, so the
/// additions pass must still defer the rebuild to the post-drain wake
/// rather than re-driving teardown. The absence of a
/// `FailureCause::Delete` record is exactly what separates this from the
/// wedge, so none is injected here.
#[compio::test]
async fn reconcile_defers_rebuild_while_confirm_remove_in_flight() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-defer");
    seed_topic(&mux, 2, 0, "topic-defer", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    assert!(partitions.contains(&ns));
    let partition_root = ctx.config.get_partition_path(0, 0, 0);

    // Post-successful-teardown, pre-drain state: tombstone set +
    // shards_table row gone, NO delete failure (the disk delete
    // succeeded and a `ConfirmRemove` is queued). The partition is left
    // in the map to model the not-yet-drained pump queue.
    partitions.tombstone(ns);
    shard.shards_table().remove(&ns);

    // A pass with no inline drain must defer: the partition stays in the
    // map, stays tombstoned, and its directory is untouched (teardown
    // was NOT re-driven).
    Box::pin(reconcile_once(&ctx)).await;
    assert!(
        partitions.contains(&ns),
        "defer must leave the partition in the map"
    );
    assert!(
        partitions.is_tombstoned(&ns),
        "defer must not clear the tombstone"
    );
    assert!(
        std::path::Path::new(&partition_root).exists(),
        "defer must not re-drive teardown: the directory must remain"
    );
}

/// A namespace tombstoned before it was ever materialised is a boot-time
/// damage verdict (a refused segment chain, an untrusted superblock): its
/// files are still on disk and no `ConfirmRemove` is coming. The
/// additions pass must not rebuild it -- `build_partition_fresh` would
/// plant segment 0 over the refused files and the partition would serve
/// empty -- and it must stay unrouted so the loss stays visible.
#[compio::test]
async fn reconcile_never_rebuilds_tombstoned_unmaterialised_namespace() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-fence");
    seed_topic(&mux, 2, 0, "topic-fence", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    // Boot-fence shape: the verdict lands during partition load, before
    // anything is inserted, so the namespace is tombstoned but absent
    // from the map while still in the committed target.
    partitions.tombstone(ns);

    reconcile_pass(&ctx).await;

    assert!(
        !partitions.contains(&ns),
        "tombstoned namespace must not be rebuilt"
    );
    assert!(
        partitions.is_tombstoned(&ns),
        "the boot fence must survive the pass"
    );
    assert_eq!(
        shard.shards_table().shard_for(ns),
        None,
        "tombstoned namespace must stay unrouted"
    );
    let partition_root = ctx.config.get_partition_path(0, 0, 0);
    assert!(
        !std::path::Path::new(&partition_root).exists(),
        "no fresh build may touch the refused files' directory"
    );
}

/// Boot-fence exit: an operator deletes the fenced topic. The delete waits
/// for a lifecycle fence on every partition, and the fenced partition has
/// no log to install one, so its durable retirement fence completes it.
/// Teardown may remove the refused files and lift the tombstone only after
/// metadata finishes the delete, and a recreate of the recycled ids must
/// not inherit the fence.
#[compio::test]
async fn reconcile_lifts_boot_fence_once_namespace_leaves_target() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-fence-exit");
    seed_topic(&mux, 2, 0, "topic-fence-exit", vec![assignment(0, 1)]);

    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    let mux = &shard.plane.metadata().mux_stm;
    let revision = mux
        .streams()
        .created_revision_for_namespace(ns)
        .expect("committed partition records its revision");
    // Boot-fence shape with the refused files still at their real paths.
    partitions.fence(ns, revision);
    let partition_root = ctx.config.get_partition_path(0, 0, 0);
    std::fs::create_dir_all(&partition_root).expect("plant partition dir");
    let refused_log = format!("{partition_root}/00000000000000000000.log");
    std::fs::write(&refused_log, b"refused bytes").expect("plant refused log");

    let delete = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
    };
    mux.update(build_prepare(3, Operation::DeleteTopic, &delete))
        .expect("DeleteTopic apply succeeds");
    reconcile_pass(&ctx).await;

    let completions: Vec<_> = std::iter::from_fn(|| lanes.main.try_recv().ok())
        .filter_map(|frame| match frame {
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::MetadataSubmit(
                shard::MetadataSubmit::CompleteLifecycle { request, .. },
            )) => Some(request),
            shard::ShardFrame::Consensus { .. }
            | shard::ShardFrame::Replica { .. }
            | shard::ShardFrame::Lifecycle(_)
            | _ => None,
        })
        .collect();
    assert_eq!(
        completions.len(),
        1,
        "the fenced partition must complete the delete"
    );
    assert_eq!(
        completions[0].completions(),
        [LifecycleCompletion {
            topic_id: 0,
            partition_id: 0,
            partition_op: metadata::stm::lifecycle::RETIRED_PARTITION_OP,
        }]
    );
    assert_eq!(
        crate::partition_helpers::partition_retirement_fence(&ctx.config.get_system_path(), ns)
            .await
            .unwrap(),
        Some(revision),
        "the incarnation must be retired durably before the delete completes"
    );
    assert!(
        std::path::Path::new(&refused_log).exists(),
        "the refused files stay until metadata finishes the delete"
    );

    mux.update(build_prepare(
        4,
        Operation::CompleteLifecycle,
        &completions[0],
    ))
    .expect("CompleteLifecycle apply succeeds");
    reconcile_pass(&ctx).await;

    assert!(
        !partitions.is_tombstoned(&ns),
        "the fence must lift once the namespace leaves the committed target"
    );
    assert!(!partitions.contains(&ns));
    assert!(
        !std::path::Path::new(&partition_root).exists(),
        "teardown must delete the refused files before lifting the fence"
    );

    // Recreate the same ids: slab keys recycle, so the fresh topic gets
    // an identical namespace and must materialise cleanly.
    seed_topic(mux, 5, 0, "topic-fence-reborn", vec![assignment(0, 1)]);
    reconcile_pass(&ctx).await;
    assert!(
        partitions.contains(&ns),
        "a recreate of the recycled ids must not inherit the lifted fence"
    );
    assert!(!partitions.is_tombstoned(&ns));
}

#[compio::test]
async fn given_a_fenced_partition_only_this_node_stores_in_a_larger_cluster_when_deleted_should_complete_the_delete()
 {
    const NODES: u8 = 3;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    let solo = IggyNamespace::new(0, 0, 0);
    let shared = IggyNamespace::new(1, 0, 0);
    mux.streams()
        .seed_namespace_on(solo, 1, 0, iggy_common::Durability::Persisted, &[0]);
    mux.streams()
        .seed_namespace_on(shared, 2, 0, iggy_common::Durability::Persisted, &[0, 1]);
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(&shard),
        Rc::new(config),
        CLUSTER_ID,
        0,
        NODES,
    ));
    let stm = &shard.plane.metadata().mux_stm;
    for namespace in [solo, shared] {
        let revision = stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        shard.plane.partitions().fence(namespace, revision);
    }
    for (op, stream_id) in [(10, 0), (11, 1)] {
        stm.update(build_prepare(
            op,
            Operation::DeleteTopic,
            &DeleteTopicRequest {
                stream_id: WireIdentifier::numeric(stream_id),
                topic_id: WireIdentifier::numeric(0),
            },
        ))
        .expect("DeleteTopic apply succeeds");
    }

    reconcile_retired_lifecycles(&ctx).await;

    let (_, batches) = drain_lifecycle_reports(&lanes);
    let completed: Vec<_> = batches
        .iter()
        .map(|(request, _)| request.completions().to_vec())
        .collect();
    assert_eq!(
        completed,
        [vec![LifecycleCompletion {
            topic_id: 0,
            partition_id: 0,
            partition_op: metadata::stm::lifecycle::RETIRED_PARTITION_OP,
        }]],
        "only the partition no other node stores may complete through its fence"
    );
}

/// A delete of a partition whose members lost their copies: each such
/// member retires its copy and reports it, and once too few members still
/// hold one to elect a primary, a member completes the target, since no
/// log can install its fence any more.
#[compio::test]
async fn given_a_deleted_partition_whose_members_lost_their_copies_when_reconciling_should_complete_once_too_few_can_elect()
 {
    const NODES: u8 = 3;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    let namespace = IggyNamespace::new(0, 0, 0);
    mux.streams().seed_namespace_on(
        namespace,
        1,
        0,
        iggy_common::Durability::Persisted,
        &[0, 1, 2],
    );
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(&shard),
        Rc::new(config),
        CLUSTER_ID,
        0,
        NODES,
    ));
    let stm = &shard.plane.metadata().mux_stm;
    let revision = stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    shard.plane.partitions().fence(namespace, revision);
    stm.update(build_prepare(
        10,
        Operation::DeleteTopic,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        },
    ))
    .expect("DeleteTopic apply succeeds");
    let completion = |partition_op| LifecycleCompletion {
        topic_id: 0,
        partition_id: 0,
        partition_op,
    };
    let in_flight = Rc::clone(&ctx.lifecycle_reports.batch_in_flight);
    let release = |reply: Sender<bool>| async move {
        reply.try_send(true).unwrap();
        compio::time::timeout(Duration::from_secs(5), async {
            while in_flight.get() {
                compio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap();
    };

    reconcile_retired_lifecycles(&ctx).await;
    let (_, mut batches) = drain_lifecycle_reports(&lanes);
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].0.completions(),
        [completion(retired_member_op(0))],
        "a member that lost its copy retires it, and one of three cannot finish"
    );
    assert_eq!(
        crate::partition_helpers::partition_retirement_fence(
            &ctx.config.get_system_path(),
            namespace
        )
        .await
        .unwrap(),
        Some(revision),
        "the copy is retired durably before it is reported"
    );
    let (request, reply) = batches.pop().unwrap();
    stm.update(build_prepare(11, Operation::CompleteLifecycle, &request))
        .expect("CompleteLifecycle apply succeeds");
    release(reply).await;

    reconcile_retired_lifecycles(&ctx).await;
    let (_, batches) = drain_lifecycle_reports(&lanes);
    assert!(
        batches.is_empty(),
        "two members still hold a copy and can elect the primary that fences it"
    );

    let other =
        CompleteLifecycleRequest::new(10, 0, vec![completion(retired_member_op(1))]).unwrap();
    stm.update(build_prepare(12, Operation::CompleteLifecycle, &other))
        .expect("another member's retirement applies");
    assert!(stm.streams().lifecycle_pending(10));
    reconcile_retired_lifecycles(&ctx).await;
    let (_, mut batches) = drain_lifecycle_reports(&lanes);
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].0.completions(),
        [completion(RETIRED_PARTITION_OP)],
        "one member left cannot elect, so the target completes"
    );
    let (request, _) = batches.pop().unwrap();
    stm.update(build_prepare(13, Operation::CompleteLifecycle, &request))
        .expect("the final completion applies");
    assert!(
        !stm.streams().lifecycle_pending(10),
        "the delete finishes and frees the topic"
    );
}

/// Four members elect with three votes and commit with two, so two lost
/// copies leave survivors that could commit under a primary but cannot
/// elect one. The target completes then, or the delete would wait forever.
#[compio::test]
async fn given_four_members_when_two_lost_their_copies_should_complete_the_delete() {
    const NODES: u8 = 4;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    let namespace = IggyNamespace::new(0, 0, 0);
    mux.streams().seed_namespace_on(
        namespace,
        1,
        0,
        iggy_common::Durability::Persisted,
        &[0, 1, 2, 3],
    );
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(&shard),
        Rc::new(config),
        CLUSTER_ID,
        0,
        NODES,
    ));
    let stm = &shard.plane.metadata().mux_stm;
    stm.update(build_prepare(
        10,
        Operation::DeleteTopic,
        &DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
        },
    ))
    .expect("DeleteTopic apply succeeds");
    let completion = |partition_op| LifecycleCompletion {
        topic_id: 0,
        partition_id: 0,
        partition_op,
    };
    // This node kept its copy; nodes 1 and 2 came back without theirs.
    assert!(!shard.plane.partitions().is_tombstoned(&namespace));
    for (op, node) in [(11, 1), (12, 2)] {
        let retired =
            CompleteLifecycleRequest::new(10, 0, vec![completion(retired_member_op(node))])
                .unwrap();
        stm.update(build_prepare(op, Operation::CompleteLifecycle, &retired))
            .expect("a member's retirement applies");
    }

    reconcile_retired_lifecycles(&ctx).await;
    let (_, batches) = drain_lifecycle_reports(&lanes);
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0].0.completions(),
        [completion(RETIRED_PARTITION_OP)],
        "two copies left cannot elect a primary of four"
    );
}

/// A built partition refuses every request stamped below its create op, so
/// a session that ended before the create needs no barrier there.
#[compio::test]
async fn given_a_created_partition_when_built_should_start_at_its_create_op() {
    const TOPIC_OP: u64 = 9;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream");
    seed_topic(&mux, TOPIC_OP, 0, "topic", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    let namespace = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    let partition = partitions
        .get_by_ns(&namespace)
        .expect("the passes built the partition");
    let ended_before = |metadata_watermark| {
        [SessionIdentity {
            client_id: 1,
            session: 1,
            metadata_watermark,
        }]
    };
    assert_eq!(
        partition.sessions_retired(&ended_before(TOPIC_OP), TOPIC_OP),
        BatchRetirement::Retired
    );
    assert_eq!(
        partition.sessions_retired(&ended_before(TOPIC_OP + 1), TOPIC_OP + 1),
        BatchRetirement::Owed(Vec::new()),
        "the frontier stops at the create op"
    );
}

#[compio::test]
async fn given_retirement_fence_when_topic_recreated_between_passes_should_rebuild() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream");
    seed_topic(&mux, 2, 0, "old", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let namespace = IggyNamespace::new(0, 0, 0);
    let old_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| inner.revision);
    shard.plane.partitions().fence(namespace, old_revision);
    crate::partition_helpers::record_partition_retirement_fence(
        &ctx.config.get_system_path(),
        namespace,
        old_revision,
    )
    .await
    .unwrap();
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "new",
        vec![assignment(0, 1)],
    );
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(!shard.plane.partitions().is_tombstoned(&namespace));
    assert!(
        shard.plane.partitions().contains(&namespace),
        "a fence for the deleted incarnation must not strand its replacement"
    );
}

/// Two topics of 513 fenced partitions give one delete two more targets
/// than one batch holds.
#[compio::test]
async fn given_more_failed_targets_than_one_batch_when_retiring_should_write_only_the_reported_batch()
 {
    const TOPICS: u32 = 2;
    const PARTITIONS_PER_TOPIC: u32 = 513;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "retired-stream");
    for topic_id in 0..TOPICS {
        seed_topic(
            &mux,
            u64::from(topic_id) + 2,
            0,
            &format!("retired-topic-{topic_id}"),
            (0..PARTITIONS_PER_TOPIC)
                .map(|partition_id| {
                    assignment(
                        partition_id,
                        u64::from(topic_id * PARTITIONS_PER_TOPIC + partition_id) + 1,
                    )
                })
                .collect(),
        );
    }
    let (shard, lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let stm = &shard.plane.metadata().mux_stm;
    let namespaces: Vec<_> = (0..TOPICS)
        .flat_map(|topic_id| {
            (0..PARTITIONS_PER_TOPIC).map(move |partition_id| {
                IggyNamespace::new(0, topic_id as usize, partition_id as usize)
            })
        })
        .collect();
    for &namespace in &namespaces {
        let revision = stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        shard.plane.partitions().fence(namespace, revision);
    }
    stm.update(build_prepare(
        u64::from(TOPICS) + 2,
        Operation::DeleteStream,
        &DeleteStreamRequest {
            stream_id: WireIdentifier::numeric(0),
        },
    ))
    .expect("DeleteStream apply succeeds");

    reconcile_retired_lifecycles(&ctx).await;

    let (_, batches) = drain_lifecycle_reports(&lanes);
    assert_eq!(batches.len(), 1, "a pass reports one batch");
    let reported: Vec<_> = batches[0]
        .0
        .completions()
        .iter()
        .map(|completion| {
            IggyNamespace::new(
                0,
                completion.topic_id as usize,
                completion.partition_id as usize,
            )
        })
        .collect();
    let system_path = ctx.config.get_system_path();
    let mut written = Vec::new();
    for &namespace in &namespaces {
        if crate::partition_helpers::partition_retirement_fence(&system_path, namespace)
            .await
            .unwrap()
            .is_some()
        {
            written.push(namespace);
        }
    }
    assert_eq!(
        written.len(),
        LIFECYCLE_COMPLETIONS_MAX,
        "a pass must write fences only for the batch it reports"
    );
    assert_eq!(written, reported);
}

/// The sibling guard: while the namespace is STILL in the committed
/// target, the fenced-ghost sweep must not touch it -- only an operator
/// delete authorises destroying the bytes the fence guards. (The
/// additions-pass half of this is covered by
/// `reconcile_never_rebuilds_tombstoned_unmaterialised_namespace`.)
#[compio::test]
async fn reconcile_keeps_boot_fence_while_namespace_in_target() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-fence-hold");
    seed_topic(&mux, 2, 0, "topic-fence-hold", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    partitions.tombstone(ns);
    let partition_root = ctx.config.get_partition_path(0, 0, 0);
    std::fs::create_dir_all(&partition_root).expect("plant partition dir");
    let refused_log = format!("{partition_root}/00000000000000000000.log");
    std::fs::write(&refused_log, b"refused bytes").expect("plant refused log");

    reconcile_pass(&ctx).await;

    assert!(
        partitions.is_tombstoned(&ns),
        "the fence must hold while the namespace is committed"
    );
    assert!(
        std::path::Path::new(&refused_log).exists(),
        "the refused files must stay untouched while the fence holds"
    );
}

/// Backstop at the pump: an `InsertOwned` staged before a tombstone
/// landed must be discarded at apply, not routed. Applying it would put
/// the namespace in `partitions` + `shards_table` while the tombstone
/// stands, and the plane drops requests for tombstoned namespaces
/// without replying, so every client would hang to its read timeout.
#[compio::test]
async fn apply_discards_insert_owned_for_tombstoned_namespace() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-race");
    seed_topic(&mux, 2, 0, "topic-race", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();

    // Stage the build without applying it, then fence: models a
    // tombstone landing between the reconciler pass and the pump drain.
    Box::pin(reconcile_once(&ctx)).await;
    assert!(shard.has_staged_insert_owned(ns));
    partitions.tombstone(ns);
    shard.apply_reconcile_ops();

    assert!(
        !partitions.contains(&ns),
        "InsertOwned for a tombstoned namespace must be discarded"
    );
    assert!(
        partitions.is_tombstoned(&ns),
        "the discard must not clear the tombstone"
    );
    assert_eq!(
        shard.shards_table().shard_for(ns),
        None,
        "the discarded build must not route the namespace"
    );

    // The follow-up pass sees the same tombstone before building, so the
    // namespace stays dark instead of looping build-and-discard.
    reconcile_pass(&ctx).await;
    assert!(!partitions.contains(&ns));
    assert!(
        !shard.has_staged_insert_owned(ns),
        "no second build may be staged while the tombstone stands"
    );
}

/// A deferred rebuild is pending work. The wake the pump fires after
/// draining `ConfirmRemove` carries no partition change (dropping a
/// partition is not a metadata commit), so if the deferring check let the
/// namespace leave the work set, the rebuild would never run, the
/// namespace would stay unroutable, and every parked data-plane frame
/// would hang until the client timed out.
#[compio::test]
async fn reconcile_rebuilds_after_deferred_confirm_remove_drains() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-defer-skip");
    seed_topic(&mux, 2, 0, "topic-defer-skip", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    assert!(partitions.contains(&ns));

    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "topic-defer-skip",
        vec![assignment(0, 1)],
    );

    // Post-successful-teardown, pre-drain state: fenced, unlinked, and a
    // `ConfirmRemove` queued but not yet applied. `ns` is still in the
    // committed target, so the additions pass can only defer the rebuild.
    partitions.tombstone(ns);
    shard.shards_table().remove(&ns);
    delete_partitions_from_disk(
        ns.stream_id(),
        ns.topic_id(),
        ns.partition_id(),
        partitions.config(),
    )
    .await
    .expect("teardown disk delete succeeds");
    shard.enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace: ns });

    Box::pin(reconcile_once(&ctx)).await;
    assert!(
        partitions.is_tombstoned(&ns),
        "the pass under test must be the deferring one"
    );

    // Pump drains: partition dropped, tombstone cleared, reconciler woken.
    // No commit happened, so only the work set brings the namespace back.
    shard.apply_reconcile_ops();
    assert!(!partitions.contains(&ns));
    assert!(
        ctx.pending.borrow().contains(&ns),
        "a deferring check must keep its namespace in the work set"
    );

    reconcile_pass(&ctx).await;
    assert!(
        partitions.contains(&ns),
        "the deferred rebuild must materialise once the drop drains"
    );
    assert_eq!(
        shard.shards_table().shard_for(ns),
        Some(0),
        "rebuilt partition must be addressable again"
    );
}

/// `fence_partition_for_rebuild` tombstones the partition and drops its
/// routing row, and the end of its quarantine queues `ConfirmRemove`. No
/// metadata commit is involved, so an idle partition on a converged shard
/// has nothing but the drain to bring it back.
#[compio::test]
async fn given_converged_shard_when_quarantine_of_idle_partition_drains_should_rebuild_it() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-quarantine");
    seed_topic(&mux, 2, 0, "topic-quarantine", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();

    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(partitions.contains(&ns));

    partitions.tombstone(ns);
    shard.shards_table().remove(&ns);
    reconcile_pass(&ctx).await;
    shard.enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace: ns });
    shard.apply_reconcile_ops();
    assert!(!partitions.contains(&ns));

    reconcile_pass(&ctx).await;
    assert!(
        partitions.contains(&ns),
        "the drain of the quarantine must rebuild the partition"
    );
    assert_eq!(
        shard.shards_table().shard_for(ns),
        Some(0),
        "the rebuilt partition must be routable again"
    );
}

#[compio::test]
async fn given_failed_quarantine_when_reconciler_runs_should_retry_teardown_and_rebuild() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-qfail");
    seed_topic(&mux, 2, 0, "topic-qfail", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();

    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(partitions.contains(&ns));

    partitions.tombstone(ns);
    shard.shards_table().remove(&ns);
    let failures_before = shard.metrics().partitions_reconcile_failures_value();
    shard.note_quarantine_failed(ns);

    // First pass consumes the quarantine failure, increments the failure metric,
    // and records `FailureCause::Unmount` backoff.
    reconcile_pass(&ctx).await;
    assert_eq!(
        shard.metrics().partitions_reconcile_failures_value(),
        failures_before + 1
    );
    assert!(ctx.has_failure(ns, FailureCause::Unmount));

    // Expire backoff and run again: reconciler drives PartitionFiles::Keep teardown
    // and enqueues ConfirmRemove, then rebuilds the partition from disk.
    for record in ctx.failure_state.borrow_mut().values_mut() {
        record.next_retry_at = Instant::now();
    }
    reconcile_pass(&ctx).await;
    shard.apply_reconcile_ops();
    assert!(!partitions.contains(&ns));

    reconcile_pass(&ctx).await;
    assert!(
        partitions.contains(&ns) && !partitions.is_tombstoned(&ns),
        "reconciler must rebuild partition after failed quarantine teardown"
    );
}

/// Only the partition's own incarnation can call it stale. A live
/// partition that lost its routing row matches the committed one, so the
/// pass rewrites the row and its files stay.
#[compio::test]
async fn given_live_partition_when_its_routing_row_is_lost_should_rewrite_the_row_and_keep_its_files()
 {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-lost-row");
    seed_topic(&mux, 2, 0, "topic-lost-row", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);
    let partitions = shard.plane.partitions();
    let partition_dir = ctx.config.get_partition_path(0, 0, 0);

    reconcile_pass(&ctx).await;
    assert!(partitions.contains(&ns));
    shard.shards_table().remove(&ns);
    reconcile_pass(&ctx).await;

    assert!(
        partitions.contains(&ns) && !partitions.is_tombstoned(&ns),
        "the live partition must not be torn down"
    );
    assert_eq!(
        shard.shards_table().shard_for(ns),
        Some(0),
        "its routing row must come back"
    );
    assert_eq!(
        shard.shards_table().epoch_for(ns),
        partitions.with_partition(&ns, IggyPartition::created_revision),
        "the row must carry the live incarnation"
    );
    assert!(
        Path::new(&partition_dir).exists(),
        "its files must stay on disk"
    );
}

#[compio::test]
async fn given_a_parked_poll_when_reconciler_tombstones_the_partition_should_wake_before_confirm_remove()
 {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    mux.users().ensure_root_user("iggy", "password-hash");
    seed_stream(&mux, 1, "stream-tombstone-wake");
    seed_topic(&mux, 2, 0, "topic-tombstone-wake", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    reconcile_pass(&ctx).await;
    assert!(shard.plane.partitions().contains(&ns));

    let metadata = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .poll_metadata(ns, None, 41)
        .expect("poll metadata");
    let request = shard::DeferredPollRequest::new(
        partitions::PollingConsumer::Consumer(1, 0),
        partitions::PollingArgs::new(iggy_common::PollingStrategy::offset(0), 1, false),
        metadata,
        shard::DeferredPollContext {
            session: None,
            user_id: 0,
            credential: None,
            quota: shard::PollQuotaIdentity::Session(41),
            primary: false,
        },
        iggy_common::DeferredPollOptions {
            max_wait: Duration::from_secs(5).into(),
            min_count: 1,
            request_timeout: Duration::from_secs(15).into(),
            ..Default::default()
        },
    )
    .with_deadlines(u64::MAX, u64::MAX);
    let (reply_tx, reply_rx) = shard::channel(1);
    shard.admit_deferred_poll(ns, request, &reply_tx);
    shard.service_deferred_polls().await;
    let initial = reply_rx.try_recv();
    assert!(
        matches!(initial, Err(crossfire::TryRecvError::Empty)),
        "the poll must park while the partition is empty and live: {initial:?}"
    );

    // Delete the topic so the reconciler tombstones the partition and removes
    // its routing row; run `reconcile_once` without draining `ConfirmRemove`.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    Box::pin(reconcile_once(&ctx)).await;
    assert!(
        shard.plane.partitions().is_tombstoned(&ns),
        "reconcile_once must tombstone the departing partition"
    );
    assert!(
        shard.plane.partitions().contains(&ns),
        "ConfirmRemove has not drained yet"
    );

    shard.service_deferred_polls().await;
    let reply = reply_rx.try_recv();
    assert!(
        matches!(
            reply,
            Ok(shard::PartitionReadReply::Rejected(
                iggy_common::IggyError::TransientNotAccepted
            ))
        ),
        "the parked poll must wake at the tombstone before ConfirmRemove: {reply:?}"
    );
    assert!(reply_rx.try_recv().is_err(), "one answer");
}
