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
use futures::FutureExt as _;

/// Makes the next repair step due and runs the pass that takes it.
async fn repair_pass(ctx: &ReconcilerCtx) {
    ctx.next_repair_at.set(Some(Instant::now()));
    reconcile_pass(ctx).await;
}

/// More repair passes than a cycle of any test here takes. A walk that
/// does not get where a test waits for it then fails the test, and does
/// not hang it.
const REPAIR_PASSES_MAX: usize = 64;

/// Runs repair passes until `is_reached` holds for the walk that the
/// cycle goes on with, and returns the cycle.
async fn repair_passes_until(
    ctx: &ReconcilerCtx,
    is_reached: impl Fn(Option<RepairWalk>) -> bool,
) -> RepairCycle {
    for _ in 0..REPAIR_PASSES_MAX {
        repair_pass(ctx).await;
        let cycle = ctx
            .repair_cycle
            .get()
            .expect("a repair pass must start a cycle or go on with it");
        if is_reached(cycle.next) {
            return cycle;
        }
    }
    panic!("the repair cycle must get there within {REPAIR_PASSES_MAX} passes");
}

/// Runs the slices of one repair cycle and returns the cycle as its last
/// slice left it. The next repair pass ends the cycle.
async fn repair_slices(ctx: &ReconcilerCtx) -> RepairCycle {
    repair_passes_until(ctx, |next| next.is_none()).await
}

/// A stream with one topic of one partition costs the walk over the tree
/// three visits: its slot, the slot of its topic and its partition.
const STREAMS_PER_SLICE: usize = VISITS_PER_YIELD / 3;

/// Shard 0 of a node that stores `streams` streams of one partition each
/// and owns none of them. Its boot round is over. The seed takes ops
/// `1..=2 * streams` and consensus groups `1..=streams`.
fn build_routing_only_shard(
    tmp: &TempDir,
    streams: usize,
) -> impl Future<Output = (Rc<TestShard>, ReconcilerCtx)> {
    let mux = TestMux::default();
    for stream in 0..u32::try_from(streams).unwrap() {
        let op = u64::from(stream) * 2 + 1;
        seed_stream(&mux, op, &format!("stream-{stream}"));
        seed_topic(
            &mux,
            op + 1,
            stream,
            "topic",
            vec![assignment(0, u64::from(stream) + 1)],
        );
    }
    // Heap-pinned: the shard and its reconcile passes outgrow clippy's `large_futures` cap.
    Box::pin(routing_only_shard(tmp, mux))
}

/// Shard 0 of a node that owns none of the partitions `mux` holds, so a
/// check writes a routing row and builds nothing. Its boot round is over.
fn routing_only_shard(
    tmp: &TempDir,
    mux: TestMux,
) -> futures::future::LocalBoxFuture<'_, (Rc<TestShard>, ReconcilerCtx)> {
    async move {
        const TOTAL_SHARDS: u16 = 2;
        let config = test_config(tmp);
        let shard = build_test_shard_in_mesh(0, &config, mux, TOTAL_SHARDS);
        let mut ctx = ReconcilerCtx::new(Rc::clone(&shard), Rc::new(config), CLUSTER_ID, 0, 1);
        // With shard 0 skipped, shard 1 owns every partition.
        ctx.partition_shards = PartitionShards::new(TOTAL_SHARDS, true);
        reconcile_pass(&ctx).await;
        reconcile_pass(&ctx).await;
        assert!(
            ctx.pending.borrow().is_empty(),
            "the boot round must converge"
        );
        (shard, ctx)
    }
    .boxed_local()
}

/// A delete+recreate of the same (stream, topic, partition) tuple
/// reuses the freed slab key, so the namespace is byte-identical but
/// its committed `created_revision` is greater. The reconciler must
/// notice the stale local partition (old segments / offsets / log),
/// tear it down, and rebuild fresh rather than keep serving the prior
/// incarnation under the recycled identity.
#[compio::test]
async fn reconcile_rebuilds_stale_partition_after_slab_key_reuse() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-reuse");
    seed_topic(&mux, 2, 0, "topic-reuse", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(0, 0, 0);
    assert!(shard.plane.partitions().contains(&ns));
    let epoch_before = shard
        .shards_table()
        .epoch_for(ns)
        .expect("materialised row carries an epoch");

    // Delete then recreate the SAME tuple. The STM frees + reuses
    // topic slab key 0, so `ns` is identical but `created_revision`
    // is strictly greater. The reconciler never ran between the two
    // commits, so the stale partition is still materialised here.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "topic-reuse",
        vec![assignment(0, 1)],
    );

    // Pass 1: detect the stale incarnation and tear it down. The
    // absent partition afterwards proves the old one was dropped, not
    // merely left in place.
    reconcile_pass(&ctx).await;
    assert!(
        !shard.plane.partitions().contains(&ns),
        "stale partition must be torn down before rebuild"
    );

    // Pass 2: rebuild fresh at the new epoch.
    reconcile_pass(&ctx).await;
    assert!(
        shard.plane.partitions().contains(&ns),
        "fresh partition must materialise after the teardown"
    );
    let epoch_after = shard.shards_table().epoch_for(ns);
    assert!(epoch_after.is_some(), "rebuilt row must carry an epoch");
    assert_ne!(
        epoch_after,
        Some(epoch_before),
        "rebuilt row must carry a new epoch, proving the stale partition was replaced"
    );
}

/// The window between the recreate committing and the reconciler
/// converging is a data-loss race: the namespace is byte-identical across
/// incarnations, so a `SendMessages` arriving inside it would otherwise be
/// journaled and acked against the PRIOR partition, which the reconciler
/// then deletes. The shard must refuse to serve until the epoch it stored
/// on the routing row matches the committed `created_revision` again.
#[compio::test]
async fn fence_denies_partition_request_until_recreated_incarnation_converges() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-fence");
    seed_topic(&mux, 2, 0, "topic-fence", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    reconcile_pass(&ctx).await;
    assert!(
        shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
        "a converged partition must serve normal traffic; the fence must not \
         deny the steady state"
    );

    // Delete + recreate the SAME tuple, reusing the freed slab key. No
    // reconcile pass runs in between, so the prior incarnation is still
    // materialised under the recycled identity.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "topic-fence",
        vec![assignment(0, 1)],
    );
    assert!(
        !shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
        "a send landing before the reconciler tears the prior incarnation down \
         must be denied; delivering it acks a batch that teardown then erases"
    );

    // Pass 1 tears the stale incarnation down, pass 2 rebuilds it at the
    // committed epoch; only then may traffic resume.
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(
        shard.plane.partitions().contains(&ns),
        "fresh partition must materialise after the teardown"
    );
    assert!(
        shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
        "traffic must resume once the rebuilt row carries the committed epoch"
    );
}

/// The fence proves an incarnation by pairing the committed
/// `created_revision` with the epoch on the routing row. Neither side alone
/// is a proof, so a missing row (not yet materialised) and a missing commit
/// (namespace deleted, teardown pending) both deny. Metadata operations
/// address no partition incarnation and must pass regardless.
#[compio::test]
async fn fence_denies_partition_request_when_incarnation_is_unverifiable() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-unverifiable");
    seed_topic(&mux, 2, 0, "topic-unverifiable", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    // Committed, but no reconcile pass has run: no row to prove against.
    assert!(
        shard.shards_table().epoch_for(ns).is_none(),
        "precondition: the routing row is written by the reconciler"
    );
    assert!(
        !shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
        "a committed namespace with no routing row cannot be proven current"
    );

    reconcile_pass(&ctx).await;

    // Deleted, teardown not yet applied: the row outlives the commit.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    assert!(
        shard.shards_table().epoch_for(ns).is_some(),
        "precondition: the row survives until the reconciler removes it"
    );
    assert!(
        !shard.serves_committed_incarnation(Operation::SendMessages, ns.inner()),
        "a namespace no longer committed must be denied even while its row lingers"
    );
    assert!(
        shard.serves_committed_incarnation(Operation::CreateStream, ns.inner()),
        "the fence guards partition operations only; metadata traffic carries \
         no partition incarnation"
    );
}

/// A converged shard keeps no work, so a tick checks nothing. A commit
/// puts only its own partitions in the work set.
#[compio::test]
async fn given_converged_shard_when_a_commit_lands_should_check_only_its_partitions() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-delta");
    seed_topic(&mux, 2, 0, "topic-delta", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(
        ctx.pending.borrow().is_empty(),
        "a converged shard must keep no work"
    );

    seed_topic(
        &shard.plane.metadata().mux_stm,
        3,
        0,
        "topic-delta-2",
        vec![assignment(0, 2)],
    );
    fold_changes(&ctx).await;
    let created = IggyNamespace::new(0, 1, 0);
    assert_eq!(
        *ctx.pending.borrow(),
        BTreeSet::from([created]),
        "only the new partition needs a check"
    );
    assert!(
        ctx.full_round.get().is_none(),
        "a commit must start no full round"
    );

    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(shard.plane.partitions().contains(&created));
    assert!(ctx.pending.borrow().is_empty());
}

/// A consumer group delete leaves its topic's partitions as they were, so
/// it puts none of them in the work set. Only the group sweep reads it.
#[compio::test]
async fn given_converged_shard_when_a_consumer_group_is_deleted_should_check_no_partition() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-group");
    seed_topic(
        &mux,
        2,
        0,
        "topic-group",
        vec![assignment(0, 1), assignment(1, 2)],
    );
    seed_create_consumer_group(&mux, 3, 0, 0, "group");
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(ctx.pending.borrow().is_empty());

    let mux = &shard.plane.metadata().mux_stm;
    seed_delete_consumer_group(mux, 4, 0, 0, 0);
    let (_, changes) = mux
        .streams()
        .revision_and_partition_changes(ctx.synced_revision.get());
    let kinds: Vec<PartitionChangeKind> = changes
        .expect("the feed holds the delete")
        .iter()
        .map(|change| change.kind)
        .collect();
    assert_eq!(
        kinds,
        vec![PartitionChangeKind::ConsumerGroupDeleted; 2],
        "the delete must record one change per partition"
    );
    fold_changes(&ctx).await;

    assert!(
        ctx.pending.borrow().is_empty(),
        "a group delete must not check its topic's partitions"
    );
}

/// A pass stops after `DISK_VISITS_PER_PASS` builds and says so, and the
/// next pass builds the rest.
#[compio::test]
async fn given_more_builds_than_one_pass_allows_when_reconciling_should_finish_in_the_next_pass() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    let partitions_count = DISK_VISITS_PER_PASS + 1;
    seed_stream(&mux, 1, "stream-wide");
    seed_topic(
        &mux,
        2,
        0,
        "topic-wide",
        (0..u32::try_from(partitions_count).unwrap())
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
            .collect(),
    );
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let partitions = shard.plane.partitions();

    assert!(
        Box::pin(reconcile_once(&ctx)).await,
        "the pass must stop at the cap"
    );
    let round = ctx
        .full_round
        .get()
        .expect("a capped pass must leave the boot round open");
    assert_eq!(round.trigger, FullRoundTrigger::Boot);
    assert_eq!(
        (round.work_set, round.visits),
        (partitions_count, DISK_VISITS_PER_PASS)
    );
    shard.apply_reconcile_ops();
    assert_eq!(partitions.namespaces().count(), DISK_VISITS_PER_PASS);

    assert!(
        !Box::pin(reconcile_once(&ctx)).await,
        "the next pass must build the rest"
    );
    assert!(
        ctx.full_round.get().is_none(),
        "the end of the round must log it and drop its record"
    );
    shard.apply_reconcile_ops();
    assert_eq!(partitions.namespaces().count(), partitions_count);
}

/// A capped pass resumes after the last namespace it checked. The next
/// pass runs at once, before the pump may apply what the capped pass
/// staged, so it must go on to the rest instead of tearing the same
/// partitions down again.
#[compio::test]
async fn given_capped_teardowns_not_yet_applied_when_the_next_pass_runs_should_tear_down_the_rest()
{
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    let partitions_count = DISK_VISITS_PER_PASS + 1;
    seed_stream(&mux, 1, "stream-teardown");
    seed_topic(
        &mux,
        2,
        0,
        "topic-teardown",
        (0..u32::try_from(partitions_count).unwrap())
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
            .collect(),
    );
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let partitions = shard.plane.partitions();
    while Box::pin(reconcile_once(&ctx)).await {
        shard.apply_reconcile_ops();
    }
    reconcile_pass(&ctx).await;
    assert_eq!(partitions.namespaces().count(), partitions_count);

    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    assert!(
        Box::pin(reconcile_once(&ctx)).await,
        "the teardowns must cap the pass"
    );
    assert!(
        !Box::pin(reconcile_once(&ctx)).await,
        "the next pass must reach the partition the cap left"
    );
    shard.apply_reconcile_ops();
    assert_eq!(partitions.namespaces().count(), 0);
}

/// A round ends after the last namespace the work set held when it
/// started. A create burst that adds more builds above the cursor than a
/// pass allows must not hold the round open, so a delete behind the
/// cursor is checked in the next round.
#[compio::test]
async fn given_create_burst_above_the_cursor_when_a_partition_behind_it_is_deleted_should_remove_it()
 {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-early");
    seed_topic(&mux, 2, 0, "topic-early", vec![assignment(0, 1)]);
    seed_stream(&mux, 3, "stream-burst");
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let partitions = shard.plane.partitions();
    let mux = &shard.plane.metadata().mux_stm;
    let early = IggyNamespace::new(0, 0, 0);
    reconcile_pass(&ctx).await;
    assert!(partitions.contains(&early));

    let burst_partitions = u32::try_from(DISK_VISITS_PER_PASS + 1).unwrap();
    let seed_burst_topic = |op: u64, topic_id: u32| {
        seed_topic(
            mux,
            op,
            1,
            &format!("topic-burst-{topic_id}"),
            (0..burst_partitions)
                .map(|partition_id| {
                    let group = topic_id * burst_partitions + partition_id;
                    assignment(partition_id, u64::from(group) + 2)
                })
                .collect(),
        );
    };
    seed_burst_topic(4, 0);
    assert!(
        Box::pin(reconcile_once(&ctx)).await,
        "the burst must cap the pass"
    );
    shard.apply_reconcile_ops();

    seed_delete_topic(mux, 5, 0, 0);
    for topic_id in 1..=3 {
        seed_burst_topic(5 + u64::from(topic_id), topic_id);
        Box::pin(reconcile_once(&ctx)).await;
        shard.apply_reconcile_ops();
    }

    assert!(
        !partitions.contains(&early),
        "the next round must remove the partition behind the cursor"
    );
}

/// The change feed and the pump's records must leave nothing for a full
/// reconcile. Random creates, deletes and recreates on two shards, with
/// passes and pump applies at random points, drain the work set. A repair
/// cycle then meets each routing row and each mounted partition, so it
/// starts no full round, and a full fill finds no action.
#[compio::test]
async fn given_random_partition_changes_when_the_work_set_drains_should_leave_a_full_reconcile_nothing()
 {
    const SEEDS: u64 = 32;
    const STEPS: u64 = 96;
    const TOTAL_SHARDS: u16 = 2;
    const MAX_TOPICS: usize = 4;
    const MAX_PARTITIONS: u32 = 3;
    const DRAIN_PASSES: usize = 16;
    for seed in 0..SEEDS {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "oracle-stream");
        let shard = build_test_shard_in_mesh(0, &config, mux, TOTAL_SHARDS);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
        let stm = &shard.plane.metadata().mux_stm;
        let topic_ids = || {
            stm.streams().read(|inner| {
                inner.items.get(0).map_or_else(Vec::new, |stream| {
                    stream
                        .topics
                        .iter_from(0)
                        .map(|(id, _)| id)
                        .collect::<Vec<_>>()
                })
            })
        };
        let mut rng = StdRng::seed_from_u64(seed);
        for op in 2..2 + STEPS {
            match rng.random_range(0..4) {
                0 if topic_ids().len() < MAX_TOPICS => {
                    let partitions = rng.random_range(1..=MAX_PARTITIONS);
                    let assignments = (0..partitions)
                        .map(|partition_id| {
                            assignment(partition_id, op * 16 + u64::from(partition_id))
                        })
                        .collect();
                    seed_topic(stm, op, 0, &format!("topic-{op}"), assignments);
                }
                1 => {
                    let topics = topic_ids();
                    if !topics.is_empty() {
                        let topic_id = topics[rng.random_range(0..topics.len())];
                        seed_delete_topic(stm, op, 0, u32::try_from(topic_id).unwrap());
                    }
                }
                2 => {
                    Box::pin(reconcile_once(&ctx)).await;
                }
                _ => shard.apply_reconcile_ops(),
            }
        }
        for _ in 0..DRAIN_PASSES {
            reconcile_pass(&ctx).await;
        }
        assert!(
            ctx.pending.borrow().is_empty(),
            "seed {seed}: the work set must drain: {:?}",
            ctx.pending.borrow()
        );

        let cycle = repair_slices(&ctx).await;
        assert_eq!(
            (cycle.unmatched, ctx.pending.borrow().len()),
            (0, 0),
            "seed {seed}: a cycle on a converged shard must find nothing to remove"
        );
        assert_eq!(
            (cycle.rows, cycle.mounted),
            (
                shard.shards_table().namespaces().len(),
                shard.plane.partitions().len()
            ),
            "seed {seed}: the cycle must compare each routing row and each mounted partition"
        );
        assert_eq!(
            (
                cycle.stored,
                shard.metrics().partitions_reconcile_repairs_value()
            ),
            (cycle.rows, 0),
            "seed {seed}: each committed partition must have its row, with nothing to repair"
        );

        fill_pending(&ctx, FullRoundTrigger::LostChangeFeed).await;
        let mut counters = PassCounters::default();
        assert!(
            !Box::pin(visit_pending(
                &ctx,
                StorageDates::read(&ctx.config.get_system_path())
                    .await
                    .unwrap(),
                &mut counters
            ))
            .await
        );
        assert_eq!(
            (counters.total(), counters.disk_visits),
            (0, 0),
            "seed {seed}: a full reconcile found work the change sources missed"
        );
        assert!(ctx.pending.borrow().is_empty());
    }
}

/// A build or a routing row staged before its topic's delete lands after
/// the delete was checked. Only the pump's record of the applied op brings
/// the ghost back to the reconciler.
#[compio::test]
async fn given_ops_staged_before_a_delete_when_the_pump_applies_them_should_remove_the_ghosts() {
    const TOTAL_SHARDS: u16 = 2;
    const PARTITIONS: u32 = 8;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "ghost-stream");
    seed_topic(
        &mux,
        2,
        0,
        "ghost-topic",
        (0..PARTITIONS)
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
            .collect(),
    );
    let shard = build_test_shard_in_mesh(0, &config, mux, TOTAL_SHARDS);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let namespaces: Vec<_> = (0..PARTITIONS as usize)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .collect();
    let owners: BTreeSet<_> = namespaces
        .iter()
        .map(|ns| ctx.partition_shards.shard_for(ns))
        .collect();
    assert_eq!(owners.len(), 2, "the topic must straddle both shards");

    Box::pin(reconcile_once(&ctx)).await;
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    Box::pin(reconcile_once(&ctx)).await;
    shard.apply_reconcile_ops();
    assert!(
        namespaces
            .iter()
            .any(|ns| shard.plane.partitions().contains(ns))
            && namespaces
                .iter()
                .any(|ns| shard.shards_table().shard_for(*ns) == Some(1)),
        "both kinds of ghost must have landed for this test to mean anything"
    );

    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    for ns in &namespaces {
        assert!(!shard.plane.partitions().contains(ns), "{ns:?}");
        assert_eq!(shard.shards_table().shard_for(*ns), None, "{ns:?}");
        let path = ctx
            .config
            .get_partition_path(ns.stream_id(), ns.topic_id(), ns.partition_id());
        assert!(!Path::new(&path).exists(), "{ns:?}");
    }
    assert!(ctx.pending.borrow().is_empty());
}

/// A commit that outgrows the change feed between two passes must not lose
/// the partitions it pushed out: the next pass fills the work set from the
/// whole tree.
#[compio::test]
async fn given_changes_the_feed_cannot_keep_when_reconciling_should_fill_from_the_whole_tree() {
    const NODES: u8 = 3;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "overflow-stream");
    let shard = build_test_shard(0, &config, mux);
    let ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(&shard),
        Rc::new(config),
        CLUSTER_ID,
        0,
        NODES,
    ));
    reconcile_pass(&ctx).await;
    let synced = ctx.synced_revision.get().expect("a pass syncs the feed");

    let streams = shard.plane.metadata().mux_stm.streams();
    let stored_here = IggyNamespace::new(0, 0, 0);
    streams.seed_namespace_on(stored_here, 1, 0, Durability::Persisted, &[0]);
    streams.seed_namespace_on(
        IggyNamespace::new(0, 1, RECENT_PARTITION_CHANGES_RETAINED),
        2,
        0,
        Durability::Persisted,
        &[1, 2],
    );
    assert!(
        streams.read(|inner| inner.partition_changes_since(synced).is_none()),
        "the second create must push the first out of the feed"
    );

    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    assert!(shard.plane.partitions().contains(&stored_here));
    assert_eq!(shard.plane.partitions().len(), 1);
}

/// The repair fixes what no change announced and counts it. A change
/// announced in the same round is not counted.
#[compio::test]
async fn given_unannounced_damage_when_the_repair_runs_should_fix_it_and_count_only_it() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "repair-stream");
    seed_topic(&mux, 2, 0, "repair-topic", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let damaged = IggyNamespace::new(0, 0, 0);
    let announced = IggyNamespace::new(0, 1, 0);
    shard.shards_table().remove(&damaged);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        3,
        0,
        "announced-topic",
        vec![assignment(0, 2)],
    );
    ctx.next_repair_at.set(Some(Instant::now()));

    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    assert_eq!(
        shard.shards_table().shard_for(damaged),
        Some(0),
        "the repair must rewrite the lost row"
    );
    assert!(shard.plane.partitions().contains(&announced));
    assert_eq!(
        shard.metrics().partitions_reconcile_repairs_value(),
        1,
        "only the lost row went unannounced"
    );
    assert!(ctx.pending.borrow().is_empty());
}

/// Changes an overflow pushed out of the feed can name any namespace, so
/// what the round over a repair slice does after the overflow is no
/// repair, also for a namespace that only the slice named. The full fill
/// that the overflow starts also ends the repair cycle.
#[compio::test]
async fn given_repair_slice_when_the_feed_overflows_should_count_no_repair() {
    const NODES: u8 = 3;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "overflow-repair-stream");
    let shard = build_test_shard(0, &config, mux);
    let ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(&shard),
        Rc::new(config),
        CLUSTER_ID,
        0,
        NODES,
    ));
    reconcile_pass(&ctx).await;
    let streams = shard.plane.metadata().mux_stm.streams();
    streams.seed_namespace_on(
        IggyNamespace::new(0, 0, DISK_VISITS_PER_PASS),
        1,
        0,
        Durability::Persisted,
        &[0],
    );
    // Creates that the feed does not hand to the reconciler, so only the
    // slice names their partitions.
    let (revision, _) = streams.revision_and_partition_changes(None);
    ctx.synced_revision.set(Some(revision));
    ctx.next_repair_at.set(Some(Instant::now()));
    assert!(
        Box::pin(reconcile_once(&ctx)).await,
        "the builds must hold the round over the slice open"
    );
    let cycle = ctx.repair_cycle.get().expect("the cycle is under way");
    assert_eq!((cycle.slices, cycle.stored), (1, DISK_VISITS_PER_PASS + 1));
    assert!(
        ctx.next_repair_at.get().is_none(),
        "no repair step is due before the round over the slice ends"
    );
    let repairs_before_the_overflow = shard.metrics().partitions_reconcile_repairs_value();
    assert_eq!(
        repairs_before_the_overflow,
        u64::try_from(DISK_VISITS_PER_PASS).unwrap(),
        "each build of the first pass is a repair, and one partition of the slice is left"
    );

    let lost = IggyNamespace::new(0, 1, 0);
    streams.seed_namespace_on(lost, 2, 0, Durability::Persisted, &[0]);
    streams.seed_namespace_on(
        IggyNamespace::new(0, 2, RECENT_PARTITION_CHANGES_RETAINED),
        3,
        0,
        Durability::Persisted,
        &[1, 2],
    );
    let synced = ctx.synced_revision.get().expect("a pass syncs the feed");
    assert!(
        streams.read(|inner| inner.partition_changes_since(synced).is_none()),
        "the overflow must push the create of `lost` out of the feed"
    );

    fold_changes(&ctx).await;
    let round = ctx
        .full_round
        .get()
        .expect("the fill must start a full round");
    assert_eq!(
        (round.trigger, round.visits),
        (FullRoundTrigger::LostChangeFeed, 0)
    );
    assert!(
        ctx.repair_cycle.get().is_none(),
        "a full fill must end the repair cycle"
    );
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    assert!(ctx.full_round.get().is_none());
    let partitions = shard.plane.partitions();
    assert!(partitions.contains(&lost));
    assert_eq!(partitions.len(), DISK_VISITS_PER_PASS + 2);
    assert_eq!(
        shard.metrics().partitions_reconcile_repairs_value(),
        repairs_before_the_overflow,
        "a change the feed lost is not one that no source announced"
    );
}

/// The repair checks the committed tree a slice at a time. The work set
/// holds one slice, and a lost routing row comes back with the slice that
/// holds its partition.
#[compio::test]
async fn given_more_partitions_than_one_slice_when_the_repair_runs_should_check_them_slice_by_slice()
 {
    const SLICES: usize = 3;
    let tmp = TempDir::new().unwrap();
    let (shard, ctx) = build_routing_only_shard(&tmp, SLICES * STREAMS_PER_SLICE).await;
    let rows = shard.shards_table();
    let first = IggyNamespace::new(0, 0, 0);
    let last = IggyNamespace::new(SLICES * STREAMS_PER_SLICE - 1, 0, 0);
    rows.remove(&first);
    rows.remove(&last);

    ctx.next_repair_at.set(Some(Instant::now()));
    fold_changes(&ctx).await;
    assert_eq!(
        ctx.pending.borrow().len(),
        STREAMS_PER_SLICE,
        "the work set must hold one slice"
    );
    reconcile_pass(&ctx).await;
    assert_eq!(
        (rows.shard_for(first), rows.shard_for(last)),
        (Some(1), None),
        "the first slice must rewrite only the row of its own partition"
    );
    assert!(
        ctx.repair_only.borrow().is_empty(),
        "the record of a slice must end with the round over it"
    );

    let cycle = repair_slices(&ctx).await;
    assert_eq!(
        (cycle.stored, cycle.rows, cycle.mounted, cycle.unmatched),
        (SLICES * STREAMS_PER_SLICE, SLICES * STREAMS_PER_SLICE, 0, 0)
    );
    assert_eq!(
        cycle.slices,
        SLICES + 2,
        "the slices of the tree, then one of the mounts and one of the rows"
    );
    assert_eq!(rows.shard_for(last), Some(1));
    assert!(ctx.pending.borrow().is_empty());

    let before = Instant::now();
    repair_pass(&ctx).await;
    assert!(
        ctx.repair_cycle.get().is_none(),
        "the step after the last slice must end the cycle"
    );
    assert!(
        ctx.next_repair_at
            .get()
            .is_some_and(|at| at >= before + REPAIR_INTERVAL),
        "the next cycle must wait for the repair interval"
    );
    assert!(ctx.full_round.get().is_none());
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 2);
}

/// A repair slice starts a round. While a capped pass holds a round open,
/// a due slice waits, so the round resumes where it stopped.
#[compio::test]
async fn given_a_round_that_a_capped_pass_left_open_when_a_slice_is_due_should_wait_for_its_end() {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    let partitions_count = DISK_VISITS_PER_PASS + 1;
    seed_stream(&mux, 1, "stream-capped");
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    seed_topic(
        &shard.plane.metadata().mux_stm,
        2,
        0,
        "topic-capped",
        (0..u32::try_from(partitions_count).unwrap())
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
            .collect(),
    );
    assert!(
        Box::pin(reconcile_once(&ctx)).await,
        "the builds must cap the pass"
    );
    shard.apply_reconcile_ops();

    ctx.next_repair_at.set(Some(Instant::now()));
    assert!(
        !Box::pin(reconcile_once(&ctx)).await,
        "the next pass must end the round"
    );
    assert!(
        ctx.repair_cycle.get().is_none(),
        "no slice may start while a round is open"
    );
    assert_eq!(shard.plane.partitions().len(), DISK_VISITS_PER_PASS);
    shard.apply_reconcile_ops();

    reconcile_pass(&ctx).await;
    let cycle = ctx
        .repair_cycle
        .get()
        .expect("the pass after the round must start the slice");
    assert_eq!(cycle.stored, partitions_count);
}

/// A partition created behind the cursor of the walk over the tree
/// reaches its check through the feed. The walk over the rows then meets
/// its row, finds its committed partition, and counts no repair.
#[compio::test]
async fn given_a_partition_created_behind_the_cursor_when_the_cycle_goes_on_should_count_no_repair()
{
    const STREAMS: usize = 2 * STREAMS_PER_SLICE;
    let tmp = TempDir::new().unwrap();
    let (shard, ctx) = build_routing_only_shard(&tmp, STREAMS).await;
    repair_pass(&ctx).await;
    let streams = u64::try_from(STREAMS).unwrap();
    seed_topic(
        &shard.plane.metadata().mux_stm,
        2 * streams + 1,
        0,
        "late-topic",
        vec![assignment(0, streams + 1)],
    );

    let cycle = repair_slices(&ctx).await;

    assert_eq!(
        (cycle.stored, cycle.rows, cycle.unmatched),
        (STREAMS, STREAMS + 1, 0),
        "only the walk over the rows meets the late partition"
    );
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 0);
}

/// A deleted partition keeps its routing row until the pump applies the
/// removal, and the work set holds its namespace until then. The walk
/// over the rows meets that row, and must not take the removal for a
/// repair.
#[compio::test]
async fn given_a_removal_that_the_pump_has_not_applied_when_the_repair_meets_its_row_should_count_no_repair()
 {
    let tmp = TempDir::new().unwrap();
    let (shard, ctx) = build_routing_only_shard(&tmp, 2).await;
    let deleted = IggyNamespace::new(0, 0, 0);
    seed_delete_topic(&shard.plane.metadata().mux_stm, 5, 0, 0);

    // No pass applies an op, so the row stays through the whole cycle.
    let mut cycle = None;
    for _ in 0..REPAIR_PASSES_MAX {
        ctx.next_repair_at.set(Some(Instant::now()));
        Box::pin(reconcile_once(&ctx)).await;
        cycle = ctx.repair_cycle.get();
        if cycle.is_none_or(|cycle| cycle.next.is_none()) {
            break;
        }
    }
    let cycle = cycle.expect("the cycle must be at its end, and not over");
    assert_eq!(cycle.next, None);

    assert_eq!((cycle.stored, cycle.rows, cycle.unmatched), (1, 2, 1));
    assert_eq!(shard.shards_table().shard_for(deleted), Some(1));
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 0);
}

/// A delete can commit after a pass read the feed and before its repair
/// slice reads the rows. The slice then meets a row that no change
/// announced yet. The feed holds the delete, so the removal is no repair.
#[compio::test]
async fn given_a_removal_that_no_pass_folded_when_the_repair_meets_its_row_should_count_no_repair()
{
    let tmp = TempDir::new().unwrap();
    let (shard, ctx) = build_routing_only_shard(&tmp, 2).await;
    repair_passes_until(&ctx, |next| next == Some(RepairWalk::Routed(None))).await;
    seed_delete_topic(&shard.plane.metadata().mux_stm, 5, 1, 0);

    repair_step(&ctx);
    let mut counters = PassCounters::default();
    assert!(
        !Box::pin(visit_pending(
            &ctx,
            StorageDates::read(&ctx.config.get_system_path())
                .await
                .unwrap(),
            &mut counters
        ))
        .await
    );

    assert_eq!(counters.removed_routed, 1, "the round must remove the row");
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 0);
}

/// A routing row of a committed partition that this node does not store
/// has nothing to route to here. The walk over the rows removes it, and
/// leaves the row of a partition that this node stores.
#[compio::test]
async fn given_a_routing_row_of_a_partition_this_node_does_not_store_when_the_repair_runs_should_remove_it()
 {
    const NODES: u8 = 3;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "placed-stream");
    let shard = build_test_shard(0, &config, mux);
    let ctx = Rc::new(ReconcilerCtx::new(
        Rc::clone(&shard),
        Rc::new(config),
        CLUSTER_ID,
        0,
        NODES,
    ));
    let streams = shard.plane.metadata().mux_stm.streams();
    let stored_here = IggyNamespace::new(0, 0, 0);
    let stored_elsewhere = IggyNamespace::new(0, 1, 0);
    streams.seed_namespace_on(stored_here, 1, 0, Durability::Persisted, &[0]);
    streams.seed_namespace_on(stored_elsewhere, 2, 0, Durability::Persisted, &[1, 2]);
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let rows = shard.shards_table();
    assert_eq!(
        (
            rows.shard_for(stored_here),
            rows.shard_for(stored_elsewhere)
        ),
        (Some(0), None)
    );
    rows.insert(stored_elsewhere, PartitionLocation::new(ShardId::new(0), 2));

    let cycle = repair_slices(&ctx).await;
    reconcile_pass(&ctx).await;

    assert_eq!((cycle.stored, cycle.rows, cycle.unmatched), (1, 2, 1));
    assert_eq!(
        (
            rows.shard_for(stored_here),
            rows.shard_for(stored_elsewhere)
        ),
        (Some(0), None)
    );
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
    assert!(ctx.pending.borrow().is_empty());
}

/// A mounted partition that committed metadata no longer holds, with no
/// routing row and no announced delete, is in no slice of the tree and
/// in no slice of the rows. The walk over the mounted partitions removes
/// it.
#[compio::test]
async fn given_a_mounted_partition_that_no_row_and_no_change_names_when_the_repair_runs_should_remove_it()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "ghost-stream");
    seed_topic(&mux, 2, 0, "ghost-topic", vec![assignment(0, 1)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let partitions = shard.plane.partitions();
    let ns = IggyNamespace::new(0, 0, 0);
    let partition_dir = ctx.config.get_partition_path(0, 0, 0);
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(partitions.contains(&ns));

    // A delete that the feed does not hand to the reconciler.
    let mux = &shard.plane.metadata().mux_stm;
    seed_delete_topic(mux, 3, 0, 0);
    let (revision, _) = mux.streams().revision_and_partition_changes(None);
    ctx.synced_revision.set(Some(revision));
    shard.shards_table().remove(&ns);

    let cycle = repair_slices(&ctx).await;
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    assert_eq!(
        (cycle.stored, cycle.mounted, cycle.rows, cycle.unmatched),
        (0, 1, 0, 1)
    );
    assert!(!partitions.contains(&ns));
    assert!(!Path::new(&partition_dir).exists());
    assert!(ctx.full_round.get().is_none());
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
}

/// A partition that boot fenced stays committed and is never mounted, so
/// a shard can hold as many mounts as committed partitions and still hold
/// a stale one. The repair compares each mount by its namespace, and so
/// removes the mounted partition that committed metadata no longer holds.
#[compio::test]
async fn given_a_fenced_partition_that_is_not_mounted_when_the_repair_runs_should_remove_a_stale_mount()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "fenced-stream");
    seed_topic(&mux, 2, 0, "stale-topic", vec![assignment(0, 1)]);
    seed_topic(&mux, 3, 0, "fenced-topic", vec![assignment(0, 2)]);
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let partitions = shard.plane.partitions();
    let stale = IggyNamespace::new(0, 0, 0);
    let fenced = IggyNamespace::new(0, 1, 0);
    let stale_dir = ctx.config.get_partition_path(0, 0, 0);
    // A boot-time damage verdict.
    partitions.tombstone(fenced);
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(partitions.contains(&stale) && !partitions.contains(&fenced));

    // A delete that the feed does not hand to the reconciler.
    let mux = &shard.plane.metadata().mux_stm;
    seed_delete_topic(mux, 4, 0, 0);
    let (revision, _) = mux.streams().revision_and_partition_changes(None);
    ctx.synced_revision.set(Some(revision));

    let cycle = repair_slices(&ctx).await;
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    assert_eq!(
        (cycle.stored, cycle.mounted, cycle.unmatched),
        (1, 1, 1),
        "one committed partition and one mount, and the mount is not that partition"
    );
    assert!(!partitions.contains(&stale));
    assert!(!Path::new(&stale_dir).exists());
    assert_eq!(shard.shards_table().shard_for(stale), None);
    assert!(
        partitions.is_tombstoned(&fenced) && !partitions.contains(&fenced),
        "the repair must leave the fenced partition as it is"
    );
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
}

/// A change of another partition during a cycle must not hide a routing
/// row that no committed partition accounts for. The repair compares
/// each row by its namespace, so the row goes and only it is a repair.
#[compio::test]
async fn given_a_truncate_of_another_partition_when_the_repair_runs_should_remove_a_stale_routing_row()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "truncate-stream");
    seed_topic(&mux, 2, 0, "truncate-topic", vec![assignment(0, 1)]);
    let (shard, _lanes) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let rows = shard.shards_table();
    let stale = IggyNamespace::new(7, 0, 0);
    rows.insert(stale, PartitionLocation::new(ShardId::new(0), 1));

    repair_pass(&ctx).await;
    let truncated = IggyNamespace::new(0, 0, 0);
    let stm = &shard.plane.metadata().mux_stm;
    let created_revision = stm
        .streams()
        .created_revision_for_namespace(truncated)
        .unwrap();
    stm.update(build_prepare(
        3,
        Operation::TruncatePartition,
        &TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: 0,
            up_to_offset: 10,
            delete_first_offset: false,
            expected_history: Some(created_revision),
        },
    ))
    .expect("TruncatePartition apply succeeds");
    let cycle = repair_slices(&ctx).await;
    reconcile_pass(&ctx).await;

    assert_eq!((cycle.stored, cycle.rows, cycle.unmatched), (1, 2, 1));
    assert_eq!(
        (rows.shard_for(stale), rows.shard_for(truncated)),
        (None, Some(0))
    );
    assert!(ctx.full_round.get().is_none());
    assert_eq!(
        shard.metrics().partitions_reconcile_repairs_value(),
        1,
        "the announced truncate is no repair"
    );
}

/// One topic can hold more partitions than a slice. The walk over the
/// tree then stops inside the topic and goes on after the last partition
/// it read, so the work set never takes the whole topic.
#[compio::test]
async fn given_a_topic_with_more_partitions_than_one_slice_when_the_repair_runs_should_go_on_inside_the_topic()
 {
    const PARTITIONS: usize = VISITS_PER_YIELD + VISITS_PER_YIELD / 2;
    // The slot of the stream and the slot of the topic take two visits.
    const FIRST_SLICE: usize = VISITS_PER_YIELD - 2;
    let tmp = TempDir::new().unwrap();
    let mux = TestMux::default();
    seed_stream(&mux, 1, "wide-stream");
    seed_topic(
        &mux,
        2,
        0,
        "wide-topic",
        (0..u32::try_from(PARTITIONS).unwrap())
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
            .collect(),
    );
    let (shard, ctx) = Box::pin(routing_only_shard(&tmp, mux)).await;
    let rows = shard.shards_table();
    let last = IggyNamespace::new(0, 0, PARTITIONS - 1);
    rows.remove(&last);

    ctx.next_repair_at.set(Some(Instant::now()));
    fold_changes(&ctx).await;
    assert_eq!(
        ctx.pending.borrow().len(),
        FIRST_SLICE,
        "the work set must hold one slice, not the topic"
    );
    let cycle = ctx.repair_cycle.get().expect("the cycle is under way");
    assert_eq!(
        cycle.next,
        Some(RepairWalk::Committed(TreePosition {
            stream: 0,
            topic: 0,
            after_partition: Some(FIRST_SLICE - 1),
        }))
    );
    reconcile_pass(&ctx).await;
    assert_eq!(
        rows.shard_for(last),
        None,
        "the first slice must not reach the last partition"
    );

    let cycle = repair_slices(&ctx).await;
    assert_eq!((cycle.stored, cycle.rows), (PARTITIONS, PARTITIONS));
    assert_eq!(rows.shard_for(last), Some(1));
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
}

/// The walk over the tree starts each stream at its first topic and each
/// topic at its first partition, whatever it read before, and passes the
/// slots of deleted streams and topics.
#[compio::test]
async fn given_deleted_streams_and_topics_when_the_repair_reads_the_tree_should_name_each_partition_once()
 {
    let tmp = TempDir::new().unwrap();
    let mux = TestMux::default();
    let partitions = |count: u32, first_group: u64| {
        (0..count)
            .map(|partition_id| assignment(partition_id, first_group + u64::from(partition_id)))
            .collect::<Vec<_>>()
    };
    seed_stream(&mux, 1, "stream-0");
    seed_topic(&mux, 2, 0, "topic-0", partitions(3, 1));
    seed_topic(&mux, 3, 0, "topic-1", partitions(1, 4));
    seed_topic(&mux, 4, 0, "topic-2", partitions(2, 5));
    seed_stream(&mux, 5, "stream-1");
    seed_topic(&mux, 6, 1, "topic-0", partitions(1, 7));
    seed_stream(&mux, 7, "stream-2");
    seed_topic(&mux, 8, 2, "topic-0", partitions(1, 8));
    seed_topic(&mux, 9, 2, "topic-1", partitions(4, 9));
    seed_delete_topic(&mux, 10, 0, 1);
    seed_delete_stream(&mux, 11, 1);
    let (_shard, ctx) = Box::pin(routing_only_shard(&tmp, mux)).await;

    let mut targets = Vec::new();
    let next = read_committed_targets(&ctx, TreePosition::default(), &mut targets);

    let expected: Vec<IggyNamespace> = [(0, 0, 3), (0, 2, 2), (2, 0, 1), (2, 1, 4)]
        .into_iter()
        .flat_map(|(stream, topic, count)| {
            (0..count).map(move |partition| IggyNamespace::new(stream, topic, partition))
        })
        .collect();
    assert_eq!((next, targets), (None, expected));
}

/// A deleted stream leaves its slot behind. The walk over the tree counts
/// each slot it reads, so a run of deleted streams ends a slice as a run
/// of partitions does.
#[compio::test]
async fn given_a_run_of_deleted_streams_when_the_repair_reads_the_tree_should_end_the_slice_inside_the_run()
 {
    const STREAMS: usize = VISITS_PER_YIELD + 2;
    let tmp = TempDir::new().unwrap();
    let (shard, ctx) = build_routing_only_shard(&tmp, STREAMS).await;
    let mux = &shard.plane.metadata().mux_stm;
    let streams = u32::try_from(STREAMS).unwrap();
    for stream in 0..streams - 1 {
        seed_delete_stream(mux, u64::from(2 * streams + 1 + stream), stream);
    }
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(ctx.pending.borrow().is_empty());

    repair_pass(&ctx).await;
    let cycle = ctx.repair_cycle.get().expect("the cycle is under way");
    assert_eq!(
        (cycle.stored, cycle.next),
        (
            0,
            Some(RepairWalk::Committed(TreePosition {
                stream: VISITS_PER_YIELD,
                ..TreePosition::default()
            }))
        ),
        "the first slice must end after its budget of empty slots"
    );

    let cycle = repair_slices(&ctx).await;
    assert_eq!((cycle.stored, cycle.rows, cycle.unmatched), (1, 1, 0));
}

/// A shard can mount more partitions than a slice holds. The walk over
/// the mounted partitions then goes on at the next slot, and reaches a
/// stale mount in the last one.
#[compio::test]
async fn given_more_mounted_partitions_than_one_slice_when_the_repair_runs_should_reach_a_stale_mount_in_the_last_slot()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    let first_slice = u32::try_from(VISITS_PER_YIELD).unwrap();
    seed_stream(&mux, 1, "full-stream");
    seed_topic(
        &mux,
        2,
        0,
        "full-topic",
        (0..first_slice)
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
            .collect(),
    );
    seed_topic(
        &mux,
        3,
        0,
        "stale-topic",
        vec![assignment(0, u64::from(first_slice) + 1)],
    );
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let partitions = shard.plane.partitions();
    // A pass builds at most `DISK_VISITS_PER_PASS` partitions.
    for _ in 0..=VISITS_PER_YIELD / DISK_VISITS_PER_PASS + 1 {
        reconcile_pass(&ctx).await;
    }
    assert!(ctx.pending.borrow().is_empty());
    let stale = IggyNamespace::new(0, 1, 0);
    assert_eq!(
        partitions.local_idx(&stale).map(|slot| *slot),
        Some(VISITS_PER_YIELD),
        "the stale partition must sit in the slot after the first slice"
    );

    // A delete that the feed does not hand to the reconciler.
    let mux = &shard.plane.metadata().mux_stm;
    seed_delete_topic(mux, 4, 0, 1);
    let (revision, _) = mux.streams().revision_and_partition_changes(None);
    ctx.synced_revision.set(Some(revision));

    repair_passes_until(&ctx, |next| {
        next == Some(RepairWalk::Mounted(VISITS_PER_YIELD))
    })
    .await;
    assert!(
        partitions.contains(&stale),
        "the first slice of slots must end before the stale mount"
    );
    let cycle = repair_slices(&ctx).await;
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;

    assert_eq!((cycle.mounted, cycle.unmatched), (VISITS_PER_YIELD + 1, 1));
    assert!(!partitions.contains(&stale));
    assert_eq!(partitions.len(), VISITS_PER_YIELD);
}

/// A shard can hold more routing rows than a slice. The walk over the
/// rows then goes on after the last row it read, and reaches a stale row
/// past the first slice.
#[compio::test]
async fn given_more_routing_rows_than_one_slice_when_the_repair_runs_should_reach_a_stale_row_past_the_first_slice()
 {
    const STREAMS: usize = VISITS_PER_YIELD + 2;
    let tmp = TempDir::new().unwrap();
    let (shard, ctx) = build_routing_only_shard(&tmp, STREAMS).await;
    let rows = shard.shards_table();
    let stale = IggyNamespace::new(STREAMS, 0, 0);
    rows.insert(stale, PartitionLocation::new(ShardId::new(1), 1));

    let cycle = repair_passes_until(&ctx, |next| {
        matches!(next, Some(RepairWalk::Routed(Some(_))))
    })
    .await;
    assert_eq!(
        cycle.next,
        Some(RepairWalk::Routed(Some(IggyNamespace::new(
            VISITS_PER_YIELD - 1,
            0,
            0
        )))),
        "the rows are read in key order"
    );
    assert_eq!(
        rows.shard_for(stale),
        Some(1),
        "the first slice of rows must end before the stale row"
    );
    let cycle = repair_slices(&ctx).await;
    reconcile_pass(&ctx).await;

    assert_eq!((cycle.rows, cycle.unmatched), (STREAMS + 1, 1));
    assert_eq!(rows.shard_for(stale), None);
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
}

/// The work set can hold a backlog when a slice starts. The slice records
/// only the namespaces it added itself, so the record does not grow with
/// the backlog. A namespace that a change announced is not in it.
#[compio::test]
async fn given_a_backlog_in_the_work_set_when_a_slice_starts_should_record_only_what_the_slice_added()
 {
    const STREAMS: usize = 4;
    let tmp = TempDir::new().unwrap();
    let (_shard, ctx) = build_routing_only_shard(&tmp, STREAMS).await;
    let stream = |stream| IggyNamespace::new(stream, 0, 0);
    ctx.add_announced([stream(0), stream(8), stream(9)]);

    repair_step(&ctx);

    let recorded = || {
        ctx.repair_only
            .borrow()
            .iter()
            .copied()
            .collect::<BTreeSet<_>>()
    };
    assert_eq!(recorded(), (1..STREAMS).map(stream).collect());
    assert_eq!(ctx.pending.borrow().len(), STREAMS + 2);

    ctx.add_announced([stream(1)]);
    assert_eq!(
        recorded(),
        (2..STREAMS).map(stream).collect(),
        "a change that names a namespace of the slice takes it out of the record"
    );
}

/// A slice of the tree sweeps the keys of the streams it read. The key of
/// a stream whose delete no change announced goes with the slice that
/// reads the slot of that stream, and not with a slice before it.
#[compio::test]
async fn given_a_stream_key_that_no_change_removed_when_the_repair_reads_the_slot_of_its_stream_should_forget_it()
 {
    // Streams with no topic, one more than the slots the first slice reads.
    let empty_streams = u32::try_from(VISITS_PER_YIELD).unwrap() + 1;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let context = key_context(CONFIG_KEY);
    let mux = TestMux::default();
    for stream in 0..empty_streams {
        seed_stream(&mux, u64::from(stream) + 1, &format!("empty-{stream}"));
    }
    let op = u64::from(empty_streams) + 1;
    seed_encrypted_stream(&mux, op, "encrypted", &wrap_stream_key(&context, 1));
    seed_topic(&mux, op + 1, empty_streams, "topic", vec![assignment(0, 1)]);
    let shard = build_test_shard_with_keys(0, &config, mux, context);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let partitions = shard.plane.partitions();
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(partitions.has_stream_keys());

    // A delete that the feed does not hand to the reconciler.
    let mux = &shard.plane.metadata().mux_stm;
    seed_delete_stream(mux, op + 2, empty_streams);
    let (revision, _) = mux.streams().revision_and_partition_changes(None);
    ctx.synced_revision.set(Some(revision));

    repair_pass(&ctx).await;
    assert!(
        partitions.has_stream_keys(),
        "the first slice ends before the slot of the stream"
    );
    repair_pass(&ctx).await;
    assert!(!partitions.has_stream_keys());
}

/// The first slice of a cycle also checks the few traces that no walk
/// reads: here the files of a namespace boot left unbuilt, whose delete
/// no change announced.
#[compio::test]
async fn given_an_unbuilt_namespace_that_no_change_names_when_a_cycle_starts_should_remove_its_files()
 {
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let partition_dir = config.get_partition_path(3, 0, 0);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "unbuilt-stream");
    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    let ns = IggyNamespace::new(3, 0, 0);
    std::fs::create_dir_all(&partition_dir).expect("files of a prior life");
    ctx.mark_unbuilt([(ns, 1)]);

    repair_pass(&ctx).await;

    assert!(!Path::new(&partition_dir).exists());
    assert!(!shard.plane.partitions().is_tombstoned(&ns));
    assert_eq!(shard.metrics().partitions_reconcile_repairs_value(), 1);
}

/// A repair slice asks for the group offset sweep of the partitions it
/// holds that are mounted here, and of no other.
#[compio::test]
async fn given_a_repair_slice_when_it_holds_mounted_partitions_should_mark_their_group_offsets() {
    const TOTAL_SHARDS: u16 = 2;
    const PARTITIONS: u32 = 8;
    let tmp = TempDir::new().unwrap();
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "sweep-stream");
    seed_topic(
        &mux,
        2,
        0,
        "sweep-topic",
        (0..PARTITIONS)
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
            .collect(),
    );
    let shard = build_test_shard_in_mesh(0, &config, mux, TOTAL_SHARDS);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    let partitions = shard.plane.partitions();
    let mounted: BTreeSet<IggyNamespace> = partitions.namespaces().copied().collect();
    assert!(
        !mounted.is_empty() && mounted.len() < PARTITIONS as usize,
        "the topic must straddle both shards"
    );
    assert!(partitions.take_consumer_group_offsets_dirty().is_empty());

    ctx.next_repair_at.set(Some(Instant::now()));
    fold_changes(&ctx).await;

    assert_eq!(partitions.take_consumer_group_offsets_dirty(), mounted);
}

/// The shards of a node end their boot rounds together. Each then waits a
/// different share of the repair interval longer, so their cycles do not
/// end in the same second.
#[compio::test]
async fn given_the_shards_of_a_node_when_their_boot_rounds_end_should_start_their_repairs_apart() {
    const TOTAL_SHARDS: u16 = 4;
    for shard_id in 0..TOTAL_SHARDS {
        let tmp = TempDir::new().unwrap();
        let config = test_config(&tmp);
        let mux = TestMux::default();
        seed_stream(&mux, 1, "offset-stream");
        let shard = build_test_shard_in_mesh(shard_id, &config, mux, TOTAL_SHARDS);
        let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

        let before = Instant::now();
        reconcile_pass(&ctx).await;
        let after = Instant::now();

        let wait =
            REPAIR_INTERVAL + REPAIR_INTERVAL * u32::from(shard_id) / u32::from(TOTAL_SHARDS);
        let first_cycle = ctx
            .next_repair_at
            .get()
            .expect("the end of the boot round must set the first cycle");
        assert!(
            before + wait <= first_cycle && first_cycle <= after + wait,
            "shard {shard_id}"
        );
    }
}

/// The task sleeps to the next repair step when that step is due before
/// the periodic tick, so the tick does not set the pace of a cycle. The
/// pass after the sleep takes the due step and moves the next one
/// forward, so a wait of zero cannot repeat.
#[compio::test]
async fn given_a_repair_cycle_when_the_task_sleeps_should_wake_for_the_next_slice() {
    const PERIODIC: Duration = RECONCILE_PERIODIC_INTERVAL_MAX;
    let tmp = TempDir::new().unwrap();
    let (_shard, ctx) = build_routing_only_shard(&tmp, 1).await;
    assert_eq!(
        ctx.pass_delay(PERIODIC),
        PERIODIC,
        "the first cycle is further away than a tick"
    );

    repair_pass(&ctx).await;
    let slices = ctx.repair_cycle.get().expect("the cycle started").slices;
    assert!(
        ctx.pass_delay(PERIODIC) <= REPAIR_SLICE_INTERVAL,
        "the next slice is due before the tick"
    );

    let due = Instant::now();
    ctx.next_repair_at.set(Some(due));
    let dates = ctx.storage_dates.take();
    assert_eq!(ctx.pass_delay(PERIODIC), PERIODIC);
    ctx.storage_dates.set(dates);
    assert_eq!(ctx.pass_delay(PERIODIC), Duration::ZERO);
    reconcile_pass(&ctx).await;
    assert_eq!(
        ctx.repair_cycle.get().expect("the cycle goes on").slices,
        slices + 1,
        "the pass after the sleep must take the due slice"
    );
    assert!(
        ctx.next_repair_at.get().is_some_and(|next| next > due),
        "the pass must move the next step forward"
    );

    repair_slices(&ctx).await;
    repair_pass(&ctx).await;
    assert!(ctx.repair_cycle.get().is_none(), "the cycle ended");
    assert_eq!(
        ctx.pass_delay(PERIODIC),
        PERIODIC,
        "the next cycle is further away than a tick"
    );
}

/// A cycle of three slices that waits one tick per slice takes more than
/// a minute at the longest tick. The loop must run it without the tick.
#[compio::test]
async fn given_the_longest_tick_when_a_repair_cycle_is_due_should_run_every_slice_before_the_tick()
{
    const CYCLE_TIME_MAX: Duration = Duration::from_secs(10);
    let tmp = TempDir::new().unwrap();
    let (_shard, ctx) = build_routing_only_shard(&tmp, 1).await;
    let ctx = Rc::new(ctx);
    ctx.next_repair_at.set(Some(Instant::now()));
    let (_wake_tx, wake_rx) = shard::channel::<()>(1);
    let (stop_tx, stop_rx) = shard::channel::<()>(1);
    let task = compio::runtime::spawn(run_reconciler(
        Rc::clone(&ctx),
        wake_rx,
        stop_rx,
        RECONCILE_PERIODIC_INTERVAL_MAX,
    ));

    let cycle = compio::time::timeout(CYCLE_TIME_MAX, async {
        let mut started = false;
        while !started || ctx.repair_cycle.get().is_some() {
            started |= ctx.repair_cycle.get().is_some();
            compio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
    stop_tx.try_send(()).expect("the stop channel has room");
    task.await.expect("the reconciler task must not panic");

    assert!(
        cycle.is_ok(),
        "the cycle must end within {CYCLE_TIME_MAX:?} at a tick of \
         {RECONCILE_PERIODIC_INTERVAL_MAX:?}"
    );
}
