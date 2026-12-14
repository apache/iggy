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

/// Build a partition-plane replicated `Prepare` for `namespace`, as a backup
/// receives it from the primary. The frame a client never sees: it has no
/// client to answer, so anything that discards it is silent data loss.
fn build_partition_prepare(namespace: IggyNamespace, op: u64) -> MessageBag {
    let header_size = size_of::<PrepareHeader>();
    let mut msg = Message::<PrepareHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<PrepareHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes form a valid PrepareHeader");
    header.command = Command::Prepare;
    header.size = u32::try_from(header_size).expect("prepare size fits u32");
    header.operation = Operation::SendMessages;
    header.group = namespace.inner();
    header.op = op;
    MessageBag::Prepare(msg)
}

async fn park_one_prepare(shard: &TestShard, namespace: IggyNamespace, op: u64) {
    shard
        .on_message(build_partition_prepare(namespace, op))
        .await;
}

/// Build a partition-plane client `Request` for `namespace`, as the pump
/// receives it off the wire. Only the routing fields matter: parking reads
/// `operation` + `namespace` and never touches the body.
fn build_partition_request(namespace: IggyNamespace) -> MessageBag {
    build_partition_request_sized(namespace, 0)
}

/// Park one client request for `namespace` through the real pump entry
/// point, so the epoch stamp and the park accounting are the production
/// ones. The namespace must be unmaterialised, or the frame is delivered to
/// the plane instead of parked.
async fn park_one_request(shard: &TestShard, namespace: IggyNamespace) {
    shard.on_message(build_partition_request(namespace)).await;
}

/// [`build_partition_request`] with `body_len` trailing payload bytes, so a
/// test can drive the park buffer's byte budget rather than its frame cap.
fn build_partition_request_sized(namespace: IggyNamespace, body_len: usize) -> MessageBag {
    let header_size = size_of::<RoutedRequestHeader>();
    let total_size = header_size + body_len;
    let mut msg = Message::<RoutedRequestHeader>::new(total_size);
    let header = bytemuck::checked::try_from_bytes_mut::<RoutedRequestHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes form a valid RoutedRequestHeader");
    header.command = Command::Request;
    header.size = u32::try_from(total_size).expect("request size fits u32");
    header.operation = Operation::SendMessages;
    header.group = namespace.inner();
    // Header validation rejects a zero session / request on a non-register
    // op, and the park path runs after that validation.
    header.session = 1;
    header.request = TEST_REQUEST_ID;
    header.client = TEST_CLIENT_ID;
    MessageBag::Request(msg)
}

/// Drain a test shard's lanes into `(consensus frames, staged client
/// sends)`: work headed for the pump vs answers headed for a client.
fn drain_inbox(lanes: &TestLanes) -> (usize, usize) {
    let mut served = 0;
    while let Ok(frame) = lanes.main.try_recv() {
        if matches!(frame, shard::ShardFrame::Consensus { .. }) {
            served += 1;
        }
    }
    let mut answered = 0;
    while let Ok(frame) = lanes.reply.try_recv() {
        if matches!(
            frame,
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::ForwardClientSend { .. })
        ) {
            answered += 1;
        }
    }
    (served, answered)
}

/// Count the `ForwardClientSend` frames sitting in a test shard's reply
/// lane: the staged transient denies, which is what actually reaches a
/// client.
fn drain_staged_client_sends(lanes: &TestLanes) -> usize {
    drain_inbox(lanes).1
}

/// Take the prepares off a test shard's main lane in arrival order, as the
/// pump would read them, and return their op numbers.
fn drain_main_lane_prepare_ops(lanes: &TestLanes) -> Vec<u64> {
    let mut ops = Vec::new();
    while let Ok(frame) = lanes.main.try_recv() {
        if let shard::ShardFrame::Consensus {
            message: MessageBag::Prepare(prepare),
            ..
        } = frame
        {
            ops.push(prepare.header().op);
        }
    }
    ops
}

/// A namespace deleted before its build finished is named by nothing: it is
/// absent from `IggyPartitions`, so the removals pass sees no owned ghost,
/// and absent from `shards_table`, since the owner seeds a row only via
/// `InsertOwned`. Neither `ConfirmRemove` nor `RemoveRouted` can therefore
/// reach its parked frames, and without the sweep they are held for the
/// process lifetime while every waiting client burns its read timeout.
///
/// Reclaim is via the age bound, not on sight of the namespace leaving the
/// target set: "absent from committed metadata" reads identically for a
/// deleted namespace and for one a metadata-lagging replica has not applied
/// yet, so reclaiming on that would destroy live in-flight traffic. The first
/// pass must therefore hold the frames, and a few passes later they are gone.
#[compio::test]
async fn parked_frames_are_reclaimed_when_the_namespace_leaves_metadata() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-reclaim");
    seed_topic(&mux, 2, 0, "topic-reclaim", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    // No pass yet, so the namespace is committed but unmaterialised.
    park_one_request(&shard, ns).await;
    assert_eq!(
        shard.parked_namespaces(),
        vec![ns],
        "a request for an unmaterialised namespace must park"
    );

    // Delete before any pass builds it: the reconciler never materialises
    // it, so nothing drains the entry the normal way.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    reconcile_pass(&ctx).await;
    assert_eq!(
        shard.parked_frame_count(ns),
        1,
        "the first pass must not destroy the frame: absence from the target set \
         is also what a not-yet-applied commit looks like"
    );

    // Every subsequent pass ages it until it drains.
    for _ in 0..=PARK_MAX_PASSES {
        reconcile_pass(&ctx).await;
    }

    assert!(
        shard.parked_namespaces().is_empty(),
        "frames for a namespace that left metadata must be answered and reclaimed"
    );
    assert_eq!(
        drain_staged_client_sends(&inbox),
        1,
        "and the waiting client must get a retriable answer"
    );
}

/// A frame parked before this node's metadata knew the namespace carries no
/// epoch stamp, and `None` must NOT read as "prior incarnation": on a
/// metadata-lagging replica it is the ordinary case, since the partition
/// primary materialises and replicates as soon as its own metadata commits.
/// Rejecting it destroys live traffic -- silently for a replicated prepare,
/// which has no client to answer -- and the pre-stamp code served it.
#[compio::test]
async fn unstamped_parked_frame_is_served_not_rejected_as_stale() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-unstamped");
    seed_topic(&mux, 2, 0, "topic-known", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    // Topic slab 1 does not exist yet, so there is no committed
    // `created_revision` to stamp: the frame parks with `epoch: None`.
    let unknown = IggyNamespace::new(0, 1, 0);
    park_one_request(&shard, unknown).await;
    assert_eq!(
        shard.parked_frame_count(unknown),
        1,
        "a request for a namespace this node has not applied must park"
    );

    // The commit this node was lagging behind now lands, and the pass
    // materialises the namespace.
    seed_topic(
        &shard.plane.metadata().mux_stm,
        3,
        0,
        "topic-late",
        vec![assignment(0, 2)],
    );
    reconcile_pass(&ctx).await;

    assert_eq!(
        shard.parked_frame_count(unknown),
        0,
        "materialisation must drain the park entry"
    );
    assert_eq!(
        shard.redispatched_frame_count(),
        1,
        "the unstamped frame must be staged for the pump, not rejected"
    );
    let (served, answered) = drain_inbox(&inbox);
    assert_eq!(
        served, 0,
        "the queue is the handoff, so nothing may be appended to the inbox"
    );
    assert_eq!(
        answered, 0,
        "and it must not be answered with a deny instead of served"
    );
    assert_eq!(
        shard.metrics().partition_frames_rejected_stale_value(),
        0,
        "an absent stamp is not evidence of a prior incarnation"
    );
}

/// The shard-wide byte budget is a running total maintained at each mutation
/// site rather than rescanned per arriving frame. A total that fails to debit
/// on drain silently wedges the budget: the shard would shed every namespace's
/// frames while nothing is actually parked. Exercise each way frames leave --
/// re-dispatch on materialisation, the age bound, and reclaim -- and assert the
/// total returns to empty.
#[compio::test]
async fn park_byte_total_returns_to_zero_on_every_drain_path() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-bytes");
    seed_topic(&mux, 2, 0, "topic-bytes", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    // Drain path 1: materialisation re-dispatches.
    let late = IggyNamespace::new(0, 1, 0);
    park_one_request(&shard, late).await;
    assert_ne!(shard.parked_namespaces(), []);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        3,
        0,
        "topic-bytes-late",
        vec![assignment(0, 2)],
    );
    reconcile_pass(&ctx).await;
    assert!(
        shard.parked_namespaces().is_empty(),
        "re-dispatch must debit the parked-byte total"
    );

    // Drain path 2: the age bound answers the frame.
    let never = IggyNamespace::new(0, 9, 0);
    park_one_request(&shard, never).await;
    assert_ne!(shard.parked_namespaces(), []);
    for _ in 0..=PARK_MAX_PASSES {
        shard.age_parked_partition_frames(never);
    }
    assert!(
        shard.parked_namespaces().is_empty(),
        "aging out must debit the parked-byte total"
    );

    // Drain path 3: an explicit reclaim.
    park_one_request(&shard, never).await;
    assert_ne!(shard.parked_namespaces(), []);
    shard.discard_parked_partition_frames(never);
    assert!(
        shard.parked_namespaces().is_empty(),
        "reclaim must debit the parked-byte total"
    );

    drop(inbox);
}

/// The replicated-prepare shape, which no other test covers and where the
/// park path's stakes are highest: a prepare has no client, so
/// `deny_parked_client_request` no-ops on it and anything that discards it
/// loses committed data silently, recoverable only once `tick_partitions`'
/// repair driver notices the gap it left.
///
/// A backup receives the prepare before its own metadata commits (so the frame
/// parks unstamped), then applies the commit and materialises. The prepare must
/// be re-dispatched, not rejected as a prior incarnation.
#[compio::test]
async fn unstamped_parked_prepare_is_served_after_materialisation() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-prepare");
    seed_topic(&mux, 2, 0, "topic-known", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));

    // The primary replicates ahead of this node's metadata: topic slab 1 is
    // not committed here yet, so the prepare parks with `epoch: None`.
    let lagging = IggyNamespace::new(0, 1, 0);
    park_one_prepare(&shard, lagging, 7).await;
    assert_eq!(
        shard.parked_frame_count(lagging),
        1,
        "a prepare for a namespace this backup has not applied must park"
    );

    // The metadata commit catches up and the pass materialises the namespace.
    seed_topic(
        &shard.plane.metadata().mux_stm,
        3,
        0,
        "topic-late",
        vec![assignment(0, 2)],
    );
    reconcile_pass(&ctx).await;

    assert_eq!(
        shard.redispatched_frame_count(),
        1,
        "the parked prepare must be staged for re-dispatch; discarding it is \
         silent committed-data loss, since a prepare has no client to answer"
    );
    let (served, answered) = drain_inbox(&inbox);
    assert_eq!(
        served, 0,
        "the queue is the handoff, so nothing may be appended to the inbox"
    );
    assert_eq!(answered, 0, "a prepare has no client deny to send");
    assert_eq!(
        shard.metrics().partition_frames_rejected_stale_value(),
        0,
        "an unstamped prepare is not a prior incarnation"
    );
}

/// A parked prepare whose stamp names a DIFFERENT incarnation must still be
/// dropped: applying a dead topic's op into the topic that recycled its slab
/// keys diverges this replica. This is the half of the fence that stays.
#[compio::test]
async fn stamped_parked_prepare_from_a_prior_incarnation_is_rejected() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-stale");
    seed_topic(&mux, 2, 0, "topic-first", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    // Parked against the FIRST incarnation, so it carries that revision.
    park_one_prepare(&shard, ns, 7).await;
    assert_eq!(shard.parked_frame_count(ns), 1);

    // Delete and recreate: same namespace keys, new committed revision.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "topic-recreated",
        vec![assignment(0, 2)],
    );
    reconcile_pass(&ctx).await;

    let (served, _answered) = drain_inbox(&inbox);
    assert_eq!(
        served, 0,
        "a prepare stamped with the dead incarnation must not be served against \
         its replacement"
    );
    assert_eq!(
        shard.metrics().partition_frames_rejected_stale_value(),
        1,
        "and the reject must be counted"
    );
    assert_eq!(
        park_dropped_count(&shard),
        1,
        "a rejected prepare has no client deny, so its destruction must be recorded"
    );
}

/// Defence-in-depth for off-pump staging: materialisation stages the frame,
/// the delete half of a recreate leaves the namespace unmaterialised, and
/// explicit test delivery parks it a second time. Production cannot take
/// this interleaving because every pump-side reconcile apply returns to the
/// higher-ranked redispatch arm before another incarnation change can run.
/// The carried stamp still prevents simulator or test staging from deriving
/// the replacement's revision on that second park.
#[compio::test]
async fn given_a_staged_frame_when_a_recreate_lands_before_the_drain_should_reject_it_as_stale() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-restamp");
    seed_topic(&mux, 2, 0, "topic-restamp-first", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    // Parked against the FIRST incarnation, so it carries that revision.
    park_one_prepare(&shard, ns, 7).await;
    assert_eq!(shard.parked_frame_count(ns), 1);

    // The matching incarnation materialises, so the frame stages. Nothing
    // has drained it yet: that is the pump's next step.
    reconcile_pass(&ctx).await;
    assert_eq!(
        shard.redispatched_frame_count(),
        1,
        "a stamp matching the materialised epoch must stage for the pump"
    );

    // Delete + recreate the same tuple. The teardown pass removes and
    // untombstones, which is the state that makes the drain below re-park.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "topic-restamp-second",
        vec![assignment(0, 2)],
    );
    reconcile_pass(&ctx).await;
    assert!(
        !shard.plane.partitions().contains(&ns),
        "the teardown pass must have dropped the first incarnation"
    );
    assert!(
        !shard.plane.partitions().is_tombstoned(&ns),
        "and lifted the tombstone, or the drain takes the tombstone path"
    );

    assert!(
        shard.dispatch_one_redispatched_frame_for_test().await,
        "the defence-in-depth frame must be available for explicit delivery"
    );
    assert_eq!(
        shard.parked_frame_count(ns),
        1,
        "an un-materialised namespace must park the re-delivered frame again"
    );
    assert_eq!(shard.redispatched_frame_count(), 0);

    // The rebuild lands at the recreate's revision.
    reconcile_pass(&ctx).await;
    assert!(
        shard.plane.partitions().contains(&ns),
        "the replacement must materialise"
    );
    assert_eq!(
        shard.metrics().partition_frames_rejected_stale_value(),
        1,
        "the re-parked frame must keep the stamp it first parked with, so the \
         replacement rejects it instead of serving a dead incarnation's op"
    );
    assert_eq!(
        shard.redispatched_frame_count(),
        0,
        "and it must not be staged for the replacement"
    );
    assert_eq!(drain_inbox(&inbox).0, 0, "nothing may reach the pump");
}

/// Re-dispatch must not append to the shard's own inbox. `select_biased!`
/// ranks the consensus tick, which is where materialisation runs, above the
/// inbox arm, so a later op of the same partition can already be queued
/// there. Appended, the parked op lands behind it and the plane's backup gap
/// check drops the later one for not being `current_op + 1`. Same-view repair
/// can heal that gap later, but redispatch must not manufacture it.
///
/// The pump's order is the queue, then the inbox, so the assertions below
/// are on where each op sits at that moment. Whether the plane accepts them
/// is out of reach here: a solo primary never runs the gap check, and a
/// synthetic prepare cannot be applied.
#[compio::test]
async fn given_a_later_op_on_the_inbox_when_the_namespace_materialises_should_hand_back_the_parked_op_first()
 {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-order");
    seed_topic(&mux, 2, 0, "topic-order", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    park_one_prepare(&shard, ns, 5).await;
    assert_eq!(shard.parked_frame_count(ns), 1);

    // Op 6 reaches the inbox while op 5 is still parked, as it does whenever
    // the primary keeps replicating through the convergence window.
    inbox
        .main_tx
        .try_send(shard::ShardFrame::consensus(
            0,
            build_partition_prepare(ns, 6),
        ))
        .expect("capacity for one queued prepare");

    reconcile_pass(&ctx).await;

    assert_eq!(
        shard.parked_frame_count(ns),
        0,
        "materialisation must drain the park entry"
    );
    assert_eq!(
        drain_main_lane_prepare_ops(&inbox),
        vec![6],
        "op 5 must not be appended behind op 6; the plane would then see 6 \
         first and drop it as a gap"
    );
    assert_eq!(
        shard.redispatched_frame_count(),
        1,
        "op 5 must be handed back through the queue the pump drains before it \
         reads the inbox"
    );
    assert_eq!(
        park_dropped_count(&shard),
        0,
        "and neither op may be counted as a drop"
    );
}

/// Parking commits nothing and puts nothing in the work set, so a frame
/// that parks on a converged shard is held for the process lifetime unless
/// every pass ages it.
#[compio::test]
async fn given_converged_shard_when_a_frame_parks_should_age_it_without_a_commit() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-park");
    seed_topic(&mux, 2, 0, "topic-park", vec![assignment(0, 1)]);

    let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    reconcile_pass(&ctx).await;
    reconcile_pass(&ctx).await;
    assert!(
        ctx.pending.borrow().is_empty(),
        "the shard must be converged"
    );

    let unbuilt = IggyNamespace::new(0, 0, 7);
    park_one_request(&shard, unbuilt).await;
    assert!(
        !shard.parked_namespaces().is_empty(),
        "the frame must be parked for this test to mean anything"
    );
    for _ in 0..=PARK_MAX_PASSES {
        Box::pin(reconcile_once(&ctx)).await;
    }
    assert!(
        shard.parked_namespaces().is_empty(),
        "every pass must age the parked frame until it is answered"
    );
}

/// A pass that stops at `DISK_VISITS_PER_PASS` leaves builds to the next
/// one, so it must not age a request parked for a build still queued
/// behind the cap.
#[compio::test]
async fn given_more_builds_than_the_admission_window_when_reconciling_should_serve_the_parked_request()
 {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    let last_partition = (PARK_MAX_PASSES as usize + 1) * DISK_VISITS_PER_PASS;
    seed_stream(&mux, 1, "stream-backlog");
    seed_topic(
        &mux,
        2,
        0,
        "topic-backlog",
        (0..=u32::try_from(last_partition).unwrap())
            .map(|partition_id| assignment(partition_id, u64::from(partition_id) + 1))
            .collect(),
    );
    let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let parked = IggyNamespace::new(0, 0, last_partition);
    park_one_request(&shard, parked).await;
    assert_eq!(shard.parked_frame_count(parked), 1);

    let mut capped_passes = 0;
    while Box::pin(reconcile_once(&ctx)).await {
        shard.apply_reconcile_ops();
        capped_passes += 1;
    }
    shard.apply_reconcile_ops();

    assert!(
        capped_passes > PARK_MAX_PASSES as usize,
        "the backlog must outlast the admission window"
    );
    assert_eq!(shard.parked_frame_count(parked), 0);
    assert_eq!(
        shard.redispatched_frame_count(),
        1,
        "the build must hand the request to the pump"
    );
    assert_eq!(
        shard.metrics().partition_requests_denied_transient_value(),
        0,
        "no capped pass may answer the request before its build"
    );
}

/// Namespace stays committed, `build_partition_fresh` keeps failing. One
/// failure must destroy nothing: `next_backoff(1)` is a second, the rebuild
/// usually lands on the next pass, and the sweep cannot tell a transient
/// ENOSPC from a permanent one. Request gets the age bound, prepare is kept.
#[compio::test]
async fn a_backed_off_build_ages_requests_and_retains_prepares() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-backoff");
    seed_topic(&mux, 2, 0, "topic-backoff", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 16);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    park_one_request(&shard, ns).await;
    park_one_prepare(&shard, ns, 7).await;
    assert_eq!(shard.parked_namespaces(), vec![ns]);

    // Stand in for a failed build (ENOSPC / EPERM): the additions pass skips
    // a backed-off namespace, so it stays committed and unmaterialised.
    ctx.record_failure(ns, FailureCause::Add, Instant::now());
    reconcile_pass(&ctx).await;

    assert!(
        !ctx.shard.plane.partitions().contains(&ns),
        "a backed-off namespace must not have been built"
    );
    assert_eq!(
        shard.parked_frame_count(ns),
        2,
        "one failed build must not destroy anything; the backoff is a second"
    );

    // Held only until the request outlives the admission window.
    for _ in 0..PARK_MAX_PASSES {
        reconcile_pass(&ctx).await;
    }
    assert_eq!(
        shard.parked_frame_count(ns),
        1,
        "the request must age out, so no client waits out its read timeout"
    );
    assert_eq!(
        drain_staged_client_sends(&inbox),
        1,
        "and it must be answered, not dropped"
    );
    assert_eq!(
        park_dropped_count(&shard),
        0,
        "the prepare must be retained instead of forcing journal repair"
    );

    // Retained across an unbounded number of further passes.
    for _ in 0..(PARK_MAX_PASSES * 4) {
        reconcile_pass(&ctx).await;
    }
    assert_eq!(
        shard.parked_frame_count(ns),
        1,
        "prepares are bounded by the byte budget, never by the age bound"
    );
}

/// Delete + recreate recycles the slab keys, so a frame parked against the
/// dead incarnation is byte-identical to one for its replacement. Draining
/// it into the new partition would land a dead topic's write inside the live
/// one, and the incarnation fence cannot catch it: that compares the
/// committed revision against the routing row, both of which describe the
/// NEW incarnation. Only the epoch stamped at park time separates them.
#[compio::test]
async fn parked_frames_from_a_prior_incarnation_are_not_served_by_its_replacement() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-epoch");
    seed_topic(&mux, 2, 0, "topic-epoch", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    // Parked against the first incarnation, before any pass builds it.
    park_one_request(&shard, ns).await;
    assert_eq!(shard.parked_namespaces(), vec![ns]);
    assert_eq!(
        shard.metrics().partition_frames_rejected_stale_value(),
        0,
        "nothing rejected yet"
    );

    // Recreate the same tuple. The namespace is unchanged; only
    // `created_revision` moves.
    seed_delete_topic(&shard.plane.metadata().mux_stm, 3, 0, 0);
    seed_topic(
        &shard.plane.metadata().mux_stm,
        4,
        0,
        "topic-epoch",
        vec![assignment(0, 1)],
    );

    // The pass builds the SECOND incarnation and drains the park entry.
    reconcile_pass(&ctx).await;

    assert!(
        shard.plane.partitions().contains(&ns),
        "the recreated incarnation must materialise"
    );
    assert!(
        shard.parked_namespaces().is_empty(),
        "the park entry must be drained by the materialisation"
    );
    assert_eq!(
        shard.metrics().partition_frames_rejected_stale_value(),
        1,
        "the frame stamped with the dead incarnation must be rejected, not \
         re-dispatched into its replacement"
    );
}

#[compio::test]
async fn park_overflow_without_reply_owner_keeps_http_slot_untouched() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-overflow");
    seed_topic(&mux, 2, 0, "topic-overflow", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ns = IggyNamespace::new(0, 0, 0);
    let (_slot, mut reply_rx) = register_waiting_client(&shard);

    // Fill the buffer to its cap, then one more.
    for _ in 0..PARK_CAP {
        park_one_request(&shard, ns).await;
    }
    assert_eq!(
        park_overflow_count(&shard),
        0,
        "everything up to the cap parks without shedding"
    );

    assert_eq!(
        shard.metrics().partition_requests_denied_transient_value(),
        0,
        "nothing has been answered yet; the parked frames are still waiting"
    );

    park_one_request(&shard, ns).await;
    assert_eq!(
        park_overflow_count(&shard),
        1,
        "the frame past the cap must be shed and counted, not parked"
    );
    assert_eq!(
        shard.parked_frame_count(ns),
        PARK_CAP,
        "the shed frame must not have grown the buffer past its cap"
    );
    assert!(
        matches!(reply_rx.try_recv(), Ok(None)),
        "a parked request without its reply owner must not fill an HTTP slot"
    );
    assert_eq!(
        shard.metrics().partition_requests_denied_transient_value(),
        0
    );
    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::PARTITION,
            shard::metrics::frame_drop_reason::DELIVERY_FAILED
        ),
        1
    );
}

/// A staged denial without a reply owner is counted as undelivered.
#[compio::test]
async fn overflow_deny_is_not_counted_when_the_client_is_gone() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-overflow-gone");
    seed_topic(&mux, 2, 0, "topic-overflow-gone", vec![assignment(0, 1)]);

    // No client registered: every `send_to_client` fails `ClientNotFound`.
    let shard = build_test_shard(0, &config, mux);
    let ns = IggyNamespace::new(0, 0, 0);

    for _ in 0..=PARK_CAP {
        park_one_request(&shard, ns).await;
    }

    assert_eq!(
        park_overflow_count(&shard),
        1,
        "the frame past the cap is still shed and counted"
    );
    assert_eq!(
        shard.metrics().partition_requests_denied_transient_value(),
        0,
        "a deny the bus could not deliver must not be counted as an answer"
    );
    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::PARTITION,
            shard::metrics::frame_drop_reason::DELIVERY_FAILED,
        ),
        1,
        "it must be counted as an undelivered reply instead"
    );
}

/// The age bound answers requests and steps over prepares. Expiring a
/// prepare would force same-view repair despite the bytes still being held
/// locally, and passes are commit-driven, so a create burst elapses four in
/// milliseconds across every parked namespace at once.
#[compio::test]
async fn aging_answers_requests_and_never_expires_a_prepare() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-prepare-age");
    seed_topic(&mux, 2, 0, "topic-prepare-age", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ns = IggyNamespace::new(0, 0, 0);

    park_one_prepare(&shard, ns, 7).await;
    park_one_request(&shard, ns).await;
    for _ in 0..=PARK_MAX_PASSES {
        shard.age_parked_partition_frames(ns);
    }

    assert_eq!(
        shard.parked_frame_count(ns),
        1,
        "the request ages out; the prepare stays"
    );
    assert_eq!(
        drain_staged_client_sends(&inbox),
        1,
        "the request must be answered rather than dropped"
    );
    assert_eq!(
        shard.metrics().partition_requests_denied_transient_value(),
        1
    );
    assert_eq!(
        park_dropped_count(&shard),
        0,
        "nothing may be destroyed on an age bound"
    );
}

/// The one path that still destroys a prepare: namespace gone from this
/// shard, so holding it buys nothing. No client, so `park_dropped` is the
/// only record the op existed.
#[compio::test]
async fn a_discarded_prepare_is_counted_even_though_nobody_can_be_answered() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-prepare-discard");
    seed_topic(&mux, 2, 0, "topic-prepare-discard", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ns = IggyNamespace::new(0, 0, 0);

    park_one_prepare(&shard, ns, 7).await;
    shard.discard_parked_partition_frames(ns);

    assert_eq!(shard.parked_frame_count(ns), 0, "the prepare is gone");
    assert_eq!(
        drain_staged_client_sends(&inbox),
        0,
        "a prepare has no client to answer"
    );
    assert_eq!(
        shard.metrics().partition_requests_denied_transient_value(),
        0,
        "and must not be reported as an answered request"
    );
    assert_eq!(
        park_dropped_count(&shard),
        1,
        "the destroyed op must leave a record; silence here is invisible loss"
    );
}

/// A frame larger than the per-namespace cap failed the check even against
/// an empty entry, so it could never park. A prepare already at quorum may
/// no longer retransmit, so shedding it forces later same-view repair.
#[compio::test]
async fn a_frame_over_the_namespace_byte_cap_still_parks_into_an_empty_entry() {
    const OVER_NAMESPACE_CAP: usize = 5 * 1024 * 1024;

    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-oversize");
    seed_topic(&mux, 2, 0, "topic-oversize", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ns = IggyNamespace::new(0, 0, 0);

    shard
        .on_message(build_partition_request_sized(ns, OVER_NAMESPACE_CAP))
        .await;
    assert_eq!(
        shard.parked_frame_count(ns),
        1,
        "the first frame of an empty entry must park regardless of the per-namespace cap"
    );
    assert_eq!(
        park_overflow_count(&shard),
        0,
        "and must not be shed doing it"
    );

    // The waiver is for the first frame only; the cap still applies after.
    shard
        .on_message(build_partition_request_sized(ns, OVER_NAMESPACE_CAP))
        .await;
    assert_eq!(
        shard.parked_frame_count(ns),
        1,
        "a second oversize frame must be shed, or one namespace eats the shard budget"
    );
    assert_eq!(park_overflow_count(&shard), 1);
}

/// A namespace whose build is still in flight keeps its frames -- but not
/// forever, or the park buffer grows with a namespace that never materialises.
/// The bound is in reconciler passes so the simulator's virtual clock governs
/// it.
///
/// Driven through `age_parked_partition_frames` directly. The sweep calls it
/// once per pass for a namespace still building, and that branch is the only
/// way a committed, non-backed-off namespace reaches the bound - which a unit
/// test cannot stage, since its build completes on the first pass.
///
/// Uses a shard with a live inbox: the deny is staged onto the pump, so a
/// shard with no sender would report the frame answered while nothing was
/// ever handed anywhere.
#[compio::test]
async fn parked_frames_are_answered_once_they_outlive_their_admission_window() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-age");
    seed_topic(&mux, 2, 0, "topic-age", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ns = IggyNamespace::new(0, 0, 0);

    park_one_request(&shard, ns).await;
    assert_eq!(shard.parked_frame_count(ns), 1);

    // Each pass ages the frame; it survives until it is over the bound.
    for pass in 0..PARK_MAX_PASSES {
        assert_eq!(
            shard.age_parked_partition_frames(ns),
            0,
            "pass {pass} is still inside the admission window"
        );
        assert_eq!(shard.parked_frame_count(ns), 1);
    }
    assert_eq!(
        shard.age_parked_partition_frames(ns),
        1,
        "the pass past the bound must answer the frame"
    );
    assert_eq!(shard.parked_frame_count(ns), 0);
    assert_eq!(
        drain_staged_client_sends(&inbox),
        1,
        "the answer must actually reach the pump, not just the counter"
    );
    assert_eq!(
        shard.metrics().partition_requests_denied_transient_value(),
        1,
        "and it must be answered with a retriable status, not dropped"
    );
}

/// The counter must credit only denies the pump accepted. It previously
/// incremented before the `try_send`, so a shard whose inbox refused the frame
/// (or had no sender at all) still reported the client answered.
#[compio::test]
async fn transient_deny_is_not_counted_when_the_inbox_cannot_take_it() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-deny-drop");
    seed_topic(&mux, 2, 0, "topic-deny-drop", vec![assignment(0, 1)]);

    let (shard, inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ns = IggyNamespace::new(0, 0, 0);
    park_one_request(&shard, ns).await;

    // Kill the pump side, so every staged frame is refused.
    drop(inbox);

    for _ in 0..=PARK_MAX_PASSES {
        shard.age_parked_partition_frames(ns);
    }

    assert_eq!(shard.parked_frame_count(ns), 0, "the frame still ages out");
    assert_eq!(
        shard.metrics().partition_requests_denied_transient_value(),
        0,
        "a deny the inbox refused must not be counted as an answer"
    );
}

/// The frame cap is request-only. Applied to prepares it is the binding
/// constraint for any footprint under `NAMESPACE_BUDGET / PARK_CAP` (32 KiB),
/// so header-only prepares would shed at 128 frames, 512 KiB into a 4 MiB
/// budget, and the byte budgets would never speak. Small-append prepares
/// would then be destroyed exactly as before the class split, at every
/// replica count: quorum always leaves at least one surplus backup, so a
/// lagging one loses shed prepares with nobody noticing.
#[compio::test]
async fn the_frame_cap_bounds_requests_only_so_small_prepares_reach_the_byte_budget() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-frame-cap");
    seed_topic(&mux, 2, 0, "topic-frame-cap", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ns = IggyNamespace::new(0, 0, 0);

    // Well past the frame cap, prepares keep parking.
    let beyond_cap = PARK_CAP + 72;
    for op in 0..beyond_cap {
        park_one_prepare(&shard, ns, op as u64).await;
    }
    assert_eq!(
        shard.parked_frame_count(ns),
        beyond_cap,
        "the frame cap must not shed prepares"
    );
    assert_eq!(park_overflow_count(&shard), 0);

    // A request into that same deep entry is still capped.
    park_one_request(&shard, ns).await;
    assert_eq!(
        shard.parked_frame_count(ns),
        beyond_cap,
        "a request past the cap must still be shed"
    );
    assert_eq!(park_overflow_count(&shard), 1);

    // The per-namespace byte budget is what finally stops the prepares.
    for op in beyond_cap..=HEADER_FRAMES_PER_NAMESPACE {
        park_one_prepare(&shard, ns, op as u64).await;
    }
    assert_eq!(
        shard.parked_frame_count(ns),
        HEADER_FRAMES_PER_NAMESPACE,
        "prepares must admit up to the byte budget, not the frame cap"
    );
    assert_eq!(
        park_overflow_count(&shard),
        2,
        "and the frame crossing the byte budget is the only further shed"
    );
}

/// The frame cap bounds count, not residency: `Message::into_generic` is a
/// retag, so each entry keeps its whole buffer, up to 64 MiB. With only a
/// frame cap one namespace could pin 128 x 64 MiB, so bytes must bite first.
///
/// Single namespace, so this proves the PER-NAMESPACE cap: 1 MiB bodies
/// charge 1052672 each, so the 4th crosses 4 MiB, nowhere near the shard-wide
/// 16 MiB that
/// [`park_shard_wide_byte_budget_sheds_a_namespace_that_would_cross_it`]
/// covers.
#[compio::test]
async fn park_namespace_byte_budget_sheds_large_frames_before_the_frame_cap() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-bytes");
    seed_topic(&mux, 2, 0, "topic-bytes", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let ns = IggyNamespace::new(0, 0, 0);

    for _ in 0..PARK_CAP {
        shard
            .on_message(build_partition_request_sized(ns, MIB_BODY))
            .await;
        if park_overflow_count(&shard) > 0 {
            break;
        }
    }

    assert_eq!(
        shard.parked_frame_count(ns),
        PER_NAMESPACE_MIB_FRAMES,
        "the per-namespace budget admits {PER_NAMESPACE_MIB_FRAMES} x {MIB_FOOTPRINT} \
         and sheds the next"
    );
    assert_eq!(park_overflow_count(&shard), 1);
}

/// Shard-wide budget on its own terms: fill several namespaces to just under
/// it, then one frame into a fresh namespace. The per-namespace check waives
/// the first frame of an empty entry, so only the shard-wide check can shed.
///
/// Needs its own test because nothing else reaches it: a single namespace
/// hits its quarter-sized cap first, leaving `MAX_PARKED_BYTES` unexercised.
#[compio::test]
async fn park_shard_wide_byte_budget_sheds_a_namespace_that_would_cross_it() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-shard-bytes");
    seed_topic(&mux, 2, 0, "topic-shard-bytes", vec![assignment(0, 1)]);

    let shard = build_test_shard(0, &config, mux);
    let filled = SHARD_BUDGET / (PER_NAMESPACE_MIB_FRAMES * MIB_FOOTPRINT);
    for topic_id in 0..filled {
        let ns = IggyNamespace::new(0, topic_id, 0);
        for _ in 0..PER_NAMESPACE_MIB_FRAMES {
            shard
                .on_message(build_partition_request_sized(ns, MIB_BODY))
                .await;
        }
    }
    assert_eq!(
        park_overflow_count(&shard),
        0,
        "{filled} namespaces x {PER_NAMESPACE_MIB_FRAMES} frames must all fit"
    );

    // One frame into an empty entry: per-namespace waived, shard-wide not.
    // Two distinct fresh namespaces, so the entryless shed path runs twice.
    // It has no `ParkEntry` to warn once from and is gated shard-wide
    // instead; the gate is log volume only, so the counter still records
    // every shed.
    for offset in 0..2 {
        let crossing = IggyNamespace::new(0, filled + offset, 0);
        shard
            .on_message(build_partition_request_sized(crossing, MIB_BODY))
            .await;
        assert_eq!(
            shard.parked_frame_count(crossing),
            0,
            "the frame that would cross the shard-wide budget must be shed"
        );
    }
    assert_eq!(park_overflow_count(&shard), 2);
}

/// A frame parks while the namespace is un-materialised, then teardown
/// fences it. `ConfirmRemove` would answer the frame, but a disk delete that
/// keeps failing never enqueues one, so the sweep has to.
#[compio::test]
async fn parked_frames_of_a_tombstoned_namespace_are_reclaimed_without_confirm_remove() {
    let tmp = TempDir::new().expect("tempdir for system path");
    let config = test_config(&tmp);
    let mux = TestMux::default();
    seed_stream(&mux, 1, "stream-tombstone-park");
    seed_topic(&mux, 2, 0, "topic-tombstone-park", vec![assignment(0, 1)]);

    let (shard, _inbox) = build_test_shard_with_inbox(0, &config, mux, 8);
    let ctx = make_ctx(Rc::clone(&shard), Rc::new(config));
    let ns = IggyNamespace::new(0, 0, 0);

    park_one_request(&shard, ns).await;
    assert_eq!(
        shard.parked_frame_count(ns),
        1,
        "the request must park while the namespace is un-materialised"
    );

    // Teardown's synchronous fence, without the `ConfirmRemove` a wedged
    // disk delete never reaches. It also stops the pass below from building
    // the namespace, which is what would otherwise drain the entry.
    shard.plane.partitions().tombstone(ns);
    shard.shards_table().remove(&ns);

    reconcile_pass(&ctx).await;
    assert_eq!(
        shard.parked_frame_count(ns),
        0,
        "frames behind a tombstone must not wait on a ConfirmRemove that may never come"
    );
    assert!(
        shard.plane.partitions().is_tombstoned(&ns),
        "and the fence must still be standing, so this was the sweep's doing"
    );
}

/// Mirrors `MAX_PARKED_PER_NAMESPACE` in `shard::park_if_unmaterialised`.
const PARK_CAP: usize = 128;

/// Mirrors `MAX_PARKED_BYTES`.
const SHARD_BUDGET: usize = 16 * 1024 * 1024;

/// Mirrors `MAX_PARKED_BYTES_PER_NAMESPACE`.
const NAMESPACE_BUDGET: usize = SHARD_BUDGET / 4;

/// Body the byte-budget tests park, and its charged footprint: a parked
/// frame keeps its whole `MESSAGE_ALIGN`-granular buffer, so the header
/// pushes a 1 MiB body into the next page.
const MIB_BODY: usize = 1024 * 1024;

const MIB_FOOTPRINT: usize = MIB_BODY + 4096;

/// Footprint of a header-only frame: buffers are `MESSAGE_ALIGN`-granular.
const HEADER_FOOTPRINT: usize = 4096;

/// Header-only frames one namespace admits before its byte budget refuses
/// more. Requests stop at [`PARK_CAP`] long before this; prepares do not.
const HEADER_FRAMES_PER_NAMESPACE: usize = NAMESPACE_BUDGET / HEADER_FOOTPRINT;

/// [`MIB_BODY`] frames one namespace admits before its budget refuses more.
const PER_NAMESPACE_MIB_FRAMES: usize = NAMESPACE_BUDGET / MIB_FOOTPRINT;

/// Mirrors `MAX_PARKED_PASSES`.
const PARK_MAX_PASSES: u32 = 3;

/// Top 16 bits are the owning shard, so this resolves to shard 0's registry
/// and `send_to_client` takes the local path instead of a forward fn.
const TEST_CLIENT_ID: u128 = 1;

const TEST_REQUEST_ID: u64 = 1;

/// `cluster::multi_shard_partition_convergence` exists to drive the
/// cross-core path, which only happens for namespaces the connection's shard
/// does not own. That property is a murmur3 outcome, invisible from the
/// integration test itself: it would stay green while silently degrading to
/// single-shard if the hash, the shard count or the partition placement
/// changed. Pin it here, where the assignment is a pure function, over the
/// namespaces that test creates on its three shards (stream 0, topics 0..8,
/// partition 0 - the slab keys the STM hands out), for each placement it
/// runs: with shard 0 as a partition owner, and with partitions kept off it.
#[test]
fn given_the_integration_topics_when_placed_on_three_shards_should_straddle_shards() {
    const SHARDS: u16 = 3;
    const TOPICS: usize = 8;
    for (skip_shard_zero, expected_owners) in [
        (false, BTreeSet::from([0, 1, 2])),
        (true, BTreeSet::from([1, 2])),
    ] {
        let placement = PartitionShards::new(SHARDS, skip_shard_zero);
        let owners: BTreeSet<u16> = (0..TOPICS)
            .map(|topic_id| placement.shard_for(&IggyNamespace::new(0, topic_id, 0)))
            .collect();
        assert_eq!(
            owners, expected_owners,
            "skip_shard_zero = {skip_shard_zero}: the integration test's topics must land \
             on more than one partition shard, else it silently stops covering the \
             cross-core path"
        );
    }
}

fn park_overflow_count(shard: &TestShard) -> u64 {
    shard.metrics().frame_drop_count(
        shard::metrics::frame_drop_variant::PARTITION,
        shard::metrics::frame_drop_reason::PARK_OVERFLOW,
    )
}

fn park_dropped_count(shard: &TestShard) -> u64 {
    shard.metrics().frame_drop_count(
        shard::metrics::frame_drop_variant::PARTITION,
        shard::metrics::frame_drop_reason::PARK_DROPPED,
    )
}

/// Register the client id [`build_partition_request`] stamps plus a waiter
/// for its request id, so a deny reaching the bus resolves a oneshot. The
/// guard keeps the slot installed.
fn register_waiting_client(
    shard: &TestShard,
) -> (
    message_bus::ReplySlotGuard<'_, u128>,
    futures::channel::oneshot::Receiver<message_bus::BusMessage>,
) {
    shard
        .bus
        .clients()
        .insert_in_process(TEST_CLIENT_ID)
        .expect("fresh client key");
    shard
        .bus
        .clients()
        .install_reply_slot(TEST_CLIENT_ID, TEST_REQUEST_ID)
        .expect("reply slot installs")
}
