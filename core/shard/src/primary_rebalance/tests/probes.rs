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

use super::handoffs::insert_partition;
use super::shedding::set_overloaded;
use super::*;

#[compio::test]
async fn given_pending_target_probe_when_reply_is_stale_or_mismatched_should_not_grant() {
    for changed in [
        "cluster",
        "nonce",
        "metadata view",
        "namespace",
        "incarnation",
        "configuration",
        "partition view",
        "commit",
        "target",
        "expired",
    ] {
        let (shard, inbox) = owner();
        let mut reply = arm(&shard, MovePhase::Probe);
        match changed {
            "cluster" => reply.cluster += 1,
            "nonce" => reply.nonce += 1,
            "metadata view" => reply.view += 1,
            "namespace" => reply.namespace += 1,
            "incarnation" => reply.created_revision += 1,
            "configuration" => reply.configuration_epoch += 1,
            "partition view" => reply.partition_view += 1,
            "commit" => reply.commit += 1,
            "target" => reply.replica = 0,
            "expired" => {
                shard
                    .primary_rebalance
                    .borrow_mut()
                    .pending
                    .values_mut()
                    .next()
                    .unwrap()
                    .since = Instant::now()
                    .checked_sub(PROBE_TIMEOUT + PROBE_INTERVAL)
                    .unwrap();
            }
            _ => unreachable!(),
        }
        shard.on_primary_rebalance(reply, Vec::new()).await;
        assert!(
            inbox.try_recv().is_err(),
            "{changed} reply granted a transfer"
        );
        assert!(shard.bus.sent.borrow().is_empty());
        assert!(
            shard
                .primary_rebalance
                .borrow()
                .pending
                .values()
                .next()
                .is_some_and(|pending| pending.phase == MovePhase::Probe)
        );
    }
}

#[compio::test]
async fn given_four_voters_when_only_the_target_confirms_should_wait_for_a_partition_quorum() {
    const VOTERS: u8 = 4;
    const WITNESS: u8 = 1;
    const OFFLINE: u8 = 3;
    let (shard, inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
    let source = arm(&shard, MovePhase::Capture);
    assert_eq!(source.replica, 0);
    shard.primary_rebalance.borrow_mut().eligible[usize::from(OFFLINE)] = false;
    shard.on_primary_rebalance(source, Vec::new()).await;
    let mut reply = shard.bus.sent.borrow()[0].1;
    assert!(shard.bus.sent.borrow().iter().any(|(node, probe)| {
        *node == WITNESS && probe.kind == PrimaryRebalanceKind::PartitionProbe
    }));
    assert!(
        shard
            .bus
            .sent
            .borrow()
            .iter()
            .all(|(node, _)| *node != OFFLINE)
    );
    reply.kind = PrimaryRebalanceKind::PartitionReply;
    reply.replica = TARGET;
    reply.ready = 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        inbox.try_recv().is_err(),
        "a duplicate cannot complete the quorum"
    );
    reply.replica = WITNESS;
    reply.ready = 0;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        inbox.try_recv().is_err(),
        "metadata alone cannot confirm the partition"
    );
    reply.ready = 1;
    let mut stale = reply;
    stale.partition_view += 1;
    shard.on_primary_rebalance(stale, Vec::new()).await;
    assert!(inbox.try_recv().is_err());
    shard.on_primary_rebalance(reply, Vec::new()).await;
    let ShardFrame::Lifecycle(LifecycleFrame::PrimaryRebalance(frame)) = inbox.try_recv().unwrap()
    else {
        panic!("expected a local grant");
    };
    assert!(
        matches!(*frame, LocalRebalance::Wire(grant) if grant.kind == PrimaryRebalanceKind::PrimaryTransfer && grant.target == TARGET)
    );
}

#[compio::test]
async fn given_a_local_witness_when_shutdown_starts_before_the_target_replies_should_cancel_the_move()
 {
    const VOTERS: u8 = 4;
    const COORDINATOR: u8 = 1;
    const OFFLINE: usize = 3;
    let (shard, _inbox) =
        owner_at::<PingPongSuperblock>(None, COORDINATOR, VOTERS, u32::from(COORDINATOR));
    let target = arm(&shard, MovePhase::Probe);
    shard.primary_rebalance.borrow_mut().eligible[OFFLINE] = false;
    let mut witness = target;
    witness.replica = COORDINATOR;
    shard.on_primary_rebalance(witness, Vec::new()).await;
    assert_eq!(
        shard
            .primary_rebalance
            .borrow()
            .pending
            .values()
            .next()
            .unwrap()
            .confirmed,
        (1 << COORDINATOR) | 1,
        "the source and coordinator have confirmed"
    );

    shard.begin_primary_handoff();
    shard.on_primary_rebalance(target, Vec::new()).await;
    assert!(shard.bus.sent.borrow().is_empty(), "granted after shutdown");
    assert!(shard.primary_rebalance.borrow().pending.is_empty());
}

#[compio::test]
async fn given_a_witness_leaving_before_the_target_replies_should_withdraw_placement_and_the_move()
{
    const VOTERS: u8 = 4;
    const WITNESS: u8 = 1;
    const OFFLINE: usize = 3;
    let (shard, inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
    let target = arm(&shard, MovePhase::Probe);
    let mut witness = target;
    witness.replica = WITNESS;
    let mut decline = probe_header(
        shard.plane.metadata().consensus.as_ref().unwrap(),
        NONCE + 1,
    );
    decline.kind = PrimaryRebalanceKind::MetadataReply;
    decline.replica = WITNESS;
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        state.eligible[OFFLINE] = false;
        state.readiness_known = true;
        state.live_nodes = node_mask(&state.eligible);
        let peer = &mut state.peers[usize::from(WITNESS)];
        peer.sent_at = Some(shard.bus.monotonic_now());
        peer.nonce = Some(decline.nonce);
    }
    shard.on_primary_rebalance(witness, Vec::new()).await;
    let mut stale = decline;
    stale.nonce -= 1;
    shard.on_primary_rebalance(stale, Vec::new()).await;
    {
        let state = shard.primary_rebalance.borrow();
        assert!(state.eligible[usize::from(WITNESS)]);
        assert_eq!(
            state
                .pending
                .values()
                .next()
                .unwrap()
                .confirmed
                .count_ones(),
            2
        );
    }
    shard.on_primary_rebalance(decline, Vec::new()).await;
    assert!(!shard.primary_rebalance.borrow().eligible[usize::from(WITNESS)]);
    shard.on_primary_rebalance(target, Vec::new()).await;
    assert!(inbox.try_recv().is_err());
    assert!(shard.primary_rebalance.borrow().pending.is_empty());
}

#[compio::test]
async fn given_primary_frontier_when_target_confirms_it_should_grant_the_source_primary_once() {
    let (shard, inbox) = owner();
    let mut source = arm(&shard, MovePhase::Capture);
    source.commit = COMMITTED + 1;
    let mut wrong_source = source;
    wrong_source.replica = TARGET;
    shard.on_primary_rebalance(wrong_source, Vec::new()).await;
    assert!(shard.bus.sent.borrow().is_empty());
    assert!(inbox.try_recv().is_err());

    shard.on_primary_rebalance(source, Vec::new()).await;
    let (target, probe) = shard.bus.sent.borrow()[0];
    assert_eq!(target, TARGET);
    assert_eq!(probe.kind, PrimaryRebalanceKind::PartitionProbe);
    assert_eq!(probe.commit, source.commit);
    assert_eq!(probe.nonce, source.nonce);
    assert_eq!(probe.replica, 0);
    assert!(inbox.try_recv().is_err());
    shard.on_primary_rebalance(source, Vec::new()).await;
    assert_eq!(shard.bus.sent.borrow().len(), 1);

    let mut reply = probe;
    reply.kind = PrimaryRebalanceKind::PartitionReply;
    reply.replica = TARGET;
    reply.ready = 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        inbox.try_recv().is_err(),
        "the coordinator must not grant its own replica of the partition"
    );
    let (source_replica, grant) = shard.bus.sent.borrow()[1];
    assert_eq!(source_replica, source.replica);
    assert_eq!(grant.kind, PrimaryRebalanceKind::PrimaryTransfer);
    assert_eq!(grant.replica, 0);
    assert_eq!(grant.view, METADATA_VIEW);
    assert_eq!(grant.nonce, NONCE);
    assert_eq!(grant.namespace, probe.namespace);
    assert_eq!(grant.created_revision, probe.created_revision);
    assert_eq!(grant.partition_view, PARTITION_VIEW);
    assert_eq!(grant.target, TARGET);
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert_eq!(
        shard.bus.sent.borrow().len(),
        2,
        "a replay must not issue a second grant"
    );

    let (source_node, source_inbox) =
        owner_at::<PingPongSuperblock>(None, source_replica, REPLICAS, METADATA_VIEW);
    let received_at = source_node.bus.monotonic_now();
    source_node.on_primary_rebalance(grant, Vec::new()).await;
    let ShardFrame::Lifecycle(LifecycleFrame::PrimaryRebalance(frame)) =
        source_inbox.try_recv().unwrap()
    else {
        panic!("the source must route the grant to the partition's shard");
    };
    let LocalRebalance::Transfer { namespace, request } = *frame else {
        panic!("a grant must yield a transfer");
    };
    assert_eq!(namespace.inner(), probe.namespace);
    assert_eq!(request.created_revision, grant.created_revision);
    assert_eq!(request.expected_view, PARTITION_VIEW);
    assert_eq!(request.target, TARGET);
    assert_eq!(
        request.expires_at,
        received_at + GRANT_TIMEOUT,
        "the source must time the grant on its own clock"
    );
}

#[compio::test]
async fn given_a_grant_frame_when_its_sender_is_not_the_ready_metadata_primary_should_drop_it() {
    for changed in ["none", "cluster", "metadata view", "sender", "not ready"] {
        let (source_node, inbox) =
            owner_at::<PingPongSuperblock>(None, SOURCE, REPLICAS, METADATA_VIEW);
        let consensus = source_node.plane.metadata().consensus.as_ref().unwrap();
        let mut grant = probe_header(consensus, NONCE);
        grant.replica = consensus.primary_index(METADATA_VIEW);
        grant.kind = PrimaryRebalanceKind::PrimaryTransfer;
        grant.namespace = IggyNamespace::new(1, 1, 0).inner();
        grant.created_revision = CREATED_REVISION;
        grant.partition_view = PARTITION_VIEW;
        grant.target = TARGET;
        match changed {
            "none" => {}
            "cluster" => grant.cluster += 1,
            "metadata view" => grant.view += 1,
            "sender" => grant.replica = TARGET,
            "not ready" => consensus.begin_view_probe(),
            _ => unreachable!(),
        }
        source_node.on_primary_rebalance(grant, Vec::new()).await;
        assert_eq!(inbox.try_recv().is_ok(), changed == "none", "{changed}");
    }
}

#[compio::test]
async fn given_the_coordinator_leads_the_partition_when_target_confirms_it_should_grant_through_its_own_ingress()
 {
    let (shard, inbox) = owner();
    let reply = arm_source_at_the_coordinator(&shard);
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        shard.bus.sent.borrow().is_empty(),
        "a local grant must not leave the node"
    );
    let ShardFrame::Lifecycle(LifecycleFrame::PrimaryRebalance(frame)) = inbox.try_recv().unwrap()
    else {
        panic!("the grant must enter the metadata owner's inbox");
    };
    let frame = *frame;
    let LocalRebalance::Wire(grant) = &frame else {
        panic!("a local grant must take the wire path");
    };
    assert_eq!(grant.kind, PrimaryRebalanceKind::PrimaryTransfer);
    shard.on_local_rebalance(frame).await;
    let ShardFrame::Lifecycle(LifecycleFrame::PrimaryRebalance(frame)) = inbox.try_recv().unwrap()
    else {
        panic!("the checked grant must reach the partition's shard");
    };
    let LocalRebalance::Transfer { request, .. } = *frame else {
        panic!("a grant must yield a transfer");
    };
    assert_eq!(request.expected_view, reply.partition_view);
    assert_eq!(request.target, TARGET);
}

/// A move of a partition that the coordinator leads, and the target's ready
/// reply to its probe.
fn arm_source_at_the_coordinator(shard: &TestShard) -> PrimaryRebalanceHeader {
    let mut reply = arm(shard, MovePhase::Probe);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let led_view = (PARTITION_VIEW..=PARTITION_VIEW + u32::from(REPLICAS))
        .find(|view| consensus.primary_index(*view) == consensus.replica())
        .unwrap();
    let mut state = shard.primary_rebalance.borrow_mut();
    let pending = state.pending.values_mut().next().unwrap();
    pending.plan.view = led_view;
    pending.probe.partition_view = led_view;
    report_partition_view(shard, &pending.plan, led_view);
    reply.partition_view = led_view;
    reply
}

#[compio::test]
async fn given_a_full_inbox_when_the_coordinator_grants_its_own_partition_should_forget_the_move() {
    for hop in ["metadata owner", "partition owner"] {
        let (shard, inbox) = owner();
        let reply = arm_source_at_the_coordinator(&shard);
        let fill_inbox = || {
            shard.senders[0]
                .try_send(ShardFrame::lifecycle(LifecycleFrame::PrimaryRebalance(
                    Box::new(LocalRebalance::Wire(reply)),
                )))
                .unwrap();
        };
        match hop {
            "metadata owner" => {
                fill_inbox();
                shard.on_primary_rebalance(reply, Vec::new()).await;
            }
            "partition owner" => {
                shard.on_primary_rebalance(reply, Vec::new()).await;
                let ShardFrame::Lifecycle(LifecycleFrame::PrimaryRebalance(grant)) =
                    inbox.try_recv().unwrap()
                else {
                    panic!("the grant must enter the metadata owner's inbox");
                };
                fill_inbox();
                shard.on_local_rebalance(*grant).await;
            }
            _ => unreachable!(),
        }

        let state = shard.primary_rebalance.borrow();
        assert!(state.pending.is_empty(), "{hop}");
        assert!(!state.grants.contains(CededView::from(&reply)), "{hop}");
    }
}

#[compio::test]
async fn given_target_rejection_when_reply_is_correlated_should_drop_the_move_and_ignore_late_success()
 {
    let (shard, inbox) = owner();
    let mut reply = arm(&shard, MovePhase::Probe);
    reply.ready = 0;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(shard.primary_rebalance.borrow().pending.is_empty());
    reply.ready = 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(inbox.try_recv().is_err());
    assert!(shard.bus.sent.borrow().is_empty());
}

#[compio::test]
async fn given_a_sent_grant_when_the_new_view_is_unseen_should_hold_the_move_until_it_shows_or_times_out()
 {
    for shows in [true, false] {
        let (shard, _inbox) = owner();
        arm(&shard, MovePhase::Transfer);
        let metadata = shard.plane.metadata();
        let namespace = IggyNamespace::new(1, 1, 0);
        let streams = metadata.mux_stm.streams();
        streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
        let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
        let observe = |view| {
            metadata.observe_partition_views(&[PartitionPlacementView {
                namespace,
                created_revision,
                configuration_epoch: 0,
                view,
            }]);
        };
        observe(PARTITION_VIEW);
        let sent_at = shard.bus.monotonic_now();
        {
            let mut state = shard.primary_rebalance.borrow_mut();
            let pending = state.pending.values_mut().next().unwrap();
            pending.plan.created_revision = created_revision;
            pending.since = sent_at;
        }
        let pending = || !shard.primary_rebalance.borrow().pending.is_empty();

        tick_with_ready_peers(&shard, sent_at + GRANT_TIMEOUT * 2).await;
        assert!(
            pending(),
            "an expired grant may have started a view change that is not visible yet"
        );
        if shows {
            observe(PARTITION_VIEW + 1);
            tick_with_ready_peers(&shard, sent_at + GRANT_TIMEOUT * 2).await;
        } else {
            tick_with_ready_peers(&shard, sent_at + TRANSFER_TIMEOUT).await;
            assert!(pending(), "the move lasts the whole transfer timeout");
            tick_with_ready_peers(&shard, sent_at + TRANSFER_TIMEOUT + Duration::from_nanos(1))
                .await;
        }
        assert!(!pending(), "shows={shows}");
    }
}

/// A transfer from the view of `SOURCE` to node 0 asks for the view after the
/// next one. An election can end the granted view first, and the view it
/// brings says nothing about node 0.
#[compio::test]
async fn given_a_sent_grant_when_an_election_ends_its_view_first_should_not_back_off_the_target() {
    const ELECTED_VIEW: u32 = PARTITION_VIEW + 1;
    let (shard, _inbox) = owner();
    arm(&shard, MovePhase::Transfer);
    let granted_at = shard.bus.monotonic_now();
    let plan = {
        let mut state = shard.primary_rebalance.borrow_mut();
        let pending = state.pending.values_mut().next().unwrap();
        pending.plan.target = 0;
        pending.since = granted_at;
        pending.plan
    };
    assert_ne!(
        shard.partition_primary_node(plan.namespace.inner(), ELECTED_VIEW),
        Some(plan.target)
    );

    report_partition_view(&shard, &plan, ELECTED_VIEW);
    tick_with_ready_peers(&shard, granted_at + PROBE_INTERVAL).await;

    let state = shard.primary_rebalance.borrow();
    assert_eq!(
        state.backoffs[usize::from(plan.target)].until,
        None,
        "the election says nothing about the target"
    );
    assert!(state.pending.is_empty(), "the granted view ended");
    assert!(state.moves.is_empty(), "no transfer to watch");
}

#[test]
fn given_failed_moves_to_a_target_when_backing_off_should_double_each_wait_once_up_to_the_cap() {
    let mut now = Instant::now();
    let mut backoff = TargetBackoff::default();
    for wait in [
        MOVE_HOLD_INTERVAL,
        MOVE_HOLD_INTERVAL * 2,
        MOVE_HOLD_INTERVAL * 4,
        TARGET_BACKOFF_MAX,
        TARGET_BACKOFF_MAX,
    ] {
        backoff.record_failure(now);
        // Another watched move fails inside the same wait.
        backoff.record_failure(now + wait / 2);
        assert_eq!(backoff.wait, wait);
        assert!(backoff.blocks(now + wait / 2));
        now += wait;
        assert!(!backoff.blocks(now));
    }
}

/// The partition's own members decide who leads a view, not the metadata
/// group's: members [0, 2] of three nodes lead view 7 on node 2, while view 7
/// modulo three names node 1. A move that held must still reset the target.
#[compio::test]
async fn given_a_move_inside_a_subset_group_when_the_target_holds_should_reset_its_backoff() {
    const TARGET_VIEW: u32 = 7;
    let (shard, _inbox) = owner();
    let metadata = shard.plane.metadata();
    let namespace = IggyNamespace::new(1, 1, 0);
    let streams = metadata.mux_stm.streams();
    streams.seed_namespace_on(
        namespace,
        namespace.inner(),
        PARTITION_VIEW,
        iggy_common::Durability::Persisted,
        &[0, TARGET],
    );
    assert_ne!(
        metadata
            .consensus
            .as_ref()
            .unwrap()
            .primary_index(TARGET_VIEW),
        TARGET
    );
    arm(&shard, MovePhase::Transfer);
    let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
    let observe = |view| {
        metadata.observe_partition_views(&[PartitionPlacementView {
            namespace,
            created_revision,
            configuration_epoch: 0,
            view,
        }]);
    };
    observe(PARTITION_VIEW);
    let moved_at = shard.bus.monotonic_now();
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        let pending = state.pending.values_mut().next().unwrap();
        pending.plan.created_revision = created_revision;
        pending.since = moved_at;
        state.backoffs[usize::from(TARGET)] = TargetBackoff {
            until: Some(moved_at),
            wait: MOVE_HOLD_INTERVAL,
            ..TargetBackoff::default()
        };
    }

    observe(TARGET_VIEW);
    tick_with_ready_peers(&shard, moved_at).await;
    tick_with_ready_peers(&shard, moved_at + MOVE_WATCH_INTERVAL).await;

    assert_eq!(
        shard.primary_rebalance.borrow().backoffs[usize::from(TARGET)].wait,
        Duration::ZERO
    );
}

#[compio::test]
async fn given_a_backed_off_target_when_its_probe_move_is_lost_or_held_should_double_or_reset_the_wait()
 {
    let target_view = PARTITION_VIEW + 1;
    for held in [false, true] {
        let (shard, _inbox) = owner();
        arm(&shard, MovePhase::Transfer);
        let metadata = shard.plane.metadata();
        assert_eq!(
            metadata
                .consensus
                .as_ref()
                .unwrap()
                .primary_index(target_view),
            TARGET
        );
        let namespace = IggyNamespace::new(1, 1, 0);
        let streams = metadata.mux_stm.streams();
        streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
        let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
        let observe = |view| {
            metadata.observe_partition_views(&[PartitionPlacementView {
                namespace,
                created_revision,
                configuration_epoch: 0,
                view,
            }]);
        };
        observe(PARTITION_VIEW);
        let moved_at = shard.bus.monotonic_now();
        {
            let mut state = shard.primary_rebalance.borrow_mut();
            let pending = state.pending.values_mut().next().unwrap();
            pending.plan.created_revision = created_revision;
            pending.since = moved_at;
            // The wait after one failed move ran out, so this move probes the target.
            state.backoffs[usize::from(TARGET)] = TargetBackoff {
                until: Some(moved_at),
                wait: MOVE_HOLD_INTERVAL,
                ..TargetBackoff::default()
            };
        }

        observe(target_view);
        tick_with_ready_peers(&shard, moved_at).await;
        if held {
            tick_with_ready_peers(&shard, moved_at + MOVE_HOLD_INTERVAL).await;
            assert_eq!(
                shard.primary_rebalance.borrow().backoffs[usize::from(TARGET)].wait,
                MOVE_HOLD_INTERVAL,
                "a hold interval is too short to trust the target again"
            );
            tick_with_ready_peers(&shard, moved_at + MOVE_WATCH_INTERVAL).await;
        } else {
            observe(target_view + 1);
            tick_with_ready_peers(&shard, moved_at + PROBE_INTERVAL).await;
        }

        let wait = shard.primary_rebalance.borrow().backoffs[usize::from(TARGET)].wait;
        let expected = if held {
            Duration::ZERO
        } else {
            MOVE_HOLD_INTERVAL * 2
        };
        assert_eq!(wait, expected, "held={held}");
    }
}

/// A target that keeps the moved primary but stops answering probes as ready,
/// such as one that turned overloaded, failed the move as much as one that
/// lost it.
#[compio::test]
async fn given_a_moved_primary_when_its_target_stops_answering_as_ready_should_back_off() {
    let target_view = PARTITION_VIEW + 1;
    let (shard, _inbox) = owner();
    arm(&shard, MovePhase::Transfer);
    let metadata = shard.plane.metadata();
    let namespace = IggyNamespace::new(1, 1, 0);
    let streams = metadata.mux_stm.streams();
    streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
    let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
    let observe = |view| {
        metadata.observe_partition_views(&[PartitionPlacementView {
            namespace,
            created_revision,
            configuration_epoch: 0,
            view,
        }]);
    };
    observe(PARTITION_VIEW);
    let moved_at = shard.bus.monotonic_now();
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        let pending = state.pending.values_mut().next().unwrap();
        pending.plan.created_revision = created_revision;
        pending.since = moved_at;
    }
    observe(target_view);
    tick_with_ready_peers(&shard, moved_at).await;
    assert_eq!(shard.primary_rebalance.borrow().moves.len(), 1);

    let unready_at = moved_at + MOVE_HOLD_INTERVAL;
    for peer in &mut shard.primary_rebalance.borrow_mut().peers {
        peer.ready_at = Some(unready_at);
    }
    shard.primary_rebalance.borrow_mut().peers[usize::from(TARGET)].ready_at = None;
    shard.bus.now.set(Some(unready_at));
    shard.tick_primary_rebalance().await;

    let state = shard.primary_rebalance.borrow();
    assert!(state.moves.is_empty());
    assert_eq!(state.backoffs[usize::from(TARGET)].wait, MOVE_HOLD_INTERVAL);
}

/// A move granted before the latest loss of its target says nothing about the
/// target since, however long it held.
#[compio::test]
async fn given_a_held_move_when_its_target_lost_a_primary_after_the_grant_should_keep_the_backoff()
{
    let target_view = PARTITION_VIEW + 1;
    for lost_after_grant in [false, true] {
        let (shard, _inbox) = owner();
        arm(&shard, MovePhase::Transfer);
        let metadata = shard.plane.metadata();
        let namespace = IggyNamespace::new(1, 1, 0);
        let streams = metadata.mux_stm.streams();
        streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
        let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
        let observe = |view| {
            metadata.observe_partition_views(&[PartitionPlacementView {
                namespace,
                created_revision,
                configuration_epoch: 0,
                view,
            }]);
        };
        observe(PARTITION_VIEW);
        let granted_at = shard.bus.monotonic_now();
        let lost_at = if lost_after_grant {
            granted_at + PROBE_INTERVAL
        } else {
            granted_at.checked_sub(PROBE_INTERVAL).unwrap()
        };
        {
            let mut state = shard.primary_rebalance.borrow_mut();
            let pending = state.pending.values_mut().next().unwrap();
            pending.plan.created_revision = created_revision;
            pending.since = granted_at;
            state.backoffs[usize::from(TARGET)].record_loss(lost_at);
        }
        observe(target_view);
        let watched_at = granted_at + PROBE_INTERVAL * 2;
        tick_with_ready_peers(&shard, watched_at).await;
        assert_eq!(shard.primary_rebalance.borrow().moves.len(), 1);

        tick_with_ready_peers(&shard, watched_at + MOVE_WATCH_INTERVAL).await;

        let state = shard.primary_rebalance.borrow();
        assert!(state.moves.is_empty(), "the watch ended");
        let expected = if lost_after_grant {
            MOVE_HOLD_INTERVAL
        } else {
            Duration::ZERO
        };
        assert_eq!(
            state.backoffs[usize::from(TARGET)].wait,
            expected,
            "lost_after_grant={lost_after_grant}"
        );
    }
}

/// A move planned before its target failed a move or lost a primary waits
/// for the target probe. A ready answer must not grant it.
#[compio::test]
async fn given_a_target_backed_off_after_its_probe_when_it_answers_ready_should_not_grant() {
    let (shard, inbox) = owner();
    let reply = arm(&shard, MovePhase::Probe);
    let now = shard.bus.monotonic_now();
    shard.primary_rebalance.borrow_mut().backoffs[usize::from(TARGET)].record_loss(now);

    shard.on_primary_rebalance(reply, Vec::new()).await;

    assert!(inbox.try_recv().is_err());
    assert!(shard.bus.sent.borrow().is_empty(), "no grant left");
    let state = shard.primary_rebalance.borrow();
    assert!(state.pending.is_empty());
    assert!(!state.grants.contains(CededView::from(&reply)));
}

/// What the coordinator learns about a target between two ticks, before the
/// tick that drops its moves, must hold back a grant too.
#[compio::test]
async fn given_a_target_that_turned_unfit_since_the_last_tick_when_its_probe_answers_ready_should_not_grant()
 {
    for case in [
        "fit",
        "not ready",
        "answer too old",
        "lost a primary",
        "draining",
    ] {
        let (shard, _inbox) = owner();
        let reply = arm(&shard, MovePhase::Probe);
        let now = shard.bus.monotonic_now();
        {
            let mut state = shard.primary_rebalance.borrow_mut();
            match case {
                "fit" | "draining" => {}
                "not ready" => {
                    let peer = &mut state.peers[usize::from(TARGET)];
                    peer.nonce = Some(NONCE);
                    peer.sent_at = Some(now);
                }
                "answer too old" => {
                    state.peers[usize::from(TARGET)].ready_at =
                        now.checked_sub(PROBE_TIMEOUT + PROBE_INTERVAL);
                }
                "lost a primary" => state.lost_primaries.push(LostPrimary {
                    node: TARGET,
                    observed_at: now,
                    probed_at: None,
                }),
                _ => unreachable!(),
            }
        }
        if case == "draining" {
            shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .seed_maintenance(TARGET, 0b111, 100);
        }
        if case == "not ready" {
            let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
            let mut unready = probe_header(consensus, NONCE);
            unready.kind = PrimaryRebalanceKind::MetadataReply;
            unready.replica = TARGET;
            shard.on_primary_rebalance(unready, Vec::new()).await;
        }

        shard.on_primary_rebalance(reply, Vec::new()).await;

        let granted = case == "fit";
        assert_eq!(
            shard.bus.sent.borrow().len(),
            usize::from(granted),
            "{case}"
        );
        let state = shard.primary_rebalance.borrow();
        assert_eq!(state.pending.is_empty(), !granted, "{case}");
        assert_eq!(
            state.grants.contains(CededView::from(&reply)),
            granted,
            "{case}"
        );
    }
}

/// An election can end the planned view between two ticks. A grant for it
/// moves nothing, so the target must not answer for what the election chose.
#[compio::test]
async fn given_a_planned_view_that_an_election_ended_when_the_target_answers_ready_should_not_grant()
 {
    let (shard, _inbox) = owner();
    let reply = arm(&shard, MovePhase::Probe);
    let plan = {
        let state = shard.primary_rebalance.borrow();
        state.pending.values().next().unwrap().plan
    };
    report_partition_view(&shard, &plan, PARTITION_VIEW + 1);

    shard.on_primary_rebalance(reply, Vec::new()).await;

    assert_eq!(shard.bus.sent.borrow().len(), 0);
    let state = shard.primary_rebalance.borrow();
    assert!(state.pending.is_empty());
    assert!(!state.grants.contains(CededView::from(&reply)));
}

/// The coordinator judges its own node by what its shards note, which the
/// next tick reads.
#[compio::test]
async fn given_the_coordinator_as_target_when_it_turned_unfit_since_the_last_tick_should_not_grant()
{
    for case in ["fit", "overloaded", "lost a primary", "draining"] {
        let (shard, _inbox) = owner();
        let mut reply = arm(&shard, MovePhase::Probe);
        let namespace = IggyNamespace::from_raw(reply.namespace);
        reply.replica = 0;
        shard
            .primary_rebalance
            .borrow_mut()
            .pending
            .values_mut()
            .next()
            .unwrap()
            .plan
            .target = 0;
        match case {
            "fit" => {}
            "overloaded" => set_overloaded(&shard, true),
            "lost a primary" => shard.note_primary_lost(namespace, PARTITION_VIEW),
            "draining" => shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .seed_maintenance(0, 0b111, 100),
            _ => unreachable!(),
        }

        shard.on_primary_rebalance(reply, Vec::new()).await;

        let granted = case == "fit";
        assert_eq!(
            shard.bus.sent.borrow().len(),
            usize::from(granted),
            "{case}"
        );
        assert_eq!(
            shard.primary_rebalance.borrow().pending.is_empty(),
            !granted,
            "{case}"
        );
    }
}

/// A failed move backs off from its target, so the moves to it that wait for
/// a capture or a target probe end with it.
#[compio::test]
async fn given_a_failed_move_when_other_moves_to_its_target_wait_should_drop_those_not_granted() {
    let target_view = PARTITION_VIEW + 1;
    let (shard, _inbox) = owner();
    arm(&shard, MovePhase::Transfer);
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    let moved = IggyNamespace::new(1, 1, 0);
    let waiting = [IggyNamespace::new(1, 1, 1), IggyNamespace::new(1, 1, 2)];
    streams.seed_namespace(waiting[1], waiting[1].inner(), PARTITION_VIEW);
    let views: Vec<_> = [moved, waiting[0], waiting[1]]
        .iter()
        .map(|namespace| PartitionPlacementView {
            namespace: *namespace,
            created_revision: streams.created_revision_for_namespace(*namespace).unwrap(),
            configuration_epoch: 0,
            view: PARTITION_VIEW,
        })
        .collect();
    metadata.observe_partition_views(&views);
    let moved_at = shard.bus.monotonic_now();
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        let first = state.pending.values_mut().next().unwrap();
        first.plan.created_revision = views[0].created_revision;
        first.since = moved_at;
        let template = (first.plan, first.probe);
        for (view, phase) in views[1..]
            .iter()
            .zip([MovePhase::Probe, MovePhase::Transfer])
        {
            state.pending.insert(
                view.namespace,
                PendingMove {
                    confirmed: 0,
                    plan: PartitionPrimaryTransfer {
                        namespace: view.namespace,
                        created_revision: view.created_revision,
                        ..template.0
                    },
                    probe: template.1,
                    phase,
                    since: moved_at,
                    source_unready: false,
                },
            );
        }
    }
    metadata.observe_partition_views(&[PartitionPlacementView {
        view: target_view,
        ..views[0]
    }]);
    tick_with_ready_peers(&shard, moved_at).await;
    assert_eq!(shard.primary_rebalance.borrow().moves.len(), 1);

    metadata.observe_partition_views(&[PartitionPlacementView {
        view: target_view + 1,
        ..views[0]
    }]);
    tick_with_ready_peers(&shard, moved_at + PROBE_INTERVAL).await;

    let state = shard.primary_rebalance.borrow();
    assert!(state.backoffs[usize::from(TARGET)].blocks(moved_at + PROBE_INTERVAL));
    assert_eq!(
        state.pending.keys().copied().collect::<Vec<_>>(),
        vec![waiting[1]],
        "only the granted move stays"
    );
}

#[test]
fn given_moves_to_several_failed_targets_when_they_are_canceled_should_keep_the_granted_and_the_others()
 {
    let (shard, _inbox) = owner();
    arm(&shard, MovePhase::Capture);
    let mut state = shard.primary_rebalance.borrow_mut();
    let (_, template) = state.pending.pop_first().unwrap();
    for partition in 0..2 * REPLICAS {
        let namespace = IggyNamespace::new(1, 1, usize::from(partition));
        let phase = if partition < REPLICAS {
            MovePhase::Probe
        } else {
            MovePhase::Transfer
        };
        state.pending.insert(
            namespace,
            PendingMove {
                confirmed: 0,
                plan: PartitionPrimaryTransfer {
                    namespace,
                    target: partition % REPLICAS,
                    ..template.plan
                },
                probe: template.probe,
                phase,
                since: template.since,
                source_unready: false,
            },
        );
    }

    state.cancel_moves_to(&BTreeSet::from([0, 1]));

    let kept: Vec<_> = state
        .pending
        .values()
        .map(|pending| (pending.plan.target, pending.phase))
        .collect();
    assert_eq!(
        kept,
        [
            (2, MovePhase::Probe),
            (0, MovePhase::Transfer),
            (1, MovePhase::Transfer),
            (2, MovePhase::Transfer),
        ]
    );
}

/// A move the coordinator makes again is its own decision, not a failure of
/// the target of the earlier move.
#[compio::test]
async fn given_a_watched_move_when_the_coordinator_moves_the_partition_again_should_end_the_watch_without_a_verdict()
 {
    let target_view = PARTITION_VIEW + 1;
    let (shard, _inbox) = owner();
    arm(&shard, MovePhase::Transfer);
    let metadata = shard.plane.metadata();
    let namespace = IggyNamespace::new(1, 1, 0);
    let streams = metadata.mux_stm.streams();
    streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
    let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
    metadata.observe_partition_views(&[PartitionPlacementView {
        namespace,
        created_revision,
        configuration_epoch: 0,
        view: PARTITION_VIEW,
    }]);
    let moved_at = shard.bus.monotonic_now();
    let pending_move = {
        let mut state = shard.primary_rebalance.borrow_mut();
        let pending = state.pending.values_mut().next().unwrap();
        pending.plan.created_revision = created_revision;
        pending.since = moved_at;
        pending.plan
    };
    metadata.observe_partition_views(&[PartitionPlacementView {
        namespace,
        created_revision,
        configuration_epoch: 0,
        view: target_view,
    }]);
    tick_with_ready_peers(&shard, moved_at).await;
    assert_eq!(shard.primary_rebalance.borrow().moves.len(), 1);

    let later = moved_at + PROBE_INTERVAL;
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        let _ = state.pending.insert(
            namespace,
            PendingMove {
                confirmed: 0,
                plan: PartitionPrimaryTransfer {
                    view: target_view,
                    target: SOURCE,
                    ..pending_move
                },
                probe: probe_header(metadata.consensus.as_ref().unwrap(), NONCE + 1),
                phase: MovePhase::Transfer,
                since: later,
                source_unready: false,
            },
        );
    }
    // The first view after `target_view` that `SOURCE` leads.
    metadata.observe_partition_views(&[PartitionPlacementView {
        namespace,
        created_revision,
        configuration_epoch: 0,
        view: target_view + 2,
    }]);
    tick_with_ready_peers(&shard, later).await;

    let state = shard.primary_rebalance.borrow();
    assert_eq!(state.backoffs[usize::from(TARGET)].wait, Duration::ZERO);
    assert!(
        state
            .moves
            .values()
            .all(|moved| moved.plan.target != TARGET),
        "the watch of the earlier move ended"
    );
}

/// A planned move proves nothing about the target of the earlier one until it
/// changes the view. One that ends without that leaves the watch in place.
#[compio::test]
async fn given_a_watched_move_when_a_later_move_of_the_partition_fails_should_still_judge_its_target()
 {
    let target_view = PARTITION_VIEW + 1;
    for phase in [MovePhase::Capture, MovePhase::Probe, MovePhase::Transfer] {
        let (shard, _inbox) = owner();
        arm(&shard, MovePhase::Transfer);
        let metadata = shard.plane.metadata();
        let namespace = IggyNamespace::new(1, 1, 0);
        let streams = metadata.mux_stm.streams();
        streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
        let created_revision = streams.created_revision_for_namespace(namespace).unwrap();
        let observe = |view| {
            metadata.observe_partition_views(&[PartitionPlacementView {
                namespace,
                created_revision,
                configuration_epoch: 0,
                view,
            }]);
        };
        observe(PARTITION_VIEW);
        let moved_at = shard.bus.monotonic_now();
        let first = {
            let mut state = shard.primary_rebalance.borrow_mut();
            let pending = state.pending.values_mut().next().unwrap();
            pending.plan.created_revision = created_revision;
            pending.since = moved_at;
            pending.plan
        };
        observe(target_view);
        tick_with_ready_peers(&shard, moved_at).await;
        let planned_at = moved_at + PROBE_INTERVAL;
        let _: Option<PendingMove> = shard.primary_rebalance.borrow_mut().pending.insert(
            namespace,
            PendingMove {
                confirmed: 0,
                plan: PartitionPrimaryTransfer {
                    view: target_view,
                    target: SOURCE,
                    ..first
                },
                probe: probe_header(metadata.consensus.as_ref().unwrap(), NONCE + 1),
                phase,
                since: planned_at,
                source_unready: false,
            },
        );
        tick_with_ready_peers(&shard, planned_at).await;

        let timeout = if phase == MovePhase::Transfer {
            TRANSFER_TIMEOUT
        } else {
            PROBE_TIMEOUT
        };
        let timed_out_at = planned_at + timeout + PROBE_INTERVAL;
        shard.primary_rebalance.borrow_mut().next_move = timed_out_at + MOVE_WATCH_INTERVAL;
        tick_with_ready_peers(&shard, timed_out_at).await;
        {
            let state = shard.primary_rebalance.borrow();
            assert!(state.pending.is_empty());
            assert_eq!(
                state.moves.get(&namespace).map(|moved| moved.plan.target),
                Some(TARGET)
            );
        }
        observe(target_view + 1);
        tick_with_ready_peers(&shard, timed_out_at + PROBE_INTERVAL).await;

        let state = shard.primary_rebalance.borrow();
        assert!(state.moves.is_empty());
        assert_eq!(
            state.backoffs[usize::from(TARGET)].wait,
            MOVE_HOLD_INTERVAL,
            "the target lost the primary of the earlier move"
        );
    }
}

#[compio::test]
async fn given_an_unsent_grant_when_the_coordinator_ticks_should_plan_again_before_the_transfer_timeout()
 {
    let (shard, _inbox) = owner();
    let reply = arm(&shard, MovePhase::Probe);
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    // Both partitions of the seeded topic start on the source, so a move
    // stays planned after the refused one.
    let last = IggyNamespace::new(1, 1, 1);
    streams.seed_namespace(last, last.inner(), PARTITION_VIEW);
    let views: Vec<_> = (0..=last.partition_id())
        .map(|partition| {
            let namespace = IggyNamespace::new(1, 1, partition);
            PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch: 0,
                view: PARTITION_VIEW,
            }
        })
        .collect();
    metadata.observe_partition_views(&views);
    shard
        .primary_rebalance
        .borrow_mut()
        .pending
        .values_mut()
        .next()
        .unwrap()
        .plan
        .created_revision = views[0].created_revision;

    shard.bus.disconnected.set(true);
    shard.on_primary_rebalance(reply, Vec::new()).await;
    shard.bus.disconnected.set(false);
    assert!(shard.bus.sent.borrow().is_empty());

    let replan_after = STABLE_INTERVAL * 2;
    assert!(replan_after < TRANSFER_TIMEOUT);
    tick_with_ready_peers(&shard, shard.bus.monotonic_now() + replan_after).await;
    assert!(
        shard
            .bus
            .sent
            .borrow()
            .iter()
            .any(|(replica, probe)| *replica == SOURCE
                && probe.kind == PrimaryRebalanceKind::SourceProbe),
        "the coordinator must plan again before the transfer timeout"
    );
}

/// A grant that never left holds no view change, so a loss of the view it
/// named must count as unplanned at once.
#[compio::test]
async fn given_a_grant_that_cannot_leave_should_forget_it_and_its_move() {
    for case in ["refused", "no source"] {
        let (shard, inbox) = owner();
        let mut reply = arm(&shard, MovePhase::Probe);
        match case {
            "refused" => shard.bus.disconnected.set(true),
            "no source" => {
                let unknown = IggyNamespace::new(9, 9, 0);
                let mut state = shard.primary_rebalance.borrow_mut();
                let mut pending = state.pending.pop_first().unwrap().1;
                pending.plan.namespace = unknown;
                pending.probe.namespace = unknown.inner();
                state.pending.insert(unknown, pending);
                reply.namespace = unknown.inner();
            }
            _ => unreachable!(),
        }

        shard.on_primary_rebalance(reply, Vec::new()).await;

        assert!(inbox.try_recv().is_err(), "{case}");
        assert!(shard.bus.sent.borrow().is_empty(), "{case}");
        let state = shard.primary_rebalance.borrow();
        assert!(state.pending.is_empty(), "{case}");
        assert!(!state.grants.contains(CededView::from(&reply)), "{case}");
    }
}

/// A move elects its target in the next view that the target leads. A replica
/// that voted in a later view than that acknowledges nothing there, so it
/// answers a target probe as not ready. A vote up to that view does not fence
/// it there, so it may still lead.
#[compio::test]
async fn given_a_fenced_replica_when_a_target_probe_arrives_should_answer_by_the_view_it_would_lead()
 {
    const BACKUP_VIEW: u32 = 1;
    /// The view after `BACKUP_VIEW` that node 0 of three leads.
    const LED_VIEW: u32 = 3;
    for (vote_view, ready, case) in [
        (None, 1, "no vote"),
        (
            Some(LED_VIEW - 1),
            1,
            "a vote before the view it would lead",
        ),
        (Some(LED_VIEW + 1), 0, "a vote after the view it would lead"),
    ] {
        let (shard, _inbox) = owner();
        // A node whose credit is out takes no primary.
        credit_admission(&shard);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_partition(&shard, namespace, BACKUP_VIEW);
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        assert_eq!(partition.consensus().primary_node(LED_VIEW), 0);
        if let Some(vote_view) = vote_view {
            fence_by_an_empty_vote(partition.consensus(), vote_view);
        }
        let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
        let mut probe = probe_header(consensus, NONCE);
        probe.kind = PrimaryRebalanceKind::PartitionProbe;
        probe.replica = SOURCE;
        probe.namespace = namespace.inner();
        probe.created_revision = partition.created_revision();
        probe.partition_view = BACKUP_VIEW;

        shard.on_local_rebalance(LocalRebalance::Probe(probe)).await;

        assert_eq!(
            shard.bus.sent.borrow().last().unwrap().1.ready,
            ready,
            "{case}"
        );
    }
}

/// A witness of a move votes in the view change that elects the target, in
/// the next view that the target leads. It answers by that view, which the
/// probe names through its target, and not by the view it would lead itself:
/// a vote between the two fences only the earlier one.
#[compio::test]
async fn given_a_fenced_witness_when_a_move_probe_names_its_target_should_answer_by_the_view_of_the_target()
 {
    const THIS_NODE: u8 = 0;
    const VOTERS: u8 = 4;
    for (partition_view, target, views, vote_view, ready, case) in [
        (1, TARGET, (2, 4), None, 1, "no vote"),
        (
            1,
            TARGET,
            (2, 4),
            Some(3),
            0,
            "a vote after the view of the target",
        ),
        (
            2,
            SOURCE,
            (5, 4),
            Some(5),
            1,
            "a vote after the view this node leads",
        ),
    ] {
        let (shard, _inbox) =
            owner_at::<PingPongSuperblock>(None, THIS_NODE, VOTERS, METADATA_VIEW);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_partition(&shard, namespace, partition_view);
        let partition = shard.plane.partitions().get_by_ns(&namespace).unwrap();
        let led_view = |node| partition.consensus().primary_transfer_view(node);
        assert_eq!(
            (led_view(target), led_view(THIS_NODE)),
            (Some(views.0), Some(views.1)),
            "{case}: the views that the target and this node lead"
        );
        if let Some(vote_view) = vote_view {
            fence_by_an_empty_vote(partition.consensus(), vote_view);
        }
        let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
        let mut probe = probe_header(consensus, naming_target(NONCE, target));
        probe.kind = PrimaryRebalanceKind::PartitionProbe;
        probe.replica = SOURCE;
        probe.namespace = namespace.inner();
        probe.created_revision = partition.created_revision();
        probe.partition_view = partition_view;

        shard.on_local_rebalance(LocalRebalance::Probe(probe)).await;

        assert_eq!(
            shard.bus.sent.borrow().last().unwrap().1.ready,
            ready,
            "{case}"
        );
    }
}

/// Fence `consensus` as a replica whose recovered log is untrusted gets
/// fenced: while it recovers it casts the empty vote of `vote_view`, and it is
/// back in normal status in its own view.
fn fence_by_an_empty_vote<B: MessageBus>(consensus: &VsrConsensus<B>, vote_view: u32) {
    let view = consensus.view();
    let log_complete = consensus.recovered_log_complete();
    let election_allowed = consensus.recovery_election_allowed();
    consensus.set_recovered_log_complete(false);
    consensus.set_recovery_election_allowed(false);
    consensus.begin_view_probe();
    let MessageBag::StartViewChange(vote) = vote_of_node_1(
        consensus.group(),
        consensus.partition_incarnation(),
        vote_view,
    ) else {
        unreachable!("vote_of_node_1 builds a StartViewChange");
    };
    let actions = consensus.handle_start_view_change(PlaneKind::Partitions, vote.header());
    assert!(matches!(
        actions.as_slice(),
        [consensus::VsrAction::SendDoViewChange { .. }]
    ));
    consensus.set_recovered_log_complete(log_complete);
    consensus.set_recovery_election_allowed(election_allowed);
    consensus.init();
    assert_eq!(consensus.view(), view);
    assert!(consensus.acks_fenced());
}
