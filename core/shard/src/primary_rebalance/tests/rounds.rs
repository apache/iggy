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

/// A coordinator that planned no move yet, with `partitions` observed
/// partitions that `SOURCE` leads.
pub(super) fn coordinator_with_primaries_on_source(
    partitions: usize,
) -> (TestShard, Receiver<ShardFrame>) {
    let (shard, inbox) = owner();
    observe_primaries_on_source(&shard, partitions, PARTITION_VIEW);
    (shard, inbox)
}

/// Arm `shard` as a coordinator that planned no move yet, and let it observe
/// `partitions` partitions in `view`, which `SOURCE` leads.
fn observe_primaries_on_source(shard: &TestShard, partitions: usize, view: u32) {
    arm(shard, MovePhase::Capture);
    shard.primary_rebalance.borrow_mut().pending.clear();
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    let last = IggyNamespace::new(1, 1, partitions - 1);
    streams.seed_namespace(last, last.inner(), view);
    let views: Vec<_> = (0..partitions)
        .map(|partition| {
            let namespace = IggyNamespace::new(1, 1, partition);
            PartitionPlacementView {
                namespace,
                created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                configuration_epoch: 0,
                view,
            }
        })
        .collect();
    metadata.observe_partition_views(&views);
}

/// Learners at `nodes` next to the voters of [`owner`].
fn spares(nodes: &[u8]) -> LearnerSet {
    let learners: Vec<Learner> = nodes
        .iter()
        .map(|&node| Learner {
            node,
            incarnation: StorageIncarnation::from(u128::from(node) + 1),
        })
        .collect();
    LearnerSet::new(
        &GroupConfiguration::derived(ReplicaSet::all(REPLICAS)).members(),
        &learners,
    )
    .unwrap()
}

/// How many planned moves go to `target`.
fn planned_to(shard: &TestShard, target: u8) -> usize {
    let state = shard.primary_rebalance.borrow();
    state
        .pending
        .values()
        .filter(|pending| pending.plan.target == target)
        .count()
}

/// Grant every planned move, and return the plans.
fn grant_planned_moves(shard: &TestShard) -> Vec<PartitionPrimaryTransfer> {
    let mut state = shard.primary_rebalance.borrow_mut();
    for pending in state.pending.values_mut() {
        pending.phase = MovePhase::Transfer;
    }
    state.pending.values().map(|pending| pending.plan).collect()
}

/// Report each partition of `plans` in the first view that its target leads.
fn report_moves_done(shard: &TestShard, plans: &[PartitionPrimaryTransfer]) {
    let nodes = u32::from(REPLICAS);
    let views: Vec<_> = plans
        .iter()
        .map(|plan| PartitionPlacementView {
            namespace: plan.namespace,
            created_revision: plan.created_revision,
            configuration_epoch: 0,
            view: plan.view + (u32::from(plan.target) + nodes - plan.view % nodes) % nodes,
        })
        .collect();
    shard.plane.metadata().observe_partition_views(&views);
}

fn source_probes_sent(shard: &TestShard) -> usize {
    let sent = shard.bus.sent.borrow();
    sent.iter()
        .filter(|(replica, probe)| {
            *replica == SOURCE && probe.kind == PrimaryRebalanceKind::SourceProbe
        })
        .count()
}

#[test]
fn given_another_shard_with_votes_pending_when_the_heartbeat_wait_ends_should_bound_the_extra_wait()
{
    let (mut shard, _inbox) = coordinator_with_primaries_on_source(12);
    let (other, _main, _reply) = crate::shard_channel(1, 1, 1);
    shard.senders.push(other.clone());
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let now = shard.bus.monotonic_now();
    let mut state = shard.primary_rebalance.borrow_mut();
    state.eligible[usize::from(TARGET)] = false;
    state.stable_since = now;
    let wait = consensus
        .heartbeat_schedule()
        .backup_wait_ticks(HeartbeatState::Idle);
    other.placement().record_partition_tick(wait, false);
    state.stable_ticks = shard.partition_ticks().collect();
    for _ in 0..wait {
        shard.plane.partitions().tick_clock().advance();
    }
    let mut captures = Vec::new();
    other
        .placement()
        .record_partition_tick(wait + wait - 1, false);
    assert!(shard.failover_pending(&state, consensus, now + STABLE_INTERVAL));
    assert!(!shard.failover_pending(&state, consensus, now + FAILOVER_WAIT_MAX));
    other.placement().record_partition_tick(wait + wait, true);
    shard.plan_primary_moves(&mut state, consensus, now + STABLE_INTERVAL, &mut captures);
    assert_eq!(captures.len(), 0);
    assert!(!shard.failover_pending(&state, consensus, now + FAILOVER_WAIT_MAX));

    other
        .placement()
        .record_partition_tick(wait + wait + 1, false);
    shard.plan_primary_moves(
        &mut state,
        consensus,
        now + STABLE_INTERVAL + PROBE_INTERVAL,
        &mut captures,
    );
    assert_ne!(captures.len(), 0);
}

#[compio::test]
async fn given_a_peer_declining_primaries_when_it_goes_offline_should_restart_the_failover_wait() {
    let (shard, _inbox) = coordinator_with_primaries_on_source(12);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let now = shard.bus.monotonic_now();
    let lost = now + FAILOVER_WAIT_MAX;
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        for peer in &mut state.peers {
            peer.heard = true;
            peer.live_at = Some(now);
        }
        state.peers[usize::from(SOURCE)].ready_at = Some(now);
        state.peers[usize::from(TARGET)].ready_at = None;
    }
    shard.bus.now.set(Some(now));
    shard.tick_primary_rebalance().await;
    for _ in 0..consensus.heartbeat_schedule().idle_timeout_ticks {
        shard.plane.partitions().tick_clock().advance();
    }
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        assert!(!state.eligible[usize::from(TARGET)]);
        assert!(!shard.failover_pending(&state, consensus, lost));
        let source = &mut state.peers[usize::from(SOURCE)];
        source.live_at = Some(lost);
        source.ready_at = Some(lost);
    }
    shard.bus.now.set(Some(lost));
    shard.tick_primary_rebalance().await;
    let state = shard.primary_rebalance.borrow();
    assert!(state.pending.is_empty());
    assert!(shard.failover_pending(&state, consensus, lost + STABLE_INTERVAL));
}

#[test]
fn given_a_longer_busy_timeout_when_a_peer_is_lost_should_wait_for_the_backup_deadline() {
    let (shard, _inbox) = coordinator_with_primaries_on_source(12);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut schedule = consensus.heartbeat_schedule();
    schedule.busy_timeout_ticks = schedule.idle_timeout_ticks + 1;
    consensus.set_heartbeat_schedule(schedule);
    let now = shard.bus.monotonic_now();
    let mut state = shard.primary_rebalance.borrow_mut();
    state.eligible[usize::from(TARGET)] = false;
    state.stable_since = now;
    state.stable_ticks = shard.partition_ticks().collect();
    for _ in 0..schedule.idle_timeout_ticks {
        shard.plane.partitions().tick_clock().advance();
    }
    assert!(shard.failover_pending(&state, consensus, now + STABLE_INTERVAL));
    assert!(!shard.failover_pending(&state, consensus, now + FAILOVER_WAIT_MAX));
    shard.plane.partitions().tick_clock().advance();
    assert!(!shard.failover_pending(&state, consensus, now + STABLE_INTERVAL));
}

#[test]
fn given_a_lost_peer_when_planning_voluntary_moves_should_wait_for_failover_but_bound_the_wait() {
    let (shard, _inbox) = coordinator_with_primaries_on_source(12);
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let now = shard.bus.monotonic_now();
    let mut state = shard.primary_rebalance.borrow_mut();
    state.eligible[usize::from(TARGET)] = false;
    state.stable_since = now;
    state.stable_ticks = shard.partition_ticks().collect();
    let mut captures = Vec::new();
    shard.plan_primary_moves(&mut state, consensus, now + STABLE_INTERVAL, &mut captures);
    assert_eq!(captures.len(), 0);
    shard.plan_primary_moves(
        &mut state,
        consensus,
        now + FAILOVER_WAIT_MAX,
        &mut captures,
    );
    assert_ne!(captures.len(), 0);
}

#[compio::test]
async fn given_every_primary_on_one_node_when_the_coordinator_ticks_should_plan_one_round_that_ends_in_balance()
 {
    const PARTITIONS: usize = 12;
    const MOVES: usize = PARTITIONS - PARTITIONS / REPLICAS as usize;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;

    tick_with_ready_peers(&shard, planned_at).await;

    assert_eq!(
        (
            planned_to(&shard, 0),
            planned_to(&shard, SOURCE),
            planned_to(&shard, TARGET)
        ),
        (MOVES / 2, 0, MOVES / 2),
        "moves planned to each node"
    );
    assert_eq!(source_probes_sent(&shard), MOVES);

    // The moves in flight count as done, so the next round plans nothing.
    shard.bus.sent.borrow_mut().clear();
    tick_with_ready_peers(&shard, planned_at + PROBE_INTERVAL).await;
    assert_eq!(shard.primary_rebalance.borrow().pending.len(), MOVES);
    assert_eq!(source_probes_sent(&shard), 0);
}

/// Every member of a partition joins the view change of its move, so a round
/// gives each node only as many moves as its shards start while failover
/// votes keep room.
#[compio::test]
async fn given_more_moves_than_a_member_takes_part_in_when_some_end_should_plan_up_to_the_limit_again()
 {
    const PARTITIONS: usize = 3 * REBALANCE_MOVES_INFLIGHT_MAX + 3;
    const ENDED: usize = 5;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;

    tick_with_ready_peers(&shard, planned_at).await;

    assert_eq!(
        shard.primary_rebalance.borrow().pending.len(),
        MEMBER_MOVES_PER_SHARD_MAX
    );
    assert_eq!(source_probes_sent(&shard), MEMBER_MOVES_PER_SHARD_MAX);

    // A report shows the target of each ended move as its primary.
    let ended: Vec<_> = shard
        .primary_rebalance
        .borrow()
        .pending
        .values()
        .take(ENDED)
        .map(|pending| pending.plan)
        .collect();
    let nodes = u32::from(REPLICAS);
    let views: Vec<_> = ended
        .iter()
        .map(|plan| PartitionPlacementView {
            namespace: plan.namespace,
            created_revision: plan.created_revision,
            configuration_epoch: 0,
            view: plan.view + (u32::from(plan.target) + nodes - plan.view % nodes) % nodes,
        })
        .collect();
    shard.plane.metadata().observe_partition_views(&views);
    shard.bus.sent.borrow_mut().clear();
    tick_with_ready_peers(&shard, planned_at + PROBE_INTERVAL).await;

    let state = shard.primary_rebalance.borrow();
    assert_eq!(state.pending.len(), MEMBER_MOVES_PER_SHARD_MAX);
    assert!(
        ended
            .iter()
            .all(|plan| !state.pending.contains_key(&plan.namespace)),
        "a partition that moved must not move again"
    );
    drop(state);
    assert_eq!(source_probes_sent(&shard), ENDED);
}

/// A member at its limit holds up only the partitions that it stores.
#[compio::test]
async fn given_a_member_at_its_move_limit_when_planning_should_still_move_the_partitions_without_it()
 {
    const NODES: u8 = 5;
    const CROWDED: usize = 4 * MEMBER_MOVES_PER_SHARD_MAX;
    const APART: usize = 6;
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, NODES, 0);
    let metadata = shard.plane.metadata();
    let streams = metadata.mux_stm.streams();
    // Node 1 leads the first topic, and node 3 the second one.
    for (topic, partitions, view, members) in
        [(1, CROWDED, 1, &[0, 1, 2][..]), (2, APART, 0, &[3, 4][..])]
    {
        let last = IggyNamespace::new(1, topic, partitions - 1);
        streams.seed_namespace_on(
            last,
            last.inner(),
            view,
            iggy_common::Durability::Persisted,
            members,
        );
        let views: Vec<_> = (0..partitions)
            .map(|partition| {
                let namespace = IggyNamespace::new(1, topic, partition);
                PartitionPlacementView {
                    namespace,
                    created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
                    configuration_epoch: 0,
                    view,
                }
            })
            .collect();
        metadata.observe_partition_views(&views);
    }
    let nodes = usize::from(NODES);
    *shard.primary_rebalance.borrow_mut() = PrimaryRebalance {
        view: Some(metadata.consensus.as_ref().unwrap().view()),
        peers: vec![Peer::default(); nodes],
        eligible: vec![true; nodes],
        backoffs: vec![TargetBackoff::default(); nodes],
        ..PrimaryRebalance::default()
    };

    tick_with_ready_peers(&shard, shard.bus.monotonic_now() + STABLE_INTERVAL * 2).await;

    let state = shard.primary_rebalance.borrow();
    let planned = |topic| {
        state
            .pending
            .keys()
            .filter(|namespace| namespace.topic_id() == topic)
            .count()
    };
    assert_eq!(planned(1), MEMBER_MOVES_PER_SHARD_MAX);
    assert_eq!(planned(2), APART / 2, "nodes 3 and 4 end in balance");
}

/// Each shard of a member starts the moves of its own partitions, so a round
/// grows with the shards that own partitions.
#[compio::test]
async fn given_nodes_with_several_shards_when_planning_should_give_each_shard_its_share_of_moves() {
    const SHARDS: u16 = 4;
    const MOVES: usize = SHARDS as usize * MEMBER_MOVES_PER_SHARD_MAX;
    let (mut shard, _inbox) = coordinator_with_primaries_on_source(3 * MOVES + 3);
    let (senders, _inboxes, _reply_inboxes) = shard_mesh_channels(SHARDS, 1, 1);
    shard.attach_senders(senders);

    tick_with_ready_peers(&shard, shard.bus.monotonic_now() + STABLE_INTERVAL * 2).await;

    assert_eq!(shard.primary_rebalance.borrow().pending.len(), MOVES);
}

#[compio::test]
async fn given_a_round_of_moves_when_replies_arrive_out_of_order_should_advance_each_move_alone() {
    const PARTITIONS: usize = 12;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    tick_with_ready_peers(&shard, shard.bus.monotonic_now() + STABLE_INTERVAL * 2).await;
    let planned: Vec<_> = shard
        .primary_rebalance
        .borrow()
        .pending
        .values()
        .map(|pending| (pending.plan, pending.probe))
        .collect();
    let source_reply = |probe: PrimaryRebalanceHeader, ready: u8| PrimaryRebalanceHeader {
        kind: PrimaryRebalanceKind::SourceReply,
        replica: SOURCE,
        commit: COMMITTED,
        ready,
        ..probe
    };
    let (ready, refused, stale, untouched) = (planned[7], planned[2], planned[4], planned[0]);
    shard.bus.sent.borrow_mut().clear();

    shard
        .on_primary_rebalance(source_reply(ready.1, 1), Vec::new())
        .await;
    shard
        .on_primary_rebalance(source_reply(refused.1, 0), Vec::new())
        .await;
    let mut other_nonce = source_reply(stale.1, 1);
    other_nonce.nonce += 1;
    shard.on_primary_rebalance(other_nonce, Vec::new()).await;

    let phase = |plan: PartitionPrimaryTransfer| {
        let state = shard.primary_rebalance.borrow();
        state
            .pending
            .get(&plan.namespace)
            .map(|pending| pending.phase)
    };
    assert_eq!(phase(ready.0), Some(MovePhase::Probe));
    assert!(phase(refused.0).is_none());
    assert_eq!(phase(stale.0), Some(MovePhase::Capture));
    assert_eq!(phase(untouched.0), Some(MovePhase::Capture));
    let sent = shard.bus.sent.borrow();
    assert_eq!(sent.len(), 1, "only the ready move probes its target");
    assert_eq!(
        (sent[0].0, sent[0].1.kind, sent[0].1.namespace),
        (
            ready.0.target,
            PrimaryRebalanceKind::PartitionProbe,
            ready.0.namespace.inner()
        )
    );
}

/// Every move of a round can end in the same tick. Each partition keeps one
/// watch, the one of its latest move.
#[compio::test]
async fn given_a_round_of_moves_when_they_end_in_one_tick_should_watch_each_partition_once() {
    const PARTITIONS: usize = 12;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;
    tick_with_ready_peers(&shard, planned_at).await;
    let plans = grant_planned_moves(&shard);
    let earlier = PartitionPrimaryTransfer {
        target: SOURCE,
        ..plans[0]
    };
    shard.primary_rebalance.borrow_mut().moves.insert(
        earlier.namespace,
        MovedPrimary {
            plan: earlier,
            granted_at: planned_at,
            since: planned_at,
            source_unready: false,
        },
    );
    report_moves_done(&shard, &plans);

    tick_with_ready_peers(&shard, planned_at + PROBE_INTERVAL).await;

    let state = shard.primary_rebalance.borrow();
    assert!(state.pending.is_empty());
    assert_eq!(state.moves.len(), plans.len());
    for plan in &plans {
        assert_eq!(
            state
                .moves
                .get(&plan.namespace)
                .map(|moved| moved.plan.target),
            Some(plan.target)
        );
    }
}

/// A target whose wait after a failed move ran out is on probation: it gets
/// one move, and no second one before the first holds.
#[compio::test]
async fn given_a_backed_off_target_when_planning_rounds_should_give_it_one_move_at_a_time() {
    const PARTITIONS: usize = 12;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;
    shard.primary_rebalance.borrow_mut().backoffs[usize::from(TARGET)] = TargetBackoff {
        until: Some(shard.bus.monotonic_now()),
        wait: MOVE_HOLD_INTERVAL,
        ..TargetBackoff::default()
    };

    tick_with_ready_peers(&shard, planned_at).await;

    // Without the target, the source and node 0 end one apart.
    let to_other = (PARTITIONS - 1) / 2;
    assert_eq!(
        (planned_to(&shard, TARGET), planned_to(&shard, 0)),
        (1, to_other)
    );

    tick_with_ready_peers(&shard, planned_at + PROBE_INTERVAL).await;
    assert_eq!(
        (planned_to(&shard, TARGET), planned_to(&shard, 0)),
        (1, to_other)
    );
}

/// A node out of its move allowance takes no primary, but it is still a ready
/// voter, so it still gives the primaries it leads away.
#[compio::test]
async fn given_a_backed_off_source_when_planning_a_round_should_still_move_its_primaries_away() {
    const PARTITIONS: usize = 12;
    const MOVES: usize = PARTITIONS - PARTITIONS / REPLICAS as usize;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;
    shard.primary_rebalance.borrow_mut().backoffs[usize::from(SOURCE)] = TargetBackoff {
        until: Some(planned_at + MOVE_HOLD_INTERVAL),
        wait: MOVE_HOLD_INTERVAL,
        ..TargetBackoff::default()
    };

    tick_with_ready_peers(&shard, planned_at).await;

    assert_eq!(
        (
            planned_to(&shard, 0),
            planned_to(&shard, SOURCE),
            planned_to(&shard, TARGET)
        ),
        (MOVES / 2, 0, MOVES / 2),
        "moves planned to each node"
    );
}

/// Two of four voters out of their move allowance still count toward the
/// quorum a move needs, so the round moves primaries to the one node left
/// that may take them.
#[compio::test]
async fn given_four_voters_when_two_are_out_of_their_move_allowance_should_still_count_them_toward_the_quorum()
 {
    const VOTERS: u8 = 4;
    const PARTITIONS: usize = 8;
    const BACKED_OFF: [u8; 2] = [TARGET, 3];
    // Node 0 leads the metadata in view `VOTERS`, and `SOURCE` the partitions
    // in the view after it.
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, u32::from(VOTERS));
    observe_primaries_on_source(&shard, PARTITIONS, u32::from(VOTERS) + 1);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;
    for node in BACKED_OFF {
        shard.primary_rebalance.borrow_mut().backoffs[usize::from(node)] = TargetBackoff {
            until: Some(planned_at + MOVE_HOLD_INTERVAL),
            wait: MOVE_HOLD_INTERVAL,
            ..TargetBackoff::default()
        };
    }

    tick_with_ready_peers(&shard, planned_at).await;

    assert_eq!(planned_to(&shard, 0), PARTITIONS / 2);
    for node in BACKED_OFF {
        assert_eq!(planned_to(&shard, node), 0, "node {node}");
    }
}

/// A backed-off target that holds what it got proves more with each move, so
/// its moves double. One that loses a moved primary starts over with one.
#[compio::test]
async fn given_a_backed_off_target_that_holds_its_moves_when_planning_rounds_should_double_them() {
    const PARTITIONS: usize = 90;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let mut planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;
    shard.primary_rebalance.borrow_mut().backoffs[usize::from(TARGET)] = TargetBackoff {
        until: Some(shard.bus.monotonic_now()),
        wait: MOVE_HOLD_INTERVAL,
        ..TargetBackoff::default()
    };
    let mut moved_to_target = Vec::new();
    for moves in [1, 2, 4, 8] {
        tick_with_ready_peers(&shard, planned_at).await;
        assert_eq!(planned_to(&shard, TARGET), moves);

        let plans = grant_planned_moves(&shard);
        report_moves_done(&shard, &plans);
        moved_to_target.extend(plans.into_iter().filter(|plan| plan.target == TARGET));
        let done_at = planned_at + PROBE_INTERVAL;
        tick_with_ready_peers(&shard, done_at).await;
        assert_eq!(
            planned_to(&shard, TARGET),
            0,
            "{moves} moves have not held yet"
        );
        planned_at = done_at + MOVE_HOLD_INTERVAL;
    }

    let lost = moved_to_target[0];
    shard
        .plane
        .metadata()
        .observe_partition_views(&[PartitionPlacementView {
            namespace: lost.namespace,
            created_revision: lost.created_revision,
            configuration_epoch: 0,
            view: lost.view + u32::from(REPLICAS) * 2,
        }]);
    tick_with_ready_peers(&shard, planned_at).await;
    assert_eq!(planned_to(&shard, TARGET), 0, "the target waits first");

    tick_with_ready_peers(&shard, planned_at + MOVE_HOLD_INTERVAL * 2).await;
    assert_eq!(planned_to(&shard, TARGET), 1);
}

/// A grant cannot be called back, so the readiness of another node does not
/// end the move it belongs to.
#[compio::test]
async fn given_a_granted_move_to_a_backed_off_target_when_another_node_turns_unready_should_plan_no_second_one()
 {
    const PARTITIONS: usize = 12;
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let planned_at = shard.bus.monotonic_now() + STABLE_INTERVAL * 2;
    shard.primary_rebalance.borrow_mut().backoffs[usize::from(TARGET)] = TargetBackoff {
        until: Some(shard.bus.monotonic_now()),
        wait: MOVE_HOLD_INTERVAL,
        ..TargetBackoff::default()
    };
    tick_with_ready_peers(&shard, planned_at).await;
    let granted = {
        let mut state = shard.primary_rebalance.borrow_mut();
        let (namespace, pending) = state
            .pending
            .iter_mut()
            .find(|(_, pending)| pending.plan.target == TARGET)
            .unwrap();
        pending.phase = MovePhase::Transfer;
        *namespace
    };

    let unready_at = planned_at + PROBE_INTERVAL;
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        state.peers[usize::from(SOURCE)].ready_at = None;
        state.peers[usize::from(TARGET)].ready_at = Some(unready_at);
    }
    shard.bus.now.set(Some(unready_at));
    shard.tick_primary_rebalance().await;
    assert_eq!(
        shard
            .primary_rebalance
            .borrow()
            .pending
            .keys()
            .copied()
            .collect::<Vec<_>>(),
        [granted],
        "only the granted move stays"
    );

    let ready_at = unready_at + PROBE_INTERVAL;
    tick_with_ready_peers(&shard, ready_at).await;
    let replanned_at = ready_at + STABLE_INTERVAL * 2;
    assert!(replanned_at < planned_at + TRANSFER_TIMEOUT);
    tick_with_ready_peers(&shard, replanned_at).await;

    assert!(planned_to(&shard, 0) > 0, "the coordinator plans again");
    assert_eq!(planned_to(&shard, TARGET), 1);
}

#[compio::test]
async fn given_pending_target_probe_when_metadata_authority_changes_should_not_grant_while_handler_suspends()
 {
    let superblock = Rc::new(HeldSuperblock::default());
    let (shard, inbox) = owner_with_superblock(Some(Rc::clone(&superblock)));
    let reply = arm(&shard, MovePhase::Probe);
    // Two views ahead, the vote shows that its sender left the view, so the
    // primary joins it.
    let mut dispatch =
        pin!(shard.dispatch_message(suspect_primary(METADATA_GROUP, METADATA_VIEW + 2), None));
    assert_eq!(futures::poll!(&mut dispatch), Poll::Pending);
    assert!(superblock.entered.get());
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert!(
        shard.bus.sent.borrow().is_empty(),
        "a reply handled during the suspension granted a move"
    );
    assert!(inbox.try_recv().is_err());
    assert!(shard.primary_rebalance.borrow().pending.is_empty());
}

#[derive(Default)]
struct HeldSuperblock {
    entered: Cell<bool>,
}

impl SuperblockStore for HeldSuperblock {
    async fn write(&self, _payload: &[u8]) -> std::io::Result<()> {
        self.entered.set(true);
        std::future::pending().await
    }

    fn read_latest(&self) -> impl Future<Output = std::io::Result<SuperblockContents>> {
        std::future::ready(Ok(SuperblockContents::Empty))
    }
}

/// Votes wait for consensus to count them, so the fence on arrival takes
/// only a heartbeat of a newer view for proof.
#[test]
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the test loops over three commands, and the catch-all arm builds the `Commit` frame"
)]
fn given_pending_move_when_unrelated_or_current_traffic_arrives_should_preserve_authority() {
    let partition_group = IggyNamespace::new(1, 1, 0).inner();
    let cases = [
        (partition_group, METADATA_VIEW + 1, false),
        (METADATA_GROUP, METADATA_VIEW - 1, false),
        // Includes a late vote for the view this replica already leads.
        (METADATA_GROUP, METADATA_VIEW, false),
        (METADATA_GROUP, METADATA_VIEW + 1, true),
    ];
    for command in [
        Command::StartViewChange,
        Command::DoViewChange,
        Command::Commit,
    ] {
        for (group, view, newer) in cases {
            let should_revoke = newer && command == Command::Commit;
            let (shard, _inbox) = owner();
            arm(&shard, MovePhase::Transfer);
            let message = match command {
                Command::StartViewChange => suspect_primary(group, view),
                Command::DoViewChange => MessageBag::DoViewChange(
                    Message::<DoViewChangeHeader>::new(HEADER_SIZE).transmute_header(
                        |_, header: &mut DoViewChangeHeader| {
                            header.cluster = CLUSTER;
                            header.group = group;
                            header.view = view;
                            header.replica = 1;
                            header.command = command;
                            header.size = u32::try_from(HEADER_SIZE).unwrap();
                        },
                    ),
                ),
                _ => MessageBag::Commit(
                    encode_commit_batch(
                        CLUSTER,
                        1,
                        &[CommitEntry::new(
                            group,
                            0,
                            view,
                            0,
                            0,
                            HeartbeatState::Busy,
                            1,
                            0,
                        )],
                    )
                    .unwrap(),
                ),
            };
            shard.fence_rebalance_authority(&message);
            assert_eq!(
                shard.primary_rebalance.borrow().pending.is_empty(),
                should_revoke,
                "group={group}, view={view}, command={command:?}"
            );
        }
    }
}

/// A normal primary that heard its quorum stays in its view when a lone
/// backup asks to leave it, so the vote leaves its moves and authority alone.
#[compio::test]
async fn given_pending_move_when_a_metadata_vote_arrives_should_revoke_authority_only_if_consensus_counts_it()
 {
    let do_view_change = |view: u32, flags: u8| {
        MessageBag::DoViewChange(
            Message::<DoViewChangeHeader>::new(HEADER_SIZE).transmute_header(
                |_, header: &mut DoViewChangeHeader| {
                    header.cluster = CLUSTER;
                    header.group = METADATA_GROUP;
                    header.view = view;
                    header.replica = 1;
                    header.flags = flags;
                    header.command = Command::DoViewChange;
                    header.size = u32::try_from(HEADER_SIZE).unwrap();
                },
            ),
        )
    };
    let cases = [
        (
            "lone vote",
            suspect_primary(METADATA_GROUP, METADATA_VIEW + 1),
            false,
        ),
        (
            "empty vote of a barred replica",
            do_view_change(METADATA_VIEW + 1, DoViewChangeHeader::FLAG_UNTRUSTED_LOG),
            false,
        ),
        (
            "vote of a replica that left the view",
            suspect_primary(METADATA_GROUP, METADATA_VIEW + 2),
            true,
        ),
        (
            "do_view_change of a quorum",
            do_view_change(METADATA_VIEW + 1, DoViewChangeHeader::FLAG_LOG_SCANNED),
            true,
        ),
    ];
    let mut expected = Vec::new();
    let mut outcomes = Vec::new();
    for (case, message, should_revoke) in cases {
        let (shard, _inbox) = owner();
        arm(&shard, MovePhase::Transfer);
        // Consensus answers a vote it counts with frames this bus does not record.
        shard.bus.disconnected.set(true);
        shard.deliver_message(message, None).await;
        let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
        let state = shard.primary_rebalance.borrow();
        expected.push((case, should_revoke, should_revoke, should_revoke));
        outcomes.push((
            case,
            !consensus.is_normal() || consensus.votes_to_leave_view(),
            state.pending.is_empty(),
            state.view.is_none(),
        ));
    }
    assert_eq!(
        outcomes, expected,
        "(case, consensus left its view, moves revoked, authority revoked)"
    );
}

#[compio::test]
async fn given_a_new_authority_when_peers_have_not_answered_should_withhold_readiness_until_each_is_heard()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    let epoch = shard.bus.monotonic_now();
    let readiness = || {
        let state = shard.primary_rebalance.borrow();
        (state.readiness_known, state.eligible.clone())
    };
    shard.tick_primary_rebalance().await;
    assert_eq!(
        readiness(),
        (false, vec![true, false, false]),
        "no peer counts as ready before it answers"
    );

    let (replica, mut not_ready) = shard.bus.sent.borrow()[0];
    not_ready.replica = replica;
    not_ready.kind = PrimaryRebalanceKind::MetadataReply;
    shard.on_primary_rebalance(not_ready, Vec::new()).await;
    shard.tick_primary_rebalance().await;
    assert_eq!(
        readiness(),
        (false, vec![true, false, false]),
        "placement waits while a peer is unheard"
    );

    shard.bus.now.set(Some(epoch + PROBE_TIMEOUT));
    shard.tick_primary_rebalance().await;
    assert!(!readiness().0);
    shard
        .bus
        .now
        .set(Some(epoch + PROBE_TIMEOUT + Duration::from_nanos(1)));
    shard.tick_primary_rebalance().await;
    assert_eq!(
        readiness(),
        (true, vec![true, false, false]),
        "an unanswered probe settles its peer as not ready at its timeout"
    );

    let (replica, mut ready) = *shard
        .bus
        .sent
        .borrow()
        .iter()
        .rfind(|(replica, _)| *replica == 2)
        .unwrap();
    ready.replica = replica;
    ready.kind = PrimaryRebalanceKind::MetadataReply;
    ready.ready = 1;
    shard.on_primary_rebalance(ready, Vec::new()).await;
    shard.tick_primary_rebalance().await;
    assert_eq!(readiness(), (true, vec![true, false, true]));
}

#[compio::test]
async fn given_refused_probes_when_the_coordinator_ticks_again_should_settle_their_peers_as_not_ready()
 {
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, REPLICAS, 0);
    shard.bus.disconnected.set(true);
    shard.tick_primary_rebalance().await;
    assert!(!shard.primary_rebalance.borrow().readiness_known);
    shard.tick_primary_rebalance().await;
    let state = shard.primary_rebalance.borrow();
    assert!(state.readiness_known);
    assert_eq!(state.eligible, [true, false, false]);
}

#[test]
fn given_health_challenge_when_reply_is_overdue_or_replayed_should_not_extend_readiness() {
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    let mut reply = probe_header(consensus, NONCE);
    reply.kind = PrimaryRebalanceKind::MetadataReply;
    reply.replica = TARGET;
    reply.ready = 1;
    for changed in ["nonce", "view", "replica", "expired", "unsent"] {
        let mut state = PrimaryRebalance {
            view: Some(METADATA_VIEW),
            peers: vec![Peer::default(); usize::from(REPLICAS)],
            ..PrimaryRebalance::default()
        };
        let previous = Instant::now()
            .checked_sub(PROBE_TIMEOUT + PROBE_INTERVAL)
            .unwrap();
        state.peers[usize::from(TARGET)] = Peer {
            nonce: Some(NONCE),
            sent_at: Some(Instant::now()),
            ready_at: Some(previous),
            tiered_storage_ready_at: Some(previous),
            live_at: Some(previous),
            ..Peer::default()
        };
        let mut invalid = reply;
        match changed {
            "nonce" => invalid.nonce += 1,
            "view" => invalid.view += 1,
            "replica" => invalid.replica = REPLICAS,
            "expired" => state.peers[usize::from(TARGET)].sent_at = Some(previous),
            "unsent" => state.peers[usize::from(TARGET)].sent_at = None,
            _ => unreachable!(),
        }
        invalid.tiered_storage_ready = 1;
        state.observe_peer(&consensus.members(), &invalid, Instant::now());
        assert_eq!(
            state.peers[usize::from(TARGET)].ready_at,
            Some(previous),
            "{changed}"
        );
        assert_eq!(
            state.peers[usize::from(TARGET)].tiered_storage_ready_at,
            Some(previous),
            "{changed}"
        );
        assert_eq!(
            state.peers[usize::from(TARGET)].nonce,
            Some(NONCE),
            "{changed}"
        );
        state.peers[usize::from(TARGET)].sent_at = Some(Instant::now());
        state.observe_peer(&consensus.members(), &reply, Instant::now());
        let accepted_at = state.peers[usize::from(TARGET)].ready_at;
        assert!(accepted_at.is_some_and(|ready| ready > previous));
        assert_eq!(state.peers[usize::from(TARGET)].nonce, None);
        reply.ready = 0;
        state.observe_peer(&consensus.members(), &reply, Instant::now());
        assert_eq!(state.peers[usize::from(TARGET)].ready_at, accepted_at);
        reply.ready = 1;
    }
}

#[test]
fn given_a_live_link_when_local_sends_fail_should_never_waive_the_peer() {
    let now = Instant::now();
    let mut peer = Peer::default();
    let observed = |peer: &Peer, at| peer.observation(1, GroupRole::Voter { member: 1 }, 3, at);
    for round in 1..=12_u32 {
        let at = now + PROBE_INTERVAL * round;
        peer.observe_transport(at, true);
        peer.sent_at = Some(at);
        peer.nonce = Some(u128::from(round));
        peer.forget_unsent(u128::from(round));
        assert!(!observed(&peer, at).sustained_unreachable);
    }
}

#[test]
fn given_absence_when_only_one_probe_expires_or_contact_returns_should_preserve_obligations() {
    let now = Instant::now();
    let mut peer = Peer::default();
    let observed = |peer: &Peer, at| {
        peer.observation(1, GroupRole::Voter { member: 1 }, 3, at)
            .sustained_unreachable
    };
    assert!(!observed(&peer, now));
    peer.timeout(now);
    assert!(!observed(&peer, now));
    let later = now + PROBE_TIMEOUT;
    peer.timeout(later);
    assert!(observed(&peer, later));
    assert!(!observed(&peer, later + PROBE_TIMEOUT + PROBE_INTERVAL * 2));
    peer.answered(later);
    assert!(!observed(&peer, later));
    assert!(!observed(&peer, later + PROBE_TIMEOUT * 2));
    let mut disconnected = Peer::default();
    disconnected.observe_transport(now, false);
    disconnected.sent_at = Some(now);
    assert!(!observed(&disconnected, now));
    disconnected.sent_at = Some(now + PROBE_TIMEOUT * 2);
    assert!(observed(&disconnected, now + PROBE_TIMEOUT * 2));
    disconnected.observe_transport(now + PROBE_TIMEOUT * 2, true);
    assert!(!observed(&disconnected, now + PROBE_TIMEOUT * 2));
}

#[compio::test]
async fn given_a_target_probe_when_a_heartbeat_or_old_nonce_arrives_should_count_only_the_matching_reply()
 {
    let (shard, _inbox) = owner();
    shard.tick_primary_rebalance().await;
    let mut heartbeat = shard.bus.sent.borrow()[0].1;
    let mut probe = pin!(shard.probe_metadata_target_voters(&[0, 1]));
    assert_eq!(futures::poll!(&mut probe), Poll::Pending);
    let mut answer = shard.bus.sent.borrow().last().unwrap().1;
    assert_ne!(answer.nonce, heartbeat.nonce);
    heartbeat.replica = 1;
    heartbeat.kind = PrimaryRebalanceKind::MetadataReply;
    heartbeat.ready = 1;
    shard.on_primary_rebalance(heartbeat, Vec::new()).await;
    assert_eq!(futures::poll!(&mut probe), Poll::Pending);
    answer.replica = 1;
    answer.kind = PrimaryRebalanceKind::MetadataReply;
    answer.ready = 1;
    let mut stale = answer;
    stale.nonce += 1;
    shard.on_primary_rebalance(stale, Vec::new()).await;
    assert_eq!(futures::poll!(&mut probe), Poll::Pending);
    shard.on_primary_rebalance(answer, Vec::new()).await;
    assert_eq!(probe.await.unwrap().confirmed, 0b11);
    let mut next = pin!(shard.probe_metadata_target_voters(&[0, 1]));
    assert_eq!(futures::poll!(&mut next), Poll::Pending);
    shard.on_primary_rebalance(answer, Vec::new()).await;
    shard.bus.now.set(Some(
        shard.bus.monotonic_now() + FRESH_TARGET_PROBE_WAIT + Duration::from_secs(1),
    ));
    assert_eq!(next.await.unwrap().confirmed, 0b01);
}

#[compio::test]
async fn given_a_target_probe_when_the_metadata_view_changes_before_the_replies_should_confirm_no_voter()
 {
    let (shard, _inbox) = owner();
    let mut probe = pin!(shard.probe_metadata_target_voters(&[0, 1]));
    assert_eq!(futures::poll!(&mut probe), Poll::Pending);
    let mut answer = shard.bus.sent.borrow().last().unwrap().1;
    // Consensus answers the vote it joins with frames this bus does not record.
    shard.bus.disconnected.set(true);
    shard
        .dispatch_message(suspect_primary(METADATA_GROUP, METADATA_VIEW + 2), None)
        .await;
    shard.bus.disconnected.set(false);
    answer.replica = 1;
    answer.kind = PrimaryRebalanceKind::MetadataReply;
    answer.ready = 1;
    shard.on_primary_rebalance(answer, Vec::new()).await;
    assert_eq!(
        probe.await,
        None,
        "evidence gathered across a view change confirms nobody, the primary included"
    );
}

#[compio::test]
async fn given_a_target_voter_whose_link_flaps_down_after_answering_ready_should_not_confirm_it() {
    let (shard, _inbox) = owner();
    let mut probe = pin!(shard.probe_metadata_target_voters(&[0, 1, 2]));
    assert_eq!(futures::poll!(&mut probe), Poll::Pending);
    let challenge = shard.bus.sent.borrow().last().unwrap().1;
    for replica in [1, 2] {
        let mut answer = challenge;
        answer.replica = replica;
        answer.kind = PrimaryRebalanceKind::MetadataReply;
        answer.ready = 1;
        if replica == 2 {
            shard.bus.links_down.set(1 << 2);
        }
        shard.on_primary_rebalance(answer, Vec::new()).await;
    }
    assert_eq!(probe.await.unwrap().confirmed, 0b011);
    shard.bus.links_down.set(0);
    let mut next = pin!(shard.probe_metadata_target_voters(&[0, 1, 2]));
    assert_eq!(futures::poll!(&mut next), Poll::Pending);
    let challenge = shard.bus.sent.borrow().last().unwrap().1;
    for replica in [1, 2] {
        let mut answer = challenge;
        answer.replica = replica;
        answer.kind = PrimaryRebalanceKind::MetadataReply;
        answer.ready = 1;
        shard.on_primary_rebalance(answer, Vec::new()).await;
    }
    assert_eq!(
        next.await.unwrap().confirmed,
        0b111,
        "a fresh round after the link returns confirms it again"
    );
}

#[compio::test]
async fn given_a_fenced_learner_when_a_source_voter_disconnects_after_its_answer_should_not_count_either()
 {
    const SOURCE: u8 = 1;
    const LEARNER: u8 = 3;
    for (links_down, expected) in [
        (0, 0b01011),
        (1 << SOURCE, 0b00001),
        (1 << LEARNER, 0b00011),
    ] {
        let (shard, _inbox) = owner();
        shard
            .plane
            .metadata()
            .consensus
            .as_ref()
            .unwrap()
            .register_learners(spares(&[LEARNER]))
            .unwrap();
        let mut probe = pin!(shard.probe_metadata_target_voters(&[0, SOURCE, LEARNER]));
        assert_eq!(futures::poll!(&mut probe), Poll::Pending);
        let challenge = shard.bus.sent.borrow().last().unwrap().1;
        let answer = |replica| {
            let mut answer = challenge;
            answer.replica = replica;
            answer.kind = PrimaryRebalanceKind::MetadataReply;
            answer.ready = 1;
            answer
        };
        shard.on_primary_rebalance(answer(SOURCE), Vec::new()).await;
        assert_eq!(futures::poll!(&mut probe), Poll::Pending);
        shard.bus.links_down.set(links_down);
        let mut fenced = answer(LEARNER);
        fenced.nonce |= super::super::metadata_target::FENCED_ENTRY;
        shard.on_primary_rebalance(fenced, Vec::new()).await;

        let voters = probe.await.unwrap();

        assert_eq!(voters.confirmed, expected, "down {links_down:#b}");
        assert_eq!(
            voters.waiting,
            u32::from(links_down == 1 << SOURCE) << LEARNER,
            "down {links_down:#b}"
        );
    }
}

#[compio::test]
async fn given_two_targets_when_both_were_probed_should_keep_a_result_for_each() {
    let (shard, _inbox) = owner();
    for target in [&[0, 1][..], &[0, 2], &[0, 1]] {
        let mut probe = pin!(shard.probe_metadata_target_voters(target));
        assert_eq!(futures::poll!(&mut probe), Poll::Pending);
        let mut answer = shard.bus.sent.borrow().last().unwrap().1;
        answer.replica = target[1];
        answer.kind = PrimaryRebalanceKind::MetadataReply;
        answer.ready = 1;
        shard.on_primary_rebalance(answer, Vec::new()).await;
        assert_eq!(probe.await.unwrap().confirmed, 1 | 1 << target[1]);
    }
    let kept: Vec<(u32, u32)> = shard
        .metadata_target_probes()
        .iter()
        .map(|probe| (probe.target_mask, probe.voters.confirmed))
        .collect();
    assert_eq!(kept, [(0b101, 0b101), (0b011, 0b011)]);
}

#[compio::test]
async fn given_a_two_voter_target_when_the_backup_cannot_contact_its_peer_should_refuse_readiness()
{
    let (primary, _inbox) = owner();
    let mut round = pin!(primary.probe_metadata_target_voters(&[0, 1]));
    assert_eq!(futures::poll!(&mut round), Poll::Pending);
    let probe = primary.bus.sent.borrow().last().unwrap().1;
    let (backup, _backup_inbox) = owner_at::<PingPongSuperblock>(None, 1, REPLICAS, METADATA_VIEW);
    backup.bus.links_down.set(1);
    backup.on_primary_rebalance(probe, Vec::new()).await;
    let reply = backup.bus.sent.borrow().last().unwrap().1;
    assert_eq!(reply.ready, 0);
    primary.on_primary_rebalance(reply, Vec::new()).await;
    assert_eq!(round.await.unwrap().confirmed, 1);
}

/// A backup that has not applied the newest maintenance window answers
/// ready, so the primary drops the voters in a window, itself included, by
/// its own commits. One that shuts down drops itself.
#[compio::test]
async fn given_a_target_voter_that_may_stop_when_probing_should_confirm_only_the_others() {
    for (maintained, primary_leaving, expected) in [
        (None, false, 0b011),
        (Some(1), false, 0b001),
        (Some(0), false, 0b010),
        (None, true, 0b010),
    ] {
        let (primary, _inbox) = owner();
        if let Some(node) = maintained {
            primary
                .plane
                .metadata()
                .mux_stm
                .streams()
                .seed_maintenance(node, 0b111, 100);
        }
        if primary_leaving {
            primary.begin_primary_handoff();
        }
        let mut round = pin!(primary.probe_metadata_target_voters(&[0, 1]));
        assert_eq!(futures::poll!(&mut round), Poll::Pending);
        let mut answer = primary.bus.sent.borrow().last().unwrap().1;
        answer.replica = 1;
        answer.kind = PrimaryRebalanceKind::MetadataReply;
        answer.ready = 1;
        primary.on_primary_rebalance(answer, Vec::new()).await;

        assert_eq!(
            round.await.map(|voters| voters.confirmed),
            Some(expected),
            "maintained {maintained:?}, primary leaving {primary_leaving}"
        );
    }
}

/// Only the primary reads the maintenance windows. A backup refuses a target
/// only while it shuts down.
#[compio::test]
async fn given_a_backup_in_a_maintenance_window_when_probed_should_refuse_only_while_it_shuts_down()
{
    for (maintained, leaving, ready) in [
        (false, false, 1),
        (true, false, 1),
        (false, true, 0),
        (true, true, 0),
    ] {
        let (primary, _inbox) = owner();
        let mut round = pin!(primary.probe_metadata_target_voters(&[0, 1]));
        assert_eq!(futures::poll!(&mut round), Poll::Pending);
        let probe = primary.bus.sent.borrow().last().unwrap().1;
        let (backup, _backup_inbox) =
            owner_at::<PingPongSuperblock>(None, 1, REPLICAS, METADATA_VIEW);
        if maintained {
            backup
                .plane
                .metadata()
                .mux_stm
                .streams()
                .seed_maintenance(1, 0b111, 100);
        }
        if leaving {
            backup.begin_primary_handoff();
        }

        backup.on_primary_rebalance(probe, Vec::new()).await;

        let reply = backup.bus.sent.borrow().last().unwrap().1;
        assert_eq!(
            reply.ready, ready,
            "maintained {maintained}, leaving {leaving}"
        );
    }
}

#[compio::test]
async fn given_a_restarted_learner_when_a_target_voter_is_down_should_refuse_a_target_that_needs_its_vote()
 {
    const LEARNER: u8 = 3;
    for (target, links_down, restarted, ready) in [
        (&[0, 1, 2, 3][..], 0, true, 1),
        // Voters 0 and 1 commit in a group of four, but three have to elect.
        (&[0, 1, 2, 3][..], 1 << 2, true, 0),
        (&[0, 1, 2, 3][..], 1 << 2, false, 1),
        (&[0, 1, 2, 3, 4][..], 1 << 2, true, 0),
        (&[0, 1, 2, 3, 4][..], 1 << 2, false, 1),
        (&[0, 1, 2, 3, 4][..], 1 << 4, true, 1),
    ] {
        let (primary, _inbox) = owner();
        let mut round = pin!(primary.probe_metadata_target_voters(target));
        assert_eq!(futures::poll!(&mut round), Poll::Pending);
        let probe = primary.bus.sent.borrow().last().unwrap().1;
        let bus = Rc::new(RecordingBus::default());
        bus.now.set(Some(Instant::now()));
        let voters = GroupConfiguration::derived(ReplicaSet::all(REPLICAS));
        let learners = spares(&[LEARNER]);
        let mut consensus = VsrConsensus::learner(
            CLUSTER,
            LEARNER,
            voters,
            learners,
            METADATA_GROUP,
            Rc::clone(&bus),
            LocalPipeline::new(),
            ConsensusClock::system(),
        )
        .unwrap();
        consensus.set_view(METADATA_VIEW);
        if restarted {
            consensus.fence_entry();
        }
        let (learner, _learner_inbox) =
            owner_of::<PingPongSuperblock>(bus, consensus, None, MuxStateMachine::default());
        learner.bus.links_down.set(links_down);
        learner.on_primary_rebalance(probe, Vec::new()).await;
        let reply = learner.bus.sent.borrow().last().unwrap().1;
        assert_eq!(
            reply.ready, ready,
            "{target:?} down {links_down:#b} {restarted}"
        );
        let mut state = learner.primary_rebalance.borrow_mut();
        let logged = if ready == 1 { 0 } else { links_down };
        assert_eq!(
            state.logged_missing_voters, logged,
            "{target:?} down {links_down:#b} {restarted}"
        );
        assert!(!state.should_log_missing_voters(logged), "logged once");
        assert!(state.should_log_missing_voters(1 << 1), "another voter");
        assert!(!state.should_log_missing_voters(0), "nothing is missing");
        assert!(state.should_log_missing_voters(1 << 1), "missing again");
    }
}

#[compio::test]
async fn given_a_fenced_learner_when_a_connected_source_voter_is_behind_should_not_count_its_vote()
{
    let (primary, _inbox) = owner();
    let voters = GroupConfiguration::derived(ReplicaSet::all(REPLICAS));
    let learners = spares(&[3, 4]);
    primary
        .plane
        .metadata()
        .consensus
        .as_ref()
        .unwrap()
        .register_learners(learners.clone())
        .unwrap();
    let bus = Rc::new(RecordingBus::default());
    bus.now.set(Some(Instant::now()));
    bus.links_down.set(1 << 4);
    let mut group = VsrConsensus::learner(
        CLUSTER,
        3,
        voters,
        learners,
        METADATA_GROUP,
        Rc::clone(&bus),
        LocalPipeline::new(),
        ConsensusClock::system(),
    )
    .unwrap();
    group.set_view(METADATA_VIEW);
    group.fence_entry();
    let (learner, _learner_inbox) =
        owner_of::<PingPongSuperblock>(bus, group, None, MuxStateMachine::default());
    for (caught_up, expected) in [(false, 0b00011), (true, 0b01111)] {
        let mut round = pin!(primary.probe_metadata_target_voters(&[0, 1, 2, 3, 4]));
        assert_eq!(futures::poll!(&mut round), Poll::Pending);
        let probe = primary.bus.sent.borrow().last().unwrap().1;
        learner.on_primary_rebalance(probe, Vec::new()).await;
        let reply = learner.bus.sent.borrow().last().unwrap().1;
        primary.on_primary_rebalance(reply, Vec::new()).await;
        for (replica, ready) in [(1, true), (2, caught_up), (4, false)] {
            let mut answer = probe;
            answer.replica = replica;
            answer.kind = PrimaryRebalanceKind::MetadataReply;
            answer.ready = u8::from(ready);
            primary.on_primary_rebalance(answer, Vec::new()).await;
        }
        assert_eq!(
            round.await.unwrap().confirmed,
            expected,
            "source voter 2 caught up: {caught_up}"
        );
    }
}

#[compio::test]
async fn given_overlapping_target_probes_when_running_should_serialize_and_preserve_each_challenge()
{
    let (shard, _inbox) = owner();
    let mut first = pin!(shard.probe_metadata_target_voters(&[0, 1, 2]));
    let mut second = pin!(shard.probe_metadata_target_voters(&[0, 1, 2]));
    assert_eq!(futures::poll!(&mut first), Poll::Pending);
    let first_sent = shard.bus.sent.borrow().len();
    // Polling the second probe while the first is in flight must queue on the
    // probe lock instead of overwriting the active challenge.
    assert_eq!(futures::poll!(&mut second), Poll::Pending);
    assert_eq!(shard.bus.sent.borrow().len(), first_sent);

    let challenge = shard.bus.sent.borrow().last().unwrap().1;
    for replica in [1, 2] {
        let mut answer = challenge;
        answer.replica = replica;
        answer.kind = PrimaryRebalanceKind::MetadataReply;
        answer.ready = 1;
        shard.on_primary_rebalance(answer, Vec::new()).await;
    }
    assert_eq!(first.await.unwrap().confirmed, 0b111);

    assert_eq!(futures::poll!(&mut second), Poll::Pending);
    assert!(shard.bus.sent.borrow().len() > first_sent);
    let second_challenge = shard.bus.sent.borrow().last().unwrap().1;
    assert_ne!(second_challenge.nonce, challenge.nonce);
    for replica in [1, 2] {
        let mut answer = second_challenge;
        answer.replica = replica;
        answer.kind = PrimaryRebalanceKind::MetadataReply;
        answer.ready = 1;
        shard.on_primary_rebalance(answer, Vec::new()).await;
    }
    assert_eq!(second.await.unwrap().confirmed, 0b111);
}

#[compio::test]
async fn given_a_missed_round_of_an_old_life_when_the_new_life_misses_its_first_probe_should_not_count_a_sustained_loss()
 {
    const OWN_LIFE: u128 = 70;
    const OLD_LIFE: u128 = 71;
    const NEW_LIFE: u128 = 72;
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    consensus.set_incarnation(OWN_LIFE);
    confirm_life(&shard, SOURCE, OLD_LIFE);
    let suspected = |shard: &TestShard| shard.sustained_unreachable_nodes_mask();
    let start = shard.bus.monotonic_now();
    shard.tick_primary_rebalance().await;

    let first_miss = start + PROBE_TIMEOUT + Duration::from_nanos(1);
    shard.bus.now.set(Some(first_miss));
    shard.tick_primary_rebalance().await;
    assert_eq!(suspected(&shard), 0, "one missed round suspects no peer");

    confirm_life(&shard, SOURCE, NEW_LIFE);
    let second_miss = first_miss + PROBE_TIMEOUT + Duration::from_nanos(1);
    shard.bus.now.set(Some(second_miss));
    shard.tick_primary_rebalance().await;
    assert_eq!(
        suspected(&shard),
        1 << TARGET,
        "a new life starts without the misses of the earlier one"
    );

    let third_miss = second_miss + PROBE_TIMEOUT + Duration::from_nanos(1);
    shard.bus.now.set(Some(third_miss));
    shard.tick_primary_rebalance().await;
    assert_eq!(
        suspected(&shard) & (1 << SOURCE),
        0,
        "the first unanswered probe of a new life is no sustained loss"
    );

    let fourth_miss = third_miss + PROBE_TIMEOUT + Duration::from_nanos(1);
    shard.bus.now.set(Some(fourth_miss));
    shard.tick_primary_rebalance().await;
    assert_ne!(
        suspected(&shard) & (1 << SOURCE),
        0,
        "two missed rounds of the new life are a sustained loss"
    );
}

#[compio::test]
async fn given_a_voter_that_rebooted_when_the_coordinator_follows_its_new_life_should_drop_it_from_older_reports()
 {
    const OWN_LIFE: u128 = 70;
    const OLD_LIFE: u128 = 71;
    const NEW_LIFE: u128 = 72;
    const ALL_COPIES: u32 = 0b111;
    let (shard, _inbox) = owner();
    let consensus = shard.plane.metadata().consensus.as_ref().unwrap();
    consensus.set_incarnation(OWN_LIFE);
    confirm_life(&shard, SOURCE, OLD_LIFE);
    let streams = shard.plane.metadata().mux_stm.streams();
    let namespace = IggyNamespace::new(1, 1, 0);
    streams.seed_namespace(namespace, namespace.inner(), PARTITION_VIEW);
    let report = PartitionStatusEntry {
        namespace: namespace.inner(),
        created_revision: streams.created_revision_for_namespace(namespace).unwrap(),
        configuration_epoch: 0,
        view: PARTITION_VIEW,
        commit: COMMITTED,
        current_offset: 0,
        messages_count: 0,
        size_bytes: 0,
        segments_count: 1,
        in_sync_nodes: ALL_COPIES,
    };
    let start = shard.bus.monotonic_now();
    streams.record_local_partition_statuses(&[report], start);
    // The probes would carry the report, which the bus does not take.
    shard.bus.disconnected.set(true);
    // Readiness narrows the reads too, and these peers never answer.
    let in_sync = || {
        streams.set_partition_directory_ready_nodes(u32::MAX);
        streams.read(|inner| {
            inner.stats_registry.directory().progress_after(None, 1).0[0]
                .report
                .in_sync_nodes
        })
    };
    shard.tick_primary_rebalance().await;
    assert_eq!(
        in_sync(),
        ALL_COPIES,
        "the first life a coordinator learns is no reboot"
    );

    confirm_life(&shard, SOURCE, NEW_LIFE);
    let rebooted = start + Duration::from_millis(600);
    shard.bus.now.set(Some(rebooted));
    shard.tick_primary_rebalance().await;
    assert_eq!(in_sync(), ALL_COPIES & !(1 << SOURCE));

    streams.record_local_partition_statuses(&[report], rebooted + Duration::from_millis(1));
    assert_eq!(
        in_sync(),
        ALL_COPIES,
        "a report from after the boot counts its copy"
    );
}

/// The metadata group confirms boot `life` of `member` through the recovery
/// challenge a restarted voter answers.
fn confirm_life(shard: &TestShard, member: u8, life: u128) {
    let primary = shard.plane.metadata().consensus.as_ref().unwrap();
    let peer = VsrConsensus::new(
        CLUSTER,
        member,
        REPLICAS,
        METADATA_GROUP,
        Rc::new(RecordingBus::default()),
        LocalPipeline::new(),
    );
    peer.set_incarnation(life);
    let probe = peer.storage_view_probe();
    let challenge = primary
        .handle_storage_view(probe.header())
        .expect("the primary challenges an unregistered boot");
    let answer = peer
        .handle_storage_view(challenge.header())
        .expect("the boot answers the challenge");
    drop(primary.handle_storage_view(answer.header()));
    assert_eq!(primary.confirmed_peer_incarnation(member), Some(life));
}
