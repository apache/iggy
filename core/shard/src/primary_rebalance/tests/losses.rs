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

use super::rounds::coordinator_with_primaries_on_source;
use super::shedding::set_overloaded;
use super::*;

const PARTITIONS: usize = 3;
/// The first view after `PARTITION_VIEW` that node 0 leads, so `SOURCE` lost
/// the primary without a move to node 0.
const VIEW_OF_NODE_0: u32 = PARTITION_VIEW + 2;
const NONE: [u8; 0] = [];

/// The coordinator receives a report that partition `partition` is in `view`.
fn report_view(shard: &TestShard, partition: usize, configuration_epoch: u64, view: u32) {
    report_namespace_view(
        shard,
        IggyNamespace::new(1, 1, partition),
        configuration_epoch,
        view,
    );
}

/// The coordinator receives a report that `namespace` is in `view`.
fn report_namespace_view(
    shard: &TestShard,
    namespace: IggyNamespace,
    configuration_epoch: u64,
    view: u32,
) {
    let created_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    shard.observe_partition_views(&[PartitionPlacementView {
        namespace,
        created_revision,
        configuration_epoch,
        view,
    }]);
}

/// `node` answers the probe the coordinator sent at `sent_at`.
fn answer(shard: &TestShard, node: u8, sent_at: Instant, ready: bool) {
    let mut state = shard.primary_rebalance.borrow_mut();
    let peer = &mut state.peers[usize::from(node)];
    peer.answered_at = Some(sent_at);
    peer.ready_at = ready.then_some(sent_at);
    peer.live_at = Some(sent_at);
}

/// A coordinator whose peers all answered a probe just now, and whose view
/// is old enough for every report to have come round.
fn coordinator_with_live_peers() -> (TestShard, Receiver<ShardFrame>) {
    let (shard, inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let now = shard.bus.monotonic_now();
    shard.primary_rebalance.borrow_mut().view_since =
        now.checked_sub(report_stale_after(PARTITIONS)).unwrap();
    for node in 0..REPLICAS {
        answer(&shard, node, now.checked_sub(PROBE_INTERVAL).unwrap(), true);
    }
    (shard, inbox)
}

async fn tick_at(shard: &TestShard, at: Instant) {
    shard.bus.now.set(Some(at));
    shard.tick_primary_rebalance().await;
}

fn backoff_of(shard: &TestShard, node: u8) -> TargetBackoff {
    shard.primary_rebalance.borrow().backoffs[usize::from(node)]
}

fn lost_primaries(shard: &TestShard) -> Vec<u8> {
    let state = shard.primary_rebalance.borrow();
    state.lost_primaries.iter().map(|lost| lost.node).collect()
}

#[compio::test]
async fn given_a_node_that_lost_a_primary_no_move_planned_when_it_answers_ready_should_move_it_nothing_for_the_watch()
 {
    let (shard, _inbox) = coordinator_with_live_peers();
    let lost_at = shard.bus.monotonic_now();
    report_view(&shard, 0, 0, VIEW_OF_NODE_0);
    report_view(&shard, 1, 0, VIEW_OF_NODE_0);
    assert_eq!(lost_primaries(&shard), vec![SOURCE], "one entry per node");

    let before_loss = lost_at.checked_sub(PROBE_INTERVAL).unwrap();
    answer(&shard, SOURCE, before_loss, true);
    tick_at(&shard, lost_at + PROBE_INTERVAL).await;
    assert!(
        !backoff_of(&shard, SOURCE).blocks(lost_at + PROBE_INTERVAL),
        "an answer to a probe sent before the loss says nothing about it"
    );

    let answered_at = lost_at + PROBE_INTERVAL;
    answer(&shard, SOURCE, answered_at, true);
    tick_at(&shard, answered_at).await;

    let backoff = backoff_of(&shard, SOURCE);
    let watch_end = answered_at + MOVE_WATCH_INTERVAL;
    assert!(backoff.blocks(watch_end.checked_sub(PROBE_INTERVAL).unwrap()));
    assert!(!backoff.blocks(watch_end));
    assert_eq!(
        backoff.wait, MOVE_HOLD_INTERVAL,
        "one move first after the watch"
    );
    assert_eq!(lost_primaries(&shard), NONE);
    assert!(!backoff_of(&shard, 0).blocks(answered_at));
}

/// The moves to a node that the verdict holds back and that wait for a
/// capture or a target probe end with the verdict.
#[compio::test]
async fn given_moves_to_a_node_when_its_lost_primary_holds_it_back_should_drop_those_not_granted() {
    let (shard, _inbox) = coordinator_with_live_peers();
    let lost_at = shard.bus.monotonic_now();
    let answered_at = lost_at + PROBE_INTERVAL;
    let granted = IggyNamespace::new(1, 1, 2);
    {
        let streams = shard.plane.metadata().mux_stm.streams();
        let probe = probe_header(shard.plane.metadata().consensus.as_ref().unwrap(), NONCE);
        let mut state = shard.primary_rebalance.borrow_mut();
        for (partition, phase) in [(1, MovePhase::Capture), (2, MovePhase::Transfer)] {
            let namespace = IggyNamespace::new(1, 1, partition);
            state.pending.insert(
                namespace,
                PendingMove {
                    confirmed: 0,
                    plan: PartitionPrimaryTransfer {
                        namespace,
                        created_revision: streams
                            .created_revision_for_namespace(namespace)
                            .unwrap(),
                        configuration_epoch: 0,
                        view: PARTITION_VIEW,
                        target: SOURCE,
                    },
                    probe,
                    phase,
                    since: answered_at,
                    source_unready: false,
                },
            );
        }
    }
    report_view(&shard, 0, 0, VIEW_OF_NODE_0);

    answer(&shard, SOURCE, answered_at, true);
    tick_at(&shard, answered_at).await;

    assert!(backoff_of(&shard, SOURCE).blocks(answered_at));
    let state = shard.primary_rebalance.borrow();
    assert_eq!(
        state.pending.keys().copied().collect::<Vec<_>>(),
        vec![granted]
    );
}

/// A node that sheds its load or leaves hands its primaries off on purpose
/// and answers as not ready meanwhile.
#[compio::test]
async fn given_a_node_that_lost_a_primary_when_it_answers_not_ready_should_not_hold_it_back() {
    let (shard, _inbox) = coordinator_with_live_peers();
    let lost_at = shard.bus.monotonic_now();
    report_view(&shard, 0, 0, VIEW_OF_NODE_0);

    let shedding_at = lost_at + PROBE_INTERVAL;
    answer(&shard, SOURCE, shedding_at, false);
    tick_at(&shard, shedding_at).await;
    assert_eq!(lost_primaries(&shard), NONE);

    let recovered_at = lost_at + MOVE_HOLD_INTERVAL;
    answer(&shard, SOURCE, recovered_at, true);
    tick_at(&shard, recovered_at).await;
    assert!(!backoff_of(&shard, SOURCE).blocks(recovered_at));
}

/// A node that sheds its load gets one primary back first once it recovers,
/// unless it went silent meanwhile and returns like one that restarted.
#[compio::test]
async fn given_a_node_that_shed_its_primaries_when_it_answers_ready_again_should_get_one_move_first()
 {
    for silent in [false, true] {
        let (shard, _inbox) = coordinator_with_live_peers();
        let lost_at = shard.bus.monotonic_now();
        report_view(&shard, 0, 0, VIEW_OF_NODE_0);
        let shedding_at = lost_at + PROBE_INTERVAL;
        answer(&shard, SOURCE, shedding_at, false);
        tick_at(&shard, shedding_at).await;
        assert_eq!(
            backoff_of(&shard, SOURCE).wait,
            Duration::ZERO,
            "silent={silent}"
        );
        if silent {
            tick_at(&shard, shedding_at + PROBE_TIMEOUT + PROBE_INTERVAL).await;
        }

        let recovered_at = lost_at + MOVE_HOLD_INTERVAL;
        answer(&shard, SOURCE, recovered_at, true);
        tick_at(&shard, recovered_at).await;

        let backoff = backoff_of(&shard, SOURCE);
        assert!(!backoff.blocks(recovered_at), "silent={silent}");
        let expected = if silent {
            Duration::ZERO
        } else {
            MOVE_HOLD_INTERVAL
        };
        assert_eq!(backoff.wait, expected, "silent={silent}");
    }
}

/// The shards of this node can see a view change after a peer reported it,
/// so the coordinator judges its own node by the loss that they note.
#[compio::test]
async fn given_this_node_lost_a_primary_when_its_shard_notes_it_after_a_peer_report_should_move_it_nothing_for_the_watch()
 {
    let (shard, _inbox) = coordinator_with_live_peers();
    let namespace = IggyNamespace::new(1, 1, 0);
    let created_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    shard
        .plane
        .metadata()
        .observe_partition_views(&[PartitionPlacementView {
            namespace,
            created_revision,
            configuration_epoch: 0,
            view: VIEW_OF_NODE_0,
        }]);
    let reported_at = shard.bus.monotonic_now();
    report_view(&shard, 0, 0, VIEW_OF_NODE_0 + 1);
    tick_at(&shard, reported_at).await;
    assert!(!backoff_of(&shard, 0).blocks(reported_at));

    shard.note_primary_lost(namespace, VIEW_OF_NODE_0 + 1);
    let judged_at = reported_at + PROBE_INTERVAL;
    tick_at(&shard, judged_at).await;

    let backoff = backoff_of(&shard, 0);
    assert!(backoff.blocks(judged_at));
    assert!(!backoff.blocks(judged_at + MOVE_WATCH_INTERVAL));
    assert_eq!(backoff.wait, MOVE_HOLD_INTERVAL);
}

/// A loss while this node is overloaded is explained by the overload. Once it
/// recovers it gets one move first.
#[compio::test]
async fn given_this_node_overloaded_when_it_recovers_should_get_one_move_first() {
    let (shard, _inbox) = coordinator_with_live_peers();
    let overloaded_at = shard.bus.monotonic_now();
    set_overloaded(&shard, true);
    shard.note_primary_lost(IggyNamespace::new(1, 1, 0), VIEW_OF_NODE_0);
    tick_at(&shard, overloaded_at).await;
    assert_eq!(backoff_of(&shard, 0).wait, Duration::ZERO);

    set_overloaded(&shard, false);
    let recovered_at = overloaded_at + PROBE_INTERVAL;
    tick_at(&shard, recovered_at).await;

    let backoff = backoff_of(&shard, 0);
    assert!(!backoff.blocks(recovered_at));
    assert_eq!(backoff.wait, MOVE_HOLD_INTERVAL);
}

/// A node that was down or cut off returns like one that restarted.
#[compio::test]
async fn given_a_node_that_lost_a_primary_when_it_answers_no_probe_in_time_should_not_hold_it_back()
{
    let (shard, _inbox) = coordinator_with_live_peers();
    let lost_at = shard.bus.monotonic_now();
    report_view(&shard, 0, 0, VIEW_OF_NODE_0);

    let probed_at = lost_at + PROBE_INTERVAL;
    tick_at(&shard, probed_at).await;
    tick_at(&shard, probed_at + PROBE_TIMEOUT).await;
    assert_eq!(lost_primaries(&shard), vec![SOURCE]);
    let returned_at = probed_at + PROBE_TIMEOUT + PROBE_INTERVAL;
    tick_at(&shard, returned_at).await;
    assert_eq!(lost_primaries(&shard), NONE);

    answer(&shard, SOURCE, returned_at, true);
    tick_at(&shard, returned_at).await;
    assert!(!backoff_of(&shard, SOURCE).blocks(returned_at));
}

/// `SOURCE` answers the probe that waits for it, over the reply handler.
async fn answer_outstanding_probe(shard: &TestShard, ready: bool) {
    let nonce = shard.primary_rebalance.borrow().peers[usize::from(SOURCE)]
        .nonce
        .expect("a probe waits for its answer");
    let mut reply = probe_header(shard.plane.metadata().consensus.as_ref().unwrap(), nonce);
    reply.kind = PrimaryRebalanceKind::MetadataReply;
    reply.replica = SOURCE;
    reply.ready = u8::from(ready);
    shard.on_primary_rebalance(reply, Vec::new()).await;
}

/// The next probe waits until the one before it is answered or times out, so
/// the answer that judges the loss can come almost two timeouts after it.
#[compio::test]
async fn given_a_probe_sent_before_the_loss_when_both_answers_take_the_whole_timeout_should_still_hold_the_node_back()
 {
    const TICK: Duration = Duration::from_millis(10);
    let (shard, _inbox) = coordinator_with_live_peers();
    let start = shard.bus.monotonic_now();
    tick_at(&shard, start).await;
    let lost_at = start + TICK;
    shard.bus.now.set(Some(lost_at));
    report_view(&shard, 0, 0, VIEW_OF_NODE_0);

    shard.bus.now.set(Some(start + PROBE_TIMEOUT));
    answer_outstanding_probe(&shard, true).await;
    let probed_at = start + PROBE_TIMEOUT + TICK;
    tick_at(&shard, probed_at).await;
    let answered_at = probed_at + PROBE_TIMEOUT;
    tick_at(&shard, answered_at.checked_sub(TICK).unwrap()).await;
    assert_eq!(lost_primaries(&shard), vec![SOURCE]);
    shard.bus.now.set(Some(answered_at));
    answer_outstanding_probe(&shard, true).await;
    tick_at(&shard, answered_at + TICK).await;

    assert_eq!(lost_primaries(&shard), NONE);
    assert!(backoff_of(&shard, SOURCE).blocks(answered_at + TICK));
}

/// A probe that the bus refused asked the node nothing, so the next one that
/// leaves judges it. A node that no probe reaches returns like one that was cut
/// off.
#[compio::test]
async fn given_probes_the_bus_refuses_after_a_loss_when_judging_should_wait_for_one_that_leaves() {
    for link_returns in [false, true] {
        let (shard, _inbox) = coordinator_with_live_peers();
        let lost_at = shard.bus.monotonic_now();
        report_view(&shard, 0, 0, VIEW_OF_NODE_0);
        shard.bus.disconnected.set(true);
        for probe in 1..=3 {
            tick_at(&shard, lost_at + probe * PROBE_INTERVAL).await;
            assert_eq!(lost_primaries(&shard), vec![SOURCE]);
        }
        let probed_at = lost_at + 4 * PROBE_INTERVAL;
        shard.bus.disconnected.set(!link_returns);
        tick_at(&shard, probed_at).await;
        let answered_at = probed_at + PROBE_TIMEOUT;
        tick_at(
            &shard,
            answered_at.checked_sub(Duration::from_millis(10)).unwrap(),
        )
        .await;
        if link_returns {
            assert_eq!(lost_primaries(&shard), vec![SOURCE]);
            shard.bus.now.set(Some(answered_at));
            answer_outstanding_probe(&shard, true).await;
        }

        tick_at(&shard, answered_at).await;

        assert_eq!(lost_primaries(&shard), NONE, "link_returns={link_returns}");
        assert_eq!(
            backoff_of(&shard, SOURCE).blocks(answered_at),
            link_returns,
            "link_returns={link_returns}"
        );
    }
}

#[compio::test]
async fn given_a_node_that_answered_no_recent_probe_when_it_loses_a_primary_should_not_note_it() {
    let (shard, _inbox) = coordinator_with_primaries_on_source(PARTITIONS);
    let crashed_at = shard
        .bus
        .monotonic_now()
        .checked_sub(PROBE_TIMEOUT * 2)
        .unwrap();
    answer(&shard, SOURCE, crashed_at, true);

    report_view(&shard, 0, 0, VIEW_OF_NODE_0);

    assert_eq!(lost_primaries(&shard), NONE);
}

/// A coordinator did not see the grants of the one before it, so a view that
/// ended before its reports came round proves no loss.
#[compio::test]
async fn given_a_new_coordinator_when_a_primary_leaves_a_node_should_note_the_loss_only_after_its_reports_came_round()
 {
    let (shard, _inbox) = coordinator_with_live_peers();
    let view_since = shard.bus.monotonic_now();
    shard.primary_rebalance.borrow_mut().view_since = view_since;
    report_view(&shard, 0, 0, VIEW_OF_NODE_0);
    assert_eq!(lost_primaries(&shard), NONE);

    let came_round = view_since + report_stale_after(PARTITIONS);
    shard.bus.now.set(Some(came_round));
    answer(&shard, SOURCE, came_round, true);
    report_view(&shard, 1, 0, VIEW_OF_NODE_0);
    assert_eq!(lost_primaries(&shard), vec![SOURCE]);
}

#[compio::test]
async fn given_a_view_change_that_is_no_unplanned_loss_should_not_note_a_lost_primary() {
    for case in [
        "granted move",
        "watched move",
        "same primary",
        "new configuration",
        "older view",
    ] {
        let (shard, _inbox) = coordinator_with_live_peers();
        let namespace = IggyNamespace::new(1, 1, 0);
        let plan = PartitionPrimaryTransfer {
            namespace,
            created_revision: shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .created_revision_for_namespace(namespace)
                .unwrap(),
            configuration_epoch: 0,
            view: PARTITION_VIEW,
            target: 0,
        };
        let now = shard.bus.monotonic_now();
        let mut report = (0, VIEW_OF_NODE_0);
        match case {
            "granted move" => {
                shard.primary_rebalance.borrow_mut().grants.record(
                    CededView::from(&plan),
                    VIEW_OF_NODE_0,
                    now,
                    false,
                );
            }
            "watched move" => {
                shard.primary_rebalance.borrow_mut().moves.insert(
                    namespace,
                    MovedPrimary {
                        plan,
                        granted_at: now,
                        since: now,
                        source_unready: false,
                    },
                );
            }
            "same primary" => report.1 = PARTITION_VIEW + u32::from(REPLICAS),
            "new configuration" => report.0 = 1,
            "older view" => report.1 = PARTITION_VIEW - 1,
            _ => unreachable!(),
        }

        report_view(&shard, 0, report.0, report.1);

        assert_eq!(lost_primaries(&shard), NONE, "{case}");
    }
}

/// The views of a partition start again when it is created again or moves to
/// other voters, so a grant of an earlier history does not explain a loss.
#[compio::test]
async fn given_a_grant_of_another_history_when_a_partition_loses_its_primary_should_note_the_loss()
{
    for case in [
        "earlier incarnation",
        "another configuration",
        "earlier view",
        "other partition",
    ] {
        for watched in [false, true] {
            let (shard, _inbox) = coordinator_with_live_peers();
            let namespace = IggyNamespace::new(1, 1, 0);
            let created_revision = shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .created_revision_for_namespace(namespace)
                .unwrap();
            let mut plan = PartitionPrimaryTransfer {
                namespace,
                created_revision,
                configuration_epoch: 0,
                view: PARTITION_VIEW,
                target: 0,
            };
            match case {
                "earlier incarnation" => plan.created_revision -= 1,
                "another configuration" => plan.configuration_epoch += 1,
                "earlier view" => plan.view -= 1,
                "other partition" => plan.namespace = IggyNamespace::new(1, 1, 1),
                _ => unreachable!(),
            }
            let now = shard.bus.monotonic_now();
            {
                let mut state = shard.primary_rebalance.borrow_mut();
                if watched {
                    state.moves.insert(
                        plan.namespace,
                        MovedPrimary {
                            plan,
                            granted_at: now,
                            since: now,
                            source_unready: false,
                        },
                    );
                } else {
                    state
                        .grants
                        .record(CededView::from(&plan), VIEW_OF_NODE_0, now, false);
                }
            }

            report_view(&shard, 0, 0, VIEW_OF_NODE_0);

            assert_eq!(
                lost_primaries(&shard),
                vec![SOURCE],
                "{case}, watched={watched}"
            );
        }
    }
}

/// A transfer that timed out can be granted again while its first grant is
/// still in the log.
#[test]
fn given_a_view_granted_twice_when_a_grant_leaves_the_log_should_keep_the_other() {
    let granted_at = Instant::now();
    let granted_again_at = granted_at + TRANSFER_TIMEOUT + PROBE_INTERVAL;
    let plan = PartitionPrimaryTransfer {
        namespace: IggyNamespace::new(1, 1, 0),
        created_revision: CREATED_REVISION,
        configuration_epoch: 0,
        view: PARTITION_VIEW,
        target: TARGET,
    };
    let ceded = CededView::from(&plan);
    for forgotten in [false, true] {
        let mut grants = GrantLog::default();
        grants.record(ceded, PARTITION_VIEW + 1, granted_at, false);
        grants.record(ceded, PARTITION_VIEW + 1, granted_again_at, false);

        if forgotten {
            grants.forget(ceded);
        } else {
            grants.expire(granted_again_at + PROBE_TIMEOUT);
        }
        assert!(grants.contains(ceded), "forgotten={forgotten}");

        let last = if forgotten {
            granted_at
        } else {
            granted_again_at
        };
        grants.expire(last + TRANSFER_TIMEOUT + PROBE_TIMEOUT + PROBE_INTERVAL);
        assert!(!grants.contains(ceded), "forgotten={forgotten}");
    }
}

/// The coordinator grants the move of `namespace` from `SOURCE` to `target`
/// once the target confirms its probe.
async fn grant_move(shard: &TestShard, namespace: IggyNamespace, target: u8) {
    let created_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    let mut probe = probe_header(shard.plane.metadata().consensus.as_ref().unwrap(), NONCE);
    probe.kind = PrimaryRebalanceKind::PartitionProbe;
    probe.namespace = namespace.inner();
    probe.created_revision = created_revision;
    probe.partition_view = PARTITION_VIEW;
    probe.commit = COMMITTED;
    shard.primary_rebalance.borrow_mut().pending.insert(
        namespace,
        PendingMove {
            confirmed: 1 << SOURCE,
            plan: PartitionPrimaryTransfer {
                namespace,
                created_revision,
                configuration_epoch: 0,
                view: PARTITION_VIEW,
                target,
            },
            probe,
            phase: MovePhase::Probe,
            since: shard.bus.monotonic_now(),
            source_unready: false,
        },
    );
    let mut reply = probe;
    reply.kind = PrimaryRebalanceKind::PartitionReply;
    reply.replica = target;
    reply.ready = 1;
    shard.on_primary_rebalance(reply, Vec::new()).await;
    assert_eq!(
        shard.primary_rebalance.borrow().pending[&namespace].phase,
        MovePhase::Transfer,
        "the coordinator granted the move"
    );
}

/// A grant explains only the view change of its transfer. An election that
/// ends the granted view first lands below the view the transfer asks for, and
/// the source lost the primary as if no move had been planned.
#[compio::test]
async fn given_a_granted_move_when_an_election_ends_its_view_first_should_judge_the_source() {
    let (shard, _inbox) = coordinator_with_live_peers();
    grant_move(&shard, IggyNamespace::new(1, 1, 0), 0).await;
    let lost_at = shard.bus.monotonic_now();

    report_view(&shard, 0, 0, PARTITION_VIEW + 1);
    assert_eq!(lost_primaries(&shard), vec![SOURCE]);
    let answered_at = lost_at + PROBE_INTERVAL;
    answer(&shard, SOURCE, answered_at, true);
    tick_at(&shard, answered_at).await;

    assert!(backoff_of(&shard, SOURCE).blocks(answered_at));
    assert!(
        !backoff_of(&shard, 0).blocks(answered_at),
        "the target never got the primary"
    );
}

/// A node that sheds its load can report the view changes of its handoffs
/// only after it recovered. A loss soon after it last answered as not ready is
/// one of those, not one that it failed to hold.
#[compio::test]
async fn given_a_node_that_recovered_from_shedding_when_a_report_shows_a_handoff_late_should_not_hold_it_back()
 {
    const TICK: Duration = Duration::from_millis(10);
    let (shard, _inbox) = coordinator_with_live_peers();
    let shedding_at = shard.bus.monotonic_now();
    tick_at(&shard, shedding_at).await;
    answer_outstanding_probe(&shard, false).await;
    let recovered_at = shedding_at + PROBE_INTERVAL;
    tick_at(&shard, recovered_at).await;
    answer_outstanding_probe(&shard, true).await;

    let reported_at = recovered_at + PROBE_INTERVAL;
    shard.bus.now.set(Some(reported_at));
    report_view(&shard, 0, 0, VIEW_OF_NODE_0);
    assert_eq!(lost_primaries(&shard), vec![SOURCE]);
    let probed_at = reported_at + PROBE_INTERVAL;
    tick_at(&shard, probed_at).await;
    answer_outstanding_probe(&shard, true).await;
    let judged_at = probed_at + TICK;
    tick_at(&shard, judged_at).await;

    assert_eq!(lost_primaries(&shard), NONE);
    let state = shard.primary_rebalance.borrow();
    assert!(
        !state.backoffs[usize::from(SOURCE)].blocks(judged_at),
        "the node lost no primary that it meant to keep"
    );
    assert_eq!(
        state.move_allowances(judged_at)[usize::from(SOURCE)],
        1,
        "one move first"
    );
}

/// The coordinator moves primaries off a node that answers as not ready, as
/// off one that sheds its load. Those moves are planned, so no loss marks the
/// node, and it still gets one move first once it is ready again.
#[compio::test]
async fn given_moves_off_a_node_that_turned_not_ready_when_it_is_ready_again_should_get_one_move_first()
 {
    const TICK: Duration = Duration::from_millis(10);
    let (shard, _inbox) = coordinator_with_live_peers();
    let shedding_at = shard.bus.monotonic_now();
    tick_at(&shard, shedding_at).await;
    answer_outstanding_probe(&shard, false).await;
    grant_move(&shard, IggyNamespace::new(1, 1, 0), TARGET).await;
    report_view(&shard, 0, 0, PARTITION_VIEW + 1);
    assert_eq!(lost_primaries(&shard), NONE, "the coordinator moved it");

    let recovered_at = shedding_at + PROBE_INTERVAL;
    tick_at(&shard, recovered_at).await;
    answer_outstanding_probe(&shard, true).await;
    tick_at(&shard, recovered_at + TICK).await;

    let state = shard.primary_rebalance.borrow();
    assert!(
        state.eligible[usize::from(SOURCE)],
        "the node is ready again"
    );
    assert_eq!(
        state.move_allowances(recovered_at + TICK)[usize::from(SOURCE)],
        1,
        "one move first"
    );
}

/// The readiness of a node is kept by its metadata member. In a partition on
/// nodes 1 and 2, node 1 is the first member, which is node 0 among the
/// metadata members, so the grant must not read the readiness of node 0.
#[compio::test]
async fn given_a_move_off_a_not_ready_node_of_a_smaller_group_when_it_is_ready_again_should_get_one_move_first()
 {
    const TICK: Duration = Duration::from_millis(10);
    let (shard, _inbox) = coordinator_with_live_peers();
    let namespace = IggyNamespace::new(1, 2, 0);
    shard.plane.metadata().mux_stm.streams().seed_namespace_on(
        namespace,
        namespace.inner(),
        PARTITION_VIEW,
        iggy_common::Durability::Persisted,
        &[SOURCE, TARGET],
    );
    report_namespace_view(&shard, namespace, 0, PARTITION_VIEW);
    let shedding_at = shard.bus.monotonic_now();
    tick_at(&shard, shedding_at).await;
    answer_outstanding_probe(&shard, false).await;
    grant_move(&shard, namespace, TARGET).await;
    report_namespace_view(&shard, namespace, 0, PARTITION_VIEW + 1);
    assert_eq!(lost_primaries(&shard), NONE, "the coordinator moved it");

    let recovered_at = shedding_at + PROBE_INTERVAL;
    tick_at(&shard, recovered_at).await;
    answer_outstanding_probe(&shard, true).await;
    tick_at(&shard, recovered_at + TICK).await;

    let state = shard.primary_rebalance.borrow();
    assert!(state.eligible[usize::from(SOURCE)]);
    assert_eq!(
        state.move_allowances(recovered_at + TICK)[usize::from(SOURCE)],
        1,
        "one move first"
    );
}

/// A move off a node answers for load balance, not a shed, once the node is
/// ready again before the grant. The not-ready answer it has since cleared must
/// not pace its own moves as though it had shed this primary on purpose.
#[compio::test]
async fn given_a_move_off_a_node_that_recovered_before_the_grant_when_it_loses_the_primary_should_not_pace_its_moves()
 {
    const TICK: Duration = Duration::from_millis(10);
    let (shard, _inbox) = coordinator_with_live_peers();
    let shedding_at = shard.bus.monotonic_now();
    tick_at(&shard, shedding_at).await;
    answer_outstanding_probe(&shard, false).await;
    let recovered_at = shedding_at + PROBE_INTERVAL;
    tick_at(&shard, recovered_at).await;
    answer_outstanding_probe(&shard, true).await;

    grant_move(&shard, IggyNamespace::new(1, 1, 0), TARGET).await;
    report_view(&shard, 0, 0, PARTITION_VIEW + 1);
    assert_eq!(lost_primaries(&shard), NONE, "the coordinator moved it");

    let settled_at = recovered_at + TICK;
    tick_at(&shard, settled_at).await;

    let state = shard.primary_rebalance.borrow();
    assert!(
        state.eligible[usize::from(SOURCE)],
        "the source stayed ready"
    );
    assert_eq!(
        state.move_allowances(settled_at)[usize::from(SOURCE)],
        usize::MAX,
        "nothing paces the moves of a source that was ready at the grant"
    );
}

/// A node that restarted declines primaries while it loads its copies. It
/// lost none to a move, so nothing holds up the return of its primaries.
#[compio::test]
async fn given_a_node_that_turned_not_ready_and_lost_nothing_when_it_is_ready_again_should_not_pace_its_moves()
 {
    const TICK: Duration = Duration::from_millis(10);
    let (shard, _inbox) = coordinator_with_live_peers();
    let loading_at = shard.bus.monotonic_now();
    tick_at(&shard, loading_at).await;
    answer_outstanding_probe(&shard, false).await;

    let ready_at = loading_at + PROBE_INTERVAL;
    tick_at(&shard, ready_at).await;
    answer_outstanding_probe(&shard, true).await;
    tick_at(&shard, ready_at + TICK).await;

    let state = shard.primary_rebalance.borrow();
    assert!(state.eligible[usize::from(SOURCE)]);
    assert_eq!(
        state.move_allowances(ready_at + TICK)[usize::from(SOURCE)],
        usize::MAX
    );
}
