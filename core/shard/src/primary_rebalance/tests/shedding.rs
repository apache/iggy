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

use super::handoffs::{
    answer_heartbeats, insert_led_partition, insert_partition, reply_to_heartbeat, send_heartbeats,
    transfer_to_target,
};
use super::*;
use crate::primary_rebalance::shedding::SHED_GRANT_TIMEOUT;
use crate::primary_rebalance::takers::GRANT_HEARTBEAT_RETRY;
use consensus::VsrAction;
use server_common::tracing_capture::logged_events_while;

/// Mark the pump of this shard overloaded, or recovered.
pub(super) fn set_overloaded(shard: &TestShard, overloaded: bool) {
    let _: i64 = shard.senders[usize::from(shard.id)]
        .placement()
        .pump_overloaded
        .set(i64::from(overloaded));
}

fn transfers_pending(shard: &TestShard, namespaces: &[IggyNamespace]) -> usize {
    let partitions = shard.plane.partitions();
    namespaces
        .iter()
        .filter(|namespace| {
            partitions
                .get_by_ns(namespace)
                .is_some_and(IggyPartition::primary_transfer_pending)
        })
        .count()
}

fn shedding(shard: &TestShard) -> bool {
    matches!(
        *shard.primary_handoff.pass.borrow(),
        PrimaryHandoff::Walking { shedding: true, .. }
    )
}

#[test]
fn given_an_overloaded_node_when_it_leads_partitions_should_hand_them_off_without_leaving() {
    let (shard, _inbox) = owner();
    let namespaces = [IggyNamespace::new(1, 1, 0), IggyNamespace::new(1, 1, 1)];
    for namespace in namespaces {
        insert_led_partition(&shard, namespace);
    }

    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();

    assert_eq!(transfers_pending(&shard, &namespaces), namespaces.len());
    assert!(!shard.is_leaving());
    assert!(shard.node_handoff_state().refuses_handoffs());
}

/// A transfer would cut short the drain of a move and send its staging back
/// to the start. A node that leaves still hands the partition off, or it
/// would lead it until the move ends, which a stalled move never does.
#[test]
fn given_a_partition_whose_replicas_move_when_handing_off_should_keep_it_only_while_shedding() {
    for overloaded in [true, false] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        let streams = shard.plane.metadata().mux_stm.streams();
        streams.seed_namespace_on(
            namespace,
            namespace.inner(),
            0,
            iggy_common::Durability::Persisted,
            &[0, SOURCE],
        );
        streams.seed_partition_move(namespace, 0b111, &[0, TARGET], 10);
        insert_led_partition(&shard, namespace);

        if overloaded {
            set_overloaded(&shard, true);
            shard.tick_primary_shedding();
        } else {
            shard.begin_primary_handoff();
        }
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
        shard.tick_primary_handoff();

        assert_eq!(
            transfers_pending(&shard, &[namespace]),
            usize::from(!overloaded),
            "overloaded={overloaded}"
        );
    }
}

/// A grant waits its turn behind others in the queue. A replica move that
/// starts meanwhile would send the move's staging back to the start, so the
/// grant lapses with the move rather than cutting it short.
#[test]
fn given_a_granted_transfer_when_its_partition_starts_a_replica_move_should_not_begin_it() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    let streams = shard.plane.metadata().mux_stm.streams();
    streams.seed_namespace_on(
        namespace,
        namespace.inner(),
        0,
        iggy_common::Durability::Persisted,
        &[0, SOURCE],
    );
    streams.seed_partition_move(namespace, 0b111, &[0, TARGET], 10);
    insert_led_partition(&shard, namespace);

    let request = transfer_to_target(&shard, namespace);
    shard.on_granted_transfer(namespace, request);
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_granted_transfers();

    assert_eq!(
        transfers_pending(&shard, &[namespace]),
        0,
        "a grant does not cut a replica move short"
    );
}

#[test]
fn given_four_voters_when_shedding_should_require_a_view_change_quorum() {
    const VOTERS: u8 = 4;
    const OFFLINE: u8 = 3;
    for (backups, offline, expected) in [
        (&[TARGET][..], (1 << OFFLINE) | (1 << SOURCE), 0),
        (&[SOURCE, TARGET][..], 1 << OFFLINE, 1),
    ] {
        let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        shard.bus.links_down.set(offline);
        set_overloaded(&shard, true);
        shard.tick_primary_shedding();
        answer_heartbeats(&shard, backups, 0);
        shard.tick_primary_handoff();
        assert_eq!(
            transfers_pending(&shard, &[namespace]),
            expected,
            "backups {backups:?}"
        );
    }
}

/// The voters a handoff needs can fall while its grant waits for pending work
/// to drain. The source rechecks the view change quorum and the target before
/// it hands leadership away, so it keeps a partition no remaining voter could
/// take over, instead of leaving it without a primary. A node that leaves
/// gives its partitions away regardless.
#[compio::test]
async fn given_a_grant_when_a_voter_falls_before_it_applies_should_keep_the_partition() {
    const VOTERS: u8 = 4;
    const LAST: u8 = VOTERS - 1;
    for (offline, target, shedding, leaving, hands_off, case) in [
        (
            1 << LAST,
            SOURCE,
            true,
            false,
            true,
            "a view change quorum still answers",
        ),
        (
            (1 << LAST) | (1 << TARGET),
            SOURCE,
            true,
            false,
            false,
            "too few voters remain to finish the view change",
        ),
        (1 << LAST, LAST, true, false, false, "the target went away"),
        (
            1 << LAST,
            SOURCE,
            false,
            false,
            true,
            "a grant of the coordinator with a view change quorum",
        ),
        (
            (1 << LAST) | (1 << TARGET),
            SOURCE,
            false,
            false,
            false,
            "a grant of the coordinator with too few voters",
        ),
        (
            1 << LAST,
            LAST,
            false,
            false,
            false,
            "a grant of the coordinator whose target went away",
        ),
        (
            (1 << LAST) | (1 << TARGET),
            SOURCE,
            false,
            true,
            true,
            "a grant of a node that leaves",
        ),
    ] {
        let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        if shedding {
            set_overloaded(&shard, true);
            shard.tick_primary_shedding();
        }
        if leaving {
            shard.begin_primary_handoff();
        }
        let request = grant(&shard, namespace, target, shedding);
        answer_heartbeats(&shard, &[SOURCE, TARGET, LAST], 0);
        shard.bus.links_down.set(offline);

        let status = apply(&shard, namespace, request).await;

        let expected = if hands_off {
            Status::ViewChange
        } else {
            Status::Normal
        };
        assert_eq!(status, expected, "{case}");
    }
}

/// While its pass walks, an overloaded primary rechecks the voters the pass
/// counts on: those whose latest heartbeat answer takes the partition. Voters
/// that turned it down since, or a target that did, make it keep the partition.
#[compio::test]
async fn given_a_shedding_pass_when_voters_turn_the_handoff_down_before_the_grant_applies_should_keep_the_partition()
 {
    const VOTERS: u8 = 4;
    const LAST: u8 = VOTERS - 1;
    for (refusing, hands_off) in [
        (&[][..], true),
        (&[TARGET, LAST][..], false),
        (&[SOURCE][..], false),
    ] {
        let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        set_overloaded(&shard, true);
        shard.tick_primary_shedding();
        let request = grant(&shard, namespace, SOURCE, true);
        answer_heartbeats(&shard, &[SOURCE, TARGET, LAST], 0);
        answer_heartbeats(&shard, refusing, CommitReplyEntry::LEAVING);

        let status = apply(&shard, namespace, request).await;

        let expected = if hands_off {
            Status::ViewChange
        } else {
            Status::Normal
        };
        assert_eq!(status, expected, "refusing {refusing:?}");
    }
}

/// A voter that restarts reconnects before the partition registers its new
/// life, and that life cannot vote until then. Each heartbeat notes the link
/// it left over, so a reply of the old life does not count the new one as a
/// voter, whether it arrived before the restart or was still on its way, and
/// whether or not the pass saw the link down. The next reply of the new life
/// counts.
#[compio::test]
async fn given_a_handoff_when_a_voter_restarts_before_the_grant_applies_should_count_only_its_new_answers()
 {
    const VOTERS: u8 = 4;
    const LAST: u8 = VOTERS - 1;
    for (shed, in_flight) in [(true, false), (true, true), (false, false), (false, true)] {
        let case = format!("shedding {shed}, reply in flight {in_flight}");
        let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        if shed {
            set_overloaded(&shard, true);
            shard.tick_primary_shedding();
        }
        // A grant of the coordinator counts the answers since it arrived. The
        // pass makes its grant once the answers it waits for arrived.
        let granted = (!shed).then(|| grant(&shard, namespace, SOURCE, false));
        shard.bus.links_down.set(1 << LAST);
        answer_heartbeats(&shard, &[SOURCE], 0);
        if in_flight {
            let heartbeat = send_heartbeats(&shard, TARGET);
            shard.bus.restart_link(TARGET);
            reply_to_heartbeat(&shard, TARGET, heartbeat, 0);
        } else {
            answer_heartbeats(&shard, &[TARGET], 0);
            shard.bus.restart_link(TARGET);
        }
        if shed {
            shard.tick_primary_handoff();
            assert_eq!(
                transfers_pending(&shard, &[namespace]),
                0,
                "the pass waits for a voter: {case}"
            );
        }
        let request = granted.unwrap_or_else(|| grant(&shard, namespace, SOURCE, true));
        assert_eq!(
            apply(&shard, namespace, request).await,
            Status::Normal,
            "the restarted voter answered nothing since: {case}"
        );

        answer_heartbeats(&shard, &[TARGET], 0);
        assert_eq!(
            apply(&shard, namespace, request).await,
            Status::ViewChange,
            "the new life of the voter takes the partition: {case}"
        );
    }
}

/// A node that recovers while a shed grant drains ends its pass, and with it
/// the answers that grant was chosen by. It can lead the partition again, so
/// it keeps it, whatever its target answered last, also when the grant
/// applies before the next tick of this shard ends the pass. A grant of the
/// coordinator still moves the partition.
#[compio::test]
async fn given_a_shed_grant_when_the_node_recovers_before_it_applies_should_keep_the_partition() {
    for (refusing, target, shed, recovery_seen, hands_off, case) in [
        (
            &[SOURCE][..],
            SOURCE,
            true,
            true,
            false,
            "the target turned it down",
        ),
        (
            &[][..],
            SOURCE,
            true,
            true,
            false,
            "every voter still takes it",
        ),
        (
            &[][..],
            SOURCE,
            true,
            false,
            false,
            "another shard recovered before the next tick of this one",
        ),
        (
            &[SOURCE][..],
            TARGET,
            false,
            true,
            true,
            "a grant of the coordinator",
        ),
    ] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        set_overloaded(&shard, true);
        shard.tick_primary_shedding();
        let request = grant(&shard, namespace, target, shed);
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
        answer_heartbeats(&shard, refusing, CommitReplyEntry::LEAVING);

        set_overloaded(&shard, false);
        if !recovery_seen {
            assert!(shedding(&shard), "{case}");
        }
        if recovery_seen {
            shard.tick_primary_shedding();
            assert!(!shedding(&shard), "{case}");
        }

        let status = apply(&shard, namespace, request).await;

        let expected = if hands_off {
            Status::ViewChange
        } else {
            Status::Normal
        };
        assert_eq!(status, expected, "{case}");
    }
}

/// A grant to hand the partition of `namespace` to `target`: one that the
/// shedding pass in progress made, or one of the coordinator that just
/// arrived.
fn grant(
    shard: &TestShard,
    namespace: IggyNamespace,
    target: u8,
    shedding: bool,
) -> PreparedPrimaryTransfer {
    let now = shard.bus.monotonic_now();
    shard.bus.now.set(Some(now));
    let created_revision = shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .unwrap()
        .created_revision();
    let request = PreparedPrimaryTransfer {
        created_revision,
        configuration_epoch: 0,
        expected_view: 0,
        target,
        expires_at: now + GRANT_TIMEOUT,
        origin: if shedding {
            PrimaryTransferOrigin::Overload
        } else {
            PrimaryTransferOrigin::Coordinator
        },
    };
    if !shedding {
        shard.on_granted_transfer(namespace, request);
    } else if let PrimaryHandoff::Walking {
        shedding: true,
        handed_off,
        ..
    } = &mut *shard.primary_handoff.pass.borrow_mut()
    {
        handed_off.push((namespace, request));
    }
    request
}

/// Apply `request` to the partition of `namespace`, and return the status of
/// its group after.
async fn apply(
    shard: &TestShard,
    namespace: IggyNamespace,
    request: PreparedPrimaryTransfer,
) -> Status {
    // The view change a granted transfer starts sends frames this bus does not
    // record. The reachability of each voter is read from `links_down`, not the
    // connection, so the recheck still sees each loss.
    shard.bus.disconnected.set(true);
    shard.apply_primary_transfer(namespace, request).await;
    shard.bus.disconnected.set(false);
    shard
        .plane
        .partitions()
        .get_by_ns(&namespace)
        .unwrap()
        .consensus()
        .status()
}

/// A source that keeps its partition names the origin of the transfer as
/// the log of a started move does.
#[compio::test]
async fn given_a_grant_when_the_source_keeps_its_partition_should_log_its_origin_in_lowercase() {
    for (shedding, origin) in [(true, "overload"), (false, "coordinator")] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        if shedding {
            set_overloaded(&shard, true);
            shard.tick_primary_shedding();
        }
        // No answer confirms the target, so the source keeps the partition.
        let request = grant(&shard, namespace, SOURCE, shedding);

        let ((), events) =
            logged_events_while(shard.apply_primary_transfer(namespace, request)).await;

        let logged: Vec<_> = events
            .iter()
            .filter_map(|event| event.field("origin"))
            .collect();
        assert_eq!(logged, [origin]);
    }
}

/// A shed grant belongs to the pass that made it. After the node recovered
/// and a second overload began another pass, the answers of that pass do not
/// move the partition by the old grant.
#[compio::test]
async fn given_a_shed_grant_of_an_ended_pass_when_a_new_pass_walks_should_keep_the_partition() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    let old = grant(&shard, namespace, SOURCE, true);
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);

    set_overloaded(&shard, false);
    shard.tick_primary_shedding();
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    assert!(shedding(&shard));
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);

    assert_eq!(apply(&shard, namespace, old).await, Status::Normal);
    let current = grant(&shard, namespace, SOURCE, true);
    assert_eq!(apply(&shard, namespace, current).await, Status::ViewChange);
}

/// A grant of the coordinator starts its drain only once answers to a
/// heartbeat sent since it arrived show the target and a view change quorum.
/// Answers from before do not count, and a grant that expires waiting starts
/// nothing.
#[test]
fn given_a_grant_of_the_coordinator_when_fresh_answers_confirm_it_should_start_the_drain() {
    const VOTERS: u8 = 4;
    const LAST: u8 = VOTERS - 1;
    for (answering, expired, drains, case) in [
        (&[SOURCE, TARGET][..], false, true, "a view change quorum"),
        (&[SOURCE][..], false, false, "the target alone"),
        (&[TARGET][..], false, false, "too few voters"),
        (
            &[SOURCE, TARGET][..],
            true,
            false,
            "after the grant expired",
        ),
    ] {
        let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        shard.bus.links_down.set(1 << LAST);
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
        let request = grant(&shard, namespace, SOURCE, false);
        shard.tick_granted_transfers();
        assert_eq!(
            transfers_pending(&shard, &[namespace]),
            0,
            "answers from before the grant: {case}"
        );

        if expired {
            shard.bus.now.set(Some(request.expires_at));
        }
        answer_heartbeats(&shard, answering, 0);
        shard.tick_granted_transfers();

        assert_eq!(
            transfers_pending(&shard, &[namespace]),
            usize::from(drains),
            "{case}"
        );
    }
}

/// The probes of a move judged that its target can lead, and that its
/// witnesses can vote, in the view that elects the target. A heartbeat answer
/// judges a vote by the current view, so for a grant of the coordinator a
/// vote in a later view turns nobody down, and a witness that declines to
/// lead still votes. A target that declines to lead, or a voter that recovers
/// its storage or cannot confirm its copy, still turns the grant down, both
/// before the drain and when the source rechecks after it.
#[compio::test]
async fn given_a_grant_of_the_coordinator_when_a_voter_declines_to_lead_or_voted_later_should_judge_it_as_its_probe_did()
 {
    for (target_flags, witness_flags, takes, case) in [
        (0, 0, true, "both take the partition"),
        (
            0,
            CommitReplyEntry::LEAVING,
            true,
            "the witness declines to lead",
        ),
        (
            0,
            CommitReplyEntry::ACKS_FENCED,
            true,
            "the witness voted in a later view",
        ),
        (
            CommitReplyEntry::ACKS_FENCED,
            0,
            true,
            "the target voted in a later view",
        ),
        (
            CommitReplyEntry::LEAVING,
            0,
            false,
            "the target declines to lead",
        ),
        (
            0,
            CommitReplyEntry::COPY_UNAVAILABLE | CommitReplyEntry::LEAVING,
            false,
            "the witness cannot confirm its copy",
        ),
        (
            0,
            CommitReplyEntry::STORAGE_RECOVERING,
            false,
            "the witness recovers its storage",
        ),
    ] {
        let (shard, _inbox, namespace, _request) = answered_grant(target_flags, witness_flags);
        shard.tick_granted_transfers();
        assert_eq!(
            transfers_pending(&shard, &[namespace]),
            usize::from(takes),
            "the drain: {case}"
        );

        let (shard, _inbox, namespace, request) = answered_grant(target_flags, witness_flags);
        let expected = if takes {
            Status::ViewChange
        } else {
            Status::Normal
        };
        assert_eq!(
            apply(&shard, namespace, request).await,
            expected,
            "the recheck: {case}"
        );
    }
}

/// A shard, and its inbox, of a node that leads a partition of four voters
/// while the last one is down, with a grant of the coordinator to hand it to
/// `SOURCE`. `SOURCE` answered a heartbeat since with `target_flags`, and
/// `TARGET`, the one witness that a view change quorum needs, with
/// `witness_flags`.
fn answered_grant(
    target_flags: u8,
    witness_flags: u8,
) -> (
    TestShard,
    Receiver<ShardFrame>,
    IggyNamespace,
    PreparedPrimaryTransfer,
) {
    const VOTERS: u8 = 4;
    const LAST: u8 = VOTERS - 1;
    let (shard, inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    shard.bus.links_down.set(1 << LAST);
    let request = grant(&shard, namespace, SOURCE, false);
    answer_heartbeats(&shard, &[SOURCE], target_flags);
    answer_heartbeats(&shard, &[TARGET], witness_flags);
    (shard, inbox, namespace, request)
}

/// The capture of a move comes before its grant, so the answers to the
/// heartbeats sent since then let the grant start its drain on arrival. A
/// voter that restarted after its answer counts only by a newer one.
#[test]
fn given_a_captured_move_when_answers_came_before_its_grant_should_start_the_drain_on_arrival() {
    const VOTERS: u8 = 4;
    const LAST: u8 = VOTERS - 1;
    for (captured, restarted, drains, case) in [
        (true, false, true, "answers since the capture"),
        (false, false, false, "answers from before the capture"),
        (true, true, false, "the target restarted since"),
    ] {
        let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        shard.bus.links_down.set(1 << LAST);
        if captured {
            let partitions = shard.plane.partitions();
            let partition = partitions.get_by_ns(&namespace).unwrap();
            shard.expect_grant(namespace, partition.consensus());
        }
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
        if !captured {
            let partitions = shard.plane.partitions();
            let partition = partitions.get_by_ns(&namespace).unwrap();
            shard.expect_grant(namespace, partition.consensus());
        }
        if restarted {
            shard.bus.restart_link(SOURCE);
        }

        let _ = grant(&shard, namespace, SOURCE, false);

        assert_eq!(
            transfers_pending(&shard, &[namespace]),
            usize::from(drains),
            "{case}"
        );
    }
}

/// A full link can drop a heartbeat or its answer, and an idle partition
/// sends its next heartbeat only about when the grant expires. While answers
/// do not confirm a grant of the coordinator, its partition sends another
/// heartbeat every `GRANT_HEARTBEAT_RETRY`, so the grant starts its drain once
/// the answers to a later heartbeat arrive.
#[test]
fn given_a_grant_of_the_coordinator_when_its_heartbeat_goes_unanswered_should_send_another() {
    const VOTERS: u8 = 4;
    const LAST: u8 = VOTERS - 1;
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    shard.bus.links_down.set(1 << LAST);
    let request = grant(&shard, namespace, SOURCE, false);
    assert!(
        sends_heartbeat(&shard, namespace),
        "a grant without a capture asks for a heartbeat on arrival"
    );

    send_to_sleep(&shard, &[namespace]);
    shard.tick_granted_transfers();
    assert_eq!(asleep(&shard), [namespace]);
    assert!(
        !sends_heartbeat(&shard, namespace),
        "no other heartbeat before the retry interval passed"
    );

    shard
        .bus
        .now
        .set(Some(shard.bus.monotonic_now() + GRANT_HEARTBEAT_RETRY));
    send_to_sleep(&shard, &[namespace]);
    shard.tick_granted_transfers();
    assert!(
        asleep(&shard).is_empty(),
        "the retry wakes the partition, so its heartbeat leaves on the next tick"
    );
    assert!(
        sends_heartbeat(&shard, namespace),
        "another heartbeat once the retry interval passed"
    );

    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_granted_transfers();
    assert!(shard.bus.monotonic_now() < request.expires_at);
    assert_eq!(transfers_pending(&shard, &[namespace]), 1);
}

/// Whether the partition of `namespace` sends a heartbeat on a tick off the
/// heartbeat grid, which only a heartbeat that a caller asked for does.
fn sends_heartbeat(shard: &TestShard, namespace: IggyNamespace) -> bool {
    let partitions = shard.plane.partitions();
    let consensus = partitions.get_by_ns(&namespace).unwrap().consensus();
    consensus
        .tick_with_grid(PlaneKind::Partitions, false, false, false)
        .iter()
        .any(|action| matches!(action, VsrAction::SendCommit { target: None, .. }))
}

/// A node that leaves hands its primaries off, but a move that drains without
/// end would keep one. A deadline bounds that wait so the node still leaves.
#[test]
fn given_a_leaving_node_when_a_stalled_move_refuses_a_handoff_should_still_shut_down() {
    let (shard, _inbox) = owner();
    let start = shard.bus.monotonic_now();
    shard.bus.now.set(Some(start));
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    {
        let partitions = shard.plane.partitions();
        partitions
            .get_mut_by_ns(&namespace)
            .unwrap()
            .begin_handover_drain(start + Duration::from_secs(600));
    }

    shard.begin_primary_handoff();
    shard.tick_primary_handoff();
    assert!(
        shard.primary_handoff_pending(),
        "the move still drains, so the pass waits"
    );

    shard
        .bus
        .now
        .set(Some(start + SHED_GRANT_TIMEOUT + Duration::from_millis(1)));
    shard.tick_primary_handoff();
    assert!(
        !shard.primary_handoff_pending(),
        "past the deadline the stalled move no longer holds the leaving node"
    );
}

#[test]
fn given_an_overloaded_node_when_its_drain_outlasts_the_grant_of_a_node_that_leaves_should_keep_waiting()
 {
    let (shard, _inbox) = owner();
    let start = shard.bus.monotonic_now();
    shard.bus.now.set(Some(start));
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    assert_eq!(transfers_pending(&shard, &[namespace]), 1);

    shard
        .bus
        .now
        .set(Some(start + 2 * GRANT_TIMEOUT + Duration::from_millis(500)));
    shard.tick_primary_handoff();

    assert!(shedding(&shard));
    assert_eq!(transfers_pending(&shard, &[namespace]), 1);
}

/// A partition that drains the handoff of an overload refuses a grant, so its
/// answer to the capture of a coordinator's move is not ready.
#[compio::test]
async fn given_a_source_draining_a_handoff_when_the_coordinator_captures_its_partition_should_answer_not_ready()
 {
    let (source, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&source, namespace);
    let consensus = source.plane.metadata().consensus.as_ref().unwrap();
    let mut capture = probe_header(consensus, NONCE);
    capture.kind = PrimaryRebalanceKind::SourceProbe;
    capture.replica = TARGET;
    capture.namespace = namespace.inner();
    capture.created_revision = source
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    capture.partition_view = 0;
    set_overloaded(&source, true);
    source.tick_primary_shedding();
    answer_heartbeats(&source, &[SOURCE, TARGET], 0);
    source.tick_primary_handoff();
    assert_eq!(transfers_pending(&source, &[namespace]), 1);

    source
        .on_local_rebalance(LocalRebalance::Capture(capture))
        .await;

    let (coordinator, reply) = *source.bus.sent.borrow().last().unwrap();
    assert_eq!(
        (coordinator, reply.kind),
        (TARGET, PrimaryRebalanceKind::SourceReply)
    );
    assert_eq!(reply.ready, 0, "the partition would refuse the grant");
}

/// The partitions of this shard that the next tick skips.
fn asleep(shard: &TestShard) -> Vec<IggyNamespace> {
    let partitions = shard.plane.partitions();
    (0..partitions.slot_count())
        .filter_map(|slot| partitions.sleeper(slot, partitions.tick_clock().now()))
        .map(|sleeper| sleeper.namespace)
        .collect()
}

pub(super) fn send_to_sleep(shard: &TestShard, namespaces: &[IggyNamespace]) {
    let deadline = partitions::WakeAt {
        tick: u64::MAX,
        micros: u64::MAX,
    };
    for namespace in namespaces {
        shard.plane.partitions().settle(namespace, Some(deadline));
    }
}

#[test]
fn given_quiet_partitions_when_an_overloaded_node_hands_off_should_wake_only_those_it_gives_up() {
    const SOURCE_VIEW: u32 = 1;
    let (shard, _inbox) = owner();
    let led = IggyNamespace::new(1, 1, 0);
    let followed = IggyNamespace::new(1, 1, 1);
    insert_led_partition(&shard, led);
    insert_partition(&shard, followed, SOURCE_VIEW);
    set_overloaded(&shard, true);

    send_to_sleep(&shard, &[led, followed]);
    shard.tick_primary_shedding();
    assert!(shedding(&shard));
    shard.tick_primary_handoff();
    assert_eq!(
        asleep(&shard),
        [led, followed],
        "the pass waits for heartbeat answers"
    );

    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    send_to_sleep(&shard, &[led, followed]);
    shard.tick_primary_handoff();
    assert_eq!(asleep(&shard), [followed]);

    send_to_sleep(&shard, &[led]);
    shard.tick_primary_handoff();
    assert_eq!(
        asleep(&shard),
        [led, followed],
        "the pass waits for the view change"
    );
    assert_eq!(transfers_pending(&shard, &[led]), 1);
}

#[test]
fn given_a_healthy_node_when_it_leads_partitions_should_keep_them() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);

    shard.tick_primary_shedding();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();

    assert_eq!(transfers_pending(&shard, &[namespace]), 0);
    assert!(!shard.primary_handoff_pending());
    assert!(!shard.node_handoff_state().refuses_handoffs());
}

#[test]
fn given_a_shedding_pass_when_the_node_recovers_should_stop_it_and_lead_again() {
    let (shard, _inbox) = owner();
    insert_led_partition(&shard, IggyNamespace::new(1, 1, 0));
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    assert!(shedding(&shard));

    set_overloaded(&shard, false);
    shard.tick_primary_shedding();

    assert!(matches!(
        *shard.primary_handoff.pass.borrow(),
        PrimaryHandoff::Off
    ));
    assert!(shard.may_lead_partitions());
}

#[test]
fn given_a_shedding_pass_when_the_node_begins_to_leave_should_turn_into_the_pass_of_a_node_that_leaves()
 {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    assert_eq!(transfers_pending(&shard, &[namespace]), 1);

    shard.begin_primary_handoff();

    assert!(shard.is_leaving());
    assert!(shard.primary_handoff_pending());
    let handoff = shard.primary_handoff.pass.borrow();
    let PrimaryHandoff::Walking {
        shedding: false,
        handed_off,
        ..
    } = &*handoff
    else {
        panic!("not the pass of a node that leaves: {handoff:?}");
    };
    assert_eq!(
        handed_off
            .iter()
            .map(|(handed, _)| *handed)
            .collect::<Vec<_>>(),
        [namespace],
        "the pass still waits for the handoff the overload started"
    );
}

/// A node that recovered leads its partitions again, so the drain of a
/// handoff it started while overloaded would refuse requests for nothing.
#[test]
fn given_a_handoff_of_an_overloaded_node_when_the_node_recovers_should_end_its_drain() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    assert_eq!(transfers_pending(&shard, &[namespace]), 1);

    set_overloaded(&shard, false);
    shard.tick_primary_shedding();

    assert!(!shedding(&shard));
    assert_eq!(transfers_pending(&shard, &[namespace]), 0);
}

/// The coordinator can grant a transfer once the drain of a handoff ended,
/// and the recovery of the node leaves that one to its own drain.
#[compio::test]
async fn given_a_grant_after_a_handoff_ended_when_the_node_recovers_should_keep_the_grant() {
    let (shard, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_primary_handoff();
    assert_eq!(transfers_pending(&shard, &[namespace]), 1);
    let expired = shard.bus.monotonic_now() + SHED_GRANT_TIMEOUT;
    shard.bus.now.set(Some(expired));
    let partitions = shard.plane.partitions();
    let partition = partitions.get_mut_by_ns(&namespace).unwrap();
    let step = partition.resume_io(partitions.config()).await;
    assert!(!matches!(
        step,
        partitions::PartitionIoStep::PrimaryTransfer(_)
    ));
    assert_eq!(transfers_pending(&shard, &[namespace]), 0);
    let request = transfer_to_target(&shard, namespace);
    shard
        .on_local_rebalance(LocalRebalance::Transfer { namespace, request })
        .await;
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
    shard.tick_granted_transfers();
    assert_eq!(transfers_pending(&shard, &[namespace]), 1);

    set_overloaded(&shard, false);
    shard.tick_primary_shedding();

    assert_eq!(transfers_pending(&shard, &[namespace]), 1);
}

#[test]
fn given_an_overloaded_node_when_an_election_gives_it_a_partition_should_hand_it_off_on_the_next_pass()
 {
    let (shard, _inbox) = owner();
    let start = shard.bus.monotonic_now();
    shard.bus.now.set(Some(start));
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    assert!(matches!(
        *shard.primary_handoff.pass.borrow(),
        PrimaryHandoff::Shed { .. }
    ));

    insert_led_partition(&shard, IggyNamespace::new(1, 1, 0));
    shard.bus.now.set(Some(start + SHED_PASS_INTERVAL / 2));
    shard.tick_primary_shedding();
    assert!(!shedding(&shard), "the next pass waits for its interval");

    shard.bus.now.set(Some(start + SHED_PASS_INTERVAL));
    shard.tick_primary_shedding();
    assert!(shedding(&shard));
}

#[test]
fn given_a_node_that_leaves_when_it_turns_overloaded_should_keep_its_own_pass() {
    let (shard, _inbox) = owner();
    insert_led_partition(&shard, IggyNamespace::new(1, 1, 0));
    shard.begin_primary_handoff();

    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    set_overloaded(&shard, false);
    shard.tick_primary_shedding();

    assert!(shard.is_leaving());
    assert!(shard.primary_handoff_pending());
}

#[test]
fn given_an_overloaded_peer_shard_when_this_shard_leads_should_hand_off_too() {
    let (mut shard, _inbox) = owner();
    let (senders, _inboxes, _reply_inboxes) = shard_mesh_channels(2, 1, 1);
    shard.attach_senders(senders);
    insert_led_partition(&shard, IggyNamespace::new(1, 1, 0));

    let _: i64 = shard.senders[1].placement().pump_overloaded.set(1);
    shard.tick_primary_shedding();

    assert!(shedding(&shard));
}

#[compio::test]
async fn given_an_overloaded_coordinator_when_one_peer_declines_should_keep_the_local_follower() {
    let (shard, _inbox) = owner();
    let _ = arm(&shard, MovePhase::Capture);
    let now = shard.bus.monotonic_now();
    {
        let mut state = shard.primary_rebalance.borrow_mut();
        for peer in &mut state.peers {
            peer.heard = true;
            peer.live_at = Some(now);
        }
        state.peers[usize::from(TARGET)].ready_at = None;
    }
    set_overloaded(&shard, true);
    shard.tick_primary_rebalance().await;
    let state = shard.primary_rebalance.borrow();
    assert!(state.readiness_known);
    assert_eq!(state.eligible, [false, true, false]);
    assert!(state.local_follower);
    drop(state);

    shard.begin_primary_handoff();
    let leaving = shard.primary_rebalance.borrow();
    assert_eq!(leaving.eligible, [false, true, false]);
    assert!(!leaving.local_follower);
}

/// An overloaded node takes no primary: the coordinator counts itself out, a
/// peer answers the metadata probe as not ready, and a partition refuses its
/// probe. It still gives a partition up, and the HTTP probe still sees it
/// ready.
#[compio::test]
async fn given_an_overloaded_node_when_asked_for_readiness_should_refuse_partition_primaries_only()
{
    let (coordinator, _inbox) = owner();
    set_overloaded(&coordinator, true);
    coordinator.tick_primary_rebalance().await;
    assert!(
        !coordinator.primary_rebalance.borrow().eligible[0],
        "the coordinator must plan no move to itself"
    );
    set_overloaded(&coordinator, false);
    coordinator.tick_primary_rebalance().await;
    assert!(coordinator.primary_rebalance.borrow().eligible[0]);

    let (peer, _inbox) = owner_at::<PingPongSuperblock>(None, 1, 3, 0);
    let ready_for_http = peer.metadata_ready();
    let consensus = peer.plane.metadata().consensus.as_ref().unwrap();
    let mut probe = probe_header(consensus, NONCE);
    probe.replica = 0;
    probe.quorum_age_ns = 0;
    set_overloaded(&peer, true);
    peer.on_primary_rebalance(probe, Vec::new()).await;
    assert_eq!(
        peer.bus.sent.borrow().last().unwrap().1.ready,
        0,
        "the metadata probe"
    );
    assert_eq!(peer.metadata_ready(), ready_for_http, "the HTTP probe");

    let (source, _inbox) = owner();
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&source, namespace);
    let consensus = source.plane.metadata().consensus.as_ref().unwrap();
    let mut capture = probe_header(consensus, NONCE);
    capture.kind = PrimaryRebalanceKind::SourceProbe;
    capture.replica = TARGET;
    capture.namespace = namespace.inner();
    capture.created_revision = source
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    capture.partition_view = 0;
    let mut target_probe = capture;
    target_probe.kind = PrimaryRebalanceKind::PartitionProbe;
    source
        .on_local_rebalance(LocalRebalance::Probe(target_probe))
        .await;
    assert_eq!(source.bus.sent.borrow().last().unwrap().1.ready, 1);

    set_overloaded(&source, true);
    source
        .on_local_rebalance(LocalRebalance::Probe(target_probe))
        .await;
    assert_eq!(
        source.bus.sent.borrow().last().unwrap().1.ready,
        0,
        "the partition probe of a target"
    );
    source
        .on_local_rebalance(LocalRebalance::Capture(capture))
        .await;
    assert_eq!(
        source.bus.sent.borrow().last().unwrap().1.ready,
        1,
        "the partition probe of a source"
    );
}
