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

use super::handoffs::{answer_heartbeats, insert_led_partition, insert_partition};
use super::*;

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
        *shard.primary_handoff.borrow(),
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
            answer_heartbeats(&shard, &[SOURCE, TARGET, LAST], 0);
        }
        if leaving {
            shard.begin_primary_handoff();
        }
        shard.bus.links_down.set(offline);

        let status = apply_grant(&shard, namespace, target, shedding).await;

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
        answer_heartbeats(&shard, &[SOURCE, TARGET, LAST], 0);
        answer_heartbeats(&shard, refusing, CommitReplyEntry::LEAVING);

        let status = apply_grant(&shard, namespace, SOURCE, true).await;

        let expected = if hands_off {
            Status::ViewChange
        } else {
            Status::Normal
        };
        assert_eq!(status, expected, "refusing {refusing:?}");
    }
}

/// A voter that restarts reconnects before the partition registers its new
/// life, and that life cannot vote until then. The pass discards the answers
/// of a node while its link is down, so the reply of the old life does not
/// count the new one as a voter, and the next reply of the new life does.
#[compio::test]
async fn given_a_shedding_pass_when_a_voter_restarts_before_the_grant_applies_should_count_only_its_new_answers()
 {
    const VOTERS: u8 = 4;
    const LAST: u8 = VOTERS - 1;
    let (shard, _inbox) = owner_at::<PingPongSuperblock>(None, 0, VOTERS, 0);
    let namespace = IggyNamespace::new(1, 1, 0);
    insert_led_partition(&shard, namespace);
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    answer_heartbeats(&shard, &[SOURCE, TARGET], 0);

    shard.bus.links_down.set(1 << TARGET);
    shard.tick_primary_handoff();
    assert!(shedding(&shard), "the pass still waits for the last voter");
    shard.bus.links_down.set(1 << LAST);
    assert_eq!(
        apply_grant(&shard, namespace, SOURCE, true).await,
        Status::Normal,
        "the restarted voter answered nothing since"
    );

    answer_heartbeats(&shard, &[TARGET], 0);
    assert_eq!(
        apply_grant(&shard, namespace, SOURCE, true).await,
        Status::ViewChange,
        "the new life of the voter takes the partition"
    );
}

/// A node that recovers while a shed grant drains ends its pass, and with it
/// the answers that grant was chosen by. It can lead the partition again, so
/// it keeps it, whatever its target answered last. A grant of the coordinator
/// still moves the partition.
#[compio::test]
async fn given_a_shed_grant_when_the_node_recovers_before_it_applies_should_keep_the_partition() {
    for (refusing, target, shed, hands_off, case) in [
        (
            &[SOURCE][..],
            SOURCE,
            true,
            false,
            "the target turned it down",
        ),
        (&[][..], SOURCE, true, false, "every voter still takes it"),
        (
            &[SOURCE][..],
            TARGET,
            false,
            true,
            "a grant of the coordinator",
        ),
    ] {
        let (shard, _inbox) = owner();
        let namespace = IggyNamespace::new(1, 1, 0);
        insert_led_partition(&shard, namespace);
        set_overloaded(&shard, true);
        shard.tick_primary_shedding();
        answer_heartbeats(&shard, &[SOURCE, TARGET], 0);
        answer_heartbeats(&shard, refusing, CommitReplyEntry::LEAVING);

        set_overloaded(&shard, false);
        shard.tick_primary_shedding();
        assert!(!shedding(&shard), "{case}");

        let status = apply_grant(&shard, namespace, target, shed).await;

        let expected = if hands_off {
            Status::ViewChange
        } else {
            Status::Normal
        };
        assert_eq!(status, expected, "{case}");
    }
}

/// Apply a grant to hand the partition of `namespace` to `target`, and return
/// the status of its group after.
async fn apply_grant(
    shard: &TestShard,
    namespace: IggyNamespace,
    target: u8,
    shedding: bool,
) -> Status {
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
        shedding,
    };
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
        *shard.primary_handoff.borrow(),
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
    let handoff = shard.primary_handoff.borrow();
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

#[test]
fn given_an_overloaded_node_when_an_election_gives_it_a_partition_should_hand_it_off_on_the_next_pass()
 {
    let (shard, _inbox) = owner();
    let start = shard.bus.monotonic_now();
    shard.bus.now.set(Some(start));
    set_overloaded(&shard, true);
    shard.tick_primary_shedding();
    assert!(matches!(
        *shard.primary_handoff.borrow(),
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
