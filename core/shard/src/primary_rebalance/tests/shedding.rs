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
    answer_heartbeats, insert_led_partition, insert_partition, transfer_to_target,
};
use super::*;
use crate::primary_rebalance::shedding::SHED_GRANT_TIMEOUT;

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
