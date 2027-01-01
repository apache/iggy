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

use super::scaling::{joining, stage};
use super::*;
use crate::membership_growth_tests::{drive_membership, manage};
use iggy_binary_protocol::ConsensusHeader;
use iggy_binary_protocol::requests::cluster::WireClusterAction;
use message_bus::{MessageBus, ReplicaLinkId};
use metadata::placement_plan::placement_status;
use metadata::stm::placement_operation::PlacementPhase;
use partitions::handover::ABANDON_MOVE;
use shard::PeerReachability;

const CANCEL_SEED: u64 = 0x5EED_B060;
const PLACEMENT_REQUEST: u128 = 301;
const PARENT_CANCEL_REQUEST: u128 = 302;
const CANCEL_REQUEST: u128 = 303;
const QUIET_STEPS: usize = 2_000;

thread_local! {
    static ABANDON_SENT: Cell<bool> = const { Cell::new(false) };
}

#[test]
fn given_a_child_move_under_a_pending_evacuation_when_cancelled_should_abandon_it_and_keep_the_parent()
 {
    let (mut moving, placement, child) = blocked_child();
    let leaving = moving.source[2];
    cancel_move(&mut moving, child);
    let abandoned = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        let record = moving.record(child);
        if record.phase == MovePhase::Cancelling {
            assert_eq!(
                moving
                    .streams()
                    .partition_move(moving.namespace)
                    .map(|record| record.operation_id),
                Some(child),
                "the parent scheduled another move while the child resolved"
            );
        }
        record.phase == MovePhase::Abandoned
    });
    assert!(abandoned, "{:?}", moving.record(child));
    assert_single_abandonment(&mut moving, child);
    let parent = placement_phase(&moving, placement);
    assert!(
        matches!(
            parent,
            PlacementPhase::Moving | PlacementPhase::AwaitingMetadataMembership { .. }
        ),
        "cancelling the child cancelled or finished its parent: {parent:?}"
    );
    heal(&mut moving);
    let replanned = |moving: &Moving| {
        moving
            .streams()
            .cluster_state()
            .placement(placement)
            .is_some_and(|parent| {
                parent.inflight.is_empty()
                    && (
                        parent.moves_started,
                        parent.moves_completed,
                        parent.moves_abandoned,
                    ) == (2, 1, 1)
                    && !matches!(
                        parent.phase,
                        PlacementPhase::Moving | PlacementPhase::Cancelled
                    )
            })
    };
    let finished = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        replanned(&moving)
    });
    assert!(
        finished,
        "the evacuation never moved the copy again after its cancelled child: {:?} {:?}",
        moving.streams().cluster_state().placement(placement),
        moving.streams().partition_move(moving.namespace)
    );
    let members = assert_final_members_hold_every_send(&mut moving);
    assert!(
        !members.contains(&leaving),
        "the evacuated node {leaving} still holds a copy: {members:?}"
    );
}

#[test]
fn given_an_evacuation_whose_copies_moved_when_settling_should_remove_the_node_from_the_metadata_voters()
 {
    for replanned in [false, true] {
        let (mut moving, placement) = if replanned {
            let (mut moving, placement, child) = blocked_child();
            cancel_move(&mut moving, child);
            heal(&mut moving);
            (moving, placement)
        } else {
            let mut moving = placed(CANCEL_SEED, 4, &|source, _| source.to_vec());
            moving.send_stored_prefix();
            let leaving = moving.source[2];
            let placement = manage(
                &mut moving.sim,
                &moving.client,
                PLACEMENT_REQUEST,
                WireClusterAction::EvacuateNode { node: leaving },
            );
            (moving, placement)
        };
        for node in 0..moving.sim.replica_count {
            drive_membership(&moving.sim, node);
        }
        let leaving = moving.source[2];
        let mut seen = Vec::new();
        let removed = (0..MOVE_STEPS).any(|step| {
            moving.sim.step();
            if step % 5_000 == 0 {
                seen.push(membership_state(&moving, placement, leaving));
            }
            placement_phase(&moving, placement) == PlacementPhase::Completed
        });
        assert!(
            removed,
            "replanned {replanned}: node {leaving} never left the metadata voters:\n{}\nfinal\n{}",
            seen.join("\n"),
            membership_state(&moving, placement, leaving)
        );
        let roster = moving
            .streams()
            .cluster_state()
            .placement(placement)
            .expect("evacuation record")
            .static_roster;
        assert_eq!(
            moving.streams().cluster_state().metadata_voters(roster) & (1 << leaving),
            0,
            "replanned {replanned}: node {leaving} still holds a metadata vote"
        );
        assert_final_members_hold_every_send(&mut moving);
    }
}

#[test]
fn given_a_child_move_under_a_cancelled_evacuation_when_cancelled_should_abandon_it_without_a_replan()
 {
    let (mut moving, placement, child) = blocked_child();
    let _: u64 = manage(
        &mut moving.sim,
        &moving.client,
        PARENT_CANCEL_REQUEST,
        WireClusterAction::CancelAdmission {
            operation_id: placement,
        },
    );
    assert_eq!(
        placement_phase(&moving, placement),
        PlacementPhase::Cancelled
    );
    assert_eq!(
        moving.record(child).phase,
        MovePhase::Staging,
        "a cancelled parent leaves its started move running"
    );
    cancel_move(&mut moving, child);
    let abandoned = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(child).phase == MovePhase::Abandoned
    });
    assert!(abandoned, "{:?}", moving.record(child));
    assert_single_abandonment(&mut moving, child);
    heal(&mut moving);
    for _ in 0..QUIET_STEPS {
        moving.sim.step();
    }
    assert_eq!(
        placement_phase(&moving, placement),
        PlacementPhase::Cancelled
    );
    assert!(
        moving
            .streams()
            .active_moves()
            .iter()
            .all(|record| record.namespace != moving.namespace.inner()),
        "a cancelled parent replanned the abandoned copy"
    );
    assert_source_serves_every_send(&mut moving, child);
}

#[test]
fn given_a_cancelling_move_when_its_incoming_node_restarts_should_remount_the_learner_copy() {
    let mut moving = joining(CANCEL_SEED);
    let movement = stage(&mut moving);
    let record = moving.record(movement);
    let primary = moving
        .source_primary(&record)
        .expect("the source serves while the learner stages");
    // Without acknowledgements the source commits no abandonment, so the
    // move stays cancelling and its cut could still win.
    let backups: Vec<u8> = moving
        .source
        .iter()
        .copied()
        .filter(|node| *node != primary)
        .collect();
    for backup in backups {
        set_link_drops(&mut moving.sim, backup, primary, Some(is_moved_prepare_ok));
    }
    cancel_move(&mut moving, movement);
    let incoming = moving.incoming()[0];
    moving.persist_applied_metadata(&[incoming]);
    moving.sim.replica_crash(incoming);
    moving.sim.replica_restart(incoming);
    assert_eq!(
        moving
            .applied_record(incoming, movement)
            .map(|record| record.phase),
        Some(MovePhase::Cancelling),
        "node {incoming} remounts from metadata that holds the cancel"
    );
    let remounted = (0..SETUP_STEPS).any(|_| {
        moving.sim.step();
        assert_eq!(moving.record(movement).phase, MovePhase::Cancelling);
        moving.with_copy(incoming, |copy| copy.consensus().is_learner()) == Some(true)
    });
    assert!(
        remounted,
        "node {incoming} lost its learner copy while the move was cancelling: {:?}",
        moving.states()
    );
    heal(&mut moving);
    let decided = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(movement).phase == MovePhase::Abandoned
    });
    assert!(decided, "{:?}", moving.record(movement));
    let dropped = (0..REBUILD_STEPS).any(|_| {
        moving.sim.step();
        moving.with_copy(incoming, |_| ()).is_none()
    });
    assert!(dropped, "node {incoming} keeps its abandoned learner copy");
    assert!(
        !moving.sim.replicas[usize::from(incoming)]
            .partition_superblocks
            .borrow()
            .contains_key(&moving.namespace),
        "a later move would mount the abandoned stores of node {incoming}"
    );
}

#[test]
fn given_a_prepared_abandonment_when_the_source_primary_stops_before_its_commit_should_decide_it_once()
 {
    for every_backup in [true, false] {
        let mut moving = joining(CANCEL_SEED);
        let movement = stage(&mut moving);
        let record = moving.record(movement);
        let primary = moving
            .source_primary(&record)
            .expect("the source serves while the learner stages");
        let backups: Vec<u8> = moving
            .source
            .iter()
            .copied()
            .filter(|node| *node != primary)
            .collect();
        ABANDON_SENT.set(false);
        for (index, &backup) in backups.iter().enumerate() {
            set_link_drops(&mut moving.sim, backup, primary, Some(is_moved_prepare_ok));
            let deliver = every_backup || index == 0;
            set_link_drops(
                &mut moving.sim,
                primary,
                backup,
                Some(if deliver {
                    observe_abandon
                } else {
                    is_moved_abandon
                }),
            );
        }
        cancel_move(&mut moving, movement);
        let sent = (0..MOVE_STEPS).any(|_| {
            moving.sim.step();
            ABANDON_SENT.get()
        });
        assert!(sent, "the source primary never prepared the abandonment");
        for _ in 0..REPLY_STEPS {
            moving.sim.step();
        }
        for &node in &moving.source {
            assert_eq!(
                moving.with_copy(node, |copy| copy
                    .handover()
                    .and_then(|state| state.abandoned_move(movement))),
                Some(None),
                "node {node} applied an abandonment no quorum acknowledged"
            );
        }
        assert_eq!(moving.record(movement).phase, MovePhase::Cancelling);
        moving.sim.replica_crash(primary);
        heal(&mut moving);
        let decided = (0..MOVE_STEPS).any(|_| {
            moving.sim.step();
            moving.record(movement).phase == MovePhase::Abandoned
        });
        assert!(
            decided,
            "every_backup={every_backup}: {:?} {:?}",
            moving.record(movement),
            moving.states()
        );
        moving.sim.replica_restart(primary);
        await_abandoned_copy(&mut moving, movement, primary);
        assert_single_abandonment(&mut moving, movement);
        assert_source_serves_every_send(&mut moving, movement);
    }
}

#[test]
fn given_a_cancel_racing_a_journaled_cut_when_the_source_primary_stops_should_resolve_one_decision()
{
    // The cut reached every source copy, so the next source primary commits it.
    let (mut moving, movement, victim) = cancel_then_stop_source_primary(Fault::CutCommitUnknown);
    let mut cut_op = None;
    let past_cut = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        let record = moving.record(movement);
        assert_ne!(record.phase, MovePhase::Abandoned, "a committed cut lost");
        if let MovePhase::CutCommitted { cut_op: op, .. }
        | MovePhase::Confirmed { cut_op: op, .. } = record.phase
        {
            cut_op = Some(op);
        }
        cut_op.is_some()
    });
    assert!(
        past_cut,
        "{:?} {:?}",
        moving.record(movement),
        moving.states()
    );
    heal(&mut moving);
    moving.sim.replica_restart(victim);
    let completed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(movement).phase == MovePhase::Completed
    });
    assert!(
        completed,
        "{:?} {:?}",
        moving.record(movement),
        moving.states()
    );
    let record = moving.record(movement);
    assert_eq!(record.abandonment, None);
    for &node in &moving.target {
        assert_eq!(
            moving.with_copy(node, |copy| copy
                .handover()
                .and_then(|state| state.abandoned_move(movement))),
            Some(None),
            "node {node} holds an abandonment of a move whose cut committed"
        );
    }
    moving.send_until_acked();
    moving.settle(Fault::None);
    moving.check(
        Fault::None,
        cut_op.expect("the cut committed"),
        record.target.epoch,
    );

    // Only the stopped primary journaled the cut, so the source abandons the move.
    let (mut moving, movement, victim) = cancel_then_stop_source_primary(Fault::CutPrepareLost);
    let abandoned = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        let record = moving.record(movement);
        assert!(
            matches!(record.phase, MovePhase::Cancelling | MovePhase::Abandoned),
            "a cut no quorum held won: {record:?}"
        );
        record.phase == MovePhase::Abandoned
    });
    assert!(
        abandoned,
        "{:?} {:?}",
        moving.record(movement),
        moving.states()
    );
    heal(&mut moving);
    moving.sim.replica_restart(victim);
    await_abandoned_copy(&mut moving, movement, victim);
    assert_single_abandonment(&mut moving, movement);
    assert_source_serves_every_send(&mut moving, movement);
}

/// A four-node cluster evacuating a source copy whose only possible target
/// copy cannot stage, so the child move stays in staging.
fn blocked_child() -> (Moving, u64, u64) {
    let mut moving = placed(CANCEL_SEED, 4, &|source, _| source.to_vec());
    moving.send_stored_prefix();
    let incoming = (0..moving.sim.replica_count)
        .find(|node| !moving.source.contains(node))
        .expect("an idle node");
    moving.withhold_segments(&[incoming]);
    let leaving = moving.source[2];
    let placement = manage(
        &mut moving.sim,
        &moving.client,
        PLACEMENT_REQUEST,
        WireClusterAction::EvacuateNode { node: leaving },
    );
    let mut child = None;
    for _ in 0..MOVE_STEPS {
        child = moving
            .streams()
            .partition_move(moving.namespace)
            .map(|record| record.operation_id);
        if child.is_some() {
            break;
        }
        moving.sim.step();
    }
    let child = child.expect("the evacuation started a move of the partition");
    for _ in 0..QUIET_STEPS {
        moving.sim.step();
    }
    let record = moving.record(child);
    assert_eq!(record.phase, MovePhase::Staging, "{record:?}");
    assert_eq!(record.staged_nodes, 0, "the blocked copy staged");
    moving.assert_blocked_transfer(incoming);
    assert!(
        moving
            .streams()
            .cluster_state()
            .placement(placement)
            .is_some_and(|parent| parent.inflight.contains(&child)),
        "the evacuation does not own move {child}"
    );
    assert!(
        record.target.members.contains(&incoming) && !record.target.members.contains(&leaving),
        "the evacuation moves the copy of {leaving} to {incoming}: {record:?}"
    );
    moving.target = record.target.members;
    (moving, placement, child)
}

fn cancel_then_stop_source_primary(fault: Fault) -> (Moving, u64, u8) {
    let mut moving = placed(CANCEL_SEED, 4, &|source, idle| {
        let mut target = source.to_vec();
        *target.last_mut().expect("three source copies") = idle[0];
        target.sort_unstable();
        target
    });
    moving.send_stored_prefix();
    let movement = moving.admit();
    let mut armed = false;
    for step in 0..MOVE_STEPS {
        let record = moving.record(movement);
        assert_eq!(
            record.phase,
            MovePhase::Staging,
            "{fault:?}: the cut committed before the cancel"
        );
        if !armed {
            armed = moving.arm(fault, &record);
        }
        if armed && let Some(held) = moving.trigger(fault, &record) {
            let victim = held.crashed[0];
            cancel_move(&mut moving, movement);
            // A successor still seeing Staging can propose a new cut. This
            // test isolates the fate of the one prepared in the old view.
            assert!(
                (0..SETUP_STEPS).any(|_| {
                    moving.sim.step();
                    moving.source.iter().all(|node| {
                        moving
                            .applied_record(*node, movement)
                            .is_some_and(|record| record.phase == MovePhase::Cancelling)
                    })
                }),
                "the source voters did not observe cancellation"
            );
            for &node in moving.source.iter().filter(|node| **node != victim) {
                assert_eq!(
                    moving.with_copy(node, |copy| copy.open_cut().is_some()),
                    Some(fault == Fault::CutCommitUnknown),
                    "{fault:?} on node {node} before stopping {victim}"
                );
            }
            moving.sim.replica_crash(victim);
            return (moving, movement, victim);
        }
        if step % 200 == 0 {
            moving.try_send();
        }
        moving.sim.step();
    }
    panic!("{fault:?}: the source primary never journaled its cut");
}

fn cancel_move(moving: &mut Moving, movement: u64) {
    let _: u64 = manage(
        &mut moving.sim,
        &moving.client,
        CANCEL_REQUEST,
        WireClusterAction::CancelAdmission {
            operation_id: movement,
        },
    );
    assert_ne!(
        moving.record(movement).phase,
        MovePhase::Staging,
        "metadata refused the cancellation of move {movement}"
    );
}

fn placement_phase(moving: &Moving, placement: u64) -> PlacementPhase {
    moving
        .streams()
        .cluster_state()
        .placement(placement)
        .expect("metadata keeps the evacuation")
        .phase
}

/// Metadata and every source copy name the same deciding op and checksum, and
/// no source copy holds a cut of the move.
fn assert_single_abandonment(moving: &mut Moving, movement: u64) {
    let record = moving.record(movement);
    assert_eq!(record.phase, MovePhase::Abandoned);
    let (op, checksum) = record
        .abandonment
        .expect("an abandoned move names its deciding op");
    let source = moving.source.clone();
    let applied = |moving: &Moving| {
        source.iter().all(|node| {
            moving
                .with_copy(*node, |copy| {
                    copy.handover()
                        .and_then(|state| state.abandoned_move(movement))
                        .is_some()
                })
                .is_none_or(|applied| applied)
        })
    };
    let reached = (0..REBUILD_STEPS).any(|_| {
        moving.sim.step();
        applied(moving)
    });
    assert!(
        reached,
        "a source copy never applied the abandonment: {:?}",
        moving.states()
    );
    for &node in &source {
        let Some((applied, cut)) = moving.with_copy(node, |copy| {
            let state = copy.handover();
            (
                state.and_then(|state| state.abandoned_move(movement)),
                state.and_then(Handover::last_cut),
            )
        }) else {
            continue;
        };
        let applied =
            applied.unwrap_or_else(|| panic!("node {node} never applied the abandonment"));
        assert_eq!(
            (applied.op, applied.checksum),
            (op, checksum),
            "node {node} applied another abandonment than metadata recorded"
        );
        assert!(
            cut.is_none_or(|cut| cut.cut.authorized_op != movement),
            "node {node} holds a cut of abandoned move {movement}"
        );
    }
}

fn await_abandoned_copy(moving: &mut Moving, movement: u64, node: u8) {
    let applied = (0..REBUILD_STEPS).any(|_| {
        moving.sim.step();
        moving
            .with_copy(node, |copy| {
                copy.consensus().status() == Status::Normal
                    && copy
                        .handover()
                        .and_then(|state| state.abandoned_move(movement))
                        .is_some()
            })
            .unwrap_or_default()
    });
    assert!(
        applied,
        "restarted node {node} never applied the abandonment: {:?}",
        moving.states()
    );
}

/// The source keeps serving after the abandonment, and every source copy
/// serves each acknowledged send once, in order.
fn assert_source_serves_every_send(moving: &mut Moving, movement: u64) {
    moving.send_until_acked();
    let source_epoch = moving.record(movement).source.epoch;
    assert!(
        moving.acks.iter().all(|ack| ack.epoch == source_epoch),
        "a send was acknowledged outside the source configuration: {:?}",
        moving.acks
    );
    let source = moving.source.clone();
    assert_members_serve_every_send(moving, &source);
}

/// Every member of the partition's committed configuration serves each
/// acknowledged send once, in order.
fn assert_final_members_hold_every_send(moving: &mut Moving) -> Vec<u8> {
    moving.send_until_acked();
    let members: Vec<u8> = moving
        .streams()
        .members_for_namespace(moving.namespace)
        .flatten()
        .expect("a placed partition lists its members")
        .nodes()
        .to_vec();
    assert_members_serve_every_send(moving, &members);
    for node in moving.incoming() {
        moving.assert_learner_installed(node, moving.acks[0].epoch);
    }
    members
}

fn assert_members_serve_every_send(moving: &mut Moving, members: &[u8]) {
    moving.target = members.to_vec();
    moving.settle(Fault::None);
    for &node in members {
        moving.assert_serves_acks(node, Fault::None);
    }
}

fn membership_state(moving: &Moving, placement: u64, leaving: u8) -> String {
    let mut lines = Vec::new();
    for node in 0..moving.sim.replica_count {
        if moving.sim.is_crashed(node) {
            lines.push(format!("node {node}: crashed"));
            continue;
        }
        let shard = &moving.sim.replicas[usize::from(node)].shards[0];
        let metadata = shard.plane.metadata();
        let Some(consensus) = metadata.consensus.as_ref() else {
            continue;
        };
        let observations = shard.peer_observations();
        let available = observations
            .iter()
            .filter(|peer| peer.ready && peer.reachability == PeerReachability::Reachable)
            .fold(0_u32, |mask, peer| mask | (1 << peer.node));
        let peers = observations
            .iter()
            .map(|peer| (peer.node, peer.reachability, peer.ready));
        let context = metadata.placement_context(
            peers,
            shard.sustained_unreachable_nodes_mask(),
            shard.partition_report_cutoff(),
        );
        let line = metadata.mux_stm.streams().read(|inner| {
            let record = inner.cluster.placement(placement);
            let roster = record.map_or(0, |record| record.static_roster);
            format!(
                "node {node}: primary {} view {} status {:?} members {:?} frontier {} phase {:?} voters {:#b} transition {:?} duty {:?} copies {:?} moves {:?} live {:#b} available {:#b} status {:?} observations {:?}",
                consensus.is_primary(),
                consensus.view(),
                consensus.status(),
                consensus.members().nodes(),
                metadata.applied_frontier().get(),
                record.map(|record| record.phase),
                inner.cluster.metadata_voters(roster),
                inner.cluster.metadata_transition(),
                inner.cluster.store_duty(leaving, roster, inner),
                inner.copies_per_node(roster),
                inner
                    .cluster
                    .moves
                    .values()
                    .filter(|movement| movement.is_active())
                    .map(|movement| (movement.operation_id, movement.phase))
                    .collect::<Vec<_>>(),
                shard.live_metadata_nodes_mask(),
                available,
                record.map(|record| placement_status(inner, record, context.as_ref(), &[]).1),
                observations,
            )
        });
        lines.push(line);
    }
    lines.join("\n")
}

fn heal(moving: &mut Moving) {
    for from in 0..moving.sim.replica_count {
        for to in 0..moving.sim.replica_count {
            set_link_drops(&mut moving.sim, from, to, None);
        }
    }
}

fn is_abandon_body(packet: &Packet) -> bool {
    packet
        .message
        .as_slice()
        .get(HEADER_SIZE..)
        .and_then(|body| MachineCommand::decode(body).ok())
        .is_some_and(|command| command.kind == ABANDON_MOVE)
}

fn observe_abandon(packet: &Packet) -> bool {
    if prepare_for(packet, MOVED_GROUP.get()).is_some() && is_abandon_body(packet) {
        ABANDON_SENT.set(true);
    }
    false
}

fn is_moved_abandon(packet: &Packet) -> bool {
    is_moved_body(packet) && is_abandon_body(packet)
}

fn is_metadata_prepare(packet: &Packet) -> bool {
    matches!(
        packet.message.header().command,
        Command::Prepare | Command::RepairPrepare
    ) && MessageBag::try_from(packet.message.clone())
        .is_ok_and(|message| message.routing().1 == server_common::sharding::METADATA_GROUP)
}

fn is_metadata_repair_prepare(packet: &Packet) -> bool {
    packet.message.header().command == Command::RepairPrepare
        && MessageBag::try_from(packet.message.clone())
            .is_ok_and(|message| message.routing().1 == server_common::sharding::METADATA_GROUP)
}

fn is_metadata_request(packet: &Packet) -> bool {
    !matches!(
        packet.message.header().command,
        Command::Ping | Command::Pong | Command::Commit | Command::CommitReply
    ) && MessageBag::try_from(packet.message.clone())
        .is_ok_and(|message| message.routing().1 == server_common::sharding::METADATA_GROUP)
}

fn set_metadata_link_paused(sim: &mut Simulator, node: u8, pause_in: bool, pause_out: bool) {
    let in_filter: Option<fn(&Packet) -> bool> = pause_in.then_some(is_metadata_prepare);
    let out_filter: Option<fn(&Packet) -> bool> = pause_out.then_some(is_metadata_request);
    for peer in 0..sim.replica_count {
        if peer != node {
            set_link_drops(sim, peer, node, in_filter);
            set_link_drops(sim, node, peer, out_filter);
        }
    }
}

fn placed_off_metadata_primary(
    seed: u64,
    nodes: u8,
    choose: &impl Fn(&[u8], &[u8]) -> Vec<u8>,
) -> Moving {
    MemoryPool::init_pool(&MemoryPoolSettings {
        enabled: false,
        size: IggyByteSize::default(),
        bucket_capacity: 1,
    });
    let client = SimClient::new(1);
    let mut sim = Simulator::new(
        usize::from(nodes),
        [client.client_id()].into_iter(),
        PacketSimulatorOptions {
            node_count: nodes,
            client_count: 1,
            seed,
            ordered: true,
            ..PacketSimulatorOptions::default()
        },
    );
    sim.bind_static_disks();
    sim.register_client_with_primary(&client);
    for request in [
        client.create_stream(STREAM),
        client.create_topic_with_factor(STREAM, TOPIC, 2, Some(COPIES)),
    ] {
        commit_write(&mut sim, client.client_id(), 0, request);
    }
    let meta_primary = sim.metadata_primary_index().unwrap_or(0);
    let mut chosen = None;
    for partition_id in 0..2u32 {
        let namespace = sim.replicas[0].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .namespace_from_partition(
                &WireIdentifier::named(STREAM).expect("stream name"),
                &WireIdentifier::named(TOPIC).expect("topic name"),
                partition_id,
            )
            .expect("partition exists");
        let created = |sim: &Simulator| {
            sim.replicas.iter().all(|replica| {
                replica.shards[0]
                    .plane
                    .metadata()
                    .mux_stm
                    .streams()
                    .created_revision_for_namespace(namespace)
                    .is_some()
            })
        };
        for _ in 0..SETUP_STEPS {
            if created(&sim) {
                break;
            }
            sim.step();
        }
        assert!(created(&sim), "every replica applies topic create");
        let source: Vec<u8> = sim.replicas[0].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .members_for_namespace(namespace)
            .flatten()
            .expect("partition members")
            .nodes()
            .to_vec();
        if source[0] != meta_primary {
            chosen = Some((namespace, source));
            break;
        }
    }
    let (namespace, source) = chosen.expect("partition led off metadata primary");
    let idle_non_meta: Vec<u8> = (0..nodes)
        .filter(|node| !source.contains(node) && *node != meta_primary)
        .collect();
    let target = choose(&source, &idle_non_meta);
    let primary_node = *target
        .iter()
        .find(|node| !source.contains(node))
        .or_else(|| target.first())
        .expect("target has a node");
    MOVED_GROUP.set(namespace.inner());
    DONATED_CUT.set(false);
    sim.init_partition(namespace);
    Moving {
        sim,
        client,
        namespace,
        source,
        target,
        primary_node,
        acks: Vec::new(),
        sends: 0,
        drain_deadline: None,
    }
}

fn stage_and_abandon_with_paused_primary(moving: &mut Moving) -> (Vec<u8>, u8) {
    moving.send_stored_prefix();
    let incoming = moving.incoming();
    let cancelled_move = moving.admit();

    let mut primary = None;
    let staged = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        let record = moving.record(cancelled_move);
        assert_eq!(record.phase, MovePhase::Staging);
        if let Some(source_primary) = moving.source_primary(&record) {
            primary = Some(source_primary);
            if incoming.iter().all(|&node| {
                moving.with_copy(source_primary, |copy| {
                    copy.learner_staged(node, 0, partitions::handover::TARGET_READY_LAG_MAX)
                }) == Some(true)
            }) {
                return true;
            }
        }
        false
    });
    assert!(staged, "first move learners never staged");
    let primary = primary.expect("source primary");

    let _: u64 = manage(
        &mut moving.sim,
        &moving.client,
        CANCEL_REQUEST + 10,
        WireClusterAction::CancelAdmission {
            operation_id: cancelled_move,
        },
    );
    let abandoned_locally = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.with_copy(primary, |copy| {
            copy.handover()
                .and_then(|handover| handover.abandoned_move(cancelled_move))
                .is_some()
        }) == Some(true)
    });
    assert!(abandoned_locally, "source primary never applied abandon");

    set_metadata_link_paused(&mut moving.sim, primary, true, false);
    let mut abandoned = false;
    let dropped = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        if !abandoned && moving.record(cancelled_move).phase == MovePhase::Abandoned {
            abandoned = true;
            set_metadata_link_paused(&mut moving.sim, primary, true, true);
        }
        abandoned
            && incoming.iter().all(|&node| {
                moving.with_copy(node, |_| ()).is_none()
                    && !moving.sim.replicas[usize::from(node)]
                        .partition_superblocks
                        .borrow()
                        .contains_key(&moving.namespace)
            })
    });
    assert!(dropped, "abandoned learner copies never dropped");
    (incoming, primary)
}

#[test]
fn given_a_replacement_move_right_after_cancellation_when_source_applies_both_together_should_not_cut_for_empty_learners()
 {
    let mut moving = placed_off_metadata_primary(CANCEL_SEED + 4, 9, &|_, idle| {
        idle.iter().copied().take(3).collect()
    });
    let (incoming, primary) = stage_and_abandon_with_paused_primary(&mut moving);

    for &learner in &incoming {
        set_metadata_link_paused(&mut moving.sim, learner, true, true);
    }
    for peer in 0..moving.sim.replica_count {
        if peer != primary {
            set_link_drops(
                &mut moving.sim,
                peer,
                primary,
                Some(is_metadata_repair_prepare),
            );
        }
    }
    let replacement_move = moving.admit();
    let heard = (0..SETUP_STEPS).any(|_| {
        moving.sim.step();
        moving
            .sim
            .metadata_consensus(usize::from(primary))
            .is_some_and(|consensus| consensus.commit_max() >= replacement_move)
    });
    assert!(heard, "source primary never heard second move commit");
    for _ in 0..10 {
        moving.sim.step();
    }
    set_metadata_link_paused(&mut moving.sim, primary, false, false);

    for _ in 0..400 {
        moving.sim.step();
        let record = moving.record(replacement_move);
        assert_eq!(
            record.phase,
            MovePhase::Staging,
            "second move must stay in Staging while learners have not installed it: {record:?}"
        );
    }
    assert!(
        moving.try_send(),
        "source must stay open for writes until replacement learners stage"
    );

    for &learner in &incoming {
        set_metadata_link_paused(&mut moving.sim, learner, false, false);
    }
    let completed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(replacement_move).phase == MovePhase::Completed
    });
    assert!(
        completed,
        "replacement move must complete once learners catch up: {:?}",
        moving.record(replacement_move)
    );
}

#[test]
fn given_delayed_progress_from_a_cancelled_move_when_replacement_registers_same_learners_should_not_cut_for_empty_copies()
 {
    let mut moving = placed_off_metadata_primary(CANCEL_SEED + 5, 9, &|_, idle| {
        idle.iter().copied().take(3).collect()
    });
    let (incoming, primary) = stage_and_abandon_with_paused_primary(&mut moving);

    let delayed_reports: Vec<(u8, Message<PrepareProgressHeader>)> = incoming
        .iter()
        .map(|&learner| {
            let reply = moving
                .with_copy(primary, |copy| {
                    let consensus = copy.consensus();
                    Message::<PrepareProgressHeader>::new(HEADER_SIZE).transmute_header(
                        |_, header: &mut PrepareProgressHeader| {
                            header.command = Command::PrepareProgress;
                            header.size = u32::try_from(HEADER_SIZE).unwrap();
                            header.cluster = consensus.cluster();
                            header.group = moving.namespace.inner();
                            header.view = consensus.view();
                            header.replica = u8::MAX;
                            header.partition_incarnation = consensus.partition_incarnation();
                            header.configuration_epoch = consensus.configuration_epoch();
                            header.kind = PrepareProgressHeader::REPLY;
                            header.ready = 1;
                            header.nonce = 0;
                            header.held_op = consensus.commit_min();
                            header.received_op = consensus.commit_min();
                            header.seal();
                        },
                    )
                })
                .expect("source primary copy");
            (learner, reply)
        })
        .collect();

    for &learner in &incoming {
        set_metadata_link_paused(&mut moving.sim, learner, true, true);
    }
    set_metadata_link_paused(&mut moving.sim, primary, false, false);
    let replacement_move = moving.admit();
    let registered = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.with_copy(primary, |copy| {
            incoming
                .iter()
                .all(|&node| copy.consensus().learners().learner(node).is_some())
        }) == Some(true)
    });
    assert!(
        registered,
        "source primary never registered replacement learners"
    );

    for (learner, report) in delayed_reports {
        let shard = moving.sim.replicas[usize::from(primary)].partition_shard(moving.namespace);
        let epoch = shard
            .bus
            .replica_link_epoch(learner)
            .expect("connected learner link epoch");
        shard.dispatch_from_replica_link(
            ReplicaLinkId {
                replica: learner,
                link: 1,
                epoch,
            },
            report.into_generic(),
        );
    }
    for _ in 0..400 {
        moving.sim.step();
        let record = moving.record(replacement_move);
        assert_eq!(
            record.phase,
            MovePhase::Staging,
            "delayed progress from a cancelled move must not authorize the replacement move: {record:?}"
        );
    }
    assert!(
        moving.try_send(),
        "source must keep serving writes while replacement learners are empty"
    );

    for &learner in &incoming {
        set_metadata_link_paused(&mut moving.sim, learner, false, false);
    }
    let completed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(replacement_move).phase == MovePhase::Completed
    });
    assert!(
        completed,
        "replacement move must complete once learners rebuild and answer the new probe: {:?}",
        moving.record(replacement_move)
    );
}
