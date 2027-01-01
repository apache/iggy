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
use crate::partition_repair_driver_tests::is_commit_for;
use consensus::ConfigurationEpoch;
use iggy_binary_protocol::{CommitReplyEntry, CommitReplyHeader};
use metadata::stm::cluster::node_mask;
use shard::commit_batch;

const PROOF_SEED: u64 = 0x5EED_C0D3;
const PARTIAL_BYPASS_SEED: u64 = 0x5EED_D009;

fn is_moved_progress(packet: &Packet) -> bool {
    packet.message.header().command == Command::PrepareProgress && is_moved_group(packet)
}

fn is_moved_transfer_request(packet: &Packet) -> bool {
    packet.message.header().command == Command::RequestStateTransfer && is_moved_group(packet)
}

fn is_moved_or_commit(packet: &Packet) -> bool {
    is_moved_group(packet) || is_commit_for(packet, MOVED_GROUP.get())
}

fn is_moved_commit_reply(packet: &Packet) -> bool {
    packet.message.header().command == Command::CommitReply
        && packet
            .message
            .try_as_typed::<CommitReplyHeader>()
            .ok()
            .and_then(|batch| {
                commit_batch::verified_entries::<_, CommitReplyEntry>(
                    batch,
                    batch.header().checksum_body,
                )
            })
            .is_some_and(|entries| {
                entries
                    .first()
                    .is_some_and(|entry| entry.group == MOVED_GROUP.get())
            })
}

fn is_moved_frame(packet: &Packet) -> bool {
    is_moved_or_commit(packet) || is_moved_commit_reply(packet)
}

fn is_non_moved_request(packet: &Packet) -> bool {
    packet.message.header().command == Command::Request && !is_moved_group(packet)
}

fn is_moved_or_non_moved_request(packet: &Packet) -> bool {
    is_moved_group(packet) || is_non_moved_request(packet)
}

fn clear_all_link_drops(sim: &mut Simulator) {
    for from in 0..sim.replica_count {
        for to in 0..sim.replica_count {
            if from != to {
                set_link_drops(sim, from, to, None);
            }
        }
    }
}

fn submit_one_send(moving: &mut Moving, primary: u8) {
    let payload = format!("cut-proof-send-{}", moving.sends);
    moving.sends += 1;
    moving.sim.discover_partition_contexts(&moving.client);
    let request = moving
        .client
        .send_messages(moving.namespace, &[Bytes::from(payload)]);
    moving
        .sim
        .submit_request(moving.client.client_id(), primary, request.into_generic());
}

#[test]
fn given_staged_learners_when_they_lose_copies_and_transfer_waits_should_stay_staging_and_serve_writes()
 {
    let mut moving = placed(PROOF_SEED, 6, &|_, idle| {
        idle.iter().copied().take(3).collect()
    });
    moving.send_stored_prefix();
    let target_primary = moving.target[0];
    let target_b = moving.target[1];
    let target_c = moving.target[2];
    moving.primary_node = target_primary;

    moving.sim.replica_crash(target_c);
    let op_id = moving.admit();

    let both_staged = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        let record = moving.record(op_id);
        record.phase == MovePhase::Staging
            && record.staged_nodes & (1 << target_primary) != 0
            && record.staged_nodes & (1 << target_b) != 0
    });
    assert!(
        both_staged,
        "learners {target_primary} and {target_b} must stage while {target_c} is down"
    );

    moving.sim.replica_crash(target_primary);
    moving.sim.replica_crash(target_b);
    moving
        .sim
        .replica_restart_losing_partitions(target_primary, &[moving.namespace]);
    moving
        .sim
        .replica_restart_losing_partitions(target_b, &[moving.namespace]);

    for &wiped in &[target_primary, target_b] {
        for &src in &moving.source {
            set_link_drops(&mut moving.sim, wiped, src, Some(is_moved_transfer_request));
        }
    }
    moving.sim.replica_restart(target_c);

    let third_staged = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        let record = moving.record(op_id);
        assert_eq!(
            record.phase,
            MovePhase::Staging,
            "move must stay in Staging while wiped learners hold no copy: {record:?}"
        );
        record.staged_nodes & (1 << target_c) != 0
    });
    assert!(third_staged, "third learner {target_c} must stage");
    for _ in 0..300 {
        moving.sim.step();
        assert_eq!(
            moving.record(op_id).phase,
            MovePhase::Staging,
            "source must not seal while wiped learners still await transfer"
        );
    }
    assert!(
        moving.try_send(),
        "source must keep serving writes while wiped learners have not re-staged"
    );

    clear_all_link_drops(&mut moving.sim);
    let completed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(op_id).phase == MovePhase::Completed
    });
    assert!(
        completed,
        "move must complete once wiped learners can transfer: {:?}",
        moving.record(op_id)
    );
}

#[test]
fn given_a_partial_move_when_the_only_learner_with_the_cut_loses_its_copy_should_not_report_cut_committed()
 {
    let mut moving = placed_with_copies(PROOF_SEED + 20, 5, 3, &|source, idle| {
        vec![source[0], idle[0], idle[1]]
    });
    moving.send_stored_prefix();
    let staying = moving.source[0];
    let leaving_a = moving.source[1];
    let leaving_b = moving.source[2];
    let learner_a = moving.target[1];
    let learner_b = moving.target[2];
    moving.primary_node = learner_a;

    let op_id = moving.admit();
    if moving.source_primary(&moving.record(op_id)) == Some(staying) {
        moving.sim.replica_crash(staying);
        let moved_primary = (0..SETUP_STEPS).any(|_| {
            moving.sim.step();
            moving
                .source_primary(&moving.record(op_id))
                .is_some_and(|primary| primary == leaving_a || primary == leaving_b)
        });
        assert!(moved_primary, "a leaving voter must lead the source");
        moving.sim.replica_restart(staying);
    }
    let source_primary = moving
        .source_primary(&moving.record(op_id))
        .expect("leaving source primary");

    let drained = (0..SETUP_STEPS).any(|_| {
        moving.sim.step();
        let drains = moving.drains(&moving.record(op_id));
        if drains {
            moving.set_source_drops(staying, Some(is_moved_group));
            moving.set_source_drops(learner_b, Some(is_moved_group));
            for peer in 0..moving.sim.replica_count {
                if peer != source_primary {
                    let drop: fn(&Packet) -> bool = if peer == staying || peer == learner_b {
                        is_moved_or_non_moved_request
                    } else {
                        is_non_moved_request
                    };
                    set_link_drops(&mut moving.sim, source_primary, peer, Some(drop));
                }
            }
        }
        drains
    });
    assert!(drained, "partial move never drained");

    let confirmed_by_learner_a = (0..SETUP_STEPS).any(|_| {
        moving.sim.step();
        moving.committed_cut(source_primary).is_some()
            && moving.with_copy(source_primary, |copy| {
                copy.learner_staged(learner_a, 0, partitions::handover::TARGET_READY_LAG_MAX)
            }) == Some(true)
    });
    assert!(confirmed_by_learner_a, "learner_a must confirm cut_op");
    assert_eq!(moving.record(op_id).phase, MovePhase::Staging);
    assert_eq!(moving.committed_cut(staying), None);
    assert_eq!(moving.committed_cut(learner_b), None);

    moving.sim.replica_crash(learner_a);
    moving
        .sim
        .replica_restart_losing_partitions(learner_a, &[moving.namespace]);
    for &src in &moving.source {
        set_link_drops(
            &mut moving.sim,
            learner_a,
            src,
            Some(is_moved_transfer_request),
        );
    }

    // Reopen metadata requests from source_primary while keeping staying and learner_b isolated.
    for peer in 0..moving.sim.replica_count {
        if peer != source_primary {
            let drop: Option<fn(&Packet) -> bool> = if peer == staying || peer == learner_b {
                Some(is_moved_group)
            } else {
                None
            };
            set_link_drops(&mut moving.sim, source_primary, peer, drop);
        }
    }

    for _ in 0..300 {
        moving.sim.step();
        assert_eq!(
            moving.record(op_id).phase,
            MovePhase::Staging,
            "metadata must not record CutCommitted when no target holds the cut"
        );
    }

    clear_all_link_drops(&mut moving.sim);
    let completed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(op_id).phase == MovePhase::Completed
    });
    assert!(
        completed,
        "move must complete after network heals: {:?}",
        moving.record(op_id)
    );
}

fn wait_for_cut_committed(moving: &mut Moving, operation_id: u64) -> u64 {
    (0..MOVE_STEPS)
        .find_map(|_| {
            moving.sim.step();
            let MovePhase::CutCommitted { cut_op, .. } = moving.record(operation_id).phase else {
                return None;
            };
            Some(cut_op)
        })
        .expect("source never committed cut")
}

fn hold_learner_progress(moving: &mut Moving, incoming: &[u8], source: &[u8]) {
    for &learner in incoming {
        for &peer in source {
            set_link_drops(&mut moving.sim, learner, peer, Some(is_moved_progress));
        }
    }
}

fn wait_learners_stage_prefix(moving: &mut Moving, incoming: &[u8], committed: u64) {
    let staged = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        incoming.iter().all(|&node| {
            moving
                .with_copy(node, |copy| copy.consensus().commit_min() >= committed)
                .unwrap_or(false)
        })
    });
    assert!(staged, "learners never staged initial prefix");
}

fn set_peer_moved_drops(
    sim: &mut Simulator,
    node: u8,
    peers: &[u8],
    filter: Option<fn(&Packet) -> bool>,
) {
    for &peer in peers {
        if peer != node {
            set_link_drops(sim, peer, node, filter);
            set_link_drops(sim, node, peer, filter);
        }
    }
}

fn wait_copy_holds_uncommitted(moving: &mut Moving, node: u8, committed: u64, uncommitted: u64) {
    let held = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving
            .with_copy(node, |copy| {
                let consensus = copy.consensus();
                consensus.status() == Status::Normal
                    && consensus.commit_min() == committed
                    && consensus.commit_max() == committed
                    && copy.log.journal().inner.header_by_op(uncommitted).is_some()
            })
            .unwrap_or(false)
    });
    assert!(held, "node {node} never journaled uncommitted op");
}

fn wait_learners_staged_on_primary(moving: &mut Moving, primary: u8, incoming: &[u8]) {
    let staged = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        incoming.iter().all(|&learner| {
            moving
                .with_copy(primary, |copy| {
                    copy.learner_staged(learner, 0, partitions::handover::TARGET_READY_LAG_MAX)
                })
                .unwrap_or(false)
        })
    });
    assert!(staged, "primary never verified restarted learners");
}

#[test]
fn given_learners_holding_an_uncommitted_op_below_a_missed_cut_when_only_a_retained_donor_is_reachable_should_repair_and_confirm()
 {
    let mut moving = placed(DISJOINT_SEED, 6, &|_, idle| {
        idle.iter().copied().take(3).collect()
    });
    for _ in 0..SENDS_BEFORE {
        moving.send_until_acked();
    }
    let source = moving.source.clone();
    let incoming = moving.incoming();
    let committed = moving
        .with_copy(source[0], |copy| copy.consensus().commit_min())
        .expect("primary copy");

    hold_learner_progress(&mut moving, &incoming, &source);
    let operation_id = moving.admit();
    wait_learners_stage_prefix(&mut moving, &incoming, committed);

    let primary = moving
        .source_primary(&moving.record(operation_id))
        .expect("source primary in staging");
    let primary_view = moving
        .with_copy(primary, |copy| copy.consensus().view())
        .expect("primary view");
    let isolated_backup = source[usize::try_from((primary_view + 1) % 3).expect("index")];
    let donor = *source
        .iter()
        .find(|&&node| node != primary && node != isolated_backup)
        .expect("retained donor");
    let uncommitted_op = committed + 1;

    for &peer in &source {
        if peer != primary {
            set_link_drops(&mut moving.sim, peer, primary, Some(is_moved_prepare_ok));
        }
    }
    submit_one_send(&mut moving, primary);
    let primary_prepared = (0..SETUP_STEPS).any(|_| {
        moving.sim.step();
        moving
            .with_copy(primary, |copy| {
                let consensus = copy.consensus();
                consensus.commit_min() == committed
                    && consensus.sequencer().current_sequence() == uncommitted_op
            })
            .unwrap_or(false)
    });
    assert!(primary_prepared, "primary never prepared uncommitted op");

    for &learner in &incoming {
        moving.sim.replica_crash(learner);
        moving.sim.replica_restart(learner);
    }
    for &learner in &incoming {
        wait_copy_holds_uncommitted(&mut moving, learner, committed, uncommitted_op);
    }

    for &learner in &incoming {
        for &peer in &source {
            set_link_drops(&mut moving.sim, learner, peer, None);
        }
    }
    wait_learners_staged_on_primary(&mut moving, primary, &incoming);

    for &learner in &incoming {
        for &peer in &source {
            set_link_drops(&mut moving.sim, peer, learner, Some(is_moved_or_commit));
        }
    }
    for &peer in &source {
        if peer != primary {
            set_link_drops(&mut moving.sim, peer, primary, None);
        }
    }

    let cut_op = wait_for_cut_committed(&mut moving, operation_id);
    assert!(cut_op > uncommitted_op);

    for &learner in &incoming {
        for &peer in &source {
            let filter: Option<fn(&Packet) -> bool> = (peer != donor).then_some(is_moved_or_commit);
            set_link_drops(&mut moving.sim, peer, learner, filter);
            set_link_drops(&mut moving.sim, learner, peer, filter);
        }
    }
    moving.sim.replica_crash(primary);

    let confirmed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        matches!(
            moving.record(operation_id).phase,
            MovePhase::Confirmed { .. } | MovePhase::Completed
        )
    });
    assert!(
        confirmed,
        "learners with an uncommitted op below cut {cut_op} must repair from retained donor: {:?}",
        moving.record(operation_id)
    );
}

#[test]
fn given_a_staying_voter_holding_an_uncommitted_op_below_a_missed_cut_when_links_heal_should_repair_from_leaving_voter_before_grace()
 {
    let mut moving = placed_with_copies(SHARED_SEED, 6, 5, &|source, idle| {
        let mut target = source.to_vec();
        *target.last_mut().expect("five copies") = idle[0];
        target
    });
    for _ in 0..SENDS_BEFORE {
        moving.send_until_acked();
    }
    let source = moving.source.clone();
    let incoming = moving.incoming();
    let primary = source[0];
    let leaving = *source
        .iter()
        .find(|node| !moving.target.contains(node))
        .expect("leaving voter");
    let victim = *source
        .iter()
        .find(|&&node| node != primary && node != leaving)
        .expect("staying backup");
    let all_nodes: Vec<u8> = (0..moving.sim.replica_count).collect();

    hold_learner_progress(&mut moving, &incoming, &source);
    let operation_id = moving.admit();
    let committed = moving
        .with_copy(primary, |copy| copy.consensus().commit_min())
        .expect("primary copy");
    wait_learners_stage_prefix(&mut moving, &incoming, committed);
    let victim_ready = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.with_copy(victim, |copy| copy.consensus().commit_min() == committed) == Some(true)
    });
    assert!(victim_ready, "staying voter never settled initial prefix");

    submit_one_send(&mut moving, primary);
    wait_copy_holds_uncommitted(&mut moving, victim, committed, committed + 1);
    set_peer_moved_drops(
        &mut moving.sim,
        victim,
        &all_nodes,
        Some(is_moved_or_commit),
    );
    for &learner in &incoming {
        for &peer in &source {
            if peer != victim {
                set_link_drops(&mut moving.sim, learner, peer, None);
            }
        }
    }

    let target_epoch = moving.record(operation_id).target.epoch;
    let others_entered = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        matches!(
            moving.record(operation_id).phase,
            MovePhase::Confirmed { .. }
        ) && moving
            .target
            .iter()
            .filter(|&&node| node != victim)
            .all(|&node| {
                moving
                    .state(node)
                    .is_some_and(|(_, _, epoch)| epoch == target_epoch)
            })
    });
    assert!(others_entered, "target peers never entered and confirmed");

    set_peer_moved_drops(&mut moving.sim, victim, &all_nodes, None);
    let start = moving.sim.executor.timer().monotonic_now();
    let entered = (0..REBUILD_STEPS).any(|_| {
        moving.sim.step();
        moving
            .state(victim)
            .is_some_and(|(status, _, epoch)| status == Status::Normal && epoch == target_epoch)
    });
    assert!(entered, "staying voter never entered target epoch");
    let elapsed = moving
        .sim
        .executor
        .timer()
        .monotonic_now()
        .saturating_duration_since(start);
    assert!(
        elapsed < Duration::from_secs(20),
        "staying voter should repair directly before the 30s stranded-copy grace, took {elapsed:?}"
    );
}

fn prepare_partial_cut_with_retired_holder(moving: &mut Moving) -> (u64, u64, u64, u8, u8, u8, u8) {
    let last_committed = moving.acks.last().expect("initial acks").op;
    let source = moving.source.clone();
    let (old_primary, staying_holder, leaving) = (source[0], source[1], source[2]);
    let incoming = moving.incoming()[0];
    moving.primary_node = incoming;

    let caught_up = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        source.iter().all(|&node| {
            moving.with_copy(node, |copy| copy.consensus().commit_min() >= last_committed)
                == Some(true)
        })
    });
    assert!(caught_up, "source copies never caught up");

    set_link_drops(
        &mut moving.sim,
        incoming,
        old_primary,
        Some(is_moved_progress),
    );
    let operation = moving.admit();
    let target_epoch = moving.record(operation).target.epoch;
    let installed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.with_copy(incoming, |copy| {
            copy.consensus().is_learner()
                && copy.consensus().commit_min() >= last_committed
                && copy.durable_applied_op() == Some(last_committed)
        }) == Some(true)
    });
    assert!(installed, "incoming never installed prefix");

    set_peer_moved_drops(
        &mut moving.sim,
        old_primary,
        &[staying_holder, leaving, incoming],
        Some(is_moved_frame),
    );
    moving.sim.discover_partition_contexts(&moving.client);
    let stale_request = moving
        .client
        .send_messages(moving.namespace, &[Bytes::from_static(b"stale-at-cut")]);
    moving.sim.submit_request(
        moving.client.client_id(),
        old_primary,
        stale_request.into_generic(),
    );
    let cut_op_expected = last_committed + 1;
    let prepared = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.with_copy(old_primary, |copy| {
            copy.consensus().sequencer().current_sequence() == cut_op_expected
                && copy.consensus().commit_min() == last_committed
        }) == Some(true)
    });
    assert!(prepared, "old_primary never prepared stale op");

    let drained = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        let drains = moving.drains(&moving.record(operation));
        if drains {
            set_peer_moved_drops(
                &mut moving.sim,
                incoming,
                &[staying_holder, leaving],
                Some(is_moved_frame),
            );
        }
        drains
    });
    assert!(drained, "source never drained in view >= 1");

    let cut_op = wait_for_cut_committed(moving, operation);
    assert_eq!(cut_op, cut_op_expected);
    (
        operation,
        target_epoch,
        cut_op,
        old_primary,
        staying_holder,
        leaving,
        incoming,
    )
}

#[test]
fn given_a_partial_replacement_cut_when_the_only_target_holder_is_retired_should_refuse_writes_and_preserve_cut()
 {
    let mut moving = placed_with_copies(PARTIAL_BYPASS_SEED, 4, 3, &|source, idle| {
        vec![source[0], source[1], idle[0]]
    });
    for _ in 0..SENDS_BEFORE {
        moving.send_until_acked();
    }
    let (operation, target_epoch, cut_op, old_primary, staying_holder, leaving, incoming) =
        prepare_partial_cut_with_retired_holder(&mut moving);

    moving.persist_applied_metadata(&[old_primary, incoming]);
    for &node in &[staying_holder, old_primary, incoming] {
        moving.sim.replica_crash(node);
    }
    clear_all_link_drops(&mut moving.sim);
    moving
        .sim
        .replica_restart_retiring(old_primary, &[staying_holder]);
    moving
        .sim
        .replica_restart_retiring(incoming, &[staying_holder]);

    let mut writes_sent = 0usize;
    for step in 0..3_000 {
        let replies = moving.sim.step();
        for reply in replies {
            assert!(
                reply.header().status != 0,
                "target group must not acknowledge client writes before confirming cut: {reply:?}"
            );
        }
        if step >= 450 && step % 5 == 0 {
            let req = moving.client.send_messages(
                moving.namespace,
                &[Bytes::from_static(b"must-not-overwrite-cut")],
            );
            moving
                .sim
                .submit_request(moving.client.client_id(), old_primary, req.into_generic());
            writes_sent += 1;
        }
        for &node in &[old_primary, incoming] {
            let violated = moving.with_copy(node, |copy| {
                copy.consensus().configuration_epoch() == target_epoch
                    && copy.handover().map(Handover::epoch)
                        != Some(ConfigurationEpoch::from(target_epoch))
                    && copy.consensus().commit_min() >= cut_op
                    && copy.open_cut().is_none()
            });
            assert_ne!(
                violated,
                Some(true),
                "node {node} committed past cut_op {cut_op} without holding or confirming the cut"
            );
        }
    }
    assert!(writes_sent > 0);
    assert_eq!(
        moving.with_copy(leaving, |copy| copy.open_cut().is_some()),
        Some(true),
        "leaving source copy must still hold the cut"
    );
    assert!(
        matches!(
            moving.record(operation).phase,
            MovePhase::CutCommitted { .. }
        ),
        "move must remain in CutCommitted without overwriting cut_op"
    );
}

#[test]
fn given_a_target_backup_with_paused_file_syncs_when_confirm_commits_should_withhold_witness_and_keep_donor()
 {
    let mut moving = placed(SHARED_SEED, 4, &one_copy_replaced);
    for _ in 0..SENDS_BEFORE {
        moving.send_until_acked();
    }
    let donor = *moving
        .source
        .iter()
        .find(|node| !moving.target.contains(node))
        .expect("departing source donor");
    let backup = moving.witness_node();
    let operation_id = moving.admit();

    let mut paused = false;
    let mut confirmed_by_quorum = false;

    for _ in 0..MOVE_STEPS {
        let record = moving.record(operation_id);
        if matches!(record.phase, MovePhase::CutCommitted { .. })
            && !paused
            && moving
                .state(backup)
                .is_some_and(|(_, _, epoch)| epoch == record.target.epoch)
        {
            moving.sim.replicas[usize::from(backup)]
                .partition_storage
                .pause_file_syncs();
            paused = true;
        }
        if paused && matches!(record.phase, MovePhase::Confirmed { .. }) {
            confirmed_by_quorum = true;
            break;
        }
        moving.sim.step();
    }
    assert!(paused, "backup never entered target epoch");
    assert!(
        confirmed_by_quorum,
        "target quorum never committed confirmation"
    );

    for _ in 0..500 {
        moving.sim.step();
        let record = moving.record(operation_id);
        assert_eq!(
            record.acked_nodes & node_mask(&[backup]),
            0,
            "backup {backup} must not witness while its file syncs are paused: {record:?}"
        );
        assert!(
            moving.with_copy(donor, |_| ()).is_some(),
            "donor {donor} must keep its copy until backup {backup} syncs"
        );
    }

    moving.sim.replicas[usize::from(backup)]
        .partition_storage
        .resume();
    let completed = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        moving.record(operation_id).phase == MovePhase::Completed
    });
    assert!(
        completed,
        "move must complete once backup {backup} resumes file syncs: {:?}",
        moving.record(operation_id)
    );
}
