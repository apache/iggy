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
use consensus::target_view_after;
use iggy_binary_protocol::{CommitReplyEntry, CommitReplyHeader, Operation};
use server_common::sharding::METADATA_GROUP;
use shard::commit_batch;

const ENTRY_SEED: u64 = 0x5EED_E471;
/// Each superblock write of the designated primary takes this long once it
/// joins the source's view change, so it still writes when metadata releases
/// the cut and the primary enters the target.
const SLOW_WRITE: Duration = Duration::from_secs(10);

#[test]
fn given_a_lost_cut_confirmation_when_the_learner_enters_should_retry_to_the_source_primary() {
    const RETRY_BOUND: Duration = Duration::from_secs(3);
    let mut moving =
        placed_with_copies(SHARED_SEED, 3, 2, &|source, idle| vec![source[0], idle[0]]);
    let primary = moving.target[0];
    let learner = moving.target[1];
    moving.primary_node = primary;
    moving.send_until_acked();
    let operation = moving.admit();
    let target_epoch = moving.record(operation).target.epoch;
    step_until(&mut moving, "source never drained", |moving| {
        moving.with_copy(primary, |copy| copy.handover_drain_deadline().is_some()) == Some(true)
    });
    set_link_drops(
        &mut moving.sim,
        learner,
        primary,
        Some(|packet| {
            packet.message.header().command == Command::PrepareProgress && is_moved_group(packet)
        }),
    );
    step_until(&mut moving, "learner never entered", |moving| {
        moving
            .state(learner)
            .is_some_and(|(_, _, epoch)| epoch == target_epoch)
    });
    assert_eq!(
        moving.with_copy(primary, IggyPartition::sealed_source),
        Some(true)
    );
    set_link_drops(&mut moving.sim, learner, primary, None);
    let deadline = moving.sim.executor.timer().monotonic_now() + RETRY_BOUND;
    step_until(
        &mut moving,
        "the source never received the retry",
        |moving| {
            assert!(
                moving.sim.executor.timer().monotonic_now() < deadline,
                "waited for the cut timeout"
            );
            moving
                .state(primary)
                .is_some_and(|(_, _, epoch)| epoch == target_epoch)
        },
    );
    moving.send_until_acked();
}

#[test]
fn given_a_source_vote_waiting_for_a_slow_write_when_the_designated_primary_enters_the_target_should_keep_its_view()
 {
    let mut moving = placed(ENTRY_SEED, 4, &|source, idle| {
        vec![source[0], source[1], idle[0]]
    });
    let (primary, designated, outgoing) = (moving.source[0], moving.source[1], moving.source[2]);
    let incoming = moving.target[2];
    moving.primary_node = designated;
    moving.send_until_acked();
    let movement = moving.admit();
    let target_epoch = moving.record(movement).target.epoch;
    step_until(&mut moving, "the incoming node never staged", |moving| {
        moving.record(movement).staged_nodes & (1 << incoming) != 0
    });
    // Staged reports are transition reports too, so the hold starts after them.
    route(&mut moving, &[], true);
    step_until(
        &mut moving,
        "the cut never committed on every source copy",
        |moving| {
            moving.source.iter().all(|node| {
                moving.with_copy(*node, |copy| {
                    copy.handover().and_then(Handover::open_cut).is_some()
                }) == Some(true)
            })
        },
    );
    let target_view = moving
        .with_copy(designated, |copy| {
            let cut = copy.open_cut()?;
            target_view_after(
                copy.consensus().view(),
                cut.target.members().nodes(),
                designated,
            )
        })
        .flatten()
        .expect("the designated node leads a later view");

    hold_a_source_vote_behind_a_slow_write(&mut moving, primary, designated, outgoing, target_view);

    let links = source_links_except(&moving.source, &[(outgoing, designated)]);
    route(&mut moving, &links, false);
    let mut waited_at_entry = false;
    let entered = (0..MOVE_STEPS).find_map(|_| {
        waited_at_entry =
            moving.with_copy(designated, IggyPartition::read_history_is_changing) == Some(true);
        moving.sim.step();
        moving
            .with_copy(designated, |copy| {
                let consensus = copy.consensus();
                (consensus.configuration_epoch() == target_epoch)
                    .then(|| (consensus.status(), consensus.is_primary(), consensus.view()))
            })
            .flatten()
    });
    assert_eq!(
        entered,
        Some((Status::Normal, true, target_view)),
        "node {designated} never led the target's first view"
    );
    assert!(
        waited_at_entry,
        "the source votes replayed before node {designated} entered the target"
    );

    // The target backups stop hearing a primary that writes this long and may
    // elect another. Only the frames that this node held back at entry may act.
    let inbound: Vec<(u8, u8)> = (0..moving.sim.replica_count)
        .filter(|node| *node != designated)
        .map(|node| (node, designated))
        .collect();
    route(&mut moving, &inbound, false);
    let settled = (0..MOVE_STEPS).find_map(|_| {
        moving.sim.step();
        moving
            .with_copy(designated, |copy| {
                let consensus = copy.consensus();
                (!copy.history_is_busy() && !copy.read_history_is_changing()).then(|| {
                    (
                        consensus.configuration_epoch(),
                        consensus.status(),
                        consensus.is_primary(),
                        consensus.view(),
                    )
                })
            })
            .flatten()
    });
    assert_eq!(
        settled,
        Some((target_epoch, Status::Normal, true, target_view)),
        "a source vote moved node {designated} out of the target's first view"
    );
}

/// Split the source copies until `designated` joins a vote of `outgoing` more
/// than one view past the first view of the target, and writes that view
/// slowly. The source votes that follow wait for the write. Metadata holds
/// every transition report all along, so the cut is not released yet.
fn hold_a_source_vote_behind_a_slow_write(
    moving: &mut Moving,
    primary: u8,
    designated: u8,
    outgoing: u8,
    target_view: u32,
) {
    let source = moving.source.clone();
    let split = source_links_except(&source, &[]);
    route(moving, &split, true);
    step_until(moving, "the source primary kept view 0", |moving| {
        moving.with_copy(primary, |copy| copy.consensus().status() != Status::Normal) == Some(true)
    });
    // Without the designated primary, the other source copies pass the first
    // view of the target.
    let links = source_links_except(&source, &[(primary, outgoing), (outgoing, primary)]);
    route(moving, &links, true);
    step_until(
        moving,
        "the outgoing node never led a later view",
        |moving| {
            moving.with_copy(outgoing, |copy| {
                let consensus = copy.consensus();
                consensus.status() == Status::Normal
                    && consensus.is_primary()
                    && consensus.view() > target_view
            }) == Some(true)
        },
    );
    route(moving, &split, true);
    step_until(moving, "the outgoing node never left its view", |moving| {
        moving.with_copy(outgoing, |copy| {
            let consensus = copy.consensus();
            consensus.status() == Status::ViewChange && consensus.view() > target_view + 1
        }) == Some(true)
    });
    // The vote of the outgoing node is more than one view ahead, so the
    // designated primary joins it and writes the view. The votes that follow
    // wait for that write.
    set_write_delay(moving, designated, SLOW_WRITE);
    route(
        moving,
        &source_links_except(&source, &[(outgoing, designated)]),
        true,
    );
    step_until(moving, "no source vote waited for the write", |moving| {
        moving.with_copy(designated, |copy| {
            copy.consensus().view() > target_view + 1 && copy.read_history_is_changing()
        }) == Some(true)
    });
    set_write_delay(moving, designated, Duration::ZERO);
}

/// Each link from one source copy to another, but the `open` ones.
fn source_links_except(source: &[u8], open: &[(u8, u8)]) -> Vec<(u8, u8)> {
    source
        .iter()
        .flat_map(|from| source.iter().map(move |to| (*from, *to)))
        .filter(|link| link.0 != link.1 && !open.contains(link))
        .collect()
}

fn step_until(moving: &mut Moving, failure: &str, done: impl Fn(&Moving) -> bool) {
    let reached = (0..MOVE_STEPS).any(|_| {
        moving.sim.step();
        done(moving)
    });
    assert!(reached, "{failure}: {:?}", moving.states());
}

fn set_write_delay(moving: &Moving, node: u8, delay: Duration) {
    moving.sim.replicas[usize::from(node)]
        .partition_superblocks
        .borrow()
        .get(&moving.namespace)
        .expect("the node holds a superblock of the moved partition")
        .1
        .set_write_delay(moving.sim.executor.timer(), delay);
}

/// Drop the frames of the moved group on the `blocked` links, and while `held`
/// every metadata prepare of a transition report, which keeps metadata from
/// committing the cut.
fn route(moving: &mut Moving, blocked: &[(u8, u8)], held: bool) {
    let nodes = moving.sim.replica_count;
    for from in 0..nodes {
        for to in (0..nodes).filter(|to| *to != from) {
            let drops: Option<fn(&Packet) -> bool> = match (blocked.contains(&(from, to)), held) {
                (true, true) => Some(is_transition_report_or_moved),
                (true, false) => Some(is_moved_frame),
                (false, true) => Some(is_transition_report),
                (false, false) => None,
            };
            set_link_drops(&mut moving.sim, from, to, drops);
        }
    }
}

fn is_transition_report_or_moved(packet: &Packet) -> bool {
    is_transition_report(packet) || is_moved_frame(packet)
}

/// A repair resends the prepare it carries, so both frames are held.
fn is_transition_report(packet: &Packet) -> bool {
    let command = packet.message.header().command;
    (command == Command::Prepare || command == Command::RepairPrepare) && {
        let header: &PrepareHeader =
            bytemuck::checked::from_bytes(&packet.message.as_slice()[..size_of::<PrepareHeader>()]);
        header.group == METADATA_GROUP && header.operation == Operation::ReportClusterTransition
    }
}

/// The bus sends one frame per entry of a commit batch, so the batches of the
/// moved group's heartbeats are its frames too.
fn is_moved_frame(packet: &Packet) -> bool {
    is_moved_group(packet)
        || is_commit_for(packet, MOVED_GROUP.get())
        || is_moved_commit_reply(packet)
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
