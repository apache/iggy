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

//! Cut repair across link faults that the integration harness cannot
//! place on a single link.

use crate::Simulator;
use crate::client::SimClient;
use crate::membership_growth_tests::{
    admit_and_bind, drive_membership, initial_voters, manage, streams,
};
use crate::metadata_read_frontier_tests::commit_write;
use crate::packet::{Packet, PacketSimulatorOptions, ProcessId};
use crate::partition_repair_driver_tests::{hook_link, prepare_for, step_until_true};
use consensus::{Consensus, VsrConsensus};
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ReportClusterTransitionRequest, WireClusterAction,
    WirePromoteMetadataVoters,
};
use iggy_binary_protocol::{
    Command, Operation, PrepareHeader, RoutedRequestHeader, WireDecode, WireEncode,
};
use iggy_common::UserStatus;
use server_common::Message;
use server_common::sharding::METADATA_GROUP;
use std::cell::Cell;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};

const SEED: u64 = 24_611;
/// The voter that wins a view of the old epoch, journals its own op at the
/// cut op and crashes before any other voter hears of that view.
const DEPOSED: u8 = 1;
const LEARNER: u8 = 3;
const QUIET_STEPS: u32 = 20_000;
/// A learner of [`four_voters`].
const FOLLOWER: u8 = 4;
/// The stream of the prepare that no quorum stores.
const DEAD_STREAM: &str = "never-committed";
/// How long the frames of a stalled link stay held after the learner took the
/// committed op.
const LATE_DELIVERY_STEPS: u32 = 150;

/// The op of the last metadata cut prepare that [`drop_cut`] dropped.
static DROPPED_CUT: AtomicU64 = AtomicU64::new(0);
thread_local! {
    /// The op whose `RepairPrepare` [`hold_from_body`] starts to hold at.
    static HELD_OP: Cell<u64> = const { Cell::new(0) };
    /// Whether [`hold_from_body`] holds every frame.
    static HOLDING: Cell<bool> = const { Cell::new(false) };
}

#[test]
fn given_a_stale_entry_of_a_later_view_when_the_cut_commits_below_it_should_enter_the_target_epoch()
{
    let (mut sim, client) = initial_voters(SEED);
    start_learner(&mut sim, &client, LEARNER);
    hook_link(&mut sim, 0, 1, drop_cut);
    hook_link(&mut sim, 0, 2, drop_cut);
    promote(&mut sim, &client, 10, &[LEARNER]);
    let below_cut = |sim: &Simulator| {
        let cut = DROPPED_CUT.load(Ordering::Relaxed);
        cut != 0 && [1, 2].iter().all(|node| commit_min(sim, *node) + 1 == cut)
    };
    assert!(step_until_true(&mut sim, QUIET_STEPS, below_cut));
    let cut_op = DROPPED_CUT.load(Ordering::Relaxed);

    // Nodes 1 and 2 elect node 1, and its `StartView` never leaves.
    cut_off(&mut sim, &[0], &[1, 2, LEARNER]);
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        sim.metadata_consensus(usize::from(DEPOSED))
            .is_some_and(|group| group.is_primary() && group.is_normal() && group.log_view() > 0)
    }));
    cut_off(&mut sim, &[DEPOSED], &[2, LEARNER]);
    journal_stranded_write(
        &mut sim,
        &client,
        DEPOSED,
        cut_op,
        client.create_user(
            "stale-entry",
            "stale-password",
            UserStatus::Active.as_code(),
        ),
    );
    let stale = journal_header(&sim, DEPOSED, cut_op).expect("the stale entry");
    sim.replica_crash(DEPOSED);

    for to in [1, 2] {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(to)) = None;
    }
    split(&mut sim, &[0], &[2, LEARNER], true);
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        [0, 2, LEARNER].iter().all(|node| epoch(sim, *node) == 1)
    }));
    let committed = journal_header(&sim, 0, cut_op).expect("the committed cut");
    assert_ne!(committed.checksum, stale.checksum);
    assert!(stale.view > committed.view);

    split(&mut sim, &[DEPOSED], &[0, 2, LEARNER], true);
    sim.replica_restart(DEPOSED);
    drive_membership(&sim, DEPOSED);
    assert!(
        step_until_true(&mut sim, QUIET_STEPS, |sim| epoch(sim, DEPOSED) == 1),
        "the deposed primary stayed in epoch 0 at commit {}",
        commit_min(&sim, DEPOSED)
    );

    // The deposed primary votes in the target epoch, so a write commits with
    // one of its four voters stopped.
    let leader = sim.metadata_primary_index().expect("a target primary");
    let stopped = if leader == 0 { 2 } else { 0 };
    sim.replica_crash(stopped);
    let leader = sim.metadata_primary_index().expect("a target primary");
    commit_write(
        &mut sim,
        client.client_id(),
        leader,
        client.create_stream("with-three-of-four"),
    );
}

#[test]
fn given_a_learner_that_adopted_a_dead_head_when_the_cut_history_replaces_it_should_enter_the_target_epoch()
 {
    let (mut sim, client, leader, _dead_op) = learner_behind_a_dead_head();
    // The stalled frames never arrive, and their sender stops.
    *sim.network
        .link_capture_packet_fn(ProcessId::Replica(0), ProcessId::Replica(FOLLOWER)) = None;
    let _dropped = sim.network.take_captured();
    sim.replica_crash(0);
    let write = commit_write(
        &mut sim,
        client.client_id(),
        leader,
        client.create_stream("after-the-change"),
    );
    let caught_up =
        |sim: &Simulator| epoch(sim, FOLLOWER) == 1 && commit_min(sim, FOLLOWER) >= write;
    if !step_until_true(&mut sim, QUIET_STEPS, caught_up) {
        sim.replica_crash(FOLLOWER);
        sim.replica_restart(FOLLOWER);
        drive_membership(&sim, FOLLOWER);
    }
    assert!(
        step_until_true(&mut sim, QUIET_STEPS, caught_up),
        "the learner stayed in epoch {} at commit {} of {write}",
        epoch(&sim, FOLLOWER),
        commit_min(&sim, FOLLOWER)
    );
}

#[test]
fn given_a_learner_that_adopted_a_dead_head_when_its_body_arrives_late_should_not_apply_it() {
    let (mut sim, client, leader, dead_op) = learner_behind_a_dead_head();
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        commit_max(sim, FOLLOWER) >= dead_op
    }));
    for _ in 0..LATE_DELIVERY_STEPS {
        sim.step();
    }
    *sim.network
        .link_capture_packet_fn(ProcessId::Replica(0), ProcessId::Replica(FOLLOWER)) = None;
    for packet in sim.network.take_captured() {
        sim.network.resubmit(packet);
    }
    let write = commit_write(
        &mut sim,
        client.client_id(),
        leader,
        client.create_stream("after-the-change"),
    );
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        assert!(
            !has_stream(sim, FOLLOWER, DEAD_STREAM),
            "the learner applied a prepare that no quorum stored"
        );
        epoch(sim, FOLLOWER) == 1 && commit_min(sim, FOLLOWER) >= write
    }));
}

/// Four voters and a learner that adopted the view of a primary cut off with
/// a prepare that no quorum stored, while the frames from that primary stall
/// at the body of the prepare. The other voters then commit a voter change
/// over that op and enter epoch 1, and the learner reaches them again.
fn learner_behind_a_dead_head() -> (Simulator, SimClient, u8, u64) {
    let (mut sim, client) = four_voters(SEED);
    start_learner(&mut sim, &client, FOLLOWER);
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        commit_min(sim, FOLLOWER) == commit_min(sim, 0)
    }));
    sim.replica_kill(FOLLOWER);
    cut_off(&mut sim, &[0, FOLLOWER], &[1, 2, 3]);
    let dead_op = commit_min(&sim, 0) + 1;
    journal_stranded_write(
        &mut sim,
        &client,
        0,
        dead_op,
        client.create_stream(DEAD_STREAM),
    );
    HELD_OP.set(dead_op);
    HOLDING.set(false);
    *sim.network
        .link_capture_packet_fn(ProcessId::Replica(0), ProcessId::Replica(FOLLOWER)) =
        Some(hold_from_body);
    sim.replica_restart(FOLLOWER);
    drive_membership(&sim, FOLLOWER);
    assert!(step_until_true(&mut sim, QUIET_STEPS, |_| HOLDING.get()));

    let leads = |sim: &Simulator, node: u8| {
        sim.metadata_consensus(usize::from(node))
            .is_some_and(|group| group.is_primary() && group.is_normal())
    };
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        [1, 2, 3].iter().any(|node| leads(sim, *node))
    }));
    let leader = [1, 2, 3]
        .into_iter()
        .find(|node| leads(&sim, *node))
        .expect("a primary of the other voters");
    let removed = if leader == 3 { 2 } else { 3 };
    let kept: Vec<u8> = [1, 2, 3]
        .into_iter()
        .filter(|node| *node != removed)
        .collect();
    manage_on(
        &mut sim,
        &client,
        leader,
        11,
        WireClusterAction::RemoveMetadataVoter {
            node: removed,
            primary_node: leader,
        },
    );
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        kept.iter().all(|node| epoch(sim, *node) == 1)
    }));
    let committed = journal_header(&sim, leader, dead_op).expect("the committed op");
    let dead = journal_header(&sim, 0, dead_op).expect("the dead prepare");
    assert_ne!(committed.checksum, dead.checksum);
    split(&mut sim, &[FOLLOWER], &kept, true);
    (sim, client, leader, dead_op)
}

/// Hold back the `RepairPrepare` of [`HELD_OP`] and every frame after it.
fn hold_from_body(packet: &Packet) -> bool {
    if !HOLDING.get() && packet.message.header().command == Command::RepairPrepare {
        let header: &PrepareHeader =
            bytemuck::checked::from_bytes(&packet.message.as_slice()[..size_of::<PrepareHeader>()]);
        HOLDING.set(header.group == METADATA_GROUP && header.op == HELD_OP.get());
    }
    HOLDING.get()
}

fn four_voters(seed: u64) -> (Simulator, SimClient) {
    let client = SimClient::new(4321);
    let mut sim = Simulator::new(
        4,
        [client.client_id()].into_iter(),
        PacketSimulatorOptions {
            node_count: 5,
            client_count: 1,
            seed,
            ordered: true,
            ..PacketSimulatorOptions::default()
        },
    );
    sim.bind_static_disks();
    sim.register_client_with_primary(&client);
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        (0..4).all(|node| streams(sim, 0).static_binding(node).is_some())
    }));
    for node in 0..4 {
        drive_membership(&sim, node);
    }
    (sim, client)
}

fn manage_on(
    sim: &mut Simulator,
    client: &SimClient,
    node: u8,
    request_id: u128,
    action: WireClusterAction,
) -> u64 {
    let request = ManageClusterRequest {
        request_id,
        expected_revision: streams(sim, usize::from(node)).cluster_revision(),
        action,
    };
    commit_write(
        sim,
        client.client_id(),
        node,
        client.build_request(Operation::ManageCluster, &request.to_bytes()),
    )
}

fn has_stream(sim: &Simulator, node: u8, name: &str) -> bool {
    streams(sim, usize::from(node)).read(|inner| {
        inner
            .items
            .iter()
            .any(|(_, stream)| stream.name.as_ref() == name)
    })
}

fn commit_max(sim: &Simulator, node: u8) -> u64 {
    sim.metadata_consensus(usize::from(node))
        .map_or(0, VsrConsensus::commit_max)
}

fn drop_cut(packet: &Packet) -> bool {
    let Some(header) = prepare_for(packet, METADATA_GROUP) else {
        return false;
    };
    let cut = header.operation == Operation::ReportClusterTransition
        && packet
            .message
            .as_slice()
            .get(size_of::<PrepareHeader>()..)
            .is_some_and(|body| {
                matches!(
                    ReportClusterTransitionRequest::decode_from(body),
                    Ok(ReportClusterTransitionRequest::MetadataCut { .. })
                )
            });
    if cut {
        DROPPED_CUT.store(header.op, Ordering::Relaxed);
    }
    cut
}

/// Send `request` to the isolated primary `node` until it journals an entry
/// at `op`.
fn journal_stranded_write(
    sim: &mut Simulator,
    client: &SimClient,
    node: u8,
    op: u64,
    request: Message<RoutedRequestHeader>,
) {
    let request_id = request.header().request;
    let request = request.into_generic();
    sim.submit_request(client.client_id(), node, request.deep_copy());
    for _ in 0..QUIET_STEPS {
        if journal_header(sim, node, op).is_some() {
            return;
        }
        if sim
            .step()
            .iter()
            .any(|reply| reply.header().request == request_id)
        {
            sim.submit_request(client.client_id(), node, request.deep_copy());
        }
    }
    panic!("the isolated primary never journaled op {op}");
}

fn start_learner(sim: &mut Simulator, client: &SimClient, node: u8) {
    let _admission = admit_and_bind(sim, client, node);
    let voter = &sim.replicas[0];
    let system_root = voter
        .data_dir
        .as_ref()
        .and_then(|_| voter.system_path.parent())
        .map(Path::to_path_buf);
    sim.start_replica(1, system_root.as_deref(), false);
    drive_membership(sim, node);
    assert!(
        sim.metadata_consensus(usize::from(node))
            .is_some_and(VsrConsensus::is_learner)
    );
}

fn promote(sim: &mut Simulator, client: &SimClient, request_id: u128, nodes: &[u8]) -> u64 {
    manage(
        sim,
        client,
        request_id,
        WireClusterAction::PromoteMetadataVoters(WirePromoteMetadataVoters {
            nodes: nodes.to_vec(),
            primary_node: 0,
        }),
    )
}

/// Cut the links between `left` and `right` and drop what they still carry.
fn cut_off(sim: &mut Simulator, left: &[u8], right: &[u8]) {
    split(sim, left, right, false);
    for &from in left {
        for &to in right {
            let (from, to) = (ProcessId::Replica(from), ProcessId::Replica(to));
            sim.network.link_clear(from, to);
            sim.network.link_clear(to, from);
        }
    }
}

fn split(sim: &mut Simulator, left: &[u8], right: &[u8], connected: bool) {
    for &from in left {
        for &to in right {
            let (from, to) = (ProcessId::Replica(from), ProcessId::Replica(to));
            sim.network.set_link_filter(from, to, connected);
            sim.network.set_link_filter(to, from, connected);
        }
    }
}

fn journal_header(sim: &Simulator, node: u8, op: u64) -> Option<PrepareHeader> {
    sim.replicas[usize::from(node)]
        .metadata_journal
        .iter_headers_from(op)
        .into_iter()
        .find(|header| header.op == op)
}

fn commit_min(sim: &Simulator, node: u8) -> u64 {
    sim.metadata_consensus(usize::from(node))
        .map_or(0, VsrConsensus::commit_min)
}

fn epoch(sim: &Simulator, node: u8) -> u64 {
    sim.metadata_consensus(usize::from(node))
        .map_or(0, VsrConsensus::configuration_epoch)
}
