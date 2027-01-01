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
    admit_and_bind, drive_membership, manage, ordered_checkpointing_voters, streams,
};
use crate::metadata_read_frontier_tests::commit_write;
use crate::packet::{Packet, PacketSimulatorOptions, ProcessId};
use crate::partition_repair_driver_tests::{hook_link, prepare_for, step_until_true};
use consensus::{BootstrapPhase, Consensus, VsrConsensus};
use iggy_binary_protocol::requests::cluster::{
    ManageClusterRequest, ReportClusterTransitionRequest, WireClusterAction,
    WirePromoteMetadataVoters,
};
use iggy_binary_protocol::{
    Command, GenericHeader, Operation, PrepareHeader, ReplyHeader, RoutedRequestHeader, WireDecode,
    WireEncode,
};
use iggy_common::{IggyError, UserStatus};
use journal::Journal;
use rand::RngExt;
use rand_xoshiro::Xoshiro256PlusPlus;
use rand_xoshiro::rand_core::SeedableRng;
use server_common::Message;
use server_common::sharding::METADATA_GROUP;
use std::cell::Cell;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;

const SEED: u64 = 24_611;
/// The voter that wins a view of the old epoch, journals its own op at the
/// cut op and crashes before any other voter hears of that view.
const DEPOSED: u8 = 1;
const LEARNER: u8 = 3;
const QUIET_STEPS: u32 = 20_000;
/// The extra one-way delay of the link over which a source voter fetches the
/// snapshot of a target voter.
const SLOW_LINK_TICKS: u64 = 60;
/// When that source voter reaches its donor again.
const FETCH_AT_TICK: u32 = 250;
/// How long a client retries a write on that source voter.
const RETRY_TICKS: u32 = 3_000;
/// A learner of four [`ordered_voters`].
const FOLLOWER: u8 = 4;
/// The stream of the prepare that no quorum stores.
const DEAD_STREAM: &str = "never-committed";
/// How long the frames of a stalled link stay held after the learner took the
/// committed op.
const LATE_DELIVERY_STEPS: u32 = 150;
/// The seeds of [`keep_acknowledged_writes`], which draw the extra one-way
/// delay of each link and when the later primary is cut off.
const ACKNOWLEDGED_SEEDS: [u64; 2] = [SEED, 1];
/// The most extra one-way delay, in ticks, that a seed draws for a link.
const MAX_LINK_DELAY_TICKS: u64 = 8;
/// The most steps that a seed lets the later view run before its primary is
/// cut off.
const MAX_SETTLE_STEPS: u32 = 40;

thread_local! {
    /// The op of the last metadata cut prepare that [`drop_cut`] dropped.
    static DROPPED_CUT: Cell<u64> = const { Cell::new(0) };
    /// The op whose `RepairPrepare` [`hold_from_body`] starts to hold at.
    static HELD_OP: Cell<u64> = const { Cell::new(0) };
    /// Whether [`hold_from_body`] holds every frame.
    static HOLDING: Cell<bool> = const { Cell::new(false) };
}

#[test]
fn given_a_stale_entry_of_a_later_view_when_the_cut_commits_below_it_should_enter_the_target_epoch()
{
    let (mut sim, client) = ordered_voters(SEED, 3);
    start_learner(&mut sim, &client, LEARNER);
    hook_link(&mut sim, 0, 1, drop_cut);
    hook_link(&mut sim, 0, 2, drop_cut);
    promote(&mut sim, &client, 10, &[LEARNER]);
    let below_cut = |sim: &Simulator| {
        let cut = DROPPED_CUT.get();
        cut != 0 && [1, 2].iter().all(|node| commit_min(sim, *node) + 1 == cut)
    };
    assert!(step_until_true(&mut sim, QUIET_STEPS, below_cut));
    let cut_op = DROPPED_CUT.get();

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
fn given_a_replaced_cut_entry_when_clients_got_replies_around_it_should_keep_every_acknowledged_write()
 {
    for seed in ACKNOWLEDGED_SEEDS {
        for (acknowledger, adopted) in [
            (Acknowledger::Source, false),
            (Acknowledger::Source, true),
            (Acknowledger::Later, true),
            (Acknowledger::Reply, true),
            (Acknowledger::Target, false),
            (Acknowledger::Target, true),
        ] {
            keep_acknowledged_writes(seed, acknowledger, adopted);
        }
    }
}

/// The primary that answers the client writes around the cut of
/// [`keep_acknowledged_writes`].
#[derive(Clone, Copy, Debug)]
enum Acknowledger {
    /// Node 0 in view 0, before it prepares the cut.
    Source,
    /// The voter that wins view 1, while node 0 holds a cut prepare that no
    /// other voter stored. That primary journals another op and loses power.
    Later,
    /// [`Acknowledger::Later`], whose primary loses power as soon as the
    /// client holds the reply, so it can return with the acknowledged op
    /// above its commit point.
    Reply,
    /// The primaries of the target epoch, in views newer than the committed
    /// cut prepare, while the voter with the stranded entry is down.
    Target,
}

/// Voters 0, 1 and 2 promote node 3, and node 0 journals the cut without
/// sending it. Nodes 1 and 2 elect one of them, which loses power with ops
/// above its commit point, and node 0 commits a cut with the other voter. The
/// voter that lost power returns through cut repair, which replaces every one
/// of those ops that lost. Cut repair must replace no write that a client got
/// a success reply for, and each of them must be readable on every node of
/// the target epoch.
///
/// Unless the other voter `adopted` the view of the later primary, the view
/// change commits the cut prepare of view 0, so each replaced op is newer than
/// the committed one.
fn keep_acknowledged_writes(seed: u64, acknowledger: Acknowledger, adopted: bool) {
    let context = format!("seed {seed}, {acknowledger:?}, adopted {adopted}");
    let mut rng = Xoshiro256PlusPlus::seed_from_u64(seed);
    let mut cluster = dropped_cut(seed, &mut rng, &context);
    let deposed = strand_later_primary(&mut cluster, &mut rng, acknowledger, adopted, &context);
    let survivor = 3 - deposed;

    for to in [1, 2] {
        *cluster
            .sim
            .network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(to)) = None;
    }
    let kept = [0, survivor, LEARNER];
    split(&mut cluster.sim, &[0], &[survivor, LEARNER], true);
    assert!(
        cluster.step_until(QUIET_STEPS, |sim| {
            kept.iter().all(|node| epoch(sim, *node) == 1)
        }),
        "{context}: nodes {kept:?} never entered the target epoch"
    );
    if matches!(acknowledger, Acknowledger::Target) {
        for index in 0..2 {
            cluster.write_to_primary(&kept, &format!("target-{index}"));
        }
    }

    split(&mut cluster.sim, &[deposed], &kept, true);
    cluster.sim.replica_restart(deposed);
    drive_membership(&cluster.sim, deposed);
    let restarted_commit = commit_min(&cluster.sim, deposed);
    // What cut repair may replace: every op above the commit point that the
    // returned voter recovered.
    let exposed = uncommitted(&cluster.sim, deposed);
    assert!(
        cluster.step_until(QUIET_STEPS, |sim| epoch(sim, deposed) == 1),
        "{context}: node {deposed} stayed in epoch 0"
    );
    follow_returned_voter(&mut cluster, &context);

    let replaced = exposed
        .iter()
        .filter(|header| {
            journal_header(&cluster.sim, deposed, header.op).map(|repaired| repaired.checksum)
                != Some(header.checksum)
        })
        .collect::<Vec<_>>();
    assert!(
        replaced.iter().all(|header| !cluster.acknowledges(header)),
        "{context}: cut repair replaced an acknowledged write among {:?}",
        op_views(replaced.iter().copied())
    );
    if matches!(acknowledger, Acknowledger::Reply) {
        assert!(
            exposed.iter().any(|header| cluster.acknowledges(header)),
            "{context}: node {deposed} returned at commit {restarted_commit} with no \
             acknowledged op above it"
        );
    }
    if !adopted {
        assert!(
            !replaced.is_empty(),
            "{context}: cut repair replaced none of {:?}",
            op_views(&exposed)
        );
        assert!(
            replaced.iter().all(|header| {
                journal_header(&cluster.sim, survivor, header.op)
                    .is_some_and(|committed| committed.view < header.view)
            }),
            "{context}: the committed cut is newer than the replaced ops {:?}",
            op_views(replaced.iter().copied())
        );
    }
}

/// Three ordered voters, with the extra delay of each link drawn from `rng`,
/// and learner 3. Node 0 acknowledges two writes and prepares a cut that it
/// sends to no other voter.
fn dropped_cut(seed: u64, rng: &mut Xoshiro256PlusPlus, context: &str) -> Cluster {
    let (mut sim, client) = ordered_voters(seed, 3);
    for from in 0..=LEARNER {
        for to in (0..=LEARNER).filter(|to| *to != from) {
            *sim.network
                .link_extra_delay(ProcessId::Replica(from), ProcessId::Replica(to)) =
                rng.random_range(0..=MAX_LINK_DELAY_TICKS);
        }
    }
    start_learner(&mut sim, &client, LEARNER);
    let mut cluster = Cluster::new(sim, client);
    for index in 0..2 {
        let name = format!("source-{index}");
        assert!(
            cluster.write(0, &name),
            "{context}: node 0 never acknowledged {name}"
        );
    }
    DROPPED_CUT.set(0);
    hook_link(&mut cluster.sim, 0, 1, drop_cut);
    hook_link(&mut cluster.sim, 0, 2, drop_cut);
    promote(&mut cluster.sim, &cluster.client, 10, &[LEARNER]);
    assert!(
        cluster.step_until(QUIET_STEPS, |sim| {
            let cut = DROPPED_CUT.get();
            cut != 0 && [1, 2].iter().all(|node| commit_min(sim, *node) + 1 == cut)
        }),
        "{context}: node 0 never prepared the cut"
    );
    cluster
}

/// Cut node 0 off, let nodes 1 and 2 elect one of them, and return it once
/// it lost power with ops above its commit point.
fn strand_later_primary(
    cluster: &mut Cluster,
    rng: &mut Xoshiro256PlusPlus,
    acknowledger: Acknowledger,
    adopted: bool,
    context: &str,
) -> u8 {
    cut_off(&mut cluster.sim, &[0], &[1, 2, LEARNER]);
    assert!(
        cluster.step_until(QUIET_STEPS, |sim| later_primary(sim).is_some()),
        "{context}: nodes 1 and 2 elected no primary"
    );
    let deposed = later_primary(&cluster.sim).expect("a primary of a later view");
    let survivor = 3 - deposed;
    if adopted {
        assert!(
            cluster.step_until(QUIET_STEPS, |sim| log_view(sim, survivor) > 0),
            "{context}: node {survivor} never adopted the view of node {deposed}"
        );
        if matches!(acknowledger, Acknowledger::Later | Acknowledger::Reply) {
            assert!(
                cluster.write(deposed, "later"),
                "{context}: node {deposed} never acknowledged a write"
            );
        }
        if !matches!(acknowledger, Acknowledger::Reply) {
            for _ in 0..rng.random_range(0..=MAX_SETTLE_STEPS) {
                cluster.step();
            }
        }
    }
    if !matches!(acknowledger, Acknowledger::Reply) {
        cut_off(&mut cluster.sim, &[deposed], &[survivor, LEARNER]);
        assert_eq!(
            log_view(&cluster.sim, survivor) > 0,
            adopted,
            "{context}: node {survivor} and the view of node {deposed}"
        );
        assert!(
            cluster.strand(deposed, "stranded"),
            "{context}: node {deposed} never journaled the stranded write"
        );
    }
    cluster.sim.replica_crash(deposed);
    deposed
}

/// Acknowledge a write, cut the power of the primary that acknowledged it so
/// that the returned voter votes in the next view, where its repaired log can
/// become the log of that view, and acknowledge another write. Then wait
/// until every node reads every acknowledged write.
fn follow_returned_voter(cluster: &mut Cluster, context: &str) {
    let every_node = [0, 1, 2, LEARNER];
    let leader = cluster.write_to_primary(&every_node, "returned-0");
    let view = cluster
        .sim
        .metadata_consensus(usize::from(leader))
        .map_or(0, VsrConsensus::view);
    cluster.sim.replica_crash(leader);
    cluster.sim.replica_restart(leader);
    drive_membership(&cluster.sim, leader);
    assert!(
        cluster.step_until(QUIET_STEPS, |sim| {
            normal_primary(sim, &every_node).is_some_and(|primary| {
                sim.metadata_consensus(usize::from(primary))
                    .is_some_and(|group| group.view() > view)
            })
        }),
        "{context}: no primary after view {view}"
    );
    cluster.write_to_primary(&every_node, "returned-1");
    for _ in 0..QUIET_STEPS {
        if cluster.unread().is_empty() {
            break;
        }
        cluster.step();
    }
    assert_eq!(
        cluster.unread(),
        Vec::new(),
        "{context}: acknowledged writes that a node of the target epoch cannot read"
    );
}

#[test]
fn given_a_source_primary_that_installs_a_confirmed_cut_when_a_client_retries_should_enter_the_target_epoch()
 {
    let (mut sim, stale) = source_primary_after_install(SEED);
    assert_eq!(
        stale, None,
        "node 1 prepared an op of epoch 0 above the cut"
    );
    sim.network.heal();
    *sim.network
        .link_extra_delay(ProcessId::Replica(0), ProcessId::Replica(1)) = 0;
    assert!(
        step_until_true(&mut sim, QUIET_STEPS, |sim| epoch(sim, 1) == 1),
        "node 1 stayed in epoch 0"
    );
}

/// Voters 0, 1 and 2 promote nodes 3 and 4 while node 2 is cut off and node
/// 1 misses the commit of the cut. Nodes 0, 3 and 4 confirm it, and node 0
/// checkpoints past it. Node 1 then meets node 2, a quorum of epoch 0, and
/// fetches that snapshot over a slow link while a client retries a write on
/// node 1. The op that node 1 journaled in epoch 0 above the cut, if any.
fn source_primary_after_install(seed: u64) -> (Simulator, Option<u64>) {
    let directory = tempfile::tempdir().expect("a directory for the snapshots");
    let (mut sim, client) = ordered_checkpointing_voters(seed, directory.path());
    for node in [3, 4] {
        start_learner(&mut sim, &client, node);
    }
    cut_off(&mut sim, &[2], &[0, 1, 3, 4]);
    let promotion = promote(&mut sim, &client, 10, &[3, 4]);
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        matches!(phase(sim, 0, promotion), Some(BootstrapPhase::Cut { .. }))
    }));
    let Some(BootstrapPhase::Cut { cut_op, .. }) = phase(&sim, 0, promotion) else {
        unreachable!("node 0 applied the cut");
    };
    cut_off(&mut sim, &[1], &[0, 3, 4]);
    assert!(step_until_true(&mut sim, QUIET_STEPS, |sim| {
        [0, 3, 4].iter().all(|node| {
            matches!(
                phase(sim, *node, promotion),
                Some(BootstrapPhase::Confirmed { .. })
            )
        })
    }));

    sim.set_metadata_journal_slots(80);
    let mut filler = 0;
    while snapshot_op(&sim, 0) <= cut_op + 1 {
        let leader = sim.metadata_primary_index().expect("a target primary");
        commit_write(
            &mut sim,
            client.client_id(),
            leader,
            client.create_stream(&format!("filler-{filler}")),
        );
        filler += 1;
    }
    cut_off(&mut sim, &[4], &[0, 3]);

    *sim.network
        .link_extra_delay(ProcessId::Replica(0), ProcessId::Replica(1)) = SLOW_LINK_TICKS;
    split(&mut sim, &[2], &[4], true);
    split(&mut sim, &[1], &[2], true);
    let mut retries = 0;
    for tick in 0..RETRY_TICKS {
        if tick == FETCH_AT_TICK {
            split(&mut sim, &[1], &[0], true);
        }
        if tick % 3 == 0 {
            sim.submit_request(
                client.client_id(),
                1,
                client
                    .create_stream(&format!("retry-{retries}"))
                    .into_generic(),
            );
            retries += 1;
        }
        sim.step();
        if let Some(op) = source_prepares_above(&sim, 1, cut_op) {
            return (sim, Some(op));
        }
    }
    (sim, None)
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
    let (mut sim, client) = ordered_voters(SEED, 4);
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

fn ordered_voters(seed: u64, voters: u8) -> (Simulator, SimClient) {
    let client = SimClient::new(4321);
    let mut sim = Simulator::new(
        usize::from(voters),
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
        (0..voters).all(|node| streams(sim, 0).static_binding(node).is_some())
    }));
    for node in 0..voters {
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
        DROPPED_CUT.set(header.op);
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

fn phase(sim: &Simulator, node: u8, operation: u64) -> Option<BootstrapPhase> {
    streams(sim, usize::from(node))
        .cluster_state()
        .metadata_transitions
        .get(&operation)
        .map(|record| record.phase)
}

fn snapshot_op(sim: &Simulator, node: u8) -> u64 {
    sim.replicas[usize::from(node)]
        .metadata_journal
        .snapshot_op()
}

/// The first op above `cut_op` that `node` journaled in epoch 0.
fn source_prepares_above(sim: &Simulator, node: u8, cut_op: u64) -> Option<u64> {
    sim.replicas[usize::from(node)]
        .metadata_journal
        .iter_headers_from(cut_op + 1)
        .into_iter()
        .find(|header| header.configuration_epoch == 0)
        .map(|header| header.op)
}

/// The simulator of [`keep_acknowledged_writes`] and its client, with the
/// stream writes that the client sent and the ones that it got a success reply
/// for.
struct Cluster {
    sim: Simulator,
    client: SimClient,
    sent: HashMap<u64, String>,
    acknowledged: BTreeSet<String>,
}

impl Cluster {
    fn new(sim: Simulator, client: SimClient) -> Self {
        Self {
            sim,
            client,
            sent: HashMap::new(),
            acknowledged: BTreeSet::new(),
        }
    }

    fn step(&mut self) -> Vec<Message<ReplyHeader>> {
        let replies = self.sim.step();
        for reply in &replies {
            if let Some(name) = self.sent.get(&reply.header().request)
                && reply.header().status == 0
                && iggy_binary_protocol::result_code(reply.body()) == Some(0)
            {
                self.acknowledged.insert(name.clone());
            }
        }
        replies
    }

    fn step_until(&mut self, steps: u32, done: impl Fn(&Simulator) -> bool) -> bool {
        for _ in 0..steps {
            if done(&self.sim) {
                return true;
            }
            self.step();
        }
        done(&self.sim)
    }

    /// Whether `header` is the prepare of a write that got a success reply.
    fn acknowledges(&self, header: &PrepareHeader) -> bool {
        header.client == self.client.client_id()
            && self
                .sent
                .get(&header.request)
                .is_some_and(|name| self.acknowledged.contains(name))
    }

    /// The acknowledged writes that a node cannot read in the target epoch.
    fn unread(&self) -> Vec<(u8, String)> {
        (0..=LEARNER)
            .flat_map(|node| {
                self.acknowledged
                    .iter()
                    .filter(move |name| {
                        epoch(&self.sim, node) != 1 || !has_stream(&self.sim, node, name)
                    })
                    .map(move |name| (node, name.clone()))
            })
            .collect()
    }

    /// Send a `CreateStream` of `name` to `node` until it answers other than
    /// with a refusal to retry, and return whether that answer was a success.
    fn write(&mut self, node: u8, name: &str) -> bool {
        let (request_id, request) = self.track(name);
        self.sim
            .submit_request(self.client.client_id(), node, request.deep_copy());
        for _ in 0..QUIET_STEPS {
            let Some(reply) = self
                .step()
                .into_iter()
                .find(|reply| reply.header().request == request_id)
            else {
                continue;
            };
            if iggy_binary_protocol::result_code(reply.body())
                == Some(IggyError::TransientNotAccepted.as_code())
            {
                self.sim
                    .submit_request(self.client.client_id(), node, request.deep_copy());
                continue;
            }
            return self.acknowledged.contains(name);
        }
        false
    }

    /// [`Cluster::write`] to the normal primary among `nodes`, which it
    /// returns.
    fn write_to_primary(&mut self, nodes: &[u8], name: &str) -> u8 {
        assert!(self.step_until(QUIET_STEPS, |sim| normal_primary(sim, nodes).is_some()));
        let primary = normal_primary(&self.sim, nodes).expect("a normal primary");
        assert!(
            self.write(primary, name),
            "node {primary} never acknowledged {name}"
        );
        primary
    }

    /// Leave the isolated primary `node` with an op above its commit point:
    /// one that it journaled already, or a `CreateStream` of `name` that it
    /// journals. Returns whether it holds one.
    fn strand(&mut self, node: u8, name: &str) -> bool {
        let stranded = |sim: &Simulator| !uncommitted(sim, node).is_empty();
        if stranded(&self.sim) {
            return true;
        }
        let (request_id, request) = self.track(name);
        self.sim
            .submit_request(self.client.client_id(), node, request.deep_copy());
        for _ in 0..QUIET_STEPS {
            if stranded(&self.sim) {
                return true;
            }
            if self
                .step()
                .iter()
                .any(|reply| reply.header().request == request_id)
            {
                self.sim
                    .submit_request(self.client.client_id(), node, request.deep_copy());
            }
        }
        false
    }

    /// A `CreateStream` of `name` whose replies [`Cluster::step`] records.
    fn track(&mut self, name: &str) -> (u64, Message<GenericHeader>) {
        let request = self.client.create_stream(name);
        let request_id = request.header().request;
        self.sent.insert(request_id, name.to_owned());
        (request_id, request.into_generic())
    }
}

/// The voter of nodes 1 and 2 that leads a normal view after view 0.
fn later_primary(sim: &Simulator) -> Option<u8> {
    [1, 2].into_iter().find(|node| {
        sim.metadata_consensus(usize::from(*node))
            .is_some_and(|group| group.is_primary() && group.is_normal() && group.log_view() > 0)
    })
}

fn normal_primary(sim: &Simulator, nodes: &[u8]) -> Option<u8> {
    nodes.iter().copied().find(|node| {
        !sim.is_crashed(*node)
            && sim
                .metadata_consensus(usize::from(*node))
                .is_some_and(|group| group.is_primary() && group.is_normal())
    })
}

fn op_views<'a>(headers: impl IntoIterator<Item = &'a PrepareHeader>) -> Vec<(u64, u32)> {
    headers
        .into_iter()
        .map(|header| (header.op, header.view))
        .collect()
}

fn log_view(sim: &Simulator, node: u8) -> u32 {
    sim.metadata_consensus(usize::from(node))
        .map_or(0, VsrConsensus::log_view)
}

/// The journal headers of `node` above its commit point.
fn uncommitted(sim: &Simulator, node: u8) -> Vec<PrepareHeader> {
    sim.replicas[usize::from(node)]
        .metadata_journal
        .iter_headers_from(commit_min(sim, node) + 1)
}
