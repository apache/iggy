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

//! Rolling steps on a faulty network: whole rolls under a seeded swarm
//! network, and four targeted faults around one planned stop.

use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::primitives::cluster::WireNodeStopKind;
use iggy_binary_protocol::requests::cluster::{ManageClusterRequest, WireClusterAction};
use iggy_binary_protocol::responses::cluster::ManageClusterResponse;
use iggy_binary_protocol::responses::messages::PollMessagesResponse;
use iggy_binary_protocol::{
    Command, Operation, RoutedRequestHeader, WireDecode, WireEncode, WirePollingStrategy,
    result_code, result_section_len,
};
use iggy_common::ConsumerKind;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::placement_operation::PlacementKind;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::PROBE_TIMEOUT;

use super::{
    AUTO_COMMIT_COUNT, AUTO_COMMIT_TIMEOUT_US, CLIENT, Cluster, Guards, NODES, ORDERS, Patience,
    REFUSAL_STEPS, REPLY_STEPS, RETRY_STEPS, SETTLE_STEPS, Topology, Violation,
    live_partition_primary, metadata_primary, step_until,
};
use crate::Simulator;
use crate::packet::{Packet, PacketSimulatorOptions, ProcessId};

const SWARM_SEEDS: [u64; 4] = [0x5EED_0970, 0x5EED_0971, 0x5EED_0972, 0x5EED_0973];
const CUT_SEED: u64 = 0x5EED_0974;
const ONE_WAY_SEED: u64 = 0x5EED_0975;
const LOST_REPLY_SEED: u64 = 0x5EED_0976;
const LOST_REPLY_NEW_PRIMARY_SEED: u64 = 0x5EED_0977;
const CLOGGED_CLIENT_SEED: u64 = 0x5EED_0978;
const CLOGGED_REPLICA_SEED: u64 = 0x5EED_0979;
const AUTO_COMMIT_SEED: u64 = 0x5EED_097A;
/// Copies of one request the client sends while its path holds them.
const CLOGGED_RESENDS: usize = 4;

#[test]
fn given_a_swarm_network_when_rolled_in_order_0_1_2_should_keep_every_acknowledged_effect() {
    swarm_rolled(0, 0, Topology::Checkpointing);
}

#[test]
fn given_a_swarm_network_when_rolled_in_order_1_2_0_should_keep_every_acknowledged_effect() {
    swarm_rolled(1, 3, Topology::Checkpointing);
}

#[test]
fn given_a_swarm_network_when_rolled_in_order_2_1_0_should_keep_every_acknowledged_effect() {
    swarm_rolled(2, 5, Topology::Checkpointing);
}

#[test]
fn given_a_swarm_network_when_multi_shard_voters_roll_should_keep_every_acknowledged_effect() {
    swarm_rolled(3, 2, Topology::Shell);
}

#[test]
fn given_a_restarted_voter_cut_off_from_one_peer_when_rolling_should_hold_the_next_stop_until_the_link_heals()
 {
    let mut cluster = Cluster::checkpointing(CUT_SEED, Patience::Settle);
    cluster.force_checkpoint();
    let primary = metadata_primary(&cluster.sim).expect("a metadata primary");
    let restarted = (primary + 1) % NODES;
    let peer = (primary + 2) % NODES;
    let window = cluster
        .open_window(restarted)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .await_safe_stop(restarted, window)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .stop(restarted)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .work_while_down(restarted)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cut(&mut cluster.sim, restarted, peer, true);
    cluster
        .restart(restarted)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.trace(format!("node {restarted} cannot reach node {peer}"));

    // A restarted voter votes only after every other voter answered it, so
    // it cannot rejoin while one of them is out of reach.
    let rejoined = cluster.await_caught_up(&[], REFUSAL_STEPS);
    assert!(
        matches!(rejoined, Err(Violation::NotCaughtUp { .. })),
        "node {restarted} rejoined without an answer from node {peer}: {}",
        cluster.describe()
    );

    // An open window leaves its node out of every other stop assessment, so
    // the first window closes before the peer is assessed. Then only the cut
    // link keeps the restarted voter out, and a stop of the peer would leave
    // one voting member.
    cluster
        .close_window(window)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.patience = Patience::Refusal;
    let next = cluster
        .open_window(peer)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let refused = cluster.await_safe_stop(peer, next);
    assert!(
        refused_stop(&refused, peer),
        "{refused:?}: {}",
        cluster.describe()
    );
    assert_eq!(cluster.counts.planned_stops, 1, "{}", cluster.describe());
    cluster.patience = Patience::Settle;

    // The same window of the peer passes once the link heals.
    cut(&mut cluster.sim, restarted, peer, false);
    cluster.trace(format!("node {restarted} reaches node {peer} again"));
    cluster
        .await_rejoined(restarted)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .await_safe_stop(peer, next)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .finish_planned_stop(peer, next)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.roll_the_rest(&[restarted, peer]);
}

#[test]
fn given_a_one_way_partition_when_assessing_a_stop_should_refuse_until_it_heals() {
    let mut cluster = Cluster::checkpointing(ONE_WAY_SEED, Patience::Settle);
    cluster.force_checkpoint();
    let primary = metadata_primary(&cluster.sim).expect("a metadata primary");
    let target = (primary + 1) % NODES;
    let silent = (primary + 2) % NODES;

    // The metadata primary stops hearing one voter, which still hears it.
    one_way(&mut cluster.sim, silent, primary, true);
    let stale = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        !heard_by_primary(sim, silent)
    });
    assert!(
        stale,
        "the primary kept fresh evidence of node {silent}: {}",
        cluster.describe()
    );
    cluster.trace(format!("node {primary} no longer hears node {silent}"));

    cluster.patience = Patience::Refusal;
    let window = cluster
        .open_window(target)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let refused = cluster.await_safe_stop(target, window);
    assert!(
        refused_stop(&refused, target),
        "{refused:?}: {}",
        cluster.describe()
    );
    assert_eq!(cluster.counts.planned_stops, 0, "{}", cluster.describe());
    cluster.patience = Patience::Settle;

    one_way(&mut cluster.sim, silent, primary, false);
    cluster.trace(format!("node {primary} hears node {silent} again"));
    cluster
        .await_safe_stop(target, window)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .finish_planned_stop(target, window)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.roll_the_rest(&[target]);
}

#[test]
fn given_a_lost_window_reply_when_the_request_is_resent_should_open_one_window() {
    lost_window_reply(LOST_REPLY_SEED, false);
}

#[test]
fn given_a_lost_window_reply_and_a_new_metadata_primary_when_resent_should_open_one_window() {
    lost_window_reply(LOST_REPLY_NEW_PRIMARY_SEED, true);
}

#[test]
fn given_a_clogged_client_path_when_opening_a_window_should_open_it_once() {
    let mut cluster = Cluster::checkpointing(CLOGGED_CLIENT_SEED, Patience::Settle);
    cluster.force_checkpoint();
    let primary = metadata_primary(&cluster.sim).expect("a metadata primary");
    let node = (primary + 1) % NODES;
    let request = cluster.manage_request(&WireClusterAction::MaintainNode { node });
    let client = ProcessId::Client(CLIENT);
    let replica = ProcessId::Replica(primary);

    cluster.sim.network.clog(client, replica);
    for _ in 0..CLOGGED_RESENDS {
        cluster
            .sim
            .submit_request(CLIENT, primary, request.deep_copy().into_generic());
        for _ in 0..RETRY_STEPS {
            cluster.sim.step();
        }
    }
    assert!(
        maintain_windows(&cluster.sim, node).is_empty(),
        "a request crossed the clogged path: {}",
        cluster.describe()
    );
    cluster.sim.network.unclog(client, replica);
    cluster.trace(format!(
        "{CLOGGED_RESENDS} copies of the window request delivered at once"
    ));

    let opened = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        !maintain_windows(sim, node).is_empty()
    });
    assert!(opened, "the window never opened: {}", cluster.describe());
    for _ in 0..REPLY_STEPS {
        cluster.sim.step();
    }
    let windows = maintain_windows(&cluster.sim, node);
    assert_eq!(
        windows.len(),
        1,
        "every copy after the first must read the first outcome: {}",
        cluster.describe()
    );
    let reply = cluster
        .submit(None, &request, "window request after the clog")
        .unwrap_or_else(|violation| cluster.fail(&violation));
    assert_eq!(result_code(reply.body()), Some(0), "{}", cluster.describe());
    assert_eq!(
        replied_operation(reply.body()),
        Some(windows[0]),
        "the reply must name the window that the first copy opened: {}",
        cluster.describe()
    );
    cluster
        .await_safe_stop(node, windows[0])
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .finish_planned_stop(node, windows[0])
        .unwrap_or_else(|violation| cluster.fail(&violation));
}

#[test]
fn given_a_clogged_replica_path_during_a_stop_assessment_when_it_clears_should_finish_the_roll() {
    let mut cluster = Cluster::checkpointing(CLOGGED_REPLICA_SEED, Patience::Settle);
    cluster.force_checkpoint();
    let primary = metadata_primary(&cluster.sim).expect("a metadata primary");
    let target = (primary + 1) % NODES;
    let from = ProcessId::Replica(primary);
    let to = ProcessId::Replica(target);

    cluster.sim.network.clog(from, to);
    cluster.trace(format!("path between nodes {primary} and {target} clogged"));
    let window = cluster
        .open_window(target)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.patience = Patience::Refusal;
    let clogged = cluster.await_safe_stop(target, window);
    cluster.patience = Patience::Settle;
    cluster.trace(format!("assessment under the clog: {clogged:?}"));

    if clogged.is_ok() {
        // A stop that the server allowed under the clog must lose nothing.
        cluster
            .stop(target)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        cluster.sim.network.unclog(from, to);
        cluster
            .work_while_down(target)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        cluster
            .restart(target)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        cluster
            .await_rejoined(target)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        cluster
            .close_window(window)
            .unwrap_or_else(|violation| cluster.fail(&violation));
    } else {
        cluster.sim.network.unclog(from, to);
        cluster
            .await_safe_stop(target, window)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        cluster
            .finish_planned_stop(target, window)
            .unwrap_or_else(|violation| cluster.fail(&violation));
    }
    cluster.roll_the_rest(&[target]);
}

#[test]
fn given_a_lost_auto_commit_reply_when_polling_again_should_start_after_the_stored_offset() {
    let mut cluster = Cluster::build(AUTO_COMMIT_SEED, Patience::Settle, Topology::Shell);
    let namespace = cluster.persisted_namespaces()[0];
    for _ in 0..3 {
        cluster
            .send(namespace)
            .unwrap_or_else(|violation| cluster.fail(&violation));
    }
    let newest = newest_send(&cluster, namespace);
    let primary = live_partition_primary(&cluster.sim, namespace).expect("a partition primary");
    assert!(cluster.connect(primary), "{}", cluster.describe());
    let request = auto_commit_read(&cluster, namespace);

    // The primary stores the offset of the last message it delivers before
    // the reply leaves, so a lost reply still moves the offset.
    drop_client_replies(&mut cluster.sim, true);
    cluster
        .sim
        .submit_request(CLIENT, primary, request.into_generic());
    let stored = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        own_offset(sim, primary, namespace) == Some(newest)
    });
    assert!(
        stored,
        "the lost read must store offset {newest}: {:?}, {}",
        own_offset(&cluster.sim, primary, namespace),
        cluster.describe()
    );
    for _ in 0..REPLY_STEPS {
        cluster.sim.step();
    }
    drop_client_replies(&mut cluster.sim, false);
    cluster.trace(format!("the lost read stored offset {newest}"));

    // The primary delivers each message at most once, so a fresh read starts
    // after the stored offset.
    cluster
        .send(namespace)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let next = newest_send(&cluster, namespace);
    assert_eq!(next, newest + 1, "{}", cluster.describe());
    let fresh = auto_commit_read(&cluster, namespace);
    let reply = cluster
        .submit(Some(namespace), &fresh, "fresh auto-commit read")
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let delivered: Vec<u64> =
        PollMessagesResponse::decode(reply.body()).map_or_default(|response| {
            response
                .messages
                .filter_map(Result::ok)
                .map(|message| message.offset)
                .collect()
        });
    assert_eq!(
        delivered,
        [next],
        "a fresh read must start after the stored offset: {}",
        cluster.describe()
    );
    // The reply can leave before the offset store reaches a quorum.
    let fresh_stored = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        own_offset(sim, primary, namespace) == Some(next)
    });
    assert!(
        fresh_stored,
        "the fresh read must store offset {next}: {:?}, {}",
        own_offset(&cluster.sim, primary, namespace),
        cluster.describe()
    );
}

/// Roll every voter while a seeded network drops, repeats, delays and
/// partitions traffic, then heal it and compare every node with the ledger.
fn swarm_rolled(seed_index: usize, order_index: usize, topology: Topology) {
    let seed = SWARM_SEEDS[seed_index];
    let mut cluster = Cluster::build(seed, Patience::Settle, topology);
    if topology == Topology::Checkpointing {
        cluster.force_checkpoint();
    }
    // An auto-commit read delivers each message at most once, so a lost reply
    // stores an offset past messages that the client never saw. The ledger
    // records a store only from a reply, so the swarm runs leave these reads out.
    cluster.auto_commit_reads = false;
    let faults = PacketSimulatorOptions::swarm(seed);
    cluster.trace(format!("network faults on: {faults:?}"));
    cluster.sim.network.set_faults(&faults);
    let rolled = cluster.roll(&ORDERS[order_index], Guards::ALL);
    cluster.sim.network.heal();
    cluster.trace("network healed".to_owned());
    if let Err(violation) = rolled {
        cluster.fail(&violation);
    }
    cluster
        .replay_receipts()
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .check_every_node()
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let describe = cluster.describe();
    assert_eq!(cluster.counts.planned_stops, 3, "{describe}");
    assert_eq!(cluster.counts.restarts, 3, "{describe}");
}

/// Open a window for a node whose reply never reaches the client, then send
/// the same request again, optionally to a new metadata primary.
fn lost_window_reply(seed: u64, change_primary: bool) {
    let mut cluster = Cluster::checkpointing(seed, Patience::Settle);
    cluster.force_checkpoint();
    let primary = metadata_primary(&cluster.sim).expect("a metadata primary");
    let node = (primary + 1) % NODES;
    let request = cluster.manage_request(&WireClusterAction::MaintainNode { node });

    drop_client_replies(&mut cluster.sim, true);
    cluster
        .sim
        .submit_request(CLIENT, primary, request.deep_copy().into_generic());
    let committed = step_until(&mut cluster.sim, SETTLE_STEPS, |sim| {
        !maintain_windows(sim, node).is_empty()
    });
    assert!(
        committed,
        "the window must commit without its reply: {}",
        cluster.describe()
    );
    let opened = maintain_windows(&cluster.sim, node);
    assert_eq!(opened.len(), 1, "{}", cluster.describe());
    let original = opened[0];
    for _ in 0..REPLY_STEPS {
        cluster.sim.step();
    }
    drop_client_replies(&mut cluster.sim, false);
    cluster.trace(format!("the reply to the window of node {node} was lost"));

    if change_primary {
        cluster.sim.replica_kill(primary);
        cluster.disconnect(primary);
        cluster
            .await_caught_up(&[primary], SETTLE_STEPS)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        assert_ne!(
            metadata_primary(&cluster.sim),
            Some(primary),
            "{}",
            cluster.describe()
        );
        cluster.trace(format!(
            "metadata primary {primary} stopped before the resend"
        ));
    }
    let reply = cluster
        .submit(None, &request, "window resend")
        .unwrap_or_else(|violation| cluster.fail(&violation));
    assert_eq!(
        result_code(reply.body()),
        Some(0),
        "the resend must read the committed outcome: {}",
        cluster.describe()
    );
    assert_eq!(
        replied_operation(reply.body()),
        Some(original),
        "the resend must name the window that the lost reply opened: {}",
        cluster.describe()
    );
    assert_eq!(
        maintain_windows(&cluster.sim, node),
        [original],
        "{}",
        cluster.describe()
    );
    if change_primary {
        cluster.sim.replica_restart(primary);
        cluster
            .await_rejoined(primary)
            .unwrap_or_else(|violation| cluster.fail(&violation));
    }
    cluster
        .await_safe_stop(node, original)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .finish_planned_stop(node, original)
        .unwrap_or_else(|violation| cluster.fail(&violation));
}

impl Cluster {
    /// One `ManageCluster` request under a fresh request id, as `manage`
    /// builds it, so a test can send the same frame more than once.
    fn manage_request(&mut self, action: &WireClusterAction) -> Message<RoutedRequestHeader> {
        let request = ManageClusterRequest {
            request_id: self.request_id(),
            expected_revision: self.streams().cluster_revision(),
            action: action.clone(),
        };
        self.client
            .build_request(Operation::ManageCluster, &request.to_bytes())
    }

    /// The rest of one guarded rolling step, once the stop of `node` is safe.
    fn finish_planned_stop(&mut self, node: u8, window: u64) -> Result<(), Violation> {
        self.stop(node)?;
        self.work_while_down(node)?;
        self.restart(node)?;
        self.await_rejoined(node)?;
        self.close_window(window)?;
        self.replay_receipts()?;
        self.check_every_node()
    }

    /// Check the ledger, then roll every voter outside `done` with all guards.
    fn roll_the_rest(&mut self, done: &[u8]) {
        self.replay_receipts()
            .unwrap_or_else(|violation| self.fail(&violation));
        self.check_every_node()
            .unwrap_or_else(|violation| self.fail(&violation));
        let rest: Vec<u8> = (0..NODES).filter(|node| !done.contains(node)).collect();
        self.roll(&rest, Guards::ALL)
            .unwrap_or_else(|violation| self.fail(&violation));
        assert_eq!(self.counts.planned_stops, 3, "{}", self.describe());
    }
}

/// Whether a wait for a safe stop of `node` ended on an assessment of `node`
/// that calls its stop unsafe.
fn refused_stop(result: &Result<(), Violation>, node: u8) -> bool {
    matches!(
        result,
        Err(Violation::StopNeverSafe {
            node: refused,
            assessment: Some((stop, _)),
        }) if *refused == node
            && stop.kind == WireNodeStopKind::Assessed
            && stop.node == node
            && !stop.safe
    )
}

/// Block or restore both directions between `left` and `right`.
fn cut(sim: &mut Simulator, left: u8, right: u8, blocked: bool) {
    one_way(sim, left, right, blocked);
    one_way(sim, right, left, blocked);
}

/// Block or restore the traffic from `from` to `to` only.
fn one_way(sim: &mut Simulator, from: u8, to: u8, blocked: bool) {
    sim.network
        .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), !blocked);
}

/// Drop every reply from a voter to the client, or stop dropping them.
fn drop_client_replies(sim: &mut Simulator, dropped: bool) {
    for replica in 0..NODES {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(replica), ProcessId::Client(CLIENT)) =
            if dropped { Some(is_reply) } else { None };
    }
}

fn is_reply(packet: &Packet) -> bool {
    packet.message.header().command == Command::Reply
}

/// The operation ids of the active maintenance windows of `node`, read on
/// the live voter that applied the most metadata.
fn maintain_windows(sim: &Simulator, node: u8) -> Vec<u64> {
    let Some(reader) = (0..NODES)
        .filter(|replica| !sim.is_crashed(*replica))
        .max_by_key(|replica| {
            sim.replicas[usize::from(*replica)].shards[0]
                .plane
                .metadata()
                .applied_frontier()
                .get()
        })
    else {
        return Vec::new();
    };
    sim.replicas[usize::from(reader)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .cluster
                .active_placements()
                .filter(|record| {
                    matches!(record.kind, PlacementKind::Maintain { node: maintained } if maintained == node)
                })
                .map(|record| record.operation_id)
                .collect()
        })
}

/// Whether the metadata primary holds fresh voter evidence of `node`, as
/// its stop assessment requires.
fn heard_by_primary(sim: &Simulator, node: u8) -> bool {
    let Some(leader) = metadata_primary(sim) else {
        return false;
    };
    let shard = &sim.replicas[usize::from(leader)].shards[0];
    let Some(consensus) = shard.plane.metadata().consensus.as_ref() else {
        return false;
    };
    let (view, now) = (consensus.view(), shard.bus.monotonic_now());
    shard.peer_observations().iter().any(|observation| {
        observation.node == node
            && observation
                .voter_evidence(view, now, PROBE_TIMEOUT)
                .is_some()
    })
}

/// The offset that `node` holds for the client's own consumer on `namespace`.
fn own_offset(sim: &Simulator, node: u8, namespace: IggyNamespace) -> Option<u64> {
    let consumer = u32::try_from(CLIENT).ok()?;
    sim.replicas[usize::from(node)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .peek_by_ns(&namespace)?
        .retained_consumer_offsets(ConsumerKind::Consumer)
        .into_iter()
        .find_map(|(held, offset)| (held == consumer).then_some(offset))
}

/// A deferred read of the client's own consumer that stores the offset of
/// the last message it delivers.
fn auto_commit_read(cluster: &Cluster, namespace: IggyNamespace) -> Message<RoutedRequestHeader> {
    cluster.sim.discover_partition_contexts(&cluster.client);
    cluster.client.deferred_poll_messages(
        namespace,
        WirePollingStrategy::next(),
        (AUTO_COMMIT_COUNT, 1),
        true,
        (0, AUTO_COMMIT_TIMEOUT_US),
    )
}

/// The offset of the newest acknowledged send to `namespace`.
fn newest_send(cluster: &Cluster, namespace: IggyNamespace) -> u64 {
    cluster.ledger.sends[&namespace]
        .last()
        .expect("an acknowledged send")
        .offset
}

/// The operation that a successful `ManageCluster` reply names.
fn replied_operation(body: &[u8]) -> Option<u64> {
    let payload = body.get(result_section_len(body)?..)?;
    ManageClusterResponse::decode_from(payload)
        .ok()
        .map(|response| response.operation_id)
}
