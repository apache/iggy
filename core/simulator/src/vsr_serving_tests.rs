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

use std::sync::atomic::{AtomicUsize, Ordering};

use bytes::Bytes;
use iggy_binary_protocol::responses::messages::PollMessagesResponse;
use iggy_binary_protocol::{
    Command, CommitReplyEntry, CommitReplyHeader, HEADER_SIZE, PrepareProgressHeader,
};
use iggy_common::IggyError;

use super::*;

static METADATA_COMMIT_REPLIES_VIEW_1: AtomicUsize = AtomicUsize::new(0);
static PARTITION_COMMIT_REPLIES_VIEW_1: AtomicUsize = AtomicUsize::new(0);
static METADATA_PROGRESS_REPLIES_VIEW_1: AtomicUsize = AtomicUsize::new(0);
static PARTITION_PROGRESS_REPLIES: AtomicUsize = AtomicUsize::new(0);

fn count_commit_replies_view_1(packet: &packet::Packet, counter: &AtomicUsize) -> bool {
    if packet.message.header().command == Command::CommitReply
        && let Ok(reply) = packet.message.try_as_typed::<CommitReplyHeader>()
    {
        let body = &reply.as_slice()[HEADER_SIZE..reply.header().size as usize];
        for chunk in body.as_chunks::<{ size_of::<CommitReplyEntry>() }>().0 {
            if let Ok(entry) = bytemuck::checked::try_from_bytes::<CommitReplyEntry>(chunk)
                && entry.view == 1
            {
                counter.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
    false
}

fn observe_metadata_commit_replies(packet: &packet::Packet) -> bool {
    count_commit_replies_view_1(packet, &METADATA_COMMIT_REPLIES_VIEW_1)
}

fn observe_partition_commit_replies(packet: &packet::Packet) -> bool {
    count_commit_replies_view_1(packet, &PARTITION_COMMIT_REPLIES_VIEW_1)
}

fn observe_metadata_progress_replies(packet: &packet::Packet) -> bool {
    if packet.message.header().command == Command::PrepareProgress
        && let Ok(progress) = packet.message.try_as_typed::<PrepareProgressHeader>()
    {
        let header = progress.header();
        if header.kind == PrepareProgressHeader::REPLY && header.view == 1 {
            METADATA_PROGRESS_REPLIES_VIEW_1.fetch_add(1, Ordering::Relaxed);
        }
    }
    false
}

fn observe_partition_progress_replies(packet: &packet::Packet) -> bool {
    if packet.message.header().command == Command::PrepareProgress
        && let Ok(progress) = packet.message.try_as_typed::<PrepareProgressHeader>()
        && progress.header().kind == PrepareProgressHeader::REPLY
        && progress.header().group == IggyNamespace::new(1, 1, 0).inner()
        && progress.header().nonce == 1234
    {
        PARTITION_PROGRESS_REPLIES.fetch_add(1, Ordering::Relaxed);
    }
    false
}

fn new_three_node_sim() -> Simulator {
    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        ..packet::PacketSimulatorOptions::default()
    };
    Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        network_opts,
    )
}

fn isolate_replica_zero(sim: &mut Simulator) {
    for peer in [1u8, 2u8] {
        sim.network
            .set_link_filter(ProcessId::Replica(0), ProcessId::Replica(peer), false);
        sim.network
            .set_link_filter(ProcessId::Replica(peer), ProcessId::Replica(0), false);
    }
}

fn heal_pair(sim: &mut Simulator, a: u8, b: u8) {
    sim.network
        .set_link_filter(ProcessId::Replica(a), ProcessId::Replica(b), true);
    sim.network
        .set_link_filter(ProcessId::Replica(b), ProcessId::Replica(a), true);
}

fn is_acting_primary<B, P>(consensus: &consensus::VsrConsensus<B, P>) -> bool
where
    B: message_bus::MessageBus,
    P: consensus::Pipeline<Entry = consensus::PipelineEntry>,
{
    consensus.is_primary()
        && consensus.status() == Status::Normal
        && !consensus.has_ceded_primaryship()
}

#[test]
fn given_failing_metadata_superblock_when_backup_adopts_view_should_withhold_commit_reply_and_step_down_primary()
 {
    METADATA_COMMIT_REPLIES_VIEW_1.store(0, Ordering::Relaxed);

    let mut sim = new_three_node_sim();
    isolate_replica_zero(&mut sim);
    for _ in 0..800 {
        sim.step();
    }

    let r1_view = sim.replicas[1].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("R1 owns metadata consensus")
        .view();
    assert_eq!(r1_view, 1);

    sim.replicas[0].superblock.set_fail_writes();
    sim.replica_crash(2);
    heal_pair(&mut sim, 0, 1);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(1)) =
        Some(observe_metadata_commit_replies);

    for _ in 0..1900 {
        sim.step();
    }

    let r0_consensus = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("R0 owns metadata consensus");
    let r1_consensus = sim.replicas[1].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("R1 owns metadata consensus");

    assert!(r0_consensus.needs_superblock_persist());
    assert_eq!(
        METADATA_COMMIT_REPLIES_VIEW_1.load(Ordering::Relaxed),
        0,
        "backup must withhold CommitReply while superblock persist is pending"
    );
    assert!(
        !is_acting_primary(r1_consensus),
        "quorum-less primary must step down when the only reachable backup has an unpersisted view"
    );
}

#[test]
fn given_failing_partition_superblock_when_backup_adopts_view_should_withhold_commit_reply_and_step_down_primary()
 {
    PARTITION_COMMIT_REPLIES_VIEW_1.store(0, Ordering::Relaxed);

    let mut sim = new_three_node_sim();
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.seed_stream_topic_partition(namespace);
    sim.init_partition(namespace);

    isolate_replica_zero(&mut sim);
    for _ in 0..800 {
        sim.step();
    }

    sim.replicas[0].superblock.set_fail_writes();
    sim.replicas[0]
        .partition_superblocks
        .borrow()
        .get(&namespace)
        .expect("R0 has partition superblock")
        .1
        .set_fail_writes();

    sim.replica_crash(2);
    heal_pair(&mut sim, 0, 1);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(1)) =
        Some(observe_partition_commit_replies);

    for _ in 0..1900 {
        sim.step();
    }

    let r0_shard = sim.replicas[0].partition_shard(namespace);
    let r0_part = r0_shard
        .plane
        .partitions()
        .peek_by_ns(&namespace)
        .expect("R0 owns partition");
    let r1_shard = sim.replicas[1].partition_shard(namespace);
    let r1_part = r1_shard
        .plane
        .partitions()
        .peek_by_ns(&namespace)
        .expect("R1 owns partition");

    assert!(r0_part.consensus().needs_superblock_persist());
    assert_eq!(
        PARTITION_COMMIT_REPLIES_VIEW_1.load(Ordering::Relaxed),
        0,
        "partition backup must withhold CommitReply while superblock persist is pending"
    );
    assert!(
        !is_acting_primary(r1_part.consensus()),
        "quorum-less partition primary must step down when the only reachable backup has an unpersisted view"
    );
}

#[test]
fn given_failing_superblock_when_probed_for_prepare_progress_should_withhold_reply() {
    METADATA_PROGRESS_REPLIES_VIEW_1.store(0, Ordering::Relaxed);

    let mut sim = new_three_node_sim();
    let client = SimClient::new(1);
    sim.register_client_with_primary(&client);

    isolate_replica_zero(&mut sim);
    for _ in 0..800 {
        sim.step();
    }

    sim.replicas[0].superblock.set_fail_writes();
    sim.replica_crash(2);
    heal_pair(&mut sim, 0, 1);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(1)) =
        Some(observe_metadata_progress_replies);

    for _ in 0..400 {
        sim.step();
    }

    sim.submit_request(
        1,
        1,
        client.create_stream("unpersisted-probe").into_generic(),
    );
    for _ in 0..800 {
        sim.step();
    }

    assert_eq!(
        METADATA_PROGRESS_REPLIES_VIEW_1.load(Ordering::Relaxed),
        0,
        "backup must withhold PrepareProgress(REPLY) while superblock persist is pending"
    );
}

#[test]
fn given_failing_partition_superblock_when_probed_for_prepare_progress_should_withhold_reply() {
    let namespace = IggyNamespace::new(1, 1, 0);
    for fail_write in [false, true] {
        let mut sim = new_three_node_sim();
        sim.seed_stream_topic_partition(namespace);
        sim.init_partition(namespace);
        isolate_replica_zero(&mut sim);
        for _ in 0..800 {
            sim.step();
        }
        if fail_write {
            sim.replicas[0]
                .partition_superblocks
                .borrow()
                .get(&namespace)
                .unwrap()
                .1
                .set_fail_writes();
        }
        heal_pair(&mut sim, 0, 1);
        for _ in 0..400 {
            sim.step();
        }
        let backup = sim.replicas[0]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .unwrap()
            .consensus();
        assert_eq!(backup.view(), 1);
        assert_eq!(backup.needs_superblock_persist(), fail_write);
        PARTITION_PROGRESS_REPLIES.store(0, Ordering::Relaxed);
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(0), ProcessId::Replica(1)) =
            Some(observe_partition_progress_replies);
        let primary = sim.replicas[1]
            .partition_shard(namespace)
            .plane
            .partitions()
            .peek_by_ns(&namespace)
            .unwrap()
            .consensus();
        futures::executor::block_on(primary.send_replication_probe(0, 1234, 0));
        for _ in 0..50 {
            sim.step();
        }
        assert_eq!(
            PARTITION_PROGRESS_REPLIES.load(Ordering::Relaxed),
            usize::from(!fail_write)
        );
    }
}

static NEWER_VIEW_COMMIT_COUNT: AtomicUsize = AtomicUsize::new(0);

fn count_newer_view_packets(_packet: &packet::Packet) -> bool {
    NEWER_VIEW_COMMIT_COUNT.fetch_add(1, Ordering::Relaxed);
    false
}

fn submit_ok_shell_client(
    sim: &mut Simulator,
    client_id: u128,
    target: u8,
    request: Message<RoutedRequestHeader>,
    max_steps: u32,
) -> Message<ReplyHeader> {
    let request_id = request.header().request;
    let generic = request.into_generic();
    sim.submit_request(client_id, target, generic.deep_copy());
    for _ in 0..max_steps {
        if let Some(reply) = sim
            .step()
            .into_iter()
            .find(|reply| reply.header().request == request_id)
        {
            if iggy_binary_protocol::result_code(reply.body())
                == Some(IggyError::TransientNotAccepted.as_code())
                || reply.header().status == IggyError::TransientNotAccepted.as_code()
            {
                sim.submit_request(client_id, target, generic.deep_copy());
                continue;
            }
            assert_eq!(
                reply.header().status,
                0,
                "expected status 0 from replica {target}, got {:?}",
                reply.header()
            );
            return reply;
        }
    }
    panic!("request {request_id} from client {client_id} to replica {target} got no ok reply");
}

fn setup_lagging_primary_behind_elected_view(
    lagging: u8,
) -> (Simulator, [SimClient; 3], IggyNamespace, u8) {
    const PAYLOAD: &[u8] = b"committed-in-new-view";
    let options = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 3,
        seed: 0xC805_0001,
        ..Default::default()
    };
    let mut sim = Simulator::with_shards_shell(3, 1, [1_u128, 2_u128, 3_u128].into_iter(), options);
    let clients = [SimClient::new(1), SimClient::new(2), SimClient::new(3)];
    for (replica, client) in clients.iter().enumerate() {
        sim.shell_login_via(client, u8::try_from(replica).expect("3 replicas fit in u8"));
    }

    submit_ok_shell_client(&mut sim, 1, 0, clients[0].create_stream("cr5-stream"), 400);
    for _ in 0..80 {
        sim.step();
    }

    for from in [0_u8, 2_u8] {
        let filter = sim
            .network
            .link_filter_mut(ProcessId::Replica(from), ProcessId::Replica(lagging));
        for cmd in [
            Command::Prepare,
            Command::Commit,
            Command::RepairPrepare,
            Command::RepairDone,
            Command::StartView,
        ] {
            filter.remove(cmd);
        }
    }

    submit_ok_shell_client(
        &mut sim,
        1,
        0,
        clients[0].create_topic("cr5-stream", "cr5-topic", 3),
        1200,
    );
    for _ in 0..60 {
        sim.step();
    }

    sim.crashed.insert(lagging);
    for partition_id in 0..3 {
        sim.init_partition(IggyNamespace::new(0, 0, partition_id));
    }
    sim.crashed.remove(&lagging);
    for _ in 0..30 {
        sim.step();
    }
    for client in &clients {
        sim.discover_partition_contexts(client);
    }

    let ns = (0..3)
        .map(|partition_id| IggyNamespace::new(0, 0, partition_id))
        .find(|&ns| {
            let r0 = crate::tests::submit_and_wait_for_reply(
                &mut sim,
                1,
                0,
                clients[0].poll_messages(ns, 1),
            );
            let r2 = crate::tests::submit_and_wait_for_reply(
                &mut sim,
                3,
                2,
                clients[2].poll_messages(ns, 1),
            );
            r0.header().status == IggyError::NotPrimary.as_code()
                && r2.header().status == IggyError::NotPrimary.as_code()
        })
        .expect("one partition must have replica 1 as initial primary");

    let new_primary = wait_for_elected_primary(&mut sim, &clients, ns);
    let np_cid = u128::from(new_primary) + 1;
    submit_ok_shell_client(
        &mut sim,
        np_cid,
        new_primary,
        clients[usize::from(new_primary)].send_messages(ns, &[Bytes::from_static(PAYLOAD)]),
        400,
    );
    let fresh = submit_ok_shell_client(
        &mut sim,
        np_cid,
        new_primary,
        clients[usize::from(new_primary)].poll_messages(ns, 10),
        200,
    );
    let fresh_decoded =
        PollMessagesResponse::decode(fresh.body()).expect("valid PollMessages response");
    assert_eq!(fresh_decoded.header.messages_count, 1);
    (sim, clients, ns, new_primary)
}

fn wait_for_elected_primary(
    sim: &mut Simulator,
    clients: &[SimClient; 3],
    ns: IggyNamespace,
) -> u8 {
    for _ in 0..800 {
        sim.step();
        if sim.network.current_tick().is_multiple_of(25) {
            for candidate in [0_u8, 2_u8] {
                let cid = u128::from(candidate) + 1;
                let reply = crate::tests::submit_and_wait_for_reply(
                    sim,
                    cid,
                    candidate,
                    clients[usize::from(candidate)].poll_messages(ns, 1),
                );
                if reply.header().status == 0 {
                    return candidate;
                }
            }
        }
    }
    panic!("replicas 0 and 2 must elect a new primary");
}

#[test]
fn given_partition_primary_that_observed_newer_view_commit_when_polled_should_refuse_immediately() {
    const LAGGING: u8 = 1;
    let (mut sim, clients, ns, new_primary) = setup_lagging_primary_behind_elected_view(LAGGING);

    sim.network
        .set_link_filter(ProcessId::Replica(0), ProcessId::Replica(LAGGING), true);
    let filter_2_to_1 = sim
        .network
        .link_filter_mut(ProcessId::Replica(new_primary), ProcessId::Replica(LAGGING));
    filter_2_to_1.clear();
    filter_2_to_1.insert(Command::Commit);
    sim.network
        .link_filter_mut(ProcessId::Replica(LAGGING), ProcessId::Replica(new_primary))
        .remove(Command::Commit);

    NEWER_VIEW_COMMIT_COUNT.store(0, Ordering::Relaxed);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(new_primary), ProcessId::Replica(LAGGING)) =
        Some(count_newer_view_packets);

    for _ in 0..120 {
        sim.step();
    }
    sim.init_partition(ns);
    sim.discover_partition_contexts(&clients[usize::from(LAGGING)]);
    for _ in 0..10 {
        sim.step();
    }

    let commits_before = NEWER_VIEW_COMMIT_COUNT.load(Ordering::Relaxed);
    let mut delivered = false;
    for _ in 0..200 {
        sim.step();
        if NEWER_VIEW_COMMIT_COUNT.load(Ordering::Relaxed) > commits_before {
            sim.step();
            sim.step();
            delivered = true;
            break;
        }
    }
    assert!(delivered, "replica 1 must receive a newer-view Commit");

    let reply = crate::tests::submit_and_wait_for_reply(
        &mut sim,
        u128::from(LAGGING) + 1,
        LAGGING,
        clients[usize::from(LAGGING)].poll_messages(ns, 10),
    );
    assert_eq!(
        reply.header().status,
        IggyError::TransientNotAccepted.as_code(),
        "primary that observed a newer view must immediately refuse primary polls"
    );
}

#[test]
fn given_isolated_metadata_primary_when_check_quorum_steps_it_down_should_stop_advertising_self() {
    let mut sim = new_three_node_sim();
    let r0_initial = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("R0 owns metadata consensus")
        .advertised_primary_node();
    assert_eq!(r0_initial, Some(0));

    isolate_replica_zero(&mut sim);
    let mut stepped_down = false;
    for _ in 0..1000 {
        sim.step();
        let consensus = sim.replicas[0].shards[0]
            .plane
            .metadata()
            .consensus
            .as_ref()
            .expect("R0 owns metadata consensus");
        if consensus.status() == Status::Recovering {
            assert_eq!(
                consensus.advertised_primary_node(),
                None,
                "stepped-down metadata primary in Recovering must not advertise itself"
            );
            stepped_down = true;
            break;
        }
    }
    assert!(
        stepped_down,
        "isolated metadata primary must step down to Recovering via CheckQuorum"
    );
}

fn drop_unless_rebalancing(packet: &packet::Packet) -> bool {
    packet.message.header().command != Command::PrimaryRebalance
}

fn run_starved_primary_split_scenario(asymmetric: bool) {
    const REPLICAS: u8 = 3;
    const SEED: u64 = 0xC0D1_6016;
    const ELECTION_STEPS: u64 = 6_000;
    const WRITE_ATTEMPTS: usize = 200;

    let (mut sim, client, namespace) =
        crate::metadata_read_frontier_tests::partition_freshness_cluster(REPLICAS, SEED);
    let old_primary = (0..REPLICAS)
        .find(|&replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_some_and(|state| state.is_primary && state.status == Status::Normal)
        })
        .expect("partition must have an initial primary");

    for index in 0..3 {
        crate::metadata_read_frontier_tests::commit_write(
            &mut sim,
            client.client_id(),
            old_primary,
            client.send_messages(namespace, &[Bytes::from(format!("warmup-{index}"))]),
        );
    }
    let baseline = crate::tests::submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        old_primary,
        client.poll_messages_at(namespace, 1, 1, 0, 100),
    );
    assert_eq!(baseline.header().status, 0);

    for peer in (0..REPLICAS).filter(|&peer| peer != old_primary) {
        if asymmetric {
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(old_primary), ProcessId::Replica(peer)) =
                Some(drop_unless_rebalancing);
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(old_primary)) =
                Some(drop_unless_rebalancing);
        } else {
            sim.network.set_link_filter(
                ProcessId::Replica(old_primary),
                ProcessId::Replica(peer),
                false,
            );
            sim.network.set_link_filter(
                ProcessId::Replica(peer),
                ProcessId::Replica(old_primary),
                false,
            );
        }
    }
    sim.throttle_replica(old_primary, 1, 4);

    let mut new_primary = None;
    for _ in 0..ELECTION_STEPS {
        sim.step();
        new_primary = (0..REPLICAS)
            .filter(|&replica| replica != old_primary)
            .find(|&replica| {
                sim.partition_consensus_state(usize::from(replica), namespace)
                    .is_some_and(|state| {
                        state.status == Status::Normal && state.view > 0 && state.is_primary
                    })
            });
        if new_primary.is_some() {
            break;
        }
    }
    let new_primary = new_primary.expect("backups must elect a new primary");

    for index in 0..2 {
        let mut committed = false;
        for _ in 0..WRITE_ATTEMPTS {
            let reply = crate::tests::submit_and_wait_for_reply(
                &mut sim,
                client.client_id(),
                new_primary,
                client.send_messages(namespace, &[Bytes::from(format!("fresh-{index}"))]),
            );
            if reply.header().status == 0 {
                committed = true;
                break;
            }
            assert_eq!(
                reply.header().status,
                IggyError::TransientNotAccepted.as_code()
            );
            for _ in 0..10 {
                sim.step();
            }
        }
        assert!(committed, "new primary must acknowledge fresh write");
    }

    let stale = crate::tests::submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        old_primary,
        client.poll_messages_at(namespace, 1, 1, 0, 100),
    );
    assert_eq!(
        stale.header().status,
        IggyError::TransientNotAccepted.as_code(),
        "CPU-starved old primary must refuse primary polls once the monotonic quorum window expired (asymmetric={asymmetric})"
    );
}

#[test]
fn given_cpu_starved_partition_primary_when_isolated_and_backups_commit_should_refuse_stale_polls()
{
    run_starved_primary_split_scenario(false);
}

#[test]
fn given_cpu_starved_partition_primary_when_asymmetrically_isolated_should_refuse_stale_polls() {
    run_starved_primary_split_scenario(true);
}
