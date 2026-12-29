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
use crate::workload::{
    FaultInjector, Workload,
    actions::Action,
    options::{ActionWeights, WorkloadOptions},
    run_with_faults,
};

/// Partitions that every shard tick of `sim` visited, since its start.
fn partition_tick_visits(sim: &Simulator) -> u64 {
    sim.replicas
        .iter()
        .flat_map(|replica| &replica.shards)
        .map(|shard| shard.metrics().partition_tick_visits_value())
        .sum()
}

#[test]
fn given_committed_metadata_when_solo_replica_restarts_should_recover_from_own_wal() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: 1,
        client_count: 1,
        ..packet::PacketSimulatorOptions::default()
    };
    // Solo cluster: 1-of-1 quorum commits every metadata op the instant it is
    // journaled, giving a fully-committed WAL with no uncommitted suffix to
    // reconcile on restart.
    let mut sim = Simulator::new(1, std::iter::once(client_id), network_opts);
    let client = SimClient::new(client_id);
    sim.register_client_with_primary(&client);

    // Resolves the namespace of the stream and topic created below; `Some` exactly
    // when the Streams STM holds them.
    let resolve = |sim: &Simulator| {
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .namespace_from_partition(
                &iggy_binary_protocol::WireIdentifier::named("events").unwrap(),
                &iggy_binary_protocol::WireIdentifier::named("logs").unwrap(),
                0,
            )
    };

    // Drive committed metadata through consensus: a stream, then a topic with one
    // partition under it. Each appends a prepare to shard 0's WAL and mutates the
    // Streams STM. The topic references the stream, so the stream commits first.
    for msg in [
        client.create_stream("events"),
        client.create_topic("events", "logs", 1),
    ] {
        sim.submit_request(client_id, 0, msg.into_generic());
        for _ in 0..50 {
            sim.step();
        }
    }

    let namespace_before = resolve(&sim).expect("stream + topic must resolve after creation");
    let head_before = sim.replicas[0]
        .metadata_journal
        .last_op()
        .expect("metadata ops must have been appended to the WAL");
    let commit_before = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("solo shard 0 owns metadata consensus")
        .commit_min();
    assert_eq!(
        commit_before, head_before,
        "a solo replica commits every durable op, so commit tracks the WAL head"
    );

    // Crash and restart: the shards are dropped, losing all volatile consensus and
    // state-machine state, and rebuilt against the RETAINED WAL and superblock, so
    // recovery is from this replica's own disk with no peer.
    sim.replica_crash(0);
    sim.replica_restart(0);

    // The WAL bytes and index survived the restart.
    assert_eq!(
        sim.replicas[0].metadata_journal.last_op(),
        Some(head_before),
        "the metadata WAL head must survive a restart, bytes and index retained"
    );
    // Consensus recovered its op/commit from its own disk, not a fresh 0.
    let consensus_ref = sim.replicas[0].shards[0].plane.metadata();
    let consensus = consensus_ref
        .consensus
        .as_ref()
        .expect("restarted solo shard 0 owns metadata consensus");
    assert_eq!(
        consensus.commit_min(),
        head_before,
        "commit must be recovered from the retained WAL, not reset to 0"
    );
    // Replaying the retained WAL reconstructed the committed Streams STM, so the
    // stream and topic survive the restart from this replica's own disk.
    assert_eq!(
        resolve(&sim),
        Some(namespace_before),
        "the created stream/topic must survive the restart via WAL replay"
    );
}

#[test]
fn given_registered_client_when_solo_replica_restarts_should_recover_session_from_own_wal() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: 1,
        client_count: 1,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(1, std::iter::once(client_id), network_opts);
    let client = SimClient::new(client_id);

    // Register creates the client-table session; one committed metadata op caches
    // a reply for at-most-once dedup. Both live in the client table, which is not
    // part of the state machine and would otherwise reset to empty on restart.
    sim.register_client_with_primary(&client);
    sim.submit_request(client_id, 0, client.create_stream("events").into_generic());
    for _ in 0..50 {
        sim.step();
    }

    let epoch_before = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .client_table
        .borrow()
        .get_epoch(client_id);
    assert!(
        epoch_before.is_some(),
        "client must hold a session before the crash"
    );

    // Crash and restart: the client table drops with the shard and is rebuilt by
    // replaying the retained WAL through the same commit apply path the live
    // cluster uses.
    sim.replica_crash(0);
    sim.replica_restart(0);

    let epoch_after = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .client_table
        .borrow()
        .get_epoch(client_id);
    assert_eq!(
        epoch_after, epoch_before,
        "the client session must survive a restart, reconstructed from the retained WAL, \
         so a returning client is recognized instead of hitting NoSession"
    );
}

/// Failover retry absorbed by the partition dedup slice: a `SendMessages`
/// replay of an already-committed `(client, request)` on a NEW primary is
/// answered without re-executing. The slice is folded in on every replica
/// at commit, so the promoted primary knows the watermark its predecessor
/// established -- that inheritance is what this test proves.
#[test]
fn failover_retry_absorbed_by_partition_dedup() {
    let client_id: u128 = 1;
    let ns = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = dedup_cluster(client_id, ns);

    // Same `(client, session, request)` for replay; mirrors SDK's
    // connection-loss retry.
    let original_req = client.send_messages(ns, &[Bytes::from_static(b"failover-test")]);
    let replay_req = original_req.deep_copy();
    let original_request_id = original_req.header().request;

    sim.submit_request(client_id, 0, original_req.into_generic());

    let mut original_reply: Option<Message<ReplyHeader>> = None;
    for _ in 0..200 {
        let replies = sim.step();
        if !replies.is_empty() {
            original_reply = Some(replies[0].deep_copy());
            break;
        }
    }
    let original_reply = original_reply.expect("commit reply must arrive before primary crash");
    let original_commit_op = original_reply.header().commit;
    // Offset after exactly one committed batch: the duplicate must not
    // move it.
    let offset_after_original = sim.replicas[1].shards[0]
        .plane
        .partitions()
        .get_by_ns(&ns)
        .expect("partition must exist on a live replica")
        .stats
        .current_offset();
    assert_eq!(
        original_reply.header().request,
        original_request_id,
        "sanity: original reply must echo the request id"
    );

    // Crash primary. Real-world: TCP buffer might have lost reply
    // before ack; same retry path.
    sim.replica_crash(0);

    // Steps for view change across 4 survivors.
    for _ in 0..800 {
        sim.step();
    }

    // Find new primary via any live replica.
    let live = &sim.replicas[1].shards[0];
    let live_consensus = live
        .plane
        .partitions()
        .get_by_ns(&ns)
        .expect("partition must exist on a live replica")
        .consensus();
    assert!(
        live_consensus.view() > 0,
        "view must have advanced past the crashed primary"
    );
    let new_primary_idx = live_consensus.primary_index(live_consensus.view());
    assert_ne!(
        new_primary_idx, 0,
        "new primary must not be the crashed replica"
    );

    // Replay the SAME request to the new primary: the dedup slice it
    // inherited at commit must absorb it.
    sim.submit_request(client_id, new_primary_idx, replay_req.into_generic());

    let mut retry_reply: Option<Message<ReplyHeader>> = None;
    for _ in 0..200 {
        let replies = sim.step();
        if !replies.is_empty() {
            retry_reply = Some(replies[0].deep_copy());
            break;
        }
    }
    let retry_reply = retry_reply
        .expect("reply must arrive after retry; the new primary absorbs it as a duplicate");

    assert_eq!(
        retry_reply.header().request,
        original_request_id,
        "retry's reply must correlate to the request id"
    );
    assert_eq!(
        retry_reply.header().client,
        client_id,
        "retry must echo original client_id"
    );
    assert_eq!(
        retry_reply.header().status,
        0,
        "an absorbed duplicate is a success, not an error"
    );
    // The absorbed answer is synthesized at admission, so it never earns a
    // new op. Re-execution would have committed past the original.
    assert!(
        retry_reply.header().op <= original_commit_op,
        "retry must NOT re-execute (original commit={original_commit_op}, reply op={})",
        retry_reply.header().op
    );
    // The payload committed exactly once.
    let committed = sim.replicas[usize::from(new_primary_idx)].shards[0]
        .plane
        .partitions()
        .get_by_ns(&ns)
        .expect("partition must exist on the new primary")
        .stats
        .current_offset();
    assert_eq!(
        committed, offset_after_original,
        "duplicate must not append a second copy"
    );
}

/// A five-replica cluster with `client_id` registered and the partition `ns`
/// initialized.
fn dedup_cluster(client_id: u128, ns: IggyNamespace) -> (Simulator, SimClient) {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 5;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        ..packet::PacketSimulatorOptions::default()
    };

    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);
    sim.init_partition(ns);
    sim.register_client_with_primary(&client);
    (sim, client)
}

/// With a positive crash probability
/// the driver crashes followers (never the primary) but never below the
/// survivor floor, while the per-tick invariants stay green and the
/// surviving quorum keeps committing.
#[test]
fn crash_injection_spares_primary_and_keeps_quorum() {
    use crate::workload::{
        self, Workload,
        actions::Action,
        options::{ActionWeights, WorkloadOptions},
    };

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 5;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed: 0xC0FF_EE00,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        network_opts,
    );
    let client = client::SimClient::new(client_id);
    let ns_a = server_common::sharding::IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns_a);
    sim.register_client_with_primary(&client);

    let mut options = WorkloadOptions::new(0xC0FF_EE00, replica_count, vec![ns_a]);
    options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    options.crash_per_tick_ratio = 0.05;
    options.min_survivors = 3; // quorum of 5

    let mut wl = Workload::new(options);
    let clients = [client];
    // run() asserts the per-tick invariants every tick under injected crashes.
    let mut invariants = crate::workload::invariants::Invariants::new();
    let replies = workload::run(
        &mut sim,
        &mut wl,
        &clients,
        3_000,
        u64::MAX,
        &mut invariants,
    );

    let crashed = sim.crashed.len();
    assert!(
        crashed >= 1,
        "expected at least one crash injected over the run"
    );
    assert!(
        !sim.is_crashed(0),
        "primary (replica 0) must never be crashed"
    );
    assert!(
        usize::from(replica_count) - crashed >= 3,
        "must keep at least min_survivors=3 live (crashed={crashed})"
    );
    assert!(
        replies > 0,
        "surviving quorum must keep committing under follower crashes"
    );
}

/// Committed metadata prepare timestamps for `seed`: register plus two
/// stream creates, read back from replica 0's metadata journal.
fn metadata_prepare_timestamps(seed: u64) -> Vec<u64> {
    use consensus::MetadataHandle;
    use journal::{Journal, JournalHandle};

    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);
    sim.register_client_with_primary(&client);

    for name in ["clock-a", "clock-b"] {
        let msg = client.create_stream(name);
        sim.submit_request(client_id, 0, msg.into_generic());
        let mut got_reply = false;
        for _ in 0..100 {
            if !sim.step().is_empty() {
                got_reply = true;
                break;
            }
        }
        assert!(got_reply, "create_stream({name}) must commit");
    }

    let shard = &sim.replicas[0].shards[0];
    let journal = shard
        .plane
        .metadata()
        .journal
        .as_ref()
        .expect("shard 0 owns the metadata journal");
    // Ops 1..=3: Register, then the two creates.
    (1..=3)
        .map(|op| {
            journal
                .handle()
                .header(op)
                .expect("committed op must have a journal header")
                .timestamp
        })
        .collect()
}

/// Schedule hash for `seed` after stepping the consensus plane with no
/// client traffic, with the dispatch shell on or off.
fn consensus_schedule_hash(seed: u64, shell: bool) -> u64 {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let network_opts = packet::PacketSimulatorOptions {
        node_count: 3,
        client_count: 1,
        seed,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = if shell {
        Simulator::with_shards_shell(3, 1, std::iter::once(1u128), network_opts)
    } else {
        Simulator::with_shards(3, 1, std::iter::once(1u128), network_opts)
    };
    for _ in 0..20 {
        sim.step();
    }
    sim.schedule_hash()
}

/// With the injected [`SimClock`], primary-stamped prepare timestamps
/// are a pure function of the seed: identical across same-seed runs,
/// anchored at the synthetic sim epoch (not 1970, not wall clock),
/// and strictly monotonic per the clamp in
/// `next_monotonic_timestamp`.
#[test]
fn prepare_timestamps_replay_with_seed() {
    let first = metadata_prepare_timestamps(0xC10C_0001);
    let second = metadata_prepare_timestamps(0xC10C_0001);
    assert_eq!(
        first, second,
        "prepare timestamps diverged across same-seed runs"
    );
    for timestamp in &first {
        assert!(
            *timestamp >= deps::SIM_EPOCH_MICROS,
            "timestamp {timestamp} predates the sim epoch; wall clock leaked"
        );
        // Sim runs complete in well under a simulated day; a wall-clock
        // leak would stamp 2026-07+ values far past this bound.
        assert!(
            *timestamp < deps::SIM_EPOCH_MICROS + 86_400_000_000,
            "timestamp {timestamp} beyond epoch + 1 day; wall clock leaked"
        );
    }
    assert!(
        first.windows(2).all(|pair| pair[0] < pair[1]),
        "prepare timestamps must be strictly monotonic: {first:?}"
    );
}

/// Liveness adds timed tasks even without client traffic, so each admission
/// mode must reproduce its own schedule rather than the other mode's schedule.
#[test]
fn given_liveness_tasks_when_shell_replays_should_preserve_seeded_schedule() {
    const SEED: u64 = 0x5CED_0001;
    for shell in [false, true] {
        assert_eq!(
            consensus_schedule_hash(SEED, shell),
            consensus_schedule_hash(SEED, shell),
            "shell={shell}: schedule diverged at the same seed"
        );
        assert_ne!(
            consensus_schedule_hash(SEED, shell),
            consensus_schedule_hash(SEED + 1, shell),
            "shell={shell}: different seeds produced identical schedules"
        );
    }
}

/// Multi-shard replay: the same seed reproduces both the reply trace
/// and the executor schedule; a different seed diverges in both.
#[test]
fn multi_shard_replay_is_deterministic() {
    let (replies_a, schedule_a) = workload_hash(0xD0D0_0001, 4);
    let (replies_b, schedule_b) = workload_hash(0xD0D0_0001, 4);
    assert_eq!(replies_a, replies_b, "reply trace diverged at same seed");
    assert_eq!(schedule_a, schedule_b, "schedule diverged at same seed");

    let (replies_c, schedule_c) = workload_hash(0xD0D0_0002, 4);
    assert_ne!(replies_a, replies_c, "different seeds, identical replies");
    assert_ne!(
        schedule_a, schedule_c,
        "different seeds, identical schedule"
    );
}

/// A sleeping partition has nothing to do: ticks that visit every
/// partition give the replies and the executor schedule of ticks that
/// skip the sleeping ones.
#[test]
fn given_ticks_that_visit_every_partition_when_replayed_should_match_ticks_that_skip_sleepers() {
    for (seed, shards_per_replica) in [(0xDEAD_BEEF, 1), (0xD0D0_0001, 4)] {
        assert_eq!(
            workload_hash_visiting(seed, shards_per_replica, true),
            workload_hash(seed, shards_per_replica),
            "seed {seed:#x} on {shards_per_replica} shards per replica"
        );
    }
}

/// Partitions that took traffic hold a WAL, a repair ring and consumer
/// offsets. With no client left they sleep between their timeouts all
/// the same, so the two-mode tests compare runs that do skip partitions.
#[test]
fn given_partitions_that_took_traffic_when_the_clients_stop_should_sleep_between_timeouts() {
    assert_idle_partitions_sleep(|_| {});
}

/// The invariants of a fault run read every partition after each tick,
/// so a read that woke them would keep every partition of the run awake.
#[test]
fn given_an_oracle_that_reads_every_partition_after_each_tick_when_the_clients_stop_should_sleep_between_timeouts()
 {
    assert_idle_partitions_sleep(|sim| {
        let contradictions: u64 = (0..usize::from(sim.replica_count))
            .map(|replica| sim.applied_log_contradictions(replica))
            .sum();
        assert_eq!(contradictions, 0, "a run with no faults refused a log");
    });
}

/// Runs a workload on two partitions, lets them turn idle and requires
/// few partition visits in the idle ticks after, with `observe` called
/// after each of them.
fn assert_idle_partitions_sleep(observe: impl Fn(&Simulator)) {
    const WINDOW_TICKS: u64 = 1_000;
    const PARTITION_REPLICAS: u64 = 2 * 3;

    let (mut sim, _) = workload_run(0xD0D0_0001, 2, false);
    // Long enough for the last requests to commit and the groups to turn
    // idle.
    for _ in 0..2 * consensus::HeartbeatSchedule::default().busy_timeout_ticks {
        sim.step();
    }
    let before = partition_tick_visits(&sim);
    for _ in 0..WINDOW_TICKS {
        sim.step();
        observe(&sim);
    }
    let visits = partition_tick_visits(&sim) - before;
    assert!(visits > 0, "no heartbeat ran in {WINDOW_TICKS} ticks");
    assert!(
        visits <= PARTITION_REPLICAS * WINDOW_TICKS / 10,
        "{visits} visits of {PARTITION_REPLICAS} idle partitions in {WINDOW_TICKS} ticks: \
         some state keeps them awake"
    );
}

/// `(view, primary, commit, normal status)` of a partition group on one
/// replica.
type GroupState = Option<(u32, bool, u64, bool)>;

/// The state of each group of `namespaces` on each of `replicas`, group
/// by group.
fn group_states(
    sim: &Simulator,
    replicas: std::ops::Range<u8>,
    namespaces: &[IggyNamespace],
) -> Vec<GroupState> {
    namespaces
        .iter()
        .flat_map(|namespace| replicas.clone().map(move |replica| (replica, *namespace)))
        .map(|(replica, namespace)| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .map(|state| {
                    (
                        state.view,
                        state.is_primary,
                        state.commit_min,
                        state.status == consensus::Status::Normal,
                    )
                })
        })
        .collect()
}

/// The executor schedule, the state of each group on the survivors and
/// the partition visits, for an idle cluster that loses replica 0. No
/// client sends anything, so the heartbeats, the timeout of the backups
/// and the view changes behind it are all timer work.
fn idle_failover_run(seed: u64, every_partition: bool) -> (u64, Vec<GroupState>, u64) {
    const GROUPS: usize = 6;
    const SHARDS_PER_REPLICA: u16 = 2;
    let replica_count: u8 = 3;
    let mut sim = Simulator::with_shards(
        usize::from(replica_count),
        SHARDS_PER_REPLICA,
        std::iter::once(1),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count: 1,
            seed,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    if every_partition {
        sim.visit_every_partition();
    }
    let namespaces: Vec<_> = (0..GROUPS).map(|id| IggyNamespace::new(1, 1, id)).collect();
    for namespace in &namespaces {
        sim.init_partition(*namespace);
    }
    let schedule = consensus::HeartbeatSchedule::default();
    // Long enough for the groups to turn idle.
    for _ in 0..2 * schedule.busy_timeout_ticks {
        sim.step();
    }
    sim.replica_crash(0);
    // Past the wait of the backups of an idle group and their view change.
    for _ in 0..2 * schedule.idle_timeout_ticks {
        sim.step();
    }
    let states = group_states(&sim, 1..replica_count, &namespaces);
    (sim.schedule_hash(), states, partition_tick_visits(&sim))
}

/// [`idle_failover_run`] for groups that took traffic, and with replica 0
/// back at the end: it restarts with the log of one partition wiped. Its
/// other partition catches up from its own log, the wiped one by a state
/// transfer, both on groups that no client writes to.
fn idle_recovery_run(seed: u64, every_partition: bool) -> (u64, Vec<GroupState>, u64) {
    const REPLICAS: u8 = 3;
    let namespaces = [IggyNamespace::new(1, 1, 0), IggyNamespace::new(1, 1, 1)];
    let (mut sim, _) = workload_run(seed, 2, every_partition);
    let schedule = consensus::HeartbeatSchedule::default();
    for _ in 0..2 * schedule.busy_timeout_ticks {
        sim.step();
    }
    sim.replica_crash(0);
    for _ in 0..2 * schedule.idle_timeout_ticks {
        sim.step();
    }
    sim.replica_restart_losing_partitions(0, &namespaces[1..]);
    for _ in 0..4 * schedule.idle_timeout_ticks {
        sim.step();
    }
    for (namespace, expected) in [(namespaces[0], 0), (namespaces[1], 1)] {
        let counts = sim.transfer_history.partition_counts(namespace, 0);
        assert_eq!(counts.nonempty_completions, expected, "{namespace:?}");
    }
    let states = group_states(&sim, 0..REPLICAS, &namespaces);
    (sim.schedule_hash(), states, partition_tick_visits(&sim))
}

/// The restarted replica needs a repair, a state transfer and the views
/// that it missed, and only timers and the frames behind them drive an
/// idle group there.
#[test]
fn given_idle_groups_that_recover_a_replica_when_ticks_visit_every_partition_should_match_ticks_that_skip_sleepers()
 {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let (schedule, states, visits) = idle_recovery_run(0xD0D0_0001, false);
    for group in states.chunks(3) {
        let commits: Vec<_> = group
            .iter()
            .map(|state| state.map(|(_, _, commit, normal)| (commit, normal)))
            .collect();
        assert!(
            commits.iter().all(|state| *state == commits[1])
                && commits[1].is_some_and(|(commit, normal)| normal && commit > 0),
            "replica 0 did not catch up with a group that took traffic: {group:?}"
        );
    }
    let (schedule_visiting, states_visiting, visits_visiting) =
        idle_recovery_run(0xD0D0_0001, true);
    assert_eq!(
        (schedule, states),
        (schedule_visiting, states_visiting),
        "ticks that visit every partition changed the run, so a tick skipped a \
         partition with work"
    );
    assert!(
        visits <= visits_visiting / 10,
        "{visits} visits against {visits_visiting} with every partition due: the run \
         skipped too few partitions to compare"
    );
}

/// Only timers drive an idle cluster, so this run fails when a sleeping
/// partition misses one of its timeouts.
#[test]
fn given_an_idle_cluster_that_loses_a_replica_when_ticks_visit_every_partition_should_match_ticks_that_skip_sleepers()
 {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let (schedule, states, visits) = idle_failover_run(0x1D1E_0001, false);
    assert!(
        states.iter().flatten().any(|(view, ..)| *view > 0),
        "no group left view 0, so no timeout of a backup ran: {states:?}"
    );
    assert!(
        states.iter().flatten().all(|(.., normal)| *normal),
        "a group did not finish its view change: {states:?}"
    );
    let (schedule_visiting, states_visiting, visits_visiting) =
        idle_failover_run(0x1D1E_0001, true);
    assert_eq!(
        (schedule, states),
        (schedule_visiting, states_visiting),
        "ticks that visit every partition changed the run, so a tick skipped a \
         partition with work"
    );
    assert!(
        visits <= visits_visiting / 10,
        "{visits} visits against {visits_visiting} with every partition due: the run \
         skipped too few partitions to compare"
    );
}

/// A full fault run replays byte-identically from its seed.
///
/// The other determinism tests drive the workload inline, so nothing covered
/// `run_with_faults`, `FaultInjector` or `resubmit_due`: an injector drawing from
/// `rand::random` passed the whole suite. Crash and restart counts are compared
/// alongside the traces because a trace can match while the faults behind it
/// differ.
#[test]
fn fault_runs_replay_from_their_seed() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let (first, visits) = fault_run(0xFA17_0001, false);
    assert_eq!(
        (first, visits),
        fault_run(0xFA17_0001, false),
        "a fault run did not replay"
    );
    // Crashes, restarts and view changes included: a sleeping partition
    // has nothing to do, so visiting it changes neither the replies nor
    // the executor schedule.
    let (visiting, visits_visiting) = fault_run(0xFA17_0001, true);
    assert_eq!(
        first, visiting,
        "ticks that visit every partition changed the run, so a tick skipped a \
         partition with work"
    );
    assert!(
        visits < visits_visiting,
        "{visits} visits against {visits_visiting} with every partition due: no \
         partition slept, so the two runs compare nothing"
    );
    assert!(first.0 > 0, "the run produced no replies");
    assert!(
        first.2 > 0 && first.3 > 0,
        "no crash or restart was injected, so this compares a fault-free run: \
         got {} crashes and {} restarts",
        first.2,
        first.3,
    );
    assert_ne!(
        first,
        fault_run(0xFA17_0002, false).0,
        "two seeds produced the same trace, so the seed is not reaching the \
         injector"
    );
}

fn replica_visits(replica: &SimReplica) -> u64 {
    replica
        .shards
        .iter()
        .map(|shard| shard.metrics().partition_tick_visits_value())
        .sum()
}

// `(replies, schedule_hash, crashes, restarts)` for one run, with ticks
// that visit every partition when `every_partition` is set, and the
// partition visits of its ticks after the first.
fn fault_run(seed: u64, every_partition: bool) -> ((u64, u64, u64, u64), u64) {
    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count: 1,
            seed,
            packet_loss_probability: 0.02,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    if every_partition {
        sim.visit_every_partition();
    }
    let client = SimClient::new(client_id);
    let ns = server_common::sharding::IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    sim.register_client_with_primary(&client);

    let mut options = WorkloadOptions::new(seed, replica_count, vec![ns]);
    options.crash_per_tick_ratio = 0.02;
    options.restart_per_tick_ratio = 0.08;
    options.spare_primary = false;
    options.weights = ActionWeights::new(&[
        (Action::CreateStream, 30),
        (Action::SendMessages, 50),
        (Action::StoreConsumerOffset, 20),
    ]);
    let mut workload = Workload::new(options);
    let mut injector = FaultInjector::new(seed, replica_count);
    let clients = [client];
    let mut invariants = crate::workload::invariants::Invariants::new();
    let mut replies = 0;
    let mut visits = 0;
    // One tick per call, so the visits of each tick are read before a
    // restart drops the shards of its replica and their counters.
    for tick in 0..3_000 {
        let before: Vec<_> = sim
            .replicas
            .iter()
            .map(|replica| (replica.metadata_incarnation, replica_visits(replica)))
            .collect();
        replies += run_with_faults(
            &mut sim,
            &mut workload,
            &clients,
            1,
            u64::MAX,
            &mut injector,
            &mut invariants,
        );
        // The invariants read every partition after a tick, so a read
        // that woke them shows from the second tick on.
        if tick > 0 {
            visits += sim
                .replicas
                .iter()
                .zip(before)
                .map(|(replica, (incarnation, earlier))| {
                    let counted = if replica.metadata_incarnation == incarnation {
                        earlier
                    } else {
                        0
                    };
                    replica_visits(replica) - counted
                })
                .sum::<u64>();
        }
    }
    (
        (
            replies,
            sim.schedule_hash(),
            injector.crashes(),
            injector.restarts(),
        ),
        visits,
    )
}

/// Committed streams as `(slab id, name)` on one replica.
fn committed_stream_slabs(sim: &Simulator, replica_idx: usize) -> Vec<(usize, String)> {
    use metadata::impls::metadata::StreamsFrontend;
    sim.replicas[replica_idx].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .iter()
                .map(|(id, stream)| (id, stream.name.to_string()))
                .collect()
        })
}

/// A restarted replica assigns the same slab ids as a peer that never restarted.
///
/// `CreateStream::apply` takes `vacant_key()`, so slab ids follow insertion
/// order, and a restart used to seed the fillers after replaying the WAL rather
/// than before. The committed log matched either way, so nothing comparing
/// headers noticed, but partition ops address a namespace by slab id.
#[test]
fn a_restarted_replica_keeps_its_peers_slab_ids() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let mut sim = Simulator::new(
        usize::from(replica_count),
        std::iter::once(client_id),
        packet::PacketSimulatorOptions {
            node_count: replica_count,
            client_count: 1,
            seed: 0xC4E0_0005,
            ..packet::PacketSimulatorOptions::default()
        },
    );
    let client = SimClient::new(client_id);
    let ns = server_common::sharding::IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);
    sim.register_client_with_primary(&client);

    for sequence in 0..4u32 {
        let msg = client.create_stream(&format!("wl-slab-{sequence}"));
        sim.submit_request(client_id, 0, msg.into_generic());
        for _ in 0..40 {
            sim.step();
        }
    }

    let healthy = committed_stream_slabs(&sim, 0);
    assert!(
        healthy.iter().any(|(_, name)| name.starts_with("wl-")),
        "no workload stream committed, so the slab order below is only the seed"
    );

    let rejoining = 1u8;
    sim.replica_crash(rejoining);
    sim.replica_restart(rejoining);
    for _ in 0..2_000 {
        sim.step();
    }

    assert_eq!(
        committed_stream_slabs(&sim, usize::from(rejoining)),
        healthy,
        "the restarted replica assigned different slab ids than a peer holding \
         the same committed log, so a namespace names different streams on each"
    );
}

#[test]
fn given_checkpointing_cluster_when_replayed_should_preserve_the_schedule() {
    const SEED: u64 = 0xC4E0_0005;
    const REPLICAS: u8 = 3;
    const STREAMS: u32 = 40;

    let (first, first_client, _first_root) =
        checkpointing_cluster(REPLICAS, SEED, "replay", STREAMS);
    let (second, second_client, _second_root) =
        checkpointing_cluster(REPLICAS, SEED, "replay", STREAMS);

    assert_eq!(first.schedule_hash(), second.schedule_hash());
    for replica in 0..usize::from(REPLICAS) {
        assert!(snapshot_floor(&first, replica) > 0);
        assert_eq!(
            snapshot_floor(&first, replica),
            snapshot_floor(&second, replica)
        );
        assert_eq!(
            committed_stream_names(&first, replica),
            committed_stream_names(&second, replica)
        );
        assert_eq!(
            client_watermark(&first, replica, first_client),
            client_watermark(&second, replica, second_client)
        );
    }
}
