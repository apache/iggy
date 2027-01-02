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
use crate::partition_repair_driver_tests::{step_until_committed, wait_for_install_on};
use crate::stale_prepare_commit_tests::polled;
use crate::storage::{StorageOperation, StoragePhase};
use consensus::StateTransferStage;

/// Crashing the primary in a 5-node cluster: 4 survivors detect via
/// heartbeat timeout and elect a new primary via view change.
#[test]
fn view_change_after_primary_crash() {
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
        ..packet::PacketSimulatorOptions::default()
    };

    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );
    let client = SimClient::new(client_id);
    let ns = IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns);

    // Register the client with the consensus cluster.
    sim.register_client_with_primary(&client);

    // Send a message through the primary (replica 0) to verify normal operation.
    let msg = client.send_messages(ns, &[Bytes::from_static(b"before crash")]);
    sim.submit_request(client_id, 0, msg.into_generic());
    let mut got_reply = false;
    for _ in 0..100 {
        if !sim.step().is_empty() {
            got_reply = true;
            break;
        }
    }
    assert!(got_reply, "expected reply before crash");

    // Crash the primary.
    sim.replica_crash(0);

    // Run enough steps for the heartbeat timeout to fire
    // and the view change  to complete across 4 surviving replicas.
    for _ in 0..800 {
        sim.step();
    }

    // Verify that a new primary was elected in a higher view.
    let mut new_primary_found = false;
    for replica_idx in 1..replica_count {
        let replica = &sim.replicas[replica_idx as usize].shards[0];
        let partitions = replica.plane.partitions();
        let consensus = partitions
            .get_by_ns(&ns)
            .expect("partition must exist on every live replica")
            .consensus();
        if consensus.view() > 0 && consensus.status() == Status::Normal && consensus.is_primary() {
            new_primary_found = true;
        }
    }
    assert!(
        new_primary_found,
        "expected a new primary after crashing replica 0"
    );

    // Submit a request to the new primary and verify it commits.
    let c = sim.replicas[1].shards[0]
        .plane
        .partitions()
        .get_by_ns(&ns)
        .expect("partition must exist on replica 1")
        .consensus();
    let new_primary_idx = c.primary_index(c.view());

    let msg2 = client.send_messages(ns, &[Bytes::from_static(b"after view change")]);
    sim.submit_request(client_id, new_primary_idx, msg2.into_generic());
    let mut got_reply_after = false;
    for _ in 0..200 {
        if !sim.step().is_empty() {
            got_reply_after = true;
            break;
        }
    }
    assert!(
        got_reply_after,
        "expected reply from new primary after view change"
    );
}

/// Manual fixture seeding chooses the current metadata view. Materializing
/// that fixture must preserve the choice on every replica. This tests the
/// creation-view handoff, not the production placement selector.
#[test]
fn given_a_chosen_creation_view_when_a_group_materialises_should_seed_that_view() {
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
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );

    // Move the metadata plane off view 0 by crashing its view-0 primary.
    // Nothing has been written, so no partition group exists to move with
    // it: the group created below is genuinely fresh.
    sim.replica_crash(0);
    for _ in 0..800 {
        sim.step();
    }

    let metadata_primary = sim
        .metadata_primary_index()
        .expect("a live replica must own metadata consensus");
    assert_ne!(
        metadata_primary, 0,
        "the fixture needs a chosen view whose primary differs from the default replica 0"
    );

    // The manual fixture chooses this metadata view as its creation view.
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);

    let partition_primary = sim
        .primary_index(namespace)
        .expect("the group must exist on a live replica after materialisation");
    assert_eq!(
        partition_primary, metadata_primary,
        "materialization must preserve the primary selected by the fixture's creation view"
    );

    // Per replica, not just the aggregate: the seed is read locally on each
    // one, so a single replica left at view 0 would still elect itself
    // primary of that group while its peers disagree, and the aggregate
    // read above would not see it.
    for replica_idx in 0..replica_count {
        if sim.is_crashed(replica_idx) {
            continue;
        }
        let state = sim
            .partition_consensus_state(usize::from(replica_idx), namespace)
            .expect("a live replica must host the freshly materialised group");
        // Compared as primaries, not as view numbers: the two coincide only
        // while the view is below `replica_count`, and pinning the view
        // itself would make this fail on a second election for no reason.
        let seeded_primary = u8::try_from(state.view % u32::from(replica_count))
            .expect("a value modulo replica_count fits the u8 replica_count");
        assert_eq!(
            seeded_primary, metadata_primary,
            "replica {replica_idx} seeded its group at view {}, naming replica \
             {seeded_primary} instead of the fixture's chosen primary {metadata_primary}",
            state.view
        );
    }
}

/// A replica that missed a group's creation materialises it after the
/// metadata plane elected again. It must seed the view the group was CREATED
/// in, not the live metadata view: seeded above the group's real view, its
/// empty log outranks every peer in the next DVC merge and the committed ops
/// collect a nack quorum, wedging the group for good.
#[test]
fn given_a_late_materialiser_when_the_metadata_view_moved_on_should_seed_the_creation_view() {
    let (mut sim, client) = cluster(packet::PacketSimulatorOptions::default().seed);
    let replica_count = sim.replica_count;

    // Replica 0 is down while the group is created, at a metadata view its
    // crash moved off 0.
    sim.replica_crash(0);
    settle(&mut sim);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    let created_view = sim
        .partition_consensus_state(1, namespace)
        .expect("replica 1 materialised the group")
        .view;
    assert!(
        created_view > 0,
        "crashing replica 0 must have moved the metadata plane off view 0, or a \
         creation-view seed is indistinguishable from a view-0 start"
    );

    // Commit a write, so the group holds history a wrong seed could outrank.
    sim.register_client_with_primary(&client);
    let primary = sim
        .primary_index(namespace)
        .expect("a live replica hosts the group");
    let request = client.send_messages(namespace, &[Bytes::from_static(b"before")]);
    sim.submit_request(client.client_id(), primary, request.into_generic());
    let before = reply_within(&mut sim, 200).expect("the write commits on the fresh group");
    assert_eq!(before.header().status, 0);

    // Replica 0 returns without the group, then the metadata plane elects
    // again, so its live view now exceeds the view the group was created in.
    sim.replica_restart(0);
    settle(&mut sim);
    let metadata_primary = sim
        .metadata_primary_index()
        .expect("a live replica owns metadata consensus");
    sim.replica_crash(metadata_primary);
    settle(&mut sim);
    let moved_view = sim
        .metadata_view()
        .expect("a live replica owns metadata consensus");
    assert!(
        moved_view > created_view,
        "the second election must move the metadata view ({moved_view}) past the \
         group's creation view ({created_view})"
    );

    // Replica 0 materialises the group now.
    sim.init_partition(namespace);
    let seeded = sim
        .partition_consensus_state(0, namespace)
        .expect("replica 0 materialised the group")
        .view;
    assert_eq!(
        seeded, created_view,
        "a late materialiser must seed the group's creation view, not the live metadata \
         view {moved_view}: above the group's real view its empty log wins the next merge"
    );

    let late = partition_copy(&sim, 0, namespace);
    assert!(late.consensus().awaits_recovery_view());
    assert!(late.requires_state_transfer());
    sim.replica_restart(metadata_primary);

    let settled_primary = (0..4)
        .find_map(|_| {
            settle(&mut sim);
            (0..replica_count)
                .filter(|replica_idx| !sim.is_crashed(*replica_idx))
                .find(|replica_idx| {
                    sim.partition_consensus_state(usize::from(*replica_idx), namespace)
                        .is_some_and(|state| state.status == Status::Normal && state.is_primary)
                })
        })
        .unwrap_or_else(|| {
            panic!(
                "the group must elect a live primary once replica 0 joins it: {:?}",
                replica_states(&sim, replica_count, namespace)
            )
        });
    let request = client.send_messages(namespace, &[Bytes::from_static(b"after")]);
    sim.submit_request(client.client_id(), settled_primary, request.into_generic());
    let after = reply_within(&mut sim, 400).expect(
        "a write must commit after the late materialiser joined; a wedged merge \
         answers nothing",
    );
    assert_eq!(after.header().status, 0);
    let installed = wait_for_install_on(&mut sim, namespace, 0);
    assert!(
        installed
            .applied_op
            .is_some_and(|op| op >= before.header().op)
    );
    assert!(step_until_committed(
        &mut sim,
        0,
        namespace,
        after.header().op,
        SETUP_TOTAL_STEPS
    ));
    assert_eq!(
        polled(&mut sim, 0, namespace),
        [(0, "before".to_owned()), (1, "after".to_owned())]
    );
}

/// Step 800 times, room for the cluster to settle after a crash or a restart.
fn settle(sim: &mut Simulator) {
    for _ in 0..800 {
        sim.step();
    }
}

/// The first reply within `budget` steps.
fn reply_within(sim: &mut Simulator, budget: usize) -> Option<Message<ReplyHeader>> {
    (0..budget).find_map(|_| {
        let replies = sim.step();
        (!replies.is_empty()).then(|| replies[0].deep_copy())
    })
}

/// Whether each replica is down, and its consensus state of `namespace`.
fn replica_states(
    sim: &Simulator,
    replica_count: u8,
    namespace: IggyNamespace,
) -> Vec<(u8, bool, Option<PartitionConsensusState>)> {
    (0..replica_count)
        .map(|replica| {
            (
                replica,
                sim.is_crashed(replica),
                sim.partition_consensus_state(usize::from(replica), namespace),
            )
        })
        .collect::<Vec<_>>()
}

#[test]
fn given_committed_unmaterialized_groups_when_restarted_should_complete_their_first_lifecycle() {
    const PROGRESS_STEPS: usize = 4_000;
    let (mut sim, client) = cluster(0x4649_5253);
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.register_client_with_primary(&client);
    complete_metadata_op(&mut sim, &client, client.create_stream("late"));
    complete_metadata_op(&mut sim, &client, client.create_topic("late", "empty", 1));
    complete_metadata_op(&mut sim, &client, client.create_stream("replay-fence"));
    for replica in &sim.replicas {
        assert!(replica.partition_superblocks.borrow().is_empty());
        assert!(
            !replica
                .partition_shard(namespace)
                .plane
                .partitions()
                .contains(&namespace)
        );
    }
    for replica in 0..sim.replica_count {
        sim.replica_crash(replica);
    }
    for replica in 0..sim.replica_count {
        sim.replica_restart(replica);
        let metadata = sim.replicas[usize::from(replica)].shards[0]
            .plane
            .metadata();
        let epoch = metadata
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .expect("the committed create must survive metadata replay");
        assert!(epoch > 0 && epoch <= metadata.applied_frontier().recovered_revision());
    }
    sim.register_client_with_primary(&client);
    let primary = sim
        .metadata_primary_index()
        .expect("metadata has a live primary");
    let reply = submit_and_wait_for_reply(
        &mut sim,
        client.client_id(),
        primary,
        client.delete_topic("late", "empty"),
    );
    assert_eq!(
        metadata::stm::result::result_code(reply.body()),
        Some(IggyError::TransientNotCommitted.as_code())
    );
    let intent_op = reply.header().op;
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.replicas.iter().all(|replica| {
                !replica.shards[0]
                    .plane
                    .metadata()
                    .mux_stm
                    .streams()
                    .lifecycle_pending(intent_op)
            })
        }),
        "a never-materialized committed group must initialize and finish its delete after restart"
    );
}

#[test]
fn given_initialized_groups_when_all_partition_files_are_lost_should_remain_nonvoting() {
    const PROGRESS_STEPS: usize = 2_000;
    let (mut sim, client) = cluster(0x4552_4153);
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.register_client_with_primary(&client);
    complete_metadata_op(&mut sim, &client, client.create_stream("initialized"));
    complete_metadata_op(
        &mut sim,
        &client,
        client.create_topic("initialized", "history", 1),
    );
    sim.init_partition(namespace);
    sim.discover_partition_contexts(&client);
    commit_sends_everywhere(&mut sim, &client, namespace, 1);
    complete_metadata_op(&mut sim, &client, client.create_stream("replay-fence"));
    for replica in 0..sim.replica_count {
        sim.replica_crash(replica);
        let replica = &sim.replicas[usize::from(replica)];
        assert!(
            replica
                .partition_superblocks
                .borrow()
                .contains_key(&namespace)
        );
    }
    for replica in 0..sim.replica_count {
        sim.replica_restart_losing_partitions(replica, &[namespace]);
    }
    for _ in 0..PROGRESS_STEPS {
        sim.step();
    }
    for replica in &sim.replicas {
        let partitions = replica.partition_shard(namespace).plane.partitions();
        let partition = partitions
            .get_by_ns(&namespace)
            .expect("an initialized group's surviving store is reopened");
        assert!(
            !partition.consensus().recovery_election_allowed(),
            "losing partition files must not count as first initialization"
        );
        assert!(partition.requires_state_transfer());
        assert_eq!(partition.consensus().status(), Status::Recovering);
        assert_eq!(partition.consensus().commit_min(), 0);
    }
}

/// A replica that advanced its view, persisted it through the superblock gate,
/// then crashed recovers that view from its own disk, not a fresh 0. The
/// split-brain guarantee: a replica never forgets a view it acted in. Impossible
/// before the superblock, a rebuilt consensus starting at view 0.
#[test]
fn given_advanced_view_when_metadata_replica_restarts_should_recover_view_from_superblock() {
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
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );

    // Metadata consensus view of a replica's shard 0, if it owns one.
    let metadata_view = |sim: &Simulator, replica: u8| -> Option<u32> {
        let consensus = sim.replicas[replica as usize].shards[0]
            .plane
            .metadata()
            .consensus
            .as_ref()?;
        Some(consensus.view())
    };

    // Crash the metadata primary (replica 0) to force a view change on the
    // survivors; each persists the new view through the gate.
    sim.replica_crash(0);
    for _ in 0..800 {
        sim.step();
    }

    // Find the new metadata primary, elected at view >= 1.
    let primary = (1..replica_count)
        .find(|&replica| {
            sim.replicas[replica as usize].shards[0]
                .plane
                .metadata()
                .consensus
                .as_ref()
                .is_some_and(|consensus| {
                    consensus.view() > 0
                        && consensus.status() == Status::Normal
                        && consensus.is_primary()
                })
        })
        .expect("a metadata primary elected at view >= 1 after crashing replica 0");
    let view_before = metadata_view(&sim, primary).expect("primary owns metadata consensus");
    assert!(
        view_before >= 1,
        "expected an advanced view, got {view_before}"
    );

    // Crash and restart the new primary. Restart drops its shards, losing the
    // in-memory view, and rebuilds from the retained superblock.
    sim.replica_crash(primary);
    sim.replica_restart(primary);

    // It recovered its persisted view from the superblock, not a fresh 0.
    let view_after = metadata_view(&sim, primary).expect("restarted primary owns consensus");
    assert_eq!(
        view_after, view_before,
        "restarted replica must recover its persisted view from the superblock, not reset to 0"
    );

    // Zero traffic, so every WAL is empty and the recovered view came from the
    // superblock alone. Pinned, since it is what makes the gate below
    // load-bearing.
    assert!(
        sim.replicas[primary as usize]
            .metadata_journal
            .last_op()
            .is_none(),
        "no metadata traffic in this test, so the restarted replica's WAL must be empty"
    );

    // A recovered view is a prior life even with an empty WAL, so the replica
    // rejoins as a probing backup. Still primary-by-index for that view, so
    // resuming primaryship would have it act as primary in a view the survivors
    // may already have left, with no probe to correct it.
    let restarted = sim.replicas[primary as usize].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("restarted primary owns metadata consensus");
    assert!(
        restarted.is_primary(),
        "the restarted replica is still primary-by-index for the recovered view, \
         which is what makes ceding it necessary"
    );
    assert_eq!(
        restarted.status(),
        Status::Recovering,
        "a replica with a recovered view must probe for the current view, not \
         resume primaryship"
    );
    assert!(
        restarted.has_ceded_primaryship(),
        "a probing replica must be quorum-invisible until a StartView brings it \
         forward"
    );
}

#[test]
fn given_superblock_write_fails_when_primary_crashes_should_withhold_the_new_view_from_peers() {
    // The gate under test: a view-scoped send (DVC, StartView) must not go out
    // until the new view is durable. Failing one survivor's superblock writes
    // makes its persist gate return false, advancing its view in-memory while
    // withholding every view-scoped send. A StartViewChange is only a vote and
    // changes no view, so both survivors enter view 1. The faulted survivor leads
    // view 1 and can win it in memory, but its StartView never goes out, so the
    // working survivor never starts the view. Sending before persisting would
    // instead start a view whose primary has no durable record of it,
    // reintroducing split-brain on its restart. Positive control:
    // `given_advanced_view_when_metadata_replica_restarts_...`, same crash with
    // healthy superblocks.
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
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );

    // Replica 1 survives and is primary-by-index for view 1. Failing its
    // superblock keeps it from durably taking any new view, so it never sends a
    // DoViewChange or a StartView.
    sim.replicas[1].superblock.set_fail_writes();

    sim.replica_crash(0);
    for _ in 0..800 {
        sim.step();
    }

    let working = sim.replicas[2].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("replica 2 owns metadata consensus");
    assert!(
        working.view() == 0 || working.status() != Status::Normal,
        "replica 2 started view {} while the superblock write of its primary fails: \
         the persist gate must withhold the StartView",
        working.view()
    );

    // The faulted replica never durably recorded a new view, so a restart recovers
    // its old view, never one it might have voted in.
    let faulted = sim.replicas[1].shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("replica 1 owns metadata consensus");
    assert!(
        faulted.view() > 0,
        "the gate must withhold the SEND, not the view advance: with the view still \
         at 0 there was nothing to persist and this test would pass vacuously"
    );
    assert_eq!(
        sim.replicas[1].superblock.read_latest_sync(),
        None,
        "a failing superblock persists nothing, so no new view is durable"
    );

    // Bounded retry. Without a backoff the 10 ms consensus tick would run a full
    // `atomic_replace` (create, write, fsync, rename, dir fsync) every tick for as
    // long as the disk stays broken, on the executor that serves partition
    // traffic too.
    let attempts = sim.replicas[1].shards[0]
        .plane
        .metadata()
        .superblock_write_failures();
    assert!(attempts > 0, "the gate must have attempted a persist");
    assert!(
        attempts < 40,
        "superblock writes must back off, not retry every tick (attempted \
         {attempts} times)"
    );
}

/// Determinism: fresh simulator + workload from the same seed (network
/// and workload) produces an identical reply-header sequence.
#[test]
fn workload_replay_is_deterministic() {
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let h1 = workload_hash_for_seed(0xDEAD_BEEF);
    let h2 = workload_hash_for_seed(0xDEAD_BEEF);
    assert_eq!(
        h1, h2,
        "workload reply hash diverged across runs with the same seed"
    );

    // Sanity: a different seed should generally produce a different
    // trace. (Theoretically possible to collide, but vanishingly so.)
    let h3 = workload_hash_for_seed(0xCAFE_BABE);
    assert_ne!(
        h1, h3,
        "different seeds produced identical reply hashes; determinism collapsed"
    );

    // Fragile cross-run baseline, pinned to seed 0xDEAD_BEEF under the default
    // `ActionWeights`. Drifts on any change to reply shape, partition commit
    // values, or PRNG draw order. Draw order is sensitive to `pick_outcome`, so
    // adding an outcome to an op sampled in this window, or bumping a weight,
    // shifts the trace. Expect re-locks until error discriminants and reply bodies
    // stabilize the wire format.
    //
    // Re-locked for: METADATA_GROUP (1<<63) replacing the sim-only 0, moving both
    // reply headers and the `replica_id ^ namespace` jitter seed; replies dropping
    // the group id from the client wire; the v1 consumer-offset ops being removed,
    // shifting `Action` discriminants and draw order; those ops drawing the WIRE
    // consumer kind (1 / 2) instead of a bare boolean, kind 0 being no
    // `WireConsumer` discriminant so every such request was dropped unparsed (see
    // `ops::sample_consumer_kind`); and per-stream seeds moving from XOR salts to
    // [`SimSeeds`] alongside `Xoshiro256Plus` becoming `Xoshiro256PlusPlus`, which
    // together remap every stream; and partition ops drawing from the one shared
    // request counter instead of a separate sequence based at `1<<63`, which
    // renumbers every partition request id and so every reply header in the trace.
    // NoAck explicit offsets use the primary-local path. Ordinary Replicated
    // writes remain admitted, so their policy-scoped replies contribute to
    // the deterministic trace. Ownership fencing now refuses group offset
    // writes without an installed owner, changing the partition commit trace.
    // External groups expand the consumer-kind draw from two choices to three.
    // Rebalance probes consume network randomness and change the scheduled trace.
    // So do the eager `Commit`s a primary sends after each metadata commit, and
    // a backup re-acking a retransmit of an op it already applied: on this seed one
    // `PrepareOk` for the committed `Register`, which the primary ignores. Sending
    // the eager `Commit` to a backup only once it acked the op moves those sends.
    // So does re-probing each peer once partition admission opens at boot.
    assert_eq!(
        h1, 0xECC6_9F76_2D47_8F12,
        "workload reply hash drifted from locked baseline"
    );
}

/// After a mixed metadata and partition run drains, the shadow's predicted
/// streams equal the metadata committed on the leader.
///
/// Interleaves creates, deletes and partition sends from one client. A send
/// between two metadata ops once consumed a metadata request number, gapping the
/// next create; `SimClient`'s per-plane numbering keeps the metadata sequence
/// contiguous, so the mix drains and the auditor never misattributes a partition
/// reply to a metadata entry. Compares
/// against the leader only: a quorum-excluded backup has no idle catch-up, so
/// full cross-replica equality stays deferred (see [`oracle`]).
#[test]
fn quiesce_stream_entity_oracle_matches_leader() {
    use crate::workload::{
        self, Workload,
        actions::Action,
        options::{ActionWeights, WorkloadOptions},
        oracle,
    };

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
        seed: 0xC0FF_EE00,
        ..packet::PacketSimulatorOptions::default()
    };
    let mut sim = Simulator::new(
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );
    let client = client::SimClient::new(client_id);
    let ns_a = server_common::sharding::IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns_a);
    sim.register_client_with_primary(&client);

    let mut options = WorkloadOptions::new(0xC0FF_EE00, replica_count, vec![ns_a]);
    // The send between two metadata ops is the case that previously wedged the
    // next create. Sends do not touch the metadata entity sets, so the oracle
    // below still compares stream state cleanly.
    options.weights = ActionWeights::new(&[
        (Action::CreateStream, 50),
        (Action::DeleteStream, 25),
        (Action::SendMessages, 25),
    ]);
    let mut wl = Workload::new(options);

    let clients = [client];
    let mut invariants = crate::workload::invariants::Invariants::new();
    let replies = workload::run(
        &mut sim,
        &mut wl,
        &clients,
        2_000,
        u64::MAX,
        &mut invariants,
    );
    assert!(replies > 0, "workload produced no replies");

    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut wl, &clients, 5_000, &mut invariants),
        "system did not drain within the tick budget"
    );
    // Cross-replica agreement + entity oracle (single client => strict).
    oracle::assert_converged(&sim, &mut wl);
}

/// Under follower crashes the surviving quorum still drains and
/// agrees on the partition commit offset at quiesce.
#[test]
fn quiesce_partition_offsets_converge_under_crashes() {
    use crate::workload::{
        self, Workload,
        actions::Action,
        options::{ActionWeights, WorkloadOptions},
        oracle,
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
        replica_count as usize,
        std::iter::once(client_id),
        network_opts,
    );
    let client = client::SimClient::new(client_id);
    let ns_a = server_common::sharding::IggyNamespace::new(1, 1, 0);
    sim.init_partition(ns_a);
    sim.register_client_with_primary(&client);

    // Partition-only by design, isolating partition-offset convergence from
    // metadata lost to a crashed primary; the entity oracle runs in the no-crash
    // test. One follower crashed with quorum slack (5 replicas, floor 4, quorum
    // 3), so commits still reach quorum and the run drains.
    let mut options = WorkloadOptions::new(0xC0FF_EE00, replica_count, vec![ns_a]);
    options.weights = ActionWeights::new(&[(Action::SendMessages, 100)]);
    options.crash_per_tick_ratio = 0.05;
    options.min_survivors = 4;
    let mut wl = Workload::new(options);

    let clients = [client];
    let mut invariants = crate::workload::invariants::Invariants::new();
    let replies = workload::run(
        &mut sim,
        &mut wl,
        &clients,
        3_000,
        u64::MAX,
        &mut invariants,
    );
    assert!(replies > 0, "workload produced no replies");
    assert!(
        !sim.crashed.is_empty(),
        "expected at least one follower crash"
    );

    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut wl, &clients, 5_000, &mut invariants),
        "surviving quorum did not drain within the tick budget"
    );
    oracle::assert_converged(&sim, &mut wl);
}

/// A lossy network drains, because the client resends.
///
/// Without [`workload::Workload::due_resends`] this wedges immediately and
/// permanently: one in-flight slot per client, nothing times out, so the first
/// dropped request or reply strands that slot for the run. At 5% loss a 3000-tick
/// run drained a handful of replies and stopped, and `drive_to_quiesce` could
/// never finish, waiting on a reply the network had discarded.
///
/// Asserts the resend path ran rather than the seed getting lucky.
#[test]
fn packet_loss_resends_and_drains() {
    use crate::workload::{
        self, Workload,
        options::{ActionWeights, WorkloadOptions},
        oracle,
    };
    server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
        enabled: false,
        size: iggy_common::IggyByteSize::from(0u64),
        bucket_capacity: 1,
    });

    let replica_count: u8 = 3;
    let client_id: u128 = 1;
    let seed = 0x105_5A1A;
    let network_opts = packet::PacketSimulatorOptions {
        node_count: replica_count,
        client_count: 1,
        seed,
        packet_loss_probability: 0.05,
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

    let mut options = WorkloadOptions::new(seed, replica_count, vec![ns_a]);
    options.weights = ActionWeights::partition_only();
    let mut wl = Workload::new(options);

    let clients = [client];
    let mut invariants = crate::workload::invariants::Invariants::new();
    let replies = workload::run(
        &mut sim,
        &mut wl,
        &clients,
        3_000,
        u64::MAX,
        &mut invariants,
    );
    assert!(replies > 0, "lossy workload produced no replies");
    assert!(
        wl.resends() > 0,
        "no request timed out at 5% packet loss, so the resend path never ran; \
         raise the loss rate or lower request_timeout_ticks"
    );

    assert!(
        oracle::drive_to_quiesce(&mut sim, &mut wl, &clients, 20_000, &mut invariants),
        "{}",
        oracle::quiesce_failure_report(&sim, &wl),
    );
    oracle::assert_converged(&sim, &mut wl);
}

fn workload_hash_for_seed(seed: u64) -> u64 {
    workload_hash(seed, 1).0
}

fn pause_follower_empty_install(
    sim: &mut Simulator,
    follower: u8,
    namespace: IggyNamespace,
    steps: usize,
) {
    let mut armed = false;
    let mut paused_installing = false;
    for _ in 0..steps {
        let stage = sim.replicas[usize::from(follower)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .expect("follower hosts partition")
            .consensus()
            .state_transfer_stage();
        if !armed && stage == StateTransferStage::Fetching {
            armed = true;
            sim.storage_faults(follower)
                .pause_next(StorageOperation::DirectorySync, StoragePhase::BeforeEffect);
        }
        sim.step();
        let stage = sim.replicas[usize::from(follower)]
            .partition_shard(namespace)
            .plane
            .partitions()
            .get_by_ns(&namespace)
            .expect("follower hosts partition")
            .consensus()
            .state_transfer_stage();
        if stage == StateTransferStage::Installing && sim.storage_faults(follower).is_paused() {
            paused_installing = true;
            break;
        }
    }
    assert!(
        paused_installing,
        "follower never paused inside Installing while history reconciliation was held"
    );
}

#[test]
fn given_empty_history_install_when_reconciler_runs_should_not_panic() {
    const CLIENT_ID: u128 = 1;
    const PROGRESS_STEPS: usize = 4_000;
    let mut sim = Simulator::with_file_backed_partitions(
        3,
        1,
        std::iter::once(CLIENT_ID),
        PacketSimulatorOptions {
            node_count: 3,
            client_count: 1,
            seed: 0x5EED_1638,
            ..PacketSimulatorOptions::default()
        },
        false,
        FileBackedConfig::default(),
    );
    let client = SimClient::new(CLIENT_ID);
    let namespace = IggyNamespace::new(0, 0, 0);
    sim.register_client_with_primary(&client);
    complete_metadata_op(&mut sim, &client, client.create_stream("late"));
    complete_metadata_op(&mut sim, &client, client.create_topic("late", "empty", 1));
    complete_metadata_op(&mut sim, &client, client.create_stream("replay-fence"));

    for replica in 0..sim.replica_count {
        sim.replica_crash(replica);
    }
    // Replica 1 does not lead view 0 after the restart, so hold its empty-history
    // reconciliation until its transfer enters Installing.
    let follower = 1u8;
    sim.hold_partition_history_reconcile(follower, true);
    for replica in 0..sim.replica_count {
        sim.replica_restart(replica);
    }
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.init_partition(namespace);
            (0..sim.replica_count)
                .all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
        }),
        "not every replica hosted the unmaterialized partition"
    );

    pause_follower_empty_install(&mut sim, follower, namespace, PROGRESS_STEPS);

    // Exercise the partition-level guard directly while the install is paused,
    // then run the empty-history reconciler and let the install finish.
    {
        let shard = sim.replicas[usize::from(follower)].partition_shard(namespace);
        let partitions = shard.plane.partitions();
        let copy = partitions
            .get_mut_by_ns(&namespace)
            .expect("follower hosts partition");
        assert!(copy.consensus().roster_holds_no_history());
        assert_eq!(
            copy.consensus().state_transfer_stage(),
            StateTransferStage::Installing
        );
        copy.install_empty_history();
        assert!(
            copy.requires_state_transfer(),
            "install_empty_history must be a no-op while an install is running"
        );
        assert_eq!(
            copy.consensus().state_transfer_stage(),
            StateTransferStage::Installing
        );
    }
    sim.hold_partition_history_reconcile(follower, false);
    sim.step();
    sim.storage_faults(follower).resume();

    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            sim.replicas[usize::from(follower)]
                .partition_shard(namespace)
                .plane
                .partitions()
                .get_by_ns(&namespace)
                .is_some_and(|copy| {
                    copy.consensus().state_transfer_stage() == StateTransferStage::Idle
                        && !copy.requires_state_transfer()
                })
        }),
        "follower did not finish its install cleanly"
    );

    sim.register_client_with_primary(&client);
    sim.discover_partition_contexts(&client);
    let primary = (0..PROGRESS_STEPS)
        .find_map(|_| {
            sim.step();
            sim.primary_index(namespace)
        })
        .expect("partition has a primary");
    let request = client.send_messages(namespace, &[bytes::Bytes::from_static(b"after-install")]);
    let reply = submit_and_wait_for_reply(&mut sim, CLIENT_ID, primary, request);
    assert_eq!(reply.header().status, 0, "send after install must commit");
    let commit_op = reply.header().op;
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            (0..sim.replica_count).all(|replica| {
                sim.partition_consensus_state(usize::from(replica), namespace)
                    .is_some_and(|state| state.commit_min >= commit_op)
            })
        }),
        "all replicas did not commit op {commit_op}"
    );
}
