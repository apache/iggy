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

//! Recovery after a replica crashes right after truncating an uncommitted
//! suffix during a view change, before certifying the new view.

use super::*;
use crate::stale_prepare_commit_tests::{isolate, polled};
use crate::storage::StoragePhase;

const TRUNCATION_STEPS: u32 = 20_000;
const EXTRA_CLIENT_A: u128 = 2;
const EXTRA_CLIENT_B: u128 = 3;

fn persisted_file_cluster(
    seed: u64,
) -> (Simulator, SimClient, SimClient, SimClient, IggyNamespace) {
    let mut config = FileBackedConfig::default();
    config.partition.disk_io = DiskIo::Buffered;
    let mut network = cluster_network(seed, CLUSTER_REPLICAS);
    network.client_count = 3;
    let namespace = IggyNamespace::new(1, 1, 0);
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        [CLIENT_ID, EXTRA_CLIENT_A, EXTRA_CLIENT_B].into_iter(),
        network,
        false,
        config,
    );
    sim.set_partition_durability(namespace, Durability::Persisted);
    sim.init_partition(namespace);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.primary_index(namespace).is_some()
            && (0..CLUSTER_REPLICAS)
                .all(|replica| sim.offsets(usize::from(replica), namespace).is_some())
    }));
    let client = SimClient::new(CLIENT_ID);
    let extra_a = SimClient::new(EXTRA_CLIENT_A);
    let extra_b = SimClient::new(EXTRA_CLIENT_B);
    sim.register_client_with_primary(&client);
    sim.register_client_with_primary(&extra_a);
    sim.register_client_with_primary(&extra_b);
    sim.discover_partition_contexts(&client);
    sim.discover_partition_contexts(&extra_a);
    sim.discover_partition_contexts(&extra_b);
    (sim, client, extra_a, extra_b, namespace)
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end double view-truncation crash recovery scenario"
)]
#[test]
fn given_two_replicas_after_view_truncation_when_crashing_before_certification_should_elect_primary_and_commit()
 {
    let (mut sim, client, extra_a, extra_b, namespace) = persisted_file_cluster(0x5EED_1696);
    let primary = sim.primary_index(namespace).unwrap();
    assert_eq!(primary, 0);

    // 1. Commit an initial message on all three replicas.
    let first = send_messages_to(&mut sim, &client, 0, namespace, b"base");
    assert_eq!(first.header().status, 0);
    let base_op = first.header().op;
    assert!(step_until_committed(
        &mut sim,
        0,
        namespace,
        base_op,
        SETUP_TOTAL_STEPS
    ));
    assert!(step_until_committed(
        &mut sim,
        1,
        namespace,
        base_op,
        SETUP_TOTAL_STEPS
    ));
    assert!(step_until_committed(
        &mut sim,
        2,
        namespace,
        base_op,
        SETUP_TOTAL_STEPS
    ));

    // Cut off replica 0 and give it a divergent uncommitted prepare.
    isolate(&mut sim, 0, true);
    let req0 = extra_a.send_messages(namespace, &[Bytes::from_static(b"div0")]);
    sim.submit_request(EXTRA_CLIENT_A, 0, req0.into_generic());
    let div0_op = base_op + 1;
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.partition_journaled_header(0, namespace, div0_op)
            .is_some()
    }));

    // Wait for replica 1 to lead with replica 2, commit a message, then isolate replica 1 and give
    // it a divergent uncommitted prepare.
    assert!(step_until_true(&mut sim, TRUNCATION_STEPS, |sim| {
        sim.partition_consensus_state(1, namespace)
            .is_some_and(|state| state.status == Status::Normal && state.is_primary)
    }));
    let second = send_messages_to(&mut sim, &client, 1, namespace, b"committed-v1");
    assert_eq!(second.header().status, 0);
    let v1_op = second.header().op;
    assert!(step_until_committed(
        &mut sim,
        2,
        namespace,
        v1_op,
        SETUP_TOTAL_STEPS
    ));

    isolate(&mut sim, 1, true);
    let req1 = extra_b.send_messages(namespace, &[Bytes::from_static(b"div1")]);
    sim.submit_request(EXTRA_CLIENT_B, 1, req1.into_generic());
    let div1_op = v1_op + 1;
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.partition_journaled_header(1, namespace, div1_op)
            .is_some()
    }));

    // 2. Connect replicas 0 and 2 so replica 2 leads view >= 2; pause replica 0
    //    right when WAL truncation lands so we deterministically crash it before
    //    it certifies the new view.
    sim.storage_faults(0)
        .pause_next(StorageOperation::Truncate, StoragePhase::BeforeCompletion);
    sim.network
        .set_link_filter(ProcessId::Replica(0), ProcessId::Replica(2), true);
    sim.network
        .set_link_filter(ProcessId::Replica(2), ProcessId::Replica(0), true);
    assert!(
        step_until_true(&mut sim, TRUNCATION_STEPS, |sim| {
            sim.storage_faults(0).is_paused()
        }),
        "replica 0 never truncated its divergent op on WAL"
    );
    // Let the truncation write complete, then immediately crash replica 0
    // before view certification lands.
    sim.storage_faults(0).resume();
    assert!(
        sim.partition_journaled_header(0, namespace, base_op)
            .is_some(),
        "replica 0 lost committed base_op during truncation"
    );
    sim.replica_crash(0);

    // Restart replica 0 (keep it isolated while replica 1 reconnects to
    // replica 2, whose view >= 2 strictly beats replica 1's view 1).
    sim.replica_restart(0);
    assert!(
        !partition_copy(&sim, 0, namespace).requires_state_transfer(),
        "restarted replica 0 must keep its certified prefix without forcing state transfer"
    );

    // Cut replica 0 off and connect replica 1 with replica 2; pause replica 1
    // right when WAL truncation of div1_op lands and crash it before certification.
    sim.network
        .set_link_filter(ProcessId::Replica(0), ProcessId::Replica(2), false);
    sim.network
        .set_link_filter(ProcessId::Replica(2), ProcessId::Replica(0), false);
    sim.storage_faults(1)
        .pause_next(StorageOperation::Truncate, StoragePhase::BeforeCompletion);
    sim.network
        .set_link_filter(ProcessId::Replica(1), ProcessId::Replica(2), true);
    sim.network
        .set_link_filter(ProcessId::Replica(2), ProcessId::Replica(1), true);
    assert!(
        step_until_true(&mut sim, TRUNCATION_STEPS, |sim| {
            sim.storage_faults(1).is_paused()
        }),
        "replica 1 never truncated div1_op on WAL"
    );
    sim.storage_faults(1).resume();
    assert!(
        sim.partition_journaled_header(1, namespace, v1_op)
            .is_some(),
        "replica 1 lost committed v1_op during truncation"
    );
    sim.replica_crash(1);
    sim.replica_restart(1);
    assert!(
        !partition_copy(&sim, 1, namespace).requires_state_transfer(),
        "restarted replica 1 must keep its certified prefix without forcing state transfer"
    );
    assert!(
        sim.partition_journaled_header(1, namespace, v1_op)
            .is_some(),
        "restarted replica 1 must retain committed v1_op before network heal"
    );
    sim.network.heal();

    // 3. The group must elect a primary and commit a new message.
    let leader = (0..TRUNCATION_STEPS)
        .find_map(|_| {
            sim.step();
            (0..3u8).find(|&replica| {
                sim.partition_consensus_state(usize::from(replica), namespace)
                    .is_some_and(|state| state.status == Status::Normal && state.is_primary)
                    && partition_copy(&sim, replica, namespace)
                        .consensus()
                        .applied_view_start()
            })
        })
        .expect("partition must elect a primary after both replicas restart");
    let final_reply = send_messages_to(&mut sim, &client, leader, namespace, b"after-double-cut");
    assert_eq!(final_reply.header().status, 0);
    let final_op = final_reply.header().op;
    for replica in 0..3u8 {
        assert!(step_until_committed(
            &mut sim,
            replica,
            namespace,
            final_op,
            TRUNCATION_STEPS
        ));
        let msgs: Vec<String> = polled(&mut sim, replica, namespace)
            .into_iter()
            .map(|(_, body)| body)
            .collect();
        assert_eq!(msgs, vec!["base", "committed-v1", "after-double-cut"]);
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end crash, view-truncation, and surviving-log preservation scenario"
)]
#[test]
fn given_replica_holding_acked_op_after_truncation_when_restarting_should_not_lose_it_via_install()
{
    let (mut sim, client, extra_a, _extra_b, namespace) = persisted_file_cluster(0x5EED_1693);
    let primary = sim.primary_index(namespace).unwrap();
    assert_eq!(primary, 0);
    // Let B = 0, A = 1, C = 2.
    let base = send_messages_to(&mut sim, &client, 0, namespace, b"base");
    assert_eq!(base.header().status, 0);
    let base_op = base.header().op;
    for replica in 0..3u8 {
        assert!(step_until_committed(
            &mut sim,
            replica,
            namespace,
            base_op,
            SETUP_TOTAL_STEPS
        ));
    }

    // 1. Hold Prepare and RepairPrepare to C (2) and Commit from B (0) to A (1),
    //    send "acked-msg" and wait for reply.
    let [b, a, c] = [0, 1, 2].map(ProcessId::Replica);
    *sim.network.link_filter_mut(b, c) -= Command::Prepare | Command::RepairPrepare;
    *sim.network.link_filter_mut(a, c) -= Command::Prepare | Command::RepairPrepare;
    sim.network.link_filter_mut(b, a).remove(Command::Commit);
    sim.network
        .link_filter_mut(b, a)
        .remove(Command::PrepareProgress);
    let acked = send_messages_to(&mut sim, &client, 0, namespace, b"acked-msg");
    assert_eq!(acked.header().status, 0);
    let acked_op = acked.header().op;
    assert!(
        sim.partition_journaled_header(2, namespace, acked_op)
            .is_none(),
        "lagging replica C must lack acked_op"
    );

    // 2. Cut B (0) off and give B one extra uncommitted message; let A (1) and C (2) elect A.
    isolate(&mut sim, 0, true);
    let extra = extra_a.send_messages(namespace, &[Bytes::from_static(b"extra-b")]);
    sim.submit_request(EXTRA_CLIENT_A, 0, extra.into_generic());
    let extra_op = acked_op + 1;
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.partition_journaled_header(0, namespace, extra_op)
            .is_some()
    }));
    // Keep Prepare and RepairPrepare from A to C blocked so C stays behind acked_op while A wins the new view.
    assert!(step_until_true(&mut sim, TRUNCATION_STEPS, |sim| {
        sim.partition_consensus_state(1, namespace)
            .is_some_and(|state| state.status == Status::Normal && state.is_primary)
    }));
    assert!(
        sim.partition_journaled_header(2, namespace, acked_op)
            .is_none(),
        "lagging replica C must still lack acked_op after A leads"
    );

    // 3. Reconnect B to A (still holding Prepare and RepairPrepare from A to B and A to C),
    //    pause right when WAL truncation of extra_op lands and crash B before certification.
    sim.storage_faults(0)
        .pause_next(StorageOperation::Truncate, StoragePhase::BeforeCompletion);
    sim.network.set_link_filter(b, a, true);
    sim.network.set_link_filter(a, b, true);
    *sim.network.link_filter_mut(a, b) -= Command::Prepare | Command::RepairPrepare;
    assert!(
        step_until_true(&mut sim, TRUNCATION_STEPS, |sim| {
            sim.storage_faults(0).is_paused()
        }),
        "replica B never truncated extra_op on WAL"
    );
    sim.storage_faults(0).resume();
    sim.replica_crash(0);
    sim.replica_restart(0);

    // 4. Give any install a chance to run while acked_op is still held from B and C.
    for _ in 0..2_000 {
        sim.step();
    }
    assert!(
        sim.partition_journaled_header(0, namespace, acked_op)
            .is_some(),
        "replica B lost acked_op before A crashed"
    );

    // 5. A loses its partition disk, heal all links, and check that acked-msg is never lost.
    sim.replica_crash(1);
    sim.replica_restart_losing_partitions(1, &[namespace]);
    sim.network.heal();
    let mut elected_leader = None;
    for _ in 0..TRUNCATION_STEPS {
        sim.step();
        if let Some(leader) = (0..3u8).find(|&replica| {
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_some_and(|state| state.status == Status::Normal && state.is_primary)
        }) {
            elected_leader = Some(leader);
            break;
        }
    }
    // Whether or not an election succeeded, B's surviving WAL/journal must
    // still hold acked_op (never wiped by an install from C).
    assert!(
        sim.partition_journaled_header(0, namespace, acked_op)
            .is_some(),
        "surviving journal on replica B lost acked_op after A lost its disk"
    );
    assert!(
        !partition_copy(&sim, 0, namespace).requires_state_transfer(),
        "replica B must not fall back to state transfer and discard acked_op"
    );
    if let Some(leader) = elected_leader {
        assert!(step_until_true(&mut sim, TRUNCATION_STEPS, |sim| {
            partition_copy(sim, leader, namespace)
                .consensus()
                .applied_view_start()
        }));
        let next = send_messages_to(&mut sim, &client, leader, namespace, b"after-loss");
        assert_eq!(next.header().status, 0);
        let msgs: Vec<String> = polled(&mut sim, leader, namespace)
            .into_iter()
            .map(|(_, body)| body)
            .collect();
        assert!(
            msgs.iter().any(|body| body == "acked-msg"),
            "acknowledged message was erased by install and overwritten: {msgs:?}"
        );
    }
}
