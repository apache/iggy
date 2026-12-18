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

//! Every member of a `replicated` pair loses power before its WAL syncs, so
//! no member keeps the committed messages. The superblock of the member
//! that started a view change in between still names their offsets.

use super::partition_repair_driver_tests::sized_cluster;
use super::*;
use bytes::Bytes;

const SEED: u64 = 0x5EED_024C;
const REPLICAS: u8 = 2;
/// Sends committed before the power loss. One message each, so this is
/// also the frontier that their offsets end at.
const LOST_SENDS: u64 = 2;
/// Budget of each wait: the view probe of a lone primary, a view change or
/// a commit.
const PROGRESS_STEPS: usize = 4_000;
/// Steps in which both WAL writers finish the writes that the last
/// acknowledgments queued.
const WRITE_STEPS: usize = 100;

/// The primary of `namespace` once both replicas run one view.
fn settled_primary(sim: &Simulator, namespace: IggyNamespace) -> Option<u8> {
    let states = (0..REPLICAS)
        .map(|replica| sim.partition_consensus_state(usize::from(replica), namespace))
        .collect::<Option<Vec<_>>>()?;
    let settled = states
        .iter()
        .all(|state| state.status == Status::Normal && state.view == states[0].view);
    (0..REPLICAS).find(|replica| settled && states[usize::from(*replica)].is_primary)
}

/// The `offset_frontier` in the durable record of a replica's group.
fn recorded_frontier(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> Option<u64> {
    let stores = sim.replicas[usize::from(replica)]
        .partition_superblocks
        .borrow();
    let (_, superblock) = stores.get(&namespace)?;
    let record = superblock.read_latest_sync()?;
    VsrState::try_from(record.as_slice())
        .ok()
        .map(|state| state.offset_frontier)
}

/// The reply to a send on the settled pair, retrying a transient refusal
/// as a client does. `None` once `steps` run out.
fn commit_send(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    steps: usize,
) -> Option<Message<ReplyHeader>> {
    let mut steps = 0..steps;
    loop {
        let primary = steps.by_ref().find_map(|_| {
            sim.step();
            settled_primary(sim, namespace)
        })?;
        sim.discover_partition_contexts(client);
        let request = client.send_messages(
            namespace,
            &[Bytes::from_static(b"after"), Bytes::from_static(b"restart")],
        );
        let request_id = request.header().request;
        sim.submit_request(client.client_id(), primary, request.into_generic());
        let reply = steps.by_ref().find_map(|_| {
            sim.step()
                .into_iter()
                .find(|reply| reply.header().request == request_id)
        })?;
        if reply.header().status != IggyError::TransientNotAccepted.as_code() {
            return Some(reply);
        }
    }
}

/// What a replica holds of the sends up to `through_op`: its offsets and the
/// checksum of each journaled prepare.
fn held(
    sim: &Simulator,
    replica: u8,
    namespace: IggyNamespace,
    through_op: u64,
) -> (Option<PartitionOffsets>, Vec<(u64, u128)>) {
    let replica = usize::from(replica);
    (
        sim.offsets(replica, namespace),
        sim.partition_journaled_headers(replica, namespace, 1..=through_op)
            .into_iter()
            .flatten()
            .map(|(op, header)| (op, header.checksum))
            .collect(),
    )
}

fn describe(sim: &Simulator, namespace: IggyNamespace) -> String {
    format!(
        "states={:?}, offsets={:?}, recorded frontiers={:?}",
        (0..REPLICAS)
            .map(|replica| sim.partition_consensus_state(usize::from(replica), namespace))
            .collect::<Vec<_>>(),
        (0..REPLICAS)
            .map(|replica| sim.offsets(usize::from(replica), namespace))
            .collect::<Vec<_>>(),
        (0..REPLICAS)
            .map(|replica| recorded_frontier(sim, replica, namespace))
            .collect::<Vec<_>>()
    )
}

/// The twin of the power loss below. The processes die and the machines
/// keep running, so the OS still holds what each WAL wrote without a sync,
/// and the restart must keep it and elect on it.
#[test]
fn given_a_replicated_pair_whose_processes_were_killed_when_restarted_should_keep_the_sends_its_wal_had_not_synced()
 {
    let (mut sim, client) = sized_cluster(SEED, REPLICAS, 1);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.set_partition_durability(namespace, Durability::Replicated);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);

    let primary = (0..PROGRESS_STEPS)
        .find_map(|_| {
            sim.step();
            settled_primary(&sim, namespace)
        })
        .expect("the fresh pair elects a primary");
    let mut kept_op = 0;
    for _ in 0..LOST_SENDS {
        let reply = tests::submit_and_wait_for_reply(
            &mut sim,
            client.client_id(),
            primary,
            client.send_messages(namespace, &[Bytes::from_static(b"kept")]),
        );
        assert_eq!(reply.header().status, 0);
        kept_op = reply.header().commit;
    }
    // An acknowledgment leaves once its WAL write is queued, and a kill
    // takes a write that is still queued.
    for _ in 0..WRITE_STEPS {
        sim.step();
    }
    let before: Vec<_> = (0..REPLICAS)
        .map(|replica| held(&sim, replica, namespace, kept_op))
        .collect();
    assert!(
        before
            .iter()
            .all(|(_, journaled)| journaled.len() as u64 == LOST_SENDS),
        "every member journals the sends before the kill: {before:?}"
    );

    for replica in 0..REPLICAS {
        sim.replica_kill(replica);
    }
    for replica in 0..REPLICAS {
        sim.replica_restart_losing_unsynced_messages(replica);
        assert_eq!(
            sim.replicas[usize::from(replica)].partial_wal_resets.get(),
            0
        );
    }
    let after: Vec<_> = (0..REPLICAS)
        .map(|replica| held(&sim, replica, namespace, kept_op))
        .collect();
    assert_eq!(
        after,
        before,
        "a member lost sends that the OS still held: {}",
        describe(&sim, namespace)
    );

    let reply = commit_send(&mut sim, &client, namespace, PROGRESS_STEPS).unwrap_or_else(|| {
        panic!(
            "the pair never committed a send after the restart: {}",
            describe(&sim, namespace)
        )
    });
    assert_eq!(reply.header().status, 0);
    let committed_op = reply.header().commit;
    assert!(
        committed_op > kept_op,
        "the new send must land behind the kept ones, not in their place"
    );
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            (0..REPLICAS).all(|replica| {
                sim.partition_consensus_state(usize::from(replica), namespace)
                    .is_some_and(|state| state.commit_min >= committed_op)
            })
        }),
        "a member never committed the send: {}",
        describe(&sim, namespace)
    );
    for replica in 0..REPLICAS {
        assert_eq!(
            held(&sim, replica, namespace, kept_op).1,
            before[usize::from(replica)].1,
            "replica {replica} replaced a kept send after the election"
        );
    }
    assert_eq!(
        sim.offsets(0, namespace),
        sim.offsets(1, namespace),
        "the members hold the sends at different offsets"
    );
}

#[test]
fn given_a_replicated_pair_that_lost_power_unsynced_when_one_superblock_names_the_lost_offsets_should_commit_a_new_send()
 {
    let (mut sim, client) = sized_cluster(SEED, REPLICAS, 1);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.set_partition_durability(namespace, Durability::Replicated);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);

    let survivor = (0..PROGRESS_STEPS)
        .find_map(|_| {
            sim.step();
            settled_primary(&sim, namespace)
        })
        .expect("the fresh pair elects a primary");
    let first_down = 1 - survivor;
    let mut lost_op = 0;
    for _ in 0..LOST_SENDS {
        let reply = tests::submit_and_wait_for_reply(
            &mut sim,
            client.client_id(),
            survivor,
            client.send_messages(namespace, &[Bytes::from_static(b"lost")]),
        );
        assert_eq!(reply.header().status, 0);
        lost_op = reply.header().commit;
    }

    sim.replica_crash(first_down);
    // The primary loses its heartbeat quorum, finds no primary to follow and
    // starts a view change alone. The superblock write of the new view
    // records the committed offsets.
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            recorded_frontier(&sim, survivor, namespace) == Some(LOST_SENDS)
        }),
        "the survivor never recorded the committed offsets: {}",
        describe(&sim, namespace)
    );
    sim.replica_crash(survivor);

    sim.replica_restart_losing_unsynced_messages(first_down);
    sim.replica_restart_losing_unsynced_messages(survivor);
    for replica in [first_down, survivor] {
        assert_eq!(
            sim.replicas[usize::from(replica)].partial_wal_resets.get(),
            0
        );
        assert!(
            sim.partition_consensus_state(usize::from(replica), namespace)
                .is_some_and(|state| state.commit_min == 0)
                && sim
                    .partition_journaled_headers(usize::from(replica), namespace, 1..=lost_op)
                    .is_some_and(|headers| headers.is_empty()),
            "replica {replica} kept sends that its WAL had not synced: {}",
            describe(&sim, namespace)
        );
    }
    assert_eq!(
        recorded_frontier(&sim, survivor, namespace),
        Some(LOST_SENDS)
    );
    assert_eq!(
        recorded_frontier(&sim, first_down, namespace).unwrap_or(0),
        0
    );

    let reply = commit_send(&mut sim, &client, namespace, PROGRESS_STEPS).unwrap_or_else(|| {
        panic!(
            "the pair never committed a send after the restart: {}",
            describe(&sim, namespace)
        )
    });
    assert_eq!(reply.header().status, 0);

    let committed_op = reply.header().commit;
    assert!(
        (0..PROGRESS_STEPS).any(|_| {
            sim.step();
            (0..REPLICAS).all(|replica| {
                sim.partition_consensus_state(usize::from(replica), namespace)
                    .is_some_and(|state| state.commit_min >= committed_op)
            })
        }),
        "a member never committed the send: {}",
        describe(&sim, namespace)
    );
    assert_eq!(
        sim.offsets(usize::from(first_down), namespace),
        sim.offsets(usize::from(survivor), namespace),
        "the members hold the send at different offsets"
    );
    assert_eq!(
        tests::retained_prepare(&sim, usize::from(first_down), namespace, committed_op).as_slice(),
        tests::retained_prepare(&sim, usize::from(survivor), namespace, committed_op).as_slice(),
        "the members journaled different bytes for the send"
    );
}
