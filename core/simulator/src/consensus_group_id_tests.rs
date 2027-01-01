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

//! A backup that learns of committed partitions without replicating their
//! prepares, by journal repair or by a state transfer, assigns no consensus
//! group of theirs again once it leads.

use super::*;
use crate::metadata_read_frontier_tests::commit_write;
use crate::partition_repair_driver_tests::step_until_true;
use crate::tests::ordered_checkpointing_sim;
use crate::view_change_data_loss_tests::ordered_registered_clients;
use consensus::Status;
use journal::Journal;

const STREAM: &str = "groups";
const PARTITIONS: u32 = 3;
const FIRST_PRIMARY: u8 = 0;
/// Misses the create and leads view 1.
const LAGGING: u8 = 1;
const REPLICAS: u8 = 3;
/// Commits after the create that carry the WAL floor of a checkpointing
/// cluster past it.
const EVICTING_STREAMS: usize = 40;
const SETTLE_STEPS: u32 = 4_000;
const ELECTION_STEPS: u32 = 6_000;
const READINESS_STEPS: u32 = 1_000;

#[test]
fn given_a_backup_that_repaired_a_topic_create_when_it_leads_should_assign_new_consensus_groups() {
    let (mut sim, [client]) = ordered_registered_clients(0x5EED_1662, REPLICAS, [1], 1);
    commit_write(
        &mut sim,
        client.client_id(),
        FIRST_PRIMARY,
        client.create_stream(STREAM),
    );
    set_lagging_links(&mut sim, false);
    commit_write(
        &mut sim,
        client.client_id(),
        FIRST_PRIMARY,
        client.create_topic(STREAM, "missed", PARTITIONS),
    );
    set_lagging_links(&mut sim, true);
    catch_up_and_lead(&mut sim, &client);
}

#[test]
fn given_a_backup_that_installed_a_topic_create_when_it_leads_should_assign_new_consensus_groups() {
    let (mut sim, client, _root) = ordered_checkpointing_sim(REPLICAS, 0x5EED_1663);
    commit_write(
        &mut sim,
        client.client_id(),
        FIRST_PRIMARY,
        client.create_stream(STREAM),
    );
    set_lagging_links(&mut sim, false);
    let created = commit_write(
        &mut sim,
        client.client_id(),
        FIRST_PRIMARY,
        client.create_topic(STREAM, "missed", PARTITIONS),
    );
    for index in 0..EVICTING_STREAMS {
        commit_write(
            &mut sim,
            client.client_id(),
            FIRST_PRIMARY,
            client.create_stream(&format!("evicting-{index}")),
        );
    }
    assert!(
        sim.replicas[usize::from(FIRST_PRIMARY)]
            .metadata_journal
            .snapshot_op()
            >= created,
        "the primary still holds the create in its WAL, so the backup can repair it"
    );
    set_lagging_links(&mut sim, true);
    catch_up_and_lead(&mut sim, &client);
    assert!(
        sim.replicas[usize::from(LAGGING)]
            .metadata_journal
            .snapshot_op()
            >= created,
        "the lagging backup caught up without a state transfer"
    );
}

fn set_lagging_links(sim: &mut Simulator, enabled: bool) {
    for peer in (0..REPLICAS).filter(|&peer| peer != LAGGING) {
        for (from, to) in [(peer, LAGGING), (LAGGING, peer)] {
            sim.network
                .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), enabled);
        }
    }
}

/// Let [`LAGGING`] catch up, make it the primary with every replica back in
/// its view, then create another topic through it and check the consensus
/// groups every replica committed.
fn catch_up_and_lead(sim: &mut Simulator, client: &SimClient) {
    let committed = applied(sim, FIRST_PRIMARY);
    assert!(
        step_until_true(sim, SETTLE_STEPS, |sim| applied(sim, LAGGING) >= committed),
        "the lagging backup never caught up"
    );
    sim.replica_crash(FIRST_PRIMARY);
    assert!(
        step_until_true(sim, ELECTION_STEPS, |sim| normal_primary(sim, LAGGING)),
        "the lagging backup never led"
    );
    sim.replica_restart(FIRST_PRIMARY);
    assert!(
        step_until_true(sim, SETTLE_STEPS, |sim| {
            let leader = applied(sim, LAGGING);
            (0..REPLICAS).all(|replica| {
                consensus_of(sim, replica).status() == Status::Normal
                    && applied(sim, replica) == leader
            })
        }),
        "the restarted replica never rejoined the view"
    );

    // A create that placement refuses still takes consensus groups, so it
    // waits for readiness from every node in the new view.
    for _ in 0..READINESS_STEPS {
        sim.step();
    }
    let admitted = create_once(
        sim,
        client,
        client.create_topic(STREAM, "admitted", PARTITIONS),
    );
    assert!(step_until_true(sim, SETTLE_STEPS, |sim| {
        (0..REPLICAS).all(|replica| applied(sim, replica) >= admitted)
    }));
    for replica in 0..REPLICAS {
        let mut groups = committed_groups(sim, replica);
        assert_eq!(
            groups.len(),
            2 * PARTITIONS as usize,
            "replica {replica} must hold both topics"
        );
        groups.sort_unstable();
        groups.dedup();
        assert_eq!(
            groups.len(),
            2 * PARTITIONS as usize,
            "replica {replica} committed two partitions under one consensus group"
        );
    }
}

/// Submit `request` to [`LAGGING`] once and return the op it committed at.
fn create_once(
    sim: &mut Simulator,
    client: &SimClient,
    request: Message<RoutedRequestHeader>,
) -> u64 {
    let request_id = request.header().request;
    sim.submit_request(client.client_id(), LAGGING, request.into_generic());
    let reply = (0..SETTLE_STEPS)
        .find_map(|_| {
            sim.step()
                .into_iter()
                .find(|reply| reply.header().request == request_id)
        })
        .expect("the new primary never answered the create");
    assert_eq!(
        iggy_binary_protocol::result_code(reply.body()),
        Some(0),
        "the new primary refused the create"
    );
    reply.header().commit
}

/// The consensus group of every partition `replica` committed.
fn committed_groups(sim: &Simulator, replica: u8) -> Vec<u64> {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|streams| {
            streams
                .items
                .iter()
                .flat_map(|(_, stream)| stream.topics.iter())
                .flat_map(|(_, topic)| topic.partitions.iter())
                .map(|partition| partition.consensus_group_id)
                .collect()
        })
}

fn consensus_of(sim: &Simulator, replica: u8) -> &consensus::VsrConsensus<bus::SharedSimOutbox> {
    sim.metadata_consensus(usize::from(replica))
        .expect("shard 0 owns the metadata consensus")
}

fn applied(sim: &Simulator, replica: u8) -> u64 {
    consensus_of(sim, replica).commit_min()
}

fn normal_primary(sim: &Simulator, replica: u8) -> bool {
    let consensus = consensus_of(sim, replica);
    consensus.is_primary() && consensus.status() == Status::Normal
}
