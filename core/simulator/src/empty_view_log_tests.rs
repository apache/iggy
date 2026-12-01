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

//! A view change can decide an empty log while one replica still holds an
//! op 1 that reached nobody. That replica drops the op, and its log is then
//! as empty as its peer's: the next op 1 chains onto nothing, whether the
//! replica starts the new view or adopts it.
//!
//! Two replicas, so every vote and every ack needs both of them. A replica
//! that still chained onto the dropped op could neither vote nor append,
//! and the pair would stop for good.

use super::partition_repair_driver_tests::sized_cluster;
use super::unservable_op_view_change_tests::set_link_drops;
use super::*;
use bytes::Bytes;

const SEED: u64 = 0x0E10;
const REPLICAS: u8 = 2;
const SHARDS_PER_REPLICA: u16 = 1;
/// Leads view 0 and journals the op that never reaches its peer.
const OLD_PRIMARY: u8 = 0;
const PEER: u8 = 1;

/// Steps for the pair to settle its next view: the primary loses its
/// heartbeat quorum, its view probe goes unanswered, and a view whose
/// candidate misses a vote lasts one status timeout. Each timer can start
/// out of phase, hence the factor.
const ELECTION_STEPS: u64 = 4
    * (consensus::TimeoutManager::NORMAL_HEARTBEAT_TICKS
        + consensus::TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS
            * consensus::PROBE_ATTEMPTS_MAX as u64
        + consensus::TimeoutManager::VIEW_CHANGE_STATUS_TICKS);

#[test]
fn given_an_empty_view_adopted_over_a_first_op_that_reached_no_backup_when_the_pair_changes_view_again_should_commit_the_next_send()
 {
    let (mut sim, client, namespace, stranded) = stranded_first_op(primary_stream);

    // The peer hears no heartbeat and the primary hears no reply, so the
    // pair elects the peer, whose log is empty.
    let adopted = (0..ELECTION_STEPS).any(|_| {
        sim.step();
        leads_a_later_view(&sim, PEER, namespace)
            && normal_view(&sim, OLD_PRIMARY, namespace) == normal_view(&sim, PEER, namespace)
            && sim
                .partition_journaled_header(usize::from(OLD_PRIMARY), namespace, 1)
                .is_none()
    });
    assert!(
        adopted,
        "the old primary never adopted an empty view of its peer: {:?}",
        states(&sim, namespace)
    );
    set_link_drops(&mut sim, OLD_PRIMARY, PEER, None);
    let adopted_view = normal_view(&sim, PEER, namespace);

    // A send now would hide a wrong chain head on the old primary, because
    // the prepare replaces it. A view change does not: drop the new
    // primary's stream first, so the pair needs the vote of the old primary
    // while its log is still empty.
    set_link_drops(&mut sim, PEER, OLD_PRIMARY, Some(primary_stream));
    let voted = (0..ELECTION_STEPS).any(|_| {
        sim.step();
        normal_view(&sim, OLD_PRIMARY, namespace) > adopted_view
    });
    set_link_drops(&mut sim, PEER, OLD_PRIMARY, None);
    assert!(
        voted,
        "the pair never changed view again, so the old primary cast no vote: {:?}",
        states(&sim, namespace)
    );

    assert_next_send_commits(&mut sim, &client, namespace, OLD_PRIMARY, &stranded);
}

#[test]
fn given_a_first_op_that_reached_no_backup_when_its_replica_starts_an_empty_view_should_commit_the_next_send()
 {
    let (mut sim, client, namespace, stranded) = stranded_first_op(primary_stream_and_votes);

    // The peer cannot start view 1 without the vote of the old primary, so
    // the pair moves on to a view that the old primary leads. The vote of
    // the peer proves the op uncommitted, and the merge drops it.
    let started = (0..ELECTION_STEPS).any(|_| {
        sim.step();
        leads_a_later_view(&sim, OLD_PRIMARY, namespace)
            && sim
                .partition_journaled_header(usize::from(OLD_PRIMARY), namespace, 1)
                .is_none()
    });
    assert!(
        started,
        "the old primary never started a view with an empty log: {:?}",
        states(&sim, namespace)
    );
    set_link_drops(&mut sim, OLD_PRIMARY, PEER, None);

    assert_next_send_commits(&mut sim, &client, namespace, OLD_PRIMARY, &stranded);
}

/// A two-replica partition whose primary journals op 1 alone, because
/// `withheld` drops what it sends its peer. Returns the header of that op.
fn stranded_first_op(
    withheld: fn(&packet::Packet) -> bool,
) -> (Simulator, SimClient, IggyNamespace, PrepareHeader) {
    let (mut sim, client) = sized_cluster(SEED, REPLICAS, SHARDS_PER_REPLICA);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    assert!(
        sim.partition_consensus_state(usize::from(OLD_PRIMARY), namespace)
            .is_some_and(|state| {
                state.is_primary && state.view == 0 && matches!(state.status, Status::Normal)
            }),
        "replica {OLD_PRIMARY} leads view 0 of a new partition"
    );
    set_link_drops(&mut sim, OLD_PRIMARY, PEER, Some(withheld));
    sim.submit_request(
        client.client_id(),
        OLD_PRIMARY,
        client
            .send_messages(namespace, &[Bytes::from_static(b"stranded")])
            .into_generic(),
    );
    let stranded = (0..SETUP_TOTAL_STEPS)
        .find_map(|_| {
            sim.step();
            sim.partition_journaled_header(usize::from(OLD_PRIMARY), namespace, 1)
        })
        .expect("the primary journals the send as op 1");
    assert!(
        sim.partition_journaled_header(usize::from(PEER), namespace, 1)
            .is_none(),
        "the op reached the backup"
    );
    (sim, client, namespace, stranded)
}

/// The next send commits as op 1 on both replicas, in place of `stranded`.
/// The client offers it to `target` first and then retries as clients do.
fn assert_next_send_commits(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    target: u8,
    stranded: &PrepareHeader,
) {
    let request = client
        .send_messages(namespace, &[Bytes::from_static(b"next")])
        .into_generic();
    let reply = sim.try_await_setup_reply(
        client,
        target,
        &request,
        iggy_binary_protocol::Operation::SendMessages,
    );
    assert_eq!(
        reply.map(|reply| reply.header().status),
        Some(0),
        "no send committed after the view that emptied the log: {:?}",
        states(sim, namespace)
    );
    let applied = (0..SETUP_TOTAL_STEPS).any(|_| {
        sim.step();
        states(sim, namespace)
            .into_iter()
            .all(|state| state.is_some_and(|state| state.commit_min >= 1))
    });
    assert!(
        applied,
        "a replica never applied the committed send: {:?}",
        states(sim, namespace)
    );
    let first_op = sim
        .partition_journaled_header(usize::from(OLD_PRIMARY), namespace, 1)
        .map(|header| header.checksum);
    assert_eq!(
        first_op,
        sim.partition_journaled_header(usize::from(PEER), namespace, 1)
            .map(|header| header.checksum),
        "the replicas hold different entries at op 1"
    );
    assert!(
        first_op.is_some_and(|checksum| checksum != stranded.checksum),
        "op 1 is still the entry that reached no backup"
    );
}

/// A partition prepare or commit heartbeat: all that a primary sends its
/// backup in normal operation.
fn primary_stream(packet: &packet::Packet) -> bool {
    matches!(
        packet.message.header().command,
        Command::Prepare | Command::Commit
    ) && view_scoped_partition_frame(&packet.message).is_some()
}

/// [`primary_stream`] and every partition `DoViewChange`, so the receiver
/// cannot start a view either.
fn primary_stream_and_votes(packet: &packet::Packet) -> bool {
    primary_stream(packet)
        || (packet.message.header().command == Command::DoViewChange
            && packet
                .message
                .try_as_typed::<DoViewChangeHeader>()
                .is_ok_and(|vote| vote.header().group != METADATA_GROUP))
}

/// Whether `replica` is the normal primary of a view after view 0.
fn leads_a_later_view(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> bool {
    sim.partition_consensus_state(usize::from(replica), namespace)
        .is_some_and(|state| {
            state.is_primary && state.view > 0 && matches!(state.status, Status::Normal)
        })
}

/// The view `replica` is in, if it is in normal status.
fn normal_view(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> Option<u32> {
    sim.partition_consensus_state(usize::from(replica), namespace)
        .filter(|state| matches!(state.status, Status::Normal))
        .map(|state| state.view)
}

/// The consensus state of both replicas, for a failure message.
fn states(
    sim: &Simulator,
    namespace: IggyNamespace,
) -> [Option<PartitionConsensusState>; REPLICAS as usize] {
    [OLD_PRIMARY, PEER]
        .map(|replica| sim.partition_consensus_state(usize::from(replica), namespace))
}
