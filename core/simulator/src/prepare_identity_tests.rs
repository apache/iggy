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

//! A prepare's identity must name its batch.
//!
//! A primary whose clock stepped back stamps each op one microsecond past the
//! last one it observed. When it comes back without its own copy of an op, as
//! after losing its partition files, and projects a request again at that op,
//! which only a cut-off backup holds, the two copies carry the same op,
//! timestamp, parent and size. Their batches still differ when the client reuses
//! the request id for another payload, or when an encrypted stream draws a fresh
//! nonce on each admission. If the identity left the batch out, the backup would
//! take the committed copy for its own and serve messages that no other replica
//! holds.

use crate::Simulator;
use crate::client::SimClient;
use crate::packet::ProcessId;
use crate::partition_repair_driver_tests::{group_state, sized_cluster, step_until_true};
use crate::stale_prepare_commit_tests::{is_do_view_change, isolate, polled, primary_of};
use crate::unservable_op_view_change_tests::{
    is_group_prepare, is_group_repair_request, namespace, set_link_drops,
};
use crate::workload::state_checker::{assert_applied_data_agrees, assert_partition_prefixes_agree};
use bytes::Bytes;
use consensus::{PartitionsHandle, Sequencer, Status};
use iggy_binary_protocol::{Operation, PrepareHeader, RoutedRequestHeader};
use server_common::Message;

const SEED: u64 = 0x5EED_1D57;
const REPLICAS: u8 = 5;
/// Leads view 0, projects the request twice, and leads again in view 5.
const OLD_PRIMARY: u8 = 0;
/// Leads view 1 and is cut off to end it.
const INTERIM_PRIMARY: u8 = 1;
/// Lead views 2 and 3, which never start.
const SKIPPED: [u8; 2] = [2, 3];
/// The only backup that gets the first copy, cut off until the second commits.
const HOLDER: u8 = 4;
/// Keeps the wall clock below the committed op for the whole run, as an NTP
/// step back would.
const CLOCK_STEP_BACK_MICROS: i64 = -86_400_000_000;
const STEPS: u32 = 60_000;
const FIRST: &str = "ORDER:PAY_ALICE!";
const SECOND: &str = "ORDER:PAY_BOBBY!";

#[test]
fn given_a_request_projected_twice_at_one_op_and_timestamp_when_the_holder_of_the_first_copy_rejoins_should_serve_the_committed_batch()
 {
    let namespace = namespace();
    let (mut sim, client) = sized_cluster(SEED, REPLICAS, 1);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    assert_eq!(primary_of(&sim, OLD_PRIMARY, namespace, 0), OLD_PRIMARY);
    send(&mut sim, &client, "committed");
    let (_, _, committed, _) = group_state(&sim, OLD_PRIMARY, namespace);
    step_until(&mut sim, "every replica committed the first send", |sim| {
        (0..REPLICAS).all(|replica| group_state(sim, replica, namespace).2 >= committed)
    });
    sim.set_clock_skew_micros(CLOCK_STEP_BACK_MICROS);

    let lost_op = committed + 1;
    let first = client.send_messages(namespace, &[Bytes::from_static(FIRST.as_bytes())]);
    let request = first.header().request;
    set_prepare_drops(&mut sim, true);
    sim.submit_request(client.client_id(), OLD_PRIMARY, first.into_generic());
    step_until(&mut sim, "the holder journaled the first copy", |sim| {
        journaled(sim, HOLDER, lost_op).is_some()
    });
    let first_header = journaled(&sim, HOLDER, lost_op).expect("journaled above");
    sim.replica_crash(OLD_PRIMARY);
    isolate(&mut sim, HOLDER, true);

    step_until(&mut sim, "replicas 1 to 3 elected a view", |sim| {
        let (status, view, ..) = group_state(sim, INTERIM_PRIMARY, namespace);
        status == Status::Normal && view > 0
    });
    // Filters run on delivery, even for prepares sent before the crash.
    set_prepare_drops(&mut sim, false);
    for replica in [INTERIM_PRIMARY, SKIPPED[0], SKIPPED[1]] {
        assert!(
            journaled(&sim, replica, lost_op).is_none(),
            "replica {replica} got the first copy, so the group can never project another"
        );
    }
    // The old primary comes back without its partition files, so the floor of
    // its timestamps is the committed op a peer transfers to it. A restarted
    // node rejoins once every other member answers it, the holder too. The
    // holder hears no primary of view 1, so it keeps the first copy.
    sim.replica_restart_losing_partitions(OLD_PRIMARY, &[namespace]);
    set_holder_link(&mut sim, true);
    step_until(
        &mut sim,
        "the old primary rejoined without the first copy",
        |sim| {
            let (status, view, applied, _) = group_state(sim, OLD_PRIMARY, namespace);
            status == Status::Normal
                && view > 0
                && applied == committed
                && journaled(sim, OLD_PRIMARY, lost_op).is_none()
        },
    );
    set_holder_link(&mut sim, false);
    assert!(journaled(&sim, HOLDER, lost_op).is_some());

    // Views 2 to 4 never start, so view 5 hands the old primary the group again.
    isolate(&mut sim, INTERIM_PRIMARY, true);
    set_skipped_view_drops(&mut sim, true);
    step_until(&mut sim, "the old primary leads again", |sim| {
        let (status, view, ..) = group_state(sim, OLD_PRIMARY, namespace);
        status == Status::Normal
            && view > 0
            && primary_of(sim, OLD_PRIMARY, namespace, view) == OLD_PRIMARY
    });
    set_skipped_view_drops(&mut sim, false);
    isolate(&mut sim, INTERIM_PRIMARY, false);
    // Reconnecting the interim primary reopened its link to the holder.
    isolate(&mut sim, HOLDER, true);

    sim.discover_partition_contexts(&client);
    let second = client
        .send_messages(namespace, &[Bytes::from_static(SECOND.as_bytes())])
        .transmute_header(|sent, resent: &mut RoutedRequestHeader| {
            *resent = sent;
            resent.request = request;
        });
    submit(&mut sim, &client, second, "the second copy");
    let second_header = journaled(&sim, OLD_PRIMARY, lost_op)
        .expect("the old primary journals the second copy at the lost op");
    assert_eq!(
        outside_the_body(second_header),
        outside_the_body(first_header),
        "the copies differ outside their batches, so this run cannot make them collide"
    );

    isolate(&mut sim, HOLDER, false);
    send(&mut sim, &client, "after");
    step_until(&mut sim, "every replica committed past the copies", |sim| {
        (0..REPLICAS).all(|replica| group_state(sim, replica, namespace).2 > lost_op)
    });
    let reference = polled(&mut sim, OLD_PRIMARY, namespace);
    assert!(
        reference.iter().any(|(_, payload)| payload == SECOND),
        "the group did not commit the second copy: {reference:?}"
    );
    for replica in 0..REPLICAS {
        assert_eq!(
            polled(&mut sim, replica, namespace),
            reference,
            "replica {replica} serves a committed log that differs from the primary's"
        );
    }
    assert!(assert_partition_prefixes_agree(&sim, &[namespace], SEED) > 0);
    assert!(assert_applied_data_agrees(&sim, &[namespace], SEED).records > 0);
}

fn send(sim: &mut Simulator, client: &SimClient, payload: &'static str) {
    sim.discover_partition_contexts(client);
    let request = client.send_messages(namespace(), &[Bytes::from_static(payload.as_bytes())]);
    submit(sim, client, request, payload);
}

/// Submit `request` to the old primary until it answers, and expect success.
fn submit(
    sim: &mut Simulator,
    client: &SimClient,
    request: Message<RoutedRequestHeader>,
    what: &str,
) {
    let reply = sim.await_setup_reply(
        client,
        OLD_PRIMARY,
        &request.into_generic(),
        Operation::SendMessages,
        what,
    );
    assert_eq!(reply.header().status, 0, "{what} was refused");
}

fn step_until(sim: &mut Simulator, what: &str, done: impl Fn(&Simulator) -> bool) {
    assert!(
        step_until_true(sim, STEPS, done),
        "never reached: {what}: {:?}",
        groups(sim)
    );
}

/// The partition group of one replica, for a failure message.
#[derive(Debug)]
#[expect(dead_code, reason = "read only through Debug in a failure message")]
struct GroupState {
    status: Status,
    view: u32,
    head: u64,
    commit_min: u64,
    journaled: Vec<u64>,
}

/// [`GroupState`] of every replica.
fn groups(sim: &Simulator) -> Vec<Option<GroupState>> {
    (0..REPLICAS)
        .map(|replica| {
            let shard = sim.replicas[usize::from(replica)].partition_shard(namespace());
            let partition = shard.plane.partitions().peek_by_ns(&namespace())?;
            let consensus = partition.consensus();
            let journaled = sim
                .partition_journaled_headers(usize::from(replica), namespace(), 1..=u64::MAX)?
                .into_keys()
                .collect();
            Some(GroupState {
                status: consensus.status(),
                view: consensus.view(),
                head: consensus.sequencer().current_sequence(),
                commit_min: consensus.commit_min(),
                journaled,
            })
        })
        .collect()
}

fn journaled(sim: &Simulator, replica: u8, op: u64) -> Option<PrepareHeader> {
    sim.partition_journaled_header(usize::from(replica), namespace(), op)
}

/// Every prepare reaches the holder alone, and no peer fetches one through
/// repair.
fn set_prepare_drops(sim: &mut Simulator, dropped: bool) {
    for peer in [INTERIM_PRIMARY, SKIPPED[0], SKIPPED[1]] {
        set_link_drops(sim, OLD_PRIMARY, peer, dropped.then_some(is_group_prepare));
        set_link_drops(
            sim,
            peer,
            OLD_PRIMARY,
            dropped.then_some(is_group_repair_request),
        );
    }
}

fn set_holder_link(sim: &mut Simulator, open: bool) {
    for (from, to) in [(OLD_PRIMARY, HOLDER), (HOLDER, OLD_PRIMARY)] {
        sim.network
            .set_link_filter(ProcessId::Replica(from), ProcessId::Replica(to), open);
    }
}

/// No replica that would lead view 2 or 3 gets a `DoViewChange`.
fn set_skipped_view_drops(sim: &mut Simulator, dropped: bool) {
    for to in SKIPPED {
        for from in (0..REPLICAS).filter(|from| *from != to) {
            set_link_drops(sim, from, to, dropped.then_some(is_do_view_change));
        }
    }
}

/// The header fields the identity covers besides the body.
fn outside_the_body(header: PrepareHeader) -> PrepareHeader {
    PrepareHeader {
        checksum: 0,
        checksum_body: 0,
        view: 0,
        configuration_epoch: 0,
        ..header
    }
}
