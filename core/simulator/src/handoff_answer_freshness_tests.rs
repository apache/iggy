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

//! A primary hands its partition off only while a view change quorum of the
//! other voters can vote in the view change, as their heartbeat answers show.
//! Four voters with one down need every other voter for it. A voter that
//! restarts reconnects while its copy of the partition still recovers, and it
//! votes only once it recovered. An answer of its earlier life, noted before
//! the restart or still in flight, must not count it: the view change would
//! then wait for a voter that cannot vote, and that voter recovers only
//! through the primary that the view change ended.

use std::cell::RefCell;
use std::time::Duration;

use consensus::{PartitionsHandle, Status};
use iggy_binary_protocol::{
    Command, CommitEntry, CommitHeader, CommitReplyEntry, CommitReplyHeader, ConsensusHeader,
    HEADER_SIZE, PrimaryRebalanceHeader, PrimaryRebalanceKind,
};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::commit_batch;
use shard::overload::OverloadThresholds;

use crate::Simulator;
use crate::packet::{Packet, ProcessId};
use crate::partition_repair_driver_tests::sized_cluster;

const SEED: u64 = 0x4841_4E44;
const VOTERS: u8 = 4;
/// Leads the partition, and the metadata plane, in view 0.
const SOURCE: u8 = 0;
/// Leads the partition in view 1, so a handoff picks it first.
const TARGET: u8 = 1;
const RESTARTED: u8 = 2;
const DOWN: u8 = 3;
const SETTLE_TICKS: u64 = 1_000;
/// Bounds every wait for a step of a scenario.
const WAIT_TICKS: u64 = 3_000;
const MEASURE_TICKS: u64 = 2_000;
/// Ticks that the answers of the target spend on the wire, so that the pass
/// still waits for them when the restarted voter's answer has landed. Shorter
/// than the time a restarted voter takes to register its new life.
const TARGET_ANSWER_DELAY: u64 = 30;
/// Ticks that the restarted voter's last answer spends on the wire: past its
/// time down, so it lands once the voter is back.
const IN_FLIGHT_ANSWER_DELAY: u64 = 30;
const DOWN_TICKS: u64 = 5;
/// Ticks within which a grant that every other voter can take moves the
/// primary.
const GRANT_TICKS: u64 = 300;

thread_local! {
    /// `(from, group, heartbeat)` of each `Commit` and `CommitReply` entry that a
    /// recorded link delivered. A link hook is a bare `fn` and cannot capture.
    static DELIVERED: RefCell<Vec<(u8, u64, u64)>> = const { RefCell::new(Vec::new()) };
}

#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only a Commit and a CommitReply carry a heartbeat, and every other of the 37 \
              commands of `Command` is let through"
)]
fn record_heartbeats(packet: &Packet) -> bool {
    let ProcessId::Replica(from) = packet.from else {
        return false;
    };
    let message = &packet.message;
    let entries: Vec<(u64, u64)> = match message.header().command {
        Command::Commit => message
            .try_as_typed::<CommitHeader>()
            .ok()
            .and_then(|batch| {
                commit_batch::verified_entries::<_, CommitEntry>(
                    batch,
                    batch.header().checksum_body,
                )
            })
            .map_or_default(|entries| {
                entries
                    .iter()
                    .map(|entry| (entry.group, entry.timestamp_monotonic))
                    .collect()
            }),
        Command::CommitReply => message
            .try_as_typed::<CommitReplyHeader>()
            .ok()
            .and_then(|batch| {
                commit_batch::verified_entries::<_, CommitReplyEntry>(
                    batch,
                    batch.header().checksum_body,
                )
            })
            .map_or_default(|entries| {
                entries
                    .iter()
                    .map(|entry| (entry.group, entry.timestamp_monotonic))
                    .collect()
            }),
        _ => Vec::new(),
    };
    DELIVERED.with_borrow_mut(|delivered| {
        delivered.extend(
            entries
                .into_iter()
                .map(|(group, heartbeat)| (from, group, heartbeat)),
        );
    });
    false
}

fn record_link(sim: &mut Simulator, from: u8, to: u8) {
    DELIVERED.with_borrow_mut(Vec::clear);
    *sim.network
        .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
        Some(record_heartbeats as fn(&Packet) -> bool);
}

/// The latest heartbeat of the partition of `namespace` that a recorded link
/// from `from` delivered, as a `Commit` or as the `CommitReply` that answers one.
fn last_heartbeat(from: u8, namespace: IggyNamespace) -> Option<u64> {
    DELIVERED.with_borrow(|delivered| {
        delivered
            .iter()
            .filter(|(sender, group, _)| *sender == from && *group == namespace.inner())
            .map(|(_, _, heartbeat)| *heartbeat)
            .max()
    })
}

fn namespace() -> IggyNamespace {
    IggyNamespace::new(1, 1, 0)
}

/// Four voters whose partition `SOURCE` leads, with `DOWN` crashed.
fn four_voters_one_down() -> Simulator {
    let (mut sim, _client) = sized_cluster(SEED, VOTERS, 1);
    sim.init_partition(namespace());
    steps(&mut sim, SETTLE_TICKS);
    assert_eq!(sim.primary_index(namespace()), Some(SOURCE));
    sim.replica_crash(DOWN);
    steps(&mut sim, SETTLE_TICKS);
    assert!(
        led_normally(&sim),
        "the three voters left keep the partition"
    );
    sim
}

fn steps(sim: &mut Simulator, count: u64) {
    for _ in 0..count {
        sim.step();
    }
}

/// Step until `done`, at most `WAIT_TICKS` times.
fn step_until(sim: &mut Simulator, what: &str, done: impl Fn(&Simulator) -> bool) {
    for _ in 0..WAIT_TICKS {
        if done(sim) {
            return;
        }
        sim.step();
    }
    panic!("{what} within {WAIT_TICKS} ticks");
}

fn status(sim: &Simulator, replica: u8) -> Option<Status> {
    sim.partition_consensus_state(usize::from(replica), namespace())
        .map(|state| state.status)
}

/// Whether `SOURCE` or `TARGET` leads the partition in normal status.
fn led_normally(sim: &Simulator) -> bool {
    [SOURCE, TARGET].into_iter().any(|replica| {
        sim.partition_consensus_state(usize::from(replica), namespace())
            .is_some_and(|state| state.is_primary && state.status == Status::Normal)
    })
}

/// Restart `RESTARTED` with no tick of another replica between its crash and
/// its return, so no peer sees its link down.
fn restart_at_once(sim: &mut Simulator) {
    sim.replica_crash(RESTARTED);
    sim.replica_restart(RESTARTED);
    assert_ne!(status(sim, RESTARTED), Some(Status::Normal));
}

/// Step `MEASURE_TICKS` times and assert that a healthy voter led the
/// partition in normal status on almost every step.
fn assert_kept_a_primary(sim: &mut Simulator) {
    let mut led = 0_u64;
    for _ in 0..MEASURE_TICKS {
        sim.step();
        led += u64::from(led_normally(sim));
    }
    assert!(
        led * 10 >= MEASURE_TICKS * 9,
        "the healthy voters led the partition on {led} of {MEASURE_TICKS} ticks; the \
         restarted voter is {:?}",
        status(sim, RESTARTED)
    );
}

/// Make `replica` judge its pump overloaded within a few windows, whatever
/// its ticks do, and stay so.
fn overload(sim: &Simulator, replica: u8) {
    let window = Duration::from_millis(100);
    for shard in &sim.replicas[usize::from(replica)].shards {
        shard.set_overload_thresholds(OverloadThresholds {
            window,
            ticks_run_percent_min: 101,
            tick_lateness_p99_max: Duration::ZERO,
            entry_interval: window,
            recovery_interval: Duration::from_secs(3_600),
            recovery_tick_lateness_p99_max: Duration::ZERO,
        });
    }
}

fn handing_off(sim: &Simulator, replica: u8) -> bool {
    sim.replicas[usize::from(replica)]
        .shards
        .iter()
        .any(|shard| shard.primary_handoff_pending())
}

/// Hand the metadata primary's grant to move the partition to `target` to the
/// source, as the coordinator does once the target and a quorum confirmed.
fn grant(sim: &Simulator, target: u8) {
    let metadata = sim
        .metadata_consensus(usize::from(SOURCE))
        .expect("the source runs the metadata plane");
    assert!(metadata.is_primary(), "the source coordinates the moves");
    let partition = sim.replicas[usize::from(SOURCE)]
        .partition_shard(namespace())
        .plane
        .partitions()
        .peek_by_ns(&namespace())
        .expect("the source holds the partition");
    let consensus = partition.consensus();
    let mut header = PrimaryRebalanceHeader {
        checksum: 0,
        checksum_body: 0,
        cluster: metadata.cluster(),
        size: u32::try_from(HEADER_SIZE).expect("a header fits u32"),
        view: metadata.view(),
        release: 0,
        command: Command::PrimaryRebalance,
        replica: SOURCE,
        reserved_frame: [0; 58],
        configuration_epoch: consensus.configuration_epoch(),
        nonce: 1,
        namespace: namespace().inner(),
        created_revision: partition.created_revision(),
        commit: consensus.commit_max(),
        quorum_age_ns: PrimaryRebalanceHeader::NO_QUORUM_EVIDENCE,
        partition_view: consensus.view(),
        kind: PrimaryRebalanceKind::PrimaryTransfer,
        ready: 0,
        target,
        tiered_storage_ready: 0,
        reserved: [0; 72],
    };
    header.seal();
    let message = Message::<PrimaryRebalanceHeader>::new(HEADER_SIZE)
        .transmute_header(|_, output: &mut PrimaryRebalanceHeader| *output = header);
    sim.replicas[usize::from(SOURCE)].shards[0]
        .dispatch_from_replica(SOURCE, message.into_generic());
}

/// A coordinator grant applies after its drain. Its source counts the voters
/// of the view change by what they answered since: a restarted voter that
/// still recovers is linked and stays in sync on an idle partition, but it
/// answers nothing.
#[test]
fn given_a_grant_when_a_restarted_voter_still_recovers_should_keep_the_primary() {
    let mut sim = four_voters_one_down();
    restart_at_once(&mut sim);

    grant(&sim, TARGET);

    assert_kept_a_primary(&mut sim);
}

#[test]
fn given_a_grant_when_every_other_voter_answers_should_move_the_primary() {
    let mut sim = four_voters_one_down();

    grant(&sim, TARGET);

    for _ in 0..GRANT_TICKS {
        sim.step();
        if sim
            .partition_consensus_state(usize::from(TARGET), namespace())
            .is_some_and(|state| state.is_primary && state.status == Status::Normal)
        {
            return;
        }
    }
    panic!(
        "the grant did not move the primary within {GRANT_TICKS} ticks: {:?}",
        sim.partition_consensus_state(usize::from(TARGET), namespace())
    );
}

/// A voter that answered the pass, then restarted between two of its ticks,
/// was never seen with its link down. Its answer speaks for a life that is
/// gone.
#[test]
fn given_a_shedding_pass_when_a_voter_restarts_between_its_ticks_should_keep_the_primary() {
    let mut sim = four_voters_one_down();
    *sim.network
        .link_extra_delay(ProcessId::Replica(TARGET), ProcessId::Replica(SOURCE)) =
        TARGET_ANSWER_DELAY;
    record_link(&mut sim, RESTARTED, SOURCE);
    overload(&sim, SOURCE);
    step_until(&mut sim, "the overloaded source began a pass", |sim| {
        handing_off(sim, SOURCE)
    });
    // The second answer after the pass began answers a heartbeat of the pass.
    let before = last_heartbeat(RESTARTED, namespace()).unwrap_or(0);
    step_until(&mut sim, "the voter answered the pass", |_| {
        last_heartbeat(RESTARTED, namespace()) >= Some(before + 2)
    });

    restart_at_once(&mut sim);

    assert_kept_a_primary(&mut sim);
}

/// The source saw the link of a voter go down before that voter's answer to a
/// heartbeat of the pass arrived. The answer lands once the voter is back.
#[test]
fn given_a_shedding_pass_when_a_voter_restarts_with_its_answer_in_flight_should_keep_the_primary() {
    let mut sim = four_voters_one_down();
    for replica in [TARGET, RESTARTED] {
        *sim.network
            .link_extra_delay(ProcessId::Replica(replica), ProcessId::Replica(SOURCE)) =
            IN_FLIGHT_ANSWER_DELAY;
    }
    record_link(&mut sim, SOURCE, RESTARTED);
    overload(&sim, SOURCE);
    step_until(&mut sim, "the overloaded source began a pass", |sim| {
        handing_off(sim, SOURCE)
    });
    // The second heartbeat after the pass began is one of the pass. The voter
    // queues its answer in the step that delivers it, and sends it in the
    // next one.
    let before = last_heartbeat(SOURCE, namespace()).unwrap_or(0);
    step_until(
        &mut sim,
        "a heartbeat of the pass reached the voter",
        |_| last_heartbeat(SOURCE, namespace()) >= Some(before + 2),
    );
    sim.step();

    sim.replica_crash(RESTARTED);
    steps(&mut sim, DOWN_TICKS);
    sim.replica_restart(RESTARTED);
    assert_ne!(status(&sim, RESTARTED), Some(Status::Normal));

    assert_kept_a_primary(&mut sim);
}
