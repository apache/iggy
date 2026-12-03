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

//! The Commit heartbeat schedule on the real shards over the simulated
//! network. The bus sends one entry per frame, so a fault hits one group.

use super::metadata_read_frontier_tests::partition_freshness_cluster;
use super::tests::submit_and_wait_for_reply;
use super::*;
use bytes::Bytes;
use consensus::HeartbeatSchedule;
use iggy_binary_protocol::HeartbeatState;
use packet::Packet;
use std::cell::Cell;

const REPLICAS: u8 = 3;
const SEED: u64 = 0x4842_0001;

thread_local! {
    /// Each Commit entry that a replica sent over a watched link.
    static SENT_COMMITS: RefCell<Vec<CommitEntry>> = const { RefCell::new(Vec::new()) };
    /// Batch frames seen by [`drop_every_third_batch`].
    static BATCH_FRAMES: Cell<u64> = const { Cell::new(0) };
}

fn record_commit(packet: &Packet) -> bool {
    if packet.message.header().command == Command::Commit
        && let Some(entry) = single_commit_entry(&packet.message)
    {
        SENT_COMMITS.with_borrow_mut(|sent| sent.push(entry));
    }
    false
}

/// Drop one of every three Commit and reply frames, so the losses fall on
/// every phase of the quorum window.
fn drop_every_third_batch(packet: &Packet) -> bool {
    if !matches!(
        packet.message.header().command,
        Command::Commit | Command::CommitReply
    ) {
        return false;
    }
    BATCH_FRAMES.with(|frames| {
        frames.set(frames.get() + 1);
        frames.get().is_multiple_of(3)
    })
}

fn watch_links(sim: &mut Simulator, watch: fn(&Packet) -> bool) {
    for from in 0..REPLICAS {
        for to in (0..REPLICAS).filter(|to| *to != from) {
            *sim.network
                .link_drop_packet_fn(ProcessId::Replica(from), ProcessId::Replica(to)) =
                Some(watch);
        }
    }
}

fn take_commits(group: u64) -> Vec<CommitEntry> {
    SENT_COMMITS
        .with_borrow_mut(std::mem::take)
        .into_iter()
        .filter(|entry| entry.group == group)
        .collect()
}

/// Step until a Commit of `group` with `state` goes out, at most `steps`
/// times. Returns the steps taken.
fn step_until_commit(
    sim: &mut Simulator,
    group: u64,
    state: HeartbeatState,
    steps: u64,
) -> Option<u64> {
    (1..=steps).find(|_| {
        sim.step();
        take_commits(group)
            .iter()
            .any(|entry| entry.heartbeat_state() == Ok(state))
    })
}

fn partition_primary(sim: &Simulator, namespace: IggyNamespace) -> u8 {
    (0..REPLICAS)
        .find(|replica| {
            sim.partition_consensus_state(usize::from(*replica), namespace)
                .is_some_and(|state| state.is_primary)
        })
        .expect("the partition has a primary")
}

#[test]
fn given_a_metadata_group_without_writes_when_past_the_busy_timeout_should_stay_busy() {
    let schedule = HeartbeatSchedule::default();
    let (mut sim, _client, _namespace) = partition_freshness_cluster(REPLICAS, SEED);
    watch_links(&mut sim, record_commit);
    take_commits(METADATA_GROUP);

    for _ in 0..2 * schedule.busy_timeout_ticks {
        sim.step();
    }

    let commits = take_commits(METADATA_GROUP);
    let heartbeats_per_backup = 2 * schedule.busy_timeout_ticks / schedule.busy_interval_ticks;
    assert!(
        commits.len() as u64 >= heartbeats_per_backup,
        "{} metadata Commits in two busy timeouts",
        commits.len()
    );
    assert!(
        commits
            .iter()
            .all(|entry| entry.heartbeat_state() != Ok(HeartbeatState::Idle)),
        "the metadata group never turns idle"
    );
}

#[test]
fn given_an_idle_partition_when_written_and_its_primary_stops_should_wake_and_then_elect_within_the_idle_wait()
 {
    const NETWORK_SKEW_TICKS: u64 = 16;
    let schedule = HeartbeatSchedule::default();
    let wait = schedule.backup_wait_ticks(HeartbeatState::Idle);
    let (mut sim, client, namespace) = partition_freshness_cluster(REPLICAS, SEED);
    let group = namespace.inner();
    watch_links(&mut sim, record_commit);
    let to_idle = schedule.busy_timeout_ticks + 2 * schedule.busy_interval_ticks;
    assert!(
        step_until_commit(&mut sim, group, HeartbeatState::Idle, to_idle).is_some(),
        "a partition without writes turns idle"
    );

    let primary = partition_primary(&sim, namespace);
    let reply = submit_and_wait_for_reply(
        &mut sim,
        1,
        primary,
        client.send_messages(namespace, &[Bytes::from_static(b"wake")]),
    );
    assert_eq!(reply.header().status, 0);
    assert!(
        step_until_commit(
            &mut sim,
            group,
            HeartbeatState::Busy,
            2 * schedule.busy_interval_ticks
        )
        .is_some(),
        "a write makes the idle partition busy again"
    );
    assert!(
        step_until_commit(&mut sim, group, HeartbeatState::Idle, to_idle).is_some(),
        "the partition turns idle again"
    );

    sim.replica_crash(primary);
    let backups: Vec<usize> = (0..REPLICAS)
        .filter(|replica| *replica != primary)
        .map(usize::from)
        .collect();
    let elected = (1..=wait + schedule.busy_interval_ticks).find(|_| {
        sim.step();
        backups.iter().any(|backup| {
            sim.partition_consensus_state(*backup, namespace)
                .is_some_and(|state| state.view > 0 || state.status != Status::Normal)
        })
    });
    // The last Idle Commit reaches each backup after its own network delay,
    // and the view change needs both votes. The skew is a few ticks of that
    // delay, far below the gap between the busy and the idle wait.
    assert!(
        elected.is_some_and(|ticks| {
            ticks > schedule.busy_timeout_ticks && ticks <= wait + NETWORK_SKEW_TICKS
        }),
        "a backup of an idle group starts a view change within max(T_I, T_B) = {wait} ticks, \
         took {elected:?}"
    );
}

#[test]
fn given_lost_and_late_batches_on_every_window_phase_when_groups_run_should_keep_their_quorum() {
    let schedule = HeartbeatSchedule::default();
    let (mut sim, _client, namespace) = partition_freshness_cluster(REPLICAS, SEED);
    let primary = partition_primary(&sim, namespace);
    let metadata_view = sim.metadata_consensus(0).unwrap().view();
    let partition_view = sim
        .partition_consensus_state(usize::from(primary), namespace)
        .unwrap()
        .view;
    watch_links(&mut sim, drop_every_third_batch);
    // A late reply that still lands inside its window counts.
    for backup in (0..REPLICAS).filter(|replica| *replica != primary) {
        *sim.network
            .link_extra_delay(ProcessId::Replica(backup), ProcessId::Replica(primary)) =
            schedule.grid_ticks;
    }

    for _ in 0..3 * schedule
        .quorum_window_ticks(true)
        .max(schedule.idle_timeout_ticks)
    {
        sim.step();
    }

    let partition = sim
        .partition_consensus_state(usize::from(primary), namespace)
        .unwrap();
    assert!(partition.is_primary && partition.status == Status::Normal);
    assert_eq!(
        partition.view, partition_view,
        "the partition kept its view"
    );
    assert_eq!(
        sim.metadata_consensus(0).unwrap().view(),
        metadata_view,
        "the metadata group kept its view"
    );
}
