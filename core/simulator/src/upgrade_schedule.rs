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

use crate::client::SimClient;
use crate::packet::{Packet, PacketSimulatorOptions, ProcessId};
use crate::seeds::SimSeeds;
use crate::stale_prepare_commit_tests::{isolate, polled};
use crate::storage::StorageOperation;
use crate::workload::TransientRejection;
use crate::{BuildParams, ClusterMode, FileBackedConfig, Simulator, setup_reply_is_transient};
use bytes::Bytes;
use consensus::{
    Consensus, GroupRole, MEMBER_LAG_MAX, MetadataHandle, PartitionsHandle, Sequencer, Status,
    VsrConsensus,
};
use iggy_binary_protocol::batch::BatchProducer;
use iggy_binary_protocol::primitives::cluster::WireClusterBlocker;
use iggy_binary_protocol::requests::cluster::{ManageClusterRequest, WireClusterAction};
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::responses::cluster::WireNodeStop;
use iggy_binary_protocol::responses::messages::{PollMessagesResponse, SendMessagesResponse};
use iggy_binary_protocol::{
    Command, ConsumerGroupOwner, KIND_CONSUMER, KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP,
    Operation, PartitionContext, ReplyHeader, RoutedRequestHeader, WireDecode, WireEncode,
    WireError, WireIdentifier, WireName, WirePollingStrategy, result_code,
};
use iggy_common::{ConsumerKind, Durability, IggyError, TopicCreateOptions};
use journal::Journal;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::placement_plan::placement_status;
use metadata::stm::placement_operation::PlacementKind;
use metadata::stm::stream::Streams;
use rand::RngExt;
use rand_xoshiro::Xoshiro256PlusPlus;
use rand_xoshiro::rand_core::SeedableRng;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::{PROBE_TIMEOUT, PeerReachability};
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use upgrade::catalog::candidate_identity;
use upgrade::release::{LinkRefusal, LinkVerdict, ReleaseIdentity};

mod activation_faults;
mod client_liveness;
mod controller;
mod evidence;
mod journal_store;
mod network_faults;
mod restart;
mod stop_evidence;
mod transfer;
mod trim;

const NODES: u8 = 3;
const CLIENT: u128 = 0x0900_0001;
const STREAM: &str = "rolling";
const TOPIC: &str = "rolled";
const REPLICATED_STREAM: &str = "unsynced";
const REPLICATED_TOPIC: &str = "replicated";
const PARTITIONS: u32 = 3;
const COPIES: u32 = 3;
/// Above the 64-slot forced-checkpoint margin, so a few dozen metadata ops
/// cross a checkpoint and the WAL keeps a tail behind it.
const METADATA_JOURNAL_SLOTS: usize = 80;
const ROLLING_SEEDS: [u64; 6] = [
    0x5EED_0901,
    0x5EED_0902,
    0x5EED_0903,
    0x5EED_0904,
    0x5EED_0905,
    0x5EED_0906,
];
const ORDERS: [[u8; 3]; 6] = [
    [0, 1, 2],
    [0, 2, 1],
    [1, 0, 2],
    [1, 2, 0],
    [2, 0, 1],
    [2, 1, 0],
];
const SHELL_SEEDS: [u64; 6] = [
    0x5EED_0941,
    0x5EED_0942,
    0x5EED_0943,
    0x5EED_0944,
    0x5EED_0945,
    0x5EED_0946,
];
const COORDINATED_SEED: u64 = 0x5EED_0910;
const COORDINATED_SWEEP: [u64; 3] = [0x5EED_0920, 0x5EED_0921, 0x5EED_0922];
const NEGATIVE_SEED: u64 = 0x5EED_0930;
const REPLY_STEPS: usize = 300;
const SUBMIT_ATTEMPTS: usize = 40;
const RETRY_STEPS: usize = 50;
const SETUP_STEPS: usize = 5_000;
const HANDOFF_STEPS: usize = 40_000;
const SETTLE_STEPS: usize = 40_000;
/// How long a negative control waits for a guard that must never pass.
const REFUSAL_STEPS: usize = 6_000;
const SENDS_PER_STOP: usize = 6;
const STREAMS_PER_STOP: usize = 8;
const SHELL_SHARDS: u16 = 2;
const CHECKPOINT_STREAMS_MAX: usize = 60;
const TAIL_STREAMS: usize = 5;
const UNSYNCED_SENDS: usize = 2;
/// Steps after the restart of every voter within which the second failure
/// lands, so it hits a node that is still recovering.
const RECOVERY_PROBE_STEPS: u64 = 200;
const SECOND_DOWN_STEPS: u64 = 300;
const PRODUCER_BASE: u64 = 0x0900_0000;
/// A consumer group store needs an installed owner, so only the shell run,
/// which joins a group, stores them.
const RAW_OFFSET_KINDS: [u8; 2] = [KIND_CONSUMER, KIND_EXTERNAL_GROUP];
const SHELL_OFFSET_KINDS: [u8; 3] = [KIND_CONSUMER, KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP];
const CONSUMER_ID: u32 = 7;
const UNSYNCED_TAIL_PREFIX: &str = "unsynced-tail-";
const GROUP: &str = "rolling-readers";
const AUTO_COMMIT_COUNT: u32 = 4;
const AUTO_COMMIT_TIMEOUT_US: u64 = 2_000_000;

#[test]
fn given_checkpointing_voters_when_rolled_in_order_0_1_2_should_keep_every_acknowledged_effect() {
    rolled_in_order(0);
}

#[test]
fn given_checkpointing_voters_when_rolled_in_order_0_2_1_should_keep_every_acknowledged_effect() {
    rolled_in_order(1);
}

#[test]
fn given_checkpointing_voters_when_rolled_in_order_1_0_2_should_keep_every_acknowledged_effect() {
    rolled_in_order(2);
}

#[test]
fn given_checkpointing_voters_when_rolled_in_order_1_2_0_should_keep_every_acknowledged_effect() {
    rolled_in_order(3);
}

#[test]
fn given_checkpointing_voters_when_rolled_in_order_2_0_1_should_keep_every_acknowledged_effect() {
    rolled_in_order(4);
}

#[test]
fn given_checkpointing_voters_when_rolled_in_order_2_1_0_should_keep_every_acknowledged_effect() {
    rolled_in_order(5);
}

#[test]
fn given_multi_shard_shell_voters_when_rolled_in_order_0_1_2_should_keep_every_acknowledged_effect()
{
    shell_rolled_in_order(0);
}

#[test]
fn given_multi_shard_shell_voters_when_rolled_in_order_0_2_1_should_keep_every_acknowledged_effect()
{
    shell_rolled_in_order(1);
}

#[test]
fn given_multi_shard_shell_voters_when_rolled_in_order_1_0_2_should_keep_every_acknowledged_effect()
{
    shell_rolled_in_order(2);
}

#[test]
fn given_multi_shard_shell_voters_when_rolled_in_order_1_2_0_should_keep_every_acknowledged_effect()
{
    shell_rolled_in_order(3);
}

#[test]
fn given_multi_shard_shell_voters_when_rolled_in_order_2_0_1_should_keep_every_acknowledged_effect()
{
    shell_rolled_in_order(4);
}

#[test]
fn given_multi_shard_shell_voters_when_rolled_in_order_2_1_0_should_keep_every_acknowledged_effect()
{
    shell_rolled_in_order(5);
}

#[test]
fn given_one_seed_when_rolled_twice_should_replay_the_same_schedule() {
    let first = Cluster::rolled(ROLLING_SEEDS[3], ORDERS[3], Topology::Checkpointing);
    let second = Cluster::rolled(ROLLING_SEEDS[3], ORDERS[3], Topology::Checkpointing);
    assert_eq!(first.trace, second.trace, "the event trace diverged");
    assert_eq!(first.counts, second.counts, "the fault counts diverged");
    assert_eq!(
        first.ledger.sends, second.ledger.sends,
        "the acknowledged sends diverged"
    );
    assert_eq!(
        first.ledger.stores, second.ledger.stores,
        "the acknowledged stores diverged"
    );
    assert_eq!(
        first.sim.schedule_hash(),
        second.sim.schedule_hash(),
        "the executor schedule diverged"
    );
}

#[test]
fn given_voters_past_a_checkpoint_when_every_process_is_killed_should_keep_every_acknowledged_effect()
 {
    let cluster = Cluster::coordinated(COORDINATED_SEED, Fault::ProcessTermination);
    assert_coordinated(&cluster, Fault::ProcessTermination);
}

#[test]
fn given_voters_past_a_checkpoint_when_every_machine_loses_power_should_keep_every_synced_effect() {
    let cluster = Cluster::coordinated(COORDINATED_SEED, Fault::PowerLoss);
    assert_coordinated(&cluster, Fault::PowerLoss);
}

#[test]
fn given_voters_past_a_checkpoint_when_unsynced_messages_are_lost_should_lose_only_replicated_sends()
 {
    let cluster = Cluster::coordinated(COORDINATED_SEED, Fault::UnsyncedLoss);
    assert_coordinated(&cluster, Fault::UnsyncedLoss);
}

#[test]
fn given_seeded_second_failures_when_processes_restart_should_keep_every_durable_effect() {
    check_second_failures(Fault::ProcessTermination);
}

#[test]
fn given_seeded_second_failures_when_power_is_lost_should_keep_every_durable_effect() {
    check_second_failures(Fault::PowerLoss);
}

#[test]
fn given_seeded_second_failures_when_unsynced_messages_are_lost_should_keep_every_durable_effect() {
    check_second_failures(Fault::UnsyncedLoss);
}

fn check_second_failures(fault: Fault) {
    let mut second_failures = 0;
    let mut second_cuts = 0;
    for seed in COORDINATED_SWEEP {
        let cluster = Cluster::coordinated(seed, fault);
        assert_eq!(
            cluster.counts.coordinated_stops,
            3,
            "{}",
            cluster.describe()
        );
        second_failures += cluster.counts.second_failures_during_recovery;
        second_cuts += cluster.counts.recovery_entries_cut;
    }
    if fault != Fault::ProcessTermination {
        assert!(
            second_cuts > 0,
            "no second power loss cut an in-flight metadata append"
        );
    }
    assert!(
        second_failures > 0,
        "no seed injected a second failure into a recovering node"
    );
}

#[test]
fn given_a_stop_before_the_previous_node_returned_when_unguarded_should_report_concurrent_stops() {
    let order = [1, 2];
    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Refusal);
    let violation = cluster
        .roll(&order, Guards::NONE)
        .expect_err("a second stop with the first node down must be caught");
    assert_eq!(
        violation,
        Violation::ConcurrentPlannedStops { down: vec![1, 2] },
        "{}",
        cluster.describe()
    );

    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Refusal);
    let violation = cluster
        .roll(
            &order,
            Guards {
                await_caught_up: true,
                ..Guards::NONE
            },
        )
        .expect_err("the caught-up check must refuse the second stop");
    assert!(
        matches!(violation, Violation::NotCaughtUp { .. }),
        "{violation:?}"
    );
    assert_eq!(cluster.counts.planned_stops, 1, "{}", cluster.describe());

    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Refusal);
    let violation = cluster
        .roll(
            &order,
            Guards {
                assess_stop: true,
                ..Guards::NONE
            },
        )
        .expect_err("the stop assessment must refuse the second stop");
    assert!(
        matches!(
            violation,
            Violation::StopNeverSafe {
                node: 2,
                assessment: Some((_, WireClusterBlocker::UnavailableVoter)),
            }
        ),
        "{violation:?}"
    );
    assert_eq!(cluster.counts.planned_stops, 1, "{}", cluster.describe());
}

#[test]
fn given_a_lagging_voter_when_the_caught_up_check_is_skipped_should_stall_the_survivors() {
    const LAGGING: u8 = 2;
    const STOPPED: u8 = 1;
    let lagging = |guards: Guards| {
        let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Refusal);
        isolate(&mut cluster.sim, LAGGING, true);
        for namespace in cluster.namespaces.clone() {
            cluster
                .send(namespace)
                .unwrap_or_else(|violation| cluster.fail(&violation));
        }
        let violation = cluster
            .roll(&[STOPPED], guards)
            .expect_err("a stop beside a lagging voter must be caught");
        (cluster, violation)
    };

    let (cluster, violation) = lagging(Guards::NONE);
    assert_eq!(
        violation,
        Violation::SurvivorsDidNotCommit { stopped: STOPPED },
        "{}",
        cluster.describe()
    );

    let (cluster, violation) = lagging(Guards {
        await_caught_up: true,
        ..Guards::NONE
    });
    assert!(
        matches!(violation, Violation::NotCaughtUp { .. }),
        "{violation:?}"
    );
    assert_eq!(cluster.counts.planned_stops, 0, "{}", cluster.describe());

    let (cluster, violation) = lagging(Guards {
        assess_stop: true,
        ..Guards::NONE
    });
    assert!(
        matches!(
            violation,
            Violation::StopNeverSafe {
                node: STOPPED,
                assessment: Some((_, WireClusterBlocker::UnavailableVoter)),
            }
        ),
        "{violation:?}"
    );
    assert_eq!(cluster.counts.planned_stops, 0, "{}", cluster.describe());
}

#[test]
fn given_a_checkpoint_without_its_segments_when_counting_copies_should_reject_missing_payloads() {
    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Settle);
    let namespace = cluster.namespaces[0];
    cluster.await_caught_up(&[], SETTLE_STEPS).unwrap();
    let mut disk = cluster.reopen_disk(0, namespace, 0);
    let receipts = &cluster.ledger.sends[&namespace];
    assert!(disk.covers_receipts(receipts, 0));
    disk.checkpoint = receipts.last().unwrap().op;
    assert!(!disk.covers_receipts(receipts, 0));
}

#[test]
fn given_paused_backup_syncs_when_acknowledging_a_persisted_send_should_survive_immediate_power_loss()
 {
    let mut cluster = Cluster::checkpointing(COORDINATED_SEED, Patience::Settle);
    let namespace = cluster.namespaces[0];
    cluster.await_caught_up(&[], SETTLE_STEPS).unwrap();
    let primary = live_partition_primary(&cluster.sim, namespace).expect("partition primary");
    let backups = [(primary + 1) % NODES, (primary + 2) % NODES];
    let disks = backups.map(|node| {
        cluster.sim.replicas[usize::from(node)]
            .partition_storage
            .clone()
    });
    for disk in &disks {
        disk.clear_trace();
        disk.pause_file_syncs();
    }
    let payload = "send-at-barrier";
    cluster.sim.discover_partition_contexts(&cluster.client);
    let request = cluster
        .client
        .send_messages(namespace, &[Bytes::from_static(payload.as_bytes())]);
    let request_id = request.header().request;
    cluster
        .sim
        .submit_request(CLIENT, primary, request.into_generic());
    let matching = |reply: &Message<ReplyHeader>| {
        reply.header().client == CLIENT && reply.header().request == request_id
    };
    for _ in 0..REPLY_STEPS {
        assert!(
            !cluster.sim.step().iter().any(matching),
            "reply before a backup synchronized"
        );
    }
    for disk in &disks {
        let trace = disk.trace();
        assert!(
            trace.contains(&StorageOperation::Write),
            "no backup write: {trace:?}"
        );
        assert!(!trace.contains(&StorageOperation::FileSync));
    }
    disks[0].resume();
    let reply = (0..REPLY_STEPS)
        .find_map(|_| cluster.sim.step().into_iter().find(matching))
        .expect("one synchronized backup must suffice");
    for node in 0..NODES {
        Fault::PowerLoss.stop(&mut cluster.sim, node);
    }
    disks[1].resume();
    let offset = base_offset(&reply).expect("persisted send acknowledged");
    cluster
        .ledger
        .sends
        .get_mut(&namespace)
        .unwrap()
        .push(Receipt {
            op: reply.header().op,
            payload: payload.to_owned(),
            offset,
        });
    assert_eq!(cluster.persisted_copies(namespace), COPIES / 2 + 1);
    for node in 0..NODES {
        cluster.sim.replica_restart(node);
    }
    cluster
        .check_every_node()
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.assert_all_committed_disks();
}

#[test]
fn given_older_disks_when_counting_persisted_copies_should_exclude_each_stale_wal() {
    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Settle);
    let namespace = cluster.namespaces[0];
    let earlier: Vec<_> = cluster
        .sim
        .replicas
        .iter()
        .map(|replica| replica.partition_storage.fork())
        .collect();
    cluster.send(namespace).expect("one more persisted send");
    cluster.await_caught_up(&[], SETTLE_STEPS).unwrap();
    for node in 0..NODES {
        Fault::PowerLoss.stop(&mut cluster.sim, node);
    }
    assert_eq!(cluster.persisted_copies(namespace), COPIES);
    for (node, disk) in earlier.into_iter().enumerate() {
        cluster.sim.replicas[node].partition_storage = disk;
        assert_eq!(
            cluster.persisted_copies(namespace),
            COPIES - u32::try_from(node + 1).unwrap()
        );
    }
}

#[test]
fn given_one_missing_voter_when_checking_recovery_should_only_count_the_affected_voter() {
    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Settle);
    cluster.await_caught_up(&[], SETTLE_STEPS).unwrap();
    assert_eq!(cluster.await_rejoined(1).unwrap(), BTreeSet::new());
    cluster.sim.replica_crash(2);
    cluster.await_caught_up(&[2], SETTLE_STEPS).unwrap();
    assert!(cluster.recovered(1));
    assert!(!cluster.recovered(2));
}

#[test]
fn given_replicated_sends_held_to_the_persisted_policy_when_unsynced_messages_are_lost_should_report_a_lost_send()
 {
    let mut cluster = Cluster::coordinated_until_loss(COORDINATED_SEED, Fault::UnsyncedLoss);
    cluster.ledger.ignore_policies = true;
    let violation = cluster
        .check_every_node()
        .expect_err("the persisted policy must not hold for replicated sends");
    assert!(
        matches!(violation, Violation::LostSend { .. }),
        "{violation:?}"
    );
}

#[test]
fn given_an_unacknowledged_metadata_tail_when_power_is_lost_should_allow_zero_or_one_commit() {
    for tail in [MetadataTail::Cut, MetadataTail::WrittenBack] {
        let mut cluster =
            Cluster::coordinated_until_loss_with(COORDINATED_SEED, Fault::PowerLoss, tail);
        let name = cluster
            .ledger
            .maybe_streams
            .first()
            .expect("unacknowledged stream")
            .clone();
        cluster
            .check_every_node()
            .unwrap_or_else(|violation| cluster.fail(&violation));
        let expected = usize::from(cluster.ledger.streams.contains(&name));
        for replica in &cluster.sim.replicas {
            let copies = replica.shards[0]
                .plane
                .metadata()
                .mux_stm
                .streams()
                .read(|inner| {
                    inner
                        .items
                        .iter()
                        .filter(|(_, stream)| stream.name.as_ref() == name.as_str())
                        .count()
                });
            assert_eq!(
                copies, expected,
                "every replica agrees on the unacknowledged stream"
            );
        }
    }
}

#[test]
fn given_an_explicit_rewind_missing_from_the_ledger_when_checked_should_report_a_backwards_offset()
{
    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Settle);
    let namespace = cluster.namespaces[0];
    cluster
        .send(namespace)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .store_offset(namespace, KIND_CONSUMER, None)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .store_offset(namespace, KIND_CONSUMER, Some(0))
        .unwrap_or_else(|violation| cluster.fail(&violation));
    assert_eq!(cluster.check_every_node(), Ok(()), "{}", cluster.describe());

    cluster.ledger.forget_rewinds = true;
    cluster
        .send(namespace)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .store_offset(namespace, KIND_CONSUMER, None)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .store_offset(namespace, KIND_CONSUMER, Some(0))
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let violation = cluster
        .check_every_node()
        .expect_err("an unrecorded rewind must read as a backwards move");
    assert!(
        matches!(
            violation,
            Violation::OffsetMovedBackwards { observed: 0, .. }
        ),
        "{violation:?}"
    );
}

#[test]
fn given_a_resend_under_a_new_request_id_when_checked_should_report_a_duplicate_send() {
    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Settle);
    let namespace = cluster.namespaces[0];
    cluster
        .replay_receipts()
        .unwrap_or_else(|violation| cluster.fail(&violation));
    assert_eq!(cluster.check_every_node(), Ok(()), "{}", cluster.describe());

    let payload = cluster.ledger.sends[&namespace]
        .last()
        .expect("the setup acknowledged a send")
        .payload
        .clone();
    cluster.sim.discover_partition_contexts(&cluster.client);
    let request = cluster
        .client
        .send_messages(namespace, &[Bytes::from(payload)]);
    cluster
        .submit(Some(namespace), &request, "resend under a new id")
        .unwrap_or_else(|violation| cluster.fail(&violation));
    let violation = cluster
        .check_every_node()
        .expect_err("a resend under a new request id appends again");
    assert!(
        matches!(violation, Violation::DuplicateSend { .. }),
        "{violation:?}"
    );
}

#[test]
fn given_an_ineligible_target_when_planned_should_refuse_before_any_stop() {
    let running = candidate_identity().expect("candidate");
    let mut wire = running.clone();
    wire.key.wire.0 += 1;
    let mut client = running.clone();
    client.protocol.maximum -= 1;
    let mut storage = running.clone();
    storage.storage_marker.0.push_str("-other");
    let ineligible = [
        (wire, LinkRefusal::WireRevision),
        (client, LinkRefusal::ClientProtocol),
        (storage, LinkRefusal::StorageMarker),
    ];
    for (target, refusal) in ineligible {
        let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Settle);
        cluster.software.target = target;
        let violation = cluster
            .roll(&ORDERS[0], Guards::ALL)
            .expect_err("an ineligible target must be refused");
        assert_eq!(violation, Violation::Ineligible(refusal));
        assert_eq!(cluster.counts.planned_stops, 0);
        assert!(
            cluster.trace.iter().all(|event| !event.contains("window")),
            "a refused plan opened a window: {:?}",
            cluster.trace
        );
        assert!(
            cluster
                .software
                .running
                .values()
                .all(|software| *software == running)
        );
    }
}

fn rolled_in_order(index: usize) {
    let cluster = Cluster::rolled(ROLLING_SEEDS[index], ORDERS[index], Topology::Checkpointing);
    let counts = cluster.counts;
    let describe = cluster.describe();
    assert_rolled(&counts, &describe);
    assert!(
        counts.checkpoints_crossed > usize::from(NODES) && counts.restarts_behind_checkpoint == 3,
        "every restart recovers from a checkpoint and a WAL tail, and a stop crosses one: {describe}"
    );
    assert_eq!(
        counts.stores_during_stops,
        3 * (RAW_OFFSET_KINDS.len() + 1),
        "{describe}"
    );
}

fn shell_rolled_in_order(index: usize) {
    let cluster = Cluster::rolled(SHELL_SEEDS[index], ORDERS[index], Topology::Shell);
    let counts = cluster.counts;
    let describe = cluster.describe();
    assert_rolled(&counts, &describe);
    assert_eq!(
        counts.stores_during_stops,
        3 * (SHELL_OFFSET_KINDS.len() + 1),
        "{describe}"
    );
    assert_eq!(
        counts.auto_commits,
        3 * PARTITIONS as usize,
        "every partition commits one delayed read per stop: {describe}"
    );
    assert!(
        counts.owner_installations >= PARTITIONS as usize,
        "every partition installs the group owner: {describe}"
    );
}

/// The handoffs, replacements and workload every rolling run must show.
fn assert_rolled(counts: &Counts, describe: &str) {
    assert_eq!(counts.planned_stops, 3, "{describe}");
    assert_eq!(counts.restarts, 3, "{describe}");
    assert!(
        counts.metadata_primary_handoffs >= 1,
        "no stop handed the metadata primary off: {describe}"
    );
    assert!(
        counts.partition_primary_handoffs >= 1,
        "no stop handed a partition primary off: {describe}"
    );
    assert!(
        counts.donor_handoffs >= 1,
        "no stop took the donor of the previous rejoin: {describe}"
    );
    assert_eq!(counts.sends_during_stops, 3 * SENDS_PER_STOP, "{describe}");
    assert_eq!(counts.explicit_rewinds, 3, "{describe}");
    assert_eq!(
        counts.receipt_replays,
        3 * PARTITIONS as usize,
        "{describe}"
    );
    assert_eq!(
        counts.producer_replays,
        3 * PARTITIONS as usize,
        "{describe}"
    );
}

fn assert_coordinated(cluster: &Cluster, fault: Fault) {
    let counts = cluster.counts;
    let describe = cluster.describe();
    assert_eq!(counts.coordinated_stops, 3, "{describe}");
    assert!(
        counts.checkpoints_crossed >= 3 && counts.restarts_behind_checkpoint == 3,
        "every voter must restart behind a checkpoint with a WAL tail: {describe}"
    );
    assert_eq!(
        counts.second_failures_during_recovery, 1,
        "the second failure must hit a recovering node: {describe}"
    );
    match fault {
        Fault::ProcessTermination => assert_eq!(
            counts.metadata_entries_cut, 0,
            "a killed process keeps its unsynced metadata tail: {describe}"
        ),
        Fault::PowerLoss | Fault::UnsyncedLoss => assert!(
            counts.metadata_entries_cut >= 1,
            "the power loss must cut the primary's unsynced metadata tail: {describe}"
        ),
    }
    match fault {
        Fault::UnsyncedLoss => {
            assert_eq!(
                counts.unsynced_sends_lost, UNSYNCED_SENDS,
                "the power loss must take the unsynced replicated sends: {describe}"
            );
        }
        Fault::ProcessTermination | Fault::PowerLoss => assert_eq!(
            counts.unsynced_sends_lost, 0,
            "nothing acknowledged may be lost: {describe}"
        ),
    }
}

/// Harness controls for same-binary restarts, independent of the production supervisor.
#[derive(Debug, Clone, Copy)]
struct Guards {
    /// Restart the stopped node and wait for it before the next stop.
    await_return: bool,
    /// Wait until every voter is healthy and caught up before a stop.
    await_caught_up: bool,
    /// Open a maintenance window and wait until the metadata primary's stop
    /// assessment calls the stop safe.
    assess_stop: bool,
}

impl Guards {
    const ALL: Self = Self {
        await_return: true,
        await_caught_up: true,
        assess_stop: true,
    };
    const NONE: Self = Self {
        await_return: false,
        await_caught_up: false,
        assess_stop: false,
    };
}

/// How the voters run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Topology {
    /// One shard each, metadata checkpoints on, bounded metadata journal.
    Checkpointing,
    /// [`SHELL_SHARDS`] shards each behind the server's dispatch shell.
    Shell,
    ClusterShell,
}

/// How long a wait for a guard runs before it reports a violation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Patience {
    Settle,
    Refusal,
}

impl Patience {
    const fn steps(self, settle: usize) -> usize {
        match self {
            Self::Settle => settle,
            Self::Refusal => REFUSAL_STEPS,
        }
    }
}

/// A coordinated failure of every voter.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// The processes die and the machines keep what each WAL wrote.
    ProcessTermination,
    /// The machines lose power after every acknowledged write synced.
    PowerLoss,
    /// The machines lose power while replicated sends sit unsynced in the WAL.
    UnsyncedLoss,
}

impl Fault {
    fn stop(self, sim: &mut Simulator, node: u8) {
        match self {
            Self::ProcessTermination => sim.replica_kill(node),
            Self::PowerLoss | Self::UnsyncedLoss => sim.replica_crash(node),
        }
    }
}

/// A power loss may retain a write that completed before its sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum MetadataTail {
    Cut,
    WrittenBack,
}

/// The harness restarts one binary. Altered identities only test admission.
#[derive(Debug, Clone)]
struct SoftwarePlan {
    running: BTreeMap<u8, ReleaseIdentity>,
    target: ReleaseIdentity,
}

impl SoftwarePlan {
    fn current() -> Self {
        let software = candidate_identity().expect("candidate");
        Self {
            running: (0..NODES).map(|node| (node, software.clone())).collect(),
            target: software,
        }
    }

    fn eligibility(&self) -> Result<(), LinkRefusal> {
        for running in self.running.values() {
            if let LinkVerdict::Incompatible(reason) = running.link(&self.target) {
                return Err(reason);
            }
        }
        Ok(())
    }
}

/// A safety or liveness assertion that an event broke.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Violation {
    Ineligible(LinkRefusal),
    ConcurrentPlannedStops {
        down: Vec<u8>,
    },
    NoReply {
        what: String,
    },
    Refused {
        what: String,
        code: u32,
    },
    SurvivorsDidNotCommit {
        stopped: u8,
    },
    NotCaughtUp {
        detail: String,
    },
    StopNeverSafe {
        node: u8,
        assessment: Option<(WireNodeStop, WireClusterBlocker)>,
    },
    LostSend {
        node: u8,
        payload: String,
    },
    DuplicateSend {
        node: u8,
        payload: String,
    },
    UnaccountedSend {
        node: u8,
        payload: String,
    },
    MovedSend {
        node: u8,
        payload: String,
        offset: u64,
        expected: u64,
    },
    OffsetMovedBackwards {
        node: u8,
        key: OffsetKey,
        observed: u64,
    },
    UnaccountedOffset {
        node: u8,
        key: OffsetKey,
        observed: u64,
    },
    LostOffset {
        node: u8,
        key: OffsetKey,
    },
    LostStream {
        node: u8,
        name: String,
    },
    UnaccountedStream {
        node: u8,
        name: String,
    },
    ReceiptChanged {
        namespace: IggyNamespace,
    },
    ProducerReplayAppended {
        namespace: IggyNamespace,
    },
    OwnerDiverged {
        node: u8,
        namespace: IggyNamespace,
        held: Option<ConsumerGroupOwner>,
        expected: ConsumerGroupOwner,
    },
    OwnerMovedBackwards {
        namespace: IggyNamespace,
        held: ConsumerGroupOwner,
        previous: ConsumerGroupOwner,
    },
}

/// Fault injections and handoffs of one run, each at its intended boundary.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct Counts {
    planned_stops: usize,
    restarts: usize,
    metadata_primary_handoffs: usize,
    partition_primary_handoffs: usize,
    donor_handoffs: usize,
    checkpoints_crossed: usize,
    restarts_behind_checkpoint: usize,
    sends_during_stops: usize,
    stores_during_stops: usize,
    explicit_rewinds: usize,
    receipt_replays: usize,
    producer_replays: usize,
    coordinated_stops: usize,
    second_failures_during_recovery: usize,
    unsynced_sends_lost: usize,
    metadata_entries_cut: usize,
    recovery_entries_cut: usize,
    auto_commits: usize,
    owner_installations: usize,
    session_changes: usize,
    group_rejoins: usize,
}

/// One acknowledged send: what it carried and where its receipt put it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Receipt {
    op: u64,
    payload: String,
    offset: u64,
}

/// `(partition, consumer kind code, consumer id)` of one stored offset.
type OffsetKey = (IggyNamespace, u8, u32);

/// The independent model every replica is compared with.
#[derive(Debug, Default)]
struct Ledger {
    /// Acknowledged sends per partition, in receipt offset order.
    sends: BTreeMap<IggyNamespace, Vec<Receipt>>,
    trimmed_before: BTreeMap<IggyNamespace, u64>,
    /// The durability each partition's topic promises its sends.
    policies: BTreeMap<IggyNamespace, Durability>,
    /// Per partition, the first acknowledged send that no stable storage
    /// promise covers, set when the WAL may have lost it.
    unsynced_from: BTreeMap<IggyNamespace, usize>,
    /// Every acknowledged explicit store per key, in acknowledgment order.
    stores: BTreeMap<OffsetKey, Vec<u64>>,
    explicit_store_ops: BTreeMap<OffsetKey, u64>,
    /// The last request each partition answered, with its reply body.
    last_request: BTreeMap<IggyNamespace, (Message<RoutedRequestHeader>, Vec<u8>)>,
    /// The next sequence of each partition's producer, and its last batch.
    producers: BTreeMap<IggyNamespace, (u32, Option<Receipt>)>,
    /// Every acknowledged stream create.
    streams: BTreeSet<String>,
    /// Stream creates nobody acknowledged that recovery may still commit.
    maybe_streams: BTreeSet<String>,
    /// The consumer group the client joined, if any.
    group_id: Option<u64>,
    /// The owner each partition installed for the group.
    owners: BTreeMap<IggyNamespace, ConsumerGroupOwner>,
    /// Negative control: hold every partition to the persisted policy.
    ignore_policies: bool,
    /// Negative control: leave explicit rewinds out of the store history.
    forget_rewinds: bool,
}

/// A simulated cluster with the client, the ledger and the counts of one run.
struct Cluster {
    sim: Simulator,
    client: SimClient,
    namespaces: Vec<IggyNamespace>,
    ledger: Ledger,
    software: SoftwarePlan,
    counts: Counts,
    trace: Vec<String>,
    seed: u64,
    patience: Patience,
    topology: Topology,
    /// The voter a shell client's connection is bound to.
    connected: Option<u8>,
    offset_kinds: Vec<u8>,
    /// Whether a shell run reads with auto-commit while a node is down.
    auto_commit_reads: bool,
    /// Set when the client bound a new session after it joined the group, and
    /// cleared once it joined the group again.
    group_rejoin_due: bool,
    next_request_id: u128,
    payloads: usize,
    snapshot_floors: Vec<u64>,
    _data: tempfile::TempDir,
}

impl Cluster {
    /// Roll `order` on a fresh cluster with every guard on. A checkpointing
    /// cluster checkpoints first, so every restart boots from a checkpoint
    /// and a WAL tail.
    fn rolled(seed: u64, order: [u8; 3], topology: Topology) -> Self {
        let mut cluster = Self::build(seed, Patience::Settle, topology);
        if topology == Topology::Checkpointing {
            cluster.force_checkpoint();
        }
        if let Err(violation) = cluster.roll(&order, Guards::ALL) {
            cluster.fail(&violation);
        }
        cluster
    }

    /// Stop and restart every voter at once behind a checkpoint, then check
    /// what survived.
    fn coordinated(seed: u64, fault: Fault) -> Self {
        let mut cluster = Self::coordinated_until_loss(seed, fault);
        if let Err(violation) = cluster.check_every_node() {
            cluster.fail(&violation);
        }
        cluster.forget_lost_sends();
        if let Err(violation) = cluster.replay_receipts() {
            cluster.fail(&violation);
        }
        for namespace in cluster.namespaces.clone() {
            if let Err(violation) = cluster.send(namespace) {
                cluster.fail(&violation);
            }
        }
        if let Err(violation) = cluster.check_every_node() {
            cluster.fail(&violation);
        }
        cluster
    }

    /// [`Self::coordinated`] up to the settled restart, before any check.
    fn coordinated_until_loss(seed: u64, fault: Fault) -> Self {
        Self::coordinated_until_loss_with(seed, fault, MetadataTail::Cut)
    }

    fn coordinated_until_loss_with(seed: u64, fault: Fault, tail: MetadataTail) -> Self {
        let mut faults = Xoshiro256PlusPlus::seed_from_u64(SimSeeds::derive(seed).faults);
        let mut cluster = Self::checkpointing(seed, Patience::Settle);
        let replicated = cluster.create_topic(
            REPLICATED_STREAM,
            REPLICATED_TOPIC,
            1,
            Durability::Replicated,
        );
        cluster.force_checkpoint();
        for namespace in cluster.persisted_namespaces() {
            for kind in cluster.offset_kinds.clone() {
                cluster
                    .store_offset(namespace, kind, None)
                    .unwrap_or_else(|violation| cluster.fail(&violation));
            }
            cluster
                .send_producer_batch(namespace)
                .unwrap_or_else(|violation| cluster.fail(&violation));
            cluster
                .send(namespace)
                .unwrap_or_else(|violation| cluster.fail(&violation));
        }
        for _ in 0..TAIL_STREAMS {
            cluster
                .create_stream()
                .unwrap_or_else(|violation| cluster.fail(&violation));
        }
        cluster
            .check_every_node()
            .unwrap_or_else(|violation| cluster.fail(&violation));
        if fault == Fault::UnsyncedLoss {
            // Leave a durable prefix beneath the unsynced tail on every copy.
            cluster
                .send(replicated)
                .unwrap_or_else(|violation| cluster.fail(&violation));
            cluster
                .await_caught_up(&[], SETTLE_STEPS)
                .unwrap_or_else(|violation| cluster.fail(&violation));
            for replica in &cluster.sim.replicas {
                replica.partition_storage.writeback();
            }
            assert_eq!(cluster.persisted_copies(replicated), COPIES);
            cluster
                .ledger
                .unsynced_from
                .insert(replicated, cluster.ledger.sends[&replicated].len());
        }
        if fault != Fault::PowerLoss {
            for _ in 0..UNSYNCED_SENDS {
                cluster
                    .send(replicated)
                    .unwrap_or_else(|violation| cluster.fail(&violation));
            }
        }

        let interrupted = (seed == COORDINATED_SWEEP[0] && fault != Fault::ProcessTermination)
            .then(|| cluster.leave_backup_behind());
        let committed = cluster.committed_positions();
        cluster.write_unsynced_tail(tail);
        if tail == MetadataTail::WrittenBack {
            let primary = metadata_primary(&cluster.sim).expect("tail primary");
            cluster.sim.replicas[usize::from(primary)]
                .metadata_journal
                .writeback();
        }
        for node in 0..NODES {
            fault.stop(&mut cluster.sim, node);
            cluster.disconnect(node);
            cluster.counts.coordinated_stops += 1;
        }
        for replica in &cluster.sim.replicas {
            replica.metadata_journal.release_syncs();
            cluster.counts.metadata_entries_cut += replica.metadata_journal.entries_lost_to_power();
        }
        cluster.trace(format!("every voter stopped by {fault:?}"));
        cluster.assert_committed_disks(&committed);
        if fault != Fault::ProcessTermination {
            cluster.assert_persisted_quorum();
        }
        for node in 0..NODES {
            cluster.note_restart_floor(node);
            cluster.sim.replica_restart(node);
            if COORDINATED_SWEEP.contains(&seed) {
                cluster.sim.replicas[usize::from(node)]
                    .metadata_journal
                    .delay_syncs(cluster.sim.executor.timer(), seed ^ u64::from(node));
            }
        }
        cluster.trace("every voter restarted".to_owned());

        cluster.interrupt_recovery(fault, interrupted, &mut faults);
        cluster
            .await_caught_up(&[], SETTLE_STEPS)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        if fault != Fault::ProcessTermination {
            cluster.assert_all_committed_disks();
        }
        cluster
    }

    fn assert_persisted_quorum(&self) {
        for namespace in self.persisted_namespaces() {
            let covered = self.persisted_copies(namespace);
            assert!(
                covered > COPIES / 2,
                "{namespace:?}: only {covered} reopened WALs cover the acknowledged prefix"
            );
        }
    }

    fn persisted_copies(&self, namespace: IggyNamespace) -> u32 {
        let receipts = &self.ledger.sends[&namespace];
        let mut covered = 0;
        let floor = self
            .ledger
            .trimmed_before
            .get(&namespace)
            .copied()
            .unwrap_or_default();
        for node in 0..NODES {
            let disk = self.reopen_disk(node, namespace, 0);
            if disk.covers_receipts(receipts, floor) {
                covered += 1;
            }
        }
        covered
    }

    fn leave_backup_behind(&mut self) -> u8 {
        let primary = metadata_primary(&self.sim).expect("metadata primary");
        let backup = (primary + 1) % NODES;
        self.sim.replicas[usize::from(backup)]
            .metadata_journal
            .hold_syncs();
        self.create_stream()
            .unwrap_or_else(|violation| self.fail(&violation));
        assert!(
            step_until(&mut self.sim, REPLY_STEPS, |sim| sim.replicas
                [usize::from(backup)]
            .metadata_journal
            .unsynced_entries()
                > 0),
            "a quorum committed the stream but the backup has not synced it"
        );
        backup
    }

    fn interrupt_recovery(
        &mut self,
        fault: Fault,
        interrupted: Option<u8>,
        faults: &mut Xoshiro256PlusPlus,
    ) {
        let victim = interrupted.unwrap_or_else(|| faults.random_range(0..NODES));
        let delay = if interrupted.is_some() {
            (1..=SETTLE_STEPS)
                .find(|_| {
                    self.sim.step();
                    self.sim.replicas[usize::from(victim)]
                        .metadata_journal
                        .unsynced_entries()
                        > 0
                })
                .expect("the backup must repair its missing committed prepare") as u64
        } else {
            let delay = faults.random_range(1..=RECOVERY_PROBE_STEPS);
            for _ in 0..delay {
                self.sim.step();
            }
            delay
        };
        let down_for = faults.random_range(1..=SECOND_DOWN_STEPS);
        if !self.recovered(victim) {
            self.counts.second_failures_during_recovery += 1;
        }
        let before = self.sim.replicas[usize::from(victim)]
            .metadata_journal
            .entries_lost_to_power();
        fault.stop(&mut self.sim, victim);
        self.counts.recovery_entries_cut = self.sim.replicas[usize::from(victim)]
            .metadata_journal
            .entries_lost_to_power()
            - before;
        self.disconnect(victim);
        for _ in 0..down_for {
            self.sim.step();
        }
        self.sim.replica_restart(victim);
        self.trace(format!(
            "node {victim} failed again {delay} steps into recovery, down {down_for} steps"
        ));
    }

    fn checkpointing(seed: u64, patience: Patience) -> Self {
        Self::build(seed, patience, Topology::Checkpointing)
    }

    /// Three voters with one persisted RF3 topic of [`PARTITIONS`]
    /// partitions, one acknowledged send on each.
    fn build(seed: u64, patience: Patience, topology: Topology) -> Self {
        let mut cluster = Self::empty(seed, patience, topology, 0);
        cluster.create_topic(STREAM, TOPIC, PARTITIONS, Durability::Persisted);
        for namespace in cluster.namespaces.clone() {
            cluster
                .send(namespace)
                .unwrap_or_else(|violation| cluster.fail(&violation));
        }
        if topology == Topology::Shell {
            cluster.join_group();
        }
        cluster
    }

    fn empty(seed: u64, patience: Patience, topology: Topology, start_ticks: usize) -> Self {
        server_common::MemoryPool::init_pool(&server_common::MemoryPoolSettings {
            enabled: false,
            size: iggy_common::IggyByteSize::from(0u64),
            bucket_capacity: 1,
        });
        let data = tempfile::tempdir().expect("a directory for the snapshots");
        let network = PacketSimulatorOptions {
            node_count: NODES,
            client_count: 1,
            // The rejoin observer runs after link filtering and before random loss.
            packet_loss_probability: 0.0,
            seed,
            ..PacketSimulatorOptions::default()
        };
        let clients = std::iter::once(CLIENT);
        let mut sim = match topology {
            Topology::Checkpointing | Topology::ClusterShell => {
                let shell = topology == Topology::ClusterShell;
                let sim = Simulator::build(BuildParams {
                    replica_count: usize::from(NODES),
                    shards_per_replica: if shell { SHELL_SHARDS } else { 1 },
                    clients,
                    network_options: network,
                    shell,
                    data_dir_root: Some(data.path()),
                    seed_root: true,
                    file_backed: FileBackedConfig::default(),
                    cluster_mode: if shell {
                        ClusterMode::Authenticated
                    } else {
                        ClusterMode::Default
                    },
                    fenced_bootstrap: false,
                });
                sim.set_metadata_journal_slots(METADATA_JOURNAL_SLOTS);
                sim
            }
            Topology::Shell => {
                Simulator::with_shards_shell(usize::from(NODES), SHELL_SHARDS, clients, network)
            }
        };
        for _ in 0..start_ticks {
            sim.step();
        }
        sim.bind_static_disks();
        let client = SimClient::new(CLIENT);
        match topology {
            Topology::Checkpointing => sim.register_client_with_primary(&client),
            Topology::Shell | Topology::ClusterShell => {
                sim.shell_login(&client);
                sim.start_client_heartbeats(&client, client_liveness::HEARTBEAT_STEPS);
            }
        }
        Self {
            sim,
            client,
            namespaces: Vec::new(),
            ledger: Ledger::default(),
            software: SoftwarePlan::current(),
            counts: Counts::default(),
            trace: Vec::new(),
            seed,
            patience,
            topology,
            connected: (topology != Topology::Checkpointing).then_some(0),
            offset_kinds: RAW_OFFSET_KINDS.to_vec(),
            auto_commit_reads: true,
            group_rejoin_due: false,
            next_request_id: 0,
            payloads: 0,
            snapshot_floors: vec![0; usize::from(NODES)],
            _data: data,
        }
    }

    /// Create a topic of `partitions` RF3 partitions. Returns its first
    /// partition.
    fn create_topic(
        &mut self,
        stream: &str,
        topic: &str,
        partitions: u32,
        durability: Durability,
    ) -> IggyNamespace {
        let create_topic = CreateTopicRequest {
            stream_id: WireIdentifier::named(stream).expect("a valid stream name"),
            partitions_count: partitions,
            name: WireName::new(topic).expect("a valid topic name"),
            options: TopicCreateOptions {
                durability,
                consumer_offset_durability: Durability::Persisted,
                replication_factor: Some(COPIES),
                ..TopicCreateOptions::default()
            }
            .to_wire()
            .expect("valid topic options"),
        };
        let create_stream = self.client.create_stream(stream);
        let create_topic = self
            .client
            .build_request(Operation::CreateTopic, &create_topic.to_bytes());
        self.metadata_write("stream create", &create_stream)
            .unwrap_or_else(|violation| self.fail(&violation));
        self.ledger.streams.insert(stream.to_owned());
        let resolve = |sim: &Simulator| -> Option<Vec<IggyNamespace>> {
            sim.replicas
                .iter()
                .map(|replica| {
                    let streams = replica.shards[0].plane.metadata().mux_stm.streams();
                    (0..partitions)
                        .map(|partition| {
                            let namespace = streams.namespace_from_partition(
                                &WireIdentifier::named(stream).ok()?,
                                &WireIdentifier::named(topic).ok()?,
                                partition,
                            )?;
                            streams
                                .created_revision_for_namespace(namespace)
                                .map(|_| namespace)
                        })
                        .collect::<Option<Vec<_>>>()
                })
                .collect::<Option<Vec<_>>>()?
                .pop()
        };
        // The shell answers a create once its own partitions are built, which
        // the harness does in `init_partition`, so the reply waits for that.
        let applied = (0..SUBMIT_ATTEMPTS).any(|_| {
            let primary = metadata_primary(&self.sim).unwrap_or_default();
            self.sim.submit_request(
                self.client.client_id(),
                primary,
                create_topic.deep_copy().into_generic(),
            );
            step_until(&mut self.sim, REPLY_STEPS, |sim| resolve(sim).is_some())
        });
        assert!(
            applied,
            "every replica applies the topic create: {}",
            self.describe()
        );
        let created = resolve(&self.sim).expect("every replica applied the topic create");
        for namespace in &created {
            self.sim.init_partition(*namespace);
            self.ledger.policies.insert(*namespace, durability);
            self.ledger.producers.insert(*namespace, (0, None));
        }
        self.metadata_write("topic create", &create_topic)
            .unwrap_or_else(|violation| self.fail(&violation));
        self.namespaces.extend(created.iter().copied());
        created[0]
    }

    /// Stop, restart and wait for each node of `order` in turn.
    fn roll(&mut self, order: &[u8], guards: Guards) -> Result<(), Violation> {
        self.software.eligibility().map_err(Violation::Ineligible)?;
        let mut previous_donors = BTreeSet::new();
        for &node in order {
            if guards.await_caught_up {
                self.await_caught_up(&[], self.patience.steps(SETTLE_STEPS))?;
            }
            if previous_donors.contains(&node) {
                self.counts.donor_handoffs += 1;
            }
            let metadata_primary = metadata_primary(&self.sim);
            let partition_primaries = self.partition_primaries();
            let window = if guards.assess_stop {
                let window = self.open_window(node)?;
                self.await_safe_stop(node, window)?;
                Some(window)
            } else {
                None
            };
            self.note_handoffs(node, metadata_primary, &partition_primaries);
            self.stop(node)?;
            self.work_while_down(node)?;
            if !guards.await_return {
                continue;
            }
            self.restart(node)?;
            previous_donors = self.await_rejoined(node)?;
            if let Some(window) = window {
                self.close_window(window)?;
            }
            self.replay_receipts()?;
            self.check_every_node()?;
        }
        Ok(())
    }

    /// Open a maintenance window for `node`, as an operator does before its
    /// planned stop, and return its operation id.
    fn open_window(&mut self, node: u8) -> Result<u64, Violation> {
        let request_id = self.request_id();
        self.manage(
            request_id,
            &WireClusterAction::MaintainNode { node },
            "maintain",
        )?;
        let operation = self
            .streams()
            .read(|inner| {
                inner
                    .cluster
                    .active_placements()
                    .find(|record| {
                        matches!(record.kind, PlacementKind::Maintain { node: maintained } if maintained == node)
                    })
                    .map(|record| record.operation_id)
            })
            .expect("a committed maintenance window is active");
        self.trace(format!("window {operation} opened on node {node}"));
        Ok(operation)
    }

    fn close_window(&mut self, operation: u64) -> Result<(), Violation> {
        let request_id = self.request_id();
        self.manage(
            request_id,
            &WireClusterAction::CancelAdmission {
                operation_id: operation,
            },
            "close window",
        )?;
        self.trace(format!("window {operation} closed"));
        Ok(())
    }

    /// Step until the metadata primary's stop assessment calls the stop of
    /// `node` safe, which first takes every primary duty off it.
    fn await_safe_stop(&mut self, node: u8, operation: u64) -> Result<(), Violation> {
        let mut last = None;
        for _ in 0..self.patience.steps(HANDOFF_STEPS) {
            if let Some((stop, blocker)) = stop_assessment(&self.sim, operation) {
                if stop.node == node
                    && stop.safe
                    && stop.primaries == 0
                    && blocker == WireClusterBlocker::None
                {
                    self.trace(format!("stop of node {node} assessed safe"));
                    return Ok(());
                }
                last = Some((stop, blocker));
            }
            self.sim.step();
        }
        Err(Violation::StopNeverSafe {
            node,
            assessment: last,
        })
    }

    fn note_handoffs(
        &mut self,
        node: u8,
        metadata_primary: Option<u8>,
        partition_primaries: &BTreeMap<IggyNamespace, u8>,
    ) {
        if metadata_primary == Some(node) && self::metadata_primary(&self.sim) != Some(node) {
            self.counts.metadata_primary_handoffs += 1;
            self.trace(format!(
                "metadata primary handed off from {node} to {:?}",
                self::metadata_primary(&self.sim)
            ));
        }
        let now = self.partition_primaries();
        let moved = partition_primaries
            .iter()
            .filter(|(namespace, primary)| {
                **primary == node && now.get(namespace).is_some_and(|current| *current != node)
            })
            .count();
        if moved > 0 {
            self.counts.partition_primary_handoffs += moved;
            self.trace(format!(
                "{moved} partition primaries handed off from {node}"
            ));
        }
    }

    /// Kill `node`'s process, a planned stop.
    fn stop(&mut self, node: u8) -> Result<(), Violation> {
        self.sim.replica_kill(node);
        self.disconnect(node);
        self.counts.planned_stops += 1;
        self.trace(format!("node {node} stopped"));
        self.check_single_planned_stop()
    }

    /// A forced stop of `node`: its machine keeps only what its WAL synced.
    fn force_stop(&mut self, node: u8) -> Result<(), Violation> {
        self.sim.replica_crash(node);
        self.disconnect(node);
        self.counts.planned_stops += 1;
        self.trace(format!("node {node} stopped by force"));
        self.check_single_planned_stop()
    }

    /// Restart `node` with its existing software.
    fn restart(&mut self, node: u8) -> Result<(), Violation> {
        self.note_restart_floor(node);
        self.sim.replica_restart(node);
        self.counts.restarts += 1;
        self.trace(format!("node {node} restarted"));
        self.check_single_planned_stop()
    }

    fn note_restart_floor(&mut self, node: u8) {
        let floor = self.snapshot_floor(node);
        let commit = self
            .sim
            .metadata_consensus(usize::from(node))
            .map_or(0, VsrConsensus::commit_min);
        if floor > 0 && commit > floor {
            self.counts.restarts_behind_checkpoint += 1;
        }
        self.trace(format!(
            "node {node} boots from checkpoint {floor} and a WAL tail to {commit}"
        ));
    }

    /// Sends, explicit stores, a rewind, producer batches and metadata writes
    /// while `stopped` is down. Both survivors elect and commit each.
    fn work_while_down(&mut self, stopped: u8) -> Result<(), Violation> {
        let stalled = |violation: Violation| {
            if matches!(violation, Violation::NoReply { .. }) {
                Violation::SurvivorsDidNotCommit { stopped }
            } else {
                violation
            }
        };
        let namespaces = self.persisted_namespaces();
        for index in 0..SENDS_PER_STOP {
            self.send(namespaces[index % namespaces.len()])
                .map_err(stalled)?;
            self.counts.sends_during_stops += 1;
        }
        for (index, kind) in self.offset_kinds.clone().into_iter().enumerate() {
            self.store_offset(namespaces[index % namespaces.len()], kind, None)
                .map_err(stalled)?;
            self.counts.stores_during_stops += 1;
        }
        self.store_offset(namespaces[0], KIND_CONSUMER, Some(0))
            .map_err(stalled)?;
        self.counts.stores_during_stops += 1;
        self.counts.explicit_rewinds += 1;
        for namespace in namespaces.clone() {
            self.send_producer_batch(namespace).map_err(stalled)?;
        }
        if self.topology == Topology::Shell && self.auto_commit_reads {
            for namespace in namespaces {
                self.auto_commit_read(namespace).map_err(stalled)?;
            }
        }
        for _ in 0..STREAMS_PER_STOP {
            self.create_stream().map_err(stalled)?;
        }
        self.note_checkpoints();
        self.check_single_planned_stop()?;
        self.check_live_nodes()
    }

    /// Commit stream creates until every voter checkpointed its metadata,
    /// then leave a WAL tail behind the checkpoint.
    fn force_checkpoint(&mut self) {
        for _ in 0..CHECKPOINT_STREAMS_MAX {
            if (0..NODES).all(|node| self.snapshot_floor(node) > 0) {
                break;
            }
            self.create_stream()
                .unwrap_or_else(|violation| self.fail(&violation));
        }
        self.note_checkpoints();
        assert!(
            (0..NODES).all(|node| self.snapshot_floor(node) > 0),
            "every voter checkpoints its metadata: {}",
            self.describe()
        );
        for _ in 0..TAIL_STREAMS {
            self.create_stream()
                .unwrap_or_else(|violation| self.fail(&violation));
        }
    }

    /// Wait until `node` rejoined every group as a trusted member that is
    /// caught up. Returns peers that supplied records or state chunks.
    fn await_rejoined(&mut self, node: u8) -> Result<BTreeSet<u8>, Violation> {
        thread_local! {
            static DONORS: RefCell<BTreeSet<u8>> = const { RefCell::new(BTreeSet::new()) };
        }
        fn observe(packet: &Packet) -> bool {
            if let ProcessId::Replica(peer) = packet.from
                && matches!(
                    packet.message.header().command,
                    Command::RepairPrepare | Command::StateChunk
                )
            {
                let _first = DONORS.with_borrow_mut(|donors| donors.insert(peer));
            }
            false
        }
        let peers = (0..NODES).filter(|peer| *peer != node);
        DONORS.with_borrow_mut(BTreeSet::clear);
        for peer in peers.clone() {
            let filter = self
                .sim
                .network
                .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(node));
            assert!(filter.replace(observe).is_none());
        }
        let result = self.await_caught_up(&[], SETTLE_STEPS);
        for peer in peers {
            *self
                .sim
                .network
                .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(node)) = None;
        }
        result?;
        let donors = DONORS.take();
        self.trace(format!("node {node} rejoined from donors {donors:?}"));
        Ok(donors)
    }

    /// Step until every live voter outside `down` runs normal metadata and
    /// partition consensus at its primary's view, trusts its log, committed
    /// what the primary committed and counts in sync at the primary.
    fn await_caught_up(&mut self, down: &[u8], steps: usize) -> Result<(), Violation> {
        // A newly elected primary may still be committing the recovered WAL
        // tail even when every replica reports the same commit point. A
        // partition waits for its last acknowledged send, metadata for every
        // op its primary holds.
        let floors: Vec<_> = self
            .namespaces
            .iter()
            .map(|&namespace| {
                let floor = self
                    .required_sends(namespace)
                    .last()
                    .map_or(0, |receipt| receipt.op);
                (namespace, floor)
            })
            .collect();
        let caught_up = |sim: &Simulator| {
            metadata_settled(sim, down)
                && metadata_head_committed(sim)
                && floors
                    .iter()
                    .all(|&(namespace, floor)| group_settled(sim, namespace, down, floor))
        };
        if step_until(&mut self.sim, steps, caught_up) {
            return Ok(());
        }
        Err(Violation::NotCaughtUp {
            detail: self.describe(),
        })
    }

    fn recovered(&self, node: u8) -> bool {
        let others: Vec<_> = (0..NODES).filter(|other| *other != node).collect();
        metadata_settled(&self.sim, &others)
            && self
                .namespaces
                .iter()
                .all(|namespace| group_settled(&self.sim, *namespace, &others, 0))
    }

    /// At most one node is down after any planned event.
    fn check_single_planned_stop(&self) -> Result<(), Violation> {
        let down = self.down();
        if down.len() > 1 {
            return Err(Violation::ConcurrentPlannedStops { down });
        }
        Ok(())
    }

    /// Resend each partition's last answered request and its producer's last
    /// batch. Each gets its original receipt and appends nothing.
    fn replay_receipts(&mut self) -> Result<(), Violation> {
        for namespace in self.namespaces.clone() {
            let held = self.held_payloads(namespace);
            if let Some((request, body)) = self.ledger.last_request.get(&namespace).cloned() {
                let reply = self.submit(Some(namespace), &request, "receipt replay")?;
                if reply.body() != body.as_slice() {
                    return Err(Violation::ReceiptChanged { namespace });
                }
                self.counts.receipt_replays += 1;
            }
            let (sequence, last_batch) = self.ledger.producers[&namespace].clone();
            if let Some(receipt) = last_batch {
                self.sim.discover_partition_contexts(&self.client);
                let request = self.client.send_producer_messages(
                    namespace,
                    producer_of(namespace, sequence - 1),
                    &[Bytes::from(receipt.payload)],
                );
                let reply = self.submit(Some(namespace), &request, "producer replay")?;
                if base_offset(&reply) != Some(receipt.offset) {
                    return Err(Violation::ProducerReplayAppended { namespace });
                }
                self.counts.producer_replays += 1;
            }
            if self.held_payloads(namespace) != held {
                return Err(Violation::ProducerReplayAppended { namespace });
            }
        }
        Ok(())
    }

    /// Settle every node, then compare each with the ledger.
    fn check_every_node(&mut self) -> Result<(), Violation> {
        self.await_caught_up(&[], SETTLE_STEPS)?;
        self.check_live_nodes()
    }

    /// Settle the live nodes, then compare each with the ledger.
    fn check_live_nodes(&mut self) -> Result<(), Violation> {
        let down = self.down();
        self.await_caught_up(&down, SETTLE_STEPS)?;
        self.note_owners()?;
        let live: Vec<_> = (0..NODES)
            .filter(|node| !down.contains(node))
            .map(|node| (node, self.held_streams(node)))
            .collect();
        for (node, _) in &live {
            self.check_sends(*node)?;
            self.check_offsets(*node)?;
            self.check_owners(*node)?;
        }
        self.ledger.check_streams(&live)
    }

    fn held_streams(&self, node: u8) -> BTreeSet<String> {
        self.sim.replicas[usize::from(node)].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .read(|inner| {
                inner
                    .items
                    .iter()
                    .map(|(_, stream)| stream.name.to_string())
                    .collect()
            })
    }

    /// Every acknowledged send is held once at its receipt offset. A send no
    /// stable storage promise covered may be missing, but only as a suffix.
    fn check_sends(&mut self, node: u8) -> Result<(), Violation> {
        for &namespace in &self.namespaces {
            let held = polled(&mut self.sim, node, namespace);
            let receipts = self
                .ledger
                .sends
                .get(&namespace)
                .map_or(&[][..], Vec::as_slice);
            let required = if self.ledger.ignore_policies {
                receipts.len()
            } else {
                self.required_sends(namespace).len()
            };
            check_prefix(node, receipts, &held, required)?;
        }
        Ok(())
    }

    /// The acknowledged prefix the fault must leave intact.
    fn required_sends(&self, namespace: IggyNamespace) -> &[Receipt] {
        let receipts = self
            .ledger
            .sends
            .get(&namespace)
            .map_or(&[][..], Vec::as_slice);
        if self.ledger.policies.get(&namespace) == Some(&Durability::Persisted) {
            return receipts;
        }
        self.ledger
            .unsynced_from
            .get(&namespace)
            .map_or(receipts, |&from| &receipts[..from])
    }

    /// Drop from the ledger the unsynced sends a loss took, once every node
    /// agreed on what survived.
    fn forget_lost_sends(&mut self) {
        for (namespace, from) in std::mem::take(&mut self.ledger.unsynced_from) {
            let node = live_partition_primary(&self.sim, namespace).unwrap_or_default();
            let held = polled(&mut self.sim, node, namespace).len();
            let receipts = self.ledger.sends.entry(namespace).or_default();
            let lost = receipts.len().saturating_sub(held.max(from));
            receipts.truncate(receipts.len() - lost);
            self.counts.unsynced_sends_lost += lost;
            if lost > 0 {
                self.ledger.last_request.remove(&namespace);
            }
            self.trace(format!("{lost} unsynced sends lost on {namespace:?}"));
        }
    }

    /// Each stored offset is the newest acknowledged store of its key, and a
    /// node never shows an older store than it showed before unless an
    /// explicit store put it there.
    fn check_offsets(&self, node: u8) -> Result<(), Violation> {
        for namespace in self.namespaces.clone() {
            let Some(held) = self.sim.replicas[usize::from(node)]
                .partition_shard(namespace)
                .plane
                .partitions()
                .peek_by_ns(&namespace)
                .map(|partition| {
                    ConsumerKind::ALL
                        .iter()
                        .flat_map(|kind| {
                            partition.retained_consumer_offsets(*kind).into_iter().map(
                                |(consumer, offset)| {
                                    ((namespace, kind.as_code(), consumer), offset)
                                },
                            )
                        })
                        .collect::<BTreeMap<OffsetKey, u64>>()
                })
            else {
                continue;
            };
            for (key, observed) in &held {
                let Some(history) = self.ledger.stores.get(key) else {
                    return Err(Violation::UnaccountedOffset {
                        node,
                        key: *key,
                        observed: *observed,
                    });
                };
                if history.last() != Some(observed) {
                    return Err(Violation::OffsetMovedBackwards {
                        node,
                        key: *key,
                        observed: *observed,
                    });
                }
            }
            if let Some(key) = self
                .ledger
                .stores
                .keys()
                .find(|key| key.0 == namespace && !held.contains_key(*key))
            {
                return Err(Violation::LostOffset { node, key: *key });
            }
        }
        Ok(())
    }

    /// One acknowledged send of a fresh payload on `namespace`.
    fn send(&mut self, namespace: IggyNamespace) -> Result<(), Violation> {
        self.payloads += 1;
        let payload = format!("send-{}", self.payloads);
        self.sim.discover_partition_contexts(&self.client);
        let request = self
            .client
            .send_messages(namespace, &[Bytes::from(payload.clone())]);
        let reply = self.submit(Some(namespace), &request, "send")?;
        let offset = base_offset(&reply).ok_or_else(|| Violation::Refused {
            what: format!("send {payload}"),
            code: reply.header().status,
        })?;
        self.ledger
            .sends
            .entry(namespace)
            .or_default()
            .push(Receipt {
                op: reply.header().op,
                payload,
                offset,
            });
        self.ledger
            .last_request
            .insert(namespace, (request, reply.body().to_vec()));
        Ok(())
    }

    /// One acknowledged batch of `namespace`'s idempotent producer.
    fn send_producer_batch(&mut self, namespace: IggyNamespace) -> Result<(), Violation> {
        self.payloads += 1;
        let payload = format!("producer-{}", self.payloads);
        let (sequence, _) = self.ledger.producers[&namespace];
        self.sim.discover_partition_contexts(&self.client);
        let request = self.client.send_producer_messages(
            namespace,
            producer_of(namespace, sequence),
            &[Bytes::from(payload.clone())],
        );
        let reply = self.submit(Some(namespace), &request, "producer batch")?;
        let offset = base_offset(&reply).ok_or_else(|| Violation::Refused {
            what: format!("producer batch {payload}"),
            code: reply.header().status,
        })?;
        let receipt = Receipt {
            op: reply.header().op,
            payload,
            offset,
        };
        self.ledger
            .sends
            .entry(namespace)
            .or_default()
            .push(receipt.clone());
        self.ledger
            .last_request
            .insert(namespace, (request, reply.body().to_vec()));
        self.ledger
            .producers
            .insert(namespace, (sequence + 1, Some(receipt)));
        Ok(())
    }

    /// One acknowledged explicit store of `kind` on `namespace`, at `offset`
    /// or else at the partition's newest acknowledged send.
    fn store_offset(
        &mut self,
        namespace: IggyNamespace,
        kind: u8,
        offset: Option<u64>,
    ) -> Result<(), Violation> {
        let offset = offset.unwrap_or_else(|| {
            self.ledger
                .sends
                .get(&namespace)
                .and_then(|receipts| receipts.last())
                .map_or(0, |receipt| receipt.offset)
        });
        let consumer = match (kind, self.ledger.group_id) {
            (KIND_CONSUMER, _) | (_, None) => CONSUMER_ID,
            (_, Some(group_id)) => u32::try_from(group_id).expect("a group id fits the wire"),
        };
        let (request, reply) = self.submit_store(namespace, kind, consumer, offset)?;
        if reply.header().status != 0 {
            return Err(Violation::Refused {
                what: format!("store of kind {kind}"),
                code: reply.header().status,
            });
        }
        let history = self
            .ledger
            .stores
            .entry((namespace, kind, consumer))
            .or_default();
        let rewind = history.last().is_some_and(|last| offset < *last);
        if !(rewind && self.ledger.forget_rewinds) {
            history.push(offset);
            self.ledger
                .explicit_store_ops
                .insert((namespace, kind, consumer), reply.header().op);
        }
        self.ledger
            .last_request
            .insert(namespace, (request, reply.body().to_vec()));
        Ok(())
    }

    /// A committing deferred read of the client's own consumer, whose store
    /// lands after the read is served.
    fn auto_commit_read(&mut self, namespace: IggyNamespace) -> Result<(), Violation> {
        self.sim.discover_partition_contexts(&self.client);
        let request = self.client.deferred_poll_messages(
            namespace,
            WirePollingStrategy::next(),
            (AUTO_COMMIT_COUNT, 1),
            true,
            (0, AUTO_COMMIT_TIMEOUT_US),
        );
        let reply = self.submit(Some(namespace), &request, "auto-commit read")?;
        if reply.header().status != 0 {
            return Err(Violation::Refused {
                what: "auto-commit read".to_owned(),
                code: reply.header().status,
            });
        }
        let delivered = polled_offsets(&reply).unwrap_or_else(|error| {
            panic!("malformed auto-commit read: {error}: {}", self.describe())
        });
        if let Some(&last) = delivered.last() {
            let consumer = u32::try_from(CLIENT).expect("the client id fits a consumer id");
            self.ledger
                .stores
                .entry((namespace, KIND_CONSUMER, consumer))
                .or_default()
                .push(last);
            self.counts.auto_commits += 1;
        }
        Ok(())
    }

    /// Create a consumer group of the rolling topic and join it, then wait
    /// until every partition installed the client as its owner.
    fn join_group(&mut self) {
        for request in [
            self.client.create_consumer_group(STREAM, TOPIC, GROUP),
            self.client.join_consumer_group(STREAM, TOPIC, GROUP),
        ] {
            self.metadata_write("group setup", &request)
                .unwrap_or_else(|violation| self.fail(&violation));
        }
        let namespace = self.namespaces[0];
        let group_id = self
            .streams()
            .read(|inner| {
                inner
                    .items
                    .get(namespace.stream_id())
                    .and_then(|stream| stream.topics.get(namespace.topic_id()))
                    .and_then(|topic| topic.consumer_groups.keys().next().copied())
            })
            .expect("the group is committed");
        self.ledger.group_id = Some(group_id);
        let namespaces = self.persisted_namespaces();
        let installed = |sim: &Simulator| {
            namespaces.iter().all(|namespace| {
                live_partition_primary(sim, *namespace)
                    .and_then(|primary| {
                        sim.installed_group_owner(usize::from(primary), *namespace, group_id)
                    })
                    .is_some_and(|owner| owner.client_id == CLIENT)
            })
        };
        assert!(
            step_until(&mut self.sim, SETUP_STEPS, installed),
            "every partition installs the joined client as its owner: {}",
            self.describe()
        );
        self.note_owners()
            .unwrap_or_else(|violation| self.fail(&violation));
        self.offset_kinds = SHELL_OFFSET_KINDS.to_vec();
    }

    /// Record the owner each partition primary installed, counting each new
    /// installation. An installation never goes back to an older generation.
    fn note_owners(&mut self) -> Result<(), Violation> {
        let Some(group_id) = self.ledger.group_id else {
            return Ok(());
        };
        for namespace in self.persisted_namespaces() {
            let Some(owner) = live_partition_primary(&self.sim, namespace).and_then(|primary| {
                self.sim
                    .installed_group_owner(usize::from(primary), namespace, group_id)
            }) else {
                continue;
            };
            match self.ledger.owners.insert(namespace, owner) {
                Some(previous) if previous.generation > owner.generation => {
                    return Err(Violation::OwnerMovedBackwards {
                        namespace,
                        held: owner,
                        previous,
                    });
                }
                Some(previous) if previous == owner => {}
                Some(_) | None => self.counts.owner_installations += 1,
            }
        }
        Ok(())
    }

    /// Every live node holds the owner its partition primary installed.
    fn check_owners(&self, node: u8) -> Result<(), Violation> {
        let Some(group_id) = self.ledger.group_id else {
            return Ok(());
        };
        for (namespace, expected) in &self.ledger.owners {
            let held = self
                .sim
                .installed_group_owner(usize::from(node), *namespace, group_id);
            if held != Some(*expected) {
                return Err(Violation::OwnerDiverged {
                    node,
                    namespace: *namespace,
                    held,
                    expected: *expected,
                });
            }
        }
        Ok(())
    }

    /// Stamp the installed owner's generation on the client's context of
    /// `namespace`, as the SDK does for a group commit.
    fn stamp_owner_generation(&self, namespace: IggyNamespace) {
        let Some(owner) = self.ledger.owners.get(&namespace) else {
            return;
        };
        let incarnation = self
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap_or_default();
        let metadata_op = self.streams_frontier();
        self.client.set_partition_context(
            namespace,
            PartitionContext {
                incarnation,
                owner_generation: owner.generation,
                metadata_op,
            },
        );
    }

    /// A stream create the metadata primary wrote and never synced, so it
    /// sent no prepare and nobody acknowledged it. A background writeback
    /// can leave it on disk even after a power loss.
    fn write_unsynced_tail(&mut self, tail: MetadataTail) {
        for (node, replica) in (0..NODES).zip(&self.sim.replicas) {
            if tail == MetadataTail::WrittenBack || COORDINATED_SWEEP.contains(&self.seed) {
                replica
                    .metadata_journal
                    .delay_syncs(self.sim.executor.timer(), self.seed ^ u64::from(node));
            } else {
                replica.metadata_journal.hold_syncs();
            }
        }
        let name = format!("{UNSYNCED_TAIL_PREFIX}{}", self.payloads);
        let request = self.client.create_stream(&name);
        let primary = metadata_primary(&self.sim).expect("a settled cluster has a primary");
        self.sim
            .submit_request(self.client.client_id(), primary, request.into_generic());
        let written = step_until(&mut self.sim, REPLY_STEPS, |sim| {
            sim.replicas[usize::from(primary)]
                .metadata_journal
                .unsynced_entries()
                > 0
        });
        assert!(
            written,
            "the primary writes the tail entry: {}",
            self.describe()
        );
        self.ledger.maybe_streams.insert(name);
        self.trace(format!("node {primary} wrote an unsynced stream create"));
    }

    fn create_stream(&mut self) -> Result<(), Violation> {
        self.payloads += 1;
        let name = format!("churn-{}", self.payloads);
        let request = self.client.create_stream(&name);
        self.metadata_write("stream create", &request)?;
        self.ledger.streams.insert(name);
        Ok(())
    }

    fn metadata_write(
        &mut self,
        what: &str,
        request: &Message<RoutedRequestHeader>,
    ) -> Result<(), Violation> {
        let reply = self.submit(None, request, what)?;
        match result_code(reply.body()) {
            Some(0) if reply.header().status == 0 => Ok(()),
            code => Err(Violation::Refused {
                what: what.to_owned(),
                code: code.unwrap_or_else(|| reply.header().status),
            }),
        }
    }

    /// Commit one `ManageCluster` action under one request id, refreshing a
    /// stale revision.
    fn manage(
        &mut self,
        request_id: u128,
        action: &WireClusterAction,
        what: &str,
    ) -> Result<(), Violation> {
        let retried = [
            IggyError::ClusterNodeStorageUnknown.as_code(),
            IggyError::ClusterRevisionChanged.as_code(),
            IggyError::TransientNotAccepted.as_code(),
        ];
        for _ in 0..SUBMIT_ATTEMPTS {
            let request = ManageClusterRequest {
                request_id,
                expected_revision: self.streams().cluster_revision(),
                action: action.clone(),
            };
            let message = self
                .client
                .build_request(Operation::ManageCluster, &request.to_bytes());
            let reply = self.submit(None, &message, what)?;
            match result_code(reply.body()) {
                Some(0) => return Ok(()),
                Some(code) if retried.contains(&code) => {
                    for _ in 0..RETRY_STEPS {
                        self.sim.step();
                    }
                }
                code => {
                    return Err(Violation::Refused {
                        what: what.to_owned(),
                        code: code.unwrap_or_else(|| reply.header().status),
                    });
                }
            }
        }
        Err(Violation::NoReply {
            what: what.to_owned(),
        })
    }

    /// Submit `request` to the primary of `namespace`, or to the metadata
    /// primary for `None`, until a final reply arrives. A resend keeps the
    /// request id, so the retry table lands it at most once.
    fn submit(
        &mut self,
        namespace: Option<IggyNamespace>,
        request: &Message<RoutedRequestHeader>,
        what: &str,
    ) -> Result<Message<ReplyHeader>, Violation> {
        let request_id = request.header().request;
        for attempt in 0..SUBMIT_ATTEMPTS {
            let primary = match namespace {
                Some(namespace) => live_partition_primary(&self.sim, namespace),
                None => metadata_primary(&self.sim),
            };
            let live: Vec<u8> = (0..NODES)
                .filter(|node| !self.sim.is_crashed(*node))
                .collect();
            let Some(target) = primary.or_else(|| live.get(attempt % live.len().max(1)).copied())
            else {
                return Err(Violation::NoReply {
                    what: what.to_owned(),
                });
            };
            if !self.connect(target) {
                for _ in 0..RETRY_STEPS {
                    self.sim.step();
                }
                continue;
            }
            self.sim.submit_request(
                self.client.client_id(),
                target,
                request.deep_copy().into_generic(),
            );
            let reply = (0..REPLY_STEPS).find_map(|_| {
                self.sim.step().into_iter().find(|reply| {
                    reply.header().client == CLIENT && reply.header().request == request_id
                })
            });
            let transient = |reply: &Message<ReplyHeader>| match namespace {
                Some(_) => TransientRejection::from_code(reply.header().status).is_some(),
                None => setup_reply_is_transient(reply),
            };
            match reply {
                Some(reply) if !transient(&reply) => return Ok(reply),
                Some(_) | None => {
                    for _ in 0..RETRY_STEPS {
                        self.sim.step();
                    }
                }
            }
        }
        Err(Violation::NoReply {
            what: what.to_owned(),
        })
    }

    /// Bind a shell client's connection to `target` with a fresh login, as
    /// the SDK reconnects to the voter it sends to. Returns whether the
    /// connection is bound.
    fn connect(&mut self, target: u8) -> bool {
        if self.topology == Topology::Checkpointing {
            return true;
        }
        for (client, node) in self.sim.take_evictions() {
            if client == CLIENT {
                self.disconnect(node);
            }
        }
        if self.connected == Some(target) {
            return true;
        }
        self.sim.submit_handshake(&self.client, target);
        // A replayed login reply of another voter can arrive meanwhile.
        let session = (0..REPLY_STEPS).find_map(|_| {
            self.sim
                .step_with_senders()
                .into_iter()
                .find_map(|(from, reply)| {
                    (from == target
                        && reply.header().client == CLIENT
                        && reply.header().operation == Operation::Register
                        && reply.header().status == 0)
                        .then(|| self.sim.handshake_session(&reply))
                        .flatten()
                })
        });
        let Some(session) = session else {
            return false;
        };
        let previous = self.client.session_id();
        self.client.bind_session(session);
        self.connected = Some(target);
        self.trace(format!("connected to node {target} in session {session}"));
        self.note_session_change(previous);
        true
    }

    fn disconnect(&mut self, node: u8) {
        if self.connected == Some(node) {
            self.connected = None;
        }
    }

    fn held_payloads(&mut self, namespace: IggyNamespace) -> usize {
        let node = live_partition_primary(&self.sim, namespace).unwrap_or_default();
        polled(&mut self.sim, node, namespace).len()
    }

    fn persisted_namespaces(&self) -> Vec<IggyNamespace> {
        self.namespaces
            .iter()
            .copied()
            .filter(|namespace| self.ledger.policies.get(namespace) == Some(&Durability::Persisted))
            .collect()
    }

    fn partition_primaries(&self) -> BTreeMap<IggyNamespace, u8> {
        self.namespaces
            .iter()
            .filter_map(|namespace| {
                Some((*namespace, live_partition_primary(&self.sim, *namespace)?))
            })
            .collect()
    }

    fn down(&self) -> Vec<u8> {
        (0..NODES)
            .filter(|node| self.sim.is_crashed(*node))
            .collect()
    }

    /// Count the metadata checkpoints each live voter took since the last call.
    fn note_checkpoints(&mut self) {
        for node in 0..NODES {
            let floor = self.snapshot_floor(node);
            if floor > self.snapshot_floors[usize::from(node)] {
                self.counts.checkpoints_crossed += 1;
                self.snapshot_floors[usize::from(node)] = floor;
            }
        }
    }

    fn snapshot_floor(&self, node: u8) -> u64 {
        self.sim.replicas[usize::from(node)]
            .metadata_journal
            .snapshot_op()
    }

    /// The committed metadata of the most advanced live voter.
    fn streams(&self) -> &Streams {
        self.sim.replicas[usize::from(self.most_advanced())].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
    }

    fn streams_frontier(&self) -> u64 {
        self.sim.replicas[usize::from(self.most_advanced())].shards[0]
            .plane
            .metadata()
            .applied_frontier()
            .get()
    }

    /// The live voter that applied the most metadata.
    fn most_advanced(&self) -> u8 {
        (0..NODES)
            .filter(|node| !self.sim.is_crashed(*node))
            .max_by_key(|node| {
                self.sim.replicas[usize::from(*node)].shards[0]
                    .plane
                    .metadata()
                    .applied_frontier()
                    .get()
            })
            .expect("a voter is up")
    }

    fn request_id(&mut self) -> u128 {
        self.next_request_id += 1;
        u128::from(self.seed) << 64 | self.next_request_id
    }

    fn trace(&mut self, event: String) {
        self.trace.push(event);
    }

    fn describe(&self) -> String {
        let metadata: Vec<_> = (0..NODES)
            .map(|node| {
                self.sim
                    .metadata_consensus(usize::from(node))
                    .map(|consensus| {
                        (
                            consensus.status(),
                            consensus.view(),
                            consensus.commit_min(),
                            consensus.commit_max(),
                        )
                    })
            })
            .collect();
        let partitions: Vec<_> = self
            .namespaces
            .iter()
            .map(|namespace| {
                (0..NODES)
                    .map(|node| {
                        self.sim
                            .partition_consensus_state(usize::from(node), *namespace)
                            .map(|state| {
                                (state.status, state.view, state.is_primary, state.commit_min)
                            })
                    })
                    .collect::<Vec<_>>()
            })
            .collect();
        format!(
            "seed {:#x}, down {:?}, metadata {metadata:?}, partitions {partitions:?}, counts {:?}, trace {:?}",
            self.seed,
            self.down(),
            self.counts,
            self.trace
        )
    }

    fn fail(&self, violation: &Violation) -> ! {
        panic!("{violation:?}: {}", self.describe());
    }
}

/// The metadata primary's stop assessment of `operation`, read as a cluster
/// operation read builds it: the evidence of shard 0, then the placement
/// status against it.
fn stop_assessment(sim: &Simulator, operation: u64) -> Option<(WireNodeStop, WireClusterBlocker)> {
    let leader = metadata_primary(sim)?;
    let shard = &sim.replicas[usize::from(leader)].shards[0];
    let metadata = shard.plane.metadata();
    let consensus = metadata.consensus.as_ref()?;
    if !consensus.is_normal() || consensus.has_ceded_primaryship() {
        return None;
    }
    let (view, now) = (consensus.view(), shard.bus.monotonic_now());
    let peers = shard.peer_observations().into_iter().map(|observation| {
        if observation.node == leader {
            return (leader, PeerReachability::Reachable, observation.ready);
        }
        let fresh = observation
            .voter_evidence(view, now, PROBE_TIMEOUT)
            .is_some()
            || matches!(observation.role, GroupRole::Learner { .. });
        let reachability = if observation.reachability == PeerReachability::Reachable && !fresh {
            PeerReachability::Unknown
        } else {
            observation.reachability
        };
        (observation.node, reachability, observation.ready)
    });
    let context = metadata.placement_context(
        peers,
        shard.sustained_unreachable_nodes_mask(),
        shard.partition_report_cutoff(),
    )?;
    metadata.mux_stm.streams().read(|inner| {
        let record = inner.cluster.placement(operation)?;
        let (status, blocker) = placement_status(inner, record, Some(&context), &[]);
        Some((status.stop, blocker))
    })
}

/// The live metadata primary of the highest view, so a primary cut off in
/// an older view is never taken for the current one.
fn metadata_primary(sim: &Simulator) -> Option<u8> {
    (0..NODES)
        .filter(|node| !sim.is_crashed(*node))
        .filter_map(|node| {
            let consensus = sim.metadata_consensus(usize::from(node))?;
            (consensus.is_primary() && consensus.status() == Status::Normal)
                .then(|| (consensus.view(), node))
        })
        .max()
        .map(|(_, node)| node)
}

/// Whether every live voter outside `down` runs normal metadata consensus at
/// the primary's view, committed what the primary committed, and counts in
/// sync at the primary.
fn metadata_settled(sim: &Simulator, down: &[u8]) -> bool {
    let Some(primary) = metadata_primary(sim) else {
        return false;
    };
    let Some(lead) = sim.metadata_consensus(usize::from(primary)) else {
        return false;
    };
    let in_sync = lead.in_sync_nodes(MEMBER_LAG_MAX).unwrap_or_default();
    (0..NODES).filter(|node| !down.contains(node)).all(|node| {
        !sim.is_crashed(node)
            && in_sync & (1 << node) != 0
            && sim
                .metadata_consensus(usize::from(node))
                .is_some_and(|consensus| {
                    consensus.status() == Status::Normal
                        && consensus.view() == lead.view()
                        && consensus.commit_min() >= lead.commit_min()
                        && !consensus.is_transferring()
                        && !consensus.has_untrusted_log()
                        && !consensus.needs_superblock_persist()
                })
    })
}

/// Whether the metadata primary committed every op it holds. A primary
/// elected over an uncommitted WAL tail reports the commit point of its
/// backups until one of them acknowledges that tail in the new view.
fn metadata_head_committed(sim: &Simulator) -> bool {
    metadata_primary(sim)
        .and_then(|primary| sim.metadata_consensus(usize::from(primary)))
        .is_some_and(|lead| lead.commit_min() >= lead.sequencer().current_sequence())
}

/// Whether every member of `namespace` outside `down` runs one view with a
/// live primary, trusts its log, committed what the primary committed, and
/// counts in sync at the primary.
fn group_settled(sim: &Simulator, namespace: IggyNamespace, down: &[u8], floor: u64) -> bool {
    let Some(primary) = live_partition_primary(sim, namespace) else {
        return false;
    };
    let Some(lead) = sim.partition_consensus_state(usize::from(primary), namespace) else {
        return false;
    };
    if lead.commit_min < floor || lead.recovering {
        return false;
    }
    let in_sync = sim.replicas[usize::from(primary)]
        .partition_shard(namespace)
        .plane
        .partitions()
        .peek_by_ns(&namespace)
        .and_then(|partition| partition.consensus().in_sync_nodes(MEMBER_LAG_MAX))
        .unwrap_or_default();
    (0..NODES).filter(|node| !down.contains(node)).all(|node| {
        !sim.is_crashed(node)
            && in_sync & (1 << node) != 0
            && sim.replicas[usize::from(node)]
                .partition_shard(namespace)
                .plane
                .partitions()
                .peek_by_ns(&namespace)
                .is_some_and(|partition| {
                    let consensus = partition.consensus();
                    consensus.status() == Status::Normal
                        && consensus.view() == lead.view
                        && consensus.commit_min() >= lead.commit_min
                        && consensus.commit_min() == consensus.commit_max()
                        && !consensus.has_untrusted_log()
                        && !consensus.is_storage_recovering()
                        && !consensus.is_transferring()
                        && !partition.requires_state_transfer()
                        && partition.repair().is_none()
                        && partition.transfer().is_none()
                        && !consensus.needs_superblock_persist()
                })
    })
}

/// The live primary of `namespace` in the highest normal view.
fn live_partition_primary(sim: &Simulator, namespace: IggyNamespace) -> Option<u8> {
    (0..NODES)
        .filter(|node| !sim.is_crashed(*node))
        .filter_map(|node| {
            let state = sim.partition_consensus_state(usize::from(node), namespace)?;
            (state.status == Status::Normal && state.is_primary).then_some((state.view, node))
        })
        .max()
        .map(|(_, node)| node)
}

fn check_prefix(
    node: u8,
    receipts: &[Receipt],
    held: &[(u64, String)],
    required: usize,
) -> Result<(), Violation> {
    let mut seen = BTreeSet::new();
    for (index, (offset, payload)) in held.iter().enumerate() {
        if !seen.insert(payload) {
            return Err(Violation::DuplicateSend {
                node,
                payload: payload.clone(),
            });
        }
        let Some(expected) = receipts.get(index) else {
            return Err(Violation::UnaccountedSend {
                node,
                payload: payload.clone(),
            });
        };
        if *offset != expected.offset {
            return Err(Violation::MovedSend {
                node,
                payload: payload.clone(),
                offset: *offset,
                expected: expected.offset,
            });
        }
        if *payload != expected.payload {
            return Err(Violation::UnaccountedSend {
                node,
                payload: payload.clone(),
            });
        }
    }
    if held.len() < required {
        return Err(Violation::LostSend {
            node,
            payload: receipts[held.len()].payload.clone(),
        });
    }
    Ok(())
}

#[test]
fn given_reordered_records_when_checking_receipts_should_reject_the_permutation() {
    let receipts: Vec<_> = (0..3)
        .map(|offset| Receipt {
            op: offset + 1,
            offset,
            payload: offset.to_string(),
        })
        .collect();
    let held = [1, 0, 2].map(|offset| (offset, offset.to_string()));
    assert!(matches!(
        check_prefix(0, &receipts, &held, 3),
        Err(Violation::MovedSend { .. })
    ));
}

fn producer_of(namespace: IggyNamespace, sequence: u32) -> BatchProducer {
    BatchProducer::new(PRODUCER_BASE + namespace.partition_id() as u64, 0, sequence)
        .expect("a producer within the field limits")
}

/// The offset of every message in a poll reply. One record that does not
/// decode fails the whole reply.
fn polled_offsets(reply: &Message<ReplyHeader>) -> Result<Vec<u64>, WireError> {
    PollMessagesResponse::decode(reply.body())?
        .messages
        .map(|message| message.map(|message| message.offset))
        .collect()
}

fn base_offset(reply: &Message<ReplyHeader>) -> Option<u64> {
    if reply.header().status != 0 {
        return None;
    }
    SendMessagesResponse::decode_from(reply.body())
        .ok()?
        .confirmations
        .first()
        .map(|confirmation| confirmation.base_offset)
}

fn step_until(sim: &mut Simulator, steps: usize, condition: impl Fn(&Simulator) -> bool) -> bool {
    for _ in 0..steps {
        if condition(sim) {
            return true;
        }
        sim.step();
    }
    condition(sim)
}
