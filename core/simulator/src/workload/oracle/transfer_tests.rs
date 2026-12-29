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

use std::path::{Path, PathBuf};

use bytes::{Buf, Bytes};
use consensus::{ConfigurationEpoch, GroupConfiguration, MetadataHandle, PartitionsHandle, Status};
use futures::executor::block_on;
use iggy_binary_protocol::{AckLevel, KIND_CONSUMER};
use journal::durable_storage::{DurableFile, DurableStorage, OpenMode};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::Streams;
use server_common::sharding::IggyNamespace;

use super::{
    assert_converged, partition_view_is_settled, settle_to_stable_view, state_checker,
    views_are_settled,
};
use crate::client::SimClient;
use crate::packet::ProcessId;
use crate::partition_repair_driver_tests::{
    file_cluster, partition_copy, step_until_committed, step_until_true,
};
use crate::tests::{checkpointing_sim, complete_metadata_op, submit_and_wait_for_reply};
use crate::workload::invariants::Invariants;
use crate::workload::options::{RestartLoss, WorkloadOptions};
use crate::workload::readback::PollReadback;
use crate::workload::{FaultInjector, Workload};
use crate::{FileBackedConfig, Simulator, disk_incarnation};

const SEED: u64 = 0x5EED_06A1;
const REPLICAS: u8 = 3;
const RECEIVER: u8 = REPLICAS - 1;
const CONSUMER: u32 = 7;
const TICKS: u32 = 4_000;

fn fixture() -> (Simulator, SimClient, IggyNamespace, PollReadback) {
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = file_cluster(
        SEED,
        REPLICAS,
        namespace,
        false,
        FileBackedConfig {
            messages_required_to_save: 1,
            ..FileBackedConfig::default()
        },
    );
    let mut readback = PollReadback::default();
    for payload in [b"message-0", b"message-1"] {
        let request = client.send_messages(namespace, &[Bytes::from_static(payload)]);
        let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, request.clone());
        assert_eq!(reply.header().status, 0);
        readback.note_acknowledged(&request, &reply);
    }
    let store =
        client.store_consumer_offset(namespace, KIND_CONSUMER, CONSUMER, 1, AckLevel::Quorum);
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, store);
    assert_eq!(reply.header().status, 0);
    assert!(step_until_committed(
        &mut sim,
        RECEIVER,
        namespace,
        reply.header().op,
        TICKS
    ));
    install_copy(&mut sim, namespace);
    let report = readback.assert_committed_data(&sim, &[namespace], SEED);
    assert_eq!(report.records, 2);
    (sim, client, namespace, readback)
}

fn install_copy(sim: &mut Simulator, namespace: IggyNamespace) {
    let completed = sim
        .transfer_history
        .partition_counts(namespace, RECEIVER)
        .nonempty_completions;
    sim.replica_crash(RECEIVER);
    sim.replica_restart_losing_partitions(RECEIVER, &[namespace]);
    assert!(
        step_until_true(sim, TICKS, |sim| {
            sim.transfer_history
                .partition_counts(namespace, RECEIVER)
                .nonempty_completions
                > completed
                && partition_view_is_settled(sim, namespace)
        }),
        "no successful install: {:?}",
        sim.transfer_history.partition(namespace, RECEIVER)
    );
}

fn replace_first_batch(sim: &Simulator, client: &SimClient, namespace: IggyNamespace) {
    let receiver = &sim.replicas[usize::from(RECEIVER)];
    let config = receiver
        .partition_shard(namespace)
        .plane
        .partitions()
        .config();
    let path = config.get_messages_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
        0,
    );
    // Replace the first batch with a valid one of the same size, leaving its prepare untouched.
    let replacement = client.send_messages(namespace, &[Bytes::from_static(b"changed-0")]);
    let mut body = replacement.body();
    let metadata_len = body.get_u32_le() as usize;
    block_on(async {
        let mut file = receiver
            .partition_storage
            .open(Path::new(&path), OpenMode::ReadWrite)
            .await
            .unwrap();
        file.write(0, body[metadata_len..].to_vec()).await.unwrap();
    });
}

#[test]
#[should_panic(expected = "different applied message data")]
fn given_an_installed_prefix_when_an_old_batch_changes_should_reject_equal_prepare_identities() {
    let (sim, client, namespace, mut readback) = fixture();
    replace_first_batch(&sim, &client, namespace);
    assert!(state_checker::assert_partition_prefixes_agree(&sim, &[namespace], SEED) > 0);
    readback.assert_committed_data(&sim, &[namespace], SEED);
}

#[test]
#[should_panic(expected = "lost acknowledged data")]
fn given_one_live_copy_when_its_prefix_changes_should_reject_it_without_a_poll() {
    let (mut sim, client, namespace, mut readback) = fixture();
    for peer in 0..RECEIVER {
        sim.replica_crash(peer);
    }
    replace_first_batch(&sim, &client, namespace);
    readback.assert_served_committed(&sim, SEED);
}

#[test]
#[should_panic(expected = "missing committed offset file")]
fn given_an_installed_offset_when_its_file_disappears_should_reject_the_copy() {
    let (sim, _, namespace, _) = fixture();
    let receiver = &sim.replicas[usize::from(RECEIVER)];
    let config = receiver
        .partition_shard(namespace)
        .plane
        .partitions()
        .config();
    let directory = config.get_consumer_offsets_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    block_on(
        receiver
            .partition_storage
            .remove_file(&Path::new(&directory).join(CONSUMER.to_string())),
    )
    .unwrap();
    assert!(state_checker::assert_applied_data_agrees(&sim, &[namespace], SEED).records > 0);
}

fn checkpoint(sim: &Simulator, namespace: IggyNamespace) -> PathBuf {
    let mut checkpoint = None;
    partition_copy(sim, RECEIVER, namespace)
        .check_simulated_receipts(|path| {
            checkpoint = Some(path.to_path_buf());
            sim.replicas[usize::from(RECEIVER)]
                .partition_storage
                .file_bytes(path)
        })
        .unwrap();
    checkpoint.expect("the transfer installed a receipt checkpoint")
}

#[test]
#[should_panic(expected = "receipt checkpoint identity mismatch")]
fn given_a_new_install_when_an_old_receipt_checkpoint_returns_should_reject_it() {
    let (mut sim, client, namespace, _) = fixture();
    let previous = checkpoint(&sim, namespace);
    let receipts = sim.replicas[usize::from(RECEIVER)]
        .partition_storage
        .file_bytes(&previous)
        .unwrap();
    let send = client.send_messages(namespace, &[Bytes::from_static(b"next")]);
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, send);
    assert_eq!(reply.header().status, 0);
    assert!(step_until_committed(
        &mut sim,
        RECEIVER,
        namespace,
        reply.header().op,
        TICKS
    ));
    install_copy(&mut sim, namespace);
    let current = checkpoint(&sim, namespace);
    assert_ne!(current, previous);
    block_on(async {
        let disk = &sim.replicas[usize::from(RECEIVER)].partition_storage;
        let mut file = disk.open(&current, OpenMode::Create).await.unwrap();
        file.write(0, receipts).await.unwrap();
    });
    assert!(state_checker::assert_applied_data_agrees(&sim, &[namespace], SEED).records > 0);
}

fn isolate_receiver(sim: &mut Simulator) {
    for peer in 0..RECEIVER {
        sim.network.set_link_filter(
            ProcessId::Replica(peer),
            ProcessId::Replica(RECEIVER),
            false,
        );
    }
}

#[test]
fn given_an_installed_target_when_the_tail_is_missing_should_keep_waiting() {
    let (mut sim, client, namespace, _) = fixture();
    isolate_receiver(&mut sim);
    let send = client.send_messages(namespace, &[Bytes::from_static(b"tail")]);
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, send);
    assert_eq!(reply.header().status, 0);
    assert!(
        partition_copy(&sim, RECEIVER, namespace)
            .consensus()
            .commit_min()
            < reply.header().op
    );
    assert!(!partition_view_is_settled(&sim, namespace));
    sim.network.heal();
    assert!(step_until_true(&mut sim, TICKS, |sim| {
        partition_view_is_settled(sim, namespace)
    }));
}

#[test]
fn given_a_restored_metadata_voter_when_it_misses_the_tail_should_wait_and_compare_its_state() {
    const STREAMS: u32 = 40;
    let (mut sim, client, _root) = checkpointing_sim(REPLICAS, SEED);
    sim.replica_crash(RECEIVER);
    for sequence in 0..STREAMS {
        let create = client.create_stream(&format!("checkpoint-{sequence}"));
        complete_metadata_op(&mut sim, &client, create);
    }
    let applied = |sim: &Simulator, node: u8| {
        sim.metadata_consensus(usize::from(node))
            .unwrap()
            .commit_min()
    };
    let head = applied(&sim, 0);
    sim.replica_restart_losing_metadata(RECEIVER);
    assert!(step_until_true(&mut sim, TICKS, |sim| {
        sim.transfer_history
            .metadata_counts(RECEIVER)
            .nonempty_completions
            > 0
            && applied(sim, RECEIVER) == head
    }));

    isolate_receiver(&mut sim);
    let tail = client.create_stream("metadata-tail");
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, tail);
    assert_eq!(reply.header().status, 0);
    assert!(step_until_true(&mut sim, TICKS, |sim| {
        (0..RECEIVER).all(|node| applied(sim, node) == reply.header().op)
    }));
    assert_eq!(applied(&sim, RECEIVER), head);
    assert_eq!(reply.header().op, head + 1);
    let mut workload = Workload::new(WorkloadOptions::new(SEED, REPLICAS, vec![]));
    for loss in [
        RestartLoss::None,
        RestartLoss::Metadata(1.0),
        RestartLoss::Partitions(1.0),
    ] {
        workload.options.restart_loss = loss;
        assert!(!views_are_settled(&sim, &workload), "restart loss {loss:?}");
    }

    sim.network.heal();
    assert!(settle_to_stable_view(
        &mut sim,
        &mut workload,
        u64::from(TICKS),
        &mut Invariants::new()
    ));
    assert_eq!(applied(&sim, RECEIVER), reply.header().op);
    assert_eq!(
        assert_converged(&sim, &mut workload).replicas_compared,
        usize::from(REPLICAS - 1)
    );
}

#[test]
fn given_a_recreated_topic_when_choosing_a_victim_should_count_only_current_voters() {
    const LIVE: [u8; 3] = [0, 1, RECEIVER];
    let namespace = IggyNamespace::new(1, 1, 0);
    let (mut sim, client) = file_cluster(
        SEED,
        REPLICAS,
        namespace,
        false,
        FileBackedConfig::default(),
    );
    let mut options = WorkloadOptions::new(SEED, REPLICAS, vec![namespace]);
    options.restart_loss = RestartLoss::Partitions(1.0);
    let eligible =
        |sim: &Simulator, victim| FaultInjector::preserves_history(sim, &options, &LIVE, victim);
    assert!(eligible(&sim, 1));
    let original = partition_copy(&sim, RECEIVER, namespace).created_revision();
    isolate_receiver(&mut sim);
    let stream = Streams::seeded_stream_name(namespace.stream_id());
    let topic = Streams::seeded_topic_name(namespace.stream_id(), namespace.topic_id());
    let delete = client.delete_topic(&stream, &topic);
    submit_and_wait_for_reply(&mut sim, client.client_id(), 0, delete);
    assert!(step_until_true(&mut sim, TICKS, |sim| {
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .is_none()
    }));
    assert!(eligible(&sim, 1), "a deleted group has no survivor floor");
    let create = client.create_topic(&stream, &topic, 1);
    let reply = submit_and_wait_for_reply(&mut sim, client.client_id(), 0, create);
    assert_eq!(reply.header().status, 0);
    assert!(step_until_true(&mut sim, TICKS, |sim| {
        (0..RECEIVER).all(|node| {
            sim.partition_consensus_state(usize::from(node), namespace)
                .is_some_and(|copy| {
                    copy.created_revision != original
                        && copy.status == Status::Normal
                        && !copy.recovering
                })
        })
    }));
    let stale = partition_copy(&sim, RECEIVER, namespace);
    assert_eq!(stale.created_revision(), original);
    assert!(!stale.history_deleted());
    assert_eq!(stale.consensus().status(), Status::Normal);
    assert!(eligible(&sim, RECEIVER));
    assert!(!eligible(&sim, 1));

    sim.network.heal();
    assert!(step_until_true(&mut sim, TICKS, |sim| eligible(sim, 1)));
    let voter = partition_copy(&sim, RECEIVER, namespace).consensus();
    let next = GroupConfiguration::new(
        ConfigurationEpoch::from(voter.configuration_epoch() + 1),
        voter.members(),
        &LIVE.map(disk_incarnation),
    )
    .unwrap();
    voter
        .enter_configuration_in_place(next, voter.view())
        .unwrap();
    assert_eq!(voter.status(), Status::Normal);
    assert!(!eligible(&sim, 1));
}
