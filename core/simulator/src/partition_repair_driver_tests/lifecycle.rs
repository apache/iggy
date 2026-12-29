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

use consensus::StateTransferStage;
use iggy_binary_protocol::StateChunkHeader;
use metadata::stm::stream::Streams;

use super::*;
use crate::storage::StoragePhase;

#[test]
fn given_a_held_chunk_when_the_topic_is_recreated_should_reject_the_deleted_incarnation() {
    thread_local! {
        static HELD: RefCell<Option<Packet>> = const { RefCell::new(None) };
    }
    fn hold_chunk(packet: &Packet) -> bool {
        if packet.message.header().command != Command::StateChunk {
            return false;
        }
        HELD.with_borrow_mut(|held| {
            held.get_or_insert_with(|| packet.clone());
        });
        true
    }

    let (mut sim, client) = cluster(0x5EED_1C01);
    let namespace = IggyNamespace::new(1, 1, 0);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let deleted = send_one(&mut sim, &client, namespace, Bytes::from("old"), None);
    let old = partition_copy(&sim, 0, namespace).created_revision();
    sim.replica_crash(LAGGING);
    for peer in 0..LAGGING {
        hook_link(&mut sim, peer, LAGGING, hold_chunk);
    }
    sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |_| {
        HELD.with_borrow(Option::is_some)
    }));
    let copy = partition_copy(&sim, LAGGING, namespace);
    assert!(copy.requires_state_transfer());
    assert!(copy.transfer().unwrap().target_accepted);

    let stream = Streams::seeded_stream_name(namespace.stream_id());
    let topic = Streams::seeded_topic_name(namespace.stream_id(), namespace.topic_id());
    tests::complete_metadata_op(&mut sim, &client, client.delete_topic(&stream, &topic));
    assert!(partition_copy(&sim, 0, namespace).history_deleted());
    tests::complete_metadata_op(&mut sim, &client, client.create_topic(&stream, &topic, 1));
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.incarnation_settled(0, &[namespace])
    }));
    let receiver = usize::from(LAGGING);
    let replacement = partition_copy(&sim, LAGGING, namespace).created_revision();
    assert_ne!(replacement, old);
    let owner = sim.replicas[receiver].partition_shard(namespace);
    assert_eq!(owner.plane.partitions().transfers_inflight(), 0);
    assert_eq!(
        owner
            .metrics()
            .partition_incarnation_mismatch_value(Command::StateChunk),
        0
    );
    for peer in 0..LAGGING {
        *sim.network
            .link_drop_packet_fn(ProcessId::Replica(peer), ProcessId::Replica(LAGGING)) = None;
    }
    let held = HELD.take().unwrap();
    let header: &StateChunkHeader =
        bytemuck::checked::from_bytes(&held.message.as_slice()[..size_of::<StateChunkHeader>()]);
    assert_eq!(header.partition_incarnation, old);
    sim.network
        .submit_link(held.from, held.to, held.message, held.link);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.replicas[receiver]
            .partition_shard(namespace)
            .metrics()
            .partition_incarnation_mismatch_value(Command::StateChunk)
            == 1
    }));
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, LAGGING),
        TransferCounts::default()
    );
    assert_receiver_messages(&mut sim, namespace, &[]);

    sim.discover_partition_contexts(&client);
    let new = send_one(&mut sim, &client, namespace, Bytes::from("new"), None);
    assert_eq!(new.offset, deleted.offset);
    sim.replica_crash(LAGGING);
    sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
    let installed = wait_for_install(&mut sim, namespace);
    assert_eq!(installed.created_revision, replacement);
    assert_eq!(installed.applied_op, Some(new.op));
    assert_receiver_messages(&mut sim, namespace, &[new]);
}

#[test]
fn given_concurrent_transfers_when_metadata_installs_should_keep_the_owner_shard_fenced() {
    const SHARDS: u16 = 2;
    const JOURNAL_SLOTS: usize = 80;
    const STREAMS: u32 = 40;
    let root = tempfile::tempdir().unwrap();
    let mut sim = Simulator::with_file_backed_storage(
        usize::from(CLUSTER_REPLICAS),
        SHARDS,
        std::iter::once(CLIENT_ID),
        cluster_network(0x5EED_1C02, CLUSTER_REPLICAS),
        false,
        Some(root.path()),
        FileBackedConfig::default(),
    );
    sim.set_metadata_journal_slots(JOURNAL_SLOTS);
    let client = SimClient::new(CLIENT_ID);
    let namespace = IggyNamespace::new(1, 1, 1);
    sim.init_partition(namespace);
    sim.register_client_with_primary(&client);
    let sent = send_one(&mut sim, &client, namespace, Bytes::from("durable"), None);
    let receiver = usize::from(LAGGING);
    let stale = sim.metadata_consensus(receiver).unwrap().commit_min();
    sim.replica_crash(LAGGING);
    for sequence in 0..STREAMS {
        let request = client.create_stream(&format!("wl-lifecycle-{sequence}"));
        let reply = tests::submit_and_wait_for_reply(&mut sim, CLIENT_ID, 0, request);
        assert_eq!(reply.header().status, 0);
    }
    let head = sim.metadata_consensus(0).unwrap().commit_min();
    assert!(sim.replicas[0].metadata_journal.snapshot_op() > stale);
    sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
    sim.metadata_storage_faults(LAGGING).pause_next(
        StorageOperation::DirectorySync,
        StoragePhase::BeforeCompletion,
    );
    sim.storage_faults(LAGGING)
        .pause_next(StorageOperation::FileSync, StoragePhase::BeforeCompletion);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.metadata_storage_faults(LAGGING).is_paused() && sim.storage_faults(LAGGING).is_paused()
    }));
    assert_eq!(
        sim.metadata_consensus(receiver)
            .unwrap()
            .state_transfer_stage(),
        StateTransferStage::Installing
    );
    let copy = partition_copy(&sim, LAGGING, namespace);
    let active = copy.transfer().unwrap();
    assert!(active.spill.is_some());
    let nonce = active.nonce;
    let revision = copy.created_revision();
    assert_owner(&sim, namespace, true);
    sim.metadata_storage_faults(LAGGING).resume();
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        let metadata = sim.metadata_consensus(receiver).unwrap();
        metadata.status() == Status::Normal
            && !metadata.is_transferring()
            && metadata.commit_min() >= head
            && sim.incarnation_settled(head, &[namespace])
    }));
    assert_eq!(
        sim.transfer_history
            .metadata_counts(LAGGING)
            .nonempty_completions,
        1
    );
    assert!(partition_copy(&sim, LAGGING, namespace).requires_state_transfer());
    assert_eq!(
        sim.transfer_history.partition_counts(namespace, LAGGING),
        TransferCounts::default()
    );
    sim.storage_faults(LAGGING).resume();
    let installed = wait_for_install(&mut sim, namespace);
    assert_eq!(installed.session, nonce);
    assert_eq!(installed.created_revision, revision);
    assert_eq!(installed.applied_op, Some(sent.op));
    assert_owner(&sim, namespace, false);
    assert_receiver_messages(&mut sim, namespace, &[sent]);
}

fn assert_owner(sim: &Simulator, namespace: IggyNamespace, in_flight: bool) {
    let node = &sim.replicas[usize::from(LAGGING)];
    let owner = node.partition_shard(namespace).id;
    assert_ne!(owner, 0);
    for shard in &node.shards {
        let partitions = shard.plane.partitions();
        assert_eq!(partitions.contains(&namespace), shard.id == owner);
        assert_eq!(
            partitions.transfers_inflight(),
            usize::from(in_flight && shard.id == owner)
        );
    }
}
