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

//! Guardrails preventing a short tiered replica from committing a truncation
//! that deletes intact messages on peer replicas.

use std::path::Path;
use std::time::Duration;

use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::{Operation, WireEncode, WireIdentifier, WireName};
use iggy_common::{
    IggyByteSize, IggyExpiry, IggyTimestamp, MIN_TOPIC_SEGMENT_SIZE, TopicCreateOptions,
    TopicUpdateOptions,
};

use super::tiered::{OWNER, TAIL_OFFSET, tiered_cluster};
use super::transfer::{grant_primary, wait_for_primary};
use super::*;
use crate::bucket::{BucketFaults, SimBucket};
use crate::geo::SimGeo;
use crate::stale_prepare_commit_tests::polled;

const SEED_ENABLE: u64 = 0x5EED_1671;

fn metadata_deleted_up_to(sim: &Simulator, replica: u8, namespace: IggyNamespace) -> u64 {
    sim.replicas[usize::from(replica)].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .and_then(|topic| topic.partitions.get(namespace.partition_id()))
                .map_or(0, |partition| partition.deleted_up_to_offset)
        })
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end damaged tiered leader transfer and trim-guard scenario"
)]
#[test]
fn given_damaged_tiered_leader_sending_transfer_when_receiver_leads_should_withhold_trim_point() {
    let (mut sim, client, namespace, bucket) = tiered_cluster(DiskIo::Buffered);
    bucket.set_down(true);

    let half = usize::try_from(MIN_TOPIC_SEGMENT_SIZE / 2).unwrap();
    let sent = [
        Bytes::from(vec![b'a'; half]),
        Bytes::from(vec![b'b'; half]),
        Bytes::from_static(b"active-tail"),
    ]
    .map(|payload| send_one(&mut sim, &client, namespace, payload, None));
    let last_op = sent[2].op;
    tests::wait_for_checkpoints(&mut sim, namespace, last_op);

    // Replica A = 0, C = 1, B = 2 (LAGGING).
    // Crash A, remove remote.chain + first segment, restart A -> A withholds trim point 1.
    sim.replica_crash(0);
    let replica_a = &sim.replicas[0];
    let dir_a = replica_a.partition_path(namespace);
    let config_a = replica_a
        .partition_shard(namespace)
        .plane
        .partitions()
        .config();
    let chain_a = format!("{dir_a}/remote.chain");
    let log0_a = config_a.get_messages_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
        0,
    );
    let idx0_a = config_a.get_index_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
        0,
    );
    block_on(async {
        let _: std::io::Result<()> = replica_a
            .partition_storage
            .remove_file(Path::new(&chain_a))
            .await;
        replica_a
            .partition_storage
            .remove_file(Path::new(&log0_a))
            .await
            .unwrap();
        replica_a
            .partition_storage
            .remove_file(Path::new(&idx0_a))
            .await
            .unwrap();
        replica_a
            .partition_storage
            .sync_directory(Path::new(&dir_a))
            .await
            .unwrap();
    });
    bucket.set_down(false);
    sim.replica_restart(0);
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_incarnation(0, namespace).is_some()
        }),
        "damaged replica A did not mount"
    );
    assert_eq!(
        partition_copy(&sim, 0, namespace).withheld_trim_point(),
        Some(TAIL_OFFSET - 1),
        "damaged replica A must withhold its trim point on restart"
    );

    // Wait for replica A to finish joining Normal before transferring leadership to it.
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            sim.partition_consensus_state(0, namespace)
                .is_some_and(|state| state.status == Status::Normal && state.ready_voter)
        }),
        "damaged replica A did not rejoin Normal"
    );

    // Make A primary.
    grant_primary(&sim, namespace, 0);
    wait_for_primary(&mut sim, namespace, 0, last_op);

    // Crash C (1) losing its partition files and let it install from A.
    sim.replica_crash(1);
    sim.replica_restart_losing_partitions(1, &[namespace]);
    let installed = wait_for_install_on(&mut sim, namespace, 1);
    assert_eq!(installed.donor, 0);

    // Make C primary and trigger an upload pass.
    grant_primary(&sim, namespace, 1);
    wait_for_primary(&mut sim, namespace, 1, last_op);
    let epoch = partition_copy(&sim, 1, namespace).created_revision();
    let now = IggyTimestamp::now();
    assert!(
        sim.replicas[1]
            .partition_shard(namespace)
            .request_upload_passes(&[(namespace, epoch, None)], now)
    );
    for _ in 0..4_000 {
        sim.step();
    }

    let deleted = metadata_deleted_up_to(&sim, 1, namespace);
    if deleted > 0 {
        for replica in 0..CLUSTER_REPLICAS {
            sim.replicas[usize::from(replica)]
                .partition_shard(namespace)
                .request_truncate_partition(namespace, epoch, deleted);
        }
        for _ in 0..4_000 {
            sim.step();
        }
    }

    assert_eq!(
        partition_copy(&sim, 1, namespace).withheld_trim_point(),
        Some(TAIL_OFFSET - 1),
        "receiver C must withhold its trim point instead of committing truncation"
    );
    assert_receiver_messages(&mut sim, namespace, &sent);
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end ordinary-to-tiered upgrade trim-guard scenario"
)]
#[test]
fn given_short_ordinary_leader_when_enabling_tiering_should_not_delete_peer_messages() {
    const STREAM: &str = "enable_tier";
    const TOPIC: &str = "ordinary";
    let mut config = FileBackedConfig::default();
    config.partition.disk_io = DiskIo::Buffered;
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(SEED_ENABLE, CLUSTER_REPLICAS),
        true,
        config,
    );
    let bucket = SimBucket::new(OWNER, SEED_ENABLE, BucketFaults::default());
    sim.enable_geo(SimGeo::new("origin", OWNER, bucket));
    let client = SimClient::new(CLIENT_ID);
    sim.shell_login(&client);
    tests::complete_metadata_op(&mut sim, &client, client.create_stream(STREAM));
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .tiered_storage_cluster_ready()
    }));
    let create = CreateTopicRequest {
        stream_id: WireIdentifier::named(STREAM).unwrap(),
        name: WireName::new(TOPIC).unwrap(),
        partitions_count: 1,
        options: TopicCreateOptions {
            segment_size: Some(IggyByteSize::new(MIN_TOPIC_SEGMENT_SIZE)),
            messages_required_to_save: Some(1),
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            tiered_storage: Some(false),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap(),
    };
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.build_request(Operation::CreateTopic, &create.to_bytes()),
    );
    sim.discover_partition_contexts(&client);
    let namespace = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .namespace_from_partition(&create.stream_id, &WireIdentifier::named(TOPIC).unwrap(), 0)
        .unwrap();
    sim.init_partition(namespace);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.primary_index(namespace).is_some()
    }));

    let half = usize::try_from(MIN_TOPIC_SEGMENT_SIZE / 2).unwrap();
    let sent = [
        Bytes::from(vec![b'a'; half]),
        Bytes::from(vec![b'b'; half]),
        Bytes::from_static(b"active-tail"),
    ]
    .map(|payload| send_one(&mut sim, &client, namespace, payload, None));
    let last_op = sent[2].op;
    tests::wait_for_checkpoints(&mut sim, namespace, last_op);

    let primary = sim.primary_index(namespace).unwrap();
    let epoch = partition_copy(&sim, primary, namespace).created_revision();
    // Clean only on the leader so its log starts at offset 2 while peers still hold 0..=2.
    assert!(
        sim.replicas[usize::from(primary)]
            .partition_shard(namespace)
            .request_clean_partition(
                namespace,
                IggyTimestamp::from(0),
                IggyExpiry::NeverExpire,
                Some(0)
            )
    );
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, primary, namespace).log.segments()[0].start_offset == TAIL_OFFSET
    }));

    // Enable tiered_storage via UpdateTopic and refresh topic options on all replicas.
    let update = TopicUpdateOptions {
        tiered_storage: Some(true),
        ..TopicUpdateOptions::default()
    };
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.update_topic(STREAM, TOPIC, &update),
    );
    for replica in 0..CLUSTER_REPLICAS {
        sim.replicas[usize::from(replica)]
            .partition_shard(namespace)
            .enqueue_reconcile_op(shard::ReconcileOp::RefreshTopicOptions { namespace, epoch });
    }
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| partition_copy(sim, replica, namespace).is_tiered())
    }));

    // Trigger upload passes on the leader and apply any committed truncation to every replica.
    let now = IggyTimestamp::now();
    assert!(
        sim.replicas[usize::from(primary)]
            .partition_shard(namespace)
            .request_upload_passes(&[(namespace, epoch, None)], now)
    );
    for _ in 0..4_000 {
        sim.step();
    }
    let deleted = metadata_deleted_up_to(&sim, primary, namespace);
    if deleted > 0 {
        for replica in 0..CLUSTER_REPLICAS {
            sim.replicas[usize::from(replica)]
                .partition_shard(namespace)
                .request_truncate_partition(namespace, epoch, deleted);
        }
        for _ in 0..4_000 {
            sim.step();
        }
    }

    for peer in (0..CLUSTER_REPLICAS).filter(|&replica| replica != primary) {
        let msgs = polled(&mut sim, peer, namespace);
        assert_eq!(
            msgs.len(),
            3,
            "enabling tiering on a short leader deleted intact messages on peer {peer}: offsets {:?}",
            msgs.iter().map(|(offset, _)| *offset).collect::<Vec<_>>()
        );
    }
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end slow remote preflight and primary failover scenario"
)]
#[test]
fn given_slow_remote_replacement_check_when_primary_crashes_should_elect_new_primary_and_serve() {
    let mut config = FileBackedConfig::default();
    config.partition.disk_io = DiskIo::Buffered;
    config.partition.evicted_ring_capacity = 1;
    config.partition.repair_memory_bytes_max = IggyByteSize::from(1u64);
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(0x5EED_1694, CLUSTER_REPLICAS),
        true,
        config,
    );
    let bucket = SimBucket::new(OWNER, 0x5EED_1694, BucketFaults::default());
    sim.enable_geo(SimGeo::new("origin", OWNER, bucket.clone()));
    let client = SimClient::new(CLIENT_ID);
    sim.shell_login(&client);
    tests::complete_metadata_op(&mut sim, &client, client.create_stream("slow_check"));
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .tiered_storage_cluster_ready()
    }));
    let create = CreateTopicRequest {
        stream_id: WireIdentifier::named("slow_check").unwrap(),
        name: WireName::new("topic").unwrap(),
        partitions_count: 1,
        options: TopicCreateOptions {
            segment_size: Some(IggyByteSize::new(MIN_TOPIC_SEGMENT_SIZE)),
            messages_required_to_save: Some(1),
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            tiered_storage: Some(true),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap(),
    };
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.build_request(Operation::CreateTopic, &create.to_bytes()),
    );
    sim.discover_partition_contexts(&client);
    let namespace = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .namespace_from_partition(
            &create.stream_id,
            &WireIdentifier::named("topic").unwrap(),
            0,
        )
        .unwrap();
    sim.init_partition(namespace);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| partition_copy(sim, replica, namespace).is_tiered())
    }));

    // Commit one full segment on all 3 replicas so LAGGING (2) holds local segment 0.
    let half = usize::try_from(MIN_TOPIC_SEGMENT_SIZE / 2).unwrap();
    let mut sent = Vec::new();
    sent.push(send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'a'; half]),
        None,
    ));
    sent.push(send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'b'; half]),
        None,
    ));
    let seg0_op = sent.last().unwrap().op;
    for replica in 0..CLUSTER_REPLICAS {
        assert!(step_until_committed(
            &mut sim,
            replica,
            namespace,
            seg0_op,
            SETUP_TOTAL_STEPS
        ));
    }

    // Isolate LAGGING (2) while 0 and 1 upload segment 0 and advance past the repair ring.
    crate::stale_prepare_commit_tests::isolate(&mut sim, LAGGING, true);
    for index in 0..4u8 {
        sent.push(send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from(vec![b'c' + index; half]),
            None,
        ));
    }
    let primary = sim.primary_index(namespace).unwrap();
    assert_ne!(primary, LAGGING);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, primary, namespace)
            .tiered_floor()
            .is_some()
    }));

    // Reconnect LAGGING (2) so the donor builds its offer without delay, then
    // hold every bucket call for 3 simulated seconds once LAGGING accepts the
    // offer: long enough to outlast primary failover and reads, while staying
    // within the per-object validation timeout so post-election revalidation
    // completes under the same transfer nonce.
    let accesses_before = bucket.accesses().len();
    crate::stale_prepare_commit_tests::isolate(&mut sim, LAGGING, false);
    assert!(
        step_until_true(&mut sim, 20_000, |sim| {
            partition_copy(sim, LAGGING, namespace)
                .transfer()
                .is_some_and(|session| session.target_accepted)
        }),
        "lagging replica did not accept transfer offer"
    );
    bucket.set_faults(BucketFaults {
        latency_min: Duration::from_secs(3),
        latency_max: Duration::from_secs(3),
        ..BucketFaults::default()
    });

    // Wait until LAGGING starts reading the stored segment for remote preflight.
    assert!(
        step_until_true(&mut sim, 20_000, |sim| {
            partition_copy(sim, LAGGING, namespace).transfer_remote_preflight_pending()
                && bucket.accesses().len() > accesses_before
        }),
        "lagging replica did not start remote replacement preflight"
    );
    let initial_session = partition_copy(&sim, LAGGING, namespace)
        .transfer()
        .expect("lagging replica should hold an active transfer session");
    let initial_nonce = initial_session.nonce;
    let pulled_before = initial_session.pulled_len;

    // Crash the primary and keep it down so the remaining non-lagging voter
    // MUST obtain LAGGING's vote while the remote validation answer is held.
    let other_voter = (0..CLUSTER_REPLICAS)
        .find(|&replica| replica != primary && replica != LAGGING)
        .expect("other voter");
    sim.replica_crash(primary);

    // The remaining voter must win election (with LAGGING's vote) and serve
    // every acknowledged message with exact payloads while validation is held.
    assert!(
        step_until_true(&mut sim, 20_000, |sim| {
            sim.partition_consensus_state(usize::from(other_voter), namespace)
                .is_some_and(|state| state.status == Status::Normal && state.is_primary)
        }),
        "partition must elect {other_voter} with LAGGING's vote while remote validation is held"
    );
    let msgs = polled(&mut sim, other_voter, namespace);
    let expected_payloads: Vec<String> = (*b"abcdef")
        .into_iter()
        .map(|byte| String::from_utf8(vec![byte; half]).unwrap())
        .collect();
    let actual_payloads: Vec<String> = msgs.into_iter().map(|(_, body)| body).collect();
    assert_eq!(
        actual_payloads, expected_payloads,
        "new primary must serve every exact acknowledged message while lagging validation is held"
    );

    // View change must revalidate in place without abandoning the transfer or
    // re-pulling artifacts under a new nonce.
    let post_election = partition_copy(&sim, LAGGING, namespace)
        .transfer()
        .expect("view change must keep the pulled transfer session instead of abandoning it");
    assert_eq!(
        post_election.nonce, initial_nonce,
        "view change must preserve the transfer session nonce"
    );
    assert_eq!(
        post_election.pulled_len, pulled_before,
        "view change must not pull additional transfer bytes"
    );

    bucket.set_faults(BucketFaults::default());
    let target_op = sent.last().unwrap().op;
    assert!(
        step_until_true(&mut sim, 40_000, |sim| {
            let copy = partition_copy(sim, LAGGING, namespace);
            if let Some(session) = copy.transfer() {
                assert_eq!(
                    session.nonce, initial_nonce,
                    "lagging replica must install under the original transfer nonce after view change"
                );
                assert_eq!(
                    session.pulled_len, pulled_before,
                    "lagging replica must not pull transfer bytes again after view change"
                );
            }
            copy.transfer().is_none()
                && !copy.requires_state_transfer()
                && !copy.read_history_is_changing()
                && sim
                    .partition_consensus_state(usize::from(LAGGING), namespace)
                    .is_some_and(|state| {
                        state.status == Status::Normal && state.commit_min >= target_op
                    })
        }),
        "lagging replica did not finish revalidating and installing after bucket latency cleared"
    );
    let lagging_payloads: Vec<String> = polled(&mut sim, LAGGING, namespace)
        .into_iter()
        .map(|(_, body)| body)
        .collect();
    assert_eq!(
        lagging_payloads, expected_payloads,
        "lagging replica must serve every exact acknowledged message after install"
    );
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end live tiering enablement, transfer, and promotion trim-guard test"
)]
#[test]
fn given_live_tiering_enablement_and_short_chain_transfer_when_receiver_leads_should_withhold_trim_point()
 {
    let mut config = FileBackedConfig {
        messages_required_to_save: 1,
        ..FileBackedConfig::default()
    };
    config.partition.evicted_ring_capacity = 1;
    config.partition.repair_memory_bytes_max = IggyByteSize::from(1u64);
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(0x5EED_1699, CLUSTER_REPLICAS),
        true,
        config,
    );
    let bucket = SimBucket::new(OWNER, 0x5EED_1699, BucketFaults::default());
    sim.enable_geo(SimGeo::new("origin", OWNER, bucket.clone()));
    let client = SimClient::new(CLIENT_ID);
    sim.shell_login(&client);
    tests::complete_metadata_op(&mut sim, &client, client.create_stream("live_transfer"));
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .tiered_storage_cluster_ready()
    }));
    let create = CreateTopicRequest {
        stream_id: WireIdentifier::named("live_transfer").unwrap(),
        name: WireName::new("topic").unwrap(),
        partitions_count: 1,
        options: TopicCreateOptions {
            segment_size: Some(IggyByteSize::new(MIN_TOPIC_SEGMENT_SIZE)),
            messages_required_to_save: Some(1),
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            tiered_storage: Some(false),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap(),
    };
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.build_request(Operation::CreateTopic, &create.to_bytes()),
    );
    sim.discover_partition_contexts(&client);
    let namespace = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .namespace_from_partition(
            &create.stream_id,
            &WireIdentifier::named("topic").unwrap(),
            0,
        )
        .unwrap();
    sim.init_partition(namespace);

    let half = usize::try_from(MIN_TOPIC_SEGMENT_SIZE / 2).unwrap();
    let seg0_a = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'a'; half]),
        None,
    );
    let seg0_b = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'b'; half]),
        None,
    );
    let seg1 = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'c'; half]),
        None,
    );
    for replica in 0..CLUSTER_REPLICAS {
        assert!(step_until_committed(
            &mut sim,
            replica,
            namespace,
            seg1.op,
            SETUP_TOTAL_STEPS
        ));
    }
    tests::wait_for_checkpoints(&mut sim, namespace, seg1.op);

    // Trim segment 0 on replica 0 only via local retention before enabling
    // tiering live, while replicas 1 and 2 keep intact segment 0.
    assert!(
        sim.replicas[0]
            .partition_shard(namespace)
            .request_clean_partition(
                namespace,
                IggyTimestamp::from(0),
                IggyExpiry::NeverExpire,
                Some(0),
            )
    );
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, 0, namespace).log.segments()[0].start_offset == seg1.offset
    }));

    // Enable tiering live on the existing topic (so runtime_options.tiered_storage
    // started false on every mounted partition).
    bucket.set_down(true);
    let epoch = partition_copy(&sim, 0, namespace).created_revision();
    let update = TopicUpdateOptions {
        tiered_storage: Some(true),
        ..TopicUpdateOptions::default()
    };
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.update_topic("live_transfer", "topic", &update),
    );
    for replica in 0..CLUSTER_REPLICAS {
        sim.replicas[usize::from(replica)]
            .partition_shard(namespace)
            .enqueue_reconcile_op(shard::ReconcileOp::RefreshTopicOptions { namespace, epoch });
    }
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| partition_copy(sim, replica, namespace).is_tiered())
    }));
    assert!(
        partition_copy(&sim, 0, namespace)
            .withheld_trim_point()
            .is_some()
    );

    // Promote replica 0 as primary and isolate LAGGING (2) WITHOUT restarting
    // it so its mounted `runtime_options.tiered_storage` stays `false` while 0
    // and 1 advance past the repair window. When LAGGING reconnects it must
    // install replica 0's short chain via state transfer.
    grant_primary(&sim, namespace, 0);
    wait_for_primary(&mut sim, namespace, 0, seg1.op);
    crate::stale_prepare_commit_tests::isolate(&mut sim, LAGGING, true);
    let mut head = seg1.op;
    for byte in *b"defg" {
        let extra = send_one(
            &mut sim,
            &client,
            namespace,
            Bytes::from(vec![byte; half]),
            None,
        );
        head = extra.op;
    }
    for replica in [0, 1] {
        assert!(step_until_committed(
            &mut sim,
            replica,
            namespace,
            head,
            SETUP_TOTAL_STEPS
        ));
    }
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        [0, 1].into_iter().all(|replica| {
            partition_copy(sim, replica, namespace).simulated_checkpoint_op() >= head
        })
    }));
    crate::stale_prepare_commit_tests::isolate(&mut sim, LAGGING, false);
    let installed = wait_for_install_on(&mut sim, namespace, LAGGING);
    assert_eq!(installed.donor, 0);

    // After installing replica 0's short chain following live tiering enablement,
    // LAGGING must STILL withhold its trim point and must NOT delete replica 1's
    // intact messages upon promotion.
    assert!(
        partition_copy(&sim, LAGGING, namespace)
            .withheld_trim_point()
            .is_some(),
        "LAGGING cleared withheld trim point after transfer following live tiering enablement"
    );
    assert!(step_until_committed(
        &mut sim,
        LAGGING,
        namespace,
        head,
        SETUP_TOTAL_STEPS
    ));
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.partition_consensus_state(usize::from(LAGGING), namespace)
            .is_some_and(|state| state.status == Status::Normal && state.ready_voter)
    }));
    // Retry the primary handoff grant until LAGGING's post-isolation probation clears.
    assert!(
        (0..20).any(|_| {
            if sim.primary_index(namespace) == Some(LAGGING) {
                return true;
            }
            grant_primary(&sim, namespace, LAGGING);
            step_until_true(&mut sim, 2_000, |sim| {
                sim.primary_index(namespace) == Some(LAGGING)
            })
        }),
        "LAGGING never became primary after short-chain install"
    );
    wait_for_primary(&mut sim, namespace, LAGGING, head);
    bucket.set_down(false);
    let now = IggyTimestamp::now();
    let _: bool = sim.replicas[usize::from(LAGGING)]
        .partition_shard(namespace)
        .request_upload_passes(&[(namespace, epoch, None)], now);
    for _ in 0..4_000 {
        sim.step();
    }
    assert_eq!(
        metadata_deleted_up_to(&sim, 1, namespace),
        0,
        "promoted receiver committed a truncation over intact peer messages"
    );
    let intact = polled(&mut sim, 1, namespace);
    assert_eq!(intact[0].0, seg0_a.offset);
    assert_eq!(intact[1].0, seg0_b.offset);
}

#[expect(
    clippy::too_many_lines,
    reason = "end-to-end healthy all-voters-trimmed pre-tiering retention convergence test"
)]
#[test]
fn given_all_voters_trimmed_before_tiering_when_tiering_starts_should_commit_watermark_and_upload()
{
    let config = FileBackedConfig {
        messages_required_to_save: 1,
        ..FileBackedConfig::default()
    };
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(0x5EED_1700, CLUSTER_REPLICAS),
        true,
        config,
    );
    let bucket = SimBucket::new(OWNER, 0x5EED_1700, BucketFaults::default());
    sim.enable_geo(SimGeo::new("origin", OWNER, bucket));
    let client = SimClient::new(CLIENT_ID);
    sim.shell_login(&client);
    tests::complete_metadata_op(&mut sim, &client, client.create_stream("healthy_trim"));
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        sim.replicas[0].shards[0]
            .plane
            .metadata()
            .tiered_storage_cluster_ready()
    }));
    let create = CreateTopicRequest {
        stream_id: WireIdentifier::named("healthy_trim").unwrap(),
        name: WireName::new("topic").unwrap(),
        partitions_count: 1,
        options: TopicCreateOptions {
            segment_size: Some(IggyByteSize::new(MIN_TOPIC_SEGMENT_SIZE)),
            messages_required_to_save: Some(1),
            durability: Durability::Persisted,
            consumer_offset_durability: Durability::Persisted,
            tiered_storage: Some(false),
            ..TopicCreateOptions::default()
        }
        .to_wire()
        .unwrap(),
    };
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.build_request(Operation::CreateTopic, &create.to_bytes()),
    );
    sim.discover_partition_contexts(&client);
    let namespace = sim.replicas[0].shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .namespace_from_partition(
            &create.stream_id,
            &WireIdentifier::named("topic").unwrap(),
            0,
        )
        .unwrap();
    sim.init_partition(namespace);

    let half = usize::try_from(MIN_TOPIC_SEGMENT_SIZE / 2).unwrap();
    let _: Acknowledged = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'a'; half]),
        None,
    );
    let _: Acknowledged = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'b'; half]),
        None,
    );
    let seg1_a = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'c'; half]),
        None,
    );
    let seg1_b = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'd'; half]),
        None,
    );
    let seg2 = send_one(
        &mut sim,
        &client,
        namespace,
        Bytes::from(vec![b'e'; half]),
        None,
    );
    for replica in 0..CLUSTER_REPLICAS {
        assert!(step_until_committed(
            &mut sim,
            replica,
            namespace,
            seg2.op,
            SETUP_TOTAL_STEPS
        ));
    }
    tests::wait_for_checkpoints(&mut sim, namespace, seg2.op);

    // All three voters trim segment 0 locally BEFORE metadata commits a common
    // delete_watermark, then tiering is enabled immediately.
    let epoch = partition_copy(&sim, 0, namespace).created_revision();
    for replica in 0..CLUSTER_REPLICAS {
        assert!(
            sim.replicas[usize::from(replica)]
                .partition_shard(namespace)
                .request_clean_partition(
                    namespace,
                    IggyTimestamp::from(0),
                    IggyExpiry::NeverExpire,
                    Some(MIN_TOPIC_SEGMENT_SIZE * 2),
                )
        );
    }
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| {
            partition_copy(sim, replica, namespace).log.segments()[0].start_offset >= seg1_a.offset
        })
    }));
    assert_eq!(
        metadata_deleted_up_to(&sim, 0, namespace),
        0,
        "metadata must not have committed the common delete_watermark yet"
    );

    let update = TopicUpdateOptions {
        tiered_storage: Some(true),
        ..TopicUpdateOptions::default()
    };
    tests::complete_metadata_op(
        &mut sim,
        &client,
        client.update_topic("healthy_trim", "topic", &update),
    );
    for replica in 0..CLUSTER_REPLICAS {
        sim.replicas[usize::from(replica)]
            .partition_shard(namespace)
            .enqueue_reconcile_op(shard::ReconcileOp::RefreshTopicOptions { namespace, epoch });
    }
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        (0..CLUSTER_REPLICAS).all(|replica| partition_copy(sim, replica, namespace).is_tiered())
    }));

    // Drive cleaner retention-start reports and timed upload passes across all
    // voters; voters must repeat their verified pre-tiering retention start
    // until metadata commits the common watermark and uploads proceed.
    let expected_watermark = seg1_a.offset.saturating_sub(1);
    let mut uploaded = false;
    for round in 0..20u64 {
        for replica in 0..CLUSTER_REPLICAS {
            let shard = sim.replicas[usize::from(replica)].partition_shard(namespace);
            let _: bool = shard.report_unretained_start(namespace);
        }
        let deleted = metadata_deleted_up_to(&sim, 0, namespace);
        let committed_up_to = (deleted > 0).then_some(deleted);
        let now = IggyTimestamp::from(1_000_000 + round * 1_000_000);
        for replica in 0..CLUSTER_REPLICAS {
            let _: bool = sim.replicas[usize::from(replica)]
                .partition_shard(namespace)
                .request_upload_passes(&[(namespace, epoch, committed_up_to)], now);
        }
        for _ in 0..1_000 {
            sim.step();
        }
        let primary = sim.primary_index(namespace).unwrap_or(0);
        if metadata_deleted_up_to(&sim, primary, namespace) >= expected_watermark
            && partition_copy(&sim, primary, namespace)
                .tiered_floor()
                .is_some_and(|floor| floor >= seg1_b.offset)
        {
            uploaded = true;
            break;
        }
    }
    assert!(
        uploaded,
        "healthy all-voters-trimmed partition stayed permanently blocked from uploading: \
         deleted_up_to={} floor={:?}",
        metadata_deleted_up_to(&sim, 0, namespace),
        partition_copy(&sim, 0, namespace).tiered_floor()
    );
}
