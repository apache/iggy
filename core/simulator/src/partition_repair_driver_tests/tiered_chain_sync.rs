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

use std::time::Duration;

use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::{Operation, WireEncode, WireIdentifier, WireName};
use iggy_common::{
    Durability, IggyExpiry, IggyTimestamp, MIN_TOPIC_SEGMENT_SIZE, PollingStrategy,
    TopicCreateOptions,
};
use partitions::{FatalCommit, LocalEnvelope, PollingArgs, PollingConsumer, SegmentLocation};

use super::*;
use crate::bucket::{BucketFaults, ClusterId, SimBucket};
use crate::geo::SimGeo;
use crate::stale_prepare_commit_tests::poll_once;
use crate::storage::{Crash, StoragePhase};

const OWNER: ClusterId = ClusterId(0);
const SEED_EVICT: u64 = 0x5EED_1700;
const SEED_TRIM: u64 = 0x5EED_1630;

fn solo_tiered_cluster(seed: u64) -> (Simulator, SimClient, IggyNamespace, SimBucket) {
    const STREAM: &str = "tiered-solo";
    const TOPIC: &str = "chain-sync";
    let mut config = FileBackedConfig::default();
    config.partition.checkpoint_idle_delay = IggyDuration::new(Duration::from_secs(1));
    config.partition.checkpoint_max_delay = IggyDuration::new(Duration::from_secs(2));
    let mut sim = Simulator::with_file_backed_partitions(
        1,
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(seed, 1),
        true,
        config,
    );
    let bucket = SimBucket::new(OWNER, seed, BucketFaults::default());
    sim.enable_geo(SimGeo::new("origin", OWNER, bucket.clone()));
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
        .namespace_from_partition(&create.stream_id, &WireIdentifier::named(TOPIC).unwrap(), 0)
        .unwrap();
    sim.init_partition(namespace);
    assert!(step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
        partition_copy(sim, 0, namespace).is_tiered()
    }));
    (sim, client, namespace, bucket)
}

fn fill_and_upload_first_segment(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    segments_to_seal: usize,
) -> Vec<u64> {
    let half = usize::try_from(MIN_TOPIC_SEGMENT_SIZE / 2).unwrap();
    let mut ops = Vec::new();
    for seg in 0..segments_to_seal {
        let byte = b'a' + u8::try_from(seg).unwrap();
        for _ in 0..2 {
            ops.push(send_one(sim, client, namespace, Bytes::from(vec![byte; half]), None).op);
        }
    }
    let tail_op = send_one(
        sim,
        client,
        namespace,
        Bytes::from_static(b"active-tail"),
        None,
    )
    .op;
    ops.push(tail_op);
    assert!(
        step_until_true(sim, 20_000, |sim| {
            let copy = partition_copy(sim, 0, namespace);
            copy.log.segments()[0].location == SegmentLocation::Uploaded
                && copy.simulated_checkpoint_op() >= tail_op
        }),
        "first segment was not uploaded and checkpointed"
    );
    ops
}

fn run_eviction_chain_sync_case(fail_writeback: bool) {
    let seed = if fail_writeback {
        SEED_EVICT + 1
    } else {
        SEED_EVICT
    };
    let (mut sim, client, namespace, _bucket) = solo_tiered_cluster(seed);
    let _ops = fill_and_upload_first_segment(&mut sim, &client, namespace, 1);

    let shard = sim.replicas[0].partition_shard(namespace);
    let now = IggyTimestamp::from(shard.bus.realtime_micros());
    let envelope = LocalEnvelope {
        age: IggyExpiry::NeverExpire,
        size: Some(0),
    };
    sim.storage_faults(0)
        .pause_next(StorageOperation::FileSync, StoragePhase::BeforeEffect);
    assert!(shard.request_evict_partition(namespace, now, envelope));
    assert!(
        step_until_true(&mut sim, 10_000, |sim| sim.storage_faults(0).is_paused()),
        "eviction never reached chain FileSync"
    );
    if fail_writeback {
        sim.replicas[0]
            .partition_storage
            .fail_writeback_keeping_cache();
    }
    sim.replica_kill(0);
    sim.replica_restart(0);
    assert!(
        step_until_true(&mut sim, 10_000, |sim| {
            sim.partition_incarnation(0, namespace).is_some()
        }),
        "partition failed to mount after first restart"
    );

    let shard = sim.replicas[0].partition_shard(namespace);
    let now = IggyTimestamp::from(shard.bus.realtime_micros());
    assert!(shard.request_evict_partition(namespace, now, envelope));
    assert!(
        step_until_true(&mut sim, 10_000, |sim| {
            partition_copy(sim, 0, namespace).log.segments()[0].location == SegmentLocation::Remote
        }),
        "segment was never evicted to Remote on second pass"
    );

    sim.replica_crash(0);
    sim.replica_restart(0);
    assert!(
        step_until_true(&mut sim, 10_000, |sim| {
            sim.partition_incarnation(0, namespace).is_some()
        }),
        "tiered partition refused to mount after power loss following eviction (fail_writeback={fail_writeback})"
    );
    let consumer = PollingConsumer::Consumer(1, 0);
    let args = PollingArgs::new(PollingStrategy::offset(0), 10, false);
    let polled = poll_once(&mut sim, 0, namespace, consumer, &args).unwrap();
    let offsets: Vec<u64> = polled.into_iter().map(|(offset, _)| offset).collect();
    assert_eq!(offsets, vec![0, 1, 2]);
}

#[test]
fn given_eviction_chain_record_unsynced_at_kill_when_rebooting_should_keep_partition_mounted() {
    run_eviction_chain_sync_case(false);
}

#[test]
fn given_eviction_chain_writeback_failed_when_rebooting_should_keep_partition_mounted() {
    run_eviction_chain_sync_case(true);
}

#[test]
fn given_failed_trim_chain_sync_when_rebooting_after_restart_should_keep_partition_mounted() {
    let (mut sim, client, namespace, _bucket) = solo_tiered_cluster(SEED_TRIM);
    let ops = fill_and_upload_first_segment(&mut sim, &client, namespace, 2);
    let last_op = *ops.last().unwrap();
    let first_end = partition_copy(&sim, 0, namespace).log.segments()[0].end_offset;

    sim.expect_partition_fault(
        0,
        FatalCommit {
            namespace_raw: namespace.inner(),
            op: last_op,
            operation: Some(Operation::SendMessages),
        },
        Crash::Process,
    );
    sim.storage_faults(0)
        .pause_next(StorageOperation::FileSync, StoragePhase::BeforeEffect);
    let shard = sim.replicas[0].partition_shard(namespace);
    let revision = partition_copy(&sim, 0, namespace).created_revision();
    shard.request_truncate_partition(namespace, revision, first_end);
    assert!(
        step_until_true(&mut sim, 10_000, |sim| sim.storage_faults(0).is_paused()),
        "trim never reached chain FileSync"
    );
    sim.replicas[0]
        .partition_storage
        .fail_writeback_keeping_cache();
    sim.storage_faults(0).resume();
    assert!(
        step_until_true(&mut sim, 10_000, |sim| sim.is_crashed(0)),
        "failed trim chain sync did not stop replica 0"
    );

    sim.replica_restart(0);
    assert!(
        step_until_true(&mut sim, 10_000, |sim| {
            sim.partition_incarnation(0, namespace).is_some()
                && partition_copy(sim, 0, namespace).log.segments()[0].start_offset > first_end
        }),
        "restarted replica did not mount trimmed partition starting above {first_end}"
    );

    sim.replica_crash(0);
    sim.replica_restart(0);
    assert!(
        step_until_true(&mut sim, 10_000, |sim| {
            sim.partition_incarnation(0, namespace).is_some()
        }),
        "tiered partition refused to mount after power loss following restarted trim"
    );
    let first_kept = partition_copy(&sim, 0, namespace).log.segments()[0].start_offset;
    let consumer = PollingConsumer::Consumer(1, 0);
    let args = PollingArgs::new(PollingStrategy::offset(first_kept), 10, false);
    let polled = poll_once(&mut sim, 0, namespace, consumer, &args).unwrap();
    let offsets: Vec<u64> = polled.into_iter().map(|(offset, _)| offset).collect();
    assert_eq!(offsets, vec![2, 3, 4]);
}
