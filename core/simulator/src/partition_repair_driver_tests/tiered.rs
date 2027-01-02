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

use std::path::Path;

use consensus::artifact_kind;
use iggy_binary_protocol::requests::topics::CreateTopicRequest;
use iggy_binary_protocol::{
    Operation, StateTransferTargetHeader, WireEncode, WireIdentifier, WireName,
};
use iggy_common::{MIN_TOPIC_SEGMENT_SIZE, TopicCreateOptions};
use iggy_object_store::{ObjectStore, SegmentKey, SegmentObject, StoreCall};
use partitions::SegmentLocation;

use super::*;
use crate::bucket::{BucketFaults, ClusterId, SimBucket};
use crate::geo::SimGeo;
use crate::workload::state_checker::assert_applied_data_agrees;

pub(super) const OWNER: ClusterId = ClusterId(0);
const SEED: u64 = 0x5EED_0238;
pub(super) const TAIL_OFFSET: u64 = 2;

#[test]
fn given_a_tiered_partition_when_a_backup_loses_its_files_should_fetch_the_stored_front_from_the_bucket_after_install_and_restart()
 {
    for disk_io in DISK_MODES {
        let (mut sim, client, namespace, bucket) = tiered_cluster(disk_io);
        let (sent, primary, key) = upload_front(&mut sim, &client, namespace, &bucket);
        let stored = bucket.object(&key).expect("uploaded segment");
        hook_link(&mut sim, primary, LAGGING, |packet| {
            check_logs(packet, &[TAIL_OFFSET])
        });
        sim.replica_crash(LAGGING);
        sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
        let installed = wait_for_install(&mut sim, namespace);
        assert_eq!(installed.donor, primary);
        assert_eq!(installed.spills, 1, "only the active tail travels as a log");
        assert!(installed.fetched_bytes < stored.len() as u64);
        assert!(has_log(&sim, primary, namespace, 0));
        assert_remote_read(&mut sim, namespace, &bucket, &key, &sent);

        sim.replica_crash(LAGGING);
        sim.replica_restart(LAGGING);
        assert!(step_until_committed(
            &mut sim,
            LAGGING,
            namespace,
            installed.applied_op.unwrap(),
            SETUP_TOTAL_STEPS
        ));
        assert_remote_read(&mut sim, namespace, &bucket, &key, &sent);
        assert_eq!(
            sim.transfer_history
                .partition_counts(namespace, LAGGING)
                .nonempty_completions,
            1
        );
    }
}

#[test]
fn given_a_missing_stored_log_when_a_backup_loses_its_files_should_transfer_the_whole_local_suffix()
{
    for disk_io in DISK_MODES {
        let (mut sim, client, namespace, bucket) = tiered_cluster(disk_io);
        let (sent, primary, key) = upload_front(&mut sim, &client, namespace, &bucket);
        let handle = bucket.handle(OWNER, sim.executor.timer());
        let removed = block_on(handle.delete(std::slice::from_ref(&key))).unwrap();
        assert!(removed.is_complete());
        assert!(bucket.object(&key).is_none());
        hook_link(&mut sim, primary, LAGGING, |packet| {
            check_logs(packet, &[0, TAIL_OFFSET])
        });

        sim.replica_crash(LAGGING);
        sim.replica_restart_losing_partitions(LAGGING, &[namespace]);
        let installed = wait_for_install(&mut sim, namespace);
        assert_eq!(installed.donor, primary);
        assert_eq!(installed.spills, 2);
        assert!(has_log(&sim, LAGGING, namespace, 0));
        assert_receiver_messages(&mut sim, namespace, &sent);

        sim.replica_crash(LAGGING);
        sim.replica_restart(LAGGING);
        assert!(step_until_committed(
            &mut sim,
            LAGGING,
            namespace,
            installed.applied_op.unwrap(),
            SETUP_TOTAL_STEPS
        ));
        assert!(has_log(&sim, LAGGING, namespace, 0));
        assert_receiver_messages(&mut sim, namespace, &sent);
    }
}

fn upload_front(
    sim: &mut Simulator,
    client: &SimClient,
    namespace: IggyNamespace,
    bucket: &SimBucket,
) -> ([Acknowledged; 3], u8, String) {
    let half = usize::try_from(MIN_TOPIC_SEGMENT_SIZE / 2).unwrap();
    let sent = [
        Bytes::from(vec![b'a'; half]),
        Bytes::from(vec![b'b'; half]),
        Bytes::from_static(b"active-tail"),
    ]
    .map(|payload| send_one(sim, client, namespace, payload, None));
    let primary = sim.primary_index(namespace).unwrap();
    assert_ne!(primary, LAGGING);
    assert!(
        step_until_true(sim, SETUP_TOTAL_STEPS, |sim| {
            let donor = partition_copy(sim, primary, namespace);
            donor.tiered_floor() == Some(TAIL_OFFSET - 1)
                && donor.log.segments()[0].location == SegmentLocation::Uploaded
        }),
        "the primary did not finish its upload to {:?}",
        bucket.keys()
    );
    let donor = partition_copy(sim, primary, namespace);
    let key = sim.geo().unwrap().layout().segment_key(&SegmentKey {
        prefix: donor.object_prefix().unwrap(),
        start_offset: 0,
        object: SegmentObject::Log,
    });
    (sent, primary, key)
}

pub(super) fn tiered_cluster(disk_io: DiskIo) -> (Simulator, SimClient, IggyNamespace, SimBucket) {
    const STREAM: &str = "tiered";
    const TOPIC: &str = "stored";
    let mut config = FileBackedConfig::default();
    config.partition.disk_io = disk_io;
    let mut sim = Simulator::with_file_backed_partitions(
        usize::from(CLUSTER_REPLICAS),
        1,
        std::iter::once(CLIENT_ID),
        cluster_network(SEED, CLUSTER_REPLICAS),
        true,
        config,
    );
    let bucket = SimBucket::new(OWNER, SEED, BucketFaults::default());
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
    assert!(
        step_until_true(&mut sim, SETUP_TOTAL_STEPS, |sim| {
            (0..CLUSTER_REPLICAS).all(|replica| partition_copy(sim, replica, namespace).is_tiered())
        }),
        "no segment chain on a member of {namespace:?}"
    );
    (sim, client, namespace, bucket)
}

fn check_logs(packet: &Packet, expected: &[u64]) -> bool {
    if packet.message.header().command != Command::StateTransferTarget {
        return false;
    }
    let bytes = packet.message.as_slice();
    let (header, _) = bytes.split_at(size_of::<StateTransferTargetHeader>());
    let header: &StateTransferTargetHeader = bytemuck::checked::from_bytes(header);
    if header.group != METADATA_GROUP && header.available == 1 {
        let manifest = consensus::decode_state_manifest(
            &bytes[size_of::<StateTransferTargetHeader>()..header.size as usize],
        )
        .unwrap();
        assert!(
            manifest
                .iter()
                .any(|entry| entry.kind == artifact_kind::SEGMENT_CHAIN && entry.len > 0)
        );
        let logs: Vec<_> = manifest
            .iter()
            .filter(|entry| entry.kind == artifact_kind::SEGMENT_LOG)
            .map(|entry| entry.frontier)
            .collect();
        assert_eq!(logs, expected);
    }
    false
}

fn has_log(sim: &Simulator, replica: u8, namespace: IggyNamespace, start: u64) -> bool {
    let owner = &sim.replicas[usize::from(replica)];
    let path = owner
        .partition_shard(namespace)
        .plane
        .partitions()
        .config()
        .get_messages_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
            start,
        );
    block_on(owner.partition_storage.exists(Path::new(&path))).unwrap()
}

fn assert_remote_read(
    sim: &mut Simulator,
    namespace: IggyNamespace,
    bucket: &SimBucket,
    key: &str,
    sent: &[Acknowledged],
) {
    let copy = partition_copy(sim, LAGGING, namespace);
    assert!(!copy.requires_state_transfer());
    assert_eq!(copy.log.segments()[0].location, SegmentLocation::Remote);
    assert_eq!(copy.log.active_segment().start_offset, TAIL_OFFSET);
    assert!(!has_log(sim, LAGGING, namespace, 0));
    assert!(has_log(sim, LAGGING, namespace, TAIL_OFFSET));
    let before = bucket.accesses().len();
    let report = assert_applied_data_agrees(sim, &[namespace], SEED);
    assert_eq!(report.records, sent.len());
    assert_eq!(bucket.accesses().len(), before);
    assert_receiver_messages(sim, namespace, sent);
    assert!(
        bucket.accesses()[before..].iter().any(|access| {
            matches!(&access.call, StoreCall::GetRange { key: read, .. } if read == key)
        }),
        "the receiver never fetched {key}"
    );
    assert!(!has_log(sim, LAGGING, namespace, 0));
}
