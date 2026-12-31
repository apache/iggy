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

use consensus::{MetadataHandle, PartitionsHandle};
use iggy_binary_protocol::{Command, HEADER_SIZE, Operation, RoutedRequestHeader};
use iggy_common::{IggyExpiry, IggyTimestamp};
use message_bus::AUTO_COMMIT_CLIENT_ID;
use partitions::IggyPartition;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use std::path::Path;
use std::rc::Rc;
use std::time::Duration;

use super::{
    Cluster, Fault, Guards, NODES, ORDERS, Patience, SETTLE_STEPS, Topology,
    live_partition_primary, polled, step_until,
};
use crate::metadata_read_frontier_tests::partition_fresh;

#[test]
fn given_trimmed_partitions_when_rolling_should_keep_only_the_retained_suffix() {
    for topology in [Topology::Checkpointing, Topology::Shell] {
        let mut cluster = Cluster::build(0x5EED_0950, Patience::Settle, topology);
        let namespace = cluster.namespaces[2];
        cluster.trim_prefix(namespace);
        if topology == Topology::Checkpointing {
            cluster.force_checkpoint();
        }
        cluster
            .roll(&ORDERS[0], Guards::ALL)
            .unwrap_or_else(|violation| cluster.fail(&violation));
        cluster.check_trim(namespace);
    }
}

#[test]
fn given_a_trimmed_partition_when_every_voter_restarts_should_resume_above_the_trim() {
    let mut cluster = Cluster::checkpointing(0x5EED_0951, Patience::Settle);
    let namespace = cluster.namespaces[0];
    cluster.trim_prefix(namespace);
    cluster.force_checkpoint();
    let committed = cluster.committed_positions();
    for node in 0..NODES {
        Fault::PowerLoss.stop(&mut cluster.sim, node);
    }
    for replica in &cluster.sim.replicas {
        let config = replica
            .partition_shard(namespace)
            .plane
            .partitions()
            .config();
        let log = config.get_messages_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
            0,
        );
        assert!(
            replica
                .partition_storage
                .file_bytes(Path::new(&log))
                .is_none(),
            "power loss resurrected {log}"
        );
    }
    cluster.assert_committed_disks(&committed);
    cluster.assert_persisted_quorum();
    for node in 0..NODES {
        cluster.sim.replica_restart(node);
    }
    cluster
        .check_every_node()
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.assert_all_committed_disks();
    cluster
        .replay_receipts()
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster
        .send(namespace)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.check_trim(namespace);
}

#[test]
fn given_a_trimmed_partition_when_one_wal_rolls_back_should_detect_only_that_replica() {
    let mut cluster = Cluster::checkpointing(0x5EED_0951, Patience::Settle);
    let namespace = cluster.namespaces[0];
    cluster.await_caught_up(&[], SETTLE_STEPS).unwrap();
    let earlier = cluster.sim.replicas[0].partition_storage.fork();
    cluster.trim_prefix(namespace);
    cluster.force_checkpoint();
    let (op, checksum) = cluster.committed_positions()[&namespace];
    for node in 0..NODES {
        Fault::PowerLoss.stop(&mut cluster.sim, node);
    }
    cluster.sim.replicas[0].partition_storage = earlier;
    assert_eq!(cluster.replicas_covering(namespace, op, checksum), [1, 2]);
    for node in 0..NODES {
        cluster.sim.replica_restart(node);
    }
    cluster
        .await_caught_up(&[], SETTLE_STEPS)
        .unwrap_or_else(|violation| cluster.fail(&violation));
    cluster.assert_all_committed_disks();
}

impl Cluster {
    fn trim_prefix(&mut self, namespace: IggyNamespace) {
        self.send(namespace)
            .unwrap_or_else(|violation| self.fail(&violation));
        self.check_every_node()
            .unwrap_or_else(|violation| self.fail(&violation));
        self.roll_segment(namespace);
        self.send(namespace)
            .unwrap_or_else(|violation| self.fail(&violation));
        self.await_caught_up(&[], SETTLE_STEPS)
            .unwrap_or_else(|violation| self.fail(&violation));
        for replica in &self.sim.replicas {
            let _: bool = replica.partition_shard(namespace).request_clean_partition(
                namespace,
                IggyTimestamp::from(0),
                IggyExpiry::NeverExpire,
                Some(0),
            );
        }
        assert!(
            step_until(&mut self.sim, SETTLE_STEPS, |sim| sim.replicas.iter().all(
                |replica| {
                    replica
                        .partition_shard(namespace)
                        .plane
                        .partitions()
                        .with_partition(&namespace, |partition| {
                            partition.nth_oldest_sealed_end_offset(1)
                        })
                        == Some(None)
                }
            )),
            "all three copies trimmed the sealed segment, {}",
            self.describe()
        );
        self.ledger
            .sends
            .get_mut(&namespace)
            .expect("three acknowledged sends")
            .drain(..2);
        self.ledger.trimmed_before.insert(namespace, 2);
        self.trace(format!("trimmed {namespace:?} through offset 1"));
        self.check_trim(namespace);
    }

    fn roll_segment(&mut self, namespace: IggyNamespace) {
        let leader = live_partition_primary(&self.sim, namespace).expect("a serving primary");
        assert!(
            step_until(&mut self.sim, SETTLE_STEPS, |sim| partition_fresh(
                sim, leader
            )),
            "node {leader} did not prove metadata freshness before the roll"
        );
        let shard = self.sim.replicas[usize::from(leader)].partition_shard(namespace);
        let metadata_op = shard.plane.metadata().applied_frontier().get();
        let incarnation = shard
            .plane
            .partitions()
            .with_partition(&namespace, IggyPartition::created_revision)
            .expect("the partition exists");
        let request = Message::<RoutedRequestHeader>::new(HEADER_SIZE).transmute_header(
            |_, header: &mut RoutedRequestHeader| {
                *header = RoutedRequestHeader {
                    command: Command::Request,
                    operation: Operation::RollSegment,
                    size: u32::try_from(HEADER_SIZE).expect("the header fits"),
                    client: AUTO_COMMIT_CLIENT_ID,
                    session: 1,
                    request: metadata_op,
                    group: namespace.inner(),
                    partition_incarnation: incarnation,
                    minimum_metadata_op: metadata_op,
                    metadata_watermark: metadata_op,
                    ..Default::default()
                };
            },
        );
        let _ticket = shard
            .partition_submit(namespace, request)
            .expect("the primary accepts a roll");
        assert!(
            step_until(&mut self.sim, SETTLE_STEPS, |sim| sim.replicas.iter().all(
                |replica| {
                    replica
                        .partition_shard(namespace)
                        .plane
                        .partitions()
                        .with_partition(&namespace, |partition| {
                            partition
                                .applied_header(partition.consensus().commit_min())
                                .is_some_and(|header| {
                                    header.operation == Operation::RollSegment
                                        && header.request == metadata_op
                                })
                        })
                        == Some(true)
                }
            )),
            "all three copies committed the roll, {}",
            self.describe()
        );
        for replica in &self.sim.replicas {
            let shard = Rc::clone(replica.partition_shard(namespace));
            let timer = self.sim.executor.timer();
            self.sim.executor.spawn(async move {
                loop {
                    let completed = {
                        let partitions = shard.plane.partitions();
                        let partition = partitions
                            .get_mut_by_ns(&namespace)
                            .expect("present partition");
                        partition
                            .flush_committed_messages(partitions.config())
                            .await
                            .expect("the committed roll flushes")
                            && partition.nth_oldest_sealed_end_offset(1) == Some(1)
                    };
                    if completed {
                        break;
                    }
                    timer.sleep(Duration::from_millis(1)).await;
                }
            });
        }
        assert!(
            step_until(&mut self.sim, SETTLE_STEPS, |sim| sim.replicas.iter().all(
                |replica| replica
                    .partition_shard(namespace)
                    .plane
                    .partitions()
                    .with_partition(&namespace, |partition| partition
                        .nth_oldest_sealed_end_offset(1))
                    == Some(Some(1))
            )),
            "the first two messages must be sealed on every voter, {}",
            self.describe()
        );
    }

    fn check_trim(&mut self, namespace: IggyNamespace) {
        self.check_every_node()
            .unwrap_or_else(|violation| self.fail(&violation));
        for node in 0..NODES {
            let held = polled(&mut self.sim, node, namespace);
            let expected: Vec<_> = (2..).take(held.len()).collect();
            assert!(!held.is_empty(), "{}", self.describe());
            assert_eq!(
                held.iter().map(|(offset, _)| *offset).collect::<Vec<_>>(),
                expected,
                "{}",
                self.describe()
            );
        }
    }
}
