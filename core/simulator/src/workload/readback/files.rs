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

use std::collections::BTreeMap;
use std::path::Path;

use consensus::PartitionsHandle;
use iggy_common::ConsumerKind;
use partitions::PartitionsConfig;
use partitions::offset_storage::{OffsetRecord, decode_offset_record};
use server_common::send_messages::decode_batch_slice;
use server_common::sharding::IggyNamespace;

use super::{CommittedLog, PollReadback, SimPartition};
use crate::Simulator;
use crate::storage::SimStorage;
use crate::workload::state_checker::AppliedDataReport;

impl PollReadback {
    /// Keep one namespace in memory for both comparisons. A client can still
    /// hold observations for an incarnation the workload no longer tracks.
    pub(in crate::workload) fn assert_committed_data(
        &mut self,
        sim: &Simulator,
        namespaces: &[IggyNamespace],
        seed: u64,
    ) -> AppliedDataReport {
        self.check_served(sim, seed);
        let mut report = AppliedDataReport::default();
        let mut checks = BTreeMap::<_, usize>::new();
        for &(namespace, _) in self.observations.keys() {
            checks.insert(namespace, 0);
        }
        for &namespace in namespaces {
            *checks.entry(namespace).or_default() += 1;
        }
        for (namespace, requests) in checks {
            let mut copies = BTreeMap::<u64, Vec<(u8, CommittedLog)>>::new();
            for node in 0..sim.replica_count {
                if !sim.is_crashed(node)
                    && let Some(log) = CommittedLog::read(sim, node, namespace, seed)
                {
                    copies.entry(log.incarnation).or_default().push((node, log));
                }
            }
            if requests > 0 {
                let mut compared = 0;
                for (&incarnation, logs) in &mut copies {
                    compared += assert_prefixes_agree(namespace, incarnation, logs, seed);
                }
                if compared > 0 {
                    report.namespaces += requests;
                    report.records += requests * compared;
                }
            }
            for (&(_, incarnation), observations) in self
                .observations
                .range((namespace, 0)..=(namespace, u64::MAX))
            {
                let logs = copies.get(&incarnation).map_or(&[][..], Vec::as_slice);
                observations.assert_committed(namespace, incarnation, logs, &mut self.stats, seed);
            }
        }
        report
    }
}

/// The installed prefix has no prepare identities. Its stable coordinates are
/// the incarnation and the offsets stamped in the batches.
fn assert_prefixes_agree(
    namespace: IggyNamespace,
    incarnation: u64,
    logs: &mut [(u8, CommittedLog)],
    seed: u64,
) -> usize {
    logs.sort_unstable_by_key(|(_, log)| log.applied_op);
    let Some(((source, expected), others)) = logs.split_last() else {
        return 0;
    };
    for (node, log) in others {
        assert!(
            log.end <= expected.end
                && (log.applied_op != expected.applied_op || log.end == expected.end)
                && expected.messages.range(..log.end).eq(&log.messages)
                && expected.batches.range(..log.end).eq(&log.batches),
            "replicas {node} and {source} hold different applied message data below offset {} of {namespace:?} incarnation {incarnation} (seed={seed:#x})",
            log.end,
        );
    }
    others.last().map_or(0, |(_, common)| common.messages.len())
}

impl CommittedLog {
    pub(super) fn read_segments(
        &mut self,
        sim: &Simulator,
        node: u8,
        namespace: IggyNamespace,
        copy: &SimPartition,
        seed: u64,
    ) {
        let replica = &sim.replicas[usize::from(node)];
        let disk = &replica.partition_storage;
        let config = replica
            .partition_shard(namespace)
            .plane
            .partitions()
            .config();
        let end = copy.offset_frontier();
        for segment in copy.log.segments() {
            let size = usize::try_from(segment.size.as_bytes_u64()).expect("segment fits memory");
            if size == 0 || segment.start_offset >= end {
                continue;
            }
            let path = config.get_messages_path(
                namespace.stream_id(),
                namespace.topic_id(),
                namespace.partition_id(),
                segment.start_offset,
            );
            let bytes = disk.borrow_file(Path::new(&path)).unwrap_or_else(|| {
                panic!("replica {node} missing segment {path} (seed={seed:#x})")
            });
            let mut remaining = bytes.get(..size).unwrap_or_else(|| {
                panic!(
                    "replica {node} short segment {path}, expected {size} bytes (seed={seed:#x})"
                )
            });
            let mut offset = segment.start_offset;
            while !remaining.is_empty() && offset < end {
                let batch = decode_batch_slice(remaining).unwrap_or_else(|error| {
                    panic!("replica {node} invalid segment {path} at offset {offset}: {error} (seed={seed:#x})")
                });
                assert_eq!(
                    batch.header.base_offset, offset,
                    "gap or duplicate in {path} (seed={seed:#x})"
                );
                offset += u64::from(batch.message_count());
                assert!(
                    offset <= end,
                    "commit frontier splits a batch in {path} (seed={seed:#x})"
                );
                self.record_batch(&batch, node, namespace, seed);
                remaining = &remaining[batch.header.total_size()..];
            }
        }
        check_offsets(disk, config, copy, namespace, seed);
        copy.check_simulated_receipts(|path| disk.file_bytes(path)).unwrap_or_else(|error| {
            panic!("replica {node} invalid receipt checkpoint for {namespace:?}: {error} (seed={seed:#x})")
        });
    }
}

fn check_offsets(
    disk: &SimStorage,
    config: &PartitionsConfig,
    copy: &SimPartition,
    namespace: IggyNamespace,
    seed: u64,
) {
    let stream = namespace.stream_id();
    let topic = namespace.topic_id();
    let partition = namespace.partition_id();
    for kind in ConsumerKind::ALL {
        let directory = match kind {
            ConsumerKind::Consumer => config.get_consumer_offsets_path(stream, topic, partition),
            ConsumerKind::ConsumerGroup => {
                config.get_consumer_group_offsets_path(stream, topic, partition)
            }
            ConsumerKind::ExternalGroup => {
                config.get_external_group_offsets_path(stream, topic, partition)
            }
        };
        for (consumer, offset) in copy.retained_consumer_offsets(kind) {
            let path = Path::new(&directory).join(consumer.to_string());
            let bytes = disk.borrow_file(&path).unwrap_or_else(|| {
                panic!(
                    "missing committed offset file {} (seed={seed:#x})",
                    path.display()
                )
            });
            assert_eq!(
                decode_offset_record(&bytes),
                OffsetRecord::Value {
                    offset,
                    checksummed: true
                },
                "stale committed offset file {} (seed={seed:#x})",
                path.display()
            );
        }
    }
}
