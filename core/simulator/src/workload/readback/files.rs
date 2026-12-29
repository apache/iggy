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
use iggy_binary_protocol::batch::{BatchRef, verify_and_recompute_batch_checksum};
use iggy_binary_protocol::placement::{PLACED_BATCH_SIZE, PlacedBatch, is_placed};
use iggy_common::ConsumerKind;
use partitions::offset_storage::{OffsetRecord, decode_offset_record};
use partitions::{PartitionsConfig, SegmentLocation};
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
    /// Local segments, offsets and receipts use the live page cache, so
    /// readback can see writes that a simulated power loss would discard.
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
            let (local, remote);
            let (path, bytes): (_, &[u8]) = if segment.location == SegmentLocation::Remote {
                let (bucket, key) = sim
                    .geo
                    .as_ref()
                    .and_then(|geo| geo.segment_source(copy, segment))
                    .unwrap_or_else(|| {
                        panic!("replica {node} missing bucket or prefix for {namespace:?} (seed={seed:#x})")
                    });
                remote = bucket.object(&key).unwrap_or_else(|| {
                    panic!("replica {node} missing remote segment {key} (seed={seed:#x})")
                });
                (key, &remote)
            } else {
                let path = config.get_messages_path(
                    namespace.stream_id(),
                    namespace.topic_id(),
                    namespace.partition_id(),
                    segment.start_offset,
                );
                local = disk.borrow_file(Path::new(&path)).unwrap_or_else(|| {
                    panic!("replica {node} missing segment {path} (seed={seed:#x})")
                });
                (path, &local)
            };
            let mut remaining = bytes.get(..size).unwrap_or_else(|| {
                panic!(
                    "replica {node} short segment {path}, expected {size} bytes (seed={seed:#x})"
                )
            });
            let mut offset = segment.start_offset;
            while !remaining.is_empty() && offset < end {
                let (header, length) = if is_placed(remaining) {
                    let placed = PlacedBatch::decode(remaining).unwrap_or_else(|error| {
                        panic!("replica {node} invalid placement in {path} at offset {offset}: {error} (seed={seed:#x})")
                    });
                    self.record_placed(sim, node, namespace, copy, &placed, seed);
                    (placed.header, PLACED_BATCH_SIZE)
                } else {
                    let batch = decode_batch_slice(remaining).unwrap_or_else(|error| {
                        panic!("replica {node} invalid segment {path} at offset {offset}: {error} (seed={seed:#x})")
                    });
                    self.record_batch(&batch, node, namespace, seed);
                    (batch.header, batch.header.total_size())
                };
                assert_eq!(
                    header.base_offset, offset,
                    "gap or duplicate in {path} (seed={seed:#x})"
                );
                offset += u64::from(header.message_count);
                assert!(
                    offset <= end,
                    "commit frontier splits a batch in {path} (seed={seed:#x})"
                );
                remaining = &remaining[length..];
            }
        }
        check_offsets(disk, config, copy, namespace, seed);
        copy.check_simulated_receipts(|path| disk.file_bytes(path)).unwrap_or_else(|error| {
            panic!("replica {node} invalid receipt checkpoint for {namespace:?}: {error} (seed={seed:#x})")
        });
    }

    pub(super) fn record_placed(
        &mut self,
        sim: &Simulator,
        node: u8,
        namespace: IggyNamespace,
        copy: &SimPartition,
        placed: &PlacedBatch,
        seed: u64,
    ) {
        let (bucket, layout) = sim
            .geo
            .as_ref()
            .and_then(|geo| geo.object_source(copy))
            .unwrap_or_else(|| {
                panic!("replica {node} missing bucket for {namespace:?} (seed={seed:#x})")
            });
        let placement = placed.placement;
        let key = layout.fresh_key(placement.object_id);
        let bytes = bucket.object(&key).unwrap_or_else(|| {
            panic!("replica {node} missing fresh object {key} for {namespace:?} (seed={seed:#x})")
        });
        let start = usize::try_from(placement.position).expect("a placement position fits memory");
        let end = usize::try_from(placement.position + placement.length)
            .expect("a placement end fits memory");
        let blob = bytes.get(start..end).filter(|blob| placement.matches(blob)).unwrap_or_else(|| {
            panic!("replica {node} invalid blob in {key} at {start} for {namespace:?} (seed={seed:#x})")
        });
        let mut batch = BatchRef::new(placed.header, blob);
        batch.header.batch_checksum =
            verify_and_recompute_batch_checksum(&batch).unwrap_or_else(|error| {
                panic!(
                    "replica {node} invalid messages in {key} at {start}: {error} (seed={seed:#x})"
                )
            });
        self.record_batch(&batch, node, namespace, seed);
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
        let mut expected: BTreeMap<_, _> = copy
            .retained_consumer_offsets(kind)
            .into_iter()
            .map(|(id, offset)| (id.to_string(), offset))
            .collect();
        for path in disk.visible_files(Path::new(&directory)) {
            let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
                continue;
            };
            if name.parse::<u32>().is_err() {
                continue;
            }
            let bytes = disk.borrow_file(&path).expect("a listed file is visible");
            let record = decode_offset_record(&bytes);
            let Some(offset) = expected.remove(name) else {
                // Recovery accepts legacy values and numeric aliases such as `007`.
                assert!(
                    !matches!(record, OffsetRecord::Value { .. }),
                    "unexpected committed offset file {} (seed={seed:#x})",
                    path.display()
                );
                continue;
            };
            assert_eq!(
                record,
                OffsetRecord::Value {
                    offset,
                    checksummed: true
                },
                "stale committed offset file {} (seed={seed:#x})",
                path.display()
            );
        }
        if let Some((id, _)) = expected.first_key_value() {
            panic!("missing committed offset file {directory}/{id} (seed={seed:#x})");
        }
    }
}
