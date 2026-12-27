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

//! What the server reconciler does with a copy whose move passed it by: a node
//! that left the partition releases its copy, and a copy left behind in the
//! source is loaded again for the target.

use crate::{SimReplica, disk_incarnation, partition_wal, transition_report_due};
use consensus::{MetadataHandle, PartitionsHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::cluster::MoveRecord;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;

/// How long the server reconciler keeps a copy its move left behind.
pub const STRANDED_COPY_GRACE_MICROS: u64 = 30_000_000;

/// Drops the copy of every partition whose move confirmed without this
/// node once every target member witnessed it, and reports the release
/// until metadata records it.
pub fn release_moved_copies(replica: &SimReplica, node: u8, moves: &[MoveRecord], now: u64) {
    for record in moves {
        let server::SourceCopyDuty::Release(record) = server::copy_duty(record.clone(), node)
        else {
            continue;
        };
        drop_partition_copy(replica, IggyNamespace::from_raw(record.namespace));
        if transition_report_due(replica, record.operation_id, now) {
            replica.shards[0].forward_metadata_submit(
                shard::MetadataSubmit::ReportClusterTransition(
                    record.release_report(node, disk_incarnation(node).into()),
                ),
            );
        }
    }
}

/// Unmounts a copy its move left behind, after the server's grace, so the next
/// pass mounts its stores again as a copy of the target. A copy that committed
/// metadata no longer places on this node goes with its stores.
pub fn reload_stranded_copies(replica: &SimReplica, static_nodes: u8, now: u64) {
    let streams = replica.shards[0].plane.metadata().mux_stm.streams();
    let mut left_behind = BTreeMap::new();
    for shard in &replica.shards {
        let partitions = shard.plane.partitions();
        left_behind.extend(partitions.namespaces().copied().filter_map(|namespace| {
            let copy = partitions
                .peek_by_ns(&namespace)
                .map(|partition| server::MountedCopy::from(partition.consensus()))?;
            let record = streams.partition_move(namespace);
            let committed_voter_epoch = streams
                .with_committed_partition(namespace, |committed| {
                    committed
                        .replica_set(static_nodes)
                        .member(copy.node)
                        .map(|_| committed.configuration_epoch)
                })
                .flatten();
            let placed = committed_voter_epoch.is_some()
                || record
                    .as_ref()
                    .is_some_and(|record| server::incoming_copy(record, copy.node));
            server::left_behind_copy(record.as_ref(), copy, committed_voter_epoch)
                .then_some((namespace, placed))
        }));
    }
    let mut stranded = replica.stranded_copies.borrow_mut();
    stranded.retain(|namespace, _| left_behind.contains_key(namespace));
    for (namespace, placed) in left_behind {
        let since = *stranded.entry(namespace).or_insert(now);
        if now.saturating_sub(since) < STRANDED_COPY_GRACE_MICROS {
            continue;
        }
        if !placed {
            drop_partition_copy(replica, namespace);
        } else if unmount_partition_copy(replica, namespace) {
            replica.deferred_partitions.borrow_mut().insert(namespace);
        } else {
            continue;
        }
        stranded.remove(&namespace);
    }
}

/// Unmounts this node's copy of `namespace` and keeps its stores. Returns
/// `false`, with the copy still mounted, while one of its writers runs: the
/// server waits for them, and an open store refuses the next mount.
fn unmount_partition_copy(replica: &SimReplica, namespace: IggyNamespace) -> bool {
    let partitions = replica.partition_shard(namespace).plane.partitions();
    let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
        return false;
    };
    if !partition.writers_idle() {
        return false;
    }
    let retained = partition.take_retained_state();
    partitions.remove(&namespace);
    replica
        .partition_logs
        .borrow_mut()
        .insert(namespace, retained);
    true
}

/// Removes this node's copy of `namespace` with its stores, as the server
/// deletes the partition directory.
fn drop_partition_copy(replica: &SimReplica, namespace: IggyNamespace) {
    replica
        .partition_shard(namespace)
        .plane
        .partitions()
        .remove(&namespace);
    if let Some((incarnation, _)) = replica
        .partition_superblocks
        .borrow_mut()
        .remove(&namespace)
    {
        partition_wal::remove(&replica.partition_storage, namespace, incarnation);
    }
    replica.partition_logs.borrow_mut().remove(&namespace);
    replica
        .unsynced_partition_logs
        .borrow_mut()
        .remove(&namespace);
    replica.pending_history.borrow_mut().remove(&namespace);
}
