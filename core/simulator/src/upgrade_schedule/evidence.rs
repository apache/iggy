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

use super::{
    COPIES, Cluster, KIND_CONSUMER, Ledger, NEGATIVE_SEED, NODES, ORDERS, OffsetKey, Patience,
    Receipt, SETTLE_STEPS, Violation, check_prefix, live_partition_primary,
};
use consensus::PartitionsHandle;
use futures::executor::block_on;
use iggy_binary_protocol::requests::consumer_offsets::{
    StoreConsumerOffsetRequest, split_prepared_offset,
};
use iggy_binary_protocol::{Operation, PrepareHeader, WireDecode, WireIdentifier};
use iggy_common::PartitionStats;
use partitions::migration_import::ImportFenceTarget;
use partitions::state_machine::MachineCommand;
use partitions::{PartitionPersistence, WalStorage, load_persisted_segments_with_storage};
use server_common::Message;
use server_common::send_messages::{decode_batch_slice, decode_prepare_slice};
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::rc::Rc;

impl Ledger {
    pub(super) fn check_streams(
        &mut self,
        live: &[(u8, BTreeSet<String>)],
    ) -> Result<(), Violation> {
        let mut expected = self.streams.clone();
        for (_, held) in live {
            expected.extend(held.intersection(&self.maybe_streams).cloned());
        }
        for (node, held) in live {
            if let Some(name) = expected.difference(held).next() {
                return Err(Violation::LostStream {
                    node: *node,
                    name: name.clone(),
                });
            }
            if let Some(name) = held.difference(&expected).next() {
                return Err(Violation::UnaccountedStream {
                    node: *node,
                    name: name.clone(),
                });
            }
        }
        self.maybe_streams.retain(|name| !expected.contains(name));
        self.streams = expected;
        Ok(())
    }
}

#[test]
fn given_an_uncertain_stream_when_presence_is_partial_should_reject_every_replica_order_without_promotion()
 {
    let absent = BTreeSet::from(["ack".to_string()]);
    let present = BTreeSet::from(["ack".to_string(), "possible".to_string()]);
    let pending = BTreeSet::from(["possible".to_string()]);
    for order in ORDERS {
        for missing in 0..3 {
            let mut ledger = Ledger {
                streams: absent.clone(),
                maybe_streams: pending.clone(),
                ..Ledger::default()
            };
            let live = order.map(|node| {
                (
                    node,
                    if node == missing {
                        absent.clone()
                    } else {
                        present.clone()
                    },
                )
            });
            assert!(
                matches!(ledger.check_streams(&live), Err(Violation::LostStream { node, .. }) if node == missing),
                "{order:?}, {missing}"
            );
            assert_eq!(ledger.maybe_streams, pending);
            assert_eq!(ledger.streams, absent);
            let mut extras = order.map(|node| (node, present.clone()));
            extras[2].1.insert("extra".to_string());
            assert!(matches!(
                ledger.check_streams(&extras),
                Err(Violation::UnaccountedStream { .. })
            ));
            assert_eq!(ledger.maybe_streams, pending);
            assert_eq!(ledger.streams, absent);
            ledger
                .check_streams(&order.map(|node| (node, absent.clone())))
                .expect("still unknown");
            assert_eq!(ledger.maybe_streams, pending);
            let survivors: Vec<_> = live
                .iter()
                .filter(|(node, _)| *node != missing)
                .cloned()
                .collect();
            ledger
                .check_streams(&survivors)
                .expect("settled survivors agree");
            assert_eq!(ledger.streams, present);
            assert!(ledger.maybe_streams.is_empty());
            assert!(
                matches!(ledger.check_streams(&live), Err(Violation::LostStream { node, .. }) if node == missing)
            );
            ledger
                .check_streams(&order.map(|node| (node, present.clone())))
                .expect("all caught up");
        }
    }
}

#[test]
fn given_unaccounted_committed_data_when_reopening_should_refuse_an_extra_send_and_a_missing_rewind()
 {
    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Settle);
    let namespace = cluster.namespaces[0];
    cluster.send(namespace).expect("a second send");
    cluster
        .store_offset(namespace, KIND_CONSUMER, None)
        .expect("store at the latest message");
    cluster
        .store_offset(namespace, KIND_CONSUMER, Some(0))
        .expect("explicit rewind");
    cluster.await_caught_up(&[], SETTLE_STEPS).unwrap();
    let (op, checksum) = cluster.committed_positions()[&namespace];
    let disk = cluster.reopen_disk(0, namespace, op);
    assert_eq!(disk.commit_checksum, Some(checksum));
    assert_eq!(disk.head, op);
    let extra = cluster
        .ledger
        .sends
        .get_mut(&namespace)
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(cluster.persisted_copies(namespace), COPIES);
    assert!(matches!(
        cluster.check_committed(0, namespace, &disk, op),
        Err(Violation::UnaccountedSend { .. })
    ));
    cluster
        .ledger
        .sends
        .get_mut(&namespace)
        .unwrap()
        .push(extra);
    cluster
        .check_committed(0, namespace, &disk, op)
        .expect("exact prefix and rewind");
    let receipts = cluster.ledger.sends.get_mut(&namespace).unwrap();
    receipts[0].payload.push('x');
    assert!(matches!(
        cluster.check_committed(0, namespace, &disk, op),
        Err(Violation::UnaccountedSend { .. })
    ));
    let receipts = cluster.ledger.sends.get_mut(&namespace).unwrap();
    receipts[0].payload.pop();
    receipts[0].offset += 1;
    assert!(matches!(
        cluster.check_committed(0, namespace, &disk, op),
        Err(Violation::MovedSend { .. })
    ));
    cluster.ledger.sends.get_mut(&namespace).unwrap()[0].offset -= 1;
    let history = cluster.ledger.stores.values_mut().next().unwrap();
    assert_eq!(history.pop(), Some(0));
    assert!(matches!(
        cluster.check_committed(0, namespace, &disk, op),
        Err(Violation::OffsetMovedBackwards { observed: 0, .. })
    ));
}

pub(super) struct Disk {
    pub(super) checkpoint: u64,
    checkpoint_sends: Vec<(u64, String)>,
    head: u64,
    commit_checksum: Option<u128>,
    pub(super) prepares: Vec<Message<PrepareHeader>>,
}

impl Disk {
    pub(super) fn covers_receipts(&self, receipts: &[Receipt], floor: u64) -> bool {
        if receipts.is_empty() {
            return false;
        }
        let start = receipts.partition_point(|receipt| receipt.op <= self.checkpoint);
        let mut checkpointed = self
            .checkpoint_sends
            .iter()
            .filter(|(offset, _)| *offset >= floor);
        if !receipts[..start].iter().all(|receipt| {
            checkpointed.next().is_some_and(|(offset, payload)| {
                *offset == receipt.offset && payload == &receipt.payload
            })
        }) {
            return false;
        }
        let mut expected = receipts[start..].iter();
        for prepare in self.prepares.iter().filter(|entry| {
            entry.header().op > self.checkpoint
                && entry.header().operation == Operation::SendMessages
        }) {
            let batch = decode_prepare_slice(prepare.as_slice()).expect("valid durable batch");
            for message in &batch {
                let offset = batch.header.base_offset + u64::from(message.header.offset_delta);
                if offset >= floor
                    && let Some(receipt) = expected.next()
                    && (receipt.op != prepare.header().op
                        || message.payload != receipt.payload.as_bytes()
                        || offset != receipt.offset)
                {
                    return false;
                }
            }
        }
        expected.next().is_none()
    }

    pub(super) fn matches_fence(
        &self,
        op: u64,
        checksum: u128,
        expected: ImportFenceTarget,
    ) -> bool {
        self.checkpoint >= op
            && self.commit_checksum == Some(checksum)
            && self.fence(op) == Some(expected)
    }

    fn fence(&self, op: u64) -> Option<ImportFenceTarget> {
        let prepare = self.prepares.iter().find(|prepare| {
            prepare.header().op == op
                && prepare.header().operation == Operation::StateMachineCommand
        })?;
        ImportFenceTarget::from_command(MachineCommand::decode(prepare.body()).ok()?)
    }
}

impl Cluster {
    pub(super) fn committed_positions(&self) -> BTreeMap<IggyNamespace, (u64, u128)> {
        self.persisted_namespaces()
            .into_iter()
            .map(|namespace| {
                let primary = usize::from(
                    live_partition_primary(&self.sim, namespace).expect("live primary"),
                );
                let op = self
                    .sim
                    .partition_consensus_state(primary, namespace)
                    .expect("partition")
                    .commit_min;
                let checksum = self
                    .sim
                    .partition_journaled_header(primary, namespace, op)
                    .expect("committed head")
                    .checksum;
                (namespace, (op, checksum))
            })
            .collect()
    }

    pub(super) fn reopen_disk(&self, node: u8, namespace: IggyNamespace, committed: u64) -> Disk {
        let replica = &self.sim.replicas[usize::from(node)];
        let incarnation = replica.partition_superblocks.borrow()[&namespace].0;
        let group = namespace.inner();
        let directory = PathBuf::from(replica.partition_path(namespace))
            .join(format!("prepares-{incarnation}"));
        let disk = replica.partition_storage.fork();
        let (wal, prepares) = block_on(PartitionPersistence::open_with_storage(
            &directory,
            group,
            incarnation,
            disk.clone(),
        ))
        .expect("reopen partition storage");
        let mut checkpoint_sends = Vec::new();
        if let Some(position) = wal.segment_checkpoint().filter(|_| wal.checkpoint_op() > 0) {
            let config = replica
                .partition_shard(namespace)
                .plane
                .partitions()
                .config();
            let recovered = block_on(load_persisted_segments_with_storage(
                &WalStorage::Injected(Rc::new(disk.clone())),
                config,
                namespace,
                config.segment_size,
                true,
                &PartitionStats::default(),
                Some(position),
            ))
            .expect("recover the checkpointed segment prefix");
            for recovered in recovered.segments {
                let size = usize::try_from(recovered.segment.size.as_bytes_u64()).unwrap();
                if size == 0 {
                    continue;
                }
                let path = recovered
                    .storage
                    .segment_and_index_paths()
                    .0
                    .expect("messages path");
                let bytes = disk.file_bytes(Path::new(&path)).expect("checkpointed log");
                let mut remaining = &bytes[..size];
                while !remaining.is_empty() {
                    let batch = decode_batch_slice(remaining).expect("durable batch");
                    for message in &batch {
                        let offset =
                            batch.header.base_offset + u64::from(message.header.offset_delta);
                        let payload =
                            String::from_utf8(message.payload.to_vec()).expect("generated payload");
                        checkpoint_sends.push((offset, payload));
                    }
                    remaining = &remaining[batch.header.total_size()..];
                }
            }
        }
        Disk {
            checkpoint_sends,
            checkpoint: wal.checkpoint_op(),
            head: wal.head(),
            commit_checksum: wal.checksum(committed),
            prepares,
        }
    }

    pub(super) fn replicas_covering(
        &self,
        namespace: IggyNamespace,
        op: u64,
        checksum: u128,
    ) -> Vec<u8> {
        (0..NODES)
            .filter(|&node| {
                let disk = self.reopen_disk(node, namespace, op);
                disk.head >= op && disk.commit_checksum == Some(checksum)
            })
            .collect()
    }

    pub(super) fn assert_all_committed_disks(&self) {
        for (namespace, (op, checksum)) in self.committed_positions() {
            assert_eq!(
                self.replicas_covering(namespace, op, checksum),
                (0..NODES).collect::<Vec<_>>(),
                "WAL missing committed op {op} for {namespace:?}"
            );
        }
    }

    pub(super) fn assert_committed_disks(&self, committed: &BTreeMap<IggyNamespace, (u64, u128)>) {
        for (&namespace, &(op, checksum)) in committed {
            let mut covered = 0;
            for node in 0..NODES {
                let disk = self.reopen_disk(node, namespace, op);
                if disk.head < op || disk.commit_checksum != Some(checksum) {
                    continue;
                }
                self.check_committed(node, namespace, &disk, op)
                    .unwrap_or_else(|violation| self.fail(&violation));
                covered += 1;
            }
            assert!(
                covered > COPIES / 2,
                "committed op {op} for {namespace:?} survives on {covered} disks"
            );
        }
    }

    fn check_committed(
        &self,
        node: u8,
        namespace: IggyNamespace,
        disk: &Disk,
        committed: u64,
    ) -> Result<(), Violation> {
        let mut offsets = BTreeMap::<OffsetKey, u64>::new();
        let receipts = &self.ledger.sends[&namespace];
        let floor = self
            .ledger
            .trimmed_before
            .get(&namespace)
            .copied()
            .unwrap_or_default();
        let mut sends: Vec<_> = disk
            .checkpoint_sends
            .iter()
            .filter(|(offset, _)| *offset >= floor)
            .cloned()
            .collect();
        for prepare in &disk.prepares {
            let header = prepare.header();
            if header.op <= disk.checkpoint || header.op > committed {
                continue;
            }
            if header.operation == Operation::SendMessages {
                let batch = decode_prepare_slice(prepare.as_slice()).expect("durable send");
                for message in &batch {
                    let offset = batch.header.base_offset + u64::from(message.header.offset_delta);
                    if offset >= floor {
                        sends.push((
                            offset,
                            String::from_utf8(message.payload.to_vec()).expect("generated payload"),
                        ));
                    }
                }
            } else if header.operation == Operation::StoreConsumerOffset {
                let (payload, _) = split_prepared_offset(prepare.body()).expect("stored offset");
                let request =
                    StoreConsumerOffsetRequest::decode_from(payload).expect("offset request");
                let WireIdentifier::Numeric(id) = request.consumer.id else {
                    panic!("the schedule uses numeric consumers")
                };
                let key = (namespace, request.consumer.kind, id);
                if message_bus::is_auto_commit_client(header.client) {
                    let value = offsets.entry(key).or_default();
                    *value = (*value).max(request.offset);
                } else {
                    offsets.insert(key, request.offset);
                }
            }
        }
        check_prefix(node, receipts, &sends, receipts.len())?;
        for (&key, &observed) in &offsets {
            let Some(history) = self.ledger.stores.get(&key) else {
                return Err(Violation::UnaccountedOffset {
                    node,
                    key,
                    observed,
                });
            };
            if history.last() != Some(&observed) {
                return Err(Violation::OffsetMovedBackwards {
                    node,
                    key,
                    observed,
                });
            }
        }
        for (&key, &op) in &self.ledger.explicit_store_ops {
            if key.0 == namespace && op > disk.checkpoint && !offsets.contains_key(&key) {
                return Err(Violation::LostOffset { node, key });
            }
        }
        Ok(())
    }
}

#[test]
fn given_group_and_external_stores_when_power_fails_should_recover_the_latest_committed_offset() {
    let mut cluster = Cluster::build(NEGATIVE_SEED, Patience::Settle, super::Topology::Shell);
    let namespace = cluster.namespaces[0];
    cluster.send(namespace).unwrap();
    for kind in super::SHELL_OFFSET_KINDS {
        cluster.store_offset(namespace, kind, None).unwrap();
        cluster.store_offset(namespace, kind, Some(0)).unwrap();
    }
    cluster.await_caught_up(&[], SETTLE_STEPS).unwrap();
    let committed = cluster.committed_positions();
    for node in 0..NODES {
        cluster.sim.replica_crash(node);
    }
    cluster.assert_committed_disks(&committed);
    for node in 0..NODES {
        cluster.sim.replica_restart(node);
    }
    cluster.check_every_node().unwrap();
    cluster.assert_all_committed_disks();
}

#[test]
fn given_a_new_prepare_when_comparing_the_last_commit_should_ignore_only_the_uncommitted_suffix() {
    let mut cluster = Cluster::checkpointing(NEGATIVE_SEED, Patience::Settle);
    let namespace = cluster.namespaces[0];
    cluster.await_caught_up(&[], SETTLE_STEPS).unwrap();
    let (committed, checksum) = cluster.committed_positions()[&namespace];
    let primary = live_partition_primary(&cluster.sim, namespace).expect("primary");
    cluster.sim.discover_partition_contexts(&cluster.client);
    let request = cluster
        .client
        .send_messages(namespace, &[bytes::Bytes::from_static(b"later")]);
    super::isolate(&mut cluster.sim, primary, true);
    cluster
        .sim
        .submit_request(cluster.client.client_id(), primary, request.into_generic());
    assert!(
        (0..super::REPLY_STEPS).any(|_| {
            cluster.sim.step();
            cluster
                .sim
                .partition_journaled_header(usize::from(primary), namespace, committed + 1)
                .is_some()
        }),
        "the isolated primary prepared the suffix"
    );
    for _ in 0..20 {
        cluster.sim.step();
    }
    assert_eq!(
        cluster
            .sim
            .partition_consensus_state(usize::from(primary), namespace)
            .unwrap()
            .commit_min,
        committed
    );
    cluster.sim.replica_kill(primary);
    let disk = cluster.reopen_disk(primary, namespace, committed);
    assert_eq!(disk.commit_checksum, Some(checksum));
    assert_eq!(disk.head, committed + 1);
    cluster
        .check_committed(primary, namespace, &disk, committed)
        .expect("legal prepare");
    assert!(matches!(
        cluster.check_committed(primary, namespace, &disk, disk.head),
        Err(Violation::UnaccountedSend { .. })
    ));
}
