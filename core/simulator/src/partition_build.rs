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

use std::cell::RefCell;
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::io::ErrorKind;
use std::path::Path;
use std::rc::Rc;

use consensus::{MetadataHandle, PartitionsHandle, VsrState};
use futures::channel::oneshot;
use futures::executor::block_on;
use iggy_common::IggyError;
use iggy_object_store::{ObjectPrefix, TierScope};
use journal::durable_storage::DurableStorage;
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::stream::Partition;
use partitions::{
    IggyPartition, PartitionRecoveryError, StoreView, WalStorage, copy_has_prior_life,
};
use server::server_error::ServerError;
use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};
use shard::PartitionMaterialisation;
use shard::shards_table::ShardsTable;

use crate::bus::SharedSimOutbox;
use crate::deps::SimSuperblock;
use crate::{FileBackedConfig, Replica, SimReplica, disk_incarnation};

type FilePartition = IggyPartition<SharedSimOutbox, SimSuperblock>;
type BuildResult = Result<Option<BuiltPartition>, Box<ServerError>>;

/// Only the replica's executor can drive a WAL open. The simulator publishes
/// completed builds in namespace order before letting pumps drain parked frames.
pub struct FilePartitions {
    config: Rc<FileBackedConfig>,
    pending: RefCell<BTreeMap<IggyNamespace, PendingBuild>>,
}

struct PendingBuild {
    epoch: u64,
    lost_record: bool,
    result: oneshot::Receiver<BuildResult>,
}

struct BuiltPartition {
    copy: FilePartition,
    prior_life: bool,
}

impl FilePartitions {
    pub fn new(config: &Rc<FileBackedConfig>) -> Self {
        Self {
            config: Rc::clone(config),
            pending: RefCell::default(),
        }
    }

    pub fn publish_ready(&self, replica: &SimReplica) -> bool {
        let mut published = false;
        self.pending.borrow_mut().retain(|&namespace, build| {
            let Some(result) = build
                .result
                .try_recv()
                .expect("replica owns the live build task")
            else {
                return true;
            };
            // A refusal only applies to the incarnation that started the open.
            let streams = replica.shards[0].plane.metadata().mux_stm.streams();
            if streams.created_revision_for_namespace(namespace) != Some(build.epoch)
                || replica
                    .partition_superblocks
                    .borrow()
                    .get(&namespace)
                    .map(|(revision, _)| *revision)
                    != Some(build.epoch)
            {
                drop(result);
                replica.remove_partition_files(namespace);
                replica.deferred_partitions.borrow_mut().insert(namespace);
                return false;
            }
            let BuiltPartition { mut copy, prior_life } = match result {
                Ok(Some(copy)) => copy,
                Ok(None) => return false,
                Err(error) => {
                    if retryable_open(&error) {
                        replica.deferred_partitions.borrow_mut().insert(namespace);
                    }
                    tracing::warn!(namespace_raw = namespace.inner(), %error, "Cannot open the partition on simulated disk");
                    return false;
                }
            };
            if !server::attach_peer_log(&mut copy, namespace, peer_log_of(replica, namespace)) {
                return false;
            }
            let owner = replica.partition_shard(namespace);
            if let Err(error) = owner.publish_partition(namespace, copy) {
                tracing::warn!(namespace_raw = namespace.inner(), %error, "Refusing to mount a recovered partition");
                return false;
            }
            finish_history(
                replica,
                namespace,
                build.epoch,
                build.lost_record,
                prior_life,
            );
            register_partition(replica, namespace, build.epoch);
            published = true;
            false
        });
        published
    }
}

fn retryable_open(error: &ServerError) -> bool {
    if let ServerError::PartitionSuperblockIo { source, .. }
    | ServerError::PartitionCreatedRevisionIo { source, .. }
    | ServerError::PartitionPrepareWalIo { source, .. }
    | ServerError::PartitionChainRebuildIo { source, .. } = error
    {
        return matches!(
            source.kind(),
            ErrorKind::Other | ErrorKind::Interrupted | ErrorKind::WouldBlock | ErrorKind::TimedOut
        );
    }
    if let ServerError::Iggy(source) = error {
        return matches!(
            source.as_ref(),
            IggyError::CannotReadFile
                | IggyError::CannotSyncFile
                | IggyError::CannotDeleteFile
                | IggyError::CannotWriteToFile
                | IggyError::CannotCreateSegmentLogFile(_)
        );
    }
    matches!(
        error,
        ServerError::PartitionChainMissing { .. }
            | ServerError::PartitionOffsetReservationClaim { .. }
            | ServerError::PartitionRecovery(
                PartitionRecoveryError::ConsumerOffsetsLoad { .. }
                    | PartitionRecoveryError::CreateOffsetsDirectory { .. }
                    | PartitionRecoveryError::ConsumerOffsetClamp { .. }
                    | PartitionRecoveryError::Iggy(_)
            )
    )
}

impl SimReplica {
    pub(crate) fn remove_partition_files(&self, namespace: IggyNamespace) {
        let path = self.partition_path(namespace);
        let directory = Path::new(&path);
        let storage = self.partition_storage.for_lifecycle();
        block_on(async {
            if storage.exists(directory).await? {
                storage.remove_tree(directory).await?;
                if let Some(parent) = directory.parent() {
                    storage.sync_directory(parent).await?;
                }
            }
            Ok::<_, std::io::Error>(())
        })
        .expect("remove the simulated partition directory durably");
    }

    pub(super) fn clear_empty_history_fence(&self, namespace: IggyNamespace) -> bool {
        let storage = WalStorage::Injected(Rc::new(self.partition_storage.for_lifecycle()));
        let path = self.partition_path(namespace);
        block_on(partitions::state_transfer::clear_missing_with_storage(&storage, &path))
            .inspect_err(|error| {
                tracing::warn!(%error, namespace_raw = namespace.inner(), "Cannot clear the empty partition's materialization fence");
            })
            .is_ok()
    }

    pub(crate) fn partition_path(&self, namespace: IggyNamespace) -> String {
        self.partition_shard(namespace)
            .plane
            .partitions()
            .config()
            .get_partition_path(
                namespace.stream_id(),
                namespace.topic_id(),
                namespace.partition_id(),
            )
    }
}

pub fn materialise_partition(
    replica: &SimReplica,
    namespace: IggyNamespace,
    consumer_offsets_max: usize,
) -> bool {
    let owner = replica.partition_shard(namespace);
    if owner.plane.partitions().contains(&namespace)
        || replica.files.pending.borrow().contains_key(&namespace)
    {
        return true;
    }
    let Some(boot) = prepare_partition(replica, namespace, consumer_offsets_max) else {
        return false;
    };
    let epoch = boot.metadata.created_revision;
    let unbuilt =
        boot.lost_record || replica.pending_history.borrow().get(&namespace) == Some(&epoch);
    let (sender, result) = oneshot::channel();
    let _: Option<PendingBuild> = replica.files.pending.borrow_mut().insert(
        namespace,
        PendingBuild {
            epoch,
            lost_record: boot.lost_record,
            result,
        },
    );
    let config = Rc::clone(&replica.files.config);
    let storage = WalStorage::Injected(Rc::new(replica.partition_storage.clone()));
    let shard = Rc::clone(owner);
    owner.bus.spawn(async move {
        let partition = Box::pin(boot.open(&shard, namespace, storage, &config, unbuilt)).await;
        let _: Result<(), _> = sender.send(partition);
    });
    true
}

fn finish_history(
    replica: &SimReplica,
    namespace: IggyNamespace,
    epoch: u64,
    lost_record: bool,
    prior_life: bool,
) {
    if lost_record {
        replica
            .pending_history
            .borrow_mut()
            .insert(namespace, epoch);
    }
    let shard = replica.partition_shard(namespace);
    if replica.pending_history.borrow().get(&namespace) == Some(&epoch)
        && let Some(partition) = shard.plane.partitions().get_by_ns(&namespace)
    {
        partition
            .consensus()
            .set_copy_history(consensus::CopyHistory::Unbuilt);
    }
    fence_reopened_partition(replica, shard, namespace, prior_life);
}

fn register_partition(replica: &SimReplica, namespace: IggyNamespace, epoch: u64) {
    let owner = replica.shards[0].partition_shards().shard_for(&namespace);
    for shard in &replica.shards {
        shard.shards_table().insert(
            namespace,
            PartitionLocation::new(ShardId::new(owner), epoch),
        );
    }
}

struct PartitionBoot {
    first_initialization: bool,
    lost_record: bool,
    superblock: Rc<SimSuperblock>,
    recovered_state: Option<VsrState>,
    peer_prefix: Option<ObjectPrefix>,
    materialisation: PartitionMaterialisation,
    metadata: Partition,
    node: u8,
    placement: server::GroupPlacement,
    group: Option<server::ResolvedGroup>,
}

impl PartitionBoot {
    async fn open(
        self,
        shard: &Replica,
        namespace: IggyNamespace,
        storage: WalStorage,
        config: &FileBackedConfig,
        unbuilt: bool,
    ) -> BuildResult {
        let load = server::LocalPartitionBoot {
            storage: &storage,
            config: shard.plane.partitions().config(),
            limits: &config.partition,
            namespace,
            metadata: &self.metadata,
            release_floor: server::LocalPartitionBoot::published_floor(
                shard.plane.metadata().mux_stm.streams(),
                namespace,
                &self.metadata,
            ),
            peer_prefix: self.peer_prefix,
            node: self.node,
            placement: self.placement,
            first_initialization: self.first_initialization,
            runtime: self.materialisation.runtime.topic,
        };
        let mut view = None;
        let mut rebuilt = false;
        loop {
            let result = self.open_copy(shard, &load, unbuilt, view.as_ref()).await;
            match result.as_ref().map_err(AsRef::as_ref) {
                Ok(Some(_)) => {
                    self.superblock.partition_initialized.set(true);
                    return result;
                }
                Err(ServerError::PartitionChainMissing { request, .. })
                    if view.is_none() && !rebuilt =>
                {
                    let Some(reader) = shard.store_view_reader() else {
                        return result;
                    };
                    let scope = TierScope::new();
                    let Ok(Ok(answer)) = reader.read((**request).clone(), scope.token()).await
                    else {
                        return result;
                    };
                    view = Some(answer);
                }
                Err(ServerError::PartitionChainRebuilt { .. }) if !rebuilt => {
                    rebuilt = true;
                    view = None;
                }
                _ => return result,
            }
        }
    }

    async fn open_copy(
        &self,
        shard: &Replica,
        load: &server::LocalPartitionBoot<'_>,
        unbuilt: bool,
        store_view: Option<&StoreView>,
    ) -> BuildResult {
        let namespace = load.namespace;
        let state = self.recovered_state.as_ref();
        let recovered = load
            .open_wal(&shard.bus, state.map_or(0, |state| state.offset_frontier))
            .await?;
        let mut materialisation = self.materialisation.clone();
        if let Some(mut group) = self.group.clone() {
            if let Some(recovered) = &recovered {
                group = self
                    .placement
                    .recover_group(group, &recovered.persistence.0);
            }
            materialisation =
                materialisation.with_group(group.configuration, group.view_floor, group.learners);
        }
        let prior_life = copy_has_prior_life(
            self.first_initialization,
            state.is_some(),
            recovered
                .as_ref()
                .is_some_and(|recovered| recovered.persistence.0.recovered_frontier()),
        );
        let Some(recovered) = recovered else {
            return Ok(shard
                .build_file_partition(
                    namespace,
                    Rc::clone(&self.superblock),
                    state,
                    materialisation,
                    load.storage.clone(),
                    load.limits,
                )
                .await
                .map_err(ServerError::from)?
                .map(|copy| BuiltPartition { copy, prior_life }));
        };
        let Some(mut copy) = shard.new_file_partition(
            namespace,
            Rc::clone(&self.superblock),
            state,
            materialisation,
            load.limits,
        ) else {
            return Ok(None);
        };
        if unbuilt {
            copy.consensus()
                .set_copy_history(consensus::CopyHistory::Unbuilt);
        }
        load.recover(&mut copy, state, recovered, store_view)
            .await?;
        Ok(Some(BuiltPartition { copy, prior_life }))
    }
}

fn prepare_partition(
    replica: &SimReplica,
    namespace: IggyNamespace,
    consumer_offsets_max: usize,
) -> Option<PartitionBoot> {
    let streams = replica.shards[0].plane.metadata().mux_stm.streams();
    let committed = streams.with_committed_partition(namespace, Clone::clone)?;
    let epoch = committed.created_revision;
    let created_op = committed.created_op;
    let members = committed.members;
    let metadata_consensus = replica.shards[0]
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("shard 0 runs metadata consensus");
    let node = metadata_consensus.node_id();
    let transition = streams.partition_move(namespace);
    // Production builds a partition only on the nodes that store it, and on
    // the nodes an open move stages it on.
    let incoming = transition
        .as_ref()
        .is_some_and(|record| server::incoming_copy(record, node));
    if !incoming && members.is_some_and(|members| members.member(node).is_none()) {
        return None;
    }
    let moved = committed.configuration_epoch != 0 || transition.is_some();
    let Ok(placement) = server::GroupPlacement::committed(
        &committed,
        transition.as_ref(),
        metadata_consensus.replica_count(),
    ) else {
        return None;
    };
    let (superblock, first_initialization, lost_record) =
        partition_superblock(replica, namespace, epoch, created_op, metadata_consensus)?;
    let recovered_state = superblock
        .read_latest_sync()
        .map(|bytes| {
            VsrState::try_from(bytes.as_slice()).and_then(|state| {
                state.validate_group(namespace.inner(), epoch)?;
                Ok(state)
            })
        })
        .transpose()
        .inspect_err(|error| {
            tracing::warn!(namespace_raw = namespace.inner(), %error, "Invalid partition superblock");
        })
        .ok()?;
    // A group past epoch 0 or of a move runs what the server resolves for it.
    let resolved = if moved {
        match placement.resolve(
            namespace,
            epoch,
            node,
            disk_incarnation(node),
            recovered_state
                .as_ref()
                .and_then(|state| state.configuration.as_deref()),
        ) {
            Ok(resolved) => Some(resolved),
            Err(mismatch) => {
                tracing::warn!(
                    namespace_raw = namespace.inner(),
                    ?mismatch,
                    "The record of partition {} does not match its committed configuration.",
                    namespace.inner()
                );
                if first_initialization {
                    replica
                        .partition_superblocks
                        .borrow_mut()
                        .remove(&namespace);
                }
                return None;
            }
        }
    } else {
        None
    };
    let mut runtime = replica
        .partition_shard(namespace)
        .file_partition_runtime_options(namespace);
    if replica.placing_namespaces.borrow().contains(&namespace) {
        runtime.topic.places_batches = true;
        runtime.topic.long_term_log = true;
    }
    if replica.linked_namespaces.borrow().contains(&namespace) {
        runtime.topic.geo_link_shadow = true;
    }
    let materialisation =
        PartitionMaterialisation::new(epoch, committed.created_view, first_initialization, runtime)
            .with_consumer_offsets_max(consumer_offsets_max)
            .with_members(members)
            .with_created_op(created_op);
    Some(PartitionBoot {
        first_initialization,
        lost_record,
        superblock,
        recovered_state,
        peer_prefix: peer_log_of(replica, namespace).map(|(_, prefix)| prefix),
        materialisation,
        group: resolved,
        metadata: committed,
        node,
        placement,
    })
}

fn partition_superblock(
    replica: &SimReplica,
    namespace: IggyNamespace,
    epoch: u64,
    created_op: u64,
    metadata_consensus: &consensus::VsrConsensus<SharedSimOutbox>,
) -> Option<(Rc<SimSuperblock>, bool, bool)> {
    let mut stores = replica.partition_superblocks.borrow_mut();
    let record = stores.get(&namespace);
    let initialized = record.is_some_and(|(incarnation, store)| {
        *incarnation == epoch && store.partition_initialized.get()
    });
    if !initialized && metadata_consensus.is_storage_recovering() {
        return None;
    }
    let lost_record = !initialized
        && metadata_consensus
            .storage_recovery_head()
            .is_some_and(|head| created_op <= head);
    if let Some((stored, _)) = record {
        match stored.cmp(&epoch) {
            Ordering::Greater => return None,
            Ordering::Less => {
                stores.remove(&namespace);
                replica.remove_partition_files(namespace);
            }
            Ordering::Equal => {}
        }
    }
    let superblock = Rc::clone(
        &stores
            .entry(namespace)
            .or_insert_with(|| (epoch, Rc::default()))
            .1,
    );
    Some((superblock, !initialized && !lost_record, lost_record))
}

/// As a server boot does, give each build its own incarnation, and fence a
/// reopened, missing or recovering partition of a wider group.
fn fence_reopened_partition(
    replica: &SimReplica,
    owner_shard: &Replica,
    namespace: IggyNamespace,
    prior_life: bool,
) {
    let partitions = owner_shard.plane.partitions();
    let Some(partition) = partitions.get_by_ns(&namespace) else {
        return;
    };
    let consensus = partition.consensus();
    // Counted per life, and lives per restart, so no two builds share one.
    let builds = replica.partition_fences.get() + 1;
    replica.partition_fences.set(builds);
    consensus.set_incarnation(replica.metadata_incarnation + (u128::from(builds) << 96));
    partition.fence_restarted_copy(prior_life);
}

fn peer_log_of(replica: &SimReplica, namespace: IggyNamespace) -> Option<(String, ObjectPrefix)> {
    replica.shards[0]
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| {
            let stream = inner.items.get(namespace.stream_id())?;
            let topic = stream.topics.get(namespace.topic_id())?;
            server::peer_log_of(stream, topic, namespace)
        })
}

#[cfg(test)]
mod tests;
