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

//! Shard construction and the partition recovery it drives.

use crate::boot::memory::{PartitionMemory, partition_io_limits};
use crate::boot::topology::{RosterCells, TcpTopology, build_cluster_roster};
use crate::consumer_group::lease::ConsumerGroupLiveness;
use crate::dispatch::host::ServerHost;
use crate::join::JoinError;
use crate::partition_helpers::{
    ChainRecovery, LoadedPartition, LocalPartitionBoot, PartitionLoad, STORAGE_REVISION_PENDING,
    StorageDates, load_partition_or_fence,
};
use crate::server_error::ServerError;
use crate::session_manager::SessionManager;
use crate::shadow_topics::attach_peer_log;
use crate::shell::{
    ServerMetadata, ServerShard, ShellShardHandle, consensus_timers, overload_thresholds,
    repair_gap_debounce_ticks, repair_retry_ticks,
};
use configs::server::ServerConfig;
use consensus::{
    ClientTable, GroupConfiguration, HistoryRecovery, JoinMode, Learner, LearnerSet, LocalPipeline,
    MetadataRestore, PipelineEntry, ReplicaSet, Sequencer, VsrConsensus, VsrRestore, VsrState,
};
use iggy_binary_protocol::PrepareHeader;
use iggy_common::{
    EncryptorKind, IggyByteSize, IggyError, PartitionStats, ServerKeyContext, StreamEncryption,
    check_critical_options,
};
use journal::Journal;
use journal::prepare_journal::PrepareJournal;
use journal::superblock::PingPongSuperblock;
use message_bus::{IggyMessageBus, MessageBus};
use metadata::impls::metadata::{IggySnapshot, StreamsFrontend};
use metadata::stm::snapshot::Snapshot;
use metadata::stm::stream::{Partition, Streams};
use partitions::{
    IggyPartition, IggyPartitions, PartitionsConfig, RepairRingBudget, StoreViewRequest,
    StreamKeyIdentity,
};
use server_common::PartitionRuntimeOptions;
use server_common::disk_io::DiskIo;
use server_common::fatal::is_descriptor_exhaustion;
use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};
use shard::builder::IggyShardBuilder;
use shard::config::DeferredPollConfig;
use shard::metrics::ShardMetrics;
use shard::shards_table::{PapayaShardsTable, PartitionShards, ShardsTable};
use shard::{
    CoordinatorConfig, PartitionConsensusConfig, Receiver as ShardReceiver, ShardFrame,
    ShardIdentity, TaggedSender,
};
use std::cell::RefCell;
use std::collections::BTreeSet;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, error, info, warn};

const RECOVERY_PROGRESS_INTERVAL: Duration = Duration::from_secs(30);

/// A partition this shard owns, with what building it needs from metadata.
struct OwnedPartition {
    stream_id: usize,
    topic_id: usize,
    stats: Arc<PartitionStats>,
    metadata: Partition,
    runtime: PartitionRuntimeOptions,
    /// The peer's log that a partition of a shadow topic follows.
    peer_log: Option<(String, iggy_object_store::ObjectPrefix)>,
    identity: StreamKeyIdentity,
    encryption: StreamEncryption,
}

/// How boot treats an owned partition, by whether its stream key opens here.
enum OwnedPartitionKey {
    /// Build it with this encryptor, `None` for a plaintext stream.
    Build(Option<Arc<EncryptorKind>>),
    /// Leave it unbuilt, hosted nowhere on this shard, until catch-up commits
    /// a wrap this node opens.
    Defer,
}

/// A shard built for its thread, with what `shard_main` wires after the
/// build: the session manager its request plane shares and the weak
/// self-reference the host's handlers upgrade per frame, already
/// backfilled.
pub(in crate::boot) struct ShardBuild {
    pub shard: Rc<ServerShard>,
    pub sessions: Rc<RefCell<SessionManager>>,
    pub consumer_group_liveness: Rc<RefCell<ConsumerGroupLiveness>>,
    pub shard_handle: ShellShardHandle<Rc<IggyMessageBus>, PrepareJournal, IggySnapshot>,
    /// Owned namespaces left unbuilt, for the reconciler to clean up if their
    /// delete commits before they build.
    pub unbuilt: Vec<(IggyNamespace, u64)>,
    /// The unbuilt partitions whose segment chain is gone, with what each
    /// asks of the object store, for the reconciler to read.
    pub chain_rebuilds: Vec<(IggyNamespace, StoreViewRequest)>,
}

/// What a shard is built from beside its config: the recovered metadata, its
/// bus, its links to the other shards, and its metrics.
pub(in crate::boot) struct ShardParts {
    pub metadata: ServerMetadata,
    pub bus: Rc<IggyMessageBus>,
    pub senders: Vec<TaggedSender>,
    pub inbox: ShardReceiver<ShardFrame>,
    pub reply_inbox: ShardReceiver<ShardFrame>,
    pub metrics: ShardMetrics,
}

pub(in crate::boot) async fn build_shard_for_thread(
    shard_id: u16,
    total_shards: u16,
    config: &ServerConfig,
    topology: &TcpTopology,
    ShardParts {
        metadata,
        bus,
        senders,
        inbox,
        reply_inbox,
        metrics,
    }: ShardParts,
    roster_cells: &RosterCells,
    partition_memory: PartitionMemory,
) -> Result<ShardBuild, ServerError> {
    let shard_local_id = ShardId::new(shard_id);
    refuse_retired_durability(metadata.mux_stm.streams())?;
    let store = new_partition_store(
        shard_local_id,
        shard_id,
        total_shards,
        config,
        topology,
        metadata.mux_stm.streams(),
        partition_memory,
    )?;

    let (unbuilt, chain_rebuilds) = load_owned_partitions(
        metadata.mux_stm.streams(),
        &store,
        config,
        topology,
        &bus,
        &metrics,
        shard_id,
    )
    .await?;

    let shard_handle = Rc::new(RefCell::new(None));
    // Same wiring path as the simulator's shell mode: one per-shard
    // SessionManager shared by the client-request path (binds sessions)
    // and the list-clients handler (reads them). It also carries this
    // shard's cluster roster for the GetClusterMetadata read.
    let host = Rc::new(ServerHost::new(
        &bus,
        &shard_handle,
        Arc::new(config.clone()),
    ));
    let sessions = Rc::clone(host.sessions());
    let consumer_group_liveness = Rc::clone(host.consumer_group_liveness());
    sessions
        .borrow_mut()
        .set_cluster_roster(Rc::new(build_cluster_roster(
            shard_id,
            config,
            topology,
            roster_cells,
        )?));
    let shard_name = format!("server-shard-{shard_id}");
    let built = IggyShardBuilder::new(
        ShardIdentity::new(shard_id, shard_name),
        Rc::clone(&bus),
        host,
        metadata,
        store.partitions,
        senders,
        inbox,
        reply_inbox,
        config.sharding.poll_completion_capacity,
        store.shards_table,
        PartitionConsensusConfig::new(
            topology.cluster_id,
            shard::ReplicaTopology::new(topology.self_replica_id, topology.replica_count),
            Rc::clone(&bus),
        ),
        CoordinatorConfig {
            skip_shard_zero_for_clients: config.cluster.coordinator.skip_shard_zero_for_clients,
        },
        store.partition_shards.skip_shard_zero(),
        metrics,
    )
    .with_partition_io_limits(partition_io_limits(&config.sharding)?)
    .build()
    .map_err(ServerError::ShardConstruction)?;

    let shard = Rc::new(built.shard);
    configure_shard(&shard, config);
    *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
    Ok(ShardBuild {
        shard,
        sessions,
        consumer_group_liveness,
        shard_handle,
        unbuilt,
        chain_rebuilds,
    })
}

/// Refuse a stored topic that still asks for the removed `enforce_fsync`
/// option.
pub(super) fn refuse_retired_durability(streams: &Streams) -> Result<(), ServerError> {
    #[expect(
        clippy::expect_used,
        reason = "a header key parses when it has 1 to 255 bytes, and `enforce_fsync` has 13"
    )]
    let retired_key: iggy_common::HeaderKey =
        "enforce_fsync".parse().expect("retired key is valid");
    let enabled = iggy_common::HeaderValue::from(true);
    let retired_durability = streams.read(|inner| {
        inner.items.iter().find_map(|(stream_id, stream)| {
            stream.topics.iter().find_map(|(topic_id, topic)| {
                topic
                    .options
                    .get(&retired_key)
                    .is_some_and(|option| option.value == enabled)
                    .then_some((stream_id, topic_id))
            })
        })
    });
    if let Some((stream_id, topic_id)) = retired_durability {
        error!(
            stream_id,
            topic_id,
            "stored topic uses removed enforce_fsync=true. Recreate it with explicit durability in a data directory prepared for this version. No legacy durability translation is performed"
        );
        return Err(ServerError::Iggy(Box::new(
            iggy_common::IggyError::UnsupportedOptionKey("enforce_fsync".to_owned()),
        )));
    }
    Ok(())
}

/// The partitions of one shard at boot, before any is loaded: how partitions
/// spread over the shards, the store of this shard's partitions, and the
/// table that routes every partition to its shard.
struct PartitionStore {
    partition_shards: PartitionShards,
    owned_partitions_capacity: usize,
    solo: bool,
    shards_table: PapayaShardsTable,
    partitions: IggyPartitions<Rc<IggyMessageBus>>,
}

/// Size and open the partition store of shard `shard_id`. Refuses stream keys
/// and topics that this node cannot read.
fn new_partition_store(
    shard_local_id: ShardId,
    shard_id: u16,
    total_shards: u16,
    config: &ServerConfig,
    topology: &TcpTopology,
    streams: &Streams,
    partition_memory: PartitionMemory,
) -> Result<PartitionStore, ServerError> {
    let total_partitions = streams.read(|inner| {
        inner
            .items
            .iter()
            .map(|(_, stream)| {
                stream
                    .topics
                    .iter()
                    .map(|(_, topic)| topic.partitions.len())
                    .sum::<usize>()
            })
            .sum::<usize>()
    });

    let partition_shards = PartitionShards::new(
        total_shards,
        config.cluster.coordinator.skip_shard_zero_for_partitions,
    );
    // IggyPartitions holds only the partitions owned by this shard
    // (see the filter below at insert time), so the server-wide total
    // is an N-fold overshoot. `ceil(total / owning shards) * 2` is a coarse
    // upper bound that absorbs hash skew without paying the full
    // multiplier. PapayaShardsTable below stays sized to the server-wide
    // total because every shard routes every namespace.
    let owned_partitions_capacity = if shard_id < partition_shards.first_owner() {
        0
    } else {
        total_partitions
            .div_ceil(usize::from(partition_shards.owner_count()))
            .saturating_mul(2)
    };
    // Each encrypted stream holds its own key, wrapped under the server key.
    // The shards owning its partitions open it below, shard 0 opens the keys of
    // streams that own no partition.
    let key_context = Arc::new(
        ServerKeyContext::from_config(
            &config.encryption.key,
            &config.encryption.previous_keys,
            config.encryption.enabled,
        )
        .map_err(|error| ServerError::Iggy(Box::new(error)))?,
    );
    let solo = topology.is_solo();
    if shard_id == 0 {
        refuse_partitionless_stream_keys(streams, &key_context, solo)?;
    }
    refuse_unreadable_topics(streams)?;
    let partitions = IggyPartitions::with_capacity(
        shard_local_id,
        PartitionsConfig {
            messages_required_to_save: iggy_common::DEFAULT_MESSAGES_REQUIRED_TO_SAVE,
            size_of_messages_required_to_save: IggyByteSize::from(
                iggy_common::DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
            ),
            disk_io: config.partition.disk_io,
            validate_checksum: config.partition.validate_checksum,
            segment_size: IggyByteSize::from(iggy_common::DEFAULT_SEGMENT_SIZE),
            preallocate_segments: iggy_common::DEFAULT_PREALLOCATE_SEGMENTS,
            key_context,
            path_layout: partitions::PartitionPathLayout {
                streams_root: config.get_streams_path(),
            },
        },
        owned_partitions_capacity,
    )
    .with_transfer_space(crate::sysinfo_probe::transfer_space_reserve())
    .with_repair_memory(partition_memory.repair)
    .with_transfer_slots(partition_memory.transfer_slots)
    .with_checkpoint_delays(partitions::CheckpointDelays::new(
        config.partition.checkpoint_idle_delay.get_duration(),
        config.partition.checkpoint_max_delay.get_duration(),
    ));
    let partitions = match partition_budget_shares(config, partition_shards, shard_id) {
        Some((repair_ring_bytes, wal_reload_bytes)) => partitions
            .with_repair_rings(Rc::new(RepairRingBudget::new(repair_ring_bytes)))
            .with_wal_reload_budget(wal_reload_bytes),
        None => partitions,
    };
    if config.partition.disk_io == DiskIo::Direct {
        partitions.set_read_cache(crate::tiered_storage::read_cache(&config.tiered_storage));
    }
    let shards_table = PapayaShardsTable::with_capacity(total_partitions);
    Ok(PartitionStore {
        partition_shards,
        owned_partitions_capacity,
        solo,
        shards_table,
        partitions,
    })
}

/// The partitions of this node that shard `shard_id` owns. Routes every other
/// partition of this node to its shard in the shards table.
fn collect_owned_partitions(
    streams: &Streams,
    topology: &TcpTopology,
    store: &PartitionStore,
    shard_id: u16,
) -> Vec<OwnedPartition> {
    // Stream-filter inside the `read()` closure: only partitions owned by
    // this shard need the heavy (`Arc<TopicStats>` + `Partition`) clones
    // for the async `load_partition` below. Non-owning entries are pushed
    // straight into `shards_table` here, so no Vec scales with the
    // server-wide partition count.
    streams.read(|inner| {
        let mut owned = Vec::with_capacity(store.owned_partitions_capacity);
        for (_, stream) in &inner.items {
            let identity = StreamKeyIdentity {
                stream_id: stream.id,
                created_op: stream.created_op,
            };
            let mut encryption = None;
            for (topic_id, topic) in &stream.topics {
                for partition in &topic.partitions {
                    if partition
                        .replica_set(topology.replica_count)
                        .member(topology.self_replica_id)
                        .is_none()
                    {
                        continue;
                    }
                    let namespace = IggyNamespace::new(stream.id, topic_id, partition.id);
                    let owning_shard = store.partition_shards.shard_for(&namespace);
                    if owning_shard == shard_id {
                        // Shared per-partition stats from the registry: the
                        // same `Arc` backs every shard's `get_topic` reply.
                        let stats = inner.stats_registry.partition(
                            stream.id,
                            topic_id,
                            partition,
                            topic.stats.clone(),
                        );
                        owned.push(OwnedPartition {
                            stream_id: stream.id,
                            topic_id,
                            stats,
                            metadata: partition.clone(),
                            runtime: inner.partition_runtime(topic, partition),
                            peer_log: crate::shadow_topics::peer_log_of(stream, topic, namespace),
                            identity,
                            encryption: encryption
                                .get_or_insert_with(|| StreamEncryption::from(&stream.options))
                                .clone(),
                        });
                    } else {
                        store.shards_table.insert(
                            namespace,
                            PartitionLocation::new(
                                ShardId::new(owning_shard),
                                partition.created_revision,
                            ),
                        );
                    }
                }
            }
        }
        owned
    })
}

/// Load the partitions that this shard owns, and insert each into the store
/// and the shards table. Returns the partitions left unbuilt, and those of
/// them whose segment chain the reconciler rebuilds.
async fn load_owned_partitions(
    streams: &Streams,
    store: &PartitionStore,
    config: &ServerConfig,
    topology: &TcpTopology,
    bus: &Rc<IggyMessageBus>,
    metrics: &ShardMetrics,
    shard_id: u16,
) -> Result<
    (
        Vec<(IggyNamespace, u64)>,
        Vec<(IggyNamespace, StoreViewRequest)>,
    ),
    ServerError,
> {
    let owned = collect_owned_partitions(streams, topology, store, shard_id);
    // Snapshot totals were zeroed once on shard 0 before the factory
    // bundle was broadcast (see `MetadataHandoff::Owner`). All shards
    // here only add their per-partition deltas, so the shared
    // `Arc<TopicStats>` atomics race only against other atomic adds.
    let mut deferred_streams = BTreeSet::new();
    let mut unbuilt = Vec::new();
    let mut chain_rebuilds = Vec::new();
    // Partitions open once peers prove the metadata this disk recovered.
    let dates = StorageDates::read(&config.get_system_path()).await?;
    let storage_recovery_pending = dates.revision == Some(STORAGE_REVISION_PENDING);
    let mut progress = RecoveryProgress::start(shard_id, owned.len());
    for OwnedPartition {
        stream_id,
        topic_id,
        stats: partition_stats,
        metadata: partition_metadata,
        runtime: topic_runtime,
        peer_log,
        identity,
        encryption,
    } in owned
    {
        let namespace = IggyNamespace::new(stream_id, topic_id, partition_metadata.id);
        let copy = (namespace, partition_metadata.created_revision);
        // Its configuration is judged against the move and the disk identity,
        // which the reconciler reads.
        if partition_metadata.configuration_epoch != 0 || partition_metadata.transition.is_some() {
            unbuilt.push(copy);
            continue;
        }
        let encryptor = match owned_partition_key(
            &store.partitions,
            &mut deferred_streams,
            stream_id,
            identity,
            &encryption,
            store.solo,
        )? {
            OwnedPartitionKey::Build(encryptor) => encryptor,
            OwnedPartitionKey::Defer => {
                unbuilt.push(copy);
                continue;
            }
        };
        if storage_recovery_pending {
            unbuilt.push(copy);
            continue;
        }
        let load = load_partition_or_fence(
            PartitionLoad {
                config,
                dates,
                namespace,
                partition_stats,
                partition_metadata: &partition_metadata,
                release_floor: LocalPartitionBoot::published_floor(
                    streams,
                    namespace,
                    &partition_metadata,
                ),
                topic_runtime,
                peer_prefix: peer_log.as_ref().map(|(_, prefix)| *prefix),
                cluster_id: topology.cluster_id,
                self_replica_id: topology.self_replica_id,
            },
            partition_metadata.replica_set(topology.replica_count),
            Rc::clone(bus),
            &store.partitions,
            None,
        );
        let loaded = progress
            .wait(load, namespace, &store.partitions, unbuilt.len())
            .await;
        if let Ok((_, ChainRecovery::Refused)) = &loaded {
            metrics.record_chain_rebuild_refusal();
        }
        let Some(mut partition) =
            keep_loaded_partition(loaded, copy, &mut unbuilt, &mut chain_rebuilds)?
        else {
            continue;
        };
        let () = streams.read(|state| {
            shard::enforce_published_partition_release(&state.cluster.activation, &mut partition);
        });
        partition.set_encryptor(encryptor);
        if !attach_peer_log(&mut partition, namespace, peer_log)
            || store.partitions.try_insert(namespace, partition).is_err()
        {
            unbuilt.push(copy);
            continue;
        }
        store.shards_table.insert(
            namespace,
            PartitionLocation::new(ShardId::new(shard_id), partition_metadata.created_revision),
        );
    }
    progress.finish(store.partitions.len(), unbuilt.len());
    Ok((unbuilt, chain_rebuilds))
}

struct RecoveryProgress {
    shard_id: u16,
    total: usize,
    awaiting_metadata: usize,
    started: Instant,
    next: Instant,
}

impl RecoveryProgress {
    fn start(shard_id: u16, total: usize) -> Self {
        info!(target: "iggy.recovery", shard_id, total, "Starting partition recovery");
        let started = Instant::now();
        Self {
            shard_id,
            total,
            awaiting_metadata: 0,
            started,
            next: started + RECOVERY_PROGRESS_INTERVAL,
        }
    }

    const fn deferred(&self, unbuilt: usize) -> usize {
        unbuilt + self.awaiting_metadata
    }

    fn finish(self, loaded: usize, unbuilt: usize) {
        info!(
            target: "iggy.recovery",
            shard_id = self.shard_id, total = self.total, loaded, deferred = self.deferred(unbuilt),
            elapsed_ms = self.started.elapsed().as_millis(),
            "Finished partition recovery"
        );
    }

    async fn wait(
        &mut self,
        load: impl Future<Output = Result<LoadedPartition, ServerError>>,
        namespace: IggyNamespace,
        partitions: &IggyPartitions<Rc<IggyMessageBus>>,
        unbuilt: usize,
    ) -> Result<LoadedPartition, ServerError> {
        // A timeout drops only the borrow. Never restart a partially completed load.
        let mut load = pin!(load);
        loop {
            if let Ok(result) = compio::time::timeout_at(self.next, load.as_mut()).await {
                // A newer incarnation waits for metadata catch-up and must stay out of cleanup.
                if matches!(result, Ok((None, _))) && !partitions.is_tombstoned(&namespace) {
                    self.awaiting_metadata += 1;
                }
                return result;
            }
            let now = Instant::now();
            info!(
                target: "iggy.recovery",
                shard_id = self.shard_id, total = self.total,
                loaded = partitions.len(), deferred = self.deferred(unbuilt),
                stream_id = namespace.stream_id(), topic_id = namespace.topic_id(),
                partition_id = namespace.partition_id(),
                elapsed_secs = (now - self.started).as_secs(),
                "Partition recovery in progress"
            );
            self.next = now + RECOVERY_PROGRESS_INTERVAL;
        }
    }
}

/// The partition a boot load produced, or `None` when boot leaves it out.
/// A partition left for the reconciler goes into `unbuilt`, and also into
/// `chain_rebuilds` when its segment chain is gone.
fn keep_loaded_partition(
    loaded: Result<LoadedPartition, ServerError>,
    copy: (IggyNamespace, u64),
    unbuilt: &mut Vec<(IggyNamespace, u64)>,
    chain_rebuilds: &mut Vec<(IggyNamespace, StoreViewRequest)>,
) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
    let (namespace, _) = copy;
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_id = namespace.partition_id();
    match loaded {
        Ok((Some(partition), _)) => Ok(Some(partition)),
        Ok((None, _)) => Ok(None),
        // The store is out of reach until the node passes its identity
        // check, so the reconciler rebuilds the chain.
        Err(ServerError::PartitionChainMissing { request, .. }) => {
            debug!(
                stream_id,
                topic_id,
                partition_id,
                from = request.from,
                front = request.front,
                "skipping this partition at boot; the segment chain is gone, and the \
                 reconciler reads the object store for it"
            );
            chain_rebuilds.push((namespace, *request));
            unbuilt.push(copy);
            Ok(None)
        }
        // A refused claim is a failed superblock write, not damage: the
        // namespace stays materialisable, so skipping it here costs one
        // partition its start instead of the whole shard, and the
        // reconciler's addition pass retries it within a tick.
        Err(error @ ServerError::PartitionOffsetReservationClaim { .. }) => {
            error!(
                stream_id,
                topic_id,
                partition_id,
                %error,
                "skipping this partition at boot; the reconciler retries its first \
                 offset reservation claim"
            );
            unbuilt.push(copy);
            Ok(None)
        }
        Err(ServerError::PartitionSuperblockIo { dir, source })
            if !is_descriptor_exhaustion(&source) =>
        {
            error!(
                stream_id,
                topic_id,
                partition_id,
                dir = %dir.display(),
                %source,
                "skipping this partition at boot; the reconciler retries the rollback \
                 of its interrupted install"
            );
            unbuilt.push(copy);
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// Set the per-shard tunables of a built shard from the config.
fn configure_shard(shard: &ServerShard, config: &ServerConfig) {
    shard.set_deferred_poll_config(deferred_poll_config(config));
    // Repair pacing is shared by both planes' repair loops, so it is a
    // per-shard tunable set once here rather than per consensus group.
    shard.set_repair_retry_ticks(repair_retry_ticks(config));
    shard.set_repair_gap_debounce_ticks(repair_gap_debounce_ticks(config));
    shard.set_overload_thresholds(overload_thresholds(config));
    shard.set_superblock_wedged_fatal_failures(superblock_wedged_fatal_failures(config));
    shard.set_partition_io_timeout(
        config
            .cluster
            .superblock_wedged_fatal_timeout
            .get_duration(),
    );
    // The other half of the drain budget is for the started checkpoints and
    // the drain of the writers.
    shard.set_stop_checkpoint_window(config.sharding.shutdown_drain_timeout.get_duration() / 2);
    shard.set_served_segment_cache_bytes_max(
        config
            .partition
            .transfer_served_cache_bytes_max
            .as_bytes_u64(),
    );
    shard.set_partition_artifact_len_max(
        config.partition.transfer_artifact_bytes_max.as_bytes_u64(),
    );
    shard.set_repair_chunk_max(config.cluster.repair_chunk_max as u64);
    // Bounds a served state-transfer chunk. A frame above the bus ceiling is
    // rejected by the RECEIVING transport, which tears the replica connection
    // down rather than dropping one message.
    shard.set_bus_max_message_size(
        usize::try_from(config.message_bus.max_message_size.as_bytes_u64()).unwrap_or(usize::MAX),
    );
}

/// The key decision for one owned partition. A stream deferred once stays
/// deferred for its other partitions, so its key is resolved once.
fn owned_partition_key(
    partitions: &IggyPartitions<Rc<IggyMessageBus>>,
    deferred_streams: &mut BTreeSet<usize>,
    stream_id: usize,
    identity: StreamKeyIdentity,
    encryption: &StreamEncryption,
    solo: bool,
) -> Result<OwnedPartitionKey, ServerError> {
    if deferred_streams.contains(&stream_id) {
        return Ok(OwnedPartitionKey::Defer);
    }
    match partitions.resolve_stream_encryptor(identity, encryption) {
        Ok(encryptor) => Ok(OwnedPartitionKey::Build(encryptor)),
        Err(source) => {
            defer_or_refuse_stream_key(
                stream_id,
                encryption,
                &partitions.key_context(),
                source,
                solo,
            )?;
            let _: bool = deferred_streams.insert(stream_id);
            Ok(OwnedPartitionKey::Defer)
        }
    }
}

// Pin the configs-crate default literals (duplicated there to avoid a
// build-time edge onto the runtime crates) against the runtime constants,
// mirroring the message_bus IOV_MAX pin. A drift on either side fails this
// crate's build until both are reconciled.
const _: () = assert!(
    configs::metadata::DEFAULT_METADATA_PREPARE_QUEUE_DEPTH
        == consensus::PIPELINE_PREPARE_QUEUE_MAX
);
const _: () = assert!(
    configs::metadata::DEFAULT_METADATA_JOURNAL_SLOTS
        == journal::prepare_journal::DEFAULT_SLOT_COUNT
);
const _: () = assert!(
    configs::partition::DEFAULT_PARTITION_PREPARE_QUEUE_DEPTH
        == consensus::PIPELINE_PREPARE_QUEUE_MAX
);
const _: () = assert!(
    configs::partition::PARTITION_DEDUP_CLIENTS_DEFAULT == consensus::PARTITION_DEDUP_CLIENTS_MAX
);
const _: () = assert!(
    configs::partition::PARTITION_CONSUMER_OFFSETS_DEFAULT
        == partitions::DEFAULT_CONSUMER_OFFSETS_MAX
);
const _: () = assert!(
    configs::partition::PARTITION_CONSUMER_OFFSETS_CEILING
        <= iggy_binary_protocol::requests::cluster::import_partition::MAX_IMPORT_OFFSETS,
    "raise MAX_IMPORT_OFFSETS before raising PARTITION_CONSUMER_OFFSETS_CEILING"
);
const _: () = assert!(
    4 * configs::partition::PARTITION_CONSUMER_OFFSETS_CEILING
        <= partitions::CONSUMER_OFFSETS_ENTRIES_MAX as usize,
    "four ceilings fill the transfer decoder's entry budget exactly, with no headroom left; raise \
     CONSUMER_OFFSETS_ENTRIES_MAX before raising PARTITION_CONSUMER_OFFSETS_CEILING"
);
const _: () =
    assert!(configs::metadata::DEFAULT_METADATA_CLIENTS_TABLE_MAX == consensus::CLIENTS_TABLE_MAX);
const _: () = assert!(
    configs::metadata::DEFAULT_METADATA_CHANGE_LOG_RESOURCE_CAPACITY
        == metadata::change_log::DEFAULT_RESOURCE_CAPACITY
);
const _: () = assert!(
    configs::metadata::DEFAULT_METADATA_CHANGE_LOG_ACTIVITY_CAPACITY
        == metadata::change_log::DEFAULT_ACTIVITY_CAPACITY
);
const _: () = assert!(
    configs::metadata::MAX_METADATA_CHANGE_LOG_CAPACITY == metadata::change_log::MAX_CAPACITY
);
const _: () =
    assert!(configs::cluster::DEFAULT_VIEW_PROBE_ATTEMPTS_MAX == consensus::PROBE_ATTEMPTS_MAX);
const _: () = assert!(configs::cluster::MAX_CLUSTER_REPLICAS == consensus::REPLICAS_MAX);
const _: () =
    assert!(configs::partition::DEFAULT_EVICTED_RING_CAPACITY == partitions::EVICTED_RING_CAPACITY);
const _: () = assert!(
    configs::partition::DEFAULT_EVICTED_RING_BYTES_MAX == partitions::EVICTED_RING_BYTES_MAX
);
const _: () = assert!(
    configs::partition::DEFAULT_TRANSFER_ARTIFACT_BYTES_MAX
        == shard::PARTITION_ARTIFACT_LEN_DEFAULT
);
const _: () = assert!(
    configs::partition::DEFAULT_TRANSFER_SERVED_CACHE_BYTES_MAX
        == shard::SERVED_SEGMENT_CACHE_BYTES_DEFAULT
);
const _: () = assert!(configs::cluster::DEFAULT_REPAIR_CHUNK_MAX as u64 == shard::REPAIR_CHUNK_MAX);
const _: () = assert!(iggy_common::READ_CACHE_BLOCK_SIZE_MIN == partitions::DISK_POLL_CHUNK_MIN);
const _: () =
    assert!(configs::tiered_storage::READ_CACHE_BLOCK_SIZE_MAX == partitions::DISK_POLL_CHUNK_MAX);
const _: () = assert!(iggy_common::READ_AHEAD_CACHE_SHARE == iggy_object_store::AHEAD_SHARE as u64);
const _: () = assert!(iggy_common::READ_AHEAD_BLOCKS_MIN == partitions::READ_AHEAD_START_BLOCKS);
const _: () = assert!(
    configs::cluster::STATE_CHUNK_HEADER_LEN
        == size_of::<iggy_binary_protocol::consensus::StateChunkHeader>() as u64
);
// Both prepare-queue ceilings are pinned by the view-change wire, not by memory: a
// `DoViewChange` carries the sender's suffix spanning `commit..=op` with one nack
// bit and one present bit per entry, each bitset a single `u128`. The depth bounds
// `op - commit`, so a depth at or above `DVC_HEADERS_MAX` produces entries the new
// primary can neither adopt nor prove dead. Strictly less than, because the head op
// needs the reserved slot.
const _: () =
    assert!(configs::metadata::MAX_METADATA_PREPARE_QUEUE_DEPTH < consensus::DVC_HEADERS_MAX);
const _: () =
    assert!(configs::partition::MAX_PARTITION_PREPARE_QUEUE_DEPTH < consensus::DVC_HEADERS_MAX);
// `DVC_HEADERS_MAX` is a bare literal in both the wire crate, which sizes the
// bitsets, and the consensus crate, which cannot depend on it the other way around.
// Same u128, so a drift lets one side address entries the other cannot.
const _: () =
    assert!(consensus::DVC_HEADERS_MAX == iggy_binary_protocol::consensus::DVC_HEADERS_MAX);
const _: () = assert!(consensus::DVC_HEADERS_MAX == u128::BITS as usize);

/// The boot check of encrypted streams that own no partition, whose keys no
/// shard opens while building its partitions.
fn refuse_partitionless_stream_keys(
    streams: &Streams,
    key_context: &ServerKeyContext,
    solo: bool,
) -> Result<(), ServerError> {
    let unopenable: Vec<(usize, StreamEncryption, IggyError)> = streams.read(|inner| {
        inner
            .items
            .iter()
            .filter(|(_, stream)| {
                stream
                    .topics
                    .iter()
                    .all(|(_, topic)| topic.partitions.is_empty())
            })
            .filter_map(|(_, stream)| {
                let encryption = StreamEncryption::from(&stream.options);
                let source = match &encryption {
                    StreamEncryption::Plaintext => None,
                    StreamEncryption::Unavailable(error) => Some(error.clone()),
                    StreamEncryption::Wrapped(set) => key_context.open(set).err(),
                }?;
                Some((stream.id, encryption, source))
            })
            .collect()
    });
    for (stream_id, encryption, source) in unopenable {
        defer_or_refuse_stream_key(stream_id, &encryption, key_context, source, solo)?;
    }
    Ok(())
}

/// A stream key that does not open at boot. A cluster replica's metadata can
/// trail the commit point until catch-up or state transfer, so the stream waits
/// for the reconciler, which builds its partitions once a wrap this node opens
/// commits. Catch-up heals neither a node without a key nor unreadable critical
/// state, and a solo replay is the whole journal, so these refuse.
fn defer_or_refuse_stream_key(
    stream_id: usize,
    encryption: &StreamEncryption,
    key_context: &ServerKeyContext,
    source: IggyError,
    solo: bool,
) -> Result<(), ServerError> {
    let stored_kek_fingerprints = match encryption {
        StreamEncryption::Wrapped(set) => set.kek_fingerprints().join(","),
        StreamEncryption::Plaintext | StreamEncryption::Unavailable(_) => String::new(),
    };
    let error = ServerError::StreamKeyUnavailable {
        stream_id,
        stored_kek_fingerprints,
        node_kek_fingerprints: key_context.kek_fingerprints().join(","),
        source: Box::new(source),
    };
    if solo
        || !key_context.accepts_stream_keys()
        || !matches!(encryption, StreamEncryption::Wrapped(_))
    {
        return Err(error);
    }
    warn!(
        stream_id,
        %error,
        "Stream {stream_id} is not served on this node until metadata catch-up commits a wrap its keys open"
    );
    Ok(())
}

/// A topic whose critical options this build cannot read is never served, the
/// way unreadable stream state refuses boot.
pub(super) fn refuse_unreadable_topics(streams: &Streams) -> Result<(), ServerError> {
    let unreadable = streams.read(|inner| {
        inner.items.iter().find_map(|(_, stream)| {
            stream.topics.iter().find_map(|(topic_id, topic)| {
                check_critical_options(&topic.options)
                    .err()
                    .map(|error| (stream.id, topic_id, error))
            })
        })
    });
    match unreadable {
        Some((stream_id, topic_id, source)) => Err(ServerError::TopicOptionsUnavailable {
            stream_id,
            topic_id,
            source: Box::new(source),
        }),
        None => Ok(()),
    }
}

/// The shares of `shard_id` in the repair ring budget and in the WAL reload
/// budget of the node. The shards that own partitions divide both, so a shard
/// that owns none takes no share: it has nothing to charge, and its gauges
/// would add a share that the node budget does not hold.
fn partition_budget_shares(
    config: &ServerConfig,
    partition_shards: PartitionShards,
    shard_id: u16,
) -> Option<(usize, u64)> {
    (shard_id >= partition_shards.first_owner()).then(|| {
        let owners = partition_shards.owner_count();
        (
            // A share past the address space bounds nothing, as `usize::MAX` does.
            usize::try_from(config.partition.journal_memory_shard_bytes_max(owners))
                .unwrap_or(usize::MAX),
            config.partition.wal_reload_shard_bytes_max(owners),
        )
    })
}

/// The `[sharding]` deferred poll limits in the units the shard compares.
const fn deferred_poll_config(config: &ServerConfig) -> DeferredPollConfig {
    let sharding = &config.sharding;
    DeferredPollConfig {
        max_wait_us: sharding.deferred_poll_max_wait.as_micros(),
        max_pending: sharding.deferred_poll_max_pending,
        max_pending_per_session: sharding.deferred_poll_max_pending_per_session,
        max_read_bytes: sharding.deferred_poll_max_read_bytes.as_bytes_usize(),
        max_inflight_bytes: sharding.deferred_poll_max_inflight_bytes.as_bytes_usize(),
    }
}

/// `[cluster] superblock_wedged_fatal_timeout` as a consecutive-failure count,
/// which is the only shape the shard's `superblock_wedged` can compare. Zero
/// stays zero (fail-stop disabled).
fn superblock_wedged_fatal_failures(config: &ServerConfig) -> u64 {
    superblock_window_to_failures(
        config
            .cluster
            .superblock_wedged_fatal_timeout
            .get_duration(),
    )
}

/// The failure count whose arrival time is the first at or past `window`.
///
/// Walks the real retry schedule rather than dividing by the backoff cap. Only
/// the retries past warmup pin at the cap: the first six wait 20, 40, 80, 160,
/// 320 and 640 ms, so they spend 1.26 s of the window where a flat division
/// charges them six. The default 2 m window came out as 120 failures, which
/// arrive after about 114.26 s -- the fail-stop firing almost six seconds before
/// the window the operator configured.
fn superblock_window_to_failures(window: Duration) -> u64 {
    if window.is_zero() {
        return 0;
    }
    // `accept_superblock` records failure N and only then arms the wait
    // that follows it, so failure N ARRIVES at the sum of the N-1 waits before
    // it -- the first arrives at zero. The loop sums forward until the window is
    // covered, and the count that satisfies it is one past the last wait summed.
    let window_micros = window.as_micros();
    let mut elapsed = 0u128;
    let mut waits = 0u64;
    while elapsed < window_micros {
        waits += 1;
        elapsed += u128::from(superblock_retry_backoff_micros(waits));
    }
    // A window shorter than the very first retry lands here with one wait
    // summed, giving two: a threshold of one would fail-stop on the first
    // failure, before any of the window had elapsed at all.
    waits.saturating_add(1)
}

/// The wait `IggyPartition`'s superblock writer arms after its `failures`-th
/// consecutive failure.
///
/// Mirrors that arithmetic exactly. A divergence here does not fail a test, it
/// moves the fail-stop to a time no operator asked for.
fn superblock_retry_backoff_micros(failures: u64) -> u64 {
    journal::superblock::SUPERBLOCK_RETRY_BACKOFF_BASE_MICROS
        .saturating_mul(1 << failures.min(journal::superblock::SUPERBLOCK_RETRY_BACKOFF_MAX_SHIFT))
        .min(journal::superblock::SUPERBLOCK_RETRY_BACKOFF_MAX_MICROS)
}

/// Floor for the post-restart read-recovery deadline (see
/// [`recovery_barrier_deadline`]). At and below the 5s default heartbeat the
/// worst-case recovery is dominated by the heartbeat-independent term - the
/// `ViewChangeStatus` backstop plus election ceremony and suffix recommit,
/// empirically ~7s - so the scaled value must never fall under this or a
/// fast-heartbeat cluster would 503 legitimate reads mid-recovery. The backstop
/// is the configurable `[cluster] view_change_status_timeout`; raising it past
/// its 5s default is why `recovery_barrier_deadline` scales that knob in too
/// rather than leaning on this floor to cover it.
const RECOVERY_BARRIER_DEADLINE_FLOOR: Duration = Duration::from_secs(15);

/// Safety factor applied to each scaled term of the recovery deadline: a slower
/// heartbeat stretches election and suffix recommit proportionally, and a wider
/// status backstop stretches the ceremony it bounds. 3x reproduces the
/// empirically chosen 15s margin at the shared 5s default (3 x 5s = 15s) and
/// holds that factor as either knob grows.
const RECOVERY_BARRIER_MULTIPLIER: u32 = 3;

/// How long the post-restart read path waits for the recovered WAL suffix to
/// re-commit before failing loud (retryable 503): the largest of the fixed
/// floor, a `[cluster] commit_busy_heartbeat_timeout`-scaled window, and a
/// `[cluster] view_change_status_timeout`-scaled window. Both knobs feed it
/// because either, raised far past its default, stretches worst-case recovery
/// past the fixed floor; see `await_recovery_barrier` for the read-side wait.
fn recovery_barrier_deadline(heartbeat: Duration, view_change_status: Duration) -> Duration {
    // saturating: neither timeout has a config ceiling, plain `*` panics
    heartbeat
        .saturating_mul(RECOVERY_BARRIER_MULTIPLIER)
        .max(view_change_status.saturating_mul(RECOVERY_BARRIER_MULTIPLIER))
        .max(RECOVERY_BARRIER_DEADLINE_FLOOR)
}

/// Shard 0's half of a metadata recovery: everything [`metadata::impls::recovery::recover`] produced except the
/// state machine, which every shard receives through the factory bundle.
///
/// Named rather than a positional tuple: the fields are same-typed `Option<u64>`s and
/// `(u64, u128)` pairs that a reorder would silently rebind, and one of them decides
/// what view the replica boots into.
pub(in crate::boot) struct RecoveredOwnerState {
    pub(in crate::boot) journal: PrepareJournal,
    pub(in crate::boot) snapshot: Option<IggySnapshot>,
    pub(in crate::boot) last_applied_op: Option<u64>,
    pub(in crate::boot) last_journaled_op: Option<u64>,
    pub(in crate::boot) client_table: ClientTable,
    pub(in crate::boot) superblock: PingPongSuperblock,
    pub(in crate::boot) recovered_state: Option<VsrState>,
    pub(in crate::boot) snapshot_checkpoint: (u64, u128),
    pub(in crate::boot) history: HistoryRecovery,
    /// The voters `--lost-voter` asks the others to retire, a node bitmask.
    pub(in crate::boot) retirement_requests: u32,
    /// The metadata store held nothing at boot.
    pub(in crate::boot) storage_empty: bool,
    pub(super) metadata_group: Option<RestoredMetadataGroup>,
}

/// Rebuild metadata consensus from what recovery read off this replica's own disk.
///
/// Takes the recovery result, topology and config whole rather than the dozen-plus
/// scalars it needs from them: most were `u64` tick counts, where a misordered
/// argument type-checks and mistunes a timeout silently.
pub(in crate::boot) fn restore_metadata_consensus(
    owner: &RecoveredOwnerState,
    topology: &TcpTopology,
    config: &ServerConfig,
    bus: Rc<IggyMessageBus>,
) -> Result<VsrConsensus<Rc<IggyMessageBus>>, ServerError> {
    let journal = &owner.journal;
    let recovered_state = &owner.recovered_state;
    let snapshot_floor = owner
        .snapshot
        .as_ref()
        .map_or(0, IggySnapshot::sequence_number);
    let commit_watermark = owner.last_applied_op.unwrap_or(snapshot_floor);
    let restored_op = owner.last_journaled_op.unwrap_or(snapshot_floor);
    let recovery_deadline = recovery_barrier_deadline(
        config.cluster.commit_busy_heartbeat_timeout.get_duration(),
        config.cluster.view_change_status_timeout.get_duration(),
    );
    let prepare_queue_depth = config.metadata.prepare_queue_depth;

    let last_header = journal_head(journal, owner.last_journaled_op);
    let timers = consensus_timers(config);
    // Request queue keeps the stock 2x ratio over the prepare queue
    // (32 -> 64 at defaults): buffered requests are cheap relative to
    // in-flight prepares and drain as prepares commit.
    let local_pipeline =
        LocalPipeline::with_capacities(prepare_queue_depth, prepare_queue_depth * 2);
    let restore = VsrRestore {
        timers: &timers,
        // View and log_view come from the durable superblock when present.
        // A present but unreadable superblock already refused boot in
        // `recover()`, so no durable record means genuinely absent: a
        // fresh node, or one that took writes but never checkpointed or
        // changed view. The view of the last WAL prepare stands in there,
        // and raises the view of a record whose `log_view` is zero. It
        // never sets `log_view`. Inferring it is safe, since the
        // persist-before-send gate guarantees this replica never
        // externalized a view beyond what a re-probe re-derives, and it
        // re-probes as a backup.
        // `log_view` from the history certificate, not the record: an adopted
        // view whose log was never proven must not label this WAL.
        durable_view: recovered_state
            .as_ref()
            .map(|state| (state.view, owner.history.log_view())),
        view_fallback: last_header.map(|header| header.view),
        // Metadata, not a partition group: it has a journal to infer from
        // and no second plane to line up with.
        seed_view: None,
        // Fresh random incarnation each boot, so a StartView addressed to
        // a previous incarnation still in flight is ignored
        // (`handle_start_view` guard). `| 1` guarantees the non-zero the
        // guard treats as set. The deterministic simulator overrides this
        // with a seed-derived value bumped per restart.
        incarnation: Some(rand::random::<u128>() | 1),
        join: metadata_voter_join(topology.replica_count),
    };
    let retired_nodes = bus.retired_nodes();
    if owner.metadata_group.is_some() {
        let slot = topology.self_replica_id;
        info!(
            slot,
            snapshot_op = snapshot_floor,
            journal_op = restored_op,
            "Node {slot} recovered metadata from snapshot op {snapshot_floor} and the journal through op {restored_op}."
        );
    }
    let consensus = restore_metadata_group(
        topology,
        owner.metadata_group.as_ref(),
        bus,
        local_pipeline,
        restore,
    )?;
    restore_retirements(&consensus, owner, topology.self_replica_id, retired_nodes);
    // Only a disk minted in this boot cannot be an old copy of one that voted.
    let first_life = topology
        .admission
        .as_ref()
        .is_some_and(|admission| admission.disk_minted);
    if !first_life {
        consensus.fence_entry();
    }
    if consensus.replica_count() > 1 {
        consensus.require_recovery_view();
    }
    consensus.sequencer().set_sequence(restored_op);
    consensus.restore_history(
        owner.history,
        last_header.map_or((snapshot_floor, 0), |header| (header.op, header.checksum)),
        recovered_state.as_ref(),
    );
    // Replay already applies the entire journal for a singleton. After
    // promotion the original roster can still have one entry, but the
    // journal head may be ahead of what the state machine applied.
    // The commit point is restored from the WAL's embedded watermark (each
    // journaled prepare carries the primary's commit at send time), NOT from
    // the journal head: journaled does not imply committed, and claiming
    // commit for the un-quorum'd tail both risks split-brain on a later view
    // change and starves the tail of re-replication (it would live in no
    // pipeline). The suffix `(commit_watermark, restored_op]` is re-pipelined
    // below when this replica is the recovered view's primary.
    //
    // TODO(hubcio): the watermark is a lower bound (the last entry stamps
    // the commit point as of its send). Persisting an explicit (view,
    // commit_op) watermark on the commit path would tighten recovery and
    // allow refusing boot on an excessive gap; a backup that recovered a
    // LONGER tail than the cluster's primary still needs uncommitted-suffix
    // truncation when conflicting ops arrive (message repair milestone).
    consensus.restore_commit_state(commit_watermark, commit_watermark);
    if let Some(header) = last_header {
        consensus.set_last_prepare_checksum(header.checksum);
        consensus.observe_prepare_timestamp(header.timestamp);
    }

    // The WAL's tail past the watermark is prepared-but-not-provably-committed
    // state. Until the cluster confirms it (re-pipelined below on a resumed
    // primary; via StartView adoption + the local commit walk on a rejoined
    // backup), serving reads would show pre-restart state that clients already
    // saw acked -- gate them on the barrier regardless of role. If the suffix
    // never re-commits cluster-wide, the read path fails loud with a retryable
    // 503 once the paired deadline expires (`await_recovery_barrier`).
    if commit_watermark < restored_op {
        consensus.set_recovery_barrier(restored_op);
        consensus.set_recovery_deadline(recovery_deadline);
    }

    // Re-pipeline the prepared-but-uncommitted suffix so the primary's
    // retransmit machinery re-replicates it and quorum can (re-)commit it.
    // A backup's suffix stays journal-only: the primary's traffic either
    // confirms it (re-forward + re-ack path) or supersedes it.
    if consensus.is_primary()
        && !consensus.has_ceded_primaryship()
        && commit_watermark < restored_op
    {
        repipeline_uncommitted_suffix(
            &consensus,
            journal,
            commit_watermark,
            restored_op,
            topology.self_replica_id,
        );
    }

    consensus.restore_adopted_view(
        recovered_state
            .as_ref()
            .and_then(|state| state.adopted_view.as_ref()),
    );
    consensus.resume_adopted_view();
    Ok(consensus)
}

/// The newest prepare header in `journal`, not past `last_journaled_op`.
fn journal_head(journal: &PrepareJournal, last_journaled_op: Option<u64>) -> Option<PrepareHeader> {
    // An entering node's replay stopped at the cut, and its head is there.
    journal
        .last_op()
        .map(|op| last_journaled_op.map_or(op, |replayed| op.min(replayed)))
        .and_then(|op| usize::try_from(op).ok())
        .and_then(|op| journal.header(op).map(|header| *header))
}

/// Put the recovered suffix `(commit_watermark, restored_op]` back into the
/// pipeline of a resumed primary, acknowledged by this replica, and arm its
/// retransmit.
fn repipeline_uncommitted_suffix(
    consensus: &VsrConsensus<Rc<IggyMessageBus>>,
    journal: &PrepareJournal,
    commit_watermark: u64,
    restored_op: u64,
    self_replica_id: u8,
) {
    info!(
        commit_watermark,
        restored_op, "re-pipelining recovered uncommitted metadata suffix"
    );
    consensus.with_pipeline_mut(|pipeline| {
        #[expect(
            clippy::cast_possible_truncation,
            reason = "Journal::header takes the op as a usize, which holds every op on the 64-bit \
                      targets the server builds for"
        )]
        for op in (commit_watermark + 1)..=restored_op {
            let Some(header) = journal.header(op as usize) else {
                warn!(
                    op,
                    "recovered journal suffix has a gap; stopping re-pipeline"
                );
                break;
            };
            let mut entry = PipelineEntry::new(*header);
            let _: usize = entry.add_ack(self_replica_id);
            pipeline.push(entry);
        }
    });
    // These went in through `Pipeline::push`, not `push_prepare_entry`, and `init`
    // no longer arms the timer: without this the recovered suffix sits in the
    // pipeline with nothing driving its retransmit.
    consensus.sync_prepare_timeout();
}

/// Hand metadata consensus the voters this node retired, the retirements
/// `--lost-voter` asks for, and whether its store began empty.
fn restore_retirements(
    consensus: &VsrConsensus<Rc<IggyMessageBus>>,
    owner: &RecoveredOwnerState,
    node: u8,
    retired_nodes: u32,
) {
    consensus.set_storage_empty(owner.storage_empty);
    consensus.note_retired_nodes(retired_nodes);
    if owner.retirement_requests == 0 {
        return;
    }
    let nodes: Vec<u8> = (0..u8::try_from(u32::BITS).unwrap_or(u8::MAX))
        .filter(|slot| owner.retirement_requests & (1 << slot) != 0)
        .collect();
    warn!(
        replica = node,
        "Node {node} asks the other voters to retire nodes {nodes:?} as lost. An operation that \
         only they and writes this node lost held is gone, and they rejoin only with an empty \
         data directory."
    );
    consensus.set_retirement_requests(owner.retirement_requests);
}

/// Resolve the opening group once so the storage gate and consensus use
/// the same voters. A pending transition still opens its source group.
pub(super) struct RestoredMetadataGroup {
    pub(super) configuration: GroupConfiguration,
    pub(super) learner: Option<Learner>,
}

/// Only an original voter without a durable configuration uses the static roster.
pub(super) fn resolve_metadata_group(
    topology: &TcpTopology,
    role: &MetadataRestore,
    transition_source: Option<&GroupConfiguration>,
) -> Result<Option<RestoredMetadataGroup>, ServerError> {
    let slot = topology.self_replica_id;
    let (configuration, learner) = match *role {
        MetadataRestore::Static => {
            let voters = ReplicaSet::all(topology.replica_count);
            let Some(admission) = &topology.admission else {
                return Ok(None);
            };
            info!(slot, storage_incarnation = %admission.storage_incarnation, "Node {slot} runs as a learner of the metadata group.");
            (
                admission
                    .learner_configuration()?
                    .unwrap_or_else(|| GroupConfiguration::derived(voters)),
                Some(Learner {
                    node: slot,
                    incarnation: admission.storage_incarnation,
                }),
            )
        }
        MetadataRestore::Voter {
            configuration,
            entry_view: None,
        } => {
            info!(slot, epoch = %configuration.epoch(), "Node {slot} votes in metadata configuration epoch {} with voters {:?}.", configuration.epoch(), configuration.members().nodes());
            (configuration, None)
        }
        MetadataRestore::Voter {
            configuration,
            entry_view: Some(view),
        } => entering_metadata_role(slot, view, &configuration, transition_source)?,
        MetadataRestore::Learner {
            source,
            learner,
            target_epoch,
        } => {
            info!(
                slot,
                "Node {slot} learns the metadata group until it enters epoch {target_epoch}."
            );
            (source, Some(learner))
        }
        MetadataRestore::Retiring => return Err(ServerError::MetadataGroupLeft { node: slot }),
        MetadataRestore::Repair { recorded } => {
            return Err(ServerError::MetadataRepairPending {
                node: slot,
                epoch: recorded.into(),
            });
        }
    };
    Ok(Some(RestoredMetadataGroup {
        configuration,
        learner,
    }))
}

fn restore_metadata_group(
    topology: &TcpTopology,
    group: Option<&RestoredMetadataGroup>,
    bus: Rc<IggyMessageBus>,
    pipeline: LocalPipeline,
    restore: VsrRestore<'_>,
) -> Result<VsrConsensus<Rc<IggyMessageBus>>, ServerError> {
    let slot = topology.self_replica_id;
    let metadata_group = server_common::sharding::METADATA_GROUP;
    let Some(&RestoredMetadataGroup {
        configuration,
        learner,
    }) = group
    else {
        return Ok(VsrConsensus::restored(
            topology.cluster_id,
            slot,
            ReplicaSet::all(topology.replica_count),
            metadata_group,
            bus,
            pipeline,
            restore,
        ));
    };
    if let Some(learner) = learner {
        let learners = LearnerSet::new(&configuration.members(), &[learner])
            .map_err(|source| JoinError::LearnerSet { slot, source })?;
        VsrConsensus::restored_learner(
            topology.cluster_id,
            slot,
            configuration,
            learners,
            metadata_group,
            bus,
            pipeline,
            restore,
        )
        .map_err(|source| JoinError::Learner { slot, source }.into())
    } else {
        VsrConsensus::restored_voter(
            topology.cluster_id,
            slot,
            configuration,
            LearnerSet::EMPTY,
            metadata_group,
            bus,
            pipeline,
            VsrRestore {
                join: metadata_voter_join(configuration.members().len()),
                ..restore
            },
        )
        .map_err(|source| ServerError::MetadataRole { node: slot, source })
    }
}

const fn metadata_voter_join(voters: u8) -> JoinMode {
    if voters == 1 {
        JoinMode::Init
    } else {
        JoinMode::ProbeAsBackup {
            await_state_transfer: true,
        }
    }
}

fn entering_metadata_role(
    slot: u8,
    view: u32,
    configuration: &GroupConfiguration,
    source: Option<&GroupConfiguration>,
) -> Result<(GroupConfiguration, Option<Learner>), ServerError> {
    let pending = || ServerError::MetadataEntryPending { node: slot, view };
    let source = source.copied().ok_or_else(pending)?;
    info!(
        slot,
        view,
        "Node {slot} restores metadata configuration epoch {} and enters epoch {} at view {view} once it holds the cut.",
        source.epoch(),
        configuration.epoch()
    );
    let learner = if source.members().member(slot).is_some() {
        None
    } else {
        let member = configuration.members().member(slot).ok_or_else(pending)?;
        let incarnation = configuration
            .incarnations()
            .get(usize::from(member))
            .copied()
            .ok_or_else(pending)?;
        Some(Learner {
            node: slot,
            incarnation,
        })
    };
    Ok((source, learner))
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each \
              step"
)]
mod tests {
    use super::*;
    use crate::boot::topology::resolve_tcp_topology;
    use crate::dispatch::test_support::{TestMux, prepare_message};
    use crate::join::JoinRecord;
    use consensus::ConfigurationEpoch;
    use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
    use iggy_binary_protocol::requests::streams::CreateStreamRequest;
    use iggy_binary_protocol::requests::topics::{
        CreateTopicRequest, CreateTopicWithAssignmentsRequest,
    };
    use iggy_binary_protocol::{Operation, WireEncode, WireIdentifier, WireName, WireOptions};
    use iggy_common::StorageIncarnation;
    use iggy_common::wire_conversions::resource_options_to_wire;
    use iggy_common::{
        HeaderKey, HeaderValue, OptionKey, OptionValue, OptionsProvenance, ResourceOptions,
        StreamEncryptionKey, StreamKeyOrigin, WrapSet,
    };
    use message_bus::replica::auth;
    use metadata::stm::StateMachine as _;

    const CONFIG_KEY: &str = "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=";

    #[compio::test]
    async fn given_a_join_record_when_restoring_metadata_consensus_should_fence_only_the_reloaded_learner()
     {
        let directory = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.cluster.join.enabled = true;
        let fresh = JoinRecord {
            configuration: None,
            cluster: auth::cluster_domain_id(&config.cluster.name),
            operation_id: 9,
            slot: 2,
            storage_incarnation: StorageIncarnation::from(7),
            endpoint: "127.0.0.1:18072".parse().unwrap(),
            directory_revision: 9,
            voters: Vec::new(),
            disk_minted: true,
        };
        fresh.publish(directory.path()).await.unwrap();
        let restored = JoinRecord::load(directory.path()).unwrap().unwrap();
        for (admission, fenced) in [(fresh, false), (restored, true)] {
            let topology = resolve_tcp_topology(&config, Some(2), Some(admission)).unwrap();
            let owner = RecoveredOwnerState {
                journal: PrepareJournal::open(&directory.path().join("journal.wal"), 0)
                    .await
                    .unwrap(),
                snapshot: None,
                last_applied_op: None,
                last_journaled_op: None,
                client_table: ClientTable::new(consensus::CLIENTS_TABLE_MAX),
                superblock: PingPongSuperblock::open(directory.path()).await.unwrap(),
                recovered_state: None,
                snapshot_checkpoint: (0, 0),
                history: HistoryRecovery::Certified {
                    view: 0,
                    truncate_from: None,
                },
                retirement_requests: 0,
                storage_empty: true,
                metadata_group: resolve_metadata_group(&topology, &MetadataRestore::Static, None)
                    .unwrap(),
            };
            let consensus = restore_metadata_consensus(
                &owner,
                &topology,
                &config,
                Rc::new(IggyMessageBus::new(0)),
            )
            .unwrap();
            assert!(consensus.is_learner());
            assert_eq!(consensus.entry_fenced(), fenced);
        }
    }

    #[test]
    fn given_superblock_io_error_when_loading_at_boot_should_defer_only_non_descriptor_errors() {
        let namespace = IggyNamespace::new(1, 2, 3);
        let copy = (namespace, 7);
        let dir = std::path::PathBuf::from("/tmp/partition-boot-test");

        let mut unbuilt = Vec::new();
        let mut chain_rebuilds = Vec::new();
        let io_err: Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> =
            keep_loaded_partition(
                Err(ServerError::PartitionSuperblockIo {
                    dir: dir.clone(),
                    source: std::io::Error::from_raw_os_error(nix::errno::Errno::EIO as i32),
                }),
                copy,
                &mut unbuilt,
                &mut chain_rebuilds,
            );
        assert!(
            matches!(io_err, Ok(None)),
            "EIO during install rollback must defer the partition instead of failing boot: {io_err:?}"
        );
        assert_eq!(unbuilt, vec![copy]);

        let mut unbuilt_emfile = Vec::new();
        let emfile_err = keep_loaded_partition(
            Err(ServerError::PartitionSuperblockIo {
                dir,
                source: std::io::Error::from_raw_os_error(nix::errno::Errno::EMFILE as i32),
            }),
            copy,
            &mut unbuilt_emfile,
            &mut chain_rebuilds,
        );
        assert!(
            matches!(emfile_err, Err(ServerError::PartitionSuperblockIo { .. })),
            "EMFILE must still fail boot: {emfile_err:?}"
        );
        assert_eq!(unbuilt_emfile, Vec::new());
    }

    #[test]
    fn given_a_durable_metadata_role_when_restoring_the_group_should_follow_it_over_a_stale_roster()
    {
        let configuration = GroupConfiguration::new(
            ConfigurationEpoch::from(2),
            ReplicaSet::new(&[0, 7, 31]).expect("members"),
            &[0x10, 0x17, 0x2F].map(StorageIncarnation::from),
        )
        .expect("configuration");
        let topology = TcpTopology {
            admission: None,
            cluster_id: 1,
            self_replica_id: 31,
            replica_count: 3,
            client_listen_addr: "127.0.0.1:8090".parse().expect("address"),
            replica_listen_addr: None,
            ws_listen_addr: None,
            quic_listen_addr: None,
            http_listen_addr: None,
            tcp_tls_listen_addr: None,
            peers: Vec::new(),
        };
        let timers = consensus_timers(&ServerConfig::default());
        let restore_as = |role: &MetadataRestore, source: Option<&GroupConfiguration>| {
            restore_metadata_group(
                &topology,
                resolve_metadata_group(&topology, role, source)?.as_ref(),
                Rc::new(IggyMessageBus::new(0)),
                LocalPipeline::new(),
                VsrRestore {
                    timers: &timers,
                    durable_view: None,
                    view_fallback: None,
                    seed_view: None,
                    incarnation: Some(3),
                    join: JoinMode::Init,
                },
            )
        };

        let voter = restore_as(
            &MetadataRestore::Voter {
                configuration,
                entry_view: None,
            },
            None,
        )
        .expect("a voter of its durable configuration");
        assert_eq!(voter.members().nodes(), &[0, 7, 31]);
        assert_eq!((voter.node_id(), voter.replica()), (31, 2));
        assert_eq!(voter.configuration_epoch(), 2);
        assert!(matches!(
            restore_as(&MetadataRestore::Retiring, None),
            Err(ServerError::MetadataGroupLeft { node: 31 })
        ));
        let entering = MetadataRestore::Voter {
            configuration,
            entry_view: Some(9),
        };
        assert!(matches!(
            restore_as(&entering, None),
            Err(ServerError::MetadataEntryPending { node: 31, view: 9 })
        ));
        let source = GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            ReplicaSet::new(&[0, 7]).expect("members"),
            &[0x10, 0x17].map(StorageIncarnation::from),
        )
        .expect("source");
        let learner = restore_as(&entering, Some(&source))
            .expect("a promoted node restores the source until it enters");
        assert_eq!(learner.members().nodes(), &[0, 7]);
        assert_eq!((learner.node_id(), learner.configuration_epoch()), (31, 1));
        assert!(learner.is_learner());

        let sole = |epoch| {
            GroupConfiguration::new(
                ConfigurationEpoch::from(epoch),
                ReplicaSet::new(&[31]).expect("sole voter"),
                &[StorageIncarnation::from(0x2F)],
            )
            .expect("sole voter")
        };
        let growing = restore_as(&entering, Some(&sole(1))).expect("reopen sole source voter");
        assert_eq!(growing.replica_count(), 1);
        assert!(!growing.is_learner());
        let shrinking = restore_as(
            &MetadataRestore::Voter {
                configuration: sole(3),
                entry_view: Some(10),
            },
            Some(&configuration),
        )
        .expect("reopen multi-voter source");
        assert_eq!(shrinking.replica_count(), 3);
        assert!(!shrinking.is_learner());
    }

    #[test]
    fn given_default_server_config_when_converting_deferred_poll_limits_should_match_shard_defaults()
     {
        assert_eq!(
            deferred_poll_config(&ServerConfig::default()),
            DeferredPollConfig::default()
        );
    }
    const OTHER_CONFIG_KEY: &str = "AQIDBAUGBwgJCgsMDQ4PEBESExQVFhcYGRobHB0eHyA=";

    #[test]
    fn given_a_shard_that_owns_no_partition_when_dividing_the_partition_budgets_should_take_no_share()
     {
        const SHARDS: u16 = 4;
        let config = ServerConfig::default();
        let node_budgets = (
            config
                .partition
                .journal_memory_node_bytes_max
                .as_bytes_u64(),
            config.partition.wal_reload_node_bytes_max.as_bytes_u64(),
        );
        for skip_shard_zero in [false, true] {
            let partition_shards = PartitionShards::new(SHARDS, skip_shard_zero);
            let shares: Vec<_> = (0..SHARDS)
                .map(|shard_id| partition_budget_shares(&config, partition_shards, shard_id))
                .collect();
            assert_eq!(shares[0].is_none(), skip_shard_zero);
            let taken = shares.iter().flatten().fold((0, 0), |taken, share| {
                (taken.0 + u64::try_from(share.0).unwrap(), taken.1 + share.1)
            });
            let owners = partition_shards.owner_count();
            assert_eq!(shares.iter().flatten().count(), usize::from(owners));
            let owners = u64::from(owners);
            assert!(
                taken.0 <= node_budgets.0 && taken.0 + owners > node_budgets.0,
                "the repair ring shares add up to the node budget: {taken:?}"
            );
            assert!(
                taken.1 <= node_budgets.1 && taken.1 + owners > node_budgets.1,
                "the WAL reload shares add up to the node budget: {taken:?}"
            );
        }
    }

    #[test]
    fn given_topic_with_unknown_critical_option_when_booting_should_refuse_it() {
        let future_key = HeaderKey::try_from("a_future_key").expect("key fits");
        let unreadable = ResourceOptions::from([
            (
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::explicit(HeaderValue::try_from("a_future_key").expect("marker fits")),
            ),
            (future_key, OptionValue::explicit(HeaderValue::from(7u64))),
        ]);
        for (derived, refused) in [(ResourceOptions::new(), false), (unreadable, true)] {
            let mux = TestMux::default();
            mux.users().ensure_root_user("iggy", "hash");
            mux.update(prepare_message(
                Operation::CreateStream,
                1,
                1,
                &CreateStreamRequest {
                    name: WireName::new("stream").expect("name fits"),
                    options: WireOptions::empty(),
                }
                .to_bytes(),
            ))
            .expect("stream create applies");
            mux.update(prepare_message(
                Operation::CreateTopicWithAssignments,
                1,
                2,
                &CreateTopicWithAssignmentsRequest {
                    request: CreateTopicRequest {
                        stream_id: WireIdentifier::numeric(0),
                        partitions_count: 1,
                        name: WireName::new("topic").expect("name fits"),
                        options: WireOptions::empty(),
                    },
                    derived_options: resource_options_to_wire(&derived, OptionsProvenance::All)
                        .expect("options encode"),
                    partitions: vec![CreatedPartitionAssignment {
                        partition_id: 0,
                        consensus_group_id: 1,
                        initial_view: 0,
                        members: Vec::new(),
                    }],
                    initial_segments_count: 1,
                }
                .to_bytes(),
            ))
            .expect("topic create applies");

            let result = refuse_unreadable_topics(mux.streams());

            assert_eq!(
                matches!(
                    result,
                    Err(ServerError::TopicOptionsUnavailable {
                        stream_id: 0,
                        topic_id: 0,
                        ..
                    })
                ),
                refused,
                "{result:?}"
            );
        }
    }

    #[test]
    fn given_stream_key_that_does_not_open_when_booting_should_refuse_only_a_complete_replay() {
        let stream_context = ServerKeyContext::from_config(CONFIG_KEY, &[], true).expect("key");
        let key = StreamEncryptionKey::try_from([1; 32].as_slice()).expect("32 bytes");
        let set = WrapSet::from(
            stream_context
                .wrap(&key, StreamKeyOrigin::Server)
                .expect("wraps"),
        );
        let wrapped = ResourceOptions::from([(
            HeaderKey::from(OptionKey::EncryptionKeyWrapped),
            OptionValue::explicit(HeaderValue::try_from(set.as_ref()).expect("set fits")),
        )]);
        let unreadable = ResourceOptions::from([(
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::explicit(HeaderValue::try_from("a_future_key").expect("marker fits")),
        )]);
        let plaintext = ResourceOptions::new();
        let same_key = ServerKeyContext::from_config(CONFIG_KEY, &[], true).expect("key");
        let other_key = ServerKeyContext::from_config(OTHER_CONFIG_KEY, &[], true).expect("key");
        let no_key = ServerKeyContext::disabled();
        for (options, node_context, solo, refused) in [
            (&wrapped, &same_key, true, false),
            (&wrapped, &same_key, false, false),
            (&wrapped, &other_key, true, true),
            (&wrapped, &other_key, false, false),
            (&wrapped, &no_key, true, true),
            (&wrapped, &no_key, false, true),
            (&plaintext, &no_key, true, false),
            (&plaintext, &no_key, false, false),
            (&unreadable, &same_key, true, true),
            (&unreadable, &same_key, false, true),
        ] {
            let mux = TestMux::default();
            mux.users().ensure_root_user("iggy", "hash");
            mux.update(prepare_message(
                Operation::CreateStream,
                1,
                1,
                &CreateStreamRequest {
                    name: WireName::new("stream").expect("name fits"),
                    options: resource_options_to_wire(options, OptionsProvenance::All)
                        .expect("options encode"),
                }
                .to_bytes(),
            ))
            .expect("stream create applies");

            let result = refuse_partitionless_stream_keys(mux.streams(), node_context, solo);

            assert_eq!(
                matches!(
                    result,
                    Err(ServerError::StreamKeyUnavailable { stream_id: 0, .. })
                ),
                refused,
                "node keys {:?}, solo {solo}: {result:?}",
                node_context.kek_fingerprints()
            );
        }
    }

    #[test]
    fn given_stream_key_that_does_not_open_when_deciding_owned_partitions_should_leave_them_unbuilt()
     {
        let stream_context = ServerKeyContext::from_config(CONFIG_KEY, &[], true).expect("key");
        let key = StreamEncryptionKey::try_from([1; 32].as_slice()).expect("32 bytes");
        let set = WrapSet::from(
            stream_context
                .wrap(&key, StreamKeyOrigin::Server)
                .expect("wraps"),
        );
        let wrapped = StreamEncryption::from(&ResourceOptions::from([(
            HeaderKey::from(OptionKey::EncryptionKeyWrapped),
            OptionValue::explicit(HeaderValue::try_from(set.as_ref()).expect("set fits")),
        )]));
        let identity = StreamKeyIdentity {
            stream_id: 0,
            created_op: 1,
        };
        let node_partitions = |config_key: &str| {
            IggyPartitions::new(
                ShardId::new(0),
                PartitionsConfig {
                    messages_required_to_save: 1,
                    size_of_messages_required_to_save: IggyByteSize::from(1024_u64),
                    disk_io: server_common::disk_io::DiskIo::Buffered,
                    validate_checksum: true,
                    segment_size: IggyByteSize::from(iggy_common::DEFAULT_SEGMENT_SIZE),
                    preallocate_segments: false,
                    key_context: Arc::new(
                        ServerKeyContext::from_config(config_key, &[], true).expect("key"),
                    ),
                    path_layout: partitions::PartitionPathLayout {
                        streams_root: "/var/lib/iggy/streams".to_owned(),
                    },
                },
            )
        };

        let other_key = node_partitions(OTHER_CONFIG_KEY);
        let mut deferred = BTreeSet::new();
        for _ in 0..2 {
            let decision =
                owned_partition_key(&other_key, &mut deferred, 0, identity, &wrapped, false);
            assert!(matches!(decision, Ok(OwnedPartitionKey::Defer)));
        }
        assert_eq!(deferred, BTreeSet::from([0]));
        assert!(matches!(
            owned_partition_key(
                &other_key,
                &mut BTreeSet::new(),
                0,
                identity,
                &wrapped,
                true
            ),
            Err(ServerError::StreamKeyUnavailable { stream_id: 0, .. })
        ));

        let same_key = node_partitions(CONFIG_KEY);
        let mut deferred = BTreeSet::new();
        assert!(matches!(
            owned_partition_key(&same_key, &mut deferred, 0, identity, &wrapped, false),
            Ok(OwnedPartitionKey::Build(Some(_)))
        ));
        assert!(matches!(
            owned_partition_key(
                &same_key,
                &mut deferred,
                1,
                identity,
                &StreamEncryption::Plaintext,
                false
            ),
            Ok(OwnedPartitionKey::Build(None))
        ));
        assert!(deferred.is_empty());
    }

    #[test]
    fn partition_runtime_and_server_use_the_same_fixed_directory_layout() {
        let server = ServerConfig {
            path: "/var/lib/iggy".to_owned(),
            ..ServerConfig::default()
        };
        let partition = PartitionsConfig {
            messages_required_to_save: iggy_common::DEFAULT_MESSAGES_REQUIRED_TO_SAVE,
            size_of_messages_required_to_save: IggyByteSize::from(
                iggy_common::DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
            ),
            disk_io: server.partition.disk_io,
            validate_checksum: server.partition.validate_checksum,
            segment_size: IggyByteSize::from(iggy_common::DEFAULT_SEGMENT_SIZE),
            preallocate_segments: iggy_common::DEFAULT_PREALLOCATE_SEGMENTS,
            key_context: Arc::default(),
            path_layout: partitions::PartitionPathLayout {
                streams_root: server.get_streams_path(),
            },
        };
        for (stream, topic, id) in [(0, 0, 0), (1, 2, 3), (23, 45, 67)] {
            assert_eq!(
                server.get_partition_path(stream, topic, id),
                partition.get_partition_path(stream, topic, id)
            );
        }
    }

    #[test]
    fn superblock_fatal_window_converts_to_capped_backoff_retries() {
        assert_eq!(
            superblock_window_to_failures(Duration::ZERO),
            0,
            "zero window must stay the disabled sentinel"
        );
        assert_eq!(
            superblock_window_to_failures(Duration::from_mins(2)),
            126,
            "the six warmup retries spend 1.26s, not 6s: 120 would fire at ~114.26s"
        );
        assert_eq!(
            superblock_window_to_failures(Duration::from_secs(30)),
            36,
            "the configured floor for a nonzero window"
        );
        assert_eq!(
            superblock_window_to_failures(Duration::from_micros(500)),
            2,
            "a window shorter than the first retry must not fail-stop on the \
             very first failure, before any of it elapsed"
        );
    }

    /// The threshold is a floor on elapsed time, never a ceiling: the failure it
    /// names must arrive at or after the configured window, and its predecessor
    /// must arrive before it. Walked against the writer's own schedule.
    #[test]
    fn given_a_fatal_window_when_converted_should_never_fire_before_it_elapses() {
        for window in [
            Duration::from_secs(30),
            Duration::from_secs(45),
            Duration::from_mins(2),
            Duration::from_mins(10),
        ] {
            let threshold = superblock_window_to_failures(window);
            // Failure N arrives at the sum of the N-1 waits before it.
            let arrival = |count: u64| -> u128 {
                (1..count)
                    .map(|wait| u128::from(superblock_retry_backoff_micros(wait)))
                    .sum()
            };
            assert!(
                arrival(threshold) >= window.as_micros(),
                "{window:?}: failure {threshold} arrives at {}us, inside the window",
                arrival(threshold)
            );
            assert!(
                arrival(threshold - 1) < window.as_micros(),
                "{window:?}: failure {} already covers the window, so {threshold} is late",
                threshold - 1
            );
        }
    }

    #[test]
    fn default_heartbeat_values_match_consensus_constants() {
        // The config defaults are strings in core/server/config.toml, so no
        // static assert can pin them. The simulator and replicas without a
        // config run on the built-in schedule.
        let config = configs::server::ServerConfig::default();
        assert_eq!(
            crate::shell::heartbeat_schedule(&config),
            consensus::HeartbeatSchedule::default(),
            "a [cluster] heartbeat default drifted from the consensus constants"
        );
    }

    #[test]
    fn recovery_barrier_deadline_holds_the_floor_for_small_heartbeats() {
        // Below the 5s default the heartbeat-independent recovery term (~7s of
        // ViewChangeStatus backstop plus ceremony) dominates, so the floor
        // governs however small the heartbeat is; 3 x 5s lands exactly on it.
        // A default-sized status backstop stays on the floor, not above it.
        assert_eq!(
            recovery_barrier_deadline(Duration::from_secs(1), Duration::from_secs(5)),
            RECOVERY_BARRIER_DEADLINE_FLOOR
        );
        assert_eq!(
            recovery_barrier_deadline(Duration::from_secs(5), Duration::from_secs(5)),
            RECOVERY_BARRIER_DEADLINE_FLOOR
        );
    }

    #[test]
    fn recovery_barrier_deadline_scales_past_the_floor_for_large_heartbeats() {
        // Once 3 x heartbeat clears the floor the scaled window governs, so a
        // slow-heartbeat cluster is not failed 503 before its longer recovery
        // can finish. A default-sized status backstop stays under it.
        assert_eq!(
            recovery_barrier_deadline(Duration::from_secs(10), Duration::from_secs(5)),
            Duration::from_secs(30)
        );
        assert_eq!(
            recovery_barrier_deadline(Duration::from_secs(15), Duration::from_secs(5)),
            Duration::from_secs(45)
        );
    }

    #[test]
    fn recovery_barrier_deadline_scales_with_the_status_backstop() {
        // A raised view-change status backstop stretches worst-case recovery
        // even when the heartbeat stays fast, so the deadline must track it or
        // post-restart reads 503 before a slow election settles.
        assert_eq!(
            recovery_barrier_deadline(Duration::from_secs(1), Duration::from_secs(10)),
            Duration::from_secs(30)
        );
    }

    #[test]
    fn recovery_barrier_deadline_at_config_defaults_matches_the_floor() {
        // Folding the status term in must not move the stock deadline: at the
        // shared 5s defaults each scaled term lands exactly on the 15s floor,
        // so an un-tuned cluster keeps its pre-existing recovery window.
        let cluster = configs::cluster::ClusterConfig::default();
        assert_eq!(
            recovery_barrier_deadline(
                cluster.commit_busy_heartbeat_timeout.get_duration(),
                cluster.view_change_status_timeout.get_duration(),
            ),
            RECOVERY_BARRIER_DEADLINE_FLOOR
        );
    }

    #[test]
    fn recovery_barrier_deadline_saturates_instead_of_panicking() {
        // Neither timeout has a config ceiling, so both multiplies must
        // saturate rather than abort boot on an absurd parseable value.
        assert_eq!(
            recovery_barrier_deadline(Duration::MAX, Duration::from_secs(5)),
            Duration::MAX
        );
        assert_eq!(
            recovery_barrier_deadline(Duration::from_secs(5), Duration::MAX),
            Duration::MAX
        );
    }

    #[test]
    fn default_commit_busy_heartbeat_interval_matches_consensus_constant() {
        // The config default lives in core/server/config.toml (a string,
        // so no static assert can pin it); keep it in lockstep with the
        // built-in the simulator and un-configured replicas run on.
        let config_default = configs::cluster::ClusterConfig::default()
            .commit_busy_heartbeat_interval
            .get_duration()
            .as_millis();
        let built_in = u128::from(consensus::TimeoutManager::COMMIT_MESSAGE_TICKS)
            * shard::CONSENSUS_TICK_INTERVAL.as_millis();
        assert_eq!(
            config_default, built_in,
            "[cluster] commit_busy_heartbeat_interval default drifted from \
             TimeoutManager::COMMIT_MESSAGE_TICKS"
        );
    }

    #[test]
    fn default_prepare_retransmit_interval_matches_consensus_constant() {
        // The config default lives in core/server/config.toml (a string,
        // so no static assert can pin it); keep it in lockstep with the
        // built-in the simulator and un-configured replicas run on.
        let config_default = configs::cluster::ClusterConfig::default()
            .prepare_retransmit_interval
            .get_duration()
            .as_millis();
        let built_in = u128::from(consensus::TimeoutManager::PREPARE_TICKS)
            * shard::CONSENSUS_TICK_INTERVAL.as_millis();
        assert_eq!(
            config_default, built_in,
            "[cluster] prepare_retransmit_interval default drifted from \
             TimeoutManager::PREPARE_TICKS"
        );
    }

    #[test]
    fn default_partition_prepare_queue_depth_matches_consensus_constant() {
        // The config default lives in core/server/config.toml and flows
        // through PartitionConfig::default(); keep the embedded value in
        // lockstep with the pipeline depth LocalPipeline::new() (the simulator
        // and tests) runs on, so a default deployment is byte-identical.
        let config_default = configs::partition::PartitionConfig::default().prepare_queue_depth;
        assert_eq!(
            config_default,
            consensus::PIPELINE_PREPARE_QUEUE_MAX,
            "[partition] prepare_queue_depth default drifted from \
             consensus::PIPELINE_PREPARE_QUEUE_MAX"
        );
    }

    #[test]
    fn default_view_change_retransmit_interval_matches_consensus_constant() {
        // The config default lives in core/server/config.toml (a string, so
        // no static assert can pin it). One knob drives both view-change
        // retransmit timers, which are equal by design, so pin it against both.
        let config_default = configs::cluster::ClusterConfig::default()
            .view_change_retransmit_interval
            .get_duration()
            .as_millis();
        let start_view_change =
            u128::from(consensus::TimeoutManager::START_VIEW_CHANGE_MESSAGE_TICKS)
                * shard::CONSENSUS_TICK_INTERVAL.as_millis();
        let do_view_change = u128::from(consensus::TimeoutManager::DO_VIEW_CHANGE_MESSAGE_TICKS)
            * shard::CONSENSUS_TICK_INTERVAL.as_millis();
        assert_eq!(
            config_default, start_view_change,
            "[cluster] view_change_retransmit_interval default drifted from \
             TimeoutManager::START_VIEW_CHANGE_MESSAGE_TICKS"
        );
        assert_eq!(
            config_default, do_view_change,
            "[cluster] view_change_retransmit_interval default drifted from \
             TimeoutManager::DO_VIEW_CHANGE_MESSAGE_TICKS"
        );
    }

    #[test]
    fn default_view_change_status_timeout_matches_consensus_constant() {
        // The config default lives in core/server/config.toml (a string, so
        // no static assert can pin it); keep it in lockstep with the built-in
        // the simulator and un-configured replicas run on.
        let config_default = configs::cluster::ClusterConfig::default()
            .view_change_status_timeout
            .get_duration()
            .as_millis();
        let built_in = u128::from(consensus::TimeoutManager::VIEW_CHANGE_STATUS_TICKS)
            * shard::CONSENSUS_TICK_INTERVAL.as_millis();
        assert_eq!(
            config_default, built_in,
            "[cluster] view_change_status_timeout default drifted from \
             TimeoutManager::VIEW_CHANGE_STATUS_TICKS"
        );
    }

    #[test]
    fn default_request_start_view_retransmit_interval_matches_consensus_constant() {
        // The config default lives in core/server/config.toml (a string, so
        // no static assert can pin it); keep it in lockstep with the built-in
        // the simulator and un-configured replicas run on.
        let config_default = configs::cluster::ClusterConfig::default()
            .request_start_view_retransmit_interval
            .get_duration()
            .as_millis();
        let built_in = u128::from(consensus::TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS)
            * shard::CONSENSUS_TICK_INTERVAL.as_millis();
        assert_eq!(
            config_default, built_in,
            "[cluster] request_start_view_retransmit_interval default drifted from \
             TimeoutManager::REQUEST_START_VIEW_MESSAGE_TICKS"
        );
    }

    #[test]
    fn default_view_probe_attempts_max_matches_consensus_constant() {
        // Belt and suspenders with the static assert above: that pins the
        // duplicated configs-crate literal, this pins the shipped config.toml
        // value the simulator and un-configured replicas run on.
        let config_default = configs::cluster::ClusterConfig::default().view_probe_attempts_max;
        assert_eq!(
            config_default,
            consensus::PROBE_ATTEMPTS_MAX,
            "[cluster] view_probe_attempts_max default drifted from \
             consensus::PROBE_ATTEMPTS_MAX"
        );
    }

    #[test]
    fn default_repair_retry_interval_matches_partitions_constant() {
        // The config default lives in core/server/config.toml (a string, so
        // no static assert can pin it); keep it in lockstep with the built-in
        // the simulator and un-configured replicas run on.
        let config_default = configs::cluster::ClusterConfig::default()
            .repair_retry_interval
            .get_duration()
            .as_millis();
        let built_in =
            u128::from(partitions::REPAIR_RETRY_TICKS) * shard::CONSENSUS_TICK_INTERVAL.as_millis();
        assert_eq!(
            config_default, built_in,
            "[cluster] repair_retry_interval default drifted from \
             partitions::REPAIR_RETRY_TICKS"
        );
    }

    /// The floor is prose in `config.toml` ("50 consensus ticks (500ms at the
    /// 10ms tick)"), which is the number an operator sizes
    /// `repair_gap_debounce_interval` against. Nothing else would notice it
    /// drifting.
    #[test]
    fn documented_gap_debounce_floor_matches_the_shard_constant() {
        assert_eq!(
            shard::REPAIR_GAP_DEBOUNCE_TICKS_MIN,
            50,
            "the gap debounce floor moved; core/server/config.toml states it in \
             ticks and milliseconds under [cluster] repair_gap_debounce_interval"
        );
        assert_eq!(
            u128::from(shard::REPAIR_GAP_DEBOUNCE_TICKS_MIN)
                * shard::CONSENSUS_TICK_INTERVAL.as_millis(),
            500,
            "the floor is no longer 500ms; core/server/config.toml states that \
             figure under [cluster] repair_gap_debounce_interval"
        );
    }

    #[test]
    fn default_repair_gap_debounce_interval_matches_partitions_constant() {
        // Same lockstep the retry interval keeps: the shipped config.toml value
        // is what an un-configured replica and the simulator run on, and the
        // shard's own default is the compile-time constant.
        let config_default = configs::cluster::ClusterConfig::default()
            .repair_gap_debounce_interval
            .get_duration()
            .as_millis();
        let built_in =
            u128::from(partitions::REPAIR_RETRY_TICKS) * shard::CONSENSUS_TICK_INTERVAL.as_millis();
        assert_eq!(
            config_default, built_in,
            "[cluster] repair_gap_debounce_interval default drifted from the shard's \
             compile-time debounce"
        );
    }

    #[test]
    fn default_overload_section_matches_the_shard_thresholds() {
        // The simulator and the unit fixtures judge by the shard's built-in
        // thresholds, so they must be what the shipped config.toml sets.
        let config = ServerConfig::default();
        assert_eq!(
            crate::shell::overload_thresholds(&config),
            shard::overload::OverloadThresholds::DEFAULT
        );
    }

    #[test]
    fn default_repair_chunk_max_matches_shard_constant() {
        // Belt and suspenders with the static assert above: that pins the
        // duplicated configs-crate literal, this pins the shipped config.toml
        // value the simulator and un-configured replicas run on.
        let config_default = configs::cluster::ClusterConfig::default().repair_chunk_max;
        assert_eq!(
            config_default as u64,
            shard::REPAIR_CHUNK_MAX,
            "[cluster] repair_chunk_max default drifted from shard::REPAIR_CHUNK_MAX"
        );
    }

    #[test]
    fn wal_capacity_defaults_and_bounds_match_journal() {
        assert_eq!(
            configs::partition::PartitionConfig::default()
                .wal_bytes_max
                .as_bytes_u64(),
            journal::partition_journal::PARTITION_WAL_BYTES_MAX
        );
        assert_eq!(
            configs::partition::MIN_PARTITION_WAL_BYTES_MAX,
            journal::partition_journal::PARTITION_WAL_CAPACITY_MIN
        );
        assert_eq!(
            configs::partition::MAX_PARTITION_WAL_BYTES_MAX,
            journal::partition_journal::PARTITION_WAL_CAPACITY_MAX
        );
    }

    #[test]
    fn default_offset_reservation_lease_matches_partitions_constant() {
        // `IggyPartition::new` falls back to the partitions constant (simulator,
        // unit tests) while boot installs this one, so drift would have the
        // fence write at a different rate in the simulator than in production.
        let config_default =
            configs::partition::PartitionConfig::default().offset_reservation_lease;
        assert_eq!(
            config_default.get(),
            partitions::DEFAULT_OFFSET_RESERVATION_LEASE,
            "[partition] offset_reservation_lease default drifted from \
             partitions::DEFAULT_OFFSET_RESERVATION_LEASE"
        );
    }

    #[test]
    fn default_evicted_ring_capacity_matches_partitions_constant() {
        // Belt and suspenders with the static assert above; this pins the
        // shipped config.toml value.
        let config_default = configs::partition::PartitionConfig::default().evicted_ring_capacity;
        assert_eq!(
            config_default,
            partitions::EVICTED_RING_CAPACITY,
            "[partition] evicted_ring_capacity default drifted from \
             partitions::EVICTED_RING_CAPACITY"
        );
    }

    #[test]
    fn default_evicted_ring_bytes_max_matches_partitions_constant() {
        // Belt and suspenders with the static assert above; this pins the
        // shipped config.toml value.
        let config_default = configs::partition::PartitionConfig::default()
            .evicted_ring_bytes_max
            .as_bytes_u64();
        assert_eq!(
            config_default,
            partitions::EVICTED_RING_BYTES_MAX,
            "[partition] evicted_ring_bytes_max default drifted from \
             partitions::EVICTED_RING_BYTES_MAX"
        );
    }
}
