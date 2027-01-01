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

use super::{IggyShard, read_settings_of, router};
#[cfg(feature = "simulator")]
use super::{PartitionConsensusConfig, PartitionMaterialisation};

#[cfg(feature = "simulator")]
use crate::shards_table::ShardsTable;
#[cfg(feature = "simulator")]
use configs::partition::PartitionConfig;
#[cfg(feature = "simulator")]
use consensus::{LocalPipeline, ReplicaSet};
use consensus::{MetadataHandle, PartitionsHandle, Plane, VsrConsensus};
use iggy_binary_protocol::{Command, PrepareHeader, PrepareOkHeader, RoutedRequestHeader};

#[cfg(feature = "simulator")]
use iggy_common::{IggyError, PartitionStats};
#[cfg(feature = "simulator")]
use journal::durable_storage::DurableStorage;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::MessageBus;
use metadata::impls::metadata::StreamsFrontend;
use metadata::stm::StateMachine;
use partitions::{IggyPartition, IggyPartitions};
#[cfg(feature = "simulator")]
use partitions::{PartitionRecoveryError, WalStorage};
use server_common::Message;
use server_common::sharding::IggyNamespace;
#[cfg(feature = "simulator")]
use server_common::sharding::LocalIdx;
#[cfg(feature = "simulator")]
use std::path::Path;
#[cfg(feature = "simulator")]
use std::rc::Rc;
#[cfg(feature = "simulator")]
use std::sync::Arc;
#[cfg(feature = "simulator")]
use std::time::Duration;

#[cfg(feature = "simulator")]
impl PartitionMaterialisation {
    fn restored_consensus<B: MessageBus + Clone>(
        self,
        config: &PartitionConsensusConfig<B>,
        namespace: IggyNamespace,
        source: PartitionSource,
        depth: usize,
        recovered_state: Option<&consensus::VsrState>,
    ) -> Result<VsrConsensus<B>, consensus::ConfigurationInstallError> {
        let first_initialization = self.first_initialization;
        let pipeline = LocalPipeline::with_capacities(depth, depth * 2);
        let (mut consensus, created_view, joins_history) =
            self.consensus(config, namespace, pipeline)?;
        let durable_view = recovered_state
            .and_then(|state| state.durable_view_for_epoch(consensus.configuration().epoch()));
        // A recovered copy can stand for election only after the WAL proves its log.
        let recovered = matches!(source, PartitionSource::Recovered);
        let fresh = !recovered && first_initialization && !joins_history;
        consensus.set_recovery_election_allowed(fresh);
        let restarted = !fresh && consensus.replica_count() > 1;
        let mut start = consensus::fresh_group_start(restarted, durable_view, created_view);
        if recovered {
            // Even a singleton can have a WAL and no recorded view. Its creation
            // view is a floor and cannot certify the recovered log.
            start.view_fallback = Some(created_view);
            start.seed_view = None;
        }
        consensus.restore_view(consensus::ViewRestore {
            durable_view,
            view_fallback: start.view_fallback,
            seed_view: start.seed_view,
        });
        if consensus.is_learner() {
            consensus.begin_state_transfer_await();
        } else {
            consensus.join(start.join);
        }
        Ok(consensus)
    }

    fn consensus<B: MessageBus + Clone>(
        self,
        config: &PartitionConsensusConfig<B>,
        namespace: IggyNamespace,
        pipeline: LocalPipeline,
    ) -> Result<(VsrConsensus<B>, u32, bool), consensus::ConfigurationInstallError> {
        let bus = config.bus.clone();
        let clock = config.clock.clone();
        let group = namespace.inner();
        if let Some((configuration, view_floor, learners)) = self.group {
            let stages = learners.is_some();
            let constructor = if stages {
                VsrConsensus::learner
            } else {
                VsrConsensus::voter
            };
            let vsr = constructor(
                config.cluster_id,
                config.self_replica_id,
                configuration,
                learners.unwrap_or_default(),
                group,
                bus,
                pipeline,
                clock,
            )?;
            let joins_history = self.first_initialization
                && (configuration.epoch() != consensus::ConfigurationEpoch::STATIC || stages);
            Ok((vsr, view_floor.unwrap_or(self.created_view), joins_history))
        } else {
            let members = self
                .members
                .unwrap_or_else(|| ReplicaSet::all(config.replica_count));
            Ok((
                VsrConsensus::with_members(
                    config.cluster_id,
                    config.self_replica_id,
                    members,
                    group,
                    bus,
                    pipeline,
                    clock,
                ),
                self.created_view,
                false,
            ))
        }
    }
}

#[cfg(feature = "simulator")]
#[derive(Clone, Copy)]
enum PartitionSource {
    Fresh,
    Recovered,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(super) async fn on_request(&self, request: Message<RoutedRequestHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        let header = request.header();
        if !self.admits_partition_activation(
            header.operation,
            header.group,
            header.partition_incarnation,
            None,
            request.body(),
        ) {
            return;
        }
        self.plane.on_request(request).await;
    }

    pub(super) async fn on_replicate(&self, prepare: Message<PrepareHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        let header = prepare.header();
        if !self.admits_partition_activation(
            header.operation,
            header.group,
            header.partition_incarnation,
            Some(header.configuration_epoch),
            prepare.body(),
        ) {
            return;
        }
        self.plane.on_replicate(prepare).await;
    }

    pub(super) async fn on_ack(&self, prepare_ok: Message<PrepareOkHeader>)
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        self.plane.on_ack(prepare_ok).await;
    }

    /// Append ready self-acks in metadata/namespace/FIFO order on every call.
    /// Backup acks can commit and refill a partition while older entries wait.
    pub(crate) async fn process_loopback(&self, round: &mut router::LoopbackRound) -> usize
    where
        B: MessageBus,
        MJ: JournalHandle,
        <MJ as JournalHandle>::Target:
            Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
        M: StateMachine<
                Input = Message<PrepareHeader>,
                Output = metadata::stm::result::ApplyReply,
                Error = iggy_common::IggyError,
            > + StreamsFrontend
            + metadata::stm::snapshot::RestoreSnapshotInPlace<
                metadata::stm::snapshot::MetadataSnapshot,
            >,
    {
        let planes = self.plane.inner();
        if let Some(ref consensus) = planes.0.consensus {
            consensus.drain_loopback_into(&mut round.scratch);
            round
                .entries
                .extend(round.scratch.drain(..).map(|message| (None, message)));
        }
        let ready = planes.1.0.take_ready_loopbacks();
        for (namespace, incarnation) in ready {
            let Some(partition) = planes
                .1
                .0
                .get_by_ns(&namespace)
                .filter(|partition| partition.incarnation() == incarnation)
            else {
                continue;
            };
            partition
                .consensus()
                .drain_loopback_into(&mut round.scratch);
            round.entries.extend(
                round
                    .scratch
                    .drain(..)
                    .map(|message| (Some(incarnation), message)),
            );
        }

        let mut serviced = 0;
        while serviced < router::COOPERATIVE_EVENT_BUDGET {
            let Some((incarnation, message)) = round.entries.pop_front() else {
                break;
            };
            #[expect(
                clippy::expect_used,
                reason = "frames enter the loopback queue only through `send_or_loopback` of \
                          `consensus`, and its one caller outside tests, `send_prepare_ok`, sends \
                          the `PrepareOk` that it built"
            )]
            let message: Message<PrepareOkHeader> = message
                .try_into_typed()
                .expect("loopback queue must only contain PrepareOk messages");
            match incarnation {
                None => planes.0.on_ack(message).await,
                Some(incarnation) => {
                    let namespace = IggyNamespace::from_raw(message.header().group);
                    if planes
                        .1
                        .0
                        .get_by_ns(&namespace)
                        .is_some_and(|partition| partition.incarnation() == incarnation)
                    {
                        planes.1.0.on_ack(message).await;
                    }
                }
            }
            serviced += 1;
            self.cooperate().await;
        }
        serviced
    }

    pub(super) fn has_pending_loopback(&self, round: &router::LoopbackRound) -> bool {
        !round.entries.is_empty()
            || self.plane.partitions().has_ready_loopbacks()
            || self
                .plane
                .metadata()
                .consensus
                .as_ref()
                .is_some_and(VsrConsensus::has_loopback)
    }

    /// WAL preflight and the attached segment writers must use the same
    /// defaults when the topic supplies no storage policy.
    #[cfg(feature = "simulator")]
    #[must_use]
    pub fn file_partition_runtime_options(
        &self,
        namespace: IggyNamespace,
    ) -> server_common::PartitionRuntimeOptions
    where
        M: StreamsFrontend,
    {
        let mut runtime = self.plane.metadata().mux_stm.streams().read(|inner| {
            let Some(partition) = inner.committed_partition(namespace) else {
                return server_common::PartitionRuntimeOptions::default();
            };
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .map_or_default(|topic| inner.partition_runtime(topic, partition))
        });
        let config = self.plane.partitions().config();
        runtime.topic.segment_size = runtime.topic.segment_size.or(Some(config.segment_size));
        runtime.topic.preallocate_segments = runtime
            .topic
            .preallocate_segments
            .or(Some(config.preallocate_segments));
        runtime
    }

    /// The durations that the topic of `namespace` sets for itself. All are
    /// `None` for a normal topic, a shadow topic and a topic that is gone, so
    /// the shard applies its own settings there.
    #[must_use]
    pub fn geo_durations(&self, namespace: IggyNamespace) -> iggy_common::GeoTopicDurations
    where
        M: StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .map_or_default(|topic| topic.resolved.geo_durations)
        })
    }

    /// How the polls of `namespace` read the store through the shard's read
    /// cache: the limit and the readahead that its topic sets for each of
    /// its partitions. The topic's `read_cache_size` is shared evenly between
    /// its partitions, as `local_retention_size` is. What the topic does not
    /// set, and every setting of a topic that is gone, is left to the shard,
    /// so only the shard's budget binds there.
    #[must_use]
    pub fn partition_read_settings(
        &self,
        namespace: IggyNamespace,
    ) -> partitions::PartitionReadSettings
    where
        M: StreamsFrontend,
    {
        self.plane.metadata().mux_stm.streams().read(|inner| {
            inner
                .items
                .get(namespace.stream_id())
                .and_then(|stream| stream.topics.get(namespace.topic_id()))
                .map_or(partitions::PartitionReadSettings::SHARD, |topic| {
                    read_settings_of(topic.resolved.read_cache, topic.partitions.len())
                })
        })
    }

    /// Build a simulator copy on an empty partition directory. Run this on the
    /// replica's bus so the WAL worker can make progress while its opener waits.
    /// Returns `None` if this shard cannot build the copy. The caller must
    /// recheck the incarnation before calling [`Self::publish_partition`].
    ///
    /// # Errors
    /// Returns the first storage, offset reservation or WAL recovery error.
    ///
    /// # Panics
    /// If queue depths or table capacities fall outside the server's allowed
    /// limits, or the built-in state machines conflict.
    #[cfg(feature = "simulator")]
    pub async fn build_file_partition(
        &self,
        namespace: IggyNamespace,
        superblock: Rc<SB>,
        recovered_state: Option<&consensus::VsrState>,
        materialisation: PartitionMaterialisation,
        storage: WalStorage,
        limits: &PartitionConfig,
    ) -> Result<Option<IggyPartition<B, SB>>, PartitionRecoveryError>
    where
        B: Clone + 'static,
        SB: 'static,
    {
        let Some(mut partition) = self.new_simulated_partition(
            namespace,
            superblock,
            recovered_state,
            materialisation,
            PartitionSource::Fresh,
            limits,
        ) else {
            return Ok(None);
        };
        let consensus = partition.consensus();
        if consensus.replica_count() == 1
            && !consensus.is_learner()
            && !consensus.recovery_election_allowed()
        {
            tracing::warn!(
                namespace_raw = namespace.inner(),
                "Refusing to restart a singleton partition without its WAL frontier"
            );
            return Ok(None);
        }

        let config = self.plane.partitions().config();
        let stream_id = namespace.stream_id();
        let topic_id = namespace.topic_id();
        let partition_id = namespace.partition_id();
        let directory = config.get_partition_path(stream_id, topic_id, partition_id);
        partitions::create_partition_file_hierarchy_with_storage(
            &storage,
            stream_id,
            topic_id,
            partition_id,
            config,
        )
        .await?;
        if partition.durability().is_persisted()
            || partition.consumer_offset_durability().is_persisted()
        {
            for path in Path::new(&directory).ancestors() {
                storage.sync_directory(path).await.map_err(|error| {
                    tracing::warn!(%error, path = %path.display(), "Cannot sync partition hierarchy");
                    IggyError::CannotSyncFile
                })?;
            }
        }
        partitions::write_revision_record_with_storage(
            &storage,
            &directory,
            partitions::CREATED_REVISION_FILE,
            partition.created_revision(),
        )
        .await
        .map_err(|error| {
            tracing::warn!(%error, %directory, "Cannot record partition revision");
            IggyError::CannotSyncFile
        })?;
        partition.set_partition_dir(directory);
        partition.restore_offset_frontier(recovered_state);
        partitions::configure_consumer_offsets_with_storage(
            &storage,
            &mut partition,
            config,
            namespace,
        )
        .await?;
        partitions::ensure_initial_segment_with_storage(
            &storage,
            &mut partition,
            config,
            namespace,
            true,
            None,
        )
        .await?;
        if !partition.reserve_offsets_through(0).await {
            return Err(IggyError::CannotCreatePartition(partition_id, stream_id, topic_id).into());
        }
        partition
            .open_persistence_with_storage(
                &storage,
                limits.wal_bytes_max.as_bytes_u64(),
                Duration::from_micros(limits.wal_group_commit_delay_micros),
                None,
            )
            .await?;
        Ok(Some(partition))
    }

    /// Prepare an unpublished copy for boot from its existing files. Resolve
    /// the group's placement against the recovered WAL before calling this.
    ///
    /// # Panics
    /// As for [`Self::build_file_partition`].
    #[cfg(feature = "simulator")]
    pub fn new_file_partition(
        &self,
        namespace: IggyNamespace,
        superblock: Rc<SB>,
        recovered_state: Option<&consensus::VsrState>,
        materialisation: PartitionMaterialisation,
        limits: &PartitionConfig,
    ) -> Option<IggyPartition<B, SB>>
    where
        B: Clone + 'static,
        SB: 'static,
    {
        let mut partition = self.new_simulated_partition(
            namespace,
            superblock,
            recovered_state,
            materialisation,
            PartitionSource::Recovered,
            limits,
        )?;
        partition.set_partition_dir(self.plane.partitions().config().get_partition_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
        ));
        Some(partition)
    }

    /// Mount the copy between pump turns after checking it still belongs to
    /// this replica and the committed partition incarnation.
    ///
    /// # Errors
    /// Returns backpressure if the recovered repair floor exceeds the shard budget.
    #[cfg(feature = "simulator")]
    pub fn publish_partition(
        &self,
        namespace: IggyNamespace,
        partition: IggyPartition<B, SB>,
    ) -> Result<(), IggyError>
    where
        B: 'static,
        T: ShardsTable,
        M: StreamsFrontend,
    {
        let epoch = partition.created_revision();
        let _: LocalIdx = self.plane.partitions().try_insert(namespace, partition)?;
        if self.redispatch_parked_frames(namespace, epoch) {
            // The simulator inserts outside the pump. Wake the redispatch arm
            // so quiescence does not leave real work staged without a poll source.
            self.wake_reconcile_apply();
        }
        Ok(())
    }

    #[cfg(feature = "simulator")]
    fn new_simulated_partition(
        &self,
        namespace: IggyNamespace,
        superblock: Rc<SB>,
        recovered_state: Option<&consensus::VsrState>,
        materialisation: PartitionMaterialisation,
        source: PartitionSource,
        limits: &PartitionConfig,
    ) -> Option<IggyPartition<B, SB>>
    where
        B: Clone + 'static,
        SB: 'static,
    {
        let partitions = self.plane.partitions();
        if partitions.contains(&namespace) {
            return None;
        }
        let PartitionMaterialisation {
            epoch,
            created_op,
            runtime,
            consumer_offsets_max,
            ..
        } = materialisation;
        let Ok(built_consensus) = materialisation.restored_consensus(
            &self.partition_consensus,
            namespace,
            source,
            limits.prepare_queue_depth,
            recovered_state,
        ) else {
            tracing::warn!(
                shard = self.id,
                namespace_raw = namespace.inner(),
                "The resolved configuration of partition {} does not hold this node.",
                namespace.inner()
            );
            return None;
        };
        let stats = Arc::new(PartitionStats::default());
        let config = partitions.config();
        let mut partition = IggyPartition::new(stats, built_consensus);
        partition.set_disk_io(config.disk_io);
        partition.log.journal().inner.set_ring_caps(
            limits.evicted_ring_capacity,
            limits.evicted_ring_bytes_max.as_bytes_u64(),
        );
        partition.set_dedup_clients_max(limits.dedup_clients_max);
        partition.set_offset_reservation_lease(limits.offset_reservation_lease);
        partition.set_free_space_reserve(partitions.transfer_space());
        #[expect(
            clippy::expect_used,
            reason = "the partition was built just above and has registered, restored and \
                      applied nothing, and the built-in machines have distinct ids and kinds: \
                      the partitions tests register them on each partition that they build"
        )]
        partition
            .register_builtin_state_machines()
            .expect("a fresh partition registers its built-in state machines");
        partition.set_created_revision(epoch);
        partition.start_at_create_op(created_op);
        partition.set_runtime_options(runtime);
        if runtime.topic.tiered_storage {
            partition.enable_tiering(partitions::object_prefix(namespace, epoch));
        }
        partition.set_consumer_offsets_max(consumer_offsets_max);
        partition.set_superblock(superblock, recovered_state);
        Some(partition)
    }

    pub(super) fn partition_incarnation_matches(
        &self,
        partition: &IggyPartition<B, SB>,
        partition_incarnation: u64,
        frame: Command,
    ) -> bool {
        if partition_incarnation == partition.created_revision() {
            return true;
        }
        let drops = self.metrics.record_partition_incarnation_mismatch(frame);
        // Paced per command: delete + recreate churn drops these for every frame
        // a peer on the other incarnation sends until it converges.
        if self
            .incarnation_mismatch_warns
            .borrow_mut()
            .entry(frame as u8)
            .or_default()
            .admit(self.ticks())
        {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace = partition.consensus().group(),
                ?frame,
                partition_incarnation,
                hosted_incarnation = partition.created_revision(),
                drops,
                "dropping partition control frame of another incarnation"
            );
        }
        false
    }

    /// Committed `created_revision` of a partition that this node stores and
    /// this shard has not built. `None` for a tombstoned namespace: its
    /// partition is torn down or rebuilt, not awaited.
    fn unbuilt_partition_revision(&self, namespace: IggyNamespace) -> Option<u64>
    where
        M: StreamsFrontend,
    {
        let partitions = self.plane.partitions();
        if partitions.contains(&namespace) || partitions.is_tombstoned(&namespace) {
            return None;
        }
        self.stored_partition_revision(namespace)
    }

    /// The hash owner of `namespace` when this node stores its partition.
    pub(super) fn stored_partition_owner(&self, namespace: IggyNamespace) -> Option<u16>
    where
        M: StreamsFrontend,
    {
        self.stored_partition_revision(namespace)
            .map(|_| self.partition_shards.shard_for(&namespace))
    }

    /// Committed `created_revision` of a partition that this node stores,
    /// from local metadata alone.
    pub(super) fn stored_partition_revision(&self, namespace: IggyNamespace) -> Option<u64>
    where
        M: StreamsFrontend,
    {
        let node = self.partition_consensus.self_replica_id;
        let replica_count = self.partition_consensus.replica_count;
        self.plane
            .metadata()
            .mux_stm
            .streams()
            .with_committed_partition(namespace, |partition| {
                partition
                    .members
                    .map_or(node < replica_count, |members| {
                        members.member(node).is_some()
                    })
                    .then_some(partition.created_revision)
            })
            .flatten()
    }

    /// Record a control frame that addresses no partition of this shard.
    ///
    /// Two cases are the ordinary gap between a create and its local build,
    /// and they count without a warning. Local metadata holds the partition at
    /// the incarnation of the frame, and the reconciler has not built it. Or
    /// local metadata is behind the create: an incarnation is the streams
    /// revision that its create set, every replica computes that revision
    /// from the same applied ops, and it only grows.
    fn note_unresolved_partition_frame(
        &self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
        view: u32,
        replica: u8,
        frame: Command,
    ) where
        M: StreamsFrontend,
    {
        let streams = self.plane.metadata().mux_stm.streams();
        let local_revision = streams.read(|inner| inner.revision);
        let awaited = partition_incarnation > local_revision
            || self.unbuilt_partition_revision(namespace) == Some(partition_incarnation);
        if awaited {
            self.metrics.record_partition_frame_dropped_unbuilt();
            tracing::debug!(
                target: "shard",
                shard = self.id,
                namespace = namespace.inner(),
                partition_incarnation,
                view,
                replica,
                ?frame,
                "dropping VSR control frame: its partition is not built here yet"
            );
        } else {
            tracing::warn!(
                target: "shard",
                shard = self.id,
                namespace = namespace.inner(),
                view,
                replica,
                ?frame,
                "dropping VSR control frame: namespace matches neither metadata nor partition consensus"
            );
        }
    }

    /// Resolve the single partition a VSR control frame addresses, keyed by
    /// `header.group`. Returns `None` when the namespace matches neither
    /// metadata nor a live partition consensus, which
    /// [`Self::note_unresolved_partition_frame`] records. Returns `&mut` because
    /// `on_do_view_change` / `on_commit` need it for `commit_journal`; the read-
    /// only callers reborrow `&`. Pump-only (sole mutator), so the `&mut` formed
    /// here via interior mutability cannot alias a concurrent reconcile.
    pub(super) fn resolve_partition_target<'a>(
        &self,
        partitions: &'a IggyPartitions<B, SB>,
        namespace: u64,
        partition_incarnation: u64,
        view: u32,
        replica: u8,
        frame: Command,
    ) -> Option<&'a mut IggyPartition<B, SB>>
    where
        B: MessageBus,
        M: StreamsFrontend,
    {
        let Some(partition) = partitions.get_mut_by_ns(&IggyNamespace::from_raw(namespace)) else {
            self.note_unresolved_partition_frame(
                IggyNamespace::from_raw(namespace),
                partition_incarnation,
                view,
                replica,
                frame,
            );
            return None;
        };
        debug_assert_eq!(
            partition.consensus().group(),
            namespace,
            "keyed partition lookup must match the frame namespace"
        );
        if !self.partition_incarnation_matches(partition, partition_incarnation, frame) {
            return None;
        }
        // A stale primary's heartbeat asks the current primary to announce its view.
        if view < partition.consensus().view() && frame != Command::Commit {
            return None;
        }
        Some(partition)
    }
}
