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

use partitions::peer_manifests::{PEER_MANIFEST_MACHINE, PeerManifests};
use partitions::release_activation::PartitionReleaseFloor;
use partitions::segment_chain::ObjectPrefix;
use partitions::state_transfer::ReceiptFrontier;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Instant;

use configs::partition::PartitionConfig;
use consensus::VsrState;
use iggy_common::TopicRuntimeOptions;
use journal::PartitionPrepareJournal;
use journal::durable_storage::DurableStorage;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use metadata::stm::stream::{Partition, Streams};
use partitions::{
    ChainLoss, ConsumerBarrier, IggyPartition, LocalFront, PartitionPersistence, PartitionsConfig,
    StoreView, WalRecoveryEvidence, WalStorage, chain_loss, clamp_consumer_offsets_with_storage,
    clamp_peer_consumer_offsets_with_storage, ensure_initial_segment_with_storage,
    holds_neither_chain_nor_log_with_storage, install_backup, read_revision_record_with_storage,
    write_revision_record_with_storage,
};
use server_common::fatal::NoteDescriptorExhaustion;
use server_common::sharding::IggyNamespace;
use tracing::warn;

use super::{
    GroupPlacement, RecoveredPartitionWal, keeps_chain, open_partition_persistence,
    prepare_wal_error, reanchor_load_error, recover_loaded_log, recovered_peer_end, refused_copy,
    settle_lost_chain,
};
use crate::server_error::ServerError;

/// Boot inputs for one copy. Its WAL must reopen before the group can resolve
/// a staged move. The resolved group then owns replay of the same WAL.
pub struct LocalPartitionBoot<'a> {
    /// One filesystem for rollback, the WAL and every file it references.
    pub storage: &'a WalStorage,
    /// Directory layout and defaults of the owner shard.
    pub config: &'a PartitionsConfig,
    /// WAL capacity and group commit policy of this node.
    pub limits: &'a PartitionConfig,
    /// The group whose WAL and segment chain must match.
    pub namespace: IggyNamespace,
    /// Committed creation revision and view, before any recovery side effects.
    pub metadata: &'a Partition,
    /// Published level for this incarnation before its first local checkpoint.
    pub release_floor: Option<PartitionReleaseFloor>,
    /// The local node in the committed placement.
    pub node: u8,
    /// Committed membership and any move that still needs a WAL certificate.
    pub placement: GroupPlacement,
    /// Whether the initialization ledger has no completed build of this incarnation.
    pub first_initialization: bool,
    /// Effective topic storage policy, including node defaults.
    pub runtime: TopicRuntimeOptions,
    /// Remote incarnation for a read-only shadow; local copies mint their own offsets.
    pub peer_prefix: Option<ObjectPrefix>,
}

impl LocalPartitionBoot<'_> {
    /// Read the published floor for the copy being loaded without holding
    /// the metadata read guard across recovery I/O.
    #[must_use]
    pub fn published_floor(
        streams: &Streams,
        namespace: IggyNamespace,
        metadata: &Partition,
    ) -> Option<PartitionReleaseFloor> {
        streams.read(|state| {
            shard::published_partition_release_floor(
                &state.cluster.activation,
                namespace.inner(),
                metadata.created_revision,
            )
        })
    }

    /// Roll back an interrupted install before examining the live copy.
    /// With neither a marker nor a WAL the copy needs a fresh build.
    ///
    /// # Errors
    /// Refuses a different incarnation, an unsupported storage layout or an
    /// unreadable copy. A refusal must never fall back to an empty build.
    pub async fn open_wal(
        &self,
        bus: &impl MessageBus,
        recovered: Option<&VsrState>,
    ) -> Result<Option<RecoveredPartitionWal>, ServerError> {
        let directory = self.directory();
        if let Err(error) =
            partitions::sweep_removing_partition_dir_with_storage(self.storage, &directory).await
        {
            tracing::warn!(
                stream_id = self.namespace.stream_id(),
                topic_id = self.namespace.topic_id(),
                partition_id = self.namespace.partition_id(),
                partition_dir = %directory,
                %error,
                "failed to sweep leftover .removing partition directory; continuing boot"
            );
        }
        recover_install(self.storage, &directory).await?;
        let wal = self.wal_directory(&directory);
        let revision_error = |source| ServerError::PartitionCreatedRevisionIo {
            dir: PathBuf::from(&directory),
            source,
        };
        let marker = read_revision_record_with_storage(
            self.storage,
            &directory,
            partitions::CREATED_REVISION_FILE,
        )
        .await
        .map_err(revision_error)?;
        match marker {
            None if !self.storage.exists(&wal).await.map_err(revision_error)? => return Ok(None),
            None => write_revision_record_with_storage(
                self.storage,
                &directory,
                partitions::CREATED_REVISION_FILE,
                self.metadata.created_revision,
            )
            .await
            .map_err(revision_error)?,
            Some(record) if record.revision != self.metadata.created_revision => {
                return Err(revision_error(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "partition files do not name the committed creation revision",
                )));
            }
            Some(_) => {}
        }
        let unbuilt_learner = keeps_chain(self.runtime)
            && self.placement.stages(self.node)
            && PartitionPrepareJournal::published_head_with_storage(self.storage, &wal)
                .await
                .map_err(|source| prepare_wal_error(&directory, self.namespace, &wal, source))?
                .is_none_or(|head| head == 0);
        self.check_chain_history(&directory, unbuilt_learner)
            .await?;
        self.open_verified_wal(&directory, &wal, bus, recovered)
            .await
            .map(Some)
    }

    /// Hydrate an unpublished copy after resolving its group with the reopened WAL.
    /// The caller sets its boot incarnation and fences the restarted copy before serving.
    ///
    /// # Errors
    /// Discard the unpublished copy on failure. Retry a missing tiered chain with the
    /// requested store view, then reopen once after a successful chain rebuild.
    pub async fn recover<B: MessageBus + Clone + 'static, SB: SuperblockStore>(
        &self,
        partition: &mut IggyPartition<B, SB>,
        recovered_state: Option<&VsrState>,
        recovered: RecoveredPartitionWal,
        store_view: Option<&StoreView>,
    ) -> Result<(), ServerError> {
        let unbuilt_learner =
            partition.consensus().is_learner() && recovered.persistence.0.head() == 0;
        self.recover_copy(
            partition,
            &self.directory(),
            recovered_state,
            recovered,
            unbuilt_learner,
            store_view,
        )
        .await
        .map(|_| ())
    }

    pub(super) async fn open_verified_wal(
        &self,
        directory: &str,
        wal: &Path,
        bus: &impl MessageBus,
        recovered_state: Option<&VsrState>,
    ) -> Result<RecoveredPartitionWal, ServerError> {
        let wal_error = |source| prepare_wal_error(directory, self.namespace, wal, source);
        let committed_frontier = recovered_state.map_or(0, |state| state.offset_frontier);
        let durable_commit = recovered_state.map_or(0, |state| state.commit_max);
        let evidence = WalRecoveryEvidence::read_with_storage(
            self.storage,
            directory,
            self.namespace,
            self.metadata.created_revision,
            committed_frontier,
        )
        .await?;
        if self
            .placement
            .requires_singleton_frontier(self.node, self.first_initialization)
            && PartitionPrepareJournal::published_head_with_storage(self.storage, wal)
                .await
                .map_err(wal_error)?
                .is_none()
        {
            return Err(wal_error(io::Error::new(
                io::ErrorKind::InvalidData,
                "existing singleton partition is missing its prepare WAL frontier",
            )));
        }
        if self.placement.replica_count() > 1 && !self.first_initialization {
            PartitionPersistence::fence_missing_history_with_storage(
                self.storage,
                wal,
                self.metadata.created_revision,
            )
            .await
            .map_err(wal_error)?;
        }
        let recovered = PartitionPersistence::open_with_timer_and_recovery_chain(
            wal,
            self.namespace.inner(),
            self.metadata.created_revision,
            self.storage,
            self.limits.wal_bytes_max.as_bytes_u64(),
            self.runtime
                .preallocate_segments
                .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS),
            Some(&evidence),
            |timeout| bus.sleep(timeout),
        )
        .await
        .map_err(wal_error)?;
        let certified_view = recovered.0.recovery_certified_view(
            &recovered.1,
            self.placement.replica_count(),
            durable_commit,
        );
        if let Some(log_view) = certified_view
            && log_view != 0
            && log_view < self.metadata.created_view
        {
            return Err(ServerError::PartitionWalViewBelowCreation {
                dir: wal.to_path_buf(),
                log_view,
                created_view: self.metadata.created_view,
            });
        }
        Ok(RecoveredPartitionWal {
            persistence: recovered,
            evidence,
        })
    }

    pub(super) async fn recover_copy<B: MessageBus + Clone + 'static, SB: SuperblockStore>(
        &self,
        partition: &mut IggyPartition<B, SB>,
        directory: &str,
        recovered_state: Option<&VsrState>,
        recovered: RecoveredPartitionWal,
        unbuilt_learner: bool,
        store_view: Option<&StoreView>,
    ) -> Result<RecoveredCopy, ServerError> {
        let wal = &recovered.persistence.0;
        // A published frontier proves an earlier life even when the
        // initialization record is gone, as on a disk restored from before
        // it was written.
        let history_published = wal.recovered_frontier() && (!unbuilt_learner || wal.head() != 0);
        let receipt_frontier = self
            .restore_checkpoint(partition, wal.checkpoint_op())
            .await
            .map_err(|source| {
                prepare_wal_error(
                    directory,
                    self.namespace,
                    &self.wal_directory(directory),
                    source,
                )
            })?;
        let peer_end = recovered_peer_end(
            self.peer_prefix,
            partition.state_machine::<PeerManifests>(PEER_MANIFEST_MACHINE),
            wal,
            &recovered.persistence.1,
            partition.consensus().replica_count(),
            recovered_state,
        )
        .map_err(|source| {
            prepare_wal_error(
                directory,
                self.namespace,
                &self.wal_directory(directory),
                source,
            )
        })?;
        let (lost_chain, recovered) = recover_loaded_log(
            partition,
            self,
            directory,
            (recovered_state, receipt_frontier),
            recovered,
            history_published,
        )
        .await?;
        let log_loaded = partition.consensus().message_bus().monotonic_now();
        open_partition_persistence(partition, self.storage, self.limits, Some(recovered)).await?;
        let replayed = partition.consensus().message_bus().monotonic_now();
        if unbuilt_learner {
            partition.consensus().set_recovery_election_allowed(false);
        }
        // A copy that waits for a state transfer serves nothing until the
        // transfer replaces its files and brings a peer's chain.
        let chain_started = match lost_chain {
            Some(lost) if !partition.requires_state_transfer() => {
                settle_lost_chain(partition, directory, &lost, store_view).await?;
                true
            }
            _ => false,
        };
        partition.note_committed_truncation(self.metadata.delete_watermark());
        ensure_initial_segment_with_storage(
            self.storage,
            partition,
            self.config,
            self.namespace,
            true,
            None,
        )
        .await?;
        // A learner cannot commit before its transfer, so it has nothing to
        // checkpoint or re-anchor.
        if peer_end.is_none()
            && partition.consensus().replica_count() == 1
            && !partition.consensus().is_learner()
        {
            self.checkpoint_singleton(partition)
                .await
                .inspect_err(|_| partition.stats.zero_out_all())?;
        }
        // The ceiling must see replayed data and the re-anchored reservation.
        match peer_end {
            Some(end) => {
                clamp_peer_consumer_offsets_with_storage(
                    self.storage,
                    partition,
                    self.namespace,
                    end,
                )
                .await
            }
            None => {
                clamp_consumer_offsets_with_storage(self.storage, partition, self.namespace).await
            }
        }
        .inspect_err(|_| partition.stats.zero_out_all())?;
        Ok(RecoveredCopy {
            log_loaded,
            replayed,
            chain_started,
        })
    }

    async fn checkpoint_singleton<B: MessageBus, SB: SuperblockStore>(
        &self,
        partition: &mut IggyPartition<B, SB>,
    ) -> Result<(), ServerError> {
        // Only a zero checkpoint can inherit a published level. Both paths
        // below can write the first checkpoint before the mount check.
        if let Some(floor @ PartitionReleaseFloor::Initialized(_)) = self.release_floor {
            partition.enforce_release_floor(floor);
        }
        if !partition.durability().is_persisted() {
            return partition
                .reanchor_to_offset_frontier(self.config)
                .await
                .map_err(reanchor_load_error);
        }
        if !partition.requires_state_transfer()
            && !partition.checkpoint_recovered_tail(self.config).await?
        {
            warn!(
                namespace_raw = self.namespace.inner(),
                "deferred the recovered WAL checkpoint to the shard"
            );
        }
        Ok(())
    }

    async fn restore_checkpoint<B: MessageBus, SB: SuperblockStore>(
        &self,
        partition: &mut IggyPartition<B, SB>,
        checkpoint_op: u64,
    ) -> io::Result<ReceiptFrontier> {
        let frontier = partition
            .restore_retry_checkpoint_frontier_with_storage(self.storage, checkpoint_op)
            .await?;
        if self.placement.singleton_checkpoint_missing_cut(
            self.node,
            checkpoint_op,
            partition.handover(),
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "singleton checkpoint does not confirm the committed partition move",
            ));
        }
        Ok(frontier)
    }

    // Check before opening the WAL, which can recreate its frontier's log.
    // The store may extend a local log backwards, but cannot replace one.
    pub(super) async fn check_chain_history(
        &self,
        directory: &str,
        unbuilt_learner: bool,
    ) -> Result<(), ServerError> {
        if keeps_chain(self.runtime)
            && (!self.first_initialization || self.wal_proves_history(directory).await?)
            && !unbuilt_learner
            && holds_neither_chain_nor_log_with_storage(self.storage, self.config, self.namespace)
                .await?
            && !WalRecoveryEvidence::has_expired_wal_tail_with_storage(
                self.storage,
                directory,
                self.namespace,
                self.metadata.created_revision,
            )
            .await
            .map_err(|source| {
                prepare_wal_error(
                    directory,
                    self.namespace,
                    &self.wal_directory(directory),
                    source,
                )
            })?
        {
            let local = LocalFront {
                front: None,
                watermark: self.metadata.delete_watermark(),
                floor: None,
                consumer_barrier: ConsumerBarrier::None,
                stems_without_log: &[],
                replica_count: self.placement.replica_count(),
                front_gap_start: None,
            };
            if let ChainLoss::Refuse(lost) = chain_loss(&local) {
                return Err(refused_copy(directory, self.namespace, lost));
            }
        }
        Ok(())
    }

    async fn wal_proves_history(&self, directory: &str) -> Result<bool, ServerError> {
        let wal_dir = self.wal_directory(directory);
        let head =
            journal::PartitionPrepareJournal::published_head_with_storage(self.storage, &wal_dir)
                .await
                .map_err(|source| prepare_wal_error(directory, self.namespace, &wal_dir, source))?;
        Ok(head.is_some_and(|head| head > 0))
    }

    fn directory(&self) -> String {
        self.config.get_partition_path(
            self.namespace.stream_id(),
            self.namespace.topic_id(),
            self.namespace.partition_id(),
        )
    }

    fn wal_directory(&self, directory: &str) -> PathBuf {
        Path::new(directory).join(format!("prepares-{}", self.metadata.created_revision))
    }
}

/// What [`LocalPartitionBoot::recover_copy`] did to a copy.
pub(super) struct RecoveredCopy {
    /// When the log finished loading.
    pub(super) log_loaded: Instant,
    /// When the WAL finished replaying.
    pub(super) replayed: Instant,
    /// Whether the copy lost its chain and starts a new one over its log.
    pub(super) chain_started: bool,
}

pub(super) async fn recover_install(
    storage: &WalStorage,
    directory: &str,
) -> Result<(), ServerError> {
    install_backup::recover_with_storage(Path::new(directory), storage)
        .await
        .note_descriptor_exhaustion(|| format!("recovering an install in {directory}"))
        .map_err(|source| ServerError::PartitionSuperblockIo {
            dir: PathBuf::from(directory),
            source,
        })
}
