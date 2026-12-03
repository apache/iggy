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

//! Partition materialisation shared by the boot path and the runtime
//! reconciliation loop.
//!
//! [`load_partition_or_fence`] hydrates an [`IggyPartition`] from its
//! on-disk state and rules on a segment chain recovery refused, and on a
//! directory that belongs to another incarnation;
//! [`build_partition_fresh`] materialises one for a namespace that has no
//! directory yet. Both sit on the same namespace-bounds validation, and on
//! the consumer-offset recovery and initial-segment provisioning in
//! [`partitions::recover_consumer_offsets`], [`partitions::clamp_consumer_offsets`] and
//! [`partitions::ensure_initial_segment`].
//!
//! Boot runs the loader over every owned namespace. The reconciler picks
//! whichever builder the partition directory calls for when a committed
//! `CreateTopic` / `CreatePartitions` event has no matching local
//! partition yet.

use crate::server_error::ServerError;
use crate::shell::consensus_timers;
use compio::fs::create_dir_all;
use configs::server::ServerConfig;
use consensus::{
    AuthorizedTransition, ConfigurationEpoch, ConfigurationError, ConfigurationMismatch,
    FreshGroupStart, GroupAuthority, GroupConfiguration, JoinMode, LearnerSet, LocalPipeline,
    RecordedConfiguration, ReplicaSet, RestoredRole, VsrConsensus, VsrRestore, VsrState,
    fresh_group_start,
};
use iggy_common::{
    IggyByteSize, IggyError, IggyTimestamp, PartitionStats, StorageIncarnation,
    TopicRuntimeOptions, calculate_checksum,
};
use journal::durable_storage::{DiskStorage, DurableFile, DurableStorage, OpenMode};
use journal::partition_journal::SegmentPosition;
use journal::superblock::{PingPongSuperblock, SuperblockContents};
use message_bus::IggyMessageBus;
use metadata::impls::recovery::IdentityMismatch;
use metadata::stm::cluster::{MovePhase, MoveRecord};
use metadata::stm::stream::Partition;
use metadata::{IdentityField, ReplicaIdentity};
use partitions::segment_anchor::{SegmentAnchor, read_anchor};
use partitions::segment_chain::{Chain, HEADER_SIZE, ObjectPrefix, RECORD_SIZE, write_chain};
use partitions::{
    ChainLoss, ChainLost, IggyPartition, IggyPartitions, LocalFront,
    MANIFEST_CROSS_CHECK_BYTES_MAX, ManifestRead, PartitionPersistence, PartitionRecoveryError,
    PartitionRecoveryRefusal, PartitionsConfig, RebuildFailure, RebuildInput, RecoveredLog,
    StoreView, StoreViewRequest, chain_loss, clamp_consumer_offsets, copy_has_prior_life,
    create_partition_file_hierarchy, ensure_initial_segment, holds_neither_chain_nor_log,
    hydrate_partition_log, load_persisted_segments, load_persisted_segments_with_checkpoint,
    load_placed_segments, load_tiered_segments, rebuild_front, recover_consumer_offsets,
};
use server_common::fatal::is_descriptor_exhaustion;
use server_common::fs_utils::run_blocking;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tracing::{error, info, warn};

const PARTITION_INITIALIZATION_DIR: &str = "partition-initialization";
const RETIREMENT_FENCE_FILE: &str = "retirement.fence";
/// Names the incarnation whose copy here may not have acknowledged anything.
const HISTORY_PENDING_FILE: &str = "history.pending";
const STORAGE_REVISION_FILE: &str = "storage.revision";
const STORAGE_BIRTH_FILE: &str = "storage.birth";
const STORAGE_REVISION_MAGIC: &[u8; 8] = b"IGGYPSR1";
const STORAGE_BIRTH_MAGIC: &[u8; 8] = b"IGGYPSB1";
const STORAGE_RECORD_LEN: usize = 24;
pub const STORAGE_REVISION_PENDING: u64 = u64::MAX;
const LEGACY_STORAGE_EPOCH: &str = "storage.epoch";
/// The birth of a disk that held data before it kept storage records: older
/// than every partition, so a copy it lacks was never built here.
const STORAGE_BIRTH_BEFORE_EVERY_PARTITION: u64 = 0;

/// Open the durable superblock for one partition's consensus group and read
/// back the last recorded VSR state.
///
/// Mirrors the metadata plane's recovery contract: an EMPTY superblock is a
/// genuinely fresh group (or one that never changed view) and yields `None`;
/// a present record must decode and match this replica's identity; a present
/// but unverifiable record is an error, because treating it as fresh would
/// let this replica re-enter a view it already acted in. The boot path
/// tombstones just that partition rather than refusing the whole node.
///
/// The returned store is the ONE open instance for this group: the partition
/// keeps writing through it, and re-opening later would fork the ping-pong
/// sequence counter.
///
/// # Errors
///
/// [`ServerError::PartitionSuperblockIo`] when the directory or a slot
/// cannot be read; the `VersionUnknown` / `Unverifiable` / `Undecodable` /
/// `IdentityMismatch` / `PartitionViewBelowCreation` variants when a record
/// exists but cannot be trusted.
pub async fn open_partition_superblock(
    partition_dir: &str,
    identity: ReplicaIdentity,
    created_view: u32,
) -> Result<(Rc<PingPongSuperblock>, Option<VsrState>), ServerError> {
    let io_error = |source| ServerError::PartitionSuperblockIo {
        dir: PathBuf::from(partition_dir),
        source,
    };
    // The load path can reach a partition whose directory was never
    // materialized on this replica (a committed create it missed); the
    // superblock lives inside that directory either way.
    create_dir_all(partition_dir).await.map_err(io_error)?;
    let (superblock, latest) = PingPongSuperblock::open_with_latest(partition_dir)
        .await
        .map_err(io_error)?;
    let recovered_state =
        decode_partition_superblock(latest, partition_dir, identity, created_view)?;
    Ok((Rc::new(superblock), recovered_state))
}

fn decode_partition_superblock(
    latest: SuperblockContents,
    partition_dir: &str,
    identity: ReplicaIdentity,
    created_view: u32,
) -> Result<Option<VsrState>, ServerError> {
    let recovered_state = match latest {
        SuperblockContents::Present(bytes) => {
            Some(VsrState::try_from(bytes.as_slice()).map_err(|source| {
                ServerError::PartitionSuperblockUndecodable {
                    dir: PathBuf::from(partition_dir),
                    source,
                }
            })?)
        }
        SuperblockContents::Unreadable {
            version: Some(version),
        } => {
            return Err(ServerError::PartitionSuperblockVersionUnknown {
                dir: PathBuf::from(partition_dir),
                version,
            });
        }
        SuperblockContents::Unreadable { version: None } => {
            return Err(ServerError::PartitionSuperblockUnverifiable {
                dir: PathBuf::from(partition_dir),
            });
        }
        SuperblockContents::Empty => None,
    };
    if let Some(state) = recovered_state.as_ref() {
        let mismatch = |field, expected: u128, found: u128| {
            Err(ServerError::PartitionSuperblockIdentityMismatch {
                dir: PathBuf::from(partition_dir),
                field,
                expected,
                found,
            })
        };
        if state.cluster != identity.cluster {
            return mismatch(IdentityField::Cluster, identity.cluster, state.cluster);
        }
        if state.replica_id != identity.replica_id {
            return mismatch(
                IdentityField::ReplicaId,
                identity.replica_id.into(),
                state.replica_id.into(),
            );
        }
        if state.replica_count != identity.replica_count {
            return mismatch(
                IdentityField::ReplicaCount,
                identity.replica_count.into(),
                state.replica_count.into(),
            );
        }
        if state.log_view != 0 && state.log_view < created_view {
            return Err(ServerError::PartitionViewBelowCreation {
                dir: PathBuf::from(partition_dir),
                view: state.view,
                log_view: state.log_view,
                created_view,
            });
        }
    }
    Ok(recovered_state)
}

/// The voters a partition copy runs with, as committed metadata names them:
/// the committed assignment and the move metadata authorized for the group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GroupPlacement {
    /// The configuration of the committed assignment.
    pub committed: GroupConfiguration,
    /// The first view of `committed` past epoch 0. `None` at epoch 0, where
    /// the creation view seeds the group.
    pub committed_view: Option<u32>,
    /// The open move, with the first view of its target once its cut committed.
    pub transition: Option<(AuthorizedTransition, Option<u32>)>,
}

impl From<ReplicaSet> for GroupPlacement {
    fn from(members: ReplicaSet) -> Self {
        Self {
            committed: GroupConfiguration::derived(members),
            committed_view: None,
            transition: None,
        }
    }
}

impl GroupPlacement {
    /// The placement metadata holds for `partition` in a cluster of `nodes`
    /// static nodes, with `transition` its move in progress.
    ///
    /// # Errors
    /// A stored configuration no group can run.
    pub fn committed(
        partition: &Partition,
        transition: Option<&MoveRecord>,
        nodes: u8,
    ) -> Result<Self, ConfigurationError> {
        let committed = if partition.configuration_epoch == 0 {
            GroupConfiguration::derived(partition.replica_set(nodes))
        } else {
            partition.configuration(nodes)?
        };
        let transition = match transition.map(|record| (record, record.phase)) {
            Some((record, MovePhase::Staging)) => Some((
                AuthorizedTransition {
                    target: GroupConfiguration::try_from(&record.target)?,
                    cut_committed: false,
                },
                None,
            )),
            Some((record, MovePhase::CutCommitted { target_view, .. })) => Some((
                AuthorizedTransition {
                    target: GroupConfiguration::try_from(&record.target)?,
                    cut_committed: true,
                },
                Some(target_view),
            )),
            _ => None,
        };
        Ok(Self {
            committed,
            committed_view: (partition.configuration_epoch != 0).then_some(partition.epoch_view),
            transition,
        })
    }

    /// Whether `node` copies the group as a learner of its open move, which
    /// adds `node` to a committed configuration that does not hold it.
    #[must_use]
    pub fn stages(&self, node: u8) -> bool {
        self.committed.members().member(node).is_none()
            && self
                .transition
                .is_some_and(|(transition, _)| transition.target.members().member(node).is_some())
    }

    /// The number of voters of the committed configuration.
    #[must_use]
    pub const fn replica_count(&self) -> u8 {
        self.committed.members().len()
    }

    /// The configuration this node runs, the first view it starts from,
    /// `None` for the creation view, and the learners of the group when this
    /// node stages it, judged against the record it holds.
    ///
    /// A static group's record must hold exactly the derived configuration.
    /// Past epoch 0 or during a move, the record is judged against committed
    /// metadata only, see [`GroupAuthority::restore`].
    ///
    /// # Errors
    /// A record that committed metadata does not name for this node.
    pub fn resolve(
        &self,
        namespace: IggyNamespace,
        partition_incarnation: u64,
        node: u8,
        storage: StorageIncarnation,
        recorded: Option<&RecordedConfiguration>,
    ) -> Result<ResolvedGroup, ConfigurationMismatch> {
        if self.committed.epoch() == ConfigurationEpoch::STATIC && self.transition.is_none() {
            RecordedConfiguration {
                group: namespace.inner(),
                partition_incarnation,
                configuration: self.committed,
            }
            .check_restored(node, recorded)?;
            return Ok(ResolvedGroup::voter(&self.committed, None));
        }
        let authority = GroupAuthority {
            group: namespace.inner(),
            partition_incarnation,
            committed: self.committed,
            transition: self.transition.map(|(transition, _)| transition),
        };
        match authority.restore(node, storage, recorded)? {
            RestoredRole::Voter(configuration) if configuration == self.committed => {
                Ok(ResolvedGroup::voter(&configuration, self.committed_view))
            }
            RestoredRole::Voter(configuration) => Ok(ResolvedGroup::voter(
                &configuration,
                self.transition.and_then(|(_, target_view)| target_view),
            )),
            RestoredRole::Learner(configuration) => {
                let learners = self
                    .transition
                    .and_then(|(transition, _)| {
                        LearnerSet::incoming(&configuration.members(), &transition.target).ok()
                    })
                    .ok_or(ConfigurationMismatch::LocalNodeMissing { node })?;
                Ok(ResolvedGroup {
                    configuration,
                    view_floor: self.committed_view,
                    learners: Some(learners),
                })
            }
            RestoredRole::Retiring => Err(ConfigurationMismatch::LocalNodeMissing { node }),
        }
    }
}

/// What a partition copy runs as, resolved from committed metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedGroup {
    pub configuration: GroupConfiguration,
    /// The first view of `configuration`, `None` for the creation view.
    pub view_floor: Option<u32>,
    /// The learners of the group when this copy stages it as one of them.
    pub learners: Option<LearnerSet>,
}

impl ResolvedGroup {
    const fn voter(configuration: &GroupConfiguration, view_floor: Option<u32>) -> Self {
        Self {
            configuration: *configuration,
            view_floor,
            learners: None,
        }
    }
}

/// Refuse a durable record of another group, or of a configuration the
/// committed assignment does not name, before consensus is built from it.
/// The committed assignment is the independent source: the record cannot
/// vouch for its own member order. Returns the configuration this node runs
/// and the first view it starts from, `None` for the creation view.
fn validate_recorded_group(
    partition_dir: &str,
    state: Option<&VsrState>,
    namespace: IggyNamespace,
    created_revision: u64,
    self_replica_id: u8,
    storage: Option<StorageIncarnation>,
    placement: &GroupPlacement,
) -> Result<ResolvedGroup, ServerError> {
    if let Some(state) = state {
        state
            .validate_group(namespace.inner(), created_revision)
            .map_err(|source| ServerError::PartitionSuperblockUndecodable {
                dir: PathBuf::from(partition_dir),
                source,
            })?;
    }
    placement
        .resolve(
            namespace,
            created_revision,
            self_replica_id,
            storage.unwrap_or_default(),
            state.and_then(|state| state.configuration.as_deref()),
        )
        .map_err(|mismatch| {
            let IdentityMismatch {
                field,
                expected,
                found,
            } = mismatch.into();
            ServerError::PartitionSuperblockIdentityMismatch {
                dir: PathBuf::from(partition_dir),
                field,
                expected,
                found,
            }
        })
}

/// The consensus of a partition copy that runs `resolved`. A static voter
/// keeps the epoch 0 constructor.
fn partition_consensus(
    cluster_id: u128,
    self_replica_id: u8,
    resolved: ResolvedGroup,
    namespace: IggyNamespace,
    bus: Rc<IggyMessageBus>,
    pipeline: LocalPipeline,
    restore: VsrRestore<'_>,
) -> Result<VsrConsensus<Rc<IggyMessageBus>>, ServerError> {
    let configuration = resolved.configuration;
    if let Some(learners) = resolved.learners {
        return VsrConsensus::restored_learner(
            cluster_id,
            self_replica_id,
            configuration,
            learners,
            namespace.inner(),
            bus,
            pipeline,
            restore,
        )
        .map_err(|source| ServerError::PartitionConfiguration {
            namespace_raw: namespace.inner(),
            source,
        });
    }
    if configuration.epoch() == ConfigurationEpoch::STATIC {
        return Ok(VsrConsensus::restored(
            cluster_id,
            self_replica_id,
            configuration.members(),
            namespace.inner(),
            bus,
            pipeline,
            restore,
        ));
    }
    VsrConsensus::restored_voter(
        cluster_id,
        self_replica_id,
        configuration,
        LearnerSet::default(),
        namespace.inner(),
        bus,
        pipeline,
        restore,
    )
    .map_err(|source| ServerError::PartitionConfiguration {
        namespace_raw: namespace.inner(),
        source,
    })
}

/// The partition a load brought back, `None` when it brought none back, and
/// what the load did about a segment chain it found gone.
pub type LoadedPartition = (Option<IggyPartition<Rc<IggyMessageBus>>>, ChainRecovery);

/// What a load did about a segment chain it found gone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChainRecovery {
    /// The chain was there, or nothing below the local log can be missing
    /// without it.
    Kept,
    /// The chain was rebuilt from the store, and the partition loaded over it.
    Rebuilt,
    /// A range below the local log is not accounted for, so the partition
    /// was refused.
    Refused,
}

/// This disk's storage records, read once per boot or reconciler life rather
/// than per partition: neither moves once the disk is proven.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct StorageDates {
    /// The metadata op the disk last proved, `STORAGE_REVISION_PENDING` while a proof runs.
    pub revision: Option<u64>,
    /// The first metadata op the disk proved.
    pub birth: Option<u64>,
    legacy_epoch_us: Option<u64>,
    /// The disk this node runs on, which a configuration past epoch 0 binds
    /// to its slot. `None` before the caller read the storage identity.
    pub incarnation: Option<StorageIncarnation>,
}

impl StorageDates {
    /// # Errors
    /// [`ServerError::PartitionCreatedRevisionIo`] when the legacy record is unreadable,
    /// [`ServerError::PartitionStorageRevisionIo`] when the revision or birth record is.
    pub async fn read(system_path: &str) -> Result<Self, ServerError> {
        Ok(Self {
            incarnation: None,
            legacy_epoch_us: partitions::read_revision_record(system_path, LEGACY_STORAGE_EPOCH)
                .await
                .map(|recorded| recorded.map(|recorded| recorded.revision))
                .map_err(|source| ServerError::PartitionCreatedRevisionIo {
                    dir: PathBuf::from(system_path),
                    source,
                })?,
            revision: storage_revision(system_path).await?,
            birth: read_storage_record(system_path, STORAGE_BIRTH_FILE, STORAGE_BIRTH_MAGIC)
                .await?,
        })
    }

    /// Whether the partition created by metadata op `created_op` existed when
    /// this disk was last proven, so a missing initialization record means lost data.
    #[must_use]
    pub fn partition_predates_storage(self, created_op: u64) -> bool {
        self.revision.is_some_and(|revision| created_op <= revision)
    }

    /// Whether the partition existed when this disk was born, so a copy it
    /// lacks may have been held by the disk it replaced.
    #[must_use]
    pub fn copy_predates_disk(self, created_op: u64, created_at_us: u64) -> bool {
        self.birth.is_none_or(|birth| created_op <= birth)
            || self.predates_legacy_epoch(created_at_us)
    }

    fn predates_legacy_epoch(self, created_at_us: u64) -> bool {
        const STORAGE_EPOCH_SKEW_US: u64 = 10_000_000;
        self.legacy_epoch_us
            .is_some_and(|epoch| created_at_us.saturating_add(STORAGE_EPOCH_SKEW_US) < epoch)
    }

    fn missing_copy_needs_recovery(
        self,
        created_op: u64,
        created_at_us: u64,
        replica_count: u8,
    ) -> bool {
        self.predates_legacy_epoch(created_at_us)
            || (self.partition_predates_storage(created_op)
                && (replica_count > 1 || self.copy_predates_disk(created_op, created_at_us)))
    }
}

/// Recover an owned partition from its on-disk state.
///
/// Shared by boot and the reconciler so a partition this replica committed
/// before a crash but re-learns only after restart (its WAL watermark trails
/// the commit by one op) is hydrated from its segments like any other, not
/// rebuilt over them. A directory whose [`partitions::CREATED_REVISION_FILE`]
/// names an older incarnation is deleted first, and the partition loads as if
/// it had none. `Ok(None)` means the
/// namespace was tombstoned here, that its directory belongs to a newer
/// incarnation than local metadata knows, or that the storage revision is still
/// pending. The arms below say when. Errors are transient I/O, left to the
/// caller.
///
/// The partition of a tiered topic whose segment chain is gone fails the load
/// with [`ServerError::PartitionChainMissing`] while something below its
/// local log may have left the disk, unless `store_view` answers the request
/// that error names. It then rebuilds the chain from the view, or refuses the
/// partition when the view does not account for every offset below its log.
#[allow(clippy::too_many_arguments)]
pub async fn load_partition_or_fence(
    config: &ServerConfig,
    dates: StorageDates,
    namespace: IggyNamespace,
    partition_stats: Arc<PartitionStats>,
    partition_metadata: &Partition,
    topic_runtime: TopicRuntimeOptions,
    cluster_id: u128,
    self_replica_id: u8,
    placement: impl Into<GroupPlacement>,
    bus: Rc<IggyMessageBus>,
    partitions: &IggyPartitions<Rc<IggyMessageBus>, PingPongSuperblock>,
    store_view: Option<&StoreView>,
) -> Result<LoadedPartition, ServerError> {
    let placement: GroupPlacement = placement.into();
    let mut chain = ChainRecovery::Kept;
    let partition = Box::pin(load_or_fence(
        config,
        dates,
        namespace,
        partition_stats,
        partition_metadata,
        topic_runtime,
        cluster_id,
        self_replica_id,
        placement,
        bus,
        partitions,
        store_view,
        &mut chain,
    ))
    .await?;
    Ok((partition, chain))
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn load_or_fence(
    config: &ServerConfig,
    dates: StorageDates,
    namespace: IggyNamespace,
    partition_stats: Arc<PartitionStats>,
    partition_metadata: &Partition,
    topic_runtime: TopicRuntimeOptions,
    cluster_id: u128,
    self_replica_id: u8,
    placement: impl Into<GroupPlacement>,
    bus: Rc<IggyMessageBus>,
    partitions: &IggyPartitions<Rc<IggyMessageBus>, PingPongSuperblock>,
    store_view: Option<&StoreView>,
    chain: &mut ChainRecovery,
) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
    let placement: GroupPlacement = placement.into();
    let replica_count = placement.replica_count();
    let created_revision = partition_metadata.created_revision;
    let refusal_view = || {
        refused_partition_view(
            config,
            namespace,
            partition_metadata,
            cluster_id,
            self_replica_id,
            placement,
        )
    };
    let refuse = async || -> Result<(), ServerError> {
        let view = refusal_view().await?;
        partitions.refuse(namespace, created_revision);
        if let Some(view) = view {
            partitions.set_refused_view(namespace, created_revision, view);
        }
        Ok(())
    };
    match partition_retirement_fence(&config.get_system_path(), namespace).await {
        Ok(Some(recorded)) if recorded > created_revision => return Ok(None),
        Ok(Some(recorded)) if recorded == created_revision => {
            warn!(
                namespace_raw = namespace.inner(),
                created_revision, "partition remains offline under its durable retirement fence"
            );
            let view = refusal_view().await?;
            partitions.fence(namespace, created_revision);
            if let Some(view) = view {
                partitions.set_refused_view(namespace, created_revision, view);
            }
            return Ok(None);
        }
        Err(ref error @ ServerError::PartitionRetirementFenceIo { ref source, .. })
            if source.kind() == std::io::ErrorKind::InvalidData =>
        {
            error!(%error, namespace_raw = namespace.inner(), "unreadable retirement fence; refusing partition");
            refuse().await?;
            return Ok(None);
        }
        Err(error) => return Err(error),
        Ok(_) => {}
    }
    if dates.revision == Some(STORAGE_REVISION_PENDING) {
        return Ok(None);
    }
    let initialization_dir = partition_initialization_path(&config.get_system_path(), namespace);
    let initialization =
        partitions::read_revision_record(&initialization_dir, partitions::CREATED_REVISION_FILE)
            .await;
    let prepares_dir = Path::new(&config.get_partition_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    ))
    .join(format!("prepares-{created_revision}"));
    let initialization = match initialization {
        Ok(Some(recorded)) if recorded.revision > created_revision => return Ok(None),
        Err(source) if source.kind() == std::io::ErrorKind::InvalidData => {
            error!(%source, namespace_raw = namespace.inner(), "unreadable initialization record; refusing partition");
            refuse().await?;
            return Ok(None);
        }
        Err(source) => {
            return Err(ServerError::PartitionCreatedRevisionIo {
                dir: PathBuf::from(initialization_dir),
                source,
            });
        }
        // Past here, only a record that this incarnation initialized here.
        Ok(recorded) => recorded.filter(|recorded| recorded.revision == created_revision),
    };
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let directory = config.get_partition_path(stream_id, topic_id, namespace.partition_id());
    partitions::install_backup::recover(Path::new(&directory))
        .await
        .map_err(|source| ServerError::PartitionSuperblockIo {
            dir: PathBuf::from(&directory),
            source,
        })?;
    let revision_io = |source| ServerError::PartitionCreatedRevisionIo {
        dir: PathBuf::from(&directory),
        source,
    };
    let marker = partitions::read_revision_record(&directory, partitions::CREATED_REVISION_FILE)
        .await
        .and_then(|marker| {
            // Initialization is recorded only after the directory names the
            // same revision, so an older one here now is damage, and not the
            // leftover that the delete below is for.
            if initialization.is_some()
                && marker.is_some_and(|marker| marker.revision < created_revision)
            {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "created.revision names an older incarnation than the initialization record",
                ));
            }
            Ok(marker)
        });
    let marker = match marker {
        // A delete that did not finish before a restart left this directory,
        // and a later create reused its ids. Nothing in it belongs to the
        // committed partition, so it goes, marker last. The load below then
        // joins as a probing backup like any other load, not as the `Init`
        // member of a fresh build, which counts toward quorums at once and is
        // safe only if this replica never served the group.
        Ok(Some(recorded)) if recorded.revision < created_revision => {
            warn!(
                stream_id,
                topic_id,
                partition_id = partition_metadata.id,
                partition_dir = directory,
                recorded_revision = recorded.revision,
                created_revision,
                "deleting a partition directory left behind by a deleted incarnation"
            );
            partitions::delete_partitions_from_disk(
                stream_id,
                topic_id,
                namespace.partition_id(),
                partitions.config(),
            )
            .await?;
            None
        }
        // Local metadata trails the create that made this directory. Not a
        // tombstone: the reconciler retries once a commit moves metadata on.
        Ok(Some(recorded)) if recorded.revision > created_revision => {
            warn!(
                stream_id,
                topic_id,
                partition_id = partition_metadata.id,
                partition_dir = directory,
                recorded_revision = recorded.revision,
                created_revision,
                "partition directory belongs to a newer incarnation than local metadata; \
                 deferring its load"
            );
            return Ok(None);
        }
        Ok(Some(recorded)) => Some(recorded),
        Ok(None) => {
            let path = directory.clone();
            let nonempty = run_blocking("iggy-partition-scan", move || {
                std::fs::read_dir(path)
                    .and_then(|mut entries| entries.next().transpose())
                    .map(|entry| entry.is_some())
            })
            .await;
            match nonempty {
                Ok(true) => warn!(
                    stream_id,
                    topic_id,
                    partition_id = partition_metadata.id,
                    partition_dir = directory,
                    created_revision,
                    "adopting a nonempty partition directory without created.revision; \
                     if this namespace was deleted and recreated, delete and recreate it again \
                     only if its messages can be discarded; see core/server/README.md"
                ),
                Ok(false) => {}
                Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
                Err(source) => return Err(revision_io(source)),
            }
            None
        }
        // Same policy as an undecodable superblock: one group goes dark, the
        // node stays up, and every byte stays where it is.
        Err(source) if source.kind() == std::io::ErrorKind::InvalidData => {
            error!(
                stream_id,
                topic_id,
                partition_id = partition_metadata.id,
                partition_dir = directory,
                %source,
                "cannot tell which incarnation this partition directory belongs to; \
                 tombstoning the partition instead of serving it"
            );
            refuse().await?;
            return Ok(None);
        }
        Err(source) => return Err(revision_io(source)),
    };
    if initialization.is_none()
        && dates.missing_copy_needs_recovery(
            partition_metadata.created_op,
            partition_metadata.created_at.as_micros(),
            replica_count,
        )
        && !journal::PartitionPrepareJournal::has_published_frontier(&prepares_dir)
            .await
            .map_err(|source| ServerError::PartitionPrepareWalIo {
                dir: prepares_dir,
                source,
            })?
    {
        // The reconciler reaches here for a copy of a wider group, and boot only
        // on a single-node server. A load would take the empty log for a new
        // member's and let it elect, so a wider group rebuilds instead.
        if replica_count > 1 {
            return Box::pin(build_partition_fresh(
                config,
                dates,
                partitions.config(),
                namespace,
                partition_stats,
                created_revision,
                partition_metadata.created_op,
                partition_metadata.created_at.as_micros(),
                topic_runtime,
                cluster_id,
                self_replica_id,
                placement,
                partition_metadata.created_view,
                bus,
            ))
            .await
            .map(Some);
        }
        error!(
            namespace_raw = namespace.inner(),
            created_revision,
            "this node alone stores the partition, and its storage began after the \
             partition was created without any record of it: refusing to serve it from \
             offset 0; delete and recreate the topic to accept the loss"
        );
        refuse().await?;
        return Ok(None);
    }
    // Both durability policies persist consensus files. Fence the incarnation
    // before loading; only Persisted requires the hierarchy barrier below.
    if marker.is_none() {
        create_partition_file_hierarchy(
            stream_id,
            topic_id,
            namespace.partition_id(),
            partitions.config(),
        )
        .await?;
        if topic_runtime.durability.is_persisted()
            || topic_runtime.consumer_offset_durability.is_persisted()
        {
            persist_partition_hierarchy(&directory, &config.get_system_path()).await?;
        }
        record_created_revision(&directory, created_revision).await?;
    }
    // Heap-pinned: the loader's and the rebuilder's futures side by side
    // outgrow clippy's `large_futures` cap, and this runs once per partition.
    let loaded = match Box::pin(load_partition(
        config,
        dates,
        partitions.config(),
        namespace,
        Arc::clone(&partition_stats),
        partition_metadata,
        topic_runtime,
        cluster_id,
        self_replica_id,
        placement,
        Rc::clone(&bus),
        store_view,
    ))
    .await
    {
        // Once, and without the view: the chain is on disk now, and recovery
        // checks it by the rules of any other chain.
        Err(ServerError::PartitionChainRebuilt { .. }) => {
            *chain = ChainRecovery::Rebuilt;
            Box::pin(load_partition(
                config,
                dates,
                partitions.config(),
                namespace,
                Arc::clone(&partition_stats),
                partition_metadata,
                topic_runtime,
                cluster_id,
                self_replica_id,
                placement,
                Rc::clone(&bus),
                None,
            ))
            .await
        }
        loaded => loaded,
    };
    match loaded {
        Ok(partition) => {
            // Its files loaded as the committed incarnation, so the records that
            // name it hold the right revision to put a checksum on.
            for (directory, record) in [(&directory, marker), (&initialization_dir, initialization)]
            {
                if record.is_some_and(|record| !record.checked) {
                    add_revision_checksum(directory, created_revision).await;
                }
            }
            Ok(Some(partition))
        }
        // ONE damaged local chain must not take the node down. The shapes
        // this refuses are structural -- what a failed state-transfer
        // quarantine leaves behind, or damage the recovery walk proved
        // inside a segment. What follows depends on whether a peer can
        // restore the data. With peers, the segment files are fenced
        // aside (keeping the superblock so the group cannot re-enter
        // view 0), the group is materialised fresh, and the ordinary
        // rejoin path (repair, then state transfer on a refused floor)
        // refills it. Single-replica, only a chain-shape refusal whose
        // planned chain provably holds ZERO recoverable bytes still
        // fences and rebuilds: nothing servable is at stake, so an empty
        // rebuild hides no loss. The verdict variant alone is not that
        // evidence -- a hole and an orphan empty segment both fire over
        // fully populated chains -- which is why the gate reads the byte
        // total the refusal carries. Every other refusal tombstones,
        // leaving its files exactly where they are: a rebuilt empty
        // partition answers polls exactly like a healthy empty one and
        // hides the loss, while an unrouted namespace is a failure an
        // operator can see.
        Err(ServerError::PartitionRecovery(PartitionRecoveryError::Refused {
            dir,
            reason,
            ..
        })) => {
            // A rebuilt chain that recovery refuses counts as a refusal too.
            if *chain == ChainRecovery::Rebuilt
                || matches!(reason, PartitionRecoveryRefusal::ChainLost { .. })
            {
                *chain = ChainRecovery::Refused;
            }
            let partition_dir = dir.to_string_lossy().into_owned();
            let rebuild_for_rejoin = replica_count > 1
                || matches!(
                    reason,
                    PartitionRecoveryRefusal::Hole {
                        recoverable_bytes: 0,
                        ..
                    } | PartitionRecoveryRefusal::EmptyNonTailSegment {
                        recoverable_bytes: 0,
                        ..
                    }
                );
            error!(
                stream_id,
                topic_id,
                partition_id = partition_metadata.id,
                partition_dir,
                %reason,
                "refusing the recovered segment chain"
            );
            // A pass-A refusal folded nothing into the stats (recovery
            // counts only accepted chains), but the hydrate-reopen refusal
            // arrives after a fully counted load, so clear them either way.
            partition_stats.zero_out_all();
            if !rebuild_for_rejoin {
                // No quarantine here, mirroring the superblock arm below:
                // a tombstone is only durable if its cause is. Fencing the
                // chain aside would leave the next boot zero segments to
                // walk, so it would re-seed from the surviving superblock,
                // plant a fresh segment, and serve the partition empty
                // with no refusal logged. Left at their real paths, the
                // same files re-derive this verdict (and this log line)
                // every boot, and the reconciler's tombstone gate keeps
                // the namespace away from a fresh build, whose
                // initial-segment open would truncate the oldest refused
                // segment in place. The one refusal whose cause is NOT
                // durable is `StorageSizeMismatch`: it fires from the
                // reopen right after recovery truncated the same file, so
                // the next boot re-walks the already-truncated bytes and,
                // unless the length diverges again, accepts the chain
                // instead of re-tombstoning -- acceptable for an
                // assertion that the filesystem lied about a length.
                // `%reason` repeated on purpose: this is the line an
                // operator greps to enumerate dark partitions, so it has
                // to carry the verdict on its own.
                error!(
                    stream_id,
                    topic_id,
                    partition_id = partition_metadata.id,
                    partition_dir,
                    %reason,
                    "no peer replica holds this partition's data; leaving the refused \
                     segment files in place and tombstoning it instead of serving it \
                     empty"
                );
                refuse().await?;
                return Ok(None);
            }
            if replica_count > 1 {
                partitions::state_transfer::mark_materialization_missing(
                    &partition_dir,
                    partition_metadata.created_revision,
                )
                .await
                .map_err(|error| {
                    error!(%error, "cannot persist missing-materialization fence");
                    ServerError::Iggy(Box::new(IggyError::CannotSyncFile))
                })?;
            }
            match partitions::state_transfer::quarantine_partition_files(
                &partition_dir,
                (replica_count > 1).then_some(partition_metadata.created_revision),
            )
            .await
            {
                Ok(fenced_dir) => error!(
                    stream_id,
                    topic_id,
                    partition_id = partition_metadata.id,
                    fenced_dir,
                    "quarantined the refused segment files; they are kept for inspection"
                ),
                Err(error) => {
                    // NOT rebuilt: `build_partition_fresh` reaches
                    // `ensure_initial_segment`, which opens segment 0 with
                    // `file_exists = false` and TRUNCATES whatever the
                    // failed quarantine left behind. The likeliest failures
                    // (suffix cap exhausted, `create_dir_all`) move zero
                    // files, so rebuilding would destroy the oldest segment
                    // on the first attempt while the higher-offset survivors
                    // keep refusing every boot -- a loop that never
                    // terminates and eats the chain one segment at a time.
                    // Tombstone instead: the namespace stays unmaterialised
                    // and unrouted, the reconciler backs off, and an
                    // operator still has every byte.
                    error!(
                        stream_id,
                        topic_id,
                        partition_id = partition_metadata.id,
                        partition_dir,
                        %error,
                        "failed to quarantine the refused segment files; leaving this \
                         partition tombstoned rather than rebuilding over them"
                    );
                    refuse().await?;
                    return Ok(None);
                }
            }
            Box::pin(build_partition_fresh(
                config,
                dates,
                partitions.config(),
                namespace,
                Arc::clone(&partition_stats),
                partition_metadata.created_revision,
                partition_metadata.created_op,
                partition_metadata.created_at.as_micros(),
                topic_runtime,
                cluster_id,
                self_replica_id,
                placement,
                partition_metadata.created_view,
                Rc::clone(&bus),
            ))
            .await
            .map(Some)
        }
        // No guess about a damaged history mark is safe. One lets a copy that
        // lost its history acknowledge, the other lets its group start empty.
        Err(ref error @ ServerError::PartitionCreatedRevisionIo { ref source, .. })
            if source.kind() == std::io::ErrorKind::InvalidData =>
        {
            error!(%error, namespace_raw = namespace.inner(), "unreadable history mark; refusing partition");
            partition_stats.zero_out_all();
            refuse().await?;
            Ok(None)
        }
        // An untrustworthy superblock fences ONE group, not the node. The
        // segment files stay exactly where they are -- unlike a refused
        // chain, the data on disk is not the thing in doubt -- so there is
        // nothing to quarantine and nothing to rebuild: rebuilding fresh
        // would hand this replica a view-0 identity while a record it
        // cannot read says otherwise. Tombstoned, the namespace stays
        // unmaterialised and unrouted, the reconciler backs off, and an
        // operator has every byte plus a message naming the directory.
        Err(
            error @ (ServerError::PartitionSuperblockVersionUnknown { .. }
            | ServerError::PartitionSuperblockUnverifiable { .. }
            | ServerError::PartitionSuperblockUndecodable { .. }
            | ServerError::PartitionSuperblockIdentityMismatch { .. }
            | ServerError::PartitionViewBelowCreation { .. }
            | ServerError::PartitionWalViewBelowCreation { .. }),
        ) => {
            error!(
                stream_id,
                topic_id,
                partition_id = partition_metadata.id,
                %error,
                "cannot trust this partition's durable consensus state; tombstoning the \
                 partition instead of serving it"
            );
            partition_stats.zero_out_all();
            refuse().await?;
            Ok(None)
        }
        Err(ServerError::PartitionSuperblockIo { dir, source })
            if is_descriptor_exhaustion(&source) =>
        {
            Err(ServerError::PartitionSuperblockIo { dir, source })
        }
        Err(error @ ServerError::PartitionSuperblockIo { .. }) if replica_count == 1 => {
            error!(%error, stream_id, topic_id, partition_id = partition_metadata.id, "Cannot read singleton partition superblock, tombstoning partition");
            partition_stats.zero_out_all();
            refuse().await?;
            Ok(None)
        }
        Err(error) => Err(error),
    }
}

/// The durable view of a matching record, or the creation view when the record cannot be trusted. A singleton has no peer to answer and returns `None`.
///
/// # Errors
/// [`ServerError::PartitionSuperblockIo`] when a slot cannot be read.
pub async fn refused_partition_view(
    config: &ServerConfig,
    namespace: IggyNamespace,
    partition: &Partition,
    cluster_id: u128,
    node: u8,
    placement: impl Into<GroupPlacement>,
) -> Result<Option<u32>, ServerError> {
    let placement: GroupPlacement = placement.into();
    if placement.replica_count() == 1 {
        return Ok(None);
    }
    let directory = config.get_partition_path(
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
    );
    let latest = PingPongSuperblock::inspect(Path::new(&directory))
        .await
        .map_err(|source| ServerError::PartitionSuperblockIo {
            dir: PathBuf::from(&directory),
            source,
        })?;
    let identity = ReplicaIdentity {
        cluster: cluster_id,
        replica_id: node,
        replica_count: placement.replica_count(),
    };
    let view_floor = placement
        .committed_view
        .unwrap_or(partition.created_view)
        .max(partition.created_view);
    if let Ok(Some(state)) =
        decode_partition_superblock(latest, &directory, identity, partition.created_view)
        && validate_recorded_group(
            &directory,
            Some(&state),
            namespace,
            partition.created_revision,
            node,
            None,
            &placement,
        )
        .is_ok()
    {
        return Ok(Some(state.view.max(view_floor)));
    }
    Ok(Some(view_floor))
}

#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
async fn load_partition(
    config: &ServerConfig,
    dates: StorageDates,
    partitions_config: &PartitionsConfig,
    namespace: IggyNamespace,
    stats: Arc<PartitionStats>,
    partition_metadata: &Partition,
    runtime_options: TopicRuntimeOptions,
    cluster_id: u128,
    self_replica_id: u8,
    placement: impl Into<GroupPlacement>,
    bus: Rc<IggyMessageBus>,
    store_view: Option<&StoreView>,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    let placement: GroupPlacement = placement.into();
    let replica_count = placement.replica_count();
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_id = namespace.partition_id();
    let first_initialization =
        partition_needs_initialization(config, namespace, partition_metadata.created_revision)
            .await?;
    let partition_dir = config.get_partition_path(stream_id, topic_id, partition_id);
    // Before the prepare WAL opens and recreates the `.log` its frontier ends
    // in: the refusal holds only while no `.log` stands in the directory, and
    // the store may extend a local log backwards but never stands in for one.
    if keeps_chain(runtime_options)
        && !first_initialization
        && holds_neither_chain_nor_log(partitions_config, namespace).await?
    {
        let local = LocalFront {
            front: None,
            watermark: partition_metadata.deleted_up_to_offset,
            floor: None,
            stems_without_log: &[],
        };
        if let ChainLoss::Refuse(lost) = chain_loss(&local) {
            return Err(chain_lost(&partition_dir, namespace, lost));
        }
    }
    // (view, log_view) come from the group's durable superblock when present;
    // a present but unverifiable record already refused boot inside
    // `open_partition_superblock`.
    let (superblock, recovered_state) = open_partition_superblock(
        &partition_dir,
        ReplicaIdentity {
            cluster: cluster_id,
            replica_id: self_replica_id,
            replica_count,
        },
        partition_metadata.created_view,
    )
    .await?;
    let resolved = validate_recorded_group(
        &partition_dir,
        recovered_state.as_ref(),
        namespace,
        partition_metadata.created_revision,
        self_replica_id,
        dates.incarnation,
        &placement,
    )?;
    let view_floor = resolved.view_floor;

    // A recovered partition lost its journal state with the process: the
    // partition journal is in-memory and segments carry no op numbers, so
    // this replica cannot know the group's (op, commit) even when the
    // superblock restored its view. In a cluster it boots as a
    // quorum-invisible backup and probes for the current view
    // (`RequestStartView`): the view's primary answers with a `StartView`,
    // journal repair fills the rejoin window, and the commit floor settles
    // at the serving peer's retention point. The probe re-broadcasts on its
    // timeout, so it needs no live mesh at boot. Single-replica groups
    // have no peer to ask and keep the plain init.
    let join = if replica_count > 1 {
        JoinMode::ProbeAsBackup {
            await_state_transfer: false,
        }
    } else {
        JoinMode::Init
    };
    // Request queue holds 2x the prepare depth (buffered requests drain as
    // prepares commit); depth is the per-partition `[partition]` knob.
    let prepare_queue_depth = config.partition.prepare_queue_depth;
    let timers = consensus_timers(config);
    let consensus = partition_consensus(
        cluster_id,
        self_replica_id,
        resolved,
        namespace,
        bus,
        LocalPipeline::with_capacities(prepare_queue_depth, prepare_queue_depth * 2),
        VsrRestore {
            timers: &timers,
            durable_view: recovered_state
                .as_ref()
                .map(|state| (state.view, state.log_view)),
            view_fallback: Some(view_floor.unwrap_or(partition_metadata.created_view)),
            seed_view: None,
            incarnation: Some(rand::random::<u128>() | 1),
            join,
        },
    )?;
    consensus.set_recovery_election_allowed(first_initialization);
    let pending = replica_count > 1
        && history_record_pending(config, namespace, partition_metadata.created_revision).await?;
    consensus.set_copy_history(consensus::CopyHistory::from_storage(
        !pending,
        dates.copy_predates_disk(
            partition_metadata.created_op,
            partition_metadata.created_at.as_micros(),
        ),
    ));

    // No prepare-timestamp floor is restored here: the partition consensus
    // journal is non-durable today, so there is no persisted head to observe
    // (unlike `restore_metadata_consensus`, which observes its restored head).
    // When PartitionJournal becomes durable (the milestone named in the
    // multi-shard wiring commit body), observe the restored head and the max
    // recovered message timestamp here, or an NTP rewind across a restart could
    // regress persisted `base_timestamp`.

    let wal_directory =
        Path::new(&partition_dir).join(format!("prepares-{}", partition_metadata.created_revision));
    let wal_error = |source: std::io::Error| match source.kind() {
        std::io::ErrorKind::InvalidData
        | std::io::ErrorKind::UnexpectedEof
        | std::io::ErrorKind::NotFound => {
            ServerError::PartitionRecovery(PartitionRecoveryError::Refused {
                dir: PathBuf::from(&partition_dir),
                stream_id: namespace.stream_id(),
                topic_id: namespace.topic_id(),
                partition_id: namespace.partition_id(),
                reason: PartitionRecoveryRefusal::PrepareWal {
                    directory: wal_directory.clone(),
                    source,
                },
            })
        }
        _ => ServerError::PartitionPrepareWalIo {
            dir: wal_directory.clone(),
            source,
        },
    };
    let recovered_persistence = {
        let directory = wal_directory.clone();
        if replica_count == 1
            && !first_initialization
            && !journal::PartitionPrepareJournal::has_published_frontier(&directory)
                .await
                .map_err(wal_error)?
        {
            return Err(wal_error(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "existing singleton partition is missing its prepare WAL frontier",
            )));
        }
        if replica_count > 1 && !first_initialization {
            PartitionPersistence::fence_missing_history(
                &directory,
                partition_metadata.created_revision,
            )
            .await
            .map_err(wal_error)?;
        }
        let (persistence, prepares) = PartitionPersistence::open_with_capacity(
            &directory,
            namespace.inner(),
            partition_metadata.created_revision,
            partitions::WalStorage::default(),
            config.partition.wal_bytes_max.as_bytes_u64(),
            runtime_options
                .preallocate_segments
                .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS),
        )
        .await
        .map_err(wal_error)?;
        if let Some(log_view) = persistence.certified_log_view()
            && log_view != 0
            && log_view < partition_metadata.created_view
        {
            return Err(ServerError::PartitionWalViewBelowCreation {
                dir: directory,
                log_view,
                created_view: partition_metadata.created_view,
            });
        }
        (persistence, prepares)
    };
    let segment_checkpoint = recovered_persistence.0.segment_checkpoint();
    let history_published = !first_initialization && recovered_persistence.0.recovered_frontier();
    // A retry of a failed first build finds that build's frontier and waits for
    // every other member like a restart, so one absent member stalls the group.
    // Accepted: the case is rare, and no in-process record says who wrote it.
    let prior_life = copy_has_prior_life(
        first_initialization,
        recovered_state.is_some(),
        recovered_persistence.0.recovered_frontier(),
    );
    let mut partition = IggyPartition::new(stats.clone(), consensus);
    partition
        .register_builtin_state_machines()
        .map_err(ServerError::PartitionStateMachines)?;
    partition.set_runtime_options(runtime_options);
    // The chain file comes with the partition of a tiered topic, and a chain
    // that a crash left short of a record is completed here.
    if runtime_options.tiered_storage {
        partition.enable_tiering(partitions::object_prefix(
            namespace,
            partition_metadata.created_revision,
        ));
    }
    partition.set_superblock(superblock, recovered_state.as_ref());
    // Recovered partitions honor the same config-surfaced ring ceilings as the
    // fresh-create path (build_partition_fresh). Retention is already off for
    // single-replica groups, so this only sizes the multi-replica ring.
    partition.log.journal().inner.set_ring_caps(
        config.partition.evicted_ring_capacity,
        config.partition.evicted_ring_bytes_max.as_bytes_u64(),
    );
    partition.set_dedup_clients_max(config.partition.dedup_clients_max);
    partition.set_consumer_offsets_max(config.partition.consumer_offsets_max);
    partition.set_offset_reservation_lease(config.partition.offset_reservation_lease);
    partition.set_partition_dir(partition_dir.clone());
    partition.set_created_revision(partition_metadata.created_revision);
    partition.set_free_space_reserve(crate::sysinfo_probe::free_space_reserve());
    partition
        .restore_retry_checkpoint(recovered_persistence.0.checkpoint_op())
        .await
        .map_err(wal_error)?;
    let recovered = recover_partition_segments(
        partitions_config,
        namespace,
        runtime_options,
        &stats,
        segment_checkpoint,
    )
    .await?;
    // Only a directory this incarnation initialized and wrote history to:
    // the store may extend a local log backwards, and never stands in for one.
    let lost_chain = (keeps_chain(runtime_options)
        && recovered.chain.is_none()
        && history_published)
        .then(|| LostChain {
            front: recovered
                .segments
                .first()
                .map(|recovered| recovered.segment.start_offset),
            stems_without_log: recovered.stems_without_log.clone(),
            watermark: partition_metadata.deleted_up_to_offset,
            checkpoint_start: segment_checkpoint.map(|checkpoint| checkpoint.start_offset),
            namespace,
            prefix: partitions::object_prefix(namespace, partition_metadata.created_revision),
        });
    hydrate_partition_log(
        &mut partition,
        &partition_dir,
        stream_id,
        topic_id,
        partition_id,
        recovered,
    )
    .await?;

    partition.created_at = partition_metadata.created_at;
    restore_partition_offsets(&mut partition, recovered_state.as_ref(), segment_checkpoint);

    recover_consumer_offsets(&mut partition, partitions_config, namespace).await?;
    if !partition.log.has_segments() {
        ensure_initial_segment(
            &mut partition,
            partitions_config,
            namespace,
            segment_checkpoint.is_some(),
        )
        .await?;
    }

    open_partition_persistence(&mut partition, config, Some(recovered_persistence)).await?;
    if let Some(lost) = lost_chain {
        // The floor is known only now: advances the WAL holds past its
        // checkpoint count, as a replica may have evicted on them.
        let floor = partition.recovered_tiered_floor();
        match lost.decide(floor) {
            ChainLoss::Fresh => {}
            ChainLoss::Refuse(refusal) => {
                partition.stats.zero_out_all();
                return Err(chain_lost(&partition_dir, namespace, refusal));
            }
            ChainLoss::Rebuild => {
                let rebuilt =
                    rebuild_lost_chain(&partition, &partition_dir, &lost, floor, store_view).await;
                partition.stats.zero_out_all();
                rebuilt?;
                return Err(ServerError::PartitionChainRebuilt {
                    stream_id,
                    topic_id,
                    partition_id,
                });
            }
        }
    }
    ensure_initial_segment(&mut partition, partitions_config, namespace, true).await?;
    if replica_count == 1 && !partition.durability().is_persisted() {
        partition
            .reanchor_to_offset_frontier(partitions_config)
            .await
            .map_err(|error| ServerError::Iggy(Box::new(error)))?;
    }
    // Only now does the ceiling see the replayed data and the re-anchored reservation. An offset
    // whose store the replay does not restore would otherwise stay clamped below its data.
    if let Err(error) = clamp_consumer_offsets(&partition, namespace).await {
        partition.stats.zero_out_all();
        return Err(error.into());
    }
    if let Err(error) =
        record_partition_initialization(config, namespace, partition_metadata.created_revision)
            .await
    {
        partition.stats.zero_out_all();
        return Err(error);
    }
    partition.fence_restarted_copy(prior_life);
    Ok(partition)
}

/// Whether the partitions of a topic with `runtime_options` keep a chain file
/// that lists their evicted segments. A partition that places its batches
/// keeps its long-term log instead.
const fn keeps_chain(runtime_options: TopicRuntimeOptions) -> bool {
    runtime_options.tiered_storage && !runtime_options.places_batches
}

/// What a load knows of a tiered partition that found no chain file.
struct LostChain {
    /// The first offset of the first `.log` segment loading found.
    front: Option<u64>,
    stems_without_log: Vec<u64>,
    watermark: u64,
    /// The first offset of the segment the WAL checkpoint names.
    checkpoint_start: Option<u64>,
    namespace: IggyNamespace,
    prefix: ObjectPrefix,
}

impl LostChain {
    fn local_front(&self, floor: Option<u64>) -> LocalFront<'_> {
        LocalFront {
            front: self.front,
            watermark: self.watermark,
            floor,
            stems_without_log: &self.stems_without_log,
        }
    }

    fn decide(&self, floor: Option<u64>) -> ChainLoss {
        chain_loss(&self.local_front(floor))
    }
}

/// Rebuild the lost chain of `partition` from `store_view`, and write it.
///
/// # Errors
/// [`ServerError::PartitionChainMissing`] while `store_view` does not answer
/// what the partition asks of the store now, a refusal when the view does not
/// account for every offset below the local log, and the I/O failure of a
/// read of an anchor or of the write.
async fn rebuild_lost_chain(
    partition: &IggyPartition<Rc<IggyMessageBus>>,
    partition_dir: &str,
    lost: &LostChain,
    floor: Option<u64>,
    store_view: Option<&StoreView>,
) -> Result<(), ServerError> {
    let namespace = lost.namespace;
    let local = lost.local_front(floor);
    let front = lost.front.unwrap_or_default();
    let local_sealed: Vec<(u64, u64)> = partition
        .log
        .segments()
        .split_last()
        .map_or(&[][..], |(_, sealed)| sealed)
        .iter()
        .filter(|segment| {
            segment.sealed
                && segment.size > IggyByteSize::default()
                && floor.is_some_and(|floor| segment.end_offset <= floor)
        })
        .map(|segment| (segment.start_offset, segment.end_offset))
        .collect();
    let request = StoreViewRequest {
        prefix: lost.prefix,
        from: local.first_kept(),
        front,
        local_sealed: local_sealed.iter().map(|(start, _)| *start).collect(),
    };
    let missing = |request: StoreViewRequest| ServerError::PartitionChainMissing {
        stream_id: namespace.stream_id(),
        topic_id: namespace.topic_id(),
        partition_id: namespace.partition_id(),
        request: Box::new(request),
    };
    let Some(view) = store_view.filter(|view| view.request == request) else {
        return Err(missing(request));
    };
    let anchors = read_anchors(partition_dir, &lost.stems_without_log, front).await?;
    let rebuilt = match rebuild_front(
        view,
        &RebuildInput {
            local,
            created_revision: lost.prefix.created_revision,
            anchors: &anchors,
            local_sealed: &local_sealed,
            checkpoint_start: lost.checkpoint_start,
        },
    ) {
        Ok(rebuilt) => rebuilt,
        Err(RebuildFailure::Lost(refusal)) => {
            return Err(chain_lost(partition_dir, namespace, refusal));
        }
        Err(RebuildFailure::Unread { start, error }) => {
            warn!(
                namespace_raw = namespace.inner(),
                start,
                %error,
                "the object store did not answer for a segment that the rebuild of a lost \
                 segment chain needs; it is read again"
            );
            return Err(missing(request));
        }
    };
    match &view.manifest {
        ManifestRead::TooLarge { size } => warn!(
            namespace_raw = namespace.inner(),
            size,
            limit = MANIFEST_CROSS_CHECK_BYTES_MAX,
            "the manifest is too large to read, so the rebuilt segment chain is not checked \
             against it"
        ),
        ManifestRead::Undecodable(error) => warn!(
            namespace_raw = namespace.inner(),
            %error,
            "the manifest does not decode, so the rebuilt segment chain is not checked against it"
        ),
        ManifestRead::Absent | ManifestRead::Read(_) => {}
    }
    let chain = Chain {
        prefix: lost.prefix,
        valid_len: (HEADER_SIZE + rebuilt.records.len() * RECORD_SIZE) as u64,
        records: rebuilt.records,
        torn_tail: false,
    };
    write_chain(partition_dir, &chain).await.map_err(|source| {
        ServerError::PartitionChainRebuildIo {
            dir: PathBuf::from(partition_dir),
            source,
        }
    })?;
    info!(
        namespace_raw = namespace.inner(),
        remote_segments = rebuilt.remote_segments,
        confirmed_local_segments = rebuilt.confirmed_local,
        trim_point = ?rebuilt.trim_point,
        front,
        "rebuilt the lost segment chain of the partition from the object store"
    );
    Ok(())
}

/// The anchors beside the segments starting at `stems` and at `front`, by
/// the start offset of the segment each stands beside.
async fn read_anchors(
    partition_dir: &str,
    stems: &[u64],
    front: u64,
) -> Result<BTreeMap<u64, SegmentAnchor>, ServerError> {
    let mut anchors = BTreeMap::new();
    for start in stems.iter().copied().chain([front]) {
        let anchor = read_anchor(partition_dir, start).await.map_err(|source| {
            ServerError::PartitionChainRebuildIo {
                dir: PathBuf::from(partition_dir),
                source,
            }
        })?;
        anchors.extend(anchor.map(|anchor| (start, anchor)));
    }
    Ok(anchors)
}

/// The refusal of a partition whose lost chain leaves `refusal` unaccounted
/// for.
fn chain_lost(partition_dir: &str, namespace: IggyNamespace, refusal: ChainLost) -> ServerError {
    ServerError::PartitionRecovery(PartitionRecoveryError::Refused {
        dir: PathBuf::from(partition_dir),
        stream_id: namespace.stream_id(),
        topic_id: namespace.topic_id(),
        partition_id: namespace.partition_id(),
        reason: refusal.into(),
    })
}

/// Restore the offset counter of a recovered partition from what boot could
/// prove about its offset space.
///
/// Three carriers, weakest last: the sized segments' end offset, an empty
/// chain's file name (a state-transfer install at the group frontier), and the
/// superblock's durable frontier as a lower bound over both.
fn restore_partition_offsets(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    recovered_state: Option<&VsrState>,
    segment_checkpoint: Option<SegmentPosition>,
) {
    let sized_end = partition
        .log
        .segments()
        .iter()
        .filter(|segment| segment.size > IggyByteSize::default())
        .map(|segment| segment.end_offset)
        .max();
    // An empty chain whose segment is named for a nonzero offset is the
    // shape a state-transfer install (or its converge) plants at the group
    // frontier after the origin GC'd everything: the file name carries the
    // frontier, and re-minting offsets from 0 here would fork this
    // replica's batch stamps from the rest of the group after a restart.
    //
    // Bounded by the durable frontier: an install writes it at the group
    // frontier, so the name is corroborated, while the boot re-anchor and
    // `ensure_initial_segment` plant at `mint_frontier()`, a RESERVATION that
    // names no data and leaves the frontier far below. Without the bound two
    // crashes under the flush threshold promote 65537 to committed on a
    // partition holding nothing, and `store_consumer_offset` admits the hole.
    let durable_frontier = recovered_state.map_or(0, |state| state.offset_frontier);
    let empty_frontier = partition
        .log
        .segments()
        .iter()
        .map(|segment| segment.start_offset)
        .max()
        .map(|start| start.min(durable_frontier))
        .filter(|&start| sized_end.is_none() && start > 0);
    let checkpoint_end =
        segment_checkpoint.and_then(|checkpoint| checkpoint.next_offset.checked_sub(1));
    let current_offset = sized_end
        .or_else(|| empty_frontier.map(|start| start - 1))
        .max(checkpoint_end);
    partition.recovered_durable_offset = sized_end.max(checkpoint_end);
    // The OFFSET COUNTER is restored from that file name (above), but the
    // `installed_frontier` CLAIM deliberately is not: the claim says "everything
    // below me is represented here", and `converge_to_empty_after_failed_install`
    // refuses to make it when staged segments were dropped -- yet a converge
    // plants exactly the same empty `{frontier:020}.log` a legitimate empty
    // install does, so boot provably cannot tell them apart. Re-deriving it here
    // would hand the refused claim back: the repair floor stand-in would accept a
    // commit floor over ops this replica holds zero bytes for, and the replica
    // would pass the serve gate and offer that emptiness onward, making a peer
    // unlink its own chain. Leaving it `None` costs one spurious full
    // re-transfer on the legitimate empty-install restart; a false caught-up
    // claim is not recoverable. A durable home for the frontier (the partition
    // superblock already reserves a field) is what would settle it properly.
    let counter = current_offset.unwrap_or(0);
    partition.offset.store(counter, Ordering::Release);
    partition.dirty_offset.store(counter, Ordering::Relaxed);
    partition.set_offset_space_used(current_offset.is_some());
    // The durable frontier is a LOWER BOUND on top of what the segments proved:
    // it is the only carrier left when the segments that named the frontier are
    // gone (an all-GC'd origin's install, a crash inside the swap window), and
    // taking the max means real recovered data always wins.
    partition.restore_offset_frontier(recovered_state);
}

/// Recover this partition's persisted segment chain, stamping each segment
/// with the topic's effective segment size (the per-topic value when the
/// topic was created with one, else the shared segment-size default).
///
/// The topic's effective `persisted` goes in for the same reason: it is
/// what tells recovery whether a durable index entry the log cannot back is a
/// benign torn index or previously durable data the log lost.
async fn recover_partition_segments(
    partitions_config: &PartitionsConfig,
    namespace: IggyNamespace,
    runtime_options: TopicRuntimeOptions,
    stats: &PartitionStats,
    checkpoint: Option<SegmentPosition>,
) -> Result<RecoveredLog, PartitionRecoveryError> {
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_id = namespace.partition_id();
    let segment_size = runtime_options.effective_segment_size();
    let persisted = runtime_options.durability.is_persisted();
    let recovered = if runtime_options.places_batches {
        load_placed_segments(
            partitions_config,
            namespace,
            segment_size,
            stats,
            checkpoint,
        )
        .await
    } else if keeps_chain(runtime_options) {
        load_tiered_segments(
            partitions_config,
            namespace,
            segment_size,
            persisted,
            stats,
            checkpoint,
        )
        .await
    } else if checkpoint.is_some() {
        load_persisted_segments_with_checkpoint(
            partitions_config,
            namespace,
            segment_size,
            persisted,
            stats,
            checkpoint,
        )
        .await
    } else {
        load_persisted_segments(partitions_config, namespace, segment_size, persisted, stats).await
    };
    recovered.map_err(|source| {
        error!(
            stream_id,
            topic_id,
            partition_id,
            error = %source,
            "failed to load partition log during server bootstrap"
        );
        source
    })
}

/// Materialise a brand-new [`IggyPartition`] for a namespace that has no on-disk state yet.
///
/// Counterpart to [`load_partition_or_fence`], which hydrates from
/// on-disk state; this builder is the runtime path invoked by the
/// reconciliation loop when a committed `CreateTopic` /
/// `CreatePartitions` metadata event names a partition the local shard
/// has not yet materialised and has no directory for. A directory
/// already on disk is routed through the loader instead, so a prior
/// life's segments are hydrated rather than built over.
///
/// Steps performed. 1 to 4 are idempotent on retry after a partial failure; the
/// claim is last precisely because it is not (see its own comment):
/// 1. Create directory hierarchy on disk.
/// 2. Build per-partition VSR consensus group, resuming any superblock-recorded view.
/// 3. Configure empty consumer-offset storage with the on-disk paths set.
/// 4. Provision the initial segment + writers (offset 0).
/// 5. Claim the group's first offset-reservation block (solo groups with a store).
///
/// The namespace arrives packed, so its components are in range by
/// construction. Metadata admission is what bounds them.
///
/// `created_view` is the committed assignment's initial view, independent of
/// metadata leadership. Every replica seeds a fresh group from that value.
/// A restart keeps it as a view floor while probing for the live view, without
/// assigning it to the recovered log.
///
/// The returned partition's `offset` / `dirty_offset` are `0` and its
/// `OffsetSpace` is unused, mirroring a clean append starting at the empty
/// segment.
///
/// # Errors
///
/// Returns [`ServerError`] when directory creation, superblock recovery,
/// segment provisioning, or the first offset-reservation claim fails.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub async fn build_partition_fresh(
    config: &ServerConfig,
    dates: StorageDates,
    partitions_config: &PartitionsConfig,
    namespace: IggyNamespace,
    stats: Arc<PartitionStats>,
    created_revision: u64,
    created_op: u64,
    created_at_us: u64,
    runtime_options: TopicRuntimeOptions,
    cluster_id: u128,
    self_replica_id: u8,
    placement: impl Into<GroupPlacement>,
    created_view: u32,
    bus: Rc<IggyMessageBus>,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    let placement: GroupPlacement = placement.into();
    let replica_count = placement.replica_count();
    if partition_retirement_fence(&config.get_system_path(), namespace)
        .await?
        .is_some_and(|recorded| recorded >= created_revision)
    {
        return Err(ServerError::PartitionRetirementFenced {
            namespace_raw: namespace.inner(),
            created_revision,
        });
    }
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_id = namespace.partition_id();
    let first_initialization =
        partition_needs_initialization(config, namespace, created_revision).await?;
    // The initialization record went with the storage, so this build cannot be
    // told from a first one. A sole member would restart the log at offset 0.
    let lost_with_storage = first_initialization
        && dates.missing_copy_needs_recovery(created_op, created_at_us, replica_count);
    if replica_count == 1 && lost_with_storage {
        return Err(ServerError::PartitionLostWithStorage {
            namespace_raw: namespace.inner(),
            created_revision,
        });
    }
    // A wider group's members joining at the creation view with empty logs
    // would form a quorum and restart it the same way if they all lost their
    // storage. Joining as a prior participant leaves this member out of every
    // election until a member that kept the history transfers it.
    if lost_with_storage {
        warn!(
            stream_id,
            topic_id,
            partition_id,
            created_revision,
            "this node's storage began after the partition was created without any record \
             of it: waiting for a member that kept its history"
        );
    }
    // A first copy of a group past epoch 0 joins history the group already
    // committed, so it waits for a member that holds it like a lost copy does.
    let joins_history = first_initialization
        && (placement.committed.epoch() != ConfigurationEpoch::STATIC
            || placement.stages(self_replica_id));
    let awaits_history = lost_with_storage || joins_history;
    let history_pending =
        mark_history_pending(config, namespace, created_revision, awaits_history).await?;
    let history_gone = history_pending && dates.copy_predates_disk(created_op, created_at_us);

    let partition_dir = config.get_partition_path(stream_id, topic_id, partition_id);
    let restarted = replica_count > 1 && (!first_initialization || awaits_history);
    if replica_count == 1 && !first_initialization {
        let directory = Path::new(&partition_dir).join(format!("prepares-{created_revision}"));
        if !journal::PartitionPrepareJournal::has_published_frontier(&directory)
            .await
            .map_err(|source| ServerError::PartitionPrepareWalIo {
                dir: directory.clone(),
                source,
            })?
        {
            return Err(ServerError::PartitionPrepareWalIo {
                dir: directory,
                source: std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "initialized singleton partition is missing its prepare WAL frontier",
                ),
            });
        }
    }
    create_partition_file_hierarchy(stream_id, topic_id, partition_id, partitions_config)
        .await
        .map_err(|source| {
            error!(
                stream_id,
                topic_id,
                partition_id,
                error = %source,
                "failed to create partition file hierarchy for fresh partition"
            );
            source
        })?;
    if runtime_options.durability.is_persisted()
        || runtime_options.consumer_offset_durability.is_persisted()
    {
        persist_partition_hierarchy(&partition_dir, &config.get_system_path()).await?;
    }
    // Replicated also persists consensus files, so the incarnation fence is
    // required even when the hierarchy barrier above is skipped.
    record_created_revision(&partition_dir, created_revision).await?;

    // The hierarchy create above guarantees the directory exists; recover this
    // group's durable (view, log_view) before choosing how to join, so a
    // restart materialization resumes from the view it last recorded instead
    // of re-entering an older one.
    let (superblock, recovered_state) = open_partition_superblock(
        &partition_dir,
        ReplicaIdentity {
            cluster: cluster_id,
            replica_id: self_replica_id,
            replica_count,
        },
        created_view,
    )
    .await?;
    let resolved = validate_recorded_group(
        &partition_dir,
        recovered_state.as_ref(),
        namespace,
        created_revision,
        self_replica_id,
        dates.incarnation,
        &placement,
    )?;
    let created_view = resolved.view_floor.unwrap_or(created_view);

    // The external initialization record, including after directory loss,
    // distinguishes a prior participant from a fresh group member. Prior
    // participants probe before counting toward quorums.
    let durable_view = recovered_state
        .as_ref()
        .map(|state| (state.view, state.log_view));
    // Shared with the simulator's `init_partition`, which cannot call this
    // builder; see `fresh_group_start`.
    let FreshGroupStart {
        view_fallback,
        seed_view,
        join,
    } = fresh_group_start(restarted, durable_view, created_view);
    // Request queue holds 2x the prepare depth (buffered requests drain as
    // prepares commit); depth is the per-partition `[partition]` knob.
    let prepare_queue_depth = config.partition.prepare_queue_depth;
    let timers = crate::shell::consensus_timers(config);
    let consensus = partition_consensus(
        cluster_id,
        self_replica_id,
        resolved,
        namespace,
        bus,
        LocalPipeline::with_capacities(prepare_queue_depth, prepare_queue_depth * 2),
        VsrRestore {
            timers: &timers,
            durable_view,
            view_fallback,
            // Placement chooses this group's initial view independently of
            // metadata leadership. Use its committed assignment: a late
            // materializer must not invent a higher empty history that could
            // outrank acknowledged entries in the next view change.
            seed_view,
            incarnation: Some(rand::random::<u128>() | 1),
            join,
        },
    )?;

    let mut partition = IggyPartition::new(stats, consensus);
    partition
        .register_builtin_state_machines()
        .map_err(ServerError::PartitionStateMachines)?;
    partition
        .consensus()
        .set_recovery_election_allowed(first_initialization && !awaits_history);
    partition.set_runtime_options(runtime_options);
    // The chain file comes with the partition of a tiered topic, and a chain
    // that a crash left short of a record is completed here.
    if runtime_options.tiered_storage {
        partition.enable_tiering(partitions::object_prefix(namespace, created_revision));
    }
    partition.set_superblock(superblock, recovered_state.as_ref());
    // Surface the evicted-ring ceilings from config onto the fresh journal.
    // IggyPartition::new has already disabled retention for single-replica
    // groups (nobody to serve), so this only sizes the multi-replica ring; the
    // caps are inert while retention is off.
    partition.log.journal().inner.set_ring_caps(
        config.partition.evicted_ring_capacity,
        config.partition.evicted_ring_bytes_max.as_bytes_u64(),
    );
    partition.set_dedup_clients_max(config.partition.dedup_clients_max);
    partition.set_consumer_offsets_max(config.partition.consumer_offsets_max);
    partition.set_offset_reservation_lease(config.partition.offset_reservation_lease);
    partition.set_partition_dir(partition_dir);
    partition.set_created_revision(created_revision);
    partition.set_free_space_reserve(crate::sysinfo_probe::free_space_reserve());
    partition.created_at = IggyTimestamp::now();
    partition.offset.store(0, Ordering::Release);
    partition.dirty_offset.store(0, Ordering::Relaxed);
    partition.set_offset_space_used(false);
    debug_assert!(
        !partition.log.has_segments(),
        "fresh partition must not carry recovered segments"
    );

    // A "fresh" build is also how a FENCED partition comes back (the shard
    // tombstones it and the reconciler rebuilds through here), and the fence
    // deliberately leaves the superblock in place, so the recorded frontier is
    // the rebuild's only anchor.
    //
    // It is a LOWER BOUND, not a guarantee: the record is written on view
    // changes and transfer installs, so it lags the counter arbitrarily -- a
    // fresh joiner that adopted a view while empty and then filled via repair
    // has a record still reading 0, and this rebuild would re-seed at 0. For
    // ordinary crash recovery that staleness is harmless (segments survive and
    // win the max); it is the fence paths that promote the stale bound to sole
    // source of truth. Closing it needs the runtime fence to persist the
    // frontier before quarantining, and the boot-path chain refusal to carry
    // the refused chain's max `end_offset` on its error.
    //
    // A multi-replica group that acks before it persists takes no anchor: its
    // record can name offsets that the group lost, and a rebuild anchored at
    // them refuses every state transfer below them.
    partition.restore_offset_frontier(recovered_state.as_ref());

    recover_consumer_offsets(&mut partition, partitions_config, namespace).await?;
    ensure_initial_segment(&mut partition, partitions_config, namespace, false).await?;

    // Claim the first offset-reservation block HERE so no send ever pays the
    // create, write, file fsync, rename and directory fsync of a first claim
    // inline in the shard's request pump, where the consensus tick is a sibling
    // arm. It is a NEW write on a path that otherwise only READS the superblock:
    // one atomic replace per created partition, serialised with its siblings in
    // the reconciler's addition loop, so it lengthens the window a produce
    // arriving with the create spends parked.
    //
    // LAST of the steps, because a claim written before a step that then fails
    // outlives the create. The reconciler routes any namespace whose directory
    // exists to `load_partition_or_fence`, and step 1 made that directory, so
    // the retry comes back through the loader: `restore_offset_frontier` there
    // resumes the append point at the recorded reservation and holes every
    // offset below it on a partition that never took a write.
    //
    // `0`, not `mint_frontier()`: a rebuild recovers its append point exactly ON
    // the reservation it recorded, so asking to cover the frontier would fail
    // the callee's strict `>` and rewrite the record on every rebuild. Asking
    // only for offset 0 leaves that same check to skip every partition already
    // carrying a reservation, which pays one inline fence on its first send
    // instead, the cost a graceful stop and boot already carries. No-op above
    // one replica and with no store attached, where nothing is reserved.
    //
    // The shard tick takes over from the first mint onward
    // (`needs_offset_reservation_extension`), which stays gated on a partition
    // that has minted so boot cannot write a superblock per idle partition.
    if !partition.reserve_offsets_through(0).await {
        // Not degraded-but-live: the failed write armed the group's superblock
        // retry backoff, and `reserve_offsets_through_retryable` refuses every
        // send arriving inside it with a transient the HTTP plane does not
        // replay. Neither caller escalates: the reconciler backs the namespace
        // off and its retry materialises through the loader, whose partition
        // carries a clear backoff cell, and boot skips the partition, leaving it
        // to that same retry.
        //
        // `ensure_initial_segment` folded its segment into the parent topic
        // before the claim ran, and the retry counts the same file again while
        // recovering it.
        partition.stats.zero_out_all();
        return Err(ServerError::PartitionOffsetReservationClaim {
            stream_id,
            topic_id,
            partition_id,
            namespace_raw: namespace.inner(),
        });
    }

    open_partition_persistence(&mut partition, config, None).await?;
    // A rebuilt single-replica partition keeps its prepare WAL, and the replay above restores
    // its data. The clamp is durable, so it must not run below that data.
    if let Err(error) = clamp_consumer_offsets(&partition, namespace).await {
        partition.stats.zero_out_all();
        return Err(error.into());
    }
    partition
        .consensus()
        .set_copy_history(consensus::CopyHistory::from_storage(
            !history_pending,
            history_gone,
        ));
    if let Err(error) = record_partition_initialization(config, namespace, created_revision).await {
        partition.stats.zero_out_all();
        return Err(error);
    }
    partition.fence_restarted_copy(restarted);
    Ok(partition)
}

/// Mark a missing copy before publishing its initialization record. True
/// while the mark holds.
async fn mark_history_pending(
    config: &ServerConfig,
    namespace: IggyNamespace,
    created_revision: u64,
    lost_with_storage: bool,
) -> Result<bool, ServerError> {
    if !lost_with_storage {
        return history_record_pending(config, namespace, created_revision).await;
    }
    let system_path = config.get_system_path();
    let directory = partition_initialization_path(&system_path, namespace);
    let io_error = |source| ServerError::PartitionCreatedRevisionIo {
        dir: PathBuf::from(&directory),
        source,
    };
    create_dir_all(&directory).await.map_err(io_error)?;
    persist_partition_hierarchy(&directory, &system_path).await?;
    partitions::write_revision_record(&directory, HISTORY_PENDING_FILE, created_revision)
        .await
        .map_err(io_error)?;
    Ok(true)
}

/// Whether a lost build marked this incarnation's copy and the mark stands.
async fn history_record_pending(
    config: &ServerConfig,
    namespace: IggyNamespace,
    created_revision: u64,
) -> Result<bool, ServerError> {
    let directory = partition_initialization_path(&config.get_system_path(), namespace);
    partitions::read_revision_record(&directory, HISTORY_PENDING_FILE)
        .await
        .map(|marked| marked.is_some_and(|marked| marked.revision == created_revision))
        .map_err(|source| ServerError::PartitionCreatedRevisionIo {
            dir: PathBuf::from(directory),
            source,
        })
}

/// Durably remove the history mark, after which the copy may acknowledge.
///
/// # Errors
/// The removal or directory synchronization error.
pub async fn clear_history_pending(
    system_path: &str,
    namespace: IggyNamespace,
) -> Result<(), ServerError> {
    let directory = partition_initialization_path(system_path, namespace);
    let io_error = |source| ServerError::PartitionCreatedRevisionIo {
        dir: PathBuf::from(&directory),
        source,
    };
    if let Err(error) =
        compio::fs::remove_file(Path::new(&directory).join(HISTORY_PENDING_FILE)).await
        && error.kind() != std::io::ErrorKind::NotFound
    {
        return Err(io_error(error));
    }
    DiskStorage
        .sync_directory(Path::new(&directory))
        .await
        .map_err(io_error)
}

fn partition_initialization_path(system_path: &str, namespace: IggyNamespace) -> String {
    format!(
        "{system_path}/{PARTITION_INITIALIZATION_DIR}/{}",
        namespace.inner()
    )
}

pub async fn partition_retirement_fence(
    system_path: &str,
    namespace: IggyNamespace,
) -> Result<Option<u64>, ServerError> {
    let directory = partition_initialization_path(system_path, namespace);
    partitions::read_revision_record(&directory, RETIREMENT_FENCE_FILE)
        .await
        .map(|recorded| recorded.map(|recorded| recorded.revision))
        .map_err(|source| ServerError::PartitionRetirementFenceIo {
            dir: PathBuf::from(directory),
            source,
        })
}

/// A failed incarnation may stop retaining session receipts only once it can
/// no longer rejoin with those receipts missing after a restart.
pub async fn record_partition_retirement_fence(
    system_path: &str,
    namespace: IggyNamespace,
    created_revision: u64,
) -> Result<(), ServerError> {
    if partition_retirement_fence(system_path, namespace)
        .await?
        .is_some_and(|recorded| recorded >= created_revision)
    {
        let directory = partition_initialization_path(system_path, namespace);
        return persist_partition_hierarchy(&directory, system_path).await;
    }
    let directory = partition_initialization_path(system_path, namespace);
    create_dir_all(&directory)
        .await
        .map_err(|source| ServerError::PartitionRetirementFenceIo {
            dir: PathBuf::from(&directory),
            source,
        })?;
    persist_partition_hierarchy(&directory, system_path).await?;
    partitions::write_revision_record(&directory, RETIREMENT_FENCE_FILE, created_revision)
        .await
        .map_err(|source| ServerError::PartitionRetirementFenceIo {
            dir: PathBuf::from(directory),
            source,
        })
}

/// Publish the metadata op this disk proved, `STORAGE_REVISION_PENDING` while
/// a proof runs. The first proven op also dates the disk, before the revision
/// names it, so no crash between the two leaves a later birth.
///
/// # Errors
/// [`ServerError::PartitionStorageRevisionIo`] when a record cannot be read or written.
pub async fn record_storage_revision(system_path: &str, revision: u64) -> Result<(), ServerError> {
    if revision != STORAGE_REVISION_PENDING {
        date_storage(system_path, revision).await?;
    }
    write_storage_record(
        system_path,
        STORAGE_REVISION_FILE,
        STORAGE_REVISION_MAGIC,
        revision,
    )
    .await
}

/// Date a disk that held data before it kept storage records, so a copy of a
/// partition it never built reads as never built.
///
/// # Errors
/// [`ServerError::PartitionStorageRevisionIo`] when the birth cannot be read or written.
pub async fn date_storage_older_than_its_records(system_path: &str) -> Result<(), ServerError> {
    date_storage(system_path, STORAGE_BIRTH_BEFORE_EVERY_PARTITION).await
}

/// # Errors
/// [`ServerError::PartitionStorageRevisionIo`] when the record is unreadable or damaged.
pub async fn storage_revision(system_path: &str) -> Result<Option<u64>, ServerError> {
    read_storage_record(system_path, STORAGE_REVISION_FILE, STORAGE_REVISION_MAGIC).await
}

/// The birth never moves once written.
async fn date_storage(system_path: &str, birth: u64) -> Result<(), ServerError> {
    if read_storage_record(system_path, STORAGE_BIRTH_FILE, STORAGE_BIRTH_MAGIC)
        .await?
        .is_none()
    {
        write_storage_record(system_path, STORAGE_BIRTH_FILE, STORAGE_BIRTH_MAGIC, birth).await?;
    }
    Ok(())
}

async fn write_storage_record(
    system_path: &str,
    name: &str,
    magic: &[u8; 8],
    value: u64,
) -> Result<(), ServerError> {
    let directory = Path::new(system_path);
    let path = directory.join(name);
    let mut bytes = Vec::with_capacity(STORAGE_RECORD_LEN);
    bytes.extend_from_slice(magic);
    bytes.extend_from_slice(&value.to_le_bytes());
    bytes.extend_from_slice(&calculate_checksum(&bytes).to_le_bytes());
    crate::storage_identity::publish_file(directory, name, &format!("{name}.tmp"), bytes)
        .await
        .map_err(|source| ServerError::PartitionStorageRevisionIo { path, source })
}

async fn read_storage_record(
    system_path: &str,
    name: &str,
    magic: &[u8; 8],
) -> Result<Option<u64>, ServerError> {
    let path = Path::new(system_path).join(name);
    let io_error = |source| ServerError::PartitionStorageRevisionIo {
        path: path.clone(),
        source,
    };
    let file = match DiskStorage.open(&path, OpenMode::Read).await {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(io_error(error)),
    };
    let invalid = || {
        io_error(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            format!("invalid storage record {name}"),
        ))
    };
    if file.length().await.map_err(io_error)? != STORAGE_RECORD_LEN as u64 {
        return Err(invalid());
    }
    let bytes = file.read(0, STORAGE_RECORD_LEN).await.map_err(io_error)?;
    if &bytes[..8] != magic || bytes[16..] != calculate_checksum(&bytes[..16]).to_le_bytes() {
        return Err(invalid());
    }
    let value = bytes[8..16].try_into().map_err(|_| invalid())?;
    Ok(Some(u64::from_le_bytes(value)))
}

async fn partition_needs_initialization(
    config: &ServerConfig,
    namespace: IggyNamespace,
    created_revision: u64,
) -> Result<bool, ServerError> {
    let directory = partition_initialization_path(&config.get_system_path(), namespace);
    let recorded = partitions::read_created_revision(&directory)
        .await
        .map_err(|source| ServerError::PartitionCreatedRevisionIo {
            dir: PathBuf::from(&directory),
            source,
        })?;
    if recorded.is_some_and(|revision| revision > created_revision) {
        return Err(ServerError::PartitionCreatedRevisionIo {
            dir: PathBuf::from(directory),
            source: std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "partition initialization belongs to a newer metadata incarnation",
            ),
        });
    }
    Ok(recorded != Some(created_revision))
}

/// Publish outside the partition directory before this incarnation can serve.
/// An absent directory can then be distinguished from lost initialized history.
async fn record_partition_initialization(
    config: &ServerConfig,
    namespace: IggyNamespace,
    created_revision: u64,
) -> Result<(), ServerError> {
    if !partition_needs_initialization(config, namespace, created_revision).await? {
        let directory = partition_initialization_path(&config.get_system_path(), namespace);
        return persist_partition_hierarchy(&directory, &config.get_system_path()).await;
    }
    let directory = partition_initialization_path(&config.get_system_path(), namespace);
    create_dir_all(&directory)
        .await
        .map_err(|source| ServerError::PartitionCreatedRevisionIo {
            dir: PathBuf::from(&directory),
            source,
        })?;
    persist_partition_hierarchy(&directory, &config.get_system_path()).await?;
    record_created_revision(&directory, created_revision).await
}

/// Record which incarnation `partition_dir` belongs to; see
/// [`partitions::CREATED_REVISION_FILE`].
async fn record_created_revision(
    partition_dir: &str,
    created_revision: u64,
) -> Result<(), ServerError> {
    partitions::write_created_revision(partition_dir, created_revision)
        .await
        .map_err(|source| ServerError::PartitionCreatedRevisionIo {
            dir: PathBuf::from(partition_dir),
            source,
        })
}

/// Write the [`partitions::CREATED_REVISION_FILE`] in `directory` again, with
/// the checksum that a server before it left out. A failure changes nothing the
/// partition needs, and the next load tries again.
async fn add_revision_checksum(directory: &str, created_revision: u64) {
    if let Err(error) = record_created_revision(directory, created_revision).await {
        warn!(%error, "cannot add a checksum to created.revision; the next load tries again");
    }
}

/// Open a partition's prepare WAL with the budget and the group-commit delay
/// this server was configured with.
async fn open_partition_persistence(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    recovered: Option<(
        Rc<PartitionPersistence>,
        Vec<server_common::Message<iggy_binary_protocol::PrepareHeader>>,
    )>,
) -> Result<(), ServerError> {
    partition
        .open_persistence_with_recovered(
            config.partition.wal_bytes_max.as_bytes_u64(),
            std::time::Duration::from_micros(config.partition.wal_group_commit_delay_micros),
            recovered,
        )
        .await
        .map_err(|error| ServerError::Iggy(Box::new(error)))
}

async fn persist_partition_hierarchy(
    partition_path: &str,
    data_root: &str,
) -> Result<(), ServerError> {
    let root = Path::new(data_root);
    let mut current = Path::new(partition_path);
    loop {
        DiskStorage
            .sync_directory(current)
            .await
            .map_err(|_| ServerError::Iggy(Box::new(IggyError::CannotSyncFile)))?;
        if current == root {
            break;
        }
        let Some(parent) = current
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        else {
            break;
        };
        current = parent;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use configs::server::ServerConfig;
    use consensus::{ConfigurationEpoch, Sequencer};
    use iggy_binary_protocol::batch::BATCH_HEADER_SIZE;
    use iggy_binary_protocol::requests::system::SessionIdentity;
    use iggy_binary_protocol::{Command, Operation, PrepareHeader, WireEncode};
    use iggy_common::{ConsumerKind, StorageIncarnation};
    use journal::DurableAppend;
    use journal::superblock::SuperblockStore;
    use nix::errno::Errno;
    use nix::sys::resource::{Resource, getrlimit, setrlimit};
    use partitions::PartitionPathLayout;
    use server_common::Message;
    use server_common::send_messages::{
        IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
    };
    use server_common::sharding::ShardId;
    use std::fs::Permissions;
    use std::future::poll_fn;
    use std::os::unix::fs::PermissionsExt;
    use std::pin::pin;
    use std::process::Stdio;

    const CLUSTER: u128 = 7;
    const REPLICA: u8 = 1;
    const REPLICAS: u8 = 3;

    #[test]
    fn given_a_static_group_without_a_move_when_resolving_should_keep_the_derived_voters() {
        let placement = GroupPlacement::from(ReplicaSet::all(REPLICAS));

        assert_eq!(
            resolve(&placement, 1, StorageIncarnation::default()),
            Ok(ResolvedGroup::voter(&placement.committed, None))
        );
        assert_eq!(
            resolve(&placement, 3, StorageIncarnation::default()),
            Err(ConfigurationMismatch::LocalNodeMissing { node: 3 })
        );
    }

    #[test]
    fn given_a_staging_move_when_resolving_should_keep_sources_voting_and_stage_the_incoming_node()
    {
        let placement = moving(false, None);

        assert_eq!(
            resolve(&placement, 0, incarnation(0)),
            Ok(ResolvedGroup::voter(&placement.committed, None))
        );
        assert!(placement.stages(3));
        assert!(!placement.stages(0));
        let learner = resolve(&placement, 3, incarnation(3)).expect("learner");
        assert_eq!(learner.configuration, placement.committed);
        assert_eq!(learner.view_floor, None);
        assert_eq!(
            learner.learners.as_ref().map(LearnerSet::learners),
            Some(
                &[consensus::Learner {
                    node: 3,
                    incarnation: incarnation(3),
                }][..]
            )
        );
        assert!(
            resolve(&placement, 3, incarnation(9)).is_err(),
            "an incoming node on another disk is refused"
        );
    }

    #[test]
    fn given_a_committed_cut_when_resolving_should_start_target_members_at_the_target_view() {
        let placement = moving(true, Some(TARGET_VIEW));
        let target = placement.transition.expect("transition").0.target;

        for node in [0, 3] {
            assert_eq!(
                resolve(&placement, node, incarnation(node)),
                Ok(ResolvedGroup::voter(&target, Some(TARGET_VIEW)))
            );
        }
        assert_eq!(
            resolve(&placement, 2, incarnation(2)),
            Ok(ResolvedGroup::voter(&placement.committed, None)),
            "a source-only copy keeps the sealed source until its release"
        );
    }

    const TARGET_VIEW: u32 = 7;

    fn moving(cut_committed: bool, target_view: Option<u32>) -> GroupPlacement {
        let target = GroupConfiguration::new(
            ConfigurationEpoch::from(1),
            ReplicaSet::new(&[0, 1, 3]).expect("target"),
            &[incarnation(0), incarnation(1), incarnation(3)],
        )
        .expect("target configuration");
        GroupPlacement {
            committed: GroupConfiguration::derived(ReplicaSet::all(REPLICAS)),
            committed_view: None,
            transition: Some((
                AuthorizedTransition {
                    target,
                    cut_committed,
                },
                target_view,
            )),
        }
    }

    fn resolve(
        placement: &GroupPlacement,
        node: u8,
        storage: StorageIncarnation,
    ) -> Result<ResolvedGroup, ConfigurationMismatch> {
        placement.resolve(IggyNamespace::new(1, 1, 0), 5, node, storage, None)
    }

    fn incarnation(node: u8) -> StorageIncarnation {
        StorageIncarnation::from(u128::from(node) + 100)
    }
    const OFFSETS_MAGIC: &[u8; 4] = b"ICO1";
    const OFFSETS_VERSION: u8 = 9;
    const RETRY_CHECKPOINT_MAGIC: &[u8; 4] = b"IRP2";

    #[compio::test]
    async fn given_uninitialized_singleton_when_booting_should_finish_initialization() {
        Box::pin(assert_uninitialized_partition_recovers(1)).await;
    }

    #[compio::test]
    async fn given_a_partition_created_inside_clock_skew_when_recovering_the_disk_should_use_the_metadata_revision()
     {
        const REVISION: u64 = 7;
        let namespace = IggyNamespace::new(1, 1, 0);
        for (cutoff, loaded, requires_transfer) in [
            (STORAGE_REVISION_PENDING, false, false),
            (REVISION, true, true),
            (REVISION - 1, true, false),
        ] {
            let root = tempfile::tempdir().expect("data directory");
            let config = solo_config(&root);
            let partitions = solo_partitions(&config);
            std::fs::create_dir_all(config.get_system_path()).expect("system directory");
            record_storage_revision(&config.get_system_path(), cutoff)
                .await
                .expect("record recovery revision");
            let (partition, _) = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition {
                    created_op: REVISION,
                    ..Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0)
                },
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(REPLICAS),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .expect("check partition storage");
            assert_eq!(partition.is_some(), loaded);
            if let Some(partition) = partition {
                assert_eq!(partition.requires_state_transfer(), requires_transfer);
                assert_eq!(
                    partition.consensus().awaits_recovery_view(),
                    requires_transfer
                );
            }
        }
    }

    #[compio::test]
    async fn given_a_legacy_epoch_when_loading_a_missing_singleton_should_preserve_the_clock_skew_allowance()
     {
        const EPOCH: u64 = 20_000_000;
        for (created_at, served) in [(EPOCH - 10_000_001, false), (EPOCH - 10_000_000, true)] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let partitions = solo_partitions(&config);
            let system = config.get_system_path();
            std::fs::create_dir_all(&system).unwrap();
            partitions::write_revision_record(&system, LEGACY_STORAGE_EPOCH, EPOCH)
                .await
                .unwrap();
            date_storage_older_than_its_records(&system).await.unwrap();
            record_storage_revision(&system, 9).await.unwrap();
            let namespace = IggyNamespace::new(1, 1, 0);
            let (loaded, _) = load_partition_or_fence(
                &config,
                StorageDates::read(&system).await.unwrap(),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition {
                    created_op: 7,
                    ..Partition::new(0, namespace.inner(), IggyTimestamp::from(created_at), 7, 0)
                },
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(1),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .unwrap();
            assert_eq!(loaded.is_some(), served);
            assert_eq!(partitions.is_tombstoned(&namespace), !served);
        }
    }

    #[compio::test]
    async fn given_a_damaged_storage_revision_when_reading_should_refuse_the_record() {
        let root = tempfile::tempdir().expect("system directory");
        let directory = root.path().to_str().expect("directory path");
        record_storage_revision(directory, 23)
            .await
            .expect("publish revision");
        let path = root.path().join(STORAGE_REVISION_FILE);
        let mut bytes = std::fs::read(&path).expect("record");
        bytes[8] = 0;
        std::fs::write(path, bytes).expect("damage the cutoff");
        assert!(storage_revision(directory).await.is_err());
    }

    #[compio::test]
    async fn given_a_damaged_storage_birth_when_reading_should_refuse_the_record() {
        let root = tempfile::tempdir().expect("system directory");
        let directory = root.path().to_str().expect("directory path");
        record_storage_revision(directory, 23)
            .await
            .expect("publish revision");
        let path = root.path().join(STORAGE_BIRTH_FILE);
        let mut bytes = std::fs::read(&path).expect("record");
        bytes[0] ^= 1;
        std::fs::write(path, bytes).expect("damage the birth");
        assert!(StorageDates::read(directory).await.is_err());
    }

    #[compio::test]
    async fn given_a_first_proof_when_its_revision_cannot_be_published_should_have_dated_the_disk()
    {
        let root = tempfile::tempdir().expect("system directory");
        let directory = root.path().to_str().expect("directory path");
        std::fs::create_dir(root.path().join(format!("{STORAGE_REVISION_FILE}.tmp")))
            .expect("block the revision publish");

        assert!(record_storage_revision(directory, 23).await.is_err());

        let dates = StorageDates::read(directory).await.expect("storage dates");
        assert_eq!((dates.revision, dates.birth), (None, Some(23)));
    }

    #[compio::test]
    async fn given_a_disk_older_than_its_storage_records_when_building_a_copy_it_lacks_should_report_it_never_built()
     {
        const REVISION: u64 = 7;
        const CUTOFF: u64 = 9;
        let root = tempfile::tempdir().expect("data directory");
        let config = solo_config(&root);
        std::fs::create_dir_all(config.get_system_path()).expect("system directory");
        date_storage_older_than_its_records(&config.get_system_path())
            .await
            .expect("date the upgraded disk");
        record_storage_revision(&config.get_system_path(), CUTOFF)
            .await
            .expect("first proof after the upgrade");

        let partition = build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(&config),
            IggyNamespace::new(1, 1, 0),
            Arc::new(PartitionStats::default()),
            REVISION,
            CUTOFF,
            0,
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(REPLICAS),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .expect("build the copy");

        assert!(!partition.consensus().holds_history_record());
        assert!(
            !partition.consensus().history_gone(),
            "a copy this upgraded disk never built is not one a replaced disk held"
        );
    }

    #[compio::test]
    async fn given_a_foreign_legacy_partition_without_a_wal_when_recovering_should_withhold_its_vote()
     {
        let root = tempfile::tempdir().expect("data directory");
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        let revision = 17;
        let source = config.get_partition_path(2, 3, 0);
        let directory = config.get_partition_path(1, 1, 0);
        let (store, _) = open_partition_superblock(&source, test_identity(), 0)
            .await
            .expect("foreign superblock");
        let legacy = VsrState {
            commit_max: 0,
            ..recorded_state(1, 1)
        };
        store
            .write(&legacy.to_bytes())
            .await
            .expect("foreign durable view");
        drop(store);
        std::fs::create_dir_all(
            std::path::Path::new(&directory)
                .parent()
                .expect("topic directory"),
        )
        .expect("target directory");
        std::fs::rename(&source, &directory).expect("misplaced partition directory");
        std::fs::create_dir_all(config.get_system_path()).expect("system directory");
        record_storage_revision(&config.get_system_path(), revision)
            .await
            .expect("recovered metadata head");
        let partitions = solo_partitions(&config);
        let (partition, _) = load_partition_or_fence(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), revision, 0),
            TopicRuntimeOptions::default(),
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .expect("open for recovery");
        let partition = partition.expect("fenced recovery member");
        assert!(partition.requires_state_transfer());
        assert!(partition.consensus().awaits_recovery_view());
        assert!(!partition.consensus().recovery_election_allowed());
    }

    #[compio::test]
    async fn given_uninitialized_replica_when_booting_should_finish_initialization() {
        Box::pin(assert_uninitialized_partition_recovers(REPLICAS)).await;
    }

    async fn assert_uninitialized_partition_recovers(replica_count: u8) {
        const REVISION: u64 = 7;
        let namespace = IggyNamespace::new(1, 1, 0);
        for interrupted in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let partitions = solo_partitions(&config);
            let directory = config.get_partition_path(1, 1, 0);
            if interrupted {
                create_partition_file_hierarchy(1, 1, 0, partitions.config())
                    .await
                    .unwrap();
                record_created_revision(&directory, REVISION).await.unwrap();
                open_partition_superblock(
                    &directory,
                    ReplicaIdentity {
                        cluster: CLUSTER,
                        replica_id: 0,
                        replica_count,
                    },
                    0,
                )
                .await
                .unwrap();
            }
            let recovered = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0),
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(replica_count),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .map(|(partition, _)| partition)
            .unwrap()
            .expect("a partition that never initialized must finish its committed creation");
            assert!(
                !recovered.requires_state_transfer(),
                "first initialization has no missing history to transfer; interrupted={interrupted}"
            );
            assert!(
                journal::PartitionPrepareJournal::has_published_frontier(
                    &Path::new(&directory).join(format!("prepares-{REVISION}"))
                )
                .await
                .unwrap()
            );
        }
    }

    #[compio::test]
    async fn given_a_copy_restored_from_before_its_initialization_record_when_loading_should_recover_its_view()
     {
        const REVISION: u64 = 7;
        let namespace = IggyNamespace::new(1, 1, 0);
        let root = tempfile::tempdir().expect("data directory");
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        let built = build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            partitions.config(),
            namespace,
            Arc::new(PartitionStats::default()),
            REVISION,
            0,
            0,
            TopicRuntimeOptions::default(),
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .expect("first build");
        assert!(!built.consensus().awaits_recovery_view());
        drop(built);
        std::fs::remove_dir_all(partition_initialization_path(
            &config.get_system_path(),
            namespace,
        ))
        .expect("an image taken before the initialization record");

        let (loaded, _) = load_partition_or_fence(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0),
            TopicRuntimeOptions::default(),
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .expect("load the restored image");

        let loaded = loaded.expect("a copy with its prepare WAL loads");
        assert!(
            loaded.consensus().awaits_recovery_view(),
            "a published WAL frontier proves an earlier life that may have acknowledged"
        );
        assert!(
            loaded.consensus().is_storage_recovering(),
            "its votes stay untrusted until it holds a proven log"
        );
    }

    #[compio::test]
    async fn given_initialized_partition_when_directory_lost_should_preserve_recovery_fence() {
        const REVISION: u64 = 7;
        let namespace = IggyNamespace::new(1, 1, 0);
        for replica_count in [1, REPLICAS] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let partitions = solo_partitions(&config);
            let initialized = build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                partitions.config(),
                namespace,
                Arc::new(PartitionStats::default()),
                REVISION,
                0,
                0,
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(replica_count),
                0,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await
            .unwrap();
            drop(initialized);
            std::fs::remove_dir_all(config.get_partition_path(1, 1, 0)).unwrap();
            let recovered = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0),
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(replica_count),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .map(|(partition, _)| partition)
            .unwrap();
            if replica_count == 1 {
                assert!(
                    recovered.is_none(),
                    "a singleton must not hide lost history"
                );
            } else {
                assert!(recovered.unwrap().requires_state_transfer());
            }
        }
    }

    #[compio::test]
    async fn given_storage_younger_than_an_unrecorded_partition_when_loading_should_refuse_a_singleton_and_rebuild_a_wider_member_as_lost()
     {
        const REVISION: u64 = 7;
        const CUTOFF: u64 = 9;
        let namespace = IggyNamespace::new(1, 1, 0);
        for stale_record in [false, true] {
            for (replica_count, birth, created_op, served, lost) in [
                (1, CUTOFF, CUTOFF, false, true),
                (1, CUTOFF - 1, CUTOFF, true, false),
                (1, CUTOFF, CUTOFF + 1, true, false),
                (REPLICAS, CUTOFF, CUTOFF, true, true),
                (REPLICAS, CUTOFF, CUTOFF + 1, true, false),
            ] {
                let root = tempfile::tempdir().unwrap();
                let config = solo_config(&root);
                let partitions = solo_partitions(&config);
                std::fs::create_dir_all(config.get_system_path()).unwrap();
                for revision in [birth, STORAGE_REVISION_PENDING, CUTOFF] {
                    record_storage_revision(&config.get_system_path(), revision)
                        .await
                        .unwrap();
                }
                if stale_record {
                    let directory = config.get_partition_path(1, 1, 0);
                    std::fs::create_dir_all(&directory).unwrap();
                    record_created_revision(&directory, REVISION - 1)
                        .await
                        .unwrap();
                    record_partition_initialization(&config, namespace, REVISION - 1)
                        .await
                        .unwrap();
                }
                let loaded = load_partition_or_fence(
                    &config,
                    StorageDates::read(&config.get_system_path())
                        .await
                        .expect("storage dates"),
                    namespace,
                    Arc::new(PartitionStats::default()),
                    &Partition {
                        created_op,
                        ..Partition::new(0, namespace.inner(), IggyTimestamp::now(), REVISION, 0)
                    },
                    TopicRuntimeOptions::default(),
                    CLUSTER,
                    0,
                    ReplicaSet::all(replica_count),
                    Rc::new(IggyMessageBus::new(0)),
                    &partitions,
                    None,
                )
                .await
                .map(|(partition, _)| partition)
                .unwrap();
                let context = format!(
                    "replicas={replica_count} birth={birth} created_op={created_op} stale={stale_record}"
                );
                assert_eq!(loaded.is_some(), served, "{context}");
                if served && replica_count == 1 {
                    assert!(
                        !partition_needs_initialization(&config, namespace, REVISION)
                            .await
                            .unwrap(),
                        "{context}"
                    );
                }
                assert_eq!(partitions.is_tombstoned(&namespace), !served, "{context}");
                if let Some(partition) = loaded
                    && replica_count > 1
                {
                    assert_eq!(partition.requires_state_transfer(), lost, "{context}");
                    assert_eq!(
                        partition.consensus().recovery_election_allowed(),
                        !lost,
                        "{context}: a lost copy elects nothing on its empty log"
                    );
                }
            }
        }
    }

    /// The reconciler's path: a partition whose directory went with the
    /// storage reaches the fresh build. Boot's loader sends it there too.
    #[compio::test]
    async fn given_storage_younger_than_an_unrecorded_partition_when_building_fresh_should_refuse_a_singleton_and_keep_a_wider_member_out_of_elections()
     {
        const REVISION: u64 = 7;
        const CUTOFF: u64 = 9;
        let namespace = IggyNamespace::new(1, 1, 0);
        for (replica_count, birth, created_op, built, lost) in [
            (1, CUTOFF, CUTOFF, false, true),
            (1, CUTOFF - 1, CUTOFF, true, false),
            (1, CUTOFF, CUTOFF + 1, true, false),
            (REPLICAS, CUTOFF, CUTOFF, true, true),
            (REPLICAS, CUTOFF, CUTOFF + 1, true, false),
        ] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            std::fs::create_dir_all(config.get_system_path()).unwrap();
            for revision in [birth, STORAGE_REVISION_PENDING, CUTOFF] {
                record_storage_revision(&config.get_system_path(), revision)
                    .await
                    .unwrap();
            }
            let result = build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &solo_partitions_config(&config),
                namespace,
                Arc::new(PartitionStats::default()),
                REVISION,
                created_op,
                0,
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(replica_count),
                0,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await;
            let context = format!("replicas={replica_count} birth={birth} created_op={created_op}");
            match result {
                Ok(partition) => {
                    assert!(built, "{context}");
                    if replica_count == 1 {
                        assert!(
                            !partition_needs_initialization(&config, namespace, REVISION)
                                .await
                                .unwrap(),
                            "{context}"
                        );
                    }
                    assert_eq!(partition.requires_state_transfer(), lost, "{context}");
                    assert_eq!(
                        partition.consensus().recovery_election_allowed(),
                        !lost,
                        "{context}"
                    );
                }
                Err(error) => {
                    assert!(!built, "{context}");
                    assert!(
                        matches!(error, ServerError::PartitionLostWithStorage { .. }),
                        "{context}"
                    );
                }
            }
        }
    }

    /// A lost wider member's copy of a partition its disk saw created reports
    /// no history record, so a roster that never initialized the partition can
    /// elect it fresh, until the mark is cleared before its first
    /// acknowledgement. A copy possibly lost with an earlier disk reports that separately.
    #[compio::test]
    async fn given_a_lost_wider_member_when_built_should_hold_no_history_record_until_its_mark_is_cleared()
     {
        const REVISION: u64 = 7;
        const CUTOFF: u64 = 9;
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut lost_config = None;
        for (created_op, birth, lost, gone) in [
            (CUTOFF + 1, CUTOFF, false, false),
            (CUTOFF, CUTOFF - 1, true, false),
            (CUTOFF, CUTOFF, true, true),
        ] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            std::fs::create_dir_all(config.get_system_path()).unwrap();
            for revision in [birth, CUTOFF] {
                record_storage_revision(&config.get_system_path(), revision)
                    .await
                    .unwrap();
            }
            let partition = build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &solo_partitions_config(&config),
                namespace,
                Arc::new(PartitionStats::default()),
                REVISION,
                created_op,
                0,
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(REPLICAS),
                0,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await
            .unwrap();
            assert_eq!(
                partition.consensus().holds_history_record(),
                !lost,
                "created at {created_op}, disk born at {birth}"
            );
            assert_eq!(partition.consensus().history_gone(), gone);
            assert_ne!(partition.consensus().incarnation(), 0);
            assert_eq!(
                history_record_pending(&config, namespace, REVISION)
                    .await
                    .unwrap(),
                lost
            );
            if lost {
                lost_config = Some((root, config));
            }
        }
        let (_root, config) = lost_config.expect("the lost case ran");

        assert!(
            mark_history_pending(&config, namespace, REVISION, false)
                .await
                .unwrap(),
            "the next boot reads the mark the lost build left next to its record"
        );
        assert!(
            !history_record_pending(&config, namespace, REVISION + 1)
                .await
                .unwrap(),
            "a mark names one incarnation"
        );
        clear_history_pending(&config.get_system_path(), namespace)
            .await
            .unwrap();
        assert!(
            !mark_history_pending(&config, namespace, REVISION, false)
                .await
                .unwrap()
        );
    }

    #[compio::test]
    async fn given_an_absent_history_mark_when_retrying_clear_should_require_its_directory_to_sync()
    {
        let root = tempfile::tempdir().unwrap();
        let system_path = root.path().to_str().unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let directory = partition_initialization_path(system_path, namespace);
        assert!(clear_history_pending(system_path, namespace).await.is_err());
        std::fs::create_dir_all(directory).unwrap();
        clear_history_pending(system_path, namespace).await.unwrap();
    }

    /// The prepare WAL publishes its frontier as it opens, and a copy with a
    /// frontier and no record boots as a first initialization. A lost build
    /// that stops there must already have marked that it holds no history.
    #[compio::test]
    async fn given_a_lost_wider_member_when_its_build_stops_at_the_prepare_wal_should_have_marked_it()
     {
        const REVISION: u64 = 7;
        const CUTOFF: u64 = 9;
        let namespace = IggyNamespace::new(1, 1, 0);
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        std::fs::create_dir_all(config.get_system_path()).unwrap();
        for revision in [CUTOFF - 1, CUTOFF] {
            record_storage_revision(&config.get_system_path(), revision)
                .await
                .unwrap();
        }
        let partition_dir = config.get_partition_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
        );
        std::fs::create_dir_all(&partition_dir).unwrap();
        std::fs::write(
            Path::new(&partition_dir).join(format!("prepares-{REVISION}")),
            b"not a directory",
        )
        .unwrap();

        let result = build_partition_fresh(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(&config),
            namespace,
            Arc::new(PartitionStats::default()),
            REVISION,
            CUTOFF,
            0,
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(REPLICAS),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await;
        assert!(result.is_err(), "the prepare WAL cannot open over a file");
        assert!(
            history_record_pending(&config, namespace, REVISION)
                .await
                .unwrap()
        );
    }

    #[compio::test]
    async fn given_initialized_singleton_when_rebuilding_lost_directory_should_refuse() {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        drop(build_solo_partition(&config).await.unwrap());
        std::fs::remove_dir_all(config.get_partition_path(1, 1, 0)).unwrap();
        assert!(
            build_solo_partition(&config).await.is_err(),
            "reconciliation must not bypass the initialized partition's missing-history fence"
        );
    }

    #[compio::test]
    async fn given_uncertified_view_when_loading_or_rebuilding_should_persist_creation_floor() {
        const CREATED_VIEW: u32 = 2;
        let namespace = IggyNamespace::new(1, 1, 0);
        for (use_loader, old_view) in [
            (true, None),
            (false, None),
            (true, Some(CREATED_VIEW - 1)),
            (false, Some(CREATED_VIEW - 1)),
        ] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let directory = config.get_partition_path(1, 1, 0);
            let partitions_config = solo_partitions_config(&config);
            let fresh = build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &partitions_config,
                namespace,
                Arc::new(PartitionStats::default()),
                0,
                0,
                0,
                TopicRuntimeOptions::default(),
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                CREATED_VIEW,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await
            .unwrap();
            assert_eq!(fresh.consensus().view(), CREATED_VIEW);
            assert!(fresh.consensus().needs_superblock_persist());
            drop(fresh);

            std::fs::remove_dir_all(Path::new(&directory).join("prepares-0")).unwrap();

            if let Some(view) = old_view {
                let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
                    .await
                    .unwrap();
                let state = VsrState {
                    commit_max: 0,
                    ..recorded_state(view, 0)
                };
                store.write(&state.to_bytes()).await.unwrap();
            }

            let recovered = if use_loader {
                Box::pin(load_partition(
                    &config,
                    StorageDates::read(&config.get_system_path())
                        .await
                        .expect("storage dates"),
                    &partitions_config,
                    namespace,
                    Arc::new(PartitionStats::default()),
                    &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, CREATED_VIEW),
                    TopicRuntimeOptions::default(),
                    CLUSTER,
                    REPLICA,
                    ReplicaSet::all(REPLICAS),
                    Rc::new(IggyMessageBus::new(0)),
                    None,
                ))
                .await
            } else {
                build_partition_fresh(
                    &config,
                    StorageDates::read(&config.get_system_path())
                        .await
                        .expect("storage dates"),
                    &partitions_config,
                    namespace,
                    Arc::new(PartitionStats::default()),
                    0,
                    0,
                    0,
                    TopicRuntimeOptions::default(),
                    CLUSTER,
                    REPLICA,
                    ReplicaSet::all(REPLICAS),
                    CREATED_VIEW,
                    Rc::new(IggyMessageBus::new(0)),
                )
                .await
            }
            .unwrap();
            assert_eq!(
                recovered.consensus().status(),
                consensus::Status::Recovering
            );
            assert_eq!(
                recovered.consensus().log_view(),
                0,
                "creation metadata must not certify the recovered log"
            );
            assert!(recovered.consensus().needs_superblock_persist());
            assert_eq!(recovered.consensus().view(), CREATED_VIEW);
            assert!(recovered.persist_superblock_if_needed().await);
            assert!(!recovered.consensus().needs_superblock_persist());
            drop(recovered);
            let (_, recorded) =
                open_partition_superblock(&directory, test_identity(), CREATED_VIEW)
                    .await
                    .unwrap();
            let recorded = recorded.unwrap();
            assert_eq!(recorded.view, CREATED_VIEW);
            assert_eq!(recorded.log_view, 0);
        }
    }

    #[compio::test]
    async fn given_durable_state_below_creation_view_when_loading_should_refuse_unchanged() {
        const CREATED_VIEW: u32 = 2;
        let namespace = IggyNamespace::new(1, 1, 0);
        for state in [recorded_state(1, 1), recorded_state(3, 1)] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let directory = config.get_partition_path(1, 1, 0);
            let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
                .await
                .unwrap();
            store.write(&state.to_bytes()).await.unwrap();
            drop(store);
            let partitions = solo_partitions(&config);
            let loaded = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, CREATED_VIEW),
                TopicRuntimeOptions::default(),
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .map(|(partition, _)| partition)
            .unwrap();
            assert!(loaded.is_none());
            assert!(partitions.is_tombstoned(&namespace));
            let (_, recovered) = open_partition_superblock(&directory, test_identity(), 0)
                .await
                .unwrap();
            assert_eq!(
                recovered,
                Some(state),
                "refusal must preserve contradictory durable state"
            );
            assert!(!Path::new(&format!("{directory}.fenced.0")).exists());
            assert!(matches!(
                build_partition_fresh(
                    &config,
                    StorageDates::read(&config.get_system_path())
                        .await
                        .expect("storage dates"),
                    partitions.config(),
                    namespace,
                    Arc::new(PartitionStats::default()),
                    0,
                    0,
                    0,
                    TopicRuntimeOptions::default(),
                    CLUSTER,
                    REPLICA,
                    ReplicaSet::all(REPLICAS),
                    CREATED_VIEW,
                    Rc::new(IggyMessageBus::new(0)),
                )
                .await,
                Err(ServerError::PartitionViewBelowCreation { .. }),
            ));
        }
    }

    #[compio::test]
    async fn given_certified_wal_below_creation_view_when_loading_should_refuse_unchanged() {
        const CREATED_VIEW: u32 = 2;
        const LOG_VIEW: u32 = 1;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        let directory = config.get_partition_path(1, 1, 0);
        let wal = Path::new(&directory).join("prepares-0");
        create_dir_all(&directory).await.unwrap();
        let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap();
        journal.certify_log_view(LOG_VIEW, 0, 0).await.unwrap();
        drop(journal);
        let partitions = solo_partitions(&config);
        let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, CREATED_VIEW);
        let runtime = TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            preallocate_segments: Some(false),
            ..Default::default()
        };
        let result = Box::pin(load_partition(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            partitions.config(),
            namespace,
            Arc::new(PartitionStats::default()),
            &metadata,
            runtime,
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            None,
        ))
        .await;
        assert!(matches!(
            result,
            Err(ServerError::PartitionWalViewBelowCreation {
                dir,
                log_view: LOG_VIEW,
                created_view: CREATED_VIEW,
            }) if dir == wal
        ));
        let loaded = load_partition_or_fence(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            Arc::new(PartitionStats::default()),
            &metadata,
            runtime,
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
        .unwrap();
        assert!(loaded.is_none());
        assert!(partitions.is_tombstoned(&namespace));
        assert!(!Path::new(&format!("{directory}.fenced.0")).exists());
        let journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap();
        assert_eq!(journal.certified_log_view(), Some(LOG_VIEW));
    }

    #[compio::test]
    async fn given_a_record_under_another_configuration_when_loading_should_tombstone_before_consensus()
     {
        let namespace = IggyNamespace::new(1, 1, 0);
        let configured = |group: u64, writer: u8, nodes: &[u8]| {
            let incarnations: Vec<_> = nodes
                .iter()
                .map(|node| StorageIncarnation::from(u128::from(*node) + 100))
                .collect();
            VsrState {
                replica_id: writer,
                configuration: Some(Box::new(RecordedConfiguration {
                    group,
                    partition_incarnation: 0,
                    configuration: GroupConfiguration::new(
                        ConfigurationEpoch::from(1),
                        ReplicaSet::new(nodes).expect("members"),
                        &incarnations,
                    )
                    .expect("configuration"),
                })),
                ..recorded_state(1, 1)
            }
        };
        let static_record = |writer: u8| VsrState {
            replica_id: writer,
            ..recorded_state(1, 1)
        };
        let cases = [
            // Identical members reordered: member indices move, the count stays.
            (static_record(1), 1, vec![2, 0, 1], true),
            (
                configured(namespace.inner(), 1, &[0, 1, 2]),
                1,
                vec![2, 0, 1],
                true,
            ),
            // The middle member removed and a new one added: node 2 moves from
            // member 2 to member 1 in a group of the same size.
            (
                configured(namespace.inner(), 2, &[0, 1, 2]),
                2,
                vec![0, 2, 3],
                true,
            ),
            // A record copied from another group of the same size.
            (
                configured(IggyNamespace::new(1, 1, 1).inner(), 1, &[0, 1, 2]),
                1,
                vec![0, 1, 2],
                true,
            ),
            (static_record(1), 1, vec![0, 1, 2], false),
        ];
        for (case, (record, self_node, members, refused)) in cases.into_iter().enumerate() {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let directory = config.get_partition_path(1, 1, 0);
            let identity = ReplicaIdentity {
                replica_id: self_node,
                ..test_identity()
            };
            let (store, _) = open_partition_superblock(&directory, identity, 0)
                .await
                .unwrap();
            store.write(&record.to_bytes()).await.unwrap();
            drop(store);
            open_partition_superblock(&directory, identity, 0)
                .await
                .expect("cluster, node id and group size alone accept the record");
            let partitions = solo_partitions(&config);

            let loaded = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
                TopicRuntimeOptions::default(),
                CLUSTER,
                self_node,
                ReplicaSet::new(&members).unwrap(),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .map(|(partition, _)| partition)
            .unwrap();

            assert_eq!(loaded.is_none(), refused, "case {case}");
            assert_eq!(partitions.is_tombstoned(&namespace), refused, "case {case}");
            if let Some(loaded) = loaded {
                assert!(loaded.requires_state_transfer());
                assert!(!loaded.consensus().recovery_election_allowed());
            }
        }
    }

    #[compio::test]
    async fn given_directory_of_an_older_incarnation_when_loading_should_delete_it_and_probe() {
        const LEFTOVER_REVISION: u64 = 1;
        const CREATED_REVISION: u64 = 2;
        const CREATED_VIEW: u32 = 2;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        drop(build_incarnation(&config, LEFTOVER_REVISION, CREATED_VIEW).await);
        // The deleted incarnation had moved past its creation view, so its
        // superblock passes the creation floor and only the marker tells.
        let leftover_view = CREATED_VIEW + 3;
        let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
            .await
            .unwrap();
        store
            .write(&recorded_state(leftover_view, leftover_view).to_bytes())
            .await
            .unwrap();
        drop(store);
        let partitions = solo_partitions(&config);

        let partition = load_incarnation(&config, &partitions, CREATED_REVISION, CREATED_VIEW)
            .await
            .expect("a dead incarnation's directory must not fence the new one");
        assert_eq!(
            partition.consensus().view(),
            CREATED_VIEW,
            "the dead incarnation's view must not be adopted"
        );
        assert_eq!(
            partition.consensus().status(),
            consensus::Status::Recovering,
            "a replica that found a leftover must not count toward quorums before a peer answers"
        );
        assert_eq!(partition.consensus().log_view(), 0);
        drop(partition);
        assert!(!partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)));
        assert_eq!(
            partitions::read_created_revision(&directory).await.unwrap(),
            Some(CREATED_REVISION)
        );
        let (_, recorded) = open_partition_superblock(&directory, test_identity(), 0)
            .await
            .unwrap();
        assert!(recorded.is_none_or(|state| state.view == CREATED_VIEW));
    }

    #[compio::test]
    async fn given_directory_of_a_newer_incarnation_when_loading_should_defer_until_metadata_catches_up()
     {
        const COMMITTED_REVISION: u64 = 2;
        const DIRECTORY_REVISION: u64 = 3;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        drop(build_incarnation(&config, DIRECTORY_REVISION, 0).await);
        let segment = solo_partitions_config(&config).get_messages_path(1, 1, 0, 0);
        let partitions = solo_partitions(&config);

        assert!(
            load_incarnation(&config, &partitions, COMMITTED_REVISION, 0)
                .await
                .is_none()
        );
        assert!(
            !partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)),
            "a deferral must leave the namespace for a later pass"
        );
        assert_eq!(
            partitions::read_created_revision(&directory).await.unwrap(),
            Some(DIRECTORY_REVISION)
        );
        assert!(Path::new(&segment).exists());

        assert!(
            load_incarnation(&config, &partitions, DIRECTORY_REVISION, 0)
                .await
                .is_some(),
            "once metadata names the directory's incarnation, it loads"
        );
    }

    #[compio::test]
    async fn given_retirement_fence_when_restarting_should_require_a_new_incarnation() {
        const REVISION: u64 = 7;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        drop(build_incarnation(&config, REVISION, 0).await);
        record_partition_retirement_fence(&config.get_system_path(), namespace, REVISION)
            .await
            .unwrap();
        for directory_lost in [false, true] {
            if directory_lost {
                std::fs::remove_dir_all(config.get_partition_path(1, 1, 0)).unwrap();
            }
            let partitions = solo_partitions(&config);
            assert!(
                load_incarnation(&config, &partitions, REVISION, 0)
                    .await
                    .is_none()
            );
            assert_eq!(partitions.failed_revision(&namespace), Some(REVISION));
            assert!(matches!(
                build_partition_fresh(
                    &config,
                    StorageDates::read(&config.get_system_path())
                        .await
                        .expect("storage dates"),
                    &solo_partitions_config(&config),
                    namespace,
                    Arc::new(PartitionStats::default()),
                    REVISION,
                    0,
                    0,
                    TopicRuntimeOptions::default(),
                    CLUSTER,
                    REPLICA,
                    ReplicaSet::all(REPLICAS),
                    0,
                    Rc::new(IggyMessageBus::new(0)),
                )
                .await,
                Err(ServerError::PartitionRetirementFenced { .. })
            ));
        }
        drop(build_incarnation(&config, REVISION + 1, 0).await);
        assert!(
            load_incarnation(&config, &solo_partitions(&config), REVISION + 1, 0)
                .await
                .is_some()
        );
    }

    #[compio::test]
    async fn given_corrupt_retirement_fence_when_restarting_should_refuse_partition() {
        const REVISION: u64 = 7;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        drop(build_incarnation(&config, REVISION, 0).await);
        let directory = partition_initialization_path(&config.get_system_path(), namespace);
        let (superblock, _) =
            open_partition_superblock(&config.get_partition_path(1, 1, 0), test_identity(), 0)
                .await
                .unwrap();
        superblock
            .write(&recorded_state(13, 13).to_bytes())
            .await
            .unwrap();
        drop(superblock);
        std::fs::write(Path::new(&directory).join(RETIREMENT_FENCE_FILE), b"torn").unwrap();
        let partitions = solo_partitions(&config);
        assert!(
            load_incarnation(&config, &partitions, REVISION, 0)
                .await
                .is_none()
        );
        assert_eq!(partitions.refused_view(&namespace, REVISION), Some(13));
        assert!(
            record_partition_retirement_fence(&config.get_system_path(), namespace, REVISION)
                .await
                .is_err()
        );
    }

    #[compio::test]
    async fn given_an_unreadable_superblock_when_loading_should_tombstone_only_a_singleton() {
        let namespace = IggyNamespace::new(1, 1, 0);
        for count in [1, REPLICAS] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let partitions = solo_partitions(&config);
            let directory = config.get_partition_path(1, 1, 0);
            std::fs::create_dir_all(Path::new(&directory).join("superblock.a")).unwrap();
            record_created_revision(&directory, 7).await.unwrap();
            let loaded = load_partition_or_fence(
                &config,
                StorageDates::default(),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, 0),
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(count),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await;
            if count == 1 {
                assert!(matches!(loaded, Ok((None, _))));
            } else {
                assert!(matches!(
                    loaded,
                    Err(ServerError::PartitionSuperblockIo { .. })
                ));
            }
            assert_eq!(partitions.is_tombstoned(&namespace), count == 1);
        }
    }

    #[compio::test]
    async fn given_no_free_descriptor_when_loading_a_singleton_should_return_the_error_without_tombstoning()
     {
        const OUTCOME_ENV: &str = "IGGY_TEST_SUPERBLOCK_DESCRIPTOR_OUTCOME";
        // Only stdin, stdout and stderr sit below this limit, so every open fails.
        const STANDARD_STREAMS: u64 = 3;
        let namespace = IggyNamespace::new(1, 1, 0);
        let Some(outcome) = std::env::var_os(OUTCOME_ENV) else {
            // The descriptor limit binds the whole process, so the load runs in a child.
            let directory = tempfile::tempdir().expect("tempdir");
            let outcome = directory.path().join("outcome");
            let probe = std::process::Command::new(std::env::current_exe().expect("test binary"))
                .args([
                    "--exact",
                    "partition_helpers::tests::given_no_free_descriptor_when_loading_a_singleton_should_return_the_error_without_tombstoning",
                ])
                .env(OUTCOME_ENV, &outcome)
                .stdin(Stdio::null())
                .output()
                .expect("run the descriptor probe");
            assert!(
                probe.status.success(),
                "descriptor probe failed: {}",
                String::from_utf8_lossy(&probe.stderr)
            );
            assert_eq!(
                std::fs::read_to_string(outcome).expect("read the probe outcome"),
                format!("{:?}", (Some(Errno::EMFILE as i32), false))
            );
            return;
        };
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let partitions = solo_partitions(&config);
        let directory = config.get_partition_path(1, 1, 0);
        std::fs::create_dir_all(&directory).expect("partition directory");
        record_created_revision(&directory, 7)
            .await
            .expect("record the created revision");
        // Opening the superblock sweeps this file right before it reads the first slot.
        let leftover = Path::new(&directory).join("superblock.a.tmp");
        std::fs::write(&leftover, b"").expect("leave a temporary slot");
        let (soft_limit, hard_limit) =
            getrlimit(Resource::RLIMIT_NOFILE).expect("descriptor limit");
        let mut exhausted = false;
        let partition = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, 0);
        let mut load = pin!(load_partition_or_fence(
            &config,
            StorageDates::default(),
            namespace,
            Arc::new(PartitionStats::default()),
            &partition,
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        ));
        let loaded = poll_fn(|context| {
            if !exhausted && !leftover.exists() {
                setrlimit(Resource::RLIMIT_NOFILE, STANDARD_STREAMS, hard_limit)
                    .expect("lower the descriptor limit");
                exhausted = true;
            }
            load.as_mut().poll(context)
        })
        .await;
        setrlimit(Resource::RLIMIT_NOFILE, soft_limit, hard_limit)
            .expect("restore the descriptor limit");
        let superblock_error = match loaded {
            Err(ServerError::PartitionSuperblockIo { source, .. }) => source.raw_os_error(),
            _ => None,
        };
        std::fs::write(
            outcome,
            format!(
                "{:?}",
                (superblock_error, partitions.is_tombstoned(&namespace))
            ),
        )
        .expect("write the probe outcome");
    }

    #[compio::test]
    async fn given_a_refused_copy_when_reading_its_superblock_should_report_its_own_view_or_the_creation_view()
     {
        const CREATED_VIEW: u32 = 5;
        let namespace = IggyNamespace::new(1, 1, 0);
        let partition = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 7, CREATED_VIEW);
        let own_record = recorded_state(13, 13).to_bytes();
        let foreign_identity = VsrState {
            cluster: CLUSTER + 1,
            ..recorded_state(13, 13)
        };
        let foreign_group = VsrState {
            configuration: Some(Box::new(RecordedConfiguration {
                group: IggyNamespace::new(1, 2, 0).inner(),
                partition_incarnation: partition.created_revision,
                configuration: GroupConfiguration::derived(ReplicaSet::all(REPLICAS)),
            })),
            ..recorded_state(13, 13)
        };
        let flip_checksum: fn(&mut [u8]) = |bytes| {
            let last = bytes.len() - 1;
            bytes[last] ^= 1;
        };
        let unknown_version: fn(&mut [u8]) = |bytes| bytes[5] ^= 1;
        for (case, record, damage, expected_view) in [
            ("absent", None, None, CREATED_VIEW),
            ("own record", Some(own_record.clone()), None, 13),
            (
                "checksum damage",
                Some(own_record.clone()),
                Some(flip_checksum),
                CREATED_VIEW,
            ),
            (
                "unknown format",
                Some(own_record),
                Some(unknown_version),
                CREATED_VIEW,
            ),
            (
                "foreign identity",
                Some(foreign_identity.to_bytes()),
                None,
                CREATED_VIEW,
            ),
            (
                "foreign group",
                Some(foreign_group.to_bytes()),
                None,
                CREATED_VIEW,
            ),
            ("undecodable", Some(vec![0]), None, CREATED_VIEW),
            (
                "below creation",
                Some(recorded_state(13, 1).to_bytes()),
                None,
                CREATED_VIEW,
            ),
        ] {
            let root = tempfile::tempdir().expect("tempdir");
            let config = solo_config(&root);
            let directory = config.get_partition_path(1, 1, 0);
            if let Some(record) = record {
                let (superblock, _) = open_partition_superblock(&directory, test_identity(), 0)
                    .await
                    .expect("open the superblock");
                superblock
                    .write(&record)
                    .await
                    .expect("write the first slot");
                superblock.write(&record).await.expect("write the record");
            }
            if let Some(damage) = damage {
                let path = Path::new(&directory).join("superblock.a");
                let mut bytes = std::fs::read(&path).expect("read the slot");
                damage(&mut bytes);
                std::fs::write(path, bytes).expect("damage one slot");
            }
            let view = refused_partition_view(
                &config,
                namespace,
                &partition,
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
            )
            .await
            .expect("read the refused superblock");
            assert_eq!(view, Some(expected_view), "{case}");
        }
    }

    #[compio::test]
    async fn given_no_recorded_revision_when_loading_should_record_the_committed_one() {
        const CREATED_REVISION: u64 = 4;
        for directory_exists in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let directory = config.get_partition_path(1, 1, 0);
            if directory_exists {
                // What an older server leaves: the same files, no marker.
                drop(build_incarnation(&config, CREATED_REVISION, 0).await);
                std::fs::remove_file(Path::new(&directory).join(partitions::CREATED_REVISION_FILE))
                    .unwrap();
            }
            let partitions = solo_partitions(&config);

            assert!(
                load_incarnation(&config, &partitions, CREATED_REVISION, 0)
                    .await
                    .is_some()
            );
            assert_eq!(
                partitions::read_created_revision(&directory).await.unwrap(),
                Some(CREATED_REVISION)
            );
        }
    }

    #[compio::test]
    async fn given_unreadable_recorded_revision_when_loading_should_tombstone_in_place() {
        const CREATED_REVISION: u64 = 1;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        drop(build_incarnation(&config, CREATED_REVISION, 0).await);
        let marker = Path::new(&directory).join(partitions::CREATED_REVISION_FILE);
        std::fs::write(&marker, [0u8; 3]).unwrap();
        let partitions = solo_partitions(&config);

        assert!(
            load_incarnation(&config, &partitions, CREATED_REVISION, 0)
                .await
                .is_none()
        );
        assert!(partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)));
        assert_eq!(std::fs::read(&marker).unwrap(), [0u8; 3]);
        assert!(Path::new(&solo_partitions_config(&config).get_messages_path(1, 1, 0, 0)).exists());
    }

    #[compio::test]
    async fn given_a_flipped_bit_in_the_recorded_revision_when_loading_should_tombstone_in_place() {
        const CREATED_REVISION: u64 = 3;
        for checked in [true, false] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let directory = config.get_partition_path(1, 1, 0);
            drop(build_incarnation(&config, CREATED_REVISION, 0).await);
            let marker = Path::new(&directory).join(partitions::CREATED_REVISION_FILE);
            let mut damaged = std::fs::read(&marker).unwrap();
            if !checked {
                damaged.truncate(size_of::<u64>());
            }
            // 3 now reads as 1, an incarnation older than the committed one.
            damaged[0] ^= 0b10;
            std::fs::write(&marker, &damaged).unwrap();
            let partitions = solo_partitions(&config);

            assert!(
                load_incarnation(&config, &partitions, CREATED_REVISION, 0)
                    .await
                    .is_none(),
                "checked={checked}"
            );
            assert!(partitions.is_tombstoned(&IggyNamespace::new(1, 1, 0)));
            assert_eq!(std::fs::read(&marker).unwrap(), damaged);
            assert!(
                Path::new(&solo_partitions_config(&config).get_messages_path(1, 1, 0, 0)).exists()
            );
        }
    }

    #[compio::test]
    async fn given_revision_records_without_a_checksum_when_the_partition_loads_should_add_it() {
        const CREATED_REVISION: u64 = 3;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        drop(build_incarnation(&config, CREATED_REVISION, 0).await);
        let records = [
            config.get_partition_path(1, 1, 0),
            partition_initialization_path(&config.get_system_path(), IggyNamespace::new(1, 1, 0)),
        ]
        .map(|directory| Path::new(&directory).join(partitions::CREATED_REVISION_FILE));
        let read = || {
            records
                .each_ref()
                .map(|record| std::fs::read(record).unwrap())
        };
        let written_by_this_build = read();
        for record in &records {
            std::fs::write(record, CREATED_REVISION.to_le_bytes()).unwrap();
        }

        assert!(
            load_incarnation(&config, &solo_partitions(&config), CREATED_REVISION, 0)
                .await
                .is_some()
        );

        assert_eq!(read(), written_by_this_build);
    }

    #[compio::test]
    async fn given_a_damaged_recovery_fence_when_loading_should_keep_the_partition_behind_it() {
        const CREATED_REVISION: u64 = 3;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        drop(build_incarnation(&config, CREATED_REVISION, 0).await);
        partitions::state_transfer::mark_materialization_missing(&directory, CREATED_REVISION)
            .await
            .unwrap();
        let fence = Path::new(&directory).join("materialization.missing");
        let mut damaged = std::fs::read(&fence).unwrap();
        damaged[0] ^= 0b10;
        std::fs::write(&fence, damaged).unwrap();
        let partitions = solo_partitions(&config);

        let partition = load_incarnation(&config, &partitions, CREATED_REVISION, 0)
            .await
            .expect("the partition recovers from its peers");

        assert!(partition.requires_state_transfer());
    }

    #[compio::test]
    async fn given_a_damaged_history_mark_when_loading_should_tombstone_in_place() {
        const CREATED_REVISION: u64 = 3;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        drop(build_incarnation(&config, CREATED_REVISION, 0).await);
        let directory = partition_initialization_path(&config.get_system_path(), namespace);
        partitions::write_revision_record(&directory, HISTORY_PENDING_FILE, CREATED_REVISION)
            .await
            .unwrap();
        let mark = Path::new(&directory).join(HISTORY_PENDING_FILE);
        let mut damaged = std::fs::read(&mark).unwrap();
        // 3 now reads as 1, the mark of an older incarnation, which says nothing
        // about this copy.
        damaged[0] ^= 0b10;
        std::fs::write(&mark, &damaged).unwrap();
        let partitions = solo_partitions(&config);

        assert!(
            load_incarnation(&config, &partitions, CREATED_REVISION, 0)
                .await
                .is_none()
        );
        assert!(partitions.is_tombstoned(&namespace));
        assert_eq!(std::fs::read(&mark).unwrap(), damaged);
    }

    #[compio::test]
    async fn given_a_failed_hierarchy_sync_when_loading_should_leave_the_directory_unmarked() {
        const CREATED_REVISION: u64 = 1;
        const NOT_LISTABLE: u32 = 0o300;
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let directory = config.get_partition_path(1, 1, 0);
        let parent = Path::new(&directory)
            .parent()
            .expect("a partition directory has a parent");
        std::fs::create_dir_all(parent).unwrap();
        let mode = std::fs::metadata(parent).unwrap().permissions().mode();
        std::fs::set_permissions(parent, Permissions::from_mode(NOT_LISTABLE)).unwrap();
        // Root opens the directory anyway, so nothing would fail its sync.
        let blocked = std::fs::read_dir(parent).is_err();
        let partitions = solo_partitions(&config);

        let failed = try_load_incarnation(&config, &partitions, CREATED_REVISION, 0).await;
        let marker = partitions::read_created_revision(&directory).await.unwrap();
        std::fs::set_permissions(parent, Permissions::from_mode(mode)).unwrap();
        if !blocked {
            return;
        }

        assert!(failed.is_err(), "the parent directory cannot be synced");
        assert_eq!(
            marker, None,
            "a marker must prove that the hierarchy sync finished"
        );
        assert!(
            load_incarnation(&config, &partitions, CREATED_REVISION, 0)
                .await
                .is_some(),
            "the retry repeats the sync"
        );
        assert_eq!(
            partitions::read_created_revision(&directory).await.unwrap(),
            Some(CREATED_REVISION)
        );
    }

    #[compio::test]
    #[allow(clippy::too_many_lines)]
    async fn given_creation_floor_when_replaying_certified_wal_should_preserve_history_and_view() {
        const CREATED_VIEW: u32 = 2;
        const LOG_VIEW: u32 = 5;
        const PAYLOAD: &[u8] = b"certified-history";
        let namespace = IggyNamespace::new(1, 1, 0);
        let runtime = TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            preallocate_segments: Some(false),
            ..Default::default()
        };
        for durable_view in [None, Some(LOG_VIEW + 1)] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            let partitions_config = solo_partitions_config(&config);
            let fresh = build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &partitions_config,
                namespace,
                Arc::new(PartitionStats::default()),
                0,
                0,
                0,
                runtime,
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                CREATED_VIEW,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await
            .unwrap();
            assert!(!fresh.requires_state_transfer());
            assert_eq!(fresh.consensus().log_view(), CREATED_VIEW);
            drop(fresh);
            let directory = config.get_partition_path(1, 1, 0);
            let mut messages = IggyMessages::with_capacity(1);
            messages.push(IggyMessage {
                header: IggyMessageHeader::default(),
                payload: Bytes::from_static(PAYLOAD),
                user_headers: None,
            });
            let batch = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
            let total = size_of::<PrepareHeader>() + batch.header.total_size();
            let mut prepare = Message::<PrepareHeader>::new(total);
            let body = &mut prepare.as_mut_slice()[size_of::<PrepareHeader>()..];
            batch.header.encode_into(body);
            body[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
            let prepare = prepare.transmute_header(|_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.operation = Operation::SendMessages;
                header.cluster = CLUSTER;
                header.group = namespace.inner();
                header.view = LOG_VIEW;
                header.op = 1;
                header.commit = 1;
                header.size = u32::try_from(total).unwrap();
                header.checksum = header.identity_checksum();
            });
            let checksum = prepare.header().checksum;
            let wal = Path::new(&directory).join("prepares-0");
            let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
                .await
                .unwrap();
            journal.append(prepare.into_frozen()).await.unwrap();
            journal
                .certify_log_view(LOG_VIEW, 1, checksum)
                .await
                .unwrap();
            drop(journal);
            if let Some(view) = durable_view {
                let (store, _) =
                    open_partition_superblock(&directory, test_identity(), CREATED_VIEW)
                        .await
                        .unwrap();
                let state = VsrState {
                    commit_max: 1,
                    ..recorded_state(view, LOG_VIEW)
                };
                store.write(&state.to_bytes()).await.unwrap();
            }
            let recovered = Box::pin(load_partition(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &partitions_config,
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, CREATED_VIEW),
                runtime,
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                Rc::new(IggyMessageBus::new(0)),
                None,
            ))
            .await
            .unwrap();
            assert_eq!(
                recovered.consensus().view(),
                durable_view.unwrap_or(LOG_VIEW)
            );
            assert_eq!(recovered.consensus().log_view(), LOG_VIEW);
            assert_eq!(recovered.consensus().sequencer().current_sequence(), 1);
            assert_eq!(recovered.consensus().commit_max(), 1);
            assert!(!recovered.requires_state_transfer());
            let stored = recovered.log.journal().inner.repair_entry(1).unwrap();
            assert!(
                stored
                    .as_slice()
                    .windows(PAYLOAD.len())
                    .any(|bytes| bytes == PAYLOAD)
            );
            drop(recovered);
            let journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
                .await
                .unwrap();
            assert_eq!(journal.certified_log_view(), Some(LOG_VIEW));
            assert_eq!(journal.head(), 1);
        }
    }

    #[compio::test]
    async fn missing_or_corrupt_retry_checkpoints_fence_only_the_partition() {
        let namespace = IggyNamespace::new(1, 1, 0);
        for checkpoint in [None, Some(b"corrupt receipt checkpoint".as_slice())] {
            let root = tempfile::tempdir().unwrap();
            let config = solo_config(&root);
            drop(build_solo_partition(&config).await.unwrap());
            let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
            let wal = directory.join("prepares-0");
            let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
                .await
                .unwrap();
            let identity = SessionIdentity {
                client_id: 1,
                session: 1,
                metadata_watermark: 2,
            };
            let body = identity.to_bytes();
            let total = size_of::<PrepareHeader>() + body.len();
            let mut prepare = Message::<PrepareHeader>::new(total);
            prepare.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(&body);
            let prepare = prepare.transmute_header(|_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.operation = Operation::RetireSession;
                header.cluster = CLUSTER;
                header.group = namespace.inner();
                header.op = 1;
                header.retry_capacity = u32::try_from(config.partition.dedup_clients_max).unwrap();
                header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
                header.session = 1;
                header.request = identity.metadata_watermark;
                header.size = u32::try_from(total).unwrap();
                header.checksum = header.identity_checksum();
            });
            journal.append(prepare.into_frozen()).await.unwrap();
            journal.checkpoint(1).await.unwrap();
            drop(journal);
            if let Some(checkpoint) = checkpoint {
                std::fs::write(wal.join("receipts-1.checkpoint"), checkpoint).unwrap();
            }
            let partitions = solo_partitions(&config);
            let outcome = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(1),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .map(|(partition, _)| partition)
            .unwrap();
            assert!(
                outcome.is_none(),
                "unusable retry protection must refuse this partition"
            );
            assert!(wal.exists(), "refusal must retain the WAL evidence");
            if let Some(checkpoint) = checkpoint {
                assert_eq!(
                    std::fs::read(wal.join("receipts-1.checkpoint")).unwrap(),
                    checkpoint
                );
            }
        }
    }

    #[compio::test]
    async fn given_solo_segments_without_wal_when_reloaded_should_refuse_and_preserve_bytes() {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        drop(build_solo_partition(&config).await.unwrap());
        let directory = PathBuf::from(config.get_partition_path(1, 1, 0));
        let log_path = directory.join("00000000000000000000.log");
        let mut messages = IggyMessages::with_capacity(1);
        messages.push(IggyMessage {
            header: IggyMessageHeader::default(),
            payload: Bytes::from_static(b"retained-without-retry-history"),
            user_headers: None,
        });
        let batch = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
        let mut bytes = vec![0; batch.header.total_size()];
        batch.header.encode_into(&mut bytes);
        bytes[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
        std::fs::write(&log_path, &bytes).unwrap();
        std::fs::remove_dir_all(directory.join("prepares-0")).unwrap();

        for _ in 0..2 {
            let partitions = solo_partitions(&config);
            let recovered = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
                TopicRuntimeOptions::default(),
                CLUSTER,
                0,
                ReplicaSet::all(1),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .map(|(partition, _)| partition)
            .unwrap();
            assert!(
                recovered.is_none(),
                "missing retry history must fence the partition"
            );
            assert_eq!(std::fs::read(&log_path).unwrap(), bytes);
            assert!(!directory.join("prepares-0").exists());
        }
    }

    /// The store may hold every segment this partition ever stored, and
    /// still only a prefix of what it acknowledged, so a tiered partition
    /// whose disk lost every `.log` is not rebuilt from it.
    #[compio::test]
    async fn given_a_tiered_singleton_without_a_chain_or_a_log_when_loading_should_refuse_without_planting_a_segment()
     {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        let runtime = TopicRuntimeOptions {
            tiered_storage: true,
            preallocate_segments: Some(false),
            ..TopicRuntimeOptions::default()
        };
        drop(
            build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &solo_partitions_config(&config),
                namespace,
                Arc::new(PartitionStats::default()),
                0,
                0,
                0,
                runtime,
                CLUSTER,
                0,
                ReplicaSet::all(1),
                0,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await
            .unwrap(),
        );
        let partitions_config = solo_partitions_config(&config);
        let directory = config.get_partition_path(1, 1, 0);
        let log_path = partitions_config.get_messages_path(1, 1, 0, 0);
        std::fs::remove_file(&log_path).unwrap();
        assert!(!Path::new(&partitions::segment_chain::chain_path(&directory)).exists());
        let view = StoreView {
            request: StoreViewRequest {
                prefix: partitions::object_prefix(namespace, 0),
                from: 0,
                front: 100,
                local_sealed: Vec::new(),
            },
            listed: BTreeMap::new(),
            logs: BTreeMap::new(),
            manifest: ManifestRead::Absent,
        };

        for store_view in [None, Some(&view)] {
            let partitions = solo_partitions(&config);
            let (partition, chain) = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
                runtime,
                CLUSTER,
                0,
                ReplicaSet::all(1),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                store_view,
            )
            .await
            .unwrap();

            assert!(partition.is_none());
            assert_eq!(chain, ChainRecovery::Refused);
            assert!(partitions.is_tombstoned(&namespace));
            assert!(!Path::new(&log_path).exists(), "a segment was planted");
            assert!(
                !Path::new(&partitions::segment_chain::chain_path(&directory)).exists(),
                "a chain was created"
            );
            assert!(
                Path::new(&partitions_config.get_index_path(1, 1, 0, 0)).exists(),
                "the index the loader found was swept"
            );
        }
    }

    #[compio::test]
    async fn loading_after_retention_preserves_the_wal_owned_tail_when_the_logical_chain_is_empty()
    {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut parent = 0;
        let prepares = [0, 1].map(|offset| {
            let prepare = send_prepare(&config, offset + 1, parent, offset);
            parent = prepare.header().checksum;
            prepare
        });
        let tail_body = prepares[1].as_slice()[size_of::<PrepareHeader>()..].to_vec();
        // One batch fills a segment, so the second batch starts the next one.
        let segment_size = IggyByteSize::from(tail_body.len() as u64);
        let runtime = TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            segment_size: Some(segment_size),
            preallocate_segments: Some(false),
            ..Default::default()
        };
        drop(
            build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &solo_partitions_config(&config),
                namespace,
                Arc::new(PartitionStats::default()),
                0,
                0,
                0,
                runtime,
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                0,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await
            .unwrap(),
        );
        let wal = Path::new(&config.get_partition_path(1, 1, 0)).join("prepares-0");
        let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap();
        for prepare in prepares {
            journal.append(prepare.into_frozen()).await.unwrap();
        }
        let mut protection = OFFSETS_MAGIC.to_vec();
        protection.push(OFFSETS_VERSION);
        // next_offset, emptied_at, required_metadata_frontier
        for value in [1_u64, 0, 0] {
            protection.extend_from_slice(&value.to_le_bytes());
        }
        protection.extend_from_slice(
            &u32::try_from(config.partition.dedup_clients_max)
                .unwrap()
                .to_le_bytes(),
        );
        protection.extend_from_slice(&[0; (ConsumerKind::COUNT + 1) * size_of::<u32>()]);
        protection.extend_from_slice(&0_u32.to_le_bytes());
        protection.push(0);
        protection.extend_from_slice(&0_u32.to_le_bytes());
        protection.push(0);
        protection.extend_from_slice(&0_u128.to_le_bytes());
        protection.extend_from_slice(&0_u32.to_le_bytes());
        protection.extend_from_slice(&0_u64.to_le_bytes());
        protection.extend_from_slice(&0_u32.to_le_bytes());
        protection
            .extend_from_slice(&consensus::state_artifact_checksum(&protection).to_le_bytes());
        let mut checkpoint = RETRY_CHECKPOINT_MAGIC.to_vec();
        checkpoint.extend_from_slice(&namespace.inner().to_le_bytes());
        checkpoint.extend_from_slice(&0_u64.to_le_bytes());
        checkpoint.extend_from_slice(&1_u64.to_le_bytes());
        checkpoint.extend_from_slice(&protection);
        checkpoint
            .extend_from_slice(&consensus::state_artifact_checksum(&checkpoint).to_le_bytes());
        std::fs::write(wal.join("receipts-1.checkpoint"), checkpoint).unwrap();
        journal.checkpoint(1).await.unwrap();
        drop(journal);
        let partitions_config = solo_partitions_config(&config);
        std::fs::remove_file(partitions_config.get_messages_path(1, 1, 0, 0)).unwrap();
        std::fs::remove_file(partitions_config.get_index_path(1, 1, 0, 0)).unwrap();
        let partitions = solo_partitions(&config);
        let partition = Box::pin(load_partition(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            partitions.config(),
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            runtime,
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            None,
        ))
        .await
        .unwrap();
        assert_eq!(partition.log.active_segment().start_offset, 1);
        assert_eq!(partition.log.active_segment().size.as_bytes_u64(), 0);
        assert!(partition.log.messages_writers().last().unwrap().is_none());
        assert_eq!(
            std::fs::read(partitions_config.get_messages_path(1, 1, 0, 1)).unwrap(),
            tail_body
        );
        drop(partition);
        let recovered = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .unwrap();
        assert_eq!(recovered.head(), 2);
        assert_eq!(
            recovered.prepares().await.unwrap()[1].as_slice()[size_of::<PrepareHeader>()..],
            tail_body
        );
    }

    #[compio::test]
    async fn corrupt_prepare_wal_is_quarantined_without_losing_the_recovery_fence() {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        let runtime = TopicRuntimeOptions {
            durability: iggy_common::Durability::Persisted,
            preallocate_segments: Some(false),
            ..Default::default()
        };
        drop(
            build_partition_fresh(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                &solo_partitions_config(&config),
                namespace,
                Arc::new(PartitionStats::default()),
                0,
                0,
                0,
                runtime,
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                0,
                Rc::new(IggyMessageBus::new(0)),
            )
            .await
            .unwrap(),
        );
        let directory = config.get_partition_path(1, 1, 0);
        let (store, _) = open_partition_superblock(&directory, test_identity(), 0)
            .await
            .unwrap();
        let state = recorded_state(3, 2);
        store.write(&state.to_bytes()).await.unwrap();
        drop(store);
        let frontier = Path::new(&directory).join("prepares-0/frontier");
        let mut corrupt = std::fs::read(&frontier).unwrap();
        // Every slot: the frontier alternates between two of them, and one
        // damaged copy is recoverable by design, so damaging a single slot
        // would open the partition instead of fencing it.
        for slot in corrupt.chunks_mut(journal::partition_journal::PARTITION_WAL_BLOCK_SIZE) {
            slot[0] ^= u8::MAX;
        }
        std::fs::write(&frontier, &corrupt).unwrap();
        let partitions = solo_partitions(&config);
        let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);

        for _ in 0..2 {
            let partition = load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &metadata,
                runtime,
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            )
            .await
            .map(|(partition, _)| partition)
            .unwrap()
            .unwrap();
            assert!(partition.requires_state_transfer());
            assert!(partition.consensus().view() >= state.view);
            let (_, recovered) = open_partition_superblock(&directory, test_identity(), 0)
                .await
                .unwrap();
            assert_eq!(recovered.as_ref(), Some(&state));
        }
        assert_eq!(
            std::fs::read(format!("{directory}.fenced.0/prepares-0/frontier")).unwrap(),
            corrupt,
        );
    }

    fn recorded_state(view: u32, log_view: u32) -> VsrState {
        VsrState {
            cluster: CLUSTER,
            replica_id: REPLICA,
            replica_count: REPLICAS,
            view,
            log_view,
            commit_max: 42,
            checkpoint_op: 0,
            checkpoint_checksum: 0,
            offset_frontier: 0,
            offset_reserved: 0,
            adopted_view: None,
            storage_recovering: false,
            configuration: None,
        }
    }

    /// The solo shape the reservation is scoped to, with a claim already
    /// recorded and nothing flushed behind it.
    fn reserved_solo_state(reserved: u64) -> VsrState {
        VsrState {
            replica_id: 0,
            replica_count: 1,
            commit_max: 0,
            offset_reserved: reserved,
            ..recorded_state(0, 0)
        }
    }

    fn partition_dir(root: &tempfile::TempDir) -> String {
        root.path().join("partition").to_string_lossy().into_owned()
    }

    const fn test_identity() -> ReplicaIdentity {
        ReplicaIdentity {
            cluster: CLUSTER,
            replica_id: REPLICA,
            replica_count: REPLICAS,
        }
    }

    /// The offset reservation is solo-only, so every test that touches it builds
    /// under this identity.
    const fn solo_identity() -> ReplicaIdentity {
        ReplicaIdentity {
            cluster: CLUSTER,
            replica_id: 0,
            replica_count: 1,
        }
    }

    fn solo_config(root: &tempfile::TempDir) -> ServerConfig {
        ServerConfig {
            path: root.path().to_string_lossy().into_owned(),
            ..ServerConfig::default()
        }
    }

    async fn build_solo_partition(
        config: &ServerConfig,
    ) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
        build_partition_fresh(
            config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(config),
            IggyNamespace::new(1, 1, 0),
            Arc::new(PartitionStats::default()),
            0,
            0,
            0,
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(1),
            0,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
    }

    /// Rooted where `solo_config` puts the server's own paths, so the builder's
    /// segment and offset directories land beside the superblock.
    fn solo_partitions_config(config: &ServerConfig) -> PartitionsConfig {
        PartitionsConfig {
            messages_required_to_save: 1,
            size_of_messages_required_to_save: IggyByteSize::from(1024_u64),
            validate_checksum: true,
            segment_size: IggyByteSize::from(1_048_576_u64),
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout {
                streams_root: config.get_streams_path(),
            },
        }
    }

    /// The container the loader tombstones into.
    fn solo_partitions(config: &ServerConfig) -> IggyPartitions<Rc<IggyMessageBus>> {
        IggyPartitions::new(ShardId::new(0), solo_partitions_config(config))
    }

    /// Builds partition 1/1/0 of a three-replica group fresh for the
    /// incarnation created at `created_revision`.
    async fn build_incarnation(
        config: &ServerConfig,
        created_revision: u64,
        created_view: u32,
    ) -> IggyPartition<Rc<IggyMessageBus>> {
        build_partition_fresh(
            config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &solo_partitions_config(config),
            IggyNamespace::new(1, 1, 0),
            Arc::new(PartitionStats::default()),
            created_revision,
            0,
            0,
            TopicRuntimeOptions::default(),
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            created_view,
            Rc::new(IggyMessageBus::new(0)),
        )
        .await
        .unwrap()
    }

    /// Loads partition 1/1/0 the way boot does, with committed metadata naming
    /// the incarnation created at `created_revision`.
    async fn load_incarnation(
        config: &ServerConfig,
        partitions: &IggyPartitions<Rc<IggyMessageBus>>,
        created_revision: u64,
        created_view: u32,
    ) -> Option<IggyPartition<Rc<IggyMessageBus>>> {
        try_load_incarnation(config, partitions, created_revision, created_view)
            .await
            .unwrap()
    }

    async fn try_load_incarnation(
        config: &ServerConfig,
        partitions: &IggyPartitions<Rc<IggyMessageBus>>,
        created_revision: u64,
        created_view: u32,
    ) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
        let namespace = IggyNamespace::new(1, 1, 0);
        load_partition_or_fence(
            config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(
                0,
                namespace.inner(),
                IggyTimestamp::now(),
                created_revision,
                created_view,
            ),
            TopicRuntimeOptions {
                durability: iggy_common::Durability::Persisted,
                consumer_offset_durability: iggy_common::Durability::Persisted,
                ..TopicRuntimeOptions::default()
            },
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            partitions,
            None,
        )
        .await
        .map(|(partition, _)| partition)
    }

    /// The reservation the partition left on disk, which is the only copy a
    /// restart or a first send can read.
    async fn recorded_reservation(dir: &str) -> u64 {
        let (_store, recorded) = open_partition_superblock(dir, solo_identity(), 0)
            .await
            .expect("reopen the partition superblock");
        recorded
            .expect("a partition that recorded a reservation")
            .offset_reserved
    }

    /// The create claims the first lease block, so the DURABLE record covers the
    /// first send before it arrives. Asserting on the returned partition alone
    /// would pass with no claim at all: the inline fence at the mint writes the
    /// same block on the first send, which is exactly what this moves off the
    /// append path.
    #[compio::test]
    async fn given_a_fresh_solo_partition_when_building_should_record_its_first_claim() {
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let dir = config.get_partition_path(1, 1, 0);

        let partition = build_solo_partition(&config)
            .await
            .expect("build a fresh partition");
        drop(partition);

        assert_eq!(
            recorded_reservation(&dir).await,
            1 + u64::from(config.partition.offset_reservation_lease.get()),
            "the create must leave a full lease block covering offset 0 on disk"
        );
    }

    /// A rebuild that reads a reservation back must NAME its planted segment for
    /// the append point. Named 0, the segment takes the first append's
    /// `base_offset` of N instead, `rposition(|s| s.start_offset <= offset)`
    /// routes every poll for `0..N-1` into it, and the next boot makes that
    /// durable.
    #[compio::test]
    async fn given_a_recorded_reservation_when_building_fresh_should_plant_at_the_append_point() {
        const RESERVED: u64 = 65_537;
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let dir = config.get_partition_path(1, 1, 0);

        let (store, recovered) = open_partition_superblock(&dir, solo_identity(), 0)
            .await
            .expect("open a fresh partition superblock");
        assert!(recovered.is_none());
        store
            .write(&reserved_solo_state(RESERVED).to_bytes())
            .await
            .expect("record the reservation");
        drop(store);

        let partition = build_solo_partition(&config)
            .await
            .expect("rebuild the partition over its recorded reservation");

        assert_eq!(
            partition.mint_frontier(),
            RESERVED,
            "the append point must resume above every offset the reservation covered"
        );
        assert_eq!(
            partition.offset_frontier(),
            0,
            "nothing was flushed, so the committed frontier names no data"
        );

        let planted: Vec<String> = std::fs::read_dir(&dir)
            .expect("list the partition dir")
            .flatten()
            .filter_map(|entry| {
                let path = entry.path();
                (path.extension()? == "log")
                    .then(|| path.file_name()?.to_str().map(str::to_owned))
                    .flatten()
            })
            .collect();
        assert_eq!(
            planted,
            vec![format!("{RESERVED:0>20}.log")],
            "the initial segment must be named for the append point, not offset 0"
        );

        drop(partition);
        assert_eq!(
            recorded_reservation(&dir).await,
            RESERVED,
            "a rebuild resumes ON its recorded reservation, so re-claiming here would \
             burn a lease block and two fsyncs per rebuild"
        );
    }

    /// One-message `SendMessages` prepare of partition 1/1/0 stamped at
    /// `base_offset`, in the shape the partition WAL accepts.
    fn send_prepare(
        config: &ServerConfig,
        op: u64,
        parent: u128,
        base_offset: u64,
    ) -> Message<PrepareHeader> {
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut messages = IggyMessages::with_capacity(1);
        messages.push(IggyMessage {
            header: IggyMessageHeader::default(),
            payload: Bytes::from_static(b"payload"),
            user_headers: None,
        });
        let mut batch = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
        batch.header.base_offset = base_offset;
        batch.header.batch_checksum = batch.header.checksum_for_blob(&batch.blob);
        let total = size_of::<PrepareHeader>() + batch.header.total_size();
        let mut prepare = Message::<PrepareHeader>::new(total);
        let body = &mut prepare.as_mut_slice()[size_of::<PrepareHeader>()..];
        batch.header.encode_into(body);
        body[BATCH_HEADER_SIZE..].copy_from_slice(&batch.blob);
        prepare.transmute_header(|_, header: &mut PrepareHeader| {
            header.command = Command::Prepare;
            header.operation = Operation::SendMessages;
            header.cluster = CLUSTER;
            header.group = namespace.inner();
            header.op = op;
            header.retry_capacity = u32::try_from(config.partition.dedup_clients_max).unwrap();
            header.client = message_bus::AUTO_COMMIT_CLIENT_ID;
            header.session = 1;
            header.request = op;
            header.parent = parent;
            header.size = u32::try_from(total).unwrap();
            header.checksum = header.identity_checksum();
        })
    }

    /// A group that acks before it persists can record a frontier over a tail
    /// that a crash then takes from this replica. Boot must leave the append
    /// point on the log it recovered: the WAL only extends its own segment
    /// tail, so a batch minted at the recorded frontier fences the partition.
    #[compio::test]
    async fn given_a_frontier_above_the_recovered_log_when_loading_a_replicated_durability_group_should_mint_at_the_wal_tail()
     {
        const RECOVERED_MESSAGES: u64 = 10;
        const LOST_MESSAGES: u64 = 3;
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        let dir = config.get_partition_path(1, 1, 0);
        drop(build_incarnation(&config, 0, 0).await);
        let wal = Path::new(&dir).join("prepares-0");
        let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .expect("open the partition WAL");
        let mut parent = 0;
        for offset in 0..RECOVERED_MESSAGES {
            let prepare = send_prepare(&config, offset + 1, parent, offset);
            parent = prepare.header().checksum;
            journal
                .append(prepare.into_frozen())
                .await
                .expect("the WAL keeps the batch");
        }
        drop(journal);
        let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
            .await
            .expect("open the partition superblock");
        store
            .write(
                &VsrState {
                    commit_max: 0,
                    offset_frontier: RECOVERED_MESSAGES + LOST_MESSAGES,
                    ..recorded_state(0, 0)
                }
                .to_bytes(),
            )
            .await
            .expect("record the frontier");
        drop(store);

        let partitions = solo_partitions(&config);
        let mut partition = Box::pin(load_partition(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            partitions.config(),
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            TopicRuntimeOptions::default(),
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            None,
        ))
        .await
        .expect("load the partition");
        let mint_frontier = partition.mint_frontier();
        let op = RECOVERED_MESSAGES + 1;
        partitions::Partition::append_messages(
            &mut partition,
            send_prepare(&config, op, parent, 0),
        )
        .await
        .expect("the primary mints the next batch");
        let minted = partition
            .log
            .journal()
            .inner
            .repair_entry(op)
            .expect("the minted batch is journaled");
        drop(partition);

        let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .expect("reopen the partition WAL");
        journal
            .append(minted)
            .await
            .expect("the WAL must take the first batch a primary mints after boot");
        assert_eq!(
            mint_frontier, RECOVERED_MESSAGES,
            "the recovered log sets the append point, not the recorded frontier"
        );
    }

    /// Boot moves a refused chain of a wider group aside, and the rebuilt
    /// replica waits for a state transfer. A persisted group anchors the
    /// rebuild at its recorded frontier. A group that acks before it persists
    /// must not: its record can name offsets that a crash took from every
    /// member, and a replica at them refuses every offer of a group that
    /// resumed below, so a group of two never commits again.
    #[compio::test]
    async fn given_a_recorded_frontier_when_rebuilding_a_refused_chain_of_a_wider_group_should_anchor_only_a_persisted_durability_group()
     {
        const FRONTIER: u64 = 13;
        for (durability, anchor) in [
            (iggy_common::Durability::Persisted, FRONTIER),
            (iggy_common::Durability::Replicated, 0),
        ] {
            let root = tempfile::tempdir().expect("tempdir");
            let config = solo_config(&root);
            let partitions_config = solo_partitions_config(&config);
            let namespace = IggyNamespace::new(1, 1, 0);
            let dir = config.get_partition_path(1, 1, 0);
            drop(build_incarnation(&config, 0, 0).await);
            // Without a WAL that owns the tail, an empty segment below another
            // one is a chain that boot refuses.
            std::fs::remove_dir_all(Path::new(&dir).join("prepares-0")).expect("remove the WAL");
            std::fs::File::create(partitions_config.get_messages_path(1, 1, 0, 1))
                .expect("second empty segment log");
            let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
                .await
                .expect("open the partition superblock");
            store
                .write(
                    &VsrState {
                        commit_max: 0,
                        offset_frontier: FRONTIER,
                        ..recorded_state(0, 0)
                    }
                    .to_bytes(),
                )
                .await
                .expect("record the frontier");
            drop(store);

            let partitions = solo_partitions(&config);
            let partition = Box::pin(load_partition_or_fence(
                &config,
                StorageDates::read(&config.get_system_path())
                    .await
                    .expect("storage dates"),
                namespace,
                Arc::new(PartitionStats::default()),
                &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
                TopicRuntimeOptions {
                    durability,
                    ..TopicRuntimeOptions::default()
                },
                CLUSTER,
                REPLICA,
                ReplicaSet::all(REPLICAS),
                Rc::new(IggyMessageBus::new(0)),
                &partitions,
                None,
            ))
            .await
            .map(|(partition, _)| partition)
            .expect("boot rebuilds the refused chain")
            .expect("the rebuilt partition");

            assert!(
                std::fs::metadata(format!("{dir}.fenced.0")).is_ok(),
                "{durability:?}: boot did not refuse the chain, so this is not a rebuild"
            );
            assert!(partition.requires_state_transfer(), "{durability:?}");
            assert_eq!(partition.offset_frontier(), anchor, "{durability:?}");
            assert_eq!(partition.mint_frontier(), anchor, "{durability:?}");
            assert_eq!(
                partition.log.active_segment().start_offset,
                anchor,
                "{durability:?}: the chain must be planted where the counters resume"
            );
        }
    }

    /// A stored consumer offset can name a message that only the WAL holds.
    /// The clamp removes an offset above everything the partition minted, in
    /// its file too, so the loader must replay the WAL before it clamps.
    #[compio::test]
    async fn given_a_stored_consumer_offset_inside_wal_data_when_loading_should_keep_the_offset() {
        const WAL_MESSAGES: u64 = 10;
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let partitions_config = solo_partitions_config(&config);
        let namespace = IggyNamespace::new(1, 1, 0);
        drop(build_incarnation(&config, 0, 0).await);
        let wal = Path::new(&config.get_partition_path(1, 1, 0)).join("prepares-0");
        let mut journal = journal::PartitionPrepareJournal::open(&wal, namespace.inner(), 0)
            .await
            .expect("open the partition WAL");
        let mut parent = 0;
        for offset in 0..WAL_MESSAGES {
            let prepare = send_prepare(&config, offset + 1, parent, offset);
            parent = prepare.header().checksum;
            journal
                .append(prepare.into_frozen())
                .await
                .expect("the WAL keeps the batch");
        }
        drop(journal);
        let offset_file = store_consumer_offset(&partitions_config).await;

        let partition = Box::pin(load_partition(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            &partitions_config,
            namespace,
            Arc::new(PartitionStats::default()),
            &Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0),
            TopicRuntimeOptions::default(),
            CLUSTER,
            REPLICA,
            ReplicaSet::all(REPLICAS),
            Rc::new(IggyMessageBus::new(0)),
            None,
        ))
        .await
        .expect("load the partition");

        assert_eq!(partition.mint_frontier(), WAL_MESSAGES);
        assert_eq!(
            partition
                .consumer_offsets
                .borrow()
                .get(&STORED_CONSUMER_ID)
                .map(|offset| offset.offset.load(Ordering::Relaxed)),
            Some(STORED_OFFSET),
            "boot clamped an offset inside the WAL data"
        );
        assert!(Path::new(&offset_file).exists());
    }

    /// Boot moves a refused chain of a wider group aside, and the rebuilt
    /// replica waits for a state transfer with counters at 0. Its stored
    /// consumer offsets are its only proof that the group committed a message,
    /// so the rebuild must not clamp them away.
    #[compio::test]
    async fn given_a_stored_consumer_offset_when_rebuilding_a_refused_chain_of_a_wider_group_should_keep_the_offset()
     {
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let partitions_config = solo_partitions_config(&config);
        let dir = config.get_partition_path(1, 1, 0);
        drop(build_incarnation(&config, 0, 0).await);
        // Without a WAL that owns the tail, an empty segment below another one
        // is a chain that boot refuses.
        std::fs::remove_dir_all(Path::new(&dir).join("prepares-0")).expect("remove the WAL");
        std::fs::File::create(partitions_config.get_messages_path(1, 1, 0, 1))
            .expect("second empty segment log");
        let offset_file = store_consumer_offset(&partitions_config).await;

        let partitions = solo_partitions(&config);
        let partition = load_incarnation(&config, &partitions, 0, 0)
            .await
            .expect("boot rebuilds the refused chain");

        assert!(
            std::fs::metadata(format!("{dir}.fenced.0")).is_ok(),
            "boot did not refuse the chain, so this is not a rebuild"
        );
        assert!(partition.requires_state_transfer());
        assert_eq!(
            partition.occupied_consumer_offset_count(ConsumerKind::Consumer),
            1
        );
        assert!(
            Path::new(&offset_file).exists(),
            "the rebuild removed the offset file of a replica that waits for a transfer"
        );
    }

    const STORED_CONSUMER_ID: usize = 7;
    const STORED_OFFSET: u64 = 4;

    /// Stores offset [`STORED_OFFSET`] for consumer [`STORED_CONSUMER_ID`] of
    /// partition 1/1/0 and returns the path of its file.
    async fn store_consumer_offset(partitions_config: &PartitionsConfig) -> String {
        let offset_file = format!(
            "{}/{STORED_CONSUMER_ID}",
            partitions_config.get_consumer_offsets_path(1, 1, 0)
        );
        partitions::offset_storage::persist_offset(&offset_file, STORED_OFFSET, true)
            .await
            .expect("store the consumer offset");
        offset_file
    }

    /// The loader's fence-and-rebuild arm is the claim's SECOND caller. A
    /// refused claim is a failed superblock write, not damage, so it has to come
    /// back as an error every caller can retry: absorbing it into a tombstone
    /// here would darken the namespace for the life of the process over a fault
    /// the next attempt may not even hit.
    #[compio::test]
    async fn given_a_failing_claim_when_rebuilding_a_fenced_chain_should_refuse_not_tombstone() {
        let root = tempfile::tempdir().expect("tempdir");
        let config = solo_config(&root);
        let namespace = IggyNamespace::new(1, 1, 0);
        let dir = config.get_partition_path(1, 1, 0);
        std::fs::create_dir_all(&dir).expect("partition dir");
        let partitions_config = solo_partitions_config(&config);
        // Two empty segments make the first a NON-tail empty, the refusal a solo
        // group rebuilds through (zero recoverable bytes) instead of tombstoning
        // where it stands.
        for start_offset in [0, 1] {
            std::fs::File::create(partitions_config.get_messages_path(1, 1, 0, start_offset))
                .expect("empty segment log");
        }
        drop(
            journal::PartitionPrepareJournal::open(
                &Path::new(&dir).join("prepares-0"),
                namespace.inner(),
                0,
            )
            .await
            .unwrap(),
        );

        let stats = Arc::new(PartitionStats::default());
        let partitions = solo_partitions(&config);
        let partition_metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
        let mut loaded = Box::pin(load_partition_or_fence(
            &config,
            StorageDates::read(&config.get_system_path())
                .await
                .expect("storage dates"),
            namespace,
            Arc::clone(&stats),
            &partition_metadata,
            TopicRuntimeOptions::default(),
            CLUSTER,
            0,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        ));
        // Segment provisioning finishes before the claim's detached file-open
        // task can run. Removing its directory here fails only that claim.
        loop {
            assert!(
                futures::poll!(&mut loaded).is_pending(),
                "the loader must reach the claim before completing"
            );
            if stats.segments_count_inconsistent() == 1 {
                break;
            }
            server_common::yield_to_reactor().await;
        }
        let unavailable = root.path().join("unavailable-partition");
        std::fs::rename(&dir, &unavailable).expect("make the claim's directory unavailable");
        let loaded = loaded.await.map(|(partition, _)| partition);
        std::fs::rename(&unavailable, &dir).expect("restore the partition directory");

        match loaded {
            Err(ServerError::PartitionOffsetReservationClaim { .. }) => {}
            Err(other) => panic!("expected the claim's own refusal, got {other}"),
            Ok(Some(_)) => panic!("the missing directory must fail the rebuild's claim"),
            Ok(None) => panic!("a refused claim must reach the caller, not be absorbed here"),
        }
        assert!(
            std::fs::metadata(format!("{dir}.fenced.0")).is_ok(),
            "the quarantine must have run, or this asserts on the wrong arm"
        );
        assert!(
            !partitions.is_tombstoned(&namespace),
            "a transient write failure must leave the namespace materialisable"
        );
        assert_eq!(
            stats.segments_count_inconsistent(),
            0,
            "the rebuild counted its initial segment before the claim refused, and the \
             retry counts the same file again"
        );
    }

    #[compio::test]
    async fn given_fresh_partition_dir_when_superblock_opened_should_yield_no_state() {
        let root = tempfile::tempdir().expect("tempdir");
        // A not-yet-materialized directory must open as fresh, not error: the
        // helper creates it, since a follower can reach load before its first
        // segment write.
        let (_store, recovered) =
            open_partition_superblock(&partition_dir(&root), test_identity(), 0)
                .await
                .expect("open a fresh partition superblock");
        assert!(
            recovered.is_none(),
            "an empty superblock is a fresh group, never an error"
        );
    }

    #[compio::test]
    async fn given_recorded_view_when_superblock_reopened_should_recover_state() {
        for (view, log_view, created_view) in [(3, 2, 2), (2, 0, 2), (0, 0, 0)] {
            let root = tempfile::tempdir().expect("tempdir");
            let dir = partition_dir(&root);
            let (store, recovered) = open_partition_superblock(&dir, test_identity(), created_view)
                .await
                .expect("first open");
            assert!(recovered.is_none());
            let state = recorded_state(view, log_view);
            store
                .write(&state.to_bytes())
                .await
                .expect("record the advanced view");
            drop(store);

            let (_store, recovered) =
                open_partition_superblock(&dir, test_identity(), created_view)
                    .await
                    .expect("reopen after a restart");
            assert_eq!(
                recovered,
                Some(state),
                "a restarted partition must recover exactly its recorded state"
            );
        }
    }

    #[compio::test]
    async fn given_a_configured_record_when_a_crash_hits_each_publish_boundary_should_resolve_one_generation_or_refuse()
     {
        let namespace = IggyNamespace::new(1, 1, 0);
        let incarnations: Vec<_> = (0..3)
            .map(|node| StorageIncarnation::from(100 + node))
            .collect();
        let static_record = recorded_state(1, 1);
        let configured = VsrState {
            configuration: Some(Box::new(RecordedConfiguration {
                group: namespace.inner(),
                partition_incarnation: 0,
                configuration: GroupConfiguration::new(
                    ConfigurationEpoch::from(1),
                    ReplicaSet::all(REPLICAS),
                    &incarnations,
                )
                .expect("configuration"),
            })),
            ..recorded_state(2, 2)
        };
        let root = tempfile::tempdir().expect("tempdir");
        let dir = partition_dir(&root);
        let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
            .await
            .expect("first open");
        store
            .write(&static_record.to_bytes())
            .await
            .expect("static record");
        drop(store);

        // Before the rename only a temporary file holds the configured record.
        std::fs::write(
            Path::new(&dir).join("superblock.b.tmp"),
            &configured.to_bytes()[..40],
        )
        .expect("torn temporary file");
        let (store, recovered) = open_partition_superblock(&dir, test_identity(), 0)
            .await
            .expect("reopen after a crash before the rename");
        assert_eq!(recovered.as_ref(), Some(&static_record));
        assert!(!Path::new(&dir).join("superblock.b.tmp").exists());

        // After the rename the configured record is the one generation, and
        // the static assignment refuses to vote under it.
        store
            .write(&configured.to_bytes())
            .await
            .expect("configured record");
        drop(store);
        let (_, recovered) = open_partition_superblock(&dir, test_identity(), 0)
            .await
            .expect("reopen after the rename");
        assert_eq!(recovered.as_ref(), Some(&configured));
        assert!(matches!(
            validate_recorded_group(
                &dir,
                recovered.as_ref(),
                namespace,
                0,
                REPLICA,
                None,
                &GroupPlacement::from(ReplicaSet::all(REPLICAS)),
            ),
            Err(ServerError::PartitionSuperblockIdentityMismatch {
                field: IdentityField::ConfigurationEpoch,
                ..
            })
        ));

        // A newest slot that no longer verifies never falls back to the older one.
        let newest = Path::new(&dir).join("superblock.b");
        let mut bytes = std::fs::read(&newest).expect("newest slot");
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        std::fs::write(&newest, bytes).expect("corrupt the newest slot");
        assert!(matches!(
            open_partition_superblock(&dir, test_identity(), 0).await,
            Err(ServerError::PartitionSuperblockUnverifiable { .. })
        ));
    }

    #[compio::test]
    async fn given_foreign_cluster_record_when_superblock_opened_should_refuse_boot() {
        let root = tempfile::tempdir().expect("tempdir");
        let dir = partition_dir(&root);
        let (store, _) = open_partition_superblock(&dir, test_identity(), 0)
            .await
            .expect("first open");
        let foreign = VsrState {
            cluster: CLUSTER + 1,
            ..recorded_state(1, 1)
        };
        store
            .write(&foreign.to_bytes())
            .await
            .expect("record a foreign identity");
        drop(store);

        let refused = open_partition_superblock(&dir, test_identity(), 0).await;

        match refused {
            Err(ServerError::PartitionSuperblockIdentityMismatch { field, .. }) => {
                assert_eq!(field, IdentityField::Cluster);
            }
            Err(other) => panic!("expected an identity mismatch, got {other}"),
            Ok(_) => panic!("a copied or misplaced partition directory must refuse boot"),
        }
    }
}
