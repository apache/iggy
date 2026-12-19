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
use partitions::handover::Handover;
use partitions::segment_anchor::{SegmentAnchor, read_anchor};
use partitions::segment_chain::{Chain, HEADER_SIZE, ObjectPrefix, RECORD_SIZE, write_chain};
use partitions::{
    ChainLoss, ChainLost, IggyPartition, IggyPartitions, LocalFront,
    MANIFEST_CROSS_CHECK_BYTES_MAX, ManifestRead, PartitionPersistence, PartitionRecoveryError,
    PartitionRecoveryRefusal, PartitionsConfig, RebuildFailure, RebuildInput, RevisionRecord,
    StoreView, StoreViewRequest, WalRecoveryEvidence, chain_loss, clamp_consumer_offsets,
    copy_has_prior_life, create_partition_file_hierarchy, ensure_initial_segment,
    holds_neither_chain_nor_log, hydrate_partition_log, load_wal_segments, read_gap_start,
    rebuild_front, recover_consumer_offsets,
};
use server_common::PartitionRuntimeOptions;
use server_common::fatal::is_descriptor_exhaustion;
use server_common::fs_utils::run_blocking;
use server_common::sharding::IggyNamespace;
use std::collections::BTreeMap;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;
use tracing::{error, info, trace, warn};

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

pub fn decode_partition_superblock(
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
    singleton_cut: Option<SingletonCut>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SingletonCut {
    operation: u64,
    op: u64,
    checksum: u128,
}

impl SingletonCut {
    fn confirmed_by(self, handover: &Handover, target: &GroupConfiguration) -> bool {
        handover.epoch() == target.epoch()
            && handover.confirmed_cut().is_some_and(|confirmed| {
                confirmed.op == self.op
                    && confirmed.cut.authorized_op == self.operation
                    && confirmed.cut.target == *target
            })
    }
}

impl From<ReplicaSet> for GroupPlacement {
    fn from(members: ReplicaSet) -> Self {
        Self {
            committed: GroupConfiguration::derived(members),
            committed_view: None,
            transition: None,
            singleton_cut: None,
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
        let (singleton_cut, transition) = match transition.map(|record| (record, record.phase)) {
            Some((record, MovePhase::Staging)) => (
                None,
                Some((
                    AuthorizedTransition {
                        target: GroupConfiguration::try_from(&record.target)?,
                        cut_committed: false,
                    },
                    None,
                )),
            ),
            Some((
                record,
                MovePhase::CutCommitted {
                    target_view,
                    cut_op,
                    cut_checksum,
                    ..
                },
            )) => (
                (record.target.members.len() == 1).then_some(SingletonCut {
                    operation: record.operation_id,
                    op: cut_op,
                    checksum: cut_checksum,
                }),
                Some((
                    AuthorizedTransition {
                        target: GroupConfiguration::try_from(&record.target)?,
                        cut_committed: true,
                    },
                    Some(target_view),
                )),
            ),
            _ => (None, None),
        };
        Ok(Self {
            committed,
            singleton_cut,
            committed_view: (partition.configuration_epoch != 0).then_some(partition.epoch_view),
            transition,
        })
    }

    /// Whether `node` copies the group as a learner of its open move, which
    /// adds `node` to a committed configuration that does not hold it.
    /// A singleton target keeps its source-epoch learner after the cut until it confirms the new configuration. It has no other target voter to copy from.
    #[must_use]
    pub fn stages(&self, node: u8) -> bool {
        self.committed.members().member(node).is_none()
            && self.transition.is_some_and(|(transition, _)| {
                (!transition.cut_committed || self.singleton_cut.is_some())
                    && transition.target.members().member(node).is_some()
            })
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
        let restored = authority.restore(node, storage, recorded)?;
        let role = if self.singleton_cut.is_some() && self.stages(node) {
            RestoredRole::Learner(self.committed)
        } else {
            restored
        };
        match role {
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

    /// Resolve a singleton move after the local WAL reopens.
    #[must_use]
    pub fn recover_group(
        &self,
        resolved: ResolvedGroup,
        persistence: &PartitionPersistence,
    ) -> ResolvedGroup {
        if let Some(cut) = self.singleton_cut
            && let Some((transition, view)) = self.transition
            && resolved.learners.is_some()
            && (persistence.checksum(cut.op) == Some(cut.checksum)
                || persistence.checkpoint_op() > cut.op)
        {
            ResolvedGroup::voter(&transition.target, view)
        } else {
            resolved
        }
    }

    pub(crate) fn requires_singleton_frontier(&self, node: u8, first_initialization: bool) -> bool {
        self.replica_count() == 1
            && !self.stages(node)
            && (!first_initialization
                || self.committed.epoch() != ConfigurationEpoch::STATIC
                || self
                    .transition
                    .is_some_and(|(transition, _)| transition.cut_committed))
    }
}

/// What a partition copy runs as, resolved from committed metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedGroup {
    /// The configuration that this copy votes in, or copies without a vote
    /// when `learners` is set: the committed one, or the target of the open
    /// move.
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
pub fn validate_recorded_group(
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

    pub(crate) fn missing_copy_needs_recovery(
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

/// The partition that a load recovers, and where: the config and storage dates
/// of this node, the partition and its committed metadata, its stats and topic
/// options, and the cluster and replica ids of this node.
pub struct PartitionLoad<'a> {
    pub config: &'a ServerConfig,
    pub dates: StorageDates,
    pub namespace: IggyNamespace,
    pub partition_stats: Arc<PartitionStats>,
    pub partition_metadata: &'a Partition,
    pub topic_runtime: PartitionRuntimeOptions,
    pub cluster_id: u128,
    pub self_replica_id: u8,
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
pub async fn load_partition_or_fence(
    load: PartitionLoad<'_>,
    placement: impl Into<GroupPlacement>,
    bus: Rc<IggyMessageBus>,
    partitions: &IggyPartitions<Rc<IggyMessageBus>, PingPongSuperblock>,
    store_view: Option<&StoreView>,
) -> Result<LoadedPartition, ServerError> {
    let placement: GroupPlacement = placement.into();
    let mut chain = ChainRecovery::Kept;
    let partition = Box::pin(load_or_fence(
        load, placement, bus, partitions, store_view, &mut chain,
    ))
    .await?;
    Ok((partition, chain))
}

async fn load_or_fence(
    load: PartitionLoad<'_>,
    placement: impl Into<GroupPlacement>,
    bus: Rc<IggyMessageBus>,
    partitions: &IggyPartitions<Rc<IggyMessageBus>, PingPongSuperblock>,
    store_view: Option<&StoreView>,
    chain: &mut ChainRecovery,
) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
    let scope = LoadScope {
        load,
        placement: placement.into(),
        partitions,
    };
    let PartitionLoad {
        config,
        dates,
        namespace,
        partition_metadata,
        topic_runtime,
        ..
    } = scope.load;
    let replica_count = scope.placement.replica_count();
    let created_revision = partition_metadata.created_revision;
    if scope.check_retirement_fence().await?.is_break() {
        return Ok(None);
    }
    if dates.revision == Some(STORAGE_REVISION_PENDING) {
        return Ok(None);
    }
    let initialization_dir = partition_initialization_path(&config.get_system_path(), namespace);
    let ControlFlow::Continue(initialization) =
        scope.read_initialization(&initialization_dir).await?
    else {
        return Ok(None);
    };
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_path = config.get_partition_path(stream_id, topic_id, namespace.partition_id());
    let prepares_dir = Path::new(&partition_path).join(format!("prepares-{created_revision}"));
    let ControlFlow::Continue(marker) = scope
        .read_marker(&partition_path, initialization.is_some())
        .await?
    else {
        return Ok(None);
    };
    if initialization.is_none()
        && (replica_count > 1 || !scope.placement.stages(scope.load.self_replica_id))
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
        return scope.rebuild_or_refuse_lost_copy(bus).await;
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
        if topic_runtime.topic.durability.is_persisted()
            || topic_runtime
                .topic
                .consumer_offset_durability
                .is_persisted()
        {
            persist_partition_hierarchy(&partition_path, &config.get_system_path()).await?;
        }
        record_created_revision(&partition_path, created_revision).await?;
    }
    let loaded = scope.load_rebuilding_chain(&bus, store_view, chain).await;
    // Heap-pinned: it holds the loaded partition across the awaits of a
    // refusal, which outgrows clippy's `large_futures` cap.
    Box::pin(scope.settle_load(
        loaded,
        [
            (&partition_path, marker),
            (&initialization_dir, initialization),
        ],
        &bus,
        chain,
    ))
    .await
}

/// One load of [`load_or_fence`]: the copy, its placement, and the registry
/// that tombstones or fences the copy.
struct LoadScope<'a> {
    load: PartitionLoad<'a>,
    placement: GroupPlacement,
    partitions: &'a IggyPartitions<Rc<IggyMessageBus>, PingPongSuperblock>,
}

impl LoadScope<'_> {
    /// The view to record for a tombstoned or fenced copy, see
    /// [`refused_partition_view`].
    async fn refusal_view(&self) -> Result<Option<u32>, ServerError> {
        let PartitionLoad {
            config,
            dates,
            namespace,
            partition_metadata,
            cluster_id,
            self_replica_id,
            ..
        } = self.load;
        refused_partition_view(
            config,
            namespace,
            partition_metadata,
            cluster_id,
            self_replica_id,
            dates.incarnation,
            self.placement,
        )
        .await
    }

    /// Tombstone the copy, and record the view to answer it at.
    async fn refuse(&self) -> Result<(), ServerError> {
        let namespace = self.load.namespace;
        let created_revision = self.load.partition_metadata.created_revision;
        let view = self.refusal_view().await?;
        self.partitions.refuse(namespace, created_revision);
        if let Some(view) = view {
            self.partitions
                .set_refused_view(namespace, created_revision, view);
        }
        Ok(())
    }

    /// Keep the copy offline under its durable retirement fence. A fence of
    /// a newer incarnation leaves the copy alone, a fence of this one fences
    /// it, and an unreadable fence tombstones it. `Break` when the copy does
    /// not load.
    async fn check_retirement_fence(&self) -> Result<ControlFlow<()>, ServerError> {
        let PartitionLoad {
            config,
            namespace,
            partition_metadata,
            ..
        } = self.load;
        let created_revision = partition_metadata.created_revision;
        match partition_retirement_fence(&config.get_system_path(), namespace).await {
            Ok(Some(recorded)) if recorded > created_revision => Ok(ControlFlow::Break(())),
            Ok(Some(recorded)) if recorded == created_revision => {
                warn!(
                    namespace_raw = namespace.inner(),
                    created_revision,
                    "partition remains offline under its durable retirement fence"
                );
                let view = self.refusal_view().await?;
                self.partitions.fence(namespace, created_revision);
                if let Some(view) = view {
                    self.partitions
                        .set_refused_view(namespace, created_revision, view);
                }
                Ok(ControlFlow::Break(()))
            }
            Err(ref error @ ServerError::PartitionRetirementFenceIo { ref source, .. })
                if source.kind() == std::io::ErrorKind::InvalidData =>
            {
                error!(%error, namespace_raw = namespace.inner(), "unreadable retirement fence; refusing partition");
                self.refuse().await?;
                Ok(ControlFlow::Break(()))
            }
            Err(error) => Err(error),
            Ok(_) => Ok(ControlFlow::Continue(())),
        }
    }

    /// The initialization record of this incarnation in `initialization_dir`.
    /// `Break` when the copy does not load: the record names a newer
    /// incarnation, or it is unreadable and the copy is tombstoned.
    async fn read_initialization(
        &self,
        initialization_dir: &str,
    ) -> Result<ControlFlow<(), Option<RevisionRecord>>, ServerError> {
        let PartitionLoad {
            namespace,
            partition_metadata,
            ..
        } = self.load;
        let created_revision = partition_metadata.created_revision;
        let initialization =
            partitions::read_revision_record(initialization_dir, partitions::CREATED_REVISION_FILE)
                .await;
        match initialization {
            Ok(Some(recorded)) if recorded.revision > created_revision => {
                Ok(ControlFlow::Break(()))
            }
            Err(source) if source.kind() == std::io::ErrorKind::InvalidData => {
                error!(%source, namespace_raw = namespace.inner(), "unreadable initialization record; refusing partition");
                self.refuse().await?;
                Ok(ControlFlow::Break(()))
            }
            Err(source) => Err(ServerError::PartitionCreatedRevisionIo {
                dir: PathBuf::from(initialization_dir),
                source,
            }),
            // Past here, only a record that this incarnation initialized here.
            Ok(recorded) => Ok(ControlFlow::Continue(
                recorded.filter(|recorded| recorded.revision == created_revision),
            )),
        }
    }

    /// The `created.revision` record in the directory of the copy at
    /// `partition_path`, read after an interrupted install backup is
    /// recovered. A record of an older incarnation deletes the directory and
    /// reads as none. `Break` when the copy does not load now: the directory
    /// belongs to a newer incarnation, or its record is unreadable and the
    /// copy is tombstoned.
    async fn read_marker(
        &self,
        partition_path: &str,
        initialized: bool,
    ) -> Result<ControlFlow<(), Option<RevisionRecord>>, ServerError> {
        let PartitionLoad {
            namespace,
            partition_metadata,
            ..
        } = self.load;
        let created_revision = partition_metadata.created_revision;
        let stream_id = namespace.stream_id();
        let topic_id = namespace.topic_id();
        partitions::install_backup::recover(Path::new(partition_path))
            .await
            .map_err(|source| ServerError::PartitionSuperblockIo {
                dir: PathBuf::from(partition_path),
                source,
            })?;
        let revision_io = |source| ServerError::PartitionCreatedRevisionIo {
            dir: PathBuf::from(partition_path),
            source,
        };
        let marker = partitions::read_revision_record(
            partition_path,
            partitions::CREATED_REVISION_FILE,
        )
        .await
        .and_then(|marker| {
            // Initialization is recorded only after the directory names the
            // same revision, so an older one here now is damage, and not the
            // leftover that the delete below is for.
            if initialized && marker.is_some_and(|marker| marker.revision < created_revision) {
                return Err(std::io::Error::new(
                    std::io::ErrorKind::InvalidData,
                    "created.revision names an older incarnation than the initialization record",
                ));
            }
            Ok(marker)
        });
        match marker {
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
                    partition_dir = partition_path,
                    recorded_revision = recorded.revision,
                    created_revision,
                    "deleting a partition directory left behind by a deleted incarnation"
                );
                partitions::delete_partitions_from_disk(
                    stream_id,
                    topic_id,
                    namespace.partition_id(),
                    self.partitions.config(),
                )
                .await?;
                Ok(ControlFlow::Continue(None))
            }
            // Local metadata trails the create that made this directory. Not a
            // tombstone: the reconciler retries once a commit moves metadata on.
            Ok(Some(recorded)) if recorded.revision > created_revision => {
                warn!(
                    stream_id,
                    topic_id,
                    partition_id = partition_metadata.id,
                    partition_dir = partition_path,
                    recorded_revision = recorded.revision,
                    created_revision,
                    "partition directory belongs to a newer incarnation than local metadata; \
                     deferring its load"
                );
                Ok(ControlFlow::Break(()))
            }
            Ok(Some(recorded)) => Ok(ControlFlow::Continue(Some(recorded))),
            Ok(None) => {
                self.warn_unmarked_directory(partition_path)
                    .await
                    .map_err(revision_io)?;
                Ok(ControlFlow::Continue(None))
            }
            // Same policy as an undecodable superblock: one group goes dark, the
            // node stays up, and every byte stays where it is.
            Err(source) if source.kind() == std::io::ErrorKind::InvalidData => {
                error!(
                    stream_id,
                    topic_id,
                    partition_id = partition_metadata.id,
                    partition_dir = partition_path,
                    %source,
                    "cannot tell which incarnation this partition directory belongs to; \
                     tombstoning the partition instead of serving it"
                );
                self.refuse().await?;
                Ok(ControlFlow::Break(()))
            }
            Err(source) => Err(revision_io(source)),
        }
    }

    /// Warn that the load adopts the files in the directory at
    /// `partition_path`, which holds no `created.revision`.
    async fn warn_unmarked_directory(&self, partition_path: &str) -> std::io::Result<()> {
        let PartitionLoad {
            namespace,
            partition_metadata,
            ..
        } = self.load;
        let created_revision = partition_metadata.created_revision;
        let stream_id = namespace.stream_id();
        let topic_id = namespace.topic_id();
        let path = partition_path.to_owned();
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
                partition_dir = partition_path,
                created_revision,
                "adopting a nonempty partition directory without created.revision; \
                 if this namespace was deleted and recreated, delete and recreate it again \
                 only if its messages can be discarded; see core/server/README.md"
            ),
            Ok(false) => {}
            Err(source) if source.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => return Err(source),
        }
        Ok(())
    }

    /// Build the copy fresh, see [`build_partition_fresh`].
    async fn build_fresh(
        &self,
        bus: Rc<IggyMessageBus>,
    ) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
        let PartitionLoad {
            config,
            dates,
            namespace,
            partition_metadata,
            topic_runtime,
            cluster_id,
            self_replica_id,
            ..
        } = self.load;
        Box::pin(build_partition_fresh(
            config,
            dates,
            self.partitions.config(),
            FreshPartition {
                namespace,
                stats: Arc::clone(&self.load.partition_stats),
                created_revision: partition_metadata.created_revision,
                created_op: partition_metadata.created_op,
                created_at_us: partition_metadata.created_at.as_micros(),
                runtime_options: topic_runtime,
                cluster_id,
                self_replica_id,
            },
            self.placement,
            partition_metadata.created_view,
            bus,
        ))
        .await
        .map(Some)
    }

    /// Rebuild fresh the copy of a wider group that lost its history with
    /// its storage. A sole copy has no member to restore it from, so it is
    /// tombstoned.
    async fn rebuild_or_refuse_lost_copy(
        &self,
        bus: Rc<IggyMessageBus>,
    ) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
        let namespace = self.load.namespace;
        let created_revision = self.load.partition_metadata.created_revision;
        if self.placement.replica_count() > 1 {
            return self.build_fresh(bus).await;
        }
        error!(
            namespace_raw = namespace.inner(),
            created_revision,
            "this node alone stores the partition, and its storage began after the \
             partition was created without any record of it: refusing to serve it from \
             offset 0; delete and recreate the topic to accept the loss"
        );
        self.refuse().await?;
        Ok(None)
    }

    /// Load the copy, and once more without `store_view` after the load
    /// rebuilt its lost chain from the store.
    async fn load_rebuilding_chain(
        &self,
        bus: &Rc<IggyMessageBus>,
        store_view: Option<&StoreView>,
        chain: &mut ChainRecovery,
    ) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
        let PartitionLoad {
            config,
            dates,
            namespace,
            partition_metadata,
            topic_runtime,
            cluster_id,
            self_replica_id,
            ..
        } = self.load;
        // Heap-pinned: the loader's and the rebuilder's futures side by side
        // outgrow clippy's `large_futures` cap, and this runs once per partition.
        match Box::pin(load_partition(
            PartitionLoad {
                config,
                dates,
                namespace,
                partition_stats: Arc::clone(&self.load.partition_stats),
                partition_metadata,
                topic_runtime,
                cluster_id,
                self_replica_id,
            },
            self.partitions.config(),
            self.placement,
            Rc::clone(bus),
            store_view,
        ))
        .await
        {
            // Once, and without the view: the chain is on disk now, and recovery
            // checks it by the rules of any other chain.
            Err(ServerError::PartitionChainRebuilt { .. }) => {
                *chain = ChainRecovery::Rebuilt;
                Box::pin(load_partition(
                    PartitionLoad {
                        config,
                        dates,
                        namespace,
                        partition_stats: Arc::clone(&self.load.partition_stats),
                        partition_metadata,
                        topic_runtime,
                        cluster_id,
                        self_replica_id,
                    },
                    self.partitions.config(),
                    self.placement,
                    Rc::clone(bus),
                    None,
                ))
                .await
            }
            loaded => loaded,
        }
    }

    /// The copy after its load: the loaded partition, with a checksum put on
    /// each record of `records` that has none, or what a failed load leaves
    /// of the copy. A refused chain fences and rebuilds or tombstones it, see
    /// [`Self::rebuild_refused_chain`], and an untrustworthy history mark or
    /// consensus state tombstones it.
    async fn settle_load(
        &self,
        loaded: Result<IggyPartition<Rc<IggyMessageBus>>, ServerError>,
        records: [(&str, Option<RevisionRecord>); 2],
        bus: &Rc<IggyMessageBus>,
        chain: &mut ChainRecovery,
    ) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
        let PartitionLoad {
            namespace,
            partition_metadata,
            ..
        } = self.load;
        let created_revision = partition_metadata.created_revision;
        let stream_id = namespace.stream_id();
        let topic_id = namespace.topic_id();
        let replica_count = self.placement.replica_count();
        match loaded {
            Ok(partition) => {
                // Its files loaded as the committed incarnation, so the records that
                // name it hold the right revision to put a checksum on.
                for (directory, record) in records {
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
            })) => self.rebuild_refused_chain(dir, reason, bus, chain).await,
            // No guess about a damaged history mark is safe. One lets a copy that
            // lost its history acknowledge, the other lets its group start empty.
            Err(
                ref error @ (ServerError::PartitionCreatedRevisionIo { ref source, .. }
                | ServerError::PartitionHistoryIo { ref source, .. }),
            ) if source.kind() == std::io::ErrorKind::InvalidData => {
                error!(%error, %source, namespace_raw = namespace.inner(), "unreadable history mark, refusing partition");
                self.load.partition_stats.zero_out_all();
                self.refuse().await?;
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
                self.load.partition_stats.zero_out_all();
                self.refuse().await?;
                Ok(None)
            }
            Err(ServerError::PartitionSuperblockIo { dir, source })
                if is_descriptor_exhaustion(&source) =>
            {
                Err(ServerError::PartitionSuperblockIo { dir, source })
            }
            Err(error @ ServerError::PartitionSuperblockIo { .. }) if replica_count == 1 => {
                error!(%error, stream_id, topic_id, partition_id = partition_metadata.id, "Cannot read singleton partition superblock, tombstoning partition");
                self.load.partition_stats.zero_out_all();
                self.refuse().await?;
                Ok(None)
            }
            Err(error) => Err(error),
        }
    }

    /// Fence the refused segment chain in `dir` aside and rebuild the copy
    /// fresh, when a peer can restore its data or the chain holds no
    /// recoverable byte. Otherwise, or when the fence fails, tombstone the
    /// copy and leave its files in place.
    async fn rebuild_refused_chain(
        &self,
        dir: PathBuf,
        reason: PartitionRecoveryRefusal,
        bus: &Rc<IggyMessageBus>,
        chain: &mut ChainRecovery,
    ) -> Result<Option<IggyPartition<Rc<IggyMessageBus>>>, ServerError> {
        let PartitionLoad {
            namespace,
            partition_metadata,
            ..
        } = self.load;
        let stream_id = namespace.stream_id();
        let topic_id = namespace.topic_id();
        let replica_count = self.placement.replica_count();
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
        self.load.partition_stats.zero_out_all();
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
            self.refuse().await?;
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
                self.refuse().await?;
                return Ok(None);
            }
        }
        self.build_fresh(Rc::clone(bus)).await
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
    storage: Option<StorageIncarnation>,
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
            storage,
            &placement,
        )
        .is_ok()
    {
        return Ok(Some(state.view.max(view_floor)));
    }
    Ok(Some(view_floor))
}

async fn load_partition(
    load: PartitionLoad<'_>,
    partitions_config: &PartitionsConfig,
    placement: impl Into<GroupPlacement>,
    bus: Rc<IggyMessageBus>,
    store_view: Option<&StoreView>,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    let started = Instant::now();
    let config = load.config;
    let namespace = load.namespace;
    let revision = load.partition_metadata.created_revision;
    let placement: GroupPlacement = placement.into();
    let replica_count = placement.replica_count();
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_id = namespace.partition_id();
    let first_initialization = partition_needs_initialization(config, namespace, revision).await?;
    let partition_dir = config.get_partition_path(stream_id, topic_id, partition_id);
    let wal_directory = Path::new(&partition_dir).join(format!("prepares-{revision}"));
    let unbuilt_learner = check_loaded_history(
        &load,
        partitions_config,
        &placement,
        &partition_dir,
        &wal_directory,
        first_initialization,
    )
    .await?;
    let (consensus, superblock, recovered_state, recovered) = load_consensus(
        &load,
        &placement,
        &partition_dir,
        &wal_directory,
        first_initialization,
        unbuilt_learner,
        bus,
    )
    .await?;
    let opened = Instant::now();

    // No prepare-timestamp floor is restored here: the partition consensus
    // journal is non-durable today, so there is no persisted head to observe
    // (unlike `restore_metadata_consensus`, which observes its restored head).
    // When PartitionJournal becomes durable (the milestone named in the
    // multi-shard wiring commit body), observe the restored head and the max
    // recovered message timestamp here, or an NTP rewind across a restart could
    // regress persisted `base_timestamp`.

    let history_published = !first_initialization
        && recovered.persistence.0.recovered_frontier()
        && (!unbuilt_learner || recovered.persistence.0.head() != 0);
    // A retry of a failed first build finds that build's frontier and waits for
    // every other member like a restart, so one absent member stalls the group.
    // Accepted: the case is rare, and no in-process record says who wrote it.
    let prior_life = copy_has_prior_life(
        first_initialization,
        recovered_state.is_some(),
        recovered.persistence.0.recovered_frontier(),
    );
    let mut partition = new_loaded_partition(
        &load,
        consensus,
        superblock,
        recovered_state.as_ref(),
        partition_dir.clone(),
    )?;
    restore_loaded_checkpoint(
        &mut partition,
        &placement,
        load.self_replica_id,
        recovered.persistence.0.checkpoint_op(),
    )
    .await
    .map_err(|source| prepare_wal_error(&partition_dir, namespace, &wal_directory, source))?;
    let (lost_chain, persistence) = recover_loaded_log(
        &mut partition,
        &load,
        partitions_config,
        &partition_dir,
        recovered_state.as_ref(),
        recovered,
        history_published,
    )
    .await?;
    let log_loaded = Instant::now();

    open_partition_persistence(&mut partition, config, Some(persistence)).await?;
    let replayed = Instant::now();
    if unbuilt_learner {
        partition.consensus().set_recovery_election_allowed(false);
    }
    if let Some(lost) = lost_chain {
        settle_lost_chain(&partition, &partition_dir, &lost, store_view).await?;
    }
    finish_loaded_copy(&load, &mut partition, partitions_config, replica_count).await?;
    partition.fence_restarted_copy(prior_life);
    trace!(
        target: "iggy.recovery",
        namespace_raw = namespace.inner(),
        open_us = (opened - started).as_micros(),
        log_us = (log_loaded - opened).as_micros(),
        persistence_us = (replayed - log_loaded).as_micros(),
        finish_us = replayed.elapsed().as_micros(),
        "Loaded partition from disk"
    );
    Ok(partition)
}

async fn finish_loaded_copy(
    load: &PartitionLoad<'_>,
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    partitions_config: &PartitionsConfig,
    replica_count: u8,
) -> Result<(), ServerError> {
    let namespace = load.namespace;
    ensure_initial_segment(partition, partitions_config, namespace, true, None).await?;
    if replica_count == 1 && !partition.durability().is_persisted() {
        partition
            .reanchor_to_offset_frontier(partitions_config)
            .await
            .map_err(reanchor_load_error)?;
    }
    // The ceiling must see replayed data and the re-anchored reservation.
    clamp_consumer_offsets(partition, namespace)
        .await
        .inspect_err(|_| partition.stats.zero_out_all())?;
    let revision = load.partition_metadata.created_revision;
    record_partition_initialization(load.config, namespace, revision)
        .await
        .inspect_err(|_| partition.stats.zero_out_all())
}

fn reanchor_load_error(error: PartitionRecoveryError) -> ServerError {
    if let PartitionRecoveryError::Iggy(error) = error {
        ServerError::Iggy(Box::new(error))
    } else {
        ServerError::PartitionRecovery(error)
    }
}

async fn restore_loaded_checkpoint(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    placement: &GroupPlacement,
    node: u8,
    checkpoint_op: u64,
) -> std::io::Result<()> {
    partition.restore_retry_checkpoint(checkpoint_op).await?;
    if let Some(cut) = placement.singleton_cut
        && let Some((transition, _)) = placement.transition
        && transition.target.members().member(node).is_some()
        && checkpoint_op > cut.op
        && !partition
            .handover()
            .is_some_and(|handover| cut.confirmed_by(handover, &transition.target))
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "singleton checkpoint does not confirm the committed partition move",
        ));
    }
    Ok(())
}

async fn check_loaded_history(
    load: &PartitionLoad<'_>,
    partitions_config: &PartitionsConfig,
    placement: &GroupPlacement,
    partition_dir: &str,
    wal_directory: &Path,
    first_initialization: bool,
) -> Result<bool, ServerError> {
    let namespace = load.namespace;
    let unbuilt_learner = if placement.stages(load.self_replica_id) {
        let head = journal::PartitionPrepareJournal::published_head(wal_directory)
            .await
            .map_err(|source| ServerError::PartitionPrepareWalIo {
                dir: wal_directory.to_path_buf(),
                source,
            })?;
        head.is_none_or(|op| op == 0)
            && mark_history_pending(
                load.config,
                namespace,
                load.partition_metadata.created_revision,
                head.is_none(),
            )
            .await?
    } else {
        false
    };
    // Before the prepare WAL opens and recreates the `.log` its frontier ends
    // in: the refusal holds only while no `.log` stands in the directory, and
    // the store may extend a local log backwards but never stands in for one.
    if keeps_chain(load.topic_runtime.topic)
        && !first_initialization
        && !unbuilt_learner
        && holds_neither_chain_nor_log(partitions_config, namespace).await?
    {
        let local = LocalFront {
            front: None,
            watermark: load.partition_metadata.delete_watermark(),
            floor: None,
            stems_without_log: &[],
        };
        if let ChainLoss::Refuse(lost) = chain_loss(&local) {
            return Err(chain_lost(partition_dir, namespace, lost));
        }
    }
    Ok(unbuilt_learner)
}

type RecoveredPersistence = (
    Rc<PartitionPersistence>,
    Vec<server_common::Message<iggy_binary_protocol::PrepareHeader>>,
);

struct RecoveredPartitionWal {
    persistence: RecoveredPersistence,
    evidence: WalRecoveryEvidence,
}

/// Open the superblock of a copy that loads from its directory, judge the
/// group record in it, and build the consensus of the copy from both.
async fn load_consensus(
    load: &PartitionLoad<'_>,
    placement: &GroupPlacement,
    partition_dir: &str,
    wal_directory: &Path,
    first_initialization: bool,
    unbuilt_learner: bool,
    bus: Rc<IggyMessageBus>,
) -> Result<
    (
        VsrConsensus<Rc<IggyMessageBus>>,
        Rc<PingPongSuperblock>,
        Option<VsrState>,
        RecoveredPartitionWal,
    ),
    ServerError,
> {
    let PartitionLoad {
        config,
        dates,
        namespace,
        partition_metadata,
        cluster_id,
        self_replica_id,
        ..
    } = *load;
    let replica_count = placement.replica_count();
    // (view, log_view) come from the group's durable superblock when present;
    // a present but unverifiable record already refused boot inside
    // `open_partition_superblock`.
    let (superblock, recovered_state, resolved) = open_recorded_group(
        partition_dir,
        ReplicaIdentity {
            cluster: cluster_id,
            replica_id: self_replica_id,
            replica_count,
        },
        partition_metadata.created_view,
        namespace,
        partition_metadata.created_revision,
        dates.incarnation,
        placement,
    )
    .await?;
    let recovered = recover_prepare_wal(
        load,
        placement,
        first_initialization,
        partition_dir,
        wal_directory,
        recovered_state.as_ref(),
    )
    .await?;
    let resolved = placement.recover_group(resolved, &recovered.persistence.0);
    let staging_learner = resolved.learners.is_some();
    let view_floor = resolved.view_floor;

    // WAL replay can restore local prepares, but a clustered replica still needs to learn the current view.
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
    consensus.set_recovery_election_allowed(first_initialization && !staging_learner);
    let pending = (replica_count > 1 || staging_learner)
        && (unbuilt_learner
            || history_record_pending(config, namespace, partition_metadata.created_revision)
                .await?);
    consensus.set_copy_history(consensus::CopyHistory::from_storage(
        !pending,
        !staging_learner
            && dates.copy_predates_disk(
                partition_metadata.created_op,
                partition_metadata.created_at.as_micros(),
            ),
    ));
    Ok((consensus, superblock, recovered_state, recovered))
}

/// Open the prepare WAL of a loaded copy in `wal_directory`, once a
/// singleton proved that it holds its frontier, and a member of a wider
/// group fenced the history that it misses.
async fn recover_prepare_wal(
    load: &PartitionLoad<'_>,
    placement: &GroupPlacement,
    first_initialization: bool,
    partition_dir: &str,
    wal_directory: &Path,
    recovered_state: Option<&VsrState>,
) -> Result<RecoveredPartitionWal, ServerError> {
    let PartitionLoad {
        config,
        namespace,
        partition_metadata,
        topic_runtime: runtime_options,
        ..
    } = *load;
    let wal_error =
        |source: std::io::Error| prepare_wal_error(partition_dir, namespace, wal_directory, source);
    let directory = wal_directory.to_path_buf();
    let evidence = WalRecoveryEvidence::read(
        partition_dir,
        namespace,
        partition_metadata.created_revision,
        recovered_state.map_or(0, |state| state.offset_frontier),
        config.partition.disk_io,
    )
    .await?;
    if placement.requires_singleton_frontier(load.self_replica_id, first_initialization)
        && !journal::PartitionPrepareJournal::has_published_frontier(&directory)
            .await
            .map_err(wal_error)?
    {
        return Err(wal_error(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "existing singleton partition is missing its prepare WAL frontier",
        )));
    }
    if placement.replica_count() > 1 && !first_initialization {
        PartitionPersistence::fence_missing_history(
            &directory,
            partition_metadata.created_revision,
        )
        .await
        .map_err(wal_error)?;
    }
    let (persistence, prepares) = PartitionPersistence::open_with_recovery_chain(
        &directory,
        namespace.inner(),
        partition_metadata.created_revision,
        partitions::WalStorage::new(config.partition.disk_io),
        config.partition.wal_bytes_max.as_bytes_u64(),
        runtime_options
            .topic
            .preallocate_segments
            .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS),
        Some(&evidence),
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
    Ok(RecoveredPartitionWal {
        persistence: (persistence, prepares),
        evidence,
    })
}

/// Boot can quarantine a replica with missing or malformed WAL history.
/// A filesystem error leaves the files in place for another attempt.
#[must_use]
pub const fn prepare_history_missing(kind: std::io::ErrorKind) -> bool {
    matches!(
        kind,
        std::io::ErrorKind::InvalidData
            | std::io::ErrorKind::UnexpectedEof
            | std::io::ErrorKind::NotFound
    )
}

/// The error of the prepare WAL in `wal_directory` that failed with
/// `source`: a refusal of the recovery when the WAL holds bad or missing
/// data, an I/O error otherwise.
fn prepare_wal_error(
    partition_dir: &str,
    namespace: IggyNamespace,
    wal_directory: &Path,
    source: std::io::Error,
) -> ServerError {
    if prepare_history_missing(source.kind()) {
        ServerError::PartitionRecovery(PartitionRecoveryError::Refused {
            dir: PathBuf::from(partition_dir),
            stream_id: namespace.stream_id(),
            topic_id: namespace.topic_id(),
            partition_id: namespace.partition_id(),
            reason: PartitionRecoveryRefusal::PrepareWal {
                directory: wal_directory.to_path_buf(),
                source,
            },
        })
    } else {
        ServerError::PartitionPrepareWalIo {
            dir: wal_directory.to_path_buf(),
            source,
        }
    }
}

/// The partition of a loaded copy around `consensus`, with its state
/// machines, its topic options, its superblock and its configuration.
fn new_loaded_partition(
    load: &PartitionLoad<'_>,
    consensus: VsrConsensus<Rc<IggyMessageBus>>,
    superblock: Rc<PingPongSuperblock>,
    recovered_state: Option<&VsrState>,
    partition_dir: String,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    let PartitionLoad {
        config,
        namespace,
        partition_metadata,
        topic_runtime: runtime_options,
        ..
    } = *load;
    let mut partition = IggyPartition::new(load.partition_stats.clone(), consensus);
    partition.set_disk_io(config.partition.disk_io);
    partition
        .register_builtin_state_machines()
        .map_err(ServerError::PartitionStateMachines)?;
    partition.set_runtime_options(runtime_options);
    // The chain file comes with the partition of a tiered topic, and a chain
    // that a crash left short of a record is completed here.
    if runtime_options.topic.tiered_storage {
        partition.enable_tiering(partitions::object_prefix(
            namespace,
            partition_metadata.created_revision,
        ));
    }
    partition.set_superblock(superblock, recovered_state);
    configure_partition(
        &mut partition,
        config,
        partition_dir,
        partition_metadata.created_revision,
    );
    Ok(partition)
}

/// Recover the segments, the offsets and the consumer offsets of a loaded
/// copy into `partition`. Returns what the load knows of the chain when the
/// topic keeps one and the copy found none, see [`LostChain`].
async fn recover_loaded_log(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    load: &PartitionLoad<'_>,
    partitions_config: &PartitionsConfig,
    partition_dir: &str,
    recovered_state: Option<&VsrState>,
    RecoveredPartitionWal {
        mut persistence,
        evidence,
    }: RecoveredPartitionWal,
    history_published: bool,
) -> Result<(Option<LostChain>, RecoveredPersistence), ServerError> {
    let PartitionLoad {
        namespace,
        partition_metadata,
        topic_runtime: runtime_options,
        ..
    } = *load;
    let recovered = load_wal_segments(
        partitions_config,
        namespace,
        runtime_options.topic,
        &load.partition_stats,
        Rc::get_mut(&mut persistence.0).ok_or(IggyError::CannotReadFile)?,
        evidence,
        (partition.consensus().replica_count() > 1).then_some(persistence.1.as_slice()),
    )
    .await
    .inspect_err(|source| {
        error!(
            stream_id = namespace.stream_id(),
            topic_id = namespace.topic_id(),
            partition_id = namespace.partition_id(),
            error = %source,
            "failed to load partition log during server bootstrap"
        );
    })?;
    let segment_checkpoint = persistence.0.segment_checkpoint();
    // Only a directory this incarnation initialized and wrote history to:
    // the store may extend a local log backwards, and never stands in for one.
    let lost_chain =
        (keeps_chain(runtime_options.topic) && recovered.chain.is_none() && history_published)
            .then(|| LostChain {
                front: recovered
                    .segments
                    .first()
                    .map(|recovered| recovered.segment.start_offset),
                stems_without_log: recovered.stems_without_log.clone(),
                watermark: partition_metadata.delete_watermark(),
                checkpoint_start: segment_checkpoint.map(|checkpoint| checkpoint.start_offset),
                namespace,
                prefix: partitions::object_prefix(namespace, partition_metadata.created_revision),
            });
    hydrate_partition_log(
        partition,
        partition_dir,
        namespace.stream_id(),
        namespace.topic_id(),
        namespace.partition_id(),
        recovered,
    )
    .await?;

    partition.created_at = partition_metadata.created_at;
    let committed_checkpoint = committed_segment_checkpoint(&persistence.0, recovered_state);
    restore_partition_offsets(partition, recovered_state, committed_checkpoint);

    recover_consumer_offsets(partition, partitions_config, namespace).await?;
    if !partition.log.has_segments() {
        ensure_initial_segment(
            partition,
            partitions_config,
            namespace,
            segment_checkpoint.is_some(),
            segment_checkpoint.map(|checkpoint| checkpoint.next_offset),
        )
        .await?;
    }
    Ok((lost_chain, persistence))
}

/// A reservation names the WAL append position, not a committed message.
pub fn committed_segment_checkpoint<S: DurableStorage>(
    persistence: &PartitionPersistence<S>,
    recovered_state: Option<&VsrState>,
) -> Option<SegmentPosition> {
    persistence.segment_checkpoint().filter(|checkpoint| {
        // An unmarked genesis cursor can also be a reservation. A real roll has a nonzero op.
        let legacy_reservation = persistence.checkpoint_op() == 0
            && checkpoint.length == 0
            && recovered_state.is_some_and(|state| {
                state.offset_frontier < checkpoint.next_offset
                    && checkpoint.next_offset <= state.offset_reserved
            });
        !persistence.recovered_checkpoint_is_reserved() && !legacy_reservation
    })
}

/// Refuse a loaded copy whose chain is lost, or rebuild the chain from the
/// store and fail the load with [`ServerError::PartitionChainRebuilt`], so
/// that the caller loads the copy again. See [`LostChain::decide`].
async fn settle_lost_chain(
    partition: &IggyPartition<Rc<IggyMessageBus>>,
    partition_dir: &str,
    lost: &LostChain,
    store_view: Option<&StoreView>,
) -> Result<(), ServerError> {
    // The floor is known only now: advances the WAL holds past its
    // checkpoint count, as a replica may have evicted on them.
    let floor = partition.recovered_tiered_floor();
    match lost.decide(floor) {
        ChainLoss::Fresh => Ok(()),
        ChainLoss::Refuse(refusal) => {
            partition.stats.zero_out_all();
            Err(chain_lost(partition_dir, lost.namespace, refusal))
        }
        ChainLoss::Rebuild => {
            let rebuilt =
                rebuild_lost_chain(partition, partition_dir, lost, floor, store_view).await;
            partition.stats.zero_out_all();
            rebuilt?;
            Err(ServerError::PartitionChainRebuilt {
                stream_id: lost.namespace.stream_id(),
                topic_id: lost.namespace.topic_id(),
                partition_id: lost.namespace.partition_id(),
            })
        }
    }
}

/// Whether the partitions of a topic with `runtime_options` keep a chain file
/// that lists their evicted segments. A partition that keeps the long-term
/// log keeps that instead.
pub const fn keeps_chain(runtime_options: TopicRuntimeOptions) -> bool {
    runtime_options.tiered_storage && !runtime_options.keeps_long_term_log()
}

/// What a load knows of a tiered partition that found no chain file.
struct LostChain {
    /// The first offset of the first `.log` segment loading found.
    front: Option<u64>,
    stems_without_log: Vec<u64>,
    watermark: Option<u64>,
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
    let view_request = StoreViewRequest {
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
    let Some(view) = store_view.filter(|view| view.request == view_request) else {
        return Err(missing(view_request));
    };
    let anchors = read_anchors(partition_dir, &lost.stems_without_log, front).await?;
    let front_gap_start = read_front_gap_start(partition, partition_dir).await?;
    let rebuilt = match rebuild_front(
        view,
        &RebuildInput {
            local,
            created_revision: lost.prefix.created_revision,
            anchors: &anchors,
            local_sealed: &local_sealed,
            checkpoint_start: lost.checkpoint_start,
            front_gap_start,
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
            return Err(missing(view_request));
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
pub async fn read_anchors(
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

/// Where the gap before the first local segment of `partition` starts, as
/// its first batch records it, when recovery found the segment marked.
async fn read_front_gap_start(
    partition: &IggyPartition<Rc<IggyMessageBus>>,
    partition_dir: &str,
) -> Result<Option<u64>, ServerError> {
    let (Some(segment), Some(storage)) = (
        partition.log.segments().first(),
        partition.log.storages().first(),
    ) else {
        return Ok(None);
    };
    let (Some(messages_path), _) = storage.segment_and_index_paths() else {
        return Ok(None);
    };
    if !segment.starts_after_gap {
        return Ok(None);
    }
    read_gap_start(&messages_path, segment, partition.disk_io())
        .await
        .map_err(|source| ServerError::PartitionChainRebuildIo {
            dir: PathBuf::from(partition_dir),
            source,
        })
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
    committed_checkpoint: Option<SegmentPosition>,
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
        committed_checkpoint.and_then(|checkpoint| checkpoint.next_offset.checked_sub(1));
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

/// The partition that a fresh build creates: its namespace and stats, the
/// revision, op and time of its creation, its topic options, and the cluster
/// and replica ids of this node.
pub struct FreshPartition {
    pub namespace: IggyNamespace,
    pub stats: Arc<PartitionStats>,
    pub created_revision: u64,
    pub created_op: u64,
    pub created_at_us: u64,
    pub runtime_options: PartitionRuntimeOptions,
    pub cluster_id: u128,
    pub self_replica_id: u8,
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
pub async fn build_partition_fresh(
    config: &ServerConfig,
    dates: StorageDates,
    partitions_config: &PartitionsConfig,
    fresh: FreshPartition,
    placement: impl Into<GroupPlacement>,
    created_view: u32,
    bus: Rc<IggyMessageBus>,
) -> Result<IggyPartition<Rc<IggyMessageBus>>, ServerError> {
    let placement: GroupPlacement = placement.into();
    let replica_count = placement.replica_count();
    let history = fresh_history(config, dates, &fresh, &placement).await?;
    let FreshPartition {
        namespace,
        stats,
        created_revision,
        runtime_options,
        cluster_id,
        self_replica_id,
        ..
    } = fresh;
    let partition_dir = create_fresh_directory(
        config,
        partitions_config,
        namespace,
        created_revision,
        runtime_options.topic,
        placement.requires_singleton_frontier(self_replica_id, history.first_initialization),
    )
    .await?;

    // The hierarchy create above guarantees the directory exists; recover this
    // group's durable (view, log_view) before choosing how to join, so a
    // restart materialization resumes from the view it last recorded instead
    // of re-entering an older one.
    let (superblock, recovered_state, resolved) = open_recorded_group(
        &partition_dir,
        ReplicaIdentity {
            cluster: cluster_id,
            replica_id: self_replica_id,
            replica_count,
        },
        created_view,
        namespace,
        created_revision,
        dates.incarnation,
        &placement,
    )
    .await?;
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
    } = fresh_group_start(history.restarted, durable_view, created_view);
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
    partition.set_disk_io(config.partition.disk_io);
    partition
        .register_builtin_state_machines()
        .map_err(ServerError::PartitionStateMachines)?;
    partition
        .consensus()
        .set_recovery_election_allowed(history.first_initialization && !history.awaits_history);
    partition.set_runtime_options(runtime_options);
    // The chain file comes with the partition of a tiered topic, and a chain
    // that a crash left short of a record is completed here.
    if runtime_options.topic.tiered_storage {
        partition.enable_tiering(partitions::object_prefix(namespace, created_revision));
    }
    partition.set_superblock(superblock, recovered_state.as_ref());
    configure_partition(&mut partition, config, partition_dir, created_revision);
    partition.created_at = IggyTimestamp::now();
    partition.offset.store(0, Ordering::Release);
    partition.dirty_offset.store(0, Ordering::Relaxed);
    partition.set_offset_space_used(false);
    debug_assert!(
        !partition.log.has_segments(),
        "fresh partition must not carry recovered segments"
    );

    finish_fresh_partition(
        &mut partition,
        config,
        partitions_config,
        namespace,
        created_revision,
        recovered_state.as_ref(),
        &history,
    )
    .await?;
    Ok(partition)
}

/// How a fresh copy joins the history of its group, see [`fresh_history`].
struct FreshHistory {
    /// No initialization record of this incarnation is on the disk.
    first_initialization: bool,
    /// The copy waits for a member that holds the group's history.
    awaits_history: bool,
    /// What the copy holds of the group's history: none while the
    /// missing-copy mark is on the disk.
    copy_history: consensus::CopyHistory,
    /// A copy of a wider group that served it before, or waits for its
    /// history: it probes before it counts toward quorums.
    restarted: bool,
}

/// Refuse a fresh build of a copy that its retirement fence forbids, or
/// that a sole member lost with its storage. Otherwise decide whether the
/// copy waits for a member that holds the group's history, and mark the
/// copy missing on the disk while it does.
async fn fresh_history(
    config: &ServerConfig,
    dates: StorageDates,
    fresh: &FreshPartition,
    placement: &GroupPlacement,
) -> Result<FreshHistory, ServerError> {
    let FreshPartition {
        namespace,
        created_revision,
        created_op,
        created_at_us,
        self_replica_id,
        ..
    } = *fresh;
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
    let staging_learner = placement.stages(self_replica_id);
    let first_initialization =
        partition_needs_initialization(config, namespace, created_revision).await?;
    // The initialization record went with the storage, so this build cannot be
    // told from a first one. A sole member would restart the log at offset 0.
    // An incoming staging learner receives its state via transfer from the
    // current owner, so it has not lost a copy even on a newer disk.
    let lost_with_storage = !staging_learner
        && first_initialization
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
    // A first copy of a group past epoch 0, or a staging learner returning to
    // a previously released slot, joins history the group already committed, so
    // it waits for a member that holds it like a lost copy does.
    let joins_history = staging_learner
        || (first_initialization && placement.committed.epoch() != ConfigurationEpoch::STATIC);
    let awaits_history = lost_with_storage || joins_history;
    let history_pending =
        mark_history_pending(config, namespace, created_revision, awaits_history).await?;
    let history_gone =
        history_pending && !staging_learner && dates.copy_predates_disk(created_op, created_at_us);
    let restarted = replica_count > 1 && (!first_initialization || awaits_history);
    Ok(FreshHistory {
        first_initialization,
        awaits_history,
        copy_history: consensus::CopyHistory::from_storage(!history_pending, history_gone),
        restarted,
    })
}

/// Create the directory hierarchy of a fresh copy and fence its incarnation
/// in it, once a restarted singleton (`singleton_restart`) proved that it
/// still holds its prepare WAL frontier. Returns the partition directory.
async fn create_fresh_directory(
    config: &ServerConfig,
    partitions_config: &PartitionsConfig,
    namespace: IggyNamespace,
    created_revision: u64,
    runtime_options: TopicRuntimeOptions,
    singleton_restart: bool,
) -> Result<String, ServerError> {
    let stream_id = namespace.stream_id();
    let topic_id = namespace.topic_id();
    let partition_id = namespace.partition_id();
    let partition_dir = config.get_partition_path(stream_id, topic_id, partition_id);
    if singleton_restart {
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
    Ok(partition_dir)
}

/// The last steps of [`build_partition_fresh`]: the offset frontier, the
/// consumer offsets and the initial segment, the first offset-reservation
/// claim, the persistence, the clamp of the consumer offsets, the history of
/// the copy and its initialization record.
async fn finish_fresh_partition(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    partitions_config: &PartitionsConfig,
    namespace: IggyNamespace,
    created_revision: u64,
    recovered_state: Option<&VsrState>,
    history: &FreshHistory,
) -> Result<(), ServerError> {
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
    partition.restore_offset_frontier(recovered_state);

    recover_consumer_offsets(partition, partitions_config, namespace).await?;
    ensure_initial_segment(partition, partitions_config, namespace, false, None).await?;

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
            stream_id: namespace.stream_id(),
            topic_id: namespace.topic_id(),
            partition_id: namespace.partition_id(),
            namespace_raw: namespace.inner(),
        });
    }

    open_partition_persistence(partition, config, None).await?;
    // A rebuilt single-replica partition keeps its prepare WAL, and the replay above restores
    // its data. The clamp is durable, so it must not run below that data.
    if let Err(error) = clamp_consumer_offsets(partition, namespace).await {
        partition.stats.zero_out_all();
        return Err(error.into());
    }
    partition.consensus().set_copy_history(history.copy_history);
    if let Err(error) = record_partition_initialization(config, namespace, created_revision).await {
        partition.stats.zero_out_all();
        return Err(error);
    }
    partition.fence_restarted_copy(history.restarted);
    Ok(())
}

/// Open the superblock of the copy in `partition_dir`, see
/// [`open_partition_superblock`], and judge the group record it holds, see
/// [`validate_recorded_group`].
async fn open_recorded_group(
    partition_dir: &str,
    identity: ReplicaIdentity,
    created_view: u32,
    namespace: IggyNamespace,
    created_revision: u64,
    storage: Option<StorageIncarnation>,
    placement: &GroupPlacement,
) -> Result<(Rc<PingPongSuperblock>, Option<VsrState>, ResolvedGroup), ServerError> {
    let (superblock, recovered_state) =
        open_partition_superblock(partition_dir, identity, created_view).await?;
    let resolved = validate_recorded_group(
        partition_dir,
        recovered_state.as_ref(),
        namespace,
        created_revision,
        identity.replica_id,
        storage,
        placement,
    )?;
    Ok((superblock, recovered_state, resolved))
}

/// Apply the `[partition]` limits of `config` to `partition`, and record its
/// directory and incarnation. A loaded and a fresh partition get the same.
/// The caps also bound the poll ring on a single direct I/O replica.
fn configure_partition(
    partition: &mut IggyPartition<Rc<IggyMessageBus>>,
    config: &ServerConfig,
    partition_dir: String,
    created_revision: u64,
) {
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
pub async fn history_record_pending(
    config: &ServerConfig,
    namespace: IggyNamespace,
    created_revision: u64,
) -> Result<bool, ServerError> {
    let directory = partition_initialization_path(&config.get_system_path(), namespace);
    partitions::read_revision_record(&directory, HISTORY_PENDING_FILE)
        .await
        .map(|marked| marked.is_some_and(|marked| marked.revision == created_revision))
        .map_err(|source| ServerError::PartitionHistoryIo {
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
    DiskStorage::default()
        .sync_directory(Path::new(&directory))
        .await
        .map_err(io_error)
}

pub fn partition_initialization_path(system_path: &str, namespace: IggyNamespace) -> String {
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
    let file = match DiskStorage::default().open(&path, OpenMode::Read).await {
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
    recovered: Option<RecoveredPersistence>,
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
        DiskStorage::default()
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
mod tests;
