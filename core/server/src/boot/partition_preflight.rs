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

use super::recovery::{refuse_retired_durability, refuse_unreadable_topics};
use super::topology::TcpTopology;
use crate::partition_helpers::{
    GroupPlacement, ResolvedGroup, StorageDates, decode_partition_superblock,
    history_record_pending, keeps_chain, partition_initialization_path, partition_retirement_fence,
    prepare_history_missing, read_anchors, segment_files, validate_recorded_group,
};
use crate::server_error::{
    PartitionCopy, PartitionRefusal, PartitionRefusals, RefusalReason, ServerError,
};
use crate::tiered_storage;
use configs::server::ServerConfig;
use configs::tiered_storage::TieredStorageBackend;
use consensus::VsrState;
use iggy_binary_protocol::requests::partitions::RetireConsumerGroupOwnersRequest;
use iggy_common::{IggyByteSize, TopicRuntimeOptions};
use iggy_object_store::{FsStore, KeyLayout};
use journal::durable_storage::DurableStorage;
use journal::partition_journal::SegmentPosition;
use journal::read_only_storage::ReadOnlyStorage;
use journal::superblock::PingPongSuperblock;
use metadata::ReplicaIdentity;
use metadata::stm::cluster::MoveRecord;
use metadata::stm::stream::{Partition, Streams};
use partitions::inspection::{
    OffsetsInspection, builtin_state_machines, inspect_offsets, inspect_retired_consumer_groups,
    install_backup_path, prepared_data_end, recovered_import_end, recovered_tiered_floor,
    staged_offset_floor, unowned_commands, verify_remote_segments,
};
use partitions::release_activation::PartitionReleaseFloor;
use partitions::segment_chain::{CHAIN_FILE, ChainRecord};
use partitions::state_machine::StateMachines;
use partitions::state_transfer::materialization_is_missing;
use partitions::{
    CREATED_REVISION_FILE, ChainLoss, LocalFront, PartitionPathLayout, PartitionPersistence,
    PartitionRecoveryError, PartitionsConfig, RebuildFailure, RebuildInput, SegmentInspection,
    SegmentInspectionError, StoreViewRequest, WalStorage, chain_loss, inspect_segments,
    install_backup, object_prefix, read_revision_record, read_store_view, rebuild_front,
};
use server_common::PartitionRuntimeOptions;
use server_common::sharding::IggyNamespace;
use std::fmt;
use std::io;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// What the preflight found for the partition copies metadata assigns to the
/// local replica.
#[derive(Default)]
pub(super) struct PartitionsReport {
    pub(super) copies: Vec<serde_json::Value>,
    intact: usize,
    refused: usize,
    repairable: Vec<(IggyNamespace, Vec<String>)>,
    awaiting: Vec<(IggyNamespace, RefusalReason)>,
    unverified: Vec<(IggyNamespace, RefusalReason)>,
    deferred: Vec<(IggyNamespace, &'static str)>,
    fenced: Vec<IggyNamespace>,
    unmaterialized: Vec<IggyNamespace>,
    totals: CopyFigures,
}

/// What one copy adds to the totals.
#[derive(Default, Clone, Copy)]
struct CopyFigures {
    committed: u64,
    head: u64,
    local_segments: u64,
    batches: u64,
    messages: u64,
    positions: u64,
    external_positions: u64,
    remote_verified: u64,
    remote_segments: u64,
    ops_above_commit: u64,
}

enum Verdict {
    Intact(CopyFigures),
    Repairable(Vec<String>, CopyFigures),
    AwaitingHistory(RefusalReason),
    ChainUnverified(RefusalReason),
    Deferred(&'static str),
    Fenced,
    Unmaterialized,
}

/// The superblock of a copy, and the group that boot resolves for it from
/// that record and committed metadata.
struct RecordedGroup {
    state: Option<VsrState>,
    resolved: ResolvedGroup,
}

impl RecordedGroup {
    /// The log view that the WAL in `persistence` must certify. With a
    /// durable view of the group that boot restores, that is the log view
    /// boot restores the copy at. Without one, boot takes the log view from
    /// the WAL, but only up to the view that it starts the copy in, and
    /// `created_view` is only the lowest log view this check accepts. A
    /// record of an earlier epoch whose adopted log ends above the WAL
    /// leaves the copy no log view at boot, so any certificate passes.
    fn required_log_view(
        &self,
        placement: &GroupPlacement,
        persistence: &PartitionPersistence<ReadOnlyStorage>,
        created_view: u32,
    ) -> u32 {
        let (_, durable_view) =
            placement.restored_group(self.resolved.clone(), persistence, self.state.as_ref());
        match durable_view {
            Some((_, log_view)) => log_view,
            None if self
                .state
                .as_ref()
                .is_some_and(|state| state.adopted_log_ends_above(persistence.head())) =>
            {
                0
            }
            None => created_view,
        }
    }
}

struct LocatedCopy {
    /// The read-only view every later read goes through.
    storage: ReadOnlyStorage,
    /// The directory boot reads the segments and the superblock from.
    effective: PathBuf,
    directory: PathBuf,
    wal_directory: PathBuf,
    history_required: bool,
}

impl LocatedCopy {
    async fn check_verified_logs(&self, segments: &SegmentInspection) -> Result<(), RefusalReason> {
        for (verified, bytes, start_offset) in &segments.verified_prefixes {
            let name = format!("{start_offset:020}.log");
            if !self
                .storage
                .preserves_prefix(&self.directory.join(name), verified, *bytes)
                .await
                .map_err(RefusalReason::Layout)?
            {
                return Err(RefusalReason::VerifiedPrefix {
                    path: verified.clone(),
                    bytes: *bytes,
                });
            }
        }
        Ok(())
    }
}

/// What the prepare WAL of a copy recovered.
struct WalFacts {
    head: u64,
    proven_commit: u64,
    tiered_floor: Option<u64>,
    import_end: Option<u64>,
    peer_end: Option<u64>,
    segment_checkpoint: Option<SegmentPosition>,
    data_end: Option<u64>,
    /// The consumer group retirement catalog that boot restores from the
    /// receipt checkpoint.
    owner_retirement: Option<RetireConsumerGroupOwnersRequest>,
    /// The lowest offset that the consumer offset stores past the checkpoint
    /// name, which boot counts in the consumer barrier of a lost chain.
    staged_offset_floor: Option<u64>,
}

struct OwnedCopy {
    namespace: IggyNamespace,
    metadata: Partition,
    runtime: PartitionRuntimeOptions,
    linked: bool,
    movement: Option<MoveRecord>,
    release_floor: Option<PartitionReleaseFloor>,
}

impl OwnedCopy {
    /// Refuse a sole copy whose superblock `commit_max` lies above the
    /// recovered WAL `head` while both of its policies persist, and warn
    /// about it otherwise.
    fn check_sole_commits(&self, commit_max: u64, head: u64) -> Result<(), RefusalReason> {
        let topic = &self.runtime.topic;
        if self.metadata.configuration_epoch == 0
            && topic.durability.is_persisted()
            && topic.consumer_offset_durability.is_persisted()
        {
            return Err(RefusalReason::MissingCommits { commit_max, head });
        }
        eprintln!(
            "Warning: {} has superblock commit_max {commit_max} above the recovered WAL head {head}. Check earlier group membership and durability before restarting.",
            PartitionCopy(self.namespace)
        );
        Ok(())
    }
}

/// What the inspection of every copy shares.
struct Preflight<'a> {
    config: &'a ServerConfig,
    topology: &'a TcpTopology,
    dates: StorageDates,
    store: Option<(FsStore, KeyLayout)>,
}

/// Inspect every partition copy metadata assigns to the local replica, as boot
/// would load it, without changing a byte.
///
/// # Errors
/// [`ServerError::StoragePreflightPartitions`] with every copy boot cannot
/// serve as it is, a topic refusal boot raises before it loads any partition,
/// or the error of reading the storage dates.
pub(super) async fn inspect_partition_copies(
    config: &ServerConfig,
    topology: &TcpTopology,
    streams: &Streams,
    dates: StorageDates,
) -> Result<PartitionsReport, ServerError> {
    refuse_retired_durability(streams)?;
    refuse_unreadable_topics(streams)?;
    let store = match config.tiered_storage.backend {
        TieredStorageBackend::Fs => Some((
            FsStore::foreign(PathBuf::from(&config.tiered_storage.path)),
            tiered_storage::layout(&config.tiered_storage)?,
        )),
        TieredStorageBackend::None
        | TieredStorageBackend::S3
        | TieredStorageBackend::Gcs
        | TieredStorageBackend::MockS3 => None,
    };
    let preflight = Preflight {
        config,
        topology,
        dates,
        store,
    };
    let mut report = PartitionsReport::default();
    let mut refusals = Vec::new();
    for copy in owned_copies(streams, topology) {
        eprintln!("Inspecting {}", PartitionCopy(copy.namespace));
        let mut machines = builtin_state_machines().map_err(ServerError::PartitionStateMachines)?;
        let verdict = preflight.inspect_copy(&copy, &mut machines).await;
        let (state, history) = match &verdict {
            Ok(Verdict::Intact(history)) => ("intact", Some(history)),
            Ok(Verdict::Repairable(_, history)) => ("repairable", Some(history)),
            Ok(Verdict::AwaitingHistory(_)) => ("awaiting", None),
            Ok(Verdict::ChainUnverified(_)) => ("unverified", None),
            Ok(Verdict::Deferred(_)) => ("deferred", None),
            Ok(Verdict::Fenced) => ("fenced", None),
            Ok(Verdict::Unmaterialized) => ("unmaterialized", None),
            Err(_) => ("refused", None),
        };
        report.copies.push(serde_json::json!({
            "namespace":copy.namespace.inner(),"creation":copy.metadata.created_revision,
            "epoch":copy.metadata.configuration_epoch,"state":state,
            "head":history.map(|entry|entry.head),"committed":history.map(|entry|entry.committed)
        }));
        match verdict {
            Ok(Verdict::Intact(figures)) => {
                report.intact += 1;
                report.add(figures);
            }
            Ok(Verdict::Repairable(changes, figures)) => {
                report.repairable.push((copy.namespace, changes));
                report.add(figures);
            }
            Ok(Verdict::AwaitingHistory(reason)) => report.awaiting.push((copy.namespace, reason)),
            Ok(Verdict::ChainUnverified(reason)) => {
                report.unverified.push((copy.namespace, reason));
            }
            Ok(Verdict::Deferred(reason)) => report.deferred.push((copy.namespace, reason)),
            Ok(Verdict::Fenced) => report.fenced.push(copy.namespace),
            Ok(Verdict::Unmaterialized) => report.unmaterialized.push(copy.namespace),
            Err(reason) => refusals.push(PartitionRefusal {
                namespace: copy.namespace,
                path: preflight.partition_directory(copy.namespace),
                reason,
            }),
        }
    }
    if refusals.is_empty() {
        Ok(report)
    } else {
        report.refused = refusals.len();
        eprintln!("{report}");
        Err(ServerError::StoragePreflightPartitions {
            refusals: PartitionRefusals(refusals),
        })
    }
}

impl Preflight<'_> {
    async fn inspect_copy(
        &self,
        copy: &OwnedCopy,
        machines: &mut StateMachines,
    ) -> Result<Verdict, RefusalReason> {
        let initialized = match self.records(copy).await? {
            ControlFlow::Break(verdict) => return Ok(verdict),
            ControlFlow::Continue(initialized) => initialized,
        };
        let placement = GroupPlacement::committed(
            &copy.metadata,
            copy.movement.as_ref(),
            self.topology.replica_count,
        )
        .map_err(RefusalReason::Configuration)?;
        let replicated = placement.replica_count() > 1;
        let result = self
            .inspect_history(copy, machines, &placement, initialized, replicated)
            .await;
        classify_history(result, replicated)
    }

    async fn inspect_history(
        &self,
        copy: &OwnedCopy,
        machines: &mut StateMachines,
        placement: &GroupPlacement,
        initialized: bool,
        replicated: bool,
    ) -> Result<Verdict, RefusalReason> {
        let pending = replicated
            && history_record_pending(self.config, copy.namespace, copy.metadata.created_revision)
                .await
                .map_err(|source| RefusalReason::HistoryRecord(Box::new(source)))?;
        let located = match self.locate(copy, initialized, placement).await? {
            ControlFlow::Break(Verdict::Unmaterialized) if pending => {
                return Err(RefusalReason::HistoryPending);
            }
            ControlFlow::Break(verdict) => return Ok(verdict),
            ControlFlow::Continue(located) => located,
        };
        let recorded = self.superblock(&located.effective, copy, placement).await?;
        if initialized && keeps_chain(copy.runtime.topic) {
            let entries = located
                .storage
                .entries(&located.directory)
                .await
                .map_err(RefusalReason::Layout)?;
            if !entries.iter().any(|entry| {
                !entry.directory
                    && (entry.name == CHAIN_FILE
                        || entry
                            .name
                            .to_str()
                            .and_then(|name| name.strip_suffix(".log"))
                            .is_some_and(|stem| stem.parse::<u64>().is_ok()))
            }) {
                return Err(RefusalReason::MissingChain);
            }
        }
        let missing = materialization_is_missing(
            &located.effective.to_string_lossy(),
            copy.metadata.created_revision,
        )
        .await
        .map_err(RefusalReason::MaterializationRecord)?;
        let wal = self
            .open_wal(copy, &located, machines, placement, &recorded, missing)
            .await?;
        let verdict = self
            .inspect_files(
                copy,
                &located,
                recorded.state.as_ref(),
                &wal,
                initialized,
                placement.replica_count(),
            )
            .await?;
        if pending || (replicated && !initialized && copy.metadata.configuration_epoch != 0) {
            return Err(RefusalReason::HistoryPending);
        }
        Ok(verdict)
    }

    /// What the records outside the copy's directory decide about it, as boot
    /// reads them before it opens the directory.
    async fn records(&self, copy: &OwnedCopy) -> Result<ControlFlow<Verdict, bool>, RefusalReason> {
        let metadata = &copy.metadata;
        let created_revision = metadata.created_revision;
        let system_path = self.config.get_system_path();
        match partition_retirement_fence(&system_path, copy.namespace).await {
            Ok(Some(recorded)) if recorded > created_revision => {
                return Ok(ControlFlow::Break(Verdict::Deferred(
                    "a newer incarnation retired it",
                )));
            }
            Ok(Some(recorded)) if recorded == created_revision => {
                return Ok(ControlFlow::Break(Verdict::Fenced));
            }
            Ok(_) => {}
            Err(error) => return Err(RefusalReason::RetirementFence(Box::new(error))),
        }
        match read_revision_record(
            &partition_initialization_path(&system_path, copy.namespace),
            CREATED_REVISION_FILE,
        )
        .await
        {
            Ok(Some(recorded)) if recorded.revision > created_revision => Ok(ControlFlow::Break(
                Verdict::Deferred("a newer incarnation initialized it"),
            )),
            Ok(recorded) => {
                Ok(ControlFlow::Continue(recorded.is_some_and(|recorded| {
                    recorded.revision == created_revision
                })))
            }
            Err(source) => Err(RefusalReason::InitializationRecord(source)),
        }
    }

    /// The directory of the copy as boot finds it, after an interrupted install
    /// rolls back in memory, or what boot does without one.
    async fn locate(
        &self,
        copy: &OwnedCopy,
        initialized: bool,
        placement: &GroupPlacement,
    ) -> Result<ControlFlow<Verdict, LocatedCopy>, RefusalReason> {
        let created_revision = copy.metadata.created_revision;
        let joins_history = placement.replica_count() > 1 && copy.metadata.configuration_epoch != 0;
        let history_required = initialized
            || matches!(copy.release_floor, Some(PartitionReleaseFloor::Crossed(_)))
            || placement.requires_singleton_frontier(self.topology.self_replica_id, !initialized)
            || self.dates.missing_copy_needs_recovery(
                copy.metadata.created_op,
                copy.metadata.created_at.as_micros(),
                placement.replica_count(),
            );
        let directory = self.partition_directory(copy.namespace);
        if directory.is_symlink() {
            return Err(RefusalReason::SymbolicLink(directory));
        }
        if !directory.try_exists().map_err(RefusalReason::Layout)? {
            return if history_required || joins_history {
                Err(RefusalReason::MissingCopy)
            } else {
                Ok(ControlFlow::Break(Verdict::Unmaterialized))
            };
        }
        refuse_links(&directory)?;
        let storage = ReadOnlyStorage::new(&directory).map_err(RefusalReason::Layout)?;
        let backup = install_backup_path(&directory);
        let interrupted = storage
            .exists(&backup)
            .await
            .map_err(RefusalReason::Layout)?;
        install_backup::recover_with_storage(&directory, &storage)
            .await
            .map_err(RefusalReason::InstallBackup)?;
        let marker = read_revision_record(&directory.to_string_lossy(), CREATED_REVISION_FILE)
            .await
            .and_then(|marker| {
                if initialized && marker.is_some_and(|marker| marker.revision < created_revision)
                {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "created.revision names an older incarnation than the initialization record",
                    ));
                }
                Ok(marker)
            })
            .map_err(RefusalReason::CreatedRevision)?;
        match marker {
            Some(recorded)
                if recorded.revision < created_revision && (history_required || joins_history) =>
            {
                Err(RefusalReason::DeletedIncarnation {
                    found: recorded.revision,
                    required: created_revision,
                })
            }
            Some(recorded) if recorded.revision < created_revision => {
                Ok(ControlFlow::Break(Verdict::Repairable(
                    vec![format!(
                        "remove the directory of deleted incarnation {}, and build the copy fresh",
                        recorded.revision
                    )],
                    CopyFigures::default(),
                )))
            }
            Some(recorded) if recorded.revision > created_revision => Ok(ControlFlow::Break(
                Verdict::Deferred("its directory belongs to a newer incarnation"),
            )),
            Some(_) | None => Ok(ControlFlow::Continue(LocatedCopy {
                effective: if interrupted {
                    backup
                } else {
                    directory.clone()
                },
                wal_directory: directory.join(format!("prepares-{created_revision}")),
                directory,
                storage,
                history_required,
            })),
        }
    }

    /// Open the prepare WAL through the read-only view as boot opens it, and
    /// check its receipt checkpoint and the commands it recovered.
    async fn open_wal(
        &self,
        copy: &OwnedCopy,
        located: &LocatedCopy,
        machines: &mut StateMachines,
        placement: &GroupPlacement,
        recorded: &RecordedGroup,
        missing: bool,
    ) -> Result<WalFacts, RefusalReason> {
        let OwnedCopy {
            namespace,
            metadata,
            runtime,
            ..
        } = copy;
        let created_revision = metadata.created_revision;
        let wal_directory = &located.wal_directory;
        let (persistence, prepares) = PartitionPersistence::open_with_capacity(
            wal_directory,
            namespace.inner(),
            created_revision,
            located.storage.clone(),
            self.config.partition.wal_bytes_max.as_bytes_u64(),
            runtime
                .topic
                .preallocate_segments
                .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS),
        )
        .await
        .map_err(RefusalReason::PrepareWal)?;
        if located.history_required && !persistence.recovered_frontier() {
            return Err(RefusalReason::MissingFrontier);
        }
        if let Some(log_view) = persistence.certified_log_view()
            && log_view != 0
            && log_view < metadata.created_view
        {
            return Err(RefusalReason::WalViewBelowCreation {
                log_view,
                created_view: metadata.created_view,
            });
        }
        let checkpoint_op = persistence.checkpoint_op();
        let owner_retirement = inspect_retired_consumer_groups(
            &located.storage,
            wal_directory,
            namespace.inner(),
            created_revision,
            checkpoint_op,
            copy.release_floor,
            machines,
        )
        .await
        .map_err(|source| RefusalReason::RetryCheckpoint {
            op: checkpoint_op,
            source,
        })?;
        if missing {
            return Err(RefusalReason::MaterializationMissing);
        }
        let required = recorded.required_log_view(placement, &persistence, metadata.created_view);
        if (recorded.state.is_some() || persistence.head() != 0)
            && persistence
                .certified_log_view()
                .is_none_or(|view| view < required)
        {
            return Err(RefusalReason::UncertifiedHistory { required });
        }
        if let Some(command) = unowned_commands(&prepares, machines).first() {
            return Err(RefusalReason::UnsupportedCommand {
                op: command.op,
                kind: command.kind,
            });
        }
        let data_end = prepared_data_end(
            &prepares,
            *namespace,
            created_revision,
            checkpoint_op,
            *runtime,
            copy.linked,
        )
        .map_err(RefusalReason::Replay)?;
        let commit_max = recorded.state.as_ref().map_or(0, |state| state.commit_max);
        let head = persistence.head();
        if placement.replica_count() == 1 && commit_max > head {
            copy.check_sole_commits(commit_max, head)?;
        }
        let proven_commit = persistence.replay_commit(&prepares, placement.replica_count());
        Ok(WalFacts {
            head,
            proven_commit: proven_commit.max(commit_max),
            tiered_floor: recovered_tiered_floor(machines, &prepares, checkpoint_op, proven_commit),
            import_end: recovered_import_end(machines, &prepares, checkpoint_op, proven_commit),
            peer_end: machines.peer_manifest_end(),
            segment_checkpoint: persistence.segment_checkpoint(),
            data_end,
            owner_retirement,
            staged_offset_floor: staged_offset_floor(&prepares, checkpoint_op),
        })
    }

    /// Check the segments and the stored offsets of the copy, and settle
    /// whether boot serves it as it is or repairs it first.
    async fn inspect_files(
        &self,
        copy: &OwnedCopy,
        located: &LocatedCopy,
        state: Option<&VsrState>,
        wal: &WalFacts,
        initialized: bool,
        replica_count: u8,
    ) -> Result<Verdict, RefusalReason> {
        let OwnedCopy {
            namespace, runtime, ..
        } = copy;
        let runtime = &runtime.topic;
        let partitions_config = self.partitions_config(runtime);
        let mut segments = inspect_segments(
            &partitions_config,
            *namespace,
            &located.effective.to_string_lossy(),
            runtime.durability.is_persisted(),
            wal.segment_checkpoint,
            segment_files(*runtime),
            &located.storage,
        )
        .await
        .map_err(RefusalReason::Segments)?;
        located.check_verified_logs(&segments).await?;
        let retired = |group_id| {
            wal.owner_retirement
                .as_ref()
                .is_some_and(|catalog| catalog.retires(group_id))
        };
        let offsets = inspect_offsets(&located.storage, &partitions_config, *namespace, retired)
            .await
            .map_err(RefusalReason::Offsets)?;
        let frontier = [
            state.map(|state| {
                if runtime.durability.is_persisted() {
                    state.offset_frontier
                } else if copy.metadata.replica_set(self.topology.replica_count).len() > 1 {
                    0
                } else if copy.linked {
                    state.offset_frontier
                } else {
                    state.offset_frontier.max(state.offset_reserved)
                }
            }),
            segments.next_offset,
            wal.segment_checkpoint
                .map(|checkpoint| checkpoint.next_offset),
            wal.data_end,
            wal.import_end,
            wal.peer_end,
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(0);
        let clamps = offsets
            .positions
            .iter()
            .filter(|position| {
                (!copy.runtime.migration_import || wal.import_end.is_some())
                    && position.offset >= frontier
            })
            .map(|position| {
                format!(
                    "clamp or remove {} {} stored offset {} at frontier {frontier}",
                    position.kind, position.id, position.offset
                )
            });
        let chain = if initialized && segments.missing_chain {
            self.check_missing_chain(copy, located, wal, &offsets, &mut segments, replica_count)
                .await?
        } else {
            None
        };
        let figures = CopyFigures {
            committed: wal.proven_commit,
            head: wal.head,
            local_segments: segments.local_segments,
            batches: segments.batches,
            messages: segments.messages,
            positions: offsets.positions.len() as u64,
            external_positions: offsets.external_groups as u64,
            remote_verified: self
                .verify_remote(*namespace, copy.metadata.created_revision, &segments)
                .await?,
            remote_segments: segments.remote_segments.len() as u64,
            ops_above_commit: wal.head.saturating_sub(wal.proven_commit),
        };
        let changes: Vec<String> = located
            .storage
            .planned_changes()
            .iter()
            .map(ToString::to_string)
            .chain(segments.repairs.iter().map(ToString::to_string))
            .chain(chain)
            .chain(clamps)
            .chain(unloaded_offsets_hold(*runtime, &offsets))
            .collect();
        Ok(if changes.is_empty() {
            Verdict::Intact(figures)
        } else {
            Verdict::Repairable(changes, figures)
        })
    }

    /// The superblock of the copy in `directory`, judged as boot judges it.
    async fn superblock(
        &self,
        directory: &Path,
        copy: &OwnedCopy,
        placement: &GroupPlacement,
    ) -> Result<RecordedGroup, RefusalReason> {
        let metadata = &copy.metadata;
        let contents = PingPongSuperblock::inspect(directory)
            .await
            .map_err(|source| {
                RefusalReason::Superblock(Box::new(ServerError::PartitionSuperblockIo {
                    dir: directory.to_path_buf(),
                    source,
                }))
            })?;
        let state = decode_partition_superblock(
            contents,
            &directory.to_string_lossy(),
            ReplicaIdentity {
                cluster: self.topology.cluster_id,
                replica_id: self.topology.self_replica_id,
                replica_count: placement.replica_count(),
            },
            metadata.created_view,
        )
        .map_err(|error| RefusalReason::Superblock(Box::new(error)))?;
        let resolved = validate_recorded_group(
            &directory.to_string_lossy(),
            state.as_ref(),
            copy.namespace,
            metadata.created_revision,
            self.topology.self_replica_id,
            self.dates.incarnation,
            placement,
        )
        .map_err(|error| RefusalReason::Superblock(Box::new(error)))?;
        Ok(RecordedGroup { state, resolved })
    }

    /// What boot changes about the missing chain of the copy: the chain it
    /// rebuilds from the store, and the offsets a stored consumer skips once
    /// the copy serves from the new or the rebuilt chain on.
    async fn check_missing_chain(
        &self,
        copy: &OwnedCopy,
        located: &LocatedCopy,
        wal: &WalFacts,
        offsets: &OffsetsInspection,
        segments: &mut SegmentInspection,
        replica_count: u8,
    ) -> Result<Option<String>, RefusalReason> {
        let barrier = offsets
            .consumer_barrier()
            .lowered_by(wal.staged_offset_floor);
        // A store past the checkpoint can be discarded by a view change, or
        // followed by one that moves the consumer on, so it may not apply.
        let skipped_before = |resume| {
            barrier
                .skipped_before(resume)
                .map(|skipped| skipped.possibly(wal.staged_offset_floor.is_some()))
        };
        let local = LocalFront {
            front: segments.first_start,
            watermark: copy.metadata.delete_watermark(),
            floor: wal.tiered_floor,
            consumer_barrier: barrier,
            stems_without_log: &segments.stems_without_log,
            replica_count,
        };
        match chain_loss(&local) {
            ChainLoss::Fresh => {
                return Ok(local
                    .front
                    .and_then(skipped_before)
                    .map(|skipped| format!("start a new remote.chain: {skipped}")));
            }
            ChainLoss::Refuse(lost) => return Err(RefusalReason::ChainLost(lost.into())),
            ChainLoss::Rebuild => {}
        }
        let least_skipped = skipped_before(local.first_kept());
        let Some((store, layout)) = &self.store else {
            return Err(RefusalReason::StoreUnverified {
                skipped: least_skipped,
            });
        };
        let front = local.front.ok_or(RefusalReason::MissingChain)?;
        let created_revision = copy.metadata.created_revision;
        segments
            .local_sealed
            .retain(|(_, end)| wal.tiered_floor.is_some_and(|floor| *end <= floor));
        let request = StoreViewRequest {
            prefix: object_prefix(copy.namespace, created_revision),
            from: local.first_kept(),
            front,
            local_sealed: segments
                .local_sealed
                .iter()
                .map(|(start, _)| *start)
                .collect(),
        };
        let view = read_store_view(store, layout, request)
            .await
            .map_err(|source| RefusalReason::StoreRead {
                source,
                skipped: least_skipped,
            })?;
        let anchors = read_anchors(
            &WalStorage::new(self.config.partition.disk_io),
            &located.effective.to_string_lossy(),
            &segments.stems_without_log,
            front,
        )
        .await
        .map_err(|error| RefusalReason::ChainAnchors(Box::new(error)))?;
        let rebuilt = rebuild_front(
            &view,
            &RebuildInput {
                local,
                created_revision,
                anchors: &anchors,
                local_sealed: &segments.local_sealed,
                checkpoint_start: wal.segment_checkpoint.map(|position| position.start_offset),
                front_gap_start: segments.first_gap_start,
            },
        )
        .map_err(|error| match error {
            RebuildFailure::Lost(lost) => RefusalReason::ChainLost(lost.into()),
            RebuildFailure::Unread { start, error } => RefusalReason::SegmentUnread {
                start,
                error,
                skipped: least_skipped,
            },
        })?;
        for record in rebuilt.records {
            if let ChainRecord::Remote(segment) = record {
                segments.remote_segments.push(segment);
            }
        }
        let summary = format!(
            "rebuild remote.chain with {} remote segments",
            rebuilt.remote_segments
        );
        let resume = rebuilt
            .trim_point
            .map_or(0, |trim_point| trim_point.saturating_add(1));
        Ok(Some(match skipped_before(resume) {
            Some(skipped) => format!("{summary}: {skipped}"),
            None => summary,
        }))
    }

    /// How many remote segments the filesystem store holds as their records
    /// name them. Any other store is counted unverified by the caller.
    async fn verify_remote(
        &self,
        namespace: IggyNamespace,
        created_revision: u64,
        segments: &SegmentInspection,
    ) -> Result<u64, RefusalReason> {
        let Some((store, layout)) = &self.store else {
            return Ok(0);
        };
        if segments.remote_segments.is_empty() {
            return Ok(0);
        }
        verify_remote_segments(
            store,
            layout,
            object_prefix(namespace, created_revision),
            &segments.remote_segments,
        )
        .await
        .map(|verified| verified as u64)
        .map_err(RefusalReason::RemoteSegment)
    }

    fn partition_directory(&self, namespace: IggyNamespace) -> PathBuf {
        PathBuf::from(self.config.get_partition_path(
            namespace.stream_id(),
            namespace.topic_id(),
            namespace.partition_id(),
        ))
    }

    fn partitions_config(&self, runtime: &TopicRuntimeOptions) -> PartitionsConfig {
        PartitionsConfig {
            messages_required_to_save: iggy_common::DEFAULT_MESSAGES_REQUIRED_TO_SAVE,
            size_of_messages_required_to_save: IggyByteSize::from(
                iggy_common::DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
            ),
            disk_io: self.config.partition.disk_io,
            validate_checksum: self.config.partition.validate_checksum,
            segment_size: runtime.effective_segment_size(),
            preallocate_segments: iggy_common::DEFAULT_PREALLOCATE_SEGMENTS,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout {
                streams_root: self.config.get_streams_path(),
            },
        }
    }
}

/// What boot keeps of a tiered copy that holds every delete of its stored
/// segment objects: the offset files of consumers and consumer groups that
/// do not load. `None` while every file loads, or the topic keeps no chain.
/// The hold lasts whatever the chain is, so a copy with a valid one is not
/// counted intact either.
fn unloaded_offsets_hold(
    runtime: TopicRuntimeOptions,
    offsets: &OffsetsInspection,
) -> Option<String> {
    if !keeps_chain(runtime) {
        return None;
    }
    let holders: Vec<String> = [
        ("consumers", &offsets.unloaded_consumers),
        ("consumer groups", &offsets.unloaded_groups),
    ]
    .into_iter()
    .filter(|(_, ids)| !ids.is_empty())
    .map(|(kind, ids)| format!("{kind} {ids:?}"))
    .collect();
    (!holders.is_empty()).then(|| {
        format!(
            "keep the offset files of {}, which do not load: the primary deletes no stored \
             segment object of the partition and serves no state transfer of it until each of \
             them stores or deletes its offset",
            holders.join(" and ")
        )
    })
}

impl PartitionsReport {
    const fn add(&mut self, figures: CopyFigures) {
        let totals = &mut self.totals;
        totals.local_segments += figures.local_segments;
        totals.batches += figures.batches;
        totals.messages += figures.messages;
        totals.positions += figures.positions;
        totals.external_positions += figures.external_positions;
        totals.remote_verified += figures.remote_verified;
        totals.remote_segments += figures.remote_segments;
        totals.ops_above_commit += figures.ops_above_commit;
    }
}

impl fmt::Display for PartitionsReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let assigned = self.intact
            + self.refused
            + self.repairable.len()
            + self.awaiting.len()
            + self.unverified.len()
            + self.deferred.len()
            + self.fenced.len()
            + self.unmaterialized.len();
        write!(
            f,
            "Partition copies assigned: {assigned}. Intact: {}.\nLearner copies staged by open moves are outside the committed assignment and were not inspected.",
            self.intact
        )?;
        write!(f, "\nRepairable by boot: {}.", self.repairable.len())?;
        for (namespace, changes) in &self.repairable {
            write!(f, "\n  {}", PartitionCopy(*namespace))?;
            for change in changes {
                write!(f, "\n    {change}")?;
            }
        }
        write!(f, "\nAwaiting history: {}.", self.awaiting.len())?;
        for (namespace, reason) in &self.awaiting {
            write!(
                f,
                "\n  {} needs history from a peer: ",
                PartitionCopy(*namespace)
            )?;
            reason.write_chain(f)?;
            write!(f, ".")?;
        }
        write!(f, "\nChain rebuild unverified: {}.", self.unverified.len())?;
        for (namespace, reason) in &self.unverified {
            write!(f, "\n  {}: ", PartitionCopy(*namespace))?;
            reason.write_chain(f)?;
            write!(f, ".")?;
        }
        write!(f, "\nDeferred by boot: {}.", self.deferred.len())?;
        for (namespace, reason) in &self.deferred {
            write!(f, "\n  {}: {reason}.", PartitionCopy(*namespace))?;
        }
        write!(
            f,
            "\nFenced by their retirement record: {}.",
            self.fenced.len()
        )?;
        for namespace in &self.fenced {
            write!(f, "\n  {}.", PartitionCopy(*namespace))?;
        }
        write!(
            f,
            "\nNot yet materialized, built fresh by boot: {}.",
            self.unmaterialized.len()
        )?;
        for namespace in &self.unmaterialized {
            write!(f, "\n  {}.", PartitionCopy(*namespace))?;
        }
        let totals = &self.totals;
        write!(
            f,
            "\nPartition totals: {} local segments, {} batches and {} messages verified, {} stored positions checked, {} external group positions, {} prepares above the proven commit that their groups decide, remote segments {} verified and {} unverified.",
            totals.local_segments,
            totals.batches,
            totals.messages,
            totals.positions,
            totals.external_positions,
            totals.ops_above_commit,
            totals.remote_verified,
            totals.remote_segments - totals.remote_verified,
        )
    }
}

/// The partition copies metadata assigns to the local replica, as boot collects them.
fn owned_copies(streams: &Streams, topology: &TcpTopology) -> Vec<OwnedCopy> {
    streams.read(|inner| {
        let mut owned = Vec::new();
        for (_, stream) in &inner.items {
            for (topic_id, topic) in &stream.topics {
                for partition in &topic.partitions {
                    if partition
                        .replica_set(topology.replica_count)
                        .member(topology.self_replica_id)
                        .is_some()
                    {
                        let namespace = IggyNamespace::new(stream.id, topic_id, partition.id);
                        owned.push(OwnedCopy {
                            namespace,
                            release_floor: shard::published_partition_release_floor(
                                &inner.cluster.activation,
                                namespace.inner(),
                                partition.created_revision,
                            ),
                            metadata: partition.clone(),
                            runtime: inner.partition_runtime(topic, partition),
                            linked: topic.shadow.is_some_and(|shadow| shadow.is_linked()),
                            movement: partition
                                .transition
                                .and_then(|id| inner.cluster.moves.get(&id).cloned()),
                        });
                    }
                }
            }
        }
        owned
    })
}

fn classify_history(
    result: Result<Verdict, RefusalReason>,
    replicated: bool,
) -> Result<Verdict, RefusalReason> {
    let reason = match result {
        Err(
            reason @ (RefusalReason::StoreUnverified { .. }
            | RefusalReason::StoreRead { .. }
            | RefusalReason::SegmentUnread { .. }),
        ) => return Ok(Verdict::ChainUnverified(reason)),
        Err(reason) if replicated => reason,
        other => return other,
    };
    let needs_peer = if let RefusalReason::PrepareWal(source)
    | RefusalReason::RetryCheckpoint { source, .. } = &reason
    {
        prepare_history_missing(source.kind())
    } else {
        matches!(
            &reason,
            RefusalReason::MissingCopy
                | RefusalReason::MissingChain
                | RefusalReason::ChainLost(_)
                | RefusalReason::MissingFrontier
                | RefusalReason::DeletedIncarnation { .. }
                | RefusalReason::UncertifiedHistory { .. }
                | RefusalReason::HistoryPending
                | RefusalReason::MaterializationMissing
                | RefusalReason::Segments(SegmentInspectionError::Recovery(
                    PartitionRecoveryError::Refused { .. }
                ))
        )
    };
    if needs_peer {
        Ok(Verdict::AwaitingHistory(reason))
    } else {
        Err(reason)
    }
}

/// Inspect the untouched directory before replay can obscure a link or a special file.
fn refuse_links(directory: &Path) -> Result<(), RefusalReason> {
    let mut pending = vec![directory.to_path_buf()];
    while let Some(next) = pending.pop() {
        let unreadable = |error: io::Error| {
            RefusalReason::Layout(io::Error::new(
                error.kind(),
                format!("{}: {error}", next.display()),
            ))
        };
        for entry in std::fs::read_dir(&next).map_err(unreadable)? {
            let entry = entry.map_err(unreadable)?;
            let kind = entry.file_type().map_err(unreadable)?;
            if kind.is_symlink() {
                return Err(RefusalReason::SymbolicLink(entry.path()));
            }
            if kind.is_dir() {
                pending.push(entry.path());
            } else if !kind.is_file() {
                return Err(RefusalReason::SpecialFile(entry.path()));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{
        OwnedCopy, PartitionsReport, Preflight, RefusalReason, Verdict, builtin_state_machines,
        classify_history,
    };
    use crate::boot::topology::resolve_tcp_topology;
    use crate::partition_helpers::tests::barrier_chains::{
        BARRIER, CONSUMER, PASSED, consumer_offset_path, evict_the_kept_segments,
        store_offset_past_the_checkpoint, write_the_segments,
    };
    use crate::partition_helpers::tests::{CLUSTER, solo_config};
    use crate::partition_helpers::{
        GroupPlacement, PartitionLoad, STORAGE_REVISION_PENDING, StorageDates,
        load_partition_or_fence, open_partition_superblock, partition_initialization_path,
    };
    use configs::server::ServerConfig;
    use consensus::{
        AdoptedView, ConfigurationEpoch, GroupConfiguration, RecordedConfiguration, ReplicaSet,
        VsrState,
    };
    use iggy_binary_protocol::{Command, Operation, PrepareHeader};
    use iggy_common::StorageIncarnation;
    use iggy_common::{Durability, IggyTimestamp, TopicRuntimeOptions};
    use iggy_object_store::{FsStore, KeyLayout};
    use journal::superblock::{PingPongSuperblock, SuperblockStore};
    use journal::{DurableAppend, PartitionPrepareJournal};
    use message_bus::IggyMessageBus;
    use metadata::ReplicaIdentity;
    use metadata::stm::cluster::{MovePhase, MoveRecord, StoredConfiguration};
    use metadata::stm::stream::Partition;
    use partitions::segment_chain::create_chain;
    use partitions::state_machine::StateMachines;
    use partitions::{
        CREATED_REVISION_FILE, IggyPartition, IggyPartitions, PartitionPersistence, object_prefix,
        write_revision_record,
    };
    use server_common::Message;
    use server_common::sharding::{IggyNamespace, ShardId};
    use std::collections::BTreeMap;
    use std::fs;
    use std::io;
    use std::os::unix::fs::symlink;
    use std::os::unix::net::UnixListener;
    use std::path::Path;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;

    #[compio::test]
    async fn given_a_copy_older_than_the_disk_when_its_initialization_is_gone_should_require_history()
     {
        let directory = tempfile::tempdir().expect("a temporary disk");
        let mut config: ServerConfig =
            toml::from_str(include_str!("../../config.toml")).expect("server config");
        config.cluster.enabled = true;
        config.path = directory.path().display().to_string();
        let topology = resolve_tcp_topology(&config, Some(0), None).expect("a static roster");
        let mut dates = StorageDates::read(&config.get_system_path())
            .await
            .expect("empty disk");
        dates.revision = Some(8);
        dates.birth = Some(5);
        let mut preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut copy = OwnedCopy {
            namespace,
            metadata: Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0),
            runtime: TopicRuntimeOptions::default().into(),
            linked: false,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().expect("the built-in machines register");
        copy.metadata.created_op = 9;
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::Unmaterialized)
        ));
        preflight.dates.revision = Some(9);
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(RefusalReason::MissingCopy))
        ));
        preflight.dates.revision = Some(8);
        copy.metadata.configuration_epoch = 1;
        copy.metadata.members = Some(ReplicaSet::all(2));
        copy.metadata.incarnations = vec![
            StorageIncarnation::from(1u128),
            StorageIncarnation::from(2u128),
        ];
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(RefusalReason::MissingCopy))
        ));
        copy.metadata.configuration_epoch = 0;
        copy.metadata.incarnations.clear();
        copy.metadata.created_op = 7;
        copy.metadata.members = Some(ReplicaSet::all(1));
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::Unmaterialized)
        ));
        copy.metadata.configuration_epoch = 1;
        copy.metadata.incarnations = vec![StorageIncarnation::from(1u128)];
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::MissingCopy)
        ));
        copy.metadata.configuration_epoch = 0;
        copy.metadata.incarnations.clear();
        copy.metadata.members = None;
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(RefusalReason::MissingCopy))
        ));
        copy.metadata.created_op = 4;
        copy.metadata.members = Some(ReplicaSet::all(1));
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::MissingCopy)
        ));
        let path = preflight.partition_directory(namespace);
        assert!(!path.exists());
        fs::create_dir_all(&path).expect("a partition directory without its frontier");
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::MissingFrontier)
        ));
        assert_eq!(fs::read_dir(path).expect("partition directory").count(), 0);
    }
    #[compio::test]
    async fn given_a_moved_copy_when_an_older_directory_remains_should_require_peer_history() {
        let root = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.path = root.path().display().to_string();
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        metadata.created_op = 9;
        metadata.configuration_epoch = 1;
        metadata.members = Some(ReplicaSet::all(2));
        metadata.incarnations = vec![
            StorageIncarnation::from(1u128),
            StorageIncarnation::from(2u128),
        ];
        let mut dates = StorageDates::read(&config.get_system_path()).await.unwrap();
        dates.revision = Some(8);
        dates.birth = Some(5);
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(namespace);
        fs::create_dir_all(&path).unwrap();
        write_revision_record(&path.to_string_lossy(), CREATED_REVISION_FILE, 3)
            .await
            .unwrap();
        let copy = OwnedCopy {
            namespace,
            metadata,
            runtime: TopicRuntimeOptions::default().into(),
            linked: false,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(
                RefusalReason::DeletedIncarnation {
                    found: 3,
                    required: 4
                }
            ))
        ));
    }

    #[compio::test]
    async fn given_no_superblock_when_the_wal_is_nonempty_and_uncertified_should_require_history() {
        let root = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.path = root.path().display().to_string();
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
            store: None,
        };
        let path = preflight.partition_directory(namespace);
        fs::create_dir_all(&path).unwrap();
        let wal = path.join("prepares-4");
        let mut journal = PartitionPrepareJournal::open(&wal, namespace.inner(), 4)
            .await
            .unwrap();
        let prepare = Message::<PrepareHeader>::new(size_of::<PrepareHeader>()).transmute_header(
            |_, header: &mut PrepareHeader| {
                header.command = Command::Prepare;
                header.operation = Operation::StoreConsumerOffset;
                header.group = namespace.inner();
                header.partition_incarnation = 4;
                header.view = 1;
                header.op = 1;
                header.size = u32::try_from(size_of::<PrepareHeader>()).unwrap();
                header.checksum = header.identity_checksum();
            },
        );
        journal.append(prepare.into_frozen()).await.unwrap();
        assert!(journal.certified_log_view().is_none());
        drop(journal);
        let copy = OwnedCopy {
            namespace,
            metadata,
            runtime: TopicRuntimeOptions::default().into(),
            linked: false,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await.unwrap(),
            Verdict::AwaitingHistory(RefusalReason::UncertifiedHistory { required: 0 })
        ));
    }

    #[test]
    fn given_a_bad_receipt_when_reporting_awaiting_history_should_include_the_cause() {
        let report = PartitionsReport {
            awaiting: vec![(
                IggyNamespace::new(1, 1, 0),
                RefusalReason::RetryCheckpoint {
                    op: 4,
                    source: io::Error::new(
                        io::ErrorKind::InvalidData,
                        "receipt checkpoint checksum mismatch",
                    ),
                },
            )],
            ..Default::default()
        };
        assert!(
            report
                .to_string()
                .contains("receipt checkpoint checksum mismatch")
        );
    }

    #[compio::test]
    async fn given_a_moved_copy_on_a_pending_disk_when_its_superblock_names_another_group_should_refuse()
     {
        let root = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.path = root.path().display().to_string();
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        metadata.configuration_epoch = 1;
        metadata.epoch_view = 8;
        metadata.members = Some(ReplicaSet::all(topology.replica_count));
        metadata.incarnations = (0..topology.replica_count)
            .map(|id| StorageIncarnation::from(1 + u128::from(id)))
            .collect();
        let mut dates = StorageDates::read(&config.get_system_path()).await.unwrap();
        dates.incarnation = Some(metadata.incarnations[0]);
        dates.revision = Some(STORAGE_REVISION_PENDING);
        let mut preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(namespace);
        fs::create_dir_all(&path).unwrap();
        let mut state = VsrState {
            cluster: topology.cluster_id,
            replica_id: 0,
            replica_count: topology.replica_count,
            view: 8,
            log_view: 8,
            commit_max: 0,
            checkpoint_op: 0,
            checkpoint_checksum: 0,
            offset_frontier: 0,
            offset_reserved: 0,
            adopted_view: None,
            storage_recovering: false,
            configuration: Some(Box::new(RecordedConfiguration {
                group: IggyNamespace::new(1, 1, 1).inner(),
                partition_incarnation: metadata.created_revision,
                configuration: metadata.configuration(topology.replica_count).unwrap(),
            })),
        };
        PingPongSuperblock::open(&path)
            .await
            .unwrap()
            .write(&state.to_bytes())
            .await
            .unwrap();
        let copy = OwnedCopy {
            namespace,
            metadata,
            runtime: TopicRuntimeOptions::default().into(),
            linked: false,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::Superblock(_))
        ));
        state.configuration.as_mut().unwrap().group = namespace.inner();
        PingPongSuperblock::open(&path)
            .await
            .unwrap()
            .write(&state.to_bytes())
            .await
            .unwrap();
        preflight.dates.revision = None;
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(
                RefusalReason::UncertifiedHistory { required: 8 }
            ))
        ));
    }

    /// The first view of the target group of [`retained_voter`].
    const TARGET_VIEW: u32 = 2;
    /// A view that the source group of [`retained_voter`] reached after the
    /// cut, above [`TARGET_VIEW`].
    const SOURCE_VIEW: u32 = 4;
    /// The nodes of the cluster of [`retained_voter`].
    const NODES: u8 = 4;
    /// Rounds a booted copy gets to certify its WAL and write its superblock.
    const PERSIST_ATTEMPTS: usize = 1_000;

    /// A retained voter of a move writes the first view of the target group
    /// into its WAL before its superblock, which still holds the higher view
    /// of the source group after a crash between the two writes.
    #[compio::test]
    async fn given_a_retained_voter_that_crashed_entering_the_target_when_its_superblock_holds_the_source_view_should_accept_the_wal()
     {
        let root = tempfile::tempdir().unwrap();
        let (config, copy, dates) = retained_voter(root.path()).await;
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(copy.namespace);
        let source = source_superblock(topology.cluster_id);
        crash_entering_target(&path, &copy, &source, TARGET_VIEW).await;
        let mut machines = builtin_state_machines().unwrap();
        match preflight.inspect_copy(&copy, &mut machines).await {
            Ok(Verdict::Intact(_) | Verdict::Repairable(..)) => {}
            Ok(Verdict::AwaitingHistory(reason)) | Err(reason) => {
                panic!("the WAL of the target group was refused: {reason}")
            }
            Ok(_) => panic!("the copy was not judged on its WAL"),
        }

        // A superblock of the target group orders its views against the WAL.
        let movement = copy.movement.as_ref().unwrap();
        let target = VsrState {
            configuration: Some(Box::new(RecordedConfiguration {
                group: copy.namespace.inner(),
                partition_incarnation: copy.metadata.created_revision,
                configuration: GroupConfiguration::try_from(&movement.target).unwrap(),
            })),
            ..source
        };
        PingPongSuperblock::open(&path)
            .await
            .unwrap()
            .write(&target.to_bytes())
            .await
            .unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(
                RefusalReason::UncertifiedHistory {
                    required: SOURCE_VIEW
                }
            ))
        ));
    }

    /// The superblock of a retained voter that crashed entering the target
    /// also holds the view that it adopted in the source group. That view
    /// lies above the target view, so a record of the target group that kept
    /// it would not decode, and the next boot would refuse the copy that the
    /// preflight accepted.
    #[compio::test]
    async fn given_a_retained_voter_that_crashed_entering_the_target_when_booting_twice_should_load_the_copy_the_preflight_accepts()
     {
        let root = tempfile::tempdir().unwrap();
        let (config, copy, dates) = retained_voter(root.path()).await;
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let namespace = copy.namespace;
        let path = preflight.partition_directory(namespace);
        let source = VsrState {
            adopted_view: Some(AdoptedView {
                view: SOURCE_VIEW,
                group: namespace.inner(),
                partition_incarnation: copy.metadata.created_revision,
                op_head: 0,
                commit_max: 0,
                headers: Vec::new(),
            }),
            ..source_superblock(topology.cluster_id)
        };
        crash_entering_target(&path, &copy, &source, TARGET_VIEW).await;
        mark_initialized(&preflight, &copy).await;
        let mut machines = builtin_state_machines().unwrap();
        for boot in 1..=2 {
            let loaded = boot_retained_voter(&preflight, &copy, &mut machines, boot).await;
            assert_eq!(loaded.consensus().adopted_view_head(), None, "boot {boot}");
            assert!(loaded.persist_superblock_if_needed().await, "boot {boot}");
        }
        let identity = ReplicaIdentity {
            cluster: topology.cluster_id,
            replica_id: 0,
            replica_count: 3,
        };
        let (_, recorded) = open_partition_superblock(&path.to_string_lossy(), identity, 0)
            .await
            .unwrap();
        let recorded = recorded.unwrap();
        assert_eq!(recorded.adopted_view, None);
        assert_eq!(
            (recorded.view, recorded.log_view),
            (TARGET_VIEW, TARGET_VIEW)
        );
        assert_eq!(
            recorded
                .configuration
                .map(|record| record.configuration.epoch()),
            Some(ConfigurationEpoch::from(1))
        );
    }

    /// A retained voter that crashed entering the target before its WAL
    /// certified the target view keeps the certificate of a source view above
    /// it. Restored there, the copy would ignore the primary of the target
    /// view and rank the source log above the target's in a view change.
    #[compio::test]
    async fn given_a_retained_voter_whose_wal_certifies_a_source_view_above_the_target_when_booting_should_restore_the_target_view()
     {
        let root = tempfile::tempdir().unwrap();
        let (config, copy, dates) = retained_voter(root.path()).await;
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(copy.namespace);
        let source = source_superblock(topology.cluster_id);
        crash_entering_target(&path, &copy, &source, SOURCE_VIEW).await;
        mark_initialized(&preflight, &copy).await;
        boot_twice_at(&preflight, &copy, (TARGET_VIEW, TARGET_VIEW)).await;
        assert_eq!(certified_view(&path, &copy).await, Some(TARGET_VIEW));
    }

    /// A retained voter that adopted a log of the source group and crashed
    /// entering the target before its WAL held all of that log. Its WAL may
    /// end below the cut, so a log view claimed for it could rank it above
    /// every complete log of the target in a view change.
    #[compio::test]
    async fn given_a_retained_voter_whose_wal_ends_below_the_log_it_adopted_in_the_source_when_booting_should_claim_no_log_view()
     {
        let root = tempfile::tempdir().unwrap();
        let (config, copy, dates) = retained_voter(root.path()).await;
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(copy.namespace);
        let source = adopted_beyond_the_wal(&copy, topology.cluster_id);
        crash_entering_target(&path, &copy, &source, SOURCE_VIEW).await;
        mark_initialized(&preflight, &copy).await;
        boot_twice_at(&preflight, &copy, (TARGET_VIEW, 0)).await;
        assert_eq!(certified_view(&path, &copy).await, Some(0));
    }

    /// As above, after a crash between the WAL that certified no log view
    /// and the superblock of the target. The WAL certifies a view below the
    /// creation view, which boot accepts, since it claims no log view for
    /// the copy whatever its WAL certifies.
    #[compio::test]
    async fn given_a_retained_voter_whose_wal_certifies_no_view_below_the_log_it_adopted_when_checking_should_accept_the_wal()
     {
        let root = tempfile::tempdir().unwrap();
        let (config, mut copy, dates) = retained_voter(root.path()).await;
        copy.metadata.created_view = 1;
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(copy.namespace);
        let source = adopted_beyond_the_wal(&copy, topology.cluster_id);
        crash_entering_target(&path, &copy, &source, 0).await;
        mark_initialized(&preflight, &copy).await;
        boot_twice_at(&preflight, &copy, (TARGET_VIEW, 0)).await;
    }

    /// A retained voter without a superblock whose WAL certifies a view of
    /// the source group above the target view. No record orders that view
    /// against the target, so it must not restore it.
    #[compio::test]
    async fn given_a_retained_voter_without_a_superblock_whose_wal_certifies_a_source_view_when_booting_should_restore_the_target_view()
     {
        let root = tempfile::tempdir().unwrap();
        let (config, copy, dates) = retained_voter(root.path()).await;
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(copy.namespace);
        fs::create_dir_all(&path).unwrap();
        certify_wal(&path, &copy, SOURCE_VIEW).await;
        mark_initialized(&preflight, &copy).await;
        boot_twice_at(&preflight, &copy, (TARGET_VIEW, TARGET_VIEW)).await;
    }

    /// A retained voter that recorded the target view while the log of that
    /// view was unproven, so its WAL still certifies a view of the source
    /// group above it. No prepare of the target reaches that view.
    #[compio::test]
    async fn given_a_target_record_below_a_source_view_of_the_wal_when_booting_should_restore_the_recorded_view()
     {
        let root = tempfile::tempdir().unwrap();
        let (config, copy, dates) = retained_voter(root.path()).await;
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(copy.namespace);
        let movement = copy.movement.as_ref().unwrap();
        let target = VsrState {
            view: TARGET_VIEW,
            log_view: TARGET_VIEW,
            configuration: Some(Box::new(RecordedConfiguration {
                group: copy.namespace.inner(),
                partition_incarnation: copy.metadata.created_revision,
                configuration: GroupConfiguration::try_from(&movement.target).unwrap(),
            })),
            ..source_superblock(topology.cluster_id)
        };
        crash_entering_target(&path, &copy, &target, SOURCE_VIEW).await;
        mark_initialized(&preflight, &copy).await;
        boot_twice_at(&preflight, &copy, (TARGET_VIEW, TARGET_VIEW)).await;
    }

    /// Boot `copy` of node 0 of [`retained_voter`] twice, as
    /// [`boot_retained_voter`] does, and expect each boot to restore
    /// `(view, log_view)` and to persist its superblock.
    async fn boot_twice_at(preflight: &Preflight<'_>, copy: &OwnedCopy, views: (u32, u32)) {
        let mut machines = builtin_state_machines().unwrap();
        for boot in 1..=2 {
            let loaded = boot_retained_voter(preflight, copy, &mut machines, boot).await;
            let consensus = loaded.consensus();
            assert_eq!(
                (consensus.view(), consensus.log_view()),
                views,
                "boot {boot}"
            );
            let mut persisted = false;
            for _ in 0..PERSIST_ATTEMPTS {
                persisted = loaded.persist_superblock_if_needed().await;
                if persisted {
                    break;
                }
                compio::time::sleep(Duration::from_millis(1)).await;
            }
            assert!(persisted, "boot {boot}");
        }
    }

    /// The view that the WAL of `copy` in `path` certifies.
    async fn certified_view(path: &Path, copy: &OwnedCopy) -> Option<u32> {
        let (wal, _) = PartitionPersistence::open(
            &path.join(format!("prepares-{}", copy.metadata.created_revision)),
            copy.namespace.inner(),
            copy.metadata.created_revision,
        )
        .await
        .unwrap();
        wal.certified_log_view()
    }

    /// The superblock of node 0 of [`retained_voter`] at [`SOURCE_VIEW`],
    /// which adopted a log of the source group whose head op 1 lies above
    /// the WAL that [`crash_entering_target`] leaves.
    fn adopted_beyond_the_wal(copy: &OwnedCopy, cluster: u128) -> VsrState {
        VsrState {
            adopted_view: Some(AdoptedView {
                view: SOURCE_VIEW,
                group: copy.namespace.inner(),
                partition_incarnation: copy.metadata.created_revision,
                op_head: 1,
                commit_max: 0,
                headers: Vec::new(),
            }),
            ..source_superblock(cluster)
        }
    }

    /// Node 0 of a cluster of [`NODES`], the copy of 1/1/0 that it keeps as a
    /// voter when the partition moves from nodes 0, 1 and 2 to nodes 0, 1 and
    /// 3, and the storage dates of its disk. The cut of the move committed the
    /// target group to start at [`TARGET_VIEW`].
    async fn retained_voter(root: &Path) -> (ServerConfig, OwnedCopy, StorageDates) {
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.path = root.display().to_string();
        for replica_id in 2..NODES {
            let mut node = config.cluster.nodes[1].clone();
            node.replica_id = replica_id;
            config.cluster.nodes.push(node);
        }
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        metadata.members = Some(ReplicaSet::new(&[0, 1, 2]).unwrap());
        let target = StoredConfiguration {
            epoch: 1,
            members: vec![0, 1, 3],
            incarnations: [1u128, 2, 4].map(StorageIncarnation::from).to_vec(),
        };
        let mut dates = StorageDates::read(&config.get_system_path()).await.unwrap();
        dates.incarnation = Some(target.incarnations[0]);
        let movement = MoveRecord {
            operation_id: 8,
            request_id: 1,
            namespace: namespace.inner(),
            partition_incarnation: metadata.created_revision,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target,
            primary_node: 0,
            phase: MovePhase::CutCommitted {
                cut_op: 0,
                cut_checksum: 0,
                cut_view: 0,
                target_view: TARGET_VIEW,
            },
            acked_nodes: 0,
            released_nodes: 0,
            store_checks: BTreeMap::new(),
            waived_nodes: 0,
            abandonment: None,
            retained_donors: BTreeMap::new(),
            superseded_by: None,
            created_at_us: 0,
            updated_op: 0,
            staged_nodes: 0,
        };
        let copy = OwnedCopy {
            namespace,
            metadata,
            runtime: TopicRuntimeOptions::default().into(),
            linked: false,
            movement: Some(movement),
            release_floor: None,
        };
        (config, copy, dates)
    }

    /// The superblock of node 0 of [`retained_voter`] at [`SOURCE_VIEW`] of
    /// the source group, which as a static group records no configuration.
    const fn source_superblock(cluster: u128) -> VsrState {
        VsrState {
            cluster,
            replica_id: 0,
            replica_count: 3,
            view: SOURCE_VIEW,
            log_view: SOURCE_VIEW,
            commit_max: 0,
            checkpoint_op: 0,
            checkpoint_checksum: 0,
            offset_frontier: 0,
            offset_reserved: 0,
            adopted_view: None,
            storage_recovering: false,
            configuration: None,
        }
    }

    /// Leave in `path` what a crash leaves of `copy` in node 0 of
    /// [`retained_voter`] while it entered the target: its superblock still
    /// holds `source`, and its WAL certifies `wal_view`, [`TARGET_VIEW`] once
    /// it certified the target and a view of the source before.
    async fn crash_entering_target(
        path: &Path,
        copy: &OwnedCopy,
        source: &VsrState,
        wal_view: u32,
    ) {
        fs::create_dir_all(path).unwrap();
        PingPongSuperblock::open(path)
            .await
            .unwrap()
            .write(&source.to_bytes())
            .await
            .unwrap();
        certify_wal(path, copy, wal_view).await;
    }

    /// Leave an empty WAL of `copy` in `path` that certifies `view`.
    async fn certify_wal(path: &Path, copy: &OwnedCopy, view: u32) {
        let created_revision = copy.metadata.created_revision;
        PartitionPrepareJournal::open(
            &path.join(format!("prepares-{created_revision}")),
            copy.namespace.inner(),
            created_revision,
        )
        .await
        .unwrap()
        .certify_log_view(view, 0, 0)
        .await
        .unwrap();
    }

    /// Record `copy` as initialized, outside its directory and in it, as the
    /// boot that built it did.
    async fn mark_initialized(preflight: &Preflight<'_>, copy: &OwnedCopy) {
        let created_revision = copy.metadata.created_revision;
        let initialized =
            partition_initialization_path(&preflight.config.get_system_path(), copy.namespace);
        let path = preflight.partition_directory(copy.namespace);
        for directory in [initialized, path.to_string_lossy().into_owned()] {
            fs::create_dir_all(&directory).unwrap();
            write_revision_record(&directory, CREATED_REVISION_FILE, created_revision)
                .await
                .unwrap();
        }
    }

    /// Check `copy` of node 0 of [`retained_voter`] as the storage preflight
    /// does, then load it as `boot` of the server does. Either refusing the
    /// copy fails the test.
    async fn boot_retained_voter(
        preflight: &Preflight<'_>,
        copy: &OwnedCopy,
        machines: &mut StateMachines,
        boot: u8,
    ) -> IggyPartition<Rc<IggyMessageBus>> {
        match preflight.inspect_copy(copy, machines).await {
            Ok(Verdict::Intact(_) | Verdict::Repairable(..)) => {}
            Ok(Verdict::AwaitingHistory(reason)) | Err(reason) => {
                panic!("boot {boot}: the preflight refused the copy: {reason}")
            }
            Ok(_) => panic!("boot {boot}: the copy was not judged on its files"),
        }
        let partitions = IggyPartitions::new(
            ShardId::new(0),
            preflight.partitions_config(&copy.runtime.topic),
        );
        let (loaded, _) = load_partition_or_fence(
            PartitionLoad {
                config: preflight.config,
                dates: preflight.dates,
                namespace: copy.namespace,
                partition_stats: Arc::default(),
                partition_metadata: &copy.metadata,
                topic_runtime: copy.runtime,
                cluster_id: preflight.topology.cluster_id,
                self_replica_id: 0,
            },
            GroupPlacement::committed(&copy.metadata, copy.movement.as_ref(), NODES).unwrap(),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        )
        .await
        .unwrap_or_else(|error| panic!("boot {boot} refused the copy: {error}"));
        loaded.unwrap_or_else(|| panic!("boot {boot} fenced the copy"))
    }

    #[compio::test]
    async fn given_a_singleton_with_commits_above_the_wal_when_both_policies_persist_should_refuse()
    {
        let root = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.path = root.path().display().to_string();
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        metadata.members = Some(ReplicaSet::all(1));
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates: StorageDates::default(),
            store: None,
        };
        let path = preflight.partition_directory(namespace);
        fs::create_dir_all(&path).unwrap();
        let state = VsrState {
            cluster: topology.cluster_id,
            replica_id: 0,
            replica_count: 1,
            view: 1,
            log_view: 1,
            commit_max: 2,
            checkpoint_op: 0,
            checkpoint_checksum: 0,
            offset_frontier: 0,
            offset_reserved: 0,
            adopted_view: None,
            storage_recovering: false,
            configuration: None,
        };
        PingPongSuperblock::open(&path)
            .await
            .unwrap()
            .write(&state.to_bytes())
            .await
            .unwrap();
        PartitionPrepareJournal::open(&path.join("prepares-4"), namespace.inner(), 4)
            .await
            .unwrap()
            .certify_log_view(1, 0, 0)
            .await
            .unwrap();
        let mut copy = OwnedCopy {
            namespace,
            metadata,
            runtime: TopicRuntimeOptions {
                durability: Durability::Persisted,
                consumer_offset_durability: Durability::Persisted,
                ..TopicRuntimeOptions::default()
            }
            .into(),
            linked: false,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::MissingCommits {
                commit_max: 2,
                head: 0
            })
        ));
        copy.runtime.topic.consumer_offset_durability = Durability::Replicated;
        assert!(preflight.inspect_copy(&copy, &mut machines).await.is_ok());
    }

    #[test]
    fn given_a_store_read_failure_when_classifying_a_rebuild_should_keep_the_copy_unverified() {
        for replicated in [true, false] {
            for reason in [
                RefusalReason::StoreUnverified { skipped: None },
                RefusalReason::SegmentUnread {
                    start: 5,
                    error: "timeout".into(),
                    skipped: None,
                },
            ] {
                assert!(matches!(
                    classify_history(Err(reason), replicated),
                    Ok(Verdict::ChainUnverified(_))
                ));
            }
        }
        let report = PartitionsReport {
            unverified: vec![(
                IggyNamespace::new(1, 1, 0),
                RefusalReason::StoreUnverified { skipped: None },
            )],
            ..Default::default()
        }
        .to_string();
        assert!(report.contains("assigned: 1. Intact: 0."));
        assert!(report.contains("Chain rebuild unverified: 1."));
    }

    #[compio::test]
    async fn given_a_linked_topic_when_a_tiered_copy_lacks_chain_and_log_should_need_a_peer() {
        let root = tempfile::tempdir().unwrap();
        let other_volume = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.path = root.path().display().to_string();
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let system = config.get_system_path();
        fs::create_dir_all(&system).unwrap();
        let streams = tempfile::tempdir().unwrap();
        symlink(streams.path(), config.get_streams_path()).unwrap();
        fs::create_dir_all(config.get_topics_path(1)).unwrap();
        symlink(other_volume.path(), config.get_topic_path(1, 1)).unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        let initialized = partition_initialization_path(&system, namespace);
        fs::create_dir_all(&initialized).unwrap();
        write_revision_record(
            &initialized,
            CREATED_REVISION_FILE,
            metadata.created_revision,
        )
        .await
        .unwrap();
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates: StorageDates::read(&system).await.unwrap(),
            store: None,
        };
        let path = preflight.partition_directory(namespace);
        fs::create_dir_all(&path).unwrap();
        let copy = OwnedCopy {
            namespace,
            metadata,
            runtime: TopicRuntimeOptions {
                tiered_storage: true,
                ..TopicRuntimeOptions::default()
            }
            .into(),
            linked: false,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(RefusalReason::MissingChain))
        ));
        assert!(matches!(
            classify_history(Err(RefusalReason::MissingChain), false),
            Err(RefusalReason::MissingChain)
        ));
        assert_eq!(fs::read_dir(&path).unwrap().count(), 0);
        let disk = path.with_extension("other");
        fs::rename(&path, &disk).unwrap();
        symlink(&disk, &path).unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::SymbolicLink(_))
        ));
    }

    /// The truncation covers every sealed segment of a sole copy that lost
    /// its chain, so boot starts a new chain from offset 6, and the consumer
    /// at 1 skips the offsets of the evicted segments 2 and 4.
    #[compio::test]
    async fn given_a_sole_copy_whose_consumer_needs_evicted_offsets_when_its_chain_is_lost_should_report_the_skipped_offsets()
     {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let runtime = Box::pin(evict_the_kept_segments(&config, 1, BARRIER)).await;

        let changes = match Box::pin(inspect_sole_tiered_copy(&config, runtime, 5)).await {
            Ok(Verdict::Repairable(changes, _)) => changes,
            Ok(Verdict::Intact(_)) => panic!("the copy was counted intact"),
            Ok(_) => panic!("the copy was not inspected"),
            Err(reason) => panic!("the copy was refused: {reason}"),
        };
        assert!(
            changes
                .iter()
                .any(|change| change.contains("skips the offsets 2 to 5")),
            "{changes:?}"
        );
    }

    /// As above, with the offset file of the consumer at 5 and a store past
    /// the checkpoint of the WAL that rewinds it to 1, which boot replays.
    /// A view change can discard that store, and a later one can move the
    /// consumer on, so the skip is only possible.
    #[compio::test]
    async fn given_a_sole_copy_whose_wal_rewinds_its_consumer_when_its_chain_is_lost_should_report_a_possible_skip()
     {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let runtime = Box::pin(evict_the_kept_segments(&config, 1, PASSED)).await;
        Box::pin(store_offset_past_the_checkpoint(&config, CONSUMER, BARRIER)).await;

        let changes = match Box::pin(inspect_sole_tiered_copy(&config, runtime, 5)).await {
            Ok(Verdict::Repairable(changes, _)) => changes,
            Ok(Verdict::Intact(_)) => panic!("the copy was counted intact"),
            Ok(_) => panic!("the copy was not inspected"),
            Err(reason) => panic!("the copy was refused: {reason}"),
        };
        assert!(
            changes
                .iter()
                .any(|change| change.contains("may skip the offsets 2 to 5")),
            "{changes:?}"
        );
    }

    /// The chain of the sole copy is intact, and the offset file of a
    /// consumer does not load. Boot keeps the file, and while it is there
    /// the primary deletes no stored object of the partition.
    #[compio::test]
    async fn given_a_tiered_copy_with_its_chain_when_an_offset_file_does_not_load_should_report_the_hold()
     {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let runtime = Box::pin(write_the_segments(&config, 1)).await;
        create_chain(
            &config.get_partition_path(1, 1, 0),
            &object_prefix(IggyNamespace::new(1, 1, 0), 0),
        )
        .await
        .unwrap();
        let mut record = partitions::offset_storage::encode_offset_record(1);
        record[0] ^= 1;
        fs::write(consumer_offset_path(&config, 9), record).unwrap();

        let changes = match Box::pin(inspect_sole_tiered_copy(&config, runtime, 0)).await {
            Ok(Verdict::Repairable(changes, _)) => changes,
            Ok(Verdict::Intact(_)) => panic!("the copy was counted intact"),
            Ok(_) => panic!("the copy was not inspected"),
            Err(reason) => panic!("the copy was refused: {reason}"),
        };
        assert!(
            changes.iter().any(|change| change
                .contains("keep the offset files of consumers [9], which do not load")),
            "{changes:?}"
        );
    }

    /// Boot would rebuild the chain of the sole copy from offset 4 or later,
    /// and preflight reads no store. The offset file of another consumer is
    /// damaged, and the consumer at 1 still skips at least the offsets 2 and
    /// 3.
    #[compio::test]
    async fn given_a_sole_copy_whose_chain_rebuild_is_unverified_when_a_consumer_needs_evicted_offsets_should_name_the_least_it_skips()
     {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let runtime = Box::pin(evict_the_kept_segments(&config, 1, BARRIER)).await;
        let mut record = partitions::offset_storage::encode_offset_record(1);
        record[0] ^= 1;
        fs::write(consumer_offset_path(&config, 9), record).unwrap();

        let reason = match Box::pin(inspect_sole_tiered_copy(&config, runtime, 3)).await {
            Ok(Verdict::ChainUnverified(reason)) => reason,
            Ok(_) => panic!("the copy was counted verified"),
            Err(reason) => panic!("the copy was refused: {reason}"),
        };
        assert!(
            reason.to_string().contains("skips the offsets 2 to 3"),
            "{reason}"
        );
    }

    /// As above, with a filesystem store whose root is missing, so that its
    /// listing fails.
    #[compio::test]
    async fn given_a_sole_copy_whose_store_listing_fails_when_a_consumer_needs_evicted_offsets_should_name_the_least_it_skips()
     {
        let root = tempfile::tempdir().unwrap();
        let config = solo_config(&root);
        let runtime = Box::pin(evict_the_kept_segments(&config, 1, BARRIER)).await;
        let store = (
            FsStore::foreign(root.path().join("missing-store")),
            KeyLayout::new("iggy").unwrap(),
        );

        let reason = match Box::pin(inspect_tiered_copy_with_store(
            &config,
            runtime,
            3,
            Some(store),
        ))
        .await
        {
            Ok(Verdict::ChainUnverified(reason)) => reason,
            Ok(_) => panic!("the copy was counted verified"),
            Err(reason) => panic!("the copy was refused: {reason}"),
        };
        assert!(
            matches!(reason, RefusalReason::StoreRead { .. }),
            "{reason}"
        );
        assert!(
            reason.to_string().contains("skips the offsets 2 to 3"),
            "{reason}"
        );
    }

    /// Inspect the sole copy of a tiered topic with `runtime` under `config`
    /// as preflight does without a store, under the truncation `watermark`.
    async fn inspect_sole_tiered_copy(
        config: &ServerConfig,
        runtime: TopicRuntimeOptions,
        watermark: u64,
    ) -> Result<Verdict, RefusalReason> {
        inspect_tiered_copy_with_store(config, runtime, watermark, None).await
    }

    /// As [`inspect_sole_tiered_copy`], with `store` as the store preflight
    /// reads.
    async fn inspect_tiered_copy_with_store(
        config: &ServerConfig,
        runtime: TopicRuntimeOptions,
        watermark: u64,
        store: Option<(FsStore, KeyLayout)>,
    ) -> Result<Verdict, RefusalReason> {
        let mut topology = resolve_tcp_topology(config, None, None).unwrap();
        topology.cluster_id = CLUSTER;
        let preflight = Preflight {
            config,
            topology: &topology,
            dates: StorageDates::read(&config.get_system_path()).await.unwrap(),
            store,
        };
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::now(), 0, 0);
        metadata.deleted_up_to_offset = watermark;
        metadata.first_offset_deleted = true;
        metadata.members = Some(ReplicaSet::all(1));
        let copy = OwnedCopy {
            namespace,
            metadata,
            runtime: runtime.into(),
            linked: false,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().unwrap();
        preflight.inspect_copy(&copy, &mut machines).await
    }

    #[test]
    fn given_a_damaged_receipt_when_assessing_history_should_require_a_peer_or_refuse_a_singleton()
    {
        for kind in [
            io::ErrorKind::InvalidData,
            io::ErrorKind::NotFound,
            io::ErrorKind::UnexpectedEof,
        ] {
            let error = || {
                Err(RefusalReason::RetryCheckpoint {
                    op: 4,
                    source: kind.into(),
                })
            };
            assert!(matches!(
                classify_history(error(), true),
                Ok(Verdict::AwaitingHistory(_))
            ));
            assert!(matches!(
                classify_history(error(), false),
                Err(RefusalReason::RetryCheckpoint { .. })
            ));
        }
        let denied = Err(RefusalReason::RetryCheckpoint {
            op: 4,
            source: io::ErrorKind::PermissionDenied.into(),
        });
        assert!(matches!(
            classify_history(denied, true),
            Err(RefusalReason::RetryCheckpoint { .. })
        ));
    }

    #[test]
    fn given_a_special_file_when_walking_a_partition_should_distinguish_it_from_a_symbolic_link() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("socket");
        let _socket = UnixListener::bind(&path).unwrap();
        assert!(
            matches!(super::refuse_links(root.path()),Err(RefusalReason::SpecialFile(found)) if found==path)
        );
    }

    #[compio::test]
    async fn given_a_lost_copy_when_reading_history_should_distinguish_pending_from_missing_and_stale()
     {
        let root = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.cluster.enabled = true;
        config.path = root.path().display().to_string();
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let system = config.get_system_path();
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        metadata.created_op = 3;
        let initialized = partition_initialization_path(&system, namespace);
        fs::create_dir_all(&initialized).unwrap();
        let mut dates = StorageDates::read(&system).await.unwrap();
        dates.revision = Some(5);
        dates.birth = Some(5);
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            store: None,
        };
        let path = preflight.partition_directory(namespace);
        fs::create_dir_all(&path).unwrap();
        let mut copy = OwnedCopy {
            namespace,
            metadata,
            runtime: TopicRuntimeOptions::default().into(),
            linked: false,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().unwrap();
        write_revision_record(&initialized, "history.pending", 4)
            .await
            .unwrap();
        copy.metadata.created_op = 7;
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(RefusalReason::HistoryPending))
        ));
        write_revision_record(&initialized, "history.pending", 3)
            .await
            .unwrap();
        assert!(!matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(_))
        ));
        write_revision_record(&path.to_string_lossy(), "materialization.missing", 4)
            .await
            .unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::AwaitingHistory(
                RefusalReason::MaterializationMissing
            ))
        ));
        copy.metadata.members = Some(ReplicaSet::all(1));
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::MaterializationMissing)
        ));
        copy.metadata.created_op = 3;
        write_revision_record(&path.to_string_lossy(), CREATED_REVISION_FILE, 3)
            .await
            .unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::DeletedIncarnation {
                found: 3,
                required: 4
            })
        ));
    }
}
