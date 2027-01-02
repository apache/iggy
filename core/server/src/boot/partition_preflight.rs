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
    GroupPlacement, ResolvedGroup, StorageDates, committed_checkpoint_frontier,
    decode_partition_superblock, history_record_pending, keeps_chain,
    partition_initialization_path, partition_retirement_fence, prepare_history_missing,
    read_anchors, recovered_peer_end, validate_recorded_group,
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
use iggy_object_store::{FsStore, KeyLayout, ReadOnlyStore};
use journal::durable_storage::DurableStorage;
use journal::read_only_storage::ReadOnlyStorage;
use journal::superblock::PingPongSuperblock;
use metadata::ReplicaIdentity;
use metadata::stm::cluster::MoveRecord;
use metadata::stm::stream::{Partition, Streams};
use partitions::inspection::{
    OffsetsInspection, builtin_state_machines, inspect_offsets, prepared_data_end,
    recovered_import_end, recovered_tiered_floor, staged_offset_floor, unowned_commands,
    verify_remote_segments,
};
use partitions::peer_manifests::{PEER_MANIFEST_MACHINE, PeerManifests};
use partitions::release_activation::PartitionReleaseFloor;
use partitions::segment_chain::{CHAIN_FILE, ChainRecord};
use partitions::state_machine::StateMachines;
use partitions::state_transfer::{
    ReceiptCheckpoint, ReceiptFrontier, inspect_receipt_checkpoint, materialization_is_missing,
};
use partitions::{
    CREATED_REVISION_FILE, ChainLoss, LocalFront, PartitionPathLayout, PartitionPersistence,
    PartitionRecoveryError, PartitionsConfig, RebuildFailure, RebuildInput, SegmentInspection,
    SegmentInspectionError, StoreViewRequest, WalRecoveryEvidence, chain_loss,
    inspect_wal_segments, install_backup, object_prefix, read_revision_record, read_store_view,
    rebuild_front, untrimmed_front,
};
use server_common::PartitionRuntimeOptions;
use server_common::sharding::IggyNamespace;
use std::fmt;
use std::io;
use std::ops::ControlFlow;
use std::path::{Path, PathBuf};
use std::rc::Rc;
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
    /// The WAL holds a frontier an earlier process published.
    recovered_frontier: bool,
    proven_commit: u64,
    tiered_floor: Option<u64>,
    import_end: Option<u64>,
    checkpoint_start: Option<u64>,
    committed_checkpoint_next_offset: Option<u64>,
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
    peer_prefix: Option<iggy_object_store::ObjectPrefix>,
    movement: Option<MoveRecord>,
    release_floor: Option<PartitionReleaseFloor>,
}

impl OwnedCopy {
    const fn reanchors_empty_log(&self, replicas: u8, data_end: Option<u64>) -> bool {
        self.peer_prefix.is_none()
            && replicas == 1
            && !self.runtime.topic.durability.is_persisted()
            && data_end.is_none()
    }
}

/// What the inspection of every copy shares.
struct Preflight<'a> {
    config: &'a ServerConfig,
    topology: &'a TcpTopology,
    dates: StorageDates,
    store: Option<(Rc<ReadOnlyStore>, KeyLayout)>,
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
            Rc::new(ReadOnlyStore::new(FsStore::foreign(PathBuf::from(
                &config.tiered_storage.path,
            )))),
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
        let wal_proves_history = if initialized {
            false
        } else {
            journal::PartitionPrepareJournal::published_head_with_storage(
                &located.storage,
                &located.wal_directory,
            )
            .await
            .map_err(RefusalReason::PrepareWal)?
            .is_some_and(|head| head > 0)
        };
        if (initialized || wal_proves_history) && keeps_chain(copy.runtime.topic) {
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
            }) && !WalRecoveryEvidence::has_expired_wal_tail(
                &located.effective.to_string_lossy(),
                copy.namespace,
                copy.metadata.created_revision,
            )
            .await
            .map_err(RefusalReason::PrepareWal)?
            {
                return Err(RefusalReason::MissingChain);
            }
        }
        let missing = materialization_is_missing(
            &located.effective.to_string_lossy(),
            copy.metadata.created_revision,
        )
        .await
        .map_err(RefusalReason::MaterializationRecord)?;
        let (wal, segments) = self
            .inspect_wal_and_segments(copy, &located, machines, placement, &recorded, missing)
            .await?;
        let verdict = self
            .inspect_files(
                copy,
                &located,
                recorded.state.as_ref(),
                &wal,
                segments,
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
        let rollback_source = install_backup::rollback_source_with_storage(&directory, &storage)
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
                effective: rollback_source.unwrap_or_else(|| directory.clone()),
                wal_directory: directory.join(format!("prepares-{created_revision}")),
                directory,
                storage,
                history_required,
            })),
        }
    }

    /// Validate the WAL and plan segment recovery using one read-only view.
    #[expect(
        clippy::too_many_lines,
        reason = "one pass over a single read-only view, whose WAL facts feed the segment plan"
    )]
    async fn inspect_wal_and_segments(
        &self,
        copy: &OwnedCopy,
        located: &LocatedCopy,
        machines: &mut StateMachines,
        placement: &GroupPlacement,
        recorded: &RecordedGroup,
        missing: bool,
    ) -> Result<(WalFacts, SegmentInspection), RefusalReason> {
        let replicas = placement.replica_count();
        let recovered = recorded.state.as_ref();
        let namespace = copy.namespace;
        let runtime = copy.runtime;
        let created_revision = copy.metadata.created_revision;
        let effective = located.effective.to_string_lossy();
        let evidence = WalRecoveryEvidence::read(
            &effective,
            namespace,
            created_revision,
            recovered.map_or(0, |state| state.offset_frontier),
            self.config.partition.disk_io,
        )
        .await
        .map_err(|error| RefusalReason::Segments(SegmentInspectionError::Recovery(error)))?;
        let (mut persistence, prepares) = PartitionPersistence::open_with_recovery_chain(
            &located.wal_directory,
            namespace.inner(),
            created_revision,
            located.storage.clone(),
            self.config.partition.wal_bytes_max.as_bytes_u64(),
            runtime
                .topic
                .preallocate_segments
                .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS),
            Some(&evidence),
        )
        .await
        .map_err(RefusalReason::PrepareWal)?;
        let durable_commit = recovered.map_or(0, |state| state.commit_max);
        let truncatable_prefix = persistence
            .certified_head_view()
            .is_none()
            .then(|| persistence.truncatable_certified_prefix(&prepares, replicas, durable_commit))
            .flatten();
        let certified_view = persistence
            .certified_head_view()
            .or_else(|| truncatable_prefix.map(|(view, _)| view));
        let receipt = inspect_wal_checkpoint(
            copy,
            located,
            machines,
            &persistence,
            certified_view,
            missing,
        )
        .await?;
        let checkpoint_op = persistence.checkpoint_op();
        let required =
            recorded.required_log_view(placement, &persistence, copy.metadata.created_view);
        inspect_wal_view(required, recovered, &persistence, certified_view)?;
        let (head, certified_prepares) = if let Some((_, through)) = truncatable_prefix {
            let kept = prepares.partition_point(|message| message.header().op <= through);
            (through, &prepares[..kept])
        } else {
            (persistence.head(), prepares.as_slice())
        };
        let data_end = inspect_prepared_data(copy, certified_prepares, machines, checkpoint_op)?;
        let commit_max = inspect_recorded_commit(copy, recovered, replicas, head)?;
        let proven_commit = persistence.replay_commit(certified_prepares, replicas);
        let tiered_floor =
            recovered_tiered_floor(machines, certified_prepares, checkpoint_op, proven_commit);
        let import_end =
            recovered_import_end(machines, certified_prepares, checkpoint_op, proven_commit);
        let peer_end = recovered_peer_end(
            copy.peer_prefix,
            machines.machine::<PeerManifests>(PEER_MANIFEST_MACHINE),
            &persistence,
            &prepares,
            replicas,
            recovered,
        )
        .map_err(RefusalReason::PrepareWal)?;
        let empty_reanchor = if copy.reanchors_empty_log(replicas, data_end) {
            let mint = projected_singleton_mint(
                &persistence,
                recovered,
                receipt.frontier,
                runtime.topic.geo_link_shadow,
            )
            .map_err(RefusalReason::PrepareWal)?;
            Some((mint, tiered_floor))
        } else {
            None
        };
        let segments = inspect_wal_segments(
            &self.partitions_config(&runtime.topic),
            namespace,
            &effective,
            runtime.topic,
            &located.storage,
            Rc::get_mut(&mut persistence).ok_or_else(|| {
                RefusalReason::PrepareWal(io::Error::other("inspection does not own the WAL"))
            })?,
            evidence,
            (replicas > 1).then_some(prepares.as_slice()),
            empty_reanchor,
        )
        .await
        .map_err(RefusalReason::Segments)?;
        let committed_checkpoint_next_offset = committed_checkpoint_frontier(
            &persistence,
            recovered,
            receipt.frontier,
            &prepares,
            segments.next_offset,
            copy.peer_prefix,
        )
        .map_err(RefusalReason::PrepareWal)?;
        let wal = WalFacts {
            head,
            recovered_frontier: persistence.recovered_frontier(),
            proven_commit: proven_commit.max(commit_max),
            tiered_floor,
            import_end,
            checkpoint_start: persistence
                .segment_checkpoint()
                .map(|checkpoint| checkpoint.start_offset),
            committed_checkpoint_next_offset: peer_end.or(committed_checkpoint_next_offset),
            data_end,
            owner_retirement: receipt.owner_retirement,
            staged_offset_floor: staged_offset_floor(certified_prepares, checkpoint_op),
        };
        Ok((wal, segments))
    }

    /// Check the segments and the stored offsets of the copy, and settle
    /// whether boot serves it as it is or repairs it first.
    #[expect(
        clippy::too_many_arguments,
        reason = "a lost or untrimmed chain is judged by the size of the copy's group"
    )]
    async fn inspect_files(
        &self,
        copy: &OwnedCopy,
        located: &LocatedCopy,
        state: Option<&VsrState>,
        wal: &WalFacts,
        mut segments: SegmentInspection,
        initialized: bool,
        replica_count: u8,
    ) -> Result<Verdict, RefusalReason> {
        let OwnedCopy {
            namespace, runtime, ..
        } = copy;
        let runtime = &runtime.topic;
        let partitions_config = self.partitions_config(runtime);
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
            state.filter(|_| copy.peer_prefix.is_none()).map(|state| {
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
            wal.committed_checkpoint_next_offset,
            wal.data_end,
            wal.import_end,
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
        // As boot, which counts a published frontier as history even when
        // the initialization record is gone.
        let history_published = initialized || wal.recovered_frontier;
        check_untrimmed_chain(copy, located, &segments, history_published, replica_count)?;
        let chain = if history_published && segments.missing_chain {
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
            front_gap_start: segments.first_gap_start,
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
        let view = read_store_view(&**store, layout, request)
            .await
            .map_err(|source| RefusalReason::StoreRead {
                source,
                skipped: least_skipped,
            })?;
        let anchors = read_anchors(
            &located.storage,
            &located.directory.to_string_lossy(),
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
                checkpoint_start: wal.checkpoint_start,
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

    /// How many remote segments verify against their records in the filesystem
    /// store. Any other store is counted unverified by the caller.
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
                            peer_prefix: crate::shadow_topics::peer_log_of(
                                stream, topic, namespace,
                            )
                            .map(|(_, prefix)| prefix),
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

/// Refuse, as boot does, a copy with published history whose chain file
/// records no trim point under a front it does not account for, when the
/// copy holds no segment at all. A copy that holds one serves it and
/// withholds the trim point, see [`untrimmed_front`].
fn check_untrimmed_chain(
    copy: &OwnedCopy,
    located: &LocatedCopy,
    segments: &SegmentInspection,
    history_published: bool,
    replica_count: u8,
) -> Result<(), RefusalReason> {
    let untrimmed = untrimmed_front(
        segments.front,
        segments.first_gap_start,
        copy.metadata.delete_watermark(),
        replica_count,
    );
    match untrimmed {
        Some(untrimmed)
            if history_published
                && segments.untrimmed_chain
                && segments.local_segments == 0
                && segments.remote_segments.is_empty() =>
        {
            Err(RefusalReason::Segments(SegmentInspectionError::Recovery(
                PartitionRecoveryError::Refused {
                    dir: located.effective.clone(),
                    stream_id: copy.namespace.stream_id(),
                    topic_id: copy.namespace.topic_id(),
                    partition_id: copy.namespace.partition_id(),
                    reason: untrimmed.refusal(),
                },
            )))
        }
        _ => Ok(()),
    }
}

async fn inspect_wal_checkpoint(
    copy: &OwnedCopy,
    located: &LocatedCopy,
    machines: &mut StateMachines,
    persistence: &PartitionPersistence<ReadOnlyStorage>,
    certified_view: Option<u32>,
    missing: bool,
) -> Result<ReceiptCheckpoint, RefusalReason> {
    if located.history_required && !persistence.recovered_frontier() {
        return Err(RefusalReason::MissingFrontier);
    }
    if let Some(log_view) = certified_view
        && log_view != 0
        && log_view < copy.metadata.created_view
    {
        return Err(RefusalReason::WalViewBelowCreation {
            log_view,
            created_view: copy.metadata.created_view,
        });
    }
    let checkpoint_op = persistence.checkpoint_op();
    let receipt = inspect_receipt_checkpoint(
        &located.storage,
        &located.wal_directory,
        copy.namespace.inner(),
        copy.metadata.created_revision,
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
    Ok(receipt.unwrap_or_default())
}

fn inspect_wal_view(
    required: u32,
    recovered: Option<&VsrState>,
    persistence: &PartitionPersistence<ReadOnlyStorage>,
    certified_view: Option<u32>,
) -> Result<(), RefusalReason> {
    if (recovered.is_some() || persistence.head() != 0)
        && certified_view.is_none_or(|view| view < required)
    {
        return Err(RefusalReason::UncertifiedHistory { required });
    }
    Ok(())
}

fn inspect_prepared_data(
    copy: &OwnedCopy,
    prepares: &[server_common::Message<iggy_binary_protocol::PrepareHeader>],
    machines: &StateMachines,
    checkpoint_op: u64,
) -> Result<Option<u64>, RefusalReason> {
    if let Some(command) = unowned_commands(prepares, machines).first() {
        return Err(RefusalReason::UnsupportedCommand {
            op: command.op,
            kind: command.kind,
        });
    }
    prepared_data_end(
        prepares,
        copy.namespace,
        copy.metadata.created_revision,
        checkpoint_op,
        copy.runtime,
        copy.linked,
    )
    .map_err(RefusalReason::Replay)
}

fn projected_singleton_mint(
    persistence: &PartitionPersistence<ReadOnlyStorage>,
    recovered: Option<&VsrState>,
    receipt_frontier: ReceiptFrontier,
    geo_link_shadow: bool,
) -> io::Result<u64> {
    let recorded = recovered.map_or(0, |state| {
        if geo_link_shadow {
            state.offset_frontier
        } else {
            state.offset_frontier.max(state.offset_reserved)
        }
    });
    let Some(cursor) = persistence.segment_checkpoint() else {
        return Ok(recorded);
    };
    let unproven = persistence.recovered_checkpoint_is_reserved()
        || recovered.is_some_and(|state| {
            cursor.length == 0
                && state.offset_frontier < cursor.next_offset
                && cursor.next_offset <= state.offset_reserved
        });
    // Only the linked shadow excludes unused reservation space. Its empty
    // log can be projected from the durable state and the confirmed receipt.
    if unproven {
        let op = persistence.checkpoint_op();
        let checksum = if op == 0 {
            Some(0)
        } else {
            persistence.checksum(op)
        };
        return Ok(recorded.max(receipt_frontier.confirmed(checksum)?.unwrap_or(0)));
    }
    Ok(recorded.max(cursor.next_offset))
}

fn inspect_recorded_commit(
    copy: &OwnedCopy,
    recovered: Option<&VsrState>,
    replicas: u8,
    head: u64,
) -> Result<u64, RefusalReason> {
    let commit_max = recovered.map_or(0, |state| state.commit_max);
    if replicas == 1 && commit_max > head {
        let runtime = copy.runtime.topic;
        if copy.metadata.configuration_epoch == 0
            && runtime.durability.is_persisted()
            && runtime.consumer_offset_durability.is_persisted()
        {
            return Err(RefusalReason::MissingCommits { commit_max, head });
        }
        eprintln!(
            "Warning: {} has superblock commit_max {commit_max} above the recovered WAL head {head}. Check earlier group membership and durability before restarting.",
            PartitionCopy(copy.namespace)
        );
    }
    Ok(commit_max)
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
pub async fn inspect_fixture_wal(
    load: &crate::partition_helpers::PartitionLoad<'_>,
    replicas: u8,
    linked: bool,
) -> Result<(Vec<partitions::SegmentRepair>, Option<u64>), RefusalReason> {
    let mut topology = super::topology::resolve_tcp_topology(load.config, None, None).unwrap();
    topology.cluster_id = load.cluster_id;
    topology.replica_count = replicas;
    topology.self_replica_id = load.self_replica_id;
    let preflight = Preflight {
        config: load.config,
        topology: &topology,
        dates: load.dates,
        store: None,
    };
    let copy = OwnedCopy {
        namespace: load.namespace,
        metadata: load.partition_metadata.clone(),
        runtime: load.topic_runtime,
        linked,
        peer_prefix: load.peer_prefix,
        movement: None,
        release_floor: None,
    };
    let placement = GroupPlacement::committed(&copy.metadata, None, replicas).unwrap();
    let ControlFlow::Continue(located) = preflight.locate(&copy, true, &placement).await? else {
        panic!("fixture must be on disk");
    };
    let recorded = preflight
        .superblock(&located.effective, &copy, &placement)
        .await?;
    let (wal, segments) = preflight
        .inspect_wal_and_segments(
            &copy,
            &located,
            &mut builtin_state_machines().unwrap(),
            &placement,
            &recorded,
            false,
        )
        .await?;
    located.check_verified_logs(&segments).await?;
    Ok((segments.repairs, wal.committed_checkpoint_next_offset))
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
    use iggy_object_store::{FsStore, KeyLayout, ReadOnlyStore};
    use journal::superblock::{PingPongSuperblock, SuperblockStore};
    use journal::{DurableAppend, PartitionPrepareJournal};
    use message_bus::IggyMessageBus;
    use metadata::ReplicaIdentity;
    use metadata::stm::cluster::{MovePhase, MoveRecord, StoredConfiguration};
    use metadata::stm::stream::Partition;
    use partitions::segment_chain::create_chain;
    use partitions::state_machine::StateMachines;
    use partitions::{
        CREATED_REVISION_FILE, IggyPartition, IggyPartitions, PartitionPersistence,
        PartitionRecoveryError, PartitionRecoveryRefusal, SegmentInspectionError, object_prefix,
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

    mod retained_voters;

    #[compio::test]
    async fn given_a_foreign_chain_when_inspecting_should_refuse_without_modifying_disk() {
        let root = tempfile::tempdir().unwrap();
        let mut config: ServerConfig = toml::from_str(include_str!("../../config.toml")).unwrap();
        config.path = root.path().display().to_string();
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates: StorageDates::default(),
            store: None,
        };
        let path = preflight.partition_directory(namespace);
        fs::create_dir_all(&path).unwrap();
        create_chain(&path.to_string_lossy(), &object_prefix(namespace, 3))
            .await
            .unwrap();
        let chain = partitions::segment_chain::chain_path(&path.to_string_lossy());
        let before = fs::read(&chain).unwrap();
        let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        metadata.members = Some(ReplicaSet::all(1));
        let copy = OwnedCopy {
            namespace,
            metadata,
            runtime: TopicRuntimeOptions::default().into(),
            linked: false,
            peer_prefix: None,
            movement: None,
            release_floor: None,
        };
        let mut machines = builtin_state_machines().unwrap();
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::Segments(SegmentInspectionError::Recovery(
                PartitionRecoveryError::Refused {
                    reason: PartitionRecoveryRefusal::ForeignChain { .. },
                    ..
                }
            )))
        ));
        assert_eq!(fs::read(chain).unwrap(), before);
        assert_eq!(fs::read_dir(path).unwrap().count(), 1);
    }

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
            peer_prefix: None,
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
            peer_prefix: None,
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
            peer_prefix: None,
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
            peer_prefix: None,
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
            peer_prefix: None,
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

    fn checkpoint_batch(namespace: IggyNamespace) -> Vec<u8> {
        use server_common::send_messages::{
            IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
        };

        let mut messages = IggyMessages::with_capacity(3);
        for id in 1..=3 {
            messages.push(IggyMessage {
                header: IggyMessageHeader {
                    id,
                    ..Default::default()
                },
                payload: bytes::Bytes::from_static(b"retired"),
                user_headers: None,
            });
        }
        let batch = SendMessagesOwned::from_messages(namespace, &messages).unwrap();
        let mut bytes = vec![0; iggy_binary_protocol::batch::BATCH_HEADER_SIZE];
        batch.header.encode_into(&mut bytes);
        bytes.extend_from_slice(&batch.blob);
        bytes
    }

    fn write_expiry(path: &std::path::Path, group: u64, incarnation: u64, through: u64) {
        let mut record = b"IGGYEXPR".to_vec();
        for value in [group, incarnation, through] {
            record.extend_from_slice(&value.to_le_bytes());
        }
        record.extend_from_slice(&consensus::state_artifact_checksum(&record).to_le_bytes());
        fs::write(path.join("local.expiry"), record).unwrap();
    }

    async fn interrupt_empty_tail_rebuild(
        preflight: &Preflight<'_>,
        namespace: IggyNamespace,
        revision: u64,
        runtime: &TopicRuntimeOptions,
        bytes: &[u8],
    ) {
        use journal::partition_journal::SegmentPosition;
        use partitions::create_partition_file_hierarchy;

        let dir = preflight.partition_directory(namespace);
        let paths = preflight.partitions_config(runtime);
        create_partition_file_hierarchy(1, 1, 0, &paths)
            .await
            .unwrap();
        let initialized =
            partition_initialization_path(&preflight.config.get_system_path(), namespace);
        fs::create_dir_all(&initialized).unwrap();
        for path in [&initialized, dir.to_str().unwrap()] {
            write_revision_record(path, CREATED_REVISION_FILE, revision)
                .await
                .unwrap();
        }
        let wal_directory = dir.join(format!("prepares-{revision}"));
        let retired = paths.get_messages_path(1, 1, 0, 0);
        let tail = paths.get_messages_path(1, 1, 0, 3);
        let size = bytes.len() as u64;
        fs::write(&retired, bytes).unwrap();
        let open = || PartitionPrepareJournal::open(&wal_directory, namespace.inner(), revision);
        let mut journal = open().await.unwrap();
        journal
            .enable_segment_storage(
                SegmentPosition {
                    start_offset: 0,
                    length: size,
                    next_offset: 3,
                    first_timestamp: 0,
                },
                size,
                None,
            )
            .await
            .unwrap();
        drop(journal);
        write_expiry(&dir, namespace.inner(), revision, 2);
        fs::remove_file(&retired).unwrap();
        fs::write(&tail, []).unwrap();
        // Crash after the writable WAL has synced its sweep, before boot plants the tail.
        drop(open().await.unwrap());
        assert!(!std::path::Path::new(&tail).exists());
        assert!(!std::path::Path::new(&retired).exists());
    }

    async fn load_inspected_copy(
        preflight: &Preflight<'_>,
        copy: &OwnedCopy,
    ) -> crate::partition_helpers::LoadedPartition {
        use crate::partition_helpers::{PartitionLoad, load_partition_or_fence};
        use message_bus::IggyMessageBus;
        use partitions::IggyPartitions;
        use server_common::sharding::ShardId;
        use std::rc::Rc;

        let load = PartitionLoad {
            config: preflight.config,
            dates: preflight.dates,
            namespace: copy.namespace,
            partition_stats: std::sync::Arc::default(),
            partition_metadata: &copy.metadata,
            release_floor: copy.release_floor,
            topic_runtime: copy.runtime,
            peer_prefix: copy.peer_prefix,
            cluster_id: preflight.topology.cluster_id,
            self_replica_id: preflight.topology.self_replica_id,
        };
        let partitions = IggyPartitions::new(
            ShardId::new(0),
            preflight.partitions_config(&copy.runtime.topic),
        );
        Box::pin(load_partition_or_fence(
            load,
            ReplicaSet::all(1),
            Rc::new(IggyMessageBus::new(0)),
            &partitions,
            None,
        ))
        .await
        .unwrap()
    }

    #[compio::test]
    async fn given_an_interrupted_empty_tail_rebuild_when_retrying_should_require_the_exact_expiry()
    {
        use crate::partition_helpers::ChainRecovery;

        let root = tempfile::tempdir().unwrap();
        let config = ServerConfig {
            path: root.path().to_string_lossy().into_owned(),
            ..ServerConfig::default()
        };
        let topology = resolve_tcp_topology(&config, Some(0), None).unwrap();
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut metadata = Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0);
        metadata.members = Some(ReplicaSet::all(1));
        let revision = metadata.created_revision;
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates: StorageDates::default(),
            store: None,
        };
        let dir = preflight.partition_directory(namespace);
        let bytes = checkpoint_batch(namespace);
        let size = bytes.len() as u64;
        let runtime = TopicRuntimeOptions {
            tiered_storage: true,
            durability: Durability::Replicated,
            preallocate_segments: Some(false),
            segment_size: Some(iggy_common::IggyByteSize::from(size)),
            ..Default::default()
        };
        interrupt_empty_tail_rebuild(&preflight, namespace, revision, &runtime, &bytes).await;
        let wal_directory = dir.join(format!("prepares-{revision}"));
        let saved = dir.join("saved-wal");
        let paths = preflight.partitions_config(&runtime);
        let retired = paths.get_messages_path(1, 1, 0, 0);
        let tail = paths.get_messages_path(1, 1, 0, 3);
        let copy = OwnedCopy {
            namespace,
            metadata,
            runtime: runtime.into(),
            linked: false,
            peer_prefix: None,
            movement: None,
            release_floor: None,
        };
        let group = namespace.inner();
        for (owner, incarnation, through, wal_present) in [
            (group + 1, revision, 2, true),
            (group, revision + 1, 2, true),
            (group, revision, 1, true),
            (group, revision, 3, true),
            (group, revision, 2, false),
            (group, revision, 2, true),
        ] {
            write_expiry(&dir, owner, incarnation, through);
            if !wal_present {
                fs::rename(&wal_directory, &saved).unwrap();
            }
            let exact = wal_present && (owner, incarnation, through) == (group, revision, 2);
            let result = preflight
                .inspect_copy(&copy, &mut builtin_state_machines().unwrap())
                .await;
            assert!(!std::path::Path::new(&tail).exists());
            assert!(!std::path::Path::new(&retired).exists());
            let (loaded, chain) = load_inspected_copy(&preflight, &copy).await;
            if exact {
                assert!(
                    matches!(result, Ok(Verdict::Intact(_) | Verdict::Repairable(_, _))),
                    "preflight: {:?}, boot: {chain:?}",
                    result.err()
                );
                assert_eq!(chain, ChainRecovery::Started { skipped: None });
                let loaded = loaded.unwrap();
                assert_eq!(loaded.offset_frontier(), 3);
                assert_eq!(loaded.log.segments().len(), 1);
                assert_eq!(loaded.log.active_segment().start_offset, 3);
                assert_eq!(fs::metadata(&tail).unwrap().len(), 0);
            } else {
                assert!(matches!(result, Err(RefusalReason::MissingChain)));
                assert_eq!(chain, ChainRecovery::Refused);
                assert!(loaded.is_none());
                assert!(!std::path::Path::new(&tail).exists());
            }
            assert!(!std::path::Path::new(&retired).exists());
            if !wal_present {
                assert!(!wal_directory.exists());
                fs::rename(&saved, &wal_directory).unwrap();
            }
        }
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
            peer_prefix: None,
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
            store: store.map(|(store, layout)| (Rc::new(ReadOnlyStore::new(store)), layout)),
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
            peer_prefix: None,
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
            peer_prefix: None,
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
