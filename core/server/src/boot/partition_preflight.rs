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
    GroupPlacement, STORAGE_REVISION_PENDING, StorageDates, decode_partition_superblock,
    keeps_chain, partition_initialization_path, partition_retirement_fence,
};
use crate::server_error::{
    PartitionCopy, PartitionRefusal, PartitionRefusals, RefusalReason, ServerError,
};
use crate::tiered_storage;
use configs::server::ServerConfig;
use configs::tiered_storage::TieredStorageBackend;
use consensus::VsrState;
use iggy_common::{IggyByteSize, TopicRuntimeOptions};
use iggy_object_store::{FsStore, KeyLayout};
use journal::durable_storage::DurableStorage;
use journal::partition_journal::{FRONTIER_FILE_NAME, SegmentPosition};
use journal::read_only_storage::ReadOnlyStorage;
use journal::superblock::PingPongSuperblock;
use metadata::ReplicaIdentity;
use metadata::stm::stream::{Partition, Streams};
use partitions::inspection::{
    RemoteMismatch, builtin_state_machines, inspect_offsets, inspect_retry_checkpoint,
    install_backup_path, prepared_data_end, unowned_commands, verify_remote_segments,
};
use partitions::state_machine::StateMachines;
use partitions::{
    CREATED_REVISION_FILE, PartitionPathLayout, PartitionPersistence, PartitionsConfig,
    SegmentFiles, SegmentInspection, inspect_segments, install_backup, object_prefix,
    read_revision_record,
};
use server_common::sharding::IggyNamespace;
use std::fmt;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// What the preflight found for the partition copies metadata assigns to the
/// local replica.
#[derive(Default)]
pub(super) struct PartitionsReport {
    intact: usize,
    rebuildable: Vec<(IggyNamespace, Vec<String>)>,
    deferred: Vec<(IggyNamespace, &'static str)>,
    fenced: Vec<IggyNamespace>,
    unmaterialized: Vec<IggyNamespace>,
    totals: CopyFigures,
    /// Remote segments whose store this preflight cannot read without a cloud call.
    unverified_remote: u64,
}

/// What one copy adds to the totals.
#[derive(Default, Clone, Copy)]
struct CopyFigures {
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
    Rebuildable(Vec<String>, CopyFigures),
    Deferred(&'static str),
    Fenced,
    Unmaterialized,
}

/// What the records outside a copy's directory decide.
enum Records {
    Settled(Verdict),
    /// Boot loads the copy, which this disk initialized or not.
    Initialized(bool),
}

/// Where boot finds a copy's directory.
enum Located {
    Settled(Verdict),
    Present(LocatedCopy),
}

struct LocatedCopy {
    /// The read-only view every later read goes through.
    storage: ReadOnlyStorage,
    /// The directory boot reads the segments and the superblock from.
    effective: PathBuf,
    wal_directory: PathBuf,
    history_required: bool,
}

/// What the prepare WAL of a copy recovered.
struct WalFacts {
    head: u64,
    checkpoint_op: u64,
    segment_checkpoint: Option<SegmentPosition>,
    data_end: Option<u64>,
}

struct OwnedCopy {
    namespace: IggyNamespace,
    metadata: Partition,
    runtime: TopicRuntimeOptions,
}

/// What the inspection of every copy shares.
struct Preflight<'a> {
    config: &'a ServerConfig,
    topology: &'a TcpTopology,
    dates: StorageDates,
    root: PathBuf,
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
) -> Result<PartitionsReport, ServerError> {
    refuse_retired_durability(streams)?;
    refuse_unreadable_topics(streams)?;
    let root = PathBuf::from(config.get_system_path());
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
        dates: StorageDates::read(&config.get_system_path()).await?,
        root,
        store,
    };
    let mut report = PartitionsReport::default();
    let mut refusals = Vec::new();
    for copy in owned_copies(streams, topology) {
        let mut machines = builtin_state_machines().map_err(ServerError::PartitionStateMachines)?;
        match preflight.inspect_copy(&copy, &mut machines).await {
            Ok(Verdict::Intact(figures)) => {
                report.intact += 1;
                report.add(figures);
            }
            Ok(Verdict::Rebuildable(changes, figures)) => {
                report.rebuildable.push((copy.namespace, changes));
                report.add(figures);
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
            Records::Settled(verdict) => return Ok(verdict),
            Records::Initialized(initialized) => initialized,
        };
        let located = match self.locate(copy, initialized).await? {
            Located::Settled(verdict) => return Ok(verdict),
            Located::Present(located) => located,
        };
        let state = self.superblock(&located.effective, &copy.metadata).await?;
        let wal = self.open_wal(copy, &located, machines).await?;
        self.inspect_files(copy, &located, state.as_ref(), &wal)
            .await
    }

    /// What the records outside the copy's directory decide about it, as boot
    /// reads them before it opens the directory.
    async fn records(&self, copy: &OwnedCopy) -> Result<Records, RefusalReason> {
        let metadata = &copy.metadata;
        let created_revision = metadata.created_revision;
        if metadata.configuration_epoch != 0 || metadata.transition.is_some() {
            return Ok(Records::Settled(Verdict::Deferred(
                "a move or a configuration change holds it, and the reconciler loads it",
            )));
        }
        if self.dates.revision == Some(STORAGE_REVISION_PENDING) {
            return Ok(Records::Settled(Verdict::Deferred(
                "the disk waits for its peers to prove the metadata it recovered",
            )));
        }
        let system_path = self.config.get_system_path();
        match partition_retirement_fence(&system_path, copy.namespace).await {
            Ok(Some(recorded)) if recorded > created_revision => {
                return Ok(Records::Settled(Verdict::Deferred(
                    "a newer incarnation retired it",
                )));
            }
            Ok(Some(recorded)) if recorded == created_revision => {
                return Ok(Records::Settled(Verdict::Fenced));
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
            Ok(Some(recorded)) if recorded.revision > created_revision => Ok(Records::Settled(
                Verdict::Deferred("a newer incarnation initialized it"),
            )),
            Ok(recorded) => {
                Ok(Records::Initialized(recorded.is_some_and(|recorded| {
                    recorded.revision == created_revision
                })))
            }
            Err(source) => Err(RefusalReason::InitializationRecord(source)),
        }
    }

    /// The directory of the copy as boot finds it, after an interrupted install
    /// rolls back in memory, or what boot does without one.
    async fn locate(&self, copy: &OwnedCopy, initialized: bool) -> Result<Located, RefusalReason> {
        let created_revision = copy.metadata.created_revision;
        let history_required = initialized
            || self.dates.missing_copy_needs_recovery(
                copy.metadata.created_op,
                copy.metadata.created_at.as_micros(),
                copy.metadata.replica_set(self.topology.replica_count).len(),
            );
        let directory = self.partition_directory(copy.namespace);
        let storage = ReadOnlyStorage::new(&self.root).map_err(RefusalReason::Layout)?;
        if !storage
            .exists(&directory)
            .await
            .map_err(RefusalReason::Layout)?
        {
            return if history_required {
                Err(RefusalReason::MissingCopy)
            } else {
                Ok(Located::Settled(Verdict::Unmaterialized))
            };
        }
        refuse_links(&storage, &directory).await?;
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
            Some(recorded) if recorded.revision < created_revision && history_required => {
                Err(RefusalReason::MissingCopy)
            }
            Some(recorded) if recorded.revision < created_revision => {
                Ok(Located::Settled(Verdict::Rebuildable(
                    vec![format!(
                        "remove the directory of deleted incarnation {}, and build the copy fresh",
                        recorded.revision
                    )],
                    CopyFigures::default(),
                )))
            }
            Some(recorded) if recorded.revision > created_revision => Ok(Located::Settled(
                Verdict::Deferred("its directory belongs to a newer incarnation"),
            )),
            Some(_) | None => Ok(Located::Present(LocatedCopy {
                effective: if interrupted {
                    backup
                } else {
                    directory.clone()
                },
                wal_directory: directory.join(format!("prepares-{created_revision}")),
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
    ) -> Result<WalFacts, RefusalReason> {
        let OwnedCopy {
            namespace,
            metadata,
            runtime,
        } = copy;
        let created_revision = metadata.created_revision;
        let wal_directory = &located.wal_directory;
        if located.history_required
            && !located
                .storage
                .exists(&wal_directory.join(FRONTIER_FILE_NAME))
                .await
                .map_err(RefusalReason::Layout)?
        {
            return Err(RefusalReason::MissingFrontier);
        }
        let (persistence, prepares) = PartitionPersistence::open_with_capacity(
            wal_directory,
            namespace.inner(),
            created_revision,
            located.storage.clone(),
            self.config.partition.wal_bytes_max.as_bytes_u64(),
            runtime
                .preallocate_segments
                .unwrap_or(iggy_common::DEFAULT_PREALLOCATE_SEGMENTS),
        )
        .await
        .map_err(RefusalReason::PrepareWal)?;
        if let Some(log_view) = persistence.certified_log_view()
            && log_view != 0
            && log_view < metadata.created_view
        {
            return Err(RefusalReason::WalViewBelowCreation {
                log_view,
                created_view: metadata.created_view,
            });
        }
        let wal = WalFacts {
            head: persistence.head(),
            checkpoint_op: persistence.checkpoint_op(),
            segment_checkpoint: persistence.segment_checkpoint(),
            data_end: prepared_data_end(&prepares),
        };
        drop(persistence);
        let _: bool = inspect_retry_checkpoint(
            &located.storage,
            wal_directory,
            namespace.inner(),
            created_revision,
            wal.checkpoint_op,
            machines,
        )
        .await
        .map_err(|source| RefusalReason::RetryCheckpoint {
            op: wal.checkpoint_op,
            source,
        })?;
        if let Some(command) = unowned_commands(&prepares, machines).first() {
            return Err(RefusalReason::UnsupportedCommand {
                op: command.op,
                kind: command
                    .kind
                    .map_or_else(|| "undecodable".to_owned(), |kind| kind.0.to_string()),
            });
        }
        Ok(wal)
    }

    /// Check the segments and the stored offsets of the copy, and settle
    /// whether boot serves it as it is or repairs it first.
    async fn inspect_files(
        &self,
        copy: &OwnedCopy,
        located: &LocatedCopy,
        state: Option<&VsrState>,
        wal: &WalFacts,
    ) -> Result<Verdict, RefusalReason> {
        let OwnedCopy {
            namespace, runtime, ..
        } = copy;
        let partitions_config = self.partitions_config(runtime);
        let files = if runtime.keeps_long_term_log() {
            SegmentFiles::EitherShape
        } else if keeps_chain(*runtime) {
            SegmentFiles::TieredLogs
        } else {
            SegmentFiles::Logs
        };
        let segments = inspect_segments(
            &partitions_config,
            *namespace,
            &located.effective.to_string_lossy(),
            runtime.durability.is_persisted(),
            wal.segment_checkpoint,
            files,
        )
        .await
        .map_err(RefusalReason::Segments)?;
        let offsets = inspect_offsets(&located.storage, &partitions_config, *namespace)
            .await
            .map_err(RefusalReason::Offsets)?;
        let frontier = [
            state.map(|state| state.offset_frontier),
            segments.next_offset,
            wal.segment_checkpoint
                .map(|checkpoint| checkpoint.next_offset),
            wal.data_end,
        ]
        .into_iter()
        .flatten()
        .max()
        .unwrap_or(0);
        if let Some(position) = offsets
            .positions
            .iter()
            .find(|position| position.offset >= frontier)
        {
            return Err(RefusalReason::PositionPastFrontier {
                kind: position.kind,
                id: position.id,
                offset: position.offset,
                frontier,
            });
        }
        let proven_commit = state
            .map_or(0, |state| state.commit_max)
            .max(wal.checkpoint_op);
        let figures = CopyFigures {
            local_segments: segments.local_segments,
            batches: segments.batches,
            messages: segments.messages,
            positions: offsets.positions.len() as u64,
            external_positions: offsets.external_groups as u64,
            remote_verified: self
                .verify_remote(*namespace, copy.metadata.created_revision, &segments)
                .await?,
            remote_segments: segments.remote_segments.len() as u64,
            ops_above_commit: wal.head.saturating_sub(proven_commit),
        };
        let changes: Vec<String> = located
            .storage
            .planned_changes()
            .iter()
            .map(ToString::to_string)
            .chain(segments.repairs.iter().map(ToString::to_string))
            .collect();
        Ok(if changes.is_empty() {
            Verdict::Intact(figures)
        } else {
            Verdict::Rebuildable(changes, figures)
        })
    }

    /// The superblock of the copy in `directory`, judged as boot judges it.
    async fn superblock(
        &self,
        directory: &Path,
        metadata: &Partition,
    ) -> Result<Option<VsrState>, RefusalReason> {
        let contents = PingPongSuperblock::inspect(directory)
            .await
            .map_err(|source| {
                RefusalReason::Superblock(Box::new(ServerError::PartitionSuperblockIo {
                    dir: directory.to_path_buf(),
                    source,
                }))
            })?;
        decode_partition_superblock(
            contents,
            &directory.to_string_lossy(),
            ReplicaIdentity {
                cluster: self.topology.cluster_id,
                replica_id: self.topology.self_replica_id,
                replica_count: GroupPlacement::from(
                    metadata.replica_set(self.topology.replica_count),
                )
                .replica_count(),
            },
            metadata.created_view,
        )
        .map_err(|error| RefusalReason::Superblock(Box::new(error)))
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
        .map_err(
            |RemoteMismatch {
                 start_offset,
                 finding,
             }| RefusalReason::RemoteSegment {
                start_offset,
                finding,
            },
        )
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
        self.unverified_remote += figures.remote_segments - figures.remote_verified;
    }
}

impl fmt::Display for PartitionsReport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let assigned = self.intact
            + self.rebuildable.len()
            + self.deferred.len()
            + self.fenced.len()
            + self.unmaterialized.len();
        write!(
            f,
            "Partition copies assigned: {assigned}. Intact: {}.",
            self.intact
        )?;
        write!(f, "\nRebuildable by boot: {}.", self.rebuildable.len())?;
        for (namespace, changes) in &self.rebuildable {
            write!(f, " {}: {}.", PartitionCopy(*namespace), changes.join(", "))?;
        }
        write!(f, "\nDeferred by boot: {}.", self.deferred.len())?;
        for (namespace, reason) in &self.deferred {
            write!(f, " {}: {reason}.", PartitionCopy(*namespace))?;
        }
        write!(
            f,
            "\nFenced by their retirement record: {}.",
            self.fenced.len()
        )?;
        for namespace in &self.fenced {
            write!(f, " {}.", PartitionCopy(*namespace))?;
        }
        write!(
            f,
            "\nNot yet materialized, built fresh by boot: {}.",
            self.unmaterialized.len()
        )?;
        for namespace in &self.unmaterialized {
            write!(f, " {}.", PartitionCopy(*namespace))?;
        }
        let totals = &self.totals;
        write!(
            f,
            "\nPartition totals: {} local segments, {} batches and {} messages verified, {} stored positions within the minted offsets, {} external group positions, {} prepares above the proven commit that their groups decide, remote segments {} verified and {} unverified.",
            totals.local_segments,
            totals.batches,
            totals.messages,
            totals.positions,
            totals.external_positions,
            totals.ops_above_commit,
            totals.remote_verified,
            self.unverified_remote,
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
                        owned.push(OwnedCopy {
                            namespace: IggyNamespace::new(stream.id, topic_id, partition.id),
                            metadata: partition.clone(),
                            runtime: topic.resolved.runtime,
                        });
                    }
                }
            }
        }
        owned
    })
}

/// Refuse a link anywhere under `directory`, so no later read follows one.
async fn refuse_links(storage: &ReadOnlyStorage, directory: &Path) -> Result<(), RefusalReason> {
    let mut pending = vec![directory.to_path_buf()];
    while let Some(next) = pending.pop() {
        for entry in storage
            .entries(&next)
            .await
            .map_err(RefusalReason::Layout)?
        {
            if entry.directory {
                pending.push(next.join(entry.name));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{OwnedCopy, Preflight, RefusalReason, Verdict, builtin_state_machines};
    use crate::boot::topology::resolve_tcp_topology;
    use crate::partition_helpers::StorageDates;
    use configs::server::ServerConfig;
    use consensus::ReplicaSet;
    use iggy_common::{IggyTimestamp, TopicRuntimeOptions};
    use metadata::stm::stream::Partition;
    use server_common::sharding::IggyNamespace;
    use std::fs;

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
        let preflight = Preflight {
            config: &config,
            topology: &topology,
            dates,
            root: directory.path().to_path_buf(),
            store: None,
        };
        let namespace = IggyNamespace::new(1, 1, 0);
        let mut copy = OwnedCopy {
            namespace,
            metadata: Partition::new(0, namespace.inner(), IggyTimestamp::from(1), 4, 0),
            runtime: TopicRuntimeOptions::default(),
        };
        let mut machines = builtin_state_machines().expect("the built-in machines register");
        copy.metadata.created_op = 9;
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::Unmaterialized)
        ));
        copy.metadata.created_op = 7;
        copy.metadata.members = Some(ReplicaSet::all(1));
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Ok(Verdict::Unmaterialized)
        ));
        copy.metadata.members = None;
        assert!(matches!(
            preflight.inspect_copy(&copy, &mut machines).await,
            Err(RefusalReason::MissingCopy)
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
}
