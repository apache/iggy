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

//! Capture an install phase as a file I/O job for the partition lane.

use crate::IggyPartition;
use crate::io::InstallLocalExpiry;
use crate::state_transfer::{
    InstallFilePhase, InstallPhase, OFFSET_PERSIST_CONCURRENCY, PendingInstall, final_paths,
};
use crate::types::PartitionsConfig;
use iggy_common::ConsumerKind;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeSet, HashSet};

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(crate) fn capture_install_io<Store>(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<Option<crate::PartitionIoJob<Store>>, iggy_common::IggyError> {
        if self.refuse_backup_retirement() {
            return Ok(None);
        }
        let Some(crate::iggy_partition::PendingPartitionTransition::Install(pending)) =
            self.transition.as_ref()
        else {
            return Err(iggy_common::IggyError::CannotWriteToFile);
        };
        if matches!(pending.phase, InstallPhase::RetryCheckpoint) {
            return self.capture_retry_checkpoint(pending.commit_op).map(Some);
        }
        let file_job = |job| crate::PartitionIoJob::Transfer(job);
        let (job, phase) = match &pending.phase {
            InstallPhase::StageOffsets(cursor) | InstallPhase::DiscardOffsets(cursor) => {
                Self::offset_writes_job(pending, *cursor)
            }
            InstallPhase::Backup => (
                file_job(crate::io::TransferFileJob::Backup {
                    directory: pending.partition_dir.clone(),
                    begin: true,
                    synced_files: pending.synced_files.clone(),
                    proof: None,
                }),
                InstallFilePhase::Backup,
            ),
            InstallPhase::RemoveSegments => {
                self.remove_segment_job(pending.recovery.backup_ready)?
            }
            InstallPhase::Sweep => self.sweep_job(pending),
            InstallPhase::RenameIndexes(cursor) => Self::rename_index_job(pending, *cursor),
            InstallPhase::IndexDirectory => (
                file_job(crate::io::TransferFileJob::IndexDirectory(
                    pending.partition_dir.clone(),
                )),
                InstallFilePhase::IndexDirectory,
            ),
            InstallPhase::RenameLogs(cursor) => Self::rename_log_job(pending, *cursor),
            InstallPhase::OpenSegments(cursor) => self.open_segment_job(config, pending, *cursor),
            InstallPhase::EmptyDirectory => (
                crate::PartitionIoJob::SegmentDirectory(pending.partition_dir.clone()),
                InstallFilePhase::EmptyDirectory,
            ),
            InstallPhase::OldOffsets(Some(kind)) => self.old_offsets_job(pending, *kind)?,
            // After the unlinks and before the renames, the order a committed
            // delete or store keeps.
            InstallPhase::OldOffsets(None) => self.emptied_marker_job(pending)?,
            InstallPhase::CommitOffsets(cursor) => Self::commit_offsets_job(pending, *cursor),
            InstallPhase::OffsetDirectories => self.offset_directories_job(pending)?,
            InstallPhase::FinishBackup => (
                file_job(crate::io::TransferFileJob::Backup {
                    directory: pending.partition_dir.clone(),
                    begin: false,
                    synced_files: BTreeSet::new(),
                    proof: pending.remote_proof.clone(),
                }),
                InstallFilePhase::FinishBackup,
            ),
            InstallPhase::ClearMissing => (
                file_job(crate::io::TransferFileJob::ClearMissing(
                    pending.partition_dir.clone(),
                )),
                InstallFilePhase::ClearMissing,
            ),
            InstallPhase::ReclaimRetry => self.reclaim_retry_job(pending)?,
            InstallPhase::Converge => self.converge_job(config, pending),
            InstallPhase::Drain
            | InstallPhase::Preflight(_)
            | InstallPhase::Frontier
            | InstallPhase::Publish
            | InstallPhase::RetryCheckpoint
            | InstallPhase::WalReset
            | InstallPhase::ResetDraining
            | InstallPhase::WalCertify
            | InstallPhase::CertifyDraining
            | InstallPhase::FinalFrontier
            | InstallPhase::Recheck(_)
            | InstallPhase::Submitted(_)
            | InstallPhase::Done => return Err(iggy_common::IggyError::CannotWriteToFile),
        };
        let now = self.consensus().message_bus().monotonic_micros();
        let Some(crate::iggy_partition::PendingPartitionTransition::Install(install)) =
            self.transition.as_mut()
        else {
            unreachable!("install exists");
        };
        install.last_progress_micros = now;
        install.phase = InstallPhase::Submitted(phase);
        Ok(Some(job))
    }

    fn capture_retry_checkpoint<Store>(
        &mut self,
        commit_op: u64,
    ) -> Result<crate::PartitionIoJob<Store>, iggy_common::IggyError> {
        let path = self
            .retry_checkpoint_path(commit_op)
            .map_err(|_| iggy_common::IggyError::CannotWriteToFile)?;
        let now = self.consensus().message_bus().monotonic_micros();
        let Some(crate::iggy_partition::PendingPartitionTransition::Install(install)) =
            self.transition.as_mut()
        else {
            unreachable!("install exists");
        };
        install.last_progress_micros = now;
        install.phase = InstallPhase::Submitted(InstallFilePhase::RetryCheckpoint);
        Ok(crate::PartitionIoJob::RetryCheckpoint {
            path,
            bytes: std::mem::take(&mut install.retry_checkpoint),
        })
    }

    fn offset_writes_job<Store>(
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<Store>, InstallFilePhase) {
        let end = (cursor + OFFSET_PERSIST_CONCURRENCY).min(install.planned_offsets.len());
        let writes = install.planned_offsets[cursor..end].to_vec();
        if matches!(install.phase, InstallPhase::StageOffsets(_)) {
            (
                crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::StageOffsets(writes)),
                InstallFilePhase::StageOffsets(end),
            )
        } else {
            (
                crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::DiscardOffsets(writes)),
                InstallFilePhase::DiscardOffsets(end),
            )
        }
    }

    fn remove_segment_job<Store>(
        &mut self,
        has_backup: bool,
    ) -> Result<(crate::PartitionIoJob<Store>, InstallFilePhase), iggy_common::IggyError> {
        let log = self.capture_install_log_removal()?;
        Ok((
            crate::PartitionIoJob::RemoveSegment {
                namespace: IggyNamespace::from_raw(self.consensus().group()),
                log,
                has_backup,
            },
            InstallFilePhase::RemoveSegment,
        ))
    }

    fn sweep_job<Store>(
        &self,
        install: &PendingInstall,
    ) -> (crate::PartitionIoJob<Store>, InstallFilePhase) {
        (
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::Sweep {
                directory: install.partition_dir.clone(),
                keep: install
                    .staged
                    .iter()
                    .flat_map(|meta| [meta.log_staging.clone(), meta.index_staging.clone()])
                    .collect(),
                untracked_logs: install.sweep_untracked_logs,
                sidecar_targets: install.sidecar_targets(),
                sidecars: self.install_sidecar_sweep(),
                proofs: crate::io::InstallProofs {
                    anchors: install.proofs.anchors.clone(),
                    local_expiry: match install.proofs.local_expiry {
                        Some(expiry) => InstallLocalExpiry::Replace(
                            expiry,
                            install
                                .offsets_wire
                                .reserved_append_offset
                                .map(|reserved| reserved.offset),
                        ),
                        None if install.chain.is_none() => {
                            let first = install
                                .staged
                                .first()
                                .map_or(install.next_offset, |segment| segment.start_offset);
                            self.expiry_frontier(first)
                                .map_or(InstallLocalExpiry::Clear, InstallLocalExpiry::KeepMatching)
                        }
                        None => InstallLocalExpiry::Clear,
                    },
                    retained_front: (install.chain.is_none()
                        && !self.runtime_options().keeps_long_term_log())
                    .then(|| crate::state_transfer::RetainedFront {
                        group: self.namespace().inner(),
                        incarnation: self.created_revision(),
                        first_offset: install
                            .staged
                            .first()
                            .map_or_else(|| install.append_start(), |segment| segment.start_offset),
                    }),
                },
                chain: install
                    .chain
                    .as_ref()
                    .map(|transferred| transferred.chain.encode()),
            }),
            InstallFilePhase::Sweep,
        )
    }

    fn rename_index_job<Store>(
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<Store>, InstallFilePhase) {
        let meta = &install.staged[cursor];
        let (_, to) = final_paths(&install.partition_dir, meta.start_offset);
        (
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::Rename {
                from: meta.index_staging.clone(),
                to,
                directory: None,
            }),
            InstallFilePhase::RenameIndex(cursor),
        )
    }

    fn rename_log_job<Store>(
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<Store>, InstallFilePhase) {
        let meta = &install.staged[cursor];
        let (to, _) = final_paths(&install.partition_dir, meta.start_offset);
        (
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::Rename {
                from: meta.log_staging.clone(),
                to,
                directory: install.directory_handle.clone(),
            }),
            InstallFilePhase::RenameLog(cursor),
        )
    }

    fn open_segment_job<Store>(
        &self,
        config: &PartitionsConfig,
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<Store>, InstallFilePhase) {
        let job = if cursor == install.staged.len() {
            crate::PartitionIoJob::EmptySegment(
                self.prepare_empty_segment(config, install.append_start()),
            )
        } else {
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::OpenSegment(
                crate::io::OpenSegmentJob {
                    directory: install.partition_dir.clone(),
                    meta: install.staged[cursor].clone(),
                    segment_size: self.effective_segment_size(),
                    durability: self.durability(),
                    preallocate: self.effective_preallocate_segments(config),
                    bodies: self.uses_segment_bodies(),
                    active: cursor + 1 == install.staged.len() && !install.plant_empty_tail,
                },
            ))
        };
        (job, InstallFilePhase::OpenSegment(cursor))
    }

    fn old_offsets_job<Store>(
        &self,
        install: &PendingInstall,
        consumer_kind: ConsumerKind,
    ) -> Result<(crate::PartitionIoJob<Store>, InstallFilePhase), iggy_common::IggyError> {
        // Replacements atomically overwrite their old files, so only keys
        // absent from the plan are unlinked.
        let mut retained: Vec<u32> = install
            .planned_offsets
            .iter()
            .filter(|write| write.kind == consumer_kind)
            .map(|write| write.id)
            .collect();
        retained.sort_unstable();
        Ok((
            self.capture_offset_cleanup(consumer_kind, retained)?,
            InstallFilePhase::OldOffsets(consumer_kind),
        ))
    }

    fn emptied_marker_job<Store>(
        &self,
        install: &PendingInstall,
    ) -> Result<(crate::PartitionIoJob<Store>, InstallFilePhase), iggy_common::IggyError> {
        Ok((
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::EmptiedMarker {
                path: self
                    .emptied_marker_path()
                    .ok_or(iggy_common::IggyError::CannotWriteToFile)?,
                emptied_at: install.emptied_at,
            }),
            InstallFilePhase::EmptiedMarker,
        ))
    }

    fn commit_offsets_job<Store>(
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<Store>, InstallFilePhase) {
        let end = (cursor + OFFSET_PERSIST_CONCURRENCY).min(install.planned_offsets.len());
        (
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::CommitOffsets(
                install.planned_offsets[cursor..end]
                    .iter()
                    .map(|write| write.path.clone())
                    .collect(),
            )),
            InstallFilePhase::CommitOffsets { start: cursor, end },
        )
    }

    /// The parent syncs after every kind: a kind directory created since
    /// its last sync is not durable until `offsets/` is, and once the WAL
    /// restarts at this install nothing replays the files inside it.
    fn offset_directories_job<Store>(
        &self,
        install: &PendingInstall,
    ) -> Result<(crate::PartitionIoJob<Store>, InstallFilePhase), iggy_common::IggyError> {
        let paths = ConsumerKind::ALL.map(|kind| {
            install.offset_dirs_changed[kind.index()]
                .then(|| self.consumer_offsets_dir(kind).map(str::to_owned))
                .flatten()
        });
        if paths
            .iter()
            .zip(install.offset_dirs_changed)
            .any(|(path, changed)| changed && path.is_none())
        {
            return Err(iggy_common::IggyError::CannotSyncFile);
        }
        Ok((
            crate::PartitionIoJob::OffsetDirectories(crate::io::OffsetDirectoriesIoJob {
                paths,
                attempted: install.offset_dirs_changed,
                #[cfg(test)]
                fault: None,
            }),
            InstallFilePhase::OffsetDirectories,
        ))
    }

    fn reclaim_retry_job<Store>(
        &self,
        install: &PendingInstall,
    ) -> Result<(crate::PartitionIoJob<Store>, InstallFilePhase), iggy_common::IggyError> {
        Ok((
            crate::PartitionIoJob::ReclaimRetryCheckpoints {
                current: self
                    .retry_checkpoint_path(install.commit_op)
                    .map_err(|_| iggy_common::IggyError::CannotDeleteFile)?,
                keep_current: true,
            },
            InstallFilePhase::ReclaimRetry,
        ))
    }

    fn converge_job<Store>(
        &self,
        config: &PartitionsConfig,
        install: &PendingInstall,
    ) -> (crate::PartitionIoJob<Store>, InstallFilePhase) {
        (
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::Converge {
                directory: install.partition_dir.clone(),
                offset_directories: ConsumerKind::ALL
                    .map(|kind| self.consumer_offsets_dir(kind).map(str::to_owned)),
                emptied_marker: self.emptied_marker_path(),
                files: Box::new(crate::io::ConvergenceFiles {
                    stranded_offsets: ConsumerKind::ALL.map(|kind| {
                        let capacity = self.consumer_offset_capacity_for(kind);
                        let mut known = HashSet::with_capacity(capacity.stranded_count());
                        capacity.extend_stranded_ids(&mut known);
                        known
                    }),
                    sidecars: self.install_sidecar_sweep(),
                }),
                segment: self
                    .prepare_empty_segment(config, install.recovery.established.next_offset),
            }),
            InstallFilePhase::Converge,
        )
    }
}
