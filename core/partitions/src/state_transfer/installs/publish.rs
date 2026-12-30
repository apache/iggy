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

//! Install file completion handlers and state publication.

use crate::consumer_offset_capacity::DurableOffsetState;
use crate::iggy_partition::PendingPartitionTransition;
use crate::state_transfer::{
    InstallDisposition, InstallFilePhase, InstallPhase, PartitionInstallError,
    PartitionStateTransferOffer, PendingInstall, ReuseScanMemo, SegmentChecksumMemo,
    TransferredChain,
};
use crate::{IggyPartition, LinkGeneration};
use consensus::{Consensus as _, Sequencer as _};
use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::iobuf::Owned;
use std::num::NonZeroU64;
use std::rc::Rc;
use std::sync::atomic::Ordering;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    pub(crate) fn accept_install_io(&mut self, result: crate::PartitionIoResult) {
        let Some(PendingPartitionTransition::Install(mut install)) = self.transition.take() else {
            return;
        };
        self.note_install_progress(&mut install);
        let submitted = std::mem::replace(&mut install.phase, InstallPhase::Done);
        let outcome = match (submitted, result) {
            (
                InstallPhase::Submitted(phase),
                crate::PartitionIoResult::Transfer(crate::io::TransferFileResult::Finished(
                    outcome,
                )),
            ) => self.accept_finished_install_phase(&mut install, &phase, outcome),
            (
                InstallPhase::Submitted(InstallFilePhase::Sweep),
                crate::PartitionIoResult::Transfer(crate::io::TransferFileResult::Swept(outcome)),
            ) => outcome.map(|sidecars| {
                self.accept_install_sidecar_sweep(&sidecars);
                InstallPhase::RenameIndexes(0)
            }),
            (
                InstallPhase::Submitted(InstallFilePhase::RemoveSegment),
                crate::PartitionIoResult::SegmentRemoved(outcome),
            ) => self.accept_install_unlink(&install, outcome),
            (
                InstallPhase::Submitted(InstallFilePhase::IndexDirectory),
                crate::PartitionIoResult::Transfer(crate::io::TransferFileResult::Directory(
                    outcome,
                )),
            ) => Self::accept_index_directory(&mut install, outcome),
            (
                InstallPhase::Submitted(InstallFilePhase::OpenSegment(cursor)),
                crate::PartitionIoResult::Transfer(crate::io::TransferFileResult::Opened(outcome)),
            ) => outcome.map(|segment| {
                self.accept_empty_segment(segment);
                InstallPhase::OpenSegments(cursor + 1)
            }),
            (
                InstallPhase::Submitted(InstallFilePhase::OpenSegment(_)),
                crate::PartitionIoResult::EmptySegment(outcome),
            ) => self.accept_installed_empty_segment(&install, outcome),
            (
                InstallPhase::Submitted(InstallFilePhase::EmptyDirectory),
                crate::PartitionIoResult::SegmentDirectory(outcome),
            ) => self.accept_segment_directory(&mut install, outcome),
            (
                InstallPhase::Submitted(InstallFilePhase::OldOffsets(consumer_kind)),
                crate::PartitionIoResult::OffsetCleanup(outcome),
            ) => self.accept_old_offsets(&mut install, consumer_kind, outcome),
            (
                InstallPhase::Submitted(InstallFilePhase::OffsetDirectories),
                crate::PartitionIoResult::OffsetDirectories(result),
            ) => self
                .accept_offset_directories(&result)
                .inspect(|_| install.offset_dirs_changed.fill(false)),
            (
                InstallPhase::Submitted(InstallFilePhase::RetryCheckpoint),
                crate::PartitionIoResult::RetryCheckpoint(outcome),
            ) => self.accept_retry_checkpoint(&install, outcome),
            (
                InstallPhase::Submitted(InstallFilePhase::ReclaimRetry),
                crate::PartitionIoResult::ReclaimRetryCheckpoints(outcome),
            ) => {
                if let Err(error) = outcome {
                    tracing::warn!(target: "partitions::state_transfer", %error, namespace_raw = self.consensus().group(), "cannot reclaim obsolete receipt checkpoints after install");
                }
                Ok(InstallPhase::FinalFrontier)
            }
            (
                InstallPhase::Submitted(InstallFilePhase::Converge),
                crate::PartitionIoResult::Transfer(crate::io::TransferFileResult::Converged {
                    segment,
                    stranded,
                    released,
                    sidecars,
                }),
            ) => {
                if segment.is_ok() {
                    self.accept_install_sidecar_sweep(&sidecars);
                }
                Ok(self.accept_converged(&mut install, segment, stranded, released))
            }
            _ => Err(PartitionInstallError::SwapIo {
                path: install.partition_dir.clone(),
                source: std::io::Error::other(
                    "transfer completion did not match its captured phase",
                ),
            }),
        };
        match outcome {
            Ok(phase) => install.phase = phase,
            Err(error) => self.fail_install(&mut install, error),
        }
        self.transition = Some(PendingPartitionTransition::Install(install));
    }

    fn accept_install_unlink(
        &mut self,
        install: &PendingInstall,
        outcome: Result<(), iggy_common::IggyError>,
    ) -> Result<InstallPhase, PartitionInstallError> {
        outcome.map_err(|source| PartitionInstallError::SegmentOpen {
            path: install.partition_dir.clone(),
            source,
        })?;
        self.accept_install_log_unlink();
        Ok(InstallPhase::RemoveSegments)
    }

    fn accept_finished_install_phase(
        &mut self,
        install: &mut PendingInstall,
        phase: &InstallFilePhase,
        outcome: Result<(), PartitionInstallError>,
    ) -> Result<InstallPhase, PartitionInstallError> {
        match outcome {
            Ok(()) => Ok(self.finished_install_phase(install, phase)),
            Err(error) if matches!(phase, InstallFilePhase::ClearMissing) => {
                // The install is already published. Keep its recovery marker
                // without rolling back or fencing the installed data.
                install.failure = Some(error);
                Ok(InstallPhase::Done)
            }
            Err(error) => Err(error),
        }
    }

    /// The phase that follows a transfer file job that finished without error.
    fn finished_install_phase(
        &mut self,
        install: &mut PendingInstall,
        phase: &InstallFilePhase,
    ) -> InstallPhase {
        match *phase {
            InstallFilePhase::StageOffsets(end) => InstallPhase::StageOffsets(end),
            InstallFilePhase::DiscardOffsets(end) => InstallPhase::DiscardOffsets(end),
            InstallFilePhase::Backup => {
                install.recovery.backup_ready = true;
                InstallPhase::Preflight(None)
            }
            InstallFilePhase::RenameIndex(cursor) => InstallPhase::RenameIndexes(cursor + 1),
            InstallFilePhase::RenameLog(cursor) => InstallPhase::RenameLogs(cursor + 1),
            InstallFilePhase::EmptiedMarker => {
                self.clear_install_offsets(install.emptied_at);
                InstallPhase::CommitOffsets(0)
            }
            InstallFilePhase::CommitOffsets { start, end } => {
                for write in &install.planned_offsets[start..end] {
                    self.publish_persisted_offset(
                        write.kind,
                        write.id,
                        write.value,
                        write.generation,
                        write.path.clone(),
                    );
                    install.offset_dirs_changed[write.kind.index()] = true;
                }
                InstallPhase::CommitOffsets(end)
            }
            InstallFilePhase::FinishBackup => {
                install.recovery.backup_ready = false;
                if install.failure.is_some() {
                    install.recovery.disposition = InstallDisposition::Prepared;
                    InstallPhase::DiscardOffsets(0)
                } else {
                    InstallPhase::ClearMissing
                }
            }
            InstallFilePhase::ClearMissing => {
                self.materialization_missing = false;
                self.refresh_recovered_log_complete();
                InstallPhase::Done
            }
            InstallFilePhase::RemoveSegment
            | InstallFilePhase::Sweep
            | InstallFilePhase::IndexDirectory
            | InstallFilePhase::OpenSegment(_)
            | InstallFilePhase::EmptyDirectory
            | InstallFilePhase::OldOffsets(_)
            | InstallFilePhase::OffsetDirectories
            | InstallFilePhase::RetryCheckpoint
            | InstallFilePhase::ReclaimRetry
            | InstallFilePhase::Converge => {
                unreachable!("transfer file result matches captured phase")
            }
        }
    }

    fn accept_index_directory(
        install: &mut PendingInstall,
        outcome: std::io::Result<crate::WalFile>,
    ) -> Result<InstallPhase, PartitionInstallError> {
        outcome
            .map(|directory| {
                install.directory_handle = Some(directory);
                InstallPhase::RenameLogs(0)
            })
            .map_err(|source| PartitionInstallError::SwapIo {
                path: install.partition_dir.clone(),
                source,
            })
    }

    fn accept_installed_empty_segment(
        &mut self,
        install: &PendingInstall,
        outcome: Result<crate::io::InstalledSegment, iggy_common::IggyError>,
    ) -> Result<InstallPhase, PartitionInstallError> {
        outcome
            .map(|segment| {
                self.accept_empty_segment(segment);
                InstallPhase::EmptyDirectory
            })
            .map_err(|source| PartitionInstallError::SegmentOpen {
                path: install.partition_dir.clone(),
                source,
            })
    }

    fn accept_segment_directory(
        &mut self,
        install: &mut PendingInstall,
        outcome: std::io::Result<()>,
    ) -> Result<InstallPhase, PartitionInstallError> {
        outcome.map_err(|source| PartitionInstallError::SwapIo {
            path: install.partition_dir.clone(),
            source,
        })?;
        self.retire_install_journal(install)
    }

    pub(super) fn retire_install_journal(
        &mut self,
        install: &mut PendingInstall,
    ) -> Result<InstallPhase, PartitionInstallError> {
        // Segment I/O can yield after the frontier check. Revalidate at the
        // last point at which a newly committed prepare is still repairable.
        self.check_held_ops(install.commit_op, false)?;
        self.clear_install_journal(install);
        Ok(InstallPhase::OldOffsets(Some(ConsumerKind::Consumer)))
    }

    fn accept_old_offsets(
        &self,
        install: &mut PendingInstall,
        consumer_kind: ConsumerKind,
        outcome: crate::io::OffsetCleanupIoResult,
    ) -> Result<InstallPhase, PartitionInstallError> {
        let kind = consumer_kind.index();
        let capacity = self.consumer_offset_capacity_for(consumer_kind);
        install.offset_dirs_changed[kind] |= outcome.changed;
        for id in outcome.released {
            capacity.clear_stranded(id);
        }
        for id in &outcome.failed {
            capacity.record_stranded(*id);
        }
        if let Some(source) = outcome.scan_error {
            Err(PartitionInstallError::SwapIo {
                path: self
                    .consumer_offsets_dir(consumer_kind)
                    .unwrap_or_default()
                    .to_owned(),
                source,
            })
        } else if let Some(id) = outcome.failed.first() {
            Err(PartitionInstallError::OffsetPersistence {
                path: self
                    .persisted_offset_path(consumer_kind, *id)
                    .unwrap_or_default(),
                source: iggy_common::IggyError::CannotDeleteFile,
            })
        } else {
            Ok(InstallPhase::OldOffsets(
                crate::iggy_partition::next_consumer_kind(consumer_kind),
            ))
        }
    }

    fn accept_offset_directories(
        &self,
        result: &crate::io::OffsetDirectoriesIoResult,
    ) -> Result<InstallPhase, PartitionInstallError> {
        ConsumerKind::ALL
            .into_iter()
            .find(|kind| result.failed[kind.index()])
            .map_or(Ok(InstallPhase::Publish), |kind| {
                Err(PartitionInstallError::SwapIo {
                    path: self
                        .consumer_offsets_dir(kind)
                        .unwrap_or_default()
                        .to_owned(),
                    source: std::io::Error::other("consumer offset directory sync failed"),
                })
            })
    }

    fn accept_retry_checkpoint(
        &self,
        install: &PendingInstall,
        outcome: std::io::Result<()>,
    ) -> Result<InstallPhase, PartitionInstallError> {
        outcome
            .map(|()| InstallPhase::WalReset)
            .map_err(|source| PartitionInstallError::SwapIo {
                path: self.retry_checkpoint_path(install.commit_op).map_or_else(
                    |_| install.partition_dir.clone(),
                    |path| path.display().to_string(),
                ),
                source,
            })
    }

    /// The phase after the converge. A failed empty segment records
    /// [`PartitionInstallError::ConvergeFailed`] and ends the install.
    fn accept_converged(
        &mut self,
        install: &mut PendingInstall,
        segment: Result<crate::io::InstalledSegment, iggy_common::IggyError>,
        stranded: Option<(ConsumerKind, u32)>,
        released: Vec<(ConsumerKind, u32)>,
    ) -> InstallPhase {
        self.clear_converged_state(install, segment.is_err());
        for (kind, id) in released {
            self.consumer_offset_capacity_for(kind).clear_stranded(id);
        }
        if let Some((kind, id)) = stranded {
            self.consumer_offset_capacity_for(kind).record_stranded(id);
        }
        match segment {
            Ok(segment) => {
                self.accept_empty_segment(segment);
                self.stats.increment_segments_count(1);
                InstallPhase::FinalFrontier
            }
            Err(source) => {
                // No active segment was planted. Keep admission closed until
                // a later install materializes a usable history.
                self.materialization_missing = true;
                self.consensus().begin_storage_recovery();
                install.failure = Some(PartitionInstallError::ConvergeFailed {
                    source,
                    frontier: self.offset_frontier(),
                });
                InstallPhase::Done
            }
        }
    }

    fn clear_install_journal(&mut self, install: &mut PendingInstall) {
        let journal = &self.log.journal().inner;
        // A failed install can end the transition after this wipe. Retain
        // evidence of local protected ops, not the peer's offered commit.
        let ceiling = self.install_protected_op_ceiling();
        let protected = if journal.holds_op(ceiling) {
            ceiling
        } else {
            journal.held_below(ceiling).unwrap_or(0)
        };
        if self.consensus().replica_count() > 1 {
            install.cleared_journal_head = install
                .cleared_journal_head
                .max(journal.last_repairable_op().unwrap_or(0));
            if install.cleared_journal_head > install.commit_op {
                self.consensus().begin_storage_recovery();
            }
        }
        journal.clear_all();
        self.retain_discarded_install_op(protected);
        self.reset_proof_walk_memory();
        self.log.journal_mut().info = crate::log::JournalInfo::default();
        self.consensus().note_journal_mutation();
    }

    /// Clear the offset table for the installed one, which keeps `emptied_at`.
    pub(super) fn clear_install_offsets(&mut self, emptied_at: u64) {
        self.preserve_install_offset_count();
        self.consumer_offsets.get_mut().clear();
        self.consumer_group_offsets.get_mut().clear();
        self.last_polled_offsets.get_mut().clear();
        self.durable_consumer_offsets.clear();
        self.durable_consumer_offsets.set_emptied_at(emptied_at);
        self.explicit_offset_stores
            .clear(self.consensus().message_bus().monotonic_micros());
        self.pending_consumer_offset_commits.clear();
        for kind in ConsumerKind::ALL {
            self.consumer_offset_capacity_for(kind)
                .rebuild(&self.durable_consumer_offsets, std::iter::empty());
        }
    }

    /// Publish an offset whose file at `path` already holds `value` and the
    /// link `generation`. An install and the boot clamp both end a file write
    /// with it.
    pub(crate) fn publish_persisted_offset(
        &self,
        kind: ConsumerKind,
        id: u32,
        value: u64,
        generation: LinkGeneration,
        path: String,
    ) {
        let entry = ConsumerOffset::new(kind, id, value, path);
        match kind {
            ConsumerKind::Consumer => {
                let _: Option<ConsumerOffset> = self
                    .consumer_offsets
                    .borrow_mut()
                    .insert(id as usize, entry);
            }
            ConsumerKind::ConsumerGroup => {
                let _: Option<ConsumerOffset> = self
                    .consumer_group_offsets
                    .borrow_mut()
                    .insert(ConsumerGroupId(id as usize), entry);
            }
            // Recorded below: the durable table is the only store of an external offset.
            ConsumerKind::ExternalGroup => {}
        }
        let _: bool = self.durable_consumer_offsets.record_state(
            kind,
            id,
            DurableOffsetState {
                committed_offset: value,
                persisted_high_water: value,
                generation,
            },
        );
        self.consumer_offset_capacity_for(kind).clear_stranded(id);
    }

    pub(super) fn publish_and_advance_install(&mut self, install: &mut PendingInstall) {
        if let Some(retry_table) = install.retry_table.take() {
            *self.dedup_mut() = retry_table;
        }
        // Checked before the install began, so only a machine that refuses a
        // snapshot it produced fails here.
        if let Err(error) =
            self.restore_machines(install.offsets_wire.machines.as_ref(), install.commit_op)
        {
            tracing::error!(
                target: "partitions::state_transfer",
                namespace_raw = self.consensus().group(),
                commit_op = install.commit_op,
                %error,
                "cannot install the transferred state machines"
            );
            self.fatal = Some(crate::types::FatalCommit {
                namespace_raw: self.consensus().group(),
                op: install.commit_op,
                operation: None,
            });
        }
        self.restore_producers(std::mem::take(&mut install.offsets_wire.producers));
        self.required_metadata_frontier = self
            .required_metadata_frontier
            .max(install.offsets_wire.required_metadata_frontier);
        self.retirement_paid_through = self
            .retirement_paid_through
            .max(install.offsets_wire.retirement_paid_through);
        self.consumer_group_owners = install
            .offsets_wire
            .owners
            .iter()
            .map(|installed| (installed.installation.group_id, *installed))
            .collect();
        self.consumer_group_polls.clear();
        self.history_transition = install.offsets_wire.history_transition;
        self.owner_retirement
            .clone_from(&install.offsets_wire.owner_retirement);
        let end = install.next_offset.saturating_sub(1);
        self.offset.store(end, Ordering::Release);
        self.dirty_offset
            .store(install.append_start().saturating_sub(1), Ordering::Relaxed);
        self.set_offset_space_used(install.next_offset > 0);
        if install.offsets_wire.reserved_append_offset.is_some() {
            self.note_append_live();
        }
        self.recovered_durable_offset = install.staged.last().map(|meta| meta.end_offset);
        self.installed_frontier = NonZeroU64::new(install.next_offset);
        // Each staged log matched its manifest checksum, so a later offer or
        // reuse scan can trust these stamps without reading the files.
        let mut memos: std::collections::HashMap<u64, SegmentChecksumMemo> = install
            .staged
            .iter()
            .map(|meta| {
                (
                    meta.start_offset,
                    SegmentChecksumMemo::Stamped {
                        len: meta.size,
                        checksum: meta.checksum,
                    },
                )
            })
            .collect();
        // The active segment grows after the install, and its first append
        // drops a stamp, so the next transfer after it seals pulls it whole.
        // The hasher of its spill extends with each append instead.
        if let Some(spilled) = self.spilled_hasher.borrow_mut().take()
            && !install.plant_empty_tail
            && let Some(active) = install.staged.last()
            && spilled.start_offset == active.start_offset
            && spilled.size == active.size
            && spilled.hasher.finish() == active.checksum
        {
            let _: Option<SegmentChecksumMemo> = memos.insert(
                active.start_offset,
                SegmentChecksumMemo::Hashing {
                    hashed_len: active.size,
                    hasher: spilled.hasher,
                },
            );
        }
        *self.segment_checksum_cache.borrow_mut() = memos;
        if self.peer_log().is_some() {
            // The swap kept the shadow's segment list. Apply only the committed delta.
            self.follow_committed_peer_manifest();
        } else {
            self.publish_installed_segments(install);
        }
        self.stats.set_current_offset(end);
        self.forget_whole_end();
        self.clear_install_offset_count();
        install.phase = InstallPhase::RetryCheckpoint;
    }

    /// Keep the transferred chain, and count every installed segment, the
    /// remote ones included.
    fn publish_installed_segments(&mut self, install: &mut PendingInstall) {
        self.drop_segment_chain();
        let remote_messages = install.chain.as_ref().map_or(0, |chain| {
            chain
                .remote
                .iter()
                .map(|segment| segment.end_offset - segment.start_offset + 1)
                .sum::<u64>()
        });
        // No later step reads the chain, so the partition takes the reduced
        // form instead of walking the records again.
        if let Some(chain) = install.chain.take()
            && let Err(error) = self.adopt_live_chain(chain.live)
        {
            // The chain was checked against this partition before the install
            // began, so only a programming error lands here.
            tracing::error!(
                target: "partitions::state_transfer",
                namespace_raw = self.consensus().group(),
                %error,
                "cannot keep the transferred segment chain"
            );
        }
        self.stats.zero_out_all();
        self.forget_evicted_copies();
        #[expect(
            clippy::expect_used,
            reason = "the log holds the staged segments, one manifest entry each, which \
                      `STATE_MANIFEST_ENTRIES_MAX` caps at 2^16, and the chain's remote ones, \
                      which the shard caps at `CHAIN_ARTIFACT_LEN_MAX` (2^20 records)"
        )]
        self.stats.increment_segments_count(
            u32::try_from(self.log.segments().len()).expect("manifest segment count fits u32"),
        );
        self.stats.increment_size_bytes(install.size_bytes);
        self.stats.increment_messages_count(
            install
                .staged
                .iter()
                .map(|meta| meta.end_offset - meta.start_offset + 1)
                .sum::<u64>()
                + remote_messages,
        );
    }

    pub(super) fn publish_installed_consensus(&mut self, install: &mut PendingInstall) {
        if self.materialization_missing {
            self.consensus().begin_storage_recovery();
        }
        if !install.offsets_wire.checkpoint_prepare.is_empty() {
            if self
                .log
                .journal()
                .inner
                .restore_checkpoint_prepare(
                    install.commit_op,
                    Owned::<4096>::copy_from_slice(&install.offsets_wire.checkpoint_prepare).into(),
                    None,
                )
                .is_err()
            {
                self.fail_install(install, PartitionInstallError::RepairFloorFull);
                return;
            }
            self.consensus().note_journal_mutation();
        }
        self.recover_install_tail(install, install.commit_op);
        self.consensus()
            .install_checkpoint(install.commit_op, install.offsets_wire.prepare_checksum);
        self.observe_restored_timestamp(install.commit_op);
        // The cleared journal and pipeline held any unapplied install, and the
        // checkpoint already carries every owner installed up to commit_op.
        self.pending_owner_install.set(None);
        self.owner_install_barrier = 0;
        self.observed_view = self.consensus().view();
        self.set_repair(None);
        self.forget_recovered_commit();
        let _: Option<Rc<PartitionStateTransferOffer>> =
            self.transfer_offer_cache.borrow_mut().take();
        self.forget_whole_end();
    }

    fn recover_install_tail(&self, install: &PendingInstall, checkpoint: u64) {
        let consensus = self.consensus();
        let head = consensus
            .sequencer()
            .current_sequence()
            .max(install.cleared_journal_head);
        if install.cleared_journal_head > checkpoint {
            consensus.begin_storage_recovery();
        }
        if checkpoint < head
            && consensus.is_storage_recovering()
            && consensus.is_normal()
            && !(consensus.view_log_unproven()
                && consensus.with_pending_view_log(|log| log.op_head >= head) == Some(true))
        {
            consensus.begin_view_probe();
        }
    }

    fn clear_converged_state(&mut self, install: &mut PendingInstall, retry_unlinks: bool) {
        self.invalidate_poll_history();
        self.invalidate_segment_reads();
        if retry_unlinks {
            // Convergence can fail before reaching the remaining live files.
            while self.queue_live_install_removal() {}
        } else {
            while self.log.retire_front().is_some() {}
            self.clear_install_removals();
        }
        self.forget_peer_segments();
        // Failed replacement restores the applied history. Keep acknowledged
        // prepares above that point for repair, even ones covered by the offer.
        if self
            .check_held_journal(self.consensus().commit_min())
            .is_ok()
        {
            self.clear_install_journal(install);
        } else {
            self.materialization_missing = true;
            self.consensus().begin_storage_recovery();
        }
        self.recover_install_tail(install, self.consensus().commit_min());
        // The journal wipe took the bodies of the pipeline's prepares, and its
        // queued requests were admitted under the history retired above.
        self.consensus().clear_pipeline();
        self.clear_install_offsets(0);
        // Convergence discarded the unpublished table. Keep evidence of lost
        // offsets, but an originally empty table must not mask later commits.
        if self.install_local_offset_count() == 0 {
            self.clear_install_offset_count();
        }
        self.segment_checksum_cache.borrow_mut().clear();
        self.drop_segment_chain();
        let _: Option<ReuseScanMemo> = self.reuse_scan_memo.borrow_mut().take();
        let frontier = install.recovery.established.next_offset;
        let end = frontier.saturating_sub(1);
        self.offset.store(end, Ordering::Release);
        self.dirty_offset.store(end, Ordering::Relaxed);
        self.set_offset_space_used(frontier > 0);
        self.recovered_durable_offset = None;
        self.installed_frontier = if install.staged.is_empty() {
            NonZeroU64::new(frontier)
        } else {
            None
        };
        self.stats.zero_out_all();
        self.forget_evicted_copies();
        self.stats.set_current_offset(end);
        self.set_repair(None);
        let _: Option<Rc<PartitionStateTransferOffer>> =
            self.transfer_offer_cache.borrow_mut().take();
        self.forget_whole_end();
    }

    /// Put the chain's remote segments in front of the staged ones. No bytes
    /// of theirs crossed, and their indexes are fetched when a read needs them.
    pub(super) fn plant_transferred_remote_segments(&mut self, chain: Option<&TransferredChain>) {
        let max_size = self.effective_segment_size();
        for record in chain.map_or(&[][..], |transferred| transferred.remote.as_slice()) {
            self.log.add_persisted_segment(
                record.remote_segment(max_size),
                server_common::SegmentStorage::without_messages(None),
                None,
                None,
            );
        }
    }
}
