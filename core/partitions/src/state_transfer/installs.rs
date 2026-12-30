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

mod chain_validation;
mod isolated;
mod jobs;
mod prepare;
mod publish;
mod remote;

use super::{
    ConsumerOffsetsWire, InstallDisposition, InstallPhase, OFFSET_PERSIST_CONCURRENCY,
    PartitionInstallError, PartitionInstallOutcome, PendingInstall, ReuseScanMemo,
    SEGMENT_SWEEP_STACK_BYTES, StagedSegmentMeta, TransferProofs, TransferSlot, TransferredChain,
};
use crate::IggyPartition;
use crate::iggy_partition::{PendingPartitionTransition, SuperblockIntent};
use iggy_common::ConsumerKind;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::iobuf::Owned;
use std::mem::size_of;
use std::path::{Path, PathBuf};

pub(super) fn has_protected_history(
    proofs: &TransferProofs,
    offsets_wire: &ConsumerOffsetsWire,
    chain: Option<&TransferredChain>,
) -> bool {
    !proofs.anchors.is_empty()
        || proofs.local_expiry.is_some()
        || offsets_wire.reserved_append_offset.is_some()
        || chain.is_some_and(|chain| !chain.remote.is_empty())
}

impl PendingInstall {
    pub(super) fn has_protected_swap(&self) -> bool {
        has_protected_history(&self.proofs, &self.offsets_wire, self.chain.as_ref())
            || self.validated_replacements.is_some()
            || self.remote_proof.is_some()
    }

    fn sidecar_target_count(&self) -> usize {
        self.staged.len()
            + usize::from(self.plant_empty_tail)
            + self.chain.as_ref().map_or(0, |chain| chain.remote.len())
    }

    fn sidecar_targets(&self) -> Vec<u64> {
        // Validation orders both runs and puts the remote prefix before the local run.
        let mut starts = Vec::with_capacity(self.sidecar_target_count());
        if let Some(chain) = &self.chain {
            starts.extend(chain.remote.iter().map(|segment| segment.start_offset));
        }
        starts.extend(self.staged.iter().map(|segment| segment.start_offset));
        if self.plant_empty_tail {
            starts.push(self.append_start());
        }
        starts
    }

    pub(super) fn swap_io_error(&self, source: std::io::Error) -> PartitionInstallError {
        PartitionInstallError::SwapIo {
            path: self.partition_dir.clone(),
            source,
        }
    }
}

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Install a fully transferred partition state: swap the staged segment
    /// files in, rebuild the in-memory log over them, replace the consumer
    /// offset tables, clear the journal, and lift the commit floor to
    /// `commit_op`. The live tail `(commit_op, commit_max]` is left to
    /// ordinary journal repair.
    ///
    /// Validation runs before live-state mutation. Offset replacement siblings
    /// are then written and synced while the old partition remains intact. The
    /// segment swap's crash windows recover as an honestly-shorter partition
    /// (see the swap ordering comments); boot re-derives from surviving files.
    ///
    /// # Errors
    /// [`PartitionInstallError`]; check-phase variants mutate nothing. A new
    /// offer cannot be queued during shutdown or while an install is active.
    pub fn queue_state_transfer_install(
        &mut self,
        commit_op: u64,
        staged: Vec<StagedSegmentMeta>,
        offsets_bytes: &[u8],
        peer: u8,
    ) -> Result<(), PartitionInstallError> {
        self.queue_state_transfer_install_with_chain(commit_op, staged, offsets_bytes, None, peer)
    }

    /// [`Self::queue_state_transfer_install`] of an offer that carries the
    /// sender's segment chain.
    ///
    /// # Errors
    /// As [`Self::queue_state_transfer_install`], plus the chain's own
    /// refusals.
    pub fn queue_state_transfer_install_with_chain(
        &mut self,
        commit_op: u64,
        staged: Vec<StagedSegmentMeta>,
        offsets_bytes: &[u8],
        chain_bytes: Option<&[u8]>,
        peer: u8,
    ) -> Result<(), PartitionInstallError> {
        if self.is_shutting_down() || self.io_active.is_retiring() {
            return Err(PartitionInstallError::ShuttingDown);
        }
        self.require_settled_install()?;
        if self.io_active.inline_kind().is_some() {
            return Err(self.install_swap_io_error(std::io::Error::other(
                "an isolated file job is still in flight",
            )));
        }
        let pending = self.prepare_state_transfer_install(
            commit_op,
            staged,
            offsets_bytes,
            chain_bytes,
            peer,
            false,
        )?;
        self.cancel_primary_transfer(crate::iggy_partition::TransferCancel::StateInstall);
        self.transition = Some(PendingPartitionTransition::Install(Box::new(pending)));
        self.notify_io();
        Ok(())
    }

    /// Keeps `slot` with the queued install, so the session counts against
    /// the transfer caps until the install ends. Without a queued install,
    /// the slot drops here.
    pub fn hold_install_slot(&mut self, slot: TransferSlot) {
        if let Some(PendingPartitionTransition::Install(pending)) = &mut self.transition {
            pending.transfer_slot = Some(slot);
        }
    }

    pub(crate) fn install_io_charge(&self) -> Option<usize> {
        let Some(PendingPartitionTransition::Install(pending)) = &self.transition else {
            return None;
        };
        let base = crate::io::file_phase_charge::<SB>(
            std::iter::once(Some(pending.partition_dir.as_str()))
                .chain(ConsumerKind::ALL.map(|kind| self.consumer_offsets_dir(kind)))
                .flatten(),
        )?;
        match pending.phase {
            InstallPhase::StageOffsets(_)
            | InstallPhase::DiscardOffsets(_)
            | InstallPhase::CommitOffsets(_) => base.checked_mul(OFFSET_PERSIST_CONCURRENCY),
            InstallPhase::Sweep => pending.staged.iter().try_fold(
                base.checked_add(SEGMENT_SWEEP_STACK_BYTES)?
                    .checked_add(Self::install_sidecar_sweep_charge())?
                    .checked_add(
                        pending
                            .sidecar_target_count()
                            .checked_mul(size_of::<u64>())?,
                    )?
                    .checked_add(std::mem::size_of_val(pending.proofs.anchors.as_slice()))?
                    .checked_add(
                        pending
                            .chain
                            .as_ref()
                            .map_or(0, |transferred| transferred.chain.encoded_len()),
                    )?,
                |charge, segment| {
                    charge
                        .checked_add(segment.log_staging.capacity())?
                        .checked_add(segment.index_staging.capacity())?
                        .checked_add(2 * (size_of::<PathBuf>() + 4 * size_of::<&Path>() + 4))
                },
            ),
            InstallPhase::OldOffsets(Some(kind)) => {
                let retained = pending
                    .offsets_wire
                    .offset_sections()
                    .get(kind.index())
                    .map_or(0, |entries| entries.len());
                base.checked_add(self.offset_cleanup_charge(kind)?)?
                    .checked_add(retained.checked_mul(size_of::<u32>())?)
            }
            InstallPhase::Backup => base.checked_add(crate::install_backup::COPY_BUFFER_BYTES),
            InstallPhase::RetryCheckpoint => base.checked_add(pending.retry_checkpoint.capacity()),
            InstallPhase::Converge => ConsumerKind::ALL.into_iter().try_fold(
                base.checked_add(size_of::<crate::io::ConvergenceFiles>())?
                    .checked_add(Self::install_sidecar_sweep_charge())?,
                |charge, kind| {
                    charge
                        .checked_add(self.offset_cleanup_charge(kind)?)?
                        .checked_add(
                            self.consumer_offset_capacity_for(kind)
                                .stranded_count()
                                .checked_mul(size_of::<(ConsumerKind, u32)>())?,
                        )
                },
            ),
            InstallPhase::Drain
            | InstallPhase::Preflight(_)
            | InstallPhase::Frontier
            | InstallPhase::RemoveSegments
            | InstallPhase::RenameIndexes(_)
            | InstallPhase::IndexDirectory
            | InstallPhase::RenameLogs(_)
            | InstallPhase::OpenSegments(_)
            | InstallPhase::EmptyDirectory
            | InstallPhase::OldOffsets(None)
            | InstallPhase::OffsetDirectories
            | InstallPhase::Publish
            | InstallPhase::WalReset
            | InstallPhase::ResetDraining
            | InstallPhase::WalCertify
            | InstallPhase::CertifyDraining
            | InstallPhase::ReclaimRetry
            | InstallPhase::FinalFrontier
            | InstallPhase::Recheck(_)
            | InstallPhase::FinishBackup
            | InstallPhase::ClearMissing
            | InstallPhase::Submitted(_)
            | InstallPhase::Done => Some(base),
        }
    }

    pub(crate) async fn drive_install_io(&mut self) -> crate::PartitionIoStep {
        if self.inline_install_io_pending() {
            self.settle_inline_install_io().await;
            return crate::PartitionIoStep::Progress;
        }
        let Some(intent) = self.install_frontier_intent() else {
            return self.drive_install_phase(crate::PartitionIoVerdict::Pending);
        };
        if self.has_io_dispatcher() {
            let verdict = self.transition_superblock(intent).await;
            return self.drive_install_phase(verdict);
        }
        match self.capture_isolated_install_frontier(intent) {
            Ok(Some(job)) => {
                self.io_active
                    .start_inline(crate::io::InlineIoKind::Install, job);
                self.settle_inline_install_io().await;
                crate::PartitionIoStep::Progress
            }
            Ok(None) => self.drive_install_phase(crate::PartitionIoVerdict::Ready),
            Err(()) => self.drive_install_phase(crate::PartitionIoVerdict::Failed),
        }
    }

    pub(super) fn drive_install_phase(
        &mut self,
        frontier_verdict: crate::PartitionIoVerdict,
    ) -> crate::PartitionIoStep {
        let Some(PendingPartitionTransition::Install(mut install)) = self.transition.take() else {
            return crate::PartitionIoStep::Pending;
        };
        let mut step = crate::PartitionIoStep::Progress;
        match install.phase {
            InstallPhase::StageOffsets(cursor) if cursor == install.planned_offsets.len() => {
                self.begin_install_drain(&mut install);
            }
            InstallPhase::Drain => step = self.drive_install_drain(&mut install),
            InstallPhase::Preflight(_) => step = self.preflight(&mut install),
            InstallPhase::Frontier | InstallPhase::FinalFrontier => {
                step = self.accept_install_frontier(&mut install, frontier_verdict);
            }
            InstallPhase::RemoveSegments
                if self.peer_log().is_some()
                    || (self.log.segments().is_empty() && !self.has_install_removals()) =>
            {
                install.phase = InstallPhase::Sweep;
            }
            InstallPhase::RenameIndexes(cursor) if cursor == install.staged.len() => {
                install.phase = InstallPhase::IndexDirectory;
            }
            InstallPhase::RenameLogs(cursor) if cursor == install.staged.len() => {
                install.directory_handle = None;
                self.plant_transferred_remote_segments(install.chain.as_ref());
                install.phase = InstallPhase::OpenSegments(0);
            }
            InstallPhase::OpenSegments(cursor)
                if cursor == install.staged.len() && !install.plant_empty_tail =>
            {
                match self.retire_install_journal(&mut install) {
                    Ok(phase) => install.phase = phase,
                    Err(error) => self.fail_install(&mut install, error),
                }
            }
            InstallPhase::OldOffsets(None) if self.emptied_marker_path().is_none() => {
                self.clear_install_offsets(install.emptied_at);
                install.phase = InstallPhase::CommitOffsets(0);
            }
            InstallPhase::OldOffsets(Some(kind)) if self.consumer_offsets_dir(kind).is_none() => {
                install.phase =
                    InstallPhase::OldOffsets(crate::iggy_partition::next_consumer_kind(kind));
            }
            InstallPhase::CommitOffsets(cursor) if cursor == install.planned_offsets.len() => {
                install.phase = InstallPhase::OffsetDirectories;
            }
            InstallPhase::OffsetDirectories if !install.offset_dirs_changed.contains(&true) => {
                install.phase = InstallPhase::Publish;
            }
            InstallPhase::Publish => self.publish_and_advance_install(&mut install),
            InstallPhase::RetryCheckpoint if self.persistence.is_none() => {
                install.phase = InstallPhase::WalReset;
            }
            InstallPhase::WalReset => self.reset_install_wal(&mut install),
            InstallPhase::ResetDraining | InstallPhase::CertifyDraining => {
                step = self.drive_install_wal_drain(&mut install);
            }
            InstallPhase::WalCertify => self.certify_install_wal(&mut install),
            InstallPhase::Recheck(_) => step = self.recheck(&mut install),
            InstallPhase::ClearMissing
                if install.failure.is_some() || !self.materialization_missing =>
            {
                install.phase = InstallPhase::Done;
            }
            InstallPhase::DiscardOffsets(cursor) if cursor == install.planned_offsets.len() => {
                install.phase = InstallPhase::Done;
            }
            InstallPhase::Done => return self.finish_install(&mut install),
            InstallPhase::Submitted(_) => step = crate::PartitionIoStep::Pending,
            InstallPhase::StageOffsets(_)
            | InstallPhase::Backup
            | InstallPhase::RemoveSegments
            | InstallPhase::Sweep
            | InstallPhase::RenameIndexes(_)
            | InstallPhase::IndexDirectory
            | InstallPhase::RenameLogs(_)
            | InstallPhase::OpenSegments(_)
            | InstallPhase::EmptyDirectory
            | InstallPhase::OldOffsets(_)
            | InstallPhase::CommitOffsets(_)
            | InstallPhase::OffsetDirectories
            | InstallPhase::RetryCheckpoint
            | InstallPhase::ReclaimRetry
            | InstallPhase::FinishBackup
            | InstallPhase::ClearMissing
            | InstallPhase::DiscardOffsets(_)
            | InstallPhase::Converge => {
                self.transition = Some(PendingPartitionTransition::Install(install));
                return self.plan_install_io();
            }
        }
        if matches!(step, crate::PartitionIoStep::Progress) {
            self.note_install_progress(&mut install);
        }
        self.transition = Some(PendingPartitionTransition::Install(install));
        step
    }

    pub(super) fn note_install_progress(&self, install: &mut PendingInstall) {
        let now = self.consensus().message_bus().monotonic_micros();
        let elapsed = now.saturating_sub(install.last_progress_micros);
        install.last_progress_micros = now;
        if let InstallPhase::Submitted(phase) = &install.phase {
            tracing::debug!(
                target: "iggy.partitions.install",
                namespace_raw = self.namespace().inner(),
                ?phase,
                dispatch_to_accept_us = elapsed,
                "accepted partition install file completion"
            );
        } else {
            tracing::debug!(
                target: "iggy.partitions.install",
                namespace_raw = self.namespace().inner(),
                phase = ?install.phase,
                elapsed_us = now.saturating_sub(install.queued_at_micros),
                since_progress_us = elapsed,
                "resuming partition install"
            );
        }
    }

    /// Once the drain owns the old log, only Publish may advance its mirror.
    pub(crate) fn install_owns_peer_log(&self) -> bool {
        matches!(&self.transition, Some(PendingPartitionTransition::Install(install))
            if matches!(install.phase, InstallPhase::Drain)
                || !matches!(install.recovery.disposition, InstallDisposition::Prepared))
    }

    fn begin_install_drain(&mut self, install: &mut PendingInstall) {
        // Retention may have failed after this install was queued on the lane.
        if let Err(error) = self.require_recoverable_install() {
            self.fail_install(install, error);
            return;
        }
        if let Err(error) = self.check_held_ops(install.commit_op, false) {
            self.fail_install(install, error);
            return;
        }
        // Recheck after selected materialization, including on an inherited drain.
        if install.staged.is_empty()
            && install.chain.is_none()
            && self.expiry_frontier(install.next_offset).is_some()
            && let Err(error) = self.check_empty_transfer_messages(
                &install.offsets_wire,
                install.commit_op,
                install.proofs.local_expiry,
            )
        {
            self.fail_install(install, error);
            return;
        }
        // A selected commit or a read-side update could have advanced the
        // mirror since the offer was queued. No live files have changed yet.
        if self.peer_log().is_some()
            && let Err(error) = self.check_transferred_peer_log(&install.offsets_wire, false)
        {
            self.fail_install(install, error);
            return;
        }
        // The lane has finished selected commits and materialization. Recheck
        // each new offer even when it inherits the previous WAL drain.
        if let Some(chain) = &install.chain {
            install.remote_replacements = self.remote_replacements(install, &chain.remote);
        }
        install.phase = InstallPhase::Drain;
    }

    fn drive_install_drain(&mut self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        // A peer frontier write may have landed since admission without publishing a manifest.
        if self.peer_log().is_some()
            && let Err(error) = self.check_install_rewind(install.next_offset, false)
        {
            self.fail_install(install, error);
            return crate::PartitionIoStep::Progress;
        }
        if install.drain.is_none()
            && let Err(error) = self.check_held_ops(install.commit_op, false)
        {
            self.fail_install(install, error);
            return crate::PartitionIoStep::Progress;
        }
        if let Some(persistence) = &self.persistence {
            if install.drain.is_none() && !install.recovery.backup_ready {
                // Checkpoint syncs may be skipped when the frontier is unchanged.
                // The backup still needs proof from each original writer.
                install.synced_files = self.barrier_install_files_locked();
                if matches!(install.recovery.disposition, InstallDisposition::Prepared) {
                    install.recovery.disposition = InstallDisposition::Backup;
                }
            }
            self.start_persistence();
            let now = self.consensus().message_bus().monotonic_now();
            let drain = install
                .drain
                .get_or_insert_with(|| persistence.begin_drain(now));
            match persistence.observe_drain(drain, now) {
                Ok(true) => {
                    install.phase = if install.recovery.backup_ready {
                        InstallPhase::Preflight(None)
                    } else {
                        InstallPhase::Backup
                    };
                }
                Ok(false) => return crate::PartitionIoStep::Pending,
                Err(source) => self.fail_install(install, self.install_swap_io_error(source)),
            }
        } else if !install.remote_replacements.is_empty() || self.peer_log().is_some() {
            // A shadow cannot converge to a local empty segment after a failed swap.
            install.recovery.disposition = InstallDisposition::Backup;
            install.phase = InstallPhase::Backup;
        } else {
            install.phase = InstallPhase::Preflight(None);
        }
        crate::PartitionIoStep::Progress
    }

    fn install_frontier_intent(&self) -> Option<SuperblockIntent> {
        let Some(PendingPartitionTransition::Install(install)) = &self.transition else {
            return None;
        };
        let frontier = if matches!(install.phase, InstallPhase::Frontier) {
            if self.materialization_missing {
                self.consensus().begin_storage_recovery();
            }
            install.next_offset
        } else if matches!(install.phase, InstallPhase::FinalFrontier) {
            self.offset_frontier()
        } else {
            return None;
        };
        Some(install.offsets_wire.reserved_append_offset.map_or(
            SuperblockIntent::Install(frontier),
            |reserved| SuperblockIntent::InstallReserved {
                frontier,
                reserved: reserved.offset,
            },
        ))
    }

    fn accept_install_frontier(
        &mut self,
        install: &mut PendingInstall,
        verdict: crate::PartitionIoVerdict,
    ) -> crate::PartitionIoStep {
        if verdict == crate::PartitionIoVerdict::Pending {
            return crate::PartitionIoStep::Pending;
        }
        if matches!(install.phase, InstallPhase::FinalFrontier) {
            if verdict == crate::PartitionIoVerdict::Failed {
                tracing::error!(
                    target: "partitions::state_transfer",
                    "installed frontier final write failed; retaining the pre-swap record"
                );
            }
            // The backup can still restore segments, receipts, WAL and superblock.
            install.phase = if install.validated_replacements.is_some() {
                InstallPhase::Recheck(None)
            } else if install.recovery.backup_ready {
                InstallPhase::FinishBackup
            } else {
                InstallPhase::ClearMissing
            };
        } else if verdict == crate::PartitionIoVerdict::Failed {
            self.fail_install(
                install,
                PartitionInstallError::FrontierNotDurable {
                    frontier: install.next_offset,
                },
            );
        } else if let Err(error) = self.check_held_ops(install.commit_op, false) {
            // A commit beyond the cut can arrive during the frontier write.
            // The old files are intact, but a durable frontier needs rollback.
            if self.has_install_superblock() {
                install.recovery.disposition = InstallDisposition::Mutating;
            }
            self.fail_install(install, error);
        } else {
            install.recovery.established = super::InstallFrontier {
                commit_op: install.commit_op,
                next_offset: install.next_offset,
            };
            self.begin_install_swap(install);
            install.phase = InstallPhase::RemoveSegments;
        }
        crate::PartitionIoStep::Progress
    }

    fn begin_install_swap(&mut self, install: &mut PendingInstall) {
        install.recovery.disposition = InstallDisposition::Mutating;
        self.cancel_history_maintenance();
        self.take_over_retention_cleanup();
        self.invalidate_poll_history();
        self.invalidate_segment_reads();
        self.segment_checksum_cache.borrow_mut().clear();
        self.drop_segment_chain();
        let _: Option<ReuseScanMemo> = self.reuse_scan_memo.borrow_mut().take();
        if let Some(persistence) = &self.persistence {
            persistence.retire_offset_files();
        }
    }

    fn reset_install_wal(&self, install: &mut PendingInstall) {
        if let Some(persistence) = &self.persistence {
            let wal_head = persistence.head();
            if wal_head > install.commit_op {
                tracing::warn!(
                    target: "partitions::state_transfer",
                    namespace_raw = self.consensus().group(),
                    commit_op = install.commit_op,
                    wal_head,
                    wal_commit = self.unreplayed_commit,
                    "partition state transfer install resets a WAL that holds ops \
                     above the offer"
                );
            }
            let prepare = (!install.offsets_wire.checkpoint_prepare.is_empty()).then(|| {
                Owned::<4096>::copy_from_slice(&install.offsets_wire.checkpoint_prepare).into()
            });
            let segment = self.log.active_segment();
            let position = journal::partition_journal::SegmentPosition {
                start_offset: segment.start_offset,
                length: segment.size.as_bytes_u64(),
                next_offset: install.append_start(),
                first_timestamp: segment.start_timestamp,
            };
            persistence.reset_with_segments_at(
                install.commit_op,
                install.offsets_wire.prepare_checksum,
                prepare,
                Some((
                    position,
                    segment.max_size.as_bytes_u64(),
                    self.effective_segment_max_age(),
                    self.segment_bodies(),
                )),
                install.offsets_wire.reserved_append_offset.is_some(),
            );
            self.start_persistence();
            install.drain =
                Some(persistence.begin_drain(self.consensus().message_bus().monotonic_now()));
            install.phase = InstallPhase::ResetDraining;
        } else {
            install.phase = InstallPhase::WalCertify;
        }
    }

    fn drive_install_wal_drain(&mut self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        #[expect(
            clippy::expect_used,
            reason = "only `WalReset` and `WalCertify` enter these phases, inside `if let \
                      Some(persistence)` and right after they set `install.drain`, and nothing \
                      sets `persistence` or `drain` back to `None`"
        )]
        let (persistence, drain) = (
            self.persistence.as_ref().expect("install drain has a WAL"),
            install.drain.as_ref().expect("install drain exists"),
        );
        match persistence.observe_drain(drain, self.consensus().message_bus().monotonic_now()) {
            Ok(true) => {
                if matches!(install.phase, InstallPhase::ResetDraining) {
                    // The durable replacement owns the install reservation even
                    // if certification fails before the journal adopts it.
                    self.log.journal().inner.release_drained_floor();
                    install.phase = InstallPhase::WalCertify;
                } else {
                    install.phase = InstallPhase::ReclaimRetry;
                    self.publish_installed_consensus(install);
                }
            }
            Ok(false) => return crate::PartitionIoStep::Pending,
            Err(source) => self.fail_install(install, self.install_swap_io_error(source)),
        }
        crate::PartitionIoStep::Progress
    }

    fn certify_install_wal(&mut self, install: &mut PendingInstall) {
        if let Some(persistence) = &self.persistence {
            let _: bool = persistence.certify_log_view(
                self.consensus().log_view(),
                install.commit_op,
                install.offsets_wire.prepare_checksum.unwrap_or(0),
            );
            self.start_persistence();
            install.drain =
                Some(persistence.begin_drain(self.consensus().message_bus().monotonic_now()));
            install.phase = InstallPhase::CertifyDraining;
        } else {
            install.phase = InstallPhase::FinalFrontier;
            self.publish_installed_consensus(install);
        }
    }

    fn finish_install(&mut self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        if let (Some(persistence), Some(drain)) = (&self.persistence, &install.drain) {
            persistence.finish_drain(drain);
        }
        // The installed copy is what a primary of this view committed, so
        // this member may vote and lead again. Nothing else lifts the bar
        // a member that came back without its data was held under.
        if install.failure.is_none() {
            self.clear_discarded_install_op_through(install.commit_op);
            self.consensus().set_recovery_election_allowed(true);
        }
        let outcome = install.failure.take().map_or_else(
            || {
                Ok(PartitionInstallOutcome {
                    applied_commit_op: install.commit_op,
                })
            },
            Err,
        );
        crate::PartitionIoStep::InstallFinished {
            peer: install.peer,
            outcome,
        }
    }

    pub(crate) fn fail_install_capture(&mut self, source: iggy_common::IggyError) {
        if let Some(PendingPartitionTransition::Install(mut install)) = self.transition.take() {
            let error = PartitionInstallError::SegmentOpen {
                path: install.partition_dir.clone(),
                source,
            };
            self.fail_install(&mut install, error);
            self.transition = Some(PendingPartitionTransition::Install(install));
        }
    }

    pub(super) fn install_swap_io_error(&self, source: std::io::Error) -> PartitionInstallError {
        PartitionInstallError::SwapIo {
            path: self.partition_dir.clone().unwrap_or_default(),
            source,
        }
    }

    pub(super) fn fail_install(
        &mut self,
        install: &mut PendingInstall,
        error: PartitionInstallError,
    ) {
        if matches!(error, PartitionInstallError::OfferErasesHeldOps { .. }) {
            // Convergence clears the journal. A retry may already own live
            // mutations, but even then it must keep these prepares for repair.
            if !matches!(install.recovery.disposition, InstallDisposition::Prepared) {
                self.fence_install_failure(install.commit_op);
            }
            install.failure = Some(error);
            install.phase = InstallPhase::DiscardOffsets(0);
            return;
        }
        install.failure = Some(error);
        install.phase = match install.recovery.disposition {
            InstallDisposition::Prepared => InstallPhase::DiscardOffsets(0),
            InstallDisposition::Mutating if !install.recovery.backup_ready => {
                self.take_over_retention_cleanup();
                InstallPhase::Converge
            }
            InstallDisposition::Backup | InstallDisposition::Mutating => {
                self.fence_install_failure(install.commit_op);
                InstallPhase::Done
            }
        };
    }
}
