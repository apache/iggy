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

use super::{
    ConsumerOffsetsWire, ConsumerOffsetsWireError, InstallDisposition, InstallFilePhase,
    InstallPhase, OFFSET_PERSIST_CONCURRENCY, PartitionInstallError, PartitionInstallOutcome,
    PartitionStateTransferOffer, PendingInstall, ReuseScanMemo, SEGMENT_SWEEP_STACK_BYTES,
    SegmentChecksumMemo, StagedSegmentMeta, TransferredChain, checked_retry_table, final_paths,
    retry_checkpoint_bytes,
};
use crate::IggyPartition;
use crate::repair_memory::InstallFloor;
use crate::segment_chain::{ChainRecord, LiveChain, decode_chain};
use crate::state_transfer::TransferSlot;
use crate::types::PartitionsConfig;
use consensus::{Consensus as _, Sequencer as _};
use iggy_binary_protocol::{Operation, PrepareHeader, prepare_body_checksum};
use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::iobuf::Owned;
use server_common::send_messages::decode_prepare_batch;
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeSet, HashSet};
use std::mem::size_of;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::Ordering;

impl PendingInstall {
    fn sidecar_target_count(&self) -> usize {
        self.staged.len().max(1) + self.chain.as_ref().map_or(0, |chain| chain.remote.len())
    }

    fn sidecar_targets(&self) -> Vec<u64> {
        // Validation orders both runs and puts the remote prefix before the local run.
        let mut starts = Vec::with_capacity(self.sidecar_target_count());
        if let Some(chain) = &self.chain {
            starts.extend(chain.remote.iter().map(|segment| segment.start_offset));
        }
        if self.staged.is_empty() {
            starts.push(self.offsets_wire.next_offset);
        } else {
            starts.extend(self.staged.iter().map(|segment| segment.start_offset));
        }
        starts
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
        if matches!(
            &self.transition,
            Some(crate::iggy_partition::PendingPartitionTransition::Install(
                _
            ))
        ) {
            return Err(PartitionInstallError::SwapIo {
                path: self.partition_dir.clone().unwrap_or_default(),
                source: std::io::Error::other("a state transfer install is already active"),
            });
        }
        if self.io_active.inline_kind().is_some() {
            return Err(PartitionInstallError::SwapIo {
                path: self.partition_dir.clone().unwrap_or_default(),
                source: std::io::Error::other("an isolated file job is still in flight"),
            });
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
        self.transition = Some(crate::iggy_partition::PendingPartitionTransition::Install(
            Box::new(pending),
        ));
        self.notify_io();
        Ok(())
    }

    /// Keeps `slot` with the queued install, so the session counts against
    /// the transfer caps until the install ends. Without a queued install,
    /// the slot drops here.
    pub fn hold_install_slot(&mut self, slot: TransferSlot) {
        if let Some(crate::iggy_partition::PendingPartitionTransition::Install(pending)) =
            &mut self.transition
        {
            pending.transfer_slot = Some(slot);
        }
    }

    pub(crate) fn install_io_charge(&self) -> Option<usize> {
        let Some(crate::iggy_partition::PendingPartitionTransition::Install(pending)) =
            &self.transition
        else {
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
        let Some(intent) = self.install_frontier_to_write() else {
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

    fn drive_install_phase(
        &mut self,
        frontier_verdict: crate::PartitionIoVerdict,
    ) -> crate::PartitionIoStep {
        let Some(crate::iggy_partition::PendingPartitionTransition::Install(mut install)) =
            self.transition.take()
        else {
            return crate::PartitionIoStep::Pending;
        };
        let mut step = crate::PartitionIoStep::Progress;
        match install.phase {
            InstallPhase::StageOffsets(cursor) if cursor == install.planned_offsets.len() => {
                install.phase = InstallPhase::Drain;
            }
            InstallPhase::Drain => step = self.drive_install_drain(&mut install),
            InstallPhase::Frontier => {
                step = self.drive_install_frontier(&mut install, frontier_verdict);
            }
            InstallPhase::RemoveSegments
                if self.log.segments().is_empty() && !self.has_install_removals() =>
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
            InstallPhase::OpenSegments(cursor) if cursor > 0 && cursor >= install.staged.len() => {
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
            InstallPhase::FinalFrontier => {
                step = self.drive_install_final_frontier(&mut install, frontier_verdict);
            }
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
                self.transition = Some(crate::iggy_partition::PendingPartitionTransition::Install(
                    install,
                ));
                return self.plan_install_io();
            }
        }
        if matches!(step, crate::PartitionIoStep::Progress) {
            self.note_install_progress(&mut install);
        }
        self.transition = Some(crate::iggy_partition::PendingPartitionTransition::Install(
            install,
        ));
        step
    }

    fn note_install_progress(&self, install: &mut PendingInstall) {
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

    fn drive_install_drain(&mut self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        if install.drain.is_none()
            && let Err(error) = self.check_held_ops(install.commit_op, false)
        {
            self.fail_install(install, error);
            return crate::PartitionIoStep::Progress;
        }
        if let Some(persistence) = &self.persistence {
            if install.drain.is_none() && !install.backup_ready {
                // Checkpoint syncs may be skipped when the frontier is unchanged.
                // The backup still needs proof from each original writer.
                install.synced_files = self.barrier_install_files_locked();
                if matches!(install.disposition, InstallDisposition::Prepared) {
                    install.disposition = InstallDisposition::Backup;
                }
            }
            self.start_persistence();
            let now = self.consensus().message_bus().monotonic_now();
            let drain = install
                .drain
                .get_or_insert_with(|| persistence.begin_drain(now));
            match persistence.observe_drain(drain, now) {
                Ok(true) => {
                    install.phase = if install.backup_ready {
                        InstallPhase::Frontier
                    } else {
                        InstallPhase::Backup
                    };
                }
                Ok(false) => return crate::PartitionIoStep::Pending,
                Err(source) => self.fail_install(
                    install,
                    PartitionInstallError::SwapIo {
                        path: self.partition_dir.clone().unwrap_or_default(),
                        source,
                    },
                ),
            }
        } else {
            install.phase = InstallPhase::Frontier;
        }
        crate::PartitionIoStep::Progress
    }

    /// The superblock write of the install's phase. The one before the swap
    /// keeps the durable frontier where this replica's data reaches. The
    /// final one lowers it to the installed frontier when a rewind of the
    /// peer log explains the lower one, since the replaced data is gone.
    fn install_frontier_to_write(&self) -> Option<crate::iggy_partition::SuperblockIntent> {
        let Some(crate::iggy_partition::PendingPartitionTransition::Install(install)) =
            self.transition.as_ref()
        else {
            return None;
        };
        if matches!(install.phase, InstallPhase::Frontier) {
            if self.materialization_missing {
                self.consensus().begin_storage_recovery();
            }
            Some(crate::iggy_partition::SuperblockIntent::Install(
                install.offsets_wire.next_offset,
            ))
        } else if matches!(install.phase, InstallPhase::FinalFrontier) {
            let frontier = self.offset_frontier();
            Some(if install.rewinds_peer {
                Self::peer_rewind_intent(frontier)
            } else {
                crate::iggy_partition::SuperblockIntent::Install(frontier)
            })
        } else {
            None
        }
    }

    fn drive_install_frontier(
        &mut self,
        install: &mut PendingInstall,
        verdict: crate::PartitionIoVerdict,
    ) -> crate::PartitionIoStep {
        let frontier = install.offsets_wire.next_offset;
        match verdict {
            crate::PartitionIoVerdict::Pending => return crate::PartitionIoStep::Pending,
            crate::PartitionIoVerdict::Failed => self.fail_install(
                install,
                PartitionInstallError::FrontierNotDurable { frontier },
            ),
            crate::PartitionIoVerdict::Ready => {
                // A commit can arrive while the frontier write is in flight. Keep
                // the old journal and files if they now hold a protected operation.
                if self.has_install_superblock() {
                    install.disposition = InstallDisposition::Mutating;
                }
                if let Err(error) = self.check_held_ops(install.commit_op, false) {
                    self.fail_install(install, error);
                    return crate::PartitionIoStep::Progress;
                }
                install.established = super::InstallFrontier {
                    commit_op: install.commit_op,
                    next_offset: frontier,
                };
                install.disposition = InstallDisposition::Mutating;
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
                install.phase = InstallPhase::RemoveSegments;
            }
        }
        crate::PartitionIoStep::Progress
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
                next_offset: install.next_offset,
                first_timestamp: segment.start_timestamp,
            };
            persistence.reset_with_segments(
                install.commit_op,
                install.offsets_wire.prepare_checksum,
                prepare,
                Some((
                    position,
                    segment.max_size.as_bytes_u64(),
                    self.effective_segment_max_age(),
                    self.segment_bodies(),
                )),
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
            Err(source) => self.fail_install(
                install,
                PartitionInstallError::SwapIo {
                    path: self.partition_dir.clone().unwrap_or_default(),
                    source,
                },
            ),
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

    fn drive_install_final_frontier(
        &self,
        install: &mut PendingInstall,
        verdict: crate::PartitionIoVerdict,
    ) -> crate::PartitionIoStep {
        match verdict {
            crate::PartitionIoVerdict::Pending => return crate::PartitionIoStep::Pending,
            verdict @ (crate::PartitionIoVerdict::Ready | crate::PartitionIoVerdict::Failed) => {
                if verdict == crate::PartitionIoVerdict::Failed {
                    tracing::error!(
                        target: "partitions::state_transfer",
                        "installed frontier final write failed; retaining the pre-swap record"
                    );
                }
                install.phase = if self.persistence.is_some() {
                    InstallPhase::FinishBackup
                } else {
                    InstallPhase::ClearMissing
                };
            }
        }
        crate::PartitionIoStep::Progress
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
            // The follow after the swap waited for the final frontier write
            // to lower the durable frontier, which an inline write does
            // without the I/O lane that follows the peer log after it.
            if install.rewinds_peer {
                self.follow_committed_peer_manifest();
            }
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
        if let Some(crate::iggy_partition::PendingPartitionTransition::Install(mut install)) =
            self.transition.take()
        {
            let error = PartitionInstallError::SegmentOpen {
                path: install.partition_dir.clone(),
                source,
            };
            self.fail_install(&mut install, error);
            self.transition = Some(crate::iggy_partition::PendingPartitionTransition::Install(
                install,
            ));
        }
    }

    fn fail_install(&mut self, install: &mut PendingInstall, error: PartitionInstallError) {
        if matches!(error, PartitionInstallError::OfferErasesHeldOps { .. }) {
            // Convergence clears the journal. A retry may already own live
            // mutations, but even then it must keep these prepares for repair.
            if !matches!(install.disposition, InstallDisposition::Prepared) {
                self.fence_install_failure(install.commit_op);
            }
            install.failure = Some(error);
            install.phase = InstallPhase::DiscardOffsets(0);
            return;
        }
        install.failure = Some(error);
        install.phase = match install.disposition {
            InstallDisposition::Prepared => InstallPhase::DiscardOffsets(0),
            InstallDisposition::Backup | InstallDisposition::Mutating
                if self.persistence.is_some() =>
            {
                self.fence_install_failure(install.commit_op);
                InstallPhase::Done
            }
            InstallDisposition::Backup | InstallDisposition::Mutating => {
                self.take_over_retention_cleanup();
                InstallPhase::Converge
            }
        };
    }

    pub(crate) fn capture_install_io<Store>(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<crate::PartitionIoJob<Store>, iggy_common::IggyError> {
        let Some(crate::iggy_partition::PendingPartitionTransition::Install(pending)) =
            self.transition.as_ref()
        else {
            return Err(iggy_common::IggyError::CannotWriteToFile);
        };
        if matches!(pending.phase, InstallPhase::RetryCheckpoint) {
            return self.capture_retry_checkpoint(pending.commit_op);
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
                }),
                InstallFilePhase::Backup,
            ),
            InstallPhase::RemoveSegments => self.remove_segment_job()?,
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
            | InstallPhase::Frontier
            | InstallPhase::Publish
            | InstallPhase::RetryCheckpoint
            | InstallPhase::WalReset
            | InstallPhase::ResetDraining
            | InstallPhase::WalCertify
            | InstallPhase::CertifyDraining
            | InstallPhase::FinalFrontier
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
        Ok(job)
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
    ) -> Result<(crate::PartitionIoJob<Store>, InstallFilePhase), iggy_common::IggyError> {
        let log = self.capture_install_log_removal()?;
        Ok((
            crate::PartitionIoJob::RemoveSegment {
                namespace: IggyNamespace::from_raw(self.consensus().group()),
                log,
                has_backup: self.persistence.is_some(),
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
        let job = if install.staged.is_empty() {
            crate::PartitionIoJob::EmptySegment(
                self.prepare_empty_segment(config, install.offsets_wire.next_offset),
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
                    active: cursor + 1 == install.staged.len(),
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
                segment: self.prepare_empty_segment(config, install.established.next_offset),
            }),
            InstallFilePhase::Converge,
        )
    }

    pub(crate) fn accept_install_io(&mut self, result: crate::PartitionIoResult) {
        let Some(crate::iggy_partition::PendingPartitionTransition::Install(mut install)) =
            self.transition.take()
        else {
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
        self.transition = Some(crate::iggy_partition::PendingPartitionTransition::Install(
            install,
        ));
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
                install.backup_ready = true;
                InstallPhase::Frontier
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
                        write.path.clone(),
                    );
                    install.offset_dirs_changed[write.kind.index()] = true;
                }
                InstallPhase::CommitOffsets(end)
            }
            InstallFilePhase::FinishBackup => {
                install.backup_ready = false;
                InstallPhase::ClearMissing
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

    fn retire_install_journal(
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
                // The converge retired the remote segments of a peer log too.
                self.follow_installed_peer_manifest();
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
    fn clear_install_offsets(&mut self, emptied_at: u64) {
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

    /// Publish an offset whose file at `path` already holds `value`. An install
    /// and the boot clamp both end a file write with it.
    pub(crate) fn publish_persisted_offset(
        &self,
        kind: ConsumerKind,
        id: u32,
        value: u64,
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
        let _: bool = self
            .durable_consumer_offsets
            .record_explicit(kind, id, value, value);
        self.consumer_offset_capacity_for(kind).clear_stranded(id);
    }

    fn publish_and_advance_install(&mut self, install: &mut PendingInstall) {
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
        self.dirty_offset.store(end, Ordering::Relaxed);
        self.set_offset_space_used(install.next_offset > 0);
        self.recovered_durable_offset = install.staged.last().map(|meta| meta.end_offset);
        self.installed_frontier = (install.next_offset > 0).then_some(install.next_offset);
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
        self.publish_installed_segments(install);
        self.stats.set_current_offset(end);
        // The install retired the remote segments of a peer log with the rest,
        // and the count of the installed segments starts from zero, so the
        // peer log lists the transferred manifest again after that count.
        self.follow_installed_peer_manifest();
        self.forget_whole_end();
        self.clear_install_offset_count();
        install.phase = InstallPhase::RetryCheckpoint;
    }

    /// Keep the transferred chain, and count every installed segment, the
    /// remote ones included.
    fn publish_installed_segments(&mut self, install: &mut PendingInstall) {
        self.drop_segment_chain();
        let (remote_size, remote_messages) = install.chain.as_ref().map_or((0, 0), |chain| {
            chain
                .remote
                .iter()
                .fold((0, 0), |(size, messages), segment| {
                    (
                        size + segment.size,
                        messages + (segment.end_offset - segment.start_offset + 1),
                    )
                })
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
        self.stats.increment_size_bytes(
            install.staged.iter().map(|meta| meta.size).sum::<u64>() + remote_size,
        );
        self.stats.increment_messages_count(
            install
                .staged
                .iter()
                .map(|meta| meta.end_offset - meta.start_offset + 1)
                .sum::<u64>()
                + remote_messages,
        );
    }

    fn publish_installed_consensus(&mut self, install: &mut PendingInstall) {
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
        let frontier = install.established.next_offset;
        let end = frontier.saturating_sub(1);
        self.offset.store(end, Ordering::Release);
        self.dirty_offset.store(end, Ordering::Relaxed);
        self.set_offset_space_used(frontier > 0);
        self.recovered_durable_offset = None;
        self.installed_frontier = (install.staged.is_empty() && frontier > 0).then_some(frontier);
        self.stats.zero_out_all();
        self.forget_evicted_copies();
        self.stats.set_current_offset(end);
        self.set_repair(None);
        let _: Option<Rc<PartitionStateTransferOffer>> =
            self.transfer_offer_cache.borrow_mut().take();
        self.forget_whole_end();
    }

    fn prepare_state_transfer_install(
        &mut self,
        commit_op: u64,
        mut staged: Vec<StagedSegmentMeta>,
        offsets_bytes: &[u8],
        chain_bytes: Option<&[u8]>,
        peer: u8,
        isolated_retry: bool,
    ) -> Result<PendingInstall, PartitionInstallError> {
        let partition_dir = self.install_directory()?;
        let commit_min = self.consensus().commit_min();
        if commit_op < commit_min {
            // The receiver's commit walk is frozen while transferring (the
            // `is_transferring` dispatch gates), and install runs on the
            // single pump task, so this is a refusal of a genuinely stale
            // offer, not a race.
            return Err(PartitionInstallError::StaleTransfer {
                commit_op,
                commit_min,
            });
        }
        self.check_held_ops(commit_op, isolated_retry)?;
        let offsets_wire = ConsumerOffsetsWire::decode(offsets_bytes)?;
        offsets_wire.validate_owners(self.created_revision(), commit_op)?;
        self.check_machines_snapshot(offsets_wire.machines.as_ref(), commit_op)
            .map_err(PartitionInstallError::StateMachines)?;
        if self.history_deleted() && offsets_wire.history_transition != self.history_transition {
            return Err(ConsumerOffsetsWireError::InvalidOwnership.into());
        }
        let retry_table = checked_retry_table(&offsets_wire, commit_op, self.dedup().capacity())
            .map_err(PartitionInstallError::RetryProtection)?;
        if self.persistence.is_some()
            && (offsets_wire.prepare_checksum.is_none()
                || (self.consensus().replica_count() > 1
                    && commit_op > 0
                    && offsets_wire.checkpoint_prepare.is_empty()))
        {
            return Err(ConsumerOffsetsWireError::MissingPrepareChecksum.into());
        }
        let checkpoint = self.check_checkpoint_prepare(&offsets_wire, commit_op)?;
        let rewinds_peer = self.check_offer_rewind(&offsets_wire, commit_op, isolated_retry)?;
        let emptied_at = self.checked_emptied_at(&staged, &offsets_wire, commit_op, commit_min)?;
        Self::check_staged_segments(&mut staged)?;

        let installed_end = staged.last().map(|meta| meta.end_offset);
        let next_offset = offsets_wire
            .next_offset
            .max(installed_end.map_or(0, |end| end + 1));
        let first_local = staged.first().map_or(next_offset, |meta| meta.start_offset);
        let first_local_gap_start = staged.first().and_then(|meta| meta.gap_start);
        let chain = chain_bytes
            .map(|bytes| self.check_transferred_chain(bytes, first_local, first_local_gap_start))
            .transpose()?;
        let planned_offsets = self.plan_transfer_offset_writes(&offsets_wire, next_offset)?;
        let retry_checkpoint = if self.persistence.is_some() {
            retry_checkpoint_bytes(
                self.consensus().group(),
                self.created_revision(),
                commit_op,
                &offsets_wire,
            )
        } else {
            Vec::new()
        };
        let queued_at_micros = self.consensus().message_bus().monotonic_micros();
        // Admit the floor last: nothing fallible may follow a handoff.
        let floor = match checkpoint {
            Some((operation, len)) => {
                self.admit_checkpoint_floor(operation, len, isolated_retry)?
            }
            None => None,
        };
        Ok(PendingInstall {
            floor,
            transfer_slot: None,
            queued_at_micros,
            last_progress_micros: queued_at_micros,
            commit_op,
            cleared_journal_head: 0,
            peer,
            partition_dir,
            staged,
            chain,
            offsets_wire,
            emptied_at: if planned_offsets.is_empty() {
                emptied_at
            } else {
                0
            },
            planned_offsets,
            next_offset,
            phase: InstallPhase::StageOffsets(0),
            sweep_untracked_logs: self.persistence.is_some() || self.materialization_missing,
            drain: None,
            synced_files: BTreeSet::new(),
            directory_handle: None,
            offset_dirs_changed: [false; ConsumerKind::COUNT],
            retry_table: Some(retry_table),
            retry_checkpoint,
            failure: None,
            disposition: InstallDisposition::Prepared,
            established: super::InstallFrontier::default(),
            backup_ready: false,
            rewinds_peer,
        })
    }

    /// Refuse an offer whose next offset is below this replica's offset
    /// counter, and say whether a rewind of the peer log explains a lower one.
    fn check_offer_rewind(
        &self,
        offsets_wire: &ConsumerOffsetsWire,
        commit_op: u64,
        isolated_retry: bool,
    ) -> Result<bool, PartitionInstallError> {
        // Anti-rewind against the LOCAL OFFSET COUNTER, not the commit
        // frontier: the partition journal is memory-only and
        // `restore_partition_view` restores view/log_view alone, so `commit_min`
        // is 0 after every restart however much data sits on disk -- the
        // `StaleTransfer` refusal of the caller is inert on exactly the canonical
        // rejoin. The counter is the one signal that is `Some`-equivalent in
        // EVERY state the offset space has advanced through (recovered bytes,
        // an installed frontier, a converge after a failed install --
        // `recovered_durable_offset` is `None` in the last two), and it is
        // precisely what a rewind corrupts: received prepares are pre-stamp,
        // `stamp_prepare_for_persistence` overwrites `base_offset` from this
        // counter and recomputes `batch_checksum` over it, so a rewound
        // counter persists different bytes and a different checksum on this
        // replica than on the rest of the group.
        //
        // The COMMITTED frontier, which is what an offer is comparable against:
        // `held_offset_frontier` reads 0 for a chain installed empty at frontier
        // N (its disk arm filters empty segments and the install clears the
        // journal), and a 0 skips the guard below entirely, letting a stale offer
        // rewind the counter under data this replica already claimed. The append
        // point is not usable either -- it can stand a lease block high -- but
        // only on a solo group, which never receives an offer.
        //
        // A shadow partition's counter is the floor of its committed peer
        // manifest, which a committed rewind lowers on every replica that
        // applies it. A replica that missed the rewind takes the lower frontier
        // only from a transfer that shows that rewind.
        let local_next_offset = self.install_rewind_frontier(isolated_retry);
        if local_next_offset == 0 || offsets_wire.next_offset >= local_next_offset {
            return Ok(false);
        }
        if !self.proves_peer_rewind(
            offsets_wire.machines.as_ref(),
            commit_op,
            offsets_wire.next_offset,
        ) {
            return Err(PartitionInstallError::OfferRewindsDurableData {
                offer_next_offset: offsets_wire.next_offset,
                local_next_offset,
            });
        }
        Ok(true)
    }

    fn install_directory(&self) -> Result<String, PartitionInstallError> {
        let directory = self
            .partition_dir
            .as_ref()
            .ok_or(PartitionInstallError::NoPartitionDir)?;
        if self.fatal().is_some() {
            return Err(PartitionInstallError::SwapIo {
                path: directory.clone(),
                source: std::io::Error::other("failed partition requires recovery before install"),
            });
        }
        Ok(directory.clone())
    }

    fn protected_install_retry(&self, isolated_retry: bool) -> Option<&PendingInstall> {
        if isolated_retry
            && let Some(crate::iggy_partition::PendingPartitionTransition::Install(previous)) =
                &self.transition
            && (previous.backup_ready
                || matches!(previous.disposition, InstallDisposition::Mutating))
        {
            return Some(previous);
        }
        None
    }

    fn install_rewind_frontier(&self, isolated_retry: bool) -> u64 {
        self.offset_frontier().max(
            self.protected_install_retry(isolated_retry)
                .map_or(0, |previous| previous.established.next_offset),
        )
    }

    fn admit_checkpoint_floor(
        &mut self,
        operation: Operation,
        len: usize,
        reuse_floor: bool,
    ) -> Result<Option<InstallFloor>, PartitionInstallError> {
        // Only the isolated retry has settled the old install's file work.
        let previous = match &mut self.transition {
            Some(crate::iggy_partition::PendingPartitionTransition::Install(previous))
                if reuse_floor =>
            {
                Some(&mut previous.floor)
            }
            _ => None,
        };
        self.log
            .journal()
            .inner
            .reserve_install_floor(operation, len, previous)
    }

    /// The install wipes the journal. The primary may have counted this
    /// replica's ack before its commit reached us. Acks wait for the
    /// contiguous WAL head, so protect held ops through that head. Held ops
    /// above it were never acked, and repair fetches them again after
    /// install. Protecting them as well refuses every offer under steady
    /// writes: while the serving peer builds the offer, repair journals the
    /// committed tail past the op the offer pinned. Without a WAL, protect
    /// the recorded acknowledgement frontier and the known commit instead.
    fn check_held_ops(
        &self,
        commit_op: u64,
        isolated_retry: bool,
    ) -> Result<(), PartitionInstallError> {
        // The old validation covered every protected op at or below its
        // offer. A mutating install can clear that evidence even without a WAL.
        let discarded_floor = self.discarded_install_op_floor().max(
            self.protected_install_retry(isolated_retry)
                .map_or(0, |previous| previous.established.commit_op),
        );
        if commit_op < discarded_floor {
            return Err(PartitionInstallError::OfferErasesHeldOps {
                commit_op,
                held_max: discarded_floor,
            });
        }
        self.check_held_journal(commit_op)?;
        // A replica that booted awaiting a transfer skipped its WAL replay, so
        // the journal read above is empty while its WAL still holds ops. An
        // offer at op 0 comes from a primary that holds nothing applied, and a
        // commit number in that WAL proves the group committed an op that the
        // offer would erase. Offers above op 0 pass: a commit number is a lower
        // bound, so a primary holding every op can offer less than this WAL
        // names, and in a group of two the refusal would never end, because a
        // waiting replica acknowledges nothing.
        if commit_op == 0 && self.unreplayed_commit > 0 {
            return Err(PartitionInstallError::OfferErasesHeldOps {
                commit_op,
                held_max: self.unreplayed_commit,
            });
        }
        Ok(())
    }

    fn check_held_journal(&self, commit_op: u64) -> Result<(), PartitionInstallError> {
        let held_max = self.install_protected_op_ceiling();
        let journal = &self.log.journal().inner;
        if commit_op < held_max && journal.holds_op_in(commit_op + 1..=held_max) {
            return Err(PartitionInstallError::OfferErasesHeldOps {
                commit_op,
                held_max,
            });
        }
        Ok(())
    }

    fn install_protected_op_ceiling(&self) -> u64 {
        self.persistence.as_ref().map_or_else(
            || {
                self.consensus()
                    .commit_max()
                    .max(self.acknowledged_op.get())
            },
            |persistence| persistence.head(),
        )
    }

    fn check_checkpoint_prepare(
        &self,
        offsets_wire: &ConsumerOffsetsWire,
        commit_op: u64,
    ) -> Result<Option<(Operation, usize)>, PartitionInstallError> {
        if !offsets_wire.checkpoint_prepare.is_empty() {
            let prepare = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(
                &offsets_wire.checkpoint_prepare,
            ))
            .map_err(|_| ConsumerOffsetsWireError::InvalidPrepareChecksum)?;
            let header = prepare.header();
            if header.op != commit_op
                || header.group != self.consensus().group()
                || Some(header.checksum) != offsets_wire.prepare_checksum
                || header.size as usize != offsets_wire.checkpoint_prepare.len()
                || (header.checksum != 0 && header.identity_checksum() != header.checksum)
                || (header.checksum_body != 0
                    && header.checksum_body
                        != prepare_body_checksum(
                            header.operation,
                            header.client,
                            &offsets_wire.checkpoint_prepare,
                            header.size,
                        ))
                || (header.operation == Operation::SendMessages
                    && decode_prepare_batch(prepare.as_slice()).is_err())
            {
                return Err(ConsumerOffsetsWireError::InvalidPrepareChecksum.into());
            }
            return Ok(Some((header.operation, prepare.as_slice().len())));
        }
        Ok(None)
    }

    /// The op of the delete that emptied the offer's offset table, `0` for an
    /// op the donor did not apply.
    ///
    /// The durable offset table has no frontier to compare, so the same
    /// rule keys on what each side holds. A replica that only holds external
    /// group offsets reads 0 in the anti-rewind check, and an offer that holds nothing at all
    /// would unlink every one of them. That is right only when a committed
    /// delete this replica has not applied emptied the donor's table: every
    /// offset held here was gone at that op.
    fn checked_emptied_at(
        &self,
        staged: &[StagedSegmentMeta],
        offsets_wire: &ConsumerOffsetsWire,
        commit_op: u64,
        commit_min: u64,
    ) -> Result<u64, PartitionInstallError> {
        let offer_holds_nothing = staged.is_empty()
            && offsets_wire.next_offset == 0
            && offsets_wire
                .offset_sections()
                .iter()
                .all(|entries| entries.is_empty());
        let local_offsets = self.install_local_offset_count();
        // An op past the offer's own is not one the donor applied.
        let emptied_at = if offsets_wire.emptied_at <= commit_op {
            offsets_wire.emptied_at
        } else {
            0
        };
        if offer_holds_nothing && local_offsets > 0 && emptied_at <= commit_min {
            return Err(PartitionInstallError::OfferErasesDurableOffsets { local_offsets });
        }
        Ok(emptied_at)
    }

    /// Sort the staged segments by base offset and refuse a duplicate or a
    /// hole between them.
    fn check_staged_segments(
        staged: &mut [StagedSegmentMeta],
    ) -> Result<(), PartitionInstallError> {
        staged.sort_unstable_by_key(|meta| meta.start_offset);
        for pair in staged.windows(2) {
            if pair[1].start_offset == pair[0].start_offset {
                return Err(PartitionInstallError::DuplicateSegment {
                    start_offset: pair[1].start_offset,
                });
            }
            // A segment whose first batch is marked to continue the log above
            // a gap starts above the end of the one before it, and that end is
            // just below where the mark says the gap starts. The mark is in the
            // bytes the walk verified, so the donor cannot lose a segment
            // between two others, or cut the tail of one, and still pass.
            let after_gap = pair[1].gap_start == Some(pair[0].end_offset + 1)
                && pair[1].start_offset > pair[0].end_offset + 1;
            if pair[1].start_offset != pair[0].end_offset + 1 && !after_gap {
                return Err(PartitionInstallError::SegmentSetHole {
                    previous_end: pair[0].end_offset,
                    next_start: pair[1].start_offset,
                });
            }
        }
        Ok(())
    }

    /// Decode the chain an offer carries and check that it describes this
    /// partition, with its remote segments running up to `first_local`, the
    /// first offset the install holds locally. A segment follows the one
    /// before it at once, or above a gap when it says that it starts after
    /// one: a remote segment in its record, the first local one in
    /// `first_local_gap_start`, which must start the gap where the remote
    /// segments end.
    fn check_transferred_chain(
        &self,
        bytes: &[u8],
        first_local: u64,
        first_local_gap_start: Option<u64>,
    ) -> Result<TransferredChain, PartitionInstallError> {
        let chain = decode_chain(bytes)
            .ok()
            .filter(|chain| !chain.torn_tail)
            .ok_or(PartitionInstallError::ChainUnreadable)?;
        let created_revision = chain.prefix.created_revision;
        if !self.owns_chain_prefix(&chain.prefix)
            || chain
                .records
                .iter()
                .filter_map(ChainRecord::segment)
                .any(|segment| segment.incarnation != created_revision)
        {
            return Err(PartitionInstallError::ForeignChain {
                recorded: chain.prefix,
            });
        }
        let live = LiveChain::new(&chain);
        let remote = live.remote_segments();
        let mut next_start = remote
            .first()
            .map_or(first_local, |first| first.start_offset);
        if let Some(trim_point) = live.trim_point()
            && next_start > trim_point.saturating_add(1)
        {
            return Err(PartitionInstallError::ChainFrontAboveTrimPoint {
                first_start: next_start,
                trim_point,
            });
        }
        for segment in &remote {
            let after_gap = segment.starts_after_gap && segment.start_offset > next_start;
            if segment.start_offset != next_start && !after_gap {
                return Err(PartitionInstallError::SegmentSetHole {
                    previous_end: next_start.saturating_sub(1),
                    next_start: segment.start_offset,
                });
            }
            next_start = segment.end_offset.saturating_add(1);
        }
        let local_after_gap = first_local_gap_start == Some(next_start) && first_local > next_start;
        if remote.last().is_some() && next_start != first_local && !local_after_gap {
            return Err(PartitionInstallError::SegmentSetHole {
                previous_end: next_start.saturating_sub(1),
                next_start: first_local,
            });
        }
        Ok(TransferredChain {
            chain,
            live,
            remote,
        })
    }

    /// Put the chain's remote segments in front of the staged ones. No bytes
    /// of theirs crossed, and their indexes are fetched when a read needs them.
    fn plant_transferred_remote_segments(&mut self, chain: Option<&TransferredChain>) {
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

    /// Execute the install phases for an isolated, unmounted partition.
    /// A retry first settles outstanding file work. Restage artifacts whose
    /// temporary files may have been consumed by the cancelled install.
    ///
    /// # Errors
    /// Returns validation, drain, swap or convergence failures without publishing an invalid history.
    pub async fn install_state_transfer(
        &mut self,
        config: &PartitionsConfig,
        commit_op: u64,
        staged: Vec<StagedSegmentMeta>,
        offsets_bytes: &[u8],
    ) -> Result<PartitionInstallOutcome, PartitionInstallError> {
        self.install_state_transfer_with_chain(config, commit_op, staged, offsets_bytes, None)
            .await
    }

    /// [`Self::install_state_transfer`] of an offer that carries the sender's
    /// segment chain.
    ///
    /// # Errors
    /// As [`Self::install_state_transfer`], plus the chain's own refusals.
    pub async fn install_state_transfer_with_chain(
        &mut self,
        config: &PartitionsConfig,
        commit_op: u64,
        staged: Vec<StagedSegmentMeta>,
        offsets_bytes: &[u8],
        chain_bytes: Option<&[u8]>,
    ) -> Result<PartitionInstallOutcome, PartitionInstallError> {
        // A retry must accept the completion in the original transition
        // before replacing it or reusing any of its final names.
        self.settle_inline_install_io().await;
        if let Some(crate::iggy_partition::PendingPartitionTransition::Install(previous)) =
            &self.transition
            && matches!(
                previous.phase,
                InstallPhase::Done | InstallPhase::DiscardOffsets(_)
            )
            && matches!(
                previous.failure,
                Some(
                    PartitionInstallError::OfferErasesHeldOps { .. }
                        | PartitionInstallError::ConvergeFailed { .. }
                )
            )
        {
            return self.run_inline_install(config).await;
        }
        // Failed cleanup also needs acceptance: the remaining paths transfer
        // to install at the frontier, and a failed trim fences until repair.
        let _settled_retention = self.settle_inline_retention_io().await;
        if self.io_active.is_retiring() || self.is_shutting_down() {
            return Err(PartitionInstallError::ShuttingDown);
        }
        if self.io_active.get().is_some() {
            return Err(PartitionInstallError::SwapIo {
                path: self.partition_dir.clone().unwrap_or_default(),
                source: std::io::Error::other("a dispatched file job is still in flight"),
            });
        }
        let peer = self.consensus().primary_index(self.consensus().view());
        let mut pending = self.prepare_state_transfer_install(
            commit_op,
            staged,
            offsets_bytes,
            chain_bytes,
            peer,
            true,
        )?;
        if let Some(crate::iggy_partition::PendingPartitionTransition::Install(previous)) =
            &self.transition
        {
            pending.disposition = previous.disposition;
            pending.established = previous.established;
            pending.cleared_journal_head = previous.cleared_journal_head;
            // A rescan cannot rediscover files the old attempt unlinked.
            pending.offset_dirs_changed = previous.offset_dirs_changed;
            // Retain the rollback point from before either attempt mutated
            // live files. A backup already retired by the old install cannot
            // be reused and the retry must take its own.
            pending.backup_ready = previous.backup_ready;
            // A rename may have landed before the cancelled install opened
            // that segment. A retry must remove even those untracked names.
            pending.sweep_untracked_logs |=
                matches!(previous.disposition, InstallDisposition::Mutating);
        }
        self.cancel_primary_transfer(crate::iggy_partition::TransferCancel::StateInstall);
        self.transition = Some(crate::iggy_partition::PendingPartitionTransition::Install(
            Box::new(pending),
        ));
        self.run_inline_install(config).await
    }

    async fn run_inline_install(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<PartitionInstallOutcome, PartitionInstallError> {
        loop {
            if self.io_active.is_retiring() {
                return Err(PartitionInstallError::ShuttingDown);
            }
            match self.drive_install_io().await {
                crate::PartitionIoStep::Progress => {}
                crate::PartitionIoStep::Ready(_) => {
                    match self.capture_install_io::<journal::superblock::PingPongSuperblock>(config)
                    {
                        Ok(job) => {
                            let storage = self.storage();
                            #[cfg(test)]
                            let storage = self
                                .io_active
                                .install_disk_io
                                .get()
                                .map_or(storage, crate::WalStorage::new);
                            let runtime = self
                                .persistence
                                .as_ref()
                                .and_then(|wal| wal.group_commit_runtime())
                                .cloned();
                            self.io_active.start_inline(
                                crate::io::InlineIoKind::Install,
                                Box::pin(async move {
                                    let runtime = runtime
                                        .as_deref()
                                        .unwrap_or(&crate::read_runtime::CompioRuntime);
                                    job.execute_with_storage(&storage, runtime).await
                                }),
                            );
                            self.settle_inline_install_io().await;
                        }
                        Err(error) => self.fail_install_capture(error),
                    }
                }
                crate::PartitionIoStep::Pending => {
                    if let Some(persistence) = &self.persistence {
                        if let Err(source) = persistence
                            .drain_with_timeout(|timeout| {
                                self.consensus().message_bus().sleep(timeout)
                            })
                            .await
                            && let Some(crate::iggy_partition::PendingPartitionTransition::Install(
                                mut install,
                            )) = self.transition.take()
                        {
                            let error = PartitionInstallError::SwapIo {
                                path: install.partition_dir.clone(),
                                source,
                            };
                            self.fail_install(&mut install, error);
                            self.transition = Some(
                                crate::iggy_partition::PendingPartitionTransition::Install(install),
                            );
                        }
                    } else {
                        return Err(PartitionInstallError::SwapIo {
                            path: self.partition_dir.clone().unwrap_or_default(),
                            source: std::io::Error::other(
                                "isolated install has an unresolved phase",
                            ),
                        });
                    }
                }
                crate::PartitionIoStep::InstallFinished { outcome, .. } => return outcome,
                crate::PartitionIoStep::WireActions(_)
                | crate::PartitionIoStep::Transition(_)
                | crate::PartitionIoStep::PrimaryTransfer(_)
                | crate::PartitionIoStep::ViewApplied { .. }
                | crate::PartitionIoStep::QuarantineFinished(_)
                | crate::PartitionIoStep::TransferReady => {
                    unreachable!("install driver returns only install steps")
                }
            }
        }
    }

    pub(crate) fn inline_install_io_pending(&self) -> bool {
        self.io_active.inline_kind() == Some(crate::io::InlineIoKind::Install)
    }

    pub(crate) async fn settle_inline_install_io(&mut self) {
        if self.inline_install_io_pending()
            && let Some(result) = self.io_active.settle_inline().await
            && !self.io_active.is_retiring()
            && matches!(
                self.transition,
                Some(crate::iggy_partition::PendingPartitionTransition::Install(
                    _
                ))
            )
        {
            if let crate::PartitionIoResult::Superblock(result) = result {
                // Install writes are admitted only outside retry backoff.
                let verdict = if self.accept_superblock(result, false) {
                    crate::PartitionIoVerdict::Ready
                } else {
                    crate::PartitionIoVerdict::Failed
                };
                let _step = self.drive_install_phase(verdict);
            } else {
                self.accept_install_io(result);
            }
        }
    }
}
