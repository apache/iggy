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
mod jobs;
mod remote_preflight;

pub use remote_preflight::{TransferPreflightStep, TransferRemotePreflight, ValidatedReplacements};

use super::{
    ConsumerOffsetsWire, ConsumerOffsetsWireError, InstallDisposition, InstallFilePhase,
    InstallPhase, OFFSET_PERSIST_CONCURRENCY, PartitionInstallError, PartitionInstallOutcome,
    PartitionStateTransferOffer, PendingInstall, RemoteInstallCheck, RemoteReplacementProof,
    ReuseScanMemo, SEGMENT_SWEEP_STACK_BYTES, SegmentChecksumMemo, StagedSegmentMeta,
    TransferredChain, checked_retry_table, retry_checkpoint_bytes,
};
use crate::consumer_offset_capacity::DurableOffsetState;
use crate::iggy_partition::{
    PendingPartitionTransition, SuperblockIntent, materialization_batch_meta,
};
use crate::repair_memory::InstallFloor;
use crate::segment::SegmentLocation;
use crate::segment_chain::{ChainRecord, LiveChain, SegmentRecord};
use crate::state_transfer::{LocalExpiry, TransferSlot};
use crate::types::PartitionsConfig;
use crate::{IggyPartition, LinkGeneration};
use consensus::{Consensus as _, Sequencer as _};
use futures::channel::oneshot;
use iggy_binary_protocol::{Operation, PrepareHeader, prepare_body_checksum};
use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset};
use iggy_object_store::TierScope;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::iobuf::Owned;
use server_common::send_messages::decode_prepare_batch;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::mem::size_of;
use std::num::NonZeroU64;
use std::path::{Path, PathBuf};
use std::rc::Rc;
use std::sync::atomic::Ordering;
use std::time::Duration;

// After rechecking, do not wait indefinitely for a file worker to retire the
// backup. This handoff is separate from the time budget of the HEAD pass.
const REMOTE_RETIREMENT_HANDOFF: Duration = Duration::from_secs(5);

// An offered checkpoint commits its prefix. A missing parent does not
// disprove an old batch, but a known different checksum excludes that fork.
fn batch_belongs_to_offer(
    op: u64,
    checksum: u128,
    commit_op: u64,
    floor: u64,
    history: &BTreeMap<u64, u128>,
) -> bool {
    op <= commit_op
        && (op <= floor
            || checksum == 0
            || history
                .get(&op)
                .is_none_or(|&canonical| canonical == checksum))
}

fn remote_replacement_indices(
    remote: &[SegmentRecord],
    local: impl Iterator<Item = (u64, u64)>,
    resident: impl Iterator<Item = (u64, u64)>,
    wal: impl Iterator<Item = (u64, u64)>,
) -> Vec<usize> {
    let (mut local, mut resident, mut wal) =
        (local.peekable(), resident.peekable(), wal.peekable());
    let Some(first) = [local.peek(), resident.peek(), wal.peek()]
        .into_iter()
        .flatten()
        .map(|&(start, _)| start)
        .min()
    else {
        return Vec::new();
    };
    let first_index = remote.partition_point(|record| record.end_offset < first);
    let mut replacements = Vec::new();
    // The three ordered sources can have different batch and segment boundaries.
    for (index, record) in remote.iter().enumerate().skip(first_index) {
        while local
            .next_if(|&(_, end)| end < record.start_offset)
            .is_some()
        {}
        while resident
            .next_if(|&(_, end)| end < record.start_offset)
            .is_some()
        {}
        while wal.next_if(|&(_, end)| end < record.start_offset).is_some() {}
        let candidates = [local.peek(), resident.peek(), wal.peek()];
        if candidates.iter().all(Option::is_none) {
            break;
        }
        if candidates
            .into_iter()
            .flatten()
            .any(|&(start, _)| start <= record.end_offset)
        {
            replacements.push(index);
        }
    }
    replacements
}

impl RemoteReplacementProof {
    fn is_fresh(&self) -> bool {
        self.store
            .runtime()
            .now()
            .saturating_duration_since(self.completed)
            < REMOTE_RETIREMENT_HANDOFF
    }

    pub(crate) fn expired(&self) -> Option<PartitionInstallError> {
        (!self.is_fresh()).then_some(PartitionInstallError::UnconfirmedRemoteReplacement {
            start_offset: self.first_offset,
        })
    }
}

impl<T> RemoteInstallCheck<T> {
    fn observe(&mut self) -> Option<Result<T, u64>> {
        self.ready.take().or_else(|| {
            self.answer
                .try_recv()
                .unwrap_or_else(|_| Some(Err(self.first_offset)))
        })
    }

    async fn wait(&mut self) {
        if self.ready.is_none() {
            self.ready = Some((&mut self.answer).await.unwrap_or(Err(self.first_offset)));
        }
    }
}

impl PendingInstall {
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

    /// Whether an active install has emptied the in-memory journal and not yet
    /// published the installed commit point.
    #[must_use]
    pub fn install_journal_cleared(&self) -> bool {
        matches!(
            &self.transition,
            Some(PendingPartitionTransition::Install(install)) if install.journal_cleared
        )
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
            && let Err(error) = self.check_transferred_peer_log(
                &install.offsets_wire,
                install.commit_op,
                false,
                install.rewinds_peer,
            )
        {
            self.fail_install(install, error);
            return;
        }
        // The lane has finished selected commits and materialization. Recheck
        // each new offer even when it inherits the previous WAL drain.
        if let Some(chain) = &install.chain {
            install.remote_replacements = self.remote_replacements_for(
                install.commit_op,
                &install.offsets_wire,
                &chain.remote,
            );
        }
        install.phase = InstallPhase::Drain;
    }

    fn drive_install_drain(&mut self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        // A peer frontier write may have landed since admission without publishing a manifest.
        if self.peer_log().is_some() {
            match self.check_install_rewind(&install.offsets_wire, install.commit_op, false) {
                Ok(rewinds_peer) => install.rewinds_peer = rewinds_peer,
                Err(error) => {
                    self.fail_install(install, error);
                    return crate::PartitionIoStep::Progress;
                }
            }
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
                Err(source) => self.fail_install(
                    install,
                    PartitionInstallError::SwapIo {
                        path: self.partition_dir.clone().unwrap_or_default(),
                        source,
                    },
                ),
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

    fn preflight(&self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        if matches!(install.phase, InstallPhase::Preflight(None)) {
            let replacements = std::mem::take(&mut install.remote_replacements);
            let (Some(&first), Some(chain)) = (replacements.first(), &install.chain) else {
                install.validated_replacements = None;
                install.phase = InstallPhase::Frontier;
                return crate::PartitionIoStep::Progress;
            };
            let prefix = chain.chain.prefix;
            let needed: Vec<_> = replacements
                .into_iter()
                .map(|index| chain.remote[index])
                .collect();
            let (reused, missing) = install.validated_replacements.take().map_or_else(
                || (Vec::new(), needed.clone()),
                |validated| validated.partition_for(prefix, &needed),
            );
            let Some(store) = self.remote_segments().cloned() else {
                let first_offset = missing
                    .first()
                    .map_or(chain.remote[first].start_offset, |record| {
                        record.start_offset
                    });
                return Self::refuse_remote_replacement(install, first_offset);
            };
            if missing.is_empty() {
                install.validated_replacements = Some(ValidatedReplacements::from_pairs(
                    prefix,
                    store,
                    &needed,
                    reused,
                    Vec::new(),
                ));
                install.phase = InstallPhase::Frontier;
                return crate::PartitionIoStep::Progress;
            }
            let first_offset = missing[0].start_offset;
            install.phase =
                InstallPhase::Preflight(Some(self.spawn_remote_check(first_offset, async move {
                    let versions = store.validate_replacements(prefix, missing.iter()).await?;
                    let newly_validated = missing.into_iter().zip(versions).collect();
                    Ok(ValidatedReplacements::from_pairs(
                        prefix,
                        store,
                        &needed,
                        reused,
                        newly_validated,
                    ))
                })));
        }
        let InstallPhase::Preflight(Some(check)) = &mut install.phase else {
            unreachable!("remote preflight has started");
        };
        match check.observe() {
            None => crate::PartitionIoStep::Pending,
            Some(Ok(versions)) => {
                install.validated_replacements = Some(versions);
                install.phase = InstallPhase::Frontier;
                crate::PartitionIoStep::Progress
            }
            Some(Err(start_offset)) => Self::refuse_remote_replacement(install, start_offset),
        }
    }

    fn spawn_remote_check<T: 'static>(
        &self,
        first_offset: u64,
        check: impl Future<Output = Result<T, u64>> + 'static,
    ) -> RemoteInstallCheck<T> {
        let (report, answer) = oneshot::channel();
        let scope = TierScope::new();
        let token = scope.token();
        let wake = self.io_wake();
        self.consensus().message_bus().spawn(async move {
            if let Ok(checked) = token.run_until_cancelled(check).await
                && report.send(checked).is_ok()
            {
                wake();
            }
        });
        RemoteInstallCheck {
            first_offset,
            answer,
            ready: None,
            _scope: scope,
        }
    }

    fn recheck(&mut self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        let InstallPhase::Recheck(pending) = &mut install.phase else {
            unreachable!("the driver is in remote recheck");
        };
        if let Some(ValidatedReplacements {
            prefix,
            store,
            first_offset,
            versions,
            ..
        }) = install.validated_replacements.take()
        {
            *pending = Some(self.spawn_remote_check(first_offset, async move {
                let completed = store
                    .recheck_replacements(prefix, first_offset, versions)
                    .await?;
                Ok(RemoteReplacementProof {
                    completed,
                    first_offset,
                    store,
                })
            }));
        }
        let Some(check) = pending else {
            unreachable!("remote recheck has started");
        };
        match check.observe() {
            None => return crate::PartitionIoStep::Pending,
            Some(Ok(proof)) => {
                install.remote_proof = Some(proof);
                install.phase = InstallPhase::FinishBackup;
            }
            Some(Err(start_offset)) => self.fail_install(
                install,
                PartitionInstallError::UnconfirmedRemoteReplacement { start_offset },
            ),
        }
        crate::PartitionIoStep::Progress
    }

    pub(super) fn remote_replacements_for(
        &self,
        commit_op: u64,
        offsets_wire: &ConsumerOffsetsWire,
        remote: &[SegmentRecord],
    ) -> Vec<usize> {
        let Some(last_remote) = remote.last() else {
            return Vec::new();
        };
        let segments = self.log.segments();
        let first_local =
            segments.partition_point(|segment| segment.location == SegmentLocation::Remote);
        let local = self.untrimmed_local_segment_range().into_iter().chain(
            segments[first_local..]
                .iter()
                .filter(|segment| segment.size.as_bytes_u64() != 0)
                .map(|segment| (segment.start_offset, segment.end_offset)),
        );

        let journal = &self.log.journal().inner;
        let floor = self.fence_floor();
        let resident = if commit_op != 0
            && journal
                .oldest_resident_offset()
                .is_some_and(|offset| offset <= last_remote.end_offset)
        {
            journal.resident_message_entries()
        } else {
            Vec::new()
        };
        let unreplayed = self
            .persistence
            .as_ref()
            .map(|persistence| persistence.unreplayed_messages());
        let offer_history =
            if resident.is_empty() && unreplayed.as_deref().is_none_or(<[_]>::is_empty) {
                BTreeMap::new()
            } else {
                self.offer_history(offsets_wire, floor)
            };
        let belongs_to_offer =
            |op, checksum| batch_belongs_to_offer(op, checksum, commit_op, floor, &offer_history);
        let resident_ranges = resident.iter().filter_map(|entry| {
            let header = bytemuck::checked::try_from_bytes::<PrepareHeader>(
                entry.as_slice().get(..size_of::<PrepareHeader>())?,
            )
            .ok()?;
            if !belongs_to_offer(header.op, header.checksum) {
                return None;
            }
            let batch = materialization_batch_meta(entry, None).ok()??;
            let end = batch.base_offset + (u64::from(batch.message_count) - 1);
            Some((batch.base_offset, end))
        });
        let mut wal_ranges = Vec::new();
        if let Some((persistence, unreplayed)) = self.persistence.as_ref().zip(unreplayed) {
            // Compute one envelope for both the preflight and the recheck
            // after the install swaps out the original WAL.
            wal_ranges.extend(unreplayed.iter().filter_map(|batch| {
                (batch.start <= last_remote.end_offset
                    && belongs_to_offer(batch.op, batch.checksum)
                    && persistence.checksum(batch.op) == Some(batch.checksum))
                .then_some((batch.start, batch.end))
            }));
            wal_ranges.sort_unstable();
        }
        remote_replacement_indices(remote, local, resident_ranges, wal_ranges.into_iter())
    }

    fn offer_history(&self, offsets: &ConsumerOffsetsWire, floor: u64) -> BTreeMap<u64, u128> {
        let mut history = BTreeMap::new();
        let Some(checkpoint) = offsets
            .checkpoint_prepare
            .get(..size_of::<PrepareHeader>())
            .and_then(|bytes| {
                bytemuck::checked::try_pod_read_unaligned::<PrepareHeader>(bytes).ok()
            })
            .filter(|header| {
                header.op > floor
                    && header.checksum != 0
                    && header.partition_incarnation == self.created_revision()
            })
        else {
            return history;
        };
        let journal = &self.log.journal().inner;
        let _: Option<u128> = history.insert(checkpoint.op, checkpoint.checksum);
        let mut expected = checkpoint.parent;
        for op in (floor + 1..checkpoint.op).rev() {
            if expected == 0 {
                break;
            }
            // The child names the canonical identity at this op even if no
            // matching local header can continue the proof further back.
            let _: Option<u128> = history.insert(op, expected);
            let Some(header) = journal
                .repair_header(op)
                .filter(|header| header.checksum == expected)
            else {
                break;
            };
            expected = header.parent;
        }
        history
    }

    fn refuse_remote_replacement(
        install: &mut PendingInstall,
        start_offset: u64,
    ) -> crate::PartitionIoStep {
        install.failure =
            Some(PartitionInstallError::UnconfirmedRemoteReplacement { start_offset });
        // No live file or frontier changed. Retire the rollback backup, not the
        // original log or WAL; ordinary post-swap failure handling would fence it.
        install.phase = if matches!(install.recovery.disposition, InstallDisposition::Backup) {
            InstallPhase::FinishBackup
        } else {
            InstallPhase::DiscardOffsets(0)
        };
        crate::PartitionIoStep::Progress
    }

    fn stale_remote_replacement(&self, proof: Option<&RemoteReplacementProof>) -> Option<u64> {
        let proof = proof?;
        (!proof.is_fresh()
            || self
                .remote_segments()
                .is_none_or(|store| !Rc::ptr_eq(store, &proof.store)))
        .then_some(proof.first_offset)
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
            // The final write lowers the durable frontier to the installed
            // one when a rewind of the peer log explains the lower one, since
            // the replaced data is gone.
            if install.rewinds_peer {
                return Some(Self::peer_rewind_intent(self.offset_frontier()));
            }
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
            if self.has_io_dispatcher() {
                return crate::PartitionIoStep::Pending;
            }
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

    fn refuse_backup_retirement(&mut self) -> bool {
        use crate::iggy_partition::PendingPartitionTransition;

        let Some(PendingPartitionTransition::Install(pending)) = &self.transition else {
            return false;
        };
        if !matches!(pending.phase, InstallPhase::FinishBackup) {
            return false;
        }
        let Some(start_offset) = self.stale_remote_replacement(pending.remote_proof.as_ref())
        else {
            return false;
        };
        let Some(PendingPartitionTransition::Install(mut install)) = self.transition.take() else {
            unreachable!("the backup belongs to the current install");
        };
        self.fail_install(
            &mut install,
            PartitionInstallError::UnconfirmedRemoteReplacement { start_offset },
        );
        self.transition = Some(PendingPartitionTransition::Install(install));
        true
    }

    fn begin_install_swap(&mut self, install: &mut PendingInstall) {
        install.recovery.disposition = InstallDisposition::Mutating;
        self.cancel_history_maintenance();
        self.take_over_retention_cleanup();
        self.invalidate_poll_history();
        self.invalidate_segment_reads();
        self.segment_checksum_cache.borrow_mut().clear();
        self.drop_segment_chain();
        let _: Option<Box<ReuseScanMemo>> = self.reuse_scan_memo.borrow_mut().take();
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
        } else if self.fatal.is_none() && !self.materialization_missing {
            // A failure that leaves the partition serving keeps the old log.
            // The drain refused the follow of a manifest committed meanwhile,
            // such as a rewind whose collapse landed then, and nothing else
            // follows it again.
            self.follow_committed_peer_manifest();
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

    pub(crate) fn accept_install_io(&mut self, result: crate::PartitionIoResult) {
        let Some(PendingPartitionTransition::Install(mut install)) = self
            .transition
            .take_if(|transition| matches!(transition, PendingPartitionTransition::Install(_)))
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
        install.journal_cleared = true;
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
                recovered: false,
            },
        );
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
        let front = self
            .log
            .segments()
            .first()
            .map(|segment| segment.start_offset);
        let front_gap_start = install
            .staged
            .first()
            .filter(|meta| Some(meta.start_offset) == front)
            .and_then(|meta| meta.gap_start);
        self.update_installed_trim_point(front, front_gap_start);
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
        install.journal_cleared = false;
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
        let _: Option<Box<ReuseScanMemo>> = self.reuse_scan_memo.borrow_mut().take();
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

    // A boot awaiting transfer skips WAL replay. Empty segment files alone
    // cannot authorize resetting a batch that belongs to the offered prefix.
    fn check_empty_transfer_messages(
        &self,
        offsets: &ConsumerOffsetsWire,
        commit_op: u64,
        expiry: Option<LocalExpiry>,
    ) -> Result<(), PartitionInstallError> {
        if self.offset_frontier() > offsets.next_offset
            || self.log.segments().iter().any(|segment| {
                segment.size.as_bytes_u64() > 0
                    && expiry.is_none_or(|record| {
                        !record.covers(segment.start_offset, segment.end_offset)
                    })
            })
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        let journal = &self.log.journal().inner;
        let pending = self
            .persistence
            .as_ref()
            .map(|wal| (wal, wal.unreplayed_messages()));
        if journal.oldest_resident_offset().is_none()
            && pending
                .as_ref()
                .is_none_or(|(_, batches)| batches.is_empty())
        {
            return Ok(());
        }
        let floor = self.fence_floor();
        let history = self.offer_history(offsets, floor);
        let belongs =
            |op, checksum| batch_belongs_to_offer(op, checksum, commit_op, floor, &history);
        let unproven = |start, end| expiry.is_none_or(|expiry| !expiry.covers(start, end));
        if let Some((wal, batches)) = pending
            && batches.iter().any(|batch| {
                unproven(batch.start, batch.end)
                    && belongs(batch.op, batch.checksum)
                    && wal.checksum(batch.op) == Some(batch.checksum)
            })
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        for entry in journal.resident_message_entries() {
            let header = entry
                .as_slice()
                .get(..size_of::<PrepareHeader>())
                .and_then(|bytes| bytemuck::checked::try_from_bytes::<PrepareHeader>(bytes).ok())
                .ok_or(ConsumerOffsetsWireError::InvalidAppendReservation)?;
            if belongs(header.op, header.checksum)
                && let Some(batch) = materialization_batch_meta(&entry, None)
                    .map_err(|_| ConsumerOffsetsWireError::InvalidAppendReservation)?
                && unproven(
                    batch.base_offset,
                    batch.base_offset + (u64::from(batch.message_count) - 1),
                )
            {
                return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
            }
        }
        Ok(())
    }

    fn reserve_transferred_tail(
        &self,
        commit_op: u64,
        offsets: &ConsumerOffsetsWire,
        staged: &[StagedSegmentMeta],
        chain: Option<&mut TransferredChain>,
        local_expiry: Option<LocalExpiry>,
    ) -> Result<(), PartitionInstallError> {
        if let Some(expiry) = local_expiry {
            // Decode checked the exact exclusive frontier. A locally held tail
            // past it or a chain describing retained data contradicts the proof.
            return if self
                .expiry_frontier(offsets.next_offset)
                .is_some_and(|expected| expiry.same_frontier(expected))
                && staged.is_empty()
                && chain.is_none()
            {
                self.check_empty_transfer_messages(offsets, commit_op, local_expiry)
            } else {
                Err(ConsumerOffsetsWireError::InvalidAppendReservation.into())
            };
        }
        let Some(reserved) = offsets.reserved_append_offset else {
            // A pre-v16 empty singleton can still populate an empty learner.
            // Its frontier alone cannot retire a learner's local or resident messages.
            if staged.is_empty()
                && chain.is_none()
                && self.expiry_frontier(offsets.next_offset).is_some()
            {
                return self.check_empty_transfer_messages(offsets, commit_op, None);
            }
            return Ok(());
        };
        if let Some(anchor) = reserved.anchor(offsets.next_offset) {
            // The staged walk (or the checked remote chain) supplies the exact
            // near side. Never create an anchor for a missing or shorter log.
            let predecessor = staged
                .last()
                .map(|tail| (tail.start_offset, tail.end_offset))
                .or_else(|| {
                    chain
                        .as_deref()?
                        .remote
                        .last()
                        .map(|tail| (tail.start_offset, tail.end_offset))
                });
            return if predecessor == Some((anchor.sealed_start, anchor.sealed_end)) {
                Ok(())
            } else {
                Err(ConsumerOffsetsWireError::InvalidAppendReservation.into())
            };
        }
        if offsets.next_offset != 0 && chain.is_none() {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        // A v13 reservation does not name a predecessor. A matching trim must
        // account for any local history that the new empty tail replaces.
        if self
            .log
            .segments()
            .iter()
            .any(|segment| segment.size.as_bytes_u64() > 0)
            && chain
                .as_deref()
                .and_then(|chain| chain.live.trim_point())
                .and_then(|trim| trim.checked_add(1))
                != Some(offsets.next_offset)
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        if !staged.is_empty() {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        if let Some(chain) = chain {
            let next_offset = offsets.next_offset;
            if chain.chain.records.iter().any(|record| {
                !matches!(record, ChainRecord::TrimPoint(trim)
                    if trim.checked_add(1) == Some(next_offset))
            }) || (next_offset > 0 && chain.live.trim_point().is_none())
            {
                return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
            }
            // Recovery needs the physical tail; the wire trim covers only the offered cut.
            chain.chain.records = vec![ChainRecord::TrimPoint(reserved.offset - 1)];
            chain.chain.valid_len = chain.chain.encoded_len() as u64;
            chain.live = LiveChain::new(&chain.chain);
        }
        Ok(())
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
        self.require_recoverable_install()?;
        // ---- check phase: nothing below may mutate live state. Staging
        // writes only sibling files the install can abandon. ----
        let partition_dir = self
            .partition_dir
            .clone()
            .ok_or(PartitionInstallError::NoPartitionDir)?;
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
        let (offsets_wire, mut proofs) = ConsumerOffsetsWire::decode_with_proofs(offsets_bytes)?;
        offsets_wire.validate_owners(self.created_revision(), commit_op)?;
        self.check_machines_snapshot(offsets_wire.machines.as_ref(), commit_op)
            .map_err(PartitionInstallError::StateMachines)?;
        if self.history_deleted() && offsets_wire.history_transition != self.history_transition {
            return Err(ConsumerOffsetsWireError::InvalidOwnership.into());
        }
        let retry_table = checked_retry_table(&offsets_wire, commit_op, self.dedup().capacity())
            .map_err(PartitionInstallError::RetryProtection)?;
        let checkpoint = self.check_checkpoint_prepare(&offsets_wire, commit_op)?;
        // A restart or an empty install can reset commit_min while the disk
        // still owns offsets. Check the committed frontier and the reservation.
        let rewinds_peer =
            self.check_transfer_frontiers(&offsets_wire, commit_op, isolated_retry)?;
        self.check_transferred_peer_log(
            &offsets_wire,
            commit_op,
            !staged.is_empty()
                || chain_bytes.is_some()
                || !proofs.anchors.is_empty()
                || proofs.local_expiry.is_some()
                || offsets_wire.reserved_append_offset.is_some(),
            rewinds_peer,
        )?;
        let emptied_at = self.checked_emptied_at(&staged, &offsets_wire, commit_op, commit_min)?;
        let next_offset = offsets_wire.next_offset;
        Self::order_staged_segments(&mut staged, next_offset)?;
        let (chain, plant_empty_tail, size_bytes) = self.check_install_chain(
            commit_op,
            chain_bytes,
            &staged,
            &offsets_wire,
            &proofs,
            isolated_retry,
        )?;
        proofs.anchors.extend(
            offsets_wire
                .reserved_append_offset
                .and_then(|reserved| reserved.anchor(next_offset)),
        );
        let planned_offsets = self.plan_transfer_offset_writes(&offsets_wire)?;
        let retry_checkpoint = self.install_retry_checkpoint(commit_op, &offsets_wire);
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
            journal_cleared: false,
            peer,
            isolated: isolated_retry,
            partition_dir,
            staged,
            proofs,
            size_bytes,
            chain,
            remote_replacements: Vec::new(),
            validated_replacements: self.take_validated_replacements(),
            remote_proof: None,
            plant_empty_tail,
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
            offset_dirs_changed: self.initial_offset_dirs_changed(),
            retry_table: Some(retry_table),
            retry_checkpoint,
            failure: None,
            recovery: super::InstallRecovery::default(),
            rewinds_peer,
        })
    }

    fn take_validated_replacements(&mut self) -> Option<ValidatedReplacements> {
        self.transfer_preflight
            .take()
            .filter(|preflight| preflight.view == self.consensus().view())
            .and_then(|preflight| preflight.validated)
    }

    fn initial_offset_dirs_changed(&self) -> [bool; ConsumerKind::COUNT] {
        ConsumerKind::ALL
            .map(|kind| self.persistence.is_some() && self.consumer_offsets_dir(kind).is_some())
    }

    fn install_retry_checkpoint(
        &self,
        commit_op: u64,
        offsets_wire: &ConsumerOffsetsWire,
    ) -> Vec<u8> {
        if self.persistence.is_some() {
            retry_checkpoint_bytes(
                self.consensus().group(),
                self.created_revision(),
                commit_op,
                offsets_wire,
            )
        } else {
            Vec::new()
        }
    }

    fn order_staged_segments(
        staged: &mut [StagedSegmentMeta],
        next_offset: u64,
    ) -> Result<(), PartitionInstallError> {
        staged.sort_unstable_by_key(|meta| meta.start_offset);
        if let Some(tail) = staged.last()
            && tail.end_offset.checked_add(1) != Some(next_offset)
        {
            return Err(PartitionInstallError::TailOffsetMismatch {
                end_offset: tail.end_offset,
                next_offset,
            });
        }
        Ok(())
    }

    /// Check the offer's frontiers, and say whether a rewind of the peer log
    /// explains a frontier below this replica's, see
    /// [`Self::check_install_rewind`].
    fn check_transfer_frontiers(
        &self,
        offsets: &ConsumerOffsetsWire,
        commit_op: u64,
        isolated_retry: bool,
    ) -> Result<bool, PartitionInstallError> {
        if offsets.reserved_append_offset.is_some()
            && (self.consensus().replica_count() != 1 || !self.can_persist_append_reservation())
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        let rewinds_peer = self.check_install_rewind(offsets, commit_op, isolated_retry)?;
        if self.consensus().is_learner()
            && let Some(local_append) = self.checkpoint_append_reservation()
            && offsets.append_start() < local_append
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        Ok(rewinds_peer)
    }

    fn protected_install_retry(&self, isolated_retry: bool) -> Option<&PendingInstall> {
        if isolated_retry
            && let Some(crate::iggy_partition::PendingPartitionTransition::Install(previous)) =
                &self.transition
            && (previous.recovery.backup_ready
                || matches!(previous.recovery.disposition, InstallDisposition::Mutating))
        {
            return Some(previous);
        }
        None
    }

    /// Refuse an offer whose next offset is below this replica's frontier,
    /// and say whether a rewind of the peer log explains a lower one.
    fn check_install_rewind(
        &self,
        offsets: &ConsumerOffsetsWire,
        commit_op: u64,
        isolated_retry: bool,
    ) -> Result<bool, PartitionInstallError> {
        // A cold shadow may still be replaying the manifest for its durable peer frontier.
        let frontier = if self.peer_log().is_some() {
            self.peer_replay_frontier()
        } else {
            self.offset_frontier()
        };
        let local_next_offset = self
            .protected_install_retry(isolated_retry)
            .map_or(frontier, |previous| {
                frontier.max(previous.recovery.established.next_offset)
            });
        let offer_next_offset = offsets.next_offset;
        if offer_next_offset >= local_next_offset {
            return Ok(false);
        }
        // A shadow partition's frontier is the floor of its committed peer
        // manifest, which a committed rewind lowers on every replica that
        // applies it. A replica that missed the rewind takes the lower
        // frontier only from a transfer that shows that rewind.
        if self.proves_peer_rewind(
            offsets.machines.as_ref(),
            commit_op,
            offer_next_offset,
            local_next_offset,
        ) {
            return Ok(true);
        }
        Err(PartitionInstallError::OfferRewindsDurableData {
            offer_next_offset,
            local_next_offset,
        })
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
                .map_or(0, |previous| previous.recovery.established.commit_op),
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

    fn check_checkpoint_prepare(
        &self,
        offsets_wire: &ConsumerOffsetsWire,
        commit_op: u64,
    ) -> Result<Option<(Operation, usize)>, PartitionInstallError> {
        if self.persistence.is_some()
            && (offsets_wire.prepare_checksum.is_none()
                || (self.consensus().replica_count() > 1
                    && commit_op > 0
                    && offsets_wire.checkpoint_prepare.is_empty()))
        {
            return Err(ConsumerOffsetsWireError::MissingPrepareChecksum.into());
        }
        if !offsets_wire.checkpoint_prepare.is_empty() {
            let prepare = Message::<PrepareHeader>::try_from(Owned::copy_from_slice(
                &offsets_wire.checkpoint_prepare,
            ))
            .map_err(|_| ConsumerOffsetsWireError::InvalidPrepareChecksum)?;
            let header = prepare.header();
            if self.peer_log().is_some() && header.operation == Operation::SendMessages {
                return Err(PartitionInstallError::LocalSegmentsOnShadow);
            }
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
        // Accept any trim failure before admission. Only unfinished cleanup
        // on a healthy partition can transfer to the install at the frontier.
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
        self.settle_cancelled_install(config).await?;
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
            &mut self.transition
        {
            if let Some(drain) = previous.drain.take() {
                if matches!(previous.recovery.disposition, InstallDisposition::Mutating) {
                    pending.drain = Some(drain);
                } else if let Some(persistence) = &self.persistence {
                    persistence.finish_drain(&drain);
                }
            }
            // Retain the rollback point from before either attempt mutated
            // live files. A backup already retired by the old install cannot
            // be reused and the retry must take its own.
            pending.recovery = previous.recovery;
            pending.cleared_journal_head = previous.cleared_journal_head;
            pending.journal_cleared = previous.journal_cleared;
            // A rescan cannot rediscover files the old attempt unlinked.
            pending.offset_dirs_changed = previous.offset_dirs_changed;
            // A rename may have landed before the cancelled install opened
            // that segment. A retry must remove even those untracked names.
            pending.sweep_untracked_logs |=
                matches!(previous.recovery.disposition, InstallDisposition::Mutating);
        }
        self.cancel_primary_transfer(crate::iggy_partition::TransferCancel::StateInstall);
        self.transition = Some(crate::iggy_partition::PendingPartitionTransition::Install(
            Box::new(pending),
        ));
        self.finish_isolated_install(config).await
    }

    fn require_settled_install(&self) -> Result<(), PartitionInstallError> {
        if matches!(
            self.transition,
            Some(PendingPartitionTransition::Install(_))
        ) {
            return Err(PartitionInstallError::SwapIo {
                path: self.partition_dir.clone().unwrap_or_default(),
                source: std::io::Error::other("previous install must settle before replacement"),
            });
        }
        self.require_recoverable_install()
    }

    fn require_recoverable_install(&self) -> Result<(), PartitionInstallError> {
        if self.fatal().is_some() {
            return Err(PartitionInstallError::SwapIo {
                path: self.partition_dir.clone().unwrap_or_default(),
                source: std::io::Error::other("failed partition requires recovery before install"),
            });
        }
        Ok(())
    }

    async fn settle_cancelled_install(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<(), PartitionInstallError> {
        let Some(PendingPartitionTransition::Install(install)) = &mut self.transition else {
            return self.require_recoverable_install();
        };
        // A recheck still owns the baseline it proved. A reserved empty tail
        // likewise cannot be reconstructed from a half-installed segment list.
        let protected_swap = !install.proofs.anchors.is_empty()
            || install.proofs.local_expiry.is_some()
            || install.offsets_wire.reserved_append_offset.is_some()
            || install
                .chain
                .as_ref()
                .is_some_and(|chain| !chain.remote.is_empty())
            || install.validated_replacements.is_some()
            || install.remote_proof.is_some();

        let report_failure = matches!(
            install.phase,
            InstallPhase::Done | InstallPhase::DiscardOffsets(_)
        ) && matches!(
            install.failure,
            Some(
                PartitionInstallError::OfferErasesHeldOps { .. }
                    | PartitionInstallError::ConvergeFailed { .. }
            )
        );
        // An ordinary drain has no rollback or live history to hand off yet.
        // A retry can also reach Drain after inheriting a destructive install.
        let fresh_drain = matches!(install.phase, InstallPhase::Drain)
            && install.drain.is_some()
            && !install.recovery.backup_ready
            && !matches!(install.recovery.disposition, InstallDisposition::Mutating);
        let before_swap = matches!(
            install.phase,
            InstallPhase::StageOffsets(_)
                | InstallPhase::Drain
                | InstallPhase::Backup
                | InstallPhase::Preflight(_)
        );
        if before_swap && (protected_swap || fresh_drain) {
            install.failure = Some(PartitionInstallError::SwapIo {
                path: install.partition_dir.clone(),
                source: std::io::Error::new(
                    std::io::ErrorKind::Interrupted,
                    "isolated install cancelled before swap",
                ),
            });
            install.phase = if install.recovery.backup_ready {
                InstallPhase::FinishBackup
            } else {
                install.recovery.disposition = InstallDisposition::Prepared;
                InstallPhase::DiscardOffsets(0)
            };
        } else {
            let settle = match install.phase {
                InstallPhase::OldOffsets(_)
                | InstallPhase::CommitOffsets(_)
                | InstallPhase::OffsetDirectories => protected_swap || install.isolated,
                InstallPhase::Publish
                | InstallPhase::RetryCheckpoint
                | InstallPhase::WalReset
                | InstallPhase::ResetDraining
                | InstallPhase::WalCertify
                | InstallPhase::CertifyDraining
                | InstallPhase::ReclaimRetry
                | InstallPhase::FinalFrontier
                | InstallPhase::Recheck(_)
                | InstallPhase::FinishBackup
                | InstallPhase::ClearMissing => protected_swap || install.failure.is_none(),
                InstallPhase::DiscardOffsets(_) | InstallPhase::Done => true,
                InstallPhase::StageOffsets(_)
                | InstallPhase::Drain
                | InstallPhase::Backup
                | InstallPhase::Preflight(_)
                | InstallPhase::Frontier
                | InstallPhase::RemoveSegments
                | InstallPhase::Sweep
                | InstallPhase::RenameIndexes(_)
                | InstallPhase::IndexDirectory
                | InstallPhase::RenameLogs(_)
                | InstallPhase::OpenSegments(_)
                | InstallPhase::EmptyDirectory
                | InstallPhase::Converge
                | InstallPhase::Submitted(_) => false,
            };
            if !settle {
                return if protected_swap {
                    self.require_settled_install()
                } else {
                    // Keep the old backup and floor until the replacement validates.
                    self.require_recoverable_install()
                };
            }
        }
        let swap_started = matches!(install.recovery.disposition, InstallDisposition::Mutating);
        let outcome = self.finish_isolated_install(config).await;
        if swap_started || report_failure || self.fatal().is_some() {
            let _: PartitionInstallOutcome = outcome?;
        }
        self.require_settled_install()
    }

    async fn finish_isolated_install(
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
                        Ok(Some(job)) => {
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
                        Ok(None) => {}
                        Err(error) => self.fail_install_capture(error),
                    }
                }
                crate::PartitionIoStep::Pending => {
                    // Await only after storing the transition on the partition.
                    if let Some(PendingPartitionTransition::Install(install)) = &mut self.transition
                    {
                        if let InstallPhase::Preflight(Some(check)) = &mut install.phase {
                            check.wait().await;
                            continue;
                        }
                        if let InstallPhase::Recheck(Some(check)) = &mut install.phase {
                            check.wait().await;
                            continue;
                        }
                    }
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
