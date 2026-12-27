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
    PartitionStateTransferOffer, PendingInstall, RemoteInstallCheck, RemoteReplacementProof,
    ReuseScanMemo, SEGMENT_SWEEP_STACK_BYTES, SegmentChecksumMemo, StagedSegmentMeta,
    TransferProofs, TransferredChain, ValidatedReplacements, checked_retry_table, final_paths,
    retry_checkpoint_bytes,
};
use crate::IggyPartition;
use crate::iggy_partition::{
    PendingPartitionTransition, SuperblockIntent, materialization_batch_meta,
};
use crate::io::InstallLocalExpiry;
use crate::repair_memory::InstallFloor;
use crate::segment::SegmentLocation;
use crate::segment_anchor::SegmentAnchor;
use crate::segment_chain::{ChainRecord, LiveChain, SegmentHashes, SegmentRecord, decode_chain};
use crate::state_transfer::{LocalExpiry, TransferSlot};
use crate::types::PartitionsConfig;
use consensus::{Consensus as _, Sequencer as _};
use futures::channel::oneshot;
use iggy_binary_protocol::{Operation, PrepareHeader};
use iggy_common::{ConsumerGroupId, ConsumerKind, ConsumerOffset};
use iggy_object_store::TierScope;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::iobuf::Owned;
use server_common::send_messages::decode_prepare_batch;
use server_common::sharding::IggyNamespace;
use std::collections::{BTreeMap, BTreeSet, HashSet};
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
    /// [`PartitionInstallError`]; check-phase variants mutate nothing. Shutdown
    /// refuses new installs without changing an install already in progress.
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
        if self.is_shutting_down() {
            return Err(PartitionInstallError::ShuttingDown);
        }
        self.require_settled_install()?;
        let pending = self.prepare_state_transfer_install(
            commit_op,
            staged,
            offsets_bytes,
            chain_bytes,
            peer,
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
                base.checked_add(size_of::<[HashSet<u32>; ConsumerKind::COUNT]>())?,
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
        // Superblock writes may suspend on an isolated partition. Like the
        // remote waits, they must leave the install on its owner until done.
        if let Some(PendingPartitionTransition::Install(install)) = &self.transition {
            if matches!(install.phase, InstallPhase::Frontier) {
                return self
                    .drive_install_frontier(
                        install.next_offset,
                        install
                            .offsets_wire
                            .reserved_append_offset
                            .map(|reservation| reservation.offset),
                        false,
                    )
                    .await;
            }
            if matches!(install.phase, InstallPhase::FinalFrontier) {
                return self
                    .drive_install_frontier(
                        self.offset_frontier(),
                        install
                            .offsets_wire
                            .reserved_append_offset
                            .map(|reservation| reservation.offset),
                        true,
                    )
                    .await;
            }
        }
        self.drive_install_step()
    }

    fn drive_install_step(&mut self) -> crate::PartitionIoStep {
        let Some(PendingPartitionTransition::Install(mut install)) = self.transition.take() else {
            return crate::PartitionIoStep::Pending;
        };
        let mut step = crate::PartitionIoStep::Progress;
        match install.phase {
            InstallPhase::StageOffsets(cursor) if cursor == install.planned_offsets.len() => {
                install.phase = InstallPhase::Drain;
            }
            InstallPhase::Drain => step = self.drive_install_drain(&mut install),
            InstallPhase::Preflight(_) => step = self.preflight(&mut install),
            // A shadow's log and its PeerLog describe the same remote segments.
            // Keep both until the committed manifest applies its delta at Publish.
            InstallPhase::RemoveSegments
                if self.peer_log().is_some() || self.log.segments().is_empty() =>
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
            InstallPhase::Publish => {
                self.publish_installed_state(&mut install);
                install.phase = InstallPhase::RetryCheckpoint;
            }
            InstallPhase::RetryCheckpoint if self.persistence.is_none() => {
                install.phase = InstallPhase::WalReset;
            }
            InstallPhase::WalReset => self.reset_install_wal(&mut install),
            InstallPhase::ResetDraining | InstallPhase::CertifyDraining => {
                step = self.drive_install_wal_drain(&mut install);
            }
            InstallPhase::WalCertify => self.certify_install_wal(&mut install),
            InstallPhase::Frontier | InstallPhase::FinalFrontier => {
                unreachable!("frontier writes run with the install still on the partition")
            }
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

    /// Once the drain owns the old log, only Publish may advance its mirror.
    pub(crate) fn install_owns_peer_log(&self) -> bool {
        matches!(&self.transition, Some(PendingPartitionTransition::Install(install))
            if !matches!(install.disposition, InstallDisposition::Prepared))
    }

    fn drive_install_drain(&mut self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        if install.drain.is_none() {
            if let Err(error) = self.check_held_ops(install.commit_op) {
                self.fail_install(install, error);
                return crate::PartitionIoStep::Progress;
            }
            // Selected materialization can finish after the install was queued.
            if install.staged.is_empty()
                && install.chain.is_none()
                && self.transfer_expiry_at(install.next_offset).is_some()
                && let Err(error) = self.check_empty_transfer_messages(
                    &install.offsets_wire,
                    install.commit_op,
                    install.proofs.local_expiry,
                )
            {
                self.fail_install(install, error);
                return crate::PartitionIoStep::Progress;
            }
            // A selected commit or a read-side update could have advanced the
            // mirror since the offer was queued. No live files have changed yet.
            if self.peer_log().is_some()
                && let Err(error) = self.check_transferred_peer_log(&install.offsets_wire, false)
            {
                self.fail_install(install, error);
                return crate::PartitionIoStep::Progress;
            }
            // The lane has finished selected commits and materialization. The
            // envelope depends on the offer and the old bytes, not on what
            // commit watermarks or view announcements arrive during the swap.
            if let Some(chain) = &install.chain {
                install.remote_replacements = self.remote_replacements(install, &chain.remote);
            }
        }
        if let Some(persistence) = &self.persistence {
            if install.drain.is_none() {
                // Checkpoint syncs may be skipped when the frontier is unchanged.
                // The backup still needs proof from each original writer.
                install.synced_files = self.barrier_install_files_locked();
                install.disposition = InstallDisposition::Backup;
            }
            self.start_persistence();
            let drain = install
                .drain
                .get_or_insert_with(|| persistence.begin_drain());
            match persistence.observe_drain(drain) {
                Ok(true) => {
                    install.phase = InstallPhase::Backup;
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
            install.disposition = InstallDisposition::Backup;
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
                install.phase = InstallPhase::Frontier;
                return crate::PartitionIoStep::Progress;
            };
            let first_offset = chain.remote[first].start_offset;
            let Some(store) = self.remote_segments().cloned() else {
                return Self::refuse_remote_replacement(install, first_offset);
            };
            let prefix = chain.chain.prefix;
            let remote = Rc::clone(&chain.remote);
            install.phase =
                InstallPhase::Preflight(Some(self.spawn_remote_check(first_offset, async move {
                    let records = replacements.into_iter().map(|i| &remote[i]);
                    let versions = store.validate_replacements(prefix, records).await?;
                    Ok(ValidatedReplacements {
                        prefix,
                        store,
                        first_offset,
                        versions,
                    })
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

    fn remote_replacements(
        &self,
        install: &PendingInstall,
        remote: &[SegmentRecord],
    ) -> Vec<usize> {
        let Some(last_remote) = remote.last() else {
            return Vec::new();
        };
        let segments = self.log.segments();
        let first_local =
            segments.partition_point(|segment| segment.location == SegmentLocation::Remote);
        let local = segments[first_local..]
            .iter()
            .filter(|segment| segment.size.as_bytes_u64() != 0)
            .map(|segment| (segment.start_offset, segment.end_offset));

        let journal = &self.log.journal().inner;
        let floor = self.fence_floor();
        let resident = if install.commit_op != 0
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
                self.offer_history(&install.offsets_wire, floor)
            };
        let belongs_to_offer = |op, checksum| {
            batch_belongs_to_offer(op, checksum, install.commit_op, floor, &offer_history)
        };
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
        install.phase = if matches!(install.disposition, InstallDisposition::Backup) {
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

    async fn drive_install_frontier(
        &mut self,
        frontier: u64,
        reserved: Option<u64>,
        final_write: bool,
    ) -> crate::PartitionIoStep {
        if !final_write && self.materialization_missing {
            self.consensus().begin_storage_recovery();
        }
        let intent = reserved.map_or(SuperblockIntent::Install(frontier), |reserved| {
            SuperblockIntent::InstallReserved { frontier, reserved }
        });
        let verdict = self.transition_superblock(intent).await;
        if verdict == crate::PartitionIoVerdict::Pending {
            return crate::PartitionIoStep::Pending;
        }
        let Some(PendingPartitionTransition::Install(mut install)) = self.transition.take() else {
            unreachable!("the frontier write belongs to the current install");
        };
        if final_write {
            if verdict == crate::PartitionIoVerdict::Failed {
                tracing::error!(
                    target: "partitions::state_transfer",
                    "installed frontier final write failed; retaining the pre-swap record"
                );
            }
            // The backup can still restore segments, receipts, WAL and superblock.
            install.phase = if install.validated_replacements.is_some() {
                InstallPhase::Recheck(None)
            } else if matches!(
                install.disposition,
                InstallDisposition::Mutating { backed_up: true }
            ) {
                InstallPhase::FinishBackup
            } else {
                InstallPhase::ClearMissing
            };
        } else if verdict == crate::PartitionIoVerdict::Failed {
            self.fail_install(
                &mut install,
                PartitionInstallError::FrontierNotDurable { frontier },
            );
        } else if let Err(error) = self.check_held_ops(install.commit_op) {
            // A commit beyond the cut can arrive during the frontier write.
            // The old files are intact, but a durable frontier needs rollback.
            if self.has_install_superblock() {
                self.fence_install_failure(install.commit_op);
            }
            self.fail_install(&mut install, error);
        } else {
            self.begin_install_swap(&mut install);
            install.phase = InstallPhase::RemoveSegments;
        }
        self.transition = Some(PendingPartitionTransition::Install(install));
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
        install.disposition = InstallDisposition::Mutating {
            backed_up: matches!(install.disposition, InstallDisposition::Backup),
        };
        self.cancel_history_maintenance();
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
            install.drain = Some(persistence.begin_drain());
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
        match persistence.observe_drain(drain) {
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
            install.drain = Some(persistence.begin_drain());
            install.phase = InstallPhase::CertifyDraining;
        } else {
            install.phase = InstallPhase::FinalFrontier;
            self.publish_installed_consensus(install);
        }
    }

    fn finish_install(&self, install: &mut PendingInstall) -> crate::PartitionIoStep {
        if let (Some(persistence), Some(drain)) = (&self.persistence, &install.drain) {
            persistence.finish_drain(drain);
        }
        // The installed copy is what a primary of this view committed, so
        // this member may vote and lead again. Nothing else lifts the bar
        // a member that came back without its data was held under.
        if install.failure.is_none() {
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
            InstallDisposition::Mutating { backed_up: false } => InstallPhase::Converge,
            InstallDisposition::Backup | InstallDisposition::Mutating { backed_up: true } => {
                self.fence_install_failure(install.commit_op);
                InstallPhase::Done
            }
        };
    }

    pub(crate) fn capture_install_io<T>(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<Option<crate::PartitionIoJob<T>>, iggy_common::IggyError> {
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

    fn capture_retry_checkpoint<T>(
        &mut self,
        commit_op: u64,
    ) -> Result<crate::PartitionIoJob<T>, iggy_common::IggyError> {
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

    fn offset_writes_job<T>(
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<T>, InstallFilePhase) {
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

    fn remove_segment_job<T>(
        &mut self,
    ) -> Result<(crate::PartitionIoJob<T>, InstallFilePhase), iggy_common::IggyError> {
        let (segment, storage) = self
            .log
            .retire_front()
            .ok_or(iggy_common::IggyError::CannotDeleteFile)?;
        let (messages, index) = storage.segment_and_index_paths();
        Ok((
            crate::PartitionIoJob::RemoveSegment {
                namespace: IggyNamespace::from_raw(self.consensus().group()),
                paths: [
                    messages,
                    index,
                    self.anchor_cleanup_path(segment.start_offset),
                ],
                strict: true,
                trim: None,
                expiry: None,
            },
            InstallFilePhase::RemoveSegment,
        ))
    }

    fn sweep_job<T>(
        &self,
        install: &PendingInstall,
    ) -> (crate::PartitionIoJob<T>, InstallFilePhase) {
        (
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::Sweep {
                directory: install.partition_dir.clone(),
                keep: install
                    .staged
                    .iter()
                    .flat_map(|meta| [meta.log_staging.clone(), meta.index_staging.clone()])
                    .collect(),
                bodies: self.persistence.is_some(),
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
                            self.transfer_expiry_at(first)
                                .map_or(InstallLocalExpiry::Clear, InstallLocalExpiry::KeepMatching)
                        }
                        None => InstallLocalExpiry::Clear,
                    },
                },
                chain: install
                    .chain
                    .as_ref()
                    .map(|transferred| transferred.chain.encode()),
            }),
            InstallFilePhase::Sweep,
        )
    }

    fn rename_index_job<T>(
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<T>, InstallFilePhase) {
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

    fn rename_log_job<T>(
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<T>, InstallFilePhase) {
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

    fn open_segment_job<T>(
        &self,
        config: &PartitionsConfig,
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<T>, InstallFilePhase) {
        let job = if cursor == install.staged.len() {
            crate::PartitionIoJob::EmptySegment(
                self.prepare_empty_segment(config, install.append_start()),
            )
        } else {
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::OpenSegment {
                directory: install.partition_dir.clone(),
                meta: install.staged[cursor].clone(),
                segment_size: self.effective_segment_size(),
                persisted: self.durability().is_persisted(),
                preallocate: self.effective_preallocate_segments(config),
                bodies: self.uses_segment_bodies(),
                active: cursor + 1 == install.staged.len() && !install.plant_empty_tail,
            })
        };
        (job, InstallFilePhase::OpenSegment(cursor))
    }

    fn old_offsets_job<T>(
        &self,
        install: &PendingInstall,
        consumer_kind: ConsumerKind,
    ) -> Result<(crate::PartitionIoJob<T>, InstallFilePhase), iggy_common::IggyError> {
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

    fn emptied_marker_job<T>(
        &self,
        install: &PendingInstall,
    ) -> Result<(crate::PartitionIoJob<T>, InstallFilePhase), iggy_common::IggyError> {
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

    fn commit_offsets_job<T>(
        install: &PendingInstall,
        cursor: usize,
    ) -> (crate::PartitionIoJob<T>, InstallFilePhase) {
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
    fn offset_directories_job<T>(
        &self,
        install: &PendingInstall,
    ) -> Result<(crate::PartitionIoJob<T>, InstallFilePhase), iggy_common::IggyError> {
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

    fn reclaim_retry_job<T>(
        &self,
        install: &PendingInstall,
    ) -> Result<(crate::PartitionIoJob<T>, InstallFilePhase), iggy_common::IggyError> {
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

    fn converge_job<T>(
        &self,
        config: &PartitionsConfig,
        install: &PendingInstall,
    ) -> (crate::PartitionIoJob<T>, InstallFilePhase) {
        (
            crate::PartitionIoJob::Transfer(crate::io::TransferFileJob::Converge {
                directory: install.partition_dir.clone(),
                offset_directories: ConsumerKind::ALL
                    .map(|kind| self.consumer_offsets_dir(kind).map(str::to_owned)),
                emptied_marker: self.emptied_marker_path(),
                stranded_offsets: Box::new(ConsumerKind::ALL.map(|kind| {
                    let capacity = self.consumer_offset_capacity_for(kind);
                    let mut known = HashSet::with_capacity(capacity.stranded_count());
                    capacity.extend_stranded_ids(&mut known);
                    known
                })),
                segment: self.prepare_empty_segment(config, install.offsets_wire.next_offset),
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
                InstallPhase::Submitted(InstallFilePhase::ClearMissing),
                crate::PartitionIoResult::Transfer(crate::io::TransferFileResult::Finished(Err(
                    error,
                ))),
            ) => {
                // The install is already published. Keep its recovery marker
                // without rolling back or fencing the installed data.
                install.failure = Some(error);
                Ok(InstallPhase::Done)
            }
            (
                InstallPhase::Submitted(phase),
                crate::PartitionIoResult::Transfer(crate::io::TransferFileResult::Finished(
                    outcome,
                )),
            ) => outcome.map(|()| self.finished_install_phase(&mut install, &phase)),
            (
                InstallPhase::Submitted(InstallFilePhase::RemoveSegment),
                crate::PartitionIoResult::SegmentRemoved(outcome),
            ) => outcome
                .map(|()| InstallPhase::RemoveSegments)
                .map_err(|source| PartitionInstallError::SegmentOpen {
                    path: install.partition_dir.clone(),
                    source,
                }),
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
            ) => self.accept_offset_directories(&result),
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
                }),
            ) => Ok(self.accept_converged(&mut install, segment, stranded, released)),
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

    /// The phase that follows a transfer file job that finished without error.
    fn finished_install_phase(
        &mut self,
        install: &mut PendingInstall,
        phase: &InstallFilePhase,
    ) -> InstallPhase {
        match *phase {
            InstallFilePhase::StageOffsets(end) => InstallPhase::StageOffsets(end),
            InstallFilePhase::DiscardOffsets(end) => InstallPhase::DiscardOffsets(end),
            InstallFilePhase::Backup => InstallPhase::Preflight(None),
            InstallFilePhase::Sweep => InstallPhase::RenameIndexes(0),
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
            InstallFilePhase::FinishBackup if install.failure.is_some() => {
                install.disposition = InstallDisposition::Prepared;
                InstallPhase::DiscardOffsets(0)
            }
            InstallFilePhase::FinishBackup => InstallPhase::ClearMissing,
            InstallFilePhase::ClearMissing => {
                self.materialization_missing = false;
                self.refresh_recovered_log_complete();
                InstallPhase::Done
            }
            InstallFilePhase::RemoveSegment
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
        outcome: std::io::Result<compio::fs::File>,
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
        // A commit can arrive while segment files are being installed.
        self.check_held_ops(install.commit_op)?;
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
        self.clear_converged_state(install);
        for (kind, id) in released {
            self.consumer_offset_capacity_for(kind).clear_stranded(id);
        }
        if let Some((kind, id)) = stranded {
            self.consumer_offset_capacity_for(kind).record_stranded(id);
        }
        match segment {
            Ok(segment) => {
                self.accept_empty_segment(segment);
                InstallPhase::FinalFrontier
            }
            Err(source) => {
                install.failure = Some(PartitionInstallError::ConvergeFailed {
                    source,
                    frontier: install.offsets_wire.next_offset,
                });
                InstallPhase::Done
            }
        }
    }

    fn clear_install_journal(&mut self, install: &mut PendingInstall) {
        let journal = &self.log.journal().inner;
        if self.consensus().replica_count() > 1 {
            install.cleared_journal_head = install
                .cleared_journal_head
                .max(journal.last_repairable_op().unwrap_or(0));
            if install.cleared_journal_head > install.commit_op {
                self.consensus().begin_storage_recovery();
            }
        }
        journal.clear_all();
        self.reset_proof_walk_memory();
        self.log.journal_mut().info = crate::log::JournalInfo::default();
        self.consensus().note_journal_mutation();
    }

    /// Clear the offset table for the installed one, which keeps `emptied_at`.
    fn clear_install_offsets(&mut self, emptied_at: u64) {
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

    fn publish_installed_state(&mut self, install: &mut PendingInstall) {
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
            self.follow_committed_peer_manifest();
        } else {
            self.publish_installed_segments(install);
        }
        self.stats.set_current_offset(end);
        self.forget_whole_end();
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

    fn clear_converged_state(&mut self, install: &mut PendingInstall) {
        self.invalidate_poll_history();
        self.invalidate_segment_reads();
        while self.log.retire_front().is_some() {}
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
        self.segment_checksum_cache.borrow_mut().clear();
        self.drop_segment_chain();
        let _: Option<ReuseScanMemo> = self.reuse_scan_memo.borrow_mut().take();
        let end = install.offsets_wire.next_offset.saturating_sub(1);
        self.offset.store(end, Ordering::Release);
        self.dirty_offset.store(end, Ordering::Relaxed);
        self.set_offset_space_used(install.offsets_wire.next_offset > 0);
        self.recovered_durable_offset = None;
        self.installed_frontier = if install.staged.is_empty() {
            NonZeroU64::new(install.offsets_wire.next_offset)
        } else {
            None
        };
        self.stats.zero_out_all();
        self.forget_evicted_copies();
        self.stats.increment_segments_count(1);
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
            || self
                .log
                .segments()
                .iter()
                .rev()
                .find(|segment| segment.size.as_bytes_u64() > 0)
                .is_some_and(|segment| {
                    expiry.is_none_or(|record| segment.end_offset > record.through)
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
        let unproven = |end| expiry.is_none_or(|expiry| end > expiry.through);
        if let Some((wal, batches)) = pending
            && batches.iter().any(|batch| {
                unproven(batch.end)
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
                && unproven(batch.base_offset + (u64::from(batch.message_count) - 1))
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
            return if self.transfer_expiry_at(offsets.next_offset) == Some(expiry)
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
                && self.transfer_expiry_at(offsets.next_offset).is_some()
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
        &self,
        commit_op: u64,
        mut staged: Vec<StagedSegmentMeta>,
        offsets_bytes: &[u8],
        chain_bytes: Option<&[u8]>,
        peer: u8,
    ) -> Result<PendingInstall, PartitionInstallError> {
        // ---- check phase: nothing below may mutate live state. Staging
        // writes only sibling files the install can abandon. ----
        let Some(partition_dir) = self.partition_dir.clone() else {
            return Err(PartitionInstallError::NoPartitionDir);
        };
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
        self.check_held_ops(commit_op)?;
        let (offsets_wire, mut proofs) = ConsumerOffsetsWire::decode_with_proofs(offsets_bytes)?;
        offsets_wire.validate_owners(self.created_revision(), commit_op)?;
        self.check_machines_snapshot(offsets_wire.machines.as_ref(), commit_op)
            .map_err(PartitionInstallError::StateMachines)?;
        if self.history_deleted() && offsets_wire.history_transition != self.history_transition {
            return Err(ConsumerOffsetsWireError::InvalidOwnership.into());
        }
        let retry_table = checked_retry_table(&offsets_wire, commit_op, self.dedup().capacity())
            .map_err(PartitionInstallError::RetryProtection)?;
        let floor = self.check_checkpoint_prepare(&offsets_wire, commit_op)?;
        // A restart or an empty install can reset commit_min while the disk
        // still owns offsets. Check the committed frontier and the reservation.
        self.check_transfer_frontiers(&offsets_wire)?;
        self.check_transferred_peer_log(
            &offsets_wire,
            !staged.is_empty()
                || chain_bytes.is_some()
                || !proofs.anchors.is_empty()
                || offsets_wire.reserved_append_offset.is_some(),
        )?;
        let emptied_at = self.checked_emptied_at(&staged, &offsets_wire, commit_op, commit_min)?;
        let chain = self.checked_install_chain(
            commit_op,
            &offsets_wire,
            &mut staged,
            chain_bytes,
            &mut proofs,
        )?;
        let next_offset = offsets_wire.next_offset;
        let sealed_tail = Self::check_transferred_seals(&staged, chain.as_ref())?;
        let plant_empty_tail = self.peer_log().is_none()
            && (sealed_tail || offsets_wire.reserved_append_offset.is_some());
        let size_bytes = Self::checked_install_size(&staged, chain.as_ref())?;
        let planned_offsets = self.plan_transfer_offset_writes(&offsets_wire)?;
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
        Ok(PendingInstall {
            _floor: floor,
            transfer_slot: None,
            queued_at_micros,
            last_progress_micros: queued_at_micros,
            commit_op,
            cleared_journal_head: 0,
            peer,
            partition_dir,
            staged,
            proofs,
            size_bytes,
            chain,
            remote_replacements: Vec::new(),
            validated_replacements: None,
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
            inline_job: None,
            drain: None,
            synced_files: BTreeSet::new(),
            directory_handle: None,
            offset_dirs_changed: [false; ConsumerKind::COUNT],
            retry_table: Some(retry_table),
            retry_checkpoint,
            failure: None,
            disposition: InstallDisposition::Prepared,
        })
    }

    fn checked_install_chain(
        &self,
        commit_op: u64,
        offsets: &ConsumerOffsetsWire,
        staged: &mut [StagedSegmentMeta],
        bytes: Option<&[u8]>,
        proofs: &mut TransferProofs,
    ) -> Result<Option<TransferredChain>, PartitionInstallError> {
        Self::order_staged_segments(staged, offsets.next_offset)?;
        let mut chain = bytes
            .map(|bytes| self.check_transferred_chain(bytes, staged, offsets.next_offset))
            .transpose()?;
        Self::check_segment_gaps(chain.as_ref(), staged, &proofs.anchors)?;
        self.reserve_transferred_tail(
            commit_op,
            offsets,
            staged,
            chain.as_mut(),
            proofs.local_expiry,
        )?;
        proofs.anchors.extend(
            offsets
                .reserved_append_offset
                .and_then(|reserved| reserved.anchor(offsets.next_offset)),
        );
        Ok(chain)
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

    fn check_transfer_frontiers(
        &self,
        offsets: &ConsumerOffsetsWire,
    ) -> Result<(), PartitionInstallError> {
        if offsets.reserved_append_offset.is_some()
            && (self.consensus().replica_count() != 1 || !self.can_persist_append_reservation())
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        let local_next_offset = self.offset_frontier();
        if local_next_offset > 0 && offsets.next_offset < local_next_offset {
            return Err(PartitionInstallError::OfferRewindsDurableData {
                offer_next_offset: offsets.next_offset,
                local_next_offset,
            });
        }
        if self.consensus().is_learner()
            && let Some(local_append) = self.checkpoint_append_reservation()
            && offsets.append_start() < local_append
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        Ok(())
    }

    /// The install wipes the journal. The primary may have counted this
    /// replica's ack before its commit reached us. Acks wait for the
    /// contiguous WAL head, so protect held ops through that head. Held ops
    /// above it were never acked, and repair fetches them again after
    /// install. Protecting them as well refuses every offer under steady
    /// writes: while the serving peer builds the offer, repair journals the
    /// committed tail past the op the offer pinned. Without a WAL, protect
    /// the recorded acknowledgement frontier and the known commit instead.
    fn check_held_ops(&self, commit_op: u64) -> Result<(), PartitionInstallError> {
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
        let commit_max = self.consensus().commit_max();
        let held_max = self.persistence.as_ref().map_or_else(
            || commit_max.max(self.acknowledged_op.get()),
            |persistence| persistence.head(),
        );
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
    ) -> Result<Option<InstallFloor>, PartitionInstallError> {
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
                        != u128::from(iggy_common::calculate_checksum(
                            &offsets_wire.checkpoint_prepare[size_of::<PrepareHeader>()..],
                        )))
                || (header.operation == Operation::SendMessages
                    && header.checksum_body == 0
                    && decode_prepare_batch(prepare.as_slice()).is_err())
            {
                return Err(ConsumerOffsetsWireError::InvalidPrepareChecksum.into());
            }
            return self
                .log
                .journal()
                .inner
                .reserve_install_floor(header.operation, prepare.as_slice().len());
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
        let local_offsets: usize = ConsumerKind::ALL
            .into_iter()
            .map(|kind| self.durable_consumer_offsets.count(kind))
            .sum();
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

    /// Consume every transferred anchor against exactly one forward gap. A
    /// linked batch or remote seal can still prove a gap with its own mark.
    fn check_segment_gaps(
        chain: Option<&TransferredChain>,
        staged: &[StagedSegmentMeta],
        anchors: &[SegmentAnchor],
    ) -> Result<(), PartitionInstallError> {
        let remote = chain
            .into_iter()
            .flat_map(|chain| chain.remote.iter())
            .map(|segment| {
                (
                    segment.start_offset,
                    segment.end_offset,
                    segment.starts_after_gap,
                    None,
                )
            });
        let local = staged
            .iter()
            .map(|meta| (meta.start_offset, meta.end_offset, false, meta.gap_start));
        let mut previous = None;
        let mut anchors = anchors.iter().peekable();
        for (start, end, remote_mark, gap_start) in remote.chain(local) {
            let Some((previous_start, previous_end)) = previous.replace((start, end)) else {
                continue;
            };
            if start == previous_start {
                return Err(PartitionInstallError::DuplicateSegment {
                    start_offset: start,
                });
            }
            let successor = previous_end.checked_add(1);
            if successor != Some(start) {
                let anchored = anchors
                    .next_if(|anchor| anchor.covers(start, previous_start, previous_end))
                    .is_some();
                if !successor.is_some_and(|offset| {
                    offset < start
                        && gap_start.map_or(anchored || remote_mark, |marked| marked == offset)
                }) {
                    return Err(PartitionInstallError::SegmentSetHole {
                        previous_end,
                        next_start: start,
                    });
                }
            }
        }
        if anchors.next().is_some() {
            return Err(ConsumerOffsetsWireError::InvalidSegmentAnchor.into());
        }
        Ok(())
    }

    /// Every installed local seal must have its log. Even a seal that boot
    /// ignores at this checkpoint could become live at a later checkpoint.
    fn check_transferred_seals(
        staged: &[StagedSegmentMeta],
        chain: Option<&TransferredChain>,
    ) -> Result<bool, PartitionInstallError> {
        let Some(chain) = chain else {
            return Ok(staged.is_empty());
        };
        let plant_empty_tail = staged
            .last()
            .is_none_or(|tail| chain.live.sealed_record(tail.start_offset).is_some());
        let mut staged = staged.iter().peekable();
        for (seal, remote) in chain.live.seals() {
            if remote {
                continue;
            }
            while staged
                .next_if(|segment| segment.start_offset < seal.start_offset)
                .is_some()
            {}
            let Some(segment) = staged.next_if(|segment| segment.start_offset == seal.start_offset)
            else {
                return Err(PartitionInstallError::MissingSealedSegment {
                    start_offset: seal.start_offset,
                });
            };
            if seal.end_offset != segment.end_offset {
                return Err(PartitionInstallError::SealedSegmentMismatch {
                    start_offset: segment.start_offset,
                    staged_end: segment.end_offset,
                    sealed_end: seal.end_offset,
                });
            }
            let seal_hashes = SegmentHashes {
                blake3: seal.hash,
                crc32c: seal.crc32c,
            };
            if seal.size != segment.size || segment.hashes != Some(seal_hashes) {
                return Err(PartitionInstallError::SealedSegmentBytesMismatch {
                    start_offset: segment.start_offset,
                });
            }
        }
        Ok(plant_empty_tail)
    }

    fn checked_install_size(
        staged: &[StagedSegmentMeta],
        chain: Option<&TransferredChain>,
    ) -> Result<u64, PartitionInstallError> {
        staged
            .iter()
            .map(|segment| segment.size)
            .chain(
                chain
                    .into_iter()
                    .flat_map(|chain| chain.remote.iter().map(|segment| segment.size)),
            )
            .try_fold(0, u64::checked_add)
            .ok_or(PartitionInstallError::SegmentSizeOverflow)
    }

    /// Decode the chain an offer carries and check that it describes this
    /// partition, with its remote segments running up to `first_local`, the
    /// first offset the install holds locally. A segment follows the one
    /// before it at once, or above a gap marked by its record or first batch.
    fn check_transferred_chain(
        &self,
        bytes: &[u8],
        staged: &[StagedSegmentMeta],
        next_offset: u64,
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
        // Validate before trim filtering, which could mistake an inverted range
        // for a retired segment.
        for record in &chain.records {
            if let ChainRecord::Remote(segment) = record {
                let _: u64 = Self::checked_remote_successor(segment)?;
            }
        }
        let live = LiveChain::new(&chain);
        let first_staged = staged.first();
        let first_local = first_staged.map_or(next_offset, |meta| meta.start_offset);
        let remote = live.remote_segments();
        let first_start = remote
            .first()
            .map_or(first_local, |first| first.start_offset);
        if let Some(trim_point) = live.trim_point() {
            let first_live = trim_point
                .checked_add(1)
                .filter(|&first_live| next_offset >= first_live)
                .ok_or(PartitionInstallError::FrontierAtOrBelowTrimPoint {
                    next_offset,
                    trim_point,
                })?;
            let first_sealed = live
                .seals()
                .next()
                .map(|(seal, _)| (seal.start_offset, seal.end_offset));
            if let Some((start_offset, end_offset)) = first_sealed
                .into_iter()
                .chain(first_staged.map(|segment| (segment.start_offset, segment.end_offset)))
                .find(|&(start_offset, _)| start_offset <= trim_point)
            {
                return Err(PartitionInstallError::SegmentStartsAtOrBelowTrimPoint {
                    start_offset,
                    end_offset,
                    trim_point,
                });
            }
            if first_start > first_live {
                return Err(PartitionInstallError::ChainFrontAboveTrimPoint {
                    first_start,
                    trim_point,
                });
            }
        }
        if staged.is_empty()
            && let Some(tail) = remote.last()
            && tail.end_offset.checked_add(1) != Some(next_offset)
        {
            return Err(PartitionInstallError::SegmentSetHole {
                previous_end: tail.end_offset,
                next_start: next_offset,
            });
        }
        Ok(TransferredChain {
            chain,
            live,
            remote: Rc::new(remote),
        })
    }

    fn checked_remote_successor(segment: &SegmentRecord) -> Result<u64, PartitionInstallError> {
        segment
            .end_offset
            .checked_add(1)
            .filter(|_| segment.size > 0 && segment.start_offset <= segment.end_offset)
            .ok_or(PartitionInstallError::InvalidRemoteSegment {
                start_offset: segment.start_offset,
                end_offset: segment.end_offset,
                size: segment.size,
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
        self.settle_cancelled_install(config).await?;
        let peer = self.consensus().primary_index(self.consensus().view());
        let pending = self.prepare_state_transfer_install(
            commit_op,
            staged,
            offsets_bytes,
            chain_bytes,
            peer,
        )?;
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
        self.settle_inline_install_job().await;
        if let Some(PendingPartitionTransition::Install(install)) = &mut self.transition {
            if matches!(
                install.phase,
                InstallPhase::StageOffsets(_)
                    | InstallPhase::Drain
                    | InstallPhase::Backup
                    | InstallPhase::Preflight(_)
            ) {
                // No live files changed. Only preflight can own a completed
                // backup; the submitted file job, if any, was accepted above.
                install.failure = Some(PartitionInstallError::SwapIo {
                    path: install.partition_dir.clone(),
                    source: std::io::Error::new(
                        std::io::ErrorKind::Interrupted,
                        "isolated install cancelled before swap",
                    ),
                });
                if matches!(install.phase, InstallPhase::Preflight(_))
                    && matches!(install.disposition, InstallDisposition::Backup)
                {
                    install.phase = InstallPhase::FinishBackup;
                } else {
                    install.disposition = InstallDisposition::Prepared;
                    install.phase = InstallPhase::DiscardOffsets(0);
                }
            } else if !matches!(
                install.phase,
                InstallPhase::OldOffsets(_)
                    | InstallPhase::CommitOffsets(_)
                    | InstallPhase::OffsetDirectories
                    | InstallPhase::Publish
                    | InstallPhase::RetryCheckpoint
                    | InstallPhase::WalReset
                    | InstallPhase::ResetDraining
                    | InstallPhase::WalCertify
                    | InstallPhase::CertifyDraining
                    | InstallPhase::ReclaimRetry
                    | InstallPhase::FinalFrontier
                    | InstallPhase::Recheck(_)
                    | InstallPhase::FinishBackup
                    | InstallPhase::ClearMissing
                    | InstallPhase::DiscardOffsets(_)
                    | InstallPhase::Done
            ) {
                // The old swap may still use staging names the new offer
                // reused. Do not drive that swap with the new files.
                return self.require_settled_install();
            }
            // Settle the original install and its rollback before checking
            // another offer. The final phases no longer use staged logs.
            let swap_started = matches!(install.disposition, InstallDisposition::Mutating { .. });
            let outcome = self.finish_isolated_install(config).await;
            // Preflight can refuse without touching live files. After the swap
            // a failed install can sweep the new offer's staging files during
            // convergence, or return ConvergeFailed for the caller to fence.
            if swap_started || self.fatal().is_some() {
                let _: PartitionInstallOutcome = outcome?;
            }
        }
        self.require_settled_install()
    }

    async fn settle_inline_install_job(&mut self) {
        if let Some(PendingPartitionTransition::Install(install)) = &mut self.transition
            && let Some(job) = install.inline_job.as_mut()
        {
            let result = job.await;
            install.inline_job = None;
            self.accept_install_io(result);
        }
    }

    async fn finish_isolated_install(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<PartitionInstallOutcome, PartitionInstallError> {
        loop {
            match self.drive_install_io().await {
                crate::PartitionIoStep::Progress => {}
                crate::PartitionIoStep::Ready(_) => {
                    match self.capture_install_io::<journal::superblock::PingPongSuperblock>(config)
                    {
                        Ok(Some(job)) => {
                            let Some(PendingPartitionTransition::Install(install)) =
                                &mut self.transition
                            else {
                                unreachable!("install exists while its file job runs");
                            };
                            // A cancelled caller must leave the submitted job for
                            // the next driver to accept before reusing file names.
                            install.inline_job = Some(Box::pin(job.execute()));
                            self.settle_inline_install_job().await;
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
}
