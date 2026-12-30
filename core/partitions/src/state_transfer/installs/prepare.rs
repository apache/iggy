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

//! Pre-mutation validation and preparation for state transfer installs.

use super::remote::batch_belongs_to_offer;
use crate::iggy_partition::{PendingPartitionTransition, materialization_batch_meta};
use crate::migration_import::ImportFence;
use crate::repair_memory::InstallFloor;
use crate::segment_chain::{ChainRecord, LiveChain};
use crate::state_transfer::{
    ConsumerOffsetsWire, ConsumerOffsetsWireError, InstallDisposition, InstallPhase,
    InstallRecovery, LocalExpiry, PartitionInstallError, PendingInstall, PlannedOffsetWrite,
    StagedSegmentMeta, TransferredChain, checked_retry_table, retry_checkpoint_bytes,
};
use crate::{IggyPartition, LinkGeneration};
use iggy_binary_protocol::{Operation, PrepareHeader, prepare_body_checksum};
use iggy_common::ConsumerKind;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::iobuf::Owned;
use server_common::send_messages::decode_prepare_batch;
use std::collections::BTreeSet;
use std::mem::size_of;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    // A boot awaiting transfer skips WAL replay. Empty segment files alone
    // cannot authorize resetting a batch that belongs to the offered prefix.
    pub(super) fn check_empty_transfer_messages(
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

    pub(super) fn reserve_transferred_tail(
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

    pub(super) fn prepare_state_transfer_install(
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
        self.check_transfer_frontiers(&offsets_wire, isolated_retry)?;
        self.check_transferred_peer_log(
            &offsets_wire,
            !staged.is_empty()
                || chain_bytes.is_some()
                || !proofs.anchors.is_empty()
                || proofs.local_expiry.is_some()
                || offsets_wire.reserved_append_offset.is_some(),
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
            peer,
            isolated: isolated_retry,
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
            sweep_untracked_logs: self.persistence.is_some() || self.materialization_missing,
            drain: None,
            synced_files: BTreeSet::new(),
            directory_handle: None,
            offset_dirs_changed: [false; ConsumerKind::COUNT],
            retry_table: Some(retry_table),
            retry_checkpoint,
            failure: None,
            recovery: InstallRecovery::default(),
        })
    }

    fn plan_transfer_offset_writes(
        &self,
        offsets_wire: &ConsumerOffsetsWire,
    ) -> Result<Vec<PlannedOffsetWrite>, PartitionInstallError> {
        let fence = offsets_wire
            .machines
            .as_ref()
            .and_then(ImportFence::from_snapshot)
            .and_then(ImportFence::next_offset);
        let committed_end = offsets_wire.next_offset.max(fence.unwrap_or(0));
        let offset_space_end = offsets_wire.append_start().max(committed_end);
        let imports_open = self.migration_import && fence.is_none();
        let sections = offsets_wire.offset_sections();
        let mut planned =
            Vec::with_capacity(sections.iter().map(|entries| entries.len()).sum::<usize>());
        for (kind, offsets) in ConsumerKind::ALL.into_iter().zip(sections) {
            let dir = self
                .consumer_offsets_dir(kind)
                .ok_or(PartitionInstallError::NoOffsetDir { kind })?;
            // An external group's value belongs to the external system, so it is never clamped.
            let clamp = !imports_open && kind != ConsumerKind::ExternalGroup;
            planned.extend(offsets.iter().filter_map(|&(id, offset)| {
                // Boot preserves positions inside the lease, but a position
                // outside it can only fall back to the last committed offset.
                let value = if clamp && offset >= offset_space_end {
                    committed_end.checked_sub(1)?
                } else {
                    offset
                };
                let generation = if kind == ConsumerKind::ExternalGroup {
                    offsets_wire.link_generation(id)
                } else {
                    LinkGeneration::NONE
                };
                Some(PlannedOffsetWrite {
                    kind,
                    id,
                    path: format!("{dir}/{id}"),
                    value,
                    generation,
                })
            }));
        }
        Ok(planned)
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

    fn check_transfer_frontiers(
        &self,
        offsets: &ConsumerOffsetsWire,
        isolated_retry: bool,
    ) -> Result<(), PartitionInstallError> {
        if offsets.reserved_append_offset.is_some()
            && (self.consensus().replica_count() != 1 || !self.can_persist_append_reservation())
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        self.check_install_rewind(offsets.next_offset, isolated_retry)?;
        if self.consensus().is_learner()
            && let Some(local_append) = self.checkpoint_append_reservation()
            && offsets.append_start() < local_append
        {
            return Err(ConsumerOffsetsWireError::InvalidAppendReservation.into());
        }
        Ok(())
    }

    pub(super) fn protected_install_retry(&self, isolated_retry: bool) -> Option<&PendingInstall> {
        if isolated_retry
            && let Some(PendingPartitionTransition::Install(previous)) = &self.transition
            && (previous.recovery.backup_ready
                || matches!(previous.recovery.disposition, InstallDisposition::Mutating))
        {
            return Some(previous);
        }
        None
    }

    pub(super) fn check_install_rewind(
        &self,
        offer_next_offset: u64,
        isolated_retry: bool,
    ) -> Result<(), PartitionInstallError> {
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
        if offer_next_offset < local_next_offset {
            return Err(PartitionInstallError::OfferRewindsDurableData {
                offer_next_offset,
                local_next_offset,
            });
        }
        Ok(())
    }

    fn admit_checkpoint_floor(
        &mut self,
        operation: Operation,
        len: usize,
        reuse_floor: bool,
    ) -> Result<Option<InstallFloor>, PartitionInstallError> {
        // Only the isolated retry has settled the old install's file work.
        let previous = match &mut self.transition {
            Some(PendingPartitionTransition::Install(previous)) if reuse_floor => {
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
    pub(super) fn check_held_ops(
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

    pub(super) fn install_protected_op_ceiling(&self) -> u64 {
        self.persistence.as_ref().map_or_else(
            || {
                self.consensus()
                    .commit_max()
                    .max(self.acknowledged_op.get())
            },
            |persistence| persistence.head(),
        )
    }

    pub(super) fn check_held_journal(&self, commit_op: u64) -> Result<(), PartitionInstallError> {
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
}
