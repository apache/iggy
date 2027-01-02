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

use super::IggyPartition;
use crate::PartitionsConfig;
use crate::state_transfer::{PartitionTransferSession, PendingTransferRearm};
use crate::types::RepairSession;
use consensus::StateTransferStage;
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::linked::LinkedStart;
use iggy_common::{EncryptorKind, IggyByteSize, IggyError, TopicRuntimeOptions};
use journal::partition_journal::SegmentBodies;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use server_common::Message;
use server_common::disk_io::DiskIo;
use server_common::send_messages::{PrepareBatch, decode_prepare_batch};
use std::num::NonZeroU32;
use std::sync::Arc;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Set before replaying a checkpoint or admitting a prepare.
    pub fn set_disk_io(&mut self, mode: DiskIo) {
        self.log.journal().inner.set_disk_io(mode);
    }

    /// The local mode for the segment bodies and partition WAL.
    #[must_use]
    pub const fn disk_io(&self) -> DiskIo {
        self.log.journal().inner.disk_io()
    }

    /// The WAL and every file of an install must share one filesystem.
    #[must_use]
    #[cfg_attr(
        not(feature = "simulator"),
        expect(
            clippy::missing_const_for_fn,
            reason = "The simulator shares the WAL's injected storage."
        )
    )]
    pub fn storage(&self) -> crate::WalStorage {
        #[cfg(feature = "simulator")]
        if let Some(persistence) = &self.persistence {
            return persistence.storage().clone();
        }
        crate::WalStorage::new(self.disk_io())
    }

    /// Direct partitions must never open a buffered segment writer, even
    /// before the WAL attaches during recovery.
    pub(crate) fn uses_segment_bodies(&self) -> bool {
        self.persistence.is_some() || self.disk_io() == DiskIo::Direct
    }

    /// In-flight journal repair:
    /// set when the recovery handshake finds this replica behind the group's
    /// commit frontier, cleared when `RepairDone` completes the walk.
    #[must_use]
    pub fn repair(&self) -> Option<&RepairSession> {
        self.repair.as_deref()
    }

    /// The open repair session, mutable. `None` while no repair runs.
    // A match, because the const `note_repair_floor` calls this and
    // `Option::as_deref_mut` is not a const fn yet.
    pub const fn repair_mut(&mut self) -> Option<&mut RepairSession> {
        match &mut self.repair {
            Some(session) => Some(session),
            None => None,
        }
    }

    /// Open a repair session, or close the open one with `None`.
    pub fn set_repair(&mut self, session: Option<RepairSession>) {
        self.repair_unanswered_ticks = session.is_some().then_some(0);
        self.repair = session.map(Box::new);
        self.repair_silent_retries = 0;
        self.repair_peer_served = false;
    }

    /// Count one tick that the oldest unanswered request of the open repair
    /// session waited.
    pub const fn age_repair_request(&mut self) {
        if let Some(ticks) = &mut self.repair_unanswered_ticks {
            *ticks = ticks.saturating_add(1);
        }
    }

    /// Note a request of the open repair session sent again. The wait still
    /// counts from the oldest request that no frame answered.
    pub const fn note_repair_request(&mut self) {
        if self.repair_unanswered_ticks.is_none() {
            self.repair_unanswered_ticks = Some(0);
        }
    }

    /// Record how long the oldest unanswered request of the open repair
    /// session waited for a repaired frame to arrive.
    pub const fn note_repair_answer(&mut self) {
        if let Some(ticks) = self.repair_unanswered_ticks.take() {
            self.repair_answer_ticks = ticks;
        }
    }

    /// The ticks that a stall retry waits at least: twice the wait of the
    /// last answered request, up to [`crate::types::REPAIR_RETRY_BACKOFF_SHIFT_MAX`]
    /// doublings of `retry_ticks`. A replica starved of CPU takes the answer
    /// out of its inbox seconds after the peer sent it, and a request sent
    /// again meanwhile has the peer send the same window once more.
    #[must_use]
    pub const fn repair_answer_wait_ticks(&self, retry_ticks: u32) -> u32 {
        let wait = self.repair_answer_ticks.saturating_mul(2);
        let cap = retry_ticks.saturating_mul(1 << crate::types::REPAIR_RETRY_BACKOFF_SHIFT_MAX);
        if wait < cap { wait } else { cap }
    }

    /// How many times the stall retry interval doubles before the next retry
    /// of the open session: once per silent retry in a row, up to
    /// [`crate::types::REPAIR_RETRY_BACKOFF_SHIFT_MAX`].
    #[must_use]
    pub const fn repair_retry_backoff_shift(&self) -> u32 {
        if self.repair_silent_retries < crate::types::REPAIR_RETRY_BACKOFF_SHIFT_MAX {
            self.repair_silent_retries
        } else {
            crate::types::REPAIR_RETRY_BACKOFF_SHIFT_MAX
        }
    }

    /// Count a stall retry that the open session sent, once its peer served a
    /// frame. A repaired frame clears the count.
    pub const fn note_silent_repair_retry(&mut self) {
        if self.repair_peer_served {
            self.repair_silent_retries = self.repair_silent_retries.saturating_add(1);
        }
    }

    /// Burn one repair stall round; `true` once the session spent the budget.
    /// The count then restarts, so the session that the shard opens in its
    /// place gets the whole budget.
    ///
    /// On the PARTITION, not the session, for the same reason the transfer
    /// budget is: the rotation mints a new session, so only a count outside
    /// it can add up the rotations ([`Self::note_repair_rotation`]) until the
    /// shard gives up on the ring.
    ///
    /// A walk since the last round restarts both counts like a new frame does:
    /// while the WAL drains, the peer re-serves frames this journal holds. A
    /// new view restarts them too, as on the metadata plane: the rounds of an
    /// earlier view say nothing about the ring of this one.
    #[must_use = "the bool is the rotate verdict; dropping it disables the stall budget"]
    pub const fn burn_repair_attempt(&mut self) -> bool {
        let commit_min = self.consensus.commit_min();
        if commit_min > self.repair_walked_to {
            self.repair_walked_to = commit_min;
            self.restart_repair_budget();
        }
        let view = self.consensus.view();
        if view != self.repair_charged_view {
            self.repair_charged_view = view;
            self.restart_repair_budget();
        }
        self.repair_attempts += 1;
        let spent = self.repair_attempts > crate::types::REPAIR_MAX_STALL_RETRIES;
        if spent {
            self.repair_attempts = 0;
        }
        spent
    }

    /// Count a rotation that opened a repair session against another peer.
    /// The shard gives up on the ring once these rotations, with the session
    /// that just spent its budget, reach the other replicas.
    pub const fn note_repair_rotation(&mut self) {
        self.repair_rotations = self.repair_rotations.saturating_add(1);
    }

    /// Rotations since the last progress, for the shard's ring check and its
    /// log.
    #[must_use]
    pub const fn repair_rotations(&self) -> u32 {
        self.repair_rotations
    }

    /// Restart both stall counts when progress or a transfer supersedes repair.
    pub const fn restart_repair_budget(&mut self) {
        self.repair_attempts = 0;
        self.repair_rotations = 0;
    }

    /// In-flight state transfer for this group (rejoin whose repair floor was
    /// refused); tail repair takes over at install. See
    /// [`PartitionTransferSession`].
    #[must_use]
    pub fn transfer(&self) -> Option<&PartitionTransferSession> {
        self.transfer.as_deref()
    }

    /// The open transfer session, mutable. See [`Self::transfer`].
    pub fn transfer_mut(&mut self) -> Option<&mut PartitionTransferSession> {
        self.transfer.as_deref_mut()
    }

    /// Open a transfer session, or close the open one with `None`.
    pub fn set_transfer(&mut self, session: Option<PartitionTransferSession>) {
        if let Some(preflight) = &self.transfer_preflight
            && session
                .as_ref()
                .is_none_or(|candidate| candidate.nonce != preflight.nonce)
        {
            self.transfer_preflight = None;
        }
        self.transfer = session.map(Box::new);
    }

    /// Close the transfer session and hand it to the caller.
    pub fn take_transfer(&mut self) -> Option<PartitionTransferSession> {
        self.transfer.take().map(|session| *session)
    }

    /// Drop any in-flight or cached remote replacement preflight for a closed session.
    pub fn clear_transfer_preflight(&mut self) {
        self.transfer_preflight = None;
    }

    /// A fixture that keeps a remote replacement preflight of the transfer
    /// session `nonce` running until that session closes.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn hold_transfer_remote_preflight(&mut self, nonce: u128) {
        let view = self.consensus().view();
        let ready_state_key = self.remote_preflight_state_key(view, 0, None);
        self.transfer_preflight = Some(Box::new(crate::state_transfer::TransferRemotePreflight {
            nonce,
            view,
            last_remote_end: None,
            work: Some(crate::state_transfer::LocalWork::default()),
            validated: None,
            scope: None,
            ready: false,
            ready_state_key,
        }));
    }

    /// Whether a remote replacement preflight is running for the open transfer.
    #[must_use]
    pub fn transfer_remote_preflight_pending(&self) -> bool {
        self.transfer_preflight
            .as_ref()
            .is_some_and(|preflight| preflight.work.is_some())
    }

    /// Whether an in-flight remote replacement preflight has completed, or was
    /// started in an older view and needs to be cancelled and revalidated now.
    #[must_use]
    pub fn transfer_remote_preflight_landed(&self) -> bool {
        self.transfer_preflight.as_ref().is_some_and(|preflight| {
            preflight.view != self.consensus().view()
                || preflight
                    .work
                    .as_ref()
                    .is_some_and(crate::state_transfer::LocalWork::landed)
        })
    }

    /// Burn one transfer stall round; `true` once the budget is exhausted.
    /// Lives on the partition, not the session, so a re-minted session
    /// cannot reset it (see [`Self::transfer_attempts`]).
    #[must_use = "the bool is the abandon verdict; dropping it disables the stall budget"]
    pub const fn burn_transfer_attempt(&mut self) -> bool {
        self.transfer_attempts += 1;
        self.transfer_attempts > consensus::STATE_TRANSFER_MAX_STALL_RETRIES
    }

    /// Real transfer progress: reset the stall budget. The budget bounds
    /// CONSECUTIVE stalls, not lifetime ones; without this a handful of
    /// stalls scattered across a large transfer would abandon one that was
    /// nearly done, throwing away every byte already pulled.
    pub const fn note_transfer_progress(&mut self) {
        self.transfer_attempts = 0;
    }

    /// Charge one transfer failure (any class) and return the consecutive
    /// count; the shard scales its re-arm backoff by it. Never resets on a
    /// new generation or on received chunks -- a deterministic failure
    /// re-pulls successfully every round and still must back off -- only
    /// [`Self::note_transfer_installed`] clears it.
    pub const fn record_transfer_failure(&mut self) -> u32 {
        self.transfer_failures = self.transfer_failures.saturating_add(1);
        self.transfer_failures
    }

    /// A completed install: the one signal that genuinely proves the
    /// transfer pipeline works end to end, so it alone resets the
    /// consecutive-failure count.
    pub const fn note_transfer_installed(&mut self) {
        self.transfer_failures = 0;
        self.transfer_refusals = 0;
        self.append_restage = false;
    }

    /// A source probe found a different append position. Keep this reason
    /// across slot waits, staging waits and in-flight transfer attempts.
    pub const fn require_append_restage(&mut self) {
        self.append_restage = true;
    }

    /// Having every committed op does not resolve an append-position mismatch.
    #[must_use]
    pub const fn needs_append_restage(&self) -> bool {
        self.append_restage && self.consensus.is_learner()
    }

    /// Count a transient peer refusal or a local rejection of a stale offer.
    ///
    /// Separate from [`Self::record_transfer_failure`] on purpose: a transient
    /// refusal keeps a flat retry interval, even as the donor turn grows.
    /// Reset by [`Self::note_transfer_installed`] alongside the failure count.
    pub const fn record_transfer_refusal(&mut self) -> u32 {
        self.transfer_refusals = self.transfer_refusals.saturating_add(1);
        self.transfer_refusals
    }

    /// Whether a state transfer can leave segments of this partition in the
    /// object store, for this replica to read there afterwards. A replica
    /// rebuilt by transfer may hold no chain yet, so the topic's option counts
    /// as well as the chain.
    #[must_use]
    pub fn transfer_reads_store(&self) -> bool {
        self.runtime_options.tiered_storage || self.is_tiered() || self.pending_tiering().is_some()
    }

    /// Record whether this partition waits for its node's object store before
    /// it requests a transfer, and say whether that changed.
    pub const fn note_transfer_waits_for_store(&mut self, waits: bool) -> bool {
        let changed = self.transfer_waits_for_store != waits;
        self.transfer_waits_for_store = waits;
        changed
    }

    /// A fresh re-arm is scheduled: the stall budget starts over for it.
    ///
    /// Carrying an exhausted budget into the next attempt left every later
    /// session with a single retry-interval window to land its first response --
    /// against a re-arm backoff climbing to 1024x, and a serving side that
    /// hashes retained bytes before it can answer, so a slow first response is
    /// ordinary rather than a stall. The budget bounds consecutive stalls within
    /// one attempt; `transfer_failures` and its backoff are what bound livelock
    /// across attempts.
    pub fn schedule_transfer_rearm(&mut self, peer: u8, after_ticks: u32) {
        self.set_transfer(None);
        // A missing materialization cannot heal from the live journal. Keep
        // it fenced and retain the source instead of probing for a new view
        // every time the local transfer slots fill up.
        let stage = self.consensus.state_transfer_stage();
        if self.requires_state_transfer() {
            self.set_repair(None);
            if stage == StateTransferStage::Installing {
                self.consensus
                    .set_state_transfer_stage(StateTransferStage::Idle);
            }
            if stage != StateTransferStage::AwaitingTarget {
                self.consensus.begin_state_transfer_await();
            }
        } else if stage != StateTransferStage::Idle {
            self.consensus
                .set_state_transfer_stage(StateTransferStage::Idle);
        }
        self.transfer_attempts = 0;
        let retry_at = self
            .consensus
            .tick_clock()
            .now()
            .saturating_add(u64::from(after_ticks) + 1);
        self.transfer_rearm = Some(PendingTransferRearm {
            peer,
            retry_at,
            priority: false,
            slot_deferred: false,
        });
    }

    /// Read-only view of the stall budget, for diagnostics. The counters
    /// themselves are private: they are the anti-livelock argument, and the
    /// docs promise exactly one resetter each -- a `pub` field would let any
    /// future call site break that silently.
    #[must_use]
    pub const fn transfer_attempts(&self) -> u32 {
        self.transfer_attempts
    }

    /// Install this topic's runtime knobs, as resolved at topic admission.
    /// Unset fields keep the shard-wide configured values.
    ///
    /// The partition of a linked shadow topic takes its log from the link,
    /// see [`Self::set_linked`], so every build of it calls this before the
    /// partition opens its WAL and restores its offsets.
    pub fn set_runtime_options(
        &mut self,
        runtime: impl Into<server_common::PartitionRuntimeOptions>,
    ) {
        let partition = runtime.into();
        let runtime_options = partition.topic;
        self.migration_import = partition.migration_import;
        self.runtime_options = runtime_options;
        self.linked = runtime_options.geo_link_shadow;
        self.refresh_recovered_log_complete();
    }

    /// Set whether this partition's next send places its batch. A live
    /// partition takes the change: every batch it already holds keeps its
    /// shape, and the first batch of the other shape starts the next
    /// segment. A partition that places its batches keeps the long-term
    /// log, so `true` makes it one for good.
    pub const fn set_places_batches(&mut self, places_batches: bool) {
        self.runtime_options.places_batches = places_batches;
        if places_batches {
            self.runtime_options.long_term_log = true;
        }
    }

    /// Whether this partition's next send places its batch: a message
    /// prepare carries the batch header and where the messages sit in the
    /// object store, not the messages. A partition that follows another
    /// cluster's log takes no batch at all, whatever its topic's options say.
    ///
    /// Only what the next send is depends on it. What the partition may hold
    /// is [`Self::keeps_long_term_log`].
    #[must_use]
    pub const fn places_batches(&self) -> bool {
        self.runtime_options.places_batches && self.peer_log.is_none()
    }

    /// Whether this partition keeps the long-term log: it holds batches of
    /// either shape, rewrites its sealed segments into long-term segments
    /// and publishes the manifest. A partition of this cluster's geo topic
    /// in the `geo` or the `geo_tiered` mode does, whatever its current
    /// mode. One that follows another cluster's log does not.
    #[must_use]
    pub const fn keeps_long_term_log(&self) -> bool {
        self.runtime_options.keeps_long_term_log() && self.peer_log.is_none()
    }

    /// What the WAL segments of this partition hold. Fixed by what the
    /// partition is, never by its current mode, since the layout is chosen
    /// when the WAL opens.
    #[must_use]
    pub const fn segment_bodies(&self) -> SegmentBodies {
        if self.keeps_long_term_log() {
            SegmentBodies::Either
        } else {
            SegmentBodies::Whole
        }
    }

    /// Whether this partition may hold a batch of the shape `placed`. A
    /// partition that keeps the long-term log holds both, any other one
    /// only whole batches.
    #[must_use]
    pub const fn holds_batches_of(&self, placed: bool) -> bool {
        !placed || self.keeps_long_term_log()
    }

    /// Peer sends and inline WAL records need the full per-message checksum pass.
    pub(super) fn decode_received_batch(
        &self,
        message: &Message<PrepareHeader>,
    ) -> Result<PrepareBatch, IggyError> {
        self.check_received_batch(
            message.header().op,
            decode_prepare_batch(message.as_slice())?,
        )
    }

    /// A received batch must match the partition's storage and origin. An import
    /// fence separates batches from the source cluster from later local sends.
    pub(super) fn check_received_batch(
        &self,
        op: u64,
        batch: PrepareBatch,
    ) -> Result<PrepareBatch, IggyError> {
        let accepted_origin = if let Some(start) = batch.linked
            && let Some(fence) = self.import_fence()
        {
            op < fence.op
                || (op > fence.op
                    && matches!(start, LinkedStart::AfterGap { gap_start: 0 })
                    && batch.header.base_offset == fence.target.next_offset)
        } else {
            self.holds_batches_from(batch.linked.is_some())
        };
        if !self.holds_batches_of(batch.placement.is_some())
            || self.peer_log.is_some()
            || !accepted_origin
        {
            return Err(IggyError::CannotAppendMessage);
        }
        Ok(batch)
    }

    /// Whether this partition's log takes a batch of a link (`linked`) or of
    /// a client. A log a link feeds takes only the link's, an imported one
    /// takes both, and any other only the clients'.
    pub(super) const fn holds_batches_from(&self, linked: bool) -> bool {
        if linked {
            self.linked || self.migration_import
        } else {
            !self.linked
        }
    }

    /// A replica whose materialization is missing lost the prepares it
    /// acknowledged, whatever the durability, so it answers view changes with
    /// the empty vote rather than staying silent until a transfer.
    pub(crate) fn refresh_recovered_log_complete(&self) {
        self.consensus.set_recovered_log_complete(
            self.acknowledges_only_written_prepares() && !self.materialization_missing,
        );
    }

    /// Whether every prepare this replica acknowledges is on stable storage
    /// first, so a restart recovers all of them. `replicated` acknowledges once
    /// the write is queued, and either policy covers some of the log.
    const fn acknowledges_only_written_prepares(&self) -> bool {
        self.durability().is_persisted() && self.consumer_offset_durability().is_persisted()
    }

    /// The topic options this partition runs with.
    #[must_use]
    pub const fn runtime_options(&self) -> TopicRuntimeOptions {
        self.runtime_options
    }

    /// Set the at-rest encryptor of the stream, `None` for a plaintext one.
    pub fn set_encryptor(&mut self, encryptor: Option<Arc<EncryptorKind>>) {
        self.encryptor = encryptor;
    }

    /// The at-rest encryptor of the stream, `None` for a plaintext one.
    #[must_use]
    pub const fn encryptor(&self) -> Option<&Arc<EncryptorKind>> {
        self.encryptor.as_ref()
    }

    /// Segment size used consistently by live writes, recovery, and transfer.
    #[must_use]
    pub fn effective_segment_size(&self) -> IggyByteSize {
        self.runtime_options.effective_segment_size()
    }

    /// Microseconds past a segment's first batch at which a batch starts the
    /// next one, shared by materialization and the WAL. `None` rolls by size.
    #[must_use]
    pub const fn effective_segment_max_age(&self) -> Option<u64> {
        self.runtime_options.effective_segment_max_age()
    }

    /// The stable-storage requirement for message acknowledgment.
    #[must_use]
    pub const fn durability(&self) -> iggy_common::Durability {
        self.runtime_options.durability
    }

    /// The stable-storage requirement for an explicit consumer offset store
    /// or delete.
    #[must_use]
    pub const fn consumer_offset_durability(&self) -> iggy_common::Durability {
        self.runtime_options.consumer_offset_durability
    }

    /// Message-count threshold that flushes this partition's journal.
    #[must_use]
    pub fn effective_messages_required_to_save(&self, config: &PartitionsConfig) -> u32 {
        self.runtime_options
            .messages_required_to_save
            .unwrap_or(config.messages_required_to_save)
    }

    /// Install the offset-reservation block size resolved from this node's
    /// `PartitionsConfig`.
    ///
    /// Carried on the partition because the fence runs inside `on_request` /
    /// `on_replicate`, which take no config. `NonZeroU32` because a zero block
    /// reserves nothing and would write the superblock before every append:
    /// coercing it here instead would contradict the configuration validator and
    /// hide a wiring error that handed this a zero.
    pub const fn set_offset_reservation_lease(&mut self, lease: NonZeroU32) {
        self.offset_reservation_lease = lease.get() as u64;
    }

    /// Whether this partition's segments reserve their bytes on open.
    #[must_use]
    pub fn effective_preallocate_segments(&self, config: &PartitionsConfig) -> bool {
        self.runtime_options
            .preallocate_segments
            .unwrap_or(config.preallocate_segments)
    }

    /// Byte threshold that flushes this partition's journal.
    #[must_use]
    pub fn effective_size_of_messages_required_to_save(&self, config: &PartitionsConfig) -> u64 {
        self.runtime_options
            .size_of_messages_required_to_save
            .unwrap_or(config.size_of_messages_required_to_save)
            .as_bytes_u64()
    }
}
