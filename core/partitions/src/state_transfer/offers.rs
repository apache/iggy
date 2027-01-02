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
    CONSUMER_OFFSETS_ENTRIES_MAX, ConsumerOffsetsWire, OFFER_HASH_BUDGET_PER_ROUND_BYTES,
    PartitionInstallError, PartitionStateTransferOffer, PartitionTransferUnavailable,
    PlannedOffsetWrite, PlannedSegment, SegmentArtifactSource, SegmentChecksumMemo,
    ServedRepairTail, StoredFront, StoredFrontCheck, TransferPlan, TransferPlanSlot,
    hash_segment_range, validate_consumer_offset_transfer_count,
};
use crate::chain_rebuild::ConsumerBarrier;
use crate::journal::RepairTailLease;
use crate::migration_import::ImportFence;
use crate::read_runtime::yield_between_chunks;
use crate::segment::{Segment, SegmentLocation};
use crate::segment_anchor::SegmentAnchor;
use crate::segment_chain::{ChainRecord, ObjectPrefix, SegmentRecord};
use crate::state_transfer::{LocalExpiry, TransferPeer};
use crate::types::PartitionsConfig;
use crate::{IggyPartition, LinkGeneration, RemoteSegments, WalStorage};
use consensus::state_manifest::artifact_kind;
use consensus::{Sequencer, StateArtifactHasher};
use iggy_common::{ConsumerGroupId, ConsumerKind};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

impl<B, SB> IggyPartition<B, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// The first op past a pinned transfer plan. The offer for that plan needs
    /// every body from this op on in memory.
    pub(crate) fn pinned_transfer_tail(&self) -> Option<u64> {
        match &*self.transfer_plan.borrow() {
            Some(TransferPlanSlot::Pinned(plan)) => Some(plan.commit_op.saturating_add(1)),
            _ => None,
        }
    }

    /// Pin before building the manifest: flushing and hashing can span several
    /// rounds while writes keep evicting the suffix the receiver will need.
    pub fn retain_transfer_tail(&self, peer: TransferPeer, nonce: u128, tick: u64) -> bool {
        let Some(memory) = &self.proof_walk_memory else {
            return true;
        };
        let mut tails = self.served_repair_tails.borrow_mut();
        if let Some(tail) = tails.get_mut(&peer).filter(|tail| tail.nonce == nonce) {
            tail.last_active_tick = tick;
            return tail.lease.as_ref().is_some_and(RepairTailLease::is_valid);
        }
        let journal = &self.log.journal().inner;
        let from_op = journal
            .repair_retained_from()
            .unwrap_or_else(|| self.consensus().commit_min().saturating_add(1));
        // The replacement must pin before the previous lease drops.
        let lease = journal.retain_repair_from(from_op, memory.sibling());
        let _: Option<ServedRepairTail> = tails.insert(
            peer,
            ServedRepairTail {
                nonce,
                lease: Some(lease),
                last_active_tick: tick,
            },
        );
        true
    }

    /// A descriptor is usable only while its complete post-snapshot suffix is
    /// still retained. An exhausted or expired lease needs a new nonce.
    pub fn transfer_tail_available(&self, peer: TransferPeer, nonce: u128, commit_op: u64) -> bool {
        if self.proof_walk_memory.is_none() {
            return true;
        }
        let tails = self.served_repair_tails.borrow();
        let Some(lease) = tails
            .get(&peer)
            .filter(|tail| tail.nonce == nonce)
            .and_then(|tail| tail.lease.as_ref())
            .filter(|lease| lease.is_valid())
        else {
            return false;
        };
        let from_op = commit_op.saturating_add(1);
        if self
            .log
            .journal()
            .inner
            .repair_retained_from()
            .is_some_and(|oldest| oldest > from_op)
        {
            return false;
        }
        lease.advance(from_op);
        true
    }

    /// Records activity at `tick` on the repair tail that `nonce` holds for
    /// `peer`, and returns whether its lease is still valid. `false` for
    /// another nonce. `true` without a proof walk memory reservation, under
    /// which no tail is leased.
    pub fn touch_transfer_tail(&self, peer: TransferPeer, nonce: u128, tick: u64) -> bool {
        if self.proof_walk_memory.is_none() {
            return true;
        }
        let mut tails = self.served_repair_tails.borrow_mut();
        let Some(tail) = tails.get_mut(&peer).filter(|tail| tail.nonce == nonce) else {
            return false;
        };
        tail.last_active_tick = tick;
        tail.lease.as_ref().is_some_and(RepairTailLease::is_valid)
    }

    /// Ends the lease that `nonce` holds for `peer`, and removes its entry.
    /// [`Self::retain_transfer_tail`] refuses a repeat of the nonce while an
    /// entry without a lease stays, and the requester then tries this donor
    /// again in place of its fallback. After a removal, a repeat pins a new
    /// lease as a first request does.
    pub fn release_transfer_tail(&self, peer: TransferPeer, nonce: u128) {
        let mut tails = self.served_repair_tails.borrow_mut();
        if tails.get(&peer).is_some_and(|tail| tail.nonce == nonce) {
            let _: Option<ServedRepairTail> = tails.remove(&peer);
        }
    }

    /// Pull repair can precede a view-fenced progress reply. Its requests keep
    /// the suffix alive without claiming that any prefix has been proven.
    pub fn renew_transfer_tail_for_repair(&self, peer: TransferPeer, tick: u64) {
        if let Some(tail) = self.served_repair_tails.borrow_mut().get_mut(&peer) {
            tail.last_active_tick = tick;
        }
    }

    /// Only a correlated replication reply can release the acknowledged prefix.
    /// Busy replies renew the lease while the receiver validates and installs.
    pub fn advance_transfer_tail(
        &self,
        peer: TransferPeer,
        progress: consensus::ReplicationProgress,
        tick: u64,
    ) {
        if let Some(tail) = self.served_repair_tails.borrow_mut().get_mut(&peer) {
            tail.last_active_tick = tick;
            if let Some(lease) = &tail.lease
                && let consensus::ReplicationProgress::Ready { received_op } = progress
            {
                lease.advance(received_op.saturating_add(1));
            }
        }
    }

    /// Whether a served repair tail holds a lease that
    /// [`Self::expire_transfer_tails`] must end on a later tick.
    pub(crate) fn holds_transfer_tail_lease(&self) -> bool {
        self.served_repair_tails
            .borrow()
            .values()
            .any(|tail| tail.lease.is_some())
    }

    /// End the transfers that this replica serves: drop its cached offer and
    /// the lease of each served repair tail. Each tail names its peer by a
    /// member index or a learner of the current configuration.
    pub(crate) fn drop_served_transfers(&self) {
        self.served_repair_tails.borrow_mut().clear();
        self.clear_state_transfer_offer_cache();
    }

    /// Ends the lease of every served repair tail that is idle for
    /// `idle_ticks_max` ticks or more at `tick`. The entry stays, so
    /// [`Self::retain_transfer_tail`] refuses a repeat of its nonce.
    pub fn expire_transfer_tails(&self, tick: u64, idle_ticks_max: u64) {
        for tail in self.served_repair_tails.borrow_mut().values_mut() {
            if tick.saturating_sub(tail.last_active_tick) >= idle_ticks_max {
                tail.lease = None;
            }
        }
    }

    pub(super) fn plan_transfer_offset_writes(
        &self,
        offsets_wire: &ConsumerOffsetsWire,
    ) -> Result<Vec<PlannedOffsetWrite>, PartitionInstallError> {
        let fence = offsets_wire
            .machines
            .as_ref()
            .and_then(ImportFence::from_snapshot)
            .and_then(ImportFence::next_offset);
        // A rewind of a shadow partition's peer log lowers its frontier and
        // keeps the offsets its consumers committed above it, on every
        // replica that applies it, so the transfer keeps them too.
        let peer_end = offsets_wire
            .machines
            .as_ref()
            .and_then(crate::peer_manifests::PeerManifests::offset_space_end_of);
        let committed_end = offsets_wire
            .next_offset
            .max(fence.unwrap_or(0))
            .max(peer_end.unwrap_or(0));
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

    /// Build (or serve from cache) this group's state-transfer offer.
    ///
    /// Hashes against a `TransferPlan` pinned in the turn that found every
    /// applied op in its segment, so the segments cover every committed
    /// `SendMessages` op through the plan's `commit_op`, the offset table
    /// covers every committed offset op, and commits that land between rounds
    /// cannot move the state the artifacts represent. Segment bytes are NOT
    /// loaded here: the offer records `(entry, path)` and the serving side
    /// loads one artifact at a time, so building costs one streaming checksum
    /// pass per segment and the resident footprint is the offsets artifact,
    /// including the checkpoint prepare.
    ///
    /// # Errors
    /// [`PartitionTransferUnavailable`]; the requester falls back to journal
    /// repair or retries after the next trigger.
    pub async fn state_transfer_offer(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<Rc<PartitionStateTransferOffer>, PartitionTransferUnavailable> {
        let offer = self.build_state_transfer_offer(config).await;
        if !offer
            .as_ref()
            .is_err_and(PartitionTransferUnavailable::resumable)
        {
            self.drop_transfer_plan();
            drop(self.stored_front_check.borrow_mut().take());
        }
        offer
    }

    /// Whether this replica serves its group's state transfer, which only the
    /// primary does. An I/O owner pins the plan in a turn where the segments
    /// end at `commit_min`, so a primary still applying what it committed can
    /// serve. The inline flush runs through `commit_max` and needs the two
    /// equal.
    #[must_use]
    pub fn serves_state_transfer(&self) -> bool {
        if self.fatal().is_some() || self.read_history_is_changing() {
            return false;
        }
        if self.has_io_dispatcher() {
            consensus::is_settled_primary(self.consensus())
        } else {
            consensus::is_caught_up_primary(self.consensus())
        }
    }

    /// Whether a simulator liveness check can expect an offer from this copy.
    #[cfg(feature = "simulator")]
    #[must_use]
    pub fn can_offer_state_transfer(&self) -> bool {
        self.check_serves_offer().is_ok()
    }

    async fn build_state_transfer_offer(
        &mut self,
        config: &PartitionsConfig,
    ) -> Result<Rc<PartitionStateTransferOffer>, PartitionTransferUnavailable> {
        self.check_serves_offer()?;
        if let Some(cached) = self.transfer_offer_cache.borrow().as_ref()
            && cached.commit_op == self.consensus().commit_min()
        {
            // Returns BEFORE the chain re-validation below, deliberately:
            // re-validating on every hit is the walk the cache exists to skip.
            // Retention GC on an idle partition therefore costs one wasted
            // round -- the chunk serve fails `Stale` and the eviction path
            // re-enumerates -- which is the cheaper side of the trade.
            return Ok(Rc::clone(cached));
        }
        self.check_stored_front()?;
        let Some(plan) = self.request_transfer_plan(config).await? else {
            return Err(PartitionTransferUnavailable::FlushPending);
        };
        let planned = plan.segments.as_slice();
        // One manifest entry per planned segment plus the chain and the
        // offsets table. The manifest encoder ASSERTS its entry ceiling and
        // that assert survives release builds, so a partition retaining more
        // segments than the ceiling would panic this shard the moment a peer
        // asked it to serve. A small configured `segment_size` makes a chain
        // that long ordinary, so refuse the request instead of tripping the
        // assert.
        let manifest_entries = planned.len() + usize::from(plan.chain.is_some()) + 1;
        let manifest_entries_max = consensus::state_manifest::STATE_MANIFEST_ENTRIES_MAX as usize;
        if manifest_entries > manifest_entries_max {
            return Err(PartitionTransferUnavailable::ManifestTooLarge {
                entries: manifest_entries,
                max: manifest_entries_max,
            });
        }

        self.verify_transfer_anchors(&plan).await?;
        let segments = self.hash_planned_segments(planned).await?;

        self.check_planned_segments_live(planned).await?;

        // A completed hash can outlive the repair tail its snapshot needs. A
        // tail that only segments still hold counts as gone, because repair
        // from disk is slow. Re-pin while keeping the memos, so only newly
        // appended bytes are hashed.
        if self.consensus().commit_min() > plan.commit_op
            && self
                .log
                .journal()
                .inner
                .memory_retained_from()
                .is_none_or(|retained_from| retained_from > plan.commit_op.saturating_add(1))
        {
            self.drop_transfer_plan();
            *self.transfer_plan.borrow_mut() = Some(TransferPlanSlot::Wanted);
            self.notify_io();
            return Err(PartitionTransferUnavailable::FlushPending);
        }

        self.recheck_stored_front()?;

        // An empty chain at frontier 0 is real state: `complete_repair` lets a
        // replica with no committed message jump its commit floor only past
        // ops proven to hold none, so this primary holds every message the
        // group committed. A receiver that holds data refuses an offer that
        // would erase it.
        let offsets = self.offered_offsets(&plan).await?;
        let chain = plan.chain.as_ref().map(|chain| {
            let bytes = Rc::new(chain.encode());
            let entry = consensus::StateArtifact::for_bytes(
                artifact_kind::SEGMENT_CHAIN,
                plan.commit_op,
                &bytes,
            );
            (entry, bytes)
        });
        let offer = Rc::new(PartitionStateTransferOffer {
            commit_op: plan.commit_op,
            segments,
            chain,
            offsets,
        });
        // A new build can send a local log if its remote pair changed, or
        // omit it if a previously unreadable pair has since been repaired.
        let probed_store = self
            .stored_front_check
            .borrow()
            .as_ref()
            .is_some_and(|check| check.source.is_some());
        // A reservation or its expiry evidence can change at the same op.
        // Recheck the disk even when the previous empty offer had no evidence.
        *self.transfer_offer_cache.borrow_mut() = (!probed_store
            && plan.expected_expiry.is_none()
            && plan.offsets.reserved_append_offset.is_none()
            && plan.gaps.is_empty())
        .then(|| Rc::clone(&offer));
        Ok(offer)
    }

    /// The frontier and identity an expiry record must match for an empty offer.
    pub(crate) fn expiry_frontier(&self, next_offset: u64) -> Option<LocalExpiry> {
        let through = next_offset.checked_sub(1)?;
        self.uses_local_expiry().then_some(LocalExpiry {
            group: self.namespace().inner(),
            incarnation: self.created_revision(),
            start: 0,
            through,
        })
    }

    fn planned_local_expiry(&self, offsets: &ConsumerOffsetsWire) -> Option<LocalExpiry> {
        match self.log.segments().as_slice() {
            [tail]
                if tail.location == SegmentLocation::Local
                    && tail.size.as_bytes_u64() == 0
                    && tail.start_offset == offsets.append_start() =>
            {
                self.expiry_frontier(offsets.next_offset)
            }
            _ => None,
        }
    }

    pub(super) async fn offered_offsets(
        &self,
        plan: &TransferPlan,
    ) -> Result<(consensus::StateArtifact, Rc<Vec<u8>>), PartitionTransferUnavailable> {
        let bytes = Rc::new(self.offered_local_expiry(plan).await?.map_or_else(
            || plan.offsets.encode_with_anchors(&plan.gaps),
            |expiry| plan.offsets.encode_with_expiry(expiry),
        ));
        let entry = consensus::StateArtifact::for_bytes(
            artifact_kind::CONSUMER_OFFSETS,
            plan.commit_op,
            &bytes,
        );
        Ok((entry, bytes))
    }

    async fn offered_local_expiry(
        &self,
        plan: &TransferPlan,
    ) -> Result<Option<LocalExpiry>, PartitionTransferUnavailable> {
        let Some(expected) = plan.expected_expiry else {
            return Ok(None);
        };
        let directory = self
            .partition_dir
            .as_deref()
            .ok_or(PartitionTransferUnavailable::NoPartitionDir)?;
        // The mounted shard must keep ticking during a slow disk read. Only
        // the pinned plan that requested the proof can consume the result.
        let storage = self.storage();
        let read = if self.has_io_dispatcher() {
            let mut pending = plan.expiry_read.borrow_mut();
            if let Some(receiver) = pending.as_mut() {
                receiver
                    .try_recv()
                    .map_err(|_| PartitionTransferUnavailable::SegmentSetChanged)?
                    .ok_or(PartitionTransferUnavailable::AnchorCheckPending)?
            } else {
                let (sender, receiver) = futures::channel::oneshot::channel();
                *pending = Some(receiver);
                let directory = directory.to_owned();
                self.consensus().message_bus().spawn(async move {
                    drop(sender.send(LocalExpiry::read_with_storage(&storage, &directory).await));
                });
                return Err(PartitionTransferUnavailable::AnchorCheckPending);
            }
        } else {
            LocalExpiry::read_with_storage(&storage, directory).await
        };
        let proof = read.map_err(PartitionTransferUnavailable::LocalExpiryUnreadable)?;
        if let Some(proof) = proof.filter(|proof| proof.same_frontier(expected)) {
            return Ok(Some(proof));
        }
        // An older disk can offer its ordinary empty tail. Only a receiver
        // holding no messages may take it without proof of the missing prefix.
        if let Some(reserved) = plan.offsets.reserved_append_offset {
            return Err(PartitionTransferUnavailable::UnprovenAppendReservation {
                offset: reserved.offset,
            });
        }
        Ok(None)
    }

    pub(super) async fn verify_transfer_anchors(
        &self,
        plan: &TransferPlan,
    ) -> Result<(), PartitionTransferUnavailable> {
        // A mounted replica keeps this pin between requests. Bound the file
        // reads per turn so a long history of gaps cannot stall shard ticks.
        const ANCHORS_PER_ROUND: usize = 8;
        let directory = self
            .partition_dir
            .as_deref()
            .ok_or(PartitionTransferUnavailable::NoPartitionDir)?;
        let tail = plan
            .offsets
            .reserved_append_offset
            .and_then(|reserved| reserved.anchor(plan.offsets.next_offset));
        let checked = plan.checked_anchors.get();
        let total = plan.gaps.len() + usize::from(tail.is_some());
        let end = if self.has_io_dispatcher() {
            total.min(checked + ANCHORS_PER_ROUND)
        } else {
            total
        };
        let storage = self.storage();
        for anchor in plan
            .gaps
            .iter()
            .copied()
            .chain(tail)
            .skip(checked)
            .take(end - checked)
        {
            if crate::segment_anchor::read_anchor_with_storage(
                &storage,
                directory,
                anchor.planted_start,
            )
            .await
            .map_err(|source| PartitionTransferUnavailable::SegmentUnreadable {
                start_offset: anchor.planted_start,
                source,
            })? != Some(anchor)
            {
                return Err(PartitionTransferUnavailable::UnprovenAppendReservation {
                    offset: anchor.planted_start,
                });
            }
        }
        plan.checked_anchors.set(end);
        if end < total {
            return Err(PartitionTransferUnavailable::AnchorCheckPending);
        }
        Ok(())
    }

    fn check_serves_offer(&self) -> Result<(), PartitionTransferUnavailable> {
        if !self.serves_state_transfer() {
            return Err(PartitionTransferUnavailable::NotCaughtUpPrimary);
        }
        if self.partition_dir.is_none() {
            return Err(PartitionTransferUnavailable::NoPartitionDir);
        }
        if self.repair().is_some() {
            return Err(PartitionTransferUnavailable::RepairInProgress);
        }
        self.check_consumer_offsets_loaded()?;
        // A primary by index over an empty log passes every gate above yet can
        // know nothing: a group whose directory is absent boots through
        // `consensus.init()`, comes up Normal, and an empty group is trivially
        // "caught up". Its offer would be zero segments at frontier 0, which
        // tells a receiver holding real data to unlink its own chain.
        //
        // A RESTARTED replica holding a full chain matches this shape too: WAL
        // replay restores the commit point from the checkpoint and the commit
        // numbers in its prepares, which can all be 0, and
        // `installed_frontier` is `None` for a recovered chain. Its offer
        // would carry `commit_op = 0`, so the receiver's floor becomes a no-op
        // while its counter jumps to the frontier.
        //
        // In a group of three or more the other members commit without the
        // requester, and the first commit ends the refusal. In a group of two
        // the requester is the only other member and acknowledges nothing
        // while it waits, so the refusal would never end. There the primary
        // serves when it holds nothing applied and no consumer offset: the
        // offer is its true state at op 0, and the prepares it journaled reach
        // the receiver by replication or repair. The boot clamp removes each
        // consumer and group offset from a log that holds nothing, so only an
        // external group offset keeps such a primary from serving.
        //
        // A primary that lost its storage unnoticed looks the same, so the
        // receiver's own refusals stay the guard for what it still holds: its
        // sized segments, its stored consumer offsets and a WAL that names a
        // commit. Its superblock record is no guard: a group that acks before
        // it persists ignores the record, see `restore_offset_frontier`. A
        // replica that itself waits for a transfer skipped its WAL replay and
        // can read as empty while its WAL holds prepares, so it never serves.
        //
        // A larger group is in the same place when the members that held a
        // history record at this boot's recovery fall short of a replication
        // quorum: the others wait for this transfer and acknowledge nothing.
        let replicas = self.consensus().replica_count();
        let empty_group_without_committers = || {
            // A restarted singleton can also establish an empty genesis at
            // its marked WAL cursor. An unused superblock lease cannot.
            let reserved_genesis = replicas == 1
                && self.handover_append_reservation().is_some()
                && self.log.segments().len() == 1
                && self.durable_applied_op() == Some(0)
                && self.consensus().sequencer().current_sequence() == 0
                && self.persistence.as_ref().is_some_and(|wal| wal.head() == 0);
            (reserved_genesis
                || replicas == 2
                || (replicas > 2 && self.consensus().commits_need_a_transfer()))
                && !self.materialization_missing
                && self.held_offset_frontier() == 0
                && ConsumerKind::ALL
                    .into_iter()
                    .all(|kind| self.durable_consumer_offsets.count(kind) == 0)
        };
        // A mounted donor pins the applied prefix, which can lag the known
        // commit point. A singleton offering op zero must prove that prefix.
        let needs_genesis_proof = if replicas == 1 {
            self.consensus().commit_min() == 0
        } else {
            self.consensus().commit_max() == 0 && self.installed_frontier.is_none()
        };
        if needs_genesis_proof && !empty_group_without_committers() {
            return Err(PartitionTransferUnavailable::NothingCommitted);
        }
        Ok(())
    }

    /// The checksum pass is the expensive part and it runs inside ONE frame
    /// body: the router's tick arm is not polled while another arm's body
    /// awaits, and the yields inside `hash_segment_range` move the reactor,
    /// not this shard's consensus ticks. A cold pass over multi-GiB
    /// retention therefore silences every group on this core for its whole
    /// duration, past `commit_busy_heartbeat_timeout`, on the node that by construction
    /// is the primary of those groups.
    ///
    /// Bounded per round instead. The memo carries partial progress, so a
    /// refusal here is not lost work: the requester re-asks on its flat
    /// transient interval and each round advances the pass by the budget
    /// until the offer completes.
    async fn hash_planned_segments(
        &self,
        planned: &[PlannedSegment],
    ) -> Result<Vec<SegmentArtifactSource>, PartitionTransferUnavailable> {
        let mut budget = OFFER_HASH_BUDGET_PER_ROUND_BYTES;
        let mut segments = Vec::with_capacity(planned.len());
        for planned_segment in planned {
            let checksum = if let Some(checksum) = planned_segment.checksum.get() {
                checksum
            } else {
                let Some(checksum) = self
                    .segment_checksum(
                        planned_segment.start_offset,
                        planned_segment.len,
                        &planned_segment.log_path,
                        &mut budget,
                    )
                    .await?
                else {
                    // CUMULATIVE across rounds, read back off the memo:
                    // per-round figures are constant by construction (a
                    // partial round always spends exactly the budget and
                    // always stops inside one segment), so they render
                    // identically on round 1 and round 30 and an operator
                    // cannot tell a converging pass from a wedged one.
                    // This is the only window onto a multi-round build.
                    let hashed = self.hashed_prefix_len(planned);
                    let total = planned.iter().map(|segment| segment.len).sum::<u64>();
                    return Err(PartitionTransferUnavailable::OfferBuildInProgress {
                        hashed,
                        remaining: total.saturating_sub(hashed),
                    });
                };
                planned_segment.checksum.set(Some(checksum));
                checksum
            };
            segments.push(SegmentArtifactSource {
                entry: consensus::StateArtifact {
                    kind: artifact_kind::SEGMENT_LOG,
                    frontier: planned_segment.start_offset,
                    len: planned_segment.len,
                    checksum,
                },
                log_path: planned_segment.log_path.clone(),
            });
        }
        Ok(segments)
    }

    /// Re-validate the chain under the lock: the plan outlives the rounds
    /// that hash it, so GC could have unlinked a sealed segment or a
    /// replaced file could stand at a planned path. Every stamp would then
    /// describe bytes the offer no longer addresses, so refuse and let the
    /// requester ask again against the chain that exists now.
    async fn check_planned_segments_live(
        &self,
        planned: &[PlannedSegment],
    ) -> Result<(), PartitionTransferUnavailable> {
        if planned.is_empty() {
            return Ok(());
        }
        let write_lock = self.write_lock.clone();
        let _guard = write_lock.lock().await;
        let live: std::collections::HashMap<u64, u64> = self
            .log
            .segments()
            .iter()
            .filter(|segment| segment.location != SegmentLocation::Remote)
            .map(|segment| (segment.start_offset, segment.size.as_bytes_u64()))
            .collect();
        // Append-only within a segment instance, so a live size BELOW the
        // planned one means the file was replaced rather than extended,
        // and a planned segment gone remote lost the file it names.
        let changed = planned.iter().any(|segment| {
            live.get(&segment.start_offset)
                .is_none_or(|live_size| *live_size < segment.len)
        });
        if changed {
            return Err(PartitionTransferUnavailable::SegmentSetChanged);
        }
        Ok(())
    }

    /// The caller guarantees that the segments hold every applied op and none
    /// after it, which makes `commit_min` the op the captured state is at.
    pub(crate) fn capture_transfer_plan(
        &self,
    ) -> Result<TransferPlan, PartitionTransferUnavailable> {
        let mut offsets = self.offsets_wire_snapshot()?;
        if self.peer_log().is_some() {
            // The committed machine snapshot recreates these remote segments.
            // The read-side tail and its store can already reflect a later manifest.
            return Ok(TransferPlan {
                commit_op: self.consensus().commit_min(),
                segments: Vec::new(),
                gaps: Vec::new(),
                checked_anchors: Cell::new(0),
                expected_expiry: None,
                expiry_read: RefCell::default(),
                chain: None,
                offsets,
            });
        }
        let memos = self.segment_checksum_cache.borrow();
        let check = self.stored_front_check.borrow();
        let mut segments = Vec::with_capacity(self.log.segments().len());
        let mut without_log = Vec::new();
        // The receiver takes its remote segments as the front of its log, so
        // only an unbroken run from the front may travel without bytes.
        let mut in_stored_front = true;
        for (segment, storage) in self.log.segments().iter().zip(self.log.storages()) {
            let size = segment.size.as_bytes_u64();
            // A segment whose `.log` left this disk has no bytes to send. One
            // still here travels as its chain record only when the store
            // confirmed it for this build, since the receiver reads it there.
            in_stored_front = in_stored_front
                && (segment.location == SegmentLocation::Remote
                    || self.store_confirmed(segment, check.as_deref()));
            if in_stored_front {
                without_log.push(segment.start_offset);
                continue;
            }
            if size == 0 {
                continue;
            }
            let (log_path, _) = storage.segment_and_index_paths();
            let Some(log_path) = log_path else {
                return Err(PartitionTransferUnavailable::SegmentUnreadable {
                    start_offset: segment.start_offset,
                    source: std::io::Error::other("segment holds bytes but no backing file"),
                });
            };
            segments.push(PlannedSegment {
                start_offset: segment.start_offset,
                len: size,
                log_path,
                checksum: Cell::new(
                    memos
                        .get(&segment.start_offset)
                        .and_then(|memo| memo.checksum_of(size)),
                ),
            });
        }
        self.check_consumer_offsets_loaded()?;
        offsets.reserved_append_offset = if let Some(offset) = self.checkpoint_append_reservation()
        {
            if self.consensus().replica_count() != 1 {
                return Err(PartitionTransferUnavailable::UnprovenAppendReservation { offset });
            }
            Some(
                self.reserved_tail_at(offset)
                    .ok_or(PartitionTransferUnavailable::UnprovenAppendReservation { offset })?,
            )
        } else {
            if self.consensus().replica_count() == 1
                && let Some(tail) = self.log.segments().last()
                && tail.size.as_bytes_u64() == 0
                && tail.start_offset > offsets.next_offset
            {
                return Err(PartitionTransferUnavailable::UnprovenAppendReservation {
                    offset: tail.start_offset,
                });
            }
            None
        };
        let mut chain = self.segment_chain_snapshot(&without_log, offsets.next_offset);
        if offsets
            .reserved_append_offset
            .is_some_and(|reserved| reserved.sealed_start.is_none())
            && let Some(chain) = &mut chain
        {
            chain.records.retain_mut(|record| {
                let ChainRecord::TrimPoint(trim) = record else {
                    return true;
                };
                let Some(last_committed) = offsets.next_offset.checked_sub(1) else {
                    return false;
                };
                *trim = (*trim).min(last_committed);
                true
            });
        }
        Ok(TransferPlan {
            gaps: self.transfer_segment_gaps()?,
            checked_anchors: Cell::new(0),
            expected_expiry: self.planned_local_expiry(&offsets),
            expiry_read: RefCell::default(),
            commit_op: self.consensus().commit_min(),
            segments,
            // The same pass decides which segments send bytes and which the
            // chain marks remote, so the two never name one segment twice.
            chain,
            offsets,
        })
    }

    /// Refuse to offer a tiered partition while the offset file of a
    /// consumer or a consumer group did not load. The offsets of an offer
    /// replace those of the receiver, so it would lose that offset, which
    /// may be valid on every other replica, and as the primary it would
    /// delete objects that a peer still reads for it.
    fn check_consumer_offsets_loaded(&self) -> Result<(), PartitionTransferUnavailable> {
        if self.is_tiered()
            && matches!(
                self.committed_offset_barrier(),
                ConsumerBarrier::Unknown { .. }
            )
        {
            return Err(PartitionTransferUnavailable::ConsumerOffsetUnloaded);
        }
        Ok(())
    }

    fn transfer_segment_gaps(&self) -> Result<Vec<SegmentAnchor>, PartitionTransferUnavailable> {
        // Linked batches and remote seals carry their own gap mark. An ordinary
        // append into a planted segment needs its predecessor's exact bounds.
        let gaps: Vec<_> = self
            .log
            .segments()
            .array_windows()
            .filter_map(|[previous, next]| {
                (next.size.as_bytes_u64() > 0
                    && !next.starts_after_gap
                    && previous.end_offset.checked_add(1)? < next.start_offset)
                    .then_some(SegmentAnchor {
                        planted_start: next.start_offset,
                        sealed_start: previous.start_offset,
                        sealed_end: previous.end_offset,
                    })
            })
            .collect();
        if gaps.len() > CONSUMER_OFFSETS_ENTRIES_MAX as usize {
            return Err(PartitionTransferUnavailable::TooManySegmentAnchors { count: gaps.len() });
        }
        Ok(gaps)
    }

    /// Park before walking the plan while either store pass is in flight.
    fn check_stored_front(&self) -> Result<(), PartitionTransferUnavailable> {
        if let Some(check) = self.stored_front_check.borrow().as_ref() {
            let answer = check.front.borrow();
            let front = answer
                .as_ref()
                .ok_or(PartitionTransferUnavailable::StoreCheckPending)?;
            // Taking the versions starts the final pass. Poll that same pass
            // before cloning paths or walking the live segments again.
            if !front.records.is_empty() && front.versions.is_none() {
                drop(answer);
                return self.recheck_stored_front();
            }
            return Ok(());
        }
        // A peer log travels entirely in its committed manifest.
        if self.peer_log().is_some() {
            return Ok(());
        }
        let on_disk = self.stored_front_on_disk();
        let source = self
            .remote_segments()
            .cloned()
            .zip(self.object_prefix())
            .filter(|_| !on_disk.is_empty());
        let check = StoredFrontCheck::new(source);
        if let Some((remote, prefix)) = check.source.clone() {
            let front = Rc::clone(&check.front);
            let scope = check.scope.token();
            let storage = self.storage();
            self.consensus().message_bus().spawn(async move {
                if let Ok(checked) = scope
                    .run_until_cancelled(remote.check_offer_front(prefix, &on_disk, &storage))
                    .await
                {
                    *front.borrow_mut() = Some(checked);
                }
            });
        }
        let answered = check.answered();
        *self.stored_front_check.borrow_mut() = Some(Box::new(check));
        answered
            .then_some(())
            .ok_or(PartitionTransferUnavailable::StoreCheckPending)
    }

    /// Flush and hashing may outlive the initial scan. Recheck both names
    /// off the shard before omitting the local files from the offer.
    fn recheck_stored_front(&self) -> Result<(), PartitionTransferUnavailable> {
        let check = self.stored_front_check.borrow();
        let Some(check) = check.as_ref() else {
            return Ok(());
        };
        let Some((remote, prefix)) = &check.source else {
            return Ok(());
        };
        let mut answer = check.front.borrow_mut();
        let Some(front) = answer.as_mut() else {
            return Err(PartitionTransferUnavailable::StoreCheckPending);
        };
        let Some(first) = front.records.first() else {
            return Ok(());
        };
        if self
            .remote_segments()
            .is_some_and(|current| Rc::ptr_eq(remote, current))
            && self.object_prefix() == Some(*prefix)
        {
            if let Some(versions) = front.versions.take() {
                let result = Rc::clone(&check.front);
                let scope = check.scope.token();
                let remote = Rc::clone(remote);
                let start = first.start_offset;
                let prefix = *prefix;
                self.consensus().message_bus().spawn(async move {
                    if let Ok(done) = scope
                        .run_until_cancelled(remote.recheck_replacements(prefix, start, versions))
                        .await
                        && let Some(checked) = result.borrow_mut().as_mut()
                    {
                        checked.rechecked = Some(done);
                    }
                });
            }
            let Some(done) = front.rechecked else {
                return Err(PartitionTransferUnavailable::StoreCheckPending);
            };
            if done.is_ok_and(|at| {
                remote.runtime().now().saturating_duration_since(at)
                    < std::time::Duration::from_secs(5)
            }) {
                return Ok(());
            }
        }
        // Changing versions, a timeout, or a new store: re-pin once with all
        // remaining local bytes. A new offer can try a repaired store again.
        front.records.clear();
        self.drop_transfer_plan();
        *self.transfer_plan.borrow_mut() = Some(TransferPlanSlot::Wanted);
        self.notify_io();
        Err(PartitionTransferUnavailable::FlushPending)
    }

    /// The records of the segments of the stored front whose `.log` is still
    /// on this disk, in offset order.
    fn stored_front_on_disk(&self) -> Vec<(SegmentRecord, Option<String>)> {
        self.log
            .segments()
            .iter()
            .zip(self.log.storages())
            .take_while(|(segment, _)| {
                segment.location == SegmentLocation::Remote || self.stores_segment(segment)
            })
            .filter(|(segment, _)| segment.location != SegmentLocation::Remote)
            .filter_map(|(segment, files)| {
                self.sealed_segment_record(segment.start_offset)
                    .map(|record| {
                        (
                            record,
                            files.messages_reader.as_ref().map(|reader| reader.path()),
                        )
                    })
            })
            .collect()
    }

    /// Whether `segment`, still on this disk, may travel as its chain record:
    /// a floor advance matched it, and `check` found it in the store.
    fn store_confirmed(&self, segment: &Segment, check: Option<&StoredFrontCheck>) -> bool {
        self.stores_segment(segment)
            && check.is_some_and(|check| {
                self.sealed_segment_record(segment.start_offset)
                    .is_some_and(|record| check.holds(&record))
            })
    }

    /// Whether a floor advance confirmed that the store took `segment` as this
    /// replica has it: it is sealed, the chain records it and the advance
    /// matched its hash. The object may have left the store since.
    fn stores_segment(&self, segment: &Segment) -> bool {
        segment.sealed
            && self
                .segment_chain
                .as_ref()
                .is_some_and(|chain| chain.evictable(segment.start_offset, segment.end_offset))
    }

    /// Bytes of `planned` already hashed, clamped per segment to the planned
    /// length so a memo carrying an active segment's later growth cannot
    /// report more than this offer will hash.
    fn hashed_prefix_len(&self, planned: &[PlannedSegment]) -> u64 {
        let memos = self.segment_checksum_cache.borrow();
        planned
            .iter()
            .map(|segment| {
                if segment.checksum.get().is_some() {
                    return segment.len;
                }
                match memos.get(&segment.start_offset) {
                    Some(SegmentChecksumMemo::Hashing { hashed_len, .. }) => {
                        (*hashed_len).min(segment.len)
                    }
                    Some(SegmentChecksumMemo::Stamped { .. }) | None => 0,
                }
            })
            .sum()
    }

    /// Move the append's hasher into its file job. A shorter memo belongs to
    /// an offer read and stays available for that read to finish.
    pub(crate) fn take_segment_hasher(&self, chunk_start: u64) -> Option<Box<StateArtifactHasher>> {
        if self.consensus().replica_count() == 1 {
            return None;
        }
        let _: &String = self.partition_dir.as_ref()?;
        let start_offset = self.log.active_segment().start_offset;
        let mut memos = self.segment_checksum_cache.borrow_mut();
        match (chunk_start, memos.remove(&start_offset)) {
            (0, _) => Some(Box::default()),
            (_, Some(SegmentChecksumMemo::Hashing { hashed_len, hasher }))
                if hashed_len == chunk_start =>
            {
                Some(hasher)
            }
            (_, Some(memo @ SegmentChecksumMemo::Hashing { hashed_len, .. }))
                if hashed_len < chunk_start =>
            {
                let _: Option<SegmentChecksumMemo> = memos.insert(start_offset, memo);
                None
            }
            _ => None,
        }
    }

    /// The artifact stamp over the first `size` bytes of a segment file,
    /// extending the memoized hasher rather than re-reading what it already
    /// covered.
    ///
    /// Sealed segments hit the memo outright. The active one pays for its delta
    /// only, which is what keeps a committing primary off a full re-read of the
    /// retained history every round: `commit_op` advances per round, so the
    /// offer cache misses even when nothing else changed.
    ///
    /// `budget` caps the bytes this call may read, charged as it goes. `None`
    /// means the budget ran out first: the memo holds everything hashed so far
    /// and the next call resumes from it.
    ///
    /// # Errors
    /// [`PartitionTransferUnavailable::SegmentUnreadable`] when the file is
    /// unreadable or shorter than `size`.
    async fn segment_checksum(
        &self,
        start_offset: u64,
        size: u64,
        log_path: &str,
        budget: &mut u64,
    ) -> Result<Option<u64>, PartitionTransferUnavailable> {
        // Taken OUT of the map for the read: the hash awaits, and a half-fed
        // hasher left visible could be extended twice by a second build.
        let memo = self
            .segment_checksum_cache
            .borrow_mut()
            .remove(&start_offset);
        let (hashed_len, mut hasher) = match memo {
            // `<=`, so the already-hashed case falls through to the shared tail:
            // `hash_segment_range` returns before opening the file when
            // `from == to`, and the finish + reinsert below is the same work the
            // separate arm did.
            Some(SegmentChecksumMemo::Hashing { hashed_len, hasher }) if hashed_len <= size => {
                (hashed_len, hasher)
            }
            // A stamp holds no hasher to resume, so the read starts at byte 0.
            Some(SegmentChecksumMemo::Stamped { .. }) => (0, Box::default()),
            // Segment bytes are append-only within one segment instance (the
            // failed-index-save path rewinds the writer cursor and returns
            // BEFORE the size increment), and every path that plants a fresh
            // file at an existing base offset clears the whole map, so a
            // shrunk size means the two have drifted.
            shrunk => {
                debug_assert!(
                    shrunk.is_none(),
                    "segment {start_offset} shrank to {size} bytes below its memo"
                );
                (0, Box::default())
            }
        };
        // Clamped to the round's remaining budget, so a single multi-GiB
        // segment is split across rounds rather than being the granularity
        // floor. `finish` does not consume the hasher, so a partial pass is
        // simply a memo nobody stamps yet.
        let target = size.min(hashed_len.saturating_add(*budget));
        let spent = target.saturating_sub(hashed_len);
        // Dropped on failure, not reinserted: the hasher is fed chunk by chunk
        // and a mid-range error leaves it holding bytes `hashed_len` does not
        // account for, so resuming from it would stamp a checksum over a
        // doubly-fed prefix. Losing the partial pass is the cheap side.
        hash_segment_range(
            log_path,
            hashed_len,
            target,
            &mut hasher,
            None,
            self.storage(),
        )
        .await
        .map_err(|source| PartitionTransferUnavailable::SegmentUnreadable {
            start_offset,
            source,
        })?;
        let checksum = (target == size).then(|| hasher.finish());
        let _: Option<SegmentChecksumMemo> = self.segment_checksum_cache.borrow_mut().insert(
            start_offset,
            SegmentChecksumMemo::Hashing {
                hashed_len: target,
                hasher,
            },
        );
        self.stamp_sealed_segment(start_offset);
        *budget = budget.saturating_sub(spent);
        Ok(checksum)
    }

    /// Replace the hasher of a sealed segment with its stamp once the memo
    /// covers every byte. Nothing appends to a sealed segment, so its hasher
    /// can never take another byte, and the stamp is 16 bytes where the
    /// hasher is hundreds in two heap blocks.
    pub(crate) fn stamp_sealed_segment(&self, start_offset: u64) {
        let segments = self.log.segments();
        let Ok(position) =
            segments.binary_search_by_key(&start_offset, |segment| segment.start_offset)
        else {
            return;
        };
        let segment = &segments[position];
        let len = segment.size.as_bytes_u64();
        let mut memos = self.segment_checksum_cache.borrow_mut();
        if segment.sealed
            && let Some(memo) = memos.get_mut(&start_offset)
            && let Some(checksum) = memo.checksum_of(len)
        {
            *memo = SegmentChecksumMemo::Stamped { len, checksum };
        }
    }

    /// Whether the segment at `start_offset` still holds its bytes in a
    /// local `.log`, as an offer of it needs. A removal of leading segments
    /// or a move to the object store ends that.
    #[must_use]
    pub fn holds_segment_log(&self, start_offset: u64) -> bool {
        let segments = self.log.segments();
        // Local expiry unlinks the front log before its directory sync, and
        // the front stays listed until the whole cleanup is accepted.
        if self.local_expiry_pending()
            && segments
                .first()
                .is_some_and(|front| front.start_offset == start_offset)
        {
            return false;
        }
        segments
            .binary_search_by_key(&start_offset, |segment| segment.start_offset)
            .is_ok_and(|index| segments[index].location != SegmentLocation::Remote)
    }

    /// Release the cached offer once no requester holds one (the shard's
    /// offer-expiry sweep), and the plan and the store check of a build in
    /// progress with it: they name segments that retention may be about to
    /// unlink, and the store's answer ages.
    pub fn clear_state_transfer_offer_cache(&self) {
        let _: Option<Rc<PartitionStateTransferOffer>> =
            self.transfer_offer_cache.borrow_mut().take();
        self.drop_transfer_plan();
        drop(self.stored_front_check.borrow_mut().take());
    }

    fn validate_consumer_offset_transfer_counts(&self) -> Result<(), PartitionTransferUnavailable> {
        for kind in ConsumerKind::ALL {
            let count = self.durable_consumer_offsets.count(kind);
            if let Err(error) = validate_consumer_offset_transfer_count(
                kind,
                count,
                CONSUMER_OFFSETS_ENTRIES_MAX as usize,
            ) {
                tracing::error!(
                    target: "iggy.partitions.diag",
                    plane = "partitions",
                    namespace_raw = self.consensus().group(),
                    ?kind,
                    count,
                    max = CONSUMER_OFFSETS_ENTRIES_MAX,
                    "consumer offset state exceeds the transfer ceiling"
                );
                return Err(error);
            }
        }
        Ok(())
    }

    /// Snapshot committed durable offsets only. Eager auto-commit progress and
    /// follower-local cursor entries stay in the live maps until a replicated
    /// store commits them, so neither can be promoted by state transfer.
    pub(crate) fn offsets_wire_snapshot(
        &self,
    ) -> Result<ConsumerOffsetsWire, PartitionTransferUnavailable> {
        self.validate_consumer_offset_transfer_counts()?;
        let consumer_map = self.consumer_offsets.borrow();
        let consumers = self.snapshot_offset_kind(ConsumerKind::Consumer, |id| {
            consumer_map.contains_key(&(id as usize))
        })?;
        let group_map = self.consumer_group_offsets.borrow();
        let groups = self.snapshot_offset_kind(ConsumerKind::ConsumerGroup, |id| {
            group_map.contains_key(&ConsumerGroupId(id as usize))
        })?;
        // Durable state is the only store of external offsets, so no live map can disagree.
        let external_groups = self.snapshot_offset_kind(ConsumerKind::ExternalGroup, |_| true)?;
        let next_offset = self.snapshot_message_frontier();
        let dedup = self.dedup().watermarks_sorted();
        let commit_op = self.consensus().commit_min();
        let prepare_checksum = self.committed_prepare_checksum(commit_op);
        let checkpoint_prepare = self
            .log
            .journal()
            .inner
            .repair_entry(commit_op)
            .map_or_else(Vec::new, |prepare| prepare.as_slice().to_vec());
        if self.persistence.is_some()
            && (prepare_checksum.is_none()
                || (self.consensus().replica_count() > 1
                    && commit_op > 0
                    && checkpoint_prepare.is_empty()))
        {
            return Err(PartitionTransferUnavailable::MissingPrepareChecksum { op: commit_op });
        }
        Ok(ConsumerOffsetsWire {
            required_metadata_frontier: self.required_metadata_frontier,
            dedup_capacity: if self.dedup().capacity_committed() {
                self.dedup().capacity()
            } else {
                0
            },
            checkpoint_prepare,
            prepare_checksum,
            next_offset,
            reserved_append_offset: None,
            emptied_at: self.durable_consumer_offsets.emptied_at(),
            consumers,
            groups,
            external_groups,
            link_generations: self.durable_consumer_offsets.link_generations(),
            dedup,
            owners: self.consumer_group_owners.values().copied().collect(),
            history_transition: self.history_transition,
            owner_retirement: self.owner_retirement.clone(),
            retirement_paid_through: self.retirement_paid_through,
            producers: self.producer_entries(),
            machines: self
                .machines_snapshot_at(commit_op)
                .map_err(PartitionTransferUnavailable::StateMachines)?,
        })
    }

    pub(super) fn committed_prepare_checksum(&self, commit_op: u64) -> Option<u128> {
        if commit_op == 0 {
            Some(0)
        } else {
            self.log
                .journal()
                .inner
                .repair_header(commit_op)
                .map(|header| header.checksum)
                .or_else(|| {
                    self.persistence
                        .as_ref()
                        .and_then(|persistence| persistence.checksum(commit_op))
                })
                .or_else(|| {
                    (self.consensus().sequencer().current_sequence() == commit_op)
                        .then(|| self.consensus().last_prepare_checksum())
                })
        }
    }

    fn snapshot_offset_kind(
        &self,
        kind: ConsumerKind,
        map_contains: impl Fn(u32) -> bool,
    ) -> Result<Vec<(u32, u64)>, PartitionTransferUnavailable> {
        self.durable_consumer_offsets.with_entries(kind, |entries| {
            let mut snapshot = Vec::with_capacity(entries.len());
            for (&consumer_id, state) in entries {
                if !map_contains(consumer_id) {
                    return Err(
                        PartitionTransferUnavailable::ConsumerOffsetStateInconsistent {
                            kind,
                            consumer_id,
                        },
                    );
                }
                snapshot.push((consumer_id, state.committed_offset));
            }
            snapshot.sort_unstable_by_key(|(id, _)| *id);
            Ok(snapshot)
        })
    }

    #[cfg(test)]
    pub(crate) fn offsets_wire_snapshot_for_test(
        &self,
    ) -> Result<Vec<(u32, u64)>, PartitionTransferUnavailable> {
        self.offsets_wire_snapshot().map(|wire| wire.consumers)
    }
}

impl RemoteSegments {
    async fn check_offer_front(
        &self,
        prefix: ObjectPrefix,
        segments: &[(SegmentRecord, Option<String>)],
        storage: &WalStorage,
    ) -> StoredFront {
        // Yield between batches so a long stored front cannot stall the shard.
        const BATCH: usize = 64;
        let mut versions = Vec::new();
        for batch in segments.chunks(BATCH) {
            let checked = self.stored_front(prefix, batch, storage).await;
            let complete = checked.len() == batch.len();
            versions.extend(checked);
            if !complete {
                break;
            }
            if versions.len() < segments.len() {
                yield_between_chunks().await;
            }
        }
        let records = segments[..versions.len()]
            .iter()
            .map(|(record, _)| *record)
            .collect();
        StoredFront {
            records,
            versions: Some(versions),
            rechecked: None,
        }
    }
}
