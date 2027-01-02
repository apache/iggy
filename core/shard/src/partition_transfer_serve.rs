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
    ChunkReply, IggyShard, PARKED_TRANSFER_REQUEST_WAIT_DIVISOR, ParkedTransferRequest,
    SEGMENT_SIZE_OVERSHOOT_BYTES, ServedOffer, ServedStateTransfer, TransferDescriptor,
    serving_progress,
};
use crate::metadata_transfer::TransferTargetReply;
use crate::served_reads::{LandedRead, ServedReadKey};
use crate::shards_table::ShardsTable;
use bytes::Bytes;
use consensus::VsrConsensus;
use consensus::{PartitionsHandle, ReplicaSet};
use iggy_binary_protocol::{
    Command, ConsensusHeader, RequestStateChunkHeader, RequestStateTransferHeader, StateChunkHeader,
};
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use partitions::WalStorage;
use partitions::state_transfer::{PartitionStateTransferOffer, SegmentLoadError, TransferPeer};
use partitions::{IggyPartition, PartitionsConfig};
use server_common::sharding::{IggyNamespace, PartitionLocation};
use server_common::{Message, MessageBag};
use std::rc::Rc;

/// What one pass of `serve_partition_chunk` decided inside the offers borrow.
enum ChunkAttempt {
    Reply(Option<ChunkReply>),
    Load {
        log_path: String,
        entry: consensus::StateArtifact,
    },
    /// The offer names a segment that the partition no longer holds.
    Removed {
        log_path: String,
    },
}

/// The identity and progress of the serving replica, read once per chunk
/// request, before the first pass.
struct ChunkServing {
    cluster: u128,
    self_id: u8,
    members: ReplicaSet,
    view: u32,
    commit_max: u64,
}

impl<B, MJ, S, M, T, SB> IggyShard<B, MJ, S, M, T, SB>
where
    B: MessageBus,
    SB: SuperblockStore,
{
    /// Whether this shard may build a partition offer for `namespace` without
    /// pushing the served-payload working set past its byte budget.
    ///
    /// Counts DISTINCT groups rather than requesters: the payload cache is
    /// content-addressed, so every requester pulling one group's offer shares
    /// one resident copy, and it is the group count that decides how many
    /// segments must be resident at once. A group already being served always
    /// passes, so admission cannot revoke a transfer midway.
    ///
    /// BOTH inputs are the configured ones. Dividing by the compile-time
    /// segment ceiling instead of the deployed the topic's `segment_size` would make
    /// the numerator the only thing an operator controls: on a 64 MiB-segment
    /// deployment the same budget holds sixteen times as many payloads as a cap
    /// derived from the 1 GiB ceiling would admit, and rejoins serialise for no
    /// reason.
    ///
    /// The divisor is the size a SEALED segment actually reaches, not the
    /// configured target: rotation fires after the append that crosses it, so a
    /// sealed segment runs up to one maximum batch past `segment.size`. Dividing
    /// by the bare target says two payloads fit a two-target budget when they do
    /// not, and `ServedSegmentCache::insert` then evicts one per chunk -- the
    /// thrash this cap exists to prevent, reintroduced through the arithmetic.
    ///
    /// That size is `partition_artifact_len_max`, which the config validator
    /// floors at `segment.size` plus the CONFIGURED `message_bus.max_message_size`.
    /// The compile-time [`SEGMENT_SIZE_OVERSHOOT_BYTES`] only tracks the shipped
    /// bus cap, so using it would restore the same thrash on any deployment that
    /// raised that knob: the sealed segment grows with the bus cap while the
    /// divisor would not. It is kept as a floor for the case where an operator
    /// sets the artifact ceiling below what a segment can reach.
    ///
    /// At least one is always admitted, since refusing every rejoin is worse
    /// than re-reading for a single one; the quotient rather than the divisor
    /// carries that clamp, so a zero segment size fails CLOSED at one slot
    /// instead of disabling admission control.
    pub(super) fn partition_transfer_admission_cap(&self) -> usize {
        let segment_size = self.plane.partitions().config().segment_size.as_bytes_u64();
        let resident_len = self
            .partition_artifact_len_max
            .get()
            .max(segment_size.saturating_add(SEGMENT_SIZE_OVERSHOOT_BYTES));
        let slots = self
            .served_segment_cache_bytes_max
            .get()
            .checked_div(resident_len)
            .unwrap_or(1);
        usize::try_from(slots).unwrap_or(usize::MAX).max(1)
    }

    /// Admit a served transfer of `namespace`, or queue the group for a free
    /// slot. A group with a build under way or an offer still being pulled
    /// holds a slot, and its requesters share it. A fully served offer holds
    /// none: nothing pulls its payload any more, so the cache evicts it ahead
    /// of the payloads that live pulls keep using. Free slots go to refused
    /// groups in the order of their first refusal. If none claims a free slot
    /// for a full offer lifetime, the next queued group to retry can take it.
    pub(super) fn admit_partition_transfer(&self, namespace: u64) -> bool {
        let builds = self.partition_offer_builds.borrow();
        let offers = self.state_transfer_offers.borrow();
        // Builds count too. A multi-round checksum pass holds no offer yet, so
        // counting only completed offers admitted every requester's whole
        // in-flight set at once and let each run its own pass: the frame bodies
        // stay bounded, but the pump carries N budgets per round-cycle and
        // every other frame, produce included, queues behind them.
        let mut holders: Vec<u64> = offers
            .iter()
            .filter(|(_, served)| {
                !served.fully_served && matches!(served.offer, ServedOffer::Partition(_))
            })
            .map(|((offer_namespace, _), _)| *offer_namespace)
            .chain(builds.keys().copied())
            .collect();
        if holders.contains(&namespace) {
            return true;
        }
        holders.sort_unstable();
        holders.dedup();
        let free = self
            .partition_transfer_admission_cap()
            .saturating_sub(holders.len());
        let mut waiters = self.partition_transfer_waiters.borrow_mut();
        let queued = waiters.iter().position(|(waiter, _)| *waiter == namespace);
        // A faster receiver can rotate through groups just as each reaches
        // the front. Bound the idle time on the donor's own clock.
        let deadline = &self.partition_transfer_claim_deadline;
        if free == 0 {
            deadline.set(None);
        } else if queued.unwrap_or(waiters.len()) < free
            || (queued.is_some() && deadline.get().is_some_and(|tick| self.ticks() >= tick))
        {
            deadline.set(None);
            if let Some(position) = queued {
                let _: (u64, u32) = waiters.remove(position);
            }
            return true;
        } else if deadline.get().is_none() {
            let window = u64::from(self.transfer_offer_expiry_ticks());
            deadline.set(Some(self.ticks().saturating_add(window)));
        }
        match queued {
            Some(position) => waiters[position].1 = 0,
            None => waiters.push((namespace, 0)),
        }
        false
    }

    /// Forget the offer of `group` that `requester` holds, when it asks again
    /// under another `nonce` before it pulled a chunk of it, and return the
    /// nonce of that offer. Such an offer holds no payload. A requester that
    /// cannot stage its copy, for lack of disk space, asks again every retry
    /// interval, and counted as a holder its offer would keep the slot from
    /// every group queued for one.
    pub(super) fn drop_unpulled_partition_offer(
        &self,
        group: u64,
        requester: TransferPeer,
        nonce: u128,
    ) -> Option<u128> {
        let mut offers = self.state_transfer_offers.borrow_mut();
        let discarded = offers
            .get(&(group, requester))
            .filter(|served| {
                served.nonce != nonce
                    && !served.pulled
                    && matches!(served.offer, ServedOffer::Partition(_))
            })
            .map(|served| served.nonce);
        if discarded.is_some() {
            let _: Option<ServedStateTransfer> = offers.remove(&(group, requester));
        }
        discarded
    }

    /// Serve one partition `RequestStateTransfer`: build (or re-serve) this
    /// group's offer and answer with the descriptor.
    pub(super) async fn on_partition_request_state_transfer(
        &self,
        msg: &Message<RequestStateTransferHeader>,
        requester: TransferPeer,
    ) where
        B: MessageBus,
    {
        self.serve_partition_transfer_request(*msg.header(), requester, None)
            .await;
    }

    /// Answer the parked partition transfer requests: with the offer once the
    /// plan is pinned, or with a refusal once a request waited its bound.
    ///
    /// A tick starts at most one offer build, because a build reads and hashes
    /// up to a whole round budget, and the ticks and heartbeats of every group
    /// on this shard wait for the tick to end. The other pinned requests stay
    /// parked, and their wait keeps counting.
    ///
    /// The bound refuses only a request that still waits for its pin, so a
    /// pinned request builds on a later tick even past its bound. It is late
    /// by at most one tick per other pinned request. Admission holds the
    /// parked requests to its cap times the requesters of a group, 2 x 2 for 3
    /// replicas at the defaults, so the answer still arrives inside the half
    /// retry interval that the bound leaves before the requester re-sends.
    /// With a larger cap, a request can miss that window, and its re-send then
    /// builds the offer in its own frame.
    pub(super) async fn serve_parked_partition_transfer_requests(&self)
    where
        B: MessageBus,
    {
        let parked = std::mem::take(&mut *self.parked_partition_transfer_requests.borrow_mut());
        let mut build_started = false;
        for (key, mut request) in parked {
            request.waited_ticks += 1;
            let builds = self
                .plane
                .partitions()
                .get_by_ns(&IggyNamespace::from_raw(key.0))
                .is_some_and(IggyPartition::transfer_plan_pinned);
            if builds && build_started {
                let _: Option<ParkedTransferRequest> = self
                    .parked_partition_transfer_requests
                    .borrow_mut()
                    .insert(key, request);
                continue;
            }
            build_started |= builds;
            self.serve_partition_transfer_request(
                request.header,
                request.requester,
                Some(request.waited_ticks),
            )
            .await;
        }
    }

    /// `parked_wait` holds the ticks that a parked request waited when the
    /// tick answers it, and `None` for a request from the wire.
    pub(super) async fn serve_partition_transfer_request(
        &self,
        header: RequestStateTransferHeader,
        requester: TransferPeer,
        parked_wait: Option<u32>,
    ) where
        B: MessageBus,
    {
        let partitions = self.plane.partitions();
        let namespace = IggyNamespace::from_raw(header.group);
        let Some(partition) = partitions.get_mut_by_ns(&namespace) else {
            return;
        };
        if !self.partition_incarnation_matches(
            partition,
            header.partition_incarnation,
            Command::RequestStateTransfer,
        ) {
            return;
        }
        // Before anything keyed by the requester: an unvalidated id makes the
        // offer map 256 entries per served group, each pinning an offer for its
        // full expiry.
        if !self.transfer_requester_is_known(
            partition.consensus(),
            header.configuration_epoch,
            requester,
            "RequestStateTransfer",
        ) {
            return;
        }
        // Only a request that passed the gates replaces a parked one. A re-send
        // keeps the wait that its nonce already spent parked, so re-sends
        // cannot hold the build slot past the bound.
        let waited_ticks = parked_wait.unwrap_or_else(|| {
            if let TransferPeer::Learner(node) = requester {
                self.invalidate_staged_learner(namespace, partition, node);
            }
            self.parked_partition_transfer_requests
                .borrow_mut()
                .remove(&(header.group, requester))
                .filter(|parked| parked.header.nonce == header.nonce)
                .map_or(0, |parked| parked.waited_ticks)
        });
        let cluster = partition.consensus().cluster();
        let self_id = partition.consensus().replica();
        // First-wins per (requester, nonce), exactly as the metadata arm: a
        // stall retry reuses the nonce, and rebuilding under it could hand
        // the receiver chunks from a different offer than the manifest it
        // accepted. Re-answering with the SAME offer keeps the retry
        // idempotent.
        let cached = self
            .state_transfer_offers
            .borrow_mut()
            .get_mut(&(header.group, requester))
            .filter(|served| served.nonce == header.nonce)
            .and_then(|served| {
                let ServedOffer::Partition(offer) = &served.offer else {
                    return None;
                };
                served.idle_ticks = 0;
                Some(Rc::clone(offer))
            });
        let (admitted, tail_available) =
            self.admit_partition_transfer_request(partition, &header, requester, cached.is_some());

        // One resolve, one send: the three outcomes differ only in the
        // descriptor they produce, and duplicating the send made it possible for
        // them to drift on the progress they advertise.
        let offer = match cached {
            _ if !tail_available => {
                if !admitted {
                    tracing::info!(
                        target: "shard",
                        shard = self.id,
                        namespace_raw = header.group,
                        requester = header.replica,
                        "already serving as many partition transfers as the served-payload \
                         budget holds; refusing until a free slot reaches this group"
                    );
                }
                self.refuse_partition_transfer_request(
                    partition, &header, requester, cluster, self_id, true,
                )
                .await;
                return;
            }
            Some(offer) => {
                tracing::debug!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = header.group,
                    requester = header.replica,
                    "re-answering a partition state transfer request from the offer \
                     already served"
                );
                Some(offer)
            }
            None => {
                self.build_partition_offer(
                    partition,
                    partitions.config(),
                    header,
                    requester,
                    waited_ticks,
                    self_id,
                )
                .await
            }
        };
        let Some(offer) = offer else {
            return;
        };
        self.answer_partition_transfer_request(
            partition, &header, requester, cluster, self_id, &offer,
        )
        .await;
    }

    /// Admit the request of `requester` and lease the repair tail for its
    /// offer, and return whether it was admitted and the tail leased. The
    /// unpulled offer of another nonce goes first, so it holds no slot. Its
    /// lease pins a tail that no pull follows now, so that lease goes too. A
    /// request that is refused, or waits out a view change, takes no lease
    /// that would replace it.
    fn admit_partition_transfer_request(
        &self,
        partition: &IggyPartition<B, SB>,
        header: &RequestStateTransferHeader,
        requester: TransferPeer,
        cached: bool,
    ) -> (bool, bool)
    where
        B: MessageBus,
    {
        let discarded = self.drop_unpulled_partition_offer(header.group, requester, header.nonce);
        let serves_transfer = partition.serves_state_transfer();
        let admitted = cached || !serves_transfer || self.admit_partition_transfer(header.group);
        let leased = !serves_transfer
            || (admitted && partition.retain_transfer_tail(requester, header.nonce, self.ticks()));
        // A lease under the new nonce already replaced the discarded one, and
        // the release then matches no nonce.
        if let Some(discarded) = discarded {
            partition.release_transfer_tail(requester, discarded);
        }
        (admitted, leased)
    }

    /// Build a fresh offer of the partition and cache it for the chunk pulls
    /// of `requester`. Returns `None` when the request was parked for the tick,
    /// or refused.
    async fn build_partition_offer(
        &self,
        partition: &mut IggyPartition<B, SB>,
        config: &PartitionsConfig,
        header: RequestStateTransferHeader,
        requester: TransferPeer,
        waited_ticks: u32,
        self_id: u8,
    ) -> Option<Rc<PartitionStateTransferOffer>>
    where
        B: MessageBus,
    {
        // Claim the admission slot for the whole build, not just for a
        // completed offer: the checksum pass runs over several rounds
        // and holds nothing in the offers map meanwhile.
        let _: Option<u32> = self
            .partition_offer_builds
            .borrow_mut()
            .insert(header.group, 0);
        let built = partition
            .state_transfer_offer(config)
            .await
            .and_then(|offer| {
                if partition.transfer_tail_available(requester, header.nonce, offer.commit_op) {
                    Ok(offer)
                } else {
                    partition.clear_state_transfer_offer_cache();
                    Err(partitions::state_transfer::PartitionTransferUnavailable::RepairTailExpired)
                }
            });
        match built {
            Ok(offer) => {
                let _: Option<u32> = self
                    .partition_offer_builds
                    .borrow_mut()
                    .remove(&header.group);
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = header.group,
                    requester = header.replica,
                    commit_op = offer.commit_op,
                    artifacts = offer.artifact_count(),
                    total_len = offer.total_len(),
                    "serving partition state transfer"
                );
                let _: Option<ServedStateTransfer> =
                    self.state_transfer_offers.borrow_mut().insert(
                        (header.group, requester),
                        ServedStateTransfer {
                            nonce: header.nonce,
                            offer: ServedOffer::Partition(Rc::clone(&offer)),
                            view: partition.consensus().view(),
                            idle_ticks: 0,
                            fully_served: false,
                            pulled: false,
                        },
                    );
                Some(offer)
            }
            // Only the plan pin, its anchors or the store's answer is missing, and
            // each comes soon. The build slot stays claimed, as for any
            // resumable refusal, and the tick answers the request.
            Err(
                partitions::state_transfer::PartitionTransferUnavailable::FlushPending
                | partitions::state_transfer::PartitionTransferUnavailable::AnchorCheckPending
                | partitions::state_transfer::PartitionTransferUnavailable::StoreCheckPending,
            ) if waited_ticks
                < self.repair_retry_ticks.get() / PARKED_TRANSFER_REQUEST_WAIT_DIVISOR =>
            {
                let _: Option<ParkedTransferRequest> =
                    self.parked_partition_transfer_requests.borrow_mut().insert(
                        (header.group, requester),
                        ParkedTransferRequest {
                            header,
                            requester,
                            waited_ticks,
                        },
                    );
                None
            }
            Err(reason) => {
                // The ACTUAL reason: "not the caught-up primary" is routine
                // (the requester re-targets), an unreadable segment is an
                // operator-visible fault on THIS node. The requester cannot
                // see the reason, only whether it was transient, which is
                // what keeps a routine refusal from charging its failure
                // count.
                //
                // The slot survives ONLY a round the build resumes from (a
                // pending flush or a spent hash budget); every other
                // refusal abandons the build and must not keep the group
                // admitted. Nothing pulls after such a refusal either, so the
                // lease of the request goes too, or it would keep later
                // writes in repair memory until it expires.
                if !reason.resumable() {
                    let _: Option<u32> = self
                        .partition_offer_builds
                        .borrow_mut()
                        .remove(&header.group);
                    partition.release_transfer_tail(requester, header.nonce);
                }
                let transient = reason.transient();
                #[cfg(feature = "simulator")]
                if let Some(history) = self.transfer_history.get() {
                    history.refused(partition.consensus(), requester, header.nonce, &reason);
                }
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = header.group,
                    requester = header.replica,
                    transient,
                    %reason,
                    "cannot serve partition state transfer; requester falls back"
                );
                self.refuse_partition_transfer_request(
                    partition,
                    &header,
                    requester,
                    partition.consensus().cluster(),
                    self_id,
                    transient,
                )
                .await;
                None
            }
        }
    }

    /// Answer `requester` with a descriptor that carries no offer, only the
    /// progress of this replica. A `transient` refusal does not charge the
    /// failure count of the requester.
    ///
    /// The offer cache goes too once no served offer and no build holds the
    /// group. The expiry sweep releases it only for an entry that ages out,
    /// and a request under a new nonce can remove the last entry first.
    async fn refuse_partition_transfer_request(
        &self,
        partition: &IggyPartition<B, SB>,
        header: &RequestStateTransferHeader,
        requester: TransferPeer,
        cluster: u128,
        self_id: u8,
        transient: bool,
    ) where
        B: MessageBus,
    {
        let served = self
            .state_transfer_offers
            .borrow()
            .keys()
            .any(|(group, _)| *group == header.group);
        if !served
            && !self
                .partition_offer_builds
                .borrow()
                .contains_key(&header.group)
        {
            partition.clear_state_transfer_offer_cache();
        }
        let (view, commit_max) = serving_progress(partition);
        let _: bool = self
            .send_state_transfer_target(
                TransferTargetReply {
                    cluster,
                    self_id,
                    members: partition.consensus().members(),
                    target: requester,
                    nonce: header.nonce,
                    namespace: header.group,
                    partition_incarnation: partition.created_revision(),
                    configuration_epoch: partition.consensus().configuration_epoch(),
                },
                TransferDescriptor::unavailable(transient, view, commit_max),
            )
            .await;
    }

    /// Answer `requester` with the descriptor of `offer`. When it does not go
    /// out as an offer, drop the served entry, the kept tail and the offer
    /// cache, since nothing will pull it.
    async fn answer_partition_transfer_request(
        &self,
        partition: &IggyPartition<B, SB>,
        header: &RequestStateTransferHeader,
        requester: TransferPeer,
        cluster: u128,
        self_id: u8,
        offer: &PartitionStateTransferOffer,
    ) where
        B: MessageBus,
    {
        // Sampled AFTER any build: that build force-flushes and hashes a
        // budgeted slice of the un-memoized segments (a first multi-GiB serve
        // spans several rounds before an offer exists) while reading
        // `commit_op` post-flush, so a pre-build sample could advertise a
        // `commit_max` below the descriptor's own `commit_op` -- which only
        // makes the receiver's gate refuse, and refusals feed a backoff.
        let (view, commit_max) = serving_progress(partition);
        // The descriptor that first went out under the nonce can be lost, and
        // this replica can be in a later view when the requester asks again.
        let view = self
            .state_transfer_offers
            .borrow()
            .get(&(header.group, requester))
            .filter(|served| served.nonce == header.nonce)
            .map_or(view, |served| served.view);
        let offered = self
            .send_state_transfer_target(
                TransferTargetReply {
                    cluster,
                    self_id,
                    members: partition.consensus().members(),
                    target: requester,
                    nonce: header.nonce,
                    namespace: header.group,
                    partition_incarnation: partition.created_revision(),
                    configuration_epoch: partition.consensus().configuration_epoch(),
                },
                TransferDescriptor::available(&offer.manifest(), offer.commit_op, view, commit_max),
            )
            .await;
        if !offered {
            // Nothing pulls an offer that went out as a refusal. Its entry
            // would hold an admission slot for as long as the requester asks,
            // its lease would keep later writes in repair memory until it
            // expires, and the sweep releases the offer cache of a partition
            // only for an entry that aged out.
            let _: Option<ServedStateTransfer> = self
                .state_transfer_offers
                .borrow_mut()
                .remove(&(header.group, requester));
            partition.release_transfer_tail(requester, header.nonce);
            partition.clear_state_transfer_offer_cache();
        }
    }

    pub(super) async fn on_partition_request_state_chunk(
        &self,
        msg: &Message<RequestStateChunkHeader>,
        requester: TransferPeer,
    ) where
        B: MessageBus,
    {
        self.serve_partition_chunk(*msg.header(), requester, None)
            .await;
    }

    /// Serve one partition chunk. Segment payloads are loaded from disk on
    /// demand into the shard-wide [`ServedSegmentCache`](crate::ServedSegmentCache)
    /// (content-addressed, so simultaneous rejoiners share one resident copy); a load or
    /// re-verification failure (GC unlinked the file, bytes changed) evicts
    /// the offer and tells the requester to restart with a fresh one --
    /// which then reflects the current segment set, so the retry converges.
    ///
    /// A detached read loads the segment bytes, and the pump serves the
    /// request again with them in `loaded`, beside the artifact they came from.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a load is at most `chunk_len_max` bytes, and `chunk_len_max` is a `usize`"
    )]
    pub(super) async fn serve_partition_chunk(
        &self,
        header: RequestStateChunkHeader,
        requester: TransferPeer,
        mut loaded: Option<(
            consensus::StateArtifact,
            Result<Vec<u8>, partitions::state_transfer::SegmentLoadError>,
        )>,
    ) where
        B: MessageBus,
    {
        // TODO: Move partition offer hashing off the pump, so it cannot stall
        // consensus ticks.
        // Pass 1 inside the borrow decides; a segment artifact that is not
        // resident exits with its path and a detached read loads it (a
        // RefCell borrow must not be held across an await), then pass 2 of
        // the serve that gets the bytes stores and serves them.
        let read_key = ServedReadKey::Chunk {
            group: header.group,
            requester,
        };
        if loaded.is_none() && self.served_reads.reading(read_key) {
            return;
        }
        let planes = self.plane.inner();
        let Some(partition) = planes.1.0.get_by_ns(&IggyNamespace::from_raw(header.group)) else {
            return;
        };
        if !self.partition_incarnation_matches(
            partition,
            header.partition_incarnation,
            Command::RequestStateChunk,
        ) {
            return;
        }
        if !self.transfer_requester_is_known(
            partition.consensus(),
            header.configuration_epoch,
            requester,
            "RequestStateChunk",
        ) {
            return;
        }
        let serving = ChunkServing {
            cluster: partition.consensus().cluster(),
            self_id: partition.consensus().replica(),
            members: partition.consensus().members(),
            view: partition.consensus().view(),
            commit_max: partition.consensus().commit_max(),
        };
        let chunk_len_max = self.state_chunk_len_max();
        let mut loaded_chunk = None;
        let reply = loop {
            let attempt = self.partition_chunk_attempt(
                partition,
                &header,
                requester,
                &serving,
                chunk_len_max,
                loaded_chunk.as_deref(),
            );
            let (log_path, reason) = match attempt {
                ChunkAttempt::Reply(reply) => break reply,
                ChunkAttempt::Removed { log_path } => (log_path, SegmentLoadError::removed()),
                ChunkAttempt::Load { log_path, entry } => {
                    // A whole-segment read can outlive the requester's retry
                    // budget. Cache only artifacts that fit one chunk; the
                    // receiver verifies larger artifacts before install.
                    let cache_whole = header.offset == 0 && entry.len <= chunk_len_max as u64;
                    // The offer can change while a read runs. Bytes of another
                    // artifact must never serve, or fill the cache for, this one.
                    let Some(load) = loaded
                        .take()
                        .and_then(|(artifact, load)| (artifact == entry).then_some(load))
                    else {
                        let len = u64::from(header.len)
                            .min(chunk_len_max as u64)
                            .min(entry.len - header.offset)
                            as usize;
                        self.served_reads.start(
                            &self.bus,
                            read_key,
                            read_partition_chunk(
                                header,
                                requester,
                                log_path,
                                entry,
                                cache_whole,
                                len,
                                partition.storage(),
                            ),
                        );
                        return;
                    };
                    // A removal can run while the read does, and the bytes of
                    // a removed segment must not fill the cache that later
                    // chunks of the offer read first.
                    let removed = !partition.holds_segment_log(entry.frontier);
                    match load {
                        Ok(_) if removed => (log_path, SegmentLoadError::removed()),
                        Ok(bytes) => {
                            if cache_whole {
                                self.served_segment_cache.borrow_mut().insert(
                                    header.group,
                                    entry.checksum,
                                    Bytes::from(bytes),
                                    self.served_segment_cache_bytes_max.get(),
                                );
                            } else {
                                loaded_chunk = Some(bytes);
                            }
                            continue;
                        }
                        Err(reason) => (log_path, reason),
                    }
                }
            };
            let transient =
                self.evict_partition_chunk_offer(partition, &header, requester, &log_path, &reason);
            break Some(ChunkReply::Unavailable { transient });
        };
        self.send_partition_chunk_reply(partition, &header, requester, &serving, reply)
            .await;
    }

    /// One pass of `serve_partition_chunk` inside the offers borrow: build the
    /// chunk frame, or name the segment that must be loaded first. `loaded_chunk`
    /// holds the bytes a detached read loaded at the requested offset.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a 64-bit `usize` holds every `u64` offset on the 64-bit targets the server builds \
                  for, and a chunk frame is one header and at most `STATE_CHUNK_LEN` (256 KiB) of \
                  payload"
    )]
    fn partition_chunk_attempt(
        &self,
        partition: &IggyPartition<B, SB>,
        header: &RequestStateChunkHeader,
        requester: TransferPeer,
        serving: &ChunkServing,
        chunk_len_max: usize,
        loaded_chunk: Option<&[u8]>,
    ) -> ChunkAttempt {
        let mut offers = self.state_transfer_offers.borrow_mut();
        let served = offers
            .get_mut(&(header.group, requester))
            .filter(|served| served.nonce == header.nonce);
        let Some(served) = served else {
            return ChunkAttempt::Reply(Some(ChunkReply::Unavailable { transient: true }));
        };
        if !partition.touch_transfer_tail(requester, header.nonce, self.ticks()) {
            return ChunkAttempt::Reply(Some(ChunkReply::Unavailable { transient: true }));
        }
        let ServedOffer::Partition(offer) = &served.offer else {
            return ChunkAttempt::Reply(Some(ChunkReply::Unavailable { transient: true }));
        };
        let last_artifact = offer.artifact_count().saturating_sub(1);
        let artifact = header.artifact as usize;
        // Keeps a segment payload alive past the cache borrow below.
        let segment_payload: Bytes;
        let (artifact_bytes, start): (&[u8], usize) = match offer.artifact_at(artifact) {
            Some(
                partitions::state_transfer::PartitionArtifactSource::Offsets(bytes)
                | partitions::state_transfer::PartitionArtifactSource::Chain(bytes),
            ) => (bytes, header.offset as usize),
            Some(partitions::state_transfer::PartitionArtifactSource::Segment(source)) => {
                if header.offset >= source.entry.len || header.len == 0 {
                    return ChunkAttempt::Reply(None);
                }
                if !partition.holds_segment_log(source.entry.frontier) {
                    return ChunkAttempt::Removed {
                        log_path: source.log_path.clone(),
                    };
                }
                match self
                    .served_segment_cache
                    .borrow_mut()
                    .get(header.group, source.entry.checksum)
                {
                    Some(payload) => {
                        segment_payload = payload;
                        (&segment_payload, header.offset as usize)
                    }
                    None => {
                        if let Some(bytes) = loaded_chunk {
                            (bytes, 0)
                        } else {
                            return ChunkAttempt::Load {
                                log_path: source.log_path.clone(),
                                entry: source.entry,
                            };
                        }
                    }
                }
            }
            // Index past the manifest: requester bug or stale frame.
            None => return ChunkAttempt::Reply(None),
        };
        // `start >= len` is the empty-chunk livelock refusal; see the
        // metadata arm for the full story.
        if start >= artifact_bytes.len() {
            return ChunkAttempt::Reply(None);
        }
        let end = start
            .saturating_add((header.len as usize).min(chunk_len_max))
            .min(artifact_bytes.len());
        let Some(payload) = artifact_bytes.get(start..end) else {
            return ChunkAttempt::Reply(None);
        };
        if artifact == last_artifact && end >= artifact_bytes.len() && !served.fully_served {
            served.fully_served = true;
            tracing::info!(
                target: "shard",
                shard = self.id,
                namespace_raw = header.group,
                requester = header.replica,
                "partition state transfer fully served"
            );
        }
        served.idle_ticks = 0;
        served.pulled = true;
        let total_size = size_of::<StateChunkHeader>() + payload.len();
        let mut chunk = Message::<StateChunkHeader>::new(total_size);
        chunk.as_mut_slice()[size_of::<StateChunkHeader>()..].copy_from_slice(payload);
        ChunkAttempt::Reply(Some(ChunkReply::Chunk(chunk.transmute_header(
            |_, h: &mut StateChunkHeader| {
                h.command = Command::StateChunk;
                h.cluster = serving.cluster;
                h.replica = serving.self_id;
                h.nonce = header.nonce;
                h.group = header.group;
                h.partition_incarnation = partition.created_revision();
                h.configuration_epoch = partition.consensus().configuration_epoch();
                h.artifact = header.artifact;
                h.offset = header.offset;
                h.size = total_size as u32;
                // `StateChunk` is `FRAME_SEALED`: the receiver's router
                // drops an unsealed frame before any handler sees it, so
                // a missing seal starves the pull silently.
                h.seal();
            },
        ))))
    }

    /// Evict the offer whose segment could not be loaded, its repair-tail
    /// lease and its builder cache. Returns whether the cause was transient.
    ///
    /// The requester starts again under a new nonce. If that request gets no
    /// slot, nothing else releases the lease, and the progress replies of the
    /// requester keep renewing it, so it would pin repair memory that other
    /// partitions share.
    fn evict_partition_chunk_offer(
        &self,
        partition: &IggyPartition<B, SB>,
        header: &RequestStateChunkHeader,
        requester: TransferPeer,
        log_path: &str,
        reason: &partitions::state_transfer::SegmentLoadError,
    ) -> bool {
        // The CAUSE decides what the requester is told: a racing GC
        // or a stale offer is transient and costs it nothing, while
        // an unreadable device is this node's fault and must charge,
        // or a dying disk reads as a momentary blip forever.
        let transient = reason.transient();
        tracing::warn!(
            target: "shard",
            shard = self.id,
            namespace_raw = header.group,
            artifact = header.artifact,
            path = %log_path,
            transient,
            %reason,
            "cannot serve the requested segment; evicting the offer"
        );
        let _: Option<ServedStateTransfer> = self
            .state_transfer_offers
            .borrow_mut()
            .remove(&(header.group, requester));
        partition.release_transfer_tail(requester, header.nonce);
        // The builder cache too: it is keyed by commit_op alone,
        // and GC unlinks files WITHOUT a commit, so the restarted
        // requester would otherwise be handed the same offer with
        // the same dead path, forever.
        partition.clear_state_transfer_offer_cache();
        transient
    }

    /// Send what a chunk request decided: the chunk, a refusal that tells the
    /// requester to restart, or nothing for a request out of artifact bounds.
    async fn send_partition_chunk_reply(
        &self,
        partition: &IggyPartition<B, SB>,
        header: &RequestStateChunkHeader,
        requester: TransferPeer,
        serving: &ChunkServing,
        reply: Option<ChunkReply>,
    ) where
        B: MessageBus,
    {
        match reply {
            Some(ChunkReply::Chunk(chunk)) => {
                if let Some(node) = requester.node(&serving.members) {
                    // A lost chunk is not sent again here: the stall retry of
                    // the requester asks for the same chunk again.
                    let _: Option<()> = self
                        .bus
                        .send_to_replica(node, chunk.into_generic().into_frozen())
                        .await
                        .ok();
                }
            }
            Some(ChunkReply::Unavailable { transient }) => {
                tracing::info!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = header.group,
                    requester = header.replica,
                    transient,
                    "partition chunk request for an unknown offer; telling requester to restart"
                );
                let _: bool = self
                    .send_state_transfer_target(
                        TransferTargetReply {
                            cluster: serving.cluster,
                            self_id: serving.self_id,
                            members: partition.consensus().members(),
                            target: requester,
                            nonce: header.nonce,
                            namespace: header.group,
                            partition_incarnation: partition.created_revision(),
                            configuration_epoch: partition.consensus().configuration_epoch(),
                        },
                        // Usually TRANSIENT -- retention GC'd a served segment, or
                        // the offer aged out between two chunks, and the restarted
                        // session converges -- but a load that failed on a local
                        // fault says so, or a dying disk would read as a momentary
                        // blip forever.
                        TransferDescriptor::unavailable(
                            transient,
                            serving.view,
                            serving.commit_max,
                        ),
                    )
                    .await;
            }
            None => {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = header.group,
                    requester = header.replica,
                    artifact = header.artifact,
                    offset = header.offset,
                    "partition chunk request out of artifact bounds; ignoring"
                );
            }
        }
    }

    /// Sanity cap across a partition manifest. Segment artifacts spill to
    /// disk as they complete, so this bounds corruption, not memory.
    pub(super) const PARTITION_TRANSFER_TOTAL_LEN_MAX: u64 = 1 << 40;

    /// Bound offset and dedup state, the optional v15 anchor section, the
    /// checkpoint prepare and the state-machine snapshot before allocation.
    pub(super) const CONSUMER_OFFSETS_ARTIFACT_LEN_MAX: u64 = (32 << 20)
        + 5 // layout selector and anchor count
        + partitions::state_transfer::CONSUMER_OFFSETS_ENTRIES_MAX as u64
            * partitions::segment_anchor::ANCHOR_ENCODED_LEN as u64
        + journal::partition_journal::PREPARE_BYTES_MAX as u64
        + 4
        + partitions::state_machine::SNAPSHOT_BYTES_MAX as u64
        + 4;

    /// Drop every trace of `namespace`'s current bytes from the serving side:
    /// the partition's own offer cache, this shard's cached offers, and the
    /// resident payloads behind them.
    ///
    /// Called wherever a partition's segments stop being the bytes an offer
    /// describes -- an install, a tiered eviction, a rebuild. None of the
    /// caches can detect that themselves: the builder cache is keyed on
    /// `commit_op`, the shard's offers on the requester, and the payloads on a
    /// checksum over the bytes that just went away -- so a puller mid-transfer
    /// keeps receiving deleted data and keeps both expiry clocks reset while
    /// doing it.
    pub(crate) fn drop_partition_transfer_state(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) where
        B: MessageBus,
    {
        partition.clear_state_transfer_offer_cache();
        self.drop_served_state_for(namespace.inner());
    }

    /// Drop what a removal of leading segments, by retention or a committed
    /// truncate, makes stale on the serving side of `namespace`: the
    /// partition's offer cache, a build in progress and the resident payloads.
    ///
    /// The served offers stay. A removal can run on every cleaner pass of a busy
    /// topic, and a pull that restarts on each one may never end. The pull
    /// takes the oldest segment first, as the removal does, so it usually holds
    /// what a removal takes. With the resident payloads gone, every chunk is
    /// read from its file, so a chunk of a removed segment fails its read,
    /// which evicts that offer and restarts the requester without a charge.
    pub(crate) fn drop_removed_segment_state(
        &self,
        namespace: IggyNamespace,
        partition: &IggyPartition<B, SB>,
    ) where
        B: MessageBus,
    {
        partition.clear_state_transfer_offer_cache();
        let namespace = namespace.inner();
        let _: Option<u32> = self.partition_offer_builds.borrow_mut().remove(&namespace);
        self.served_segment_cache
            .borrow_mut()
            .evict_namespace(namespace);
    }

    /// Removal and epoch entry both invalidate requester indices and learners.
    pub(crate) fn drop_transfers_for(&self, namespace: u64) {
        self.parked_partition_transfer_requests
            .borrow_mut()
            .retain(|(group, _), _| *group != namespace);
        self.partition_transfer_waiters
            .borrow_mut()
            .retain(|(group, _)| *group != namespace);
        self.drop_served_state_for(namespace);
    }

    fn drop_served_state_for(&self, namespace: u64) {
        // Including the build slot: the bytes a partial checksum pass covered are
        // gone with the chain, so the slot behind it is no longer resumable
        // work and must stop counting against other namespaces' admission.
        let _: Option<u32> = self.partition_offer_builds.borrow_mut().remove(&namespace);
        self.state_transfer_offers
            .borrow_mut()
            .retain(|(served_namespace, _), _| *served_namespace != namespace);
        self.served_segment_cache
            .borrow_mut()
            .evict_namespace(namespace);
    }

    /// Whether a partition-group frame names a sender inside its group, as far
    /// as this shard knows the group. Every consensus handler indexes per-member
    /// state by that field.
    pub(super) fn partition_frame_source_is_member(&self, message: &MessageBag) -> bool {
        let Some(replica) = message.partition_source_replica() else {
            return true;
        };
        let (_, group) = message.routing();
        let Some(group_size) = self
            .plane
            .partitions()
            .get_by_ns(&IggyNamespace::from_raw(group))
            .map(|partition| partition.consensus().replica_count())
        else {
            return true;
        };
        self.member_is_known(group_size, replica, "partition consensus frame")
    }

    /// Whether a peer-supplied member index names a replica of a partition
    /// group of `group_size` members.
    ///
    /// `header.replica` arrives unvalidated, and the transfer paths turn it into
    /// ring arithmetic ([`next_transfer_peer`](crate::next_transfer_peer)) and into the
    /// served-offer map key, whose bound is the group size.
    pub(super) fn member_is_known(&self, group_size: u8, replica: u8, frame: &'static str) -> bool {
        if replica < group_size {
            return true;
        }
        tracing::warn!(
            target: "shard",
            shard = self.id,
            frame,
            replica,
            group_size,
            "dropping a partition frame whose source replica is outside its group"
        );
        false
    }

    /// Parked requests and detached reads bypass frame binding on resume.
    /// An old voter index can name a different node in the new epoch.
    fn transfer_requester_is_known(
        &self,
        consensus: &VsrConsensus<B>,
        configuration_epoch: u64,
        requester: TransferPeer,
        frame: &'static str,
    ) -> bool {
        if configuration_epoch != consensus.configuration_epoch() {
            return false;
        }
        match requester {
            TransferPeer::Member(replica) => {
                self.member_is_known(consensus.replica_count(), replica, frame)
            }
            TransferPeer::Learner(node) => consensus.learners().learner(node).is_some(),
        }
    }

    /// Replace a partition whose applied history the view contradicts with a
    /// fresh copy from its peers, instead of letting the WAL's parent check
    /// stop the whole node on the view's next prepare.
    ///
    /// The rebuild quarantines the local segments as evidence and comes back
    /// with no materialization, so it serves, acks and votes nothing until a
    /// state transfer from a settled primary installs the view's history.
    ///
    /// `agreed_op` is the highest applied op the view confirms. The recorded
    /// frontier may sit below the group's but never above it: too high refuses
    /// every offer on a topic nobody writes to. Falling back to `0` is safe
    /// because the quarantined partition holds no data to rewind, and an offer
    /// from a lagging peer is still a consistent prefix of the agreed history.
    pub(super) fn resync_diverged_partition(
        &self,
        namespace: IggyNamespace,
        partition: &mut IggyPartition<B, SB>,
        diverged_op: u64,
        agreed_op: Option<u64>,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        tracing::error!(
            target: "shard",
            shard = self.id,
            namespace_raw = namespace.inner(),
            diverged_op,
            view = partition.consensus().view(),
            commit_min = partition.consensus().commit_min(),
            "the view contradicts applied partition history at op {diverged_op}; \
             quarantining this partition and resyncing it by state transfer"
        );
        self.metrics.record_partition_applied_divergence();
        // The rebuild refuses any offer below the frontier it records, and the
        // view's history past `agreed_op` can be shorter than this replica's.
        // Counting this replica's own divergent mints would refuse every offer
        // until the group wrote past them, which an idle topic never does.
        let frontier = agreed_op
            .and_then(|agreed| partition.offset_frontier_before(agreed.saturating_add(1)))
            .unwrap_or_else(|| {
                tracing::warn!(
                    target: "shard",
                    shard = self.id,
                    namespace_raw = namespace.inner(),
                    diverged_op,
                    ?agreed_op,
                    "no retained applied op is confirmed by the view below op {diverged_op}; \
                     the rebuild records no offset frontier and accepts any offer"
                );
                0
            });
        self.drop_partition_transfer_state(namespace, partition);
        self.fence_partition_for_rebuild(namespace, partition, frontier);
    }

    /// Fence one partition for rebuild: quarantine its segment files, drop it
    /// from routing, and queue the retirement the reconciler re-materialises
    /// from committed metadata.
    ///
    /// Used wherever a partition is left without a serviceable segment chain (a
    /// failed state-transfer install whose convergence also failed): the next
    /// append or poll would panic on `active_segment()`'s expect.
    ///
    /// `IggyPartitions` mandates external removals go through `ConfirmRemove` --
    /// a direct `remove()` would invalidate the `&mut` the caller still holds --
    /// but the tombstone and the routing row drop SYNCHRONOUSLY here, because
    /// the tombstone is the only gate in `get_mut_by_ns` and the queue does not
    /// drain until the end of the pump iteration.
    ///
    /// `intended_frontier` is the offset frontier the group committed, not the
    /// LIVE counter: a failed install can leave the counter at its pre-install
    /// value, below that frontier.
    pub(super) fn fence_partition_for_rebuild(
        &self,
        namespace: IggyNamespace,
        partition: &mut IggyPartition<B, SB>,
        intended_frontier: u64,
    ) where
        B: MessageBus + 'static,
        T: ShardsTable,
    {
        // The tick exports this count through the tombstone gate, so a refusal
        // that fenced the partition would otherwise surface only at its removal.
        self.metrics.record_partition_applied_log_contradictions(
            partition.consensus().take_applied_log_contradictions(),
        );
        partition.begin_quarantine(intended_frontier);
        self.plane.partitions().tombstone(namespace);
        let _: Option<PartitionLocation> = self.shards_table.remove(&namespace);
        self.note_partition_departed(namespace);
    }
}

/// Load what a chunk request needs from `log_path`: the whole verified segment
/// when it is cached whole, else `len` bytes at the requested offset.
async fn read_partition_chunk(
    header: RequestStateChunkHeader,
    requester: TransferPeer,
    log_path: String,
    entry: consensus::StateArtifact,
    cache_whole: bool,
    len: usize,
    storage: WalStorage,
) -> LandedRead {
    let load = if cache_whole {
        partitions::state_transfer::load_verified_segment_artifact(&log_path, &entry, storage).await
    } else {
        partitions::state_transfer::load_segment_chunk(&log_path, header.offset, len, storage).await
    };
    LandedRead::Chunk {
        header,
        requester,
        artifact: entry,
        load,
    }
}
