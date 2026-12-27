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

//! Capacity belongs to a disk read from dispatch until its result is dequeued.
//! Only a reservation can enqueue a completion, so ordinary work cannot occupy
//! its space and a finished read never waits for space. The pump still decides
//! whether the result may advance progress or produce a successful reply.
//!
//! For capacity N, running reads plus queued results never exceed N. A requester
//! timeout does not cancel detached I/O, so its reservation remains occupied.
//! Dropping the read, dequeuing its result, or discarding it releases the slot.
//! In direct mode, reply buffers separately hold a byte permit from completion
//! through the last slice in the transport, including for inline resident reads.
//!
//! A poll that can wait on the object store is cold. Cold polls are admitted
//! against their own cap, a share of the lane, before they reserve a slot.
//! While the store can stall them, cold reads also share a byte cap inside
//! the reply budget. Only a sole oversized batch can exceed it.
//!
//! Reservation, delivery, and closure run on the owner's shard. Delivery never
//! yields between checking closure and enqueueing, so the pump cannot close and
//! drain the lane between those steps. The atomic flag alone would not provide
//! that ordering if delivery moved to another thread.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use crossfire::{RecvError, TryRecvError, TrySendError};
use iggy_common::IggyError;
use partitions::{PollPlan, PollReadResult, ReservedPollReply};
use server_common::disk_io::{ByteBudget, BytePermit, DiskIo};
use server_common::poll::IMMEDIATE_REPLY_BYTES;
use server_common::sharding::IggyNamespace;

use super::{PollAttachment, PollCompleted, PollTarget};
use crate::coordinator::classify_try_send_err;
use crate::metrics::{FrameDropMetrics, ShardMetrics, frame_drop_reason, frame_drop_variant};
use crate::{PartitionReadReply, Receiver, Sender, channel};

/// The part of the lane that cold polls may hold: one slot in this many, and
/// never less than one slot.
const COLD_POLL_SHARE: usize = 2;

/// A private bounded lane, with capacity shared by pending reads and results.
/// It lives on the owner; its raw sender cannot bypass reservation accounting.
pub struct PollCompletionLane {
    sender: Sender<QueuedCompletion>,
    receiver: Receiver<QueuedCompletion>,
    state: Arc<LaneState>,
}

impl PollCompletionLane {
    /// Create a lane with the same limit for reservations and queued results.
    ///
    /// # Panics
    ///
    /// Panics if `capacity` is zero.
    pub(crate) fn new(capacity: usize, metrics: &ShardMetrics, disk_io: DiskIo) -> Self {
        assert!(capacity > 0, "poll completion capacity must be nonzero");
        let (sender, receiver) = channel(capacity);
        Self {
            sender,
            receiver,
            state: Arc::new(LaneState {
                capacity,
                reserved: AtomicUsize::new(0),
                cold_capacity: (capacity / COLD_POLL_SHARE).max(1),
                cold: AtomicUsize::new(0),
                reply_bytes: (disk_io == DiskIo::Direct).then(|| ReplyBudgets {
                    total: ByteBudget::new(IMMEDIATE_REPLY_BYTES as u64),
                    cold: ByteBudget::new((IMMEDIATE_REPLY_BYTES / COLD_POLL_SHARE) as u64),
                }),
                closed: AtomicBool::new(false),
                metrics: metrics.frame_drop_metrics().clone(),
            }),
        }
    }

    pub(super) fn reply_limit(&self) -> usize {
        self.state
            .reply_bytes
            .as_ref()
            .map_or(usize::MAX, |budget| {
                IMMEDIATE_REPLY_BYTES
                    .saturating_sub(usize::try_from(budget.total.used()).unwrap_or(usize::MAX))
            })
    }

    pub(super) fn reply_budget(&self) -> Option<&ByteBudget> {
        self.state.reply_bytes.as_ref().map(|bytes| &bytes.total)
    }

    pub(super) fn reserve_reply(
        &self,
        result: PollReadResult,
        reply: &Sender<PartitionReadReply>,
    ) -> Option<ReservedPollReply> {
        self.state.reserve_reply(result, reply, None)
    }

    /// Reserve before starting I/O. Exhaustion or shutdown rejects the poll
    /// immediately, without reading data or waiting on the owner's pump.
    pub(crate) fn try_reserve(
        &self,
        namespace: IggyNamespace,
        reply: Sender<PartitionReadReply>,
        attachment: Option<PollAttachment>,
    ) -> Option<PollCompletionSender> {
        let slot = match self.reserve_slot() {
            Ok(slot) => slot,
            Err(reason) => {
                reject(&reply, &self.state.metrics, reason);
                return None;
            }
        };
        Some(PollCompletionSender {
            inbox: self.sender.clone(),
            slot,
            permit: None,
            namespace,
            target: PollTarget::Immediate { reply, attachment },
        })
    }

    pub(crate) fn try_reserve_deferred(
        &self,
        namespace: IggyNamespace,
        request_id: u64,
        reservation: Option<super::deferred::ReadReservation>,
    ) -> Result<PollCompletionSender, IggyError> {
        let slot = self.reserve_slot().map_err(|reason| {
            self.state
                .metrics
                .record(frame_drop_variant::PARTITION_POLL_COMPLETION, reason);
            if reason == frame_drop_reason::FULL {
                IggyError::DeferredPollCapacityExceeded
            } else {
                IggyError::TransientNotAccepted
            }
        })?;
        Ok(PollCompletionSender {
            inbox: self.sender.clone(),
            slot,
            permit: None,
            namespace,
            target: reservation.map_or(PollTarget::DeferredReply { request_id }, |reservation| {
                PollTarget::Deferred {
                    request_id,
                    _reservation: reservation,
                }
            }),
        })
    }

    /// Admit a poll before it reserves a slot. A poll of local data needs no
    /// permit. A cold one gets `Err` when cold polls already hold their share
    /// of the lane: the caller refuses the poll, which its client retries.
    pub(crate) fn admit(&self, is_cold: bool) -> Result<Option<ColdPollPermit>, ColdPollsFull> {
        if !is_cold {
            return Ok(None);
        }
        let _: usize = self
            .state
            .cold
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |cold| {
                (cold < self.state.cold_capacity).then_some(cold + 1)
            })
            .map_err(|_| ColdPollsFull)?;
        Ok(Some(ColdPollPermit {
            state: self.state.clone(),
        }))
    }

    fn reserve_slot(&self) -> Result<CompletionSlot, &'static str> {
        if self.state.closed.load(Ordering::Relaxed) || self.sender.is_disconnected() {
            return Err(frame_drop_reason::DISCONNECTED);
        }
        let _: usize = self
            .state
            .reserved
            .try_update(Ordering::Relaxed, Ordering::Relaxed, |reserved| {
                (reserved < self.state.capacity).then_some(reserved + 1)
            })
            .map_err(|_| frame_drop_reason::FULL)?;
        Ok(CompletionSlot {
            state: self.state.clone(),
        })
    }

    /// Dequeueing frees capacity before owner validation can await replication.
    pub(crate) async fn recv(&self) -> Result<Box<PollCompleted>, RecvError> {
        self.receiver
            .recv()
            .await
            .map(QueuedCompletion::into_result)
    }

    pub(crate) fn try_recv(&self) -> Result<Box<PollCompleted>, TryRecvError> {
        self.receiver.try_recv().map(QueuedCompletion::into_result)
    }

    #[cfg(any(test, feature = "simulator"))]
    pub(crate) fn len(&self) -> usize {
        self.receiver.len()
    }

    /// Stop admission and late delivery on the owning shard while leaving
    /// queued results available for its graceful drain. Closing never accepts
    /// consumer progress.
    pub(crate) fn close(&self) {
        self.state.closed.store(true, Ordering::Relaxed);
    }

    /// Close on cancellation too: the shard can outlive its borrowed pump.
    pub(crate) const fn pump_guard(&self) -> CompletionPumpGuard<'_> {
        CompletionPumpGuard { lane: self }
    }
}

impl Drop for PollCompletionLane {
    fn drop(&mut self) {
        self.close();
        // Crossfire senders may outlive the receiver. Drain explicitly so
        // queued permits and reply senders do not wait for those tasks to end.
        while self.receiver.try_recv().is_ok() {}
    }
}

/// A detached read can reject delivery, but cannot authorize a successful poll.
/// Its slot follows the result into the queue. A disconnected requester
/// needs no copy. Dropping this sender abandons the read and frees its slot.
pub struct PollCompletionSender {
    inbox: Sender<QueuedCompletion>,
    slot: CompletionSlot,
    permit: Option<BytePermit>,
    namespace: IggyNamespace,
    target: PollTarget,
}

impl PollCompletionSender {
    pub(super) fn reserve_snapshot(
        mut self,
        plan: &PollPlan,
        cold: Option<&ColdPollPermit>,
    ) -> Option<Self> {
        let state = &self.slot.state;
        if let Some(budget) = &state.reply_bytes {
            let Some(mut permit) = plan.reserve_snapshot(&budget.total) else {
                reject_target(&self.target, &state.metrics, frame_drop_reason::FULL);
                return None;
            };
            if cold.is_some() && !permit.try_share_read(&budget.cold) {
                reject_target(&self.target, &state.metrics, frame_drop_reason::FULL);
                return None;
            }
            self.permit = Some(permit);
        }
        Some(self)
    }

    pub(super) async fn execute(&mut self, plan: PollPlan) -> PollReadResult {
        match &mut self.permit {
            Some(permit) => plan.execute_immediate(permit).await,
            None => plan.execute().await,
        }
    }

    pub(crate) async fn complete(mut self, result: PollReadResult) {
        let reserved = match &self.target {
            PollTarget::Immediate { reply, .. } => {
                let Some(reserved) =
                    self.slot
                        .state
                        .reserve_reply(result, reply, self.permit.take())
                else {
                    return;
                };
                reserved
            }
            PollTarget::Deferred { .. } | PollTarget::DeferredReply { .. } => {
                ReservedPollReply::Ready(result)
            }
        };
        self.complete_reserved(reserved).await;
    }

    /// Packing can yield, so check for closure after it and enqueue without
    /// another suspension on the owning shard.
    pub(super) async fn complete_reserved(self, reserved: ReservedPollReply) {
        if matches!(reserved, ReservedPollReply::Pack { .. })
            && let PollTarget::Immediate { reply, .. } = &self.target
            && reply.is_disconnected()
        {
            return;
        }
        let result = reserved.finish().await;
        if self.slot.state.closed.load(Ordering::Relaxed) || self.inbox.is_disconnected() {
            reject_target(
                &self.target,
                &self.slot.state.metrics,
                frame_drop_reason::DISCONNECTED,
            );
            return;
        }
        let queued = QueuedCompletion {
            result: Box::new(PollCompleted {
                namespace: self.namespace,
                result,
                target: self.target,
                detached: true,
                #[cfg(feature = "poll-diagnostics")]
                queued_at: Some(std::time::Instant::now()),
            }),
            slot: self.slot,
        };
        if let Err(error) = self.inbox.try_send(queued) {
            let reason = classify_try_send_err(&error);
            let completion = match error {
                TrySendError::Full(completion) => {
                    debug_assert!(false, "reserved poll completion slot was unavailable");
                    completion
                }
                TrySendError::Disconnected(completion) => completion,
            };
            reject_target(
                &completion.result.target,
                &completion.slot.state.metrics,
                reason,
            );
        }
    }
}

/// Closes admission and abandons any undrained results when the pump exits,
/// including when its future is canceled while the shard remains alive.
pub struct CompletionPumpGuard<'lane> {
    lane: &'lane PollCompletionLane,
}

impl Drop for CompletionPumpGuard<'_> {
    fn drop(&mut self) {
        self.lane.close();
        // Graceful shutdown already delivered its queue. Cancellation or a
        // fatal commit instead abandons results without accepting progress.
        while self.lane.receiver.try_recv().is_ok() {}
    }
}

/// Report a completion route or admission failure without changing progress.
pub(super) fn reject(
    reply: &Sender<PartitionReadReply>,
    metrics: &FrameDropMetrics,
    reason: &'static str,
) {
    metrics.record(frame_drop_variant::PARTITION_POLL_COMPLETION, reason);
    // The only reply on this channel of one slot: an error means that the
    // requester stopped waiting.
    let _: Option<()> = reply
        .try_send(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted,
        ))
        .ok();
}

fn reject_target(target: &PollTarget, metrics: &FrameDropMetrics, reason: &'static str) {
    match target {
        PollTarget::Immediate { reply, .. } => reject(reply, metrics, reason),
        PollTarget::Deferred { .. } | PollTarget::DeferredReply { .. } => {
            metrics.record(frame_drop_variant::PARTITION_POLL_COMPLETION, reason);
        }
    }
}

struct ReplyBudgets {
    total: ByteBudget,
    /// Charged inside the total while a read can wait for the object store.
    cold: ByteBudget,
}

struct LaneState {
    capacity: usize,
    /// Includes slots held by running reads and by results awaiting dequeue.
    reserved: AtomicUsize,
    /// The most cold polls that may read at once.
    cold_capacity: usize,
    /// Cold polls whose read has not returned yet.
    cold: AtomicUsize,
    reply_bytes: Option<ReplyBudgets>,
    /// Closing stops both new reservations and delivery by existing reads.
    closed: AtomicBool,
    /// Share the registered family and cache through the existing slot handle.
    /// Disk reads need no additional metric handle clones at dispatch.
    metrics: FrameDropMetrics,
}

impl LaneState {
    fn reserve_reply(
        &self,
        result: PollReadResult,
        reply: &Sender<PartitionReadReply>,
        permit: Option<BytePermit>,
    ) -> Option<ReservedPollReply> {
        let Some(budget) = &self.reply_bytes else {
            return Some(ReservedPollReply::Ready(result));
        };
        let Some(permit) = permit.or_else(|| budget.total.try_acquire(0)) else {
            reject(reply, &self.metrics, frame_drop_reason::FULL);
            return None;
        };
        match result.reserve_reply(permit) {
            Ok(result) => Some(result),
            Err(IggyError::TransientNotAccepted) => {
                reject(reply, &self.metrics, frame_drop_reason::FULL);
                None
            }
            Err(error) => {
                let _: Option<()> = reply.try_send(PartitionReadReply::Rejected(error)).ok();
                None
            }
        }
    }
}

/// Unique ownership of one slot, transferred from read to queued completion.
struct CompletionSlot {
    state: Arc<LaneState>,
}

impl Drop for CompletionSlot {
    fn drop(&mut self) {
        let previous = self.state.reserved.fetch_sub(1, Ordering::Relaxed);
        debug_assert!(previous > 0, "poll completion reservation underflow");
    }
}

/// Cold polls hold their whole share of the lane.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColdPollsFull;

/// One cold poll's place under the cap, held while its read can still wait
/// on the object store and released when the read returns.
pub struct ColdPollPermit {
    state: Arc<LaneState>,
}

impl Drop for ColdPollPermit {
    fn drop(&mut self) {
        let previous = self.state.cold.fetch_sub(1, Ordering::Relaxed);
        debug_assert!(previous > 0, "cold poll admission underflow");
    }
}

struct QueuedCompletion {
    result: Box<PollCompleted>,
    /// Kept until dequeue, even after the disk task has returned.
    slot: CompletionSlot,
}

impl QueuedCompletion {
    fn into_result(self) -> Box<PollCompleted> {
        self.result
    }
}

#[cfg(test)]
#[expect(
    unused_results,
    clippy::shadow_unrelated,
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::Ordering;

    use consensus::{LocalPipeline, VsrConsensus};
    use futures::executor::block_on;
    use iggy_common::{IggyByteSize, IggyError, PartitionStats, PollingStrategy};
    use message_bus::IggyMessageBus;
    use partitions::{
        IggyPartition, IggyPartitions, PartitionPathLayout, PartitionsConfig, PollReadResult,
        PollingArgs, PollingConsumer,
    };
    use prometheus_client::encoding::text::encode;
    use prometheus_client::registry::Registry;
    use server_common::disk_io::DiskIo;
    use server_common::sharding::{IggyNamespace, ShardId};

    use super::{COLD_POLL_SHARE, ColdPollsFull, PollCompletionLane, PollCompletionSender};
    use crate::metrics::{ShardMetrics, frame_drop_reason, frame_drop_variant};
    use crate::{PartitionReadReply, Receiver, channel};

    #[test]
    fn given_pending_read_when_capacity_is_reserved_should_reject_another_reservation() {
        let metrics = ShardMetrics::for_shard();
        let lane = PollCompletionLane::new(1, &metrics, DiskIo::Buffered);
        let (pending_read, _pending_replies) = reserve_read(&lane);
        let (reply, rejected_replies) = channel(1);

        assert!(lane.try_reserve(namespace(), reply, None).is_none());
        assert!(matches!(
            rejected_replies.try_recv(),
            Ok(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
        ));
        assert_eq!(metrics.frame_drops_value(), 1);
        assert_eq!(lane.len(), 0, "the first read still owns the empty slot");

        // Canceling the detached read releases capacity without a result.
        drop(pending_read);
        let (_next_read, _next_replies) = reserve_read(&lane);
    }

    #[test]
    fn given_queued_result_when_read_finishes_should_keep_reservation_until_dequeue() {
        let metrics = ShardMetrics::for_shard();
        let lane = PollCompletionLane::new(1, &metrics, DiskIo::Buffered);
        let (read, replies) = reserve_read(&lane);
        block_on(read.complete(read_empty_partition()));
        assert_eq!(lane.len(), 1);
        assert!(matches!(
            replies.try_recv(),
            Err(crossfire::TryRecvError::Empty)
        ));

        let (next_reply, _next_replies) = channel(1);
        assert!(lane.try_reserve(namespace(), next_reply, None).is_none());

        // Dequeue frees capacity even while owner validation still holds bytes.
        let _result_for_owner = lane.try_recv().expect("result reaches owner");
        let (_next_read, _next_replies) = reserve_read(&lane);
        assert!(matches!(
            replies.try_recv(),
            Err(crossfire::TryRecvError::Empty)
        ));
    }

    #[test]
    fn given_closed_caller_when_read_is_pending_should_retain_reservation() {
        let metrics = ShardMetrics::for_shard();
        let lane = PollCompletionLane::new(1, &metrics, DiskIo::Buffered);
        let (pending_read, replies) = reserve_read(&lane);
        drop(replies);
        let (next_reply, _next_replies) = channel(1);
        assert!(lane.try_reserve(namespace(), next_reply, None).is_none());

        block_on(pending_read.complete(read_empty_partition()));
        assert_eq!(
            lane.len(),
            1,
            "caller cancellation retains capacity until the owner discards the result"
        );
        let _result_for_owner = lane
            .try_recv()
            .expect("owner dequeues the late result before discarding it");
        let (_next_read, _next_replies) = reserve_read(&lane);
    }

    #[test]
    fn given_closed_lane_when_reserved_read_finishes_should_reject_without_enqueue() {
        let metrics = ShardMetrics::for_shard();
        let lane = PollCompletionLane::new(1, &metrics, DiskIo::Buffered);
        let (pending_read, replies) = reserve_read(&lane);
        lane.close();
        block_on(pending_read.complete(read_empty_partition()));

        assert!(matches!(
            replies.try_recv(),
            Ok(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
        ));
        assert_eq!(lane.len(), 0);
        assert_eq!(lane.state.reserved.load(Ordering::Relaxed), 0);
        let (next_reply, next_replies) = channel(1);
        assert!(lane.try_reserve(namespace(), next_reply, None).is_none());
        assert!(matches!(
            next_replies.try_recv(),
            Ok(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
        ));
    }

    #[test]
    fn given_dropped_lane_when_read_is_pending_should_release_queued_and_pending_slots() {
        let metrics = ShardMetrics::for_shard();
        let mut registry = Registry::default();
        metrics.register(&mut registry);
        let lane = PollCompletionLane::new(2, &metrics, DiskIo::Buffered);
        let state = lane.state.clone();
        let (queued_read, queued_replies) = reserve_read(&lane);
        let (pending_read, pending_replies) = reserve_read(&lane);
        block_on(queued_read.complete(read_empty_partition()));

        let mut scrape = String::new();
        encode(&mut scrape, &registry).expect("metrics are encodable");
        assert!(
            !scrape.contains(frame_drop_variant::PARTITION_POLL_COMPLETION),
            "reserving and delivering reads must not create unused drop series",
        );
        drop(lane);

        assert_eq!(state.reserved.load(Ordering::Relaxed), 1);
        assert!(matches!(
            queued_replies.try_recv(),
            Err(crossfire::TryRecvError::Disconnected)
        ));
        block_on(pending_read.complete(read_empty_partition()));
        assert!(matches!(
            pending_replies.try_recv(),
            Ok(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
        ));
        assert_eq!(state.reserved.load(Ordering::Relaxed), 0);
        assert_eq!(
            metrics.frame_drop_count(
                frame_drop_variant::PARTITION_POLL_COMPLETION,
                frame_drop_reason::DISCONNECTED,
            ),
            1,
            "the late read must record its drop in the original shard metrics",
        );
        scrape.clear();
        encode(&mut scrape, &registry).expect("metrics are encodable");
        assert!(
            scrape.lines().any(|line| {
                line.starts_with("frame_drops_total{")
                    && line.contains("variant=\"partition_poll_completion\"")
                    && line.contains("reason=\"disconnected\"")
                    && line.ends_with(" 1")
            }),
            "the registered family must observe the late read's drop"
        );
    }

    #[test]
    fn given_canceled_pump_when_completions_exist_should_abandon_without_acceptance() {
        let metrics = ShardMetrics::for_shard();
        let lane = PollCompletionLane::new(2, &metrics, DiskIo::Buffered);
        let pump = lane.pump_guard();
        let (queued_read, queued_replies) = reserve_read(&lane);
        let (pending_read, pending_replies) = reserve_read(&lane);
        block_on(queued_read.complete(read_empty_partition()));
        drop(pump);

        assert_eq!(lane.len(), 0);
        assert!(matches!(
            queued_replies.try_recv(),
            Err(crossfire::TryRecvError::Disconnected)
        ));
        block_on(pending_read.complete(read_empty_partition()));
        assert!(matches!(
            pending_replies.try_recv(),
            Ok(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted
            ))
        ));
        assert_eq!(lane.state.reserved.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn given_stalled_cold_polls_when_they_hold_their_share_should_still_admit_warm_polls() {
        const CAPACITY: usize = 8;
        let metrics = ShardMetrics::for_shard();
        let lane = PollCompletionLane::new(CAPACITY, &metrics, DiskIo::Buffered);

        // An outage: every cold poll that is admitted reserves a slot and
        // never returns.
        let mut stalled = Vec::new();
        while let Ok(permit) = lane.admit(true) {
            stalled.push((permit.unwrap(), reserve_read(&lane)));
        }
        assert_eq!(stalled.len(), CAPACITY / COLD_POLL_SHARE);
        assert_eq!(lane.admit(true).err(), Some(ColdPollsFull));

        // The rest of the lane takes polls of local data, which need no permit.
        let mut warm = Vec::new();
        for _ in stalled.len()..CAPACITY {
            assert!(matches!(lane.admit(false), Ok(None)));
            warm.push(reserve_read(&lane));
        }
        let (reply, _replies) = channel(1);
        assert!(
            lane.try_reserve(namespace(), reply, None).is_none(),
            "the warm polls hold every slot the cold ones left"
        );

        // A cold read that returns frees its place for the next cold poll.
        stalled.pop();
        assert!(matches!(lane.admit(true), Ok(Some(_))));
        assert_eq!(warm.len() + stalled.len(), CAPACITY - 1);
    }

    #[test]
    fn given_a_lane_of_one_slot_when_a_cold_poll_arrives_should_admit_one() {
        let metrics = ShardMetrics::for_shard();
        let lane = PollCompletionLane::new(1, &metrics, DiskIo::Buffered);

        let permit = lane.admit(true).unwrap();
        assert!(permit.is_some());
        assert_eq!(lane.admit(true).err(), Some(ColdPollsFull));
    }

    fn reserve_read(
        lane: &PollCompletionLane,
    ) -> (PollCompletionSender, Receiver<PartitionReadReply>) {
        let (reply, replies) = channel(1);
        let reservation = lane
            .try_reserve(namespace(), reply, None)
            .expect("scenario has capacity for this read");
        (reservation, replies)
    }

    fn namespace() -> IggyNamespace {
        IggyNamespace::new(1, 1, 0)
    }

    /// Read an empty partition without invoking owner acceptance. These tests
    /// exercise completion delivery, so no messages or disk I/O are needed.
    fn read_empty_partition() -> PollReadResult {
        let partitions = IggyPartitions::<IggyMessageBus>::new(
            ShardId::new(0),
            PartitionsConfig {
                messages_required_to_save: 1,
                size_of_messages_required_to_save: IggyByteSize::from(1024_u64),
                disk_io: server_common::disk_io::DiskIo::Buffered,
                validate_checksum: true,
                segment_size: IggyByteSize::from(1_048_576_u64),
                preallocate_segments: false,
                key_context: Arc::default(),
                path_layout: PartitionPathLayout::default(),
            },
        );
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            namespace().inner(),
            IggyMessageBus::new(0),
            LocalPipeline::new(),
        );
        partitions.insert(
            namespace(),
            IggyPartition::new(Arc::new(PartitionStats::default()), consensus),
        );
        let consumer_id = 7;
        let partition_id = 0;
        partitions
            .build_poll_snapshot(
                &namespace(),
                PollingConsumer::Consumer(consumer_id, partition_id),
                &PollingArgs::new(PollingStrategy::next(), 0, true),
            )
            .expect("partition has a read snapshot")
            .execute_resident()
    }
}
