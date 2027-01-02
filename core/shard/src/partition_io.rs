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

//! Captured file work retains its slot and resource leases until owner acceptance.
//! Interrupted jobs keep those resources fenced, including after a late completion.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeSet, VecDeque};
use std::ops::ControlFlow;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::Duration;

use consensus::{PartitionsHandle, VsrAction};
use futures::future::poll_fn;
use journal::local_gate::OwnedLocalGateGuard;
use journal::superblock::SuperblockStore;
use message_bus::MessageBus;
use partitions::{
    CapturedPartitionIo, IggyPartition, PartitionIncarnation, PartitionIoIdentity, PartitionIoPlan,
    PartitionIoResources, PartitionIoResult,
};
use prometheus_client::metrics::counter::Counter;
use server_common::sharding::IggyNamespace;
pub use server_common::sharding::PARTITION_IO_CAPACITY_MAX;
use thiserror::Error;

use crate::IggyShard;

/// The file job slots of a shard that is built without partition I/O limits.
pub const DEFAULT_PARTITION_IO_CAPACITY: usize = 16;
const CONTINUATIONS_PER_RETRY: usize = 16;

/// Per-shard limits validated to admit the largest indivisible legal file job.
#[derive(Clone, Copy, Debug)]
pub struct PartitionIoLimits {
    capacity: usize,
    bytes_max: usize,
}

/// A capacity or allocation ceiling that cannot safely service partition file jobs.
#[derive(Debug, Error)]
pub enum PartitionIoLimitsError {
    /// The slot count is 0 or above [`PARTITION_IO_CAPACITY_MAX`].
    #[error("sharding.partition_io_capacity must be in 1..={PARTITION_IO_CAPACITY_MAX}; got {0}")]
    Capacity(usize),
    /// The charge of the largest legal file job, or a configured byte limit,
    /// does not fit addressable memory.
    #[error("partition I/O allocation charge exceeds addressable memory")]
    Overflow,
    /// The byte limit is below the charge of the largest legal file job, or
    /// above `isize::MAX`.
    #[error(
        "sharding.partition_io_bytes_max must be at least {minimum} and fit addressable memory; got {value}"
    )]
    Bytes {
        /// The byte limit that was given.
        value: usize,
        /// The charge of the largest legal file job, in bytes.
        minimum: usize,
    },
}

impl PartitionIoLimits {
    /// Resolve omitted bytes using the same allocation calculation as dispatch.
    ///
    /// # Errors
    /// Rejects invalid slot counts, arithmetic overflow and undersized byte limits.
    pub fn new(capacity: usize, bytes_max: Option<usize>) -> Result<Self, PartitionIoLimitsError> {
        if capacity == 0 || capacity > PARTITION_IO_CAPACITY_MAX {
            return Err(PartitionIoLimitsError::Capacity(capacity));
        }
        let minimum = partitions::largest_legal_job_charge()
            .filter(|charge| isize::try_from(*charge).is_ok())
            .ok_or(PartitionIoLimitsError::Overflow)?;
        let bytes_max = bytes_max.unwrap_or(minimum);
        if bytes_max < minimum || bytes_max > isize::MAX as usize {
            return Err(PartitionIoLimitsError::Bytes {
                value: bytes_max,
                minimum,
            });
        }
        Ok(Self {
            capacity,
            bytes_max,
        })
    }

    /// The most bytes that the reserved file jobs of one shard charge
    /// together.
    #[must_use]
    pub const fn bytes_max(self) -> usize {
        self.bytes_max
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PartitionIoToken {
    slot: usize,
    identity: PartitionIoIdentity,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SlotState {
    Reserved,
    Running,
    Queued,
    Settled,
    Interrupted,
}

struct PartitionIoSlot<SB> {
    namespace: IggyNamespace,
    incarnation: PartitionIncarnation,
    identity: Cell<Option<PartitionIoIdentity>>,
    state: Cell<SlotState>,
    elapsed: Cell<Duration>,
    charge: usize,
    result: RefCell<Option<PartitionIoResult>>,
    resources: RefCell<Option<PartitionIoResources<SB>>>,
    gate: RefCell<Option<OwnedLocalGateGuard>>,
    quiescence: RefCell<Option<Rc<partitions::PartitionIoQuiescence>>>,
}

#[derive(Default)]
struct ReadyPartitions {
    queue: RefCell<VecDeque<(IggyNamespace, PartitionIncarnation)>>,
    retries: RefCell<VecDeque<(IggyNamespace, PartitionIncarnation)>>,
    retry_present: RefCell<BTreeSet<(IggyNamespace, PartitionIncarnation)>>,
    continuations: Cell<usize>,
    waiting: RefCell<VecDeque<(IggyNamespace, PartitionIncarnation)>>,
    // Only the oldest capacity waiter may also be in the runnable queue.
    waiting_ready: Cell<bool>,
    completions: RefCell<VecDeque<PartitionIoToken>>,
    present: RefCell<BTreeSet<(IggyNamespace, PartitionIncarnation)>>,
    waker: RefCell<Option<Waker>>,
}

#[derive(Default)]
struct IoCounters {
    active: Cell<usize>,
    queued: Cell<usize>,
    quarantined: Cell<usize>,
    fenced: Counter,
    timeouts: Counter,
}

impl<SB> PartitionIoSlot<SB> {
    fn interrupt(&self, interrupted: &Cell<bool>, counters: &IoCounters) -> bool {
        if self.state.get() != SlotState::Running {
            return false;
        }
        self.state.set(SlotState::Interrupted);
        interrupted.set(true);
        if let Some(quiescence) = self.quiescence.borrow().as_ref() {
            quiescence.interrupt();
        }
        counters.active.set(counters.active.get() - 1);
        counters.quarantined.set(counters.quarantined.get() + 1);
        let _: u64 = counters.fenced.inc();
        true
    }
}

impl ReadyPartitions {
    fn notify(&self, namespace: IggyNamespace, incarnation: PartitionIncarnation) {
        if !self.present.borrow_mut().insert((namespace, incarnation))
            && !self
                .retry_present
                .borrow_mut()
                .remove(&(namespace, incarnation))
        {
            return;
        }
        self.queue.borrow_mut().push_back((namespace, incarnation));
        let waker = self.waker.borrow_mut().take();
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// Slots outlive mounted lookup. Tokens never carry local file handles or results.
pub struct PartitionIoLane<SB> {
    pub(crate) limits: PartitionIoLimits,
    slots: RefCell<Vec<Option<Rc<PartitionIoSlot<SB>>>>>,
    charged: Cell<usize>,
    ready: Rc<ReadyPartitions>,
    interrupted: Rc<Cell<bool>>,
    closed: Cell<bool>,
    timeout: Cell<Duration>,
    counters: Rc<IoCounters>,
    #[cfg(test)]
    execution_gate: RefCell<Option<futures::channel::oneshot::Receiver<()>>>,
}

impl<SB: SuperblockStore> PartitionIoLane<SB> {
    pub(crate) fn new(limits: PartitionIoLimits, metrics: &crate::metrics::ShardMetrics) -> Self {
        metrics.set_partition_io_limits(limits.capacity, limits.bytes_max);
        Self {
            limits,
            slots: RefCell::new((0..limits.capacity).map(|_| None).collect()),
            charged: Cell::new(0),
            ready: Rc::new(ReadyPartitions {
                completions: RefCell::new(VecDeque::with_capacity(limits.capacity)),
                ..ReadyPartitions::default()
            }),
            interrupted: Rc::new(Cell::new(false)),
            closed: Cell::new(false),
            timeout: Cell::new(Duration::ZERO),
            counters: Rc::new(IoCounters {
                fenced: metrics.partition_io_fenced_counter(),
                timeouts: metrics.partition_io_timeouts_counter(),
                ..IoCounters::default()
            }),
            #[cfg(test)]
            execution_gate: RefCell::new(None),
        }
    }

    pub(crate) fn notifier(&self) -> partitions::PartitionIoNotifier {
        let ready = Rc::clone(&self.ready);
        Rc::new(move |namespace, incarnation| ready.notify(namespace, incarnation))
    }

    pub(crate) fn register_waker(&self, waker: &Waker) {
        let mut current = self.ready.waker.borrow_mut();
        if current
            .as_ref()
            .is_none_or(|current| !current.will_wake(waker))
        {
            *current = Some(waker.clone());
        }
    }

    pub(crate) fn has_ready(&self) -> bool {
        !self.ready.queue.borrow().is_empty()
            || !self.ready.retry_present.borrow().is_empty()
            || !self.ready.completions.borrow().is_empty()
            || self.interrupted.get()
    }

    pub(crate) fn head(&self) -> Option<(IggyNamespace, PartitionIncarnation)> {
        if self.ready.queue.borrow().is_empty()
            || self.ready.continuations.get() >= CONTINUATIONS_PER_RETRY
        {
            while let Some(owner) = self.ready.retries.borrow_mut().pop_front() {
                if self.ready.retry_present.borrow_mut().remove(&owner) {
                    self.ready.queue.borrow_mut().push_front(owner);
                    self.ready.continuations.set(0);
                    break;
                }
            }
        }
        self.ready.queue.borrow().front().copied()
    }

    pub(crate) fn retry(&self, namespace: IggyNamespace, incarnation: PartitionIncarnation) {
        let owner = (namespace, incarnation);
        if self.ready.present.borrow_mut().insert(owner) {
            let _: bool = self.ready.retry_present.borrow_mut().insert(owner);
            self.ready.retries.borrow_mut().push_back(owner);
        }
    }

    pub(crate) fn pop_ready(&self, namespace: IggyNamespace, incarnation: PartitionIncarnation) {
        let mut queue = self.ready.queue.borrow_mut();
        if queue.front() == Some(&(namespace, incarnation)) {
            let _: Option<(IggyNamespace, PartitionIncarnation)> = queue.pop_front();
        } else {
            queue.retain(|queued| *queued != (namespace, incarnation));
        }
        let _: bool = self
            .ready
            .present
            .borrow_mut()
            .remove(&(namespace, incarnation));
        let _: bool = self
            .ready
            .retry_present
            .borrow_mut()
            .remove(&(namespace, incarnation));
        self.ready
            .continuations
            .set(self.ready.continuations.get().saturating_add(1));
        drop(queue);
        let mut waiting = self.ready.waiting.borrow_mut();
        if waiting.front() == Some(&(namespace, incarnation)) {
            let _: Option<(IggyNamespace, PartitionIncarnation)> = waiting.pop_front();
            self.ready.waiting_ready.set(false);
            drop(waiting);
            self.wake_capacity_waiter();
        }
    }

    fn wait_for_capacity(&self, namespace: IggyNamespace, incarnation: PartitionIncarnation) {
        let owner = (namespace, incarnation);
        debug_assert_eq!(self.ready.queue.borrow().front(), Some(&owner));
        let _: Option<(IggyNamespace, PartitionIncarnation)> =
            self.ready.queue.borrow_mut().pop_front();
        self.ready
            .continuations
            .set(self.ready.continuations.get().saturating_add(1));
        let mut waiting = self.ready.waiting.borrow_mut();
        if waiting.front() == Some(&owner) {
            self.ready.waiting_ready.set(false);
        } else {
            waiting.push_back(owner);
        }
    }

    fn wake_capacity_waiter(&self) {
        if self.ready.waiting_ready.get() {
            return;
        }
        if let Some(owner) = self.ready.waiting.borrow().front().copied() {
            let mut queue = self.ready.queue.borrow_mut();
            // Release can run while its caller still owns the queue head.
            let position = usize::from(!queue.is_empty());
            queue.insert(position, owner);
            self.ready.waiting_ready.set(true);
        }
    }

    pub(crate) fn reschedule(&self, namespace: IggyNamespace, incarnation: PartitionIncarnation) {
        self.ready.notify(namespace, incarnation);
    }

    fn continue_ready(&self, namespace: IggyNamespace, incarnation: PartitionIncarnation) {
        let owner = (namespace, incarnation);
        if self.ready.waiting_ready.get() && self.ready.waiting.borrow().front() == Some(&owner) {
            let mut queue = self.ready.queue.borrow_mut();
            let previous = queue.pop_front();
            debug_assert_eq!(previous, Some(owner));
            queue.push_back(owner);
            self.ready
                .continuations
                .set(self.ready.continuations.get().saturating_add(1));
        } else {
            self.pop_ready(namespace, incarnation);
            self.reschedule(namespace, incarnation);
        }
    }

    pub(crate) fn try_reserve(
        &self,
        namespace: IggyNamespace,
        incarnation: PartitionIncarnation,
        charge: usize,
    ) -> Option<usize> {
        if self.closed.get() {
            return None;
        }
        let mut slots = self.slots.borrow_mut();
        if let Some((index, existing)) = slots.iter().enumerate().find_map(|(index, slot)| {
            slot.as_ref()
                .filter(|slot| slot.namespace == namespace && slot.incarnation == incarnation)
                .map(|slot| (index, slot))
        }) {
            return (existing.state.get() == SlotState::Settled && charge <= existing.charge)
                .then_some(index);
        }
        if self
            .ready
            .waiting
            .borrow()
            .front()
            .is_some_and(|owner| *owner != (namespace, incarnation))
        {
            return None;
        }
        let charged = self.charged.get().checked_add(charge)?;
        if charged > self.limits.bytes_max {
            return None;
        }
        let index = slots.iter().position(Option::is_none)?;
        slots[index] = Some(Rc::new(PartitionIoSlot {
            namespace,
            incarnation,
            identity: Cell::new(None),
            state: Cell::new(SlotState::Reserved),
            elapsed: Cell::new(Duration::ZERO),
            charge,
            result: RefCell::new(None),
            resources: RefCell::new(None),
            gate: RefCell::new(None),
            quiescence: RefCell::new(None),
        }));
        self.charged.set(charged);
        Some(index)
    }

    pub(crate) fn dispatch(
        &self,
        index: usize,
        captured: CapturedPartitionIo<SB>,
        bus: &(impl MessageBus + Clone + 'static),
    ) where
        SB: 'static,
    {
        #[expect(
            clippy::expect_used,
            reason = "the index comes from `try_reserve`, which found or placed a slot there, and \
                      no slot is released between the two calls"
        )]
        let slot = Rc::clone(
            self.slots.borrow()[index]
                .as_ref()
                .expect("reserved partition I/O slot"),
        );
        let CapturedPartitionIo {
            storage,
            identity,
            job,
            gate,
            quiescence,
        } = captured;
        slot.identity.set(Some(identity));
        *slot.resources.borrow_mut() = Some(job.retain_resources());
        *slot.gate.borrow_mut() = gate;
        *slot.quiescence.borrow_mut() = Some(Rc::clone(&quiescence));
        slot.state.set(SlotState::Running);
        slot.elapsed.set(Duration::ZERO);
        self.counters.active.set(self.counters.active.get() + 1);
        let marker = InterruptionMarker {
            slot: Rc::clone(&slot),
            interrupted: Rc::clone(&self.interrupted),
            counters: Rc::clone(&self.counters),
        };
        let ready = Rc::clone(&self.ready);
        let counters = Rc::clone(&self.counters);
        #[cfg(test)]
        let execution_gate = self.execution_gate.borrow_mut().take();
        let runtime = bus.clone();
        bus.spawn(async move {
            #[cfg(test)]
            if let Some(execution_gate) = execution_gate {
                execution_gate
                    .await
                    .expect("test releases captured file job");
            }
            let result = job.execute_with_storage(&storage, &runtime).await;
            if slot.state.get() == SlotState::Interrupted {
                return;
            }
            *slot.result.borrow_mut() = Some(result);
            slot.state.set(SlotState::Queued);
            counters.active.set(counters.active.get() - 1);
            counters.queued.set(counters.queued.get() + 1);
            ready.completions.borrow_mut().push_back(PartitionIoToken {
                slot: index,
                identity,
            });
            if let Some(waker) = ready.waker.borrow().as_ref() {
                waker.wake_by_ref();
            }
            drop(marker);
        });
    }

    pub(crate) async fn recv(&self) -> PartitionIoToken {
        poll_fn(|context| {
            self.register_waker(context.waker());
            self.try_recv().map_or(Poll::Pending, Poll::Ready)
        })
        .await
    }

    pub(crate) fn try_recv(&self) -> Option<PartitionIoToken> {
        self.ready.completions.borrow_mut().pop_front()
    }

    pub(crate) fn take_result(&self, token: PartitionIoToken) -> Option<PartitionIoResult> {
        let slots = self.slots.borrow();
        let slot = slots.get(token.slot)?.as_ref()?;
        if slot.identity.get() != Some(token.identity) || slot.state.get() != SlotState::Queued {
            return None;
        }
        let result = slot.result.borrow_mut().take()?;
        slot.state.set(SlotState::Settled);
        self.counters.queued.set(self.counters.queued.get() - 1);
        Some(result)
    }

    pub(crate) fn settle(&self, token: PartitionIoToken, retain: bool) {
        let slot = self.slots.borrow()[token.slot].clone();
        let Some(slot) = slot.filter(|slot| {
            slot.identity.get() == Some(token.identity) && slot.state.get() == SlotState::Settled
        }) else {
            return;
        };
        if let Some(guard) = slot.gate.borrow_mut().take() {
            guard.release();
        }
        let _: Option<PartitionIoResources<SB>> = slot.resources.borrow_mut().take();
        if let Some(quiescence) = slot.quiescence.borrow_mut().take() {
            quiescence.settle(token.identity);
        }
        if !retain {
            self.release(token.slot);
        }
    }

    pub(crate) fn release(&self, index: usize) {
        let mut slots = self.slots.borrow_mut();
        if let Some(slot) = slots[index]
            .take_if(|slot| matches!(slot.state.get(), SlotState::Reserved | SlotState::Settled))
        {
            self.charged.set(self.charged.get() - slot.charge);
            self.wake_capacity_waiter();
        }
    }

    pub(crate) fn retained(
        &self,
        namespace: IggyNamespace,
        incarnation: PartitionIncarnation,
    ) -> Option<PartitionIoToken> {
        self.slots
            .borrow()
            .iter()
            .enumerate()
            .find_map(|(index, slot)| {
                let slot = slot.as_ref()?;
                (slot.namespace == namespace
                    && slot.incarnation == incarnation
                    && slot.state.get() == SlotState::Settled)
                    .then(|| {
                        slot.identity.get().map(|identity| PartitionIoToken {
                            slot: index,
                            identity,
                        })
                    })
                    .flatten()
            })
    }

    pub(crate) fn set_timeout(&self, timeout: Duration) {
        self.timeout.set(timeout);
    }

    pub(crate) fn tick(&self) {
        let timeout = self.timeout.get();
        if timeout.is_zero() {
            return;
        }
        // Count injected pump ticks, not wall time, so tests drive the deadline
        // deterministically. The simulator never sets it, so it stays disabled there.
        // A timed-out writer keeps its lease and allocation charge until shutdown.
        for slot in self.slots.borrow().iter().flatten() {
            if slot.state.get() != SlotState::Running {
                continue;
            }
            let elapsed = slot
                .elapsed
                .get()
                .saturating_add(crate::CONSENSUS_TICK_INTERVAL);
            slot.elapsed.set(elapsed);
            if elapsed >= timeout {
                tracing::error!(
                    namespace_raw = slot.namespace.inner(),
                    "partition file job timed out; fencing its owner"
                );
                if slot.interrupt(&self.interrupted, &self.counters) {
                    let _: u64 = self.counters.timeouts.inc();
                }
            }
        }
    }

    pub(crate) fn interrupted(&self) -> Vec<PartitionIoIdentity> {
        if !self.interrupted.replace(false) {
            return Vec::new();
        }
        self.slots
            .borrow()
            .iter()
            .flatten()
            .filter(|slot| slot.state.get() == SlotState::Interrupted)
            .filter_map(|slot| slot.identity.get())
            .collect()
    }

    pub(crate) fn outstanding(&self) -> usize {
        self.slots
            .borrow()
            .iter()
            .flatten()
            .filter(|slot| slot.state.get() != SlotState::Interrupted)
            .count()
    }

    pub(crate) fn close(&self) {
        self.closed.set(true);
        let _: Option<Waker> = self.ready.waker.borrow_mut().take();
    }

    pub(crate) fn record_metrics(&self, metrics: &crate::metrics::ShardMetrics) {
        metrics.set_partition_io(
            self.counters.active.get(),
            self.counters.queued.get(),
            self.charged.get(),
            self.wait_depth(),
            self.counters.quarantined.get(),
        );
    }

    pub(crate) fn wait_depth(&self) -> usize {
        self.ready.present.borrow().len()
    }
}

impl<B: MessageBus + 'static, MJ, S, M, T, SB: SuperblockStore + 'static>
    IggyShard<B, MJ, S, M, T, SB>
where
    MJ: crate::JournalHandle,
    MJ::Target: journal::Journal<
            Entry = server_common::Message<iggy_binary_protocol::PrepareHeader>,
            Header = iggy_binary_protocol::PrepareHeader,
        >,
    M: crate::RestorableMetadataStm,
    T: crate::ShardsTable,
{
    pub(crate) fn accept_partition_io_completion(&self, token: PartitionIoToken) {
        let Some(result) = self.partition_io.take_result(token) else {
            return;
        };
        let retained = if let Some(partition) = self
            .plane
            .partitions()
            .get_io_owner(&token.identity.namespace)
            .filter(|partition| partition.incarnation() == token.identity.incarnation)
        {
            // Count the first settled trim, not subsequent cleanup attempts.
            // Tombstoned owners discard this completion instead of applying it.
            let removed = token.identity.continuation
                == partitions::PartitionIoContinuation::Retention
                && result.retention_trim_settled()
                && !self
                    .plane
                    .partitions()
                    .is_tombstoned(&token.identity.namespace);
            if let Err(error) = partition.accept_io(token.identity, result) {
                tracing::error!(namespace_raw = token.identity.namespace.inner(), %error, "partition I/O acceptance failed");
            } else if removed {
                self.metrics.record_retention_removal();
            }
            self.stage_wanted_upload(token.identity.namespace, partition);
            self.stage_long_term_change(token.identity.namespace, partition);
            // A retention removal keeps the served offers, so a cleanup retry
            // can unlink a file that one of them still names. The bytes that a
            // requester already pulled from it stay valid: it checks each
            // artifact against the manifest checksum before it stages it. A
            // chunk read of the unlinked file fails and restarts that pull. An
            // eviction drops the offers, so its retries touch only files that
            // no current offer names.
            if token.identity.continuation == partitions::PartitionIoContinuation::Retention {
                self.drop_removed_segment_state(token.identity.namespace, partition);
            } else if token.identity.continuation == partitions::PartitionIoContinuation::Eviction {
                self.drop_partition_transfer_state(token.identity.namespace, partition);
            }
            partition.retains_io_reservation(token.identity)
        } else {
            drop(result);
            false
        };
        self.partition_io.settle(token, retained);
    }

    /// Bounded completion and continuation service after each ordinary pump event.
    pub(crate) async fn service_partition_io(&self)
    where
        B: Clone,
    {
        if let Some(token) = self.partition_io.try_recv() {
            self.accept_partition_io_completion(token);
            self.cooperate().await;
        }
        for identity in self.partition_io.interrupted() {
            if let Some(partition) = self.plane.partitions().get_io_owner(&identity.namespace) {
                partition.interrupt_io(identity);
            }
            self.cooperate().await;
        }
        let Some((namespace, incarnation)) = self.partition_io.head() else {
            return;
        };
        let partitions = self.plane.partitions();
        let Some(partition) = partitions
            .get_io_owner(&namespace)
            .filter(|partition| partition.incarnation() == incarnation)
        else {
            self.partition_io.pop_ready(namespace, incarnation);
            if let Some(token) = self.partition_io.retained(namespace, incarnation) {
                self.partition_io.release(token.slot);
            }
            return;
        };
        let step = partition.resume_io(partitions.config()).await;
        self.stage_wanted_upload(namespace, partition);
        self.stage_long_term_change(namespace, partition);
        if let Some(token) = self.partition_io.retained(namespace, incarnation)
            && !partition.retains_io_reservation(token.identity)
        {
            self.partition_io.release(token.slot);
        }
        match step {
            partitions::PartitionIoStep::WireActions(mut actions) => {
                actions.retain(|action| {
                    if !matches!(action, VsrAction::SendCommitReply { .. }) {
                        return true;
                    }
                    crate::commit_batch::queue_commit_reply(
                        &self.reply_outbox,
                        partition.consensus(),
                        action,
                        self.node_handoff_state().partition_reply_flags(partition),
                    );
                    false
                });
                crate::dispatch_partition_wire_actions_batched::<B, _, MJ, _>(
                    partition.consensus(),
                    partition,
                    actions,
                    Some(&self.commit_outbox),
                )
                .await;
                self.partition_io.continue_ready(namespace, incarnation);
            }
            partitions::PartitionIoStep::TransferReady => {
                self.partition_io.pop_ready(namespace, incarnation);
                self.on_partition_transfer_progress(namespace.inner()).await;
            }
            partitions::PartitionIoStep::InstallFinished { peer, outcome } => {
                self.partition_io.pop_ready(namespace, incarnation);
                self.drop_partition_transfer_state(namespace, partition);
                self.finish_partition_install(namespace.inner(), peer, outcome)
                    .await;
                self.partition_io.reschedule(namespace, incarnation);
            }
            partitions::PartitionIoStep::QuarantineFinished(outcome) => {
                self.on_partition_quarantine_finished(namespace, incarnation, outcome);
            }
            partitions::PartitionIoStep::ViewApplied { actions, peer } => {
                self.on_partition_view_applied(namespace, incarnation, partition, actions, peer)
                    .await;
            }
            partitions::PartitionIoStep::Transition(message) => {
                self.on_message(message).await;
                self.partition_io.continue_ready(namespace, incarnation);
            }
            partitions::PartitionIoStep::PrimaryTransfer(request) => {
                self.apply_primary_transfer(namespace, request).await;
                self.partition_io.continue_ready(namespace, incarnation);
            }
            partitions::PartitionIoStep::Progress => {
                self.partition_io.continue_ready(namespace, incarnation);
            }
            partitions::PartitionIoStep::Pending => {
                self.partition_io.pop_ready(namespace, incarnation);
            }
            partitions::PartitionIoStep::Ready(plan) => {
                if self
                    .dispatch_partition_io_plan(namespace, incarnation, partition, plan)
                    .is_break()
                {
                    return;
                }
            }
        }
        self.cooperate().await;
    }

    /// Ask the reconciler to drop a partition whose quarantine ended, or log
    /// why the quarantine failed.
    fn on_partition_quarantine_finished(
        &self,
        namespace: IggyNamespace,
        incarnation: PartitionIncarnation,
        outcome: std::io::Result<Option<String>>,
    ) {
        self.partition_io.pop_ready(namespace, incarnation);
        match outcome {
            Ok(directory) => {
                tracing::warn!(
                    namespace_raw = namespace.inner(),
                    ?directory,
                    "fenced partition writers settled and quarantine completed"
                );
                self.enqueue_reconcile_op(crate::ReconcileOp::ConfirmRemove { namespace });
                let _: bool = self.signal_reconcile_wake();
            }
            Err(error) => {
                tracing::error!(namespace_raw = namespace.inner(), %error, "quarantine failed; retaining tombstone and files");
            }
        }
    }

    /// Go on with a partition whose deferred view truncation cut its log:
    /// adopt the view of `peer`, or advance its own pending view when `peer`
    /// is `None`.
    async fn on_partition_view_applied(
        &self,
        namespace: IggyNamespace,
        incarnation: PartitionIncarnation,
        partition: &mut IggyPartition<B, SB>,
        actions: Vec<VsrAction>,
        peer: Option<u8>,
    ) {
        let pending = partition.consensus().pending_view_log();
        crate::reconcile_partition_view_divergence(self.id, partition, pending.as_ref()).await;
        if let Some(peer) = peer {
            if partition.consensus().view_log_unproven() {
                let _: bool = self.maybe_request_partition_repair(partition, peer).await;
            } else {
                // As `on_partition_start_view` does after it reconciles: the
                // fence armed for the view's window withholds the PrepareOks
                // that this adoption owes until a proof lifts it.
                if partition.view_fenced() {
                    let truncating = partition.view_truncation_pending();
                    let _: Option<partitions::ViewWindowVerdict> =
                        partition.prove_view_window().await;
                    if !truncating && partition.view_truncation_pending() {
                        partition.defer_view_adoption(actions, peer);
                        self.partition_io.continue_ready(namespace, incarnation);
                        return;
                    }
                }
                self.finish_partition_view_adoption(namespace, peer, actions)
                    .await;
            }
        } else {
            self.advance_pending_partition_view(namespace).await;
        }
        self.partition_io.continue_ready(namespace, incarnation);
    }

    /// Reserve a slot for `plan` and start its file job. `Break` when the lane
    /// has no room for it: the partition then waits for capacity.
    fn dispatch_partition_io_plan(
        &self,
        namespace: IggyNamespace,
        incarnation: PartitionIncarnation,
        partition: &mut IggyPartition<B, SB>,
        plan: PartitionIoPlan,
    ) -> ControlFlow<()>
    where
        B: Clone,
    {
        let Some(index) =
            self.partition_io
                .try_reserve(namespace, incarnation, plan.allocation_charge)
        else {
            self.partition_io.wait_for_capacity(namespace, incarnation);
            return ControlFlow::Break(());
        };
        self.partition_io.pop_ready(namespace, incarnation);
        match partition.capture_io(plan, self.plane.partitions().config()) {
            Ok(Some(captured)) => {
                if plan.continuation == partitions::PartitionIoContinuation::Retention {
                    self.drop_removed_segment_state(namespace, partition);
                } else if matches!(
                    plan.continuation,
                    partitions::PartitionIoContinuation::Eviction
                        | partitions::PartitionIoContinuation::Install
                ) {
                    self.drop_partition_transfer_state(namespace, partition);
                }
                self.partition_io.dispatch(index, captured, &self.bus);
            }
            Ok(None) => {
                self.partition_io.release(index);
                self.partition_io.reschedule(namespace, incarnation);
            }
            Err(error) => {
                self.partition_io.release(index);
                tracing::error!(namespace_raw = namespace.inner(), %error, "partition I/O capture failed");
                partition.reject_io_capture(plan.continuation, error);
            }
        }
        ControlFlow::Continue(())
    }
}

struct InterruptionMarker<SB> {
    slot: Rc<PartitionIoSlot<SB>>,
    interrupted: Rc<Cell<bool>>,
    counters: Rc<IoCounters>,
}

impl<SB> Drop for InterruptionMarker<SB> {
    fn drop(&mut self) {
        let _: bool = self.slot.interrupt(&self.interrupted, &self.counters);
    }
}

#[cfg(test)]
mod tests;
