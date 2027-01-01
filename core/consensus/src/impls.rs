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

use crate::GroupConfiguration;
use crate::LearnerSet;
use crate::is_empty_vote;
use crate::oneshot::{self, Receiver, Sender};
use crate::peer_incarnations::PeerIncarnations;
use crate::vsr_timeout::{HeartbeatSchedule, TimeoutManager};
use crate::{
    Consensus, DvcQuorumArray, DvcSuffix, HistoryCertificate, IgnoreReason, MergedLog, Pipeline,
    PlaneKind, Project, ReplicaSet, seal_prepare_checksum,
};
use bit_set::BitSet;
use clock::{Clock, IggySystemClock};
use iggy_binary_protocol::requests::consumer_offsets::{
    PREPARED_OFFSET_OVERHEAD, PREPARED_OFFSET_TAG,
};
use iggy_binary_protocol::{
    Command, CommitEntry, ConsensusHeader, GenericHeader, HeartbeatState, Operation, PrepareHeader,
    PrepareOkHeader, ReplyHeader, RoutedRequestHeader, prepare_body_checksum,
};
use iggy_common::IggyTimestamp;
use message_bus::{ClientKind, IggyMessageBus, MessageBus};
use server_common::Message;
use server_common::poll::AutoCommitReservation;
use std::cell::{Cell, RefCell};
use std::collections::{HashSet, VecDeque};
use std::num::NonZeroU64;
use std::ops::{Deref, DerefMut};
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

mod commit;
mod construction;
mod history;
mod prepare_ok;
mod state;
mod timers;
mod view_change;
mod view_log;

/// Configuration installs this process made, so work queued before an
/// install carries a lower stamp than the install itself.
static CONFIGURATION_INSTALLS: AtomicU64 = AtomicU64::new(0);

/// The member index a learner holds, which no member of any group has.
const LEARNER_MEMBER: u8 = u8::MAX;

/// Wakes the owner of a replica when its loopback queue of self-addressed
/// messages goes from empty to non-empty, so the owner drains it.
#[derive(Clone)]
pub struct LoopbackNotifier(Rc<dyn Fn()>);

impl LoopbackNotifier {
    /// Notifier that calls `notify` on each wake.
    pub fn new(notify: impl Fn() + 'static) -> Self {
        Self(Rc::new(notify))
    }

    fn notify(&self) {
        self.0();
    }
}

impl std::fmt::Debug for LoopbackNotifier {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("LoopbackNotifier")
    }
}

/// Injected time source for primary-stamped prepare timestamps.
///
/// The consensus core never reads the wall clock directly,
/// so a deterministic host (the simulator) can substitute virtual time
/// and make prepare timestamps a pure function of the seed.
/// of the seed. Production defaults to [`IggySystemClock`] through
/// [`VsrConsensus::new`]; only tests and the simulator construct one
/// explicitly via [`VsrConsensus::with_clock`].
///
/// The clock is type-erased behind `Rc<dyn Clock>` deliberately, to avoid
/// threading a clock generic through every `VsrConsensus<B, P>` call site. The
/// one vtable dispatch it costs per stamp is negligible next to the WAL append
/// each prepare already performs.
#[derive(Clone)]
pub struct ConsensusClock(Rc<dyn Clock<Realtime = IggyTimestamp>>);

impl ConsensusClock {
    /// Clock that reads `clock`.
    #[must_use]
    pub fn new(clock: Rc<dyn Clock<Realtime = IggyTimestamp>>) -> Self {
        Self(clock)
    }

    /// Clock that reads the wall clock of the host.
    #[must_use]
    pub fn system() -> Self {
        Self(Rc::new(IggySystemClock))
    }

    fn realtime(&self) -> IggyTimestamp {
        self.0.realtime()
    }
}

/// Clock frozen at one realtime reading, in microseconds.
#[cfg(test)]
pub struct FixedClock(pub u64);

#[cfg(test)]
impl Clock for FixedClock {
    type Realtime = IggyTimestamp;

    fn realtime(&self) -> Self::Realtime {
        IggyTimestamp::from(self.0)
    }
}

impl std::fmt::Debug for ConsensusClock {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ConsensusClock")
    }
}

/// Hands out op numbers for prepares.
pub trait Sequencer {
    /// The op number.
    type Sequence;
    /// Get the current sequence number
    fn current_sequence(&self) -> Self::Sequence;

    /// Allocate the next sequence number.
    fn next_sequence(&self) -> Self::Sequence;

    /// Update the current sequence number.
    fn set_sequence(&self, sequence: Self::Sequence);
}

/// The sequencer of one replica: the op of its latest prepare.
#[derive(Debug)]
pub struct LocalSequencer {
    op: Cell<u64>,
}

impl LocalSequencer {
    /// Sequencer whose latest op is `initial_op`.
    #[must_use]
    pub const fn new(initial_op: u64) -> Self {
        Self {
            op: Cell::new(initial_op),
        }
    }
}

impl Sequencer for LocalSequencer {
    type Sequence = u64;

    fn current_sequence(&self) -> Self::Sequence {
        self.op.get()
    }

    #[expect(
        clippy::expect_used,
        reason = "op numbers grow by one per prepare and never reach `u64::MAX`"
    )]
    fn next_sequence(&self) -> Self::Sequence {
        let current = self.current_sequence();
        let next = current.checked_add(1).expect("sequence number overflow");
        self.set_sequence(next);
        next
    }

    fn set_sequence(&self, sequence: Self::Sequence) {
        self.op.set(sequence);
    }
}

/// Default in-flight prepare-queue depth.
///
/// [`LocalPipeline::new`] uses it, and the server config default
/// (`DEFAULT_METADATA_PREPARE_QUEUE_DEPTH`) is static-asserted equal to it at
/// bootstrap. Operators raise the running bound via `[metadata]
/// prepare_queue_depth`; the pipeline then carries its own capacity (see
/// [`LocalPipeline::with_capacities`]).
///
/// Sized to absorb a synchronized client burst (the 20-way concurrent-creation
/// race tests across TCP/QUIC/WebSocket) without `PipelineFull`-rejecting
/// clients that cannot replay in time; a depth of 8 wedged the QUIC burst even
/// in release. Stays well under the journal's slot count and the inbox headroom.
pub const PIPELINE_PREPARE_QUEUE_MAX: usize = 32;

/// Max accepted-but-not-yet-prepared requests buffered behind a full
/// prepare queue. Beyond this, requests drop and the client retries.
pub const PIPELINE_REQUEST_QUEUE_MAX: usize = 64;

/// Maximum number of replicas in a cluster.
pub const REPLICAS_MAX: usize = 32;

/// Ceiling on [`VsrConsensus::quorum_replication`].
///
/// Past three acks marginal durability is small and every extra ack sits on the
/// commit path, so wide clusters spend the difference on the view-change quorum.
pub const QUORUM_REPLICATION_MAX: usize = 3;

/// How long a member may trail its primary's commit point before the partition
/// counts as under-replicated: Kafka's `replica.lag.time.max.ms` default.
pub const MEMBER_LAG_MAX: Duration = Duration::from_secs(30);

/// Replicas of a `replica_count` group that must ack before an op is committed.
///
/// Capped at [`QUORUM_REPLICATION_MAX`] to keep a wide group's commit path
/// cheap; the view-change quorum grows so the two still sum above the count.
#[must_use]
pub const fn quorum_replication(replica_count: u8) -> usize {
    if replica_count == 2 {
        // =1 would intersect, but =2 keeps a two-replica group durable.
        return 2;
    }
    let half_rounded_up = (replica_count as usize).div_ceil(2);
    if half_rounded_up < QUORUM_REPLICATION_MAX {
        half_rounded_up
    } else {
        QUORUM_REPLICATION_MAX
    }
}

/// Replicas of a `replica_count` group that must send a `DoViewChange` before a
/// view can start.
///
/// Pays for the cheaper replication quorum, which is the far hotter path.
#[must_use]
pub const fn quorum_view_change(replica_count: u8) -> usize {
    if replica_count == 2 {
        // Avoids a single-replica view change special case.
        return 2;
    }
    replica_count as usize - quorum_replication(replica_count) + 1
}

/// Nacks of a `replica_count` group that prove an op was never committed, so a
/// new primary may truncate it.
///
/// Sized so a nack quorum and a replication quorum cannot both exist for one
/// op. This is what makes truncation safe, so it is the one quorum that must
/// never be loosened.
#[must_use]
pub const fn quorum_nack_prepare(replica_count: u8) -> usize {
    replica_count as usize - quorum_replication(replica_count) + 1
}

/// Headers a `DoViewChange` may carry, and so the widest uncommitted suffix a
/// view change can reason about.
///
/// Pinned by the wire: `DoViewChangeHeader`'s nack and present bitsets are one
/// `u128` each, one bit per entry. The suffix spans `commit_max..=op`, bounded by
/// `prepare_queue_max`, so capping that depth here keeps every suffix addressable.
pub const DVC_HEADERS_MAX: usize = 128;

/// Deepest prepare queue any node in the cluster may be configured with.
///
/// One less than [`DVC_HEADERS_MAX`]: the suffix spans `commit..=op` and the head
/// needs the reserved slot. Config ceilings and [`LocalPipeline::with_capacities`]
/// both enforce it, so it holds for a peer as well as for this node.
pub const PREPARE_QUEUE_CEILING: usize = DVC_HEADERS_MAX - 1;

/// Unanswered `RequestStartView` probes tolerated before a recovering
/// replica gives up waiting for a settled primary and falls back to an
/// election (a full-cluster restart leaves nobody able to answer).
pub const PROBE_ATTEMPTS_MAX: u32 = 5;

/// Maximum number of clients tracked in the clients table.
/// New sessions are refused at capacity; ended sessions retain protection until retirement.
pub const CLIENTS_TABLE_MAX: usize = 8192;

/// Default live dedup entries per PARTITION consensus group.
///
/// Far below [`CLIENTS_TABLE_MAX`] because this budget is per group rather than
/// per node: the worst case scales with partition count, so it is sized to the
/// producers one partition sees. Pinned against the
/// `[partition] dedup_clients_max` default by a bootstrap assert.
pub const PARTITION_DEDUP_CLIENTS_MAX: usize = 4096;

/// Admission order on one partition owner. It is never replicated or recovered.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct LocalRequestOrder(pub NonZeroU64);

/// One in-flight prepare: its header, the acks it collected, and the
/// in-process waiter of its reply.
#[derive(Debug)]
pub struct PipelineEntry {
    /// Header of the prepare.
    pub header: PrepareHeader,
    /// Admission order on this partition owner, carried over from its request.
    /// `None` when the prepare did not pass local admission, for example one
    /// rebuilt from the journal.
    pub local_order: Option<LocalRequestOrder>,
    /// Bitmap of replicas that have acknowledged this prepare.
    pub ok_from_replicas: BitSet<u32>,
    /// Whether we've received a quorum of `prepare_ok` messages.
    pub ok_quorum_received: bool,
    /// In-process reply subscriber. `None` = network path (`message_bus`);
    /// `Some` = in-server awaiter. Set by [`Self::with_subscriber`], taken
    /// by commit handler via [`Self::take_reply_sender`]. Drop wakes
    /// receiver with `Canceled` (view-change reset, eviction, commit fail).
    pub(crate) reply_sender: Option<Sender<Message<ReplyHeader>>>,
}

impl PipelineEntry {
    /// Entry without subscriber (network path).
    #[must_use]
    pub fn new(header: PrepareHeader) -> Self {
        Self {
            header,
            local_order: None,
            ok_from_replicas: BitSet::with_capacity(REPLICAS_MAX),
            ok_quorum_received: false,
            reply_sender: None,
        }
    }

    /// Entry paired with a fresh receiver, wakes when this prepare commits.
    ///
    /// # Returns
    /// `(entry, receiver)`. Receiver resolves with reply, or `Err(Canceled)`
    /// if entry drops before commit.
    #[must_use]
    pub fn with_subscriber(header: PrepareHeader) -> (Self, Receiver<Message<ReplyHeader>>) {
        let (sender, receiver) = oneshot::channel();
        (Self::with_sender(header, sender), receiver)
    }

    /// Entry adopting an existing reply sender — used when a request that
    /// carried a subscriber through the request queue is promoted into a
    /// prepare slot, so the original in-process awaiter keeps its receiver.
    #[must_use]
    pub fn with_sender(header: PrepareHeader, sender: Sender<Message<ReplyHeader>>) -> Self {
        Self {
            header,
            local_order: None,
            ok_from_replicas: BitSet::with_capacity(REPLICAS_MAX),
            ok_quorum_received: false,
            reply_sender: Some(sender),
        }
    }

    /// Take reply sender; caller fires after slot update (slot-first ordering).
    /// Idempotent: subsequent calls return `None`.
    pub const fn take_reply_sender(&mut self) -> Option<Sender<Message<ReplyHeader>>> {
        self.reply_sender.take()
    }

    /// `true` iff the entry still owns a reply sender (in-process awaiter).
    /// Caller checks before [`Self::take_reply_sender`] so it can branch on
    /// the slot's network-vs-in-process role without consuming the sender.
    #[must_use]
    pub const fn has_reply_sender(&self) -> bool {
        self.reply_sender.is_some()
    }

    /// Record a `prepare_ok` from the given replica.
    /// Returns the new count of acknowledgments.
    pub fn add_ack(&mut self, replica: u8) -> usize {
        let _: bool = self.ok_from_replicas.insert(replica as usize);
        self.ok_from_replicas.count()
    }

    /// Check if we have an ack from the given replica.
    #[must_use]
    pub fn has_ack(&self, replica: u8) -> bool {
        self.ok_from_replicas.contains(replica as usize)
    }

    /// Get the number of acks received.
    #[must_use]
    pub fn ack_count(&self) -> usize {
        self.ok_from_replicas.count()
    }
}

/// Capacity held by a pending automatic commit.
#[derive(Debug)]
pub struct AutoCommitRequestContext {
    /// Keeps this request's consumer key occupied through promotion and staging.
    pub reservation: AutoCommitReservation,
}

/// Accepted request waiting in `request_queue` for a prepare slot.
#[derive(Debug)]
pub struct RequestEntry {
    /// Admission order on this partition owner. `None` until the owner queues
    /// the request.
    pub local_order: Option<LocalRequestOrder>,
    /// Automatic commit context owned by this entry until promotion or removal.
    auto_commit: Option<AutoCommitRequestContext>,
    /// The request as routed to this group.
    pub message: Message<RoutedRequestHeader>,
    /// When the request was parked, in microseconds from the consensus-injected
    /// clock ([`VsrConsensus::clock_realtime_micros`]). `0` until
    /// [`VsrConsensus::push_queued_request`] stamps it, which is the only path
    /// that parks an entry in production.
    ///
    /// Read through [`Self::queue_wait_micros`] at promotion, never by subtracting
    /// directly: the queue wait is what age-based shedding filters on and the
    /// queueing half of end-to-end commit latency.
    ///
    /// Deliberately the plain clock read rather than
    /// [`VsrConsensus::next_monotonic_timestamp`]: this must not consume the
    /// prepare-stamping monotonic sequence, or parking a request would perturb
    /// the timestamps replicated to every backup.
    pub received_at: u64,
    /// In-process reply subscriber, carried through the queue so promotion
    /// can hand it to the pipeline entry (see [`PipelineEntry::with_sender`]).
    /// `None` = network path. Dropping a queued entry (view-change reset,
    /// preflight rejection at promotion) wakes the receiver with `Canceled`.
    pub(crate) reply_sender: Option<Sender<Message<ReplyHeader>>>,
}

impl RequestEntry {
    /// Build an automatic commit entry that owns its capacity guard.
    /// The context must match the consumer key encoded in `message`.
    #[must_use]
    pub fn with_auto_commit(
        message: Message<RoutedRequestHeader>,
        context: AutoCommitRequestContext,
    ) -> Self {
        let mut entry = Self::new(message);
        entry.auto_commit = Some(context);
        entry
    }

    /// Transfer the context without dropping its reservation.
    /// Promotion must retain the returned context through replication staging.
    pub const fn take_auto_commit(&mut self) -> Option<AutoCommitRequestContext> {
        self.auto_commit.take()
    }

    /// Inspect the context without acquiring another reservation.
    #[must_use]
    pub const fn auto_commit(&self) -> Option<&AutoCommitRequestContext> {
        self.auto_commit.as_ref()
    }

    /// Queued request on the network reply path: no in-process subscriber.
    #[must_use]
    pub const fn new(message: Message<RoutedRequestHeader>) -> Self {
        Self::with_sender(message, None)
    }

    /// Queued request paired with a fresh receiver that resolves when the
    /// promoted prepare commits (`Err(Canceled)` if the entry is dropped
    /// first). The in-process absorption path: a submit that arrives while
    /// the primary is mid-commit or the prepare queue is full parks here
    /// instead of being bounced with a transient error.
    #[must_use]
    pub fn with_subscriber(
        message: Message<RoutedRequestHeader>,
    ) -> (Self, Receiver<Message<ReplyHeader>>) {
        let (sender, receiver) = oneshot::channel();
        (Self::with_sender(message, Some(sender)), receiver)
    }

    /// Queued request carrying a sender the caller already owns, for a submit
    /// that parked before reaching a prepare slot. `None` is the network reply
    /// path; the other two constructors are this one with a fixed sender.
    #[must_use]
    pub const fn with_sender(
        message: Message<RoutedRequestHeader>,
        reply_sender: Option<Sender<Message<ReplyHeader>>>,
    ) -> Self {
        Self {
            auto_commit: None,
            local_order: None,
            message,
            received_at: 0,
            reply_sender,
        }
    }

    /// Take the reply sender for hand-off to the promoted pipeline entry.
    pub const fn take_reply_sender(&mut self) -> Option<Sender<Message<ReplyHeader>>> {
        self.reply_sender.take()
    }

    /// How long this request has waited, against a realtime reading taken now
    /// (`VsrConsensus::clock_realtime_micros`).
    ///
    /// Saturating, which is why this exists rather than a documented subtraction:
    /// the realtime clock can step backwards between park and promotion, and on
    /// `u64` a plain `now - received_at` wraps to ~1.8e19 micros, an age a shed would
    /// act on. `0` for an unstamped entry.
    #[must_use]
    pub const fn queue_wait_micros(&self, now: u64) -> u64 {
        now.saturating_sub(self.received_at)
    }
}

impl<B, P> VsrConsensus<B, P>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry, Request = RequestEntry>,
{
    /// Park a request that could not take a prepare slot, stamping its arrival
    /// time so the promotion side can measure how long it waited.
    ///
    /// # Errors
    /// The entry itself, when the request queue is at its depth bound.
    pub fn push_queued_request(&self, mut entry: RequestEntry) -> Result<(), RequestEntry> {
        entry.received_at = self.clock_realtime_micros();
        self.pipeline_used.set(true);
        self.pipeline.borrow_mut().push_request(entry)
    }
}

impl<B, P> VsrConsensus<B, P>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    /// Client slots that retry protection may use: the committed capacity of
    /// `table`, or, before the log commits one, the capacity the head prepare
    /// carries.
    #[must_use]
    pub fn retry_capacity(&self, table: &crate::ClientTable) -> usize {
        if table.capacity_committed() {
            return table.capacity();
        }
        self.pipeline
            .borrow()
            .head()
            .filter(|entry| entry.header.retry_capacity != 0)
            .map_or_else(
                || table.capacity(),
                |entry| entry.header.retry_capacity as usize,
            )
    }

    /// Both queues own reservations. Clearing or refusing an entry releases it
    /// automatically, and a commit replaces its reservation with live protection.
    #[must_use]
    pub fn has_retry_capacity(&self, table: &crate::ClientTable, client: u128) -> bool {
        if table.contains(client) || message_bus::is_auto_commit_client(client) {
            return true;
        }
        let capacity = self.retry_capacity(table);
        {
            let pipeline = self.pipeline.borrow();
            // Queue lengths bound distinct reservations without scanning either queue.
            if pipeline.len() + pipeline.request_queue_len()
                < capacity.saturating_sub(table.count())
            {
                return true;
            }
        }
        self.retry_slots(table).admit(table, client)
    }

    /// The slots of retry protection that the requests in either queue
    /// reserve, beside those of `table`, for a caller that predicts which of
    /// the requests that reach the queues later get one.
    #[must_use]
    pub fn retry_slots(&self, table: &crate::ClientTable) -> RetrySlots {
        let capacity = self.retry_capacity(table);
        let reserved = self
            .pipeline
            .borrow()
            .pending_client_ids()
            .filter(|candidate| RetrySlots::reserves(table, *candidate))
            .collect();
        RetrySlots { capacity, reserved }
    }
}

/// The slots of retry protection of a client table and the clients that hold
/// a reservation of one, see [`VsrConsensus::retry_slots`].
#[derive(Debug, Clone)]
pub struct RetrySlots {
    capacity: usize,
    reserved: HashSet<u128>,
}

impl RetrySlots {
    /// Whether a new request of `client` gets retry protection from
    /// `table`, as [`VsrConsensus::has_retry_capacity`] decides it once the
    /// requests that took a slot here are queued. One that gets it keeps its
    /// reservation here, so the next client finds that slot taken.
    pub fn admit(&mut self, table: &crate::ClientTable, client: u128) -> bool {
        if table.contains(client)
            || message_bus::is_auto_commit_client(client)
            || self.reserved.contains(&client)
        {
            return true;
        }
        if table.count() + self.reserved.len() >= self.capacity {
            return false;
        }
        if Self::reserves(table, client) {
            let _: bool = self.reserved.insert(client);
        }
        true
    }

    /// Whether a queued request of `client` holds a slot that `table` does
    /// not hold already.
    fn reserves(table: &crate::ClientTable, client: u128) -> bool {
        match ClientKind::of(client) {
            ClientKind::Reserved | ClientKind::Shared => false,
            ClientKind::External | ClientKind::Completion => !table.contains(client),
        }
    }
}

/// Outcome of [`VsrConsensus::rollback_pipelined_prepare`].
///
/// Only [`Self::Unwound`] mutates. Every refusal leaves the sequencer, parent
/// chain, and pipeline as it found them, so a caller can report one without
/// repairing anything.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareRollback {
    /// Sequencer, parent chain, and pipeline entry all restored. The op is free
    /// again and the next request reuses it.
    Unwound,
    /// Not primary now, so no pre-advance of this replica's own survives to undo.
    /// Either a backup that never pre-advanced (it advances only AFTER its append
    /// succeeds), or a demoted ex-primary whose claim the view-change reset already
    /// discarded.
    NotPreAdvanced,
    /// Refused: a view change ran while the append was parked, so the state this
    /// prepare pre-advanced is no longer its own. `view` is the current view.
    ///
    /// Still primary, and after a re-election the sequencer can sit at `header.op`
    /// again with a DIFFERENT prepare under it: `start_pending_view` rewinds to the
    /// merged head and the next request re-projects that number. Unwinding would pop
    /// a live entry, rewind beneath an op peers have journaled, and mint the op a
    /// third time. Hence the check ahead of the sequencer compare.
    Superseded {
        /// The current view.
        view: u32,
    },
    /// Refused: `sequence` no longer matches the failed op. Two directions, only
    /// the first with a sibling behind it, neither closable locally:
    ///
    /// - `> header.op`: a sibling is live and already chained to a prepare the WAL
    ///   will never hold, so unwinding would additionally hand out its op number.
    /// - `< header.op`: a state transfer or view change rewound beneath this op;
    ///   the pre-advance is simply gone.
    Overtaken {
        /// The op the sequencer holds now.
        sequence: u64,
    },
    /// Refused: the sequencer matches the failed op but the pipeline tail is a
    /// different prepare. The two move together everywhere else, so an invariant has
    /// already broken; release refuses rather than rewinding on numbers it just
    /// proved it cannot trust.
    TailMismatch,
}

/// A queued request whose operation can change during an in-place update.
pub struct QueuedRequestMut<'queue> {
    entry: &'queue mut RequestEntry,
    queued_commands: &'queue Cell<Option<usize>>,
    other_commands: Option<usize>,
}

impl Deref for QueuedRequestMut<'_> {
    type Target = RequestEntry;

    fn deref(&self) -> &Self::Target {
        self.entry
    }
}

impl DerefMut for QueuedRequestMut<'_> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        self.entry
    }
}

impl Drop for QueuedRequestMut<'_> {
    fn drop(&mut self) {
        let command = self.entry.message.header().operation == Operation::StateMachineCommand;
        self.queued_commands.set(
            self.other_commands
                .map(|count| count + usize::from(command)),
        );
    }
}

/// Two-queue pipeline: in-flight prepares + buffered requests.
#[derive(Debug)]
pub struct LocalPipeline {
    /// Uncommitted prepares; cap [`Self::prepare_queue_max`].
    prepare_queue: VecDeque<PipelineEntry>,
    /// Requests awaiting a prepare slot; cap [`Self::request_queue_max`].
    request_queue: VecDeque<RequestEntry>,
    /// Recount lazily after a retain or an update whose guard never returned.
    queued_commands: Cell<Option<usize>>,
    /// Depth bound for `prepare_queue`; [`PIPELINE_PREPARE_QUEUE_MAX`]
    /// unless the operator overrode it (`[metadata]` in the server
    /// config).
    prepare_queue_max: usize,
    /// Depth bound for `request_queue`; [`PIPELINE_REQUEST_QUEUE_MAX`]
    /// unless overridden alongside `prepare_queue_max`.
    request_queue_max: usize,
}

impl Default for LocalPipeline {
    fn default() -> Self {
        Self::new()
    }
}

impl LocalPipeline {
    /// Pipeline with the default depths, [`PIPELINE_PREPARE_QUEUE_MAX`] and
    /// [`PIPELINE_REQUEST_QUEUE_MAX`].
    #[must_use]
    pub fn new() -> Self {
        Self::with_capacities(PIPELINE_PREPARE_QUEUE_MAX, PIPELINE_REQUEST_QUEUE_MAX)
    }

    /// Pipeline with operator-tuned queue depths.
    ///
    /// Callers wiring this from config must keep the journal's
    /// checkpoint margin >= `prepare_queue_max`: up to a full prepare
    /// queue of already-pipelined ops appends while a forced checkpoint
    /// runs, and the margin is what guarantees them journal room (see
    /// `SnapshotCoordinator` in `core/metadata`).
    ///
    /// # Panics
    /// If a depth is zero, or if the prepare depth would let the uncommitted
    /// suffix outgrow what a `DoViewChange` can address.
    #[must_use]
    pub fn with_capacities(prepare_queue_max: usize, request_queue_max: usize) -> Self {
        assert!(
            prepare_queue_max > 0 && request_queue_max > 0,
            "pipeline queue depths must be non-zero \
             (prepare={prepare_queue_max}, request={request_queue_max})"
        );
        // Each `DoViewChange` bitset addresses one suffix entry with one bit of a
        // `u128`, and the suffix spans `commit..=op`. Deeper, and the builder clamps
        // its window from below, leaving undecidable ops and a stalled view change.
        // Config ceilings also enforce this; a stall is worth a loud boot.
        assert!(
            prepare_queue_max < DVC_HEADERS_MAX,
            "prepare queue depth {prepare_queue_max} would produce an uncommitted suffix wider \
             than a DoViewChange can address (max {})",
            DVC_HEADERS_MAX - 1,
        );
        // Grown on first use: most partitions of a large node stay idle, and
        // reserving both queues up front costs about 14 KB per partition.
        Self {
            prepare_queue: VecDeque::new(),
            request_queue: VecDeque::new(),
            queued_commands: Cell::new(Some(0)),
            prepare_queue_max,
            request_queue_max,
        }
    }

    /// Gives back the capacity of both queues that holds no entry, so an
    /// empty pipeline keeps no heap.
    pub fn shrink_to_fit(&mut self) {
        self.prepare_queue.shrink_to_fit();
        self.request_queue.shrink_to_fit();
    }

    #[must_use]
    pub(crate) const fn prepare_count(&self) -> usize {
        self.prepare_queue.len()
    }

    #[must_use]
    pub(crate) const fn prepare_queue_full(&self) -> bool {
        self.prepare_queue.len() >= self.prepare_queue_max
    }

    /// Requests parked behind a full prepare queue.
    #[must_use]
    pub const fn request_queue_len(&self) -> usize {
        self.request_queue.len()
    }

    /// Depth bound of the request queue.
    #[must_use]
    pub const fn request_queue_capacity(&self) -> usize {
        self.request_queue_max
    }

    /// Rebuilt entries have no local marker and precede new local requests.
    #[must_use]
    pub fn has_request_before(&self, order: LocalRequestOrder) -> bool {
        self.prepare_queue
            .iter()
            .any(|entry| entry.local_order.is_none_or(|admitted| admitted < order))
            || self
                .request_queue
                .iter()
                .any(|entry| entry.local_order.is_none_or(|admitted| admitted < order))
    }

    /// Whether the request queue is at its depth bound.
    #[must_use]
    pub const fn request_queue_full(&self) -> bool {
        self.request_queue.len() >= self.request_queue_max
    }

    /// Whether no request is parked.
    #[must_use]
    pub const fn request_queue_is_empty(&self) -> bool {
        self.request_queue.is_empty()
    }

    /// Buffer a request behind a full prepare queue.
    ///
    /// # Errors
    /// `Err(entry)` if request queue also full; caller drops, client retries.
    pub fn push_request(&mut self, entry: RequestEntry) -> Result<(), RequestEntry> {
        if self.request_queue_full() {
            return Err(entry);
        }
        if entry.message.header().operation == Operation::StateMachineCommand {
            self.queued_commands
                .update(|count| count.map(|value| value + 1));
        }
        self.request_queue.push_back(entry);
        Ok(())
    }

    /// Pop request-queue head. Called when a prepare commits and frees a slot.
    pub fn pop_request(&mut self) -> Option<RequestEntry> {
        let entry = self.request_queue.pop_front()?;
        if entry.message.header().operation == Operation::StateMachineCommand {
            self.queued_commands
                .update(|count| count.map(|value| value - 1));
        }
        Some(entry)
    }

    /// Whether a state machine command is parked behind the prepare queue.
    #[must_use]
    pub fn has_queued_commands(&self) -> bool {
        self.queued_command_count() != 0
    }

    /// The number of state machine commands parked behind the prepare queue.
    #[must_use]
    pub fn queued_command_count(&self) -> usize {
        self.queued_commands.get().unwrap_or_else(|| {
            let count = self
                .request_queue
                .iter()
                .filter(|entry| entry.message.header().operation == Operation::StateMachineCommand)
                .count();
            self.queued_commands.set(Some(count));
            count
        })
    }

    /// The parked requests, oldest first.
    pub fn pending_requests(&self) -> impl Iterator<Item = &RequestEntry> {
        self.request_queue.iter()
    }

    /// The last queued request that `matches`, to update in place.
    pub fn last_request_mut(
        &mut self,
        mut matches: impl FnMut(&RequestEntry) -> bool,
    ) -> Option<QueuedRequestMut<'_>> {
        let entry = self
            .request_queue
            .iter_mut()
            .rev()
            .find(|request| matches(request))?;
        let command = entry.message.header().operation == Operation::StateMachineCommand;
        let other_commands = self
            .queued_commands
            .take()
            .map(|count| count - usize::from(command));
        Some(QueuedRequestMut {
            entry,
            queued_commands: &self.queued_commands,
            other_commands,
        })
    }

    /// The oldest parked request.
    #[must_use]
    pub fn request_head(&self) -> Option<&RequestEntry> {
        self.request_queue.front()
    }

    /// True iff `prepare_queue` is full (NOT including `request_queue`).
    /// Callers branch on this between direct push and [`Self::push_request`].
    #[must_use]
    pub const fn is_full(&self) -> bool {
        self.prepare_queue_full()
    }

    /// Whether both queues are empty.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.prepare_queue.is_empty() && self.request_queue.is_empty()
    }

    /// Push a new entry to the pipeline.
    ///
    /// # Panics
    /// - If message queue is full.
    /// - If the message doesn't chain correctly to the previous entry.
    pub fn push(&mut self, entry: PipelineEntry) {
        assert!(!self.prepare_queue_full(), "prepare queue is full");

        let header = entry.header;

        if let Some(tail) = self.prepare_queue.back() {
            let tail_header = &tail.header;
            assert_eq!(
                header.op,
                tail_header.op + 1,
                "sequence must be sequential: expected {}, got {}",
                tail_header.op + 1,
                header.op
            );
            // No view ordering: `view` is outside the prepare identity and a
            // retransmit restamps it, so a chain rebuilt from the journal can step
            // down a view between two linked ops.
            assert_eq!(
                header.parent, tail_header.checksum,
                "parent must chain to previous checksum"
            );
        }

        self.prepare_queue.push_back(entry);
    }

    /// Pop the oldest message (after it's been committed).
    ///
    pub fn pop_message(&mut self) -> Option<PipelineEntry> {
        self.prepare_queue.pop_front()
    }

    /// Get the head (oldest) prepare.
    #[must_use]
    pub fn prepare_head(&self) -> Option<&PipelineEntry> {
        self.prepare_queue.front()
    }

    /// Get the tail (newest) prepare.
    #[must_use]
    pub fn prepare_tail(&self) -> Option<&PipelineEntry> {
        self.prepare_queue.back()
    }

    /// Drop every prepare at or above `from_op` from the tail of the prepare
    /// queue, preserving the consecutive-op invariant, and return how many
    /// entries were removed.
    pub fn truncate_prepares_from(&mut self, from_op: u64) -> usize {
        let mut removed = 0;
        while self
            .prepare_queue
            .back()
            .is_some_and(|entry| entry.header.op >= from_op)
        {
            let _: Option<PipelineEntry> = self.prepare_queue.pop_back();
            removed += 1;
        }
        removed
    }

    /// Drop the newest prepare when it is `op`, returning it.
    ///
    /// `None` (and no mutation) when the tail is a different op. The queue holds
    /// a consecutive run, so removing anything but the tail would punch a hole in
    /// it and break every `message_by_op` index computation; a caller whose op is
    /// no longer the tail has been overtaken and must not unwind.
    ///
    /// The one caller is the journal-append rollback
    /// ([`VsrConsensus::rollback_pipelined_prepare`]).
    pub fn remove_prepare_tail(&mut self, op: u64, checksum: u128) -> Option<PipelineEntry> {
        let tail = self.prepare_queue.back()?;
        if tail.header.op != op || tail.header.checksum != checksum {
            return None;
        }
        self.prepare_queue.pop_back()
    }

    /// Find a message by op number and checksum (immutable).
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`op` lies between the head and the tail, so `op - head_op` is below the queue depth"
    )]
    pub fn message_by_op_and_checksum(&self, op: u64, checksum: u128) -> Option<&PipelineEntry> {
        let head_op = self.prepare_queue.front()?.header.op;
        let tail_op = self.prepare_queue.back()?.header.op;

        // Verify consecutive ops invariant
        debug_assert_eq!(
            tail_op,
            head_op + self.prepare_queue.len() as u64 - 1,
            "prepare queue ops not consecutive"
        );

        if op < head_op || op > tail_op {
            return None;
        }

        let index = (op - head_op) as usize;
        let entry = self.prepare_queue.get(index)?;

        debug_assert_eq!(entry.header.op, op);

        if entry.header.checksum == checksum {
            Some(entry)
        } else {
            None
        }
    }

    /// Find a message by op number only.
    #[must_use]
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`usize` is 64 bits on every target the server builds for, so it holds any op distance"
    )]
    pub fn message_by_op(&self, op: u64) -> Option<&PipelineEntry> {
        let head_op = self.prepare_queue.front()?.header.op;

        if op < head_op {
            return None;
        }

        let index = (op - head_op) as usize;
        self.prepare_queue.get(index)
    }

    /// Get mutable reference to a message entry by op number.
    /// Returns None if op is not in the pipeline.
    #[expect(
        clippy::cast_possible_truncation,
        reason = "`usize` is 64 bits on every target the server builds for, so it holds any op distance"
    )]
    pub fn message_by_op_mut(&mut self, op: u64) -> Option<&mut PipelineEntry> {
        let head_op = self.prepare_queue.front()?.header.op;
        if op < head_op {
            return None;
        }
        let index = (op - head_op) as usize;
        if index >= self.prepare_queue.len() {
            return None;
        }
        self.prepare_queue.get_mut(index)
    }

    /// Get the entry at the head of the prepare queue (oldest uncommitted).
    #[must_use]
    pub fn head(&self) -> Option<&PipelineEntry> {
        self.prepare_queue.front()
    }

    /// True if either queue holds a message from `client`. Used by preflights
    /// for in-progress dedup; request_queue-only entries still count.
    #[must_use]
    pub fn has_message_from_client(&self, client: u128) -> bool {
        self.prepare_queue.iter().any(|p| p.header.client == client)
            || self
                .request_queue
                .iter()
                .any(|r| r.message.header().client == client)
    }

    /// True if either queue holds an entry of `operation`.
    #[must_use]
    pub fn holds_operation(&self, operation: Operation) -> bool {
        self.prepare_queue
            .iter()
            .any(|entry| entry.header.operation == operation)
            || self
                .request_queue
                .iter()
                .any(|entry| entry.message.header().operation == operation)
    }

    /// Verify pipeline invariants.
    ///
    /// # Panics
    /// If any invariant is violated.
    pub fn verify(&self) {
        // Check capacity limits
        assert!(self.prepare_queue.len() <= self.prepare_queue_max);
        assert!(self.request_queue.len() <= self.request_queue_max);

        // Verify prepare queue hash chain
        if let Some(head) = self.prepare_queue.front() {
            let mut expected_parent = head.header.parent;

            for (expected_op, entry) in (head.header.op..).zip(self.prepare_queue.iter()) {
                let header = &entry.header;

                assert_eq!(header.op, expected_op, "ops must be sequential");
                assert_eq!(header.parent, expected_parent, "must be hash-chained");

                expected_parent = header.checksum;
            }
        }
    }

    /// Clear both queues at view-change completion. New primary rebuilds
    /// prepares from journal; clients retry dropped requests via read-timeout.
    ///
    /// The buffers go too. Only a primary fills the queues, and only its
    /// heartbeat runs [`Self::shrink_to_fit`], so a replica that leaves the
    /// primary role here would keep them until it restarts.
    pub fn clear(&mut self) {
        self.prepare_queue = VecDeque::new();
        self.request_queue = VecDeque::new();
        self.queued_commands.set(Some(0));
    }

    /// Drop reply senders on all prepare entries; receivers wake with
    /// `Canceled`. Prepares survive (DVC log reconciliation), cleared at
    /// view-change *completion*. `request_queue` untouched, see
    /// [`Self::clear_request_queue`].
    pub fn cancel_all_subscribers(&mut self) {
        for entry in &mut self.prepare_queue {
            let _: Option<Sender<Message<ReplyHeader>>> = entry.reply_sender.take();
        }
    }

    /// Remove pending requests while preserving the order of those retained.
    /// Removed entries drop their reply senders and automatic commit reservations.
    /// Prepare entries are unaffected.
    pub fn retain_requests(&mut self, mut keep: impl FnMut(&RequestEntry) -> bool) {
        self.queued_commands.set(None);
        self.request_queue.retain(|request| keep(request));
    }

    /// Drop `request_queue` only; preserve `prepare_queue`. View-change reset.
    ///
    /// # Safety
    /// Without this, stale primary-era requests survive into the next view.
    /// If `drain_request_queue_into_prepares` fires pre-completion, those
    /// requests project via `pipeline_prepare_common`, which asserts
    /// `is_primary() && is_normal()` and panics the shard pump.
    pub fn clear_request_queue(&mut self) {
        self.request_queue.clear();
        self.queued_commands.set(Some(0));
    }
}

impl Pipeline for LocalPipeline {
    fn pending_request(
        &self,
        client_id: u128,
    ) -> Option<(u64, u64, iggy_binary_protocol::Operation)> {
        self.prepare_queue
            .iter()
            .find(|entry| entry.header.client == client_id)
            .map(|entry| {
                (
                    entry.header.session,
                    entry.header.request,
                    entry.header.operation,
                )
            })
            .or_else(|| {
                self.request_queue
                    .iter()
                    .find(|entry| entry.message.header().client == client_id)
                    .map(|entry| {
                        let header = entry.message.header();
                        (header.session, header.request, header.operation)
                    })
            })
    }
    type Entry = PipelineEntry;
    type Request = RequestEntry;

    fn pending_client_ids(&self) -> impl Iterator<Item = u128> {
        self.prepare_queue
            .iter()
            .map(|entry| entry.header.client)
            .chain(
                self.request_queue
                    .iter()
                    .map(|entry| entry.message.header().client),
            )
    }

    fn push(&mut self, entry: Self::Entry) {
        Self::push(self, entry);
    }

    fn pop(&mut self) -> Option<Self::Entry> {
        Self::pop_message(self)
    }

    fn remove_tail(&mut self, op: u64, checksum: u128) -> Option<Self::Entry> {
        Self::remove_prepare_tail(self, op, checksum)
    }

    fn truncate_prepares_from(&mut self, from_op: u64) -> usize {
        Self::truncate_prepares_from(self, from_op)
    }

    fn clear(&mut self) {
        Self::clear(self);
    }

    fn entry_by_op(&self, op: u64) -> Option<&Self::Entry> {
        Self::message_by_op(self, op)
    }

    fn entry_by_op_mut(&mut self, op: u64) -> Option<&mut Self::Entry> {
        Self::message_by_op_mut(self, op)
    }

    fn entry_by_op_and_checksum(&self, op: u64, checksum: u128) -> Option<&Self::Entry> {
        Self::message_by_op_and_checksum(self, op, checksum)
    }

    fn head(&self) -> Option<&Self::Entry> {
        Self::head(self)
    }

    fn is_full(&self) -> bool {
        Self::is_full(self)
    }

    fn is_empty(&self) -> bool {
        Self::is_empty(self)
    }

    fn len(&self) -> usize {
        self.prepare_count()
    }

    fn prepare_queue_max(&self) -> usize {
        self.prepare_queue_max
    }

    fn verify(&self) {
        Self::verify(self);
    }

    fn has_message_from_client(&self, client_id: u128) -> bool {
        Self::has_message_from_client(self, client_id)
    }

    fn cancel_all_subscribers(&mut self) {
        Self::cancel_all_subscribers(self);
    }

    fn clear_request_queue(&mut self) {
        Self::clear_request_queue(self);
    }

    fn push_request(&mut self, request: Self::Request) -> Result<(), Self::Request> {
        Self::push_request(self, request)
    }

    fn pop_request(&mut self) -> Option<Self::Request> {
        Self::pop_request(self)
    }

    fn request_queue_len(&self) -> usize {
        Self::request_queue_len(self)
    }

    fn shrink_to_fit(&mut self) {
        Self::shrink_to_fit(self);
    }
}

/// Protocol status of a replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    /// Serves its view: the primary prepares and the backups ack.
    Normal,
    /// A view change runs. No prepare is accepted.
    ViewChange,
    /// Rebuilds its state after a restart, before it joins a view.
    Recovering,
}

/// State-transfer progress, orthogonal to [`Status`].
///
/// A transferring replica stays a normal protocol participant (it adopts
/// views, votes, answers probes) but withholds `PrepareOk` and ignores live
/// prepares (`replicate_preflight` / `send_prepare_ok` gate on
/// [`Consensus::is_transferring`]) -- it must not vouch for state it is
/// about to replace.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StateTransferStage {
    /// No transfer in progress.
    Idle,
    /// Restarted into a cluster: waiting for the view probe to find a live
    /// primary to fetch from. The probe-exhausted election fallback proves
    /// full-cluster bootstrap instead and abandons the transfer (local
    /// recovery is then authoritative).
    AwaitingTarget,
    /// Target descriptor accepted; pulling artifact chunks.
    Fetching,
    /// Artifacts verified; installing.
    Installing,
}

impl StateTransferStage {
    /// Legal stage transitions; [`VsrConsensus::set_state_transfer_stage`]
    /// asserts against this so a mis-sequenced handler fails loudly instead
    /// of corrupting the install.
    #[must_use]
    pub const fn valid_transition(from: Self, to: Self) -> bool {
        matches!(
            (from, to),
            (Self::Idle, Self::AwaitingTarget)
                | (Self::AwaitingTarget, Self::Fetching | Self::Idle)
                | (
                    Self::Fetching,
                    Self::Installing | Self::AwaitingTarget | Self::Idle
                )
                | (Self::Installing, Self::Idle)
        )
    }
}

/// What a received `Commit` entry did, so the caller knows whether to
/// drain the journal or correct a stale peer.
#[derive(Debug, Clone, Copy)]
pub enum CommitOutcome {
    /// Stale, foreign, or wrong-status heartbeat, or an entry with an unknown
    /// heartbeat state. Send no reply.
    Ignored,
    /// Valid heartbeat without a new commit point. Reply for quorum liveness.
    Accepted,
    /// `commit_max` advanced; run `commit_journal`.
    Advanced,
    /// A replica is still heartbeating an older view in which it was
    /// primary; this replica is the current view's primary and should
    /// broadcast `StartView` so the stale replica adopts the view.
    RespondStartView,
}

impl CommitOutcome {
    /// Reply only to a heartbeat accepted from the current primary.
    #[must_use]
    pub const fn reply(self, entry: &CommitEntry) -> Option<VsrAction> {
        match self {
            Self::Accepted | Self::Advanced => Some(VsrAction::SendCommitReply {
                view: entry.view,
                group: entry.group,
                timestamp_monotonic: entry.timestamp_monotonic,
                target: entry.replica,
                configuration_epoch: entry.configuration_epoch,
                partition_incarnation: entry.partition_incarnation,
            }),
            Self::Ignored | Self::RespondStartView => None,
        }
    }
}

/// Actions to be taken by the caller after processing a VSR event.
#[derive(Debug, Clone)]
pub enum VsrAction {
    /// Send `StartViewChange` to all replicas.
    SendStartViewChange {
        /// The view to change to.
        view: u32,
        /// The consensus group.
        group: u64,
    },
    /// Send `DoViewChange` to primary.
    SendDoViewChange {
        /// The view to start.
        view: u32,
        /// Member index of the new view's primary.
        target: u8,
        /// Latest view in which the sender's log was normal.
        log_view: u32,
        /// Highest op in the sender's log.
        op: u64,
        /// Highest op the sender knows to be committed.
        commit: u64,
        /// The consensus group.
        group: u64,
        /// The sender's uncommitted suffix, snapshotted for this view. Carried on
        /// the action rather than re-read by the dispatcher so the wire bytes match
        /// this replica's own `StoredDvc`: a merge seeing two versions of one
        /// sender's suffix could adopt a header no replica holds.
        suffix: DvcSuffix,
        /// Stamped as `DoViewChangeHeader::FLAG_UNTRUSTED_LOG`.
        untrusted_log: bool,
        /// Stamped as `DoViewChangeHeader::FLAG_LOG_SCANNED`.
        log_scanned: bool,
    },
    /// Broadcast a `RequestStartView` probe (recovering replica asking for
    /// the current view's `StartView`; only that view's primary answers).
    /// Stamped with the prober's view so peers can fence stale duplicates
    /// out of the probed-primary election path.
    SendRequestStartView {
        /// The view of the prober.
        view: u32,
        /// The consensus group.
        group: u64,
    },
    /// Send `StartView`, as the view's primary.
    ///
    /// `incarnation` echoes the requester's nonce when this answers a
    /// `RequestStartView` probe (freshness proof), and is `0` on an unsolicited
    /// send at view-change completion (carries no freshness claim).
    ///
    /// `target` is the probing replica for an echo and `None` for an unsolicited
    /// broadcast. An echo must not be broadcast: the nonce it carries is one
    /// replica's freshness proof, and every other peer that is itself recovering
    /// reads a foreign nonce and rejects an otherwise current `StartView`.
    SendStartView {
        /// The view that starts.
        view: u32,
        /// Head op of the view.
        op: u64,
        /// Commit point of the view.
        commit: u64,
        /// The requester's nonce, or `0`; see above.
        incarnation: u128,
        /// The probing replica, or `None`; see above.
        target: Option<u8>,
        /// The consensus group.
        group: u64,
        /// The view's suffix, high-to-low op from `op` down toward `commit`.
        ///
        /// Lets a backup check the head it is told to adopt against real headers,
        /// and gives it canonical checksums to verify repaired bodies against.
        /// Empty on the probe-answer path, where the primary reports its own
        /// frontier rather than concluding a view change; the backup trusts `op`.
        suffix: Vec<PrepareHeader>,
    },
    /// Send `PrepareOK` for each op in `[from_op, to_op]` that is present in the WAL.
    ///
    /// The caller MUST verify each op exists in the journal before sending.
    /// Sending `PrepareOk` for a missing op is a safety violation, it can
    /// cause the primary to commit an op without enough replicas holding the data.
    SendPrepareOk {
        /// The view the acks belong to.
        view: u32,
        /// First op to ack.
        from_op: u64,
        /// Last op to ack.
        to_op: u64,
        /// Member index of the primary.
        target: u8,
        /// The consensus group.
        group: u64,
    },
    /// Retransmit uncommitted prepares from the WAL to replicas that haven't acked.
    ///
    /// Emitted when the primary's prepare timeout fires and there are
    /// uncommitted entries in the pipeline. Each entry is a prepare header
    /// (for journal lookup) and the list of replica IDs that need it.
    RetransmitPrepares {
        /// Each prepare header with the member indexes that need it.
        targets: Vec<(PrepareHeader, Vec<u8>)>,
    },
    /// Re-submit the primary's own WAL write for `op` and re-arm its self-ack.
    /// Partition plane only; metadata re-acks via `repair_primary_self_acks`.
    RetryLocalWrite {
        /// The op to write again.
        op: u64,
    },
    /// Rebuild the pipeline from the journal after a view change.
    ///
    /// The new primary must re-populate its pipeline with uncommitted ops
    /// from the WAL so that incoming `PrepareOk` messages can be matched
    /// and commits can proceed.
    RebuildPipeline {
        /// First op to put back into the pipeline.
        from_op: u64,
        /// Last op to put back into the pipeline.
        to_op: u64,
    },
    /// Catch up `commit_min` to `commit_max` by applying committed ops from the
    /// journal. Emitted during view change completion so the new primary
    /// is fully caught up before accepting new requests.
    CommitJournal,
    /// Send a commit point to `target`, or to every backup when `None`.
    ///
    /// The heartbeat goes to every backup and keeps them from starting a view
    /// change. An eager `Commit` goes only to a backup known to hold the op it
    /// announces. The shard puts the `Commit` in the batch for the peer node.
    SendCommit {
        /// The view of the primary.
        view: u32,
        /// The commit point to announce.
        commit: u64,
        /// The consensus group.
        group: u64,
        /// Monotonic clock of the primary at send. The reply echoes it.
        timestamp_monotonic: u64,
        /// What the heartbeat tells the backups about the primary.
        heartbeat_state: HeartbeatState,
        /// The backup to send to, or `None` for every backup.
        target: Option<u8>,
    },
    /// Echo a valid primary heartbeat without promising log durability.
    SendCommitReply {
        /// The view of the heartbeat.
        view: u32,
        /// The consensus group.
        group: u64,
        /// Monotonic timestamp of the heartbeat, echoed.
        timestamp_monotonic: u64,
        /// Member index of the primary.
        target: u8,
        /// Configuration that accepted the heartbeat.
        configuration_epoch: u64,
        /// Partition history that accepted the heartbeat.
        partition_incarnation: u64,
    },
    /// Ask `member` which boot it runs: a recovery probe carrying `challenge`,
    /// whose answer registers the incarnation it echoes back.
    SendRecoveryChallenge {
        /// Member index of the peer.
        member: u8,
        /// Nonce the answer must echo.
        challenge: u128,
    },
}

impl VsrAction {
    /// Keep the latest accepted heartbeat while this group waits for its view write.
    #[must_use]
    pub fn supersedes_commit_reply(&self, held: &Self) -> bool {
        let key = |action: &Self| {
            if let Self::SendCommitReply {
                partition_incarnation,
                configuration_epoch,
                view,
                timestamp_monotonic,
                ..
            } = *action
            {
                Some((
                    partition_incarnation,
                    configuration_epoch,
                    view,
                    timestamp_monotonic,
                ))
            } else {
                None
            }
        };
        key(self) > key(held)
    }

    /// Whether this is the log-less `DoViewChange` of [`is_empty_vote`].
    #[must_use]
    pub fn is_empty_vote(&self) -> bool {
        matches!(
            self,
            Self::SendDoViewChange {
                log_view,
                op,
                commit,
                untrusted_log,
                log_scanned,
                suffix,
                ..
            } if is_empty_vote(
                *untrusted_log,
                *log_scanned,
                *log_view,
                *op,
                *commit,
                suffix.is_empty(),
            )
        )
    }
}

/// What handling one `prepare_ok` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PrepareOkOutcome {
    /// The ack was counted.
    Accepted {
        /// Acks the prepare holds now.
        ack_count: usize,
        /// True only for the ack that completed the quorum.
        quorum_reached: bool,
    },
    /// The ack was dropped.
    Ignored {
        /// Why it was dropped.
        reason: IgnoreReason,
    },
}

/// One heartbeat emitted by the primary in the current quorum window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SentHeartbeat {
    /// Per-view heartbeat counter (`timestamp_monotonic`).
    seq: u64,
    /// Consensus tick when this heartbeat was emitted.
    sent_tick: u64,
    /// Bus monotonic microseconds when this heartbeat was emitted.
    sent_micros: u64,
}

/// Monotonic heartbeat evidence recorded for one member in the current term.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct QuorumEvidence {
    /// Heartbeat that this member answered.
    heartbeat: SentHeartbeat,
    /// Whether that reply confirmed the member can acknowledge in this view.
    acknowledging: bool,
}

impl QuorumEvidence {
    fn record(slot: &mut Option<Self>, heartbeat: SentHeartbeat, acknowledging: bool) {
        if slot.is_none_or(|last| {
            heartbeat.seq > last.heartbeat.seq
                || (heartbeat.seq == last.heartbeat.seq && !acknowledging)
        }) {
            *slot = Some(Self {
                heartbeat,
                acknowledging,
            });
        }
    }

    const fn acknowledging_tick(self) -> Option<u64> {
        if self.acknowledging {
            Some(self.heartbeat.sent_tick)
        } else {
            None
        }
    }

    const fn acknowledging_micros(self) -> Option<u64> {
        if self.acknowledging {
            Some(self.heartbeat.sent_micros)
        } else {
            None
        }
    }
}

/// Eager commits wait for each backup's confirmed durable progress. A peer
/// paused for progress must not repair fresh operations still waiting to be sent.
#[derive(Debug)]
struct CommitAnnouncements {
    /// Commit point the planes asked the backups to learn without waiting for
    /// the heartbeat; see [`VsrConsensus::request_eager_commit`].
    eager: u64,
    /// Highest commit point sent to the learners, which hold no replica id.
    learners: u64,
    /// Indexed by replica id. Reset on every view change.
    replicas: Vec<ReplicaCommitProgress>,
}

#[derive(Debug, Clone, Copy, Default)]
struct ReplicaCommitProgress {
    /// The latest heartbeat send tick and whether its reply confirmed a usable copy.
    service_reply: Option<(u64, bool)>,
    /// Highest op the replica acknowledged in this view.
    acked: u64,
    /// Highest commit point sent to the replica in this view.
    sent: u64,
    /// The commit point the replica has not acknowledged, and the monotonic
    /// microseconds it has trailed since. Each ack reaching it restarts the
    /// clock, so only a replica that stops keeping up ages.
    behind: Option<(u64, u64)>,
}

impl ReplicaCommitProgress {
    fn record_service_reply(&mut self, sent: u64, serving: bool) {
        // A delayed reply cannot revive a copy that has since been fenced or disconnected.
        if self
            .service_reply
            .is_none_or(|(last, _)| sent > last || (sent == last && !serving))
        {
            self.service_reply = Some((sent, serving));
        }
    }

    fn recently_serving(self, now: u64, window: u64) -> bool {
        self.service_reply
            .is_some_and(|(sent, serving)| serving && sent.saturating_add(window) > now)
    }

    /// Whether the replica acked an op up to `eager` that no `Commit` sent to
    /// it covers.
    fn owes(self, eager: u64) -> bool {
        self.sent < eager.min(self.acked)
    }
}

impl CommitAnnouncements {
    fn new(replica_count: u8) -> Self {
        Self {
            eager: 0,
            learners: 0,
            replicas: vec![ReplicaCommitProgress::default(); usize::from(replica_count)],
        }
    }

    fn reset(&mut self) {
        self.eager = 0;
        self.learners = 0;
        self.replicas.fill(ReplicaCommitProgress::default());
    }

    fn record_ack(&mut self, replica: u8, op: u64, commit: u64, now: impl FnOnce() -> u64) {
        if let Some(progress) = self.replicas.get_mut(usize::from(replica)) {
            progress.acked = progress.acked.max(op);
            if progress
                .behind
                .is_some_and(|(marker, _)| progress.acked >= marker)
            {
                progress.behind = (progress.acked < commit).then(|| (commit, now()));
            }
        }
    }

    fn record_commit(&mut self, op: u64, now: impl FnOnce() -> u64) {
        let mut now = Some(now);
        let mut since = 0;
        for progress in &mut self.replicas {
            if progress.acked < op && progress.behind.is_none() {
                if let Some(now) = now.take() {
                    since = now();
                }
                progress.behind = Some((op, since));
            }
        }
    }

    /// Whether `replica` has trailed the commit point for at least `lag_max`
    /// microseconds at `now`.
    fn lagging(&self, replica: u8, now: u64, lag_max: u64) -> bool {
        self.replicas
            .get(usize::from(replica))
            .and_then(|progress| progress.behind)
            .is_some_and(|(_, since)| now.saturating_sub(since) >= lag_max)
    }

    /// When time alone next moves a trailing peer out of the in-sync set.
    fn lag_deadline(&self, own: u8, now: u64, lag_max: u64) -> Option<u64> {
        self.replicas
            .iter()
            .enumerate()
            .filter(|(replica, _)| *replica != usize::from(own))
            .filter_map(|(_, progress)| progress.behind)
            .map(|(_, since)| since.saturating_add(lag_max))
            .filter(|deadline| *deadline > now)
            .min()
    }

    fn record_broadcast(&mut self, commit: u64) {
        for progress in &mut self.replicas {
            progress.sent = progress.sent.max(commit);
        }
    }

    fn owes(&self, replica: u8) -> bool {
        self.replicas
            .get(usize::from(replica))
            .is_some_and(|progress| progress.owes(self.eager))
    }

    /// The commit point to send `replica` if it is owed one, recorded as sent.
    ///
    /// Clamped to the replica's acks, so the `Commit` names no op it lacks.
    fn take_owed(&mut self, replica: u8, commit_min: u64) -> Option<u64> {
        let eager = self.eager;
        let progress = self
            .replicas
            .get_mut(usize::from(replica))
            .filter(|progress| progress.owes(eager))?;
        progress.sent = commit_min.min(progress.acked);
        Some(progress.sent)
    }
}

/// One replica of a consensus group: the VSR state machine of the metadata
/// group or of one partition.
///
/// It owns the view, the status, the op and commit positions, the pipeline `P`
/// and the timers, and sends through the bus `B`. It lives on one shard thread.
#[derive(Debug)]
pub struct VsrConsensus<B = IggyMessageBus, P = LocalPipeline>
where
    B: MessageBus,
    P: Pipeline,
{
    cluster: u128,
    /// This replica's member index, not its node id.
    replica: Cell<u8>,
    replica_count: Cell<u8>,
    /// `members.len() == replica_count`.
    members: Cell<ReplicaSet>,
    /// `None` for the static derivation of `members` with no learner. A cell
    /// because learners register through a shared reference.
    installed: RefCell<Option<Box<InstalledConfiguration>>>,
    group: u64,
    /// Metadata creation revision for a partition group; zero for metadata.
    partition_incarnation: Cell<u64>,

    view: Cell<u32>,

    // The latest view where
    // - the replica was a primary and acquired a DVC quorum, or
    // - the replica was a backup and processed a SV message.
    // i.e. the latest view in which this replica changed its head message.
    // Initialized from the superblock's VSRState.
    // Invariants:
    // * `replica.log_view ≥ replica.log_view_durable`
    // * `replica.log_view = 0` when replica_count=1.
    log_view: Cell<u32>,
    /// Current configuration epoch, mirrored from `installed` so const gates
    /// can compare it against [`Self::configuration_epoch_durable`] without
    /// borrowing `installed`.
    configuration_epoch: Cell<u64>,
    /// The configuration epoch last made durable in the superblock.
    /// A newly entered epoch must persist before this replica sends any
    /// view-scoped message in it.
    configuration_epoch_durable: Cell<u64>,
    /// The `view` last made durable in the superblock. `view_durable <= view`; a
    /// view-scoped message must not leave until they are equal, or a crash could
    /// recover an older view than one this replica already acted in (split brain).
    /// Advanced by [`Self::mark_superblock_durable`].
    view_durable: Cell<u32>,
    /// The `log_view` last made durable in the superblock. Realizes the
    /// long-standing invariant `log_view >= log_view_durable`.
    log_view_durable: Cell<u32>,
    /// Per-boot incarnation nonce, stamped on outbound `RequestStartView` probes
    /// and echoed in the answering `StartView`, so a recovering replica ignores a
    /// `StartView` from a previous incarnation still in flight (see the
    /// [`Self::handle_start_view`] recovering-status guard). `0` means unset
    /// in tests, leaving the guard inert. Both planes set a nonce with
    /// [`Self::set_incarnation`] at boot, before `init`.
    incarnation: Cell<u128>,
    /// Commit point the recovered WAL suffix must re-reach before admitting
    /// client requests as primary (`0` = no recovered suffix pending).
    recovery_barrier: Cell<u64>,
    /// Wall-clock budget the recovered suffix has to re-commit before a waiter
    /// on [`Self::recovery_barrier`] gives up. Armed together with the barrier;
    /// `ZERO` when no suffix is pending (barrier `0`), which no waiter reads.
    recovery_deadline: Cell<Duration>,
    /// Op head of the last view this replica started as primary, `0` before
    /// the first start. The merged log can hold ops above the merged commit
    /// that an older view committed and acknowledged, so a read of applied
    /// state misses them until `commit_min` reaches this head.
    view_start_head: Cell<u64>,
    /// True while this replica declines the primaryship its (stale) recovered
    /// view assigns it (see `init_as_backup`). `is_primary()` is pure view
    /// math, so without this flag a restarted view-N primary would still pass
    /// the submit gate and advertise itself as the roster leader while never
    /// heartbeating. Cleared as soon as any view transition resolves the role
    /// legitimately (`StartView` adoption, DVC completion).
    ceded_primaryship: Cell<bool>,
    status: Cell<Status>,
    /// See [`StateTransferStage`]. Set to `AwaitingTarget` by a cluster
    /// restart boot (`begin_state_transfer_await`), driven through
    /// `Fetching`/`Installing` by the shard's transfer session, cleared by
    /// the probe-exhausted election fallback (full-cluster bootstrap).
    state_transfer_stage: Cell<StateTransferStage>,

    /// Highest view seen on inbound traffic that this replica could not
    /// process because the view was ahead of its own (a dropped newer-view
    /// prepare or heartbeat). Proof the cluster elected past this replica
    /// rather than that the primary died, which is why the heartbeat-timeout
    /// handler probes to catch up instead of starting a futile election (see
    /// [`Self::handle_normal_heartbeat_timeout`]). Monotone `max`; a value at
    /// or below `view` is stale and inert because the catch-up guard is a
    /// strict `>`.
    observed_newer_view: Cell<u32>,

    /// `(view, replica)` of the highest-view sender heard acting as that view's
    /// primary: a partition `Commit` heartbeat, which only a `Normal` primary
    /// sends, or a state-transfer offer, which only a primary serves. A replica
    /// that cannot rejoin keeps electing alone, so its own `view` names a
    /// primary nobody follows.
    observed_primary: Cell<Option<(u32, u8)>>,

    /// Highest op number that has been locally executed (state machine applied,
    /// client table updated). Advances one-by-one in `commit_journal` (backup)
    /// and `on_ack` (primary). On a normal primary, `commit_min == commit_max`.
    commit_min: Cell<u64>,

    /// Highest op number known to be committed by the cluster. Advances
    /// immediately when the replica learns about commits (from prepare
    /// messages, commit heartbeats, or view change messages).
    commit_max: Cell<u64>,

    sequencer: LocalSequencer,

    last_timestamp: Cell<u64>,
    last_prepare_checksum: Cell<u128>,

    pipeline: RefCell<P>,
    /// An entry may have entered the pipeline since the last commit heartbeat.
    /// A pipeline under load is empty between batches, so an empty pipeline
    /// alone does not show that the group is idle. Kept here, because in the
    /// pipeline the flag would add 16 B to every partition.
    pipeline_used: Cell<bool>,
    /// Snapshot of the pipeline's in-flight prepare capacity, taken at
    /// construction. Bounds the loopback queue and the view-change rebuild
    /// range without re-borrowing `pipeline`.
    prepare_queue_max: usize,

    message_bus: B,
    loopback_queue: RefCell<VecDeque<Message<GenericHeader>>>,
    loopback_notifier: RefCell<Option<LoopbackNotifier>>,
    /// Tracks start view change messages received from all replicas (including self)
    start_view_change_from_all_replicas: RefCell<BitSet<u32>>,
    /// The view the votes in `start_view_change_from_all_replicas` are for. Never
    /// below `view`, and above it while this replica votes to leave its view
    /// without having left it, see [`Self::handle_start_view_change`].
    start_view_change_view: Cell<u32>,
    /// Consecutive unanswered `RequestStartView` probes while Recovering;
    /// at the `probe_attempts_max` ceiling the replica falls back to an
    /// election.
    probe_attempts: Cell<u32>,
    /// Probe-attempt ceiling backing the fall-back-to-election decision,
    /// seeded from [`PROBE_ATTEMPTS_MAX`] and overridable by the runtime via
    /// `[cluster] view_probe_attempts_max`. The simulator and tests keep the
    /// built-in default.
    probe_attempts_max: Cell<u32>,
    recovery_election_allowed: Cell<bool>,
    /// False when this replica may acknowledge a prepare before the write that
    /// recovery reads back reaches stable storage, so a restart can come back
    /// with a log shorter than what it acknowledged. See
    /// [`Self::set_recovered_log_complete`].
    recovered_log_complete: Cell<bool>,
    /// This incarnation booted on the log it read back from disk and has not
    /// been `Normal` since. Set by [`Self::join`] with
    /// [`JoinMode::ProbeAsBackup`], cleared on the first `Normal`.
    ///
    /// A view probe begun later, by a replica that never restarted, finds it
    /// clear: that log lost nothing, so an unanswered probe is no reason to
    /// distrust it, and doing so could halt a group one crash short of its
    /// fault budget.
    ///
    /// Adopting a `StartView` and starting a view as primary are the clears
    /// that matter. Those in [`Self::init`] and [`Self::init_as_backup`] are
    /// only a safeguard: each runs at boot, before anything but `join` sets
    /// the flag, and `join` sets it after `init_as_backup` returns.
    rejoined_on_recovered_log: Cell<bool>,
    /// This replica began its view probe from normal status on a log it has
    /// kept since: every op in it was acknowledged in `log_view`, so a late
    /// `StartView` of that view must not rewind it.
    probing_acknowledged_log: Cell<bool>,
    /// This replica left `Recovering` through the probe-exhaustion election
    /// on a log read back after a restart (see
    /// [`Self::rejoined_on_recovered_log`]) while
    /// [`Self::recovered_log_complete`] was false: its log may lack ops it
    /// acknowledged, and no settled primary has vouched for it since.
    ///
    /// Every `DoViewChange` it sends says so, and no merge counts such a log
    /// toward a trusted quorum: a view starts from a quorum of trusted senders, or from
    /// every replica (see `merge_view_change`). Cleared by adopting a
    /// `StartView` or by starting a view as primary, whose merged log either
    /// rule makes safe.
    untrusted_log: Cell<bool>,
    /// View-change status timeouts since [`Self::untrusted_log`] was last set,
    /// for rate-limiting the halt warning.
    untrusted_view_change_timeouts: Cell<u32>,
    /// This replica may have acknowledged prepares its storage no longer
    /// holds. See [`Self::begin_storage_recovery`].
    storage_recovering: Cell<bool>,
    storage_recovering_durable: Cell<bool>,
    recovery_view: RefCell<Option<Box<RecoveryView>>>,
    /// This learner's disk may be an old copy of one that already voted, so it
    /// enters a configuration as a recovering voter.
    entry_fenced: Cell<bool>,
    storage_recovery_head: Cell<Option<u64>>,
    peer_incarnations: RefCell<PeerIncarnations>,
    history: Cell<CopyHistory>,
    /// Every voter, this one included, answered this boot without a history record.
    roster_holds_no_history: Cell<bool>,
    /// Members whose seated `DoViewChange` said they hold no history record.
    unrecorded_votes: Cell<u32>,
    /// Members whose seated `DoViewChange` said their copy is gone from its disk.
    gone_votes: Cell<u32>,
    /// Other voters whose latest recovery reply said they hold no history record.
    unrecorded_peers: Cell<u32>,
    /// Nodes the operator asked this boot to retire as lost. Metadata group only.
    retirement_requests: Cell<u32>,
    /// Nodes this node durably retired as lost, as the shard last published them.
    retired_nodes: Cell<u32>,
    /// This boot's metadata store held nothing, so a peer may lift this node's retirement.
    storage_empty: Cell<bool>,
    /// Members whose registered incarnation changed since the shard last asked.
    reregistered: Cell<u32>,
    /// Highest view this life cast a `DoViewChange` in. It acknowledges
    /// nothing in a lower view, or a placeholder would outlive what it said.
    vote_view: Cell<u32>,

    /// This replica's own uncommitted suffix, with the head, commit point and
    /// mutation count the journal was at when it was read.
    ///
    /// Installed by the shard via [`Self::set_local_dvc_suffix`] before any handler
    /// that could enter a view change. Snapshotted rather than recomputed per send
    /// so a retransmit is byte-identical: a nack is a durable claim about this
    /// replica's log, and silently retracting one lets the new primary assemble a
    /// quorum that never simultaneously existed.
    ///
    /// Tagged by `(op, commit, journal_mutations, log_view)`, not by view,
    /// because that is what the suffix describes: a view advance leaves the log
    /// alone so the snapshot survives, while anything moving the head, the
    /// commit point, the journal's contents or the view of the log makes the tag
    /// mismatch, which reads as no snapshot at all.
    local_dvc_suffix: RefCell<Option<(LocalDvcSuffixTag, DvcSuffix)>>,

    /// Counts mutations of the journal this replica's suffix is read from.
    ///
    /// `(op, commit)` alone says how far the log reaches, not what it holds. A
    /// backup that adopted a `StartView` sits at the announced head with the
    /// bodies still missing, so repair filling one moves neither number, and the
    /// header-only snapshot taken before it would keep going out. The merge reads
    /// a header no sender can serve as proof that sender never journaled the op,
    /// which is now a nack: a stale snapshot would nack an op this replica holds
    /// and acked. Bumped by every append, truncation, drain and eviction on both
    /// planes.
    journal_mutations: Cell<u64>,

    /// The log a DVC quorum settled on or an adopted `StartView` announced,
    /// parked until this replica's journal can serve all of it.
    ///
    /// Under `do_view_change_quorum` it means "primary-elect, repairing": decided
    /// but not started, so this replica prepares and announces nothing. Otherwise
    /// it is an adopted `StartView` suffix. Cleared by
    /// [`VsrConsensus::start_pending_view`], or by `reset_view_change_state`.
    pending_view_log: RefCell<Option<MergedLog>>,
    /// The log the last adopted `StartView` announced, for this replica's
    /// `DoViewChange` until its journal holds it or a newer view's log replaces
    /// it.
    ///
    /// The parked copy in `pending_view_log` goes at the next view change. Without
    /// this one, a backup that has not repaired the announced ops reads blanks
    /// from its journal in every later view change, and at the commit point a
    /// blank leaves the op undecidable when no other sender reports it. Above the
    /// commit point the merge counts the kept header as a nack, as it would the
    /// blank: the journal holds no copy of the op.
    adopted_view: RefCell<Option<crate::AdoptedView>>,
    adopted_view_dirty: Cell<bool>,
    /// The installed view must prove the local suffix before it can be applied.
    /// Survives election resets until the plane successfully reconciles its journal.
    view_log_unproven: Cell<bool>,
    /// Partition-plane claim while an adopted log is unproven. Metadata uses
    /// `history_certificate`, including its durable WAL binding, instead.
    log_view_proven: Cell<u32>,
    /// The proven journal is a primary-elect's merge while `log_view` still names
    /// an older view. Set when the proof settles, cleared when the view starts.
    /// If the merge cleared the WAL certificate of a partition, a superseding
    /// view change clears it too (`unprove_superseded_merge`).
    view_log_merged: Cell<bool>,
    /// The settled merge cleared the WAL certificate of `log_view`. Only the
    /// partition plane reports it. The proof settling resets it, and nothing
    /// reads it unless `view_log_merged` holds.
    view_log_merge_uncertified: Cell<bool>,
    /// The prefix below a repair gap is unknown; entries above it can be proven.
    view_log_unproven_through: Cell<u64>,
    /// Set only after adoption has removed the superseded tail.
    view_log_missing_op: Cell<Option<u64>>,
    /// METADATA plane: the newest view whose log the WAL holds, which lags
    /// `log_view` until the adopted log is proven. Its binding follows the WAL head
    /// while the view is proven, and only moves down during a rewrite.
    history_certificate: Cell<Option<HistoryCertificate>>,
    /// The certificate the superblock last recorded.
    history_certificate_durable: Cell<Option<HistoryCertificate>>,

    /// Tracks DVC messages received (only used by primary candidate)
    /// Stores metadata; actual log comes from message. Boxed on the first record
    /// and freed on reset: the table takes 3 KiB, and a group spends almost all
    /// of its life outside a view change.
    do_view_change_from_all_replicas: RefCell<Option<Box<DvcQuorumArray>>>,
    /// Whether DVC quorum has been achieved in current view change
    do_view_change_quorum: Cell<bool>,
    merge_deadlocked: Cell<bool>,
    /// Whether we've sent our own SVC for current view
    sent_own_start_view_change: Cell<bool>,
    /// Whether we've sent our own DVC for current view
    sent_own_do_view_change: Cell<bool>,

    timeouts: RefCell<TimeoutManager>,

    /// View and counter of the last emitted or accepted heartbeat. A new
    /// primary's counter can be lower, so freshness is scoped to its view.
    heartbeat_watermark: Cell<(u32, u64)>,
    /// The counter, consensus tick, and monotonic microseconds of each
    /// heartbeat sent in the current quorum window, oldest first. A reply
    /// counts only if it echoes one of them.
    heartbeats_sent: RefCell<VecDeque<SentHeartbeat>>,
    /// For each member, the newest heartbeat reply seen in this term as
    /// primary and whether it confirmed an acknowledging member. The quorum
    /// holds while a quorum of acknowledging members has evidence within the
    /// window on both the tick clock and the bus's monotonic clock.
    quorum_evidence: RefCell<Box<[Option<QuorumEvidence>]>>,
    /// Bus monotonic microseconds when the current primary quorum window
    /// started (or was held behind a pending superblock write).
    quorum_window_started_micros: Cell<u64>,
    /// Whether this acting primary has earned a quorum heartbeat lease at
    /// least once in its current term.
    quorum_lease_established: Cell<bool>,
    heartbeat_schedule: Cell<HeartbeatSchedule>,
    /// The heartbeat timer expired, or this replica became primary. The
    /// heartbeat leaves on the next grid tick.
    heartbeat_due: Cell<bool>,
    /// A caller asked for a heartbeat off the grid; see
    /// [`Self::request_heartbeat`].
    heartbeat_requested: Cell<bool>,
    /// The commit point of this partition group did not move for the busy
    /// timeout. The metadata group is never idle.
    group_idle: Cell<bool>,
    /// The `view` and `commit_min` at the last heartbeat that saw them change,
    /// and the consensus tick of that heartbeat.
    heartbeat_activity: Cell<((u32, u64), u64)>,
    /// The next tick looks for backups owed an eager `Commit`; see
    /// [`Self::request_eager_commit`].
    eager_commit: Cell<bool>,
    commit_announcements: RefCell<CommitAnnouncements>,
    /// Bit per member index: the last frame sent to it found no link.
    member_unreachable: Cell<u32>,
    pub(crate) replication: RefCell<crate::replication::ReplicationFlow>,
    /// Views whose logs were refused for naming a different prepare at an op
    /// this replica applied; see [`Self::contradicts_applied_log`].
    applied_log_contradictions: Cell<u64>,
    /// Part of `applied_log_contradictions` already handed to a metric.
    applied_log_contradictions_taken: Cell<u64>,
    /// Newest view counted in `applied_log_contradictions`.
    contradiction_reported_view: Cell<Option<u32>>,

    /// Time source for [`Self::next_monotonic_timestamp`]; see
    /// [`ConsensusClock`].
    clock: ConsensusClock,
}

/// Size of the field that `projection` returns.
///
/// For const asserts on a field that must stay as small as one pointer: the
/// assert reads the type of the field itself, so it fails the build when the
/// field holds its state inline again.
#[must_use]
pub const fn field_size<T, F>(_projection: fn(&T) -> &F) -> usize {
    size_of::<F>()
}

// Inline, the DVC table costs every group 3 KiB outside a view change.
const _: () = assert!(
    field_size(|consensus: &VsrConsensus| &consensus.do_view_change_from_all_replicas)
        == size_of::<RefCell<usize>>()
);

#[derive(Debug)]
struct InstalledConfiguration {
    configuration: GroupConfiguration,
    learners: LearnerSet,
    entry_view: Option<u32>,
    /// The [`configuration_installs`] value this install took.
    installed_at: u64,
    /// This node's id, which a learner cannot read from its member index.
    node: u8,
}

/// Why a replica cannot enter a target configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EntryError {
    /// This node is not a voter of the target.
    NotInGroup {
        /// Local node slot.
        node: u8,
    },
    /// The target does not follow the installed epoch.
    Epoch {
        /// Epoch of the installed configuration.
        installed: u64,
        /// Epoch the node attempted to enter.
        target: u64,
    },
    /// Ops above the commit point remain, which the source's cut forbids.
    Uncommitted {
        /// Highest committed op.
        commit: u64,
        /// Head op of the source log.
        op: u64,
    },
    /// A state transfer still installs the history of this replica.
    Installing,
    /// The target's first view does not follow the current view.
    View {
        /// Current view of the group.
        current: u32,
        /// Requested entry view.
        target: u32,
    },
}

/// Why a learner configuration cannot be installed on a replica.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConfigurationInstallError {
    /// This node is neither a voter nor a learner of the configuration.
    NotInGroup {
        /// This node.
        node: u8,
    },
    /// The configuration lists this node as a voter and as a learner.
    LearnerIsVoter {
        /// This node.
        node: u8,
    },
}

/// What a cached `DoViewChange` suffix was built from. A snapshot whose tag no
/// longer matches the replica reads as absent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LocalDvcSuffixTag {
    op: u64,
    commit: u64,
    journal_mutations: u64,
    log_view: u32,
}

#[derive(Debug, Clone, Copy, Default)]
struct RecoveryView {
    responders: u32,
    trusted: u32,
    /// Voters that hold a history record on their disk.
    held: u32,
    /// Voters whose copy is gone from a disk that began after the partition.
    gone: u32,
    highest: u32,
    /// Nodes that every responder of the current round reported retired as
    /// lost.
    retired_reports: u32,
    /// The responders whose answers the current round holds. A round restarts
    /// when this node retires a node the round's intersection lacks, or when an
    /// answer names such a node. That answer is newer than the round, or it
    /// predates the lift of a retirement, which only makes the round ask its
    /// responders again.
    retired_round: u32,
    /// Members whose latest reply said they retired this node.
    retired_by: u32,
    established: bool,
}

/// What this copy can establish about its history before recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CopyHistory {
    /// The disk holds a record of the group's history.
    Recorded,
    /// No record yet: the copy began on this disk and has built none.
    Unbuilt,
    /// No record, and the history predates this disk: the copy that held it
    /// is gone.
    Gone,
}

impl CopyHistory {
    /// Classify a copy by whether its disk holds a history record and whether
    /// the group's history predates that disk.
    #[must_use]
    pub const fn from_storage(recorded: bool, predates_disk: bool) -> Self {
        if recorded {
            Self::Recorded
        } else if predates_disk {
            Self::Gone
        } else {
            Self::Unbuilt
        }
    }
}

impl std::fmt::Display for ConfigurationInstallError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::NotInGroup { node } => {
                write!(formatter, "node {node} holds no role in the configuration")
            }
            Self::LearnerIsVoter { node } => {
                write!(
                    formatter,
                    "node {node} is a voter and cannot also be a learner"
                )
            }
        }
    }
}

impl std::error::Error for ConfigurationInstallError {}

/// The number of configuration installs this process made so far. A router
/// stamps queued work with it, see [`VsrConsensus::installed_at`].
#[must_use]
pub fn configuration_installs() -> u64 {
    CONFIGURATION_INSTALLS.load(Ordering::SeqCst)
}

/// What carried a log that contradicts an op this replica applied.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContradictionSource {
    /// A `StartView` from the primary of a view.
    StartView,
    /// A prepare.
    Prepare,
}

/// Why [`VsrConsensus::try_handle_start_view`] refused a `StartView`.
#[derive(Debug)]
pub enum StartViewRefusal {
    /// The body is malformed or names another cluster, group or partition
    /// incarnation.
    InvalidEvidence,
    /// The log names a different prepare at an op this replica applied. A plane
    /// that can rebuild the group from its peers reads it for the history both
    /// sides still share.
    ContradictsAppliedLog(MergedLog),
}

/// Boot-time timer set for a consensus group, one struct so every plane's
/// restore path applies the same values in the same place.
#[derive(Debug, Clone, Copy)]
pub struct ConsensusTimers {
    /// When the primary sends heartbeats and when backups give up on them.
    pub heartbeat: HeartbeatSchedule,
    /// Ticks before the primary resends unacked prepares.
    pub prepare_ticks: u64,
    /// Ticks between resends of `StartViewChange` and `DoViewChange`.
    pub view_change_retransmit_ticks: u64,
    /// Ticks a view change may stall before a new election starts.
    pub view_change_status_ticks: u64,
    /// Ticks between resends of `RequestStartView`.
    pub request_start_view_ticks: u64,
    /// Unanswered view probes before a recovering replica elects instead.
    pub probe_attempts_max: u32,
}

/// How a restored replica joins its group.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinMode {
    /// Fresh group or solo replica: plain init; the group needs its view-0
    /// primary to exist.
    Init,
    /// Prior life detected: join quorum-invisible and probe for the current
    /// view (`RequestStartView`) instead of resuming a role the cluster may
    /// have elected past.
    ProbeAsBackup {
        /// Also await a state-transfer offer before serving, replacing
        /// snapshot-shaped state from the live primary.
        await_state_transfer: bool,
    },
}

/// Restored state handed to [`VsrConsensus::restored`].
#[derive(Debug, Clone, Copy)]
pub struct VsrRestore<'a> {
    /// Timers of the group.
    pub timers: &'a ConsensusTimers,
    /// `(view, log_view)` read back from the group's durable superblock.
    pub durable_view: Option<(u32, u32)>,
    /// Known view floor from journaled prepares or committed creation metadata.
    /// Used without a durable record, or to raise its view when `log_view` is zero.
    /// It does not certify `log_view`.
    pub view_fallback: Option<u32>,
    /// Starting `(view, log_view)` for a group with NO history of its own,
    /// consulted only when neither of the two above applies: the view the
    /// group was created in, as recorded by the metadata plane.
    ///
    /// Safe to start `Normal` in without a quorum only because every replica
    /// seeds the same value and the group's real view never drops below it:
    /// an empty log at the creation view is the floor a view-0 start used to
    /// be, never canonical over committed history. Seeded above the group's
    /// real view it would be canonical: the empty log wins the next DVC merge
    /// and wedges the group on its committed ops.
    ///
    /// Sets `log_view` as well as `view`, unlike `view_fallback`: the log is
    /// empty, so there is no history to misattribute to the view, and a
    /// primary whose `log_view` lags its `view` is treated as mid-transition
    /// and answers no `RequestStartView` probe (see
    /// [`VsrConsensus::handle_request_start_view`]).
    ///
    /// Deliberately NOT marked superblock-durable: nothing has been written
    /// yet, and claiming otherwise would let a restart resume a view no record
    /// holds. The group persists on its first tick instead.
    pub seed_view: Option<u32>,
    /// Non-zero boot incarnation; `None` keeps the default.
    pub incarnation: Option<u128>,
    /// How the replica joins its group.
    pub join: JoinMode,
}

/// The rungs of the [`VsrConsensus::restore_view`] ladder.
///
/// Each is documented on the [`VsrRestore`] field of the same name. Named
/// rather than positional: `view_fallback` and `seed_view` are both
/// `Option<u32>`, and swapping them would set `log_view` to an uncertified
/// floor.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ViewRestore {
    /// See [`VsrRestore::durable_view`].
    pub durable_view: Option<(u32, u32)>,
    /// See [`VsrRestore::view_fallback`].
    pub view_fallback: Option<u32>,
    /// See [`VsrRestore::seed_view`].
    pub seed_view: Option<u32>,
}

/// How a group with no consensus state in memory should come up.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FreshGroupStart {
    /// How the group joins: plain init when new, a probe as backup after a
    /// restart.
    pub join: JoinMode,
    /// Recovery floor without log certification; see [`VsrRestore::view_fallback`].
    pub view_fallback: Option<u32>,
    /// Starting view for a group with no durable record, the last rung of the
    /// [`VsrConsensus::restore_view`] ladder; see [`VsrRestore::seed_view`].
    /// Always `None` when a durable record exists.
    pub seed_view: Option<u32>,
}

/// Choose the join mode and supply the floor and seed for
/// [`VsrConsensus::restore_view`].
///
/// The server and simulator set `restarted` when a voter must probe as
/// a backup. For a group with multiple replicas, the
/// simulator's `PartitionMaterialisation::restored_consensus` sets it if
/// the copy recovered its log, completed an earlier initialization or joins
/// an existing history.
///
/// `created_view` is the view in which the metadata plane created the
/// group. See [`VsrRestore::seed_view`].
#[must_use]
pub const fn fresh_group_start(
    restarted: bool,
    durable_view: Option<(u32, u32)>,
    created_view: u32,
) -> FreshGroupStart {
    let join = if restarted {
        JoinMode::ProbeAsBackup {
            await_state_transfer: false,
        }
    } else {
        JoinMode::Init
    };
    let (view_fallback, seed_view) = match (durable_view, join) {
        (None, JoinMode::Init) => (None, Some(created_view)),
        _ => (Some(created_view), None),
    };
    FreshGroupStart {
        join,
        view_fallback,
        seed_view,
    }
}

impl<B, P> Project<Message<PrepareHeader>, VsrConsensus<B, P>> for Message<RoutedRequestHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    type Consensus = VsrConsensus<B, P>;

    #[expect(
        clippy::expect_used,
        reason = "an admitted request is within the message size limit, so the offset context fits a `u32`"
    )]
    fn project(self, consensus: &Self::Consensus) -> Message<PrepareHeader> {
        let message = if matches!(
            self.header().operation,
            Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
        ) {
            let header = *self.header();
            let body_start = size_of::<RoutedRequestHeader>();
            let payload_end = header.size as usize;
            let total_size = payload_end + PREPARED_OFFSET_OVERHEAD;
            let mut prepared = if message_bus::is_auto_commit_client(header.client)
                && self.as_slice().len() == total_size
            {
                let mut prepared = self;
                prepared
                    .as_mut_slice()
                    .copy_within(body_start..payload_end, body_start + 1);
                prepared
            } else {
                let mut prepared = Self::new(total_size);
                prepared.as_mut_slice()[body_start + 1..=payload_end].copy_from_slice(self.body());
                prepared
            };
            prepared.as_mut_slice()[body_start] = PREPARED_OFFSET_TAG;
            prepared.as_mut_slice()[payload_end + 1..total_size]
                .copy_from_slice(&header.owner_generation.to_le_bytes());
            prepared.transmute_header(|_, expanded: &mut RoutedRequestHeader| {
                *expanded = header;
                expanded.size =
                    u32::try_from(total_size).expect("admitted offset prepare fits u32");
            })
        } else {
            self
        };
        let op = consensus.sequencer.current_sequence() + 1;
        // Primary stamps the injected clock once at prepare-build (wall time
        // in production, virtual under the simulator); the value is
        // replicated to every backup so apply() reads the same timestamp
        // across the cluster (deterministic state-machine apply). Monotonic
        // wrapper guards against NTP rewinds; see
        // `VsrConsensus::next_monotonic_timestamp`.
        let timestamp = consensus.next_monotonic_timestamp();

        // Admission already checked each message. Bind its checksum into the
        // identity before the primary stamps the local offsets and time.
        let checksum_body = prepare_body_checksum(
            message.header().operation,
            message.header().client,
            message.as_slice(),
            message.header().size,
        );

        let prepared = message.transmute_header(|old, new| {
            *new = PrepareHeader {
                cluster: consensus.cluster,
                size: old.size,
                view: consensus.view.get(),
                release: old.release,
                command: Command::Prepare,
                replica: consensus.replica.get(),
                client: old.client,
                parent: consensus.last_prepare_checksum(),
                request_checksum: old.request_checksum,
                request: old.request,
                session: old.session,
                commit: consensus.commit_max.get(),
                op,
                timestamp,
                operation: old.operation,
                // The GROUP's own id, never the request's: a routed request
                // header can carry group 0, and journaling that would make
                // the stored prepare route to the wrong plane when repair
                // later ships it verbatim (live replication masked this;
                // repair replay is what broke).
                group: consensus.group,
                checksum_body,
                // Copied verbatim: carries the stamped acting user for client
                // ops (and the authenticated user on Register), so the in-apply
                // RBAC gate resolves the same identity on every backup.
                user_id: old.user_id,
                partition_incarnation: consensus.partition_incarnation(),
                configuration_epoch: consensus.configuration_epoch(),
                ..Default::default()
            }
        });
        // Last, because the checksum covers every other field. Gives the op the
        // stable identity the view-change merge compares across replicas; `parent`
        // chains it, so the log is hash-linked rather than nominally so.
        seal_prepare_checksum(prepared)
    }
}

impl<B, P> Project<Message<PrepareOkHeader>, VsrConsensus<B, P>> for Message<PrepareHeader>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    type Consensus = VsrConsensus<B, P>;

    #[expect(
        clippy::cast_possible_truncation,
        reason = "a `PrepareOk` frame is one header"
    )]
    fn project(self, consensus: &Self::Consensus) -> Message<PrepareOkHeader> {
        self.transmute_header(|old, new| {
            *new = PrepareOkHeader {
                command: Command::PrepareOk,
                parent: old.parent,
                prepare_checksum: old.checksum,
                request: old.request,
                cluster: consensus.cluster,
                replica: consensus.replica.get(),
                // It's important to use the view of the replica, not the received prepare!
                view: consensus.view.get(),
                op: old.op,
                commit: consensus.commit_max.get(),
                timestamp: old.timestamp,
                operation: old.operation,
                group: old.group,
                configuration_epoch: consensus.configuration_epoch(),
                // PrepareOk is header-only; the frame is exactly the header, so
                // `size` is the header size.
                size: std::mem::size_of::<PrepareOkHeader>() as u32,
                ..Default::default()
            };
            new.seal();
        })
    }
}

impl<B, P> Consensus for VsrConsensus<B, P>
where
    B: MessageBus,
    P: Pipeline<Entry = PipelineEntry>,
{
    type MessageBus = B;
    type Message<H>
        = server_common::Message<H>
    where
        H: ConsensusHeader;
    type RoutedRequestHeader = RoutedRequestHeader;
    type ReplicateHeader = PrepareHeader;
    type AckHeader = PrepareOkHeader;

    type Sequencer = LocalSequencer;
    type Pipeline = P;

    // The primary's self-ack is delivered via the loopback queue
    // (push_loopback / drain_loopback_into) rather than inline here,
    // so that WAL persistence can happen between pipeline insertion
    // and ack recording.
    fn pipeline_message(&self, plane: PlaneKind, message: &Self::Message<Self::ReplicateHeader>) {
        self.push_prepare_entry(plane, message, PipelineEntry::new(*message.header()));
    }

    fn verify_pipeline(&self) {
        let pipeline = self.pipeline.borrow();
        pipeline.verify();
    }

    fn is_follower(&self) -> bool {
        !self.is_primary()
    }

    fn is_normal(&self) -> bool {
        self.status() == Status::Normal
    }

    fn is_transferring(&self) -> bool {
        self.state_transfer_stage.get() != StateTransferStage::Idle
    }
}

#[cfg(test)]
mod fresh_group_start_tests;

#[cfg(test)]
mod request_queue_tests;

#[cfg(test)]
mod pipeline_entry_tests;

/// Fixtures every consensus test module needs.
#[cfg(test)]
pub mod test_bus;

#[cfg(test)]
mod timestamp_clamp_tests;

#[cfg(test)]
mod vsr_consensus_tests;

#[cfg(test)]
mod quorum_tests;

#[cfg(test)]
mod view_source_tests;

#[cfg(test)]
mod recovery_barrier_tests;

#[cfg(test)]
mod probe_answer_tests;

#[cfg(test)]
mod primary_hint_tests;

#[cfg(test)]
mod recovery_election_tests;

#[cfg(test)]
mod check_quorum_tests;

#[cfg(test)]
mod view_change_vote_tests;

#[cfg(test)]
mod history_certificate_tests;

#[cfg(test)]
mod adopted_view_claim_tests;

#[cfg(test)]
mod heartbeat_schedule_tests;

#[cfg(test)]
mod configuration_install_tests;
