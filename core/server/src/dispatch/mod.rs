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

//! Per-shard request dispatch: queue plumbing and the request funnel.
//!
//! The tree: [`host`] (the shard host: per-client queues, session manager,
//! connection-lost hook), [`session_ops`] (login/register/logout and their
//! replica forwards), [`partition`] (the partition data plane, both mesh ends),
//! [`reads`] (the non-replicated read router), [`submit`] (the shard-0
//! metadata-submit RPC), `authz` (the wire-path authorization gates),
//! `failure` (the wire failure channels and the one send exit for
//! host-built frames).
//!
//! Deliberate asymmetry (the two authz gates): replicated metadata ops are
//! authorized in-apply by the STM, in committed order on every replica;
//! partition and non-replicated ops never enter the metadata log, so `authz`
//! gates them pre-dispatch against this shard's applied permissioner. The
//! HTTP spine keeps its own equivalent gates (see `crate::http`) because its
//! error contract (404-before-403) is pinned client-visible behavior.

mod authz;
pub mod cluster;
mod failure;
mod fetch;
pub mod host;
pub mod login_error;
pub mod metadata_changes;
pub mod partition;
pub mod reads;
mod segment_delete;
pub mod session_ops;
pub mod submit;
#[cfg(test)]
pub mod test_support;

pub use crate::dispatch::failure::ClientOrigin;
use crate::dispatch::failure::{
    FrameChannel, send_deny_reply, send_eviction, send_host_frame, send_pre_consensus_deny,
    send_unbound_deny_reply, send_undeclared_operation_deny,
};
use crate::dispatch::partition::{
    dispatch_partition_request, handle_delete_segments_request, progress_keys,
};
use crate::dispatch::reads::handle_non_replicated_request;
use crate::dispatch::session_ops::{handle_login_register_request, handle_logout_request};
use crate::dispatch::submit::{committed_reply_commit, submit_client_request_on_owner};
use crate::reply_frame::build_raw_pat_reply;
use crate::rewrite::{RewriteDeny, tcp_chain};
use crate::session_manager::{ConnectionContext, SessionManager};
use crate::shell::{ShellBus, ShellShard, ShellShardHandle};
use ahash::{AHashMap, AHashSet};
use configs::server::ServerConfig;
use consensus::MetadataHandle;
use futures::future::{Either, select};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::codes::{
    BIND_SESSION_CODE, CANCEL_DEFERRED_REQUEST_CODE, FETCH_MESSAGES_CODE, LOGIN_REGISTER_CODE,
    LOGIN_USER_CODE, LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE, LOGOUT_USER_CODE, PING_CODE,
    POLL_MESSAGES_DEFERRED_CODE,
};
use iggy_binary_protocol::requests::messages::{FetchMessagesRequest, PollMessagesRequest};
use iggy_binary_protocol::requests::system::SessionIdentity;
use iggy_binary_protocol::requests::users::login_register::BindSecret;
use iggy_binary_protocol::{
    EvictionReason, GenericHeader, HEADER_SIZE, MAX_RECORD_REPLY_SIZE, Operation, RequestHeader,
    RoutedRequestHeader, WireDecode,
};
use iggy_common::{IggyError, IggyTimestamp, UserStatus};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use secrecy::ExposeSecret;
use server_common::Message;
use std::cell::{Cell, OnceCell, RefCell};
use std::collections::VecDeque;
use std::future::{Future, poll_fn};
use std::mem::offset_of;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Poll, Waker};
use tracing::{debug, warn};

type ClientRequestQueues = Rc<RefCell<AHashMap<u128, ClientRequestQueue>>>;

/// The frames one connection has queued for its drain, and their bytes.
#[derive(Default)]
struct ClientRequestQueue {
    requests: VecDeque<QueuedClientRequest>,
    bytes: u64,
}

impl ClientRequestQueue {
    fn push_back(&mut self, request: QueuedClientRequest) {
        self.bytes += request.bytes();
        self.requests.push_back(request);
    }

    fn remove(&mut self, index: usize) -> Option<QueuedClientRequest> {
        let request = self.requests.remove(index)?;
        self.bytes -= request.bytes();
        Some(request)
    }
}

impl FromIterator<QueuedClientRequest> for ClientRequestQueue {
    fn from_iter<I: IntoIterator<Item = QueuedClientRequest>>(requests: I) -> Self {
        let mut queue = Self::default();
        for request in requests {
            queue.push_back(request);
        }
        queue
    }
}

struct QueuedClientRequest {
    origin: ClientOrigin,
    message: Message<GenericHeader>,
    // A queued metadata barrier can change the namespace resolved by this frame.
    progress: Option<(u64, Option<ProgressKeys>)>,
}

impl QueuedClientRequest {
    const fn new(origin: ClientOrigin, message: Message<GenericHeader>) -> Self {
        Self {
            origin,
            message,
            progress: None,
        }
    }

    fn bytes(&self) -> u64 {
        self.message.as_slice().len() as u64
    }

    fn progress_keys(
        &mut self,
        metadata_frontier: u64,
        resolve: impl FnOnce(&Message<GenericHeader>) -> Option<ProgressKeys>,
    ) -> Option<&ProgressKeys> {
        if !matches!(self.progress, Some((frontier, _)) if frontier == metadata_frontier) {
            self.progress = Some((metadata_frontier, resolve(&self.message)));
        }
        self.progress.as_ref().and_then(|(_, keys)| keys.as_ref())
    }
}

/// Requests one client may have queued behind a request this shard has not
/// answered yet.
///
/// The drain loop below serves the frames of one client in arrival order, and
/// a frame it must finish before the next one can hold it for a while: a login
/// or a logout awaits consensus, a `BIND_SESSION` can be HELD for the
/// read-your-writes budget (see `crate::dispatch::reads`), and any frame can
/// wait for room under the in-flight cap or for the metadata lane of
/// [`ClientDrain`], or for room in the reply queue of a client that reads
/// slowly. Without a cap, a client that keeps pipelining through such a stall
/// grows its queue - and this node's memory - unbounded.
///
/// Overflow is ANSWERED, not dropped: `TransientNotAccepted` is the honest
/// code, since the frame provably never entered any pipeline, so the SDK may
/// re-issue it anywhere, including here once the queue drains. Sized far above
/// any SDK's in-flight window, so it only ever fires under a genuine stall.
/// The deny does not wait for room in the reply queue, so with that queue
/// full it closes the connection. `message_bus.client_request_queue_bytes_max`
/// bounds the same queue by bytes and refuses a frame past it the same way,
/// unless the queue is empty.
const MAX_QUEUED_CLIENT_REQUESTS: usize = 1024;
type ActiveClientRequests = Rc<RefCell<AHashMap<u128, Rc<ClientDrain>>>>;
type ConsumerProgress = (u64, u8, usize);

/// The progress lanes of one frame: one, or one per partition of a fetch.
/// [`ClientDrain`] admits a frame only when it can take all of its lanes at
/// once, so a frame never holds part of them and needs no lane order.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ProgressKeys {
    One(ConsumerProgress),
    Many(Vec<ConsumerProgress>),
}

impl ProgressKeys {
    fn as_slice(&self) -> &[ConsumerProgress] {
        match self {
            Self::One(key) => std::slice::from_ref(key),
            Self::Many(keys) => keys,
        }
    }
}

/// No command has this code, so the request counter books a frame without a
/// declared command as unknown.
const UNDECLARED_COMMAND_CODE: u32 = u32::MAX;

// BindSession authenticates with the registered secret, never with the
// public client id and epoch alone. It retains the original retry identity;
// unbound replicated frames still fail with Eviction(NoSession).

#[allow(clippy::too_many_arguments)]
fn enqueue_client_request<B, MJ, S, SB>(
    bus: &B,
    shard_handle: &ShellShardHandle<B, MJ, S, SB>,
    sessions: &Rc<RefCell<SessionManager>>,
    server_config: &Arc<ServerConfig>,
    queues: &ClientRequestQueues,
    active: &ActiveClientRequests,
    client_id: u128,
    message: Message<GenericHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if let Some(shard) = upgrade_shard_handle(shard_handle) {
        shard
            .metrics()
            .record_client_request(client_request_code(&message));
    }
    // Captured on arrival: every reply to this frame, however late, goes to the
    // connection that sent it.
    let origin = ClientOrigin::capture(bus, client_id);
    if let Ok(cancel) = message.try_as_typed::<RequestHeader>()
        && cancel.header().operation == Operation::NonReplicated
        && cancel.header().reserved == CANCEL_DEFERRED_REQUEST_CODE.to_le_bytes()
        && cancel.body().is_empty()
        && sessions.borrow().cancel_deferred_request(
            client_id,
            cancel.header().client,
            cancel.header().session,
            cancel.header().request,
            bus.realtime_micros(),
        )
    {
        // Cancellation bypasses admission limits. A poll still queued behind
        // another operation must be removed before it can be admitted.
        let mut cancelled = Vec::new();
        let mut queues = queues.borrow_mut();
        if let Some(queue) = queues.get_mut(&client_id) {
            for index in (0..queue.requests.len()).rev() {
                let matches = queue.requests[index]
                    .message
                    .try_as_typed::<RequestHeader>()
                    .is_ok_and(|request| {
                        let header = request.header();
                        header.deferred_cancellation().is_some()
                            && header.client == cancel.header().client
                            && header.session == cancel.header().session
                            && header.request == cancel.header().request
                    });
                if matches
                    && let Some(removed) = queue.remove(index)
                    && commits_on_read(&removed.message)
                {
                    cancelled.push(removed);
                }
            }
            if queue.requests.is_empty() {
                queues.remove(&client_id);
            }
        }
        drop(queues);
        // A committing request answers its cancel once, so the client knows it stored nothing.
        for removed in cancelled {
            deny_cancelled_client_request(shard_handle, removed.origin, removed.message);
        }
        if let Some(drain) = active.borrow().get(&client_id) {
            drain.wake();
        }
        return;
    }
    {
        let request = QueuedClientRequest::new(origin.queued(), message);
        let bytes_max = server_config
            .message_bus
            .client_request_queue_bytes_max
            .as_bytes_u64();
        let mut queues = queues.borrow_mut();
        let queue = queues.entry(client_id).or_default();
        if queue.requests.len() >= MAX_QUEUED_CLIENT_REQUESTS
            || (!queue.requests.is_empty() && queue.bytes + request.bytes() > bytes_max)
        {
            // Borrow released before the deny, which spawns onto this same
            // task and would otherwise re-enter the table.
            drop(queues);
            deny_overflowing_client_request(shard_handle, origin, request.message);
            return;
        }
        queue.push_back(request);
    }
    let running = active.borrow().get(&client_id).cloned();
    if let Some(drain) = running {
        // A drain with requests in flight parks on an empty queue.
        drain.wake();
        return;
    }
    let drain = Rc::new(ClientDrain::new(server_config));
    active.borrow_mut().insert(client_id, Rc::clone(&drain));

    let shard_handle = Rc::clone(shard_handle);
    let sessions = Rc::clone(sessions);
    let server_config = Arc::clone(server_config);
    let queues = Rc::clone(queues);
    let active = Rc::clone(active);
    bus.spawn(async move {
        let _slot = ActiveDrainSlot { active, client_id };
        // The handle is set once the shard is built. A frame that beats it
        // stays queued and the client's next frame drains both, which needs
        // the entry removed on this path too - the guard above does it.
        let Some(shard) = upgrade_shard_handle(&shard_handle) else {
            return;
        };
        drain_client_requests(shard, sessions, server_config, queues, &drain, client_id).await;
    });
}

/// The command code of a client frame: the code in the header of a
/// non-replicated request, else the code of its operation.
fn client_request_code(message: &Message<GenericHeader>) -> u32 {
    let Ok(request) = message.try_as_typed::<RequestHeader>() else {
        return UNDECLARED_COMMAND_CODE;
    };
    let header = request.header();
    match header.operation {
        Operation::NonReplicated => u32::from_le_bytes(header.reserved),
        // Both logins travel as `Register`, which no command code names.
        Operation::Register => LOGIN_REGISTER_CODE,
        Operation::Logout => LOGOUT_USER_CODE,
        operation => operation
            .to_command_code()
            .unwrap_or(UNDECLARED_COMMAND_CODE),
    }
}

/// Answer a request that arrived with this client's queue already at
/// [`MAX_QUEUED_CLIENT_REQUESTS`] or its byte budget with the retryable
/// transient denial.
///
/// Spawned rather than awaited: the enqueue path is sync (it runs straight off
/// frame arrival) and the reply goes out on the bus. The header decodes as in
/// the drain loop: an undeclared operation byte gets the `InvalidCommand` deny
/// instead of the transient one, because no retry of that frame can succeed,
/// and any other header that will not cast is dropped. A frame that arrives
/// before the shard is built is dropped too: nothing exists yet to render a
/// reply from.
fn deny_overflowing_client_request<B, MJ, S, SB>(
    shard_handle: &ShellShardHandle<B, MJ, S, SB>,
    origin: ClientOrigin,
    message: Message<GenericHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    // Unreachable in practice: a listener binds only after the build backfills
    // the weak self-reference, which `crate::boot` pins with a `debug_assert`.
    // Dropped rather than admitted past the cap -- the cap exists to refuse
    // this frame, and the deny itself needs the shard for its metric and reply.
    let Some(shard) = upgrade_shard_handle(shard_handle) else {
        warn!(
            transport_client_id,
            "dropping over-queue client request received before the shard was built"
        );
        return;
    };
    shard.metrics().record_client_request_denied_queue_full();
    let bus = shard.bus.clone();
    bus.spawn(async move {
        let Some(request) = decode_or_deny_client_request(&shard, origin, message).await else {
            return;
        };
        let request = request.into_routed();
        debug!(
            transport_client_id,
            operation = ?request.header().operation,
            "denying client request retryable: this connection's request queue is full"
        );
        send_deny_reply(
            &shard,
            origin,
            request.header(),
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
    });
}

/// Whether a deferred request stores the offset of what it reads.
fn commits_on_read(message: &Message<GenericHeader>) -> bool {
    let Ok(request) = message.try_as_typed::<RequestHeader>() else {
        return false;
    };
    match u32::from_le_bytes(request.header().reserved) {
        POLL_MESSAGES_DEFERRED_CODE => {
            PollMessagesRequest::peek_progress(request.body()).is_ok_and(|(_, commits)| commits)
        }
        FETCH_MESSAGES_CODE => {
            FetchMessagesRequest::decode_from(request.body()).is_ok_and(|fetch| fetch.auto_commit)
        }
        _ => false,
    }
}

/// Answers a committing request that a cancel removed from the queue before
/// it ran with `TransientNotAccepted`: it stored nothing.
fn deny_cancelled_client_request<B, MJ, S, SB>(
    shard_handle: &ShellShardHandle<B, MJ, S, SB>,
    origin: ClientOrigin,
    message: Message<GenericHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(shard) = upgrade_shard_handle(shard_handle) else {
        return;
    };
    let bus = shard.bus.clone();
    bus.spawn(async move {
        let Some(request) = decode_or_deny_client_request(&shard, origin, message).await else {
            return;
        };
        let request = request.into_routed();
        send_deny_reply(
            &shard,
            origin,
            request.header(),
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
    });
}

/// Holds a client's one drain entry for as long as its drain task lives.
///
/// Removing it from the task's own `Drop` covers every exit, the panic compio
/// catches included: an entry left with no live drain queues every later
/// frame for that client forever. It also keeps the removal out of the
/// connection-lost hook, which fires from the transport task and could
/// otherwise remove the entry under a drain suspended at an `.await`.
struct ActiveDrainSlot {
    active: ActiveClientRequests,
    client_id: u128,
}

impl Drop for ActiveDrainSlot {
    fn drop(&mut self) {
        self.active.borrow_mut().remove(&self.client_id);
    }
}

/// The state that the drain task of one connection shares with the requests
/// it runs inline or in child tasks.
///
/// Reads stay on the drain until another frame queues, then the same pinned
/// future continues in a child task with its admission and progress guards.
/// The drain takes the frames of the connection in arrival order and runs the
/// prologue of each. Login, logout, `BIND_SESSION` and partition admission
/// finish on the drain. Metadata commits run in tasks, but later non-PING
/// frames wait in the queue until the metadata lane releases, before they
/// capture session state or resolve a namespace. This orders dispatch, not local
/// metadata catch-up: partition writes still resolve from this shard's STM
/// without waiting for the connection watermark. PING can pass that queue.
/// Stored-offset reads, Next/auto-commit polls and explicit offset writes share
/// a lane per resolved namespace and consumer until their reply or wait expiry.
/// Expiry releases only this connection's guard, not an admitted mutation, which
/// may still commit after later progress. Independent requests can pass a queued
/// conflict, but cannot pass a queued session or metadata barrier. A PING still waits
/// behind a frame already suspended in admission or binding.
///
/// `capacity` caps running tasks at `message_bus.client_queue_capacity`, and a
/// partition write counts until its reply. A reply waits for room in the
/// outbound queue of the same size, and its task keeps the permit until then,
/// so a burst of replies to a client that reads them never closes the
/// connection. A frame the drain answers itself waits there too, and the
/// frames behind it wait in the queue.
///
/// A metadata write, a segment delete, a login and a logout also take the
/// metadata lane, which holds one of them at a time. The metadata client
/// table keeps one pending write per client and refuses a lower request id
/// after a higher one committed, so a second write in flight would fail with
/// `TransientNotAccepted` or `RequestTooOld`. The lane also runs the rewrite of
/// a write after the previous write replied, because the rewrite reads state
/// that the previous write can change.
///
/// At the cap or the lane the drain waits, and the frames behind it queue up
/// to [`MAX_QUEUED_CLIENT_REQUESTS`]. While tasks run, the drain outlives its
/// queue, so the cap and the lane still count them when the next frame
/// arrives.
pub(in crate::dispatch) struct ClientDrain {
    capacity: usize,
    in_flight: Cell<usize>,
    /// Whether a frame holds the metadata lane.
    metadata_write: Cell<bool>,
    progress: RefCell<AHashSet<ConsumerProgress>>,
    /// The queue that the drain task serves, set when the task starts.
    queue: OnceCell<(ClientRequestQueues, u128)>,
    /// How many frames waited in that queue ahead of the request that the
    /// drain took last. They are older than it, and the drain takes no other
    /// frame while it runs that request inline.
    passed: Cell<usize>,
    /// The applied metadata frontier when a partition request of this
    /// connection last waited for it in vain. While the frontier stays
    /// there, the next requests ahead of it are refused without a wait. The
    /// drain starts from the mark of its connection and hands it back when
    /// it ends, so a retry on an idle connection does not wait again.
    frontier_wait_expired_at: Cell<Option<u64>>,
    /// The drain task, while it waits for a frame or for room to admit one.
    parked: Cell<Option<Waker>>,
}

/// What a frame waits for before [`ClientDrain::admit`] counts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Admission {
    /// Room under the in-flight cap.
    Cap,
    /// Room under the cap and a free metadata lane.
    MetadataLane,
}

impl ClientDrain {
    pub(in crate::dispatch) fn new(server_config: &ServerConfig) -> Self {
        Self {
            capacity: server_config.message_bus.client_queue_capacity,
            in_flight: Cell::new(0),
            metadata_write: Cell::new(false),
            progress: RefCell::default(),
            queue: OnceCell::new(),
            passed: Cell::new(0),
            frontier_wait_expired_at: Cell::new(None),
            parked: Cell::new(None),
        }
    }

    /// Count one more request task, after waiting for what `admission` needs.
    #[allow(clippy::future_not_send)]
    async fn admit(self: &Rc<Self>, admission: Admission) -> InFlight {
        let metadata_write = admission == Admission::MetadataLane;
        poll_fn(|cx| {
            if self.in_flight.get() < self.capacity
                && !(metadata_write && self.metadata_write.get())
            {
                return Poll::Ready(());
            }
            self.parked.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await;
        self.in_flight.set(self.in_flight.get() + 1);
        if metadata_write {
            self.metadata_write.set(true);
        }
        InFlight {
            drain: Rc::clone(self),
            metadata_write,
            progress: None,
        }
    }

    fn admit_progress(self: &Rc<Self>, keys: ProgressKeys) -> InFlight {
        self.progress
            .borrow_mut()
            .extend(keys.as_slice().iter().copied());
        self.in_flight.set(self.in_flight.get() + 1);
        InFlight {
            drain: Rc::clone(self),
            metadata_write: false,
            progress: Some(keys),
        }
    }

    /// Wait until a frame arrives or a request task ends.
    #[allow(clippy::future_not_send)]
    async fn park(&self) {
        let mut parked = false;
        poll_fn(|cx| {
            if parked {
                return Poll::Ready(());
            }
            parked = true;
            self.parked.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await;
    }

    fn wake(&self) {
        if let Some(waker) = self.parked.take() {
            waker.wake();
        }
    }
}

/// One request task counted by its [`ClientDrain`]. The task owns it, so the
/// count drops when the task ends or the runtime drops it.
pub struct InFlight {
    drain: Rc<ClientDrain>,
    metadata_write: bool,
    progress: Option<ProgressKeys>,
}

impl InFlight {
    /// Moves the progress lane of an offset write to `key`, which the write
    /// resolved after the drain took it: without a lane, because its target
    /// did not resolve there yet, or with the lane of metadata that changed
    /// meanwhile. `false` when another request of the connection holds `key`:
    /// nothing orders the two then, and a second holder would free the lane
    /// of the first when it ends. Also `false` when an older frame of the
    /// connection still waits in the queue for `key`, as `resolve` reads its
    /// lanes now: the write would pass it.
    pub(in crate::dispatch) fn claim_progress(
        &mut self,
        key: ConsumerProgress,
        resolve: impl Fn(&Message<GenericHeader>) -> Option<ProgressKeys>,
    ) -> bool {
        if matches!(self.progress, Some(ProgressKeys::One(held)) if held == key) {
            return true;
        }
        // A cancel can remove one of the frames that the drain passed. The
        // check then reads one younger frame, which only refuses more.
        if let Some((queues, client_id)) = self.drain.queue.get()
            && queues.borrow().get(client_id).is_some_and(|queue| {
                queue
                    .requests
                    .iter()
                    .take(self.drain.passed.get())
                    .any(|queued| {
                        resolve(&queued.message).is_some_and(|keys| keys.as_slice().contains(&key))
                    })
            })
        {
            return false;
        }
        let mut progress = self.drain.progress.borrow_mut();
        if !progress.insert(key) {
            return false;
        }
        // No wake: the drain runs this request inline and checks the lanes
        // again when it pops next.
        if let Some(stale) = self.progress.replace(ProgressKeys::One(key)) {
            for key in stale.as_slice() {
                progress.remove(key);
            }
        }
        true
    }
}

impl Drop for InFlight {
    fn drop(&mut self) {
        self.drain.in_flight.set(self.drain.in_flight.get() - 1);
        if self.metadata_write {
            self.drain.metadata_write.set(false);
        }
        if let Some(keys) = &self.progress {
            let mut progress = self.drain.progress.borrow_mut();
            for key in keys.as_slice() {
                progress.remove(key);
            }
        }
        self.drain.wake();
    }
}

#[allow(clippy::future_not_send)]
async fn drain_client_requests<B, MJ, S, SB>(
    shard: Rc<ShellShard<B, MJ, S, SB>>,
    sessions: Rc<RefCell<SessionManager>>,
    server_config: Arc<ServerConfig>,
    queues: ClientRequestQueues,
    drain: &Rc<ClientDrain>,
    client_id: u128,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    drain.queue.get_or_init(|| (Rc::clone(&queues), client_id));
    drain
        .frontier_wait_expired_at
        .set(sessions.borrow().frontier_wait_expired_at(client_id));
    loop {
        let metadata_frontier = shard.plane.metadata().applied_frontier().get();
        let next = pop_next_client_request(&queues, client_id, |queued| {
            if is_ping(&queued.message) {
                return true;
            }
            if drain.metadata_write.get() {
                return false;
            }
            // A deferred request waits for room in the queue, where a cancel
            // still finds it, not at the cap where nothing does.
            if drain.in_flight.get() >= drain.capacity
                && queued
                    .message
                    .try_as_typed::<RequestHeader>()
                    .is_ok_and(|request| request.header().deferred_cancellation().is_some())
            {
                return false;
            }
            queued
                .progress_keys(metadata_frontier, |message| progress_keys(&shard, message))
                .is_none_or(|keys| {
                    let held = drain.progress.borrow();
                    drain.in_flight.get() < drain.capacity
                        && !keys.as_slice().iter().any(|key| held.contains(key))
                })
        });
        if let Some((passed, queued)) = next {
            drain.passed.set(passed);
            let progress = queued
                .progress
                .and_then(|(_, keys)| keys)
                .map(|keys| drain.admit_progress(keys));
            handle_client_request(
                &shard,
                &sessions,
                &server_config,
                &queues,
                drain,
                queued.origin,
                queued.message,
                progress,
            )
            .await;
        } else if drain.in_flight.get() == 0 {
            sessions
                .borrow_mut()
                .record_frontier_wait_expired(client_id, drain.frontier_wait_expired_at.get());
            return;
        } else {
            drain.park().await;
        }
    }
}

/// Takes the next frame of `client_id` that can run, with the number of
/// older frames that stay queued ahead of it.
fn pop_next_client_request(
    queues: &ClientRequestQueues,
    client_id: u128,
    mut ready: impl FnMut(&mut QueuedClientRequest) -> bool,
) -> Option<(usize, QueuedClientRequest)> {
    // Freed as soon as it drains empty. Keeping it would cost the connection
    // one `VecDeque` (at its peak depth, since `pop_front` never gives
    // capacity back), and the connection-lost hook cannot be the sole owner:
    // the dispatch task can still deliver a buffered frame after the hook
    // ran, and `client_id` is never reused, so that entry would live until
    // process exit.
    let mut queues = queues.borrow_mut();
    let queue = queues.get_mut(&client_id)?;
    let mut waiting = false;
    let mut barrier = false;
    let index = queue.requests.iter_mut().position(|queued| {
        if is_ping(&queued.message) {
            return true;
        }
        if barrier {
            return false;
        }
        let orders_followers =
            queued
                .message
                .try_as_typed::<RequestHeader>()
                .map_or(true, |request| {
                    let header = request.header();
                    if header.operation == Operation::NonReplicated {
                        header.reserved[..4] == BIND_SESSION_CODE.to_le_bytes()
                    } else {
                        !header.operation.is_partition()
                    }
                });
        if waiting && orders_followers {
            barrier = true;
            return false;
        }
        if ready(queued) {
            return true;
        }
        waiting = true;
        barrier = orders_followers;
        false
    })?;
    let message = queue.remove(index);
    if queue.requests.is_empty() {
        queues.remove(&client_id);
    }
    message.map(|message| (index, message))
}

fn is_ping(message: &Message<GenericHeader>) -> bool {
    message
        .try_as_typed::<RequestHeader>()
        .is_ok_and(|request| {
            let header = request.header();
            header.operation == Operation::NonReplicated
                && header.reserved[..4] == PING_CODE.to_le_bytes()
        })
}

/// Where the funnel routes a client request. Derived by [`classify`], which
/// IS the routing: [`handle_client_request`] matches on its result. The
/// variant ORDER mirrors the order of the checks inside [`classify`], and
/// that order is semantics (documented there).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::dispatch) enum RequestClass {
    /// Legacy pre-register login code: rejected with a typed
    /// `MalformedLogin` eviction before the session gate.
    LegacyLogin,
    /// Non-replicated code other than PING on an unbound transport:
    /// denied `Unauthenticated` (plain deny reply, never an eviction).
    UnauthenticatedRead,
    /// Non-replicated read for the reads router.
    NonReplicatedRead,
    /// The register handshake (`session == 0 && request == 0`).
    LoginRegister,
    Logout,
    /// Replicated operation on an unbound transport: `Eviction(NoSession)`.
    UnboundReplicated,
    /// Neither a partition nor a metadata consensus op: resolved to a
    /// replicated `TruncatePartition` by the owning shard.
    DeleteSegments,
    /// Partition-plane operation.
    Partition,
    /// Everything else: replicated metadata consensus.
    ReplicatedMetadata,
}

/// Route a client request: [`handle_client_request`] matches on the result,
/// so this function IS the routing and the order of the checks below is the
/// semantics. Pure: `bound` stands for
/// `sessions.get_session(transport_client_id).is_some()`, the only session
/// fact the checks consult.
///
/// The pins, in check order:
/// - the legacy-login rejection precedes the session gate: a legacy code
///   must get the typed `MalformedLogin` eviction, not the generic
///   unauthenticated deny;
/// - the pre-auth allowlist is PING only; `GET_CLUSTER_METADATA` is
///   deliberately NOT pre-auth (see the funnel's auth-bypass guard);
/// - poll-messages and consumer-offset reads are non-replicated CODES, not
///   partition operations: they classify
///   [`RequestClass::NonReplicatedRead`] and route inside the reads router;
/// - a `Register` with `session != 0` or `request != 0` falls through to
///   the default. Those rows are classify-only: `RequestHeader::validate`
///   rejects such a header before the funnel sees it, so no mid-session
///   register ever reaches consensus;
/// - `DeleteSegments` is neither a partition nor a metadata op, so its
///   check sits before `is_partition`;
/// - the checksum and heartbeat pre-gates run BEFORE classification in the
///   funnel.
pub(in crate::dispatch) fn classify(header: &RoutedRequestHeader, bound: bool) -> RequestClass {
    if header.operation == Operation::NonReplicated {
        let nr_code = non_replicated_code(header);
        if matches!(
            nr_code,
            LOGIN_USER_CODE | LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE
        ) {
            return RequestClass::LegacyLogin;
        }
        if !matches!(
            nr_code,
            PING_CODE | iggy_binary_protocol::codes::BIND_SESSION_CODE
        ) && !bound
        {
            return RequestClass::UnauthenticatedRead;
        }
        return RequestClass::NonReplicatedRead;
    }
    if header.operation == Operation::Register && header.session == 0 && header.request == 0 {
        return RequestClass::LoginRegister;
    }
    if header.operation == Operation::Logout {
        return RequestClass::Logout;
    }
    if !bound {
        return RequestClass::UnboundReplicated;
    }
    if header.operation == Operation::DeleteSegments {
        return RequestClass::DeleteSegments;
    }
    if header.operation.is_partition() {
        return RequestClass::Partition;
    }
    RequestClass::ReplicatedMetadata
}

/// The command code a `NonReplicated` header carries in its first four
/// reserved bytes.
fn non_replicated_code(header: &RoutedRequestHeader) -> u32 {
    u32::from_le_bytes(header.reserved[..4].try_into().unwrap())
}

/// A copy of the header of a client frame whose operation byte this build
/// does not declare, for the deny to patch and echo. A declared byte costs
/// one read and no copy.
fn undeclared_operation_header(message: &Message<GenericHeader>) -> Option<[u8; HEADER_SIZE]> {
    let header = message.as_slice().get(..HEADER_SIZE)?;
    if Operation::is_known_code(header[offset_of!(RequestHeader, operation)]) {
        return None;
    }
    header.try_into().ok()
}

/// Type a client frame as a request. A frame whose operation byte this build
/// does not declare gets the `InvalidCommand` deny, and any other header that
/// will not cast is dropped with a warning: both return `None`. Probing the
/// byte first skips the cast's command check, which is safe because the
/// transport admits only `Request` frames.
#[allow(clippy::future_not_send)]
async fn decode_or_deny_client_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    message: Message<GenericHeader>,
) -> Option<Message<RequestHeader>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    if let Some(request_header) = undeclared_operation_header(&message) {
        send_undeclared_operation_deny(shard, origin, request_header).await;
        return None;
    }
    match message.try_into_typed::<RequestHeader>() {
        Ok(request) => Some(request),
        Err(error) => {
            warn!(
                transport_client_id,
                error = %error,
                "dropping client request with invalid header"
            );
            None
        }
    }
}

#[allow(
    clippy::future_not_send,
    clippy::too_many_arguments,
    clippy::too_many_lines
)]
async fn handle_client_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    server_config: &Arc<ServerConfig>,
    queues: &ClientRequestQueues,
    drain: &Rc<ClientDrain>,
    origin: ClientOrigin,
    message: Message<iggy_binary_protocol::GenericHeader>,
    progress: Option<InFlight>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let Some(request) = decode_or_deny_client_request(shard, origin, message).await else {
        return;
    };
    // Promote to the server-internal routed shape at the boundary: the
    // client wire carries no group (it is derived -- plane from `operation`,
    // partition target from the payload), so it starts unset here and the
    // resolution sites below stamp it before anything routes on it.
    let request = request.into_routed();

    // ONE `connections` walk for the whole prologue. Any request is liveness
    // proof, not just PING: an idle-but-active client (e.g. an admin issuing
    // reads between long sleeps) must not be evicted by the heartbeat
    // verifier. A genuinely dead connection sends nothing, so the intended
    // stale-client eviction still fires.
    // Bound, not matched: a `match` on `borrow_mut()` would hold the guard
    // across the arm that borrows again.
    let include_attachment = request.header().operation == Operation::NonReplicated;
    let mut touched = sessions.borrow_mut().touch_connection(
        transport_client_id,
        include_attachment,
        shard.bus.monotonic_now(),
        shard.bus.realtime_micros(),
    );
    if touched.is_none() {
        // A transport's first frame: the peer address and transport kind live
        // on the bus, so only this path pays that lookup.
        ensure_transport_connection(shard, sessions, transport_client_id);
        touched = sessions.borrow_mut().touch_connection(
            transport_client_id,
            include_attachment,
            shard.bus.monotonic_now(),
            shard.bus.realtime_micros(),
        );
    }
    let ConnectionContext {
        bound,
        attachment,
        user_id,
        address: client_address,
        metadata_watermark,
        protocol_version,
    } = touched.unwrap_or_default();
    let origin = if iggy_binary_protocol::routes_by_epoch(protocol_version) {
        origin
    } else {
        origin.routing_by_view()
    };

    // Borrowed, not copied: the 256-byte header is only worth a by-value
    // snapshot where an arm rewrites it (`ReplicatedMetadata`) and still has
    // to echo the client's original fields on a deny.
    let header = request.header();
    let class = classify(header, bound.is_some());
    if (class == RequestClass::ReplicatedMetadata
        || (class == RequestClass::NonReplicatedRead
            && bound.is_some()
            && !matches!(
                non_replicated_code(header),
                PING_CODE
                    | BIND_SESSION_CODE
                    | iggy_binary_protocol::codes::GET_CLUSTER_METADATA_CODE
            )))
        && shard.plane.metadata().mux_stm.streams().read(|streams| {
            streams
                .cluster
                .removed_metadata_voter(shard.replica_topology().self_replica_id)
                .is_some()
        })
    {
        send_deny_reply(shard, origin, header, IggyError::NotPrimary.as_code()).await;
        return;
    }
    match class {
        RequestClass::LegacyLogin => {
            // Legacy (pre-register) login codes. The server authenticates only via
            // the Register handshake (LOGIN_REGISTER / LOGIN_REGISTER_WITH_PAT,
            // Operation::Register); the vsr SDK funnels both logins there and never
            // emits these. Reject them uniformly with a typed MalformedLogin (the
            // SDK maps it to InvalidFormat) before the session gate, so a legacy or
            // foreign client fails fast instead of getting the generic
            // Unauthenticated deny the pre-auth guard would send unbound, or the
            // silent empty-ok Reply the bound non-replicated path would send.
            let nr_code = non_replicated_code(header);
            warn!(
                transport_client_id,
                code = nr_code,
                "rejecting legacy login code; server requires the register handshake"
            );
            send_eviction(
                shard,
                origin,
                header.client,
                EvictionReason::MalformedLogin,
                "legacy_login_rejection",
            )
            .await;
        }
        RequestClass::UnauthenticatedRead => {
            let nr_code = non_replicated_code(header);
            // No per-code exemption: every in-tree SDK reads the roster only
            // after login, so an unauthenticated roster read is a real event
            // and not something to hide at debug.
            warn!(
                transport_client_id,
                code = nr_code,
                "denying pre-auth non-replicated read with Unauthenticated"
            );
            // A plain deny Reply, not an Eviction: there is no session to
            // evict, and an Eviction is session-terminal by wire contract,
            // so SDKs would tear down the very connection their login is
            // about to use. The status channel carries the error the same
            // way the request-checksum denial above does.
            send_unbound_deny_reply(
                shard,
                origin,
                request.header(),
                IggyError::Unauthenticated.as_code(),
            )
            .await;
        }
        RequestClass::NonReplicatedRead => {
            // The auth-bypass guard is `classify`'s `UnauthenticatedRead` class:
            // `PING`, the liveness probe, is the only pre-auth code, on every
            // roster shape. `GET_CLUSTER_METADATA` describes the private replica
            // network and is not something an unauthenticated caller gets to
            // read; a client that dialed a backup no longer needs it to find the
            // leader, because the backup authenticates the login locally and
            // forwards only the consensus proposal
            // (`submit_register_local_or_forward`). Every other non-replicated
            // code MUST go through Register first, which binds the acting user
            // the per-op authz gates resolve.
            let context = ConnectionContext {
                bound,
                attachment,
                user_id,
                address: client_address,
                metadata_watermark,
                protocol_version,
            };
            // `ClientDrain` says which frames stay on the drain.
            if matches!(
                non_replicated_code(header),
                PING_CODE | BIND_SESSION_CODE | CANCEL_DEFERRED_REQUEST_CODE
            ) {
                handle_non_replicated_request(
                    shard,
                    sessions,
                    server_config,
                    origin,
                    request,
                    context,
                    MAX_RECORD_REPLY_SIZE,
                )
                .await;
                return;
            }
            let in_flight = match progress {
                Some(progress) => progress,
                None => drain.admit(Admission::Cap).await,
            };
            let task_shard = Rc::clone(shard);
            let task_sessions = Rc::clone(sessions);
            let task_config = Arc::clone(server_config);
            // Heap pinning lets a suspended read move to a child task without
            // restarting its handler or releasing its progress guard.
            let mut read = Box::pin(async move {
                let _in_flight = in_flight;
                handle_non_replicated_request(
                    &task_shard,
                    &task_sessions,
                    &task_config,
                    origin,
                    request,
                    context,
                    MAX_RECORD_REPLY_SIZE,
                )
                .await;
            });
            let completed = poll_fn(|cx| {
                drain.parked.set(Some(cx.waker().clone()));
                if read.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                if queues
                    .borrow()
                    .get(&transport_client_id)
                    .is_some_and(|queue| !queue.requests.is_empty())
                {
                    return Poll::Ready(false);
                }
                Poll::Pending
            })
            .await;
            drain.parked.take();
            if !completed {
                shard.bus.spawn(read);
            }
        }
        RequestClass::LoginRegister => {
            let _in_flight = drain.admit(Admission::MetadataLane).await;
            handle_login_register_request(
                shard,
                sessions,
                &server_config.external_auth,
                origin,
                request,
            )
            .await;
        }
        RequestClass::Logout => {
            let _in_flight = drain.admit(Admission::MetadataLane).await;
            handle_logout_request(shard, sessions, origin, request).await;
        }
        RequestClass::UnboundReplicated => {
            // Replicated request on an unbound transport. Without this short-
            // circuit, the rewrite below overwrites `header.client` with
            // `transport_client_id` and dispatches; the request_preflight then
            // rejects with `NoSession`/`Fenced` and the failure disappears
            // silently, wedging the SDK until the socket timeout. A typed
            // `Eviction(NoSession)` is right here, unlike the plain deny of
            // `UnauthenticatedRead`: a replicated request implies the client
            // believes it has a session, and that session is gone, so it must
            // register again. An empty status-0 Reply is not safe here, because
            // SendMessages is the one replicated operation without a result
            // section, and its decoder would read the empty body as a
            // successful send.
            warn!(
                transport_client_id,
                operation = ?header.operation,
                "rejecting replicated request from unbound transport with Eviction(NoSession)"
            );
            // The eviction context is best-effort off the metadata consensus
            // (peer shards have none; zeroes are cosmetic -- the SDK only
            // reads the reason), and the evicted id is the transport id: no
            // VSR session exists to name.
            send_eviction(
                shard,
                origin,
                transport_client_id,
                EvictionReason::NoSession,
                "unbound_replicated_request",
            )
            .await;
        }
        RequestClass::DeleteSegments => {
            // DeleteSegments is neither a partition nor a metadata consensus op: the
            // owning shard resolves the requested count to a concrete offset, then a
            // `TruncatePartition` is replicated through metadata (Option A). Each
            // replica's reconciler trims to the committed watermark. `classify`
            // names it ahead of the partition and metadata classes.
            let in_flight = drain.admit(Admission::MetadataLane).await;
            if !holds_binding(&shard.bus, sessions, transport_client_id, bound) {
                evict_lapsed_binding(shard, origin, transport_client_id).await;
                return;
            }
            let task_shard = Rc::clone(shard);
            shard.bus.spawn(async move {
                let _in_flight = in_flight;
                handle_delete_segments_request(&task_shard, origin, bound, &request).await;
            });
        }
        RequestClass::Partition => {
            // `bound` is Some here: `classify` sends unbound transports to
            // `UnboundReplicated`.
            let (vsr_client_id, bound_session) = bound.unwrap_or((0, 0));
            let consumer_session = {
                let attachment = sessions
                    .borrow()
                    .attached_consumer_session(transport_client_id);
                match attachment {
                    Ok(attachment) => attachment,
                    Err(error) => {
                        send_deny_reply(shard, origin, request.header(), error.as_code()).await;
                        return;
                    }
                }
            };
            let in_flight = match progress {
                Some(progress) => progress,
                None => drain.admit(Admission::Cap).await,
            };
            // The acting user comes from the prologue's lookup. A bound
            // transport always has one, but the gate below fails closed on
            // `None` rather than trust that.
            dispatch_partition_request(
                shard,
                request,
                vsr_client_id,
                bound_session,
                origin,
                user_id,
                consumer_session,
                None,
                Some(in_flight),
            )
            .await;
        }
        RequestClass::ReplicatedMetadata => {
            // The one arm that needs the by-value copy: the rewrite below
            // stamps the consensus client / session / group over the header,
            // and a pre-consensus deny still has to echo what the client sent.
            let header = *header;
            let in_flight = drain.admit(Admission::MetadataLane).await;
            if !holds_binding(&shard.bus, sessions, transport_client_id, bound) {
                evict_lapsed_binding(shard, origin, transport_client_id).await;
                return;
            }
            let request =
                request.transmute_header(|header, new_header: &mut RoutedRequestHeader| {
                    *new_header = header;
                    // Metadata-plane ops route by operation: stamp the sentinel group.
                    new_header.group = server_common::sharding::METADATA_GROUP;
                    // `bound` is always Some here (`classify` sends unbound transports to
                    // `UnboundReplicated`); this sets the consensus client id + session
                    // for the replicated op.
                    if let Some((bound_client_id, bound_session)) = bound {
                        new_header.client = bound_client_id;
                        new_header.session = bound_session;
                    }
                });
            let (request, raw_pat_token) = match tcp_chain(
                shard,
                sessions,
                &server_config.cluster,
                transport_client_id,
                request,
            ) {
                Ok(rewritten) => rewritten,
                Err(RewriteDeny { stage, error }) => {
                    send_pre_consensus_deny(shard, origin, &header, &error, stage).await;
                    return;
                }
            };
            let request_header = *request.header();
            // Replicated request: run consensus on the metadata owner (shard 0) and
            // bring the committed reply back here. This shard owns the connection,
            // so it writes the reply to the connection the request arrived on --
            // shard 0 can't route by the consensus client id (no home-shard bits).
            // The wait for the commit runs off the drain, and its task holds the
            // metadata lane until the reply is out.
            let task_shard = Rc::clone(shard);
            let task_sessions = Rc::clone(sessions);
            shard.bus.spawn(async move {
                let _in_flight = in_flight;
                let (shard, sessions) = (&task_shard, &task_sessions);
                let submitted =
                    submit_client_request_on_owner(shard, request, origin.arrived_us()).await;
                let Some(reply) = submitted else {
                    // No verdict came back, for example because the inbox of
                    // shard 0 refused the forward. The outcome is unknown, so
                    // only a replay of this request id is safe. A silent drop
                    // leaves the client waiting for its whole read timeout.
                    warn!(
                        transport_client_id,
                        operation = ?header.operation,
                        "replicated request has no metadata verdict; client replays"
                    );
                    send_deny_reply(
                        shard,
                        origin,
                        &header,
                        IggyError::TransientNotCommitted.as_code(),
                    )
                    .await;
                    return;
                };
                // Recorded before the reply reaches the socket, so a read the client
                // sends the instant it decodes this frame already sees the mark.
                if let Some(commit) = committed_reply_commit(&reply) {
                    sessions
                        .borrow_mut()
                        .record_metadata_watermark(transport_client_id, commit);
                }
                // The raw PAT token never enters consensus (it is non-deterministic
                // and secret), so the committed reply body is empty. Substitute the
                // raw-token response here, on the minting client's home shard, using
                // the confirmed commit position from the committed reply.
                let reply = match build_raw_pat_reply(&request_header, reply, raw_pat_token) {
                    Ok(reply) => reply,
                    Err(error) => {
                        warn!(
                            transport_client_id,
                            error = %error,
                            "failed to build raw PAT reply"
                        );
                        // The op COMMITTED; only the reply could not be
                        // rendered. A typed deny is still the right frame:
                        // silence wedges the lockstep connection on a
                        // request that succeeded server-side. The raw
                        // token is unrecoverable either way -- it lives in
                        // that one reply and a retry dedups to the empty
                        // committed body -- so the caller must delete the
                        // token and mint a new one.
                        send_deny_reply(shard, origin, &header, error.as_code()).await;
                        return;
                    }
                };
                send_host_frame(
                    shard,
                    origin,
                    reply.into_frozen(),
                    FrameChannel::Reply,
                    "committed_reply",
                )
                .await;
            });
        }
    }
}

fn ensure_transport_connection<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    transport_client_id: u128,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let Some(meta) = shard.bus.client_meta(transport_client_id) else {
        return;
    };
    sessions.borrow_mut().ensure_connection(
        transport_client_id,
        meta.peer_addr,
        meta.transport,
        shard.bus.monotonic_now(),
    );
}

/// Whether the transport still holds the binding its frame arrived with. A wait
/// for the metadata lane can outlast the token that opened the session.
fn holds_binding<B: ShellBus>(
    bus: &B,
    sessions: &RefCell<SessionManager>,
    transport_client_id: u128,
    bound: Option<(u128, u64)>,
) -> bool {
    sessions
        .borrow_mut()
        .touch_connection(
            transport_client_id,
            false,
            bus.monotonic_now(),
            bus.realtime_micros(),
        )
        .is_some_and(|context| context.bound == bound)
}

/// Answers a write whose binding lapsed while it waited the way an unbound write is answered.
#[allow(clippy::future_not_send)]
async fn evict_lapsed_binding<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    transport_client_id: u128,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    send_eviction(
        shard,
        origin,
        transport_client_id,
        EvictionReason::NoSession,
        "binding_lapsed_before_metadata_lane",
    )
    .await;
}

pub(in crate::dispatch) fn upgrade_shard_handle<B, MJ, S, SB>(
    shard_handle: &ShellShardHandle<B, MJ, S, SB>,
) -> Option<Rc<ShellShard<B, MJ, S, SB>>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    shard_handle
        .borrow()
        .as_ref()
        .and_then(std::rc::Weak::upgrade)
}

#[allow(clippy::future_not_send)]
async fn complete_session_binding<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    transport_client_id: u128,
    identity: SessionIdentity,
    secret: BindSecret,
) -> Result<(u32, u64), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if message_bus::is_server_internal_client(identity.client_id) {
        return Err(IggyError::Unauthenticated);
    }
    let watermark = identity.metadata_watermark.max(identity.session);
    reads::await_metadata_read_frontier(shard, watermark).await?;
    let (user_id, session, attachment, token_id) = if shard.id == 0 {
        shard
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .bind_session(identity.client_id, identity.session, secret.expose_secret())?
    } else {
        let (reply, receiver) = shard::channel(1);
        shard.forward_metadata_submit(shard::MetadataSubmit::BindSession {
            vsr_client_id: identity.client_id,
            session: identity.session,
            secret,
            reply,
        });
        let outcome = pin!(receiver.recv());
        let deadline = pin!(
            shard
                .bus
                .sleep(shard.plane.metadata().applied_frontier().read_budget())
        );
        match select(outcome, deadline).await {
            Either::Left((result, _)) => result.map_err(|_| IggyError::TransientNotAccepted)??,
            Either::Right(_) => return Err(IggyError::TransientNotAccepted),
        }
    };
    let now = IggyTimestamp::from(shard.bus.realtime_micros());
    // A session opened with a personal access token lasts no longer than the
    // token, even while no committed delete has ended it yet.
    let expires_at = shard.plane.metadata().mux_stm.users().read(|users| {
        let active = users
            .items
            .get(user_id as usize)
            .is_some_and(|user| user.status == UserStatus::Active);
        if !active {
            return None;
        }
        users.token_deadline_at(user_id, token_id, now)
    });
    let Some(expires_at) = expires_at else {
        return Err(IggyError::Unauthenticated);
    };
    let attachment = attachment.expiring_at(expires_at);
    if !attachment.is_valid_at(now.as_micros()) {
        return Err(IggyError::Unauthenticated);
    }
    sessions.borrow_mut().bind_authenticated_connection(
        transport_client_id,
        identity.client_id,
        session,
        user_id,
        attachment,
        watermark,
        shard.bus.monotonic_now(),
    )?;
    Ok((user_id, session))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster_meta::ClusterRoster;
    use crate::dispatch::host::ServerHost;
    use crate::dispatch::partition::progress_key;
    use crate::dispatch::test_support::{
        FIRST_BOOT, SpyBus, TestMux, TestShard, UNDECLARED_OPERATION, create_one_partition,
        create_partitions_in, create_reader_request, prepare_message, recreate_topic_in,
        register_reply, request_message, test_shard, test_shard_with_frontier,
    };
    use crate::dispatch::test_support::{create_consumer_group, recreate_consumer_group};
    use bytes::Bytes;
    use consensus::Sequencer;
    use consensus::client_table::bind_verifier;
    use iggy_binary_protocol::Command;
    use iggy_binary_protocol::codes::{
        DESCRIBE_OPTIONS_CODE, FETCH_MESSAGES_CODE, GET_CLIENT_CODE, GET_CLIENTS_CODE,
        GET_CLUSTER_METADATA_CODE, GET_CONSUMER_OFFSET_CODE, GET_ME_CODE,
        GET_METADATA_CHANGES_CODE, GET_PARTITION_EPOCH_ROUTE_CODE, GET_PARTITION_ROUTE_CODE,
        GET_SNAPSHOT_FILE_CODE, GET_STATS_CODE, POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE,
        STORE_CONSUMER_OFFSET_CODE,
    };
    use iggy_binary_protocol::dispatch::lookup_command;
    use iggy_binary_protocol::primitives::metadata_changes::WireMetadataChangeStatus;
    use iggy_binary_protocol::primitives::polling_strategy::WirePollingStrategy;
    use iggy_binary_protocol::requests::consumer_offsets::{
        GetConsumerOffsetRequest, StoreConsumerOffsetRequest,
    };
    use iggy_binary_protocol::requests::messages::{
        DeferredPollMessagesRequest, FetchMessagesRequest, FetchMessagesTarget,
        GetPartitionRouteRequest, MIN_DEFERRED_POLL_MAX_BYTES, MIN_DEFERRED_POLL_REPLY_MARGIN_US,
        PollMessagesRequest,
    };
    use iggy_binary_protocol::requests::personal_access_tokens::CreatePersonalAccessTokenRequest as WireCreatePersonalAccessTokenRequest;
    use iggy_binary_protocol::requests::streams::{
        CreateStreamRequest, UpdateStreamResolvedRequest,
    };
    use iggy_binary_protocol::requests::system::{
        BindSessionRequest, DescribeOptionsRequest, GetClientRequest, GetClientsRequest,
        GetMetadataChangesRequest, GetStatsRequest, OPTIONS_SCOPE_TOPIC, ResourceTarget,
        UpdateResourceRequest,
    };
    use iggy_binary_protocol::requests::topics::{DeleteTopicRequest, UpdateTopicResolvedRequest};
    use iggy_binary_protocol::requests::users::login_register::{
        CredentialProof, LoginRegisterRequest, RegisterRequest,
    };
    use iggy_binary_protocol::requests::users::login_register_with_pat::LoginRegisterWithPatRequest;
    use iggy_binary_protocol::requests::users::{
        CreateUserRequest, DeleteUserRequest, UpdatePermissionsRequest, UpdateUserResolvedRequest,
    };
    use iggy_binary_protocol::responses::messages::PartitionEpochRouteResponse;
    use iggy_binary_protocol::responses::system::GetMetadataChangesResponse;
    use iggy_binary_protocol::{
        AckLevel, ClientVersionInfo, EvictionHeader, IGGY_PROTOCOL_VERSION, ROUTES_BY_EPOCH,
        ReplyHeader, WireConsumer,
    };
    use iggy_binary_protocol::{WireDecode, WireEncode, WireIdentifier, WireName, WireOptions};
    use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
    use iggy_common::{
        Durability, Identifier, IggyByteSize, MetadataChangeStart, MetadataChangesQuery,
    };
    use journal::prepare_journal::PrepareJournal;
    use message_bus::installer::conn_info::ClientTransportKind;
    use metadata::impls::metadata::IggySnapshot;
    use metadata::stm::StateMachine;
    use metadata::stm::user::{
        CreatePersonalAccessTokenRequest, DeletePersonalAccessTokenRequest, PAT_TOKEN_HASH_BYTES,
        ROOT_USER_CREATED_AT_MICROS,
    };
    use metadata::{IggyMetadata, MetadataSubmitError};
    use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig};
    use prometheus_client::encoding::text::encode;
    use prometheus_client::registry::Registry;
    use server_common::MESSAGE_ALIGN;
    use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};
    use shard::metrics::ShardMetrics;
    use shard::shards_table::{PapayaShardsTable, ShardsTable};
    use shard::{
        ConnectedClientInfo, LifecycleFrame, ListClientsReply, MetadataSubmit, NoopHost,
        PartitionConsensusConfig, PartitionRead, PartitionReadReply, Receiver, ReplicaTopology,
        ShardFrame, ShardHost, ShardIdentity, shard_channel,
    };
    use std::mem::size_of;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;

    /// Partitions of the topic that the lane tests of a fetch create.
    const FETCH_PARTITIONS: u32 = 3;

    #[compio::test]
    #[allow(clippy::too_many_lines)]
    async fn given_a_verified_login_when_register_commits_after_user_deletion_should_refuse_id_reuse()
     {
        const CLIENT: u128 = 10;
        const TRANSPORT: u128 = 20;
        const USER: u32 = 1;
        const CREATED_AT: u64 = 10;
        const REPLACED_AT: u64 = 30;
        const REGISTER_OP: u64 = 40;
        const SECRET: [u8; 32] = [0x5a; 32];
        const PASSWORD: &str = "original-password";
        const TOKEN: &str = "original-personal-access-token";
        let password_hash = server_common::crypto::hash_password(PASSWORD);
        for replace_before_register in [false, true] {
            let bus = SpyBus::default();
            let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
            let metadata = shard.plane.metadata();
            metadata.mux_stm.users().ensure_root_user("root", "hash");
            let apply = |op, operation, client, user_id, body: &[u8]| {
                let prepare = prepare_message(operation, client, 0, body).transmute_header(
                    |old, header: &mut iggy_binary_protocol::PrepareHeader| {
                        *header = old;
                        header.op = op;
                        header.timestamp = op;
                        header.user_id = user_id;
                        header.session = 0;
                    },
                );
                metadata::apply_committed_prepare(
                    &*metadata.mux_stm,
                    &metadata.client_table,
                    true,
                    |_| {},
                    prepare,
                )
                .reply
            };
            let create = CreateUserRequest {
                username: WireName::new("original").unwrap(),
                password: password_hash.clone(),
                status: UserStatus::Active.as_code(),
                permissions: None,
                options: WireOptions::empty(),
            };
            let created = apply(CREATED_AT, Operation::CreateUser, 0, 0, &create.to_bytes());
            assert_eq!(iggy_binary_protocol::result_code(created.body()), Some(0));
            let token_hash = iggy_common::PersonalAccessToken::hash_token(TOKEN);
            let token = CreatePersonalAccessTokenRequest {
                user_id: USER,
                name: WireName::new("original-token").unwrap(),
                expiry: 0,
                token_hash: token_hash.as_bytes().try_into().unwrap(),
            };
            let created = apply(
                CREATED_AT + 1,
                Operation::CreatePersonalAccessToken,
                0,
                0,
                &token.to_bytes(),
            );
            assert_eq!(iggy_binary_protocol::result_code(created.body()), Some(0));
            let verified =
                session_ops::verify_login_credentials(&shard, "original", PASSWORD).unwrap();
            let (token_user, token_proof) =
                session_ops::verify_pat_credentials(&shard, TOKEN).unwrap();
            assert_eq!(verified.0, token_user);
            assert_eq!(verified.1.user_created_at, token_proof.user_created_at);
            assert_eq!(
                verified,
                (USER, CredentialProof::account(CREATED_AT, CREATED_AT))
            );
            assert_eq!(
                token_proof,
                CredentialProof::token(CREATED_AT, CREATED_AT + 1)
            );
            let registration = RegisterRequest {
                credential: verified.1,
                bind_verifier: bind_verifier(CLIENT, verified.0, &SECRET),
            };
            let deleted = apply(
                CREATED_AT + 2,
                Operation::DeleteUser,
                0,
                0,
                &DeleteUserRequest {
                    user_id: WireIdentifier::numeric(USER),
                }
                .to_bytes(),
            );
            assert_eq!(iggy_binary_protocol::result_code(deleted.body()), Some(0));
            let replacement = CreateUserRequest {
                username: WireName::new("replacement").unwrap(),
                ..create
            }
            .to_bytes();
            if replace_before_register {
                apply(REPLACED_AT, Operation::CreateUser, 0, 0, &replacement);
            }
            let denied = apply(
                REGISTER_OP,
                Operation::Register,
                CLIENT,
                USER,
                &registration.to_bytes(),
            );
            assert_eq!(
                iggy_binary_protocol::result_code(denied.body()),
                Some(IggyError::Unauthenticated.as_code())
            );
            assert_eq!(metadata.client_table.borrow().get_user_id(CLIENT), None);
            if !replace_before_register {
                apply(REGISTER_OP + 1, Operation::CreateUser, 0, 0, &replacement);
            }
            metadata.applied_frontier().advance(REGISTER_OP + 1);
            let sessions = Rc::new(RefCell::new(SessionManager::new()));
            sessions.borrow_mut().ensure_connection(
                TRANSPORT,
                "127.0.0.1:34567".parse().unwrap(),
                ClientTransportKind::Tcp,
                std::time::Instant::now(),
            );
            for session in [0, REGISTER_OP] {
                let result = complete_session_binding(
                    &shard,
                    &sessions,
                    TRANSPORT,
                    SessionIdentity {
                        client_id: CLIENT,
                        session,
                        metadata_watermark: REGISTER_OP,
                    },
                    BindSecret::new(Box::new(SECRET)),
                )
                .await;
                assert!(
                    result.is_err(),
                    "replaced before Register: {replace_before_register}, session: {session}, result: {result:?}"
                );
            }
            assert_eq!(sessions.borrow().get_session(TRANSPORT), None);
        }
    }

    #[compio::test]
    async fn given_reserved_client_id_when_logging_in_should_evict_without_registering() {
        const TRANSPORT: u128 = 94;
        let version_info = ClientVersionInfo {
            protocol_version: IGGY_PROTOCOL_VERSION,
            sdk_name: WireName::new("test-sdk").unwrap(),
            sdk_version: WireName::new("1.0.0").unwrap(),
        };
        let bodies = [
            LoginRegisterRequest {
                version_info: version_info.clone(),
                bind_secret: BindSecret::new(Box::new([0x5a; 32])),
                username: WireName::new("root").unwrap(),
                password: "password".into(),
                client_context: None,
            }
            .to_bytes(),
            LoginRegisterWithPatRequest {
                version_info,
                bind_secret: BindSecret::new(Box::new([0x5a; 32])),
                token: "personal-access-token".into(),
                client_context: None,
            }
            .to_bytes(),
        ];
        for replica in [0, 1] {
            let bus = SpyBus::default();
            let shard = Rc::new(test_shard(&bus, replica, 3, FIRST_BOOT));
            let sessions = Rc::new(RefCell::new(SessionManager::new()));
            for client in [
                message_bus::server_internal_client_id(0),
                message_bus::AUTO_COMMIT_CLIENT_ID,
            ] {
                let ext_auth = configs::external_auth::ExternalAuthConfig::default();
                for body in &bodies {
                    handle_login_register_request(
                        &shard,
                        &sessions,
                        &ext_auth,
                        ClientOrigin::capture(&shard.bus, TRANSPORT),
                        request_message(Operation::Register, client, 0, 0, body),
                    )
                    .await;
                    let replies = bus.client_replies.take();
                    assert_eq!(replies.len(), 1);
                    let (transport, frame) = &replies[0];
                    assert_eq!(*transport, TRANSPORT);
                    assert_eq!(frame_command(frame), Command::Eviction as u8);
                    assert_eq!(
                        eviction_reason_byte(frame),
                        EvictionReason::MalformedLogin as u8
                    );
                    assert!(bus.replica_sends.borrow().is_empty());
                    assert_eq!(
                        shard
                            .plane
                            .metadata()
                            .client_table
                            .borrow()
                            .get_epoch(client),
                        None
                    );
                    assert_eq!(sessions.borrow().get_session(TRANSPORT), None);
                }
            }
        }
    }

    #[compio::test]
    async fn bind_session_rechecks_the_client_id_and_active_account() {
        const CLIENT: u128 = 1;
        const TRANSPORT: u128 = 2;
        const SESSION: u64 = 1;
        const SECRET: [u8; 32] = [0x5a; 32];
        for (client_id, status) in [
            (CLIENT, None),
            (CLIENT, Some(UserStatus::Inactive)),
            (CLIENT, Some(UserStatus::Active)),
            (
                message_bus::server_internal_client_id(0),
                Some(UserStatus::Active),
            ),
            (message_bus::AUTO_COMMIT_CLIENT_ID, Some(UserStatus::Active)),
        ] {
            let bus = SpyBus::default();
            let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
            let metadata = shard.plane.metadata();
            let account_id = u32::from(status == Some(UserStatus::Inactive));
            if let Some(status) = status {
                metadata.mux_stm.users().ensure_root_user("iggy", "hash");
                if status == UserStatus::Inactive {
                    metadata
                        .mux_stm
                        .update(prepare_message(
                            Operation::CreateUser,
                            CLIENT,
                            SESSION,
                            &CreateUserRequest {
                                username: WireName::new("inactive-user").unwrap(),
                                password: "hash".to_owned(),
                                status: status.as_code(),
                                permissions: None,
                                options: WireOptions::empty(),
                            }
                            .to_bytes(),
                        ))
                        .unwrap();
                }
            }
            metadata
                .client_table
                .borrow_mut()
                .commit_register(
                    client_id,
                    account_id,
                    bind_verifier(client_id, account_id, &SECRET),
                    register_reply(client_id, SESSION),
                )
                .unwrap();
            metadata.applied_frontier().advance(SESSION);
            let sessions = Rc::new(RefCell::new(SessionManager::new()));
            sessions.borrow_mut().ensure_connection(
                TRANSPORT,
                "127.0.0.1:34567".parse().unwrap(),
                ClientTransportKind::Tcp,
                std::time::Instant::now(),
            );
            let outcome = complete_session_binding(
                &shard,
                &sessions,
                TRANSPORT,
                SessionIdentity {
                    client_id,
                    session: SESSION,
                    metadata_watermark: SESSION,
                },
                BindSecret::new(Box::new(SECRET)),
            )
            .await;
            if status == Some(UserStatus::Active)
                && !message_bus::is_server_internal_client(client_id)
            {
                assert_eq!(outcome.unwrap(), (account_id, SESSION));
                assert_eq!(
                    sessions.borrow().get_session(TRANSPORT),
                    Some((client_id, SESSION))
                );
            } else {
                assert!(
                    matches!(outcome, Err(IggyError::Unauthenticated)),
                    "client {client_id}, {status:?}: {outcome:?}"
                );
                assert!(sessions.borrow().get_session(TRANSPORT).is_none());
            }
        }
    }

    #[compio::test]
    async fn given_a_token_session_when_binding_should_last_only_while_the_token_is_live() {
        const CLIENT: u128 = 1;
        const TRANSPORT: u128 = 2;
        const USER: u32 = 0;
        const TOKEN_OP: u64 = 5;
        const SESSION: u64 = TOKEN_OP + 1;
        const LIFETIME: u64 = 1_000;
        const EXPIRES_AT: u64 = TOKEN_OP + LIFETIME;
        const SECRET: [u8; 32] = [0x5a; 32];
        const TOKEN_NAME: &str = "service";
        for (now, deleted, bound) in [
            (EXPIRES_AT - 1, false, true),
            (EXPIRES_AT, false, false),
            (EXPIRES_AT - 1, true, false),
        ] {
            let bus = SpyBus::default();
            let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
            let metadata = shard.plane.metadata();
            metadata.mux_stm.users().ensure_root_user("iggy", "hash");
            let commit = |op, operation, body: &[u8]| {
                let prepare = prepare_message(operation, 0, 0, body).transmute_header(
                    |old, header: &mut iggy_binary_protocol::PrepareHeader| {
                        *header = old;
                        header.op = op;
                        header.timestamp = op;
                    },
                );
                let reply = metadata.mux_stm.update(prepare).expect("the op applies");
                assert_eq!(reply.code, 0);
            };
            commit(
                TOKEN_OP,
                Operation::CreatePersonalAccessToken,
                &CreatePersonalAccessTokenRequest {
                    user_id: USER,
                    name: WireName::new(TOKEN_NAME).unwrap(),
                    expiry: LIFETIME,
                    token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
                }
                .to_bytes(),
            );
            let registration = RegisterRequest {
                credential: CredentialProof::token(ROOT_USER_CREATED_AT_MICROS, TOKEN_OP),
                bind_verifier: bind_verifier(CLIENT, USER, &SECRET),
            };
            metadata
                .client_table
                .borrow_mut()
                .commit_registration(CLIENT, USER, &registration, register_reply(CLIENT, SESSION))
                .expect("the token session registers");
            if deleted {
                commit(
                    SESSION + 1,
                    Operation::DeletePersonalAccessToken,
                    &DeletePersonalAccessTokenRequest {
                        user_id: USER,
                        name: WireName::new(TOKEN_NAME).unwrap(),
                        only_if_expired: false,
                    }
                    .to_bytes(),
                );
            }
            metadata.applied_frontier().advance(SESSION + 1);
            bus.realtime.set(Some(now));
            let sessions = Rc::new(RefCell::new(SessionManager::new()));
            sessions.borrow_mut().ensure_connection(
                TRANSPORT,
                "127.0.0.1:34567".parse().unwrap(),
                ClientTransportKind::Tcp,
                std::time::Instant::now(),
            );

            let outcome = complete_session_binding(
                &shard,
                &sessions,
                TRANSPORT,
                SessionIdentity {
                    client_id: CLIENT,
                    session: SESSION,
                    metadata_watermark: SESSION,
                },
                BindSecret::new(Box::new(SECRET)),
            )
            .await;

            if bound {
                assert_eq!(outcome.expect("a live token binds"), (USER, SESSION));
                let at_expiry = sessions
                    .borrow_mut()
                    .touch_connection(TRANSPORT, false, std::time::Instant::now(), EXPIRES_AT)
                    .expect("the connection is known");
                assert_eq!(at_expiry.bound, None, "the binding ends with its token");
            } else {
                assert!(
                    matches!(outcome, Err(IggyError::Unauthenticated)),
                    "at {now}, deleted {deleted}: {outcome:?}"
                );
                assert!(sessions.borrow().get_session(TRANSPORT).is_none());
            }
        }
    }

    /// A read carries the metadata op of the client's last write, and the
    /// connection floor can be older. The read must wait for that op, or a
    /// client could miss its own write.
    #[compio::test]
    async fn given_read_above_the_frontier_when_dispatched_should_wait_for_its_metadata_op() {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        commit_root_session(&shard);
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        bind_root_session(&shard, &sessions).await;
        let server_config = Arc::new(ServerConfig::default());

        let queues = ClientRequestQueues::default();
        let drain = Rc::new(ClientDrain::new(&server_config));
        let read = handle_client_request(
            &shard,
            &sessions,
            &server_config,
            &queues,
            &drain,
            ClientOrigin::capture(&shard.bus, ROOT_TRANSPORT),
            held_get_me(1, UNAPPLIED_OP),
            None,
        );
        futures::pin_mut!(read);
        assert!(futures::poll!(read.as_mut()).is_pending());
        assert!(
            bus.client_replies.borrow().is_empty(),
            "the read must wait for op {UNAPPLIED_OP}"
        );
        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(UNAPPLIED_OP);
        read.await;
        await_replies(&bus, 1).await;
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1);
        assert_eq!(reply_status(&replies[0].1), 0);
    }

    const ROOT_CLIENT: u128 = 1;
    const ROOT_TRANSPORT: u128 = 2;
    const ROOT_SESSION: u64 = 1;
    const ROOT_SECRET: [u8; 32] = [0x5a; 32];
    /// The op of a write the root client was told committed. The frontier
    /// stays below it until a test applies it.
    const UNAPPLIED_OP: u64 = ROOT_SESSION + 1;

    /// Commit a session of `ROOT_CLIENT` for the root user straight into the
    /// client table, and apply the frontier up to it.
    fn commit_root_session(shard: &TestShard) {
        let metadata = shard.plane.metadata();
        metadata.mux_stm.users().ensure_root_user("iggy", "hash");
        metadata
            .client_table
            .borrow_mut()
            .commit_register(
                ROOT_CLIENT,
                0,
                bind_verifier(ROOT_CLIENT, 0, &ROOT_SECRET),
                register_reply(ROOT_CLIENT, ROOT_SESSION),
            )
            .unwrap();
        metadata.applied_frontier().advance(ROOT_SESSION);
    }

    /// Record `ROOT_TRANSPORT` as an open connection, as its first frame does
    /// on a bus that knows the peer.
    fn connect_root(sessions: &Rc<RefCell<SessionManager>>) {
        sessions.borrow_mut().ensure_connection(
            ROOT_TRANSPORT,
            "127.0.0.1:34567".parse().unwrap(),
            ClientTransportKind::Tcp,
            std::time::Instant::now(),
        );
    }

    /// Bind `ROOT_TRANSPORT` to the session of [`commit_root_session`].
    async fn bind_root_session(shard: &Rc<TestShard>, sessions: &Rc<RefCell<SessionManager>>) {
        connect_root(sessions);
        complete_session_binding(
            shard,
            sessions,
            ROOT_TRANSPORT,
            SessionIdentity {
                client_id: ROOT_CLIENT,
                session: ROOT_SESSION,
                metadata_watermark: ROOT_SESSION,
            },
            BindSecret::new(Box::new(ROOT_SECRET)),
        )
        .await
        .unwrap();
    }

    /// A header-only read of `code` from the root session.
    fn root_read(code: u32, request: u64) -> Message<RequestHeader> {
        let mut read = wire_request(
            Operation::NonReplicated,
            ROOT_CLIENT,
            ROOT_SESSION,
            request,
            &[],
        );
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .reserved[..4]
            .copy_from_slice(&code.to_le_bytes());
        read
    }

    /// A `GET_ME` that waits until the frontier applies `metadata_op`.
    fn held_get_me(request: u64, metadata_op: u64) -> Message<GenericHeader> {
        let mut read = root_read(GET_ME_CODE, request);
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .minimum_metadata_op = metadata_op;
        read.into_generic()
    }

    #[compio::test]
    async fn given_unverified_storage_when_reading_should_allow_discovery_and_refuse_privileged_reads()
     {
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;
        shard
            .plane
            .metadata()
            .applied_frontier()
            .begin_storage_verification();

        for (request, code, refused) in [
            (1, GET_CLUSTER_METADATA_CODE, false),
            (2, GET_STATS_CODE, true),
            (3, GET_SNAPSHOT_FILE_CODE, true),
        ] {
            bus.client_replies.borrow_mut().clear();
            host.on_client_request(ROOT_TRANSPORT, root_read(code, request).into_generic());
            await_replies(&bus, 1).await;
            let status = reply_status(&bus.client_replies.borrow()[0].1);
            assert_eq!(
                status == IggyError::TransientNotAccepted.as_code(),
                refused,
                "code {code} answered {status}"
            );
        }
    }

    #[compio::test]
    async fn given_root_session_when_reading_metadata_changes_should_answer_pages_and_refuse_bad_bodies()
     {
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;
        let metadata = shard.plane.metadata();
        metadata
            .change_log()
            .append(
                &PrepareHeader {
                    op: 1,
                    checksum: 0x5eed,
                    ..PrepareHeader::default()
                },
                Vec::new(),
            )
            .unwrap();
        let read = |request, body: &[u8]| {
            let mut read = wire_request(
                Operation::NonReplicated,
                ROOT_CLIENT,
                ROOT_SESSION,
                request,
                body,
            );
            bytemuck::checked::from_bytes_mut::<RequestHeader>(
                &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
            )
            .reserved[..4]
                .copy_from_slice(&GET_METADATA_CHANGES_CODE.to_le_bytes());
            read.into_generic()
        };
        let latest = GetMetadataChangesRequest::from(&MetadataChangesQuery {
            start: MetadataChangeStart::Latest,
            ..MetadataChangesQuery::default()
        })
        .to_bytes();

        host.on_client_request(ROOT_TRANSPORT, read(1, &latest));
        host.on_client_request(ROOT_TRANSPORT, read(2, &[0xff]));
        await_replies(&bus, 2).await;

        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 2);
        let (header, body) = replies[0].1.split_at(size_of::<ReplyHeader>());
        assert_eq!(reply_status(header), 0);
        let page = GetMetadataChangesResponse::decode_from(body).expect("a change page");
        assert_eq!(page.status, WireMetadataChangeStatus::Ok);
        assert_eq!(page.log_id, Some(0x5eed));
        assert_eq!(
            reply_status(&replies[1].1),
            IggyError::InvalidCommand.as_code()
        );
    }

    #[compio::test]
    async fn given_a_read_held_at_the_frontier_when_the_session_ends_should_refuse_stale_client() {
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;

        host.on_client_request(ROOT_TRANSPORT, held_get_me(1, UNAPPLIED_OP));
        settle().await;
        assert!(
            bus.client_replies.borrow().is_empty(),
            "the read must wait for op {UNAPPLIED_OP}"
        );
        let metadata = shard.plane.metadata();
        assert!(metadata.client_table.borrow_mut().end_session(
            ROOT_CLIENT,
            DEFAULT_ROOT_USER_ID,
            ROOT_SESSION,
            UNAPPLIED_OP
        ));
        metadata.applied_frontier().advance(UNAPPLIED_OP);

        await_replies(&bus, 1).await;
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1);
        assert_eq!(
            reply_status(&replies[0].1),
            IggyError::StaleClient.as_code()
        );
    }

    #[compio::test]
    async fn given_held_read_when_its_binding_expires_should_refuse_at_the_deadline() {
        let (bus, shard, host) = root_host(ServerConfig::default());
        connect_root(host.sessions());
        let attachment = shard
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .attach_session(ROOT_CLIENT, ROOT_SESSION, DEFAULT_ROOT_USER_ID)
            .unwrap();
        bus.realtime.set(Some(10));
        host.sessions()
            .borrow_mut()
            .bind_authenticated_connection(
                ROOT_TRANSPORT,
                ROOT_CLIENT,
                ROOT_SESSION,
                DEFAULT_ROOT_USER_ID,
                attachment.expiring_at(11),
                ROOT_SESSION,
                std::time::Instant::now(),
            )
            .unwrap();
        host.on_client_request(ROOT_TRANSPORT, held_get_me(1, UNAPPLIED_OP));
        settle().await;
        assert!(bus.client_replies.borrow().is_empty());
        bus.realtime.set(Some(11));
        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(UNAPPLIED_OP);
        await_replies(&bus, 1).await;
        assert_eq!(
            reply_status(&bus.client_replies.borrow()[0].1),
            IggyError::StaleClient.as_code()
        );
    }

    #[compio::test]
    async fn given_a_read_waiting_on_a_shard_when_the_session_ends_should_refuse_stale_client() {
        for (code, body) in shard_waiting_reads() {
            assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Session).await;
        }
    }

    #[compio::test]
    async fn given_a_read_waiting_on_a_shard_when_grants_are_revoked_should_refuse_unauthorized() {
        for (code, body) in shard_waiting_reads() {
            assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Grants(None)).await;
        }
    }

    /// After the rename the names in the request resolve to nothing, so the
    /// check after the owner answers must not resolve them again.
    #[compio::test]
    async fn given_a_read_by_name_waiting_on_a_shard_when_renamed_and_revoked_should_refuse_unauthorized()
     {
        let stream_id = WireIdentifier::named("stream").unwrap();
        let topic_id = WireIdentifier::named("topic").unwrap();
        for (code, body) in partition_namespace_reads(&stream_id, &topic_id) {
            for rename in [
                Operation::UpdateStreamResolved,
                Operation::UpdateTopicResolved,
            ] {
                assert_read_refused_after_shard_wait(
                    code,
                    &body,
                    ReadRevocation::Grants(Some(rename)),
                )
                .await;
            }
        }
    }

    /// A read waiting on a shard belongs to the connection that sent it, so a
    /// connection that took the id during the wait must not get its reply.
    #[compio::test]
    async fn given_a_read_waiting_on_a_shard_when_the_connection_is_replaced_should_not_answer_the_new_one()
     {
        for (code, body) in shard_waiting_reads() {
            assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Connection).await;
        }
    }

    #[compio::test]
    async fn given_a_partition_read_waiting_on_a_shard_when_the_topic_is_recreated_should_refuse_not_accepted()
     {
        for (code, body) in shard_waiting_reads().into_iter().filter(|(code, _)| {
            matches!(
                *code,
                GET_PARTITION_ROUTE_CODE | POLL_MESSAGES_CODE | GET_CONSUMER_OFFSET_CODE
            )
        }) {
            assert_read_refused_after_shard_wait(code, &body, ReadRevocation::Topic).await;
        }
    }

    /// `GetPartitionRoute` carries no epoch, so it refuses a partition whose
    /// voter set moved, and so does every read of a connection that did not
    /// declare `ROUTES_BY_EPOCH`. `GetPartitionEpochRoute` names the epoch of
    /// the view it reports. A partition that never moved serves every client.
    #[compio::test]
    #[allow(clippy::too_many_lines)]
    async fn given_a_moved_partition_when_a_connection_reads_it_should_serve_only_epoch_routes() {
        const TARGET_VIEW: u32 = 3;
        let bus = SpyBus::default();
        let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
        let (sender, shard_inbox, _shard_replies) = shard_channel(0, 1, 1);
        shard.attach_senders(vec![sender]);
        let shard = Rc::new(shard);
        let metadata = shard.plane.metadata();
        metadata.mux_stm.users().ensure_root_user("iggy", "hash");
        let streams = metadata.mux_stm.streams();
        let [moved, unmoved] = [0, 1].map(|id| IggyNamespace::new(0, 0, id));
        streams.seed_namespace_on(unmoved, unmoved.inner(), 0, Durability::Persisted, &[0, 1]);
        streams.seed_partition_move(moved, 0b111, &[0, 2], 10);
        for namespace in [moved, unmoved] {
            shard
                .shards_table()
                .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
        }
        let incarnation = streams.created_revision_for_namespace(moved).unwrap();
        let sessions = bind_reader_session(&shard).await;
        let server_config = Arc::new(ServerConfig::default());
        let queues = ClientRequestQueues::default();
        let drain = Rc::new(ClientDrain::new(&server_config));
        let request = Cell::new(0);
        let read = |code: u32, body: Bytes| {
            request.set(request.get() + 1);
            let mut message = wire_request(
                Operation::NonReplicated,
                READER_CLIENT,
                READER_SESSION,
                request.get(),
                &body,
            );
            let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
                &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
            );
            header.reserved[..4].copy_from_slice(&code.to_le_bytes());
            header.partition_incarnation = incarnation;
            handle_client_request(
                &shard,
                &sessions,
                &server_config,
                &queues,
                &drain,
                ClientOrigin::capture(&shard.bus, READER_TRANSPORT),
                message.into_generic(),
                None,
            )
        };
        let route = |partition_id| {
            GetPartitionRouteRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id,
            }
            .to_bytes()
        };
        let poll = |partition_id| {
            PollMessagesRequest {
                consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(partition_id),
                strategy: WirePollingStrategy::offset(0),
                count: 1,
                auto_commit: false,
            }
            .to_bytes()
        };

        read(GET_PARTITION_ROUTE_CODE, route(0)).await;
        read(POLL_MESSAGES_CODE, poll(0)).await;
        await_replies(&bus, 2).await;
        assert_eq!(
            bus.client_replies
                .borrow()
                .iter()
                .map(|(_, frame)| reply_status(frame))
                .collect::<Vec<_>>(),
            [IggyError::EpochRoutesRequired.as_code(); 2],
            "the legacy route and a poll of a connection routing by view"
        );
        assert!(shard_inbox.try_recv().is_err(), "no shard saw either read");

        let mut epoch_route = Box::pin(read(GET_PARTITION_EPOCH_ROUTE_CODE, route(0)));
        assert!(futures::poll!(epoch_route.as_mut()).is_pending());
        let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
            read: PartitionRead::Primary,
            reply,
            ..
        })) = shard_inbox.try_recv()
        else {
            panic!("the epoch route asks the owner for its primary");
        };
        reply
            .try_send(PartitionReadReply::Primary {
                configuration_epoch: 1,
                view: TARGET_VIEW,
                primary: 0,
            })
            .unwrap();
        epoch_route.await;
        await_replies(&bus, 3).await;
        let (_, frame) = bus.client_replies.borrow_mut().pop().unwrap();
        assert_eq!(reply_status(&frame), 0);
        let answered = PartitionEpochRouteResponse::decode_from(&frame[size_of::<ReplyHeader>()..])
            .expect("an epoch route");
        assert_eq!(
            (
                answered.incarnation,
                answered.configuration_epoch,
                answered.view
            ),
            (incarnation, 1, TARGET_VIEW)
        );

        let mut static_poll = Box::pin(read(POLL_MESSAGES_CODE, poll(1)));
        assert!(futures::poll!(static_poll.as_mut()).is_pending());
        assert!(
            shard_inbox.try_recv().is_ok(),
            "a partition that never moved serves a connection routing by view"
        );
        drop(static_poll);
        sessions
            .borrow_mut()
            .record_protocol_version(READER_TRANSPORT, IGGY_PROTOCOL_VERSION | ROUTES_BY_EPOCH);
        let mut epoch_poll = Box::pin(read(POLL_MESSAGES_CODE, poll(0)));
        assert!(futures::poll!(epoch_poll.as_mut()).is_pending());
        assert!(
            shard_inbox.try_recv().is_ok(),
            "a connection routing by epoch reads the moved partition"
        );
    }

    #[compio::test]
    async fn given_a_route_read_waiting_on_a_shard_when_topic_deletion_starts_should_refuse() {
        let (_, body) =
            partition_namespace_reads(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0))[2]
                .clone();
        assert_read_refused_after_shard_wait(
            GET_PARTITION_ROUTE_CODE,
            &body,
            ReadRevocation::TopicDeleting,
        )
        .await;
    }

    /// `GetClients` and the reads of `build_non_replicated_response` answer a
    /// reply frame above the cap with a bare `ReplyTooLarge`, and the same
    /// read under the cap still answers on that connection.
    #[compio::test]
    async fn given_a_reply_above_the_cap_when_reading_should_refuse_it_and_keep_the_connection() {
        let describe_options = DescribeOptionsRequest {
            scope: OPTIONS_SCOPE_TOPIC,
        };
        for (code, body) in [
            (GET_CLIENTS_CODE, GetClientsRequest.to_bytes()),
            (DESCRIBE_OPTIONS_CODE, describe_options.to_bytes()),
        ] {
            let bus = SpyBus::default();
            let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
            let (sender, shard_inbox, _shard_replies) = shard_channel(0, 1, 1);
            shard.attach_senders(vec![sender]);
            let shard = Rc::new(shard);
            shard
                .plane
                .metadata()
                .mux_stm
                .users()
                .ensure_root_user("iggy", "hash");
            let sessions = bind_reader_session(&shard).await;
            let server_config = Arc::new(ServerConfig::default());
            for reply_cap in [HEADER_SIZE, MAX_RECORD_REPLY_SIZE] {
                let context = sessions
                    .borrow_mut()
                    .touch_connection(READER_TRANSPORT, true, std::time::Instant::now(), 0)
                    .unwrap();
                let request = request_message(
                    Operation::NonReplicated,
                    READER_CLIENT,
                    READER_SESSION,
                    1,
                    &body,
                )
                .transmute_header(|old, header: &mut RoutedRequestHeader| {
                    *header = old;
                    header.reserved[..4].copy_from_slice(&code.to_le_bytes());
                });
                let mut read = Box::pin(handle_non_replicated_request(
                    &shard,
                    &sessions,
                    &server_config,
                    ClientOrigin::capture(&shard.bus, READER_TRANSPORT),
                    request,
                    context,
                    reply_cap,
                ));
                if code == GET_CLIENTS_CODE {
                    assert!(futures::poll!(read.as_mut()).is_pending());
                    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ListClients {
                        reply: ListClientsReply::Clients(reply),
                    })) = shard_inbox.try_recv()
                    else {
                        panic!("GetClients must ask the shard for its clients");
                    };
                    let reader = sessions.borrow().client_record(READER_TRANSPORT).unwrap();
                    reply.try_send(vec![reader]).unwrap();
                }
                read.await;
            }
            await_replies(&bus, 2).await;
            let replies: Vec<_> = bus
                .client_replies
                .borrow()
                .iter()
                .map(|(client, frame)| {
                    (
                        *client,
                        frame_command(frame),
                        reply_status(frame),
                        frame.len() > HEADER_SIZE,
                    )
                })
                .collect();
            let reply = Command::Reply as u8;
            assert_eq!(
                replies,
                [
                    (
                        READER_TRANSPORT,
                        reply,
                        IggyError::ReplyTooLarge.as_code(),
                        false
                    ),
                    (READER_TRANSPORT, reply, 0, true),
                ],
                "code {code}: a refusal without a body, then the reply under the cap"
            );
        }
    }

    /// Every read that asks another shard before it answers: the client reads
    /// ask every shard, the rest ask the owner of the partition.
    fn shard_waiting_reads() -> [(u32, Bytes); 6] {
        let [poll, offset, route] =
            partition_namespace_reads(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0));
        [
            (GET_CLIENTS_CODE, GetClientsRequest.to_bytes()),
            (
                GET_CLIENT_CODE,
                GetClientRequest { client_id: 1 }.to_bytes(),
            ),
            (GET_STATS_CODE, GetStatsRequest.to_bytes()),
            route,
            poll,
            offset,
        ]
    }

    /// Reads of partition 0 that resolve `stream_id` and `topic_id`.
    fn partition_namespace_reads(
        stream_id: &WireIdentifier,
        topic_id: &WireIdentifier,
    ) -> [(u32, Bytes); 3] {
        let poll = PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: stream_id.clone(),
            topic_id: topic_id.clone(),
            partition_id: Some(0),
            strategy: WirePollingStrategy::offset(0),
            count: 1,
            auto_commit: false,
        }
        .to_bytes();
        let offset = GetConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: stream_id.clone(),
            topic_id: topic_id.clone(),
            partition_id: Some(0),
        }
        .to_bytes();
        [
            (POLL_MESSAGES_CODE, poll),
            (GET_CONSUMER_OFFSET_CODE, offset),
            (
                GET_PARTITION_ROUTE_CODE,
                GetPartitionRouteRequest {
                    stream_id: stream_id.clone(),
                    topic_id: topic_id.clone(),
                    partition_id: 0,
                }
                .to_bytes(),
            ),
        ]
    }

    #[compio::test]
    async fn given_expired_metadata_when_partition_reads_name_revoked_or_missing_topics_should_refuse_before_authorization()
     {
        let epoch = std::time::Instant::now()
            .checked_sub(Duration::from_secs(9))
            .unwrap();
        let frontier = Arc::new(
            metadata::AppliedFrontier::default()
                .with_partition_freshness(epoch, Duration::from_secs(5)),
        );
        frontier.credit_partition_freshness(epoch, Duration::ZERO);
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard_with_frontier(&bus, 0, 3, FIRST_BOOT, frontier));
        create_one_partition(&shard);
        let sessions = bind_reader_session(&shard).await;
        let revoke = UpdatePermissionsRequest {
            user_id: WireIdentifier::numeric(READER),
            permissions: None,
        };
        assert_eq!(
            shard
                .plane
                .metadata()
                .mux_stm
                .update(prepare_message(
                    Operation::UpdatePermissions,
                    0,
                    4,
                    &revoke.to_bytes()
                ))
                .unwrap()
                .code,
            0
        );
        let config = Arc::new(ServerConfig::default());
        let mut count = 0;
        for name in ["stream", "missing"] {
            for (code, body) in partition_namespace_reads(
                &WireIdentifier::named(name).unwrap(),
                &WireIdentifier::named("topic").unwrap(),
            )
            .into_iter()
            .take(2)
            {
                let mut read = wire_request(
                    Operation::NonReplicated,
                    READER_CLIENT,
                    READER_SESSION,
                    1,
                    &body,
                );
                let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
                    &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
                );
                header.reserved[..4].copy_from_slice(&code.to_le_bytes());
                handle_client_request(
                    &shard,
                    &sessions,
                    &config,
                    &ClientRequestQueues::default(),
                    &Rc::new(ClientDrain::new(&config)),
                    ClientOrigin::capture(&shard.bus, READER_TRANSPORT),
                    read.into_generic(),
                    None,
                )
                .await;
                count += 1;
                await_replies(&bus, count).await;
                assert_eq!(
                    reply_status(&bus.client_replies.borrow()[count - 1].1),
                    IggyError::TransientNotAccepted.as_code(),
                    "{name} code{code}"
                );
            }
        }
    }

    #[derive(Debug)]
    enum ReadRevocation {
        Session,
        /// Revoke the reader's grants, after renaming the partition's stream
        /// (`UpdateStream`) or topic (`UpdateTopic`) when one is given.
        Grants(Option<Operation>),
        Topic,
        TopicDeleting,
        /// The connection is replaced under the same id, so nothing answers.
        Connection,
    }

    #[allow(clippy::too_many_lines)]
    async fn assert_read_refused_after_shard_wait(code: u32, body: &[u8], change: ReadRevocation) {
        let bus = SpyBus::default();
        let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
        let (sender, shard_inbox, _shard_replies) = shard_channel(0, 1, 1);
        shard.attach_senders(vec![sender]);
        let shard = Rc::new(shard);
        let namespace = create_one_partition(&shard);
        shard
            .shards_table()
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
        let sessions = bind_reader_session(&shard).await;
        let mut read = wire_request(
            Operation::NonReplicated,
            READER_CLIENT,
            READER_SESSION,
            1,
            body,
        );
        let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
        );
        header.reserved[..4].copy_from_slice(&code.to_le_bytes());
        header.partition_incarnation = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        let server_config = Arc::new(ServerConfig::default());

        let queues = ClientRequestQueues::default();
        let drain = Rc::new(ClientDrain::new(&server_config));
        let mut dispatched = Box::pin(handle_client_request(
            &shard,
            &sessions,
            &server_config,
            &queues,
            &drain,
            ClientOrigin::capture(&shard.bus, READER_TRANSPORT),
            read.into_generic(),
            None,
        ));
        assert!(futures::poll!(dispatched.as_mut()).is_pending());
        let Ok(ShardFrame::Lifecycle(frame)) = shard_inbox.try_recv() else {
            panic!("code {code} must wait on a shard");
        };
        assert!(bus.client_replies.borrow().is_empty());
        let case = format!("code {code} after {change:?}");
        let metadata = shard.plane.metadata();
        let refusal = match change {
            ReadRevocation::Connection => {
                bus.reconnect_client(READER_TRANSPORT);
                None
            }
            ReadRevocation::Session => {
                assert!(metadata.client_table.borrow_mut().end_session(
                    READER_CLIENT,
                    READER,
                    READER_SESSION,
                    READER_SESSION + 1
                ));
                Some(IggyError::StaleClient)
            }
            ReadRevocation::Grants(rename) => {
                if let Some(operation) = rename {
                    let stream_id =
                        WireIdentifier::numeric(namespace.stream_id().try_into().unwrap());
                    let name = WireName::new("renamed").unwrap();
                    let body = match operation {
                        Operation::UpdateStreamResolved => UpdateStreamResolvedRequest {
                            stream_id,
                            name: Some(name),
                            explicit_options: WireOptions::empty(),
                            derived_options: WireOptions::empty(),
                        }
                        .to_bytes(),
                        Operation::UpdateTopicResolved => UpdateTopicResolvedRequest {
                            stream_id,
                            topic_id: WireIdentifier::numeric(
                                namespace.topic_id().try_into().unwrap(),
                            ),
                            name: Some(name),
                            explicit_options: WireOptions::empty(),
                            derived_options: WireOptions::empty(),
                        }
                        .to_bytes(),
                        _ => panic!("{operation:?} renames neither a stream nor a topic"),
                    };
                    let renamed = metadata
                        .mux_stm
                        .update(prepare_message(operation, 0, 4, &body))
                        .unwrap();
                    assert_eq!(renamed.code, 0);
                }
                let revoke = UpdatePermissionsRequest {
                    user_id: WireIdentifier::numeric(READER),
                    permissions: None,
                };
                let revoked = metadata
                    .mux_stm
                    .update(prepare_message(
                        Operation::UpdatePermissions,
                        0,
                        4,
                        &revoke.to_bytes(),
                    ))
                    .unwrap();
                assert_eq!(revoked.code, 0);
                Some(IggyError::Unauthorized)
            }
            ReadRevocation::Topic => {
                recreate_topic_in(&metadata.mux_stm, namespace);
                Some(IggyError::TransientNotAccepted)
            }
            ReadRevocation::TopicDeleting => {
                let delete = DeleteTopicRequest {
                    stream_id: WireIdentifier::numeric(namespace.stream_id().try_into().unwrap()),
                    topic_id: WireIdentifier::numeric(namespace.topic_id().try_into().unwrap()),
                };
                assert_eq!(
                    metadata
                        .mux_stm
                        .update(prepare_message(
                            Operation::DeleteTopic,
                            0,
                            4,
                            &delete.to_bytes(),
                        ))
                        .unwrap()
                        .code,
                    0
                );
                Some(IggyError::TransientNotAccepted)
            }
        };
        answer_shard_read(code, frame);
        dispatched.await;
        let Some(refusal) = refusal else {
            settle().await;
            assert_no_reply_to(&bus, READER_TRANSPORT);
            return;
        };

        await_replies(&bus, 1).await;
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "{case} must answer once");
        assert_eq!(
            reply_status(&replies[0].1),
            refusal.as_code(),
            "{case} must refuse a stale read"
        );
        assert_eq!(
            replies[0].1.len(),
            size_of::<ReplyHeader>(),
            "{case} must refuse without a body"
        );
    }

    /// The user of [`create_reader_request`], the first one after root, and
    /// its session.
    const READER: u32 = 1;
    const READER_CLIENT: u128 = 10;
    const READER_TRANSPORT: u128 = 20;
    const READER_SESSION: u64 = 1;
    const READER_SECRET: [u8; 32] = [0x5a; 32];

    /// Create the reader, commit its session, and bind `READER_TRANSPORT` to
    /// that session.
    async fn bind_reader_session(shard: &Rc<TestShard>) -> Rc<RefCell<SessionManager>> {
        let metadata = shard.plane.metadata();
        let created = metadata
            .mux_stm
            .update(prepare_message(
                Operation::CreateUser,
                0,
                3,
                &create_reader_request().to_bytes(),
            ))
            .unwrap();
        assert_eq!(created.code, 0);
        metadata
            .client_table
            .borrow_mut()
            .commit_register(
                READER_CLIENT,
                READER,
                bind_verifier(READER_CLIENT, READER, &READER_SECRET),
                register_reply(READER_CLIENT, READER_SESSION),
            )
            .unwrap();
        metadata.applied_frontier().advance(READER_SESSION);
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        sessions.borrow_mut().ensure_connection(
            READER_TRANSPORT,
            "127.0.0.1:34567".parse().unwrap(),
            ClientTransportKind::Tcp,
            std::time::Instant::now(),
        );
        complete_session_binding(
            shard,
            &sessions,
            READER_TRANSPORT,
            SessionIdentity {
                client_id: READER_CLIENT,
                session: READER_SESSION,
                metadata_watermark: READER_SESSION,
            },
            BindSecret::new(Box::new(READER_SECRET)),
        )
        .await
        .unwrap();
        sessions
    }

    /// Answer `frame` of the read `code` the way a shard does when it has no
    /// clients, is the partition primary and holds a stored offset.
    fn answer_shard_read(code: u32, frame: LifecycleFrame) {
        const STORED_OFFSET: u64 = 5;
        match frame {
            LifecycleFrame::ListClients {
                reply: ListClientsReply::Clients(reply),
            } => reply.try_send(Vec::new()).unwrap(),
            LifecycleFrame::ListClients {
                reply: ListClientsReply::Count(reply),
            } => reply.try_send(0).unwrap(),
            LifecycleFrame::PartitionRead {
                read: PartitionRead::Primary,
                reply,
                ..
            } => reply
                .try_send(PartitionReadReply::Primary {
                    configuration_epoch: 0,
                    view: 0,
                    primary: 0,
                })
                .unwrap(),
            LifecycleFrame::PartitionRead {
                read: PartitionRead::PollOnPrimary { attachment, .. },
                reply,
                ..
            } => reply
                .try_send(PartitionReadReply::Poll {
                    context: attachment.metadata.context(0),
                    fragments: Vec::new().into(),
                    current_offset: STORED_OFFSET,
                    encryptor: None,
                    next_offset: None,
                })
                .unwrap(),
            LifecycleFrame::PartitionRead {
                read: PartitionRead::ConsumerOffsetOnPrimary { .. },
                reply,
                ..
            } => reply
                .try_send(PartitionReadReply::ConsumerOffset {
                    stored: Some(STORED_OFFSET),
                    current_offset: STORED_OFFSET,
                })
                .unwrap(),
            _ => panic!("code {code} sent an unexpected frame"),
        }
    }

    #[compio::test]
    async fn given_deleted_user_when_id_reused_should_reject_retained_session() {
        for primary in [false, true] {
            Box::pin(assert_revoked_user_cannot_resume(
                Operation::DeleteUser,
                primary,
            ))
            .await;
        }
    }

    #[compio::test]
    async fn given_deactivated_user_when_reactivated_should_reject_retained_session() {
        for primary in [false, true] {
            Box::pin(assert_revoked_user_cannot_resume(
                Operation::UpdateUserResolved,
                primary,
            ))
            .await;
        }
    }

    #[allow(clippy::too_many_lines)]
    async fn assert_revoked_user_cannot_resume(operation: Operation, primary: bool) {
        const CLIENT: u128 = 10;
        const TRANSPORT: u128 = 20;
        const SESSION: u64 = 2;
        const USER: u32 = 1;
        const ROOT_CLIENT: u128 = CLIENT + 1;
        const SECRET: [u8; 32] = [0x5a; 32];
        let bus = SpyBus::default();
        let directory = tempfile::tempdir().unwrap();
        let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
        shard.plane.metadata_mut().journal = Some(
            PrepareJournal::open(&directory.path().join("journal.wal"), 0)
                .await
                .unwrap(),
        );
        let shard = Rc::new(shard);
        let metadata = shard.plane.metadata();
        metadata.mux_stm.users().ensure_root_user("iggy", "hash");
        let create = CreateUserRequest {
            username: WireName::new("original").unwrap(),
            password: "hash".to_owned(),
            status: UserStatus::Active.as_code(),
            permissions: None,
            options: WireOptions::empty(),
        };
        let created = metadata
            .mux_stm
            .update(prepare_message(
                Operation::CreateUser,
                0,
                1,
                &create.to_bytes(),
            ))
            .unwrap();
        assert_eq!(created.code, 0);
        metadata
            .client_table
            .borrow_mut()
            .commit_register(
                CLIENT,
                USER,
                bind_verifier(CLIENT, USER, &SECRET),
                register_reply(CLIENT, SESSION),
            )
            .unwrap();
        metadata.applied_frontier().advance(SESSION);
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        sessions.borrow_mut().ensure_connection(
            TRANSPORT,
            "127.0.0.1:34567".parse().unwrap(),
            ClientTransportKind::Tcp,
            std::time::Instant::now(),
        );
        let identity = SessionIdentity {
            client_id: CLIENT,
            session: SESSION,
            metadata_watermark: SESSION,
        };
        complete_session_binding(
            &shard,
            &sessions,
            TRANSPORT,
            identity,
            BindSecret::new(Box::new(SECRET)),
        )
        .await
        .unwrap();
        let body = if operation == Operation::DeleteUser {
            DeleteUserRequest {
                user_id: WireIdentifier::numeric(USER),
            }
            .to_bytes()
        } else {
            UpdateUserResolvedRequest {
                user_id: WireIdentifier::numeric(USER),
                username: None,
                status: Some(UserStatus::Inactive.as_code()),
                explicit_options: WireOptions::empty(),
                derived_options: WireOptions::empty(),
            }
            .to_bytes()
        };
        metadata
            .client_table
            .borrow_mut()
            .commit_register(ROOT_CLIENT, 0, SECRET, register_reply(ROOT_CLIENT, 1))
            .unwrap();
        if primary {
            let consensus = metadata.consensus.as_ref().unwrap();
            consensus.restore_commit_state(SESSION, SESSION);
            consensus.sequencer().set_sequence(SESSION);
            // A client sends the generic patch, the primary resolves it.
            let (operation, body) = if operation == Operation::UpdateUserResolved {
                let patch = iggy_common::UserUpdateOptions {
                    status: Some(UserStatus::Inactive),
                    ..iggy_common::UserUpdateOptions::default()
                }
                .to_patch()
                .unwrap();
                (
                    Operation::UpdateResource,
                    UpdateResourceRequest {
                        target: ResourceTarget::User {
                            user_id: WireIdentifier::numeric(USER),
                        },
                        reset: patch.reset,
                        options: patch.set,
                    }
                    .to_bytes(),
                )
            } else {
                (operation, body)
            };
            let request = request_message(operation, ROOT_CLIENT, 1, 1, &body).transmute_header(
                |old, header: &mut RoutedRequestHeader| {
                    *header = old;
                    header.metadata_watermark = SESSION;
                },
            );
            metadata.submit_request_in_process(request).await.unwrap();
        } else {
            let revocation = prepare_message(operation, ROOT_CLIENT, 3, &body).transmute_header(
                |old, header: &mut iggy_binary_protocol::PrepareHeader| {
                    *header = old;
                    header.op = 3;
                },
            );
            let reply = metadata::apply_committed_prepare(
                &*metadata.mux_stm,
                &metadata.client_table,
                true,
                |_| {},
                consensus::seal_prepare_checksum(revocation),
            )
            .reply;
            assert_eq!(iggy_binary_protocol::result_code(reply.body()), Some(0));
        }
        let old_binding = sessions.borrow().get_session(TRANSPORT);
        let restore = if operation == Operation::DeleteUser {
            prepare_message(
                Operation::CreateUser,
                0,
                4,
                &CreateUserRequest {
                    username: WireName::new("replacement").unwrap(),
                    ..create
                }
                .to_bytes(),
            )
        } else {
            prepare_message(
                Operation::UpdateUserResolved,
                0,
                4,
                &UpdateUserResolvedRequest {
                    user_id: WireIdentifier::numeric(USER),
                    username: None,
                    status: Some(UserStatus::Active.as_code()),
                    explicit_options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                }
                .to_bytes(),
            )
        };
        assert_eq!(metadata.mux_stm.update(restore).unwrap().code, 0);
        assert!(metadata.mux_stm.users().read(|users| {
            users
                .items
                .get(USER as usize)
                .is_some_and(|user| user.status == UserStatus::Active)
        }));
        let outcome = complete_session_binding(
            &shard,
            &sessions,
            TRANSPORT,
            identity,
            BindSecret::new(Box::new(SECRET)),
        )
        .await;
        assert!(
            matches!(outcome, Err(IggyError::Unauthenticated)),
            "committed {operation:?} must reject the old secret after restoring user id {USER}: {outcome:?}"
        );
        assert!(
            old_binding.is_none(),
            "committed {operation:?} must invalidate an already authenticated connection"
        );
        assert_eq!(metadata.client_table.borrow().ended_sessions().count(), 1);
    }

    /// A test shard wired to its own lanes (the held sender feeds them),
    /// for the reply-lane pump tests below.
    fn reply_lane_test_shard(name: &str) -> (SpyBus, shard::TaggedSender, Rc<TestShard>) {
        // These tests do not dispatch disk polls, so keep that lane minimal.
        const POLL_COMPLETION_CAPACITY: usize = 1;

        let bus = SpyBus::default();
        let metadata = IggyMetadata::new(None, None, None, None, TestMux::default(), None);
        let partitions = IggyPartitions::new(
            ShardId::new(0),
            PartitionsConfig {
                messages_required_to_save: 1,
                size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
                validate_checksum: true,
                segment_size: iggy_common::IggyByteSize::from(1_048_576_u64),
                preallocate_segments: false,
                key_context: Arc::default(),
                path_layout: PartitionPathLayout::default(),
            },
        );
        let (sender, inbox_rx, reply_inbox_rx) = shard_channel(0, 16, 16);
        let lane_sender = sender.clone();
        let shard = TestShard::new(
            ShardIdentity::new(0, name.to_string()),
            bus.clone(),
            Rc::new(NoopHost),
            metadata,
            partitions,
            vec![sender],
            inbox_rx,
            reply_inbox_rx,
            POLL_COMPLETION_CAPACITY,
            None,
            PapayaShardsTable::new(),
            PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus.clone()),
            None,
            false,
            ShardMetrics::for_shard(),
        )
        .expect("single-sender ring is canonically ordered");
        (bus, lane_sender, Rc::new(shard))
    }

    fn reply_lane_forward(client_id: u128) -> ShardFrame {
        ShardFrame::lifecycle(LifecycleFrame::ForwardClientSend {
            client_id,
            msg: server_common::iobuf::Frozen::from(
                server_common::iobuf::Owned::<MESSAGE_ALIGN>::zeroed(64),
            )
            .into(),
        })
    }

    #[compio::test]
    async fn pump_live_arm_processes_reply_lane_forwards() {
        const TRANSPORT: u128 = 92;
        let (bus, lane_sender, shard) = reply_lane_test_shard("reply-lane-live-arm-test");
        let (stop_tx, stop_rx) = shard::channel::<()>(1);
        let pump_shard = Rc::clone(&shard);
        let pump = compio::runtime::spawn(async move {
            pump_shard
                .run_message_pump(stop_rx, Arc::new(AtomicBool::new(false)))
                .await;
        });
        lane_sender
            .reply_sender()
            .try_send(reply_lane_forward(TRANSPORT))
            .unwrap();
        // No main-lane traffic wakes the pump: only its reply arm can record this refusal.
        compio::time::timeout(std::time::Duration::from_secs(5), async {
            while shard.metrics().frame_drops_value() == 0 {
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the live reply arm must process a forward");
        stop_tx.try_send(()).unwrap();
        let _ = pump.await;
        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::FORWARD_CLIENT_SEND,
                shard::metrics::frame_drop_reason::DELIVERY_FAILED
            ),
            1
        );
        assert!(
            bus.client_replies.borrow().is_empty(),
            "a forward without its owner is refused"
        );
    }

    #[compio::test]
    async fn pump_shutdown_drain_processes_reply_lane_forwards() {
        const TRANSPORT: u128 = 93;
        let (bus, lane_sender, shard) = reply_lane_test_shard("reply-lane-drain-test");
        lane_sender
            .reply_sender()
            .try_send(reply_lane_forward(TRANSPORT))
            .unwrap();
        // A pre-armed stop makes the shutdown drain own the queued reply frame.
        let (stop_tx, stop_rx) = shard::channel::<()>(1);
        stop_tx.try_send(()).unwrap();
        shard
            .run_message_pump(stop_rx, Arc::new(AtomicBool::new(false)))
            .await;
        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::FORWARD_CLIENT_SEND,
                shard::metrics::frame_drop_reason::DELIVERY_FAILED
            ),
            1
        );
        assert!(
            bus.client_replies.borrow().is_empty(),
            "a forward without its owner is refused"
        );
    }

    /// A shard built on [`NoopHost`] routes the host-bound lifecycle frames
    /// like any other: the host drops the carried reply sender, so the
    /// waiting side sees a disconnect instead of hanging on the pump, and
    /// the pump goes on serving frames afterwards.
    #[compio::test]
    async fn noop_host_drops_host_bound_replies_and_keeps_the_pump_alive() {
        const TRANSPORT: u128 = 94;
        const BUDGET: std::time::Duration = std::time::Duration::from_secs(5);
        let (bus, lane_sender, shard) = reply_lane_test_shard("noop-host-test");
        let (list_reply, list_rx) = shard::channel::<Vec<ConnectedClientInfo>>(1);
        let (submit_reply, submit_rx) = shard::channel::<Option<Message<GenericHeader>>>(1);
        lane_sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::ListClients {
                reply: ListClientsReply::Clients(list_reply),
            }))
            .expect("inbox has capacity");
        lane_sender
            .try_send(ShardFrame::lifecycle(LifecycleFrame::MetadataSubmit(
                MetadataSubmit::ClientRequest {
                    request: Message::<GenericHeader>::new(size_of::<GenericHeader>()),
                    reply: submit_reply,
                },
            )))
            .expect("inbox has capacity");

        let (stop_tx, stop_rx) = shard::channel::<()>(1);
        let pump_shard = Rc::clone(&shard);
        let pump = compio::runtime::spawn(async move {
            pump_shard
                .run_message_pump(stop_rx, Arc::new(AtomicBool::new(false)))
                .await;
        });

        let list = compio::time::timeout(BUDGET, list_rx.recv())
            .await
            .expect("the pump must process the list-clients frame");
        let submit = compio::time::timeout(BUDGET, submit_rx.recv())
            .await
            .expect("the pump must process the metadata-submit frame");
        assert!(
            list.is_err(),
            "a noop host answers list-clients by dropping the reply sender"
        );
        assert!(
            submit.is_err(),
            "a noop host answers metadata-submit by dropping the reply sender"
        );

        // Its processing proves the pump outlived both host-bound frames.
        lane_sender
            .reply_sender()
            .try_send(reply_lane_forward(TRANSPORT))
            .expect("reply lane has capacity");
        compio::time::timeout(BUDGET, async {
            while shard.metrics().frame_drops_value() == 0 {
                compio::time::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the pump must keep serving after the host-bound frames");
        stop_tx.try_send(()).expect("stop channel has capacity");
        let _ = pump.await;

        assert_eq!(
            shard.metrics().frame_drop_count(
                shard::metrics::frame_drop_variant::FORWARD_CLIENT_SEND,
                shard::metrics::frame_drop_reason::DELIVERY_FAILED
            ),
            1
        );
        assert!(bus.client_replies.borrow().is_empty());
    }

    /// The `GET_CLUSTER_METADATA` auth gate holds on every roster shape: it
    /// describes the private replica network, and a client that dialed a
    /// backup reaches the cluster by logging in there (the backup forwards
    /// the register), not by reading the topology first.
    ///
    /// The denial must be a plain Reply on the status channel, not an
    /// Eviction: no session exists yet, and a session-terminal frame makes
    /// SDKs drop the connection their login is about to use.
    #[compio::test]
    async fn pre_auth_cluster_metadata_denied_on_every_roster() {
        use configs::cluster::{ClusterNodeConfig, TransportPorts};
        use iggy_binary_protocol::{GenericHeader, ReplyHeader};

        const TRANSPORT: u128 = 91;
        const COMMAND_OFFSET: usize = std::mem::offset_of!(GenericHeader, command);
        const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
        const OP_OFFSET: usize = std::mem::offset_of!(ReplyHeader, op);
        const COMMIT_OFFSET: usize = std::mem::offset_of!(ReplyHeader, commit);

        fn metadata_read() -> Message<GenericHeader> {
            let header_size = size_of::<RequestHeader>();
            let mut message = Message::<RequestHeader>::new(header_size);
            {
                let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
                    &mut message.as_mut_slice()[..header_size],
                );
                *header = RequestHeader {
                    command: Command::Request,
                    operation: Operation::NonReplicated,
                    size: u32::try_from(header_size).expect("header fits u32"),
                    client: TRANSPORT,
                    ..Default::default()
                };
                header.reserved[..4].copy_from_slice(&GET_CLUSTER_METADATA_CODE.to_le_bytes());
            }
            message.into_generic()
        }

        fn roster_node(name: &str) -> ClusterNodeConfig {
            ClusterNodeConfig {
                rack: None,
                name: name.to_owned(),
                ip: "127.0.0.1".to_owned(),
                advertised_address: None,
                advertised_addresses: Vec::new(),
                replica_id: 0,
                ports: TransportPorts::default(),
            }
        }

        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        let server_config = Arc::new(ServerConfig::default());

        let multi_node = Rc::new(ClusterRoster {
            enabled: true,
            name: "test-cluster".to_owned(),
            nodes: ["node-0", "node-1"]
                .map(|name| {
                    configs::cluster::ResolvedClusterNode::try_from(roster_node(name))
                        .expect("valid roster node")
                })
                .to_vec(),
            self_advertised: "127.0.0.1".to_owned(),
            configured_ports: TransportPorts::default(),
            bound_ports: Arc::default(),
            metadata_primary: Arc::new(std::sync::atomic::AtomicU8::new(
                crate::cluster_meta::METADATA_PRIMARY_UNKNOWN,
            )),
        });
        // Default roster is disabled / single node; the installed one is a
        // real cluster. Neither serves an unbound caller.
        for roster in [None, Some(multi_node)] {
            if let Some(roster) = roster {
                sessions.borrow_mut().set_cluster_roster(roster);
            }
            handle_client_request(
                &shard,
                &sessions,
                &server_config,
                &ClientRequestQueues::default(),
                &Rc::new(ClientDrain::new(&server_config)),
                ClientOrigin::capture(&shard.bus, TRANSPORT),
                metadata_read(),
                None,
            )
            .await;
            let replies = bus.client_replies.borrow();
            assert_eq!(replies.len(), 1, "gated read must still produce a frame");
            let (client, frame) = &replies[0];
            assert_eq!(*client, TRANSPORT);
            assert_eq!(
                frame[COMMAND_OFFSET],
                Command::Reply as u8,
                "an unbound cluster-metadata read must be denied with a Reply, not evicted"
            );
            let status =
                u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
            assert_eq!(
                status,
                IggyError::Unauthenticated.as_code(),
                "deny reply status must be Unauthenticated"
            );
            let op = u64::from_le_bytes(frame[OP_OFFSET..OP_OFFSET + 8].try_into().unwrap());
            assert_eq!(op, 0, "pre-auth deny carries no session, so op must be 0");
            let commit =
                u64::from_le_bytes(frame[COMMIT_OFFSET..COMMIT_OFFSET + 8].try_into().unwrap());
            assert_eq!(commit, 0, "pre-auth deny must not disclose commit activity");
            drop(replies);
            bus.client_replies.borrow_mut().clear();
        }
    }

    /// Client-wire frame for the funnel tests, shaped like the SDK sends it
    /// (the funnel promotes it to the routed shape itself).
    fn wire_request(
        operation: Operation,
        client: u128,
        session: u64,
        request: u64,
        body: &[u8],
    ) -> Message<RequestHeader> {
        let header_size = size_of::<RequestHeader>();
        let total = header_size + body.len();
        let mut message = Message::<RequestHeader>::new(total);
        {
            let slice = message.as_mut_slice();
            slice[header_size..total].copy_from_slice(body);
            let header =
                bytemuck::checked::from_bytes_mut::<RequestHeader>(&mut slice[..header_size]);
            *header = RequestHeader {
                command: Command::Request,
                operation,
                size: u32::try_from(total).expect("test request fits u32"),
                client,
                session,
                request,
                ..Default::default()
            };
        }
        message
    }

    pub(in crate::dispatch) fn non_replicated_request(
        client: u128,
        nr_code: u32,
    ) -> Message<GenericHeader> {
        let mut message = wire_request(Operation::NonReplicated, client, 0, 0, &[]);
        {
            let header_size = size_of::<RequestHeader>();
            let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
                &mut message.as_mut_slice()[..header_size],
            );
            header.reserved[..4].copy_from_slice(&nr_code.to_le_bytes());
        }
        message.into_generic()
    }

    const fn frame_command(frame: &[u8]) -> u8 {
        frame[std::mem::offset_of!(GenericHeader, command)]
    }

    const fn eviction_reason_byte(frame: &[u8]) -> u8 {
        frame[std::mem::offset_of!(EvictionHeader, reason)]
    }

    fn reply_status(frame: &[u8]) -> u32 {
        const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
        u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap())
    }

    fn reply_request(frame: &[u8]) -> u64 {
        const REQUEST_OFFSET: usize = std::mem::offset_of!(ReplyHeader, request);
        u64::from_le_bytes(
            frame[REQUEST_OFFSET..REQUEST_OFFSET + 8]
                .try_into()
                .unwrap(),
        )
    }

    /// The classifier is the funnel's probe chain as data: every row pins
    /// one routing decision, and the labeled rows pin the probe ORDERINGS
    /// the funnel relies on.
    #[allow(clippy::too_many_lines)]
    #[test]
    fn classify_pins_probe_order() {
        fn routed(operation: Operation, session: u64, request: u64) -> RoutedRequestHeader {
            RoutedRequestHeader {
                command: Command::Request,
                operation,
                client: 7,
                session,
                request,
                ..Default::default()
            }
        }
        fn nr(nr_code: u32) -> RoutedRequestHeader {
            let mut header = routed(Operation::NonReplicated, 0, 0);
            header.reserved[..4].copy_from_slice(&nr_code.to_le_bytes());
            header
        }
        let table = [
            (
                "legacy login beats the session gate (unbound)",
                nr(LOGIN_USER_CODE),
                false,
                RequestClass::LegacyLogin,
            ),
            (
                "legacy login beats the bound reads route",
                nr(LOGIN_USER_CODE),
                true,
                RequestClass::LegacyLogin,
            ),
            (
                "legacy PAT login beats the session gate (unbound)",
                nr(LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE),
                false,
                RequestClass::LegacyLogin,
            ),
            (
                "legacy PAT login beats the bound reads route",
                nr(LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE),
                true,
                RequestClass::LegacyLogin,
            ),
            (
                "ping is the only pre-auth code",
                nr(PING_CODE),
                false,
                RequestClass::NonReplicatedRead,
            ),
            (
                "cluster metadata is not pre-auth",
                nr(GET_CLUSTER_METADATA_CODE),
                false,
                RequestClass::UnauthenticatedRead,
            ),
            (
                "a deferred-request cancel is not pre-auth",
                nr(CANCEL_DEFERRED_REQUEST_CODE),
                false,
                RequestClass::UnauthenticatedRead,
            ),
            (
                "poll-messages is a non-replicated code, not a partition op",
                nr(POLL_MESSAGES_CODE),
                true,
                RequestClass::NonReplicatedRead,
            ),
            (
                "consumer-offset read is a non-replicated code, not a partition op",
                nr(GET_CONSUMER_OFFSET_CODE),
                true,
                RequestClass::NonReplicatedRead,
            ),
            (
                "the register handshake",
                routed(Operation::Register, 0, 0),
                false,
                RequestClass::LoginRegister,
            ),
            (
                "register with a session falls to the default",
                routed(Operation::Register, 1, 0),
                true,
                RequestClass::ReplicatedMetadata,
            ),
            (
                "register with a request number falls to the default",
                routed(Operation::Register, 0, 1),
                true,
                RequestClass::ReplicatedMetadata,
            ),
            (
                "logout, bound",
                routed(Operation::Logout, 1, 1),
                true,
                RequestClass::Logout,
            ),
            (
                "logout beats the session gate",
                routed(Operation::Logout, 1, 1),
                false,
                RequestClass::Logout,
            ),
            (
                "unbound metadata op",
                routed(Operation::CreateStream, 1, 1),
                false,
                RequestClass::UnboundReplicated,
            ),
            (
                "the session gate beats the delete-segments probe",
                routed(Operation::DeleteSegments, 1, 1),
                false,
                RequestClass::UnboundReplicated,
            ),
            (
                "the session gate beats the partition probe",
                routed(Operation::SendMessages, 1, 1),
                false,
                RequestClass::UnboundReplicated,
            ),
            (
                "delete-segments is neither partition nor metadata",
                routed(Operation::DeleteSegments, 1, 1),
                true,
                RequestClass::DeleteSegments,
            ),
            (
                "send-messages is partition-plane",
                routed(Operation::SendMessages, 1, 1),
                true,
                RequestClass::Partition,
            ),
            (
                "store-consumer-offset is partition-plane",
                routed(Operation::StoreConsumerOffset, 1, 1),
                true,
                RequestClass::Partition,
            ),
            (
                "create-topic is replicated metadata",
                routed(Operation::CreateTopic, 1, 1),
                true,
                RequestClass::ReplicatedMetadata,
            ),
        ];
        for (label, header, bound, expected) in table {
            assert_eq!(classify(&header, bound), expected, "{label}");
        }
    }

    /// A legacy login code must get the typed `MalformedLogin` eviction
    /// BEFORE the session gate runs: an unbound sender must not fall into
    /// the generic Unauthenticated deny the pre-auth guard sends for other
    /// codes.
    #[compio::test]
    async fn legacy_login_codes_evicted_before_session_gate() {
        const TRANSPORT: u128 = 94;
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        let server_config = Arc::new(ServerConfig::default());

        for code in [LOGIN_USER_CODE, LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE] {
            handle_client_request(
                &shard,
                &sessions,
                &server_config,
                &ClientRequestQueues::default(),
                &Rc::new(ClientDrain::new(&server_config)),
                ClientOrigin::capture(&shard.bus, TRANSPORT),
                non_replicated_request(TRANSPORT, code),
                None,
            )
            .await;
            let replies = bus.client_replies.borrow();
            assert_eq!(replies.len(), 1, "code {code} must produce one frame");
            let (client, frame) = &replies[0];
            assert_eq!(*client, TRANSPORT);
            assert_eq!(
                frame_command(frame),
                Command::Eviction as u8,
                "legacy code {code} must be evicted, not denied"
            );
            assert_eq!(
                eviction_reason_byte(frame),
                EvictionReason::MalformedLogin as u8,
                "legacy code {code} must carry MalformedLogin"
            );
            drop(replies);
            bus.client_replies.borrow_mut().clear();
        }
    }

    /// A replicated op from an unbound transport must get the typed
    /// `Eviction(NoSession)`: the client believes it has a session and that
    /// session is gone, so a silent drop or an empty Reply would wedge or
    /// mislead it.
    #[compio::test]
    async fn unbound_replicated_request_gets_no_session_eviction() {
        const TRANSPORT: u128 = 95;
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        let server_config = Arc::new(ServerConfig::default());

        handle_client_request(
            &shard,
            &sessions,
            &server_config,
            &ClientRequestQueues::default(),
            &Rc::new(ClientDrain::new(&server_config)),
            ClientOrigin::capture(&shard.bus, TRANSPORT),
            wire_request(Operation::CreateStream, TRANSPORT, 1, 1, &[]).into_generic(),
            None,
        )
        .await;
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "unbound replicated op must be answered");
        let (client, frame) = &replies[0];
        assert_eq!(*client, TRANSPORT);
        assert_eq!(
            frame_command(frame),
            Command::Eviction as u8,
            "unbound replicated op must be evicted, not denied or dropped"
        );
        assert_eq!(
            eviction_reason_byte(frame),
            EvictionReason::NoSession as u8,
            "the eviction must carry NoSession"
        );
    }

    /// PING is the one pre-auth code: an unbound transport's ping must get a
    /// normal status-0 Reply, not an eviction and not a deny.
    #[compio::test]
    async fn pre_auth_ping_allowed() {
        const TRANSPORT: u128 = 96;
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        let server_config = Arc::new(ServerConfig::default());

        handle_client_request(
            &shard,
            &sessions,
            &server_config,
            &ClientRequestQueues::default(),
            &Rc::new(ClientDrain::new(&server_config)),
            ClientOrigin::capture(&shard.bus, TRANSPORT),
            non_replicated_request(TRANSPORT, PING_CODE),
            None,
        )
        .await;
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "pre-auth ping must be answered");
        let (client, frame) = &replies[0];
        assert_eq!(*client, TRANSPORT);
        assert_eq!(
            frame_command(frame),
            Command::Reply as u8,
            "pre-auth ping must get a Reply, not an eviction"
        );
        assert_eq!(reply_status(frame), 0, "pre-auth ping must succeed");
    }

    /// The late-bound self-reference as the shard build creates it: unset
    /// until the shard exists.
    fn unset_shard_handle() -> ShellShardHandle<SpyBus, PrepareJournal, IggySnapshot> {
        Rc::new(RefCell::new(None))
    }

    /// Yield so the drain task the enqueue spawned on the bus can run.
    async fn run_spawned_tasks() {
        compio::time::sleep(std::time::Duration::from_millis(1)).await;
    }

    /// Rounds of [`run_spawned_tasks`] in [`settle`], more than any task chain
    /// here needs to reach its next wait.
    const SETTLE_ROUNDS: usize = 10;

    async fn settle() {
        for _ in 0..SETTLE_ROUNDS {
            run_spawned_tasks().await;
        }
    }

    /// Run spawned tasks until `bus` holds `count` replies, or for 500 rounds.
    async fn await_replies(bus: &SpyBus, count: usize) {
        for _ in 0..500 {
            if bus.client_replies.borrow().len() >= count {
                return;
            }
            run_spawned_tasks().await;
        }
    }

    /// A host over a fresh shard with [`commit_root_session`] done. No
    /// connection is bound to the session yet.
    fn root_host(
        server_config: ServerConfig,
    ) -> (
        SpyBus,
        Rc<TestShard>,
        ServerHost<SpyBus, PrepareJournal, IggySnapshot>,
    ) {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        commit_root_session(&shard);
        let shard_handle = unset_shard_handle();
        *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
        let host = ServerHost::new(&bus, &shard_handle, Arc::new(server_config));
        (bus, shard, host)
    }

    /// One host per shard means one connection-lost hook on its bus: a
    /// second install would overwrite the first and orphan the sessions
    /// the first one bound.
    #[test]
    fn server_host_installs_one_connection_lost_hook() {
        let bus = SpyBus::default();
        let _host = ServerHost::new(
            &bus,
            &unset_shard_handle(),
            Arc::new(ServerConfig::default()),
        );
        assert_eq!(
            bus.connection_lost_hooks.get(),
            1,
            "one host must install exactly one connection-lost hook"
        );
    }

    /// The host is built before the shard it serves. A frame that
    /// arrives while the self-reference is still unset stays queued, and
    /// the enqueue must release the client's active slot: otherwise every
    /// later frame for that client finds the slot taken and nothing is
    /// ever drained, the stranded frame included.
    #[compio::test]
    async fn server_host_drains_after_the_shard_handle_is_set() {
        const TRANSPORT: u128 = 98;
        let bus = SpyBus::default();
        let shard_handle = unset_shard_handle();
        let host = ServerHost::new(&bus, &shard_handle, Arc::new(ServerConfig::default()));

        host.on_client_request(TRANSPORT, non_replicated_request(TRANSPORT, PING_CODE));
        run_spawned_tasks().await;
        assert!(
            bus.client_replies.borrow().is_empty(),
            "nothing can be served before the shard exists"
        );

        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
        host.on_client_request(TRANSPORT, non_replicated_request(TRANSPORT, PING_CODE));
        for _ in 0..500 {
            if bus.client_replies.borrow().len() == 2 {
                break;
            }
            run_spawned_tasks().await;
        }

        let replies = bus.client_replies.borrow();
        assert_eq!(
            replies.len(),
            2,
            "the stranded ping and the new one must both be served once the shard exists"
        );
        for (client, frame) in replies.iter() {
            assert_eq!(*client, TRANSPORT);
            assert_eq!(frame_command(frame), Command::Reply as u8);
            assert_eq!(reply_status(frame), 0, "a served ping succeeds");
        }
    }

    #[compio::test]
    async fn given_a_lockstep_read_when_drained_should_finish_without_a_child_task() {
        const READ_REQUEST: u64 = 1;
        let config = Arc::new(ServerConfig::default());
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;
        let queued = QueuedClientRequest::new(
            ClientOrigin::capture(&bus, ROOT_TRANSPORT),
            held_get_me(READ_REQUEST, 0),
        );
        let queues = Rc::new(RefCell::new(AHashMap::from_iter([(
            ROOT_TRANSPORT,
            ClientRequestQueue::from_iter([queued]),
        )])));
        let drain = Rc::new(ClientDrain::new(&config));
        let spawned_before = bus.spawned.get();
        drain_client_requests(
            shard,
            Rc::clone(host.sessions()),
            config,
            queues,
            &drain,
            ROOT_TRANSPORT,
        )
        .await;
        assert_eq!(bus.spawned.get() - spawned_before, 0);
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1);
        assert_eq!(reply_request(&replies[0].1), READ_REQUEST);
        assert_eq!(reply_status(&replies[0].1), 0);
    }

    #[compio::test]
    async fn given_no_queued_frame_when_another_request_ends_should_keep_the_read_inline() {
        const READ_REQUEST: u64 = 1;
        let config = Arc::new(ServerConfig::default());
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;
        let queued = QueuedClientRequest::new(
            ClientOrigin::capture(&bus, ROOT_TRANSPORT),
            held_get_me(READ_REQUEST, UNAPPLIED_OP),
        );
        let queues = Rc::new(RefCell::new(AHashMap::from_iter([(
            ROOT_TRANSPORT,
            ClientRequestQueue::from_iter([queued]),
        )])));
        let drain = Rc::new(ClientDrain::new(&config));
        let unrelated = drain.admit(Admission::Cap).await;
        let spawned_before = bus.spawned.get();
        let running = drain_client_requests(
            Rc::clone(&shard),
            Rc::clone(host.sessions()),
            config,
            queues,
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(running);
        assert!(futures::poll!(running.as_mut()).is_pending());
        drop(unrelated);
        assert!(futures::poll!(running.as_mut()).is_pending());
        assert_eq!(bus.spawned.get() - spawned_before, 0);
        assert!(bus.client_replies.borrow().is_empty());
        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(UNAPPLIED_OP);
        running.await;
        assert_eq!(bus.spawned.get() - spawned_before, 0);
        assert_eq!(bus.client_replies.borrow().len(), 1);
    }

    /// A read held for the metadata frontier runs in its own task, so a `PING`
    /// behind it on the same connection gets its reply first.
    #[compio::test]
    async fn given_a_held_read_when_a_ping_follows_on_one_connection_should_answer_the_ping_first()
    {
        const READ_REQUEST: u64 = 1;
        const PING_REQUEST: u64 = 2;
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;

        host.on_client_request(ROOT_TRANSPORT, held_get_me(READ_REQUEST, UNAPPLIED_OP));
        host.on_client_request(
            ROOT_TRANSPORT,
            root_read(PING_CODE, PING_REQUEST).into_generic(),
        );
        await_replies(&bus, 1).await;
        {
            let replies = bus.client_replies.borrow();
            assert_eq!(replies.len(), 1, "the ping must not wait for the held read");
            assert_eq!(reply_request(&replies[0].1), PING_REQUEST);
            assert_eq!(reply_status(&replies[0].1), 0);
        }

        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(UNAPPLIED_OP);
        await_replies(&bus, 2).await;
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 2, "the read must answer once its op applies");
        assert_eq!(reply_request(&replies[1].1), READ_REQUEST);
        assert_eq!(reply_status(&replies[1].1), 0);
    }

    #[compio::test]
    async fn given_a_held_partition_poll_when_ping_follows_should_answer_ping_before_owner_reply() {
        assert_held_poll_promotes(WirePollingStrategy::offset(0), false).await;
    }

    #[compio::test]
    async fn given_a_promoted_next_poll_when_store_queues_should_keep_its_progress_guard() {
        assert_held_poll_promotes(WirePollingStrategy::next(), true).await;
    }

    #[allow(clippy::too_many_lines)]
    async fn assert_held_poll_promotes(strategy: WirePollingStrategy, store_follows: bool) {
        const POLL_REQUEST: u64 = 1;
        const PING_REQUEST: u64 = 2;
        const STORE_REQUEST: u64 = 3;
        let bus = SpyBus::default();
        let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
        let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        shard.attach_senders(vec![sender]);
        let shard = Rc::new(shard);
        let namespace = create_one_partition(&shard);
        shard
            .shards_table()
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
        commit_root_session(&shard);
        let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
        let host = ServerHost::new(&bus, &shard_handle, Arc::new(ServerConfig::default()));
        bind_root_session(&shard, host.sessions()).await;
        let body = PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
            strategy,
            count: 1,
            auto_commit: false,
        }
        .to_bytes();
        let mut poll = wire_request(
            Operation::NonReplicated,
            ROOT_CLIENT,
            ROOT_SESSION,
            POLL_REQUEST,
            &body,
        );
        let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut poll.as_mut_slice()[..size_of::<RequestHeader>()],
        );
        header.reserved[..4].copy_from_slice(&POLL_MESSAGES_CODE.to_le_bytes());
        header.partition_incarnation = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        let spawned_before = bus.spawned.get();
        host.on_client_request(ROOT_TRANSPORT, poll.into_generic());
        settle().await;
        let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
            read: PartitionRead::PollOnPrimary { .. },
            reply,
            ..
        }) = owner_inbox
            .try_recv()
            .expect("the poll must reach its partition owner")
        else {
            panic!("the owner must receive a primary-gated poll");
        };
        assert!(bus.client_replies.borrow().is_empty());
        assert_eq!(
            bus.spawned.get() - spawned_before,
            1,
            "only the connection drain is spawned"
        );

        if store_follows {
            let body = StoreConsumerOffsetRequest {
                consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
                offset: 7,
                ack: AckLevel::Quorum,
            }
            .to_bytes();
            let mut store = wire_request(
                Operation::StoreConsumerOffset,
                ROOT_CLIENT,
                ROOT_SESSION,
                STORE_REQUEST,
                &body,
            );
            bytemuck::checked::from_bytes_mut::<RequestHeader>(
                &mut store.as_mut_slice()[..size_of::<RequestHeader>()],
            )
            .partition_incarnation = shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .created_revision_for_namespace(namespace)
                .unwrap();
            host.on_client_request(ROOT_TRANSPORT, store.into_generic());
        }

        host.on_client_request(
            ROOT_TRANSPORT,
            root_read(PING_CODE, PING_REQUEST).into_generic(),
        );
        await_replies(&bus, 1).await;
        {
            let replies = bus.client_replies.borrow();
            assert_eq!(replies.len(), 1, "PING must not wait for partition I/O");
            assert_eq!(reply_request(&replies[0].1), PING_REQUEST);
        }
        assert_eq!(
            bus.spawned.get() - spawned_before,
            2,
            "the held read is promoted once"
        );
        assert!(
            owner_inbox.try_recv().is_err(),
            "promotion must reuse the same read"
        );
        reply
            .try_send(PartitionReadReply::Rejected(
                IggyError::TransientNotAccepted,
            ))
            .unwrap();
        await_replies(&bus, 2).await;
        if store_follows {
            settle().await;
            if let Ok(frame) = owner_inbox.try_recv() {
                let ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { reply, .. }) = frame
                else {
                    panic!("only the queued store may reach the owner after the poll replies");
                };
                drop(reply);
            }
            await_replies(&bus, 3).await;
        }
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), if store_follows { 3 } else { 2 });
        assert_eq!(reply_request(&replies[1].1), POLL_REQUEST);
        if store_follows {
            assert_eq!(reply_request(&replies[2].1), STORE_REQUEST);
        }
    }

    #[compio::test]
    async fn given_a_deferred_poll_when_resolving_progress_should_take_the_lane_of_its_plain_poll()
    {
        let (_bus, shard, _host) = root_host(ServerConfig::default());
        create_one_partition(&shard);
        let key = |code: u32, body: &[u8]| {
            let mut message =
                wire_request(Operation::NonReplicated, ROOT_CLIENT, ROOT_SESSION, 1, body);
            bytemuck::checked::from_bytes_mut::<RequestHeader>(
                &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
            )
            .reserved[..4]
                .copy_from_slice(&code.to_le_bytes());
            progress_key(&shard, &message.into_generic())
        };
        for (strategy, auto_commit, takes_lane) in [
            (WirePollingStrategy::next(), false, true),
            (WirePollingStrategy::offset(0), true, true),
            (WirePollingStrategy::offset(0), false, false),
        ] {
            let poll = PollMessagesRequest {
                consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
                strategy,
                count: 1,
                auto_commit,
            };
            let plain = key(POLL_MESSAGES_CODE, &poll.to_bytes());
            assert_eq!(plain.is_some(), takes_lane);
            let deferred = DeferredPollMessagesRequest {
                poll,
                wait_us: 1,
                min_count: 1,
                max_bytes: u32::try_from(MIN_DEFERRED_POLL_MAX_BYTES).unwrap(),
                request_timeout_us: 1 + MIN_DEFERRED_POLL_REPLY_MARGIN_US,
            };
            assert_eq!(
                key(POLL_MESSAGES_DEFERRED_CODE, &deferred.to_bytes()),
                plain
            );
        }
    }

    #[compio::test]
    async fn given_a_full_cap_when_a_deferred_poll_queues_should_keep_it_where_a_cancel_finds_it() {
        let (bus, shard, host) = root_host(ServerConfig::default());
        create_one_partition(&shard);
        bind_root_session(&shard, host.sessions()).await;
        let mut config = ServerConfig::default();
        config.message_bus.client_queue_capacity = 1;
        let config = Arc::new(config);
        let drain = Rc::new(ClientDrain::new(&config));
        let held = drain.admit(Admission::Cap).await;
        let message = root_deferred_poll(1, false);
        let mut queue = ClientRequestQueue::default();
        queue.push_back(QueuedClientRequest::new(
            ClientOrigin::capture(&bus, ROOT_TRANSPORT),
            message.into_generic(),
        ));
        let queues = Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, queue)])));
        let queued = || {
            queues
                .borrow()
                .get(&ROOT_TRANSPORT)
                .map_or(0, |queue| queue.requests.len())
        };
        let running = drain_client_requests(
            Rc::clone(&shard),
            Rc::clone(host.sessions()),
            config,
            Rc::clone(&queues),
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(running);
        assert!(futures::poll!(running.as_mut()).is_pending());
        assert_eq!(queued(), 1, "at the cap the deferred poll stays queued");

        drop(held);
        let _ = futures::poll!(running.as_mut());
        assert_eq!(queued(), 0, "room under the cap admits it");
    }

    #[compio::test]
    async fn given_a_queued_deferred_poll_when_its_cancel_arrives_should_drop_it_before_admission()
    {
        assert_cancel_of_queued_deferred_poll(true).await;
    }

    #[compio::test]
    async fn given_a_queued_deferred_poll_when_a_cancel_names_another_request_should_still_admit_it()
     {
        assert_cancel_of_queued_deferred_poll(false).await;
    }

    /// Queues an auto-commit deferred poll behind a drain whose only place
    /// under the cap is taken, then sends a cancellation the way the transport
    /// does. A poll admitted after its own cancellation would park and commit
    /// with nothing left to abort it, so only that cancellation may keep it
    /// from its owner.
    #[allow(clippy::too_many_lines)]
    async fn assert_cancel_of_queued_deferred_poll(cancel_names_the_poll: bool) {
        const POLL_REQUEST: u64 = 3;
        let cancelled = if cancel_names_the_poll {
            POLL_REQUEST
        } else {
            POLL_REQUEST + 1
        };
        let bus = SpyBus::default();
        let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
        let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        shard.attach_senders(vec![sender]);
        let shard = Rc::new(shard);
        let namespace = create_one_partition(&shard);
        shard
            .shards_table()
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
        commit_root_session(&shard);
        let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        bind_root_session(&shard, &sessions).await;
        let mut server_config = ServerConfig::default();
        server_config.message_bus.client_queue_capacity = 1;
        let server_config = Arc::new(server_config);
        let queues: ClientRequestQueues = Rc::default();
        let active: ActiveClientRequests = Rc::default();
        let enqueue = |message| {
            enqueue_client_request(
                &bus,
                &shard_handle,
                &sessions,
                &server_config,
                &queues,
                &active,
                ROOT_TRANSPORT,
                message,
            );
        };
        let poll_queued = || {
            queues.borrow().get(&ROOT_TRANSPORT).is_some_and(|queue| {
                queue.requests.iter().any(|queued| {
                    queued
                        .message
                        .try_as_typed::<RequestHeader>()
                        .is_ok_and(|request| request.header().request == POLL_REQUEST)
                })
            })
        };

        // The first read takes the only place under the cap and the second
        // holds the drain, so the poll behind them stays queued.
        enqueue(held_get_me(1, UNAPPLIED_OP));
        enqueue(held_get_me(2, UNAPPLIED_OP));
        settle().await;
        let mut poll = root_deferred_poll(POLL_REQUEST, true);
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut poll.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .partition_incarnation = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        enqueue(poll.into_generic());
        assert!(poll_queued(), "the full cap keeps the poll queued");

        enqueue(root_read(CANCEL_DEFERRED_REQUEST_CODE, cancelled).into_generic());
        assert_eq!(
            poll_queued(),
            !cancel_names_the_poll,
            "a cancellation removes only the queued poll that it names"
        );

        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(UNAPPLIED_OP);
        await_replies(&bus, 2).await;
        settle().await;
        let reached_owner = std::iter::from_fn(|| owner_inbox.try_recv().ok()).any(|frame| {
            matches!(
                frame,
                ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
                    read: PartitionRead::DeferredPoll(_),
                    ..
                })
            )
        });
        assert_eq!(
            reached_owner, !cancel_names_the_poll,
            "only a poll that was not cancelled reaches its owner"
        );
        let mut replies: Vec<u64> = bus
            .client_replies
            .borrow()
            .iter()
            .map(|(_, frame)| reply_request(frame))
            .collect();
        replies.sort_unstable();
        let expected: &[u64] = if cancel_names_the_poll {
            &[1, 2, POLL_REQUEST]
        } else {
            &[1, 2]
        };
        assert_eq!(
            replies, expected,
            "a cancelled committing poll answers once, and the cancellation gets no reply of its own"
        );
    }

    /// A deferred poll of partition 0 by the root session, sent as `request`.
    fn root_deferred_poll(request: u64, auto_commit: bool) -> Message<RequestHeader> {
        let poll = DeferredPollMessagesRequest {
            poll: PollMessagesRequest {
                consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                partition_id: Some(0),
                strategy: WirePollingStrategy::offset(0),
                count: 1,
                auto_commit,
            },
            wait_us: 1,
            min_count: 1,
            max_bytes: u32::try_from(MIN_DEFERRED_POLL_MAX_BYTES).unwrap(),
            request_timeout_us: 1 + MIN_DEFERRED_POLL_REPLY_MARGIN_US,
        }
        .to_bytes();
        let mut message = wire_request(
            Operation::NonReplicated,
            ROOT_CLIENT,
            ROOT_SESSION,
            request,
            &poll,
        );
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .reserved[..4]
            .copy_from_slice(&POLL_MESSAGES_DEFERRED_CODE.to_le_bytes());
        message
    }

    #[compio::test]
    async fn given_a_held_store_when_next_and_offset_reads_queue_should_wait_for_its_guard() {
        const CONSUMER_ID: u32 = 1;
        const NEXT_REQUEST: u64 = 2;
        const OFFSET_REQUEST: u64 = 3;
        let (bus, shard, host) = root_host(ServerConfig::default());
        let namespace = create_one_partition(&shard);
        bind_root_session(&shard, host.sessions()).await;
        let config = Arc::new(ServerConfig::default());
        let drain = Rc::new(ClientDrain::new(&config));
        let store = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER_ID)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
            offset: 0,
            ack: AckLevel::Quorum,
        }
        .to_bytes();
        let store = wire_request(
            Operation::StoreConsumerOffset,
            ROOT_CLIENT,
            ROOT_SESSION,
            1,
            &store,
        )
        .into_generic();
        let key = progress_key(&shard, &store).expect("store must take a consumer progress lane");
        assert_eq!(key.0, namespace.inner());
        let held = drain.admit_progress(ProgressKeys::One(key));
        let poll = PollMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER_ID)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
            strategy: WirePollingStrategy::next(),
            count: 1,
            auto_commit: false,
        }
        .to_bytes();
        let offset = GetConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER_ID)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
        }
        .to_bytes();
        let mut reads = ClientRequestQueue::default();
        for (request, code, body) in [
            (NEXT_REQUEST, POLL_MESSAGES_CODE, poll),
            (OFFSET_REQUEST, GET_CONSUMER_OFFSET_CODE, offset),
        ] {
            let mut message = wire_request(
                Operation::NonReplicated,
                ROOT_CLIENT,
                ROOT_SESSION,
                request,
                &body,
            );
            bytemuck::checked::from_bytes_mut::<RequestHeader>(
                &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
            )
            .reserved[..4]
                .copy_from_slice(&code.to_le_bytes());
            reads.push_back(QueuedClientRequest::new(
                ClientOrigin::capture(&bus, ROOT_TRANSPORT),
                message.into_generic(),
            ));
        }
        let queues = Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, reads)])));
        let running = drain_client_requests(
            Rc::clone(&shard),
            Rc::clone(host.sessions()),
            config,
            Rc::clone(&queues),
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(running);
        assert!(futures::poll!(running.as_mut()).is_pending());
        settle().await;
        assert_eq!(
            queues
                .borrow()
                .get(&ROOT_TRANSPORT)
                .map_or(0, |queue| queue.requests.len()),
            2,
            "Next without auto-commit and GetConsumerOffset must both stay queued"
        );
        assert!(bus.client_replies.borrow().is_empty());

        drop(held);
        running.await;
        await_replies(&bus, 2).await;
        let replies = bus.client_replies.borrow();
        assert_eq!(
            replies
                .iter()
                .map(|(_, reply)| reply_request(reply))
                .collect::<Vec<_>>(),
            [NEXT_REQUEST, OFFSET_REQUEST]
        );
    }

    /// A consumer-offset store of `consumer` by the root session for
    /// partition 0 of the first topic, which needs metadata op
    /// `minimum_metadata_op`.
    fn root_offset_store(
        request: u64,
        consumer: WireConsumer,
        minimum_metadata_op: u64,
    ) -> Message<GenericHeader> {
        root_offset_store_in(
            WireIdentifier::numeric(0),
            request,
            consumer,
            minimum_metadata_op,
        )
    }

    /// [`root_offset_store`] that names the first stream as `stream_id`.
    fn root_offset_store_in(
        stream_id: WireIdentifier,
        request: u64,
        consumer: WireConsumer,
        minimum_metadata_op: u64,
    ) -> Message<GenericHeader> {
        let body = StoreConsumerOffsetRequest {
            consumer,
            stream_id,
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
            offset: 7,
            ack: AckLevel::Quorum,
        }
        .to_bytes();
        let mut store = wire_request(
            Operation::StoreConsumerOffset,
            ROOT_CLIENT,
            ROOT_SESSION,
            request,
            &body,
        );
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut store.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .minimum_metadata_op = minimum_metadata_op;
        store.into_generic()
    }

    /// A `GetConsumerOffset` of `consumer` by the root session for partition 0
    /// of the first topic, which is the partition at `namespace`.
    fn root_offset_read(
        shard: &TestShard,
        namespace: IggyNamespace,
        request: u64,
        consumer: WireConsumer,
    ) -> Message<GenericHeader> {
        let body = GetConsumerOffsetRequest {
            consumer,
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(0),
        }
        .to_bytes();
        let mut read = wire_request(
            Operation::NonReplicated,
            ROOT_CLIENT,
            ROOT_SESSION,
            request,
            &body,
        );
        let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut read.as_mut_slice()[..size_of::<RequestHeader>()],
        );
        header.reserved[..4].copy_from_slice(&GET_CONSUMER_OFFSET_CODE.to_le_bytes());
        header.partition_incarnation = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .unwrap();
        read.into_generic()
    }

    /// A shard whose partition owner is `owner_inbox`, with the root session
    /// bound on the returned host. No partition exists yet.
    async fn root_host_with_owner() -> (
        SpyBus,
        Rc<TestShard>,
        ServerHost<SpyBus, PrepareJournal, IggySnapshot>,
        Receiver<ShardFrame>,
    ) {
        let bus = SpyBus::default();
        let mut shard = test_shard(&bus, 0, 1, FIRST_BOOT);
        let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        shard.attach_senders(vec![sender]);
        let shard = Rc::new(shard);
        commit_root_session(&shard);
        let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
        let host = ServerHost::new(&bus, &shard_handle, Arc::new(ServerConfig::default()));
        bind_root_session(&shard, host.sessions()).await;
        (bus, shard, host, owner_inbox)
    }

    /// The drain takes a store without its lane while this node has not
    /// applied the partition. The store then waits for the frontier, resolves
    /// and reaches the owner. A read of the offset behind it ran beside it
    /// and could answer the offset from before the store.
    #[compio::test]
    async fn given_a_store_that_resolves_after_its_frontier_wait_when_an_offset_read_follows_should_hold_the_read_until_the_store_ends()
     {
        const STORE_REQUEST: u64 = 1;
        const OFFSET_REQUEST: u64 = 2;
        let (bus, shard, host, owner_inbox) = root_host_with_owner().await;
        let frontier = shard.plane.metadata().applied_frontier();
        let created_frontier = frontier.get() + 1;

        host.on_client_request(
            ROOT_TRANSPORT,
            root_offset_store(STORE_REQUEST, plain_consumer(), created_frontier),
        );
        settle().await;
        assert!(
            owner_inbox.try_recv().is_err(),
            "the store waits for the metadata of its partition"
        );
        assert!(bus.client_replies.borrow().is_empty());

        let namespace = create_one_partition(&shard);
        shard
            .shards_table()
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
        frontier.advance(created_frontier);
        settle().await;
        let ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { reply: store, .. }) =
            owner_inbox
                .try_recv()
                .expect("the store must reach its partition owner")
        else {
            panic!("the owner must receive the store");
        };

        host.on_client_request(
            ROOT_TRANSPORT,
            root_offset_read(&shard, namespace, OFFSET_REQUEST, plain_consumer()),
        );
        settle().await;
        assert!(
            owner_inbox.try_recv().is_err(),
            "the read must wait for the store of its offset"
        );
        assert!(bus.client_replies.borrow().is_empty());

        drop(store);
        await_replies(&bus, 1).await;
        settle().await;
        let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply: read, .. }) = owner_inbox
            .try_recv()
            .expect("the read must run once the store ended")
        else {
            panic!("the owner must receive the offset read");
        };
        drop(read);
        await_replies(&bus, 2).await;
        assert_eq!(
            bus.client_replies
                .borrow()
                .iter()
                .map(|(_, reply)| reply_request(reply))
                .collect::<Vec<_>>(),
            [STORE_REQUEST, OFFSET_REQUEST]
        );
    }

    /// The plain consumer whose offsets the lane tests store and read.
    const fn plain_consumer() -> WireConsumer {
        WireConsumer::consumer(WireIdentifier::numeric(1))
    }

    /// The drain picks the lane of a store from the metadata of this node. A
    /// group created again under its name during the frontier wait of the
    /// store gets a new id, and the store writes the offset of that id. The
    /// store kept the lane of the old id, so a read of the new one ran beside
    /// it.
    #[compio::test]
    #[allow(clippy::too_many_lines)]
    async fn given_a_group_created_again_during_the_frontier_wait_of_a_store_when_its_offset_is_read_should_hold_the_read_until_the_store_ends()
     {
        const STORE_REQUEST: u64 = 1;
        const OFFSET_REQUEST: u64 = 2;
        const POLL_ROUNDS: usize = 50;
        let (bus, shard, host, owner_inbox) = root_host_with_owner().await;
        let namespace = create_one_partition(&shard);
        shard
            .shards_table()
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
        create_consumer_group(&shard);
        let group = || WireConsumer::external_group(WireIdentifier::named("group").unwrap());
        let frontier = shard.plane.metadata().applied_frontier();
        let recreated_frontier = frontier.get() + 1;
        let store = || root_offset_store(STORE_REQUEST, group(), recreated_frontier);
        let old_key = progress_key(&shard, &store()).expect("the store resolves its group");
        let config = Arc::new(ServerConfig::default());
        let drain = Rc::new(ClientDrain::new(&config));
        let mut queue = ClientRequestQueue::default();
        queue.push_back(QueuedClientRequest::new(
            ClientOrigin::capture(&bus, ROOT_TRANSPORT),
            store(),
        ));
        let queues = Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, queue)])));
        let running = drain_client_requests(
            Rc::clone(&shard),
            Rc::clone(host.sessions()),
            config,
            Rc::clone(&queues),
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(running);
        assert!(futures::poll!(running.as_mut()).is_pending());
        assert!(
            drain.progress.borrow().contains(&old_key),
            "the drain gives the store the lane of the group it knows"
        );

        recreate_consumer_group(&shard);
        let new_key = progress_key(&shard, &store()).expect("the group exists again");
        assert_ne!(new_key, old_key, "the group created again has a new id");
        frontier.advance(recreated_frontier);
        let mut submitted = None;
        for _ in 0..POLL_ROUNDS {
            assert!(futures::poll!(running.as_mut()).is_pending());
            if let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { reply, .. })) =
                owner_inbox.try_recv()
            {
                submitted = Some(reply);
                break;
            }
            settle().await;
        }
        let store_reply = submitted.expect("the store must reach its partition owner");
        {
            let held = drain.progress.borrow();
            assert!(
                held.contains(&new_key),
                "the store holds the lane of the offset it writes"
            );
            assert!(
                !held.contains(&old_key),
                "the lane of the old group is free"
            );
        }

        queues
            .borrow_mut()
            .entry(ROOT_TRANSPORT)
            .or_default()
            .push_back(QueuedClientRequest::new(
                ClientOrigin::capture(&bus, ROOT_TRANSPORT),
                root_offset_read(&shard, namespace, OFFSET_REQUEST, group()),
            ));
        drain.wake();
        for _ in 0..POLL_ROUNDS {
            assert!(futures::poll!(running.as_mut()).is_pending());
            settle().await;
        }
        assert!(
            owner_inbox.try_recv().is_err(),
            "the read must wait for the store of its offset"
        );

        drop(store_reply);
        let mut finished = false;
        let mut read = None;
        for _ in 0..POLL_ROUNDS {
            if !finished {
                finished = futures::poll!(running.as_mut()).is_ready();
            }
            if let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { reply, .. })) =
                owner_inbox.try_recv()
            {
                read = Some(reply);
                break;
            }
            settle().await;
        }
        assert!(read.is_some(), "the read must run once the store ended");
    }

    /// Nothing orders a store that resolves late against a request that took
    /// its lane meanwhile. The store is refused before the owner sees it, and
    /// its end must not free the lane of the other request.
    #[compio::test]
    async fn given_a_store_that_resolves_behind_a_request_of_its_lane_when_its_frontier_wait_ends_should_refuse_it_and_keep_the_lane()
     {
        const STORE_REQUEST: u64 = 1;
        const POLL_ROUNDS: usize = 50;
        let (bus, shard, host, owner_inbox) = root_host_with_owner().await;
        let frontier = shard.plane.metadata().applied_frontier();
        let created_frontier = frontier.get() + 1;
        let config = Arc::new(ServerConfig::default());
        let drain = Rc::new(ClientDrain::new(&config));
        let mut queue = ClientRequestQueue::default();
        queue.push_back(QueuedClientRequest::new(
            ClientOrigin::capture(&bus, ROOT_TRANSPORT),
            root_offset_store(STORE_REQUEST, plain_consumer(), created_frontier),
        ));
        let queues = Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, queue)])));
        let running = drain_client_requests(
            Rc::clone(&shard),
            Rc::clone(host.sessions()),
            config,
            Rc::clone(&queues),
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(running);
        assert!(futures::poll!(running.as_mut()).is_pending());
        assert!(bus.client_replies.borrow().is_empty());

        let namespace = create_one_partition(&shard);
        shard
            .shards_table()
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
        let key = progress_key(
            &shard,
            &root_offset_store(STORE_REQUEST, plain_consumer(), created_frontier),
        )
        .expect("the store resolves once its partition exists");
        let held = drain.admit_progress(ProgressKeys::One(key));
        frontier.advance(created_frontier);
        for _ in 0..POLL_ROUNDS {
            assert!(futures::poll!(running.as_mut()).is_pending());
            if !bus.client_replies.borrow().is_empty() {
                break;
            }
            settle().await;
        }

        assert_eq!(
            bus.client_replies
                .borrow()
                .iter()
                .map(|(_, reply)| reply_status(reply))
                .collect::<Vec<_>>(),
            [IggyError::TransientNotAccepted.as_code()]
        );
        assert!(
            owner_inbox.try_recv().is_err(),
            "a store that nothing orders must not reach the owner"
        );
        assert!(
            drain.progress.borrow().contains(&key),
            "the refused store must leave the lane to its holder"
        );
        drop(held);
        assert!(!drain.progress.borrow().contains(&key));
    }

    /// The drain passes a read that waits for its lane, and takes a store
    /// behind it that names the stream by a name this node has not applied
    /// yet. The holder of the lane can end during the frontier wait of the
    /// store. The store then took the free lane and reached the owner before
    /// the older read.
    #[compio::test]
    #[allow(clippy::too_many_lines)]
    async fn given_a_store_that_resolves_to_the_lane_of_an_older_queued_read_when_its_frontier_wait_ends_should_refuse_it()
     {
        const READ_REQUEST: u64 = 1;
        const STORE_REQUEST: u64 = 2;
        const POLL_ROUNDS: usize = 50;
        const NEW_NAME: &str = "renamed";
        let (bus, shard, host, owner_inbox) = root_host_with_owner().await;
        let namespace = create_one_partition(&shard);
        shard
            .shards_table()
            .insert(namespace, PartitionLocation::new(ShardId::new(0), 0));
        let frontier = shard.plane.metadata().applied_frontier();
        let renamed_frontier = frontier.get() + 1;
        let config = Arc::new(ServerConfig::default());
        let drain = Rc::new(ClientDrain::new(&config));
        let read = root_offset_read(&shard, namespace, READ_REQUEST, plain_consumer());
        let key = progress_key(&shard, &read).expect("the read resolves its partition");
        let holder = drain.admit_progress(ProgressKeys::One(key));
        let queues = root_queue(
            &bus,
            [
                read,
                root_offset_store_in(
                    WireIdentifier::named(NEW_NAME).unwrap(),
                    STORE_REQUEST,
                    plain_consumer(),
                    renamed_frontier,
                ),
            ],
        );
        let running = drain_client_requests(
            Rc::clone(&shard),
            Rc::clone(host.sessions()),
            config,
            Rc::clone(&queues),
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(running);
        assert!(futures::poll!(running.as_mut()).is_pending());
        assert_eq!(
            queued_requests(&queues),
            [READ_REQUEST],
            "the drain passes the read and takes the store, which has no lane yet"
        );
        assert!(bus.client_replies.borrow().is_empty());

        let renamed = shard
            .plane
            .metadata()
            .mux_stm
            .update(prepare_message(
                Operation::UpdateStreamResolved,
                0,
                4,
                &UpdateStreamResolvedRequest {
                    stream_id: WireIdentifier::numeric(0),
                    name: Some(WireName::new(NEW_NAME).unwrap()),
                    explicit_options: WireOptions::empty(),
                    derived_options: WireOptions::empty(),
                }
                .to_bytes(),
            ))
            .unwrap();
        assert_eq!(renamed.code, 0);
        drop(holder);
        frontier.advance(renamed_frontier);
        for _ in 0..POLL_ROUNDS {
            assert!(futures::poll!(running.as_mut()).is_pending());
            if !bus.client_replies.borrow().is_empty() {
                break;
            }
            settle().await;
        }

        assert_eq!(
            bus.client_replies
                .borrow()
                .iter()
                .map(|(_, reply)| (reply_request(reply), reply_status(reply)))
                .collect::<Vec<_>>(),
            [(STORE_REQUEST, IggyError::TransientNotAccepted.as_code())],
            "a store that would pass the older read of its offset must be refused"
        );
        let mut reached_owner = None;
        for _ in 0..POLL_ROUNDS {
            assert!(futures::poll!(running.as_mut()).is_pending());
            reached_owner = owner_inbox.try_recv().ok();
            if reached_owner.is_some() {
                break;
            }
            settle().await;
        }
        assert!(
            matches!(
                reached_owner,
                Some(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead { .. }))
            ),
            "the read must reach the owner, and the store must not"
        );
    }

    /// A drain ends when its connection has nothing queued and nothing in
    /// flight, so a client that retries one request at a time gets a new
    /// drain for each retry. The mark of a frontier wait in vain ended with
    /// its drain, and each retry waited one more budget.
    #[compio::test]
    async fn given_a_frontier_wait_in_vain_when_the_connection_retries_on_a_new_drain_should_refuse_at_once_until_the_frontier_moves()
     {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        commit_root_session(&shard);
        let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        bind_root_session(&shard, &sessions).await;
        let server_config = Arc::new(ServerConfig::default());
        let queues: ClientRequestQueues = Rc::default();
        let active: ActiveClientRequests = Rc::default();
        let frontier = shard.plane.metadata().applied_frontier();
        let budget = frontier.partition_request_budget();
        bus.instant_timers.set(true);
        let slept_before = bus.sleeps.borrow().len();
        let frontier_waits = || bus.sleeps.borrow()[slept_before..].to_vec();
        let send_ahead_of_the_frontier = |request| {
            enqueue_client_request(
                &bus,
                &shard_handle,
                &sessions,
                &server_config,
                &queues,
                &active,
                ROOT_TRANSPORT,
                root_offset_store(request, plain_consumer(), frontier.get() + 1),
            );
        };

        send_ahead_of_the_frontier(1);
        await_replies(&bus, 1).await;
        settle().await;
        assert!(
            active.borrow().is_empty(),
            "the drain ends with its only request"
        );
        assert_eq!(frontier_waits(), [budget]);

        send_ahead_of_the_frontier(2);
        await_replies(&bus, 2).await;
        settle().await;
        assert!(active.borrow().is_empty());
        assert_eq!(
            frontier_waits(),
            [budget],
            "the retry on a new drain waits for nothing"
        );

        frontier.advance(frontier.get() + 1);
        send_ahead_of_the_frontier(3);
        await_replies(&bus, 3).await;
        assert_eq!(
            frontier_waits(),
            [budget, budget],
            "the connection waits again for a frontier that moved"
        );
        assert_eq!(
            bus.client_replies
                .borrow()
                .iter()
                .map(|(_, reply)| reply_status(reply))
                .collect::<Vec<_>>(),
            [IggyError::TransientNotAccepted.as_code(); 3]
        );
    }

    /// A fetch of `targets` of the first topic by the root session, sent as
    /// `request`.
    fn root_fetch(
        request: u64,
        auto_commit: bool,
        targets: &[(u32, WirePollingStrategy)],
    ) -> Message<GenericHeader> {
        let max_bytes = u32::try_from(MIN_DEFERRED_POLL_MAX_BYTES).unwrap();
        let fetch = FetchMessagesRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            wait_us: 0,
            request_timeout_us: MIN_DEFERRED_POLL_REPLY_MARGIN_US,
            min_count: 1,
            count: 1,
            max_bytes,
            auto_commit,
            targets: targets
                .iter()
                .map(|(partition_id, strategy)| FetchMessagesTarget {
                    partition_id: *partition_id,
                    strategy: strategy.clone(),
                    max_bytes,
                    incarnation: 0,
                    owner_generation: 0,
                })
                .collect(),
        }
        .to_bytes();
        let mut message = wire_request(
            Operation::NonReplicated,
            ROOT_CLIENT,
            ROOT_SESSION,
            request,
            &fetch,
        );
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .reserved[..4]
            .copy_from_slice(&FETCH_MESSAGES_CODE.to_le_bytes());
        message.into_generic()
    }

    /// A store of offset 0 of `partition_id` of the first topic by the root
    /// session, sent as `request`.
    fn root_store(request: u64, partition_id: u32) -> Message<GenericHeader> {
        let store = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            partition_id: Some(partition_id),
            offset: 0,
            ack: AckLevel::Quorum,
        }
        .to_bytes();
        wire_request(
            Operation::StoreConsumerOffset,
            ROOT_CLIENT,
            ROOT_SESSION,
            request,
            &store,
        )
        .into_generic()
    }

    /// The queue of the root transport, holding `messages` in order.
    fn root_queue<const N: usize>(
        bus: &SpyBus,
        messages: [Message<GenericHeader>; N],
    ) -> ClientRequestQueues {
        let queue = messages
            .into_iter()
            .map(|message| {
                QueuedClientRequest::new(ClientOrigin::capture(bus, ROOT_TRANSPORT), message)
            })
            .collect();
        Rc::new(RefCell::new(AHashMap::from_iter([(ROOT_TRANSPORT, queue)])))
    }

    /// The request ids that wait in the queue of the root transport.
    fn queued_requests(queues: &ClientRequestQueues) -> Vec<u64> {
        queues
            .borrow()
            .get(&ROOT_TRANSPORT)
            .map_or_else(Vec::new, |queue| {
                queue
                    .requests
                    .iter()
                    .filter_map(|queued| {
                        queued
                            .message
                            .try_as_typed::<RequestHeader>()
                            .ok()
                            .map(|request| request.header().request)
                    })
                    .collect()
            })
    }

    /// A fetch that commits, or that starts at a stored offset, takes the lane
    /// that a poll of each of its partitions takes. A fetch of offsets without
    /// a commit takes none.
    #[compio::test]
    async fn given_a_fetch_when_resolving_progress_should_take_the_lane_of_each_partition_it_can_commit()
     {
        let (_bus, shard, _host) = root_host(ServerConfig::default());
        create_partitions_in(&shard.plane.metadata().mux_stm, FETCH_PARTITIONS);
        let offset = || WirePollingStrategy::offset(0);
        let next = WirePollingStrategy::next;
        let partitions = [2, 0, 1];
        let poll_lanes = ProgressKeys::Many(
            partitions
                .iter()
                .map(|&partition_id| {
                    let poll = PollMessagesRequest {
                        consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
                        stream_id: WireIdentifier::numeric(0),
                        topic_id: WireIdentifier::numeric(0),
                        partition_id: Some(partition_id),
                        strategy: next(),
                        count: 1,
                        auto_commit: false,
                    }
                    .to_bytes();
                    let mut message = wire_request(
                        Operation::NonReplicated,
                        ROOT_CLIENT,
                        ROOT_SESSION,
                        1,
                        &poll,
                    );
                    bytemuck::checked::from_bytes_mut::<RequestHeader>(
                        &mut message.as_mut_slice()[..size_of::<RequestHeader>()],
                    )
                    .reserved[..4]
                        .copy_from_slice(&POLL_MESSAGES_CODE.to_le_bytes());
                    progress_key(&shard, &message.into_generic())
                        .expect("a poll of the next offset takes its lane")
                })
                .collect(),
        );
        for (strategies, auto_commit, takes_lanes) in [
            ([offset(), next(), offset()], false, true),
            ([offset(), offset(), offset()], true, true),
            ([offset(), offset(), offset()], false, false),
        ] {
            let targets: Vec<_> = partitions.into_iter().zip(strategies).collect();
            assert_eq!(
                progress_keys(&shard, &root_fetch(1, auto_commit, &targets)),
                takes_lanes.then(|| poll_lanes.clone()),
                "{targets:?} with auto-commit {auto_commit}"
            );
        }
        assert_eq!(
            progress_keys(
                &shard,
                &root_fetch(1, true, &[(0, offset()), (u32::MAX, offset())])
            ),
            None,
            "a partition id that no namespace can hold takes no lane"
        );
    }

    /// The fetch is first in the queue, so only the lane can let the store
    /// behind it go first.
    #[compio::test]
    async fn given_a_held_store_when_a_committing_fetch_queues_should_wait_while_other_partitions_pass()
     {
        const FETCH_REQUEST: u64 = 2;
        const OTHER_STORE_REQUEST: u64 = 3;
        let offset = || WirePollingStrategy::offset(0);
        for store_held in [true, false] {
            let (bus, shard, host) = root_host(ServerConfig::default());
            create_partitions_in(&shard.plane.metadata().mux_stm, FETCH_PARTITIONS);
            bind_root_session(&shard, host.sessions()).await;
            let config = Arc::new(ServerConfig::default());
            let drain = Rc::new(ClientDrain::new(&config));
            let held = store_held.then(|| {
                drain.admit_progress(
                    progress_keys(&shard, &root_store(1, 1))
                        .expect("a store takes a consumer progress lane"),
                )
            });
            let queues = root_queue(
                &bus,
                [
                    root_fetch(FETCH_REQUEST, true, &[(0, offset()), (1, offset())]),
                    root_store(OTHER_STORE_REQUEST, 2),
                ],
            );
            let running = drain_client_requests(
                Rc::clone(&shard),
                Rc::clone(host.sessions()),
                config,
                Rc::clone(&queues),
                &drain,
                ROOT_TRANSPORT,
            );
            futures::pin_mut!(running);
            let _ = futures::poll!(running.as_mut());
            let queued = queued_requests(&queues);
            if store_held {
                assert_eq!(
                    queued,
                    [FETCH_REQUEST],
                    "a store of one of its partitions holds the fetch, and a store of \
                     another partition passes it"
                );
            } else {
                assert!(
                    !queued.contains(&FETCH_REQUEST),
                    "a fetch with free lanes goes first"
                );
            }
            drop(held);
        }
    }

    #[compio::test]
    async fn given_a_running_fetch_when_stores_queue_should_hold_only_the_stores_of_its_partitions()
    {
        const HELD_STORE_REQUEST: u64 = 2;
        const OTHER_STORE_REQUEST: u64 = 3;
        let offset = || WirePollingStrategy::offset(0);
        let (bus, shard, host) = root_host(ServerConfig::default());
        create_partitions_in(&shard.plane.metadata().mux_stm, FETCH_PARTITIONS);
        bind_root_session(&shard, host.sessions()).await;
        let config = Arc::new(ServerConfig::default());
        let drain = Rc::new(ClientDrain::new(&config));
        let lanes = progress_keys(
            &shard,
            &root_fetch(1, true, &[(0, offset()), (1, offset())]),
        )
        .expect("an auto-committing fetch takes the lanes of its partitions");
        let taken = lanes.as_slice().to_vec();
        let fetch = drain.admit_progress(lanes);
        let queues = root_queue(
            &bus,
            [
                root_store(HELD_STORE_REQUEST, 1),
                root_store(OTHER_STORE_REQUEST, 2),
            ],
        );
        let running = drain_client_requests(
            Rc::clone(&shard),
            Rc::clone(host.sessions()),
            config,
            Rc::clone(&queues),
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(running);
        let _ = futures::poll!(running.as_mut());
        assert_eq!(queued_requests(&queues), [HELD_STORE_REQUEST]);

        drop(fetch);
        assert!(
            taken
                .iter()
                .all(|lane| !drain.progress.borrow().contains(lane)),
            "the end of the fetch frees every lane that it took"
        );
    }

    /// A non-replicated frame counts under the code in its header, a
    /// replicated one under its operation, a login or a logout under its
    /// command, and a frame that declares no command as unknown. A cancel
    /// counts too, although the queue answers it before admission.
    #[compio::test]
    async fn given_client_frames_when_enqueued_should_count_each_under_its_command() {
        const UNKNOWN_COMMAND: &str = "unknown";
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        commit_root_session(&shard);
        let shard_handle = Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        bind_root_session(&shard, &sessions).await;
        let server_config = Arc::new(ServerConfig::default());
        let queues: ClientRequestQueues = Rc::default();
        let active: ActiveClientRequests = Rc::default();
        let enqueue = |message| {
            enqueue_client_request(
                &bus,
                &shard_handle,
                &sessions,
                &server_config,
                &queues,
                &active,
                ROOT_TRANSPORT,
                message,
            );
        };
        let mut undeclared = root_read(PING_CODE, 5).into_generic();
        undeclared.as_mut_slice()[offset_of!(RequestHeader, operation)] = UNDECLARED_OPERATION;

        enqueue(root_read(PING_CODE, 1).into_generic());
        enqueue(root_read(PING_CODE, 2).into_generic());
        enqueue(root_read(CANCEL_DEFERRED_REQUEST_CODE, 3).into_generic());
        enqueue(root_store(4, 0));
        enqueue(undeclared);
        enqueue(wire_request(Operation::Register, ROOT_CLIENT, 0, 0, &[]).into_generic());
        enqueue(wire_request(Operation::Logout, ROOT_CLIENT, ROOT_SESSION, 6, &[]).into_generic());
        settle().await;

        let mut registry = Registry::default();
        shard.metrics().register(&mut registry);
        let mut scrape = String::new();
        encode(&mut scrape, &registry).expect("the scrape encodes");
        let command = |code| lookup_command(code).expect("a declared command").name;
        for (command, count) in [
            (command(PING_CODE), 2),
            (command(CANCEL_DEFERRED_REQUEST_CODE), 1),
            (command(STORE_CONSUMER_OFFSET_CODE), 1),
            (command(LOGIN_REGISTER_CODE), 1),
            (command(LOGOUT_USER_CODE), 1),
            (UNKNOWN_COMMAND, 1),
        ] {
            let series = format!("client_requests_total{{command=\"{command}\"}} {count}");
            assert!(
                scrape.lines().any(|line| line == series),
                "{series} is not in the scrape:\n{scrape}"
            );
        }
    }

    #[compio::test]
    async fn given_queued_progress_when_metadata_changes_should_resolve_once_per_frontier() {
        const CREATED_FRONTIER: u64 = ROOT_SESSION + 1;
        let (_, shard, _) = root_host(ServerConfig::default());
        let body = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::numeric(1)),
            stream_id: WireIdentifier::named("stream").unwrap(),
            topic_id: WireIdentifier::named("topic").unwrap(),
            partition_id: Some(0),
            offset: 1,
            ack: AckLevel::Quorum,
        }
        .to_bytes();
        let mut queued = QueuedClientRequest::new(
            ClientOrigin::capture(&shard.bus, ROOT_TRANSPORT),
            wire_request(
                Operation::StoreConsumerOffset,
                ROOT_CLIENT,
                ROOT_SESSION,
                1,
                &body,
            )
            .into_generic(),
        );
        assert!(
            queued.progress.is_none(),
            "enqueue must not resolve ahead of a metadata barrier"
        );
        let resolutions = Cell::new(0);
        let resolve = |message: &Message<GenericHeader>| {
            resolutions.set(resolutions.get() + 1);
            progress_keys(&shard, message)
        };
        for _ in 0..3 {
            assert_eq!(queued.progress_keys(ROOT_SESSION, resolve), None);
        }
        assert_eq!(
            resolutions.get(),
            1,
            "wakes must reuse a resolved missing key too"
        );
        let namespace = create_one_partition(&shard);
        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(CREATED_FRONTIER);
        for _ in 0..3 {
            assert_eq!(
                queued.progress_keys(shard.plane.metadata().applied_frontier().get(), resolve),
                Some(&ProgressKeys::One((
                    namespace.inner(),
                    iggy_binary_protocol::KIND_CONSUMER,
                    1
                )))
            );
        }
        assert_eq!(
            resolutions.get(),
            2,
            "new metadata must invalidate the cached namespace"
        );
    }

    #[compio::test]
    async fn given_pending_metadata_when_read_and_ping_queue_should_answer_ping_then_wake_read() {
        const READ_REQUEST: u64 = 1;
        const PING_REQUEST: u64 = 2;
        let config = Arc::new(ServerConfig::default());
        let (bus, shard, host) = root_host((*config).clone());
        bind_root_session(&shard, host.sessions()).await;
        let drain = Rc::new(ClientDrain::new(&config));
        let metadata = drain.admit(Admission::MetadataLane).await;
        let queues = Rc::new(RefCell::new(AHashMap::from_iter([(
            ROOT_TRANSPORT,
            ClientRequestQueue::from_iter(
                [
                    held_get_me(READ_REQUEST, 0),
                    root_read(PING_CODE, PING_REQUEST).into_generic(),
                ]
                .map(|message| {
                    QueuedClientRequest::new(ClientOrigin::capture(&bus, ROOT_TRANSPORT), message)
                }),
            ),
        )])));
        let draining = drain_client_requests(
            shard,
            Rc::clone(host.sessions()),
            config,
            queues,
            &drain,
            ROOT_TRANSPORT,
        );
        futures::pin_mut!(draining);
        assert!(futures::poll!(draining.as_mut()).is_pending());
        {
            let replies = bus.client_replies.borrow();
            assert_eq!(replies.len(), 1, "the dependent read must remain queued");
            assert_eq!(reply_request(&replies[0].1), PING_REQUEST);
        }
        drop(metadata);
        draining.await;
        let replies = bus.client_replies.borrow();
        assert_eq!(
            replies.len(),
            2,
            "release must wake the read without another frame"
        );
        assert_eq!(reply_request(&replies[1].1), READ_REQUEST);
    }

    #[test]
    fn given_queued_progress_conflict_when_session_barrier_follows_should_only_let_ping_pass() {
        const BLOCKED: u64 = 1;
        const BARRIER: u64 = 2;
        const READ: u64 = 3;
        const PING: u64 = 4;
        for operation in [
            Operation::Logout,
            Operation::DeleteTopic,
            Operation::NonReplicated,
        ] {
            let barrier = if operation == Operation::NonReplicated {
                root_read(BIND_SESSION_CODE, BARRIER).into_generic()
            } else {
                wire_request(operation, ROOT_CLIENT, ROOT_SESSION, BARRIER, &[]).into_generic()
            };
            let queues = Rc::new(RefCell::new(AHashMap::from_iter([(
                ROOT_TRANSPORT,
                ClientRequestQueue::from_iter(
                    [
                        wire_request(
                            Operation::StoreConsumerOffset,
                            ROOT_CLIENT,
                            ROOT_SESSION,
                            BLOCKED,
                            &[],
                        )
                        .into_generic(),
                        barrier,
                        held_get_me(READ, 0),
                        root_read(PING_CODE, PING).into_generic(),
                    ]
                    .map(|message| {
                        QueuedClientRequest::new(
                            ClientOrigin::capture(&SpyBus::default(), ROOT_TRANSPORT),
                            message,
                        )
                    }),
                ),
            )])));
            let ready = |queued: &mut QueuedClientRequest| {
                queued
                    .message
                    .try_as_typed::<RequestHeader>()
                    .unwrap()
                    .header()
                    .request
                    != BLOCKED
            };
            let (_, ping) = pop_next_client_request(&queues, ROOT_TRANSPORT, ready).unwrap();
            assert!(is_ping(&ping.message));
            assert!(pop_next_client_request(&queues, ROOT_TRANSPORT, ready).is_none());
            for expected in [BLOCKED, BARRIER, READ] {
                let (_, message) =
                    pop_next_client_request(&queues, ROOT_TRANSPORT, |_| true).unwrap();
                assert_eq!(
                    message
                        .message
                        .try_as_typed::<RequestHeader>()
                        .unwrap()
                        .header()
                        .request,
                    expected
                );
            }
        }
    }

    #[compio::test]
    async fn given_a_full_in_flight_cap_when_another_frame_arrives_should_serve_it_after_a_slot_frees()
     {
        const CAPACITY: usize = 2;
        const HELD_READS: u64 = CAPACITY as u64 + 1;
        const PING_REQUEST: u64 = HELD_READS + 1;
        let mut server_config = ServerConfig::default();
        server_config.message_bus.client_queue_capacity = CAPACITY;
        let (bus, shard, host) = root_host(server_config);
        bind_root_session(&shard, host.sessions()).await;

        for request in 1..=HELD_READS {
            host.on_client_request(ROOT_TRANSPORT, held_get_me(request, UNAPPLIED_OP));
        }
        host.on_client_request(
            ROOT_TRANSPORT,
            root_read(PING_CODE, PING_REQUEST).into_generic(),
        );
        settle().await;
        assert!(
            bus.client_replies.borrow().is_empty(),
            "the read past the cap and the ping behind it must wait"
        );

        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(UNAPPLIED_OP);
        await_replies(&bus, 4).await;
        let replies = bus.client_replies.borrow();
        let mut requests: Vec<u64> = replies
            .iter()
            .map(|(_, frame)| reply_request(frame))
            .collect();
        requests.sort_unstable();
        assert_eq!(requests, [1, 2, HELD_READS, PING_REQUEST]);
        assert!(replies.iter().all(|(_, frame)| reply_status(frame) == 0));
    }

    /// The bus hook of a lost connection drops its queue but not its drain.
    /// The drain admits the frame it holds, then goes after its last request
    /// task ends.
    #[compio::test]
    async fn given_a_lost_connection_when_requests_are_in_flight_should_remove_the_drain_after_they_end()
     {
        const LATER_OP: u64 = UNAPPLIED_OP + 1;
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        commit_root_session(&shard);
        let shard_handle = unset_shard_handle();
        *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        bind_root_session(&shard, &sessions).await;
        let mut server_config = ServerConfig::default();
        server_config.message_bus.client_queue_capacity = 1;
        let server_config = Arc::new(server_config);
        let queues: ClientRequestQueues = Rc::default();
        let active: ActiveClientRequests = Rc::default();
        let enqueue = |message| {
            enqueue_client_request(
                &bus,
                &shard_handle,
                &sessions,
                &server_config,
                &queues,
                &active,
                ROOT_TRANSPORT,
                message,
            );
        };

        // The first read takes the only place under the cap, the second waits
        // for it on the drain, and the ping waits in the queue.
        enqueue(held_get_me(1, UNAPPLIED_OP));
        enqueue(held_get_me(2, LATER_OP));
        enqueue(root_read(PING_CODE, 3).into_generic());
        settle().await;
        assert!(queues.borrow().contains_key(&ROOT_TRANSPORT));

        // What the `ServerHost` hook does when the bus loses the connection.
        queues.borrow_mut().remove(&ROOT_TRANSPORT);
        sessions.borrow_mut().remove_connection(ROOT_TRANSPORT);
        let frontier = shard.plane.metadata().applied_frontier();
        frontier.advance(UNAPPLIED_OP);
        await_replies(&bus, 1).await;
        settle().await;
        assert!(
            active.borrow().contains_key(&ROOT_TRANSPORT),
            "the drain must stay while its second read runs"
        );

        frontier.advance(LATER_OP);
        for _ in 0..500 {
            if active.borrow().is_empty() {
                break;
            }
            run_spawned_tasks().await;
        }
        assert!(
            active.borrow().is_empty(),
            "the drain must go after its last request task"
        );
        let replies = bus.client_replies.borrow();
        let mut requests: Vec<u64> = replies
            .iter()
            .map(|(_, frame)| reply_request(frame))
            .collect();
        requests.sort_unstable();
        assert_eq!(
            requests,
            [1, 2],
            "both reads run, and the dropped ping does not"
        );
    }

    /// Frames that would take a connection's queue past its byte budget get
    /// the retryable deny at once, like frames past the frame cap. The frames
    /// already queued are still served in order.
    #[compio::test]
    async fn given_a_queue_at_its_byte_budget_when_another_frame_arrives_should_deny_it_retryable()
    {
        const OVER_BUDGET: u64 = 5;
        let ping_bytes = root_read(PING_CODE, OVER_BUDGET).as_slice().len() as u64;
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        commit_root_session(&shard);
        let shard_handle = unset_shard_handle();
        *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        bind_root_session(&shard, &sessions).await;
        let mut server_config = ServerConfig::default();
        server_config.message_bus.client_queue_capacity = 1;
        server_config.message_bus.client_request_queue_bytes_max =
            IggyByteSize::from(2 * ping_bytes);
        let server_config = Arc::new(server_config);
        let queues: ClientRequestQueues = Rc::default();
        let active: ActiveClientRequests = Rc::default();
        let enqueue = |message| {
            enqueue_client_request(
                &bus,
                &shard_handle,
                &sessions,
                &server_config,
                &queues,
                &active,
                ROOT_TRANSPORT,
                message,
            );
        };

        // The first read takes the only place under the cap and the second
        // holds the drain, so the pings behind them stay queued.
        enqueue(held_get_me(1, UNAPPLIED_OP));
        enqueue(held_get_me(2, UNAPPLIED_OP));
        settle().await;
        for request in 3..=OVER_BUDGET {
            enqueue(root_read(PING_CODE, request).into_generic());
        }
        await_replies(&bus, 1).await;
        {
            let replies = bus.client_replies.borrow();
            assert_eq!(
                replies.len(),
                1,
                "only the frame past the budget is answered"
            );
            assert_eq!(reply_request(&replies[0].1), OVER_BUDGET);
            assert_eq!(
                reply_status(&replies[0].1),
                IggyError::TransientNotAccepted.as_code()
            );
        }

        shard
            .plane
            .metadata()
            .applied_frontier()
            .advance(UNAPPLIED_OP);
        await_replies(&bus, 5).await;
        let replies = bus.client_replies.borrow();
        let served: Vec<u64> = replies[1..]
            .iter()
            .filter(|(_, frame)| reply_status(frame) == 0)
            .map(|(_, frame)| reply_request(frame))
            .collect();
        assert_eq!(served, [1, 2, 3, 4]);
    }

    /// `BIND_SESSION` runs on the drain, so the replicated frame behind it is
    /// served on the session it binds, not evicted for a missing session.
    #[compio::test]
    async fn given_a_bind_session_when_a_replicated_frame_follows_should_serve_it_bound() {
        const MISSING_STREAM: u32 = 404;
        let (bus, _shard, host) = root_host(ServerConfig::default());
        connect_root(host.sessions());
        let bind = BindSessionRequest {
            version_info: ClientVersionInfo {
                protocol_version: IGGY_PROTOCOL_VERSION,
                sdk_name: WireName::new("test-sdk").unwrap(),
                sdk_version: WireName::new("1.0.0").unwrap(),
            },
            identity: SessionIdentity {
                client_id: ROOT_CLIENT,
                session: ROOT_SESSION,
                metadata_watermark: ROOT_SESSION,
            },
            bind_secret: BindSecret::new(Box::new(ROOT_SECRET)),
        }
        .to_bytes();
        let mut bind = wire_request(Operation::NonReplicated, ROOT_CLIENT, 0, 1, &bind);
        bytemuck::checked::from_bytes_mut::<RequestHeader>(
            &mut bind.as_mut_slice()[..size_of::<RequestHeader>()],
        )
        .reserved[..4]
            .copy_from_slice(&BIND_SESSION_CODE.to_le_bytes());
        let store = StoreConsumerOffsetRequest {
            consumer: WireConsumer::consumer(WireIdentifier::Numeric(1)),
            stream_id: WireIdentifier::Numeric(MISSING_STREAM),
            topic_id: WireIdentifier::Numeric(1),
            partition_id: Some(0),
            offset: 0,
            ack: AckLevel::Quorum,
        }
        .to_bytes();
        let store = wire_request(
            Operation::StoreConsumerOffset,
            ROOT_CLIENT,
            ROOT_SESSION,
            2,
            &store,
        );

        host.on_client_request(ROOT_TRANSPORT, bind.into_generic());
        host.on_client_request(ROOT_TRANSPORT, store.into_generic());
        await_replies(&bus, 2).await;

        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 2);
        assert_eq!(reply_status(&replies[0].1), 0, "the bind must succeed");
        assert_eq!(
            frame_command(&replies[1].1),
            Command::Reply as u8,
            "a frame after the bind must not be evicted"
        );
        assert_eq!(
            reply_status(&replies[1].1),
            IggyError::StreamIdNotFound(Identifier::numeric(MISSING_STREAM).unwrap()).as_code()
        );
    }

    /// The metadata lane admits one metadata write of a connection at a time,
    /// and a read passes it under the cap.
    #[compio::test]
    async fn given_a_metadata_write_in_flight_when_another_admits_should_wait_until_the_first_drops()
     {
        let drain = Rc::new(ClientDrain::new(&ServerConfig::default()));
        let first = drain.admit(Admission::MetadataLane).await;
        let read = drain.admit(Admission::Cap);
        futures::pin_mut!(read);
        assert!(
            futures::poll!(read.as_mut()).is_ready(),
            "a read takes no lane"
        );
        let second = drain.admit(Admission::MetadataLane);
        futures::pin_mut!(second);
        assert!(futures::poll!(second.as_mut()).is_pending());
        drop(first);
        assert!(futures::poll!(second.as_mut()).is_ready());
    }

    /// A logout waits for the metadata lane while a write of its connection is
    /// in flight, so it cannot overtake that write in the metadata client
    /// table.
    #[compio::test]
    async fn given_a_metadata_write_in_flight_when_logout_arrives_should_wait_for_the_write() {
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;
        let create = CreateStreamRequest {
            name: WireName::new("stream").unwrap(),
            options: WireOptions::empty(),
        }
        .to_bytes();

        // The test shard has no journal, so the write never commits.
        host.on_client_request(
            ROOT_TRANSPORT,
            wire_request(
                Operation::CreateStream,
                ROOT_CLIENT,
                ROOT_SESSION,
                1,
                &create,
            )
            .into_generic(),
        );
        host.on_client_request(
            ROOT_TRANSPORT,
            wire_request(Operation::Logout, ROOT_CLIENT, ROOT_SESSION, 2, &[]).into_generic(),
        );
        settle().await;

        assert!(
            bus.client_replies.borrow().is_empty(),
            "the logout must wait for the write"
        );
        assert_eq!(
            host.sessions().borrow().get_session(ROOT_TRANSPORT),
            Some((ROOT_CLIENT, ROOT_SESSION)),
            "the logout must not unbind the connection under the write"
        );
    }

    /// A create that took the caller's last allowed token comes back as a
    /// same-id replay when its reply is lost. A deny at the token cap proves
    /// nothing about the create, so the client could never settle it. The
    /// replay must reach the dedup cache and get the committed refusal.
    #[compio::test]
    async fn given_committed_pat_create_at_token_cap_when_replayed_should_prove_the_commit() {
        const REQUEST: u64 = 1;
        const TOKEN_NAME: &str = "token";
        const TOKEN_CAP: u32 = 1;
        let (bus, shard, host) = root_host(ServerConfig::default());
        bind_root_session(&shard, host.sessions()).await;
        let metadata = shard.plane.metadata();
        metadata.set_max_tokens_per_user(TOKEN_CAP);
        let token = CreatePersonalAccessTokenRequest {
            user_id: DEFAULT_ROOT_USER_ID,
            name: WireName::new(TOKEN_NAME).unwrap(),
            expiry: 0,
            token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
        };
        let prepare = prepare_message(
            Operation::CreatePersonalAccessToken,
            ROOT_CLIENT,
            REQUEST,
            &token.to_bytes(),
        )
        .transmute_header(|old, header: &mut PrepareHeader| {
            *header = old;
            header.op = UNAPPLIED_OP;
        });
        let created = metadata::apply_committed_prepare(
            &*metadata.mux_stm,
            &metadata.client_table,
            true,
            |_| {},
            prepare,
        )
        .reply;
        assert_eq!(iggy_binary_protocol::result_code(created.body()), Some(0));
        let create = |request, name| {
            let body = WireCreatePersonalAccessTokenRequest {
                name: WireName::new(name).unwrap(),
                expiry: 0,
            }
            .to_bytes();
            wire_request(
                Operation::CreatePersonalAccessToken,
                ROOT_CLIENT,
                ROOT_SESSION,
                request,
                &body,
            )
            .into_generic()
        };

        host.on_client_request(ROOT_TRANSPORT, create(REQUEST, TOKEN_NAME));
        await_replies(&bus, 1).await;
        host.on_client_request(ROOT_TRANSPORT, create(REQUEST + 1, "other"));
        await_replies(&bus, 2).await;

        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 2, "both creates must be answered");
        let (client, reply) = &replies[0];
        assert_eq!(*client, ROOT_TRANSPORT);
        assert_eq!(
            reply_status(reply),
            0,
            "a deny at the token cap cannot prove that the create committed"
        );
        let (header, body) = reply.split_at(size_of::<ReplyHeader>());
        let header = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header).unwrap();
        assert!(header.has_committed_result());
        assert_eq!(
            (header.op, header.commit, header.request),
            (UNAPPLIED_OP, UNAPPLIED_OP, REQUEST)
        );
        assert_eq!(
            iggy_binary_protocol::result_code(body),
            Some(IggyError::PersonalAccessTokenAlreadyExists(String::new(), 0).as_code())
        );
        let (header, body) = replies[1].1.split_at(size_of::<ReplyHeader>());
        let header = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header).unwrap();
        assert!(!header.has_committed_result());
        assert_eq!(
            iggy_binary_protocol::result_code(body),
            Some(IggyError::PersonalAccessTokensLimitReached(0, 0).as_code()),
            "a new create at the cap must be denied"
        );
    }

    /// After a transient, the HTTP write path resends the PAT create it
    /// minted, hash included. When the first copy committed, the resend must
    /// get the cached success, so the handler returns the token it holds.
    #[compio::test]
    async fn given_committed_http_pat_create_when_resent_should_serve_the_held_token() {
        const REQUEST: u64 = 1;
        let (_bus, shard, _host) = root_host(ServerConfig::default());
        let body = WireCreatePersonalAccessTokenRequest {
            name: WireName::new("token").unwrap(),
            expiry: 0,
        }
        .to_bytes();
        let request = request_message(
            Operation::CreatePersonalAccessToken,
            ROOT_CLIENT,
            ROOT_SESSION,
            REQUEST,
            &body,
        );
        let (minted, raw_token) = crate::rewrite::http_chain(
            &shard,
            DEFAULT_ROOT_USER_ID,
            &configs::cluster::ClusterConfig::default(),
            request,
        )
        .unwrap();
        let raw_token = raw_token.expect("the HTTP rewrite mints the token");
        // The first copy commits, but its answer never reaches the handler.
        let metadata = shard.plane.metadata();
        let prepare = prepare_message(
            Operation::CreatePersonalAccessToken,
            ROOT_CLIENT,
            REQUEST,
            minted.body(),
        )
        .transmute_header(|old, header: &mut PrepareHeader| {
            *header = old;
            header.op = UNAPPLIED_OP;
        });
        let created = metadata::apply_committed_prepare(
            &*metadata.mux_stm,
            &metadata.client_table,
            true,
            |_| {},
            prepare,
        )
        .reply;
        assert_eq!(iggy_binary_protocol::result_code(created.body()), Some(0));

        let arrived_us = message_bus::MessageBus::monotonic_micros(&shard.bus);
        let resent = submit_client_request_on_owner(&shard, minted, arrived_us)
            .await
            .expect("the resend must be answered");
        let (header, result) = resent.as_slice().split_at(size_of::<ReplyHeader>());
        let header = bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(header).unwrap();
        assert!(header.has_committed_result());
        assert_eq!(
            iggy_binary_protocol::result_code(result),
            Some(0),
            "a resend of the committed frame must get its cached success"
        );
        assert_eq!(
            session_ops::verify_pat_credentials(&shard, &raw_token)
                .unwrap()
                .0,
            DEFAULT_ROOT_USER_ID,
            "the token the handler holds must log in"
        );
    }

    /// The two frames differ only in the operation byte. A declared one gets
    /// the retryable deny, and an undeclared one gets `InvalidCommand`,
    /// because no retry of that frame can succeed.
    #[compio::test]
    async fn overflowing_request_gets_transient_deny_unless_its_operation_is_undeclared() {
        const TRANSPORT: u128 = 99;
        assert!(
            !Operation::is_known_code(UNDECLARED_OPERATION),
            "test needs an operation byte this build does not declare"
        );
        for (operation, status) in [
            (
                Operation::NonReplicated as u8,
                IggyError::TransientNotAccepted.as_code(),
            ),
            (UNDECLARED_OPERATION, IggyError::InvalidCommand.as_code()),
        ] {
            let bus = SpyBus::default();
            let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
            let shard_handle = unset_shard_handle();
            *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
            let mut frame = non_replicated_request(TRANSPORT, PING_CODE);
            frame.as_mut_slice()[offset_of!(RequestHeader, operation)] = operation;

            deny_overflowing_client_request(
                &shard_handle,
                ClientOrigin::capture(&shard.bus, TRANSPORT),
                frame,
            );
            for _ in 0..500 {
                if !bus.client_replies.borrow().is_empty() {
                    break;
                }
                run_spawned_tasks().await;
            }

            let replies = bus.client_replies.borrow();
            assert_eq!(
                replies.len(),
                1,
                "operation {operation:#04x}: an over-queue request must be answered"
            );
            let (client, reply) = &replies[0];
            assert_eq!(*client, TRANSPORT);
            assert_eq!(frame_command(reply), Command::Reply as u8);
            assert_eq!(
                reply_status(reply),
                status,
                "operation {operation:#04x}: wrong deny status"
            );
            assert_eq!(
                reply[offset_of!(ReplyHeader, operation)],
                operation,
                "the deny must echo the request's own operation byte"
            );
        }
    }

    const HOME_TRANSPORT: u128 = 95;
    const HOME_CLIENT: u128 = 1;
    const HOME_SESSION: u64 = 1;

    /// Dispatch `request` on shard 1 from `HOME_TRANSPORT`, bound to a session
    /// of `HOME_CLIENT`, and wait for one reply. Shard 1 forwards a metadata
    /// write that passes the pre-consensus chain to `owner`, the inbox of the
    /// metadata owner shard 0.
    async fn dispatch_on_home_shard(
        bus: &SpyBus,
        owner: shard::TaggedSender,
        request: Message<RequestHeader>,
    ) {
        let sessions = Rc::new(RefCell::new(SessionManager::new()));
        let shard = home_shard(bus, owner, &sessions);
        let server_config = Arc::new(ServerConfig::default());

        handle_client_request(
            &shard,
            &sessions,
            &server_config,
            &ClientRequestQueues::default(),
            &Rc::new(ClientDrain::new(&server_config)),
            ClientOrigin::capture(&shard.bus, HOME_TRANSPORT),
            request.into_generic(),
            None,
        )
        .await;
        await_replies(bus, 1).await;
    }

    /// A home shard other than 0 forwards a metadata write to shard 0. A full
    /// inbox there drops the forward, so no verdict comes back. A silent drop
    /// left the client waiting for its whole read timeout.
    #[compio::test]
    async fn given_full_owner_inbox_when_metadata_write_is_forwarded_should_deny_transient_not_committed()
     {
        let bus = SpyBus::default();
        let (owner, _owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        owner
            .try_send(reply_lane_forward(HOME_TRANSPORT))
            .expect("owner inbox has one slot");
        let body = DeleteUserRequest {
            user_id: WireIdentifier::numeric(1),
        }
        .to_bytes();
        let request = wire_request(Operation::DeleteUser, HOME_CLIENT, HOME_SESSION, 1, &body);

        dispatch_on_home_shard(&bus, owner, request).await;

        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "a lost forward must still answer");
        let (client, reply) = &replies[0];
        assert_eq!(*client, HOME_TRANSPORT);
        assert_eq!(frame_command(reply), Command::Reply as u8);
        assert_eq!(
            reply_status(reply),
            IggyError::TransientNotCommitted.as_code(),
            "only a replay of the same request id is safe"
        );
    }

    /// Shard 1, relaying to shard 0 through `owner`, with `HOME_TRANSPORT`
    /// bound in `sessions` to a session of `HOME_CLIENT`.
    fn home_shard(
        bus: &SpyBus,
        owner: shard::TaggedSender,
        sessions: &RefCell<SessionManager>,
    ) -> Rc<TestShard> {
        const USER: u32 = 0;
        let mut shard = test_shard(bus, 0, 1, FIRST_BOOT);
        let (home, _, _) = shard_channel(1, 1, 1);
        shard.id = 1;
        shard.attach_senders(vec![owner, home]);
        let attachment = {
            let mut client_table = shard.plane.metadata().client_table.borrow_mut();
            client_table
                .commit_register(
                    HOME_CLIENT,
                    USER,
                    [0x5a; 32],
                    register_reply(HOME_CLIENT, HOME_SESSION),
                )
                .unwrap();
            client_table
                .attach_session(HOME_CLIENT, HOME_SESSION, USER)
                .unwrap()
        };
        sessions.borrow_mut().ensure_connection(
            HOME_TRANSPORT,
            "127.0.0.1:34567".parse().unwrap(),
            ClientTransportKind::Tcp,
            std::time::Instant::now(),
        );
        sessions
            .borrow_mut()
            .bind_authenticated_connection(
                HOME_TRANSPORT,
                HOME_CLIENT,
                HOME_SESSION,
                USER,
                attachment,
                HOME_SESSION,
                std::time::Instant::now(),
            )
            .unwrap();
        Rc::new(shard)
    }

    /// A host over [`home_shard`], so requests arrive the way a connection
    /// delivers its frames.
    fn home_host(
        bus: &SpyBus,
        owner: shard::TaggedSender,
    ) -> (
        Rc<TestShard>,
        ServerHost<SpyBus, PrepareJournal, IggySnapshot>,
    ) {
        let shard_handle = unset_shard_handle();
        let host = ServerHost::new(bus, &shard_handle, Arc::new(ServerConfig::default()));
        let shard = home_shard(bus, owner, host.sessions());
        *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
        (shard, host)
    }

    /// Run spawned tasks until the home shard hands shard 0 a metadata
    /// submit, and take it.
    async fn forwarded_metadata_submit(owner_inbox: &Receiver<ShardFrame>) -> MetadataSubmit {
        for _ in 0..500 {
            if let Ok(frame) = owner_inbox.try_recv() {
                let ShardFrame::Lifecycle(LifecycleFrame::MetadataSubmit(submit)) = frame else {
                    panic!("the home shard must hand shard 0 a metadata submit");
                };
                return submit;
            }
            run_spawned_tasks().await;
        }
        panic!("the home shard must hand shard 0 a metadata submit");
    }

    fn assert_no_reply_to(bus: &SpyBus, client: u128) {
        assert!(
            bus.client_replies
                .borrow()
                .iter()
                .all(|(target, _)| *target != client),
            "a reply for a replaced connection must not reach the connection that took its id"
        );
    }

    #[compio::test]
    #[allow(clippy::too_many_lines)]
    async fn given_victim_transport_id_in_wire_header_when_signing_in_writing_and_out_should_only_change_caller()
     {
        const CALLER: u128 = 97;
        const REGISTER_OP: u64 = 5;
        const WRITE_OP: u64 = 6;
        const PASSWORD: &str = "caller-password";
        let bus = SpyBus::default();
        let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let (shard, host) = home_host(&bus, owner);
        host.sessions().borrow_mut().ensure_connection(
            CALLER,
            "127.0.0.1:34568".parse().unwrap(),
            ClientTransportKind::Tcp,
            message_bus::MessageBus::monotonic_now(&bus),
        );
        let metadata = shard.plane.metadata();
        metadata
            .mux_stm
            .users()
            .ensure_root_user("iggy", &server_common::crypto::hash_password(PASSWORD));
        let login = LoginRegisterRequest {
            version_info: ClientVersionInfo {
                protocol_version: IGGY_PROTOCOL_VERSION,
                sdk_name: WireName::new("test-sdk").unwrap(),
                sdk_version: WireName::new("1.0.0").unwrap(),
            },
            bind_secret: BindSecret::new(Box::new(ROOT_SECRET)),
            username: WireName::new("iggy").unwrap(),
            password: PASSWORD.into(),
            client_context: None,
        }
        .to_bytes();
        host.on_client_request(
            CALLER,
            wire_request(Operation::Register, HOME_TRANSPORT, 0, 0, &login).into_generic(),
        );
        let MetadataSubmit::Register {
            vsr_client_id,
            user_id,
            registration,
            reply,
        } = forwarded_metadata_submit(&owner_inbox).await
        else {
            panic!("caller login must submit Register");
        };
        assert_eq!(vsr_client_id, HOME_TRANSPORT);
        metadata
            .client_table
            .borrow_mut()
            .commit_register(
                vsr_client_id,
                user_id,
                registration.bind_verifier,
                register_reply(vsr_client_id, REGISTER_OP),
            )
            .unwrap();
        metadata.applied_frontier().advance(REGISTER_OP);
        reply
            .try_send(Ok(metadata::BoundSession {
                epoch: REGISTER_OP,
                watermark: 0,
            }))
            .unwrap();
        let MetadataSubmit::BindSession {
            vsr_client_id,
            session,
            secret,
            reply,
        } = forwarded_metadata_submit(&owner_inbox).await
        else {
            panic!("caller login must bind the committed session");
        };
        let binding = metadata
            .client_table
            .borrow_mut()
            .bind_session(vsr_client_id, session, secret.expose_secret())
            .unwrap();
        reply.try_send(Ok(binding)).unwrap();
        await_replies(&bus, 1).await;
        assert_eq!(
            host.sessions().borrow().get_session(CALLER),
            Some((HOME_TRANSPORT, REGISTER_OP))
        );
        assert_eq!(
            host.sessions().borrow().get_session(HOME_TRANSPORT),
            Some((HOME_CLIENT, HOME_SESSION))
        );
        assert_eq!(
            host.sessions()
                .borrow_mut()
                .touch_connection(
                    HOME_TRANSPORT,
                    false,
                    message_bus::MessageBus::monotonic_now(&bus),
                    0
                )
                .unwrap()
                .metadata_watermark,
            HOME_SESSION
        );

        let body = CreateStreamRequest {
            name: WireName::new("caller-stream").unwrap(),
            options: WireOptions::empty(),
        }
        .to_bytes();
        host.on_client_request(
            CALLER,
            wire_request(
                Operation::CreateStream,
                HOME_TRANSPORT,
                HOME_SESSION,
                1,
                &body,
            )
            .into_generic(),
        );
        let MetadataSubmit::ClientRequest { request, reply } =
            forwarded_metadata_submit(&owner_inbox).await
        else {
            panic!("caller write must reach the metadata owner");
        };
        let request = request.try_into_typed::<RoutedRequestHeader>().unwrap();
        assert_eq!(request.header().session, REGISTER_OP);
        let prepare = prepare_message(Operation::CreateStream, HOME_TRANSPORT, 1, &body)
            .transmute_header(|mut header, prepare: &mut PrepareHeader| {
                header.op = WRITE_OP;
                header.session = REGISTER_OP;
                *prepare = header;
            });
        let committed =
            consensus::build_reply_message_with(prepare.header(), size_of::<u32>(), |body| {
                body.copy_from_slice(&0_u32.to_le_bytes());
            });
        reply.try_send(Some(committed.into_generic())).unwrap();
        await_replies(&bus, 2).await;
        assert_eq!(
            host.sessions()
                .borrow_mut()
                .touch_connection(
                    CALLER,
                    false,
                    message_bus::MessageBus::monotonic_now(&bus),
                    0
                )
                .unwrap()
                .metadata_watermark,
            WRITE_OP
        );
        assert_eq!(
            host.sessions()
                .borrow_mut()
                .touch_connection(
                    HOME_TRANSPORT,
                    false,
                    message_bus::MessageBus::monotonic_now(&bus),
                    0
                )
                .unwrap()
                .metadata_watermark,
            HOME_SESSION
        );

        host.on_client_request(
            CALLER,
            wire_request(Operation::Logout, HOME_TRANSPORT, HOME_SESSION, 2, &[]).into_generic(),
        );
        let MetadataSubmit::Logout {
            vsr_client_id,
            session,
            reply,
            ..
        } = forwarded_metadata_submit(&owner_inbox).await
        else {
            panic!("caller logout must reach the metadata owner");
        };
        assert_eq!((vsr_client_id, session), (HOME_TRANSPORT, REGISTER_OP));
        reply.try_send(Ok(WRITE_OP + 1)).unwrap();
        await_replies(&bus, 3).await;
        assert_eq!(host.sessions().borrow().get_session(CALLER), None);
        assert_eq!(
            host.sessions().borrow().get_session(HOME_TRANSPORT),
            Some((HOME_CLIENT, HOME_SESSION))
        );
        assert_eq!(
            host.sessions()
                .borrow_mut()
                .touch_connection(
                    HOME_TRANSPORT,
                    false,
                    message_bus::MessageBus::monotonic_now(&bus),
                    0
                )
                .unwrap()
                .metadata_watermark,
            HOME_SESSION
        );
        assert!(
            bus.client_replies
                .borrow()
                .iter()
                .all(|(client, _)| *client == CALLER)
        );
    }

    /// A metadata write that waits for the metadata lane belongs to the
    /// connection that sent it, so a connection that took the id during the
    /// wait must not get its reply.
    #[compio::test]
    async fn given_a_metadata_write_waiting_for_the_lane_when_the_connection_is_replaced_should_not_answer_the_new_one()
     {
        let bus = SpyBus::default();
        let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let (_shard, host) = home_host(&bus, owner);
        let body = DeleteUserRequest {
            user_id: WireIdentifier::numeric(1),
        }
        .to_bytes();
        for request in 1..=2 {
            let write = wire_request(
                Operation::DeleteUser,
                HOME_CLIENT,
                HOME_SESSION,
                request,
                &body,
            );
            host.on_client_request(HOME_TRANSPORT, write.into_generic());
        }
        let first = forwarded_metadata_submit(&owner_inbox).await;
        bus.reconnect_client(HOME_TRANSPORT);
        // No verdict: each write answers its own connection with a retryable deny.
        drop(first);
        let second = forwarded_metadata_submit(&owner_inbox).await;
        drop(second);
        settle().await;

        assert_no_reply_to(&bus, HOME_TRANSPORT);
    }

    #[compio::test]
    async fn given_a_metadata_write_waiting_for_the_lane_when_its_binding_expires_should_evict_it_unsubmitted()
     {
        const USER: u32 = 0;
        const EXPIRES_AT: u64 = 100;
        let bus = SpyBus::default();
        let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let (shard, host) = home_host(&bus, owner);
        let attachment = shard
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .attach_session(HOME_CLIENT, HOME_SESSION, USER)
            .expect("the home session is live");
        bus.realtime.set(Some(EXPIRES_AT - 1));
        host.sessions()
            .borrow_mut()
            .bind_authenticated_connection(
                HOME_TRANSPORT,
                HOME_CLIENT,
                HOME_SESSION,
                USER,
                attachment.expiring_at(EXPIRES_AT),
                HOME_SESSION,
                std::time::Instant::now(),
            )
            .expect("rebind with a credential deadline");
        let body = DeleteUserRequest {
            user_id: WireIdentifier::numeric(1),
        }
        .to_bytes();
        for request in 1..=2 {
            let write = wire_request(
                Operation::DeleteUser,
                HOME_CLIENT,
                HOME_SESSION,
                request,
                &body,
            );
            host.on_client_request(HOME_TRANSPORT, write.into_generic());
        }
        let first = forwarded_metadata_submit(&owner_inbox).await;

        bus.realtime.set(Some(EXPIRES_AT));
        drop(first);
        settle().await;

        assert!(
            owner_inbox.try_recv().is_err(),
            "a write that waited past the expiry must not be submitted"
        );
        let replies = bus.client_replies.borrow();
        let (client, frame) = replies.last().expect("the waiting write is answered");
        assert_eq!(*client, HOME_TRANSPORT);
        assert_eq!(frame_command(frame), Command::Eviction as u8);
        assert_eq!(eviction_reason_byte(frame), EvictionReason::NoSession as u8);
    }

    /// A login waits for shard 0 to commit its register. A connection that
    /// took the id during that wait must not get the login's reply.
    #[compio::test]
    async fn given_a_login_waiting_on_shard_zero_when_the_connection_is_replaced_should_not_answer_the_new_one()
     {
        const LOGIN_TRANSPORT: u128 = 96;
        const LOGIN_CLIENT: u128 = 0x77;
        const USERNAME: &str = "login-user";
        const PASSWORD: &str = "login-password";
        let bus = SpyBus::default();
        let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let (shard, host) = home_host(&bus, owner);
        let create = CreateUserRequest {
            username: WireName::new(USERNAME).unwrap(),
            password: server_common::crypto::hash_password(PASSWORD),
            status: UserStatus::Active.as_code(),
            permissions: None,
            options: WireOptions::empty(),
        };
        let created = shard
            .plane
            .metadata()
            .mux_stm
            .update(prepare_message(
                Operation::CreateUser,
                0,
                3,
                &create.to_bytes(),
            ))
            .unwrap();
        assert_eq!(created.code, 0);
        let login = LoginRegisterRequest {
            version_info: ClientVersionInfo {
                protocol_version: IGGY_PROTOCOL_VERSION,
                sdk_name: WireName::new("test-sdk").unwrap(),
                sdk_version: WireName::new("1.0.0").unwrap(),
            },
            bind_secret: BindSecret::new(Box::new([0x5a; 32])),
            username: WireName::new(USERNAME).unwrap(),
            password: PASSWORD.into(),
            client_context: None,
        }
        .to_bytes();
        host.on_client_request(
            LOGIN_TRANSPORT,
            wire_request(Operation::Register, LOGIN_CLIENT, 0, 0, &login).into_generic(),
        );
        let MetadataSubmit::Register { reply, .. } = forwarded_metadata_submit(&owner_inbox).await
        else {
            panic!("a login on shard 1 must hand its register to shard 0");
        };
        bus.reconnect_client(LOGIN_TRANSPORT);
        assert!(reply.try_send(Err(MetadataSubmitError::Canceled)).is_ok());
        settle().await;

        assert_no_reply_to(&bus, LOGIN_TRANSPORT);
    }

    /// A logout waits for shard 0 to commit it. A connection that took the
    /// id during that wait must not get the logout's reply.
    #[compio::test]
    async fn given_a_logout_waiting_on_shard_zero_when_the_connection_is_replaced_should_not_answer_the_new_one()
     {
        const LOGOUT_COMMIT: u64 = 2;
        let bus = SpyBus::default();
        let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let (_shard, host) = home_host(&bus, owner);
        host.on_client_request(
            HOME_TRANSPORT,
            wire_request(Operation::Logout, HOME_CLIENT, HOME_SESSION, 1, &[]).into_generic(),
        );
        let MetadataSubmit::Logout { reply, .. } = forwarded_metadata_submit(&owner_inbox).await
        else {
            panic!("a logout on shard 1 must hand itself to shard 0");
        };
        bus.reconnect_client(HOME_TRANSPORT);
        assert!(reply.try_send(Ok(LOGOUT_COMMIT)).is_ok());
        settle().await;

        assert_no_reply_to(&bus, HOME_TRANSPORT);
    }

    /// The group rewrite is the last step of the pre-consensus chain. A join
    /// whose body does not decode must be denied there, before the home
    /// shard forwards it to the metadata owner.
    #[compio::test]
    async fn given_malformed_join_when_dispatching_should_deny_invalid_command_before_consensus() {
        // Shorter than any join encoding, so the decoder fails on length.
        const TRUNCATED_BODY: &[u8] = &[0x01];
        let bus = SpyBus::default();
        let (owner, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
        let request = wire_request(
            Operation::JoinConsumerGroup,
            HOME_CLIENT,
            HOME_SESSION,
            1,
            TRUNCATED_BODY,
        );

        dispatch_on_home_shard(&bus, owner, request).await;

        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "a malformed join must be answered");
        let (client, reply) = &replies[0];
        assert_eq!(*client, HOME_TRANSPORT);
        assert_eq!(frame_command(reply), Command::Reply as u8);
        assert_eq!(reply_status(reply), IggyError::InvalidCommand.as_code());
        assert!(
            owner_inbox.try_recv().is_err(),
            "a denied join must never reach the metadata owner"
        );
    }

    /// The per-client queue entry goes with its last frame. The
    /// connection-lost hook cannot be its only owner: the dispatch task still
    /// delivers frames it had buffered when the socket closed, which re-create
    /// the entry after the hook ran, and `client_id` is monotonic - so an
    /// entry nothing frees again lives until process exit.
    #[test]
    fn draining_a_client_queue_frees_its_entry() {
        const CLIENT: u128 = 7;
        let queues: ClientRequestQueues = Rc::new(RefCell::new(AHashMap::new()));
        queues
            .borrow_mut()
            .entry(CLIENT)
            .or_default()
            .push_back(QueuedClientRequest::new(
                ClientOrigin::capture(&SpyBus::default(), CLIENT),
                non_replicated_request(CLIENT, PING_CODE),
            ));

        assert!(pop_next_client_request(&queues, CLIENT, |_| true).is_some());
        assert!(
            queues.borrow().is_empty(),
            "the entry must be freed as soon as it drains empty"
        );
        assert!(
            pop_next_client_request(&queues, CLIENT, |_| true).is_none(),
            "a drained client has nothing left to pop"
        );
    }
}
