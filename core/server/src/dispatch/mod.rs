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
pub mod import;
pub mod login_error;
pub mod metadata_changes;
pub mod migration;
pub mod node_racks;
pub mod partition;
mod partition_end;
pub mod reads;
mod segment_delete;
pub mod session_ops;
pub mod submit;
#[cfg(test)]
pub mod test_support;

pub use crate::dispatch::authz::ServedReadEffect;
pub use crate::dispatch::failure::ClientOrigin;
use crate::dispatch::failure::{
    FrameChannel, send_deny_reply, send_eviction, send_host_frame, send_pre_consensus_deny,
    send_unbound_deny_reply, send_undeclared_operation_deny,
};
use crate::dispatch::partition::{
    PartitionAdmission, PartitionRequester, dispatch_partition_request,
    handle_delete_segments_request, progress_keys,
};
use crate::dispatch::reads::handle_non_replicated_request;
use crate::dispatch::session_ops::{handle_login_register_request, handle_logout_request};
use crate::dispatch::submit::{committed_reply_commit, submit_client_request_on_owner};
use crate::reply_frame::build_raw_pat_reply;
use crate::rewrite::{RewriteDeny, tcp_chain};
use crate::session_manager::{ConnectionContext, SessionBinding, SessionManager};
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

/// The client request state of a shard: its sessions, the server config, and
/// the request queue of each client.
struct ClientDispatch<'a> {
    sessions: &'a Rc<RefCell<SessionManager>>,
    server_config: &'a Arc<ServerConfig>,
    queues: &'a ClientRequestQueues,
}

fn enqueue_client_request<B, MJ, S, SB>(
    bus: &B,
    shard_handle: &ShellShardHandle<B, MJ, S, SB>,
    ClientDispatch {
        sessions,
        server_config,
        queues,
    }: ClientDispatch<'_>,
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
                let _: Option<ClientRequestQueue> = queues.remove(&client_id);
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
    let _: Option<Rc<ClientDrain>> = active.borrow_mut().insert(client_id, Rc::clone(&drain));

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
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "every `Operation` other than the three named here takes its own command code, or `UNDECLARED_COMMAND_CODE` when it has none"
)]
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
        let _: Option<Rc<ClientDrain>> = self.active.borrow_mut().remove(&self.client_id);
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
    /// Moves the progress lane of an offset write to `lane`, which the write
    /// resolved after the drain took it: without a lane, because its target
    /// did not resolve there yet, or with the lane of metadata that changed
    /// meanwhile. `false` when another request of the connection holds `lane`:
    /// nothing orders the two then, and a second holder would free the lane
    /// of the first when it ends. Also `false` when an older frame of the
    /// connection still waits in the queue for `lane`, as `resolve` reads its
    /// lanes now: the write would pass it.
    pub(in crate::dispatch) fn claim_progress(
        &mut self,
        lane: ConsumerProgress,
        resolve: impl Fn(&Message<GenericHeader>) -> Option<ProgressKeys>,
    ) -> bool {
        if matches!(self.progress, Some(ProgressKeys::One(held)) if held == lane) {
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
                        resolve(&queued.message).is_some_and(|keys| keys.as_slice().contains(&lane))
                    })
            })
        {
            return false;
        }
        let mut progress = self.drain.progress.borrow_mut();
        if !progress.insert(lane) {
            return false;
        }
        // No wake: the drain runs this request inline and checks the lanes
        // again when it pops next.
        if let Some(stale) = self.progress.replace(ProgressKeys::One(lane)) {
            for key in stale.as_slice() {
                let _: bool = progress.remove(key);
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
                let _: bool = progress.remove(key);
            }
        }
        self.drain.wake();
    }
}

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
    let _: &(ClientRequestQueues, u128) =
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
                ClientDispatch {
                    sessions: &sessions,
                    server_config: &server_config,
                    queues: &queues,
                },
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
        let _: Option<ClientRequestQueue> = queues.remove(&client_id);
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
const fn non_replicated_code(header: &RoutedRequestHeader) -> u32 {
    u32::from_le_bytes(header.reserved)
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

async fn handle_client_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientDispatch {
        sessions,
        server_config,
        queues,
    }: ClientDispatch<'_>,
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

    let include_attachment = request.header().operation == Operation::NonReplicated;
    let context = touch_client_connection(shard, sessions, transport_client_id, include_attachment);
    let origin = origin.with_protocol_version(context.protocol_version);
    let origin = if iggy_binary_protocol::routes_by_epoch(context.protocol_version) {
        origin
    } else {
        origin.routing_by_view()
    };

    // Borrowed, not copied: the 256-byte header is only worth a by-value
    // snapshot where an arm rewrites it (`ReplicatedMetadata`) and still has
    // to echo the client's original fields on a deny.
    let header = request.header();
    let class = classify(header, context.bound.is_some());
    if removed_voter_refuses(shard, class, header, context.bound.is_some()) {
        send_deny_reply(shard, origin, header, IggyError::NotPrimary.as_code()).await;
        return;
    }
    match class {
        RequestClass::LegacyLogin => reject_legacy_login(shard, origin, header).await,
        RequestClass::UnauthenticatedRead => {
            deny_unauthenticated_read(shard, origin, header).await;
        }
        RequestClass::NonReplicatedRead => {
            let dispatch = ClientDispatch {
                sessions,
                server_config,
                queues,
            };
            serve_non_replicated_read(shard, dispatch, drain, origin, request, context, progress)
                .await;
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
        RequestClass::UnboundReplicated => evict_unbound_replicated(shard, origin, header).await,
        RequestClass::DeleteSegments => {
            delete_segments_off_drain(shard, sessions, drain, origin, context.bound, request).await;
        }
        RequestClass::Partition => {
            dispatch_client_partition_request(
                shard, sessions, drain, origin, &context, progress, request,
            )
            .await;
        }
        RequestClass::ReplicatedMetadata => {
            let bound = context.bound;
            submit_replicated_metadata(
                shard,
                sessions,
                server_config,
                drain,
                origin,
                bound,
                request,
            )
            .await;
        }
    }
}

/// Look up the connection of a client request in ONE `connections` walk,
/// and record it first when this is the first frame of its transport.
///
/// Any request is liveness proof, not just PING: an idle-but-active client
/// (e.g. an admin issuing reads between long sleeps) must not be evicted by
/// the heartbeat verifier. A genuinely dead connection sends nothing, so the
/// intended stale-client eviction still fires.
fn touch_client_connection<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    transport_client_id: u128,
    include_attachment: bool,
) -> ConnectionContext
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // Bound, not matched: a `match` on `borrow_mut()` would hold the guard
    // across the arm that borrows again.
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
    touched.unwrap_or_default()
}

/// Whether this replica, which the cluster roster names as a removed
/// metadata voter, refuses the request with `NotPrimary`: a replicated
/// metadata request, a `DeleteSegments`, or a bound non-replicated read other
/// than `PING`, `BIND_SESSION` and `GET_CLUSTER_METADATA`.
///
/// `DeleteSegments` resolves an offset from the partition primary before it
/// replicates a truncate, and the primary drops a query from a removed voter,
/// so without this refusal the client waits out that query's timeout instead
/// of being sent to a current voter at once.
fn removed_voter_refuses<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    class: RequestClass,
    header: &RoutedRequestHeader,
    bound: bool,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    (class == RequestClass::ReplicatedMetadata
        || class == RequestClass::DeleteSegments
        || (class == RequestClass::NonReplicatedRead
            && bound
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
}

/// Legacy (pre-register) login codes. The server authenticates only via
/// the Register handshake (`LOGIN_REGISTER` / `LOGIN_REGISTER_WITH_PAT`,
/// `Operation::Register`); the vsr SDK funnels both logins there and never
/// emits these. Reject them uniformly with a typed `MalformedLogin` (the
/// SDK maps it to `InvalidFormat`) before the session gate, so a legacy or
/// foreign client fails fast instead of getting the generic
/// `Unauthenticated` deny the pre-auth guard would send unbound, or the
/// silent empty-ok Reply the bound non-replicated path would send.
async fn reject_legacy_login<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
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

/// Deny a non-replicated read other than PING on an unbound transport.
async fn deny_unauthenticated_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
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
    send_unbound_deny_reply(shard, origin, header, IggyError::Unauthenticated.as_code()).await;
}

/// Serve a bound non-replicated read.
///
/// The auth-bypass guard is `classify`'s `UnauthenticatedRead` class:
/// `PING`, the liveness probe, is the only pre-auth code, on every
/// roster shape. `GET_CLUSTER_METADATA` describes the private replica
/// network and is not something an unauthenticated caller gets to
/// read; a client that dialed a backup no longer needs it to find the
/// leader, because the backup authenticates the login locally and
/// forwards only the consensus proposal
/// (`submit_register_local_or_forward`). Every other non-replicated
/// code MUST go through Register first, which binds the acting user
/// the per-op authz gates resolve.
async fn serve_non_replicated_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientDispatch {
        sessions,
        server_config,
        queues,
    }: ClientDispatch<'_>,
    drain: &Rc<ClientDrain>,
    origin: ClientOrigin,
    request: Message<RoutedRequestHeader>,
    context: ConnectionContext,
    progress: Option<InFlight>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    // `ClientDrain` says which frames stay on the drain.
    if matches!(
        non_replicated_code(request.header()),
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
    let _: Option<Waker> = drain.parked.take();
    if !completed {
        shard.bus.spawn(read);
    }
}

/// Replicated request on an unbound transport. Without this short-
/// circuit, the rewrite overwrites `header.client` with
/// `transport_client_id` and dispatches; the `request_preflight` then
/// rejects with `NoSession`/`Fenced` and the failure disappears
/// silently, wedging the SDK until the socket timeout. A typed
/// `Eviction(NoSession)` is right here, unlike the plain deny of
/// `UnauthenticatedRead`: a replicated request implies the client
/// believes it has a session, and that session is gone, so it must
/// register again. An empty status-0 Reply is not safe here, because
/// `SendMessages` is the one replicated operation without a result
/// section, and its decoder would read the empty body as a
/// successful send.
async fn evict_unbound_replicated<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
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

/// `DeleteSegments` is neither a partition nor a metadata consensus op: the
/// owning shard resolves the requested count to a concrete offset, then a
/// `TruncatePartition` is replicated through metadata (Option A). Each
/// replica's reconciler trims to the committed watermark. `classify`
/// names it ahead of the partition and metadata classes.
async fn delete_segments_off_drain<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    drain: &Rc<ClientDrain>,
    origin: ClientOrigin,
    bound: Option<(u128, u64)>,
    request: Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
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

/// Admit a partition-plane request and route it to its partition.
async fn dispatch_client_partition_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    drain: &Rc<ClientDrain>,
    origin: ClientOrigin,
    context: &ConnectionContext,
    progress: Option<InFlight>,
    request: Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    // `bound` is Some here: `classify` sends unbound transports to
    // `UnboundReplicated`.
    let (vsr_client_id, bound_session) = context.bound.unwrap_or((0, 0));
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
    let _: PartitionAdmission = dispatch_partition_request(
        shard,
        request,
        PartitionRequester {
            vsr_client_id,
            bound_session,
            origin,
            acting_user_id: context.user_id,
        },
        consumer_session,
        None,
        Some(in_flight),
    )
    .await;
}

/// Rewrite a replicated metadata request for consensus, and wait for its
/// commit off the drain.
async fn submit_replicated_metadata<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    server_config: &Arc<ServerConfig>,
    drain: &Rc<ClientDrain>,
    origin: ClientOrigin,
    bound: Option<(u128, u64)>,
    request: Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    // The one arm that needs the by-value copy: the rewrite below
    // stamps the consensus client / session / group over the header,
    // and a pre-consensus deny still has to echo what the client sent.
    let client_header = *request.header();
    let in_flight = drain.admit(Admission::MetadataLane).await;
    if !holds_binding(&shard.bus, sessions, transport_client_id, bound) {
        evict_lapsed_binding(shard, origin, transport_client_id).await;
        return;
    }
    let request = request.transmute_header(|header, new_header: &mut RoutedRequestHeader| {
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
            send_pre_consensus_deny(shard, origin, &client_header, &error, stage).await;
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
        answer_replicated_request(
            &task_shard,
            &task_sessions,
            origin,
            request,
            &client_header,
            request_header,
            raw_pat_token,
        )
        .await;
    });
}

/// Run consensus on the metadata owner (shard 0) for a replicated request,
/// and write its committed reply to the connection the request arrived on.
async fn answer_replicated_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    origin: ClientOrigin,
    request: Message<RoutedRequestHeader>,
    client_header: &RoutedRequestHeader,
    request_header: RoutedRequestHeader,
    raw_pat_token: Option<String>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let submitted = submit_client_request_on_owner(shard, request, origin.arrived_us()).await;
    let Some(reply) = submitted else {
        // No verdict came back, for example because the inbox of
        // shard 0 refused the forward. The outcome is unknown, so
        // only a replay of this request id is safe. A silent drop
        // leaves the client waiting for its whole read timeout.
        warn!(
            transport_client_id,
            operation = ?client_header.operation,
            "replicated request has no metadata verdict; client replays"
        );
        send_deny_reply(
            shard,
            origin,
            client_header,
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
            send_deny_reply(shard, origin, client_header, error.as_code()).await;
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
    let _: reads::FrontierWait = reads::await_metadata_read_frontier(shard, watermark).await?;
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
        SessionBinding {
            client_id: identity.client_id,
            session,
            user_id,
        },
        attachment,
        watermark,
        shard.bus.monotonic_now(),
    )?;
    Ok((user_id, session))
}

#[cfg(test)]
mod tests;
