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

//! Non-replicated read router and its per-code arms.
//!
//! Every `Operation::NonReplicated` request lands in
//! [`handle_non_replicated_request`] after the funnel's pre-auth gate; the
//! poll and consumer-offset arms live in `partition` (they read through the
//! shard mesh), everything else is served here from local shard state. The
//! catch-all arm delegates to the shared `responses` builder, which is
//! byte-shared with the HTTP read path -- authorization happens HERE (and in
//! the HTTP layer), never in the builder.

use crate::cluster_meta::ClusterRoster;
use crate::dispatch::authz::{
    ServedReadEffect, authorize_attached, authorize_default_read, authorize_partition_read,
    authorize_served_partition_read, authorize_uid,
};
use crate::dispatch::cluster::{ClusterReadRule, cluster_read_reply};
use crate::dispatch::complete_session_binding;
use crate::dispatch::failure::{
    ClientOrigin, FrameChannel, send_host_frame, send_non_replicated_bytes,
    send_non_replicated_deny, send_non_replicated_result,
};
use crate::dispatch::fetch::fetch_messages;
use crate::dispatch::import::{ReadEffect, import_partition};
use crate::dispatch::metadata_changes::metadata_changes_reply;
use crate::dispatch::migration::attest_migration_on_owner;
use crate::dispatch::partition::{
    handle_get_consumer_offset, handle_poll_messages, read_deferred_poll, refuse_view_routes,
    resolve_deferred_poll,
};
use crate::dispatch::partition_end::handle_get_partition_end;
use crate::namespace::{PrimaryLookup, resolve_partition_namespace};
use crate::reply_frame::{build_empty_reply, current_metadata_commit};
use crate::responses::{
    ReadCaller, ReadExtras, build_get_me_response, build_get_personal_access_tokens_response,
    build_non_replicated_response, connected_client_to_response,
};
use crate::session_manager::{ConnectionContext, FetchReadGuard, SessionManager};
use crate::shell::{ShellBus, ShellShard};
use crate::snapshot;
use crate::wire::request_body;
use bytes::Bytes;
use configs::server::ServerConfig;
use consensus::MetadataHandle;
use consensus::client_table::SessionAttachment;
use futures::future::{Abortable, Either, select};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::codes::{
    ATTEST_MIGRATION_CODE, BIND_SESSION_CODE, CANCEL_DEFERRED_REQUEST_CODE, DESCRIBE_OPTIONS_CODE,
    FETCH_MESSAGES_CODE, FETCH_MESSAGES_FROM_REPLICA_CODE, GET_CLIENT_CODE, GET_CLIENTS_CODE,
    GET_CLUSTER_IDENTITY_CODE, GET_CLUSTER_MEMBERS_CODE, GET_CLUSTER_METADATA_CODE,
    GET_CLUSTER_OPERATION_CODE, GET_CONSUMER_OFFSET_CODE, GET_IPC_KEY_CODE, GET_ME_CODE,
    GET_METADATA_CHANGES_CODE, GET_PARTITION_END_CODE, GET_PARTITION_EPOCH_ROUTE_CODE,
    GET_PARTITION_ROUTE_CODE, GET_PERSONAL_ACCESS_TOKENS_CODE, GET_SHADOW_PARTITION_CODE,
    GET_SNAPSHOT_FILE_CODE, GET_STATS_CODE, GET_STREAMS_CODE, GET_TOPICS_CODE,
    IMPORT_PARTITION_CODE, PING_CODE, POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE,
    SYNC_CONSUMER_GROUP_CODE,
};
use iggy_binary_protocol::dispatch::lookup_command;
use iggy_binary_protocol::requests::cluster::AttestMigrationRequest;
use iggy_binary_protocol::requests::consumer_groups::SyncConsumerGroupRequest;
use iggy_binary_protocol::requests::messages::{
    DeferredPollMessagesRequest, FetchMessagesRequest, GetPartitionRouteRequest,
    MIN_DEFERRED_POLL_REPLY_MARGIN_US,
};
use iggy_binary_protocol::requests::system::BindSessionRequest;
use iggy_binary_protocol::requests::system::get_client::GetClientRequest;
use iggy_binary_protocol::requests::system::get_snapshot::GetSnapshotRequest;
use iggy_binary_protocol::responses::clients::client_response::ConsumerGroupInfoResponse;
use iggy_binary_protocol::responses::clients::get_client::ClientDetailsResponse;
use iggy_binary_protocol::responses::clients::get_clients::GetClientsResponse;
use iggy_binary_protocol::responses::consumer_groups::SyncConsumerGroupResponse;
use iggy_binary_protocol::responses::messages::{
    PartitionEpochRouteResponse, PartitionRouteResponse,
};
use iggy_binary_protocol::responses::partitions::ShadowPartitionResponse;
use iggy_binary_protocol::responses::system::get_snapshot::GetSnapshotResponse;
use iggy_binary_protocol::responses::users::LoginRegisterResponse;
use iggy_binary_protocol::{HEADER_SIZE, RoutedRequestHeader, WireDecode, WireEncode};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{BINARY_OPERATION_TIMEOUT, IggyError, SnapshotCompression, SystemSnapshotType};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::BusMessage;
use message_bus::framing::MAX_MESSAGE_SIZE;
use metadata::AppliedFrontier;
use metadata::impls::metadata::StreamsFrontend;
use metadata::permissioner::Permissioner;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::{CommitGate, PARTITION_SUBMIT_TIMEOUT, PartitionReadReply};
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use tracing::{debug, warn};

/// Per-user PATs, resolved from this shard's session (like `get_me`) and read
/// out of the Users STM. Built here rather than in `build_non_replicated_response`
/// which has no session context.
async fn handle_get_personal_access_tokens<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let response = build_get_personal_access_tokens_response(shard, sessions, transport_client_id);
    send_non_replicated_bytes(
        shard,
        request,
        origin,
        response.to_bytes(),
        FrameChannel::Reply,
        "get_personal_access_tokens",
    )
    .await;
}

/// The requesting connection's own identity, sourced from this shard's
/// `SessionManager` (not `IggyMetadata`), so built here rather than in
/// `build_non_replicated_response`.
async fn handle_get_me<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let response = build_get_me_response(shard, sessions, transport_client_id);
    send_non_replicated_bytes(
        shard,
        request,
        origin,
        response.to_bytes(),
        FrameChannel::Reply,
        "get_me",
    )
    .await;
}

/// Commit broadcasts a held read waits out before it fails retryable.
///
/// Sized for a node merely behind on its commit walk, NOT for a view change --
/// detecting one costs `commit_busy_heartbeat_timeout` and escalating it another
/// `view_change_status_timeout`, and `recovery_barrier_deadline` budgets at
/// least 15s for the same event, so a read that waits out an election is a read
/// the caller should retry elsewhere.
const READ_FRONTIER_BROADCASTS: u32 = 6;

/// Commit broadcasts a partition request ahead of the applied frontier waits
/// out before it fails retryable. Fewer than a held read gets: the wait runs
/// on the drain of its connection, and the frames behind it wait with it.
const PARTITION_FRONTIER_BROADCASTS: u32 = 2;

/// Longest wait of a partition request for the applied frontier. The
/// heartbeat interval has no configured ceiling, and after the wait a write
/// still gets [`PARTITION_SUBMIT_TIMEOUT`] for its committed reply. Both must
/// end inside the operation deadline of the client. A refusal that comes
/// later finds a client that reported an unknown outcome for a write that
/// this node never submitted.
const PARTITION_FRONTIER_WAIT_MAX: Duration = Duration::from_secs(5);
const _: () = assert!(
    PARTITION_FRONTIER_WAIT_MAX.as_nanos() + PARTITION_SUBMIT_TIMEOUT.as_nanos()
        < BINARY_OPERATION_TIMEOUT.as_nanos()
);

/// How long a held metadata read may wait for this node's applied frontier,
/// sized from `[cluster] commit_busy_heartbeat_interval`: the thing the read is
/// short of is a commit broadcast, so the budget has to move with the
/// configured cadence rather than with the compile-time default that
/// `TimeoutManager::COMMIT_MESSAGE_TICKS` names (the runtime overrides it
/// through `set_commit_message_ticks`).
///
/// Minted once per process into the shared [`AppliedFrontier`], because a peer
/// shard's read gate has neither consensus nor the cluster config.
#[must_use]
pub const fn read_frontier_budget(config: &ServerConfig) -> Duration {
    commit_broadcasts(config, READ_FRONTIER_BROADCASTS)
}

/// How long a partition request ahead of this node's applied frontier may
/// wait for it. Sized and minted as [`read_frontier_budget`] is, up to
/// [`PARTITION_FRONTIER_WAIT_MAX`].
#[must_use]
pub fn partition_frontier_budget(config: &ServerConfig) -> Duration {
    commit_broadcasts(config, PARTITION_FRONTIER_BROADCASTS).min(PARTITION_FRONTIER_WAIT_MAX)
}

const fn commit_broadcasts(config: &ServerConfig, count: u32) -> Duration {
    config
        .cluster
        .commit_busy_heartbeat_interval
        .get_duration()
        // No config ceiling on the interval, so plain `*` can overflow.
        .saturating_mul(count)
}

/// Whether `code`'s answer comes from the metadata state machine, and so must
/// not be served below the caller's watermark.
///
/// The decision for both planes, consulted by every read path that CAN hold:
/// the binary spine's gated arms run it through [`authorize_and_hold_read`] and
/// the REST spine through `http::reads::gate_local_read`. The arms that never
/// consult it are exactly the codes named below, so this is the single list of
/// what is not gated:
///
/// - `Ping` is the pre-auth liveness probe and reads nothing.
/// - `DescribeOptions` decodes a static catalog.
/// - `GetClusterMetadata` answers from the configured roster plus the
///   consensus view, and sits on the SDK's leader-discovery path, where the
///   wait would be real.
/// - `GetClusterIdentity` answers from the configuration and the id of the
///   metadata change log, which never changes once the first operation set it.
/// - `PollMessages`, `PollMessagesDeferred`,
///   `FetchMessages` and `GetConsumerOffset` are partition-plane reads: their answer comes from a
///   partition group's own log, not the metadata STM, and holding them would
///   put metadata lag on the data path.
/// - `CancelDeferredRequest` reads nothing and gets no reply.
/// - `GetSnapshotFile` shells out to system tools off-thread; there is no
///   metadata answer to hold.
/// - A code this build does not know: its only outcome is `InvalidCommand`,
///   and parking a terminal error for the whole budget serves nobody.
///
/// A deny-list otherwise, so a read code added later is gated by default: the
/// failure mode of forgetting to name one here is a wait, while forgetting to
/// add it to an allow-list is a silent stale read.
pub const fn read_needs_metadata_frontier(code: u32) -> bool {
    !matches!(
        code,
        PING_CODE
            | DESCRIBE_OPTIONS_CODE
            | GET_CLUSTER_METADATA_CODE
            | GET_CLUSTER_IDENTITY_CODE
            | POLL_MESSAGES_CODE
            | POLL_MESSAGES_DEFERRED_CODE
            | FETCH_MESSAGES_CODE
            | FETCH_MESSAGES_FROM_REPLICA_CODE
            | CANCEL_DEFERRED_REQUEST_CODE
            | GET_CONSUMER_OFFSET_CODE
            | GET_PARTITION_END_CODE
            | GET_SNAPSHOT_FILE_CODE
            | GET_IPC_KEY_CODE
    ) && lookup_command(code).is_some()
}

/// Whether a frontier wait actually parked.
///
/// The caller's authorization resolved its scope off the pre-wait state
/// machine, and a wait that parked is one where that state machine moved, so
/// only the parked outcome forces the gate to run again.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FrontierWait {
    /// The frontier already covered the watermark: no await ran.
    Ready,
    /// The read parked, and the frontier caught up while it waited.
    CaughtUp,
}

/// The frontier never reached the watermark inside the budget. Each plane
/// renders it in its own error currency.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrontierUnreached;

/// The reads a node answers while its storage proof is pending: probes and the
/// diagnostics an operator needs on a node stuck in recovery, none of which
/// answers from metadata. Every other read may come from metadata older than
/// what this node acknowledged before a restart.
#[must_use]
const fn served_during_storage_recovery(code: u32) -> bool {
    matches!(
        code,
        PING_CODE
            | DESCRIBE_OPTIONS_CODE
            | CANCEL_DEFERRED_REQUEST_CODE
            | GET_CLUSTER_METADATA_CODE
    )
}

/// Hold a read until `frontier` covers `watermark`, or until `budget` expires.
///
/// Event-driven: the wait is woken by the commit that advances the frontier
/// (see [`AppliedFrontier::advance`]), so a read resumes on the commit it was
/// short of rather than on a poll that happens to land after it. The caller
/// supplies the budget as a future because the two read planes measure time
/// differently -- the shard bus timer, which is virtual under the simulator,
/// against `compio::time` on the HTTP listener.
///
/// Shared by both planes because one wait with two copies is one wait with a
/// drift vector, and split from its callers so the fast path, the park, the
/// wake and the expiry are all testable without a live shard.
///
/// A caller with nothing to read back has `watermark == 0`, which the first
/// comparison satisfies: one `Acquire` load, no registration, no await. Expiry
/// is loud and carries both numbers, so a frontier that stopped moving is
/// visible instead of showing up as latency.
pub async fn hold_for_frontier(
    frontier: &AppliedFrontier,
    watermark: u64,
    budget: impl Future<Output = ()>,
) -> Result<FrontierWait, FrontierUnreached> {
    if !frontier.storage_verified() {
        return Err(FrontierUnreached);
    }
    if frontier.get() >= watermark {
        return Ok(FrontierWait::Ready);
    }
    let reached = pin!(frontier.reached(watermark));
    let budget = pin!(budget);
    match select(reached, budget).await {
        Either::Left(((), _)) => Ok(FrontierWait::CaughtUp),
        // Reported by the caller, not here: a durably lagging node refuses
        // every held read of every client for as long as it lags, so this is
        // a counter plus a `debug!`, never a line per refusal.
        Either::Right(((), _)) => Err(FrontierUnreached),
    }
}

/// Hold a local metadata read until this node has applied everything the
/// connection was told committed.
///
/// A committed reply hands the client an op number; answering its next read
/// from a state machine below that op contradicts the frame the client is
/// holding. The lag is real on a node whose commit walk trails the client's
/// epoch -- a backup that forwarded the client's register binds a committed
/// session while its own `commit_journal` is still behind it (see
/// [`crate::dispatch::session_ops`]) -- so the gate is not about peer shards:
/// every shard of a node reads one shared frontier and gates identically.
///
/// Fast path is a single `Acquire` load and no await, which is what keeps an
/// uncontended read shared-nothing. A held read parks only its own task, which
/// counts against the in-flight cap of its connection
/// ([`ClientDrain`](crate::dispatch::ClientDrain)). A held `BIND_SESSION` parks
/// the drain of its connection instead, because every later frame waits for
/// the session it binds. No OTHER connection waits, and the budget bounds the
/// hold itself. Expiry fails loud and retryable rather than serving state the
/// client already saw replaced.
///
/// The wait ends on the commit that closes the gap, not on a poll: the budget
/// timer is the only timer armed, so a read that resumes costs one wake.
pub(super) async fn await_metadata_read_frontier<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    watermark: u64,
) -> Result<FrontierWait, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let frontier = shard.plane.metadata().applied_frontier();
    let budget = frontier.read_budget();
    hold_for_frontier(frontier, watermark, shard.bus.sleep(budget))
        .await
        // `TransientNotAccepted`, not `NotCommitted`: a read never entered a
        // pipeline, so it is safe to re-issue anywhere, and it is the code that
        // drives the SDK's roster walk rather than a replay against the same
        // durably lagging replica.
        .map_err(|FrontierUnreached| {
            shard.metrics().record_metadata_read_frontier_refusal();
            debug!(
                frontier = frontier.get(),
                watermark,
                ?budget,
                "metadata read frontier unreached inside the budget; failing the read retryable"
            );
            IggyError::TransientNotAccepted
        })
}

/// Authorize a metadata read, then hold it for this node's applied frontier.
///
/// Authorization first: a denial is terminal, and holding the read for the
/// whole budget before answering one buys nothing. Then again on a wait
/// that parked -- the rule resolves its scope and the caller's grants off the
/// state machine, and a park is exactly the case where both moved under it.
/// The session can also end during the park, so both passes check the
/// connection's attachment first.
async fn authorize_and_hold_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    attachment: Option<&SessionAttachment>,
    code: u32,
    watermark: u64,
    authorize: impl Fn() -> Result<(), IggyError>,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    authorize_attached(attachment, shard.bus.realtime_micros(), &authorize)?;
    if !read_needs_metadata_frontier(code) {
        return Ok(());
    }
    if await_metadata_read_frontier(shard, watermark).await? == FrontierWait::CaughtUp {
        authorize_attached(attachment, shard.bus.realtime_micros(), &authorize)?;
    }
    Ok(())
}

/// `reply_cap` is the largest reply frame a client accepts, see
/// [`deny_oversized_reply`]. Outside tests it is
/// [`MAX_RECORD_REPLY_SIZE`](iggy_binary_protocol::MAX_RECORD_REPLY_SIZE).
pub(in crate::dispatch) async fn handle_non_replicated_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    server_config: &Arc<ServerConfig>,
    origin: ClientOrigin,
    request: Message<RoutedRequestHeader>,
    // Session attachment, acting user, peer address and read-your-writes floor
    // for the read gates below, resolved by the funnel in the same connection
    // lookup as the heartbeat. `user_id` is `None` only on the pre-auth path
    // (PING), which serves ungated codes; the gated arms fail closed on it. An
    // unknown connection arrives with a floor of `0`: it was promised nothing,
    // so its reads wait for nothing.
    ConnectionContext {
        bound,
        attachment,
        user_id,
        address: client_address,
        metadata_watermark: watermark,
        protocol_version,
    }: ConnectionContext,
    reply_cap: usize,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let attachment = attachment.as_ref();
    // A client that reads on a connection bound before its last write saw
    // commit carries that commit in `minimum_metadata_op`, and the connection
    // floor alone would let the read miss it.
    let watermark = watermark.max(request.header().minimum_metadata_op);
    let code = u32::from_le_bytes(request.header().reserved);
    if !served_during_storage_recovery(code)
        && !shard.plane.metadata().applied_frontier().storage_verified()
    {
        send_non_replicated_deny(
            shard,
            &request,
            origin,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return;
    }
    let read = ClientRead {
        origin,
        request: &request,
        code,
        user_id,
    };
    match code {
        CANCEL_DEFERRED_REQUEST_CODE => {}
        PING_CODE => answer_ping(shard, origin, &request).await,
        GET_IPC_KEY_CODE => serve_ipc_key(shard, read, attachment, watermark).await,
        GET_ME_CODE => serve_get_me(shard, sessions, read, attachment, watermark).await,
        GET_PERSONAL_ACCESS_TOKENS_CODE => {
            serve_personal_access_tokens(shard, sessions, read, attachment, watermark).await;
        }
        GET_CLIENTS_CODE => serve_get_clients(shard, read, attachment, watermark, reply_cap).await,
        GET_CLIENT_CODE => serve_get_client(shard, read, attachment, watermark).await,
        GET_SNAPSHOT_FILE_CODE => {
            handle_get_snapshot(shard, server_config, origin, &request, user_id, attachment).await;
        }
        GET_METADATA_CHANGES_CODE => {
            serve_metadata_changes(shard, read, attachment, watermark).await;
        }
        BIND_SESSION_CODE | GET_PARTITION_ROUTE_CODE | GET_PARTITION_EPOCH_ROUTE_CODE => {
            serve_partition_context(shard, sessions, read, attachment, watermark).await;
        }
        POLL_MESSAGES_CODE
        | POLL_MESSAGES_DEFERRED_CODE
        | FETCH_MESSAGES_CODE
        | FETCH_MESSAGES_FROM_REPLICA_CODE => {
            serve_poll_or_fetch(shard, sessions, read, bound, attachment).await;
        }
        GET_CONSUMER_OFFSET_CODE => {
            handle_get_consumer_offset(shard, origin, &request, user_id, attachment).await;
        }
        GET_PARTITION_END_CODE => {
            handle_get_partition_end(shard, origin, &request, user_id, attachment).await;
        }
        SYNC_CONSUMER_GROUP_CODE => {
            serve_sync_consumer_group(shard, read, attachment, watermark).await;
        }
        ATTEST_MIGRATION_CODE => {
            serve_attest_migration(shard, read, attachment, watermark).await;
        }
        GET_SHADOW_PARTITION_CODE => {
            serve_shadow_partition(shard, read, attachment, watermark).await;
        }
        IMPORT_PARTITION_CODE => {
            serve_import_partition(
                shard, origin, request, user_id, attachment, watermark, reply_cap,
            )
            .await;
        }
        GET_CLUSTER_MEMBERS_CODE | GET_CLUSTER_OPERATION_CODE => {
            serve_cluster_read(
                shard,
                sessions,
                read,
                attachment,
                watermark,
                protocol_version,
                reply_cap,
            )
            .await;
        }
        _ => {
            serve_default_read(
                shard,
                sessions,
                read,
                attachment,
                watermark,
                ReadCaller {
                    ip: client_address.map(|address| address.ip()),
                    protocol_version,
                },
                reply_cap,
            )
            .await;
        }
    }
}

/// Answer a ping with an empty reply at the current metadata commit.
async fn answer_ping<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // No `record_heartbeat` here: the funnel records one for EVERY
    // frame before classification, so a ping is already covered.
    let commit = current_metadata_commit(shard);
    let reply = build_empty_reply(
        request.header(),
        request.header().client,
        request.header().session,
        commit,
    );
    send_host_frame(
        shard,
        origin,
        reply.into_generic().into_frozen(),
        FrameChannel::Reply,
        "ping_reply",
    )
    .await;
}

/// Serve the key of the shared memory link of this server, empty when the
/// link is off.
async fn serve_ipc_key<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientRead {
        origin,
        request,
        code,
        ..
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // No permissioner rule: the server moves only a TCP connection
    // that it holds, so the key gives a client nothing more.
    if let Err(error) = authorize_and_hold_read(shard, attachment, code, watermark, || Ok(())).await
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    let key = shard
        .bus
        .ipc_key()
        .map_or_else(String::new, |key| format!("{key}:{:032x}", origin.id));
    send_non_replicated_bytes(
        shard,
        request,
        origin,
        Bytes::from(key),
        FrameChannel::Reply,
        "ipc_key",
    )
    .await;
}

/// Serve the caller's own user.
async fn serve_get_me<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ClientRead {
        origin,
        request,
        code,
        ..
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // Self-scoped, so no permissioner rule -- but the consumer-group
    // list it carries is read off the streams STM, so it is gated like
    // any other metadata read.
    if let Err(error) = authorize_and_hold_read(shard, attachment, code, watermark, || Ok(())).await
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    handle_get_me(shard, sessions, origin, request).await;
}

/// Serve the personal access tokens of the caller.
async fn serve_personal_access_tokens<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ClientRead {
        origin,
        request,
        code,
        ..
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if let Err(error) = authorize_and_hold_read(shard, attachment, code, watermark, || Ok(())).await
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    handle_get_personal_access_tokens(shard, sessions, origin, request).await;
}

/// Serve the clients connected to every shard.
async fn serve_get_clients<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
    reply_cap: usize,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let authorize = || authorize_uid(shard, user_id, Permissioner::get_clients);
    if let Err(error) =
        authorize_and_hold_read(shard, attachment, code, watermark, &authorize).await
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    // Shared-nothing: each shard knows only its own connections, so
    // gather across all shards (scatter-gather over the mesh).
    let infos = shard.list_all_clients().await;
    if let Err(error) = authorize_attached(attachment, shard.bus.realtime_micros(), authorize) {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    let body = GetClientsResponse {
        clients: infos
            .iter()
            .map(|info| connected_client_to_response(shard, info))
            .collect(),
    }
    .to_bytes();
    if deny_oversized_reply(shard, request, origin, code, body.len(), reply_cap).await {
        return;
    }
    send_non_replicated_bytes(
        shard,
        request,
        origin,
        body,
        FrameChannel::Reply,
        "get_clients",
    )
    .await;
}

/// Serve one connected client and its consumer group memberships.
async fn serve_get_client<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let authorize = || authorize_uid(shard, user_id, Permissioner::get_client);
    if let Err(error) =
        authorize_and_hold_read(shard, attachment, code, watermark, &authorize).await
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    // No reverse map from the wire u32 id to a u128 transport id /
    // home shard (the u32 is just the seq tail), so gather all and
    // filter -- same fan-out as `get_clients`.
    let target = GetClientRequest::decode_from(request_body(request))
        .ok()
        .map(|req| req.client_id);
    let infos = shard.list_all_clients().await;
    if let Err(error) = authorize_attached(attachment, shard.bus.realtime_micros(), authorize) {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    #[expect(
        clippy::cast_possible_truncation,
        reason = "the wire client id is the low 32 bits of the sequence that ends the u128 \
                  transport id, so the cast drops the shard tag and the nonce on purpose"
    )]
    let found = target.and_then(|id| infos.iter().find(|info| info.client_id as u32 == id));
    // The SDK decodes an empty body as `None` (client not found).
    let bytes = found.map_or_else(Bytes::new, |info| {
        let consumer_groups = info.vsr_client_id.map_or_else(Vec::new, |vsr_client_id| {
            shard
                .plane
                .metadata()
                .mux_stm
                .streams()
                .consumer_group_memberships(vsr_client_id)
                .into_iter()
                .map(
                    |(stream_id, topic_id, group_id)| ConsumerGroupInfoResponse {
                        stream_id,
                        topic_id,
                        group_id,
                    },
                )
                .collect()
        });
        ClientDetailsResponse {
            client: connected_client_to_response(shard, info),
            consumer_groups,
        }
        .to_bytes()
    });
    send_non_replicated_bytes(
        shard,
        request,
        origin,
        bytes,
        FrameChannel::Reply,
        "get_client",
    )
    .await;
}

/// Serve a page of metadata changes.
async fn serve_metadata_changes<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let authorize = || authorize_uid(shard, user_id, Permissioner::get_metadata_changes);
    if let Err(error) =
        authorize_and_hold_read(shard, attachment, code, watermark, &authorize).await
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    // A current state page hops to shard 0, and the session can end
    // during the hop.
    let reply = metadata_changes_reply(shard, request_body(request), user_id)
        .await
        .and_then(|bytes| {
            authorize_attached(attachment, shard.bus.realtime_micros(), authorize).map(|()| bytes)
        });
    match reply {
        Ok(bytes) => {
            send_non_replicated_bytes(
                shard,
                request,
                origin,
                bytes,
                FrameChannel::Reply,
                "metadata_changes",
            )
            .await;
        }
        Err(error) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

/// Bind a session, or serve a partition route.
async fn serve_partition_context<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let result = if code == BIND_SESSION_CODE {
        bind_session(shard, sessions, origin, request).await
    } else {
        partition_route(shard, code, request, user_id, attachment, watermark).await
    };
    match result {
        Ok(bytes) => {
            send_non_replicated_bytes(
                shard,
                request,
                origin,
                bytes,
                FrameChannel::Reply,
                "partition_context",
            )
            .await;
        }
        Err(error) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

/// Serve a poll, a deferred poll or a fetch of a bound session.
async fn serve_poll_or_fetch<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    bound: Option<(u128, u64)>,
    session_attachment: Option<&SessionAttachment>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let consumer_client = bound
        .zip(session_attachment)
        .map(|((client_id, _), attachment)| (client_id, attachment))
        .ok_or(IggyError::Unauthenticated);
    match consumer_client {
        Ok((consumer_client_id, attachment)) => {
            if code != POLL_MESSAGES_CODE {
                handle_deferred_request(
                    shard,
                    sessions,
                    ClientRead {
                        origin,
                        request,
                        code,
                        user_id,
                    },
                    consumer_client_id,
                    attachment,
                )
                .await;
                return;
            }
            handle_poll_messages(
                shard,
                origin,
                request,
                user_id,
                consumer_client_id,
                attachment,
            )
            .await;
        }
        Err(error) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

/// Serve the consumer group assignment of the caller.
async fn serve_sync_consumer_group<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientRead {
        origin,
        request,
        code,
        ..
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // Self-scoped: serves the caller's own assignment keyed by the
    // header client id, so it carries no permissioner rule. The
    // assignment itself is metadata-STM state, hence the gate.
    if let Err(error) = authorize_and_hold_read(shard, attachment, code, watermark, || Ok(())).await
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    handle_sync_consumer_group(shard, origin, request).await;
}

/// Serve the cluster members or a cluster operation.
async fn serve_cluster_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
    protocol_version: u32,
    reply_cap: usize,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let rule: ClusterReadRule = if code == GET_CLUSTER_MEMBERS_CODE {
        Permissioner::get_cluster_members
    } else {
        Permissioner::get_cluster_operation
    };
    let authorize = || authorize_uid(shard, user_id, rule);
    if let Err(error) =
        authorize_and_hold_read(shard, attachment, code, watermark, &authorize).await
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    // The evidence hops to shard 0, and the session can end during the
    // hop.
    let roster = sessions.borrow().cluster_roster();
    let reply = cluster_read_reply(
        shard,
        &roster,
        code,
        rule,
        request_body(request),
        user_id,
        protocol_version,
    )
    .await
    .and_then(|bytes| {
        authorize_attached(attachment, shard.bus.realtime_micros(), authorize).map(|()| bytes)
    });
    match reply {
        Ok(bytes) => {
            if deny_oversized_reply(shard, request, origin, code, bytes.len(), reply_cap).await {
                return;
            }
            send_non_replicated_bytes(
                shard,
                request,
                origin,
                bytes,
                FrameChannel::Reply,
                "cluster_read",
            )
            .await;
        }
        Err(error) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

/// Attest the export decision this node applied, answered by this node and
/// never forwarded, so a verifier hears from each node it asks.
async fn serve_attest_migration<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let authorize = || authorize_uid(shard, user_id, Permissioner::manage_cluster);
    let reply = match authorize_and_hold_read(shard, attachment, code, watermark, &authorize).await
    {
        Ok(()) => match (
            user_id,
            AttestMigrationRequest::decode_from(request_body(request)),
        ) {
            (Some(user_id), Ok(attest)) => attest_migration_on_owner(shard, user_id, attest)
                .await
                .and_then(|attestation| {
                    authorize_attached(attachment, shard.bus.realtime_micros(), authorize)?;
                    Ok(attestation.to_bytes())
                }),
            (None, _) => Err(IggyError::Unauthenticated),
            (Some(_), Err(_)) => Err(IggyError::InvalidCommand),
        },
        Err(error) => Err(error),
    };
    match reply {
        Ok(bytes) => {
            send_non_replicated_bytes(
                shard,
                request,
                origin,
                bytes,
                FrameChannel::Reply,
                "attest_migration",
            )
            .await;
        }
        Err(error) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

/// Answer a `GetShadowPartition` request. Its answer waits for the copy of
/// the shadow partition on this node, see
/// [`crate::link_shadow::build_shadow_partition_response`].
async fn serve_shadow_partition<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let authorize = || authorize_default_read(shard, code, request_body(request), user_id);
    let reply = match authorize_and_hold_read(shard, attachment, code, watermark, &authorize).await
    {
        Ok(()) => crate::link_shadow::build_shadow_partition_response(
            shard,
            request_body(request),
            user_id,
        )
        .await
        .and_then(|(response, namespace)| {
            authorize_shadow_partition_reply(shard, attachment, &response, namespace, authorize)?;
            Ok(response.to_bytes())
        }),
        Err(error) => Err(error),
    };
    match reply {
        Ok(bytes) => {
            send_non_replicated_bytes(
                shard,
                request,
                origin,
                bytes,
                FrameChannel::Reply,
                "shadow_partition",
            )
            .await;
        }
        Err(error) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

/// Re-authorize a `GetShadowPartition` reply after the cross-shard
/// `PartitionRead::Uncommitted` hop: a grant revocation, session end, metadata
/// lease lapse, or partition replacement during the hop must deny the reply.
fn authorize_shadow_partition_reply<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    attachment: Option<&SessionAttachment>,
    response: &ShadowPartitionResponse,
    namespace: Option<IggyNamespace>,
    fallback_authorize: impl FnOnce() -> Result<(), IggyError>,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    match (response, namespace) {
        (
            ShadowPartitionResponse::Held { incarnation, .. }
            | ShadowPartitionResponse::Unsettled { incarnation, .. },
            Some(namespace),
        ) => authorize_served_partition_read(
            shard,
            attachment,
            namespace,
            *incarnation,
            ServedReadEffect::ReadOnly,
            Permissioner::poll_messages,
        ),
        _ => authorize_attached(attachment, shard.bus.realtime_micros(), fallback_authorize),
    }
}

/// Answer an `ImportPartition` request: root runs one step of a closed
/// migration import on the partition this node leads.
async fn serve_import_partition<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request: Message<RoutedRequestHeader>,
    user_id: Option<u32>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
    reply_cap: usize,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let header = *request.header();
    let authorize = || {
        (user_id == Some(DEFAULT_ROOT_USER_ID))
            .then_some(())
            .ok_or(IggyError::Unauthorized)
    };
    let result = match authorize_and_hold_read(
        shard,
        attachment,
        IMPORT_PARTITION_CODE,
        watermark,
        authorize,
    )
    .await
    {
        Ok(()) => import_partition(shard, request).await.and_then(|response| {
            authorize_attached(attachment, shard.bus.realtime_micros(), authorize)?;
            if !reply_frame_fits(response.encoded_size(), reply_cap) {
                return Err(IggyError::ReplyTooLarge);
            }
            Ok(response.to_bytes())
        }),
        Err(error) => Err(error),
    }
    .map_err(|error| error.as_code());
    send_non_replicated_result(
        shard,
        &header,
        origin,
        result,
        FrameChannel::Reply,
        "import_partition",
    )
    .await;
}

/// Serve a read that no other arm names.
async fn serve_default_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
    caller: ReadCaller,
    reply_cap: usize,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let roster = sessions.borrow().cluster_roster();
    if caller.ip.is_none() {
        debug!(
            transport_client_id,
            code,
            "no peer address recorded; advertised-address resolution degrades to the catch-all"
        );
    }
    handle_default_non_replicated(
        shard,
        ClientRead {
            origin,
            request,
            code,
            user_id,
        },
        attachment,
        watermark,
        &roster,
        caller,
        reply_cap,
    )
    .await;
}

enum DeferredRequest {
    Poll(DeferredPollMessagesRequest),
    Fetch(FetchMessagesRequest),
}

/// A non-replicated read of a client: the connection it arrived on, the
/// request and its command code, and the user it acts as.
struct ClientRead<'a> {
    origin: ClientOrigin,
    request: &'a Message<RoutedRequestHeader>,
    code: u32,
    user_id: Option<u32>,
}

async fn handle_deferred_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    ClientRead {
        origin,
        request,
        code,
        user_id,
    }: ClientRead<'_>,
    consumer_client_id: u128,
    attachment: &SessionAttachment,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let from_replica = code == FETCH_MESSAGES_FROM_REPLICA_CODE;
    let mut wire = match decode_deferred(code, request_body(request)) {
        Ok(wire) => wire,
        Err(error) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
            return;
        }
    };
    let (wait_us, wire_timeout_us) = match &mut wire {
        DeferredRequest::Poll(poll) => (&mut poll.wait_us, &mut poll.request_timeout_us),
        DeferredRequest::Fetch(fetch) => (&mut fetch.wait_us, &mut fetch.request_timeout_us),
    };
    let elapsed_us = shard
        .bus
        .monotonic_micros()
        .saturating_sub(origin.arrived_us());
    // A frame that waited in the drain gets only the time its client still waits for it, so a
    // request that its client gave up on stores nothing.
    let Some((remaining_wait_us, remaining_timeout_us)) =
        remaining_timers(*wait_us, *wire_timeout_us, elapsed_us)
    else {
        send_non_replicated_deny(
            shard,
            request,
            origin,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return;
    };
    *wait_us = remaining_wait_us;
    *wire_timeout_us = remaining_timeout_us;
    let timeout_us = remaining_timeout_us;
    let committing = match &wire {
        DeferredRequest::Poll(poll) => poll.poll.auto_commit,
        DeferredRequest::Fetch(fetch) => fetch.auto_commit,
    };
    let commit_gate = committing.then(CommitGate::default);
    serve_deferred_request(
        shard,
        sessions,
        (origin, request),
        (Duration::from_micros(timeout_us), commit_gate.clone()),
        async {
            let user_id = user_id.ok_or(IggyError::Unauthenticated)?;
            if !attachment.is_valid_at(shard.bus.realtime_micros()) {
                return Err(IggyError::StaleClient);
            }
            if !shard
                .plane
                .metadata()
                .applied_frontier()
                .partition_requests_allowed(shard.bus.monotonic_now())
                || request.header().minimum_metadata_op > current_metadata_commit(shard)
            {
                return Err(IggyError::TransientNotAccepted);
            }
            match wire {
                DeferredRequest::Poll(poll) => {
                    let (namespace, partition_id, mut resolved) = resolve_deferred_poll(
                        shard,
                        &poll,
                        request.header(),
                        (consumer_client_id, attachment.clone(), user_id),
                    )?;
                    refuse_view_routes(shard, origin, namespace)?;
                    resolved.commit_gate = commit_gate;
                    read_deferred_poll(
                        shard,
                        request,
                        (namespace, partition_id, resolved),
                        attachment,
                    )
                    .await
                    .map(|reply| (reply, Vec::new()))
                }
                DeferredRequest::Fetch(fetch) => {
                    Box::pin(fetch_messages(
                        shard,
                        sessions,
                        (origin, request),
                        (&fetch, commit_gate, from_replica),
                        (origin.id, consumer_client_id, attachment, user_id),
                    ))
                    .await
                }
            }
        },
    )
    .await;
}

/// The deferred request of `code` in `body`. A replica refuses a fetch that
/// [needs the primary](FetchMessagesRequest::needs_primary) as it refuses a
/// frame that does not decode: one of a consumer group, or one that stores
/// offsets or reads a stored one. Only the primary holds the stored offsets
/// and the ownership of a group.
fn decode_deferred(code: u32, body: &[u8]) -> Result<DeferredRequest, IggyError> {
    let request = match code {
        POLL_MESSAGES_DEFERRED_CODE => {
            DeferredPollMessagesRequest::decode_from(body).map(DeferredRequest::Poll)
        }
        _ => FetchMessagesRequest::decode_from(body).map(DeferredRequest::Fetch),
    }
    .map_err(|_| IggyError::InvalidCommand)?;
    match &request {
        DeferredRequest::Fetch(fetch)
            if code == FETCH_MESSAGES_FROM_REPLICA_CODE && fetch.needs_primary() =>
        {
            Err(IggyError::InvalidCommand)
        }
        DeferredRequest::Poll(_) | DeferredRequest::Fetch(_) => Ok(request),
    }
}

async fn serve_deferred_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    (origin, request): (ClientOrigin, &Message<RoutedRequestHeader>),
    (watchdog, commit_gate): (Duration, Option<CommitGate>),
    reply: impl Future<Output = Result<(BusMessage, Vec<FetchReadGuard>), IggyError>>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let (guard, cancellation) = match SessionManager::begin_deferred_request(
        sessions,
        origin.id,
        (request.header().request, commit_gate.clone()),
        watchdog,
        shard.bus.monotonic_now(),
    ) {
        Ok(active) => active,
        Err(error) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
            return;
        }
    };
    let response_queued = Cell::new(false);
    let outcome = {
        let operation = Abortable::new(
            async {
                // The session room of the reads stays held until the reply is written.
                let (mut reply, _held_reads) = reply.await?;
                let written = reply.track_write();
                // A watchdog expiry while the send waits for room drops the reply
                // unsent, so only a returned send counts as queued.
                send_host_frame(shard, origin, reply, FrameChannel::Reply, "deferred_reply").await;
                response_queued.set(true);
                written
                    .await
                    .map_err(|_| IggyError::ShardCommunicationError)
            },
            cancellation,
        );
        let operation = pin!(operation);
        let timeout = pin!(shard.bus.sleep(watchdog));
        match select(operation, timeout).await {
            Either::Left((Ok(result), _)) => Some(result),
            // A committing request that its client cancelled before any read
            // committed answers once, so the client knows nothing was stored.
            Either::Left((Err(_), _))
                if commit_gate.as_ref().is_some_and(CommitGate::is_cancelled) =>
            {
                Some(Err(IggyError::TransientNotAccepted))
            }
            Either::Left((Err(_), _)) => None,
            Either::Right(_) => Some(Err(IggyError::ShardCommunicationError)),
        }
    };
    if matches!(outcome, Some(Ok(()))) {
        guard.written(shard.bus.monotonic_now());
    }
    drop(guard);
    // A queued reply can still reach the peer after the write watchdog expires.
    if let Some(Err(error)) = outcome
        && !response_queued.get()
    {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
    }
}

/// The wait and the request timeout of a deferred request whose frame arrived
/// `elapsed_us` ago, or `None` once its timeout passed. The wait keeps the reply
/// margin before the shortened timeout.
const fn remaining_timers(wait_us: u64, timeout_us: u64, elapsed_us: u64) -> Option<(u64, u64)> {
    match timeout_us.checked_sub(elapsed_us) {
        Some(remaining) if remaining > 0 => {
            let wait_us = wait_us.saturating_sub(elapsed_us);
            let room = remaining.saturating_sub(MIN_DEFERRED_POLL_REPLY_MARGIN_US);
            let wait = if wait_us < room { wait_us } else { room };
            Some((wait, remaining))
        }
        _ => None,
    }
}

async fn bind_session<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    sessions: &Rc<RefCell<SessionManager>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
) -> Result<Bytes, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let (version_info, _) = iggy_binary_protocol::ClientVersionInfo::decode(request_body(request))
        .map_err(|_| IggyError::InvalidCommand)?;
    if !iggy_binary_protocol::is_protocol_compatible(version_info.protocol_version) {
        return Err(IggyError::IncompatibleProtocolVersion(
            version_info.protocol_version,
            iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN,
            iggy_binary_protocol::IGGY_PROTOCOL_VERSION,
        ));
    }
    let wire = BindSessionRequest::decode_from(request_body(request))
        .map_err(|_| IggyError::InvalidCommand)?;
    let (user_id, session) = complete_session_binding(
        shard,
        sessions,
        transport_client_id,
        wire.identity,
        wire.bind_secret,
    )
    .await?;
    sessions
        .borrow_mut()
        .record_protocol_version(transport_client_id, version_info.protocol_version);
    Ok(LoginRegisterResponse {
        user_id,
        session,
        server_protocol_version: iggy_binary_protocol::IGGY_PROTOCOL_VERSION,
        server_version: iggy_binary_protocol::WireName::new(env!("CARGO_PKG_VERSION"))
            .map_err(|_| IggyError::InvalidConfiguration)?,
    }
    .to_bytes())
}

/// One replica's route to a partition: the incarnation and partition count
/// from metadata at or above `watermark`, and this replica's epoch and view of
/// the partition group with the primary of that view. `GetPartitionRoute`
/// carries no epoch, so it refuses a partition whose voter set moved or is
/// moving: its view could name the primary of the sealed source.
///
/// Any bound replica answers, so a client finds the primary without knowing
/// one. Send or poll permission on the topic is enough, because every
/// partition request needs one of them. The applied op is read before any
/// state, so the state behind the route reflects at least the op it reports:
/// a route never pairs a new incarnation with an op older than its creation.
async fn partition_route<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    route_code: u32,
    request: &Message<RoutedRequestHeader>,
    acting_user_id: Option<u32>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
) -> Result<Bytes, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let wire = GetPartitionRouteRequest::decode_from(request_body(request))
        .map_err(|_| IggyError::InvalidCommand)?;
    let authorize = || {
        authorize_partition_read(
            shard,
            &wire.stream_id,
            &wire.topic_id,
            acting_user_id,
            ReadEffect::Route,
            |permissioner, user_id, stream_id, topic_id| {
                permissioner
                    .append_messages(user_id, stream_id, topic_id)
                    .or_else(|_| permissioner.poll_messages(user_id, stream_id, topic_id))
            },
        )
        .map_or(Ok(()), |code| Err(IggyError::from_code(code)))
    };
    authorize_and_hold_read(shard, attachment, route_code, watermark, &authorize).await?;
    let metadata_op = shard.plane.metadata().applied_frontier().get();
    let namespace = resolve_partition_namespace(
        shard,
        &wire.stream_id,
        &wire.topic_id,
        Some(wire.partition_id),
    )?;
    let committed = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .partition_route(namespace)
        .ok_or(IggyError::TransientNotAccepted)?;
    if route_code == GET_PARTITION_ROUTE_CODE && committed.requires_epoch_routes {
        return Err(IggyError::EpochRoutesRequired);
    }
    let incarnation = committed.incarnation;
    let partitions_count =
        u32::try_from(committed.partitions_count).map_err(|_| IggyError::TransientNotAccepted)?;
    let Some(PartitionReadReply::Primary {
        configuration_epoch,
        view,
        primary,
    }) = crate::namespace::partition_primary(shard, namespace, PrimaryLookup::Hold).await
    else {
        return Err(IggyError::TransientNotAccepted);
    };
    authorize_served_partition_read(
        shard,
        attachment,
        namespace,
        incarnation,
        ServedReadEffect::ReadOnly,
        |permissioner, user_id, stream_id, topic_id| {
            permissioner
                .append_messages(user_id, stream_id, topic_id)
                .or_else(|_| permissioner.poll_messages(user_id, stream_id, topic_id))
        },
    )?;
    let current = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .partition_route(namespace)
        .filter(|current| current.incarnation == incarnation)
        .ok_or(IggyError::TransientNotAccepted)?;
    if route_code == GET_PARTITION_ROUTE_CODE && current.requires_epoch_routes {
        return Err(IggyError::EpochRoutesRequired);
    }
    if route_code == GET_PARTITION_ROUTE_CODE {
        return Ok(PartitionRouteResponse {
            incarnation,
            metadata_op,
            view,
            partitions_count,
            primary_replica: primary,
        }
        .to_bytes());
    }
    Ok(PartitionEpochRouteResponse {
        incarnation,
        configuration_epoch,
        metadata_op,
        view,
        partitions_count,
        primary_replica: primary,
    }
    .to_bytes())
}

async fn handle_default_non_replicated<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    ClientRead {
        origin,
        code,
        request,
        user_id,
    }: ClientRead<'_>,
    attachment: Option<&SessionAttachment>,
    watermark: u64,
    roster: &ClusterRoster,
    caller: ReadCaller,
    reply_cap: usize,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    // Gate by command code before the shared builder runs. The builder checks
    // no grant itself, except that the stream and topic lists return only what
    // the caller may read (it is byte-shared with the HTTP read path, which
    // gates separately); a denial replies status!=0 with an empty body. The
    // read-your-writes hold sits INSIDE the same call, behind that denial: an
    // unauthorized read must fail now, not after the whole poll budget.
    let authorize = || authorize_default_read(shard, code, request_body(request), user_id);
    if let Err(error) =
        authorize_and_hold_read(shard, attachment, code, watermark, &authorize).await
    {
        // Same line as the builder-`Err` branch below: `send_non_replicated_deny`
        // logs only on send FAILURE, so a refusal that reaches the client would
        // otherwise leave nothing server-side - including the refusal this gate
        // now issues for every armless or unknown non-replicated code.
        // The frontier wait reaches here through the same `Err` and has
        // already counted and logged itself, so it stays at `debug!`: a durably
        // lagging node refuses every held read of every client for as long as
        // it lags, and warning here would be a line per refusal.
        if matches!(error, IggyError::TransientNotAccepted) {
            debug!(
                transport_client_id,
                code, "denying non-replicated VSR request; read frontier unreached"
            );
        } else {
            warn!(
                transport_client_id,
                code,
                error = %error,
                "denying non-replicated VSR request"
            );
        }
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    // Stats and off-shard cluster metadata are the default reads with an async
    // input (connected-client gather or shard 0's discovery observations). Run
    // them here so the shared builder stays sync, and gate again after, because
    // the session can end during the wait.
    let (clients_count, discovery, gate) = if code == GET_STATS_CODE {
        let clients_count = shard.count_all_clients().await;
        (
            u32::try_from(clients_count).unwrap_or(u32::MAX),
            None,
            authorize_attached(attachment, shard.bus.realtime_micros(), authorize),
        )
    } else if code == GET_CLUSTER_METADATA_CODE && shard.id != 0 {
        let discovery = cluster_discovery_from_owner(shard).await;
        (
            0,
            discovery,
            authorize_attached(attachment, shard.bus.realtime_micros(), authorize),
        )
    } else {
        (0, None, Ok(()))
    };
    match gate.and_then(|()| {
        let response = build_non_replicated_response(
            shard,
            code,
            request_body(request),
            user_id,
            roster,
            caller,
            ReadExtras {
                clients_count,
                discovery: discovery.as_ref(),
            },
        )?;
        // A list is projected with the grants of whoever holds the caller's id
        // now, and shard 0 can delete the caller and reuse its id meanwhile.
        if matches!(code, GET_STREAMS_CODE | GET_TOPICS_CODE) {
            authorize_attached(attachment, shard.bus.realtime_micros(), || Ok(()))?;
        }
        Ok(response)
    }) {
        Ok(response) => {
            if deny_oversized_reply(shard, request, origin, code, response.body_len(), reply_cap)
                .await
            {
                return;
            }
            let commit = current_metadata_commit(shard);
            let reply = response.into_reply(
                request.header(),
                request.header().client,
                request.header().session,
                commit,
            );
            send_host_frame(
                shard,
                origin,
                reply.into_generic().into_frozen(),
                FrameChannel::Reply,
                "non_replicated_reply",
            )
            .await;
        }
        Err(error) => {
            // Surface the builder's typed error (unsupported op, undecodable
            // body, or a not-found parity read), or the gate's refusal after
            // the stats gather, on the same deny channel the authz gate uses;
            // a silent drop would wedge the client until its read timeout.
            warn!(
                transport_client_id,
                code,
                error = %error,
                "denying non-replicated VSR request"
            );
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

/// Ask shard 0 for its metadata consensus state and peer observations so
/// non-zero shards report the same discovery statuses as shard 0.
async fn cluster_discovery_from_owner<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
) -> Option<shard::ClusterDiscovery>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let (reply, receiver) = shard::channel(1);
    shard.forward_metadata_submit(shard::MetadataSubmit::ClusterDiscovery { reply });
    let outcome = pin!(receiver.recv());
    let deadline = pin!(
        shard
            .bus
            .sleep(shard.plane.metadata().applied_frontier().read_budget())
    );
    match select(outcome, deadline).await {
        Either::Left((Ok(discovery), _)) => Some(discovery),
        Either::Left((Err(_), _)) | Either::Right(_) => None,
    }
}

/// Sends `ReplyTooLarge` in place of a reply whose frame passes `reply_cap`
/// and returns `true`. The QUIC and WebSocket links of the Rust SDK refuse a
/// frame above [`MAX_RECORD_REPLY_SIZE`](iggy_binary_protocol::MAX_RECORD_REPLY_SIZE)
/// by default and drop the connection, so the typed error keeps the link of
/// every client.
///
/// Only `GetClients` and the reads of `build_non_replicated_response` pass
/// this check. `GetSnapshot` checks a cap of its own, and `GetMetadataChanges`
/// pages under a budget of its own. HTTP replies do not pass this check,
/// because HTTP has no such cap.
async fn deny_oversized_reply<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: &Message<RoutedRequestHeader>,
    origin: ClientOrigin,
    code: u32,
    body_len: usize,
    reply_cap: usize,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if reply_frame_fits(body_len, reply_cap) {
        return false;
    }
    warn!(
        transport_client_id = origin.id,
        code,
        frame_size = HEADER_SIZE.saturating_add(body_len),
        max = reply_cap,
        "reply exceeds the client reply limit; refusing to send"
    );
    send_non_replicated_deny(shard, request, origin, IggyError::ReplyTooLarge.as_code()).await;
    true
}

const fn reply_frame_fits(body_len: usize, cap: usize) -> bool {
    HEADER_SIZE.saturating_add(body_len) <= cap
}

/// Serve `GET_SNAPSHOT_FILE`: gate on the snapshot rule (`manage_servers`,
/// since the archive dumps server logs and host diagnostics), then await the
/// off-thread collection (see `snapshot::collect`), gate again, and reply
/// with the raw ZIP bytes.
async fn handle_get_snapshot<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    server_config: &Arc<ServerConfig>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
    user_id: Option<u32>,
    attachment: Option<&SessionAttachment>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let authorize = || {
        authorize_attached(attachment, shard.bus.realtime_micros(), || {
            authorize_uid(shard, user_id, Permissioner::get_snapshot)
        })
    };
    if let Err(error) = authorize() {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    let result = match decode_get_snapshot(request_body(request)) {
        Ok((compression, snapshot_types)) => {
            snapshot::collect(Arc::clone(server_config), compression, snapshot_types)
                .await
                .and_then(|archive| authorize().map(|()| archive))
        }
        Err(error) => Err(error),
    };
    match result {
        Ok(archive) => {
            // The reply frames as `[256-byte header][archive]`. The client's
            // `message_bus::read_message` rejects any frame past `MAX_MESSAGE_SIZE`
            // (64 MiB) by tearing the connection down untyped, and a frame past
            // `u32::MAX` would panic `build_reply_with_body`. The archive is the
            // only unbounded non-replicated body, so refuse an oversized one with a
            // typed error the SDK decodes. The HTTP path streams via `Body` (not
            // this framing), so it stays uncapped.
            let frame_size = HEADER_SIZE + archive.len();
            if frame_size > MAX_MESSAGE_SIZE {
                warn!(
                    transport_client_id,
                    frame_size,
                    max = MAX_MESSAGE_SIZE,
                    "snapshot archive exceeds the client frame limit; refusing to send"
                );
                send_non_replicated_deny(
                    shard,
                    request,
                    origin,
                    IggyError::SnapshotFileCompletionFailed.as_code(),
                )
                .await;
                return;
            }
            send_non_replicated_bytes(
                shard,
                request,
                origin,
                GetSnapshotResponse { data: archive }.to_bytes(),
                FrameChannel::Reply,
                "get_snapshot",
            )
            .await;
        }
        Err(error) => {
            warn!(transport_client_id, error = %error, "denying snapshot request");
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

fn decode_get_snapshot(
    body: &[u8],
) -> Result<(SnapshotCompression, Vec<SystemSnapshotType>), IggyError> {
    let request = GetSnapshotRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let compression = SnapshotCompression::from_code(request.compression)?;
    let snapshot_types = request
        .snapshot_types
        .iter()
        .map(|&code| SystemSnapshotType::from_code(code))
        .collect::<Result<Vec<_>, _>>()?;
    Ok((compression, snapshot_types))
}

/// Serve `SyncConsumerGroup`: return the requesting member's current partition
/// assignment + group generation so the client can select partitions locally.
/// The member is keyed by the connection's bound VSR client id
/// (`header().client`). An empty body decodes as "no assignment" on the SDK.
async fn handle_sync_consumer_group<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let body = match SyncConsumerGroupRequest::decode_from(request_body(request)) {
        Ok(wire) => shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .consumer_group_member_assignment(
                &wire.stream_id,
                &wire.topic_id,
                &wire.group_id,
                request.header().client,
            )
            .map_or_else(Bytes::new, |(generation, partitions)| {
                SyncConsumerGroupResponse {
                    generation,
                    partitions,
                }
                .to_bytes()
            }),
        Err(error) => {
            warn!(
                transport_client_id,
                error = %error,
                "sync_consumer_group request rejected; replying empty"
            );
            Bytes::new()
        }
    };
    send_non_replicated_bytes(
        shard,
        request,
        origin,
        body,
        FrameChannel::Reply,
        "sync_consumer_group",
    )
    .await;
}

#[cfg(test)]
mod tests {
    use super::{
        FrontierUnreached, FrontierWait, MIN_DEFERRED_POLL_REPLY_MARGIN_US,
        PARTITION_FRONTIER_WAIT_MAX, authorize_shadow_partition_reply, hold_for_frontier,
        partition_frontier_budget, read_frontier_budget, read_needs_metadata_frontier,
        remaining_timers, reply_frame_fits,
    };
    use crate::dispatch::test_support::{
        FIRST_BOOT, LINKED_TOPIC, SpyBus, apply_metadata_op, attach_root_session,
        create_link_group_topics, create_reader_request, register_reply, test_shard,
    };
    use configs::server::ServerConfig;
    use consensus::MetadataHandle;
    use iggy_binary_protocol::HEADER_SIZE;
    use iggy_binary_protocol::codes::{
        CANCEL_DEFERRED_REQUEST_CODE, DESCRIBE_OPTIONS_CODE, FETCH_MESSAGES_CODE,
        FETCH_MESSAGES_FROM_REPLICA_CODE, GET_CLUSTER_IDENTITY_CODE, GET_CLUSTER_METADATA_CODE,
        GET_CONSUMER_OFFSET_CODE, GET_IPC_KEY_CODE, GET_ME_CODE, GET_SNAPSHOT_FILE_CODE,
        GET_STREAM_CODE, PING_CODE, POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE,
        SYNC_CONSUMER_GROUP_CODE,
    };
    use iggy_binary_protocol::requests::users::UpdatePermissionsRequest;
    use iggy_binary_protocol::responses::partitions::ShadowPartitionResponse;
    use iggy_binary_protocol::{Operation, WireEncode, WireIdentifier};
    use iggy_common::{IggyDuration, IggyError};
    use metadata::AppliedFrontier;
    use metadata::impls::metadata::StreamsFrontend;
    use server_common::sharding::IggyNamespace;
    use std::future::pending;
    use std::rc::Rc;
    use std::sync::Arc;
    use std::time::Duration;

    /// The budget has to move with the CONFIGURED commit cadence, not with the
    /// compile-time default: `[cluster] commit_busy_heartbeat_interval` is what
    /// sizes the timer the read is waiting on, and a cluster that widens it to
    /// 2s would otherwise get a budget of one and a half broadcasts and refuse
    /// reads on a backup that is merely a commit behind.
    ///
    /// The default arm also pins the fallback the simulator and the unit
    /// fixtures run on, so the two cannot drift apart silently.
    #[test]
    fn given_a_configured_commit_cadence_when_sizing_the_budget_should_scale_with_it() {
        let mut config = ServerConfig::default();
        assert_eq!(
            read_frontier_budget(&config),
            AppliedFrontier::DEFAULT_READ_BUDGET,
            "the config default must agree with the frontier's built-in fallback"
        );
        assert_eq!(
            partition_frontier_budget(&config),
            AppliedFrontier::DEFAULT_PARTITION_REQUEST_BUDGET,
            "the config default must agree with the frontier's built-in fallback"
        );

        config.cluster.commit_busy_heartbeat_interval = IggyDuration::from(Duration::from_secs(2));
        assert_eq!(
            read_frontier_budget(&config),
            Duration::from_secs(12),
            "six broadcasts of the configured interval"
        );
        assert_eq!(
            partition_frontier_budget(&config),
            Duration::from_secs(4),
            "two broadcasts of the configured interval"
        );

        config.cluster.commit_busy_heartbeat_interval = IggyDuration::from(Duration::from_secs(20));
        assert_eq!(
            partition_frontier_budget(&config),
            PARTITION_FRONTIER_WAIT_MAX,
            "a write must get its refusal while its client still waits for it"
        );
    }

    #[compio::test]
    async fn given_unverified_storage_when_reading_a_covered_watermark_should_refuse_until_verified()
     {
        let frontier = AppliedFrontier::default();
        frontier.begin_storage_verification();
        frontier.advance(9);
        for watermark in [0, 7, 9] {
            assert_eq!(
                hold_for_frontier(&frontier, watermark, pending()).await,
                Err(FrontierUnreached)
            );
        }
        assert!(!frontier.partition_requests_allowed(std::time::Instant::now()));
        frontier.finish_storage_verification(std::time::Instant::now());
        assert_eq!(
            hold_for_frontier(&frontier, 9, pending()).await,
            Ok(FrontierWait::Ready)
        );
        assert!(frontier.partition_requests_allowed(std::time::Instant::now()));
    }

    /// A caller with nothing to read back (`watermark == 0`) and one whose
    /// watermark this node has already applied are the whole steady state, and
    /// neither may cost a park: no registration, no await. The budget here is
    /// a future that never completes, so a gate that parked would hang instead
    /// of quietly costing a tick.
    #[compio::test]
    async fn given_a_frontier_at_the_watermark_when_gating_should_serve_without_parking() {
        let frontier = AppliedFrontier::default();
        frontier.advance(9);
        for watermark in [0, 7, 9] {
            assert_eq!(
                hold_for_frontier(&frontier, watermark, pending()).await,
                Ok(FrontierWait::Ready),
                "frontier 9 covers {watermark}, so the read must not park"
            );
        }
        assert_eq!(frontier.waiting(), 0, "a served read registers no wait");
    }

    /// The gate's whole point, and the reason the wait is event-driven: a read
    /// whose caller was told op 9 committed is held while this node is at 4,
    /// and the COMMIT that advances the frontier is what answers it - here a
    /// detached task standing in for the commit path, with no timer in the
    /// budget at all. The parked outcome is what tells the caller to re-run
    /// the authorization it resolved off the pre-wait state machine.
    #[compio::test]
    async fn given_a_frontier_behind_the_watermark_when_it_advances_should_answer_the_held_read() {
        let frontier = Arc::new(AppliedFrontier::default());
        frontier.advance(4);
        let committer = Arc::clone(&frontier);
        compio::runtime::spawn(async move {
            // Yields first, so the read is provably parked before the advance:
            // a gate that answered off the lagging frontier would already have
            // returned by the time this runs.
            compio::runtime::time::sleep(std::time::Duration::ZERO).await;
            committer.advance(9);
        })
        .detach();

        assert_eq!(
            hold_for_frontier(&frontier, 9, pending()).await,
            Ok(FrontierWait::CaughtUp),
            "the commit that closed the gap must answer the held read"
        );
        assert_eq!(frontier.waiting(), 0, "the answered wait deregisters");
    }

    /// A node can legitimately never catch up (a durably lagging replica), so
    /// the wait is bounded - and the exit is a refusal, never the stale answer.
    /// Each plane renders it retryable: `TransientNotAccepted` on the binary
    /// transports, the shared 503 over HTTP.
    #[compio::test]
    async fn given_a_frontier_that_never_catches_up_when_the_budget_expires_should_fail_retryable()
    {
        let frontier = AppliedFrontier::default();
        frontier.advance(4);
        assert_eq!(
            hold_for_frontier(&frontier, 9, std::future::ready(())).await,
            Err(FrontierUnreached),
            "an unreached frontier must refuse the read, not serve it"
        );
        assert_eq!(
            frontier.waiting(),
            0,
            "the expired wait must not leave its waker behind"
        );
    }

    /// The deny-list's whole point is that a read answered from the metadata
    /// STM is gated even when nobody remembered to name it, so the arms that
    /// are NOT gated are the ones worth pinning: the static catalog, the
    /// roster read on the leader-discovery path, and a code this build cannot
    /// serve at all (whose only outcome is `InvalidCommand`, which must not
    /// wait out the budget first).
    #[test]
    fn given_a_read_code_when_classified_should_gate_all_but_the_named_exclusions() {
        for code in [GET_STREAM_CODE, GET_ME_CODE, SYNC_CONSUMER_GROUP_CODE] {
            assert!(
                read_needs_metadata_frontier(code),
                "code {code} answers from the metadata STM and must be gated"
            );
        }
        for code in [
            PING_CODE,
            DESCRIBE_OPTIONS_CODE,
            GET_CLUSTER_METADATA_CODE,
            GET_CLUSTER_IDENTITY_CODE,
            POLL_MESSAGES_CODE,
            POLL_MESSAGES_DEFERRED_CODE,
            FETCH_MESSAGES_CODE,
            FETCH_MESSAGES_FROM_REPLICA_CODE,
            CANCEL_DEFERRED_REQUEST_CODE,
            GET_CONSUMER_OFFSET_CODE,
            GET_SNAPSHOT_FILE_CODE,
            GET_IPC_KEY_CODE,
        ] {
            assert!(
                !read_needs_metadata_frontier(code),
                "code {code} has no metadata-STM answer to hold; the arms that skip \
                 the gate are exactly these"
            );
        }
        assert!(
            !read_needs_metadata_frontier(u32::MAX),
            "an unknown code has no answer to hold, so it must not park"
        );
    }

    #[test]
    fn given_a_queued_deferred_frame_when_timeout_has_room_should_subtract_queue_time_from_wait() {
        const SECOND: u64 = 1_000_000;
        assert_eq!(
            remaining_timers(5 * SECOND, 10 * SECOND, 2 * SECOND),
            Some((3 * SECOND, 8 * SECOND))
        );
        assert_eq!(
            remaining_timers(5 * SECOND, 10 * SECOND, 6 * SECOND),
            Some((0, 4 * SECOND))
        );
    }

    #[test]
    fn given_a_queued_deferred_frame_when_timed_should_keep_only_what_its_client_still_waits() {
        const SECOND: u64 = 1_000_000;
        let margin = MIN_DEFERRED_POLL_REPLY_MARGIN_US;
        assert_eq!(
            remaining_timers(5 * SECOND, 5 * SECOND + margin, 0),
            Some((5 * SECOND, 5 * SECOND + margin)),
            "a frame served on arrival keeps its timers"
        );
        assert_eq!(
            remaining_timers(5 * SECOND, 5 * SECOND + margin, 2 * SECOND),
            Some((3 * SECOND, 3 * SECOND + margin)),
            "the wait keeps the reply margin before the shortened timeout"
        );
        assert_eq!(
            remaining_timers(0, 10 * SECOND, 4 * SECOND),
            Some((0, 6 * SECOND)),
            "a zero wait stays zero"
        );
        assert_eq!(
            remaining_timers(5 * SECOND, 5 * SECOND + margin, 5 * SECOND + margin),
            None,
            "a frame that outlived its timeout is not served"
        );
    }

    #[test]
    fn given_a_reply_frame_at_the_cap_when_sized_should_fit_and_one_byte_more_should_not() {
        let cap = HEADER_SIZE + 10;
        assert!(reply_frame_fits(10, cap));
        assert!(!reply_frame_fits(11, cap));
        assert!(reply_frame_fits(0, HEADER_SIZE));
        assert!(!reply_frame_fits(0, HEADER_SIZE - 1));
    }

    #[test]
    fn given_revoked_poll_permission_or_replaced_incarnation_when_authorizing_shadow_partition_reply_should_deny()
     {
        let bus = SpyBus::default();
        let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
        create_link_group_topics(&shard.plane.metadata().mux_stm);
        let mut create = create_reader_request();
        create.username = iggy_binary_protocol::WireName::new("poller").unwrap();
        let created = apply_metadata_op(
            &shard.plane.metadata().mux_stm,
            99,
            Operation::CreateUser,
            &create.to_bytes(),
        );
        assert_eq!(created.code, 0);
        let poller = 3;
        let poller_session = {
            let mut table = shard.plane.metadata().client_table.borrow_mut();
            table
                .commit_register(11, poller, [0x5a; 32], register_reply(11, 1))
                .unwrap();
            table.attach_session(11, 1, poller).unwrap()
        };
        let root_session = attach_root_session(&shard, 12, 1);
        let namespace = IggyNamespace::new(0, LINKED_TOPIC as usize, 0);
        let incarnation = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .expect("linked topic partition exists");
        let response = ShadowPartitionResponse::Held {
            stream_id: 0,
            topic_id: LINKED_TOPIC,
            incarnation,
        };

        assert_eq!(
            authorize_shadow_partition_reply(
                &shard,
                Some(&poller_session),
                &response,
                Some(namespace),
                || Ok(()),
            ),
            Ok(()),
            "poller with poll_messages permission and matching incarnation passes"
        );

        let revoked = apply_metadata_op(
            &shard.plane.metadata().mux_stm,
            100,
            Operation::UpdatePermissions,
            &UpdatePermissionsRequest {
                user_id: WireIdentifier::numeric(poller),
                permissions: None,
            }
            .to_bytes(),
        );
        assert_eq!(revoked.code, 0);

        assert_eq!(
            authorize_shadow_partition_reply(
                &shard,
                Some(&poller_session),
                &response,
                Some(namespace),
                || Ok(()),
            ),
            Err(IggyError::Unauthorized),
            "revoking poll_messages during the shard hop must deny the shadow reply"
        );

        let stale = ShadowPartitionResponse::Held {
            stream_id: 0,
            topic_id: LINKED_TOPIC,
            incarnation: incarnation + 1,
        };
        assert_eq!(
            authorize_shadow_partition_reply(
                &shard,
                Some(&root_session),
                &stale,
                Some(namespace),
                || Ok(()),
            ),
            Err(IggyError::TransientNotAccepted),
            "a replaced partition incarnation must fail closed"
        );
    }
}
