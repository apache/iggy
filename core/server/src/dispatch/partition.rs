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

//! Partition requests and replies through the shard mesh.
//!
//! Writes enter through [`dispatch_partition_request`]. Reads enter through
//! [`handle_poll_messages`] and [`handle_get_consumer_offset`], then execute
//! on the owning shard. The partition engine sends replies for committed writes;
//! this module sends read replies and admission errors through the connection's
//! home shard.

use crate::consumer_group::maybe_rewrite_consumer_offset_request;
use crate::dispatch::authz::{
    ServedReadEffect, authorize_attached, authorize_partition_op, authorize_partition_read,
    authorize_served_partition_read,
};
use crate::dispatch::failure::{
    ClientOrigin, FrameChannel, send_deny_reply, send_host_frame, send_non_replicated_bytes,
    send_non_replicated_deny, send_result_rejection,
};
use crate::dispatch::import::ReadEffect;
use crate::dispatch::migration::write_placement;
use crate::dispatch::submit::submit_client_request_on_owner;
use crate::dispatch::{ClientDrain, ConsumerProgress, InFlight, ProgressKeys};
use crate::namespace::{resolve_partition_namespace, resolve_partition_request_namespace};
use crate::reply_frame::{
    PollRecords, build_consumer_offset_body, build_polled_messages_reply, current_metadata_commit,
};
use crate::shell::{ShellBus, ShellShard};
use crate::wire::request_body;
use bytes::Bytes;
use consensus::MetadataHandle;
use consensus::client_table::{SessionAttachment, is_partition_receipt_operation};
use iggy_binary_protocol::PrepareHeader;
use iggy_binary_protocol::codes::{
    FETCH_MESSAGES_CODE, GET_CONSUMER_OFFSET_CODE, POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE,
};
use iggy_binary_protocol::primitives::consumer::WireConsumer;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::primitives::polling_strategy::WirePollingStrategy;
use iggy_binary_protocol::requests::consumer_offsets::{
    DeleteConsumerOffsetRequest, GetConsumerOffsetRequest, StoreConsumerOffsetRequest,
};
use iggy_binary_protocol::requests::messages::{
    DeferredPollMessagesRequest, FetchMessagesRequest, MIN_DEFERRED_POLL_REPLY_MARGIN_US,
    PollMessagesRequest,
};
use iggy_binary_protocol::requests::segments::DeleteSegmentsRequest;
use iggy_binary_protocol::responses::messages::poll_messages::PollMessagesResponseHeader;
use iggy_binary_protocol::{
    GenericHeader, KIND_CONSUMER, KIND_CONSUMER_GROUP, KIND_EXTERNAL_GROUP, Operation,
    RequestHeader, RoutedRequestHeader, WireDecode, WireEncode, WireIdentifier,
};
use iggy_common::{
    BINARY_OPERATION_TIMEOUT, ConsumerKind, IggyError, PollingStrategy,
    RESYNC_REQUIRED_PARTITION_SENTINEL,
};
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use message_bus::BusMessage;
use metadata::impls::metadata::{
    StreamsFrontend, build_truncate_partition_client_message,
    build_truncate_partition_client_message_with_identifiers,
};
use metadata::permissioner::Permissioner;
use metadata::stm::stream::{PollMetadata, PollTarget, TruncatePartitionRequest};
use partitions::{PollingArgs, PollingConsumer};
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::shards_table::ShardsTable;
use shard::{
    ConsumerAttachment, DeferredPollContext, DeferredPollRequest, ExternalGroupRead,
    PARTITION_SUBMIT_TIMEOUT, PartitionRead, PartitionReadReply, PollQuotaIdentity, bus_timeout,
};
use std::rc::Rc;
use std::time::Duration;
use tracing::{debug, warn};

/// How long after its arrival a partition request may wait for admission:
/// for the applied frontier, then for the owner of a partition without a
/// routing row. The submit that follows waits [`PARTITION_SUBMIT_TIMEOUT`]
/// for its reply, and a binary client stops its wait
/// [`BINARY_OPERATION_TIMEOUT`] after it sent the request. A refusal or a
/// submit that comes later finds a client that reported an unknown outcome.
const PARTITION_ADMISSION_BUDGET: Duration = BINARY_OPERATION_TIMEOUT
    .saturating_sub(PARTITION_SUBMIT_TIMEOUT)
    .saturating_sub(Duration::from_micros(MIN_DEFERRED_POLL_REPLY_MARGIN_US));
const _: () = assert!(!PARTITION_ADMISSION_BUDGET.is_zero());

/// Whether [`dispatch_partition_request`] handed its request to the partition
/// plane. After `Denied`, the deny reply has already gone to the transport.
///
/// The dispatch awaits nothing after the submit to the plane. So a caller that
/// drops the dispatch before it returned knows that the plane did not take
/// the request, as the HTTP write deadline does.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PartitionAdmission {
    Admitted,
    Denied,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum WritePlacement {
    Local,
    Remote,
    ReceiptOnly,
}

/// Who sends a partition request: the VSR client id and the session bound to
/// it, the connection the request arrived on, and the user it acts as.
pub struct PartitionRequester {
    pub vsr_client_id: u128,
    pub bound_session: u64,
    pub origin: ClientOrigin,
    pub acting_user_id: Option<u32>,
}

/// Route a partition data-plane op (`SendMessages` / consumer-offset writes)
/// through the shard mesh by namespace: the op belongs to the partition's
/// own consensus group, not the metadata group. The owning shard's
/// partitions plane dedups the request against its group's slice, so
/// `header.client` carries the VSR consensus id (the dedup key) rather than
/// the transport id.
///
/// Every request relays: the owning shard returns the committed reply over an
/// in-process channel, and this shard sends it to `origin`, the connection the
/// request arrived on. For HTTP that is the reply slot installed for its
/// session, including detached `?ack=none` writes. Attached requests also keep
/// their session fence through the owning shard's materialization queue.
///
/// Callers must have authenticated the transport already: `vsr_client_id` /
/// `bound_session` come from its bound VSR session. Every failure before
/// dispatch replies with a nonzero status -- unresolvable namespace,
/// authorization denial, exhausted routable wait -- so the client fails fast
/// instead of wedging on a silent drop or reading a status-0 frame as a
/// committed write. Such a failure returns [`PartitionAdmission::Denied`].
///
/// `vsr_client_id` keys the consumer-group offset fence (the member id),
/// not the transport id stamped into the partition-op header.
pub async fn dispatch_partition_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: Message<RoutedRequestHeader>,
    PartitionRequester {
        vsr_client_id,
        bound_session,
        origin,
        acting_user_id,
    }: PartitionRequester,
    consumer_session: Option<(u128, SessionAttachment)>,
    resolved_namespace: Option<u64>,
    mut in_flight: Option<InFlight>,
) -> PartitionAdmission
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let header = *request.header();
    let admission_left =
        || remaining_admission_budget(origin.arrived_us(), shard.bus.monotonic_micros());
    if deny_unadmitted(
        shard,
        origin,
        &header,
        consumer_session.as_ref(),
        in_flight.as_ref(),
        admission_left,
    )
    .await
    {
        return PartitionAdmission::Denied;
    }
    let metadata_watermark = shard.plane.metadata().applied_frontier().get();
    let Some(namespace) = resolve_namespace_or_deny(
        shard,
        origin,
        &header,
        request_body(&request),
        consumer_session.as_ref().map_or(vsr_client_id, |(p, _)| *p),
        resolved_namespace,
        metadata_watermark,
    )
    .await
    else {
        return PartitionAdmission::Denied;
    };
    // Dispatch-time RBAC. The partition plane is not replicated through the
    // metadata STM, so the in-apply gate cannot cover it; authorize here, on
    // the connection's own shard, before burning the routable wait or touching
    // the plane. The namespace resolved above, so its stream/topic are the
    // committed slab ids the permissioner keys on directly. A denial replies
    // the op's frame with an empty body and a nonzero `status` the SDK peeks.
    //
    // Authorization uses this node's committed metadata. Admission requires
    // quorum evidence younger than commit_busy_heartbeat_timeout + 3s, on a backup too,
    // because it ages the evidence from its previous probe. This limits stale
    // grants while keeping partition traffic independent of metadata consensus.
    let scope = IggyNamespace::from_raw(namespace);
    let Some(placement) = authorized_placement(
        shard,
        origin,
        &header,
        request_body(&request),
        acting_user_id,
        scope,
    )
    .await
    else {
        return PartitionAdmission::Denied;
    };
    let Some(attachment) = capture_attachment_or_deny(
        shard,
        origin,
        &header,
        scope,
        request_body(&request),
        consumer_session,
    )
    .await
    else {
        return PartitionAdmission::Denied;
    };
    if deny_unplaced(
        shard,
        origin,
        &header,
        request_body(&request),
        acting_user_id,
        scope,
        placement,
        attachment.as_ref(),
        admission_left,
    )
    .await
    {
        return PartitionAdmission::Denied;
    }
    // A group consumer-offset op carries the group NAME on the wire; the
    // partition plane keys the offset by the group's monotonic id (the same
    // key the poll path auto-commits under and the read path resolves), so
    // rewrite the consumer id before replication -- the apply layer has no
    // metadata access to resolve it.
    let Some(request) =
        rewrite_offset_consumer_or_deny(shard, origin, &header, request, namespace).await
    else {
        return PartitionAdmission::Denied;
    };
    // The drain picks the lane of an offset write from the metadata of this
    // node before the waits above. The write can resolve only after them, or
    // to another key: a group created again under its name gets a new id. A
    // read of the offset that the connection sent behind the write must still
    // wait for it. The key names the consumer of the request that replicates,
    // so the lane and the write agree on the group id.
    if deny_moved_lane(shard, origin, &header, namespace, &request, &mut in_flight).await {
        return PartitionAdmission::Denied;
    }
    let request = stamp_partition_request(
        request,
        namespace,
        vsr_client_id,
        bound_session,
        acting_user_id,
        metadata_watermark,
    );
    if placement == WritePlacement::ReceiptOnly {
        return relay_migration_receipt(shard, origin, &header, request, attachment).await;
    }
    relay_partition_reply(
        shard, scope, request, origin, &header, attachment, in_flight,
    )
    .await
}

async fn relay_migration_receipt<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    request: Message<RoutedRequestHeader>,
    attachment: Option<ConsumerAttachment>,
) -> PartitionAdmission
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let budget = remaining_admission_budget(origin.arrived_us(), shard.bus.monotonic_micros());
    let reply = match shard.migration_receipt(request, attachment, budget).await {
        Ok(reply) => reply,
        Err(error) => {
            send_deny_reply(shard, origin, header, error.as_code()).await;
            return PartitionAdmission::Denied;
        }
    };
    let committed = reply.header().has_committed_result();
    send_host_frame(
        shard,
        origin,
        reply.into_frozen(),
        FrameChannel::Reply,
        "migration receipt",
    )
    .await;
    if committed {
        PartitionAdmission::Admitted
    } else {
        PartitionAdmission::Denied
    }
}

const fn remaining_admission_budget(arrived_us: u64, now: u64) -> Duration {
    PARTITION_ADMISSION_BUDGET.saturating_sub(Duration::from_micros(now.saturating_sub(arrived_us)))
}

/// Resolve the target partition namespace or send a deny reply.
async fn resolve_namespace_or_deny<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    body: &[u8],
    parent_client_id: u128,
    resolved_namespace: Option<u64>,
    metadata_watermark: u64,
) -> Option<u64>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    match resolved_namespace.map_or_else(
        || resolve_partition_request_namespace(shard, header.operation, body, parent_client_id),
        Ok,
    ) {
        Ok(namespace) => Some(namespace),
        Err(error) => {
            deny_unresolved_namespace(shard, origin, header, metadata_watermark, &error).await;
            None
        }
    }
}

/// Deny a partition request that [`admit_partition_request`] refuses. `true`
/// when it denied the request.
async fn deny_unadmitted<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    consumer_session: Option<&(u128, SessionAttachment)>,
    in_flight: Option<&InFlight>,
    admission_left: impl FnOnce() -> Duration,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if let Err(error) = admit_partition_request(
        shard,
        header.minimum_metadata_op,
        consumer_session.map(|(_, attachment)| attachment),
        in_flight.map(|in_flight| &*in_flight.drain),
        admission_left,
    )
    .await
    {
        send_deny_reply(shard, origin, header, error.as_code()).await;
        return true;
    }
    false
}

/// Deny a partition request whose namespace does not resolve.
async fn deny_unresolved_namespace<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    metadata_watermark: u64,
    error: &IggyError,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    // A partition op against a stream/topic that no longer resolves
    // (e.g. a consumer's trailing auto-commit racing a `delete_stream`,
    // or an explicit partition id that skipped the client-side
    // resolve). The op never reached the partition plane, so a status-0
    // reply would read as a committed ack for work that never happened.
    // A silent drop is no better: the SDK connection processes replies
    // in lockstep and would wedge forever.
    warn!(
        transport_client_id,
        minimum_metadata_op = header.minimum_metadata_op,
        metadata_watermark,
        error = %error,
        operation = ?header.operation,
        "partition request with unresolved namespace; replying denied"
    );
    send_deny_reply(shard, origin, header, error.as_code()).await;
}

/// Whether this node stores the partition. `None` after sending a denial.
async fn authorized_placement<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    body: &[u8],
    acting_user_id: Option<u32>,
    scope: IggyNamespace,
) -> Option<WritePlacement>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    if let Some(status) = authorize_partition_op(
        shard,
        header.operation,
        body,
        acting_user_id,
        scope.stream_id(),
        scope.topic_id(),
    ) {
        warn!(
            transport_client_id,
            status,
            operation = ?header.operation,
            "partition request denied by authorization; replying with status"
        );
        send_deny_reply(shard, origin, header, status).await;
        return None;
    }
    let node = shard.replica_topology().self_replica_id;
    let placement = shard.plane.metadata().mux_stm.streams().read(|state| {
        write_placement(
            state,
            scope,
            node,
            header.operation,
            body,
            origin.protocol_version(),
        )
    });
    match placement {
        Ok(true) => Some(WritePlacement::Local),
        Ok(false) => Some(WritePlacement::Remote),
        Err(IggyError::ClusterOperationActive)
            if is_partition_receipt_operation(header.operation) =>
        {
            Some(WritePlacement::ReceiptOnly)
        }
        Err(error) => {
            debug!(
                transport_client_id,
                operation = ?header.operation,
                "partition request refused while a migration holds the partition"
            );
            send_deny_reply(shard, origin, header, error.as_code()).await;
            None
        }
    }
}

/// Deny a partition request that this node cannot route: a view route,
/// a partition it does not store, or one that is not routable inside the
/// admission budget. `true` when it denied the request.
#[expect(
    clippy::too_many_arguments,
    reason = "re-validating session, freshness and RBAC after the routable wait needs the caller \
              identity and body alongside the routing inputs"
)]
async fn deny_unplaced<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    body: &[u8],
    acting_user_id: Option<u32>,
    scope: IggyNamespace,
    placement: WritePlacement,
    attachment: Option<&ConsumerAttachment>,
    admission_left: impl Fn() -> Duration + Copy,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let namespace = scope.inner();
    if let Err(error) = refuse_view_routes(shard, origin, scope) {
        send_deny_reply(shard, origin, header, error.as_code()).await;
        return true;
    }
    // No routing row is coming for a partition this node does not store.
    if placement == WritePlacement::Remote {
        send_deny_reply(shard, origin, header, IggyError::NotPrimary.as_code()).await;
        return true;
    }
    // Convergence wait: a CreateTopic commit can return to the client before
    // the reconcilers of this node seed routing rows and materialise the
    // partition (next wake/periodic tick), because only the metadata primary
    // that served the create waits for its own build. An op arriving inside
    // that window is not lost if it skips this wait -- `router::route_typed`
    // falls back to the hash assignment, and the owning shard parks it -- so
    // this is an admission courtesy that keeps the steady state off that park
    // buffer, not a correctness gate. See `wait_for_partition_routable`, which
    // spells out why asking the owner there is no readiness gate either.
    let routable = wait_for_partition_routable(shard, scope, admission_left).await;
    if routable == PartitionRoutable::Refused {
        // The op never reached the partition plane, so it is safe to re-issue
        // anywhere -- the same contract the plane itself answers for a
        // non-primary routing artifact. A status-0 empty reply here would
        // fabricate a success ack for a write that hit no partition at all.
        warn!(
            transport_client_id,
            namespace,
            operation = ?header.operation,
            "partition request not routable within budget; replying transient"
        );
        send_deny_reply(
            shard,
            origin,
            header,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return true;
    }
    // The waits above end inside the admission budget, but the queue of the
    // connection can spend it first. A write submitted then can get its reply
    // after its client gave up.
    if admission_left().is_zero() {
        warn!(
            transport_client_id,
            namespace,
            operation = ?header.operation,
            "partition request spent its admission budget before the submit; replying transient"
        );
        send_deny_reply(
            shard,
            origin,
            header,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return true;
    }
    routable == PartitionRoutable::AfterWait
        && deny_stale_after_routable_wait(
            shard,
            origin,
            header,
            body,
            acting_user_id,
            scope,
            attachment,
        )
        .await
}

/// Re-verify session validity, metadata freshness, and write permission after
/// `wait_for_partition_routable` waited. `true` when it denied the request.
async fn deny_stale_after_routable_wait<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    body: &[u8],
    acting_user_id: Option<u32>,
    scope: IggyNamespace,
    attachment: Option<&ConsumerAttachment>,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if attachment.is_some_and(|attached| !attached.session.is_valid_at(shard.bus.realtime_micros()))
    {
        send_deny_reply(shard, origin, header, IggyError::StaleClient.as_code()).await;
        return true;
    }
    if !shard
        .plane
        .metadata()
        .applied_frontier()
        .partition_requests_allowed(shard.bus.monotonic_now())
    {
        send_deny_reply(
            shard,
            origin,
            header,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return true;
    }
    if let Some(status) = authorize_partition_op(
        shard,
        header.operation,
        body,
        acting_user_id,
        scope.stream_id(),
        scope.topic_id(),
    ) {
        send_deny_reply(shard, origin, header, status).await;
        return true;
    }
    false
}

/// Capture the write's consumer attachment or send a deny reply. `None` when it
/// denied the request.
async fn capture_attachment_or_deny<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    scope: IggyNamespace,
    body: &[u8],
    consumer_session: Option<(u128, SessionAttachment)>,
) -> Option<Option<ConsumerAttachment>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let attachment = consumer_session
        .map(|(parent, session)| {
            capture_offset_attachment(
                shard.plane.metadata().mux_stm.streams(),
                scope,
                body,
                parent,
                session,
                header.operation,
            )
        })
        .transpose();
    match attachment {
        Ok(attachment) => Some(attachment),
        Err(error) => {
            send_deny_reply(shard, origin, header, error.as_code()).await;
            None
        }
    }
}

/// Rewrite the group name of a consumer offset request to the group id.
/// `None` when it denied the request.
async fn rewrite_offset_consumer_or_deny<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    request: Message<RoutedRequestHeader>,
    namespace: u64,
) -> Option<Message<RoutedRequestHeader>>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    match maybe_rewrite_consumer_offset_request(shard, request, IggyNamespace::from_raw(namespace))
    {
        Ok(rewritten) => Some(rewritten),
        // Metadata can change during the routing wait, so a previously valid
        // group may be missing now. Preserve the typed failure before submit.
        Err(error) => {
            warn!(
                transport_client_id,
                error = %error,
                operation = ?header.operation,
                "failed to rewrite consumer-offset request; replying denied"
            );
            send_deny_reply(shard, origin, header, error.as_code()).await;
            None
        }
    }
}

/// Deny an offset write that resolved to a progress lane other than the one
/// the drain took it on, behind a request of that lane. `true` when it denied
/// the request.
async fn deny_moved_lane<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    header: &RoutedRequestHeader,
    namespace: u64,
    request: &Message<RoutedRequestHeader>,
    in_flight: &mut Option<InFlight>,
) -> bool
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    if let Some(in_flight) = in_flight.as_mut()
        && let Some((kind, consumer_id)) = offset_write_consumer(request)
        && !in_flight.claim_progress((namespace, kind, consumer_id), |queued| {
            progress_keys(shard, queued)
        })
    {
        warn!(
            transport_client_id,
            namespace,
            operation = ?header.operation,
            "offset write resolved after the drain took it, behind a request of its lane; replying transient"
        );
        send_deny_reply(
            shard,
            origin,
            header,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return true;
    }
    false
}

/// Stamp the partition group, the VSR session, the acting user and the
/// metadata watermark over the header of a partition request.
fn stamp_partition_request(
    request: Message<RoutedRequestHeader>,
    namespace: u64,
    vsr_client_id: u128,
    bound_session: u64,
    acting_user_id: Option<u32>,
    metadata_watermark: u64,
) -> Message<RoutedRequestHeader> {
    request.transmute_header(|header, new_header: &mut RoutedRequestHeader| {
        *new_header = header;
        new_header.group = namespace;
        // The VSR consensus id, exactly as metadata ops are stamped: it is the
        // dedup key every replica keys its slice by, and unlike the transport
        // id it stays valid across nodes. Replies therefore cannot be routed
        // by this field -- they ride the submit's channel back to this shard,
        // which owns the socket.
        new_header.client = vsr_client_id;
        // Header validation requires `session > 0` for non-register ops. The
        // slices mint no epoch of their own, so the bound VSR session only
        // satisfies validation here.
        new_header.session = bound_session;
        // The session's owner as this shard resolved it, never the
        // client-supplied value: the dedup slice keys on it to tell a re-minted
        // id's next holder apart from its previous one, so it has to be
        // trustworthy on every replica. Same rule as the metadata plane. The
        // gate above failed closed on `None`, so `0` (unattributed) is only a
        // type-level fallback here.
        new_header.user_id = acting_user_id.unwrap_or(0);
        new_header.metadata_watermark = metadata_watermark;
    })
}

/// Submit a partition write whose reply the bus cannot route (the routed
/// header's `client` is the VSR consensus id, whose bits encode no home shard)
/// and relay the committed reply to the connection the request arrived on.
///
/// Only the submit runs on the caller's drain loop: it is what fixes the order
/// two writes from one connection reach the owning shard in. The wait for the
/// commit is spawned, so a connection keeps draining its queued polls and
/// metadata ops instead of holding them behind one replication round trip.
async fn relay_partition_reply<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    request: Message<RoutedRequestHeader>,
    origin: ClientOrigin,
    request_header: &RoutedRequestHeader,
    attachment: Option<ConsumerAttachment>,
    in_flight: Option<InFlight>,
) -> PartitionAdmission
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let consumer_kind = consumer_offset_kind(&request);
    let Ok(ticket) = shard.partition_submit_attached(namespace, request, attachment) else {
        // `PartitionSubmitRefused`: the frame never reached the owning shard,
        // so this is a known outcome and the client can be told now rather
        // than after its read-timeout. Same transient the plane itself answers
        // for a request it could not admit.
        send_deny_reply(
            shard,
            origin,
            request_header,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return PartitionAdmission::Denied;
    };
    let request_header = *request_header;
    let shard = Rc::clone(shard);
    // Through the bus, not the runtime directly: the simulator supplies its
    // own executor and virtual clock.
    shard.bus.clone().spawn(async move {
        let _in_flight = in_flight;
        let Some(reply) = shard.await_partition_submit(ticket).await else {
            // Abandoned or expired: the outcome is unknown. A typed failure
            // could contradict a write that commits moments later, and silence
            // would cost the client its whole deadline. `TransientNotCommitted`
            // licenses only a replay of this request id, which returns the
            // receipt once the write commits. Releasing the in-flight guard
            // does not cancel that write or fence it against later progress.
            send_deny_reply(
                &shard,
                origin,
                &request_header,
                IggyError::TransientNotCommitted.as_code(),
            )
            .await;
            return;
        };
        if let Some(kind) = consumer_kind
            && reply
                .as_slice()
                .get(..size_of::<iggy_binary_protocol::ReplyHeader>())
                .and_then(|bytes| {
                    bytemuck::checked::try_from_bytes::<iggy_binary_protocol::ReplyHeader>(bytes)
                        .ok()
                })
                .is_some_and(|header| header.status == IggyError::TooManyConsumerOffsets.as_code())
        {
            shard.metrics().record_consumer_offset_denied(kind);
        }
        send_host_frame(
            &shard,
            origin,
            reply.into_frozen(),
            FrameChannel::Reply,
            "partition_reply",
        )
        .await;
    });
    PartitionAdmission::Admitted
}

/// The offset key shared by stored-offset reads and progress writes on a connection.
/// Failed resolution is left to the normal handler's authorization and error path.
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "only the offset reads and writes named here have a progress lane, and every other request has none"
)]
pub(super) fn progress_key<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    message: &Message<GenericHeader>,
) -> Option<ConsumerProgress>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let request = message.try_as_typed::<RequestHeader>().ok()?;
    let wire = match request.header().operation {
        Operation::NonReplicated
            if request.header().reserved[..4] == GET_CONSUMER_OFFSET_CODE.to_le_bytes() =>
        {
            GetConsumerOffsetRequest::decode_from(request.body()).ok()?
        }
        // A deferred poll starts with the same fields and holds the lane until
        // it answers, so a later store cannot pass the commit of its wait.
        Operation::NonReplicated
            if request.header().reserved[..4] == POLL_MESSAGES_CODE.to_le_bytes()
                || request.header().reserved[..4] == POLL_MESSAGES_DEFERRED_CODE.to_le_bytes() =>
        {
            let (strategy, auto_commit) =
                PollMessagesRequest::peek_progress(request.body()).ok()?;
            if !auto_commit && strategy.kind != WirePollingStrategy::next().kind {
                return None;
            }
            let poll = PollMessagesRequest::decode_from(request.body()).ok()?;
            GetConsumerOffsetRequest {
                consumer: poll.consumer,
                stream_id: poll.stream_id,
                topic_id: poll.topic_id,
                partition_id: poll.partition_id,
            }
        }
        Operation::StoreConsumerOffset => {
            let store = StoreConsumerOffsetRequest::decode_from(request.body()).ok()?;
            GetConsumerOffsetRequest {
                consumer: store.consumer,
                stream_id: store.stream_id,
                topic_id: store.topic_id,
                partition_id: store.partition_id,
            }
        }
        Operation::DeleteConsumerOffset => {
            let delete = DeleteConsumerOffsetRequest::decode_from(request.body()).ok()?;
            GetConsumerOffsetRequest {
                consumer: delete.consumer,
                stream_id: delete.stream_id,
                topic_id: delete.topic_id,
                partition_id: delete.partition_id,
            }
        }
        _ => return None,
    };
    let (namespace, _, target) = resolve_consumer_offset_request(shard, &wire).ok()?;
    let (kind, consumer_id) = progress_consumer(&target)?;
    Some((namespace.inner(), kind, consumer_id))
}

/// The progress lanes of a frame for the drain: the one of [`progress_key`],
/// or every partition of a fetch that commits or resolves a stored offset.
pub(super) fn progress_keys<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    message: &Message<GenericHeader>,
) -> Option<ProgressKeys>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let request = message.try_as_typed::<RequestHeader>().ok()?;
    if request.header().operation != Operation::NonReplicated
        || request.header().reserved[..4] != FETCH_MESSAGES_CODE.to_le_bytes()
    {
        return progress_key(shard, message).map(ProgressKeys::One);
    }
    if !FetchMessagesRequest::peek_progress(request.body())? {
        return None;
    }
    let fetch = FetchMessagesRequest::decode_from(request.body()).ok()?;
    // The targets share the stream, the topic and the consumer, so one
    // resolution names them all.
    let (namespace, _, consumer_target) = resolve_consumer_offset_request(
        shard,
        &GetConsumerOffsetRequest {
            consumer: fetch.consumer,
            stream_id: fetch.stream_id,
            topic_id: fetch.topic_id,
            partition_id: fetch.targets.first().map(|target| target.partition_id),
        },
    )
    .ok()?;
    let (kind, consumer_id) = progress_consumer(&consumer_target)?;
    if fetch.targets.len() == 1 {
        return Some(ProgressKeys::One((namespace.inner(), kind, consumer_id)));
    }
    // A wire partition id can be out of range, where `IggyNamespace::new`
    // panics. Such a fetch fails in its handler before any read, so it needs
    // no lane.
    let keys = fetch
        .targets
        .iter()
        .map(|target| {
            IggyNamespace::try_new(
                namespace.stream_id(),
                namespace.topic_id(),
                target.partition_id as usize,
            )
            .map(|partition| (partition.inner(), kind, consumer_id))
        })
        .collect::<Option<Vec<_>>>()?;
    Some(ProgressKeys::Many(keys))
}

/// The consumer kind and id that key the progress lane of an offset write,
/// read from the request that replicates. Its group id is the one that
/// [`maybe_rewrite_consumer_offset_request`] resolved, so the lane and the
/// write name one group.
fn offset_write_consumer(request: &Message<RoutedRequestHeader>) -> Option<(u8, usize)> {
    if !matches!(
        request.header().operation,
        Operation::StoreConsumerOffset | Operation::DeleteConsumerOffset
    ) {
        return None;
    }
    // Both bodies start with the consumer.
    let (consumer, _) = WireConsumer::decode(request_body(request)).ok()?;
    let target = if consumer.kind == KIND_EXTERNAL_GROUP {
        let WireIdentifier::Numeric(group_id) = consumer.id else {
            return None;
        };
        ConsumerOffsetTarget::ExternalGroup(group_id)
    } else {
        ConsumerOffsetTarget::Consumer(polling_consumer_from_wire(&consumer, 0).ok()?)
    };
    progress_consumer(&target)
}

/// The consumer kind and id that key the progress lane of `target`.
const fn progress_consumer(target: &ConsumerOffsetTarget) -> Option<(u8, usize)> {
    match target {
        ConsumerOffsetTarget::Consumer(PollingConsumer::Consumer(id, _)) => {
            Some((KIND_CONSUMER, *id))
        }
        ConsumerOffsetTarget::Consumer(PollingConsumer::ConsumerGroup(id, _)) => {
            Some((KIND_CONSUMER_GROUP, *id))
        }
        ConsumerOffsetTarget::ExternalGroup(group_id) => {
            Some((KIND_EXTERNAL_GROUP, *group_id as usize))
        }
        ConsumerOffsetTarget::MissingGroup | ConsumerOffsetTarget::MissingExternalGroup(_) => None,
    }
}

pub fn capture_offset_attachment(
    streams: &metadata::stm::stream::Streams,
    namespace: IggyNamespace,
    body: &[u8],
    parent: u128,
    session: SessionAttachment,
    operation: Operation,
) -> Result<ConsumerAttachment, IggyError> {
    if !session.is_valid() {
        return Err(IggyError::StaleClient);
    }
    let metadata = partition_write_metadata(streams, namespace, body, parent, operation)?;
    Ok(ConsumerAttachment { session, metadata })
}

/// The metadata a partition write of `parent` is fenced with: its partition's,
/// and for a consumer-group offset the generation `parent` holds it under.
pub fn partition_write_metadata(
    streams: &metadata::stm::stream::Streams,
    namespace: IggyNamespace,
    body: &[u8],
    parent: u128,
    operation: Operation,
) -> Result<PollMetadata, IggyError> {
    let wire = if operation == Operation::SendMessages {
        None
    } else {
        Some(
            GetConsumerOffsetRequest::decode(body)
                .map_err(|_| IggyError::InvalidCommand)?
                .0,
        )
    };
    let group = if let Some(wire) = wire.filter(|wire| wire.consumer.kind == KIND_CONSUMER_GROUP) {
        Some(crate::namespace::resolve_offset_group_id(
            streams,
            &wire.stream_id,
            &wire.topic_id,
            &wire.consumer.id,
        )?)
    } else {
        None
    };
    streams
        .consumer_offset_metadata(namespace, group, parent)
        .ok_or(IggyError::TransientNotAccepted)
}

fn consumer_offset_kind(request: &Message<RoutedRequestHeader>) -> Option<ConsumerKind> {
    if request.header().operation != Operation::StoreConsumerOffset {
        return None;
    }
    // WireConsumer starts with its kind byte. The dispatch path has already
    // decoded and validated the complete request.
    ConsumerKind::from_code(*request_body(request).first()?).ok()
}

/// Serve `poll_messages`: resolve the partition namespace, run the read on
/// the owning shard ([`shard::IggyShard::partition_read`]), and re-encode
/// the stored batches into the legacy wire `PolledMessages` body.
///
/// Owner rejections and missing replies return a nonzero status. A missing
/// reply leaves acceptance unknown: the owner may still advance progress, so
/// it cannot carry a retry hint that promises the poll was not accepted.
/// A consumer group poll fenced by the coordinator carries the resync sentinel.
/// Other unexpected owner replies and encoding failures retain the empty poll
/// fallback; these do not establish that the partition has no messages.
pub(in crate::dispatch) async fn handle_poll_messages<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
    user_id: Option<u32>,
    consumer_client_id: u128,
    attachment: &SessionAttachment,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if !shard
        .plane
        .metadata()
        .applied_frontier()
        .partition_requests_allowed(shard.bus.monotonic_now())
    {
        send_non_replicated_deny(
            shard,
            request,
            origin,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return;
    }
    let transport_client_id = origin.id;
    let Ok(wire) = PollMessagesRequest::decode_from(request_body(request)) else {
        // A permanent client error, so it must not borrow the empty-poll
        // shape: that body decodes as a successful 0-message poll, and a
        // consumer looping on it never learns why. The server already sends
        // nonzero-status poll replies (authz, unresolved target).
        send_non_replicated_deny(shard, request, origin, IggyError::InvalidCommand.as_code()).await;
        return;
    };
    if !attachment.is_valid_at(shard.bus.realtime_micros()) {
        send_non_replicated_deny(shard, request, origin, IggyError::StaleClient.as_code()).await;
        return;
    }
    // Gate on (stream, topic) before touching the partition plane. A resolution
    // miss denies typed on the resolve path below; a denial here replies
    // status!=0 with an empty body, distinct from the empty-poll "0 messages"
    // shape.
    if let Some(status) = authorize_partition_read(
        shard,
        &wire.stream_id,
        &wire.topic_id,
        user_id,
        ReadEffect::poll(wire.auto_commit),
        |permissioner, uid, stream_id, topic_id| {
            permissioner.poll_messages(uid, stream_id, topic_id)
        },
    ) {
        send_non_replicated_deny(shard, request, origin, status).await;
        return;
    }
    // A context from a node ahead of this one can name a member, an owner or
    // a partition this node has not applied yet. Refuse it as not accepted
    // before the group fence or the resolve can call it gone.
    if request.header().minimum_metadata_op > current_metadata_commit(shard) {
        let status = IggyError::TransientNotAccepted.as_code();
        send_non_replicated_deny(shard, request, origin, status).await;
        return;
    }
    let (body, channel) = match resolve_binary_poll(shard, &wire, consumer_client_id) {
        Ok((resolved, metadata)) => {
            match read_polled_messages(shard, origin, request, resolved, attachment, metadata).await
            {
                Ok(reply) => {
                    send_host_frame(shard, origin, reply, FrameChannel::Reply, "poll_messages")
                        .await;
                    return;
                }
                Err(ReadPolledMessagesError::Fallback(fallback)) => fallback,
                Err(ReadPolledMessagesError::Rejected(error)) => {
                    send_non_replicated_deny(shard, request, origin, error.as_code()).await;
                    return;
                }
            }
        }
        // A generation fence: the client's cached assignment went stale after a
        // rebalance. The empty poll carries the re-sync sentinel so the SDK
        // re-syncs and retries instead of reading end-of-partition.
        Err(error @ IggyError::ConsumerGroupPartitionNotOwned(..)) => {
            warn!(
                transport_client_id,
                error = %error,
                "poll_messages fenced; replying re-sync sentinel"
            );
            empty_poll_fallback(RESYNC_REQUIRED_PARTITION_SENTINEL)
        }
        Err(error @ IggyError::TransientNotAccepted) => {
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
            return;
        }
        // Everything else the resolve rejects is a permanent client error: an
        // unresolved stream, topic, or partition, a polling strategy or
        // consumer kind outside the wire enum, or a group poll that omitted
        // its partition id. All must surface typed -- the empty poll is a
        // successful 0-message read, and a consumer looping on it never learns
        // why.
        Err(error) => {
            warn!(
                transport_client_id,
                error = %error,
                "poll_messages rejected; replying denied"
            );
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
            return;
        }
    };
    send_non_replicated_bytes(shard, request, origin, body, channel, "poll_messages").await;
}

pub(super) fn resolve_deferred_poll<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    wire: &DeferredPollMessagesRequest,
    header: &RoutedRequestHeader,
    (consumer_client_id, session, user_id): (u128, SessionAttachment, u32),
) -> Result<(IggyNamespace, u32, DeferredPollRequest), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if let Some(status) = authorize_partition_read(
        shard,
        &wire.poll.stream_id,
        &wire.poll.topic_id,
        Some(user_id),
        ReadEffect::poll(wire.poll.auto_commit),
        |permissioner, user_id, stream_id, topic_id| {
            permissioner.poll_messages(user_id, stream_id, topic_id)
        },
    ) {
        return Err(IggyError::from_code(status));
    }
    let ((namespace, partition_id, consumer, args), metadata) =
        resolve_binary_poll(shard, &wire.poll, consumer_client_id)?;
    let local = metadata.context(current_metadata_commit(shard));
    fence_poll_context(
        PartitionContext {
            incarnation: header.partition_incarnation,
            owner_generation: if header.owner_generation == 0 {
                local.owner_generation
            } else {
                header.owner_generation
            },
            metadata_op: header.minimum_metadata_op,
        },
        local,
        consumer_client_id,
        partition_id,
    )?;
    let request = DeferredPollRequest::new(
        consumer,
        args,
        metadata,
        DeferredPollContext {
            session: Some(session),
            user_id,
            credential: None,
            quota: PollQuotaIdentity::Session(consumer_client_id),
            primary: true,
        },
        wire.into(),
    );
    Ok((namespace, partition_id, request))
}

fn resolve_binary_poll<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    wire: &PollMessagesRequest,
    client_id: u128,
) -> Result<(DecodedPollRequest, PollMetadata), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if wire.consumer.kind == KIND_EXTERNAL_GROUP {
        return Err(IggyError::FeatureUnavailable);
    }
    let strategy = polling_strategy_from_wire(&wire.strategy)?;
    let args = PollingArgs::new(strategy, wire.count, wire.auto_commit);
    let group = (wire.consumer.kind == KIND_CONSUMER_GROUP).then_some(&wire.consumer.id);
    let partition_id = if group.is_some() {
        wire.partition_id.ok_or(IggyError::InvalidIdentifier)?
    } else {
        wire.partition_id.unwrap_or(0)
    };
    let (group_id, target) = shard.plane.metadata().mux_stm.streams().poll_target(
        &wire.stream_id,
        &wire.topic_id,
        group,
        client_id,
        partition_id,
    );
    let (namespace, metadata) = resolve_poll_target(
        shard,
        &wire.stream_id,
        &wire.topic_id,
        client_id,
        partition_id,
        target,
    )?;
    let consumer = if let Some(id) = group_id {
        PollingConsumer::ConsumerGroup(
            usize::try_from(id).map_err(|_| IggyError::InvalidIdentifier)?,
            partition_id as usize,
        )
    } else {
        polling_consumer_from_wire(&wire.consumer, partition_id)?
    };
    Ok(((namespace, partition_id, consumer, args), metadata))
}

pub(super) fn resolve_poll_target<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    stream_id: &WireIdentifier,
    topic_id: &WireIdentifier,
    client_id: u128,
    partition_id: u32,
    target: PollTarget,
) -> Result<(IggyNamespace, PollMetadata), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    match target {
        PollTarget::Pollable {
            namespace,
            metadata,
        } => Ok((namespace, metadata)),
        PollTarget::NotOwned => Err(IggyError::ConsumerGroupPartitionNotOwned(
            client_id,
            partition_id,
        )),
        // The typed error names the level that is missing. The
        // partition can appear between the two reads.
        PollTarget::NotFound => {
            Err(
                resolve_partition_namespace(shard, stream_id, topic_id, Some(partition_id))
                    .map_or_else(|error| error, |_| IggyError::TransientNotAccepted),
            )
        }
        PollTarget::Unavailable => Err(IggyError::TransientNotAccepted),
    }
}

pub(super) async fn read_deferred_poll<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    request: &Message<RoutedRequestHeader>,
    (namespace, partition_id, poll): (IggyNamespace, u32, DeferredPollRequest),
    attachment: &SessionAttachment,
) -> Result<BusMessage, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let auto_commit = poll.args.auto_commit;
    let reply = shard
        .partition_read(namespace, PartitionRead::DeferredPoll(Box::new(poll)))
        .await;
    authorize_served_partition_read(
        shard,
        Some(attachment),
        namespace,
        request.header().partition_incarnation,
        ServedReadEffect::for_poll_reply(auto_commit, reply.as_ref()),
        Permissioner::poll_messages,
    )?;
    match reply {
        Some(PartitionReadReply::Poll {
            context,
            fragments,
            empty_permit,
            current_offset,
            encryptor,
            ..
        }) => build_polled_messages_reply(
            request.header(),
            current_metadata_commit(shard),
            partition_id,
            current_offset,
            context,
            PollRecords {
                fragments,
                empty_permit,
            },
            encryptor.as_deref(),
        ),
        Some(PartitionReadReply::Rejected(error)) => Err(error),
        Some(PartitionReadReply::NotFound) => Err(IggyError::TransientNotAccepted),
        _ => Err(IggyError::ShardCommunicationError),
    }
}

/// Refuses a client that routes by view alone a partition whose voter set
/// moved or is moving. Its cached primary can belong to the sealed source,
/// whose views can pass those of the new voters.
pub(in crate::dispatch) fn refuse_view_routes<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    namespace: IggyNamespace,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if origin.routes_by_view()
        && shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .requires_epoch_routes(namespace)
    {
        return Err(IggyError::EpochRoutesRequired);
    }
    Ok(())
}

/// Run the resolved poll on the owning shard and re-encode the stored
/// batches into the wire `PolledMessages` reply. Owner rejections preserve
/// their error; a missing reply reports a communication error without claiming
/// that the owner rejected the read. Decrypt and encoding failures deny with
/// their error. Unexpected replies retain the empty poll fallback.
async fn read_polled_messages<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
    (namespace, partition_id, consumer, args): DecodedPollRequest,
    attachment: &SessionAttachment,
    metadata: PollMetadata,
) -> Result<BusMessage, ReadPolledMessagesError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let consumer_client_id = metadata.client_id();
    let header = request.header();
    let local = metadata.context(current_metadata_commit(shard));
    // A group poll with owner 0 captured no owner. The primary then serves
    // only the owner it installed for the caller, and the reply names it.
    let owner_generation =
        if matches!(consumer, PollingConsumer::ConsumerGroup(..)) && header.owner_generation == 0 {
            local.owner_generation
        } else {
            header.owner_generation
        };
    fence_poll_context(
        PartitionContext {
            incarnation: header.partition_incarnation,
            owner_generation,
            metadata_op: header.minimum_metadata_op,
        },
        local,
        consumer_client_id,
        partition_id,
    )
    .map_err(ReadPolledMessagesError::Rejected)?;
    refuse_view_routes(shard, origin, namespace).map_err(ReadPolledMessagesError::Rejected)?;
    if !crate::namespace::stores_partition(shard, namespace) {
        return Err(ReadPolledMessagesError::Rejected(IggyError::NotPrimary));
    }
    let auto_commit = args.auto_commit;
    let read = PartitionRead::PollOnPrimary {
        consumer,
        args,
        attachment: ConsumerAttachment {
            session: attachment.clone(),
            metadata,
        },
    };
    let reply = shard.partition_read(namespace, read).await;
    // Auto-commit is at-most-once: denial here can discard an already committed
    // batch. Delivery must still stop when the session or grant was revoked, or
    // the partition was deleted.
    authorize_served_partition_read(
        shard,
        Some(attachment),
        namespace,
        header.partition_incarnation,
        ServedReadEffect::for_poll_reply(auto_commit, reply.as_ref()),
        Permissioner::poll_messages,
    )
    .map_err(ReadPolledMessagesError::Rejected)?;
    match reply {
        Some(PartitionReadReply::Poll {
            context,
            fragments,
            empty_permit,
            current_offset,
            encryptor,
            ..
        }) => build_polled_messages_reply(
            request.header(),
            current_metadata_commit(shard),
            partition_id,
            current_offset,
            context,
            PollRecords {
                fragments,
                empty_permit,
            },
            encryptor.as_deref(),
        )
        .map_err(|error| {
            // An empty poll would read as caught up, so a batch that cannot be
            // decrypted or re-encoded must surface as an error.
            warn!(
                transport_client_id,
                error = %error,
                "failed to decrypt or re-encode polled batches; replying denied"
            );
            ReadPolledMessagesError::Rejected(error)
        }),
        Some(PartitionReadReply::Rejected(error)) => Err(ReadPolledMessagesError::Rejected(error)),
        None => {
            // The owner rejects a disconnected receiver before poll admission,
            // but timeout can race with that check. Missing replies therefore
            // do not prove rejection and must not be reported as empty success.
            warn!(
                transport_client_id,
                namespace = namespace.inner(),
                "partition read reply unavailable; acceptance unknown"
            );
            Err(ReadPolledMessagesError::Rejected(
                IggyError::ShardCommunicationError,
            ))
        }
        Some(other) => {
            warn!(
                transport_client_id,
                namespace = namespace.inner(),
                reply = ?other,
                "unexpected partition poll reply; replying empty poll"
            );
            Err(ReadPolledMessagesError::Fallback(empty_poll_fallback(
                partition_id,
            )))
        }
    }
}

/// The poll gate shared by TCP and HTTP. A caller context from a node ahead of
/// this one can name an incarnation or owner this node has not applied yet, so
/// a mismatch is final only once this node has applied the caller's metadata.
/// Until then the poll is not accepted, which keeps the consumer's position,
/// where `HistoryUnavailable` would drop it.
pub const fn fence_poll_context(
    requested: PartitionContext,
    local: PartitionContext,
    client_id: u128,
    partition_id: u32,
) -> Result<(), IggyError> {
    if requested.metadata_op > local.metadata_op {
        return Err(IggyError::TransientNotAccepted);
    }
    if requested.incarnation != local.incarnation {
        return Err(IggyError::HistoryUnavailable);
    }
    if requested.owner_generation != local.owner_generation {
        return Err(IggyError::ConsumerGroupPartitionNotOwned(
            client_id,
            partition_id,
        ));
    }
    Ok(())
}

enum ReadPolledMessagesError {
    Fallback((Bytes, FrameChannel)),
    Rejected(IggyError),
}

/// The fail-fast poll reply for a partition that could not answer: the
/// 40-byte empty poll ([`PollMessagesResponseHeader`] with a zero context)
/// for `partition_id`, riding the re-sync sentinel channel when the id is the
/// sentinel and the empty-frame channel otherwise.
pub(super) fn empty_poll_fallback(partition_id: u32) -> (Bytes, FrameChannel) {
    let channel = if partition_id == RESYNC_REQUIRED_PARTITION_SENTINEL {
        FrameChannel::ResyncSentinel
    } else {
        FrameChannel::EmptyFrame
    };
    (empty_polled_messages_body(partition_id), channel)
}

/// Serve `get_consumer_offset`. An empty status-0 body decodes as `None` on
/// the SDK side, so it is reserved for "this consumer has no stored offset" --
/// an unresolved consumer group included, since a deleted group has no offset
/// to report. A malformed request or an unresolved stream, topic, or partition
/// denies with a nonzero status instead, so an addressing typo cannot read
/// back as a fresh consumer. A read that its owner does not answer in time, or
/// whose owner does not hold the partition, denies with `TransientNotAccepted`.
/// Primary reads also return `NotPrimary` (89) for a moved primary,
/// `HistoryUnavailable` (87) for a missing incarnation, or
/// `TransientNotAccepted` (58) when the context is ahead of local metadata.
/// The gate runs again after the owner answers, on the namespace the read
/// resolved ([`authorize_served_partition_read`]).
pub(in crate::dispatch) async fn handle_get_consumer_offset<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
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
    if !shard
        .plane
        .metadata()
        .applied_frontier()
        .partition_requests_allowed(shard.bus.monotonic_now())
    {
        send_non_replicated_deny(
            shard,
            request,
            origin,
            IggyError::TransientNotAccepted.as_code(),
        )
        .await;
        return;
    }
    let transport_client_id = origin.id;
    let Ok(wire) = GetConsumerOffsetRequest::decode_from(request_body(request)) else {
        // Same rule as the poll above: an empty body is the legitimate
        // "no offset stored" answer, so a malformed request must not send
        // one. Byte-identical frames on the same channel with the same
        // context would also be indistinguishable in the send-failure log.
        send_non_replicated_deny(shard, request, origin, IggyError::InvalidCommand.as_code()).await;
        return;
    };
    if let Err(error) = authorize_attached(attachment, shard.bus.realtime_micros(), || {
        authorize_partition_read(
            shard,
            &wire.stream_id,
            &wire.topic_id,
            user_id,
            ReadEffect::Read,
            |permissioner, uid, stream_id, topic_id| {
                permissioner.get_consumer_offset(uid, stream_id, topic_id)
            },
        )
        .map_or(Ok(()), |status| Err(IggyError::from_code(status)))
    }) {
        send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        return;
    }
    let context = PartitionContext {
        incarnation: request.header().partition_incarnation,
        owner_generation: 0,
        metadata_op: request.header().minimum_metadata_op,
    };
    let resolved = resolve_primary_consumer_offset_request(shard, &wire, context).and_then(
        |(namespace, partition_id, read)| {
            refuse_view_routes(shard, origin, namespace).map(|()| (namespace, partition_id, read))
        },
    );
    let body = match resolved {
        Ok((namespace, partition_id, read)) => {
            let reply = shard.partition_read(namespace, read).await;
            if let Err(error) = authorize_served_partition_read(
                shard,
                attachment,
                namespace,
                context.incarnation,
                ServedReadEffect::ReadOnly,
                Permissioner::get_consumer_offset,
            ) {
                send_non_replicated_deny(shard, request, origin, error.as_code()).await;
                return;
            }
            match reply {
                Some(PartitionReadReply::ConsumerOffset {
                    stored: Some(stored_offset),
                    current_offset,
                }) => build_consumer_offset_body(partition_id, current_offset, stored_offset),
                Some(PartitionReadReply::ConsumerOffset { stored: None, .. }) => Bytes::new(),
                Some(PartitionReadReply::Rejected(error)) => {
                    send_non_replicated_deny(shard, request, origin, error.as_code()).await;
                    return;
                }
                // No reply, or an owner that does not hold the partition yet,
                // says nothing about the offset, so it must not read as "no
                // stored offset". A read moves no progress, so the client may
                // retry it. The SDK retries every 50 ms, so the not-yet-held
                // case logs at debug.
                reply => {
                    deny_unanswered_offset_read(shard, origin, request, namespace, reply).await;
                    return;
                }
            }
        }
        // Everything the resolve rejects is a client error: an unresolved
        // stream, topic, or partition, or `resolve_partition_namespace`'s
        // generic rejection. All must surface typed -- an empty body decodes as
        // `None`, indistinguishable from "no stored offset yet", so a typo'd or
        // deleted target would read back as a fresh consumer and resume from
        // its configured default with no error anywhere. The same read over
        // REST 404s.
        Err(error) => {
            warn!(
                transport_client_id,
                error = %error,
                "get_consumer_offset rejected; replying denied"
            );
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
            return;
        }
    };
    send_non_replicated_bytes(
        shard,
        request,
        origin,
        body,
        FrameChannel::Reply,
        "get_consumer_offset",
    )
    .await;
}

/// Deny a consumer offset read that its owner did not answer, or answered
/// without holding the partition.
async fn deny_unanswered_offset_read<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
    namespace: IggyNamespace,
    reply: Option<PartitionReadReply>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    if matches!(reply, Some(PartitionReadReply::NotFound)) {
        debug!(
            transport_client_id,
            namespace = namespace.inner(),
            "consumer offset partition not held by owner; replying not accepted"
        );
    } else {
        warn!(
            transport_client_id,
            namespace = namespace.inner(),
            ?reply,
            "consumer offset read unanswered; replying not accepted"
        );
    }
    send_non_replicated_deny(
        shard,
        request,
        origin,
        IggyError::TransientNotAccepted.as_code(),
    )
    .await;
}

/// Admits a partition request of the session `attachment` from a client that
/// saw metadata op `minimum_metadata_op` commit.
///
/// A newer route can name group membership that this replica has not applied
/// yet, so a request ahead of the local frontier waits for it, for at most
/// the partition request budget of the frontier and never longer than
/// `admission_left`, which is asked only when a wait starts. The wait parks
/// the drain of its connection. The session can end and admission can close
/// during it, so both are tested again.
///
/// After a wait in vain, `drain` refuses the next requests ahead of the
/// frontier at once, until the frontier moves, so the frames behind such a
/// request do not wait one after the other. The mark is per connection and
/// outlives the drain: `minimum_metadata_op` comes from the client, so a
/// mark of the node would let one client end the wait of all. A request without a drain always
/// waits. A wait that `admission_left` cut short sets no mark: it says how
/// long the request was on its way, not that the frontier stays behind.
///
/// # Errors
/// `StaleClient` for a session that ended. `TransientNotAccepted` while
/// admission is closed, and for a frontier that stays behind the request.
async fn admit_partition_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    minimum_metadata_op: u64,
    attachment: Option<&SessionAttachment>,
    drain: Option<&ClientDrain>,
    admission_left: impl FnOnce() -> Duration,
) -> Result<(), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let frontier = shard.plane.metadata().applied_frontier();
    let session_and_admission = || {
        if attachment.is_some_and(|attachment| !attachment.is_valid_at(shard.bus.realtime_micros()))
        {
            return Err(IggyError::StaleClient);
        }
        if !frontier.partition_requests_allowed(shard.bus.monotonic_now()) {
            return Err(IggyError::TransientNotAccepted);
        }
        Ok(())
    };
    session_and_admission()?;
    let applied = frontier.get();
    if applied >= minimum_metadata_op {
        return Ok(());
    }
    let expired_at = drain.map(|drain| &drain.frontier_wait_expired_at);
    if expired_at.is_none_or(|expired_at| expired_at.get() != Some(applied)) {
        let reached = frontier.reached(minimum_metadata_op);
        let budget = frontier.partition_request_budget();
        let admission_left = admission_left();
        if bus_timeout(&shard.bus, budget.min(admission_left), reached)
            .await
            .is_some()
        {
            return session_and_admission();
        }
        if admission_left >= budget
            && let Some(expired_at) = expired_at
        {
            expired_at.set(Some(frontier.get()));
        }
    }
    shard.metrics().record_partition_request_frontier_refusal();
    Err(IggyError::TransientNotAccepted)
}

/// Wait (bounded) until the owning shard has built the partition of
/// `namespace`. Fast path: this shard holds a routing row -> no wait.
///
/// Covers the post-`CreateTopic` convergence window where the metadata commit
/// has returned to the client but the per-shard reconcilers have not yet seeded
/// routing rows. This is an admission courtesy, not a correctness gate: the row
/// is a cache of the deterministic hash assignment and may exist before the
/// owner has materialised anything, so its presence proves only where the
/// partition belongs. What makes an early arrival safe is the owning shard
/// itself - `park_if_unmaterialised` holds the frame until its partition lands,
/// and `serves_committed_incarnation` refuses to serve a mismatched
/// incarnation. Waiting here simply keeps the steady state off that park
/// buffer, whose overflow is the one path that still sheds a request without
/// replying (`frame_drops_total{variant=partition,reason=park_overflow}`).
///
/// Without a row, one [`PartitionRead::Primary`] goes to the hash owner. The
/// owner holds it until the partition can serve, and answers from the
/// partition itself, never from a row. Only `Primary` permits dispatch to the
/// owner. `Rejected`, `NotFound` or no answer within `admission_left` refuses
/// the request here. With no time left the read is not sent.
///
/// This is still no readiness gate. An earlier probe of the owner ran here, on
/// the theory that the table could not be trusted; it could not close the
/// window, because the fast path above skipped it in exactly the case it was
/// meant to cover - a row seeded from the hash by a shard that owns nothing.
/// The same holds for this read. Readiness belongs to the owner, which is
/// where it is enforced.
async fn wait_for_partition_routable<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    namespace: IggyNamespace,
    admission_left: impl FnOnce() -> Duration,
) -> PartitionRoutable
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    if shard.shards_table().shard_for(namespace).is_some() {
        return PartitionRoutable::AtOnce;
    }
    let admission_left = admission_left();
    if admission_left.is_zero() {
        return PartitionRoutable::Refused;
    }
    match shard
        .partition_read_budgeted(namespace, PartitionRead::Primary, admission_left)
        .await
    {
        Some(PartitionReadReply::Primary { .. }) => PartitionRoutable::AfterWait,
        _ => PartitionRoutable::Refused,
    }
}

/// The outcome of [`wait_for_partition_routable`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PartitionRoutable {
    /// This shard holds a routing row, so nothing waited since admission.
    AtOnce,
    /// The owner answered that the partition serves.
    AfterWait,
    /// No proof of a serving owner came within the admission budget.
    Refused,
}

/// A `PolledMessages` body with zero messages and a zero context: only the
/// 40-byte [`PollMessagesResponseHeader`]. The SDK decoder requires at least
/// this header, so failure paths must never reply a zero-byte body.
fn empty_polled_messages_body(partition_id: u32) -> Bytes {
    PollMessagesResponseHeader {
        partition_id,
        current_offset: 0,
        messages_count: 0,
        context: iggy_binary_protocol::primitives::partition_history::PartitionContext::default(),
    }
    .to_bytes()
}

type DecodedPollRequest = (IggyNamespace, u32, PollingConsumer, PollingArgs);

/// Resolve a decoded poll request into its owning-shard read: namespace,
/// partition, polling consumer, and args. Shared by the TCP dispatch (client
/// id = the connection's bound VSR client) and the HTTP route (client id 0,
/// which fences group polls closed).
pub fn resolve_poll_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    wire: &PollMessagesRequest,
    client_id: u128,
) -> Result<DecodedPollRequest, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // An external group only holds offsets. Nothing in Iggy may poll with it.
    if wire.consumer.kind == KIND_EXTERNAL_GROUP {
        return Err(IggyError::FeatureUnavailable);
    }
    let strategy = polling_strategy_from_wire(&wire.strategy)?;
    let args = PollingArgs::new(strategy, wire.count, wire.auto_commit);

    // Consumer-group poll: the client selects which of its assigned partitions
    // to read and sends it explicitly. The coordinator FENCES ownership (a stale
    // client whose partition was reassigned is rejected with
    // `ConsumerGroupPartitionNotOwned`, prompting a re-sync) and resolves the
    // group's monotonic id -- the offset key the store rewrite and read path
    // both use, so `next()` reads back the offset it just committed.
    if wire.consumer.kind == KIND_CONSUMER_GROUP {
        let partition_id = wire.partition_id.ok_or(IggyError::InvalidIdentifier)?;
        let group_id = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .consumer_group_fence(
                &wire.stream_id,
                &wire.topic_id,
                &wire.consumer.id,
                client_id,
                partition_id,
                // Poll fence: reject a pending-revoked partition so the source
                // re-syncs and skips it (it still commits it via the offset fence).
                true,
            )
            .ok_or(IggyError::ConsumerGroupPartitionNotOwned(
                client_id,
                partition_id,
            ))?;
        let namespace = resolve_partition_namespace(
            shard,
            &wire.stream_id,
            &wire.topic_id,
            Some(partition_id),
        )?;
        #[expect(
            clippy::cast_possible_truncation,
            reason = "a group id is a u64, which a usize holds on the 64-bit targets the server \
                      builds for"
        )]
        let consumer = PollingConsumer::ConsumerGroup(group_id as usize, partition_id as usize);
        return Ok((namespace, partition_id, consumer, args));
    }

    // Plain-consumer poll: an omitted partition selects partition 0, matching
    // the legacy resolver (`resolve_consumer_with_partition_id` uses
    // `unwrap_or(0)` for `ConsumerKind::Consumer`).
    let partition_id = wire.partition_id.unwrap_or(0);
    let namespace =
        resolve_partition_namespace(shard, &wire.stream_id, &wire.topic_id, Some(partition_id))?;
    let consumer = polling_consumer_from_wire(&wire.consumer, partition_id)?;
    Ok((namespace, partition_id, consumer, args))
}

/// A stored offset has no membership fence, but it still belongs to one
/// partition history. The captured metadata is checked again on the owner.
pub fn resolve_primary_consumer_offset_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    wire: &GetConsumerOffsetRequest,
    context: PartitionContext,
) -> Result<(IggyNamespace, u32, PartitionRead), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata_op = current_metadata_commit(shard);
    if context.metadata_op > metadata_op {
        return Err(IggyError::TransientNotAccepted);
    }
    let (namespace, partition_id, target) = resolve_consumer_offset_request(shard, wire)?;
    let metadata = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_offset_metadata(namespace, None, 0)
        .ok_or(IggyError::TransientNotAccepted)?;
    let mut local = metadata.context(metadata_op);
    local.owner_generation = 0;
    fence_poll_context(
        PartitionContext {
            owner_generation: 0,
            ..context
        },
        local,
        0,
        partition_id,
    )?;
    let read = match target {
        ConsumerOffsetTarget::Consumer(consumer) => PartitionRead::ConsumerOffsetOnPrimary {
            consumer: Some(consumer),
            metadata,
        },
        ConsumerOffsetTarget::ExternalGroup(group_id) => {
            PartitionRead::ExternalGroupOffsetOnPrimary {
                group: ExternalGroupRead::Group(group_id),
                metadata,
            }
        }
        ConsumerOffsetTarget::MissingExternalGroup(name) => {
            PartitionRead::ExternalGroupOffsetOnPrimary {
                group: ExternalGroupRead::Missing(name),
                metadata,
            }
        }
        ConsumerOffsetTarget::MissingGroup => PartitionRead::ConsumerOffsetOnPrimary {
            consumer: None,
            metadata,
        },
    };
    Ok((namespace, partition_id, read))
}

/// Whose stored offset a consumer-offset read returns.
pub enum ConsumerOffsetTarget {
    Consumer(PollingConsumer),
    /// An external group's monotonic id. Not a `PollingConsumer`: the kind is
    /// never polled.
    ExternalGroup(u32),
    /// The named group does not exist, so no offset exists to report.
    MissingGroup,
    /// The external offsets of a group that does not exist here, by its
    /// name. On a geo or shadow topic, a position that another datacenter
    /// published for them can answer the read.
    MissingExternalGroup(String),
}

/// Resolve a decoded consumer-offset read into its namespace, partition, and
/// target. Shared by the TCP dispatch and the HTTP route; needs no client id
/// because offset reads are not fenced (any client may read a group's offset,
/// member or not).
///
/// [`ConsumerOffsetTarget::MissingGroup`] is the one outcome that means "no
/// offset exists to report". It is a target rather than an error code because
/// [`resolve_partition_namespace`] also rejects an addressing miss with
/// `InvalidIdentifier`, and the caller must deny that one typed.
pub fn resolve_consumer_offset_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    wire: &GetConsumerOffsetRequest,
) -> Result<(IggyNamespace, u32, ConsumerOffsetTarget), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    // Omitted partition reads partition 0, matching the legacy resolver for
    // both consumer kinds (`unwrap_or(0)`).
    let partition_id = wire.partition_id.unwrap_or(0);
    let namespace =
        resolve_partition_namespace(shard, &wire.stream_id, &wire.topic_id, Some(partition_id))?;
    if wire.consumer.kind != KIND_CONSUMER_GROUP && wire.consumer.kind != KIND_EXTERNAL_GROUP {
        let consumer = polling_consumer_from_wire(&wire.consumer, partition_id)?;
        return Ok((
            namespace,
            partition_id,
            ConsumerOffsetTarget::Consumer(consumer),
        ));
    }
    // A group offset is keyed by the group's monotonic id (any client may read
    // it, member or not), the same key the write path is rewritten to. An
    // unresolved group (e.g. deleted) has no offset of its own to report.
    let Some(group_id) = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .resolve_consumer_group_id(&wire.stream_id, &wire.topic_id, &wire.consumer.id)
    else {
        // The gateway creates a Kafka group's Iggy group at its first commit,
        // so a group that moved from another datacenter reads by name first.
        if wire.consumer.kind == KIND_EXTERNAL_GROUP
            && let iggy_binary_protocol::WireIdentifier::String(name) = &wire.consumer.id
        {
            return Ok((
                namespace,
                partition_id,
                ConsumerOffsetTarget::MissingExternalGroup(name.as_str().to_owned()),
            ));
        }
        return Ok((namespace, partition_id, ConsumerOffsetTarget::MissingGroup));
    };
    #[expect(
        clippy::cast_possible_truncation,
        reason = "a group id is a u64, which a usize holds on the 64-bit targets the server \
                  builds for"
    )]
    let target = if wire.consumer.kind == KIND_EXTERNAL_GROUP {
        ConsumerOffsetTarget::ExternalGroup(u32::try_from(group_id).unwrap_or(u32::MAX))
    } else {
        ConsumerOffsetTarget::Consumer(PollingConsumer::ConsumerGroup(
            group_id as usize,
            partition_id as usize,
        ))
    };
    Ok((namespace, partition_id, target))
}

pub(super) fn polling_consumer_from_wire(
    consumer: &WireConsumer,
    partition_id: u32,
) -> Result<PollingConsumer, IggyError> {
    // Mirrors the legacy server's `PollingConsumer::resolve_consumer_id`:
    // numeric ids pass through, named consumers hash to a stable u32 so
    // reads derive the same offset-table key the write path stores under.
    let consumer_id = match &consumer.id {
        iggy_binary_protocol::WireIdentifier::Numeric(id) => *id,
        iggy_binary_protocol::WireIdentifier::String(name) => {
            iggy_common::calculate_32(name.as_str().as_bytes())
        }
    } as usize;
    match consumer.kind {
        KIND_CONSUMER => Ok(PollingConsumer::Consumer(
            consumer_id,
            partition_id as usize,
        )),
        KIND_CONSUMER_GROUP => Ok(PollingConsumer::ConsumerGroup(
            consumer_id,
            partition_id as usize,
        )),
        _ => Err(IggyError::InvalidCommand),
    }
}

fn polling_strategy_from_wire(
    strategy: &WirePollingStrategy,
) -> Result<PollingStrategy, IggyError> {
    let mut mapped = match strategy.kind {
        1 => PollingStrategy::offset(0),
        2 => PollingStrategy::timestamp(iggy_common::IggyTimestamp::from(strategy.value)),
        3 => PollingStrategy::first(),
        4 => PollingStrategy::last(),
        5 => PollingStrategy::next(),
        _ => return Err(IggyError::InvalidCommand),
    };
    mapped.set_value(strategy.value);
    Ok(mapped)
}

/// Handle a client `DeleteSegments`: resolve the requested count to an offset
/// on the owning shard, replicate a `TruncatePartition` through metadata so
/// every replica trims to the same watermark, then ack the client. The local
/// deletion happens later, when each replica's reconciler observes the commit.
///
/// The consensus reply is forwarded verbatim: nothing-to-delete commits a
/// no-op `TruncatePartition(0)` and acks, while a not-primary refusal reaches
/// the client result-framed (`NotPrimary` from a normal backup,
/// `TransientNotAccepted` mid view change) so the SDK replays instead of
/// mistaking a dropped delete for success. Nothing is acked empty: a
/// malformed body denies typed, and an unresolvable namespace commits a typed
/// rejection against the client's raw identifiers so its retry dedups.
pub(in crate::dispatch) async fn handle_delete_segments_request<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    bound: Option<(u128, u64)>,
    request: &Message<RoutedRequestHeader>,
) where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let transport_client_id = origin.id;
    let header = *request.header();
    let body = request_body(request);

    // An unbound transport cannot be attributed a VSR request sequence; the
    // outer handler already short-circuits these, so this is defensive.
    let Some((vsr_client_id, session)) = bound else {
        return;
    };

    // The client numbers DeleteSegments in the same monotonic request sequence
    // as every other metadata op. So resolve the requested count to a concrete
    // offset on the owning shard, then replicate a `TruncatePartition(offset)`
    // AS the client's own request through the standard owner path: the commit
    // records (client, session, request) in the `ClientTable` on every replica,
    // advancing the watermark. Skipping the commit (or attributing it to an
    // internal id) leaves this request id unrecorded, so the SDK's own retry
    // of it would re-execute instead of deduping. A no-op delete still
    // commits `up_to_offset = 0` (monotonic apply) for the same reason.
    let truncate = match resolve_delete_segments_truncate(
        shard,
        &header,
        vsr_client_id,
        session,
        body,
    )
    .await
    {
        Ok(truncate) => truncate,
        // The owning partition has not converged on the committed log yet, so
        // the delete cannot be resolved to a watermark. Reply with the
        // result-framed transient rejection (under the TruncatePartition
        // operation, which the SDK decodes) so the client replays the same
        // request once the partition catches up. Nothing was submitted, hence
        // the re-issuable-anywhere flavor.
        Err(IggyError::TransientNotAccepted) => {
            let template = build_truncate_partition_client_message(
                &header,
                vsr_client_id,
                session,
                &TruncatePartitionRequest {
                    stream_id: WireIdentifier::numeric(0),
                    topic_id: WireIdentifier::numeric(0),
                    partition_id: 0,
                    up_to_offset: 0,
                    delete_first_offset: false,
                    expected_history: None,
                },
            );
            send_result_rejection(
                shard,
                origin,
                template.header(),
                &IggyError::TransientNotAccepted,
                "delete_segments_transient_rejection",
            )
            .await;
            return;
        }
        // Undecodable body (never produced by the SDK): deny typed rather
        // than ack empty. Both keep the lockstep stream framed, but a
        // status-0 ack reads as a completed trim. Unresolvable-but-well-formed
        // targets commit a typed rejection instead (see the resolve).
        Err(error) => {
            send_deny_reply(shard, origin, &header, error.as_code()).await;
            return;
        }
    };

    // Forward the consensus reply verbatim, exactly like the generic metadata
    // path: a committed success acks the delete, and a result-framed transient
    // refusal makes the SDK replay the request.
    // Acking unconditionally here would swallow a not-primary rejection and
    // drop the delete on the floor while the client believes it succeeded.
    let submitted = submit_client_request_on_owner(shard, truncate, origin.arrived_us()).await;
    let Some(reply) = submitted else {
        // No verdict came back, so the outcome is unknown. The transient deny
        // makes the SDK replay the same request id, which re-resolves and
        // commits. An ack here advances the client past an unrecorded request
        // and gaps the next metadata op.
        warn!(
            transport_client_id,
            "delete_segments: no metadata verdict; client replays"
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
    send_host_frame(
        shard,
        origin,
        reply.into_frozen(),
        FrameChannel::Reply,
        "delete_segments_reply",
    )
    .await;
}

/// Resolve a client `DeleteSegments` to the `TruncatePartition` that commits the
/// trim. Shared by the TCP dispatch and the HTTP listener so both resolve the
/// requested segment count to a concrete watermark identically.
///
/// `template` supplies the wire `cluster` / `view` / `release` and the client's
/// `request` number; `client_id` / `session` are the bound VSR identity the
/// truncate commits under. A resolvable namespace with nothing sealed to delete
/// still yields a `TruncatePartition(up_to_offset = 0)` so the metadata request
/// sequence stays contiguous. Both deletion and no-op resolution require a
/// normal partition primary that applied the view it started, and retain their
/// history guard. A no-op also waits for the commits that primary has not
/// executed yet, since they can seal a segment.
/// An UNRESOLVABLE namespace yields the truncate
/// against the client's raw identifiers (the apply rejects it as a committed
/// result). `Err` is only `InvalidCommand` for a malformed body and
/// `TransientNotAccepted` for a resolution that must wait or a changed committed
/// history: both transports surface that transient rejection.
#[expect(
    clippy::cast_possible_truncation,
    reason = "each id of a namespace is a field of at most 20 bits of the packed u64"
)]
pub async fn resolve_delete_segments_truncate<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    template: &RoutedRequestHeader,
    client_id: u128,
    session: u64,
    body: &[u8],
) -> Result<Message<RoutedRequestHeader>, IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let parsed = DeleteSegmentsRequest::decode_from(body).map_err(|_| IggyError::InvalidCommand)?;
    let namespace_raw = match resolve_partition_request_namespace(
        shard,
        Operation::DeleteSegments,
        body,
        client_id,
    ) {
        Ok(namespace_raw) => namespace_raw,
        // Unresolvable stream/topic: still commit the truncate, against the
        // client's raw identifiers -- the apply rejects it as a committed
        // result, so the failure is recorded against the client's request id
        // and its retry dedups, while the client gets the typed error an
        // empty ack would swallow.
        Err(error) => {
            debug!(
                client_id,
                %error,
                "delete_segments: unresolved target; committing typed rejection"
            );
            return Ok(build_truncate_partition_client_message_with_identifiers(
                template,
                client_id,
                session,
                parsed.stream_id,
                parsed.topic_id,
                parsed.partition_id,
                0,
            ));
        }
    };
    let namespace = IggyNamespace::from_raw(namespace_raw);
    // A delete and re-create after offset resolution must keep its committed
    // history-change result.
    let committed_history = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_offset_metadata(namespace, None, client_id)
        .ok_or(IggyError::TransientNotAccepted)?;
    let context = committed_history.context(current_metadata_commit(shard));
    let up_to_offset = super::segment_delete::resolve(
        shard,
        namespace,
        parsed.segments_count,
        context.incarnation,
        context.metadata_op,
    )
    .await?;
    let expected_history = Some(context.incarnation);
    Ok(build_truncate_partition_client_message(
        template,
        client_id,
        session,
        &TruncatePartitionRequest {
            stream_id: WireIdentifier::numeric(namespace.stream_id() as u32),
            topic_id: WireIdentifier::numeric(namespace.topic_id() as u32),
            partition_id: namespace.partition_id() as u32,
            up_to_offset: up_to_offset.unwrap_or(0),
            delete_first_offset: up_to_offset == Some(0),
            expected_history,
        },
    ))
}

#[cfg(test)]
mod tests;
