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

//! `GetPartitionEnd` (406): where the log of one partition ends, which a
//! peer cluster's link asks when a poll cannot tell an empty partition from
//! one whose only message retention removed.

use crate::dispatch::authz::{
    ServedReadEffect, authorize_attached, authorize_partition_read, authorize_served_partition_read,
};
use crate::dispatch::failure::{
    ClientOrigin, FrameChannel, send_non_replicated_bytes, send_non_replicated_deny,
};
use crate::dispatch::import::ReadEffect;
use crate::dispatch::partition::{fence_poll_context, refuse_view_routes};
use crate::namespace::resolve_partition_namespace;
use crate::reply_frame::current_metadata_commit;
use crate::shell::{ShellBus, ShellShard};
use crate::wire::request_body;
use consensus::MetadataHandle;
use consensus::client_table::SessionAttachment;
use iggy_binary_protocol::primitives::partition_history::PartitionContext;
use iggy_binary_protocol::requests::partitions::GetPartitionEndRequest;
use iggy_binary_protocol::responses::partitions::PartitionEndResponse;
use iggy_binary_protocol::{PrepareHeader, RoutedRequestHeader, WireDecode, WireEncode};
use iggy_common::IggyError;
use journal::superblock::SuperblockStore;
use journal::{Journal, JournalHandle};
use metadata::impls::metadata::StreamsFrontend;
use metadata::permissioner::Permissioner;
use metadata::stm::stream::PollMetadata;
use server_common::Message;
use server_common::sharding::IggyNamespace;
use shard::{PartitionRead, PartitionReadReply};
use std::rc::Rc;
use tracing::debug;

/// Answer a `GetPartitionEnd` of the user `user_id` from the primary of the
/// partition.
///
/// A user that may poll the topic may ask. The read runs on the partition's
/// owner shard as a read of the primary, so it refuses as a stored offset
/// read does: `NotPrimary` (89) for a moved primary, `HistoryUnavailable`
/// (87) for another incarnation than the request names, and
/// `TransientNotAccepted` (58) while it cannot answer yet.
pub(in crate::dispatch) async fn handle_get_partition_end<B, MJ, S, SB>(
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
    match partition_end(shard, origin, request, user_id, attachment).await {
        Ok(response) => {
            send_non_replicated_bytes(
                shard,
                request,
                origin,
                response.to_bytes(),
                FrameChannel::Reply,
                "get_partition_end",
            )
            .await;
        }
        Err(error) => {
            debug!(
                transport_client_id = origin.id,
                %error,
                "get_partition_end refused"
            );
            send_non_replicated_deny(shard, request, origin, error.as_code()).await;
        }
    }
}

async fn partition_end<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    origin: ClientOrigin,
    request: &Message<RoutedRequestHeader>,
    user_id: Option<u32>,
    attachment: Option<&SessionAttachment>,
) -> Result<PartitionEndResponse, IggyError>
where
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
        return Err(IggyError::TransientNotAccepted);
    }
    let wire = GetPartitionEndRequest::decode_from(request_body(request))
        .map_err(|_| IggyError::InvalidCommand)?;
    authorize_attached(attachment, shard.bus.realtime_micros(), || {
        authorize_partition_read(
            shard,
            &wire.stream_id,
            &wire.topic_id,
            user_id,
            ReadEffect::Read,
            |permissioner, uid, stream_id, topic_id| {
                permissioner.poll_messages(uid, stream_id, topic_id)
            },
        )
        .map_or(Ok(()), |status| Err(IggyError::from_code(status)))
    })?;
    let requested = PartitionContext {
        incarnation: request.header().partition_incarnation,
        owner_generation: 0,
        metadata_op: request.header().minimum_metadata_op,
    };
    let (namespace, metadata) = resolve(shard, &wire, requested)?;
    refuse_view_routes(shard, origin, namespace)?;
    let context = metadata.context(current_metadata_commit(shard));
    let reply = shard
        .partition_read(namespace, PartitionRead::EndOnPrimary { metadata })
        .await;
    authorize_served_partition_read(
        shard,
        attachment,
        namespace,
        requested.incarnation,
        ServedReadEffect::ReadOnly,
        Permissioner::poll_messages,
    )?;
    match reply {
        Some(PartitionReadReply::End { end }) => Ok(PartitionEndResponse {
            partition_id: wire.partition_id,
            end,
            context,
        }),
        Some(PartitionReadReply::Rejected(error)) => Err(error),
        // No reply, or an owner that does not hold the partition yet, says
        // nothing of where its log ends, and the caller may ask again.
        _ => Err(IggyError::TransientNotAccepted),
    }
}

/// The partition that `wire` names and the metadata its read runs
/// against, when `requested` names the incarnation this node holds.
fn resolve<B, MJ, S, SB>(
    shard: &Rc<ShellShard<B, MJ, S, SB>>,
    wire: &GetPartitionEndRequest,
    requested: PartitionContext,
) -> Result<(IggyNamespace, PollMetadata), IggyError>
where
    B: ShellBus,
    MJ: JournalHandle + 'static,
    MJ::Target: Journal<Entry = Message<PrepareHeader>, Header = PrepareHeader>,
    S: 'static,
    SB: SuperblockStore + 'static,
{
    let metadata_op = current_metadata_commit(shard);
    if requested.metadata_op > metadata_op {
        return Err(IggyError::TransientNotAccepted);
    }
    let namespace = resolve_partition_namespace(
        shard,
        &wire.stream_id,
        &wire.topic_id,
        Some(wire.partition_id),
    )?;
    let metadata = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .consumer_offset_metadata(namespace, None, 0)
        .ok_or(IggyError::TransientNotAccepted)?;
    fence_poll_context(
        requested,
        metadata.context(metadata_op),
        0,
        wire.partition_id,
    )?;
    Ok((namespace, metadata))
}
