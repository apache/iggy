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

#![expect(
    unused_results,
    clippy::shadow_unrelated,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on, reuses names for each \
              step and drops the values that it does not check with `let _`"
)]

use super::*;
use crate::cluster_meta::ClusterRoster;
use crate::dispatch::host::ServerHost;
use crate::dispatch::partition::progress_key;
use crate::dispatch::test_support::{
    FIRST_BOOT, SpyBus, TestMux, TestShard, UNDECLARED_OPERATION, create_consumer_group,
    create_one_partition, create_partitions_in, create_reader_request, prepare_message,
    recreate_consumer_group, recreate_topic_in, register_reply, request_message, test_shard,
    test_shard_with_frontier,
};
use bytes::Bytes;
use consensus::Sequencer;
use consensus::client_table::bind_verifier;
use iggy_binary_protocol::codes::{
    DESCRIBE_OPTIONS_CODE, FETCH_MESSAGES_CODE, GET_CLIENT_CODE, GET_CLIENTS_CODE,
    GET_CLUSTER_IDENTITY_CODE, GET_CLUSTER_METADATA_CODE, GET_CONSUMER_OFFSET_CODE, GET_ME_CODE,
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
use iggy_binary_protocol::requests::streams::{CreateStreamRequest, UpdateStreamResolvedRequest};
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
use iggy_binary_protocol::responses::system::{
    ClusterIdentityResponse, GetMetadataChangesResponse,
};

use iggy_binary_protocol::ROUTES_BY_EPOCH;
use iggy_binary_protocol::{
    AckLevel, ClientVersionInfo, Command, EvictionHeader, IGGY_PROTOCOL_VERSION, ReplyHeader,
    WireConsumer, WireDecode, WireEncode, WireIdentifier, WireName, WireOptions,
};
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

mod held_reads;
mod home_shard;
mod host;
mod lanes;
mod logins;
mod queues;
mod revoked_users;
mod stores;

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

fn reply_lane_forward(client_id: u128) -> ShardFrame {
    ShardFrame::lifecycle(LifecycleFrame::ForwardClientSend {
        client_id,
        msg: server_common::iobuf::Frozen::from(
            server_common::iobuf::Owned::<MESSAGE_ALIGN>::zeroed(64),
        )
        .into(),
    })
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
        let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(&mut slice[..header_size]);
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

fn assert_no_reply_to(bus: &SpyBus, client: u128) {
    assert!(
        bus.client_replies
            .borrow()
            .iter()
            .all(|(target, _)| *target != client),
        "a reply for a replaced connection must not reach the connection that took its id"
    );
}
