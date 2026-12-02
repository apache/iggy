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

use super::*;
use crate::impls::recovery::{ReplicaIdentity, recover};
use crate::stm::StateHandler;
use crate::stm::authz::GatedApply;
use crate::stm::consumer_group::JoinConsumerGroupRequest;
use crate::stm::lifecycle::{
    CompleteLifecycleRequest, LifecycleCompletion, apply_with_lifecycle_completion,
};
use crate::stm::stream::{Streams, StreamsInner};
use crate::stm::user::DeletePersonalAccessTokenRequest;
use crate::stm::user::{PAT_TOKEN_HASH_BYTES, Users, UsersInner};
use consensus::Consensus;
use consensus::EXPIRED_SESSION_REQUEST_ID;
use consensus::Plane;

use consensus::PlaneKind;

use consensus::is_caught_up_primary;
use consensus::verify_prepare_integrity;
use consensus::{HistoryRecovery, LocalPipeline, Status};
use iggy_binary_protocol::PrepareOkHeader;
use iggy_binary_protocol::codes::CREATE_USER_CODE;
use iggy_binary_protocol::primitives::metadata_changes::{
    WireMetadataChangeKind, WireMetadataChangeStatus,
};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::primitives::permissions::{
    WireGlobalPermissions, WirePermissions, WireStreamPermissions,
};
use iggy_binary_protocol::requests::cluster::WireClusterAction;
use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
use iggy_binary_protocol::requests::partitions::CreatePartitionsRequest as WireCreatePartitionsRequest;
use iggy_binary_protocol::requests::partitions::CreatePartitionsWithAssignmentsRequest as PersistedCreatePartitionsRequest;
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::system::RetirementDebt;
use iggy_binary_protocol::requests::topics::CreateTopicRequest as WireCreateTopicRequest;
use iggy_binary_protocol::requests::topics::CreateTopicWithAssignmentsRequest as PersistedCreateTopicRequest;
use iggy_binary_protocol::requests::topics::{CreateTopicRequest, DeleteTopicRequest};
use iggy_binary_protocol::requests::users::login_register::CredentialProof;
use iggy_binary_protocol::requests::users::{CreateUserRequest, DeleteUserRequest};
use iggy_binary_protocol::{RequestHeader, StartViewChangeHeader, StartViewHeader, WireOptions};
use iggy_common::MetadataChangeGroup;
use iggy_common::TopicCreateOptions;
use iggy_common::TopicResolvedOptions;
use iggy_common::wire_conversions::resource_options_from_wire;
use iggy_common::{
    Durability, GeoMode, HeaderValue, IggyExpiry, IggyTimestamp, OptionKey, OptionStorage,
    OptionValueCodec, PartitionResizePolicy, ServerKeyContext, StreamEncryptionKey,
    StreamKeyOrigin, TopicType, TopicUpdateOptions, UserStatus, UserUpdateOptions, WrapSet,
    check_critical_options, critical_keys_marker, descriptors_for, stream_wrap_set, variadic,
};
use journal::prepare_journal::{DEFAULT_SLOT_COUNT, PrepareJournal};
use journal::superblock::SuperblockContents;
use message_bus::{BusMessage, ConnectionLostFn, JoinHandle, ReplicaForwardFn, SendError};
use server_common::MESSAGE_ALIGN;
use server_common::iobuf::Frozen;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};
use std::rc::Rc;
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

mod admission;
mod checkpoint_jobs;
mod commit_walk;
mod logouts;
mod placement;
mod prepares;
mod sessions;
mod snapshots;
mod topic_options;
mod transfers;

type TestMux = MuxStateMachine<variadic!(Users, Streams)>;

#[derive(Default)]
struct CheckpointSuperblock {
    fail: Cell<bool>,
    writes: Cell<usize>,
}

#[allow(clippy::future_not_send)]
impl SuperblockStore for CheckpointSuperblock {
    async fn write(&self, _payload: &[u8]) -> io::Result<()> {
        self.writes.set(self.writes.get() + 1);
        if self.fail.get() {
            Err(io::Error::other("injected checkpoint superblock failure"))
        } else {
            Ok(())
        }
    }

    async fn read_latest(&self) -> io::Result<SuperblockContents> {
        Ok(SuperblockContents::Empty)
    }
}

/// Build a peer-shard-style `IggyMetadata` with `consensus`,
/// `journal`, and `snapshot` all `None`. Enough to test the
/// commit-notifier slot without standing up VSR / WAL infrastructure:
/// the test picks `()` for `C` / `J` / `S` since no notifier code path
/// touches their methods.
fn peer_metadata() -> IggyMetadata<(), (), (), TestMux> {
    IggyMetadata::new(None, None, None, None, TestMux::default(), None)
}

fn register_reply(client: u128, session: u64) -> Message<ReplyHeader> {
    build_reply_message(
        &PrepareHeader {
            client,
            op: session,
            operation: Operation::Register,
            ..Default::default()
        },
        &bytes::Bytes::new(),
    )
}

/// No-op bus: `prepare_request` builds a prepare without ever sending, so
/// every method is an unused stub.
#[derive(Debug, Default)]
struct NoopBus;

impl MessageBus for NoopBus {
    fn track_background(&self, _handle: JoinHandle<()>) {}
    async fn send_to_client(
        &self,
        _client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
}

/// Single-node metadata plane whose `prepare_request` is callable. `J` is
/// `PrepareJournal` in name only (the value is `None`) to satisfy the
/// impl-block bound; no journal or snapshot is constructed.
fn metadata_plane() -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    let consensus = VsrConsensus::new(
        1,
        0,
        1,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    IggyMetadata::new(Some(consensus), None, None, None, TestMux::default(), None)
}

fn create_topic_request(client: u128, wire_user_id: u32) -> Message<RoutedRequestHeader> {
    create_named_topic_request(client, wire_user_id, WireIdentifier::numeric(0), "t")
}

fn create_named_topic_request(
    client: u128,
    wire_user_id: u32,
    stream_id: WireIdentifier,
    name: &str,
) -> Message<RoutedRequestHeader> {
    create_topic_request_with_count(client, wire_user_id, stream_id, name, 1)
}

fn create_topic_request_with_count(
    client: u128,
    wire_user_id: u32,
    stream_id: WireIdentifier,
    name: &str,
    partitions_count: u32,
) -> Message<RoutedRequestHeader> {
    create_topic_request_with_options(
        client,
        wire_user_id,
        stream_id,
        name,
        partitions_count,
        WireOptions::empty(),
    )
}

fn create_topic_request_with_options(
    client: u128,
    wire_user_id: u32,
    stream_id: WireIdentifier,
    name: &str,
    partitions_count: u32,
    options: WireOptions,
) -> Message<RoutedRequestHeader> {
    let body = CreateTopicRequest {
        stream_id,
        partitions_count,
        name: WireName::new(name).unwrap(),
        options,
    }
    .to_bytes();
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    {
        let slice = message.as_mut_slice();
        slice[header_size..total].copy_from_slice(&body);
        let header =
            bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size]);
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::CreateTopic,
            size: u32::try_from(total).unwrap(),
            client,
            session: 1,
            request: 1,
            user_id: wire_user_id,
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    }
    message
}

fn placement_metadata() -> IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux> {
    placement_metadata_with_bus(NoopBus)
}

fn placement_metadata_with_bus<B: MessageBus>(
    bus: B,
) -> IggyMetadata<VsrConsensus<B>, PrepareJournal, (), TestMux> {
    let consensus = VsrConsensus::new(
        1,
        0,
        3,
        server_common::sharding::METADATA_GROUP,
        bus,
        LocalPipeline::new(),
    );
    consensus.init();
    let metadata = IggyMetadata::new(Some(consensus), None, None, None, TestMux::default(), None);
    for client in 1..=3 {
        metadata
            .client_table
            .borrow_mut()
            .commit_register(client, 0, [0x5a; 32], register_reply(client, 1))
            .unwrap();
    }
    metadata
}

/// Bus that records the client id of every `send_to_client`.
#[derive(Debug, Default)]
struct ClientSendSpyBus {
    client_sends: RefCell<Vec<u128>>,
    client_replies: RefCell<Vec<BusMessage>>,
}

#[allow(clippy::future_not_send)]
impl MessageBus for ClientSendSpyBus {
    fn track_background(&self, _handle: JoinHandle<()>) {}
    async fn send_to_client(
        &self,
        client_id: u128,
        data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        self.client_sends.borrow_mut().push(client_id);
        self.client_replies.borrow_mut().push(data.into());
        Ok(())
    }
    async fn send_to_replica(
        &self,
        _replica: u8,
        _data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        Ok(())
    }
    fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
}

const TOKEN_OWNER: u32 = 7;

const TOKEN_NAME: &str = "token";

fn token_create(name: &str) -> CreatePersonalAccessTokenRequest {
    CreatePersonalAccessTokenRequest {
        user_id: TOKEN_OWNER,
        name: WireName::new(name).unwrap(),
        expiry: 0,
        token_hash: [b'a'; PAT_TOKEN_HASH_BYTES],
    }
}

/// Slab ids of `users_with_topic_manager`: root takes 0.
const TOPIC_MANAGER: u32 = 1;

const UNGRANTED: u32 = 2;

/// Root, then `TOPIC_MANAGER` with `manage_topics` on stream 0, then
/// `UNGRANTED` with no permissions.
fn users_with_topic_manager() -> Users {
    let mut inner = UsersInner::new();
    let timestamp = IggyTimestamp::now();
    let no_grants = WireGlobalPermissions {
        manage_servers: false,
        read_servers: false,
        manage_users: false,
        read_users: false,
        manage_streams: false,
        read_streams: false,
        manage_topics: false,
        read_topics: false,
        poll_messages: false,
        send_messages: false,
    };
    for (username, streams) in [
        ("iggy", Vec::new()),
        (
            "manager",
            vec![WireStreamPermissions {
                stream_id: 0,
                manage_stream: false,
                read_stream: false,
                manage_topics: true,
                read_topics: false,
                poll_messages: false,
                send_messages: false,
                topics: Vec::new(),
            }],
        ),
        ("ungranted", Vec::new()),
    ] {
        let reply = StateHandler::apply(
            &CreateUserRequest {
                username: WireName::new(username).unwrap(),
                password: "hash".to_string(),
                status: UserStatus::Active.as_code(),
                permissions: Some(WirePermissions {
                    global: no_grants.clone(),
                    streams,
                }),
                options: WireOptions::empty(),
            },
            &mut inner,
            timestamp,
        );
        assert_eq!(reply.code, 0, "fixture user {username} must be created");
    }
    inner.into()
}

/// Stream 0 holding one topic with one partition.
fn stream_with_one_partition() -> StreamsInner {
    stream_with_one_partition_in_view(0)
}

fn stream_with_one_partition_in_view(view: u32) -> StreamsInner {
    let mut inner = StreamsInner::new();
    let _ = StateHandler::apply(
        &CreateStreamRequest {
            name: WireName::new("stream").unwrap(),
            options: WireOptions::empty(),
        },
        &mut inner,
        IggyTimestamp::now(),
    );
    create_topic_in_view(&mut inner, view);
    inner
}

/// Topic "existing" in stream 0, with one partition created in `view`.
fn create_topic_in_view(inner: &mut StreamsInner, view: u32) {
    let _ = StateHandler::apply(
        &PersistedCreateTopicRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(0),
                partitions_count: 1,
                name: WireName::new("existing").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: 0,
                consensus_group_id: 1,
                initial_view: view,
                members: Vec::new(),
            }],
        },
        inner,
        IggyTimestamp::now(),
    );
}

/// Committed-reply fixture shaped like the commit path's output: a result
/// section carrying `code`, no payload.
fn committed_reply(
    client: u128,
    request: u64,
    operation: Operation,
    code: u32,
) -> Message<ReplyHeader> {
    let mut body = bytes::BytesMut::new();
    body.extend_from_slice(&1u32.to_le_bytes());
    body.extend_from_slice(&0u32.to_le_bytes());
    body.extend_from_slice(&code.to_le_bytes());
    let header_size = size_of::<ReplyHeader>();
    let total = header_size + body.len();
    let mut reply = Message::<ReplyHeader>::new(total);
    {
        let slice = reply.as_mut_slice();
        slice[header_size..total].copy_from_slice(&body);
        let header = bytemuck::checked::from_bytes_mut::<ReplyHeader>(&mut slice[..header_size]);
        *header = ReplyHeader {
            client,
            request,
            commit: request,
            size: u32::try_from(total).unwrap(),
            command: Command::Reply,
            operation,
            ..Default::default()
        };
    }
    reply
}

fn pat_request(
    client: u128,
    request: u64,
    operation: Operation,
    body: &[u8],
) -> Message<RoutedRequestHeader> {
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    {
        let slice = message.as_mut_slice();
        slice[header_size..total].copy_from_slice(body);
        let header =
            bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size]);
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation,
            size: u32::try_from(total).unwrap(),
            client,
            session: 1,
            request,
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    }
    message
}

fn create_stream_request(client: u128, request: u64, name: &str) -> Message<RoutedRequestHeader> {
    create_stream_request_with(client, request, name, WireOptions::empty())
}

fn create_stream_request_with(
    client: u128,
    request: u64,
    name: &str,
    options: WireOptions,
) -> Message<RoutedRequestHeader> {
    let body = iggy_binary_protocol::requests::streams::CreateStreamRequest {
        name: WireName::new(name).unwrap(),
        options,
    }
    .to_bytes();
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + body.len();
    let mut message = Message::<RoutedRequestHeader>::new(total);
    {
        let slice = message.as_mut_slice();
        slice[header_size..total].copy_from_slice(&body);
        let header =
            bytemuck::checked::from_bytes_mut::<RoutedRequestHeader>(&mut slice[..header_size]);
        *header = RoutedRequestHeader {
            command: Command::Request,
            operation: Operation::CreateStream,
            size: u32::try_from(total).unwrap(),
            client,
            session: 1,
            request,
            user_id: 0,
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    }
    message
}

type JobMetadata =
    IggyMetadata<VsrConsensus<NoopBus>, PrepareJournal, (), TestMux, CheckpointSuperblock>;

type JobHandles = Rc<RefCell<Vec<compio::runtime::JoinHandle<()>>>>;

/// Journal slots of the checkpoint job tests: a job starts at
/// [`JOB_TRIGGER_OP`] committed ops, the margin path at [`JOB_MARGIN_OP`]
/// journaled ones.
const JOB_SLOTS: usize = 256;

const JOB_TRIGGER_OP: u64 = JOB_SLOTS as u64 / CHECKPOINT_JOB_TRIGGER_DIVISOR;

const JOB_MARGIN_OP: u64 = (JOB_SLOTS - SnapshotCoordinator::<()>::CHECKPOINT_MARGIN) as u64;

const JOB_CLIENT: u128 = 1;

/// Replica `replica` of `replica_count` on a [`JOB_SLOTS`] journal, with a
/// session for [`JOB_CLIENT`] and a spawner that keeps each job's task so the
/// test can await it.
#[allow(clippy::future_not_send)]
async fn job_metadata(
    dir: &Path,
    replica: u8,
    replica_count: u8,
    superblock: Option<Rc<CheckpointSuperblock>>,
) -> (Rc<JobMetadata>, JobHandles) {
    let metadata_dir = dir.join(crate::impls::METADATA_DIR);
    std::fs::create_dir_all(&metadata_dir).unwrap();
    let journal = PrepareJournal::open_with_slots(&metadata_dir.join("journal.wal"), 0, JOB_SLOTS)
        .await
        .unwrap();
    let consensus = VsrConsensus::new(
        1,
        replica,
        replica_count,
        server_common::sharding::METADATA_GROUP,
        NoopBus,
        LocalPipeline::new(),
    );
    consensus.init();
    let md = Rc::new(IggyMetadata::new(
        Some(consensus),
        Some(journal),
        None,
        superblock,
        TestMux::default(),
        Some(dir.to_path_buf()),
    ));
    md.client_table
        .borrow_mut()
        .commit_register(JOB_CLIENT, 0, [0x5a; 32], register_reply(JOB_CLIENT, 1))
        .unwrap();
    let jobs = JobHandles::default();
    let spawned = Rc::clone(&jobs);
    let weak = Rc::downgrade(&md);
    md.set_checkpoint_spawner(Some(Rc::new(move |job| {
        let weak = weak.clone();
        spawned
            .borrow_mut()
            .push(compio::runtime::spawn(async move {
                if let Some(md) = weak.upgrade() {
                    md.run_checkpoint_job(job).await;
                }
            }));
    })));
    COMPLETED_CHECKPOINTS.set(0);
    LAST_COMPLETED_CHECKPOINT.set(None);
    (md, jobs)
}

fn job_prepare(md: &JobMetadata, op: u64) -> Message<PrepareHeader> {
    md.prepare_request(create_stream_request(JOB_CLIENT, op, &format!("s{op}")))
        .unwrap()
}

fn primary_prepare(md: &JobMetadata, op: u64) -> Message<PrepareHeader> {
    let prepare = job_prepare(md, op);
    md.consensus
        .as_ref()
        .unwrap()
        .pipeline_message(PlaneKind::Metadata, &prepare);
    prepare
}

#[allow(clippy::future_not_send)]
async fn ack_self(md: &JobMetadata) {
    let mut loopback = Vec::new();
    md.consensus
        .as_ref()
        .unwrap()
        .drain_loopback_into(&mut loopback);
    for message in loopback {
        md.on_ack(message.try_into_typed::<PrepareOkHeader>().unwrap())
            .await;
    }
}

/// Replicate and commit `ops` one by one on a single-replica primary.
#[allow(clippy::future_not_send)]
async fn commit_on_primary(md: &JobMetadata, ops: std::ops::RangeInclusive<u64>) {
    for op in ops {
        md.on_replicate(primary_prepare(md, op)).await;
        ack_self(md).await;
    }
}

fn journal_floor(md: &JobMetadata) -> u64 {
    md.journal.as_ref().unwrap().handle().snapshot_op()
}

fn journaled(md: &JobMetadata, op: u64) -> bool {
    md.journal
        .as_ref()
        .unwrap()
        .handle()
        .header(usize::try_from(op).unwrap())
        .is_some()
}

fn session_users() -> Users {
    const LAST_USER: u32 = 9;
    let mut users = UsersInner::new();
    // Created at op 1, the access revision the sessions below prove.
    users.apply_context.metadata_op = 1;
    for user_id in 0..=LAST_USER {
        let created = StateHandler::apply(
            &CreateUserRequest {
                username: WireName::new(format!("session-user-{user_id}")).unwrap(),
                password: "hash".to_owned(),
                status: UserStatus::Active.as_code(),
                permissions: None,
                options: WireOptions::empty(),
            },
            &mut users,
            IggyTimestamp::from(1),
        );
        assert_eq!(created.code, 0);
    }
    users.into()
}

const CERTIFIED_VIEW: u32 = 0;

/// The transferred snapshot's op, below the certified head.
const TRANSFER_FLOOR: u64 = 2;

/// The unvouched boundary is removed too. A durable snapshot can anchor the
/// certificate through that floor; without it, only the retained WAL can.
const fn transfer_restart(coordinated: bool) -> (HistoryRecovery, Option<u64>) {
    (
        HistoryRecovery::Certified {
            view: CERTIFIED_VIEW,
            truncate_from: Some(if coordinated {
                TRANSFER_FLOOR + 1
            } else {
                TRANSFER_FLOOR
            }),
        },
        Some(TRANSFER_FLOOR - 1),
    )
}
