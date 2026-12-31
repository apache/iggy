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

//! Shared harness for the dispatch tree's unit tests: the [`SpyBus`] records
//! client- and replica-bound frames instead of writing to sockets, and the
//! builders below assemble minimal shards and wire frames.

#![expect(
    unused_results,
    clippy::let_underscore_must_use,
    clippy::let_underscore_untyped,
    reason = "test code discards the results that it does not assert on and drops the values that \
              it does not check with `let _`"
)]

use bytes::Bytes;
use consensus::client_table::SessionAttachment;
use consensus::{LocalPipeline, MetadataHandle, PlaneKind, VsrAction, VsrConsensus};
use futures::channel::oneshot;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest,
};
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::requests::users::CreateUserRequest;
use iggy_binary_protocol::{
    Command, CommitReplyEntry, Operation, PrepareHeader, ReplyHeader, RoutedRequestHeader,
    WireEncode, WireGlobalPermissions, WireIdentifier, WireName, WireOptions, WirePermissions,
    WireStreamPermissions,
};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{
    EncryptorKind, GeoMode, ServerKeyContext, TopicCreateOptions, TopicType, UserStatus, variadic,
};
use journal::prepare_journal::PrepareJournal;
use message_bus::client_listener::RequestHandler;
use message_bus::fd_transfer::DupedFd;
use message_bus::installer::ConnectionInstaller;
use message_bus::installer::conn_info::ClientConnMeta;
use message_bus::replica::listener::MessageHandler;
use message_bus::{
    BusMessage, ClientConnectionLostFn, ConnectionLostFn, ConnectionPermit, ConnectionRegistry,
    InstanceToken, JoinHandle, MessageBus, ReplicaForwardFn, ReplicaHandshakeDoneFn, ReplicaLinkId,
    SendError, SharedTlsServerConfig,
};
use metadata::impls::metadata::{IggySnapshot, StreamsFrontend};
use metadata::stm::StateMachine as _;
use metadata::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};
use metadata::stm::result::ApplyReply;
use metadata::stm::shadow::ShadowTopicRequest;
use metadata::stm::stream::Streams;
use metadata::stm::user::Users;
use metadata::{IggyMetadata, MuxStateMachine};
use partitions::{IggyPartitions, PartitionPathLayout, PartitionsConfig};
use server_common::iobuf::{Frozen, Owned};
use server_common::send_messages::{
    COMMAND_HEADER_SIZE, IggyMessage, IggyMessageHeader, IggyMessages, PREPARE_SPLIT_POINT,
    SendMessagesOwned, encrypt_batch_request,
};
use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};
use server_common::{MESSAGE_ALIGN, Message};
use shard::shards_table::{PapayaShardsTable, ShardsTable};
use shard::{IggyShard, PartitionConsensusConfig, ReplicaTopology, ShardIdentity};
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::mem::size_of;
use std::rc::Rc;
use std::sync::{Arc, OnceLock};
use std::time::Instant;

pub type TestMux = MuxStateMachine<variadic!(Users, Streams)>;
pub type TestShard = IggyShard<SpyBus, PrepareJournal, IggySnapshot, TestMux, PapayaShardsTable>;
/// `(target client id, reply frame bytes)` per accepted instance-addressed send.
pub type RecordedReplies = Rc<RefCell<Vec<(u128, Vec<u8>)>>>;
/// `(target replica id, frame bytes)` per `send_to_replica` call.
pub type RecordedReplicaSends = Rc<RefCell<Vec<(u8, Vec<u8>)>>>;

fn spy_monotonic_origin() -> &'static Instant {
    static ORIGIN: OnceLock<Instant> = OnceLock::new();
    ORIGIN.get_or_init(Instant::now)
}

/// Records every client-bound reply and replica-bound frame (target +
/// bytes) instead of writing to a socket, and counts connection-lost hook
/// installs; everything else is a no-op. The two `ShellBus` halves are
/// stubbed.
#[derive(Debug, Clone, Default)]
pub struct SpyBus {
    pub client_replies: RecordedReplies,
    pub replica_sends: RecordedReplicaSends,
    pub replica_send_capacity: Rc<Cell<Option<usize>>>,
    pub spawned: Rc<Cell<usize>>,
    /// Installs of the client connection-lost hook, one per handler built
    /// on this bus.
    pub connection_lost_hooks: Rc<Cell<usize>>,
    /// Resolve [`MessageBus::sleep`] immediately instead of arming a real
    /// timer. The register forward budget of five seconds and the default
    /// lifecycle relay wait of 1.5 s are too long to wait for in a unit test,
    /// and too long to shorten in production for one.
    pub instant_timers: Rc<Cell<bool>>,
    /// Holds the next [`MessageBus::sleep`], whatever its duration, until the
    /// test sends on or drops the paired sender. Wins over `instant_timers`.
    pub held_timer: Rc<RefCell<Option<oneshot::Receiver<()>>>>,
    /// Never resolve [`MessageBus::sleep`], so a wall-clock budget raced
    /// against it never cuts the work short and only its own bounds end it.
    /// Wins over `instant_timers`.
    pub frozen_timers: Rc<Cell<bool>>,
    /// Every [`MessageBus::sleep`] duration, in call order.
    pub sleeps: Rc<RefCell<Vec<std::time::Duration>>>,
    /// Pins [`MessageBus::realtime_micros`]. `None` reads the system clock.
    pub realtime: Rc<Cell<Option<u64>>>,
    /// Pins the monotonic clock when a test also controls the bus timers.
    pub monotonic: Rc<Cell<Option<u64>>>,
    /// One installation per client connection, as the production registry
    /// keeps them. [`ConnectionInstaller::client_instance`] opens one on
    /// first sight, so every client is connected until
    /// [`Self::reconnect_client`] replaces its connection.
    pub client_installs: Rc<ConnectionRegistry<u128>>,
}

impl SpyBus {
    /// Replace the connection installed under `client_id`, as when a client
    /// reconnects under the same id: replies addressed to the previous
    /// installation are refused from now on.
    pub fn reconnect_client(&self, client_id: u128) {
        self.client_installs.remove(client_id);
        assert!(
            self.client_installs.insert_in_process(client_id).is_some(),
            "the removed client id is free"
        );
    }

    /// Decode the single frame this bus sent to a replica.
    pub fn sole_replica_send<H: iggy_binary_protocol::ConsensusHeader>(&self) -> (u8, H) {
        let sends = self.replica_sends.borrow();
        assert_eq!(sends.len(), 1, "expected exactly one replica-bound frame");
        let (target, frame) = &sends[0];
        let mut aligned = server_common::iobuf::Owned::<MESSAGE_ALIGN>::zeroed(frame.len());
        aligned.as_mut_slice().copy_from_slice(frame);
        let header = *bytemuck::checked::try_from_bytes::<H>(&aligned.as_slice()[..size_of::<H>()])
            .expect("replica frame decodes into the expected header");
        (*target, header)
    }
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the spy bus records each replica frame in memory and refuses every client frame, \
              so its sends have nothing to await"
)]
impl MessageBus for SpyBus {
    fn spawn(&self, future: impl Future<Output = ()> + 'static) {
        self.spawned.set(self.spawned.get() + 1);
        compio::runtime::spawn(future).detach();
    }

    fn track_background(&self, _handle: JoinHandle<()>) {}
    async fn send_to_client(
        &self,
        client_id: u128,
        _data: impl Into<BusMessage>,
    ) -> Result<(), SendError> {
        Err(SendError::ClientNotFound(client_id))
    }
    async fn send_to_replica(
        &self,
        replica: u8,
        data: Frozen<MESSAGE_ALIGN>,
    ) -> Result<(), SendError> {
        if self
            .replica_send_capacity
            .get()
            .is_some_and(|capacity| self.replica_sends.borrow().len() >= capacity)
        {
            return Err(SendError::Backpressure);
        }
        self.replica_sends
            .borrow_mut()
            .push((replica, data.as_slice().to_vec()));
        Ok(())
    }
    async fn sleep(&self, duration: std::time::Duration) {
        self.sleeps.borrow_mut().push(duration);
        let held = self.held_timer.borrow_mut().take();
        if let Some(release) = held {
            let _ = release.await;
        } else if self.frozen_timers.get() {
            std::future::pending::<()>().await;
        } else if !self.instant_timers.get() {
            compio::time::sleep(duration).await;
        }
    }
    fn realtime_micros(&self) -> u64 {
        self.realtime
            .get()
            .unwrap_or_else(|| iggy_common::IggyTimestamp::now().as_micros())
    }
    fn monotonic_micros(&self) -> u64 {
        self.monotonic.get().unwrap_or_else(|| {
            u64::try_from(spy_monotonic_origin().elapsed().as_micros()).unwrap_or(u64::MAX)
        })
    }
    fn monotonic_now(&self) -> Instant {
        self.monotonic.get().map_or_else(Instant::now, |micros| {
            *spy_monotonic_origin() + std::time::Duration::from_micros(micros)
        })
    }
    fn set_connection_lost_fn(&self, _f: ConnectionLostFn) {}
    fn set_replica_forward_fn(&self, _f: ReplicaForwardFn) {}
}

#[expect(
    clippy::unused_async_trait_impl,
    reason = "the spy bus records each client reply in memory, so its send has nothing to await"
)]
impl ConnectionInstaller for SpyBus {
    fn install_replica_inbound_fd(
        &self,
        _fd: DupedFd,
        _link: ReplicaLinkId,
        _deadline: Instant,
        _on_message: MessageHandler,
        _on_done: ReplicaHandshakeDoneFn,
    ) {
    }
    fn install_replica_outbound_fd(
        &self,
        _fd: DupedFd,
        _link: ReplicaLinkId,
        _on_message: MessageHandler,
        _on_done: ReplicaHandshakeDoneFn,
    ) {
    }
    fn replica_inbound_handshake_done(&self, _slot: u64, _link: ReplicaLinkId) {}
    fn replica_outbound_handshake_done(&self, _link: ReplicaLinkId) {}
    fn replica_link_closed(&self, _link: ReplicaLinkId) {}
    fn close_replica_link(&self, _link: ReplicaLinkId) {}
    fn install_client_fd(
        &self,
        _fd: DupedFd,
        _meta: ClientConnMeta,
        _permit: ConnectionPermit,
        _on_request: RequestHandler,
    ) {
    }
    fn install_client_ws_fd(
        &self,
        _fd: DupedFd,
        _meta: ClientConnMeta,
        _permit: ConnectionPermit,
        _on_request: RequestHandler,
    ) {
    }
    fn install_client_tcp_tls_fd(
        &self,
        _fd: DupedFd,
        _meta: ClientConnMeta,
        _config: SharedTlsServerConfig,
        _permit: ConnectionPermit,
        _on_request: RequestHandler,
    ) {
    }
    fn install_client_wss_fd(
        &self,
        _fd: DupedFd,
        _meta: ClientConnMeta,
        _config: SharedTlsServerConfig,
        _permit: ConnectionPermit,
        _on_request: RequestHandler,
    ) {
    }
    fn client_meta(&self, _client_id: u128) -> Option<Rc<ClientConnMeta>> {
        None
    }
    fn set_client_connection_lost_fn(&self, _f: ClientConnectionLostFn) {
        self.connection_lost_hooks
            .set(self.connection_lost_hooks.get() + 1);
    }
    fn client_instance(&self, client_id: u128) -> Option<InstanceToken> {
        self.client_installs
            .instance(client_id)
            .or_else(|| self.client_installs.insert_in_process(client_id))
    }
    async fn send_to_client_instance(
        &self,
        client_id: u128,
        instance: Option<InstanceToken>,
        message: BusMessage,
    ) -> Result<(), SendError> {
        if instance.is_none() || self.client_installs.instance(client_id) != instance {
            return Err(SendError::ClientNotFound(client_id));
        }
        self.client_replies
            .borrow_mut()
            .push((client_id, message.into_contiguous().as_slice().to_vec()));
        Ok(())
    }
}

/// Consensus incarnations standing for two successive boots of one node, as
/// far apart as the random draw at bootstrap makes them.
pub const FIRST_BOOT: u128 = 0x5EED_0001;
pub const SECOND_BOOT: u128 = 0x9E37_79B9_7F4A_7C15;

/// `reserved_codes_remain_unknown` pins 131 as never reused, so a new
/// operation cannot claim it.
pub const UNDECLARED_OPERATION: u8 = 131;

/// Shard 0 carrying a metadata consensus group of `replica_count`
/// replicas in which this node is `replica`. No journal: every test using
/// it either never proposes, or is a backup that cannot.
///
/// `incarnation` stands for one boot of this node: the shard seeds its
/// forward-nonce counter from it, so passing a different value models a
/// restart.
pub fn test_shard(bus: &SpyBus, replica: u8, replica_count: u8, incarnation: u128) -> TestShard {
    test_shard_with_key_context(bus, replica, replica_count, incarnation, Arc::default())
}

/// Give a metadata primary of several voters its quorum lease, through one
/// backup that answers its heartbeat.
pub fn acknowledge_heartbeat<B: MessageBus>(consensus: &VsrConsensus<B>) {
    for _ in 0..16 {
        consensus.tick_clock().advance();
        for action in consensus.tick(PlaneKind::Metadata) {
            if let VsrAction::SendCommit {
                view,
                group,
                timestamp_monotonic,
                ..
            } = action
            {
                consensus.handle_commit_reply(&CommitReplyEntry::new(
                    group,
                    0,
                    view,
                    timestamp_monotonic,
                    1,
                    consensus.configuration_epoch(),
                ));
            }
        }
        if consensus.has_quorum_lease() {
            return;
        }
    }
    panic!("one backup must establish the quorum lease");
}

pub async fn journaled_shard(bus: &SpyBus, directory: &std::path::Path) -> TestShard {
    let mut shard = test_shard(bus, 0, 1, FIRST_BOOT);
    shard.plane.metadata_mut().journal = Some(
        PrepareJournal::open(&directory.join("journal.wal"), 0)
            .await
            .unwrap(),
    );
    shard
}

/// The topic name fills the last bytes of a revision 16 prepare after the
/// primary adds the derived options and the single partition assignment.
pub async fn assert_shadow_topic_at_frame_limit(
    stream: ShadowTopicRequest,
    topic: ShadowTopicRequest,
) {
    const FRAME_LIMIT: usize = 1024;
    let directory = tempfile::tempdir().unwrap();
    let shard = Box::pin(journaled_shard(&SpyBus::default(), directory.path())).await;
    let metadata = shard.plane.metadata();
    // What the first readiness report of this sole voter says.
    metadata.observe_replica_readiness(&[true], 0, 0, None);
    for request in [stream, topic] {
        assert_eq!(
            metadata
                .submit_shadow_topic_in_process(request, FRAME_LIMIT)
                .await,
            Ok(0)
        );
    }
    let headers = metadata.journal.as_ref().unwrap().iter_headers_from(0);
    assert_eq!(headers.last().unwrap().size as usize, FRAME_LIMIT);
}

/// [`test_shard`] holding `key_context` as its server keys.
pub fn test_shard_with_key_context(
    bus: &SpyBus,
    replica: u8,
    replica_count: u8,
    incarnation: u128,
    key_context: Arc<ServerKeyContext>,
) -> TestShard {
    build_test_shard(
        bus,
        replica,
        replica_count,
        incarnation,
        key_context,
        Arc::default(),
    )
}

pub fn test_shard_with_frontier(
    bus: &SpyBus,
    replica: u8,
    replica_count: u8,
    incarnation: u128,
    frontier: Arc<metadata::AppliedFrontier>,
) -> TestShard {
    build_test_shard(
        bus,
        replica,
        replica_count,
        incarnation,
        Arc::default(),
        frontier,
    )
}

fn build_test_shard(
    bus: &SpyBus,
    replica: u8,
    replica_count: u8,
    incarnation: u128,
    key_context: Arc<ServerKeyContext>,
    frontier: Arc<metadata::AppliedFrontier>,
) -> TestShard {
    let consensus = VsrConsensus::new(
        1,
        replica,
        replica_count,
        server_common::sharding::METADATA_GROUP,
        bus.clone(),
        LocalPipeline::new(),
    );
    consensus.set_incarnation(incarnation);
    consensus.init();
    let metadata: IggyMetadata<_, PrepareJournal, IggySnapshot, TestMux> =
        IggyMetadata::new(Some(consensus), None, None, None, TestMux::default(), None)
            .with_applied_frontier(frontier);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 1,
            size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: true,
            segment_size: iggy_common::IggyByteSize::from(1_048_576_u64),
            preallocate_segments: false,
            key_context,
            path_layout: PartitionPathLayout::default(),
        },
    );
    TestShard::without_inbox(
        ShardIdentity::new(0, "dispatch-test".to_string()),
        bus.clone(),
        metadata,
        partitions,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(replica, replica_count), bus.clone()),
    )
}

/// Minimal committed `Register` reply for `ClientTable::commit_register`
/// (reads only `client` and `commit`).
pub fn register_reply(client: u128, session: u64) -> Message<ReplyHeader> {
    let header_size = size_of::<ReplyHeader>();
    let mut reply = Message::<ReplyHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<ReplyHeader>(
        &mut reply.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes are a valid ReplyHeader");
    *header = ReplyHeader {
        client,
        request: 0,
        commit: session,
        command: Command::Reply,
        operation: Operation::Register,
        ..Default::default()
    };
    reply
}

/// A stored batch record holding two messages, encrypted the way the primary
/// encrypts at ingestion when `encryptor` is set, plaintext otherwise.
pub fn stored_batch_record(encryptor: Option<&EncryptorKind>) -> Frozen<MESSAGE_ALIGN> {
    let namespace = IggyNamespace::new(1, 1, 3);
    let mut messages = IggyMessages::with_capacity(2);
    for (id, payload) in [(7u128, &b"first-payload"[..]), (8, &b"second-payload"[..])] {
        messages.push(IggyMessage {
            header: IggyMessageHeader {
                id,
                origin_timestamp: 1_000,
                ..Default::default()
            },
            payload: Bytes::copy_from_slice(payload),
            user_headers: None,
        });
    }
    let owned = SendMessagesOwned::from_messages(namespace, &messages).expect("build batch");
    let header_size = size_of::<RoutedRequestHeader>();
    let total = header_size + owned.header.total_size();
    let mut buffer = Owned::<MESSAGE_ALIGN>::zeroed(total);
    {
        let header: &mut RoutedRequestHeader =
            bytemuck::checked::try_from_bytes_mut(&mut buffer.as_mut_slice()[..header_size])
                .expect("zeroed bytes form a valid RoutedRequestHeader");
        header.command = Command::Request;
        header.operation = Operation::SendMessages;
        header.client = 1;
        header.session = 1;
        header.request = 1;
        header.size = u32::try_from(total).expect("size fits u32");
    }
    let bytes = buffer.as_mut_slice();
    owned
        .header
        .encode_into(&mut bytes[header_size..header_size + COMMAND_HEADER_SIZE]);
    bytes[PREPARE_SPLIT_POINT..].copy_from_slice(&owned.blob);
    let canonical = Message::try_from(buffer).expect("request message is valid");
    let stored = match encryptor {
        Some(encryptor) => encrypt_batch_request(canonical, encryptor).expect("encrypt batch"),
        None => canonical,
    };
    let record = &stored.as_slice()[header_size..stored.header().size as usize];
    Owned::<MESSAGE_ALIGN>::copy_from_slice(record).into()
}

pub fn request_message(
    operation: Operation,
    client: u128,
    session: u64,
    request: u64,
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
            size: u32::try_from(total).expect("test request fits u32"),
            client,
            session,
            request,
            user_id: 0,
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    }
    message
}

/// Raw prepare for the sibling op, standing in for the crate-private
/// `prepare_request` projection. `user_id` 0 skips the in-apply RBAC
/// gate (server-originated convention), so the op applies cleanly.
pub fn prepare_message(
    operation: Operation,
    client: u128,
    request: u64,
    body: &[u8],
) -> Message<PrepareHeader> {
    let header_size = size_of::<PrepareHeader>();
    let total = header_size + body.len();
    let mut message = Message::<PrepareHeader>::new(total);
    {
        let slice = message.as_mut_slice();
        slice[header_size..total].copy_from_slice(body);
        let header = bytemuck::checked::from_bytes_mut::<PrepareHeader>(&mut slice[..header_size]);
        *header = PrepareHeader {
            command: Command::Prepare,
            operation,
            size: u32::try_from(total).expect("test prepare fits u32"),
            op: 1,
            view: 0,
            client,
            request,
            user_id: 0,
            session: 1,
            retry_capacity: u32::try_from(consensus::CLIENTS_TABLE_MAX).unwrap(),
            group: server_common::sharding::METADATA_GROUP,
            ..Default::default()
        };
    }
    // A real identity, not a placeholder: `on_replicate` recomputes it before the
    // prepare reaches the WAL, so an arbitrary value reads as transit corruption.
    consensus::seal_prepare_checksum(message)
}

/// The client that issues the setup operations below.
const VSR_CLIENT_ID: u128 = 1;

/// The consensus group of partition 0. Each later partition takes the next
/// group.
const FIRST_PARTITION_GROUP: u64 = 1;

/// Creates one stream with one single-partition topic, and returns the
/// namespace of its partition. No route names the partition yet.
pub fn create_one_partition(shard: &TestShard) -> IggyNamespace {
    create_one_partition_in(&shard.plane.metadata().mux_stm)
}

/// [`create_one_partition`] on the metadata state machine of any shard.
pub fn create_one_partition_in(mux_stm: &TestMux) -> IggyNamespace {
    create_partitions_in(mux_stm, 1)[0]
}

/// Creates one stream with one topic of `count` partitions, and returns the
/// namespaces of its partitions in partition order. No route names them yet.
pub fn create_partitions_in(mux_stm: &TestMux, count: u32) -> Vec<IggyNamespace> {
    mux_stm.users().ensure_root_user("iggy", "hash");
    mux_stm
        .update(prepare_message(
            Operation::CreateStream,
            VSR_CLIENT_ID,
            1,
            &CreateStreamRequest {
                name: WireName::new("stream").unwrap(),
                options: WireOptions::empty(),
            }
            .to_bytes(),
        ))
        .unwrap();
    mux_stm
        .update(prepare_message(
            Operation::CreateTopicWithAssignments,
            VSR_CLIENT_ID,
            2,
            &CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    partitions_count: count,
                    name: WireName::new("topic").unwrap(),
                    options: WireOptions::empty(),
                },
                derived_options: WireOptions::empty(),
                partitions: (0..count)
                    .map(|partition_id| CreatedPartitionAssignment {
                        initial_view: 0,
                        partition_id,
                        consensus_group_id: FIRST_PARTITION_GROUP + u64::from(partition_id),
                        members: Vec::new(),
                    })
                    .collect(),
                initial_segments_count: 1,
            }
            .to_bytes(),
        ))
        .unwrap();
    (0..count)
        .map(|partition_id| {
            mux_stm
                .streams()
                .namespace_from_partition(
                    &WireIdentifier::numeric(0),
                    &WireIdentifier::numeric(0),
                    partition_id,
                )
                .unwrap()
        })
        .collect()
}

/// [`create_one_partition`] with the partition routed to shard 0, so
/// authorization and resolution let a read reach the owner inbox.
pub fn route_one_partition(shard: &TestShard) -> IggyNamespace {
    route_partitions(shard, 1)[0]
}

/// [`create_partitions_in`] on `shard`, with every partition routed to
/// shard 0.
pub fn route_partitions(shard: &TestShard, count: u32) -> Vec<IggyNamespace> {
    route_partitions_to(shard, count, 0)
}

/// [`route_partitions`] to the shard `owner`.
pub fn route_partitions_to(shard: &TestShard, count: u32, owner: u16) -> Vec<IggyNamespace> {
    let namespaces = create_partitions_in(&shard.plane.metadata().mux_stm, count);
    for namespace in &namespaces {
        shard
            .shards_table()
            .insert(*namespace, PartitionLocation::new(ShardId::new(owner), 0));
    }
    namespaces
}

/// Registers `client_id` as the root user and attaches `session`, the
/// state of a bound TCP connection.
pub fn attach_root_session(shard: &TestShard, client_id: u128, session: u64) -> SessionAttachment {
    let mut table = shard.plane.metadata().client_table.borrow_mut();
    table
        .commit_register(
            client_id,
            DEFAULT_ROOT_USER_ID,
            [0x5a; 32],
            register_reply(client_id, session),
        )
        .unwrap();
    table
        .attach_session(client_id, session, DEFAULT_ROOT_USER_ID)
        .unwrap()
}

/// Applies `body` as committed metadata op `op`.
pub fn apply_metadata_op(
    mux_stm: &TestMux,
    op: u64,
    operation: Operation,
    body: &[u8],
) -> ApplyReply {
    mux_stm
        .update(prepare_message(operation, 0, op, body).transmute_header(
            |old, header: &mut iggy_binary_protocol::PrepareHeader| {
                *header = old;
                header.op = op;
            },
        ))
        .unwrap()
}

/// Delete and recreate the topic at the same slab ids through committed metadata operations.
pub fn recreate_topic_in(mux_stm: &TestMux, namespace: IggyNamespace) {
    let apply = |op, operation, body: Bytes| apply_metadata_op(mux_stm, op, operation, &body);
    let deleted = apply(
        4,
        Operation::DeleteTopic,
        DeleteTopicRequest {
            stream_id: WireIdentifier::numeric(namespace.stream_id().try_into().unwrap()),
            topic_id: WireIdentifier::numeric(namespace.topic_id().try_into().unwrap()),
        }
        .to_bytes(),
    );
    assert_eq!(deleted.code, 0);
    let completion = CompleteLifecycleRequest::new(
        4,
        namespace.stream_id().try_into().unwrap(),
        vec![LifecycleCompletion {
            topic_id: namespace.topic_id().try_into().unwrap(),
            partition_id: namespace.partition_id().try_into().unwrap(),
            partition_op: 1,
        }],
    )
    .unwrap();
    let completed = apply(5, Operation::CompleteLifecycle, completion.to_bytes());
    assert_eq!(completed.code, 0);
    let created = apply(
        6,
        Operation::CreateTopicWithAssignments,
        CreateTopicWithAssignmentsRequest {
            request: CreateTopicRequest {
                stream_id: WireIdentifier::numeric(namespace.stream_id().try_into().unwrap()),
                partitions_count: 1,
                name: WireName::new("topic").unwrap(),
                options: WireOptions::empty(),
            },
            derived_options: WireOptions::empty(),
            partitions: vec![CreatedPartitionAssignment {
                partition_id: namespace.partition_id().try_into().unwrap(),
                consensus_group_id: 2,
                initial_view: 0,
                members: Vec::new(),
            }],
            initial_segments_count: 1,
        }
        .to_bytes(),
    );
    assert_eq!(created.code, 0);
}

/// Creates consumer group 0, with no members, in the topic of
/// [`create_one_partition`].
pub fn create_consumer_group(shard: &TestShard) {
    shard
        .plane
        .metadata()
        .mux_stm
        .update(prepare_message(
            Operation::CreateConsumerGroup,
            VSR_CLIENT_ID,
            3,
            &CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(0),
                name: WireName::new("group").unwrap(),
            }
            .to_bytes(),
        ))
        .unwrap();
}

/// Deletes the group of [`create_consumer_group`] and creates it again under
/// its name, so that it gets a new id.
pub fn recreate_consumer_group(shard: &TestShard) {
    const DELETE_OP: u64 = 4;
    const COMPLETE_OP: u64 = 5;
    const CREATE_OP: u64 = 6;
    let mux_stm = &shard.plane.metadata().mux_stm;
    let deleted = apply_metadata_op(
        mux_stm,
        DELETE_OP,
        Operation::DeleteConsumerGroup,
        &DeleteConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            group_id: WireIdentifier::named("group").unwrap(),
        }
        .to_bytes(),
    );
    assert_eq!(deleted.code, 0);
    let completion = CompleteLifecycleRequest::new(
        DELETE_OP,
        0,
        vec![LifecycleCompletion {
            topic_id: 0,
            partition_id: 0,
            partition_op: 1,
        }],
    )
    .unwrap();
    let completed = apply_metadata_op(
        mux_stm,
        COMPLETE_OP,
        Operation::CompleteLifecycle,
        &completion.to_bytes(),
    );
    assert_eq!(completed.code, 0);
    let created = apply_metadata_op(
        mux_stm,
        CREATE_OP,
        Operation::CreateConsumerGroup,
        &CreateConsumerGroupRequest {
            stream_id: WireIdentifier::numeric(0),
            topic_id: WireIdentifier::numeric(0),
            name: WireName::new("group").unwrap(),
        }
        .to_bytes(),
    );
    assert_eq!(created.code, 0);
}

/// The link group of the peer `dc-b` on the topics of
/// [`create_link_group_topics`].
pub const LINK_GROUP: &str = "__link_dc-b";
/// The `geo_link` topic of [`create_link_group_topics`].
pub const LINKED_TOPIC: u32 = 0;
/// The normal topic of [`create_link_group_topics`].
pub const PLAIN_TOPIC: u32 = 1;
/// The user of [`create_link_group_topics`] that reads the stream.
pub const STREAM_READER: u32 = 1;
/// The user of [`create_link_group_topics`] that reads the stream and
/// manages its topics.
pub const TOPIC_MANAGER: u32 = 2;

/// Creates stream 0 with the `geo_link` topic [`LINKED_TOPIC`] and the normal
/// topic [`PLAIN_TOPIC`]. Each topic takes the group [`LINK_GROUP`] as group
/// 0, and the `geo_link` one also the group `readers` as group 1. Creates the
/// users [`STREAM_READER`] and [`TOPIC_MANAGER`].
pub fn create_link_group_topics(mux_stm: &TestMux) {
    mux_stm.users().ensure_root_user("iggy", "hash");
    let mut op = 0;
    let mut commit = |operation: Operation, body: Bytes| {
        op += 1;
        let reply = apply_metadata_op(mux_stm, op, operation, &body);
        assert_eq!(reply.code, 0, "{operation:?}");
    };
    commit(
        Operation::CreateStream,
        CreateStreamRequest {
            name: WireName::new("stream").unwrap(),
            options: WireOptions::empty(),
        }
        .to_bytes(),
    );
    let geo_link = TopicCreateOptions {
        topic_type: Some(TopicType::Geo),
        geo_mode: Some(GeoMode::GeoLink),
        ..TopicCreateOptions::default()
    };
    for (topic_id, name, options) in [
        (LINKED_TOPIC, "linked", geo_link.to_wire().unwrap()),
        (PLAIN_TOPIC, "plain", WireOptions::empty()),
    ] {
        commit(
            Operation::CreateTopicWithAssignments,
            CreateTopicWithAssignmentsRequest {
                request: CreateTopicRequest {
                    stream_id: WireIdentifier::numeric(0),
                    partitions_count: 1,
                    name: WireName::new(name).unwrap(),
                    options,
                },
                derived_options: WireOptions::empty(),
                partitions: vec![CreatedPartitionAssignment {
                    partition_id: 0,
                    consensus_group_id: FIRST_PARTITION_GROUP + u64::from(topic_id),
                    initial_view: 0,
                    members: Vec::new(),
                }],
                initial_segments_count: 1,
            }
            .to_bytes(),
        );
    }
    for (topic_id, name) in [
        (LINKED_TOPIC, LINK_GROUP),
        (LINKED_TOPIC, "readers"),
        (PLAIN_TOPIC, LINK_GROUP),
    ] {
        commit(
            Operation::CreateConsumerGroup,
            CreateConsumerGroupRequest {
                stream_id: WireIdentifier::numeric(0),
                topic_id: WireIdentifier::numeric(topic_id),
                name: WireName::new(name).unwrap(),
            }
            .to_bytes(),
        );
    }
    let read_stream = WireStreamPermissions {
        stream_id: 0,
        manage_stream: false,
        read_stream: true,
        manage_topics: false,
        read_topics: false,
        poll_messages: false,
        send_messages: false,
        topics: Vec::new(),
    };
    for (name, manage_topics) in [("reader", false), ("manager", true)] {
        let mut create = create_reader_request();
        create.username = WireName::new(name).unwrap();
        create.permissions = Some(WirePermissions {
            global: WireGlobalPermissions {
                poll_messages: false,
                ..create.permissions.unwrap().global
            },
            streams: vec![WireStreamPermissions {
                manage_topics,
                ..read_stream.clone()
            }],
        });
        commit(Operation::CreateUser, create.to_bytes());
    }
}

/// A `CreateUser` request for a user that may read server state and poll
/// every stream, and nothing more.
pub fn create_reader_request() -> CreateUserRequest {
    CreateUserRequest {
        username: WireName::new("reader").unwrap(),
        password: "hash".to_owned(),
        status: UserStatus::Active.as_code(),
        permissions: Some(WirePermissions {
            global: WireGlobalPermissions {
                manage_servers: false,
                read_servers: true,
                manage_users: false,
                read_users: false,
                manage_streams: false,
                read_streams: false,
                manage_topics: false,
                read_topics: false,
                poll_messages: true,
                send_messages: false,
            },
            streams: Vec::new(),
        }),
        options: WireOptions::empty(),
    }
}
