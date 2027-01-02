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
    reason = "test code discards the results that it does not assert on and reuses names for each step"
)]

use std::cell::RefCell;
use std::collections::HashSet;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake};

use consensus::{
    ClientTable, Consensus, LocalPipeline, MetadataHandle, PartitionsHandle,
    STATE_TRANSFER_MAX_DECODE_RETRIES, STATE_TRANSFER_MAX_STALL_RETRIES, Sequencer, StateArtifact,
    StateTransferStage, VsrConsensus, artifact_kind, build_reply_message_with,
    encode_state_manifest, seal_prepare_capacity,
};
use iggy_binary_protocol::primitives::permissions::{WireGlobalPermissions, WirePermissions};
use iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest;
use iggy_binary_protocol::requests::system::SessionIdentity;
use iggy_binary_protocol::requests::topics::DeleteTopicRequest;
use iggy_binary_protocol::requests::users::login_register::{
    BIND_SECRET_BYTES, CredentialProof, RegisterRequest,
};
use iggy_binary_protocol::requests::users::{CreateUserRequest, UpdatePermissionsRequest};
use iggy_binary_protocol::{
    AckLevel, CommitEntry, CommitHeader, HeartbeatState, PrepareOkHeader, RepairRangeReplyHeader,
    ReplyHeader, RequestPreparesHeader, RequestStateChunkHeader, RequestStateTransferHeader,
    RoutedRequestHeader, StartViewChangeHeader, StateChunkHeader, StateTransferTargetHeader,
    WireConsumer,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, Operation, PrepareHeader, WireEncode, WireIdentifier, WireName,
    WireOptions,
};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{IggyError, IggyTimestamp, PartitionStats, PollingStrategy, UserStatus};
use journal::Journal;
use journal::prepare_journal::PrepareJournal;
use message_bus::IggyMessageBus;
use metadata::impls::METADATA_DIR;
use metadata::impls::metadata::{IggySnapshot, StreamsFrontend, checkpoint_checksum};
use metadata::stm::StateMachine;
use metadata::stm::consumer_group::{ConsumerGroup, ConsumerGroupMember, JoinConsumerGroupRequest};
use metadata::stm::segment::StreamSegmentRef;
use metadata::stm::snapshot::{FillSnapshot, MetadataSnapshot};
use metadata::stm::stamped_slab::WITHOUT_OP;
use metadata::stm::stream::{Partition, Stream, StreamsInner, Topic};
use metadata::stm::user::{
    ChangePasswordRequest, ROOT_USER_ACCESS_REVISION, ROOT_USER_CREATED_AT_MICROS, Users,
};
use metadata::{CommitWalkStop, IggyMetadata};
use partitions::state_transfer::{PartitionTransferSession, TransferPeer, TransferSlot};
use partitions::{
    IggyPartition, IggyPartitions, PartitionsConfig, PollingArgs, PollingConsumer, RepairSession,
};
use server_common::MESSAGE_ALIGN;
use server_common::Message;
use server_common::MessageBag;
use server_common::iobuf::{Frozen, Owned};
use server_common::send_messages::{
    COMMAND_HEADER_SIZE, IggyMessage, IggyMessageHeader, IggyMessages, SendMessagesOwned,
    decode_batch_slice,
};
use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};

use super::test_support::{
    PollTestMetadata, delete_history, grant_quorum_lease, install_group_owner,
    partition_with_messages, partition_with_messages_at_revision, partitions_config,
    prepare_group_owner, prepare_messages, primary_with_pending_view_write,
};
use crate::commit_batch::encode_commit_batch;
use crate::metrics::ShardMetrics;
use crate::shards_table::{PapayaShardsTable, ShardsTable};
use crate::{
    ConsumerAttachment, ExternalGroupRead, IggyShard, LifecycleFrame, NoopHost,
    PartitionConsensusConfig, PartitionRead, PartitionReadReply, REPAIR_CHUNK_MAX,
    REPAIR_GAP_DEBOUNCE_TICKS_MIN, Receiver, ReplicaTopology, ShardFrame, ShardIdentity,
    TaggedSender, channel, shard_channel,
};
use iggy_binary_protocol::primitives::partition_history::ConsumerGroupOwner;
use iggy_binary_protocol::requests::partitions::InstallConsumerGroupOwnerRequest;

mod bound_polls;
mod lagging_transfers;
mod metadata_transfers;
mod owners;
mod repair_peers;

fn apply_poll_metadata(owner: &CompletionTestShard, operation: Operation, body: impl AsRef<[u8]>) {
    apply_poll_metadata_at(owner, FIXTURE_OP, operation, body);
}

fn apply_poll_metadata_at(
    owner: &CompletionTestShard,
    op: u64,
    operation: Operation,
    body: impl AsRef<[u8]>,
) {
    let body = body.as_ref();
    let size = size_of::<PrepareHeader>() + body.len();
    let mut message = Message::<PrepareHeader>::new(size);
    let header = PrepareHeader {
        command: Command::Prepare,
        op,
        operation,
        size: u32::try_from(size).unwrap(),
        ..Default::default()
    };
    message.as_mut_slice()[size_of::<PrepareHeader>()..].copy_from_slice(body);
    let message = message.transmute_header::<PrepareHeader>(|_, target| *target = header);
    assert_eq!(
        owner.plane.metadata().mux_stm.update(message).unwrap().code,
        0
    );
}

/// The op and access revision of every change [`apply_poll_metadata`] applies,
/// at timestamp 0.
const FIXTURE_OP: u64 = 100;
const OTHER_CLIENT: u128 = 42;
const BOUND_USER: u32 = 7;

/// A partition `Commit` heartbeat from `replica` as the primary of `view`.
fn primary_commit(
    namespace: IggyNamespace,
    replica: u8,
    view: u32,
    commit: u64,
) -> Message<CommitHeader> {
    primary_commit_at(namespace, 0, replica, view, commit)
}

fn primary_commit_at(
    namespace: IggyNamespace,
    incarnation: u64,
    replica: u8,
    view: u32,
    commit: u64,
) -> Message<CommitHeader> {
    let entry = CommitEntry::new(
        namespace.inner(),
        incarnation,
        view,
        commit,
        0,
        HeartbeatState::Busy,
        replica,
        0,
    );
    encode_commit_batch(1, replica, &[entry]).unwrap()
}

/// Frames the bus forwarded, by destination replica.
type SentFrames = Rc<RefCell<Vec<(u8, Frozen<MESSAGE_ALIGN>)>>>;

/// The `RequestPrepares` frames the bus forwarded, as `(peer, from_op, to_op)`.
fn drain_prepare_requests(sent: &SentFrames) -> Vec<(u8, u64, u64)> {
    sent.borrow_mut()
        .drain(..)
        .filter_map(|(peer, frame)| {
            let request = Message::<RequestPreparesHeader>::try_from(Owned::copy_from_slice(
                frame.as_slice(),
            ))
            .ok()?;
            (request.header().command == Command::RequestPrepares)
                .then(|| (peer, request.header().from_op, request.header().to_op))
        })
        .collect()
}

type CompletionTestShard = IggyShard<
    Rc<IggyMessageBus>,
    PrepareJournal,
    IggySnapshot,
    PollTestMetadata,
    PapayaShardsTable,
>;

fn owner_with_inbox(
    bus: &Rc<IggyMessageBus>,
    config: PartitionsConfig,
    namespace: IggyNamespace,
) -> (CompletionTestShard, TaggedSender) {
    owner_with_metadata(bus, config, namespace, PollTestMetadata::default())
}

fn owner_with_metadata(
    bus: &Rc<IggyMessageBus>,
    config: PartitionsConfig,
    namespace: IggyNamespace,
    metadata: PollTestMetadata,
) -> (CompletionTestShard, TaggedSender) {
    let metadata = IggyMetadata::new(None, None, None, None, metadata, None);
    owner_with_metadata_plane(bus, config, namespace, metadata)
}

fn owner_with_metadata_plane(
    bus: &Rc<IggyMessageBus>,
    config: PartitionsConfig,
    namespace: IggyNamespace,
    metadata: IggyMetadata<
        consensus::VsrConsensus<Rc<IggyMessageBus>>,
        PrepareJournal,
        IggySnapshot,
        PollTestMetadata,
    >,
) -> (CompletionTestShard, TaggedSender) {
    owner_in_cluster(bus, config, namespace, metadata, 3)
}

fn owner_in_cluster(
    bus: &Rc<IggyMessageBus>,
    config: PartitionsConfig,
    namespace: IggyNamespace,
    metadata: IggyMetadata<
        consensus::VsrConsensus<Rc<IggyMessageBus>>,
        PrepareJournal,
        IggySnapshot,
        PollTestMetadata,
    >,
    replica_count: u8,
) -> (CompletionTestShard, TaggedSender) {
    let shard_id = ShardId::new(0);
    let partitions = IggyPartitions::new(shard_id, config);
    let (sender, inbox, replies) = shard_channel(0, 2, 1);
    let routes = PapayaShardsTable::new();
    routes.insert(namespace, PartitionLocation::new(shard_id, 0));
    let owner = CompletionTestShard::new(
        ShardIdentity::new(0, "poll-completion-test".to_string()),
        bus.clone(),
        Rc::new(NoopHost),
        metadata,
        partitions,
        vec![sender.clone()],
        inbox,
        replies,
        2,
        None,
        routes,
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, replica_count), bus.clone()),
        None,
        false,
        ShardMetrics::for_shard(),
    )
    .expect("valid owner inbox wiring");
    owner
        .plane
        .metadata()
        .mux_stm
        .users()
        .ensure_root_user("root", "hash");
    for user_id in 1..=BOUND_USER {
        apply_poll_metadata(
            &owner,
            Operation::CreateUser,
            CreateUserRequest {
                username: WireName::new(format!("reader-{user_id}")).unwrap(),
                password: "hash".to_owned(),
                status: UserStatus::Active.as_code(),
                permissions: Some(WirePermissions {
                    global: WireGlobalPermissions {
                        manage_servers: false,
                        read_servers: false,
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
            .to_bytes(),
        );
    }
    (owner, sender)
}
