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
    reason = "test code discards the results that it does not assert on and reuses names for each \
              step"
)]

use super::*;
use crate::dispatch::test_support::{
    SpyBus, TestMux, TestShard, apply_metadata_op, attach_root_session, create_consumer_group,
    create_one_partition, create_reader_request, prepare_message, request_message,
    route_one_partition, stored_batch_record, test_shard, test_shard_with_frontier,
};
use crate::dispatch::tests::non_replicated_request;
use crate::dispatch::{
    ActiveClientRequests, Admission, ClientDispatch, ClientDrain, ClientRequestQueues,
    enqueue_client_request,
};
use crate::reply_frame::build_deny_reply;
use crate::session_manager::SessionManager;
use crate::shell::ShellShardHandle;
use bytes::BytesMut;
use configs::server::ServerConfig;
#[cfg(target_os = "linux")]
use consensus::Sequencer;
use consensus::{LocalPipeline, PartitionsHandle, VsrConsensus};
use futures::FutureExt as _;
use iggy_binary_protocol::batch::{BATCH_HEADER_SIZE, BATCH_PRODUCER_OFFSET};
use iggy_binary_protocol::codes::PING_CODE;
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::consumer_groups::{
    CreateConsumerGroupRequest, DeleteConsumerGroupRequest,
};
use iggy_binary_protocol::requests::consumer_offsets::{
    DeleteConsumerOffsetRequest, StoreConsumerOffsetRequest, StoreLinkOffsetRequest,
};
use iggy_binary_protocol::requests::messages::{
    RawMessage, SendMessagesEncoder, SendMessagesHeader,
};
use iggy_binary_protocol::requests::streams::CreateStreamRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
    UpdateTopicResolvedRequest,
};
use iggy_binary_protocol::{
    Command, ConsensusHeader, DoViewChangeHeader, GenericHeader, PrepareOkHeader,
    PrepareProgressHeader, ReplyHeader, SegmentDeleteHeader, SegmentDeleteKind, WireEncode,
    WireIdentifier, WireName, WireOptions, WirePartitioning,
};
use iggy_common::defaults::DEFAULT_ROOT_USER_ID;
use iggy_common::{Aes256GcmEncryptor, Durability, EncryptorKind, Identifier};
use journal::prepare_journal::PrepareJournal;
use message_bus::{BusReceiver, IggyMessageBus, Shutdown, ShutdownToken};
use metadata::IggyMetadata;
use metadata::impls::metadata::IggySnapshot;
use metadata::stm::StateMachine as _;
use metadata::stm::consumer_group::{
    CompleteConsumerGroupRevocationRequest, JoinConsumerGroupRequest,
};
use metadata::stm::lifecycle::{CompleteLifecycleRequest, LifecycleCompletion};
use partitions::{Fragment, IggyPartitions, PartitionPathLayout, PartitionsConfig, PollFragments};
use server_common::MessageBag;
use server_common::sharding::{METADATA_GROUP, PartitionLocation, ShardId};
use shard::metrics::{ShardMetrics, frame_drop_reason, frame_drop_variant};
use shard::shards_table::PapayaShardsTable;
use shard::{
    IggyShard, LifecycleFrame, NoopHost, PartitionConsensusConfig, Receiver, ReconcileOp,
    ReplicaTopology, ShardFrame, ShardIdentity, shard_channel,
};
use std::cell::RefCell;
use std::sync::Arc;
use std::time::{Duration, Instant};

mod metadata_fences;
mod reads;
mod relay_replies;
mod routing;
mod segment_deletes;
mod stale_wait_rechecks;
mod writes;

/// `request` as a client that has seen the partition create sends it: it
/// names the incarnation of `namespace`.
fn with_partition_incarnation(
    shard: &TestShard,
    namespace: IggyNamespace,
    request: Message<RoutedRequestHeader>,
) -> Message<RoutedRequestHeader> {
    let incarnation = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(namespace)
        .unwrap();
    request.transmute_header(|old, header: &mut RoutedRequestHeader| {
        *header = old;
        header.partition_incarnation = incarnation;
    })
}

/// The next frame of the owner `inbox`, which must ask for the primary of
/// a partition. Returns the partition and the sender of the answer.
async fn primary_read(
    inbox: &Receiver<ShardFrame>,
) -> (IggyNamespace, shard::Sender<PartitionReadReply>) {
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
        namespace,
        read: PartitionRead::Primary,
        reply,
        ..
    }) = inbox.recv().await.unwrap()
    else {
        panic!("the owner must be asked for the partition primary");
    };
    (namespace, reply)
}
