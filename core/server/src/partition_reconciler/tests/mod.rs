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

mod builds;
mod chain_waits;
mod cleaner;
mod geo_topics;

mod groups;
mod incarnation_deletes;
mod move_duties;
mod orphan_sweep;
mod parking;
mod repair;
mod tombstones;

use super::{
    CommittedTarget, Convergence, DISK_VISITS_PER_PASS, FailureCause, FailureRecord,
    FreshPartition, FullRoundTrigger, LIFECYCLE_FENCE_RETRY_MICROS, PassCounters, REPAIR_INTERVAL,
    REPAIR_SLICE_INTERVAL, ReconcilerCtx, RepairCycle, RepairWalk, StorageDates, TreePosition,
    VISITS_PER_YIELD, build_partition_fresh, delete_partitions_from_disk,
    fetch_partition_build_inputs, fill_pending, fold_changes, read_committed_targets,
    reconcile_group_offsets, reconcile_once, reconcile_partition_lifecycles,
    reconcile_pending_revocations, reconcile_retired_lifecycles, reconcile_target, repair_step,
    run_reconciler, visit_pending,
};

use bytes::Bytes;

use configs::server::ServerConfig;

use configs::sharding::RECONCILE_PERIODIC_INTERVAL_MAX;

use consensus::{
    MetadataHandle, PartitionsHandle, PlaneKind, Sequencer, StateTransferStage, Status,
};

use iggy_binary_protocol::codec::{WireDecode, WireEncode};

use iggy_binary_protocol::primitives::identifier::WireName;

use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;

use iggy_binary_protocol::primitives::partition_history::PartitionContext;

use iggy_binary_protocol::requests::consumer_groups::DeleteConsumerGroupRequest;

use iggy_binary_protocol::requests::partitions::{
    CreatePartitionsRequest, CreatePartitionsWithAssignmentsRequest,
    RetireConsumerGroupOwnersRequest,
};

use iggy_binary_protocol::requests::streams::{
    CreateStreamRequest, DeleteStreamRequest, RewrapStreamKeyEntry, RewrapStreamKeysRequest,
};

use iggy_binary_protocol::requests::system::SessionIdentity;

use iggy_binary_protocol::requests::topics::{
    CreateTopicRequest, CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
    UpdateTopicResolvedRequest,
};

use iggy_binary_protocol::{
    AckLevel, Command, ConsensusHeader, Operation, PrepareHeader, RepairRangeReplyHeader,
    RoutedRequestHeader, StartViewChangeHeader, WireConsumer, WireIdentifier, WireOptions,
};

use iggy_common::wire_conversions::resource_options_to_wire;

use iggy_common::{
    Durability, HeaderKey, HeaderValue, IggyDuration, IggyExpiry, IggyTimestamp, OptionKey,
    OptionValue, OptionsProvenance, ResourceOptions, ServerKeyContext, StreamEncryptionKey,
    StreamKeyOrigin, WrapSet, critical_keys_marker,
};

use iggy_object_store::{
    InlineTierExecutor, KeyLayout, MemoryStore, ObjectPrefix, ObjectStore, PutBody, PutOptions,
    SegmentKey, SegmentObject,
};

use message_bus::IggyMessageBus;

use metadata::{IggyMetadata, MuxStateMachine};

use metadata::impls::metadata::{IggySnapshot, StreamsFrontend};

use metadata::stm::StateMachine;

use metadata::stm::lifecycle::{
    CompleteLifecycleRequest, LIFECYCLE_COMPLETIONS_MAX, LifecycleCompletion, RETIRED_PARTITION_OP,
    retired_member_op,
};

use metadata::stm::stream::{
    PartitionChange, PartitionChangeKind, RECENT_PARTITION_CHANGES_RETAINED, Streams,
    TruncatePartitionRequest,
};

use metadata::stm::user::Users;

use partitions::{
    BatchRetirement, ExecutorDeleter, IggyPartition, IggyPartitions, PartitionPathLayout,
    PartitionsConfig, RETIRED_OBJECT_GRACE, RepairSession, Segment, object_prefix,
};

use rand::prelude::{RngExt, SeedableRng, StdRng};

use server_common::sharding::{IggyNamespace, PartitionLocation, ShardId};

use server_common::{Message, MessageBag, SegmentStorage};

use shard::shards_table::{PapayaShardsTable, PartitionShards, ShardsTable};

use shard::{IggyShard, PartitionConsensusConfig, ReconcileOp, Sender, ShardIdentity};

use std::cell::Cell;

use std::collections::{BTreeSet, HashSet};

use std::mem::size_of;

use std::path::Path;

use std::rc::Rc;

use std::sync::Arc;

use std::sync::atomic::Ordering;

use std::time::{Duration, Instant};

use tempfile::TempDir;

type TestMux = MuxStateMachine<iggy_common::variadic!(Users, Streams)>;

type TestShard = IggyShard<
    Rc<IggyMessageBus>,
    journal::prepare_journal::PrepareJournal,
    IggySnapshot,
    TestMux,
    PapayaShardsTable,
>;

const CLUSTER_ID: u128 = 1;

const CONFIG_KEY: &str = "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=";

/// Build a `Message<PrepareHeader>` carrying `request` as its body and
/// `operation` stamped in the header. Bypasses the VSR pipeline (no
/// journal, no view, no client): the state machine reads only
/// `header.operation` and `header.size`, so the rest is left zeroed.
fn build_prepare<R: WireEncode>(
    op: u64,
    operation: Operation,
    request: &R,
) -> Message<PrepareHeader> {
    let body = request.to_bytes();
    let header_size = size_of::<PrepareHeader>();
    let total_size = header_size + body.len();
    let mut msg = Message::<PrepareHeader>::new(total_size);
    msg.as_mut_slice()[header_size..total_size].copy_from_slice(&body);
    let header = bytemuck::checked::try_from_bytes_mut::<PrepareHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes form a valid PrepareHeader");
    header.command = Command::Prepare;
    header.size = u32::try_from(total_size).expect("prepare size fits u32");
    header.op = op;
    header.operation = operation;
    header.retry_capacity = u32::try_from(consensus::PARTITION_DEDUP_CLIENTS_MAX).unwrap();
    msg
}

fn assignment(partition_id: u32, consensus_group_id: u64) -> CreatedPartitionAssignment {
    CreatedPartitionAssignment {
        initial_view: 0,
        partition_id,
        consensus_group_id,
        members: Vec::new(),
    }
}

/// Drive a `CreateStream` commit through the state machine. The STM
/// assigns slab keys from 0 for the first stream on a fresh STM.
fn seed_stream(mux: &TestMux, op: u64, name: &str) {
    let req = CreateStreamRequest {
        name: WireName::new(name).expect("test stream name fits WireName"),
        options: WireOptions::empty(),
    };
    mux.update(build_prepare(op, Operation::CreateStream, &req))
        .expect("CreateStream apply succeeds");
}

/// [`seed_stream`] for an encrypted stream, in the committed form the edge
/// writes once it has wrapped the stream's key.
fn seed_encrypted_stream(mux: &TestMux, op: u64, name: &str, set: &WrapSet) {
    let options = ResourceOptions::from([
        (
            HeaderKey::from(OptionKey::EncryptionKeyWrapped),
            OptionValue::explicit(HeaderValue::try_from(set.as_ref()).expect("set fits")),
        ),
        (
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::explicit(
                critical_keys_marker(&[OptionKey::EncryptionKeyWrapped]).expect("marker"),
            ),
        ),
    ]);
    let req = CreateStreamRequest {
        name: WireName::new(name).expect("test stream name fits WireName"),
        options: resource_options_to_wire(&options, OptionsProvenance::All)
            .expect("options encode"),
    };
    mux.update(build_prepare(op, Operation::CreateStream, &req))
        .expect("CreateStream apply succeeds");
}

fn key_context(config_key: &str) -> Arc<ServerKeyContext> {
    Arc::new(ServerKeyContext::from_config(config_key, &[], true).expect("valid config key"))
}

fn wrap_stream_key(context: &ServerKeyContext, seed: u8) -> WrapSet {
    let key = StreamEncryptionKey::try_from([seed; 32].as_slice()).expect("32 bytes");
    WrapSet::from(context.wrap(&key, StreamKeyOrigin::Server).expect("wraps"))
}

/// Drive a `CreateTopicWithAssignments` commit.
fn seed_topic(
    mux: &TestMux,
    op: u64,
    stream_id: u32,
    name: &str,
    assignments: Vec<CreatedPartitionAssignment>,
) {
    let req = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(stream_id),
            partitions_count: u32::try_from(assignments.len()).unwrap(),
            name: WireName::new(name).expect("test topic name fits WireName"),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: assignments,
        initial_segments_count: 1,
    };
    mux.update(build_prepare(
        op,
        Operation::CreateTopicWithAssignments,
        &req,
    ))
    .expect("CreateTopicWithAssignments apply succeeds");
}

fn seed_delete_topic(mux: &TestMux, op: u64, stream_id: u32, topic_id: u32) {
    let req = DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        topic_id: WireIdentifier::numeric(topic_id),
    };
    mux.update(build_prepare(op, Operation::DeleteTopic, &req))
        .expect("DeleteTopic apply succeeds");
    seed_completed_lifecycles(mux);
}

fn seed_delete_stream(mux: &TestMux, op: u64, stream_id: u32) {
    let req = DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(stream_id),
    };
    mux.update(build_prepare(op, Operation::DeleteStream, &req))
        .expect("DeleteStream apply succeeds");
    seed_completed_lifecycles(mux);
}

fn seed_create_consumer_group(mux: &TestMux, op: u64, stream_id: u32, topic_id: u32, name: &str) {
    use iggy_binary_protocol::requests::consumer_groups::CreateConsumerGroupRequest;
    let req = CreateConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        topic_id: WireIdentifier::numeric(topic_id),
        name: WireName::new(name).expect("test group name fits WireName"),
    };
    mux.update(build_prepare(op, Operation::CreateConsumerGroup, &req))
        .expect("CreateConsumerGroup apply succeeds");
}

fn seed_delete_consumer_group(
    mux: &TestMux,
    op: u64,
    stream_id: u32,
    topic_id: u32,
    group_id: u32,
) {
    seed_consumer_group_deletion_intent(mux, op, stream_id, topic_id, group_id);
    seed_completed_lifecycles(mux);
}

/// The group stays in the catalog until every partition reports its fence.
fn seed_consumer_group_deletion_intent(
    mux: &TestMux,
    op: u64,
    stream_id: u32,
    topic_id: u32,
    group_id: u32,
) {
    let req = DeleteConsumerGroupRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        topic_id: WireIdentifier::numeric(topic_id),
        group_id: WireIdentifier::numeric(group_id),
    };
    mux.update(build_prepare(op, Operation::DeleteConsumerGroup, &req))
        .expect("DeleteConsumerGroup apply succeeds");
}

// Reconciliation fixtures start after metadata has accepted the partition
// primary's reports. Tests of the installation protocol drive partition logs.
fn seed_completed_lifecycles(mux: &TestMux) {
    for intent in mux.streams().pending_lifecycles() {
        for target in intent.partitions {
            mux.update(build_prepare(
                intent.context.metadata_op,
                Operation::CompleteLifecycle,
                &CompleteLifecycleRequest::new(
                    intent.context.metadata_op,
                    intent.stream_id,
                    vec![LifecycleCompletion {
                        topic_id: target.topic_id,
                        partition_id: target.partition_id,
                        partition_op: 1,
                    }],
                )
                .unwrap(),
            ))
            .unwrap();
        }
    }
}

fn test_config(tmp: &TempDir) -> ServerConfig {
    ServerConfig {
        path: tmp.path().to_string_lossy().into_owned(),
        ..ServerConfig::default()
    }
}

/// Assemble a fully functional `ServerShard` for reconciler tests.
/// Uses `IggyShard::without_inbox` so no inter-shard pump runs; the
/// reconciler can be driven directly by `reconcile_once`.
fn build_test_shard(shard_id: u16, config: &ServerConfig, mux: TestMux) -> Rc<TestShard> {
    build_test_shard_with_keys(shard_id, config, mux, Arc::default())
}

/// [`build_test_shard`] on a node holding `key_context`.
fn build_test_shard_with_keys(
    shard_id: u16,
    config: &ServerConfig,
    mux: TestMux,
    key_context: Arc<ServerKeyContext>,
) -> Rc<TestShard> {
    build_test_shard_with_metadata_replica(shard_id, config, mux, key_context, None)
}

/// [`build_test_shard`] on the metadata primary of a one-node cluster.
fn build_metadata_primary_shard(config: &ServerConfig, mux: TestMux) -> Rc<TestShard> {
    build_test_shard_with_metadata_replica(0, config, mux, Arc::default(), Some((0, 1)))
}

/// [`build_test_shard_with_keys`] whose metadata plane holds the
/// consensus of `(replica, replica count)`, in the view replica 0 leads.
fn build_test_shard_with_metadata_replica(
    shard_id: u16,
    config: &ServerConfig,
    mux: TestMux,
    key_context: Arc<ServerKeyContext>,
    metadata_replica: Option<(u8, u8)>,
) -> Rc<TestShard> {
    let bus = Rc::new(IggyMessageBus::with_config(shard_id, config));
    let metadata_consensus = metadata_replica.map(|(replica, replica_count)| {
        let consensus = consensus::VsrConsensus::new(
            CLUSTER_ID,
            replica,
            replica_count,
            server_common::sharding::METADATA_GROUP,
            Rc::clone(&bus),
            consensus::LocalPipeline::new(),
        );
        consensus.init();
        consensus
    });
    let metadata: IggyMetadata<
        consensus::VsrConsensus<Rc<IggyMessageBus>>,
        journal::prepare_journal::PrepareJournal,
        IggySnapshot,
        _,
    > = IggyMetadata::new(metadata_consensus, None, None, None, mux, None);
    let partitions = IggyPartitions::new(
        ShardId::new(shard_id),
        PartitionsConfig {
            messages_required_to_save: 1,
            size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: true,
            segment_size: iggy_common::IggyByteSize::from(iggy_common::DEFAULT_SEGMENT_SIZE),
            preallocate_segments: false,
            key_context,
            // The reconciler reads segment and offset paths off this layout,
            // so it must root where `test_config` rooted the server's own.
            path_layout: PartitionPathLayout {
                streams_root: config.get_streams_path(),
            },
        },
    );
    let shards_table = PapayaShardsTable::new();
    let partition_consensus = PartitionConsensusConfig::new(
        CLUSTER_ID,
        shard::ReplicaTopology::new(0, 1),
        Rc::clone(&bus),
    );
    let shard = TestShard::without_inbox(
        ShardIdentity::new(shard_id, format!("test-shard-{shard_id}")),
        Rc::clone(&bus),
        metadata,
        partitions,
        shards_table,
        partition_consensus,
    );
    Rc::new(shard)
}

/// [`build_test_shard`] with a sender mesh, for tests asserting on work
/// handed back to the pump (transient denies, frames queued on the inbox).
/// Caller must keep the returned receiver alive; dropping it turns every
/// `try_send` into `Disconnected`.
///
/// Mesh covers `0..=shard_id` since consumers index `senders[shard_id]`.
/// Peer receivers are dropped, so a misroute fails loudly instead of landing
/// in this shard's inbox and reading as success.
/// A test shard's own sender-ring slot: both receiving ends plus the
/// sending end, so a test can also put a frame on the main lane the way a
/// peer shard would.
struct TestLanes {
    main: shard::Receiver<shard::ShardFrame>,
    reply: shard::Receiver<shard::ShardFrame>,
    main_tx: shard::TaggedSender,
}

fn build_test_shard_with_inbox(
    shard_id: u16,
    config: &ServerConfig,
    mux: TestMux,
    capacity: usize,
) -> (Rc<TestShard>, TestLanes) {
    let mut senders = Vec::with_capacity(usize::from(shard_id) + 1);
    let mut own_rx = None;
    for peer in 0..=shard_id {
        let (tx, rx, reply_rx) = shard::shard_channel(peer, capacity, capacity);
        if peer == shard_id {
            own_rx = Some(TestLanes {
                main: rx,
                reply: reply_rx,
                main_tx: tx.clone(),
            });
        }
        senders.push(tx);
    }
    let mut shard = Rc::into_inner(build_test_shard(shard_id, config, mux))
        .expect("freshly built shard is uniquely owned");
    shard.attach_senders(senders);
    (
        Rc::new(shard),
        own_rx.expect("the loop covers shard_id itself"),
    )
}

/// [`build_test_shard`] on a node of `total_shards` shards, so the shard
/// places partitions over all of them. No test reads these lanes: the
/// receivers are dropped, and a send to them fails as `Disconnected`.
fn build_test_shard_in_mesh(
    shard_id: u16,
    config: &ServerConfig,
    mux: TestMux,
    total_shards: u16,
) -> Rc<TestShard> {
    const UNREAD_LANE_CAPACITY: usize = 1;
    let (senders, ..) =
        shard::shard_mesh_channels(total_shards, UNREAD_LANE_CAPACITY, UNREAD_LANE_CAPACITY);
    let mut shard = Rc::into_inner(build_test_shard(shard_id, config, mux))
        .expect("freshly built shard is uniquely owned");
    shard.attach_senders(senders);
    Rc::new(shard)
}

/// A lifecycle batch and the sender that answers whether it applied.
type ReportedBatch = (CompleteLifecycleRequest, shard::Sender<bool>);

/// Take the fences and the lifecycle batches a test shard sent to itself.
fn drain_lifecycle_reports(
    lanes: &TestLanes,
) -> (Vec<Message<RoutedRequestHeader>>, Vec<ReportedBatch>) {
    let mut fences = Vec::new();
    let mut batches = Vec::new();
    while let Ok(frame) = lanes.main.try_recv() {
        match frame {
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::PartitionSubmit {
                request,
                ..
            }) => fences.push(request),
            shard::ShardFrame::Lifecycle(shard::LifecycleFrame::MetadataSubmit(
                shard::MetadataSubmit::CompleteLifecycle { request, reply, .. },
            )) => batches.push((request, reply)),
            shard::ShardFrame::Consensus { .. }
            | shard::ShardFrame::Replica { .. }
            | shard::ShardFrame::Lifecycle(_)
            | _ => {}
        }
    }
    (fences, batches)
}

fn make_ctx(shard: Rc<TestShard>, config: Rc<ServerConfig>) -> Rc<ReconcilerCtx> {
    Rc::new(ReconcilerCtx::new(shard, config, CLUSTER_ID, 0, 1))
}

/// The committed `created_view` of `ns`, what a reconcile pass would seed
/// a fresh build with.
fn created_view(ctx: &ReconcilerCtx, ns: IggyNamespace) -> u32 {
    ctx.shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_view_for_namespace(ns)
        .expect("committed namespace records its creation view")
}

/// Tests run reconcile + pump-side apply inline since no real pump exists.
async fn reconcile_pass(ctx: &ReconcilerCtx) {
    reconcile_once(ctx).await;
    ctx.shard.apply_reconcile_ops();
}

fn registry(ctx: &ReconcilerCtx) -> Arc<metadata::stm::stream::StatsRegistry> {
    ctx.shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .read(|inner| Arc::clone(&inner.stats_registry))
}

type MemoryDeleter = ExecutorDeleter<InlineTierExecutor<MemoryStore>>;

fn object_layout() -> KeyLayout {
    KeyLayout::new("iggy").unwrap()
}

/// Give `shard` a deleter over a memory store, and return it for the
/// test to reach the store.
fn install_memory_deleter(shard: &TestShard) -> Rc<MemoryDeleter> {
    let deleter = Rc::new(ExecutorDeleter::new(
        InlineTierExecutor::new(MemoryStore::new()),
        object_layout(),
    ));
    shard.set_object_deleter(Some(
        Rc::clone(&deleter) as Rc<dyn partitions::ObjectDeleter>
    ));
    deleter
}

/// The object prefix of the committed incarnation of `ns`.
fn committed_prefix(shard: &TestShard, ns: IggyNamespace) -> ObjectPrefix {
    let created_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .created_revision_for_namespace(ns)
        .expect("committed namespace has an incarnation");
    object_prefix(ns, created_revision)
}

/// Store both objects of one segment and the manifest of `prefix` in
/// `store`, and return their keys.
async fn store_objects(store: &MemoryStore, prefix: ObjectPrefix) -> Vec<String> {
    let layout = object_layout();
    let mut keys: Vec<String> = SegmentObject::ALL
        .into_iter()
        .map(|object| {
            layout.segment_key(&SegmentKey {
                prefix,
                start_offset: 0,
                object,
            })
        })
        .collect();
    keys.push(layout.manifest_key(&prefix));
    for key in &keys {
        store
            .put(key, PutBody::from_bytes(vec![1]), &PutOptions::default())
            .await
            .unwrap();
    }
    keys.sort();
    keys
}

fn stored_keys(deleter: &MemoryDeleter) -> Vec<String> {
    deleter.executor().store().keys()
}

/// Run the delete pass as of `now` and let its task finish.
async fn incarnation_delete_pass(ctx: &ReconcilerCtx, now: IggyTimestamp) {
    ctx.incarnation_deletes.pass(&ctx.shard, now);
    for _ in 0..16 {
        super::yield_now().await;
    }
}
