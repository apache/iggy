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
use crate::dispatch::test_support::{create_reader_request, register_reply};
use futures::future::LocalBoxFuture;
use iggy_binary_protocol::requests::users::UpdatePermissionsRequest;
use iggy_binary_protocol::{WireGlobalPermissions, WirePermissions, WireStreamPermissions};
use iggy_common::{IggyByteSize, IggyTimestamp, PartitionStats, TopicRuntimeOptions};
use iggy_object_store::{
    FreshObjectId, InlineTierExecutor, KeyLayout, MemoryStore, ObjectStoreError, TierScopeToken,
};
use message_bus::MessageBus as _;
use partitions::{
    ExecutorFreshUploader, ExecutorManifestPublisher, FreshObjectUploader, FreshUploadOutcome,
    IggyIndexWriter, IggyPartition, MessagesWriter, Segment,
};
use server_common::SegmentStorage;
use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU64};

const WRITER_USER_ID: u32 = 1;
const WRITER_CLIENT_ID: u128 = 101;
const WRITER_TRANSPORT_ID: u128 = 201;
const WRITER_SESSION: u64 = 1;

const HELPER_CLIENT_ID: u128 = 102;
const HELPER_TRANSPORT_ID: u128 = 202;
const HELPER_SESSION: u64 = 1;

const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(5);
const EXPIRED_MONOTONIC_MICROS: u64 = 9_000_000;
const SEGMENT_BYTES: u64 = 1_048_576;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StaleCondition {
    FreshnessExpired,
    RbacRevoked,
    SessionEnded,
}

impl StaleCondition {
    const fn expected_status(self) -> u32 {
        match self {
            Self::FreshnessExpired => IggyError::TransientNotAccepted.as_code(),
            Self::RbacRevoked => IggyError::Unauthorized.as_code(),
            Self::SessionEnded => IggyError::StaleClient.as_code(),
        }
    }
}

struct GatedFreshUploader {
    inner: Rc<ExecutorFreshUploader<InlineTierExecutor<MemoryStore>>>,
    started: RefCell<
        Vec<(
            FreshObjectId,
            Option<futures::channel::oneshot::Sender<bool>>,
        )>,
    >,
}

impl GatedFreshUploader {
    fn new() -> Rc<Self> {
        let layout = KeyLayout::new("stale-wait-recheck").unwrap();
        Rc::new(Self {
            inner: Rc::new(ExecutorFreshUploader::new(
                InlineTierExecutor::new(MemoryStore::new()),
                layout,
            )),
            started: RefCell::default(),
        })
    }

    fn started(&self) -> usize {
        self.started.borrow().len()
    }

    fn settle(&self, attempt: usize, ok: bool) {
        let tx = self.started.borrow_mut()[attempt]
            .1
            .take()
            .expect("upload attempt must still be pending");
        tx.send(ok).expect("upload future must still be awaiting");
    }
}

impl FreshObjectUploader for GatedFreshUploader {
    fn upload(
        &self,
        object_id: FreshObjectId,
        bytes: Bytes,
        scope: TierScopeToken,
    ) -> LocalBoxFuture<'static, FreshUploadOutcome> {
        let (tx, rx) = futures::channel::oneshot::channel();
        self.started.borrow_mut().push((object_id, Some(tx)));
        let inner = Rc::clone(&self.inner);
        Box::pin(async move {
            if rx.await == Ok(true) {
                inner.upload(object_id, bytes, scope).await
            } else {
                Ok(Err(ObjectStoreError::Unavailable("503".to_owned())))
            }
        })
    }
}

struct WaitHarness {
    bus: SpyBus,
    shard: Rc<TestShard>,
    namespace: IggyNamespace,
    created_revision: u64,
    writer_session: SessionAttachment,
    root_session: SessionAttachment,
    frontier: Arc<metadata::AppliedFrontier>,
}

impl WaitHarness {
    fn new() -> Self {
        let bus = SpyBus::default();
        bus.monotonic.set(Some(0));
        let now = bus.monotonic_now();
        let frontier = Arc::new(
            metadata::AppliedFrontier::default().with_partition_freshness(now, HEARTBEAT_TIMEOUT),
        );
        assert!(frontier.credit_partition_freshness(now, Duration::ZERO));
        let metadata_consensus =
            VsrConsensus::new(1, 0, 3, METADATA_GROUP, bus.clone(), LocalPipeline::new());
        metadata_consensus.init();
        let metadata = IggyMetadata::new(
            Some(metadata_consensus),
            None,
            None,
            None,
            TestMux::default(),
            None,
        )
        .with_applied_frontier(Arc::clone(&frontier));
        let partitions = IggyPartitions::new(
            ShardId::new(0),
            PartitionsConfig {
                messages_required_to_save: 1,
                size_of_messages_required_to_save: IggyByteSize::from(1024_u64),
                disk_io: server_common::disk_io::DiskIo::Buffered,
                validate_checksum: true,
                segment_size: IggyByteSize::from(SEGMENT_BYTES),
                preallocate_segments: false,
                key_context: Arc::default(),
                path_layout: PartitionPathLayout::default(),
            },
        );
        let (sender, inbox_rx, reply_inbox_rx) = shard_channel(0, 64, 64);
        let shard = TestShard::new(
            ShardIdentity::new(0, "stale-wait-recheck".to_owned()),
            bus.clone(),
            Rc::new(NoopHost),
            metadata,
            partitions,
            vec![sender],
            inbox_rx,
            reply_inbox_rx,
            16,
            None,
            PapayaShardsTable::new(),
            PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 3), bus.clone()),
            None,
            false,
            ShardMetrics::for_shard(),
        )
        .expect("single-shard mesh must construct");
        let shard = Rc::new(shard);

        let namespace = create_one_partition(&shard);
        let created_revision = shard
            .plane
            .metadata()
            .mux_stm
            .streams()
            .created_revision_for_namespace(namespace)
            .expect("created partition must have a committed revision");

        create_writer_user(&shard);

        let writer_session =
            attach_user_session(&shard, WRITER_CLIENT_ID, WRITER_USER_ID, WRITER_SESSION);
        let root_session = attach_user_session(
            &shard,
            HELPER_CLIENT_ID,
            DEFAULT_ROOT_USER_ID,
            HELPER_SESSION,
        );
        frontier.advance(3);

        Self {
            bus,
            shard,
            namespace,
            created_revision,
            writer_session,
            root_session,
            frontier,
        }
    }

    async fn build_partition(
        &self,
        dir: Option<&Path>,
        places_batches: bool,
    ) -> IggyPartition<SpyBus> {
        let consensus = VsrConsensus::new(
            1,
            0,
            1,
            self.namespace.inner(),
            self.bus.clone(),
            LocalPipeline::new(),
        );
        consensus.init();
        let mut partition = IggyPartition::with_in_memory_storage(
            Arc::new(PartitionStats::default()),
            consensus,
            IggyByteSize::from(SEGMENT_BYTES),
        );
        partition.set_created_revision(self.created_revision);
        partition.set_runtime_options(TopicRuntimeOptions {
            messages_required_to_save: Some(1),
            ..Default::default()
        });
        if places_batches {
            partition.set_places_batches(true);
        }
        if let Some(dir) = dir {
            attach_disk_segment(&mut partition, dir).await;
        }
        partition
            .register_builtin_state_machines()
            .expect("partition state machines must register");
        partition
    }

    fn materialize_via_reconcile(&self, partition: IggyPartition<SpyBus>) {
        self.shard.enqueue_reconcile_op(ReconcileOp::InsertOwned {
            namespace: self.namespace,
            partition: Box::new(partition),
            epoch: self.created_revision,
        });
    }

    fn trigger_stale_condition(&self, condition: StaleCondition) {
        match condition {
            StaleCondition::FreshnessExpired => {
                self.bus.monotonic.set(Some(EXPIRED_MONOTONIC_MICROS));
                assert!(
                    !self
                        .frontier
                        .partition_requests_allowed(self.bus.monotonic_now())
                );
            }
            StaleCondition::SessionEnded => {
                assert!(
                    self.shard
                        .plane
                        .metadata()
                        .client_table
                        .borrow_mut()
                        .end_session(WRITER_CLIENT_ID, WRITER_USER_ID, WRITER_SESSION, 4,)
                );
            }
            StaleCondition::RbacRevoked => {
                let revoke = UpdatePermissionsRequest {
                    user_id: WireIdentifier::numeric(WRITER_USER_ID),
                    permissions: None,
                };
                let applied = apply_metadata_op(
                    &self.shard.plane.metadata().mux_stm,
                    4,
                    Operation::UpdatePermissions,
                    &revoke.to_bytes(),
                );
                assert_eq!(applied.code, 0);
                self.frontier.advance(4);
            }
        }
    }

    fn send_messages_request(
        &self,
        client_id: u128,
        session: u64,
        request_id: u64,
        payload: &[u8],
    ) -> Message<RoutedRequestHeader> {
        let raw = [RawMessage {
            id: u128::from(request_id),
            origin_timestamp: 0,
            headers: None,
            payload,
        }];
        let mut body = BytesMut::new();
        SendMessagesEncoder::encode(
            &mut body,
            &WireIdentifier::numeric(0),
            &WireIdentifier::numeric(0),
            &WirePartitioning::PartitionId(0),
            &raw,
        )
        .expect("SendMessages wire encode must succeed");
        with_partition_incarnation(
            &self.shard,
            self.namespace,
            request_message(
                Operation::SendMessages,
                client_id,
                session,
                request_id,
                &body.freeze(),
            ),
        )
    }

    async fn dispatch_writer_send(&self, request_id: u64, payload: &[u8]) -> PartitionAdmission {
        let request =
            self.send_messages_request(WRITER_CLIENT_ID, WRITER_SESSION, request_id, payload);
        dispatch_partition_request(
            &self.shard,
            request,
            PartitionRequester {
                vsr_client_id: WRITER_CLIENT_ID,
                bound_session: WRITER_SESSION,
                origin: ClientOrigin::capture(&self.shard.bus, WRITER_TRANSPORT_ID),
                acting_user_id: Some(WRITER_USER_ID),
            },
            Some((WRITER_CLIENT_ID, self.writer_session.clone())),
            None,
            None,
        )
        .await
    }

    async fn dispatch_root_send(&self, request_id: u64, payload: &[u8]) -> PartitionAdmission {
        let request =
            self.send_messages_request(HELPER_CLIENT_ID, HELPER_SESSION, request_id, payload);
        dispatch_partition_request(
            &self.shard,
            request,
            PartitionRequester {
                vsr_client_id: HELPER_CLIENT_ID,
                bound_session: HELPER_SESSION,
                origin: ClientOrigin::capture(&self.shard.bus, HELPER_TRANSPORT_ID),
                acting_user_id: Some(DEFAULT_ROOT_USER_ID),
            },
            Some((HELPER_CLIENT_ID, self.root_session.clone())),
            None,
            None,
        )
        .await
    }

    fn replies_for(&self, transport_id: u128) -> Vec<u32> {
        self.bus
            .client_replies
            .borrow()
            .iter()
            .filter(|(client, _)| *client == transport_id)
            .map(|(_, frame)| {
                bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(
                    &frame[..size_of::<ReplyHeader>()],
                )
                .expect("client reply must decode as ReplyHeader")
                .status
            })
            .collect()
    }

    fn commit_min(&self) -> u64 {
        self.shard
            .plane
            .partitions()
            .get_by_ns(&self.namespace)
            .map_or(0, |partition| partition.consensus().commit_min())
    }
}

fn create_writer_user(shard: &TestShard) {
    let mut create_writer = create_reader_request();
    create_writer.username = WireName::new("writer").unwrap();
    create_writer.permissions = Some(WirePermissions {
        global: WireGlobalPermissions {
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
        },
        streams: vec![WireStreamPermissions {
            stream_id: 0,
            manage_stream: false,
            read_stream: false,
            manage_topics: false,
            read_topics: false,
            poll_messages: false,
            send_messages: true,
            topics: Vec::new(),
        }],
    });
    let created = apply_metadata_op(
        &shard.plane.metadata().mux_stm,
        3,
        Operation::CreateUser,
        &create_writer.to_bytes(),
    );
    assert_eq!(created.code, 0);
}

fn attach_user_session(
    shard: &TestShard,
    client_id: u128,
    user_id: u32,
    session: u64,
) -> SessionAttachment {
    let mut table = shard.plane.metadata().client_table.borrow_mut();
    table
        .commit_register(
            client_id,
            user_id,
            [0x5a; 32],
            register_reply(client_id, session),
        )
        .expect("register session");
    table
        .attach_session(client_id, session, user_id)
        .expect("attach session")
}

async fn attach_disk_segment(partition: &mut IggyPartition<SpyBus>, directory: &Path) {
    partition.set_partition_dir(directory.to_str().unwrap().to_owned());
    let log_path = directory.join("00000000000000000000.log");
    let index_path = directory.join("00000000000000000000.index");
    let messages = MessagesWriter::new(
        log_path.to_str().unwrap(),
        Rc::new(AtomicU64::new(0)),
        false,
        false,
        None,
    )
    .await
    .unwrap();
    let indexes = IggyIndexWriter::new(
        index_path.to_str().unwrap(),
        Rc::new(AtomicU64::new(0)),
        false,
        false,
    )
    .await
    .unwrap();
    let storage = SegmentStorage::new(
        log_path.to_str().unwrap(),
        index_path.to_str().unwrap(),
        0,
        0,
        true,
    )
    .await
    .unwrap();
    partition.log.retire_back();
    partition.log.add_persisted_segment(
        Segment::new(0, IggyByteSize::from(SEGMENT_BYTES)),
        storage,
        Some(Rc::new(messages)),
        Some(Rc::new(indexes)),
    );
}

async fn with_pump<T>(shard: &Rc<TestShard>, body: impl std::future::Future<Output = T>) -> T {
    let (stop_tx, stop_rx) = shard::channel::<()>(1);
    let pump_shard = Rc::clone(shard);
    let pump = compio::runtime::spawn(async move {
        pump_shard
            .run_message_pump(stop_rx, Arc::new(AtomicBool::new(false)))
            .await;
    });
    let result = body.await;
    stop_tx.try_send(()).unwrap();
    let _: Option<()> = pump.await.ok();
    result
}

async fn wait_until(desc: &str, pred: impl Fn() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !pred() {
        assert!(Instant::now() < deadline, "timed out waiting for: {desc}");
        compio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn assert_migration_receipt_rechecks(condition: StaleCondition) {
    let harness = WaitHarness::new();
    let partition = harness.build_partition(None, false).await;
    harness.materialize_via_reconcile(partition);
    with_pump(&harness.shard, async {
        wait_until("partition materialized", || {
            harness
                .shard
                .plane
                .partitions()
                .contains(&harness.namespace)
        })
        .await;
        let lookup = || {
            let request = harness
                .send_messages_request(WRITER_CLIENT_ID, WRITER_SESSION, 1, b"receipt")
                .transmute_header(|old, header: &mut RoutedRequestHeader| {
                    *header = old;
                    header.group = harness.namespace.inner();
                });
            let attachment = capture_offset_attachment(
                harness.shard.plane.metadata().mux_stm.streams(),
                harness.namespace,
                request.body(),
                WRITER_CLIENT_ID,
                harness.writer_session.clone(),
                Operation::SendMessages,
            )
            .unwrap();
            harness
                .shard
                .migration_receipt(request, Some(attachment), Duration::from_secs(1))
        };
        assert!(matches!(
            lookup().await,
            Err(IggyError::ClusterOperationActive)
        ));
        let mut pending = Box::pin(lookup());
        assert!(futures::poll!(&mut pending).is_pending());
        harness.trigger_stale_condition(condition);
        assert_eq!(
            pending.await.err().unwrap().as_code(),
            condition.expected_status()
        );
        assert_eq!(harness.commit_min(), 0);
    })
    .await;
}

#[compio::test]
async fn given_expired_freshness_when_looking_up_a_migration_receipt_should_refuse() {
    assert_migration_receipt_rechecks(StaleCondition::FreshnessExpired).await;
}

#[compio::test]
async fn given_revoked_permission_when_looking_up_a_migration_receipt_should_refuse() {
    assert_migration_receipt_rechecks(StaleCondition::RbacRevoked).await;
}

async fn assert_routable_wait_rechecks(condition: StaleCondition) {
    let harness = WaitHarness::new();
    Box::pin(with_pump(&harness.shard, async {
        let mut write_fut = Box::pin(harness.dispatch_writer_send(1, b"stale-routable-write"));
        assert!(futures::poll!(write_fut.as_mut()).is_pending());
        wait_until("PartitionRead::Primary held on owner", || {
            harness.shard.held_read_count() == 1
        })
        .await;

        harness.trigger_stale_condition(condition);
        let partition = harness.build_partition(None, false).await;
        harness.materialize_via_reconcile(partition);

        let admission = write_fut.await;
        wait_until("writer reply delivered", || {
            !harness.replies_for(WRITER_TRANSPORT_ID).is_empty()
        })
        .await;

        assert_eq!(admission, PartitionAdmission::Denied);
        assert_eq!(
            harness.replies_for(WRITER_TRANSPORT_ID)[0],
            condition.expected_status(),
            "routable wait must reject write after {condition:?}"
        );
        assert_eq!(harness.commit_min(), 0);
    }))
    .await;
}

async fn assert_parked_frame_rechecks(condition: StaleCondition) {
    let harness = WaitHarness::new();
    harness.shard.shards_table().insert(
        harness.namespace,
        PartitionLocation::new(ShardId::new(0), harness.created_revision),
    );
    Box::pin(with_pump(&harness.shard, async {
        let admission = harness.dispatch_writer_send(1, b"stale-parked-write").await;
        assert_eq!(admission, PartitionAdmission::Admitted);
        wait_until("write parked", || {
            harness.shard.parked_frame_count(harness.namespace) == 1
        })
        .await;

        harness.trigger_stale_condition(condition);
        let partition = harness.build_partition(None, false).await;
        harness.materialize_via_reconcile(partition);

        wait_until("parked write replied", || {
            !harness.replies_for(WRITER_TRANSPORT_ID).is_empty()
        })
        .await;

        assert_eq!(
            harness.replies_for(WRITER_TRANSPORT_ID)[0],
            condition.expected_status(),
            "parked write must be rejected after {condition:?}"
        );
        assert_eq!(harness.commit_min(), 0);
    }))
    .await;
}

async fn assert_send_routes_hold_rechecks(condition: StaleCondition) {
    let dir = tempfile::tempdir().unwrap();
    let harness = WaitHarness::new();
    let uploader = GatedFreshUploader::new();
    let publisher = Rc::new(ExecutorManifestPublisher::new(
        InlineTierExecutor::new(MemoryStore::new()),
        KeyLayout::new("stale-wait-manifest").unwrap(),
    ));
    harness.shard.set_fresh_uploader(Some(uploader.clone()));
    harness.shard.set_fresh_upload_pace(Duration::ZERO, 1);
    harness
        .shard
        .set_fresh_confirm_after(Duration::from_secs(3600));
    harness.shard.set_manifest_publisher(Some(publisher));

    let partition = harness.build_partition(Some(dir.path()), true).await;
    harness.materialize_via_reconcile(partition);

    with_pump(&harness.shard, async {
        wait_until("placing partition materialized", || {
            harness
                .shard
                .plane
                .partitions()
                .contains(&harness.namespace)
        })
        .await;

        let first_adm = harness.dispatch_root_send(1, b"first-placed-batch").await;
        assert_eq!(first_adm, PartitionAdmission::Admitted);
        wait_until("first fresh upload started", || uploader.started() == 1).await;

        {
            let partitions = harness.shard.plane.partitions();
            let partition = partitions.get_mut_by_ns(&harness.namespace).unwrap();
            partition.set_places_batches(false);
        }
        harness.shard.request_publish_manifest(
            harness.namespace,
            harness.created_revision,
            IggyTimestamp::now(),
        );
        wait_until("manifest unpublished-whole mark stored", || {
            harness
                .shard
                .plane
                .partitions()
                .get_by_ns(&harness.namespace)
                .unwrap()
                .store_marks_unpublished_whole_batches()
        })
        .await;

        let admission = harness
            .dispatch_writer_send(1, b"stale-send-routes-write")
            .await;
        assert_eq!(admission, PartitionAdmission::Admitted);
        compio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(harness.commit_min(), 0);

        harness.trigger_stale_condition(condition);
        uploader.settle(0, true);
        wait_until("held write replied", || {
            !harness.replies_for(WRITER_TRANSPORT_ID).is_empty()
        })
        .await;

        assert_eq!(
            harness.replies_for(WRITER_TRANSPORT_ID)[0],
            condition.expected_status(),
            "held send_routes write must be rejected after {condition:?}"
        );
        let expected_commits = match condition {
            StaleCondition::FreshnessExpired => 0,
            StaleCondition::RbacRevoked | StaleCondition::SessionEnded => 1,
        };
        assert_eq!(harness.commit_min(), expected_commits);
    })
    .await;
}

async fn assert_fresh_writes_staging_rechecks(condition: StaleCondition) {
    let dir = tempfile::tempdir().unwrap();
    let harness = WaitHarness::new();
    let uploader = GatedFreshUploader::new();
    harness.shard.set_fresh_uploader(Some(uploader.clone()));
    harness.shard.set_fresh_upload_pace(Duration::ZERO, 1);
    harness
        .shard
        .set_fresh_confirm_after(Duration::from_secs(3600));

    let partition = harness.build_partition(Some(dir.path()), true).await;
    harness.materialize_via_reconcile(partition);

    with_pump(&harness.shard, async {
        wait_until("placing partition materialized", || {
            harness
                .shard
                .plane
                .partitions()
                .contains(&harness.namespace)
        })
        .await;

        let admission = harness
            .dispatch_writer_send(1, b"stale-fresh-writes-upload")
            .await;
        assert_eq!(admission, PartitionAdmission::Admitted);
        wait_until("fresh upload in flight", || uploader.started() == 1).await;

        harness.trigger_stale_condition(condition);
        uploader.settle(0, true);
        wait_until("staged write replied", || {
            !harness.replies_for(WRITER_TRANSPORT_ID).is_empty()
        })
        .await;

        assert_eq!(
            harness.replies_for(WRITER_TRANSPORT_ID)[0],
            condition.expected_status(),
            "staged fresh write must be rejected after {condition:?}"
        );
        assert_eq!(harness.commit_min(), 0);
    })
    .await;
}

#[compio::test]
async fn given_expired_freshness_when_write_waits_for_routable_partition_should_reject() {
    assert_routable_wait_rechecks(StaleCondition::FreshnessExpired).await;
}

#[compio::test]
async fn given_revoked_permission_when_write_waits_for_routable_partition_should_reject() {
    assert_routable_wait_rechecks(StaleCondition::RbacRevoked).await;
}

#[compio::test]
async fn given_expired_freshness_when_write_is_parked_should_reject() {
    assert_parked_frame_rechecks(StaleCondition::FreshnessExpired).await;
}

#[compio::test]
async fn given_revoked_permission_when_write_is_parked_should_reject() {
    assert_parked_frame_rechecks(StaleCondition::RbacRevoked).await;
}

#[compio::test]
async fn given_expired_freshness_when_write_is_held_in_send_routes_should_reject() {
    assert_send_routes_hold_rechecks(StaleCondition::FreshnessExpired).await;
}

#[compio::test]
async fn given_revoked_permission_when_write_is_held_in_send_routes_should_reject() {
    assert_send_routes_hold_rechecks(StaleCondition::RbacRevoked).await;
}

#[compio::test]
async fn given_expired_freshness_when_write_is_staged_for_fresh_upload_should_reject() {
    assert_fresh_writes_staging_rechecks(StaleCondition::FreshnessExpired).await;
}

#[compio::test]
async fn given_revoked_permission_when_write_is_staged_for_fresh_upload_should_reject() {
    assert_fresh_writes_staging_rechecks(StaleCondition::RbacRevoked).await;
}

#[compio::test]
async fn given_ended_session_when_write_waits_for_routable_partition_should_reject() {
    assert_routable_wait_rechecks(StaleCondition::SessionEnded).await;
}

#[compio::test]
async fn given_ended_session_when_write_is_parked_should_reject() {
    assert_parked_frame_rechecks(StaleCondition::SessionEnded).await;
}

#[compio::test]
async fn given_ended_session_when_write_is_held_in_send_routes_should_reject() {
    assert_send_routes_hold_rechecks(StaleCondition::SessionEnded).await;
}

#[compio::test]
async fn given_ended_session_when_write_is_staged_for_fresh_upload_should_reject() {
    assert_fresh_writes_staging_rechecks(StaleCondition::SessionEnded).await;
}
