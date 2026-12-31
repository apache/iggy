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

/// A partition write whose routable wait fails (namespace committed, no
/// routing row on this shard, and an owner that does not build the
/// partition within its hold -- the state a teardown/rematerialise churn
/// leaves behind) must answer a nonzero retriable status. A status-0 empty
/// reply is a fabricated success: the SDK grades the send as acknowledged
/// while zero bytes reached any partition.
#[compio::test]
async fn unroutable_partition_send_must_reply_transient_error_not_success() {
    const VSR_CLIENT: u128 = 1;
    const SESSION: u64 = 1;
    const TRANSPORT: u128 = 91;
    const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);

    let bus = SpyBus::default();
    let metadata = IggyMetadata::new(None, None, None, None, TestMux::default(), None);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 1,
            size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: true,
            segment_size: iggy_common::IggyByteSize::from(1_048_576_u64),
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout::default(),
        },
    );
    let mut shard = TestShard::without_inbox(
        ShardIdentity::new(0, "unroutable-send-test".to_string()),
        bus.clone(),
        metadata,
        partitions,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus.clone()),
    );
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let md = shard.plane.metadata();

    // Committed stream 0 / topic 0 / partition 0, applied straight into
    // the STM: the namespace resolves and root authorizes, but no
    // reconciler runs, so the shards table never gains a routing row and
    // the owner ends its hold with `NotFound`.
    md.mux_stm.users().ensure_root_user("iggy", "hash");
    let create_stream = CreateStreamRequest {
        name: WireName::new("stream").unwrap(),
        options: WireOptions::empty(),
    };
    md.mux_stm
        .update(prepare_message(
            Operation::CreateStream,
            VSR_CLIENT,
            1,
            &create_stream.to_bytes(),
        ))
        .unwrap();
    let create_topic = CreateTopicWithAssignmentsRequest {
        request: CreateTopicRequest {
            stream_id: WireIdentifier::numeric(0),
            partitions_count: 1,
            name: WireName::new("topic").unwrap(),
            options: WireOptions::empty(),
        },
        derived_options: WireOptions::empty(),
        partitions: vec![CreatedPartitionAssignment {
            initial_view: 0,
            partition_id: 0,
            consensus_group_id: 1,
            members: Vec::new(),
        }],
        initial_segments_count: 1,
    };
    md.mux_stm
        .update(prepare_message(
            Operation::CreateTopicWithAssignments,
            VSR_CLIENT,
            2,
            &create_topic.to_bytes(),
        ))
        .unwrap();
    assert!(
        md.mux_stm
            .streams()
            .namespace_from_partition(&WireIdentifier::numeric(0), &WireIdentifier::numeric(0), 0)
            .is_some(),
        "seeded namespace must resolve, or the unresolved-namespace path \
         would reply instead of the failed routable wait"
    );

    let send_header = SendMessagesHeader {
        stream_id: WireIdentifier::numeric(0),
        topic_id: WireIdentifier::numeric(0),
        partitioning: WirePartitioning::PartitionId(0),
        messages_count: 1,
    };
    let send_metadata = send_header.to_bytes();
    let mut send_body = Vec::with_capacity(4 + send_metadata.len());
    send_body.extend_from_slice(&u32::try_from(send_metadata.len()).unwrap().to_le_bytes());
    send_body.extend_from_slice(&send_metadata);
    let request = request_message(Operation::SendMessages, VSR_CLIENT, SESSION, 1, &send_body);

    let owner = async {
        let (_, reply) = primary_read(&owner_inbox).await;
        reply.try_send(PartitionReadReply::NotFound).unwrap();
    };
    futures::join!(
        dispatch_partition_request(
            &shard,
            request,
            PartitionRequester {
                vsr_client_id: VSR_CLIENT,
                bound_session: SESSION,
                origin: ClientOrigin::capture(&shard.bus, TRANSPORT),
                acting_user_id: Some(DEFAULT_ROOT_USER_ID),
            },
            None,
            None,
            None,
        ),
        owner,
    );
    assert!(
        owner_inbox.try_recv().is_err(),
        "a write that is not routable must not reach the owner"
    );

    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1, "one reply frame for the failed send");
    let (client, frame) = &replies[0];
    assert_eq!(*client, TRANSPORT, "reply must target the transport id");
    let status = u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
    assert_eq!(
        status,
        IggyError::TransientNotAccepted.as_code(),
        "an unroutable partition write must surface the retriable \
         transient status; status 0 with an empty body grades as a \
         successfully acknowledged send"
    );
}

/// The transport that [`dispatch_write`] answers.
const WRITE_TRANSPORT: u128 = 91;

/// The client of [`dispatch_write`] and its session.
const WRITE_CLIENT: u128 = 1;

const WRITE_SESSION: u64 = 1;

/// A root write to the pre-resolved `namespace`, from a client that saw
/// metadata op `minimum_metadata_op` commit.
async fn dispatch_write(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
    minimum_metadata_op: u64,
) -> PartitionAdmission {
    dispatch_write_on(shard, namespace, minimum_metadata_op, None, None).await
}

/// [`dispatch_write`] of the consumer session `session`, on the
/// connection that `drain` serves.
async fn dispatch_write_on(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
    minimum_metadata_op: u64,
    session: Option<SessionAttachment>,
    drain: Option<&Rc<ClientDrain>>,
) -> PartitionAdmission {
    let origin = ClientOrigin::capture(&shard.bus, WRITE_TRANSPORT);
    dispatch_write_from(
        shard,
        namespace,
        minimum_metadata_op,
        session,
        drain,
        origin,
    )
    .await
}

/// [`dispatch_write_on`] of a request that arrived as `origin` says.
async fn dispatch_write_from(
    shard: &Rc<TestShard>,
    namespace: IggyNamespace,
    minimum_metadata_op: u64,
    session: Option<SessionAttachment>,
    drain: Option<&Rc<ClientDrain>>,
    origin: ClientOrigin,
) -> PartitionAdmission {
    let request = request_message(Operation::SendMessages, WRITE_CLIENT, WRITE_SESSION, 1, &[])
        .transmute_header(|old, header: &mut RoutedRequestHeader| {
            *header = old;
            header.minimum_metadata_op = minimum_metadata_op;
        });
    let in_flight = match drain {
        Some(drain) => Some(drain.admit(Admission::Cap).await),
        None => None,
    };
    dispatch_partition_request(
        shard,
        request,
        PartitionRequester {
            vsr_client_id: WRITE_CLIENT,
            bound_session: WRITE_SESSION,
            origin,
            acting_user_id: Some(DEFAULT_ROOT_USER_ID),
        },
        session.map(|session| (WRITE_CLIENT, session)),
        Some(namespace.inner()),
        in_flight,
    )
    .await
}

/// The origin of a write that arrived so long ago that `left` of its
/// admission budget remains.
fn origin_with_admission_left(bus: &SpyBus, left: Duration) -> ClientOrigin {
    bus.monotonic.set(Some(0));
    let origin = ClientOrigin::capture(bus, WRITE_TRANSPORT);
    let waited = PARTITION_ADMISSION_BUDGET.checked_sub(left).unwrap();
    bus.monotonic
        .set(Some(u64::try_from(waited.as_micros()).unwrap()));
    origin
}

/// The status of each frame that [`dispatch_write`] answered with.
fn write_statuses(bus: &SpyBus) -> Vec<u32> {
    bus.client_replies
        .borrow()
        .iter()
        .map(|(client, frame)| {
            assert_eq!(*client, WRITE_TRANSPORT);
            bytemuck::checked::try_pod_read_unaligned::<ReplyHeader>(
                &frame[..size_of::<ReplyHeader>()],
            )
            .unwrap()
            .status
        })
        .collect()
}

/// Ends the session of [`dispatch_write`] at metadata op `ended_op`.
fn end_write_session(shard: &TestShard, ended_op: u64) {
    assert!(
        shard
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .end_session(WRITE_CLIENT, DEFAULT_ROOT_USER_ID, WRITE_SESSION, ended_op),
        "the session was live"
    );
}

/// A shard whose only peer is the returned owner inbox, with one committed
/// partition that no route names.
fn shard_without_route(bus: &SpyBus) -> (Rc<TestShard>, Receiver<ShardFrame>, IggyNamespace) {
    let mut shard = test_shard(bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let namespace = create_one_partition(&shard);
    (Rc::new(shard), owner_inbox, namespace)
}

/// Without a routing row the dispatcher asks the owner, which holds the
/// read until it has built the partition. The dispatcher sends one read
/// and arms one timer, the reply budget of that read: no poll of the
/// routing table runs beside it.
#[compio::test]
async fn given_missing_row_when_waiting_for_routable_should_ask_the_owner_once() {
    let bus = SpyBus::default();
    // The answer of the owner ends the wait, never a timer.
    bus.frozen_timers.set(true);
    let (shard, owner_inbox, namespace) = shard_without_route(&bus);

    let mut write = Box::pin(dispatch_write(&shard, namespace, 0));
    assert!(
        futures::poll!(write.as_mut()).is_pending(),
        "the write waits for the owner"
    );
    let (asked, reply) = primary_read(&owner_inbox)
        .now_or_never()
        .expect("the dispatcher asks the owner before it waits");
    assert_eq!(asked, namespace);
    assert_eq!(bus.sleeps.borrow().len(), 1, "{:?}", bus.sleeps.borrow());
    reply
        .try_send(PartitionReadReply::Primary {
            configuration_epoch: 0,
            view: 0,
            primary: 0,
        })
        .unwrap();

    assert_eq!(write.await, PartitionAdmission::Admitted);
    assert!(
        matches!(
            owner_inbox.try_recv(),
            Ok(ShardFrame::Lifecycle(
                LifecycleFrame::PartitionSubmit { .. }
            ))
        ),
        "the write follows the one read to the owner"
    );
}

/// A route can name group membership that this node has not applied yet.
/// The request waits for the frontier, and is stamped with the frontier
/// that the wait reached.
#[compio::test]
async fn given_lagging_metadata_when_partition_request_arrives_should_wait_for_the_frontier() {
    const LOCAL_FRONTIER: u64 = 10;
    const ROUTE_FRONTIER: u64 = 11;
    let bus = SpyBus::default();
    // The frontier ends the wait, never its budget.
    bus.frozen_timers.set(true);
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);
    let frontier = shard.plane.metadata().applied_frontier();
    frontier.advance(LOCAL_FRONTIER);

    let mut write = Box::pin(dispatch_write(&shard, namespace, ROUTE_FRONTIER));
    assert!(
        futures::poll!(write.as_mut()).is_pending(),
        "a request ahead of local metadata waits"
    );
    assert!(bus.client_replies.borrow().is_empty());
    frontier.advance(ROUTE_FRONTIER);

    assert_eq!(write.await, PartitionAdmission::Admitted);
    let ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { request, .. }) =
        owner_inbox.try_recv().unwrap()
    else {
        panic!("the dispatcher must submit the write");
    };
    assert_eq!(request.header().metadata_watermark, ROUTE_FRONTIER);
    assert!(bus.client_replies.borrow().is_empty());
}

/// A node that stays behind refuses the request with the same retryable
/// status as before, after one partition request budget, and counts the
/// refusal. A request without a connection drain, as one over HTTP, waits
/// each time.
#[compio::test]
async fn given_lagging_metadata_when_the_frontier_budget_ends_should_deny_as_before() {
    const LOCAL_FRONTIER: u64 = 10;
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = route_one_partition(&shard);
    let frontier = shard.plane.metadata().applied_frontier();
    frontier.advance(LOCAL_FRONTIER);
    let budget = frontier.partition_request_budget();
    let refused = IggyError::TransientNotAccepted.as_code();

    let admission = dispatch_write(&shard, namespace, LOCAL_FRONTIER + 1).await;

    assert_eq!(admission, PartitionAdmission::Denied);
    assert_eq!(write_statuses(&bus), [refused]);
    assert_eq!(*bus.sleeps.borrow(), [budget]);
    assert_eq!(
        shard.metrics().partition_request_frontier_refusals_value(),
        1
    );

    dispatch_write(&shard, namespace, LOCAL_FRONTIER + 1).await;

    assert_eq!(write_statuses(&bus), [refused, refused]);
    assert_eq!(*bus.sleeps.borrow(), [budget, budget]);
}

/// The frames that a connection sent behind a request that waited in vain
/// do not wait one after the other. The mark is of the connection, and it
/// ends when the frontier moves.
#[compio::test]
async fn given_a_frontier_wait_in_vain_when_the_connection_sends_more_requests_should_refuse_them_at_once_until_the_frontier_moves()
 {
    const LOCAL_FRONTIER: u64 = 10;
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = route_one_partition(&shard);
    let frontier = shard.plane.metadata().applied_frontier();
    frontier.advance(LOCAL_FRONTIER);
    let budget = frontier.partition_request_budget();
    let refused = IggyError::TransientNotAccepted.as_code();
    let config = ServerConfig::default();
    let drain = Rc::new(ClientDrain::new(&config));
    let other = Rc::new(ClientDrain::new(&config));

    dispatch_write_on(&shard, namespace, LOCAL_FRONTIER + 1, None, Some(&drain)).await;
    assert_eq!(*bus.sleeps.borrow(), [budget]);

    dispatch_write_on(&shard, namespace, LOCAL_FRONTIER + 2, None, Some(&drain)).await;
    assert_eq!(
        *bus.sleeps.borrow(),
        [budget],
        "the next request of the connection waits for nothing"
    );
    assert_eq!(write_statuses(&bus), [refused, refused]);
    assert_eq!(
        shard.metrics().partition_request_frontier_refusals_value(),
        2
    );

    dispatch_write_on(&shard, namespace, LOCAL_FRONTIER + 1, None, Some(&other)).await;
    assert_eq!(
        *bus.sleeps.borrow(),
        [budget, budget],
        "another connection waits for itself"
    );

    frontier.advance(LOCAL_FRONTIER + 1);
    dispatch_write_on(&shard, namespace, LOCAL_FRONTIER + 2, None, Some(&drain)).await;
    assert_eq!(
        *bus.sleeps.borrow(),
        [budget, budget, budget],
        "the connection waits again for a frontier that moved"
    );
    assert_eq!(write_statuses(&bus), [refused; 4]);
}

/// A write that waited in the queue of its connection can have less than
/// one frontier budget before its client gives up, and its wait ends
/// there. That says nothing about the frontier, so the next write of the
/// connection waits again.
#[compio::test]
async fn given_a_write_late_in_its_admission_budget_when_the_frontier_stays_behind_should_wait_only_the_time_left()
 {
    const LOCAL_FRONTIER: u64 = 10;
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = route_one_partition(&shard);
    let frontier = shard.plane.metadata().applied_frontier();
    frontier.advance(LOCAL_FRONTIER);
    let budget = frontier.partition_request_budget();
    let left = budget / 2;
    let drain = Rc::new(ClientDrain::new(&ServerConfig::default()));
    let origin = origin_with_admission_left(&bus, left);

    let admission = dispatch_write_from(
        &shard,
        namespace,
        LOCAL_FRONTIER + 1,
        None,
        Some(&drain),
        origin,
    )
    .await;

    assert_eq!(admission, PartitionAdmission::Denied);
    assert_eq!(
        write_statuses(&bus),
        [IggyError::TransientNotAccepted.as_code()]
    );
    assert_eq!(*bus.sleeps.borrow(), [left]);

    dispatch_write_on(&shard, namespace, LOCAL_FRONTIER + 1, None, Some(&drain)).await;
    assert_eq!(
        *bus.sleeps.borrow(),
        [left, budget],
        "a wait that the arrival cut short must not end the waits of the connection"
    );
}

/// The read that asks the owner of a partition without a routing row
/// shares the admission budget. Its own budget would let the refusal, or
/// the submit, come after the client gave up.
#[compio::test]
async fn given_missing_row_when_a_late_write_asks_the_owner_should_wait_only_the_time_left() {
    const LEFT: Duration = Duration::from_secs(2);
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    let (shard, owner_inbox, namespace) = shard_without_route(&bus);
    let origin = origin_with_admission_left(&bus, LEFT);

    let admission = dispatch_write_from(&shard, namespace, 0, None, None, origin).await;

    assert_eq!(admission, PartitionAdmission::Denied);
    assert_eq!(
        write_statuses(&bus),
        [IggyError::TransientNotAccepted.as_code()]
    );
    assert_eq!(*bus.sleeps.borrow(), [LEFT]);
    assert!(
        primary_read(&owner_inbox).now_or_never().is_some(),
        "the owner was asked"
    );
}

/// A write whose admission budget ended in the queue of its connection
/// waits for nothing. Without a routing row it is refused, and the owner
/// is not asked for an answer that nobody waits for.
#[compio::test]
async fn given_no_admission_time_left_when_the_row_is_missing_should_refuse_without_asking_the_owner()
 {
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    let (shard, owner_inbox, namespace) = shard_without_route(&bus);
    let origin = origin_with_admission_left(&bus, Duration::ZERO);

    let admission = dispatch_write_from(&shard, namespace, 0, None, None, origin).await;

    assert_eq!(admission, PartitionAdmission::Denied);
    assert_eq!(
        write_statuses(&bus),
        [IggyError::TransientNotAccepted.as_code()]
    );
    assert!(bus.sleeps.borrow().is_empty(), "{:?}", bus.sleeps.borrow());
    assert!(
        owner_inbox.try_recv().is_err(),
        "the owner must not be asked"
    );
}

/// A write that spent its admission budget in the queue of its connection
/// and needs no wait took the fast path to the owner. Its reply wait could
/// then end after its client gave up.
#[compio::test]
async fn given_no_admission_time_left_when_a_write_needs_no_wait_should_refuse_it_before_the_owner()
{
    const LOCAL_FRONTIER: u64 = 10;
    let bus = SpyBus::default();
    bus.frozen_timers.set(true);
    let mut shard = test_shard(&bus, 0, 1, 1);
    let (sender, owner_inbox, _owner_replies) = shard_channel(0, 1, 1);
    shard.attach_senders(vec![sender]);
    let shard = Rc::new(shard);
    let namespace = route_one_partition(&shard);
    shard
        .plane
        .metadata()
        .applied_frontier()
        .advance(LOCAL_FRONTIER);
    let origin = origin_with_admission_left(&bus, Duration::ZERO);

    let admission =
        dispatch_write_from(&shard, namespace, LOCAL_FRONTIER, None, None, origin).await;

    assert_eq!(admission, PartitionAdmission::Denied);
    assert_eq!(
        write_statuses(&bus),
        [IggyError::TransientNotAccepted.as_code()]
    );
    assert!(
        owner_inbox.try_recv().is_err(),
        "the owner must not get the write"
    );
}

/// A session that ended is told so at once, whatever the frontier is.
#[compio::test]
async fn given_an_ended_session_ahead_of_the_frontier_when_a_partition_request_arrives_should_refuse_stale_client_without_a_wait()
 {
    const LOCAL_FRONTIER: u64 = 10;
    let bus = SpyBus::default();
    bus.instant_timers.set(true);
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let namespace = route_one_partition(&shard);
    let frontier = shard.plane.metadata().applied_frontier();
    frontier.advance(LOCAL_FRONTIER);
    let session = attach_root_session(&shard, WRITE_CLIENT, WRITE_SESSION);
    end_write_session(&shard, LOCAL_FRONTIER);

    let admission =
        dispatch_write_on(&shard, namespace, LOCAL_FRONTIER + 1, Some(session), None).await;

    assert_eq!(admission, PartitionAdmission::Denied);
    assert_eq!(write_statuses(&bus), [IggyError::StaleClient.as_code()]);
    assert!(bus.sleeps.borrow().is_empty(), "{:?}", bus.sleeps.borrow());
}

/// The session can end while its request waits for the frontier.
#[compio::test]
async fn given_a_session_that_ends_during_the_frontier_wait_when_the_frontier_arrives_should_refuse_stale_client()
 {
    const LOCAL_FRONTIER: u64 = 10;
    let bus = SpyBus::default();
    // The frontier ends the wait, never its budget.
    bus.frozen_timers.set(true);
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let frontier = shard.plane.metadata().applied_frontier();
    frontier.advance(LOCAL_FRONTIER);
    let session = attach_root_session(&shard, WRITE_CLIENT, WRITE_SESSION);

    let mut admission = Box::pin(admit_partition_request(
        &shard,
        LOCAL_FRONTIER + 1,
        Some(&session),
        None,
        || PARTITION_ADMISSION_BUDGET,
    ));
    assert!(
        futures::poll!(admission.as_mut()).is_pending(),
        "a request ahead of local metadata waits"
    );
    end_write_session(&shard, LOCAL_FRONTIER + 1);
    frontier.advance(LOCAL_FRONTIER + 1);

    assert!(matches!(admission.await, Err(IggyError::StaleClient)));
}

#[compio::test]
async fn tombstoned_partition_send_without_owner_must_not_reach_client() {
    const TRANSPORT: u128 = 91;
    const SESSION: u64 = 1;

    let bus = SpyBus::default();
    let metadata = IggyMetadata::new(None, None, None, None, TestMux::default(), None);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 1,
            size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: true,
            segment_size: iggy_common::IggyByteSize::from(1_048_576_u64),
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout::default(),
        },
    );
    let shard = Rc::new(TestShard::without_inbox(
        ShardIdentity::new(0, "tombstoned-send-test".to_string()),
        bus.clone(),
        metadata,
        partitions,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus.clone()),
    ));

    let namespace = IggyNamespace::new(0, 0, 0);
    shard.plane.partitions().tombstone(namespace);

    let request = request_message(Operation::SendMessages, TRANSPORT, SESSION, 1, &[])
        .transmute_header(|header, new_header: &mut RoutedRequestHeader| {
            *new_header = header;
            new_header.group = namespace.inner();
        });
    shard.on_message(MessageBag::Request(request)).await;

    assert!(
        bus.client_replies.borrow().is_empty(),
        "a consensus client id cannot identify this request's reply owner"
    );
}

#[compio::test]
async fn given_a_copy_recovery_refused_when_a_restarted_member_probes_should_bound_its_view_without_trust()
 {
    const PROBER_BOOT: u128 = (7 << 64) | 3;

    let bus = SpyBus::default();
    let shard = test_shard(&bus, 1, 2, 11);
    let namespace = create_one_partition(&shard);
    let created_revision = shard
        .plane
        .metadata()
        .mux_stm
        .streams()
        .with_committed_partition(namespace, |partition| partition.created_revision)
        .expect("committed partition");
    shard.plane.partitions().refuse(namespace, created_revision);
    shard
        .plane
        .partitions()
        .set_refused_view(namespace, created_revision, 19);
    let prober = VsrConsensus::new(
        1,
        0,
        2,
        namespace.inner(),
        SpyBus::default(),
        LocalPipeline::new(),
    );
    prober.set_partition_incarnation(created_revision);
    prober.set_incarnation(PROBER_BOOT);
    prober.require_recovery_view();

    shard
        .on_message(MessageBag::PrepareProgress(prober.storage_view_probe()))
        .await;

    let (target, reply) = bus.sole_replica_send::<PrepareProgressHeader>();
    assert_eq!(target, 0, "the answer goes to the prober's node");
    assert_eq!(reply.kind, PrepareProgressHeader::RECOVERY_REPLY);
    assert_eq!((reply.view, reply.ready), (19, 0));
    assert_eq!(reply.recovery_flags, PrepareProgressHeader::HISTORY_MISSING);
    assert!(prober.handle_storage_view(&reply).is_none());
    assert_eq!(prober.view(), 19);
    assert!(
        !prober.awaits_recovery_view(),
        "the refused copy counts as a member that answered"
    );
    assert!(
        !prober.roster_holds_no_history(),
        "a refused copy may hold history, so the group is never elected fresh"
    );
}

#[compio::test]
async fn given_a_do_view_change_from_an_unregistered_boot_when_the_challenge_registers_it_should_seat_the_vote()
 {
    const PEER_BOOT: u128 = (9 << 64) | 5;

    let bus = SpyBus::default();
    let shard = test_shard(&bus, 1, 3, 11);
    let vote = Message::<DoViewChangeHeader>::new(size_of::<DoViewChangeHeader>())
        .transmute_header(|_, header: &mut DoViewChangeHeader| {
            header.command = Command::DoViewChange;
            header.cluster = 1;
            header.group = METADATA_GROUP;
            header.view = 1;
            header.replica = 2;
            header.incarnation = PEER_BOOT;
            header.flags = DoViewChangeHeader::FLAG_LOG_SCANNED;
            header.size = u32::try_from(size_of::<DoViewChangeHeader>()).expect("header size");
        });

    let earlier_vote =
        vote.clone()
            .transmute_header(|previous, header: &mut DoViewChangeHeader| {
                *header = previous;
                header.incarnation = PEER_BOOT - 2;
            });
    shard
        .on_message(MessageBag::DoViewChange(earlier_vote))
        .await;
    bus.replica_sends.borrow_mut().clear();
    shard.on_message(MessageBag::DoViewChange(vote)).await;

    let (target, challenge) = bus.sole_replica_send::<PrepareProgressHeader>();
    assert_eq!(
        target, 2,
        "the refused vote draws a challenge to its sender"
    );
    bus.replica_sends.borrow_mut().clear();
    let answer = Message::<PrepareProgressHeader>::new(size_of::<PrepareProgressHeader>())
        .transmute_header(|_, header: &mut PrepareProgressHeader| {
            header.command = Command::PrepareProgress;
            header.size = u32::try_from(size_of::<PrepareProgressHeader>()).expect("header size");
            header.cluster = 1;
            header.replica = 2;
            header.group = METADATA_GROUP;
            header.nonce = challenge.nonce;
            header.observed_op = challenge.observed_op;
            header.kind = PrepareProgressHeader::RECOVERY_REPLY;
            header.ready = 1;
            header.incarnation = PEER_BOOT;
            header.seal();
        });
    shard.on_message(MessageBag::PrepareProgress(answer)).await;

    let consensus = shard
        .plane
        .metadata()
        .consensus
        .as_ref()
        .expect("metadata replica");
    assert_eq!(
        consensus.view(),
        1,
        "the parked vote brings its candidate into the view change, with no retransmit"
    );
}

#[compio::test]
async fn unroutable_operation_without_owner_must_not_reach_client() {
    const TRANSPORT: u128 = 91;
    const SESSION: u64 = 1;

    let bus = SpyBus::default();
    let metadata = IggyMetadata::new(None, None, None, None, TestMux::default(), None);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 1,
            size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: true,
            segment_size: iggy_common::IggyByteSize::from(1_048_576_u64),
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout::default(),
        },
    );
    let shard = Rc::new(TestShard::without_inbox(
        ShardIdentity::new(0, "unroutable-operation-test".to_string()),
        bus.clone(),
        metadata,
        partitions,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus.clone()),
    ));

    let request = request_message(Operation::DeleteSegments, TRANSPORT, SESSION, 1, &[]);
    shard.on_message(MessageBag::Request(request)).await;

    assert!(
        bus.client_replies.borrow().is_empty(),
        "a consensus client id cannot identify this request's reply owner"
    );
}

/// The replicated halves of the same hole. A prepare or an ack whose
/// operation no plane claims reaches the same terminator, and there is no
/// client to answer, so the counter and the log are the only record. Dropping
/// it is the only option: nothing journals or acks an operation no plane
/// owns.
#[compio::test]
async fn unroutable_replicated_frames_must_be_dropped_and_counted() {
    const TRANSPORT: u128 = 91;

    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, 1));
    let unroutable_drops = || {
        shard
            .metrics()
            .frame_drop_count(frame_drop_variant::CONSENSUS, frame_drop_reason::UNROUTABLE)
    };

    let prepare = prepare_message(Operation::DeleteSegments, TRANSPORT, 1, &[]);
    shard.on_message(MessageBag::Prepare(prepare)).await;
    assert_eq!(
        unroutable_drops(),
        1,
        "a prepare no plane claims must be counted, not absorbed by the chain"
    );

    shard
        .on_message(MessageBag::PrepareOk(prepare_ok_message(
            Operation::DeleteSegments,
            1,
        )))
        .await;
    assert_eq!(
        unroutable_drops(),
        2,
        "an ack no plane claims must be counted, not absorbed by the chain"
    );

    assert!(
        bus.client_replies.borrow().is_empty(),
        "replicated frames answer nobody on this node"
    );
}

/// Bare `PrepareOk` for the routing guard: only `operation`, `group` and `op`
/// are read before the plane chain, so the rest stays zeroed.
fn prepare_ok_message(operation: Operation, op: u64) -> Message<PrepareOkHeader> {
    let header_size = size_of::<PrepareOkHeader>();
    let mut msg = Message::<PrepareOkHeader>::new(header_size);
    let header = bytemuck::checked::try_from_bytes_mut::<PrepareOkHeader>(
        &mut msg.as_mut_slice()[..header_size],
    )
    .expect("zeroed bytes form a valid PrepareOkHeader");
    header.command = Command::PrepareOk;
    header.size = u32::try_from(header_size).expect("ack size fits u32");
    header.operation = operation;
    header.op = op;
    header.group = server_common::sharding::METADATA_GROUP;
    msg
}

/// A send parked for a namespace that is torn down before materialising
/// (create -> delete before the reconciler's `InsertOwned`) is discarded
/// on `ConfirmRemove`. The discard must stage the same retriable
/// transient deny toward the client -- through the shard's own pump as a
/// `ForwardClientSend` -- instead of dropping the request without any
/// reply.
#[compio::test]
async fn discarded_parked_partition_send_must_reply_transient_error_not_silence() {
    const TRANSPORT: u128 = 91;
    const SESSION: u64 = 1;
    const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
    // This test does not dispatch disk polls, so keep that lane minimal.
    const POLL_COMPLETION_CAPACITY: usize = 1;

    let bus = SpyBus::default();
    let metadata = IggyMetadata::new(None, None, None, None, TestMux::default(), None);
    let partitions = IggyPartitions::new(
        ShardId::new(0),
        PartitionsConfig {
            messages_required_to_save: 1,
            size_of_messages_required_to_save: iggy_common::IggyByteSize::from(1024_u64),
            disk_io: server_common::disk_io::DiskIo::Buffered,
            validate_checksum: true,
            segment_size: iggy_common::IggyByteSize::from(1_048_576_u64),
            preallocate_segments: false,
            key_context: Arc::default(),
            path_layout: PartitionPathLayout::default(),
        },
    );
    // Real sender ring so the staged deny is observable: the test holds
    // the receiving ends of this shard's own lanes. The deny is a client
    // Reply forward, so it lands on the REPLY lane.
    let (sender, _pump_rx, reply_rx) = shard_channel(0, 16, 16);
    let (_inbox_tx, inbox_rx, reply_inbox_rx) = shard_channel(0, 1, 1);
    let shard = TestShard::new(
        ShardIdentity::new(0, "discarded-parked-send-test".to_string()),
        bus.clone(),
        Rc::new(NoopHost),
        metadata,
        partitions,
        vec![sender],
        inbox_rx,
        reply_inbox_rx,
        POLL_COMPLETION_CAPACITY,
        None,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), bus.clone()),
        None,
        false,
        ShardMetrics::for_shard(),
    )
    .expect("single-sender ring is canonically ordered");

    let namespace = IggyNamespace::new(0, 0, 0);
    let request = request_message(Operation::SendMessages, TRANSPORT, SESSION, 1, &[])
        .transmute_header(|header, new_header: &mut RoutedRequestHeader| {
            *new_header = header;
            new_header.group = namespace.inner();
        });
    // Namespace neither materialised nor tombstoned: the frame parks.
    shard.on_message(MessageBag::Request(request)).await;

    shard.enqueue_reconcile_op(ReconcileOp::ConfirmRemove { namespace });
    shard.apply_reconcile_ops();

    let mut denies = Vec::new();
    while let Ok(frame) = reply_rx.try_recv() {
        if let ShardFrame::Lifecycle(LifecycleFrame::ForwardClientSend { client_id, msg }) = frame {
            denies.push((client_id, msg.into_contiguous().as_slice().to_vec()));
        }
    }
    assert_eq!(
        denies.len(),
        1,
        "discarding a parked client request must stage exactly one deny \
         reply; silence wedges the connection's lockstep decode"
    );
    let (client, frame) = &denies[0];
    assert_eq!(*client, TRANSPORT, "deny must target the request's client");
    let status = u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
    assert_eq!(
        status,
        IggyError::TransientNotAccepted.as_code(),
        "a discarded parked send must surface the retriable transient \
         status so the SDK replays it instead of timing out"
    );
}
