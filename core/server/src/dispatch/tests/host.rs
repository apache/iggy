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
use consensus::BootstrapPhase;
use iggy_common::StorageIncarnation;
use metadata::stm::cluster::{MetadataTransitionRecord, StoredConfiguration};
use metadata::stm::stream::StreamsInner;
use metadata::stm::user::Users;

/// A test shard wired to its own lanes (the held sender feeds them),
/// for the reply-lane pump tests below.
fn reply_lane_test_shard(name: &str) -> (SpyBus, shard::TaggedSender, Rc<TestShard>) {
    // These tests do not dispatch disk polls, so keep that lane minimal.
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
    let (sender, inbox_rx, reply_inbox_rx) = shard_channel(0, 16, 16);
    let lane_sender = sender.clone();
    let shard = TestShard::new(
        ShardIdentity::new(0, name.to_string()),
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
    (bus, lane_sender, Rc::new(shard))
}

#[compio::test]
async fn pump_live_arm_processes_reply_lane_forwards() {
    const TRANSPORT: u128 = 92;
    let (bus, lane_sender, shard) = reply_lane_test_shard("reply-lane-live-arm-test");
    let (stop_tx, stop_rx) = shard::channel::<()>(1);
    let pump_shard = Rc::clone(&shard);
    let pump = compio::runtime::spawn(async move {
        pump_shard
            .run_message_pump(stop_rx, Arc::new(AtomicBool::new(false)))
            .await;
    });
    lane_sender
        .reply_sender()
        .try_send(reply_lane_forward(TRANSPORT))
        .unwrap();
    // No main-lane traffic wakes the pump: only its reply arm can record this refusal.
    compio::time::timeout(std::time::Duration::from_secs(5), async {
        while shard.metrics().frame_drops_value() == 0 {
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the live reply arm must process a forward");
    stop_tx.try_send(()).unwrap();
    let _ = pump.await;
    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::FORWARD_CLIENT_SEND,
            shard::metrics::frame_drop_reason::DELIVERY_FAILED
        ),
        1
    );
    assert!(
        bus.client_replies.borrow().is_empty(),
        "a forward without its owner is refused"
    );
}

#[compio::test]
async fn pump_shutdown_drain_processes_reply_lane_forwards() {
    const TRANSPORT: u128 = 93;
    let (bus, lane_sender, shard) = reply_lane_test_shard("reply-lane-drain-test");
    lane_sender
        .reply_sender()
        .try_send(reply_lane_forward(TRANSPORT))
        .unwrap();
    // A pre-armed stop makes the shutdown drain own the queued reply frame.
    let (stop_tx, stop_rx) = shard::channel::<()>(1);
    stop_tx.try_send(()).unwrap();
    shard
        .run_message_pump(stop_rx, Arc::new(AtomicBool::new(false)))
        .await;
    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::FORWARD_CLIENT_SEND,
            shard::metrics::frame_drop_reason::DELIVERY_FAILED
        ),
        1
    );
    assert!(
        bus.client_replies.borrow().is_empty(),
        "a forward without its owner is refused"
    );
}

/// A shard built on [`NoopHost`] routes the host-bound lifecycle frames
/// like any other: the host drops the carried reply sender, so the
/// waiting side sees a disconnect instead of hanging on the pump, and
/// the pump goes on serving frames afterwards.
#[compio::test]
async fn noop_host_drops_host_bound_replies_and_keeps_the_pump_alive() {
    const TRANSPORT: u128 = 94;
    const BUDGET: std::time::Duration = std::time::Duration::from_secs(5);
    let (bus, lane_sender, shard) = reply_lane_test_shard("noop-host-test");
    let (list_reply, list_rx) = shard::channel::<Vec<ConnectedClientInfo>>(1);
    let (submit_reply, submit_rx) = shard::channel::<Option<Message<GenericHeader>>>(1);
    lane_sender
        .try_send(ShardFrame::lifecycle(LifecycleFrame::ListClients {
            reply: ListClientsReply::Clients(list_reply),
        }))
        .expect("inbox has capacity");
    lane_sender
        .try_send(ShardFrame::lifecycle(LifecycleFrame::MetadataSubmit(
            MetadataSubmit::ClientRequest {
                request: Message::<GenericHeader>::new(size_of::<GenericHeader>()),
                reply: submit_reply,
            },
        )))
        .expect("inbox has capacity");

    let (stop_tx, stop_rx) = shard::channel::<()>(1);
    let pump_shard = Rc::clone(&shard);
    let pump = compio::runtime::spawn(async move {
        pump_shard
            .run_message_pump(stop_rx, Arc::new(AtomicBool::new(false)))
            .await;
    });

    let list = compio::time::timeout(BUDGET, list_rx.recv())
        .await
        .expect("the pump must process the list-clients frame");
    let submit = compio::time::timeout(BUDGET, submit_rx.recv())
        .await
        .expect("the pump must process the metadata-submit frame");
    assert!(
        list.is_err(),
        "a noop host answers list-clients by dropping the reply sender"
    );
    assert!(
        submit.is_err(),
        "a noop host answers metadata-submit by dropping the reply sender"
    );

    // Its processing proves the pump outlived both host-bound frames.
    lane_sender
        .reply_sender()
        .try_send(reply_lane_forward(TRANSPORT))
        .expect("reply lane has capacity");
    compio::time::timeout(BUDGET, async {
        while shard.metrics().frame_drops_value() == 0 {
            compio::time::sleep(std::time::Duration::from_millis(1)).await;
        }
    })
    .await
    .expect("the pump must keep serving after the host-bound frames");
    stop_tx.try_send(()).expect("stop channel has capacity");
    let _ = pump.await;

    assert_eq!(
        shard.metrics().frame_drop_count(
            shard::metrics::frame_drop_variant::FORWARD_CLIENT_SEND,
            shard::metrics::frame_drop_reason::DELIVERY_FAILED
        ),
        1
    );
    assert!(bus.client_replies.borrow().is_empty());
}

/// The `GET_CLUSTER_METADATA` auth gate holds on every roster shape: it
/// describes the private replica network, and a client that dialed a
/// backup reaches the cluster by logging in there (the backup forwards
/// the register), not by reading the topology first.
///
/// The denial must be a plain Reply on the status channel, not an
/// Eviction: no session exists yet, and a session-terminal frame makes
/// SDKs drop the connection their login is about to use.
#[compio::test]
async fn pre_auth_cluster_metadata_denied_on_every_roster() {
    use configs::cluster::{ClusterNodeConfig, TransportPorts};
    use iggy_binary_protocol::{GenericHeader, ReplyHeader};

    const TRANSPORT: u128 = 91;
    const COMMAND_OFFSET: usize = std::mem::offset_of!(GenericHeader, command);
    const STATUS_OFFSET: usize = std::mem::offset_of!(ReplyHeader, status);
    const OP_OFFSET: usize = std::mem::offset_of!(ReplyHeader, op);
    const COMMIT_OFFSET: usize = std::mem::offset_of!(ReplyHeader, commit);

    fn metadata_read() -> Message<GenericHeader> {
        let header_size = size_of::<RequestHeader>();
        let mut message = Message::<RequestHeader>::new(header_size);
        {
            let header = bytemuck::checked::from_bytes_mut::<RequestHeader>(
                &mut message.as_mut_slice()[..header_size],
            );
            *header = RequestHeader {
                command: Command::Request,
                operation: Operation::NonReplicated,
                size: u32::try_from(header_size).expect("header fits u32"),
                client: TRANSPORT,
                ..Default::default()
            };
            header.reserved[..4].copy_from_slice(&GET_CLUSTER_METADATA_CODE.to_le_bytes());
        }
        message.into_generic()
    }

    fn roster_node(name: &str) -> ClusterNodeConfig {
        ClusterNodeConfig {
            rack: None,
            name: name.to_owned(),
            ip: Some("127.0.0.1".to_owned()),
            hostname: None,
            advertised_address: None,
            advertised_addresses: Vec::new(),
            replica_id: 0,
            ports: TransportPorts::default(),
        }
    }

    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    let server_config = Arc::new(ServerConfig::default());

    let multi_node = Rc::new(ClusterRoster {
        enabled: true,
        name: "test-cluster".to_owned(),
        geo_origin: String::new(),
        nodes: ["node-0", "node-1"]
            .map(|name| {
                configs::cluster::ResolvedClusterNode::try_from(roster_node(name))
                    .expect("valid roster node")
            })
            .to_vec(),
        self_advertised: "127.0.0.1".to_owned(),
        configured_ports: TransportPorts::default(),
        bound_ports: Arc::default(),
        metadata_primary: Arc::new(std::sync::atomic::AtomicU8::new(
            crate::cluster_meta::METADATA_PRIMARY_UNKNOWN,
        )),
    });
    // Default roster is disabled / single node; the installed one is a
    // real cluster. Neither serves an unbound caller.
    for roster in [None, Some(multi_node)] {
        if let Some(roster) = roster {
            sessions.borrow_mut().set_cluster_roster(roster);
        }
        handle_client_request(
            &shard,
            ClientDispatch {
                sessions: &sessions,
                server_config: &server_config,
                queues: &ClientRequestQueues::default(),
            },
            &Rc::new(ClientDrain::new(&server_config)),
            ClientOrigin::capture(&shard.bus, TRANSPORT),
            metadata_read(),
            None,
        )
        .await;
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "gated read must still produce a frame");
        let (client, frame) = &replies[0];
        assert_eq!(*client, TRANSPORT);
        assert_eq!(
            frame[COMMAND_OFFSET],
            Command::Reply as u8,
            "an unbound cluster-metadata read must be denied with a Reply, not evicted"
        );
        let status =
            u32::from_le_bytes(frame[STATUS_OFFSET..STATUS_OFFSET + 4].try_into().unwrap());
        assert_eq!(
            status,
            IggyError::Unauthenticated.as_code(),
            "deny reply status must be Unauthenticated"
        );
        let op = u64::from_le_bytes(frame[OP_OFFSET..OP_OFFSET + 8].try_into().unwrap());
        assert_eq!(op, 0, "pre-auth deny carries no session, so op must be 0");
        let commit =
            u64::from_le_bytes(frame[COMMIT_OFFSET..COMMIT_OFFSET + 8].try_into().unwrap());
        assert_eq!(commit, 0, "pre-auth deny must not disclose commit activity");
        drop(replies);
        bus.client_replies.borrow_mut().clear();
    }
}

/// The classifier is the funnel's probe chain as data: every row pins
/// one routing decision, and the labeled rows pin the probe ORDERINGS
/// the funnel relies on.
#[test]
fn classify_pins_probe_order() {
    let cases = non_replicated_classify_cases()
        .into_iter()
        .chain(replicated_classify_cases());
    for (label, header, bound, expected) in cases {
        assert_eq!(classify(&header, bound), expected, "{label}");
    }
}

fn routed(operation: Operation, session: u64, request: u64) -> RoutedRequestHeader {
    RoutedRequestHeader {
        command: Command::Request,
        operation,
        client: 7,
        session,
        request,
        ..Default::default()
    }
}

fn nr(nr_code: u32) -> RoutedRequestHeader {
    let mut header = routed(Operation::NonReplicated, 0, 0);
    header.reserved[..4].copy_from_slice(&nr_code.to_le_bytes());
    header
}

fn non_replicated_classify_cases() -> [(&'static str, RoutedRequestHeader, bool, RequestClass); 9] {
    [
        (
            "legacy login beats the session gate (unbound)",
            nr(LOGIN_USER_CODE),
            false,
            RequestClass::LegacyLogin,
        ),
        (
            "legacy login beats the bound reads route",
            nr(LOGIN_USER_CODE),
            true,
            RequestClass::LegacyLogin,
        ),
        (
            "legacy PAT login beats the session gate (unbound)",
            nr(LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE),
            false,
            RequestClass::LegacyLogin,
        ),
        (
            "legacy PAT login beats the bound reads route",
            nr(LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE),
            true,
            RequestClass::LegacyLogin,
        ),
        (
            "ping is the only pre-auth code",
            nr(PING_CODE),
            false,
            RequestClass::NonReplicatedRead,
        ),
        (
            "cluster metadata is not pre-auth",
            nr(GET_CLUSTER_METADATA_CODE),
            false,
            RequestClass::UnauthenticatedRead,
        ),
        (
            "a deferred-request cancel is not pre-auth",
            nr(CANCEL_DEFERRED_REQUEST_CODE),
            false,
            RequestClass::UnauthenticatedRead,
        ),
        (
            "poll-messages is a non-replicated code, not a partition op",
            nr(POLL_MESSAGES_CODE),
            true,
            RequestClass::NonReplicatedRead,
        ),
        (
            "consumer-offset read is a non-replicated code, not a partition op",
            nr(GET_CONSUMER_OFFSET_CODE),
            true,
            RequestClass::NonReplicatedRead,
        ),
    ]
}

fn replicated_classify_cases() -> [(&'static str, RoutedRequestHeader, bool, RequestClass); 12] {
    [
        (
            "the register handshake",
            routed(Operation::Register, 0, 0),
            false,
            RequestClass::LoginRegister,
        ),
        (
            "register with a session falls to the default",
            routed(Operation::Register, 1, 0),
            true,
            RequestClass::ReplicatedMetadata,
        ),
        (
            "register with a request number falls to the default",
            routed(Operation::Register, 0, 1),
            true,
            RequestClass::ReplicatedMetadata,
        ),
        (
            "logout, bound",
            routed(Operation::Logout, 1, 1),
            true,
            RequestClass::Logout,
        ),
        (
            "logout beats the session gate",
            routed(Operation::Logout, 1, 1),
            false,
            RequestClass::Logout,
        ),
        (
            "unbound metadata op",
            routed(Operation::CreateStream, 1, 1),
            false,
            RequestClass::UnboundReplicated,
        ),
        (
            "the session gate beats the delete-segments probe",
            routed(Operation::DeleteSegments, 1, 1),
            false,
            RequestClass::UnboundReplicated,
        ),
        (
            "the session gate beats the partition probe",
            routed(Operation::SendMessages, 1, 1),
            false,
            RequestClass::UnboundReplicated,
        ),
        (
            "delete-segments is neither partition nor metadata",
            routed(Operation::DeleteSegments, 1, 1),
            true,
            RequestClass::DeleteSegments,
        ),
        (
            "send-messages is partition-plane",
            routed(Operation::SendMessages, 1, 1),
            true,
            RequestClass::Partition,
        ),
        (
            "store-consumer-offset is partition-plane",
            routed(Operation::StoreConsumerOffset, 1, 1),
            true,
            RequestClass::Partition,
        ),
        (
            "create-topic is replicated metadata",
            routed(Operation::CreateTopic, 1, 1),
            true,
            RequestClass::ReplicatedMetadata,
        ),
    ]
}

/// A legacy login code must get the typed `MalformedLogin` eviction
/// BEFORE the session gate runs: an unbound sender must not fall into
/// the generic Unauthenticated deny the pre-auth guard sends for other
/// codes.
#[compio::test]
async fn legacy_login_codes_evicted_before_session_gate() {
    const TRANSPORT: u128 = 94;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    let server_config = Arc::new(ServerConfig::default());

    for code in [LOGIN_USER_CODE, LOGIN_WITH_PERSONAL_ACCESS_TOKEN_CODE] {
        handle_client_request(
            &shard,
            ClientDispatch {
                sessions: &sessions,
                server_config: &server_config,
                queues: &ClientRequestQueues::default(),
            },
            &Rc::new(ClientDrain::new(&server_config)),
            ClientOrigin::capture(&shard.bus, TRANSPORT),
            non_replicated_request(TRANSPORT, code),
            None,
        )
        .await;
        let replies = bus.client_replies.borrow();
        assert_eq!(replies.len(), 1, "code {code} must produce one frame");
        let (client, frame) = &replies[0];
        assert_eq!(*client, TRANSPORT);
        assert_eq!(
            frame_command(frame),
            Command::Eviction as u8,
            "legacy code {code} must be evicted, not denied"
        );
        assert_eq!(
            eviction_reason_byte(frame),
            EvictionReason::MalformedLogin as u8,
            "legacy code {code} must carry MalformedLogin"
        );
        drop(replies);
        bus.client_replies.borrow_mut().clear();
    }
}

/// A replicated op from an unbound transport must get the typed
/// `Eviction(NoSession)`: the client believes it has a session and that
/// session is gone, so a silent drop or an empty Reply would wedge or
/// mislead it.
#[compio::test]
async fn unbound_replicated_request_gets_no_session_eviction() {
    const TRANSPORT: u128 = 95;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    let server_config = Arc::new(ServerConfig::default());

    handle_client_request(
        &shard,
        ClientDispatch {
            sessions: &sessions,
            server_config: &server_config,
            queues: &ClientRequestQueues::default(),
        },
        &Rc::new(ClientDrain::new(&server_config)),
        ClientOrigin::capture(&shard.bus, TRANSPORT),
        wire_request(Operation::CreateStream, TRANSPORT, 1, 1, &[]).into_generic(),
        None,
    )
    .await;
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1, "unbound replicated op must be answered");
    let (client, frame) = &replies[0];
    assert_eq!(*client, TRANSPORT);
    assert_eq!(
        frame_command(frame),
        Command::Eviction as u8,
        "unbound replicated op must be evicted, not denied or dropped"
    );
    assert_eq!(
        eviction_reason_byte(frame),
        EvictionReason::NoSession as u8,
        "the eviction must carry NoSession"
    );
}

/// PING is the one pre-auth code: an unbound transport's ping must get a
/// normal status-0 Reply, not an eviction and not a deny.
#[compio::test]
async fn pre_auth_ping_allowed() {
    const TRANSPORT: u128 = 96;
    let bus = SpyBus::default();
    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    let server_config = Arc::new(ServerConfig::default());

    handle_client_request(
        &shard,
        ClientDispatch {
            sessions: &sessions,
            server_config: &server_config,
            queues: &ClientRequestQueues::default(),
        },
        &Rc::new(ClientDrain::new(&server_config)),
        ClientOrigin::capture(&shard.bus, TRANSPORT),
        non_replicated_request(TRANSPORT, PING_CODE),
        None,
    )
    .await;
    let replies = bus.client_replies.borrow();
    assert_eq!(replies.len(), 1, "pre-auth ping must be answered");
    let (client, frame) = &replies[0];
    assert_eq!(*client, TRANSPORT);
    assert_eq!(
        frame_command(frame),
        Command::Reply as u8,
        "pre-auth ping must get a Reply, not an eviction"
    );
    assert_eq!(reply_status(frame), 0, "pre-auth ping must succeed");
}

/// One host per shard means one connection-lost hook on its bus: a
/// second install would overwrite the first and orphan the sessions
/// the first one bound.
#[test]
fn server_host_installs_one_connection_lost_hook() {
    let bus = SpyBus::default();
    let _host = ServerHost::new(
        &bus,
        &unset_shard_handle(),
        Arc::new(ServerConfig::default()),
    );
    assert_eq!(
        bus.connection_lost_hooks.get(),
        1,
        "one host must install exactly one connection-lost hook"
    );
}

/// The host is built before the shard it serves. A frame that
/// arrives while the self-reference is still unset stays queued, and
/// the enqueue must release the client's active slot: otherwise every
/// later frame for that client finds the slot taken and nothing is
/// ever drained, the stranded frame included.
#[compio::test]
async fn server_host_drains_after_the_shard_handle_is_set() {
    const TRANSPORT: u128 = 98;
    let bus = SpyBus::default();
    let shard_handle = unset_shard_handle();
    let host = ServerHost::new(&bus, &shard_handle, Arc::new(ServerConfig::default()));

    host.on_client_request(TRANSPORT, non_replicated_request(TRANSPORT, PING_CODE));
    run_spawned_tasks().await;
    assert!(
        bus.client_replies.borrow().is_empty(),
        "nothing can be served before the shard exists"
    );

    let shard = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    *shard_handle.borrow_mut() = Some(Rc::downgrade(&shard));
    host.on_client_request(TRANSPORT, non_replicated_request(TRANSPORT, PING_CODE));
    for _ in 0..500 {
        if bus.client_replies.borrow().len() == 2 {
            break;
        }
        run_spawned_tasks().await;
    }

    let replies = bus.client_replies.borrow();
    assert_eq!(
        replies.len(),
        2,
        "the stranded ping and the new one must both be served once the shard exists"
    );
    for (client, frame) in replies.iter() {
        assert_eq!(*client, TRANSPORT);
        assert_eq!(frame_command(frame), Command::Reply as u8);
        assert_eq!(reply_status(frame), 0, "a served ping succeeds");
    }
}

/// A shard whose cluster roster records this node, replica 0, as removed from
/// the metadata voters by a committed cut.
fn removed_voter_shard(bus: &SpyBus) -> Rc<TestShard> {
    let mut shard = test_shard(bus, 0, 1, FIRST_BOOT);
    let mut inner = StreamsInner::default();
    inner.cluster.metadata_transitions.insert(
        5,
        MetadataTransitionRecord {
            operation_id: 5,
            request_id: 1,
            source: StoredConfiguration {
                epoch: 0,
                members: vec![0, 1, 2],
                incarnations: Vec::new(),
            },
            target: StoredConfiguration {
                epoch: 1,
                members: vec![1, 2],
                incarnations: vec![StorageIncarnation::from(101), StorageIncarnation::from(102)],
            },
            primary_node: 1,
            staged_nodes: 0,
            phase: BootstrapPhase::Cut {
                cut_op: 5,
                cut_view: 0,
                target_view: 0,
            },
            created_at_us: 0,
            updated_op: 5,
        },
    );
    shard.plane.metadata_mut().mux_stm =
        Rc::new(TestMux::new((Users::default(), (inner.into(), ()))));
    Rc::new(shard)
}

/// `DeleteSegments` resolves an offset from the partition primary before it
/// replicates, and the primary drops a query from a removed voter. A removed
/// voter must refuse the request at once with `NotPrimary` instead, so the
/// client retries on a current voter rather than waiting out the query timeout.
#[test]
fn removed_metadata_voter_refuses_delete_segments() {
    let bus = SpyBus::default();
    let header = routed(Operation::DeleteSegments, 1, 1);

    let removed = removed_voter_shard(&bus);
    assert!(
        removed_voter_refuses(&removed, RequestClass::DeleteSegments, &header, true),
        "a removed metadata voter must refuse DeleteSegments"
    );

    let voter = Rc::new(test_shard(&bus, 0, 1, FIRST_BOOT));
    assert!(
        !removed_voter_refuses(&voter, RequestClass::DeleteSegments, &header, true),
        "a current voter resolves DeleteSegments itself"
    );
}
