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

type BusShard =
    IggyShard<Rc<IggyMessageBus>, PrepareJournal, IggySnapshot, TestMux, PapayaShardsTable>;

const RELAY_SESSION: u64 = 1;

const RELAY_REQUEST: u64 = 1;

const RELAY_POLL_INTERVAL: Duration = Duration::from_millis(1);

const RELAY_BUDGET: Duration = Duration::from_secs(5);

/// The owning shard commits a write and its reply returns to the shard
/// holding the socket. A full reply queue makes the reply wait for the
/// writer instead of closing the connection, and the write keeps its
/// place under the in-flight cap until its reply is queued.
#[compio::test]
async fn given_full_reply_queue_when_owner_shard_replies_should_wait_for_the_writer() {
    const CLIENT: u128 = 0x41;
    let (bus, shard, owner_inbox) = origin_shard_over_bus("relay-full-queue-test");
    let (queue, conn_token) = install_stalled_client(&bus, CLIENT);
    bus.send_to_client_instance(
        CLIENT,
        bus.client_instance(CLIENT),
        committed_reply(CLIENT).into_frozen().into(),
    )
    .expect("the first reply fits the queue");

    let drain = relay_write(&shard, ClientOrigin::capture(&shard.bus, CLIENT).queued()).await;
    answer_submit(&owner_inbox);
    // A reply that waits for room holds a sender of the queue.
    let deadline = Instant::now() + RELAY_BUDGET;
    while queue.sender_count() == 1 && !conn_token.is_triggered() {
        assert!(
            Instant::now() < deadline,
            "the relay must take the committed reply"
        );
        compio::time::sleep(RELAY_POLL_INTERVAL).await;
    }
    assert!(
        !conn_token.is_triggered(),
        "a full queue must not close the connection a queued request came on"
    );
    assert_eq!(
        drain.in_flight.get(),
        1,
        "the write keeps its permit while its reply waits"
    );

    queue
        .recv()
        .await
        .expect("the writer takes the first reply");
    wait_for_relay(&drain).await;
    assert_eq!(queue.len(), 1, "the waiting reply takes the freed slot");
    assert!(!conn_token.is_triggered());
}

#[compio::test]
async fn given_waiting_reply_when_connection_disconnects_should_release_its_permit() {
    const CLIENT: u128 = 0x46;
    let (bus, shard, owner_inbox) = origin_shard_over_bus("waiting-reply-disconnect");
    let (queue, conn_token) = install_stalled_client(&bus, CLIENT);
    bus.send_to_client_instance(
        CLIENT,
        bus.client_instance(CLIENT),
        committed_reply(CLIENT).into_frozen().into(),
    )
    .unwrap();
    let drain = relay_write(&shard, ClientOrigin::capture(&shard.bus, CLIENT).queued()).await;
    answer_submit(&owner_inbox);
    let deadline = Instant::now() + RELAY_BUDGET;
    while queue.sender_count() == 1 {
        assert!(Instant::now() < deadline);
        compio::time::sleep(RELAY_POLL_INTERVAL).await;
    }
    assert_eq!(drain.in_flight.get(), 1);
    assert!(!conn_token.is_triggered());
    bus.clients()
        .close_peer_if_token_matches(
            CLIENT,
            bus.client_instance(CLIENT).unwrap(),
            std::time::Duration::ZERO,
        )
        .await;
    wait_for_relay(&drain).await;
    assert_eq!(drain.in_flight.get(), 0);
    assert!(queue.is_closed());
}

/// A reply that outlived its connection answers a request the connection
/// reusing the id never sent: it must neither reach that connection nor
/// close it when its queue is full.
#[compio::test]
async fn given_reused_connection_id_when_owner_shard_replies_should_not_reach_new_connection() {
    const CLIENT: u128 = 0x43;
    let (bus, shard, owner_inbox) = origin_shard_over_bus("relay-reused-id-test");
    let _replaced = install_stalled_client(&bus, CLIENT);
    let drain = relay_write(&shard, ClientOrigin::capture(&shard.bus, CLIENT).queued()).await;
    assert!(bus.clients().remove(CLIENT));
    let (reused_queue, reused_token) = install_stalled_client(&bus, CLIENT);
    bus.send_to_client_instance(
        CLIENT,
        bus.client_instance(CLIENT),
        committed_reply(CLIENT).into_frozen().into(),
    )
    .expect("the reused connection takes its own reply");

    answer_submit(&owner_inbox);
    wait_for_relay(&drain).await;

    assert!(
        !reused_token.is_triggered(),
        "a stale reply must not close the connection that reuses the id"
    );
    assert_eq!(
        reused_queue.len(),
        1,
        "a stale reply must not reach the connection that reuses the id"
    );
}

/// HTTP has no socket: it waits on a reply slot of its in-process
/// installation, so the relay must reach that slot through the
/// installation it captured, now that a reply by id reaches no socket.
#[compio::test]
async fn given_in_process_session_when_owner_shard_replies_should_fill_its_reply_slot() {
    const CLIENT: u128 = 0x44;
    let (bus, shard, owner_inbox) = origin_shard_over_bus("relay-in-process-test");
    bus.clients()
        .insert_in_process(CLIENT)
        .expect("the client id is free");
    let (_slot, mut reply) = bus
        .clients()
        .install_reply_slot(CLIENT, RELAY_REQUEST)
        .expect("the reply slot installs");

    let drain = relay_write(&shard, ClientOrigin::capture(&shard.bus, CLIENT)).await;
    answer_submit(&owner_inbox);
    wait_for_relay(&drain).await;

    assert!(
        matches!(reply.try_recv(), Ok(Some(_))),
        "the committed reply must fill the session's reply slot"
    );
}

/// A client can have more requests outstanding than its reply queue
/// holds, and their replies can land in one burst before its writer runs.
/// A client that takes each reply as it comes must keep its connection.
#[compio::test]
async fn given_more_requests_than_the_reply_queue_holds_when_the_client_reads_promptly_should_keep_the_connection()
 {
    const CLIENT: u128 = 0x45;
    const REQUESTS: usize = 8;
    let (bus, shard, _owner_inbox) = origin_shard_over_bus("prompt-reader-test");
    // The test takes the replies off the queue in place of the writer.
    let (queue, conn_token) = install_stalled_client(&bus, CLIENT);
    let shard_handle: ShellShardHandle<Rc<IggyMessageBus>, PrepareJournal, IggySnapshot> =
        Rc::new(RefCell::new(Some(Rc::downgrade(&shard))));
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    let server_config = Arc::new(ServerConfig::default());
    let queues = ClientRequestQueues::default();
    let active = ActiveClientRequests::default();
    for _ in 0..REQUESTS {
        enqueue_client_request(
            &bus,
            &shard_handle,
            ClientDispatch {
                sessions: &sessions,
                server_config: &server_config,
                queues: &queues,
            },
            &active,
            CLIENT,
            non_replicated_request(CLIENT, PING_CODE),
        );
    }

    for _ in 0..REQUESTS {
        compio::time::timeout(RELAY_BUDGET, queue.recv())
            .await
            .expect("every request must be answered")
            .expect("the connection must stay open");
    }
    assert!(
        !conn_token.is_triggered(),
        "a client that reads its replies must keep its connection"
    );
}

/// Shard 0 of a two-shard node over a real bus, so replies reach the
/// connection registry. Shard 1 owns the partition: the test holds its
/// inbox and answers its submits the way the owning plane does.
fn origin_shard_over_bus(name: &str) -> (Rc<IggyMessageBus>, Rc<BusShard>, Receiver<ShardFrame>) {
    const POLL_COMPLETION_CAPACITY: usize = 1;
    const INBOX_CAPACITY: usize = 4;
    const OWNER_SHARD: u16 = 1;
    let bus = Rc::new(IggyMessageBus::new(0));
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
    let (origin_sender, origin_inbox, origin_replies) =
        shard_channel(0, INBOX_CAPACITY, INBOX_CAPACITY);
    let (owner_sender, owner_inbox, _owner_replies) =
        shard_channel(OWNER_SHARD, INBOX_CAPACITY, INBOX_CAPACITY);
    let shard = BusShard::new(
        ShardIdentity::new(0, name.to_string()),
        Rc::clone(&bus),
        Rc::new(NoopHost),
        IggyMetadata::new(None, None, None, None, TestMux::default(), None),
        partitions,
        vec![origin_sender, owner_sender],
        origin_inbox,
        origin_replies,
        POLL_COMPLETION_CAPACITY,
        None,
        PapayaShardsTable::new(),
        PartitionConsensusConfig::new(1, ReplicaTopology::new(0, 1), Rc::clone(&bus)),
        None,
        false,
        ShardMetrics::for_shard(),
    )
    .expect("the two-sender ring is canonically ordered");
    shard.shards_table().insert(
        relay_namespace(),
        PartitionLocation::new(ShardId::new(OWNER_SHARD), 0),
    );
    (bus, Rc::new(shard), owner_inbox)
}

fn relay_namespace() -> IggyNamespace {
    IggyNamespace::new(0, 0, 0)
}

/// A socket connection whose writer stopped draining, as when its client
/// stopped reading: its queue holds one reply. Returns the queue and the
/// connection's shutdown token.
fn install_stalled_client(bus: &IggyMessageBus, client_id: u128) -> (BusReceiver, ShutdownToken) {
    const STALLED_QUEUE_CAPACITY: usize = 1;
    let (sender, queue) = async_channel::bounded(STALLED_QUEUE_CAPACITY);
    let (conn_shutdown, conn_token) = Shutdown::new();
    let writer_token = conn_token.clone();
    let writer = compio::runtime::spawn(async move { writer_token.wait().await });
    let reader_token = conn_token.clone();
    let reader = compio::runtime::spawn(async move { reader_token.wait().await });
    bus.clients()
        .insert(client_id, sender, writer, reader, conn_shutdown)
        .expect("the client id is free");
    (queue, conn_token)
}

/// Relay a write from `origin` to the owning shard. The returned drain
/// counts the relay task until it has answered the client.
async fn relay_write(shard: &Rc<BusShard>, origin: ClientOrigin) -> Rc<ClientDrain> {
    let namespace = relay_namespace();
    let request = request_message(
        Operation::SendMessages,
        origin.id,
        RELAY_SESSION,
        RELAY_REQUEST,
        &[],
    )
    .transmute_header(|header, routed: &mut RoutedRequestHeader| {
        *routed = header;
        routed.group = namespace.inner();
    });
    let header = *request.header();
    let drain = Rc::new(ClientDrain::new(&ServerConfig::default()));
    let in_flight = drain.admit(Admission::Cap).await;
    let admission = relay_partition_reply(
        shard,
        namespace,
        request,
        origin,
        &header,
        None,
        Some(in_flight),
    )
    .await;
    assert_eq!(admission, PartitionAdmission::Admitted);
    drain
}

/// Commit the write the owning shard received: its reply rides the
/// submit's own channel back to the shard holding the socket.
fn answer_submit(owner_inbox: &Receiver<ShardFrame>) {
    let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionSubmit { request, reply, .. })) =
        owner_inbox.try_recv()
    else {
        panic!("the write must reach the owning shard as a submit");
    };
    let client = request.header().client;
    assert!(
        reply
            .try_send(Some(committed_reply_to(request.header(), client)))
            .is_ok(),
        "the relay waits for the committed reply"
    );
}

fn committed_reply(client: u128) -> Message<GenericHeader> {
    let request = request_message(
        Operation::SendMessages,
        client,
        RELAY_SESSION,
        RELAY_REQUEST,
        &[],
    );
    committed_reply_to(request.header(), client)
}

fn committed_reply_to(header: &RoutedRequestHeader, client: u128) -> Message<GenericHeader> {
    const COMMITTED: u32 = 0;
    build_deny_reply(header, client, 0, 0, COMMITTED).into_generic()
}

async fn wait_for_relay(drain: &ClientDrain) {
    let deadline = Instant::now() + RELAY_BUDGET;
    while drain.in_flight.get() > 0 {
        assert!(
            Instant::now() < deadline,
            "the relay must answer once the owning shard replies"
        );
        compio::time::sleep(RELAY_POLL_INTERVAL).await;
    }
}
