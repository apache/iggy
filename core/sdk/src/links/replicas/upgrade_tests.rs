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

//! The move of a slot from its TCP link to a shared memory link.

use super::tests::slot_task_runs;
use super::*;
use crate::driver::{OperationDriver, PartitionTarget, RequestTarget};
use crate::links::dial::test_support::{
    ScriptedAttempt, ScriptedDialer, ScriptedUpgrade, shared_memory_endpoint,
};
use crate::links::fake_cluster::{
    Answer, FakeCluster, INTERVAL, IPC_CONNECTION_ID, IPC_KEY, PORT, REESTABLISH_AFTER,
    TEST_BUDGET, UNANSWERED_CODE, connected, endpoint, eventually, ip, links, node, policy,
};
use bytes::Bytes;
use iggy_binary_protocol::codes::{
    CANCEL_DEFERRED_REQUEST_CODE, GET_IPC_KEY_CODE, LOGIN_REGISTER_CODE,
    POLL_MESSAGES_DEFERRED_CODE, STORE_CONSUMER_OFFSET_CODE,
};
use iggy_binary_protocol::consensus::EvictionReason;
use iggy_binary_protocol::requests::messages::PollMessagesRequest;
use iggy_binary_protocol::responses::messages::PartitionEpochRouteResponse;
use iggy_binary_protocol::{WireConsumer, WireIdentifier, WirePollingStrategy};
use iggy_common::{DeferredPollOptions, Identifier, TcpClientConfig};
use std::net::SocketAddr;

/// Leaves time to act on the TCP link before the shared memory link comes.
const UPGRADE_DELAY: Duration = Duration::from_secs(1);
/// Ten intervals, in which a slot that still tried would try ten times.
const QUIET: Duration = IPC_RETRY_INTERVAL.saturating_mul(10);
/// The life of a shared memory link that the test closes once it is ready.
const AT_ONCE: Duration = Duration::ZERO;
/// [`IPC_MAX_LINK_FAILURES`] as a count of attempts.
const MAX_FAILURES: usize = IPC_MAX_LINK_FAILURES as usize;
/// Longer than the time from the move to the return of
/// [`poll_left_after_the_move`].
const BEFORE_EXPIRY: Duration = Duration::from_secs(1);
const STREAM_ID: u32 = 1;
const TOPIC_ID: u32 = 2;
const PARTITION_ID: u32 = 1;
const CONSUMER_ID: u32 = 1;
/// Every replica routes the partitions to replica 1, whose slot moves.
const ROUTE: PartitionEpochRouteResponse = PartitionEpochRouteResponse {
    incarnation: 7,
    configuration_epoch: 0,
    metadata_op: 10,
    view: 1,
    partitions_count: 3,
    primary_replica: 1,
};

fn scripted(links: &ReplicaLinks) -> &ScriptedDialer {
    let Dialer::Scripted(dialer) = &links.shared.dialer else {
        panic!("the fake cluster dials with a scripted dialer");
    };
    dialer
}

/// Links whose TCP links to replica `id` get `answers` to their upgrade
/// attempts. The links of other replicas try too, and stay on TCP.
fn upgrading(
    cluster: &Arc<FakeCluster>,
    id: u8,
    answers: impl IntoIterator<Item = ScriptedUpgrade>,
) -> ReplicaLinks {
    upgrading_with(cluster, id, answers, policy())
}

/// [`upgrading`] under `policy`.
fn upgrading_with(
    cluster: &Arc<FakeCluster>,
    id: u8,
    answers: impl IntoIterator<Item = ScriptedUpgrade>,
    policy: ReconnectPolicy,
) -> ReplicaLinks {
    let links = links(cluster, &endpoint(0), policy);
    scripted(&links).script_upgrades(&endpoint(id), answers);
    links
}

/// From the first move of slot 1 on, waits for each move to shared memory
/// and closes that link after the life that `lives` gives it.
async fn close_moves(cluster: &FakeCluster, links: &ReplicaLinks, lives: &[Duration]) {
    for (moved, life) in lives.iter().enumerate() {
        eventually("slot 1 moves to shared memory", || {
            attempts(links, 1).len() == moved + 1 && is_shared_memory(links, 1)
        })
        .await;
        sleep(*life).await;
        cluster.drop_connections(&shm(1));
    }
}

fn attempts(links: &ReplicaLinks, id: u8) -> Vec<ScriptedAttempt> {
    scripted(links).upgrade_attempts(&endpoint(id))
}

fn slot_link(links: &ReplicaLinks, id: u8) -> Option<Arc<Link>> {
    links.shared.table().slots[&id]
        .link
        .as_ref()
        .map(|ready| Arc::clone(&ready.link))
}

fn is_shared_memory(links: &ReplicaLinks, id: u8) -> bool {
    slot_link(links, id).is_some_and(|link| link.transport() == Transport::SharedMemory)
}

fn is_tcp(links: &ReplicaLinks, id: u8) -> bool {
    slot_link(links, id).is_some_and(|link| matches!(link.transport(), Transport::Tcp { .. }))
}

fn shm(id: u8) -> String {
    shared_memory_endpoint(&endpoint(id))
}

async fn ping(links: &ReplicaLinks, link: &Link) -> Result<Bytes, IggyError> {
    exchange(
        &links.shared.session,
        link,
        PING_CODE,
        PingRequest.to_bytes(),
        Instant::now() + TEST_BUDGET,
    )
    .await
}

/// A driver whose slot 1 moves to shared memory while a committing deferred
/// poll waits on its TCP link, and whose poll caller leaves after the move.
/// Returns the driver and the operation of the poll once its cancel reached
/// replica 1.
/// Slot 1 moves to shared memory while the test holds its TCP link.
async fn held_tcp_link_after_the_move(cluster: &Arc<FakeCluster>) -> (ReplicaLinks, Arc<Link>) {
    let links = upgrading(cluster, 1, [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)]);
    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas() == [0, 1]).await;
    let tcp = links.link(Target::Replica(1)).unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    assert_eq!(
        Arc::weak_count(&tcp),
        2,
        "the table and the close timer of the retired link"
    );
    (links, tcp)
}

async fn poll_left_after_the_move(cluster: &Arc<FakeCluster>) -> (OperationDriver, u64) {
    *cluster.route.lock().unwrap() = Some(ROUTE);
    let driver = OperationDriver::new(upgrading(
        cluster,
        1,
        [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)],
    ));
    driver.links().connect().await.unwrap();
    eventually("both slots are ready", || {
        driver.links().ready_replicas() == [0, 1]
    })
    .await;
    let request = PollMessagesRequest {
        consumer: WireConsumer::consumer(WireIdentifier::numeric(CONSUMER_ID)),
        stream_id: WireIdentifier::numeric(STREAM_ID),
        topic_id: WireIdentifier::numeric(TOPIC_ID),
        partition_id: Some(PARTITION_ID),
        strategy: WirePollingStrategy::first(),
        count: 1,
        auto_commit: true,
    };
    let mut poll =
        Box::pin(driver.poll_with_options(&request, None, Some(DeferredPollOptions::default())));
    tokio::select! {
        polled = &mut poll => panic!("the poll returned: {polled:?}"),
        () = eventually("the poll reaches replica 1", || {
            cluster.codes(&endpoint(1)).contains(&POLL_MESSAGES_DEFERRED_CODE)
        }) => {}
    }
    assert!(is_tcp(driver.links(), 1), "the poll left after the move");
    tokio::select! {
        polled = &mut poll => panic!("the poll returned: {polled:?}"),
        () = eventually("slot 1 moves to shared memory", || is_shared_memory(driver.links(), 1)) => {}
    }

    drop(poll);

    eventually("the cancel follows the poll on the TCP link", || {
        cluster
            .codes(&endpoint(1))
            .contains(&CANCEL_DEFERRED_REQUEST_CODE)
    })
    .await;
    let op = cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0]
        .header
        .request;
    (driver, op)
}

/// Writes the offset of the consumer in partition [`PARTITION_ID`].
async fn store_offset(driver: &OperationDriver) -> Result<Bytes, IggyError> {
    let stream_id = Identifier::numeric(STREAM_ID).unwrap();
    let topic_id = Identifier::numeric(TOPIC_ID).unwrap();
    let target = RequestTarget::Partition(PartitionTarget {
        stream_id: &stream_id,
        topic_id: &topic_id,
        partition_id: PARTITION_ID,
        context: None,
    });
    driver
        .send(STORE_CONSUMER_OFFSET_CODE, Bytes::new(), target)
        .await
}

#[tokio::test(start_paused = true)]
async fn given_a_bound_tcp_link_when_the_upgrade_gives_a_link_should_bind_the_session_there_and_serve_requests_on_it()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link]);

    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    let link = links.link(Target::Replica(1)).unwrap();
    ping(&links, &link).await.unwrap();

    assert_eq!(cluster.codes(&shm(1)), [BIND_SESSION_CODE, PING_CODE]);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
    let identity = links.shared.session.identity().unwrap();
    let attempts = attempts(&links, 1);
    assert_eq!(attempts.len(), 1);
    assert_eq!(attempts[0].key, IPC_KEY);
    assert_eq!(attempts[0].connection_id, IPC_CONNECTION_ID);
    assert_eq!(
        attempts[0].server_addr,
        endpoint(1).parse::<SocketAddr>().unwrap()
    );
    assert_eq!(attempts[0].client_id, identity.client_id);
}

#[tokio::test(start_paused = true)]
async fn given_no_usable_key_when_the_slot_asks_should_stay_on_tcp_without_retrying() {
    for answer in [
        Answer::Refuse(IggyError::InvalidCommand),
        Answer::Body(Vec::new()),
        Answer::Body(IPC_KEY.as_bytes().to_vec()),
        Answer::Body(format!("{IPC_KEY}:1").into_bytes()),
        Answer::Body(format!("{IPC_KEY}:{:0>32}", "x").into_bytes()),
    ] {
        let cluster = FakeCluster::new(2);
        cluster.script(&endpoint(1), GET_IPC_KEY_CODE, [answer.clone()]);
        let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link]);
        links.connect().await.unwrap();
        eventually("slot 1 serves on TCP", || is_tcp(&links, 1)).await;
        sleep(QUIET).await;

        let key_requests = cluster
            .codes(&endpoint(1))
            .into_iter()
            .filter(|&code| code == GET_IPC_KEY_CODE)
            .count();
        assert_eq!(key_requests, 1, "{answer:?}");
        assert!(attempts(&links, 1).is_empty(), "{answer:?}");
        assert!(is_tcp(&links, 1), "{answer:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_failed_key_request_when_the_retry_pause_ends_should_move_the_slot() {
    let cluster = FakeCluster::new(2);
    cluster.script(
        &endpoint(1),
        GET_IPC_KEY_CODE,
        [Answer::Refuse(IggyError::TransientNotAccepted)],
    );
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link]);
    let started = Instant::now();
    links.connect().await.unwrap();

    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;

    let attempts = attempts(&links, 1);
    assert_eq!(attempts.len(), 1);
    assert!(attempts[0].at >= started + IPC_RETRY_INTERVAL);
}

#[tokio::test(start_paused = true)]
async fn given_a_request_in_flight_on_the_tcp_link_when_the_shared_memory_link_is_installed_should_get_its_reply()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)]);
    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas() == [0, 1]).await;
    let tcp = links.link(Target::Replica(1)).unwrap();
    cluster.hold(PING_CODE);

    let (replied, ()) = tokio::join!(ping(&links, &tcp), async {
        eventually("the ping reaches replica 1", || {
            cluster.codes(&endpoint(1)).contains(&PING_CODE)
        })
        .await;
        assert!(!is_shared_memory(&links, 1), "the ping left after the move");
        eventually("slot 1 moves to shared memory", || {
            is_shared_memory(&links, 1)
        })
        .await;
        cluster.release(PING_CODE);
    });

    replied.unwrap();
    assert!(tcp.closed().now_or_never().is_none(), "the TCP link closed");
    assert_eq!(
        Arc::strong_count(&tcp),
        1,
        "the slot still holds the TCP link"
    );
    drop(tcp);
    eventually("the TCP link closes with its last holder", || {
        cluster.open_connections(&endpoint(1)) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_poll_on_the_tcp_link_when_its_caller_leaves_after_the_move_should_open_its_partition_at_the_one_reply()
 {
    let cluster = FakeCluster::new(2);
    cluster.script(
        &endpoint(1),
        POLL_MESSAGES_DEFERRED_CODE,
        [Answer::Refuse(IggyError::TransientNotAccepted)],
    );
    cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
    let (driver, op) = poll_left_after_the_move(&cluster).await;
    assert_eq!(
        store_offset(&driver).await,
        Err(IggyError::PartitionLaneBlocked(PARTITION_ID, op)),
        "the outcome waits for the one reply"
    );

    cluster.release(POLL_MESSAGES_DEFERRED_CODE);

    eventually("the reply settles the poll", || {
        !driver.session().retains_operation(op)
    })
    .await;
    store_offset(&driver).await.unwrap();
    eventually("the TCP link closes after the reply", || {
        cluster.open_connections(&endpoint(1)) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_request_in_flight_on_the_replaced_tcp_link_when_disconnecting_should_fail_it_at_once_and_close_the_link()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)]);
    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas() == [0, 1]).await;
    // Held to the end, so only a close can end the TCP connection.
    let tcp = links.link(Target::Replica(1)).unwrap();
    let request = exchange(
        &links.shared.session,
        &tcp,
        UNANSWERED_CODE,
        Bytes::new(),
        Instant::now() + TEST_BUDGET,
    );

    let (result, disconnected_at) = tokio::join!(request, async {
        eventually("the request reaches replica 1", || {
            cluster.codes(&endpoint(1)).contains(&UNANSWERED_CODE)
        })
        .await;
        assert!(is_tcp(&links, 1), "the request left after the move");
        eventually("slot 1 moves to shared memory", || {
            is_shared_memory(&links, 1)
        })
        .await;
        links.disconnect();
        Instant::now()
    });

    assert_eq!(
        Instant::now(),
        disconnected_at,
        "the request waited for its deadline"
    );
    assert_eq!(result.unwrap_err(), IggyError::Disconnected);
    eventually("the TCP link to replica 1 closes", || {
        cluster.open_connections(&endpoint(1)) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_cancelled_committing_poll_on_the_replaced_tcp_link_when_disconnecting_should_close_the_link_and_keep_its_partition_blocked()
 {
    let cluster = FakeCluster::new(2);
    // No reply comes, so only the client can end the TCP connection.
    cluster.script(&endpoint(1), POLL_MESSAGES_DEFERRED_CODE, [Answer::Silence]);
    let (driver, op) = poll_left_after_the_move(&cluster).await;

    driver.links().disconnect();

    eventually("the TCP link to replica 1 closes", || {
        cluster.open_connections(&endpoint(1)) == 0
    })
    .await;
    assert!(
        driver.session().retains_operation(op),
        "a closed link proves no outcome"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_cancelled_committing_poll_on_the_replaced_tcp_link_when_no_reply_comes_should_close_the_link_at_the_end_of_its_lifetime_and_keep_its_partition_blocked()
 {
    let cluster = FakeCluster::new(2);
    cluster.script(&endpoint(1), POLL_MESSAGES_DEFERRED_CODE, [Answer::Silence]);
    let (driver, op) = poll_left_after_the_move(&cluster).await;

    sleep(RETIRED_LINK_LIFETIME.saturating_sub(BEFORE_EXPIRY)).await;
    assert_eq!(
        cluster.open_connections(&endpoint(1)),
        1,
        "the TCP link to replica 1 stays open until the end of its lifetime"
    );
    sleep(BEFORE_EXPIRY).await;

    eventually("the TCP link to replica 1 closes", || {
        cluster.open_connections(&endpoint(1)) == 0
    })
    .await;
    assert!(
        driver.session().retains_operation(op),
        "a closed link proves no outcome"
    );
    assert!(
        is_shared_memory(driver.links(), 1),
        "the slot keeps its shared memory link"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_cancelled_committing_poll_on_the_replaced_tcp_link_when_the_client_drops_should_close_the_link()
 {
    let cluster = FakeCluster::new(2);
    // No reply comes, so only the client can end the TCP connection.
    cluster.script(&endpoint(1), POLL_MESSAGES_DEFERRED_CODE, [Answer::Silence]);
    let (driver, _) = poll_left_after_the_move(&cluster).await;

    drop(driver);

    eventually("the TCP link to replica 1 closes", || {
        cluster.open_connections(&endpoint(1)) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_held_tcp_link_that_moved_when_disconnecting_should_end_its_close_timer() {
    let cluster = FakeCluster::new(2);
    let (links, tcp) = held_tcp_link_after_the_move(&cluster).await;

    links.disconnect();

    eventually("the close timer of the retired link ends", || {
        Arc::weak_count(&tcp) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_held_tcp_link_that_moved_when_the_client_drops_should_end_its_close_timer() {
    let cluster = FakeCluster::new(2);
    let (links, tcp) = held_tcp_link_after_the_move(&cluster).await;

    drop(links);

    eventually("the close timer of the retired link ends", || {
        Arc::weak_count(&tcp) == 0
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_retired_tcp_link_when_it_closes_should_end_its_timer() {
    let cluster = FakeCluster::new(2);
    let (links, tcp) = held_tcp_link_after_the_move(&cluster).await;
    let timer = links.shared.table().retired.last().unwrap().timer.clone();
    tcp.close();
    eventually("a closed link needs no timer", || timer.is_finished()).await;
    assert!(links.uses_ipc());
}

#[tokio::test(start_paused = true)]
async fn given_a_retired_tcp_link_when_its_last_owner_drops_should_end_its_timer() {
    let cluster = FakeCluster::new(2);
    let (links, tcp) = held_tcp_link_after_the_move(&cluster).await;
    let timer = links.shared.table().retired.last().unwrap().timer.clone();
    drop(tcp);
    eventually("a dropped link needs no timer", || timer.is_finished()).await;
    assert!(links.uses_ipc());
}

#[tokio::test(start_paused = true)]
async fn given_a_single_node_roster_when_the_slot_adopts_the_bootstrap_link_should_upgrade_it() {
    let cluster = FakeCluster::new(1);
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::Link]);

    links.connect().await.unwrap();
    eventually("slot 0 moves to shared memory", || {
        is_shared_memory(&links, 0)
    })
    .await;

    assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1, "no TCP redial");
    assert_eq!(cluster.codes(&shm(0)), [BIND_SESSION_CODE]);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_link_that_owes_the_sign_in_when_the_session_is_not_bound_should_not_try_until_it_is()
 {
    let cluster = FakeCluster::new(1);
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::StayOnTcp]);
    links.connect().await.unwrap();
    eventually("the first link stays on TCP", || {
        attempts(&links, 0).len() == 1
    })
    .await;
    // The redial finds the session gone. The server refuses the sign-in of
    // the slot but keeps its link, so that link owes the sign-in.
    *cluster.session.lock().unwrap() = None;
    cluster.script(
        &endpoint(0),
        LOGIN_REGISTER_CODE,
        [Answer::Refuse(IggyError::Unauthorized)],
    );
    cluster.drop_connections(&endpoint(0));
    eventually("the sign-in of the slot is refused", || {
        cluster.count(LOGIN_REGISTER_CODE) == 2
    })
    .await;

    sleep(QUIET).await;
    assert!(!links.shared.session.epoch().bound);
    assert_eq!(attempts(&links, 0).len(), 1);
    let owed = links.link(Target::Replica(0)).unwrap();
    links.shared.sign_in(&owed).await.unwrap();

    eventually("the bound link tries", || attempts(&links, 0).len() == 2).await;
    let identity = links.shared.session.identity().unwrap();
    assert_eq!(attempts(&links, 0)[1].client_id, identity.client_id);
}

#[tokio::test(start_paused = true)]
async fn given_a_stay_on_tcp_answer_when_ten_intervals_pass_should_not_try_again() {
    let cluster = FakeCluster::new(1);
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::StayOnTcp]);
    links.connect().await.unwrap();
    let tcp = links.link(Target::Replica(0)).unwrap();

    sleep(QUIET).await;

    assert_eq!(attempts(&links, 0).len(), 1);
    assert!(Arc::ptr_eq(&links.link(Target::Replica(0)).unwrap(), &tcp));
}

#[tokio::test(start_paused = true)]
async fn given_a_retry_answer_when_the_interval_passes_should_try_again_and_not_before() {
    let cluster = FakeCluster::new(1);
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::Retry]);

    links.connect().await.unwrap();
    eventually("the second attempt starts", || {
        attempts(&links, 0).len() == 2
    })
    .await;

    let attempts = attempts(&links, 0);
    assert_eq!(attempts[1].at - attempts[0].at, IPC_RETRY_INTERVAL);
    assert!(is_tcp(&links, 0));
}

#[tokio::test(start_paused = true)]
async fn given_logout_during_upgrade_when_the_same_socket_signs_in_again_should_retry() {
    let cluster = FakeCluster::new(1);
    let links = upgrading(
        &cluster,
        0,
        [
            ScriptedUpgrade::LinkAfter(UPGRADE_DELAY),
            ScriptedUpgrade::Link,
        ],
    );
    links.connect().await.unwrap();
    eventually("the first handshake starts", || {
        attempts(&links, 0).len() == 1
    })
    .await;
    let tcp = slot_link(&links, 0).unwrap();
    links.shared.session.reset().unwrap();
    sleep(UPGRADE_DELAY * 2).await;
    assert!(is_tcp(&links, 0));
    assert_eq!(attempts(&links, 0).len(), 1);
    links.shared.sign_in(&tcp).await.unwrap();
    eventually("a new session can move", || links.uses_ipc()).await;
    assert_eq!(attempts(&links, 0).len(), 2);
    assert_eq!(cluster.dials_to(&endpoint(0)).len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_session_when_binding_the_shared_memory_link_should_close_it_and_stay_on_tcp()
{
    let cluster = FakeCluster::new(1);
    cluster.script(
        &shm(0),
        BIND_SESSION_CODE,
        [Answer::Refuse(IggyError::Unauthenticated)],
    );
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    let tcp = links.link(Target::Replica(0)).unwrap();
    let fence = links.shared.session.fence();

    eventually("the shared memory link closes", || {
        cluster.codes(&shm(0)) == [BIND_SESSION_CODE] && cluster.open_connections(&shm(0)) == 0
    })
    .await;
    sleep(QUIET).await;

    assert_eq!(attempts(&links, 0).len(), 1);
    assert!(Arc::ptr_eq(&links.link(Target::Replica(0)).unwrap(), &tcp));
    assert!(links.shared.session.epoch().bound);
    assert_eq!(links.shared.session.fence(), fence);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_another_bind_error_when_binding_the_shared_memory_link_should_close_it_and_try_again_after_the_interval()
 {
    let cluster = FakeCluster::new(1);
    cluster.script(
        &shm(0),
        BIND_SESSION_CODE,
        [Answer::Refuse(IggyError::TransientNotAccepted)],
    );
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::Link, ScriptedUpgrade::Link]);
    links.connect().await.unwrap();

    eventually("the first shared memory link closes", || {
        cluster.codes(&shm(0)) == [BIND_SESSION_CODE] && cluster.open_connections(&shm(0)) == 0
    })
    .await;
    assert!(is_tcp(&links, 0));
    eventually("the second shared memory link serves the slot", || {
        is_shared_memory(&links, 0)
    })
    .await;

    let attempts = attempts(&links, 0);
    assert_eq!(attempts.len(), 2);
    assert_eq!(attempts[1].at - attempts[0].at, IPC_RETRY_INTERVAL);
    assert_eq!(
        cluster.codes(&shm(0)),
        [BIND_SESSION_CODE, BIND_SESSION_CODE]
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_attempt_in_flight_when_the_tcp_link_closes_should_redial_and_drop_the_attempt() {
    let cluster = FakeCluster::new(1);
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)]);
    links.connect().await.unwrap();
    let tcp = links.link(Target::Replica(0)).unwrap();
    eventually("the attempt starts", || attempts(&links, 0).len() == 1).await;

    cluster.drop_connections(&endpoint(0));
    eventually("the slot redials", || {
        cluster.dials_to(&endpoint(0)).len() == 2
            && links
                .link(Target::Replica(0))
                .is_ok_and(|link| !Arc::ptr_eq(&link, &tcp))
    })
    .await;
    sleep(UPGRADE_DELAY * 2).await;

    assert!(
        cluster.dials_to(&shm(0)).is_empty(),
        "the dropped attempt went on"
    );
    assert!(is_tcp(&links, 0));
    assert_eq!(attempts(&links, 0).len(), 2, "the new TCP link tries");
}

#[tokio::test(start_paused = true)]
async fn given_ready_links_when_a_slot_moves_to_shared_memory_should_publish_no_event() {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)]);
    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas() == [0, 1]).await;
    let mut events = links.subscribe();
    while events.try_recv().is_ok() {}
    assert!(is_tcp(&links, 1));

    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;

    assert!(events.try_recv().is_err());
    assert_eq!(links.state(), ClientState::Authenticated);
}

#[tokio::test(start_paused = true)]
async fn given_an_attempt_that_never_ends_when_disconnecting_should_end_the_slot_task_and_install_nothing()
 {
    let cluster = FakeCluster::new(1);
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::Hang]);
    links.connect().await.unwrap();
    eventually("the attempt starts", || attempts(&links, 0).len() == 1).await;
    let task = links.shared.table().slots[&0].task.clone().unwrap();
    let dials = cluster.dials.lock().unwrap().len();

    links.disconnect();
    eventually("the slot task ends", || task.is_finished()).await;
    sleep(QUIET).await;

    assert_eq!(cluster.dials.lock().unwrap().len(), dials);
    assert_eq!(attempts(&links, 0).len(), 1);
    assert!(links.shared.table().slots.is_empty());
    assert_eq!(links.state(), ClientState::Disconnected);
}

#[tokio::test(start_paused = true)]
async fn given_a_dialer_that_offers_no_upgrade_when_links_are_bound_should_not_try() {
    let cluster = FakeCluster::new(2);
    let links = connected(&cluster, 2).await;

    sleep(QUIET).await;

    for id in 0..2 {
        assert!(attempts(&links, id).is_empty(), "replica {id}");
        assert!(is_tcp(&links, id), "replica {id}");
    }
    let ipc_off = Dialer::Tcp(Arc::new(TcpClientConfig::default()));
    assert!(!ipc_off.offers_ipc());
}

#[tokio::test(start_paused = true)]
async fn given_a_replica_on_another_host_when_the_local_replica_moves_should_report_the_link() {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)]);
    assert!(!links.uses_ipc(), "no link is ready");

    links.connect().await.unwrap();
    eventually("both slots are ready", || links.ready_replicas() == [0, 1]).await;
    assert!(!links.uses_ipc(), "both slots are on TCP");
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;

    assert!(links.uses_ipc());
    assert!(is_tcp(&links, 0));
}

/// Servers of one cluster share a host only in a test. The moves take turns,
/// so only one server sets up a link.
#[tokio::test(start_paused = true)]
async fn given_two_replicas_that_offer_the_link_when_one_moves_should_keep_the_other_on_tcp_without_an_attempt()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)]);
    scripted(&links).script_upgrades(&endpoint(1), [ScriptedUpgrade::LinkAfter(UPGRADE_DELAY)]);

    links.connect().await.unwrap();
    eventually("one slot moves to shared memory", || links.uses_ipc()).await;
    sleep(QUIET).await;

    let (moved, stayed) = if is_shared_memory(&links, 0) {
        (0, 1)
    } else {
        (1, 0)
    };
    assert!(is_tcp(&links, stayed), "replica {stayed} stays on TCP");
    assert_eq!(attempts(&links, moved).len(), 1);
    assert!(attempts(&links, stayed).is_empty());
    assert_eq!(cluster.open_connections(&shm(stayed)), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_slot_on_shared_memory_when_the_client_connects_again_should_let_another_replica_move()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 0, [ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 0 moves to shared memory", || {
        is_shared_memory(&links, 0)
    })
    .await;

    links.disconnect();
    scripted(&links).script_upgrades(&endpoint(0), [ScriptedUpgrade::StayOnTcp]);
    scripted(&links).script_upgrades(&endpoint(1), [ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;

    assert!(links.uses_ipc());
    assert!(is_tcp(&links, 0));
}

/// A sign-in binds a new session on one link. The shared memory link carries
/// the old session until it closes, so it serves no request.
#[tokio::test(start_paused = true)]
async fn given_a_slot_on_shared_memory_when_a_new_session_is_bound_on_another_link_should_report_the_link_only_after_it_moves_again()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link, ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    let sign_in_link = slot_link(&links, 0).unwrap();
    let old_link = slot_link(&links, 1).unwrap();

    links.shared.session.reset().unwrap();
    links.shared.sign_in(&sign_in_link).await.unwrap();

    assert!(
        slot_link(&links, 1).is_some_and(|link| Arc::ptr_eq(&link, &old_link)),
        "slot 1 still holds the link with the old session"
    );
    assert!(!links.uses_ipc());
    eventually("slot 1 moves again with the new session", || {
        links.uses_ipc()
    })
    .await;
    assert!(!Arc::ptr_eq(&slot_link(&links, 1).unwrap(), &old_link));
}

/// Without reconnection a lost TCP link ends the slot, but a closed shared
/// memory link gets one dial.
#[tokio::test(start_paused = true)]
async fn given_reconnection_off_when_the_shared_memory_link_closes_should_dial_tcp_at_once_and_move_again()
 {
    let cluster = FakeCluster::new(2);
    let off = ReconnectPolicy {
        enabled: false,
        ..policy()
    };
    let links = upgrading_with(
        &cluster,
        1,
        [ScriptedUpgrade::Link, ScriptedUpgrade::Link],
        off,
    );
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    let closed_at = Instant::now();

    cluster.drop_connections(&shm(1));
    eventually("slot 1 moves to shared memory again", || {
        attempts(&links, 1).len() == 2 && is_shared_memory(&links, 1)
    })
    .await;

    assert_eq!(cluster.dials_to(&endpoint(1))[1..], [closed_at]);
    assert_eq!(
        cluster.codes(&endpoint(1)),
        [
            BIND_SESSION_CODE,
            GET_IPC_KEY_CODE,
            BIND_SESSION_CODE,
            GET_IPC_KEY_CODE
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn given_reconnection_off_when_the_dial_after_a_shared_memory_close_fails_should_stop_the_slot()
 {
    let cluster = FakeCluster::new(2);
    let off = ReconnectPolicy {
        enabled: false,
        ..policy()
    };
    let links = upgrading_with(&cluster, 1, [ScriptedUpgrade::Link], off);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    cluster.down.lock().unwrap().insert(endpoint(1));
    let closed_at = Instant::now();

    cluster.drop_connections(&shm(1));
    eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;
    sleep(QUIET).await;

    assert_eq!(cluster.dials_to(&endpoint(1))[1..], [closed_at]);
    assert_eq!(links.ready_replicas(), [0]);
}

/// A dial at once after an eviction would bind the session again and undo
/// the eviction, so the slot follows the rules of a TCP link.
#[tokio::test(start_paused = true)]
async fn given_reconnection_off_when_the_server_evicts_the_shared_memory_link_should_stop_the_slot()
{
    let cluster = FakeCluster::new(2);
    let off = ReconnectPolicy {
        enabled: false,
        ..policy()
    };
    let links = upgrading_with(
        &cluster,
        1,
        [ScriptedUpgrade::Link, ScriptedUpgrade::Link],
        off,
    );
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    let link = slot_link(&links, 1).unwrap();
    cluster.script(
        &shm(1),
        PING_CODE,
        [Answer::Evict(EvictionReason::StaleClient)],
    );

    assert_eq!(
        ping(&links, &link).await.unwrap_err(),
        IggyError::Disconnected
    );
    eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;
    sleep(QUIET).await;

    assert_eq!(cluster.dials_to(&endpoint(1)).len(), 1);
    assert_eq!(attempts(&links, 1).len(), 1);
    assert_eq!(links.ready_replicas(), [0]);
}

#[tokio::test(start_paused = true)]
async fn given_a_stable_shared_memory_link_when_the_server_evicts_it_should_jitter_the_redial_and_move_again()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link, ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    sleep(REESTABLISH_AFTER).await;
    let link = slot_link(&links, 1).unwrap();
    cluster.script(
        &shm(1),
        PING_CODE,
        [Answer::Evict(EvictionReason::StaleClient)],
    );
    let evicted_at = Instant::now();

    assert_eq!(
        ping(&links, &link).await.unwrap_err(),
        IggyError::Disconnected
    );
    eventually("slot 1 moves to shared memory again", || {
        attempts(&links, 1).len() == 2 && is_shared_memory(&links, 1)
    })
    .await;

    let delay = backoff(0, INTERVAL, RECONNECT_BACKOFF_MAX, TEST_JITTER_DRAW);
    assert_eq!(cluster.dials_to(&endpoint(1))[1..], [evicted_at + delay]);
}

#[tokio::test(start_paused = true)]
async fn given_max_retries_when_the_dial_after_a_shared_memory_close_fails_should_keep_every_retry()
{
    const MAX_RETRIES: u32 = 1;
    let cluster = FakeCluster::new(2);
    let limited = ReconnectPolicy {
        max_retries: Some(MAX_RETRIES),
        ..policy()
    };
    let links = upgrading_with(&cluster, 1, [ScriptedUpgrade::Link], limited);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    cluster.down.lock().unwrap().insert(endpoint(1));
    let closed_at = Instant::now();

    cluster.drop_connections(&shm(1));
    eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;

    // The first TCP link came at the first dial, so the retry count is still
    // zero: after the dial at the close, one attempt and every retry follow.
    let dials = cluster.dials_to(&endpoint(1));
    assert_eq!(dials.len(), 1 + 1 + 1 + MAX_RETRIES as usize);
    assert_eq!(dials[1], closed_at);
    let first_pause = backoff(0, INTERVAL, RECONNECT_BACKOFF_MAX, TEST_JITTER_DRAW);
    assert_eq!(dials[2], closed_at + first_pause);
}

#[tokio::test(start_paused = true)]
async fn given_a_stable_shared_memory_link_when_dials_fail_after_its_close_should_spend_every_retry_again()
 {
    check_retries_after_stable_link(ScriptedUpgrade::Link, REESTABLISH_AFTER).await;
}

#[tokio::test(start_paused = true)]
async fn given_stable_tcp_before_a_short_ipc_link_when_dials_fail_should_get_every_retry() {
    check_retries_after_stable_link(ScriptedUpgrade::LinkAfter(IPC_RETRY_INTERVAL), AT_ONCE).await;
}

async fn check_retries_after_stable_link(upgrade: ScriptedUpgrade, ipc_lifetime: Duration) {
    const MAX_RETRIES: u32 = 1;
    let cluster = FakeCluster::new(2);
    cluster.down.lock().unwrap().insert(endpoint(1));
    let limited = ReconnectPolicy {
        max_retries: Some(MAX_RETRIES),
        ..policy()
    };
    let links = upgrading_with(&cluster, 1, [upgrade], limited);
    links.connect().await.unwrap();
    eventually("slot 1 fails its first dial", || {
        cluster.dials_to(&endpoint(1)).len() == 1
    })
    .await;
    cluster.down.lock().unwrap().remove(&endpoint(1));
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    sleep(ipc_lifetime).await;
    cluster.down.lock().unwrap().insert(endpoint(1));
    let closed_at = Instant::now();

    cluster.drop_connections(&shm(1));
    eventually("slot 1 stops", || !slot_task_runs(&links, 1)).await;

    let dials = cluster.dials_to(&endpoint(1));
    let after_close: Vec<_> = dials.iter().filter(|at| **at >= closed_at).collect();
    assert_eq!(after_close.len(), 1 + 1 + MAX_RETRIES as usize, "{dials:?}");
    let first_pause = backoff(0, INTERVAL, RECONNECT_BACKOFF_MAX, TEST_JITTER_DRAW);
    assert_eq!(*after_close[1], closed_at + first_pause);
}

/// A `reestablish_after` of zero counts every link as stable. A link that the
/// server closes right after its move must still count toward the cap, or
/// the slot dials and moves again with no pause and no end.
#[tokio::test(start_paused = true)]
async fn given_no_reestablish_after_when_shared_memory_links_close_at_once_in_a_row_should_stay_on_tcp_after_the_cap()
 {
    let cluster = FakeCluster::new(2);
    let zero = ReconnectPolicy {
        reestablish_after: Duration::ZERO,
        ..policy()
    };
    let links = upgrading_with(&cluster, 1, [ScriptedUpgrade::Link; MAX_FAILURES + 1], zero);
    links.connect().await.unwrap();

    close_moves(&cluster, &links, &[AT_ONCE; MAX_FAILURES]).await;
    eventually("slot 1 is on TCP again", || is_tcp(&links, 1)).await;
    sleep(QUIET).await;

    assert_eq!(attempts(&links, 1).len(), MAX_FAILURES);
    assert!(is_tcp(&links, 1));
}

/// Each move takes `reestablish_after`, so a count that took the TCP part
/// into the life of a link would never stop the moves.
#[tokio::test(start_paused = true)]
async fn given_slow_moves_when_shared_memory_links_close_at_once_in_a_row_should_stay_on_tcp_after_the_cap()
 {
    let cluster = FakeCluster::new(2);
    let slow = ScriptedUpgrade::LinkAfter(REESTABLISH_AFTER);
    let links = upgrading(&cluster, 1, [slow; MAX_FAILURES + 1]);
    links.connect().await.unwrap();

    close_moves(&cluster, &links, &[AT_ONCE; MAX_FAILURES]).await;
    eventually("slot 1 is on TCP again", || is_tcp(&links, 1)).await;
    sleep(QUIET).await;

    assert_eq!(attempts(&links, 1).len(), MAX_FAILURES);
    assert!(is_tcp(&links, 1));
}

/// The third link lives for `reestablish_after`, so the count starts again
/// at zero, and only three more closes stop the moves.
#[tokio::test(start_paused = true)]
async fn given_a_link_that_lived_for_reestablish_after_when_later_links_close_should_count_them_from_zero()
 {
    const LIVES: [Duration; 6] = [
        AT_ONCE,
        AT_ONCE,
        REESTABLISH_AFTER,
        AT_ONCE,
        AT_ONCE,
        AT_ONCE,
    ];
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link; LIVES.len() + 1]);
    links.connect().await.unwrap();

    close_moves(&cluster, &links, &LIVES).await;
    eventually("slot 1 is on TCP again", || is_tcp(&links, 1)).await;
    sleep(QUIET).await;

    assert_eq!(attempts(&links, 1).len(), LIVES.len());
}

/// A sign-in on the TCP link of slot 0 closes the shared memory link of slot
/// 1, which carries the old session. No link and no server failed, so these
/// closes never reach the cap.
#[tokio::test(start_paused = true)]
async fn given_a_slot_on_shared_memory_when_new_sessions_close_its_link_past_the_cap_should_move_it_again()
 {
    const SESSION_CHANGES: usize = MAX_FAILURES + 1;
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link; SESSION_CHANGES + 1]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    let sign_in_link = slot_link(&links, 0).unwrap();

    for change in 1..=SESSION_CHANGES {
        links.shared.session.reset().unwrap();
        links.shared.sign_in(&sign_in_link).await.unwrap();

        eventually(
            &format!("slot 1 moves again after session change {change}"),
            || attempts(&links, 1).len() == change + 1 && is_shared_memory(&links, 1),
        )
        .await;
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_slot_that_stays_on_tcp_when_it_redials_should_stay_until_the_client_connects_again()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link; MAX_FAILURES + 1]);
    links.connect().await.unwrap();
    close_moves(&cluster, &links, &[AT_ONCE; MAX_FAILURES]).await;
    eventually("slot 1 is on TCP again", || is_tcp(&links, 1)).await;
    let tcp = slot_link(&links, 1).unwrap();

    cluster.drop_connections(&endpoint(1));
    eventually("slot 1 redials", || {
        slot_link(&links, 1).is_some_and(|link| !Arc::ptr_eq(&link, &tcp))
    })
    .await;
    sleep(QUIET).await;
    assert_eq!(attempts(&links, 1).len(), MAX_FAILURES);

    links.disconnect();
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory again", || {
        is_shared_memory(&links, 1)
    })
    .await;
    assert_eq!(attempts(&links, 1).len(), MAX_FAILURES + 1);
}

/// A connect on a connected client restarts each slot without a link, and
/// the new task of the slot starts the count at zero.
#[tokio::test(start_paused = true)]
async fn given_a_slot_that_stays_on_tcp_when_a_connect_restarts_it_should_try_the_link_again() {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link; MAX_FAILURES + 1]);
    links.connect().await.unwrap();
    close_moves(&cluster, &links, &[AT_ONCE; MAX_FAILURES]).await;
    eventually("slot 1 is on TCP again", || is_tcp(&links, 1)).await;
    cluster.down.lock().unwrap().insert(endpoint(1));
    cluster.drop_connections(&endpoint(1));
    eventually("slot 1 loses its link", || slot_link(&links, 1).is_none()).await;

    links.connect().await.unwrap();
    cluster.down.lock().unwrap().remove(&endpoint(1));
    eventually("slot 1 moves to shared memory again", || {
        is_shared_memory(&links, 1)
    })
    .await;

    assert_eq!(attempts(&links, 1).len(), MAX_FAILURES + 1);
}

/// The dial after a close by the server shows that the slot would dial. A
/// disconnect aborts the slot task before it closes the links.
#[tokio::test(start_paused = true)]
async fn given_a_slot_on_shared_memory_when_the_application_disconnects_should_not_dial() {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link, ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    let closed_at = Instant::now();
    cluster.drop_connections(&shm(1));
    eventually("slot 1 moves to shared memory again", || {
        attempts(&links, 1).len() == 2 && is_shared_memory(&links, 1)
    })
    .await;
    assert_eq!(cluster.dials_to(&endpoint(1))[1..], [closed_at]);
    let dials = cluster.dials.lock().unwrap().len();

    links.disconnect();
    sleep(QUIET).await;

    assert_eq!(cluster.dials.lock().unwrap().len(), dials);
    assert_eq!(attempts(&links, 1).len(), 2);
    assert_eq!(cluster.open_connections(&shm(1)), 0);
    assert_eq!(links.state(), ClientState::Disconnected);
}

/// Only the slot that moved to shared memory counts its TCP links, from its
/// move on. The bootstrap link of a sweep counts too.
#[tokio::test(start_paused = true)]
async fn given_slots_on_tcp_and_shared_memory_when_their_links_close_should_count_the_tcp_links_of_the_moved_slot()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link, ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    assert_eq!(
        links.tcp_link_starts(),
        1,
        "the bootstrap link of the connect, which slot 0 adopted"
    );

    let dials = cluster.dials_to(&endpoint(0)).len();
    cluster.drop_connections(&endpoint(0));
    eventually("slot 0 dials TCP again", || {
        cluster.dials_to(&endpoint(0)).len() > dials && links.ready_replicas() == [0, 1]
    })
    .await;
    assert_eq!(links.tcp_link_starts(), 1, "slot 0 never moved");

    cluster.drop_connections(&shm(1));
    eventually("slot 1 moves to shared memory again", || {
        attempts(&links, 1).len() == 2 && is_shared_memory(&links, 1)
    })
    .await;
    assert_eq!(
        links.tcp_link_starts(),
        2,
        "the link that served slot 1 until its next move"
    );

    links.disconnect();
    assert_eq!(links.tcp_link_starts(), 2, "a disconnect starts no link");
}

/// The server on the host of the client can come back under another
/// replica id, for example after an operator replaced its node.
#[tokio::test(start_paused = true)]
async fn given_a_slot_on_shared_memory_when_a_roster_read_drops_its_replica_should_let_another_replica_move()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link]);
    scripted(&links).script_upgrades(&endpoint(2), [ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;

    let starts = links.tcp_link_starts();
    {
        let mut nodes = cluster.nodes.lock().unwrap();
        nodes.retain(|node| node.replica_id != 1);
        nodes.push(node(2, &ip(2), PORT, false));
    }
    links
        .refresh_roster(&slot_link(&links, 0).unwrap())
        .await
        .unwrap();
    eventually("slot 2 moves to shared memory", || {
        is_shared_memory(&links, 2)
    })
    .await;

    assert!(links.uses_ipc());
    assert_eq!(links.ready_replicas(), [0, 2]);
    assert!(
        links.tcp_link_starts() > starts,
        "the owner change invalidates a batch"
    );
}

/// The new node can join before the old one leaves, so the slot of the new
/// replica first finds the claim taken.
#[tokio::test(start_paused = true)]
async fn given_a_replica_that_joined_while_another_held_the_claim_when_the_holder_leaves_should_move_the_new_replica()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link]);
    scripted(&links).script_upgrades(&endpoint(2), [ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || {
        is_shared_memory(&links, 1)
    })
    .await;
    cluster
        .nodes
        .lock()
        .unwrap()
        .push(node(2, &ip(2), PORT, false));
    links
        .refresh_roster(&slot_link(&links, 0).unwrap())
        .await
        .unwrap();
    eventually("slot 2 serves on TCP", || is_tcp(&links, 2)).await;
    sleep(QUIET).await;
    assert!(attempts(&links, 2).is_empty(), "slot 1 holds the claim");

    cluster
        .nodes
        .lock()
        .unwrap()
        .retain(|node| node.replica_id != 1);
    links
        .refresh_roster(&slot_link(&links, 0).unwrap())
        .await
        .unwrap();
    eventually("slot 2 moves to shared memory", || {
        is_shared_memory(&links, 2)
    })
    .await;

    assert!(links.uses_ipc());
    assert_eq!(links.ready_replicas(), [0, 2]);
}

#[tokio::test(start_paused = true)]
async fn given_a_slot_on_shared_memory_when_a_roster_read_adds_a_replica_should_keep_it_on_tcp_without_an_attempt()
 {
    let cluster = FakeCluster::new(2);
    let links = upgrading(&cluster, 1, [ScriptedUpgrade::Link]);
    scripted(&links).script_upgrades(&endpoint(2), [ScriptedUpgrade::Link]);
    links.connect().await.unwrap();
    eventually("slot 1 moves to shared memory", || links.uses_ipc()).await;
    let starts = links.tcp_link_starts();

    cluster
        .nodes
        .lock()
        .unwrap()
        .push(node(2, &ip(2), PORT, false));
    links
        .refresh_roster(&slot_link(&links, 0).unwrap())
        .await
        .unwrap();
    eventually("slot 2 serves on TCP", || is_tcp(&links, 2)).await;
    sleep(QUIET).await;

    assert!(is_tcp(&links, 2));
    assert!(attempts(&links, 2).is_empty());
    assert!(links.uses_ipc());
    assert_eq!(links.tcp_link_starts(), starts);
}
