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
use futures::{FutureExt, StreamExt};

/// A partition that keeps its primary when [`PARTITION_ID`] moves.
const STAYED: u32 = 0;

/// A caller context that names an owner and a metadata op, but no history.
const NO_INCARNATION: PartitionContext = PartitionContext {
    incarnation: 0,
    owner_generation: 9,
    metadata_op: 100,
};

const FILLED: PartitionContext = PartitionContext {
    incarnation: ROUTE.incarnation,
    ..NO_INCARNATION
};

#[tokio::test]
async fn given_a_server_accepting_only_the_base_version_when_connecting_should_bind_and_route_ordinary_sends()
 {
    let cluster = FakeCluster::new(2);
    let version = iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN;
    cluster.protocol_version.store(version, Ordering::Release);
    let links = connected(&cluster, 2).await;
    assert_eq!(
        cluster.received(LOGIN_REGISTER_CODE)[0].body[..4],
        version.to_le_bytes()
    );
    for bind in cluster.received(BIND_SESSION_CODE) {
        assert_eq!(bind.body[..4], version.to_le_bytes());
    }
    let fixture = Fixture {
        driver: OperationDriver::new(links),
        cluster,
        stream_id: Identifier::numeric(1).unwrap(),
        topic_id: Identifier::numeric(2).unwrap(),
    };
    let route = iggy_binary_protocol::responses::messages::PartitionRouteResponse {
        incarnation: ROUTE.incarnation,
        metadata_op: ROUTE.metadata_op,
        view: ROUTE.view,
        partitions_count: ROUTE.partitions_count,
        primary_replica: ROUTE.primary_replica,
    };
    fixture.cluster.script(
        &endpoint(0),
        iggy_binary_protocol::codes::GET_PARTITION_ROUTE_CODE,
        [Answer::Body(route.to_bytes().to_vec())],
    );
    fixture.send_messages().await.unwrap();
    assert_eq!(fixture.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 0);
    assert_eq!(fixture.cluster.count(SEND_MESSAGES_CODE), 1);
}

#[tokio::test]
async fn given_a_server_accepting_the_placement_protocol_when_connecting_should_keep_epoch_routes()
{
    let cluster = FakeCluster::new(2);
    let version = iggy_binary_protocol::version::PLACEMENT_STATUS_PROTOCOL;
    cluster.protocol_version.store(version, Ordering::Release);
    *cluster.route.lock().unwrap() = Some(ROUTE);
    let links = connected(&cluster, 2).await;
    let declared = version | iggy_binary_protocol::ROUTES_BY_EPOCH;
    assert_eq!(
        cluster.received(LOGIN_REGISTER_CODE)[0].body[..4],
        iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN.to_le_bytes()
    );
    let binds = cluster.received(BIND_SESSION_CODE);
    assert!(!binds.is_empty());
    for bind in binds {
        assert_eq!(bind.body[..4], declared.to_le_bytes());
    }
    let fixture = Fixture {
        driver: OperationDriver::new(links),
        cluster,
        stream_id: Identifier::numeric(1).unwrap(),
        topic_id: Identifier::numeric(2).unwrap(),
    };
    fixture.send_messages().await.unwrap();
    assert_eq!(fixture.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 1);
    assert_eq!(fixture.cluster.count(GET_PARTITION_ROUTE_CODE), 0);
    assert_eq!(fixture.cluster.count(SEND_MESSAGES_CODE), 1);
}

#[tokio::test]
async fn given_a_rolled_back_server_when_reconnecting_should_bind_again_at_the_supported_version() {
    let cluster = FakeCluster::new(1);
    let links = connected(&cluster, 1).await;
    let version = iggy_binary_protocol::version::PLACEMENT_STATUS_PROTOCOL;
    let current =
        iggy_binary_protocol::IGGY_PROTOCOL_VERSION | iggy_binary_protocol::ROUTES_BY_EPOCH;
    let minimum = iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN;
    let negotiated = version | iggy_binary_protocol::ROUTES_BY_EPOCH;
    links.disconnect();
    let before = cluster.count(BIND_SESSION_CODE);
    cluster.protocol_version.store(version, Ordering::Release);
    links.connect().await.unwrap();
    let binds = cluster.received(BIND_SESSION_CODE);
    let versions: Vec<_> = binds[before..]
        .iter()
        .map(|bind| u32::from_le_bytes(bind.body[..4].try_into().unwrap()))
        .collect();
    assert_eq!(versions, [current, minimum, negotiated]);
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test]
async fn given_an_unbound_client_after_rollback_when_reconnecting_should_negotiate_login_again() {
    let cluster = FakeCluster::new(1);
    let links = connected(&cluster, 1).await;
    links.disconnect();
    links.session().reset().unwrap();
    let version = iggy_binary_protocol::version::PLACEMENT_STATUS_PROTOCOL;
    cluster.protocol_version.store(version, Ordering::Release);
    links.connect().await.unwrap();
    let registrations = cluster.received(LOGIN_REGISTER_CODE);
    assert_eq!(registrations.len(), 2);
    assert_eq!(
        registrations[1].body[..4],
        iggy_binary_protocol::IGGY_PROTOCOL_VERSION_MIN.to_le_bytes()
    );
    assert_eq!(
        cluster.received(BIND_SESSION_CODE).last().unwrap().body[..4],
        (version | iggy_binary_protocol::ROUTES_BY_EPOCH).to_le_bytes()
    );
}

#[tokio::test(start_paused = true)]
async fn given_more_partitions_on_one_endpoint_than_a_fetch_holds_when_grouping_should_split_them()
{
    let f = Fixture::new().await;
    let partitions: Vec<u32> = (0..=MAX_PARTITIONS_PER_REQUEST).collect();

    let groups = f
        .driver
        .readiness_groups(&f.stream_id, &f.topic_id, &partitions, false)
        .await
        .unwrap();

    let halves: [&[u32]; 2] = partitions
        .split_at(MAX_PARTITIONS_PER_REQUEST as usize)
        .into();
    assert_eq!(groups, halves);
}

#[tokio::test(start_paused = true)]
async fn given_partitions_without_routes_when_grouping_should_look_up_a_bounded_number_at_once() {
    let partitions_count = 3 * u32::try_from(MAX_ROUTE_LOOKUPS_IN_FLIGHT).unwrap();
    let f = Fixture::new().await;
    // Descending, so a group in the order that lookups finish differs.
    let partitions: Vec<u32> = (0..partitions_count).rev().collect();
    f.cluster.hold(GET_PARTITION_EPOCH_ROUTE_CODE);

    let (groups, ()) = tokio::join!(
        f.driver
            .readiness_groups(&f.stream_id, &f.topic_id, &partitions, false),
        async {
            eventually("the lookups fill the bound", || {
                f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) >= MAX_ROUTE_LOOKUPS_IN_FLIGHT
            })
            .await;
            sleep(CALLER_TIMEOUT).await;
            assert_eq!(
                f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE),
                MAX_ROUTE_LOOKUPS_IN_FLIGHT,
                "a full bound starts no lookup"
            );
            for _ in 0..MAX_ROUTE_LOOKUPS_IN_FLIGHT {
                f.cluster.release_latest(GET_PARTITION_EPOCH_ROUTE_CODE);
            }
            f.cluster.release(GET_PARTITION_EPOCH_ROUTE_CODE);
        }
    );

    assert_eq!(
        groups.unwrap(),
        [partitions.as_slice()],
        "a group keeps the order of the partitions"
    );
    assert_eq!(
        f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE),
        partitions.len(),
        "one lookup per partition"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_consumer_limit_when_fetch_groups_share_capacity_should_bound_requests_and_release_leases()
 {
    const QUEUED_TIMEOUT: Duration = Duration::from_secs(2);
    let fixture = Fixture::new().await;
    let capacity = Arc::new(Semaphore::new(1));
    let options = DeferredPollOptions::default();
    let first = fetch([STAYED], false, &WirePollingStrategy::offset(0));
    let second = fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0));
    fixture.cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [route_body(ROUTE), route_body(MOVED)],
    );
    fixture
        .cluster
        .script(&endpoint(PRIMARY), FETCH_MESSAGES_CODE, [Answer::Silence]);
    let mut parked = Box::pin(
        DEFERRED_CONSUMER_CAPACITY
            .scope(Arc::clone(&capacity), fixture.driver.fetch_messages(&first)),
    );
    tokio::select! {
        reply = &mut parked => panic!("a parked fetch ended: {reply:?}"),
        () = eventually("the first group reaches its primary", || {
            fixture.cluster.count(FETCH_MESSAGES_CODE) == 1
        }) => {}
    }
    let short = FetchMessagesRequest {
        wait_us: 0,
        request_timeout_us: QUEUED_TIMEOUT.as_micros().try_into().unwrap(),
        ..second.clone()
    };
    let mut queued = Box::pin(
        DEFERRED_CONSUMER_CAPACITY
            .scope(Arc::clone(&capacity), fixture.driver.fetch_messages(&short)),
    );
    let mut other_poll = poll_request(false, WirePollingStrategy::first());
    other_poll.consumer = WireConsumer::consumer(WireIdentifier::numeric(2));
    tokio::select! {
        biased;
        reply = &mut parked => panic!("a parked fetch ended: {reply:?}"),
        reply = &mut queued => panic!("the second group passed its consumer's fetch: {reply:?}"),
        reply = DEFERRED_CONSUMER_CAPACITY.scope(
            Arc::new(Semaphore::new(1)),
            fixture.driver.poll_with_options(&other_poll, None, Some(options)),
        ) => { reply.unwrap(); }
    }
    assert_eq!(fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    assert_eq!(
        fixture.driver.deferred_requests.available_permits(),
        MAX_DEFERRED_REQUESTS - 1,
        "queued work must not reserve another consumer's client slots"
    );
    tokio::select! {
        reply = &mut parked => panic!("a parked fetch ended before the queued deadline: {reply:?}"),
        reply = &mut queued => assert_eq!(reply, Err(IggyError::TransientNotAccepted)),
    }
    assert_eq!(fixture.cluster.count(FETCH_MESSAGES_CODE), 1);
    assert_eq!(fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    assert_eq!(capacity.available_permits(), 0);
    drop(queued);
    drop(parked);
    assert_eq!(capacity.available_permits(), 1);
    assert_eq!(
        fixture.driver.deferred_requests.available_permits(),
        MAX_DEFERRED_REQUESTS
    );
    DEFERRED_CONSUMER_CAPACITY
        .scope(
            Arc::clone(&capacity),
            fixture.driver.fetch_messages(&second),
        )
        .await
        .unwrap();
    let fetched = fixture.cluster.received(FETCH_MESSAGES_CODE);
    assert_eq!(
        endpoints(&fetched),
        [endpoint(PRIMARY), endpoint(MOVED.primary_replica)]
    );
    assert_eq!(capacity.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_fetch_timeout_equal_to_the_margin_when_called_should_fail_before_routing() {
    for raw in [false, true] {
        let fixture = Fixture::new().await;
        let request = FetchMessagesRequest {
            wait_us: 0,
            request_timeout_us: MIN_DEFERRED_POLL_REPLY_MARGIN_US,
            ..fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0))
        };

        let result = if raw {
            fixture
                .driver
                .send_raw(FETCH_MESSAGES_CODE, request.to_bytes(), None)
                .await
        } else {
            fixture.driver.fetch_messages(&request).await
        };

        assert_eq!(result, Err(IggyError::InvalidCommand));
        assert_eq!(fixture.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 0);
        assert_eq!(fixture.cluster.count(FETCH_MESSAGES_CODE), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_zero_wait_fetch_when_routing_spends_budget_should_send_only_with_the_reply_margin()
{
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
    const ROUTE_DELAY: Duration = Duration::from_millis(500);
    const REPLY_MARGIN: Duration = Duration::from_micros(MIN_DEFERRED_POLL_REPLY_MARGIN_US);
    for delay in [
        ROUTE_DELAY,
        REQUEST_TIMEOUT.checked_sub(REPLY_MARGIN).unwrap(),
        REQUEST_TIMEOUT.checked_sub(ROUTE_DELAY).unwrap(),
    ] {
        let fixture = Fixture::new().await;
        let request = FetchMessagesRequest {
            wait_us: 0,
            request_timeout_us: micros(REQUEST_TIMEOUT),
            ..fetch([PARTITION_ID], false, &WirePollingStrategy::offset(0))
        };
        fixture.cluster.hold(GET_PARTITION_EPOCH_ROUTE_CODE);

        let started = Instant::now();
        let (result, ()) = tokio::join!(fixture.driver.fetch_messages(&request), async {
            eventually("fetch route is held", || {
                fixture.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) == 1
            })
            .await;
            sleep_until(started + delay).await;
            fixture.cluster.release(GET_PARTITION_EPOCH_ROUTE_CODE);
        });

        let sent = fixture.cluster.received(FETCH_MESSAGES_CODE);
        if delay <= REQUEST_TIMEOUT.checked_sub(REPLY_MARGIN).unwrap() {
            result.unwrap();
            assert_eq!(sent.len(), 1);
            let sent = FetchMessagesRequest::decode_from(&sent[0].body).unwrap();
            assert_eq!(sent.wait_us, 0);
            assert!(sent.request_timeout_us >= MIN_DEFERRED_POLL_REPLY_MARGIN_US);
            assert!(sent.request_timeout_us <= micros(REQUEST_TIMEOUT.checked_sub(delay).unwrap()));
        } else {
            assert_eq!(result, Err(IggyError::TransientNotAccepted));
            assert!(sent.is_empty());
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_capacity_refused_deferred_request_when_only_the_reply_margin_remains_should_keep_the_refusal()
 {
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
    const REPLY_MARGIN: Duration = Duration::from_micros(MIN_DEFERRED_POLL_REPLY_MARGIN_US);
    let refusal_delay = REQUEST_TIMEOUT.checked_sub(REPLY_MARGIN / 2).unwrap();
    for code in [FETCH_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE] {
        for auto_commit in [false, true] {
            let fixture = Fixture::new().await;
            let request = FetchMessagesRequest {
                wait_us: 0,
                request_timeout_us: micros(REQUEST_TIMEOUT),
                ..fetch([PARTITION_ID], auto_commit, &WirePollingStrategy::offset(0))
            };
            let poll = poll_request(auto_commit, WirePollingStrategy::offset(0));
            let options = DeferredPollOptions {
                max_wait: Duration::ZERO.into(),
                request_timeout: REQUEST_TIMEOUT.into(),
                ..DeferredPollOptions::default()
            };
            fixture.cluster.script(
                &endpoint(PRIMARY),
                code,
                [Answer::Refuse(IggyError::DeferredPollCapacityExceeded)],
            );
            fixture.cluster.hold(code);
            let started = Instant::now();
            let call = async {
                if code == FETCH_MESSAGES_CODE {
                    fixture.driver.fetch_messages(&request).await.map(|_| ())
                } else {
                    fixture
                        .driver
                        .poll_with_options(&poll, None, Some(options))
                        .await
                        .map(|_| ())
                }
            };

            let (result, ()) = tokio::join!(call, async {
                eventually("deferred reply is held", || {
                    fixture.cluster.count(code) == 1
                })
                .await;
                sleep_until(started + refusal_delay).await;
                fixture.cluster.release(code);
            });

            assert_eq!(
                result,
                Err(IggyError::DeferredPollCapacityExceeded),
                "code {code}, auto_commit {auto_commit}"
            );
            assert_eq!(
                fixture.cluster.count(code),
                1,
                "no attempt fits after the refusal"
            );
        }
    }
}

/// A seek or a close cancels the committing read of a reader and waits for its end. A read
/// that the server keeps refusing spends its time in the pauses between its attempts, so
/// the cancel ends a pause.
#[tokio::test(start_paused = true)]
async fn given_a_refused_committing_fetch_when_cancelled_during_its_pause_should_end_without_another_attempt()
 {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        repeat_n(Answer::Refuse(IggyError::TransientNotAccepted), ENDLESS),
    );
    let request = fetch([PARTITION_ID], true, &WirePollingStrategy::offset(0));
    let (cancel, cancelled) = watch::channel(false);
    let fetched = CANCEL_COMMITTING.scope(cancelled, f.driver.fetch_sections(&request));
    tokio::pin!(fetched);
    // The replica refuses at once, so the call spends this time in its pauses. The sleep is
    // polled first, so the call sends nothing between the count below and its cancel.
    tokio::select! {
        biased;
        () = sleep(CALLER_TIMEOUT) => {}
        _ = &mut fetched => panic!("the call ended before its cancel"),
    }
    let attempts = f.cluster.count(FETCH_MESSAGES_CODE);
    assert_ne!(attempts, 0, "the replica refused the fetch");

    cancel.send_replace(true);
    let result = fetched.await;

    assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
    assert_eq!(
        f.cluster.count(FETCH_MESSAGES_CODE),
        attempts,
        "no attempt follows the cancel"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_queued_committing_poll_waiting_for_deferred_slot_when_cancelled_should_not_send_initial_request()
 {
    let f = Fixture::new().await;
    f.cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
    let options = DeferredPollOptions {
        max_wait: Duration::from_secs(5).into(),
        request_timeout: Duration::from_secs(10).into(),
        ..DeferredPollOptions::default()
    };
    let filler_req = poll_request(false, WirePollingStrategy::offset(0));
    let mut fillers = futures::stream::FuturesUnordered::new();
    for _ in 0..MAX_DEFERRED_REQUESTS {
        let driver = &f.driver;
        let req = filler_req.clone();
        fillers.push(async move {
            let _: Option<Bytes> = driver
                .poll_with_options(&req, None, Some(options))
                .await
                .ok();
        });
    }
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let committing_req = poll_request(true, WirePollingStrategy::next());
    let queued = crate::links::with_committing_cancel(
        cancel_rx,
        Arc::clone(&triggered),
        f.driver
            .poll_with_options(&committing_req, None, Some(options)),
    );
    tokio::pin!(queued);

    // Drive fillers until all deferred slots are occupied, then poll queued once so it blocks
    // inside DeferredLease::acquire, then cancel it before releasing the held slots.
    let drive_fillers = async { while fillers.next().await.is_some() {} };
    tokio::pin!(drive_fillers);
    tokio::select! {
        () = &mut drive_fillers => panic!("fillers finished while held"),
        () = eventually("all deferred slots occupied", || {
            f.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == MAX_DEFERRED_REQUESTS
        }) => {}
    }
    tokio::select! {
        biased;
        () = sleep(Duration::from_millis(50)) => {}
        () = &mut drive_fillers => panic!("fillers finished while held"),
        res = &mut queued => panic!("queued committing poll finished before cancel: {res:?}"),
    }
    cancel_tx.send_replace(true);
    let cancelled_result = tokio::select! {
        () = &mut drive_fillers => panic!("fillers finished while held"),
        res = tokio::time::timeout(Duration::from_secs(1), &mut queued) => {
            res.expect("cancelled queued poll must end immediately")
        }
    };
    assert_eq!(
        cancelled_result.err(),
        Some(IggyError::TransientNotAccepted)
    );
    assert!(
        triggered.load(Ordering::Acquire),
        "cancellation flag must record pre-admission cancellation"
    );

    f.cluster.release(POLL_MESSAGES_DEFERRED_CODE);
    drive_fillers.await;
    assert_eq!(
        f.cluster.count(POLL_MESSAGES_DEFERRED_CODE),
        MAX_DEFERRED_REQUESTS,
        "cancelled queued committing poll must never send its initial request"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_queued_committing_poll_and_reader_fetch_waiting_for_route_when_cancelled_should_not_send_initial_request()
 {
    let f = Fixture::new().await;
    let fresh_partition = PARTITION_ID + 1;
    f.cluster.hold(GET_PARTITION_EPOCH_ROUTE_CODE);

    // 1. Standalone committing deferred poll held on route lookup.
    let (cancel_tx, cancel_rx) = watch::channel(false);
    let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut poll = poll_request(true, WirePollingStrategy::next());
    poll.partition_id = Some(fresh_partition);
    let options = DeferredPollOptions {
        max_wait: Duration::from_secs(5).into(),
        request_timeout: Duration::from_secs(10).into(),
        ..DeferredPollOptions::default()
    };
    let queued_poll = crate::links::with_committing_cancel(
        cancel_rx,
        Arc::clone(&triggered),
        f.driver.poll_with_options(&poll, None, Some(options)),
    );
    tokio::pin!(queued_poll);
    tokio::select! {
        res = &mut queued_poll => panic!("poll finished while route held: {res:?}"),
        () = eventually("poll route lookup sent", || {
            f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) >= 1
        }) => {}
    }
    cancel_tx.send_replace(true);
    let poll_result = tokio::time::timeout(Duration::from_secs(1), &mut queued_poll)
        .await
        .expect("cancelled poll waiting for route must end immediately");
    assert_eq!(poll_result.err(), Some(IggyError::TransientNotAccepted));
    assert!(triggered.load(Ordering::Acquire));

    // 2. Reader committing fetch held on route lookup (timed-out reader Next()).
    let (fetch_cancel_tx, fetch_cancel_rx) = watch::channel(false);
    let fetch_triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let request = fetch([fresh_partition], true, &WirePollingStrategy::next());
    let queued_fetch = crate::links::with_committing_cancel(
        fetch_cancel_rx,
        Arc::clone(&fetch_triggered),
        f.driver.fetch_sections(&request),
    );
    tokio::pin!(queued_fetch);
    tokio::select! {
        res = &mut queued_fetch => panic!("fetch finished while route held: {res:?}"),
        () = eventually("fetch route lookup sent", || {
            f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) >= 2
        }) => {}
    }
    fetch_cancel_tx.send_replace(true);
    let fetch_result = tokio::time::timeout(Duration::from_secs(1), &mut queued_fetch)
        .await
        .expect("cancelled reader fetch waiting for route must end immediately");
    assert_eq!(fetch_result.err(), Some(IggyError::TransientNotAccepted));
    assert!(fetch_triggered.load(Ordering::Acquire));

    f.cluster.release(GET_PARTITION_EPOCH_ROUTE_CODE);
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 0);
    assert_eq!(f.cluster.count(FETCH_MESSAGES_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_poll_parked_on_session_wait_when_cancelled_should_not_send_request() {
    let f = Fixture::new().await;
    let fence = f.driver.session.fence();
    *f.cluster.session.lock().unwrap() = None;
    f.cluster.hold(LOGIN_REGISTER_CODE);
    f.cluster.drop_connections(&endpoint(0));
    eventually("session enters owed sign-in state", || {
        f.driver.session.fence() > fence
            && !f.driver.session.epoch().bound
            && f.driver.session.epoch().sign_in_owed
    })
    .await;

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let poll = poll_request(true, WirePollingStrategy::next());
    let options = DeferredPollOptions {
        max_wait: Duration::from_secs(5).into(),
        request_timeout: Duration::from_secs(10).into(),
        ..DeferredPollOptions::default()
    };
    let queued = crate::links::with_committing_cancel(
        cancel_rx,
        Arc::clone(&triggered),
        f.driver.poll_with_options(&poll, None, Some(options)),
    );
    tokio::pin!(queued);
    tokio::select! {
        biased;
        () = sleep(Duration::from_millis(50)) => {}
        res = &mut queued => panic!("poll finished while session wait held: {res:?}"),
    }
    cancel_tx.send_replace(true);
    let result = tokio::time::timeout(Duration::from_secs(1), &mut queued)
        .await
        .expect("cancelled poll parked in session wait must end immediately");

    assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
    assert!(triggered.load(Ordering::Acquire));
    f.cluster.release(LOGIN_REGISTER_CODE);
    sleep(Duration::from_millis(50)).await;
    assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_poll_parked_on_lane_wait_when_cancelled_should_not_send_request() {
    let f = Fixture::new().await;
    f.cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let store_body = iggy_binary_protocol::requests::consumer_offsets::StoreConsumerOffsetRequest {
        consumer: WireConsumer {
            kind: 1,
            id: WireIdentifier::numeric(1),
        },
        stream_id: WireIdentifier::numeric(1),
        topic_id: WireIdentifier::numeric(2),
        partition_id: Some(PARTITION_ID),
        offset: 1,
        ack: iggy_binary_protocol::AckLevel::default(),
    }
    .to_bytes();
    let holder = f.driver.send(
        STORE_CONSUMER_OFFSET_CODE,
        store_body,
        RequestTarget::Partition(PartitionTarget {
            stream_id: &f.stream_id,
            topic_id: &f.topic_id,
            partition_id: PARTITION_ID,
            context: None,
        }),
    );
    tokio::pin!(holder);
    tokio::select! {
        res = &mut holder => panic!("holder finished while store held: {res:?}"),
        () = eventually("holder occupies partition lane", || {
            f.cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
        }) => {}
    }

    let (cancel_tx, cancel_rx) = watch::channel(false);
    let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let poll = poll_request(true, WirePollingStrategy::next());
    let options = DeferredPollOptions {
        max_wait: Duration::from_secs(5).into(),
        request_timeout: Duration::from_secs(10).into(),
        ..DeferredPollOptions::default()
    };
    let queued = crate::links::with_committing_cancel(
        cancel_rx,
        Arc::clone(&triggered),
        f.driver.poll_with_options(&poll, None, Some(options)),
    );
    tokio::pin!(queued);
    tokio::select! {
        biased;
        () = sleep(Duration::from_millis(50)) => {}
        res = &mut holder => panic!("holder finished while store held: {res:?}"),
        res = &mut queued => panic!("committing poll finished while lane held: {res:?}"),
    }
    cancel_tx.send_replace(true);
    let result = tokio::select! {
        res = &mut holder => panic!("holder finished while store held: {res:?}"),
        res = tokio::time::timeout(Duration::from_secs(1), &mut queued) => {
            res.expect("cancelled poll parked in lane wait must end immediately")
        }
    };

    assert_eq!(result.err(), Some(IggyError::TransientNotAccepted));
    assert!(triggered.load(Ordering::Acquire));
    f.cluster.release(STORE_CONSUMER_OFFSET_CODE);
    holder.await.unwrap();
    assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_poll_refused_before_retry_pause_when_cancelled_should_return_transient_not_accepted()
 {
    // 1. Cancel wins while parked inside Call::pause after DeferredPollCapacityExceeded.
    {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [Answer::Refuse(IggyError::DeferredPollCapacityExceeded)],
        );
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let poll = poll_request(true, WirePollingStrategy::next());
        let options = DeferredPollOptions {
            max_wait: Duration::from_secs(5).into(),
            request_timeout: Duration::from_secs(10).into(),
            ..DeferredPollOptions::default()
        };
        let queued = crate::links::with_committing_cancel(
            cancel_rx,
            Arc::clone(&triggered),
            f.driver.poll_with_options(&poll, None, Some(options)),
        );
        tokio::pin!(queued);
        // Timers fire on whole milliseconds. Off that boundary even a zero pause waits for the
        // next one, so no pause ends before the sleep below.
        tokio::time::advance(Duration::from_nanos(1)).await;
        // The paused clock moves only once every task is idle, so the poll is in its pause.
        // Biased: a pause that ends on the same tick must not be polled before the cancel.
        tokio::select! {
            biased;
            () = sleep(Duration::from_nanos(1)) => {}
            res = &mut queued => panic!("poll ended before retry pause: {res:?}"),
        }
        assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
        cancel_tx.send_replace(true);
        // A later guard returns the same error after the pause, so the result must be ready at
        // once. A pause below 1 ms is already over here and cannot tell the two apart.
        let result = queued
            .as_mut()
            .now_or_never()
            .expect("cancelled poll during retry pause must end immediately");

        assert_eq!(
            result.err(),
            Some(IggyError::TransientNotAccepted),
            "cancelled retry pause must return TransientNotAccepted, not the stored refusal"
        );
        assert!(triggered.load(Ordering::Acquire));
        assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    }

    // 2. Cancel is already set when DeferredPollCapacityExceeded returns Next::Pause to drive_attempts.
    {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [Answer::Refuse(IggyError::DeferredPollCapacityExceeded)],
        );
        f.cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let poll = poll_request(true, WirePollingStrategy::next());
        let options = DeferredPollOptions {
            max_wait: Duration::from_secs(5).into(),
            request_timeout: Duration::from_secs(10).into(),
            ..DeferredPollOptions::default()
        };
        let queued = crate::links::with_committing_cancel(
            cancel_rx,
            Arc::clone(&triggered),
            f.driver.poll_with_options(&poll, None, Some(options)),
        );
        tokio::pin!(queued);
        tokio::select! {
            res = &mut queued => panic!("poll ended while held: {res:?}"),
            () = eventually("first attempt reached server", || {
                f.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1
            }) => {}
        }
        cancel_tx.send_replace(true);
        f.cluster.release(POLL_MESSAGES_DEFERRED_CODE);
        let result = tokio::time::timeout(Duration::from_secs(1), &mut queued)
            .await
            .expect("cancelled poll receiving refusal must end immediately");

        assert_eq!(
            result.err(),
            Some(IggyError::TransientNotAccepted),
            "cancelled drive_attempts pause arm must return TransientNotAccepted, not the stored refusal"
        );
        assert!(triggered.load(Ordering::Acquire));
        assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    }
}

/// A first `NotPrimary` resends a deferred poll without a pause, and that resend leaves the
/// reply margin as every retry does.
#[tokio::test(start_paused = true)]
async fn given_a_deferred_poll_refused_as_not_primary_when_only_the_reply_margin_remains_should_keep_the_refusal()
 {
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(2);
    const REPLY_MARGIN: Duration = Duration::from_micros(MIN_DEFERRED_POLL_REPLY_MARGIN_US);
    let refusal_delay = REQUEST_TIMEOUT.checked_sub(REPLY_MARGIN / 2).unwrap();
    for auto_commit in [false, true] {
        let fixture = Fixture::new().await;
        let poll = poll_request(auto_commit, WirePollingStrategy::offset(0));
        let options = DeferredPollOptions {
            max_wait: Duration::ZERO.into(),
            request_timeout: REQUEST_TIMEOUT.into(),
            ..DeferredPollOptions::default()
        };
        fixture.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [Answer::Refuse(IggyError::NotPrimary)],
        );
        fixture.cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
        let started = Instant::now();

        let (result, ()) = tokio::join!(
            fixture.driver.poll_with_options(&poll, None, Some(options)),
            async {
                eventually("deferred reply is held", || {
                    fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1
                })
                .await;
                sleep_until(started + refusal_delay).await;
                fixture.cluster.release(POLL_MESSAGES_DEFERRED_CODE);
            }
        );

        assert_eq!(
            result.map(|_| ()),
            Err(IggyError::TransientNotAccepted),
            "auto_commit {auto_commit}"
        );
        assert_eq!(
            fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE),
            1,
            "auto_commit {auto_commit}: no resend fits after the refusal"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_fetch_of_1_or_1000_targets_when_sent_should_reach_their_primary_with_the_session_watermark_and_fence_each_target()
 {
    const OWNER_GENERATION: u64 = 4;
    for targets in [1, MAX_PARTITIONS_PER_REQUEST] {
        for raw in [false, true] {
            let f = Fixture::new().await;
            f.cluster
                .script(&endpoint(0), CREATE_STREAM_CODE, [Answer::Commit(COMMIT)]);
            f.call(CREATE_STREAM_CODE, RequestTarget::Metadata)
                .await
                .unwrap();
            *f.cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
                metadata_op: COMMIT,
                ..ROUTE
            });
            let mut request = fetch(0..targets, false, &WirePollingStrategy::offset(0));
            // The fence of the caller stays, also one of an older route.
            request.targets[0].incarnation = RECREATED.incarnation;
            request.targets[0].owner_generation = OWNER_GENERATION;

            let reply = if raw {
                f.driver
                    .send_raw(FETCH_MESSAGES_CODE, request.to_bytes(), None)
                    .await
            } else {
                f.driver.fetch_messages(&request).await
            };

            reply.unwrap();
            let fetches = f.cluster.received(FETCH_MESSAGES_CODE);
            assert_eq!(endpoints(&fetches), [endpoint(PRIMARY)]);
            assert_eq!(
                stamped_context(&fetches[0]),
                PartitionContext {
                    metadata_op: COMMIT,
                    ..PartitionContext::default()
                }
            );
            let sent = FetchMessagesRequest::decode_from(&fetches[0].body).unwrap();
            let fences: Vec<_> = sent
                .targets
                .iter()
                .map(|target| (target.incarnation, target.owner_generation))
                .collect();
            let mut expected = vec![(ROUTE.incarnation, 0); targets as usize];
            expected[0] = (RECREATED.incarnation, OWNER_GENERATION);
            assert_eq!(fences, expected);
            let frame = Frame {
                header: fetches[0].header,
                body: Bytes::from(fetches[0].body.clone()),
            };
            assert_eq!(
                frame.response_body_limit(),
                Some(
                    FetchMessagesResponse::head_size(targets as usize)
                        + (request.max_bytes as usize).max(MAX_RECORD_SIZE)
                ),
                "a link reads the table and the records, or a first record above max_bytes"
            );
        }
    }
}

#[test]
fn given_a_deferred_poll_below_the_largest_record_when_bounding_its_reply_should_fit_that_record() {
    let options = DeferredPollOptions::default();
    let body = DeferredPollMessagesRequest {
        poll: poll_request(false, WirePollingStrategy::next()),
        wait_us: options.max_wait.as_micros(),
        min_count: options.min_count,
        max_bytes: options.max_bytes,
        request_timeout_us: options.request_timeout.as_micros(),
    }
    .to_bytes();
    let frame = Frame {
        header: iggy_binary_protocol::consensus::RequestHeader::for_request(
            POLL_MESSAGES_DEFERRED_CODE,
            1,
            1,
            1,
            &body,
        )
        .unwrap(),
        body,
    };

    assert_eq!(
        frame.response_body_limit(),
        Some(POLL_RESPONSE_HEADER_SIZE + MAX_RECORD_SIZE),
        "the server returns a first record above max_bytes alone"
    );
}

#[test]
fn given_a_link_reply_limit_when_fitting_a_fetch_of_1_or_1000_targets_should_bound_its_whole_reply()
{
    for targets in [1, MAX_PARTITIONS_PER_REQUEST] {
        let mut request = fetch(0..targets, false, &WirePollingStrategy::offset(0));
        let unbounded = request.clone();
        fit_fetch_reply(&mut request, usize::MAX).unwrap();
        assert_eq!(
            request, unbounded,
            "a link that reads more keeps the limits"
        );

        let limit =
            FetchMessagesResponse::head_size(targets as usize) + MIN_DEFERRED_POLL_MAX_BYTES;
        fit_fetch_reply(&mut request, limit).unwrap();

        assert_eq!(request.reply_limit(), limit);
        assert!(
            request
                .targets
                .iter()
                .all(|target| target.max_bytes == request.max_bytes)
        );
        request.validate().unwrap();
        assert_eq!(
            fit_fetch_reply(&mut request, limit - 1),
            Err(IggyError::InvalidSizeBytes)
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_live_old_fetch_when_reconnected_should_block_stores_until_explicit_abandon() {
    for raw in [false, true] {
        let f = Fixture::new().await;
        let release = Arc::new(tokio::sync::Notify::new());
        let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
        f.cluster.script(
            &endpoint(PRIMARY),
            FETCH_MESSAGES_CODE,
            [Answer::GatedBody {
                release: Arc::clone(&release),
                completed: Arc::clone(&completed),
                body: 0_u32.to_le_bytes().to_vec(),
            }],
        );
        let request = fetch(
            [STAYED, PARTITION_ID],
            true,
            &WirePollingStrategy::offset(0),
        );
        let result = if raw {
            f.driver
                .send_raw(
                    FETCH_MESSAGES_CODE,
                    request.to_bytes(),
                    Some(PartitionContext::default()),
                )
                .await
        } else {
            f.driver.fetch_messages(&request).await
        };
        let operation_id = f.cluster.received(FETCH_MESSAGES_CODE)[0].header.request;
        assert!(
            matches!(result, Err(IggyError::FetchProgressUncertain(operation)) if operation == operation_id)
        );
        assert!(!completed.load(Ordering::SeqCst));
        f.cluster.drop_connections(&endpoint(PRIMARY));
        assert_lanes_blocked_by(&f, operation_id).await;
        let sent = &f.cluster.received(FETCH_MESSAGES_CODE)[0].body;
        let wire = FetchMessagesRequest::decode_from(sent).unwrap();
        assert!(
            wire.targets
                .iter()
                .all(|target| target.incarnation == ROUTE.incarnation)
        );
        assert_eq!(f.cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
        assert_eq!(f.cluster.count(DELETE_CONSUMER_OFFSET_CODE), 0);
        assert_eq!(f.cluster.count(POLL_MESSAGES_CODE), 0);
        assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 0);
        assert!(
            matches!(f.driver.resolve(operation_id, Instant::now() + CALLER_TIMEOUT).await,
        Err(IggyError::FetchProgressUncertain(operation)) if operation == operation_id)
        );
        assert_eq!(f.cluster.count(FETCH_MESSAGES_CODE), 1);
        assert!(
            !completed.load(Ordering::SeqCst),
            "the old server request has not finished"
        );
        f.driver.abandon(operation_id).unwrap();
        for context in [Some(PartitionContext::default()), None] {
            f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(context))
                .await
                .unwrap();
        }
        let stores = f.cluster.received(STORE_CONSUMER_OFFSET_CODE);
        assert_eq!(
            stores.iter().map(stamped_context).collect::<Vec<_>>(),
            [ROUTE.context(); 2],
        );
        assert!(
            !completed.load(Ordering::SeqCst),
            "abandon accepts uncertainty without stopping the old request"
        );
        release.notify_one();
        eventually("the old request completed after explicit release", || {
            completed.load(Ordering::SeqCst)
        })
        .await;
    }
}

/// Checks that each store, delete and committing poll of the fetched partitions waits in the
/// lane of the old fetch `operation_id`, also under another name of the stream.
async fn assert_lanes_blocked_by(f: &Fixture, operation_id: u64) {
    for partition_id in [STAYED, PARTITION_ID] {
        for context in [None, Some(PartitionContext::default())] {
            let target = RequestTarget::Partition(PartitionTarget {
                stream_id: &f.stream_id,
                topic_id: &f.topic_id,
                partition_id,
                context,
            });
            f.call(GET_CONSUMER_OFFSET_CODE, target).await.unwrap();
            for code in [STORE_CONSUMER_OFFSET_CODE, DELETE_CONSUMER_OFFSET_CODE] {
                assert!(matches!(f.call(code, target).await,
                    Err(IggyError::PartitionLaneBlocked(partition, operation))
                    if partition == partition_id && operation == operation_id));
            }
        }
    }
    for options in [None, Some(DeferredPollOptions::default())] {
        assert!(matches!(
            f.driver.poll_with_options(
                &poll_request(true, WirePollingStrategy::next()),
                Some(PartitionContext::default()),
                options,
            ).await,
            Err(IggyError::PartitionLaneBlocked(partition, operation))
            if partition == PARTITION_ID && operation == operation_id));
    }
    let alias = Identifier::from_str("same-stream-alias").unwrap();
    let alias_target = RequestTarget::Partition(PartitionTarget {
        stream_id: &alias,
        topic_id: &f.topic_id,
        partition_id: PARTITION_ID,
        context: Some(PartitionContext::default()),
    });
    assert!(
        matches!(f.call(STORE_CONSUMER_OFFSET_CODE, alias_target).await,
    Err(IggyError::PartitionLaneBlocked(partition, operation))
    if partition == PARTITION_ID && operation == operation_id)
    );
}

/// A zero store names the history of the stale route, which the server refuses. The next
/// store looks the route up again and waits in the lane of the new history.
#[tokio::test(start_paused = true)]
async fn given_a_stale_alias_route_when_a_zero_context_store_is_refused_should_block_the_next_one_in_the_new_history()
 {
    let f = Fixture::new().await;
    let alias = Identifier::from_str("same-stream-alias").unwrap();
    let alias_target = RequestTarget::Partition(PartitionTarget {
        stream_id: &alias,
        topic_id: &f.topic_id,
        partition_id: PARTITION_ID,
        context: Some(PartitionContext::default()),
    });
    f.call(
        GET_CONSUMER_OFFSET_CODE,
        RequestTarget::Partition(PartitionTarget {
            stream_id: &alias,
            topic_id: &f.topic_id,
            partition_id: PARTITION_ID,
            context: None,
        }),
    )
    .await
    .unwrap();
    *f.cluster.route.lock().unwrap() = Some(RECREATED);
    f.cluster
        .script(&endpoint(PRIMARY), FETCH_MESSAGES_CODE, [Answer::Silence]);
    let mut request = fetch([PARTITION_ID], true, &WirePollingStrategy::offset(0));
    // The alias route must stay cached until the store, and a route idle for
    // longer than its bound is looked up again.
    request.request_timeout_us = micros(route_cache::ROUTE_IDLE_MAX / 2);
    let fetched = f.driver.fetch_messages(&request).await;
    let operation_id = f.cluster.received(FETCH_MESSAGES_CODE)[0].header.request;
    assert!(matches!(fetched,
        Err(IggyError::FetchProgressUncertain(operation)) if operation == operation_id));
    f.cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::HistoryUnavailable)],
    );
    assert_eq!(
        f.call(STORE_CONSUMER_OFFSET_CODE, alias_target).await,
        Err(IggyError::HistoryUnavailable),
    );
    let stores = f.cluster.received(STORE_CONSUMER_OFFSET_CODE);
    assert_eq!(stores.len(), 1);
    assert_eq!(stamped_context(&stores[0]), ROUTE.context());
    assert!(!f.driver.session.retains_operation(stores[0].header.request));
    assert!(f.driver.session.retains_operation(operation_id));
    assert!(
        matches!(f.call(STORE_CONSUMER_OFFSET_CODE, alias_target).await,
        Err(IggyError::PartitionLaneBlocked(partition, operation))
        if partition == PARTITION_ID && operation == operation_id)
    );
    assert_eq!(f.cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);
    assert_eq!(f.cluster.count(FETCH_MESSAGES_CODE), 1);
}

/// The server refuses incarnation 0 in the header of an offset write, an offset lookup and
/// a poll. A context without one names the route history with its own owner and op, and a
/// zero context names the route context, on every attempt and on the replay.
#[tokio::test(start_paused = true)]
async fn given_a_context_without_an_incarnation_when_sent_should_name_the_route_history_on_every_attempt()
 {
    for (context, expected) in [
        (NO_INCARNATION, FILLED),
        (PartitionContext::default(), ROUTE.context()),
    ] {
        for code in [STORE_CONSUMER_OFFSET_CODE, DELETE_CONSUMER_OFFSET_CODE] {
            let f = Fixture::new().await;
            f.cluster.script(
                &endpoint(PRIMARY),
                code,
                [
                    Answer::Refuse(IggyError::TransientNotCommitted),
                    Answer::Refuse(IggyError::RequestTooOld),
                ],
            );
            let sent = f.call(code, f.partition(Some(context))).await;
            let op = f.cluster.received(code)[0].header.request;
            assert_eq!(sent, Err(IggyError::OperationUncertain(op)));

            let replayed = f.driver.resolve(op, Instant::now() + CALLER_TIMEOUT).await;

            let frames = f.cluster.received(code);
            assert_eq!(frames.len(), 3, "two attempts and a replay of {code}");
            for frame in &frames {
                assert_eq!(frame.header.request, op);
                assert_eq!(stamped_context(frame), expected, "{code}");
            }
            assert_eq!(replayed, Ok(()));
        }
        for (code, auto_commit) in [
            (GET_CONSUMER_OFFSET_CODE, false),
            (POLL_MESSAGES_CODE, false),
            (POLL_MESSAGES_CODE, true),
            (POLL_MESSAGES_DEFERRED_CODE, true),
        ] {
            let f = Fixture::new().await;
            f.cluster.script(
                &endpoint(PRIMARY),
                code,
                [Answer::Refuse(IggyError::TransientNotAccepted)],
            );
            let poll = poll_request(auto_commit, WirePollingStrategy::offset(0));
            let answered = match code {
                GET_CONSUMER_OFFSET_CODE => f.call(code, f.partition(Some(context))).await,
                POLL_MESSAGES_CODE => f.driver.poll(&poll, Some(context)).await,
                _ => {
                    f.driver
                        .poll_with_options(
                            &poll,
                            Some(context),
                            Some(DeferredPollOptions::default()),
                        )
                        .await
                }
            };

            let frames = f.cluster.received(code);
            assert_eq!(frames.len(), 2, "two attempts of {code}");
            for frame in &frames {
                assert_eq!(stamped_context(frame), expected, "{code}");
            }
            answered.unwrap();
        }
    }
}

/// The fill happens once: a frame frozen again after the route moved to another history
/// names the first one, as the lane of the call does, and the server refuses it.
#[tokio::test(start_paused = true)]
async fn given_a_filled_context_when_the_route_changes_should_keep_the_first_incarnation() {
    let f = Fixture::new().await;
    let mut call = Call::new(
        STORE_CONSUMER_OFFSET_CODE,
        Bytes::from_static(PAYLOAD),
        f.partition(Some(NO_INCARNATION)),
        Instant::now() + CALLER_TIMEOUT,
    );

    assert_eq!(f.driver.context(&mut call, Some(&ROUTE)), FILLED);
    assert_eq!(f.driver.context(&mut call, Some(&RECREATED)), FILLED);
}

/// A route without an incarnation names no history yet, so the call asks for the route
/// again instead of taking incarnation 0 from it.
#[tokio::test(start_paused = true)]
async fn given_a_route_without_an_incarnation_when_looked_up_should_retry_until_one_names_a_history()
 {
    let f = Fixture::new().await;
    let unready = PartitionEpochRouteResponse {
        incarnation: 0,
        ..ROUTE
    };
    for replica in 0..REPLICAS {
        f.cluster.script(
            &endpoint(replica),
            GET_PARTITION_EPOCH_ROUTE_CODE,
            [route_body(unready)],
        );
    }

    let stored = f
        .call(
            STORE_CONSUMER_OFFSET_CODE,
            f.partition(Some(NO_INCARNATION)),
        )
        .await;

    let store_requests = f.cluster.received(STORE_CONSUMER_OFFSET_CODE);
    assert_eq!(
        store_requests
            .iter()
            .map(stamped_context)
            .collect::<Vec<_>>(),
        [FILLED]
    );
    assert_eq!(
        f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE),
        usize::from(REPLICAS) + 1,
        "each replica answered without an incarnation once"
    );
    assert!(stored.is_ok(), "{stored:?}");
}

#[tokio::test(start_paused = true)]
async fn given_a_fetch_reply_after_session_reset_when_classified_should_preserve_known_outcomes_and_caller_isolation()
 {
    for automatic in [false, true] {
        for uncertain in [false, true] {
            let f = Fixture::new().await;
            let release = Arc::new(tokio::sync::Notify::new());
            let completed = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let status = if uncertain {
                IggyError::TransientNotCommitted.as_code()
            } else {
                STATUS_OK
            };
            let Answer::Body(body) = fetched_body(&[(STAYED, STATUS_OK), (PARTITION_ID, status)])
            else {
                unreachable!();
            };
            f.cluster.script(
                &endpoint(PRIMARY),
                FETCH_MESSAGES_CODE,
                [Answer::GatedBody {
                    release: Arc::clone(&release),
                    completed,
                    body,
                }],
            );
            let request = fetch(
                [STAYED, PARTITION_ID],
                true,
                &WirePollingStrategy::offset(0),
            );
            let (result, ()) = tokio::join!(f.driver.fetch_sections(&request), async {
                eventually("the fetch reached the old session", || {
                    f.cluster.count(FETCH_MESSAGES_CODE) == 1
                })
                .await;
                if automatic {
                    f.driver
                        .session
                        .reset_if_fence(f.driver.session.fence(), true)
                        .unwrap();
                } else {
                    f.driver.session.reset().unwrap();
                }
                release.notify_one();
            });
            let operation_id = f.cluster.received(FETCH_MESSAGES_CODE)[0].header.request;
            if automatic {
                let sections = result.unwrap();
                assert_eq!(sections.len(), 2);
                assert!(sections[0].status.is_ok());
                if uncertain {
                    assert!(matches!(sections[1].status,
                        Err(IggyError::FetchProgressUncertain(operation)) if operation == operation_id));
                } else {
                    assert!(sections[1].status.is_ok());
                }
            } else {
                assert_eq!(result.unwrap_err(), IggyError::Unauthenticated);
            }
            assert_eq!(f.driver.session.retains_operation(operation_id), uncertain);
            for partition_id in [STAYED, PARTITION_ID] {
                let entered = f
                    .driver
                    .session
                    .enter_lane(
                        Some(LaneKey::Progress {
                            partition_id,
                            incarnation: ROUTE.incarnation,
                        }),
                        Instant::now() + CALLER_TIMEOUT,
                    )
                    .await;
                if uncertain && partition_id == PARTITION_ID {
                    assert!(matches!(entered,
                        Err(IggyError::PartitionLaneBlocked(partition, operation))
                        if partition == partition_id && operation == operation_id));
                } else {
                    entered.unwrap().complete();
                }
            }
            assert_eq!(f.cluster.count(FETCH_MESSAGES_CODE), 1);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_partial_uncertain_fetch_sections_when_decoded_should_preserve_healthy_sections_and_recovery_identity()
 {
    for status in [3, 57, 59, 90, 11001] {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            FETCH_MESSAGES_CODE,
            [fetched_body(&[(STAYED, STATUS_OK), (PARTITION_ID, status)])],
        );
        let sections = f
            .driver
            .fetch_sections(&fetch(
                [STAYED, PARTITION_ID],
                true,
                &WirePollingStrategy::offset(0),
            ))
            .await
            .unwrap();
        let operation_id = f.cluster.received(FETCH_MESSAGES_CODE)[0].header.request;
        assert!(sections[0].status.is_ok());
        assert!(sections[0].decode().is_ok());
        assert!(
            matches!(sections[1].status, Err(IggyError::FetchProgressUncertain(operation)) if operation == operation_id)
        );
        let target = RequestTarget::Partition(PartitionTarget {
            stream_id: &f.stream_id,
            topic_id: &f.topic_id,
            partition_id: STAYED,
            context: None,
        });
        f.call(STORE_CONSUMER_OFFSET_CODE, target).await.unwrap();
        assert!(
            matches!(f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await,
            Err(IggyError::PartitionLaneBlocked(partition, operation))
            if partition == PARTITION_ID && operation == operation_id)
        );
        f.driver.abandon(operation_id).unwrap();
    }
}

/// A fetch that commits nothing guards only the stored offsets that its `Next` targets read.
#[tokio::test(start_paused = true)]
async fn given_a_fetch_with_one_next_target_when_it_waits_should_hold_only_the_lane_of_that_target()
{
    const SHORT_WAIT: Duration = Duration::from_millis(100);
    let f = Fixture::new().await;
    f.cluster
        .script(&endpoint(PRIMARY), FETCH_MESSAGES_CODE, [Answer::Silence]);
    let mut request = fetch(
        [STAYED, PARTITION_ID],
        false,
        &WirePollingStrategy::offset(0),
    );
    request.targets[0].strategy = WirePollingStrategy::next();
    let mut parked = Box::pin(f.driver.fetch_messages(&request));
    tokio::select! {
        reply = &mut parked => panic!("a parked fetch ended: {reply:?}"),
        () = eventually("the fetch reaches its primary", || {
            f.cluster.count(FETCH_MESSAGES_CODE) == 1
        }) => {}
    }
    let next_target = RequestTarget::Partition(PartitionTarget {
        stream_id: &f.stream_id,
        topic_id: &f.topic_id,
        partition_id: STAYED,
        context: None,
    });

    tokio::select! {
        biased;
        reply = &mut parked => panic!("the store waited for the whole fetch: {reply:?}"),
        stored = f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)) => {
            stored.unwrap();
        }
    }
    tokio::select! {
        biased;
        reply = &mut parked => panic!("a parked fetch ended: {reply:?}"),
        stored = timeout(SHORT_WAIT, f.call(STORE_CONSUMER_OFFSET_CODE, next_target)) => {
            assert!(stored.is_err(), "the store of the `Next` target waits for the fetch");
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_definitive_section_refusals_of_a_committing_fetch_when_decoded_should_leave_their_partitions_unblocked()
 {
    for status in [
        IggyError::TooManyConsumerOffsets.as_code(),
        IggyError::PartitionNotFound(0, Identifier::default(), Identifier::default()).as_code(),
        IggyError::TieredReadFailed.as_code(),
        IggyError::CannotReadMessage.as_code(),
    ] {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            FETCH_MESSAGES_CODE,
            [fetched_body(&[(STAYED, STATUS_OK), (PARTITION_ID, status)])],
        );

        let sections = f
            .driver
            .fetch_sections(&fetch(
                [STAYED, PARTITION_ID],
                true,
                &WirePollingStrategy::offset(0),
            ))
            .await
            .unwrap();

        assert_eq!(
            sections[1].status.as_ref().map_err(IggyError::as_code),
            Err(status),
            "the refusal reaches the caller as it is"
        );
        f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_malformed_committing_fetch_table_when_returned_should_retain_all_targets() {
    for answer in [
        Answer::Body(Vec::new()),
        fetched_body(&[(STAYED, STATUS_OK), (STAYED, STATUS_OK)]),
        fetched_body(&[(PARTITION_ID + 1, STATUS_OK)]),
    ] {
        let f = Fixture::new().await;
        f.cluster
            .script(&endpoint(PRIMARY), FETCH_MESSAGES_CODE, [answer]);
        let result = f
            .driver
            .fetch_messages(&fetch(
                [STAYED, PARTITION_ID],
                true,
                &WirePollingStrategy::offset(0),
            ))
            .await;
        let operation_id = f.cluster.received(FETCH_MESSAGES_CODE)[0].header.request;
        assert!(
            matches!(result, Err(IggyError::FetchProgressUncertain(operation)) if operation == operation_id)
        );
        for partition_id in [STAYED, PARTITION_ID] {
            let target = RequestTarget::Partition(PartitionTarget {
                stream_id: &f.stream_id,
                topic_id: &f.topic_id,
                partition_id,
                context: None,
            });
            assert!(matches!(f.call(STORE_CONSUMER_OFFSET_CODE, target).await,
                Err(IggyError::PartitionLaneBlocked(partition, operation))
                if partition == partition_id && operation == operation_id));
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_fetch_refusals_when_classified_should_keep_only_unknown_progress_blocked() {
    for (status, unknown) in [
        (5, false),
        (6, false),
        (58, false),
        (87, false),
        (89, false),
        (90, false),
        (1009, false),
        (1010, false),
        (2010, false),
        (2011, false),
        (3007, false),
        (4100, false),
        (5009, false),
        // The server refuses an oversized first message before it stores the offset.
        (80, false),
        // A new offset key above the limit refuses the read before it returns messages.
        (3024, false),
        (3, true),
        (30, true),
        (40, true),
        (41, true),
        (57, true),
        (59, true),
        (11001, true),
    ] {
        let f = Fixture::new().await;
        let fence = f.driver.session.fence();
        f.cluster.script(
            &endpoint(PRIMARY),
            FETCH_MESSAGES_CODE,
            [Answer::Refuse(IggyError::from_code(status))],
        );
        let result = f
            .driver
            .fetch_messages(&fetch(
                [STAYED, PARTITION_ID],
                true,
                &WirePollingStrategy::offset(0),
            ))
            .await;
        let operation_id = f.cluster.received(FETCH_MESSAGES_CODE)[0].header.request;
        if unknown {
            assert!(
                matches!(result, Err(IggyError::FetchProgressUncertain(operation)) if operation == operation_id),
                "status {status}: {result:?}"
            );
            if status == IggyError::StaleClient.as_code() {
                f.next_session(fence).await;
            }
            assert!(
                matches!(f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await,
                Err(IggyError::PartitionLaneBlocked(partition, operation))
                if partition == PARTITION_ID && operation == operation_id),
                "status {status}"
            );
            assert_eq!(
                f.cluster.count(FETCH_MESSAGES_CODE),
                1,
                "unknown fetches never replay"
            );
        } else {
            assert!(
                !matches!(result, Err(IggyError::FetchProgressUncertain(_))),
                "status {status}: {result:?}"
            );
            assert!(matches!(
                f.driver.abandon(operation_id),
                Err(IggyError::OperationNotRetained(_))
            ));
            f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
                .await
                .unwrap();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_proved_fetch_sections_when_records_fail_to_decode_should_leave_rewind_available() {
    let f = Fixture::new().await;
    let records = b"invalid batch";
    let body = FetchMessagesResponse {
        sections: vec![FetchMessagesSection {
            header: FetchMessagesSectionHeader {
                partition_id: PARTITION_ID,
                status: STATUS_OK,
                current_offset: 7,
                messages_count: 1,
                context: PartitionContext::default(),
                next_offset: 8,
                records_len: records.len().try_into().unwrap(),
            },
            records,
        }],
    }
    .to_bytes()
    .unwrap();
    f.cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [Answer::Body(body.to_vec())],
    );
    let sections = f
        .driver
        .fetch_sections(&fetch(
            [PARTITION_ID],
            true,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();
    assert!(sections[0].decode().is_err());
    f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
        .await
        .unwrap();
    assert_eq!(f.cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);
    for status in [80, 87, 89, 5009] {
        f.cluster.script(
            &endpoint(PRIMARY),
            FETCH_MESSAGES_CODE,
            [fetched_body(&[(PARTITION_ID, status)])],
        );
        let sections = f
            .driver
            .fetch_sections(&fetch(
                [PARTITION_ID],
                true,
                &WirePollingStrategy::offset(0),
            ))
            .await
            .unwrap();
        assert_eq!(sections[0].status.as_ref().unwrap_err().as_code(), status);
        f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_fetch_reply_when_retrying_should_resend_only_a_fetch_that_moves_no_consumer()
{
    for (auto_commit, strategy, progress) in [
        (true, WirePollingStrategy::offset(0), true),
        (false, WirePollingStrategy::next(), true),
        (false, WirePollingStrategy::offset(0), false),
    ] {
        for (failure, uncertain) in [
            (Answer::Refuse(IggyError::TransientNotCommitted), true),
            (Answer::HangUp, true),
            (Answer::Refuse(IggyError::TransientNotAccepted), false),
        ] {
            let f = Fixture::new().await;
            f.cluster.script(
                &endpoint(PRIMARY),
                FETCH_MESSAGES_CODE,
                [failure, fetched_body(&[])],
            );

            let result = f
                .driver
                .fetch_messages(&fetch([STAYED, PARTITION_ID], auto_commit, &strategy))
                .await;

            let fetches = f.cluster.received(FETCH_MESSAGES_CODE);
            if progress && uncertain {
                let operation_id = fetches[0].header.request;
                let expected = if auto_commit {
                    IggyError::FetchProgressUncertain(operation_id)
                } else {
                    IggyError::TransientNotCommitted
                };
                assert_eq!(result, Err(expected));
                assert_eq!(
                    fetches.len(),
                    1,
                    "an uncertain progress fetch is never resent"
                );
                if auto_commit {
                    assert!(
                        matches!(f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await,
                        Err(IggyError::PartitionLaneBlocked(partition, operation))
                        if partition == PARTITION_ID && operation == operation_id)
                    );
                    f.driver.abandon(operation_id).unwrap();
                } else {
                    assert_eq!(
                        f.driver.abandon(operation_id),
                        Err(IggyError::OperationNotRetained(operation_id))
                    );
                }
                f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
                    .await
                    .unwrap();
            } else {
                result.unwrap();
                assert_eq!(
                    fetches.len(),
                    2,
                    "pure reads and refused fetches go out again"
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_group_fetch_of_offset_targets_when_its_link_is_lost_should_resend_it() {
    for failure in [
        Answer::HangUp,
        Answer::Refuse(IggyError::TransientNotCommitted),
    ] {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            FETCH_MESSAGES_CODE,
            [failure, fetched_body(&[])],
        );
        let request = FetchMessagesRequest {
            consumer: WireConsumer::consumer_group(WireIdentifier::numeric(1)),
            ..fetch(
                [STAYED, PARTITION_ID],
                false,
                &WirePollingStrategy::offset(0),
            )
        };

        f.driver.fetch_messages(&request).await.unwrap();

        assert_eq!(
            f.cluster.received(FETCH_MESSAGES_CODE).len(),
            2,
            "a group fetch that stores and reads no offset goes out again"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_fetch_in_flight_when_offsets_of_its_targets_change_should_hold_them_only_for_a_progress_fetch()
 {
    for (auto_commit, strategy, progress) in [
        (true, WirePollingStrategy::offset(0), true),
        (false, WirePollingStrategy::next(), true),
        (false, WirePollingStrategy::offset(0), false),
    ] {
        let f = Fixture::new().await;
        f.cluster
            .script(&endpoint(PRIMARY), FETCH_MESSAGES_CODE, [Answer::Silence]);
        let request = fetch([STAYED, PARTITION_ID], auto_commit, &strategy);
        let mut fetched = Box::pin(f.driver.fetch_messages(&request));
        tokio::select! {
            result = &mut fetched => panic!("the unanswered fetch returned: {result:?}"),
            () = eventually("the fetch arrived", || f.cluster.count(FETCH_MESSAGES_CODE) == 1) => {}
        }
        timeout(CALLER_TIMEOUT, f.send_messages())
            .await
            .expect("a fetch takes no mutation lane")
            .unwrap();
        let store = |partition_id| {
            f.call(
                STORE_CONSUMER_OFFSET_CODE,
                RequestTarget::Partition(PartitionTarget {
                    stream_id: &f.stream_id,
                    topic_id: &f.topic_id,
                    partition_id,
                    context: None,
                }),
            )
        };
        let mut pending_stores = Box::pin(futures::future::join_all([
            store(STAYED),
            store(PARTITION_ID),
        ]));

        let stored = timeout(CALLER_TIMEOUT, &mut pending_stores).await;

        if progress {
            assert!(
                stored.is_err(),
                "a store waits for a progress fetch of its partition"
            );
            assert_eq!(f.cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
            drop(fetched);
            for stored in pending_stores.await {
                if auto_commit {
                    assert!(matches!(stored, Err(IggyError::PartitionLaneBlocked(..))));
                } else {
                    stored.unwrap();
                }
            }
        } else {
            for stored in stored.unwrap() {
                stored.unwrap();
            }
        }
        assert_eq!(
            f.cluster.count(STORE_CONSUMER_OFFSET_CODE),
            if auto_commit { 0 } else { 2 }
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_retained_offset_mutation_of_a_target_when_a_progress_fetch_enters_should_fail_naming_its_partition()
 {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [
            Answer::Refuse(IggyError::TransientNotCommitted),
            Answer::Refuse(IggyError::RequestTooOld),
        ],
    );
    let result = f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await;
    let op = f.cluster.received(STORE_CONSUMER_OFFSET_CODE)[0]
        .header
        .request;
    assert_eq!(result, Err(IggyError::OperationUncertain(op)));

    for (auto_commit, strategy) in [
        (true, WirePollingStrategy::offset(0)),
        (false, WirePollingStrategy::next()),
    ] {
        let fetched = f
            .driver
            .fetch_messages(&fetch([STAYED, PARTITION_ID], auto_commit, &strategy))
            .await;
        assert!(
            matches!(
                fetched,
                Err(IggyError::PartitionLaneBlocked(partition_id, blocking))
                    if partition_id == PARTITION_ID && blocking == op
            ),
            "{fetched:?}"
        );
    }

    assert_eq!(f.cluster.count(FETCH_MESSAGES_CODE), 0);
    f.driver
        .fetch_messages(&fetch(
            [STAYED, PARTITION_ID],
            false,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .expect("a fetch that moves no consumer takes no lane");
    f.driver.abandon(op).unwrap();
    f.driver
        .fetch_messages(&fetch(
            [STAYED, PARTITION_ID],
            true,
            &WirePollingStrategy::offset(0),
        ))
        .await
        .unwrap();
    assert_eq!(f.cluster.count(FETCH_MESSAGES_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_89_for_a_fetch_or_one_of_its_sections_when_settled_should_mark_the_refused_routes_moved()
 {
    // A partition whose section is refused because its route no longer holds.
    const REFUSED: u32 = 2;
    let stale_route_refusals = [
        None,
        Some(IggyError::HistoryUnavailable),
        Some(IggyError::ConsumerGroupPartitionNotOwned(0, REFUSED)),
        Some(IggyError::PartitionNotFound(
            REFUSED as usize,
            Identifier::default(),
            Identifier::default(),
        )),
    ];
    for refusal in stale_route_refusals {
        let whole_request = refusal.is_none();
        let f = Fixture::new().await;
        let answer = refusal.as_ref().map_or_else(
            || Answer::Refuse(IggyError::NotPrimary),
            |refusal| {
                fetched_body(&[
                    (STAYED, STATUS_OK),
                    (PARTITION_ID, IggyError::NotPrimary.as_code()),
                    (REFUSED, refusal.as_code()),
                ])
            },
        );
        f.cluster
            .script(&endpoint(PRIMARY), FETCH_MESSAGES_CODE, [answer]);

        let result = f
            .driver
            .fetch_messages(&fetch(
                [STAYED, PARTITION_ID, REFUSED],
                false,
                &WirePollingStrategy::offset(0),
            ))
            .await;

        assert_eq!(
            f.cluster.count(FETCH_MESSAGES_CODE),
            1,
            "the caller regroups a moved fetch"
        );
        let usable = |partition_id| {
            let key = PartitionKey {
                stream_id: f.stream_id.clone(),
                topic_id: f.topic_id.clone(),
                partition_id,
            };
            f.driver.routes().usable(
                &key,
                f.driver.session.fence(),
                f.driver.session.metadata_watermark(),
            )
        };
        if whole_request {
            assert_eq!(result, Err(IggyError::NotPrimary));
            assert_eq!(usable(STAYED), None);
        } else {
            result.unwrap();
            assert_eq!(usable(STAYED), Some(ROUTE), "{refusal:?}");
        }
        assert_eq!(usable(PARTITION_ID), None);
        assert_eq!(usable(REFUSED), None, "{refusal:?}");
    }
}

#[tokio::test]
async fn given_a_cancelled_committing_poll_when_retrying_in_a_tight_loop_should_let_another_task_run()
 {
    let f = Fixture::new().await;
    let request = poll_request(true, WirePollingStrategy::next());
    let options = Some(DeferredPollOptions::default());

    retry_cancelled(async || {
        f.driver
            .poll_with_options(&request, None, options)
            .await
            .err()
    })
    .await;

    assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 0);
    // The refusals left the lane and the slots free.
    f.driver
        .poll_with_options(&request, None, options)
        .await
        .unwrap();
    assert_eq!(f.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
}

#[tokio::test]
async fn given_a_cancelled_committing_fetch_when_retrying_in_a_tight_loop_should_let_another_task_run()
 {
    let f = Fixture::new().await;
    let request = fetch([PARTITION_ID], true, &WirePollingStrategy::next());

    retry_cancelled(async || f.driver.fetch_sections(&request).await.err()).await;

    assert_eq!(f.cluster.count(FETCH_MESSAGES_CODE), 0);
}

/// Repeats `call` at once under a cancel that was already requested, until another task runs.
async fn retry_cancelled(mut call: impl AsyncFnMut() -> Option<IggyError>) {
    const MAX_ATTEMPTS: usize = 10_000;
    let (_cancel, cancelled) = watch::channel(true);
    let other = tokio::spawn(async {});

    let mut attempts = 0;
    while !other.is_finished() {
        let triggered = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let refused =
            crate::links::with_committing_cancel(cancelled.clone(), Arc::clone(&triggered), call())
                .await;
        assert_eq!(refused, Some(IggyError::TransientNotAccepted));
        assert!(triggered.load(Ordering::Acquire));
        attempts += 1;
        assert!(attempts < MAX_ATTEMPTS, "the other task never ran");
    }
}
