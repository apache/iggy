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

const USERNAME: &str = "iggy";

#[tokio::test(start_paused = true)]
async fn given_a_live_session_when_a_replica_refuses_a_fetch_with_stale_client_should_fetch_again_without_a_new_sign_in()
 {
    const OFFSET: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(
        &cluster,
        [Answer::Detached, served_answer(PARTITION, OFFSET)],
    );
    let mut reader = standalone(client, [PARTITION]).build().await.unwrap();

    let refused = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();

    assert_eq!(
        refused.unwrap_err(),
        ReadError::new(None, IggyError::StaleClient)
    );
    next_batch(&mut reader).await;
    assert!((2..=3).contains(&cluster.count(FETCH_MESSAGES_CODE)));
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_route_link_when_a_fetch_outlasts_it_should_fetch_again_once_the_link_is_back()
{
    const OFFSET: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    let mut reader = standalone(client, [PARTITION]).build().await.unwrap();
    let primary = endpoint(PRIMARY);
    cluster.down.lock().unwrap().insert(primary.clone());
    cluster.drop_connections(&primary);

    let lost = timeout(POLL_TIMEOUT, reader.next()).await;
    assert!(
        lost.is_err(),
        "the driver retries a fetch that no replica admitted: {lost:?}"
    );
    cluster.down.lock().unwrap().clear();
    script_fetches(&cluster, [served_answer(PARTITION, OFFSET)]);

    next_batch(&mut reader).await;
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_an_evicted_fetch_when_the_client_signs_in_again_should_wait_for_signed_in_and_keep_reading_enabled()
 {
    const OFFSET: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    let mut reader = standalone(client, [PARTITION]).build().await.unwrap();
    *cluster.session.lock().unwrap() = None;
    cluster
        .held_registers
        .lock()
        .unwrap()
        .insert(USERNAME.to_owned());
    script_fetches(
        &cluster,
        [
            Answer::Evict(EvictionReason::NoSession),
            served_answer(PARTITION, OFFSET),
        ],
    );
    let shared = Arc::clone(&reader.shared);

    let evicted = timeout(POLL_TIMEOUT, reader.next()).await;
    assert!(
        matches!(&evicted, Ok(Err(error))
            if *error == ReadError::new(Some(PARTITION), IggyError::TransientNotCommitted)),
        "a noncommitting fetch that lost its session ends without a stored offset: {evicted:?}"
    );
    eventually("the client signs in again", || {
        cluster.count(LOGIN_REGISTER_CODE) == 2
    })
    .await;
    eventually("the reader sees the sign-out", || {
        !shared.can_poll.load(ORDERING)
    })
    .await;
    let parked = timeout(POLL_TIMEOUT, reader.next()).await;
    assert!(parked.is_err(), "{parked:?}");
    assert_eq!(cluster.count(FETCH_MESSAGES_CODE), 1);
    cluster.held_registers.lock().unwrap().clear();
    eventually("the reader sees the sign-in", || {
        shared.can_poll.load(ORDERING)
    })
    .await;

    next_batch(&mut reader).await;
    assert!(
        shared.can_poll.load(ORDERING),
        "a late error of the evicted fetch keeps reading enabled"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_signed_out_client_when_reads_fail_with_unauthenticated_should_back_off_between_attempts()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    client.logout_user().await.unwrap();
    let mut reader = standalone(client, [PARTITION]).build().await.unwrap();
    let unauthenticated = ReadError::new(None, IggyError::Unauthenticated);
    assert_eq!(reader.next().await.unwrap_err(), unauthenticated);
    let started = Instant::now();

    let refused = reader.next().await;

    assert_eq!(refused.unwrap_err(), unauthenticated);
    assert!(started.elapsed() >= RETRY_INTERVAL);
    assert_eq!(cluster.count(FETCH_MESSAGES_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_join_in_flight_when_the_reader_drops_should_let_it_finish_and_keep_metadata_calls_usable()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[PARTITION]);
    let reader = member(client).build().await.unwrap();
    let client = reader.config.client.clone();
    cluster.hold(JOIN_CONSUMER_GROUP_CODE);
    forget_membership(&reader);
    eventually("the refresh joins again", || {
        cluster.count(JOIN_CONSUMER_GROUP_CODE) == 2
    })
    .await;

    drop(reader);
    cluster.release(JOIN_CONSUMER_GROUP_CODE);
    let deleted = client
        .read()
        .await
        .delete_topic(&identifier(STREAM_ID), &identifier(TOPIC_ID))
        .await;

    assert_eq!(
        deleted,
        Ok(()),
        "the join that the server received finished"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_join_in_flight_when_the_session_ends_should_join_again_on_the_next_refresh() {
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[PARTITION]);
    // A fetch parks as on a server, so the refreshes run on time.
    script_fetches(&cluster, []);
    let reader = member(client).build().await.unwrap();
    cluster.hold(JOIN_CONSUMER_GROUP_CODE);
    forget_membership(&reader);
    eventually("the refresh joins again", || {
        cluster.count(JOIN_CONSUMER_GROUP_CODE) == 2
    })
    .await;

    forget_membership(&reader);
    cluster.release(JOIN_CONSUMER_GROUP_CODE);

    eventually("the next refresh joins for the new session", || {
        cluster.count(JOIN_CONSUMER_GROUP_CODE) == 3
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_without_a_route_yet_when_refreshing_should_retry_without_an_error() {
    const OFFSET: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    let route = cluster.route.lock().unwrap().take();
    script_fetches(&cluster, [served_answer(PARTITION, OFFSET)]);
    let mut reader = standalone(client, [PARTITION]).build().await.unwrap();
    eventually("the refresh asks for the route", || {
        cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) > 0
    })
    .await;
    *cluster.route.lock().unwrap() = route;

    let read = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();

    assert!(
        matches!(&read, Ok(batch) if partition_and_offsets(batch) == (PARTITION, vec![OFFSET])),
        "a partition that is not routable yet is retried, not reported: {read:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_signed_in_client_when_a_late_disconnected_event_arrives_should_keep_reading() {
    const OFFSET: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    // The events can make the first batch stale, so a second one follows it.
    script_fetches(
        &cluster,
        [
            served_answer(PARTITION, OFFSET),
            served_answer(PARTITION, OFFSET + 1),
        ],
    );
    let mut reader = standalone(client, [PARTITION]).build().await.unwrap();

    publish(
        &reader,
        &[DiagnosticEvent::SignedIn, DiagnosticEvent::Disconnected],
    )
    .await;
    sleep(RETRY_INTERVAL).await;
    let read = timeout(POLL_TIMEOUT, reader.next()).await;

    assert!(matches!(read, Ok(Ok(_))), "{read:?}");
    assert!(reader.shared.can_poll.load(ORDERING));
}

#[tokio::test(start_paused = true)]
async fn given_a_group_member_when_a_fetch_finds_its_session_ended_should_sign_in_and_join_again() {
    const OFFSET: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[PARTITION]);
    script_fetches(
        &cluster,
        [
            Answer::Refuse(IggyError::StaleClient),
            served_answer(PARTITION, OFFSET),
        ],
    );
    let mut reader = member(client).build().await.unwrap();

    let refused = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();

    assert_eq!(
        refused.unwrap_err(),
        ReadError::new(None, IggyError::StaleClient)
    );
    next_batch(&mut reader).await;
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    assert!((2..=3).contains(&cluster.count(JOIN_CONSUMER_GROUP_CODE)));
}

/// Publishes `events` in order on the client of `reader`.
async fn publish(reader: &PartitionReader, events: &[DiagnosticEvent]) {
    let client = reader.config.client.read().await;
    let ClientWrapper::Tcp(client) = &*client else {
        panic!("a test reader runs on a TCP client");
    };
    for event in events {
        client.publish_event(*event).await;
    }
}

#[tokio::test]
async fn given_a_left_membership_when_join_runs_afterwards_should_send_no_request() {
    let (client, cluster) = connect_to_three_replicas().await;
    let membership = crate::clients::reader::membership::Membership::new(
        IggyRwLock::new(ClientWrapper::Tcp(client)),
        Arc::new(identifier(STREAM_ID)),
        Arc::new(identifier(TOPIC_ID)),
        Identifier::named("recreated-group").unwrap(),
        true,
    );

    membership.leave().await;
    let joined = membership.join().await;

    assert_eq!(joined, Err(IggyError::ClientShutdown));
    assert_eq!(cluster.count(GET_CONSUMER_GROUP_CODE), 0);
    assert_eq!(cluster.count(CREATE_CONSUMER_GROUP_CODE), 0);
    assert_eq!(cluster.count(JOIN_CONSUMER_GROUP_CODE), 0);
}
