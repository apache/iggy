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

/// The second call starts while the first one holds the lane.
const SECOND_CALL_DELAY: Duration = Duration::from_secs(10);

/// A user that the caller signs in as instead of the configured one.
const OTHER_USER: &str = "other";

const OTHER_PASSWORD: &str = "password";

/// The user id of a remembered sign-in.
const USER_ID: u32 = 1;

/// Far below the deadline, so a call that waits for the deadline fails
/// the test.
const RECOVERY_TIMEOUT: Duration = Duration::from_secs(5);

#[tokio::test(start_paused = true)]
async fn given_a_full_client_when_a_consumer_poll_expires_should_release_its_consumer_lease() {
    let mut fixture = Fixture::new().await;
    fixture.driver.deferred_requests = Semaphore::new(1);
    fixture.cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [Answer::Silence],
    );
    let poll = poll_request(false, WirePollingStrategy::first());
    let options = DeferredPollOptions::default();
    let mut parked = Box::pin(fixture.driver.poll_with_options(&poll, None, Some(options)));
    tokio::select! {
        reply = &mut parked => panic!("the client lease was released early: {reply:?}"),
        () = eventually("the first poll occupies the client lease", || {
            fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1
        }) => {}
    }
    let capacity = Arc::new(Semaphore::new(1));
    let short_options = DeferredPollOptions {
        max_wait: Duration::ZERO.into(),
        request_timeout: CALLER_TIMEOUT.into(),
        ..options
    };
    tokio::select! {
        reply = &mut parked => panic!("the client lease was released early: {reply:?}"),
        reply = DEFERRED_CONSUMER_CAPACITY.scope(
            Arc::clone(&capacity),
            fixture.driver.poll_with_options(&poll, None, Some(short_options)),
        ) => assert_eq!(reply, Err(IggyError::TransientNotAccepted)),
    }
    assert_eq!(fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    assert_eq!(capacity.available_permits(), 1);
    assert_eq!(fixture.driver.deferred_requests.available_permits(), 0);
    drop(parked);
    assert_eq!(fixture.driver.deferred_requests.available_permits(), 1);
    DEFERRED_CONSUMER_CAPACITY
        .scope(
            Arc::clone(&capacity),
            fixture.driver.poll_with_options(&poll, None, Some(options)),
        )
        .await
        .unwrap();
    assert_eq!(fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE), 2);
    assert_eq!(capacity.available_permits(), 1);
    assert_eq!(fixture.driver.deferred_requests.available_permits(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_no_session_when_a_raw_deferred_call_needs_a_route_should_end_with_unauthenticated_at_once()
 {
    let mut f = Fixture::new().await;
    f.driver = OperationDriver::new(ReplicaLinks::new(
        f.cluster.dialer(),
        endpoint(0),
        policy(),
        Arc::new(SessionOwner::new(AutoLogin::Disabled)),
    ));
    f.driver.links.connect().await.unwrap();
    assert_eq!(f.driver.links.ready_replicas(), Vec::<u8>::new());
    for (code, payload) in [
        (POLL_MESSAGES_DEFERRED_CODE, deferred_poll_body()),
        (
            FETCH_MESSAGES_CODE,
            fetch([PARTITION_ID], false, &WirePollingStrategy::next()).to_bytes(),
        ),
    ] {
        let result = timeout(RECOVERY_TIMEOUT, f.driver.send_raw(code, payload, None))
            .await
            .expect("the call must not wait for its deadline");
        assert_eq!(result, Err(IggyError::Unauthenticated), "{code}");
    }
    assert_eq!(f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_bound_session_without_credentials_when_its_replicas_bind_again_should_wait_for_a_route()
 {
    let mut f = Fixture::new().await;
    let session = Arc::new(SessionOwner::new(AutoLogin::Disabled));
    session.bind(FIRST_SESSION).unwrap();
    f.driver = OperationDriver::new(ReplicaLinks::new(
        f.cluster.dialer(),
        endpoint(0),
        policy(),
        session,
    ));
    f.driver.links.connect().await.unwrap();
    eventually("every slot serves the session", || {
        f.driver.links.ready_replicas().len() == usize::from(REPLICAS)
    })
    .await;
    f.cluster.hold(BIND_SESSION_CODE);
    for id in 0..REPLICAS {
        f.cluster.drop_connections(&endpoint(id));
    }
    eventually("no replica serves the session", || {
        f.driver.links.ready_replicas().is_empty()
    })
    .await;
    let mut poll = Box::pin(f.driver.send_raw(
        POLL_MESSAGES_DEFERRED_CODE,
        deferred_poll_body(),
        None,
    ));

    assert!(timeout(CALLER_TIMEOUT, &mut poll).await.is_err());
    f.cluster.release(BIND_SESSION_CODE);
    poll.await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_a_stopped_client_when_sending_should_fail_without_a_frame() {
    let f = Fixture::new().await;

    f.driver.links.disconnect();
    let disconnected = f.send_messages().await;
    f.driver.links.shutdown().await;
    let shut_down = f.send_messages().await;

    assert_eq!(disconnected.unwrap_err(), IggyError::NotConnected);
    assert_eq!(shut_down.unwrap_err(), IggyError::ClientShutdown);
    assert!(f.sends().is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_one_deadline_when_lane_wait_lookups_and_attempts_run_should_never_exceed_it() {
    let f = Fixture::new().await;
    f.script_sends(repeat_n(
        Answer::Refuse(IggyError::TransientNotAccepted),
        ENDLESS,
    ));

    // The second call waits for the lane until the first one expires,
    // then looks up and sends until its own deadline.
    let (first, (second, elapsed)) = tokio::join!(f.send_messages(), async {
        sleep(SECOND_CALL_DELAY).await;
        let started = Instant::now();
        let result = f.send_messages().await;
        (result, started.elapsed())
    });

    assert_eq!(first.unwrap_err(), IggyError::TransientNotAccepted);
    assert_eq!(second.unwrap_err(), IggyError::TransientNotAccepted);
    assert!(elapsed <= OPERATION_TIMEOUT, "{elapsed:?}");
    assert!(
        elapsed >= OPERATION_TIMEOUT.checked_sub(RETRY_BACKOFF_MAX).unwrap(),
        "{elapsed:?}"
    );
    let sends = f.sends();
    assert!(
        sends
            .iter()
            .any(|send| send.header.request != sends[0].header.request),
        "the second call sent nothing after its lane wait"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_link_when_a_mutation_is_pending_should_return_operation_uncertain() {
    let f = Fixture::new().await;
    f.cluster.down.lock().unwrap().insert(endpoint(PRIMARY));
    f.script_sends([Answer::HangUp]);

    let result = f.send_messages().await;

    let op = f.sends()[0].header.request;
    assert_eq!(result.unwrap_err(), IggyError::OperationUncertain(op));
    assert_eq!(f.sends().len(), 1);
    assert_eq!(
        f.send_messages().await.unwrap_err(),
        IggyError::LaneBlocked(op)
    );
}

#[tokio::test(start_paused = true)]
async fn given_no_link_to_the_primary_when_the_deadline_passes_should_fail_with_58_without_sending()
{
    // The partition primary, then the metadata primary of the fixture.
    for (code, primary) in [(SEND_MESSAGES_CODE, PRIMARY), (CREATE_STREAM_CODE, 0)] {
        let f = Fixture::new().await;
        f.cluster.down.lock().unwrap().insert(endpoint(primary));
        f.cluster.drop_connections(&endpoint(primary));
        eventually("the link to the primary is gone", || {
            !f.driver.links.ready_replicas().contains(&primary)
        })
        .await;

        let result = f.call_to(code).await;

        assert_eq!(
            result.unwrap_err(),
            IggyError::TransientNotAccepted,
            "{code}"
        );
        assert_eq!(f.cluster.count(code), 0, "{code}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_no_link_to_the_primary_when_its_link_comes_back_should_send_at_once() {
    let f = Fixture::new().await;
    let primary = endpoint(PRIMARY);
    f.cluster.down.lock().unwrap().insert(primary.clone());
    f.cluster.drop_connections(&primary);
    eventually("the link to the primary is gone", || {
        !f.driver.links.ready_replicas().contains(&PRIMARY)
    })
    .await;
    f.cluster.down.lock().unwrap().clear();

    f.send_messages().await.unwrap();

    let redial = *f.cluster.dials_to(&primary).last().unwrap();
    assert_eq!(
        Instant::now(),
        redial,
        "the send goes out once its link is ready"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_poll_when_its_deadline_passes_before_the_send_should_fail_with_58_and_leave_no_block()
 {
    for code in [POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE] {
        let f = Fixture::new().await;
        f.cluster.down.lock().unwrap().insert(endpoint(PRIMARY));
        f.cluster.drop_connections(&endpoint(PRIMARY));
        eventually("the link to the primary is gone", || {
            !f.driver.links.ready_replicas().contains(&PRIMARY)
        })
        .await;

        let result = f.call_to(code).await;

        assert_eq!(result, Err(IggyError::TransientNotAccepted), "{code}");
        assert_eq!(f.cluster.count(code), 0, "{code}");
        f.cluster.down.lock().unwrap().clear();
        eventually("the link to the primary is back", || {
            f.driver.links.ready_replicas().contains(&PRIMARY)
        })
        .await;
        f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
            .await
            .unwrap();
        f.call_to(code).await.unwrap();
        assert_eq!(f.cluster.count(code), 1, "{code}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_sign_in_that_outlasts_the_call_when_the_call_waits_for_the_session_should_fail_with_58_without_sending()
 {
    let f = Fixture::new().await;
    f.cluster
        .held_registers
        .lock()
        .unwrap()
        .insert("iggy".to_owned());
    *f.cluster.session.lock().unwrap() = None;
    f.cluster.drop_connections(&endpoint(0));
    eventually("the client signs in again", || {
        f.cluster.count(LOGIN_REGISTER_CODE) == 2
    })
    .await;

    let read = f
        .driver
        .send(GET_STREAMS_CODE, Bytes::new(), RequestTarget::Metadata)
        .await;

    assert_eq!(read, Err(IggyError::TransientNotAccepted));
    assert_eq!(f.cluster.count(GET_STREAMS_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_sent_mutation_when_an_eviction_ends_the_session_should_return_operation_uncertain()
{
    // The reasons that the client reads as `Unauthenticated`.
    let reasons = [
        EvictionReason::NoSession,
        EvictionReason::SessionTooLow,
        EvictionReason::SessionReleaseMismatch,
        EvictionReason::UserInactive,
        EvictionReason::SessionError,
    ];
    for (code, replica) in [(SEND_MESSAGES_CODE, PRIMARY), (CREATE_STREAM_CODE, 0)] {
        for reason in reasons {
            let f = Fixture::new().await;
            let target = if code == SEND_MESSAGES_CODE {
                f.partition(None)
            } else {
                RequestTarget::Metadata
            };
            let fence = f.driver.session.fence();
            *f.cluster.session.lock().unwrap() = None;
            f.cluster
                .script(&endpoint(replica), code, [Answer::Evict(reason)]);

            let result = f.call(code, target).await;

            let sent = f.cluster.received(code);
            let op = sent[0].header.request;
            assert_eq!(
                result,
                Err(IggyError::OperationUncertain(op)),
                "{code}: {reason:?}"
            );
            assert_eq!(sent.len(), 1, "{code}: {reason:?}");
            eventually("every slot serves a new session", || {
                f.driver.session.fence() > fence
                    && f.driver.links.ready_replicas().len() == usize::from(REPLICAS)
            })
            .await;
            let resolved = f
                .driver
                .resolve(op, Instant::now() + OPERATION_TIMEOUT)
                .await;
            assert_eq!(
                resolved,
                Err(IggyError::OperationNotRetained(op)),
                "{code}: {reason:?}"
            );
            f.call(code, target).await.unwrap();
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_live_session_when_evicted_for_no_session_should_replay_the_frozen_mutation() {
    for code in [SEND_MESSAGES_CODE, CREATE_STREAM_CODE] {
        let fixture = Fixture::new().await;
        let fence = fixture.driver.session.fence();
        let (replica, target) = if code == SEND_MESSAGES_CODE {
            (PRIMARY, fixture.partition(None))
        } else {
            (0, RequestTarget::Metadata)
        };
        fixture.cluster.script(
            &endpoint(replica),
            code,
            [Answer::Evict(EvictionReason::NoSession)],
        );

        fixture.call(code, target).await.unwrap();

        let sent = fixture.cluster.received(code);
        assert_eq!(sent.len(), 2);
        assert_eq!(sent[0].header.request, sent[1].header.request);
        assert_eq!(sent[0].header.session, sent[1].header.session);
        assert_eq!(sent[0].body, sent[1].body);
        assert_eq!(fixture.driver.session.fence(), fence);
        assert_eq!(fixture.cluster.count(LOGIN_REGISTER_CODE), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn given_sends_between_attempts_or_in_a_lane_wait_when_the_caller_signs_in_as_another_user_should_fail_with_40_without_sending_under_the_new_session()
 {
    let f = Fixture::new().await;
    f.script_sends(repeat_n(
        Answer::Refuse(IggyError::TransientNotAccepted),
        ENDLESS,
    ));
    let client = TcpClient::from_links(f.driver.links);
    let target = RequestTarget::Partition(PartitionTarget {
        stream_id: &f.stream_id,
        topic_id: &f.topic_id,
        partition_id: PARTITION_ID,
        context: None,
    });
    let send = || {
        client
            .driver
            .send(SEND_MESSAGES_CODE, Bytes::from_static(PAYLOAD), target)
    };
    let refused = || f.cluster.count(SEND_MESSAGES_CODE) > 0;

    // The first send pauses between refused attempts, and the second one
    // waits for the lane that the first one holds.
    let (between_attempts, in_lane_wait, ()) = tokio::join!(
        send(),
        async {
            eventually("the first send holds the lane", refused).await;
            send().await
        },
        async {
            eventually("the first send holds the lane", refused).await;
            sleep(CALLER_TIMEOUT).await;
            client.logout_user().await.unwrap();
            client.login_user(OTHER_USER, OTHER_PASSWORD).await.unwrap();
        }
    );

    assert_eq!(between_attempts, Err(IggyError::Unauthenticated));
    assert_eq!(in_lane_wait, Err(IggyError::Unauthenticated));
    let sessions: Vec<u64> = f
        .cluster
        .received(SEND_MESSAGES_CODE)
        .iter()
        .map(|send| send.header.session)
        .collect();
    assert!(
        sessions.iter().all(|session| *session == FIRST_SESSION),
        "sent under the sessions {sessions:?}"
    );
}

/// A caller that disconnects while its committing poll waits cannot know what the server
/// stored, so the poll ends uncertain and its partition stays blocked in the next session.
#[tokio::test(start_paused = true)]
async fn given_a_waiting_committing_poll_when_the_caller_disconnects_should_fail_uncertain_and_block_its_partition_in_the_next_session()
 {
    let f = Fixture::new().await;
    f.cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
    let target = RequestTarget::Partition(PartitionTarget {
        stream_id: &f.stream_id,
        topic_id: &f.topic_id,
        partition_id: PARTITION_ID,
        context: None,
    });
    let client = TcpClient::from_links(f.driver.links);
    let consumer = Consumer::new(Identifier::numeric(1).unwrap());
    let next = PollingStrategy::next();
    let poll = client.poll_messages(
        &f.stream_id,
        &f.topic_id,
        PARTITION_ID,
        &consumer,
        &next,
        PollOptions {
            commit: CommitPolicy::OnRead,
            ..PollOptions::wait(IggyDuration::from(Duration::from_secs(10)))
        },
    );
    tokio::pin!(poll);
    tokio::select! {
        polled = &mut poll => panic!("the held poll returned: {polled:?}"),
        () = eventually("the committing poll arrived", || {
            f.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1
        }) => {}
    }

    client.disconnect().await.unwrap();
    let polled = poll.await;
    let op = f.cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0]
        .header
        .request;
    client.connect().await.unwrap();
    client.login_user(OTHER_USER, OTHER_PASSWORD).await.unwrap();
    let stored = client
        .driver
        .send(
            STORE_CONSUMER_OFFSET_CODE,
            Bytes::from_static(PAYLOAD),
            target,
        )
        .await;
    let abandoned = client.abandon_operation(op).await;
    let stored_after_abandon = client
        .driver
        .send(
            STORE_CONSUMER_OFFSET_CODE,
            Bytes::from_static(PAYLOAD),
            target,
        )
        .await;

    assert_eq!(polled.map(drop), Err(IggyError::FetchProgressUncertain(op)));
    assert_eq!(
        stored,
        Err(IggyError::PartitionLaneBlocked(PARTITION_ID, op))
    );
    assert_eq!(abandoned, Ok(()));
    stored_after_abandon.unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_a_raw_call_waiting_for_a_session_when_the_caller_signs_in_should_fail_with_40_without_sending()
 {
    let f = Fixture::new().await;
    let client = TcpClient::from_links(f.driver.links);
    client.logout_user().await.unwrap();

    // The configured sign-in is known, so the call waits for a session
    // instead of going out without one.
    let (read, ()) = tokio::join!(
        client
            .driver
            .send(GET_STREAMS_CODE, Bytes::new(), RequestTarget::Metadata),
        async {
            client.login_user(OTHER_USER, OTHER_PASSWORD).await.unwrap();
        }
    );

    assert_eq!(read, Err(IggyError::Unauthenticated));
    assert_eq!(f.cluster.count(GET_STREAMS_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_sends_between_attempts_or_in_a_lane_wait_when_the_caller_disconnects_should_fail_with_40_unless_the_client_shut_down()
 {
    for shutdown in [false, true] {
        let f = Fixture::new().await;
        f.script_sends(repeat_n(
            Answer::Refuse(IggyError::TransientNotAccepted),
            ENDLESS,
        ));
        let client = TcpClient::from_links(f.driver.links);
        let target = RequestTarget::Partition(PartitionTarget {
            stream_id: &f.stream_id,
            topic_id: &f.topic_id,
            partition_id: PARTITION_ID,
            context: None,
        });
        let send = || {
            client
                .driver
                .send(SEND_MESSAGES_CODE, Bytes::from_static(PAYLOAD), target)
        };
        let refused = || f.cluster.count(SEND_MESSAGES_CODE) > 0;

        let (between_attempts, in_lane_wait, ()) = tokio::join!(
            send(),
            async {
                eventually("the first send holds the lane", refused).await;
                send().await
            },
            async {
                eventually("the first send holds the lane", refused).await;
                sleep(CALLER_TIMEOUT).await;
                if shutdown {
                    client.shutdown().await.unwrap();
                } else {
                    client.disconnect().await.unwrap();
                }
            }
        );

        let ended = if shutdown {
            IggyError::ClientShutdown
        } else {
            IggyError::Unauthenticated
        };
        assert_eq!(between_attempts, Err(ended.clone()), "shutdown={shutdown}");
        assert_eq!(in_lane_wait, Err(ended), "shutdown={shutdown}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_detached_replica_when_polling_should_rebind_and_continue_the_same_session() {
    for (auto_commit, strategy) in [
        (false, WirePollingStrategy::first()),
        (true, WirePollingStrategy::first()),
        (false, WirePollingStrategy::next()),
    ] {
        let fixture = Fixture::new().await;
        let fence = fixture.driver.session.fence();
        let binds = fixture.cluster.count(BIND_SESSION_CODE);
        fixture.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_CODE,
            [Answer::Refuse(IggyError::Unauthenticated)],
        );

        fixture
            .driver
            .poll(&poll_request(auto_commit, strategy), None)
            .await
            .unwrap();

        eventually("the detached replica binds the same session", || {
            fixture.cluster.count(BIND_SESSION_CODE) > binds
        })
        .await;
        assert_eq!(fixture.cluster.count(POLL_MESSAGES_CODE), 2);
        assert_eq!(fixture.driver.session.fence(), fence);
        assert_eq!(fixture.cluster.count(LOGIN_REGISTER_CODE), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_detached_replica_when_looking_up_a_route_should_try_another_ready_replica() {
    let fixture = Fixture::new().await;
    let fence = fixture.driver.session.fence();
    let binds = fixture.cluster.count(BIND_SESSION_CODE);
    fixture.cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [Answer::Refuse(IggyError::Unauthenticated)],
    );

    fixture
        .driver
        .poll(&poll_request(false, WirePollingStrategy::first()), None)
        .await
        .unwrap();

    eventually("the detached lookup link binds again", || {
        fixture.cluster.count(BIND_SESSION_CODE) > binds
    })
    .await;
    assert_eq!(fixture.cluster.count(POLL_MESSAGES_CODE), 1);
    assert!(fixture.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) > 1);
    assert_eq!(fixture.driver.session.fence(), fence);
    assert_eq!(fixture.cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_an_ended_session_when_a_read_reauthenticates_should_continue() {
    let fixture = Fixture::new().await;
    *fixture.cluster.session.lock().unwrap() = None;
    fixture.cluster.script(
        &endpoint(0),
        GET_STREAMS_CODE,
        [Answer::Refuse(IggyError::Unauthenticated)],
    );

    fixture
        .driver
        .send(GET_STREAMS_CODE, Bytes::new(), RequestTarget::Metadata)
        .await
        .unwrap();

    assert!(fixture.driver.session.epoch().bound);
    assert_eq!(fixture.cluster.count(LOGIN_REGISTER_CODE), 2);
    assert_eq!(fixture.cluster.count(GET_STREAMS_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_a_deleted_user_when_a_read_reauthenticates_should_fail_before_the_deadline() {
    for configured in [false, true] {
        for delayed in [false, true] {
            let cluster = FakeCluster::new(REPLICAS);
            let credentials = Credentials::UsernamePassword("iggy".to_owned(), "iggy".into());
            let auto_login = if configured {
                AutoLogin::Enabled(credentials.clone())
            } else {
                AutoLogin::Disabled
            };
            let driver = driver_after_a_lost_session(&cluster, auto_login, credentials).await;
            *cluster.reject_credentials.lock().unwrap() = true;
            if delayed {
                cluster.held_registers.lock().unwrap().insert("iggy".into());
            }
            let release = async {
                if delayed {
                    eventually("reauthentication reaches the server", || {
                        cluster.count(LOGIN_REGISTER_CODE) == 2
                    })
                    .await;
                    sleep(RETRY_BACKOFF_MAX).await;
                    cluster.held_registers.lock().unwrap().clear();
                }
            };
            let read = driver.send(GET_STREAMS_CODE, Bytes::new(), RequestTarget::Metadata);

            let (result, ()) = timeout(
                RECOVERY_TIMEOUT,
                Box::pin(async { tokio::join!(read, release) }),
            )
            .await
            .expect("a rejected sign-in must end the read before its deadline");

            assert_eq!(
                result,
                Err(IggyError::Unauthenticated),
                "configured={configured}, delayed={delayed}"
            );
            assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
            assert!(!driver.session.epoch().bound);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_rejected_token_when_a_read_reauthenticates_should_fail_before_the_deadline_and_forget_the_token()
 {
    let cluster = FakeCluster::new(REPLICAS);
    let token = Credentials::PersonalAccessToken("token".into());
    let driver = driver_after_a_lost_session(&cluster, AutoLogin::Disabled, token).await;
    for replica in 0..REPLICAS {
        cluster.script(
            &endpoint(replica),
            LOGIN_REGISTER_CODE,
            repeat_n(Answer::Evict(EvictionReason::InvalidToken), ENDLESS),
        );
    }

    let read = timeout(
        RECOVERY_TIMEOUT,
        driver.send(GET_STREAMS_CODE, Bytes::new(), RequestTarget::Metadata),
    )
    .await
    .expect("a rejected token must end the read before its deadline");

    assert_eq!(read, Err(IggyError::Unauthenticated));
    assert_eq!(cluster.count(LOGIN_REGISTER_CODE), 2);
    assert!(driver.session.sign_in_credentials().is_none());
}

#[tokio::test(start_paused = true)]
async fn given_a_raw_call_waiting_for_the_first_sign_in_when_the_server_rejects_it_should_fail_with_40_without_sending()
 {
    let cluster = FakeCluster::new(REPLICAS);
    *cluster.reject_credentials.lock().unwrap() = true;
    cluster
        .held_registers
        .lock()
        .unwrap()
        .insert("iggy".to_owned());
    let driver = OperationDriver::new(links(&cluster, &endpoint(0), policy()));
    let registering = || cluster.count(LOGIN_REGISTER_CODE) == 1;

    let (connect, read, ()) = timeout(
        RECOVERY_TIMEOUT,
        Box::pin(async {
            tokio::join!(
                driver.links.connect(),
                async {
                    eventually("the sign-in reaches the server", registering).await;
                    driver
                        .send(GET_STREAMS_CODE, Bytes::new(), RequestTarget::Metadata)
                        .await
                },
                async {
                    eventually("the sign-in reaches the server", registering).await;
                    sleep(CALLER_TIMEOUT).await;
                    cluster.held_registers.lock().unwrap().clear();
                }
            )
        }),
    )
    .await
    .expect("a rejected sign-in must end the waiting read before its deadline");

    assert_eq!(connect, Err(IggyError::InvalidCredentials));
    assert_eq!(read, Err(IggyError::Unauthenticated));
    assert_eq!(cluster.count(GET_STREAMS_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_session_with_all_links_down_when_logging_in_as_another_user_should_succeed_with_one_register()
 {
    let f = Fixture::new().await;
    let client = TcpClient::from_links(f.driver.links);
    let registers_before = f.cluster.count(LOGIN_REGISTER_CODE);
    *f.cluster.session.lock().unwrap() = None;
    for replica in 0..REPLICAS {
        f.cluster.drop_connections(&endpoint(replica));
    }
    eventually("all links dropped", || {
        client.driver.links().ready_replicas().is_empty()
    })
    .await;

    client.login_user(OTHER_USER, OTHER_PASSWORD).await.unwrap();

    assert_eq!(f.cluster.count(LOGIN_REGISTER_CODE), registers_before + 1);
    assert_eq!(client.driver.links().state(), ClientState::Authenticated);
    assert!(client.driver.session().epoch().bound);
}

/// A driver signed in with `credentials` on every replica, after the
/// server lost the session. Every replica refuses each later read of the
/// streams or the roster as unauthenticated.
async fn driver_after_a_lost_session(
    cluster: &Arc<FakeCluster>,
    auto_login: AutoLogin,
    credentials: Credentials,
) -> OperationDriver {
    let session = Arc::new(SessionOwner::new(auto_login));
    session.remember(credentials, USER_ID);
    let links = ReplicaLinks::new(cluster.dialer(), endpoint(0), policy(), session);
    links.connect().await.unwrap();
    eventually("every replica is bound", || {
        links.ready_replicas().len() == usize::from(REPLICAS)
    })
    .await;
    *cluster.session.lock().unwrap() = None;
    for replica in 0..REPLICAS {
        for code in [GET_STREAMS_CODE, GET_CLUSTER_METADATA_CODE] {
            cluster.script(
                &endpoint(replica),
                code,
                repeat_n(Answer::Refuse(IggyError::Unauthenticated), ENDLESS),
            );
        }
    }
    OperationDriver::new(links)
}

#[tokio::test(start_paused = true)]
async fn given_a_sent_mutation_when_its_reply_denies_it_as_unauthenticated_should_free_the_lane() {
    let f = Fixture::new().await;
    f.script_sends([Answer::Refuse(IggyError::Unauthenticated)]);

    let result = f.send_messages().await;

    let op = f.sends()[0].header.request;
    assert_eq!(result, Err(IggyError::Unauthenticated));
    assert_eq!(
        f.driver.abandon(op),
        Err(IggyError::OperationNotRetained(op))
    );
    f.send_messages().await.unwrap();
    assert_eq!(f.sends().len(), 2);
}

#[tokio::test(start_paused = true)]
async fn given_a_first_attempt_when_a_reply_rejects_it_with_stale_client_should_fail_at_once_and_sign_in_again()
 {
    let refused = Answer::Refuse(IggyError::StaleClient);
    let committed = Answer::CommitRejected(COMMIT, IggyError::StaleClient);
    // The call, then the replica and the request that the reply rejects.
    let cases = [
        (CREATE_STREAM_CODE, 0, CREATE_STREAM_CODE, refused.clone()),
        (CREATE_STREAM_CODE, 0, CREATE_STREAM_CODE, committed),
        (
            SEND_MESSAGES_CODE,
            PRIMARY,
            SEND_MESSAGES_CODE,
            refused.clone(),
        ),
        (
            SEND_MESSAGES_CODE,
            0,
            GET_PARTITION_EPOCH_ROUTE_CODE,
            refused.clone(),
        ),
        (GET_STREAMS_CODE, 0, GET_STREAMS_CODE, refused),
    ];
    for (code, replica, rejected, answer) in cases {
        let f = Fixture::new().await;
        let fence = f.driver.session.fence();
        let case = format!("{code} via {rejected}: {answer:?}");
        f.cluster.script(&endpoint(replica), rejected, [answer]);
        let mut events = f.driver.links.subscribe();
        while events.try_recv().is_ok() {}

        let result = f.call_to(code).await;

        assert_eq!(result, Err(IggyError::StaleClient), "{case}");
        assert_eq!(f.cluster.count(rejected), 1, "{case}");
        let sent = f.cluster.received(code);
        assert_eq!(sent.len(), usize::from(code == rejected), "{case}");
        if let Some(request) = sent.first() {
            let op = request.header.request;
            assert_eq!(
                f.driver.abandon(op),
                Err(IggyError::OperationNotRetained(op)),
                "{case}"
            );
        }
        f.next_session(fence).await;
        assert_eq!(f.cluster.count(LOGIN_REGISTER_CODE), 2, "{case}");
        // A consumer polls again only after this event.
        let published: Vec<_> = std::iter::from_fn(|| events.try_recv().ok()).collect();
        assert_eq!(published.last(), Some(&DiagnosticEvent::SignedIn), "{case}");
        f.call_to(code).await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn given_an_owed_sign_in_refused_until_deadline_when_keepalive_ticks_should_sign_in_again() {
    let f = Fixture::new().await;
    let fence = f.driver.session.fence();
    *f.cluster.session.lock().unwrap() = None;
    for replica in 0..REPLICAS {
        f.cluster.script(
            &endpoint(replica),
            LOGIN_REGISTER_CODE,
            repeat_n(Answer::Refuse(IggyError::TransientNotAccepted), ENDLESS),
        );
    }
    f.cluster.drop_connections(&endpoint(0));
    eventually("slot 0 starts the owed sign-in", || {
        f.driver.session.fence() > fence && f.cluster.count(LOGIN_REGISTER_CODE) >= 2
    })
    .await;
    // Wait past the sign-in deadline so the slot gives up while keeping its link up.
    sleep(OPERATION_TIMEOUT + Duration::from_secs(5)).await;
    assert!(!f.driver.session.epoch().bound);
    assert!(f.driver.session.epoch().sign_in_owed);

    for replica in 0..REPLICAS {
        f.cluster.unscript(&endpoint(replica), LOGIN_REGISTER_CODE);
    }
    let registers_before = f.cluster.count(LOGIN_REGISTER_CODE);
    f.driver.links.keepalive().await.unwrap();

    assert!(f.cluster.count(LOGIN_REGISTER_CODE) > registers_before);
    assert!(f.driver.session.epoch().bound);
    f.driver
        .send(GET_STREAMS_CODE, Bytes::new(), RequestTarget::Metadata)
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_an_owed_sign_in_on_a_dead_replica_when_keepalive_ticks_should_sign_in_on_a_healthy_replica()
 {
    let f = Fixture::new().await;
    let fence = f.driver.session.fence();
    *f.cluster.session.lock().unwrap() = None;
    f.cluster
        .hang_up_on_register
        .lock()
        .unwrap()
        .insert(endpoint(2));
    f.cluster.drop_connections(&endpoint(2));
    eventually("slot 2 starts the owed sign-in and loses its link", || {
        f.driver.session.fence() > fence && f.cluster.count(LOGIN_REGISTER_CODE) >= 2
    })
    .await;
    f.cluster.down.lock().unwrap().insert(endpoint(2));
    sleep(Duration::from_secs(5)).await;
    assert!(!f.driver.session.epoch().bound);
    assert!(f.driver.session.epoch().sign_in_owed);

    f.driver.links.keepalive().await.unwrap();

    assert!(f.driver.session.epoch().bound);
    f.driver
        .send(GET_STREAMS_CODE, Bytes::new(), RequestTarget::Metadata)
        .await
        .unwrap();
}
