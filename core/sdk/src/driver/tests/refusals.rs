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

/// The shard watchdog can refuse a read after the read stored the offset,
/// so a committing poll treats every refusal outside the deny list of a
/// committing fetch as an unknown outcome.
#[tokio::test(start_paused = true)]
async fn given_a_refusal_that_can_follow_the_read_when_the_poll_commits_should_block_its_partition_until_abandoned()
 {
    for code in [POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE] {
        for refusal in [IggyError::ShardCommunicationError, IggyError::StaleClient] {
            for auto_commit in [true, false] {
                let f = Fixture::new().await;
                let fence = f.driver.session.fence();
                let case = format!("{code} auto_commit={auto_commit}: {refusal}");
                f.cluster
                    .script(&endpoint(PRIMARY), code, [Answer::Refuse(refusal.clone())]);
                let request = poll_request(auto_commit, WirePollingStrategy::next());
                let options =
                    (code == POLL_MESSAGES_DEFERRED_CODE).then(DeferredPollOptions::default);

                let result = f.driver.poll_with_options(&request, None, options).await;

                let op = f.cluster.received(code)[0].header.request;
                if refusal == IggyError::StaleClient {
                    f.next_session(fence).await;
                }
                if auto_commit {
                    assert_eq!(result, Err(IggyError::FetchProgressUncertain(op)), "{case}");
                    let blocked = Err(IggyError::PartitionLaneBlocked(PARTITION_ID, op));
                    assert_eq!(
                        f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await,
                        blocked,
                        "{case}"
                    );
                    assert_eq!(
                        f.driver.poll_with_options(&request, None, options).await,
                        blocked,
                        "{case}"
                    );
                    f.driver.abandon(op).unwrap();
                } else {
                    assert_eq!(result, Err(refusal.clone()), "{case}");
                    assert_eq!(
                        f.driver.abandon(op),
                        Err(IggyError::OperationNotRetained(op)),
                        "{case}"
                    );
                }
                f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
                    .await
                    .unwrap();
                f.driver
                    .poll_with_options(&request, None, options)
                    .await
                    .unwrap();
                assert_eq!(f.cluster.count(code), 2, "{case}");
            }
        }
    }
}

/// The server refuses a first message larger than `max_bytes`, a read that needs a new
/// offset key above the limit, and a read of tiered data that the object store refused or
/// of damaged data, before it stores the offset, so each refusal proves the outcome of a
/// committing poll.
#[tokio::test(start_paused = true)]
async fn given_a_refusal_before_the_store_when_a_committing_poll_is_refused_should_return_it_and_leave_its_partition_open()
 {
    for refusal in [
        IggyError::InvalidSizeBytes,
        IggyError::TooManyConsumerOffsets,
        IggyError::TieredReadFailed,
        IggyError::CannotReadMessage,
    ] {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [Answer::Refuse(refusal.clone())],
        );
        let request = poll_request(true, WirePollingStrategy::next());
        let options = Some(DeferredPollOptions::default());

        let result = f.driver.poll_with_options(&request, None, options).await;

        assert_eq!(result, Err(refusal.clone()));
        let op = f.cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0]
            .header
            .request;
        assert_eq!(
            f.driver.abandon(op),
            Err(IggyError::OperationNotRetained(op)),
            "{refusal}"
        );
        f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
            .await
            .unwrap();
        f.driver
            .poll_with_options(&request, None, options)
            .await
            .unwrap();
    }
}

/// The server returns a first record above `max_bytes` alone in the reply of a poll, so it
/// refuses a poll with `InvalidSizeBytes` only for a byte limit it cannot serve, before it
/// stores anything. The refusal comes back from one read and leaves no block.
#[tokio::test(start_paused = true)]
async fn given_a_byte_limit_refusal_when_polled_should_return_it_from_one_read_without_a_block() {
    for commit in [CommitPolicy::Manual, CommitPolicy::OnRead] {
        for strategy in [
            PollingStrategy::offset(COMMIT),
            PollingStrategy::timestamp(COMMIT.into()),
            PollingStrategy::first(),
            PollingStrategy::next(),
            PollingStrategy::last(),
        ] {
            let case = format!("{commit:?} {strategy}");
            let f = Fixture::new().await;
            f.cluster.script(
                &endpoint(PRIMARY),
                POLL_MESSAGES_DEFERRED_CODE,
                [Answer::Refuse(IggyError::InvalidSizeBytes)],
            );
            let client = TcpClient::from_links(f.driver.links);
            let options = PollOptions {
                commit,
                ..PollOptions::default()
            };

            let polled = client
                .poll_messages(
                    &f.stream_id,
                    &f.topic_id,
                    PARTITION_ID,
                    &Consumer::default(),
                    &strategy,
                    options,
                )
                .await;

            assert_eq!(polled.map(drop), Err(IggyError::InvalidSizeBytes), "{case}");
            let reads = f.cluster.received(POLL_MESSAGES_DEFERRED_CODE);
            let [read] = reads.as_slice() else {
                panic!("{case}: one read, got {}", reads.len());
            };
            let request = DeferredPollMessagesRequest::decode_from(&read.body).unwrap();
            assert_eq!(
                (request.poll.count, request.max_bytes),
                (options.count, options.max_bytes),
                "{case}"
            );
            let op = read.header.request;
            assert_eq!(
                client.driver.abandon(op),
                Err(IggyError::OperationNotRetained(op)),
                "{case}"
            );
        }
    }
}

/// A partition that cannot serve a poll answers empty with a zero context, and the server
/// refuses that context as a fence with `HistoryUnavailable`. A loop that reads on with the
/// continuation repeats its start under the context of the route instead.
#[tokio::test(start_paused = true)]
async fn given_a_fail_fast_empty_reply_when_polling_its_continuation_should_send_the_route_context()
{
    const OFFSET: u64 = 3;
    let f = Fixture::new().await;
    let fail_fast = PollMessagesResponseHeader {
        partition_id: PARTITION_ID,
        current_offset: 0,
        messages_count: 0,
        context: PartitionContext::default(),
    }
    .to_bytes()
    .to_vec();
    f.cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [Answer::Body(fail_fast.clone()), Answer::Body(fail_fast)],
    );
    let client = TcpClient::from_links(f.driver.links);
    let start = PollingStrategy::offset(OFFSET);

    let mut strategy = start;
    for _ in 0..2 {
        strategy = client
            .poll_messages(
                &f.stream_id,
                &f.topic_id,
                PARTITION_ID,
                &Consumer::default(),
                &strategy,
                PollOptions::default(),
            )
            .await
            .unwrap()
            .continuation();
    }

    assert_eq!(strategy, start);
    let reads = f.cluster.received(POLL_MESSAGES_DEFERRED_CODE);
    assert_eq!(reads.len(), 2);
    for read in &reads {
        let request = DeferredPollMessagesRequest::decode_from(&read.body).unwrap();
        assert_eq!(request.poll.strategy, WirePollingStrategy::offset(OFFSET));
        assert_eq!(stamped_context(read), ROUTE.context());
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_lost_link_when_the_retry_of_a_sent_mutation_is_refused_with_stale_client_should_end_uncertain_and_sign_in_again()
 {
    let f = Fixture::new().await;
    let fence = f.driver.session.fence();
    f.script_sends([Answer::HangUp, Answer::Refuse(IggyError::StaleClient)]);

    let result = f.send_messages().await;

    let sends = f.sends();
    let op = sends[0].header.request;
    assert_eq!(result, Err(IggyError::OperationUncertain(op)));
    assert_eq!(ops(&sends), [op; 2]);
    f.next_session(fence).await;
    assert_eq!(f.cluster.count(LOGIN_REGISTER_CODE), 2);
    assert_eq!(
        f.driver.abandon(op),
        Err(IggyError::OperationNotRetained(op))
    );
    f.send_messages().await.unwrap();
}

/// An admin deletes or deactivates the user while the reply of its
/// mutation is lost. However the client learns that the session ended, the
/// call ends uncertain and never with a final error. The sign-in after it
/// fails, and the operation is not retained.
#[tokio::test(start_paused = true)]
async fn given_a_lost_reply_when_a_revocation_ends_the_session_should_end_uncertain_without_retaining_it()
 {
    // The answers to the mutation, and whether the session already ended
    // when its link binds again.
    let endings = [
        // The retry on a new link is refused with status 30.
        (
            vec![Answer::HangUp, Answer::Refuse(IggyError::StaleClient)],
            false,
        ),
        // The new link cannot bind, so no retry leaves the client.
        (vec![Answer::HangUp], true),
        // The retry on the same link is evicted, and the link cannot bind.
        (
            vec![
                Answer::Refuse(IggyError::TransientNotCommitted),
                Answer::Evict(EvictionReason::NoSession),
            ],
            true,
        ),
    ];
    // The sign-in of a deleted user, then of a deactivated one.
    let refusals = [
        EvictionReason::InvalidCredentials,
        EvictionReason::UserInactive,
    ];
    for (code, replica) in [(SEND_MESSAGES_CODE, PRIMARY), (CREATE_STREAM_CODE, 0)] {
        for (answers, ended) in &endings {
            for refusal in refusals {
                let f = Fixture::new().await;
                let fence = f.driver.session.fence();
                let case = format!("{code} {answers:?} {refusal:?}");
                for node in 0..REPLICAS {
                    f.cluster.script(
                        &endpoint(node),
                        LOGIN_REGISTER_CODE,
                        repeat_n(Answer::Evict(refusal), ENDLESS),
                    );
                }
                if *ended {
                    *f.cluster.session.lock().unwrap() = None;
                }
                f.cluster.script(&endpoint(replica), code, answers.clone());

                let result = f.call_to(code).await;

                let sent = f.cluster.received(code);
                let op = sent[0].header.request;
                assert_eq!(result, Err(IggyError::OperationUncertain(op)), "{case}");
                assert_eq!(sent.len(), answers.len(), "{case}");
                eventually("the sign-in after the session ended fails", || {
                    f.driver.session.fence() > fence && f.cluster.count(LOGIN_REGISTER_CODE) > 1
                })
                .await;
                assert!(!f.driver.session.epoch().bound, "{case}");
                assert_eq!(
                    f.driver.abandon(op),
                    Err(IggyError::OperationNotRetained(op)),
                    "{case}"
                );
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_mutation_when_its_replay_commits_a_stale_client_rejection_should_keep_that_outcome_and_sign_in_again()
 {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(0),
        CREATE_STREAM_CODE,
        [
            Answer::Refuse(IggyError::TransientNotCommitted),
            Answer::Refuse(IggyError::RequestTooOld),
            Answer::CommitRejected(COMMIT, IggyError::StaleClient),
        ],
    );
    let failed = f.call(CREATE_STREAM_CODE, RequestTarget::Metadata).await;
    let op = f.cluster.received(CREATE_STREAM_CODE)[0].header.request;
    assert_eq!(failed, Err(IggyError::OperationUncertain(op)));
    let fence = f.driver.session.fence();

    let resolved = f
        .driver
        .resolve(op, Instant::now() + OPERATION_TIMEOUT)
        .await;

    assert_eq!(resolved, Err(IggyError::StaleClient));
    f.next_session(fence).await;
    assert_eq!(f.cluster.count(LOGIN_REGISTER_CODE), 2);
    let deadline = Instant::now() + OPERATION_TIMEOUT;
    assert_eq!(
        f.driver.resolve(op, deadline).await,
        Err(IggyError::StaleClient)
    );
    assert_eq!(f.cluster.count(CREATE_STREAM_CODE), 3);
    f.call(CREATE_STREAM_CODE, RequestTarget::Metadata)
        .await
        .unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_a_stale_client_eviction_when_a_send_or_its_lookup_loses_the_link_should_bind_the_same_session_again()
 {
    for (replica, code) in [
        (PRIMARY, SEND_MESSAGES_CODE),
        (0, GET_PARTITION_EPOCH_ROUTE_CODE),
    ] {
        let f = Fixture::new().await;
        let fence = f.driver.session.fence();
        let binds = f.cluster.count(BIND_SESSION_CODE);
        f.cluster.script(
            &endpoint(replica),
            code,
            [Answer::Evict(EvictionReason::StaleClient)],
        );

        f.send_messages().await.unwrap();

        eventually("the evicted link binds the session again", || {
            f.cluster.count(BIND_SESSION_CODE) > binds
        })
        .await;
        let sends = f.sends();
        assert!(
            ops(&sends).iter().all(|op| *op == sends[0].header.request),
            "{code}"
        );
        assert_eq!(f.driver.session.fence(), fence, "{code}");
        assert_eq!(f.cluster.count(LOGIN_REGISTER_CODE), 1, "{code}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_no_credentials_when_a_reply_rejects_the_session_with_stale_client_should_stay_unbound()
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
    let fence = f.driver.session.fence();
    f.cluster.script(
        &endpoint(0),
        CREATE_STREAM_CODE,
        [Answer::Refuse(IggyError::StaleClient)],
    );

    let result = f.call(CREATE_STREAM_CODE, RequestTarget::Metadata).await;

    assert_eq!(result, Err(IggyError::StaleClient));
    eventually("the client drops the session", || {
        f.driver.session.fence() > fence
    })
    .await;
    sleep(TEST_BUDGET).await;
    assert!(!f.driver.session.epoch().bound);
    assert_eq!(f.cluster.count(LOGIN_REGISTER_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_an_evicted_poll_when_it_moves_its_consumer_should_end_uncertain_without_a_replay() {
    for (auto_commit, strategy, progress) in [
        (true, WirePollingStrategy::first(), true),
        (false, WirePollingStrategy::next(), true),
        (false, WirePollingStrategy::first(), false),
    ] {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_CODE,
            [Answer::Evict(EvictionReason::NoSession)],
        );

        let result = f
            .driver
            .poll(&poll_request(auto_commit, strategy), None)
            .await;

        let polls = f.cluster.received(POLL_MESSAGES_CODE);
        let op = polls[0].header.request;
        if progress {
            let uncertain = if auto_commit {
                IggyError::FetchProgressUncertain(op)
            } else {
                IggyError::TransientNotCommitted
            };
            assert_eq!(result, Err(uncertain));
            assert_eq!(polls.len(), 1);
        } else {
            assert!(result.is_ok(), "{result:?}");
            assert_eq!(polls.len(), 2);
        }
        let abandoned = if auto_commit {
            Ok(())
        } else {
            Err(IggyError::OperationNotRetained(op))
        };
        assert_eq!(f.driver.abandon(op), abandoned);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_lease_wait_and_shorter_caller_deadline_when_polling_should_keep_a_valid_remaining_budget()
 {
    const LEASE_DELAY: Duration = Duration::from_millis(250);
    for budget in [Duration::from_secs(2), Duration::from_millis(500)] {
        let fixture = Fixture::new().await;
        let lease = fixture
            .driver
            .deferred_requests
            .acquire_many(u32::try_from(MAX_DEFERRED_REQUESTS).unwrap())
            .await
            .unwrap();
        let options = DeferredPollOptions {
            max_wait: Duration::from_secs(5).into(),
            request_timeout: Duration::from_secs(8).into(),
            ..DeferredPollOptions::default()
        };
        let poll = poll_request(true, WirePollingStrategy::next());
        let deadline = Instant::now() + budget;
        let (result, ()) = tokio::join!(
            with_deadline(
                deadline,
                fixture.driver.poll_with_options(&poll, None, Some(options))
            ),
            async {
                sleep(LEASE_DELAY).await;
                drop(lease);
            }
        );
        result.unwrap();
        let polls = fixture.cluster.received(POLL_MESSAGES_DEFERRED_CODE);
        assert_eq!(polls.len(), 1);
        let request = DeferredPollMessagesRequest::decode_from(&polls[0].body).unwrap();
        assert!(request.request_timeout_us <= micros(budget.checked_sub(LEASE_DELAY).unwrap()));
        assert!(request.request_timeout_us > 0);
        if request.request_timeout_us <= MIN_DEFERRED_POLL_REPLY_MARGIN_US {
            assert_eq!(
                request.wait_us, 0,
                "a short remaining budget permits only an immediate poll"
            );
        } else {
            assert!(request.wait_us > 0);
            assert!(
                request.wait_us + MIN_DEFERRED_POLL_REPLY_MARGIN_US <= request.request_timeout_us
            );
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_deferred_routing_and_refusal_delays_when_retrying_should_shrink_each_wire_budget() {
    const WAIT: Duration = Duration::from_secs(5);
    const REQUEST_TIMEOUT: Duration = Duration::from_secs(8);
    const ROUTE_DELAY: Duration = Duration::from_millis(500);
    const REFUSAL_DELAY: Duration = Duration::from_secs(1);
    for (code, refusal) in [
        (POLL_MESSAGES_DEFERRED_CODE, IggyError::TransientNotAccepted),
        (POLL_MESSAGES_DEFERRED_CODE, IggyError::NotPrimary),
        (
            POLL_MESSAGES_DEFERRED_CODE,
            IggyError::DeferredPollCapacityExceeded,
        ),
        (FETCH_MESSAGES_CODE, IggyError::TransientNotAccepted),
        (FETCH_MESSAGES_CODE, IggyError::DeferredPollCapacityExceeded),
    ] {
        let fixture = Fixture::new().await;
        let options = DeferredPollOptions {
            max_wait: WAIT.into(),
            request_timeout: REQUEST_TIMEOUT.into(),
            ..DeferredPollOptions::default()
        };
        let poll = poll_request(true, WirePollingStrategy::next());
        let fetch_request = FetchMessagesRequest {
            wait_us: options.max_wait.as_micros(),
            request_timeout_us: options.request_timeout.as_micros(),
            ..fetch([PARTITION_ID], poll.auto_commit, &poll.strategy)
        };
        fixture.cluster.hold(GET_PARTITION_EPOCH_ROUTE_CODE);
        fixture.cluster.hold(code);
        script_refusal_then_success(&fixture, code, refusal);
        let (result, ()) = tokio::join!(
            async {
                match code {
                    POLL_MESSAGES_DEFERRED_CODE => {
                        fixture
                            .driver
                            .poll_with_options(&poll, None, Some(options))
                            .await
                    }
                    _ => fixture.driver.fetch_messages(&fetch_request).await,
                }
            },
            async {
                eventually("initial deferred route is held", || {
                    fixture.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) == 1
                })
                .await;
                sleep(ROUTE_DELAY).await;
                fixture.cluster.release(GET_PARTITION_EPOCH_ROUTE_CODE);
                eventually("initial deferred refusal is held", || {
                    fixture.cluster.count(code) == 1
                })
                .await;
                sleep(REFUSAL_DELAY).await;
                fixture.cluster.release(code);
            }
        );
        let attempts = fixture.cluster.received(code);
        assert!(
            result.is_ok(),
            "code={code}, result={result:?}, attempts={}",
            attempts.len()
        );
        assert_eq!(attempts.len(), 2);
        assert_eq!(
            bytemuck::bytes_of(&attempts[0].header),
            bytemuck::bytes_of(&attempts[1].header),
            "only the deferred budget changes on a refused attempt"
        );
        let budgets = attempt_budgets(&attempts, code, &poll, options, &fetch_request);
        assert!(budgets[0].0 <= micros(WAIT.checked_sub(ROUTE_DELAY).unwrap()));
        assert!(budgets[0].1 <= micros(REQUEST_TIMEOUT.checked_sub(ROUTE_DELAY).unwrap()));
        assert!(budgets[1].0 < budgets[0].0);
        assert!(
            budgets[1].1
                <= micros(
                    REQUEST_TIMEOUT
                        .checked_sub(ROUTE_DELAY)
                        .unwrap()
                        .checked_sub(REFUSAL_DELAY)
                        .unwrap()
                )
        );
        assert!(budgets.iter().all(|(wait_us, timeout_us)| {
            *wait_us > 0 && *timeout_us >= *wait_us + MIN_DEFERRED_POLL_REPLY_MARGIN_US
        }));
    }
}

/// Scripts `refusal` and then a success as the answers of the primary to `code`. After a
/// `NotPrimary`, the route lookup also finds the next view.
fn script_refusal_then_success(fixture: &Fixture, code: u32, refusal: IggyError) {
    if refusal == IggyError::NotPrimary {
        fixture.cluster.script(
            &endpoint(PRIMARY),
            GET_PARTITION_EPOCH_ROUTE_CODE,
            [route_body(PartitionEpochRouteResponse {
                view: ROUTE.view + 1,
                ..ROUTE
            })],
        );
    }
    fixture.cluster.script(
        &endpoint(PRIMARY),
        code,
        [
            Answer::Refuse(refusal),
            if code == FETCH_MESSAGES_CODE {
                fetched_body(&[])
            } else {
                Answer::Body(Vec::new())
            },
        ],
    );
}

/// The wait and the request timeout of each attempt. Checks that nothing else in an attempt
/// differs from `poll` or `fetch_request`.
fn attempt_budgets(
    attempts: &[Received],
    code: u32,
    poll: &PollMessagesRequest,
    options: DeferredPollOptions,
    fetch_request: &FetchMessagesRequest,
) -> Vec<(u64, u64)> {
    attempts
        .iter()
        .map(|attempt| {
            if code == POLL_MESSAGES_DEFERRED_CODE {
                let request = DeferredPollMessagesRequest::decode_from(&attempt.body).unwrap();
                assert_eq!(&request.poll, poll);
                assert_eq!(request.min_count, options.min_count);
                assert_eq!(request.max_bytes, options.max_bytes);
                (request.wait_us, request.request_timeout_us)
            } else {
                let request = FetchMessagesRequest::decode_from(&attempt.body).unwrap();
                let fenced = FetchMessagesTarget {
                    incarnation: ROUTE.incarnation,
                    ..fetch_request.targets[0].clone()
                };
                assert_eq!(request.targets, [fenced]);
                (request.wait_us, request.request_timeout_us)
            }
        })
        .collect()
}

#[tokio::test(start_paused = true)]
async fn given_capacity_refusals_when_polling_should_back_off_without_refreshing_the_route() {
    for auto_commit in [false, true] {
        let fixture = Fixture::new().await;
        fixture.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [
                Answer::Refuse(IggyError::DeferredPollCapacityExceeded),
                Answer::Refuse(IggyError::DeferredPollCapacityExceeded),
                Answer::Body(Vec::new()),
            ],
        );
        let request = poll_request(auto_commit, WirePollingStrategy::first());
        let started = Instant::now();

        fixture
            .driver
            .poll_with_options(&request, None, Some(DeferredPollOptions::default()))
            .await
            .unwrap();

        assert!(
            started.elapsed() > Duration::ZERO,
            "capacity refusals back off"
        );
        assert_eq!(fixture.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 1);
        let polls = fixture.cluster.received(POLL_MESSAGES_DEFERRED_CODE);
        assert_eq!(polls.len(), 3);
        assert!(polls.iter().all(|poll| {
            poll.endpoint == endpoint(PRIMARY) && poll.header.request == polls[0].header.request
        }));
    }
}

#[tokio::test(start_paused = true)]
async fn given_many_quiet_polls_when_a_client_is_shared_should_admit_another_consumer() {
    const QUIET_POLLS: usize = 16;
    let fixture = Fixture::new().await;
    fixture.cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        repeat_n(Answer::Silence, QUIET_POLLS + 1),
    );
    let request = poll_request(false, WirePollingStrategy::first());
    let mut polls: FuturesUnordered<_> = (0..=QUIET_POLLS)
        .map(|_| {
            fixture
                .driver
                .poll_with_options(&request, None, Some(DeferredPollOptions::default()))
        })
        .collect();

    tokio::select! {
        reply = polls.next() => panic!("a poll ended before every consumer was admitted: {reply:?}"),
        () = eventually("all consumers reach the primary", || {
            fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == QUIET_POLLS + 1
        }) => {}
    }
    tokio::select! {
        sent = fixture.send_messages() => { sent.unwrap(); }
        reply = polls.next() => panic!("a parked poll blocked the send: {reply:?}"),
    }
    drop(polls);
    assert_eq!(
        fixture.driver.deferred_requests.available_permits(),
        MAX_DEFERRED_REQUESTS,
        "abandoned consumers release their leases"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_slow_poll_when_a_send_shares_the_link_should_not_wait_for_the_poll() {
    for (auto_commit, strategy) in [
        (false, WirePollingStrategy::first()),
        (true, WirePollingStrategy::first()),
        (false, WirePollingStrategy::next()),
    ] {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [Answer::Silence],
        );
        let request = poll_request(auto_commit, strategy);
        let poll = f
            .driver
            .poll_with_options(&request, None, Some(DeferredPollOptions::default()));
        tokio::pin!(poll);
        tokio::select! {
            result = &mut poll => panic!("the poll ended before its reply: {result:?}"),
            () = eventually("the poll waits at the primary", || f.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1) => {}
        }
        let sent = tokio::select! {
            sent = f.send_messages() => sent,
            polled = &mut poll => panic!("the poll ended first: {polled:?}"),
        };
        sent.unwrap();
        assert_eq!(endpoints(&f.sends()), [endpoint(PRIMARY)]);
    }
}
