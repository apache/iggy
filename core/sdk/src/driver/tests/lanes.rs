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

#[tokio::test(start_paused = true)]
async fn given_a_progress_read_when_retrying_before_freeze_should_keep_its_turn() {
    let f = Fixture::new().await;
    for code in [GET_CONSUMER_OFFSET_CODE, POLL_MESSAGES_CODE] {
        let deadline = Instant::now() + TEST_BUDGET;
        let mut read = Call::new(code, Bytes::new(), f.partition(None), deadline);
        read.progress_poll = code == POLL_MESSAGES_CODE;
        let context = ROUTE.context();
        read.ticket = f.driver.ticket(&mut read, &context).await.ok();
        assert!(read.ticket.is_some());
        let mut store = Call::new(
            STORE_CONSUMER_OFFSET_CODE,
            Bytes::new(),
            f.partition(None),
            deadline,
        );
        let mut waiting = Box::pin(f.driver.ticket(&mut store, &context));
        assert!(futures::poll!(&mut waiting).is_pending());
        let mut retry = Box::pin(f.driver.ticket(&mut read, &context));
        assert!(
            futures::poll!(&mut retry).is_ready(),
            "lost turn for {code}"
        );
        assert!(waiting.await.is_ok());
    }
}

#[tokio::test(start_paused = true)]
async fn given_first_polls_and_positions_when_sent_should_stamp_owner_0_or_the_poll_reply_owner() {
    let f = Fixture::new().await;
    let polled = PartitionContext {
        owner_generation: 42,
        metadata_op: 15,
        ..ROUTE.context()
    };

    f.driver
        .poll(&poll_request(false, WirePollingStrategy::first()), None)
        .await
        .unwrap();
    f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(Some(polled)))
        .await
        .unwrap();

    let polls = f.cluster.received(POLL_MESSAGES_CODE);
    let stores = f.cluster.received(STORE_CONSUMER_OFFSET_CODE);
    assert_eq!(ROUTE.context().owner_generation, 0);
    assert_eq!(stamped_context(&polls[0]), ROUTE.context());
    assert_eq!(stamped_context(&stores[0]), polled);
}

#[tokio::test(start_paused = true)]
async fn given_a_retained_op_when_resolved_after_commit_should_return_ok_and_free_the_lane() {
    let f = Fixture::new().await;
    let op = f.uncertain_send().await;

    f.driver
        .resolve(op, Instant::now() + OPERATION_TIMEOUT)
        .await
        .unwrap();
    f.send_messages().await.unwrap();

    let sends = f.sends();
    assert_eq!(ops(&sends[..3]), [op; 3]);
    assert_eq!(sends[2].body, PAYLOAD);
    assert_ne!(sends[3].header.request, op);
    let deadline = Instant::now() + OPERATION_TIMEOUT;
    assert_eq!(f.driver.resolve(op, deadline).await, Ok(()));
    let never_uncertain = sends[3].header.request;
    assert_eq!(
        f.driver.resolve(never_uncertain, deadline).await,
        Err(IggyError::OperationNotRetained(never_uncertain))
    );
    assert_eq!(f.sends().len(), 4);
}

#[tokio::test(start_paused = true)]
async fn given_a_full_mutation_budget_when_resolving_should_reuse_the_retained_reservation() {
    let mut fixture = Fixture::new().await;
    let session = Arc::new(SessionOwner::with_pending_operations(
        AutoLogin::Enabled(Credentials::UsernamePassword(
            "iggy".to_owned(),
            SecretString::from("iggy"),
        )),
        PendingOperationsConfig {
            max_operations: NonZeroUsize::MIN,
            max_bytes: NonZeroUsize::new(iggy_binary_protocol::HEADER_SIZE + PAYLOAD.len())
                .unwrap(),
        },
    ));
    fixture.driver = OperationDriver::new(ReplicaLinks::new(
        fixture.cluster.dialer(),
        endpoint(0),
        policy(),
        session,
    ));
    fixture.driver.links.connect().await.unwrap();
    let operation = fixture.uncertain_send().await;

    fixture
        .driver
        .resolve(operation, Instant::now() + OPERATION_TIMEOUT)
        .await
        .unwrap();
    fixture.send_messages().await.unwrap();

    let sends = fixture.sends();
    assert_eq!(ops(&sends[..3]), [operation; 3]);
    assert_eq!(sends[2].body, PAYLOAD);
    assert_ne!(sends[3].header.request, operation);
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_store_when_a_committed_rejection_replays_should_return_it_and_free_the_lane()
 {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [
            Answer::Refuse(IggyError::TransientNotCommitted),
            Answer::Refuse(IggyError::RequestTooOld),
            Answer::CommitRejected(COMMIT, IggyError::InvalidOffset(0)),
        ],
    );
    let failed = f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await;
    let op = f.cluster.received(STORE_CONSUMER_OFFSET_CODE)[0]
        .header
        .request;
    assert_eq!(failed, Err(IggyError::OperationUncertain(op)));

    for _ in 0..2 {
        let resolved = f
            .driver
            .resolve(op, Instant::now() + OPERATION_TIMEOUT)
            .await;
        assert_eq!(resolved, Err(IggyError::InvalidOffset(0)));
    }

    assert_eq!(
        f.driver.abandon(op),
        Err(IggyError::OperationNotRetained(op))
    );
    f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
        .await
        .unwrap();
    let stores = f.cluster.received(STORE_CONSUMER_OFFSET_CODE);
    assert_eq!(stores.len(), 4);
    assert_eq!(ops(&stores[..3]), [op; 3]);
    assert_ne!(stores[3].header.request, op);
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_send_when_an_unproved_reply_arrives_should_keep_its_lane() {
    for answer in [
        Answer::Refuse(IggyError::Unauthorized),
        Answer::Body(Vec::new()),
    ] {
        let f = Fixture::new().await;
        let op = f.uncertain_send().await;
        f.script_sends(repeat_n(answer, ENDLESS));

        let resolved = f.driver.resolve(op, Instant::now() + CALLER_TIMEOUT).await;

        assert_eq!(resolved, Err(IggyError::OperationUncertain(op)));
        assert_eq!(f.send_messages().await, Err(IggyError::LaneBlocked(op)));
    }
}

#[tokio::test(start_paused = true)]
async fn given_uncertain_poll_progress_when_a_reply_is_lost_should_end_without_replay() {
    for code in [POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE] {
        for (auto_commit, strategy, progress) in [
            (true, WirePollingStrategy::first(), true),
            (false, WirePollingStrategy::next(), true),
            (false, WirePollingStrategy::first(), false),
        ] {
            for (failure, uncertain) in [
                (Answer::Refuse(IggyError::TransientNotCommitted), true),
                (Answer::HangUp, true),
                (Answer::Refuse(IggyError::TransientNotAccepted), false),
            ] {
                let f = Fixture::new().await;
                f.cluster.script(
                    &endpoint(PRIMARY),
                    code,
                    [failure, Answer::Body(Vec::new())],
                );
                let request = poll_request(auto_commit, strategy.clone());
                let options =
                    (code == POLL_MESSAGES_DEFERRED_CODE).then(DeferredPollOptions::default);
                let result = f.driver.poll_with_options(&request, None, options).await;
                let polls = f.cluster.received(code);
                if progress && uncertain {
                    assert_eq!(polls.len(), 1, "uncertain progress must not be replayed");
                    let operation_id = polls[0].header.request;
                    if auto_commit {
                        assert_eq!(result, Err(IggyError::FetchProgressUncertain(operation_id)));
                        let blocked =
                            Err(IggyError::PartitionLaneBlocked(PARTITION_ID, operation_id));
                        assert_eq!(
                            f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await,
                            blocked
                        );
                        assert_eq!(
                            f.driver.poll_with_options(&request, None, options).await,
                            blocked
                        );
                        assert_eq!(f.cluster.count(code), 1);
                        f.driver.abandon(operation_id).unwrap();
                    } else {
                        assert_eq!(result, Err(IggyError::TransientNotCommitted));
                        assert_eq!(
                            f.driver.abandon(operation_id),
                            Err(IggyError::OperationNotRetained(operation_id))
                        );
                    }
                    f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
                        .await
                        .unwrap();
                } else {
                    assert_eq!(result, Ok(Bytes::new()));
                    assert_eq!(polls.len(), 2, "pure reads and unaccepted polls may retry");
                }
            }
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_progress_poll_when_cancelled_should_release_the_barrier_without_retention() {
    for code in [
        GET_CONSUMER_OFFSET_CODE,
        STORE_CONSUMER_OFFSET_CODE,
        DELETE_CONSUMER_OFFSET_CODE,
    ] {
        let f = Fixture::new().await;
        f.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [Answer::Silence],
        );
        let request = poll_request(false, WirePollingStrategy::next());
        let poll = f
            .driver
            .poll_with_options(&request, None, Some(DeferredPollOptions::default()));
        let offset = f.call(code, f.partition(None));
        tokio::pin!(offset);
        let expired = timeout(CALLER_TIMEOUT, Box::pin(async {
            tokio::pin!(poll);
            tokio::select! {
                _ = &mut poll => panic!("the unanswered poll returned"),
                () = eventually("the progress poll arrived", || f.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1) => {}
            }
            assert!(futures::poll!(&mut offset).is_pending());
            tokio::select! {
                _ = &mut poll => panic!("the unanswered poll returned"),
                _ = &mut offset => panic!("the offset request bypassed the progress barrier"),
                sent = f.send_messages() => { sent.unwrap(); }
            }
            tokio::select! {
                _ = &mut poll => panic!("the unanswered poll returned"),
                _ = &mut offset => panic!("the offset request bypassed the progress barrier"),
            }
        }))
        .await;
        assert!(expired.is_err());
        assert_eq!(
            f.cluster.count(SEND_MESSAGES_CODE),
            1,
            "an offset request waiting behind a poll must leave sends unblocked"
        );
        assert_eq!(f.cluster.count(code), 0);
        let poll_id = f.cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0]
            .header
            .request;
        assert_eq!(
            f.driver.abandon(poll_id),
            Err(IggyError::OperationNotRetained(poll_id))
        );
        offset.await.unwrap();
        assert_eq!(f.cluster.count(code), 1);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_poll_when_dropped_after_the_send_should_block_its_partition_until_abandoned()
 {
    for poll_code in [POLL_MESSAGES_CODE, POLL_MESSAGES_DEFERRED_CODE] {
        for code in [
            GET_CONSUMER_OFFSET_CODE,
            STORE_CONSUMER_OFFSET_CODE,
            DELETE_CONSUMER_OFFSET_CODE,
        ] {
            let f = Fixture::new().await;
            let case = format!("{poll_code} then {code}");
            f.cluster
                .script(&endpoint(PRIMARY), poll_code, [Answer::Silence]);
            let mut poll = Box::pin(f.call_to(poll_code));
            let mut offset = Box::pin(f.call(code, f.partition(None)));
            tokio::select! {
                polled = &mut poll => panic!("the unanswered poll returned: {polled:?}"),
                () = eventually("the committing poll arrived", || f.cluster.count(poll_code) == 1) => {}
            }
            assert!(futures::poll!(&mut offset).is_pending(), "{case}");
            tokio::select! {
                polled = &mut poll => panic!("the unanswered poll returned: {polled:?}"),
                _ = &mut offset => panic!("the offset request bypassed the progress barrier"),
                sent = f.send_messages() => { sent.unwrap(); }
            }

            drop(poll);

            let op = f.cluster.received(poll_code)[0].header.request;
            let blocked = Err(IggyError::PartitionLaneBlocked(PARTITION_ID, op));
            if code == GET_CONSUMER_OFFSET_CODE {
                offset.await.unwrap();
            } else {
                assert_eq!(offset.await, blocked, "{case}");
            }
            assert_eq!(f.call_to(poll_code).await, blocked, "{case}");
            assert_eq!(
                f.driver.resolve(op, Instant::now() + CALLER_TIMEOUT).await,
                Err(IggyError::FetchProgressUncertain(op)),
                "{case}"
            );
            assert_eq!(f.cluster.count(poll_code), 1, "{case}");
            f.driver.abandon(op).unwrap();
            f.call(code, f.partition(None)).await.unwrap();
            f.call_to(poll_code).await.unwrap();
            assert_eq!(f.cluster.count(poll_code), 2, "{case}");
        }
    }
}

/// The server answers a cancelled committing poll once: `TransientNotAccepted` when the
/// cancel won before any store, its normal reply when the store won. Either reply proves the
/// outcome, so the partition opens again without an abandon.
#[tokio::test(start_paused = true)]
async fn given_a_committing_poll_dropped_after_the_send_when_its_one_reply_arrives_should_open_its_partition()
 {
    let stored = PollMessagesResponseHeader {
        partition_id: PARTITION_ID,
        current_offset: 0,
        messages_count: 0,
        context: PartitionContext::default(),
    }
    .to_bytes()
    .to_vec();
    for (case, answer) in [
        (
            "cancel won",
            Answer::Refuse(IggyError::TransientNotAccepted),
        ),
        ("store won", Answer::Body(stored)),
    ] {
        let f = Fixture::new().await;
        f.cluster
            .script(&endpoint(PRIMARY), POLL_MESSAGES_DEFERRED_CODE, [answer]);
        f.cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
        let mut poll = Box::pin(f.call_to(POLL_MESSAGES_DEFERRED_CODE));
        tokio::select! {
            polled = &mut poll => panic!("{case}: the held poll returned: {polled:?}"),
            () = eventually("the committing poll arrived", || {
                f.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == 1
            }) => {}
        }

        drop(poll);

        eventually("the cancel arrived", || {
            f.cluster.count(CANCEL_DEFERRED_REQUEST_CODE) == 1
        })
        .await;
        let op = f.cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0]
            .header
            .request;
        assert_eq!(
            f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await,
            Err(IggyError::PartitionLaneBlocked(PARTITION_ID, op)),
            "{case}: the outcome waits for the one reply"
        );
        f.cluster.release(POLL_MESSAGES_DEFERRED_CODE);
        eventually("the reply settled the poll", || {
            !f.driver.session.retains_operation(op)
        })
        .await;
        f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
            .await
            .unwrap();
        assert_eq!(
            f.driver.abandon(op),
            Err(IggyError::OperationNotRetained(op)),
            "{case}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_poll_past_its_deadline_when_its_one_reply_arrives_should_open_its_partition()
 {
    let stored = PollMessagesResponseHeader {
        partition_id: PARTITION_ID,
        current_offset: 0,
        messages_count: 0,
        context: PartitionContext::default(),
    }
    .to_bytes()
    .to_vec();
    for (case, answer) in [
        (
            "cancel won",
            Answer::Refuse(IggyError::TransientNotAccepted),
        ),
        ("store won", Answer::Body(stored)),
    ] {
        let f = Fixture::new().await;
        f.cluster
            .script(&endpoint(PRIMARY), POLL_MESSAGES_DEFERRED_CODE, [answer]);
        f.cluster.hold(POLL_MESSAGES_DEFERRED_CODE);

        let polled = f.call_to(POLL_MESSAGES_DEFERRED_CODE).await;

        let op = f.cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0]
            .header
            .request;
        assert_eq!(polled, Err(IggyError::FetchProgressUncertain(op)), "{case}");
        eventually("the cancel arrived", || {
            f.cluster.count(CANCEL_DEFERRED_REQUEST_CODE) == 1
        })
        .await;
        f.cluster.release(POLL_MESSAGES_DEFERRED_CODE);
        eventually("the late reply settled the poll", || {
            !f.driver.session.retains_operation(op)
        })
        .await;
        f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
            .await
            .unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_retained_offset_mutation_when_progress_enters_should_return_its_blocking_id() {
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
        let result = f.call(code, f.partition(None)).await;
        let op = f.cluster.received(code)[0].header.request;
        assert_eq!(result, Err(IggyError::OperationUncertain(op)));
        assert_eq!(
            f.call(GET_CONSUMER_OFFSET_CODE, f.partition(None)).await,
            Err(IggyError::LaneBlocked(op))
        );
        // A committing poll enters its lane as a fetch target, which names
        // the partition.
        for (auto_commit, strategy, blocked) in [
            (
                true,
                WirePollingStrategy::first(),
                IggyError::PartitionLaneBlocked(PARTITION_ID, op),
            ),
            (
                false,
                WirePollingStrategy::next(),
                IggyError::LaneBlocked(op),
            ),
        ] {
            let polled = f
                .driver
                .poll(&poll_request(auto_commit, strategy), None)
                .await;
            assert_eq!(polled, Err(blocked));
        }
        assert_eq!(f.cluster.count(POLL_MESSAGES_CODE), 0);
        f.driver
            .poll(&poll_request(false, WirePollingStrategy::first()), None)
            .await
            .unwrap();
        f.driver.abandon(op).unwrap();
        f.driver
            .poll(&poll_request(false, WirePollingStrategy::next()), None)
            .await
            .unwrap();
        assert_eq!(f.cluster.count(POLL_MESSAGES_CODE), 2);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_tiered_read_failure_when_polling_should_return_it_without_a_resend() {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_CODE,
        repeat_n(Answer::Refuse(IggyError::TieredReadFailed), ENDLESS),
    );

    let polled = f
        .driver
        .poll(&poll_request(false, WirePollingStrategy::next()), None)
        .await;

    assert_eq!(polled, Err(IggyError::TieredReadFailed));
    assert_eq!(f.cluster.count(POLL_MESSAGES_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_retained_send_when_progress_poll_enters_should_keep_progress_independent() {
    let fixture = Fixture::new().await;
    let op = fixture.uncertain_send().await;
    fixture
        .driver
        .poll(&poll_request(false, WirePollingStrategy::next()), None)
        .await
        .unwrap();
    assert_eq!(fixture.cluster.count(POLL_MESSAGES_CODE), 1);
    assert_eq!(
        fixture.send_messages().await,
        Err(IggyError::LaneBlocked(op))
    );
    fixture.driver.abandon(op).unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_a_shared_deadline_when_a_nested_call_runs_should_keep_the_earliest_deadline() {
    let f = Fixture::new().await;
    let started = Instant::now();
    let deadline = started + CALLER_TIMEOUT;

    let result = with_deadline(
        deadline,
        with_deadline(
            started + OPERATION_TIMEOUT,
            f.call(UNANSWERED_CODE, RequestTarget::Metadata),
        ),
    )
    .await;

    assert_eq!(result, Err(IggyError::TransientNotCommitted));
    assert_eq!(Instant::now(), deadline);
    assert!(operation_deadline() > deadline);
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_operation_when_abandoned_should_free_the_lane_without_a_replay() {
    let f = Fixture::new().await;
    let op = f.uncertain_send().await;

    f.driver.abandon(op).unwrap();
    f.send_messages().await.unwrap();

    let sends = f.sends();
    assert_eq!(sends.len(), 3);
    assert_ne!(sends[2].header.request, op);
    assert_eq!(
        f.driver.abandon(op).unwrap_err(),
        IggyError::OperationNotRetained(op)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_replaced_session_when_resolving_an_uncertain_operation_should_report_it_not_retained()
 {
    let f = Fixture::new().await;
    let op = f.uncertain_send().await;
    let fence = f.driver.session.fence();

    *f.cluster.session.lock().unwrap() = None;
    for id in 0..REPLICAS {
        f.cluster.drop_connections(&endpoint(id));
    }
    eventually("every slot serves a new session", || {
        f.driver.session.fence() > fence
            && f.driver.links.ready_replicas().len() == usize::from(REPLICAS)
    })
    .await;
    let resolved = f
        .driver
        .resolve(op, Instant::now() + OPERATION_TIMEOUT)
        .await;

    assert_eq!(resolved.unwrap_err(), IggyError::OperationNotRetained(op));
    f.send_messages().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_a_future_dropped_after_write_when_the_next_op_enters_should_fail_with_lane_blocked()
{
    let f = Fixture::new().await;
    f.script_sends([Answer::Silence]);

    let gave_up = timeout(CALLER_TIMEOUT, f.send_messages()).await;

    assert!(gave_up.is_err());
    let op = f.sends()[0].header.request;
    assert_eq!(
        f.send_messages().await.unwrap_err(),
        IggyError::LaneBlocked(op)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_caller_that_gave_up_after_a_refusal_when_entering_the_lane_should_send_a_new_operation()
 {
    let f = Fixture::new().await;
    f.send_messages().await.unwrap();
    // A refusal looks the route up again once its lookup is this old.
    sleep(ROUTE_PROGRESS_INTERVAL).await;
    f.script_sends([Answer::Refuse(IggyError::TransientNotAccepted)]);
    // The lookup after the refusal never ends, so the caller gives up
    // there.
    f.cluster.script(
        &endpoint(2),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [Answer::Silence],
    );

    let gave_up = timeout(CALLER_TIMEOUT, f.send_messages()).await;
    f.send_messages().await.unwrap();

    assert!(gave_up.is_err());
    let sends = f.sends();
    assert_eq!(sends.len(), 3);
    assert_ne!(sends[1].header.request, sends[2].header.request);
}

#[tokio::test(start_paused = true)]
async fn given_replicas_that_refuse_every_lookup_when_the_deadline_passes_should_fail_with_58() {
    for refusal in [IggyError::TransientNotAccepted, IggyError::NotPrimary] {
        let f = Fixture::new().await;
        for replica in 0..REPLICAS {
            f.cluster.script(
                &endpoint(replica),
                GET_PARTITION_EPOCH_ROUTE_CODE,
                repeat_n(Answer::Refuse(refusal.clone()), ENDLESS),
            );
        }
        let started = Instant::now();

        let result = f.send_messages().await;

        assert_eq!(
            result.unwrap_err(),
            IggyError::TransientNotAccepted,
            "{refusal}"
        );
        let elapsed = started.elapsed();
        assert!(elapsed <= OPERATION_TIMEOUT, "{refusal}: {elapsed:?}");
        assert!(
            elapsed >= OPERATION_TIMEOUT.checked_sub(RETRY_BACKOFF_MAX).unwrap(),
            "{refusal}: {elapsed:?}"
        );
        assert!(f.sends().is_empty(), "{refusal}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_abandoned_polls_when_no_reply_arrives_should_release_the_link_callbacks() {
    let fixture = Fixture::new().await;
    let link = fixture.driver.links.link(Target::Replica(PRIMARY)).unwrap();
    let references = Arc::strong_count(&link);
    for count in 1..=3 {
        fixture.cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [Answer::Silence],
        );
        let mut poll = Box::pin(fixture.call_to(POLL_MESSAGES_DEFERRED_CODE));
        tokio::select! {
            result = &mut poll => panic!("unexpected reply {result:?}"),
            () = eventually("poll sent", || fixture.cluster.count(POLL_MESSAGES_DEFERRED_CODE) == count) => {}
        }
        drop(poll);
        let operation = fixture
            .cluster
            .received(POLL_MESSAGES_DEFERRED_CODE)
            .last()
            .unwrap()
            .header
            .request;
        fixture.driver.abandon(operation).unwrap();
    }
    assert_eq!(Arc::strong_count(&link), references);
}
