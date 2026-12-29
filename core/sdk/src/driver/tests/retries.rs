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

async fn given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id(
    caller_changed: bool,
    uncertain: bool,
) {
    let fixture = Fixture::new().await;
    fixture.cluster.hold(SEND_MESSAGES_CODE);
    fixture.script_sends([
        Answer::Refuse(if uncertain {
            IggyError::TransientNotCommitted
        } else {
            IggyError::TransientNotAccepted
        }),
        Answer::Refuse(IggyError::RequestTooOld),
    ]);
    let (result, ()) = tokio::join!(fixture.send_messages(), async {
        eventually("first send freezes the retry", || {
            fixture.cluster.count(SEND_MESSAGES_CODE) == 1
        })
        .await;
        fixture.driver.routes().invalidate(&ROUTE, PARTITION_ID);
        fixture.cluster.hold(GET_PARTITION_EPOCH_ROUTE_CODE);
        fixture.cluster.release(SEND_MESSAGES_CODE);
        eventually("retry waits for a fresh route", || {
            fixture.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE) == 2
        })
        .await;
        let links: Vec<_> = fixture
            .driver
            .links
            .ready_replicas()
            .into_iter()
            .map(|replica| fixture.driver.links.link(Target::Replica(replica)).unwrap())
            .collect();
        let fence = fixture.driver.session.fence();
        fixture
            .driver
            .session
            .reset_if_fence(fence, !caller_changed)
            .unwrap();
        fixture.driver.session.bind(FIRST_SESSION + 1).unwrap();
        *fixture.cluster.session.lock().unwrap() = Some(FIRST_SESSION + 1);
        for link in links {
            fixture
                .driver
                .links
                .mark_bound(&link, fixture.driver.session.fence());
        }
        fixture.cluster.release(GET_PARTITION_EPOCH_ROUTE_CODE);
    });
    let sends = fixture.sends();
    let operation = sends[0].header.request;
    if uncertain {
        assert_eq!(
            result,
            Err(IggyError::OperationUncertain(operation)),
            "caller_changed={caller_changed}"
        );
        assert_eq!(
            sends.len(),
            1,
            "an uncertain old frame cannot enter the new session"
        );
    } else if caller_changed {
        assert_eq!(result, Err(IggyError::Unauthenticated));
        assert_eq!(sends.len(), 1);
    } else {
        assert_eq!(result, Err(IggyError::RequestTooOld));
        assert_eq!(sends.len(), 2);
        assert_eq!(sends[1].header.session, FIRST_SESSION + 1);
        assert_ne!(sends[1].header.request, operation);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id_recovery_unsent()
 {
    given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id(
        false, false,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id_recovery_uncertain()
 {
    given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id(
        false, true,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id_caller_unsent()
 {
    given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id(
        true, false,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id_caller_uncertain()
 {
    given_a_frozen_retry_when_session_changes_during_lookup_should_fence_the_frame_and_keep_its_id(
        true, true,
    )
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_a_refused_metadata_write_when_cancelled_during_roster_refresh_should_retain_only_prior_uncertainty()
 {
    for uncertain in [false, true] {
        for refusal in [IggyError::TransientNotAccepted, IggyError::NotPrimary] {
            let f = Fixture::new().await;
            let mut answers = Vec::new();
            if uncertain {
                answers.push(Answer::Refuse(IggyError::TransientNotCommitted));
            }
            answers.push(Answer::Refuse(refusal));
            f.cluster.script(&endpoint(0), CREATE_STREAM_CODE, answers);
            f.cluster
                .script(&endpoint(0), GET_CLUSTER_METADATA_CODE, [Answer::Silence]);
            let roster_count = f.cluster.count(GET_CLUSTER_METADATA_CODE);

            assert!(
                timeout(
                    CALLER_TIMEOUT,
                    f.call(CREATE_STREAM_CODE, RequestTarget::Metadata)
                )
                .await
                .is_err()
            );

            assert_eq!(f.cluster.count(GET_CLUSTER_METADATA_CODE), roster_count + 1);
            let op = f.cluster.received(CREATE_STREAM_CODE)[0].header.request;
            assert_eq!(f.driver.session.retains_operation(op), uncertain);
        }
    }
}

#[tokio::test(start_paused = true)]
async fn given_58_89_and_a_dropped_link_when_retrying_should_resend_the_same_header_and_body() {
    let f = Fixture::new().await;
    f.script_sends([
        Answer::Refuse(IggyError::TransientNotAccepted),
        Answer::HangUp,
        Answer::Refuse(IggyError::NotPrimary),
    ]);
    f.cluster.script(
        &endpoint(PRIMARY),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [route_body(MOVED)],
    );

    f.send_messages().await.unwrap();

    let sends = f.sends();
    assert_eq!(
        endpoints(&sends),
        [endpoint(1), endpoint(1), endpoint(1), endpoint(2)]
    );
    for send in &sends {
        assert_eq!(
            bytemuck::bytes_of(&send.header),
            bytemuck::bytes_of(&sends[0].header)
        );
        assert_eq!(send.body, PAYLOAD);
    }
    assert_eq!(stamped_context(&sends[0]), ROUTE.context());
}

#[tokio::test(start_paused = true)]
async fn given_a_primary_below_its_free_space_reserve_when_space_returns_should_resend_the_same_frame_to_it()
 {
    let f = Fixture::new().await;
    f.script_sends(repeat_n(
        Answer::Refuse(IggyError::FreeSpaceReserveReached),
        2,
    ));

    f.send_messages().await.unwrap();

    let sends = f.sends();
    assert_eq!(endpoints(&sends), vec![endpoint(PRIMARY); 3]);
    for send in &sends {
        assert_eq!(
            bytemuck::bytes_of(&send.header),
            bytemuck::bytes_of(&sends[0].header)
        );
        assert_eq!(send.body, PAYLOAD);
    }
    assert_eq!(f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_primary_below_its_free_space_reserve_when_the_deadline_passes_should_return_4109()
{
    let f = Fixture::new().await;
    f.script_sends(repeat_n(
        Answer::Refuse(IggyError::FreeSpaceReserveReached),
        ENDLESS,
    ));
    let started = Instant::now();

    let result = f.send_messages().await;

    assert_eq!(result.unwrap_err(), IggyError::FreeSpaceReserveReached);
    assert!(started.elapsed() <= OPERATION_TIMEOUT);
    let sends = f.sends();
    assert!(sends.len() > 1, "the call retries before its deadline");
    assert!(
        endpoints(&sends)
            .iter()
            .all(|sent| *sent == endpoint(PRIMARY))
    );
    let op = sends[0].header.request;
    assert!(ops(&sends).iter().all(|sent| *sent == op));
    assert!(!f.driver.session.retains_operation(op));
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_57_when_later_attempts_fail_should_return_operation_uncertain() {
    // 58, 89 and 4109 keep the call going until its deadline. Every other
    // refusal ends it at once.
    let refusals = [
        IggyError::TransientNotAccepted,
        IggyError::NotPrimary,
        IggyError::FreeSpaceReserveReached,
        IggyError::HistoryUnavailable,
        IggyError::ConsumerGroupPartitionNotOwned(1, 1),
        IggyError::InvalidCredentials,
        IggyError::RequestTooOld,
        IggyError::LifecycleBusy,
    ];
    for refusal in refusals {
        let f = Fixture::new().await;
        f.script_sends([Answer::Refuse(IggyError::TransientNotCommitted)]);
        f.script_sends(repeat_n(Answer::Refuse(refusal.clone()), ENDLESS));

        let result = f.send_messages().await;

        let op = f.sends()[0].header.request;
        assert!(ops(&f.sends()).iter().all(|sent| *sent == op), "{refusal}");
        assert_eq!(
            result.unwrap_err(),
            IggyError::OperationUncertain(op),
            "{refusal}"
        );
        assert!(f.driver.abandon(op).is_ok(), "{refusal}: not retained");
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_silent_partition_primary_when_the_deadline_passes_should_retain_the_sent_operation()
 {
    let f = Fixture::new().await;
    f.script_sends([Answer::Silence]);
    let started = Instant::now();

    let result = f.send_messages().await;

    let op = f.sends()[0].header.request;
    assert_eq!(result.unwrap_err(), IggyError::OperationUncertain(op));
    assert!(started.elapsed() <= OPERATION_TIMEOUT);
    assert_eq!(
        f.send_messages().await.unwrap_err(),
        IggyError::LaneBlocked(op)
    );
}

#[tokio::test(start_paused = true)]
async fn given_silent_replicas_when_a_lookup_reaches_the_deadline_should_send_no_late_frame() {
    let f = Fixture::new().await;
    for replica in 0..REPLICAS {
        f.cluster.script(
            &endpoint(replica),
            GET_PARTITION_EPOCH_ROUTE_CODE,
            [Answer::Silence],
        );
    }

    let result = f.send_messages().await;

    assert_eq!(result.unwrap_err(), IggyError::TransientNotAccepted);
    // Lets a frame that left after the deadline reach its replica.
    sleep(CALLER_TIMEOUT).await;
    assert_eq!(
        f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE),
        usize::from(REPLICAS)
    );
    assert!(f.sends().is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_a_read_past_its_send_point_when_the_deadline_passes_should_return_57() {
    let f = Fixture::new().await;
    let started = Instant::now();

    let result = f.call(UNANSWERED_CODE, RequestTarget::Metadata).await;

    assert_eq!(result.unwrap_err(), IggyError::TransientNotCommitted);
    assert!(started.elapsed() <= OPERATION_TIMEOUT);
    assert_eq!(f.cluster.count(UNANSWERED_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_89_on_a_metadata_request_when_retrying_should_read_12_on_that_link_and_keep_the_identity()
 {
    let f = Fixture::new().await;
    f.cluster.elect(1);
    f.cluster.script(
        &endpoint(0),
        CREATE_STREAM_CODE,
        [Answer::Refuse(IggyError::NotPrimary)],
    );
    f.cluster
        .script(&endpoint(1), CREATE_STREAM_CODE, [Answer::Commit(COMMIT)]);

    f.call(CREATE_STREAM_CODE, RequestTarget::Metadata)
        .await
        .unwrap();

    let creates = f.cluster.received(CREATE_STREAM_CODE);
    assert_eq!(endpoints(&creates), [endpoint(0), endpoint(1)]);
    assert_eq!(ops(&creates), [creates[0].header.request; 2]);
    assert!(
        f.cluster
            .codes(&endpoint(0))
            .ends_with(&[CREATE_STREAM_CODE, GET_CLUSTER_METADATA_CODE])
    );
    assert_eq!(f.driver.links.metadata_primary(), Some(1));
    assert_eq!(f.driver.session.metadata_watermark(), COMMIT);
}

#[tokio::test(start_paused = true)]
async fn given_89_from_a_backup_when_looking_up_should_ask_that_backup_first_and_raise_the_view_floor()
 {
    let f = Fixture::new().await;
    f.script_sends([Answer::Refuse(IggyError::NotPrimary)]);
    f.cluster.script(
        &endpoint(2),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [route_body(MOVED)],
    );

    f.send_messages().await.unwrap();

    let lookups = f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE);
    assert_eq!(endpoints(&lookups), [endpoint(0), endpoint(1), endpoint(2)]);
    assert_eq!(endpoints(&f.sends()), [endpoint(1), endpoint(2)]);
}

#[tokio::test(start_paused = true)]
async fn given_a_chosen_replica_when_a_read_is_sent_should_reach_only_that_replica_with_the_metadata_watermark()
 {
    let f = Fixture::new().await;

    f.driver
        .send_to_replica(GET_STREAMS_CODE, Bytes::from_static(PAYLOAD), 2)
        .await
        .unwrap();

    let reads = f.cluster.received(GET_STREAMS_CODE);
    assert_eq!(endpoints(&reads), [endpoint(2)]);
    assert_eq!(reads[0].body, PAYLOAD);
    assert_eq!(
        stamped_context(&reads[0]).metadata_op,
        f.driver.session.metadata_watermark()
    );
}

#[tokio::test(start_paused = true)]
async fn given_89_from_a_chosen_replica_when_reading_should_return_it_without_another_replica() {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(2),
        GET_STREAMS_CODE,
        [Answer::Refuse(IggyError::NotPrimary)],
    );

    let result = f
        .driver
        .send_to_replica(GET_STREAMS_CODE, Bytes::from_static(PAYLOAD), 2)
        .await;

    assert_eq!(result, Err(IggyError::NotPrimary));
    assert_eq!(
        endpoints(&f.cluster.received(GET_STREAMS_CODE)),
        [endpoint(2)]
    );
}

#[tokio::test(start_paused = true)]
async fn given_58_and_a_dropped_link_from_a_chosen_replica_when_reading_should_retry_that_replica()
{
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(2),
        GET_STREAMS_CODE,
        [
            Answer::Refuse(IggyError::TransientNotAccepted),
            Answer::HangUp,
        ],
    );

    f.driver
        .send_to_replica(GET_STREAMS_CODE, Bytes::from_static(PAYLOAD), 2)
        .await
        .unwrap();

    assert_eq!(
        endpoints(&f.cluster.received(GET_STREAMS_CODE)),
        [endpoint(2), endpoint(2), endpoint(2)]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_link_lost_after_the_write_when_the_chosen_replica_then_refuses_should_return_not_committed()
 {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(2),
        GET_STREAMS_CODE,
        [Answer::HangUp, Answer::Refuse(IggyError::NotPrimary)],
    );

    let result = f
        .driver
        .send_to_replica(GET_STREAMS_CODE, Bytes::from_static(PAYLOAD), 2)
        .await;

    assert_eq!(result, Err(IggyError::TransientNotCommitted));
    assert_eq!(
        endpoints(&f.cluster.received(GET_STREAMS_CODE)),
        [endpoint(2), endpoint(2)]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_moved_to_a_new_voter_when_sending_should_refresh_the_roster_and_use_its_endpoint()
 {
    let f = Fixture::new().await;
    f.send_messages().await.unwrap();
    let added = REPLICAS;
    f.cluster
        .nodes
        .lock()
        .unwrap()
        .push(node(added, &ip(added), PORT, false));
    *f.cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
        configuration_epoch: 1,
        primary_replica: added,
        ..ROUTE
    });
    f.cluster.script(
        &endpoint(PRIMARY),
        SEND_MESSAGES_CODE,
        [Answer::Refuse(IggyError::NotPrimary)],
    );
    f.send_messages().await.unwrap();
    assert_eq!(
        f.cluster
            .received(SEND_MESSAGES_CODE)
            .last()
            .unwrap()
            .endpoint,
        endpoint(added)
    );
}

#[tokio::test(start_paused = true)]
async fn given_two_new_primaries_during_one_send_when_the_epoch_changes_should_refresh_again() {
    let fixture = Fixture::new().await;
    let reads = fixture.cluster.count(GET_CLUSTER_METADATA_CODE);
    *fixture.cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
        configuration_epoch: 1,
        primary_replica: REPLICAS,
        ..ROUTE
    });
    let next = REPLICAS + 1;
    let (result, ()) = tokio::join!(fixture.send_messages(), async {
        eventually("the first primary is missing from the roster", || {
            fixture.cluster.count(GET_CLUSTER_METADATA_CODE) > reads
        })
        .await;
        fixture
            .cluster
            .nodes
            .lock()
            .unwrap()
            .push(node(next, &ip(next), PORT, false));
        *fixture.cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
            configuration_epoch: 2,
            primary_replica: next,
            ..ROUTE
        });
    });
    result.unwrap();
    assert_eq!(fixture.cluster.count(GET_CLUSTER_METADATA_CODE), reads + 2);
    assert_eq!(endpoints(&fixture.sends()), [endpoint(next)]);
}

#[tokio::test(start_paused = true)]
async fn given_a_stalled_roster_read_when_the_link_recovers_should_resume_both_hop_paths() {
    for explicit in [false, true] {
        let fixture = Fixture::new().await;
        fixture.cluster.hold(BIND_SESSION_CODE);
        fixture.cluster.drop_connections(&endpoint(PRIMARY));
        eventually("the replica is detached", || {
            !fixture.driver.links.ready_replicas().contains(&PRIMARY)
        })
        .await;
        let reads = fixture.cluster.count(GET_CLUSTER_METADATA_CODE);
        fixture
            .cluster
            .script(&endpoint(0), GET_CLUSTER_METADATA_CODE, [Answer::Silence]);
        let request = async {
            if explicit {
                fixture
                    .driver
                    .send_to_replica(GET_STREAMS_CODE, Bytes::from_static(PAYLOAD), PRIMARY)
                    .await
            } else {
                fixture.send_messages().await
            }
        };
        let (result, ()) = tokio::join!(request, async {
            eventually("discovery is waiting on a reply", || {
                fixture.cluster.count(GET_CLUSTER_METADATA_CODE) > reads
            })
            .await;
            fixture.cluster.release(BIND_SESSION_CODE);
        });
        result.unwrap();
        assert_eq!(fixture.cluster.count(GET_CLUSTER_METADATA_CODE), reads + 1);
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_replica_the_roster_does_not_name_when_reading_should_fail_after_one_roster_read() {
    let f = Fixture::new().await;
    let rosters = f.cluster.count(GET_CLUSTER_METADATA_CODE);

    let result = f
        .driver
        .send_to_replica(GET_STREAMS_CODE, Bytes::from_static(PAYLOAD), REPLICAS)
        .await;

    assert_eq!(result, Err(IggyError::InvalidIdentifier));
    assert_eq!(f.cluster.count(GET_CLUSTER_METADATA_CODE), rosters + 1);
    assert!(f.cluster.received(GET_STREAMS_CODE).is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_a_replicated_command_or_a_partition_read_when_sent_to_a_replica_should_refuse_before_the_wire()
 {
    let f = Fixture::new().await;
    let rosters = f.cluster.count(GET_CLUSTER_METADATA_CODE);

    for code in [
        CREATE_STREAM_CODE,
        SEND_MESSAGES_CODE,
        STORE_CONSUMER_OFFSET_CODE,
        POLL_MESSAGES_CODE,
        POLL_MESSAGES_DEFERRED_CODE,
        CANCEL_DEFERRED_REQUEST_CODE,
        GET_CONSUMER_OFFSET_CODE,
    ] {
        assert_eq!(
            f.driver
                .send_to_replica(code, Bytes::from_static(PAYLOAD), 1)
                .await,
            Err(IggyError::InvalidCommand)
        );
        assert!(f.cluster.received(code).is_empty());
    }
    assert_eq!(f.cluster.count(GET_CLUSTER_METADATA_CODE), rosters);
}

#[tokio::test(start_paused = true)]
async fn given_88_before_uncertainty_when_retrying_should_start_a_new_operation() {
    let f = Fixture::new().await;
    f.script_sends([Answer::Refuse(IggyError::LifecycleBusy)]);

    f.send_messages().await.unwrap();

    let sends = f.sends();
    assert_eq!(sends.len(), 2);
    assert_ne!(sends[0].header.request, sends[1].header.request);
    assert_eq!(sends[1].body, sends[0].body);
    assert_eq!(stamped_context(&sends[1]), stamped_context(&sends[0]));
}

#[tokio::test(start_paused = true)]
async fn given_a_committed_lifecycle_refusal_when_retrying_should_restart_only_before_uncertainty()
{
    for uncertain in [false, true] {
        let fixture = Fixture::new().await;
        let mut answers = Vec::new();
        if uncertain {
            answers.push(Answer::Refuse(IggyError::TransientNotCommitted));
        }
        answers.push(Answer::CommitRejected(COMMIT, IggyError::LifecycleBusy));
        answers.push(Answer::Commit(COMMIT + 1));
        fixture
            .cluster
            .script(&endpoint(0), CREATE_STREAM_CODE, answers);

        let result = fixture
            .call(CREATE_STREAM_CODE, RequestTarget::Metadata)
            .await;

        if uncertain {
            assert_eq!(result, Err(IggyError::LifecycleBusy));
        } else {
            result.unwrap();
        }
        let requests = fixture.cluster.received(CREATE_STREAM_CODE);
        assert_eq!(requests.len(), 2);
        assert_eq!(
            requests[0].header.request == requests[1].header.request,
            uncertain
        );
        assert_eq!(requests[0].body, requests[1].body);
        fixture
            .call(CREATE_STREAM_CODE, RequestTarget::Metadata)
            .await
            .unwrap();
        let next = fixture.cluster.received(CREATE_STREAM_CODE);
        assert_ne!(next[2].header.request, requests[1].header.request);
    }
}

#[tokio::test(start_paused = true)]
async fn given_87_on_a_send_when_refreshed_should_start_one_new_operation_under_the_new_incarnation()
 {
    let f = Fixture::new().await;
    *f.cluster.route.lock().unwrap() = Some(RECREATED);
    f.cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [route_body(ROUTE)],
    );
    f.script_sends([Answer::Refuse(IggyError::HistoryUnavailable)]);

    f.send_messages().await.unwrap();

    let sends = f.sends();
    assert_eq!(sends.len(), 2);
    assert_eq!(stamped_context(&sends[0]), ROUTE.context());
    assert_eq!(stamped_context(&sends[1]), RECREATED.context());
    assert_ne!(sends[0].header.request, sends[1].header.request);
}

#[tokio::test(start_paused = true)]
async fn given_a_recreated_topic_and_new_session_when_a_send_becomes_uncertain_should_block_the_new_incarnation_lane()
 {
    let f = Fixture::new().await;
    let fence = f.driver.session.fence();
    f.cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [route_body(ROUTE)],
    );
    f.script_sends([Answer::Refuse(IggyError::NotPrimary), Answer::HangUp]);
    let send = f.send_messages();
    tokio::pin!(send);
    tokio::select! {
        result = &mut send => panic!("first send ended early: {result:?}"),
        () = eventually("first send got NotPrimary under old incarnation", || {
            f.sends().len() == 1
        }) => {}
    }

    // Topic is recreated under RECREATED incarnation and the session resets.
    *f.cluster.route.lock().unwrap() = Some(RECREATED);
    *f.cluster.session.lock().unwrap() = None;
    for id in 0..REPLICAS {
        f.cluster.drop_connections(&endpoint(id));
    }
    tokio::select! {
        result = &mut send => panic!("first send ended before hanging up on recreated topic: {result:?}"),
        () = eventually("second attempt sent under new session and recreated incarnation", || {
            f.driver.session.fence() > fence && f.sends().len() == 2
        }) => {}
    }
    f.cluster.down.lock().unwrap().insert(endpoint(PRIMARY));
    let first = send.await;
    let op = f.sends()[1].header.request;
    assert_eq!(first.unwrap_err(), IggyError::OperationUncertain(op));
    assert_eq!(stamped_context(&f.sends()[1]), RECREATED.context());

    f.cluster.down.lock().unwrap().clear();
    let second = f.send_messages().await;
    assert_eq!(second.unwrap_err(), IggyError::LaneBlocked(op));
}

#[tokio::test(start_paused = true)]
async fn given_a_send_that_cannot_start_over_when_its_history_is_gone_should_fail_with_history_unavailable()
 {
    // Without a context, a send starts over once. A captured context
    // never starts over.
    let cases = [(None, 2), (Some(ROUTE.context()), 1)];
    for (context, frames) in cases {
        let f = Fixture::new().await;
        f.script_sends([
            Answer::Refuse(IggyError::HistoryUnavailable),
            Answer::Refuse(IggyError::HistoryUnavailable),
        ]);

        let result = f.call(SEND_MESSAGES_CODE, f.partition(context)).await;

        assert_eq!(result.unwrap_err(), IggyError::HistoryUnavailable);
        assert_eq!(f.sends().len(), frames, "{context:?}");
    }
}

/// A shadow stream takes no send, and a retry would only be refused
/// again.
#[tokio::test(start_paused = true)]
async fn given_a_send_to_a_shadow_stream_when_1021_should_return_without_retry() {
    let f = Fixture::new().await;
    f.script_sends([Answer::Refuse(IggyError::ShadowStreamReadOnly)]);

    let refused = f.send_messages().await;

    assert_eq!(refused.unwrap_err(), IggyError::ShadowStreamReadOnly);
    assert_eq!(f.sends().len(), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_store_without_position_when_5009_should_return_without_retry() {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::ConsumerGroupPartitionNotOwned(
            1, 1,
        ))],
    );

    let refused = f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None)).await;
    f.call(STORE_CONSUMER_OFFSET_CODE, f.partition(None))
        .await
        .unwrap();

    assert!(matches!(
        refused,
        Err(IggyError::ConsumerGroupPartitionNotOwned(..))
    ));
    assert_eq!(f.cluster.count(STORE_CONSUMER_OFFSET_CODE), 2);
    assert_eq!(f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_the_only_voter_retires_when_lookup_is_refused_should_discover_its_successor() {
    let cluster = FakeCluster::new(1);
    let links = connected(&cluster, 1).await;
    let driver = OperationDriver::new(links);
    let reads = cluster.count(GET_CLUSTER_METADATA_CODE);
    *cluster.nodes.lock().unwrap() = vec![node(PRIMARY, &ip(PRIMARY), PORT, true)];
    *cluster.route.lock().unwrap() = Some(ROUTE);
    cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        repeat_n(Answer::Refuse(IggyError::NotPrimary), ENDLESS),
    );
    let key = PartitionKey {
        stream_id: Identifier::numeric(1).unwrap(),
        topic_id: Identifier::numeric(2).unwrap(),
        partition_id: PARTITION_ID,
    };
    let deadline = Instant::now() + TEST_BUDGET;
    let lineage = driver.session.epoch().lineage;
    assert_eq!(
        driver.route(&key, lineage, deadline, false).await,
        Err(IggyError::TransientNotAccepted)
    );
    eventually("successor connects", || {
        driver.links.ready_replicas() == [PRIMARY]
    })
    .await;
    assert_eq!(
        driver.route(&key, lineage, deadline, false).await.unwrap(),
        ROUTE
    );
    assert_eq!(cluster.count(GET_CLUSTER_METADATA_CODE), reads + 1);
}

#[tokio::test(start_paused = true)]
async fn given_concurrent_discovery_when_one_waiter_expires_should_share_the_read() {
    let fixture = Fixture::new().await;
    let reads = fixture.cluster.count(GET_CLUSTER_METADATA_CODE);
    fixture.cluster.hold(GET_CLUSTER_METADATA_CODE);
    let now = Instant::now();
    let (long, short, ()) = tokio::join!(
        fixture.driver.discover(now + TEST_BUDGET, None),
        fixture
            .driver
            .discover(now + Duration::from_millis(5), None),
        async {
            sleep(Duration::from_millis(20)).await;
            fixture.cluster.release(GET_CLUSTER_METADATA_CODE);
        }
    );
    assert!(long);
    assert!(!short);
    assert_eq!(fixture.cluster.count(GET_CLUSTER_METADATA_CODE), reads + 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_stale_roster_when_the_primary_stays_missing_should_refresh_again_after_backoff() {
    let fixture = Fixture::new().await;
    let reads = fixture.cluster.count(GET_CLUSTER_METADATA_CODE);
    *fixture.cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
        configuration_epoch: 1,
        primary_replica: REPLICAS,
        ..ROUTE
    });
    let started = Instant::now();
    let (result, ()) = tokio::join!(fixture.send_messages(), async {
        eventually("the first roster contains no destination", || {
            fixture.cluster.count(GET_CLUSTER_METADATA_CODE) > reads
        })
        .await;
        fixture
            .cluster
            .nodes
            .lock()
            .unwrap()
            .push(node(REPLICAS, &ip(REPLICAS), PORT, false));
    });
    result.unwrap();
    assert!(started.elapsed() >= RETRY_BACKOFF_MAX);
    assert_eq!(fixture.cluster.count(GET_CLUSTER_METADATA_CODE), reads + 2);
    assert_eq!(endpoints(&fixture.sends()), [endpoint(REPLICAS)]);
}

#[tokio::test(start_paused = true)]
async fn given_metadata_calls_when_the_same_link_is_lost_should_share_one_backup_read() {
    let fixture = Fixture::new().await;
    let reads = fixture.cluster.count(GET_CLUSTER_METADATA_CODE);
    let hop = Hop {
        link: fixture.driver.links.link(Target::MetadataPrimary).unwrap(),
        route: None,
    };
    let call = Call::new(
        GET_STREAMS_CODE,
        Bytes::new(),
        RequestTarget::Metadata,
        Instant::now() + TEST_BUDGET,
    );
    fixture.cluster.elect(1);
    fixture.cluster.hold(GET_CLUSTER_METADATA_CODE);
    tokio::join!(
        fixture.driver.refresh(&call, &hop, Failure::LostLink),
        fixture.driver.refresh(&call, &hop, Failure::LostLink),
        async {
            sleep(Duration::from_millis(20)).await;
            fixture.cluster.release(GET_CLUSTER_METADATA_CODE);
        }
    );
    let requests = fixture.cluster.received(GET_CLUSTER_METADATA_CODE);
    assert_eq!(requests.len(), reads + 1);
    assert_ne!(requests[reads].endpoint, endpoint(0));
}

#[tokio::test(start_paused = true)]
async fn given_a_single_attempt_when_a_replica_refuses_should_report_the_first_refusal() {
    for refusal in [
        IggyError::TransientNotAccepted,
        IggyError::TransientNotCommitted,
    ] {
        let fixture = Fixture::new().await;
        fixture.cluster.script(
            &endpoint(2),
            GET_STREAMS_CODE,
            [Answer::Refuse(refusal.clone())],
        );
        let result = fixture
            .driver
            .send_to_replica_once(GET_STREAMS_CODE, Bytes::from_static(PAYLOAD), 2)
            .await;
        assert_eq!(result, Err(refusal));
        assert_eq!(
            endpoints(&fixture.cluster.received(GET_STREAMS_CODE)),
            [endpoint(2)]
        );
    }
}

/// Discovery asks replica 1 first once the link to the metadata primary is lost.
#[tokio::test(start_paused = true)]
async fn given_a_first_replica_that_knows_no_new_primary_when_the_link_is_lost_should_ask_the_next_one()
 {
    for silent in [false, true] {
        let f = Fixture::new().await;
        let lost = f.driver.links.link(Target::MetadataPrimary).unwrap();
        let answer = if silent {
            Answer::Silence
        } else {
            Answer::Body(f.cluster.roster())
        };
        f.cluster
            .script(&endpoint(1), GET_CLUSTER_METADATA_CODE, [answer]);
        f.cluster.elect(2);
        let started = Instant::now();

        let found = f.driver.discover(started + TEST_BUDGET, Some(&lost)).await;

        assert!(found, "silent={silent}");
        assert_eq!(f.driver.links.metadata_primary(), Some(2));
        assert!(
            started.elapsed() <= ROUTE_PROGRESS_INTERVAL + Duration::from_millis(1),
            "{:?}",
            started.elapsed()
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_single_attempt_when_the_fresh_roster_omits_the_replica_should_reject_its_id() {
    let fixture = Fixture::new().await;
    let reads = fixture.cluster.count(GET_CLUSTER_METADATA_CODE);
    let result = fixture
        .driver
        .send_to_replica_once(GET_STREAMS_CODE, Bytes::from_static(PAYLOAD), REPLICAS)
        .await;

    assert_eq!(result, Err(IggyError::InvalidIdentifier));
    assert_eq!(fixture.cluster.count(GET_CLUSTER_METADATA_CODE), reads + 1);
    assert!(fixture.cluster.received(GET_STREAMS_CODE).is_empty());
}
