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
async fn given_a_primary_that_holds_a_send_when_the_partition_moves_should_resend_the_same_request_to_the_new_primary()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.driver.links.metadata_primary().unwrap();
    f.send_messages().await.unwrap();
    f.script_sends([Answer::Silence]);
    *f.cluster.route.lock().unwrap() = Some(MOVED);
    f.cluster.script(
        &endpoint(MOVED.primary_replica),
        SEND_MESSAGES_CODE,
        [Answer::Commit(COMMIT)],
    );
    let started = Instant::now();

    f.send_messages().await.unwrap();

    assert!(
        started.elapsed() < 2 * ROUTE_PROGRESS_INTERVAL,
        "{:?}",
        started.elapsed()
    );
    let sends = f.sends();
    assert_eq!(
        endpoints(&sends),
        [
            endpoint(PRIMARY),
            endpoint(PRIMARY),
            endpoint(MOVED.primary_replica)
        ]
    );
    assert_eq!(
        bytemuck::bytes_of(&sends[1].header),
        bytemuck::bytes_of(&sends[2].header)
    );
    assert_eq!(sends[1].body, sends[2].body);
    assert_eq!(
        endpoints(&f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)),
        [
            endpoint(metadata_primary),
            endpoint(metadata_primary),
            endpoint(MOVED.primary_replica)
        ]
    );
    assert!(f.driver.links.ready_replicas().contains(&PRIMARY));
}

#[tokio::test(start_paused = true)]
async fn given_a_primary_that_holds_a_send_when_its_route_holds_should_wait_for_the_deadline_without_a_resend()
 {
    let f = Fixture::new().await;
    f.script_sends([Answer::Silence]);
    let started = Instant::now();

    let result = f.send_messages().await;

    let sends = f.sends();
    assert_eq!(
        result.unwrap_err(),
        IggyError::OperationUncertain(sends[0].header.request)
    );
    assert!(started.elapsed() >= OPERATION_TIMEOUT);
    assert_eq!(endpoints(&sends), [endpoint(PRIMARY)]);
    let lookups = endpoints(&f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE));
    assert!(lookups.len() > 2, "{lookups:?}");
    assert!(
        lookups.iter().all(|lookup| *lookup != endpoint(PRIMARY)),
        "the waited-on primary is never asked: {lookups:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_resent_send_when_the_old_primary_replies_late_should_complete_once_and_keep_its_link()
 {
    let f = Fixture::new().await;
    f.send_messages().await.unwrap();
    *f.cluster.route.lock().unwrap() = Some(MOVED);
    f.cluster.hold(SEND_MESSAGES_CODE);
    let answer_the_resend = async {
        eventually("the send went to the new primary", || f.sends().len() == 3).await;
        f.cluster.release_latest(SEND_MESSAGES_CODE);
    };

    let (result, ()) = tokio::join!(f.send_messages(), answer_the_resend);

    result.unwrap();
    f.cluster.release(SEND_MESSAGES_CODE);
    sleep(CALLER_TIMEOUT).await;
    let op = f.sends()[1].header.request;
    assert!(!f.driver.session.retains_operation(op));
    assert!(f.driver.links.ready_replicas().contains(&PRIMARY));
    f.send_messages().await.unwrap();
    assert_eq!(
        endpoints(&f.sends()[3..]),
        [endpoint(MOVED.primary_replica)]
    );
}

#[tokio::test(start_paused = true)]
async fn given_refusals_that_name_no_newer_view_when_retrying_should_look_the_route_up_once_per_interval()
 {
    const REFUSALS: usize = 8;
    // A partition primary names its view, a node that refuses before the
    // partition echoes the zero view of the request.
    for view in [ROUTE.view, 0] {
        let f = Fixture::new().await;
        let looked_up = Instant::now();
        f.send_messages().await.unwrap();
        let warm_lookups = f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE).len();
        f.script_sends(
            repeat_n(
                Answer::RefuseInView(IggyError::TransientNotAccepted, view),
                REFUSALS,
            )
            .chain([Answer::Commit(COMMIT)]),
        );

        f.send_messages().await.unwrap();

        let elapsed = looked_up.elapsed();
        let sends = f.sends();
        assert_eq!(sends.len(), 2 + REFUSALS);
        assert!(sends.iter().all(|send| send.endpoint == endpoint(PRIMARY)));
        let lookups = f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE).len() - warm_lookups;
        assert!(
            ROUTE_PROGRESS_INTERVAL * u32::try_from(lookups).unwrap() <= elapsed,
            "view {view}: {lookups} lookups in {elapsed:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_primary_that_refuses_in_a_newer_view_when_retrying_should_look_up_at_the_metadata_primary_and_resend_to_the_new_primary()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.driver.links.metadata_primary().unwrap();
    f.send_messages().await.unwrap();
    let warm_lookups = f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE).len();
    f.script_sends([Answer::RefuseInView(
        IggyError::TransientNotAccepted,
        MOVED.view,
    )]);
    *f.cluster.route.lock().unwrap() = Some(MOVED);
    f.cluster.script(
        &endpoint(MOVED.primary_replica),
        SEND_MESSAGES_CODE,
        [Answer::Commit(COMMIT)],
    );
    let started = Instant::now();

    f.send_messages().await.unwrap();

    assert!(
        started.elapsed() < RETRY_BACKOFF_MAX,
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        endpoints(&f.sends()),
        [
            endpoint(PRIMARY),
            endpoint(PRIMARY),
            endpoint(MOVED.primary_replica)
        ]
    );
    assert_eq!(
        endpoints(&f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)[warm_lookups..]),
        [endpoint(metadata_primary)]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_silent_metadata_primary_when_a_held_send_waits_should_ask_another_replica_for_the_route()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.driver.links.metadata_primary().unwrap();
    f.send_messages().await.unwrap();
    f.script_sends([Answer::Silence]);
    f.cluster.script(
        &endpoint(metadata_primary),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        repeat_n(Answer::Silence, 64),
    );
    *f.cluster.route.lock().unwrap() = Some(MOVED);
    f.cluster.script(
        &endpoint(MOVED.primary_replica),
        SEND_MESSAGES_CODE,
        [Answer::Commit(COMMIT)],
    );
    let started = Instant::now();

    f.send_messages().await.unwrap();

    assert!(
        started.elapsed() < 4 * ROUTE_PROGRESS_INTERVAL,
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        endpoints(&f.sends()),
        [
            endpoint(PRIMARY),
            endpoint(PRIMARY),
            endpoint(MOVED.primary_replica)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_replica_that_keeps_naming_the_old_route_when_a_held_send_waits_should_take_the_move_from_another()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.driver.links.metadata_primary().unwrap();
    assert_ne!(metadata_primary, MOVED.primary_replica);
    f.send_messages().await.unwrap();
    f.script_sends([Answer::Silence]);
    f.cluster.script(
        &endpoint(metadata_primary),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        repeat_n(route_body(ROUTE), ENDLESS),
    );
    *f.cluster.route.lock().unwrap() = Some(MOVED);
    f.cluster.script(
        &endpoint(MOVED.primary_replica),
        SEND_MESSAGES_CODE,
        [Answer::Commit(COMMIT)],
    );
    let started = Instant::now();

    f.send_messages().await.unwrap();

    assert!(
        started.elapsed() < 2 * ROUTE_PROGRESS_INTERVAL,
        "{:?}",
        started.elapsed()
    );
    assert_eq!(
        endpoints(&f.sends()),
        [
            endpoint(PRIMARY),
            endpoint(PRIMARY),
            endpoint(MOVED.primary_replica)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_replica_that_names_another_history_when_a_held_send_waits_should_keep_waiting() {
    let f = Fixture::new().await;
    f.send_messages().await.unwrap();
    f.script_sends([Answer::Silence]);
    *f.cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
        view: MOVED.view,
        primary_replica: MOVED.primary_replica,
        ..RECREATED
    });

    let result = f.send_messages().await;

    let sends = f.sends();
    assert_eq!(
        result.unwrap_err(),
        IggyError::OperationUncertain(sends[1].header.request)
    );
    assert_eq!(endpoints(&sends), [endpoint(PRIMARY), endpoint(PRIMARY)]);
}
