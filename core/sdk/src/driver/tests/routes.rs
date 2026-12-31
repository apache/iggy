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
async fn given_a_metadata_commit_above_a_cached_route_when_sending_should_look_up_again_at_the_new_watermark()
 {
    let f = Fixture::new().await;
    f.send_messages().await.unwrap();
    f.cluster
        .script(&endpoint(0), CREATE_STREAM_CODE, [Answer::Commit(COMMIT)]);
    f.call(CREATE_STREAM_CODE, RequestTarget::Metadata)
        .await
        .unwrap();
    let current = PartitionEpochRouteResponse {
        metadata_op: COMMIT,
        ..ROUTE
    };
    *f.cluster.route.lock().unwrap() = Some(current);

    f.send_messages().await.unwrap();
    f.call(GET_STREAMS_CODE, RequestTarget::Metadata)
        .await
        .unwrap();

    let lookups = f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE);
    let waits: Vec<u64> = lookups
        .iter()
        .map(|lookup| lookup.header.minimum_metadata_op)
        .collect();
    assert_eq!(waits, [0, COMMIT]);
    assert_eq!(stamped_context(&f.sends()[1]), current.context());
    let reads = f.cluster.received(GET_STREAMS_CODE);
    assert_eq!(reads[0].header.minimum_metadata_op, COMMIT);
}

#[tokio::test(start_paused = true)]
async fn given_a_route_idle_past_its_limit_when_its_primary_moved_should_look_it_up_at_the_metadata_primary_first()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.driver.links.metadata_primary().unwrap();
    assert_ne!(metadata_primary, PRIMARY);
    f.send_messages().await.unwrap();
    *f.cluster.route.lock().unwrap() = Some(MOVED);
    sleep(route_cache::ROUTE_IDLE_MAX + Duration::from_millis(1)).await;

    f.send_messages().await.unwrap();

    assert_eq!(
        endpoints(&f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)),
        [endpoint(metadata_primary), endpoint(metadata_primary)]
    );
    assert_eq!(
        endpoints(&f.sends()),
        [endpoint(PRIMARY), endpoint(MOVED.primary_replica)],
        "the old primary gets no send after the move"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_silent_metadata_primary_when_an_idle_route_needs_a_lookup_should_ask_the_next_replica()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.driver.links.metadata_primary().unwrap();
    f.send_messages().await.unwrap();
    let warm_lookups = f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE).len();
    sleep(route_cache::ROUTE_IDLE_MAX + Duration::from_millis(1)).await;
    f.cluster.script(
        &endpoint(metadata_primary),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        repeat_n(Answer::Silence, ENDLESS),
    );
    let started = Instant::now();

    f.send_messages().await.unwrap();

    assert!(
        started.elapsed() <= ROUTE_PROGRESS_INTERVAL + Duration::from_millis(1),
        "{:?}",
        started.elapsed()
    );
    let lookups = endpoints(&f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)[warm_lookups..]);
    assert_eq!(lookups.len(), 2, "{lookups:?}");
    assert_eq!(lookups[0], endpoint(metadata_primary));
    assert_ne!(lookups[1], endpoint(metadata_primary));
}

#[tokio::test(start_paused = true)]
async fn given_replicas_slower_than_their_share_when_looking_a_route_up_should_wait_for_the_last_one()
 {
    let f = Fixture::new().await;
    f.cluster.hold(GET_PARTITION_EPOCH_ROUTE_CODE);
    let answer_the_last = async {
        eventually("every replica got the lookup", || {
            f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE).len() == usize::from(REPLICAS)
        })
        .await;
        sleep(ROUTE_PROGRESS_INTERVAL + Duration::from_secs(1)).await;
        f.cluster.release_latest(GET_PARTITION_EPOCH_ROUTE_CODE);
    };

    let (result, ()) = tokio::join!(f.send_messages(), answer_the_last);

    result.unwrap();
    assert_eq!(endpoints(&f.sends()), [endpoint(PRIMARY)]);
}

#[tokio::test(start_paused = true)]
async fn given_a_route_whose_primary_keeps_answering_when_sending_past_the_idle_limit_should_not_look_it_up_again()
 {
    const SENDS: usize = 4;
    let f = Fixture::new().await;
    let between_sends = route_cache::ROUTE_IDLE_MAX / 2 + Duration::from_millis(1);

    for _ in 0..SENDS {
        f.send_messages().await.unwrap();
        sleep(between_sends).await;
    }

    assert_eq!(f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 1);
    assert_eq!(endpoints(&f.sends()), vec![endpoint(PRIMARY); SENDS]);
}

#[tokio::test(start_paused = true)]
async fn given_an_idle_route_when_its_primary_keeps_answering_for_another_partition_should_not_look_it_up_again()
 {
    const IDLE: u32 = 1;
    const BUSY: u32 = 2;
    let f = Fixture::new().await;
    let send_to = async |partition_id| {
        let target = RequestTarget::Partition(PartitionTarget {
            stream_id: &f.stream_id,
            topic_id: &f.topic_id,
            partition_id,
            context: None,
        });
        f.call(SEND_MESSAGES_CODE, target).await.unwrap();
    };
    send_to(IDLE).await;
    send_to(BUSY).await;
    let between_sends = route_cache::ROUTE_IDLE_MAX / 2 + Duration::from_millis(1);
    for _ in 0..3 {
        sleep(between_sends).await;
        send_to(BUSY).await;
    }

    send_to(IDLE).await;

    assert_eq!(f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 2);
    assert_eq!(endpoints(&f.sends()), vec![endpoint(PRIMARY); 6]);
}

#[tokio::test(start_paused = true)]
async fn given_many_cached_routes_when_an_unrelated_metadata_write_commits_should_look_up_each_route_once_more()
 {
    const TOPICS: u32 = 4;
    const PARTITIONS_PER_TOPIC: u32 = 16;
    let routes = usize::try_from(TOPICS * PARTITIONS_PER_TOPIC).unwrap();
    let f = Fixture::new().await;
    let topics: Vec<Identifier> = (1..=TOPICS)
        .map(|topic_id| Identifier::numeric(topic_id).unwrap())
        .collect();
    let send_to_each_partition = async || {
        for topic_id in &topics {
            for partition_id in 0..PARTITIONS_PER_TOPIC {
                let target = RequestTarget::Partition(PartitionTarget {
                    stream_id: &f.stream_id,
                    topic_id,
                    partition_id,
                    context: None,
                });
                f.call(SEND_MESSAGES_CODE, target).await.unwrap();
            }
        }
    };
    let lookups = || f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE);
    send_to_each_partition().await;
    assert_eq!(lookups(), routes);

    f.cluster
        .script(&endpoint(0), CREATE_STREAM_CODE, [Answer::Commit(COMMIT)]);
    f.call(CREATE_STREAM_CODE, RequestTarget::Metadata)
        .await
        .unwrap();
    *f.cluster.route.lock().unwrap() = Some(PartitionEpochRouteResponse {
        metadata_op: COMMIT,
        ..ROUTE
    });
    send_to_each_partition().await;
    assert_eq!(lookups(), 2 * routes, "one lookup more per cached route");

    send_to_each_partition().await;
    assert_eq!(
        lookups(),
        2 * routes,
        "the routes looked up again serve later sends"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_lagging_backup_when_the_metadata_primary_is_materialising_should_retry_the_route()
{
    let fixture = Fixture::new().await;
    let metadata_primary = fixture.driver.links.metadata_primary().unwrap();
    fixture.cluster.script(
        &endpoint(metadata_primary),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [Answer::Refuse(IggyError::TransientNotAccepted)],
    );
    for replica in 0..REPLICAS {
        if replica != metadata_primary {
            fixture.cluster.script(
                &endpoint(replica),
                GET_PARTITION_EPOCH_ROUTE_CODE,
                [Answer::Refuse(IggyError::TopicIdNotFound(
                    fixture.topic_id.clone(),
                    fixture.stream_id.clone(),
                ))],
            );
        }
    }

    fixture.send_messages().await.unwrap();

    let mut queried: Vec<_> = (0..REPLICAS).map(endpoint).collect();
    queried.push(endpoint(metadata_primary));
    assert_eq!(
        endpoints(&fixture.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)),
        queried
    );
    assert_eq!(fixture.sends().len(), 1);
    assert_eq!(endpoints(&fixture.sends()), [endpoint(PRIMARY)]);
}

#[tokio::test(start_paused = true)]
async fn given_a_missing_topic_on_the_metadata_primary_when_looking_up_should_return_not_found() {
    let fixture = Fixture::new().await;
    let metadata_primary = fixture.driver.links.metadata_primary().unwrap();
    let missing = IggyError::TopicIdNotFound(fixture.topic_id.clone(), fixture.stream_id.clone());
    fixture.cluster.script(
        &endpoint(metadata_primary),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [Answer::Refuse(missing.clone())],
    );

    let error = fixture.send_messages().await.unwrap_err();

    assert_eq!(error.as_code(), missing.as_code());
    assert_eq!(
        endpoints(&fixture.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)),
        [endpoint(metadata_primary)]
    );
    assert!(fixture.sends().is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_a_namespace_miss_from_a_backup_primary_when_the_metadata_primary_refuses_the_lookup_should_end_with_that_refusal()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.driver.links.metadata_primary().unwrap();
    f.script_sends([Answer::Refuse(f.missing_topic())]);
    f.cluster.script(
        &endpoint(metadata_primary),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [route_body(ROUTE), Answer::Refuse(IggyError::Unauthorized)],
    );

    let result = f.send_messages().await;

    assert_eq!(result.unwrap_err(), IggyError::Unauthorized);
    assert_eq!(endpoints(&f.sends()), [endpoint(PRIMARY)]);
    assert_eq!(
        endpoints(&f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)),
        vec![endpoint(metadata_primary); 2]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_namespace_miss_from_the_metadata_primary_when_its_roster_still_names_it_should_fail_at_once()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.route_to_metadata_primary();
    f.cluster.script(
        &endpoint(metadata_primary),
        SEND_MESSAGES_CODE,
        [Answer::Refuse(f.missing_topic())],
    );

    let result = f.send_messages().await;

    assert_eq!(result.unwrap_err(), f.missing_topic());
    assert_eq!(f.sends().len(), 1);
    assert_eq!(f.cluster.count(GET_PARTITION_EPOCH_ROUTE_CODE), 1);
    assert!(
        f.cluster
            .codes(&endpoint(metadata_primary))
            .ends_with(&[SEND_MESSAGES_CODE, GET_CLUSTER_METADATA_CODE])
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_namespace_miss_from_a_deposed_metadata_primary_when_its_roster_names_another_should_ask_another_replica()
 {
    for code in [GET_PARTITION_EPOCH_ROUTE_CODE, SEND_MESSAGES_CODE] {
        let f = Fixture::new().await;
        let deposed = f.route_to_metadata_primary();
        let elected = PRIMARY;
        f.cluster.elect(elected);
        f.cluster.script(
            &endpoint(deposed),
            code,
            [Answer::Refuse(f.missing_topic())],
        );

        f.send_messages().await.unwrap();

        assert_eq!(f.driver.links.metadata_primary(), Some(elected), "{code}");
        assert_eq!(
            endpoints(&f.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)),
            [endpoint(deposed), endpoint(elected)],
            "{code}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_backup_primary_that_keeps_missing_the_namespace_when_the_deadline_passes_should_return_58()
 {
    let f = Fixture::new().await;
    f.script_sends(repeat_n(Answer::Refuse(f.missing_topic()), ENDLESS));
    let started = Instant::now();

    let result = f.send_messages().await;

    assert_eq!(result.unwrap_err(), IggyError::TransientNotAccepted);
    assert!(started.elapsed() <= OPERATION_TIMEOUT);
    let sends = f.sends();
    assert!(sends.len() > 1);
    for send in &sends {
        assert_eq!(
            bytemuck::bytes_of(&send.header),
            bytemuck::bytes_of(&sends[0].header)
        );
    }
    let op = sends[0].header.request;
    assert_eq!(
        f.driver.abandon(op),
        Err(IggyError::OperationNotRetained(op))
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_namespace_miss_when_cancelled_during_its_roster_read_should_retain_no_operation() {
    let f = Fixture::new().await;
    let metadata_primary = f.route_to_metadata_primary();
    f.cluster.script(
        &endpoint(metadata_primary),
        SEND_MESSAGES_CODE,
        [Answer::Refuse(f.missing_topic())],
    );
    f.cluster.script(
        &endpoint(metadata_primary),
        GET_CLUSTER_METADATA_CODE,
        [Answer::Silence],
    );

    assert!(timeout(CALLER_TIMEOUT, f.send_messages()).await.is_err());

    let op = f.sends()[0].header.request;
    assert!(!f.driver.session.retains_operation(op));
    assert_eq!(
        f.cluster.codes(&endpoint(metadata_primary)).last(),
        Some(&GET_CLUSTER_METADATA_CODE)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_believed_metadata_primary_without_a_link_when_the_elected_one_misses_the_namespace_should_fail_with_that_miss()
 {
    for cached in [false, true] {
        let f = Fixture::new().await;
        if cached {
            f.send_messages().await.unwrap();
        }
        let deposed = f.driver.links.metadata_primary().unwrap();
        f.cluster.down.lock().unwrap().insert(endpoint(deposed));
        f.cluster.drop_connections(&endpoint(deposed));
        eventually("the deposed metadata primary has no link", || {
            !f.driver.links.ready_replicas().contains(&deposed)
        })
        .await;
        f.cluster.elect(PRIMARY);
        f.script_sends(repeat_n(Answer::Refuse(f.missing_topic()), ENDLESS));
        for replica in (0..REPLICAS).filter(|replica| *replica != deposed) {
            f.cluster.script(
                &endpoint(replica),
                GET_PARTITION_EPOCH_ROUTE_CODE,
                repeat_n(Answer::Refuse(f.missing_topic()), ENDLESS),
            );
        }
        let started = Instant::now();

        let result = f.send_messages().await;

        assert_eq!(result.unwrap_err(), f.missing_topic(), "cached {cached}");
        assert!(
            started.elapsed() < RETRY_BACKOFF_MAX,
            "cached {cached}: {:?}",
            started.elapsed()
        );
        assert_eq!(f.driver.links.metadata_primary(), Some(PRIMARY));
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_malformed_route_reply_when_looking_up_should_fail_without_a_frame() {
    let f = Fixture::new().await;
    f.cluster.script(
        &endpoint(0),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [Answer::Body(vec![1, 2, 3])],
    );

    let result = f.send_messages().await;

    assert_eq!(result.unwrap_err(), IggyError::InvalidFormat);
    assert!(f.sends().is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_a_new_primary_not_yet_ready_when_it_confirms_the_same_epoch_should_replay_the_original_send()
 {
    let fixture = Fixture::new().await;
    let target = PartitionEpochRouteResponse {
        configuration_epoch: 1,
        metadata_op: 21,
        ..MOVED
    };
    *fixture.cluster.route.lock().unwrap() = Some(target);
    fixture.cluster.script(
        &endpoint(target.primary_replica),
        SEND_MESSAGES_CODE,
        [Answer::Refuse(IggyError::NotPrimary)],
    );
    let confirmed = PartitionEpochRouteResponse {
        metadata_op: 23,
        ..target
    };
    fixture.cluster.script(
        &endpoint(target.primary_replica),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [
            Answer::Refuse(IggyError::TransientNotAccepted),
            route_body(confirmed),
        ],
    );
    fixture.send_messages().await.unwrap();
    let sends = fixture.sends();
    assert_eq!(endpoints(&sends), [endpoint(2), endpoint(2)]);
    assert_eq!(
        bytemuck::bytes_of(&sends[0].header),
        bytemuck::bytes_of(&sends[1].header)
    );
    assert_eq!(sends[0].body, sends[1].body);
    assert_eq!(
        endpoints(&fixture.cluster.received(GET_PARTITION_EPOCH_ROUTE_CODE)),
        [
            endpoint(0),
            endpoint(2),
            endpoint(0),
            endpoint(1),
            endpoint(2)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_silent_roster_read_after_a_namespace_miss_when_looking_a_route_up_should_ask_the_next_replica()
 {
    let f = Fixture::new().await;
    let metadata_primary = f.driver.links.metadata_primary().unwrap();
    f.cluster.script(
        &endpoint(metadata_primary),
        GET_PARTITION_EPOCH_ROUTE_CODE,
        [Answer::Refuse(f.missing_topic())],
    );
    f.cluster.script(
        &endpoint(metadata_primary),
        GET_CLUSTER_METADATA_CODE,
        [Answer::Silence],
    );
    let started = Instant::now();

    f.send_messages().await.unwrap();

    assert!(
        started.elapsed() <= ROUTE_PROGRESS_INTERVAL + Duration::from_millis(1),
        "{:?}",
        started.elapsed()
    );
    assert_eq!(endpoints(&f.sends()), [endpoint(PRIMARY)]);
}
