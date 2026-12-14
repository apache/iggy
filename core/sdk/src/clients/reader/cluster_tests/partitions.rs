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

const MOVED_PRIMARY: u8 = 2;

const MOVED_VIEW: u32 = 1;

/// A lookup commits nothing, so a lookup whose reply is lost only runs again.
#[tokio::test(start_paused = true)]
async fn given_a_lookup_whose_reply_is_lost_when_reading_should_look_up_again_and_read_from_the_start()
 {
    const START: u64 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );
    script_fetches(&cluster, [served_answer(PARTITION, START)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(START))
        .build()
        .await
        .unwrap();

    let mut errors = Vec::new();
    let batch = timeout(TEST_BUDGET, async {
        loop {
            match reader.next().await {
                Ok(batch) => return batch,
                Err(error) => errors.push(error),
            }
        }
    })
    .await
    .unwrap();

    assert_eq!(partition_and_offsets(&batch), (PARTITION, vec![START]));
    assert_eq!(offset_resets(&cluster), (vec![Some(PARTITION); 2], vec![]));
    assert!(
        errors.iter().all(|error| !matches!(
            error.error,
            IggyError::FetchProgressUncertain(_) | IggyError::PartitionLaneBlocked(..)
        )),
        "a lost lookup is no lost read: {errors:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_refused_beside_a_served_one_when_a_fetch_completes_should_deliver_the_served_batch()
 {
    const OFFSET: u64 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[OTHER_PARTITION, PARTITION]);
    let not_owned = IggyError::ConsumerGroupPartitionNotOwned(u128::default(), PARTITION);
    script_fetches(
        &cluster,
        [sections_answer(&[
            served(OTHER_PARTITION, &[OFFSET], OFFSET + 1),
            refused(PARTITION, &not_owned),
        ])],
    );
    let mut reader = member(client).build().await.unwrap();

    let batch = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();
    let after = timeout(POLL_TIMEOUT, reader.next()).await;

    assert_eq!(
        partition_and_offsets(&batch),
        (OTHER_PARTITION, vec![OFFSET]),
        "a partition that the member no longer owns keeps the batch of another one"
    );
    assert!(
        after.is_err(),
        "the member resyncs a partition that it does not own without an error: {after:?}"
    );
}

/// A partition that the server keeps refusing to the member is no leave. The member reports one
/// error at the limit and reads on, so a later read that the server serves arrives without a
/// seek.
#[tokio::test(start_paused = true)]
async fn given_a_partition_not_owned_past_the_limit_when_the_server_serves_it_again_should_deliver_it_without_a_seek()
 {
    const OFFSET: u64 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[PARTITION]);
    let not_owned = IggyError::ConsumerGroupPartitionNotOwned(u128::default(), PARTITION);
    let refusals = usize::try_from(MAX_LASTING_REFUSALS).unwrap();
    script_fetches(
        &cluster,
        repeat_n(sections_answer(&[refused(PARTITION, &not_owned)]), refusals).chain(once(
            sections_answer(&[served(PARTITION, &[OFFSET], OFFSET + 1)]),
        )),
    );
    let mut reader = member(client).build().await.unwrap();

    let reported = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();
    let batch = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();

    assert_eq!(
        reported.map(|_| ()),
        Err(ReadError::new(Some(PARTITION), not_owned))
    );
    assert_eq!(partition_and_offsets(&batch), (PARTITION, vec![OFFSET]));
}

#[tokio::test(start_paused = true)]
async fn given_a_partition_without_history_when_read_should_stop_it_until_a_seek() {
    const OFFSET: u64 = 3;
    const SEEK_OFFSET: u64 = 11;
    let (client, cluster) = connect_to_three_replicas().await;
    // The first reply gives the partition a position in its history, which the second loses.
    let (mut section, records) = served(PARTITION, &[OFFSET], OFFSET + 1);
    section.context = CONTEXT;
    script_fetches(
        &cluster,
        [
            sections_answer(&[(section, records)]),
            sections_answer(&[
                served(OTHER_PARTITION, &[OFFSET], OFFSET + 1),
                refused(PARTITION, &IggyError::HistoryUnavailable),
            ]),
            Answer::Silence,
            served_answer(PARTITION, SEEK_OFFSET),
        ],
    );
    let mut reader = standalone(client, [OTHER_PARTITION, PARTITION])
        .build()
        .await
        .unwrap();

    timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();
    let batch = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();
    let stopped = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();
    eventually("the next fetch starts", || {
        cluster.count(FETCH_MESSAGES_CODE) == 3
    })
    .await;
    reader
        .seek(PARTITION, PollingStrategy::offset(SEEK_OFFSET))
        .await
        .unwrap();
    let resumed = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();

    assert_eq!(
        partition_and_offsets(&batch),
        (OTHER_PARTITION, vec![OFFSET]),
        "a refused partition keeps the batch of another one"
    );
    assert_eq!(
        stopped.unwrap_err(),
        ReadError::new(Some(PARTITION), IggyError::HistoryUnavailable)
    );
    assert_eq!(
        partition_and_offsets(&resumed),
        (PARTITION, vec![SEEK_OFFSET])
    );
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    assert_eq!(
        partitions_of(&fetches[2]),
        [OTHER_PARTITION],
        "a stopped partition reads nothing"
    );
    assert_eq!(
        targets_of(&fetches[3]),
        [(PARTITION, WirePollingStrategy::offset(SEEK_OFFSET))]
    );
}

#[tokio::test(start_paused = true)]
async fn given_two_partitions_of_one_primary_when_one_moves_should_fetch_both_with_one_request_and_regroup()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    // The reply waits until the route moved, so the refresh that it starts sees the move.
    cluster.hold(FETCH_MESSAGES_CODE);
    script_fetches(
        &cluster,
        [sections_answer(&[refused(
            PARTITION,
            &IggyError::NotPrimary,
        )])],
    );
    cluster.script(
        &endpoint(MOVED_PRIMARY),
        FETCH_MESSAGES_CODE,
        repeat_n(Answer::Silence, SILENT_READS),
    );
    let _reader = standalone(client, [OTHER_PARTITION, PARTITION])
        .build()
        .await
        .unwrap();
    eventually("the first fetch arrives", || {
        cluster.count(FETCH_MESSAGES_CODE) == 1
    })
    .await;
    let first = cluster.received(FETCH_MESSAGES_CODE).remove(0);

    *cluster.route.lock().unwrap() = Some(route_to(MOVED_PRIMARY, MOVED_VIEW));
    cluster.release(FETCH_MESSAGES_CODE);

    assert_eq!(
        (first.endpoint.clone(), partitions_of(&first)),
        (endpoint(PRIMARY), vec![OTHER_PARTITION, PARTITION]),
        "one fetch reads the partitions of one primary"
    );
    eventually("the moved partition fetches from its new primary", || {
        cluster.received(FETCH_MESSAGES_CODE).iter().any(|fetch| {
            fetch.endpoint == endpoint(MOVED_PRIMARY) && partitions_of(fetch).contains(&PARTITION)
        })
    })
    .await;
}
