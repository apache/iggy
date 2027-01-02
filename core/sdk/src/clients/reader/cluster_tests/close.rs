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

/// A committing fetch whose reply is lost may have stored its offset. The next read from `Next`
/// starts past the delivered messages, so the reader reads the skipped ones by offset without a
/// commit and hands them over, without an error and without an abandon by the application.
#[tokio::test(start_paused = true)]
async fn given_a_lost_committing_fetch_reply_when_the_next_read_skips_offsets_should_deliver_them_by_offset_without_a_commit()
 {
    const DELIVERED: u64 = 4;
    const SKIPPED: [u64; 3] = [5, 6, 7];
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(
        &cluster,
        [
            served_answer(PARTITION, DELIVERED),
            Answer::Silence,
            served_answer(PARTITION, SKIPPED[2]),
        ],
    );
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [
            polled_answer(PARTITION, &[DELIVERED]),
            polled_answer(PARTITION, &SKIPPED),
        ],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    let delivered = reader.next().await.unwrap();
    assert_eq!(
        partition_and_offsets(&delivered),
        (PARTITION, vec![DELIVERED])
    );

    let caught_up = timeout(request_timeout(&reader) * 3, reader.next())
        .await
        .expect("the reader reads on after a lost reply")
        .expect("a lost reply is no error of the reader");

    assert_eq!(
        partition_and_offsets(&caught_up),
        (PARTITION, SKIPPED.to_vec())
    );
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    assert_eq!(
        targets_of(&fetches[2])
            .into_iter()
            .map(|(partition, strategy)| (partition, strategy.kind))
            .collect::<Vec<_>>(),
        [(PARTITION, WirePollingStrategy::next().kind)],
        "an OnRead reader reads from the stored offset, which the server fences"
    );
    let catch_up = DeferredPollMessagesRequest::decode_from(
        &cluster.received(POLL_MESSAGES_DEFERRED_CODE)[1].body,
    )
    .unwrap();
    assert_eq!(
        (
            catch_up.poll.strategy,
            catch_up.poll.count,
            catch_up.poll.auto_commit
        ),
        (WirePollingStrategy::offset(SKIPPED[0]), 3, false)
    );
    reader.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_the_first_committing_next_reply_is_lost_when_reading_should_recover_its_messages() {
    const SKIPPED: [u64; 3] = [5, 6, 7];
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(
        &cluster,
        [Answer::Silence, served_answer(PARTITION, SKIPPED[2])],
    );
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [
            polled_answer(PARTITION, &SKIPPED[..1]),
            polled_answer(PARTITION, &SKIPPED),
        ],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .prefetch_messages(1)
        .build()
        .await
        .unwrap();

    let caught_up = timeout(request_timeout(&reader) * 3, reader.next())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(
        partition_and_offsets(&caught_up),
        (PARTITION, SKIPPED.to_vec())
    );
    reader.close().await.unwrap();
}

#[tokio::test(start_paused = true)]
async fn given_the_first_committing_next_reply_is_lost_when_closing_should_rewind_to_the_resolved_start()
 {
    for first in [0, 5] {
        let (client, cluster) = connect_to_three_replicas().await;
        script_fetches(&cluster, [Answer::Silence]);
        script_initial_next(&cluster, &[(PARTITION, first)]);
        // The server committed the read whose reply was lost.
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(PARTITION, Some(first))],
        );
        let mut reader = committing(standalone(client, [PARTITION]))
            .build()
            .await
            .unwrap();
        start_fetch(&mut reader, &cluster, 1).await;
        reader.close().await.unwrap();
        if first == 0 {
            assert_eq!(
                cluster.count(iggy_binary_protocol::codes::DELETE_CONSUMER_OFFSET_CODE),
                1
            );
            assert_eq!(stored_offsets(&cluster), Vec::<u64>::new());
        } else {
            assert_eq!(stored_offsets(&cluster), [first - 1]);
        }
    }
}

/// A lost read may never reach the server, and the server refuses a delete of a missing offset.
#[tokio::test(start_paused = true)]
async fn given_a_lost_first_read_at_offset_0_without_a_stored_offset_when_closing_should_send_no_delete()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(&cluster, [Answer::Silence]);
    script_initial_next(&cluster, &[(PARTITION, 0)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;

    reader.close().await.unwrap();

    assert_eq!(offset_resets(&cluster), (vec![Some(PARTITION)], vec![]));
    assert_eq!(stored_offsets(&cluster), Vec::<u64>::new());
}

/// The next reader resumes after the stored offset whatever its start, so the close moves the
/// offset before the batch that the application never got.
#[tokio::test(start_paused = true)]
async fn given_an_offset_start_and_an_undelivered_batch_when_closing_should_rewind_before_the_batch()
 {
    for start in [0, SECOND_BATCH_START] {
        let (client, cluster) = connect_to_three_replicas().await;
        let mut server = ServerOffset::default();
        cluster.script(
            &endpoint(PRIMARY),
            FETCH_MESSAGES_CODE,
            [server.read(&[start, start + 1])],
        );
        let mut reader = committing(standalone(client, [PARTITION]))
            .start(PollingStrategy::offset(start))
            .build()
            .await
            .unwrap();
        start_fetch(&mut reader, &cluster, 1).await;
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [server.lookup()],
        );
        cluster.script(
            &endpoint(PRIMARY),
            DELETE_CONSUMER_OFFSET_CODE,
            [server.delete()],
        );

        reader.close().await.unwrap();

        if start == 0 {
            assert_eq!(
                offset_resets(&cluster),
                (vec![Some(PARTITION); 2], vec![Some(PARTITION)]),
                "the start and the close look the offset up, and the close deletes it"
            );
            assert_eq!(stored_offsets(&cluster), Vec::<u64>::new());
        } else {
            assert_eq!(offset_resets(&cluster), (vec![Some(PARTITION)], vec![]));
            assert_eq!(stored_offsets(&cluster), [start - 1]);
        }
    }
}

/// A read from an explicit offset learns the history of its partition only from its reply, so
/// the close moves the offset before the start of a lost first read without a history.
#[tokio::test(start_paused = true)]
async fn given_an_offset_start_whose_first_reply_is_lost_when_closing_should_rewind_before_the_start()
 {
    for start in [0, SECOND_BATCH_START] {
        let cluster = close_after_a_lost_first_read(PollingStrategy::offset(start), start).await;
        // A start without a history names no known message, so the close looks the offset up.
        assert_rewound_before(&cluster, start, 2, &format!("offset {start}"));
    }
}

/// A read from past the end of the partition stores nothing, so the close leaves the offset.
#[tokio::test(start_paused = true)]
async fn given_an_offset_start_past_the_end_whose_reply_is_lost_when_closing_should_store_nothing()
{
    const PAST_END: u64 = PARTITION_END + 1;
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(&cluster, [Answer::Silence]);
    // The offset before the start lies past the last message.
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [ServerOffset::store(PAST_END - 1)],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(PAST_END))
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;

    let closed = reader.close().await;

    assert_eq!(closed, Ok(()));
    assert_eq!(stored_offsets(&cluster), Vec::<u64>::new());
    assert_eq!(offset_resets(&cluster), (vec![Some(PARTITION); 2], vec![]));
}

/// The check of a `Last` or timestamp start resolves it to the offset of its first message.
#[tokio::test(start_paused = true)]
async fn given_a_last_or_timestamp_start_whose_first_reply_is_lost_when_closing_should_rewind_to_the_resolved_start()
 {
    const TIMESTAMP_US: u64 = 1_000;
    for start in [
        PollingStrategy::last(),
        PollingStrategy::timestamp(IggyTimestamp::from(TIMESTAMP_US)),
    ] {
        for resolved in [0, SECOND_BATCH_START] {
            let cluster = close_after_a_lost_first_read(start, resolved).await;
            // The check names a known message, so only the delete at 0 looks the offset up again.
            let lookups = if resolved == 0 { 2 } else { 1 };
            assert_rewound_before(
                &cluster,
                resolved,
                lookups,
                &format!("{start} at {resolved}"),
            );
        }
    }
}

/// The seek stores the offset before its target without a history, and the close stores it
/// again after the lost first read from the target.
#[tokio::test(start_paused = true)]
async fn given_a_seek_without_a_history_whose_first_reply_is_lost_when_closing_should_store_before_it_again()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(&cluster, [Answer::Silence]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    reader
        .seek(PARTITION, PollingStrategy::offset(SECOND_BATCH_START))
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;

    reader.close().await.unwrap();

    assert_eq!(stored_offsets(&cluster), [SECOND_BATCH_START - 1; 2]);
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_fetch_in_flight_when_closing_should_rewind_over_its_batch() {
    const FIRST: u64 = 5;
    const REPLY_DELAY: Duration = Duration::from_millis(100);
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.hold(FETCH_MESSAGES_CODE);
    script_fetches(&cluster, [served_answer(PARTITION, FIRST)]);
    script_initial_next(&cluster, &[(PARTITION, FIRST)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;
    let request_timeout = request_timeout(&reader);
    let started = Instant::now();

    let (closed, ()) = tokio::join!(reader.close(), async {
        sleep(REPLY_DELAY).await;
        cluster.release(FETCH_MESSAGES_CODE);
    });

    closed.unwrap();
    assert!(
        started.elapsed() < request_timeout,
        "the close ends with the fetch, not at its deadline"
    );
    assert_eq!(
        stored_offsets(&cluster),
        [FIRST - 1],
        "the server committed a batch that the application never got"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_fetch_without_a_reply_when_closing_should_wait_for_its_deadline() {
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(&cluster, []);
    script_initial_next(&cluster, &[(PARTITION, 0)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;
    let op = cluster.received(FETCH_MESSAGES_CODE)[0].header.request;
    let request_timeout = request_timeout(&reader);
    let reader_client = reader.config.client.clone();
    let started = Instant::now();

    let closed = reader.close().await;

    assert!(
        started.elapsed() >= request_timeout,
        "the server can commit until the deadline of the fetch, so the close waits for it"
    );
    assert!(
        started.elapsed() < request_timeout * 2,
        "the close waits for one deadline only"
    );
    closed.unwrap();
    assert!(
        !reader_client.retains_operation(op),
        "the close abandons the lost fetch, so the client reads the partition again"
    );
    assert!(stored_offsets(&cluster).is_empty(), "nothing was delivered");
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_fetch_in_flight_when_the_reader_drops_should_return_at_once_and_block_its_partition()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(&cluster, []);
    script_initial_next(&cluster, &[(PARTITION, 0)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;
    let op = cluster.received(FETCH_MESSAGES_CODE)[0].header.request;
    let request_timeout = request_timeout(&reader);
    let client = reader.config.client.clone();
    let dropped = Instant::now();

    drop(reader);

    let builder = ReaderBuilder::new(
        client,
        identifier(STREAM_ID),
        identifier(TOPIC_ID),
        Consumer::new(identifier(CONSUMER_ID)),
        None,
    )
    .partitions([PARTITION]);
    let mut next_reader = committing(builder).build().await.unwrap();
    let blocked = timeout(POLL_TIMEOUT, next_reader.next()).await.unwrap();
    assert_eq!(
        blocked.unwrap_err(),
        ReadError::new(
            Some(PARTITION),
            IggyError::PartitionLaneBlocked(PARTITION, op)
        ),
        "the server can still commit the dropped fetch"
    );
    assert!(
        dropped.elapsed() < request_timeout,
        "the drop blocks the partition before the deadline of its fetch"
    );
    assert_eq!(cluster.count(FETCH_MESSAGES_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_fetch_in_flight_when_the_epoch_changes_should_hand_over_its_batch() {
    const FIRST: u64 = 5;
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.hold(FETCH_MESSAGES_CODE);
    script_fetches(&cluster, [served_answer(PARTITION, FIRST)]);
    script_initial_next(&cluster, &[(PARTITION, FIRST)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;

    reader.shared.epoch.fetch_add(1, ORDERING);
    cluster.release(FETCH_MESSAGES_CODE);
    let read = timeout(TEST_BUDGET, reader.next()).await;

    assert!(
        matches!(&read, Ok(Ok(batch)) if partition_and_offsets(batch) == (PARTITION, vec![FIRST])),
        "the server committed this batch, so a new epoch must not drop it: {read:?}"
    );
}

/// A signed-in client of three ready replicas. Replica 0 is the metadata primary, and
/// `PRIMARY` leads every partition.
/// A committing read refused for its permission can have stored its offset before the refusal,
/// in the current fetch state or an older one, so the close rewinds before its start.
#[tokio::test(start_paused = true)]
async fn given_a_committing_read_refused_for_its_permission_when_closing_should_rewind_before_its_start()
 {
    for older_epoch in [false, true] {
        let (client, cluster) = connect_to_three_replicas().await;
        if older_epoch {
            cluster.hold(FETCH_MESSAGES_CODE);
        }
        cluster.script(
            &endpoint(PRIMARY),
            FETCH_MESSAGES_CODE,
            [Answer::Refuse(IggyError::Unauthorized)],
        );
        let mut reader = committing(standalone(client, [PARTITION]))
            .start(PollingStrategy::offset(SECOND_BATCH_START))
            .build()
            .await
            .unwrap();
        start_fetch(&mut reader, &cluster, 1).await;
        if older_epoch {
            reader.shared.epoch.fetch_add(1, ORDERING);
            cluster.release(FETCH_MESSAGES_CODE);
        }
        // The server committed the read before it refused it.
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(PARTITION, Some(SECOND_BATCH_START))],
        );

        reader.close().await.unwrap();

        assert_rewound_before(
            &cluster,
            SECOND_BATCH_START,
            2,
            &format!("older epoch: {older_epoch}"),
        );
    }
}

/// Reads [`PARTITION`] from `start` with a check that resolves it to `resolved`, loses the reply
/// of the first committing read and closes. The lookup of the close finds the offset that the
/// lost read committed.
async fn close_after_a_lost_first_read(start: PollingStrategy, resolved: u64) -> Arc<FakeCluster> {
    let (client, cluster) = connect_to_three_replicas().await;
    // A server stamps the history of the partition on each reply, so the check names a message
    // of a known history.
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[resolved], CONTEXT)],
    );
    script_fetches(&cluster, [Answer::Silence]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(start)
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(resolved))],
    );
    reader.close().await.unwrap();
    cluster
}

/// After `lookups` lookups, the close stored the offset before `resolved`, or deleted it at 0.
fn assert_rewound_before(cluster: &FakeCluster, resolved: u64, lookups: usize, case: &str) {
    let (looked_up, deleted) = offset_resets(cluster);
    assert_eq!(looked_up, vec![Some(PARTITION); lookups], "{case}");
    if let Some(before) = resolved.checked_sub(1) {
        assert_eq!(stored_offsets(cluster), [before], "{case}");
        assert!(deleted.is_empty(), "{case}");
    } else {
        assert!(stored_offsets(cluster).is_empty(), "{case}");
        assert_eq!(deleted, [Some(PARTITION)], "{case}");
    }
}
