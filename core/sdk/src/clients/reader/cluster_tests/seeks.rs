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

/// The worker abandons a lost committing read itself, so a seek needs no abandon first.
#[tokio::test(start_paused = true)]
async fn given_a_lost_committing_reply_when_seeking_should_read_from_the_new_position() {
    const SEEK_OFFSET: u64 = 9;
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(
        &cluster,
        [Answer::Silence, served_answer(PARTITION, SEEK_OFFSET)],
    );
    script_initial_next(&cluster, &[(PARTITION, 0)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;
    let seek_start = PollingStrategy::offset(SEEK_OFFSET);

    let sought = reader.seek(PARTITION, seek_start).await;
    let resumed = timeout(request_timeout(&reader) * 3, reader.next())
        .await
        .unwrap()
        .unwrap();

    assert_eq!(sought, Ok(()));
    assert_eq!(
        partition_and_offsets(&resumed),
        (PARTITION, vec![SEEK_OFFSET])
    );
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    assert_eq!(fetches.len(), 2);
    assert_eq!(
        targets_of(&fetches[1]),
        [(PARTITION, WirePollingStrategy::offset(SEEK_OFFSET))]
    );
}

/// A seek to `Next` leaves the partition without a known start, which a poll resolves before a
/// committing fetch reads it, whatever start the reader was built with.
#[tokio::test(start_paused = true)]
async fn given_a_committing_reader_started_at_offset_0_when_a_partition_is_sought_to_next_should_read_it_again()
 {
    const RESUMED_OFFSET: u64 = 5;
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(
        &cluster,
        [
            served_answer(PARTITION, 0),
            served_answer(PARTITION, RESUMED_OFFSET),
        ],
    );
    script_initial_next(&cluster, &[(PARTITION, RESUMED_OFFSET)]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    let first = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();

    reader
        .seek(PARTITION, PollingStrategy::next())
        .await
        .unwrap();
    let resumed = timeout(POLL_TIMEOUT, reader.next()).await;

    assert_eq!(partition_and_offsets(&first), (PARTITION, vec![0]));
    let resumed = resumed
        .expect("the partition sought to next should be read again")
        .unwrap();
    assert_eq!(
        partition_and_offsets(&resumed),
        (PARTITION, vec![RESUMED_OFFSET])
    );
    assert_eq!(cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    reader.close().await.unwrap();
}

/// The commit of a read never moves the stored offset back, so only the delete lets the `Next`
/// reads after the first batch from offset 0 continue from there.
#[tokio::test(start_paused = true)]
async fn given_an_on_read_reader_past_its_first_batch_when_seeking_to_offset_0_should_replay_the_partition()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [server.read(&FIRST_BATCH), server.read_next()],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    let read = [next_batch(&mut reader).await, next_batch(&mut reader).await];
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

    let sought = reader.seek(PARTITION, PollingStrategy::first()).await;
    server.apply_deletes(&cluster);
    script_fetches(&cluster, [server.read(&FIRST_BATCH), server.read_next()]);
    let replayed = [next_batch(&mut reader).await, next_batch(&mut reader).await];

    let expected = [
        (PARTITION, FIRST_BATCH.to_vec()),
        (PARTITION, (SECOND_BATCH_START..PARTITION_END).collect()),
    ];
    assert_eq!(read.each_ref().map(partition_and_offsets), expected);
    assert_eq!(sought, Ok(()));
    assert_eq!(replayed.each_ref().map(partition_and_offsets), expected);
    assert_eq!(
        offset_resets(&cluster),
        (vec![Some(PARTITION); 2], vec![Some(PARTITION)]),
        "the start and the seek look the offset up"
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_on_read_partition_without_a_stored_offset_when_seeking_to_offset_0_should_send_the_lookup_and_no_delete()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    let server = ServerOffset::default();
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
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();

    let sought = reader.seek(PARTITION, PollingStrategy::offset(0)).await;

    assert_eq!(sought, Ok(()));
    assert_eq!(offset_resets(&cluster), (vec![Some(PARTITION)], vec![]));
}

#[tokio::test(start_paused = true)]
async fn given_a_refused_delete_when_seeking_to_offset_0_should_fail_the_seek_and_read_on_from_the_old_position()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [server.read(&FIRST_BATCH)],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    next_batch(&mut reader).await;
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [server.lookup()],
    );
    cluster.script(
        &endpoint(PRIMARY),
        DELETE_CONSUMER_OFFSET_CODE,
        [Answer::CommitRejected(
            COMMIT_OP,
            IggyError::HistoryUnavailable,
        )],
    );

    let sought = reader.seek(PARTITION, PollingStrategy::first()).await;
    script_fetches(&cluster, [server.read_next()]);
    let resumed = next_batch(&mut reader).await;

    assert_eq!(sought, Err(IggyError::HistoryUnavailable));
    assert_eq!(
        partition_and_offsets(&resumed),
        (PARTITION, (SECOND_BATCH_START..PARTITION_END).collect())
    );
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    assert_eq!(
        targets_of(&fetches[1]),
        [(
            PARTITION,
            WirePollingStrategy {
                value: SECOND_BATCH_START,
                ..WirePollingStrategy::next()
            }
        )],
        "the reader reads on from its old position"
    );
}

/// A cancelled `next()` leaves demand behind, so the fetch loop reads again after an empty
/// reply. A read from the old position that started during the store would commit after it.
#[tokio::test(start_paused = true)]
async fn given_demand_left_by_a_cancelled_next_when_a_seek_stores_should_read_its_partition_only_after_the_store_and_from_the_seek_point()
 {
    const SEEK_POINT: u64 = 1;
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [server.read_next()],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    next_batch(&mut reader).await;
    let (release, at_the_end) = gated(server.read_next());
    script_fetches(&cluster, [at_the_end]);
    start_fetch(&mut reader, &cluster, 2).await;
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);

    let (sought, reads_during_store) = tokio::join!(
        reader.seek(PARTITION, PollingStrategy::offset(SEEK_POINT)),
        async {
            sleep(RETRY_INTERVAL).await;
            release.notify_one();
            eventually("the store of the seek arrives", || {
                cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
            })
            .await;
            sleep(POLL_TIMEOUT).await;
            let reads = read_starts(&cluster).len();
            cluster.release(STORE_CONSUMER_OFFSET_CODE);
            reads
        }
    );
    start_fetch(&mut reader, &cluster, 3).await;

    assert_eq!(sought, Ok(()));
    assert_eq!(
        reads_during_store, 2,
        "no read of the partition starts while the seek stores"
    );
    assert_eq!(
        targets_of(&cluster.received(FETCH_MESSAGES_CODE)[2]),
        [(PARTITION, WirePollingStrategy::offset(SEEK_POINT))],
        "the first read after the store starts at the seek point"
    );
}

/// The seek fails before anything moves, so the batch of the read that it waited for stays.
#[tokio::test(start_paused = true)]
async fn given_a_read_in_flight_when_the_store_of_a_seek_is_refused_should_keep_its_batch_and_read_on_from_the_old_position()
 {
    const PAST_THE_END: u64 = PARTITION_END + 1;
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [server.read(&FIRST_BATCH)],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    next_batch(&mut reader).await;
    let (release, rest) = gated(server.read_next());
    script_fetches(&cluster, [rest]);
    start_fetch(&mut reader, &cluster, 2).await;
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [ServerOffset::store(PAST_THE_END - 1)],
    );

    let (sought, ()) = tokio::join!(
        reader.seek(PARTITION, PollingStrategy::offset(PAST_THE_END)),
        async {
            sleep(RETRY_INTERVAL).await;
            release.notify_one();
        }
    );
    let kept = next_batch(&mut reader).await;
    start_fetch(&mut reader, &cluster, 3).await;

    assert_eq!(
        sought.unwrap_err().as_code(),
        IggyError::InvalidOffset(PARTITION_END).as_code()
    );
    assert_eq!(
        partition_and_offsets(&kept),
        (PARTITION, (SECOND_BATCH_START..PARTITION_END).collect()),
        "the batch of the read that the seek waited for stays"
    );
    assert_eq!(
        targets_of(&cluster.received(FETCH_MESSAGES_CODE)[2]),
        [(PARTITION, next_at(PARTITION_END))],
        "the reads go on from the old position"
    );
}

/// A read at the timestamp would commit no further than the stored offset ahead, so the reads
/// after it would jump to that offset.
#[tokio::test(start_paused = true)]
async fn given_an_on_read_stored_offset_ahead_when_seeking_to_a_timestamp_should_read_from_its_offset_to_the_end()
 {
    const TIMESTAMP_US: u64 = 1_000;
    const AT_TIMESTAMP: u64 = 1;
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [server.read(&FIRST_BATCH), server.read_next()],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    next_batch(&mut reader).await;
    next_batch(&mut reader).await;
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer(PARTITION, &[AT_TIMESTAMP])],
    );

    let sought = reader
        .seek(
            PARTITION,
            PollingStrategy::timestamp(IggyTimestamp::from(TIMESTAMP_US)),
        )
        .await;
    server.apply_stores(&cluster);
    script_fetches(&cluster, [server.read_next()]);
    let resumed = next_batch(&mut reader).await;

    assert_eq!(sought, Ok(()));
    assert_eq!(stored_offsets(&cluster), [AT_TIMESTAMP - 1]);
    assert_eq!(
        partition_and_offsets(&resumed),
        (PARTITION, (AT_TIMESTAMP..PARTITION_END).collect())
    );
}

/// The empty reply of a partition that could not serve the read has the zero context, so it
/// does not show that no message lies at the timestamp.
#[tokio::test(start_paused = true)]
async fn given_an_empty_probe_reply_with_the_zero_context_when_seeking_to_a_timestamp_should_fail_the_seek_and_read_on_from_the_old_position()
 {
    const TIMESTAMP_US: u64 = 1_000;
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [server.read(&FIRST_BATCH)],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    next_batch(&mut reader).await;
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer(PARTITION, &[])],
    );

    let sought = reader
        .seek(
            PARTITION,
            PollingStrategy::timestamp(IggyTimestamp::from(TIMESTAMP_US)),
        )
        .await;
    script_fetches(&cluster, [server.read_next()]);
    let resumed = next_batch(&mut reader).await;

    assert_eq!(sought, Err(IggyError::TransientNotAccepted));
    assert_eq!(stored_offsets(&cluster), Vec::<u64>::new());
    assert_eq!(
        partition_and_offsets(&resumed),
        (PARTITION, (SECOND_BATCH_START..PARTITION_END).collect())
    );
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    assert_eq!(
        targets_of(&fetches[1]),
        [(PARTITION, next_at(SECOND_BATCH_START))],
        "the reader reads on from its old position"
    );
}

/// The server refuses a write under a history that it lost, and the last delivered message of
/// the stopped partition names that history. So the store of the seek names none.
#[tokio::test(start_paused = true)]
async fn given_a_partition_stopped_for_a_lost_history_when_seeking_to_an_offset_should_store_without_a_history_and_read_from_the_offset()
 {
    const SEEK_OFFSET: u64 = 3;
    let (mut reader, cluster) = stopped_for_a_lost_history().await;
    script_fetches(&cluster, [served_answer(PARTITION, SEEK_OFFSET)]);

    let sought = reader
        .seek(PARTITION, PollingStrategy::offset(SEEK_OFFSET))
        .await;
    let resumed = next_batch(&mut reader).await;

    assert_eq!(sought, Ok(()));
    assert_eq!(stored_offsets(&cluster), [SEEK_OFFSET - 1]);
    assert_eq!(
        stored_incarnations(&cluster),
        [INCARNATION],
        "a store without a context names the history of the route"
    );
    assert_eq!(
        partition_and_offsets(&resumed),
        (PARTITION, vec![SEEK_OFFSET])
    );
}

/// The read at the timestamp names no history, so the partition serves it from the history
/// that it has now. The store names the context of that reply, and not the lost history.
#[tokio::test(start_paused = true)]
async fn given_a_partition_stopped_for_a_lost_history_when_seeking_to_a_timestamp_should_store_under_the_history_of_the_probe_reply()
 {
    const TIMESTAMP_US: u64 = 1_000;
    const AT_TIMESTAMP: u64 = 3;
    /// Differs from the history of the route, which a store without a context names.
    const PROBED: PartitionContext = PartitionContext {
        incarnation: INCARNATION + 2,
        ..CONTEXT
    };
    let (mut reader, cluster) = stopped_for_a_lost_history().await;
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(PARTITION, &[AT_TIMESTAMP], PROBED)],
    );

    let sought = reader
        .seek(
            PARTITION,
            PollingStrategy::timestamp(IggyTimestamp::from(TIMESTAMP_US)),
        )
        .await;

    assert_eq!(sought, Ok(()));
    assert_eq!(stored_offsets(&cluster), [AT_TIMESTAMP - 1]);
    assert_eq!(stored_incarnations(&cluster), [PROBED.incarnation]);
}

/// An `OnRead` reader of [`PARTITION`] that delivered [`FIRST_BATCH`] and then stopped the
/// partition, because the server lost the history of that batch. The route names another
/// history, the one that the partition has now.
async fn stopped_for_a_lost_history() -> (PartitionReader, Arc<FakeCluster>) {
    const LOST_HISTORY: PartitionContext = PartitionContext {
        incarnation: INCARNATION + 1,
        ..CONTEXT
    };
    let (client, cluster) = connect_to_three_replicas().await;
    let (mut section, records) = served(PARTITION, &FIRST_BATCH, SECOND_BATCH_START);
    section.context = LOST_HISTORY;
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [
            sections_answer(&[(section, records)]),
            sections_answer(&[refused(PARTITION, &IggyError::HistoryUnavailable)]),
        ],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    next_batch(&mut reader).await;
    let stopped = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();
    assert_eq!(
        stopped.unwrap_err(),
        ReadError::new(Some(PARTITION), IggyError::HistoryUnavailable)
    );
    (reader, cluster)
}

/// The history that each offset store names, in order. A store without a context names the
/// history of the route.
fn stored_incarnations(cluster: &FakeCluster) -> Vec<u64> {
    cluster
        .received(STORE_CONSUMER_OFFSET_CODE)
        .iter()
        .map(|store| store.header.partition_incarnation)
        .collect()
}
