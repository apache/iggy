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

/// Lets the reader take a reply that the cluster already sent. Shorter than `RETRY_INTERVAL`, so
/// no retry starts in it.
const REPLY_STEP: Duration = Duration::from_millis(1);

/// A seek dropped once its store is on the wire still holds the reads of its partition until
/// the store ends, and then moves, so the close goes after it.
#[tokio::test(start_paused = true)]
async fn given_a_seek_dropped_while_its_store_is_on_the_wire_when_the_store_ends_should_move_the_reader_and_let_the_close_follow()
 {
    const SEEK_POINT: u64 = 1;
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
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    tokio::select! {
        sought = reader.seek(PARTITION, PollingStrategy::offset(SEEK_POINT)) => {
            panic!("the store of the seek is held, yet the seek ended with {sought:?}");
        }
        () = eventually("the store of the seek arrives", || {
            cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
        }) => {}
    }
    script_fetches(&cluster, [server.read(&[SEEK_POINT])]);
    let reads_before = read_starts(&cluster).len();

    // The cancelled call leaves demand behind, which the hold keeps from reading.
    let waited = timeout(POLL_TIMEOUT, reader.next()).await;
    assert!(
        waited.is_err(),
        "no batch arrives while the store is on the wire"
    );
    assert_eq!(
        read_starts(&cluster).len(),
        reads_before,
        "no read of the partition starts while the store is on the wire"
    );
    cluster.release(STORE_CONSUMER_OFFSET_CODE);
    let resumed = next_batch(&mut reader).await;
    let closed = reader.close().await;

    assert_eq!(
        partition_and_offsets(&resumed),
        (PARTITION, vec![SEEK_POINT])
    );
    assert_eq!(
        targets_of(&cluster.received(FETCH_MESSAGES_CODE)[1]),
        [(PARTITION, WirePollingStrategy::offset(SEEK_POINT))],
        "the first read after the store starts at the seek point"
    );
    assert_eq!(closed, Ok(()));
    assert_eq!(stored_offsets(&cluster), [SEEK_POINT - 1]);
}

/// A seek dropped once its store is on the wire moves in the background and replaces the queued
/// batch of its partition. The close then keeps the store of the seek, and does not rewind
/// before that batch, which would skip the messages between the seek point and the batch.
#[tokio::test(start_paused = true)]
async fn given_a_queued_batch_when_a_dropped_seek_moves_in_the_background_should_close_without_rewinding_before_it()
 {
    const QUEUED_START: u64 = 10;
    const SEEK_POINT: u64 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    let (mut header, records) = served(
        PARTITION,
        &[QUEUED_START, QUEUED_START + 1],
        QUEUED_START + 2,
    );
    // A server stamps the history of the partition on each section.
    header.context = CONTEXT;
    let (queued, queued_answer) = gated(sections_answer(&[(header, records)]));
    script_fetches(&cluster, [queued_answer]);
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(QUEUED_START))
        .build()
        .await
        .unwrap();
    // The application asks once and drops the call, so the batch stays queued.
    start_fetch(&mut reader, &cluster, 1).await;
    queued.notify_one();
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    tokio::select! {
        sought = reader.seek(PARTITION, PollingStrategy::offset(SEEK_POINT)) => {
            panic!("the store of the seek is held, yet the seek ended with {sought:?}");
        }
        () = eventually("the store of the seek arrives", || {
            cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
        }) => {}
    }

    let mut closing = std::pin::pin!(reader.close());
    tokio::select! {
        result = &mut closing => panic!("close returned before the seek settled: {result:?}"),
        () = tokio::time::sleep(Duration::from_secs(11)) => {}
    }
    cluster.release(STORE_CONSUMER_OFFSET_CODE);
    let closed = closing.await;

    assert_eq!(closed, Ok(()));
    assert_eq!(
        stored_offsets(&cluster),
        [SEEK_POINT - 1],
        "the close keeps the store of the seek"
    );
}

/// A seek store with an unknown outcome can have moved the stored offset. The seek fails, the
/// next read reads by offset and skips no message, and a later seek and the close still write.
#[tokio::test(start_paused = true)]
async fn given_a_seek_store_with_an_unknown_outcome_when_reading_on_should_skip_no_message_and_keep_later_writes_working()
 {
    const SEEK_POINT: u64 = 3;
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
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );

    let sought = reader
        .seek(PARTITION, PollingStrategy::offset(SEEK_POINT))
        .await;
    // The store can have landed, so the reader reads by offset from where it was.
    script_fetches(
        &cluster,
        [sections_answer(&[served(
            PARTITION,
            &[SECOND_BATCH_START, SEEK_POINT],
            SEEK_POINT + 1,
        )])],
    );
    let recovered = next_batch(&mut reader).await;
    let later = reader
        .seek(PARTITION, PollingStrategy::offset(SECOND_BATCH_START))
        .await;
    let closed = reader.close().await;

    assert!(
        matches!(sought, Err(IggyError::OperationUncertain(_))),
        "{sought:?}"
    );
    assert_eq!(
        partition_and_offsets(&recovered),
        (PARTITION, vec![SECOND_BATCH_START, SEEK_POINT]),
        "the next read skips no message"
    );
    assert_eq!(later, Ok(()));
    assert_eq!(closed, Ok(()));
}

/// A seek before the first read follows the stored offset, so it looks that offset up before its
/// store. The store has an unknown outcome and lands. The reader reads on after the offset from
/// before the seek, and the first `Next` read that finds the moved offset reads the skipped
/// messages again.
#[tokio::test(start_paused = true)]
async fn given_a_seek_before_the_first_read_whose_store_has_an_unknown_outcome_when_reading_should_skip_no_message()
 {
    const STORED: u64 = 0;
    const SEEK_POINT: u64 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(STORED))],
    );
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );

    let sought = reader
        .seek(PARTITION, PollingStrategy::offset(SEEK_POINT))
        .await;
    // The store landed. The first read serves one message, and the next `Next` read starts
    // after the stored offset.
    script_fetches(
        &cluster,
        [
            served_answer(PARTITION, STORED + 1),
            served_answer(PARTITION, SEEK_POINT),
        ],
    );
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer(PARTITION, &[STORED + 2, SEEK_POINT])],
    );
    // A first read from another position fails the wait with its reason, before the batch
    // times out.
    let ((), first) = tokio::join!(
        eventually(
            "the first read starts after the offset stored before the seek",
            || {
                cluster
                    .received(FETCH_MESSAGES_CODE)
                    .first()
                    .is_some_and(|fetch| {
                        targets_of(fetch) == [(PARTITION, WirePollingStrategy::offset(STORED + 1))]
                    })
            }
        ),
        next_batch(&mut reader)
    );
    let second = next_batch(&mut reader).await;

    assert!(
        matches!(sought, Err(IggyError::OperationUncertain(_))),
        "{sought:?}"
    );
    assert_eq!(
        [
            partition_and_offsets(&first),
            partition_and_offsets(&second)
        ],
        [
            (PARTITION, vec![STORED + 1]),
            (PARTITION, vec![STORED + 2, SEEK_POINT])
        ],
        "the reads skip no message"
    );
}

/// A `Last` start whose lookup found no stored offset takes a seek whose store has an unknown
/// outcome. The close before any read deletes what the store may have left, so a restart
/// applies the start again.
#[tokio::test(start_paused = true)]
async fn given_a_last_start_without_a_stored_offset_when_a_seek_store_has_an_unknown_outcome_should_restore_the_empty_offset_at_the_close()
 {
    const SEEK_POINT: u64 = 3;
    let (client, cluster) = connect_to_three_replicas().await;
    // The check of the start waits, so the position stays `Last`.
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        repeat_n(Answer::Silence, SILENT_READS),
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::last())
        .build()
        .await
        .unwrap();
    eventually("the lookup of the start", || {
        cluster.count(GET_CONSUMER_OFFSET_CODE) == 1
    })
    .await;
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );

    let sought = reader
        .seek(PARTITION, PollingStrategy::offset(SEEK_POINT))
        .await;
    // The store landed.
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(SEEK_POINT - 1))],
    );
    let closed = reader.close().await;

    assert!(
        matches!(sought, Err(IggyError::OperationUncertain(_))),
        "{sought:?}"
    );
    assert_eq!(closed, Ok(()));
    assert_eq!(
        offset_resets(&cluster),
        (vec![Some(PARTITION); 3], vec![Some(PARTITION)]),
        "the start, the seek and the close look the offset up, and the close deletes it"
    );
    assert_eq!(stored_offsets(&cluster), [SEEK_POINT - 1]);
}

/// An offset start whose lookup found no stored offset takes a seek back, and its store has an
/// unknown outcome. A close before any batch of the partition arrived deletes what the store may
/// have left, so a restart applies the start again and does not read before it. A queued batch
/// still decides the rewind: the close stores the offset before it and deletes nothing.
#[tokio::test(start_paused = true)]
async fn given_an_offset_start_without_a_stored_offset_when_a_backward_seek_store_has_an_unknown_outcome_should_restore_the_empty_offset_at_the_close()
 {
    const START: u64 = 3;
    const SEEK_POINT: u64 = 1;
    for queued in [false, true] {
        let (client, cluster) = connect_to_three_replicas().await;
        let mut reader = committing(standalone(client, [PARTITION]))
            .start(PollingStrategy::offset(START))
            .build()
            .await
            .unwrap();
        eventually("the lookup of the start", || {
            cluster.count(GET_CONSUMER_OFFSET_CODE) == 1
        })
        .await;
        cluster.script(
            &endpoint(PRIMARY),
            STORE_CONSUMER_OFFSET_CODE,
            [Answer::Silence],
        );

        let sought = reader
            .seek(PARTITION, PollingStrategy::offset(SEEK_POINT))
            .await;
        if queued {
            // The partition reads on from the start, and the application takes nothing.
            script_fetches(&cluster, [served_answer(PARTITION, START)]);
            start_fetch(&mut reader, &cluster, 1).await;
        }
        // The store landed.
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(PARTITION, Some(SEEK_POINT - 1))],
        );
        let closed = reader.close().await;

        assert!(
            matches!(sought, Err(IggyError::OperationUncertain(_))),
            "queued: {queued}: {sought:?}"
        );
        assert_eq!(closed, Ok(()), "queued: {queued}");
        if queued {
            assert_eq!(
                offset_resets(&cluster),
                (vec![Some(PARTITION); 2], Vec::new()),
                "the start and the seek look the offset up, and the close deletes nothing"
            );
            assert_eq!(stored_offsets(&cluster), [SEEK_POINT - 1, START - 1]);
        } else {
            assert_eq!(
                offset_resets(&cluster),
                (vec![Some(PARTITION); 3], vec![Some(PARTITION)]),
                "the start, the seek and the close look the offset up, and the close deletes it"
            );
            assert_eq!(stored_offsets(&cluster), [SEEK_POINT - 1]);
        }
    }
}

/// A seek to `First` before the first read deletes the stored offset, and the delete has an
/// unknown outcome. The close before any delivery stores that offset again, also when it would
/// find none, so a restart resumes after it and not at offset 0.
#[tokio::test(start_paused = true)]
async fn given_a_stored_offset_when_a_seek_to_first_deletes_it_with_an_unknown_outcome_should_store_it_again_at_the_close()
 {
    const STORED: u64 = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    let mut reader = committing(standalone(client, [PARTITION]))
        .build()
        .await
        .unwrap();
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(PARTITION, Some(STORED))],
    );
    cluster.script(
        &endpoint(PRIMARY),
        DELETE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );

    // The delete lands, so a later lookup finds no offset.
    let sought = reader.seek(PARTITION, PollingStrategy::first()).await;
    let closed = reader.close().await;

    assert!(
        matches!(sought, Err(IggyError::OperationUncertain(_))),
        "{sought:?}"
    );
    assert_eq!(closed, Ok(()));
    assert_eq!(stored_offsets(&cluster), [STORED]);
}

/// A backward seek after a delivery stores before its point with an unknown outcome. The close
/// stores the last delivered message again, so a restart does not deliver the read messages
/// again.
#[tokio::test(start_paused = true)]
async fn given_delivered_messages_when_a_backward_seek_store_has_an_unknown_outcome_should_store_the_last_delivered_offset_at_the_close()
 {
    const SEEK_POINT: u64 = 1;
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
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );

    let sought = reader
        .seek(PARTITION, PollingStrategy::offset(SEEK_POINT))
        .await;
    let closed = reader.close().await;

    assert!(
        matches!(sought, Err(IggyError::OperationUncertain(_))),
        "{sought:?}"
    );
    assert_eq!(closed, Ok(()));
    assert_eq!(
        stored_offsets(&cluster),
        [SEEK_POINT - 1, FIRST_BATCH[FIRST_BATCH.len() - 1]]
    );
}

/// A seek store with an unknown outcome can have landed. A batch that waited in the reader then
/// records its commit again when the application takes it, as if the server still stored its
/// end. The close stores the last delivered message all the same, so the offset of the seek
/// does not stay.
#[tokio::test(start_paused = true)]
async fn given_a_seek_store_with_an_unknown_outcome_when_a_queued_batch_is_taken_before_the_close_should_store_the_last_delivered_offset()
 {
    const SEEK_POINT: u64 = 1;
    const QUEUED: [u64; 2] = [SECOND_BATCH_START, SECOND_BATCH_START + 1];
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [server.read(&FIRST_BATCH), server.read(&QUEUED)],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(0))
        .build()
        .await
        .unwrap();
    next_batch(&mut reader).await;
    // The dropped call leaves its batch in the reader.
    start_fetch(&mut reader, &cluster, 2).await;
    sleep(REPLY_STEP).await;
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence],
    );

    let sought = reader
        .seek(PARTITION, PollingStrategy::offset(SEEK_POINT))
        .await;
    let queued = next_batch(&mut reader).await;
    let closed = reader.close().await;

    assert!(
        matches!(sought, Err(IggyError::OperationUncertain(_))),
        "{sought:?}"
    );
    assert_eq!(partition_and_offsets(&queued), (PARTITION, QUEUED.to_vec()));
    assert_eq!(closed, Ok(()));
    assert_eq!(
        stored_offsets(&cluster),
        [SEEK_POINT - 1, QUEUED[QUEUED.len() - 1]]
    );
}

/// A committing read that lost its reply can have stored an offset past a batch that still
/// waits in the reader. That batch records its commit again when the application takes it. The
/// close stores the last delivered message all the same, so the next reader skips nothing.
#[tokio::test(start_paused = true)]
async fn given_a_lost_committing_fetch_when_a_queued_batch_is_taken_before_the_close_should_store_the_last_delivered_offset()
 {
    const DELIVERED: u64 = 0;
    const QUEUED: u64 = DELIVERED + 1;
    const ANSWERED_FETCHES: usize = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    script_initial_next(&cluster, &[(PARTITION, DELIVERED)]);
    script_fetches(
        &cluster,
        [
            served_answer(PARTITION, DELIVERED),
            served_answer(PARTITION, QUEUED),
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
    // The dropped call leaves its batch in the reader.
    start_fetch(&mut reader, &cluster, ANSWERED_FETCHES).await;
    sleep(REPLY_STEP).await;
    let request_timeout = request_timeout(&reader);
    let asked = Instant::now();
    // A batch in the reader while the application asks for one takes a race between the two,
    // so the test sets that state. The read that it starts gets no reply.
    reader.shared.demand.store(true, ORDERING);
    reader.shared.progress.wake.notify_one();
    eventually("the read without a reply starts", || {
        cluster.count(FETCH_MESSAGES_CODE) > ANSWERED_FETCHES
    })
    .await;
    // The loss forgets the commit record of the delivered message, and the read goes again only
    // after `RETRY_INTERVAL`.
    timeout(TEST_BUDGET, async {
        while reader.shared.progress.last_committed(PARTITION).is_some() {
            sleep(REPLY_STEP).await;
        }
    })
    .await
    .expect("the read loses its reply");
    assert!(
        asked.elapsed() >= request_timeout,
        "the reader lost the read before its deadline"
    );

    let queued = reader.next().await.unwrap();
    reader.close().await.unwrap();

    assert_eq!(partition_and_offsets(&queued), (PARTITION, vec![QUEUED]));
    assert_eq!(stored_offsets(&cluster), [QUEUED]);
}

/// A rewind store of the close with an unknown outcome fails the close, which abandons it on the
/// client, so a later write of the partition on the same client goes out.
#[tokio::test(start_paused = true)]
async fn given_a_close_rewind_with_an_unknown_outcome_when_closing_should_fail_and_release_the_partition()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    cluster.script(
        &endpoint(PRIMARY),
        FETCH_MESSAGES_CODE,
        [server.read(&[SECOND_BATCH_START, SECOND_BATCH_START + 1])],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::offset(SECOND_BATCH_START))
        .build()
        .await
        .unwrap();
    start_fetch(&mut reader, &cluster, 1).await;
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence, Answer::Commit(COMMIT_OP)],
    );
    let client = reader.config.client.clone();

    let closed = reader.close().await;
    let later = client
        .read()
        .await
        .store_consumer_offset(
            &Consumer::new(identifier(CONSUMER_ID)),
            &identifier(STREAM_ID),
            &identifier(TOPIC_ID),
            Some(PARTITION),
            SECOND_BATCH_START - 1,
        )
        .await;

    assert!(
        matches!(closed, Err(IggyError::OperationUncertain(_))),
        "{closed:?}"
    );
    assert_eq!(later, Ok(()), "the close abandoned its write on the client");
    assert_eq!(stored_offsets(&cluster), [SECOND_BATCH_START - 1; 2]);
}

/// A refused delete leaves the offset on the server, so the reader keeps its record of it, and
/// the close finds the last delivered message stored.
#[tokio::test(start_paused = true)]
async fn given_a_refused_delete_when_seeking_to_offset_0_should_keep_the_commit_record_for_the_close()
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
    let closed = reader.close().await;

    assert_eq!(sought, Err(IggyError::HistoryUnavailable));
    assert_eq!(closed, Ok(()));
    assert!(
        stored_offsets(&cluster).is_empty(),
        "the close stores the delivered offset again only after a lost record"
    );
}
