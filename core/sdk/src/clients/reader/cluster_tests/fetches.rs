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
use iggy_binary_protocol::codes::CANCEL_DEFERRED_REQUEST_CODE;
use iggy_common::MessageClient;

#[tokio::test(start_paused = true)]
async fn given_reader_options_when_reading_should_send_them_in_each_request() {
    const COUNT: u32 = 10;
    const MIN_COUNT: u32 = 3;
    const MAX_WAIT: Duration = Duration::from_secs(2);
    const MAX_BYTES: u32 = 256 * 1024;
    let options = PollOptions {
        count: COUNT,
        max_wait: IggyDuration::from(MAX_WAIT),
        min_count: MIN_COUNT,
        max_bytes: MAX_BYTES,
        commit: CommitPolicy::Manual,
    };
    let wait_us = options.max_wait.as_micros();
    let request_timeout_us = options.request_timeout().as_micros();
    let fetch_records_limit =
        MAX_BYTES - u32::try_from(FetchMessagesResponse::head_size(1)).unwrap();
    for (start, code, max_bytes) in [
        (
            PollingStrategy::next(),
            FETCH_MESSAGES_CODE,
            fetch_records_limit,
        ),
        (
            PollingStrategy::last(),
            POLL_MESSAGES_DEFERRED_CODE,
            MAX_BYTES,
        ),
    ] {
        let (client, cluster) = connect_to_three_replicas().await;
        cluster.script(
            &endpoint(PRIMARY),
            code,
            repeat_n(Answer::Silence, SILENT_READS),
        );
        let _reader = standalone(client, [PARTITION])
            .start(start)
            .options(options)
            .build()
            .await
            .unwrap();

        eventually("the first read arrives", || cluster.count(code) == 1).await;

        let body = &cluster.received(code)[0].body;
        let sent = if code == FETCH_MESSAGES_CODE {
            let (request, _) = FetchMessagesRequest::decode(body).unwrap();
            assert!(
                request
                    .targets
                    .iter()
                    .all(|target| target.max_bytes == max_bytes),
                "the whole reply fits the reservation of one reply"
            );
            (
                request.count,
                request.wait_us,
                request.min_count,
                request.max_bytes,
                request.request_timeout_us,
            )
        } else {
            let (request, _) = DeferredPollMessagesRequest::decode(body).unwrap();
            (
                request.poll.count,
                request.wait_us,
                request.min_count,
                request.max_bytes,
                request.request_timeout_us,
            )
        };
        assert_eq!(
            sent,
            (COUNT, wait_us, MIN_COUNT, max_bytes, request_timeout_us),
            "{start:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_group_member_when_reading_should_fetch_the_partitions_of_a_primary_with_one_request()
 {
    const OFFSET: u64 = 7;
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[OTHER_PARTITION, PARTITION]);
    script_fetches(&cluster, [served_answer(PARTITION, OFFSET)]);
    script_initial_next(&cluster, &[(OTHER_PARTITION, OFFSET), (PARTITION, OFFSET)]);
    let mut reader = committing(member(client)).build().await.unwrap();

    let batch = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();

    assert_eq!(partition_and_offsets(&batch), (PARTITION, vec![OFFSET]));
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    assert_eq!(fetches.len(), 1, "one committing fetch per primary");
    let request = fetch_request(&fetches[0]);
    assert!(request.auto_commit);
    assert_eq!(request.count, reader.config.options.count);
    assert_eq!(partitions_of(&fetches[0]), [OTHER_PARTITION, PARTITION]);
    let records_limit = reader.config.options.max_bytes
        - u32::try_from(FetchMessagesResponse::head_size(request.targets.len())).unwrap();
    assert_eq!(request.max_bytes, records_limit);
    assert!(
        request
            .targets
            .iter()
            .all(|target| target.max_bytes == records_limit),
        "the whole reply fits the reservation of one reply"
    );
    assert_eq!(cluster.count(POLL_MESSAGES_DEFERRED_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_store_of_a_second_target_when_a_committing_member_fetches_should_leave_its_partition_out()
 {
    const OFFSET: u64 = 7;
    let (client, cluster) = connect_to_three_replicas().await;
    script_group(&cluster, &[OTHER_PARTITION, PARTITION]);
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [
            Answer::Refuse(IggyError::TransientNotCommitted),
            Answer::Refuse(IggyError::RequestTooOld),
        ],
    );
    script_fetches(&cluster, [served_answer(OTHER_PARTITION, OFFSET)]);
    let stored = client
        .store_consumer_offset(
            &group(),
            &identifier(STREAM_ID),
            &identifier(TOPIC_ID),
            Some(PARTITION),
            OFFSET,
        )
        .await;
    let store = cluster.received(STORE_CONSUMER_OFFSET_CODE)[0]
        .header
        .request;
    assert_eq!(stored, Err(IggyError::OperationUncertain(store)));
    script_initial_next(
        &cluster,
        &[(OTHER_PARTITION, OFFSET), (PARTITION, OFFSET + 1)],
    );
    let mut reader = committing(member(client)).build().await.unwrap();

    // The lane refuses the first fetch of both targets before it leaves, so the refusal of the
    // blocked partition arrives before the batch of the other one.
    let blocked = timeout(POLL_TIMEOUT, reader.next()).await.unwrap();
    let batch = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();

    assert_eq!(
        partition_and_offsets(&batch),
        (OTHER_PARTITION, vec![OFFSET]),
        "the other target of the group fetches on"
    );
    assert_eq!(
        blocked.unwrap_err(),
        ReadError::new(
            Some(PARTITION),
            IggyError::PartitionLaneBlocked(PARTITION, store)
        ),
        "a replay of the store after a commit of its partition would move the offset back"
    );
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    assert!(
        !fetches.is_empty()
            && fetches
                .iter()
                .all(|fetch| partitions_of(fetch) == [OTHER_PARTITION]),
        "no fetch reads the blocked partition"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_blocked_partition_when_committing_through_reader_should_report_read_error_on_stream()
 {
    const OFFSET: u64 = 7;
    let (client, cluster) = connect_to_three_replicas().await;
    script_fetches(&cluster, [served_answer(PARTITION, OFFSET)]);
    let mut reader = standalone(client, [PARTITION]).build().await.unwrap();
    let batch = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();
    let checkpoint = batch.checkpoint().unwrap();

    // Another caller on the same client sends an auto_commit poll whose reply is lost,
    // blocking PARTITION's progress lane.
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [Answer::Silence],
    );
    let lost = reader
        .config
        .client
        .read()
        .await
        .poll_messages(
            &identifier(STREAM_ID),
            &identifier(TOPIC_ID),
            PARTITION,
            &Consumer::new(identifier(CONSUMER_ID)),
            &PollingStrategy::next(),
            PollOptions {
                commit: CommitPolicy::OnRead,
                ..PollOptions::default()
            },
        )
        .await;
    let Err(IggyError::FetchProgressUncertain(op)) = lost else {
        panic!("expected FetchProgressUncertain, got {lost:?}");
    };

    let commit_err = reader.commit(checkpoint).await.unwrap_err();
    assert_eq!(commit_err, IggyError::PartitionLaneBlocked(PARTITION, op));

    let stream_err = timeout(POLL_TIMEOUT, reader.next())
        .await
        .expect("stream must surface PartitionLaneBlocked instead of silently stopping")
        .unwrap_err();
    assert_eq!(
        stream_err,
        ReadError::new(
            Some(PARTITION),
            IggyError::PartitionLaneBlocked(PARTITION, op)
        )
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_parked_committing_read_when_end_wait_runs_should_cancel_it_and_stop_further_reads()
{
    let (client, cluster) = connect_to_three_replicas().await;
    let mut server = ServerOffset::default();
    script_initial_next(&cluster, &[(PARTITION, 0)]);
    cluster.hold(FETCH_MESSAGES_CODE);
    script_fetches(
        &cluster,
        [
            Answer::Refuse(IggyError::TransientNotAccepted),
            server.read(&[0, 1]),
        ],
    );
    let mut reader = committing(standalone(client, [PARTITION]))
        .start(PollingStrategy::next())
        .build()
        .await
        .unwrap();

    // Wait long enough for the committing fetch to leave the client and park on the server.
    assert!(
        timeout(Duration::from_millis(50), reader.next())
            .await
            .is_err()
    );
    eventually("committing fetch parked on primary", || {
        cluster.count(FETCH_MESSAGES_CODE) == 1
    })
    .await;

    assert!(reader.end_wait());
    // Must cancel immediately (well before the 5 s max_wait / request_timeout).
    let cancelled = timeout(Duration::from_millis(100), async {
        while cluster.count(CANCEL_DEFERRED_REQUEST_CODE) == 0 {
            sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
    assert!(
        cancelled.is_ok(),
        "end_wait() must cancel the parked committing fetch immediately, before max_wait expires"
    );

    // Release the cancelled fetch with TransientNotAccepted; no second fetch may start while
    // nobody is waiting in `next()`.
    cluster.release(FETCH_MESSAGES_CODE);
    sleep(Duration::from_millis(200)).await;
    assert_eq!(
        cluster.count(FETCH_MESSAGES_CODE),
        1,
        "no new committing fetch may start after end_wait()"
    );

    // The next `next()` re-establishes demand and fetches the batch.
    let batch = timeout(POLL_TIMEOUT, reader.next()).await.unwrap().unwrap();
    assert_eq!(partition_and_offsets(&batch), (PARTITION, vec![0, 1]));
}
