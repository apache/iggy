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

/// Lookups count against the request cap, so a partition whose lookup does not fit looks up
/// in a later turn.
#[tokio::test]
async fn given_more_lookups_than_the_request_cap_when_scheduling_should_start_only_the_cap() {
    let waiting = u32::try_from(MAX_DEFERRED_REQUESTS_PER_CONSUMER).unwrap();
    let partitions: Vec<u32> = (0..=waiting).collect();
    let (mut worker, _receiver) = worker_of(committing(
        standalone(partitions.clone()).start(PollingStrategy::offset(0)),
    ));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, partitions)));

    worker.schedule();

    assert_eq!(worker.tasks.len(), MAX_DEFERRED_REQUESTS_PER_CONSUMER);
    assert!(
        !worker.active.contains_key(&waiting),
        "a lookup above the cap waits"
    );
    worker.active[&0].task.abort();
    assert!(worker.tasks.join_next().await.unwrap().is_err());
    worker.complete(looked_up(&worker, 0, Ok(false)));
    worker.schedule();
    assert_eq!(
        worker.active[&waiting].kind,
        FetchKind::Lookup,
        "the lookup that waited starts once a request ends"
    );
}

/// A lookup waits in the progress lane of its partition as a check does, so a lane that
/// another call left blocked stops the partition as it stops a read.
#[tokio::test]
async fn given_a_lookup_refused_by_a_blocked_lane_when_completed_should_block_its_partition() {
    let (mut worker, mut receiver) = worker_of(committing(
        standalone([0]).start(PollingStrategy::offset(0)),
    ));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.schedule();

    worker.complete(looked_up(
        &worker,
        0,
        Err(IggyError::LaneBlocked(OPERATION)),
    ));

    assert_eq!(worker.shared.progress.blocked(0), Some(OPERATION));
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError::new(Some(0), IggyError::PartitionLaneBlocked(0, OPERATION))
    );
}

/// The client never reads a refused poll again, whatever its start and commit policy.
#[tokio::test]
async fn given_a_poll_refused_for_its_byte_limit_when_read_should_send_it_once_and_report_it() {
    const COUNT: u32 = 2;
    for commit in [CommitPolicy::Manual, CommitPolicy::OnRead] {
        for start in [PollingStrategy::offset(0), PollingStrategy::last()] {
            let case = format!("{commit:?} {start}");
            let (client, cluster) = connect_to_one_replica().await;
            cluster.script(
                &endpoint(0),
                POLL_MESSAGES_DEFERRED_CODE,
                [Answer::Refuse(IggyError::InvalidSizeBytes)],
            );
            let (mut worker, mut receiver) = worker_of(
                builder_on(client, Consumer::default())
                    .partitions([0])
                    .start(start)
                    .options(PollOptions {
                        count: COUNT,
                        commit,
                        ..PollOptions::default()
                    }),
            );
            assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
            worker.shared.demand.store(true, ORDERING);
            worker.schedule();
            // The fake replica holds no offset, so the start applies.
            if commit == CommitPolicy::OnRead {
                let looked_up = worker.tasks.join_next().await.unwrap().unwrap();
                worker.complete(looked_up);
                worker.schedule();
            }
            let completed = worker.tasks.join_next().await.unwrap().unwrap();
            let polls = cluster.received(POLL_MESSAGES_DEFERRED_CODE);
            assert_eq!(polls.len(), 1, "{case}");
            let request = DeferredPollMessagesRequest::decode_from(&polls[0].body).unwrap();
            // A `Last` check asks for the count of the reader too.
            assert_eq!(request.poll.count, COUNT, "{case}");
            worker.complete(completed);
            worker.flush_errors();
            assert_eq!(
                next_error(&mut receiver),
                ReadError::new(Some(0), IggyError::InvalidSizeBytes),
                "{case}"
            );
            assert_eq!(worker.position(0), start, "{case}");
            assert!(!worker.read_alone.contains(&0), "{case}");
        }
    }
}

/// The client sends no heartbeat inside a read, so the default wait stays well below the
/// 30 s operation deadline.
#[tokio::test]
async fn given_no_options_when_building_a_reader_should_wait_up_to_five_seconds() {
    let (worker, _receiver) = worker_of(standalone([0]));

    assert_eq!(
        worker.config.options,
        PollOptions::wait(IggyDuration::from(Duration::from_secs(5)))
    );
}

/// A catch-up poll whose reply is stale still ends its hold of the partition, so the
/// partition reads again and the hold of a seek finds no read of it in flight.
#[tokio::test]
async fn given_a_catch_up_poll_of_an_older_epoch_when_completed_should_end_its_hold_of_the_partition()
 {
    const LOST_FROM: u64 = 5;
    const LOST_UNTIL: u64 = 9;
    let (mut worker, _replies) = worker_of(committing(standalone([0])));
    worker.positions.insert(0, at(0, LOST_FROM));
    worker.catch_up.insert(
        0,
        CatchUp {
            until: LOST_UNTIL,
            verify_other_owner: None,
        },
    );
    let capacity = worker.reserve_recovery(0).unwrap();
    worker.spawn_poll(0, FetchKind::Alone, capacity);
    let stale = polled(
        &worker,
        FetchKind::Alone,
        at(0, LOST_FROM),
        0,
        Ok(batch(0, [LOST_FROM], LOST_UNTIL)),
    );
    worker.invalidate();

    worker.complete(stale);

    assert!(
        !worker.active.get(&0).is_some_and(Active::may_commit),
        "the hold of a seek of the partition waits for no read"
    );
    assert!(worker.is_idle(0), "the partition reads again");
}

/// A refusal that ends the membership repeats while its cause lasts. The refresh that joins
/// again waits as a retry does, not the short pause that follows a join.
#[tokio::test(start_paused = true)]
async fn given_a_read_refused_as_a_stale_client_after_a_join_when_less_than_the_retry_interval_passes_should_not_refresh()
 {
    /// Longer than the pause after a join, shorter than the retry interval.
    const WAITED: Duration = Duration::from_millis(100);
    /// The read ends after the worker applied the join.
    const READ_TIME: Duration = Duration::from_millis(1);
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, mut replies) = worker_of(builder_on(client, group()));
    assert!(ASSIGNMENT_SETTLE_PAUSE < WAITED && WAITED < worker.config.retry_interval);
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    let joined = grouped(&worker, SESSION, VERSION, vec![vec![0]]);
    worker.refreshing.spawn(async move { Ok(joined) });
    let (refuse, refused) = oneshot::channel();
    let task = worker.tasks.spawn(async move {
        sleep(READ_TIME).await;
        refused.await.expect("the test hands the refusal over")
    });
    worker.active.insert(
        0,
        Active {
            task,
            kind: FetchKind::Alone,
            fetch: worker.fetches,
            cancel: None,
        },
    );
    let refusal = polled(
        &worker,
        FetchKind::Alone,
        worker.position(0),
        0,
        Err(IggyError::StaleClient),
    );
    assert!(refuse.send(refusal).is_ok());
    let frames = || cluster.codes(&endpoint(PRIMARY)).len();
    let _worker = tokio::spawn(worker.run());
    let reported = timeout(WAITED, replies.recv()).await;
    assert!(
        matches!(reported, Ok(Some(_))),
        "the refusal reaches the application"
    );
    let frames_at_refusal = frames();

    sleep(WAITED).await;

    assert_eq!(
        frames(),
        frames_at_refusal,
        "the refresh that joins again waits for the retry interval"
    );
}
