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
#[expect(clippy::cast_possible_truncation, reason = "SLOTS is 32")]
async fn byte_and_message_reservations_cover_inflight_and_queued_replies() {
    const BATCH_COUNT: u32 = 10;
    const REPLY_BYTES: u32 = 1024;
    const SLOTS: usize = 32;
    const PARTITIONS: u32 = SLOTS as u32 + 2;
    for (bytes, messages) in [
        (REPLY_BYTES * SLOTS as u32, BATCH_COUNT * PARTITIONS),
        (REPLY_BYTES * PARTITIONS, BATCH_COUNT * SLOTS as u32),
    ] {
        let (mut worker, mut receiver) = worker_of(
            standalone(0..PARTITIONS)
                .options(PollOptions {
                    count: BATCH_COUNT,
                    max_bytes: REPLY_BYTES,
                    ..PollOptions::default()
                })
                .prefetch_bytes(bytes)
                .prefetch_messages(messages),
        );
        assert_eq!(worker.config.slots, SLOTS);
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        assert!(worker.apply(assigned(
            &worker,
            SESSION,
            VERSION,
            (0..PARTITIONS).collect::<Vec<_>>()
        )));
        worker.schedule();
        assert_eq!(worker.tasks.len(), SLOTS, "reserve before sending");
        assert_eq!(worker.capacity.available_permits(), 0);
        fail_reads(&mut worker).await;
        worker.flush_errors();
        assert_eq!(
            receiver.len(),
            SLOTS,
            "completed failures retain their bounded queue reservations"
        );
        worker.schedule();
        assert!(
            worker.tasks.is_empty(),
            "a stalled application stops new fetches"
        );
        drop(receiver.recv().await.unwrap());
        worker.retry_at.clear();
        worker.schedule();
        assert_eq!(
            worker.tasks.len(),
            1,
            "draining releases exactly one full-batch reservation"
        );
        fail_reads(&mut worker).await;
        worker.invalidate();
        worker.report(ReadError::new(None, IggyError::Disconnected));
        worker.flush_errors();
        assert_eq!(
            worker.pending_errors.len(),
            1,
            "an error waits for a slot under backpressure"
        );
        let mut stale = Vec::with_capacity(SLOTS - 1);
        for _ in 1..SLOTS {
            let reply = receiver.recv().await.unwrap();
            assert_ne!(reply.epoch, worker.epoch);
            stale.push(reply);
        }
        let reported = receiver.recv().await.unwrap();
        assert_eq!(reported.epoch, worker.epoch);
        assert!(matches!(
            reported.result,
            Err(Refusal {
                error: ReadError {
                    partition_id: None,
                    error: IggyError::Disconnected,
                    ..
                },
                ..
            })
        ));
        drop((stale, reported));
        worker.flush_errors();
        let error = next_error(&mut receiver);
        assert!(
            error.partition_id.is_some() && error.error == IggyError::CannotReadMessage,
            "the error of a partition outlives the epoch"
        );
    }
}

#[tokio::test]
async fn refused_polls_reach_the_application_and_refused_refreshes_retry_quietly() {
    let (mut worker, mut receiver) = worker_of(standalone([0]));
    for error in [
        IggyError::TransientNotAccepted,
        IggyError::DeferredPollCapacityExceeded,
    ] {
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            worker.position(0),
            0,
            Err(error.clone()),
        ));
        assert!(worker.retry_at.contains_key(&0), "the partition retries");
        worker.flush_errors();
        assert_eq!(
            next_error(&mut receiver),
            ReadError::new(Some(0), error.clone()),
            "a refused poll reaches the application"
        );
        worker.refuse_refresh(error);
        worker.flush_errors();
        assert!(
            receiver.try_recv().is_err(),
            "the next refresh retries a transient refusal without an error"
        );
    }
}

#[tokio::test]
async fn given_an_empty_next_probe_when_seeking_after_resolution_should_resolve_the_new_start_again()
 {
    let (mut worker, receiver) = worker_of(committing(standalone([0])));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::next(),
        0,
        Ok(batch(0, [], 20)),
    ));
    assert!(worker.needs_start(0));
    assert_eq!(worker.position(0), PollingStrategy::next());
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::next(),
        0,
        Ok(batch(0, [5], 20)),
    ));
    assert_eq!(worker.position(0), next_at(0, 5));
    assert!(!worker.needs_start(0));
    assert!(receiver.is_empty());
    assert!(worker.shared.progress.last_committed(0).is_none());
    worker.shared.progress.seek(0, PollingStrategy::next());
    worker.apply_seeks();
    assert!(worker.needs_start(0));
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::next(),
        0,
        Ok(batch(0, [12], 20)),
    ));
    assert_eq!(worker.position(0), next_at(0, 12));
    assert!(receiver.is_empty());
}

#[tokio::test]
async fn given_an_empty_partition_in_a_committing_group_when_another_start_resolves_should_fetch_it_beside_the_check()
 {
    let (mut worker, receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::next(),
        1,
        Ok(batch(1, [], 0)),
    ));
    worker.schedule();
    assert_eq!(
        worker.active[&1].kind,
        FetchKind::Check,
        "an empty partition checks its start again"
    );

    worker.complete(polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::next(),
        0,
        Ok(batch(0, [0], 1)),
    ));
    worker.schedule();
    assert_eq!(
        worker.active.get(&0).map(|active| active.kind),
        Some(FetchKind::Main),
        "a check after an empty one does not hold the group fetch"
    );
    assert_eq!(
        fetches_in_flight(&worker),
        [vec![0], vec![1]],
        "the empty partition checks beside the group fetch"
    );
    assert!(receiver.is_empty(), "a check delivers nothing");
}

/// With `OnRead` the positions stay across an epoch change, and so does the empty check of
/// a partition. A partition that leaves loses both.
#[tokio::test]
async fn given_an_empty_partition_in_a_committing_group_when_the_epoch_changes_should_still_not_hold_the_group_fetch()
 {
    let (mut worker, _receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::next(),
        1,
        Ok(batch(1, [], 0)),
    ));
    worker.schedule();
    assert_eq!(worker.active[&1].kind, FetchKind::Check);
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::next(),
        0,
        Ok(batch(0, [0], 1)),
    ));

    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, vec![vec![0, 1]])));
    worker.schedule();

    assert_eq!(
        worker.active.get(&0).map(|active| active.kind),
        Some(FetchKind::Main),
        "the check in flight of the empty partition does not hold the group fetch"
    );
    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 2, vec![vec![0]])));
    assert!(
        !worker.checked_empty.contains(&1),
        "a partition that leaves drops its position and its empty check"
    );
}

#[tokio::test]
async fn given_a_dynamic_on_read_start_when_polling_alone_should_resolve_it_before_committing() {
    for start in [
        PollingStrategy::last(),
        PollingStrategy::timestamp(IggyTimestamp::from(1000)),
    ] {
        let (mut worker, _receiver) = worker_of(committing(standalone([0]).start(start)));
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
        worker.shared.demand.store(true, ORDERING);
        worker.schedule();
        assert_eq!(worker.active[&0].kind, FetchKind::Lookup, "{start:?}");
        worker.complete(looked_up(&worker, 0, Ok(false)));
        worker.schedule();
        assert_eq!(worker.active[&0].kind, FetchKind::Check, "{start:?}");
    }
}

#[tokio::test(start_paused = true)]
async fn committing_poll_waits_for_demand_and_survives_invalidation() {
    let (mut worker, mut receiver) = worker_of(committing(standalone([0, 1])));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0, 1])));
    if worker.config.on_read() {
        for (partition, offset) in [(0, 3), (1, 0)] {
            worker
                .positions
                .insert(partition, next_at(partition, offset));
        }
    }
    worker.schedule();
    assert!(
        worker.tasks.is_empty(),
        "no poll before the application asks"
    );
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    worker.schedule();
    assert_eq!(
        worker.tasks.len(),
        2,
        "one committing poll per idle partition"
    );
    let started = worker.epoch;
    worker.invalidate();
    while let Some(completed) = worker.tasks.join_next().await {
        let Completed::Poll(completed) = completed.unwrap() else {
            panic!("a reader without readiness groups polls one partition");
        };
        assert_eq!(completed.epoch, started, "the poll survives invalidation");
        assert!(completed.commit.is_some(), "the poll commits its batch");
        worker.complete(Completed::Poll(completed));
    }
    worker.flush_errors();
    assert!(receiver.is_empty(), "an invalidated poll drops its error");
    assert!(worker.retry_at.is_empty());

    let mut late = polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 3),
        0,
        Ok(batch(0, [3, 4], 9)),
    );
    if let Completed::Poll(poll) = &mut late {
        poll.epoch = started;
    }
    worker.complete(late);
    assert_eq!(
        offsets(&next_batches(&mut receiver)[0]),
        [3, 4],
        "the server committed the batch, so the application gets it"
    );
    assert!(
        !worker.shared.demand.load(ORDERING),
        "the batch answers the demand"
    );
    assert_eq!(worker.position(0), next_at(0, 5));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 5),
        0,
        Ok(batch(0, [5], 9)),
    ));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [5]);
    assert_eq!(worker.position(0), next_at(0, 6));
}

/// Fails the reads in flight, which time out on the blocked connection.
async fn fail_reads(worker: &mut Worker) {
    while let Some(completed) = worker.tasks.join_next().await {
        let Completed::Poll(mut completed) = completed.unwrap() else {
            panic!("a reader without readiness groups polls one partition");
        };
        assert!(
            matches!(
                completed.result,
                Err(DecodeError {
                    error: IggyError::TransientNotAccepted,
                    ..
                })
            ),
            "a read that waits past its deadline for the client was never sent"
        );
        completed.result = Err(DecodeError::without_record(IggyError::CannotReadMessage));
        worker.complete(Completed::Poll(completed));
    }
}
