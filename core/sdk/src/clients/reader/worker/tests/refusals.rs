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

#[tokio::test]
async fn given_a_zero_wait_when_a_poll_returns_nothing_should_poll_again_after_the_retry_interval()
{
    let on_read_without_wait = PollOptions {
        commit: CommitPolicy::OnRead,
        ..PollOptions::default()
    };
    for (builder, waits) in [
        (standalone([0]).options(PollOptions::default()), false),
        (standalone([0]).options(on_read_without_wait), false),
        (standalone([0]), true),
        (committing(standalone([0])), true),
    ] {
        let (mut worker, _receiver) = worker_of(builder);
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));

        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            PollingStrategy::next(),
            0,
            Ok(batch(0, Vec::new(), 0)),
        ));

        assert_eq!(
            worker.retry_at.contains_key(&0),
            !waits,
            "on_read: {}, max_wait: {}: a read that waited for nothing pauses an idle partition",
            worker.config.on_read(),
            worker.config.options.max_wait
        );
    }
}

#[tokio::test]
async fn given_a_zero_wait_when_a_fetch_returns_nothing_should_fetch_again_after_the_retry_interval()
 {
    let (mut worker, _receiver) = worker_of(builder_for(group()).options(PollOptions::default()));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1, 2]])));
    worker.schedule();

    worker.complete(reply_of(
        &worker,
        0,
        &[served(1, &[], 0), served(2, &[7], 8)],
    ));

    assert!(
        worker.retry_at.contains_key(&0)
            && worker.retry_at.contains_key(&1)
            && !worker.retry_at.contains_key(&2),
        "only the partitions that returned nothing pause"
    );
    assert_eq!(
        worker.active.keys().copied().collect::<Vec<_>>(),
        [2],
        "the partition that returned messages reads on"
    );
}

#[tokio::test]
async fn given_a_position_without_history_when_its_read_finds_no_history_should_retry_instead_of_stopping()
 {
    let (mut worker, mut receiver) = worker_of(standalone([3]));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [3])));

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        PollingStrategy::next(),
        3,
        Err(IggyError::HistoryUnavailable),
    ));

    worker.flush_errors();
    assert!(
        receiver.try_recv().is_err(),
        "only a stop reports a lost history"
    );
    assert!(
        !worker.stopped.contains(&3) && worker.retry_at.contains_key(&3),
        "the next read takes the history of a new route"
    );
    assert_eq!(worker.position(3), PollingStrategy::next());
}

#[tokio::test(start_paused = true)]
async fn given_a_lasting_refusal_when_it_repeats_should_retry_later_each_time_and_then_stop_with_one_error()
 {
    let (mut worker, mut receiver) = worker_of(standalone([0]));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    let mut delays = Vec::new();

    for _ in 0..MAX_LASTING_REFUSALS {
        worker.flush_errors();
        assert!(
            receiver.try_recv().is_err(),
            "a refusal before the last one is only logged"
        );
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            PollingStrategy::next(),
            0,
            Err(IggyError::Unauthorized),
        ));
        if let Some(retry_at) = worker.retry_at.remove(&0) {
            delays.push(retry_at - Instant::now());
        }
    }

    let interval = worker.config.retry_interval;
    assert_eq!(
        delays,
        [1, 2, 4, 8, 16].map(|factor| interval * factor),
        "the wait doubles with each refusal in a row"
    );
    assert!(
        worker.stopped.contains(&0),
        "the partition stops until a seek"
    );
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError::new(Some(0), IggyError::Unauthorized)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_tiered_read_failure_when_a_poll_returns_it_should_stop_the_partition_without_a_retry()
 {
    let (mut worker, mut receiver) = worker_of(standalone([0]));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        PollingStrategy::next(),
        0,
        Err(IggyError::TieredReadFailed),
    ));

    assert!(
        !worker.retry_at.contains_key(&0),
        "no retry is scheduled for a failure that a retry does not change"
    );
    assert!(
        worker.stopped.contains(&0),
        "the partition stops until a seek"
    );
    worker.flush_errors();
    let error = next_error(&mut receiver);
    assert_eq!(error, ReadError::new(Some(0), IggyError::TieredReadFailed));
    assert!(error.is_lasting_refusal());
}

/// A stopped partition reads again only after a seek, and a seek drops what is queued. So a
/// stop during a catch-up reports the range that the catch-up did not read again, hands over
/// the retained batch, and reports its own error last: the application takes the batch
/// before it seeks. Without a retained batch, the range still comes before that error.
#[tokio::test]
async fn given_a_catch_up_when_its_partition_stops_should_report_the_range_then_the_batch_then_the_stop()
 {
    let cases = [
        (IggyError::Unauthorized, true),
        (IggyError::Unauthorized, false),
        (IggyError::HistoryUnavailable, true),
        (IggyError::HistoryUnavailable, false),
        (IggyError::TieredReadFailed, true),
        (IggyError::TieredReadFailed, false),
    ];
    for (stop, retained) in cases {
        let case = format!("stop: {stop}, retained batch: {retained}");
        let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        worker.positions.insert(0, next_in(0, 5, CONTEXT));
        worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
        let skipping = if retained { vec![7, 8] } else { Vec::new() };
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            next_in(0, 5, CONTEXT),
            0,
            Ok(batch_in(0, skipping, 8, CONTEXT)),
        ));
        assert_eq!(worker.catching_up(0), Some(8), "{case}");

        let refusals = if lasting_refusal(&stop) {
            MAX_LASTING_REFUSALS
        } else {
            1
        };
        for _ in 0..refusals {
            worker.refuse(&[0], stop.clone());
        }

        assert!(worker.stopped.contains(&0), "{case}");
        assert!(
            worker.catch_up.is_empty() && worker.retained_batches.is_empty(),
            "{case}: the stop ends the catch-up"
        );
        if !retained {
            assert!(
                receiver.is_empty(),
                "{case}: a range without a batch waits for a slot"
            );
            worker.flush_errors();
        }
        let lost = next_error(&mut receiver);
        assert_eq!(
            (lost.partition_id, lost.error, lost.skip, lost.lost),
            (
                Some(0),
                IggyError::FetchProgressUncertain(OPERATION),
                None,
                Some(if retained { 5..=6 } else { 5..=8 })
            ),
            "{case}"
        );
        if retained {
            assert_eq!(offsets(&next_batches(&mut receiver)[0]), [7, 8], "{case}");
            assert!(
                receiver.is_empty(),
                "{case}: the stop waits for the next turn"
            );
            worker.flush_errors();
        }
        assert_eq!(
            next_error(&mut receiver),
            ReadError::new(Some(0), stop),
            "{case}: the error that stopped the partition comes last"
        );
        assert!(receiver.is_empty(), "{case}");
    }
}

/// A lost committing read is pending until the next read shows what it stored. A stop before
/// that read would leave a seek to `Next` to skip the range without a word, so the stop
/// reports the lost read instead.
#[tokio::test]
async fn given_a_pending_lost_read_when_lasting_refusals_stop_its_partition_should_report_the_lost_read()
 {
    let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    assert!(worker.lost_operations.contains_key(&0));

    for _ in 0..MAX_LASTING_REFUSALS {
        worker.refuse(&[0], IggyError::Unauthorized);
    }

    assert!(worker.stopped.contains(&0));
    worker.flush_errors();
    let error = next_error(&mut receiver);
    assert_eq!(
        (error.partition_id, error.error, error.skip),
        (Some(0), IggyError::FetchProgressUncertain(OPERATION), None)
    );
    assert!(
        worker.lost_operations.contains_key(&0),
        "the lost read stays pending until a seek takes the partition"
    );
}

/// A lost read whose outcome is still unknown when its partition leaves reports nothing,
/// because no range is known. Another member can read the partition while it is away, so
/// after it comes back, a stop reports its own refusal and not that read.
#[tokio::test]
async fn given_a_pending_lost_read_when_its_partition_leaves_and_comes_back_should_stop_with_its_own_refusal()
 {
    let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, Vec::new())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 2, vec![vec![0]])));

    for _ in 0..MAX_LASTING_REFUSALS {
        worker.refuse(&[0], IggyError::Unauthorized);
    }

    worker.flush_errors();
    assert_eq!(next_error(&mut receiver).error, IggyError::Unauthorized);
}

/// A member that the server keeps refusing after each refresh loops without a sign, so the
/// refusal is reported once at the limit, while each one keeps the position and refreshes.
/// The partition is no leave, so it reads on, and its count starts again.
#[tokio::test(start_paused = true)]
async fn given_a_partition_not_owned_when_it_repeats_after_each_refresh_should_report_it_once_after_the_limit_and_read_on()
 {
    let not_owned = IggyError::ConsumerGroupPartitionNotOwned(1, 0);
    let (mut worker, mut receiver) = worker_of(builder_for(group()));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));

    for refusal in 1..=MAX_LASTING_REFUSALS {
        worker.flush_errors();
        assert!(
            receiver.try_recv().is_err(),
            "refusal {refusal}: a refusal before the last one is only logged"
        );
        worker.positions.insert(0, at(0, 5));
        worker.refuse(&[0], not_owned.clone());
        assert!(
            worker.positions.contains_key(&0) && std::mem::take(&mut worker.refresh_now),
            "refusal {refusal}: the position stays and the assignment refreshes"
        );
        worker.retry_at.remove(&0);
    }

    assert!(!worker.stopped.contains(&0), "the partition reads on");
    assert!(
        !worker.lasting_refusals.contains_key(&0),
        "the count starts again"
    );
    worker.flush_errors();
    let error = next_error(&mut receiver);
    assert_eq!(error, ReadError::new(Some(0), not_owned));
    assert!(!error.is_lasting_refusal(), "the partition did not stop");
    assert!(receiver.try_recv().is_err(), "the refusal is reported once");
}

#[tokio::test]
async fn given_a_partition_not_owned_when_a_read_then_succeeds_should_count_again_from_zero() {
    let not_owned = IggyError::ConsumerGroupPartitionNotOwned(1, 0);
    let (mut worker, _receiver) = worker_of(builder_for(group()));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    for _ in 1..MAX_LASTING_REFUSALS {
        worker.refuse(&[0], not_owned.clone());
    }
    assert_eq!(
        worker.lasting_refusals.get(&0),
        Some(&(MAX_LASTING_REFUSALS - 1))
    );
    worker.retry_at.clear();
    worker.schedule();

    worker.complete(reply_of(&worker, 0, &[served(0, &[5], 6)]));
    worker.refuse(&[0], not_owned);

    assert_eq!(
        worker.lasting_refusals.get(&0),
        Some(&1),
        "a good read starts the count again"
    );
    assert!(!worker.stopped.contains(&0) && worker.pending_errors.is_empty());
}

#[tokio::test(start_paused = true)]
async fn given_a_transient_refusal_when_it_repeats_should_retry_after_the_interval_and_never_stop()
{
    let (mut worker, mut receiver) = worker_of(standalone([0]));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));

    for _ in 0..MAX_LASTING_REFUSALS * 2 {
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            PollingStrategy::next(),
            0,
            Err(IggyError::TransientNotAccepted),
        ));
        assert_eq!(
            worker
                .retry_at
                .remove(&0)
                .map(|retry_at| retry_at - Instant::now()),
            Some(worker.config.retry_interval)
        );
        worker.flush_errors();
        assert_eq!(
            next_error(&mut receiver),
            ReadError::new(Some(0), IggyError::TransientNotAccepted)
        );
    }

    assert!(!worker.stopped.contains(&0));
}

#[tokio::test]
async fn committing_worker_should_drop_only_the_continuation_of_a_partition_without_history() {
    let (mut worker, mut receiver) = worker_of(committing(
        standalone([3, 4]).start(PollingStrategy::first()),
    ));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [3, 4])));
    let read = continuation_at(3, 11, CONTEXT);
    worker.positions.insert(3, read);
    worker.positions.insert(4, at(4, 21));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        read,
        3,
        Err(IggyError::HistoryUnavailable),
    ));
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError::new(Some(3), IggyError::HistoryUnavailable)
    );
    assert!(!worker.positions.contains_key(&3));
    assert!(
        worker.stopped.contains(&3) && !worker.retry_at.contains_key(&3),
        "a lost history stops its partition instead of a retry"
    );
    assert_eq!(worker.positions.get(&4), Some(&at(4, 21)));

    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert!(
        !worker.active.contains_key(&3) && worker.active.contains_key(&4),
        "a stopped partition reads nothing until a seek"
    );
    worker.shared.progress.seek(3, PollingStrategy::first());
    worker.apply_seeks();
    assert_eq!(
        worker.position(3),
        PollingStrategy::offset(0),
        "a seek to `First` reads from offset 0"
    );
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert!(
        worker.active.contains_key(&3),
        "a seek resumes the stopped partition"
    );
}

/// An offset store of the application before any delivery names no history, so the read
/// after it takes the history of the route. `HistoryUnavailable` drops that route, so the
/// partition reads again instead of stopping.
#[tokio::test]
async fn given_a_store_before_any_delivery_when_the_read_after_it_is_refused_as_history_unavailable_should_read_again()
 {
    const STORED: u64 = 10;
    let (mut worker, receiver) = worker_of(committing(standalone([3])));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [3])));
    worker.shared.progress.read_after(
        Checkpoint::new(3, STORED, PartitionContext::default()),
        None,
    );
    worker.apply_seeks();
    let read = worker.position(3);

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        read,
        3,
        Err(IggyError::HistoryUnavailable),
    ));
    worker.flush_errors();

    assert!(
        receiver.is_empty(),
        "only a lost history reaches the application"
    );
    assert!(
        !worker.stopped.contains(&3) && worker.retry_at.contains_key(&3),
        "the partition reads again"
    );
    assert_eq!(worker.position(3), read);
}

#[tokio::test]
async fn given_a_standalone_reader_with_readiness_groups_when_a_primary_moves_should_regroup_its_fetches()
 {
    let (mut worker, receiver) = worker_of(standalone([0, 1, 2]));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1, 2]])));
    worker.schedule();
    let fetch = fetch_of(&worker, 0);
    assert!(
        worker.tasks.len() == 1
            && worker.active[&0].kind == FetchKind::Main
            && targets_of(&worker, fetch).len() == 3,
        "a standalone reader fetches its partitions by group"
    );

    worker.complete(failure_of(&worker, 0, IggyError::NotPrimary));
    assert!(
        [0, 1, 2]
            .iter()
            .all(|partition| worker.retry_at.contains_key(partition)),
        "the partitions retry"
    );
    assert!(worker.refresh_now, "the next turn refreshes the groups");
    worker.flush_errors();
    assert!(
        receiver.is_empty(),
        "a moved primary reaches no application"
    );

    assert!(worker.apply(grouped(
        &worker,
        SESSION,
        VERSION,
        vec![vec![0], vec![1, 2]]
    )));
    worker.retry_at.clear();
    worker.schedule();
    assert!(
        fetch_of(&worker, 0) != fetch_of(&worker, 1)
            && fetch_of(&worker, 1) == fetch_of(&worker, 2),
        "the next fetches follow the new groups"
    );
}
