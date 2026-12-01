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

/// A reply from `Next` that starts past the expected offset shows that a lost read committed
/// the messages in between. The partition reads them and the batch again by offset without a
/// commit, then reads `Next` again.
#[tokio::test]
async fn given_a_received_batch_behind_a_lost_range_when_ownership_changes_should_report_the_gap_and_keep_the_batch()
 {
    for fetch in [false, true] {
        let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        worker.positions.insert(0, next_at(0, 5));
        worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
        let completed = if fetch {
            reply(
                &worker,
                1,
                vec![(0, next_at(0, 5), worker.generation(0))],
                Ok(sections(&[served(0, &[7, 8], 9)])),
            )
        } else {
            polled(
                &worker,
                FetchKind::Alone,
                next_at(0, 5),
                0,
                Ok(batch(0, [7, 8], 8)),
            )
        };
        worker.complete(completed);
        assert!(receiver.is_empty());
        assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, Vec::new())));
        worker.flush_errors();
        let error = next_error(&mut receiver);
        assert_eq!(error.error, IggyError::FetchProgressUncertain(OPERATION));
        assert_eq!(error.partition_id, Some(0));
        assert_eq!(error.skip, None, "the report needs no seek");
        assert_eq!(error.lost, Some(5..=6));
        assert_eq!(offsets(&next_batches(&mut receiver)[0]), [7, 8]);
        assert!(worker.catch_up.is_empty());
    }
}

#[tokio::test]
async fn given_a_partial_catch_up_when_closing_should_rewind_over_the_retained_batch() {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, mut receiver) = worker_of(
        committing(builder_on(client, Consumer::default()).partitions([0])).prefetch_messages(1),
    );
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 5),
        0,
        Ok(batch(0, [7, 8], 8)),
    ));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, 5),
        0,
        Ok(batch(0, [5], 8)),
    ));
    let delivered = next_batches(&mut receiver).remove(0).checkpoint().unwrap();
    worker.shared.progress.deliver(&delivered);
    worker.shared.progress.record_commit(delivered);
    worker.finish_fetches().await;
    worker
        .shared
        .progress
        .rewind(Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(stored_offsets(&cluster), [5]);
}

#[tokio::test]
async fn given_a_partly_recovered_batch_when_ownership_changes_should_deliver_only_its_unread_messages()
 {
    let (mut worker, mut receiver) = worker_with_slots(committing(builder_for(group())), 1);
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 5),
        0,
        Ok(batch(0, [7, 8], 8)),
    ));
    assert_eq!(worker.capacity.available_permits(), 0);
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, 5),
        0,
        Ok(batch(0, [5, 6, 7], 8)),
    ));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [5, 6, 7]);
    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, Vec::new())));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [8]);
    worker.flush_errors();
    assert!(receiver.is_empty());
    assert_eq!(worker.capacity.available_permits(), 1);
    assert_eq!(worker.recovery_capacity.available_permits(), 1);
}

/// The lost read still blocks its partition on the client, so the reader abandons it also
/// when a seek replaced its generation, or a new epoch its fetch state.
#[tokio::test]
async fn given_a_lost_committing_read_of_a_replaced_generation_when_completed_should_still_abandon_it()
 {
    for (case, fetch) in [
        ("poll after a seek", false),
        ("fetch section after a seek", true),
    ] {
        let (mut worker, _receiver) = worker_of(committing(builder_for(group())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        worker.positions.insert(0, next_at(0, 5));
        let completed = if fetch {
            let mut lost = sections(&[served(0, &[], 5)]);
            lost[0].status = Err(IggyError::FetchProgressUncertain(OPERATION));
            reply(
                &worker,
                1,
                vec![(0, next_at(0, 5), worker.generation(0))],
                Ok(lost),
            )
        } else {
            let Completed::Poll(mut completed) = polled(
                &worker,
                FetchKind::Alone,
                next_at(0, 5),
                0,
                Ok(batch(0, [], 5)),
            ) else {
                panic!("a poll");
            };
            completed.result = Err(DecodeError::without_record(
                IggyError::FetchProgressUncertain(OPERATION),
            ));
            Completed::Poll(completed)
        };
        worker.shared.progress.seek(0, PollingStrategy::offset(9));
        worker.apply_seeks();

        worker.complete(completed);

        assert_eq!(
            worker.abandoning,
            [(OPERATION, vec![0])],
            "{case}: the lost operation is abandoned"
        );
    }
    let (mut worker, _receiver) = worker_of(committing(builder_for(group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(0, next_at(0, 5));
    let completed = reply(
        &worker,
        1,
        vec![(0, next_at(0, 5), worker.generation(0))],
        Err(IggyError::FetchProgressUncertain(OPERATION)),
    );
    worker.invalidate();

    worker.complete(completed);

    assert_eq!(
        worker.abandoning,
        [(OPERATION, vec![0])],
        "a lost fetch of an older epoch is abandoned"
    );
}

/// The server stored the offset of a committing read whose batch a seek dropped, so the
/// close moves the offset back to the last delivered message.
#[tokio::test]
async fn given_a_committing_read_whose_batch_a_seek_dropped_when_completed_should_leave_its_store_to_the_close()
 {
    for fetch in [false, true] {
        let (mut worker, receiver) = worker_of(committing(builder_for(group())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        let delivered = Checkpoint::new(0, 4, PartitionContext::default());
        worker.shared.progress.deliver(&delivered);
        worker.shared.progress.record_commit(delivered);
        worker.positions.insert(0, next_at(0, 5));
        let completed = if fetch {
            reply(
                &worker,
                1,
                vec![(0, next_at(0, 5), worker.generation(0))],
                Ok(sections(&[served(0, &[5, 6], 7)])),
            )
        } else {
            polled(
                &worker,
                FetchKind::Alone,
                next_at(0, 5),
                0,
                Ok(batch(0, [5, 6], 6)),
            )
        };
        worker.shared.progress.seek(0, PollingStrategy::offset(20));
        worker.apply_seeks();

        worker.complete(completed);

        assert!(
            receiver.is_empty(),
            "fetch: {fetch}: the seek drops the batch"
        );
        assert_eq!(
            worker.shared.progress.last_committed(0),
            None,
            "fetch: {fetch}: the close stores the delivered offset again"
        );
    }
}

/// A catch-up reply that does not decode has no message boundary, so the reader reads the
/// range one message at a time, and the read of the bad message names it with a skip.
#[tokio::test]
async fn given_a_catch_up_reply_that_does_not_decode_when_completed_should_read_alone_and_name_the_bad_message()
 {
    let (mut worker, _receiver) = worker_of(committing(standalone([0])).prefetch_messages(2));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 5),
        0,
        Ok(batch(0, [7, 8], 8)),
    ));
    worker.retry_at.clear();

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, 5),
        0,
        Err(IggyError::InvalidNumberEncoding),
    ));

    assert!(
        worker.read_alone.contains(&0) && worker.pending_errors.is_empty(),
        "the range is read one message at a time before any error"
    );
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, 5),
        0,
        Err(IggyError::InvalidNumberEncoding),
    ));
    let error = &worker.pending_errors[&Some(0)].error;
    assert_eq!(
        (&error.error, error.skip),
        (&IggyError::InvalidNumberEncoding, Some(at(0, 6)))
    );
}

/// The history no longer holds the range, so the reader reports it once and reads on after
/// the retained batch, instead of reading the same empty range again at once.
#[tokio::test]
async fn given_a_catch_up_read_that_finds_nothing_when_completed_should_report_the_range_and_read_on_after_it()
 {
    let (mut worker, mut receiver) = worker_of(committing(standalone([0])).prefetch_messages(1));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_in(0, 5, CONTEXT));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_in(0, 5, CONTEXT),
        0,
        Ok(batch_in(0, [7, 8], 8, CONTEXT)),
    ));
    assert_eq!(worker.catching_up(0), Some(8));

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        continuation_at(0, 5, CONTEXT),
        0,
        Ok(batch_in(0, [], 8, CONTEXT)),
    ));

    assert_eq!(worker.catching_up(0), None, "the catch-up ends");
    let error = next_error(&mut receiver);
    assert_eq!(
        (error.partition_id, error.error, error.skip, error.lost),
        (
            Some(0),
            IggyError::FetchProgressUncertain(OPERATION),
            None,
            Some(5..=6)
        )
    );
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [7, 8]);
    assert_eq!(worker.position(0), next_in(0, 9, CONTEXT));
}

/// The empty reply of a partition that could not serve a read has the zero context. It names
/// no history, so it shows no end of the range: the catch-up reads the same range again and
/// reports nothing.
#[tokio::test]
async fn given_a_catch_up_read_when_its_empty_reply_names_no_history_should_keep_the_catch_up_and_report_nothing()
 {
    let (mut worker, receiver) = worker_of(committing(standalone([0])).prefetch_messages(1));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_in(0, 5, CONTEXT));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_in(0, 5, CONTEXT),
        0,
        Ok(batch_in(0, [7, 8], 8, CONTEXT)),
    ));
    let catch_up = continuation_at(0, 5, CONTEXT);

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        catch_up,
        0,
        Ok(batch(0, [], 8)),
    ));
    worker.flush_errors();

    assert_eq!(worker.catching_up(0), Some(8), "the catch-up goes on");
    assert_eq!(worker.position(0), catch_up);
    assert!(receiver.is_empty(), "nothing is reported or delivered");
}

/// The server starts a read below the history it holds at its first message, as after
/// retention. So a catch-up reply that starts above the position of the catch-up shows the
/// offsets before it gone. The reader reports the ones that no retained batch holds once. It
/// does not deliver the reply, which can run past the catch-up into messages that no read
/// committed, so it reads on from the first message of the reply, or ends the catch-up.
#[tokio::test]
async fn given_a_catch_up_reply_that_starts_above_its_position_should_report_the_gone_offsets_once()
{
    let committed_up_to_9 = || batch_in(0, [], 9, CONTEXT);
    let cases = [
        (
            "inside the catch-up",
            committed_up_to_9(),
            batch_in(0, [7, 8, 9, 10], 10, CONTEXT),
            5..=6,
            vec![],
            continuation_at(0, 7, CONTEXT),
            Some(9),
        ),
        (
            "past the catch-up",
            committed_up_to_9(),
            batch_in(0, [11, 12], 12, CONTEXT),
            5..=9,
            vec![],
            next_in(0, 10, CONTEXT),
            None,
        ),
        (
            "past the retained batch",
            batch_in(0, [7, 8], 8, CONTEXT),
            batch_in(0, [9, 10], 10, CONTEXT),
            5..=6,
            vec![7, 8],
            next_in(0, 9, CONTEXT),
            None,
        ),
    ];
    for (case, skipping, reply, lost, retained, position, catching_up) in cases {
        let (mut worker, mut receiver) = worker_of(committing(standalone([0])));
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
        worker.positions.insert(0, next_in(0, 5, CONTEXT));
        worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            next_in(0, 5, CONTEXT),
            0,
            Ok(skipping),
        ));

        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            continuation_at(0, 5, CONTEXT),
            0,
            Ok(reply),
        ));
        worker.flush_errors();

        let error = next_error(&mut receiver);
        assert_eq!(
            (error.partition_id, error.error, error.skip, error.lost),
            (
                Some(0),
                IggyError::FetchProgressUncertain(OPERATION),
                None,
                Some(lost)
            ),
            "{case}"
        );
        if !retained.is_empty() {
            assert_eq!(offsets(&next_batches(&mut receiver)[0]), retained, "{case}");
        }
        assert!(receiver.is_empty(), "{case}: the reply is not delivered");
        assert_eq!(
            (worker.position(0), worker.catching_up(0)),
            (position, catching_up),
            "{case}"
        );
    }
}

#[tokio::test]
async fn given_a_retained_batch_when_seeking_should_discard_it_and_its_lost_range() {
    let (mut worker, mut receiver) = worker_of(committing(standalone([0])).prefetch_messages(1));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 5),
        0,
        Ok(batch(0, [7, 8], 8)),
    ));
    worker.shared.progress.seek(0, PollingStrategy::offset(20));
    worker.apply_seeks();
    worker.refuse(&[0], IggyError::ConsumerGroupPartitionNotOwned(1, 0));
    worker.flush_errors();
    assert!(receiver.try_recv().is_err());
    assert!(worker.retained_batches.is_empty());
    assert!(worker.catch_up.is_empty());
    assert_eq!(worker.capacity.available_permits(), worker.config.slots);
}

/// A catch-up that an empty reply started retains no batch, so its range waits for a slot.
#[tokio::test]
async fn given_a_lost_range_that_waits_for_a_slot_when_seeking_should_discard_it() {
    let (mut worker, mut receiver) = worker_of(committing(standalone([0])));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_in(0, 5, CONTEXT));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    for sent in [next_in(0, 5, CONTEXT), continuation_at(0, 5, CONTEXT)] {
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            sent,
            0,
            Ok(batch_in(0, [], 8, CONTEXT)),
        ));
    }
    assert_eq!(worker.pending_losses.len(), 1, "the range waits for a slot");

    worker.shared.progress.seek(0, PollingStrategy::offset(20));
    worker.apply_seeks();
    worker.flush_errors();

    assert!(receiver.try_recv().is_err());
}

#[tokio::test]
async fn given_a_catch_up_without_a_batch_when_its_partition_leaves_should_still_report_the_range()
{
    let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(0, next_in(0, 5, CONTEXT));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_in(0, 5, CONTEXT),
        0,
        Ok(batch_in(0, [], 8, CONTEXT)),
    ));

    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, Vec::new())));
    worker.flush_errors();

    assert_eq!(next_error(&mut receiver).lost, Some(5..=8));
}

#[tokio::test]
async fn given_an_interrupted_catch_up_when_its_late_reply_arrives_should_not_deliver_it_after_the_retained_batch()
 {
    let (mut worker, mut receiver) =
        worker_of(committing(builder_for(group())).prefetch_messages(1));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 5),
        0,
        Ok(batch(0, [7, 8], 8)),
    ));
    let mut late = polled(
        &worker,
        FetchKind::Alone,
        at(0, 5),
        0,
        Ok(batch(0, [5, 6], 8)),
    );
    if let Completed::Poll(poll) = &mut late {
        poll.commit = None;
    }
    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, Vec::new())));
    worker.complete(late);
    assert!(matches!(
        next_error(&mut receiver).error,
        IggyError::FetchProgressUncertain(_)
    ));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [7, 8]);
    assert!(receiver.is_empty());
}
