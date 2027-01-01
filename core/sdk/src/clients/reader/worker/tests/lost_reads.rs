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
async fn given_an_initial_offset_without_context_when_a_lost_read_leaves_should_name_the_offset() {
    for leave_first in [true, false] {
        let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        let sent = PollingStrategy::offset(17);
        worker.set_position(0, sent);
        let completed = reply(
            &worker,
            1,
            vec![(0, sent, worker.generation(0))],
            Err(IggyError::FetchProgressUncertain(OPERATION)),
        );
        if leave_first {
            assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, vec![])));
        }
        worker.complete(completed);
        if !leave_first {
            assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, vec![])));
        }
        worker.flush_errors();
        let error = next_error(&mut receiver);
        assert_eq!(error.error, IggyError::FetchProgressUncertain(OPERATION));
        assert_eq!(error.offset, None);
        assert_eq!(error.first_missing, Some(17));
    }
}

#[tokio::test]
async fn given_an_unseen_reassignment_when_a_store_detects_progress_should_resume_the_worker() {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(builder_on(client, group()));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.set_position(0, continuation_at(0, 5, EARLIER_OWNER));
    let progress = Arc::clone(&worker.shared.progress);
    progress.observe_initial_stored(0, None);
    let old = worker.generation(0);
    let checkpoint = Checkpoint::stamped(0, 4, EARLIER_OWNER, Some(progress.stamp(old)));
    progress.remember_undecoded(Checkpoint::new(0, 5, EARLIER_OWNER));
    cluster.install_owner(NEW_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], NEW_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(0, Some(150))],
    );
    assert!(matches!(
        progress.commit(checkpoint).await,
        Err(IggyError::ConsumerGroupPartitionNotOwned(..))
    ));
    assert_ne!(progress.generation(0), Some(old));
    assert!(progress.undecoded(0).is_none());
    worker.apply_seeks();
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    assert_eq!(Some(worker.generation(0)), progress.generation(0));
    assert_eq!(worker.position(0), PollingStrategy::next());

    let generation = worker.generation(0);
    progress.see_owner(0, NEW_OWNER);
    progress.lose_owners();
    let token = progress.owner_verify_token(0).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(0, generation, token, Some(151)),
        OwnerVerifyResult::Ended(_)
    ));
}

/// The owner of the reads before a session change.
const EARLIER_OWNER: PartitionContext = PartitionContext {
    owner_generation: 7,
    ..CONTEXT
};

/// The owner that the server installs again in the new session.
const NEW_OWNER: PartitionContext = PartitionContext {
    owner_generation: 9,
    ..CONTEXT
};

#[tokio::test]
async fn given_a_trimmed_next_read_when_the_owner_changes_should_allow_an_earlier_stored_offset() {
    let (mut worker, _receiver) = worker_of(builder_for(group()).start(PollingStrategy::next()));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    let generation = worker.generation(0);
    let mut section = served(0, &[20, 21], 22);
    section.0.context = EARLIER_OWNER;
    worker.schedule();
    answer(&mut worker, 0, &[section]).await;
    let progress = &worker.shared.progress;
    for (stored, allowed) in [(12, true), (19, true), (20, false)] {
        progress.lose_owners();
        let token = progress.owner_verify_token(0).unwrap();
        let result = progress.verify_owner_offset(0, generation, token, Some(stored));
        assert_eq!(
            matches!(result, OwnerVerifyResult::Verified),
            allowed,
            "stored {stored}"
        );
    }
}

#[tokio::test]
async fn given_a_committed_batch_held_for_catch_up_when_the_session_changes_should_rewind_on_close()
{
    for fetch in [true, false] {
        let (client, cluster) = connect_to_one_replica().await;
        let (mut worker, mut receiver) =
            worker_of(builder_on(client, group()).options(PollOptions {
                count: 2,
                commit: CommitPolicy::OnRead,
                ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
            }));
        read_under_the_earlier_owner(&mut worker);
        let _: Vec<PolledMessages> = next_batches(&mut receiver);
        lose_the_next_read(&mut worker);
        let read = worker.position(0);
        let completed = if fetch {
            let mut section = served(0, &[7, 8], 9);
            section.0.context = EARLIER_OWNER;
            reply(
                &worker,
                2,
                vec![(0, read, worker.generation(0))],
                Ok(sections(&[section])),
            )
        } else {
            let batch =
                PolledMessages::new(EARLIER_OWNER, 0, 8, 2, vec![message_at(7), message_at(8)]);
            polled(&worker, FetchKind::Alone, read, 0, Ok(batch))
        };
        worker.complete(completed);
        assert_eq!(worker.catching_up(0), Some(8));
        assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));
        cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [polled_answer_in(0, &[], NEW_OWNER)],
        );
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(0, Some(8))],
        );

        worker
            .shared
            .progress
            .rewind(Vec::new(), None)
            .await
            .unwrap();

        assert_eq!(stored_offsets(&cluster), [4], "fetch={fetch}");
        assert_eq!(stored_owners(&cluster), [NEW_OWNER.owner_generation]);
    }
}

#[tokio::test]
async fn given_two_lost_reads_when_the_owner_changes_should_rewind_both_batches_on_close() {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(builder_on(client, group()).options(PollOptions {
        count: 2,
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
    }));
    read_under_the_earlier_owner(&mut worker);
    lose_the_next_read(&mut worker);
    lose_the_next_read(&mut worker);
    assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], NEW_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(0, Some(8))],
    );

    worker
        .shared
        .progress
        .rewind(Vec::new(), None)
        .await
        .unwrap();

    assert_eq!(stored_offsets(&cluster), [4]);
    assert_eq!(stored_owners(&cluster), [NEW_OWNER.owner_generation]);
}

#[tokio::test]
async fn given_repeated_lost_reads_when_next_skips_should_count_each_poll_once() {
    let (mut worker, mut receiver) = worker_of(builder_for(group()).options(PollOptions {
        count: 2,
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
    }));
    read_under_the_earlier_owner(&mut worker);
    let _: Vec<PolledMessages> = next_batches(&mut receiver);
    for operation in [OPERATION, OPERATION + 1] {
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            worker.position(0),
            0,
            Err(IggyError::FetchProgressUncertain(operation)),
        ));
    }
    assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));
    assert!(worker.skipped_by_other_owner(0, 10, NEW_OWNER));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        worker.position(0),
        0,
        Ok(batch_in(0, [9, 10], 10, NEW_OWNER)),
    ));
    assert_eq!(worker.catching_up(0), Some(10));
    assert!(receiver.is_empty());
}

#[tokio::test]
async fn given_a_lost_on_read_tail_when_the_next_poll_is_empty_should_recover_the_skipped_messages()
{
    let (mut worker, receiver) = worker_of(committing(standalone([0])));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_in(0, 5, CONTEXT));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_in(0, 5, CONTEXT),
        0,
        Ok(batch_in(0, [], 7, CONTEXT)),
    ));
    assert_eq!(worker.position(0), continuation_at(0, 5, CONTEXT));
    assert_eq!(worker.catching_up(0), Some(7));
    assert!(receiver.is_empty());
}

#[tokio::test]
async fn given_an_on_read_poll_that_skips_offsets_when_completed_should_read_them_again_without_a_commit()
 {
    const EXPECTED: u64 = 6;
    const COMMITTED: u64 = 9;
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, mut receiver) = worker_of(committing(
        builder_on(client, Consumer::default()).partitions([0]),
    ));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    let delivered = Checkpoint::new(0, EXPECTED - 1, PartitionContext::default());
    worker.shared.progress.deliver(&delivered);
    worker.shared.progress.record_commit(delivered);
    worker.positions.insert(0, next_at(0, EXPECTED));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.retry_at.clear();

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, EXPECTED),
        0,
        Ok(batch(0, [COMMITTED - 1, COMMITTED], COMMITTED + 1)),
    ));

    assert!(
        receiver.is_empty(),
        "the batch waits for the skipped messages"
    );
    assert_eq!(worker.position(0), at(0, EXPECTED));
    assert_eq!(
        worker.shared.progress.last_committed(0),
        None,
        "the server committed messages that never arrived, so the close rewinds"
    );
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    worker.tasks.join_next().await.unwrap().unwrap();
    let catch_up = DeferredPollMessagesRequest::decode_from(
        &cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0].body,
    )
    .unwrap();
    assert_eq!(
        (
            catch_up.poll.strategy,
            catch_up.poll.count,
            catch_up.poll.auto_commit
        ),
        (
            WirePollingStrategy::offset(EXPECTED),
            u32::try_from(COMMITTED - EXPECTED + 1).unwrap(),
            false
        ),
        "the skipped messages and the batch, by offset, without a commit"
    );
    worker.active.clear();
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, EXPECTED),
        0,
        Ok(batch(0, EXPECTED..=COMMITTED, COMMITTED + 1)),
    ));
    assert_eq!(
        offsets(&next_batches(&mut receiver)[0]),
        (EXPECTED..=COMMITTED).collect::<Vec<_>>()
    );
    assert_eq!(worker.position(0), next_at(0, COMMITTED + 1));
    assert!(worker.catch_up.is_empty());
}

/// The application or another session stored an offset ahead of the reader.
#[tokio::test]
async fn given_no_lost_read_when_a_committing_read_starts_past_the_expected_offset_should_deliver_from_there()
 {
    for fetch in [false, true] {
        let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        worker.positions.insert(0, next_at(0, 5));
        let completed = if fetch {
            reply(
                &worker,
                1,
                vec![(0, next_at(0, 5), worker.generation(0))],
                Ok(sections(&[served(0, &[9, 10], 11)])),
            )
        } else {
            polled(
                &worker,
                FetchKind::Alone,
                next_at(0, 5),
                0,
                Ok(batch(0, [9, 10], 10)),
            )
        };

        worker.complete(completed);

        assert_eq!(
            offsets(&next_batches(&mut receiver)[0]),
            [9, 10],
            "fetch: {fetch}: the read goes on from the stored offset"
        );
        assert_eq!(worker.catching_up(0), None);
        assert_eq!(worker.position(0), next_at(0, 11));
    }
}

#[tokio::test]
async fn given_a_lost_read_when_a_later_committing_read_returns_the_expected_offset_should_accept_the_next_jump()
 {
    let (mut worker, mut receiver) = worker_of(committing(standalone([0])));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 5),
        0,
        Ok(batch(0, [5, 6], 6)),
    ));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [5, 6]);

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 7),
        0,
        Ok(batch(0, [12], 12)),
    ));

    assert_eq!(
        offsets(&next_batches(&mut receiver)[0]),
        [12],
        "the store of the later read fenced out the lost one"
    );
    assert_eq!(worker.catching_up(0), None);
}

#[tokio::test]
async fn given_a_lost_read_of_an_earlier_session_when_closing_before_a_new_read_should_rewind_under_the_installed_owner()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    read_under_the_earlier_owner(&mut worker);
    lose_the_next_read(&mut worker);
    assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(0, Some(4))],
    );
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], NEW_OWNER)],
    );

    worker
        .shared
        .progress
        .rewind(Vec::new(), None)
        .await
        .unwrap();

    assert_eq!(stored_offsets(&cluster), [4]);
    assert_eq!(
        stored_owners(&cluster),
        [NEW_OWNER.owner_generation],
        "the close probes the installed owner and stores under it rather than owner 0"
    );
}

#[tokio::test]
async fn given_a_lost_read_of_an_earlier_session_when_a_new_read_follows_should_name_no_stale_owner_and_still_catch_up()
 {
    for owner_changes_again in [false, true] {
        let (client, _cluster) = connect_to_one_replica().await;
        let (mut worker, mut receiver) = worker_of(committing(builder_on(client, group())));
        read_under_the_earlier_owner(&mut worker);
        let _: Vec<PolledMessages> = next_batches(&mut receiver);
        lose_the_next_read(&mut worker);
        assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));
        let read = worker.position(0);
        assert_eq!(
            read.context(),
            Some(PartitionContext {
                owner_generation: 0,
                ..EARLIER_OWNER
            }),
            "the server serves an owner-0 read for the owner that it installed"
        );

        let mut section = served(0, &[8, 9], 10);
        section.0.context = NEW_OWNER;
        let completed = reply(
            &worker,
            2,
            vec![(0, read, worker.generation(0))],
            Ok(sections(&[section])),
        );
        worker.complete(completed);
        worker.flush_errors();
        assert_eq!(
            worker.catching_up(0),
            Some(9),
            "when start - 1 falls within the lost read's range, catch-up delivers those messages"
        );
        assert!(receiver.is_empty());

        if owner_changes_again {
            // A second session change, or a move away and back, installed the owner again,
            // so the server refuses the next read.
            worker.refuse(&[0], IggyError::ConsumerGroupPartitionNotOwned(1, 0));
            assert_eq!(
                worker.position(0).context(),
                Some(PartitionContext {
                    owner_generation: 0,
                    ..NEW_OWNER
                }),
                "the next read names no owner that the refusal made stale"
            );
        }
    }
}

#[tokio::test]
async fn given_a_queued_batch_of_an_earlier_session_when_closing_should_rewind_before_it_under_the_installed_owner()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, mut receiver) = worker_of(committing(builder_on(client, group())));
    read_under_the_earlier_owner(&mut worker);
    assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(0, Some(4))],
    );
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], NEW_OWNER)],
    );

    worker
        .shared
        .progress
        .rewind(next_batches(&mut receiver), None)
        .await
        .unwrap();

    assert_eq!(stored_offsets(&cluster), [2]);
    assert_eq!(stored_owners(&cluster), [NEW_OWNER.owner_generation]);
}

#[tokio::test]
async fn given_a_lost_read_when_the_next_read_is_not_owned_should_keep_its_rewind_point_and_read_under_owner_0()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    read_under_the_earlier_owner(&mut worker);
    lose_the_next_read(&mut worker);

    worker.refuse(&[0], IggyError::ConsumerGroupPartitionNotOwned(1, 0));

    assert_eq!(
        worker.position(0),
        PollingStrategy::continuation(
            0,
            PollingKind::Next,
            5,
            PartitionContext {
                owner_generation: 0,
                ..EARLIER_OWNER
            }
        ),
        "the server can have installed the owner again"
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(0, Some(4))],
    );
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], NEW_OWNER)],
    );
    worker
        .shared
        .progress
        .rewind(Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(stored_offsets(&cluster), [4]);
    assert_eq!(stored_owners(&cluster), [NEW_OWNER.owner_generation]);
}

#[tokio::test]
async fn given_a_lost_read_of_an_earlier_session_when_the_first_new_read_is_empty_should_keep_its_start_under_the_new_owner()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    read_under_the_earlier_owner(&mut worker);
    lose_the_next_read(&mut worker);
    assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));
    let read = worker.position(0);
    let mut section = served(0, &[], 5);
    section.0.context = NEW_OWNER;
    let completed = reply(
        &worker,
        2,
        vec![(0, read, worker.generation(0))],
        Ok(sections(&[section])),
    );
    worker.complete(completed);
    worker
        .shared
        .progress
        .rewind(Vec::new(), None)
        .await
        .unwrap();

    assert_eq!(stored_offsets(&cluster), [4]);
    assert_eq!(stored_owners(&cluster), [NEW_OWNER.owner_generation]);
}

#[tokio::test]
async fn given_a_close_rewind_refused_once_as_not_owned_when_a_read_shows_the_installed_owner_should_store_under_it()
 {
    let (rewound, cluster) = rewind_refused_once_as_not_owned(NEW_OWNER).await;

    assert_eq!(rewound, Ok(()));
    assert_eq!(stored_offsets(&cluster), [4, 4]);
    assert_eq!(
        stored_owners(&cluster),
        [EARLIER_OWNER.owner_generation, NEW_OWNER.owner_generation]
    );
    let probe = &cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0].header;
    assert_eq!(
        (probe.partition_incarnation, probe.owner_generation),
        (EARLIER_OWNER.incarnation, 0),
        "the read names owner 0 in the history of the write"
    );
}

#[tokio::test]
async fn given_a_close_rewind_refused_once_as_not_owned_when_a_read_shows_another_history_should_not_store_again()
 {
    const LATER_HISTORY: PartitionContext = PartitionContext {
        incarnation: 2,
        ..NEW_OWNER
    };
    let (rewound, cluster) = rewind_refused_once_as_not_owned(LATER_HISTORY).await;

    assert!(
        matches!(rewound, Err(IggyError::ConsumerGroupPartitionNotOwned(..))),
        "{rewound:?}"
    );
    assert_eq!(stored_offsets(&cluster), [4]);
}

/// Rewinds a lost read under [`EARLIER_OWNER`] at the close. The server refuses the first
/// store as not owned, and a read without a commit shows `installed`.
async fn rewind_refused_once_as_not_owned(
    installed: PartitionContext,
) -> (Result<(), IggyError>, Arc<FakeCluster>) {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    read_under_the_earlier_owner(&mut worker);
    lose_the_next_read(&mut worker);
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(0, Some(4))],
    );
    cluster.script(
        &endpoint(PRIMARY),
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::ConsumerGroupPartitionNotOwned(
            1, 0,
        ))],
    );
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], installed)],
    );

    let rewound = worker.shared.progress.rewind(Vec::new(), None).await;
    (rewound, cluster)
}

/// Reads offsets 3 and 4 of partition 0 under [`EARLIER_OWNER`].
fn read_under_the_earlier_owner(worker: &mut Worker) {
    assert!(worker.apply(grouped(worker, SESSION, VERSION, vec![vec![0]])));
    let read = PolledMessages::new(EARLIER_OWNER, 0, 4, 2, vec![message_at(3), message_at(4)]);
    let completed = polled(worker, FetchKind::Alone, worker.position(0), 0, Ok(read));
    worker.complete(completed);
}

/// The committing fetch from offset 5 loses its session.
fn lose_the_next_read(worker: &mut Worker) {
    let targets = vec![(0, worker.position(0), worker.generation(0))];
    let completed = reply(worker, 1, targets, Err(IggyError::Unauthenticated));
    worker.complete(completed);
}

fn stored_owners(cluster: &FakeCluster) -> Vec<u64> {
    cluster
        .received(STORE_CONSUMER_OFFSET_CODE)
        .iter()
        .map(|store| store.header.owner_generation)
        .collect()
}

#[tokio::test]
async fn given_a_committing_fetch_that_lost_its_session_when_the_next_read_skips_offsets_should_read_them_again()
 {
    let (mut worker, receiver) = worker_of(committing(builder_for(group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(0, next_at(0, 5));
    worker.complete(reply(
        &worker,
        1,
        vec![(0, next_at(0, 5), worker.generation(0))],
        Err(IggyError::Unauthenticated),
    ));

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, 5),
        0,
        Ok(batch(0, [8, 9], 9)),
    ));

    assert!(
        receiver.is_empty(),
        "the batch waits for the skipped messages"
    );
    assert_eq!(worker.position(0), at(0, 5));
    assert_eq!(worker.catching_up(0), Some(9));
}

#[tokio::test]
async fn given_a_standalone_reader_without_readiness_groups_when_scheduled_should_keep_one_poll_per_partition_within_the_budget()
 {
    const PARTITIONS: [u32; 3] = [0, 1, 2];
    const BUDGET_SLOTS: usize = 2;
    let budget = PollOptions::default().count * u32::try_from(BUDGET_SLOTS).unwrap();
    for (builder, polled_partitions) in [
        (standalone(PARTITIONS), &PARTITIONS[..]),
        (
            standalone(PARTITIONS).prefetch_messages(budget),
            &PARTITIONS[..BUDGET_SLOTS],
        ),
    ] {
        let (mut worker, _receiver) = worker_with_slots(builder, polled_partitions.len());
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        assert_eq!(
            worker.config.slots.min(PARTITIONS.len()),
            polled_partitions.len()
        );
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, PARTITIONS)));
        assert_eq!(worker.groups, Vec::<Vec<u32>>::new());
        worker.schedule();
        worker.schedule();
        assert_eq!(
            worker.tasks.len(),
            polled_partitions.len(),
            "one waiting poll per partition, within the budget"
        );
        assert_eq!(
            worker.active.keys().copied().collect::<Vec<_>>(),
            polled_partitions
        );
        assert!(
            worker
                .active
                .values()
                .all(|active| active.kind == FetchKind::Alone)
        );
    }
}

/// The server returns a record above `max_bytes` alone in the reply of a poll, so a poll
/// refused for its byte limit is final.
#[tokio::test]
async fn given_a_poll_refused_for_its_byte_limit_when_completed_should_report_it_at_once() {
    for (builder, kind) in [
        (standalone([0]), FetchKind::Alone),
        (committing(standalone([0])), FetchKind::Alone),
        (standalone([0]), FetchKind::Check),
    ] {
        let (mut worker, mut receiver) = worker_of(builder);
        worker.complete(polled(
            &worker,
            kind,
            worker.position(0),
            0,
            Err(IggyError::InvalidSizeBytes),
        ));
        worker.flush_errors();
        assert!(!worker.read_alone.contains(&0), "{kind:?}");
        assert!(worker.retry_at.contains_key(&0), "{kind:?}");
        assert_eq!(
            next_error(&mut receiver),
            ReadError::new(Some(0), IggyError::InvalidSizeBytes),
            "{kind:?}"
        );
    }
}

/// The reads of one fetch share one turn for a first record above `max_bytes`, so a section
/// that lost the turn is read again by a poll of its partition, which always has one.
#[tokio::test]
async fn given_a_fetch_section_refused_for_its_byte_limit_when_scheduled_should_poll_its_partition_alone()
 {
    for builder in [builder_for(group()), committing(builder_for(group()))] {
        let (mut worker, mut receiver) = worker_of(builder);
        let on_read = worker.config.on_read();
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
        worker.shared.demand.store(true, ORDERING);
        if worker.config.on_read() {
            for (partition, offset) in [(0, 0), (1, 0)] {
                worker
                    .positions
                    .insert(partition, next_at(partition, offset));
            }
        }
        worker.schedule();
        worker.complete(reply_of(
            &worker,
            0,
            &[refused(0, &IggyError::InvalidSizeBytes)],
        ));
        worker.flush_errors();
        assert!(worker.read_alone.contains(&0));
        assert!(
            receiver.try_recv().is_err() && worker.retry_at.is_empty(),
            "only the poll of the partition reports an error"
        );

        worker.shared.demand.store(true, ORDERING);
        worker.schedule();
        assert_eq!(worker.active[&0].kind, FetchKind::Alone);
        assert_eq!(
            worker.active[&1].kind,
            FetchKind::Main,
            "on_read {on_read}: the other partitions of the group read beside the record"
        );
    }
}

#[tokio::test]
async fn given_a_lost_committing_read_when_partition_leaves_before_or_after_timeout_should_report_fetch_progress_uncertain()
 {
    // Case 1: partition leaves after the committing read timed out (entry already in lost_operations).
    {
        let (client, _cluster) = connect_to_one_replica().await;
        let (mut worker, mut receiver) = worker_of(committing(builder_on(client, group())));
        read_under_the_earlier_owner(&mut worker);
        let _: Vec<PolledMessages> = next_batches(&mut receiver);
        let targets = vec![(0, worker.position(0), worker.generation(0))];
        let completed = reply(
            &worker,
            1,
            targets,
            Err(IggyError::FetchProgressUncertain(OPERATION)),
        );
        worker.complete(completed);
        assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, vec![])));
        worker.flush_errors();

        let err = next_error(&mut receiver);
        assert_eq!(err.partition_id, Some(0));
        assert_eq!(err.error, IggyError::FetchProgressUncertain(OPERATION));
        assert_eq!(err.offset, None);
        assert_eq!(err.first_missing, Some(5));
    }

    // Case 2: partition leaves while the committing read is still in flight, then the read fails.
    {
        let (client, _cluster) = connect_to_one_replica().await;
        let (mut worker, mut receiver) = worker_of(committing(builder_on(client, group())));
        read_under_the_earlier_owner(&mut worker);
        let _: Vec<PolledMessages> = next_batches(&mut receiver);
        let sent = worker.position(0);
        let generation = worker.generation(0);
        let completed = reply(
            &worker,
            1,
            vec![(0, sent, generation)],
            Err(IggyError::FetchProgressUncertain(OPERATION)),
        );
        assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, vec![])));
        worker.complete(completed);
        worker.flush_errors();

        let err = next_error(&mut receiver);
        assert_eq!(err.partition_id, Some(0));
        assert_eq!(err.error, IggyError::FetchProgressUncertain(OPERATION));
        assert_eq!(err.offset, None);
        assert_eq!(err.first_missing, Some(5));
    }
}

#[tokio::test]
async fn given_a_lost_read_when_next_read_has_a_new_owner_and_skips_past_lost_range_should_report_lost_before_batch()
 {
    let (client, _cluster) = connect_to_one_replica().await;
    // Lost read starting at 5 with count 2 can only explain stored offsets 5..=6.
    // Another member advancing to 7 (next read starts at 8) proves other-member progress.
    let (mut worker, mut receiver) = worker_of(builder_on(client, group()).options(PollOptions {
        count: 2,
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
    }));
    read_under_the_earlier_owner(&mut worker);
    let _: Vec<PolledMessages> = next_batches(&mut receiver);
    lose_the_next_read(&mut worker);
    worker.refuse(&[0], IggyError::ConsumerGroupPartitionNotOwned(1, 0));
    let read = worker.position(0);

    let mut section = served(0, &[8, 9], 10);
    section.0.context = NEW_OWNER;
    let completed = reply(
        &worker,
        2,
        vec![(0, read, worker.generation(0))],
        Ok(sections(&[section])),
    );
    worker.complete(completed);
    // Worker must check the first retained offset before discarding the rewind point.
    assert_eq!(worker.catching_up(0), Some(9));
    assert!(receiver.is_empty());
    let probe = worker.position(0);
    assert_eq!(probe, continuation_at(0, 5, NEW_OWNER));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        probe,
        0,
        Ok(batch_in(0, [5], 9, NEW_OWNER)),
    ));
    worker.flush_errors();

    assert_eq!(
        worker.catching_up(0),
        None,
        "must not re-read offsets another member processed past the lost read's range"
    );
    // Lost range report must precede the new batch, matching every SDK contract.
    let err = next_error(&mut receiver);
    assert_eq!(err.partition_id, Some(0));
    assert_eq!(err.lost, Some(5..=7));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [8, 9]);
}

#[tokio::test]
async fn given_an_empty_next_when_the_owner_changes_should_compare_progress_to_the_resolved_start()
{
    let (mut worker, _receiver) = worker_of(builder_for(group()).start(PollingStrategy::next()));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    let generation = worker.generation(0);
    let mut section = served(0, &[], 20);
    section.0.context = EARLIER_OWNER;
    worker.schedule();
    answer(&mut worker, 0, &[section]).await;
    let progress = &worker.shared.progress;
    progress.lose_owners();
    let token = progress.owner_verify_token(0).unwrap();
    assert!(matches!(
        progress.verify_owner_offset(0, generation, token, Some(21)),
        OwnerVerifyResult::Ended(_)
    ));
}

#[tokio::test]
async fn given_an_empty_next_past_a_lost_read_when_closing_should_preserve_another_members_progress()
 {
    for fetch in [true, false] {
        let (client, cluster) = connect_to_one_replica().await;
        let (mut worker, mut receiver) =
            worker_of(builder_on(client, group()).options(PollOptions {
                count: 2,
                commit: CommitPolicy::OnRead,
                ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
            }));
        read_under_the_earlier_owner(&mut worker);
        drop(next_batches(&mut receiver));
        lose_the_next_read(&mut worker);
        worker.refuse(&[0], IggyError::ConsumerGroupPartitionNotOwned(1, 0));
        let read = worker.position(0);
        let completed = if fetch {
            let mut section = served(0, &[], 8);
            section.0.context = NEW_OWNER;
            reply(
                &worker,
                2,
                vec![(0, read, worker.generation(0))],
                Ok(sections(&[section])),
            )
        } else {
            polled(
                &worker,
                FetchKind::Alone,
                read,
                0,
                Ok(PolledMessages::new(NEW_OWNER, 0, 7, 0, vec![])),
            )
        };
        worker.complete(completed);
        let probe = worker.position(0);
        assert_eq!(probe, continuation_at(0, 5, NEW_OWNER));
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            probe,
            0,
            Ok(batch_in(0, [5], 7, NEW_OWNER)),
        ));
        worker.flush_errors();
        assert_eq!(next_error(&mut receiver).lost, Some(5..=7));
        worker
            .shared
            .progress
            .rewind(Vec::new(), None)
            .await
            .unwrap();
        assert!(stored_offsets(&cluster).is_empty(), "fetch={fetch}");
    }
}

#[tokio::test]
async fn given_a_session_refresh_before_a_committing_reply_when_closing_should_rewind_the_batch() {
    for fetch in [true, false] {
        let (client, cluster) = connect_to_one_replica().await;
        let (mut worker, mut receiver) = worker_of(committing(builder_on(client, group())));
        read_under_the_earlier_owner(&mut worker);
        let _: Vec<PolledMessages> = next_batches(&mut receiver);
        let sent = worker.position(0);
        let completed = if fetch {
            let mut section = served(0, &[5, 6], 7);
            section.0.context = EARLIER_OWNER;
            reply(
                &worker,
                2,
                vec![(0, sent, worker.generation(0))],
                Ok(sections(&[section])),
            )
        } else {
            let batch =
                PolledMessages::new(EARLIER_OWNER, 0, 6, 2, vec![message_at(5), message_at(6)]);
            polled(&worker, FetchKind::Alone, sent, 0, Ok(batch))
        };
        assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));
        worker.complete(completed);
        cluster.install_owner(NEW_OWNER);
        cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            [polled_answer_in(0, &[], NEW_OWNER)],
        );
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(0, Some(6))],
        );
        worker
            .shared
            .progress
            .rewind(next_batches(&mut receiver), None)
            .await
            .unwrap();
        assert_eq!(stored_offsets(&cluster), [4], "fetch={fetch}");
        assert_eq!(stored_owners(&cluster), [NEW_OWNER.owner_generation]);
    }
}

#[tokio::test]
async fn given_an_explicit_group_start_when_missed_rebalance_advances_offset_should_reject_first_manual_commit()
 {
    const START: u64 = 10;
    const OTHER_MEMBER_OFFSET: u64 = 150;
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, mut receiver) =
        worker_of(builder_on(client, group()).start(PollingStrategy::offset(START)));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    let client = worker.config.client.clone();
    let blocked = client.write().await;
    worker.schedule();
    assert_eq!(
        worker.active[&0].kind,
        FetchKind::Lookup,
        "explicit group start must capture baseline stored offset before reading"
    );
    worker.complete(looked_up(&worker, 0, Ok(false)));
    assert_eq!(worker.position(0), PollingStrategy::offset(START));

    worker.schedule();
    let mut section = served(0, &[10, 11], 12);
    section.0.context = EARLIER_OWNER;
    let fetch = fetch_of(&worker, 0);
    worker.complete(reply(
        &worker,
        fetch,
        vec![(0, PollingStrategy::offset(START), worker.generation(0))],
        Ok(sections(&[section])),
    ));
    worker.tasks.abort_all();
    drop(blocked);
    let checkpoint = next_batches(&mut receiver)[0].checkpoint().unwrap();

    cluster.install_owner(NEW_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], NEW_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(0, Some(OTHER_MEMBER_OFFSET))],
    );
    let result = worker.shared.progress.commit(checkpoint).await;
    assert!(
        matches!(result, Err(IggyError::ConsumerGroupPartitionNotOwned(..))),
        "first manual commit after missed rebalance must not overwrite another member's progress: {result:?}"
    );
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);
}

#[tokio::test]
async fn given_a_lost_read_after_a_trim_when_owner_changes_should_catch_up_retained_lost_batch() {
    let (client, _cluster) = connect_to_one_replica().await;
    // Lost read from Next(5) with count=2, then retention trims 5..=9 so the lost read actually
    // committed 10..=11 before the owner changed and the next read started at 12.
    let (mut worker, mut receiver) = worker_of(builder_on(client, group()).options(PollOptions {
        count: 2,
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
    }));
    read_under_the_earlier_owner(&mut worker);
    let _: Vec<PolledMessages> = next_batches(&mut receiver);
    lose_the_next_read(&mut worker);
    worker.refuse(&[0], IggyError::ConsumerGroupPartitionNotOwned(1, 0));
    let read = worker.position(0);

    let mut section = served(0, &[12, 13], 14);
    section.0.context = NEW_OWNER;
    let completed = reply(
        &worker,
        2,
        vec![(0, read, worker.generation(0))],
        Ok(sections(&[section])),
    );
    worker.complete(completed);
    assert_eq!(worker.catching_up(0), Some(13));
    assert!(worker.shared.progress.undecoded(0).is_some());

    // First-retained probe from 5 returns offset 10, proving a trim explains stored=11 (11 <= 10+1).
    let probe = worker.position(0);
    assert_eq!(probe, continuation_at(0, 5, NEW_OWNER));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        probe,
        0,
        Ok(batch_in(0, [10], 13, NEW_OWNER)),
    ));
    worker.flush_errors();

    // Trimmed prefix 5..=9 is reported lost, and catch-up moves to 10..=11 before delivering 12..=13.
    let err = next_error(&mut receiver);
    assert_eq!(err.lost, Some(5..=9));
    assert_eq!(worker.position(0), continuation_at(0, 10, NEW_OWNER));
    assert_eq!(worker.catching_up(0), Some(13));

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        continuation_at(0, 10, NEW_OWNER),
        0,
        Ok(batch_in(0, [10, 11], 13, NEW_OWNER)),
    ));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [10, 11]);
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        continuation_at(0, 12, NEW_OWNER),
        0,
        Ok(batch_in(0, [12, 13], 13, NEW_OWNER)),
    ));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [12, 13]);
    assert_eq!(worker.catching_up(0), None);
}

#[tokio::test]
async fn given_an_explicit_group_start_when_rewound_before_delivery_should_restore_start_without_repeating_lookups()
 {
    const START: u64 = 10;
    let (mut worker, _receiver) =
        worker_of(builder_for(group()).start(PollingStrategy::offset(START)));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    assert!(worker.needs_lookup(0));
    worker.complete(looked_up(&worker, 0, Ok(false)));
    assert!(!worker.needs_lookup(0));
    assert_eq!(worker.position(0), PollingStrategy::offset(START));

    // Rewind before any delivery or seek (e.g. reconnect or refresh keeping partition 0).
    assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));

    assert!(
        !worker.needs_lookup(0),
        "seeded explicit start must not repeat offset lookups forever after rewind"
    );
    assert_eq!(worker.position(0), PollingStrategy::offset(START));
}

#[tokio::test]
async fn given_a_one_record_retry_that_loses_its_reply_should_bound_the_lost_range_to_one_record() {
    let (mut worker, mut receiver) = worker_of(builder_for(group()).options(PollOptions {
        count: 10,
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
    }));
    read_under_the_earlier_owner(&mut worker);
    let _: Vec<PolledMessages> = next_batches(&mut receiver);
    // Mark partition for a one-record retry (`SINGLE_RECORD = 1`) instead of full batch count 10.
    worker.read_alone.insert(0);
    let sent = worker.position(0);
    let poll = polled(
        &worker,
        FetchKind::Alone,
        sent,
        0,
        Err(IggyError::FetchProgressUncertain(OPERATION)),
    );
    worker.complete(poll);

    // Lost range is bounded to 5..=5 (1 record), so a new owner starting at 7 (stored=6) proves
    // another member's progress past the lost single-record read.
    assert!(!worker.skipped_by_other_owner(0, 6, NEW_OWNER));
    assert!(worker.skipped_by_other_owner(0, 7, NEW_OWNER));
}

#[tokio::test]
async fn given_a_lost_read_when_closing_after_owner_change_should_rewind_only_verified_offsets() {
    for (probe_before_close, first_retained) in [
        (true, Some(10)),
        (false, Some(10)),
        (false, Some(5)),
        (false, None),
    ] {
        let (client, cluster) = connect_to_one_replica().await;
        let (mut worker, mut receiver) =
            worker_of(builder_on(client, group()).options(PollOptions {
                count: 2,
                commit: CommitPolicy::OnRead,
                ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
            }));
        read_under_the_earlier_owner(&mut worker);
        let delivered = next_batches(&mut receiver)[0].checkpoint().unwrap();
        worker.shared.progress.deliver(&delivered);
        lose_the_next_read(&mut worker);
        worker.refuse(&[0], IggyError::ConsumerGroupPartitionNotOwned(1, 0));
        let read = worker.position(0);

        let mut section = served(0, &[12, 13], 14);
        section.0.context = NEW_OWNER;
        let completed = reply(
            &worker,
            2,
            vec![(0, read, worker.generation(0))],
            Ok(sections(&[section])),
        );
        worker.complete(completed);

        if probe_before_close {
            let probe = worker.position(0);
            worker.complete(polled(
                &worker,
                FetchKind::Alone,
                probe,
                0,
                Ok(batch_in(0, [10], 13, NEW_OWNER)),
            ));
        }

        cluster.install_owner(NEW_OWNER);
        let mut poll_answers = Vec::new();
        if !probe_before_close {
            poll_answers.push(
                first_retained.map_or(Answer::Refuse(IggyError::Unauthorized), |first| {
                    polled_answer_in(0, &[first], NEW_OWNER)
                }),
            );
        }
        poll_answers.push(polled_answer_in(0, &[10], NEW_OWNER));
        cluster.script(
            &endpoint(PRIMARY),
            POLL_MESSAGES_DEFERRED_CODE,
            poll_answers,
        );
        cluster.script(
            &endpoint(PRIMARY),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(0, Some(13))],
        );

        worker.resolve_unverified_catch_ups().await;
        assert_eq!(
            cluster.count(POLL_MESSAGES_DEFERRED_CODE),
            usize::from(!probe_before_close)
        );
        let undelivered = if first_retained == Some(5) {
            assert_eq!(next_error(&mut receiver).lost, Some(5..=11));
            next_batches(&mut receiver)
        } else {
            Vec::new()
        };
        let result = worker.shared.progress.rewind(undelivered, Some(&[0])).await;
        if let Some(first) = first_retained {
            result.unwrap();
            assert_eq!(stored_offsets(&cluster), [if first == 5 { 11 } else { 4 }]);
        } else {
            assert_eq!(result, Err(IggyError::FetchProgressUncertain(0)));
            assert_eq!(stored_offsets(&cluster), [] as [u64; 0]);
        }
    }
}

#[tokio::test]
async fn given_verified_progress_when_rebalanced_before_delivery_should_keep_the_resume_offset() {
    let (mut worker, _receiver) = worker_of(builder_for(group()).start(PollingStrategy::offset(2)));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    let generation = worker.generation(0);
    worker.shared.progress.observe_initial_stored(0, Some(4));
    worker.shared.progress.see_owner(0, EARLIER_OWNER);
    worker.shared.progress.lose_owners();
    let verify_seq = worker.shared.progress.owner_verify_token(0).unwrap();
    worker.complete_lookup(CompletedLookup {
        epoch: worker.epoch,
        partition: 0,
        generation,
        verify_seq: Some(verify_seq),
        stored: Ok(Some(19)),
    });
    assert_eq!(worker.position(0), PollingStrategy::offset(20));
    assert_ne!(worker.generation(0), generation);
    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, vec![vec![0]])));
    assert_eq!(worker.position(0), PollingStrategy::offset(20));
}

#[tokio::test]
async fn given_a_decode_failure_when_revoked_before_retry_should_report_the_missing_offset() {
    for late in [false, true] {
        let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        let position = if late {
            PollingStrategy::next()
        } else {
            next_in(0, 5, EARLIER_OWNER)
        };
        worker.set_position(0, position);
        let completed = polled(
            &worker,
            FetchKind::Alone,
            position,
            0,
            Err(IggyError::InvalidMessagesCount),
        );
        let mut pending = Some(completed);
        if !late {
            worker.complete(pending.take().unwrap());
        }
        assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, Vec::new())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION + 2, vec![vec![0]])));
        if let Some(reply) = pending {
            worker.complete(reply);
        }
        worker.flush_errors();
        let revoked = next_error(&mut receiver);
        assert!(revoked.revoked);
        assert_eq!(revoked.error, IggyError::FetchProgressUncertain(0));
        assert_eq!(revoked.first_missing, (!late).then_some(5));
        assert!(!worker.stopped.contains(&0));
    }
}

#[tokio::test]
async fn given_consecutive_lost_reads_when_a_trim_is_ambiguous_should_report_the_latest_operation()
{
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, mut receiver) = worker_of(builder_on(client, group()).options(PollOptions {
        count: 2,
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
    }));
    read_under_the_earlier_owner(&mut worker);
    drop(next_batches(&mut receiver));
    let sent = worker.position(0);
    for operation in [11, 12] {
        worker.lose(0, &sent, 2, &IggyError::FetchProgressUncertain(operation));
    }
    assert_eq!(worker.lost_operations[&0].operation, 12);
    worker.record_uncertain_fetch(&[0], 13);
    worker.shared.progress.lose_owner(0);
    cluster.install_owner(NEW_OWNER);
    cluster.script(
        &endpoint(PRIMARY),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[49], NEW_OWNER)],
    );
    cluster.script(
        &endpoint(PRIMARY),
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(0, Some(50))],
    );
    let result = worker.shared.progress.rewind(Vec::new(), Some(&[0])).await;
    assert_eq!(result, Err(IggyError::FetchProgressUncertain(13)));
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_two_unverified_owners_when_the_first_probe_stalls_should_share_the_close_deadline() {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    let start = Instant::now();
    let deadlines = worker
        .shared
        .progress
        .close_deadlines(Some(start + Duration::from_secs(1)));
    cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
    for partition in [0, 1] {
        worker.start_catch_up(partition, 5, 13, NEW_OWNER, Some(12));
    }
    worker.resolve_unverified_catch_ups().await;
    assert_eq!(Instant::now(), start + Duration::from_millis(750));
    assert_eq!(Instant::now(), deadlines.writes);
    assert_eq!(cluster.count(POLL_MESSAGES_DEFERRED_CODE), 1);
    let unresolved = worker.shared.progress.unresolved_probes.get().unwrap();
    assert!(unresolved.contains_key(&0) && unresolved.contains_key(&1));
    assert_eq!(
        worker
            .shared
            .progress
            .rewind(Vec::new(), Some(&[0, 1]))
            .await,
        Err(IggyError::FetchProgressUncertain(0))
    );
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_no_close_deadline_when_final_probes_start_should_set_the_deadline_for_rewinds() {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    cluster.hold(POLL_MESSAGES_DEFERRED_CODE);
    worker.start_catch_up(0, 5, 13, NEW_OWNER, Some(12));
    let start = Instant::now();
    worker.resolve_unverified_catch_ups().await;
    let deadlines = worker.shared.progress.close_deadlines(None);
    let budget = crate::clients::reader::CLOSE_BUDGET;
    assert_eq!(deadlines.leave, start + budget);
    assert_eq!(deadlines.writes, start + budget * 3 / 4);
    assert_eq!(Instant::now(), deadlines.writes);
}
