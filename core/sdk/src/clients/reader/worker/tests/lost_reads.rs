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
async fn given_a_lost_read_of_an_earlier_session_when_closing_before_a_new_read_should_rewind_under_no_owner()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    read_under_the_earlier_owner(&mut worker);
    lose_the_next_read(&mut worker);
    assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));

    worker
        .shared
        .progress
        .rewind(Vec::new(), None)
        .await
        .unwrap();

    assert_eq!(stored_offsets(&cluster), [4]);
    assert_eq!(
        stored_owners(&cluster),
        [0],
        "the server installed the owner again in the new session"
    );
}

#[tokio::test]
async fn given_a_lost_read_of_an_earlier_session_when_a_new_read_follows_should_name_no_stale_owner_and_still_rewind()
 {
    for owner_changes_again in [false, true] {
        let (client, cluster) = connect_to_one_replica().await;
        let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
        read_under_the_earlier_owner(&mut worker);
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
        assert_eq!(
            worker.catching_up(0),
            Some(9),
            "the read of the new session reads the skipped offsets again"
        );
        let mut owner = NEW_OWNER;
        if owner_changes_again {
            // A second session change, or a move away and back, installed the owner again,
            // so the server refuses the catch-up read.
            worker.refuse(&[0], IggyError::ConsumerGroupPartitionNotOwned(1, 0));
            owner.owner_generation = 0;
            assert_eq!(
                worker.position(0).context(),
                Some(owner),
                "the next read names no owner that the refusal made stale"
            );
        }
        worker
            .shared
            .progress
            .rewind(Vec::new(), None)
            .await
            .unwrap();

        assert_eq!(
            stored_offsets(&cluster),
            [4],
            "owner changes again: {owner_changes_again}: the lost read still moves the offset back"
        );
        assert_eq!(
            stored_owners(&cluster),
            [owner.owner_generation],
            "owner changes again: {owner_changes_again}"
        );
    }
}

#[tokio::test]
async fn given_a_queued_batch_of_an_earlier_session_when_closing_should_rewind_before_it_under_no_owner()
 {
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, mut receiver) = worker_of(committing(builder_on(client, group())));
    read_under_the_earlier_owner(&mut worker);
    assert!(worker.apply(grouped(&worker, SESSION + 1, VERSION + 1, vec![vec![0]])));

    worker
        .shared
        .progress
        .rewind(next_batches(&mut receiver), None)
        .await
        .unwrap();

    assert_eq!(stored_offsets(&cluster), [2]);
    assert_eq!(stored_owners(&cluster), [0]);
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
    worker
        .shared
        .progress
        .rewind(Vec::new(), None)
        .await
        .unwrap();
    assert_eq!(stored_offsets(&cluster), [4]);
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
