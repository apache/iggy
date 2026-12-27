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

const KEY: [u8; 32] = [1; 32];

#[tokio::test]
async fn new_generation_resumes_after_the_last_delivered_message() {
    let (mut worker, mut receiver) = worker_of(standalone([0]).start(PollingStrategy::first()));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    for (delivered, resumed) in [(false, PollingStrategy::offset(0)), (true, at(0, 1))] {
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            worker.position(0),
            0,
            Ok(batch(0, [0, 1, 2], 9)),
        ));
        let batches = next_batches(&mut receiver);
        if delivered {
            worker
                .shared
                .progress
                .deliver(&batches[0].checkpoint_at(0).unwrap());
        }
        let stale = assigned(&worker, SESSION, VERSION, [0]);
        worker.invalidate();
        assert!(
            !worker.apply(stale),
            "a refresh from before the new epoch is read again"
        );
        assert_eq!(worker.partitions, Vec::<u32>::new());
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
        assert_eq!(worker.partitions, [0]);
        assert_eq!(
            worker.position(0),
            resumed,
            "the batch that the application did not take is fetched again"
        );
    }
}

#[tokio::test]
async fn rebalance_keeps_the_position_of_a_partition_that_stays_with_the_member() {
    const NEW_SESSION: u64 = SESSION + 1;
    let (mut worker, mut receiver) =
        worker_of(builder_for(group()).start(PollingStrategy::first()));
    let progress = Arc::clone(&worker.shared.progress);
    let generation = |partition| progress.generation(partition);
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0, 1, 2])));
    for partition in [0, 2] {
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            worker.position(partition),
            partition,
            Ok(batch(partition, [0, 1, 2], 9)),
        ));
        let delivered = next_batches(&mut receiver)[0].checkpoint_at(0).unwrap();
        progress.deliver(&delivered);
    }
    let before = [0, 1, 2].map(generation);

    assert!(worker.apply(assigned(&worker, SESSION, VERSION + 1, [0, 1, 3])));
    assert_eq!(
        worker.position(0),
        at(0, 1),
        "the partition continues after its last delivered message"
    );
    assert_eq!(
        [generation(0), generation(1)],
        [before[0], before[1]],
        "a partition that stays keeps its generation"
    );
    assert_eq!(
        generation(2),
        None,
        "a revoked partition loses its generation"
    );
    assert!(
        generation(3).is_some() && !before.contains(&generation(3)),
        "a newly assigned partition starts a new generation"
    );
    assert!(
        !worker.positions.contains_key(&2),
        "a partition that left starts over when it comes back"
    );

    assert!(worker.apply(assigned(&worker, SESSION, VERSION + 2, [0, 1, 2, 3])));
    assert!(
        generation(2).is_some() && generation(2) != before[2],
        "a partition that comes back starts a new generation"
    );

    assert!(worker.apply(assigned(&worker, NEW_SESSION, VERSION + 2, [0, 1, 2, 3])));
    assert_eq!(
        worker.position(0),
        at(0, 1),
        "a session change alone is no leave"
    );
    assert_eq!(generation(0), before[0], "in the same generation");
}

#[tokio::test]
async fn committing_member_retries_a_lost_fetch_until_the_partition_changes_owner() {
    let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0], vec![1]])));
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    worker.complete(reply_of(&worker, 0, &[served(0, &[3, 4], 5)]));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [3, 4]);
    let retried = worker.position(0);

    worker.complete(failure_of(
        &worker,
        1,
        IggyError::FetchProgressUncertain(OPERATION),
    ));
    assert!(
        worker.retry_at.contains_key(&1)
            && !worker.stopped.contains(&1)
            && worker.shared.progress.blocked(1).is_none(),
        "the next read of a lost reply finds what it committed"
    );
    worker.flush_errors();
    assert!(receiver.is_empty());

    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    worker.complete(failure_of(&worker, 0, IggyError::TransientNotCommitted));
    assert!(
        worker.retry_at.contains_key(&0)
            && !worker.stopped.contains(&0)
            && worker.shared.progress.blocked(0).is_none(),
        "a lost reply is a transient, so the partition retries"
    );
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError::new(Some(0), IggyError::TransientNotCommitted)
    );

    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 1, vec![vec![0]])));
    assert_eq!(
        worker.position(0),
        retried,
        "`Next` would start after the batches that the server may have committed"
    );
    worker.flush_errors();
    let lost = next_error(&mut receiver);
    assert_eq!(lost.partition_id, Some(1));
    assert_eq!(lost.error, IggyError::FetchProgressUncertain(OPERATION));

    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 2, Vec::new())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION + 3, vec![vec![0]])));
    assert_eq!(
        worker.position(0),
        PollingStrategy::next(),
        "a partition that moved away and back resolves its position again"
    );
    worker.flush_errors();
    assert!(
        receiver.is_empty(),
        "a moved partition without an unresolved lost read reports nothing"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_message_that_does_not_decrypt_when_polled_should_deliver_the_messages_before_it_and_skip_it_after_a_seek()
 {
    const FAILED: u64 = 4;
    let encryptor = encryptor();
    let (mut worker, mut receiver) = encrypted_worker(standalone([0]), &encryptor);
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        worker.position(0),
        0,
        Ok(sealed_batch(&encryptor, &[3, FAILED, 5], Some(FAILED))),
    ));
    assert_eq!(
        offsets(&next_batches(&mut receiver)[0]),
        [3],
        "the messages before the failed one arrive first"
    );
    worker.flush_errors();
    let skip = at(0, FAILED + 1);
    assert_eq!(
        next_error(&mut receiver),
        ReadError {
            partition_id: Some(0),
            error: IggyError::CannotDecryptData,
            skip: Some(skip),
            offset: None,
            first_missing: None,
            revoked: false,
            record: None,
            lost: None,
        }
    );
    assert_eq!(
        worker.position(0),
        at(0, FAILED),
        "the partition reads the failed message again"
    );
    assert_eq!(
        worker.retry_at.get(&0).copied(),
        Some(Instant::now() + worker.config.retry_interval)
    );

    advance(worker.config.retry_interval).await;
    worker
        .retry_at
        .retain(|_, deadline| *deadline > Instant::now());
    worker.schedule();
    assert!(
        worker.active.contains_key(&0),
        "the partition retries after the retry interval"
    );
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, FAILED),
        0,
        Ok(sealed_batch(&encryptor, &[FAILED, 5], Some(FAILED))),
    ));
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver).skip,
        Some(skip),
        "the message fails again until a seek"
    );
    assert!(receiver.is_empty());

    worker.shared.progress.seek(0, skip);
    worker.apply_seeks();
    assert!(!worker.retry_at.contains_key(&0), "a seek ends the retry");
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        skip,
        0,
        Ok(sealed_batch(&encryptor, &[5], None)),
    ));
    assert_eq!(
        offsets(&next_batches(&mut receiver)[0]),
        [5],
        "the seek reads on after the failed message"
    );
    assert_eq!(worker.position(0), at(0, 6));
}

#[tokio::test]
async fn committing_member_sends_one_fetch_per_group_on_demand() {
    let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(
        &worker,
        SESSION,
        VERSION,
        vec![vec![0, 2], vec![1]]
    )));
    if worker.config.on_read() {
        for (partition, offset) in [(0, 0), (1, 0), (2, 0)] {
            worker
                .positions
                .insert(partition, next_at(partition, offset));
        }
    }
    worker.schedule();
    assert!(
        worker.tasks.is_empty(),
        "no fetch before the application asks"
    );
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    worker.schedule();
    assert_eq!(worker.tasks.len(), 2, "one fetch per primary group");
    assert_eq!(fetch_of(&worker, 0), fetch_of(&worker, 2));

    worker.complete(failure_of(&worker, 1, IggyError::TransientNotAccepted));
    assert!(worker.retry_at.contains_key(&1), "the partition retries");
    worker.flush_errors();
    assert!(
        receiver.is_empty(),
        "a refused committing fetch stored nothing, so it retries without an error"
    );
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert!(
        !worker.active.contains_key(&1),
        "a refused partition waits for its retry"
    );

    let epoch = worker.epoch;
    worker.complete(reply_of(
        &worker,
        0,
        &[
            served(0, &[0], 1),
            refused(2, &IggyError::ConsumerGroupPartitionNotOwned(1, 2)),
        ],
    ));
    assert_eq!(
        worker.epoch, epoch,
        "a moved partition keeps the other sections of its reply"
    );
    assert!(
        worker.refresh_now && worker.positions.contains_key(&2),
        "a partition that is not owned keeps its position and refreshes the assignment at once"
    );
    assert_eq!(
        next_batches(&mut receiver)[0].partition_id,
        0,
        "the server committed the batch, so the application gets it"
    );
    worker.flush_errors();
    assert!(receiver.is_empty(), "a moved partition reports nothing");
}

#[tokio::test]
async fn group_fetch_starts_the_next_fetch_from_the_section_table() {
    let (mut worker, mut receiver) = fetching_worker();
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    let partitions = worker.partitions.clone();
    worker.schedule();
    assert_eq!(
        worker.tasks.len(),
        1,
        "one fetch reads every partition of the group"
    );
    let first = fetch_of(&worker, 0);
    assert!(
        partitions
            .iter()
            .all(|partition| fetch_of(&worker, *partition) == first)
    );

    worker.complete(reply_of(&worker, 3, &[served(3, &[5, 6], 7)]));
    let next = fetch_of(&worker, 3);
    assert!(
        next != first
            && partitions
                .iter()
                .all(|partition| fetch_of(&worker, *partition) == next),
        "the next fetch reads every partition again"
    );
    assert_eq!(worker.position(3), at(3, 7));
    let batches = next_batches(&mut receiver);
    assert_eq!(
        (batches[0].partition_id, offsets(&batches[0])),
        (3, vec![5, 6])
    );
}

#[tokio::test(start_paused = true)]
async fn partitions_that_turn_idle_share_a_second_fetch_until_the_main_fetch_ends() {
    let (mut worker, _receiver) = fetching_worker();
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.retry(&[0, 1]);
    worker.schedule();
    let main = worker.active[&2].task.id();
    assert!(!worker.active.contains_key(&0));

    worker.retry_at.remove(&0);
    worker.schedule();
    let first = worker.active[&0].task.id();
    assert!(
        first != main && worker.active[&0].kind == FetchKind::Second,
        "a partition that turns idle while the main fetch parks goes into a second fetch"
    );
    assert!(
        timeout(Duration::from_millis(1), worker.tasks.join_next())
            .await
            .is_err(),
        "a second fetch cancels nothing"
    );

    worker.retry_at.remove(&1);
    worker.schedule();
    let second = worker.active[&1].task.id();
    assert_eq!(
        worker.active[&0].task.id(),
        second,
        "partitions that turn idle share the second fetch"
    );
    assert_eq!(
        worker.active[&2].task.id(),
        main,
        "the main fetch keeps its partitions"
    );
    let replaced = worker.tasks.join_next_with_id().await.unwrap();
    assert!(
        replaced.is_err_and(|error| error.is_cancelled() && error.id() == first),
        "a newly idle partition restarts only the second fetch"
    );

    worker.complete(reply_of(&worker, 2, &[]));
    let next = fetch_of(&worker, 0);
    assert!(
        worker.active[&0].kind == FetchKind::Main
            && worker
                .partitions
                .iter()
                .all(|partition| fetch_of(&worker, *partition) == next),
        "the next main fetch takes every idle partition"
    );
    let replaced = worker.tasks.join_next_with_id().await.unwrap();
    assert!(
        replaced.is_err_and(|error| error.is_cancelled() && error.id() == second),
        "the next main fetch cancels the second"
    );
}

#[tokio::test]
async fn changed_groups_restart_only_the_fetches_that_commit_nothing() {
    for builder in [builder_for(group()), committing(builder_for(group()))] {
        let (mut worker, _receiver) = worker_of(builder);
        let on_read = worker.config.on_read();
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        worker.shared.demand.store(true, ORDERING);
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
        if worker.config.on_read() {
            for (partition, offset) in [(0, 0), (1, 0)] {
                worker
                    .positions
                    .insert(partition, next_at(partition, offset));
            }
        }
        worker.schedule();
        let fetch = worker.active[&0].task.id();
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
        worker.schedule();
        assert_eq!(
            worker.active[&0].task.id(),
            fetch,
            "a refresh that keeps the groups keeps the fetches"
        );

        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0], vec![1]])));
        worker.schedule();
        if on_read {
            assert!(
                worker.active[&0].task.id() == fetch && worker.tasks.len() == 1,
                "a committing fetch runs on, and its partitions wait for its reply"
            );
        } else {
            assert!(
                worker.active[&0].task.id() != fetch
                    && fetch_of(&worker, 0) != fetch_of(&worker, 1),
                "the fetches start over in the new groups"
            );
        }

        worker.invalidate();
        assert_eq!(
            worker.tasks.len(),
            usize::from(on_read),
            "a rewind cancels only the fetches that commit nothing"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn committing_shutdown_waits_for_its_fetch_and_cancels_its_checks() {
    let (mut worker, receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    worker.positions.insert(1, PollingStrategy::last());
    let delivered = Checkpoint::new(0, 4, PartitionContext::default());
    worker.shared.progress.deliver(&delivered);
    worker.shared.progress.record_commit(delivered);
    worker.shared.demand.store(true, ORDERING);
    worker.positions.insert(0, next_at(0, 5));
    worker.schedule();
    assert_eq!(worker.active[&0].kind, FetchKind::Main);
    assert_eq!(
        worker.active[&1].kind,
        FetchKind::Check,
        "a last start resolves with a poll that commits nothing"
    );

    let started = Instant::now();
    worker.finish_fetches().await;
    assert!(worker.tasks.is_empty());
    assert_eq!(
        started.elapsed(),
        worker.request_timeout(),
        "close waits for the committing fetch until its deadline and no longer"
    );
    assert_eq!(
        worker.shared.progress.last_committed(0),
        Some(delivered),
        "a fetch that never left the client hides no commit"
    );
    worker.flush_errors();
    assert!(
        receiver.is_empty(),
        "a committing fetch that stored nothing retries without an error"
    );
    assert!(
        !worker.retry_at.contains_key(&1),
        "close cancels the check, which commits nothing"
    );
}

#[tokio::test]
async fn served_targets_go_last_and_next_targets_continue_from_an_offset() {
    let (mut worker, _receiver) = fetching_worker();
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    let partitions = worker.partitions.clone();
    let order = |worker: &Worker| -> Vec<u32> {
        worker
            .fetch_targets(partitions.clone())
            .into_iter()
            .map(|(partition, ..)| partition)
            .collect()
    };
    worker.schedule();
    worker.complete(reply_of(
        &worker,
        0,
        &[served(0, &[3, 4], 5), served(1, &[], 9)],
    ));
    assert_eq!(worker.position(0), at(0, 5));
    assert_eq!(
        worker.position(1),
        at(1, 9),
        "a `Next` target continues from its section, also without a read"
    );
    assert_eq!(
        worker.position(2),
        PollingStrategy::next(),
        "a target without a section keeps its position"
    );
    let first = order(&worker);
    assert!(
        first.last() == Some(&0) && first[..2] == [1, 2],
        "a served target goes to the end of the next fetch"
    );

    worker.complete(reply_of(&worker, 1, &[served(1, &[9], 10)]));
    assert_eq!(
        order(&worker)[partitions.len() - 2..],
        [0, 1],
        "the target served last goes last"
    );
}

#[tokio::test]
async fn refused_sections_resync_only_their_partitions() {
    let (mut worker, mut receiver) = fetching_worker();
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.positions.insert(1, continuation_at(1, 11, CONTEXT));
    for (partition, offset) in [(2, 21), (3, 31), (4, 41)] {
        worker.positions.insert(partition, at(partition, offset));
    }
    worker.schedule();
    let epoch = worker.epoch;
    worker.complete(reply_of(
        &worker,
        0,
        &[
            served(0, &[0], 1),
            refused(1, &IggyError::HistoryUnavailable),
            refused(2, &IggyError::NotPrimary),
            refused(4, &IggyError::ConsumerGroupPartitionNotOwned(1, 4)),
        ],
    ));
    assert_eq!(
        next_batches(&mut receiver)[0].partition_id,
        0,
        "the healthy section reaches the application"
    );
    assert_eq!(
        worker.epoch, epoch,
        "a moved partition keeps the other sections of its reply"
    );
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError::new(Some(1), IggyError::HistoryUnavailable),
        "a lost history reaches the application"
    );
    assert!(
        receiver.is_empty(),
        "a moved primary and a moved partition report nothing"
    );
    assert!(
        !worker.positions.contains_key(&1)
            && worker.stopped.contains(&1)
            && !worker.retry_at.contains_key(&1),
        "a lost history stops its partition until a seek"
    );
    assert!(
        worker.positions.contains_key(&4),
        "a partition that is not owned keeps its position until a refresh shows it leave"
    );
    assert!(
        worker.refresh_now,
        "a moved primary groups the partitions again"
    );
    assert!(worker.retry_at.contains_key(&2) && worker.retry_at.contains_key(&4));
    assert_eq!(
        worker.position(3),
        at(3, 31),
        "a target without a section keeps its position"
    );
    assert!(
        worker.active.contains_key(&3) && !worker.active.contains_key(&1),
        "the next fetch leaves out only the refused partitions"
    );
}

#[tokio::test]
async fn refused_fetch_probes_each_target_alone() {
    let (mut worker, mut receiver) = fetching_worker();
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    let partitions = worker.partitions.clone();
    let read = continuation_at(4, 21, CONTEXT);
    worker.positions.insert(4, read);
    worker.positions.insert(6, at(6, 31));
    worker.schedule();
    worker.complete(failure_of(&worker, 0, IggyError::HistoryUnavailable));
    assert_eq!(
        worker.probing,
        partitions.iter().copied().collect(),
        "a refusal before the first read names no target, so each one probes alone"
    );
    worker.flush_errors();
    assert!(receiver.is_empty(), "only a probe reports the lost history");
    assert_eq!(worker.positions.get(&4), Some(&read));

    worker.complete(polled(
        &worker,
        FetchKind::Check,
        read,
        4,
        Err(IggyError::HistoryUnavailable),
    ));
    assert!(
        !worker.positions.contains_key(&4) && worker.stopped.contains(&4),
        "a lost history stops its partition until a seek"
    );
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError::new(Some(4), IggyError::HistoryUnavailable)
    );

    let epoch = worker.epoch;
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        at(6, 31),
        6,
        Err(IggyError::ConsumerGroupPartitionNotOwned(1, 6)),
    ));
    assert!(
        worker.positions.contains_key(&6)
            && worker.retry_at.contains_key(&6)
            && worker.refresh_now
            && worker.epoch == epoch,
        "a partition that is not owned keeps its position and retries after the refresh"
    );
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::next(),
        5,
        Ok(batch(5, [], 0)),
    ));
    worker.flush_errors();
    assert!(
        receiver.is_empty(),
        "neither a moved partition nor a probe delivers"
    );

    worker.schedule();
    assert_eq!(
        worker.active[&5].kind,
        FetchKind::Main,
        "a partition that passed its probe joins the group fetch again"
    );
    assert!(
        worker
            .active
            .iter()
            .all(|(partition, active)| *partition == 5 || active.kind == FetchKind::Check),
        "a probing partition is left out of the group fetch"
    );
}

#[tokio::test]
async fn fetched_batch_that_does_not_decrypt_keeps_its_position() {
    let (mut worker, mut receiver) =
        in_one_group(encrypted_worker(builder_for(group()), &encryptor()));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.positions.insert(0, PollingStrategy::offset(3));
    worker.schedule();
    worker.complete(reply_of(
        &worker,
        0,
        &[served(0, &[3, 4], 5), served(1, &[], 9)],
    ));
    assert_eq!(
        worker.position(0),
        at(0, 3),
        "a batch that does not decrypt keeps its position"
    );
    assert!(
        worker.retry_at.contains_key(&0) && !worker.active.contains_key(&0),
        "the next fetch leaves the partition out until its retry"
    );
    assert_eq!(worker.position(1), at(1, 9));
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError {
            partition_id: Some(0),
            error: IggyError::CannotDecryptData,
            skip: Some(at(0, 4)),
            offset: Some(3),
            first_missing: None,
            revoked: false,
            record: Some(Bytes::from(vec![0; BATCH_MESSAGE_HEADER_SIZE])),
            lost: None,
        },
        "the error names the message and carries its record as served"
    );
    assert!(receiver.is_empty());
}

#[tokio::test]
async fn given_undecodable_healthy_data_beside_unknown_progress_should_keep_its_start_until_retry_succeeds()
 {
    let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    let context = PartitionContext {
        incarnation: 3,
        owner_generation: 4,
        metadata_op: 5,
    };
    let delivered = Checkpoint::new(0, 6, context);
    worker.shared.progress.deliver(&delivered);
    worker.shared.progress.record_commit(delivered);
    worker.shared.demand.store(true, ORDERING);
    if worker.config.on_read() {
        for (partition, offset) in [(0, 7), (1, 0)] {
            worker
                .positions
                .insert(partition, next_at(partition, offset));
        }
    }
    worker.schedule();
    let fetch = fetch_of(&worker, 0);
    let (mut header, _) = served(0, &[7], 8);
    header.context = context;
    header.records_len = 1;
    let mut response = sections(&[
        (header, vec![0]),
        refused(1, &IggyError::TransientNotCommitted),
    ]);
    response[1].status = Err(IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(reply(
        &worker,
        fetch,
        targets_of(&worker, fetch),
        Ok(response),
    ));
    let start = worker.shared.progress.undecoded(0).unwrap();
    assert_eq!((start.offset(), start.context()), (7, context));
    assert_eq!(
        worker.shared.progress.undecoded(1),
        Some(Checkpoint::new(1, 0, PartitionContext::default()))
    );
    assert_eq!(
        worker.position(0),
        continuation_at(0, 7, context),
        "the committed records are read again from their start"
    );
    assert_eq!(
        worker.shared.progress.last_committed(0),
        None,
        "the server committed records that never arrived, so the close stores the delivered offset again"
    );
    assert_eq!(worker.shared.progress.blocked(1), None);
    assert_eq!(worker.abandoning, [(OPERATION, vec![1])]);
    worker.flush_errors();
    let undecoded = next_error(&mut receiver);
    assert_eq!(
        (undecoded.partition_id, undecoded.skip),
        (Some(0), Some(continuation_at(0, 8, context)))
    );
    assert!(
        receiver.is_empty(),
        "a lost section is no error of the reader"
    );

    worker.retry_at.clear();
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    let (mut retry, records) = served(0, &[7], 8);
    retry.context = context;
    worker.complete(reply_of(&worker, 0, &[(retry, records)]));
    assert_eq!(
        offsets(&next_batches(&mut receiver)[0]),
        [7],
        "the retry from the start delivers the records"
    );
    assert_eq!(
        worker.position(0),
        PollingStrategy::continuation(0, PollingKind::Next, 8, context)
    );
    assert_eq!(
        worker.shared.progress.undecoded(0),
        None,
        "a successful retry removes the saved start"
    );

    worker.shared.progress.remember_undecoded(start);
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    let (mut recreated, records) = served(0, &[0], 1);
    recreated.context = PartitionContext {
        incarnation: context.incarnation + 1,
        ..context
    };
    worker.complete(reply_of(&worker, 0, &[(recreated, records)]));
    assert_eq!(
        worker.shared.progress.undecoded(0),
        None,
        "a new incarnation must not reuse the old rewind context"
    );
}

#[tokio::test]
async fn section_that_does_not_decode_is_read_again_from_its_start() {
    for stale in [served(0, &[5], 6), refused(0, &IggyError::InvalidSizeBytes)] {
        let (mut worker, mut receiver) = fetching_worker();
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        worker.positions.insert(0, PollingStrategy::offset(3));
        worker.schedule();
        let (mut header, records) = served(0, &[3], 5);
        header.messages_count = 2;
        worker.complete(reply_of(&worker, 0, &[(header, records)]));
        let start = at(0, 3);
        assert_eq!(
            worker.position(0),
            start,
            "the records are read again from their start"
        );
        assert!(worker.read_alone.contains(&0));
        worker.flush_errors();
        assert!(
            receiver.is_empty(),
            "a failure of two messages names neither of them"
        );

        let fetch = fetch_of(&worker, 0);
        worker.complete(reply(
            &worker,
            fetch,
            vec![(0, at(0, 5), worker.generation(0))],
            Ok(sections(&[stale])),
        ));
        assert_eq!(
            worker.position(0),
            start,
            "a fetch sent before the failure reads stale"
        );
        worker.flush_errors();
        assert!(receiver.is_empty());
        assert_eq!(worker.active[&0].kind, FetchKind::Alone);

        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            start,
            0,
            Err(IggyError::InvalidMessagesCount),
        ));
        assert_eq!(worker.position(0), start);
        assert!(
            worker.read_alone.contains(&0) && worker.retry_at.contains_key(&0),
            "the retry reads the message alone again"
        );
        worker.flush_errors();
        assert_eq!(
            next_error(&mut receiver),
            ReadError {
                partition_id: Some(0),
                error: IggyError::InvalidMessagesCount,
                skip: Some(at(0, 4)),
                offset: None,
                first_missing: None,
                revoked: false,
                record: None,
                lost: None,
            }
        );
    }
}

#[tokio::test]
async fn given_a_section_that_does_not_decode_when_its_messages_read_alone_should_read_alone_to_its_end()
 {
    const START: u64 = 3;
    const END: u64 = START + 4;
    let (mut worker, _receiver) = fetching_worker();
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.positions.insert(0, at(0, START));
    worker.schedule();
    let (mut header, records) = served(0, &[START], END);
    header.messages_count = 4;
    worker.complete(reply_of(&worker, 0, &[(header, records)]));
    assert!(worker.read_alone.contains(&0));

    for offset in START..END {
        assert!(
            worker.read_alone.contains(&0),
            "offset {offset}: a message of the section is read alone"
        );
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            at(0, offset),
            0,
            Ok(batch(0, [offset], offset + 1)),
        ));
    }

    assert_eq!(worker.position(0), at(0, END));
    assert!(
        !worker.read_alone.contains(&0),
        "past the section the group fetch reads the partition again"
    );
}

#[tokio::test]
async fn given_a_last_start_when_the_epoch_changes_before_a_delivery_should_read_again_from_the_resolved_start()
 {
    let (mut worker, _receiver) = worker_of(standalone([0]).start(PollingStrategy::last()));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        PollingStrategy::last(),
        0,
        Ok(batch(0, [7, 8], 9)),
    ));
    assert_eq!(worker.position(0), at(0, 9));

    worker.invalidate();

    assert_eq!(
        worker.position(0),
        at(0, 7),
        "a new `Last` read would skip the messages that arrived since the first one"
    );
}

#[tokio::test(start_paused = true)]
async fn given_auto_commit_when_a_rebalance_takes_a_partition_away_should_store_its_counted_position()
 {
    const COUNTED: u64 = 7;
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(builder_on(client, group()).options(PollOptions {
        commit: CommitPolicy::Auto(AutoCommit::default()),
        ..PollOptions::default()
    }));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0, 1])));
    let progress = Arc::clone(&worker.shared.progress);
    let stamp = progress.stamp(worker.generation(1));
    progress.count(
        Checkpoint::stamped(1, COUNTED, PartitionContext::default(), Some(stamp)),
        1,
        false,
    );

    assert!(worker.apply(assigned(&worker, SESSION, VERSION + 1, [0])));
    progress.flush_counted().await.unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [COUNTED],
        "the count of the partition that left is stored, not dropped with its generation"
    );
}

#[tokio::test]
async fn given_a_committing_read_alone_when_its_message_does_not_decode_should_remember_it_for_the_close()
 {
    const BAD: u64 = 4;
    let (mut worker, _receiver) = worker_of(committing(standalone([0])));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, at(0, BAD));
    worker.read_alone.insert(0);

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, BAD),
        0,
        Err(IggyError::CannotReadMessagePayload),
    ));

    assert_eq!(
        worker.shared.progress.undecoded(0),
        Some(Checkpoint::new(0, BAD, PartitionContext::default())),
        "the server stored the offset of the message, so the close moves it back"
    );
}

#[tokio::test]
async fn given_a_committed_section_that_does_not_decode_when_read_alone_should_deliver_the_good_message_and_skip_only_the_bad_one()
 {
    const GOOD: u64 = 3;
    const BAD: u64 = GOOD + 1;
    let (mut worker, mut receiver) = in_one_group(worker_of(committing(builder_for(group()))));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.positions.insert(0, at(0, GOOD));
    worker.shared.demand.store(true, ORDERING);
    if worker.config.on_read() {
        for partition in worker.partitions.clone() {
            worker
                .positions
                .entry(partition)
                .or_insert_with(|| next_at(partition, 0));
        }
    }
    worker.schedule();
    let (mut header, records) = served(0, &[GOOD], BAD + 1);
    header.messages_count = 2;
    worker.complete(reply_of(&worker, 0, &[(header, records)]));
    assert_eq!(worker.position(0), at(0, GOOD));
    worker.flush_errors();
    assert!(
        receiver.is_empty(),
        "a failure of two messages names neither of them"
    );

    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(worker.active[&0].kind, FetchKind::Alone);
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, GOOD),
        0,
        Ok(batch(0, [GOOD], BAD)),
    ));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [GOOD]);
    assert_eq!(worker.position(0), at(0, BAD));
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(
        worker.active[&0].kind,
        FetchKind::Alone,
        "the next message of the section reads alone, not in a group fetch"
    );

    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        at(0, BAD),
        0,
        Err(IggyError::CannotReadMessagePayload),
    ));
    assert_eq!(worker.position(0), at(0, BAD));
    assert!(
        worker.read_alone.contains(&0) && worker.retry_at.contains_key(&0),
        "the retry reads the message alone again"
    );
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError {
            partition_id: Some(0),
            error: IggyError::CannotReadMessagePayload,
            skip: Some(at(0, BAD + 1)),
            offset: None,
            first_missing: None,
            revoked: false,
            record: None,
            lost: None,
        }
    );
}

#[tokio::test]
async fn given_partial_unknown_progress_when_fetch_completes_should_deliver_healthy_data_and_read_the_lost_target_again()
 {
    let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    worker.shared.demand.store(true, ORDERING);
    if worker.config.on_read() {
        for (partition, offset) in [(0, 7), (1, 0)] {
            worker
                .positions
                .insert(partition, next_at(partition, offset));
        }
    }
    worker.schedule();
    let fetch = fetch_of(&worker, 0);
    let mut response = sections(&[
        served(0, &[7], 8),
        refused(1, &IggyError::TransientNotCommitted),
    ]);
    response[1].status = Err(IggyError::FetchProgressUncertain(OPERATION));
    worker.complete(reply(
        &worker,
        fetch,
        targets_of(&worker, fetch),
        Ok(response),
    ));
    worker.flush_errors();
    let batches = next_batches(&mut receiver);
    assert_eq!(
        (batches.len(), batches[0].partition_id, offsets(&batches[0])),
        (1, 0, vec![7]),
        "the committed data reaches the application"
    );
    assert!(
        receiver.is_empty(),
        "a lost section is no error of the reader"
    );
    assert_eq!(worker.shared.progress.blocked(1), None);
    assert_eq!(worker.abandoning, [(OPERATION, vec![1])]);

    worker.retry_at.clear();
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert!(
        worker.active.contains_key(&1),
        "the lost target reads again, and its read finds what the lost one committed"
    );
}

#[tokio::test]
async fn blocked_lane_of_a_target_holds_only_its_partition() {
    let (mut worker, mut receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    let delivered = Checkpoint::new(1, 7, PartitionContext::default());
    worker.shared.progress.deliver(&delivered);
    worker.shared.progress.record_commit(delivered);
    worker.shared.demand.store(true, ORDERING);
    if worker.config.on_read() {
        for (partition, offset) in [(0, 0), (1, 8)] {
            worker
                .positions
                .insert(partition, next_at(partition, offset));
        }
    }
    worker.schedule();
    worker.complete(failure_of(
        &worker,
        0,
        IggyError::PartitionLaneBlocked(1, OPERATION),
    ));
    assert_eq!(
        worker.shared.progress.last_committed(1),
        Some(delivered),
        "a fetch refused before its read commits nothing, so no close store moves the offset back"
    );
    assert_eq!(
        (
            worker.shared.progress.blocked(1),
            worker.shared.progress.blocked(0)
        ),
        (Some(OPERATION), None)
    );
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError::new(Some(1), IggyError::PartitionLaneBlocked(1, OPERATION))
    );

    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert!(
        worker.active.contains_key(&0) && !worker.active.contains_key(&1),
        "the other target is fetched again"
    );
}

#[tokio::test]
async fn committing_member_resolves_a_timestamp_start_with_a_check_that_commits_nothing() {
    const TIMESTAMP_US: u64 = 1_000;
    let (mut worker, mut receiver) = worker_of(committing(
        builder_for(group()).start(PollingStrategy::offset(0)),
    ));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    // The server holds no offset of partition 0, so it reads from the start.
    worker.positions.insert(0, PollingStrategy::offset(0));
    let timestamp = PollingStrategy::timestamp(IggyTimestamp::from(TIMESTAMP_US));
    worker.positions.insert(1, timestamp);
    worker.schedule();
    assert_eq!(
        worker.active[&1].kind,
        FetchKind::Check,
        "a check runs without demand, because it commits nothing"
    );
    assert!(
        !worker.active.contains_key(&0),
        "an offset start needs no check"
    );

    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    let fetch = fetch_of(&worker, 0);
    assert_eq!(
        targets_of(&worker, fetch),
        [(0, PollingStrategy::offset(0), worker.generation(0))],
        "an offset start goes into the fetch, which leaves out the partition of the check"
    );
    worker.complete(polled(
        &worker,
        FetchKind::Check,
        timestamp,
        1,
        Ok(batch(1, [5, 6], 9)),
    ));
    assert_eq!(
        worker.position(1),
        at(1, 5),
        "the group fetch reads the checked messages again"
    );
    assert!(receiver.is_empty(), "a check delivers nothing");

    worker.complete(reply_of(&worker, 0, &[served(0, &[0], 1)]));
    assert_eq!(offsets(&next_batches(&mut receiver)[0]), [0]);
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(
        fetch_of(&worker, 0),
        fetch_of(&worker, 1),
        "the resolved start joins the group fetch"
    );
}

#[tokio::test]
async fn group_member_should_drop_only_the_continuation_of_the_refused_partition() {
    for error in [
        IggyError::HistoryUnavailable,
        IggyError::ConsumerGroupPartitionNotOwned(1, 3),
    ] {
        let stops = error == IggyError::HistoryUnavailable;
        let (mut worker, mut receiver) = worker_of(builder_for(group()));
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [3, 4])));
        let read = continuation_at(3, 11, CONTEXT);
        worker.positions.insert(3, read);
        worker.positions.insert(4, at(4, 21));
        let epoch = worker.epoch;
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            read,
            3,
            Err(error.clone()),
        ));
        assert_eq!(
            worker.positions.contains_key(&3),
            !stops,
            "a lost history drops the continuation, and a partition that is not owned keeps it"
        );
        assert_eq!(worker.positions.get(&4), Some(&at(4, 21)));
        assert_eq!(
            worker.epoch, epoch,
            "a refused partition keeps the reads of the others"
        );
        assert_eq!(
            worker.stopped.contains(&3),
            stops,
            "a lost history stops its partition until a seek"
        );
        assert_eq!(
            worker.retry_at.contains_key(&3),
            !stops,
            "a partition that is not owned retries after the refresh"
        );
        worker.flush_errors();
        if stops {
            assert_eq!(next_error(&mut receiver), ReadError::new(Some(3), error));
            worker.shared.progress.seek(3, PollingStrategy::offset(5));
            worker.apply_seeks();
            assert!(
                worker.is_idle(3) && worker.position(3) == PollingStrategy::offset(5),
                "a seek resumes the partition from its start"
            );
        } else {
            assert!(
                receiver.is_empty(),
                "a partition that is not owned reports nothing"
            );
            assert!(worker.refresh_now);
        }
    }
}

fn encryptor() -> Arc<EncryptorKind> {
    Arc::new(EncryptorKind::Aes256Gcm(
        Aes256GcmEncryptor::new(&KEY).unwrap(),
    ))
}

fn encrypted_worker(builder: ReaderBuilder, encryptor: &Arc<EncryptorKind>) -> (Worker, Replies) {
    let (mut config, shared) = builder.into_parts().unwrap();
    config.encryptor = Some(Arc::clone(encryptor));
    worker_on(config, shared)
}

/// A batch of partition 0 with a message at each of `offsets`, whose payloads `encryptor`
/// sealed, except the one at `unsealed`.
fn sealed_batch(
    encryptor: &EncryptorKind,
    offsets: &[u64],
    unsealed: Option<u64>,
) -> PolledMessages {
    let messages: Vec<_> = offsets
        .iter()
        .map(|&offset| {
            let mut message = message_at(offset);
            if Some(offset) != unsealed {
                message.payload = Bytes::from(encryptor.encrypt(&message.payload).unwrap());
            }
            message
        })
        .collect();
    PolledMessages::new(
        PartitionContext::default(),
        0,
        offsets.last().copied().unwrap_or_default(),
        u32::try_from(messages.len()).unwrap(),
        messages,
    )
}
