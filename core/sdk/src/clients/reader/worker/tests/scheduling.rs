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

/// The messages that a partition holds after a section of [`behind_head`].
const BACKLOG: u64 = 100;

#[tokio::test]
async fn given_a_next_start_when_a_poll_returns_nothing_should_stay_next() {
    for builder in [standalone([0]), committing(standalone([0]))] {
        let (mut worker, receiver) = worker_of(builder);
        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            PollingStrategy::next(),
            0,
            Ok(batch(0, [], 9)),
        ));
        assert_eq!(
            worker.position(0),
            PollingStrategy::next(),
            "only a fetch section resolves `Next` without a message"
        );
        assert!(receiver.is_empty());
    }
}

#[tokio::test]
async fn given_a_last_start_when_reads_return_nothing_should_keep_it_until_one_reads() {
    for builder in [builder_for(group()), committing(builder_for(group()))] {
        let (mut worker, mut receiver) = worker_of(builder.start(PollingStrategy::last()));
        let on_read = worker.config.on_read();
        let kind = if on_read {
            FetchKind::Check
        } else {
            FetchKind::Alone
        };
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        worker.schedule();
        assert_eq!(
            worker.active[&0].kind,
            FetchKind::Lookup,
            "an explicit group start captures the stored offset before reading"
        );
        worker.complete(looked_up(&worker, 0, Ok(false)));
        worker.schedule();
        assert_eq!(
            worker.active[&0].kind, kind,
            "a `Last` start reads alone before the group fetch"
        );
        worker.complete(polled(
            &worker,
            kind,
            PollingStrategy::last(),
            0,
            Ok(batch(0, [], 9)),
        ));
        assert_eq!(
            worker.position(0),
            PollingStrategy::last(),
            "an empty read keeps the start"
        );
        worker.schedule();
        assert_eq!(worker.active[&0].kind, kind, "the start takes another read");
        worker.complete(polled(
            &worker,
            kind,
            PollingStrategy::last(),
            0,
            Ok(batch(0, [7, 8], 9)),
        ));
        if on_read {
            assert_eq!(
                worker.position(0),
                at(0, 7),
                "a check moves the position to its first message, which the committing fetch reads again"
            );
            assert!(receiver.is_empty(), "a check delivers nothing");
        } else {
            assert_eq!(worker.position(0), at(0, 9));
            assert_eq!(
                offsets(&next_batches(&mut receiver)[0]),
                [7, 8],
                "a poll alone delivers its batch"
            );
        }
        worker.shared.demand.store(true, ORDERING);
        worker.schedule();
        assert_eq!(
            worker.active[&0].kind,
            FetchKind::Main,
            "the resolved start joins the group fetch"
        );
    }
}

#[tokio::test]
async fn given_a_seek_when_a_read_of_the_older_generation_completes_should_drop_it_without_advance()
{
    const SEEK: u64 = 10;
    for builder in [builder_for(group()), committing(builder_for(group()))] {
        let (mut worker, mut receiver) = worker_of(builder);
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
        worker.shared.demand.store(true, ORDERING);
        if worker.config.on_read() {
            for (partition, offset) in [(0, 3), (1, 7)] {
                worker
                    .positions
                    .insert(partition, next_at(partition, offset));
            }
        }
        worker.schedule();
        let fetch = reply_of(&worker, 0, &[served(0, &[3, 4], 5), served(1, &[7], 8)]);
        let poll = polled(
            &worker,
            FetchKind::Alone,
            worker.position(0),
            0,
            Ok(batch(0, [3, 4], 5)),
        );
        worker
            .shared
            .progress
            .seek(0, PollingStrategy::offset(SEEK));
        worker.apply_seeks();

        worker.complete(fetch);
        assert_eq!(
            worker.position(0),
            PollingStrategy::offset(SEEK),
            "a section of the older generation moves nothing"
        );
        let delivered: Vec<u32> = next_batches(&mut receiver)
            .iter()
            .map(|batch| batch.partition_id)
            .collect();
        assert_eq!(delivered, [1], "only the other partition delivers");
        worker.complete(poll);
        assert_eq!(
            worker.position(0),
            PollingStrategy::offset(SEEK),
            "a poll of the older generation moves nothing"
        );
        assert!(receiver.is_empty(), "nor does it deliver");
    }
}

/// The next `Next` read finds what a lost committing read stored, so the worker abandons
/// the operation itself and reads again after the retry interval, without an error.
#[tokio::test]
async fn given_an_empty_or_uncertain_fetch_section_when_closing_should_rewind_only_uncertain_progress()
 {
    for uncertain in [false, true] {
        let (client, cluster) = connect_to_one_replica().await;
        let (mut worker, _receiver) = worker_of(committing(
            builder_on(client, Consumer::default()).partitions([0]),
        ));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        // A continuation carries the history of the reply that it continues.
        worker.positions.insert(
            0,
            PollingStrategy::continuation(0, PollingKind::Next, 5, CONTEXT),
        );
        let client = worker.config.client.clone();
        let blocked = client.write().await;
        worker.shared.demand.store(true, ORDERING);
        worker.schedule();
        let fetch = fetch_of(&worker, 0);
        let (mut header, records) = served(0, &[], 5);
        header.context = CONTEXT;
        let mut response = sections(&[(header, records)]);
        if uncertain {
            response[0].status = Err(IggyError::FetchProgressUncertain(OPERATION));
        }
        worker.complete(reply(
            &worker,
            fetch,
            targets_of(&worker, fetch),
            Ok(response),
        ));
        worker.tasks.abort_all();
        drop(blocked);
        worker.abandon_lost().await;
        worker
            .shared
            .progress
            .rewind(Vec::new(), None)
            .await
            .unwrap();
        assert_eq!(
            stored_offsets(&cluster),
            if uncertain { vec![4] } else { Vec::new() }
        );
    }
}

#[tokio::test]
async fn given_http_when_a_committing_reply_is_lost_should_keep_its_partition_blocked() {
    let builder = ReaderBuilder::new(
        IggyRwLock::new(ClientWrapper::Http(HttpClient::default())),
        Identifier::numeric(1).unwrap(),
        Identifier::numeric(1).unwrap(),
        Consumer::default(),
        None,
    )
    .partitions([0]);
    let (mut worker, mut receiver) = worker_of(committing(builder));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_at(0, 5));
    worker.refuse(&[0], IggyError::FetchProgressUncertain(OPERATION));
    worker.abandon_lost().await;
    worker.flush_errors();
    assert_eq!(worker.shared.progress.blocked(0), Some(OPERATION));
    assert_eq!(
        next_error(&mut receiver),
        ReadError {
            first_missing: Some(5),
            ..ReadError::new(Some(0), IggyError::FetchProgressUncertain(OPERATION))
        }
    );
    assert_eq!(worker.abandoning, Vec::<(u64, Vec<u32>)>::new());
}

#[tokio::test]
async fn given_a_lost_committing_reply_when_completed_should_abandon_it_and_read_on() {
    let (mut worker, receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.shared.demand.store(true, ORDERING);
    worker.positions.insert(0, next_at(0, 0));
    worker.schedule();

    worker.complete(failure_of(
        &worker,
        0,
        IggyError::FetchProgressUncertain(OPERATION),
    ));

    worker.flush_errors();
    assert!(
        receiver.is_empty(),
        "a lost reply is no error of the reader"
    );
    assert_eq!(worker.shared.progress.blocked(0), None);
    assert!(!worker.stopped.contains(&0));
    assert!(worker.retry_at.contains_key(&0));
    assert_eq!(worker.abandoning, [(OPERATION, vec![0])]);
    drop(blocked_connection);
    worker.abandon_lost().await;
    assert_eq!(worker.abandoning, Vec::<(u64, Vec<u32>)>::new());
    worker.retry_at.clear();
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(worker.active[&0].kind, FetchKind::Main);
}

#[tokio::test]
async fn given_a_committing_poll_that_does_not_decode_when_it_read_from_next_should_stop_its_partition_until_a_seek()
 {
    const DELIVERED: u64 = 4;
    let undecodable = IggyError::CannotReadMessagePayload;
    for (start, stops) in [
        (PollingStrategy::next(), true),
        (at(0, DELIVERED + 1), false),
    ] {
        let (mut worker, mut receiver) = worker_of(committing(standalone([0])));
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
        let progress = Arc::clone(&worker.shared.progress);
        let delivered = Checkpoint::new(0, DELIVERED, PartitionContext::default());
        progress.deliver(&delivered);
        progress.record_commit(delivered);

        worker.complete(polled(
            &worker,
            FetchKind::Alone,
            start,
            0,
            Err(undecodable.clone()),
        ));
        worker.flush_errors();

        assert_eq!(
            next_error(&mut receiver),
            ReadError::new(Some(0), undecodable.clone()),
            "{start:?}"
        );
        assert_eq!(
            progress.last_committed(0),
            None,
            "{start:?}: the server stored the offset of the batch, so the close stores the delivered offset again"
        );
        assert_eq!(
            (
                worker.stopped.contains(&0),
                worker.retry_at.contains_key(&0)
            ),
            (stops, !stops),
            "{start:?}: an offset reads the batch again, but `Next` starts after it"
        );
        progress.seek(0, PollingStrategy::offset(DELIVERED + 1));
        worker.apply_seeks();
        assert!(
            !worker.stopped.contains(&0),
            "{start:?}: a seek resumes the partition"
        );
    }
}

#[tokio::test]
async fn given_many_regroups_when_fetches_restart_should_never_hold_more_than_the_slots() {
    const SLOTS: u32 = 2;
    const REGROUPS: usize = 8;
    let options = PollOptions::default();
    let (mut worker, receiver) =
        worker_with_slots(builder_for(group()).options(options), SLOTS as usize);
    let slots = worker.config.slots;
    assert_eq!(slots, SLOTS as usize);
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.report(ReadError::new(None, IggyError::CannotReadMessage));
    worker.flush_errors();
    let layouts = [vec![vec![0, 1], vec![2, 3]], vec![vec![0, 2], vec![1, 3]]];
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, layouts[0].clone())));
    worker.schedule();
    assert_eq!(
        worker.tasks.len() + receiver.len(),
        slots,
        "a queued reply holds a slot, so one group waits"
    );

    for layout in layouts.iter().cycle().skip(1).take(REGROUPS) {
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, layout.clone())));
        worker.schedule();
        assert!(
            worker.tasks.is_empty(),
            "a cancelled fetch holds its slot until it ends"
        );
        timeout(RELEASE_TIMEOUT, async {
            while worker.capacity.available_permits() + receiver.len() < slots {
                yield_now().await;
            }
        })
        .await
        .expect("a cancelled fetch returns its slot");
        worker.schedule();
        assert_eq!(
            worker.tasks.len() + receiver.len(),
            slots,
            "every slot holds a read in flight or a queued reply"
        );
    }
}

#[tokio::test]
async fn given_a_single_batch_budget_and_idle_groups_when_another_group_has_data_should_keep_reading_it()
 {
    const GROUPS: u32 = 3;
    const BUSY: u32 = GROUPS - 1;
    for builder in [builder_for(group()), committing(builder_for(group()))] {
        let options = PollOptions::default();
        let (mut worker, mut receiver) = worker_of(
            builder
                .prefetch_messages(options.count)
                .prefetch_bytes(options.max_bytes),
        );
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        let groups = (0..GROUPS).map(|partition| vec![partition]).collect();
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, groups)));
        if worker.config.on_read() {
            for partition in 0..GROUPS {
                worker.positions.insert(partition, next_at(partition, 0));
            }
        }
        worker.shared.demand.store(true, ORDERING);
        worker.schedule();
        assert_eq!(
            worker.active.len(),
            GROUPS as usize,
            "every idle primary waits concurrently despite the requested one-batch budget"
        );
        let waiting = [fetch_of(&worker, 0), fetch_of(&worker, 1)];
        let first = fetch_of(&worker, BUSY);

        answer(&mut worker, BUSY, &[behind_head(BUSY, &[0], 1)]).await;
        assert_eq!(next_batches(&mut receiver)[0].partition_id, BUSY);
        worker.shared.demand.store(true, ORDERING);
        worker.schedule();

        assert_ne!(fetch_of(&worker, BUSY), first, "the backlog keeps draining");
        assert_eq!(
            [fetch_of(&worker, 0), fetch_of(&worker, 1)],
            waiting,
            "the other primaries' unanswered waits do not hold the backlog"
        );
    }
}

#[tokio::test]
async fn given_a_budget_above_the_request_limit_and_idle_partitions_when_scheduled_should_keep_a_request_for_the_busy_group()
 {
    #[expect(
        clippy::cast_possible_truncation,
        reason = "MAX_DEFERRED_REQUESTS_PER_CONSUMER is 32"
    )]
    const BATCHES: u32 = 2 * MAX_DEFERRED_REQUESTS_PER_CONSUMER as u32;
    const IDLE: u32 = 40;
    const BUSY: u32 = 0;
    let options = PollOptions::default();
    let (mut worker, mut receiver) = worker_of(
        committing(builder_for(group()))
            .prefetch_messages(options.count * BATCHES)
            .prefetch_bytes(options.max_bytes * BATCHES),
    );
    assert_eq!(worker.config.slots, BATCHES as usize);
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    let (evens, odds) = (0..IDLE + 2).partition(|partition| partition % 2 == 0);
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![evens, odds])));
    for partition in [BUSY, BUSY + 1] {
        worker.positions.insert(partition, next_at(partition, 0));
    }
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert!(
        worker.tasks.len() <= MAX_DEFERRED_REQUESTS_PER_CONSUMER,
        "{} requests for {MAX_DEFERRED_REQUESTS_PER_CONSUMER} request permits",
        worker.tasks.len()
    );
    let first = fetch_of(&worker, BUSY);

    answer(&mut worker, BUSY, &[behind_head(BUSY, &[0], 1)]).await;
    assert_eq!(next_batches(&mut receiver)[0].partition_id, BUSY);
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();

    assert_ne!(
        fetch_of(&worker, BUSY),
        first,
        "the idle partitions leave a request for the busy group"
    );
    assert!(worker.tasks.len() <= MAX_DEFERRED_REQUESTS_PER_CONSUMER);
}

#[tokio::test]
#[expect(
    clippy::cast_possible_truncation,
    reason = "MAX_DEFERRED_REQUESTS_PER_CONSUMER is 32"
)]
async fn given_more_idle_partitions_than_requests_when_an_on_demand_poll_ends_should_poll_the_next_partition()
 {
    const BATCHES: u32 = 2 * MAX_DEFERRED_REQUESTS_PER_CONSUMER as u32;
    const PARTITIONS: u32 = MAX_DEFERRED_REQUESTS_PER_CONSUMER as u32 + 1;
    const LAST: u32 = PARTITIONS - 1;
    let options = PollOptions::default();
    let (mut worker, _receiver) = worker_of(
        committing(standalone(0..PARTITIONS))
            .prefetch_messages(options.count * BATCHES)
            .prefetch_bytes(options.max_bytes * BATCHES),
    );
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(assigned(
        &worker,
        SESSION,
        VERSION,
        (0..PARTITIONS).collect::<Vec<_>>()
    )));
    assert_eq!(worker.groups, Vec::<Vec<u32>>::new());
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(worker.tasks.len(), MAX_DEFERRED_REQUESTS_PER_CONSUMER);
    assert!(!worker.active.contains_key(&LAST));

    let kind = worker.active[&0].kind;
    let strategy = worker.position(0);
    worker.active[&0].task.abort();
    worker.tasks.join_next().await;
    worker.complete(polled(
        &worker,
        kind,
        strategy,
        0,
        Ok(PolledMessages::empty()),
    ));
    worker.schedule();

    assert!(
        worker.active.contains_key(&LAST),
        "the partition that waited for a request polls next"
    );
    assert!(!worker.active.contains_key(&0));
    assert_eq!(worker.tasks.len(), MAX_DEFERRED_REQUESTS_PER_CONSUMER);
}

#[tokio::test(start_paused = true)]
async fn given_more_groups_than_slots_when_each_fetch_ends_should_give_every_group_a_turn() {
    const GROUPS: u32 = 3;
    for builder in [builder_for(group()), committing(builder_for(group()))] {
        let (mut worker, _receiver) = worker_with_slots(builder, 1);
        assert_eq!(worker.config.slots, 1);
        let client = worker.config.client.clone();
        let _blocked_connection = client.write().await;
        let groups = (0..GROUPS).map(|partition| vec![partition]).collect();
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, groups)));

        let mut fetched = Vec::new();
        for _ in 0..GROUPS * 2 {
            worker.shared.demand.store(true, ORDERING);
            if worker.config.on_read() {
                for (partition, offset) in [(0, 0), (1, 0), (2, 0)] {
                    worker
                        .positions
                        .insert(partition, next_at(partition, offset));
                }
            }
            worker.schedule();
            let partitions: Vec<u32> = worker.active.keys().copied().collect();
            fetched.extend(partitions);
            let Completed::Fetch(mut completed) = worker.tasks.join_next().await.unwrap().unwrap()
            else {
                panic!("a group reads with a fetch");
            };
            completed.result = Ok(Vec::new());
            worker.complete(Completed::Fetch(completed));
        }

        assert_eq!(
            fetched,
            [0, 1, 2, 0, 1, 2],
            "on_read: {}: each group fetches in turn",
            worker.config.on_read()
        );
    }
}

#[tokio::test]
async fn given_one_fetch_slot_when_another_partition_needs_a_start_should_check_it() {
    let options = PollOptions {
        count: 1,
        commit: CommitPolicy::OnRead,
        ..PollOptions::default()
    };
    let (mut worker, _receiver) = worker_with_slots(builder_for(group()).options(options), 1);
    assert_eq!(worker.config.slots, 1);
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    worker.positions.insert(0, next_at(0, 0));
    worker.shared.demand.store(true, ORDERING);

    worker.schedule();

    assert_eq!(worker.active[&0].kind, FetchKind::Main);
    assert_eq!(worker.active[&1].kind, FetchKind::Check);
}

#[tokio::test]
async fn given_a_group_without_a_fetch_when_a_slot_is_free_should_start_it_before_a_second_fetch() {
    const SLOTS: u32 = 2;
    let options = PollOptions::default();
    let (mut worker, _receiver) =
        worker_with_slots(builder_for(group()).options(options), SLOTS as usize);
    assert_eq!(worker.config.slots, SLOTS as usize);
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(
        &worker,
        SESSION,
        VERSION,
        vec![vec![0, 1], vec![2]]
    )));
    worker.retry(&[1, 2]);
    worker.schedule();
    assert_eq!(worker.active[&0].kind, FetchKind::Main);

    worker.retry_at.clear();
    worker.schedule();

    assert!(
        worker
            .active
            .get(&2)
            .is_some_and(|active| active.kind == FetchKind::Main)
            && !worker.active.contains_key(&1),
        "the idle group takes the last slot before a second fetch of a busy group"
    );
}

#[tokio::test]
async fn given_backlogged_partitions_of_one_group_when_slots_are_free_should_read_each_in_its_own_fetch()
 {
    const BACKLOGGED: [u32; 4] = [0, 1, 2, 3];
    let (mut worker, _receiver) = fetching_worker();
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.schedule();
    assert_eq!(worker.tasks.len(), 1);

    let backlog: Vec<Section> = BACKLOGGED
        .iter()
        .map(|&partition| behind_head(partition, &[5], 6))
        .collect();
    let completed = reply_of(&worker, 0, &backlog);
    worker.tasks.shutdown().await;
    worker.complete(completed);

    let fetches: BTreeSet<u64> = BACKLOGGED
        .iter()
        .map(|partition| fetch_of(&worker, *partition))
        .collect();
    assert_eq!(
        fetches.len(),
        BACKLOGGED.len(),
        "each backlogged partition reads in a fetch of its own"
    );
    let quiet = fetch_of(&worker, 4);
    assert!(
        !fetches.contains(&quiet)
            && worker
                .partitions
                .iter()
                .filter(|partition| !BACKLOGGED.contains(partition))
                .all(|partition| fetch_of(&worker, *partition) == quiet),
        "the quiet partitions share one fetch"
    );
    assert!(
        worker
            .active
            .values()
            .all(|active| active.kind == FetchKind::Main)
    );

    worker.complete(reply_of(&worker, 0, &[behind_head(0, &[6], 7)]));
    assert!(
        fetch_of(&worker, 0) != quiet
            && worker.active[&0].kind == FetchKind::Main
            && worker.active[&4].fetch == quiet,
        "a backlogged partition that turns idle reads again beside the parked fetch"
    );
    assert!(
        timeout(Duration::from_millis(1), worker.tasks.join_next())
            .await
            .is_err(),
        "a backlogged partition cancels no fetch"
    );
}

#[tokio::test]
async fn given_more_backlogged_partitions_than_free_slots_when_scheduled_should_deal_them_over_the_slots()
 {
    const SLOTS: u32 = 3;
    let options = PollOptions::default();
    let (mut worker, _receiver) =
        worker_with_slots(builder_for(group()).options(options), SLOTS as usize);
    assert_eq!(worker.config.slots, SLOTS as usize);
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(
        &worker,
        SESSION,
        VERSION,
        vec![vec![0, 1, 2, 3, 4]]
    )));
    worker.schedule();

    let backlog: Vec<Section> = (0..5)
        .map(|partition| behind_head(partition, &[5], 6))
        .collect();
    let completed = reply_of(&worker, 0, &backlog);
    worker.tasks.shutdown().await;
    worker.complete(completed);

    assert_eq!(
        worker.tasks.len(),
        usize::try_from(SLOTS).unwrap() - 1,
        "the queued reply holds one slot, and a fetch takes each other one"
    );
    assert_eq!(
        fetches_in_flight(&worker),
        [vec![0, 2, 4], vec![1, 3]],
        "the backlogged partitions are dealt in turn over the fetches"
    );
}

#[tokio::test]
async fn given_backlogged_partitions_of_a_committing_group_when_the_application_asks_should_deal_them_over_the_free_slots()
 {
    const SLOTS: u32 = 3;
    const PARTITIONS: [u32; 5] = [0, 1, 2, 3, 4];
    let options = PollOptions {
        commit: CommitPolicy::OnRead,
        ..PollOptions::wait(IggyDuration::from(DEFAULT_MAX_WAIT))
    };
    let (mut worker, mut receiver) =
        worker_with_slots(builder_for(group()).options(options), SLOTS as usize);
    assert_eq!(worker.config.slots, SLOTS as usize);
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(
        &worker,
        SESSION,
        VERSION,
        vec![PARTITIONS.to_vec()]
    )));
    for partition in PARTITIONS {
        worker.positions.insert(partition, next_at(partition, 0));
    }
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(worker.tasks.len(), 1, "one fetch per group before a reply");

    let backlog: Vec<Section> = PARTITIONS
        .iter()
        .map(|&partition| behind_head(partition, &[0], 1))
        .collect();
    answer(&mut worker, 0, &backlog).await;
    worker.schedule();
    assert!(
        worker.tasks.is_empty(),
        "nothing starts before the application asks again"
    );

    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(
        worker.tasks.len(),
        usize::try_from(SLOTS).unwrap() - 1,
        "the queued reply holds one slot, and a committing fetch takes each other one"
    );
    assert_eq!(
        fetches_in_flight(&worker),
        [vec![0, 2, 4], vec![1, 3]],
        "the backlogged partitions are dealt in turn over disjoint committing fetches"
    );
    assert!(
        worker
            .active
            .values()
            .all(|active| active.kind == FetchKind::Backlog)
    );

    next_batches(&mut receiver);
    answer(&mut worker, 1, &[served(1, &[1], 2), served(3, &[1], 2)]).await;
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    let quiet = fetch_of(&worker, 1);
    assert!(
        fetch_of(&worker, 3) == quiet && worker.active[&1].kind == FetchKind::Main,
        "partitions that caught up share one fetch that may park"
    );

    next_batches(&mut receiver);
    answer(
        &mut worker,
        0,
        &[
            behind_head(0, &[1], 2),
            behind_head(2, &[1], 2),
            behind_head(4, &[1], 2),
        ],
    )
    .await;
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert!(
        fetch_of(&worker, 1) == quiet
            && worker.active[&0].kind == FetchKind::Backlog
            && fetches_in_flight(&worker) == [vec![0, 2, 4], vec![1, 3]],
        "backlogged partitions read again beside the parked fetch"
    );
    assert!(
        timeout(Duration::from_millis(1), worker.tasks.join_next())
            .await
            .is_err(),
        "a backlog fetch cancels nothing"
    );
}

/// A poll alone reads one message within `max_bytes`: the server returns a larger first
/// message alone anyway, and a reply of one message that does not decode names it.
#[tokio::test]
async fn given_a_partition_that_reads_alone_when_polled_should_ask_for_one_message_within_max_bytes()
 {
    let (client, cluster) = connect_to_one_replica().await;
    cluster.script(
        &endpoint(0),
        POLL_MESSAGES_DEFERRED_CODE,
        [Answer::Refuse(IggyError::InvalidSizeBytes)],
    );
    let (mut worker, mut receiver) =
        worker_of(builder_on(client, Consumer::default()).partitions([0]));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.read_alone.insert(0);
    worker.schedule();
    let completed = worker.tasks.join_next().await.unwrap().unwrap();
    let request = DeferredPollMessagesRequest::decode_from(
        &cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0].body,
    )
    .unwrap();
    assert_eq!(
        (request.poll.count, request.min_count, request.max_bytes),
        (
            SINGLE_RECORD,
            SINGLE_RECORD,
            worker.config.options.max_bytes
        ),
        "one message within the byte limit of the reader"
    );
    worker.complete(completed);
    worker.flush_errors();
    assert_eq!(
        next_error(&mut receiver),
        ReadError::new(Some(0), IggyError::InvalidSizeBytes)
    );
    assert!(!worker.read_alone.contains(&0));
}

/// A section like [`served`] whose partition holds more messages after it.
fn behind_head(partition: u32, offsets: &[u64], next_offset: u64) -> Section {
    let (mut header, records) = served(partition, offsets, next_offset);
    header.current_offset = next_offset + BACKLOG;
    (header, records)
}
