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

/// The check of a `Last` start asks for the count of the reader, so the reads from its first
/// message deliver the last `count` messages. A timestamp start needs one message.
#[tokio::test]
async fn given_an_on_read_last_or_timestamp_start_when_checked_should_ask_for_the_count_or_one_message()
 {
    for (start, asks_for_count) in [
        (PollingStrategy::last(), true),
        (PollingStrategy::timestamp(IggyTimestamp::from(1000)), false),
    ] {
        let (client, cluster) = connect_to_one_replica().await;
        cluster.script(
            &endpoint(0),
            POLL_MESSAGES_DEFERRED_CODE,
            [Answer::Refuse(IggyError::InvalidSizeBytes)],
        );
        let (mut worker, _receiver) = worker_of(committing(
            builder_on(client, Consumer::default())
                .partitions([0])
                .start(start),
        ));
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
        worker.shared.demand.store(true, ORDERING);
        worker.schedule();
        let lookup = worker.tasks.join_next().await.unwrap().unwrap();
        worker.complete(lookup);
        worker.schedule();
        assert_eq!(worker.active[&0].kind, FetchKind::Check, "{start:?}");
        worker.tasks.join_next().await.unwrap().unwrap();

        let request = DeferredPollMessagesRequest::decode_from(
            &cluster.received(POLL_MESSAGES_DEFERRED_CODE)[0].body,
        )
        .unwrap();
        let count = if asks_for_count {
            worker.config.options.count
        } else {
            SINGLE_RECORD
        };
        assert!(worker.config.options.count > SINGLE_RECORD);
        assert_eq!(
            (request.poll.count, request.min_count),
            (count, SINGLE_RECORD),
            "{start:?}"
        );
    }
}

/// A seek write with an unknown outcome pins a position that names no offset, without a new
/// generation. So a lookup or a check that started before the pin ends without moving it.
#[tokio::test]
async fn given_a_lookup_or_check_in_flight_when_a_lost_seek_write_pins_the_position_should_keep_the_pin()
 {
    const STORED: u64 = 4;
    // The lost write stored this offset, which the old read finds.
    const LANDED: u64 = 9;
    for start in [PollingStrategy::offset(0), PollingStrategy::next()] {
        let (client, _cluster) = connect_to_one_replica().await;
        let (mut worker, _receiver) = worker_of(committing(
            builder_on(client, Consumer::default())
                .partitions([0])
                .start(start),
        ));
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
        let old = if start.kind == PollingKind::Offset {
            looked_up(&worker, 0, Ok(true))
        } else {
            polled(
                &worker,
                FetchKind::Check,
                start,
                0,
                Ok(batch(0, [LANDED + 1], LANDED + 1)),
            )
        };
        let progress = Arc::clone(&worker.shared.progress);
        let seek = tokio::spawn(async move {
            let mut hold = progress.hold(0).await?;
            hold.keep_before(Some(STORED));
            hold.finish(async { Err(IggyError::OperationUncertain(OPERATION)) })
                .await
        });
        yield_now().await;
        worker.apply_seeks();
        worker.answer_holds();
        assert_eq!(
            seek.await.unwrap(),
            Err(IggyError::OperationUncertain(OPERATION))
        );
        worker.apply_seeks();
        assert_eq!(
            worker.position(0),
            PollingStrategy::offset(STORED + 1),
            "{start:?}"
        );

        worker.complete(old);

        assert_eq!(
            worker.position(0),
            PollingStrategy::offset(STORED + 1),
            "{start:?}: the old read keeps the pin"
        );
    }
}

/// Over HTTP no lane orders a lookup in flight before the write of a seek, so its answer can
/// show the write. A lookup that ends while a seek holds its partition is dropped, so the pin
/// of the lost write applies the start.
#[tokio::test]
async fn given_http_when_a_lookup_ends_while_a_seek_holds_its_partition_should_drop_it() {
    const START: u64 = 5;
    let builder = ReaderBuilder::new(
        IggyRwLock::new(ClientWrapper::Http(HttpClient::default())),
        Identifier::numeric(1).unwrap(),
        Identifier::numeric(1).unwrap(),
        Consumer::default(),
        None,
    )
    .partitions([0])
    .start(PollingStrategy::offset(START));
    let (mut worker, _receiver) = worker_of(committing(builder));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    // Sent before the hold, its answer finds the offset that the lost write stored.
    let old = looked_up(&worker, 0, Ok(true));
    let progress = Arc::clone(&worker.shared.progress);
    let seek = tokio::spawn(async move {
        let mut hold = progress.hold(0).await?;
        // The server held no offset before the write.
        hold.keep_before(None);
        hold.finish(async { Err(IggyError::OperationUncertain(OPERATION)) })
            .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();

    worker.complete(old);
    assert_eq!(
        seek.await.unwrap(),
        Err(IggyError::OperationUncertain(OPERATION))
    );
    worker.apply_seeks();

    assert_eq!(
        worker.position(0),
        PollingStrategy::offset(START),
        "without an offset stored before the seek, the start applies"
    );
}

/// A seek dropped once its write started finishes in the background, and no caller takes the
/// failure of that write, so the reader logs it.
#[tokio::test]
async fn given_a_dropped_seek_when_its_write_fails_should_log_a_warning_with_its_partition() {
    let warnings = Arc::new(AtomicUsize::new(0));
    crate::test_logs::keep_callsites_recordable();
    let _logs = tracing::subscriber::set_default(PartitionWarnings(Arc::clone(&warnings)));
    let (client, _cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(
        builder_on(client, Consumer::default()).partitions([0]),
    ));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    let begun = Arc::new(AtomicBool::new(false));
    let release = Arc::new(Notify::new());
    let progress = Arc::clone(&worker.shared.progress);
    let (write_begun, write_release) = (Arc::clone(&begun), Arc::clone(&release));
    let seek = tokio::spawn(async move {
        let hold = progress.hold(0).await?;
        hold.finish(async move {
            write_begun.store(true, Ordering::SeqCst);
            write_release.notified().await;
            Err(IggyError::InvalidOffset(0))
        })
        .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();
    while !begun.load(Ordering::SeqCst) {
        yield_now().await;
    }

    seek.abort();
    assert!(seek.await.unwrap_err().is_cancelled());
    release.notify_one();
    while !worker.shared.progress.held().is_empty() {
        yield_now().await;
    }

    assert_eq!(warnings.load(Ordering::SeqCst), 1);
}

/// Counts the warnings of the progress record that name a partition.
struct PartitionWarnings(Arc<AtomicUsize>);

impl Subscriber for PartitionWarnings {
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, _span: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }

    fn record(&self, _span: &Id, _values: &Record<'_>) {}

    fn record_follows_from(&self, _span: &Id, _follows: &Id) {}

    fn event(&self, event: &Event<'_>) {
        let metadata = event.metadata();
        if *metadata.level() == Level::WARN
            && metadata.target().ends_with("progress")
            && metadata.fields().field("partition").is_some()
        {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    fn enter(&self, _span: &Id) {}

    fn exit(&self, _span: &Id) {}
}

/// A refusal of a whole fetch applies only to the targets that still have the generation of
/// the fetch, so it does not reset the position of a seek that came after the fetch started.
#[tokio::test]
async fn given_a_seek_after_a_fetch_started_when_the_whole_fetch_is_refused_should_keep_the_seek_position()
 {
    const SEEK_POINT: u64 = 7;
    let (mut worker, _receiver) = worker_of(builder_for(group()));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.schedule();
    let refused = failure_of(&worker, 0, IggyError::ConsumerGroupPartitionNotOwned(0, 0));
    worker
        .shared
        .progress
        .seek(0, PollingStrategy::offset(SEEK_POINT));
    worker.apply_seeks();

    worker.complete(refused);

    assert_eq!(worker.position(0), PollingStrategy::offset(SEEK_POINT));
}

/// A check that ends while a seek holds its partition is dropped, as a lookup is. So the pin
/// of a lost write still sees the `Last` start, which the partition checks again after the
/// hold.
#[tokio::test]
async fn given_a_check_that_ends_while_a_seek_holds_its_partition_should_drop_it() {
    const FIRST: u64 = 8;
    let (client, _cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(
        builder_on(client, Consumer::default())
            .partitions([0])
            .start(PollingStrategy::last()),
    ));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.complete(looked_up(&worker, 0, Ok(false)));
    let check = polled(
        &worker,
        FetchKind::Check,
        PollingStrategy::last(),
        0,
        Ok(batch(0, [FIRST, FIRST + 1], FIRST + 1)),
    );
    let progress = Arc::clone(&worker.shared.progress);
    let seek = tokio::spawn(async move {
        let mut hold = progress.hold(0).await?;
        // The server held no offset before the write.
        hold.keep_before(None);
        hold.finish(async { Err(IggyError::OperationUncertain(OPERATION)) })
            .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();

    worker.complete(check);
    assert_eq!(
        seek.await.unwrap(),
        Err(IggyError::OperationUncertain(OPERATION))
    );
    worker.apply_seeks();

    assert_eq!(worker.position(0), PollingStrategy::last());
    assert!(
        worker.needs_start(0),
        "the partition checks its start again"
    );
}

/// A committing fetch parks on the server up to `max_wait`, and the seek of a target waits
/// for its reply. So the hold cancels the fetch, whose one reply tells what the server
/// stored.
#[tokio::test]
async fn given_a_parked_committing_fetch_when_a_seek_holds_a_target_should_cancel_it() {
    const START: u64 = 5;
    let (client, cluster) = connect_to_one_replica().await;
    cluster.hold(FETCH_MESSAGES_CODE);
    let (mut worker, _receiver) = worker_of(committing(
        builder_on(client, Consumer::default()).partitions([0, 1]),
    ));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    for partition in [0, 1] {
        worker
            .positions
            .insert(partition, PollingStrategy::offset(START));
    }
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(fetches_in_flight(&worker), [vec![0, 1]]);
    timeout(RELEASE_TIMEOUT, async {
        while cluster.count(FETCH_MESSAGES_CODE) == 0 {
            yield_now().await;
        }
    })
    .await
    .expect("the fetch parks on the server");
    let progress = Arc::clone(&worker.shared.progress);
    let _seek = tokio::spawn(async move { progress.hold(0).await.map(drop) });
    yield_now().await;
    worker.apply_seeks();

    worker.answer_holds();

    timeout(RELEASE_TIMEOUT, async {
        while cluster.count(CANCEL_DEFERRED_REQUEST_CODE) == 0 {
            yield_now().await;
        }
    })
    .await
    .expect("the hold cancels the parked fetch");
}

/// A cancel that wins stores nothing, so the other targets of a fetch that a seek cancelled
/// read again at once, without the pause after a refusal.
#[tokio::test]
async fn given_a_fetch_that_a_seek_cancelled_when_the_cancel_wins_should_fetch_its_other_target_at_once()
 {
    const START: u64 = 5;
    let (mut worker, _receiver) = worker_of(committing(builder_for(group())));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    for partition in [0, 1] {
        worker
            .positions
            .insert(partition, next_at(partition, START));
    }
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(fetches_in_flight(&worker), [vec![0, 1]]);
    let progress = Arc::clone(&worker.shared.progress);
    let _seek = tokio::spawn(async move { progress.hold(0).await.map(drop) });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();

    worker.complete(failure_of(&worker, 0, IggyError::TransientNotAccepted));
    worker.schedule();

    assert_eq!(
        fetches_in_flight(&worker),
        [vec![1]],
        "the other target reads again at once"
    );
}

/// A cancel that wins stores nothing, so the partition of a poll that a store cancelled
/// reads again as soon as the hold ends. A store that succeeds moves the partition, which
/// also ends a retry pause, so this store fails.
#[tokio::test]
async fn given_a_poll_that_a_failing_store_cancelled_when_the_cancel_wins_should_read_the_partition_again_at_once()
 {
    const START: u64 = 5;
    let (mut worker, _receiver) = worker_of(committing(standalone([0])));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_at(0, START));
    worker.shared.demand.store(true, ORDERING);
    worker.schedule();
    assert_eq!(worker.active[&0].kind, FetchKind::Alone);
    let progress = Arc::clone(&worker.shared.progress);
    let store = tokio::spawn(async move {
        let hold = progress.hold(0).await?;
        hold.finish(async { Err(IggyError::InvalidOffset(START)) })
            .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();
    worker.complete(polled(
        &worker,
        FetchKind::Alone,
        next_at(0, START),
        0,
        Err(IggyError::TransientNotAccepted),
    ));
    worker.answer_holds();
    let stored = timeout(RELEASE_TIMEOUT, store)
        .await
        .expect("the store ends once the poll ended")
        .unwrap();
    assert_eq!(stored, Err(IggyError::InvalidOffset(START)));
    worker.apply_seeks();

    worker.schedule();

    assert_eq!(
        worker.active.get(&0).map(|active| active.kind),
        Some(FetchKind::Alone),
        "the partition reads again without the retry pause"
    );
}

/// HTTP reports a seek store that may have landed as `TransientNotCommitted`, without an
/// operation. The store can have moved the stored offset that a `Next` read follows, so the
/// partition reads on by offset and skips no message.
#[tokio::test]
async fn given_http_when_a_seek_store_may_have_landed_should_read_on_by_offset() {
    const NEXT: u64 = 15;
    let builder = ReaderBuilder::new(
        IggyRwLock::new(ClientWrapper::Http(HttpClient::default())),
        Identifier::numeric(1).unwrap(),
        Identifier::numeric(1).unwrap(),
        Consumer::default(),
        None,
    )
    .partitions([0]);
    let (mut worker, _receiver) = worker_of(committing(builder));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    worker.positions.insert(0, next_at(0, NEXT));
    let progress = Arc::clone(&worker.shared.progress);
    let seek = tokio::spawn(async move {
        let hold = progress.hold(0).await?;
        hold.finish(async { Err(IggyError::TransientNotCommitted) })
            .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();
    assert_eq!(seek.await.unwrap(), Err(IggyError::TransientNotCommitted));

    worker.apply_seeks();

    assert_eq!(worker.position(0), at(0, NEXT));
}

/// A seek write with an unknown outcome leaves a restore point for the close. Another member
/// can read the partition while it is away, so after it returns the close leaves the offset.
#[tokio::test]
async fn given_a_lost_seek_write_when_its_partition_leaves_and_returns_should_not_restore_at_the_close()
 {
    const BEFORE: u64 = 4;
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    let progress = Arc::clone(&worker.shared.progress);
    let seek = tokio::spawn(async move {
        let mut hold = progress.hold(0).await?;
        hold.keep_before(Some(BEFORE));
        hold.finish(async { Err(IggyError::OperationUncertain(OPERATION)) })
            .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();
    assert_eq!(
        seek.await.unwrap(),
        Err(IggyError::OperationUncertain(OPERATION))
    );
    worker.apply_seeks();

    assert!(worker.apply(assigned(&worker, SESSION, VERSION + 1, Vec::new())));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION + 2, [0])));
    let rewound = worker.shared.progress.rewind(Vec::new(), None).await;

    assert_eq!(rewound, Ok(()));
    assert_eq!(stored_offsets(&cluster), Vec::<u64>::new());
}

/// The outcome of a seek write belongs to the generation from the start of the write. A new
/// session reads the partition in a new generation from the progress of the server, so an
/// unknown outcome that ends after it leaves no restore point, no pin and no lost mark.
#[tokio::test]
async fn given_a_seek_write_in_flight_when_a_new_session_reassigns_its_partition_should_ignore_its_late_unknown_outcome()
 {
    const BEFORE: u64 = 4;
    const NEW_SESSION: u64 = SESSION + 1;
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    let progress = Arc::clone(&worker.shared.progress);
    let (started, ended) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let (start, end) = (Arc::clone(&started), Arc::clone(&ended));
    let seek = tokio::spawn(async move {
        let mut hold = progress.hold(0).await?;
        hold.keep_before(Some(BEFORE));
        hold.finish(async move {
            start.notify_one();
            end.notified().await;
            Err(IggyError::OperationUncertain(OPERATION))
        })
        .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();
    started.notified().await;

    assert!(worker.apply(assigned(&worker, NEW_SESSION, VERSION + 1, [0])));
    ended.notify_one();
    assert_eq!(
        seek.await.unwrap(),
        Err(IggyError::OperationUncertain(OPERATION))
    );
    worker.apply_seeks();
    let rewound = worker.shared.progress.rewind(Vec::new(), None).await;

    assert_eq!(worker.position(0), worker.config.start, "no pin");
    assert!(!worker.lost_operations.contains_key(&0), "no lost mark");
    assert_eq!(rewound, Ok(()));
    assert_eq!(
        stored_offsets(&cluster),
        Vec::<u64>::new(),
        "no restore point"
    );
}

/// A whole refusal of a fetch of two targets names neither. A seek of one target replaced
/// its read, and the other target probes alone, so a refusal of the first does not move it.
#[tokio::test]
async fn given_a_seek_of_one_target_when_a_fetch_of_two_is_refused_as_not_owned_should_probe_the_other()
 {
    const SEEK_POINT: u64 = 7;
    const POSITION: u64 = 3;
    let (mut worker, _receiver) = worker_of(builder_for(group()));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0, 1]])));
    worker
        .positions
        .insert(1, PollingStrategy::offset(POSITION));
    let client = worker.config.client.clone();
    let _blocked_connection = client.write().await;
    worker.schedule();
    let refused = failure_of(&worker, 0, IggyError::ConsumerGroupPartitionNotOwned(0, 0));
    worker
        .shared
        .progress
        .seek(0, PollingStrategy::offset(SEEK_POINT));
    worker.apply_seeks();

    worker.complete(refused);

    assert!(worker.probing.contains(&1));
    assert_eq!(worker.position(1), PollingStrategy::offset(POSITION));
}

/// A seek write with an unknown outcome can have moved the stored offset that a `Next` read
/// follows, as a delete that landed does. So the partition reads by offset until a batch
/// arrives, also after an empty read, and never reads the delivered messages again.
#[tokio::test]
async fn given_a_lost_seek_write_when_an_empty_fetch_follows_should_keep_reading_by_offset() {
    const STORED: u64 = 4;
    // A committing fetch counts without its hold, so the reply needs no fetch in flight.
    const FETCH: u64 = 1;
    let resolved = PollingStrategy::continuation(0, PollingKind::Next, STORED + 1, CONTEXT);
    for position in [None, Some(resolved)] {
        let (client, _cluster) = connect_to_one_replica().await;
        let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
        assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
        if let Some(position) = position {
            worker.positions.insert(0, position);
        }
        let progress = Arc::clone(&worker.shared.progress);
        let seek = tokio::spawn(async move {
            let mut hold = progress.hold(0).await?;
            hold.keep_before(Some(STORED));
            hold.finish(async { Err(IggyError::OperationUncertain(OPERATION)) })
                .await
        });
        yield_now().await;
        worker.apply_seeks();
        worker.answer_holds();
        assert_eq!(
            seek.await.unwrap(),
            Err(IggyError::OperationUncertain(OPERATION))
        );
        worker.apply_seeks();
        assert!(!worker.lost_operations.contains_key(&0));
        let target = (0, worker.position(0), worker.generation(0));
        let (mut header, records) = served(0, &[], STORED + 1);
        header.context = CONTEXT;
        let empty = sections(&[(header, records)]);

        worker.complete(reply(&worker, FETCH, vec![target], Ok(empty)));

        let read = worker.position(0);
        assert_eq!(
            (read.kind, read.value),
            (PollingKind::Offset, STORED + 1),
            "position before the write: {position:?}"
        );
    }
}

/// A lost read only moves the stored offset forward, which the next `Next` read detects. So
/// without a lost seek write, an empty read by offset reads `Next` on, whose commit the server
/// refuses once another session stored an offset.
#[tokio::test]
async fn given_a_lost_read_without_a_lost_seek_write_when_an_empty_fetch_by_offset_follows_should_read_next_on()
 {
    const START: u64 = 4;
    // A committing fetch counts without its hold, so the replies need no fetch in flight.
    const FETCH: u64 = 1;
    let (mut worker, _receiver) = worker_of(committing(builder_for(group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(
        0,
        PollingStrategy::continuation(0, PollingKind::Offset, START, CONTEXT),
    );
    let target = (0, worker.position(0), worker.generation(0));
    worker.complete(reply(
        &worker,
        FETCH,
        vec![target],
        Err(IggyError::FetchProgressUncertain(OPERATION)),
    ));
    assert!(worker.lost_operations.contains_key(&0));
    let (mut header, records) = served(0, &[], START);
    header.context = CONTEXT;

    worker.complete(reply(
        &worker,
        FETCH,
        vec![target],
        Ok(sections(&[(header, records)])),
    ));

    let read = worker.position(0);
    assert_eq!((read.kind, read.value), (PollingKind::Next, START));
}

/// A lost read stored past the offset that the application got, and a later seek looks that
/// stored offset up before its write, which has an unknown outcome. The close stores before
/// the lost read, not the stored offset that the seek found, which nobody delivered up to.
#[tokio::test]
async fn given_a_lost_read_when_a_later_seek_write_has_an_unknown_outcome_should_store_before_the_lost_read_at_the_close()
 {
    const STORED: u64 = 4;
    // The lost read stored this offset.
    const LOST_READ_END: u64 = 6;
    const FETCH: u64 = 1;
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    assert!(worker.apply(grouped(&worker, SESSION, VERSION, vec![vec![0]])));
    worker.positions.insert(0, next_at(0, STORED + 1));
    let target = (0, worker.position(0), worker.generation(0));
    worker.complete(reply(
        &worker,
        FETCH,
        vec![target],
        Err(IggyError::FetchProgressUncertain(OPERATION)),
    ));
    cluster.script(
        &endpoint(0),
        GET_CONSUMER_OFFSET_CODE,
        [
            lookup_answer(0, Some(LOST_READ_END)),
            lookup_answer(0, Some(LOST_READ_END)),
        ],
    );
    cluster.script(
        &endpoint(0),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], CONTEXT)],
    );
    let progress = Arc::clone(&worker.shared.progress);
    let seek = tokio::spawn(async move {
        let mut hold = progress.hold(0).await?;
        hold.look_up_before().await?;
        hold.finish(async { Err(IggyError::OperationUncertain(OPERATION)) })
            .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();
    assert_eq!(
        seek.await.unwrap(),
        Err(IggyError::OperationUncertain(OPERATION))
    );
    worker.apply_seeks();

    let rewound = worker.shared.progress.rewind(Vec::new(), None).await;

    assert_eq!(rewound, Ok(()));
    assert_eq!(stored_offsets(&cluster), [STORED]);
}

/// A seek to `Last` writes nothing, and its check sets a position by offset. Nothing was
/// delivered, so a later seek looks the stored offset up before its write, which has an
/// unknown outcome. The close stores that offset again, not the one before the checked
/// position. A check that ends during the second seek changes nothing.
#[tokio::test]
async fn given_a_checked_last_position_when_a_seek_write_has_an_unknown_outcome_should_store_the_looked_up_offset_at_the_close()
 {
    const STORED: u64 = 50;
    const CHECKED: u64 = 90;
    let check = |worker: &Worker| {
        polled(
            worker,
            FetchKind::Check,
            PollingStrategy::last(),
            0,
            Ok(batch(0, [CHECKED], CHECKED)),
        )
    };
    for checked_first in [true, false] {
        let (client, cluster) = connect_to_one_replica().await;
        let (mut worker, _receiver) = worker_of(committing(
            builder_on(client, Consumer::default()).partitions([0]),
        ));
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
        worker.shared.progress.seek(0, PollingStrategy::last());
        worker.apply_seeks();
        if checked_first {
            worker.complete(check(&worker));
            assert_eq!(worker.position(0), at(0, CHECKED));
        }
        cluster.script(
            &endpoint(0),
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(0, Some(STORED))],
        );
        let progress = Arc::clone(&worker.shared.progress);
        let seek = tokio::spawn(async move {
            let mut hold = progress.hold(0).await?;
            hold.look_up_before().await?;
            hold.finish(async { Err(IggyError::OperationUncertain(OPERATION)) })
                .await
        });
        yield_now().await;
        worker.apply_seeks();
        worker.answer_holds();
        if !checked_first {
            worker.complete(check(&worker));
        }
        assert_eq!(
            seek.await.unwrap(),
            Err(IggyError::OperationUncertain(OPERATION))
        );
        worker.apply_seeks();

        let rewound = worker.shared.progress.rewind(Vec::new(), None).await;

        assert_eq!(rewound, Ok(()), "checked first: {checked_first}");
        assert_eq!(
            stored_offsets(&cluster),
            [STORED],
            "checked first: {checked_first}"
        );
    }
}

/// A message delivered before a leave decides nothing after the partition comes back, so a
/// seek looks the stored offset up before its write. After an unknown outcome of that write,
/// the close stores that offset again, not the earlier message.
#[tokio::test]
async fn given_a_message_delivered_before_a_leave_when_a_seek_write_after_the_return_has_an_unknown_outcome_should_store_the_looked_up_offset_at_the_close()
 {
    const DELIVERED: u64 = 4;
    const STORED: u64 = 50;
    let (client, cluster) = connect_to_one_replica().await;
    let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
    let progress = Arc::clone(&worker.shared.progress);
    progress.deliver(&Checkpoint::stamped(
        0,
        DELIVERED,
        CONTEXT,
        Some(progress.stamp(worker.generation(0))),
    ));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION + 1, Vec::new())));
    assert!(worker.apply(assigned(&worker, SESSION, VERSION + 2, [0])));
    // The return looked up `STORED` and reads on after it.
    worker
        .positions
        .insert(0, PollingStrategy::offset(STORED + 1));
    cluster.script(
        &endpoint(0),
        GET_CONSUMER_OFFSET_CODE,
        [
            lookup_answer(0, Some(STORED)),
            lookup_answer(0, Some(STORED)),
        ],
    );
    cluster.script(
        &endpoint(0),
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(0, &[], CONTEXT)],
    );
    let seek = tokio::spawn(async move {
        let mut hold = progress.hold(0).await?;
        hold.look_up_before().await?;
        hold.finish(async { Err(IggyError::OperationUncertain(OPERATION)) })
            .await
    });
    yield_now().await;
    worker.apply_seeks();
    worker.answer_holds();
    assert_eq!(
        seek.await.unwrap(),
        Err(IggyError::OperationUncertain(OPERATION))
    );
    worker.apply_seeks();

    let rewound = worker.shared.progress.rewind(Vec::new(), None).await;

    assert_eq!(rewound, Ok(()));
    assert_eq!(stored_offsets(&cluster), [STORED]);
}

/// A committing read whose reply was lost can have stored its offset, so it sets a rewind
/// point for the close. One that ends after its partition left sets none: another member can
/// own the partition, or can have read it while it was away, also when it comes back.
#[tokio::test]
async fn given_a_lost_committing_read_that_ends_after_its_partition_left_when_closing_after_the_return_should_store_nothing()
 {
    const START: u64 = 5;
    const FETCH: u64 = 1;
    let lost_reads: [fn(&Worker) -> Completed; 2] = [
        |worker| {
            polled(
                worker,
                FetchKind::Alone,
                worker.position(0),
                0,
                Err(IggyError::FetchProgressUncertain(OPERATION)),
            )
        },
        |worker| {
            reply(
                worker,
                FETCH,
                vec![(0, worker.position(0), worker.generation(0))],
                Err(IggyError::FetchProgressUncertain(OPERATION)),
            )
        },
    ];
    for (read, lost_read) in lost_reads.into_iter().enumerate() {
        let (client, cluster) = connect_to_one_replica().await;
        let (mut worker, _receiver) = worker_of(committing(builder_on(client, group())));
        assert!(worker.apply(assigned(&worker, SESSION, VERSION, [0])));
        worker.positions.insert(
            0,
            PollingStrategy::continuation(0, PollingKind::Next, START, CONTEXT),
        );
        let lost = lost_read(&worker);
        assert!(worker.apply(assigned(&worker, SESSION, VERSION + 1, Vec::new())));

        worker.complete(lost);
        assert!(worker.apply(assigned(&worker, SESSION, VERSION + 2, [0])));
        let rewound = worker.shared.progress.rewind(Vec::new(), None).await;

        assert_eq!(rewound, Ok(()), "read {read}");
        assert_eq!(stored_offsets(&cluster), Vec::<u64>::new(), "read {read}");
    }
}
