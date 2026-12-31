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

#[compio::test]
async fn given_next_targets_behind_and_any_message_ending_the_wait_when_fetching_should_read_the_first_with_the_stored_offsets()
 {
    // The read waited for the stored-offset reads, which only confirmed
    // the backlog, so every read of a committing reader paid two owner
    // round trips.
    const STORED: u64 = 3;
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        min_count: 1,
        auto_commit: true,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::next()),
            fixture.target(1, WirePollingStrategy::next()),
        ])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let (offsets, mut reads) = fixture.offsets_and_reads();

    assert_eq!(
        reads.keys().copied().collect::<Vec<_>>(),
        [0],
        "the first target is read beside the stored-offset reads"
    );
    let read = reads.remove(&0).expect("the first target is read");
    assert_eq!(read.request.args.kind, PollingKind::Next);
    assert!(read.request.args.auto_commit);
    assert_eq!(read.request.args.count, COUNT);
    read.answer(served(fixture.context(0), whole(&record)));
    offsets.answer(BTreeMap::from([
        (
            0,
            PartitionReadReply::ConsumerOffset {
                stored: Some(STORED),
                current_offset: CURRENT_OFFSET,
            },
        ),
        (
            1,
            PartitionReadReply::ConsumerOffset {
                stored: Some(STORED),
                current_offset: CURRENT_OFFSET,
            },
        ),
    ]));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("a read that returned messages answers the fetch");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let headers: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header)
        .collect();
    assert_eq!(
        headers,
        [
            fixture.served_header(0, record.len()),
            FetchMessagesSectionHeader {
                partition_id: 1,
                status: STATUS_OK,
                current_offset: CURRENT_OFFSET,
                messages_count: 0,
                context: fixture.context(1),
                next_offset: STORED + 1,
                records_len: 0,
            },
        ],
        "the other target gets its resolved start"
    );
    assert!(
        fixture.owner_frames().is_empty(),
        "the fetch neither waits nor reads again"
    );
}

/// Two `Next` targets whose owner never answers the stored-offset reads.
/// The wait for that owner lasts [`UNANSWERED_READ_BUDGET_US`], and half a
/// margin is left for reads after it. The fixture skips the wire check of
/// the timers, so the test waits milliseconds, not the 500 ms that the
/// shortest valid request gives the owner.
fn fetch_with_unanswered_stored_offsets(fixture: &Fixture) -> FetchMessagesRequest {
    FetchMessagesRequest {
        wait_us: 0,
        request_timeout_us: 5 * FETCH_REPLY_MARGIN_US / 2 + UNANSWERED_READ_BUDGET_US,
        min_count: 1,
        auto_commit: true,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::next()),
            fixture.target(1, WirePollingStrategy::next()),
        ])
    }
}

const UNANSWERED_READ_BUDGET_US: u64 = 20_000;

#[compio::test]
async fn given_stored_offset_reads_unanswered_at_the_read_deadline_when_fetching_should_answer_with_the_first_read()
 {
    // An owner held the stored-offset reads for a partition that could
    // not serve yet. The fetch waited for them past its timeout, after
    // the first read had stored its offset, so the client lost messages.
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    let wire = fetch_with_unanswered_stored_offsets(&fixture);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let (_unanswered_offsets, mut reads) = fixture.offsets_and_reads();
    reads
        .remove(&0)
        .expect("the first target is read")
        .answer(served(fixture.context(0), whole(&record)));
    assert!(
        futures::poll!(fetch.as_mut()).is_pending(),
        "the stored-offset reads have until the wait for their owner ends"
    );

    let reply = compio::time::timeout(Duration::from_micros(FETCH_REPLY_MARGIN_US), fetch)
        .await
        .expect("the fetch must not wait for stored offsets past its read deadline")
        .expect("the fetch succeeds")
        .into_contiguous();
    let sections = sections(reply.as_slice());
    assert_eq!(sections.len(), 2);
    assert_eq!(
        sections[0].header,
        fixture.served_header(0, record.len()),
        "the read that stored its offset reaches the client"
    );
    assert_eq!(
        sections[1].header.status,
        IggyError::ShardCommunicationError.as_code(),
        "a target whose owner did not answer is refused"
    );
}

#[compio::test]
async fn given_next_targets_when_fetching_should_end_the_stored_offset_reads_before_the_read_deadline()
 {
    const STARTED: u64 = 1_000_000;
    let fixture = Fixture::new(2);
    fixture.bus.monotonic.set(Some(STARTED));
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::next()),
        fixture.target(1, WirePollingStrategy::next()),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let read_deadline = STARTED + REQUEST_TIMEOUT_US - 2 * FETCH_REPLY_MARGIN_US;
    let owner_wait = Duration::from_micros(read_deadline - FETCH_REPLY_MARGIN_US / 2 - STARTED);
    let owner_waits = || {
        let sleeps = fixture.bus.sleeps.borrow();
        sleeps.iter().filter(|sleep| **sleep == owner_wait).count()
    };
    let mut work = fixture.owner_work();
    let (first, hold_until) = work.offsets.pop().expect("the fetch reads stored offsets");
    assert_eq!(
        hold_until, STARTED,
        "no owner holds the first stored-offset reads"
    );
    assert_eq!(
        owner_waits(),
        1,
        "the wait for the owner ends half a margin before the read deadline"
    );
    first.answer(BTreeMap::from([(0, cannot_serve()), (1, cannot_serve())]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let held_until: Vec<_> = fixture
        .owner_work()
        .offsets
        .into_iter()
        .map(|(_, hold_until)| hold_until)
        .collect();
    assert_eq!(
        held_until,
        [read_deadline - FETCH_REPLY_MARGIN_US],
        "an owner ends its hold one margin before the read deadline"
    );
    assert_eq!(
        owner_waits(),
        2,
        "the wait for a held read ends half a margin before the read deadline too"
    );
}

/// A wait keeps the answers of its owners while one admission is missing.
/// The cutoff of the fetch dropped the wait with them and read every
/// target, the one of the silent owner first, so the ready one was never
/// read.
#[compio::test]
async fn given_a_silent_owner_beside_a_ready_target_when_the_wait_reaches_its_cutoff_should_read_the_ready_target()
 {
    const STARTED: u64 = 1_000_000;
    const ANSWERING_OWNER: u16 = OWNER + 1;
    let (sender, answering_inbox, _answering_replies) =
        shard_channel(ANSWERING_OWNER, INBOX_CAPACITY, 1);
    let fixture = Fixture::with_shards(2, vec![sender]);
    fixture.shard.shards_table().insert(
        fixture.namespaces[1],
        PartitionLocation::new(ShardId::new(ANSWERING_OWNER), 0),
    );
    fixture.bus.monotonic.set(Some(STARTED));
    let record = stored_batch_record(None);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let Ok(ShardFrame::Lifecycle(LifecycleFrame::ReadinessWait { reply, .. })) =
        answering_inbox.try_recv()
    else {
        panic!("the fetch waits for the target of each owner");
    };
    reply
        .try_send(PartitionReadReply::Ready {
            shard: ANSWERING_OWNER,
            parked: None,
            partitions: vec![ReadyTarget {
                partition_id: 1,
                available: 1,
                known_bytes: None,
            }],
        })
        .expect("the fetch awaits its wait");
    let (fire, timer) = oneshot::channel();
    *fixture.bus.held_timer.borrow_mut() = Some(timer);
    assert!(
        futures::poll!(fetch.as_mut()).is_pending(),
        "the admission of the other owner is still awaited"
    );
    let silent = fixture.owner_work();
    assert_eq!(silent.waits.len(), 1);

    let read_deadline = STARTED + REQUEST_TIMEOUT_US - 2 * FETCH_REPLY_MARGIN_US;
    let cutoff = read_deadline - FETCH_REPLY_MARGIN_US / 2;
    assert_eq!(
        *fixture.bus.sleeps.borrow(),
        [Duration::from_micros(cutoff - STARTED); 2],
        "no admission answer is awaited past the cutoff"
    );
    fixture.bus.monotonic.set(Some(cutoff));
    fire.send(()).expect("the wait holds the timer");
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let Ok(ShardFrame::Lifecycle(LifecycleFrame::PartitionRead {
        namespace,
        read: PartitionRead::DeferredPoll(_),
        reply,
        ..
    })) = answering_inbox.try_recv()
    else {
        panic!("the ready target must be read at the cutoff");
    };
    assert_eq!(namespace, fixture.namespaces[1]);
    assert!(
        fixture.owner_work().reads.is_empty(),
        "the target of the silent owner waits for a later fetch"
    );
    reply
        .try_send(served(fixture.context(1), whole(&record)))
        .expect("the fetch awaits its read");
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read did");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| (section.header.partition_id, section.header.status))
        .collect();
    assert_eq!(statuses, [(1, STATUS_OK)]);
    drop(silent);
}

/// A request can ask for a wait that ends after the cutoff. When every
/// owner answered its admission and no target got messages, the wait ends
/// at the cutoff and every target is read there.
#[compio::test]
async fn given_a_requested_wait_past_the_cutoff_when_no_target_gets_messages_should_read_every_target_at_the_cutoff()
 {
    const STARTED: u64 = 1_000_000;
    let fixture = Fixture::new(2);
    fixture.bus.monotonic.set(Some(STARTED));
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        wait_us: REQUEST_TIMEOUT_US,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::offset(0)),
            fixture.target(1, WirePollingStrategy::offset(0)),
        ])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let read_deadline = STARTED + REQUEST_TIMEOUT_US - 2 * FETCH_REPLY_MARGIN_US;
    let cutoff = read_deadline - FETCH_REPLY_MARGIN_US / 2;
    let (fire, timer) = oneshot::channel();
    *fixture.bus.held_timer.borrow_mut() = Some(timer);
    let (wait, parked) = fixture
        .owner_work()
        .waits
        .pop()
        .expect("the fetch waits for its targets");
    assert_eq!(
        wait.deadline, cutoff,
        "the owners end the wait where the fetch reads"
    );
    parked
        .try_send(PartitionReadReply::Ready {
            shard: OWNER,
            parked: None,
            partitions: Vec::new(),
        })
        .expect("the fetch awaits its wait");
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    assert!(
        fixture.owner_work().reads.is_empty(),
        "no target is read before the cutoff"
    );

    fixture.bus.monotonic.set(Some(cutoff));
    fire.send(()).expect("the wait holds the timer");
    assert_both_targets_read(&fixture, fetch, &record).await;
    drop(parked);
}

#[compio::test]
async fn given_explicit_offsets_when_the_owner_never_answers_the_wait_should_read_every_target_before_the_read_deadline()
 {
    // Every target of this fetch has its start, so its wait ran without
    // a bound of the fetch. An owner that did not answer the admission
    // kept it for the whole read timeout, past the read deadline.
    const STARTED: u64 = 1_000_000;
    let fixture = Fixture::new(2);
    fixture.bus.monotonic.set(Some(STARTED));
    let record = stored_batch_record(None);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let (fire, timer) = oneshot::channel();
    *fixture.bus.held_timer.borrow_mut() = Some(timer);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let read_deadline = STARTED + REQUEST_TIMEOUT_US - 2 * FETCH_REPLY_MARGIN_US;
    let cutoff = read_deadline - FETCH_REPLY_MARGIN_US / 2;
    assert_eq!(
        fixture.bus.sleeps.borrow().first(),
        Some(&Duration::from_micros(cutoff - STARTED)),
        "the wait ends half a margin before the read deadline"
    );
    let unanswered = fixture.owner_work();
    assert_eq!(unanswered.waits.len(), 1, "the fetch waits for its targets");
    assert!(
        unanswered.reads.is_empty(),
        "no target is read before the timer fires"
    );

    fixture.bus.monotonic.set(Some(cutoff));
    fire.send(()).expect("the wait holds the timer");
    assert_both_targets_read(&fixture, fetch, &record).await;
    drop(unanswered);
}

#[compio::test]
async fn given_a_partition_that_cannot_serve_yet_beside_a_backlog_when_fetching_should_answer_the_backlog_at_once()
 {
    // An owner held the stored-offset reads of the whole fetch for the
    // partition that could not serve yet, so the backlog of the other
    // target waited for up to the whole hold.
    const STORED: u64 = 3;
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::next()),
        fixture.target(1, WirePollingStrategy::next()),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([
        (
            0,
            PartitionReadReply::ConsumerOffset {
                stored: Some(STORED),
                current_offset: CURRENT_OFFSET,
            },
        ),
        (1, cannot_serve()),
    ]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut work = fixture.owner_work();
    let (held, _) = work
        .offsets
        .pop()
        .expect("the owner gets the read of the other target again, to hold it");
    assert_eq!(
        held.reads
            .iter()
            .map(|read| read.namespace.partition_id())
            .collect::<Vec<_>>(),
        [1]
    );
    assert!(work.waits.is_empty(), "the backlog needs no wait");
    let read = work.reads.remove(&0).expect("the backlog is read at once");
    assert!(
        !read.request.holdable,
        "no owner holds a read beside another target"
    );
    read.answer(served(fixture.context(0), whole(&record)));

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the reply must not wait for the hold of the other target");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let headers: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header)
        .collect();
    assert_eq!(
        headers,
        [fixture.served_header(0, record.len())],
        "the target that cannot serve yet has no section, so its client sees no refusal"
    );
    drop(held);
}

#[compio::test]
async fn given_no_messages_beside_a_partition_that_cannot_serve_yet_when_it_starts_to_serve_should_read_it()
 {
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::next()),
        fixture.target(1, WirePollingStrategy::next()),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([(0, nothing_new()), (1, cannot_serve())]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut work = fixture.owner_work();
    let (held, _) = work.offsets.pop().expect("the owner holds the other read");
    let (wait, _unanswered) = work.waits.pop().expect("the fetch waits beside the hold");
    assert_eq!(
        wait.targets
            .iter()
            .map(|target| target.partition_id)
            .collect::<Vec<_>>(),
        [0],
        "only a target with a start waits"
    );
    held.answer(BTreeMap::from([(
        1,
        PartitionReadReply::ConsumerOffset {
            stored: None,
            current_offset: CURRENT_OFFSET,
        },
    )]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut reads = fixture.owner_work().reads;
    assert_eq!(
        reads.keys().copied().collect::<Vec<_>>(),
        [1],
        "the partition that serves now joins with its backlog"
    );
    reads
        .remove(&1)
        .expect("the read of the joined target")
        .answer(served(fixture.context(1), whole(&record)));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read ended");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| {
            (
                section.header.partition_id,
                section.header.status,
                section.header.messages_count,
            )
        })
        .collect();
    assert_eq!(
        statuses,
        [(0, STATUS_OK, 0), (1, STATUS_OK, STORED_BATCH_MESSAGES)],
        "a partition that the owner held for is no transient miss"
    );
}

#[compio::test]
async fn given_a_wait_that_ended_beside_a_partition_that_cannot_serve_yet_when_a_message_arrives_should_answer_it()
 {
    const STARTED: u64 = 1_000_000;
    let fixture = Fixture::new(2);
    fixture.bus.monotonic.set(Some(STARTED));
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        wait_us: 0,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::next()),
            fixture.target(1, WirePollingStrategy::next()),
        ])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([(0, nothing_new()), (1, cannot_serve())]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut work = fixture.owner_work();
    let (_held, hold_until) = work.offsets.pop().expect("the owner holds the other read");
    let (_, ended) = work.waits.pop().expect("the fetch asks for its zero wait");
    ended
        .try_send(PartitionReadReply::Ready {
            shard: OWNER,
            parked: None,
            partitions: Vec::new(),
        })
        .expect("the fetch awaits its wait");
    assert!(
        futures::poll!(fetch.as_mut()).is_pending(),
        "a fetch with nothing to return waits for the hold"
    );

    let (watch, arrived) = fixture
        .owner_work()
        .waits
        .pop()
        .expect("the target with a start stays watched during the hold");
    assert_eq!(watch.deadline, hold_until);
    arrived
        .try_send(PartitionReadReply::Ready {
            shard: OWNER,
            parked: None,
            partitions: vec![ready(0, 1)],
        })
        .expect("the fetch awaits its watch");
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture
        .owner_work()
        .reads
        .remove(&0)
        .expect("the message that arrived is read")
        .answer(served(fixture.context(0), whole(&record)));

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the reply must not wait for the hold of the other target");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| (section.header.partition_id, section.header.status))
        .collect();
    assert_eq!(
        statuses,
        [(0, STATUS_OK)],
        "the target that cannot serve yet has no section"
    );
}

#[compio::test]
async fn given_a_wait_restarted_after_a_hold_when_its_owner_never_answers_should_read_every_target_before_the_read_deadline()
 {
    // The wait ran once more over every target after the held read
    // answered, also after the wait of the request ended. An owner that
    // did not answer that admission kept the wait for the whole read
    // timeout, so no target was read before the read deadline.
    const STARTED: u64 = 1_000_000;
    const HOLD_ANSWERED_AFTER_WAIT_US: u64 = 200_000;
    let fixture = Fixture::new(2);
    fixture.bus.monotonic.set(Some(STARTED));
    let record = stored_batch_record(None);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::next()),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([(1, cannot_serve())]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut beside_hold = fixture.owner_work();
    let (held, _) = beside_hold
        .offsets
        .pop()
        .expect("the owner holds the read of the next target");
    assert_eq!(
        beside_hold.waits.len(),
        1,
        "the other target waits beside the hold"
    );

    let now = STARTED + WAIT_US + HOLD_ANSWERED_AFTER_WAIT_US;
    fixture.bus.monotonic.set(Some(now));
    held.answer(BTreeMap::from([(
        1,
        PartitionReadReply::ConsumerOffset {
            stored: None,
            current_offset: CURRENT_OFFSET,
        },
    )]));
    let (fire, timer) = oneshot::channel();
    *fixture.bus.held_timer.borrow_mut() = Some(timer);
    let armed = fixture.bus.sleeps.borrow().len();
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let read_deadline = STARTED + REQUEST_TIMEOUT_US - 2 * FETCH_REPLY_MARGIN_US;
    let cutoff = read_deadline - FETCH_REPLY_MARGIN_US / 2;
    let bound = Duration::from_micros(cutoff - now);
    let shortest = fixture.bus.sleeps.borrow()[armed..]
        .iter()
        .min()
        .copied()
        .expect("the restarted wait arms a timer");
    assert!(
        shortest <= bound,
        "the restarted wait must end by {bound:?}, half a margin before the read deadline, not after {shortest:?}"
    );
    let restarted = fixture.owner_work();
    assert_eq!(
        restarted.waits.len(),
        1,
        "the wait runs again over every target"
    );
    assert!(
        restarted.reads.is_empty(),
        "no target is read before the timer fires"
    );

    fixture.bus.monotonic.set(Some(cutoff));
    fire.send(()).expect("the restarted wait holds the timer");
    assert_both_targets_read(&fixture, fetch, &record).await;
    drop((beside_hold, restarted));
}

/// Polls a fetch of two targets whose wait just ended on its timer. It
/// must read both targets, the second after the first answered, and
/// answer a section for each.
async fn assert_both_targets_read(
    fixture: &Fixture,
    mut fetch: Pin<&mut impl Future<Output = Result<BusMessage, IggyError>>>,
    record: &Frozen<MESSAGE_ALIGN>,
) {
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut reads = fixture.owner_work().reads;
    reads
        .remove(&0)
        .expect("the timer starts the reads")
        .answer(served(fixture.context(0), whole(record)));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture
        .owner_work()
        .reads
        .remove(&1)
        .expect("every target is read")
        .answer(served(fixture.context(1), whole(record)));

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads did");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| (section.header.partition_id, section.header.status))
        .collect();
    assert_eq!(statuses, [(0, STATUS_OK), (1, STATUS_OK)]);
}

#[compio::test]
async fn given_a_first_target_that_cannot_serve_yet_when_its_first_read_is_refused_should_read_it_once_it_serves()
 {
    // The read of the first target leaves with the stored-offset reads,
    // before the fetch knows that the partition cannot serve yet. Its
    // refusal stored nothing and must not become the section of a target
    // that the owner then holds for.
    assert_refused_first_read_reads_again(DeferredPollConfig::default()).await;
}

#[compio::test]
async fn given_a_session_read_cap_of_one_when_the_first_read_is_refused_should_read_it_once_it_serves()
 {
    // The refused read kept its room until the reply, so the read after
    // the build found the session full and the fetch failed.
    assert_refused_first_read_reads_again(DeferredPollConfig {
        max_pending_per_session: 1,
        ..DeferredPollConfig::default()
    })
    .await;
}

/// Refuses the early read of a first target that cannot serve yet. The
/// fetch must read that target once it serves, under `limits`.
async fn assert_refused_first_read_reads_again(limits: DeferredPollConfig) {
    let fixture = Fixture::new(2);
    fixture.shard.set_deferred_poll_config(limits);
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        min_count: 1,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::next()),
            fixture.target(1, WirePollingStrategy::next()),
        ])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let (offsets, mut reads) = fixture.offsets_and_reads();
    let early = reads.remove(&0).expect("the first target is read early");
    assert!(
        !early.request.holdable,
        "the stored-offset reads wait for the partition, not this read"
    );
    early.answer(cannot_serve());
    offsets.answer(BTreeMap::from([(0, cannot_serve()), (1, nothing_new())]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let mut work = fixture.owner_work();
    let (held, _) = work
        .offsets
        .pop()
        .expect("the owner holds for the first target");
    held.answer(BTreeMap::from([(
        0,
        PartitionReadReply::ConsumerOffset {
            stored: None,
            current_offset: CURRENT_OFFSET,
        },
    )]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture
        .owner_work()
        .reads
        .remove(&0)
        .expect("the first target is read once it serves")
        .answer(served(fixture.context(0), whole(&record)));

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read ended");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| {
            (
                section.header.partition_id,
                section.header.status,
                section.header.messages_count,
            )
        })
        .collect();
    assert_eq!(
        statuses,
        [(0, STATUS_OK, STORED_BATCH_MESSAGES), (1, STATUS_OK, 0)]
    );
}

#[compio::test]
async fn given_an_early_reply_when_a_middle_target_is_refused_should_keep_section_order() {
    let fixture = Fixture::new(3);
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        min_count: 1,
        ..fetch_of(
            (0..3)
                .map(|id| fixture.target(id, WirePollingStrategy::next()))
                .collect(),
        )
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let (offsets, mut reads) = fixture.offsets_and_reads();
    reads
        .remove(&0)
        .unwrap()
        .answer(served(fixture.context(0), whole(&record)));
    offsets.answer(BTreeMap::from([
        (0, nothing_new()),
        (1, PartitionReadReply::Rejected(IggyError::NotPrimary)),
        (2, nothing_new()),
    ]));
    let reply = fetch.await.unwrap().into_contiguous();
    let sections = sections(reply.as_slice());
    assert_eq!(sections.len(), 3);
    assert_eq!(sections[0].header, fixture.served_header(0, record.len()));
    assert_eq!(sections[0].records, record.as_slice());
    assert_eq!(sections[1].header.partition_id, 1);
    assert_eq!(sections[1].header.status, IggyError::NotPrimary.as_code());
    assert_eq!(sections[2].header.partition_id, 2);
    assert_eq!(sections[2].header.next_offset, CURRENT_OFFSET + 1);
    assert_eq!(sections[2].records, b"");
}

#[compio::test]
async fn given_a_first_read_that_returns_messages_beside_a_partition_that_cannot_serve_yet_should_leave_it_out()
 {
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        min_count: 1,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::next()),
            fixture.target(1, WirePollingStrategy::next()),
        ])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let (offsets, mut reads) = fixture.offsets_and_reads();
    reads
        .remove(&0)
        .expect("the first target is read early")
        .answer(served(fixture.context(0), whole(&record)));
    offsets.answer(BTreeMap::from([(0, nothing_new()), (1, cannot_serve())]));

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("a read that returned messages answers the fetch");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let headers: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header)
        .collect();
    assert_eq!(
        headers,
        [fixture.served_header(0, record.len())],
        "the target that cannot serve yet has no section"
    );
    assert!(
        fixture.owner_frames().is_empty(),
        "a fetch that has messages asks no owner to hold"
    );
}

#[compio::test]
async fn given_one_next_target_whose_partition_cannot_serve_yet_when_fetching_should_wait_for_its_owner()
 {
    const STARTED: u64 = 1_000_000;
    let fixture = Fixture::new(1);
    fixture.bus.monotonic.set(Some(STARTED));
    let wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::next())]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([(0, cannot_serve())]));
    assert!(
        futures::poll!(fetch.as_mut()).is_pending(),
        "a fetch right after a create waits for the partition"
    );

    let mut work = fixture.owner_work();
    let (held, hold_until) = work.offsets.pop().expect("the owner holds the read");
    assert_eq!(
        hold_until,
        STARTED + REQUEST_TIMEOUT_US - 3 * FETCH_REPLY_MARGIN_US
    );
    assert!(work.waits.is_empty() && work.reads.is_empty());
    held.answer(BTreeMap::from([(0, cannot_serve())]));

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("a hold that ended unserved answers the fetch");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| (section.header.partition_id, section.header.status))
        .collect();
    assert_eq!(statuses, [(0, IggyError::TransientNotAccepted.as_code())]);
}

#[compio::test]
async fn given_the_only_target_of_a_fetch_when_reading_should_let_its_owner_hold_the_read() {
    for (targets, holdable) in [(1, true), (2, false)] {
        let fixture = Fixture::new(targets);
        let wire = fetch_of(
            (0..targets)
                .map(|partition_id| fixture.target(partition_id, WirePollingStrategy::offset(0)))
                .collect(),
        );
        let fetch = fixture.fetch(&wire);
        let mut fetch = pin!(fetch);
        assert!(futures::poll!(fetch.as_mut()).is_pending());
        fixture.answer_wait(
            (0..targets)
                .map(|partition_id| ready(partition_id, 1))
                .collect(),
        );
        assert!(futures::poll!(fetch.as_mut()).is_pending());

        let reads = fixture.reads();
        assert!(!reads.is_empty());
        assert!(
            reads.values().all(|read| read.request.holdable == holdable),
            "a held read keeps back the replies of the reads beside it"
        );
    }
}

#[compio::test]
async fn given_a_target_without_a_routing_row_when_reading_should_count_the_read_against_the_session()
 {
    // The read went to the hash owner of the partition, and no session
    // room was reserved for it.
    let fixture = Fixture::new(1);
    let limits = DeferredPollConfig {
        max_pending_per_session: 1,
        ..DeferredPollConfig::default()
    };
    fixture.shard.set_deferred_poll_config(limits);
    let namespace = fixture.namespaces[0];
    fixture.shard.shards_table().remove(&namespace);
    let owner = fixture
        .shard
        .read_owner(namespace)
        .expect("this node stores the partition");
    let wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);

    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    assert!(
        SessionManager::reserve_fetch_read(
            &fixture.sessions,
            (CLIENT, owner),
            TARGET_MAX_BYTES as usize,
            &limits
        )
        .is_none(),
        "the running read holds the room"
    );
}

#[compio::test]
async fn given_stored_offset_reads_and_a_first_read_unanswered_when_fetching_should_answer_by_the_request_timeout()
 {
    let fixture = Fixture::new(2);
    let wire = fetch_with_unanswered_stored_offsets(&fixture);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let _unanswered = fixture.owner_frames();

    let reply = compio::time::timeout(Duration::from_micros(wire.request_timeout_us), fetch)
        .await
        .expect("the fetch answers before its request timeout")
        .expect("a target that is not read is a section, not a failed fetch")
        .into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header.status)
        .collect();
    assert_eq!(
        statuses,
        [IggyError::ShardCommunicationError.as_code(); 2],
        "each target whose owner did not answer is refused"
    );
}

#[compio::test]
async fn given_a_first_read_beside_the_stored_offsets_that_finds_nothing_when_fetching_should_wait_and_read_as_before()
 {
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        min_count: 1,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::next()),
            fixture.target(1, WirePollingStrategy::next()),
        ])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let (offsets, mut reads) = fixture.offsets_and_reads();
    reads
        .remove(&0)
        .expect("the first target is read")
        .answer(served(fixture.context(0), PollFragments::new()));
    offsets.answer(BTreeMap::from([
        (
            0,
            PartitionReadReply::ConsumerOffset {
                stored: Some(4),
                current_offset: 4,
            },
        ),
        (
            1,
            PartitionReadReply::ConsumerOffset {
                stored: Some(4),
                current_offset: 4,
            },
        ),
    ]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let wait = fixture.answer_wait(vec![ready(1, 1)]);

    assert_eq!(
        wait.targets
            .iter()
            .map(|target| target.partition_id)
            .collect::<Vec<_>>(),
        [0, 1],
        "an empty first read stored nothing, so its target waits too"
    );
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture
        .reads()
        .remove(&1)
        .expect("the ready target is read")
        .answer(served(fixture.context(1), whole(&record)));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read answered");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let counts: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| (section.header.partition_id, section.header.messages_count))
        .collect();
    assert_eq!(counts, [(0, 0), (1, STORED_BATCH_MESSAGES)]);
}

/// A fetch of one target named by offset, without a wait: the read a peer
/// gets from a recovery that asks where its shadow of a partition ends.
fn lone_offset_read(fixture: &Fixture) -> FetchMessagesRequest {
    FetchMessagesRequest {
        wait_us: 0,
        min_count: 1,
        ..fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(5))])
    }
}

/// A recovery takes a lost section of its read as the shadow ending at the
/// read's start, so the section may go only when nothing is committed there.
#[compio::test]
async fn given_a_lone_offset_read_without_a_wait_when_nothing_is_committed_at_its_start_should_leave_out_its_section()
 {
    let fixture = Fixture::new(1);
    let wire = lone_offset_read(&fixture);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let wait = fixture.answer_wait(Vec::new());

    assert_eq!(
        wait.targets
            .iter()
            .map(|target| (target.partition_id, target.strategy.value))
            .collect::<Vec<_>>(),
        [(0, 5)],
        "the owner looks for a committed message at the start"
    );
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("a wait that found nothing ends the fetch");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    assert!(
        sections(reply.as_slice()).is_empty(),
        "the target has no section"
    );
    assert!(fixture.owner_frames().is_empty(), "nothing is read");
}

#[compio::test]
async fn given_a_lone_offset_read_without_a_wait_when_its_partition_cannot_serve_should_answer_an_error_section()
 {
    let fixture = Fixture::new(1);
    let wire = lone_offset_read(&fixture);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    fixture.answer_wait_with(cannot_serve());
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture
        .reads()
        .remove(&0)
        .expect("a refused wait reads the target, so the read reports its own refusal")
        .answer(cannot_serve());

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read answered");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| (section.header.partition_id, section.header.status))
        .collect();
    assert_eq!(
        statuses,
        [(0, IggyError::TransientNotAccepted.as_code())],
        "a partition that cannot serve says so, rather than leaving its section out"
    );
}

/// The answer of an owner whose partition cannot serve a read yet.
const fn cannot_serve() -> PartitionReadReply {
    PartitionReadReply::Rejected(IggyError::TransientNotAccepted)
}

/// The stored offset of a target that read every message of its partition.
const fn nothing_new() -> PartitionReadReply {
    PartitionReadReply::ConsumerOffset {
        stored: Some(CURRENT_OFFSET),
        current_offset: CURRENT_OFFSET,
    }
}
