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
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "the filter keeps only the deferred polls among the frames that the owner got"
)]
async fn given_next_targets_whose_stored_offsets_show_min_count_messages_when_fetching_should_read_without_a_wait()
 {
    // The wait after the stored-offset reads found at once what those reads
    // had already seen, so a backlog paid one more owner round trip.
    for (current_offsets, waits) in [([9, 7], false), ([4, 0], true), ([5, 0], true)] {
        let fixture = Fixture::new(2);
        let wire = fetch_of(vec![
            fixture.target(0, WirePollingStrategy::next()),
            fixture.target(1, WirePollingStrategy::next()),
        ]);
        let fetch = fixture.fetch(&wire);
        let mut fetch = pin!(fetch);
        assert!(futures::poll!(fetch.as_mut()).is_pending());
        let timers_before = fixture.bus.sleeps.borrow().len();
        fixture.answer_stored_offsets(BTreeMap::from([
            (
                0,
                PartitionReadReply::ConsumerOffset {
                    stored: Some(3),
                    current_offset: current_offsets[0],
                },
            ),
            (
                1,
                PartitionReadReply::ConsumerOffset {
                    stored: None,
                    current_offset: current_offsets[1],
                },
            ),
        ]));
        assert!(futures::poll!(fetch.as_mut()).is_pending());

        let frames = fixture.owner_frames();

        let waited = frames
            .iter()
            .any(|frame| matches!(frame, LifecycleFrame::ReadinessWait { .. }));
        assert_eq!(waited, waits, "current offsets {current_offsets:?}");
        if !waits {
            let read: Vec<_> = frames
                .iter()
                .filter_map(|frame| match frame {
                    LifecycleFrame::PartitionRead {
                        namespace,
                        read: PartitionRead::DeferredPoll(request),
                        ..
                    } => Some((namespace.partition_id(), request.args.kind)),
                    _ => None,
                })
                .collect();
            assert_eq!(read, [(0, PollingKind::Next)], "the first backlog is read");
            assert_eq!(
                fixture.bus.sleeps.borrow().len() - timers_before,
                1,
                "a fetch that waits for nothing arms the timer of its read only"
            );
        }
    }
}

#[compio::test]
async fn given_next_targets_when_no_target_is_ready_should_answer_each_at_its_resolved_start() {
    const STORED: u64 = 41;
    const STORED_CURRENT: u64 = 50;
    const UNSTORED_CURRENT: u64 = 7;
    const OFFSET_START: u64 = 3;
    let fixture = Fixture::new(3);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::next()),
        fixture.target(1, WirePollingStrategy::next()),
        fixture.target(2, WirePollingStrategy::offset(OFFSET_START)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([
        (
            0,
            PartitionReadReply::ConsumerOffset {
                stored: Some(STORED),
                current_offset: STORED_CURRENT,
            },
        ),
        (
            1,
            PartitionReadReply::ConsumerOffset {
                stored: None,
                current_offset: UNSTORED_CURRENT,
            },
        ),
    ]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let wait = fixture.answer_wait(Vec::new());
    let starts: Vec<_> = wait
        .targets
        .iter()
        .map(|target| (target.partition_id, target.strategy))
        .collect();
    assert_eq!(
        starts,
        [
            (0, PollingStrategy::offset(STORED + 1)),
            (1, PollingStrategy::offset(0)),
            (2, PollingStrategy::offset(OFFSET_START)),
        ],
        "the wait names each next target at the offset after its stored one"
    );
    assert_eq!(
        wait.min_count, ANY_MESSAGE,
        "an owner on another shard answers on its first ready target"
    );
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("a fetch without ready targets answers at the end of its wait");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let start = |partition_id, current_offset, next_offset| FetchMessagesSectionHeader {
        partition_id,
        status: STATUS_OK,
        current_offset,
        messages_count: 0,
        context: fixture.context(partition_id),
        next_offset,
        records_len: 0,
    };
    let headers: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header)
        .collect();
    assert_eq!(
        headers,
        [
            start(0, STORED_CURRENT, STORED + 1),
            start(1, UNSTORED_CURRENT, 0)
        ],
        "each next target gets a section at its resolved start, an offset target none"
    );
    assert!(
        fixture.owner_frames().is_empty(),
        "a target that is not ready gets no read"
    );
}

#[compio::test]
async fn given_ready_targets_when_the_count_is_short_should_read_the_small_ones_then_the_rest_in_order()
 {
    const FETCH_COUNT: u32 = 5;
    const FIRST_AVAILABLE: u32 = 3;
    const STARTS: [u64; 3] = [10, 20, 30];
    let fixture = Fixture::new(3);
    let wire = FetchMessagesRequest {
        count: FETCH_COUNT,
        auto_commit: true,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::offset(STARTS[0])),
            fixture.target(1, WirePollingStrategy::offset(STARTS[1])),
            fixture.target(2, WirePollingStrategy::offset(STARTS[2])),
        ])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![
        ready(0, u64::from(FIRST_AVAILABLE)),
        // More messages than the count of one read can name.
        ready(1, u64::from(u32::MAX) + 1),
        ready(2, 1),
    ]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let reads = fixture.refuse_reads(fetch.as_mut(), 3).await;
    let allotments: BTreeMap<_, _> = reads
        .iter()
        .map(|(partition_id, read)| (*partition_id, read.allotment()))
        .collect();
    assert_eq!(
        allotments,
        BTreeMap::from([
            (0, (FIRST_AVAILABLE, STARTS[0], TARGET_MAX_BYTES)),
            (1, (1, STARTS[1], TARGET_MAX_BYTES)),
            (2, (1, STARTS[2], TARGET_MAX_BYTES)),
        ]),
        "a target that fits an equal share of the count reads it all, the others read in order"
    );
    for (partition_id, read) in &reads {
        assert_eq!(
            read.request.args.kind,
            PollingKind::Offset,
            "a read starts at its target offset"
        );
        assert!(
            read.request.args.auto_commit,
            "a read commits as the fetch asks"
        );
        assert_eq!(
            read.request.consumer,
            offset_key(*partition_id),
            "a read commits under the offset key of its target"
        );
        assert_eq!(
            read.request.context.quota,
            PollQuotaIdentity::Session(CLIENT),
            "a read is charged to the session"
        );
    }
    drop(reads);
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads ended");
    };
    assert!(reply.is_ok());
    assert_scraped(&fixture.shard, "fetch_budget_waits_total 0");
}

#[compio::test]
async fn given_ready_targets_when_reserving_bytes_should_read_the_small_ones_then_share_the_rest_by_messages()
 {
    const CAP: u32 = 2048;
    const NARROW_CAP: u32 = 1024;
    // Below the smallest read, also with the slack.
    const SMALL_KNOWN: u64 = 100;
    // Above `NARROW_CAP`.
    const LARGE_KNOWN: u64 = 10_000;
    const FITTING_KNOWN: u32 = 500;
    let fitting = FITTING_KNOWN + KNOWN_BYTES_SLACK;
    let fixture = Fixture::new(5);
    let capped = |partition_id: u32, max_bytes: u32| FetchMessagesTarget {
        max_bytes,
        ..fixture.target(partition_id, WirePollingStrategy::offset(0))
    };
    let max_bytes = MIN_READ_BYTES + NARROW_CAP + CAP + fitting;
    let wire = FetchMessagesRequest {
        max_bytes,
        ..fetch_of(vec![
            capped(0, CAP),
            capped(1, NARROW_CAP),
            capped(2, CAP),
            capped(3, CAP),
            capped(4, CAP),
        ])
    };
    let known = |partition_id, known_bytes| ReadyTarget {
        partition_id,
        available: 1,
        known_bytes: Some(known_bytes),
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![
        known(0, SMALL_KNOWN),
        known(1, LARGE_KNOWN),
        ready(2, 1),
        ready(3, 1),
        known(4, u64::from(FITTING_KNOWN)),
    ]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let caps: BTreeMap<_, _> = fixture
        .refuse_reads(fetch.as_mut(), 5)
        .await
        .iter()
        .map(|(partition_id, read)| (*partition_id, read.request.options.max_bytes))
        .collect();
    // Known bytes and the slack, within the target cap and above the
    // smallest read, fit an equal share and read first. The other targets
    // hold one message each, so each takes a third of the bytes left,
    // within its cap.
    let third = (max_bytes - MIN_READ_BYTES - fitting) / 3;
    assert_eq!(
        caps,
        BTreeMap::from([
            (0, MIN_READ_BYTES),
            (1, NARROW_CAP.min(third)),
            (2, third),
            (3, third),
            (4, fitting)
        ]),
    );
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads ended");
    };
    assert!(reply.is_ok());
    assert_scraped(&fixture.shard, "fetch_budget_waits_total 0");
}

#[compio::test]
async fn given_a_committing_fetch_whose_session_ends_during_its_reads_should_keep_the_stored_sections()
 {
    // The check after the reads failed the whole fetch, so a section whose
    // offset its read already stored never reached the client.
    let fixture = Fixture::new(2);
    let record = stored_batch_record(None);
    let wire = FetchMessagesRequest {
        auto_commit: true,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::offset(0)),
            fixture.target(1, WirePollingStrategy::offset(0)),
        ])
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1), ready(1, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut reads = fixture.reads();
    reads
        .remove(&0)
        .expect("the ready target is read")
        .answer(served(fixture.context(0), whole(&record)));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    reads.extend(fixture.reads());
    reads
        .remove(&1)
        .expect("the ready target is read")
        .answer(served(fixture.context(1), PollFragments::new()));
    assert!(
        fixture
            .shard
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .end_session(CLIENT, DEFAULT_ROOT_USER_ID, SESSION, SESSION + 1)
    );

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads answered");
    };
    let reply = reply
        .expect("a fetch whose reads stored offsets answers with them")
        .into_contiguous();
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
        [
            (0, STATUS_OK, STORED_BATCH_MESSAGES),
            (1, IggyError::StaleClient.as_code(), 0),
        ]
    );
}

#[compio::test]
async fn given_a_plain_fetch_whose_session_ends_during_its_reads_should_fail_whole() {
    let fixture = Fixture::new(1);
    let record = stored_batch_record(None);
    let wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture
        .reads()
        .remove(&0)
        .expect("the ready target is read")
        .answer(served(fixture.context(0), whole(&record)));
    assert!(
        fixture
            .shard
            .plane
            .metadata()
            .client_table
            .borrow_mut()
            .end_session(CLIENT, DEFAULT_ROOT_USER_ID, SESSION, SESSION + 1)
    );

    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read answered");
    };
    assert_eq!(
        reply.err(),
        Some(IggyError::StaleClient),
        "a read that stored nothing needs no reply"
    );
}

#[compio::test]
async fn given_slow_stored_offset_reads_when_waiting_should_end_the_wait_when_the_request_wait_ends()
 {
    // The wait got its whole time after the stored-offset reads, so a slow
    // owner pushed its end past the read deadline.
    const STARTED: u64 = 1_000_000;
    const READS_TOOK: u64 = 300_000;
    let fixture = Fixture::new(1);
    fixture.bus.monotonic.set(Some(STARTED));
    let wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::next())]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.bus.monotonic.set(Some(STARTED + READS_TOOK));
    fixture.answer_stored_offsets(BTreeMap::from([(
        0,
        PartitionReadReply::ConsumerOffset {
            stored: Some(0),
            current_offset: 0,
        },
    )]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let wait = fixture.answer_wait(Vec::new());
    assert_eq!(wait.deadline, STARTED + WAIT_US);
}

#[compio::test]
async fn given_a_delayed_first_section_when_fetching_should_resolve_it_before_starting_the_others_at_once()
 {
    // After an empty first read the next one started alone, so every
    // empty target cost one more owner round trip.
    let fixture = Fixture::new(4);
    let record = stored_batch_record(None);
    let wire = fetch_of(
        (0..4)
            .map(|partition| fixture.target(partition, WirePollingStrategy::offset(0)))
            .collect(),
    );
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait((0..4).map(|partition| ready(partition, 1)).collect());
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut first = fixture.reads();
    assert_eq!(first.keys().copied().collect::<Vec<_>>(), [0]);
    first
        .remove(&0)
        .unwrap()
        .answer(served(fixture.context(0), PollFragments::new()));

    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let remaining = fixture.reads();
    assert_eq!(remaining.keys().copied().collect::<Vec<_>>(), [1, 2, 3]);
    assert!(
        remaining[&1]
            .request
            .oversized_turn
            .as_ref()
            .is_some_and(OversizedTurn::take),
        "after a first read that stored nothing the next one holds a turn"
    );
    assert!(
        [2, 3].iter().all(|partition| !remaining[partition]
            .request
            .oversized_turn
            .as_ref()
            .is_some_and(OversizedTurn::take)),
        "the others follow it"
    );
    for (partition, read) in remaining {
        read.answer(served(
            fixture.context(u32::try_from(partition).unwrap()),
            whole(&record),
        ));
    }
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("all reads answered");
    };
    let reply = reply.unwrap().into_contiguous();
    let count: u32 = sections(reply.as_slice())
        .iter()
        .map(|section| section.header.messages_count)
        .sum();
    assert_eq!(count, 3 * STORED_BATCH_MESSAGES);
}

#[compio::test]
async fn given_a_first_read_that_covers_the_known_bytes_of_its_target_when_fetching_should_start_every_read_at_once()
 {
    // Each read waited for the one before it, so every ready target cost
    // one more owner round trip.
    let fixture = Fixture::new(3);
    let record = stored_batch_record(None);
    let known_bytes = Some(u64::try_from(record.len()).expect("a record fits u64"));
    let wire = fetch_of(
        (0..3)
            .map(|partition| fixture.target(partition, WirePollingStrategy::offset(0)))
            .collect(),
    );
    let known = |partition_id| ReadyTarget {
        partition_id,
        available: 1,
        known_bytes,
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![known(0), ready(1, 1), known(2)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let reads = fixture.reads();
    assert_eq!(
        reads.keys().copied().collect::<Vec<_>>(),
        [0, 1, 2],
        "a first read that cannot return a record above its bytes starts every read"
    );
    assert!(
        [1, 2].iter().all(|partition| !reads[partition]
            .request
            .oversized_turn
            .as_ref()
            .is_some_and(OversizedTurn::take)),
        "only the first read may take the turn"
    );
    for (partition, read) in reads {
        read.answer(served(
            fixture.context(u32::try_from(partition).expect("the partition fits u32")),
            whole(&record),
        ));
    }
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("all reads answered");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let headers: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| section.header)
        .collect();
    assert_eq!(
        headers,
        (0..3)
            .map(|partition| fixture.served_header(partition, record.len()))
            .collect::<Vec<_>>()
    );
}

#[compio::test]
async fn given_a_missing_first_reply_after_claiming_its_turn_when_fetching_should_keep_the_exception_closed()
 {
    let fixture = Fixture::new(2);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1), ready(1, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let first = fixture.reads().remove(&0).unwrap();
    assert!(first.request.oversized_turn.as_ref().unwrap().take());
    drop(first);

    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let next = fixture.reads().remove(&1).unwrap();
    assert!(!next.request.oversized_turn.as_ref().unwrap().take());
    next.answer(PartitionReadReply::Rejected(
        IggyError::DeferredPollCapacityExceeded,
    ));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("both reads ended");
    };
    let reply = reply
        .expect("capacity must not hide an uncertain read")
        .into_contiguous();
    assert_eq!(
        sections(reply.as_slice())[0].header.status,
        IggyError::ShardCommunicationError.as_code()
    );
}

#[compio::test]
async fn given_a_missing_owner_reply_when_fetching_should_report_uncertainty_only_for_the_started_target()
 {
    for timeout in [false, true] {
        for auto_commit in [false, true] {
            for next in [false, true] {
                let fixture = Fixture::new(3);
                fixture.bus.monotonic.set(Some(1_000_000));
                let strategy = if next {
                    WirePollingStrategy::next()
                } else {
                    WirePollingStrategy::offset(0)
                };
                let wire = FetchMessagesRequest {
                    auto_commit,
                    ..fetch_of(vec![
                        fixture.target(0, WirePollingStrategy::offset(0)),
                        fixture.target(1, strategy),
                        fixture.target(2, WirePollingStrategy::next()),
                    ])
                };
                let fetch = fixture.fetch(&wire);
                let mut fetch = pin!(fetch);
                assert!(futures::poll!(fetch.as_mut()).is_pending());
                let mut stored = BTreeMap::from([(
                    2,
                    PartitionReadReply::ConsumerOffset {
                        stored: Some(2),
                        current_offset: 9,
                    },
                )]);
                if next {
                    stored.insert(
                        1,
                        PartitionReadReply::ConsumerOffset {
                            stored: Some(2),
                            current_offset: 9,
                        },
                    );
                }
                fixture.answer_stored_offsets(stored);
                assert!(futures::poll!(fetch.as_mut()).is_pending());
                fixture.answer_wait(vec![ready(0, 2), ready(1, 1)]);
                let (deadline, held) = oneshot::channel();
                *fixture.bus.held_timer.borrow_mut() = Some(held);
                assert!(futures::poll!(fetch.as_mut()).is_pending());
                fixture.reads().remove(&0).unwrap().answer(served(
                    fixture.context(0),
                    whole(&stored_batch_record(None)),
                ));
                assert!(futures::poll!(fetch.as_mut()).is_pending());
                let missing = fixture.reads().remove(&1).unwrap();
                let held_read = if timeout {
                    deadline.send(()).unwrap();
                    Some(missing)
                } else {
                    drop(missing);
                    None
                };
                let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
                    panic!("the missing reply ends or reaches its deadline");
                };
                let reply = reply.unwrap().into_contiguous();
                let sections = sections(reply.as_slice());
                let statuses: Vec<_> = sections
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
                    [
                        (0, STATUS_OK, STORED_BATCH_MESSAGES),
                        (1, IggyError::ShardCommunicationError.as_code(), 0),
                        (2, STATUS_OK, 0)
                    ],
                    "timeout={timeout}, auto_commit={auto_commit}, next={next}"
                );
                assert_eq!(sections[2].header.next_offset, 3);
                assert!(fixture.owner_frames().is_empty());
                drop(held_read);
            }
        }
    }
}

#[compio::test]
async fn given_a_first_read_refused_after_claiming_its_turn_when_fetching_should_preserve_the_exception()
 {
    let fixture = Fixture::new(2);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1), ready(1, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let first = fixture.reads().remove(&0).unwrap();
    assert!(first.request.oversized_turn.as_ref().unwrap().take());
    first.answer(PartitionReadReply::Rejected(IggyError::NotPrimary));

    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let next = fixture.reads().remove(&1).unwrap();
    assert!(next.request.oversized_turn.as_ref().unwrap().take());
    next.answer(served(
        fixture.context(1),
        whole(&stored_batch_record(None)),
    ));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("both reads answered");
    };
    assert!(reply.is_ok());
}

#[compio::test]
async fn given_an_oversized_first_section_when_fetching_should_leave_later_targets_unread() {
    let fixture = Fixture::new(3);
    let cap = 1024;
    fixture.shard.set_deferred_poll_config(DeferredPollConfig {
        max_read_bytes: cap as usize,
        ..Default::default()
    });
    let mut messages = IggyMessages::with_capacity(1);
    messages.push(IggyMessage {
        header: IggyMessageHeader::default(),
        payload: Bytes::from(vec![42; 4096]),
        user_headers: None,
    });
    let batch = SendMessagesOwned::from_messages(fixture.namespaces[0], &messages).unwrap();
    let mut bytes = vec![0; batch.header.total_size()];
    batch.header.encode_into(&mut bytes);
    bytes[COMMAND_HEADER_SIZE..].copy_from_slice(&batch.blob);
    let record: Frozen<MESSAGE_ALIGN> = Owned::copy_from_slice(&bytes).into();
    let wire = FetchMessagesRequest {
        max_bytes: cap,
        auto_commit: true,
        ..fetch_of(vec![
            fixture.target(0, WirePollingStrategy::offset(0)),
            fixture.target(1, WirePollingStrategy::next()),
            fixture.target(2, WirePollingStrategy::offset(0)),
        ])
    };
    let fetch = fixture.fetch_holding(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([(
        1,
        PartitionReadReply::ConsumerOffset {
            stored: Some(4),
            current_offset: 9,
        },
    )]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait((0..3).map(|partition| ready(partition, 1)).collect());
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    let mut reads = fixture.reads();
    assert_eq!(reads.keys().copied().collect::<Vec<_>>(), [0]);
    reads
        .remove(&0)
        .unwrap()
        .answer(served(fixture.context(0), whole(&record)));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the oversized record completes the fetch alone");
    };
    let (reply, held) = reply.unwrap();
    let reply = reply.into_contiguous();
    let sections = sections(reply.as_slice());
    assert_eq!(sections.len(), 2);
    assert_eq!(sections[0].header.messages_count, 1);
    assert_eq!(sections[0].records.len(), record.len());
    assert!(record.len() > cap as usize);
    assert_eq!(sections[1].header.messages_count, 0);
    assert_eq!(sections[1].header.next_offset, 5);
    assert_eq!(held.len(), 1);
    assert!(fixture.owner_frames().is_empty());
}
