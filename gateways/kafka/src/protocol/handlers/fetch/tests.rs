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

#![expect(
    clippy::shadow_unrelated,
    unused_results,
    reason = "test code discards the results that it does not assert on and reuses names from one \
              step to the next"
)]

use std::collections::BTreeMap;

use iggy::prelude::{HeaderKey, HeaderValue};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::messages::TopicName;
use kafka_protocol::messages::fetch_request::{FetchPartition, FetchTopic};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    NO_PARTITION_LEADER_EPOCH, NO_PRODUCER_EPOCH, NO_PRODUCER_ID, NO_SEQUENCE, RecordBatchDecoder,
    TimestampType,
};

use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

use super::*;
use crate::bridge::iggy_bridge::{WaitPage, test_pages};
use crate::group::{GroupCoordinator, GroupCoordinatorConfig};
use crate::protocol::probe_board::{Good, ProbeBoard, SEEN_TTL, TopicWatch};
use crate::records::{MAPPING_VERSION, TimestampWindow, VERSION_HEADER, to_iggy};

const CREATE_TIME: i64 = 1_700_000_000_123;
/// Every partition code Fetch sends. The Java consumer throws on 29 on purpose, and on 1
/// when it has no reset policy.
const CONSUMER_CODES: [i16; 6] = [0, 1, 3, 6, 29, -1];

const fn probe(high_watermark: u64, average_size: u64) -> PartitionProbe {
    PartitionProbe {
        high_watermark,
        average_size,
        messages_count: if average_size == 0 { 0 } else { high_watermark },
        incarnation: 0,
    }
}

/// A message at `offset` holding `value`, as Produce stores it.
fn stored(offset: u64, value: &[u8]) -> IggyMessage {
    let record = Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: NO_PARTITION_LEADER_EPOCH,
        producer_id: NO_PRODUCER_ID,
        producer_epoch: NO_PRODUCER_EPOCH,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: NO_SEQUENCE,
        timestamp: CREATE_TIME,
        key: None,
        value: Some(Bytes::copy_from_slice(value)),
        headers: IndexMap::new(),
    };
    let window = TimestampWindow::of(std::slice::from_ref(&record));
    let mut message = to_iggy(&record, window).unwrap();
    message.header.offset = offset;
    message
}

/// A message that claims a mapping version this build does not read.
fn unmappable(offset: u64) -> IggyMessage {
    let mut headers = BTreeMap::new();
    headers.insert(
        HeaderKey::try_from(VERSION_HEADER).unwrap(),
        HeaderValue::try_from(&[MAPPING_VERSION + 1][..]).unwrap(),
    );
    let mut message = IggyMessage::builder()
        .payload(Bytes::from_static(b"v"))
        .user_headers(headers)
        .build()
        .unwrap();
    message.header.offset = offset;
    message
}

fn offsets(mut batch: Bytes) -> Vec<i64> {
    RecordBatchDecoder::decode_all(&mut batch)
        .unwrap()
        .into_iter()
        .flat_map(|set| set.records)
        .map(|record| record.offset)
        .collect()
}

/// Partition `partition` of the first topic probed.
fn want(partition: i32, fetch_offset: i64) -> Wanted<'static> {
    Wanted {
        entry: 0,
        topic: "a",
        partition,
        fetch_offset,
        max_bytes: 1024 * 1024,
        probe_at: u32::try_from(partition)
            .map(|index| ProbeAt { topic: 0, index })
            .map_err(|_| ERROR_UNKNOWN_TOPIC_OR_PARTITION),
    }
}

/// One topic, probed with `found`.
fn probes(found: &[(u32, PartitionProbe)]) -> Probes {
    vec![Ok(in_hand(found, false))]
}

fn in_hand(found: &[(u32, PartitionProbe)], stale: bool) -> InHand {
    InHand {
        probe: Arc::new(found.iter().copied().collect()),
        stale,
    }
}

/// Where the probe of partition 0 of the first topic is.
const FIRST: ProbeAt = ProbeAt { topic: 0, index: 0 };

fn request(topics: &[(&'static str, &[i32])]) -> FetchRequest {
    FetchRequest::default().with_topics(
        topics
            .iter()
            .map(|(name, partitions)| {
                FetchTopic::default()
                    .with_topic(TopicName(StrBytes::from_static_str(name)))
                    .with_partitions(
                        partitions
                            .iter()
                            .map(|&partition| FetchPartition::default().with_partition(partition))
                            .collect(),
                    )
            })
            .collect(),
    )
}

#[test]
fn given_a_budget_when_counting_should_poll_what_fits_at_the_average_size() {
    assert_eq!(poll_count(1000, 100, 50), 10);
    assert_eq!(poll_count(1000, 100, 3), 3, "never more than waits");
    assert_eq!(
        poll_count(usize::MAX, 1, u64::MAX),
        MAX_POLL_COUNT,
        "never more than the cap"
    );
    assert_eq!(poll_count(10, 100, 50), 1, "one, in case it is owed");
    assert_eq!(poll_count(0, 100, 50), 1);
    assert_eq!(
        poll_count(500, 0, 50),
        50,
        "no retained message to measure reads as one byte each"
    );
}

#[test]
fn given_a_budget_when_capping_a_page_should_send_it_but_never_below_the_default_cap() {
    let budget = 4 * 1024 * 1024;
    assert_eq!(
        page_max_bytes(MAX_POLL_COUNT, budget),
        u32::try_from(budget).unwrap()
    );
    assert_eq!(
        page_max_bytes(MAX_POLL_COUNT, 10),
        DEFAULT_POLL_MAX_BYTES,
        "a small budget still reads a default page"
    );
    assert_eq!(page_max_bytes(2, usize::MAX), u32::MAX);
}

#[test]
fn given_one_message_when_capping_the_page_should_send_the_smallest_cap() {
    // No cap made the owner reserve its whole read budget for one message.
    for budget in [0, 10, 4 * 1024 * 1024, usize::MAX] {
        assert_eq!(
            page_max_bytes(1, budget),
            ONE_MESSAGE_MAX_BYTES,
            "the first message comes whatever its size"
        );
    }
}

/// A page of messages from `first` on, one per payload size.
fn page(first: u64, sizes: &[usize], current_offset: u64) -> PolledMessages {
    let messages: Vec<IggyMessage> = sizes
        .iter()
        .zip(first..)
        .map(|(&size, offset)| {
            let mut message = IggyMessage::builder()
                .payload(Bytes::from(vec![b'v'; size]))
                .build()
                .unwrap();
            message.header.offset = offset;
            message
        })
        .collect();
    PolledMessages::new(
        iggy::prelude::PartitionContext::default(),
        0,
        current_offset,
        u32::try_from(messages.len()).unwrap(),
        messages,
    )
}

#[test]
fn given_a_new_read_when_sizing_the_first_page_should_use_the_average_up_to_the_cap() {
    let mib = 1024 * 1024;
    assert_eq!(
        next_page(&Polled::new(0, 10_000), mib, 100),
        Some(MAX_POLL_COUNT)
    );
    assert_eq!(next_page(&Polled::new(0, 3), mib, 100), Some(3));
    assert_eq!(
        next_page(&Polled::new(0, 100), 10, 100),
        Some(1),
        "one, in case it is owed"
    );
    assert_eq!(next_page(&Polled::new(5, 5), mib, 100), None, "none waits");
}

#[test]
fn given_small_messages_when_sizing_later_pages_should_grow_to_the_cap() {
    let mut polled = Polled::new(0, 10_000);
    polled.add(page(0, &[100; 16], 9_999));
    assert_eq!(polled.next, 16);
    assert_eq!(
        next_page(&polled, 1024 * 1024, 100),
        Some(MAX_POLL_COUNT - 16)
    );
}

#[test]
fn given_a_large_message_when_sizing_the_next_page_should_ask_for_what_fits() {
    let mut polled = Polled::new(0, 10_000);
    polled.add(page(0, &[100, 100, 400_000], 9_999));
    assert_eq!(next_page(&polled, 1024 * 1024, 100), Some(1));
    assert_eq!(next_page(&polled, 500_000, 100), None, "no room left");
}

#[test]
fn given_a_page_short_for_bytes_when_more_waits_should_read_on() {
    let mut polled = Polled::new(0, 10_000);
    polled.add(page(0, &[100; 3], 20_000));
    assert_eq!(polled.high_watermark, 20_001, "the reply moves it up");
    assert_eq!(
        next_page(&polled, 1024 * 1024, 100),
        Some(MAX_POLL_COUNT - 3)
    );
}

#[test]
fn given_a_page_at_the_end_of_the_partition_when_sizing_the_next_page_should_stop() {
    let mut polled = Polled::new(0, 10_000);
    polled.add(page(0, &[100; 3], 2));
    assert_eq!(next_page(&polled, 1024 * 1024, 100), None);
    let mut polled = Polled::new(0, 10_000);
    polled.add(page(0, &[], 2));
    assert_eq!(
        next_page(&polled, 1024 * 1024, 100),
        None,
        "an empty page ends the read"
    );
}

#[test]
fn given_the_count_cap_when_sizing_the_next_page_should_not_pass_it() {
    let mut polled = Polled::new(0, 10_000);
    polled.add(page(0, &[1; 990], 9_999));
    assert_eq!(next_page(&polled, usize::MAX, 1), Some(10));
}

#[test]
fn given_max_bytes_when_sizing_the_response_should_keep_it_within_one_frame() {
    let frame = 8 * 1024 * 1024;
    assert_eq!(response_bytes(52_428_800, frame), frame);
    assert_eq!(response_bytes(1000, frame), 1000);
    assert_eq!(response_bytes(-1, frame), 0);
}

#[test]
fn given_an_offset_when_placed_against_the_probe_should_follow_the_error_table() {
    let found = probe(5, 10);
    let probes = probes(&[(0, found)]);
    let place = |partition, fetch_offset| position(&want(partition, fetch_offset), &probes);
    assert_eq!(place(0, -1), Position::Refused(ERROR_OFFSET_OUT_OF_RANGE));
    assert_eq!(
        place(0, 6),
        Position::Unsure {
            at: FIRST,
            offset: 6,
            probe: found
        },
        "a poll decides, not a probe that may be old"
    );
    assert_eq!(
        place(0, 5),
        Position::CaughtUp {
            at: FIRST,
            probe: found
        }
    );
    assert_eq!(
        place(0, 0),
        Position::Behind {
            at: FIRST,
            offset: 0,
            probe: found
        }
    );
    assert_eq!(
        place(1, 0),
        Position::Refused(ERROR_UNKNOWN_TOPIC_OR_PARTITION)
    );
    assert_eq!(
        place(-1, 0),
        Position::Refused(ERROR_UNKNOWN_TOPIC_OR_PARTITION)
    );
    assert_eq!(
        position(&want(0, 0), &vec![Err(ERROR_NOT_LEADER_OR_FOLLOWER)]),
        Position::Refused(ERROR_NOT_LEADER_OR_FOLLOWER)
    );
}

#[test]
fn given_a_partition_that_keeps_no_message_when_placed_should_poll_before_answering() {
    let emptied = probe(42, 0);
    let probes = probes(&[(0, emptied)]);
    let place = |fetch_offset| position(&want(0, fetch_offset), &probes);
    let unsure = |offset| Position::Unsure {
        at: FIRST,
        offset,
        probe: emptied,
    };
    assert_eq!(
        place(42),
        Position::CaughtUp {
            at: FIRST,
            probe: emptied
        }
    );
    assert_eq!(place(10), unsure(10), "maybe a gap, maybe a stats miss");
    assert_eq!(
        place(50),
        unsure(50),
        "maybe past the end, maybe a stats miss"
    );
    assert_eq!(place(-1), Position::Refused(ERROR_OFFSET_OUT_OF_RANGE));
    assert!(
        !ready(&[want(0, 10)], &[false], &probes, 1024, 1),
        "no message kept proves no gap, so the wait goes on"
    );
}

#[test]
fn given_an_offset_past_the_probe_when_waiting_should_let_a_newer_probe_decide() {
    let probes = probes(&[(0, probe(5, 10)), (1, probe(42, 0))]);
    assert!(
        !ready(&[want(0, 6)], &[false], &probes, 1024, 1),
        "maybe caught up on an old probe, so the wait goes on"
    );
    assert!(
        !ready(&[want(1, 50)], &[false], &probes, 1024, 1),
        "no message kept, past the probe: the same"
    );
}

#[test]
fn given_a_stale_probe_at_the_high_watermark_when_placed_should_let_a_poll_decide() {
    let found = probe(5, 10);
    let stale = vec![Ok(in_hand(&[(0, found)], true))];
    assert_eq!(
        position(&want(0, 5), &stale),
        Position::Unsure {
            at: FIRST,
            offset: 5,
            probe: found
        },
        "records can have come since the last good probe"
    );
    assert_eq!(
        position(&want(0, 2), &stale),
        Position::Behind {
            at: FIRST,
            offset: 2,
            probe: found
        },
        "a poll reads it all the same"
    );
    assert!(
        !ready(&[want(0, 5)], &[false], &stale, 1024, 1),
        "the wait goes on until a newer probe or the read"
    );
}

#[tokio::test]
async fn given_a_gateway_write_when_waiting_should_wake_for_that_topic() {
    let board = ProbeBoard::default();
    let mut writes = Writes::from([
        (0, board.writes("a")),
        (1, board.writes("b")),
        (2, board.writes("c")),
    ]);
    let quiet = tokio::time::timeout(Duration::from_millis(20), next_writes(&mut writes));
    assert!(quiet.await.is_err(), "no write, no wake");
    let before = Instant::now();
    board.wrote("c");
    board.wrote("a");
    board.wrote("not waited on");
    let after = Instant::now();
    let written = tokio::time::timeout(Duration::from_secs(1), next_writes(&mut writes))
        .await
        .expect("the write wakes the wait");
    let topics: Vec<usize> = written.iter().map(|&(topic, _)| topic).collect();
    assert_eq!(topics, vec![0, 2]);
    assert!(
        written.iter().all(|&(_, at)| before <= at && at <= after),
        "each with the time of its write, not of the wake"
    );
    let again = tokio::time::timeout(Duration::from_millis(20), next_writes(&mut writes));
    assert!(again.await.is_err(), "each write is seen once");
}

#[test]
fn given_a_write_before_the_wait_subscribed_when_waiting_should_still_probe_that_topic() {
    let board = ProbeBoard::default();
    let early = board.writes("b");
    let probed_since = Instant::now();
    board.wrote("b");
    let mut writes = Writes::from([(0, board.writes("a")), (1, board.writes("b"))]);
    assert!(
        early.has_changed().unwrap(),
        "a receiver from before the write wakes"
    );
    assert!(
        !writes[&1].has_changed().unwrap(),
        "one from after it does not"
    );

    let missed = writes_since(&mut writes, probed_since);
    let topics: Vec<usize> = missed.iter().map(|&(topic, _)| topic).collect();
    assert_eq!(topics, vec![1]);
    assert!(
        writes_since(&mut writes, Instant::now()).is_empty(),
        "a write before the probes shows in them"
    );
}

#[test]
fn given_a_failed_refresh_when_read_should_fall_back_only_on_codes_retried_at_once() {
    let now = Instant::now();
    let good = Good {
        started: now,
        probe: Arc::new(TopicProbe::default()),
    };
    let failed = |code, last_good: Option<&Good>| Snapshot {
        started: now,
        probe: Err(code),
        last_good: last_good.cloned(),
    };
    for code in [ERROR_NOT_LEADER_OR_FOLLOWER, ERROR_UNKNOWN_SERVER_ERROR] {
        let in_hand = readable(&failed(code, Some(&good)), now).expect("the last good probe");
        assert!(Arc::ptr_eq(&in_hand.probe, &good.probe), "{code}");
        assert!(in_hand.stale, "{code}: it proves no consumer caught up");
    }
    for code in [
        ERROR_UNKNOWN_TOPIC_OR_PARTITION,
        ERROR_TOPIC_AUTHORIZATION_FAILED,
    ] {
        assert_eq!(
            readable(&failed(code, Some(&good)), now),
            Err(code),
            "{code}"
        );
    }
    assert_eq!(
        readable(&failed(ERROR_NOT_LEADER_OR_FOLLOWER, None), now),
        Err(ERROR_NOT_LEADER_OR_FOLLOWER),
        "no good probe to fall back to"
    );
    let fresh = Snapshot {
        started: now,
        probe: Ok(Arc::clone(&good.probe)),
        last_good: None,
    };
    assert_eq!(
        readable(&fresh, now).map(|in_hand| in_hand.stale),
        Ok(false)
    );
}

#[test]
fn given_a_last_good_probe_past_its_ttl_when_read_should_answer_the_failure() {
    let started = Instant::now();
    let failed = Snapshot {
        started: started + LAST_GOOD_TTL,
        probe: Err(ERROR_NOT_LEADER_OR_FOLLOWER),
        last_good: Some(Good {
            started,
            probe: Arc::new(TopicProbe::default()),
        }),
    };
    let just_before = started + LAST_GOOD_TTL - Duration::from_millis(1);
    assert!(readable(&failed, just_before).is_ok());
    assert_eq!(
        readable(&failed, started + LAST_GOOD_TTL),
        Err(ERROR_NOT_LEADER_OR_FOLLOWER)
    );
}

#[test]
fn given_many_stale_topics_when_probing_should_load_the_oldest_first_up_to_the_cap() {
    let now = Instant::now();
    let snapshot = |age| {
        Some(Arc::new(Snapshot {
            started: now - Duration::from_millis(age),
            probe: Ok(Arc::new(TopicProbe::default())),
            last_good: None,
        }))
    };
    let snapshots = [snapshot(500), None, snapshot(10), snapshot(900)];
    assert_eq!(
        stale_topics(&snapshots, now - Duration::from_millis(100)),
        vec![1, 3, 0],
        "none first, then the oldest; a new one waits"
    );
    let many = vec![None; MAX_ROUND_TOPICS + 5];
    assert_eq!(stale_topics(&many, now).len(), MAX_ROUND_TOPICS);
}

#[test]
fn given_a_partition_mid_reload_when_placed_should_read_as_loading() {
    let reloading = PartitionProbe {
        high_watermark: 1,
        average_size: 10,
        messages_count: 50,
        incarnation: 0,
    };
    let probes = probes(&[(0, reloading)]);
    for offset in [0, 1, 500] {
        let fetch_offset = i64::try_from(offset).unwrap();
        assert_eq!(
            position(&want(0, fetch_offset), &probes),
            Position::Loading {
                at: FIRST,
                offset,
                probe: reloading
            }
        );
    }
    assert_eq!(
        position(&want(0, -1), &probes),
        Position::Refused(ERROR_OFFSET_OUT_OF_RANGE),
        "a negative offset is out of range all the same"
    );
    assert!(
        !ready(&[want(0, 0)], &[false], &probes, 1024, 1),
        "a load ends no wait: its 6 waits out the request, and past the grace the read polls"
    );
}

#[test]
fn given_an_empty_poll_when_decided_should_trust_only_a_probe_taken_after_it() {
    let before = probe(42, 0);
    let empty = |high_watermark| Some(probe(high_watermark, 0));
    let past = |high_watermark| EmptyPoll::PastEnd { high_watermark };
    assert_eq!(
        empty_poll(10, before, empty(42)),
        EmptyPoll::Unproven,
        "no message kept: retention, or a replica that lost what its peers keep"
    );
    assert_eq!(empty_poll(10, before, empty(44)), EmptyPoll::Unproven);
    assert_eq!(
        empty_poll(10, before, Some(probe(42, 100))),
        EmptyPoll::NotReady,
        "messages kept, so the poll failed"
    );
    assert_eq!(empty_poll(10, before, None), EmptyPoll::Unproven);
    assert_eq!(empty_poll(50, before, empty(42)), past(42));
    assert_eq!(
        empty_poll(43, before, empty(44)),
        EmptyPoll::Unproven,
        "a new message, not counted yet"
    );
    assert_eq!(empty_poll(44, before, empty(44)), EmptyPoll::Unproven);
}

#[test]
fn given_an_empty_first_poll_when_decided_should_report_only_what_the_later_probe_shows() {
    let before = probe(42, 100);
    let miss = Some(probe(0, 0));
    assert_eq!(
        empty_poll(10, before, miss),
        EmptyPoll::PastEnd { high_watermark: 0 },
        "(0, 0) is past the offset, though maybe a stats miss or a load: see past_end"
    );
    assert_eq!(
        empty_poll(10, before, Some(probe(42, 100))),
        EmptyPoll::NotReady,
        "records sat there before the poll and still do"
    );
    assert_eq!(
        empty_poll(10, before, Some(probe(42, 0))),
        EmptyPoll::Unproven,
        "no message kept is no gap: serve nothing"
    );
    let loading = PartitionProbe {
        high_watermark: 1,
        average_size: 10,
        messages_count: 50,
        incarnation: 0,
    };
    assert_eq!(empty_poll(10, before, Some(loading)), EmptyPoll::Loading);
    assert_eq!(
        empty_poll(50, probe(42, 100), Some(probe(42, 100))),
        EmptyPoll::PastEnd { high_watermark: 42 }
    );
    assert_eq!(
        empty_poll(50, probe(42, 100), Some(probe(60, 100))),
        EmptyPoll::Unproven,
        "records came after the poll"
    );
}

#[test]
fn given_a_spell_past_the_grace_when_sighted_again_should_warn_once() {
    let start = Instant::now();
    let mut spell = Spell::new(start);
    assert!(spell.sight(start).is_new());
    let within = spell.sight(start + Duration::from_secs(20));
    assert!(!within.warn);
    assert!(within.within_grace());
    let passed = spell.sight(start + UNPLACED_GRACE);
    assert!(passed.warn);
    assert!(!passed.within_grace());
    let later = spell.sight(start + UNPLACED_GRACE + Duration::from_secs(1));
    assert!(!later.warn, "once a spell");
    let quiet = start + UNPLACED_GRACE * 3;
    assert!(spell.sight(quiet).is_new(), "a quiet grace ends the spell");
    spell.sight(quiet + Duration::from_secs(20));
    assert!(
        spell.sight(quiet + UNPLACED_GRACE).warn,
        "a new spell warns again"
    );
}

#[test]
fn given_a_partition_that_reads_as_loading_when_it_stays_so_should_refuse_it_for_the_grace() {
    let spells = Mutex::default();
    let start = Instant::now();
    let at = |seconds| start + Duration::from_secs(seconds);
    assert!(sight_loading(&spells, "a", 0, at(0)), "a new spell");
    assert!(sight_loading(&spells, "a", 0, at(20)));
    assert!(sight_loading(&spells, "a", 1, at(20)), "per partition");
    assert!(
        !sight_loading(&spells, "a", 0, at(30)),
        "past the grace, a poll decides"
    );
    assert!(
        !sight_loading(&spells, "a", 0, at(55)),
        "the spell goes on while probes read so"
    );
    assert!(
        sight_loading(&spells, "a", 0, at(55) + UNPLACED_GRACE),
        "a quiet grace ends the spell"
    );
}

/// Records a `poll` of partition 0 of topic `a`.
fn report(
    records: &Mutex<PollRecords>,
    poll: PollKind,
    asked: Instant,
    answered: Option<Duration>,
    now: Instant,
) {
    record_poll(records, "a", 0, poll, asked, answered, now);
}

const MILLI: Duration = Duration::from_millis(1);

#[test]
fn given_a_poll_with_no_answer_in_its_time_when_admitted_again_should_stall_until_a_re_check_answers()
 {
    let records = Mutex::default();
    let start = Instant::now();
    let polls = Admit::Poll(POLL_DEADLINE);
    assert_eq!(admit(&records, "a", 0, start), polls, "never polled");

    let missed = start + POLL_DEADLINE;
    report(&records, PollKind::Read, start, None, missed);
    let stalled = Admit::Stalled { recheck_due: false };
    assert_eq!(admit(&records, "a", 0, missed), stalled);
    assert_eq!(admit(&records, "a", 1, missed), polls, "per partition");
    assert_eq!(admit(&records, "b", 0, missed), polls, "per topic");

    let due = missed + RECHECK_PAUSE;
    assert_eq!(
        admit(&records, "a", 0, due),
        Admit::Stalled { recheck_due: true }
    );
    assert!(claim_recheck(&records, "a", 0, due));
    assert!(!claim_recheck(&records, "a", 0, due), "one at a time");
    assert_eq!(
        admit(&records, "a", 0, due),
        stalled,
        "the others answer 6 while it runs"
    );

    report(&records, PollKind::Recheck, due, Some(MILLI), due + MILLI);
    assert_eq!(
        admit(&records, "a", 0, due + MILLI),
        Admit::Poll(2 * POLL_DEADLINE),
        "an answer ends the stall, and the next page gets twice the time it missed in"
    );
}

#[test]
fn given_a_re_check_with_no_answer_when_the_stall_lasts_should_wait_longer_for_the_next() {
    let records = Mutex::default();
    let start = Instant::now();
    report(&records, PollKind::Read, start, None, start + POLL_DEADLINE);
    let due = start + POLL_DEADLINE + recheck_pause(1);
    assert!(claim_recheck(&records, "a", 0, due));

    let missed = due + POLL_DEADLINE;
    report(&records, PollKind::Recheck, due, None, missed);
    let next = missed + recheck_pause(2);
    assert_eq!(
        admit(&records, "a", 0, next - MILLI),
        Admit::Stalled { recheck_due: false }
    );
    assert_eq!(
        admit(&records, "a", 0, next),
        Admit::Stalled { recheck_due: true }
    );

    assert!(claim_recheck(&records, "a", 0, next));
    report(&records, PollKind::Recheck, next, Some(MILLI), next + MILLI);
    assert_eq!(
        admit(&records, "a", 0, next + MILLI),
        Admit::Poll(2 * POLL_DEADLINE),
        "a re-check that misses leaves the time of the next page alone"
    );
}

#[test]
fn given_misses_in_a_row_when_pausing_should_double_the_pause_up_to_the_cap() {
    let pauses = [1, 2, 3, 4, 5, 6, u32::MAX].map(recheck_pause);
    let seconds = |millis| Duration::from_millis(millis);
    assert_eq!(
        pauses,
        [500, 1000, 2000, 4000, 8000, 8000, 8000].map(seconds),
    );
    assert_eq!(recheck_pause(1), RECHECK_PAUSE);
    assert_eq!(recheck_pause(u32::MAX), MAX_RECHECK_PAUSE);
}

#[test]
fn given_a_poll_that_went_out_before_an_answer_when_it_misses_should_not_stall_the_partition() {
    let records = Mutex::default();
    let old = Instant::now();
    let newer = old + Duration::from_millis(100);
    report(&records, PollKind::Read, newer, Some(MILLI), newer + MILLI);
    report(&records, PollKind::Read, old, None, old + POLL_DEADLINE);
    assert_eq!(
        admit(&records, "a", 0, old + POLL_DEADLINE),
        Admit::Poll(2 * POLL_DEADLINE),
        "a poll that went out later answered, so the partition answers, and the page gets more time"
    );
}

#[test]
fn given_polls_that_miss_together_when_reported_should_count_one_miss() {
    let records = Mutex::default();
    let start = Instant::now();
    let missed = start + POLL_DEADLINE;
    report(&records, PollKind::Read, start, None, missed);
    let later = start + Duration::from_millis(10);
    report(&records, PollKind::Read, later, None, later + POLL_DEADLINE);

    assert_eq!(
        admit(&records, "a", 0, missed + recheck_pause(1)),
        Admit::Stalled { recheck_due: true },
        "the pause after one miss"
    );
    assert!(claim_recheck(&records, "a", 0, missed + recheck_pause(1)));
    let answered = missed + recheck_pause(1) + MILLI;
    report(&records, PollKind::Recheck, answered, Some(MILLI), answered);
    assert_eq!(
        admit(&records, "a", 0, answered),
        Admit::Poll(2 * POLL_DEADLINE),
        "the time of the next page doubled once"
    );
}

#[test]
fn given_a_re_check_that_misses_after_an_older_page_answered_should_leave_the_partition_answering()
{
    let records = Mutex::default();
    let start = Instant::now();
    report(&records, PollKind::Read, start, None, start + POLL_DEADLINE);
    let due = start + POLL_DEADLINE + RECHECK_PAUSE;
    assert!(claim_recheck(&records, "a", 0, due));
    // A slow page from before the stall lands, so Iggy answers.
    let took = due + MILLI - start;
    report(&records, PollKind::Read, start, Some(took), due + MILLI);
    report(&records, PollKind::Recheck, due, None, due + POLL_DEADLINE);
    assert!(
        matches!(admit(&records, "a", 0, due + POLL_DEADLINE), Admit::Poll(_)),
        "the re-check went out before that answer, so its miss is old news"
    );
}

#[test]
fn given_slow_pages_when_they_answer_should_give_the_next_poll_twice_their_time_up_to_the_cap() {
    let records = Mutex::default();
    let mut now = Instant::now();
    let mut answer = |took: Duration| {
        report(&records, PollKind::Read, now, Some(took), now + took);
        now += took;
        admit(&records, "a", 0, now)
    };
    let seconds = Duration::from_secs;
    assert_eq!(answer(seconds(3)), Admit::Poll(seconds(6)));
    assert_eq!(answer(seconds(9)), Admit::Poll(MAX_POLL_ALLOWANCE));
    assert_eq!(answer(MILLI), Admit::Poll(POLL_DEADLINE), "a fast page");
}

#[test]
fn given_slow_pages_when_the_end_is_looked_up_should_leave_the_time_of_the_next_page_alone() {
    let records = Mutex::default();
    let start = Instant::now();
    let took = Duration::from_secs(3);
    let page = start + took;
    report(&records, PollKind::Read, start, Some(took), page);
    let slow = Admit::Poll(2 * took);

    let answered = page + MILLI;
    report(&records, PollKind::End, page, Some(MILLI), answered);
    assert_eq!(admit(&records, "a", 0, answered), slow, "a fast answer");

    let missed = answered + POLL_DEADLINE;
    report(&records, PollKind::End, answered, None, missed);
    let due = missed + recheck_pause(1);
    assert_eq!(
        admit(&records, "a", 0, due),
        Admit::Stalled { recheck_due: true },
        "no answer stalls the partition"
    );
    assert!(claim_recheck(&records, "a", 0, due));
    report(&records, PollKind::Recheck, due, Some(MILLI), due + MILLI);
    assert_eq!(admit(&records, "a", 0, due + MILLI), slow);
}

#[test]
fn given_pages_that_miss_while_iggy_answers_when_re_checked_should_double_their_time_up_to_the_cap()
{
    let records = Mutex::default();
    let mut now = Instant::now();
    let mut allowances = Vec::new();
    for _ in 0..4 {
        let Admit::Poll(allowance) = admit(&records, "a", 0, now) else {
            panic!("the stall ended");
        };
        allowances.push(allowance);
        report(&records, PollKind::Read, now, None, now + allowance);
        now += allowance + recheck_pause(1);
        assert!(claim_recheck(&records, "a", 0, now));
        report(&records, PollKind::Recheck, now, Some(MILLI), now + MILLI);
        now += MILLI;
    }
    let seconds = Duration::from_secs;
    assert_eq!(
        allowances,
        [POLL_DEADLINE, seconds(4), seconds(8), MAX_POLL_ALLOWANCE]
    );
    assert_eq!(
        admit(&records, "a", 0, now),
        Admit::Poll(MAX_POLL_ALLOWANCE)
    );
}

/// A consumer that looks the end of a partition up over and over, as a lag monitor does, gets its
/// answers while a page of another consumer takes too long.
#[test]
fn given_ends_that_are_looked_up_during_slow_pages_when_the_pages_miss_should_double_their_time() {
    let records = Mutex::default();
    let mut now = Instant::now();
    let mut allowances = Vec::new();
    for _ in 0..4 {
        let Admit::Poll(allowance) = admit(&records, "a", 0, now) else {
            panic!("the partition stalls, though Iggy answers");
        };
        allowances.push(allowance);
        let looked_up = now + 2 * MILLI;
        let end = PollKind::End;
        report(&records, end, looked_up, Some(MILLI), looked_up + MILLI);
        // Two pages went out before the lookup and miss together, so they count once.
        for asked in [now, now + MILLI] {
            report(&records, PollKind::Read, asked, None, asked + allowance);
        }
        now += allowance + MILLI;
    }
    let seconds = Duration::from_secs;
    assert_eq!(
        allowances,
        [POLL_DEADLINE, seconds(4), seconds(8), MAX_POLL_ALLOWANCE]
    );
}

#[test]
fn given_a_page_that_missed_when_small_pages_answer_should_keep_its_time_for_a_while() {
    let records = Mutex::default();
    let start = Instant::now();
    let missed = start + POLL_DEADLINE;
    report(&records, PollKind::Read, start, None, missed);
    let small_page = |asked: Instant| {
        report(&records, PollKind::Read, asked, Some(MILLI), asked + MILLI);
        admit(&records, "a", 0, asked + MILLI)
    };
    let raised = Admit::Poll(2 * POLL_DEADLINE);
    assert_eq!(small_page(missed), raised);
    assert_eq!(small_page(missed + MAX_POLL_ALLOWANCE - 2 * MILLI), raised);
    assert_eq!(
        small_page(missed + MAX_POLL_ALLOWANCE),
        Admit::Poll(POLL_DEADLINE),
        "the consumer of the slow page asked for it long ago"
    );
}

/// Each first poll that [`plan_first_polls`] plans for `wanted`, as its count and byte cap.
fn planned(
    wanted: &[Wanted<'_>],
    found: &[(u32, PartitionProbe)],
    bytes_left: usize,
) -> Vec<Option<(u32, u32)>> {
    planned_with(wanted, found, &[], bytes_left)
}

/// [`planned`], with the run of records that record waits read for each partition.
fn planned_with(
    wanted: &[Wanted<'_>],
    found: &[(u32, PartitionProbe)],
    kept: &[Option<&Run>],
    bytes_left: usize,
) -> Vec<Option<(u32, u32)>> {
    let probes = probes(found);
    let positions: Vec<Position> = wanted.iter().map(|want| position(want, &probes)).collect();
    plan_first_polls(wanted, &positions, kept, bytes_left, true)
        .into_iter()
        .map(|poll| poll.map(|poll| (poll.options.count, poll.options.max_bytes)))
        .collect()
}

const MIB: u32 = 1024 * 1024;

#[test]
fn given_partitions_with_records_waiting_when_planning_first_polls_should_spend_the_budget_in_request_order()
 {
    // 100 kB waits in each, at 100 bytes a record.
    let found = [
        (0, probe(1000, 100)),
        (1, probe(1000, 100)),
        (2, probe(1000, 100)),
    ];
    let wanted = [want(0, 0), want(1, 0), want(2, 0)];
    assert_eq!(
        planned(&wanted, &found, 150_000),
        vec![
            Some((1000, MIB)),
            Some((500, MIB)),
            // The two before it spend the budget, and a record is no longer owed.
            None,
        ]
    );
}

#[test]
fn given_partitions_the_probe_cannot_place_when_planning_first_polls_should_poll_each_without_spending_the_budget()
 {
    let found = [
        (0, probe(1000, 0)),
        (1, probe(1000, 100)),
        (2, probe(1000, 100)),
        (3, probe(1000, 100)),
    ];
    // No stats, past the end, caught up, missing, and records waiting.
    let wanted = [
        want(0, 5),
        want(1, 2000),
        want(2, 1000),
        want(5, 0),
        want(3, 0),
    ];
    assert_eq!(
        planned(&wanted, &found, 150_000),
        vec![
            Some((1000, MIB)),
            Some((1000, MIB)),
            None,
            None,
            // The whole budget is still there.
            Some((1000, MIB)),
        ]
    );
}

#[test]
fn given_no_budget_left_when_planning_first_polls_should_still_poll_for_the_record_owed() {
    let found = [(0, probe(1000, 100)), (1, probe(1000, 100))];
    let wanted = [want(0, 0), want(1, 0)];
    assert_eq!(
        planned(&wanted, &found, 0),
        vec![Some((1, ONE_MESSAGE_MAX_BYTES)), None],
        "the first record is owed past every limit, and once polled for, it is not owed again"
    );
}

#[test]
fn given_records_that_a_record_wait_read_when_planning_first_polls_should_poll_none_for_them() {
    let found = [(0, probe(1000, 100)), (1, probe(1000, 100))];
    let wanted = [want(0, 0), want(1, 0)];
    let mailbox = Mailbox::new(usize::MAX, usize::MAX, [((0, 0), 0, usize::MAX)]);
    let payload = vec![7; 100_000];
    mailbox.offer(0, &test_pages::page(0, 0, 0, &[&payload[..]]));
    let runs = mailbox.take();
    let run = &runs[&(0, 0)];
    let left = 150_000 - run.bytes();
    assert_eq!(
        planned_with(&wanted, &found, &[Some(run), None], 150_000),
        vec![
            None,
            Some((u32::try_from(left / 100).expect("a count"), MIB))
        ],
        "the kept records spend their bytes, and the next partition polls for the rest"
    );
}

#[test]
fn given_repeated_sightings_when_counted_should_report_only_the_first_of_each_spell() {
    let spells = Mutex::default();
    let start = Instant::now();
    let at = |seconds| start + Duration::from_secs(seconds);
    assert!(sight_first(&spells, "a", 0, at(0)), "a new spell");
    assert!(!sight_first(&spells, "a", 0, at(1)));
    assert!(sight_first(&spells, "a", 1, at(1)), "per partition");
    assert!(!sight_first(&spells, "a", 0, at(20)));
    assert!(
        sight_first(&spells, "a", 0, at(20) + UNPLACED_GRACE),
        "a quiet grace ends the spell"
    );
}

#[test]
fn given_an_offset_past_the_end_when_it_stays_so_should_answer_6_for_the_grace_then_1() {
    let unplaced = Mutex::default();
    let start = Instant::now();
    let code = |seconds, offset| {
        past_end(
            &unplaced,
            "a",
            0,
            offset,
            42,
            false,
            start + Duration::from_secs(seconds),
        )
    };
    assert_eq!(
        code(0, 50),
        ERROR_NOT_LEADER_OR_FOLLOWER,
        "maybe a node that lags"
    );
    assert_eq!(code(20, 50), ERROR_NOT_LEADER_OR_FOLLOWER);
    assert_eq!(
        code(30, 50),
        ERROR_OFFSET_OUT_OF_RANGE,
        "still past the end after the grace"
    );
    assert_eq!(
        code(31, 60),
        ERROR_NOT_LEADER_OR_FOLLOWER,
        "another offset starts over"
    );
}

#[test]
fn given_no_offset_past_0_when_an_offset_stays_past_it_should_never_answer_1() {
    let unplaced = Mutex::default();
    let start = Instant::now();
    for seconds in [0, 20, 40, 60, 80] {
        let now = start + Duration::from_secs(seconds);
        for high_watermark in [0, 1] {
            assert_eq!(
                past_end(&unplaced, "a", 0, 50, high_watermark, false, now),
                ERROR_NOT_LEADER_OR_FOLLOWER,
                "end {high_watermark} at {seconds} s: a load, a fence or a stats miss reads so"
            );
        }
    }
}

#[test]
fn given_two_connections_when_one_waits_out_its_grace_should_leave_the_other_its_own() {
    let (first, second) = (Mutex::default(), Mutex::default());
    let start = Instant::now();
    let late = start + UNPLACED_GRACE;
    past_end(&first, "a", 0, 50, 42, false, start);
    past_end(
        &first,
        "a",
        0,
        50,
        42,
        false,
        start + Duration::from_secs(20),
    );
    assert_eq!(
        past_end(&first, "a", 0, 50, 42, false, late),
        ERROR_OFFSET_OUT_OF_RANGE
    );
    assert_eq!(
        past_end(&second, "a", 0, 50, 42, false, late),
        ERROR_NOT_LEADER_OR_FOLLOWER,
        "its grace starts at its own first sighting"
    );
}

#[test]
fn given_an_offset_past_the_end_of_a_shadow_should_answer_6_past_the_grace() {
    let unplaced = Mutex::default();
    let start = Instant::now();
    for seconds in (0..=300).step_by(20) {
        let now = start + Duration::from_secs(seconds);
        assert_eq!(
            past_end(&unplaced, "dc-a.orders", 0, 50, 42, true, now),
            ERROR_NOT_LEADER_OR_FOLLOWER,
            "the group committed 50 in dc-a, and the shadow reaches it later"
        );
    }
    let codes: Vec<i16> = [0, 20, 30]
        .map(|seconds| {
            let now = start + Duration::from_secs(seconds);
            past_end(&unplaced, "orders", 0, 50, 42, false, now)
        })
        .into();
    assert_eq!(
        codes.last(),
        Some(&ERROR_OFFSET_OUT_OF_RANGE),
        "a topic of this datacenter"
    );
}

#[test]
fn given_a_read_in_range_or_another_cause_when_a_spell_runs_should_start_the_grace_over() {
    let unplaced = Mutex::default();
    let start = Instant::now();
    let late = start + UNPLACED_GRACE;
    past_end(&unplaced, "a", 0, 50, 42, false, start);
    forget_unplaced(&unplaced, "a", 0);
    assert_eq!(
        past_end(&unplaced, "a", 0, 50, 42, false, late),
        ERROR_NOT_LEADER_OR_FOLLOWER,
        "a read in range ended the spell"
    );

    let not_ready = late + Duration::from_secs(1);
    let sighting = sight_unplaced(&unplaced, "a", 0, 50, Cause::NotReady, not_ready);
    assert!(sighting.is_new(), "another cause starts a new spell");
    assert_eq!(
        past_end(&unplaced, "a", 0, 50, 42, false, late + UNPLACED_GRACE),
        ERROR_NOT_LEADER_OR_FOLLOWER,
        "and so does the past end that follows it"
    );
}

#[test]
fn given_a_partition_map_when_removing_should_drop_a_topic_left_empty() {
    let mut map = PartitionMap::default();
    assert_eq!(map.remove("a", 0), None::<bool>, "nothing to remove");
    map.insert("a", 0, true, |_| true);
    map.insert("a", 1, true, |_| true);
    assert_eq!(map.remove("a", 0), Some(true));
    assert_eq!(map.remove("a", 0), None);
    assert_eq!(map.remove("a", 1), Some(true));
    assert!(map.by_topic.is_empty(), "an empty topic goes too");
    assert_eq!(map.len, 0);
}

#[test]
fn given_a_spent_budget_when_no_record_is_owed_should_skip_the_poll() {
    assert!(!worth_polling(false, 0, 0), "nothing fits, nothing owed");
    assert!(
        !worth_polling(false, 99, 100),
        "a message of the average size does not fit"
    );
    assert!(worth_polling(false, 100, 100));
    assert!(
        worth_polling(false, 1, 0),
        "no message kept to measure reads as one byte each"
    );
    assert!(
        worth_polling(true, 0, 100),
        "a record is owed past every limit"
    );
}

#[test]
fn given_bridge_errors_when_mapped_should_send_only_codes_the_consumer_knows() {
    let table = [
        (BridgeError::Timeout, ERROR_NOT_LEADER_OR_FOLLOWER),
        (
            BridgeError::Iggy(IggyError::TransientNotCommitted),
            ERROR_NOT_LEADER_OR_FOLLOWER,
        ),
        (
            BridgeError::Iggy(IggyError::HistoryUnavailable),
            ERROR_NOT_LEADER_OR_FOLLOWER,
        ),
        (
            BridgeError::Iggy(IggyError::Disconnected),
            ERROR_NOT_LEADER_OR_FOLLOWER,
        ),
        (
            BridgeError::Iggy(IggyError::Unauthenticated),
            ERROR_NOT_LEADER_OR_FOLLOWER,
        ),
        (
            BridgeError::Iggy(IggyError::Unauthorized),
            ERROR_TOPIC_AUTHORIZATION_FAILED,
        ),
        (
            BridgeError::Iggy(IggyError::TopicNameNotFound(
                "orders".to_string(),
                "kafka".to_string(),
            )),
            ERROR_UNKNOWN_TOPIC_OR_PARTITION,
        ),
        (
            BridgeError::PartitionOutOfRange {
                topic: "orders".to_string(),
                partition: 5,
                partitions_count: 1,
            },
            ERROR_UNKNOWN_TOPIC_OR_PARTITION,
        ),
        (
            BridgeError::InvalidKafkaTopicName {
                kafka_topic: "bad name".to_string(),
                reason: "space".to_string(),
            },
            ERROR_UNKNOWN_TOPIC_OR_PARTITION,
        ),
        (
            BridgeError::Iggy(IggyError::InvalidCredentials),
            ERROR_UNKNOWN_SERVER_ERROR,
        ),
        (
            BridgeError::PartitionCountMismatch {
                topic: "orders".to_string(),
                existing: 1,
                requested: 2,
            },
            ERROR_UNKNOWN_SERVER_ERROR,
        ),
    ];
    for (error, expected) in table {
        let code = fetch_code(&error);
        assert_eq!(code, expected, "{error}");
        assert!(
            CONSUMER_CODES.contains(&code),
            "{code} makes the Java consumer throw"
        );
    }
}

#[test]
fn given_session_fields_when_checked_should_accept_only_a_full_request() {
    let with = |session_id, session_epoch| {
        request(&[])
            .with_session_id(session_id)
            .with_session_epoch(session_epoch)
    };
    assert!(is_full(6, &with(7, 3)), "no sessions before v7");
    assert!(is_full(7, &with(0, INITIAL_EPOCH)));
    assert!(is_full(12, &with(0, FINAL_EPOCH)));
    assert!(
        is_full(12, &with(5, INITIAL_EPOCH)),
        "closes session 5 and asks for a new one"
    );
    assert!(!is_full(7, &with(5, 1)));
    assert!(!is_full(12, &with(5, 9)));
    assert!(!is_full(12, &with(0, -2)));
}

#[test]
fn given_a_record_past_every_limit_when_owed_should_still_return_it() {
    let messages = [stored(0, &[b'a'; 1024]), stored(1, &[b'b'; 1024])];

    let owed = encode_records(&messages, 0, 10, true).unwrap();
    assert_eq!(offsets(owed), vec![0], "exactly the first record");

    let not_owed = encode_records(&messages, 0, 10, false).unwrap();
    assert!(not_owed.is_empty(), "no records rather than a cut batch");
}

#[test]
fn given_a_budget_when_encoding_should_stop_before_passing_it() {
    let messages: Vec<IggyMessage> = (0..10).map(|offset| stored(offset, &[b'v'; 100])).collect();

    let batch = encode_records(&messages, 0, 500, false).unwrap();
    assert!(batch.len() <= 500, "{} bytes", batch.len());
    let served = offsets(batch);
    assert!(!served.is_empty() && served.len() < 10);
    assert_eq!(served, (0..).take(served.len()).collect::<Vec<i64>>());
}

#[test]
fn given_messages_below_the_fetch_offset_when_encoding_should_skip_them() {
    let messages = [stored(3, b"a"), stored(4, b"b"), stored(5, b"c")];
    let batch = encode_records(&messages, 4, usize::MAX, false).unwrap();
    assert_eq!(offsets(batch), vec![4, 5]);
}

#[test]
fn given_an_unmappable_message_when_it_comes_first_should_fail_the_partition() {
    let messages = [unmappable(0), stored(1, b"b")];
    assert!(matches!(
        encode_records(&messages, 0, usize::MAX, true),
        Err(RecordCodecError::MappingVersion(_))
    ));
}

#[test]
fn given_an_unmappable_message_after_others_should_serve_the_ones_before_it() {
    let messages = [
        stored(0, b"a"),
        stored(1, b"b"),
        unmappable(2),
        stored(3, b"d"),
    ];
    let batch = encode_records(&messages, 0, usize::MAX, true).unwrap();
    assert_eq!(
        offsets(batch),
        vec![0, 1],
        "the next Fetch starts at the bad one"
    );
}

#[test]
fn given_a_partition_named_twice_when_answered_should_answer_it_once() {
    let request = request(&[("a", &[0, 1]), ("b", &[0]), ("a", &[1, 2])]);
    let (wanted, _) = wanted(&request);
    let named: Vec<(&str, i32)> = wanted
        .iter()
        .map(|want| (want.topic, want.partition))
        .collect();
    assert_eq!(named, vec![("a", 0), ("a", 1), ("b", 0), ("a", 2)]);

    let answers = wanted
        .iter()
        .map(|want| served(want.partition, 0, Bytes::new()))
        .collect();
    let responses = group(&request, &wanted, answers);
    let grouped: Vec<(&str, Vec<i32>)> = responses
        .iter()
        .map(|topic| {
            (
                topic.topic.as_str(),
                topic.partitions.iter().map(|p| p.partition_index).collect(),
            )
        })
        .collect();
    assert_eq!(
        grouped,
        vec![("a", vec![0, 1]), ("b", vec![0]), ("a", vec![2])],
        "under their own request entries"
    );
}

#[test]
fn given_repeated_topics_when_listed_should_probe_each_once_and_skip_negative_indexes() {
    let request = request(&[("a", &[2, -1, 0]), ("b", &[-1]), ("c", &[1]), ("a", &[1])]);
    let (wanted, topics) = wanted(&request);
    assert_eq!(topics, vec!["a", "c"], "b has no index to probe");
    let at = |topic, index| Ok(ProbeAt { topic, index });
    let negative = Err(ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(
        wanted.iter().map(|want| want.probe_at).collect::<Vec<_>>(),
        vec![at(0, 2), negative, at(0, 0), negative, at(1, 1), at(0, 1)]
    );
}

#[test]
fn given_a_name_kafka_refuses_when_listed_should_answer_3_without_a_probe() {
    let request = request(&[("bad name", &[0]), ("a", &[0])]);
    let (wanted, topics) = wanted(&request);
    assert_eq!(topics, vec!["a"]);
    assert_eq!(wanted[0].probe_at, Err(ERROR_UNKNOWN_TOPIC_OR_PARTITION));
    assert_eq!(wanted[1].probe_at, Ok(ProbeAt { topic: 0, index: 0 }));
}

#[test]
fn given_a_served_partition_when_built_should_report_no_transactions() {
    let answer = served(3, 42, Bytes::new());
    assert_eq!(answer.error_code, ERROR_NONE);
    assert_eq!(answer.high_watermark, 42);
    assert_eq!(answer.last_stable_offset, 42);
    assert_eq!(answer.log_start_offset, UNKNOWN_OFFSET);
    assert_eq!(answer.aborted_transactions, None);

    let refused = refused(3, ERROR_UNKNOWN_TOPIC_OR_PARTITION);
    assert_eq!(refused.high_watermark, UNKNOWN_OFFSET);
    assert_eq!(refused.last_stable_offset, UNKNOWN_OFFSET);
}

#[test]
fn given_a_minus_one_when_asked_again_should_hold_the_partition_until_the_wait_ends() {
    let stuck = Mutex::default();
    let now = Instant::now();
    let wait = Duration::from_millis(500);
    let until = now + wait;
    assert!(hold(&stuck, "a", 0, 7, now, wait), "a new stop");
    assert!(held(&stuck, "a", 0, 7, now));
    assert!(!held(&stuck, "a", 0, 7, until), "the hold ended");
    assert!(!held(&stuck, "a", 0, 8, now), "another offset");
    assert!(!held(&stuck, "a", 1, 7, now), "another partition");
    assert!(!held(&stuck, "b", 0, 7, now), "another topic");
    assert!(!hold(&stuck, "a", 0, 7, now, wait), "the same stop");
    assert!(
        hold(&stuck, "a", 0, 9, now, wait),
        "moved on, then stopped again"
    );
}

#[test]
fn given_a_full_partition_map_when_a_new_key_comes_should_sweep_out_the_dead_entries() {
    let mut map = PartitionMap::default();
    for partition in 0..MIN_SWEEP - 1 {
        let partition = u32::try_from(partition).unwrap();
        assert_eq!(map.insert("dead", partition, false, |_| false), None);
    }
    assert_eq!(map.len, MIN_SWEEP - 1, "no sweep below MIN_SWEEP");
    map.insert("live", 0, true, |&live| live);

    assert_eq!(
        map.insert("live", 0, true, |&live| live),
        Some(true),
        "a replaced entry sweeps nothing"
    );
    assert_eq!(map.len, MIN_SWEEP);

    map.insert("new", 0, true, |&live| live);
    assert_eq!(map.get("dead", 0), None, "swept");
    assert!(
        !map.by_topic.contains_key("dead"),
        "an empty topic goes too"
    );
    assert_eq!(map.get("live", 0), Some(&true));
    assert_eq!(map.get("new", 0), Some(&true));
    assert_eq!(map.len, 2);
    assert_eq!(map.sweep_at, MIN_SWEEP);
}

#[test]
fn given_many_stuck_partitions_when_they_sweep_should_forget_only_stops_past_the_longest_wait() {
    let stuck = Mutex::default();
    let start = Instant::now();
    let wait = Duration::from_millis(500);
    for partition in 0..MIN_SWEEP - 1 {
        let partition = u32::try_from(partition).unwrap();
        hold(&stuck, "gone", partition, 7, start, wait);
    }
    hold(&stuck, "retried", 0, 7, start + MAX_WAIT, wait);

    // "gone" ended its hold more than MAX_WAIT ago, "retried" one second ago.
    let now = start + MAX_WAIT + wait + Duration::from_secs(1);
    assert!(hold(&stuck, "new", 0, 7, now, wait), "a new stop sweeps");
    assert!(
        !hold(&stuck, "retried", 0, 7, now, wait),
        "a retried stop keeps its first warn"
    );
    assert!(
        hold(&stuck, "gone", 0, 7, now, wait),
        "a forgotten stop warns again"
    );
}

#[test]
fn given_a_6_or_a_minus_one_in_hand_when_the_request_allows_a_wait_should_wait_it_out() {
    let request = request(&[]).with_max_wait_ms(500).with_min_bytes(1);
    for code in [ERROR_NOT_LEADER_OR_FOLLOWER, ERROR_UNKNOWN_SERVER_ERROR] {
        let stuck = refused(0, code);
        assert!(waits(&request, std::slice::from_ref(&stuck)), "{code}");
        assert!(
            waits(&request, &[stuck.clone(), served(1, 5, Bytes::new())]),
            "{code}"
        );
        assert!(
            !waits(
                &request,
                &[stuck, served(1, 5, Bytes::from_static(b"batch"))]
            ),
            "records in hand"
        );
    }

    let wanted = [want(0, 10), want(1, 5)];
    let probes = |second| probes(&[(0, probe(20, 100)), (1, probe(second, 100))]);
    let held = [true, false];
    assert!(
        !ready(&wanted, &held, &probes(5), 1024, 1),
        "a held partition ends no wait"
    );
    assert!(ready(&wanted, &held, &probes(6), 1024, 1));
}

#[test]
fn given_records_below_min_bytes_when_the_request_allows_a_wait_should_wait() {
    let request = request(&[]).with_max_wait_ms(500).with_min_bytes(100);
    let small = served(0, 5, Bytes::from_static(b"batch"));
    assert!(waits(&request, std::slice::from_ref(&small)));
    let enough = served(0, 5, Bytes::from(vec![0; 100]));
    assert!(!waits(&request, &[small, enough]), "min_bytes reached");
    assert!(
        !waits(
            &request,
            &[
                served(0, 5, Bytes::new()),
                refused(1, ERROR_UNKNOWN_TOPIC_OR_PARTITION)
            ]
        ),
        "an error in hand"
    );
}

#[test]
fn given_nothing_found_when_the_request_allows_a_wait_should_wait() {
    let empty = [served(0, 5, Bytes::new())];
    let request = request(&[]).with_max_wait_ms(500).with_min_bytes(1);
    assert!(waits(&request, &empty));
    assert!(
        !waits(&request.clone().with_max_wait_ms(0), &empty),
        "no wait asked for"
    );
    assert!(
        !waits(&request.clone().with_min_bytes(0), &empty),
        "zero bytes are already there"
    );
    assert!(!waits(&request, &[]), "no partition to wait on");
    assert!(
        !waits(&request, &[served(0, 5, Bytes::from_static(b"batch"))]),
        "records in hand"
    );
    assert!(
        !waits(&request, &[refused(0, ERROR_UNKNOWN_TOPIC_OR_PARTITION)]),
        "an error in hand"
    );
}

#[test]
fn given_new_messages_when_estimated_should_count_at_most_the_budget() {
    assert_eq!(bytes_waiting(8, probe(10, 100), 1024), 200);
    assert_eq!(
        bytes_waiting(0, probe(10, 100), 500),
        500,
        "capped at the budget"
    );
    assert_eq!(
        bytes_waiting(0, probe(10, 0), 500),
        0,
        "nothing retained to count"
    );
}

#[test]
fn given_new_probes_when_waiting_should_stop_on_enough_bytes_or_a_failure() {
    let wanted = [want(0, 10)];
    let frame = 8 * 1024 * 1024;
    let at = |high_watermark| probes(&[(0, probe(high_watermark, 100))]);

    assert!(
        !ready(&wanted, &[false], &at(10), frame, 1),
        "still caught up"
    );
    assert!(
        ready(&wanted, &[false], &at(11), frame, 1),
        "one new message"
    );
    assert!(
        !ready(&wanted, &[false], &at(11), frame, 1000),
        "short of min_bytes"
    );
    assert!(
        ready(
            &wanted,
            &[false],
            &vec![Err(ERROR_NOT_LEADER_OR_FOLLOWER)],
            frame,
            1
        ),
        "a failed probe"
    );
    assert!(
        ready(&wanted, &[false], &probes(&[]), frame, 1),
        "the partition is gone"
    );
}

#[test]
fn given_many_topics_when_waiting_should_probe_each_within_a_few_rounds() {
    let mut seen = HashSet::new();
    for turn in 0..3 {
        let topics: Vec<usize> = round(turn, 250).collect();
        assert_eq!(topics.len(), MAX_ROUND_TOPICS);
        seen.extend(topics);
    }
    assert_eq!(seen.len(), 250, "three rounds cover 250 topics");

    let mut few: Vec<usize> = round(7, 3).collect();
    few.sort_unstable();
    assert_eq!(few, vec![0, 1, 2], "each round covers a short list");
    assert_eq!(round(0, 0).count(), 0);
}

#[test]
fn given_an_empty_poll_when_the_commit_ends_before_the_offset_should_read_as_caught_up() {
    let lags = probe(40, 10);
    assert!(caught_up(42, 41, lags));
    assert!(!caught_up(42, 40, lags), "a message may still wait");
    assert!(!caught_up(42, 42, lags), "past the end");
}

#[test]
fn given_an_empty_poll_of_an_empty_partition_when_the_probe_agrees_should_read_as_caught_up() {
    let (empty, one) = (probe(0, 0), probe(1, 10));
    assert!(caught_up(0, 0, empty));
    assert!(caught_up(1, 0, one));
    assert!(
        !caught_up(0, 0, one),
        "the read of the record at 0 failed, or it expired"
    );
    assert!(
        !caught_up(1, 0, empty),
        "past the end, or the only record expired"
    );
    assert!(!caught_up(2, 0, probe(2, 10)), "the commit cannot end at 0");
    let loading = |high_watermark| PartitionProbe {
        messages_count: 50,
        ..probe(high_watermark, 10)
    };
    assert!(!caught_up(0, 0, loading(0)), "the end is not known yet");
    assert!(!caught_up(1, 0, loading(1)), "the end is not known yet");
}

#[test]
fn given_a_short_wait_when_a_minus_one_holds_should_hold_one_probe_interval_at_least() {
    let now = Instant::now();
    assert_eq!(hold_until(now, Duration::ZERO), now + PROBE_INTERVAL);
    assert_eq!(
        hold_until(now, Duration::from_millis(500)),
        now + Duration::from_millis(500)
    );
}

#[test]
fn given_max_wait_when_converted_should_stay_between_zero_and_the_cap() {
    assert_eq!(wait_time(500), Duration::from_millis(500));
    assert_eq!(wait_time(-1), Duration::ZERO);
    assert_eq!(
        wait_time(i32::MAX),
        Duration::from_secs(18),
        "time left to read before the request deadline"
    );
}

#[test]
fn given_a_page_of_another_partition_history_should_tell_it_from_the_probe() {
    let probe = PartitionProbe {
        incarnation: 7,
        ..probe(5, 10)
    };
    assert!(other_history(8, probe), "the topic was made again");
    assert!(!other_history(7, probe));
    assert!(!other_history(0, probe), "a page with no history");
    let unknown = PartitionProbe {
        incarnation: 0,
        ..probe
    };
    assert!(!other_history(8, unknown), "a probe with no history");
}

/// The runs of a mailbox that reads partition 0 of the first topic from `offset`, after each of
/// `pages` was offered to it.
fn runs_of(offset: u64, pages: &[WaitPage]) -> Runs {
    let most = usize::try_from(MAX_POLL_COUNT).expect("a count");
    let mailbox = Mailbox::new(usize::MAX, most, [((0, 0), offset, usize::MAX)]);
    for page in pages {
        mailbox.offer(0, page);
    }
    mailbox.take()
}

/// The records of the kept `run` with `budget` bytes and `probe`.
fn kept_records(run: &Run, budget: usize, probe: PartitionProbe) -> PolledMessages {
    let outcome = kept_outcome(run, budget, probe).map(|outcome| outcome.page);
    let Some(Page::Polled(Ok(records))) = outcome else {
        panic!("the run decodes");
    };
    records
}

/// The offsets of the messages of `records`.
fn polled_offsets(records: &PolledMessages) -> Vec<u64> {
    records
        .messages
        .iter()
        .map(|message| message.header.offset)
        .collect()
}

/// A probe of partition 0 in history 1, with records up to `high_watermark`.
const fn probe_in_history(high_watermark: u64) -> PartitionProbe {
    PartitionProbe {
        incarnation: 1,
        ..probe(high_watermark, 10)
    }
}

#[test]
fn given_a_run_of_two_pages_when_kept_should_serve_their_records_in_order_up_to_the_budget() {
    let runs = runs_of(
        5,
        &[
            test_pages::page(0, 1, 5, &[b"a", b"b"]),
            test_pages::page(0, 1, 7, &[b"c"]),
        ],
    );
    let run = &runs[&(0, 0)];
    let records = kept_records(run, usize::MAX, probe_in_history(8));
    assert_eq!(polled_offsets(&records), vec![5, 6, 7]);
    assert_eq!(records.count, 3);
    assert_eq!(
        polled_offsets(&kept_records(run, 1, probe_in_history(8))),
        vec![5],
        "at least one record, as a poll returns"
    );
}

#[test]
fn given_a_probe_past_a_kept_run_when_read_should_poll_on_for_the_records_past_it() {
    let runs = runs_of(5, &[test_pages::page(0, 1, 5, &[b"a"])]);
    let newer = probe_in_history(9);
    let mut polled = Polled::new(5, newer.high_watermark);
    polled.add(kept_records(&runs[&(0, 0)], usize::MAX, newer));
    assert!(!polled.done, "records 6 to 8 wait past the run");
    assert_eq!(next_page(&polled, 1024 * 1024, 10), Some(3));

    let mut caught_up = Polled::new(5, 6);
    caught_up.add(kept_records(
        &runs[&(0, 0)],
        usize::MAX,
        probe_in_history(6),
    ));
    assert!(caught_up.done, "the probe shows no more");
}

#[test]
fn given_a_run_of_another_history_than_the_probe_should_leave_the_partition_to_a_poll() {
    let runs = runs_of(5, &[test_pages::page(0, 1, 5, &[b"a"])]);
    let behind = |offset, incarnation| Position::Behind {
        at: FIRST,
        offset,
        probe: PartitionProbe {
            incarnation,
            ..probe_in_history(9)
        },
    };
    assert!(kept_run(&behind(5, 1), &runs).is_some());
    assert!(
        kept_run(&behind(5, 2), &runs).is_none(),
        "the topic was made again"
    );
    assert!(
        kept_run(&behind(6, 1), &runs).is_none(),
        "no run from that offset"
    );
}

/// Starts a record watch of `topic` that does nothing, and hands it to the test.
async fn watch_of(board: &ProbeBoard, topic: &str) -> TopicWatch {
    let (handed, watch) = tokio::sync::oneshot::channel();
    let started = board.watch(topic, move |watch| {
        Some(async move {
            assert!(handed.send(watch).is_ok(), "watch receiver dropped");
        })
    });
    assert!(started);
    watch.await.expect("the watch starts")
}

/// A gateway whose bridge never dialed. The test plays Iggy and the record watch.
fn offline_gateway() -> (Arc<IggyBridge>, GatewayState) {
    let bridge = Arc::new(IggyBridge::offline());
    let state = GatewayState::new(
        Some(Arc::clone(&bridge)),
        8 * 1024 * 1024,
        0,
        GroupCoordinator::new(GroupCoordinatorConfig::default(), CancellationToken::new()),
    );
    (bridge, state)
}

/// Starts a probe of topic `a` that takes `takes` and then shows `found`, for another Fetch.
async fn hold_probe(board: &ProbeBoard, takes: Duration, found: (u32, PartitionProbe)) {
    hold_probe_of(board, "a", takes, found).await;
}

/// [`hold_probe`] for `topic`.
async fn hold_probe_of(
    board: &ProbeBoard,
    topic: &str,
    takes: Duration,
    found: (u32, PartitionProbe),
) {
    let load = move || async move {
        sleep(takes).await;
        Ok(Arc::new(std::iter::once(found).collect()))
    };
    let now = Instant::now();
    let probe = board.probe(topic, now, now + Duration::from_millis(1), load);
    assert!(probe.await.is_none(), "the probe still runs");
}

/// Reads partition 0 of topic `a` from offset 5, once `min_bytes` wait there.
fn reads_from_5(min_bytes: i32) -> FetchRequest {
    let mut request = request(&[("a", &[0])])
        .with_max_wait_ms(5_000)
        .with_min_bytes(min_bytes)
        .with_max_bytes(1024 * 1024);
    let partition = &mut request.topics[0].partitions[0];
    partition.fetch_offset = 5;
    partition.partition_max_bytes = 1024 * 1024;
    request
}

/// The record watch reads the record at offset 5 of partition 0, and wakes the Fetches.
fn see_record_5(watch: &TopicWatch) {
    watch.deliver(&[test_pages::page(0, 0, 5, &[b"a record"])]);
    let _: Vec<u32> = watch.observe(&[SeenEnd {
        partition: 0,
        end: 6,
        incarnation: 0,
        record_size: 10,
    }]);
}

#[tokio::test(start_paused = true)]
async fn given_a_slow_probe_when_a_watch_sees_a_record_should_end_the_wait_at_once() {
    let (bridge, state) = offline_gateway();
    let watch = watch_of(&state.probe_board, "a").await;
    let (connection, request) = (ConnectionState::default(), reads_from_5(1));
    let started = Instant::now();
    let give_up_at = started + REQUEST_DEADLINE;
    let fetch = Fetch::new(&bridge, &state, &connection, &request, give_up_at);
    let at_end = (0, probe(5, 10));
    let wait = fetch.wait(
        (probes(&[at_end]), Writes::new()),
        &[false],
        request.min_bytes,
        started,
        started + fetch.max_wait,
    );
    let record = async {
        sleep(PROBE_INTERVAL / 2).await;
        hold_probe(&state.probe_board, Duration::from_secs(10), at_end).await;
        // The first round waits for that probe by then.
        sleep(PROBE_INTERVAL).await;
        see_record_5(&watch);
    };
    let ((probes, watched), ()) = tokio::join!(wait, record);
    let took = started.elapsed();
    assert!(
        took < 2 * PROBE_INTERVAL,
        "the record waited for the probe: {took:?}"
    );
    assert!(
        watched.runs.contains_key(&(0, 0)),
        "the record that the watch read"
    );
    assert!(
        matches!(position(&fetch.wanted[0], &probes), Position::Behind { .. }),
        "the end that the watch saw"
    );
}

/// A gateway with many topics forgets the ones that nothing uses, and a write to such a topic
/// leaves no trace.
#[tokio::test(start_paused = true)]
async fn given_a_write_between_the_first_read_and_the_wait_of_a_busy_gateway_should_probe_at_once()
{
    let (bridge, state) = offline_gateway();
    let board = &state.probe_board;
    let (connection, request) = (ConnectionState::default(), reads_from_5(1));
    let started = Instant::now();
    let give_up_at = started + REQUEST_DEADLINE;
    let fetch = Fetch::new(&bridge, &state, &connection, &request, give_up_at);
    let writes = fetch.writes(&fetch.on_board(started));
    // Each name that is new to the board makes it sweep once it holds many.
    for topic in 0..2_000 {
        drop(board.writes(&format!("other-{topic}")));
    }
    board.wrote("a");
    let takes = PROBE_INTERVAL / 10;
    hold_probe(board, takes, (0, probe(6, 10))).await;
    let wait_until = started + fetch.max_wait;
    let in_hand = (probes(&[(0, probe(5, 10))]), writes);
    let (probes, _) = fetch.wait(in_hand, &[false], 1, started, wait_until).await;
    let took = started.elapsed();
    assert!(
        took < PROBE_INTERVAL,
        "the write waited for a probe round: {took:?}"
    );
    assert!(matches!(
        position(&fetch.wanted[0], &probes),
        Position::Behind { .. }
    ));
}

#[tokio::test]
async fn given_more_new_topics_than_get_a_probe_should_follow_the_writes_to_no_other() {
    let (bridge, state) = offline_gateway();
    let board = &state.probe_board;
    let (without_probe, on_board) = (MAX_ROUND_TOPICS, MAX_ROUND_TOPICS + 1);
    let name = |topic: usize| format!("topic-{topic}");
    let topics = (0..=on_board).map(|topic| {
        FetchTopic::default()
            .with_topic(TopicName(StrBytes::from_string(name(topic))))
            .with_partitions(vec![FetchPartition::default()])
    });
    let request = FetchRequest::default().with_topics(topics.collect());
    let started = Instant::now();
    let known = name(on_board);
    let by_another_fetch = board.probe(
        &known,
        started,
        started + Duration::from_secs(1),
        || async { Ok(Arc::new(TopicProbe::default())) },
    );
    assert!(by_another_fetch.await.is_some());

    let connection = ConnectionState::default();
    let give_up_at = started + REQUEST_DEADLINE;
    let fetch = Fetch::new(&bridge, &state, &connection, &request, give_up_at);
    let writes = fetch.writes(&fetch.on_board(started));
    assert_eq!(writes.len(), MAX_ROUND_TOPICS + 1);
    assert!(writes.contains_key(&on_board));
    assert!(
        !writes.contains_key(&without_probe),
        "it answers 6, so it does not wait"
    );
}

#[test]
fn given_a_topic_that_is_due_when_it_is_made_again_should_get_one_probe_first_from_the_later_time()
{
    let now = Instant::now();
    let later = now + PROBE_INTERVAL;
    let mut due = VecDeque::from([(2, now), (0, later), (1, now)]);
    for _ in 0..2 {
        put_first(&mut due, 0, now);
        put_first(&mut due, 1, later);
    }
    assert_eq!(due, VecDeque::from([(1, later), (0, later), (2, now)]));
}

/// A round probes topic `slow` first, and that probe outlasts the wait. Meanwhile topic `a` gets
/// deleted and created again, with a record. Another Fetch probes it before the record watch sees
/// that, or after.
#[tokio::test(start_paused = true)]
async fn given_a_topic_made_again_when_the_probe_of_another_is_slow_should_end_the_wait_at_once() {
    let in_history = |incarnation, probe| PartitionProbe {
        incarnation,
        ..probe
    };
    let (empty, with_a_record) = (in_history(1, probe(0, 0)), in_history(2, probe(1, 10)));
    let takes = PROBE_INTERVAL / 10;
    let mut request = request(&[("slow", &[0]), ("a", &[0])])
        .with_max_wait_ms(5_000)
        .with_min_bytes(1)
        .with_max_bytes(1024 * 1024);
    for topic in &mut request.topics {
        topic.partitions[0].partition_max_bytes = 1024 * 1024;
    }
    for probed_before in [true, false] {
        let (bridge, state) = offline_gateway();
        let board = &state.probe_board;
        let watch = watch_of(board, "a").await;
        hold_probe_of(board, "slow", Duration::from_mins(1), (0, empty)).await;
        let connection = ConnectionState::default();
        let started = Instant::now();
        let give_up_at = started + REQUEST_DEADLINE;
        let fetch = Fetch::new(&bridge, &state, &connection, &request, give_up_at);
        let in_hand = [probes(&[(0, empty)]), probes(&[(0, empty)])].concat();
        let wait = fetch.wait(
            (in_hand, Writes::new()),
            &[false, false],
            request.min_bytes,
            started,
            started + fetch.max_wait,
        );
        let made_again = async {
            // The first round waits for the slow probe by then.
            sleep(2 * PROBE_INTERVAL).await;
            if probed_before {
                hold_probe(board, takes, (0, with_a_record)).await;
                sleep(takes).await;
            }
            let _: Vec<u32> = watch.observe(&[SeenEnd {
                partition: 0,
                end: 1,
                incarnation: 2,
                record_size: 10,
            }]);
            if !probed_before {
                hold_probe(board, takes, (0, with_a_record)).await;
            }
        };
        let ((probes, _), ()) = tokio::join!(wait, made_again);
        let took = started.elapsed();
        assert!(
            took < 3 * PROBE_INTERVAL,
            "the record waited for the slow probe: {took:?}, probed before: {probed_before}"
        );
        assert!(
            matches!(position(&fetch.wanted[1], &probes), Position::Behind { .. }),
            "the record of the new topic, probed before: {probed_before}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_record_below_min_bytes_when_it_cuts_a_probe_short_should_go_on_with_the_probe() {
    let (bridge, state) = offline_gateway();
    let watch = watch_of(&state.probe_board, "a").await;
    let (connection, request) = (ConnectionState::default(), reads_from_5(1000));
    let started = Instant::now();
    let give_up_at = started + REQUEST_DEADLINE;
    let fetch = Fetch::new(&bridge, &state, &connection, &request, give_up_at);
    let wait = fetch.wait(
        (probes(&[(0, probe(5, 10))]), Writes::new()),
        &[false],
        request.min_bytes,
        started,
        started + fetch.max_wait,
    );
    let takes = Duration::from_secs(2);
    let record = async {
        sleep(PROBE_INTERVAL / 2).await;
        hold_probe(&state.probe_board, takes, (0, probe(105, 10))).await;
        sleep(PROBE_INTERVAL).await;
        see_record_5(&watch);
    };
    let ((probes, _), ()) = tokio::join!(wait, record);
    let took = started.elapsed();
    assert!(
        took >= takes && took < takes + PROBE_INTERVAL,
        "the probe shows enough bytes and ends the wait: {took:?}"
    );
    let shown = probes[0].as_ref().expect("the probe that was cut short");
    assert_eq!(
        shown.probe.get(0).map(|probe| probe.high_watermark),
        Some(105)
    );
}

/// Reads partitions 0 and 1 of topic `a` from offset 5, as soon as a record waits there.
fn reads_both_from_5() -> FetchRequest {
    let mut request = reads_from_5(1);
    let mut second = request.topics[0].partitions[0].clone();
    second.partition = 1;
    request.topics[0].partitions.push(second);
    request
}

#[tokio::test(start_paused = true)]
async fn given_partitions_that_no_record_wait_covers_when_the_wait_ends_should_poll_only_after_all_of_it()
 {
    let (bridge, state) = offline_gateway();
    let watch = watch_of(&state.probe_board, "a").await;
    let (connection, request) = (ConnectionState::default(), reads_both_from_5());
    let at_end = [(0, probe(5, 10)), (1, probe(5, 10))];
    // It outlasts both waits, so no round ends them.
    hold_probe(&state.probe_board, Duration::from_mins(1), at_end[0]).await;
    for (sees_a_record, uncovered) in [(true, vec![]), (false, vec![(0, 0), (0, 1)])] {
        let started = Instant::now();
        let give_up_at = started + REQUEST_DEADLINE;
        let fetch = Fetch::new(&bridge, &state, &connection, &request, give_up_at);
        let wait = fetch.wait(
            (probes(&at_end), Writes::new()),
            &[false, false],
            request.min_bytes,
            started,
            started + fetch.max_wait,
        );
        let record = async {
            sleep(PROBE_INTERVAL / 2).await;
            if sees_a_record {
                see_record_5(&watch);
            }
        };
        let ((_, watched), ()) = tokio::join!(wait, record);
        assert_eq!(started.elapsed() < fetch.max_wait, sees_a_record);
        assert_eq!(watched.uncovered, uncovered.into_iter().collect());
        // The end that the watch saw counts for a second.
        sleep(SEEN_TTL).await;
    }
}

#[tokio::test]
async fn given_an_end_that_comes_as_the_wait_runs_out_should_show_in_the_probe_of_its_partition() {
    let (bridge, state) = offline_gateway();
    let watch = watch_of(&state.probe_board, "a").await;
    let (connection, request) = (ConnectionState::default(), reads_both_from_5());
    let give_up_at = Instant::now() + REQUEST_DEADLINE;
    let fetch = Fetch::new(&bridge, &state, &connection, &request, give_up_at);
    let mut in_hand = probes(&[(0, probe(5, 10)), (1, probe(5, 10))]);
    let held = [false, false];
    let mut waits = BTreeMap::new();
    let nothing = (&Arc::new(Notify::new()), &Arc::new(Mailbox::default()));
    fetch.wait_on(&mut waits, &held, &in_hand, nothing);
    see_record_5(&watch);

    let uncovered = fetch.last_look(&held, &waits, &mut in_hand);
    assert_eq!(uncovered, HashSet::from([(0, 1)]));
    assert!(
        matches!(
            position(&fetch.wanted[0], &in_hand),
            Position::Behind { .. }
        ),
        "the end that leaves partition 0 out also shows its record"
    );
}

/// A Fetch, or a record wait for it, that waits on `partition` from `offset`, in history 1.
const fn from(partition: u32, offset: u64) -> WaitFrom {
    WaitFrom {
        partition,
        offset,
        incarnation: 1,
    }
}

/// A Fetch that waits on partition 0 of topic `a` from offset 5, as the first topic.
fn waiting(board: &ProbeBoard) -> BTreeMap<usize, WaitGuard> {
    let wait = board.wait_on("a", vec![from(0, 5)], &Arc::new(Notify::new()), None);
    BTreeMap::from([(0, wait)])
}

#[tokio::test(start_paused = true)]
async fn given_a_write_left_to_a_record_wait_when_the_wait_ends_should_probe_for_it_once() {
    let board = ProbeBoard::default();
    let watch = watch_of(&board, "a").await;
    let waits = waiting(&board);
    let cover = watch.cover(vec![from(0, 5)]);
    assert!(waits[&0].covered());

    let mut left = LeftWrites::default();
    let written = Instant::now();
    let due = left.leave_covered(vec![(0, written), (1, written)], &waits);
    assert_eq!(
        due,
        vec![(1, written)],
        "the Fetch waits on no partition of topic 1"
    );
    assert_eq!(left.lapsed(&waits), Vec::new(), "the wait covers it");
    drop(cover);
    assert_eq!(
        left.lapsed(&waits),
        vec![(0, written)],
        "the wait ended with no records"
    );
    assert_eq!(left.lapsed(&waits), Vec::new(), "once");
}

#[tokio::test(start_paused = true)]
async fn given_a_write_left_to_a_record_wait_should_settle_on_records_or_a_probe_after_it() {
    let board = ProbeBoard::default();
    let watch = watch_of(&board, "a").await;
    let waits = waiting(&board);
    let _cover = watch.cover(vec![from(0, 5)]);
    let before = Instant::now();
    tokio::time::sleep(Duration::from_millis(1)).await;
    let written = Instant::now();

    let mut left = LeftWrites::default();
    assert_eq!(left.leave_covered(vec![(0, written)], &waits), Vec::new());
    left.probed(0, before);
    left.settle(0, &waits[&0]);
    assert_eq!(
        left.0.len(),
        1,
        "a probe from before the write, and no records"
    );
    left.probed(0, written);
    assert!(left.0.is_empty(), "a probe after the write");

    assert_eq!(left.leave_covered(vec![(0, written)], &waits), Vec::new());
    let seen = SeenEnd {
        partition: 0,
        end: 9,
        incarnation: 1,
        record_size: 10,
    };
    let _: Vec<u32> = watch.observe(&[seen]);
    left.settle(0, &waits[&0]);
    assert!(left.0.is_empty(), "records after the write");
}

#[test]
fn given_pages_of_more_records_than_one_read_takes_when_kept_should_serve_at_most_that_many() {
    let payloads = vec![&b"x"[..]; 600];
    let runs = runs_of(
        0,
        &[
            test_pages::page(0, 1, 0, &payloads),
            test_pages::page(0, 1, 600, &payloads),
            test_pages::page(0, 1, 1200, &payloads),
        ],
    );
    let run = &runs[&(0, 0)];
    assert_eq!(
        run.pages().len(),
        2,
        "the run stops once it holds the records of one read"
    );
    let records = kept_records(run, usize::MAX, probe_in_history(1800));
    assert_eq!(records.messages.len(), 1000);
    assert_eq!(records.count, 1000);
}

#[tokio::test(start_paused = true)]
async fn given_a_write_left_to_the_waits_of_two_partitions_should_stay_open_on_each_until_its_records()
 {
    let board = ProbeBoard::default();
    let watch = watch_of(&board, "a").await;
    let on_both = vec![from(0, 5), from(1, 5)];
    let wait = board.wait_on("a", on_both, &Arc::new(Notify::new()), None);
    let waits = BTreeMap::from([(0, wait)]);
    let _on_first = watch.cover(vec![from(0, 5)]);
    let on_second = watch.cover(vec![from(1, 5)]);

    let mut left = LeftWrites::default();
    let written = Instant::now();
    assert_eq!(left.leave_covered(vec![(0, written)], &waits), Vec::new());
    let seen = SeenEnd {
        partition: 0,
        end: 9,
        incarnation: 1,
        record_size: 10,
    };
    let _: Vec<u32> = watch.observe(&[seen]);
    left.settle(0, &waits[&0]);
    assert_eq!(
        left.lapsed(&waits),
        Vec::new(),
        "records came on partition 0, and a wait covers 1"
    );
    drop(on_second);
    assert_eq!(
        left.lapsed(&waits),
        vec![(0, written)],
        "the write can be on partition 1, whose wait ended"
    );
}
