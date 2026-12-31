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
async fn given_a_session_read_cap_when_targets_share_an_owner_should_read_up_to_the_cap() {
    assert_one_read_under(|| DeferredPollConfig {
        max_pending_per_session: 1,
        ..DeferredPollConfig::default()
    })
    .await;
}

#[compio::test]
async fn given_a_session_byte_budget_when_targets_share_an_owner_should_read_what_it_holds() {
    assert_one_read_under(|| DeferredPollConfig {
        max_inflight_bytes: TARGET_MAX_BYTES as usize,
        ..DeferredPollConfig::default()
    })
    .await;
}

#[compio::test]
async fn given_a_fetch_above_the_reply_cap_when_split_should_read_at_most_the_cap() {
    // A 109 reply held up to the request bytes, while a 106 reply stops at
    // the server read cap.
    let fixture = Fixture::new(2);
    fixture.shard.set_deferred_poll_config(DeferredPollConfig {
        max_read_bytes: TARGET_MAX_BYTES as usize,
        ..DeferredPollConfig::default()
    });
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1), ready(1, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let bytes: Vec<u32> = fixture
        .refuse_reads(fetch.as_mut(), 2)
        .await
        .values()
        .map(|read| read.allotment().2)
        .collect();
    assert_eq!(
        bytes,
        [TARGET_MAX_BYTES / 2, TARGET_MAX_BYTES / 2],
        "two reads of one message each take half the cap each"
    );
}

#[compio::test]
async fn given_an_answered_read_when_its_reply_is_held_should_charge_what_it_returned_until_dropped()
 {
    // A read was charged the cost of a disk read, so a session room of one
    // reply could not hold even a small resident read.
    let fixture = Fixture::new(1);
    let limits = DeferredPollConfig {
        max_inflight_bytes: TARGET_MAX_BYTES as usize,
        ..DeferredPollConfig::default()
    };
    fixture.shard.set_deferred_poll_config(limits);
    let record = stored_batch_record(None);
    let wire = fetch_of(vec![fixture.target(0, WirePollingStrategy::offset(0))]);
    let fetch = fixture.fetch_holding(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture
        .reads()
        .remove(&0)
        .expect("the ready target is read")
        .answer(served(fixture.context(0), whole(&record)));
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read answered");
    };
    let (_reply, held_reads) = reply.expect("the fetch succeeds");

    let room = TARGET_MAX_BYTES as usize - record.len();
    let reserve = |cost| {
        SessionManager::reserve_fetch_read(&fixture.sessions, (CLIENT, OWNER), cost, &limits)
    };
    assert!(
        reserve(room + 1).is_none(),
        "the held reply keeps the bytes it returned"
    );
    assert!(
        reserve(room).is_some(),
        "the held reply keeps only the bytes it returned"
    );
    drop(held_reads);
    assert!(
        reserve(TARGET_MAX_BYTES as usize).is_some(),
        "a written reply gives its room back"
    );
}

/// Two ready targets on one owner, under `limits` that hold one read of
/// the session there. The second target waits for a later fetch, and the
/// read gives its room back when it ends.
async fn assert_one_read_under(limits: impl FnOnce() -> DeferredPollConfig) {
    let fixture = Fixture::new(2);
    let limits = limits();
    fixture.shard.set_deferred_poll_config(limits);
    let cost = TARGET_MAX_BYTES as usize;
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1), ready(1, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    let reads = fixture.reads();
    assert_eq!(
        reads.keys().copied().collect::<Vec<_>>(),
        [0],
        "the first target in request order takes the only read"
    );
    assert!(
        SessionManager::reserve_fetch_read(&fixture.sessions, (CLIENT, OWNER), cost, &limits)
            .is_none(),
        "the running read holds the room"
    );
    drop(reads);
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its read ended");
    };
    assert!(reply.is_ok());
    assert!(
        SessionManager::reserve_fetch_read(&fixture.sessions, (CLIENT, OWNER), cost, &limits)
            .is_some(),
        "an ended read gives its room back"
    );
    assert_scraped(&fixture.shard, "fetch_budget_waits_total 1");
}

#[test]
fn given_fetch_reads_of_a_session_when_reserving_should_stop_at_the_read_cap_and_the_byte_budget() {
    const COST: usize = 1024;
    const BUDGET: usize = 3 * COST;
    const READ_CAP: usize = 2;
    const OWNER: u16 = 0;
    const OTHER_OWNER: u16 = 1;
    const OTHER_CLIENT: u128 = CLIENT + 1;
    let sessions = Rc::new(RefCell::new(SessionManager::new()));
    let limits = DeferredPollConfig {
        max_pending_per_session: READ_CAP,
        max_inflight_bytes: BUDGET,
        ..DeferredPollConfig::default()
    };
    let reserve = |key, cost| SessionManager::reserve_fetch_read(&sessions, key, cost, &limits);

    let first = reserve((CLIENT, OWNER), COST).expect("a first read fits");
    let second = reserve((CLIENT, OWNER), COST).expect("a second read fits");
    assert!(
        reserve((CLIENT, OWNER), COST).is_none(),
        "the read cap of the session on its owner is reached"
    );
    assert!(
        reserve((CLIENT, OTHER_OWNER), COST).is_some(),
        "another owner counts its own reads"
    );
    assert!(
        reserve((OTHER_CLIENT, OWNER), COST).is_some(),
        "another session counts its own reads"
    );

    drop(first);
    assert!(
        reserve((CLIENT, OWNER), BUDGET - COST + 1).is_none(),
        "a read past the byte budget is refused below the read cap"
    );
    assert!(
        reserve((CLIENT, OWNER), usize::MAX).is_none(),
        "a cost that overflows the running bytes is refused"
    );
    let third = reserve((CLIENT, OWNER), BUDGET - COST).expect("a read that fills the budget fits");
    drop((second, third));
    assert!(
        reserve((CLIENT, OWNER), BUDGET).is_some(),
        "ended reads give the whole budget back"
    );
}

#[compio::test]
async fn given_quota_refusals_of_every_read_when_reading_should_answer_capacity_exceeded() {
    // An empty reply brought the next fetch back at once while the owner
    // quota was still full.
    const STORED: u64 = 4;
    const STORED_CURRENT: u64 = 9;
    let fixture = Fixture::new(2);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::next()),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_stored_offsets(BTreeMap::from([(
        1,
        PartitionReadReply::ConsumerOffset {
            stored: Some(STORED),
            current_offset: STORED_CURRENT,
        },
    )]));
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait(vec![ready(0, 1), ready(1, 1)]);
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    for partition in 0..2 {
        let mut reads = fixture.reads();
        assert_eq!(reads.len(), 1);
        reads
            .remove(&partition)
            .unwrap()
            .answer(PartitionReadReply::Rejected(
                IggyError::DeferredPollCapacityExceeded,
            ));
        if partition == 0 {
            assert!(futures::poll!(fetch.as_mut()).is_pending());
        }
    }
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads answered");
    };
    assert_eq!(
        reply.err(),
        Some(IggyError::DeferredPollCapacityExceeded),
        "a fetch that read nothing for quota tells the client to back off"
    );
    assert_scraped(&fixture.shard, "fetch_quota_refusals_total 2");
}

#[compio::test]
async fn given_a_refused_stored_offset_read_when_resolving_next_should_refuse_only_that_target() {
    // One target that moved or vanished failed the whole fetch, so every
    // other partition of the group lost its turn too.
    let answers: [(fn() -> PartitionReadReply, IggyError); 2] = [
        (
            || PartitionReadReply::Rejected(IggyError::NotPrimary),
            IggyError::NotPrimary,
        ),
        (
            || PartitionReadReply::NotFound,
            IggyError::TransientNotAccepted,
        ),
    ];
    for (answer, expected) in answers {
        let fixture = Fixture::new(2);
        let wire = fetch_of(vec![
            fixture.target(0, WirePollingStrategy::offset(0)),
            fixture.target(1, WirePollingStrategy::next()),
        ]);
        let fetch = fixture.fetch(&wire);
        let mut fetch = pin!(fetch);
        assert!(futures::poll!(fetch.as_mut()).is_pending());
        fixture.answer_stored_offsets(BTreeMap::from([(1, answer())]));
        assert!(futures::poll!(fetch.as_mut()).is_pending());
        let mut work = fixture.owner_work();
        // An owner can hold for a partition that is not there yet, so it
        // gets that read once more, and then its refusal stands.
        if let Some((held, _)) = work.offsets.pop() {
            held.answer(BTreeMap::from([(1, answer())]));
            assert!(futures::poll!(fetch.as_mut()).is_pending());
            work = fixture.owner_work();
        }

        let (wait, ended) = work.waits.pop().expect("the other target still waits");
        ended
            .try_send(PartitionReadReply::Ready {
                shard: OWNER,
                parked: None,
                partitions: Vec::new(),
            })
            .expect("the fetch awaits its wait");
        // An owner that parked nothing answers once.
        drop(ended);

        assert_eq!(
            wait.targets
                .iter()
                .map(|target| target.partition_id)
                .collect::<Vec<_>>(),
            [0],
            "the other target still waits"
        );
        let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
            panic!("a fetch without ready targets answers at the end of its wait");
        };
        let reply = reply.expect("the fetch succeeds").into_contiguous();
        let statuses: Vec<_> = sections(reply.as_slice())
            .iter()
            .map(|section| (section.header.partition_id, section.header.status))
            .collect();
        assert_eq!(statuses, [(1, expected.as_code())]);
    }
}

#[compio::test]
async fn given_a_wait_refused_for_a_target_when_waiting_should_read_every_target() {
    // A target that changed its history failed the wait of all of them,
    // and the fetch failed without a partition, so no client could tell
    // which one to move on.
    let fixture = Fixture::new(2);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait_with(PartitionReadReply::Rejected(IggyError::HistoryUnavailable));
    assert!(futures::poll!(fetch.as_mut()).is_pending());

    for partition_id in 0..2 {
        let mut reads = fixture.reads();
        assert_eq!(reads.len(), 1);
        let read = reads.remove(&partition_id).unwrap();
        read.answer(if partition_id == 0 {
            PartitionReadReply::Rejected(IggyError::HistoryUnavailable)
        } else {
            PartitionReadReply::NotFound
        });
        if partition_id == 0 {
            assert!(futures::poll!(fetch.as_mut()).is_pending());
        }
    }
    let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) else {
        panic!("the fetch answers once its reads did");
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    let statuses: Vec<_> = sections(reply.as_slice())
        .iter()
        .map(|section| (section.header.partition_id, section.header.status))
        .collect();
    assert_eq!(
        statuses,
        [
            (0, IggyError::HistoryUnavailable.as_code()),
            (1, IggyError::TransientNotAccepted.as_code())
        ]
    );
}

/// The state right after a create on a shard that owns neither partition:
/// the owner built both, and this shard has not seeded their routing rows.
#[compio::test]
async fn given_two_targets_without_routing_rows_when_fetching_should_read_the_whole_count_of_the_one_that_holds_it()
 {
    let served = fetch_after_create(&[0, 1]).await;
    assert_eq!(
        served.first(),
        Some(&(0, STATUS_OK, HELD_MESSAGES)),
        "the first target holds {HELD_MESSAGES} messages and the fetch asks for \
         {HELD_MESSAGES}, sections as (target, status, messages): {served:?}"
    );
}

#[compio::test]
async fn given_a_second_target_without_a_routing_row_when_fetching_should_read_the_whole_count_of_the_first()
 {
    let served = fetch_after_create(&[1]).await;
    assert_eq!(
        served.first(),
        Some(&(0, STATUS_OK, HELD_MESSAGES)),
        "the first target holds {HELD_MESSAGES} messages and the fetch asks for \
         {HELD_MESSAGES}, sections as (target, status, messages): {served:?}"
    );
}

/// The messages of the one batch that the first target of
/// [`fetch_after_create`] holds, and the count of its fetch.
const HELD_MESSAGES: u32 = 3;

/// One fetch of two targets from offset 0, both on partitions that hash
/// to [`OWNER`], which built them and serves them: the first holds one
/// batch of [`HELD_MESSAGES`] messages and the second is empty. The shard
/// of the fetch has no routing row for the targets `rowless`. Returns each
/// section of the reply as (target, status, messages).
#[expect(
    clippy::wildcard_enum_match_arm,
    reason = "a fetch of offset targets sends the owner only readiness waits and deferred polls, and any other frame fails the test"
)]
async fn fetch_after_create(rowless: &[usize]) -> Vec<(usize, u32, u32)> {
    const PARTITIONS: u32 = 16;
    let fixture = Fixture::new(PARTITIONS);
    let placement = fixture.shard.partition_shards();
    let partitions: Vec<u32> = (0..PARTITIONS)
        .filter(|partition_id| {
            placement.shard_for(&fixture.namespaces[*partition_id as usize]) == OWNER
        })
        .take(2)
        .collect();
    assert_eq!(partitions.len(), 2, "two partitions hash to the owner");
    for target in rowless {
        let namespace = fixture.namespaces[partitions[*target] as usize];
        fixture.shard.shards_table().remove(&namespace);
    }
    let wire = FetchMessagesRequest {
        min_count: 1,
        count: HELD_MESSAGES,
        ..fetch_of(
            partitions
                .iter()
                .map(|partition_id| fixture.target(*partition_id, WirePollingStrategy::offset(0)))
                .collect(),
        )
    };
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    let reply = loop {
        if let Poll::Ready(reply) = futures::poll!(fetch.as_mut()) {
            break reply;
        }
        let frames = fixture.owner_frames();
        assert!(!frames.is_empty(), "a pending fetch waits for the owner");
        for frame in frames {
            match frame {
                LifecycleFrame::ReadinessWait { reply, .. } => reply
                    .try_send(PartitionReadReply::Ready {
                        shard: OWNER,
                        parked: None,
                        partitions: vec![ready(partitions[0], u64::from(HELD_MESSAGES))],
                    })
                    .expect("the fetch awaits its wait"),
                LifecycleFrame::PartitionRead {
                    namespace,
                    read: PartitionRead::DeferredPoll(request),
                    reply,
                    ..
                } => {
                    let partition_id =
                        u32::try_from(namespace.partition_id()).expect("a partition id");
                    // The owner returns at most the count of the read.
                    let messages = if partition_id == partitions[0] {
                        request.args.count.min(HELD_MESSAGES)
                    } else {
                        0
                    };
                    let fragments = if messages == 0 {
                        PollFragments::new()
                    } else {
                        whole(&batch_record(namespace, messages))
                    };
                    reply
                        .try_send(PartitionReadReply::Poll {
                            context: fixture.context(partition_id),
                            empty_permit: None,
                            fragments,
                            current_offset: u64::from(messages.saturating_sub(1)),
                            encryptor: None,
                            next_offset: Some(u64::from(messages)),
                        })
                        .expect("the fetch awaits its read");
                }
                _ => panic!("a fetch of offset targets waits and reads"),
            }
        }
    };
    let reply = reply.expect("the fetch succeeds").into_contiguous();
    sections(reply.as_slice())
        .iter()
        .map(|section| {
            let target = partitions
                .iter()
                .position(|partition_id| *partition_id == section.header.partition_id)
                .expect("a section of a target");
            (target, section.header.status, section.header.messages_count)
        })
        .collect()
}

/// A stored batch record of `messages` messages.
fn batch_record(namespace: IggyNamespace, messages: u32) -> Frozen<MESSAGE_ALIGN> {
    let mut batch = IggyMessages::with_capacity(messages as usize);
    for _ in 0..messages {
        batch.push(IggyMessage {
            header: IggyMessageHeader::default(),
            payload: Bytes::from_static(b"payload"),
            user_headers: None,
        });
    }
    let batch = SendMessagesOwned::from_messages(namespace, &batch).unwrap();
    let mut bytes = vec![0; batch.header.total_size()];
    batch.header.encode_into(&mut bytes);
    bytes[COMMAND_HEADER_SIZE..].copy_from_slice(&batch.blob);
    Owned::copy_from_slice(&bytes).into()
}

#[compio::test]
async fn given_a_wait_refused_for_the_caller_when_waiting_should_fail_the_fetch_before_any_read() {
    let fixture = Fixture::new(2);
    let wire = fetch_of(vec![
        fixture.target(0, WirePollingStrategy::offset(0)),
        fixture.target(1, WirePollingStrategy::offset(0)),
    ]);
    let fetch = fixture.fetch(&wire);
    let mut fetch = pin!(fetch);
    assert!(futures::poll!(fetch.as_mut()).is_pending());
    fixture.answer_wait_with(PartitionReadReply::Rejected(IggyError::StaleClient));
    let Poll::Ready(result) = futures::poll!(fetch.as_mut()) else {
        panic!("a wait refused for the caller ends the fetch");
    };
    assert_eq!(result.err(), Some(IggyError::StaleClient));
    assert!(
        fixture.owner_frames().is_empty(),
        "a fetch whose caller lost its session reads nothing"
    );
}
