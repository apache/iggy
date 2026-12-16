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
async fn offset_that_another_session_stores_rejects_parked_next_poll() {
    // A rewind asks for messages again, and a store ahead marks them read.
    for stored in [0, 2] {
        for group in [false, true] {
            for exit in ["message", "deadline"] {
                let owner = owner(&["a", "b", "c", "d"]).await;
                let poll = request(&owner, 3, group, true);
                let consumer = poll.consumer;
                store_offset(&owner, consumer, 1);
                // Two of the three messages it needs, so it parks at offset 2.
                let replies = submit(&owner, poll).await;
                pending(&replies);

                store_offset(&owner, consumer, stored);
                if exit == "message" {
                    commit(&owner, &["e"], 2).await;
                } else {
                    owner.bus.now.set(DEADLINE);
                }
                owner.service_deferred_polls().await;

                let reply = replies.try_recv();
                assert!(
                    matches!(
                        reply,
                        Ok(PartitionReadReply::Rejected(
                            IggyError::TransientNotAccepted
                        ))
                    ),
                    "a read from offset 2 passes over the store of {stored}, exit {exit}: {reply:?}"
                );
                assert_eq!(
                    stored_offset(&owner, consumer),
                    Some(stored),
                    "the refused poll commits nothing"
                );
                assert!(owner.deferred_polls.state.borrow().waiters.is_empty());
                if stored == 0 {
                    assert_eq!(
                        offsets(&submit(&owner, request(&owner, 3, group, true)).await),
                        [1, 2, 3],
                        "the poll again reads the rewound messages"
                    );
                }
            }
        }
    }
}

#[compio::test]
async fn offset_that_another_session_stores_again_rejects_parked_next_poll() {
    // A close rewind stores the offset that the parked read was admitted
    // against, and the read must not commit past the messages it rewinds.
    for group in [false, true] {
        let owner = owner(&["a", "b", "c", "d"]).await;
        let poll = request(&owner, 3, group, true);
        let consumer = poll.consumer;
        store_offset_explicitly(&owner, (consumer, 1, AckLevel::Quorum), 1).await;
        owner.bus.now.set(1);
        let replies = submit(&owner, poll).await;
        pending(&replies);

        store_offset_explicitly(&owner, (consumer, 1, AckLevel::Quorum), 2).await;
        commit(&owner, &["e"], 2).await;
        owner.service_deferred_polls().await;

        let reply = replies.try_recv();
        assert!(
            matches!(
                reply,
                Ok(PartitionReadReply::Rejected(
                    IggyError::TransientNotAccepted
                ))
            ),
            "a store of the admitted offset fences the read, group {group}: {reply:?}"
        );
        assert_eq!(
            stored_offset(&owner, consumer),
            Some(1),
            "the refused poll commits nothing"
        );
        owner.bus.now.set(2);
        assert_eq!(
            offsets(&submit(&owner, request(&owner, 3, group, true)).await),
            [2, 3, 4],
            "the next poll reads what the fenced one held"
        );
    }
}

#[compio::test]
async fn offset_stored_before_admission_lets_parked_next_poll_finish() {
    let owner = owner(&["a", "b", "c", "d"]).await;
    let poll = request(&owner, 3, false, true);
    let consumer = poll.consumer;
    store_offset_explicitly(&owner, (consumer, 1, AckLevel::Quorum), 1).await;
    owner.bus.now.set(1);
    let replies = submit(&owner, poll).await;
    pending(&replies);

    commit(&owner, &["e"], 2).await;
    owner.service_deferred_polls().await;

    assert_eq!(offsets(&replies), [2, 3, 4]);
    assert_eq!(stored_offset(&owner, consumer), Some(4));
}

#[compio::test]
async fn store_after_a_fetch_resolved_its_start_rejects_its_later_read() {
    let owner = owner(&["a", "b", "c", "d"]).await;
    let consumer = request(&owner, 2, false, true).consumer;
    store_offset_explicitly(&owner, (consumer, 1, AckLevel::Quorum), 1).await;
    owner.bus.now.set(1);
    // The fetch resolved its start here and waited, then a rewind stored the
    // same offset before the fetch sent its read.
    store_offset_explicitly(&owner, (consumer, 1, AckLevel::Quorum), 2).await;
    owner.bus.now.set(2);
    let mut read = request(&owner, 2, false, true);
    read.stores_fenced_from = Some(1);

    let replies = submit(&owner, read).await;

    assert!(matches!(
        replies.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::TransientNotAccepted
        ))
    ));
    assert_eq!(stored_offset(&owner, consumer), Some(1));
}

/// Stores an offset as a client does, through the commit of the partition.
async fn store_offset_explicitly(
    owner: &TestShard,
    store: (PollingConsumer, u64, AckLevel),
    request: u64,
) {
    let partitions = owner.plane.partitions();
    let mut partition = partitions.remove(&namespace()).unwrap();
    store_consumer_offset(
        &mut partition,
        partitions.config(),
        namespace(),
        store,
        (request, METADATA_OP),
    )
    .await;
    partitions.insert(namespace(), partition);
}

#[compio::test]
async fn full_shard_quota_rejects_another_session_without_poll_progress() {
    let owner = owner(&["first"]).await;
    owner.set_deferred_poll_config(DeferredPollConfig {
        max_pending: 1,
        max_pending_per_session: 1,
        ..Default::default()
    });
    let first = submit(&owner, request(&owner, 2, false, false)).await;
    let mut other = request(&owner, 2, false, true);
    other.context.quota = PollQuotaIdentity::Session(CLIENT + 1);
    let consumer = other.consumer;
    let refused = submit(&owner, other).await;
    assert!(matches!(
        refused.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::DeferredPollCapacityExceeded
        ))
    ));
    assert_eq!(
        owner
            .plane
            .partitions()
            .consumer_offset_read(&namespace(), consumer)
            .unwrap()
            .0,
        None
    );
    drop(first);
    owner.deferred_polls.maintenance();
    owner.service_deferred_polls().await;
    assert_released(&owner);
}

#[compio::test]
async fn session_quota_and_cancellation_release_all_indices() {
    let owner = owner(&["first"]).await;
    owner.set_deferred_poll_config(DeferredPollConfig {
        max_pending_per_session: 1,
        ..Default::default()
    });
    let first = submit(&owner, request(&owner, 2, false, false)).await;
    let second = submit(&owner, request(&owner, 2, false, false)).await;
    assert!(matches!(
        second.try_recv(),
        Ok(PartitionReadReply::Rejected(
            IggyError::DeferredPollCapacityExceeded
        ))
    ));
    drop(first);
    owner.deferred_polls.maintenance();
    owner.service_deferred_polls().await;
    let state = owner.deferred_polls.state.borrow();
    assert!(state.waiters.is_empty());
    assert!(state.sessions.is_empty());
    assert!(state.partitions.is_empty());
    assert!(state.deadlines.is_empty());
    assert!(state.ready.is_empty());
}

#[compio::test]
async fn readiness_minimum_is_independent_of_batch_count() {
    let owner = owner(&["available"]).await;
    let mut request = request(&owner, 100, false, false);
    request.options.min_count = 1;
    let replies = submit(&owner, request).await;
    assert_eq!(offsets(&replies), [0]);
}

#[compio::test]
async fn read_crossing_readiness_deadline_finishes_within_request_budget() {
    for completed_at in [DEADLINE + 1, REQUEST_DEADLINE] {
        let owner = owner(&["read-from-snapshot"]).await;
        let request = request(&owner, 2, false, true);
        let consumer = request.consumer;
        let replies = submit(&owner, request).await;
        let id = *owner
            .deferred_polls
            .state
            .borrow()
            .waiters
            .keys()
            .next()
            .unwrap();
        owner
            .deferred_polls
            .state
            .borrow_mut()
            .waiters
            .get_mut(&id)
            .unwrap()
            .running = true;
        let result = owner
            .plane
            .partitions()
            .build_poll_snapshot(
                &namespace(),
                consumer,
                &PollingArgs {
                    kind: PollingKind::First,
                    value: 0,
                    count: 1,
                    auto_commit: true,
                },
            )
            .unwrap()
            .execute_resident();
        let reservation = owner
            .deferred_polls
            .reserve_read(read_bytes(&owner))
            .unwrap();
        let completion = owner
            .poll_completions
            .try_reserve_deferred(namespace(), id, Some(reservation))
            .unwrap();
        owner.bus.now.set(DEADLINE);
        owner.service_deferred_polls().await;
        pending(&replies);
        owner.bus.now.set(completed_at);
        completion.complete(result).await;
        let completion = owner.poll_completions.try_recv().unwrap();
        owner.on_poll_completed(*completion).await;
        if completed_at < REQUEST_DEADLINE {
            assert_eq!(offsets(&replies), [0]);
        } else {
            assert!(matches!(
                replies.try_recv(),
                Ok(PartitionReadReply::Rejected(
                    IggyError::TransientNotCommitted
                ))
            ));
            assert_eq!(
                owner
                    .plane
                    .partitions()
                    .consumer_offset_read(&namespace(), consumer)
                    .unwrap()
                    .0,
                None
            );
        }
        assert!(owner.deferred_polls.state.borrow().waiters.is_empty());
        assert_eq!(
            owner.deferred_polls.inflight_bytes.load(Ordering::Relaxed),
            0
        );
    }
}

#[compio::test]
async fn poll_admission_is_independent_of_resident_journal_size() {
    // 1.5 MiB resident, one message polled: the read budget bounds the reply,
    // not how much the partition holds.
    let payload = "x".repeat(768 * 1024);
    let owner = owner(&[payload.as_str(); 2]).await;
    let replies = submit(&owner, request(&owner, 1, false, false)).await;
    assert_eq!(offsets(&replies), [0]);
}
