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

//! The commit and shutdown tests of the consumer.

use std::convert::identity;
use std::future::ready;
use std::iter::repeat_n;
use std::pin::pin;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures::StreamExt;
use iggy_binary_protocol::codes::{
    CANCEL_DEFERRED_REQUEST_CODE, DELETE_CONSUMER_OFFSET_CODE, FETCH_MESSAGES_CODE,
    GET_CONSUMER_GROUP_CODE, GET_CONSUMER_OFFSET_CODE, LEAVE_CONSUMER_GROUP_CODE,
    POLL_MESSAGES_DEFERRED_CODE, STORE_CONSUMER_OFFSET_CODE, SYNC_CONSUMER_GROUP_CODE,
};
use iggy_binary_protocol::requests::messages::FetchMessagesRequest;
use iggy_binary_protocol::{PartitionContext, WireDecode, WirePollingStrategy};
use iggy_common::locking::{IggyRwLock, IggyRwLockFn};
use iggy_common::{
    AutoCommit, Checkpoint, CommitAfter, CommitEvery, CommitPolicy, Consumer, Identifier,
    IggyDuration, IggyError, NonZeroIggyDuration, PollOptions, PollingStrategy,
};
use tokio::sync::oneshot;
use tokio::task::yield_now;
use tokio::time::{Instant, sleep, timeout};

use super::{
    PARTITION_PRIMARY, POLL_RETRY_INTERVAL, POLL_TIMEOUT, POLLED_PARTITION, ROUTE_INCARNATION,
    answer_lookups, assignment, builder_on, committing_consumer, connect_to_three_replicas,
    deleted_partitions, existing_consumer_group, fetch_of, group, next_message, poll_reply_of,
    reading_consumer, reply_of, script_primary, standalone, start_fetch, stored_offsets,
};
use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::consumer::{IggyConsumer, IggyConsumerState, ReceivedMessage};
use crate::clients::consumer_builder::IggyConsumerBuilder;
use crate::clients::reader::ReadError;
use crate::clients::reader::fixtures::{lookup_answer, polled_answer_in, served};
use crate::consumer_ext::{IggyConsumerMessageExt, MessageConsumer};
use crate::links::fake_cluster::{Answer, FakeCluster, TEST_BUDGET, endpoint, eventually};

/// The offset the first store leaves on the server.
const STORED_OFFSET: u64 = 100;
/// An offset behind [`STORED_OFFSET`] that a second store asks for.
const LOWER_OFFSET: u64 = 10;
/// The message that a consumer yielded before the read under test.
const DELIVERED: u64 = 4;
/// A position of a partition under a real incarnation. Metadata revisions start at 1, so no
/// real partition has the incarnation 0 of an uncaptured context. An uncaptured offset write
/// takes the incarnation of the route, so only the route incarnation puts captured and
/// uncaptured writes of a partition on one lane, which the order checks need.
const CAPTURED: PartitionContext = PartitionContext {
    incarnation: ROUTE_INCARNATION,
    owner_generation: 0,
    metadata_op: 1,
};
/// The commits with which a replica answers the offset writes of one test, in order.
const FIRST_COMMIT: u64 = 1;
const SECOND_COMMIT: u64 = 2;
/// A policy that stores each message that it counts.
const EACH_MESSAGE: CommitPolicy = CommitPolicy::Auto(AutoCommit {
    interval: None,
    every: Some(CommitEvery::Message),
    after: CommitAfter::Delivery,
});
/// Longer than any test, so only the close or the shutdown stores.
const NEVER: Duration = Duration::from_hours(24);
/// The batch that the counting tests yield.
const BATCH: [u64; 3] = [0, 1, 2];

#[tokio::test(start_paused = true)]
async fn default_consumer_does_not_commit_delivered_messages() {
    let (mut consumer, cluster) = reading_consumer(CommitPolicy::Manual, &[&BATCH]).await;
    for offset in BATCH {
        assert_eq!(
            next_message(&mut consumer).await.message.header.offset,
            offset
        );
    }

    consumer.shutdown().await.unwrap();

    assert_eq!(
        consumer.get_last_consumed_offset(POLLED_PARTITION),
        Some(BATCH[2])
    );
    assert_eq!(consumer.get_last_stored_offset(POLLED_PARTITION), None);
    assert_eq!(stored_offsets(&cluster), Vec::<(u32, u64)>::new());
}

#[tokio::test(start_paused = true)]
async fn flush_should_not_move_a_higher_stored_offset_back_under_replay() {
    const CONSUMED: u64 = 9;
    const STORED: u64 = 19;
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], |builder| {
        builder
            .allow_replay()
            .poll_options(auto_options(EACH_MESSAGE))
    })
    .await;
    let progress = &consumer.state.progress;
    progress.count(
        captured_checkpoint(&consumer, POLLED_PARTITION, CONSUMED),
        1,
        false,
    );
    progress.record_commit(captured_checkpoint(&consumer, POLLED_PARTITION, STORED));

    progress.flush_counted().await.unwrap();

    assert_eq!(stored_offsets(&cluster), Vec::<(u32, u64)>::new());
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(STORED)
    );
}

#[tokio::test(start_paused = true)]
async fn store_offset_without_a_consumed_position_should_record_the_stored_offset() {
    const OFFSET: u64 = 7;
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;

    consumer
        .store_offset(OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();

    assert_eq!(stored_offsets(&cluster), [(POLLED_PARTITION, OFFSET)]);
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(OFFSET)
    );
}

#[tokio::test(start_paused = true)]
async fn store_offset_without_a_consumed_position_should_send_every_offset() {
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;

    consumer
        .store_offset(STORED_OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();
    consumer
        .store_offset(LOWER_OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, STORED_OFFSET),
            (POLLED_PARTITION, LOWER_OFFSET)
        ]
    );
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(LOWER_OFFSET)
    );
}

#[tokio::test(start_paused = true)]
async fn store_offset_without_a_consumed_position_should_store_a_lower_offset_under_replay() {
    let (consumer, cluster) =
        consumer_without_reader(&[POLLED_PARTITION], IggyConsumerBuilder::allow_replay).await;

    consumer
        .store_offset(STORED_OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();
    consumer
        .store_offset(LOWER_OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, STORED_OFFSET),
            (POLLED_PARTITION, LOWER_OFFSET)
        ]
    );
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(LOWER_OFFSET)
    );
}

#[tokio::test(start_paused = true)]
async fn commit_should_send_after_an_uncaptured_scalar_store() {
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;

    consumer
        .store_offset(STORED_OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();
    consumer
        .commit(captured_checkpoint(
            &consumer,
            POLLED_PARTITION,
            LOWER_OFFSET,
        ))
        .await
        .unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, STORED_OFFSET),
            (POLLED_PARTITION, LOWER_OFFSET)
        ]
    );
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(LOWER_OFFSET)
    );
}

/// A recreated partition starts again at 0, and the offset stored without a consumed position
/// can belong to its earlier incarnation, which the record cannot tell apart.
#[tokio::test(start_paused = true)]
async fn commit_should_send_offset_zero_after_one_stored_without_a_consumed_position() {
    const FIRST_OFFSET: u64 = 0;
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;

    consumer
        .store_offset(STORED_OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();
    consumer
        .commit(captured_checkpoint(
            &consumer,
            POLLED_PARTITION,
            FIRST_OFFSET,
        ))
        .await
        .unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, STORED_OFFSET),
            (POLLED_PARTITION, FIRST_OFFSET)
        ]
    );
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(FIRST_OFFSET)
    );
}

#[tokio::test(start_paused = true)]
async fn store_offset_without_a_consumed_position_should_not_compare_a_captured_store() {
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;

    consumer
        .commit(captured_checkpoint(
            &consumer,
            POLLED_PARTITION,
            STORED_OFFSET,
        ))
        .await
        .unwrap();
    consumer
        .store_offset(LOWER_OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, STORED_OFFSET),
            (POLLED_PARTITION, LOWER_OFFSET)
        ]
    );
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(LOWER_OFFSET)
    );
}

#[tokio::test(start_paused = true)]
async fn flush_should_store_the_captured_position_after_an_uncaptured_scalar_store() {
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], |builder| {
        builder.poll_options(auto_options(EACH_MESSAGE))
    })
    .await;
    consumer
        .store_offset(STORED_OFFSET, Some(POLLED_PARTITION))
        .await
        .unwrap();
    consumer.state.progress.count(
        captured_checkpoint(&consumer, POLLED_PARTITION, LOWER_OFFSET),
        1,
        false,
    );

    consumer.state.progress.flush_counted().await.unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, STORED_OFFSET),
            (POLLED_PARTITION, LOWER_OFFSET)
        ]
    );
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(LOWER_OFFSET)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_deleted_offset_when_committing_the_same_position_should_send_again() {
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;
    let checkpoint = captured_checkpoint(&consumer, POLLED_PARTITION, STORED_OFFSET);
    consumer.commit(checkpoint).await.unwrap();

    consumer
        .delete_offset(Some(POLLED_PARTITION))
        .await
        .unwrap();

    assert_eq!(consumer.get_last_stored_offset(POLLED_PARTITION), None);
    consumer.commit(checkpoint).await.unwrap();
    assert_eq!(deleted_partitions(&cluster), [POLLED_PARTITION]);
    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, STORED_OFFSET),
            (POLLED_PARTITION, STORED_OFFSET)
        ]
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_rejected_delete_when_committing_the_same_position_should_refresh_coverage() {
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;
    let checkpoint = captured_checkpoint(&consumer, POLLED_PARTITION, STORED_OFFSET);
    consumer.commit(checkpoint).await.unwrap();
    script_primary(
        &cluster,
        DELETE_CONSUMER_OFFSET_CODE,
        [Answer::CommitRejected(
            SECOND_COMMIT,
            IggyError::InvalidCommand,
        )],
    );

    assert_eq!(
        consumer.delete_offset(Some(POLLED_PARTITION)).await,
        Err(IggyError::InvalidCommand)
    );
    consumer.commit(checkpoint).await.unwrap();

    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(STORED_OFFSET)
    );
    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, STORED_OFFSET),
            (POLLED_PARTITION, STORED_OFFSET)
        ]
    );
}

/// A commit with an unknown outcome returns its error, and the consumer abandons its store on
/// the client, so the delete goes out at once.
#[tokio::test(start_paused = true)]
async fn given_a_commit_with_an_unknown_outcome_when_deleting_should_send_the_delete_at_once() {
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;
    script_primary(&cluster, STORE_CONSUMER_OFFSET_CODE, [Answer::Silence]);
    let committed = consumer
        .commit(captured_checkpoint(
            &consumer,
            POLLED_PARTITION,
            LOWER_OFFSET,
        ))
        .await;

    let deleted = consumer.delete_offset(Some(POLLED_PARTITION)).await;

    assert_eq!(committed, Err(IggyError::TransientNotCommitted));
    assert!(deleted.is_ok(), "{deleted:?}");
    let mutations: Vec<_> = cluster
        .codes(&endpoint(PARTITION_PRIMARY))
        .into_iter()
        .filter(|code| {
            matches!(
                *code,
                STORE_CONSUMER_OFFSET_CODE | DELETE_CONSUMER_OFFSET_CODE
            )
        })
        .collect();
    assert_eq!(
        mutations,
        [STORE_CONSUMER_OFFSET_CODE, DELETE_CONSUMER_OFFSET_CODE]
    );
}

#[tokio::test(start_paused = true)]
async fn given_an_uncertain_commit_when_abandoned_by_reader_should_return_transient_not_committed()
{
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;
    script_primary(&cluster, STORE_CONSUMER_OFFSET_CODE, [Answer::Silence]);

    let committed = consumer
        .commit(captured_checkpoint(
            &consumer,
            POLLED_PARTITION,
            LOWER_OFFSET,
        ))
        .await;

    assert_eq!(committed, Err(IggyError::TransientNotCommitted));
    let op = cluster.received(STORE_CONSUMER_OFFSET_CODE)[0]
        .header
        .request;
    assert!(
        !consumer.client.read().await.retains_operation(op).await,
        "reader must still abandon the uncertain store on the client"
    );
}

/// A dropped commit leaves its store open on the client, so the delete resolves it first.
#[tokio::test(start_paused = true)]
async fn given_a_dropped_commit_when_deleting_should_resolve_its_store_before_sending_the_delete() {
    /// Ends the commit long before any operation deadline.
    const CANCEL_AFTER: Duration = Duration::from_millis(10);
    let (consumer, cluster) = consumer_without_reader(&[POLLED_PARTITION], identity).await;
    script_primary(
        &cluster,
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Silence, Answer::Commit(FIRST_COMMIT)],
    );
    assert!(
        timeout(
            CANCEL_AFTER,
            consumer.commit(captured_checkpoint(
                &consumer,
                POLLED_PARTITION,
                LOWER_OFFSET
            ))
        )
        .await
        .is_err()
    );

    consumer
        .delete_offset(Some(POLLED_PARTITION))
        .await
        .unwrap();

    let mutations: Vec<_> = cluster
        .codes(&endpoint(PARTITION_PRIMARY))
        .into_iter()
        .filter(|code| {
            matches!(
                *code,
                STORE_CONSUMER_OFFSET_CODE | DELETE_CONSUMER_OFFSET_CODE
            )
        })
        .collect();
    assert_eq!(
        mutations,
        [
            STORE_CONSUMER_OFFSET_CODE,
            STORE_CONSUMER_OFFSET_CODE,
            DELETE_CONSUMER_OFFSET_CODE
        ]
    );
    assert_eq!(deleted_partitions(&cluster), [POLLED_PARTITION]);
    assert_eq!(consumer.get_last_stored_offset(POLLED_PARTITION), None);
}

#[tokio::test(start_paused = true)]
async fn given_auto_commit_when_the_stream_yields_should_count_each_message_as_its_policy_says() {
    for (after, counted) in [
        (CommitAfter::Delivery, Some(BATCH[2])),
        (CommitAfter::Processing, Some(BATCH[1])),
        (CommitAfter::Marked, None),
    ] {
        let (mut consumer, _cluster) = reading_consumer(auto(after), &[&BATCH]).await;

        for offset in BATCH {
            assert_eq!(
                next_message(&mut consumer).await.message.header.offset,
                offset
            );
        }

        assert_eq!(
            counted_offset(&consumer.state()),
            counted,
            "{after:?}: delivery counts at the yield, processing when the stream is polled again"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_auto_commit_when_consuming_should_count_before_the_handler_on_delivery_and_after_it_on_processing()
 {
    for (after, counted_in_handler) in [
        (
            CommitAfter::Delivery,
            [Some(BATCH[0]), Some(BATCH[1]), Some(BATCH[2])],
        ),
        (
            CommitAfter::Processing,
            [None, Some(BATCH[0]), Some(BATCH[1])],
        ),
    ] {
        let (mut consumer, _cluster) = reading_consumer(auto(after), &[&BATCH]).await;
        let (shutdown, receiver) = oneshot::channel();
        let handler = RecordCounted {
            state: consumer.state(),
            last: BATCH[2],
            counted: Mutex::default(),
            shutdown: Mutex::new(Some(shutdown)),
        };

        timeout(TEST_BUDGET, consumer.consume_messages(&handler, receiver))
            .await
            .unwrap()
            .unwrap();

        assert_eq!(
            *handler.counted.lock().unwrap(),
            counted_in_handler,
            "{after:?}"
        );
        assert_eq!(
            counted_offset(&consumer.state()),
            Some(BATCH[2]),
            "{after:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_auto_commit_after_processing_when_a_handler_fails_should_end_the_consumption_without_counting_its_message()
 {
    let (mut consumer, _cluster) = reading_consumer(auto(CommitAfter::Processing), &[&BATCH]).await;
    let (_shutdown, receiver) = oneshot::channel();

    let outcome = timeout(
        TEST_BUDGET,
        consumer.consume_messages(&FailAt(BATCH[1]), receiver),
    )
    .await
    .unwrap();

    assert_eq!(
        outcome,
        Err(ReadError::new(Some(POLLED_PARTITION), IggyError::Error))
    );
    assert_eq!(
        counted_offset(&consumer.state()),
        Some(BATCH[0]),
        "the failed message stays uncounted, so the next run reads it again"
    );
}

#[tokio::test(start_paused = true)]
async fn given_marked_auto_commit_when_messages_are_marked_should_count_only_the_marks_forward() {
    let (mut consumer, _cluster) = reading_consumer(auto(CommitAfter::Marked), &[&BATCH]).await;
    let mut checkpoints = Vec::new();
    for _ in BATCH {
        checkpoints.push(next_message(&mut consumer).await.checkpoint());
    }
    assert_eq!(
        counted_offset(&consumer.state()),
        None,
        "a yield counts nothing"
    );

    consumer.mark(checkpoints[1]).unwrap();
    consumer.state().mark(checkpoints[0]).unwrap();

    assert_eq!(counted_offset(&consumer.state()), Some(BATCH[1]));
}

#[tokio::test(start_paused = true)]
async fn given_manual_or_on_read_when_marking_should_refuse_it() {
    for commit in [CommitPolicy::Manual, CommitPolicy::OnRead] {
        let (consumer, _cluster) = consumer_without_reader(&[POLLED_PARTITION], |builder| {
            builder.poll_options(auto_options(commit))
        })
        .await;
        let checkpoint = captured_checkpoint(&consumer, POLLED_PARTITION, DELIVERED);

        assert_eq!(
            consumer.mark(checkpoint),
            Err(IggyError::InvalidCommand),
            "{commit:?}"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn given_auto_commit_after_processing_when_shutting_down_should_store_the_last_yielded_message()
 {
    let (mut consumer, cluster) = reading_consumer(auto(CommitAfter::Processing), &[&BATCH]).await;
    for _ in BATCH {
        next_message(&mut consumer).await;
    }

    consumer.shutdown().await.unwrap();

    assert_eq!(stored_offsets(&cluster), [(POLLED_PARTITION, BATCH[2])]);
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(BATCH[2])
    );
}

#[tokio::test(start_paused = true)]
async fn given_auto_commit_on_each_message_when_the_stream_yields_should_store_the_yielded_message()
{
    let (mut consumer, cluster) = reading_consumer(EACH_MESSAGE, &[&BATCH]).await;

    let yielded = next_message(&mut consumer).await;

    eventually("the store task stores the counted message", || {
        stored_offsets(&cluster) == [(POLLED_PARTITION, yielded.message.header.offset)]
    })
    .await;
}

#[tokio::test(start_paused = true)]
async fn given_on_read_when_shutting_down_after_a_partial_yield_should_move_the_offset_back_to_the_last_yielded_message()
 {
    const READ: [u64; 4] = [0, 1, 2, 3];
    const LAST_YIELDED: u64 = 1;
    let (mut consumer, cluster) = committing_consumer(READ[0]).await;
    script_primary(&cluster, FETCH_MESSAGES_CODE, [reply_of(&READ)]);
    for offset in 0..=LAST_YIELDED {
        assert_eq!(
            next_message(&mut consumer).await.message.header.offset,
            offset
        );
    }
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(READ[3]),
        "the server stored the end of the read"
    );

    consumer.shutdown().await.unwrap();

    assert_eq!(stored_offsets(&cluster), [(POLLED_PARTITION, LAST_YIELDED)]);
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(LAST_YIELDED)
    );
}

/// A close cancels a committing fetch that waits on the server, and the one reply to the cancel
/// tells whether the server stored.
#[tokio::test(start_paused = true)]
async fn given_on_read_when_shutting_down_with_a_parked_fetch_should_cancel_it_and_rewind_what_it_stored()
 {
    const FIRST: u64 = 5;
    const MAX_WAIT: Duration = Duration::from_secs(30);
    for (case, answer, stored) in [
        (
            "cancel won",
            Answer::Refuse(IggyError::TransientNotAccepted),
            Vec::new(),
        ),
        (
            "store won",
            reply_of(&[FIRST, FIRST + 1]),
            vec![(POLLED_PARTITION, FIRST - 1)],
        ),
    ] {
        let (client, cluster) = connect_to_three_replicas().await;
        answer_lookups(&cluster);
        script_primary(
            &cluster,
            POLL_MESSAGES_DEFERRED_CODE,
            [poll_reply_of(&[FIRST])],
        );
        let mut consumer = builder_on(client, standalone())
            .partitions([POLLED_PARTITION])
            .poll_options(PollOptions {
                commit: CommitPolicy::OnRead,
                ..PollOptions::wait(IggyDuration::from(MAX_WAIT))
            })
            .build();
        consumer.init().await.unwrap();
        script_primary(&cluster, FETCH_MESSAGES_CODE, [answer]);
        cluster.hold(FETCH_MESSAGES_CODE);
        start_fetch(&mut consumer, &cluster).await;
        let started = Instant::now();
        let shutdown = tokio::spawn(async move { consumer.shutdown().await });

        eventually("the close cancelled the parked fetch", || {
            cluster.count(CANCEL_DEFERRED_REQUEST_CODE) == 1
        })
        .await;
        cluster.release(FETCH_MESSAGES_CODE);
        shutdown.await.unwrap().unwrap();

        assert!(
            started.elapsed() < MAX_WAIT,
            "{case}: the close took {:?}",
            started.elapsed()
        );
        assert_eq!(stored_offsets(&cluster), stored, "{case}");
    }
}

#[tokio::test(start_paused = true)]
async fn given_on_read_when_the_application_stores_an_offset_ahead_should_read_on_after_it_and_keep_it_at_shutdown()
 {
    const READ: [u64; 2] = [0, 1];
    const SKIPPED_TO: u64 = 7;
    let (mut consumer, cluster) = committing_consumer(READ[0]).await;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&READ), reply_of(&[SKIPPED_TO + 1, SKIPPED_TO + 2])],
    );
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        READ[0]
    );

    consumer
        .store_offset(SKIPPED_TO, Some(POLLED_PARTITION))
        .await
        .unwrap();

    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        SKIPPED_TO + 1,
        "the messages up to the stored offset are never delivered"
    );
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    let after_store = FetchMessagesRequest::decode_from(&fetches.last().unwrap().body).unwrap();
    assert_eq!(
        after_store.targets[0].strategy,
        WirePollingStrategy::offset(SKIPPED_TO + 1),
        "the read after the store starts after the stored offset"
    );
    consumer.shutdown().await.unwrap();
    assert_eq!(
        stored_offsets(&cluster),
        [
            (POLLED_PARTITION, SKIPPED_TO),
            (POLLED_PARTITION, SKIPPED_TO + 1)
        ],
        "the close moves the offset back to the last yielded message, after the store"
    );
}

/// The close rewinds after the stores that it waited for, so a store that starts later fails as
/// a store of a closed consumer and writes nothing beside the rewind.
#[tokio::test(start_paused = true)]
async fn given_on_read_when_a_store_starts_after_the_shutdown_should_fail_and_send_nothing() {
    let (mut consumer, cluster) = committing_consumer(0).await;
    let state = consumer.state();
    consumer.shutdown().await.unwrap();

    let stored = state
        .store_offset(STORED_OFFSET, Some(POLLED_PARTITION))
        .await;

    assert_eq!(stored, Err(IggyError::InvalidConfiguration));
    assert_eq!(stored_offsets(&cluster), Vec::<(u32, u64)>::new());
}

/// The close refuses each new store from its start, also while it waits for a store on the
/// wire. So a store of another partition that starts then fails as a store of a closed consumer
/// and writes nothing beside the rewind.
#[tokio::test(start_paused = true)]
async fn given_on_read_and_a_store_on_the_wire_when_another_store_starts_after_the_shutdown_started_should_fail_and_send_nothing()
 {
    const OTHER_PARTITION: u32 = 0;
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    let mut consumer = builder_on(client, standalone())
        .partitions([OTHER_PARTITION, POLLED_PARTITION])
        .poll_options(PollOptions {
            commit: CommitPolicy::OnRead,
            ..PollOptions::default()
        })
        .build();
    consumer.init().await.unwrap();
    let state = consumer.state();
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let on_the_wire = state.clone();
    let first = tokio::spawn(async move {
        on_the_wire
            .store_offset(STORED_OFFSET, Some(POLLED_PARTITION))
            .await
    });
    eventually("the first store arrives", || {
        cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
    })
    .await;
    let mut shutdown = pin!(consumer.shutdown());
    assert!(
        futures::poll!(&mut shutdown).is_pending(),
        "the shutdown waits for the store on the wire"
    );

    let second = timeout(
        POLL_TIMEOUT,
        state.store_offset(LOWER_OFFSET, Some(OTHER_PARTITION)),
    )
    .await;
    cluster.release(STORE_CONSUMER_OFFSET_CODE);

    assert_eq!(second, Ok(Err(IggyError::InvalidConfiguration)));
    assert_eq!(first.await.unwrap(), Ok(()));
    assert_eq!(shutdown.await, Ok(()));
    assert_eq!(
        stored_offsets(&cluster),
        [(POLLED_PARTITION, STORED_OFFSET)]
    );
}

/// A store that the application stops polling before its write starts cannot hold the close.
/// The close goes on without it, and the store fails once it is polled again, so it writes
/// nothing beside the rewind.
#[tokio::test(start_paused = true)]
async fn given_on_read_and_a_store_left_unpolled_before_its_write_when_shutting_down_should_not_wait_for_it_and_fail_it_without_a_write()
 {
    let (mut consumer, cluster) = committing_consumer(0).await;
    let state = consumer.state();
    cluster.hold(GET_CONSUMER_OFFSET_CODE);
    let lookups = cluster.count(GET_CONSUMER_OFFSET_CODE);
    let mut store = pin!(state.store_offset(STORED_OFFSET, Some(POLLED_PARTITION)));
    timeout(TEST_BUDGET, async {
        while cluster.count(GET_CONSUMER_OFFSET_CODE) == lookups {
            assert!(futures::poll!(&mut store).is_pending());
            yield_now().await;
        }
    })
    .await
    .unwrap();

    let shut_down = timeout(POLL_TIMEOUT, consumer.shutdown()).await;
    cluster.release(GET_CONSUMER_OFFSET_CODE);
    let stored = store.await;

    assert_eq!(
        shut_down,
        Ok(Ok(())),
        "the shutdown goes on without a store that nothing polls"
    );
    assert_eq!(stored, Err(IggyError::InvalidConfiguration));
    assert_eq!(stored_offsets(&cluster), Vec::<(u32, u64)>::new());
}

/// The start of the shutdown ends the retries of the read for the owner of a commit refused as
/// not owned. So the commit fails with that refusal and does not go again beside the close.
#[tokio::test(start_paused = true)]
async fn given_a_commit_whose_read_for_the_owner_is_refused_for_now_when_the_shutdown_starts_should_fail_with_the_refusal_and_store_nothing_more()
 {
    /// Far more transient refusals than the driver retries before the shutdown starts: it
    /// waits up to a second before each retry.
    const REFUSED_READS: usize = 64;
    let (mut consumer, cluster) = reading_consumer(CommitPolicy::Manual, &[&BATCH]).await;
    let checkpoint = next_message(&mut consumer).await.checkpoint();
    script_primary(
        &cluster,
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::ConsumerGroupPartitionNotOwned(
            0,
            POLLED_PARTITION,
        ))],
    );
    // A commit that read on for the owner would get the served read and go again.
    script_primary(
        &cluster,
        POLL_MESSAGES_DEFERRED_CODE,
        repeat_n(
            Answer::Refuse(IggyError::TransientNotAccepted),
            REFUSED_READS,
        )
        .chain([poll_reply_of(&[BATCH[0]])]),
    );
    let reads = cluster.count(POLL_MESSAGES_DEFERRED_CODE);
    let state = consumer.state();
    let commit = tokio::spawn(async move { state.commit(checkpoint).await });
    eventually("the read for the owner arrives", || {
        cluster.count(POLL_MESSAGES_DEFERRED_CODE) > reads
    })
    .await;

    let shut_down = consumer.shutdown().await;
    let committed = commit.await.unwrap();

    assert_eq!(shut_down, Ok(()));
    assert!(
        matches!(
            committed,
            Err(IggyError::ConsumerGroupPartitionNotOwned(..))
        ),
        "{committed:?}"
    );
    assert_eq!(stored_offsets(&cluster), [(POLLED_PARTITION, BATCH[0])]);
}

/// A restart resumes at the sought offset, because the seek stored the one before it.
#[tokio::test(start_paused = true)]
async fn given_on_read_when_seeking_to_an_offset_should_store_the_offset_before_it_and_read_from_it()
 {
    const SOUGHT: u64 = 7;
    let (mut consumer, cluster) = committing_consumer(0).await;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&[0, 1]), reply_of(&[SOUGHT, SOUGHT + 1])],
    );
    assert_eq!(next_message(&mut consumer).await.message.header.offset, 0);

    consumer
        .seek(POLLED_PARTITION, PollingStrategy::offset(SOUGHT))
        .await
        .unwrap();

    assert_eq!(
        stored_offsets(&cluster),
        [(POLLED_PARTITION, SOUGHT - 1)],
        "the seek stores the offset before its start"
    );
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        SOUGHT,
        "the rest of the held batch is dropped"
    );
    let fetches = cluster.received(FETCH_MESSAGES_CODE);
    let after_seek = FetchMessagesRequest::decode_from(&fetches.last().unwrap().body).unwrap();
    assert_eq!(
        after_seek.targets[0].strategy,
        WirePollingStrategy::offset(SOUGHT),
        "the read after the seek starts at the sought offset"
    );
    consumer.shutdown().await.unwrap();
    assert_eq!(
        stored_offsets(&cluster),
        [(POLLED_PARTITION, SOUGHT - 1), (POLLED_PARTITION, SOUGHT)],
        "the close moves the offset back to the last yielded message"
    );
}

#[tokio::test(start_paused = true)]
async fn given_on_read_when_a_seek_store_is_refused_should_fail_the_seek_and_keep_the_position() {
    let (mut consumer, cluster) = committing_consumer(0).await;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&[0, 1]), reply_of(&[0])],
    );
    assert_eq!(next_message(&mut consumer).await.message.header.offset, 0);

    script_primary(
        &cluster,
        STORE_CONSUMER_OFFSET_CODE,
        [Answer::Refuse(IggyError::Unauthorized)],
    );
    assert_eq!(
        consumer
            .seek(POLLED_PARTITION, PollingStrategy::offset(7))
            .await,
        Err(IggyError::Unauthorized),
        "a refused store fails the seek"
    );
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        1,
        "a failed seek keeps the held batch and the position"
    );

    consumer
        .seek(POLLED_PARTITION, PollingStrategy::first())
        .await
        .unwrap();
    assert_eq!(
        stored_offsets(&cluster).len(),
        1,
        "a seek to the first offset stores nothing"
    );
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        0,
        "the read after the seek starts at the first offset"
    );
}

#[tokio::test(start_paused = true)]
async fn given_on_read_when_shutting_down_before_a_yield_should_rewind_before_the_queued_batch() {
    const PARTITION_START: u64 = 0;
    const LATER_START: u64 = 5;
    for first in [LATER_START, PARTITION_START] {
        let (mut consumer, cluster) = committing_consumer(first).await;
        script_primary(
            &cluster,
            FETCH_MESSAGES_CODE,
            [reply_of(&[first, first + 1])],
        );
        start_fetch(&mut consumer, &cluster).await;
        // The server stored the offset of the queued batch.
        script_primary(
            &cluster,
            GET_CONSUMER_OFFSET_CODE,
            [lookup_answer(POLLED_PARTITION, Some(first + 1))],
        );

        consumer.shutdown().await.unwrap();

        if let Some(before) = first.checked_sub(1) {
            assert_eq!(stored_offsets(&cluster), [(POLLED_PARTITION, before)]);
            assert_eq!(deleted_partitions(&cluster), Vec::<u32>::new());
        } else {
            assert_eq!(stored_offsets(&cluster), Vec::<(u32, u64)>::new());
            assert_eq!(
                deleted_partitions(&cluster),
                [POLLED_PARTITION],
                "no offset comes before the start of the partition"
            );
        }
    }
}

/// The server can have committed the batch of a lost reply, so the shutdown stores the
/// delivered offset again, and the lost reply ends nothing.
#[tokio::test(start_paused = true)]
async fn given_a_lost_committing_fetch_when_shutting_down_should_store_the_delivered_offset_again()
{
    let (mut consumer, cluster) = committing_consumer(DELIVERED).await;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [
            reply_of(&[DELIVERED]),
            Answer::Refuse(IggyError::TransientNotCommitted),
        ],
    );
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        DELIVERED
    );
    let read_on = timeout(TEST_BUDGET, consumer.next()).await;
    assert!(read_on.is_err(), "a lost reply is no error: {read_on:?}");
    assert!(cluster.count(FETCH_MESSAGES_CODE) >= 2);

    consumer.shutdown().await.unwrap();

    assert_eq!(stored_offsets(&cluster), [(POLLED_PARTITION, DELIVERED)]);
    assert_eq!(deleted_partitions(&cluster), Vec::<u32>::new());
}

#[tokio::test(start_paused = true)]
async fn given_a_committing_fetch_that_outlasts_the_drain_timeout_when_shutting_down_should_wait_for_it_and_store_the_delivered_offset_again()
 {
    const REPLY_DELAY: Duration = Duration::from_millis(100);
    let (mut consumer, cluster) = committing_consumer(DELIVERED).await;
    consumer.offset_drain_timeout = IggyDuration::new(POLL_RETRY_INTERVAL);
    assert!(REPLY_DELAY > consumer.offset_drain_timeout.get_duration());
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&[DELIVERED]), reply_of(&[DELIVERED + 1])],
    );
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        DELIVERED
    );
    cluster.hold(FETCH_MESSAGES_CODE);
    start_fetch(&mut consumer, &cluster).await;
    let started = Instant::now();

    let (shut_down, ()) = tokio::join!(consumer.shutdown(), async {
        sleep(REPLY_DELAY).await;
        cluster.release(FETCH_MESSAGES_CODE);
    });

    shut_down.unwrap();
    assert!(started.elapsed() >= REPLY_DELAY);
    assert_eq!(
        stored_offsets(&cluster),
        [(POLLED_PARTITION, DELIVERED)],
        "the server committed a batch that the application never got"
    );
    assert_eq!(
        consumer.get_last_stored_offset(POLLED_PARTITION),
        Some(DELIVERED)
    );
}

/// Records the counted offset of its partition when its handler starts, and stops the
/// consumption after `last`.
struct RecordCounted {
    state: IggyConsumerState,
    last: u64,
    counted: Mutex<Vec<Option<u64>>>,
    shutdown: Mutex<Option<oneshot::Sender<()>>>,
}

impl MessageConsumer for RecordCounted {
    fn consume(
        &self,
        received: ReceivedMessage,
    ) -> impl Future<Output = Result<(), IggyError>> + Send {
        self.counted
            .lock()
            .unwrap()
            .push(counted_offset(&self.state));
        if received.message.header.offset == self.last {
            self.shutdown
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
        }
        ready(Ok(()))
    }
}

/// Fails the handler of the message at its offset.
struct FailAt(u64);

impl MessageConsumer for FailAt {
    fn consume(
        &self,
        received: ReceivedMessage,
    ) -> impl Future<Output = Result<(), IggyError>> + Send {
        if received.message.header.offset == self.0 {
            return ready(Err(IggyError::Error));
        }
        ready(Ok(()))
    }
}

/// A consumer of `partitions` on a client of `connect_to_three_replicas`, without a reader. Each
/// partition has a generation, as a reader of it gives it, so the consumer commits its own
/// checkpoints. `partitions` is sorted.
async fn consumer_without_reader(
    partitions: &[u32],
    configure: impl FnOnce(IggyConsumerBuilder) -> IggyConsumerBuilder,
) -> (IggyConsumer, Arc<FakeCluster>) {
    let (client, cluster) = connect_to_three_replicas().await;
    let consumer =
        configure(builder_on(client, standalone()).partitions(partitions.iter().copied())).build();
    start_generations(&consumer, partitions);
    (consumer, cluster)
}

/// A read from the old position would store its end over the stored offset, so no read of the
/// partition starts while the store is on the wire, and the first read after it starts after the
/// stored offset.
#[tokio::test(start_paused = true)]
async fn given_on_read_and_demand_when_the_application_stores_an_offset_should_start_no_read_until_the_store_ends()
 {
    const READ: [u64; 1] = [0];
    const STORED: u64 = 7;
    let (mut consumer, cluster) = committing_consumer(READ[0]).await;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&READ), reply_of(&[STORED + 1])],
    );
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        READ[0]
    );
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let reads_before = cluster.count(FETCH_MESSAGES_CODE);
    let state = consumer.state();
    let store =
        tokio::spawn(async move { state.store_offset(STORED, Some(POLLED_PARTITION)).await });
    eventually("the store arrives", || {
        cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
    })
    .await;

    // The cancelled call leaves demand behind, which the hold keeps from reading.
    let waited = timeout(POLL_TIMEOUT, consumer.next()).await;
    assert!(
        waited.is_err(),
        "no message arrives while the store is on the wire"
    );
    assert_eq!(
        cluster.count(FETCH_MESSAGES_CODE),
        reads_before,
        "no read of the partition starts while the store is on the wire"
    );
    cluster.release(STORE_CONSUMER_OFFSET_CODE);
    assert_eq!(store.await.unwrap(), Ok(()));
    eventually("a read follows the store", || {
        cluster.count(FETCH_MESSAGES_CODE) > reads_before
    })
    .await;
    let after_store = FetchMessagesRequest::decode_from(
        &cluster.received(FETCH_MESSAGES_CODE)[reads_before].body,
    )
    .unwrap();
    assert_eq!(
        after_store.targets[0].strategy,
        WirePollingStrategy::offset(STORED + 1),
        "the first read after the store starts after the stored offset"
    );
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        STORED + 1
    );
    consumer.shutdown().await.unwrap();
}

/// Starts a generation of each of the sorted `partitions`, as a reader of them does.
fn start_generations(consumer: &IggyConsumer, partitions: &[u32]) {
    consumer.state.progress.assign(partitions, &[]);
}

/// A checkpoint at `offset` that `consumer` delivered in the current generation of `partition`.
fn captured_checkpoint(consumer: &IggyConsumer, partition: u32, offset: u64) -> Checkpoint {
    let progress = &consumer.state.progress;
    let generation = progress.generation(partition).unwrap();
    Checkpoint::stamped(
        partition,
        offset,
        CAPTURED,
        Some(progress.stamp(generation)),
    )
}

/// `CommitPolicy::Auto` that counts `after`, and stores only at the close or the shutdown.
fn auto(after: CommitAfter) -> CommitPolicy {
    CommitPolicy::Auto(AutoCommit {
        interval: NonZeroIggyDuration::new(NEVER).ok(),
        every: None,
        after,
    })
}

/// The default options of a consumer with `commit`.
fn auto_options(commit: CommitPolicy) -> PollOptions {
    PollOptions {
        commit,
        ..PollOptions::wait(IggyDuration::ONE_SECOND)
    }
}

/// The offset of the latest counted message of `POLLED_PARTITION`.
fn counted_offset(state: &IggyConsumerState) -> Option<u64> {
    state
        .progress
        .last_counted(POLLED_PARTITION)
        .map(|checkpoint| checkpoint.offset())
}

#[tokio::test(start_paused = true)]
async fn given_on_read_when_partition_returns_with_other_member_progress_and_shutting_down_should_not_rewind_over_it()
 {
    const OLD_OWNER: PartitionContext = PartitionContext {
        owner_generation: 1,
        ..CAPTURED
    };
    const NEW_OWNER: PartitionContext = PartitionContext {
        owner_generation: 3,
        metadata_op: 9,
        ..CAPTURED
    };
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    let metadata_primary = endpoint(0);
    cluster.script(
        &metadata_primary,
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_consumer_group(), 64),
    );
    cluster.script(
        &metadata_primary,
        SYNC_CONSUMER_GROUP_CODE,
        repeat_n(assignment(1, vec![POLLED_PARTITION]), 64),
    );
    let mut section = served(POLLED_PARTITION, &[0, 1], 2);
    section.0.context = OLD_OWNER;
    script_primary(
        &cluster,
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(POLLED_PARTITION, &[0], OLD_OWNER)],
    );
    script_primary(&cluster, FETCH_MESSAGES_CODE, [fetch_of(&[section])]);
    cluster.install_owner(OLD_OWNER);
    let mut consumer = builder_on(client, group())
        .poll_options(PollOptions {
            commit: CommitPolicy::OnRead,
            ..PollOptions::wait(IggyDuration::ONE_SECOND)
        })
        .build();
    consumer.init().await.unwrap();
    assert_eq!(next_message(&mut consumer).await.message.header.offset, 0);

    // Partition moves to another member (which stores offset 9) and returns with NEW_OWNER.
    cluster.install_owner(NEW_OWNER);
    script_primary(
        &cluster,
        POLL_MESSAGES_DEFERRED_CODE,
        [polled_answer_in(POLLED_PARTITION, &[], NEW_OWNER)],
    );
    script_primary(
        &cluster,
        GET_CONSUMER_OFFSET_CODE,
        [lookup_answer(POLLED_PARTITION, Some(9))],
    );

    let _: Option<()> = consumer.shutdown().await.ok();

    let stores_under_new_owner: Vec<_> = cluster
        .received(STORE_CONSUMER_OFFSET_CODE)
        .into_iter()
        .filter(|req| {
            req.header.owner_generation == NEW_OWNER.owner_generation
                || req.header.owner_generation == 0
        })
        .collect();
    assert!(
        stores_under_new_owner.is_empty(),
        "shutdown must not overwrite another member's offset 9 under the new owner: {stores_under_new_owner:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_auto_commit_with_slow_store_past_drain_timeout_when_shutting_down_should_report_error_and_leave_partition_unblocked()
 {
    const REPLY_DELAY: Duration = Duration::from_secs(8);
    const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);
    let builder_on_shared = |client: IggyRwLock<ClientWrapper>, consumer: Consumer| {
        IggyConsumerBuilder::new(
            client,
            "consumer".to_owned(),
            consumer,
            Identifier::numeric(1).unwrap(),
            Identifier::numeric(1).unwrap(),
            None,
        )
        .polling_retry_interval(NonZeroIggyDuration::new(POLL_RETRY_INTERVAL).unwrap())
    };
    for in_background in [false, true] {
        let (client, cluster) = connect_to_three_replicas().await;
        answer_lookups(&cluster);
        let client_ref = IggyRwLock::new(ClientWrapper::Tcp(client));
        script_primary(
            &cluster,
            FETCH_MESSAGES_CODE,
            [reply_of(&[0]), Answer::Silence],
        );
        let policy = if in_background {
            EACH_MESSAGE
        } else {
            auto(CommitAfter::Delivery)
        };
        let mut consumer = builder_on_shared(client_ref.clone(), standalone())
            .partitions([POLLED_PARTITION])
            .polling_strategy(PollingStrategy::first())
            .poll_options(auto_options(policy))
            .offset_drain_timeout(IggyDuration::new(DRAIN_TIMEOUT))
            .build();
        consumer.init().await.unwrap();
        cluster.hold(STORE_CONSUMER_OFFSET_CODE);
        assert_eq!(next_message(&mut consumer).await.message.header.offset, 0);
        if in_background {
            eventually("background auto store sent", || {
                cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
            })
            .await;
        }

        let shut_down = consumer.shutdown().await;
        assert!(
            shut_down.is_err(),
            "in_background={in_background}: shutdown must not return Ok for a store that timed out"
        );

        sleep(REPLY_DELAY).await;
        cluster.release(STORE_CONSUMER_OFFSET_CODE);

        // A replacement consumer on the same client must be able to read the partition without
        // hitting PartitionLaneBlocked.
        answer_lookups(&cluster);
        script_primary(
            &cluster,
            FETCH_MESSAGES_CODE,
            [reply_of(&[1]), Answer::Silence],
        );
        let mut replacement = builder_on_shared(client_ref, standalone())
            .partitions([POLLED_PARTITION])
            .polling_strategy(PollingStrategy::next())
            .poll_options(PollOptions::wait(IggyDuration::ONE_SECOND))
            .build();
        replacement.init().await.unwrap();
        let next = timeout(TEST_BUDGET, replacement.next())
            .await
            .expect("replacement consumer must read without lane block")
            .unwrap();
        assert!(
            next.is_ok(),
            "in_background={in_background}: replacement consumer hit lane block: {next:?}"
        );
        replacement.shutdown().await.unwrap();
    }
}

#[tokio::test(start_paused = true)]
async fn given_zero_offset_drain_timeout_when_shutting_down_with_pending_auto_commit_should_skip_drain_and_return_ok()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    let client_ref = IggyRwLock::new(ClientWrapper::Tcp(client));
    answer_lookups(&cluster);
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&[0]), Answer::Silence],
    );
    let mut consumer = IggyConsumerBuilder::new(
        client_ref,
        "consumer".to_owned(),
        standalone(),
        Identifier::numeric(1).unwrap(),
        Identifier::numeric(1).unwrap(),
        None,
    )
    .partitions([POLLED_PARTITION])
    .polling_strategy(PollingStrategy::first())
    .poll_options(auto_options(auto(CommitAfter::Delivery)))
    .offset_drain_timeout(IggyDuration::from(Duration::ZERO))
    .build();
    consumer.init().await.unwrap();
    assert_eq!(next_message(&mut consumer).await.message.header.offset, 0);

    consumer.shutdown().await.unwrap();
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_zero_drain_when_processing_the_last_message_should_not_trigger_an_automatic_store() {
    let policy = CommitPolicy::Auto(AutoCommit {
        interval: None,
        every: Some(CommitEvery::Message),
        after: CommitAfter::Processing,
    });
    let (mut consumer, cluster) = reading_consumer(policy, &[&BATCH]).await;
    consumer.offset_drain_timeout = IggyDuration::from(Duration::ZERO);
    let state = consumer.state();
    next_message(&mut consumer).await;
    consumer.shutdown().await.unwrap();
    assert_eq!(counted_offset(&state), None);
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 0);
}

#[tokio::test(start_paused = true)]
async fn given_a_stalled_group_store_when_dropping_should_reserve_time_to_leave() {
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    cluster.script(
        &endpoint(0),
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_consumer_group(), 64),
    );
    cluster.script(
        &endpoint(0),
        SYNC_CONSUMER_GROUP_CODE,
        repeat_n(assignment(1, vec![POLLED_PARTITION]), 64),
    );
    let owner = PartitionContext {
        owner_generation: 1,
        ..CAPTURED
    };
    cluster.install_owner(owner);
    let mut section = served(POLLED_PARTITION, &[0], 1);
    section.0.context = owner;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [fetch_of(&[section]), Answer::Silence],
    );
    let mut consumer = builder_on(client, group())
        .polling_strategy(PollingStrategy::first())
        .poll_options(auto_options(auto(CommitAfter::Delivery)))
        .build();
    consumer.init().await.unwrap();
    assert_eq!(next_message(&mut consumer).await.message.header.offset, 0);
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let deadline = Instant::now() + Duration::from_secs(2);
    consumer.flush_counted_and_leave(deadline).await;
    assert!(Instant::now() <= deadline);
    assert_eq!(cluster.count(STORE_CONSUMER_OFFSET_CODE), 1);
    assert_eq!(cluster.count(LEAVE_CONSUMER_GROUP_CODE), 1);
}

#[tokio::test(start_paused = true)]
async fn given_an_unbounded_drain_when_shutting_down_should_flush_counted_offsets() {
    let (mut consumer, cluster) = reading_consumer(auto(CommitAfter::Processing), &[&BATCH]).await;
    consumer.offset_drain_timeout = IggyDuration::new(Duration::MAX);
    next_message(&mut consumer).await;
    consumer.shutdown().await.unwrap();
    assert_eq!(stored_offsets(&cluster), [(POLLED_PARTITION, BATCH[0])]);
}

#[tokio::test(start_paused = true)]
async fn given_an_on_read_store_when_the_assignment_returns_before_its_reply_should_ignore_the_old_position()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    let consumer = builder_on(client, group())
        .poll_options(auto_options(CommitPolicy::OnRead))
        .build();
    let state = consumer.state();
    let progress = &state.progress;
    progress.assign(&[POLLED_PARTITION], &[]);
    let checkpoint = captured_checkpoint(&consumer, POLLED_PARTITION, DELIVERED);
    progress.deliver(&Checkpoint::stamped(
        POLLED_PARTITION,
        DELIVERED,
        PartitionContext {
            owner_generation: 1,
            ..CAPTURED
        },
        checkpoint.stamp(),
    ));
    cluster.hold(STORE_CONSUMER_OFFSET_CODE);
    let reassign = async {
        eventually("store sent", || {
            cluster.count(STORE_CONSUMER_OFFSET_CODE) == 1
        })
        .await;
        progress.assign(&[], &[]);
        progress.assign(&[POLLED_PARTITION], &[]);
        cluster.release(STORE_CONSUMER_OFFSET_CODE);
    };
    let (result, ()) = tokio::join!(
        state.store_offset(STORED_OFFSET, Some(POLLED_PARTITION)),
        reassign
    );
    result.unwrap();
    assert_eq!(progress.take_seeks(), []);
    assert!(progress.last_committed(POLLED_PARTITION).is_none());
}
