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

//! The polling and lifecycle tests of the consumer.

use std::convert::identity;
use std::future::ready;
use std::iter::repeat_n;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};

use bytes::Bytes;
use futures::future::lazy;
use futures::{Stream, StreamExt};
use iggy_binary_protocol::codes::{
    FETCH_MESSAGES_CODE, GET_CONSUMER_GROUP_CODE, GET_STREAM_CODE, GET_TOPIC_CODE,
    JOIN_CONSUMER_GROUP_CODE, POLL_MESSAGES_DEFERRED_CODE, STORE_CONSUMER_OFFSET_CODE,
    SYNC_CONSUMER_GROUP_CODE,
};
use iggy_binary_protocol::primitives::polling_strategy::WirePollingStrategy;
use iggy_binary_protocol::requests::messages::{DeferredPollMessagesRequest, FetchMessagesRequest};
use iggy_binary_protocol::{PartitionContext, WireDecode};
use iggy_common::locking::IggyRwLockFn;
use iggy_common::{
    Aes256GcmEncryptor, AutoCommit, BinaryTransport, Checkpoint, Client, CommitAfter, CommitEvery,
    CommitPolicy, Consumer, ConsumerGroupClient, ConsumerOffsetClient, DiagnosticEvent,
    EncryptorKind, Identifier, IggyError, NonZeroIggyDuration, PollOptions, PollingKind,
    PollingStrategy, TcpClientReconnectionConfig, group_cache_key,
};
use tokio::sync::{Notify, oneshot};
use tokio::time::{Instant, sleep, timeout};

use super::{
    LevelReports, POLL_RETRY_INTERVAL, POLL_TIMEOUT, POLLED_PARTITION, answer_lookups, assignment,
    builder_for, builder_on, committing_consumer, connect_to_three_replicas,
    connect_to_three_replicas_with, existing_consumer_group, fetch_of, group, next_message,
    poll_reply_of, reading_consumer, reply_of, script_primary, standalone,
};
use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::consumer::{IggyConsumer, ReceivedMessage};
use crate::clients::consumer_builder::IggyConsumerBuilder;
use crate::clients::reader::ReadError;
use crate::clients::reader::fixtures::{CONTEXT, refused, served};
use crate::consumer_ext::{IggyConsumerMessageExt, MessageConsumer};
use crate::links::fake_cluster::{Answer, FakeCluster, TEST_BUDGET, endpoint, eventually};
use crate::links::{OPERATION_TIMEOUT, ReconnectPolicy};
use crate::tcp::tcp_client::TcpClient;

const METADATA_PRIMARY: u8 = 0;
const INIT_RETRIES: u32 = 2;
const INIT_RETRY_INTERVAL: NonZeroIggyDuration = NonZeroIggyDuration::ONE_SECOND;
/// How many retry intervals a slow topic lookup takes, below the operation timeout.
const SLOW_LOOKUP_INTERVALS: u32 = 3;
/// The other partition of the topic of `connect_to_three_replicas`.
const OTHER_PARTITION: u32 = 0;
const OTHER_GROUP: u32 = 2;
const FIRST_GENERATION: u64 = 1;
const NEXT_GENERATION: u64 = 2;
/// More assignment refreshes than a test lives through.
const GROUP_REFRESHES: usize = 64;
/// The commit of each scripted metadata reply.
const COMMIT_OP: u64 = 1;
/// A prefetch below one batch, which leaves the reader one slot.
const ONE_SLOT: u32 = 1;
const OFFSET: u64 = 5;
/// The message that the consumer yielded before the read under test.
const DELIVERED: u64 = 11;
const BATCH: [u64; 3] = [10, 11, 12];
const STORED_OFFSET: u64 = 4;
const CONTINUED_AT: u64 = 3;
const NTH: u32 = 2;
const ENCRYPTION_KEY: [u8; 32] = [1; 32];
/// The stream lookups of an `init` that stops before any request, and of one that reaches the
/// server.
const NO_LOOKUP: usize = 0;
const ONE_LOOKUP: usize = 1;

/// Fails the test on any message.
struct RejectMessages;

impl MessageConsumer for RejectMessages {
    fn consume(&self, _: ReceivedMessage) -> impl Future<Output = Result<(), IggyError>> + Send {
        lazy(|_| -> Result<(), IggyError> { panic!("no message may reach the handler") })
    }
}

/// Records the offset of each message. Built with [`Self::until`], it stops the consumption
/// after the message at `last`.
#[derive(Default)]
struct RecordMessages {
    offsets: Mutex<Vec<u64>>,
    stop_after: Mutex<Option<(u64, oneshot::Sender<()>)>>,
}

impl RecordMessages {
    fn until(last: u64) -> (Self, oneshot::Receiver<()>) {
        let (shutdown, receiver) = oneshot::channel();
        let handler = Self {
            offsets: Mutex::default(),
            stop_after: Mutex::new(Some((last, shutdown))),
        };
        (handler, receiver)
    }

    fn offsets(&self) -> Vec<u64> {
        self.offsets.lock().unwrap().clone()
    }
}

impl MessageConsumer for RecordMessages {
    fn consume(
        &self,
        received: ReceivedMessage,
    ) -> impl Future<Output = Result<(), IggyError>> + Send {
        let offset = received.message.header.offset;
        self.offsets.lock().unwrap().push(offset);
        let mut stop_after = self.stop_after.lock().unwrap();
        if stop_after.as_ref().is_some_and(|(last, _)| *last == offset) {
            let (_, shutdown) = stop_after.take().unwrap();
            shutdown.send(()).unwrap();
        }
        ready(Ok(()))
    }
}

#[tokio::test(start_paused = true)]
async fn given_a_blocked_poll_when_consuming_callbacks_should_return_the_retained_operation() {
    let (mut consumer, cluster) = committing_consumer(DELIVERED).await;
    script_primary(
        &cluster,
        STORE_CONSUMER_OFFSET_CODE,
        [
            Answer::Refuse(IggyError::TransientNotCommitted),
            Answer::Refuse(IggyError::RequestTooOld),
        ],
    );
    let stored = consumer
        .client
        .read()
        .await
        .store_consumer_offset(
            &standalone(),
            consumer.stream(),
            consumer.topic(),
            Some(POLLED_PARTITION),
            STORED_OFFSET,
        )
        .await;
    let store = cluster.received(STORE_CONSUMER_OFFSET_CODE)[0]
        .header
        .request;
    assert_eq!(stored, Err(IggyError::OperationUncertain(store)));
    let (_shutdown, receiver) = oneshot::channel();

    let blocked = timeout(
        TEST_BUDGET,
        consumer.consume_messages(&RejectMessages, receiver),
    )
    .await
    .unwrap();

    assert_eq!(
        blocked,
        Err(ReadError::new(
            Some(POLLED_PARTITION),
            IggyError::PartitionLaneBlocked(POLLED_PARTITION, store)
        ))
    );

    let (mut consumer, cluster) = committing_consumer(DELIVERED).await;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [
            reply_of(&[DELIVERED]),
            Answer::Refuse(IggyError::TransientNotCommitted),
        ],
    );
    let handler = RecordMessages::default();
    let (_shutdown, receiver) = oneshot::channel();

    let lost = timeout(TEST_BUDGET, consumer.consume_messages(&handler, receiver)).await;

    assert!(
        lost.is_err(),
        "the reader reads on after a lost reply, so the loop goes on: {lost:?}"
    );
    assert!(cluster.count(FETCH_MESSAGES_CODE) >= 2);
    assert_eq!(handler.offsets(), [DELIVERED]);
}

/// `HistoryUnavailable` of the history that served a batch stops its partition until a `seek`,
/// which the loop cannot make.
#[tokio::test(start_paused = true)]
async fn given_history_unavailable_when_consuming_callbacks_should_end_with_its_partition() {
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    let (mut section, records) = served(POLLED_PARTITION, &BATCH, BATCH.last().unwrap() + 1);
    section.context = CONTEXT;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [
            fetch_of(&[(section, records)]),
            fetch_of(&[refused(POLLED_PARTITION, &IggyError::HistoryUnavailable)]),
        ],
    );
    let mut consumer = builder_on(client, standalone())
        .partitions([POLLED_PARTITION])
        .polling_strategy(PollingStrategy::first())
        .build();
    consumer.init().await.unwrap();
    let handler = RecordMessages::default();
    let (_shutdown, receiver) = oneshot::channel();

    let outcome = timeout(TEST_BUDGET, consumer.consume_messages(&handler, receiver)).await;

    assert_eq!(
        outcome,
        Ok(Err(ReadError::new(
            Some(POLLED_PARTITION),
            IggyError::HistoryUnavailable
        )))
    );
    assert_eq!(handler.offsets(), BATCH);
}

/// The reader reads a message that does not decode again until a `seek` to its skip, which the
/// loop cannot make.
#[tokio::test(start_paused = true)]
async fn given_a_message_that_does_not_decode_when_consuming_callbacks_should_end_with_its_skip() {
    let undecodable = BATCH[BATCH.len() - 1] + 1;
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    let (mut header, _) = served(POLLED_PARTITION, &[undecodable], undecodable + 1);
    header.records_len = 1;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&BATCH), fetch_of(&[(header, vec![0])])],
    );
    let mut consumer = builder_on(client, standalone())
        .partitions([POLLED_PARTITION])
        .polling_strategy(PollingStrategy::first())
        .build();
    consumer.init().await.unwrap();
    let handler = RecordMessages::default();
    let (_shutdown, receiver) = oneshot::channel();

    let outcome = timeout(TEST_BUDGET, consumer.consume_messages(&handler, receiver)).await;

    let skip = PollingStrategy::continuation(
        POLLED_PARTITION,
        PollingKind::Offset,
        undecodable + 1,
        PartitionContext::default(),
    );
    assert_eq!(
        outcome,
        Ok(Err(ReadError {
            partition_id: Some(POLLED_PARTITION),
            error: IggyError::InvalidMessagesCount,
            skip: Some(skip),
            offset: None,
            first_missing: None,
            revoked: false,
            record: Some(Bytes::from_static(b"\0")),
            lost: None,
        }))
    );
    assert_eq!(handler.offsets(), BATCH);
}

/// With `OnRead`, the server stores the offset of a read whose reply does not decode. A read from
/// `Next` then has no known start, so its partition stays stopped until a `seek`, which the loop
/// cannot make.
#[tokio::test(start_paused = true)]
async fn given_a_committing_next_continuation_that_does_not_decode_when_consuming_callbacks_should_end_with_a_skip()
 {
    let (mut consumer, cluster) = committing_consumer(DELIVERED).await;
    // A record above `max_bytes` makes the reader poll it alone.
    let oversized = refused(POLLED_PARTITION, &IggyError::InvalidSizeBytes);
    script_primary(&cluster, FETCH_MESSAGES_CODE, [fetch_of(&[oversized])]);
    // Shorter than the reply header.
    script_primary(
        &cluster,
        POLL_MESSAGES_DEFERRED_CODE,
        [Answer::Body(vec![0])],
    );
    let (_shutdown, receiver) = oneshot::channel();

    let outcome = timeout(
        TEST_BUDGET,
        consumer.consume_messages(&RejectMessages, receiver),
    )
    .await;

    let poll = DeferredPollMessagesRequest::decode_from(
        &cluster.received(POLL_MESSAGES_DEFERRED_CODE)[1].body,
    )
    .unwrap()
    .poll;
    assert_eq!(
        (poll.strategy, poll.auto_commit),
        (
            WirePollingStrategy {
                value: DELIVERED,
                ..WirePollingStrategy::next()
            },
            true
        )
    );
    assert_eq!(
        outcome,
        Ok(Err(ReadError {
            partition_id: Some(POLLED_PARTITION),
            error: IggyError::InvalidNumberEncoding,
            skip: Some(PollingStrategy::continuation(
                POLLED_PARTITION,
                PollingKind::Offset,
                DELIVERED + 1,
                PartitionContext::default()
            )),
            offset: None,
            first_missing: None,
            revoked: false,
            record: None,
            lost: None,
        }))
    );
}

/// Each run stops inside the batch, so a loop that picked a ready message over the signal would
/// hand one over in about half of the runs.
#[tokio::test(start_paused = true)]
async fn given_a_shutdown_signal_inside_a_batch_when_consuming_callbacks_should_hand_over_no_further_message()
 {
    const RUNS: u64 = 16;
    let offsets: Vec<u64> = (0..RUNS).collect();
    let (mut consumer, _cluster) =
        reading_consumer(CommitPolicy::Manual, &[offsets.as_slice()]).await;
    for offset in offsets {
        let (handler, receiver) = RecordMessages::until(offset);

        let outcome = timeout(TEST_BUDGET, consumer.consume_messages(&handler, receiver)).await;

        assert_eq!(outcome, Ok(Ok(())));
        assert_eq!(handler.offsets(), [offset]);
    }
}

#[tokio::test(start_paused = true)]
async fn standalone_consumer_should_stop_yielding_messages_after_shutdown() {
    let (consumer, _cluster) = reading_consumer(CommitPolicy::Manual, &[&BATCH]).await;

    assert_stream_ends_after_shutdown(consumer).await;
}

#[tokio::test(start_paused = true)]
async fn consumer_group_should_stop_yielding_messages_after_shutdown() {
    let (consumer, _cluster) = reading_member(&[POLLED_PARTITION], [reply_of(&BATCH)]).await;

    assert_stream_ends_after_shutdown(consumer).await;
}

#[tokio::test]
async fn consumer_group_should_not_create_fetch_worker_after_shutdown() {
    let mut consumer = builder_for(group()).build();

    consumer.shutdown().await.unwrap();

    assert!(matches!(poll_now(&mut consumer), Poll::Ready(None)));
    assert!(consumer.reader.is_none());
}

#[tokio::test(start_paused = true)]
async fn group_member_should_refuse_the_partitions_set_on_the_builder() {
    let initialized =
        init_without_stream(group(), |builder| builder.partitions([POLLED_PARTITION])).await;

    assert_eq!(initialized, (Err(IggyError::InvalidCommand), NO_LOOKUP));
}

#[tokio::test(start_paused = true)]
async fn given_a_standalone_consumer_without_partitions_or_with_a_continuation_start_when_initializing_should_refuse_it_before_any_request()
 {
    let continuation = PollingStrategy::continuation(
        POLLED_PARTITION,
        PollingKind::Offset,
        CONTINUED_AT,
        PartitionContext::default(),
    );

    let without_partitions = init_without_stream(standalone(), identity).await;
    let continued = init_without_stream(standalone(), |builder| {
        builder
            .partitions([POLLED_PARTITION])
            .polling_strategy(continuation)
    })
    .await;

    assert_eq!(
        without_partitions,
        (Err(IggyError::InvalidCommand), NO_LOOKUP)
    );
    assert_eq!(continued, (Err(IggyError::InvalidCommand), NO_LOOKUP));
}

#[tokio::test(start_paused = true)]
async fn standalone_consumer_should_keep_the_partition_set_on_the_builder() {
    let (consumer, cluster) = reading_consumer(CommitPolicy::Manual, &[]).await;

    assert_eq!(
        consumer.reader.as_ref().unwrap().partitions(),
        [POLLED_PARTITION]
    );
    let fetch =
        FetchMessagesRequest::decode_from(&cluster.received(FETCH_MESSAGES_CODE)[0].body).unwrap();
    let targets: Vec<u32> = fetch
        .targets
        .iter()
        .map(|target| target.partition_id)
        .collect();
    assert_eq!(targets, [POLLED_PARTITION]);
}

#[tokio::test(start_paused = true)]
async fn group_member_should_drop_the_rest_of_its_batch_once_the_assignment_changes() {
    let (mut consumer, _cluster) = reading_member(&[POLLED_PARTITION], [reply_of(&BATCH)]).await;
    for offset in &BATCH[..2] {
        assert_eq!(
            next_message(&mut consumer).await.message.header.offset,
            *offset
        );
    }

    reassign(&consumer, NEXT_GENERATION).await;

    assert!(poll_now(&mut consumer).is_pending());
    assert!(consumer.current.is_none());
    assert_eq!(
        consumer.get_last_consumed_offset(POLLED_PARTITION),
        Some(BATCH[1])
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_committed_batch_when_the_generation_or_assignment_changes_should_hand_over_the_rest()
 {
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    script_group(&cluster, &[POLLED_PARTITION]);
    let mut consumer = builder_on(client, group()).poll_options(on_read()).build();
    consumer.init().await.unwrap();
    script_primary(
        &cluster,
        POLL_MESSAGES_DEFERRED_CODE,
        [poll_reply_of(&BATCH[..1])],
    );
    script_primary(&cluster, FETCH_MESSAGES_CODE, [reply_of(&BATCH)]);
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        BATCH[0]
    );

    publish(&consumer, &[DiagnosticEvent::Disconnected]).await;
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        BATCH[1],
        "the server committed the batch, so a new epoch keeps it"
    );
    reassign(&consumer, NEXT_GENERATION).await;
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        BATCH[2],
        "the server committed the batch, so a new assignment keeps it"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_reread_up_to_the_delivered_offset_when_polled_should_hand_over_only_newer_messages()
 {
    let (mut consumer, _cluster) = rereading_consumer().await;

    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        DELIVERED + 1,
        "the application already took the messages up to {DELIVERED}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_replay_when_a_reread_up_to_the_delivered_offset_is_polled_should_hand_it_over_again()
{
    let (mut consumer, _cluster) = rereading_consumer().await;
    consumer.allow_replay = true;

    for offset in DELIVERED - 1..=DELIVERED + 1 {
        assert_eq!(
            next_message(&mut consumer).await.message.header.offset,
            offset,
            "replay hands over every message that the batch read"
        );
    }
}

#[tokio::test(start_paused = true)]
async fn group_member_tracks_delivered_positions_separately_per_partition() {
    const OTHER_OFFSET: u64 = 7;
    let reply = fetch_of(&[
        served(POLLED_PARTITION, &BATCH[..2], BATCH[2]),
        served(OTHER_PARTITION, &[OTHER_OFFSET], OTHER_OFFSET + 1),
    ]);
    let (mut consumer, _cluster) =
        reading_member(&[OTHER_PARTITION, POLLED_PARTITION], [reply]).await;

    for _ in 0..3 {
        next_message(&mut consumer).await;
    }

    assert_eq!(
        consumer.get_last_consumed_offset(POLLED_PARTITION),
        Some(BATCH[1])
    );
    assert_eq!(
        consumer.get_last_consumed_offset(OTHER_PARTITION),
        Some(OTHER_OFFSET)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_reply_of_several_partitions_when_polling_should_hand_over_every_batch_in_reply_order()
 {
    const OTHER_OFFSET: u64 = 7;
    const HANDED_OVER: [(u32, u64); 3] = [
        (POLLED_PARTITION, 0),
        (POLLED_PARTITION, 1),
        (OTHER_PARTITION, OTHER_OFFSET),
    ];
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    let reply = fetch_of(&[
        served(POLLED_PARTITION, &[HANDED_OVER[0].1, HANDED_OVER[1].1], 2),
        served(OTHER_PARTITION, &[OTHER_OFFSET], OTHER_OFFSET + 1),
    ]);
    script_primary(&cluster, FETCH_MESSAGES_CODE, [reply, Answer::Silence]);
    let mut consumer = builder_on(client, standalone())
        .partitions([OTHER_PARTITION, POLLED_PARTITION])
        .polling_strategy(PollingStrategy::first())
        .prefetch_messages(ONE_SLOT)
        .build();
    consumer.init().await.unwrap();

    let mut handed_over = Vec::new();
    for _ in 1..HANDED_OVER.len() {
        let received = next_message(&mut consumer).await;
        handed_over.push((received.partition_id, received.message.header.offset));
        sleep(POLL_RETRY_INTERVAL).await;
        assert_eq!(
            cluster.count(FETCH_MESSAGES_CODE),
            2,
            "a queued reply leaves capacity for the next fetch"
        );
    }
    let last = next_message(&mut consumer).await;
    handed_over.push((last.partition_id, last.message.header.offset));

    assert_eq!(handed_over, HANDED_OVER);
    assert_eq!(cluster.count(FETCH_MESSAGES_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_a_failed_join_when_initializing_a_group_member_should_return_it_as_the_init_error() {
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_CONSUMER_GROUP_CODE,
        [existing_consumer_group()],
    );
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        JOIN_CONSUMER_GROUP_CODE,
        [Answer::CommitRejected(COMMIT_OP, IggyError::Unauthorized)],
    );
    let mut consumer = builder_on(client, group()).build();

    let initialized = consumer.init().await;

    assert_eq!(initialized, Err(IggyError::Unauthorized));
    assert!(!consumer.initialized);
    assert!(consumer.reader.is_none());
}

#[tokio::test(start_paused = true)]
async fn init_should_refuse_an_encryptor_with_on_read() {
    let encryptor = Arc::new(EncryptorKind::Aes256Gcm(
        Aes256GcmEncryptor::new(&ENCRYPTION_KEY).unwrap(),
    ));
    let committing = Arc::clone(&encryptor);

    let refused = init_without_stream(standalone(), |builder| {
        builder
            .partitions([POLLED_PARTITION])
            .encryptor(committing)
            .poll_options(on_read())
    })
    .await;
    let accepted = init_without_stream(standalone(), |builder| {
        builder.partitions([POLLED_PARTITION]).encryptor(encryptor)
    })
    .await;

    assert_eq!(refused, (Err(IggyError::InvalidConfiguration), NO_LOOKUP));
    assert_reaches_the_server(&accepted, "an encryptor without OnRead");
}

#[tokio::test(start_paused = true)]
async fn given_each_commit_policy_when_initializing_should_refuse_only_the_policies_that_cannot_run()
 {
    for commit in commit_policies() {
        let initialized = init_without_stream(standalone(), |builder| {
            builder
                .partitions([POLLED_PARTITION])
                .poll_options(PollOptions {
                    commit,
                    ..PollOptions::default()
                })
        })
        .await;

        assert_reaches_the_server(&initialized, &format!("{commit:?}"));
    }

    let never_commits = init_without_stream(standalone(), |builder| {
        builder
            .partitions([POLLED_PARTITION])
            .poll_options(PollOptions {
                commit: CommitPolicy::Auto(AutoCommit {
                    interval: None,
                    every: None,
                    after: CommitAfter::Processing,
                }),
                ..PollOptions::default()
            })
    })
    .await;

    assert_eq!(
        never_commits,
        (Err(IggyError::InvalidConfiguration), NO_LOOKUP),
        "auto commit without an interval or an event would store only at shutdown"
    );
}

/// The consumer abandons a join with an unknown outcome on the client at once, so the next
/// `init()` joins again instead of finding the metadata lane blocked.
#[tokio::test(start_paused = true)]
async fn given_an_uncertain_join_when_initializing_again_should_abandon_it_and_join_again() {
    const INITS: usize = 2;
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_consumer_group(), INITS),
    );
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        JOIN_CONSUMER_GROUP_CODE,
        [Answer::Silence, Answer::Commit(COMMIT_OP)],
    );
    let mut consumer = builder_on(client, group()).build();
    answer_lookups(&cluster);
    let first = consumer.init().await;
    let op = cluster.received(JOIN_CONSUMER_GROUP_CODE)[0].header.request;
    assert_eq!(first, Err(IggyError::OperationUncertain(op)));
    assert!(
        !consumer.client.read().await.retains_operation(op).await,
        "the failed init abandons its join"
    );

    answer_lookups(&cluster);
    consumer.init().await.unwrap();

    let joins = cluster.received(JOIN_CONSUMER_GROUP_CODE);
    assert_eq!(joins.len(), INITS);
    assert_ne!(joins[1].header.request, op, "the init sends a new join");
}

#[tokio::test(start_paused = true)]
async fn given_a_topic_that_appears_on_the_last_retry_when_initializing_should_wait_before_each_lookup()
 {
    let (mut consumer, cluster) = consumer_finding_the_topic_on_the_last_retry().await;
    let started = Instant::now();

    consumer.init().await.unwrap();

    assert_eq!(cluster.count(GET_TOPIC_CODE), INIT_RETRIES as usize + 1);
    assert!(
        started.elapsed() >= INIT_RETRY_INTERVAL.get_duration() * INIT_RETRIES,
        "every retry waits one interval before its lookup, waited {:?}",
        started.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_topic_lookup_slower_than_the_interval_when_initializing_should_still_wait_before_each_retry()
 {
    let (mut consumer, cluster) = consumer_finding_the_topic_on_the_last_retry().await;
    cluster.hold(GET_TOPIC_CODE);
    let initializing = tokio::spawn(async move { consumer.init().await });
    eventually("the first topic lookup arrives", || {
        cluster.count(GET_TOPIC_CODE) == 1
    })
    .await;
    sleep(INIT_RETRY_INTERVAL.get_duration() * SLOW_LOOKUP_INTERVALS).await;
    let released = Instant::now();
    cluster.release(GET_TOPIC_CODE);

    initializing.await.unwrap().unwrap();

    assert!(
        released.elapsed() >= INIT_RETRY_INTERVAL.get_duration() * INIT_RETRIES,
        "a slow lookup does not shorten the waits of the retries after it, waited {:?}",
        released.elapsed()
    );
}

#[tokio::test(start_paused = true)]
async fn given_another_callers_uncertain_join_when_initializing_a_group_should_leave_it_retained() {
    let (client, cluster) = connect_to_three_replicas().await;
    let mut consumer = builder_on(client, group()).build();
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        JOIN_CONSUMER_GROUP_CODE,
        [Answer::Silence],
    );
    let first = consumer
        .client
        .read()
        .await
        .join_consumer_group(
            consumer.stream(),
            consumer.topic(),
            &Identifier::numeric(OTHER_GROUP).unwrap(),
        )
        .await;
    let op = cluster.received(JOIN_CONSUMER_GROUP_CODE)[0].header.request;
    assert_eq!(first, Err(IggyError::OperationUncertain(op)));
    answer_lookups(&cluster);
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_CONSUMER_GROUP_CODE,
        [existing_consumer_group()],
    );

    assert_eq!(consumer.init().await, Err(IggyError::LaneBlocked(op)));

    assert_eq!(cluster.count(JOIN_CONSUMER_GROUP_CODE), 1);
    assert!(consumer.reader.is_none());
    consumer
        .client
        .read()
        .await
        .resolve_operation(op, (Instant::now() + OPERATION_TIMEOUT).into_std())
        .await
        .unwrap();
    assert_eq!(cluster.count(JOIN_CONSUMER_GROUP_CODE), 2);
}

#[tokio::test(start_paused = true)]
async fn given_a_poll_lost_to_a_disconnect_when_consuming_callbacks_should_deliver_the_next_poll() {
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [Answer::HangUp, reply_of(&[OFFSET]), Answer::Silence],
    );
    let mut consumer = standalone_reader(client).build();
    consumer.init().await.unwrap();
    let (handler, receiver) = RecordMessages::until(OFFSET);

    let outcome = timeout(TEST_BUDGET, consumer.consume_messages(&handler, receiver)).await;

    assert_eq!(outcome, Ok(Ok(())));
    assert_eq!(handler.offsets(), [OFFSET]);
}

#[tokio::test(start_paused = true)]
async fn given_a_last_replica_link_that_gives_up_when_a_keepalive_restarts_the_links_should_pause_polling_and_keep_consuming_callbacks()
 {
    let one_retry = TcpClientReconnectionConfig {
        max_retries: Some(1),
        ..TcpClientReconnectionConfig::default()
    };
    let (mut consumer, cluster) = disconnected_consumer(ReconnectPolicy::from(&one_retry)).await;
    cluster.down.lock().unwrap().clear();
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&[OFFSET]), Answer::Silence],
    );
    let (handler, receiver) = RecordMessages::until(OFFSET);
    let client = consumer.client.clone();
    let heartbeat = async {
        sleep(POLL_TIMEOUT).await;
        client.read().await.keepalive().await
    };

    let (outcome, keepalive) = tokio::join!(
        timeout(TEST_BUDGET, consumer.consume_messages(&handler, receiver)),
        heartbeat
    );

    assert_eq!(keepalive, Ok(true));
    assert_eq!(outcome, Ok(Ok(())));
    assert_eq!(handler.offsets(), [OFFSET]);
}

#[tokio::test(start_paused = true)]
async fn given_reconnection_disabled_when_every_replica_link_is_lost_should_end_consuming_callbacks()
 {
    let disabled = TcpClientReconnectionConfig {
        enabled: false,
        ..TcpClientReconnectionConfig::default()
    };
    let (mut consumer, _cluster) = disconnected_consumer(ReconnectPolicy::from(&disabled)).await;
    let (_shutdown, receiver) = oneshot::channel();

    let outcome = timeout(
        POLL_TIMEOUT,
        consumer.consume_messages(&RejectMessages, receiver),
    )
    .await;

    // The read finds no link, or it loses its link, depending on when the links went down.
    assert!(
        matches!(
            outcome,
            Ok(Err(ReadError {
                error: IggyError::Disconnected | IggyError::NotConnected,
                ..
            }))
        ),
        "{outcome:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_shut_down_client_when_consuming_callbacks_should_end_with_client_shutdown() {
    let (mut consumer, _cluster) = reading_consumer(CommitPolicy::Manual, &[]).await;
    consumer.client.read().await.shutdown().await.unwrap();
    let (_shutdown, receiver) = oneshot::channel();

    let outcome = timeout(
        POLL_TIMEOUT,
        consumer.consume_messages(&RejectMessages, receiver),
    )
    .await;

    assert!(
        matches!(
            outcome,
            Ok(Err(ReadError {
                error: IggyError::ClientShutdown,
                ..
            }))
        ),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn given_an_uninitialized_consumer_when_consuming_callbacks_should_end_at_once() {
    let mut consumer = builder_for(standalone()).build();
    let (_shutdown, receiver) = oneshot::channel();

    let outcome = timeout(
        POLL_TIMEOUT,
        consumer.consume_messages(&RejectMessages, receiver),
    )
    .await;

    assert_eq!(
        outcome,
        Ok(Err(ReadError::new(None, IggyError::InvalidConfiguration)))
    );
}

#[tokio::test(start_paused = true)]
async fn given_the_default_client_commit_and_next_when_consuming_callbacks_should_warn_once() {
    let warnings = consume_three_messages(identity).await;

    assert_eq!(
        warnings.len(),
        1,
        "a run warns once, not per message: {warnings:?}"
    );
    assert!(
        warnings[0].contains("stores no offsets unless the handler commits"),
        "{warnings:?}"
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_commit_policy_or_a_fixed_start_when_consuming_callbacks_should_not_warn() {
    let auto_commit = consume_three_messages(|builder| {
        builder.poll_options(PollOptions {
            commit: CommitPolicy::Auto(AutoCommit::default()),
            ..PollOptions::default()
        })
    })
    .await;
    let on_read = consume_three_messages(|builder| builder.poll_options(on_read())).await;
    let fixed_start =
        consume_three_messages(|builder| builder.polling_strategy(PollingStrategy::first())).await;

    for (case, warnings) in [
        ("auto commit", auto_commit),
        ("OnRead", on_read),
        ("a fixed start", fixed_start),
    ] {
        assert!(warnings.is_empty(), "{case}: {warnings:?}");
    }
}

#[tokio::test]
async fn given_an_uninitialized_consumer_when_polled_should_fail_each_poll_and_warn_once() {
    let mut consumer = builder_for(standalone()).build();
    let recorder = LevelReports::warnings();
    crate::test_logs::keep_callsites_recordable();
    let _subscriber = tracing::subscriber::set_default(recorder.clone());

    let first = consumer.next().await;
    let second = consumer.next().await;

    for polled in [first, second] {
        assert!(
            matches!(
                polled,
                Some(Err(ReadError {
                    error: IggyError::InvalidConfiguration,
                    ..
                }))
            ),
            "every poll before init fails: {polled:?}"
        );
    }
    let warnings = recorder.events.lock().unwrap().clone();
    assert_eq!(
        warnings.len(),
        1,
        "only the first poll before init warns: {warnings:?}"
    );
    assert!(
        warnings[0].contains("was polled before init()"),
        "{warnings:?}"
    );
}

#[tokio::test]
async fn given_an_uninitialized_consumer_when_seeking_should_refuse_with_invalid_configuration() {
    let mut consumer = builder_for(standalone())
        .partitions([POLLED_PARTITION])
        .build();

    let sought = consumer
        .seek(POLLED_PARTITION, PollingStrategy::offset(OFFSET))
        .await;

    assert_eq!(sought, Err(IggyError::InvalidConfiguration));
}

#[tokio::test(start_paused = true)]
async fn given_a_seek_when_polled_should_drop_the_rest_of_the_batch_and_read_from_the_new_start() {
    const SOUGHT: u64 = 30;
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    let (release, read_ahead) = held_reply(&[BATCH[BATCH.len() - 1] + 1]);
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&BATCH), read_ahead],
    );
    let mut consumer = standalone_reader(client)
        .prefetch_messages(ONE_SLOT)
        .build();
    consumer.init().await.unwrap();
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        BATCH[0]
    );
    eventually("the read-ahead fetch is waiting", || {
        cluster.count(FETCH_MESSAGES_CODE) == 2
    })
    .await;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&[SOUGHT]), Answer::Silence],
    );

    consumer
        .seek(POLLED_PARTITION, PollingStrategy::offset(SOUGHT))
        .await
        .unwrap();
    release.notify_one();

    assert!(consumer.current.is_none());
    assert_eq!(
        next_message(&mut consumer).await.message.header.offset,
        SOUGHT,
        "the rest of the batch before the seek is dropped"
    );
    let fetch =
        FetchMessagesRequest::decode_from(&cluster.received(FETCH_MESSAGES_CODE)[2].body).unwrap();
    assert_eq!(
        fetch.targets[0].strategy,
        WirePollingStrategy::offset(SOUGHT)
    );
}

#[tokio::test(start_paused = true)]
async fn given_a_backward_seek_when_polled_should_hand_over_the_earlier_messages_again() {
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    let (release, read_ahead) = held_reply(&[BATCH[BATCH.len() - 1] + 1]);
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&BATCH), read_ahead],
    );
    let mut consumer = standalone_reader(client)
        .prefetch_messages(ONE_SLOT)
        .build();
    consumer.init().await.unwrap();
    for offset in BATCH {
        assert_eq!(
            next_message(&mut consumer).await.message.header.offset,
            offset
        );
    }
    eventually("the read-ahead fetch is waiting", || {
        cluster.count(FETCH_MESSAGES_CODE) == 2
    })
    .await;
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&BATCH), Answer::Silence],
    );

    consumer
        .seek(POLLED_PARTITION, PollingStrategy::offset(BATCH[0]))
        .await
        .unwrap();
    release.notify_one();

    for offset in BATCH {
        assert_eq!(
            next_message(&mut consumer).await.message.header.offset,
            offset,
            "a seek back reads the messages that the consumer already yielded again"
        );
    }
}

async fn assert_stream_ends_after_shutdown(mut consumer: IggyConsumer) {
    next_message(&mut consumer).await;
    assert!(consumer.current.is_some(), "the rest of the batch waits");

    consumer.shutdown().await.unwrap();

    assert!(consumer.current.is_none());
    assert!(matches!(poll_now(&mut consumer), Poll::Ready(None)));
}

/// One poll of `consumer` that does not wait.
fn poll_now(consumer: &mut IggyConsumer) -> Poll<Option<Result<ReceivedMessage, ReadError>>> {
    Pin::new(consumer).poll_next(&mut Context::from_waker(Waker::noop()))
}

/// A standalone consumer whose topic lookups find nothing until its last init retry.
async fn consumer_finding_the_topic_on_the_last_retry() -> (IggyConsumer, Arc<FakeCluster>) {
    let (client, cluster) = connect_to_three_replicas().await;
    cluster.script(
        &endpoint(METADATA_PRIMARY),
        GET_TOPIC_CODE,
        repeat_n(Answer::Body(Vec::new()), INIT_RETRIES as usize),
    );
    answer_lookups(&cluster);
    let consumer = builder_on(client, standalone())
        .partitions([POLLED_PARTITION])
        .polling_strategy(PollingStrategy::first())
        .init_retries(INIT_RETRIES, INIT_RETRY_INTERVAL)
        .build();
    (consumer, cluster)
}

/// The outcome of `init` for a consumer that `configure` sets up, on replicas that know no
/// stream, with the stream lookups that reached them.
async fn init_without_stream(
    consumer: Consumer,
    configure: impl FnOnce(IggyConsumerBuilder) -> IggyConsumerBuilder,
) -> (Result<(), IggyError>, usize) {
    let (client, cluster) = connect_to_three_replicas().await;
    let mut consumer = configure(builder_on(client, consumer)).build();
    let initialized = consumer.init().await;
    (initialized, cluster.count(GET_STREAM_CODE))
}

/// Asserts that `init` accepted the configuration of `case`: it looked the stream up and found
/// none.
fn assert_reaches_the_server(initialized: &(Result<(), IggyError>, usize), case: &str) {
    assert!(
        matches!(
            initialized,
            (Err(IggyError::StreamIdNotFound(_)), ONE_LOOKUP)
        ),
        "{case}: {initialized:?}"
    );
}

/// Every commit policy that a consumer runs, with each event and each counting point.
fn commit_policies() -> [CommitPolicy; 6] {
    let auto = |interval, every, after| {
        CommitPolicy::Auto(AutoCommit {
            interval,
            every,
            after,
        })
    };
    let interval = Some(NonZeroIggyDuration::ONE_SECOND);
    let every_nth = CommitEvery::Messages(NonZeroU32::new(NTH).unwrap());
    [
        CommitPolicy::Manual,
        CommitPolicy::OnRead,
        CommitPolicy::Auto(AutoCommit::default()),
        auto(interval, None, CommitAfter::Delivery),
        auto(None, Some(every_nth), CommitAfter::Processing),
        auto(interval, Some(CommitEvery::Batch), CommitAfter::Marked),
    ]
}

fn on_read() -> PollOptions {
    PollOptions {
        commit: CommitPolicy::OnRead,
        ..PollOptions::default()
    }
}

/// A consumer of `POLLED_PARTITION` on `client` that reads from the first offset.
fn standalone_reader(client: TcpClient) -> IggyConsumerBuilder {
    builder_on(client, standalone())
        .partitions([POLLED_PARTITION])
        .polling_strategy(PollingStrategy::first())
}

/// An initialized group member assigned `partitions`, whose fetches serve `replies`. The fetch
/// after them stays unanswered.
async fn reading_member(
    partitions: &[u32],
    replies: impl IntoIterator<Item = Answer>,
) -> (IggyConsumer, Arc<FakeCluster>) {
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    script_group(&cluster, partitions);
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        replies.into_iter().chain([Answer::Silence]),
    );
    let mut consumer = builder_on(client, group()).build();
    consumer.init().await.unwrap();
    (consumer, cluster)
}

/// Scripts a group that exists and assigns `partitions` at each refresh.
fn script_group(cluster: &FakeCluster, partitions: &[u32]) {
    let metadata_primary = endpoint(METADATA_PRIMARY);
    cluster.script(
        &metadata_primary,
        GET_CONSUMER_GROUP_CODE,
        repeat_n(existing_consumer_group(), GROUP_REFRESHES),
    );
    cluster.script(
        &metadata_primary,
        SYNC_CONSUMER_GROUP_CODE,
        repeat_n(
            assignment(FIRST_GENERATION, partitions.to_vec()),
            GROUP_REFRESHES,
        ),
    );
}

/// Moves the assignment of the group member `consumer` to `generation`, as a rebalance does.
async fn reassign(consumer: &IggyConsumer, generation: u64) {
    let state = consumer
        .client
        .read()
        .await
        .deferred_group_state()
        .await
        .unwrap();
    let key = group_cache_key(consumer.stream(), consumer.topic(), &consumer.consumer.id);
    state.set_assignment(key, generation, vec![POLLED_PARTITION]);
}

/// A consumer whose reader holds a batch that reads the messages around [`DELIVERED`] again,
/// in the partition history in which the application took [`DELIVERED`].
async fn rereading_consumer() -> (IggyConsumer, Arc<FakeCluster>) {
    let (consumer, cluster) = reading_consumer(
        CommitPolicy::Manual,
        &[&[DELIVERED - 1, DELIVERED, DELIVERED + 1]],
    )
    .await;
    // `served` writes the default context into each section.
    consumer.state.progress.deliver(&Checkpoint::new(
        POLLED_PARTITION,
        DELIVERED,
        PartitionContext::default(),
    ));
    (consumer, cluster)
}

/// An initialized consumer on a client under `policy` whose replicas went down after its first
/// fetch. It returns once the client reports the loss of its last link.
async fn disconnected_consumer(policy: ReconnectPolicy) -> (IggyConsumer, Arc<FakeCluster>) {
    let (client, cluster) = connect_to_three_replicas_with(policy).await;
    answer_lookups(&cluster);
    script_primary(&cluster, FETCH_MESSAGES_CODE, [Answer::Silence]);
    let mut consumer = standalone_reader(client).build();
    consumer.init().await.unwrap();
    eventually("the consumer reads", || {
        cluster.count(FETCH_MESSAGES_CODE) == 1
    })
    .await;
    let mut events = consumer.client.read().await.subscribe_events().await;
    take_every_replica_down(&cluster);
    timeout(TEST_BUDGET, async {
        while events.recv().await.unwrap() != DiagnosticEvent::Disconnected {}
    })
    .await
    .unwrap();
    (consumer, cluster)
}

/// Takes every replica of `cluster` down, which closes the links to them.
fn take_every_replica_down(cluster: &FakeCluster) {
    let endpoints: Vec<String> = cluster
        .nodes
        .lock()
        .unwrap()
        .iter()
        .map(|node| endpoint(node.replica_id))
        .collect();
    for endpoint in endpoints {
        cluster.down.lock().unwrap().insert(endpoint.clone());
        cluster.drop_connections(&endpoint);
    }
}

/// Publishes `events` in order on the client of `consumer`.
async fn publish(consumer: &IggyConsumer, events: &[DiagnosticEvent]) {
    let client = consumer.client.read().await;
    let ClientWrapper::Tcp(client) = &*client else {
        panic!("a test consumer runs on a TCP client");
    };
    for event in events {
        client.publish_event(*event).await;
    }
}

/// Runs `consume_messages` over three messages of a consumer of `POLLED_PARTITION` that
/// `configure` sets up, and returns the warnings that the run logged.
async fn consume_three_messages(
    configure: impl FnOnce(IggyConsumerBuilder) -> IggyConsumerBuilder,
) -> Vec<String> {
    const OFFSETS: [u64; 3] = [1, 2, 3];
    let (client, cluster) = connect_to_three_replicas().await;
    answer_lookups(&cluster);
    script_primary(
        &cluster,
        POLL_MESSAGES_DEFERRED_CODE,
        [poll_reply_of(&OFFSETS[..1])],
    );
    script_primary(
        &cluster,
        FETCH_MESSAGES_CODE,
        [reply_of(&OFFSETS), Answer::Silence],
    );
    let mut consumer =
        configure(builder_on(client, standalone()).partitions([POLLED_PARTITION])).build();
    consumer.init().await.unwrap();
    let (handler, receiver) = RecordMessages::until(OFFSETS[2]);
    let recorder = LevelReports::warnings();
    crate::test_logs::keep_callsites_recordable();
    let _subscriber = tracing::subscriber::set_default(recorder.clone());

    let outcome = timeout(TEST_BUDGET, consumer.consume_messages(&handler, receiver)).await;

    assert_eq!(outcome, Ok(Ok(())));
    assert_eq!(handler.offsets(), OFFSETS);
    recorder.events.lock().unwrap().clone()
}

/// A reply held across a seek exercises generation filtering without a connection timeout.
fn held_reply(offsets: &[u64]) -> (Arc<Notify>, Answer) {
    let release = Arc::new(Notify::new());
    let Answer::Body(body) = reply_of(offsets) else {
        panic!("a message reply has a body");
    };
    let answer = Answer::GatedBody {
        release: Arc::clone(&release),
        completed: Arc::default(),
        body,
    };
    (release, answer)
}
