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

//! The Iggy side of Kafka's internal topic `__consumer_offsets`.
//!
//! With `IGGY_KAFKA_CONSUMER_OFFSETS_TOPIC=true`, each gateway appends one record per offset that
//! a group commits or deletes, and one per group it deletes, to the Iggy topic
//! [`CONSUMER_OFFSETS_IGGY_TOPIC`] in the stream of the cluster id, in Kafka's own record format.
//! Kafka clients read it as [`CONSUMER_OFFSETS_TOPIC`]: Burrow follows group lag from it, and
//! kminion can in its `offsetsTopic` mode.
//!
//! The records are a feed, not the store: a group reads its offsets back from Iggy's consumer
//! offsets as before. A request only queues its records, so a slow Iggy never holds a commit or a
//! group that a deletion fences. One writer task per gateway sends them, on a client of its own,
//! in the order they queued, many requests to a send. A send that fails in a way a retry can fix
//! goes again until it lands, before any later record, so a stall delays the feed but loses
//! nothing that fits the queue.
//!
//! A send that times out or ends in doubt keeps the client's lane for the partition, and the SDK
//! fails each later send there at once. So the writer settles it first, as the coordinator log
//! does. Only when Iggy cannot tell how that send ended does the writer abandon it and send
//! again: its records can then land twice, which neither reader minds.

use std::collections::VecDeque;
use std::collections::vec_deque::Drain;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use iggy::prelude::{
    Durability, Identifier, IggyByteSize, IggyClient, IggyError, IggyExpiry, IggyMessage,
    MaxTopicSize, Sizeable, TopicDetails,
};
use iggy_kafka_wire::consumer_offsets::{group_deletion_record, offset_commit_record};
use iggy_kafka_wire::records::{TimestampWindow, to_iggy};
use kafka_protocol::records::Record;
use tokio::sync::{Semaphore, mpsc};
use tokio::task::JoinHandle;
use tokio::time::timeout;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use super::coordinator_log::{CoordinatorLogCall, LogTopic};
use super::{
    IggyBridge, TopicTarget, Unsettled, connect_client, send_settled, sign_out_and_shut_down,
};
use crate::bridge::error::BridgeError;
use crate::bridge::topic_map::{CONSUMER_OFFSETS_IGGY_TOPIC, CONSUMER_OFFSETS_TOPIC};
use crate::coordinator::unix_millis;
use crate::observability::{unix_secs, warn_due};

/// Partitions of the topic. Kafka spreads groups over 50, but Burrow and kminion read every
/// partition, and one keeps every commit in the order the gateways appended them.
const PARTITIONS: u32 = 1;

/// How long Iggy keeps a record: Kafka's default `offsets.retention.minutes`, and the age past
/// which Burrow drops a commit (`expire-group`).
const EXPIRY: Duration = Duration::from_hours(24 * 7);

/// The sealed bytes Iggy keeps at most. Kafka bounds this topic by compaction, which Iggy does
/// not have, so a busy cluster reaches this cap before the expiry. Iggy then drops the oldest
/// segments rather than refuse sends. At about 180 bytes a record, it holds some 24 million.
const MAX_TOPIC_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// The segment size, so the cap trims in small steps.
const SEGMENT_BYTES: u64 = 64 * 1024 * 1024;

/// Records that wait for the writer at most, some 25 MB. A request whose records do not fit
/// loses them. Commits of a few thousand consumers fill it only when Iggy stalls for minutes.
const QUEUED_RECORDS: usize = 100_000;

/// Records that one send carries at most.
const RECORDS_PER_SEND: usize = 1_000;

/// The first pause, and the longest, before a failed send goes again.
const RETRY_PAUSE_FIRST: Duration = Duration::from_millis(100);
const RETRY_PAUSE_MAX: Duration = Duration::from_secs(5);

/// How long [`OffsetsFeed::close`] lets the writer send what waits. The bridge gets 5 s to close.
const DRAIN_LIMIT: Duration = Duration::from_secs(3);

/// How often a failure of the feed may warn. A consumer commits every few seconds.
const WARN_EVERY: Duration = Duration::from_mins(1);

/// The last time a failure of the feed warned, in seconds since the Unix epoch.
static WARNED_AT: AtomicU64 = AtomicU64::new(0);

/// Why records did not queue. The commit they mirror stands either way.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(super) enum FeedError {
    #[error("{CONSUMER_OFFSETS_TOPIC} has {QUEUED_RECORDS} records waiting; records dropped")]
    Full,
    #[error("the {CONSUMER_OFFSETS_TOPIC} writer stopped; records dropped")]
    Stopped,
}

/// The writer task of `__consumer_offsets`, and its queue.
#[derive(Debug)]
pub(super) struct OffsetsFeed {
    queue: FeedQueue,
    stop: CancellationToken,
    writer: Mutex<Option<JoinHandle<()>>>,
    /// The writer's Iggy client, which [`Self::close`] signs out. None for a sink of a test.
    client: Option<Arc<IggyClient>>,
}

/// The queue of the writer. A copy can queue records after its request ended.
#[derive(Debug, Clone)]
struct FeedQueue {
    records: mpsc::UnboundedSender<Vec<Record>>,
    /// One permit per record that may still queue, so the queue holds at most [`QUEUED_RECORDS`]
    /// however the records split into requests.
    room: Arc<Semaphore>,
}

/// Appends the deletions of the offsets of one group on one topic, once Iggy deleted them.
pub(super) struct OffsetDeletions {
    queue: FeedQueue,
    group: String,
    kafka_topic: String,
}

/// Where the writer sends a batch of messages, so a test can stand in for Iggy.
pub(super) trait FeedSink: Send + 'static {
    fn send(
        &mut self,
        messages: &mut [IggyMessage],
    ) -> impl Future<Output = Result<(), BridgeError>> + Send;
}

impl OffsetsFeed {
    /// A writer task that sends to `sink`, with room for `capacity` waiting records and sends of
    /// `max_send_bytes` at most.
    pub(super) fn start(sink: impl FeedSink, capacity: usize, max_send_bytes: u64) -> Self {
        let (records, waiting) = mpsc::unbounded_channel();
        let room = Arc::new(Semaphore::new(capacity));
        let stop = CancellationToken::new();
        let writer = tokio::spawn(write(
            sink,
            waiting,
            Arc::clone(&room),
            stop.clone(),
            max_send_bytes,
        ));
        Self {
            queue: FeedQueue { records, room },
            stop,
            writer: Mutex::new(Some(writer)),
            client: None,
        }
    }

    /// Lets the writer send what waits, for [`DRAIN_LIMIT`] at most, then signs its client out
    /// so Iggy ends its session at once. Records that wait past it are lost.
    pub(super) async fn close(&self) -> Result<(), BridgeError> {
        self.stop.cancel();
        let writer = self
            .writer
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        if let Some(writer) = writer
            && timeout(DRAIN_LIMIT, writer).await.is_err()
        {
            debug!("the {CONSUMER_OFFSETS_TOPIC} writer did not send what waits in time");
        }
        match &self.client {
            Some(client) => sign_out_and_shut_down(client).await,
            None => Ok(()),
        }
    }
}

impl FeedQueue {
    /// Queues `records` after the records of earlier calls. Returns at once.
    fn append(&self, records: Vec<Record>) -> Result<(), FeedError> {
        let count = u32::try_from(records.len()).map_err(|_| FeedError::Full)?;
        self.room
            .try_acquire_many(count)
            .map_err(|_| FeedError::Full)?
            // The writer gives the room back once it sent them.
            .forget();
        self.records.send(records).map_err(|_| FeedError::Stopped)
    }

    /// As [`Self::append`]. A failure only logs, at most once a minute: the offsets the records
    /// mirror stand either way.
    fn append_or_warn(&self, records: Vec<Record>) {
        match self.append(records) {
            Ok(()) => {}
            Err(error @ FeedError::Full) if warn_due(&WARNED_AT, WARN_EVERY, unix_secs()) => {
                warn!("{error}; Iggy has not taken them for a while, the offsets stand");
            }
            Err(error) => debug!("{error}"),
        }
    }
}

impl OffsetDeletions {
    /// Appends the deletion of the offset of each of the `partitions` of the topic, as Kafka
    /// writes it for each offset it deletes. A partition the group never committed gets one too,
    /// which neither reader minds.
    pub(super) fn append(self, partitions: u32) {
        let timestamp_ms = unix_millis();
        // A valid group id and a Kafka topic name fit an `int16` length, so each record encodes.
        let records = (0..partitions)
            .filter_map(|partition| i32::try_from(partition).ok())
            .filter_map(|partition| {
                offset_commit_record(
                    &self.group,
                    &self.kafka_topic,
                    partition,
                    None,
                    timestamp_ms,
                )
                .ok()
            })
            .collect();
        self.queue.append_or_warn(records);
    }
}

/// Sends what `waiting` gets, in order, everything that waits in one send as far as it fits.
/// Once `stop` fires it takes no more records, sends what waits, and ends.
async fn write(
    mut sink: impl FeedSink,
    mut waiting: mpsc::UnboundedReceiver<Vec<Record>>,
    room: Arc<Semaphore>,
    stop: CancellationToken,
    max_send_bytes: u64,
) {
    let mut pending: VecDeque<Record> = VecDeque::new();
    let mut stopping = false;
    loop {
        if !stopping && stop.is_cancelled() {
            stopping = true;
            waiting.close();
        }
        if pending.is_empty() {
            let next = if stopping {
                waiting.recv().await
            } else {
                tokio::select! {
                    next = waiting.recv() => next,
                    () = stop.cancelled() => continue,
                }
            };
            let Some(records) = next else {
                return;
            };
            pending.extend(records);
        }
        while pending.len() < RECORDS_PER_SEND {
            let Ok(records) = waiting.try_recv() else {
                break;
            };
            pending.extend(records);
        }
        let (mut messages, taken) = next_send(&mut pending, max_send_bytes);
        if !messages.is_empty() {
            send_until_done(&mut sink, &mut messages, &stop).await;
        }
        room.add_permits(taken);
    }
}

/// Takes the records of the next send from the front of `pending`: up to [`RECORDS_PER_SEND`],
/// and up to `max_bytes` of Iggy messages. Returns their messages, and how many records it took.
/// A record that does not fit an Iggy message is dropped.
fn next_send(pending: &mut VecDeque<Record>, max_bytes: u64) -> (Vec<IggyMessage>, usize) {
    let candidates = pending.len().min(RECORDS_PER_SEND);
    let records = &pending.make_contiguous()[..candidates];
    // Each message of one send stamps its time against one window, as Produce does.
    let window = TimestampWindow::of(records);
    let mut messages = Vec::with_capacity(candidates);
    let (mut taken, mut bytes) = (0, 0_u64);
    for record in records {
        match to_iggy(record, window) {
            Ok(message) => {
                let size = message.get_size_bytes().as_bytes_u64();
                if !messages.is_empty() && bytes + size > max_bytes {
                    break;
                }
                bytes += size;
                messages.push(message);
            }
            Err(error) => {
                debug!(%error, "a {CONSUMER_OFFSETS_TOPIC} record does not fit an Iggy message");
            }
        }
        taken += 1;
    }
    let _: Drain<'_, Record> = pending.drain(..taken);
    (messages, taken)
}

/// Sends `messages`, again after each failure that a retry can fix, such as a timeout or a lost
/// connection, until they land. Drops them on any other failure, or on one after `stop` fired.
async fn send_until_done(
    sink: &mut impl FeedSink,
    messages: &mut [IggyMessage],
    stop: &CancellationToken,
) {
    let mut pause = RETRY_PAUSE_FIRST;
    loop {
        let Err(error) = sink.send(messages).await else {
            return;
        };
        let retry = error.is_retriable() && !stop.is_cancelled();
        warn_failure(&error, messages.len(), retry);
        if !retry {
            return;
        }
        tokio::select! {
            () = tokio::time::sleep(pause) => {}
            () = stop.cancelled() => {}
        }
        pause = (pause * 2).min(RETRY_PAUSE_MAX);
    }
}

/// Logs a send of `records` records that failed: a warning at most once per [`WARN_EVERY`], and
/// debug otherwise.
fn warn_failure(error: &BridgeError, records: usize, retry: bool) {
    let outcome = if retry {
        "sending them again"
    } else {
        "dropping them"
    };
    if warn_due(&WARNED_AT, WARN_EVERY, unix_secs()) {
        warn!(
            %error,
            records,
            "Iggy did not take {CONSUMER_OFFSETS_TOPIC} records, {outcome}; the offsets stand"
        );
    } else {
        debug!(%error, records, "Iggy did not take {CONSUMER_OFFSETS_TOPIC} records, {outcome}");
    }
}

/// Partition 0 of the topic, on the writer's own client.
struct IggySink {
    client: Arc<IggyClient>,
    stream_id: Identifier,
    topic_id: Identifier,
}

impl FeedSink for IggySink {
    async fn send(&mut self, messages: &mut [IggyMessage]) -> Result<(), BridgeError> {
        send_settled(
            &self.client,
            &self.stream_id,
            &self.topic_id,
            0,
            messages,
            Unsettled::Abandon,
        )
        .await
    }
}

impl IggyBridge {
    /// Whether the gateway serves `__consumer_offsets`.
    #[must_use]
    pub const fn serves_consumer_offsets(&self) -> bool {
        self.config.topic_mapping.serves_consumer_offsets()
    }

    /// Whether `kafka_topic` is `__consumer_offsets` and the gateway serves it, so a write to it
    /// is refused.
    #[must_use]
    pub fn is_consumer_offsets(&self, kafka_topic: &str) -> bool {
        self.config.topic_mapping.is_consumer_offsets(kafka_topic)
    }

    /// The Iggy topic behind `__consumer_offsets`, created when missing, and the writer of its
    /// records, on a client of its own. Does nothing when the gateway does not serve the topic,
    /// or when an earlier call prepared it.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InvalidConfig`] when the topic exists with no partition, or when Iggy
    /// refused to read or create it, with the permission that takes. [`BridgeError::Iggy`] or
    /// [`BridgeError::Timeout`] when a call fails, which a retry can fix.
    pub async fn prepare_consumer_offsets(&self) -> Result<(), BridgeError> {
        if self.serves_consumer_offsets() {
            let _: &OffsetsFeed = self
                .consumer_offsets
                .get_or_try_init(|| self.start_consumer_offsets())
                .await?;
        }
        Ok(())
    }

    async fn start_consumer_offsets(&self) -> Result<OffsetsFeed, BridgeError> {
        let stream = self.config.topic_mapping.meta_stream().to_string();
        let stream_id = Identifier::named(&stream).map_err(BridgeError::Iggy)?;
        let topic = LogTopic {
            name: CONSUMER_OFFSETS_IGGY_TOPIC,
            partitions: PARTITIONS,
            expiry: EXPIRY,
            max_size: MaxTopicSize::Custom(IggyByteSize::from(MAX_TOPIC_BYTES)),
            durability: Durability::Replicated,
            segment_bytes: Some(SEGMENT_BYTES),
        };
        let found = self
            .gateway_topic(&stream, &stream_id, &topic, |call, source| {
                prepare_call_failed(call, &stream, source)
            })
            .await?;
        if found.partitions_count == 0 {
            return Err(BridgeError::InvalidConfig(format!(
                "Iggy topic '{stream}/{CONSUMER_OFFSETS_IGGY_TOPIC}' behind \
                 {CONSUMER_OFFSETS_TOPIC} has no partition"
            )));
        }
        check_topic_bounds(&stream, &found);
        let client = Arc::new(connect_client(&self.config).await?);
        let sink = IggySink {
            client: Arc::clone(&client),
            stream_id,
            topic_id: Identifier::named(CONSUMER_OFFSETS_IGGY_TOPIC).map_err(BridgeError::Iggy)?,
        };
        info!(
            "Serving {CONSUMER_OFFSETS_TOPIC} from Iggy topic \
             '{stream}/{CONSUMER_OFFSETS_IGGY_TOPIC}' with {} partitions",
            found.partitions_count
        );
        Ok(OffsetsFeed {
            client: Some(client),
            ..OffsetsFeed::start(sink, QUEUED_RECORDS, self.max_send_bytes())
        })
    }

    /// Lets the writer of `__consumer_offsets` send what waits, then signs its client out, if it
    /// started.
    pub(super) async fn close_consumer_offsets(&self) -> Result<(), BridgeError> {
        match self.consumer_offsets.get() {
            Some(feed) => feed.close().await,
            None => Ok(()),
        }
    }

    /// Queues `records` for `__consumer_offsets` after the records of earlier calls, when the
    /// gateway serves it, and returns at once. A failure only logs, at most once a minute: the
    /// offsets the records mirror stand either way.
    pub fn append_consumer_offsets(&self, records: Vec<Record>) {
        if records.is_empty() {
            return;
        }
        let Some(feed) = self.consumer_offsets.get() else {
            if self.serves_consumer_offsets() {
                debug!("{CONSUMER_OFFSETS_TOPIC} is not prepared; records dropped");
            }
            return;
        };
        feed.queue.append_or_warn(records);
    }

    /// What appends the deletions of the offsets of `group` on `topic` once Iggy deleted them.
    /// `None` when the gateway does not serve `__consumer_offsets`, or no Kafka name lists `topic`.
    pub(super) fn offset_deletions(
        &self,
        group: &str,
        topic: &TopicTarget,
    ) -> Option<OffsetDeletions> {
        Some(OffsetDeletions {
            queue: self.consumer_offsets.get()?.queue.clone(),
            group: group.to_owned(),
            kafka_topic: self.kafka_topic_of(topic)?,
        })
    }

    /// Appends the deletion of the offset of `group` for each of `partitions`, a Kafka topic and
    /// its partition. The group keeps its other offsets.
    pub fn append_partition_deletions(&self, group: &str, partitions: &[(String, i32)]) {
        if !self.serves_consumer_offsets() {
            return;
        }
        let timestamp_ms = unix_millis();
        // A valid group id and a Kafka topic name fit an `int16` length, so each record encodes.
        let records = partitions
            .iter()
            .filter_map(|(topic, partition)| {
                offset_commit_record(group, topic, *partition, None, timestamp_ms).ok()
            })
            .collect();
        self.append_consumer_offsets(records);
    }

    /// Appends the deletion of each offset of `removed`, a group and a partition of
    /// `kafka_topic`, which Iggy deleted, as Kafka writes it for each offset of a deleted topic.
    pub fn append_topic_deletion(&self, kafka_topic: &str, removed: &[(String, i32)]) {
        if !self.serves_consumer_offsets() {
            return;
        }
        let timestamp_ms = unix_millis();
        // A valid group id and a Kafka topic name fit an `int16` length, so each record encodes.
        let records = removed
            .iter()
            .filter_map(|(group, partition)| {
                offset_commit_record(group, kafka_topic, *partition, None, timestamp_ms).ok()
            })
            .collect();
        self.append_consumer_offsets(records);
    }

    /// Appends the deletion of each group of `groups`, on which Burrow drops the group. Kafka
    /// writes it once the group and its offsets are gone.
    pub fn append_group_deletions<'a>(&self, groups: impl IntoIterator<Item = &'a str>) {
        if !self.serves_consumer_offsets() {
            return;
        }
        let timestamp_ms = unix_millis();
        // A valid group id fits an `int16` length, so each record encodes.
        let records = groups
            .into_iter()
            .filter_map(|group| group_deletion_record(group, timestamp_ms).ok())
            .collect();
        self.append_consumer_offsets(records);
    }
}

/// The error of a call that prepares the topic. A refusal names the permission it takes, since
/// no retry fixes it. Any other failure stays as it is.
fn prepare_call_failed(call: CoordinatorLogCall, stream: &str, source: BridgeError) -> BridgeError {
    if !matches!(source, BridgeError::Iggy(IggyError::Unauthorized)) {
        return source;
    }
    let grant = match call {
        CoordinatorLogCall::CreateTopic => format!(
            "manage_topics on stream '{stream}', or an operator creates the topic and grants the \
             user read_topics, poll_messages and send_messages on it"
        ),
        CoordinatorLogCall::ReadTopic
        | CoordinatorLogCall::ReadGroup
        | CoordinatorLogCall::CreateGroup => {
            format!("read_topics, poll_messages and send_messages on stream '{stream}' or on it")
        }
    };
    BridgeError::InvalidConfig(format!(
        "cannot {call} '{stream}/{CONSUMER_OFFSETS_IGGY_TOPIC}' for {CONSUMER_OFFSETS_TOPIC}: \
         Iggy refused it, so the bridge's Iggy user needs {grant}"
    ))
}

/// Warns when the topic can grow without bound: one an operator or an earlier build created,
/// which the gateway takes as it is.
fn check_topic_bounds(stream: &str, topic: &TopicDetails) {
    let resolved = topic.resolved_options();
    let (expiry, max_size) = (resolved.message_expiry, resolved.max_topic_size);
    let expires = matches!(expiry, IggyExpiry::ExpireDuration(_));
    let capped = matches!(max_size, MaxTopicSize::Custom(_));
    if !(expires && capped) {
        warn!(
            "Iggy topic '{stream}/{CONSUMER_OFFSETS_IGGY_TOPIC}' behind {CONSUMER_OFFSETS_TOPIC} \
             has expiry {expiry} and max size {max_size}. Iggy cannot compact it, so without both \
             it grows with each commit. Update it in place to an expiry of {} days and a max size \
             of {}, as the gateway creates it",
            EXPIRY.as_secs() / 86_400,
            IggyByteSize::from(MAX_TOPIC_BYTES)
        );
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::Ordering;

    use bytes::Bytes;

    use super::*;

    /// 2025-12-02, so a record's time needs no header of its own.
    const NOW_MS: i64 = 1_764_681_600_000;

    /// A record whose Iggy payload is `[n]`.
    fn record(n: u8) -> Record {
        offset_commit_record(
            "g",
            "t",
            0,
            Some(Bytes::from(vec![n])),
            NOW_MS + i64::from(n),
        )
        .expect("record")
    }

    fn records(numbers: impl IntoIterator<Item = u8>) -> Vec<Record> {
        numbers.into_iter().map(record).collect()
    }

    /// Records each batch it gets, after `delay`, and fails each of the first `failures` sends
    /// with `error`.
    #[derive(Clone)]
    struct Recorder {
        batches: Arc<Mutex<Vec<Vec<u8>>>>,
        delay: Duration,
        failures: Arc<AtomicU64>,
        error: fn() -> BridgeError,
    }

    impl Default for Recorder {
        fn default() -> Self {
            Self {
                batches: Arc::default(),
                delay: Duration::ZERO,
                failures: Arc::default(),
                error: || BridgeError::Timeout,
            }
        }
    }

    impl Recorder {
        fn failing(failures: u64, error: fn() -> BridgeError) -> Self {
            Self {
                failures: Arc::new(AtomicU64::new(failures)),
                error,
                ..Self::default()
            }
        }

        fn batches(&self) -> Vec<Vec<u8>> {
            self.batches.lock().expect("lock").clone()
        }

        /// Waits until the batches hold `count` records.
        async fn holds(&self, count: usize) -> Vec<Vec<u8>> {
            loop {
                let batches = self.batches();
                if batches.iter().map(Vec::len).sum::<usize>() >= count {
                    return batches;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        }
    }

    impl FeedSink for Recorder {
        async fn send(&mut self, messages: &mut [IggyMessage]) -> Result<(), BridgeError> {
            tokio::time::sleep(self.delay).await;
            let failed = self
                .failures
                .try_update(Ordering::Relaxed, Ordering::Relaxed, |left| {
                    left.checked_sub(1)
                })
                .is_ok();
            if failed {
                return Err((self.error)());
            }
            let payloads = messages.iter().map(|message| message.payload[0]).collect();
            self.batches.lock().expect("lock").push(payloads);
            Ok(())
        }
    }

    fn start(sink: &Recorder) -> OffsetsFeed {
        OffsetsFeed::start(sink.clone(), 64, u64::MAX)
    }

    #[tokio::test]
    async fn given_requests_when_appended_should_send_their_records_in_order() {
        let sink = Recorder::default();
        let feed = start(&sink);
        feed.queue.append(records([1, 2])).expect("queued");
        feed.queue.append(records([3])).expect("queued");
        assert_eq!(sink.holds(3).await.concat(), vec![1, 2, 3]);
    }

    /// Two sends that time out, 30 s of stall, lose nothing: the batch goes again until it lands,
    /// and the one queued behind it follows.
    #[tokio::test(start_paused = true)]
    async fn given_a_30_s_stall_when_two_batches_wait_should_send_both_in_order() {
        let sink = Recorder {
            delay: Duration::from_secs(15),
            ..Recorder::failing(2, || BridgeError::Timeout)
        };
        let feed = start(&sink);
        feed.queue.append(records([1])).expect("queued");
        tokio::time::sleep(Duration::from_secs(1)).await;
        feed.queue.append(records([2])).expect("queued");
        assert_eq!(sink.holds(2).await, vec![vec![1], vec![2]]);
    }

    /// A refusal that no retry fixes costs its own records, never the feed.
    #[tokio::test]
    async fn given_a_refused_send_should_drop_it_and_keep_sending_later_records() {
        let sink = Recorder::failing(1, || BridgeError::Iggy(IggyError::Unauthorized));
        let feed = start(&sink);
        feed.queue.append(records([1])).expect("queued");
        tokio::time::sleep(Duration::from_millis(50)).await;
        feed.queue.append(records([2])).expect("queued");
        assert_eq!(sink.holds(1).await, vec![vec![2]]);
    }

    #[tokio::test]
    async fn given_a_full_queue_should_drop_the_records_at_once() {
        let sink = Recorder {
            delay: Duration::from_secs(1),
            ..Recorder::default()
        };
        let feed = OffsetsFeed::start(sink, 2, u64::MAX);
        feed.queue.append(records([1, 2])).expect("queued");
        assert_eq!(feed.queue.append(records([3])), Err(FeedError::Full));
    }

    #[tokio::test]
    async fn given_more_records_than_a_send_holds_should_split_them_in_order() {
        let sink = Recorder::default();
        let feed = OffsetsFeed::start(sink.clone(), RECORDS_PER_SEND * 2, u64::MAX);
        let numbers = (0..=u8::MAX).cycle().take(RECORDS_PER_SEND + 5);
        feed.queue.append(records(numbers)).expect("queued");
        let batches = sink.holds(RECORDS_PER_SEND + 5).await;
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), RECORDS_PER_SEND);
        assert_eq!(batches[1].len(), 5);
    }

    #[tokio::test]
    async fn given_more_bytes_than_a_send_holds_should_split_them_in_order() {
        let one = to_iggy(&record(1), TimestampWindow::of(&[record(1)]))
            .expect("message")
            .get_size_bytes()
            .as_bytes_u64();
        let sink = Recorder::default();
        let feed = OffsetsFeed::start(sink.clone(), 64, one * 2);
        feed.queue.append(records([1, 2, 3])).expect("queued");
        assert_eq!(sink.holds(3).await, vec![vec![1, 2], vec![3]]);
    }

    #[tokio::test]
    async fn given_records_waiting_when_closed_should_send_them_then_refuse_more() {
        let sink = Recorder {
            delay: Duration::from_millis(100),
            ..Recorder::default()
        };
        let feed = start(&sink);
        feed.queue.append(records([1])).expect("queued");
        feed.queue.append(records([2])).expect("queued");
        feed.close().await.expect("closed");
        assert_eq!(sink.batches().concat(), vec![1, 2]);
        assert_eq!(feed.queue.append(records([3])), Err(FeedError::Stopped));
    }
}
