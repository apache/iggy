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
//! a group commits or deletes to the Iggy topic [`CONSUMER_OFFSETS_IGGY_TOPIC`] in the stream of
//! the cluster id, in Kafka's own record format. Kafka clients read it as
//! [`CONSUMER_OFFSETS_TOPIC`]: Burrow follows group lag from it, and kminion can in its
//! `offsetsTopic` mode.
//!
//! The records are a feed, not the store: a group reads its offsets back from Iggy's consumer
//! offsets as before. One writer task per gateway sends them, on a client of its own, in the order
//! the requests queued them, many requests to a send. A caller waits for its records only until
//! its own deadline, so an Iggy that stalls delays a commit by at most its offset hold, and the
//! writer sends the records once Iggy answers.
//!
//! A send that times out or ends in doubt keeps the client's lane for the partition, and the SDK
//! fails each later send there at once. So the writer settles it first, as the coordinator log
//! does, and records stay in order. Only when Iggy cannot tell how that send ended does the writer
//! abandon it: its records may then land late, after later ones, or not at all, which a feed can
//! take and the commits it mirrors never see.

use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use bytes::Bytes;
use iggy::prelude::{
    Client, Identifier, IggyByteSize, IggyClient, IggyDuration, IggyError, IggyExpiry, IggyMessage,
    MaxTopicSize, MessageClient, Partitioning, TopicClient, TopicCreateOptions, TopicDetails,
};
use iggy_kafka_wire::consumer_offsets::{group_metadata_key, offset_commit_key};
use iggy_kafka_wire::records::{TimestampWindow, to_iggy};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::records::{Record, TimestampType};
use tokio::sync::{mpsc, oneshot};
use tokio::time::{Instant, timeout_at};
use tracing::{debug, info, warn};

use super::{
    IggyBridge, REQUEST_TIMEOUT, connect_client, resolve_blocker, sign_out_and_shut_down,
    with_request_timeout,
};
use crate::bridge::error::BridgeError;
use crate::bridge::topic_map::{CONSUMER_OFFSETS_IGGY_TOPIC, CONSUMER_OFFSETS_TOPIC};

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

/// Requests that wait for the writer at most. A request past it loses its records.
const QUEUE_CAPACITY: usize = 4096;

/// Records that one send carries at most.
const RECORDS_PER_SEND: usize = 1_000;

/// How often a failure of the feed may warn. A consumer commits every few seconds.
const WARN_EVERY: Duration = Duration::from_mins(1);

/// One record of `__consumer_offsets`: an `OffsetCommitKey` or a `GroupMetadataKey`, and the
/// committed offset or none for a deletion. See `iggy_kafka_wire::consumer_offsets`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetsRecord {
    pub key: Bytes,
    pub value: Option<Bytes>,
    /// Milliseconds since the epoch.
    pub timestamp_ms: i64,
}

impl OffsetsRecord {
    /// The deletion of the offset of `partition` of `topic` that `group` committed. kminion drops
    /// the offset on it, and Burrow skips it.
    ///
    /// # Errors
    ///
    /// When `group` or `topic` is longer than an `int16` length holds, which Kafka also refuses.
    pub fn offset_deletion(
        group: &str,
        topic: &str,
        partition: i32,
        timestamp_ms: i64,
    ) -> iggy_kafka_wire::Result<Self> {
        Ok(Self {
            key: offset_commit_key(group, topic, partition)?,
            value: None,
            timestamp_ms,
        })
    }

    /// The deletion of `group`. Burrow drops the group on it, and kminion skips it.
    ///
    /// # Errors
    ///
    /// When `group` is longer than an `int16` length holds, which Kafka also refuses.
    pub fn group_deletion(group: &str, timestamp_ms: i64) -> iggy_kafka_wire::Result<Self> {
        Ok(Self {
            key: group_metadata_key(group)?,
            value: None,
            timestamp_ms,
        })
    }
}

/// Why an append did not land by the caller's deadline. The commit it mirrors stands either way.
#[derive(Debug, Clone, thiserror::Error)]
pub(super) enum FeedError {
    #[error("{CONSUMER_OFFSETS_TOPIC} has {QUEUE_CAPACITY} requests waiting; records dropped")]
    Full,
    #[error("{CONSUMER_OFFSETS_TOPIC} did not take the records by the deadline; they still go")]
    Late,
    #[error("the {CONSUMER_OFFSETS_TOPIC} writer stopped; records dropped")]
    Stopped,
    #[error("{CONSUMER_OFFSETS_TOPIC} refused the records: {0}")]
    Refused(String),
    #[error("a {CONSUMER_OFFSETS_TOPIC} record does not fit an Iggy message: {0}")]
    Unencodable(String),
}

/// The records of one request, and where their outcome goes.
struct Queued {
    records: Vec<OffsetsRecord>,
    done: oneshot::Sender<Result<(), FeedError>>,
}

/// The queue of the writer task of `__consumer_offsets`. Dropping it ends the task once it sent
/// what waits.
#[derive(Debug)]
pub(super) struct OffsetsFeed {
    queue: mpsc::Sender<Queued>,
    /// The writer's Iggy client, which [`Self::close`] signs out. None for a sink of a test.
    client: Option<Arc<IggyClient>>,
}

/// Where the writer sends a batch of records, so a test can stand in for Iggy.
pub(super) trait FeedSink: Send + 'static {
    fn send(
        &mut self,
        records: Vec<OffsetsRecord>,
    ) -> impl Future<Output = Result<(), FeedError>> + Send;
}

impl OffsetsFeed {
    /// A writer task that sends to `sink`, with room for `capacity` waiting requests.
    pub(super) fn start(sink: impl FeedSink, capacity: usize) -> Self {
        let (queue, waiting) = mpsc::channel(capacity);
        tokio::spawn(write(sink, waiting));
        Self {
            queue,
            client: None,
        }
    }

    /// Signs the writer's client out, so Iggy ends its session at once. A send still running
    /// fails, and its records are lost.
    pub(super) async fn close(&self) -> Result<(), BridgeError> {
        match &self.client {
            Some(client) => sign_out_and_shut_down(client).await,
            None => Ok(()),
        }
    }

    /// Queues `records`, then waits for the writer until `deadline`.
    async fn append(
        &self,
        records: Vec<OffsetsRecord>,
        deadline: Instant,
    ) -> Result<(), FeedError> {
        let (done, outcome) = oneshot::channel();
        self.queue
            .try_send(Queued { records, done })
            .map_err(|error| match error {
                mpsc::error::TrySendError::Full(_) => FeedError::Full,
                mpsc::error::TrySendError::Closed(_) => FeedError::Stopped,
            })?;
        match timeout_at(deadline, outcome).await {
            Ok(Ok(outcome)) => outcome,
            Ok(Err(_dropped)) => Err(FeedError::Stopped),
            Err(_elapsed) => Err(FeedError::Late),
        }
    }
}

/// Sends what `waiting` gets, in order: everything that waits, up to [`RECORDS_PER_SEND`]
/// records, goes in one send, and each request gets the outcome of the sends that carried it.
async fn write(mut sink: impl FeedSink, mut waiting: mpsc::Receiver<Queued>) {
    while let Some(first) = waiting.recv().await {
        let mut done = vec![first.done];
        let mut records = first.records;
        while records.len() < RECORDS_PER_SEND {
            let Ok(next) = waiting.try_recv() else {
                break;
            };
            records.extend(next.records);
            done.push(next.done);
        }
        let mut outcome = Ok(());
        let mut rest = records;
        while !rest.is_empty() {
            let tail = rest.split_off(rest.len().min(RECORDS_PER_SEND));
            if let Err(error) = sink.send(rest).await {
                warn_failure(&error);
                outcome = Err(error);
            }
            rest = tail;
        }
        for done in done {
            // A caller past its deadline no longer waits.
            let _ = done.send(outcome.clone());
        }
    }
}

/// The last time a failure of the feed warned, in seconds since the Unix epoch.
static WARNED_AT: AtomicU64 = AtomicU64::new(0);

/// Warns of `error` at most once per [`WARN_EVERY`], and logs it at debug otherwise.
fn warn_failure(error: &dyn std::fmt::Display) {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs());
    let last = WARNED_AT.load(Ordering::Relaxed);
    if now.saturating_sub(last) >= WARN_EVERY.as_secs()
        && WARNED_AT
            .compare_exchange(last, now, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    {
        warn!(%error, "{CONSUMER_OFFSETS_TOPIC} lost or delayed records; the offsets stand");
    } else {
        debug!(%error, "{CONSUMER_OFFSETS_TOPIC} lost or delayed records");
    }
}

/// Partition 0 of the topic, on the writer's own client.
struct IggySink {
    client: Arc<IggyClient>,
    stream_id: Identifier,
    topic_id: Identifier,
}

impl FeedSink for IggySink {
    async fn send(&mut self, records: Vec<OffsetsRecord>) -> Result<(), FeedError> {
        let records: Vec<Record> = records.iter().map(kafka_record).collect();
        let window = TimestampWindow::of(&records);
        let mut messages = records
            .iter()
            .map(|record| to_iggy(record, window))
            .collect::<Result<Vec<IggyMessage>, _>>()
            .map_err(|error| FeedError::Unencodable(error.to_string()))?;
        let partitioning = Partitioning::partition_id(0);
        let deadline = (Instant::now() + REQUEST_TIMEOUT).into_std();
        with_request_timeout(async {
            loop {
                match self
                    .client
                    .send_messages(
                        &self.stream_id,
                        &self.topic_id,
                        &partitioning,
                        &mut messages,
                    )
                    .await
                {
                    Err(IggyError::LaneBlocked(operation)) => {
                        if let Err(error) = resolve_blocker(&self.client, operation, deadline).await
                        {
                            debug!(%error, operation, "abandoning a {CONSUMER_OFFSETS_TOPIC} send");
                            self.client.abandon_operation(operation).await?;
                        }
                    }
                    sent => return sent,
                }
            }
        })
        .await
        .map(drop)
        .map_err(|error| FeedError::Refused(error.to_string()))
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
    /// refused to create it, with the permission that takes. [`BridgeError::Iggy`] or
    /// [`BridgeError::Timeout`] when a call fails, which a retry can fix.
    pub async fn prepare_consumer_offsets(&self) -> Result<(), BridgeError> {
        if !self.serves_consumer_offsets() || self.consumer_offsets.get().is_some() {
            return Ok(());
        }
        let stream = self.config.topic_mapping.meta_stream().to_string();
        let stream_id = Identifier::named(&stream).map_err(BridgeError::Iggy)?;
        let topic_id = Identifier::named(CONSUMER_OFFSETS_IGGY_TOPIC).map_err(BridgeError::Iggy)?;
        let found = match with_request_timeout(self.client.get_topic(&stream_id, &topic_id)).await?
        {
            Some(found) => found,
            None => self.create_consumer_offsets(&stream, &stream_id).await?,
        };
        if found.partitions_count == 0 {
            return Err(BridgeError::InvalidConfig(format!(
                "Iggy topic '{stream}/{CONSUMER_OFFSETS_IGGY_TOPIC}' behind \
                 {CONSUMER_OFFSETS_TOPIC} has no partition"
            )));
        }
        let client = Arc::new(connect_client(&self.config).await?);
        let sink = IggySink {
            client: Arc::clone(&client),
            stream_id,
            topic_id,
        };
        let feed = OffsetsFeed {
            client: Some(client),
            ..OffsetsFeed::start(sink, QUEUE_CAPACITY)
        };
        // A call that ran at the same time set its own.
        if let Err(unused) = self.consumer_offsets.set(feed) {
            if let Err(error) = unused.close().await {
                debug!(%error, "the unused {CONSUMER_OFFSETS_TOPIC} client did not close");
            }
        } else {
            info!(
                "Serving {CONSUMER_OFFSETS_TOPIC} from Iggy topic \
                 '{stream}/{CONSUMER_OFFSETS_IGGY_TOPIC}' with {} partitions",
                found.partitions_count
            );
        }
        Ok(())
    }

    async fn create_consumer_offsets(
        &self,
        stream: &str,
        stream_id: &Identifier,
    ) -> Result<TopicDetails, BridgeError> {
        let options = TopicCreateOptions {
            partitions_count: Some(PARTITIONS),
            message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(EXPIRY))),
            max_topic_size: Some(MaxTopicSize::Custom(IggyByteSize::from(MAX_TOPIC_BYTES))),
            segment_size: Some(IggyByteSize::from(SEGMENT_BYTES)),
            ..TopicCreateOptions::default()
        };
        match self
            .metadata_write(|| {
                self.client
                    .create_topic(stream_id, CONSUMER_OFFSETS_IGGY_TOPIC, &options)
            })
            .await
        {
            Ok(created) => return Ok(created),
            // Another gateway created it first.
            Err(BridgeError::Iggy(IggyError::TopicNameAlreadyExists(_, _))) => {}
            Err(BridgeError::Iggy(IggyError::Unauthorized)) => {
                return Err(BridgeError::InvalidConfig(format!(
                    "Iggy refused to create topic '{stream}/{CONSUMER_OFFSETS_IGGY_TOPIC}' for \
                     {CONSUMER_OFFSETS_TOPIC}: the bridge's Iggy user needs manage_topics on \
                     stream '{stream}', or an operator creates the topic and grants the user \
                     read_topics, poll_messages and send_messages on it"
                )));
            }
            Err(error) => return Err(error),
        }
        let topic_id = Identifier::named(CONSUMER_OFFSETS_IGGY_TOPIC).map_err(BridgeError::Iggy)?;
        with_request_timeout(self.client.get_topic(stream_id, &topic_id))
            .await?
            .ok_or_else(|| {
                BridgeError::Iggy(IggyError::TopicNameNotFound(
                    CONSUMER_OFFSETS_IGGY_TOPIC.to_string(),
                    stream.to_string(),
                ))
            })
    }

    /// Signs out the client of the `__consumer_offsets` writer, if it started.
    pub(super) async fn close_consumer_offsets(&self) -> Result<(), BridgeError> {
        match self.consumer_offsets.get() {
            Some(feed) => feed.close().await,
            None => Ok(()),
        }
    }

    /// Appends `records` to `__consumer_offsets` after the records of earlier calls, and waits
    /// for them until `deadline`. Records that miss it still go, unless the queue was full. A
    /// failure only logs, at most once a minute: the offsets the records mirror stand either way.
    /// Does nothing when the gateway does not serve the topic.
    pub async fn append_consumer_offsets(&self, records: Vec<OffsetsRecord>, deadline: Instant) {
        if records.is_empty() {
            return;
        }
        let Some(feed) = self.consumer_offsets.get() else {
            if self.serves_consumer_offsets() {
                debug!("{CONSUMER_OFFSETS_TOPIC} is not prepared; records dropped");
            }
            return;
        };
        match feed.append(records, deadline).await {
            Err(FeedError::Late) => debug!("{}", FeedError::Late),
            Err(error @ (FeedError::Full | FeedError::Stopped)) => warn_failure(&error),
            // The writer warned of a refusal already.
            Ok(()) | Err(FeedError::Refused(_) | FeedError::Unencodable(_)) => {}
        }
    }

    /// Appends the deletion of each group of `groups` to `__consumer_offsets`, as Kafka writes a
    /// group deletion there: a deletion of the offset of each partition of each topic, then of the
    /// group. A partition the group never committed gets one too, which neither reader minds.
    pub(super) async fn append_group_deletions(
        &self,
        groups: &[(&str, Vec<(&str, u32)>)],
        deadline: Instant,
    ) {
        if groups.is_empty() || !self.serves_consumer_offsets() {
            return;
        }
        let timestamp_ms = unix_millis();
        let mut records = Vec::new();
        for (group, topics) in groups {
            let offsets = topics.iter().flat_map(|&(topic, partitions)| {
                (0..partitions).map(move |partition| {
                    let partition = i32::try_from(partition).unwrap_or(i32::MAX);
                    OffsetsRecord::offset_deletion(group, topic, partition, timestamp_ms)
                })
            });
            for record in offsets.chain([OffsetsRecord::group_deletion(group, timestamp_ms)]) {
                match record {
                    Ok(record) => records.push(record),
                    Err(error) => {
                        debug!(%error, group, "a deletion has no {CONSUMER_OFFSETS_TOPIC} record");
                    }
                }
            }
        }
        self.append_consumer_offsets(records, deadline).await;
    }
}

/// Milliseconds since the Unix epoch, as Kafka stamps a record.
fn unix_millis() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |elapsed| {
            i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
        })
}

/// The Kafka record of `record`: no headers, and the commit time as its creation time.
fn kafka_record(record: &OffsetsRecord) -> Record {
    Record {
        transactional: false,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: -1,
        producer_id: -1,
        producer_epoch: -1,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: -1,
        timestamp: record.timestamp_ms,
        key: Some(record.key.clone()),
        value: record.value.clone(),
        headers: IndexMap::default(),
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use super::*;

    fn record(n: u8) -> OffsetsRecord {
        OffsetsRecord {
            key: Bytes::from(vec![n]),
            value: None,
            timestamp_ms: i64::from(n),
        }
    }

    /// Records each batch it gets, after `delay`, and fails the sends that `fail` names.
    #[derive(Clone, Default)]
    struct Recorder {
        batches: Arc<Mutex<Vec<Vec<u8>>>>,
        delay: Duration,
        fail: Arc<Mutex<Vec<usize>>>,
    }

    impl Recorder {
        fn batches(&self) -> Vec<Vec<u8>> {
            self.batches.lock().expect("lock").clone()
        }
    }

    impl FeedSink for Recorder {
        async fn send(&mut self, records: Vec<OffsetsRecord>) -> Result<(), FeedError> {
            tokio::time::sleep(self.delay).await;
            let at = {
                let mut batches = self.batches.lock().expect("lock");
                batches.push(records.iter().map(|record| record.key[0]).collect());
                batches.len() - 1
            };
            if self.fail.lock().expect("lock").contains(&at) {
                return Err(FeedError::Refused("stalled".to_string()));
            }
            Ok(())
        }
    }

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(5)
    }

    #[tokio::test]
    async fn given_requests_when_appended_should_send_their_records_in_order() {
        let sink = Recorder::default();
        let feed = OffsetsFeed::start(sink.clone(), 8);
        feed.append(vec![record(1), record(2)], soon())
            .await
            .expect("lands");
        feed.append(vec![record(3)], soon()).await.expect("lands");
        let sent: Vec<u8> = sink.batches().concat();
        assert_eq!(sent, vec![1, 2, 3]);
    }

    /// A caller past its deadline answers, and its records still go, before later ones.
    #[tokio::test]
    async fn given_a_slow_send_when_the_deadline_passes_should_answer_and_still_send_in_order() {
        let sink = Recorder {
            delay: Duration::from_millis(300),
            ..Recorder::default()
        };
        let feed = OffsetsFeed::start(sink.clone(), 8);
        let started = Instant::now();
        let outcome = feed
            .append(vec![record(1)], Instant::now() + Duration::from_millis(50))
            .await;
        assert!(matches!(outcome, Err(FeedError::Late)), "{outcome:?}");
        assert!(
            started.elapsed() < Duration::from_millis(250),
            "the caller did not wait"
        );
        feed.append(vec![record(2)], soon()).await.expect("lands");
        assert_eq!(sink.batches().concat(), vec![1, 2]);
    }

    /// A failed send costs its own records, never the feed.
    #[tokio::test]
    async fn given_a_failed_send_should_keep_sending_later_records() {
        let sink = Recorder::default();
        sink.fail.lock().expect("lock").push(0);
        let feed = OffsetsFeed::start(sink.clone(), 8);
        let first = feed.append(vec![record(1)], soon()).await;
        assert!(matches!(first, Err(FeedError::Refused(_))), "{first:?}");
        feed.append(vec![record(2)], soon()).await.expect("lands");
        assert_eq!(sink.batches(), vec![vec![1], vec![2]]);
    }

    #[tokio::test]
    async fn given_a_full_queue_should_drop_the_request_at_once() {
        let sink = Recorder {
            delay: Duration::from_secs(1),
            ..Recorder::default()
        };
        let feed = OffsetsFeed::start(sink, 1);
        let quick = Instant::now() + Duration::from_millis(20);
        // The writer takes the first; the second waits; the third finds the queue full.
        let _ = feed.append(vec![record(1)], quick).await;
        let _ = feed.append(vec![record(2)], quick).await;
        let third = feed.append(vec![record(3)], quick).await;
        assert!(matches!(third, Err(FeedError::Full)), "{third:?}");
    }

    #[tokio::test]
    async fn given_more_records_than_a_send_holds_should_split_them_in_order() {
        let sink = Recorder::default();
        let feed = OffsetsFeed::start(sink.clone(), 8);
        let records: Vec<OffsetsRecord> = (0..=u8::MAX)
            .cycle()
            .take(RECORDS_PER_SEND + 5)
            .map(record)
            .collect();
        feed.append(records, soon()).await.expect("lands");
        let batches = sink.batches();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].len(), RECORDS_PER_SEND);
        assert_eq!(batches[1].len(), 5);
    }
}
