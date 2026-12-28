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

//! The Iggy side of the coordinator log: its topics, its lease group and its clients.
//!
//! The log is the topic [`COORDINATOR_LOG_TOPIC`] in the stream of the cluster id, with one
//! partition per coordinator partition. Every gateway joins the Iggy consumer group
//! [`COORDINATOR_LEASE_GROUP`] on it, and Iggy spreads the partitions over the gateways. The
//! gateways never poll through that group: it only tells each gateway which partitions to
//! claim. The claims in the log decide who owns a partition, so how long Iggy takes to hand one
//! over changes no owner.
//!
//! Who owns which partition is announced on the one-partition topic
//! [`COORDINATOR_OWNER_TOPIC`], which every gateway reads.

use std::fmt;
use std::time::Duration;

use bytes::Bytes;
use futures::future::join_all;
use iggy::prelude::{
    Consumer, ConsumerGroupClient, Durability, Identifier, IggyByteSize, IggyClient, IggyDuration,
    IggyError, IggyExpiry, IggyMessage, MaxTopicSize, MessageClient, PollOptions, PollingStrategy,
    TopicClient, TopicCreateOptions, TopicDetails,
};
use iggy_common::MIN_TOPIC_SEGMENT_SIZE;
use tracing::{debug, info};

use super::{
    IggyBridge, ONE_MESSAGE_MAX_BYTES, Unsettled, cluster_id_stream, connect_client,
    metadata_write_on, send_settled, sign_out_and_shut_down, with_request_timeout,
};
use crate::bridge::error::BridgeError;

/// The topic of the coordinator log, in the stream of the cluster id.
pub const COORDINATOR_LOG_TOPIC: &str = "coordinators";

/// The topic where each gateway announces the coordinator partitions it owns.
pub const COORDINATOR_OWNER_TOPIC: &str = "coordinator_owners";

/// The Iggy consumer group on [`COORDINATOR_LOG_TOPIC`] that spreads its partitions over the
/// gateways.
pub const COORDINATOR_LEASE_GROUP: &str = "kafka-gateways";

/// How long Iggy keeps a log record. The log has no compaction, so a group that commits often
/// fills it for this long. A coordinator writes a checkpoint at least once a day, so a load never
/// starts at an expired record unless no gateway served the partition for about a day.
const LOG_EXPIRY: Duration = Duration::from_hours(24 * 2);

/// The shortest expiry an existing log topic may have. A coordinator writes a checkpoint at least
/// once a day and checks each hour, so a shorter one can drop the last checkpoint.
const MIN_LOG_EXPIRY: Duration = Duration::from_hours(25);

/// How long Iggy keeps an announcement. Owners announce again well inside it.
const OWNER_EXPIRY: Duration = Duration::from_hours(24);

/// The segment size of the owner topic. Iggy expires only sealed segments, and announcements
/// fill the smallest one in days, so a start reads only the last few days of them.
const OWNER_SEGMENT_BYTES: u64 = MIN_TOPIC_SEGMENT_SIZE;

/// Records a read returns at most.
const READ_COUNT: u32 = 1_000;

/// The bytes a read returns at most. Above the largest group state a record can hold.
const READ_BYTES: u32 = 64 * 1024 * 1024;

/// One record as the log returns it.
#[derive(Debug, Clone)]
pub struct LoggedRecord {
    pub(crate) offset: u64,
    pub(crate) id: u128,
    /// When Iggy stored the record, in microseconds since the Unix epoch.
    pub timestamp: u64,
    pub(crate) payload: Bytes,
}

/// What one read of a partition returned.
#[derive(Debug)]
pub struct LogRead {
    pub(crate) records: Vec<LoggedRecord>,
    /// Whether the read reached the end: the partition held no record after these when Iggy
    /// answered.
    pub(crate) complete: bool,
}

/// The call to Iggy that failed while preparing the coordinator log, named in
/// [`BridgeError::CoordinatorLogCall`] with the permission it takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CoordinatorLogCall {
    /// The read of a topic of the coordinator log.
    ReadTopic,
    /// The create of a topic of the coordinator log.
    CreateTopic,
    /// The read of the lease group of the coordinator log.
    ReadGroup,
    /// The create of the lease group of the coordinator log.
    CreateGroup,
}

impl CoordinatorLogCall {
    /// What to grant when Iggy refused the call, or nothing for any other failure.
    pub(crate) fn permission_hint(self, source: &BridgeError, stream: &str) -> String {
        if !matches!(source, BridgeError::Iggy(IggyError::Unauthorized)) {
            return String::new();
        }
        let needed = match self {
            Self::CreateTopic => "manage_topics",
            Self::ReadTopic | Self::ReadGroup | Self::CreateGroup => "read_topics",
        };
        format!(
            " (the bridge's Iggy user needs {needed} on stream '{stream}', or an operator \
             creates topics '{COORDINATOR_LOG_TOPIC}' and '{COORDINATOR_OWNER_TOPIC}' there \
             and grants the user read_topics, poll_messages and send_messages on it)"
        )
    }
}

impl fmt::Display for CoordinatorLogCall {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::ReadTopic => "read Iggy topic",
            Self::CreateTopic => "create Iggy topic",
            Self::ReadGroup => "read the Iggy consumer group of",
            Self::CreateGroup => "create the Iggy consumer group of",
        })
    }
}

/// A topic that a gateway keeps for itself in the stream of the cluster id, as it creates it.
pub(super) struct LogTopic {
    pub(super) name: &'static str,
    pub(super) partitions: u32,
    pub(super) expiry: Duration,
    pub(super) max_size: MaxTopicSize,
    pub(super) durability: Durability,
    pub(super) segment_bytes: Option<u64>,
}

/// The Iggy calls of the coordinator log, on clients of their own.
///
/// The lease client is the gateway's member in the lease group, so it must outlive every other
/// call: Iggy hands its partitions to other gateways when its session ends. Reads share one
/// client, since a poll takes no lane of it. Appends spread over `writers`, since the appends of
/// one client go one at a time.
pub struct CoordinatorLink {
    stream_id: Identifier,
    log_topic: Identifier,
    owner_topic: Identifier,
    group_id: Identifier,
    lease: IggyClient,
    reader: IggyClient,
    writers: Vec<IggyClient>,
    max_send_bytes: u64,
}

impl IggyBridge {
    /// The topics and the lease group of the coordinator log, created when missing, and clients
    /// for them.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InvalidConfig`] when the log topic exists with another partition count than
    /// `partitions`, since every gateway must map each group to the same partition, or with
    /// settings that can lose its records.
    /// [`BridgeError::CoordinatorLogCall`] when a call to Iggy fails, with the permission it
    /// takes. [`BridgeError::Iggy`] or [`BridgeError::Timeout`] when a client does not connect.
    pub async fn coordinator_link(
        &self,
        partitions: u32,
        writers: usize,
    ) -> Result<CoordinatorLink, BridgeError> {
        let stream_name = cluster_id_stream(self.config.topic_mapping.default_stream());
        let stream_id = Identifier::named(&stream_name).map_err(BridgeError::Iggy)?;
        let log_topic = Identifier::named(COORDINATOR_LOG_TOPIC).map_err(BridgeError::Iggy)?;
        let owner_topic = Identifier::named(COORDINATOR_OWNER_TOPIC).map_err(BridgeError::Iggy)?;
        let group_id = Identifier::named(COORDINATOR_LEASE_GROUP).map_err(BridgeError::Iggy)?;

        let found = self
            .gateway_topic(
                &stream_name,
                &stream_id,
                &LogTopic {
                    name: COORDINATOR_LOG_TOPIC,
                    partitions,
                    expiry: LOG_EXPIRY,
                    // A claim that a crash of a quorum loses would let two gateways own one
                    // partition. So each append waits for stable storage on a quorum.
                    max_size: MaxTopicSize::Unlimited,
                    durability: Durability::Persisted,
                    segment_bytes: None,
                },
                |call, source| {
                    coordinator_call_failed(call, &stream_name, COORDINATOR_LOG_TOPIC, source)
                },
            )
            .await?;
        if found.partitions_count != partitions {
            return Err(BridgeError::InvalidConfig(format!(
                "Iggy topic '{stream_name}/{COORDINATOR_LOG_TOPIC}' has {} partitions, but the \
                 coordinator log uses {partitions}; every gateway maps each group to one of them, \
                 so the count never changes",
                found.partitions_count
            )));
        }
        check_log_topic(&stream_name, &found)?;
        let _: TopicDetails = self
            .gateway_topic(
                &stream_name,
                &stream_id,
                &LogTopic {
                    name: COORDINATOR_OWNER_TOPIC,
                    partitions: 1,
                    expiry: OWNER_EXPIRY,
                    max_size: MaxTopicSize::Unlimited,
                    durability: Durability::Replicated,
                    segment_bytes: Some(OWNER_SEGMENT_BYTES),
                },
                |call, source| {
                    coordinator_call_failed(call, &stream_name, COORDINATOR_OWNER_TOPIC, source)
                },
            )
            .await?;
        self.lease_group(&stream_name, &stream_id, &log_topic, &group_id)
            .await?;

        // The lease client, the reader, then the writers.
        let mut clients = self.connect_clients(2 + writers.max(1)).await?.into_iter();
        let (Some(lease), Some(reader)) = (clients.next(), clients.next()) else {
            return Err(BridgeError::InvalidConfig(
                "the coordinator log opened too few clients".to_string(),
            ));
        };
        let clients: Vec<IggyClient> = clients.collect();
        info!(
            "Coordinator log ready on Iggy topic '{stream_name}/{COORDINATOR_LOG_TOPIC}' with \
             {partitions} partitions"
        );
        Ok(CoordinatorLink {
            stream_id,
            log_topic,
            owner_topic,
            group_id,
            lease,
            reader,
            writers: clients,
            max_send_bytes: self.max_send_bytes(),
        })
    }

    /// `count` clients, connected and signed in. When one does not connect, the ones before it
    /// sign out, so a startup that tries again leaves no session behind.
    async fn connect_clients(&self, count: usize) -> Result<Vec<IggyClient>, BridgeError> {
        let mut clients = Vec::with_capacity(count);
        for _ in 0..count {
            match connect_client(&self.config).await {
                Ok(client) => clients.push(client),
                Err(error) => {
                    let _: Vec<Result<(), BridgeError>> =
                        join_all(clients.iter().map(sign_out_and_shut_down)).await;
                    return Err(error);
                }
            }
        }
        Ok(clients)
    }

    /// The topic `topic`, created when the read finds none: Iggy checks the permission to create
    /// before it checks whether the name exists, so a topic an operator created needs no
    /// `manage_topics`. `failed` gives the error of a call that failed.
    pub(super) async fn gateway_topic(
        &self,
        stream: &str,
        stream_id: &Identifier,
        topic: &LogTopic,
        failed: impl Fn(CoordinatorLogCall, BridgeError) -> BridgeError + Sync,
    ) -> Result<TopicDetails, BridgeError> {
        let topic_id = Identifier::named(topic.name).map_err(BridgeError::Iggy)?;
        let failed = &failed;
        let read = || async {
            with_request_timeout(self.client.get_topic(stream_id, &topic_id))
                .await
                .map_err(|error| failed(CoordinatorLogCall::ReadTopic, error))
        };
        if let Some(found) = read().await? {
            return Ok(found);
        }
        let options = TopicCreateOptions {
            partitions_count: Some(topic.partitions),
            message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(topic.expiry))),
            max_topic_size: Some(topic.max_size),
            segment_size: topic.segment_bytes.map(IggyByteSize::from),
            durability: topic.durability,
            ..TopicCreateOptions::default()
        };
        match self
            .metadata_write(|| self.client.create_topic(stream_id, topic.name, &options))
            .await
        {
            Ok(created) => return Ok(created),
            // Another gateway created it first.
            Err(BridgeError::Iggy(IggyError::TopicNameAlreadyExists(_, _))) => {}
            Err(error) => return Err(failed(CoordinatorLogCall::CreateTopic, error)),
        }
        read().await?.ok_or_else(|| {
            failed(
                CoordinatorLogCall::ReadTopic,
                BridgeError::Iggy(IggyError::TopicNameNotFound(
                    topic.name.to_string(),
                    stream.to_string(),
                )),
            )
        })
    }

    /// The lease group, created when the read finds none.
    async fn lease_group(
        &self,
        stream: &str,
        stream_id: &Identifier,
        log_topic: &Identifier,
        group_id: &Identifier,
    ) -> Result<(), BridgeError> {
        let failed =
            |call, source| coordinator_call_failed(call, stream, COORDINATOR_LOG_TOPIC, source);
        let found = with_request_timeout(
            self.client
                .get_consumer_group(stream_id, log_topic, group_id),
        )
        .await
        .map_err(|error| failed(CoordinatorLogCall::ReadGroup, error))?;
        if found.is_some() {
            return Ok(());
        }
        match self
            .metadata_write(|| {
                self.client
                    .create_consumer_group(stream_id, log_topic, COORDINATOR_LEASE_GROUP)
            })
            .await
        {
            Ok(_) | Err(BridgeError::Iggy(IggyError::ConsumerGroupNameAlreadyExists(_, _))) => {
                Ok(())
            }
            Err(error) => Err(failed(CoordinatorLogCall::CreateGroup, error)),
        }
    }
}

fn coordinator_call_failed(
    call: CoordinatorLogCall,
    stream: &str,
    topic: &'static str,
    source: BridgeError,
) -> BridgeError {
    BridgeError::CoordinatorLogCall {
        call,
        stream: stream.to_string(),
        topic,
        source: Box::new(source),
    }
}

/// Refuses a log topic that can lose records the log needs. Only an operator makes one.
fn check_log_topic(stream: &str, topic: &TopicDetails) -> Result<(), BridgeError> {
    let durability = TopicCreateOptions::from_resource_options(&topic.options).durability;
    let resolved = topic.resolved_options();
    let (expiry, max_size) = (resolved.message_expiry, resolved.max_topic_size);
    if keeps_log_records(durability, expiry, max_size) {
        return Ok(());
    }
    Err(BridgeError::InvalidConfig(format!(
        "Iggy topic '{stream}/{COORDINATOR_LOG_TOPIC}' has durability {durability}, expiry \
         {expiry} and max size {max_size}. The coordinator log needs durability persisted, or a \
         crash of a quorum can give one partition two owners. It needs an expiry of at least {} \
         hours or none, and an unlimited max size, or a load can miss the last checkpoint. \
         Update the expiry and the max size, or recreate the topic with durability persisted",
        MIN_LOG_EXPIRY.as_secs() / 3600
    )))
}

/// Whether a log topic keeps each claim through a crash of a quorum, and each record until a
/// newer checkpoint replaces it. Iggy deletes the oldest segments past a max size whatever their
/// age, and the log has no compaction, so any max size can drop the last checkpoint.
fn keeps_log_records(durability: Durability, expiry: IggyExpiry, max_size: MaxTopicSize) -> bool {
    let expires_early = match expiry {
        IggyExpiry::ExpireDuration(duration) => duration.get_duration() < MIN_LOG_EXPIRY,
        // Iggy expires nothing under its server default.
        IggyExpiry::NeverExpire | IggyExpiry::ServerDefault => false,
    };
    // Iggy's server default is unlimited.
    let capped = matches!(max_size, MaxTopicSize::Custom(_));
    durability == Durability::Persisted && !expires_early && !capped
}

impl CoordinatorLink {
    /// The message bytes one append sends at most: Iggy's message size, less its frame.
    #[must_use]
    pub const fn max_send_bytes(&self) -> u64 {
        self.max_send_bytes
    }

    /// Joins the lease group. Iggy then gives this gateway a share of the partitions.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the call to Iggy fails.
    pub async fn join_lease(&self) -> Result<(), BridgeError> {
        metadata_write_on(&self.lease, || {
            self.lease
                .join_consumer_group(&self.stream_id, &self.log_topic, &self.group_id)
        })
        .await
    }

    /// Leaves the lease group, so Iggy hands this gateway's partitions to the others at once.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the call to Iggy fails.
    pub async fn leave_lease(&self) -> Result<(), BridgeError> {
        metadata_write_on(&self.lease, || {
            self.lease
                .leave_consumer_group(&self.stream_id, &self.log_topic, &self.group_id)
        })
        .await
    }

    /// The partitions Iggy gives this gateway now, or `None` when it is no member.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the call to Iggy fails.
    pub async fn assignment(&self) -> Result<Option<Vec<u32>>, BridgeError> {
        let assignment = with_request_timeout(self.lease.sync_consumer_group(
            &self.stream_id,
            &self.log_topic,
            &self.group_id,
        ))
        .await?;
        Ok(assignment.map(|assignment| assignment.partitions))
    }

    /// Appends `records`, each with its id, to `partition` as one batch, on the writer client
    /// that serves the partition.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the send fails or times out. The records can still land.
    pub async fn append(
        &self,
        partition: u32,
        records: Vec<(u128, Bytes)>,
    ) -> Result<(), BridgeError> {
        let mut messages = records
            .into_iter()
            .map(|(id, payload)| IggyMessage::builder().id(id).payload(payload).build())
            .collect::<Result<Vec<_>, IggyError>>()
            .map_err(BridgeError::Iggy)?;
        let writer = &self.writers[partition as usize % self.writers.len()];
        send_settled(
            writer,
            &self.stream_id,
            &self.log_topic,
            partition,
            &mut messages,
            Unsettled::Fail,
        )
        .await
    }

    /// The records of `partition` from offset `from`. With a `wait`, Iggy holds the read until a
    /// record is there or the wait ends, so an empty answer means none arrived.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the poll fails.
    pub async fn read(
        &self,
        partition: u32,
        from: u64,
        wait: Duration,
    ) -> Result<LogRead, BridgeError> {
        read_topic(
            &self.reader,
            &self.stream_id,
            &self.log_topic,
            partition,
            from,
            wait,
        )
        .await
    }

    /// The offset of the last record of `partition`, which holds one. A read from `next`, the
    /// offset after the last record the caller has, so its answer is empty when none is newer.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the poll fails.
    pub async fn last_offset(&self, partition: u32, next: u64) -> Result<u64, BridgeError> {
        let polled = with_request_timeout(self.reader.poll_messages(
            &self.stream_id,
            &self.log_topic,
            partition,
            &Consumer::default(),
            &PollingStrategy::offset(next),
            PollOptions {
                count: 1,
                max_bytes: ONE_MESSAGE_MAX_BYTES,
                ..PollOptions::default()
            },
        ))
        .await?;
        Ok(polled.current_offset)
    }

    /// The last record of `partition`, if it holds any.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the poll fails.
    pub async fn last(&self, partition: u32) -> Result<Option<LoggedRecord>, BridgeError> {
        let polled = with_request_timeout(self.reader.poll_messages(
            &self.stream_id,
            &self.log_topic,
            partition,
            &Consumer::default(),
            &PollingStrategy::last(),
            PollOptions {
                count: 1,
                max_bytes: ONE_MESSAGE_MAX_BYTES,
                ..PollOptions::default()
            },
        ))
        .await?;
        Ok(polled.messages.into_iter().last().map(LoggedRecord::from))
    }

    /// Announces that this gateway owns a partition.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the send fails.
    pub async fn announce(&self, payload: Bytes) -> Result<(), BridgeError> {
        let mut messages = vec![
            IggyMessage::builder()
                .payload(payload)
                .build()
                .map_err(BridgeError::Iggy)?,
        ];
        send_settled(
            &self.writers[0],
            &self.stream_id,
            &self.owner_topic,
            0,
            &mut messages,
            Unsettled::Fail,
        )
        .await
    }

    /// The announcements from offset `from`, waiting as [`Self::read`] does.
    ///
    /// # Errors
    ///
    /// [`BridgeError`] when the poll fails.
    pub async fn read_announcements(
        &self,
        from: u64,
        wait: Duration,
    ) -> Result<LogRead, BridgeError> {
        read_topic(
            &self.reader,
            &self.stream_id,
            &self.owner_topic,
            0,
            from,
            wait,
        )
        .await
    }

    /// Signs every client out, the writers and the reader at once. The lease client goes last,
    /// so the other gateways take the partitions only once this one writes nothing more.
    pub async fn close(&self) {
        let clients = self.writers.iter().chain([&self.reader]);
        for closed in join_all(clients.map(sign_out_and_shut_down)).await {
            if let Err(error) = closed {
                debug!(%error, "coordinator log client did not close cleanly");
            }
        }
        if let Err(error) = sign_out_and_shut_down(&self.lease).await {
            debug!(%error, "coordinator lease client did not close cleanly");
        }
    }
}

async fn read_topic(
    client: &IggyClient,
    stream_id: &Identifier,
    topic_id: &Identifier,
    partition: u32,
    from: u64,
    wait: Duration,
) -> Result<LogRead, BridgeError> {
    let options = PollOptions {
        count: READ_COUNT,
        max_bytes: READ_BYTES,
        ..PollOptions::wait(IggyDuration::from(wait))
    };
    let polled = tokio::time::timeout(
        options.request_timeout().get_duration(),
        client.poll_messages(
            stream_id,
            topic_id,
            partition,
            &Consumer::default(),
            &PollingStrategy::offset(from),
            options,
        ),
    )
    .await
    .map_err(|_elapsed| BridgeError::Timeout)?
    .map_err(BridgeError::Iggy)?;
    let end = polled.current_offset;
    let records: Vec<LoggedRecord> = polled
        .messages
        .into_iter()
        .map(LoggedRecord::from)
        .collect();
    let next = records.last().map_or(from, |last| last.offset + 1);
    // Iggy names 0 for a partition that holds one record, and also for one that holds none.
    let complete = next > end || next == 0;
    Ok(LogRead { records, complete })
}

impl From<IggyMessage> for LoggedRecord {
    fn from(message: IggyMessage) -> Self {
        Self {
            offset: message.header.offset,
            id: message.header.id,
            timestamp: message.header.timestamp,
            payload: message.payload,
        }
    }
}

impl std::fmt::Debug for CoordinatorLink {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CoordinatorLink").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn expiry(duration: Duration) -> IggyExpiry {
        IggyExpiry::ExpireDuration(IggyDuration::from(duration))
    }

    #[test]
    fn given_the_settings_a_gateway_creates_should_keep_the_log_records() {
        assert!(keeps_log_records(
            Durability::Persisted,
            expiry(LOG_EXPIRY),
            MaxTopicSize::Unlimited
        ));
    }

    #[test]
    fn given_log_topic_settings_should_refuse_only_those_that_lose_records() {
        let unlimited = MaxTopicSize::Unlimited;
        assert!(
            !keeps_log_records(Durability::Replicated, IggyExpiry::NeverExpire, unlimited),
            "a crash of a quorum can lose a claim"
        );
        assert!(
            !keeps_log_records(
                Durability::Persisted,
                expiry(Duration::from_hours(24)),
                unlimited
            ),
            "the last checkpoint can expire"
        );
        assert!(
            !keeps_log_records(
                Durability::Persisted,
                IggyExpiry::NeverExpire,
                MaxTopicSize::Custom(IggyByteSize::from(u64::from(u32::MAX)))
            ),
            "the segment cleaner can delete the last checkpoint"
        );
        assert!(keeps_log_records(
            Durability::Persisted,
            IggyExpiry::NeverExpire,
            unlimited
        ));
        assert!(keeps_log_records(
            Durability::Persisted,
            IggyExpiry::ServerDefault,
            MaxTopicSize::ServerDefault
        ));
        assert!(keeps_log_records(
            Durability::Persisted,
            expiry(MIN_LOG_EXPIRY),
            unlimited
        ));
    }
}
