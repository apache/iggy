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
//! offsets as before, and a failed append loses one record of the feed, never a commit.

use std::time::Duration;

use bytes::Bytes;
use iggy::prelude::{
    Identifier, IggyDuration, IggyError, IggyExpiry, IggyMessage, MaxTopicSize, MessageClient,
    Partitioning, TopicClient, TopicCreateOptions, TopicDetails,
};
use iggy_kafka_wire::records::{TimestampWindow, to_iggy};
use kafka_protocol::indexmap::IndexMap;
use kafka_protocol::records::{Record, TimestampType};
use tracing::info;

use super::{IggyBridge, with_request_timeout};
use crate::bridge::error::BridgeError;
use crate::bridge::topic_map::{CONSUMER_OFFSETS_IGGY_TOPIC, CONSUMER_OFFSETS_TOPIC};

/// Partitions of the topic. Kafka spreads groups over 50, but Burrow and kminion read every
/// partition, and one keeps every commit in the order the gateways appended them.
pub const CONSUMER_OFFSETS_PARTITIONS: u32 = 1;

/// How long Iggy keeps a record: Kafka's default `offsets.retention.minutes`, and the age past
/// which Burrow drops a commit (`expire-group`).
const CONSUMER_OFFSETS_EXPIRY: Duration = Duration::from_hours(24 * 7);

/// One record of `__consumer_offsets`: an `OffsetCommitKey`, and its `OffsetCommitValue` or none
/// for a deleted offset. See `iggy_kafka_wire::consumer_offsets`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OffsetsRecord {
    pub key: Bytes,
    pub value: Option<Bytes>,
    /// Milliseconds since the epoch.
    pub timestamp_ms: i64,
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

    /// The Iggy topic behind `__consumer_offsets`, created when missing. Does nothing when the
    /// gateway does not serve it.
    ///
    /// # Errors
    ///
    /// [`BridgeError::InvalidConfig`] when the topic exists with no partition, or when Iggy
    /// refused to create it, with the permission that takes. [`BridgeError::Iggy`] or
    /// [`BridgeError::Timeout`] when a call fails.
    pub async fn prepare_consumer_offsets(&self) -> Result<(), BridgeError> {
        if !self.serves_consumer_offsets() {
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
        info!(
            "Serving {CONSUMER_OFFSETS_TOPIC} from Iggy topic \
             '{stream}/{CONSUMER_OFFSETS_IGGY_TOPIC}' with {} partitions",
            found.partitions_count
        );
        Ok(())
    }

    async fn create_consumer_offsets(
        &self,
        stream: &str,
        stream_id: &Identifier,
    ) -> Result<TopicDetails, BridgeError> {
        let options = TopicCreateOptions {
            partitions_count: Some(CONSUMER_OFFSETS_PARTITIONS),
            message_expiry: Some(IggyExpiry::ExpireDuration(IggyDuration::from(
                CONSUMER_OFFSETS_EXPIRY,
            ))),
            max_topic_size: Some(MaxTopicSize::Unlimited),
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

    /// Appends `records` to `__consumer_offsets`, in order, in one send.
    ///
    /// # Errors
    ///
    /// [`BridgeError::Iggy`] when a record does not encode or the send fails, and
    /// [`BridgeError::Timeout`] when it takes longer than `REQUEST_TIMEOUT`. Some records can
    /// land after a timeout.
    pub async fn append_consumer_offsets(
        &self,
        records: &[OffsetsRecord],
    ) -> Result<(), BridgeError> {
        if records.is_empty() {
            return Ok(());
        }
        let records: Vec<Record> = records.iter().map(kafka_record).collect();
        let window = TimestampWindow::of(&records);
        let mut messages = records
            .iter()
            .map(|record| to_iggy(record, window))
            .collect::<Result<Vec<IggyMessage>, _>>()
            // A key and a value of a few dozen bytes always fit an Iggy message.
            .map_err(|error| {
                BridgeError::InvalidConfig(format!(
                    "a {CONSUMER_OFFSETS_TOPIC} record does not encode: {error}"
                ))
            })?;
        let stream_id = Identifier::named(self.config.topic_mapping.meta_stream())
            .map_err(BridgeError::Iggy)?;
        let topic_id = Identifier::named(CONSUMER_OFFSETS_IGGY_TOPIC).map_err(BridgeError::Iggy)?;
        with_request_timeout(self.client.send_messages(
            &stream_id,
            &topic_id,
            &Partitioning::partition_id(0),
            &mut messages,
        ))
        .await?;
        Ok(())
    }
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
