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

use crate::prelude::{
    Durability, EncryptorKind, Identifier, IggyDuration, IggyError, Partitioning,
};
use bon::Builder;
use std::sync::Arc;
use std::time::Duration;

const DEFAULT_LINGER_TIME: Duration = Duration::from_millis(5);

/// The settings of a producer that [`IggyStreamProducer`](crate::stream_builder::IggyStreamProducer)
/// builds, and of the stream and topic that it can create.
#[derive(Builder, Debug, Clone)]
#[builder(on(String, into))]
pub struct IggyProducerConfig {
    /// Name of the stream. Must be unique.
    stream_name: String,
    /// Name of the topic. Must be unique.
    topic_name: String,
    /// Sets the number of partitions to create for the topic
    topic_partitions_count: u32,
    /// Message durability for topic creation. Persisted provides crash-safe retry receipts;
    /// Replicated accepts sends without that crash-recovery guarantee.
    #[builder(default)]
    topic_durability: Durability,
    /// Maximum messages per direct-send request. Zero uses the SDK's maximum batch length.
    batch_length: u32,
    /// Minimum gap between sequential direct sends, measured from the previous successful send.
    linger_time: IggyDuration,
    /// Specifies to which partition the messages should be sent.
    partitioning: Partitioning,
    /// Sets a optional client side encryptor for encrypting the messages' payloads. Currently only `Aes256Gcm` is supported.
    /// Note, this is independent of server side encryption meaning you can add client encryption, server encryption, or both.
    encryptor: Option<Arc<EncryptorKind>>,
}

impl Default for IggyProducerConfig {
    fn default() -> Self {
        Self {
            stream_name: "test_stream".to_string(),
            topic_name: "test_topic".to_string(),
            batch_length: 100,
            linger_time: IggyDuration::new(DEFAULT_LINGER_TIME),
            partitioning: Partitioning::balanced(),
            topic_partitions_count: 1,
            topic_durability: Durability::default(),
            encryptor: None,
        }
    }
}

impl IggyProducerConfig {
    /// Creates a new `IggyProducerConfig` with all fields defined.
    ///
    /// # Args
    ///
    /// * `stream_name` - The stream name.
    /// * `topic_name` - The topic name.
    /// * `topic_partitions_count` - The number of partitions to create.
    /// * `batch_length` - The max number of messages to send in a batch.
    /// * `linger_time` - The interval between messages sent.
    /// * `partitioning` - The partitioning strategy to use.
    /// * `encryptor` - The encryptor to use.
    ///
    /// Returns:
    /// A new `IggyProducerConfig`.
    ///
    #[must_use]
    pub fn new(
        stream_name: String,
        topic_name: String,
        topic_partitions_count: u32,
        batch_length: u32,
        linger_time: IggyDuration,
        partitioning: Partitioning,
        encryptor: Option<Arc<EncryptorKind>>,
    ) -> Self {
        Self {
            stream_name,
            topic_name,
            topic_partitions_count,
            topic_durability: Durability::default(),
            batch_length,
            linger_time,
            partitioning,
            encryptor,
        }
    }

    /// Creates a new `IggyProducerConfig` from the given stream and topic names, along with the
    /// max batch size and the send interval.
    ///
    /// # Args
    ///
    /// * `stream` - The stream name.
    /// * `topic` - The topic name.
    /// * `batch_length` - The max number of messages to send in a batch.
    /// * `linger_time` - The interval between messages sent.
    ///
    /// Returns:
    /// A new `IggyProducerConfig`.
    ///
    /// # Errors
    ///
    /// The error of [`Identifier::named`] when `stream` or `topic` is not a valid name.
    pub fn from_stream_topic(
        stream: &str,
        topic: &str,
        batch_length: u32,
        linger_time: IggyDuration,
    ) -> Result<Self, IggyError> {
        // Validate stream and topic names. Returns IggyError if names are not allowed.
        let _: Identifier = Identifier::named(stream)?;
        let _: Identifier = Identifier::named(topic)?;

        Ok(Self {
            stream_name: stream.to_string(),
            topic_name: topic.to_string(),
            batch_length,
            linger_time,
            partitioning: Partitioning::balanced(),
            topic_partitions_count: 1,
            topic_durability: Durability::default(),
            encryptor: None,
        })
    }
}

impl IggyProducerConfig {
    /// The name of the stream that the producer writes.
    #[must_use]
    pub fn stream_name(&self) -> &str {
        &self.stream_name
    }

    /// The name of the topic that the producer writes.
    #[must_use]
    pub fn topic_name(&self) -> &str {
        &self.topic_name
    }

    /// The most messages in one send request. Zero uses the SDK maximum.
    #[must_use]
    pub const fn batch_length(&self) -> u32 {
        self.batch_length
    }

    /// The shortest gap between two sends.
    #[must_use]
    pub const fn linger_time(&self) -> IggyDuration {
        self.linger_time
    }

    /// The partitions that the messages go to.
    #[must_use]
    pub const fn partitioning(&self) -> &Partitioning {
        &self.partitioning
    }

    /// Sets message durability when this configuration creates a topic.
    #[must_use]
    pub const fn with_topic_durability(mut self, durability: Durability) -> Self {
        self.topic_durability = durability;
        self
    }

    /// The message durability of a topic that the build creates.
    #[must_use]
    pub const fn topic_durability(&self) -> Durability {
        self.topic_durability
    }

    /// The partition count of a topic that the build creates.
    #[must_use]
    pub const fn topic_partitions_count(&self) -> u32 {
        self.topic_partitions_count
    }

    /// The client-side encryption of payloads and user headers, if set.
    #[must_use]
    pub fn encryptor(&self) -> Option<Arc<EncryptorKind>> {
        self.encryptor.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;

    #[test]
    fn should_be_equal() {
        let stream = "test_stream";
        let topic = "test_topic";

        // Builder is generated by the bon macro
        let config = IggyProducerConfig::builder()
            .stream_name(stream)
            .topic_name(topic)
            .topic_partitions_count(3)
            .batch_length(100)
            .linger_time(IggyDuration::from_str("5ms").unwrap())
            .partitioning(Partitioning::balanced())
            .build();

        assert_eq!(config.stream_name(), "test_stream");
        assert_eq!(config.topic_name(), "test_topic");
        assert_eq!(config.batch_length(), 100);
        assert_eq!(config.linger_time(), IggyDuration::from_str("5ms").unwrap());
        assert_eq!(config.partitioning(), &Partitioning::balanced());
        assert_eq!(config.topic_partitions_count(), 3);
    }

    #[test]
    fn should_be_default() {
        let config = IggyProducerConfig::default();
        assert_eq!(config.stream_name(), "test_stream");
        assert_eq!(config.topic_name(), "test_topic");
        assert_eq!(config.batch_length(), 100);
        assert_eq!(config.linger_time(), IggyDuration::from_str("5ms").unwrap());
        assert_eq!(config.partitioning(), &Partitioning::balanced());
        assert_eq!(config.topic_partitions_count(), 1);
    }

    #[test]
    fn should_be_new() {
        let config = IggyProducerConfig::new(
            String::from("test_stream"),
            String::from("test_topic"),
            3,
            100,
            IggyDuration::from_str("5ms").unwrap(),
            Partitioning::balanced(),
            None,
        );
        assert_eq!(config.stream_name(), "test_stream");
        assert_eq!(config.topic_name(), "test_topic");
        assert_eq!(config.batch_length(), 100);
        assert_eq!(config.linger_time(), IggyDuration::from_str("5ms").unwrap());
        assert_eq!(config.partitioning(), &Partitioning::balanced());
        assert_eq!(config.topic_partitions_count(), 3);
    }

    #[test]
    fn should_be_from_stream_topic() {
        let res = IggyProducerConfig::from_stream_topic(
            "test_stream",
            "test_topic",
            100,
            IggyDuration::from_str("5ms").unwrap(),
        );

        assert!(res.is_ok());
        let config = res.unwrap();

        assert_eq!(config.stream_name(), "test_stream");
        assert_eq!(config.topic_name(), "test_topic");
        assert_eq!(config.batch_length(), 100);
        assert_eq!(config.linger_time(), IggyDuration::from_str("5ms").unwrap());
        assert_eq!(config.partitioning(), &Partitioning::balanced());
        assert_eq!(config.topic_partitions_count(), 1);
    }
}
