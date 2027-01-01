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

use crate::client_wrappers::client_wrapper::ClientWrapper;
use crate::clients::client::HeartbeatOwner;
use crate::clients::producer_config::{BackgroundConfig, DirectConfig};
use crate::prelude::IggyProducer;
use iggy_common::locking::IggyRwLock;
use iggy_common::{
    Durability, EncryptorKind, Identifier, IggyExpiry, MaxTopicSize, Partitioner, Partitioning,
};
use std::sync::Arc;

/// How an [`IggyProducer`] sends. It keeps its mode for its lifetime.
pub enum SendMode {
    /// Each send writes from the calling task and returns the confirmations of the server.
    Direct(DirectConfig),
    /// Each send queues its batch on a background dispatcher, which writes it later.
    Background(BackgroundConfig),
}

impl Default for SendMode {
    fn default() -> Self {
        Self::Direct(DirectConfig::builder().build())
    }
}

/// Builds an [`IggyProducer`]. Get one from
/// [`IggyClient::producer`](crate::prelude::IggyClient::producer).
pub struct IggyProducerBuilder {
    client: IggyRwLock<ClientWrapper>,
    stream: Identifier,
    stream_name: String,
    topic: Identifier,
    topic_name: String,
    encryptor: Option<Arc<EncryptorKind>>,
    partitioner: Option<Arc<dyn Partitioner>>,
    create_stream_if_not_exists: bool,
    create_topic_if_not_exists: bool,
    topic_partitions_count: u32,
    topic_message_expiry: IggyExpiry,
    topic_max_size: MaxTopicSize,
    topic_durability: Durability,
    partitioning: Option<Partitioning>,
    mode: SendMode,
    idempotent: bool,
    heartbeat: Option<Arc<HeartbeatOwner>>,
}

impl IggyProducerBuilder {
    pub(crate) fn new(
        client: IggyRwLock<ClientWrapper>,
        stream: Identifier,
        stream_name: String,
        topic: Identifier,
        topic_name: String,
        encryptor: Option<Arc<EncryptorKind>>,
        partitioner: Option<Arc<dyn Partitioner>>,
    ) -> Self {
        Self {
            client,
            stream,
            stream_name,
            topic,
            topic_name,
            partitioning: None,
            encryptor,
            partitioner,
            create_stream_if_not_exists: true,
            create_topic_if_not_exists: true,
            topic_partitions_count: 1,
            topic_message_expiry: IggyExpiry::ServerDefault,
            topic_max_size: MaxTopicSize::ServerDefault,
            topic_durability: Durability::default(),
            mode: SendMode::default(),
            idempotent: false,
            heartbeat: None,
        }
    }

    pub(crate) fn with_heartbeat(self, heartbeat: Arc<HeartbeatOwner>) -> Self {
        Self {
            heartbeat: Some(heartbeat),
            ..self
        }
    }

    /// Sets the stream identifier.
    #[must_use]
    pub fn stream(self, stream: Identifier) -> Self {
        Self { stream, ..self }
    }

    /// Sets the topic identifier.
    #[must_use]
    pub fn topic(self, topic: Identifier) -> Self {
        Self { topic, ..self }
    }

    /// Sets the encryptor for encrypting the messages' payloads.
    #[must_use]
    pub fn encryptor(self, encryptor: Arc<EncryptorKind>) -> Self {
        Self {
            encryptor: Some(encryptor),
            ..self
        }
    }

    /// Clears the encryptor for encrypting the messages' payloads.
    #[must_use]
    pub fn without_encryptor(self) -> Self {
        Self {
            encryptor: None,
            ..self
        }
    }

    /// Sets the partitioning strategy for messages.
    #[must_use]
    pub fn partitioning(self, partitioning: Partitioning) -> Self {
        Self {
            partitioning: Some(partitioning),
            ..self
        }
    }

    /// Clears the partitioning strategy.
    #[must_use]
    pub fn without_partitioning(self) -> Self {
        Self {
            partitioning: None,
            ..self
        }
    }

    /// Sets the partitioner for messages.
    #[must_use]
    pub fn partitioner(self, partitioner: Arc<dyn Partitioner>) -> Self {
        Self {
            partitioner: Some(partitioner),
            ..self
        }
    }

    /// Clears the partitioner.
    #[must_use]
    pub fn without_partitioner(self) -> Self {
        Self {
            partitioner: None,
            ..self
        }
    }

    /// Creates the stream if it does not exist - requires user to have the necessary permissions.
    #[must_use]
    pub fn create_stream_if_not_exists(self) -> Self {
        Self {
            create_stream_if_not_exists: true,
            ..self
        }
    }

    /// Does not create the stream if it does not exist.
    #[must_use]
    pub fn do_not_create_stream_if_not_exists(self) -> Self {
        Self {
            create_stream_if_not_exists: false,
            ..self
        }
    }

    /// Creates the topic if it does not exist - requires user to have the necessary permissions.
    #[must_use]
    pub fn create_topic_if_not_exists(
        self,
        partitions_count: u32,
        message_expiry: IggyExpiry,
        max_size: MaxTopicSize,
    ) -> Self {
        Self {
            create_topic_if_not_exists: true,
            topic_partitions_count: partitions_count,
            topic_message_expiry: message_expiry,
            topic_max_size: max_size,
            ..self
        }
    }

    /// Sets message durability for an automatically created topic.
    /// Defaults to Replicated. `Durability::Persisted` also provides stable
    /// storage and crash-safe retry receipts.
    #[must_use]
    pub fn topic_durability(self, durability: Durability) -> Self {
        Self {
            topic_durability: durability,
            ..self
        }
    }

    /// Does not create the topic if it does not exist.
    #[must_use]
    pub fn do_not_create_topic_if_not_exists(self) -> Self {
        Self {
            create_topic_if_not_exists: false,
            ..self
        }
    }

    /// Turns on the idempotent mode. Each chunk carries this producer's id, an
    /// epoch and the sequence of its first message, and a partition writes it
    /// once, also when the producer sends it again from a new session.
    ///
    /// The producer gets its id from [`next_producer_id`] during
    /// [`init()`](IggyProducer::init), so it needs a binary client. It picks the
    /// partition of a chunk itself, and it sends the chunks of one partition one
    /// at a time. Released builds of this SDK, of every client that embeds it
    /// and of the Swift SDK cannot poll the batches that it writes, so upgrade
    /// every consumer of the topic first. See [`IggyProducer`].
    ///
    /// [`next_producer_id`]: iggy_common::MessageClient::next_producer_id
    #[must_use]
    pub fn idempotent(self) -> Self {
        Self {
            idempotent: true,
            ..self
        }
    }

    /// Turns off the idempotent mode, the default.
    #[must_use]
    pub fn without_idempotence(self) -> Self {
        Self {
            idempotent: false,
            ..self
        }
    }

    /// Sets the producer to use direct message sending.
    /// This mode sends from the calling task without buffering between calls.
    /// `DirectConfig::linger_time` can delay a call before its requests are sent.
    #[must_use]
    pub fn direct(mut self, config: DirectConfig) -> Self {
        self.mode = SendMode::Direct(config);
        self
    }

    /// Sets the producer to use background message sending.
    /// This mode buffers messages and sends them in the background.
    #[must_use]
    pub fn background(mut self, config: BackgroundConfig) -> Self {
        self.mode = SendMode::Background(config);
        self
    }

    /// Builds the producer. It does not talk to the server: await
    /// [`IggyProducer::init`] before the first send.
    #[must_use]
    pub fn build(self) -> IggyProducer {
        IggyProducer::new(
            self.client,
            self.stream,
            self.stream_name,
            self.topic,
            self.topic_name,
            self.partitioning,
            self.encryptor,
            self.partitioner,
            self.create_stream_if_not_exists,
            self.create_topic_if_not_exists,
            self.topic_partitions_count,
            self.topic_message_expiry,
            self.topic_max_size,
            self.topic_durability,
            self.mode,
            self.idempotent,
            self.heartbeat,
        )
    }
}
