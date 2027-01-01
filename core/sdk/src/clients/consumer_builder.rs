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
use crate::clients::geo_consumer_builder::IggyGeoConsumerBuilder;
use crate::clients::reader_builder::{
    DEFAULT_MAX_WAIT, DEFAULT_PREFETCH_BYTES, DEFAULT_PREFETCH_MESSAGES,
};
use crate::prelude::IggyConsumer;
use iggy_common::locking::IggyRwLock;
use iggy_common::{
    CommitPolicy, Consumer, ConsumerKind, EncryptorKind, Identifier, IggyDuration,
    NonZeroIggyDuration, PollOptions, PollingStrategy,
};
use std::sync::Arc;

const DEFAULT_OFFSET_DRAIN_TIMEOUT_SECS: u64 = 5;

/// Builds an [`IggyConsumer`]. Get one from [`IggyClient::consumer`] for a standalone consumer
/// or from [`IggyClient::consumer_group`] for a member of a consumer group.
///
/// [`IggyClient::consumer`]: crate::prelude::IggyClient::consumer
/// [`IggyClient::consumer_group`]: crate::prelude::IggyClient::consumer_group
#[derive(Debug, Clone)]
pub struct IggyConsumerBuilder {
    client: IggyRwLock<ClientWrapper>,
    consumer_name: String,
    consumer: Consumer,
    stream: Identifier,
    topic: Identifier,
    partitions: Option<Vec<u32>>,
    polling_strategy: PollingStrategy,
    poll_options: PollOptions,
    prefetch_bytes: u32,
    prefetch_messages: u32,
    create_consumer_group_if_not_exists: bool,
    encryptor: Option<Arc<EncryptorKind>>,
    polling_retry_interval: NonZeroIggyDuration,
    init_retries: Option<u32>,
    init_retry_interval: NonZeroIggyDuration,
    allow_replay: bool,
    offset_drain_timeout: IggyDuration,
    heartbeat: Option<Arc<HeartbeatOwner>>,
}

impl IggyConsumerBuilder {
    pub(crate) fn new(
        client: IggyRwLock<ClientWrapper>,
        consumer_name: String,
        consumer: Consumer,
        stream_id: Identifier,
        topic_id: Identifier,
        encryptor: Option<Arc<EncryptorKind>>,
    ) -> Self {
        Self {
            client,
            consumer_name,
            consumer,
            stream: stream_id,
            topic: topic_id,
            partitions: None,
            polling_strategy: PollingStrategy::next(),
            poll_options: PollOptions::wait(DEFAULT_MAX_WAIT.into()),
            prefetch_bytes: DEFAULT_PREFETCH_BYTES,
            prefetch_messages: DEFAULT_PREFETCH_MESSAGES,
            create_consumer_group_if_not_exists: true,
            encryptor,
            polling_retry_interval: NonZeroIggyDuration::ONE_SECOND,
            init_retries: None,
            init_retry_interval: NonZeroIggyDuration::ONE_SECOND,
            allow_replay: false,
            offset_drain_timeout: IggyDuration::new_from_secs(DEFAULT_OFFSET_DRAIN_TIMEOUT_SECS),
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

    /// Sets the partitions of a standalone consumer, which requires them. A consumer group reads
    /// the assignment of its member, so `init()` refuses them for a group.
    #[must_use]
    pub fn partitions(self, partitions: impl IntoIterator<Item = u32>) -> Self {
        Self {
            partitions: Some(partitions.into_iter().collect()),
            ..self
        }
    }

    /// Sets the start of a partition without a position. Defaults to
    /// [`PollingStrategy::next()`]. `init()` refuses a continuation, because it belongs to one
    /// partition. With [`CommitPolicy::OnRead`], the start
    /// applies only to a partition without a stored offset. A partition with one resumes after it.
    #[must_use]
    pub fn polling_strategy(self, polling_strategy: PollingStrategy) -> Self {
        Self {
            polling_strategy,
            ..self
        }
    }

    /// Sets the limits of each request and the [`CommitPolicy`] of
    /// the consumer. Defaults to [`PollOptions::wait`] of five seconds: at most 1000 messages and
    /// a 1 MiB reply, and the application commits. A message larger than the reply limit comes
    /// alone in its reply.
    #[must_use]
    pub fn poll_options(self, poll_options: PollOptions) -> Self {
        Self {
            poll_options,
            ..self
        }
    }

    /// The requested encoded bytes for in-flight and buffered replies. Default: 16 MiB. The
    /// reader raises the effective budget to at least 32 full batches of `max_bytes`, 32 MiB with
    /// the default poll options.
    #[must_use]
    pub fn prefetch_bytes(self, prefetch_bytes: u32) -> Self {
        Self {
            prefetch_bytes,
            ..self
        }
    }

    /// The requested messages for in-flight and buffered replies. Default: 16,000. The reader
    /// raises the effective budget to at least 32 full batches of `count`.
    #[must_use]
    pub fn prefetch_messages(self, prefetch_messages: u32) -> Self {
        Self {
            prefetch_messages,
            ..self
        }
    }

    /// Automatically creates the consumer group if it does not exist, also when the member
    /// joins again after a session loss. On by default.
    #[must_use]
    pub fn create_consumer_group_if_not_exists(self) -> Self {
        Self {
            create_consumer_group_if_not_exists: true,
            ..self
        }
    }

    /// Does not automatically create the consumer group if it does not exist.
    #[must_use]
    pub fn do_not_create_consumer_group_if_not_exists(self) -> Self {
        Self {
            create_consumer_group_if_not_exists: false,
            ..self
        }
    }

    /// Sets the encryptor for decrypting the messages' payloads.
    #[must_use]
    pub fn encryptor(self, encryptor: Arc<EncryptorKind>) -> Self {
        Self {
            encryptor: Some(encryptor),
            ..self
        }
    }

    /// Clears the encryptor for decrypting the messages' payloads.
    #[must_use]
    pub fn without_encryptor(self) -> Self {
        Self {
            encryptor: None,
            ..self
        }
    }

    /// Sets how long a refused partition waits before the next read: after a transient
    /// refusal, or a message that does not decode. One second by default.
    #[must_use]
    pub fn polling_retry_interval(self, interval: NonZeroIggyDuration) -> Self {
        Self {
            polling_retry_interval: interval,
            ..self
        }
    }

    /// Sets the number of retries and the interval when initializing the consumer if the stream or topic is not found.
    /// Might be useful when the stream or topic is created dynamically by the producer.
    /// By default, the consumer will not retry.
    #[must_use]
    pub fn init_retries(self, retries: u32, interval: NonZeroIggyDuration) -> Self {
        Self {
            init_retries: Some(retries),
            init_retry_interval: interval,
            ..self
        }
    }

    /// Allows replaying the messages, `false` by default.
    #[must_use]
    pub fn allow_replay(self) -> Self {
        Self {
            allow_replay: true,
            ..self
        }
    }

    /// Sets how long `shutdown()` waits for the stores of `CommitPolicy::Auto` before the reader
    /// closes. 5 seconds by default. Zero skips that wait, and a non-zero timeout returns the
    /// drain failure from `shutdown()` after abandoning any uncertain store.
    #[must_use]
    pub fn offset_drain_timeout(self, timeout: IggyDuration) -> Self {
        Self {
            offset_drain_timeout: timeout,
            ..self
        }
    }

    /// Reads a geo topic together with its shadow topics, the topics in this cluster that serve
    /// the logs of the other datacenters, as one consumer. See [`IggyGeoConsumer`].
    ///
    /// Only a consumer group reads them: `init()` refuses a standalone consumer. The options of
    /// this builder apply to the group's consumer of each topic. Set them before this call.
    /// [`do_not_create_consumer_group_if_not_exists`](Self::do_not_create_consumer_group_if_not_exists)
    /// applies only to the topic in this cluster: the consumer always creates a missing group on
    /// a shadow topic.
    ///
    /// [`IggyGeoConsumer`]: crate::prelude::IggyGeoConsumer
    #[must_use]
    pub fn with_shadows(self) -> IggyGeoConsumerBuilder {
        IggyGeoConsumerBuilder::new(self)
    }

    pub(crate) fn client(&self) -> IggyRwLock<ClientWrapper> {
        self.client.clone()
    }

    pub(crate) fn consumer_name(&self) -> &str {
        &self.consumer_name
    }

    pub(crate) const fn stream_id(&self) -> &Identifier {
        &self.stream
    }

    pub(crate) const fn topic_id(&self) -> &Identifier {
        &self.topic
    }

    pub(crate) fn is_group(&self) -> bool {
        self.consumer.kind == ConsumerKind::ConsumerGroup
    }

    pub(crate) fn commits_on_read(&self) -> bool {
        self.poll_options.commit == CommitPolicy::OnRead
    }

    /// Builds the consumer.
    ///
    /// Note: After building the consumer, `init()` must be invoked before consuming messages.
    #[must_use]
    pub fn build(self) -> IggyConsumer {
        IggyConsumer::new(
            self.client,
            self.consumer_name,
            self.consumer,
            self.stream,
            self.topic,
            self.partitions,
            self.polling_strategy,
            self.poll_options,
            self.prefetch_bytes,
            self.prefetch_messages,
            self.create_consumer_group_if_not_exists,
            self.encryptor,
            self.polling_retry_interval,
            self.init_retries,
            self.init_retry_interval,
            self.allow_replay,
            self.offset_drain_timeout,
            self.heartbeat,
        )
    }
}
