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

use std::sync::Arc;
use std::time::Duration;

use ext_php_rs::{exception::PhpResult, php_class, php_enum, php_impl, types::Zval, zend::ce};
use futures::StreamExt;
use iggy::prelude::{
    GeoOrigin as RustGeoOrigin, GeoReceivedMessage as RustGeoReceivedMessage,
    GeoSources as RustGeoSources, IggyGeoConsumer as RustIggyGeoConsumer,
};
use tokio::sync::Mutex;
use tokio::time::timeout;

use crate::client::optional_unsigned;
use crate::error::to_php_exception;
use crate::reader::block_on_write;
use crate::receive_message::{Checkpoint, PollingStrategy, ReceiveMessage};
use crate::runtime::runtime;

/// The topics of a geo topic that a `GeoConsumer` reads.
#[php_enum]
#[php(name = "Iggy\\GeoSources")]
#[derive(Clone, Copy)]
pub enum GeoSources {
    /// The topic in this cluster and each of its shadow topics.
    #[php(value = "both")]
    Both,
    /// Only the topic in this cluster: the messages written in this datacenter.
    #[php(value = "local_only")]
    LocalOnly,
    /// Only the shadow topics: the messages written in the other datacenters.
    #[php(value = "shadows_only")]
    ShadowsOnly,
}

impl From<GeoSources> for RustGeoSources {
    fn from(sources: GeoSources) -> Self {
        match sources {
            GeoSources::Both => Self::Both,
            GeoSources::LocalOnly => Self::LocalOnly,
            GeoSources::ShadowsOnly => Self::ShadowsOnly,
        }
    }
}

/// Where a message of a `GeoConsumer` was written: the topic in this cluster, or the shadow
/// topic that serves the log of another datacenter.
#[php_class]
#[php(name = "Iggy\\GeoOrigin")]
#[derive(Clone)]
pub struct GeoOrigin {
    pub(crate) inner: RustGeoOrigin,
}

#[php_impl]
impl GeoOrigin {
    /// The origin of the datacenter that wrote the message: the `shadow_origin` of its shadow
    /// stream. Null for the topic in this cluster.
    #[php(getter)]
    pub fn name(&self) -> Option<String> {
        self.inner.name().map(ToOwned::to_owned)
    }

    /// Whether the message comes from the topic in this cluster.
    #[php(getter, change_case = "snake_case")]
    pub const fn is_local(&self) -> bool {
        self.inner.is_local()
    }

    /// Whether the message comes from a shadow topic.
    #[php(getter, change_case = "snake_case")]
    pub const fn is_shadow(&self) -> bool {
        self.inner.is_shadow()
    }
}

/// A message that a `GeoConsumer` handed over, with the origin of the message.
#[php_class]
#[php(name = "Iggy\\GeoReceivedMessage")]
#[derive(Clone)]
pub struct GeoReceivedMessage {
    message: ReceiveMessage,
    origin: GeoOrigin,
}

#[php_impl]
impl GeoReceivedMessage {
    /// The message itself. Its offset and its partition are those of the topic of its origin.
    #[php(getter)]
    pub fn message(&self) -> ReceiveMessage {
        self.message.clone()
    }

    /// Where the message was written. Order holds within one origin and partition.
    #[php(getter)]
    pub fn origin(&self) -> GeoOrigin {
        self.origin.clone()
    }

    /// The position after this message, for `GeoConsumer::commit()`.
    pub const fn checkpoint(&self) -> Checkpoint {
        Checkpoint {
            inner: self.message.checkpoint,
        }
    }
}

impl From<RustGeoReceivedMessage> for GeoReceivedMessage {
    fn from(received: RustGeoReceivedMessage) -> Self {
        Self {
            message: ReceiveMessage {
                checkpoint: received.checkpoint(),
                inner: received.message,
            },
            origin: GeoOrigin {
                inner: received.origin,
            },
        }
    }
}

/// Reads a geo topic and its shadow topics as one consumer, through one consumer group name.
/// `Client::geoConsumerGroup()` builds one.
///
/// Each topic is a separate log with its own group of that name, its own offsets and its own
/// partition assignment. Order holds within one origin and partition only. The consumer starts
/// reading a shadow topic that appears and stops reading one that is gone while the application
/// iterates. Call `shutdown()` before destroying it.
#[php_class]
#[php(name = "Iggy\\GeoConsumer")]
pub struct IggyGeoConsumer {
    inner: Arc<Mutex<RustIggyGeoConsumer>>,
    name: String,
    stream: String,
    topic: String,
}

impl IggyGeoConsumer {
    pub(crate) fn new(consumer: RustIggyGeoConsumer) -> Self {
        Self {
            name: consumer.name().to_owned(),
            stream: consumer.stream().to_string(),
            topic: consumer.topic().to_string(),
            inner: Arc::new(Mutex::new(consumer)),
        }
    }
}

#[php_impl]
impl IggyGeoConsumer {
    /// Gets the name of the consumer group.
    pub fn name(&self) -> String {
        self.name.clone()
    }

    /// Gets the identifier of the stream of the topic in this cluster.
    pub fn stream(&self) -> String {
        self.stream.clone()
    }

    /// Gets the identifier of the topic in this cluster.
    pub fn topic(&self) -> String {
        self.topic.clone()
    }

    /// Stores the offset of a checkpoint in the topic that handed it over, as
    /// `Consumer::commit()` does. A checkpoint that no topic of this consumer handed over, also
    /// one of a shadow topic that is gone, fails with `InvalidCommand` (3).
    pub fn commit(&self, checkpoint: &Checkpoint) -> PhpResult {
        let commit = self.inner.blocking_lock().commit(checkpoint.inner);
        block_on_write(commit).map_err(to_php_exception)
    }

    /// Counts a checkpoint under `CommitPolicy::auto()` in the topic that handed it over, as
    /// `Consumer::mark()` does.
    pub fn mark(&self, checkpoint: &Checkpoint) -> PhpResult {
        self.inner
            .blocking_lock()
            .mark(checkpoint.inner)
            .map_err(to_php_exception)
    }

    /// Sets the next read position of a partition in the topic of `origin`, as
    /// `Consumer::seek()` does. Take `origin` from the `GeoReadException` that stopped the
    /// partition. It fails with `InvalidCommand` (3) when the consumer reads no topic of
    /// `origin`, and with `InvalidConfiguration` (2) after `shutdown()`.
    pub fn seek(
        &self,
        origin: &GeoOrigin,
        partition_id: u32,
        start: &PollingStrategy,
    ) -> PhpResult {
        let mut consumer = self.inner.blocking_lock();
        block_on_write(consumer.seek(&origin.inner, partition_id, start.into()))
            .map_err(to_php_exception)
    }

    /// Returns an iterator over the messages of every topic for use with foreach.
    ///
    /// `idle_timeout_micros` and the count of a message under `CommitPolicy::auto()` are those of
    /// `Consumer::iterMessages()`. An error of one topic, or of the search for shadow topics,
    /// throws Iggy\Exception\GeoReadException. The consumer stays usable after it, and a later
    /// foreach over the same iterator reads on.
    pub fn iter_messages(
        &self,
        idle_timeout_micros: Option<&Zval>,
    ) -> PhpResult<GeoMessageIterator> {
        let idle_timeout = optional_unsigned::<u64>(idle_timeout_micros, "idle_timeout_micros")?
            .map(Duration::from_micros);
        Ok(GeoMessageIterator {
            inner: Arc::clone(&self.inner),
            idle_timeout,
            current: None,
            key: 0,
            started: false,
        })
    }

    /// Shuts down the consumer of each topic, as `Consumer::shutdown()` does: each one stores
    /// what its commit policy says and leaves its group. Every topic shuts down whatever the
    /// others return, and the first error is thrown. A second call does nothing.
    pub fn shutdown(&self) -> PhpResult {
        let mut consumer = self.inner.blocking_lock();
        runtime()
            .block_on(consumer.shutdown())
            .map_err(to_php_exception)
    }
}

#[php_class]
#[php(name = "Iggy\\GeoMessageIterator")]
#[php(implements(ce = ce::iterator, stub = "\\Iterator"))]
pub struct GeoMessageIterator {
    inner: Arc<Mutex<RustIggyGeoConsumer>>,
    idle_timeout: Option<Duration>,
    current: Option<GeoReceivedMessage>,
    key: u64,
    started: bool,
}

impl GeoMessageIterator {
    fn poll_next(&mut self) -> PhpResult {
        // A read that throws leaves no message, so the message before it is not yielded again.
        self.current = None;
        let mut consumer = self.inner.blocking_lock();
        let idle_timeout = self.idle_timeout;

        // The read is cancel safe, so a message that arrives after the timeout stays in the
        // consumer for the next iteration.
        let next = runtime().block_on(async {
            match idle_timeout {
                Some(idle_timeout) => {
                    let next = timeout(idle_timeout, consumer.next()).await;
                    if next.is_err() {
                        consumer.end_wait();
                    }
                    next.ok().flatten()
                }
                None => consumer.next().await,
            }
        });
        self.current = next
            .transpose()
            .map_err(to_php_exception)?
            .map(GeoReceivedMessage::from);
        Ok(())
    }
}

#[php_impl]
impl GeoMessageIterator {
    pub fn current(&self) -> Option<GeoReceivedMessage> {
        self.current.clone()
    }

    pub const fn key(&self) -> u64 {
        self.key
    }

    pub fn next(&mut self) -> PhpResult {
        if self.current.is_some() {
            self.key += 1;
        }

        self.poll_next()
    }

    /// Reads the first message, and on a started iterator the message after the last one it
    /// yielded, as a stream has no earlier messages to go back to.
    pub fn rewind(&mut self) -> PhpResult {
        if !self.started {
            self.started = true;
            return self.poll_next();
        }

        self.next()
    }

    pub const fn valid(&self) -> bool {
        self.current.is_some()
    }
}
