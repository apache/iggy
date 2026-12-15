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

//! Bench flags that change a result. Durations are integer microseconds (`_us` suffix),
//! sizes are integer bytes.

use super::benchmark_kind::BenchmarkKind;
use serde::{Deserialize, Serialize};

const LEGACY_MAX_WAIT_US: u64 = 1_000_000;
const LEGACY_MIN_COUNT: u32 = 1;

/// Every bench flag that changes a result, with the bench defaults applied.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BenchmarkOptions {
    /// Options of the topics that the run creates.
    pub topic: BenchmarkTopicOptions,
    /// `None` for the producer-only kinds, which never poll.
    pub consumer: Option<BenchmarkConsumerOptions>,
    /// Client flags of all transports.
    pub client: BenchmarkClientOptions,
    /// TCP client flags.
    pub tcp: BenchmarkTcpOptions,
}

/// Topic options. They only take effect in a run that creates the topics: not with `reuse_streams`
/// on existing streams, and never for the consumer-only kinds, which read topics that an earlier
/// run created.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BenchmarkTopicOptions {
    /// `--durability`, the completion policy of sent messages.
    pub durability: BenchmarkDurability,
    /// `None`: the server default of the version under test.
    pub messages_required_to_save: Option<u32>,
    /// `--max-topic-size`.
    pub max_topic_size: BenchmarkMaxTopicSize,
    /// `--message-expiry`.
    pub message_expiry: BenchmarkMessageExpiry,
    /// Absent in reports written before the bench could create tiered and geo topics, which all
    /// ran on local topics.
    #[serde(default)]
    pub storage: BenchmarkTopicStorage,
}

/// Poll options of the consumers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BenchmarkConsumerOptions {
    /// A topic option, so it shares the conditions of [`BenchmarkTopicOptions`].
    pub consumer_offset_durability: BenchmarkDurability,
    /// `--max-wait`: the longest time a poll waits for `min_count` messages.
    pub max_wait_us: u64,
    /// `--min-count`: the messages that a poll waits for, up to `max_wait_us`.
    pub min_count: u32,
    /// `--max-bytes` as passed. `None`: the bench default, 1 MiB or one full batch reply,
    /// whichever is larger. The effective default depends on the message size, the batch
    /// size and the protocol header sizes, so it would never match the `legacy` value of
    /// older reports and would split their history.
    pub max_bytes: Option<u32>,
}

/// Client flags of all transports.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BenchmarkClientOptions {
    /// `--warmup-time`: the time that the actors run before they record.
    pub warmup_time_us: u64,
    /// `--high-level-api`: the actors use the high-level producer and consumer of the SDK.
    pub high_level_api: bool,
    /// `--reuse-streams`: the run keeps the existing bench streams in place of recreating them.
    pub reuse_streams: bool,
}

/// TCP client flags. All are `false` for the other transports, which have no such flags.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BenchmarkTcpOptions {
    /// `--nodelay`: Nagle's algorithm is off.
    pub nodelay: bool,
    /// `--tls`: the connection is encrypted.
    pub tls: bool,
    /// `--ipc` as passed, so the bench asked for the shared memory link. Absent in reports written
    /// before the bench had the flag, which all ran over TCP.
    #[serde(default)]
    pub ipc: bool,
}

/// Completion policy of messages or consumer offsets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkDurability {
    /// Complete at the quorum commit, without a stable-storage barrier.
    Replicated,
    /// Complete at the quorum commit backed by recoverable copies on stable storage.
    Persisted,
}

/// Where the topic keeps its messages.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkTopicStorage {
    /// On the disks of its replicas only.
    #[default]
    Local,
    /// Sealed segments move to the object store.
    Tiered,
    /// A geo topic: each send goes to the object store before it commits.
    Geo,
}

/// Size limit of a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkMaxTopicSize {
    /// The server default of the version under test.
    ServerDefault,
    /// No limit.
    Unlimited,
    /// A limit in bytes.
    Bytes(u64),
}

/// Message expiry of a topic.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BenchmarkMessageExpiry {
    /// The server default of the version under test.
    ServerDefault,
    /// Messages never expire.
    NeverExpire,
    /// Messages expire after this many microseconds.
    AfterUs(u64),
}

impl BenchmarkOptions {
    /// The options for a report written before the bench recorded them: the bench defaults from the
    /// day the options arrived. Frozen on purpose, so a later change to a bench default doesn't
    /// move old runs to another workload.
    #[must_use]
    pub const fn legacy(kind: BenchmarkKind) -> Self {
        let consumer = match kind {
            BenchmarkKind::PinnedProducer | BenchmarkKind::BalancedProducer => None,
            BenchmarkKind::PinnedConsumer
            | BenchmarkKind::PinnedProducerAndConsumer
            | BenchmarkKind::BalancedConsumerGroup
            | BenchmarkKind::BalancedProducerAndConsumerGroup
            | BenchmarkKind::EndToEndProducingConsumer
            | BenchmarkKind::EndToEndProducingConsumerGroup => Some(BenchmarkConsumerOptions {
                consumer_offset_durability: BenchmarkDurability::Replicated,
                max_wait_us: LEGACY_MAX_WAIT_US,
                min_count: LEGACY_MIN_COUNT,
                max_bytes: None,
            }),
        };
        Self {
            topic: BenchmarkTopicOptions {
                durability: BenchmarkDurability::Replicated,
                messages_required_to_save: None,
                max_topic_size: BenchmarkMaxTopicSize::Unlimited,
                message_expiry: BenchmarkMessageExpiry::NeverExpire,
                storage: BenchmarkTopicStorage::Local,
            },
            consumer,
            client: BenchmarkClientOptions {
                warmup_time_us: 0,
                high_level_api: false,
                reuse_streams: false,
            },
            tcp: BenchmarkTcpOptions {
                nodelay: false,
                tls: false,
                ipc: false,
            },
        }
    }
}
