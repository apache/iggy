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

//! Server-only building blocks shared by the Iggy server crates. Not part of
//! the public SDK.
//!
//! - The shard runtime: [`create_shard_executor`], [`yield_to_reactor`] and
//!   the [`fatal`] stop.
//! - Aligned IO buffers: [`iobuf`], the [`MemoryPool`] and [`PooledBuffer`].
//! - Consensus frames: [`Message`] and the [`MessageBag`] of a received frame.
//! - Message batches: [`send_messages`].
//! - Storage: [`SegmentStorage`], [`DiskUsage`], write-back hints and
//!   [`fs_utils`].
//! - Logging and telemetry: [`log`].
//! - Placement of partitions on shards: [`sharding`].

#![expect(
    clippy::future_not_send,
    reason = "every future here runs on the compio shard thread that created it, and its \
              `Rc` and `RefCell` state never crosses threads"
)]

pub mod bootstrap;
mod buffer;
mod certificates;
mod consensus_message;
pub mod crypto;
pub mod diagnostics;
pub mod disk_io;
mod disk_usage;
pub mod executor;
pub mod fatal;
pub mod fs_utils;
pub mod iobuf;
pub mod log;
mod memory_pool;
pub mod poll;
mod reactor_yield;
pub mod replica_endpoint;
mod segment_storage;
pub mod send_messages;
pub mod sharding;
mod storage;
#[cfg(feature = "tracing-capture")]
pub mod tracing_capture;
mod write_back;

pub use bootstrap::create_directories;
pub use buffer::PooledBuffer;
pub use certificates::generate_self_signed_certificate;
pub use consensus_message::{
    ConsensusMessage, FragmentedBacking, MESSAGE_ALIGN, Message, MessageBacking, MessageBag,
    MutableBacking, RequestBacking, RequestBackingKind, ResponseBacking, ResponseBackingKind,
    ResponseFragments,
};
pub use disk_usage::{DISK_USAGE, DiskCharge, DiskUsage, unreserved_bytes};
pub use executor::create_shard_executor;
use iggy_common::TopicRuntimeOptions;
pub use memory_pool::{MEMORY_POOL, MemoryPool, MemoryPoolSettings, memory_pool};
pub use reactor_yield::yield_to_reactor;
pub use segment_storage::{IndexReader, MessagesReader, SegmentStorage};
pub use storage::Storage;
pub use write_back::{WRITE_BACK_BYTES_MAX, drop_cached, read_ahead, start_write_back};

/// Topic options and the partition's origin in committed server metadata.
#[derive(Debug, Clone, Copy, Default)]
pub struct PartitionRuntimeOptions {
    /// Effective options supplied by the topic.
    pub topic: TopicRuntimeOptions,
    /// Imported batches can precede local sends even after the import opens.
    pub migration_import: bool,
}

impl From<TopicRuntimeOptions> for PartitionRuntimeOptions {
    fn from(topic: TopicRuntimeOptions) -> Self {
        Self {
            topic,
            migration_import: false,
        }
    }
}
