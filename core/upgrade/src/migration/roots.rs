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

//! The logical root of the application state a cluster serves: its catalog,
//! every partition's retained messages in offset order and every stored
//! offset, as a client reads them back.
//!
//! Each side computes it from its own reads. It leaves out what differs
//! between two clusters by design: their identities, source user ids,
//! message checksums and batch boundaries. Two clusters that serve the same
//! state have the same root, and a change of one payload, header,
//! timestamp, offset, option or counter changes it.
//!
//! Empty partitions have no message offsets to hash. The final manifest
//! and the signed fence root bind their exclusive ends separately.

use crate::ids::{Digest, MessageOffset};
use crate::migration::canonical::Encoder;
use crate::migration::records::{
    Catalog, ChunkMessage, ConsumerOffset, GroupOffset, OffsetInterval, OptionEntry, PartitionKey,
    RecordError, RetainedRange,
};

const ROOT_DOMAIN: &[u8] = b"iggy.migration.root.v1";
const CATALOG_TAG: u8 = 1;
const PARTITION_TAG: u8 = 2;
const MESSAGE_TAG: u8 = 3;
const PARTITION_END_TAG: u8 = 4;

/// Why a sequence of reads does not make a root.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RootError {
    /// The catalog itself is refused.
    #[error("the catalog is refused: {0}")]
    Catalog(#[from] RecordError),
    /// A read arrived out of the order the root takes them in.
    #[error("{read} arrived out of order")]
    OutOfOrder {
        /// The read.
        read: &'static str,
    },
    /// A partition the catalog does not list next.
    #[error("{key} is not the next partition of the catalog")]
    UnexpectedPartition {
        /// The partition.
        key: PartitionKey,
    },
    /// A message at or below the one read before it.
    #[error("{key} returned offset {offset} after offset {previous}")]
    OffsetNotAscending {
        /// The partition.
        key: PartitionKey,
        /// The offset read.
        offset: u64,
        /// The offset read before.
        previous: u64,
    },
    /// Messages that leave an offset out between the first and the last.
    #[error("{key} skips offset {expected}")]
    SkippedOffset {
        /// The partition.
        key: PartitionKey,
        /// The offset that is missing.
        expected: u64,
    },
    /// The reads ended before every partition of the catalog.
    #[error("the reads ended before {key}")]
    Incomplete {
        /// The first partition not read.
        key: PartitionKey,
    },
}

/// Builds a root from reads in catalog order: the catalog, then for each
/// partition its messages in offset order and its offsets.
#[derive(Debug)]
pub struct RootBuilder {
    hasher: blake3::Hasher,
    partitions: std::vec::IntoIter<PartitionKey>,
    open: Option<OpenPartition>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct OpenPartition {
    key: PartitionKey,
    first: Option<MessageOffset>,
    last: Option<MessageOffset>,
    count: u64,
    messages: Digest,
}

impl OpenPartition {
    pub(super) const fn new(key: PartitionKey) -> Self {
        Self {
            key,
            first: None,
            last: None,
            count: 0,
            messages: Digest([0; 32]),
        }
    }

    pub(super) fn message(&mut self, message: &ChunkMessage) -> Result<(), RootError> {
        if let Some(previous) = self.last {
            if message.offset <= previous {
                return Err(RootError::OffsetNotAscending {
                    key: self.key,
                    offset: message.offset.0,
                    previous: previous.0,
                });
            }
            if message.offset.0 != previous.0.saturating_add(1) {
                return Err(RootError::SkippedOffset {
                    key: self.key,
                    expected: previous.0.saturating_add(1),
                });
            }
        }
        let _: &mut MessageOffset = self.first.get_or_insert(message.offset);
        self.last = Some(message.offset);
        self.count = self.count.saturating_add(1);
        self.messages = extend_root(self.messages, message);
        Ok(())
    }
}

impl RootBuilder {
    /// A builder over `catalog`, which it hashes first.
    ///
    /// # Errors
    /// [`RootError::Catalog`] for a catalog that [`Catalog::validate`]
    /// refuses.
    pub fn new(catalog: &Catalog) -> Result<Self, RootError> {
        catalog.validate()?;
        let mut hasher = blake3::Hasher::new();
        let _: &mut blake3::Hasher = hasher.update(&(ROOT_DOMAIN.len() as u64).to_le_bytes());
        let _: &mut blake3::Hasher = hasher.update(ROOT_DOMAIN);
        let mut encoder = Encoder::new();
        encoder.u8(CATALOG_TAG);
        encode_catalog(&mut encoder, catalog);
        let _: &mut blake3::Hasher = hasher.update(&encoder.into_bytes());
        Ok(Self {
            hasher,
            partitions: catalog.partitions().collect::<Vec<_>>().into_iter(),
            open: None,
        })
    }

    /// Start the reads of `key`, the next partition of the catalog.
    ///
    /// # Errors
    /// [`RootError::OutOfOrder`] while another partition is open and
    /// [`RootError::UnexpectedPartition`] for any partition but the next.
    pub fn begin_partition(&mut self, key: PartitionKey) -> Result<(), RootError> {
        if self.open.is_some() {
            return Err(RootError::OutOfOrder { read: "partition" });
        }
        if self.partitions.next() != Some(key) {
            return Err(RootError::UnexpectedPartition { key });
        }
        let mut encoder = Encoder::new();
        encoder.u8(PARTITION_TAG);
        encode_key(&mut encoder, key);
        self.update(encoder);
        self.open = Some(OpenPartition::new(key));
        Ok(())
    }

    /// Add the next message of the open partition.
    ///
    /// # Errors
    /// [`RootError::OutOfOrder`] without an open partition,
    /// [`RootError::OffsetNotAscending`] and [`RootError::SkippedOffset`].
    pub fn message(&mut self, message: &ChunkMessage) -> Result<(), RootError> {
        let Some(open) = self.open.as_mut() else {
            return Err(RootError::OutOfOrder { read: "message" });
        };
        open.message(message)
    }

    pub(super) fn read_partition(&mut self, partition: OpenPartition) -> Result<(), RootError> {
        self.begin_partition(partition.key)?;
        self.open = Some(partition);
        Ok(())
    }

    pub(super) fn copied_partition(
        &mut self,
        key: PartitionKey,
        retained: RetainedRange,
        messages: Digest,
    ) -> Result<(), RootError> {
        self.begin_partition(key)?;
        if let Some(open) = self.open.as_mut()
            && let RetainedRange::Messages(interval) = retained
        {
            open.first = Some(interval.first);
            open.last = Some(interval.last);
            open.count = retained.messages();
            open.messages = messages;
        }
        Ok(())
    }

    /// End the open partition with its offset tables, and return the range
    /// its messages covered.
    ///
    /// # Errors
    /// [`RootError::OutOfOrder`] without an open partition or with tables
    /// that do not ascend strictly.
    pub fn end_partition(
        &mut self,
        consumers: &[ConsumerOffset],
        groups: &[GroupOffset],
        external_groups: &[GroupOffset],
    ) -> Result<RetainedRange, RootError> {
        let Some(open) = self.open.take() else {
            return Err(RootError::OutOfOrder { read: "offsets" });
        };
        let ascending = consumers
            .windows(2)
            .all(|pair| pair[0].consumer < pair[1].consumer)
            && [groups, external_groups]
                .iter()
                .all(|table| table.windows(2).all(|pair| pair[0].group < pair[1].group));
        if !ascending {
            return Err(RootError::OutOfOrder { read: "offsets" });
        }
        let retained = match (open.first, open.last) {
            (Some(first), Some(last)) => RetainedRange::Messages(OffsetInterval { first, last }),
            _ => RetainedRange::NeverWritten,
        };
        let mut encoder = Encoder::new();
        encoder.u8(PARTITION_END_TAG);
        encoder.digest(&open.messages);
        encoder.u64(open.count);
        encoder.u64(open.first.map_or(0, |offset| offset.0));
        encoder.u64(open.last.map_or(0, |offset| offset.0));
        encoder.count(consumers.len());
        for entry in consumers {
            encoder.u32(entry.consumer.0);
            encoder.u64(entry.offset.0);
        }
        for table in [groups, external_groups] {
            encoder.count(table.len());
            for entry in table {
                encoder.u32(entry.group.0);
                encoder.u64(entry.offset.0);
            }
        }
        self.update(encoder);
        Ok(retained)
    }

    /// The root, once every partition of the catalog was read.
    ///
    /// # Errors
    /// [`RootError::OutOfOrder`] with a partition still open and
    /// [`RootError::Incomplete`] with one not read.
    pub fn finish(mut self) -> Result<Digest, RootError> {
        if self.open.is_some() {
            return Err(RootError::OutOfOrder { read: "finish" });
        }
        if let Some(key) = self.partitions.next() {
            return Err(RootError::Incomplete { key });
        }
        Ok(Digest(*self.hasher.finalize().as_bytes()))
    }

    fn update(&mut self, encoder: Encoder) {
        let _: &mut blake3::Hasher = self.hasher.update(&encoder.into_bytes());
    }
}

// The prefix can be checkpointed at any page boundary and resumed after a restart.
pub(super) fn extend_root(previous: Digest, message: &ChunkMessage) -> Digest {
    let mut hasher = blake3::Hasher::new();
    let _input = hasher.update(&[MESSAGE_TAG]).update(&previous.0);
    message.hash_into(&mut hasher);
    Digest(*hasher.finalize().as_bytes())
}

/// The catalog as a client of the target reads it: users by their target
/// id, never by the id they had on the source.
fn encode_catalog(encoder: &mut Encoder, catalog: &Catalog) {
    encoder.count(catalog.streams.len());
    for stream in &catalog.streams {
        encoder.u32(stream.id.0);
        encoder.name(&stream.name);
        encoder.u64(stream.created_at_us);
        encode_options(encoder, &stream.options);
        encoder.count(stream.topics.len());
        for topic in &stream.topics {
            encoder.u32(topic.id.0);
            encoder.name(&topic.name);
            encoder.u64(topic.created_at_us);
            encode_options(encoder, &topic.options);
            encoder.u32(topic.partitions_count);
            encoder.count(topic.consumer_groups.len());
            for group in &topic.consumer_groups {
                encoder.u32(group.id.0);
                encoder.name(&group.name);
            }
            encoder.u64(topic.next_consumer_group_id);
        }
    }
    encoder.count(catalog.users.len());
    for user in &catalog.users {
        encoder.u32(user.target_id.0);
        encoder.name(&user.username);
        encoder.bool(user.active);
        encoder.option(user.permissions.as_ref(), |encoder, permissions| {
            encoder.blob(permissions);
        });
    }
}

fn encode_options(encoder: &mut Encoder, options: &[OptionEntry]) {
    encoder.count(options.len());
    for option in options {
        encoder.u8(option.key.kind);
        encoder.blob(&option.key.bytes);
        encoder.u8(option.value.kind);
        encoder.blob(&option.value.bytes);
        encoder.bool(option.explicit);
    }
}

fn encode_key(encoder: &mut Encoder, key: PartitionKey) {
    encoder.u32(key.stream.0);
    encoder.u32(key.topic.0);
    encoder.u32(key.partition.0);
}

#[cfg(test)]
mod tests;
