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

//! The versioned records of one transfer: the manifest with the frozen
//! catalog, the message chunks of each partition, the offsets of each
//! partition and the final manifest.
//!
//! Every record has one canonical encoding: a frame of its kind, its schema
//! version and its body length, then the body with explicit lengths and
//! counts. Decoding checks every bound before it allocates, refuses an
//! unknown schema, kind or feature, and recomputes every digest the record
//! states.

use crate::ids::{ClusterLifetime, Digest, MessageOffset, PlanGeneration};
use crate::migration::canonical::{Decoder, Encoder};
use crate::migration::roots::message_hasher;
use bytes::Bytes;
pub use iggy::prelude::MigrationId;
use iggy::prelude::{MigrationDigest, MigrationOpening};
use iggy_binary_protocol::namespace::{
    MAX_PARTITIONS, MAX_STREAMS, MAX_TOPICS, partition_namespace,
};
use iggy_binary_protocol::requests::cluster::import_partition::MAX_IMPORT_OFFSETS;
use std::collections::BTreeSet;
use std::fmt;

/// The schema this build writes and the only one it reads.
pub const SCHEMA_VERSION: SchemaVersion = SchemaVersion(1);
/// The longest stream, topic, group or user name.
pub const MAX_NAME_BYTES: usize = 255;
/// The most option entries of one stream or topic.
pub const MAX_OPTION_ENTRIES: usize = 256;
/// The longest option key or value.
pub const MAX_OPTION_BYTES: usize = 255;
/// The most streams of one catalog.
pub const MAX_CATALOG_STREAMS: usize = 65_536;
/// The most partitions of one catalog, over every topic.
pub const MAX_CATALOG_PARTITIONS: usize = 1 << 20;
/// The most consumer groups of one topic.
pub const MAX_TOPIC_CONSUMER_GROUPS: usize = 65_536;
/// The most users of one catalog.
pub const MAX_CATALOG_USERS: usize = 65_536;
/// The longest encoded permissions of one user.
pub const MAX_PERMISSIONS_BYTES: usize = 1 << 20;
/// The most messages of one chunk.
pub const MAX_CHUNK_MESSAGES: usize = 65_536;
// These bounds are fixed by transfer schema 1. A later SDK limit cannot change a record already on disk.
/// The longest payload of one message.
pub const MAX_PAYLOAD_BYTES: usize = 64_000_000;
/// The longest user headers of one message.
pub const MAX_USER_HEADERS_BYTES: usize = 100_000;
/// The most stored offsets of one partition, per consumer kind.
pub const MAX_OFFSET_ENTRIES: usize = MAX_IMPORT_OFFSETS;
/// The longest encoded record.
pub const MAX_RECORD_BYTES: usize = 256 * 1024 * 1024;
/// The highest consumer group counter a client can still address: group ids
/// are `u32` on the wire and in the offset key.
pub const MAX_GROUP_COUNTER: u64 = u32::MAX as u64 + 1;

const MANIFEST_DOMAIN: &[u8] = b"iggy.migration.manifest.v1";
const CHUNK_DOMAIN: &[u8] = b"iggy.migration.chunk.v1";
const CONTENT_DOMAIN: &[u8] = b"iggy.migration.content.v1";
const GENESIS_DOMAIN: &[u8] = b"iggy.migration.genesis.v1";
const OFFSETS_DOMAIN: &[u8] = b"iggy.migration.offsets.v1";
const FINAL_DOMAIN: &[u8] = b"iggy.migration.final.v1";
const OPTION_ENTRY_MIN_SIZE: usize = 2 * (1 + 4) + 1;
const MESSAGE_MIN_SIZE: usize = 8 + 16 + 8 + 8 + 4 + 4;
const FRAME_PREFIX_BYTES: usize = 1 + 2 + 4;
const CHUNK_PREFIX_BYTES: usize = FRAME_PREFIX_BYTES + 32 + 12 + 8 + 8 + 8 + 32 + 32 + 4;
const OFFSET_ENTRY_SIZE: usize = 4 + 8;
const FINAL_PARTITION_MIN_SIZE: usize = 12 + 1 + 8 + 32 + 32;

/// A version of the transfer encoding.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SchemaVersion(pub u16);

/// A stream id, kept across the transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct StreamId(pub u32);

/// A topic id within its stream, kept across the transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TopicId(pub u32);

/// A partition id within its topic, kept across the transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionId(pub u32);

/// A consumer group id within its topic, kept across the transfer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConsumerGroupId(pub u32);

/// A user id of one cluster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct UserId(pub u32);

/// The id of a consumer that stores offsets on its own.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConsumerId(pub u32);

/// The optional parts of the application state a transfer carries. A reader
/// refuses a set with a bit it does not know.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FeatureSet(u64);

impl FeatureSet {
    /// Consumer groups with their exact ids and counters.
    pub const CONSUMER_GROUPS: Self = Self(1);
    /// Stored offsets of consumers and groups.
    pub const CONSUMER_OFFSETS: Self = Self(1 << 1);
    /// Users and their permissions under a mapping.
    pub const USERS: Self = Self(1 << 2);
    /// Partitions whose oldest messages were deleted.
    pub const TRIMMED_HISTORY: Self = Self(1 << 3);
    /// Every feature of the first online profile.
    pub const FIRST_PROFILE: Self = Self(
        Self::CONSUMER_GROUPS.0
            | Self::CONSUMER_OFFSETS.0
            | Self::USERS.0
            | Self::TRIMMED_HISTORY.0,
    );

    /// The set of `bits`, refused when a bit is unknown.
    ///
    /// # Errors
    /// [`RecordError::UnknownFeatures`] with the unknown bits.
    pub const fn from_bits(bits: u64) -> Result<Self, RecordError> {
        let unknown = bits & !Self::FIRST_PROFILE.0;
        if unknown == 0 {
            Ok(Self(bits))
        } else {
            Err(RecordError::UnknownFeatures { bits: unknown })
        }
    }

    /// The bits of the set.
    #[must_use]
    pub const fn bits(self) -> u64 {
        self.0
    }

    /// Whether every feature of `other` is in this set.
    #[must_use]
    pub const fn contains(self, other: Self) -> bool {
        self.0 & other.0 == other.0
    }
}

/// The identity a record binds: both clusters, the migration, its
/// generation, the schema and the features.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TransferIdentity {
    /// The cluster the state leaves.
    pub source_cluster: ClusterLifetime,
    /// The cluster the state enters.
    pub target_cluster: ClusterLifetime,
    /// The migration.
    pub migration: MigrationId,
    /// The attempt of the migration.
    pub generation: PlanGeneration,
    /// The encoding of every record of the transfer.
    pub schema: SchemaVersion,
    /// The parts of the state the transfer carries.
    pub features: FeatureSet,
}

/// One partition of the catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct PartitionKey {
    /// The stream of the partition.
    pub stream: StreamId,
    /// The topic of the partition.
    pub topic: TopicId,
    /// The partition within its topic.
    pub partition: PartitionId,
}

/// The kind and bytes of an option key or value.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeaderBytes {
    /// The header kind code.
    pub kind: u8,
    /// The encoded value, 1 to [`MAX_OPTION_BYTES`] bytes.
    pub bytes: Vec<u8>,
}

/// One stored option of a stream or topic, exactly as the source resolved
/// it at admission.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OptionEntry {
    /// The option key.
    pub key: HeaderBytes,
    /// The resolved value.
    pub value: HeaderBytes,
    /// Whether the client sent the key, or admission derived it.
    pub explicit: bool,
}

/// A stream with its topics.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct StreamEntry {
    /// The stream id.
    pub id: StreamId,
    /// The stream name.
    pub name: String,
    /// When the source created the stream, in microseconds.
    pub created_at_us: u64,
    /// The stored options, ascending by key.
    pub options: Vec<OptionEntry>,
    /// The topics, ascending by id.
    pub topics: Vec<TopicEntry>,
}

/// A topic with its partition count and consumer groups.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct TopicEntry {
    /// The topic id within its stream.
    pub id: TopicId,
    /// The topic name.
    pub name: String,
    /// When the source created the topic, in microseconds.
    pub created_at_us: u64,
    /// The stored options, ascending by key.
    pub options: Vec<OptionEntry>,
    /// The partitions, numbered from zero.
    pub partitions_count: u32,
    /// The live consumer groups, ascending by id.
    pub consumer_groups: Vec<ConsumerGroupEntry>,
    /// The id the next consumer group create takes, above every live id
    /// even after the highest group was deleted.
    pub next_consumer_group_id: u64,
}

/// A live consumer group.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ConsumerGroupEntry {
    /// The group id within its topic.
    pub id: ConsumerGroupId,
    /// The group name.
    pub name: String,
}

/// A user under the mapping of the transfer. Credentials are provisioned
/// on the target separately and never travel.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct UserEntry {
    /// The id on the source.
    pub source_id: UserId,
    /// The id on the target, never the bootstrap root slot.
    pub target_id: UserId,
    /// The username.
    pub username: String,
    /// Whether the user may log in.
    pub active: bool,
    /// The encoded permissions, `None` for a user with none.
    pub permissions: Option<Vec<u8>>,
}

/// The frozen catalog.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct Catalog {
    /// The streams, ascending by id.
    pub streams: Vec<StreamEntry>,
    /// The users, ascending by target id.
    pub users: Vec<UserEntry>,
}

/// The messages a partition held when the manifest was taken.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum RetainedRange {
    /// No message was ever written.
    NeverWritten,
    /// Messages were written and every one was deleted. The next append
    /// takes `next_offset`.
    Emptied {
        /// The offset the next append takes.
        next_offset: MessageOffset,
    },
    /// The messages from `first` to `last`, both included.
    Messages(OffsetInterval),
}

/// Offsets from `first` to `last`, both included.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct OffsetInterval {
    /// The first offset.
    pub first: MessageOffset,
    /// The last offset, never below `first`.
    pub last: MessageOffset,
}

/// What the manifest states about one partition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PartitionDescriptor {
    /// The partition.
    pub key: PartitionKey,
    /// Its retained messages.
    pub retained: RetainedRange,
    /// Inclusive source deletion watermark, or zero without a committed deletion.
    pub deleted_up_to_offset: u64,
}

/// The counts the manifest states.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct ManifestTotals {
    /// Streams of the catalog.
    pub streams: u64,
    /// Topics of the catalog.
    pub topics: u64,
    /// Partitions of the catalog.
    pub partitions: u64,
    /// Live consumer groups of the catalog.
    pub consumer_groups: u64,
    /// Users of the catalog.
    pub users: u64,
    /// Retained messages when the manifest was taken.
    pub messages: u64,
}

/// The first record of a transfer: who, what and where every partition
/// stood. Its digest covers every other field in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    /// The identity of the transfer.
    pub identity: TransferIdentity,
    /// The frozen catalog.
    pub catalog: Catalog,
    /// One descriptor per partition of the catalog, in catalog order.
    pub partitions: Vec<PartitionDescriptor>,
    /// The counts.
    pub totals: ManifestTotals,
    /// The digest over every field above.
    pub digest: Digest,
}

/// One message of a chunk, as the source stored it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct ChunkMessage {
    /// The offset in its partition.
    pub offset: MessageOffset,
    /// The id the producer set.
    pub id: u128,
    /// When the source appended it, in microseconds.
    pub timestamp: u64,
    /// When the producer created it, in microseconds.
    pub origin_timestamp: u64,
    /// The encoded user headers, empty for none.
    pub user_headers: Bytes,
    /// The payload.
    pub payload: Bytes,
}

/// Contiguous messages of one partition, chained to the chunk before.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageChunk {
    /// The manifest the chunk belongs to.
    pub manifest: Digest,
    /// The partition.
    pub key: PartitionKey,
    /// The offsets of the messages.
    pub interval: OffsetInterval,
    /// The position of the chunk in its partition, from zero.
    pub ordinal: u64,
    /// The digest of the chunk before, or the genesis of the partition.
    pub previous: Digest,
    /// The digest of the messages.
    pub content: Digest,
    /// The messages, one per offset of `interval`.
    pub messages: Vec<ChunkMessage>,
}

/// A stored offset of a consumer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ConsumerOffset {
    /// The consumer.
    pub consumer: ConsumerId,
    /// The stored offset.
    pub offset: MessageOffset,
}

/// A stored offset of a consumer group.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct GroupOffset {
    /// The group.
    pub group: ConsumerGroupId,
    /// The stored offset.
    pub offset: MessageOffset,
}

/// Every stored offset of one partition. A record with empty tables is the
/// evidence that the partition stores none. A missing record proves nothing.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OffsetsRecord {
    /// The manifest the record belongs to.
    pub manifest: Digest,
    /// The partition.
    pub key: PartitionKey,
    /// The offsets of single consumers, ascending by consumer.
    pub consumers: Vec<ConsumerOffset>,
    /// The offsets of consumer groups, ascending by group.
    pub groups: Vec<GroupOffset>,
    /// The offsets of external groups, ascending by group.
    pub external_groups: Vec<GroupOffset>,
}

/// Where one partition ended at the seal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FinalPartition {
    /// The partition.
    pub key: PartitionKey,
    /// Its retained messages at the seal.
    pub retained: RetainedRange,
    /// How many chunks carried them.
    pub chunks: u64,
    /// The digest of the last chunk, or the genesis without one.
    pub last_chunk: Digest,
    /// The digest of its offsets record.
    pub offsets: Digest,
}

/// The counts the final manifest states.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub struct FinalTotals {
    /// Retained messages at the seal.
    pub messages: u64,
    /// Bytes of their payloads.
    pub payload_bytes: u64,
    /// Chunks over every partition.
    pub chunks: u64,
}

/// The last record of a transfer: where every partition ended and the
/// logical root of the source. It never covers its own proof.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FinalManifest {
    /// The manifest the transfer started with.
    pub manifest: Digest,
    /// One entry per partition, in manifest order.
    pub partitions: Vec<FinalPartition>,
    /// The counts.
    pub totals: FinalTotals,
    /// The logical root the source read back at the seal.
    pub root: Digest,
    /// The digest over every field above.
    pub digest: Digest,
}

/// The kind of a record frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, strum::Display)]
#[strum(serialize_all = "snake_case")]
pub enum RecordKind {
    /// A [`Manifest`].
    Manifest,
    /// A [`MessageChunk`].
    Chunk,
    /// An [`OffsetsRecord`].
    Offsets,
    /// A [`FinalManifest`].
    FinalManifest,
}

/// What a chunk did to its partition's chain.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ChunkVerdict {
    /// The chunk continued the chain.
    Appended,
    /// The chain held the same chunk already.
    Duplicate,
}

/// Why a record or a sequence of records is refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum RecordError {
    /// The record ends before a field.
    #[error("the record needs {needed} more bytes and holds {remaining}")]
    Truncated {
        /// The bytes the field needs.
        needed: usize,
        /// The bytes left.
        remaining: usize,
    },
    /// Bytes follow the record.
    #[error("{remaining} bytes follow the record")]
    TrailingBytes {
        /// The bytes left.
        remaining: usize,
    },
    /// The record is longer than any record.
    #[error("the record holds {length} bytes, above the limit of {MAX_RECORD_BYTES}")]
    RecordTooLong {
        /// The length of the record.
        length: usize,
    },
    /// A schema this build does not read.
    #[error("schema version {found} is unknown")]
    UnknownSchema {
        /// The version the record states.
        found: u16,
    },
    /// A record kind this build does not know.
    #[error("record kind {found} is unknown")]
    UnknownRecordKind {
        /// The kind code.
        found: u8,
    },
    /// A record of another kind than the one asked for.
    #[error("expected a {expected} record, found a {found} record")]
    UnexpectedRecordKind {
        /// The kind asked for.
        expected: RecordKind,
        /// The kind found.
        found: RecordKind,
    },
    /// A feature bit this build does not know.
    #[error("feature bits {bits:#x} are unknown")]
    UnknownFeatures {
        /// The unknown bits.
        bits: u64,
    },
    /// A collection larger than its cap.
    #[error("{field} holds {count} entries, above the limit of {limit}")]
    TooMany {
        /// The collection.
        field: &'static str,
        /// The count stated.
        count: u64,
        /// The cap.
        limit: u64,
    },
    /// A value longer than its cap.
    #[error("{field} is {length} bytes long, above the limit of {limit}")]
    TooLong {
        /// The value.
        field: &'static str,
        /// The length stated.
        length: u64,
        /// The cap.
        limit: u64,
    },
    /// A value that must not be empty.
    #[error("{field} is empty")]
    Empty {
        /// The value.
        field: &'static str,
    },
    /// A name that is not UTF-8.
    #[error("{field} is not UTF-8")]
    InvalidUtf8 {
        /// The value.
        field: &'static str,
    },
    /// A tag byte with no meaning.
    #[error("{field} carries the unknown tag {tag}")]
    InvalidTag {
        /// The value.
        field: &'static str,
        /// The tag.
        tag: u8,
    },
    /// An id at or above what the cluster can address.
    #[error("{field} {id} is at or above the limit of {limit}")]
    IdOutOfRange {
        /// The id kind.
        field: &'static str,
        /// The id.
        id: u64,
        /// The first id out of range.
        limit: u64,
    },
    /// Entries out of their ascending order, or repeated.
    #[error("{field} is not strictly ascending")]
    OutOfOrder {
        /// The collection.
        field: &'static str,
    },
    /// Two entries of one scope with one name.
    #[error("{field} name {name} is repeated")]
    DuplicateName {
        /// The collection.
        field: &'static str,
        /// The name.
        name: String,
    },
    /// A user mapped onto the bootstrap root slot.
    #[error("user {username} is mapped onto the bootstrap root slot")]
    RootSlot {
        /// The username.
        username: String,
    },
    /// A consumer group counter at or below a live group, or above what a
    /// client can address.
    #[error("topic {topic} counts consumer groups from {counter}, which does not fit its groups")]
    GroupCounter {
        /// The topic.
        topic: u32,
        /// The counter.
        counter: u64,
    },
    /// An offset sum past `u64::MAX`.
    #[error("offsets overflow past {offset}")]
    OffsetOverflow {
        /// The offset that would overflow.
        offset: u64,
    },
    /// An interval whose last offset is below its first.
    #[error("interval from {first} to {last} is reversed")]
    ReversedInterval {
        /// The first offset.
        first: u64,
        /// The last offset.
        last: u64,
    },
    /// A digest stated that does not match its content.
    #[error("the {record} digest does not match its content")]
    DigestMismatch {
        /// The digest.
        record: &'static str,
    },
    /// A record of another transfer.
    #[error("the record belongs to another manifest")]
    ForeignManifest,
    /// A partition the manifest does not list, or one listed twice.
    #[error("{key} is not a partition the manifest lists once")]
    UnknownPartition {
        /// The partition.
        key: PartitionKey,
    },
    /// Descriptors that do not cover the catalog in order.
    #[error("the descriptors do not cover the catalog partitions in order")]
    DescriptorCoverage,
    /// An imported range that overlaps the source's committed deletions.
    #[error("the retained range of {key} includes deleted offsets")]
    DeletedPrefix {
        /// The partition.
        key: PartitionKey,
    },
    /// Totals that do not match the entries.
    #[error("the {record} totals do not match its entries")]
    TotalsMismatch {
        /// The record.
        record: &'static str,
    },
    /// Messages of a chunk that do not fill its interval one offset each.
    #[error("{key} chunk {ordinal} does not hold one message per offset of its interval")]
    NonContiguous {
        /// The partition.
        key: PartitionKey,
        /// The chunk.
        ordinal: u64,
    },
    /// A chunk that starts inside offsets the chain holds.
    #[error("{key} chunk starts at {first}, inside the chain that ends below {expected}")]
    Overlap {
        /// The partition.
        key: PartitionKey,
        /// The first offset of the chunk.
        first: u64,
        /// The offset the chain takes next.
        expected: u64,
    },
    /// A chunk that starts above the offset the chain takes next.
    #[error("{key} chunk starts at {first}, above the offset {expected} the chain takes next")]
    Gap {
        /// The partition.
        key: PartitionKey,
        /// The first offset of the chunk.
        first: u64,
        /// The offset the chain takes next.
        expected: u64,
    },
    /// A chunk at an ordinal the chain holds with other content.
    #[error("{key} chunk {ordinal} differs from the chunk the chain holds there")]
    ConflictingDuplicate {
        /// The partition.
        key: PartitionKey,
        /// The ordinal.
        ordinal: u64,
    },
    /// A chunk past the ordinal the chain takes next.
    #[error("{key} chunk {ordinal} skips past ordinal {expected}")]
    OrdinalSkipped {
        /// The partition.
        key: PartitionKey,
        /// The ordinal of the chunk.
        ordinal: u64,
        /// The ordinal the chain takes next.
        expected: u64,
    },
    /// A chunk whose previous digest is not the chain's last.
    #[error("{key} chunk {ordinal} does not chain to the chunk before")]
    ChainBroken {
        /// The partition.
        key: PartitionKey,
        /// The ordinal.
        ordinal: u64,
    },
    /// A second offsets record of one partition with other content.
    #[error("{key} has two different offsets records")]
    ConflictingOffsets {
        /// The partition.
        key: PartitionKey,
    },
    /// A final state the transfer did not reach or that contradicts the
    /// manifest.
    #[error("{key} ends differently from what the transfer carried")]
    FinalMismatch {
        /// The partition.
        key: PartitionKey,
    },
}

impl SchemaVersion {
    fn check(self) -> Result<Self, RecordError> {
        if self == SCHEMA_VERSION {
            Ok(self)
        } else {
            Err(RecordError::UnknownSchema { found: self.0 })
        }
    }
}

impl RecordKind {
    const fn code(self) -> u8 {
        match self {
            Self::Manifest => 1,
            Self::Chunk => 2,
            Self::Offsets => 3,
            Self::FinalManifest => 4,
        }
    }

    const fn from_code(code: u8) -> Result<Self, RecordError> {
        match code {
            1 => Ok(Self::Manifest),
            2 => Ok(Self::Chunk),
            3 => Ok(Self::Offsets),
            4 => Ok(Self::FinalManifest),
            found => Err(RecordError::UnknownRecordKind { found }),
        }
    }
}

impl OffsetInterval {
    /// The interval from `first` to `last`.
    ///
    /// # Errors
    /// [`RecordError::ReversedInterval`] when `last` is below `first`.
    pub const fn new(first: MessageOffset, last: MessageOffset) -> Result<Self, RecordError> {
        if last.0 < first.0 {
            return Err(RecordError::ReversedInterval {
                first: first.0,
                last: last.0,
            });
        }
        Ok(Self { first, last })
    }

    /// How many offsets the interval holds.
    #[must_use]
    pub const fn len(self) -> u64 {
        if self.is_empty() {
            0
        } else {
            (self.last.0 - self.first.0).saturating_add(1)
        }
    }

    /// Whether the interval has reversed bounds.
    #[must_use]
    pub const fn is_empty(self) -> bool {
        self.last.0 < self.first.0
    }

    /// The offset after the last one.
    ///
    /// # Errors
    /// [`RecordError::ReversedInterval`] for reversed bounds or
    /// [`RecordError::OffsetOverflow`] when the last offset is `u64::MAX`.
    pub const fn next(self) -> Result<MessageOffset, RecordError> {
        if self.is_empty() {
            return Err(RecordError::ReversedInterval {
                first: self.first.0,
                last: self.last.0,
            });
        }
        match self.last.0.checked_add(1) {
            Some(next) => Ok(MessageOffset(next)),
            None => Err(RecordError::OffsetOverflow {
                offset: self.last.0,
            }),
        }
    }
}

impl RetainedRange {
    /// The offset the next append takes.
    ///
    /// # Errors
    /// [`RecordError::ReversedInterval`] for reversed bounds or
    /// [`RecordError::OffsetOverflow`] when the last offset is `u64::MAX`.
    pub const fn next_offset(self) -> Result<MessageOffset, RecordError> {
        match self {
            Self::NeverWritten => Ok(MessageOffset(0)),
            Self::Emptied { next_offset } => Ok(next_offset),
            Self::Messages(interval) => interval.next(),
        }
    }

    /// The first retained offset, `None` without one.
    #[must_use]
    pub const fn first(self) -> Option<MessageOffset> {
        match self {
            Self::NeverWritten | Self::Emptied { .. } => None,
            Self::Messages(interval) => Some(interval.first),
        }
    }

    /// How many messages the range holds.
    #[must_use]
    pub const fn messages(self) -> u64 {
        match self {
            Self::NeverWritten | Self::Emptied { .. } => 0,
            Self::Messages(interval) => interval.len(),
        }
    }

    /// The offset the first chunk of the partition starts at.
    ///
    /// # Errors
    /// As [`Self::next_offset`].
    pub const fn chain_start(self) -> Result<MessageOffset, RecordError> {
        match self {
            Self::Messages(interval) => Ok(interval.first),
            Self::NeverWritten | Self::Emptied { .. } => self.next_offset(),
        }
    }
}

impl Catalog {
    /// Every partition of the catalog, in catalog order.
    pub fn partitions(&self) -> impl Iterator<Item = PartitionKey> + '_ {
        self.streams.iter().flat_map(|stream| {
            stream.topics.iter().flat_map(move |topic| {
                (0..topic.partitions_count).map(move |partition| PartitionKey {
                    stream: stream.id,
                    topic: topic.id,
                    partition: PartitionId(partition),
                })
            })
        })
    }

    /// Check order, uniqueness, ranges and counters of every entry.
    ///
    /// # Errors
    /// The first violation found.
    pub fn validate(&self) -> Result<(), RecordError> {
        check_cap("streams", self.streams.len(), MAX_CATALOG_STREAMS)?;
        check_ascending("streams", self.streams.iter().map(|stream| stream.id))?;
        check_unique_names(
            "stream",
            self.streams.iter().map(|stream| stream.name.as_str()),
        )?;
        let mut partitions = 0usize;
        for stream in &self.streams {
            check_id("stream", u64::from(stream.id.0), MAX_STREAMS)?;
            check_name("stream", &stream.name)?;
            check_options(&stream.options)?;
            check_cap("topics", stream.topics.len(), MAX_TOPICS)?;
            check_ascending("topics", stream.topics.iter().map(|topic| topic.id))?;
            check_unique_names(
                "topic",
                stream.topics.iter().map(|topic| topic.name.as_str()),
            )?;
            for topic in &stream.topics {
                topic.validate()?;
                partitions = partitions.saturating_add(topic.partitions_count as usize);
            }
        }
        check_cap("partitions", partitions, MAX_CATALOG_PARTITIONS)?;
        check_cap("users", self.users.len(), MAX_CATALOG_USERS)?;
        check_ascending("users", self.users.iter().map(|user| user.target_id))?;
        check_unique_names("user", self.users.iter().map(|user| user.username.as_str()))?;
        let mut sources = BTreeSet::new();
        for user in &self.users {
            check_name("user", &user.username)?;
            if user.target_id.0 == 0 {
                return Err(RecordError::RootSlot {
                    username: user.username.clone(),
                });
            }
            if !sources.insert(user.source_id) {
                return Err(RecordError::OutOfOrder {
                    field: "user sources",
                });
            }
            if let Some(permissions) = &user.permissions {
                check_length("permissions", permissions.len(), MAX_PERMISSIONS_BYTES)?;
            }
        }
        Ok(())
    }

    fn totals(&self) -> ManifestTotals {
        let topics = self.streams.iter().flat_map(|stream| stream.topics.iter());
        ManifestTotals {
            streams: self.streams.len() as u64,
            topics: topics.clone().count() as u64,
            partitions: topics
                .clone()
                .map(|topic| u64::from(topic.partitions_count))
                .sum(),
            consumer_groups: topics.map(|topic| topic.consumer_groups.len() as u64).sum(),
            users: self.users.len() as u64,
            messages: 0,
        }
    }

    pub(super) fn encode_streams(&self, encoder: &mut Encoder) {
        encoder.count(self.streams.len());
        for stream in &self.streams {
            encoder.u32(stream.id.0);
            encoder.name(&stream.name);
            encoder.u64(stream.created_at_us);
            encode_options(encoder, &stream.options);
            encoder.count(stream.topics.len());
            for topic in &stream.topics {
                topic.encode(encoder);
            }
        }
    }

    fn encode(&self, encoder: &mut Encoder) {
        self.encode_streams(encoder);
        encoder.count(self.users.len());
        for user in &self.users {
            encoder.u32(user.source_id.0);
            encoder.u32(user.target_id.0);
            encoder.name(&user.username);
            encoder.bool(user.active);
            encoder.option(user.permissions.as_ref(), |encoder, permissions| {
                encoder.blob(permissions);
            });
        }
    }

    fn decode(decoder: &mut Decoder<'_>) -> Result<Self, RecordError> {
        let streams_count = decoder.count("streams", 4 + 2 + 8 + 4 + 4, MAX_CATALOG_STREAMS)?;
        let mut streams = Vec::with_capacity(streams_count);
        for _ in 0..streams_count {
            let id = StreamId(decoder.u32()?);
            let name = decoder.name("stream name", MAX_NAME_BYTES)?;
            let created_at_us = decoder.u64()?;
            let options = decode_options(decoder)?;
            let topics_count = decoder.count("topics", 4 + 2 + 8 + 4 + 4 + 4 + 8, MAX_TOPICS)?;
            let mut topics = Vec::with_capacity(topics_count);
            for _ in 0..topics_count {
                topics.push(TopicEntry::decode(decoder)?);
            }
            streams.push(StreamEntry {
                id,
                name,
                created_at_us,
                options,
                topics,
            });
        }
        let users_count = decoder.count("users", 4 + 4 + 2 + 1 + 1, MAX_CATALOG_USERS)?;
        let mut users = Vec::with_capacity(users_count);
        for _ in 0..users_count {
            let source_id = UserId(decoder.u32()?);
            let target_id = UserId(decoder.u32()?);
            let username = decoder.name("username", MAX_NAME_BYTES)?;
            let active = decoder.bool("user status")?;
            let permissions = decoder.option("permissions", |decoder| {
                decoder.blob("permissions", MAX_PERMISSIONS_BYTES)
            })?;
            users.push(UserEntry {
                source_id,
                target_id,
                username,
                active,
                permissions,
            });
        }
        Ok(Self { streams, users })
    }
}

impl TopicEntry {
    fn validate(&self) -> Result<(), RecordError> {
        check_id("topic", u64::from(self.id.0), MAX_TOPICS)?;
        check_name("topic", &self.name)?;
        check_options(&self.options)?;
        if self.partitions_count as usize > MAX_PARTITIONS {
            return Err(RecordError::TooMany {
                field: "partitions",
                count: u64::from(self.partitions_count),
                limit: MAX_PARTITIONS as u64,
            });
        }
        check_cap(
            "consumer groups",
            self.consumer_groups.len(),
            MAX_TOPIC_CONSUMER_GROUPS,
        )?;
        check_ascending(
            "consumer groups",
            self.consumer_groups.iter().map(|group| group.id),
        )?;
        check_unique_names(
            "consumer group",
            self.consumer_groups.iter().map(|group| group.name.as_str()),
        )?;
        for group in &self.consumer_groups {
            check_name("consumer group", &group.name)?;
        }
        let above_live = self
            .consumer_groups
            .last()
            .is_none_or(|group| self.next_consumer_group_id > u64::from(group.id.0));
        if !above_live || self.next_consumer_group_id > MAX_GROUP_COUNTER {
            return Err(RecordError::GroupCounter {
                topic: self.id.0,
                counter: self.next_consumer_group_id,
            });
        }
        Ok(())
    }

    fn encode(&self, encoder: &mut Encoder) {
        encoder.u32(self.id.0);
        encoder.name(&self.name);
        encoder.u64(self.created_at_us);
        encode_options(encoder, &self.options);
        encoder.u32(self.partitions_count);
        encoder.count(self.consumer_groups.len());
        for group in &self.consumer_groups {
            encoder.u32(group.id.0);
            encoder.name(&group.name);
        }
        encoder.u64(self.next_consumer_group_id);
    }

    fn decode(decoder: &mut Decoder<'_>) -> Result<Self, RecordError> {
        let id = TopicId(decoder.u32()?);
        let name = decoder.name("topic name", MAX_NAME_BYTES)?;
        let created_at_us = decoder.u64()?;
        let options = decode_options(decoder)?;
        let partitions_count = decoder.u32()?;
        let groups_count = decoder.count("consumer groups", 4 + 2, MAX_TOPIC_CONSUMER_GROUPS)?;
        let mut consumer_groups = Vec::with_capacity(groups_count);
        for _ in 0..groups_count {
            consumer_groups.push(ConsumerGroupEntry {
                id: ConsumerGroupId(decoder.u32()?),
                name: decoder.name("consumer group name", MAX_NAME_BYTES)?,
            });
        }
        let next_consumer_group_id = decoder.u64()?;
        Ok(Self {
            id,
            name,
            created_at_us,
            options,
            partitions_count,
            consumer_groups,
            next_consumer_group_id,
        })
    }
}

impl Manifest {
    /// A manifest of `catalog` with one descriptor per partition, its
    /// totals and its digest.
    ///
    /// # Errors
    /// What [`Self::validate`] refuses.
    pub fn new(
        identity: TransferIdentity,
        catalog: Catalog,
        partitions: Vec<PartitionDescriptor>,
    ) -> Result<Self, RecordError> {
        let mut manifest = Self {
            identity,
            catalog,
            partitions,
            totals: ManifestTotals::default(),
            digest: Digest([0; 32]),
        };
        manifest.totals = manifest.checked_totals()?;
        manifest.digest = manifest.compute_digest()?;
        Ok(manifest)
    }

    /// Check the identity, the catalog, one descriptor per partition in
    /// catalog order, the totals and the digest.
    ///
    /// # Errors
    /// The first violation found.
    pub fn validate(&self) -> Result<(), RecordError> {
        if self.checked_totals()? != self.totals {
            return Err(RecordError::TotalsMismatch { record: "manifest" });
        }
        if self.compute_digest()? != self.digest {
            return Err(RecordError::DigestMismatch { record: "manifest" });
        }
        Ok(())
    }

    /// The descriptor of `key`.
    ///
    /// # Errors
    /// [`RecordError::UnknownPartition`] when the manifest lists no `key`.
    pub fn descriptor(&self, key: PartitionKey) -> Result<&PartitionDescriptor, RecordError> {
        self.partitions
            .binary_search_by_key(&key, |descriptor| descriptor.key)
            .map(|index| &self.partitions[index])
            .map_err(|_| RecordError::UnknownPartition { key })
    }

    /// The canonical encoding.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        frame(RecordKind::Manifest, |encoder| {
            self.encode_body(encoder);
            encoder.digest(&self.digest);
        })
    }

    /// The manifest `bytes` encode, validated.
    ///
    /// # Errors
    /// What decoding or [`Self::validate`] refuses.
    pub fn decode(bytes: &[u8]) -> Result<Self, RecordError> {
        let mut decoder = unframe(bytes, RecordKind::Manifest)?;
        let identity = decode_identity(&mut decoder)?;
        let catalog = Catalog::decode(&mut decoder)?;
        let count = decoder.count("descriptors", 12 + 1 + 8, MAX_CATALOG_PARTITIONS)?;
        let mut partitions = Vec::with_capacity(count);
        for _ in 0..count {
            let key = decode_key(&mut decoder)?;
            let retained = decode_retained(&mut decoder)?;
            partitions.push(PartitionDescriptor {
                key,
                retained,
                deleted_up_to_offset: decoder.u64()?,
            });
        }
        let totals = ManifestTotals {
            streams: decoder.u64()?,
            topics: decoder.u64()?,
            partitions: decoder.u64()?,
            consumer_groups: decoder.u64()?,
            users: decoder.u64()?,
            messages: decoder.u64()?,
        };
        let digest = decoder.digest()?;
        decoder.finish()?;
        let manifest = Self {
            identity,
            catalog,
            partitions,
            totals,
            digest,
        };
        manifest.validate()?;
        Ok(manifest)
    }

    fn checked_totals(&self) -> Result<ManifestTotals, RecordError> {
        let _: SchemaVersion = self.identity.schema.check()?;
        let _: FeatureSet = FeatureSet::from_bits(self.identity.features.bits())?;
        self.catalog.validate()?;
        let listed = self.partitions.iter().map(|descriptor| descriptor.key);
        if !listed.eq(self.catalog.partitions()) {
            return Err(RecordError::DescriptorCoverage);
        }
        let mut expected = self.catalog.totals();
        for descriptor in &self.partitions {
            let _: MessageOffset = descriptor.retained.next_offset()?;
            if descriptor.deleted_up_to_offset != 0
                && descriptor.deleted_up_to_offset >= descriptor.retained.chain_start()?.0
            {
                return Err(RecordError::DeletedPrefix {
                    key: descriptor.key,
                });
            }
            expected.messages = expected
                .messages
                .saturating_add(descriptor.retained.messages());
        }
        Ok(expected)
    }

    fn encode_body(&self, encoder: &mut Encoder) {
        encode_identity(encoder, &self.identity);
        self.catalog.encode(encoder);
        encoder.count(self.partitions.len());
        for descriptor in &self.partitions {
            encode_key(encoder, descriptor.key);
            encode_retained(encoder, descriptor.retained);
            encoder.u64(descriptor.deleted_up_to_offset);
        }
        let totals = &self.totals;
        for count in [
            totals.streams,
            totals.topics,
            totals.partitions,
            totals.consumer_groups,
            totals.users,
            totals.messages,
        ] {
            encoder.u64(count);
        }
    }

    fn compute_digest(&self) -> Result<Digest, RecordError> {
        let mut encoder = Encoder::new();
        self.encode_body(&mut encoder);
        let body = encoder.into_bytes();
        Self::check_size(body.len())?;
        Ok(domain_digest(MANIFEST_DOMAIN, &body))
    }

    const fn check_size(body_bytes: usize) -> Result<(), RecordError> {
        let length = body_bytes.saturating_add(FRAME_PREFIX_BYTES + size_of::<Digest>());
        if length > MAX_RECORD_BYTES {
            return Err(RecordError::RecordTooLong { length });
        }
        Ok(())
    }
}

impl MessageChunk {
    /// A chunk of `messages`, which must be contiguous and non-empty.
    ///
    /// # Errors
    /// What [`Self::validate`] refuses.
    pub fn new(
        manifest: Digest,
        key: PartitionKey,
        ordinal: u64,
        previous: Digest,
        messages: Vec<ChunkMessage>,
    ) -> Result<Self, RecordError> {
        Self::new_with_root(manifest, key, ordinal, previous, messages, None)
            .map(|(chunk, _)| chunk)
    }

    pub(super) fn new_with_root(
        manifest: Digest,
        key: PartitionKey,
        ordinal: u64,
        previous: Digest,
        messages: Vec<ChunkMessage>,
        root: Option<Digest>,
    ) -> Result<(Self, Option<Digest>), RecordError> {
        let (Some(first), Some(last)) = (messages.first(), messages.last()) else {
            return Err(RecordError::Empty { field: "chunk" });
        };
        let interval = OffsetInterval::new(first.offset, last.offset)?;
        let mut chunk = Self {
            manifest,
            key,
            interval,
            ordinal,
            previous,
            content: Digest([0; 32]),
            messages,
        };
        chunk.validate_layout()?;
        let (content, extended) = chunk_digests(&chunk.messages, root);
        chunk.content = content;
        Ok((chunk, extended))
    }

    /// The digest the next chunk of the partition chains to.
    #[must_use]
    pub fn digest(&self) -> Digest {
        let mut encoder = Encoder::new();
        encoder.digest(&self.manifest);
        encode_key(&mut encoder, self.key);
        encoder.u64(self.interval.first.0);
        encoder.u64(self.interval.last.0);
        encoder.u64(self.ordinal);
        encoder.digest(&self.previous);
        encoder.digest(&self.content);
        domain_digest(CHUNK_DOMAIN, &encoder.into_bytes())
    }

    /// Bytes of the payloads of the chunk.
    #[must_use]
    pub fn payload_bytes(&self) -> u64 {
        saturating_total(
            self.messages
                .iter()
                .map(|message| message.payload.len() as u64),
        )
    }

    /// Check the messages fill the interval one offset each, their bounds
    /// and the content digest.
    ///
    /// # Errors
    /// The first violation found.
    pub fn validate(&self) -> Result<(), RecordError> {
        self.validate_layout()?;
        if content_digest(&self.messages) != self.content {
            return Err(RecordError::DigestMismatch { record: "chunk" });
        }
        Ok(())
    }

    fn validate_layout(&self) -> Result<(), RecordError> {
        check_cap("chunk messages", self.messages.len(), MAX_CHUNK_MESSAGES)?;
        let interval = OffsetInterval::new(self.interval.first, self.interval.last)?;
        let contiguous = interval.len() == self.messages.len() as u64
            && self
                .messages
                .iter()
                .zip(interval.first.0..=interval.last.0)
                .all(|(message, offset)| message.offset.0 == offset);
        if !contiguous {
            return Err(RecordError::NonContiguous {
                key: self.key,
                ordinal: self.ordinal,
            });
        }
        let mut length = CHUNK_PREFIX_BYTES;
        for message in &self.messages {
            length = length
                .saturating_add(MESSAGE_MIN_SIZE)
                .saturating_add(message.payload.len())
                .saturating_add(message.user_headers.len());
            check_length("payload", message.payload.len(), MAX_PAYLOAD_BYTES)?;
            check_length(
                "user headers",
                message.user_headers.len(),
                MAX_USER_HEADERS_BYTES,
            )?;
        }
        if length > MAX_RECORD_BYTES {
            return Err(RecordError::RecordTooLong { length });
        }
        Ok(())
    }

    /// The canonical encoding.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        frame(RecordKind::Chunk, |encoder| {
            encoder.digest(&self.manifest);
            encode_key(encoder, self.key);
            encoder.u64(self.interval.first.0);
            encoder.u64(self.interval.last.0);
            encoder.u64(self.ordinal);
            encoder.digest(&self.previous);
            encoder.digest(&self.content);
            encode_messages(encoder, &self.messages);
        })
    }

    /// The chunk `bytes` encode, validated.
    ///
    /// # Errors
    /// What decoding or [`Self::validate`] refuses.
    pub fn decode(bytes: &[u8]) -> Result<Self, RecordError> {
        let mut decoder = unframe(bytes, RecordKind::Chunk)?;
        let manifest = decoder.digest()?;
        let key = decode_key(&mut decoder)?;
        let first = MessageOffset(decoder.u64()?);
        let last = MessageOffset(decoder.u64()?);
        let interval = OffsetInterval::new(first, last)?;
        let ordinal = decoder.u64()?;
        let previous = decoder.digest()?;
        let content = decoder.digest()?;
        let count = decoder.count("chunk messages", MESSAGE_MIN_SIZE, MAX_CHUNK_MESSAGES)?;
        let mut messages = Vec::with_capacity(count);
        for _ in 0..count {
            messages.push(ChunkMessage {
                offset: MessageOffset(decoder.u64()?),
                id: decoder.u128()?,
                timestamp: decoder.u64()?,
                origin_timestamp: decoder.u64()?,
                user_headers: decoder.blob("user headers", MAX_USER_HEADERS_BYTES)?.into(),
                payload: decoder.blob("payload", MAX_PAYLOAD_BYTES)?.into(),
            });
        }
        decoder.finish()?;
        let chunk = Self {
            manifest,
            key,
            interval,
            ordinal,
            previous,
            content,
            messages,
        };
        chunk.validate()?;
        Ok(chunk)
    }
}

impl OffsetsRecord {
    /// Check each table ascends strictly.
    ///
    /// # Errors
    /// The first violation found.
    pub fn validate(&self) -> Result<(), RecordError> {
        check_cap("consumer offsets", self.consumers.len(), MAX_OFFSET_ENTRIES)?;
        check_cap("group offsets", self.groups.len(), MAX_OFFSET_ENTRIES)?;
        check_cap(
            "external group offsets",
            self.external_groups.len(),
            MAX_OFFSET_ENTRIES,
        )?;
        check_ascending(
            "consumer offsets",
            self.consumers.iter().map(|entry| entry.consumer),
        )?;
        check_ascending("group offsets", self.groups.iter().map(|entry| entry.group))?;
        check_ascending(
            "external group offsets",
            self.external_groups.iter().map(|entry| entry.group),
        )
    }

    /// The digest the final manifest states for this record.
    #[must_use]
    pub fn digest(&self) -> Digest {
        domain_digest(OFFSETS_DOMAIN, &self.encode())
    }

    /// The canonical encoding.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        frame(RecordKind::Offsets, |encoder| {
            encoder.digest(&self.manifest);
            encode_key(encoder, self.key);
            encoder.count(self.consumers.len());
            for entry in &self.consumers {
                encoder.u32(entry.consumer.0);
                encoder.u64(entry.offset.0);
            }
            for groups in [&self.groups, &self.external_groups] {
                encoder.count(groups.len());
                for entry in groups {
                    encoder.u32(entry.group.0);
                    encoder.u64(entry.offset.0);
                }
            }
        })
    }

    /// The record `bytes` encode, validated.
    ///
    /// # Errors
    /// What decoding or [`Self::validate`] refuses.
    pub fn decode(bytes: &[u8]) -> Result<Self, RecordError> {
        let mut decoder = unframe(bytes, RecordKind::Offsets)?;
        let manifest = decoder.digest()?;
        let key = decode_key(&mut decoder)?;
        let consumers_count =
            decoder.count("consumer offsets", OFFSET_ENTRY_SIZE, MAX_OFFSET_ENTRIES)?;
        let mut consumers = Vec::with_capacity(consumers_count);
        for _ in 0..consumers_count {
            consumers.push(ConsumerOffset {
                consumer: ConsumerId(decoder.u32()?),
                offset: MessageOffset(decoder.u64()?),
            });
        }
        let mut table = |name| -> Result<Vec<GroupOffset>, RecordError> {
            let count = decoder.count(name, OFFSET_ENTRY_SIZE, MAX_OFFSET_ENTRIES)?;
            let mut groups = Vec::with_capacity(count);
            for _ in 0..count {
                groups.push(GroupOffset {
                    group: ConsumerGroupId(decoder.u32()?),
                    offset: MessageOffset(decoder.u64()?),
                });
            }
            Ok(groups)
        };
        let groups = table("group offsets")?;
        let external_groups = table("external group offsets")?;
        decoder.finish()?;
        let record = Self {
            manifest,
            key,
            consumers,
            groups,
            external_groups,
        };
        record.validate()?;
        Ok(record)
    }
}

impl FinalManifest {
    /// Digest of the sealed partition ranges signed by the supervisor.
    ///
    /// # Errors
    /// Returns [`RecordError::OffsetOverflow`] for an unrepresentable end or
    /// [`RecordError::UnknownPartition`] for a key outside the wire namespace.
    pub fn fence_root(&self) -> Result<MigrationDigest, RecordError> {
        let mut ranges = Vec::with_capacity(self.partitions.len());
        for entry in &self.partitions {
            let key = entry.key;
            let namespace = partition_namespace(key.stream.0, key.topic.0, key.partition.0)
                .ok_or(RecordError::UnknownPartition { key })?;
            ranges.push((
                namespace,
                entry.retained.chain_start()?.0,
                entry.retained.next_offset()?.0,
            ));
        }
        Ok(MigrationOpening::fence_root(ranges))
    }

    /// A final manifest of `partitions` with its digest.
    #[must_use]
    pub fn new(
        manifest: Digest,
        partitions: Vec<FinalPartition>,
        totals: FinalTotals,
        root: Digest,
    ) -> Self {
        let mut record = Self {
            manifest,
            partitions,
            totals,
            root,
            digest: Digest([0; 32]),
        };
        record.digest = record.compute_digest();
        record
    }

    /// Check the record against the manifest it names: one entry per
    /// partition in order, a trim floor that did not move, an end that did
    /// not go back, the message total and the digest.
    ///
    /// # Errors
    /// The first violation found.
    pub fn validate(&self, manifest: &Manifest) -> Result<(), RecordError> {
        if self.manifest != manifest.digest {
            return Err(RecordError::ForeignManifest);
        }
        if self.partitions.len() != manifest.partitions.len() {
            return Err(RecordError::DescriptorCoverage);
        }
        for (entry, descriptor) in self.partitions.iter().zip(&manifest.partitions) {
            if entry.key != descriptor.key {
                return Err(RecordError::DescriptorCoverage);
            }
            let started = descriptor.retained.chain_start()?;
            let ended = entry.retained.next_offset()?;
            if entry.retained.chain_start()? != started
                || ended < descriptor.retained.next_offset()?
            {
                return Err(RecordError::FinalMismatch { key: entry.key });
            }
        }
        let messages = saturating_total(
            self.partitions
                .iter()
                .map(|entry| entry.retained.messages()),
        );
        let chunks = saturating_total(self.partitions.iter().map(|entry| entry.chunks));
        if messages != self.totals.messages || chunks != self.totals.chunks {
            return Err(RecordError::TotalsMismatch {
                record: "final manifest",
            });
        }
        if self.compute_digest() != self.digest {
            return Err(RecordError::DigestMismatch {
                record: "final manifest",
            });
        }
        Ok(())
    }

    /// The canonical encoding.
    #[must_use]
    pub fn encode(&self) -> Vec<u8> {
        frame(RecordKind::FinalManifest, |encoder| {
            self.encode_body(encoder);
            encoder.digest(&self.digest);
        })
    }

    /// The record `bytes` encode. Validate it against its manifest with
    /// [`Self::validate`].
    ///
    /// # Errors
    /// What decoding refuses.
    pub fn decode(bytes: &[u8]) -> Result<Self, RecordError> {
        let mut decoder = unframe(bytes, RecordKind::FinalManifest)?;
        let manifest = decoder.digest()?;
        let count = decoder.count(
            "final partitions",
            FINAL_PARTITION_MIN_SIZE,
            MAX_CATALOG_PARTITIONS,
        )?;
        let mut partitions = Vec::with_capacity(count);
        for _ in 0..count {
            partitions.push(FinalPartition {
                key: decode_key(&mut decoder)?,
                retained: decode_retained(&mut decoder)?,
                chunks: decoder.u64()?,
                last_chunk: decoder.digest()?,
                offsets: decoder.digest()?,
            });
        }
        let totals = FinalTotals {
            messages: decoder.u64()?,
            payload_bytes: decoder.u64()?,
            chunks: decoder.u64()?,
        };
        let root = decoder.digest()?;
        let digest = decoder.digest()?;
        decoder.finish()?;
        Ok(Self {
            manifest,
            partitions,
            totals,
            root,
            digest,
        })
    }

    fn encode_body(&self, encoder: &mut Encoder) {
        encoder.digest(&self.manifest);
        encoder.count(self.partitions.len());
        for entry in &self.partitions {
            encode_key(encoder, entry.key);
            encode_retained(encoder, entry.retained);
            encoder.u64(entry.chunks);
            encoder.digest(&entry.last_chunk);
            encoder.digest(&entry.offsets);
        }
        encoder.u64(self.totals.messages);
        encoder.u64(self.totals.payload_bytes);
        encoder.u64(self.totals.chunks);
        encoder.digest(&self.root);
    }

    fn compute_digest(&self) -> Digest {
        let mut encoder = Encoder::new();
        self.encode_body(&mut encoder);
        domain_digest(FINAL_DOMAIN, &encoder.into_bytes())
    }
}

/// The chain of one partition's chunks as a reader accepts them.
///
/// Chunks come in ordinal order, each starting where the one before ended,
/// each chained to the digest of the one before. An exact repeat of an
/// accepted chunk is a duplicate, any other chunk at an accepted ordinal is
/// refused.
#[derive(Debug, Clone)]
pub struct ChunkChain {
    manifest: Digest,
    key: PartitionKey,
    next_offset: MessageOffset,
    accepted: Vec<Digest>,
    base: Digest,
    checkpoint: u64,
    pub(super) message_root: Option<Digest>,
    messages: u64,
    payload_bytes: u64,
}

impl ChunkChain {
    /// The chain of `descriptor`'s partition under `manifest`, before its
    /// first chunk.
    ///
    /// # Errors
    /// [`RecordError::OffsetOverflow`] for a descriptor past `u64::MAX`.
    pub fn new(manifest: Digest, descriptor: &PartitionDescriptor) -> Result<Self, RecordError> {
        Ok(Self::resume(
            manifest,
            descriptor.key,
            descriptor.retained.chain_start()?,
            Vec::new(),
        ))
    }

    /// The chain resumed after `accepted` chunks whose last one ended
    /// before `next_offset` and had digest `last`, from durable progress.
    #[must_use]
    pub fn resume(
        manifest: Digest,
        key: PartitionKey,
        next_offset: MessageOffset,
        accepted: Vec<Digest>,
    ) -> Self {
        Self {
            manifest,
            key,
            next_offset,
            accepted,
            base: genesis(manifest, key),
            checkpoint: 0,
            message_root: Some(Digest([0; 32])),
            messages: 0,
            payload_bytes: 0,
        }
    }

    /// The partition of the chain.
    #[must_use]
    pub const fn key(&self) -> PartitionKey {
        self.key
    }

    /// The ordinal the next chunk takes.
    #[must_use]
    pub const fn next_ordinal(&self) -> u64 {
        self.checkpoint + self.accepted.len() as u64
    }

    /// The offset the next chunk starts at.
    #[must_use]
    pub const fn next_offset(&self) -> MessageOffset {
        self.next_offset
    }

    /// The digests of the accepted chunks, in ordinal order.
    #[must_use]
    pub fn accepted(&self) -> &[Digest] {
        &self.accepted
    }

    /// The digest the next chunk chains to.
    #[must_use]
    pub fn last_digest(&self) -> Digest {
        self.accepted.last().copied().unwrap_or(self.base)
    }

    /// Messages and payload bytes the chain appended since it was built.
    #[must_use]
    pub const fn appended(&self) -> (u64, u64) {
        (self.messages, self.payload_bytes)
    }

    /// Accept `chunk`, or say why not.
    ///
    /// # Errors
    /// [`RecordError::ForeignManifest`], [`RecordError::UnknownPartition`],
    /// [`RecordError::ConflictingDuplicate`], [`RecordError::OrdinalSkipped`],
    /// [`RecordError::ChainBroken`], [`RecordError::Overlap`],
    /// [`RecordError::Gap`] and what [`MessageChunk::validate`] refuses.
    pub fn accept(&mut self, chunk: &MessageChunk) -> Result<ChunkVerdict, RecordError> {
        let verdict = self.check(chunk)?;
        if verdict == ChunkVerdict::Appended {
            self.advance(
                chunk.interval.next()?,
                chunk.digest(),
                chunk.payload_bytes(),
            );
        }
        Ok(verdict)
    }

    pub(super) fn check(&self, chunk: &MessageChunk) -> Result<ChunkVerdict, RecordError> {
        if chunk.manifest != self.manifest {
            return Err(RecordError::ForeignManifest);
        }
        if chunk.key != self.key {
            return Err(RecordError::UnknownPartition { key: chunk.key });
        }
        chunk.validate()?;
        let expected = self.next_ordinal();
        if chunk.ordinal < expected {
            let held = if chunk.ordinal + 1 == self.checkpoint {
                Some(&self.base)
            } else {
                chunk
                    .ordinal
                    .checked_sub(self.checkpoint)
                    .and_then(|ordinal| usize::try_from(ordinal).ok())
                    .and_then(|ordinal| self.accepted.get(ordinal))
            };
            return if held == Some(&chunk.digest()) {
                Ok(ChunkVerdict::Duplicate)
            } else {
                Err(RecordError::ConflictingDuplicate {
                    key: self.key,
                    ordinal: chunk.ordinal,
                })
            };
        }
        if chunk.ordinal > expected {
            return Err(RecordError::OrdinalSkipped {
                key: self.key,
                ordinal: chunk.ordinal,
                expected,
            });
        }
        if chunk.previous != self.last_digest() {
            return Err(RecordError::ChainBroken {
                key: self.key,
                ordinal: chunk.ordinal,
            });
        }
        let first = chunk.interval.first;
        match first.cmp(&self.next_offset) {
            std::cmp::Ordering::Less => {
                return Err(RecordError::Overlap {
                    key: self.key,
                    first: first.0,
                    expected: self.next_offset.0,
                });
            }
            std::cmp::Ordering::Greater => {
                return Err(RecordError::Gap {
                    key: self.key,
                    first: first.0,
                    expected: self.next_offset.0,
                });
            }
            std::cmp::Ordering::Equal => {}
        }
        let _next = chunk.interval.next()?;
        Ok(ChunkVerdict::Appended)
    }

    pub(super) fn checkpoint(
        &mut self,
        count: u64,
        next: MessageOffset,
        last: Digest,
        bytes: u64,
        message_root: Option<Digest>,
    ) {
        self.checkpoint = self.next_ordinal() + count;
        self.base = last;
        self.accepted.clear();
        self.messages += next.0 - self.next_offset.0;
        self.next_offset = next;
        self.payload_bytes = self.payload_bytes.saturating_add(bytes);
        self.message_root = message_root;
    }

    pub(super) fn advance(
        &mut self,
        next_offset: MessageOffset,
        digest: Digest,
        payload_bytes: u64,
    ) {
        self.messages = self
            .messages
            .saturating_add(next_offset.0 - self.next_offset.0);
        self.next_offset = next_offset;
        self.accepted.push(digest);
        self.payload_bytes = self.payload_bytes.saturating_add(payload_bytes);
    }

    /// Check the chain ends where `entry` says the partition ended.
    ///
    /// # Errors
    /// [`RecordError::FinalMismatch`] when it does not.
    pub fn finish(&self, entry: &FinalPartition) -> Result<(), RecordError> {
        let ends = entry.retained.next_offset()? == self.next_offset
            && entry.chunks == self.next_ordinal()
            && entry.last_chunk == self.last_digest();
        if ends {
            Ok(())
        } else {
            Err(RecordError::FinalMismatch { key: self.key })
        }
    }
}

/// The digest the first chunk of `key` chains to under `manifest`.
#[must_use]
pub fn genesis(manifest: Digest, key: PartitionKey) -> Digest {
    let mut encoder = Encoder::new();
    encoder.digest(&manifest);
    encode_key(&mut encoder, key);
    domain_digest(GENESIS_DOMAIN, &encoder.into_bytes())
}

/// The kind of the record `bytes` frame, checked with its schema and length.
///
/// # Errors
/// An unknown kind or schema, a truncated or oversized frame, or trailing bytes.
pub fn record_kind(bytes: &[u8]) -> Result<RecordKind, RecordError> {
    read_frame(bytes).map(|(kind, _)| kind)
}

impl fmt::Display for PartitionKey {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "partition {}/{}/{}",
            self.stream.0, self.topic.0, self.partition.0
        )
    }
}

impl fmt::Display for SchemaVersion {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(formatter, "{}", self.0)
    }
}

fn frame(kind: RecordKind, write_body: impl FnOnce(&mut Encoder)) -> Vec<u8> {
    let mut encoder = Encoder::new();
    write_body(&mut encoder);
    let mut framed = Encoder::new();
    framed.u8(kind.code());
    framed.u16(SCHEMA_VERSION.0);
    framed.blob(&encoder.into_bytes());
    framed.into_bytes()
}

fn unframe(bytes: &[u8], expected: RecordKind) -> Result<Decoder<'_>, RecordError> {
    let (found, decoder) = read_frame(bytes)?;
    if found != expected {
        return Err(RecordError::UnexpectedRecordKind { expected, found });
    }
    Ok(decoder)
}

fn read_frame(bytes: &[u8]) -> Result<(RecordKind, Decoder<'_>), RecordError> {
    if bytes.len() > MAX_RECORD_BYTES {
        return Err(RecordError::RecordTooLong {
            length: bytes.len(),
        });
    }
    let mut decoder = Decoder::new(bytes);
    let found = RecordKind::from_code(decoder.u8()?)?;
    let _: SchemaVersion = SchemaVersion(decoder.u16()?).check()?;
    let length = decoder.u32()? as usize;
    if length != decoder.remaining() {
        return Err(if length > decoder.remaining() {
            RecordError::Truncated {
                needed: length,
                remaining: decoder.remaining(),
            }
        } else {
            RecordError::TrailingBytes {
                remaining: decoder.remaining() - length,
            }
        });
    }
    Ok((found, decoder))
}

fn saturating_total(values: impl Iterator<Item = u64>) -> u64 {
    values.fold(0, u64::saturating_add)
}

fn domain_digest(domain: &[u8], bytes: &[u8]) -> Digest {
    let mut hasher = blake3::Hasher::new();
    let _: &mut blake3::Hasher = hasher.update(&(domain.len() as u64).to_le_bytes());
    let _: &mut blake3::Hasher = hasher.update(domain);
    let _: &mut blake3::Hasher = hasher.update(bytes);
    Digest(*hasher.finalize().as_bytes())
}

fn content_digest(messages: &[ChunkMessage]) -> Digest {
    chunk_digests(messages, None).0
}

fn chunk_digests(messages: &[ChunkMessage], mut root: Option<Digest>) -> (Digest, Option<Digest>) {
    let mut hasher = blake3::Hasher::new();
    let _: &mut blake3::Hasher = hasher
        .update(&(CONTENT_DOMAIN.len() as u64).to_le_bytes())
        .update(CONTENT_DOMAIN)
        .update(
            &u32::try_from(messages.len())
                .unwrap_or(u32::MAX)
                .to_le_bytes(),
        );
    for message in messages {
        if let Some(previous) = root {
            let mut prefix = message_hasher(previous);
            message.hash_into([&mut hasher, &mut prefix]);
            root = Some(Digest(*prefix.finalize().as_bytes()));
        } else {
            message.hash_into([&mut hasher]);
        }
    }
    (Digest(*hasher.finalize().as_bytes()), root)
}

impl ChunkMessage {
    pub(super) fn hash_into<const N: usize>(&self, mut hashers: [&mut blake3::Hasher; N]) {
        // Both digests consume a bounded slice before the next one leaves the cache.
        const BLOCK_BYTES: usize = 64 * 1024;
        let mut feed = |bytes: &[u8]| {
            for hasher in &mut hashers {
                let _updated = hasher.update(bytes);
            }
        };
        feed(&self.offset.0.to_le_bytes());
        feed(&self.id.to_le_bytes());
        feed(&self.timestamp.to_le_bytes());
        feed(&self.origin_timestamp.to_le_bytes());
        for value in [&self.user_headers, &self.payload] {
            feed(&u32::try_from(value.len()).unwrap_or(u32::MAX).to_le_bytes());
            for block in value.chunks(BLOCK_BYTES) {
                feed(block);
            }
        }
    }
}

fn encode_messages(encoder: &mut Encoder, messages: &[ChunkMessage]) {
    encoder.count(messages.len());
    for message in messages {
        encoder.u64(message.offset.0);
        encoder.u128(message.id);
        encoder.u64(message.timestamp);
        encoder.u64(message.origin_timestamp);
        encoder.blob(&message.user_headers);
        encoder.blob(&message.payload);
    }
}

fn encode_identity(encoder: &mut Encoder, identity: &TransferIdentity) {
    encoder.u128(identity.source_cluster.0);
    encoder.u128(identity.target_cluster.0);
    encoder.u128(u128::from(identity.migration));
    encoder.u64(identity.generation.0);
    encoder.u16(identity.schema.0);
    encoder.u64(identity.features.bits());
}

fn decode_identity(decoder: &mut Decoder<'_>) -> Result<TransferIdentity, RecordError> {
    Ok(TransferIdentity {
        source_cluster: ClusterLifetime(decoder.u128()?),
        target_cluster: ClusterLifetime(decoder.u128()?),
        migration: MigrationId::try_from(decoder.u128()?).map_err(|_| RecordError::Empty {
            field: "migration id",
        })?,
        generation: PlanGeneration(decoder.u64()?),
        schema: SchemaVersion(decoder.u16()?).check()?,
        features: FeatureSet::from_bits(decoder.u64()?)?,
    })
}

pub(super) fn encode_key(encoder: &mut Encoder, key: PartitionKey) {
    encoder.u32(key.stream.0);
    encoder.u32(key.topic.0);
    encoder.u32(key.partition.0);
}

fn decode_key(decoder: &mut Decoder<'_>) -> Result<PartitionKey, RecordError> {
    Ok(PartitionKey {
        stream: StreamId(decoder.u32()?),
        topic: TopicId(decoder.u32()?),
        partition: PartitionId(decoder.u32()?),
    })
}

fn encode_retained(encoder: &mut Encoder, retained: RetainedRange) {
    match retained {
        RetainedRange::NeverWritten => encoder.u8(0),
        RetainedRange::Emptied { next_offset } => {
            encoder.u8(1);
            encoder.u64(next_offset.0);
        }
        RetainedRange::Messages(interval) => {
            encoder.u8(2);
            encoder.u64(interval.first.0);
            encoder.u64(interval.last.0);
        }
    }
}

fn decode_retained(decoder: &mut Decoder<'_>) -> Result<RetainedRange, RecordError> {
    match decoder.u8()? {
        0 => Ok(RetainedRange::NeverWritten),
        1 => Ok(RetainedRange::Emptied {
            next_offset: MessageOffset(decoder.u64()?),
        }),
        2 => {
            let first = MessageOffset(decoder.u64()?);
            let last = MessageOffset(decoder.u64()?);
            Ok(RetainedRange::Messages(OffsetInterval::new(first, last)?))
        }
        tag => Err(RecordError::InvalidTag {
            field: "retained range",
            tag,
        }),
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

fn decode_options(decoder: &mut Decoder<'_>) -> Result<Vec<OptionEntry>, RecordError> {
    let count = decoder.count("options", OPTION_ENTRY_MIN_SIZE, MAX_OPTION_ENTRIES)?;
    let mut options = Vec::with_capacity(count);
    for _ in 0..count {
        let key = HeaderBytes {
            kind: decoder.u8()?,
            bytes: decoder.blob("option key", MAX_OPTION_BYTES)?,
        };
        let value = HeaderBytes {
            kind: decoder.u8()?,
            bytes: decoder.blob("option value", MAX_OPTION_BYTES)?,
        };
        let explicit = decoder.bool("option provenance")?;
        options.push(OptionEntry {
            key,
            value,
            explicit,
        });
    }
    Ok(options)
}

fn check_options(options: &[OptionEntry]) -> Result<(), RecordError> {
    check_cap("options", options.len(), MAX_OPTION_ENTRIES)?;
    check_ascending("options", options.iter().map(|option| &option.key))?;
    for option in options {
        for (field, bytes) in [
            ("option key", &option.key.bytes),
            ("option value", &option.value.bytes),
        ] {
            if bytes.is_empty() {
                return Err(RecordError::Empty { field });
            }
            check_length(field, bytes.len(), MAX_OPTION_BYTES)?;
        }
    }
    Ok(())
}

const fn check_cap(field: &'static str, count: usize, limit: usize) -> Result<(), RecordError> {
    if count > limit {
        return Err(RecordError::TooMany {
            field,
            count: count as u64,
            limit: limit as u64,
        });
    }
    Ok(())
}

const fn check_length(field: &'static str, length: usize, limit: usize) -> Result<(), RecordError> {
    if length > limit {
        return Err(RecordError::TooLong {
            field,
            length: length as u64,
            limit: limit as u64,
        });
    }
    Ok(())
}

const fn check_id(field: &'static str, id: u64, limit: usize) -> Result<(), RecordError> {
    if id >= limit as u64 {
        return Err(RecordError::IdOutOfRange {
            field,
            id,
            limit: limit as u64,
        });
    }
    Ok(())
}

const fn check_name(field: &'static str, name: &str) -> Result<(), RecordError> {
    if name.is_empty() {
        return Err(RecordError::Empty { field });
    }
    check_length(field, name.len(), MAX_NAME_BYTES)
}

fn check_ascending<T: Ord>(
    field: &'static str,
    keys: impl Iterator<Item = T>,
) -> Result<(), RecordError> {
    let mut previous: Option<T> = None;
    for key in keys {
        if previous.as_ref().is_some_and(|previous| *previous >= key) {
            return Err(RecordError::OutOfOrder { field });
        }
        previous = Some(key);
    }
    Ok(())
}

fn check_unique_names<'a>(
    field: &'static str,
    names: impl Iterator<Item = &'a str>,
) -> Result<(), RecordError> {
    let mut seen = BTreeSet::new();
    for name in names {
        if !seen.insert(name) {
            return Err(RecordError::DuplicateName {
                field,
                name: name.to_owned(),
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
