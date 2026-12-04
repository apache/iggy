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

use super::codec::{OptionValueCodec, invalid};
use super::key::OptionKey;
use super::{
    DEFAULT_LOCAL_RETENTION_AGE, DEFAULT_LOCAL_RETENTION_SIZE, DEFAULT_MAX_TOPIC_SIZE,
    DEFAULT_MESSAGE_EXPIRY, DEFAULT_MESSAGES_REQUIRED_TO_SAVE, DEFAULT_PREALLOCATE_SEGMENTS,
    DEFAULT_SEGMENT_MAX_AGE, DEFAULT_SEGMENT_SIZE, DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
    DEFAULT_TIERED_STORAGE, Durability, GeoMode, MAX_MESSAGES_REQUIRED_TO_SAVE,
    MAX_PREALLOCATED_TOPIC_BYTES, MAX_REPLICATION_FACTOR, MAX_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
    MAX_TOPIC_SEGMENT_SIZE, MIN_SEGMENT_MAX_AGE, MIN_TOPIC_SEGMENT_SIZE, OptionValue, OptionsScope,
    PartitionResizePolicy, READ_AHEAD_CACHE_SHARE, ResourceOptions, TOPIC_READ_AHEAD_MIN,
    TOPIC_READ_CACHE_SIZE_MIN, TopicCreateOptions, TopicResolvedOptions, TopicType, erase_options,
};
use crate::http::users::defaults::{MAX_USERNAME_LENGTH, MIN_USERNAME_LENGTH};
use crate::types::compression::compression_algorithm::CompressionAlgorithm;
use crate::types::message::{HeaderKey, HeaderKind, HeaderValue};
use crate::utils::stream_key::{StreamEncryptionKey, StreamKeyOrigin, WrapSet};
use crate::wire_conversions::options_block_size;
use crate::{IggyByteSize, IggyDuration, IggyError, IggyExpiry, MaxTopicSize, UserStatus};
use iggy_binary_protocol::{WireHeaderKind, WireOptions, WireUserHeaderEntry};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::{Debug, Formatter};
use strum::{Display, EnumString, IntoStaticStr};

/// Bit set in a `DescribeOptions` entry's flags when an update may set the key.
pub const OPTION_FLAG_UPDATABLE: u8 = 1;
/// Bit set when an update may reset the key to its default.
pub const OPTION_FLAG_RESETTABLE: u8 = 1 << 1;
/// Bit set when the key is write-only: accepted, never returned.
pub const OPTION_FLAG_SECRET: u8 = 1 << 2;
/// Bit set when the server computes the key and refuses it from clients.
pub const OPTION_FLAG_READ_ONLY: u8 = 1 << 3;
/// Bit set when a node that does not understand the key must not serve the
/// resource.
pub const OPTION_FLAG_CRITICAL: u8 = 1 << 4;

/// Longest marker a resource may carry. Every critical key name fits many
/// times over, and the bound keeps the marker a single header field.
const CRITICAL_KEYS_MAX_LENGTH: usize = 255;
/// Longest key echoed back in an option error. A rejected key is
/// attacker-sized, and over HTTP the error text rides the response body.
const ERROR_KEY_PREVIEW_LENGTH: usize = 64;
const MAX_RESOURCE_NAME_LENGTH: usize = 255;

const ALL_SCOPES: &[OptionsScope] = &[
    OptionsScope::Stream,
    OptionsScope::Topic,
    OptionsScope::User,
];
const STREAM_AND_TOPIC: &[OptionsScope] = &[OptionsScope::Stream, OptionsScope::Topic];
const STREAM_ONLY: &[OptionsScope] = &[OptionsScope::Stream];
const TOPIC_ONLY: &[OptionsScope] = &[OptionsScope::Topic];
const USER_ONLY: &[OptionsScope] = &[OptionsScope::User];

/// Every option key, indexed by its `OptionKey` discriminant.
pub static CATALOG: [OptionDescriptor; 35] = [
    OptionDescriptor {
        key: OptionKey::Name,
        scopes: STREAM_AND_TOPIC,
        kind: HeaderKind::String,
        storage: OptionStorage::Column,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "Resource name, 1 to 255 bytes, unique within its parent. Set by the create \
             command's name field and changed through an update."
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::Username,
        scopes: USER_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Column,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            format!(
                "User name, {MIN_USERNAME_LENGTH} to {MAX_USERNAME_LENGTH} bytes, unique. Set by \
                 the create command's username field and changed through an update."
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::Status,
        scopes: USER_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Column,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "User status, active or inactive. Set by the create command's status field and \
             changed through an update. Deactivating a user ends its sessions."
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::CompressionAlgorithm,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| CompressionAlgorithm::default().encode()),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "Compression algorithm (none, gzip). Stored and reported, not applied to messages"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::MessageExpiry,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_MESSAGE_EXPIRY))),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "Message expiry in microseconds, or a humantime string (e.g. 7 days)".to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::MaxTopicSize,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_MAX_TOPIC_SIZE))),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "Topic-wide sealed-segment size cap, split across all partitions, in bytes or a \
             byte-size string (e.g. 1 GiB); finite values must be at least the segment size"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::SegmentSize,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_SEGMENT_SIZE))),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            format!(
                "Segment size in bytes, or a byte-size string (e.g. 128 MiB); a 512-byte \
                 multiple within {MIN_TOPIC_SEGMENT_SIZE}..={MAX_TOPIC_SEGMENT_SIZE}"
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::Durability,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| Durability::default().encode()),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "Message completion: replicated or persisted. Independently defaults to \
             replicated. A singleton quorum has one copy. In replicated groups, persisted \
             messages use WAL references to segment bodies, retaining their inodes by hard \
             link until WAL reclamation. The full body size still counts against \
             partition.wal_bytes_max."
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::ConsumerOffsetDurability,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| Durability::default().encode()),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "Explicit offset completion: replicated or persisted. Independently defaults to \
             replicated. Poll auto-commit remains asynchronous. In replicated groups, persisted \
             offsets also enable WAL references to segment bodies, retaining their inodes by \
             hard link until reclamation, even with replicated message durability. Full body \
             sizes count against partition.wal_bytes_max."
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::PartitionResizePolicy,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| PartitionResizePolicy::default().encode()),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "Immutable after creation: mutable permits partition addition/deletion without a \
             bounded cutover or per-key ordering across layouts; fixed rejects both. A geo \
             topic always has grow_only, which permits addition and rejects deletion, and \
             only a geo topic can have it. Retention and topic deletion remain destructive."
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::MessagesRequiredToSave,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint32,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_MESSAGES_REQUIRED_TO_SAVE))),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            format!(
                "Ordinary message-count flush trigger; 1..={MAX_MESSAGES_REQUIRED_TO_SAVE}. \
                 Required persistence, capacity pressure, and lifecycle operations can flush \
                 earlier"
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::SizeOfMessagesRequiredToSave,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| {
            Ok(HeaderValue::from(DEFAULT_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE))
        }),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            format!(
                "Flush the journal once it holds this many bytes, or a byte-size string; \
                 whichever threshold trips first flushes. At most \
                 {MAX_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE}"
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::PreallocateSegments,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Bool,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_PREALLOCATE_SEGMENTS))),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            format!(
                "Request segment_size bytes of disk reservation when each segment opens. \
                 Unsupported or failed reservations fall back to ordinary allocation with a \
                 warning. Reservation runs inline on the owning shard. segment_size * \
                 partitions_count is capped at {MAX_PREALLOCATED_TOPIC_BYTES} bytes per create"
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::ReplicationFactor,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint32,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        // A server setting, so the server reports it rather than the catalog.
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            format!(
                "Nodes that store each partition, 1..={MAX_REPLICATION_FACTOR} and at most the \
                 cluster's node count. Omitted, the server's [cluster] \
                 default_replication_factor applies: every node unless an operator set a \
                 number. A write commits on a quorum of these nodes, so 2 keeps two copies but \
                 stops writing while either is down, and 1 keeps one copy that replicated \
                 durability acknowledges before it reaches disk"
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::EncryptionKey,
        scopes: STREAM_ONLY,
        kind: HeaderKind::Raw,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::None,
        visibility: OptionVisibility::Secret,
        critical: true,
        description: || {
            "The stream's own data encryption key: 32 random bytes, raw or standard padded \
             base64. Create-only and write-only: the server stores it wrapped under a key \
             derived from the server encryption key and never returns it. Requires the server \
             encryption key to be configured. Without it, a server with encryption enabled \
             generates a key for the stream. The key travels in the create request over the \
             transport the client uses."
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::EncryptionKeyWrapped,
        scopes: STREAM_ONLY,
        kind: HeaderKind::Raw,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::None,
        visibility: OptionVisibility::Internal,
        critical: true,
        description: || {
            "The stream key wrapped by the server under one or more key-encryption keys, \
             never returned"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::EncryptionKeySource,
        scopes: STREAM_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Computed,
        mutability: OptionMutability::ReadOnly,
        default: OptionDefault::None,
        visibility: OptionVisibility::ReadOnly,
        critical: false,
        description: || {
            "Who chose the stream's at-rest key: stream when the client sent it, server when \
             the server generated it, none when the stream's messages are stored unencrypted"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::EncryptionKeyFingerprint,
        scopes: STREAM_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Computed,
        mutability: OptionMutability::ReadOnly,
        default: OptionDefault::None,
        visibility: OptionVisibility::ReadOnly,
        critical: false,
        description: || {
            "The first 8 bytes of SHA-256 over the label iggy/stream-key-fingerprint/v1 and \
             the stream's key, as 16 lowercase hex characters. Absent when the source is none"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::EncryptionKekFingerprint,
        scopes: STREAM_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Computed,
        mutability: OptionMutability::ReadOnly,
        default: OptionDefault::None,
        visibility: OptionVisibility::ReadOnly,
        critical: false,
        description: || {
            "Fingerprints of the key-encryption keys that wrap the stream's key, \
             comma-separated: one outside a key rotation, one per configured server key \
             during it. Absent when the source is none"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::SegmentMaxAge,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_SEGMENT_MAX_AGE))),
        visibility: OptionVisibility::Public,
        // A node that ignored it would roll segments at different batches
        // from its peers.
        critical: true,
        description: || {
            format!(
                "Start a new segment once a batch is stamped this long after the active \
                 segment's first batch, in microseconds or a humantime string (e.g. 1h); at \
                 least {} minutes, or never. Bounds how long a slow partition's active segment \
                 stays unsealed, so retention and tiering reach it. A fully idle partition \
                 stays open. Refused together with preallocate_segments",
                MIN_SEGMENT_MAX_AGE / 60_000_000
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::TieredStorage,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Bool,
        storage: OptionStorage::Map,
        mutability: OptionMutability::EnableOnly,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_TIERED_STORAGE))),
        visibility: OptionVisibility::Public,
        // A node that ignored it would keep reading segments that its peers
        // moved to the object store.
        critical: true,
        description: || {
            "Move sealed segments to the object store and keep only the local retention on \
             disk. An update can turn it on and never off, because the removed local \
             segments cannot come back. Needs an object store on every node of the cluster: \
             while one is not ready, turning it on is refused"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::LocalRetentionAge,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_LOCAL_RETENTION_AGE))),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "How long a tiered topic keeps an uploaded segment on local disk, in microseconds              or a humantime string (e.g. 6h), or never. A value above a finite message_expiry              is refused, and the default yields to a shorter message_expiry. No effect              without tiered_storage"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::LocalRetentionSize,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::Const(|| Ok(HeaderValue::from(DEFAULT_LOCAL_RETENTION_SIZE))),
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "Topic-wide cap on the uploaded segments a tiered topic keeps on local disk, split              across all partitions, in bytes or a byte-size string (e.g. 10 GiB), or              unlimited. A value above a finite max_topic_size is refused. No effect without              tiered_storage"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::TopicType,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::Const(|| TopicType::default().encode()),
        visibility: OptionVisibility::Public,
        // A node that ignored it would serve a geo topic as a normal one.
        critical: true,
        description: || {
            "normal or geo, fixed at creation. A geo topic's messages also become readable in \
             the other datacenters through the object store, and its geo_mode says how they \
             get there. Geo needs an object store on every node of the cluster: while one is \
             not ready, it is refused. A geo topic refuses tiered_storage and an encrypted \
             stream, keeps its name and options, and can add partitions but never delete \
             one"
            .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::GeoMode,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        // A node that ignored it would write a geo topic's batches the other
        // way from its peers.
        critical: true,
        description: || {
            "How a geo topic writes its messages: geo uploads a batch to the object store \
             before it commits, geo_tiered replicates it first and uploads sealed segments \
             later. Only on a geo topic, where it defaults to geo. Not available yet: \
             geo_tiered is refused"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::FreshUploadInterval,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        // Unset, each node applies its own server setting of the same name.
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        // It paces work that each node does on its own, so a node that
        // ignored it would only apply its server setting.
        critical: false,
        description: || {
            "The longest time a send waits for the upload of its fresh object to start, in \
             microseconds or a humantime string (e.g. 50ms), up to 10 s. One object carries \
             the sends of every partition a shard leads, so a send also goes with an \
             earlier upload that a shorter interval of another topic starts. Overrides \
             [tiered_storage] fresh_upload_interval. Only on a geo topic, where an update \
             can change it but not reset it. Unset, each node applies its server setting of \
             the same name"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::ConsumerOffsetUploadInterval,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "The shortest time between two uploads of the positions that the offsets its \
             consumer groups store themselves wait for, in microseconds or a humantime \
             string, up to 1 s. 0 or disabled answers such a store at its local commit. \
             Overrides [geo] consumer_offset_upload_interval. Only on a geo topic, where an \
             update can change it but not reset it. Unset, each node applies its server \
             setting of the same name"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::PositionsPublishInterval,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "How often a node uploads the changed positions of its consumer groups, which \
             carry the commits of polls with auto_commit, in microseconds or a humantime \
             string, longer than zero. Overrides [geo] positions_publish_interval. Only on \
             a geo topic, where an update can change it but not reset it. Unset, each node \
             applies its server setting of the same name"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::TombstoneGrace,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "How long the tombstone and the objects of the deleted topic stay in the object \
             store, in microseconds or a humantime string, longer than zero. Overrides \
             [geo] tombstone_grace. Only on a geo topic, where an update can change it but \
             not reset it. Unset, each node applies its server setting of the same name"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::PositionsResumeTimeout,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "How long, after a node starts, the group polls of its partitions wait for the \
             positions of the geo peers, in microseconds or a humantime string. Overrides \
             [geo] positions_resume_timeout. Only on a geo topic, where an update can \
             change it but not reset it. Unset, each node applies its server setting of the \
             same name"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::LongTermRewriteMaxInterval,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            "The longest wait between two rewrites of the committed messages of a partition \
             into long-term segments, in microseconds or a humantime string, at least 1 s. \
             A quiet partition waits the longest, so its shadow topics in other datacenters \
             are about this far behind. Overrides [geo] long_term_rewrite_max_interval. \
             Only on a geo topic, where an update can change it but not reset it. Unset, \
             each node applies its server setting of the same name"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::ReadCacheSize,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        // Unset, each node applies its own server setting of the same name.
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        // It bounds what each node keeps in its own memory, so a node that
        // ignored it would only apply its server setting.
        critical: false,
        description: || {
            format!(
                "The memory that each node keeps for what the reads of the topic fetch from the \
                 object store, divided between the topic's partitions, in bytes or a byte-size \
                 string (e.g. 16 MiB). 0 keeps nothing that they fetch, otherwise at least {} \
                 KiB. The share of a partition is a limit within the read cache of its shard, \
                 not a reservation, and a share below {} blocks of the node's \
                 read_cache_block_size keeps nothing. Overrides [tiered_storage] \
                 read_cache_size. An update can change it but not reset it. Unset, each node \
                 applies its server setting of the same name, and only the read cache of the \
                 shard bounds a partition",
                TOPIC_READ_CACHE_SIZE_MIN / 1024,
                READ_AHEAD_CACHE_SHARE
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::ReadAhead,
        scopes: TOPIC_ONLY,
        kind: HeaderKind::Uint64,
        storage: OptionStorage::Map,
        mutability: OptionMutability::Updatable,
        default: OptionDefault::None,
        visibility: OptionVisibility::Public,
        critical: false,
        description: || {
            format!(
                "The most bytes that readahead fetches from the object store in front of a \
                 sequential reader of the topic, in bytes or a byte-size string (e.g. 1 MiB). \
                 0 turns readahead off, otherwise at least {} KiB, and at most one part in {} \
                 of a positive read_cache_size that the topic sets. A partition reads ahead at most one \
                 part in {} of its share of read_cache_size. Overrides [tiered_storage] \
                 read_ahead. An update can change it but not reset it. Unset, each node \
                 applies its server setting of the same name",
                TOPIC_READ_AHEAD_MIN / 1024,
                READ_AHEAD_CACHE_SHARE,
                READ_AHEAD_CACHE_SHARE
            )
        },
    },
    OptionDescriptor {
        key: OptionKey::ShadowOrigin,
        scopes: STREAM_ONLY,
        kind: HeaderKind::String,
        storage: OptionStorage::Computed,
        mutability: OptionMutability::ReadOnly,
        default: OptionDefault::None,
        visibility: OptionVisibility::ReadOnly,
        critical: false,
        description: || {
            "The geo origin of a shadow stream: the datacenter whose geo topics it serves,              read-only. Absent on every other stream"
                .to_owned()
        },
    },
    OptionDescriptor {
        key: OptionKey::CriticalKeys,
        scopes: ALL_SCOPES,
        kind: HeaderKind::String,
        storage: OptionStorage::Map,
        mutability: OptionMutability::CreateOnly,
        default: OptionDefault::None,
        visibility: OptionVisibility::Internal,
        critical: false,
        description: || {
            "Sorted comma-separated names of stored keys a node must understand before \
             serving the resource"
                .to_owned()
        },
    },
];

/// One option key's catalog entry.
pub struct OptionDescriptor {
    pub key: OptionKey,
    pub scopes: &'static [OptionsScope],
    /// Canonical kind: what admission stores whatever kind the client sent.
    pub kind: HeaderKind,
    pub storage: OptionStorage,
    pub mutability: OptionMutability,
    pub default: OptionDefault,
    pub visibility: OptionVisibility,
    /// A node that does not understand the key must not serve the resource.
    pub critical: bool,
    pub description: fn() -> String,
}

/// Where a key's value lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionStorage {
    /// In the resource's options map.
    Map,
    /// In a typed, indexed field of the resource, such as its name.
    Column,
    /// Nowhere: computed when the resource is read.
    Computed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionMutability {
    CreateOnly,
    Updatable,
    /// A boolean that a create sets either way and an update only turns on.
    EnableOnly,
    ReadOnly,
}

#[derive(Clone, Copy)]
pub enum OptionDefault {
    None,
    Const(fn() -> Result<HeaderValue, IggyError>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionVisibility {
    /// Accepted from clients and returned on reads.
    Public,
    /// Accepted from clients, never returned.
    Secret,
    /// Written by the server, never accepted from clients, never returned.
    Internal,
    /// Computed by the server on reads, never accepted from clients.
    ReadOnly,
}

/// Which command an options block arrived on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OptionOperation {
    Create,
    Update,
}

/// Who chose a stream's at-rest key, as reported on reads.
#[derive(
    Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Display, EnumString, IntoStaticStr,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum StreamEncryptionSource {
    /// The client sent the key.
    Stream,
    /// The server generated the key.
    Server,
    /// Stored unencrypted.
    None,
}

/// The fixed columns a create carries or an update patches.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct OptionColumns {
    pub name: Option<String>,
    pub username: Option<String>,
    pub status: Option<UserStatus>,
}

/// What admission may know about the resource beyond the request itself.
#[derive(Debug, Clone, Default)]
pub struct OptionAdmissionContext {
    /// The resource's stored options, for an update's capacity check.
    pub current: Option<ResourceOptions>,
    /// The create command's own fixed fields.
    pub create_columns: OptionColumns,
}

/// An options block that passed admission, in canonical kinds.
#[derive(Clone, Default, PartialEq)]
pub struct AdmittedOptions {
    /// Map keys to set, explicit and canonical. Zero sentinels that mean "use
    /// the default" are dropped, so they leave the stored value alone. A secret
    /// key holds the secret itself, so a caller done with the map erases it
    /// with [`super::erase_options`].
    pub explicit: ResourceOptions,
    /// Map keys to reset to their defaults.
    pub reset: Vec<OptionKey>,
    /// Column values the update sets, or the create's validated columns.
    pub columns: OptionColumns,
}

impl Debug for AdmittedOptions {
    /// Prints secret values as `<redacted>`.
    fn fmt(&self, formatter: &mut Formatter<'_>) -> std::fmt::Result {
        let explicit: BTreeMap<String, &dyn Debug> = self
            .explicit
            .iter()
            .map(|(key, option)| {
                let secret = OptionKey::try_from(key)
                    .is_ok_and(|known| known.descriptor().visibility != OptionVisibility::Public);
                let shown: &dyn Debug = if secret { &"<redacted>" } else { &option.value };
                (String::from_utf8_lossy(key.as_bytes()).into_owned(), shown)
            })
            .collect();
        formatter
            .debug_struct("AdmittedOptions")
            .field("explicit", &explicit)
            .field("reset", &self.reset)
            .field("columns", &self.columns)
            .finish()
    }
}

impl From<StreamKeyOrigin> for StreamEncryptionSource {
    fn from(origin: StreamKeyOrigin) -> Self {
        match origin {
            StreamKeyOrigin::Client => Self::Stream,
            StreamKeyOrigin::Server => Self::Server,
        }
    }
}

impl OptionKey {
    /// This key's catalog entry.
    #[must_use]
    pub fn descriptor(self) -> &'static OptionDescriptor {
        &CATALOG[self as usize]
    }
}

impl OptionDescriptor {
    #[must_use]
    pub fn applies_to(&self, scope: OptionsScope) -> bool {
        self.scopes.contains(&scope)
    }

    #[must_use]
    pub fn is_updatable(&self) -> bool {
        matches!(
            self.mutability,
            OptionMutability::Updatable | OptionMutability::EnableOnly
        )
    }

    /// An update may reset only a mutable map key with a default. A default
    /// alone does not make a create-only setting resettable, and a reset of
    /// an enable-only key would turn it off.
    #[must_use]
    pub fn is_resettable(&self) -> bool {
        self.mutability == OptionMutability::Updatable
            && self.storage == OptionStorage::Map
            && matches!(self.default, OptionDefault::Const(_))
    }

    /// Whether `DescribeOptions` lists this key. Internal keys are the
    /// server's bookkeeping and stay out of the catalog clients see.
    #[must_use]
    pub fn is_described(&self) -> bool {
        self.visibility != OptionVisibility::Internal
    }

    /// The `DescribeOptions` flag byte.
    #[must_use]
    pub fn flags(&self) -> u8 {
        let mut flags = 0;
        if self.is_updatable() {
            flags |= OPTION_FLAG_UPDATABLE;
        }
        if self.is_resettable() {
            flags |= OPTION_FLAG_RESETTABLE;
        }
        if self.visibility == OptionVisibility::Secret {
            flags |= OPTION_FLAG_SECRET;
        }
        if self.visibility == OptionVisibility::ReadOnly {
            flags |= OPTION_FLAG_READ_ONLY;
        }
        if self.critical {
            flags |= OPTION_FLAG_CRITICAL;
        }
        flags
    }

    /// The key's default in its canonical kind, or `None` without one.
    ///
    /// # Errors
    ///
    /// Propagates a default that does not fit a header value, which the
    /// catalog tests rule out.
    pub fn default_value(&self) -> Result<Option<HeaderValue>, IggyError> {
        match self.default {
            OptionDefault::None => Ok(None),
            OptionDefault::Const(default) => default().map(Some),
        }
    }
}

/// Catalog entries valid in `scope`, in catalog order.
pub fn descriptors_for(scope: OptionsScope) -> impl Iterator<Item = &'static OptionDescriptor> {
    CATALOG
        .iter()
        .filter(move |descriptor| descriptor.applies_to(scope))
}

/// The catalog default of every map key in `scope` that `explicit` does not
/// set, as derived entries, so a create stores a concrete value for each.
///
/// A geo topic's values differ from the catalog's: its partition resize
/// policy is `grow_only`, it has the `geo` mode unless `explicit` names one, and its mode
/// can fix both of [`Durability::KEYS`], which [`drop_options_fixed_by_type`]
/// removed from `explicit`.
///
/// # Errors
///
/// Propagates a default that does not fit a header value, which the catalog
/// tests rule out.
pub fn derived_defaults(
    scope: OptionsScope,
    explicit: &ResourceOptions,
) -> Result<ResourceOptions, IggyError> {
    let mut derived = ResourceOptions::new();
    let topic = if scope == OptionsScope::Topic {
        TopicCreateOptions::from_resource_options(explicit)
    } else {
        TopicCreateOptions::default()
    };
    let geo = topic.is_geo();
    let fixed_durability = topic
        .fixed_durability()
        .map(|durability| durability.encode())
        .transpose()?;
    for descriptor in
        descriptors_for(scope).filter(|descriptor| descriptor.storage == OptionStorage::Map)
    {
        let key = HeaderKey::from(descriptor.key);
        if explicit.contains_key(&key) {
            continue;
        }
        let default = match descriptor.key {
            OptionKey::PartitionResizePolicy if geo => {
                Some(PartitionResizePolicy::GrowOnly.encode()?)
            }
            key if fixed_durability.is_some() && Durability::KEYS.contains(&key) => {
                fixed_durability.clone()
            }
            OptionKey::GeoMode if geo => Some(GeoMode::Geo.encode()?),
            _ => descriptor.default_value()?,
        };
        if let Some(default) = default {
            derived.insert(key, OptionValue::derived(default));
        }
    }
    Ok(derived)
}

/// Remove from a topic create's explicit block the keys that the topic's type
/// and mode fix, so [`derived_defaults`] stores their fixed values as derived.
/// Returns whether it removed any.
///
/// A geo topic in the `geo` mode has no durability choice, for its messages
/// or its consumer offsets. Every client sends both keys on a create,
/// `replicated` unless told otherwise, so they are ignored rather than
/// refused.
pub fn drop_options_fixed_by_type(explicit: &mut ResourceOptions) -> bool {
    if TopicCreateOptions::from_resource_options(explicit)
        .fixed_durability()
        .is_none()
    {
        return false;
    }
    let mut dropped = false;
    for key in Durability::KEYS {
        dropped |= explicit.remove(&HeaderKey::from(key)).is_some();
    }
    dropped
}

/// Resolve a topic's stored options, after storing the durability that its
/// mode fixes, if it fixes one, as the derived entry of each of
/// [`Durability::KEYS`], which its partitions and every read of it take.
///
/// A topic created before its mode fixed them holds another value in a
/// snapshot or in the log, so this runs whenever a topic's options are
/// loaded, not only on a create. `shadow` is the mode of the peer's topic
/// for a topic of a shadow stream, which is stored as a normal topic.
#[must_use]
pub fn store_fixed_durability(
    options: &mut ResourceOptions,
    shadow: Option<GeoMode>,
) -> TopicResolvedOptions {
    let mut resolved = TopicResolvedOptions::from(&*options);
    let Some(durability) = shadow
        .or(resolved.geo_mode)
        .and_then(GeoMode::fixed_durability)
    else {
        return resolved;
    };
    for key in Durability::KEYS {
        options.insert(
            HeaderKey::from(key),
            OptionValue::derived(HeaderValue::from(durability)),
        );
    }
    resolved.runtime.durability = durability;
    resolved.runtime.consumer_offset_durability = durability;
    resolved
}

/// Validate and canonicalize a create or update options block.
///
/// Checks run in a fixed order so every transport and SDK observes the same
/// error category for the same request:
///
/// 1. `InvalidCommand`: a name repeated across set and reset, a repeated reset
///    name, an update with nothing to change, a reset on a create.
/// 2. `UnsupportedOptionKey`: a key outside the catalog or outside `scope`.
/// 3. `ReadOnlyOption`: an internal or read-only key.
/// 4. `OptionNotUpdatable`: a create-only key in an update's set or reset, an
///    enable-only key that an update resets or sets to false, or any key of an
///    update to a geo topic other than its durations and its read cache
///    settings, as it keeps its name and its other options. The geo rule runs
///    only when `context` holds the topic's stored options.
/// 5. `OptionNotResettable`: a reset of a column or of a key without default.
/// 6. Value errors: a column inside a create block is `InvalidOptionValue`,
///    column values keep their own errors, other keys `InvalidOptionValue`,
///    except a well-formed `replication_factor` out of range, which is
///    `InvalidReplicationFactor`. A duration of a geo topic in an update to a
///    normal topic is `InvalidOptionValue`, when `context` holds the stored
///    options.
/// 7. `InvalidCommand`: an update that changes nothing once its zero
///    sentinels are dropped.
/// 8. `OptionsBlockTooLarge`: the resulting map exceeds the block limits.
///
/// A topic create's explicit block loses the keys its type fixes: see
/// [`drop_options_fixed_by_type`].
///
/// # Errors
///
/// As listed above.
pub fn admit(
    scope: OptionsScope,
    operation: OptionOperation,
    block: &WireOptions,
    reset: &[String],
    context: &OptionAdmissionContext,
) -> Result<AdmittedOptions, IggyError> {
    let mut reset_names = BTreeSet::new();
    for name in reset {
        if !reset_names.insert(name.as_str()) {
            return Err(IggyError::InvalidCommand);
        }
    }
    let entries: Vec<WireUserHeaderEntry<'_>> = block.into_iter().collect();
    let mut set_names = Vec::with_capacity(entries.len());
    for entry in &entries {
        // Wire validation already enforced UTF-8 string keys.
        let name = std::str::from_utf8(entry.key).map_err(|_| IggyError::InvalidCommand)?;
        if reset_names.contains(name) {
            return Err(IggyError::InvalidCommand);
        }
        set_names.push(name);
    }
    match operation {
        OptionOperation::Create if !reset.is_empty() => return Err(IggyError::InvalidCommand),
        OptionOperation::Update if entries.is_empty() && reset.is_empty() => {
            return Err(IggyError::InvalidCommand);
        }
        _ => {}
    }

    let set_keys = set_names
        .iter()
        .map(|name| scoped_key(scope, name))
        .collect::<Result<Vec<_>, _>>()?;
    let reset_keys = reset
        .iter()
        .map(|name| scoped_key(scope, name))
        .collect::<Result<Vec<_>, _>>()?;
    let all_keys = || set_keys.iter().chain(reset_keys.iter()).copied();

    if let Some(key) = all_keys().find(|key| {
        matches!(
            key.descriptor().visibility,
            OptionVisibility::Internal | OptionVisibility::ReadOnly
        )
    }) {
        return Err(IggyError::ReadOnlyOption(key.to_string()));
    }
    if operation == OptionOperation::Update
        && let Some(key) = all_keys().find(|key| !key.descriptor().is_updatable())
    {
        return Err(IggyError::OptionNotUpdatable(key.to_string()));
    }
    // Only a caller that read the stored map knows the topic is geo. Apply
    // refuses the patch again for a caller that did not.
    let stored_geo = (operation == OptionOperation::Update && scope == OptionsScope::Topic)
        .then_some(context.current.as_ref())
        .flatten()
        .map(|current| TopicCreateOptions::from_resource_options(current).is_geo());
    if stored_geo == Some(true)
        && let Some(key) = all_keys().find(|key| !key.is_geo_updatable())
    {
        return Err(IggyError::OptionNotUpdatable(key.to_string()));
    }
    if let Some(key) = reset_keys
        .iter()
        .find(|key| key.descriptor().mutability == OptionMutability::EnableOnly)
    {
        return Err(IggyError::OptionNotUpdatable(key.to_string()));
    }
    if let Some(key) = reset_keys
        .iter()
        .find(|key| !key.descriptor().is_resettable())
    {
        return Err(IggyError::OptionNotResettable(key.to_string()));
    }
    if operation == OptionOperation::Create
        && let Some(key) = set_keys
            .iter()
            .find(|key| key.descriptor().storage == OptionStorage::Column)
    {
        return Err(invalid(*key));
    }

    let mut columns = match operation {
        OptionOperation::Create => validated_create_columns(scope, &context.create_columns)?,
        OptionOperation::Update => OptionColumns::default(),
    };
    let mut explicit = ResourceOptions::new();
    for (key, entry) in set_keys.iter().zip(&entries) {
        let decoded = match key.descriptor().storage {
            OptionStorage::Column => decode_column(scope, *key, entry, &mut columns),
            OptionStorage::Map => canonical_value(*key, entry).and_then(|value| {
                let Some(value) = value else {
                    return Ok(());
                };
                if operation == OptionOperation::Update
                    && key.descriptor().mutability == OptionMutability::EnableOnly
                    && value.as_bool().is_ok_and(|enabled| !enabled)
                {
                    return Err(IggyError::OptionNotUpdatable(key.to_string()));
                }
                explicit.insert(HeaderKey::from(*key), OptionValue::explicit(value));
                Ok(())
            }),
            OptionStorage::Computed => Err(IggyError::ReadOnlyOption(key.to_string())),
        };
        if let Err(error) = decoded {
            erase_options(explicit);
            return Err(error);
        }
    }
    if stored_geo == Some(false)
        && let Some(key) = set_keys.iter().find(|key| key.is_geo_duration())
    {
        erase_options(explicit);
        return Err(invalid(*key));
    }
    if operation == OptionOperation::Update
        && explicit.is_empty()
        && reset_keys.is_empty()
        && columns == OptionColumns::default()
    {
        return Err(IggyError::InvalidCommand);
    }
    if operation == OptionOperation::Create && scope == OptionsScope::Topic {
        drop_options_fixed_by_type(&mut explicit);
    }
    if let Err(error) = check_block_size(context.current.as_ref(), &reset_keys, &explicit) {
        erase_options(explicit);
        return Err(error);
    }

    Ok(AdmittedOptions {
        explicit,
        reset: reset_keys,
        columns,
    })
}

impl AdmittedOptions {
    /// The map `current` becomes once this update applies: each reset key at
    /// its catalog default, each set key at its admitted value. For rules
    /// that span keys, which need the values this update leaves alone.
    ///
    /// # Errors
    ///
    /// Propagates a default that does not fit a header value, which the
    /// catalog tests rule out.
    pub fn patched(&self, current: &ResourceOptions) -> Result<ResourceOptions, IggyError> {
        let mut patched = current.clone();
        for key in &self.reset {
            if let Some(default) = key.descriptor().default_value()? {
                patched.insert(HeaderKey::from(*key), OptionValue::derived(default));
            }
        }
        patched.extend(self.explicit.clone());
        Ok(patched)
    }
}

/// The canonical value of one map key, or `None` for a zero sentinel that
/// means "use the default" and therefore sets nothing. A secret key's value
/// is the secret itself, for the caller to erase.
///
/// # Errors
///
/// `InvalidOptionValue` naming `key` when the value does not decode or
/// breaks a per-key bound. `InvalidEncryptionKey` for a malformed stream key.
pub fn canonical_value(
    key: OptionKey,
    entry: &WireUserHeaderEntry<'_>,
) -> Result<Option<HeaderValue>, IggyError> {
    let value = match key {
        OptionKey::CompressionAlgorithm => CompressionAlgorithm::decode(key, entry)?.encode()?,
        OptionKey::MessageExpiry | OptionKey::SegmentMaxAge | OptionKey::LocalRetentionAge => {
            let expiry = IggyExpiry::decode(key, entry)?;
            if expiry == IggyExpiry::ServerDefault {
                return Ok(None);
            }
            expiry.encode()?
        }
        OptionKey::MaxTopicSize | OptionKey::LocalRetentionSize => {
            let size = MaxTopicSize::decode(key, entry)?;
            if size == MaxTopicSize::ServerDefault {
                return Ok(None);
            }
            size.encode()?
        }
        OptionKey::SegmentSize | OptionKey::SizeOfMessagesRequiredToSave => {
            let size = IggyByteSize::decode(key, entry)?;
            if size.as_bytes_u64() == 0 {
                return Ok(None);
            }
            size.encode()?
        }
        OptionKey::Durability | OptionKey::ConsumerOffsetDurability => {
            Durability::decode(key, entry)?.encode()?
        }
        OptionKey::PartitionResizePolicy => PartitionResizePolicy::decode(key, entry)?.encode()?,
        OptionKey::MessagesRequiredToSave | OptionKey::ReplicationFactor => {
            u32::decode(key, entry)?.encode()?
        }
        OptionKey::PreallocateSegments | OptionKey::TieredStorage => {
            bool::decode(key, entry)?.encode()?
        }
        OptionKey::TopicType => TopicType::decode(key, entry)?.encode()?,
        OptionKey::GeoMode => GeoMode::decode(key, entry)?.encode()?,
        OptionKey::FreshUploadInterval
        | OptionKey::ConsumerOffsetUploadInterval
        | OptionKey::PositionsPublishInterval
        | OptionKey::TombstoneGrace
        | OptionKey::PositionsResumeTimeout
        | OptionKey::LongTermRewriteMaxInterval => IggyDuration::decode(key, entry)?.encode()?,
        // Zero is a value here, the setting turned off, not a sentinel.
        OptionKey::ReadCacheSize | OptionKey::ReadAhead => {
            IggyByteSize::decode(key, entry)?.encode()?
        }
        OptionKey::EncryptionKey => {
            HeaderValue::try_from(stream_key_from_entry(entry)?.as_bytes().as_slice())?
        }
        OptionKey::Name
        | OptionKey::Username
        | OptionKey::Status
        | OptionKey::EncryptionKeyWrapped
        | OptionKey::EncryptionKeySource
        | OptionKey::EncryptionKeyFingerprint
        | OptionKey::EncryptionKekFingerprint
        | OptionKey::ShadowOrigin
        | OptionKey::CriticalKeys => return Err(invalid(key)),
    };
    Ok(Some(value))
}

/// The stream key a create block carries: 32 raw bytes, or their canonical
/// standard padded base64 as a string.
///
/// # Errors
///
/// `InvalidEncryptionKey` for any other kind, length or encoding.
pub fn stream_key_from_entry(
    entry: &WireUserHeaderEntry<'_>,
) -> Result<StreamEncryptionKey, IggyError> {
    match HeaderKind::from_code(entry.value_kind.0) {
        Ok(HeaderKind::Raw) => StreamEncryptionKey::try_from(entry.value),
        Ok(HeaderKind::String) => std::str::from_utf8(entry.value)
            .map_err(|_| IggyError::InvalidEncryptionKey)?
            .parse(),
        _ => Err(IggyError::InvalidEncryptionKey),
    }
}

/// Add the origin of a shadow stream to the options that a read of it
/// returns, as a derived entry.
///
/// # Errors
///
/// `InvalidFormat` when `origin` is no header value, which no origin that
/// the server accepts is.
pub fn project_shadow_origin(public: &mut ResourceOptions, origin: &str) -> Result<(), IggyError> {
    public.insert(
        HeaderKey::from(OptionKey::ShadowOrigin),
        OptionValue::derived(HeaderValue::try_from(origin)?),
    );
    Ok(())
}

/// Report a topic of a shadow stream as the geo topic it shadows, with the
/// peer's `geo_mode` and the `grow_only` policy of every geo topic, as
/// derived entries. The topic is stored as a normal
/// topic, so this cluster runs none of a geo topic's write path for it.
///
/// The durability that the mode fixes is not added here: the stored options
/// hold it (see [`store_fixed_durability`]), so a read reports the value the
/// topic's partitions run with.
///
/// # Errors
///
/// `InvalidFormat` when a value does not encode, which no topic type or mode
/// does.
pub fn project_shadow_topic(
    public: &mut ResourceOptions,
    geo_mode: GeoMode,
) -> Result<(), IggyError> {
    public.insert(
        HeaderKey::from(OptionKey::TopicType),
        OptionValue::derived(TopicType::Geo.encode()?),
    );
    public.insert(
        HeaderKey::from(OptionKey::GeoMode),
        OptionValue::derived(geo_mode.encode()?),
    );
    public.insert(
        HeaderKey::from(OptionKey::PartitionResizePolicy),
        OptionValue::derived(PartitionResizePolicy::GrowOnly.encode()?),
    );
    Ok(())
}

/// The options a read returns: public map keys by provenance, unknown keys
/// this build stores without understanding, and the stream's encryption
/// projections as derived entries.
///
/// The projections come from the stored wrap set alone, so every node answers
/// the same for the same stream state. A cached create reply keeps the
/// create-time projections, so its KEK fingerprints predate any later rewrap.
///
/// # Errors
///
/// `UnsupportedCriticalOption` when the resource holds critical state this
/// build cannot interpret. Its values are never echoed then.
pub fn public_options(
    scope: OptionsScope,
    stored: &ResourceOptions,
) -> Result<ResourceOptions, IggyError> {
    let wrap_set = critical_wrap_set(stored)?;
    let mut public = ResourceOptions::new();
    for (key, value) in stored {
        let returned = OptionKey::try_from(key).map_or(true, |known| {
            let descriptor = known.descriptor();
            descriptor.visibility == OptionVisibility::Public
                && descriptor.storage == OptionStorage::Map
        });
        if returned {
            public.insert(key.clone(), value.clone());
        }
    }
    if scope == OptionsScope::Stream {
        let mut project = |key: OptionKey, text: &str| -> Result<(), IggyError> {
            public.insert(
                HeaderKey::from(key),
                OptionValue::derived(HeaderValue::try_from(text)?),
            );
            Ok(())
        };
        match wrap_set {
            Some(set) => {
                let source: &'static str = StreamEncryptionSource::from(set.origin()).into();
                project(OptionKey::EncryptionKeySource, source)?;
                project(OptionKey::EncryptionKeyFingerprint, &set.key_fingerprint())?;
                project(
                    OptionKey::EncryptionKekFingerprint,
                    &set.kek_fingerprints().join(","),
                )?;
            }
            None => {
                let source: &'static str = StreamEncryptionSource::None.into();
                project(OptionKey::EncryptionKeySource, source)?;
            }
        }
    }
    Ok(public)
}

/// The stream's stored wrap set, if the stream is encrypted.
///
/// # Errors
///
/// `UnsupportedCriticalOption` for a set this build cannot read.
pub fn stream_wrap_set(stored: &ResourceOptions) -> Result<Option<WrapSet>, IggyError> {
    stored
        .get(&HeaderKey::from(OptionKey::EncryptionKeyWrapped))
        .map(|option| WrapSet::try_from(option.value.as_bytes()))
        .transpose()
}

/// The canonical `critical_keys` marker naming `keys`.
///
/// # Errors
///
/// `InvalidOptionValue` when the list is empty or does not fit the marker.
pub fn critical_keys_marker(keys: &[OptionKey]) -> Result<HeaderValue, IggyError> {
    let names: BTreeSet<&'static str> = keys.iter().map(|key| (*key).into()).collect();
    let marker = names.into_iter().collect::<Vec<_>>().join(",");
    if marker.is_empty() || marker.len() > CRITICAL_KEYS_MAX_LENGTH {
        return Err(invalid(OptionKey::CriticalKeys));
    }
    HeaderValue::try_from(marker.as_str())
}

/// Refuse stored state this build must understand but cannot.
///
/// A malformed marker, a listed key this build does not know as critical, a
/// listed key missing from the map, and a wrapped key in an unknown envelope
/// version all fail. A wrapped key is critical even when no marker names it.
///
/// # Errors
///
/// `UnsupportedCriticalOption` naming the offending key.
pub fn check_critical_options(stored: &ResourceOptions) -> Result<(), IggyError> {
    critical_wrap_set(stored).map(|_| ())
}

/// [`check_critical_options`], returning the stream's wrap set it parsed so a
/// caller that needs the set reads it once.
///
/// # Errors
///
/// As [`check_critical_options`].
pub(super) fn critical_wrap_set(stored: &ResourceOptions) -> Result<Option<WrapSet>, IggyError> {
    if let Some(marker) = stored.get(&HeaderKey::from(OptionKey::CriticalKeys)) {
        let names = parse_critical_marker(&marker.value)?;
        for name in names {
            let known = name
                .parse::<OptionKey>()
                .ok()
                .filter(|key| key.descriptor().critical)
                .ok_or_else(|| IggyError::UnsupportedCriticalOption(key_preview(name)))?;
            if !stored.contains_key(&HeaderKey::from(known)) {
                return Err(IggyError::UnsupportedCriticalOption(name.to_owned()));
            }
        }
    }
    stream_wrap_set(stored)
}

/// A string key in `scope`, or `UnsupportedOptionKey`.
fn scoped_key(scope: OptionsScope, name: &str) -> Result<OptionKey, IggyError> {
    name.parse::<OptionKey>()
        .ok()
        .filter(|key| key.descriptor().applies_to(scope))
        .ok_or_else(|| IggyError::UnsupportedOptionKey(key_preview(name)))
}

/// Refuse a resulting map past the block limits: `current` with `reset_keys`
/// at their defaults and `explicit` set. The size is summed over the three
/// maps, so no value is cloned or encoded to measure it.
fn check_block_size(
    current: Option<&ResourceOptions>,
    reset_keys: &[OptionKey],
    explicit: &ResourceOptions,
) -> Result<(), IggyError> {
    let mut defaults = ResourceOptions::new();
    for key in reset_keys {
        if let Some(default) = key.descriptor().default_value()? {
            defaults.insert(HeaderKey::from(*key), OptionValue::derived(default));
        }
    }
    let kept = current
        .into_iter()
        .flatten()
        .filter(|(key, _)| !defaults.contains_key(*key) && !explicit.contains_key(*key));
    let reset = defaults
        .iter()
        .filter(|(key, _)| !explicit.contains_key(*key));
    options_block_size(kept.chain(reset).chain(explicit)).map(|_| ())
}

fn validated_create_columns(
    scope: OptionsScope,
    columns: &OptionColumns,
) -> Result<OptionColumns, IggyError> {
    if let Some(name) = &columns.name {
        validate_name(scope, name)?;
    }
    if let Some(username) = &columns.username {
        validate_username(username)?;
    }
    Ok(columns.clone())
}

fn decode_column(
    scope: OptionsScope,
    key: OptionKey,
    entry: &WireUserHeaderEntry<'_>,
    columns: &mut OptionColumns,
) -> Result<(), IggyError> {
    let text = (entry.value_kind == WireHeaderKind(HeaderKind::String.as_code()))
        .then(|| std::str::from_utf8(entry.value).ok())
        .flatten();
    match key {
        OptionKey::Name => {
            let name = text.ok_or_else(|| name_error(scope))?;
            validate_name(scope, name)?;
            columns.name = Some(name.to_owned());
        }
        OptionKey::Username => {
            let username = text.ok_or(IggyError::InvalidUsername)?;
            validate_username(username)?;
            columns.username = Some(username.to_owned());
        }
        OptionKey::Status => {
            columns.status = Some(
                text.ok_or(IggyError::InvalidUserStatus)?
                    .parse()
                    .map_err(|_| IggyError::InvalidUserStatus)?,
            );
        }
        _ => return Err(invalid(key)),
    }
    Ok(())
}

fn validate_name(scope: OptionsScope, name: &str) -> Result<(), IggyError> {
    if name.is_empty() || name.len() > MAX_RESOURCE_NAME_LENGTH {
        return Err(name_error(scope));
    }
    Ok(())
}

fn validate_username(username: &str) -> Result<(), IggyError> {
    if !(MIN_USERNAME_LENGTH..=MAX_USERNAME_LENGTH).contains(&username.len()) {
        return Err(IggyError::InvalidUsername);
    }
    Ok(())
}

const fn name_error(scope: OptionsScope) -> IggyError {
    match scope {
        OptionsScope::Topic => IggyError::InvalidTopicName,
        OptionsScope::Stream | OptionsScope::User => IggyError::InvalidStreamName,
    }
}

fn parse_critical_marker(value: &HeaderValue) -> Result<Vec<&str>, IggyError> {
    let malformed = || IggyError::UnsupportedCriticalOption(OptionKey::CriticalKeys.to_string());
    if value.kind() != HeaderKind::String || value.as_bytes().len() > CRITICAL_KEYS_MAX_LENGTH {
        return Err(malformed());
    }
    let text = std::str::from_utf8(value.as_bytes()).map_err(|_| malformed())?;
    let names: Vec<&str> = text.split(',').collect();
    let well_formed = names.iter().all(|name| {
        !name.is_empty()
            && name
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    });
    if !well_formed || names.windows(2).any(|pair| pair[0] >= pair[1]) {
        return Err(malformed());
    }
    Ok(names)
}

fn key_preview(key: &str) -> String {
    key.chars().take(ERROR_KEY_PREVIEW_LENGTH).collect()
}

#[cfg(test)]
mod tests {
    use super::super::{OptionsProvenance, TopicReadCache, topic_option_keys};
    use super::*;
    use crate::wire_conversions::resource_options_to_wire;
    use std::str::FromStr;
    use strum::IntoEnumIterator;

    #[test]
    fn given_catalog_when_listing_keys_should_never_name_the_reset_field() {
        assert!(
            OptionKey::iter().all(|key| key.to_string() != crate::RESET_FIELD),
            "an option named `reset` would collide with the HTTP update body"
        );
    }

    #[test]
    fn given_secret_catalog_key_when_describing_should_be_create_only() {
        // No update path wraps a secret, so an updatable one would be stored in
        // the clear.
        for descriptor in CATALOG
            .iter()
            .filter(|descriptor| descriptor.visibility == OptionVisibility::Secret)
        {
            assert_eq!(
                descriptor.mutability,
                OptionMutability::CreateOnly,
                "{} is a secret",
                descriptor.key
            );
        }
    }

    #[test]
    fn given_catalog_when_iterating_should_have_unique_scoped_descriptors() {
        assert_eq!(CATALOG.len(), OptionKey::iter().count());
        for (index, key) in OptionKey::iter().enumerate() {
            let descriptor = key.descriptor();
            assert_eq!(descriptor.key, key, "catalog row {index} out of order");
            assert!(!descriptor.scopes.is_empty(), "{key} has no scope");
            assert!(
                !(descriptor.description)().is_empty(),
                "{key} has no description"
            );
            if let Some(default) = descriptor.default_value().expect("default encodes") {
                assert_eq!(default.kind(), descriptor.kind, "{key} default kind");
            }
            match descriptor.visibility {
                OptionVisibility::ReadOnly => {
                    assert_eq!(descriptor.storage, OptionStorage::Computed, "{key}");
                }
                OptionVisibility::Public
                | OptionVisibility::Secret
                | OptionVisibility::Internal => {
                    assert_ne!(descriptor.storage, OptionStorage::Computed, "{key}");
                }
            }
            let header = HeaderKey::from(key);
            assert_eq!(OptionKey::try_from(&header), Ok(key));
            assert_eq!(OptionKey::from_str(&key.to_string()), Ok(key));
        }
        for (constant, key) in [
            (
                topic_option_keys::COMPRESSION_ALGORITHM,
                OptionKey::CompressionAlgorithm,
            ),
            (topic_option_keys::MESSAGE_EXPIRY, OptionKey::MessageExpiry),
            (topic_option_keys::MAX_TOPIC_SIZE, OptionKey::MaxTopicSize),
            (topic_option_keys::SEGMENT_SIZE, OptionKey::SegmentSize),
            (topic_option_keys::DURABILITY, OptionKey::Durability),
            (
                topic_option_keys::CONSUMER_OFFSET_DURABILITY,
                OptionKey::ConsumerOffsetDurability,
            ),
            (
                topic_option_keys::PARTITION_RESIZE_POLICY,
                OptionKey::PartitionResizePolicy,
            ),
            (
                topic_option_keys::MESSAGES_REQUIRED_TO_SAVE,
                OptionKey::MessagesRequiredToSave,
            ),
            (
                topic_option_keys::SIZE_OF_MESSAGES_REQUIRED_TO_SAVE,
                OptionKey::SizeOfMessagesRequiredToSave,
            ),
            (
                topic_option_keys::PREALLOCATE_SEGMENTS,
                OptionKey::PreallocateSegments,
            ),
            (
                topic_option_keys::REPLICATION_FACTOR,
                OptionKey::ReplicationFactor,
            ),
            (topic_option_keys::SEGMENT_MAX_AGE, OptionKey::SegmentMaxAge),
            (topic_option_keys::TIERED_STORAGE, OptionKey::TieredStorage),
            (
                topic_option_keys::LOCAL_RETENTION_AGE,
                OptionKey::LocalRetentionAge,
            ),
            (
                topic_option_keys::LOCAL_RETENTION_SIZE,
                OptionKey::LocalRetentionSize,
            ),
            (topic_option_keys::TOPIC_TYPE, OptionKey::TopicType),
            (topic_option_keys::GEO_MODE, OptionKey::GeoMode),
            (
                topic_option_keys::FRESH_UPLOAD_INTERVAL,
                OptionKey::FreshUploadInterval,
            ),
            (
                topic_option_keys::CONSUMER_OFFSET_UPLOAD_INTERVAL,
                OptionKey::ConsumerOffsetUploadInterval,
            ),
            (
                topic_option_keys::POSITIONS_PUBLISH_INTERVAL,
                OptionKey::PositionsPublishInterval,
            ),
            (
                topic_option_keys::TOMBSTONE_GRACE,
                OptionKey::TombstoneGrace,
            ),
            (
                topic_option_keys::POSITIONS_RESUME_TIMEOUT,
                OptionKey::PositionsResumeTimeout,
            ),
            (
                topic_option_keys::LONG_TERM_REWRITE_MAX_INTERVAL,
                OptionKey::LongTermRewriteMaxInterval,
            ),
            (topic_option_keys::READ_CACHE_SIZE, OptionKey::ReadCacheSize),
            (topic_option_keys::READ_AHEAD, OptionKey::ReadAhead),
        ] {
            assert_eq!(constant, key.to_string());
        }
        let resettable: Vec<OptionKey> = OptionKey::iter()
            .filter(|key| key.descriptor().is_resettable())
            .collect();
        assert_eq!(
            resettable,
            [
                OptionKey::MessageExpiry,
                OptionKey::MaxTopicSize,
                OptionKey::LocalRetentionAge,
                OptionKey::LocalRetentionSize,
            ]
        );
    }

    #[test]
    fn given_enable_only_option_when_creating_should_accept_on_and_off() {
        let key = OptionKey::TieredStorage;
        for enabled in [false, true] {
            let admitted = admit(
                OptionsScope::Topic,
                OptionOperation::Create,
                &block(&[(key, HeaderValue::from(enabled))]),
                &[],
                &OptionAdmissionContext::default(),
            )
            .unwrap();
            assert_eq!(
                admitted.explicit.get(&HeaderKey::from(key)),
                Some(&OptionValue::explicit(HeaderValue::from(enabled)))
            );
        }
    }

    #[test]
    fn given_enable_only_option_when_updating_should_accept_on_and_refuse_off() {
        let key = OptionKey::TieredStorage;
        let update = |options: &WireOptions, reset: &[String]| {
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                options,
                reset,
                &OptionAdmissionContext::default(),
            )
        };

        let admitted = update(&block(&[(key, HeaderValue::from(true))]), &[]).unwrap();
        assert_eq!(
            admitted.explicit.get(&HeaderKey::from(key)),
            Some(&OptionValue::explicit(HeaderValue::from(true)))
        );
        for off in [
            HeaderValue::from(false),
            HeaderValue::try_from("false").unwrap(),
        ] {
            assert_eq!(
                update(&block(&[(key, off)]), &[]),
                Err(IggyError::OptionNotUpdatable(key.to_string()))
            );
        }
        assert_eq!(
            update(&WireOptions::empty(), &[key.to_string()]),
            Err(IggyError::OptionNotUpdatable(key.to_string()))
        );
        let descriptor = key.descriptor();
        assert!(descriptor.is_updatable());
        assert!(!descriptor.is_resettable());
        assert_eq!(
            descriptor.flags(),
            OPTION_FLAG_UPDATABLE | OPTION_FLAG_CRITICAL
        );
    }

    #[test]
    fn given_topic_type_and_geo_mode_when_admitted_should_store_canonical_names() {
        for (key, sent, stored) in [
            (OptionKey::TopicType, "normal", "normal"),
            (OptionKey::TopicType, "GEO", "geo"),
            (OptionKey::GeoMode, "geo", "geo"),
            (OptionKey::GeoMode, "Geo_Tiered", "geo_tiered"),
        ] {
            let admitted = admit(
                OptionsScope::Topic,
                OptionOperation::Create,
                &block(&[(key, HeaderValue::try_from(sent).unwrap())]),
                &[],
                &OptionAdmissionContext::default(),
            )
            .unwrap();
            assert_eq!(
                admitted.explicit.get(&HeaderKey::from(key)),
                Some(&OptionValue::explicit(
                    HeaderValue::try_from(stored).unwrap()
                ))
            );
        }
        for (key, sent) in [
            (
                OptionKey::TopicType,
                HeaderValue::try_from("tiered").unwrap(),
            ),
            (OptionKey::TopicType, HeaderValue::from(true)),
            (OptionKey::GeoMode, HeaderValue::try_from("local").unwrap()),
            (OptionKey::GeoMode, HeaderValue::from(1u8)),
        ] {
            assert_eq!(
                canonical_value(key, &entry(key, &sent)),
                Err(IggyError::InvalidOptionValue(key.to_string()))
            );
        }
    }

    #[test]
    fn given_topic_type_and_geo_mode_when_updated_should_refuse_both() {
        for (key, value) in [(OptionKey::TopicType, "geo"), (OptionKey::GeoMode, "geo")] {
            let descriptor = key.descriptor();
            assert!(!descriptor.is_updatable());
            assert!(!descriptor.is_resettable());
            assert_eq!(descriptor.flags(), OPTION_FLAG_CRITICAL);
            assert_eq!(
                admit(
                    OptionsScope::Topic,
                    OptionOperation::Update,
                    &block(&[(key, HeaderValue::try_from(value).unwrap())]),
                    &[],
                    &OptionAdmissionContext::default(),
                ),
                Err(IggyError::OptionNotUpdatable(key.to_string()))
            );
            assert_eq!(
                admit(
                    OptionsScope::Topic,
                    OptionOperation::Update,
                    &WireOptions::empty(),
                    &[key.to_string()],
                    &OptionAdmissionContext::default(),
                ),
                Err(IggyError::OptionNotUpdatable(key.to_string()))
            );
        }
    }

    #[test]
    fn given_topic_type_when_deriving_defaults_should_store_normal_and_no_geo_mode() {
        let derived = derived_defaults(OptionsScope::Topic, &ResourceOptions::new()).unwrap();
        assert_eq!(
            derived.get(&HeaderKey::from(OptionKey::TopicType)),
            Some(&OptionValue::derived(
                HeaderValue::try_from("normal").unwrap()
            ))
        );
        assert!(!derived.contains_key(&HeaderKey::from(OptionKey::GeoMode)));
        for scope in [OptionsScope::Stream, OptionsScope::User] {
            for key in [OptionKey::TopicType, OptionKey::GeoMode] {
                assert!(!key.descriptor().applies_to(scope));
            }
        }
    }

    /// The defaults a topic create with the explicit `entries` derives.
    fn derived_for(entries: &[(OptionKey, &str)]) -> ResourceOptions {
        let explicit: ResourceOptions = entries
            .iter()
            .map(|(key, value)| {
                (
                    HeaderKey::from(*key),
                    OptionValue::explicit(HeaderValue::try_from(*value).unwrap()),
                )
            })
            .collect();
        derived_defaults(OptionsScope::Topic, &explicit).unwrap()
    }

    fn derived_entry(value: &str) -> Option<OptionValue> {
        Some(OptionValue::derived(HeaderValue::try_from(value).unwrap()))
    }

    #[test]
    fn given_a_geo_topic_when_deriving_defaults_should_store_the_geo_mode_and_grow_only_partitions()
    {
        let mode = HeaderKey::from(OptionKey::GeoMode);
        let policy = HeaderKey::from(OptionKey::PartitionResizePolicy);

        let geo = derived_for(&[(OptionKey::TopicType, "geo")]);
        assert_eq!(geo.get(&mode).cloned(), derived_entry("geo"));
        assert_eq!(geo.get(&policy).cloned(), derived_entry("grow_only"));
        assert!(!geo.contains_key(&HeaderKey::from(OptionKey::TopicType)));
        let named = derived_for(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo_tiered"),
            (OptionKey::PartitionResizePolicy, "grow_only"),
        ]);
        assert!(!named.contains_key(&mode));
        assert!(!named.contains_key(&policy));
        let normal = derived_for(&[(OptionKey::TopicType, "normal")]);
        assert!(!normal.contains_key(&mode));
        assert_eq!(normal.get(&policy).cloned(), derived_entry("mutable"));
    }

    #[test]
    fn given_a_topic_without_durability_when_deriving_defaults_should_derive_what_its_type_and_mode_set()
     {
        for geo in [
            derived_for(&[(OptionKey::TopicType, "geo")]),
            derived_for(&[(OptionKey::TopicType, "geo"), (OptionKey::GeoMode, "geo")]),
        ] {
            for key in Durability::KEYS {
                assert_eq!(
                    geo.get(&HeaderKey::from(key)).cloned(),
                    derived_entry("persisted"),
                    "{key}"
                );
            }
        }
        let tiered = ResourceOptions::from([(
            HeaderKey::from(OptionKey::TieredStorage),
            OptionValue::explicit(HeaderValue::from(true)),
        )]);
        for (case, derived) in [
            (
                "geo_tiered",
                derived_for(&[
                    (OptionKey::TopicType, "geo"),
                    (OptionKey::GeoMode, "geo_tiered"),
                ]),
            ),
            ("no type", derived_for(&[])),
            ("normal", derived_for(&[(OptionKey::TopicType, "normal")])),
            (
                "tiered",
                derived_defaults(OptionsScope::Topic, &tiered).unwrap(),
            ),
        ] {
            for key in Durability::KEYS {
                assert_eq!(
                    derived.get(&HeaderKey::from(key)).cloned(),
                    derived_entry("replicated"),
                    "{case} {key}"
                );
            }
        }
    }

    #[test]
    fn given_a_geo_create_naming_a_malformed_durability_when_admitted_should_refuse_it() {
        for key in Durability::KEYS {
            let entries = [
                (OptionKey::TopicType, HeaderValue::try_from("geo").unwrap()),
                (key, HeaderValue::try_from("fast").unwrap()),
            ];
            let result = admit(
                OptionsScope::Topic,
                OptionOperation::Create,
                &block(&entries),
                &[],
                &OptionAdmissionContext::default(),
            );
            assert_eq!(
                result.err(),
                Some(IggyError::InvalidOptionValue(key.to_string())),
                "{key}"
            );
        }
    }

    #[test]
    fn given_a_create_naming_a_durability_when_admitted_should_ignore_it_only_on_a_geo_topic_in_the_geo_mode()
     {
        let admitted = |entries: &[(OptionKey, &str)]| {
            let entries: Vec<(OptionKey, HeaderValue)> = entries
                .iter()
                .map(|(key, value)| (*key, HeaderValue::try_from(*value).unwrap()))
                .collect();
            admit(
                OptionsScope::Topic,
                OptionOperation::Create,
                &block(&entries),
                &[],
                &OptionAdmissionContext::default(),
            )
            .unwrap()
            .explicit
        };

        for named in ["replicated", "persisted"] {
            let durabilities = [
                (OptionKey::Durability, named),
                (OptionKey::ConsumerOffsetDurability, named),
            ];
            let with_durabilities = |entries: &[(OptionKey, &'static str)]| {
                admitted(&[entries, &durabilities[..]].concat())
            };
            for geo in [
                with_durabilities(&[(OptionKey::TopicType, "geo")]),
                with_durabilities(&[(OptionKey::TopicType, "geo"), (OptionKey::GeoMode, "geo")]),
            ] {
                let derived = derived_defaults(OptionsScope::Topic, &geo).unwrap();
                for key in Durability::KEYS {
                    let key = HeaderKey::from(key);
                    assert!(!geo.contains_key(&key), "{named} {key:?} is ignored");
                    assert_eq!(
                        derived.get(&key).cloned(),
                        derived_entry("persisted"),
                        "{named} {key:?}"
                    );
                }
            }
            for (case, kept) in [
                (
                    "geo_tiered",
                    with_durabilities(&[
                        (OptionKey::TopicType, "geo"),
                        (OptionKey::GeoMode, "geo_tiered"),
                    ]),
                ),
                ("no type", with_durabilities(&[])),
                (
                    "normal",
                    with_durabilities(&[(OptionKey::TopicType, "normal")]),
                ),
            ] {
                for key in Durability::KEYS {
                    assert_eq!(
                        kept.get(&HeaderKey::from(key)),
                        Some(&OptionValue::explicit(
                            HeaderValue::try_from(named).unwrap()
                        )),
                        "{case} keeps {named} {key}"
                    );
                }
            }
        }
    }

    #[test]
    fn given_stored_replicated_durabilities_when_storing_the_fixed_durability_should_replace_them_only_where_the_mode_fixes_them()
     {
        let stored = |entries: &[(OptionKey, &str)]| -> ResourceOptions {
            entries
                .iter()
                .chain(&[
                    (OptionKey::Durability, "replicated"),
                    (OptionKey::ConsumerOffsetDurability, "replicated"),
                ])
                .map(|(key, value)| {
                    (
                        HeaderKey::from(*key),
                        OptionValue::explicit(HeaderValue::try_from(*value).unwrap()),
                    )
                })
                .collect()
        };
        let geo = stored(&[(OptionKey::TopicType, "geo")]);
        let geo_tiered = stored(&[
            (OptionKey::TopicType, "geo"),
            (OptionKey::GeoMode, "geo_tiered"),
        ]);
        let normal = stored(&[]);

        for (case, mut options, shadow, fixed) in [
            ("geo", geo, None, true),
            ("geo_tiered", geo_tiered, None, false),
            ("normal", normal.clone(), None, false),
            ("shadow of geo", normal.clone(), Some(GeoMode::Geo), true),
            (
                "shadow of geo_tiered",
                normal,
                Some(GeoMode::GeoTiered),
                false,
            ),
        ] {
            let before = options.clone();
            let resolved = store_fixed_durability(&mut options, shadow);
            assert_eq!(
                resolved,
                TopicResolvedOptions::from(&options),
                "{case} resolves what it stores"
            );
            if let Some(geo_mode) = shadow {
                // A read of a shadow topic reports what is stored.
                project_shadow_topic(&mut options, geo_mode).unwrap();
                assert_eq!(
                    options
                        .get(&HeaderKey::from(OptionKey::PartitionResizePolicy))
                        .cloned(),
                    derived_entry("grow_only"),
                    "{case} reports the policy of a geo topic"
                );
            }
            for key in Durability::KEYS {
                let key = HeaderKey::from(key);
                let expected = if fixed {
                    derived_entry("persisted")
                } else {
                    before.get(&key).cloned()
                };
                assert_eq!(options.get(&key).cloned(), expected, "{case} {key:?}");
            }
        }
    }

    #[test]
    fn given_a_stored_geo_topic_when_admitting_an_update_should_refuse_any_key() {
        let stored = |topic_type: &str| OptionAdmissionContext {
            current: Some(
                [(
                    HeaderKey::from(OptionKey::TopicType),
                    OptionValue::explicit(HeaderValue::try_from(topic_type).unwrap()),
                )]
                .into(),
            ),
            create_columns: OptionColumns::default(),
        };
        let expiry = block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]);
        let rename = block(&[(OptionKey::Name, HeaderValue::try_from("renamed").unwrap())]);
        let reset = [OptionKey::MessageExpiry.to_string()];
        let update = |set: &WireOptions, reset: &[String], context: &OptionAdmissionContext| {
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                set,
                reset,
                context,
            )
            .map(|_| ())
        };

        let geo = stored("geo");
        for (set, reset, key) in [
            (&expiry, &[][..], OptionKey::MessageExpiry),
            (&WireOptions::empty(), &reset[..], OptionKey::MessageExpiry),
            (&rename, &[][..], OptionKey::Name),
        ] {
            assert_eq!(
                update(set, reset, &geo),
                Err(IggyError::OptionNotUpdatable(key.to_string()))
            );
        }
        assert_eq!(update(&expiry, &[], &stored("normal")), Ok(()));
        assert_eq!(
            update(&expiry, &[], &OptionAdmissionContext::default()),
            Ok(())
        );
    }

    #[test]
    fn given_a_stored_topic_when_admitting_an_update_should_take_the_read_cache_keys_of_any_type() {
        let stored = |topic_type: &str| OptionAdmissionContext {
            current: Some(
                [(
                    HeaderKey::from(OptionKey::TopicType),
                    OptionValue::explicit(HeaderValue::try_from(topic_type).unwrap()),
                )]
                .into(),
            ),
            create_columns: OptionColumns::default(),
        };
        let update = |set: &WireOptions, context: &OptionAdmissionContext| {
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                set,
                &[],
                context,
            )
            .map(|admitted| admitted.explicit)
        };
        let read_cache = block(&[
            (OptionKey::ReadCacheSize, HeaderValue::from(0u64)),
            (
                OptionKey::ReadAhead,
                HeaderValue::try_from("1 MiB").unwrap(),
            ),
        ]);
        let duration = block(&[(OptionKey::TombstoneGrace, HeaderValue::from(9u64))]);

        for context in [
            stored("geo"),
            stored("normal"),
            OptionAdmissionContext::default(),
        ] {
            let explicit = update(&read_cache, &context).expect("read cache keys are taken");
            assert_eq!(
                explicit.get(&HeaderKey::from(OptionKey::ReadCacheSize)),
                Some(&OptionValue::explicit(HeaderValue::from(0u64)))
            );
            assert_eq!(
                explicit.get(&HeaderKey::from(OptionKey::ReadAhead)),
                Some(&OptionValue::explicit(HeaderValue::from(1u64 << 20)))
            );
        }
        assert!(update(&duration, &stored("geo")).is_ok());
        assert_eq!(
            update(&duration, &stored("normal")),
            Err(IggyError::InvalidOptionValue(
                OptionKey::TombstoneGrace.to_string()
            )),
            "a normal topic still has no durations"
        );
        let beside_expiry = block(&[
            (OptionKey::ReadAhead, HeaderValue::from(1u64 << 20)),
            (OptionKey::MessageExpiry, HeaderValue::from(9u64)),
        ]);
        assert_eq!(
            update(&beside_expiry, &stored("geo")),
            Err(IggyError::OptionNotUpdatable(
                OptionKey::MessageExpiry.to_string()
            ))
        );
        assert!(update(&beside_expiry, &stored("normal")).is_ok());
    }

    #[test]
    fn given_read_cache_keys_when_described_should_be_updatable_topic_sizes_without_a_default() {
        for key in TopicReadCache::KEYS {
            let descriptor = key.descriptor();
            assert_eq!(descriptor.scopes, TOPIC_ONLY, "{key}");
            assert_eq!(descriptor.kind, HeaderKind::Uint64, "{key}");
            assert_eq!(descriptor.storage, OptionStorage::Map, "{key}");
            assert!(descriptor.is_updatable(), "{key}");
            assert!(!descriptor.is_resettable(), "{key}");
            assert_eq!(descriptor.flags(), OPTION_FLAG_UPDATABLE, "{key}");
            assert_eq!(descriptor.default_value(), Ok(None), "{key}");
            assert!(key.is_geo_updatable() && !key.is_geo_duration(), "{key}");
            assert_eq!(
                admit(
                    OptionsScope::Topic,
                    OptionOperation::Update,
                    &WireOptions::empty(),
                    &[key.to_string()],
                    &OptionAdmissionContext::default(),
                )
                .map(|_| ()),
                Err(IggyError::OptionNotResettable(key.to_string()))
            );
        }
    }

    #[test]
    fn given_unlimited_for_a_read_cache_key_when_canonicalizing_should_refuse_it() {
        for key in [OptionKey::ReadCacheSize, OptionKey::ReadAhead] {
            for unlimited in ["unlimited", "Unlimited"] {
                assert_eq!(
                    canonical_value(key, &entry(key, &HeaderValue::try_from(unlimited).unwrap())),
                    Err(IggyError::InvalidOptionValue(key.to_string())),
                    "{key} = {unlimited}"
                );
            }
        }
        let other = OptionKey::SizeOfMessagesRequiredToSave;
        assert!(
            canonical_value(
                other,
                &entry(other, &HeaderValue::try_from("unlimited").unwrap())
            )
            .is_ok(),
            "another byte-size key still reads it as 0"
        );
    }

    #[test]
    fn given_read_cache_values_when_canonicalizing_should_keep_zero_and_refuse_values_below_the_floor()
     {
        for (key, floor) in [
            (OptionKey::ReadCacheSize, TOPIC_READ_CACHE_SIZE_MIN),
            (OptionKey::ReadAhead, TOPIC_READ_AHEAD_MIN),
        ] {
            for kept in [0, floor, u64::MAX] {
                assert_eq!(
                    canonical_value(key, &entry(key, &HeaderValue::from(kept))),
                    Ok(Some(HeaderValue::from(kept))),
                    "{key} = {kept}"
                );
            }
            for refused in [
                HeaderValue::from(1u64),
                HeaderValue::from(floor - 1),
                HeaderValue::try_from("64 KiB").unwrap(),
                HeaderValue::from(true),
            ] {
                assert_eq!(
                    canonical_value(key, &entry(key, &refused)),
                    Err(IggyError::InvalidOptionValue(key.to_string())),
                    "{key} = {refused:?}"
                );
            }
            assert_eq!(
                canonical_value(key, &entry(key, &HeaderValue::try_from("16 MiB").unwrap())),
                Ok(Some(HeaderValue::from(16u64 << 20)))
            );
            for operation in [OptionOperation::Create, OptionOperation::Update] {
                let admitted = admit(
                    OptionsScope::Topic,
                    operation,
                    &block(&[(key, HeaderValue::try_from("0").unwrap())]),
                    &[],
                    &OptionAdmissionContext::default(),
                )
                .expect("zero is a value");
                assert_eq!(
                    admitted.explicit.get(&HeaderKey::from(key)),
                    Some(&OptionValue::explicit(HeaderValue::from(0u64))),
                    "{operation:?} keeps {key} = 0"
                );
            }
        }
        assert_eq!(TOPIC_READ_CACHE_SIZE_MIN, 512 * 1024);
        assert_eq!(TOPIC_READ_AHEAD_MIN, 128 * 1024);
    }

    #[test]
    fn given_local_retention_sentinels_when_decoding_should_set_nothing() {
        for key in [OptionKey::LocalRetentionAge, OptionKey::LocalRetentionSize] {
            assert_eq!(
                canonical_value(key, &entry(key, &HeaderValue::from(0u64))),
                Ok(None)
            );
            assert_eq!(
                canonical_value(key, &entry(key, &HeaderValue::from(u64::MAX))),
                Ok(Some(HeaderValue::from(u64::MAX)))
            );
        }
        assert_eq!(
            canonical_value(
                OptionKey::LocalRetentionAge,
                &entry(
                    OptionKey::LocalRetentionAge,
                    &HeaderValue::try_from("6h").unwrap()
                )
            ),
            Ok(Some(HeaderValue::from(6 * 3_600_000_000u64)))
        );
        assert_eq!(
            canonical_value(
                OptionKey::LocalRetentionSize,
                &entry(
                    OptionKey::LocalRetentionSize,
                    &HeaderValue::try_from("10 GiB").unwrap()
                )
            ),
            Ok(Some(HeaderValue::from(10u64 << 30)))
        );
    }

    #[test]
    fn given_an_update_when_patching_should_reset_then_set_over_the_stored_map() {
        let stored: ResourceOptions = [
            (
                HeaderKey::from(OptionKey::MessageExpiry),
                OptionValue::explicit(HeaderValue::from(7u64)),
            ),
            (
                HeaderKey::from(OptionKey::LocalRetentionAge),
                OptionValue::explicit(HeaderValue::from(5u64)),
            ),
        ]
        .into();
        let admitted = admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]),
            &[OptionKey::LocalRetentionAge.to_string()],
            &OptionAdmissionContext::default(),
        )
        .unwrap();

        let patched = admitted.patched(&stored).unwrap();

        assert_eq!(
            patched.get(&HeaderKey::from(OptionKey::MessageExpiry)),
            Some(&OptionValue::explicit(HeaderValue::from(9u64)))
        );
        assert_eq!(
            patched.get(&HeaderKey::from(OptionKey::LocalRetentionAge)),
            Some(&OptionValue::derived(HeaderValue::from(
                DEFAULT_LOCAL_RETENTION_AGE
            )))
        );
    }

    #[test]
    fn given_canonical_and_text_values_when_decoding_should_match_typed_values() {
        let cases: Vec<(OptionKey, HeaderValue, HeaderValue)> = vec![
            (
                OptionKey::CompressionAlgorithm,
                HeaderValue::from(2u8),
                HeaderValue::try_from("gzip").unwrap(),
            ),
            (
                OptionKey::CompressionAlgorithm,
                HeaderValue::try_from("gzip").unwrap(),
                HeaderValue::try_from("gzip").unwrap(),
            ),
            (
                OptionKey::MessageExpiry,
                HeaderValue::try_from("5s").unwrap(),
                HeaderValue::from(5_000_000u64),
            ),
            (
                OptionKey::MessageExpiry,
                HeaderValue::try_from("18446744073709551614").unwrap(),
                HeaderValue::from(u64::MAX - 1),
            ),
            (
                OptionKey::MaxTopicSize,
                HeaderValue::try_from("2 GiB").unwrap(),
                HeaderValue::from(2u64 * 1024 * 1024 * 1024),
            ),
            (
                OptionKey::SegmentSize,
                HeaderValue::try_from("128MiB").unwrap(),
                HeaderValue::from(134_217_728u64),
            ),
            (
                OptionKey::Durability,
                HeaderValue::try_from("persisted").unwrap(),
                HeaderValue::try_from("persisted").unwrap(),
            ),
            (
                OptionKey::ConsumerOffsetDurability,
                HeaderValue::try_from("replicated").unwrap(),
                HeaderValue::try_from("replicated").unwrap(),
            ),
            (
                OptionKey::PartitionResizePolicy,
                HeaderValue::try_from("fixed").unwrap(),
                HeaderValue::try_from("fixed").unwrap(),
            ),
            (
                OptionKey::MessagesRequiredToSave,
                HeaderValue::try_from("64").unwrap(),
                HeaderValue::from(64u32),
            ),
            (
                OptionKey::MessagesRequiredToSave,
                HeaderValue::from(64u32),
                HeaderValue::from(64u32),
            ),
            (
                OptionKey::SizeOfMessagesRequiredToSave,
                HeaderValue::try_from("4KiB").unwrap(),
                HeaderValue::from(4096u64),
            ),
            (
                OptionKey::PreallocateSegments,
                HeaderValue::try_from("true").unwrap(),
                HeaderValue::from(true),
            ),
            (
                OptionKey::PreallocateSegments,
                HeaderValue::from(false),
                HeaderValue::from(false),
            ),
        ];
        for (key, input, expected) in cases {
            let canonical = canonical_value(key, &entry(key, &input))
                .unwrap_or_else(|error| panic!("{key} {input:?}: {error}"))
                .expect("not a sentinel");
            assert_eq!(canonical, expected, "{key}");
        }
        let invalid_cases: Vec<(OptionKey, HeaderValue)> = vec![
            (OptionKey::CompressionAlgorithm, HeaderValue::from(9u8)),
            (OptionKey::MessageExpiry, HeaderValue::from(7u32)),
            (
                OptionKey::MessageExpiry,
                HeaderValue::try_from("99999999999999999999").unwrap(),
            ),
            (OptionKey::MessagesRequiredToSave, HeaderValue::from(0u32)),
            (OptionKey::MessagesRequiredToSave, HeaderValue::from(7u64)),
            (
                OptionKey::MessagesRequiredToSave,
                HeaderValue::from(MAX_MESSAGES_REQUIRED_TO_SAVE + 1),
            ),
            (
                OptionKey::SizeOfMessagesRequiredToSave,
                HeaderValue::from(MAX_SIZE_OF_MESSAGES_REQUIRED_TO_SAVE + 1),
            ),
            (OptionKey::PreallocateSegments, HeaderValue::from(2u8)),
            (
                OptionKey::Durability,
                HeaderValue::try_from("eventually").unwrap(),
            ),
        ];
        for (key, input) in invalid_cases {
            assert_eq!(
                canonical_value(key, &entry(key, &input)),
                Err(IggyError::InvalidOptionValue(key.to_string())),
                "{key} {input:?}"
            );
        }
    }

    #[test]
    fn given_replication_factor_when_decoding_should_accept_only_supported_group_sizes() {
        let key = OptionKey::ReplicationFactor;
        for (input, expected) in [
            (HeaderValue::from(1u32), 1u32),
            (HeaderValue::try_from("3").unwrap(), 3),
            (
                HeaderValue::from(MAX_REPLICATION_FACTOR),
                MAX_REPLICATION_FACTOR,
            ),
        ] {
            assert_eq!(
                canonical_value(key, &entry(key, &input)),
                Ok(Some(HeaderValue::from(expected))),
                "{input:?}"
            );
        }
        for input in [
            HeaderValue::from(0u32),
            HeaderValue::from(MAX_REPLICATION_FACTOR + 1),
            HeaderValue::try_from("0").unwrap(),
        ] {
            assert_eq!(
                canonical_value(key, &entry(key, &input)),
                Err(IggyError::InvalidReplicationFactor),
                "{input:?}"
            );
        }
        assert_eq!(
            canonical_value(key, &entry(key, &HeaderValue::try_from("three").unwrap())),
            Err(IggyError::InvalidOptionValue(key.to_string()))
        );
    }

    #[test]
    fn given_create_only_option_when_resetting_should_reject_not_updatable() {
        for key in [OptionKey::SegmentSize, OptionKey::Durability] {
            assert_eq!(
                admit(
                    OptionsScope::Topic,
                    OptionOperation::Update,
                    &WireOptions::empty(),
                    &[key.to_string()],
                    &OptionAdmissionContext::default(),
                ),
                Err(IggyError::OptionNotUpdatable(key.to_string()))
            );
        }
        assert_eq!(
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                &WireOptions::empty(),
                &[OptionKey::Name.to_string()],
                &OptionAdmissionContext::default(),
            ),
            Err(IggyError::OptionNotResettable(OptionKey::Name.to_string()))
        );
        let admitted = admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &WireOptions::empty(),
            &[OptionKey::MaxTopicSize.to_string()],
            &OptionAdmissionContext::default(),
        )
        .expect("a mutable key with a default resets");
        assert_eq!(admitted.reset, [OptionKey::MaxTopicSize]);
        for scope in [OptionsScope::Stream, OptionsScope::User] {
            for key in descriptors_for(scope).map(|descriptor| descriptor.key) {
                assert!(
                    admit(
                        scope,
                        OptionOperation::Update,
                        &WireOptions::empty(),
                        &[key.to_string()],
                        &OptionAdmissionContext::default(),
                    )
                    .is_err(),
                    "{key} must not reset in {scope}"
                );
            }
        }
    }

    #[test]
    fn given_fixed_create_columns_when_repeated_in_options_should_reject() {
        assert_eq!(
            admit(
                OptionsScope::Stream,
                OptionOperation::Create,
                &block(&[(OptionKey::Name, HeaderValue::try_from("shadow").unwrap())]),
                &[],
                &OptionAdmissionContext::default(),
            ),
            Err(IggyError::InvalidOptionValue(OptionKey::Name.to_string()))
        );
        assert_eq!(
            admit(
                OptionsScope::User,
                OptionOperation::Create,
                &block(&[(OptionKey::Status, HeaderValue::try_from("active").unwrap())]),
                &[],
                &OptionAdmissionContext::default(),
            ),
            Err(IggyError::InvalidOptionValue(OptionKey::Status.to_string()))
        );
        let admitted = admit(
            OptionsScope::User,
            OptionOperation::Update,
            &block(&[
                (
                    OptionKey::Status,
                    HeaderValue::try_from("inactive").unwrap(),
                ),
                (
                    OptionKey::Username,
                    HeaderValue::try_from("renamed").unwrap(),
                ),
            ]),
            &[],
            &OptionAdmissionContext::default(),
        )
        .expect("columns patch through an update");
        assert_eq!(admitted.columns.status, Some(UserStatus::Inactive));
        assert_eq!(admitted.columns.username.as_deref(), Some("renamed"));
        assert!(admitted.explicit.is_empty());
        assert_eq!(
            admit(
                OptionsScope::User,
                OptionOperation::Update,
                &block(&[(OptionKey::Username, HeaderValue::try_from("ab").unwrap())]),
                &[],
                &OptionAdmissionContext::default(),
            ),
            Err(IggyError::InvalidUsername)
        );
        assert_eq!(
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                &block(&[(OptionKey::Name, HeaderValue::from(7u32))]),
                &[],
                &OptionAdmissionContext::default(),
            ),
            Err(IggyError::InvalidTopicName)
        );
    }

    #[test]
    fn given_update_of_only_zero_sentinels_when_admitting_should_refuse_it_as_empty() {
        for entries in [
            vec![(OptionKey::MessageExpiry, HeaderValue::from(0u64))],
            vec![
                (OptionKey::MaxTopicSize, HeaderValue::from(0u64)),
                (OptionKey::MessageExpiry, HeaderValue::from(0u64)),
            ],
        ] {
            assert_eq!(
                admit(
                    OptionsScope::Topic,
                    OptionOperation::Update,
                    &block(&entries),
                    &[],
                    &OptionAdmissionContext::default(),
                )
                .err(),
                Some(IggyError::InvalidCommand),
                "{entries:?}"
            );
        }
    }

    #[test]
    fn given_topic_sentinels_when_canonicalizing_should_preserve_existing_provenance_rules() {
        let admitted = admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &block(&[
                (OptionKey::MessageExpiry, HeaderValue::from(0u64)),
                (OptionKey::MaxTopicSize, HeaderValue::from(0u64)),
                (OptionKey::Name, HeaderValue::try_from("orders").unwrap()),
            ]),
            &[],
            &OptionAdmissionContext::default(),
        )
        .expect("zero sentinels next to a rename are accepted");
        assert!(
            admitted.explicit.is_empty(),
            "a zero sentinel leaves the stored value and its provenance alone"
        );
        let admitted = admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &block(&[(
                OptionKey::MessageExpiry,
                HeaderValue::try_from("1 day").unwrap(),
            )]),
            &[OptionKey::MaxTopicSize.to_string()],
            &OptionAdmissionContext::default(),
        )
        .expect("set and reset");
        assert_eq!(
            admitted.explicit[&HeaderKey::from(OptionKey::MessageExpiry)],
            OptionValue::explicit(HeaderValue::from(86_400_000_000u64))
        );
        assert_eq!(admitted.reset, [OptionKey::MaxTopicSize]);
    }

    #[test]
    fn given_oversized_patch_result_when_admitting_should_reject_without_mutation() {
        let mut current = ResourceOptions::new();
        for index in 0..iggy_binary_protocol::MAX_OPTIONS {
            current.insert(
                HeaderKey::try_from(format!("future_key_{index:05}").as_str()).unwrap(),
                OptionValue::explicit(HeaderValue::from(1u8)),
            );
        }
        let context = OptionAdmissionContext {
            current: Some(current.clone()),
            ..OptionAdmissionContext::default()
        };
        assert!(matches!(
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                &block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]),
                &[],
                &context,
            ),
            Err(IggyError::OptionsBlockTooLarge(_))
        ));
        assert_eq!(context.current, Some(current));
    }

    #[test]
    fn given_patch_result_at_the_byte_cap_when_admitting_should_admit_it_but_not_one_byte_more() {
        let filler_key = |index: usize| {
            HeaderKey::try_from(format!("future_key_{index:05}").as_str()).expect("valid key")
        };
        let filler_value =
            |length: usize| HeaderValue::try_from(vec![1u8; length].as_slice()).expect("fits");
        let mut current = ResourceOptions::new();
        for key in [OptionKey::MessageExpiry, OptionKey::MaxTopicSize] {
            current.insert(
                HeaderKey::from(key),
                OptionValue::explicit(HeaderValue::from(1u8)),
            );
        }
        for index in 0..355 {
            current.insert(filler_key(index), OptionValue::explicit(filler_value(255)));
        }
        let patch = block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]);
        let reset = [OptionKey::MaxTopicSize.to_string()];
        let mut resulting = current.clone();
        resulting.insert(
            HeaderKey::from(OptionKey::MessageExpiry),
            OptionValue::explicit(HeaderValue::from(9u64)),
        );
        resulting.insert(
            HeaderKey::from(OptionKey::MaxTopicSize),
            OptionValue::derived(
                OptionKey::MaxTopicSize
                    .descriptor()
                    .default_value()
                    .expect("default encodes")
                    .expect("has a default"),
            ),
        );
        let resulting_size = resource_options_to_wire(&resulting, OptionsProvenance::All)
            .expect("under the cap")
            .as_bytes()
            .len();
        // The last entry's kinds, lengths and 16-byte key.
        let free = iggy_binary_protocol::MAX_OPTIONS_BYTES - resulting_size - 26;
        assert!(
            (1..255).contains(&free),
            "the last value fits a header value"
        );
        let admit_with_last_value = |length: usize| {
            let mut current = current.clone();
            current.insert(filler_key(355), OptionValue::explicit(filler_value(length)));
            let context = OptionAdmissionContext {
                current: Some(current),
                ..OptionAdmissionContext::default()
            };
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                &patch,
                &reset,
                &context,
            )
        };

        assert!(admit_with_last_value(free).is_ok(), "exactly at the cap");
        assert!(matches!(
            admit_with_last_value(free + 1),
            Err(IggyError::OptionsBlockTooLarge(_))
        ));
    }

    #[test]
    fn given_unknown_critical_option_when_projecting_should_refuse_without_echoing_value() {
        let mut stored = ResourceOptions::new();
        stored.insert(
            HeaderKey::try_from("future_secret").unwrap(),
            OptionValue::explicit(HeaderValue::try_from("do-not-echo").unwrap()),
        );
        stored.insert(
            HeaderKey::from(OptionKey::CriticalKeys),
            OptionValue::derived(HeaderValue::try_from("future_secret").unwrap()),
        );
        assert_eq!(
            public_options(OptionsScope::Stream, &stored),
            Err(IggyError::UnsupportedCriticalOption(
                "future_secret".to_owned()
            ))
        );

        let mut stored = ResourceOptions::new();
        stored.insert(
            HeaderKey::try_from("future_tuning").unwrap(),
            OptionValue::explicit(HeaderValue::from(5u64)),
        );
        stored.insert(
            HeaderKey::from(OptionKey::MessageExpiry),
            OptionValue::derived(HeaderValue::from(9u64)),
        );
        let public = public_options(OptionsScope::Stream, &stored)
            .expect("non-critical unknown keys round-trip");
        assert_eq!(
            public[&HeaderKey::try_from("future_tuning").unwrap()],
            OptionValue::explicit(HeaderValue::from(5u64))
        );
        assert_eq!(
            public[&HeaderKey::from(OptionKey::EncryptionKeySource)],
            OptionValue::derived(HeaderValue::try_from("none").unwrap())
        );
        assert!(!public.contains_key(&HeaderKey::from(OptionKey::EncryptionKeyFingerprint)));
        assert!(!public.contains_key(&HeaderKey::from(OptionKey::EncryptionKekFingerprint)));
    }

    #[test]
    fn given_wrap_set_when_projecting_stream_should_report_origin_and_both_fingerprints() {
        let context = crate::ServerKeyContext::from_config(
            "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=",
            &[],
            true,
        )
        .unwrap();
        let key = StreamEncryptionKey::try_from([5u8; 32].as_slice()).unwrap();
        for (origin, source) in [
            (StreamKeyOrigin::Client, "stream"),
            (StreamKeyOrigin::Server, "server"),
        ] {
            let set = WrapSet::from(context.wrap(&key, origin).unwrap());
            let mut stored = ResourceOptions::new();
            stored.insert(
                HeaderKey::from(OptionKey::EncryptionKeyWrapped),
                OptionValue::explicit(HeaderValue::try_from(set.as_ref()).unwrap()),
            );
            stored.insert(
                HeaderKey::from(OptionKey::CriticalKeys),
                OptionValue::explicit(
                    critical_keys_marker(&[OptionKey::EncryptionKeyWrapped]).unwrap(),
                ),
            );
            let public = public_options(OptionsScope::Stream, &stored).unwrap();
            let text = |key: OptionKey| {
                public[&HeaderKey::from(key)]
                    .value
                    .as_str()
                    .unwrap()
                    .to_owned()
            };
            assert_eq!(text(OptionKey::EncryptionKeySource), source);
            assert_eq!(text(OptionKey::EncryptionKeyFingerprint), key.fingerprint());
            assert_eq!(
                text(OptionKey::EncryptionKekFingerprint),
                context.kek_fingerprint().unwrap()
            );
            assert!(!public.contains_key(&HeaderKey::from(OptionKey::EncryptionKeyWrapped)));
            assert!(!public.contains_key(&HeaderKey::from(OptionKey::CriticalKeys)));
        }
    }

    #[test]
    fn given_malformed_critical_marker_when_resolving_should_mark_unavailable() {
        let wrapped = crate::ServerKeyContext::from_config(
            "/rvT1xP4V8u1EAhk4xDdqzqM2UOPXyy9XYkl4uRShgE=",
            &[],
            false,
        )
        .unwrap()
        .wrap(
            &StreamEncryptionKey::try_from([5u8; 32].as_slice()).unwrap(),
            StreamKeyOrigin::Client,
        )
        .unwrap();
        let with_wrapped = |marker: Option<&str>| {
            let mut stored = ResourceOptions::new();
            stored.insert(
                HeaderKey::from(OptionKey::EncryptionKeyWrapped),
                OptionValue::derived(HeaderValue::try_from(wrapped.as_ref()).unwrap()),
            );
            if let Some(marker) = marker {
                stored.insert(
                    HeaderKey::from(OptionKey::CriticalKeys),
                    OptionValue::derived(HeaderValue::try_from(marker).unwrap()),
                );
            }
            stored
        };
        assert_eq!(
            check_critical_options(&with_wrapped(Some("encryption_key_wrapped"))),
            Ok(())
        );
        assert_eq!(check_critical_options(&with_wrapped(None)), Ok(()));
        for marker in [
            "encryption_key_wrapped,encryption_key_wrapped",
            "encryption_key_wrapped,",
            "Encryption_key_wrapped",
            "zz_unknown,encryption_key_wrapped",
            "encryption_key_wrapped,message_expiry",
        ] {
            assert!(
                check_critical_options(&with_wrapped(Some(marker))).is_err(),
                "{marker} must be refused"
            );
        }
        let mut stored = with_wrapped(Some("encryption_key_wrapped"));
        stored.insert(
            HeaderKey::from(OptionKey::EncryptionKeyWrapped),
            OptionValue::derived(HeaderValue::try_from([2u8; 78].as_slice()).unwrap()),
        );
        assert!(check_critical_options(&stored).is_err());
        let mut topic = ResourceOptions::new();
        topic.insert(
            HeaderKey::from(OptionKey::SegmentSize),
            OptionValue::derived(HeaderValue::from(DEFAULT_SEGMENT_SIZE)),
        );
        assert_eq!(check_critical_options(&topic), Ok(()));
        assert_eq!(
            critical_keys_marker(&[OptionKey::EncryptionKeyWrapped])
                .unwrap()
                .as_bytes(),
            b"encryption_key_wrapped"
        );
    }

    #[test]
    fn given_admitted_stream_key_when_debugging_should_redact_it() {
        let key = HeaderValue::try_from([7u8; 32].as_slice()).unwrap();
        let admitted = admit(
            OptionsScope::Stream,
            OptionOperation::Create,
            &block(&[(OptionKey::EncryptionKey, key)]),
            &[],
            &OptionAdmissionContext::default(),
        )
        .expect("a 32-byte key is admitted");
        let rendered = format!("{admitted:?}");
        assert!(!rendered.contains("7, 7"), "{rendered}");
        assert!(rendered.contains("<redacted>"), "{rendered}");
    }

    #[test]
    fn given_invalid_requests_when_admitting_should_report_categories_in_order() {
        let context = OptionAdmissionContext::default();
        let set_and_reset = admit(
            OptionsScope::Topic,
            OptionOperation::Update,
            &block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]),
            &[OptionKey::MessageExpiry.to_string()],
            &context,
        );
        assert_eq!(set_and_reset, Err(IggyError::InvalidCommand));
        assert_eq!(
            admit(
                OptionsScope::Topic,
                OptionOperation::Update,
                &WireOptions::empty(),
                &[],
                &context
            ),
            Err(IggyError::InvalidCommand)
        );
        assert_eq!(
            admit(
                OptionsScope::Stream,
                OptionOperation::Update,
                &block(&[(OptionKey::MessageExpiry, HeaderValue::from(9u64))]),
                &[],
                &context
            ),
            Err(IggyError::UnsupportedOptionKey(
                OptionKey::MessageExpiry.to_string()
            ))
        );
        assert_eq!(
            admit(
                OptionsScope::Stream,
                OptionOperation::Create,
                &block(&[(
                    OptionKey::EncryptionKeyWrapped,
                    HeaderValue::try_from([1u8; 77].as_slice()).unwrap()
                )]),
                &[],
                &context
            ),
            Err(IggyError::ReadOnlyOption(
                OptionKey::EncryptionKeyWrapped.to_string()
            ))
        );
        assert_eq!(
            admit(
                OptionsScope::Stream,
                OptionOperation::Update,
                &block(&[(
                    OptionKey::EncryptionKey,
                    HeaderValue::try_from([1u8; 32].as_slice()).unwrap()
                )]),
                &[],
                &context
            ),
            Err(IggyError::OptionNotUpdatable(
                OptionKey::EncryptionKey.to_string()
            ))
        );
        let created = admit(
            OptionsScope::Stream,
            OptionOperation::Create,
            &block(&[(
                OptionKey::EncryptionKey,
                HeaderValue::try_from("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=").unwrap(),
            )]),
            &[],
            &context,
        )
        .expect("a canonical base64 stream key is admitted");
        let stored = &created.explicit[&HeaderKey::from(OptionKey::EncryptionKey)];
        assert_eq!(stored.value.kind(), HeaderKind::Raw);
        assert_eq!(stored.value.as_bytes(), (0u8..32).collect::<Vec<_>>());
    }

    fn entry<'a>(key: OptionKey, value: &'a HeaderValue) -> WireUserHeaderEntry<'a> {
        let name: &'static str = key.into();
        WireUserHeaderEntry {
            key_kind: WireHeaderKind(HeaderKind::String.as_code()),
            key: name.as_bytes(),
            value_kind: WireHeaderKind(value.kind().as_code()),
            value: value.as_bytes(),
        }
    }

    fn block(entries: &[(OptionKey, HeaderValue)]) -> WireOptions {
        let options: ResourceOptions = entries
            .iter()
            .map(|(key, value)| (HeaderKey::from(*key), OptionValue::explicit(value.clone())))
            .collect();
        resource_options_to_wire(&options, OptionsProvenance::All).expect("encodes")
    }
}
