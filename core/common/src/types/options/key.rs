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

use crate::types::message::{HeaderKey, HeaderKind};
use serde::{Deserialize, Serialize};
use strum::{Display, EnumIter, EnumString, IntoStaticStr};

/// Every option key the catalog knows, spelled as it travels on the wire.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Serialize,
    Deserialize,
    Display,
    EnumString,
    IntoStaticStr,
    EnumIter,
)]
#[serde(rename_all = "snake_case")]
#[strum(serialize_all = "snake_case")]
pub enum OptionKey {
    /// Name of a stream or topic, unique within its parent.
    Name,
    /// Name of a user, unique.
    Username,
    /// Status of a user, active or inactive.
    Status,
    /// Compression algorithm of a topic, stored and reported, not applied.
    CompressionAlgorithm,
    /// How long a topic keeps a message.
    MessageExpiry,
    /// Cap on the sealed segments of a whole topic.
    MaxTopicSize,
    /// Size at which a topic seals a segment.
    SegmentSize,
    /// When a send to a topic completes: replicated or persisted.
    Durability,
    /// When an explicit consumer offset store or delete completes.
    ConsumerOffsetDurability,
    /// Which partition changes a topic allows, fixed at creation.
    PartitionResizePolicy,
    /// Message count at which a partition flushes its journal.
    MessagesRequiredToSave,
    /// Byte count at which a partition flushes its journal.
    SizeOfMessagesRequiredToSave,
    /// Whether a segment reserves its disk space when it opens.
    PreallocateSegments,
    /// Number of nodes that store each partition of a topic.
    ReplicationFactor,
    /// The data encryption key that a client sends for a stream, write-only.
    EncryptionKey,
    /// A stream's key wrapped by the server, never returned.
    EncryptionKeyWrapped,
    /// Who chose a stream's key, computed on reads.
    EncryptionKeySource,
    /// Fingerprint of a stream's key, computed on reads.
    EncryptionKeyFingerprint,
    /// Fingerprints of the keys that wrap a stream's key, computed on reads.
    EncryptionKekFingerprint,
    /// Age at which a topic starts a new segment.
    SegmentMaxAge,
    /// Whether a topic moves sealed segments to the object store.
    TieredStorage,
    /// How long a tiered topic keeps an uploaded segment on local disk.
    LocalRetentionAge,
    /// Cap on the uploaded segments that a tiered topic keeps on local disk.
    LocalRetentionSize,
    /// Normal or geo, fixed at creation.
    TopicType,
    /// How a geo topic writes its messages.
    GeoMode,
    /// Longest wait of a geo topic's send for its upload to start.
    FreshUploadInterval,
    /// Shortest time between two uploads of a geo topic's stored offsets.
    ConsumerOffsetUploadInterval,
    /// How often a node uploads the changed positions of a geo topic.
    PositionsPublishInterval,
    /// How long a deleted geo topic's tombstone and objects stay.
    TombstoneGrace,
    /// How long a geo topic's group polls wait for the peers' positions after a start.
    PositionsResumeTimeout,
    /// Longest wait between two long-term rewrites of a geo topic's partition.
    LongTermRewriteMaxInterval,
    /// Memory that nodes keep for what a topic's reads fetch from the object store.
    ReadCacheSize,
    /// Most bytes that readahead fetches in front of a sequential reader.
    ReadAhead,
    /// The datacenter whose geo topics a shadow stream serves, computed on reads.
    ShadowOrigin,
    /// Stored keys that a node must understand before it serves the resource.
    CriticalKeys,
}

impl From<OptionKey> for HeaderKey {
    fn from(key: OptionKey) -> Self {
        let name: &'static str = key.into();
        // Catalog names are short ASCII, always a valid string header key.
        Self::new_unchecked(HeaderKind::String, name.as_bytes())
    }
}

impl TryFrom<&HeaderKey> for OptionKey {
    type Error = ();

    fn try_from(key: &HeaderKey) -> Result<Self, Self::Error> {
        if key.kind() != HeaderKind::String {
            return Err(());
        }
        std::str::from_utf8(key.as_bytes())
            .ok()
            .and_then(|name| name.parse().ok())
            .ok_or(())
    }
}
