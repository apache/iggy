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

//! Shadow streams: the geo topics of a peer cluster, served by this one.
//!
//! A peer publishes an object for each of its geo topics in its store. The
//! metadata primary of this cluster reads those objects and proposes a
//! [`ShadowTopicRequest`] for each change it finds, so every replica holds the
//! same shadow streams. A shadow stream is named
//! `__shadow_{origin}_{stream}`, and it holds the geo topics of one stream of
//! the peer with the peer's topic and partition ids. Its partitions read the
//! peer's log from the peer's store.
//!
//! A client reads a shadow stream like any other, and keeps consumer groups,
//! offsets and permissions on it. It cannot write to it or change it: the
//! applies of the client commands refuse that with
//! `IggyError::ShadowStreamReadOnly`. A client cannot give a stream a name
//! that starts with [`SHADOW_STREAM_PREFIX`] either.
//!
//! A shadow topic is `following` while its origin holds the topic, and
//! `detached` once the origin deleted it. The primary removes a detached
//! topic after a grace period, and a shadow stream once it holds no topic.
//! Whether a peer's store answers is the primary's own view, which it does
//! not replicate. A following topic takes the `read_cache_size` and
//! `read_ahead` that the peer's topic sets, at its adoption and after each
//! change in the peer, and the partitions that the peer adds to its topic.
//!
//! The same operation takes back the geo topics of a cluster that lost every
//! disk, from its store, into the cluster rebuilt in its place: a restored
//! stream and topic are this cluster's own, with the ids and the revision
//! that the lost cluster gave them, so their objects keep their keys.
//!
//! An operator retires a peer that never returns with a
//! [`RetireGeoOriginRequest`]. This cluster then follows nothing of the
//! origin again, its shadow topics expire by their own retention, and a
//! client may delete its shadow streams and topics. The retirement names the
//! origin, so a datacenter that comes back needs another origin name.

use bytes::{BufMut, Bytes, BytesMut};
use iggy_binary_protocol::codec::{
    WireDecode, WireEncode, read_bytes, read_u8, read_u32_le, read_u64_le, read_u128_le,
};
use iggy_binary_protocol::primitives::partition_assignment::CreatedPartitionAssignment;
use iggy_binary_protocol::requests::partitions::CreatePartitionsWithAssignmentsRequest;
use iggy_binary_protocol::requests::streams::DeleteStreamRequest;
use iggy_binary_protocol::requests::system::RetireGeoOriginRequest;
use iggy_binary_protocol::requests::topics::{
    CreateTopicWithAssignmentsRequest, DeleteTopicRequest,
};
use iggy_binary_protocol::{
    MAX_PARTITIONS_PER_REQUEST, PrepareHeader, WireError, WireIdentifier, WireName,
};
use iggy_common::wire_conversions::{resource_options_from_wire, resource_options_to_wire};
use iggy_common::{
    GeoMode, HeaderKey, HeaderValue, IggyByteSize, IggyDuration, IggyError, IggyExpiry,
    IggyTimestamp, MaxTopicSize, OptionKey, OptionValue, OptionsProvenance, ResourceOptions,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::change_log::{AppliedChange, change_actor, stream_body, topic_body};
use crate::stm::StateHandler;
use crate::stm::result::{ApplyReply, ShadowTopicResult};
use crate::stm::stream::{
    FixedTopic, PartitionChangeKind, Stream, StreamsInner, Topic, add_partitions, admits_slab_key,
    create_topic,
};
use iggy_binary_protocol::primitives::metadata_changes::{WireMetadataChange, WireTopicBody};
use server_common::sharding::MAX_STREAMS;

/// The start of every shadow stream's name. Clients cannot create or rename
/// a stream to a name that starts with it.
pub const SHADOW_STREAM_PREFIX: &str = "__shadow_";

/// The name of the shadow stream of the stream `stream_name` of the peer
/// `origin`. `None` when it would be longer than a stream name may be.
#[must_use]
pub fn shadow_stream_name(origin: &str, stream_name: &str) -> Option<String> {
    let name = format!("{SHADOW_STREAM_PREFIX}{origin}_{stream_name}");
    (name.len() <= iggy_binary_protocol::MAX_WIRE_NAME_LENGTH).then_some(name)
}

/// The name of the stream of the peer `origin` that the shadow stream
/// `shadow_name` holds, as [`shadow_stream_name`] built it.
#[must_use]
pub fn peer_stream_name<'a>(origin: &str, shadow_name: &'a str) -> Option<&'a str> {
    shadow_name
        .strip_prefix(SHADOW_STREAM_PREFIX)?
        .strip_prefix(origin)?
        .strip_prefix('_')
}

/// Whether `name` is kept for shadow streams.
#[must_use]
pub fn is_shadow_stream_name(name: &str) -> bool {
    name.starts_with(SHADOW_STREAM_PREFIX)
}

/// The stream of a peer that a shadow stream holds the geo topics of.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct ShadowStream {
    /// The peer's `geo.origin`.
    pub origin: String,
    /// The cluster lifetime that owned the peer's store when this cluster
    /// adopted the stream, as the store's identity object names it.
    pub cluster_uid: u128,
    /// The stream's id in the peer.
    pub stream_id: u64,
}

/// The incarnation of a peer's geo topic that a shadow topic serves.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowTopic {
    /// The revision that the peer created the topic's partitions at, as the
    /// key of the topic's object names it.
    pub created_revision: u64,
    /// When the peer wrote the topic's tombstone, in microseconds since the
    /// Unix epoch. `None` while the peer holds the topic.
    pub deleted_at: Option<u64>,
    /// The retention of the topic in the peer, as its object said at
    /// adoption. A geo topic keeps its options, so it does not change. It
    /// applies once the peer's origin retired.
    #[serde(default)]
    pub retention: ShadowRetention,
    /// How the peer writes the topic, as its object said at adoption. A
    /// read of the shadow topic reports it, and the topic as a geo topic,
    /// although it is stored as a normal one. It also says where the shadow
    /// topic's messages are, see [`Self::is_linked`].
    #[serde(default)]
    pub geo_mode: GeoMode,
    /// Whether the peer's `geo_link` topic tiers, so the peer's store holds
    /// its object and its segments, while this cluster does not tier the
    /// shadow topic. Read it through [`Topic::origin_tiers`].
    #[serde(default)]
    pub origin_tiers: bool,
    /// This cluster read the topic's object in the peer's store. Only then
    /// does a store without the object say that the topic is gone: a peer
    /// can lose its disks after it turned tiering on and before it published.
    #[serde(default)]
    pub published: bool,
    /// The retired cluster whose log the shadow topic holds, while the
    /// cluster that its shadow stream names now, a successor of it, did not
    /// prove that it restored the topic. Until then the link moves nothing
    /// for it, and it may be the last copy.
    #[serde(default)]
    pub proven_from: Option<u128>,
    /// A recovery since `proven_from` ended without the topic. No later
    /// successor can prove it: a topic under its key is another one.
    #[serde(default)]
    pub not_restored: bool,
}

impl ShadowTopic {
    /// Whether the link moves the messages and the positions of the topic:
    /// the peer is known to hold it.
    #[must_use]
    pub const fn follows_link(&self) -> bool {
        self.is_linked() && !self.is_detached() && !self.is_unproven()
    }

    /// Whether the peer's cluster did not prove yet that it holds the topic,
    /// see [`Self::proven_from`].
    #[must_use]
    pub const fn is_unproven(&self) -> bool {
        self.proven_from.is_some()
    }

    /// Whether the shadow topic holds its own copy of the peer's log, which
    /// the link between the clusters appends to: the peer writes the topic
    /// in the `geo_link` mode. Any other shadow topic holds no messages and
    /// reads the log that the peer publishes in its store.
    #[must_use]
    pub const fn is_linked(&self) -> bool {
        self.geo_mode.is_link()
    }
}

/// The retention of a peer's geo topic, as the topic's object writes it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShadowRetention {
    /// How long a message lives, in microseconds, `u64::MAX` when messages
    /// never expire.
    pub message_expiry: u64,
    /// The most bytes that the topic holds, `u64::MAX` without a limit.
    pub max_topic_size: u64,
}

impl Default for ShadowRetention {
    fn default() -> Self {
        Self {
            message_expiry: u64::MAX,
            max_topic_size: u64::MAX,
        }
    }
}

impl ShadowRetention {
    /// How long a message lives, in microseconds, `None` when messages never
    /// expire.
    #[must_use]
    pub const fn expiry_micros(&self) -> Option<u64> {
        match self.message_expiry {
            0 | u64::MAX => None,
            micros => Some(micros),
        }
    }

    /// The most bytes that the topic holds, `None` without a limit.
    #[must_use]
    pub const fn max_bytes(&self) -> Option<u64> {
        match self.max_topic_size {
            0 | u64::MAX => None,
            bytes => Some(bytes),
        }
    }

    /// [`Self::expiry_micros`] as a topic's `message_expiry`.
    #[must_use]
    pub fn message_expiry(&self) -> IggyExpiry {
        self.expiry_micros()
            .map_or(IggyExpiry::NeverExpire, |micros| {
                IggyExpiry::ExpireDuration(IggyDuration::from(micros))
            })
    }

    /// [`Self::max_bytes`] as a topic's `max_topic_size`.
    #[must_use]
    pub fn topic_size(&self) -> MaxTopicSize {
        self.max_bytes().map_or(MaxTopicSize::Unlimited, |bytes| {
            MaxTopicSize::Custom(IggyByteSize::from(bytes))
        })
    }
}

impl ShadowTopic {
    /// Whether the peer deleted the topic.
    #[must_use]
    pub const fn is_detached(&self) -> bool {
        self.deleted_at.is_some()
    }
}

/// The `read_cache_size` and `read_ahead` of a peer's geo topic in bytes.
///
/// The topic's object publishes them. `None` for one that the topic does not
/// set, which the shadow topic does not set either: the nodes of this cluster
/// apply their own settings then.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ShadowReadCache {
    /// The `read_cache_size` of the peer's topic.
    pub size: Option<u64>,
    /// The `read_ahead` of the peer's topic.
    pub read_ahead: Option<u64>,
}

/// The option keys of a [`ShadowReadCache`], built once for a walk over
/// many shadow topics.
#[derive(Debug, Clone)]
pub struct ShadowReadCacheKeys {
    size: HeaderKey,
    read_ahead: HeaderKey,
}

impl Default for ShadowReadCacheKeys {
    fn default() -> Self {
        Self {
            size: HeaderKey::from(OptionKey::ReadCacheSize),
            read_ahead: HeaderKey::from(OptionKey::ReadAhead),
        }
    }
}

impl ShadowReadCacheKeys {
    /// What the options of a shadow topic store of the read cache.
    #[must_use]
    pub fn stored(&self, options: &ResourceOptions) -> ShadowReadCache {
        let stored = |key: &HeaderKey| {
            options
                .get(key)
                .and_then(|option| option.value.as_uint64().ok())
        };
        ShadowReadCache {
            size: stored(&self.size),
            read_ahead: stored(&self.read_ahead),
        }
    }
}

impl ShadowReadCache {
    /// Store each size in `options`, and remove the entry of each one that is
    /// unset.
    fn store_in(self, options: &mut ResourceOptions) {
        for (key, size) in [
            (OptionKey::ReadCacheSize, self.size),
            (OptionKey::ReadAhead, self.read_ahead),
        ] {
            let key = HeaderKey::from(key);
            match size {
                Some(bytes) => {
                    let _: Option<OptionValue> =
                        options.insert(key, OptionValue::explicit(HeaderValue::from(bytes)));
                }
                None => {
                    let _: Option<OptionValue> = options.remove(&key);
                }
            }
        }
    }
}

/// One shadow topic, by its shadow stream and the peer's incarnation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShadowTopicTarget {
    /// The shadow stream in this cluster.
    pub stream_id: u32,
    /// The peer stream that the shadow stream holds.
    pub source: ShadowStream,
    /// The same in the peer and in this cluster.
    pub topic_id: u32,
    /// The revision that the peer created the topic's partitions at, see
    /// [`ShadowTopic::created_revision`].
    pub created_revision: u64,
}

/// What one `ShadowTopic` operation changes. Each one checks that its target
/// still is what the primary saw, so a stale proposal commits as a no-op.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShadowTopicRequest {
    /// Create the empty shadow stream `name` for `source`.
    CreateStream {
        /// The peer stream.
        source: ShadowStream,
        /// The name of the shadow stream.
        name: WireName,
    },
    /// Rename the shadow stream after its peer stream.
    RenameStream {
        /// The shadow stream in this cluster.
        stream_id: u32,
        /// The peer stream that the shadow stream holds.
        source: ShadowStream,
        /// The new name.
        name: WireName,
    },
    /// Remove a shadow stream that holds no topic.
    RemoveStream {
        /// The shadow stream in this cluster.
        stream_id: u32,
        /// The peer stream that the shadow stream holds.
        source: ShadowStream,
    },
    /// Add a peer's topic to its shadow stream. `create` names the topic and
    /// carries its options and partitions, as a create of a topic does.
    AdoptTopic {
        /// The shadow topic.
        target: ShadowTopicTarget,
        /// The create of the topic.
        create: Box<CreateTopicWithAssignmentsRequest>,
        /// The retention of the topic in the peer.
        retention: ShadowRetention,
        /// How the peer writes the topic.
        geo_mode: GeoMode,
        /// Whether the topic is a `geo_link` topic that tiers in the peer.
        /// `create` says whether the shadow topic tiers here.
        origin_tiers: bool,
        /// See [`ShadowTopic::published`].
        published: bool,
    },
    /// The peer deleted the topic at `deleted_at`.
    DetachTopic {
        /// The shadow topic.
        target: ShadowTopicTarget,
        /// When the peer wrote the topic's tombstone, in microseconds since
        /// the Unix epoch.
        deleted_at: u64,
    },
    /// Remove the shadow topic and its partitions.
    RemoveTopic {
        /// The shadow topic.
        target: ShadowTopicTarget,
    },
    /// Create the stream `name` of this cluster at `source.stream_id`, the
    /// id the retired cluster `source.cluster_uid` gave it.
    RestoreStream {
        /// The stream of the retired cluster.
        source: ShadowStream,
        /// The name of the stream.
        name: WireName,
    },
    /// Create a geo topic of this cluster in the restored stream, at the
    /// topic id and with the partitions' revision of the retired cluster.
    /// `create` names the topic and carries its options and partitions.
    RestoreTopic {
        /// The restored topic.
        target: ShadowTopicTarget,
        /// The create of the topic.
        create: Box<CreateTopicWithAssignmentsRequest>,
    },
    /// Give the shadow topic the `read_cache_size` and `read_ahead` that the
    /// peer's topic sets now, and take away each one that it does not set.
    SetReadCache {
        /// The shadow topic.
        target: ShadowTopicTarget,
        /// The sizes that the peer's topic sets.
        read_cache: ShadowReadCache,
    },
    /// Add the partitions of `create` to the shadow topic, after its last
    /// one, when that brings it to the peer's `partition_count`. `create`
    /// carries the partitions as a create of partitions does.
    AddPartitions {
        /// The shadow topic.
        target: ShadowTopicTarget,
        /// The partition count of the peer's topic.
        partition_count: u32,
        /// The create of the partitions.
        create: Box<CreatePartitionsWithAssignmentsRequest>,
    },
    /// Add the partitions of `create` to a topic that a `RestoreTopic`
    /// restored, after its last one, when that brings it to
    /// `partition_count`. A restore of more partitions than one create takes
    /// adds the rest with these.
    RestorePartitions {
        /// The restored topic.
        target: ShadowTopicTarget,
        /// The partition count of the topic in the retired cluster.
        partition_count: u32,
        /// The create of the partitions.
        create: Box<CreatePartitionsWithAssignmentsRequest>,
    },
    /// The peer `source.origin` took back the store of `source.cluster_uid`
    /// in an origin recovery, as the cluster `successor`: every shadow stream
    /// of the peer that came from `source.cluster_uid` comes from `successor`
    /// from now on. `source.stream_id` is not read.
    FollowSuccessor {
        /// The peer and the retired cluster whose shadow streams move.
        source: ShadowStream,
        /// The cluster that took back the retired cluster's store.
        successor: u128,
        /// The highest revision that a topic which it restored can have. A
        /// shadow topic above it was not restored, and any other one waits
        /// for its proof. `None` when the successor does not say, as one
        /// whose recovery an older build ran: its topics are told by their
        /// keys alone then.
        restored_revision: Option<u64>,
    },
    /// The peer switched its topic between `geo` and `geo_tiered`: the
    /// shadow topic reports `geo_mode` from now on. A switch to or from
    /// `geo_link` does not happen, as that mode is chosen at creation.
    SetGeoMode {
        /// The shadow topic.
        target: ShadowTopicTarget,
        /// The mode the peer's topic switched to.
        geo_mode: GeoMode,
    },
    /// The peer's `geo_link` topic tiers.
    StartTiering {
        /// The shadow topic.
        target: ShadowTopicTarget,
        /// This cluster can tier too: the shadow topic tiers its own log
        /// into this cluster's store from now on.
        here: bool,
        /// See [`ShadowTopic::published`].
        published: bool,
    },
    /// The cluster `source.cluster_uid`, which succeeded the one that the
    /// shadow topics came from, restored `topics`, so the link feeds them
    /// again. One that is gone meanwhile is skipped. `source.stream_id` is
    /// not read.
    ProveTopics {
        /// The peer and the cluster that restored the topics.
        source: ShadowStream,
        /// At most [`MAX_PROOFS_PER_REQUEST`].
        topics: Vec<ProvenTopic>,
    },
    /// This cluster restored everything that the store of the retired
    /// cluster `source.cluster_uid` held, which can be nothing. Peers follow
    /// this cluster as its successor from now on. `source.stream_id` is not
    /// read.
    FinishRecovery {
        /// This cluster's origin and the retired cluster.
        source: ShadowStream,
    },
    /// A request decoded from an older journal entry written before revision
    /// 23, which did not refuse `CreateStream`, `RenameStream`, `AdoptTopic`,
    /// `DetachTopic`, `FollowSuccessor` or `ProveTopics` on a retired origin.
    /// Kept so journal replay reproduces what the older build committed.
    LegacyUnchecked(Box<Self>),
}

/// A shadow topic that [`ShadowTopicRequest::ProveTopics`] proves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProvenTopic {
    /// The shadow stream in this cluster.
    pub stream_id: u32,
    /// The topic id, the same in both clusters.
    pub topic_id: u32,
    /// The incarnation that the shadow topic serves.
    pub created_revision: u64,
}

/// The most topics one [`ShadowTopicRequest::ProveTopics`] names, so the
/// operation stays far below the smallest frame limit.
pub const MAX_PROOFS_PER_REQUEST: usize = 256;

const CREATE_STREAM: u8 = 1;
const RENAME_STREAM: u8 = 2;
const REMOVE_STREAM: u8 = 3;
const ADOPT_TOPIC: u8 = 4;
const DETACH_TOPIC: u8 = 5;
const REMOVE_TOPIC: u8 = 6;
const RESTORE_STREAM: u8 = 7;
const RESTORE_TOPIC: u8 = 8;
const SET_READ_CACHE: u8 = 9;
const ADD_PARTITIONS: u8 = 10;
const RESTORE_PARTITIONS: u8 = 11;
const FOLLOW_SUCCESSOR: u8 = 12;
const SET_GEO_MODE: u8 = 13;
const START_TIERING: u8 = 14;
const PROVE_TOPICS: u8 = 15;
const FINISH_RECOVERY: u8 = 16;
/// [`FOLLOW_SUCCESSOR`] with the revision that the recovery ended at.
const FOLLOW_PROVEN_SUCCESSOR: u8 = 17;

/// Set on the `kind` byte of requests produced from revision 23 onward for the
/// six follow operations that now refuse a retired origin. Older journal
/// entries omit this bit and replay under the original rules so replicas with
/// different checkpoints reach the same state.
const RETIRE_GUARDED_KIND: u8 = 0x80;

const fn is_legacy_unguarded_kind(kind: u8) -> bool {
    matches!(
        kind,
        CREATE_STREAM
            | RENAME_STREAM
            | ADOPT_TOPIC
            | DETACH_TOPIC
            | FOLLOW_SUCCESSOR
            | PROVE_TOPICS
            | FOLLOW_PROVEN_SUCCESSOR
    )
}

/// Set on the mode byte of an adoption when the topic tiers in the peer.
const ORIGIN_TIERS: u8 = 0x80;
/// Set on the mode byte of an adoption of a topic that the store published.
const PUBLISHED: u8 = 0x40;

/// The bits of the byte of a start of tiering.
const TIERS_HERE: u8 = 1;
const TIERS_PUBLISHED: u8 = 2;

/// The bits of the keys byte of a read cache.
const READ_CACHE_SIZE_KEY: u8 = 1;
const READ_AHEAD_KEY: u8 = 2;

impl ShadowTopicRequest {
    /// Unwrap a legacy journal wrapper to inspect the underlying operation.
    #[must_use]
    pub fn operation(&self) -> &Self {
        if let Self::LegacyUnchecked(inner) = self {
            inner.operation()
        } else {
            self
        }
    }

    /// Unwrap a legacy journal wrapper into the underlying operation.
    #[must_use]
    pub fn into_operation(self) -> Self {
        if let Self::LegacyUnchecked(inner) = self {
            inner.into_operation()
        } else {
            self
        }
    }

    /// Lower the count of partitions that this operation creates to the
    /// most whose assignments, of `members` node ids each, fit one prepare
    /// of `frame_limit` bytes with the rest of the operation, and to at most
    /// [`MAX_PARTITIONS_PER_REQUEST`]. A growth then stops short of its
    /// count, and the next one adds the rest. Returns the count it creates,
    /// `None` for an operation that creates no partitions. Its assignments
    /// are empty until the metadata primary fills them in.
    #[must_use]
    pub fn fit_partitions_to_frame(&mut self, members: usize, frame_limit: usize) -> Option<u32> {
        let fitting = super::partitions_per_prepare(self, members, frame_limit).unwrap_or(0);
        let fitting = u32::try_from(fitting)
            .unwrap_or(u32::MAX)
            .min(MAX_PARTITIONS_PER_REQUEST);
        match self {
            Self::AdoptTopic { create, .. } | Self::RestoreTopic { create, .. } => {
                create.request.partitions_count = create.request.partitions_count.min(fitting);
                Some(create.request.partitions_count)
            }
            Self::AddPartitions {
                create,
                partition_count,
                ..
            }
            | Self::RestorePartitions {
                create,
                partition_count,
                ..
            } => {
                let dropped = create.request.partitions_count.saturating_sub(fitting);
                create.request.partitions_count -= dropped;
                *partition_count = partition_count.saturating_sub(dropped);
                Some(create.request.partitions_count)
            }
            Self::CreateStream { .. }
            | Self::RenameStream { .. }
            | Self::RemoveStream { .. }
            | Self::DetachTopic { .. }
            | Self::RemoveTopic { .. }
            | Self::RestoreStream { .. }
            | Self::SetReadCache { .. }
            | Self::FollowSuccessor { .. }
            | Self::SetGeoMode { .. }
            | Self::StartTiering { .. }
            | Self::ProveTopics { .. }
            | Self::FinishRecovery { .. } => None,
            Self::LegacyUnchecked(inner) => inner.fit_partitions_to_frame(members, frame_limit),
        }
    }

    /// Drop the proofs of a [`Self::ProveTopics`] that do not fit one prepare
    /// of `frame_limit` bytes. The next request proves them. `false` when
    /// not even one fits.
    #[must_use]
    pub fn fit_proofs_to_frame(&mut self, frame_limit: usize) -> bool {
        if let Self::LegacyUnchecked(inner) = self {
            return inner.fit_proofs_to_frame(frame_limit);
        }
        let size = size_of::<PrepareHeader>() + self.encoded_size();
        let Self::ProveTopics { topics, .. } = self else {
            return true;
        };
        let over = size.saturating_sub(frame_limit).div_ceil(TARGET_LEN);
        topics.truncate(topics.len().saturating_sub(over));
        !topics.is_empty()
    }

    /// Set the assignments of the partitions that this operation creates.
    /// An operation that creates none ignores them.
    pub fn set_assignments(&mut self, partitions: Vec<CreatedPartitionAssignment>) {
        match self {
            Self::AdoptTopic { create, .. } | Self::RestoreTopic { create, .. } => {
                create.partitions = partitions;
            }
            Self::AddPartitions { create, .. } | Self::RestorePartitions { create, .. } => {
                create.partitions = partitions;
            }
            Self::CreateStream { .. }
            | Self::RenameStream { .. }
            | Self::RemoveStream { .. }
            | Self::DetachTopic { .. }
            | Self::RemoveTopic { .. }
            | Self::RestoreStream { .. }
            | Self::SetReadCache { .. }
            | Self::FollowSuccessor { .. }
            | Self::SetGeoMode { .. }
            | Self::StartTiering { .. }
            | Self::ProveTopics { .. }
            | Self::FinishRecovery { .. } => {}
            Self::LegacyUnchecked(inner) => inner.set_assignments(partitions),
        }
    }

    const fn base_kind(&self) -> u8 {
        match self {
            Self::CreateStream { .. } => CREATE_STREAM,
            Self::RenameStream { .. } => RENAME_STREAM,
            Self::RemoveStream { .. } => REMOVE_STREAM,
            Self::AdoptTopic { .. } => ADOPT_TOPIC,
            Self::DetachTopic { .. } => DETACH_TOPIC,
            Self::RemoveTopic { .. } => REMOVE_TOPIC,
            Self::RestoreStream { .. } => RESTORE_STREAM,
            Self::RestoreTopic { .. } => RESTORE_TOPIC,
            Self::SetReadCache { .. } => SET_READ_CACHE,
            Self::AddPartitions { .. } => ADD_PARTITIONS,
            Self::RestorePartitions { .. } => RESTORE_PARTITIONS,
            Self::FollowSuccessor {
                restored_revision: None,
                ..
            } => FOLLOW_SUCCESSOR,
            Self::FollowSuccessor { .. } => FOLLOW_PROVEN_SUCCESSOR,
            Self::SetGeoMode { .. } => SET_GEO_MODE,
            Self::StartTiering { .. } => START_TIERING,
            Self::ProveTopics { .. } => PROVE_TOPICS,
            Self::FinishRecovery { .. } => FINISH_RECOVERY,
            Self::LegacyUnchecked(inner) => inner.base_kind(),
        }
    }

    const fn kind(&self) -> u8 {
        if let Self::LegacyUnchecked(inner) = self {
            inner.base_kind()
        } else {
            let kind = self.base_kind();
            if is_legacy_unguarded_kind(kind) {
                kind | RETIRE_GUARDED_KIND
            } else {
                kind
            }
        }
    }

    const fn source(&self) -> &ShadowStream {
        match self {
            Self::CreateStream { source, .. }
            | Self::RenameStream { source, .. }
            | Self::RemoveStream { source, .. }
            | Self::RestoreStream { source, .. }
            | Self::FollowSuccessor { source, .. }
            | Self::ProveTopics { source, .. }
            | Self::FinishRecovery { source } => source,
            Self::AdoptTopic { target, .. }
            | Self::DetachTopic { target, .. }
            | Self::RemoveTopic { target }
            | Self::RestoreTopic { target, .. }
            | Self::SetReadCache { target, .. }
            | Self::AddPartitions { target, .. }
            | Self::RestorePartitions { target, .. }
            | Self::SetGeoMode { target, .. }
            | Self::StartTiering { target, .. } => &target.source,
            Self::LegacyUnchecked(inner) => inner.source(),
        }
    }
}

// The body, all integers little-endian, a name as its length in one byte
// and its bytes:
//
//   kind u8 | origin name | cluster_uid u128 | peer stream_id u64
//   create stream: name
//   rename stream: stream_id u32 | name
//   remove stream: stream_id u32
//   adopt topic:   stream_id u32 | topic_id u32 | created_revision u64
//                  | create length u32 | create | retention | geo_mode u8
//   detach topic:  stream_id u32 | topic_id u32 | created_revision u64
//                  | deleted_at u64
//   remove topic:  stream_id u32 | topic_id u32 | created_revision u64
//   restore stream: name
//   restore topic: stream_id u32 | topic_id u32 | created_revision u64
//                  | create length u32 | create
//   set read cache: stream_id u32 | topic_id u32 | created_revision u64
//                  | read cache
//   add partitions: stream_id u32 | topic_id u32 | created_revision u64
//                  | partition_count u32 | create length u32 | create
//   restore partitions: as add partitions
//   follow successor: successor cluster_uid u128
//   set geo mode:  stream_id u32 | topic_id u32 | created_revision u64
//                  | geo_mode u8
//   start tiering: stream_id u32 | topic_id u32 | created_revision u64
//                  | here u8
//   prove topic:   stream_id u32 | topic_id u32 | created_revision u64
//   finish recovery: nothing
//
// A retention is message_expiry u64 | max_topic_size u64.
//
// A read cache is keys u8 | read_cache_size u64 | read_ahead u64. The keys
// have bit 1 when read_cache_size is set and bit 2 when read_ahead is. A size
// that is not set is zero.
//
// A restore carries this cluster's origin, the retired cluster's
// cluster_uid and the stream's id there.

const TARGET_LEN: usize = 4 + 4 + 8;
const RETENTION_LEN: usize = 8 + 8;
const READ_CACHE_LEN: usize = 1 + 8 + 8;

impl WireEncode for ShadowTopicRequest {
    fn encoded_size(&self) -> usize {
        let operation = self.operation();
        let source = operation.source();
        let head = 1 + 1 + source.origin.len() + 16 + 8;
        head + match operation {
            Self::CreateStream { name, .. } | Self::RestoreStream { name, .. } => {
                name.encoded_size()
            }
            Self::RenameStream { name, .. } => 4 + name.encoded_size(),
            Self::RemoveStream { .. } => 4,
            Self::AdoptTopic { create, .. } => {
                TARGET_LEN + 4 + create.encoded_size() + RETENTION_LEN + 1
            }
            Self::RestoreTopic { create, .. } => TARGET_LEN + 4 + create.encoded_size(),
            Self::DetachTopic { .. } => TARGET_LEN + 8,
            Self::RemoveTopic { .. } => TARGET_LEN,
            Self::ProveTopics { topics, .. } => 4 + topics.len() * TARGET_LEN,
            Self::FinishRecovery { .. } => 0,
            Self::SetReadCache { .. } => TARGET_LEN + READ_CACHE_LEN,
            Self::AddPartitions { create, .. } | Self::RestorePartitions { create, .. } => {
                TARGET_LEN + 4 + 4 + create.encoded_size()
            }
            Self::FollowSuccessor {
                restored_revision, ..
            } => 16 + restored_revision.map_or(0, |_| 8),
            Self::SetGeoMode { .. } | Self::StartTiering { .. } => TARGET_LEN + 1,
            Self::LegacyUnchecked(_) => unreachable!("operation() unwraps LegacyUnchecked"),
        }
    }

    #[expect(
        clippy::expect_used,
        reason = "an origin comes from the configuration, where `check_origin` admits at most \
                  `MAX_ORIGIN_LEN` (32) bytes, or from the shadow stream of committed state, \
                  which only `create_stream` sets, from a decoded `WireName` of at most 255 \
                  bytes, and which a checkpoint or a state transfer carries unchanged; and a \
                  create is either one that `fit_partitions_to_frame` fit into one prepare of \
                  the bus frame limit, which `MessageBusConfig::validate` caps at \
                  `MAX_MESSAGE_SIZE_UPPER_BYTES` (256 MiB), or one whose length `decode` read \
                  as a `u32`; and the proofs of one request are at most \
                  `MAX_PROOFS_PER_REQUEST`"
    )]
    fn encode(&self, buf: &mut BytesMut) {
        let operation = self.operation();
        let source = operation.source();
        buf.put_u8(self.kind());
        let origin = u8::try_from(source.origin.len()).expect("an origin fits a name");
        buf.put_u8(origin);
        buf.put_slice(source.origin.as_bytes());
        buf.put_u128_le(source.cluster_uid);
        buf.put_u64_le(source.stream_id);
        match operation {
            Self::CreateStream { name, .. } | Self::RestoreStream { name, .. } => name.encode(buf),
            Self::RenameStream {
                stream_id, name, ..
            } => {
                buf.put_u32_le(*stream_id);
                name.encode(buf);
            }
            Self::RemoveStream { stream_id, .. } => buf.put_u32_le(*stream_id),
            Self::AdoptTopic {
                target,
                create,
                retention,
                geo_mode,
                origin_tiers,
                published,
            } => {
                encode_create(target, create, buf);
                encode_retention(retention, buf);
                let tiers = if *origin_tiers { ORIGIN_TIERS } else { 0 };
                let published = if *published { PUBLISHED } else { 0 };
                buf.put_u8(geo_mode_code(*geo_mode) | tiers | published);
            }
            Self::RestoreTopic { target, create } => encode_create(target, create, buf),
            Self::DetachTopic { target, deleted_at } => {
                encode_target(target, buf);
                buf.put_u64_le(*deleted_at);
            }
            Self::RemoveTopic { target } => encode_target(target, buf),
            Self::ProveTopics { topics, .. } => {
                let count = u32::try_from(topics.len()).expect("the proofs fit u32");
                buf.put_u32_le(count);
                for topic in topics {
                    buf.put_u32_le(topic.stream_id);
                    buf.put_u32_le(topic.topic_id);
                    buf.put_u64_le(topic.created_revision);
                }
            }
            Self::StartTiering {
                target,
                here,
                published,
            } => {
                encode_target(target, buf);
                let here = if *here { TIERS_HERE } else { 0 };
                let published = if *published { TIERS_PUBLISHED } else { 0 };
                buf.put_u8(here | published);
            }
            Self::FinishRecovery { .. } => {}
            Self::SetReadCache { target, read_cache } => {
                encode_target(target, buf);
                encode_read_cache(*read_cache, buf);
            }
            Self::AddPartitions {
                target,
                partition_count,
                create,
            }
            | Self::RestorePartitions {
                target,
                partition_count,
                create,
            } => {
                encode_target(target, buf);
                buf.put_u32_le(*partition_count);
                let length = u32::try_from(create.encoded_size()).expect("a create fits u32");
                buf.put_u32_le(length);
                create.encode(buf);
            }
            Self::FollowSuccessor {
                successor,
                restored_revision,
                ..
            } => {
                buf.put_u128_le(*successor);
                if let Some(restored_revision) = restored_revision {
                    buf.put_u64_le(*restored_revision);
                }
            }
            Self::SetGeoMode { target, geo_mode } => {
                encode_target(target, buf);
                buf.put_u8(geo_mode_code(*geo_mode));
            }
            Self::LegacyUnchecked(_) => unreachable!("operation() unwraps LegacyUnchecked"),
        }
    }
}

fn encode_target(target: &ShadowTopicTarget, buf: &mut BytesMut) {
    buf.put_u32_le(target.stream_id);
    buf.put_u32_le(target.topic_id);
    buf.put_u64_le(target.created_revision);
}

#[expect(
    clippy::expect_used,
    reason = "a create is either one that `fit_partitions_to_frame` fit into one prepare of \
              the bus frame limit, which `MessageBusConfig::validate` caps at \
              `MAX_MESSAGE_SIZE_UPPER_BYTES` (256 MiB), or one whose length `decode` read as a \
              `u32`"
)]
fn encode_create(
    target: &ShadowTopicTarget,
    create: &CreateTopicWithAssignmentsRequest,
    buf: &mut BytesMut,
) {
    encode_target(target, buf);
    let length = u32::try_from(create.encoded_size()).expect("a create fits u32");
    buf.put_u32_le(length);
    create.encode(buf);
}

fn encode_retention(retention: &ShadowRetention, buf: &mut BytesMut) {
    buf.put_u64_le(retention.message_expiry);
    buf.put_u64_le(retention.max_topic_size);
}

const fn geo_mode_code(geo_mode: GeoMode) -> u8 {
    match geo_mode {
        GeoMode::Geo => 0,
        GeoMode::GeoTiered => 1,
        GeoMode::GeoLink => 2,
    }
}

fn decode_geo_mode(buf: &[u8], position: usize) -> Result<GeoMode, WireError> {
    geo_mode_of_code(read_u8(buf, position)?)
}

fn geo_mode_of_code(code: u8) -> Result<GeoMode, WireError> {
    match code {
        0 => Ok(GeoMode::Geo),
        1 => Ok(GeoMode::GeoTiered),
        2 => Ok(GeoMode::GeoLink),
        code => Err(WireError::Validation(
            format!("unknown geo mode {code} of a shadow topic").into(),
        )),
    }
}

fn decode_retention(buf: &[u8], position: usize) -> Result<ShadowRetention, WireError> {
    Ok(ShadowRetention {
        message_expiry: read_u64_le(buf, position)?,
        max_topic_size: read_u64_le(buf, position + 8)?,
    })
}

fn encode_read_cache(read_cache: ShadowReadCache, buf: &mut BytesMut) {
    let mut keys = 0;
    if read_cache.size.is_some() {
        keys |= READ_CACHE_SIZE_KEY;
    }
    if read_cache.read_ahead.is_some() {
        keys |= READ_AHEAD_KEY;
    }
    buf.put_u8(keys);
    buf.put_u64_le(read_cache.size.unwrap_or(0));
    buf.put_u64_le(read_cache.read_ahead.unwrap_or(0));
}

fn decode_read_cache(buf: &[u8], position: usize) -> Result<ShadowReadCache, WireError> {
    let keys = read_u8(buf, position)?;
    if keys & !(READ_CACHE_SIZE_KEY | READ_AHEAD_KEY) != 0 {
        return Err(WireError::Validation(
            format!("unknown read cache keys {keys:#04x} of a shadow topic").into(),
        ));
    }
    let size = |key: u8, offset: usize| -> Result<Option<u64>, WireError> {
        match (keys & key != 0, read_u64_le(buf, position + offset)?) {
            (true, bytes) => Ok(Some(bytes)),
            (false, 0) => Ok(None),
            (false, _) => Err(WireError::Validation(
                "a read cache size without its key of a shadow topic".into(),
            )),
        }
    };
    Ok(ShadowReadCache {
        size: size(READ_CACHE_SIZE_KEY, 1)?,
        read_ahead: size(READ_AHEAD_KEY, 1 + 8)?,
    })
}

impl WireDecode for ShadowTopicRequest {
    fn decode(buf: &[u8]) -> Result<(Self, usize), WireError> {
        let raw_kind = read_u8(buf, 0)?;
        let guarded = raw_kind & RETIRE_GUARDED_KIND != 0;
        let kind = raw_kind & !RETIRE_GUARDED_KIND;
        if guarded && !is_legacy_unguarded_kind(kind) {
            return Err(WireError::Validation(
                format!("unknown shadow topic request kind {raw_kind}").into(),
            ));
        }
        let (origin, origin_len) = WireName::decode(slice_from(buf, 1)?)?;
        let mut position = 1 + origin_len;
        let cluster_uid = read_u128_le(buf, position)?;
        position += 16;
        let peer_stream_id = read_u64_le(buf, position)?;
        position += 8;
        let source = ShadowStream {
            origin: origin.as_str().to_owned(),
            cluster_uid,
            stream_id: peer_stream_id,
        };
        let request = match kind {
            CREATE_STREAM | RESTORE_STREAM => {
                let (name, consumed) = WireName::decode(slice_from(buf, position)?)?;
                position += consumed;
                if kind == CREATE_STREAM {
                    Self::CreateStream { source, name }
                } else {
                    Self::RestoreStream { source, name }
                }
            }
            RENAME_STREAM => {
                let stream_id = read_u32_le(buf, position)?;
                let (name, consumed) = WireName::decode(slice_from(buf, position + 4)?)?;
                position += 4 + consumed;
                Self::RenameStream {
                    stream_id,
                    source,
                    name,
                }
            }
            REMOVE_STREAM => {
                let stream_id = read_u32_le(buf, position)?;
                position += 4;
                Self::RemoveStream { stream_id, source }
            }
            FOLLOW_SUCCESSOR | FOLLOW_PROVEN_SUCCESSOR => {
                let successor = read_u128_le(buf, position)?;
                position += 16;
                let restored_revision = if kind == FOLLOW_PROVEN_SUCCESSOR {
                    position += 8;
                    Some(read_u64_le(buf, position - 8)?)
                } else {
                    None
                };
                Self::FollowSuccessor {
                    source,
                    successor,
                    restored_revision,
                }
            }
            FINISH_RECOVERY => Self::FinishRecovery { source },
            PROVE_TOPICS => {
                let (topics, consumed) = decode_proofs(buf, position)?;
                position += consumed;
                Self::ProveTopics { source, topics }
            }
            ADOPT_TOPIC | DETACH_TOPIC | REMOVE_TOPIC | RESTORE_TOPIC | SET_READ_CACHE
            | ADD_PARTITIONS | RESTORE_PARTITIONS | SET_GEO_MODE | START_TIERING => {
                let target = ShadowTopicTarget {
                    stream_id: read_u32_le(buf, position)?,
                    source,
                    topic_id: read_u32_le(buf, position + 4)?,
                    created_revision: read_u64_le(buf, position + 8)?,
                };
                position += TARGET_LEN;
                let (request, consumed) = decode_topic_request(kind, target, buf, position)?;
                position += consumed;
                request
            }
            _ => {
                return Err(WireError::Validation(
                    format!("unknown shadow topic request kind {raw_kind}").into(),
                ));
            }
        };
        let request = if !guarded && is_legacy_unguarded_kind(kind) {
            Self::LegacyUnchecked(Box::new(request))
        } else {
            request
        };
        Ok((request, position))
    }
}

/// The topics of a [`ShadowTopicRequest::ProveTopics`] at `position`, and how
/// many bytes they take.
fn decode_proofs(buf: &[u8], position: usize) -> Result<(Vec<ProvenTopic>, usize), WireError> {
    let count = read_u32_le(buf, position)? as usize;
    if count > MAX_PROOFS_PER_REQUEST {
        return Err(WireError::Validation(
            format!("a request proves at most {MAX_PROOFS_PER_REQUEST} topics, got {count}").into(),
        ));
    }
    let mut topics = Vec::with_capacity(count);
    let mut at = position + 4;
    for _ in 0..count {
        topics.push(ProvenTopic {
            stream_id: read_u32_le(buf, at)?,
            topic_id: read_u32_le(buf, at + 4)?,
            created_revision: read_u64_le(buf, at + 8)?,
        });
        at += TARGET_LEN;
    }
    Ok((topics, at - position))
}

/// The request of `kind` on the shadow topic `target`, from its fields at
/// `position`, and how many bytes they take.
fn decode_topic_request(
    kind: u8,
    target: ShadowTopicTarget,
    buf: &[u8],
    position: usize,
) -> Result<(ShadowTopicRequest, usize), WireError> {
    let request = match kind {
        ADOPT_TOPIC | RESTORE_TOPIC => {
            let length = read_u32_le(buf, position)? as usize;
            let bytes = read_bytes(buf, position + 4, length)?;
            let create = Box::new(CreateTopicWithAssignmentsRequest::decode_from(bytes)?);
            if kind == RESTORE_TOPIC {
                return Ok((
                    ShadowTopicRequest::RestoreTopic { target, create },
                    4 + length,
                ));
            }
            let at = position + 4 + length;
            let retention = decode_retention(buf, at)?;
            let mode = read_u8(buf, at + RETENTION_LEN)?;
            let geo_mode = geo_mode_of_code(mode & !(ORIGIN_TIERS | PUBLISHED))?;
            return Ok((
                ShadowTopicRequest::AdoptTopic {
                    target,
                    create,
                    retention,
                    geo_mode,
                    origin_tiers: mode & ORIGIN_TIERS != 0,
                    published: mode & PUBLISHED != 0,
                },
                4 + length + RETENTION_LEN + 1,
            ));
        }
        DETACH_TOPIC => (
            ShadowTopicRequest::DetachTopic {
                target,
                deleted_at: read_u64_le(buf, position)?,
            },
            8,
        ),
        SET_READ_CACHE => (
            ShadowTopicRequest::SetReadCache {
                target,
                read_cache: decode_read_cache(buf, position)?,
            },
            READ_CACHE_LEN,
        ),
        START_TIERING => {
            let flags = read_u8(buf, position)?;
            if flags & !(TIERS_HERE | TIERS_PUBLISHED) != 0 {
                return Err(WireError::Validation(
                    format!("a start of tiering has no flags {flags:#x}").into(),
                ));
            }
            (
                ShadowTopicRequest::StartTiering {
                    target,
                    here: flags & TIERS_HERE != 0,
                    published: flags & TIERS_PUBLISHED != 0,
                },
                1,
            )
        }
        SET_GEO_MODE => (
            ShadowTopicRequest::SetGeoMode {
                target,
                geo_mode: decode_geo_mode(buf, position)?,
            },
            1,
        ),
        ADD_PARTITIONS | RESTORE_PARTITIONS => {
            let partition_count = read_u32_le(buf, position)?;
            let length = read_u32_le(buf, position + 4)? as usize;
            let bytes = read_bytes(buf, position + 8, length)?;
            let create = Box::new(CreatePartitionsWithAssignmentsRequest::decode_from(bytes)?);
            let request = if kind == ADD_PARTITIONS {
                ShadowTopicRequest::AddPartitions {
                    target,
                    partition_count,
                    create,
                }
            } else {
                ShadowTopicRequest::RestorePartitions {
                    target,
                    partition_count,
                    create,
                }
            };
            (request, 8 + length)
        }
        _ => (ShadowTopicRequest::RemoveTopic { target }, 0),
    };
    Ok(request)
}

fn slice_from(buf: &[u8], offset: usize) -> Result<&[u8], WireError> {
    buf.get(offset..).ok_or(WireError::UnexpectedEof {
        offset,
        need: 1,
        have: 0,
    })
}

/// A geo peer that never returns, which this cluster no longer follows.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RetiredOrigin {
    /// The cluster lifetimes that the shadow streams of the origin came
    /// from when it retired, in ascending order.
    pub cluster_uids: Vec<u128>,
    /// When the retirement committed, in microseconds since the Unix epoch.
    pub retired_at: u64,
}

impl StreamsInner {
    /// The cluster lifetimes that committed metadata knows for the peer
    /// `origin`: the ones its shadow streams came from, and for a retired
    /// origin the ones its retirement recorded. Empty before this cluster
    /// adopted a stream of the origin.
    #[must_use]
    pub fn recorded_cluster_uids(&self, origin: &str) -> BTreeSet<u128> {
        self.recorded_clusters()
            .filter(|(of, _)| *of == origin)
            .map(|(_, cluster_uid)| cluster_uid)
            .collect()
    }

    /// [`Self::recorded_cluster_uids`] of every origin that it is not empty
    /// for, from one pass over the streams.
    #[must_use]
    pub fn recorded_cluster_uids_by_origin(&self) -> BTreeMap<String, BTreeSet<u128>> {
        let mut recorded: BTreeMap<String, BTreeSet<u128>> = BTreeMap::new();
        for (origin, cluster_uid) in self.recorded_clusters() {
            if let Some(clusters) = recorded.get_mut(origin) {
                let _: bool = clusters.insert(cluster_uid);
            } else {
                let _: Option<BTreeSet<u128>> =
                    recorded.insert(origin.to_owned(), BTreeSet::from([cluster_uid]));
            }
        }
        recorded
    }

    /// Each origin with a cluster lifetime that a shadow stream or a
    /// retirement recorded of it.
    fn recorded_clusters(&self) -> impl Iterator<Item = (&str, u128)> {
        let streams = self
            .items
            .iter()
            .filter_map(|(_, stream)| stream.shadow.as_ref())
            .map(|source| (source.origin.as_str(), source.cluster_uid));
        let retired = self.retired_origins.iter().flat_map(|(origin, retired)| {
            retired
                .cluster_uids
                .iter()
                .map(move |&cluster_uid| (origin.as_str(), cluster_uid))
        });
        streams.chain(retired)
    }
}

impl StateHandler for RetireGeoOriginRequest {
    type State = StreamsInner;

    /// Retire the origin once. Retiring it again changes nothing, so a
    /// retried command keeps the first time.
    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let origin = self.origin.as_str();
        if !state.retired_origins.contains_key(origin) {
            let cluster_uids: BTreeSet<u128> = state
                .items
                .iter()
                .filter_map(|(_, stream)| stream.shadow.as_ref())
                .filter(|source| source.origin == origin)
                .map(|source| source.cluster_uid)
                .collect();
            let _: Option<RetiredOrigin> = state.retired_origins.insert(
                origin.to_owned(),
                RetiredOrigin {
                    cluster_uids: cluster_uids.into_iter().collect(),
                    retired_at: timestamp.as_micros(),
                },
            );
        }
        ApplyReply::ok(Bytes::new())
    }
}

impl StateHandler for ShadowTopicRequest {
    type State = StreamsInner;

    fn apply(&self, state: &mut StreamsInner, timestamp: IggyTimestamp) -> ApplyReply {
        let (operation, check_legacy_follow) = if let Self::LegacyUnchecked(inner) = self {
            (inner.operation(), false)
        } else {
            (self, true)
        };
        if let Some(refusal) = retired_origin_refusal(operation, state, check_legacy_follow) {
            return refusal;
        }
        state.shadow_write = true;
        let reply = match operation {
            Self::CreateStream { source, name } => create_stream(state, source, name, timestamp),
            Self::RenameStream {
                stream_id,
                source,
                name,
            } => rename_stream(state, *stream_id, source, name),
            Self::RemoveStream { stream_id, source } => {
                remove_stream(state, *stream_id, source, timestamp)
            }
            Self::AdoptTopic {
                target,
                create,
                retention,
                geo_mode,
                origin_tiers,
                published,
            } => {
                let shadow = ShadowTopic {
                    created_revision: target.created_revision,
                    deleted_at: None,
                    retention: *retention,
                    geo_mode: *geo_mode,
                    origin_tiers: *origin_tiers,
                    published: *published,
                    proven_from: None,
                    not_restored: false,
                };
                adopt_topic(state, target, create, shadow, timestamp)
            }
            Self::DetachTopic { target, deleted_at } => detach_topic(state, target, *deleted_at),
            Self::RemoveTopic { target } => remove_topic(state, target, timestamp),
            Self::RestoreStream { source, name } => restore_stream(state, source, name, timestamp),
            Self::RestoreTopic { target, create } => {
                restore_topic(state, target, create, timestamp)
            }
            Self::SetReadCache { target, read_cache } => set_read_cache(state, target, *read_cache),
            Self::AddPartitions {
                target,
                partition_count,
                create,
            } => add_shadow_partitions(state, target, *partition_count, create, timestamp),
            Self::RestorePartitions {
                target,
                partition_count,
                create,
            } => restore_partitions(state, target, *partition_count, create, timestamp),
            Self::FollowSuccessor {
                source,
                successor,
                restored_revision,
            } => follow_successor(state, source, *successor, *restored_revision),
            Self::SetGeoMode { target, geo_mode } => set_geo_mode(state, target, *geo_mode),
            Self::StartTiering {
                target,
                here,
                published,
            } => start_tiering(state, target, *here, *published),
            Self::ProveTopics { source, topics } => prove_topics(state, source, topics),
            Self::FinishRecovery { source } => finish_recovery(state, source, timestamp),
            Self::LegacyUnchecked(_) => unreachable!("operation() unwraps LegacyUnchecked"),
        };
        state.shadow_write = false;
        reply
    }
}

/// Refuse any shadow follow operation for an origin that already retired,
/// while leaving cleanup and recovery operations allowed. When replaying a
/// pre-revision-23 entry (`check_legacy_follow == false`), preserve the
/// original rules that refused only `SetReadCache`, `AddPartitions`,
/// `SetGeoMode` and `StartTiering`.
fn retired_origin_refusal(
    request: &ShadowTopicRequest,
    state: &StreamsInner,
    check_legacy_follow: bool,
) -> Option<ApplyReply> {
    let refusal = match request {
        ShadowTopicRequest::CreateStream { .. }
        | ShadowTopicRequest::RenameStream { .. }
        | ShadowTopicRequest::FollowSuccessor { .. }
            if check_legacy_follow =>
        {
            ShadowTopicResult::StreamNotFound
        }
        ShadowTopicRequest::AdoptTopic { .. }
        | ShadowTopicRequest::DetachTopic { .. }
        | ShadowTopicRequest::ProveTopics { .. }
            if check_legacy_follow =>
        {
            ShadowTopicResult::TopicNotFound
        }
        ShadowTopicRequest::SetReadCache { .. }
        | ShadowTopicRequest::AddPartitions { .. }
        | ShadowTopicRequest::SetGeoMode { .. }
        | ShadowTopicRequest::StartTiering { .. } => ShadowTopicResult::TopicNotFound,
        ShadowTopicRequest::CreateStream { .. }
        | ShadowTopicRequest::RenameStream { .. }
        | ShadowTopicRequest::RemoveStream { .. }
        | ShadowTopicRequest::AdoptTopic { .. }
        | ShadowTopicRequest::DetachTopic { .. }
        | ShadowTopicRequest::RemoveTopic { .. }
        | ShadowTopicRequest::RestoreStream { .. }
        | ShadowTopicRequest::RestoreTopic { .. }
        | ShadowTopicRequest::RestorePartitions { .. }
        | ShadowTopicRequest::FollowSuccessor { .. }
        | ShadowTopicRequest::ProveTopics { .. }
        | ShadowTopicRequest::FinishRecovery { .. }
        | ShadowTopicRequest::LegacyUnchecked(_) => return None,
    };
    state
        .retired_origins
        .contains_key(request.source().origin.as_str())
        .then(|| ApplyReply::err(refusal))
}

/// Move every shadow stream of `source.origin` that came from
/// `source.cluster_uid` to `successor`. A stream that came from `successor`
/// already shadows the same peer stream as one that would move: the request
/// changes nothing then.
///
/// The linked topics wait for their proof from then on. A successor gives
/// every topic it creates a revision above `restored_revision`, so one at or
/// below it under the key of a shadow topic is the restored topic.
fn follow_successor(
    state: &mut StreamsInner,
    source: &ShadowStream,
    successor: u128,
    restored_revision: Option<u64>,
) -> ApplyReply {
    let follows = |shadow: &ShadowStream| {
        shadow.origin == source.origin && shadow.cluster_uid == source.cluster_uid
    };
    let moving: Vec<(usize, u64)> = state
        .items
        .iter()
        .filter_map(|(stream_id, stream)| {
            stream
                .shadow
                .as_ref()
                .filter(|shadow| follows(shadow))
                .map(|shadow| (stream_id, shadow.stream_id))
        })
        .collect();
    let taken = state.items.iter().any(|(_, stream)| {
        stream.shadow.as_ref().is_some_and(|shadow| {
            shadow.origin == source.origin
                && shadow.cluster_uid == successor
                && moving
                    .iter()
                    .any(|(_, peer_stream)| *peer_stream == shadow.stream_id)
        })
    });
    if taken || successor == source.cluster_uid {
        return ApplyReply::err(ShadowTopicResult::StreamNameAlreadyExists);
    }
    for (stream_id, _) in moving {
        if let Some(stream) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
            && let Some(shadow) = stream.shadow.as_mut()
        {
            shadow.cluster_uid = successor;
            let Some(restored_revision) = restored_revision else {
                continue;
            };
            for (_, topic) in &mut stream.topics {
                if let Some(topic_shadow) = topic.shadow.as_mut().filter(|held| held.is_linked()) {
                    let _: &mut u128 = topic_shadow.proven_from.get_or_insert(source.cluster_uid);
                    topic_shadow.not_restored |= topic_shadow.created_revision > restored_revision;
                }
            }
        }
    }
    ApplyReply::ok(Bytes::new())
}

/// Record that this cluster succeeded the retired cluster of `source`, and
/// raise the revision above every one that cluster gave a topic. A peer
/// tells the incarnations of a topic apart by its revision alone, so a topic
/// created from now on cannot pass for one that the retired cluster never
/// stored. No cluster commits a million operations a second for its whole
/// life, so the commit time in microseconds is above all of them while the
/// clocks agree. Where they do not, the revision that the restores reached
/// still tells a restored topic from one created since under the key of a
/// topic that the recovery could not restore.
///
/// Refused while the cluster holds a geo topic that no recovery restored:
/// its revision may be one of the retired cluster.
fn finish_recovery(
    state: &mut StreamsInner,
    source: &ShadowStream,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    if state.predecessors.contains(&source.cluster_uid) {
        return ApplyReply::ok(Bytes::new());
    }
    let created_here = state
        .items
        .iter()
        .flat_map(|(_, stream)| stream.topics.iter())
        .any(|(_, topic)| topic.is_geo() && topic.recovered_from.is_none());
    if created_here {
        return ApplyReply::err(ShadowTopicResult::StreamNotEmpty);
    }
    let _: bool = state.predecessors.insert(source.cluster_uid);
    state.restored_revision = Some(state.revision);
    state.revision = state.revision.max(timestamp.as_micros());
    ApplyReply::ok(Bytes::new())
}

/// The shadow stream `stream_id` when it still shadows `source`.
fn shadow_stream_id(state: &StreamsInner, stream_id: u32, source: &ShadowStream) -> Option<usize> {
    let stream_id = stream_id as usize;
    state
        .items
        .get(stream_id)
        .is_some_and(|stream| stream.shadow.as_ref() == Some(source))
        .then_some(stream_id)
}

fn create_stream(
    state: &mut StreamsInner,
    source: &ShadowStream,
    name: &WireName,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    if !is_shadow_stream_name(name.as_str()) {
        return ApplyReply::err(ShadowTopicResult::InvalidStreamName);
    }
    let name: Arc<str> = Arc::from(name.as_str());
    if let Some(&existing) = state.index.get(&name) {
        return if state.items[existing].shadow.as_ref() == Some(source) {
            ApplyReply::ok(Bytes::new())
        } else {
            ApplyReply::err(ShadowTopicResult::StreamNameAlreadyExists)
        };
    }
    // One shadow stream per stream of a peer, whatever its name.
    if state
        .items
        .iter()
        .any(|(_, stream)| stream.shadow.as_ref() == Some(source))
    {
        return ApplyReply::err(ShadowTopicResult::StreamNameAlreadyExists);
    }
    let id = state.items.vacant_key();
    if !admits_slab_key(id, MAX_STREAMS) {
        return ApplyReply::err(ShadowTopicResult::TooManyStreams);
    }
    let mut new_stream =
        Stream::with_stats(name.clone(), timestamp, state.stats_registry.stream(id));
    new_stream.id = id;
    new_stream.created_op = state.apply_context.metadata_op;
    new_stream.shadow = Some(source.clone());
    let inserted = state
        .items
        .insert(Arc::new(new_stream), state.apply_context.metadata_op);
    debug_assert_eq!(inserted, id, "vacant_key must match the insert slot");
    let _: Option<usize> = state.index.insert(name, id);
    let _: bool = state.created_index.insert((timestamp.as_micros(), id));
    let changes = state
        .items
        .get(id)
        .and_then(|stream| stream_body(stream))
        .map(|body| {
            AppliedChange::new(
                &WireMetadataChange::StreamCreated(body),
                change_actor(&state.apply_context),
            )
        })
        .into_iter()
        .collect();
    ApplyReply {
        changes,
        ..ApplyReply::ok(Bytes::new())
    }
}

fn rename_stream(
    state: &mut StreamsInner,
    stream_id: u32,
    source: &ShadowStream,
    name: &WireName,
) -> ApplyReply {
    let Some(stream_id) = shadow_stream_id(state, stream_id, source) else {
        return ApplyReply::err(ShadowTopicResult::StreamNotFound);
    };
    if !is_shadow_stream_name(name.as_str()) {
        return ApplyReply::err(ShadowTopicResult::InvalidStreamName);
    }
    let name: Arc<str> = Arc::from(name.as_str());
    match state.index.get(&name) {
        Some(&existing) if existing == stream_id => return ApplyReply::ok(Bytes::new()),
        Some(_) => return ApplyReply::err(ShadowTopicResult::StreamNameAlreadyExists),
        None => {}
    }
    let Some(stream) = state
        .items
        .make_mut(stream_id, state.apply_context.metadata_op)
    else {
        return ApplyReply::err(ShadowTopicResult::StreamNotFound);
    };
    let _: Option<usize> = state.index.remove(&stream.name);
    stream.name = name.clone();
    let _: Option<usize> = state.index.insert(name, stream_id);
    let changes = stream_body(&state.items[stream_id])
        .map(|body| {
            AppliedChange::new(
                &WireMetadataChange::StreamUpdated(body),
                change_actor(&state.apply_context),
            )
        })
        .into_iter()
        .collect();
    ApplyReply {
        changes,
        ..ApplyReply::ok(Bytes::new())
    }
}

fn remove_stream(
    state: &mut StreamsInner,
    stream_id: u32,
    source: &ShadowStream,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    let Some(stream_id) = shadow_stream_id(state, stream_id, source) else {
        return ApplyReply::err(ShadowTopicResult::StreamNotFound);
    };
    if !state.items[stream_id].topics.is_empty() {
        return ApplyReply::err(ShadowTopicResult::StreamNotEmpty);
    }
    let Ok(wire_stream_id) = u32::try_from(stream_id) else {
        return ApplyReply::err(ShadowTopicResult::StreamNotFound);
    };
    DeleteStreamRequest {
        stream_id: WireIdentifier::numeric(wire_stream_id),
    }
    .apply(state, timestamp)
}

/// The shadow topic `target` names, as `(stream_id, topic_id)`, when it is
/// still the peer's incarnation `target` names.
fn shadow_topic_ids(state: &StreamsInner, target: &ShadowTopicTarget) -> Option<(usize, usize)> {
    let stream_id = shadow_stream_id(state, target.stream_id, &target.source)?;
    let topic_id = target.topic_id as usize;
    state.items[stream_id]
        .topics
        .get(topic_id)
        .and_then(|topic| topic.shadow)
        .is_some_and(|shadow| shadow.created_revision == target.created_revision)
        .then_some((stream_id, topic_id))
}

fn adopt_topic(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    create: &CreateTopicWithAssignmentsRequest,
    shadow: ShadowTopic,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    if shadow_topic_ids(state, target).is_some() {
        return ApplyReply::ok(Bytes::new());
    }
    let Some(stream_id) = shadow_stream_id(state, target.stream_id, &target.source) else {
        return ApplyReply::err(ShadowTopicResult::StreamNotFound);
    };
    let fixed = FixedTopic::Shadow {
        topic_id: target.topic_id as usize,
        shadow,
    };
    // Every `geo_link` topic tiered before one could go without, and an
    // adoption from then names no choice. One written since always does.
    let tiered_storage = HeaderKey::from(OptionKey::TieredStorage);
    if shadow.is_linked()
        && let Ok(options) = resource_options_from_wire(&create.request.options, true)
        && !options.contains_key(&tiered_storage)
        && let Ok(mut derived) = resource_options_from_wire(&create.derived_options, false)
    {
        let _: Option<OptionValue> = derived.insert(
            tiered_storage,
            OptionValue::derived(HeaderValue::from(true)),
        );
        let Ok(derived) = resource_options_to_wire(&derived, OptionsProvenance::Derived) else {
            return ApplyReply::err(ShadowTopicResult::TopicNotFound);
        };
        let mut create = create.clone();
        create.derived_options = derived;
        return create_topic(state, stream_id, Some(fixed), &create, timestamp);
    }
    create_topic(state, stream_id, Some(fixed), create, timestamp)
}

fn detach_topic(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    deleted_at: u64,
) -> ApplyReply {
    let Some((stream_id, topic_id)) = shadow_topic_ids(state, target) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    // Read first: `make_mut` copies a stream that a checkpoint capture shares.
    let attached = state.items[stream_id]
        .topics
        .get(topic_id)
        .and_then(|topic| topic.shadow.as_ref())
        .is_some_and(|shadow| shadow.deleted_at.is_none());
    if attached
        && let Some(shadow) = state
            .items
            .make_mut(stream_id, state.apply_context.metadata_op)
            .and_then(|stream| stream.topics.get_mut(topic_id))
            .and_then(|topic| topic.shadow.as_mut())
    {
        shadow.deleted_at = Some(deleted_at);
    }
    ApplyReply::ok(Bytes::new())
}

fn remove_topic(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    let Some((stream_id, topic_id)) = shadow_topic_ids(state, target) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let (Ok(stream_id), Ok(topic_id)) = (u32::try_from(stream_id), u32::try_from(topic_id)) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    DeleteTopicRequest {
        stream_id: WireIdentifier::numeric(stream_id),
        topic_id: WireIdentifier::numeric(topic_id),
    }
    .apply(state, timestamp)
}

/// Write `read_cache` into the stored options of the shadow topic `target`
/// names. A client's update can set these keys and not remove them, so the
/// entry of a size that the peer no longer sets is removed here, and the
/// nodes apply their own setting again.
///
/// A retired origin is followed no more, so an update that its retirement
/// overtook in the log changes nothing.
fn set_read_cache(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    read_cache: ShadowReadCache,
) -> ApplyReply {
    let Some((stream_id, topic_id)) = shadow_topic_ids(state, target) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    // Read first: `make_mut` copies a stream that a checkpoint capture shares.
    let current_stream = &state.items[stream_id];
    let Some(current_topic) = current_stream.topics.get(topic_id) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let before = topic_body(current_stream, current_topic);
    let mut options = current_topic.options.clone();
    read_cache.store_in(&mut options);
    let Some(stream) = state
        .items
        .make_mut(stream_id, state.apply_context.metadata_op)
    else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let Some(updated_topic) = stream.topics.get_mut(topic_id) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    updated_topic.set_options(options);
    topic_updated_reply(state, (stream_id, topic_id), before.as_ref())
}

/// Record that the topic of the linked shadow topic `target` names tiers in
/// the peer, and turn `tiered_storage` on for the shadow topic when it tiers
/// `here` too. Its partitions start their chains once their nodes apply it,
/// as those of a normal topic do after an update. Nothing turns it off again.
/// `published` records that the peer's store held the topic's object.
///
/// A retired origin is followed no more, so a start that its retirement
/// overtook in the log changes nothing.
fn start_tiering(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    here: bool,
    published: bool,
) -> ApplyReply {
    let Some((stream_id, topic_id)) = shadow_topic_ids(state, target) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    // Read first: `make_mut` copies a stream that a checkpoint capture shares.
    let current_stream = &state.items[stream_id];
    let Some(current_topic) = current_stream.topics.get(topic_id) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let Some(shadow) = current_topic.shadow.filter(ShadowTopic::is_linked) else {
        return ApplyReply::ok(Bytes::new());
    };
    let starts = here && !current_topic.resolved.tiered_storage;
    if !starts && current_topic.origin_tiers() && (shadow.published || !published) {
        return ApplyReply::ok(Bytes::new());
    }
    let before = topic_body(current_stream, current_topic);
    let has_partitions = !current_topic.partitions.is_empty();
    let mut options = current_topic.options.clone();
    if starts {
        let _: Option<OptionValue> = options.insert(
            HeaderKey::from(OptionKey::TieredStorage),
            OptionValue::explicit(HeaderValue::from(true)),
        );
    }
    let Some(stream) = state
        .items
        .make_mut(stream_id, state.apply_context.metadata_op)
    else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let Some(updated_topic) = stream.topics.get_mut(topic_id) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    updated_topic.shadow = Some(ShadowTopic {
        origin_tiers: true,
        published: shadow.published || published,
        ..shadow
    });
    updated_topic.set_options(options);
    let reply = topic_updated_reply(state, (stream_id, topic_id), before.as_ref());
    if starts && has_partitions {
        state.revision = state.revision.wrapping_add(1);
        state.record_topic_partition_changes(
            stream_id,
            topic_id,
            PartitionChangeKind::TieringEnabled,
        );
    }
    reply
}

/// The reply of an operation that changed the topic `(stream_id, topic_id)`,
/// with the change that the log records unless the topic looks as `before`.
fn topic_updated_reply(
    state: &StreamsInner,
    (stream_id, topic_id): (usize, usize),
    before: Option<&WireTopicBody>,
) -> ApplyReply {
    let changes = state
        .items
        .get(stream_id)
        .and_then(|stream| topic_body(stream, stream.topics.get(topic_id)?))
        .filter(|after| before != Some(after))
        .map(|body| {
            AppliedChange::new(
                &WireMetadataChange::TopicUpdated(body),
                change_actor(&state.apply_context),
            )
        })
        .into_iter()
        .collect();
    ApplyReply {
        changes,
        ..ApplyReply::ok(Bytes::new())
    }
}

/// Let the link feed the shadow topics `proven` names of `source` again, see
/// [`ShadowTopic::proven_from`].
fn prove_topics(
    state: &mut StreamsInner,
    source: &ShadowStream,
    proven: &[ProvenTopic],
) -> ApplyReply {
    for topic in proven {
        let (stream_id, topic_id) = (topic.stream_id as usize, topic.topic_id as usize);
        // Read first: `make_mut` copies a stream that a checkpoint capture
        // shares.
        let unproven = state
            .items
            .get(stream_id)
            .filter(|stream| {
                stream.shadow.as_ref().is_some_and(|shadow| {
                    shadow.origin == source.origin && shadow.cluster_uid == source.cluster_uid
                })
            })
            .and_then(|stream| stream.topics.get(topic_id)?.shadow)
            .is_some_and(|shadow| {
                shadow.is_unproven()
                    && !shadow.not_restored
                    && shadow.created_revision == topic.created_revision
            });
        if unproven
            && let Some(shadow) = state
                .items
                .make_mut(stream_id, state.apply_context.metadata_op)
                .and_then(|stream| stream.topics.get_mut(topic_id))
                .and_then(|held| held.shadow.as_mut())
        {
            shadow.proven_from = None;
        }
    }
    ApplyReply::ok(Bytes::new())
}

/// Make the shadow topic `target` names report `geo_mode`, the mode its
/// peer switched to. Only a switch between `geo` and `geo_tiered` changes
/// anything: a linked shadow topic holds its own copy of the log, and one
/// that reads its peer's store does not, so neither can become the other.
///
/// A retired origin is followed no more, so a switch that its retirement
/// overtook in the log changes nothing.
fn set_geo_mode(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    geo_mode: GeoMode,
) -> ApplyReply {
    let Some((stream_id, topic_id)) = shadow_topic_ids(state, target) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    // Read first: `make_mut` copies a stream that a checkpoint capture shares.
    let current_stream = &state.items[stream_id];
    let Some(current_topic) = current_stream.topics.get(topic_id) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let Some(shadow) = current_topic.shadow else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    if shadow.geo_mode == geo_mode || shadow.is_linked() || geo_mode.is_link() {
        return ApplyReply::ok(Bytes::new());
    }
    let before = topic_body(current_stream, current_topic);
    let options = current_topic.options.clone();
    let Some(stream) = state
        .items
        .make_mut(stream_id, state.apply_context.metadata_op)
    else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let Some(updated_topic) = stream.topics.get_mut(topic_id) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    updated_topic.shadow = Some(ShadowTopic { geo_mode, ..shadow });
    updated_topic.set_options(options);
    topic_updated_reply(state, (stream_id, topic_id), before.as_ref())
}

/// Add the partitions of `create` to the shadow topic `target` names. A
/// topic that holds `partition_count` partitions or more already changes
/// nothing, so a retried or stale growth never removes or duplicates one.
fn add_shadow_partitions(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    partition_count: u32,
    create: &CreatePartitionsWithAssignmentsRequest,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    let Some((stream_id, topic_id)) = shadow_topic_ids(state, target) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let Some(topic) = state.items[stream_id].topics.get(topic_id) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    if topic.shadow.is_some_and(|shadow| shadow.is_detached()) {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    }
    grow_to(
        state,
        (stream_id, topic_id),
        partition_count,
        create,
        timestamp,
    )
}

/// Add the partitions of `create` to the restored topic `target` names, as
/// [`add_shadow_partitions`] does to a shadow topic.
fn restore_partitions(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    partition_count: u32,
    create: &CreatePartitionsWithAssignmentsRequest,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    if restored_partitions(state, target).is_none() {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    }
    let ids = (target.stream_id as usize, target.topic_id as usize);
    grow_to(state, ids, partition_count, create, timestamp)
}

/// How many partitions the topic that a restore of `target` created holds,
/// `None` while no topic of this cluster is that one.
#[must_use]
pub fn restored_partitions(state: &StreamsInner, target: &ShadowTopicTarget) -> Option<usize> {
    state
        .items
        .get(target.stream_id as usize)
        .filter(|stream| stream.shadow.is_none() && stream.id as u64 == target.source.stream_id)
        .and_then(|stream| stream.topics.get(target.topic_id as usize))
        .filter(|topic| is_restored(topic, target))
        .map(|topic| topic.partitions.len())
}

/// Whether `topic` is the one a restore of `target` created.
fn is_restored(topic: &Topic, target: &ShadowTopicTarget) -> bool {
    topic.recovered_from == Some(target.source.cluster_uid)
        && topic
            .partitions
            .first()
            .is_some_and(|partition| partition.created_revision == target.created_revision)
}

/// Bring the topic `(stream_id, topic_id)` to `partition_count` partitions
/// with those of `create`. A topic that holds `partition_count` or more
/// already changes nothing.
fn grow_to(
    state: &mut StreamsInner,
    (stream_id, topic_id): (usize, usize),
    partition_count: u32,
    create: &CreatePartitionsWithAssignmentsRequest,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    let Some(topic) = state.items[stream_id].topics.get(topic_id) else {
        return ApplyReply::err(ShadowTopicResult::TopicNotFound);
    };
    let held = topic.partitions.len();
    let wanted = partition_count as usize;
    if held >= wanted {
        return ApplyReply::ok(Bytes::new());
    }
    // A pending group deletion recorded the partitions it fences, and a
    // snapshot that holds more of them than that does not validate.
    if state.lifecycle_blocks(stream_id, Some(topic_id)) {
        return ApplyReply::err(IggyError::LifecycleBusy.as_code());
    }
    if held + create.partitions.len() != wanted {
        return ApplyReply::err(ShadowTopicResult::InvalidPartitionsCount);
    }
    add_partitions(state, stream_id, topic_id, &create.partitions, timestamp)
}

/// Create the stream `name` of this cluster at the id the retired cluster
/// gave it. A stream that holds the id already with that name and no peer
/// is the one an earlier attempt restored.
fn restore_stream(
    state: &mut StreamsInner,
    source: &ShadowStream,
    name: &WireName,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    if is_shadow_stream_name(name.as_str()) {
        return ApplyReply::err(ShadowTopicResult::InvalidStreamName);
    }
    let Some(id) = usize::try_from(source.stream_id)
        .ok()
        .filter(|id| admits_slab_key(*id, MAX_STREAMS))
    else {
        return ApplyReply::err(ShadowTopicResult::InvalidStreamId);
    };
    let name: Arc<str> = Arc::from(name.as_str());
    if let Some(stream) = state.items.get(id) {
        return if stream.name == name && stream.shadow.is_none() {
            ApplyReply::ok(Bytes::new())
        } else {
            ApplyReply::err(ShadowTopicResult::InvalidStreamId)
        };
    }
    if state.index.contains_key(&name) {
        return ApplyReply::err(ShadowTopicResult::StreamNameAlreadyExists);
    }
    let mut new_stream =
        Stream::with_stats(name.clone(), timestamp, state.stats_registry.stream(id));
    new_stream.id = id;
    new_stream.created_op = state.apply_context.metadata_op;
    if !state
        .items
        .insert_at(id, Arc::new(new_stream), state.apply_context.metadata_op)
    {
        return ApplyReply::err(ShadowTopicResult::InvalidStreamId);
    }
    let _: Option<usize> = state.index.insert(name, id);
    let _: bool = state.created_index.insert((timestamp.as_micros(), id));
    let changes = state
        .items
        .get(id)
        .and_then(|stream| stream_body(stream))
        .map(|body| {
            AppliedChange::new(
                &WireMetadataChange::StreamCreated(body),
                change_actor(&state.apply_context),
            )
        })
        .into_iter()
        .collect();
    ApplyReply {
        changes,
        ..ApplyReply::ok(Bytes::new())
    }
}

/// Create the geo topic `target` names in its restored stream. A topic that
/// holds its id already with its revision is the one an earlier attempt
/// restored.
fn restore_topic(
    state: &mut StreamsInner,
    target: &ShadowTopicTarget,
    create: &CreateTopicWithAssignmentsRequest,
    timestamp: IggyTimestamp,
) -> ApplyReply {
    let stream_id = target.stream_id as usize;
    let topic_id = target.topic_id as usize;
    let Some(stream) = state
        .items
        .get(stream_id)
        .filter(|stream| stream.shadow.is_none() && stream.id as u64 == target.source.stream_id)
    else {
        return ApplyReply::err(ShadowTopicResult::StreamNotFound);
    };
    if let Some(topic) = stream.topics.get(topic_id) {
        return if is_restored(topic, target) {
            ApplyReply::ok(Bytes::new())
        } else {
            ApplyReply::err(ShadowTopicResult::InvalidTopicId)
        };
    }
    create_topic(
        state,
        stream_id,
        Some(FixedTopic::Restored {
            topic_id,
            created_revision: target.created_revision,
            retired_cluster_uid: target.source.cluster_uid,
        }),
        create,
        timestamp,
    )
}

#[cfg(test)]
mod tests;
